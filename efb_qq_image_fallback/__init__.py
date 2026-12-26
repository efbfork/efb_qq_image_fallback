"""efb-qq-image-fallback-middleware

EFB middleware that recovers images which the QQ slave failed to
download. Recognises the slave's failure-text marker, tries a
hash-addressed fallback HTTP server, and otherwise remembers the image
MD5 so the real image can be sent later: when the same image arrives
fine in any chat, or appears on the fallback server. Optionally uploads
every received QQ image to that server.

Config: ~/.ehforwarderbot/profiles/<profile>/qqimg.fallback/config.yaml
"""
from __future__ import annotations

import hmac
import json
import logging
import re
import sys
import threading
import time
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Optional
from urllib.parse import parse_qs, urlparse

from ehforwarderbot import Message, MsgType, Status, coordinator
from ehforwarderbot.middleware import Middleware
from ehforwarderbot.types import InstanceID, ModuleID
from ehforwarderbot.utils import get_config_path, get_data_path

from .config import Config
from .db import PastFill, PendingRow, Queue, Sighting
from .fetch import (
    build_url,
    close_and_unlink,
    fetch_sync,
    fileid_upload_time,
    is_nt_ids,
    nt_ids_of_url,
    redact,
    rkey_of_1407_url,
    shop_sticker_id,
)
from .hash_extract import extract_hash_from_filename, extract_hash_from_text
from .upload import Uploader, copy_to_temp, unlink_quietly
from .worker import RetryWorker

__version__ = "0.1.0"

log = logging.getLogger(__name__)


# Failure-text markers emitted by the QQ slave (after applying the
# provided 1-line patch that always includes the URL).
_FAIL_MARKERS = (
    "[Image download failed",    # catches the patched form
)
# The whole failure text, with the image link on the line below it.
_FAIL_TEXT = re.compile(r"\[Image download failed[^\]\n]*\](?:\nhttps?://\S+)?")


# Set in vendor_specific of the messages this middleware sends itself; ETM
# turns a text into its missing picture only by an edit with it.
_FILL_MARK = "qqimg_fill"
# Set in vendor_specific by the QQ slave on a picture that QQ marks as a
# sticker, failed or not; ETM sends an image with it as a sticker.
_STICKER_MARK = "blueset.telegram.qq_sticker"
# Set by the QQ slave on each part of a message it splits.
_PART_MARK = "blueset.telegram.message_part"

_PAST_FILL_KINDS = ("placeholder", "text")

# Longest wait, in seconds, for ETM to send the changes it has queued for a
# message.
_QUEUED_CHANGE_WAIT = 60


class QQImageFallbackMiddleware(Middleware):
    middleware_id = "qqimg.fallback"
    middleware_name = "QQ Image Fallback Middleware"
    __version__ = __version__

    def __init__(self, instance_id: Optional[InstanceID] = None):
        super().__init__(instance_id)
        _show_info_logs()

        cfg_path = get_config_path(self.middleware_id)
        self.cfg = Config.load(cfg_path)

        db_path = get_data_path(self.middleware_id) / "queue.sqlite"
        self.queue = Queue(db_path)

        self.worker: Optional[RetryWorker] = None
        self.uploader: Uploader | None = None
        self._started = False
        self._start_lock = threading.Lock()
        self._stop_lock = threading.Lock()
        self._stopping = threading.Event()
        self._queue_closed = False
        self._refresh_server: Optional[ThreadingHTTPServer] = None
        self._refresh_server_thread: Optional[threading.Thread] = None
        self._shutdown_watcher_thread: Optional[threading.Thread] = None
        self._manual_refresh_thread: Optional[threading.Thread] = None
        self._manual_refresh_lock = threading.Lock()

        if self.cfg.enabled():
            log.info(
                "%s v%s enabled; server=%s, pending=%d",
                self.middleware_id, __version__,
                self.cfg.server_base_url, self.queue.count(),
            )
            self._start_refresh_api()
            self._start_shutdown_watcher()
        else:
            log.warning(
                "%s loaded but disabled (server_base_url is empty). "
                "Edit %s to enable.", self.middleware_id, cfg_path,
            )

    # --- framework hooks ------------------------------------------------

    def process_message(self, message: Message) -> Optional[Message]:
        """Watch QQ slave images: upload good ones and use them to fill
        earlier failures; for image-failure text, try the fallback
        server or remember the hash. Returns the message, rewritten
        into the real image only on an arrival-time fallback hit.
        """
        if not self.cfg.enabled() or self._should_stop():
            return message

        if not self._started:
            self._lazy_start()

        if self.cfg.slave_module_ids:
            chan = getattr(message.chat, "module_id", None)
            if chan and chan not in self.cfg.slave_module_ids:
                return message

        if message.type in (MsgType.Image, MsgType.Animation):
            try:
                self._handle_good_image(message)
            except Exception:
                log.exception("good image handling failed; passing message on")
            return message

        # Filter: only messages that look like the slave's image-failure text,
        # and the name of a shop sticker that comes with its address.
        if message.type != MsgType.Text:
            return message
        url = (getattr(message, "vendor_specific", None) or {}).get("qq_image_url")
        sticker_id = shop_sticker_id(url)
        if sticker_id:
            return self._handle_failure(message, sticker_id, url, shop=True)
        if not message.text or not any(m in message.text for m in _FAIL_MARKERS):
            return message

        # Older slaves show the address in the text.
        url = url or _extract_url_from_text(message.text)
        hash_ = extract_hash_from_filename(
            getattr(message, "filename", None)
        ) or extract_hash_from_text(url or message.text)
        if not hash_:
            log.debug("failure text seen but no hash extractable: %r", redact(message.text))
            return message

        self._record_sighting(message, hash_, url)
        return self._handle_failure(message, hash_, url)

    def process_status(self, status: Status) -> Optional[Status]:
        return status

    # --- lifecycle ------------------------------------------------------

    def _lazy_start(self) -> None:
        """Start the worker the first time we actually see a message.
        Doing this in __init__ would be too early — coordinator may not
        yet be fully set up.
        """
        if self._should_stop():
            return
        with self._start_lock:
            if self._started or self._should_stop():
                return
            self.worker = RetryWorker(
                cfg=self.cfg,
                queue=self.queue,
                edit_callback=self._deliver_edit,
                should_stop=self._should_stop,
                upload_callback=self._submit_upload,
            )
            self.worker.start()
            self.uploader = self._make_uploader()
            if self.uploader is not None:
                self.uploader.start()
            self._started = True

    def _submit_upload(self, hash_: str, path: str) -> None:
        uploader = self.uploader
        if uploader is not None:
            uploader.submit(hash_, path)

    def _make_uploader(self) -> Uploader | None:
        if not self.cfg.upload_enabled():
            return None
        try:
            password = self.cfg.upload_password()
        except Exception:
            log.exception("cannot read upload password; uploads disabled")
            return None
        if self.cfg.upload_user and not password:
            log.warning("upload_user is set but no password found; uploads disabled")
            return None
        return Uploader(self.cfg, password, should_stop=self._should_stop)

    def stop_polling(self) -> None:
        """Optional EFB hook. Not abstract on Middleware, but if the
        framework invokes it we honour it.
        """
        self.stop()

    def stop(self) -> None:
        with self._stop_lock:
            self._stopping.set()
            self._stop_refresh_api()

            worker = self.worker
            uploader = self.uploader
            manual_refresh_thread = self._manual_refresh_thread

            if worker is not None:
                worker.stop()
            if uploader is not None:
                uploader.stop()

            _join_thread(worker, timeout=5)
            _join_thread(uploader, timeout=5)
            _join_thread(manual_refresh_thread, timeout=5)

            if _threads_stopped(worker, manual_refresh_thread):
                self._close_queue()
            else:
                log.warning(
                    "qq image fallback shutdown timed out; "
                    "leaving queue open until process exit"
                )

    def _close_queue(self) -> None:
        if self._queue_closed:
            return
        self.queue.close()
        self._queue_closed = True

    def _should_stop(self) -> bool:
        if self._stopping.is_set():
            return True
        exit_event = _efb_exit_event()
        return bool(exit_event is not None and exit_event.is_set())

    def _start_shutdown_watcher(self) -> None:
        exit_event = _efb_exit_event()
        if exit_event is None:
            return

        if exit_event.is_set():
            self.stop()
            return

        self._shutdown_watcher_thread = threading.Thread(
            target=self._watch_efb_shutdown,
            args=(exit_event,),
            name="qqimg-fallback-shutdown-watch",
            daemon=True,
        )
        self._shutdown_watcher_thread.start()

    def _watch_efb_shutdown(self, exit_event: threading.Event) -> None:
        while not self._stopping.is_set():
            if exit_event.wait(0.5):
                self.stop()
                return

    # --- local refresh API ---------------------------------------------

    def _start_refresh_api(self) -> None:
        if not self.cfg.refresh_api_enabled or self._should_stop():
            return

        try:
            import_token = self.cfg.import_token()
        except Exception:
            log.exception("cannot read import token; imports refused")
            import_token = ""
        middleware = self

        class RefreshHandler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                self._handle_refresh()

            def do_POST(self) -> None:
                path = urlparse(self.path).path
                if path == "/identifiers":
                    self._handle_import(
                        _parse_sightings, middleware.import_sightings
                    )
                elif path == "/past-fills":
                    self._handle_import(
                        _parse_past_fills, middleware.import_past_fills
                    )
                else:
                    self._handle_refresh()

            def log_message(self, fmt: str, *args) -> None:
                log.debug("refresh api: " + fmt, *args)

            def _handle_refresh(self) -> None:
                parsed = urlparse(self.path)
                if parsed.path != "/refresh":
                    self._write_json(404, {"ok": False, "error": "not_found"})
                    return
                if not middleware._refresh_api_authorized(parsed.query, self.headers):
                    self._write_json(403, {"ok": False, "error": "forbidden"})
                    return

                hashes, error = self._refresh_hashes_from_body()
                if error is not None:
                    self._write_json(400, {"ok": False, "error": error})
                    return

                accepted = middleware._trigger_manual_refresh(hashes)
                status = "accepted" if accepted else "already_running"
                scope = "ids" if hashes is not None else "all"
                self._write_json(202, {"ok": True, "status": status, "scope": scope})

            def _handle_import(self, parse, store) -> None:
                if not _import_authorized(self.headers, import_token):
                    self._write_json(403, {"ok": False, "error": "forbidden"})
                    return
                try:
                    length = int(self.headers.get("Content-Length", "0") or "0")
                except ValueError:
                    length = 0
                if length <= 0 or length > _MAX_IMPORT_BYTES:
                    self._write_json(400, {"ok": False, "error": "invalid_content_length"})
                    return
                try:
                    payload = json.loads(self.rfile.read(length).decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    self._write_json(400, {"ok": False, "error": "invalid_json"})
                    return
                items, error = parse(payload)
                if error is not None or items is None:
                    self._write_json(400, {"ok": False, "error": error})
                    return
                try:
                    inserted = store(items)
                except Exception:
                    log.exception("import failed")
                    self._write_json(500, {"ok": False, "error": "import_failed"})
                    return
                self._write_json(
                    200, {"ok": True, "received": len(items), "inserted": inserted}
                )

            def _refresh_hashes_from_body(
                self,
            ) -> tuple[Optional[list[str]], Optional[str]]:
                try:
                    length = int(self.headers.get("Content-Length", "0") or "0")
                except ValueError:
                    return None, "invalid_content_length"
                if length <= 0:
                    return None, None

                try:
                    raw = self.rfile.read(length)
                    payload = json.loads(raw.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    return None, "invalid_json"

                ids = payload.get("ids") if isinstance(payload, dict) else payload
                if not isinstance(ids, list):
                    return None, "ids_must_be_array"

                hashes: list[str] = []
                seen: set[str] = set()
                for item in ids:
                    if not isinstance(item, str):
                        return None, "ids_must_be_strings"
                    hash_ = item.lower()
                    if not _is_hash_id(hash_):
                        return None, "invalid_id"
                    if hash_ not in seen:
                        hashes.append(hash_)
                        seen.add(hash_)
                return hashes, None

            def _write_json(self, status: int, body: dict) -> None:
                data = json.dumps(body).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        try:
            self._refresh_server = ThreadingHTTPServer(
                (self.cfg.refresh_api_host, self.cfg.refresh_api_port),
                RefreshHandler,
            )
            self._refresh_server.daemon_threads = True
            self._refresh_server.block_on_close = False
        except OSError:
            log.exception(
                "failed to start refresh API on %s:%s",
                self.cfg.refresh_api_host, self.cfg.refresh_api_port,
            )
            return

        self._refresh_server_thread = threading.Thread(
            target=self._refresh_server.serve_forever,
            kwargs={"poll_interval": 0.2},
            name="qqimg-fallback-refresh-api",
            daemon=True,
        )
        self._refresh_server_thread.start()
        log.info(
            "refresh API listening on http://%s:%s/refresh",
            self.cfg.refresh_api_host,
            self.cfg.refresh_api_port,
        )

    def _stop_refresh_api(self) -> None:
        server = self._refresh_server
        server_thread = self._refresh_server_thread
        if server is None:
            return

        self._refresh_server = None
        self._refresh_server_thread = None
        try:
            server.shutdown()
        finally:
            server.server_close()
        if server_thread is not None and server_thread is not threading.current_thread():
            server_thread.join(timeout=5)

    def _refresh_api_authorized(self, query: str, headers) -> bool:
        token = self.cfg.refresh_api_token
        if not token:
            return True
        query_token = parse_qs(query).get("token", [""])[0]
        header_token = headers.get("X-Refresh-Token", "")
        auth_header = headers.get("Authorization", "")
        bearer = f"Bearer {token}"
        return token in (query_token, header_token) or auth_header == bearer

    def _trigger_manual_refresh(self, hashes: Optional[list[str]] = None) -> bool:
        if self._should_stop():
            return False
        with self._manual_refresh_lock:
            if self._should_stop():
                return False
            if (
                self._manual_refresh_thread is not None
                and self._manual_refresh_thread.is_alive()
            ):
                return False
            if not self._started:
                self._lazy_start()
            if self.worker is None:
                return False

            self._manual_refresh_thread = threading.Thread(
                target=self._run_manual_refresh,
                args=(hashes,),
                name="qqimg-fallback-manual-refresh",
                daemon=True,
            )
            self._manual_refresh_thread.start()
            return True

    def _run_manual_refresh(self, hashes: Optional[list[str]]) -> None:
        if self.worker is None or self._should_stop():
            return
        try:
            if hashes is None:
                self.worker.refresh_all_pending()
            else:
                self.worker.refresh_pending_hashes(hashes)
        except Exception:
            log.exception("manual refresh failed")

    # --- good images ---------------------------------------------------

    def _handle_good_image(self, message: Message) -> None:
        """Queue a QQ image for upload, and if failures with the same
        hash are pending, hand a copy to the worker to fill them."""
        worker = self.worker
        source_url = (getattr(message, "vendor_specific", None) or {}).get(
            "qq_image_url"
        )
        rkey = rkey_of_1407_url(source_url) if source_url else None
        if rkey and worker is not None:
            worker.note_rkey(rkey)

        sticker_id = shop_sticker_id(source_url)
        hash_ = sticker_id or extract_hash_from_filename(getattr(message, "filename", None))
        if hash_ and not sticker_id:
            self._record_sighting(message, hash_, source_url)
        file = getattr(message, "file", None)
        if not hash_ or file is None:
            return
        src_path = getattr(message, "path", None) or getattr(file, "name", None)
        if not isinstance(src_path, (str, Path)):
            return
        src_path = str(src_path)

        if worker is not None and self.queue.has_hash(hash_):
            copy = copy_to_temp(src_path)
            if copy is not None and not worker.offer_file(hash_, copy):
                unlink_quietly(copy)
                log.info("fill queue full; hash=%s left to scheduled retries", hash_)

        if self.uploader is not None and not sticker_id:
            self.uploader.submit(hash_, src_path)

    def _record_sighting(
        self, message: Message, hash_: str, url: Optional[str]
    ) -> None:
        """Keep the identifiers of a QQ image sighting (never the rkey).
        Errors are logged; the message goes on regardless."""
        try:
            appid, fileid = (nt_ids_of_url(url) if url else None) or ("", "")
            self.queue.add_sightings([Sighting(
                md5=hash_,
                appid=appid,
                fileid=fileid,
                fileid_time=fileid_upload_time(fileid) if fileid else None,
                chat_module_id=str(getattr(message.chat, "module_id", "") or ""),
                chat_uid=str(message.chat.uid),
                msg_uid=str(message.uid),
                seen_at=time.time(),
            )])
        except Exception:
            log.exception("recording image identifiers failed; passing message on")

    def import_sightings(self, sightings: list[Sighting]) -> int:
        """Store sightings from outside (local API) with the same insert
        as live ones. Returns how many were new."""
        return self.queue.add_sightings(sightings)

    def import_past_fills(self, fills: list[PastFill]) -> int:
        """Queue past fills (from the local API) like any pending row; the
        worker delivers them. Returns how many were new."""
        if not self._started:
            self._lazy_start()
        return self.queue.add_past_fills(fills)

    # --- failure path ---------------------------------------------------

    def _handle_failure(
        self, message: Message, hash_: str, original_url: str | None, shop: bool = False
    ) -> Message:
        """Try the fallback server once (if enabled); on a hit the failure
        text becomes the real image. On a miss the text stays as it is
        and the hash is queued, so the image can be edited into it later.
        A shop sticker is only queued: the worker reads it from original_url
        and edits it into the message.
        """
        original_text = message.text or ""
        author_uid, author_name, author_alias, author_kind = _author_info(
            message.author
        )

        if self.cfg.sync_attempt_on_arrival and not shop:
            # Synchronous attempt — bounded by sync_timeout. Happens in
            # whatever thread the slave is using; fine because httpx
            # Client releases the GIL during network I/O.
            url = build_url(self.cfg.server_base_url, hash_)
            file = fetch_sync(
                url,
                timeout=self.cfg.sync_timeout_seconds,
                max_bytes=self.cfg.max_bytes,
                headers=self.cfg.request_headers,
            )
            if file is not None:
                if self._should_stop():
                    close_and_unlink(file)
                    return message
                log.info("sync fallback hit: hash=%s chat=%s msg=%s",
                         hash_, message.chat.uid, message.uid)
                _attach_image(message, file)
                message.text = _FAIL_TEXT.sub("", original_text).strip()
                return message
            log.debug("sync fallback miss: hash=%s", hash_)

        if self._should_stop():
            return message

        delay = self.cfg.next_delay(0)
        if delay is None:
            log.debug("retry schedule empty; not queueing hash=%s", hash_)
            return message

        import time as _t
        chat_module_id = getattr(message.chat, "module_id", "") or ""
        inserted = self.queue.enqueue(
            hash_=hash_,
            msg_uid=str(message.uid),
            chat_module_id=str(chat_module_id),
            chat_uid=str(message.chat.uid),
            message_text=original_text,
            author_uid=author_uid,
            author_name=author_name,
            author_alias=author_alias,
            author_kind=author_kind,
            original_url=original_url,
            first_try_at=_t.time() + delay,
            kind="placeholder" if shop else "text",
            sticker=(getattr(message, "vendor_specific", None) or {}).get(_STICKER_MARK) is True,
        )
        if inserted:
            log.debug(
                "enqueued hash=%s msg=%s chat=%s first_try=+%ds",
                hash_, message.uid, message.chat.uid, delay,
            )
        return message

    # --- edit delivery (called from worker thread) ----------------------

    def _deliver_edit(self, row: PendingRow, fresh_file) -> bool:
        """Called by RetryWorker with the recovered image, which is edited
        into its message. A failure text whose message cannot show it gets
        the image as a reply quoting it.
        """
        if self._should_stop():
            return False
        try:
            slave = coordinator.slaves.get(ModuleID(row.chat_module_id))
            if slave is None:
                log.warning(
                    "slave %s not registered; dropping retry for msg=%s",
                    row.chat_module_id, row.msg_uid,
                )
                return True  # Don't keep retrying; just drop.

            try:
                chat = slave.get_chat(row.chat_uid)
            except Exception as e:
                log.info(
                    "get_chat(%s) failed on %s: %s; will retry later",
                    row.chat_uid, row.chat_module_id, e,
                )
                return False

            if row.kind == "text" and not self._wait_for_queued_changes(row):
                log.info("the message of msg=%s has unsent changes; will retry later",
                         row.msg_uid)
                return False

            author = _resolve_author(chat, row)
            edit = _image_message(row, chat, author, fresh_file)
            edit.uid = row.msg_uid
            edit.edit = True
            edit.edit_media = True
            with _given_name_shown(row, author):
                texts = _telegram_texts(row) if row.kind == "text" else []
                to_fill = {text.master_msg_id for text in texts if not text.filled}
                coordinator.send_message(edit)
                # ETM does not say when it leaves a text as it is, but marks
                # the log entry of one that it filled.
                unfilled = bool(texts) and not any(
                    entry.filled and entry.master_msg_id in to_fill for entry in _telegram_log(row)
                )
                if unfilled:
                    target = Message()
                    target.chat = chat
                    target.author = author
                    target.uid = row.msg_uid
                    target.type = MsgType.Text
                    target.text = row.message_text
                    with open(fresh_file.name, "rb") as file:  # ETM closed the other
                        reply = _image_message(row, chat, author, file)
                        reply.uid = f"{row.msg_uid}.fill"
                        reply.target = target
                        coordinator.send_message(reply)
            log.info(
                "delivered %s hash=%s msg=%s chat=%s",
                "reply" if unfilled else "edit",
                row.hash, row.msg_uid, row.chat_uid,
            )
            return True
        except Exception:
            log.exception("edit delivery failed for row %s", row.id)
            return False

    def _wait_for_queued_changes(self, row: PendingRow) -> bool:
        """ETM fills a text at once, working from its message log. That would
        undo a change of the same Telegram message that is still in its queue,
        such as another image, so wait until such changes are sent. Returns
        False if one is still there at the end."""
        end = time.monotonic() + _QUEUED_CHANGE_WAIT
        while any(_has_queued_change(row, entry) for entry in _telegram_texts(row)):
            if self._should_stop() or time.monotonic() >= end:
                return False
            self._stopping.wait(0.2)
        return True


# --- helpers ----------------------------------------------------------


def _show_info_logs() -> None:
    """EFB prints only ERROR and above unless started with -v. Print this
    package's INFO and WARNING lines too (each fill, the periodic upload
    counts); ERROR lines still come from EFB's own handler."""
    pkg = logging.getLogger(__name__.partition(".")[0])
    if pkg.handlers or pkg.isEnabledFor(logging.INFO):
        return
    handler = logging.StreamHandler(sys.stderr)
    handler.addFilter(lambda record: record.levelno < logging.ERROR)
    handler.setFormatter(
        logging.Formatter("%(asctime)s [%(levelname)s]: %(name)s: %(message)s")
    )
    pkg.addHandler(handler)
    pkg.setLevel(logging.INFO)


def _efb_exit_event() -> Optional[threading.Event]:
    module = sys.modules.get("ehforwarderbot.__main__")
    event = getattr(module, "exit_event", None) if module is not None else None
    if isinstance(event, threading.Event):
        return event
    return None


def _join_thread(thread: Optional[threading.Thread], timeout: float) -> None:
    if thread is None or thread is threading.current_thread():
        return
    if thread.is_alive():
        thread.join(timeout=timeout)


def _threads_stopped(*threads: Optional[threading.Thread]) -> bool:
    current = threading.current_thread()
    return all(
        thread is None or (thread is not current and not thread.is_alive())
        for thread in threads
    )


def _extract_url_from_text(text: str) -> Optional[str]:
    import re
    m = re.search(r"https?://\S+", text or "")
    return m.group(0) if m else None


def _import_authorized(headers, token: str) -> bool:
    """Imports can post into real chats, so unlike /refresh they are
    refused while no import token is configured."""
    sent = headers.get("Authorization", "").encode()
    return bool(token) and hmac.compare_digest(sent, f"Bearer {token}".encode())


def _is_hash_id(value: str) -> bool:
    return len(value) == 32 and all(c in "0123456789abcdef" for c in value)


_MAX_IMPORT_ROWS = 10000
_MAX_IMPORT_BYTES = 8 * 1024 * 1024


def _parse_sightings(payload) -> tuple[Optional[list[Sighting]], Optional[str]]:
    """Validate an import body: {"rows": [...]} or a bare list. A row needs
    md5; appid, fileid (no rkey), fileid_time (unix seconds, derived from
    fileid when absent), chat_module_id, chat_uid, msg_uid and seen_at
    (unix seconds) are optional."""
    rows = payload.get("rows") if isinstance(payload, dict) else payload
    if not isinstance(rows, list):
        return None, "rows_must_be_array"
    if len(rows) > _MAX_IMPORT_ROWS:
        return None, "too_many_rows"
    sightings: list[Sighting] = []
    for n, row in enumerate(rows):
        error = f"invalid_row_{n}"
        if not isinstance(row, dict):
            return None, error
        md5 = row.get("md5")
        if not isinstance(md5, str) or not _is_hash_id(md5.lower()):
            return None, error
        strings = {}
        for key in ("appid", "fileid", "chat_module_id", "chat_uid", "msg_uid"):
            value = row.get(key, "")
            if value is None:
                value = ""
            if not isinstance(value, str):
                return None, error
            strings[key] = value
        if (strings["appid"] or strings["fileid"]) and not is_nt_ids(
            strings["appid"], strings["fileid"]
        ):
            return None, error
        fileid_time = row.get("fileid_time")
        if fileid_time is None and strings["fileid"]:
            fileid_time = fileid_upload_time(strings["fileid"])
        seen_at = row.get("seen_at", 0.0)
        if (
            isinstance(fileid_time, bool)
            or not (fileid_time is None or isinstance(fileid_time, int))
            or isinstance(seen_at, bool)
            or not isinstance(seen_at, (int, float))
        ):
            return None, error
        sightings.append(Sighting(
            md5=md5.lower(), fileid_time=fileid_time, seen_at=float(seen_at), **strings
        ))
    return sightings, None


def _parse_past_fills(payload) -> tuple[Optional[list[PastFill]], Optional[str]]:
    """Validate an import body: {"rows": [...]} or a bare list. A row needs
    md5, chat_module_id, chat_uid, msg_uid and kind (placeholder|text);
    author_uid is optional, and so is author_name next to it. For a shop
    sticker, md5 is the sticker's id and url its address."""
    rows = payload.get("rows") if isinstance(payload, dict) else payload
    if not isinstance(rows, list):
        return None, "rows_must_be_array"
    if len(rows) > _MAX_IMPORT_ROWS:
        return None, "too_many_rows"
    fills: list[PastFill] = []
    for n, row in enumerate(rows):
        error = f"invalid_row_{n}"
        if not isinstance(row, dict):
            return None, error
        md5 = row.get("md5")
        if not isinstance(md5, str) or not _is_hash_id(md5.lower()):
            return None, error
        strings = {}
        for key in ("chat_module_id", "chat_uid", "msg_uid"):
            value = row.get(key)
            if not isinstance(value, str) or not value:
                return None, error
            strings[key] = value
        author_uid, author_name, url = (row.get(k) for k in ("author_uid", "author_name", "url"))
        if (
            row.get("kind") not in _PAST_FILL_KINDS
            or not all(v is None or isinstance(v, str) for v in (author_uid, author_name, url))
            or (author_name and not author_uid)
            or (url and shop_sticker_id(url) != md5.lower())
        ):
            return None, error
        fills.append(PastFill(
            md5=md5.lower(), kind=row["kind"], author_uid=author_uid or None,
            author_name=author_name or None, url=url, **strings,
        ))
    return fills, None


def _attach_image(message: Message, file, filename_stem: str = "qqfallback") -> None:
    """Mutate message in place: text failure → image with the given file."""
    message.type = MsgType.Image
    message.file = file
    message.path = file.name
    try:
        import magic
        mime = magic.from_file(file.name, mime=True)
        if isinstance(mime, bytes):
            mime = mime.decode()
    except Exception:
        mime = "image/png"
    message.mime = mime
    ext = (mime.split("/")[-1] if "/" in mime else "bin")
    message.filename = f"{filename_stem}.{ext}"
    if "gif" in mime:
        message.type = MsgType.Animation


def _image_message(row: PendingRow, chat, author, file) -> Message:
    message = Message()
    message.chat = chat
    message.author = author
    message.text = ""
    _attach_image(message, file, filename_stem=row.hash)
    message.deliver_to = coordinator.master
    message.vendor_specific = {_FILL_MARK: True}
    if row.sticker:
        message.vendor_specific[_STICKER_MARK] = True
    return message


def _telegram_log(row: PendingRow) -> list:
    """ETM's log entries of the Telegram messages that hold this QQ message."""
    db = getattr(coordinator.master, "db", None)
    if db is None:
        return []
    return db.get_source_message_logs(f"{row.chat_module_id} {row.chat_uid}", row.msg_uid)


def _telegram_texts(row: PendingRow) -> list:
    """The log entries of this failure text that ETM either fills at once or
    leaves as they are. It queues the edit instead for a text it has not sent
    yet, a part of a QQ message that was split, and a message with room for
    several images."""
    texts = []
    for entry in _telegram_log(row):
        if entry.aggregate:  # several QQ messages in one
            member = next(m for m in entry.aggregate["children"] if m["source_id"] == row.msg_uid)
            source = entry.build_source_member(member, coordinator.master.chat_manager)
            # A caption belongs to exactly one image.
            holds = (
                source.type == MsgType.Text
                and not (source.vendor_specific or {}).get(_PART_MARK)
                and (entry.msg_type == MsgType.Text.name or entry.aggregate.get("caption"))
            )
        else:
            holds = entry.msg_type == MsgType.Text.name
        if holds:
            texts.append(entry)
    return texts


def _has_queued_change(row: PendingRow, entry) -> bool:
    """Whether ETM is still going to change the Telegram message of this entry."""
    live = coordinator.master.bot_manager.live_aggregation
    chat_id, message_id = map(int, entry.master_msg_id.rsplit(".", 1))
    queued = [live.container_tails.get(entry.master_msg_id)]
    stream = live.streams.get(
        (f"{row.chat_module_id} {row.chat_uid}", chat_id, entry.master_message_thread_id)
    )
    base = stream and stream.base
    if base and base["message_id"] == message_id:
        queued.append(stream.tail)  # new texts that are to join the message
    return any(live.queue.contains(id_) and not live.queue.held(id_) for id_ in queued)


def _author_info(author) -> tuple[Optional[str], Optional[str], Optional[str], str]:
    kind = "member"
    try:
        from ehforwarderbot.chat import SelfChatMember, SystemChatMember
        if isinstance(author, SelfChatMember):
            kind = "self"
        elif isinstance(author, SystemChatMember):
            kind = "system"
    except Exception:
        pass

    uid = getattr(author, "uid", None)
    name = getattr(author, "name", None)
    alias = getattr(author, "alias", None)
    return (
        str(uid) if uid else None,
        str(name) if name else None,
        str(alias) if alias else None,
        kind,
    )


def _without_author_key(value: str, row: PendingRow) -> str:
    """The uid inside a stored author key ("<module> <uid> <chat uid>", or
    one wrapped in another), which is never a name to show; any other value
    as it is."""
    prefix, suffix = f"{row.chat_module_id} ", f" {row.chat_uid}"
    while value.startswith(prefix) and value.endswith(suffix):
        value = value[len(prefix):-len(suffix)]
    return value


def _resolve_author(chat, row: PendingRow):
    if row.author_uid:
        uid = _without_author_key(row.author_uid, row)
        if row.author_kind == "named":
            return chat.add_member(name=_without_author_key(row.author_name, row), uid=uid)
        try:
            return chat.get_member(uid)
        except KeyError:
            pass

        name = row.author_name or uid
        alias = row.author_alias or None
        if row.author_kind == "self":
            if getattr(chat, "self", None) is not None:
                return chat.self
            return chat.add_self()
        if row.author_kind == "system":
            return chat.add_system_member(name=name, alias=alias, uid=uid)
        return chat.add_member(name=name, alias=alias, uid=uid)

    return _best_effort_author(chat)


@contextmanager
def _given_name_shown(row: PendingRow, author):
    """ETM keeps one member per uid and shows the first name it saw for it.
    Take that member out of its list while a fill with a given name is sent:
    the fill shows the given name, the sender's other messages keep theirs."""
    manager = row.author_kind == "named" and getattr(coordinator.master, "chat_manager", None)
    chat = manager and manager.get_chat(row.chat_module_id, row.chat_uid)
    if not chat:
        yield
        return
    known = [m for m in chat.members if m.uid == author.uid]
    chat.members = [m for m in chat.members if m.uid != author.uid]
    try:
        yield
    finally:
        chat.members = [m for m in chat.members if m.uid != author.uid] + known


def _best_effort_author(chat):
    try:
        from ehforwarderbot.chat import SelfChatMember
        other = getattr(chat, "other", None)
        if other is not None and not isinstance(other, SelfChatMember):
            return other
        for member in getattr(chat, "members", ()):
            if not isinstance(member, SelfChatMember):
                return member
    except Exception:
        pass
    return getattr(chat, "self", None) or _synthetic_author(chat)


def _synthetic_author(chat):
    """Fallback author when chat.self isn't populated.
    Most masters ignore author on edit, but set something sensible."""
    try:
        from ehforwarderbot.chat import SelfChatMember
        return SelfChatMember(chat)
    except Exception:
        return chat
