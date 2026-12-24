"""Background upload of received QQ images to the backup server.

The slave thread only copies the image to a temp file and queues it;
this thread checks the backup server with HEAD and PUTs the image over
WebDAV when it is missing, creating parent collections if needed.
"""
from __future__ import annotations

import hashlib
import logging
import os
import queue
import shutil
import tempfile
import threading
import time
from collections import OrderedDict
from typing import Callable

import httpx

from .config import Config
from .fetch import build_url

log = logging.getLogger(__name__)

# Hashes known to be on the server, so repeats (stickers, forwards) skip
# the copy and the HEAD request.
_KNOWN_CACHE_SIZE = 10000
_STATS_INTERVAL_SECONDS = 900
# Images waiting for upload (each a temp copy, ~0.6 MB on average, so a
# full queue takes ~0.6 GB in the temp directory).
_QUEUE_SIZE = 1000


def copy_to_temp(src_path: str) -> str | None:
    """Copy src_path to a new temp file and return its path, or None."""
    fd, path = tempfile.mkstemp(prefix="qqimg-copy-")
    try:
        with os.fdopen(fd, "wb") as dst, open(src_path, "rb") as src:
            shutil.copyfileobj(src, dst)
        return path
    except OSError:
        log.warning("failed to copy image %s", src_path, exc_info=True)
        unlink_quietly(path)
        return None


def unlink_quietly(path: str) -> None:
    try:
        os.unlink(path)
    except OSError:
        pass


def file_md5(path: str) -> str:
    md5 = hashlib.md5()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            md5.update(chunk)
    return md5.hexdigest()


class Uploader(threading.Thread):
    def __init__(
        self,
        cfg: Config,
        password: str,
        should_stop: Callable[[], bool],
        name: str = "qqimg-fallback-uploader",
    ):
        super().__init__(name=name, daemon=True)
        self.cfg = cfg
        self._auth = (cfg.upload_user, password) if cfg.upload_user else None
        self.should_stop = should_stop
        self._jobs: queue.Queue[tuple[str, str]] = queue.Queue(maxsize=_QUEUE_SIZE)
        self._stop_event = threading.Event()
        self._lock = threading.Lock()
        self._known: OrderedDict[str, None] = OrderedDict()
        self.counts = {"received": 0, "stored": 0, "skipped": 0, "failed": 0}
        self._last_stats = time.monotonic()

    def stop(self) -> None:
        self._stop_event.set()

    def _stopped(self) -> bool:
        return self._stop_event.is_set() or bool(self.should_stop())

    # --- called from the slave thread -----------------------------------

    def submit(self, hash_: str, src_path: str) -> None:
        """Queue a received image for upload. Copies the bytes now, as the
        master closes the original file after sending it."""
        self._count("received")
        if self._is_known(hash_):
            self._count("skipped")
            return
        if self._jobs.full():
            self._count("failed")
            log.warning("upload queue full; not uploading hash=%s", hash_)
            return
        path = copy_to_temp(src_path)
        if path is None:
            self._count("failed")
            return
        try:
            self._jobs.put_nowait((hash_, path))
        except queue.Full:
            unlink_quietly(path)
            self._count("failed")
            log.warning("upload queue full; not uploading hash=%s", hash_)

    # --- upload thread --------------------------------------------------

    def run(self) -> None:
        log.info("image uploader started; target=%s", self._url("").rstrip("/"))
        try:
            with httpx.Client(timeout=self.cfg.worker_timeout_seconds) as client:
                while not self._stopped():
                    try:
                        hash_, path = self._jobs.get(timeout=0.5)
                    except queue.Empty:
                        self._maybe_log_stats()
                        continue
                    try:
                        self._upload(client, hash_, path)
                    except (httpx.HTTPError, OSError) as e:
                        self._count("failed")
                        log.info("upload failed for hash=%s: %s", hash_, e)
                    except Exception:
                        self._count("failed")
                        log.exception("upload failed for hash=%s", hash_)
                    finally:
                        unlink_quietly(path)
                    self._maybe_log_stats()
        finally:
            while True:
                try:
                    _, path = self._jobs.get_nowait()
                except queue.Empty:
                    break
                unlink_quietly(path)
            self._log_stats()
            log.info("image uploader stopped")

    def _upload(self, client: httpx.Client, hash_: str, path: str) -> None:
        if file_md5(path) != hash_:
            self._count("failed")
            log.info("not uploading hash=%s: content MD5 differs", hash_)
            return

        # The public read URL, without the WebDAV credentials.
        head = client.head(
            build_url(self.cfg.server_base_url, hash_),
            headers=self.cfg.request_headers,
        )
        if head.status_code == 200:
            self._remember(hash_)
            self._count("skipped")
            return
        if head.status_code != 404:
            self._count("failed")
            log.info("upload HEAD %d for hash=%s", head.status_code, hash_)
            return

        with open(path, "rb") as f:
            data = f.read()
        url = self._url(hash_)
        status = client.put(url, content=data, auth=self._auth).status_code
        if status in (404, 409):
            # Parent collection missing: create it, then retry once.
            for rel in (f"{hash_[:2]}/", f"{hash_[:2]}/{hash_[2:4]}/"):
                client.request("MKCOL", self._url(rel), auth=self._auth)
            status = client.put(url, content=data, auth=self._auth).status_code
        if status in (200, 201, 204):
            self._remember(hash_)
            self._count("stored")
            log.debug("uploaded hash=%s", hash_)
        else:
            self._count("failed")
            log.info("upload PUT %d for hash=%s", status, hash_)

    def _url(self, rel: str) -> str:
        base = self.cfg.upload_webdav_url.rstrip("/")
        base_path = self.cfg.upload_base_path.strip("/")
        if base_path:
            base = f"{base}/{base_path}"
        if len(rel) == 32:
            rel = f"{rel[:2]}/{rel[2:4]}/{rel}"
        return f"{base}/{rel}"

    def _is_known(self, hash_: str) -> bool:
        with self._lock:
            if hash_ in self._known:
                self._known.move_to_end(hash_)
                return True
            return False

    def _remember(self, hash_: str) -> None:
        with self._lock:
            self._known[hash_] = None
            self._known.move_to_end(hash_)
            while len(self._known) > _KNOWN_CACHE_SIZE:
                self._known.popitem(last=False)

    def _count(self, key: str) -> None:
        with self._lock:
            self.counts[key] += 1

    def _maybe_log_stats(self) -> None:
        if time.monotonic() - self._last_stats >= _STATS_INTERVAL_SECONDS:
            self._log_stats()

    def _log_stats(self) -> None:
        self._last_stats = time.monotonic()
        with self._lock:
            counts = dict(self.counts)
        log.info(
            "image uploads since start: received=%d stored=%d skipped=%d "
            "failed=%d queued=%d",
            counts["received"], counts["stored"], counts["skipped"],
            counts["failed"], self._jobs.qsize(),
        )
