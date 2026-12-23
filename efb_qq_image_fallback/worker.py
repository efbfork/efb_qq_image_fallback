"""Background retry worker.

Runs in its own thread with its own blocking HTTP client (httpx.Client
via fetch_sync). Polls the SQLite queue, fetches fallback URLs, and
emits edit messages via coordinator.send_message.
"""
from __future__ import annotations

import logging
import os
import queue as stdqueue
import threading
import time
from collections import defaultdict, deque
from typing import Callable, Optional

from .config import DEFAULT_WORKER_TEMP_BUDGET_BYTES, Config
from .db import PendingRow, Queue
from .fetch import (
    ResponseTooLarge,
    build_url,
    close_and_unlink,
    fetch_sync,
    nt_url_with_rkey,
    shop_sticker_id,
)
from .upload import file_md5, unlink_quietly

log = logging.getLogger(__name__)


EditCallback = Callable[[PendingRow, "object"], bool]
"""Takes (row, open_file) and returns True iff the edit was delivered
successfully. Worker removes the DB row on True, reschedules on False."""

StopCallback = Callable[[], bool]

UploadCallback = Callable[[str, str], None]
"""Takes (hash, path) of an image recovered from QQ; must copy the bytes
before returning."""

# Rows one scheduled tick or manual refresh takes at a time.
_BATCH_SIZE = 100

# Copies of later good arrivals waiting to fill pending rows.
_LOCAL_FILES_QUEUE_SIZE = 100
# How long a copy is kept for rows whose chat is not yet quiet.
_LOCAL_FILE_MAX_HOLD = 60 * 60

# An rkey seen on a good group image still works for about an hour.
_FRESH_RKEY_MAX_AGE = 50 * 60
# NT URLs tried per hash and retry, so one hash with many failed
# sightings cannot turn a retry into a burst of QQ requests.
_NT_TRIES_PER_HASH = 3


class RetryWorker(threading.Thread):
    def __init__(
        self,
        cfg: Config,
        queue: Queue,
        edit_callback: EditCallback,
        should_stop: Optional[StopCallback] = None,
        upload_callback: Optional[UploadCallback] = None,
        name: str = "qqimg-fallback-worker",
    ):
        super().__init__(name=name, daemon=True)
        self.cfg = cfg
        self.queue = queue
        self.edit_callback = edit_callback
        self.should_stop = should_stop
        self.upload_callback = upload_callback
        self._stop_event = threading.Event()
        self._rkey_lock = threading.Lock()
        self._fresh_rkey: Optional[tuple[str, float]] = None
        self._refresh_lock = threading.Lock()
        # chat key -> time.monotonic() of its latest QQ message.
        self._chat_activity: dict[str, float] = {}
        self._edit_times_global: deque[float] = deque()
        self._edit_times_by_chat: dict[str, deque[float]] = defaultdict(deque)
        # (hash, path, time.monotonic() when offered)
        self._local_files: stdqueue.Queue[tuple[str, str, float]] = stdqueue.Queue(
            maxsize=_LOCAL_FILES_QUEUE_SIZE
        )

    def stop(self) -> None:
        self._stop_event.set()

    def offer_file(self, hash_: str, path: str) -> bool:
        """Hand over a local copy of an image that arrived fine, to fill
        pending rows with the same hash on the next tick. The worker
        deletes the file. Returns False (caller keeps the file) if full."""
        try:
            self._local_files.put_nowait((hash_, path, time.monotonic()))
            return True
        except stdqueue.Full:
            return False

    def note_chat_activity(self, module_id: str, chat_uid: str) -> None:
        """A QQ message just passed in this chat: deliveries into it wait."""
        self._chat_activity[f"{module_id}:{chat_uid}"] = time.monotonic()

    def note_rkey(self, rkey: str) -> None:
        """Remember the rkey of a group image that just downloaded fine.
        The same rkey seen again keeps its first-seen time."""
        with self._rkey_lock:
            if self._fresh_rkey is None or self._fresh_rkey[0] != rkey:
                self._fresh_rkey = (rkey, time.monotonic())

    def _usable_rkey(self) -> Optional[str]:
        with self._rkey_lock:
            fresh = self._fresh_rkey
        if fresh is None or time.monotonic() - fresh[1] >= _FRESH_RKEY_MAX_AGE:
            return None
        return fresh[0]

    def run(self) -> None:
        log.info("retry worker started")
        while not self._should_stop():
            try:
                self._tick()
            except Exception:
                log.exception("unexpected error in worker tick")
            # Sleep in small slices so stop() is responsive
            self._sleep(self.cfg.poll_interval_seconds)
        while True:
            try:
                _, path, _ = self._local_files.get_nowait()
            except stdqueue.Empty:
                break
            unlink_quietly(path)
        log.info("retry worker stopped")

    def _sleep(self, total_seconds: float) -> None:
        end = time.monotonic() + total_seconds
        while not self._should_stop():
            left = end - time.monotonic()
            if left <= 0:
                return
            self._stop_event.wait(min(1.0, left))

    def _should_stop(self) -> bool:
        if self._stop_event.is_set():
            return True
        if self.should_stop is None:
            return False
        try:
            return bool(self.should_stop())
        except Exception:
            log.debug("worker stop callback failed", exc_info=True)
            return False

    def _tick(self) -> None:
        if not self._refresh_lock.acquire(blocking=False):
            log.debug("worker: refresh already running; skipping scheduled tick")
            return
        try:
            self._fill_from_local_files()
            rows = self.queue.due(limit=_BATCH_SIZE)
            if not rows:
                return
            log.debug("worker: %d due entries", len(rows))
            self._process_rows(rows, reschedule_misses=True)
        finally:
            self._refresh_lock.release()

    def _fill_from_local_files(self) -> None:
        """Fill pending rows from copies of later good arrivals. A copy is
        kept for the next tick while some of its rows wait for their chat
        to go quiet, for up to _LOCAL_FILE_MAX_HOLD."""
        held: list[tuple[str, str, float]] = []
        try:
            while not self._should_stop():
                try:
                    hash_, path, offered_at = self._local_files.get_nowait()
                except stdqueue.Empty:
                    break
                keep = False
                try:
                    rows = self.queue.pending_by_hashes([hash_])
                    ready = [r for r in rows if not self._defer_if_busy(r)]
                    waiting = len(rows) - len(ready)
                    if ready:
                        log.info(
                            "filling %d pending entries for hash=%s from a later copy",
                            len(ready), hash_,
                        )
                        waiting += self._deliver_rows(ready, {hash_: path})
                    keep = (
                        waiting > 0
                        and time.monotonic() - offered_at < _LOCAL_FILE_MAX_HOLD
                    )
                finally:
                    if keep:
                        held.append((hash_, path, offered_at))
                    else:
                        unlink_quietly(path)
        finally:
            for item in held:
                try:
                    self._local_files.put_nowait(item)
                except stdqueue.Full:
                    unlink_quietly(item[1])

    def refresh_all_pending(self) -> int:
        """Immediately try the next batch of pending rows, ignoring
        next_try_at."""
        if not self._refresh_lock.acquire(blocking=False):
            log.info("manual refresh skipped because another refresh is running")
            return 0
        try:
            rows = self.queue.all_pending(limit=_BATCH_SIZE)
            if not rows:
                return 0
            log.info("manual refresh: %d pending entries", len(rows))
            self._process_rows(rows, reschedule_misses=False)
            return len(rows)
        finally:
            self._refresh_lock.release()

    def refresh_pending_hashes(self, hashes: list[str]) -> int:
        """Immediately try pending rows whose hash was reported as uploaded."""
        if not self._refresh_lock.acquire(blocking=False):
            log.info("manual refresh skipped because another refresh is running")
            return 0
        try:
            rows = self.queue.pending_by_hashes(hashes)
            if not rows:
                return 0
            log.info(
                "manual refresh: %d pending entries for %d uploaded ids",
                len(rows), len(hashes),
            )
            self._process_rows(rows, reschedule_misses=False)
            return len(rows)
        finally:
            self._refresh_lock.release()

    def _process_rows(
        self, rows: list[PendingRow], reschedule_misses: bool
    ) -> None:
        rows = [r for r in rows if not self._defer_if_busy(r)]
        if not rows:
            return

        by_hash = _group_by_hash(rows)
        payloads: dict[str, object] = {}
        retained_bytes = 0

        try:
            for h in sorted(by_hash):
                if self._should_stop():
                    break
                group = by_hash[h]
                # The backup server's file for a shop sticker is not a picture.
                shop_url = next((r.original_url for r in group if shop_sticker_id(r.original_url)), None)
                url = shop_url or build_url(self.cfg.server_base_url, h)
                budget = _worker_temp_budget(self.cfg)
                fetch_max_bytes = int(self.cfg.max_bytes)
                budget_limited_fetch = False
                if budget > 0:
                    remaining_budget = max(0, budget - retained_bytes)
                    if remaining_budget <= 0:
                        log.info(
                            "worker temp budget exhausted before hash=%s "
                            "retained=%d budget=%d; deferring %d rows",
                            h, retained_bytes, budget, len(group),
                        )
                        self._defer_all(group)
                        continue
                    if fetch_max_bytes <= 0:
                        fetch_max_bytes = remaining_budget
                        budget_limited_fetch = True
                    else:
                        budget_limited_fetch = remaining_budget < fetch_max_bytes
                        fetch_max_bytes = min(fetch_max_bytes, remaining_budget)
                try:
                    file = fetch_sync(
                        url,
                        timeout=self.cfg.worker_timeout_seconds,
                        max_bytes=fetch_max_bytes,
                        headers=None if shop_url else self.cfg.request_headers,
                        raise_on_max_bytes=budget_limited_fetch,
                    )
                    if file is None:
                        file = self._fetch_from_qq(
                            h, group, fetch_max_bytes, budget_limited_fetch
                        )
                except ResponseTooLarge:
                    self._defer_all(group)
                    continue
                if file is None:
                    if reschedule_misses:
                        self._reschedule_all(group)
                    continue

                payload_size = _file_size(file)
                if budget > 0 and retained_bytes + payload_size > budget:
                    log.info(
                        "worker temp budget would be exceeded for hash=%s "
                        "size=%d retained=%d budget=%d; deferring %d rows",
                        h, payload_size, retained_bytes, budget, len(group),
                    )
                    close_and_unlink(file)
                    self._defer_all(group)
                    continue

                retained_bytes += payload_size
                payloads[h] = file

            self._deliver_rows(
                [r for h in sorted(payloads) for r in by_hash[h]],
                {h: file.name for h, file in payloads.items()},
            )
        finally:
            for file in payloads.values():
                close_and_unlink(file)

    def _fetch_from_qq(
        self,
        hash_: str,
        group: list[PendingRow],
        max_bytes: int,
        raise_on_max_bytes: bool,
    ):
        """Failures that kept an NT image URL can be downloaded from QQ
        with the newest rkey seen on a good image, which also works
        for expired URLs. The content must hash to the row's MD5."""
        rkey = self._usable_rkey()
        if rkey is None:
            return None
        urls: list[str] = []
        for r in group:
            url = nt_url_with_rkey(r.message_text, rkey)
            if url is not None and url not in urls:
                urls.append(url)
        for url in urls[:_NT_TRIES_PER_HASH]:
            if self._should_stop():
                return None
            # No request_headers: those are credentials for the backup server.
            file = fetch_sync(
                url,
                timeout=self.cfg.worker_timeout_seconds,
                max_bytes=max_bytes,
                raise_on_max_bytes=raise_on_max_bytes,
            )
            if file is None:
                continue
            if file_md5(file.name) != hash_:
                log.warning("QQ image for hash=%s has different content; dropped", hash_)
                close_and_unlink(file)
                continue
            log.info("fetched hash=%s from QQ with a fresh rkey", hash_)
            if self.upload_callback is not None:
                try:
                    self.upload_callback(hash_, file.name)
                except Exception:
                    log.exception("upload handling failed for hash=%s", hash_)
            return file
        return None

    def _deliver_rows(self, rows: list[PendingRow], paths: dict[str, str]) -> int:
        """Deliver rows under the throttle. Returns how many were deferred
        because their chat woke up meanwhile."""
        deferred = 0
        for r in _fair_delivery_order(rows):
            if self._should_stop():
                break
            path = paths.get(r.hash)
            if path is None:
                continue
            self._wait_for_edit_slot(r)
            if self._should_stop():
                break
            # The chat may have woken up while the row waited for its slot.
            if self._defer_if_busy(r):
                deferred += 1
                continue

            try:
                with open(path, "rb") as fresh_file:
                    ok = self.edit_callback(r, fresh_file)
            except Exception:
                log.exception("edit callback raised for row %s", r.id)
                ok = False

            if ok:
                self.queue.remove(r.id)
            elif not self._should_stop():
                # Treat as transient: bump and reschedule
                self._reschedule_one(r)
        return deferred

    def _reschedule_all(self, rows: list[PendingRow]) -> None:
        for r in rows:
            self._reschedule_one(r)

    def _defer_all(self, rows: list[PendingRow]) -> None:
        next_at = time.time() + max(1, int(self.cfg.poll_interval_seconds))
        for r in rows:
            self.queue.defer(r.id, next_at)

    def _defer_if_busy(self, row: PendingRow) -> bool:
        """Push the row back until its chat has been quiet long enough.
        Returns True if it was deferred."""
        quiet = float(self.cfg.fill_quiet_seconds)
        last = self._chat_activity.get(_chat_key(row))
        if quiet <= 0 or last is None:
            return False
        wait = quiet - (time.monotonic() - last)
        if wait <= 0:
            return False
        self.queue.defer(row.id, time.time() + wait)
        return True

    def _reschedule_one(self, r: PendingRow) -> None:
        new_attempts = r.attempts + 1
        delay = self.cfg.next_delay(new_attempts)
        if delay is None:
            log.info(
                "giving up on hash=%s msg=%s after %d attempts",
                r.hash, r.msg_uid, new_attempts,
            )
            self.queue.remove(r.id)
            return
        next_at = time.time() + delay
        self.queue.reschedule(r.id, new_attempts, next_at)

    def _wait_for_edit_slot(self, row: PendingRow) -> None:
        while not self._should_stop():
            now = time.monotonic()
            global_wait = _rate_limit_wait(
                self._edit_times_global, now, int(self.cfg.edit_rate_limit),
                float(self.cfg.edit_rate_window_seconds),
            )
            chat_key = _chat_key(row)
            chat_wait = _rate_limit_wait(
                self._edit_times_by_chat[chat_key], now,
                int(self.cfg.edit_per_chat_rate_limit),
                float(self.cfg.edit_per_chat_rate_window_seconds),
            )
            wait_seconds = max(global_wait, chat_wait)
            if wait_seconds <= 0:
                self._edit_times_global.append(now)
                self._edit_times_by_chat[chat_key].append(now)
                return

            log.debug(
                "rate limiting fallback edits before chat=%s; waiting %.1fs",
                row.chat_uid, wait_seconds,
            )
            self._sleep(wait_seconds)


def _group_by_hash(rows: list[PendingRow]) -> dict[str, list[PendingRow]]:
    by_hash: dict[str, list[PendingRow]] = {}
    for row in rows:
        by_hash.setdefault(row.hash, []).append(row)
    return by_hash


def _fair_delivery_order(rows) -> list[PendingRow]:
    by_chat: dict[str, deque[PendingRow]] = defaultdict(deque)
    for row in sorted(rows, key=lambda r: (r.hash, r.next_try_at, r.id)):
        by_chat[_chat_key(row)].append(row)

    chats = deque(
        sorted(
            by_chat,
            key=lambda chat: (
                by_chat[chat][0].next_try_at,
                by_chat[chat][0].hash,
                chat,
            ),
        )
    )
    ordered: list[PendingRow] = []
    while chats:
        chat = chats.popleft()
        chat_rows = by_chat[chat]
        ordered.append(chat_rows.popleft())
        if chat_rows:
            chats.append(chat)
    return ordered


def _chat_key(row: PendingRow) -> str:
    return f"{row.chat_module_id}:{row.chat_uid}"


def _file_size(file) -> int:
    try:
        return os.fstat(file.fileno()).st_size
    except Exception:
        pos = file.tell()
        file.seek(0, os.SEEK_END)
        size = file.tell()
        file.seek(pos)
        return size


def _worker_temp_budget(cfg: Config) -> int:
    budget = int(cfg.worker_temp_budget_bytes)
    if budget <= 0:
        return DEFAULT_WORKER_TEMP_BUDGET_BYTES
    return budget


def _rate_limit_wait(
    timestamps: deque[float],
    now: float,
    limit: int,
    window_seconds: float,
) -> float:
    if limit <= 0 or window_seconds <= 0:
        timestamps.clear()
        return 0.0
    while timestamps and now - timestamps[0] >= window_seconds:
        timestamps.popleft()
    if len(timestamps) < limit:
        return 0.0
    return window_seconds - (now - timestamps[0])
