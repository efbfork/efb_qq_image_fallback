"""Background upload of received QQ images to the backup server.

The slave thread only copies the image to a folder and queues it; this
thread checks the backup server with HEAD and PUTs the image over WebDAV
when it is missing, creating parent collections if needed. An image stays
in the folder until that is done, also through a restart.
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
from pathlib import Path
from typing import Callable

import httpx

from .config import Config
from .fetch import build_url

log = logging.getLogger(__name__)

# Images waiting for upload (~0.6 MB each on average, so a full folder
# takes ~0.6 GB).
_QUEUE_SIZE = 1000
# After a failed upload the server is left alone for this long.
_RETRY_SECONDS = 300
# An image whose upload still fails this long after its arrival is dropped.
_GIVE_UP_SECONDS = 7 * 24 * 60 * 60
# Added to the file name of an image before it is sent. If that is cut off,
# the server may keep a piece of it, which HEAD cannot tell from the image.
_BEGUN = ".begun"


def copy_to_temp(src_path: str, folder: Path | None = None) -> str | None:
    """Copy src_path to a new temp file and return its path, or None."""
    fd, path = tempfile.mkstemp(prefix="qqimg-copy-", dir=folder)
    try:
        with os.fdopen(fd, "wb") as dst, open(src_path, "rb") as src:
            shutil.copyfileobj(src, dst)
        return path
    except OSError:
        log.warning("failed to copy image %s", src_path, exc_info=True)
        unlink_quietly(path)
        return None


def unlink_quietly(path: str | Path) -> None:
    try:
        os.unlink(path)
    except OSError:
        pass


def file_md5(path: str | Path) -> str:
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
        folder: Path,
        should_stop: Callable[[], bool],
        name: str = "qqimg-fallback-uploader",
    ):
        super().__init__(name=name, daemon=True)
        self.cfg = cfg
        self._auth = (cfg.upload_user, password) if cfg.upload_user else None
        self.should_stop = should_stop
        # The waiting images, each named after its MD5.
        self._folder = folder
        folder.mkdir(exist_ok=True)
        self._jobs: queue.Queue[Path] = queue.Queue()
        for path in folder.iterdir():
            self._jobs.put(path)
        self._stop_event = threading.Event()

    def stop(self) -> None:
        self._stop_event.set()

    def _stopped(self) -> bool:
        return self._stop_event.is_set() or bool(self.should_stop())

    # --- called from the slave thread -----------------------------------

    def submit(self, hash_: str, src_path: str) -> None:
        """Queue a received image for upload. Copies the bytes now, as the
        master closes the original file after sending it."""
        waiting = os.listdir(self._folder)
        if any(name.startswith(hash_) for name in waiting):
            return
        if len(waiting) >= _QUEUE_SIZE:
            log.warning("upload queue full; not uploading hash=%s", hash_)
            return
        copy = copy_to_temp(src_path, self._folder)
        if copy is not None:
            self._jobs.put(Path(copy).rename(self._folder / hash_))

    # --- upload thread --------------------------------------------------

    def run(self) -> None:
        log.info(
            "image uploader started; target=%s, waiting=%d",
            self._url("").rstrip("/"), self._jobs.qsize(),
        )
        try:
            with httpx.Client(timeout=self.cfg.worker_timeout_seconds) as client:
                while not self._stopped():
                    try:
                        path = self._jobs.get(timeout=0.5)
                    except queue.Empty:
                        continue
                    try:
                        arrived = path.stat().st_mtime
                        if self._must_send(client, path):
                            path = path.rename(path.with_suffix(_BEGUN))
                            self._put(client, path)
                    except httpx.HTTPError as e:
                        log.info("upload failed for hash=%s: %s", path.stem, e)
                        if time.time() - arrived < _GIVE_UP_SECONDS:
                            self._jobs.put(path)
                            self._stop_event.wait(_RETRY_SECONDS)
                            continue
                    except Exception:
                        log.exception("upload failed for hash=%s", path.stem)
                    unlink_quietly(path)
        finally:
            log.info("image uploader stopped")

    def _must_send(self, client: httpx.Client, path: Path) -> bool:
        """Whether the image is whole and the server does not have it."""
        hash_ = path.stem
        if file_md5(path) != hash_:
            log.info("not uploading hash=%s: content MD5 differs", hash_)
            return False
        if path.suffix == _BEGUN:
            return True

        # The public read URL, without the WebDAV credentials.
        head = client.head(
            build_url(self.cfg.server_base_url, hash_),
            headers=self.cfg.request_headers,
        )
        if head.status_code == 200:
            return False
        if head.status_code != 404:
            raise httpx.HTTPError(f"HEAD {head.status_code}")
        return True

    def _put(self, client: httpx.Client, path: Path) -> None:
        hash_ = path.stem
        data = path.read_bytes()
        url = self._url(hash_)
        status = client.put(url, content=data, auth=self._auth).status_code
        if status in (404, 409):
            # Parent collection missing: create it, then retry once.
            for rel in (f"{hash_[:2]}/", f"{hash_[:2]}/{hash_[2:4]}/"):
                client.request("MKCOL", self._url(rel), auth=self._auth)
            status = client.put(url, content=data, auth=self._auth).status_code
        if status not in (200, 201, 204):
            raise httpx.HTTPError(f"PUT {status}")
        log.debug("uploaded hash=%s", hash_)

    def _url(self, rel: str) -> str:
        base = self.cfg.upload_webdav_url.rstrip("/")
        base_path = self.cfg.upload_base_path.strip("/")
        if base_path:
            base = f"{base}/{base_path}"
        if len(rel) == 32:
            rel = f"{rel[:2]}/{rel[2:4]}/{rel}"
        return f"{base}/{rel}"
