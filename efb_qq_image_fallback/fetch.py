"""Fetch fallback URL. Returns a temp file on HTTP 200, None otherwise.

Sync and async variants — sync is used by the worker thread, async by the
optional arrival-time fetch from the middleware's process_message.
"""
from __future__ import annotations

import logging
import os
import re
import tempfile
from typing import IO, Optional
from urllib.parse import parse_qs, urlsplit

import httpx

log = logging.getLogger(__name__)

_RKEY_PARAM = re.compile(r"(?<=[?&])rkey=([^&\s]*)")
_URL_IN_TEXT = re.compile(r"https?://\S+")
_NT_HOST_SUFFIXES = (".qpic.cn", ".qq.com.cn")


def _redact(text: object) -> str:
    return _RKEY_PARAM.sub("rkey=<redacted>", str(text))


def rkey_of_1407_url(url: str) -> Optional[str]:
    """The raw rkey of a group NT image URL (appid=1407), or None."""
    query = parse_qs(urlsplit(url).query)
    if query.get("appid") != ["1407"]:
        return None
    match = _RKEY_PARAM.search(url)
    return match.group(1) if match and match.group(1) else None


def nt_url_with_rkey(text: str, rkey: str) -> Optional[str]:
    """The QQ NT group image URL found in text with its rkey replaced by
    rkey, or None if text holds no such URL (appid=1407, fileid, QQ host)."""
    m = _URL_IN_TEXT.search(text or "")
    if not m:
        return None
    url = m.group(0)
    parts = urlsplit(url)
    query = parse_qs(parts.query)
    host = parts.hostname or ""
    if (
        query.get("appid") != ["1407"]
        or not query.get("fileid")
        or not host.endswith(_NT_HOST_SUFFIXES)
    ):
        return None
    if _RKEY_PARAM.search(url):
        return _RKEY_PARAM.sub(lambda _: f"rkey={rkey}", url, count=1)
    return f"{url}&rkey={rkey}"


class ResponseTooLarge(Exception):
    pass


def close_and_unlink(file: IO) -> None:
    name = getattr(file, "name", None)
    try:
        file.close()
    finally:
        if isinstance(name, str):
            try:
                os.unlink(name)
            except FileNotFoundError:
                pass
            except OSError:
                log.debug("failed to unlink temp file %s", name, exc_info=True)


def build_url(server_base: str, hash_: str) -> str:
    base = server_base.rstrip("/")
    return f"{base}/{hash_[:2]}/{hash_[2:4]}/{hash_}"


def _store_stream(
    resp: httpx.Response, max_bytes: int, raise_on_max_bytes: bool = False
) -> Optional[IO]:
    tmp = tempfile.NamedTemporaryFile(prefix="qqimg-fb-", delete=False)
    total = 0
    try:
        for chunk in resp.iter_bytes():
            total += len(chunk)
            if max_bytes > 0 and total > max_bytes:
                close_and_unlink(tmp)
                log.warning("fallback response exceeded max_bytes=%d", max_bytes)
                if raise_on_max_bytes:
                    raise ResponseTooLarge()
                return None
            tmp.write(chunk)
        if total == 0:
            close_and_unlink(tmp)
            return None
        tmp.seek(0)
        return tmp
    except Exception:
        close_and_unlink(tmp)
        raise


def fetch_sync(
    url: str,
    timeout: float,
    max_bytes: int = 0,
    headers: Optional[dict] = None,
    raise_on_max_bytes: bool = False,
) -> Optional[IO]:
    try:
        with httpx.Client(timeout=timeout, follow_redirects=True) as client:
            with client.stream("GET", url, headers=headers or {}) as resp:
                if resp.status_code == 404:
                    log.debug("fallback 404 for %s", _redact(url))
                    return None
                if resp.status_code != 200:
                    log.info("fallback HTTP %d for %s", resp.status_code, _redact(url))
                    return None
                return _store_stream(resp, max_bytes, raise_on_max_bytes)
    except ResponseTooLarge:
        raise
    except httpx.HTTPError as e:
        log.info("fallback fetch error for %s: %s", _redact(url), _redact(e))
        return None
    except Exception as e:
        log.warning("fallback unexpected error for %s: %s", _redact(url), _redact(e))
        return None


async def _store_stream_async(
    resp: httpx.Response, max_bytes: int
) -> Optional[IO]:
    tmp = tempfile.NamedTemporaryFile(prefix="qqimg-fb-", delete=False)
    total = 0
    try:
        async for chunk in resp.aiter_bytes():
            total += len(chunk)
            if max_bytes > 0 and total > max_bytes:
                close_and_unlink(tmp)
                return None
            tmp.write(chunk)
        if total == 0:
            close_and_unlink(tmp)
            return None
        tmp.seek(0)
        return tmp
    except Exception:
        close_and_unlink(tmp)
        raise


async def fetch_async(
    url: str, timeout: float, max_bytes: int = 0, headers: Optional[dict] = None,
) -> Optional[IO]:
    try:
        async with httpx.AsyncClient(timeout=timeout, follow_redirects=True) as c:
            async with c.stream("GET", url, headers=headers or {}) as resp:
                if resp.status_code == 404:
                    return None
                if resp.status_code != 200:
                    log.info("fallback HTTP %d for %s", resp.status_code, _redact(url))
                    return None
                return await _store_stream_async(resp, max_bytes)
    except httpx.HTTPError as e:
        log.info("fallback fetch error for %s: %s", _redact(url), _redact(e))
        return None
    except Exception as e:
        log.warning("fallback unexpected error for %s: %s", _redact(url), _redact(e))
        return None
