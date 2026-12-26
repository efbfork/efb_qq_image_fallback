"""Fetch fallback URL. Returns a temp file on HTTP 200, None otherwise.

Sync and async variants — sync is used by the worker thread, async by the
optional arrival-time fetch from the middleware's process_message.
"""
from __future__ import annotations

import base64
import logging
import os
import re
import tempfile
from typing import IO, Optional
from urllib.parse import parse_qs, urlsplit

import httpx

log = logging.getLogger(__name__)

_RKEY_PARAM = re.compile(r"(?<=[?&])rkey=([^&\s]*)")
_APPID_PARAM = re.compile(r"(?<=[?&])appid=[^&\s]*")
_URL_IN_TEXT = re.compile(r"https?://\S+")
_NT_HOST_SUFFIXES = (".qpic.cn", ".qq.com.cn")
_APPID = re.compile(r"[0-9]+")
_FILEID = re.compile(r"[A-Za-z0-9_-]+")
_SHOP_STICKER_URL = re.compile(r"https?://gxh\.vip\.qq\.com/\S*/([0-9a-f]{32})/[^/\s]+")

# What Chrome on an Android phone sends with every request to an https address.
# The QQ plugin has the same values in its Utils.py. Accept is left out on purpose:
# with a browser's, QQ might convert the picture, and its MD5 would no longer match.
BROWSER_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Linux; Android 10; K) AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/160.0.0.0 Mobile Safari/537.36",
    "Accept-Language": "zh-CN,zh;q=0.9",
    "sec-ch-ua": '"Chromium";v="160", "Google Chrome";v="160", "Not)A;Brand";v="99"',
    "sec-ch-ua-mobile": "?1",
    "sec-ch-ua-platform": '"Android"',
}


def _browser_headers(url: str) -> dict:
    """BROWSER_HEADERS. Browsers send the sec-ch-ua ones over https only."""
    if url.startswith("https:"):
        return BROWSER_HEADERS
    return {k: v for k, v in BROWSER_HEADERS.items() if not k.startswith("sec-")}


def redact(text: object) -> str:
    return _RKEY_PARAM.sub("rkey=<redacted>", str(text))


def rkey_of_1407_url(url: str) -> Optional[str]:
    """The raw rkey of a group NT image URL, or None. The URL and its fileid
    must both say 1407: with a wrong label the kind of the rkey is unknown."""
    query = parse_qs(urlsplit(url).query)
    if query.get("appid") != ["1407"] or not _is_1407_file(query):
        return None
    match = _RKEY_PARAM.search(url)
    return match.group(1) if match and match.group(1) else None


def _is_1407_file(query: dict[str, list[str]]) -> bool:
    """Whether the image of an NT URL opens with appid=1407 and its rkey. The
    appid inside the fileid (field 4) decides, as the URL's own can be wrong;
    that one counts only if the fileid holds none."""
    appid = _fileid_number((query.get("fileid") or [""])[0], 4)
    if appid in (1406, 1407):
        return appid == 1407
    return query.get("appid") == ["1407"]


def fileid_upload_time(fileid: str) -> Optional[int]:
    """The upload time (unix seconds) inside an NT fileid (field 5, in us),
    or None."""
    return (_fileid_number(fileid, 5) or 0) // 1_000_000 or None


def _fileid_number(fileid: str, wanted: int) -> int | None:
    """The number in field wanted of an NT fileid, which is urlsafe base64
    of a protobuf, or None."""
    try:
        data = base64.urlsafe_b64decode(fileid + "=" * (-len(fileid) % 4))
        i = 0

        def varint() -> int:
            nonlocal i
            result = shift = 0
            while True:
                byte = data[i]
                i += 1
                result |= (byte & 0x7F) << shift
                shift += 7
                if byte < 0x80:
                    return result

        while i < len(data):
            key = varint()
            field, wire = key >> 3, key & 7
            if wire == 0:
                value = varint()
                if field == wanted:
                    return value
            elif wire == 2:
                length = varint()
                i += length
            elif wire == 5:
                i += 4
            elif wire == 1:
                i += 8
            else:
                return None
    except (ValueError, IndexError):
        pass
    return None


def is_nt_ids(appid: str, fileid: str) -> bool:
    """Whether appid and fileid have the shape of QQ NT image identifiers
    (so neither can carry an rkey or anything else)."""
    return bool(_APPID.fullmatch(appid) and _FILEID.fullmatch(fileid))


def nt_ids_of_url(url: str) -> Optional[tuple[str, str]]:
    """(appid, fileid) of a QQ NT image URL, without its rkey, or None."""
    query = parse_qs(urlsplit(url).query)
    appid, fileid = query.get("appid"), query.get("fileid")
    if not appid or not fileid or not is_nt_ids(appid[0], fileid[0]):
        return None
    return appid[0], fileid[0]


def nt_url_with_rkey(text: str, rkey: str) -> Optional[str]:
    """The QQ NT group image URL found in text, as appid=1407 and with its rkey
    replaced by rkey, or None if text holds no such URL (1407 file, QQ host)."""
    m = _URL_IN_TEXT.search(text or "")
    if not m:
        return None
    url = m.group(0)
    parts = urlsplit(url)
    query = parse_qs(parts.query)
    host = parts.hostname or ""
    if (
        not _is_1407_file(query)
        or not query.get("fileid")
        or not host.endswith(_NT_HOST_SUFFIXES)
    ):
        return None
    url = _APPID_PARAM.sub("appid=1407", url, count=1)
    if _RKEY_PARAM.search(url):
        return _RKEY_PARAM.sub(lambda _: f"rkey={rkey}", url, count=1)
    return f"{url}&rkey={rkey}"


def shop_sticker_id(url: str | None) -> str | None:
    """The id in the address of a QQ shop sticker (not its picture's MD5),
    or None for any other address."""
    match = _SHOP_STICKER_URL.fullmatch(url or "")
    return match.group(1) if match else None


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
    # Deleted when closed. An arrival-time hit hands the file to the master,
    # and closing it is the only sign that the master is done with it.
    tmp = tempfile.NamedTemporaryFile(prefix="qqimg-fb-")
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
    """headers are those for the backup server. A request without them is one to QQ."""
    if headers is None:
        headers = _browser_headers(url)
    try:
        with httpx.Client(timeout=timeout, follow_redirects=True) as client:
            with client.stream("GET", url, headers=headers) as resp:
                if resp.status_code == 404:
                    log.debug("fallback 404 for %s", redact(url))
                    # QQ has only a still picture of some shop stickers.
                    still = url.replace("/raw300.gif", "/300x300.png")
                    if still != url and shop_sticker_id(url):
                        return fetch_sync(still, timeout, max_bytes, headers, raise_on_max_bytes)
                    return None
                if resp.status_code != 200:
                    log.info("fallback HTTP %d for %s", resp.status_code, redact(url))
                    return None
                return _store_stream(resp, max_bytes, raise_on_max_bytes)
    except ResponseTooLarge:
        raise
    except httpx.HTTPError as e:
        log.info("fallback fetch error for %s: %s", redact(url), redact(e))
        return None
    except Exception as e:
        log.warning("fallback unexpected error for %s: %s", redact(url), redact(e))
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
    if headers is None:
        headers = _browser_headers(url)
    try:
        async with httpx.AsyncClient(timeout=timeout, follow_redirects=True) as c:
            async with c.stream("GET", url, headers=headers) as resp:
                if resp.status_code == 404:
                    return None
                if resp.status_code != 200:
                    log.info("fallback HTTP %d for %s", resp.status_code, redact(url))
                    return None
                return await _store_stream_async(resp, max_bytes)
    except httpx.HTTPError as e:
        log.info("fallback fetch error for %s: %s", redact(url), redact(e))
        return None
    except Exception as e:
        log.warning("fallback unexpected error for %s: %s", redact(url), redact(e))
        return None
