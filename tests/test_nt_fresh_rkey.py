import base64
import hashlib
import sys
import tempfile
import time
import types
import unittest
from pathlib import Path
from unittest.mock import patch

from test_middleware_lifecycle import middleware_module
from test_upload_and_fill import FakeUploader, message

Config = middleware_module.Config
Queue = middleware_module.Queue
MsgType = middleware_module.MsgType
QQImageFallbackMiddleware = middleware_module.QQImageFallbackMiddleware
RetryWorker = middleware_module.RetryWorker
worker_module = sys.modules["efb_qq_image_fallback.worker"]
fetch_module = sys.modules["efb_qq_image_fallback.fetch"]

IMAGE = b"\x89PNG fake nt image"
IMAGE_MD5 = hashlib.md5(IMAGE).hexdigest()
OLD_URL = "https://gchat.qpic.cn/download?appid=1407&fileid=EhTabc_-&rkey=OLD&spec=0"
FAILURE_TEXT = (
    "[Image download failed locally, but receiving platform may still be able "
    "to load it]\n" + OLD_URL
)


def nt_url(label: int, appid: int, rkey: str = "OLD") -> str:
    """An image URL labelled label whose fileid holds appid (field 4)."""
    raw = b"\x12\x04abcd\x20" + bytes([appid & 0x7F | 0x80, appid >> 7])
    fileid = base64.urlsafe_b64encode(raw).decode().rstrip("=")
    return (
        f"https://multimedia.nt.qq.com.cn/download?appid={label}&fileid={fileid}&rkey={rkey}"
    )


def temp_file(data: bytes):
    f = tempfile.NamedTemporaryFile(prefix="qqimg-fb-", delete=False)  # noqa: SIM115
    f.write(data)
    f.seek(0)
    return f


class NTFillTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.queue = Queue(Path(self.tmp.name) / "queue.sqlite")
        self.addCleanup(self.queue.close)
        cfg = Config(
            server_base_url="https://img.example.com/img",
            request_headers={"Authorization": "secret"},
        )
        self.sent = []
        self.uploaded = []
        self.worker = RetryWorker(
            cfg, self.queue, lambda row, f: self.sent.append((row, f.read())) or True,
            upload_callback=lambda h, p: self.uploaded.append((h, Path(p).read_bytes())),
        )
        self.requests = []
        self.qq_content = IMAGE

    def enqueue(self, text=FAILURE_TEXT, msg_uid="group_1_100"):
        self.queue.enqueue(
            hash_=IMAGE_MD5, msg_uid=msg_uid, chat_module_id="milkice.qq",
            chat_uid="group_1", message_text=text, author_uid="alice",
            author_name="Alice", author_alias=None, author_kind="member",
            original_url=None, first_try_at=0, kind="text",
        )

    def fake_fetch(self, url, **kwargs):
        self.requests.append((url, kwargs.get("headers")))
        if url.startswith("https://img.example.com/"):
            return None  # backup server miss
        return temp_file(self.qq_content)

    def run_refresh(self):
        with patch.object(worker_module, "fetch_sync", self.fake_fetch):
            self.worker.refresh_all_pending()

    def qq_requests(self):
        return [u for u, _ in self.requests if not u.startswith("https://img.example.com/")]

    def test_fresh_rkey_fills_row_and_uploads(self):
        self.enqueue()
        self.worker.note_rkey("FRESH")

        self.run_refresh()

        self.assertEqual(
            self.qq_requests(),
            ["https://gchat.qpic.cn/download?appid=1407&fileid=EhTabc_-&rkey=FRESH&spec=0"],
        )
        self.assertEqual([data for _, data in self.sent], [IMAGE])
        self.assertEqual(self.uploaded, [(IMAGE_MD5, IMAGE)])
        self.assertEqual(self.queue.count(), 0)
        # The backup server's credentials are not sent to QQ.
        self.assertEqual([h for u, h in self.requests if "qpic.cn" in u], [None])

    def test_1407_file_labelled_1406_is_asked_as_1407(self):
        self.enqueue("[Image download failed]\n" + nt_url(1406, 1407))
        self.worker.note_rkey("FRESH")

        self.run_refresh()

        self.assertEqual(self.qq_requests(), [nt_url(1407, 1407, "FRESH")])
        self.assertEqual([data for _, data in self.sent], [IMAGE])

    def test_1406_file_is_not_asked_with_the_1407_key(self):
        for label in (1406, 1407):
            self.enqueue(
                "[Image download failed]\n" + nt_url(label, 1406),
                msg_uid=f"group_1_{label}",
            )
        self.worker.note_rkey("FRESH")

        self.run_refresh()

        self.assertEqual(self.qq_requests(), [])

    def test_no_or_stale_rkey_makes_no_qq_request(self):
        self.enqueue()
        self.run_refresh()
        self.worker.note_rkey("FRESH")
        self.worker._fresh_rkey = ("FRESH", time.monotonic() - 51 * 60)
        self.run_refresh()

        self.assertEqual(self.qq_requests(), [])
        self.assertEqual(self.queue.count(), 1)

    def test_content_with_other_md5_is_not_filled(self):
        self.enqueue()
        self.worker.note_rkey("FRESH")
        self.qq_content = b"something else"

        self.run_refresh()

        self.assertEqual(len(self.qq_requests()), 1)
        self.assertEqual((self.sent, self.uploaded), ([], []))
        self.assertEqual(self.queue.count(), 1)

    def test_rows_without_nt_url_make_no_qq_request(self):
        self.enqueue("[Image download failed]", msg_uid="group_1_1")
        self.enqueue(
            "[Image download failed]\nhttps://gchat.qpic.cn/gchatpic_new/0/0-0-"
            + IMAGE_MD5.upper() + "/0?term=3",
            msg_uid="group_1_2",
        )
        self.enqueue(
            "[x]\nhttps://evil.example.com/download?appid=1407&fileid=a&rkey=OLD",
            msg_uid="group_1_3",
        )
        self.worker.note_rkey("FRESH")

        self.run_refresh()

        self.assertEqual(self.qq_requests(), [])

    def test_good_1407_image_provides_the_rkey(self):
        cfg = Config(server_base_url="https://img.example.com/img",
                     sync_attempt_on_arrival=False)
        with (
            patch.object(Config, "load", return_value=cfg),
            patch.object(middleware_module, "Queue", return_value=self.queue),
        ):
            mw = QQImageFallbackMiddleware()
        mw._started = True
        mw.worker = self.worker
        mw.uploader = FakeUploader()
        src = Path(self.tmp.name) / "good"
        src.write_bytes(IMAGE)
        msg = message(MsgType.Image, filename=f"{IMAGE_MD5}.image.png", path=str(src))
        msg.vendor_specific = {
            "qq_image_url": "https://gchat.qpic.cn/download?appid=1407&fileid=F&rkey=NEWEST&spec=0"
        }
        msg.chat = types.SimpleNamespace(module_id="milkice.qq", uid="g")

        mw.process_message(msg)
        msg.file.close()

        self.assertEqual(self.worker._usable_rkey(), "NEWEST")

    def test_rkey_is_taken_only_if_label_and_file_are_1407(self):
        for label, appid, rkey in (
            (1407, 1407, "KEY"), (1406, 1407, None), (1407, 1406, None),
        ):
            with self.subTest(label=label, appid=appid):
                self.assertEqual(
                    fetch_module.rkey_of_1407_url(nt_url(label, appid, "KEY")), rkey
                )


if __name__ == "__main__":
    unittest.main()
