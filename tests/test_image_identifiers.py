import base64
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from test_middleware_lifecycle import middleware_module
from test_upload_and_fill import message

Config = middleware_module.Config
Queue = middleware_module.Queue
MsgType = middleware_module.MsgType
QQImageFallbackMiddleware = middleware_module.QQImageFallbackMiddleware

MD5 = "0123456789abcdef0123456789abcdef"
UPLOAD_TIME = 1_766_000_000


def make_fileid(upload_time: int) -> str:
    """A fileid whose protobuf field 5 holds the upload time in us."""
    def varint(n):
        out = bytearray()
        while True:
            out.append((n & 0x7F) | (0x80 if n > 0x7F else 0))
            n >>= 7
            if not n:
                return bytes(out)

    raw = b"\x12\x04abcd" + b"\x28" + varint(upload_time * 1_000_000)
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


FILEID = make_fileid(UPLOAD_TIME)
NT_URL = (
    "https://multimedia.nt.qq.com.cn/download"
    f"?appid=1407&fileid={FILEID}&rkey=SECRETRKEY&spec=0"
)
LEGACY_URL = "https://gchat.qpic.cn/gchatpic_new/1/1-1-" + MD5.upper() + "/0?term=2"
FAILURE = "[Image download failed locally, but receiving platform may still be able to load it]\n"
NT_ROW = (MD5, "1407", FILEID, UPLOAD_TIME, "milkice.qq", "group_1", "group_1_100")
LEGACY_ROW = (MD5, "", "", None, "milkice.qq", "group_1", "group_1_100")


class IdentifierTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.queue = Queue(Path(self.tmp.name) / "queue.sqlite")
        self.addCleanup(self.queue.close)
        cfg = Config(
            server_base_url="https://img.example.com/img",
            sync_attempt_on_arrival=False,
        )
        with (
            patch.object(Config, "load", return_value=cfg),
            patch.object(middleware_module, "Queue", return_value=self.queue),
        ):
            self.mw = QQImageFallbackMiddleware()
        self.mw._started = True

    def rows(self):
        return self.queue._con.execute(
            "SELECT md5, appid, fileid, fileid_time, chat_module_id, chat_uid, msg_uid"
            " FROM image_sighting ORDER BY id"
        ).fetchall()

    def assert_no_rkey_stored(self):
        stored = self.queue._con.execute("SELECT * FROM image_sighting").fetchall()
        self.assertNotIn("SECRETRKEY", json.dumps(stored))

    def good(self, url):
        msg = message(MsgType.Image, filename=f"{MD5}.image.png")
        msg.vendor_specific = {"qq_image_url": url}
        return msg

    def test_good_nt_image_keeps_fileid_without_rkey(self):
        msg = self.good(NT_URL)
        self.assertIs(self.mw.process_message(msg), msg)

        self.assertEqual(self.rows(), [NT_ROW])
        self.assert_no_rkey_stored()

    def test_good_legacy_image_keeps_md5_only(self):
        self.mw.process_message(self.good(LEGACY_URL))

        self.assertEqual(self.rows(), [LEGACY_ROW])

    def test_nt_failure_takes_ids_from_text(self):
        msg = message(MsgType.Text, FAILURE + NT_URL, filename=f"{MD5}.image")
        self.mw.process_message(msg)

        self.assertEqual(self.rows(), [NT_ROW])
        self.assert_no_rkey_stored()

    def test_nt_failure_takes_ids_from_the_unshown_address(self):
        msg = message(MsgType.Text, "[Image download failed]", filename=f"{MD5}.image")
        msg.vendor_specific = {"qq_image_url": NT_URL}
        self.mw.process_message(msg)

        self.assertEqual(self.rows(), [NT_ROW])
        self.assert_no_rkey_stored()

    def test_failure_without_a_name_takes_the_md5_from_its_address(self):
        for text, vendor_specific in (
            (FAILURE + LEGACY_URL, {}),
            ("[Image download failed]", {"qq_image_url": LEGACY_URL}),
        ):
            with self.subTest(text=text):
                self.queue._con.execute("DELETE FROM pending")
                msg = message(MsgType.Text, text)
                msg.vendor_specific = vendor_specific
                self.mw.process_message(msg)

                self.assertEqual([row.hash for row in self.queue.all_pending()], [MD5])

    def test_legacy_failure_keeps_md5_only(self):
        msg = message(MsgType.Text, FAILURE + LEGACY_URL, filename=f"{MD5}.image")
        self.mw.process_message(msg)

        self.assertEqual(self.rows(), [LEGACY_ROW])

    def test_same_sighting_is_stored_once(self):
        self.mw.process_message(self.good(NT_URL))
        self.mw.process_message(self.good(NT_URL))

        self.assertEqual(len(self.rows()), 1)

    def test_write_error_does_not_stop_message(self):
        self.queue.add_sightings = lambda _: 1 / 0
        msg = self.good(NT_URL)

        with self.assertLogs(middleware_module.log, "ERROR") as logs:
            out = self.mw.process_message(msg)

        self.assertIs(out, msg)
        self.assertNotIn("SECRETRKEY", "\n".join(logs.output))


if __name__ == "__main__":
    unittest.main()
