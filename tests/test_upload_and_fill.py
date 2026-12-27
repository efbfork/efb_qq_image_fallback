import functools
import hashlib
import multiprocessing
import os
import sys
import tempfile
import threading
import time
import types
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import ClassVar
from unittest.mock import patch

from efb_qq_image_fallback.db import PendingRow, database
from peewee import OperationalError
from test_middleware_lifecycle import middleware_module

Config = middleware_module.Config
Queue = middleware_module.Queue
MsgType = middleware_module.MsgType
QQImageFallbackMiddleware = middleware_module.QQImageFallbackMiddleware
RetryWorker = middleware_module.RetryWorker
Uploader = middleware_module.Uploader
fetch_module = sys.modules["efb_qq_image_fallback.fetch"]
upload_module = sys.modules["efb_qq_image_fallback.upload"]
worker_module = sys.modules["efb_qq_image_fallback.worker"]

IMAGE = b"GIF89a fake image bytes"
IMAGE_MD5 = hashlib.md5(IMAGE).hexdigest()
FAILURE_WITH_LINK = (
    "[Image download failed locally, but receiving platform may still be able to load it]\n"
    "https://multimedia.nt.qq.com.cn/download?appid=1407&fileid=abc&rkey=def"
)
STICKER_MARK = "blueset.telegram.qq_sticker"  # as the QQ slave sets it and ETM reads it
SHOP_ID = "c47badad66f4e29d83d058e2b816f3a8"
SHOP_URL = f"https://gxh.vip.qq.com/club/item/parcel/item/c4/{SHOP_ID}/raw300.gif"


class FakeChat:
    def __init__(self, uid="group_1"):
        self.uid = uid
        self.module_id = "milkice.qq"

    def get_member(self, uid):
        return types.SimpleNamespace(uid=uid, name="Alice")


class FakeSlave:
    def __init__(self, chat):
        self.chat = chat

    def get_chat(self, uid):
        return self.chat


class FakeUploader:
    def __init__(self):
        self.submitted = []

    def submit(self, hash_, path):
        self.submitted.append((hash_, path))


def backup_server_hit(*_args, **_kwargs):
    """fetch_sync for an image the backup server has."""
    return fetch_module._store_stream(
        types.SimpleNamespace(iter_bytes=lambda: [IMAGE]), max_bytes=0
    )


def message(type_, text="", filename=None, path=None, uid="group_1_100"):
    msg = middleware_module.Message()
    msg.type = type_
    msg.text = text
    msg.filename = filename
    msg.path = path
    msg.file = open(path, "rb") if path else None  # noqa: SIM115
    msg.uid = uid
    msg.chat = FakeChat()
    msg.author = types.SimpleNamespace(uid="alice", name="Alice", alias=None)
    return msg


class MiddlewareFillTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        cfg = Config(
            server_base_url="https://img.example.com/img",
            sync_attempt_on_arrival=False,
            fill_quiet_seconds=0,
        )
        with patch.object(Config, "load", return_value=cfg):
            self.mw = QQImageFallbackMiddleware()
        self.queue = self.mw.queue
        # Threads are not started; the test drives the worker directly.
        self.mw._started = True
        self.mw.worker = RetryWorker(cfg, self.queue, self.mw._deliver_edit)
        self.mw.uploader = FakeUploader()
        self.sent = []
        self.chat = FakeChat()
        coordinator = types.SimpleNamespace(
            slaves={"milkice.qq": FakeSlave(self.chat)},
            master="master",
            send_message=self.sent.append,
        )
        patcher = patch.object(middleware_module, "coordinator", coordinator)
        patcher.start()
        self.addCleanup(patcher.stop)

    def tearDown(self):
        self.tmp.cleanup()

    def image_file(self):
        path = self.dir / "slave-download"
        path.write_bytes(IMAGE)
        return str(path)

    def test_failure_text_stays_and_is_queued_by_filename_md5(self):
        # The URL holds another 32-hex run; the filename MD5 wins.
        text = "[Image download failed locally]\nhttps://x/" + "f" * 32
        msg = message(MsgType.Text, text, filename=f"{IMAGE_MD5.upper()}.image")

        out = self.mw.process_message(msg)

        self.assertIs(out, msg)
        self.assertEqual(out.type, MsgType.Text)
        self.assertEqual(out.text, text)
        rows = self.queue.pending_by_hashes([IMAGE_MD5])
        self.assertEqual([(r.msg_uid, r.kind) for r in rows], [("group_1_100", "text")])

    def test_good_image_is_uploaded_and_fills_earlier_failure_with_reply(self):
        self.mw.process_message(
            message(MsgType.Text, "[Image download failed]", filename=f"{IMAGE_MD5}.image")
        )
        src = self.image_file()
        good = message(MsgType.Animation, filename=f"{IMAGE_MD5}.image.gif",
                       path=src, uid="group_2_7")

        self.assertIs(self.mw.process_message(good), good)
        good.file.close()
        os.unlink(src)  # the master closes and drops the original
        self.mw.worker._fill_from_local_files()

        self.assertEqual(self.mw.uploader.submitted, [(IMAGE_MD5, src)])
        self.assertEqual(len(self.sent), 1)
        reply = self.sent[0]
        self.assertEqual(reply.target.uid, "group_1_100")
        self.assertIs(reply.target.chat, self.chat)
        self.assertFalse(getattr(reply, "edit", False))
        self.assertEqual(reply.text, "")
        self.assertEqual(reply.uid, "group_1_100.fill")
        self.assertEqual(self.queue.count(), 0)

    def test_good_copy_in_busy_chat_fills_once_the_chat_is_quiet(self):
        self.mw.cfg.fill_quiet_seconds = 180
        self.mw.process_message(
            message(MsgType.Text, "[Image download failed]", filename=f"{IMAGE_MD5}.image")
        )
        # The image is sent again, fine, in the same chat.
        good = message(MsgType.Image, filename=f"{IMAGE_MD5}.image.png",
                       path=self.image_file(), uid="group_1_101")
        self.mw.process_message(good)
        good.file.close()

        self.mw.worker._fill_from_local_files()
        self.assertEqual(self.sent, [])
        self.assertEqual(self.queue.count(), 1)

        self.mw.worker._chat_activity["milkice.qq:group_1"] -= 180
        self.mw.worker._fill_from_local_files()
        self.assertEqual([m.target.uid for m in self.sent], ["group_1_100"])
        self.assertEqual(self.queue.count(), 0)
        self.assertTrue(self.mw.worker._local_files.empty())

    def test_good_copy_is_dropped_when_the_chat_stays_busy(self):
        self.mw.cfg.fill_quiet_seconds = 180
        self.mw.process_message(
            message(MsgType.Text, "[Image download failed]", filename=f"{IMAGE_MD5}.image")
        )
        copy = self.dir / "copy"
        copy.write_bytes(IMAGE)
        self.mw.worker.offer_file(IMAGE_MD5, str(copy))

        with patch.dict(RetryWorker.run.__globals__, {"_LOCAL_FILE_MAX_HOLD": 0}):
            self.mw.worker._fill_from_local_files()

        self.assertFalse(copy.exists())
        self.assertTrue(self.mw.worker._local_files.empty())
        self.assertEqual(self.queue.count(), 1)

    def arrival_hit(self, text="[Image download failed]"):
        self.mw.cfg.sync_attempt_on_arrival = True
        failure = message(MsgType.Text, text, filename=f"{IMAGE_MD5}.image")
        with patch.object(middleware_module, "fetch_sync", backup_server_hit):
            return self.mw.process_message(failure)

    def test_arrival_hit_drops_the_failure_text_and_keeps_the_senders(self):
        for text, caption in (
            ("[Image download failed]", ""),
            (FAILURE_WITH_LINK, ""),
            (f"look\n{FAILURE_WITH_LINK}\nfrom https://x/y", "look\n\nfrom https://x/y"),
        ):
            with self.subTest(text=text):
                picture = self.arrival_hit(text)
                self.assertIn(picture.type, (MsgType.Image, MsgType.Animation))
                self.assertEqual(picture.text, caption)

    def test_arrival_miss_keeps_the_failure_text(self):
        self.mw.cfg.sync_attempt_on_arrival = True
        failure = message(MsgType.Text, FAILURE_WITH_LINK, filename=f"{IMAGE_MD5}.image")
        with patch.object(middleware_module, "fetch_sync", return_value=None):
            out = self.mw.process_message(failure)

        self.assertEqual((out.type, out.text), (MsgType.Text, FAILURE_WITH_LINK))
        [row] = self.queue.all_pending()
        self.assertEqual(row.message_text, FAILURE_WITH_LINK)

    def test_arrival_hit_file_stays_for_a_later_upload_then_goes(self):
        waiting = [self.arrival_hit()]
        path = Path(waiting[0].path)
        uploaded = []

        def upload():
            msg = waiting.pop()
            uploaded.append((msg.file.read(), Path(msg.path).read_bytes()))
            msg.file.close()

        thread = threading.Thread(target=upload)
        thread.start()
        thread.join()

        self.assertEqual(uploaded, [(IMAGE, IMAGE)])
        self.assertFalse(path.exists())

    def test_late_fill_file_goes_after_delivery_and_after_a_refusal(self):
        for refusal, rows_left in ((None, 0), (RuntimeError("refused"), 1)):
            with self.subTest(refusal=refusal):
                self.mw.process_message(message(
                    MsgType.Text, "[Image download failed]", filename=f"{IMAGE_MD5}.image"
                ))
                seen = []

                def send(msg, seen=seen, refusal=refusal):
                    seen.append((msg.path, Path(msg.path).read_bytes()))
                    if refusal:
                        raise refusal

                with (
                    patch.object(middleware_module.coordinator, "send_message", send),
                    patch.object(worker_module, "fetch_sync", backup_server_hit),
                ):
                    self.mw.worker.refresh_all_pending()

                [(path, content)] = seen
                self.assertEqual(content, IMAGE)
                self.assertFalse(Path(path).exists())
                self.assertEqual(self.queue.count(), rows_left)

    def test_late_fill_of_a_marked_failure_carries_the_sticker_mark(self):
        worker = self.mw.worker
        for vendor_specific, marked in (({STICKER_MARK: True}, True), ({}, False)):
            for deliver in (
                worker._tick,
                worker.refresh_all_pending,
                lambda: worker.refresh_pending_hashes([IMAGE_MD5]),
            ):
                with self.subTest(marked=marked, deliver=deliver):
                    failure = message(
                        MsgType.Text, "[Image download failed]", filename=f"{IMAGE_MD5}.image"
                    )
                    failure.vendor_specific = vendor_specific
                    self.mw.process_message(failure)
                    self.queue.defer(self.queue.all_pending()[0].id, 0)  # due now
                    with patch.object(worker_module, "fetch_sync", backup_server_hit):
                        deliver()

                    fill = self.sent.pop()
                    self.assertEqual(fill.target.uid, "group_1_100")
                    self.assertEqual(fill.vendor_specific.get(STICKER_MARK, False), marked)

    def test_failure_text_goes_on_when_it_cannot_be_queued(self):
        database.drop_tables([PendingRow])
        msg = message(MsgType.Text, "[Image download failed]", filename=f"{IMAGE_MD5}.image")

        with self.assertLogs("efb_qq_image_fallback.db", "ERROR"):
            self.assertIs(self.mw.process_message(msg), msg)

        database.create_tables([PendingRow])
        self.mw.process_message(msg)
        self.assertEqual(self.queue.count(), 1)

    def test_picture_is_sent_once_when_its_row_cannot_be_removed(self):
        def failure(uid):
            text = "[Image download failed]"
            return message(MsgType.Text, text, filename=f"{IMAGE_MD5}.image", uid=uid)

        self.mw.process_message(failure("first"))
        with patch.object(worker_module, "fetch_sync", backup_server_hit):
            with (
                patch.object(PendingRow, "delete", side_effect=OperationalError),
                self.assertRaises(OperationalError),
            ):
                self.mw.worker.refresh_all_pending()
            self.assertEqual(self.queue.count(), 1)

            self.mw.process_message(failure("second"))
            self.mw.worker.refresh_all_pending()

        self.assertEqual([fill.target.uid for fill in self.sent], ["first", "second"])
        self.assertEqual(self.queue.count(), 0)

    def test_failure_is_asked_at_qq_by_its_unshown_address(self):
        failure = message(MsgType.Text, "[Image download failed]", filename=f"{IMAGE_MD5}.image")
        failure.vendor_specific = {"qq_image_url": FAILURE_WITH_LINK.partition("\n")[2]}
        requests = []

        def fetch(url, **_):
            requests.append(url)
            return backup_server_hit() if "qq.com" in url else None

        self.mw.worker.note_rkey("FRESH")
        self.assertEqual(self.mw.process_message(failure).text, "[Image download failed]")
        with patch.object(worker_module, "fetch_sync", fetch):
            self.mw.worker.refresh_all_pending()

        self.assertEqual(
            requests[1:],
            ["https://multimedia.nt.qq.com.cn/download?appid=1407&fileid=abc&rkey=FRESH"],
        )
        [reply] = self.sent
        self.assertEqual((reply.target.uid, reply.target.text), ("group_1_100", failure.text))
        self.assertEqual(self.queue.count(), 0)

    def failed_shop_sticker(self):
        failure = message(MsgType.Text, "[drink tea]", filename=SHOP_ID)
        failure.vendor_specific = {"qq_image_url": SHOP_URL}
        return failure

    def test_failed_shop_sticker_is_retried_at_qq_and_edited_in_place(self):
        self.mw.cfg.sync_attempt_on_arrival = True
        self.mw.cfg.request_headers = {"Authorization": "secret"}
        requests, answers = [], [None, backup_server_hit()]

        def fetch(url, headers=None, **_):
            requests.append((url, headers))
            return answers.pop(0)

        with (
            patch.object(middleware_module, "fetch_sync", fetch),
            patch.object(worker_module, "fetch_sync", fetch),
        ):
            out = self.mw.process_message(self.failed_shop_sticker())
            self.assertEqual((out.type, out.text), (MsgType.Text, "[drink tea]"))
            self.assertEqual(requests, [])

            self.queue.defer(self.queue.all_pending()[0].id, 0)  # due now
            self.mw.worker._tick()
            self.assertEqual(self.sent, [])

            self.queue = self.mw.queue = self.mw.worker.queue = Queue()  # restart
            [row] = self.queue.all_pending()
            self.assertEqual(row.attempts, 1)
            self.assertAlmostEqual(
                row.next_try_at, time.time() + self.mw.cfg.retry_schedule_seconds[1], delta=30
            )
            self.queue.defer(row.id, 0)
            self.mw.worker._tick()

        # Neither the backup server nor its credentials were used.
        self.assertEqual(requests, [(SHOP_URL, None)] * 2)
        [edit] = self.sent
        self.assertEqual(edit.uid, "group_1_100")
        self.assertTrue(edit.edit and edit.edit_media and edit.vendor_specific["qqimg_fill"])
        self.assertEqual(self.queue.count(), 0)

    def test_still_picture_fills_a_shop_sticker_only_if_qq_has_no_gif(self):
        httpx = fetch_module.httpx
        still_url = SHOP_URL.replace("raw300.gif", "300x300.png")
        no_gif = httpx.Response(302, headers={"Location": "https://p.qpic.cn/raw300.gif"})
        for gif_answer, filled_with in (
            (no_gif, b"still"),
            (httpx.Response(200, content=IMAGE), IMAGE),
        ):
            with self.subTest(filled_with=filled_with):
                # No answer at first: that does not say whether there is a GIF.
                gif_answers = [httpx.ConnectTimeout("handshake timed out"), gif_answer]
                requests, fills = [], []

                def answer(request, gif_answers=gif_answers, requests=requests):
                    requests.append(str(request.url))
                    if request.url == SHOP_URL:
                        result = gif_answers.pop(0)
                        if isinstance(result, Exception):
                            raise result
                        return result
                    if request.url == still_url:
                        return httpx.Response(200, content=b"still")
                    return httpx.Response(404)

                def send(msg, fills=fills):
                    fills.append((msg.uid, msg.edit, Path(msg.path).read_bytes()))

                client = functools.partial(httpx.Client, transport=httpx.MockTransport(answer))
                self.mw.process_message(self.failed_shop_sticker())
                with (
                    patch.object(httpx, "Client", client),
                    patch.object(middleware_module.coordinator, "send_message", send),
                ):
                    self.mw.worker.refresh_all_pending()
                    self.assertEqual((requests, fills), ([SHOP_URL], []))
                    self.mw.worker.refresh_all_pending()

                self.assertEqual(fills, [("group_1_100", True, filled_with)])
                self.assertEqual(still_url in requests, filled_with == b"still")
                self.assertEqual(self.queue.count(), 0)

    def test_qq_is_asked_as_a_browser_and_only_the_backup_server_with_the_login(self):
        httpx, browser = fetch_module.httpx, fetch_module.BROWSER_HEADERS
        self.mw.cfg.request_headers = {"Authorization": "secret"}
        self.mw.worker.note_rkey("FRESH")
        self.mw.process_message(self.failed_shop_sticker())
        for uid, scheme in (("group_1_101", "https:"), ("group_1_102", "http:")):
            text = FAILURE_WITH_LINK.replace("https:", scheme)
            self.mw.process_message(
                message(MsgType.Text, text, filename=f"{IMAGE_MD5}.image", uid=uid)
            )
        sent = {}

        def answer(request):
            names = {name for name in browser if request.headers.get(name) == browser[name]}
            sent[str(request.url)] = (request.headers.get("Authorization"), names)
            return httpx.Response(404)

        client = functools.partial(httpx.Client, transport=httpx.MockTransport(answer))
        with patch.object(httpx, "Client", client):
            self.mw.worker.refresh_all_pending()

        picture = "multimedia.nt.qq.com.cn/download?appid=1407&fileid=abc&rkey=FRESH"
        self.assertEqual(sent, {
            f"https://img.example.com/img/{IMAGE_MD5[:2]}/{IMAGE_MD5[2:4]}/{IMAGE_MD5}": (
                "secret", set()
            ),
            f"https://{picture}": (None, set(browser)),
            f"http://{picture}": (None, {"User-Agent", "Accept-Language"}),
            SHOP_URL: (None, set(browser)),
            SHOP_URL.replace("raw300.gif", "300x300.png"): (None, set(browser)),
        })

    def test_good_shop_sticker_fills_a_failed_one_and_is_not_uploaded(self):
        self.mw.process_message(self.failed_shop_sticker())
        good = message(MsgType.Animation, filename=f"{SHOP_ID}.gif",
                       path=self.image_file(), uid="group_2_7")
        good.vendor_specific = {"qq_image_url": SHOP_URL}

        self.mw.process_message(good)
        good.file.close()
        self.mw.worker._fill_from_local_files()

        self.assertEqual([(m.uid, m.edit) for m in self.sent], [("group_1_100", True)])
        self.assertEqual(self.queue.count(), 0)
        self.assertEqual(self.mw.uploader.submitted, [])

    def test_upload_error_does_not_stop_message(self):
        self.mw.uploader.submit = lambda *_: 1 / 0
        msg = message(MsgType.Image, filename=f"{IMAGE_MD5}.image.png",
                      path=self.image_file())

        with self.assertLogs(middleware_module.log, "ERROR"):
            out = self.mw.process_message(msg)
        msg.file.close()

        self.assertIs(out, msg)

    def test_unreadable_password_file_disables_uploads(self):
        pw = self.dir / "password"
        pw.write_bytes(b"\xff\xfe not utf-8")
        self.mw.cfg.upload_webdav_url = "https://dav.example.com/dav"
        self.mw.cfg.upload_password_file = str(pw)

        with self.assertLogs(middleware_module.log, "ERROR"):
            self.assertIsNone(self.mw._make_uploader())


class FakeWebDAV(BaseHTTPRequestHandler):
    files: ClassVar[dict] = {}
    collections: ClassVar[set] = set()
    stored: ClassVar[list] = []  # the path of each whole file that came in
    asked = 0  # how many times it was asked whether it has a file
    refusals = 0  # how many requests are still refused
    cut = None  # an event: set once a piece of the next upload is in, which then gets no answer
    auth = "Basic " + __import__("base64").b64encode(b"u:p").decode()

    def _authorized(self):
        if self.headers.get("Authorization") != self.auth:
            self._reply(401)
            return False
        return True

    def _reply(self, status):
        self.send_response(status)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_HEAD(self):
        FakeWebDAV.asked += 1
        if FakeWebDAV.refusals:
            FakeWebDAV.refusals -= 1
            self._reply(503)
            return
        # Public read endpoint: no credentials sent, none needed.
        if "Authorization" in self.headers or not self.path.startswith("/img/"):
            self._reply(400)
            return
        key = "/dav/qqimg/" + self.path.removeprefix("/img/")
        self._reply(200 if key in self.files else 404)

    def do_PUT(self):
        if not self._authorized():
            return
        if self.cut is not None and not self.cut.is_set():
            # OpenList keeps the piece it got under the name of the file.
            self.files[self.path] = self.rfile.read(5)
            self.cut.set()
            self.rfile.read()  # until the client is gone
            self.close_connection = True
            return
        body = self.rfile.read(int(self.headers["Content-Length"]))
        if self.path.rsplit("/", 1)[0] + "/" not in self.collections:
            self._reply(409)
            return
        self.files[self.path] = body
        self.stored.append(self.path)
        self._reply(201)

    def do_MKCOL(self):
        if self._authorized():
            self.collections.add(self.path)
            self._reply(201)

    def log_message(self, *args):
        pass


def upload_until_killed(cfg, folder):
    Uploader(cfg, "p", folder, should_stop=lambda: False).run()


class UploaderTests(unittest.TestCase):
    def setUp(self):
        FakeWebDAV.files = {}
        FakeWebDAV.collections = set()
        FakeWebDAV.stored = []
        FakeWebDAV.asked = 0
        FakeWebDAV.refusals = 0
        FakeWebDAV.cut = None
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), FakeWebDAV)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.cfg = Config(
            server_base_url=f"http://127.0.0.1:{self.server.server_port}/img",
            upload_webdav_url=f"http://127.0.0.1:{self.server.server_port}/dav",
            upload_base_path="/qqimg/",
            upload_user="u",
            worker_timeout_seconds=5,
        )
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.waiting = Path(self.tmp.name) / "uploads"
        self.uploader = self.new_uploader()

    def new_uploader(self):
        return Uploader(self.cfg, "p", self.waiting, should_stop=lambda: False)

    def submit(self, *items):
        for hash_, data in items:
            src = Path(self.tmp.name) / hash_
            src.write_bytes(data)
            self.uploader.submit(hash_, str(src))
            src.unlink()  # bytes must already be copied

    def upload_all(self):
        self.uploader.start()
        self.wait_until(lambda: not os.listdir(self.waiting))
        self.uploader.stop()
        self.uploader.join(timeout=5)

    def run_uploads(self, *items):
        self.submit(*items)
        self.upload_all()

    def wait_until(self, reached):
        deadline = time.time() + 10
        while not reached():
            self.assertLess(time.time(), deadline)
            time.sleep(0.01)

    def assert_stored_once(self, *images):
        by_path = {}
        for data in images:
            md5 = hashlib.md5(data).hexdigest()
            by_path[f"/dav/qqimg/{md5[:2]}/{md5[2:4]}/{md5}"] = data
        self.assertEqual(FakeWebDAV.files, by_path)
        self.assertEqual(sorted(FakeWebDAV.stored), sorted(by_path))

    def test_missing_image_is_put_with_parent_collections(self):
        self.run_uploads((IMAGE_MD5, IMAGE))

        key = f"/dav/qqimg/{IMAGE_MD5[:2]}/{IMAGE_MD5[2:4]}/{IMAGE_MD5}"
        self.assertEqual(FakeWebDAV.files, {key: IMAGE})

    def test_present_image_is_skipped_and_wrong_content_is_not_stored(self):
        key = f"/dav/qqimg/{IMAGE_MD5[:2]}/{IMAGE_MD5[2:4]}/{IMAGE_MD5}"
        FakeWebDAV.files[key] = b"already there"

        self.run_uploads((IMAGE_MD5, IMAGE), ("0" * 32, b"not this md5"))

        self.assertEqual(FakeWebDAV.files, {key: b"already there"})

    def test_repeated_image_is_stored_once_and_costs_one_question(self):
        self.submit((IMAGE_MD5, IMAGE), (IMAGE_MD5, IMAGE))
        self.assertEqual(self.uploader._jobs.qsize(), 1)
        self.upload_all()
        self.uploader = self.new_uploader()
        self.run_uploads((IMAGE_MD5, IMAGE))

        self.assert_stored_once(IMAGE)
        self.assertEqual(FakeWebDAV.asked, 2)

    def test_images_waiting_at_a_stop_are_stored_after_the_next_start(self):
        self.cfg.upload_password_file = str(Path(self.tmp.name) / "password")
        Path(self.cfg.upload_password_file).write_text("p")
        images = [IMAGE + bytes([n]) for n in range(3)]
        FakeWebDAV.refusals = 1  # so that all still wait at the stop

        def start():
            with patch.object(Config, "load", return_value=self.cfg):
                return QQImageFallbackMiddleware()

        first = start()
        for n, data in enumerate(images):
            src = Path(self.tmp.name) / "slave-download"
            src.write_bytes(data)
            good = message(MsgType.Image, filename=f"{hashlib.md5(data).hexdigest()}.image",
                           path=str(src), uid=f"group_1_{n}")
            first.process_message(good)
            good.file.close()
        self.wait_until(lambda: not FakeWebDAV.refusals)
        first.stop()
        self.assertEqual(FakeWebDAV.files, {})

        second = start()
        second.process_message(message(MsgType.Text, "the first message after the start"))
        self.wait_until(lambda: len(FakeWebDAV.stored) == len(images))
        second.stop()

        self.assert_stored_once(*images)
        self.assertEqual(list(Path(os.environ["EFB_DATA_PATH"]).rglob("uploads/*")), [])

    def test_images_waiting_at_a_kill_are_stored_whole_after_the_next_start(self):
        images = [IMAGE + bytes([n]) for n in range(3)]
        self.submit(*((hashlib.md5(data).hexdigest(), data) for data in images))
        (self.waiting / "qqimg-copy-half").write_bytes(b"GIF")  # killed while copying
        for data in images:
            md5 = hashlib.md5(data).hexdigest()
            FakeWebDAV.collections |= {f"/dav/qqimg/{md5[:2]}/{md5[2:4]}/"}
        FakeWebDAV.cut = threading.Event()
        efb = multiprocessing.get_context("spawn").Process(
            target=upload_until_killed, args=(self.cfg, self.waiting)
        )
        efb.start()
        self.assertTrue(FakeWebDAV.cut.wait(30))
        efb.kill()
        efb.join()
        self.assertEqual(list(FakeWebDAV.files.values()), [IMAGE[:5]])

        self.uploader = self.new_uploader()
        self.upload_all()

        self.assert_stored_once(*images)

    def test_failed_upload_is_tried_again_unless_the_image_is_a_week_old(self):
        old, new = IMAGE + b"old", IMAGE + b"new"
        self.submit(*((hashlib.md5(data).hexdigest(), data) for data in (old, new)))
        os.utime(self.waiting / hashlib.md5(old).hexdigest(), (0, 0))
        FakeWebDAV.refusals = 2

        with patch.object(upload_module, "_RETRY_SECONDS", 0):
            self.upload_all()

        self.assert_stored_once(new)

    def test_images_left_by_the_last_run_count_towards_the_limit(self):
        with patch.object(upload_module, "_QUEUE_SIZE", 2):
            self.submit(("0" * 32, b"0"), ("1" * 32, b"1"))
            self.uploader = self.new_uploader()
            self.submit(("0" * 32, b"0"), ("2" * 32, b"2"))

        self.assertEqual(sorted(os.listdir(self.waiting)), ["0" * 32, "1" * 32])


class UploadPasswordTests(unittest.TestCase):
    def test_password_file_may_be_env_style(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "upload.env"
            path.write_text(
                "QQIMG_WEBDAV_URL=http://nas/dav\nQQIMG_WEBDAV_USER=u\n"
                "QQIMG_WEBDAV_PASSWORD='s3=cret'\n",
                encoding="utf-8",
            )
            env_style = Config(upload_password_file=str(path)).upload_password()
            path.write_text("bare-secret\n", encoding="utf-8")
            bare = Config(upload_password_file=str(path)).upload_password()

        self.assertEqual((env_style, bare), ("s3=cret", "bare-secret"))


if __name__ == "__main__":
    unittest.main()
