import functools
import hashlib
import os
import sqlite3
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

from test_middleware_lifecycle import middleware_module

Config = middleware_module.Config
Queue = middleware_module.Queue
MsgType = middleware_module.MsgType
QQImageFallbackMiddleware = middleware_module.QQImageFallbackMiddleware
PastFill = middleware_module.PastFill
RetryWorker = middleware_module.RetryWorker
Sighting = middleware_module.Sighting
Uploader = middleware_module.Uploader
fetch_module = sys.modules["efb_qq_image_fallback.fetch"]
worker_module = sys.modules["efb_qq_image_fallback.worker"]

IMAGE = b"GIF89a fake image bytes"
IMAGE_MD5 = hashlib.md5(IMAGE).hexdigest()
FAILURE_WITH_LINK = (
    "[Image download failed locally, but receiving platform may still be able to load it]\n"
    "https://multimedia.nt.qq.com.cn/download?appid=1407&fileid=abc&rkey=def"
)
STICKER_MARK = "blueset.telegram.qq_sticker"  # as the QQ slave sets it and ETM reads it
PART_MARK = "blueset.telegram.message_part"  # likewise, on a part of a split message
SHOP_ID = "c47badad66f4e29d83d058e2b816f3a8"
SHOP_URL = f"https://gxh.vip.qq.com/club/item/parcel/item/c4/{SHOP_ID}/raw300.gif"
REAL_HTTPX = hasattr(sys.modules["httpx"], "__version__")  # not the test stub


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


def logged_message(msg_type, children=(), caption=False, filled=False):
    """ETM's log entry of a Telegram message. children are the texts of a
    merged one: (message uid, vendor_specific). caption: they are the caption
    of its one picture. filled: an edit made this text a picture."""
    vendors = dict(children)
    return types.SimpleNamespace(
        master_msg_id="1.2", master_message_thread_id=None, msg_type=msg_type, filled=filled,
        aggregate={"children": [{"source_id": uid} for uid in vendors], "caption": caption}
        if vendors else None,
        build_source_member=lambda member, _: types.SimpleNamespace(
            type=MsgType.Text, vendor_specific=vendors[member["source_id"]]
        ),
    )


class FakeLiveAggregation:
    """ETM's queued changes of Telegram messages: row id -> held or not."""

    def __init__(self, rows=(), container_tails=(), streams=()):
        self.rows = dict(rows)
        self.container_tails = dict(container_tails)
        self.streams = dict(streams)
        self.queue = types.SimpleNamespace(
            contains=self.rows.__contains__, held=lambda id_: self.rows.get(id_, False)
        )


class MiddlewareFillTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.queue = Queue(self.dir / "queue.sqlite")
        cfg = Config(
            server_base_url="https://img.example.com/img",
            sync_attempt_on_arrival=False,
        )
        with (
            patch.object(Config, "load", return_value=cfg),
            patch.object(middleware_module, "Queue", return_value=self.queue),
        ):
            self.mw = QQImageFallbackMiddleware()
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
        self.queue.close()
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

    def test_good_image_is_uploaded_and_edited_into_an_earlier_failure(self):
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
        [edit] = self.sent
        self.assertEqual(edit.uid, "group_1_100")
        self.assertTrue(edit.edit and edit.edit_media)
        self.assertIsNone(getattr(edit, "target", None))
        self.assertEqual(edit.text, "")
        self.assertEqual(self.queue.count(), 0)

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

    def test_arrival_hit_file_goes_with_a_message_the_master_refuses(self):
        refused = self.arrival_hit()
        path = Path(refused.path)
        self.assertTrue(path.exists())

        del refused  # never read and never closed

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
                    self.assertEqual(fill.uid, "group_1_100")
                    self.assertEqual(fill.vendor_specific.get(STICKER_MARK, False), marked)

    def test_row_queued_before_the_sticker_column_is_filled_unmarked(self):
        self.mw.process_message(
            message(MsgType.Text, "[Image download failed]", filename=f"{IMAGE_MD5}.image")
        )
        self.queue._con.execute("ALTER TABLE pending DROP COLUMN sticker")
        self.queue.close()

        upgraded = Queue(self.queue.path)
        self.addCleanup(upgraded.close)
        [row] = upgraded.all_pending()
        with open(self.image_file(), "rb") as f:
            self.assertTrue(self.mw._deliver_edit(row, f))

        self.assertNotIn(STICKER_MARK, self.sent[0].vendor_specific)

    def test_a_reader_holds_up_no_write_to_a_queue_of_an_older_version(self):
        self.mw.process_message(
            message(MsgType.Text, "[Image download failed]", filename=f"{IMAGE_MD5}.image")
        )
        self.queue._con.execute("PRAGMA journal_mode=DELETE")
        self.queue.close()
        self.queue = Queue(self.queue.path)
        [row] = self.queue.all_pending()
        reader = sqlite3.connect(self.queue.path, isolation_level=None)
        self.addCleanup(reader.close)
        reader.execute("BEGIN")
        uids = "SELECT msg_uid FROM pending ORDER BY id"
        self.assertEqual(reader.execute(uids).fetchall(), [("group_1_100",)])

        self.queue.defer(row.id, 1.0)
        self.queue.reschedule(row.id, 1, 2.0)
        self.queue.remove(row.id)
        self.queue.add_sightings([Sighting(IMAGE_MD5)])
        self.queue.add_past_fills([PastFill(IMAGE_MD5, "milkice.qq", "group_1", "past", "text")])
        self.mw.queue = self.queue
        self.mw.process_message(
            message(MsgType.Text, "[Image download failed]", filename=f"{IMAGE_MD5}.image", uid="new")
        )

        reader.execute("COMMIT")
        self.assertEqual(reader.execute(uids).fetchall(), [("past",), ("new",)])

    def test_start_goes_on_while_a_queue_of_an_older_version_is_read(self):
        self.mw.process_message(
            message(MsgType.Text, "[Image download failed]", filename=f"{IMAGE_MD5}.image")
        )
        self.queue._con.execute("PRAGMA journal_mode=DELETE")
        self.queue.close()
        reader = sqlite3.connect(self.queue.path)
        self.addCleanup(reader.close)
        reader.execute("BEGIN")
        reader.execute("SELECT * FROM pending").fetchall()
        no_wait = functools.partial(sqlite3.connect, timeout=0)

        with patch.object(sqlite3, "connect", no_wait), self.assertLogs("efb_qq_image_fallback.db", "WARNING"):
            self.queue = Queue(self.queue.path)

        # The removal after a delivery cannot be committed, but the picture is not sent again.
        [row] = self.queue.all_pending()
        with self.assertRaises(sqlite3.OperationalError):
            self.queue.remove(row.id)
        self.assertEqual(self.queue.all_pending(), [])

    def test_failure_text_goes_on_when_it_cannot_be_queued(self):
        writer = sqlite3.connect(self.queue.path)
        self.addCleanup(writer.close)
        writer.execute("BEGIN IMMEDIATE")
        writer.execute("INSERT INTO image_sighting (md5, seen_at) VALUES ('other', 1)")
        self.queue._con.execute("PRAGMA busy_timeout=0")
        msg = message(MsgType.Text, "[Image download failed]", filename=f"{IMAGE_MD5}.image")

        with self.assertLogs("efb_qq_image_fallback.db", "ERROR"):
            self.assertIs(self.mw.process_message(msg), msg)

        # Also after a read in between, the next write works once the other program is done.
        self.assertEqual(self.queue.count(), 0)
        writer.commit()
        self.mw.process_message(msg)
        self.assertEqual(self.queue.count(), 1)

    def test_placeholder_rows_are_edited_in_place(self):
        self.queue.enqueue(
            hash_=IMAGE_MD5, msg_uid="group_1_5", chat_module_id="milkice.qq",
            chat_uid="group_1", message_text="", author_uid="alice",
            author_name="Alice", author_alias=None, author_kind="member",
            original_url=None, first_try_at=0,
        )
        row = self.queue.all_pending()[0]

        with open(self.image_file(), "rb") as f:
            self.assertTrue(self.mw._deliver_edit(row, f))

        edit = self.sent[0]
        self.assertEqual(edit.uid, "group_1_5")
        self.assertTrue(edit.edit and edit.edit_media)
        self.assertIsNone(getattr(edit, "target", None))

    def fill_of_a_logged_message(self, before, after, kind="text", live=None, wait=None):
        """What the master is sent for a failure whose log entries are
        `before`, and `after` once the edit went out. `wait` stands in for
        the pause between two looks at ETM's queue, `live`."""
        logged, sent = [before], []

        def send(msg):
            sent.append((msg, msg.file.read()))
            msg.file.close()  # as ETM does
            logged[0] = after

        db = types.SimpleNamespace(get_source_message_logs=lambda chat, uid: (
            logged[0] if (chat, uid) == ("milkice.qq group_1", "group_1_5") else []
        ))
        bot_manager = types.SimpleNamespace(live_aggregation=live or FakeLiveAggregation())
        self.queue.enqueue(
            hash_=IMAGE_MD5, msg_uid="group_1_5", chat_module_id="milkice.qq",
            chat_uid="group_1", message_text="[Image download failed]", author_uid="alice",
            author_name="Alice", author_alias=None, author_kind="member",
            original_url=None, first_try_at=0, kind=kind, sticker=True,
        )
        [row] = self.queue.all_pending()
        self.queue.remove(row.id)
        with (
            patch.object(middleware_module.coordinator, "send_message", send),
            patch.object(middleware_module.coordinator, "master",
                         types.SimpleNamespace(db=db, chat_manager=None, bot_manager=bot_manager)),
            patch.object(self.mw._stopping, "wait", lambda _: wait(logged)),
            open(self.image_file(), "rb") as f,
        ):
            self.assertEqual(self.mw._deliver_edit(row, f), bool(sent))
        return sent

    def test_picture_the_edit_could_not_show_is_sent_as_a_reply(self):
        merged = [("group_1_4", {}), ("group_1_5", {})]
        text = [logged_message("Text", merged)]
        captioned = [logged_message("Image", merged, caption=True)]
        filled = [logged_message("Image", merged, caption=True, filled=True)]
        for name, before, after in (
            ("single message", [logged_message("Text")], [logged_message("Text")]),
            ("merged message", text, text),
            ("merged message that shows one picture", captioned, captioned),
            ("merged message that got its picture from another edit", filled, filled),
            ("merged message that another edit changes meanwhile", text, captioned),
            ("message that is gone from the log", text, []),
        ):
            with self.subTest(name):
                [(edit, _), (reply, content)] = self.fill_of_a_logged_message(before, after)

                self.assertTrue(edit.edit)
                self.assertFalse(getattr(reply, "edit", False))
                self.assertEqual((reply.uid, content), ("group_1_5.fill", IMAGE))
                self.assertIs(reply.target.chat, self.chat)
                self.assertEqual(
                    (reply.target.uid, reply.target.text),
                    ("group_1_5", "[Image download failed]"),
                )
                self.assertTrue(reply.vendor_specific[STICKER_MARK])

    def test_no_reply_when_the_edit_shows_the_picture(self):
        merged = [("group_1_4", {}), ("group_1_5", {})]
        part = [logged_message("Text", [("group_1_5", {PART_MARK: {"index": 0}})])]
        several = [logged_message("Image", merged)]
        for name, before, after, kind in (
            ("single message", [logged_message("Text")],
             [logged_message("Image", filled=True)], "text"),
            ("merged message", [logged_message("Text", merged)],
             [logged_message("Image", merged, caption=True, filled=True)], "text"),
            ("part of a split message, changed later", part, part, "text"),
            ("message with several pictures, changed later", several, several, "text"),
            ("message not sent yet", [], [], "text"),
            ("placeholder", [logged_message("Text")], [logged_message("Text")], "placeholder"),
        ):
            with self.subTest(name):
                [(edit, _)] = self.fill_of_a_logged_message(before, after, kind)
                self.assertTrue(edit.edit)

    def test_fill_waits_for_the_queued_changes_of_its_message(self):
        merged = [("group_1_4", {}), ("group_1_5", {})]
        text = [logged_message("Text", merged)]
        captioned = [logged_message("Image", merged, caption=True)]
        stream = types.SimpleNamespace(base={"message_id": 2}, tail=7)
        for name, queued in (
            ("another picture", {"container_tails": {"1.2": 7}}),
            ("a new text", {"streams": {("milkice.qq group_1", 1, None): stream}}),
        ):
            with self.subTest(name):
                live = FakeLiveAggregation(rows={7: False}, **queued)

                def sent_by_etm(logged, live=live):
                    logged[0] = captioned
                    live.rows.clear()

                # The fill goes by the log as it is after the wait.
                sent = self.fill_of_a_logged_message(text, captioned, live=live, wait=sent_by_etm)
                self.assertEqual(live.rows, {})
                self.assertEqual([msg.uid for msg, _ in sent], ["group_1_5", "group_1_5.fill"])

    def test_fill_is_tried_again_later_if_the_queued_change_stays(self):
        live = FakeLiveAggregation(rows={7: False}, container_tails={"1.2": 7})
        with patch.object(middleware_module, "_QUEUED_CHANGE_WAIT", 0):
            sent = self.fill_of_a_logged_message([logged_message("Text")], [], live=live)
        self.assertEqual(sent, [])

    def test_fill_does_not_wait_for_a_change_that_etm_holds_back(self):
        live = FakeLiveAggregation(rows={7: True}, container_tails={"1.2": 7})
        sent = self.fill_of_a_logged_message(
            [logged_message("Text")], [logged_message("Image", filled=True)], live=live
        )
        self.assertEqual(len(sent), 1)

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
        self.assertEqual([m.uid for m in self.sent], ["group_1_100"])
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

            self.queue.close()  # restart
            self.queue = self.mw.queue = self.mw.worker.queue = Queue(self.queue.path)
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

    @unittest.skipUnless(REAL_HTTPX, "httpx not installed")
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

    def test_images_without_qq_md5_are_ignored(self):
        msg = message(MsgType.Image, filename="photo.jpg", path=self.image_file())

        self.mw.process_message(msg)
        msg.file.close()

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
        # Public read endpoint: no credentials sent, none needed.
        if "Authorization" in self.headers or not self.path.startswith("/img/"):
            self._reply(400)
            return
        key = "/dav/qqimg/" + self.path.removeprefix("/img/")
        self._reply(200 if key in self.files else 404)

    def do_PUT(self):
        if not self._authorized():
            return
        body = self.rfile.read(int(self.headers["Content-Length"]))
        if self.path.rsplit("/", 1)[0] + "/" not in self.collections:
            self._reply(409)
            return
        self.files[self.path] = body
        self._reply(201)

    def do_MKCOL(self):
        if self._authorized():
            self.collections.add(self.path)
            self._reply(201)

    def log_message(self, *args):
        pass


@unittest.skipUnless(REAL_HTTPX, "httpx not installed")
class UploaderTests(unittest.TestCase):
    def setUp(self):
        FakeWebDAV.files = {}
        FakeWebDAV.collections = set()
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), FakeWebDAV)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        cfg = Config(
            server_base_url=f"http://127.0.0.1:{self.server.server_port}/img",
            upload_webdav_url=f"http://127.0.0.1:{self.server.server_port}/dav",
            upload_base_path="/qqimg/",
            upload_user="u",
            worker_timeout_seconds=5,
        )
        self.uploader = Uploader(cfg, "p", should_stop=lambda: False)
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def run_uploads(self, *items):
        for hash_, data in items:
            src = Path(self.tmp.name) / hash_
            src.write_bytes(data)
            self.uploader.submit(hash_, str(src))
            src.unlink()  # bytes must already be copied
        self.uploader.start()
        counts = self.uploader.counts
        deadline = time.time() + 5
        while (counts["stored"] + counts["skipped"] + counts["failed"] < len(items)
               and time.time() < deadline):
            time.sleep(0.01)
        self.uploader.stop()
        self.uploader.join(timeout=5)

    def test_missing_image_is_put_with_parent_collections(self):
        self.run_uploads((IMAGE_MD5, IMAGE))

        key = f"/dav/qqimg/{IMAGE_MD5[:2]}/{IMAGE_MD5[2:4]}/{IMAGE_MD5}"
        self.assertEqual(FakeWebDAV.files, {key: IMAGE})
        self.assertEqual(self.uploader.counts,
                         {"received": 1, "stored": 1, "skipped": 0, "failed": 0})

    def test_present_image_is_skipped_and_wrong_content_is_not_stored(self):
        key = f"/dav/qqimg/{IMAGE_MD5[:2]}/{IMAGE_MD5[2:4]}/{IMAGE_MD5}"
        FakeWebDAV.files[key] = b"already there"

        self.run_uploads((IMAGE_MD5, IMAGE), ("0" * 32, b"not this md5"))

        self.assertEqual(FakeWebDAV.files, {key: b"already there"})
        self.assertEqual(self.uploader.counts,
                         {"received": 2, "stored": 0, "skipped": 1, "failed": 1})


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
