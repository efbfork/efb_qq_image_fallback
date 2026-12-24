import json
import os
import tempfile
import types
import unittest
import urllib.error
import urllib.request
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from test_middleware_lifecycle import middleware_module
from test_upload_and_fill import (
    SHOP_ID,
    SHOP_URL,
    FakeChat,
    FakeSlave,
    backup_server_hit,
    message,
    worker_module,
)

Config = middleware_module.Config
Queue = middleware_module.Queue
MsgType = middleware_module.MsgType
RetryWorker = middleware_module.RetryWorker
QQImageFallbackMiddleware = middleware_module.QQImageFallbackMiddleware

MD5 = "0123456789abcdef0123456789abcdef"
MD5_B = "fedcba9876543210fedcba9876543210"
CHAT_KEY = "milkice.qq:group_1"
TOKEN = "s3cret"
FILL = {
    "md5": MD5.upper(), "chat_module_id": "milkice.qq", "chat_uid": "group_1",
    "msg_uid": "group_1_5", "kind": "placeholder", "author_uid": "alice",
}


class GroupChat(FakeChat):
    def __init__(self, **names):
        super().__init__()
        self.members = []
        for uid, name in names.items():
            self.add_member(name, uid[1:])

    def get_member(self, uid):
        for member in self.members:
            if member.uid == uid:
                return member
        raise KeyError(uid)

    def add_member(self, name, uid, alias=None):
        self.members.append(types.SimpleNamespace(uid=uid, name=name, alias=alias))
        return self.members[-1]


class PastFillTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.queue = Queue(Path(self.tmp.name) / "queue.sqlite")
        self.addCleanup(self.queue.close)
        token_file = Path(self.tmp.name) / "import.token"
        token_file.write_text(TOKEN + "\n", encoding="utf-8")
        self.cfg = Config(
            server_base_url="https://img.example.com/img",
            sync_attempt_on_arrival=False,
            refresh_api_enabled=True,
            refresh_api_port=0,
            import_token_file=str(token_file),
            fill_quiet_seconds=60,
        )
        self.mw = self.start(self.cfg)
        self.delivered = []
        self.worker = RetryWorker(
            self.cfg, self.queue,
            lambda row, _f: self.delivered.append(row.id) or True,
        )
        self.mw.worker = self.worker
        self.image = Path(self.tmp.name) / "image"
        self.image.write_bytes(b"GIF89a")

    def start(self, cfg):
        with (
            patch.object(Config, "load", return_value=cfg),
            patch.object(middleware_module, "Queue", return_value=self.queue),
            patch.dict(os.environ),
        ):
            os.environ.pop("QQIMG_IMPORT_TOKEN", None)
            mw = QQImageFallbackMiddleware()
        mw._started = True
        self.addCleanup(mw._stop_refresh_api)
        return mw

    def post(self, body, path="/past-fills", token=TOKEN, mw=None, method="POST"):
        port = (mw or self.mw)._refresh_server.server_address[1]
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}{path}",
            data=None if body is None else json.dumps(body).encode(),
            headers=headers, method=method,
        )
        try:
            with urllib.request.urlopen(req) as resp:
                return resp.status, json.load(resp)
        except urllib.error.HTTPError as e:
            return e.code, json.load(e)

    def sightings(self):
        sql = "SELECT COUNT(*) FROM image_sighting"
        return self.queue._con.execute(sql).fetchone()[0]

    def fill_row(self, kind="placeholder"):
        self.post({"rows": [dict(FILL, kind=kind)]})
        return self.queue.all_pending()[0]

    def test_imports_need_the_configured_token(self):
        for path in ("/past-fills", "/identifiers"):
            for token in (None, "wrong"):
                self.assertEqual(
                    self.post({"rows": [FILL]}, path, token),
                    (403, {"ok": False, "error": "forbidden"}),
                )
        self.assertEqual((self.queue.count(), self.sightings()), (0, 0))

        self.assertEqual(self.post({"rows": [FILL]})[1]["inserted"], 1)
        self.assertEqual(self.post({"rows": [FILL]}, "/identifiers")[1]["inserted"], 1)

    def test_imports_are_refused_without_a_readable_token(self):
        unset = self.start(replace(self.cfg, import_token_file=""))
        with self.assertLogs(middleware_module.log, "ERROR"):
            unreadable = self.start(
                replace(self.cfg, import_token_file=str(Path(self.tmp.name) / "none"))
            )

        for mw in (unset, unreadable):
            for path in ("/past-fills", "/identifiers"):
                for token in (None, TOKEN):
                    status, _ = self.post({"rows": [FILL]}, path, token, mw)
                    self.assertEqual(status, 403)
        self.assertEqual((self.queue.count(), self.sightings()), (0, 0))

    def test_refresh_keeps_its_own_token_rules(self):
        guarded = self.start(replace(self.cfg, refresh_api_token="r-token"))
        guarded.worker = self.worker

        self.assertEqual(self.post(None, "/refresh", None, method="GET")[0], 202)
        self.assertEqual(self.post({"ids": [MD5]}, "/refresh", None)[0], 202)
        self.assertEqual(self.post(None, "/refresh", TOKEN, guarded, "GET")[0], 403)
        status, _ = self.post(None, "/refresh?token=r-token", None, guarded, "GET")
        self.assertEqual(status, 202)
        for mw in (self.mw, guarded):
            mw._manual_refresh_thread.join(5)

    def test_import_stores_pending_rows_once(self):
        text_fill = dict(FILL, md5=MD5_B, msg_uid="group_1_6", kind="text")
        rows = {"rows": [FILL, text_fill]}

        self.assertEqual(self.post(rows)[1]["inserted"], 2)
        self.assertEqual(self.post(rows)[1]["inserted"], 0)

        stored = self.queue.all_pending()
        self.assertEqual(
            [(r.hash, r.msg_uid, r.kind, r.author_uid, r.attempts) for r in stored],
            [(MD5, "group_1_5", "placeholder", "alice", 0),
             (MD5_B, "group_1_6", "text", "alice", 0)],
        )
        self.assertEqual(self.queue.due(), stored)

    def test_import_keeps_an_existing_row_for_the_message(self):
        self.queue.enqueue(
            hash_=MD5_B, msg_uid="group_1_5", chat_module_id="milkice.qq",
            chat_uid="group_1", message_text="failed", author_uid=None,
            author_name=None, author_alias=None, author_kind="member",
            original_url=None, first_try_at=0, kind="text",
        )

        self.assertEqual(self.post({"rows": [FILL]})[1]["inserted"], 0)

        self.assertEqual(
            [(r.hash, r.kind) for r in self.queue.all_pending()], [(MD5_B, "text")]
        )

    def test_import_rejects_a_bad_row_and_stores_nothing(self):
        for bad in (
            dict(FILL, kind="sticker"),
            dict(FILL, md5="nothex"),
            dict(FILL, author_name=5),
            dict(FILL, author_name="Alice", author_uid=None),
            dict(FILL, url=SHOP_URL),  # the address of another sticker
            dict(FILL, md5=SHOP_ID, url=SHOP_URL.replace("gxh.vip.qq.com", "example.com")),
            {k: v for k, v in FILL.items() if k != "msg_uid"},
        ):
            status, body = self.post({"rows": [FILL, bad]})
            self.assertEqual((status, body["error"]), (400, "invalid_row_1"))

        self.assertEqual(self.queue.count(), 0)

    def test_imported_shop_sticker_is_read_from_its_address(self):
        shop = dict(FILL, md5=SHOP_ID, msg_uid="group_1_6", url=SHOP_URL)
        self.post({"rows": [FILL, shop]})
        with patch.object(worker_module, "fetch_sync", side_effect=backup_server_hit) as fetch:
            self.worker.refresh_all_pending()

        self.assertEqual(
            sorted(call.args[0] for call in fetch.call_args_list),
            [SHOP_URL, f"https://img.example.com/img/01/23/{MD5}"],
        )
        self.assertEqual(len(self.delivered), 2)

    def test_edit_goes_out_at_once_in_a_busy_chat(self):
        row = self.fill_row()
        self.mw.process_message(message(MsgType.Text, "hello"))

        self.worker._deliver_rows([row], {MD5: str(self.image)})

        self.assertEqual(self.delivered, [row.id])

    def test_busy_chat_defers_a_reply_until_quiet(self):
        row = self.fill_row("text")
        self.mw.process_message(message(MsgType.Text, "hello"))

        self.worker._deliver_rows([row], {MD5: str(self.image)})

        self.assertEqual(self.delivered, [])
        deferred = self.queue.all_pending()[0]
        self.assertGreater(deferred.next_try_at, row.next_try_at + 50)
        self.assertEqual(deferred.attempts, 0)
        self.assertEqual(self.queue.due(), [])

        self.worker._chat_activity[CHAT_KEY] -= 61
        self.worker._deliver_rows([deferred], {MD5: str(self.image)})

        self.assertEqual(self.delivered, [row.id])
        self.assertEqual(self.queue.count(), 0)

    def test_chat_waking_up_during_the_download_defers_the_reply(self):
        self.fill_row("text")

        def download(*_args, **_kwargs):
            self.mw.process_message(message(MsgType.Text, "hello"))
            return backup_server_hit()

        with patch.object(worker_module, "fetch_sync", download):
            self.worker._tick()

        self.assertEqual(self.delivered, [])
        self.assertEqual(self.queue.count(), 1)

    def test_other_chats_and_zero_quiet_time_deliver(self):
        row = self.fill_row("text")
        self.mw.process_message(message(MsgType.Text, "hello"))
        other = type(row)(**{**row.__dict__, "chat_uid": "group_2"})

        self.worker._deliver_rows([other], {MD5: str(self.image)})
        self.assertEqual(self.delivered, [row.id])

        self.cfg.fill_quiet_seconds = 0
        self.worker._deliver_rows([row], {MD5: str(self.image)})
        self.assertEqual(self.delivered, [row.id, row.id])

    def test_own_fill_does_not_count_as_activity(self):
        sent = []
        coordinator = types.SimpleNamespace(
            slaves={"milkice.qq": FakeSlave(FakeChat())}, master="master",
            send_message=sent.append,
        )
        row = self.fill_row()

        with (
            patch.object(middleware_module, "coordinator", coordinator),
            open(self.image, "rb") as f,
        ):
            self.assertTrue(self.mw._deliver_edit(row, f))
        self.mw.process_message(sent[0])

        self.assertEqual(self.worker._chat_activity, {})

    def shown_author(self, qq_chat, etm_chat, **author):
        """The (uid, name) a fill is shown with by a master that, like ETM,
        prefers the member it knows for a uid to the one in the message."""
        shown = []

        def send(msg):
            try:
                member = etm_chat.get_member(msg.author.uid)
            except KeyError:
                member = etm_chat.add_member(msg.author.name, msg.author.uid)
            shown.append((member.uid, member.name))

        coordinator = types.SimpleNamespace(
            slaves={"milkice.qq": FakeSlave(qq_chat)}, send_message=send,
            master=types.SimpleNamespace(
                chat_manager=types.SimpleNamespace(get_chat=lambda *_: etm_chat)
            ),
        )
        self.post({"rows": [dict(FILL, **author)]})
        row = self.queue.all_pending()[0]
        with (
            patch.object(middleware_module, "coordinator", coordinator),
            open(self.image, "rb") as f,
        ):
            self.assertTrue(self.mw._deliver_edit(row, f))
        self.queue.remove(row.id)
        return shown[0]

    def test_given_name_is_shown_for_this_fill_only(self):
        for now_in_group in ({}, {"_12345": "Now"}):
            for known_to_etm in ({}, {"_12345": "Now"}):
                with self.subTest(now_in_group=now_in_group, known_to_etm=known_to_etm):
                    etm_chat = GroupChat(_6="Bob", **known_to_etm)

                    shown = self.shown_author(
                        GroupChat(**now_in_group), etm_chat,
                        author_uid="12345", author_name="Then (nick)",
                    )

                    self.assertEqual(shown, ("12345", "Then (nick)"))
                    self.assertEqual(
                        [m.name for m in etm_chat.members], ["Bob", *known_to_etm.values()]
                    )

    def test_stored_author_key_is_never_the_name(self):
        key = "milkice.qq 12345 group_1"
        for uid in ("12345", key, f"milkice.qq {key} group_1"):
            with self.subTest(uid=uid):
                self.assertEqual(
                    self.shown_author(GroupChat(), GroupChat(), author_uid=uid),
                    ("12345", "12345"),
                )
                self.assertEqual(
                    self.shown_author(GroupChat(_12345="Now"), GroupChat(), author_uid=uid),
                    ("12345", "Now"),
                )
        self.assertEqual(
            self.shown_author(GroupChat(), GroupChat(), author_uid=key, author_name=key),
            ("12345", "12345"),
        )

    def test_manual_refresh_without_ids_takes_one_batch(self):
        rows = [dict(FILL, msg_uid=f"group_1_{n}") for n in range(130)]
        self.post({"rows": rows})
        taken = []
        self.worker._process_rows = lambda batch, reschedule_misses: taken.extend(batch)

        self.assertEqual(self.worker.refresh_all_pending(), 100)

        self.assertEqual(len(taken), 100)
        self.assertEqual(self.queue.count(), 130)

    def test_backlog_is_worked_through_without_the_poll_wait(self):
        self.post({"rows": [dict(FILL, msg_uid=f"group_1_{n}") for n in range(230)]})
        slept_at = []
        self.worker._sleep = lambda _s: slept_at.append(len(self.delivered)) or self.worker.stop()

        with patch.object(worker_module, "fetch_sync", backup_server_hit):
            self.worker.run()

        self.assertEqual(slept_at, [230])


if __name__ == "__main__":
    unittest.main()
