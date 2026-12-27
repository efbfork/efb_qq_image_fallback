import json
import tempfile
import types
import unittest
import urllib.error
import urllib.request
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from efb_qq_image_fallback.db import PendingRow
from test_middleware_lifecycle import middleware_module
from test_upload_and_fill import (
    FakeChat,
    FakeSlave,
    backup_server_hit,
    message,
    worker_module,
)

Config = middleware_module.Config
MsgType = middleware_module.MsgType
RetryWorker = middleware_module.RetryWorker
QQImageFallbackMiddleware = middleware_module.QQImageFallbackMiddleware

MD5 = "0123456789abcdef0123456789abcdef"
CHAT_KEY = "milkice.qq:group_1"


class GroupChat(FakeChat):
    def __init__(self, **names):
        super().__init__()
        self.names = names

    def get_member(self, uid):
        return self.add_member(self.names[uid], uid)

    def add_member(self, name, uid, alias=None):
        return types.SimpleNamespace(uid=uid, name=name, alias=alias)


class LateFillTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.cfg = Config(
            server_base_url="https://img.example.com/img",
            sync_attempt_on_arrival=False,
            refresh_api_enabled=True,
            refresh_api_port=0,
            fill_quiet_seconds=60,
        )
        self.mw = self.start(self.cfg)
        self.queue = self.mw.queue
        self.delivered = []
        self.worker = RetryWorker(
            self.cfg, self.queue,
            lambda row, _f: self.delivered.append(row.id) or True,
        )
        self.mw.worker = self.worker
        self.image = Path(self.tmp.name) / "image"
        self.image.write_bytes(b"GIF89a")

    def start(self, cfg):
        with patch.object(Config, "load", return_value=cfg):
            mw = QQImageFallbackMiddleware()
        mw._started = True
        self.addCleanup(mw._stop_refresh_api)
        return mw

    def refresh(self, body=None, query="", token=None, mw=None, method="GET"):
        port = (mw or self.mw)._refresh_server.server_address[1]
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/refresh{query}",
            data=None if body is None else json.dumps(body).encode(),
            headers=headers, method=method,
        )
        try:
            with urllib.request.urlopen(req) as resp:
                return resp.status, json.load(resp)
        except urllib.error.HTTPError as e:
            return e.code, json.load(e)

    def enqueue(self, kind="placeholder", msg_uid="group_1_5"):
        self.queue.enqueue({
            "hash": MD5, "msg_uid": msg_uid, "chat_module_id": "milkice.qq", "chat_uid": "group_1",
            "author_uid": "alice", "author_name": "Then", "kind": kind,
        })

    def fill_row(self, kind="placeholder"):
        self.enqueue(kind)
        return self.queue.all_pending()[0]

    def test_refresh_needs_its_token_if_one_is_set(self):
        guarded = self.start(replace(self.cfg, refresh_api_token="r-token"))
        guarded.worker = self.worker

        self.assertEqual(self.refresh()[0], 202)
        self.assertEqual(self.refresh({"ids": [MD5]}, method="POST")[0], 202)
        self.assertEqual(self.refresh(token="wrong", mw=guarded)[0], 403)
        self.assertEqual(self.refresh(query="?token=r-token", mw=guarded)[0], 202)
        for mw in (self.mw, guarded):
            mw._manual_refresh_thread.join(5)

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

    def test_other_chats_and_zero_quiet_time_deliver(self):
        row = self.fill_row("text")
        self.mw.process_message(message(MsgType.Text, "hello"))
        other = PendingRow(**{**row.__data__, "chat_uid": "group_2"})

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

    def test_sender_has_todays_name_or_the_stored_one_after_leaving(self):
        row = self.fill_row()
        for chat, name in ((GroupChat(alice="Now"), "Now"), (GroupChat(), "Then")):
            with self.subTest(name=name):
                author = middleware_module._resolve_author(chat, row)
                self.assertEqual((author.uid, author.name), ("alice", name))

    def test_backlog_is_worked_through_without_the_poll_wait(self):
        for n in range(230):
            self.enqueue(msg_uid=f"group_1_{n}")
        slept_at = []
        self.worker._sleep = lambda _s: slept_at.append(len(self.delivered)) or self.worker.stop()

        with patch.object(worker_module, "fetch_sync", backup_server_hit):
            self.worker.run()

        self.assertEqual(slept_at, [230])


if __name__ == "__main__":
    unittest.main()
