import tempfile
import threading
import time
import unittest
from pathlib import Path

from efb_qq_image_fallback.config import DEFAULT_WORKER_TEMP_BUDGET_BYTES, Config
from efb_qq_image_fallback.db import PendingRow
from efb_qq_image_fallback.worker import (
    RetryWorker,
    _fair_delivery_order,
    _worker_temp_budget,
)


def row(row_id: int, hash_: str, chat_uid: str) -> PendingRow:
    return PendingRow(
        id=row_id,
        hash=hash_,
        msg_uid=f"msg-{row_id}",
        chat_module_id="milkice.qq",
        chat_uid=chat_uid,
        message_text="",
        author_uid=None,
        author_name=None,
        author_alias=None,
        author_kind="member",
        original_url=None,
        first_seen=0.0,
        attempts=0,
        next_try_at=float(row_id),
    )


class WorkerFairnessTests(unittest.TestCase):
    def test_fair_delivery_spreads_chats_before_repeating(self) -> None:
        ordered = _fair_delivery_order([
            row(1, "hash-a", "chat-1"),
            row(2, "hash-a", "chat-1"),
            row(3, "hash-b", "chat-2"),
            row(4, "hash-b", "chat-2"),
            row(5, "hash-c", "chat-3"),
        ])

        self.assertEqual(
            [r.chat_uid for r in ordered],
            ["chat-1", "chat-2", "chat-3", "chat-1", "chat-2"],
        )
        self.assertEqual([r.hash for r in ordered], [
            "hash-a", "hash-b", "hash-c", "hash-a", "hash-b",
        ])

    def test_sleep_honors_external_stop_callback(self) -> None:
        stop = threading.Event()
        worker = RetryWorker(
            cfg=Config(),
            queue=object(),
            edit_callback=lambda _row, _file: True,
            should_stop=stop.is_set,
        )

        thread = threading.Thread(target=worker._sleep, args=(30.0,))
        thread.start()
        time.sleep(0.05)
        stop.set()
        thread.join(timeout=1.0)

        self.assertFalse(thread.is_alive())


class ConfigTests(unittest.TestCase):
    def test_default_worker_temp_budget_is_500_mib(self) -> None:
        self.assertEqual(
            Config().worker_temp_budget_bytes,
            DEFAULT_WORKER_TEMP_BUDGET_BYTES,
        )

    def test_non_positive_worker_temp_budget_uses_hard_default(self) -> None:
        cfg = Config(worker_temp_budget_bytes=0)

        self.assertEqual(_worker_temp_budget(cfg), DEFAULT_WORKER_TEMP_BUDGET_BYTES)

    def test_config_with_removed_settings_still_loads(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "config.yaml"
            path.write_text(
                "\n".join([
                    "server_base_url: https://img.example.com/img",
                    "edit_rate_limit: 3",
                    "edit_rate_window_seconds: 30.0",
                    "edit_per_chat_rate_limit: 1",
                    "edit_per_chat_rate_window_seconds: 45.0",
                    "master_module_id: ''",
                    "import_token_file: ~/.config/qqimg-import.token",
                    "worker_temp_budget_bytes: 1048576",
                ]),
                encoding="utf-8",
            )

            cfg = Config.load(path)

        self.assertEqual(cfg.server_base_url, "https://img.example.com/img")
        self.assertEqual(cfg.worker_temp_budget_bytes, 1048576)


if __name__ == "__main__":
    unittest.main()
