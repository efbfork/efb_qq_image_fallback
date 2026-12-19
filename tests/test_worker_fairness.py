from collections import deque
import importlib.util
import sys
import tempfile
import threading
import time
import types
import unittest
from pathlib import Path


PACKAGE_ROOT = Path(__file__).resolve().parents[1] / "efb_qq_image_fallback"
pkg = types.ModuleType("efb_qq_image_fallback")
pkg.__path__ = [str(PACKAGE_ROOT)]
sys.modules.setdefault("efb_qq_image_fallback", pkg)

if "yaml" not in sys.modules:
    yaml_stub = types.ModuleType("yaml")

    def safe_load(stream):
        parsed = {}
        for line in stream.read().splitlines():
            line = line.strip()
            if not line or line.startswith("#") or ":" not in line:
                continue
            key, value = line.split(":", 1)
            value = value.strip()
            if value.startswith(("'", '"')) and value.endswith(("'", '"')):
                parsed[key] = value[1:-1]
            else:
                try:
                    parsed[key] = int(value)
                except ValueError:
                    try:
                        parsed[key] = float(value)
                    except ValueError:
                        parsed[key] = value
        return parsed

    yaml_stub.safe_load = safe_load
    sys.modules["yaml"] = yaml_stub

try:
    import httpx  # noqa: F401
except ImportError:
    httpx_stub = types.ModuleType("httpx")
    httpx_stub.HTTPError = Exception
    httpx_stub.Client = object
    httpx_stub.AsyncClient = object
    httpx_stub.Response = object
    sys.modules["httpx"] = httpx_stub


def load_module(name: str):
    module_name = f"efb_qq_image_fallback.{name}"
    spec = importlib.util.spec_from_file_location(
        module_name, PACKAGE_ROOT / f"{name}.py"
    )
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


config = load_module("config")
db = load_module("db")
load_module("fetch")
load_module("upload")
worker = load_module("worker")

Config = config.Config
DEFAULT_WORKER_TEMP_BUDGET_BYTES = config.DEFAULT_WORKER_TEMP_BUDGET_BYTES
PendingRow = db.PendingRow
_fair_delivery_order = worker._fair_delivery_order
_rate_limit_wait = worker._rate_limit_wait
_worker_temp_budget = worker._worker_temp_budget
RetryWorker = worker.RetryWorker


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

    def test_rate_limit_wait_can_be_disabled(self) -> None:
        timestamps = deque([1.0, 2.0])

        wait = _rate_limit_wait(timestamps, now=3.0, limit=0, window_seconds=60.0)

        self.assertEqual(wait, 0.0)
        self.assertEqual(list(timestamps), [])

    def test_rate_limit_wait_returns_remaining_window(self) -> None:
        timestamps = deque([1.0, 2.0])

        wait = _rate_limit_wait(timestamps, now=3.0, limit=2, window_seconds=10.0)

        self.assertEqual(wait, 8.0)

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

    def test_loads_worker_throttle_and_budget_fields(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "config.yaml"
            path.write_text(
                "\n".join([
                    "server_base_url: https://img.example.com/img",
                    "edit_rate_limit: 3",
                    "edit_rate_window_seconds: 30.0",
                    "edit_per_chat_rate_limit: 1",
                    "edit_per_chat_rate_window_seconds: 45.0",
                    "worker_temp_budget_bytes: 1048576",
                ]),
                encoding="utf-8",
            )

            cfg = Config.load(path)

        self.assertEqual(cfg.server_base_url, "https://img.example.com/img")
        self.assertEqual(cfg.edit_rate_limit, 3)
        self.assertEqual(cfg.edit_rate_window_seconds, 30.0)
        self.assertEqual(cfg.edit_per_chat_rate_limit, 1)
        self.assertEqual(cfg.edit_per_chat_rate_window_seconds, 45.0)
        self.assertEqual(cfg.worker_temp_budget_bytes, 1048576)


if __name__ == "__main__":
    unittest.main()
