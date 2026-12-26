import enum
import importlib.util
import sys
import tempfile
import threading
import time
import types
import unittest
from pathlib import Path
from unittest.mock import patch


PACKAGE_ROOT = Path(__file__).resolve().parents[1] / "efb_qq_image_fallback"
pkg = types.ModuleType("efb_qq_image_fallback")
pkg.__path__ = [str(PACKAGE_ROOT)]
sys.modules.setdefault("efb_qq_image_fallback", pkg)


if "ehforwarderbot" not in sys.modules:
    efb = types.ModuleType("ehforwarderbot")

    class Message:
        pass

    class MsgType(enum.Enum):
        Text = "text"
        Image = "image"
        Animation = "animation"

    class Status:
        pass

    efb.Message = Message
    efb.MsgType = MsgType
    efb.Status = Status
    efb.coordinator = types.SimpleNamespace(slaves={}, master=None)
    sys.modules["ehforwarderbot"] = efb

    middleware = types.ModuleType("ehforwarderbot.middleware")

    class Middleware:
        def __init__(self, instance_id=None):
            self.instance_id = instance_id

    middleware.Middleware = Middleware
    sys.modules["ehforwarderbot.middleware"] = middleware

    types_module = types.ModuleType("ehforwarderbot.types")
    types_module.InstanceID = str
    types_module.ModuleID = str
    sys.modules["ehforwarderbot.types"] = types_module

    utils = types.ModuleType("ehforwarderbot.utils")
    utils.get_config_path = lambda _id: Path(tempfile.gettempdir()) / "config.yaml"
    utils.get_data_path = lambda _id: Path(tempfile.gettempdir())
    sys.modules["ehforwarderbot.utils"] = utils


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


load_module("config")
load_module("db")
load_module("fetch")
load_module("hash_extract")
load_module("upload")
load_module("worker")
middleware_module = load_module("__init__")

Config = middleware_module.Config
QQImageFallbackMiddleware = middleware_module.QQImageFallbackMiddleware


class FakeQueue:
    def __init__(self):
        self.closed = False

    def count(self):
        return 0

    def close(self):
        self.closed = True


class MiddlewareLifecycleTests(unittest.TestCase):
    def setUp(self) -> None:
        self.main_module = types.ModuleType("ehforwarderbot.__main__")
        self.main_module.exit_event = threading.Event()
        sys.modules["ehforwarderbot.__main__"] = self.main_module

    def tearDown(self) -> None:
        sys.modules.pop("ehforwarderbot.__main__", None)

    def test_exit_event_watcher_stops_middleware(self) -> None:
        queue = FakeQueue()
        cfg = Config(server_base_url="https://img.example.com/img")

        with (
            patch.object(Config, "load", return_value=cfg),
            patch.object(middleware_module, "Queue", return_value=queue),
        ):
            middleware = QQImageFallbackMiddleware()

        self.main_module.exit_event.set()
        deadline = time.time() + 1.0
        while not queue.closed and time.time() < deadline:
            time.sleep(0.01)

        self.assertTrue(middleware._should_stop())
        self.assertTrue(queue.closed)

    def test_trigger_manual_refresh_rejects_after_stop(self) -> None:
        queue = FakeQueue()
        cfg = Config(
            server_base_url="https://img.example.com/img",
            refresh_api_enabled=False,
        )

        with (
            patch.object(Config, "load", return_value=cfg),
            patch.object(middleware_module, "Queue", return_value=queue),
        ):
            middleware = QQImageFallbackMiddleware()

        middleware.stop()

        self.assertFalse(middleware._trigger_manual_refresh())


if __name__ == "__main__":
    unittest.main()
