import sys
import threading
import types
import unittest
from unittest.mock import patch

import efb_qq_image_fallback as middleware_module

Config = middleware_module.Config
QQImageFallbackMiddleware = middleware_module.QQImageFallbackMiddleware


class MiddlewareLifecycleTests(unittest.TestCase):
    def setUp(self) -> None:
        self.main_module = types.ModuleType("ehforwarderbot.__main__")
        self.main_module.exit_event = threading.Event()
        sys.modules["ehforwarderbot.__main__"] = self.main_module

    def tearDown(self) -> None:
        sys.modules.pop("ehforwarderbot.__main__", None)

    def test_exit_event_watcher_stops_middleware(self) -> None:
        cfg = Config(server_base_url="https://img.example.com/img")

        with patch.object(Config, "load", return_value=cfg):
            middleware = QQImageFallbackMiddleware()

        self.main_module.exit_event.set()

        self.assertTrue(middleware._stopping.wait(5))

    def test_trigger_manual_refresh_rejects_after_stop(self) -> None:
        cfg = Config(
            server_base_url="https://img.example.com/img",
            refresh_api_enabled=False,
        )

        with patch.object(Config, "load", return_value=cfg):
            middleware = QQImageFallbackMiddleware()

        middleware.stop()

        self.assertFalse(middleware._trigger_manual_refresh())


if __name__ == "__main__":
    unittest.main()
