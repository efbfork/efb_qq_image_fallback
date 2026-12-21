"""Load the middleware's YAML config.

Default config path follows EFB's convention:
  ~/.ehforwarderbot/profiles/<profile>/<middleware_id>/config.yaml
"""
from __future__ import annotations

import logging
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

import yaml

log = logging.getLogger(__name__)

# 5 min, 1 h, 6 h, 1 d, 3 d, 7 d
DEFAULT_SCHEDULE = [300, 3600, 21600, 86400, 259200, 604800]
DEFAULT_WORKER_TEMP_BUDGET_BYTES = 500 * 1024 * 1024
UPLOAD_PASSWORD_ENV = "QQIMG_WEBDAV_PASSWORD"
IMPORT_TOKEN_ENV = "QQIMG_IMPORT_TOKEN"


@dataclass
class Config:
    # Base URL of the fallback image server, e.g. "https://img.example.com/img".
    # The middleware will GET {base}/{hash[:2]}/{hash[2:4]}/{hash}.
    server_base_url: str = ""

    # Retry schedule as delays (seconds) from first-seen time.
    # Empty list disables retries; only synchronous fetch at message arrival
    # is attempted.
    retry_schedule_seconds: list[int] = field(
        default_factory=lambda: list(DEFAULT_SCHEDULE)
    )

    # How often the background worker wakes to check for due entries.
    poll_interval_seconds: int = 30

    # Attempt a synchronous fallback fetch at message-arrival time.
    # If true and the fetch succeeds, the master sees a real image
    # right away (no placeholder).
    sync_attempt_on_arrival: bool = True

    # Maximum time to spend on the synchronous arrival-time fetch.
    sync_timeout_seconds: float = 8.0

    # Timeout for background-worker fetches.
    worker_timeout_seconds: float = 15.0

    # If a fetched image exceeds this many bytes, drop it. 0 disables.
    max_bytes: int = 50 * 1024 * 1024

    # Background fallback edit throttles. These keep retry traffic below
    # the realtime Telegram send path during concentrated repair bursts.
    edit_rate_limit: int = 5
    edit_rate_window_seconds: float = 60.0
    edit_per_chat_rate_limit: int = 2
    edit_per_chat_rate_window_seconds: float = 60.0

    # A recovered image is only delivered into a QQ chat that has had no
    # QQ message for this many seconds, so fills stay out of live
    # conversations. 0 disables the wait.
    fill_quiet_seconds: float = 180.0

    # Maximum fetched payload bytes retained by one worker batch.
    worker_temp_budget_bytes: int = DEFAULT_WORKER_TEMP_BUDGET_BYTES

    # HTTP headers to attach to the fallback request, e.g. for basic auth.
    request_headers: dict = field(default_factory=dict)

    # Restrict processing to these slave channel module IDs.
    # Empty list = process any slave (but the marker check still requires
    # the go-cqhttp failure text format).
    slave_module_ids: list[str] = field(default_factory=list)

    # Master module ID, used as Message.deliver_to at edit time.
    # If empty, the middleware uses coordinator.master at runtime.
    master_module_id: str = ""

    # Optional local endpoint for uploaders to trigger an immediate
    # refresh of all pending rows after new files arrive on the server.
    refresh_api_enabled: bool = False
    refresh_api_host: str = "127.0.0.1"
    refresh_api_port: int = 8765
    refresh_api_token: str = ""

    # POST /identifiers and /past-fills are refused unless this token is
    # set and sent. Like the upload password it is never read from this
    # file: it comes from import_token_file (keep it mode 600) or the
    # environment variable named by IMPORT_TOKEN_ENV.
    import_token_file: str = ""

    # Upload every received QQ image to the backup server over WebDAV.
    # Files go to {upload_webdav_url}/{upload_base_path}/{h[:2]}/{h[2:4]}/{h}
    # and must then be served at server_base_url, which is checked with
    # HEAD first (a WebDAV PUT would overwrite). Empty URL disables
    # uploads. The password is never read from this file: it comes from
    # upload_password_file (keep it mode 600) or the environment variable
    # named by UPLOAD_PASSWORD_ENV.
    upload_webdav_url: str = ""
    upload_base_path: str = ""
    upload_user: str = ""
    upload_password_file: str = ""

    @classmethod
    def load(cls, path: Path) -> "Config":
        if not path.exists():
            log.warning(
                "config file not found at %s, using defaults (middleware will be a no-op "
                "until you set server_base_url)", path,
            )
            return cls()
        with open(path, "r", encoding="utf-8") as f:
            data = yaml.safe_load(f) or {}

        kwargs = {}
        for k in (
            "server_base_url", "retry_schedule_seconds", "poll_interval_seconds",
            "sync_attempt_on_arrival", "sync_timeout_seconds", "worker_timeout_seconds",
            "max_bytes", "edit_rate_limit", "edit_rate_window_seconds",
            "edit_per_chat_rate_limit", "edit_per_chat_rate_window_seconds",
            "fill_quiet_seconds", "worker_temp_budget_bytes", "request_headers", "slave_module_ids",
            "master_module_id",
            "refresh_api_enabled", "refresh_api_host", "refresh_api_port",
            "refresh_api_token", "import_token_file",
            "upload_webdav_url", "upload_base_path", "upload_user",
            "upload_password_file",
        ):
            if k in data:
                kwargs[k] = data[k]

        c = cls(**kwargs)
        # Normalise URL: no trailing slash
        c.server_base_url = c.server_base_url.rstrip("/")
        return c

    def enabled(self) -> bool:
        return bool(self.server_base_url)

    def upload_enabled(self) -> bool:
        return bool(self.upload_webdav_url)

    def upload_password(self) -> str:
        return _read_secret(self.upload_password_file, UPLOAD_PASSWORD_ENV)

    def import_token(self) -> str:
        return _read_secret(self.import_token_file, IMPORT_TOKEN_ENV)

    def next_delay(self, attempts: int) -> Optional[int]:
        """Delay (seconds) before the (attempts+1)-th try, where attempts
        is the number of prior attempts. Returns None when exhausted.

        attempts=0 → schedule[0]
        attempts=1 → schedule[1]
        ...
        """
        if attempts < 0:
            return None
        if attempts >= len(self.retry_schedule_seconds):
            return None
        return int(self.retry_schedule_seconds[attempts])


def _read_secret(file: str, env_name: str) -> str:
    """The file holds either the bare secret or env-style lines with
    <env_name>=<secret>. Without a file, the environment variable is read."""
    if not file:
        return os.environ.get(env_name, "")
    text = Path(file).expanduser().read_text(encoding="utf-8").strip()
    for line in text.splitlines():
        key, sep, value = line.strip().partition("=")
        if sep and key.strip() == env_name:
            return value.strip().strip("'\"")
    return text
