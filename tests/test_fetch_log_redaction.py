import sys
import unittest
from unittest.mock import patch

import test_middleware_lifecycle  # noqa: F401  (loads the package modules)

fetch = sys.modules["efb_qq_image_fallback.fetch"]

URL = "https://gchat.qpic.cn/download?appid=1407&fileid=abc&rkey=SECRETKEY&spec=0"


class FetchLogRedactionTest(unittest.TestCase):
    def test_logs_do_not_contain_rkey_value(self):
        with patch.object(fetch.httpx, "Client") as client:
            stream = client.return_value.__enter__.return_value.stream
            stream.return_value.__enter__.return_value.status_code = 403
            with self.assertLogs(fetch.log, level="INFO") as status_logs:
                fetch.fetch_sync(URL, timeout=1)
            stream.side_effect = fetch.httpx.HTTPError(f"failed for {URL}")
            with self.assertLogs(fetch.log, level="INFO") as error_logs:
                fetch.fetch_sync(URL, timeout=1)
        text = "\n".join(status_logs.output + error_logs.output)
        self.assertIn("rkey=<redacted>", text)
        self.assertNotIn("SECRETKEY", text)
        self.assertNotIn("SECRETKEY", fetch.redact(f"image failed: {URL}"))


if __name__ == "__main__":
    unittest.main()
