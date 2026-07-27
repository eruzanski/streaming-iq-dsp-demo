from __future__ import annotations

import json
import subprocess
import time
import urllib.error
import urllib.request
from typing import Any


class ReadinessTimeoutError(TimeoutError):
    """Raised when a child service does not become ready before the deadline."""


def wait_for_http_ready(
    *,
    url: str,
    process: subprocess.Popen[bytes],
    timeout_seconds: float,
    poll_interval_seconds: float = 0.05,
) -> dict[str, Any]:
    """Wait for a child process readiness endpoint, failing early if it exits."""
    if timeout_seconds <= 0 or poll_interval_seconds <= 0:
        raise ValueError("readiness timeout and poll interval must be positive")
    deadline = time.monotonic() + timeout_seconds
    last_error: BaseException | None = None

    while time.monotonic() < deadline:
        return_code = process.poll()
        if return_code is not None:
            raise RuntimeError(
                f"process exited with code {return_code} before becoming ready at {url}"
            )
        try:
            with urllib.request.urlopen(url, timeout=1.0) as response:
                payload = json.loads(response.read())
                if response.status == 200 and bool(payload.get("ready")):
                    return dict(payload)
        except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError) as error:
            last_error = error
        time.sleep(poll_interval_seconds)

    raise ReadinessTimeoutError(
        f"service did not become ready at {url} within {timeout_seconds} seconds"
    ) from last_error
