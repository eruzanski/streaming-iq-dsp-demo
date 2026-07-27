from __future__ import annotations

import json
import urllib.error
import urllib.request

import pytest
from prometheus_client import CollectorRegistry, Gauge

from iq_streaming_demo.health import HealthMetricsServer, ServiceHealth


def test_health_and_metrics_endpoints() -> None:
    health = ServiceHealth()
    registry = CollectorRegistry()
    gauge = Gauge("test_value", "test", registry=registry)
    gauge.set(3)
    server = HealthMetricsServer(host="127.0.0.1", port=0, health=health, registry=registry)
    assert server.actual_port is not None
    base = f"http://127.0.0.1:{server.actual_port}"

    try:
        with pytest.raises(urllib.error.HTTPError) as error:
            urllib.request.urlopen(f"{base}/readyz", timeout=1)
        assert error.value.code == 503

        health.set_ready(True, service="test")
        with urllib.request.urlopen(f"{base}/readyz", timeout=1) as response:
            payload = json.loads(response.read())
            assert response.status == 200
            assert payload["ready"] is True

        with urllib.request.urlopen(f"{base}/metrics", timeout=1) as response:
            assert b"test_value 3.0" in response.read()
    finally:
        server.close()
