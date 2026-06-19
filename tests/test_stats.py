"""
test_stats.py — Tests for GET /stats endpoint accuracy.
"""
import uuid
import pytest
from tests.conftest import make_event, test_engine
from app.consumer import _process_event
from app.stats import increment_counter


def _insert_event(topic="order.created", event_id=None):
    eid = event_id or str(uuid.uuid4())
    event = {
        "topic": topic,
        "event_id": eid,
        "source": "test",
        "timestamp": "2026-01-01T00:00:00+00:00",
        "payload": {},
    }
    with test_engine.begin() as conn:
        _process_event(conn, event)
    return eid


class TestStatsEndpoint:
    def test_stats_endpoint_behavior(self, client):
        """Verify the stats endpoint displays correct counters, rates, topics list, and worker state."""
        # 1. Initial Zeros
        resp = client.get("/stats")
        assert resp.status_code == 200
        data = resp.json()
        assert data["received"] == 0
        assert data["unique_processed"] == 0
        assert data["duplicate_dropped"] == 0

        # 2. Add events and stats
        client.post("/publish", json={"events": [make_event()]})
        client.post("/publish", json={"events": [make_event(), make_event()]})
        increment_counter("received", 10)  # total 13 received
        
        _insert_event(topic="order.created")
        _insert_event(topic="payment.done")
        increment_counter("unique_processed", 2)
        increment_counter("duplicate_dropped", 3)

        resp2 = client.get("/stats")
        data2 = resp2.json()
        assert data2["received"] == 13
        assert data2["unique_processed"] == 2
        assert data2["duplicate_dropped"] == 3
        assert abs(data2["duplicate_rate"] - (3 / 13)) < 0.01
        assert "order.created" in data2["topics"]
        assert "payment.done" in data2["topics"]
        assert data2["uptime_seconds"] > 0
        assert "workers_active" in data2
