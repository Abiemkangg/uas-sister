"""
test_events.py — Tests for GET /events endpoint.
"""
import uuid
import pytest
from sqlalchemy import text
from tests.conftest import test_engine
from app.consumer import _process_event


def _direct_insert(topic: str, event_id: str = None):
    eid = event_id or str(uuid.uuid4())
    event = {
        "topic": topic,
        "event_id": eid,
        "source": "test-svc",
        "timestamp": "2026-06-18T10:00:00+00:00",
        "payload": {"x": 1},
    }
    with test_engine.begin() as conn:
        _process_event(conn, event)
    return eid


class TestEventsEndpoint:
    def test_events_endpoint_behavior(self, client):
        """Verify the events endpoint returns unique events, correctly filtered by topic, with correct structure."""
        # 1. Empty initially
        assert client.get("/events").json() == []

        # 2. Insert and check presence & fields structure
        eid1 = _direct_insert("order.created")
        eid2 = _direct_insert("payment.done")
        
        resp = client.get("/events")
        assert resp.status_code == 200
        data = resp.json()
        assert len(data) == 2
        
        event_ids = [e["event_id"] for e in data]
        assert eid1 in event_ids
        assert eid2 in event_ids
        
        required_fields = {"topic", "event_id", "source", "timestamp", "payload", "received_at"}
        assert required_fields.issubset(data[0].keys())

        # 3. Filter by topic
        _direct_insert("order.created")
        resp_filter = client.get("/events?topic=order.created")
        assert len(resp_filter.json()) == 2
        assert all(e["topic"] == "order.created" for e in resp_filter.json())

        # 4. Unknown topic returns empty
        assert client.get("/events?topic=does.not.exist").json() == []
