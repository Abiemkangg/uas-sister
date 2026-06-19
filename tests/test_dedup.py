"""
test_dedup.py — Idempotency & Deduplication tests.
"""
import json
import uuid
from datetime import datetime, timezone
import pytest
from sqlalchemy import text
from tests.conftest import test_engine


def _make_event_dict(topic="order.created", event_id=None):
    return {
        "topic": topic,
        "event_id": event_id or str(uuid.uuid4()),
        "source": "test",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "payload": {"amount": 42},
    }


def _call_process(event: dict) -> bool:
    """Call _process_event inside a real DB transaction."""
    from app.consumer import _process_event
    with test_engine.begin() as conn:
        return _process_event(conn, event)


class TestDeduplication:
    def test_new_event_is_inserted(self):
        """A brand-new event must be inserted (returns True)."""
        event = _make_event_dict()
        result = _call_process(event)
        assert result is True

        with test_engine.connect() as conn:
            row = conn.execute(
                text("SELECT count(*) FROM processed_events WHERE event_id = :eid"),
                {"eid": event["event_id"]},
            ).fetchone()
        assert row[0] == 1

    def test_duplicate_events_handling(self):
        """Second call with same (topic, event_id) must be dropped and return False."""
        event = _make_event_dict()
        assert _call_process(event) is True
        assert _call_process(event) is False

        # Sending 10 copies of the same event -> exactly 1 row in DB
        results = [_call_process(event) for _ in range(10)]
        assert results.count(True) == 0
        assert results.count(False) == 10

        with test_engine.connect() as conn:
            row = conn.execute(
                text("SELECT count(*) FROM processed_events WHERE event_id = :eid"),
                {"eid": event["event_id"]},
            ).fetchone()
        assert row[0] == 1

    def test_same_event_id_different_topic(self):
        """Same event_id but different topic should be treated as TWO distinct events."""
        eid = str(uuid.uuid4())
        event_a = _make_event_dict(topic="topic.a", event_id=eid)
        event_b = _make_event_dict(topic="topic.b", event_id=eid)

        assert _call_process(event_a) is True
        assert _call_process(event_b) is True

        with test_engine.connect() as conn:
            row = conn.execute(
                text("SELECT count(*) FROM processed_events WHERE event_id = :eid"),
                {"eid": eid},
            ).fetchone()
        assert row[0] == 2

    def test_outbox_atomicity(self):
        """A new event must produce exactly one outbox row, and duplicates must not write to it."""
        event = _make_event_dict(topic="inventory.updated")
        assert _call_process(event) is True
        assert _call_process(event) is False

        with test_engine.connect() as conn:
            row = conn.execute(
                text("SELECT count(*) FROM outbox WHERE event_id = :eid"),
                {"eid": event["event_id"]},
            ).fetchone()
        assert row[0] == 1
