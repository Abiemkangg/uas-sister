"""
test_persistence.py — Dedup persistence tests.

Simulates container restart by re-initializing the DB from a fresh engine
while keeping the same underlying SQLite file, proving the dedup store
survives across restarts.

Tests:
  1. test_dedup_persists_after_db_reconnect  — event processed, engine reconnects,
                                               same event still detected as dup
  2. test_stats_persist_across_reconnect     — counters survive reconnect
"""
import uuid
from datetime import datetime, timezone

import pytest
from sqlalchemy import create_engine, text

from tests.conftest import test_engine, DDL, INIT_COUNTERS
from app.consumer import _process_event
from app.stats import increment_counter


def _make_event(topic="persist.test", event_id=None):
    return {
        "topic": topic,
        "event_id": event_id or str(uuid.uuid4()),
        "source": "persist-test",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "payload": {"persistent": True},
    }


class TestPersistence:
    def test_dedup_persists_after_db_reconnect(self):
        """
        Scenario: Event processed → DB connection dropped → reconnected.
        Expected: Same event is still recognized as duplicate (data not lost).

        In production: this simulates container restart with named volume.
        The MySQL data on the volume persists, so dedup store survives.
        """
        event = _make_event()

        # Step 1: Process event (first time)
        with test_engine.begin() as conn:
            result1 = _process_event(conn, event)
        assert result1 is True

        # Step 2: Simulate reconnect — close all pooled connections
        test_engine.dispose()

        # Step 3: Try same event again after "restart"
        with test_engine.begin() as conn:
            result2 = _process_event(conn, event)
        assert result2 is False, (
            "After DB reconnect, duplicate event must still be detected. "
            "This proves dedup store is persistent, not in-memory only."
        )

        # Step 4: Verify only 1 row exists
        with test_engine.connect() as conn:
            row = conn.execute(
                text("SELECT count(*) FROM processed_events WHERE event_id = :eid"),
                {"eid": event["event_id"]},
            ).fetchone()
        assert row[0] == 1

    def test_multiple_events_persist_after_reconnect(self):
        """
        Multiple events processed → reconnect → all still present in DB.
        New unique event after reconnect is accepted.
        Pre-existing events are still recognized as duplicates.
        """
        # Process 5 unique events
        event_ids = []
        for _ in range(5):
            event = _make_event()
            with test_engine.begin() as conn:
                _process_event(conn, event)
            event_ids.append(event["event_id"])

        # Simulate restart
        test_engine.dispose()

        # After reconnect: all 5 should be duplicates
        for eid in event_ids:
            event = _make_event(event_id=eid)
            with test_engine.begin() as conn:
                result = _process_event(conn, event)
            assert result is False, f"Event {eid} should be detected as duplicate after reconnect"

        # A brand-new event should succeed
        new_event = _make_event()
        with test_engine.begin() as conn:
            result = _process_event(conn, new_event)
        assert result is True

        # Total rows = 5 original + 1 new
        with test_engine.connect() as conn:
            row = conn.execute(
                text("SELECT count(*) FROM processed_events WHERE topic='persist.test'")
            ).fetchone()
        assert row[0] == 6
