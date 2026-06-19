"""
test_concurrency.py — Race condition & multi-worker dedup tests.

Tests:
  1. test_concurrent_same_event_id     — 10 threads, same event_id → exactly 1 processed
  2. test_concurrent_stats_consistent  — concurrent increments → no lost updates
  3. test_high_load_throughput         — 1000 events (35% dup), measure throughput
  4. test_concurrent_different_events  — 20 threads, unique events → all 20 stored
"""
import threading
import time
import uuid
from datetime import datetime, timezone

import pytest
from sqlalchemy import text

from tests.conftest import test_engine
from app.consumer import _process_event
from app.stats import increment_counter, get_counters


def _process_in_thread(event: dict, results: list, idx: int):
    """Thread worker: run _process_event and store result."""
    try:
        with test_engine.begin() as conn:
            result = _process_event(conn, event)
        results[idx] = result
    except Exception as exc:
        results[idx] = exc


class TestConcurrency:
    def test_concurrent_same_event_id(self):
        """
        10 threads simultaneously try to process the same (topic, event_id).
        Expected: exactly 1 succeeds (True), rest are duplicates (False).
        Proves: INSERT IGNORE + unique constraint prevents double-processing.
        """
        event = {
            "topic": "order.created",
            "event_id": str(uuid.uuid4()),
            "source": "concurrent-test",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "payload": {"test": "concurrent"},
        }

        n_threads = 10
        results = [None] * n_threads
        threads = [
            threading.Thread(target=_process_in_thread, args=(event, results, i))
            for i in range(n_threads)
        ]

        # Fire all threads at once
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10)

        # No exceptions
        for r in results:
            assert not isinstance(r, Exception), f"Thread raised: {r}"

        true_count = results.count(True)
        false_count = results.count(False)

        assert true_count == 1, (
            f"Expected exactly 1 successful insert, got {true_count}. "
            f"Results: {results}"
        )
        assert false_count == 9

        # Verify DB has exactly 1 row
        with test_engine.connect() as conn:
            row = conn.execute(
                text("SELECT count(*) FROM processed_events WHERE event_id = :eid"),
                {"eid": event["event_id"]},
            ).fetchone()
        assert row[0] == 1

    def test_concurrent_stats_no_lost_updates(self):
        """
        50 threads increment 'received' counter by 1 each.
        Expected: final value == 50 (no lost updates with UPDATE value=value+1).
        """
        n = 50
        threads = [
            threading.Thread(target=increment_counter, args=("received", 1))
            for _ in range(n)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10)

        counters = get_counters()
        assert counters["received"] == n, (
            f"Expected received=={n}, got {counters['received']} (lost updates detected!)"
        )

    def test_high_load_throughput(self):
        """
        Insert 1000 events with 35% duplicates, measure throughput.
        Validates: system handles load, final unique count is correct.
        """
        total = 1000
        dup_ratio = 0.35
        pool_size = int(total * (1 - dup_ratio))

        # Build event pool
        pool = [str(uuid.uuid4()) for _ in range(pool_size)]
        import random
        events = []
        for i in range(total):
            if i < pool_size:
                eid = pool[i]
            else:
                eid = random.choice(pool)   # duplicate
            events.append({
                "topic": "load.test",
                "event_id": eid,
                "source": "load-tester",
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "payload": {"seq": i},
            })

        start = time.time()
        new_count = 0
        dup_count = 0
        for event in events:
            with test_engine.begin() as conn:
                if _process_event(conn, event):
                    new_count += 1
                else:
                    dup_count += 1
        elapsed = time.time() - start

        throughput = total / elapsed
        dup_rate = dup_count / total

        print(f"\n[HIGH LOAD] total={total} unique={new_count} dups={dup_count} "
              f"elapsed={elapsed:.2f}s throughput={throughput:.0f} ev/s "
              f"dup_rate={dup_rate:.1%}")

        assert new_count == pool_size, f"Expected {pool_size} unique, got {new_count}"
        assert dup_count == total - pool_size
        assert throughput > 50, f"Throughput too low: {throughput:.1f} ev/s"

        # Verify DB row count
        with test_engine.connect() as conn:
            row = conn.execute(
                text("SELECT count(*) FROM processed_events WHERE topic='load.test'")
            ).fetchone()
        assert row[0] == pool_size
