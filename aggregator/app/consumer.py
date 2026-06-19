"""
consumer.py — Worker threads that consume events from Redis Stream,
perform deduplication via MySQL INSERT IGNORE, and persist to storage.

Deduplication Strategy:
  - UNIQUE KEY (topic, event_id) on processed_events table
  - INSERT IGNORE atomically inserts only if (topic, event_id) not present
  - rowcount == 0  →  duplicate detected, drop and log
  - rowcount == 1  →  new event, also write to outbox in same transaction

Transaction Isolation: REPEATABLE READ (MySQL InnoDB default)
  - Prevents dirty reads: worker never sees uncommitted data from other workers
  - Prevents phantom reads: stats reads within a transaction are stable
  - Combined with unique constraints: provides atomic dedup without explicit locks
  - Trade-off: possible phantom reads between transactions mitigated by unique constraint
"""
import json
import logging
import threading
import time
from typing import Optional

import redis
from sqlalchemy import text

from app.broker import (
    ack_message,
    ensure_consumer_group,
    get_redis_client,
    read_from_group,
)
from app.config import NUM_WORKERS, WORKER_BATCH_SIZE, WORKER_BLOCK_MS
from app.database import engine
from app.stats import increment_counter

logger = logging.getLogger(__name__)

# Track active worker count for /stats endpoint
_active_workers: int = 0
_workers_lock = threading.Lock()


def get_active_workers() -> int:
    with _workers_lock:
        return _active_workers


def _process_event(conn, event: dict) -> bool:
    """
    Attempt to insert event into processed_events using INSERT IGNORE.

    Returns True if event was new (processed), False if duplicate (dropped).

    Outbox entry is written in the same transaction as processed_events to
    guarantee at-least-once downstream delivery without side-effect duplication:
      - If DB commit succeeds → both rows are written atomically
      - If DB commit fails   → both are rolled back, Redis does NOT ACK → retry
    """
    if conn.dialect.name == "sqlite":
        insert_dedup = text("""
            INSERT OR IGNORE INTO processed_events
                (topic, event_id, source, timestamp, payload)
            VALUES
                (:topic, :event_id, :source, :timestamp, :payload)
        """)
    else:
        insert_dedup = text("""
            INSERT IGNORE INTO processed_events
                (topic, event_id, source, timestamp, payload)
            VALUES
                (:topic, :event_id, :source, :timestamp, :payload)
        """)

    insert_outbox = text("""
        INSERT INTO outbox (topic, event_id, payload)
        VALUES (:topic, :event_id, :payload)
    """)

    result = conn.execute(
        insert_dedup,
        {
            "topic": event.get("topic", ""),
            "event_id": event.get("event_id", ""),
            "source": event.get("source", ""),
            "timestamp": event.get("timestamp", ""),
            "payload": json.dumps(event.get("payload", {})),
        },
    )

    if result.rowcount == 0:
        # Duplicate: (topic, event_id) already exists — silently skip
        return False

    # New event: write to outbox in the SAME transaction (atomic)
    conn.execute(
        insert_outbox,
        {
            "topic": event.get("topic", ""),
            "event_id": event.get("event_id", ""),
            "payload": json.dumps(event.get("payload", {})),
        },
    )
    return True


def worker_loop(worker_id: str, stop_event: threading.Event) -> None:
    """Main loop for a single consumer worker thread."""
    global _active_workers

    with _workers_lock:
        _active_workers += 1

    redis_client: Optional[redis.Redis] = None
    logger.info(f"[{worker_id}] Worker started.")

    try:
        redis_client = get_redis_client()
        # Each worker uses its own consumer name in the group.
        # Redis Streams ensures each message is delivered to exactly one consumer.
        ensure_consumer_group(redis_client)

        while not stop_event.is_set():
            try:
                messages = read_from_group(
                    redis_client,
                    consumer_name=worker_id,
                    count=WORKER_BATCH_SIZE,
                    block_ms=WORKER_BLOCK_MS,
                )
            except Exception as exc:
                logger.error(f"[{worker_id}] Redis read error: {exc}")
                time.sleep(2)
                try:
                    redis_client = get_redis_client()
                except Exception:
                    pass
                continue

            for msg_id, event in messages:
                topic = event.get("topic", "?")
                event_id = event.get("event_id", "?")

                try:
                    # Open a DB transaction for each event
                    with engine.begin() as conn:
                        is_new = _process_event(conn, event)

                    if is_new:
                        logger.info(
                            f"[{worker_id}] PROCESSED topic={topic} event_id={event_id}"
                        )
                        increment_counter("unique_processed")
                    else:
                        logger.warning(
                            f"[{worker_id}] DUPLICATE_DROPPED topic={topic} event_id={event_id}"
                        )
                        increment_counter("duplicate_dropped")

                    # ACK only after successful DB commit (at-least-once guarantee)
                    ack_message(redis_client, msg_id)

                except Exception as exc:
                    logger.error(
                        f"[{worker_id}] ERROR processing event_id={event_id}: {exc}"
                    )
                    # Do NOT ACK — Redis will redeliver (at-least-once)

    finally:
        with _workers_lock:
            _active_workers -= 1
        logger.info(f"[{worker_id}] Worker stopped.")


def start_workers(stop_event: threading.Event) -> list:
    """Spawn NUM_WORKERS daemon threads and return them."""
    threads = []
    for i in range(1, NUM_WORKERS + 1):
        worker_id = f"worker-{i}"
        t = threading.Thread(
            target=worker_loop,
            args=(worker_id, stop_event),
            name=worker_id,
            daemon=True,
        )
        t.start()
        threads.append(t)
        logger.info(f"Started {worker_id}")
    return threads
