"""
main.py — Publisher service: generates events with ≥30% duplicates
and sends them in batches to the aggregator's POST /publish endpoint.

Strategy:
  - Maintains a pool of UNIQUE_POOL_SIZE unique event_ids per topic
  - Each batch: (1-DUPLICATE_RATIO) fraction uses new ids, rest reuses pool
  - Logs throughput/latency metrics every 1000 events
"""
import json
import logging
import random
import time
import uuid
from datetime import datetime, timezone
from typing import List

import requests

from app.config import (
    BATCH_SIZE,
    DELAY_MS,
    DUPLICATE_RATIO,
    SOURCE,
    TARGET_URL,
    TOPICS,
    TOTAL_EVENTS,
    UNIQUE_POOL_SIZE,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] publisher — %(message)s",
)
logger = logging.getLogger(__name__)


def wait_for_aggregator(retries: int = 30, delay: float = 3.0) -> None:
    """Retry until the aggregator /health endpoint responds OK."""
    health_url = TARGET_URL.replace("/publish", "/health")
    for attempt in range(1, retries + 1):
        try:
            resp = requests.get(health_url, timeout=5)
            if resp.status_code == 200:
                logger.info(f"Aggregator is ready at {health_url}")
                return
        except Exception as exc:
            logger.warning(f"Aggregator not ready (attempt {attempt}/{retries}): {exc}")
        time.sleep(delay)
    raise RuntimeError("Aggregator did not become ready in time.")


def make_event(topic: str, event_id: str) -> dict:
    """Build a valid event dict."""
    return {
        "topic": topic,
        "event_id": event_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "source": SOURCE,
        "payload": {
            "value": random.randint(1, 10000),
            "tag": random.choice(["alpha", "beta", "gamma"]),
        },
    }


def build_batch(
    topic_pools: dict,
    batch_size: int,
    duplicate_ratio: float,
) -> List[dict]:
    """
    Build one batch of events.
    - duplicate_ratio fraction: reuse existing event_ids (duplicates)
    - remainder: generate new event_ids and add to pool
    """
    batch = []
    n_dupes = int(batch_size * duplicate_ratio)
    n_new = batch_size - n_dupes

    topic = random.choice(TOPICS)
    pool = topic_pools.setdefault(topic, [])

    # New events
    for _ in range(n_new):
        eid = str(uuid.uuid4())
        pool.append(eid)
        batch.append(make_event(topic, eid))

    # Duplicate events — reuse from pool (if pool big enough)
    if pool:
        for _ in range(n_dupes):
            eid = random.choice(pool)
            batch.append(make_event(topic, eid))

    random.shuffle(batch)
    return batch


def run() -> None:
    wait_for_aggregator()

    topic_pools: dict = {}
    sent_total = 0
    failed_total = 0
    dup_sent = 0
    start_time = time.time()

    logger.info(
        f"Starting publisher: TOTAL={TOTAL_EVENTS}, BATCH={BATCH_SIZE}, "
        f"DUPLICATE_RATIO={DUPLICATE_RATIO}, TOPICS={TOPICS}"
    )

    while sent_total < TOTAL_EVENTS:
        remaining = TOTAL_EVENTS - sent_total
        batch_size = min(BATCH_SIZE, remaining)

        batch = build_batch(topic_pools, batch_size, DUPLICATE_RATIO)

        # Count duplicates in this batch for logging
        dup_in_batch = sum(
            1 for e in batch
            if any(
                e["event_id"] in topic_pools.get(t, [])
                for t in TOPICS
            )
        )

        try:
            resp = requests.post(
                TARGET_URL,
                json={"events": batch},
                timeout=10,
            )
            resp.raise_for_status()
            sent_total += len(batch)
            dup_sent += int(len(batch) * DUPLICATE_RATIO)

            if sent_total % 1000 < batch_size:
                elapsed = time.time() - start_time
                throughput = sent_total / elapsed if elapsed > 0 else 0
                logger.info(
                    f"PROGRESS sent={sent_total}/{TOTAL_EVENTS} "
                    f"throughput={throughput:.1f} ev/s "
                    f"dup_ratio={DUPLICATE_RATIO:.0%}"
                )

        except requests.HTTPError as exc:
            logger.error(f"HTTP error: {exc} — response: {exc.response.text[:200]}")
            failed_total += 1
            time.sleep(1)
        except Exception as exc:
            logger.error(f"Request failed: {exc}")
            failed_total += 1
            time.sleep(2)

        if DELAY_MS > 0:
            time.sleep(DELAY_MS / 1000.0)

    elapsed = time.time() - start_time
    throughput = sent_total / elapsed if elapsed > 0 else 0
    logger.info(
        f"DONE: sent={sent_total} failed_batches={failed_total} "
        f"elapsed={elapsed:.1f}s throughput={throughput:.1f} ev/s"
    )


if __name__ == "__main__":
    run()
