"""
main.py — FastAPI application entry point for aggregator service.

Endpoints:
  POST /publish          — accept single/batch events, push to Redis Stream
  GET  /events?topic=    — list unique processed events (optionally filtered by topic)
  GET  /stats            — received, unique_processed, duplicate_dropped, topics, uptime
  GET  /health           — liveness check for Docker healthcheck
"""
import logging
import threading
import time
from contextlib import asynccontextmanager
from typing import List, Optional

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
from sqlalchemy import text

from app.broker import publish_to_stream, wait_for_redis
from app.consumer import get_active_workers, start_workers
from app.database import engine, init_db
from app.schemas import (
    Event,
    EventRecord,
    HealthResponse,
    PublishRequest,
    PublishResponse,
    StatsResponse,
)
from app.stats import get_counters, get_topics, increment_counter

# ── Logging setup ────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger(__name__)

# ── Global state ─────────────────────────────────────────────────────────────
_start_time: float = time.time()
_stop_event: threading.Event = threading.Event()
_redis_client = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Startup / shutdown lifecycle."""
    global _redis_client

    logger.info("=== Aggregator starting up ===")

    # 1. Init MySQL tables
    init_db()

    # 2. Connect to Redis and ensure consumer group
    _redis_client = wait_for_redis()
    from app.broker import ensure_consumer_group
    ensure_consumer_group(_redis_client)

    # 3. Start worker threads
    start_workers(_stop_event)
    logger.info("=== Aggregator ready ===")

    yield

    # Shutdown
    logger.info("=== Aggregator shutting down ===")
    _stop_event.set()


# ── FastAPI app ───────────────────────────────────────────────────────────────
app = FastAPI(
    title="Event Aggregator",
    description="Distributed event processing service with idempotent deduplication.",
    version="1.0.0",
    lifespan=lifespan,
)


# ── POST /publish ─────────────────────────────────────────────────────────────
@app.post("/publish", response_model=PublishResponse, status_code=202)
async def publish_events(request: PublishRequest):
    """
    Accept a batch of events and push them to the Redis Stream.

    - Validates schema (topic, event_id, timestamp ISO8601, source, payload)
    - Batch is atomic: if Redis push fails mid-batch, client should retry
    - Deduplication happens asynchronously in consumer workers
    """
    if _redis_client is None:
        raise HTTPException(status_code=503, detail="Broker not available")

    pushed = 0
    for event in request.events:
        try:
            publish_to_stream(_redis_client, event.model_dump())
            pushed += 1
        except Exception as exc:
            logger.error(f"Failed to push event {event.event_id} to stream: {exc}")
            raise HTTPException(
                status_code=503,
                detail=f"Broker write failed after {pushed} events: {exc}",
            )

    # Increment received counter atomically
    increment_counter("received", pushed)
    logger.info(f"RECEIVED {pushed} event(s) pushed to stream.")

    return PublishResponse(
        accepted=pushed,
        message=f"{pushed} event(s) accepted for processing.",
    )


# ── GET /events ───────────────────────────────────────────────────────────────
@app.get("/events", response_model=List[EventRecord])
async def get_events(
    topic: Optional[str] = Query(None, description="Filter by topic"),
    limit: int = Query(100, ge=1, le=10000, description="Max results"),
    offset: int = Query(0, ge=0, description="Pagination offset"),
):
    """
    Return list of unique processed events.
    Optionally filter by topic. Results are ordered by received_at DESC.
    """
    base_sql = """
        SELECT topic, event_id, source, timestamp, payload, received_at
        FROM processed_events
    """
    params = {"limit": limit, "offset": offset}

    if topic:
        base_sql += " WHERE topic = :topic"
        params["topic"] = topic

    base_sql += " ORDER BY received_at DESC LIMIT :limit OFFSET :offset"

    with engine.connect() as conn:
        rows = conn.execute(text(base_sql), params).fetchall()

    import json as _json
    return [
        EventRecord(
            topic=row[0],
            event_id=row[1],
            source=row[2],
            timestamp=row[3],
            payload=_json.loads(row[4]) if isinstance(row[4], str) else (row[4] or {}),
            received_at=str(row[5]),
        )
        for row in rows
    ]


# ── GET /stats ────────────────────────────────────────────────────────────────
@app.get("/stats", response_model=StatsResponse)
async def get_stats():
    """
    Return aggregated system statistics.

    Fields:
      received           — total events accepted via POST /publish
      unique_processed   — events successfully deduplicated and stored
      duplicate_dropped  — events rejected as duplicates
      duplicate_rate     — duplicate_dropped / received (0 if received == 0)
      topics             — list of distinct topics seen
      uptime_seconds     — seconds since aggregator started
      workers_active     — number of currently running consumer workers
    """
    counters = get_counters()
    topics = get_topics()

    received = counters.get("received", 0)
    unique = counters.get("unique_processed", 0)
    dupes = counters.get("duplicate_dropped", 0)
    dup_rate = round(dupes / received, 4) if received > 0 else 0.0

    return StatsResponse(
        received=received,
        unique_processed=unique,
        duplicate_dropped=dupes,
        duplicate_rate=dup_rate,
        topics=topics,
        uptime_seconds=round(time.time() - _start_time, 2),
        workers_active=get_active_workers(),
    )


# ── GET /health ───────────────────────────────────────────────────────────────
@app.get("/health", response_model=HealthResponse)
async def health_check():
    """Liveness probe for Docker healthcheck and monitoring."""
    mysql_status = "ok"
    redis_status = "ok"

    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
    except Exception as exc:
        mysql_status = f"error: {exc}"

    try:
        if _redis_client:
            _redis_client.ping()
        else:
            redis_status = "not connected"
    except Exception as exc:
        redis_status = f"error: {exc}"

    overall = "healthy" if mysql_status == "ok" and redis_status == "ok" else "degraded"

    status_code = 200 if overall == "healthy" else 503
    return JSONResponse(
        status_code=status_code,
        content={"status": overall, "mysql": mysql_status, "redis": redis_status},
    )
