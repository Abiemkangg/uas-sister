"""
conftest.py — Shared pytest fixtures using in-memory SQLite + fakeredis.

Tests run fully offline (no Docker needed) by patching:
  - MySQL engine → SQLite in-memory (via SQLAlchemy)
  - Redis client → fakeredis.FakeRedis
"""
import json
import threading
import time
import uuid
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

# ── File-based SQLite engine for robust concurrency & persistence testing ─────
import os
TEST_DB_FILE = "test_temp.db"
if os.path.exists(TEST_DB_FILE):
    try:
        os.remove(TEST_DB_FILE)
    except Exception:
        pass

TEST_DB_URL = f"sqlite:///{TEST_DB_FILE}"

test_engine = create_engine(
    TEST_DB_URL,
    connect_args={"check_same_thread": False, "timeout": 30},
)

# ── Monkeypatch Database Engine & wait_for_db for offline testing ─────────────
import app.database
import app.stats
import app.consumer

app.database.engine = test_engine
app.database.SessionLocal.configure(bind=test_engine)
app.stats.engine = test_engine
app.consumer.engine = test_engine
app.database.wait_for_db = lambda *args, **kwargs: None

DDL = [
    """
    CREATE TABLE IF NOT EXISTS processed_events (
        id          INTEGER PRIMARY KEY AUTOINCREMENT,
        topic       TEXT NOT NULL,
        event_id    TEXT NOT NULL,
        source      TEXT NOT NULL,
        timestamp   TEXT NOT NULL,
        payload     TEXT,
        received_at TEXT NOT NULL DEFAULT (datetime('now')),
        UNIQUE (topic, event_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS outbox (
        id          INTEGER PRIMARY KEY AUTOINCREMENT,
        topic       TEXT NOT NULL,
        event_id    TEXT NOT NULL,
        payload     TEXT,
        dispatched  INTEGER NOT NULL DEFAULT 0,
        created_at  TEXT NOT NULL DEFAULT (datetime('now'))
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS stats_counter (
        key_name    TEXT PRIMARY KEY,
        value       INTEGER NOT NULL DEFAULT 0
    )
    """,
]

INIT_COUNTERS = [
    "INSERT OR IGNORE INTO stats_counter (key_name, value) VALUES ('received', 0)",
    "INSERT OR IGNORE INTO stats_counter (key_name, value) VALUES ('unique_processed', 0)",
    "INSERT OR IGNORE INTO stats_counter (key_name, value) VALUES ('duplicate_dropped', 0)",
]


def setup_test_db():
    """Initialize all tables in the in-memory SQLite database."""
    with test_engine.begin() as conn:
        for stmt in DDL:
            conn.execute(text(stmt))
        for stmt in INIT_COUNTERS:
            conn.execute(text(stmt))


def teardown_test_db():
    """Drop all tables to reset state between tests."""
    with test_engine.begin() as conn:
        conn.execute(text("DELETE FROM processed_events"))
        conn.execute(text("DELETE FROM outbox"))
        conn.execute(text("UPDATE stats_counter SET value = 0"))


# ── Fake Redis using a simple in-memory dict ──────────────────────────────────
class FakeRedisStream:
    """Minimal fake Redis that supports xadd and ping for tests."""

    def __init__(self):
        self.stream = []
        self._lock = threading.Lock()

    def xadd(self, key, fields):
        with self._lock:
            msg_id = f"{int(time.time() * 1000)}-{len(self.stream)}"
            self.stream.append((msg_id, fields))
            return msg_id

    def ping(self):
        return True

    def xgroup_create(self, *args, **kwargs):
        pass

    def xreadgroup(self, *args, **kwargs):
        return []

    def xack(self, *args, **kwargs):
        pass


@pytest.fixture(scope="session", autouse=True)
def patch_engine():
    """Setup test database tables once at the start of the session."""
    setup_test_db()
    yield
    test_engine.dispose()
    if os.path.exists(TEST_DB_FILE):
        try:
            os.remove(TEST_DB_FILE)
        except Exception:
            pass


@pytest.fixture(autouse=True)
def reset_db():
    """Reset data between each test."""
    teardown_test_db()
    yield
    teardown_test_db()


@pytest.fixture(scope="session")
def fake_redis():
    """Return a shared FakeRedisStream instance."""
    return FakeRedisStream()


@pytest.fixture(scope="session")
def client(fake_redis, patch_engine):
    """FastAPI TestClient with mocked Redis and DB."""
    with patch("app.broker.wait_for_redis", return_value=fake_redis), \
         patch("app.broker.ensure_consumer_group"), \
         patch("app.consumer.start_workers"), \
         patch("app.database.init_db"), \
         patch("app.main._redis_client", fake_redis):
        from app.main import app
        with TestClient(app, raise_server_exceptions=True) as c:
            yield c


# ── Helper builders ───────────────────────────────────────────────────────────

def make_event(
    topic: str = "order.created",
    event_id: str = None,
    source: str = "test-service",
    payload: dict = None,
) -> dict:
    return {
        "topic": topic,
        "event_id": event_id or str(uuid.uuid4()),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "source": source,
        "payload": payload or {"key": "value"},
    }


def make_batch(n: int = 5, topic: str = "order.created") -> dict:
    return {"events": [make_event(topic=topic) for _ in range(n)]}
