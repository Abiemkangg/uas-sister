"""
database.py — MySQL connection pool and table initialization.

Isolation level: REPEATABLE READ (MySQL InnoDB default).
- Prevents dirty reads and phantom reads within a transaction.
- Combined with unique constraints + INSERT IGNORE, provides
  atomic idempotent deduplication without explicit row locks.
"""
import logging
import time
from contextlib import contextmanager
from typing import Generator

from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker, Session

from app.config import DATABASE_URL

logger = logging.getLogger(__name__)

# Connection pool: pool_size=10 to support 3 workers + API concurrency
engine = create_engine(
    DATABASE_URL,
    pool_size=10,
    max_overflow=20,
    pool_pre_ping=True,          # auto-reconnect on stale connections
    pool_recycle=3600,
    isolation_level="REPEATABLE READ",
    echo=False,
)

SessionLocal = sessionmaker(bind=engine, autocommit=False, autoflush=False)


@contextmanager
def get_db() -> Generator[Session, None, None]:
    """Provide a transactional database session."""
    db = SessionLocal()
    try:
        yield db
        db.commit()
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


DDL_STATEMENTS = [
    # processed_events: primary dedup table
    # UNIQUE KEY on (topic, event_id) — atomic dedup via INSERT IGNORE
    """
    CREATE TABLE IF NOT EXISTS processed_events (
        id          BIGINT AUTO_INCREMENT PRIMARY KEY,
        topic       VARCHAR(255) NOT NULL,
        event_id    VARCHAR(255) NOT NULL,
        source      VARCHAR(255) NOT NULL,
        timestamp   VARCHAR(64)  NOT NULL,
        payload     JSON,
        received_at DATETIME(6)  NOT NULL DEFAULT NOW(6),
        UNIQUE KEY uq_topic_event (topic, event_id),
        INDEX idx_topic (topic),
        INDEX idx_received_at (received_at)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
    """,

    # outbox: tracks downstream dispatch; written in same txn as processed_events
    """
    CREATE TABLE IF NOT EXISTS outbox (
        id          BIGINT AUTO_INCREMENT PRIMARY KEY,
        topic       VARCHAR(255) NOT NULL,
        event_id    VARCHAR(255) NOT NULL,
        payload     JSON,
        dispatched  BOOLEAN      NOT NULL DEFAULT FALSE,
        created_at  DATETIME(6)  NOT NULL DEFAULT NOW(6),
        INDEX idx_dispatched (dispatched),
        INDEX idx_topic (topic)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
    """,

    # stats_counter: atomic increment counters — avoids lost-update with
    # UPDATE ... SET value = value + 1 (not read-modify-write)
    """
    CREATE TABLE IF NOT EXISTS stats_counter (
        key_name    VARCHAR(64)  PRIMARY KEY,
        value       BIGINT       NOT NULL DEFAULT 0
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
    """,
]

INIT_COUNTERS = [
    "INSERT IGNORE INTO stats_counter (key_name, value) VALUES ('received', 0)",
    "INSERT IGNORE INTO stats_counter (key_name, value) VALUES ('unique_processed', 0)",
    "INSERT IGNORE INTO stats_counter (key_name, value) VALUES ('duplicate_dropped', 0)",
]


def wait_for_db(retries: int = 30, delay: float = 2.0) -> None:
    """Retry loop: wait until MySQL is ready."""
    for attempt in range(1, retries + 1):
        try:
            with engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            logger.info("MySQL is ready.")
            return
        except Exception as exc:
            logger.warning(f"MySQL not ready (attempt {attempt}/{retries}): {exc}")
            time.sleep(delay)
    raise RuntimeError("Could not connect to MySQL after multiple retries.")


def init_db() -> None:
    """Create tables and seed counters if not exist."""
    wait_for_db()
    with engine.begin() as conn:
        for stmt in DDL_STATEMENTS:
            conn.execute(text(stmt))
        for stmt in INIT_COUNTERS:
            conn.execute(text(stmt))
    logger.info("Database initialized successfully.")
