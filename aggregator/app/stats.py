"""
stats.py — Atomic statistics management using MySQL UPDATE counters.

Uses UPDATE ... SET value = value + N (not read-modify-write) to prevent
lost-updates under concurrent multi-worker access.
"""
import logging
from typing import Dict, List

from sqlalchemy import text

from app.database import engine

logger = logging.getLogger(__name__)


def increment_counter(key: str, amount: int = 1) -> None:
    """Atomically increment a named counter.

    Uses UPDATE ... SET value = value + :amount to avoid lost-update
    race conditions when multiple workers update stats simultaneously.
    """
    with engine.begin() as conn:
        conn.execute(
            text("UPDATE stats_counter SET value = value + :amount WHERE key_name = :key"),
            {"amount": amount, "key": key},
        )


def get_counters() -> Dict[str, int]:
    """Fetch all counter values in a single query."""
    with engine.connect() as conn:
        rows = conn.execute(text("SELECT key_name, value FROM stats_counter")).fetchall()
    return {row[0]: int(row[1]) for row in rows}


def get_topics() -> List[str]:
    """Return distinct topics that have been successfully processed."""
    with engine.connect() as conn:
        rows = conn.execute(
            text("SELECT DISTINCT topic FROM processed_events ORDER BY topic")
        ).fetchall()
    return [row[0] for row in rows]
