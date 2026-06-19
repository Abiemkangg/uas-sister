"""
broker.py — Redis Streams client for aggregator.

Uses Redis Streams with consumer groups for:
- At-least-once delivery (message persisted until ACK)
- Multiple consumer workers without duplicate processing at Redis level
- Ordering within the stream (XADD gives monotonic IDs)
"""
import json
import logging
import time

import redis

from app.config import (
    REDIS_HOST,
    REDIS_PORT,
    REDIS_STREAM_KEY,
    REDIS_CONSUMER_GROUP,
)

logger = logging.getLogger(__name__)


def get_redis_client() -> redis.Redis:
    """Create a Redis client with retry."""
    client = redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        decode_responses=True,
        socket_connect_timeout=5,
        socket_timeout=5,
        retry_on_timeout=True,
    )
    return client


def wait_for_redis(retries: int = 30, delay: float = 2.0) -> redis.Redis:
    """Retry loop: wait until Redis is ready."""
    client = get_redis_client()
    for attempt in range(1, retries + 1):
        try:
            client.ping()
            logger.info("Redis is ready.")
            return client
        except Exception as exc:
            logger.warning(f"Redis not ready (attempt {attempt}/{retries}): {exc}")
            time.sleep(delay)
    raise RuntimeError("Could not connect to Redis after multiple retries.")


def ensure_consumer_group(client: redis.Redis) -> None:
    """Create the consumer group if it does not exist."""
    try:
        # '0' means start from the very beginning of the stream
        client.xgroup_create(REDIS_STREAM_KEY, REDIS_CONSUMER_GROUP, id="0", mkstream=True)
        logger.info(f"Consumer group '{REDIS_CONSUMER_GROUP}' created on stream '{REDIS_STREAM_KEY}'.")
    except redis.exceptions.ResponseError as exc:
        if "BUSYGROUP" in str(exc):
            logger.info(f"Consumer group '{REDIS_CONSUMER_GROUP}' already exists.")
        else:
            raise


def publish_to_stream(client: redis.Redis, event: dict) -> str:
    """Push a single event dict to the Redis stream. Returns the stream message ID."""
    msg_id = client.xadd(REDIS_STREAM_KEY, {"data": json.dumps(event)})
    return msg_id


def read_from_group(
    client: redis.Redis,
    consumer_name: str,
    count: int = 10,
    block_ms: int = 1000,
) -> list:
    """
    Read new (undelivered) messages from the consumer group.
    Returns list of (msg_id, data_dict) tuples.
    """
    results = client.xreadgroup(
        groupname=REDIS_CONSUMER_GROUP,
        consumername=consumer_name,
        streams={REDIS_STREAM_KEY: ">"},
        count=count,
        block=block_ms,
    )
    if not results:
        return []

    messages = []
    for _stream, entries in results:
        for msg_id, fields in entries:
            try:
                data = json.loads(fields["data"])
                messages.append((msg_id, data))
            except (KeyError, json.JSONDecodeError) as exc:
                logger.error(f"Failed to decode message {msg_id}: {exc}")
                # ACK malformed messages so they don't block the stream
                client.xack(REDIS_STREAM_KEY, REDIS_CONSUMER_GROUP, msg_id)
    return messages


def ack_message(client: redis.Redis, msg_id: str) -> None:
    """Acknowledge a processed message."""
    client.xack(REDIS_STREAM_KEY, REDIS_CONSUMER_GROUP, msg_id)
