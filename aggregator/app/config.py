"""
config.py — Environment variable configuration for aggregator service.
"""
import os
from dotenv import load_dotenv

load_dotenv()

# MySQL
MYSQL_HOST = os.getenv("MYSQL_HOST", "storage")
MYSQL_PORT = int(os.getenv("MYSQL_PORT", "3306"))
MYSQL_USER = os.getenv("MYSQL_USER", "appuser")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "apppass")
MYSQL_DATABASE = os.getenv("MYSQL_DATABASE", "eventsdb")

DATABASE_URL = (
    f"mysql+pymysql://{MYSQL_USER}:{MYSQL_PASSWORD}"
    f"@{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DATABASE}"
    f"?charset=utf8mb4"
)

# Redis
REDIS_HOST = os.getenv("REDIS_HOST", "broker")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_STREAM_KEY = "events:stream"
REDIS_CONSUMER_GROUP = "aggregator-group"

# Worker
NUM_WORKERS = int(os.getenv("NUM_WORKERS", "3"))
WORKER_BLOCK_MS = int(os.getenv("WORKER_BLOCK_MS", "1000"))
WORKER_BATCH_SIZE = int(os.getenv("WORKER_BATCH_SIZE", "10"))
