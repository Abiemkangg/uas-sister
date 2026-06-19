"""
config.py — Environment variable configuration for publisher service.
"""
import os
from dotenv import load_dotenv

load_dotenv()

# Target aggregator URL
TARGET_URL = os.getenv("TARGET_URL", "http://aggregator:8080/publish")

# Publisher behaviour
TOTAL_EVENTS = int(os.getenv("TOTAL_EVENTS", "25000"))
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "20"))
DELAY_MS = int(os.getenv("DELAY_MS", "50"))
DUPLICATE_RATIO = float(os.getenv("DUPLICATE_RATIO", "0.35"))   # 35% duplicates
TOPICS = os.getenv("TOPICS", "order.created,payment.done,user.registered,inventory.updated").split(",")
SOURCE = os.getenv("SOURCE", "publisher-service")

# Unique pool size = total * (1 - duplicate_ratio) roughly
UNIQUE_POOL_SIZE = int(os.getenv("UNIQUE_POOL_SIZE", "500"))
