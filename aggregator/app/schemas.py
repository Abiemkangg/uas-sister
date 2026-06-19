"""
schemas.py — Pydantic models for request/response validation.
"""
from datetime import datetime
from typing import Any, Dict, List, Optional
from pydantic import BaseModel, Field, field_validator


class Event(BaseModel):
    """Minimal event schema as per specification."""
    topic: str = Field(..., min_length=1, max_length=255, description="Event topic/category")
    event_id: str = Field(..., min_length=1, max_length=255, description="Unique event identifier")
    timestamp: str = Field(..., description="ISO8601 timestamp")
    source: str = Field(..., min_length=1, max_length=255, description="Event source service")
    payload: Dict[str, Any] = Field(default_factory=dict, description="Arbitrary event payload")

    @field_validator("timestamp")
    @classmethod
    def validate_timestamp(cls, v: str) -> str:
        """Ensure timestamp is a valid ISO8601 string."""
        try:
            datetime.fromisoformat(v.replace("Z", "+00:00"))
        except ValueError:
            raise ValueError(f"timestamp must be ISO8601 format, got: {v!r}")
        return v

    @field_validator("topic", "event_id", "source")
    @classmethod
    def no_empty_strings(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("Field must not be blank")
        return v


class PublishRequest(BaseModel):
    """Request body for POST /publish — supports single or batch events."""
    events: List[Event] = Field(..., min_length=1, description="One or more events to publish")


class PublishResponse(BaseModel):
    """Response for POST /publish."""
    accepted: int
    message: str


class EventRecord(BaseModel):
    """Represents a processed event returned by GET /events."""
    topic: str
    event_id: str
    source: str
    timestamp: str
    payload: Dict[str, Any]
    received_at: str


class StatsResponse(BaseModel):
    """Response for GET /stats."""
    received: int
    unique_processed: int
    duplicate_dropped: int
    duplicate_rate: float
    topics: List[str]
    uptime_seconds: float
    workers_active: int


class HealthResponse(BaseModel):
    status: str
    mysql: str
    redis: str
