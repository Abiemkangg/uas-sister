"""
test_publish.py — Tests for POST /publish endpoint.
"""
import pytest
from tests.conftest import make_event


class TestPublishValid:
    def test_valid_single_event(self, client):
        """Single well-formed event must be accepted with 202."""
        payload = {"events": [make_event()]}
        resp = client.post("/publish", json=payload)
        assert resp.status_code == 202, resp.text
        data = resp.json()
        assert data["accepted"] == 1
        assert "accepted for processing" in data["message"]
        assert isinstance(data["accepted"], int)
        assert isinstance(data["message"], str)

    def test_valid_batch_events(self, client):
        """Batch of 10 valid events must all be accepted."""
        events = [make_event(topic="payment.done") for _ in range(10)]
        resp = client.post("/publish", json={"events": events})
        assert resp.status_code == 202, resp.text
        assert resp.json()["accepted"] == 10


class TestPublishValidation:
    def test_validation_errors(self, client):
        """Verify that events with missing fields or invalid format are rejected with 422."""
        # 1. Missing topic
        event = make_event()
        del event["topic"]
        assert client.post("/publish", json={"events": [event]}).status_code == 422

        # 2. Missing event_id
        event = make_event()
        del event["event_id"]
        assert client.post("/publish", json={"events": [event]}).status_code == 422

        # 3. Missing timestamp
        event = make_event()
        del event["timestamp"]
        assert client.post("/publish", json={"events": [event]}).status_code == 422

        # 4. Invalid timestamp format
        event = make_event()
        event["timestamp"] = "18-06-2026 23:00:00"  # wrong format
        resp = client.post("/publish", json={"events": [event]})
        assert resp.status_code == 422

        # 5. Empty events list
        assert client.post("/publish", json={"events": []}).status_code == 422

        # 6. Missing source
        event = make_event()
        del event["source"]
        assert client.post("/publish", json={"events": [event]}).status_code == 422


class TestHealthEndpoint:
    def test_health_endpoint_returns_200(self, client):
        """GET /health must return 200 or 503 with status field."""
        resp = client.get("/health")
        assert resp.status_code in (200, 503)
        body = resp.json()
        assert "status" in body
        assert "mysql" in body
        assert "redis" in body
