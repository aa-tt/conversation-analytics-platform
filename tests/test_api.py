from fastapi.testclient import TestClient

from conversation_analytics.api import create_app
from conversation_analytics.events import ConversationEvent
from conversation_analytics.publisher import EventPublishError


class FakePublisher:
    def __init__(self, *, ready: bool = True, fail_publish: bool = False) -> None:
        self.ready = ready
        self.fail_publish = fail_publish
        self.events: list[ConversationEvent] = []

    def publish(self, event: ConversationEvent) -> None:
        if self.fail_publish:
            raise EventPublishError("broker unavailable")
        self.events.append(event)

    def check_ready(self) -> bool:
        return self.ready


def test_ingestion_publishes_customer_keyed_event() -> None:
    publisher = FakePublisher()
    client = TestClient(create_app(publisher))

    response = client.post(
        "/conversation/event",
        json={
            "event_id": "event-1",
            "conversation_id": "conversation-1",
            "customer_id": "customer-1",
            "message": "I need help with my bill",
            "timestamp": "2026-12-07T10:00:00Z",
        },
    )

    assert response.status_code == 202
    assert response.json() == {"event_id": "event-1", "status": "accepted"}
    assert len(publisher.events) == 1
    assert publisher.events[0].customer_id == "customer-1"


def test_ingestion_rejects_timestamp_without_timezone() -> None:
    client = TestClient(create_app(FakePublisher()))

    response = client.post(
        "/conversation/event",
        json={
            "event_id": "event-1",
            "conversation_id": "conversation-1",
            "customer_id": "customer-1",
            "message": "Help",
            "timestamp": "2026-12-07T10:00:00",
        },
    )

    assert response.status_code == 422


def test_ingestion_returns_service_unavailable_when_publish_fails() -> None:
    client = TestClient(create_app(FakePublisher(fail_publish=True)))

    response = client.post(
        "/conversation/event",
        json={
            "event_id": "event-1",
            "conversation_id": "conversation-1",
            "customer_id": "customer-1",
            "message": "Help",
            "timestamp": "2026-12-07T10:00:00Z",
        },
    )

    assert response.status_code == 503


def test_readiness_reports_unavailable_broker() -> None:
    client = TestClient(create_app(FakePublisher(ready=False)))

    response = client.get("/health/ready")

    assert response.status_code == 503


def test_metrics_endpoint_exposes_prometheus_content_type() -> None:
    client = TestClient(create_app(FakePublisher()))

    response = client.get("/metrics")

    assert response.status_code == 200
    assert "text/plain" in response.headers["content-type"]
