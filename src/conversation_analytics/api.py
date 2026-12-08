import os
import logging
from collections.abc import Awaitable, Callable

from fastapi import FastAPI, HTTPException, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from starlette.concurrency import run_in_threadpool

from conversation_analytics.events import AcceptedEvent, ConversationEvent
from conversation_analytics.publisher import (
    EventPublishError,
    EventPublisher,
    KafkaEventPublisher,
)

logger = logging.getLogger(__name__)

REQUESTS = Counter(
    "http_requests_total",
    "HTTP requests handled by the conversation API",
    ["method", "path", "status"],
)
REQUEST_DURATION = Histogram(
    "http_request_duration_seconds",
    "HTTP request duration in seconds",
    ["method", "path"],
)


def create_app(publisher: EventPublisher | None = None) -> FastAPI:
    event_publisher = (
        publisher
        if publisher is not None
        else KafkaEventPublisher(
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092"),
            topic=os.getenv("KAFKA_TOPIC", "conversation-events"),
        )
    )

    application = FastAPI(
        title="Conversation Analytics API",
        version="0.1.0",
    )
    application.state.publisher = event_publisher

    @application.middleware("http")
    async def record_http_metrics(
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        path = request.url.path
        with REQUEST_DURATION.labels(request.method, path).time():
            response = await call_next(request)
        REQUESTS.labels(request.method, path, str(response.status_code)).inc()
        return response

    @application.get("/health/live")
    async def liveness() -> dict[str, str]:
        return {"status": "alive"}

    @application.get("/health/ready")
    async def readiness(request: Request) -> dict[str, str]:
        ready = await run_in_threadpool(request.app.state.publisher.check_ready)
        if not ready:
            raise HTTPException(status_code=503, detail="event broker unavailable")
        return {"status": "ready"}

    @application.post(
        "/conversation/event",
        response_model=AcceptedEvent,
        status_code=202,
    )
    async def ingest_event(
        event: ConversationEvent,
        request: Request,
    ) -> AcceptedEvent:
        try:
            await run_in_threadpool(request.app.state.publisher.publish, event)
        except EventPublishError as error:
            logger.exception("Failed to publish conversation event")
            raise HTTPException(
                status_code=503,
                detail="event broker unavailable",
            ) from error
        return AcceptedEvent(event_id=event.event_id)

    @application.get("/metrics", include_in_schema=False)
    async def metrics() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return application


app = create_app()
