import logging
from typing import Protocol

from confluent_kafka import KafkaError, KafkaException, Message, Producer

from conversation_analytics.events import ConversationEvent

logger = logging.getLogger(__name__)


class EventPublishError(Exception):
    """Raised when an event cannot be acknowledged by the broker."""


class EventPublisher(Protocol):
    def publish(self, event: ConversationEvent) -> None: ...

    def check_ready(self) -> bool: ...


class KafkaEventPublisher:
    def __init__(
        self,
        bootstrap_servers: str,
        topic: str = "conversation-events",
    ) -> None:
        self._topic = topic
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "client.id": "conversation-ingestion-api",
                "acks": "all",
                "enable.idempotence": True,
            }
        )

    def publish(self, event: ConversationEvent) -> None:
        delivery_error: list[str] = []

        def on_delivery(error: KafkaError | None, _message: Message) -> None:
            if error is not None:
                delivery_error.append(str(error))

        try:
            self._producer.produce(
                self._topic,
                key=event.customer_id,
                value=event.model_dump_json(),
                on_delivery=on_delivery,
            )
            remaining = self._producer.flush(timeout=10)
        except (KafkaException, BufferError) as error:
            raise EventPublishError("Kafka rejected the event") from error

        if remaining:
            raise EventPublishError("Kafka did not acknowledge the event in time")
        if delivery_error:
            raise EventPublishError(delivery_error[0])

    def check_ready(self) -> bool:
        try:
            self._producer.list_topics(timeout=2)
        except KafkaException:
            logger.exception("Kafka readiness check failed")
            return False
        return True
