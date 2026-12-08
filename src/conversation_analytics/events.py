from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field, field_validator


class ConversationEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: str = Field(min_length=1, max_length=128)
    conversation_id: str = Field(min_length=1, max_length=128)
    customer_id: str = Field(min_length=1, max_length=128)
    message: str = Field(min_length=1, max_length=16_000)
    timestamp: datetime

    @field_validator("timestamp")
    @classmethod
    def timestamp_must_include_timezone(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("timestamp must include a timezone")
        return value


class AcceptedEvent(BaseModel):
    event_id: str
    status: str = "accepted"
