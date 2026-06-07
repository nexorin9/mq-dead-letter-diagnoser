"""Data models for dead letter messages."""

from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional, Dict, Any


@dataclass
class DeadLetterMessage:
    """Represents a dead letter message with diagnostic metadata.

    Attributes:
        message_id: Unique identifier for the message
        timestamp: When the message was marked as dead
        reason: Error reason enum
        error_text: Raw error text or exception message
        headers: Message headers (RabbitMQ x-death or Kafka headers)
        body: Raw message body
        source_queue: Original queue where message was published
        partition: Kafka partition (optional)
        offset: Kafka offset (optional)
    """

    message_id: str
    timestamp: datetime
    reason: str
    error_text: str
    headers: Dict[str, Any] = field(default_factory=dict)
    body: Optional[bytes] = None
    source_queue: str = ""
    partition: Optional[int] = None
    offset: Optional[int] = None
    extracted_details: Dict[str, Any] = field(default_factory=dict)

    @property
    def body_text(self) -> str:
        """Decode body as UTF-8 string, return empty string if decode fails."""
        if self.body is None:
            return ""
        try:
            return self.body.decode("utf-8")
        except UnicodeDecodeError:
            return self.body.decode("utf-8", errors="replace")

    @property
    def is_kafka(self) -> bool:
        """Check if this is a Kafka message."""
        return self.partition is not None or self.offset is not None

    @property
    def is_rabbitmq(self) -> bool:
        """Check if this is a RabbitMQ message."""
        return "x-death" in self.headers or "x-first-death-reason" in self.headers

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for serialization."""
        return {
            "message_id": self.message_id,
            "timestamp": self.timestamp.isoformat() if self.timestamp else None,
            "reason": self.reason,
            "error_text": self.error_text,
            "headers": self.headers,
            "body_text": self.body_text[:500] if self.body else "",
            "source_queue": self.source_queue,
            "partition": self.partition,
            "offset": self.offset,
            "extracted_details": self.extracted_details,
        }