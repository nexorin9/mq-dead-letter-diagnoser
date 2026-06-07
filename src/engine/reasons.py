"""Error reason enumeration for dead letter classification."""

from enum import Enum, auto


class ErrorReason(Enum):
    """Classification reasons for dead letter messages.

    These cover the most common scenarios encountered in message queue dead letters,
    particularly for RabbitMQ and Kafka deployments.
    """

    TIMEOUT = auto()
    """Message expired due to TTL timeout."""

    FIELD_TRUNCATED = auto()
    """Message field was truncated during processing."""

    MESSAGE_REJECTED = auto()
    """Message was explicitly rejected by consumer."""

    CONNECTION_REFUSED = auto()
    """Connection to downstream service was refused."""

    VERSION_INCOMPATIBLE = auto()
    """Message format version is incompatible with consumer."""

    FORMAT_ERROR = auto()
    """Message has malformed format or cannot be parsed."""

    UNKNOWN = auto()
    """Could not determine the reason."""

    PAYLOAD_TOO_LARGE = auto()
    """Message payload exceeds size limit."""

    SERIALIZATION_ERROR = auto()
    """Failed to serialize/deserialize message."""

    @classmethod
    def from_string(cls, reason_str: str) -> "ErrorReason":
        """Parse reason from string (case-insensitive)."""
        if not reason_str:
            return cls.UNKNOWN
        upper = reason_str.upper().replace("-", "_").replace(" ", "_")
        for member in cls:
            if member.name == upper:
                return member
        return cls.UNKNOWN

    def __str__(self) -> str:
        return self.name

    @property
    def description(self) -> str:
        """Human-readable description of this error reason."""
        descriptions = {
            "TIMEOUT": "消息超时未消费",
            "FIELD_TRUNCATED": "字段被截断",
            "MESSAGE_REJECTED": "消息被消费者拒绝",
            "CONNECTION_REFUSED": "连接被拒",
            "VERSION_INCOMPATIBLE": "版本不兼容",
            "FORMAT_ERROR": "格式错误",
            "UNKNOWN": "未知原因",
            "PAYLOAD_TOO_LARGE": "消息体过大",
            "SERIALIZATION_ERROR": "序列化错误",
        }
        return descriptions.get(self.name, self.name)