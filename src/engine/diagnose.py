"""Main diagnostic functions for dead letter analysis."""

from typing import List, Dict, Any, Optional
from datetime import datetime

from .models import DeadLetterMessage
from .reasons import ErrorReason
from .classifier import ReasonClassifier


def diagnose(
    messages: List[Dict[str, Any]],
    default_queue: str = "unknown",
) -> List[DeadLetterMessage]:
    """Diagnose a list of raw messages and return classified dead letter objects.

    Args:
        messages: List of message dictionaries from adapter layer.
                  Each dict should contain: message_id, timestamp, error_text,
                  headers (optional), body (optional), source_queue (optional),
                  partition (optional), offset (optional)
        default_queue: Default queue name if not specified in message

    Returns:
        List of DeadLetterMessage objects with reason and extracted details populated
    """
    classifier = ReasonClassifier()
    results: List[DeadLetterMessage] = []

    for msg in messages:
        # Parse timestamp
        timestamp = msg.get("timestamp")
        if isinstance(timestamp, str):
            try:
                timestamp = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
            except (ValueError, AttributeError):
                timestamp = datetime.now()
        elif timestamp is None:
            timestamp = datetime.now()

        # Extract RabbitMQ-specific reason if available
        rmq_reason = None
        headers = msg.get("headers", {})
        if isinstance(headers, dict):
            rmq_reason = headers.get("x-first-death-reason")

        # Get error text from various possible fields
        error_text = (
            msg.get("error_text")
            or msg.get("error")
            or msg.get("exception")
            or msg.get("reason", "")
        )

        # Classify the error
        reason, extracted_details = classifier.classify(
            error_text=error_text,
            headers=headers,
            rmq_reason=rmq_reason,
        )

        # Create dead letter message object
        dlq_msg = DeadLetterMessage(
            message_id=str(msg.get("message_id", msg.get("id", "unknown"))),
            timestamp=timestamp,
            reason=str(reason),
            error_text=error_text,
            headers=headers if isinstance(headers, dict) else {},
            body=msg.get("body"),
            source_queue=msg.get("source_queue", msg.get("queue", default_queue)),
            partition=msg.get("partition"),
            offset=msg.get("offset"),
            extracted_details=extracted_details,
        )

        results.append(dlq_msg)

    return results


def diagnose_single(msg: Dict[str, Any]) -> DeadLetterMessage:
    """Diagnose a single message.

    Args:
        msg: Message dictionary

    Returns:
        Diagnosed DeadLetterMessage
    """
    results = diagnose([msg])
    return results[0] if results else None