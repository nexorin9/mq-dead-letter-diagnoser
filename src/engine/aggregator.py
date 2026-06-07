"""Aggregation and clustering for diagnosed dead letter messages."""

from dataclasses import dataclass, field
from typing import Dict, List, Any
from collections import defaultdict

from .models import DeadLetterMessage
from .reasons import ErrorReason


@dataclass
class DiagnosisSummary:
    """Summary of dead letter diagnostics.

    Attributes:
        total: Total number of dead letter messages
        by_reason: Count of messages grouped by error reason
        by_queue: Count of messages grouped by source queue
        by_source: Count of messages grouped by source (rabbitmq/kafka)
        severity_scores: Severity score per queue (1-5 scale)
        messages_by_pattern: Messages grouped by pattern string
    """

    total: int = 0
    by_reason: Dict[str, int] = field(default_factory=dict)
    by_queue: Dict[str, int] = field(default_factory=dict)
    by_source: Dict[str, int] = field(default_factory=dict)
    severity_scores: Dict[str, int] = field(default_factory=dict)
    messages_by_pattern: Dict[str, List[DeadLetterMessage]] = field(default_factory=dict)

    def reason_distribution(self) -> List[tuple]:
        """Return reason counts sorted by frequency (descending)."""
        return sorted(self.by_reason.items(), key=lambda x: x[1], reverse=True)

    def queue_distribution(self) -> List[tuple]:
        """Return queue counts sorted by frequency (descending)."""
        return sorted(self.by_queue.items(), key=lambda x: x[1], reverse=True)

    def top_severity_queues(self, limit: int = 5) -> List[tuple]:
        """Return queues with highest severity scores."""
        return sorted(self.severity_scores.items(), key=lambda x: x[1], reverse=True)[:limit]


def severity_score(reason: str, count: int) -> int:
    """Calculate severity score (1-5) for a queue based on error reason and count.

    Args:
        reason: Error reason string
        count: Number of messages with this reason

    Returns:
        Severity score from 1 (lowest) to 5 (highest)
    """
    # Base severity by reason type
    base_severity = {
        "TIMEOUT": 2,
        "FIELD_TRUNCATED": 3,
        "MESSAGE_REJECTED": 3,
        "CONNECTION_REFUSED": 4,
        "VERSION_INCOMPATIBLE": 3,
        "FORMAT_ERROR": 3,
        "PAYLOAD_TOO_LARGE": 3,
        "SERIALIZATION_ERROR": 3,
        "UNKNOWN": 1,
    }

    base = base_severity.get(reason.upper(), 1)

    # Scale by count: small counts (1-3) stay at base, larger counts increase severity
    if count >= 100:
        return min(5, base + 2)
    elif count >= 50:
        return min(5, base + 1)
    elif count >= 10:
        return min(5, base)
    else:
        return base


def aggregate(messages: List[DeadLetterMessage]) -> DiagnosisSummary:
    """Aggregate a list of diagnosed messages into a summary.

    Args:
        messages: List of DeadLetterMessage objects from diagnose()

    Returns:
        DiagnosisSummary with aggregated statistics
    """
    summary = DiagnosisSummary()
    summary.total = len(messages)

    for msg in messages:
        # Count by reason
        reason_key = msg.reason
        summary.by_reason[reason_key] = summary.by_reason.get(reason_key, 0) + 1

        # Count by queue
        queue = msg.source_queue or "unknown"
        summary.by_queue[queue] = summary.by_queue.get(queue, 0) + 1

        # Count by source (RabbitMQ vs Kafka)
        source = "kafka" if msg.is_kafka else "rabbitmq"
        summary.by_source[source] = summary.by_source.get(source, 0) + 1

        # Cluster by pattern
        pattern = msg.extracted_details.get("pattern", "unknown")
        if pattern not in summary.messages_by_pattern:
            summary.messages_by_pattern[pattern] = []
        summary.messages_by_pattern[pattern].append(msg)

    # Calculate severity scores per queue
    for queue, count in summary.by_queue.items():
        # Find the dominant reason for this queue
        queue_reasons: Dict[str, int] = defaultdict(int)
        for msg in messages:
            if msg.source_queue == queue or (not msg.source_queue and queue == "unknown"):
                queue_reasons[msg.reason] += 1

        dominant_reason = max(queue_reasons.items(), key=lambda x: x[1])[0] if queue_reasons else "UNKNOWN"
        summary.severity_scores[queue] = severity_score(dominant_reason, count)

    return summary


def cluster_by_pattern(messages: List[DeadLetterMessage]) -> Dict[str, List[DeadLetterMessage]]:
    """Cluster messages by their extracted pattern.

    Args:
        messages: List of DeadLetterMessage objects

    Returns:
        Dictionary mapping pattern string to list of messages with that pattern
    """
    clusters: Dict[str, List[DeadLetterMessage]] = defaultdict(list)

    for msg in messages:
        pattern = msg.extracted_details.get("pattern", "unknown")
        clusters[pattern].append(msg)

    return dict(clusters)