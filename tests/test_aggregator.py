"""Tests for aggregation and clustering functions."""

import pytest
from datetime import datetime

from src.engine.models import DeadLetterMessage
from src.engine.aggregator import (
    DiagnosisSummary,
    aggregate,
    cluster_by_pattern,
    severity_score,
)


def make_message(
    message_id: str,
    reason: str,
    source_queue: str = "test-queue",
    pattern: str = "unknown",
    is_kafka: bool = False,
) -> DeadLetterMessage:
    """Helper to create a test DeadLetterMessage."""
    return DeadLetterMessage(
        message_id=message_id,
        timestamp=datetime.now(),
        reason=reason,
        error_text=f"error for {message_id}",
        headers={"x-death": []} if not is_kafka else {},
        body=None,
        source_queue=source_queue,
        partition=0 if is_kafka else None,
        offset=100 if is_kafka else None,
        extracted_details={"pattern": pattern},
    )


class TestSeverityScore:
    """Tests for severity_score function."""

    def test_severity_timeout_low(self):
        """Timeout with small count should have low severity."""
        assert severity_score("TIMEOUT", 5) == 2

    def test_severity_timeout_high_count(self):
        """Timeout with high count should have elevated severity."""
        assert severity_score("TIMEOUT", 100) == 4

    def test_severity_connection_refused_high(self):
        """Connection refused should have high base severity."""
        assert severity_score("CONNECTION_REFUSED", 10) == 4

    def test_severity_unknown_low(self):
        """Unknown reason should have lowest severity."""
        assert severity_score("UNKNOWN", 1) == 1

    def test_severity_caps_insensitive(self):
        """Should handle uppercase reason strings."""
        assert severity_score("TIMEOUT", 10) == 2

    def test_severity_invalid_reason(self):
        """Invalid reason should default to base severity1 but count scaling applies."""
        # count50 triggers +1 scaling, so1 + 1 = 2
        assert severity_score("INVALID_REASON", 50) == 2
        # small count stays at base
        assert severity_score("INVALID_REASON", 3) == 1


class TestAggregate:
    """Tests for aggregate function."""

    def test_aggregate_empty(self):
        """Empty message list should produce empty summary."""
        summary = aggregate([])
        assert summary.total == 0
        assert summary.by_reason == {}
        assert summary.by_queue == {}
        assert summary.by_source == {}

    def test_aggregate_single_message(self):
        """Single message should be counted correctly."""
        msg = make_message("msg-1", "TIMEOUT", "queue-a", "timeout")
        summary = aggregate([msg])

        assert summary.total == 1
        assert summary.by_reason == {"TIMEOUT": 1}
        assert summary.by_queue == {"queue-a": 1}
        assert summary.by_source == {"rabbitmq": 1}

    def test_aggregate_multiple_messages_same_reason(self):
        """Multiple messages with same reason should be grouped."""
        msgs = [
            make_message("msg-1", "TIMEOUT", "queue-a", "timeout"),
            make_message("msg-2", "TIMEOUT", "queue-a", "timeout"),
            make_message("msg-3", "TIMEOUT", "queue-b", "timeout"),
        ]
        summary = aggregate(msgs)

        assert summary.total == 3
        assert summary.by_reason == {"TIMEOUT": 3}
        assert summary.by_queue == {"queue-a": 2, "queue-b": 1}

    def test_aggregate_multiple_reasons(self):
        """Messages with different reasons should be counted separately."""
        msgs = [
            make_message("msg-1", "TIMEOUT", "queue-a", "timeout"),
            make_message("msg-2", "CONNECTION_REFUSED", "queue-a", "connection_refused"),
            make_message("msg-3", "FORMAT_ERROR", "queue-b", "parse_error"),
        ]
        summary = aggregate(msgs)

        assert summary.total == 3
        assert summary.by_reason == {
            "TIMEOUT": 1,
            "CONNECTION_REFUSED": 1,
            "FORMAT_ERROR": 1,
        }

    def test_aggregate_by_source_rabbitmq(self):
        """RabbitMQ messages should be counted correctly."""
        msgs = [
            make_message("msg-1", "TIMEOUT", "queue-a", "timeout", is_kafka=False),
            make_message("msg-2", "TIMEOUT", "queue-b", "timeout", is_kafka=False),
        ]
        summary = aggregate(msgs)

        assert summary.by_source == {"rabbitmq": 2}

    def test_aggregate_by_source_kafka(self):
        """Kafka messages should be counted correctly."""
        msgs = [
            make_message("msg-1", "TIMEOUT", "queue-a", "timeout", is_kafka=True),
            make_message("msg-2", "TIMEOUT", "queue-b", "timeout", is_kafka=True),
        ]
        summary = aggregate(msgs)

        assert summary.by_source == {"kafka": 2}

    def test_aggregate_by_source_mixed(self):
        """Mixed sources should be counted correctly."""
        msgs = [
            make_message("msg-1", "TIMEOUT", "queue-a", "timeout", is_kafka=False),
            make_message("msg-2", "TIMEOUT", "queue-b", "timeout", is_kafka=True),
        ]
        summary = aggregate(msgs)

        assert summary.by_source == {"rabbitmq": 1, "kafka": 1}

    def test_aggregate_severity_scores(self):
        """Severity scores should be calculated per queue."""
        msgs = [
            make_message("msg-1", "CONNECTION_REFUSED", "queue-a", "connection_refused"),
            make_message("msg-2", "CONNECTION_REFUSED", "queue-a", "connection_refused"),
            make_message("msg-3", "CONNECTION_REFUSED", "queue-a", "connection_refused"),
        ]
        summary = aggregate(msgs)

        # CONNECTION_REFUSED with 3 messages -> severity 4
        assert summary.severity_scores["queue-a"] == 4

    def test_aggregate_messages_by_pattern(self):
        """Messages should be clustered by pattern."""
        msgs = [
            make_message("msg-1", "TIMEOUT", "queue-a", "timeout"),
            make_message("msg-2", "TIMEOUT", "queue-a", "timeout"),
            make_message("msg-3", "CONNECTION_REFUSED", "queue-b", "connection_refused"),
        ]
        summary = aggregate(msgs)

        assert len(summary.messages_by_pattern["timeout"]) == 2
        assert len(summary.messages_by_pattern["connection_refused"]) == 1

    def test_aggregate_unknown_queue(self):
        """Messages with empty source_queue should be grouped as 'unknown'."""
        msg = DeadLetterMessage(
            message_id="msg-1",
            timestamp=datetime.now(),
            reason="TIMEOUT",
            error_text="error",
            headers={},
            source_queue="",
            extracted_details={"pattern": "timeout"},
        )
        summary = aggregate([msg])

        assert "" in summary.by_queue or "unknown" in summary.by_queue


class TestClusterByPattern:
    """Tests for cluster_by_pattern function."""

    def test_cluster_empty(self):
        """Empty message list should return empty dict."""
        result = cluster_by_pattern([])
        assert result == {}

    def test_cluster_single_message(self):
        """Single message should be in its own cluster."""
        msg = make_message("msg-1", "TIMEOUT", "queue-a", "timeout")
        result = cluster_by_pattern([msg])

        assert result["timeout"] == [msg]

    def test_cluster_multiple_patterns(self):
        """Messages with different patterns should be in separate clusters."""
        msgs = [
            make_message("msg-1", "TIMEOUT", "queue-a", "timeout"),
            make_message("msg-2", "CONNECTION_REFUSED", "queue-a", "connection_refused"),
            make_message("msg-3", "FORMAT_ERROR", "queue-b", "parse_error"),
        ]
        result = cluster_by_pattern(msgs)

        assert len(result) == 3
        assert len(result["timeout"]) == 1
        assert len(result["connection_refused"]) == 1
        assert len(result["parse_error"]) == 1

    def test_cluster_same_pattern(self):
        """Messages with same pattern should be grouped together."""
        msgs = [
            make_message("msg-1", "TIMEOUT", "queue-a", "timeout"),
            make_message("msg-2", "TIMEOUT", "queue-b", "timeout"),
            make_message("msg-3", "TIMEOUT", "queue-c", "timeout"),
        ]
        result = cluster_by_pattern(msgs)

        assert len(result["timeout"]) == 3

    def test_cluster_unknown_pattern(self):
        """Messages with unknown pattern should be clustered."""
        msg = make_message("msg-1", "UNKNOWN", "queue-a", "unknown")
        result = cluster_by_pattern([msg])

        assert "unknown" in result
        assert result["unknown"] == [msg]


class TestDiagnosisSummary:
    """Tests for DiagnosisSummary class methods."""

    def test_reason_distribution_sorted(self):
        """reason_distribution should return reasons sorted by count descending."""
        summary = DiagnosisSummary()
        summary.by_reason = {
            "TIMEOUT": 5,
            "CONNECTION_REFUSED": 10,
            "FORMAT_ERROR": 2,
        }

        dist = summary.reason_distribution()
        assert dist[0] == ("CONNECTION_REFUSED", 10)
        assert dist[1] == ("TIMEOUT", 5)
        assert dist[2] == ("FORMAT_ERROR", 2)

    def test_queue_distribution_sorted(self):
        """queue_distribution should return queues sorted by count descending."""
        summary = DiagnosisSummary()
        summary.by_queue = {
            "queue-a": 3,
            "queue-b": 7,
            "queue-c": 1,
        }

        dist = summary.queue_distribution()
        assert dist[0] == ("queue-b", 7)
        assert dist[1] == ("queue-a", 3)
        assert dist[2] == ("queue-c", 1)

    def test_top_severity_queues(self):
        """top_severity_queues should return highest severity queues."""
        summary = DiagnosisSummary()
        summary.severity_scores = {
            "queue-a": 2,
            "queue-b": 5,
            "queue-c": 3,
            "queue-d": 4,
        }

        top = summary.top_severity_queues(limit=2)
        assert top[0] == ("queue-b", 5)
        assert top[1] == ("queue-d", 4)


if __name__ == "__main__":
    pytest.main([__file__, "-v"])