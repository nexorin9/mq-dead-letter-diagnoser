"""pytest configuration and shared fixtures."""

import os
import sys
import pytest
from datetime import datetime, timezone
from pathlib import Path

# Add src to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from src.engine.models import DeadLetterMessage
from src.engine.classifier import ReasonClassifier
from src.engine.aggregator import DiagnosisSummary, aggregate


@pytest.fixture
def sample_dead_letter_message():
    """Create a sample DeadLetterMessage for testing."""
    return DeadLetterMessage(
        message_id="test-msg-001",
        timestamp=datetime(2024, 1, 15, 10, 30, 0, tzinfo=timezone.utc),
        reason="TIMEOUT",
        error_text="connection timeout after 30000ms",
        headers={"x-death": [], "x-first-death-reason": "expired"},
        body=b'{"data": "test"}',
        source_queue="orders-queue",
        extracted_details={"pattern": "timeout", "timeout_duration": "30000"},
    )


@pytest.fixture
def sample_rabbitmq_message():
    """Create a sample RabbitMQ DeadLetterMessage."""
    return DeadLetterMessage(
        message_id="rmq-msg-001",
        timestamp=datetime(2024, 1, 15, 11, 0, 0, tzinfo=timezone.utc),
        reason="MESSAGE_REJECTED",
        error_text="message rejected by consumer",
        headers={
            "x-death": [
                {
                    "reason": "rejected",
                    "time": "2024-01-15T11:00:00+08:00",
                    "queue": "orders-queue",
                    "exchange": "orders.exchange",
                    "routing-key": "orders.new",
                }
            ],
            "x-first-death-reason": "rejected",
            "x-first-death-queue": "orders-queue",
        },
        body=b'{"order_id": 12345}',
        source_queue="orders-queue",
    )


@pytest.fixture
def sample_kafka_message():
    """Create a sample Kafka DeadLetterMessage."""
    return DeadLetterMessage(
        message_id="kafka-msg-001",
        timestamp=datetime(2024, 1, 15, 12, 0, 0, tzinfo=timezone.utc),
        reason="CONNECTION_REFUSED",
        error_text="connection refused: target machine actively refused",
        headers={},
        body=b'{"event": "order_created"}',
        source_queue="events-topic",
        partition=3,
        offset=100500,
        extracted_details={"pattern": "connection_refused"},
    )


@pytest.fixture
def reason_classifier():
    """Create a ReasonClassifier instance for testing."""
    return ReasonClassifier()


@pytest.fixture
def sample_message_list():
    """Create a list of sample DeadLetterMessage objects for aggregation testing."""
    messages = [
        DeadLetterMessage(
            message_id="msg-1",
            timestamp=datetime(2024, 1, 15, 10, 0, 0, tzinfo=timezone.utc),
            reason="TIMEOUT",
            error_text="timeout after 30s",
            headers={},
            body=None,
            source_queue="queue-a",
            extracted_details={"pattern": "timeout"},
        ),
        DeadLetterMessage(
            message_id="msg-2",
            timestamp=datetime(2024, 1, 15, 10, 5, 0, tzinfo=timezone.utc),
            reason="TIMEOUT",
            error_text="connection timed out",
            headers={},
            body=None,
            source_queue="queue-a",
            extracted_details={"pattern": "timeout"},
        ),
        DeadLetterMessage(
            message_id="msg-3",
            timestamp=datetime(2024, 1, 15, 10, 10, 0, tzinfo=timezone.utc),
            reason="CONNECTION_REFUSED",
            error_text="connection refused",
            headers={},
            body=None,
            source_queue="queue-b",
            extracted_details={"pattern": "connection_refused"},
        ),
    ]
    return messages


@pytest.fixture
def clean_env(monkeypatch):
    """Clear all DLQ-related environment variables before test."""
    env_vars = [
        "RABBITMQ_URL",
        "RABBITMQ_DLQ_NAME",
        "KAFKA_BOOTSTRAP_SERVERS",
        "KAFKA_DLQ_TOPIC",
        "KAFKA_CONSUMER_GROUP",
        "DLQ_BATCH_SIZE",
        "DLQ_SEVERITY_THRESHOLD",
        "DLQ_ADAPTER_TYPE",
        "DLQ_DEMO",
        "DLQ_LOG_LEVEL",
    ]
    for var in env_vars:
        monkeypatch.delenv(var, raising=False)
    return monkeypatch