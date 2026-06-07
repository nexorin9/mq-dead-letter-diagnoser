"""Tests for CLI inspect command and render_message_detail function."""

from datetime import datetime
from unittest.mock import patch

import pytest
from click.testing import CliRunner

from src.cli.main import cli, inspect, render_message_detail
from src.engine.models import DeadLetterMessage
from src.engine.advisor import get_advice
from src.engine.reasons import ErrorReason


@pytest.fixture
def rabbitmq_message():
    """RabbitMQ message with x-death headers."""
    return DeadLetterMessage(
        message_id="rmq-msg-001",
        timestamp=datetime(2024, 3, 10, 14, 25, 0),
        reason="TIMEOUT",
        error_text="Connection timed out after 5000ms while waiting for response",
        headers={
            "x-death": {
                "reason": "expired",
                "time": "2024-03-10T14:25:00",
                "queue": "orders.queue",
                "exchange": "orders.exchange",
            },
            "x-first-death-reason": "expired",
            "x-first-death-queue": "orders.queue",
        },
        body=b'{"order_id": "ORD-9876", "amount": 199.99}',
        source_queue="orders.queue",
        extracted_details={"timeout_duration": "5000"},
    )


@pytest.fixture
def kafka_message():
    """Kafka message without RabbitMQ headers."""
    return DeadLetterMessage(
        message_id="kafka-msg-001",
        timestamp=datetime(2024, 3, 10, 15, 0, 0),
        reason="CONNECTION_REFUSED",
        error_text="Connection refused: downstream-service:5672",
        headers={},
        body=b'{"event": "order_placed", "data": "..."}',
        source_queue="events.topic",
        partition=3,
        offset=987654,
        extracted_details={},
    )


@pytest.fixture
def truncated_message():
    """Message with field truncation details."""
    return DeadLetterMessage(
        message_id="truncated-msg-001",
        timestamp=datetime(2024, 3, 10, 16, 30, 0),
        reason="FIELD_TRUNCATED",
        error_text="Field 'description' truncated at 255 chars - max length exceeded",
        headers={
            "x-death": {
                "reason": "maxlen",
                "time": "2024-03-10T16:30:00",
                "queue": "products.queue",
            }
        },
        body=b'{"description": "A very long product description..."}',
        source_queue="products.queue",
        extracted_details={"truncated_field": "description", "max_len": "255"},
    )


class TestRenderMessageDetail:
    """Tests for render_message_detail function."""

    def test_render_rabbitmq_message(self, rabbitmq_message):
        """Test rendering RabbitMQ message with x-death headers."""
        panel = render_message_detail(rabbitmq_message)

        assert "rmq-msg-001" in panel.title
        assert rabbitmq_message.message_id in str(panel.title)
        # Check x-death content
        content_str = str(panel.renderable)
        assert "x-death" in content_str.lower() or "x-death 信息" in content_str
        assert "expired" in content_str

    def test_render_kafka_message(self, kafka_message):
        """Test rendering Kafka message shows partition/offset."""
        panel = render_message_detail(kafka_message)
        content_str = str(panel.renderable)

        assert "kafka-msg-001" in panel.title
        assert "Kafka 分区" in content_str
        assert "3" in content_str
        assert "987654" in content_str
        # Kafka messages should NOT have x-death info
        assert "x-death" not in content_str

    def test_render_truncated_message_includes_field_name(self, truncated_message):
        """Test truncated message includes extracted field name."""
        panel = render_message_detail(truncated_message)
        content_str = str(panel.renderable)

        assert "truncated-msg-001" in panel.title
        assert "description" in content_str
        assert "FIELD_TRUNCATED" in content_str

    def test_render_includes_advice(self, rabbitmq_message):
        """Test rendered panel includes advice section."""
        panel = render_message_detail(rabbitmq_message)
        content_str = str(panel.renderable)

        assert "处置建议" in content_str
        # Advice should mention TTL/consumer checks for timeout
        assert "TTL" in content_str or "消费者" in content_str or "下游服务" in content_str

    def test_render_error_text_truncation(self):
        """Test that long error text is truncated to 300 chars."""
        long_error = "x" * 500
        msg = DeadLetterMessage(
            message_id="long-error-001",
            timestamp=datetime.now(),
            reason="UNKNOWN",
            error_text=long_error,
            headers={},
            body=None,
            source_queue="test.queue",
            extracted_details={},
        )
        panel = render_message_detail(msg)
        content_str = str(panel.renderable)

        # Should show first 300 chars, not full500
        assert "xxx" in content_str # partial content
        assert ("x" * 500) not in content_str  # not full content

    def test_render_body_preview_200_chars(self):
        """Test that body preview shows first 200 characters."""
        long_body = "b" * 300
        msg = DeadLetterMessage(
            message_id="long-body-001",
            timestamp=datetime.now(),
            reason="UNKNOWN",
            error_text="test error",
            headers={},
            body=long_body.encode("utf-8"),
            source_queue="test.queue",
            extracted_details={},
        )
        panel = render_message_detail(msg)
        content_str = str(panel.renderable)

        # Should show first 200 chars of body
        assert "bbbbb" in content_str  # partial body
        assert ("b" * 300) not in content_str  # not full body

    def test_render_no_body(self):
        """Test rendering message with no body."""
        msg = DeadLetterMessage(
            message_id="no-body-001",
            timestamp=datetime.now(),
            reason="UNKNOWN",
            error_text="no body error",
            headers={},
            body=None,
            source_queue="test.queue",
            extracted_details={},
        )
        panel = render_message_detail(msg)
        content_str = str(panel.renderable)

        assert "no-body-001" in panel.title
        # Should not crash or show body section
        assert "消息体预览" not in content_str

    def test_render_extracted_details(self, rabbitmq_message):
        """Test that extracted details are shown."""
        panel = render_message_detail(rabbitmq_message)
        content_str = str(panel.renderable)

        assert "timeout_duration" in content_str
        assert "5000" in content_str


class TestGetAdviceForReason:
    """Tests for get_advice function from advisor module."""

    def test_timeout_advice(self):
        """Test advice for TIMEOUT reason."""
        advice = get_advice(ErrorReason.TIMEOUT, {"timeout_duration": "5000"})
        assert "下游服务" in advice or "TTL" in advice or "消费者" in advice
        assert "5000" in advice  # duration included

    def test_truncated_field_advice(self):
        """Test advice includes truncated field name."""
        advice = get_advice(ErrorReason.FIELD_TRUNCATED, {"truncated_field": "description"})
        assert "description" in advice

    def test_connection_refused_advice(self):
        """Test advice for CONNECTION_REFUSED."""
        advice = get_advice(ErrorReason.CONNECTION_REFUSED, {})
        assert "地址" in advice or "端口" in advice or "防火墙" in advice

    def test_version_incompatible_advice(self):
        """Test advice includes version info."""
        advice = get_advice(ErrorReason.VERSION_INCOMPATIBLE, {"version": "2.0"})
        assert "2.0" in advice

    def test_unknown_reason_advice(self):
        """Test fallback advice for unknown reason."""
        advice = get_advice(ErrorReason.UNKNOWN, {})
        assert len(advice) > 0


class TestInspectCommand:
    """Tests for the inspect CLI command."""

    @patch("src.cli.main.get_messages")
    def test_inspect_rabbitmq_message(self, mock_get_messages, rabbitmq_message):
        """Test inspect command with RabbitMQ message."""
        mock_get_messages.return_value = [rabbitmq_message]

        runner = CliRunner()
        result = runner.invoke(inspect, ["rmq-msg-001", "--demo"])

        assert result.exit_code == 0
        assert "rmq-msg-001" in result.output
        assert "TIMEOUT" in result.output
        assert "orders.queue" in result.output

    @patch("src.cli.main.get_messages")
    def test_inspect_kafka_message(self, mock_get_messages, kafka_message):
        """Test inspect command with Kafka message."""
        mock_get_messages.return_value = [kafka_message]

        runner = CliRunner()
        result = runner.invoke(inspect, ["kafka-msg-001", "--demo"])

        assert result.exit_code == 0
        assert "kafka-msg-001" in result.output
        assert "Kafka 分区" in result.output
        assert "3" in result.output

    @patch("src.cli.main.get_messages")
    def test_inspect_partial_id_match(self, mock_get_messages, rabbitmq_message):
        """Test inspect matches message by partial ID."""
        mock_get_messages.return_value = [rabbitmq_message]

        runner = CliRunner()
        result = runner.invoke(inspect, ["rmq-msg"], "--demo")

        assert result.exit_code == 0
        assert "rmq-msg-001" in result.output

    @patch("src.cli.main.get_messages")
    def test_inspect_not_found(self, mock_get_messages, rabbitmq_message):
        """Test inspect with non-existent message."""
        mock_get_messages.return_value = [rabbitmq_message]

        runner = CliRunner()
        result = runner.invoke(inspect, ["nonexistent-id", "--demo"])

        assert result.exit_code == 0
        assert "未找到消息" in result.output

    @patch("src.cli.main.get_messages")
    def test_inspect_includes_advice(self, mock_get_messages, rabbitmq_message):
        """Test inspect output includes advice section."""
        mock_get_messages.return_value = [rabbitmq_message]

        runner = CliRunner()
        result = runner.invoke(inspect, ["rmq-msg-001", "--demo"])

        assert result.exit_code == 0
        assert "处置建议" in result.output


if __name__ == "__main__":
    pytest.main([__file__, "-v"])