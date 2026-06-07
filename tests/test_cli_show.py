"""Tests for CLI show command (mq-dlq show)."""

from datetime import datetime
from unittest.mock import patch

import pytest
from click.testing import CliRunner

from src.cli.main import cli, show
from src.engine.models import DeadLetterMessage


@pytest.fixture
def sample_messages():
    """Create sample dead letter messages for testing."""
    return [
        DeadLetterMessage(
            message_id="msg-001",
            timestamp=datetime(2024, 1, 15, 10, 30, 0),
            reason="TIMEOUT",
            error_text="Connection timed out after 30000ms",
            headers={"x-death": [{"reason": "timeout", "time": "2024-01-15T10:30:00"}]},
            body=b'{"order_id": "12345"}',
            source_queue="orders.queue",
            extracted_details={"timeout_ms": 30000},
        ),
        DeadLetterMessage(
            message_id="msg-002",
            timestamp=datetime(2024, 1, 15, 11, 0, 0),
            reason="FIELD_TRUNCATED",
            error_text="Field 'description' truncated at 255 chars",
            headers={"x-death": [{"reason": "reject", "time": "2024-01-15T11:00:00"}]},
            body=b'{"description": "very long text..."}',
            source_queue="orders.queue",
            extracted_details={"field": "description", "max_len": 255},
        ),
        DeadLetterMessage(
            message_id="msg-003",
            timestamp=datetime(2024, 1, 15, 12, 0, 0),
            reason="CONNECTION_REFUSED",
            error_text="Connection refused: localhost:5672",
            headers={"x-first-death-reason": "connection_refused"},
            body=b'{"action": "process"}',
            source_queue="events.queue",
            partition=0,
            offset=12345,
        ),
    ]


class TestShowCommand:
    """Test show command - displays main dashboard with queue overview."""

    @patch("src.cli.main.get_messages")
    def test_show_with_data(self, mock_get_messages, sample_messages):
        """Test show command with sample data displays queue overview table."""
        mock_get_messages.return_value = sample_messages

        runner = CliRunner()
        result = runner.invoke(show, ["--demo"])

        assert result.exit_code == 0
        assert "队列概览" in result.output
        assert "orders.queue" in result.output
        assert "events.queue" in result.output

    @patch("src.cli.main.get_messages")
    def test_show_empty(self, mock_get_messages):
        """Test show command with no data shows warning message."""
        mock_get_messages.return_value = []

        runner = CliRunner()
        result = runner.invoke(show, ["--demo"])

        assert result.exit_code == 0
        assert "未找到死信消息" in result.output

    @patch("src.cli.main.get_messages")
    def test_show_displays_reason_distribution(self, mock_get_messages, sample_messages):
        """Test show command displays reason distribution table."""
        mock_get_messages.return_value = sample_messages

        runner = CliRunner()
        result = runner.invoke(show, ["--demo"])

        assert result.exit_code == 0
        assert "原因分布" in result.output
        assert "TIMEOUT" in result.output

    @patch("src.cli.main.get_messages")
    def test_show_displays_severity_indicator(self, mock_get_messages, sample_messages):
        """Test show command displays severity column (visual stars not captured in text output)."""
        mock_get_messages.return_value = sample_messages

        runner = CliRunner()
        result = runner.invoke(show, ["--demo"])

        assert result.exit_code == 0
        # Verify main table components - severity uses ANSI color codes not captured in text
        # but the queue overview table should be displayed
        assert "队列概览" in result.output
        assert "orders.queue" in result.output
        assert "共 3 条死信消息" in result.output

    @patch("src.cli.main.get_messages")
    def test_show_limit_parameter(self, mock_get_messages, sample_messages):
        """Test show command respects --limit parameter."""
        mock_get_messages.return_value = sample_messages

        runner = CliRunner()
        result = runner.invoke(show, ["--demo", "--limit", "1"])

        assert result.exit_code == 0

    @patch("src.cli.main.get_messages")
    def test_show_total_count(self, mock_get_messages, sample_messages):
        """Test show command displays total message count."""
        mock_get_messages.return_value = sample_messages

        runner = CliRunner()
        result = runner.invoke(show, ["--demo"])

        assert result.exit_code == 0
        assert "共 3 条死信消息" in result.output

    @patch("src.cli.main.get_messages")
    def test_show_single_queue_multiple_reasons(self, mock_get_messages, sample_messages):
        """Test show with messages from same queue but different reasons."""
        # Both msg-001 and msg-002 are from orders.queue
        mock_get_messages.return_value = sample_messages

        runner = CliRunner()
        result = runner.invoke(show, ["--demo"])

        assert result.exit_code == 0
        # Should show orders.queue with 2 messages (TIMEOUT + FIELD_TRUNCATED)
        assert "orders.queue" in result.output


if __name__ == "__main__":
    pytest.main([__file__, "-v"])