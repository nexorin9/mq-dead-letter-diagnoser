"""Tests for CLI filter command (mq-dlq filter)."""

from datetime import datetime, timezone
from unittest.mock import patch

import pytest
from click.testing import CliRunner

from src.cli.main import cli, filter
from src.engine.models import DeadLetterMessage


@pytest.fixture
def sample_messages():
    """Create sample dead letter messages for testing."""
    return [
        DeadLetterMessage(
            message_id="msg-001",
            timestamp=datetime(2024, 1, 15, 10, 30, 0, tzinfo=timezone.utc),
            reason="TIMEOUT",
            error_text="Connection timed out after 30000ms",
            headers={"x-death": [{"reason": "timeout", "time": "2024-01-15T10:30:00"}]},
            body=b'{"order_id": "12345"}',
            source_queue="orders.queue",
            extracted_details={"timeout_ms": 30000},
        ),
        DeadLetterMessage(
            message_id="msg-002",
            timestamp=datetime(2024, 1, 15, 11, 0, 0, tzinfo=timezone.utc),
            reason="FIELD_TRUNCATED",
            error_text="Field 'description' truncated at 255 chars",
            headers={"x-death": [{"reason": "reject", "time": "2024-01-15T11:00:00"}]},
            body=b'{"description": "very long text..."}',
            source_queue="orders.queue",
            extracted_details={"field": "description", "max_len": 255},
        ),
        DeadLetterMessage(
            message_id="msg-003",
            timestamp=datetime(2024, 1, 15, 12, 0, 0, tzinfo=timezone.utc),
            reason="CONNECTION_REFUSED",
            error_text="Connection refused: localhost:5672",
            headers={"x-first-death-reason": "connection_refused"},
            body=b'{"action": "process"}',
            source_queue="events.queue",
            partition=0,
            offset=12345,
        ),
    ]


class TestFilterCommand:
    """Test filter command - filters messages by reason/queue/severity/keyword."""

    @patch("src.cli.main.get_messages")
    def test_filter_by_reason(self, mock_get_messages, sample_messages):
        """Test filter by reason keyword."""
        mock_get_messages.return_value = sample_messages

        runner = CliRunner()
        result = runner.invoke(filter, ["--reason", "TIMEOUT", "--demo"])

        assert result.exit_code == 0
        assert "找到" in result.output
        assert "msg-001" in result.output

    @patch("src.cli.main.get_messages")
    def test_filter_by_queue(self, mock_get_messages, sample_messages):
        """Test filter by queue name."""
        mock_get_messages.return_value = sample_messages

        runner = CliRunner()
        result = runner.invoke(filter, ["--queue", "orders", "--demo"])

        assert result.exit_code == 0
        assert "orders.queue" in result.output

    @patch("src.cli.main.get_messages")
    def test_filter_by_keyword(self, mock_get_messages, sample_messages):
        """Test filter by keyword in error_text."""
        mock_get_messages.return_value = sample_messages

        runner = CliRunner()
        result = runner.invoke(filter, ["--keyword", "truncated", "--demo"])

        assert result.exit_code == 0
        assert "msg-002" in result.output

    @patch("src.cli.main.get_messages")
    def test_filter_no_match(self, mock_get_messages, sample_messages):
        """Test filter with no matches shows appropriate message."""
        mock_get_messages.return_value = sample_messages

        runner = CliRunner()
        result = runner.invoke(filter, ["--reason", "NONEXISTENT", "--demo"])

        assert result.exit_code == 0
        assert "没有匹配的消息" in result.output

    @patch("src.cli.main.get_messages")
    def test_filter_case_insensitive(self, mock_get_messages, sample_messages):
        """Test filter is case-insensitive."""
        mock_get_messages.return_value = sample_messages

        runner = CliRunner()
        result = runner.invoke(filter, ["--reason", "timeout", "--demo"])

        assert result.exit_code == 0
        assert "msg-001" in result.output

    @patch("src.cli.main.get_messages")
    def test_filter_multiple_conditions_and(self, mock_get_messages, sample_messages):
        """Test filter with multiple conditions using AND mode."""
        mock_get_messages.return_value = sample_messages

        runner = CliRunner()
        result = runner.invoke(filter, [
            "--queue", "orders",
            "--reason", "TIMEOUT",
            "--mode", "AND",
            "--demo"
        ])

        assert result.exit_code == 0
        # Should find msg-001 which is both from orders.queue and TIMEOUT

    @patch("src.cli.main.get_messages")
    def test_filter_multiple_conditions_or(self, mock_get_messages, sample_messages):
        """Test filter with multiple conditions using OR mode."""
        mock_get_messages.return_value = sample_messages

        runner = CliRunner()
        result = runner.invoke(filter, [
            "--reason", "TIMEOUT",
            "--reason", "CONNECTION_REFUSED",
            "--mode", "OR",
            "--demo"
        ])

        assert result.exit_code == 0
        # Should find both msg-001 (TIMEOUT) and msg-003 (CONNECTION_REFUSED)

    @patch("src.cli.main.get_messages")
    def test_filter_time_range_since(self, mock_get_messages, sample_messages):
        """Test filter by time range with --since."""
        mock_get_messages.return_value = sample_messages

        runner = CliRunner()
        result = runner.invoke(filter, [
            "--since", "2024-01-15",
            "--demo"
        ])

        assert result.exit_code == 0

    @patch("src.cli.main.get_messages")
    def test_filter_time_range_until(self, mock_get_messages, sample_messages):
        """Test filter by time range with --until."""
        mock_get_messages.return_value = sample_messages

        runner = CliRunner()
        result = runner.invoke(filter, [
            "--until", "2024-01-15T13:00:00",
            "--demo"
        ])

        assert result.exit_code == 0

    @patch("src.cli.main.get_messages")
    def test_filter_time_range_both(self, mock_get_messages, sample_messages):
        """Test filter by time range with both --since and --until."""
        mock_get_messages.return_value = sample_messages

        runner = CliRunner()
        result = runner.invoke(filter, [
            "--since", "2024-01-15T10:00:00",
            "--until", "2024-01-15T12:00:00",
            "--demo"
        ])

        assert result.exit_code == 0

    @patch("src.cli.main.get_messages")
    def test_filter_invalid_since_format(self, mock_get_messages, sample_messages):
        """Test filter with invalid --since format shows error."""
        mock_get_messages.return_value = sample_messages

        runner = CliRunner()
        result = runner.invoke(filter, [
            "--since", "invalid-date",
            "--demo"
        ])

        assert result.exit_code != 0
        assert "无效的 since 时间格式" in result.output

    @patch("src.cli.main.get_messages")
    def test_filter_invalid_until_format(self, mock_get_messages, sample_messages):
        """Test filter with invalid --until format shows error."""
        mock_get_messages.return_value = sample_messages

        runner = CliRunner()
        result = runner.invoke(filter, [
            "--until", "bad-format",
            "--demo"
        ])

        assert result.exit_code != 0
        assert "无效的 until 时间格式" in result.output

    @patch("src.cli.main.get_messages")
    def test_filter_empty_data(self, mock_get_messages):
        """Test filter with no messages shows warning."""
        mock_get_messages.return_value = []

        runner = CliRunner()
        result = runner.invoke(filter, ["--demo"])

        assert result.exit_code == 0
        assert "未找到死信消息" in result.output

    @patch("src.cli.main.get_messages")
    def test_filter_displays_results_table(self, mock_get_messages, sample_messages):
        """Test filter displays results in a table format."""
        mock_get_messages.return_value = sample_messages

        runner = CliRunner()
        result = runner.invoke(filter, ["--reason", "TIMEOUT", "--demo"])

        assert result.exit_code == 0
        # Should display table with columns: ID, 队列, 原因, 时间, 错误摘要
        assert "ID" in result.output
        assert "队列" in result.output
        assert "原因" in result.output

    @patch("src.cli.main.get_messages")
    def test_filter_shows_match_count(self, mock_get_messages, sample_messages):
        """Test filter shows number of matching messages."""
        mock_get_messages.return_value = sample_messages

        runner = CliRunner()
        result = runner.invoke(filter, ["--reason", "TIMEOUT", "--demo"])

        assert result.exit_code == 0
        assert "找到 1 条匹配消息" in result.output


if __name__ == "__main__":
    pytest.main([__file__, "-v"])