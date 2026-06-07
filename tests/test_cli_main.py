"""Tests for CLI main module."""

import json
from datetime import datetime
from pathlib import Path
from unittest.mock import patch, MagicMock

import pytest
from click.testing import CliRunner

from src.cli.main import cli, show, stats, inspect, export, filter
from src.engine.models import DeadLetterMessage
from src.engine.reasons import ErrorReason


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


@pytest.fixture
def mock_demo_data(tmp_path, sample_messages):
    """Create mock demo data file."""
    data_dir = tmp_path / "data"
    data_dir.mkdir()

    mock_file = data_dir / "mock_dead_letters.json"
    mock_file.write_text(json.dumps({
        "messages": [
            {
                "message_id": msg.message_id,
                "timestamp": msg.timestamp.isoformat(),
                "reason": msg.reason,
                "error_text": msg.error_text,
                "headers": msg.headers,
                "body": msg.body.decode("utf-8") if msg.body else "",
                "source_queue": msg.source_queue,
                "partition": msg.partition,
                "offset": msg.offset,
                "extracted_details": msg.extracted_details,
            }
            for msg in sample_messages
        ]
    }, ensure_ascii=False), encoding="utf-8")

    return mock_file


class TestCliGroup:
    """Test CLI main group."""

    def test_cli_help(self):
        """Test CLI --help output."""
        runner = CliRunner()
        result = runner.invoke(cli, ["--help"])
        assert result.exit_code == 0
        assert "mq-dead-letter-diagnoser" in result.output
        assert "死信队列自动诊断工具" in result.output

    def test_cli_version(self):
        """Test CLI --version output."""
        runner = CliRunner()
        result = runner.invoke(cli, ["--version"])
        assert result.exit_code == 0
        assert "1.0.0" in result.output


class TestShowCommand:
    """Test show command."""

    @patch("src.cli.main.get_messages")
    def test_show_with_data(self, mock_get_messages, sample_messages):
        """Test show command with sample data."""
        mock_get_messages.return_value = sample_messages

        runner = CliRunner()
        result = runner.invoke(show, ["--demo"])
        assert result.exit_code == 0
        assert "队列概览" in result.output
        assert "orders.queue" in result.output
        assert "events.queue" in result.output

    @patch("src.cli.main.get_messages")
    def test_show_empty(self, mock_get_messages):
        """Test show command with no data."""
        mock_get_messages.return_value = []

        runner = CliRunner()
        result = runner.invoke(show, ["--demo"])
        assert result.exit_code == 0
        assert "未找到死信消息" in result.output


class TestStatsCommand:
    """Test stats command."""

    @patch("src.cli.main.get_messages")
    def test_stats_with_data(self, mock_get_messages, sample_messages):
        """Test stats command with sample data."""
        mock_get_messages.return_value = sample_messages

        runner = CliRunner()
        result = runner.invoke(stats, ["--demo"])
        assert result.exit_code == 0
        assert "统计摘要" in result.output
        assert "总消息数" in result.output

    @patch("src.cli.main.get_messages")
    def test_stats_empty(self, mock_get_messages):
        """Test stats command with no data."""
        mock_get_messages.return_value = []

        runner = CliRunner()
        result = runner.invoke(stats, ["--demo"])
        assert result.exit_code == 0
        assert "未找到死信消息" in result.output


class TestInspectCommand:
    """Test inspect command."""

    @patch("src.cli.main.get_messages")
    def test_inspect_found(self, mock_get_messages, sample_messages):
        """Test inspect with existing message."""
        mock_get_messages.return_value = sample_messages

        runner = CliRunner()
        result = runner.invoke(inspect, ["msg-001", "--demo"])
        assert result.exit_code == 0
        assert "msg-001" in result.output
        assert "TIMEOUT" in result.output

    @patch("src.cli.main.get_messages")
    def test_inspect_not_found(self, mock_get_messages, sample_messages):
        """Test inspect with non-existing message."""
        mock_get_messages.return_value = sample_messages

        runner = CliRunner()
        result = runner.invoke(inspect, ["nonexistent", "--demo"])
        assert result.exit_code == 0
        assert "未找到消息" in result.output


class TestExportCommand:
    """Test export command."""

    @patch("src.cli.main.get_messages")
    def test_export_json(self, mock_get_messages, sample_messages, tmp_path):
        """Test export to JSON format."""
        mock_get_messages.return_value = sample_messages

        output_file = tmp_path / "export.json"

        runner = CliRunner()
        result = runner.invoke(export, ["--format", "json", "--output", str(output_file), "--demo"])
        assert result.exit_code == 0
        assert output_file.exists()

        data = json.loads(output_file.read_text(encoding="utf-8"))
        assert data["total"] == 3
        assert len(data["messages"]) == 3

    @patch("src.cli.main.get_messages")
    def test_export_csv(self, mock_get_messages, sample_messages, tmp_path):
        """Test export to CSV format."""
        mock_get_messages.return_value = sample_messages

        output_file = tmp_path / "export.csv"

        runner = CliRunner()
        result = runner.invoke(export, ["--format", "csv", "--output", str(output_file), "--demo"])
        assert result.exit_code == 0
        assert output_file.exists()

        content = output_file.read_text(encoding="utf-8")
        assert "message_id" in content
        assert "msg-001" in content


class TestFilterCommand:
    """Test filter command."""

    @patch("src.cli.main.get_messages")
    def test_filter_by_reason(self, mock_get_messages, sample_messages):
        """Test filter by reason."""
        mock_get_messages.return_value = sample_messages

        runner = CliRunner()
        result = runner.invoke(filter, ["--reason", "TIMEOUT", "--demo"])
        assert result.exit_code == 0
        assert "找到" in result.output
        assert "msg-001" in result.output

    @patch("src.cli.main.get_messages")
    def test_filter_by_queue(self, mock_get_messages, sample_messages):
        """Test filter by queue."""
        mock_get_messages.return_value = sample_messages

        runner = CliRunner()
        result = runner.invoke(filter, ["--queue", "orders", "--demo"])
        assert result.exit_code == 0
        assert "orders.queue" in result.output

    @patch("src.cli.main.get_messages")
    def test_filter_no_match(self, mock_get_messages, sample_messages):
        """Test filter with no matches."""
        mock_get_messages.return_value = sample_messages

        runner = CliRunner()
        result = runner.invoke(filter, ["--reason", "NONEXISTENT", "--demo"])
        assert result.exit_code == 0
        assert "没有匹配的消息" in result.output


if __name__ == "__main__":
    pytest.main([__file__, "-v"])