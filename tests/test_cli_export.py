"""Tests for CLI export command (mq-dlq export)."""

import json
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

import pytest
from click.testing import CliRunner

from src.cli.main import cli, export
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


class TestExportCommand:
    """Test export command - exports diagnostic results to JSON or CSV."""

    @patch("src.cli.main.get_messages")
    def test_export_json(self, mock_get_messages, sample_messages, tmp_path):
        """Test export to JSON format creates valid JSON file."""
        mock_get_messages.return_value = sample_messages

        output_file = tmp_path / "export.json"

        runner = CliRunner()
        result = runner.invoke(export, [
            "--format", "json",
            "--output", str(output_file),
            "--demo"
        ])

        assert result.exit_code == 0
        assert output_file.exists()

        data = json.loads(output_file.read_text(encoding="utf-8"))
        assert data["total"] == 3
        assert len(data["messages"]) == 3
        assert "timestamp" in data
        assert "by_reason" in data
        assert "by_queue" in data

    @patch("src.cli.main.get_messages")
    def test_export_csv(self, mock_get_messages, sample_messages, tmp_path):
        """Test export to CSV format creates valid CSV file."""
        mock_get_messages.return_value = sample_messages

        output_file = tmp_path / "export.csv"

        runner = CliRunner()
        result = runner.invoke(export, [
            "--format", "csv",
            "--output", str(output_file),
            "--demo"
        ])

        assert result.exit_code == 0
        assert output_file.exists()

        content = output_file.read_text(encoding="utf-8")
        assert "message_id" in content
        assert "msg-001" in content
        assert "msg-002" in content
        assert "msg-003" in content

    @patch("src.cli.main.get_messages")
    def test_export_csv_has_all_columns(self, mock_get_messages, sample_messages, tmp_path):
        """Test CSV export contains all required columns."""
        mock_get_messages.return_value = sample_messages

        output_file = tmp_path / "export.csv"

        runner = CliRunner()
        result = runner.invoke(export, [
            "--format", "csv",
            "--output", str(output_file),
            "--demo"
        ])

        content = output_file.read_text(encoding="utf-8")
        # Check required columns
        assert "message_id" in content
        assert "timestamp" in content
        assert "reason" in content
        assert "error_text" in content
        assert "source_queue" in content

    @patch("src.cli.main.get_messages")
    def test_export_with_reason_filter(self, mock_get_messages, sample_messages, tmp_path):
        """Test export with --reason filter only exports matching messages."""
        mock_get_messages.return_value = sample_messages

        output_file = tmp_path / "export.json"

        runner = CliRunner()
        result = runner.invoke(export, [
            "--format", "json",
            "--output", str(output_file),
            "--reason", "TIMEOUT",
            "--demo"
        ])

        assert result.exit_code == 0
        data = json.loads(output_file.read_text(encoding="utf-8"))
        # Should only have msg-001 (TIMEOUT)
        assert data["total"] == 1
        assert data["messages"][0]["message_id"] == "msg-001"

    @patch("src.cli.main.get_messages")
    def test_export_with_queue_filter(self, mock_get_messages, sample_messages, tmp_path):
        """Test export with --queue filter only exports matching messages."""
        mock_get_messages.return_value = sample_messages

        output_file = tmp_path / "export.json"

        runner = CliRunner()
        result = runner.invoke(export, [
            "--format", "json",
            "--output", str(output_file),
            "--queue", "orders",
            "--demo"
        ])

        assert result.exit_code == 0
        data = json.loads(output_file.read_text(encoding="utf-8"))
        # Should have msg-001 and msg-002 (both from orders.queue)
        assert data["total"] == 2

    @patch("src.cli.main.get_messages")
    def test_export_no_matches(self, mock_get_messages, sample_messages, tmp_path):
        """Test export with filter that matches nothing."""
        mock_get_messages.return_value = sample_messages

        output_file = tmp_path / "export.json"

        runner = CliRunner()
        result = runner.invoke(export, [
            "--format", "json",
            "--output", str(output_file),
            "--reason", "NONEXISTENT_REASON",
            "--demo"
        ])

        assert result.exit_code == 0
        assert "过滤后没有匹配的消息" in result.output

    @patch("src.cli.main.get_messages")
    def test_export_empty_data(self, mock_get_messages, tmp_path):
        """Test export with no messages shows warning."""
        mock_get_messages.return_value = []

        output_file = tmp_path / "export.json"

        runner = CliRunner()
        result = runner.invoke(export, [
            "--format", "json",
            "--output", str(output_file),
            "--demo"
        ])

        assert result.exit_code == 0
        assert "未找到死信消息" in result.output

    @patch("src.cli.main.get_messages")
    def test_export_json_includes_aggregations(self, mock_get_messages, sample_messages, tmp_path):
        """Test JSON export includes aggregated statistics."""
        mock_get_messages.return_value = sample_messages

        output_file = tmp_path / "export.json"

        runner = CliRunner()
        result = runner.invoke(export, [
            "--format", "json",
            "--output", str(output_file),
            "--demo"
        ])

        data = json.loads(output_file.read_text(encoding="utf-8"))
        assert "by_reason" in data
        assert "by_queue" in data
        assert "severity_scores" in data

    def test_export_requires_output_path(self):
        """Test export fails without --output parameter."""
        runner = CliRunner()
        result = runner.invoke(export, ["--format", "json"])

        assert result.exit_code != 0


if __name__ == "__main__":
    pytest.main([__file__, "-v"])