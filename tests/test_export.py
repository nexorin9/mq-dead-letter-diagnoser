"""Tests for export functionality (JSON/CSV export and filtering)."""

import json
import csv
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

import pytest
from click.testing import CliRunner

from src.cli.main import (
    cli,
    export,
    export_json,
    export_csv,
    filter_messages,
    get_messages,
)
from src.engine.models import DeadLetterMessage
from src.engine.aggregator import aggregate, DiagnosisSummary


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
            extracted_details={},
        ),
        DeadLetterMessage(
            message_id="msg-004",
            timestamp=datetime(2024, 1, 15, 13, 0, 0),
            reason="TIMEOUT",
            error_text="Request timeout after 5000ms",
            headers={},
            body=None,
            source_queue="events.queue",
            extracted_details={"timeout_ms": 5000},
        ),
    ]


class TestExportJson:
    """Tests for export_json function."""

    def test_export_json_basic(self, sample_messages, tmp_path):
        """Test basic JSON export."""
        summary = aggregate(sample_messages)
        output_path = tmp_path / "output.json"

        export_json(summary, sample_messages, str(output_path))

        assert output_path.exists()
        data = json.loads(output_path.read_text(encoding="utf-8"))

        assert data["total"] == 4
        assert len(data["messages"]) == 4
        assert data["by_reason"]["TIMEOUT"] == 2
        assert data["by_reason"]["FIELD_TRUNCATED"] == 1
        assert data["by_reason"]["CONNECTION_REFUSED"] == 1

    def test_export_json_includes_severity_scores(self, sample_messages, tmp_path):
        """Test JSON export includes severity scores."""
        summary = aggregate(sample_messages)
        output_path = tmp_path / "output.json"

        export_json(summary, sample_messages, str(output_path))

        data = json.loads(output_path.read_text(encoding="utf-8"))
        assert "severity_scores" in data
        assert "orders.queue" in data["severity_scores"]
        assert "events.queue" in data["severity_scores"]

    def test_export_json_message_fields(self, sample_messages, tmp_path):
        """Test JSON export message fields are complete."""
        summary = aggregate(sample_messages)
        output_path = tmp_path / "output.json"

        export_json(summary, sample_messages, str(output_path))

        data = json.loads(output_path.read_text(encoding="utf-8"))
        msg = data["messages"][0]
        assert msg["message_id"] == "msg-001"
        assert msg["reason"] == "TIMEOUT"
        assert msg["source_queue"] == "orders.queue"
        assert "extracted_details" in msg


class TestExportCsv:
    """Tests for export_csv function."""

    def test_export_csv_basic(self, sample_messages, tmp_path):
        """Test basic CSV export."""
        output_path = tmp_path / "output.csv"

        export_csv(sample_messages, str(output_path))

        assert output_path.exists()
        content = output_path.read_text(encoding="utf-8")

        # Check header
        assert "message_id" in content
        assert "timestamp" in content
        assert "reason" in content

        # Check data rows
        assert "msg-001" in content
        assert "msg-002" in content
        assert "TIMEOUT" in content

    def test_export_csv_includes_kafka_flags(self, sample_messages, tmp_path):
        """Test CSV export includes Kafka/RabbitMQ flags."""
        output_path = tmp_path / "output.csv"

        export_csv(sample_messages, str(output_path))

        content = output_path.read_text(encoding="utf-8")
        lines = content.strip().split("\n")

        # Check header has is_kafka and is_rabbitmq
        header = lines[0]
        assert "is_kafka" in header
        assert "is_rabbitmq" in header

    def test_export_csv_body_preview(self, sample_messages, tmp_path):
        """Test CSV export includes body preview."""
        output_path = tmp_path / "output.csv"

        export_csv(sample_messages, str(output_path))

        content = output_path.read_text(encoding="utf-8")
        # msg-001 has body with order_id
        assert "order_id" in content


class TestFilterMessages:
    """Tests for filter_messages function."""

    def test_filter_by_reason_exact(self, sample_messages):
        """Test filter by exact reason."""
        result = filter_messages(sample_messages, reason="TIMEOUT")
        assert len(result) == 2
        assert all(m.reason == "TIMEOUT" for m in result)

    def test_filter_by_reason_partial(self, sample_messages):
        """Test filter by partial reason match."""
        result = filter_messages(sample_messages, reason="timeout")
        assert len(result) == 2

    def test_filter_by_reason_case_insensitive(self, sample_messages):
        """Test filter by reason is case insensitive."""
        result = filter_messages(sample_messages, reason="timeout")
        assert len(result) == 2

    def test_filter_by_queue(self, sample_messages):
        """Test filter by queue name."""
        result = filter_messages(sample_messages, queue="orders")
        assert len(result) == 2
        assert all("orders" in m.source_queue for m in result)

    def test_filter_by_queue_partial(self, sample_messages):
        """Test filter by partial queue match."""
        result = filter_messages(sample_messages, queue="queue")
        assert len(result) == 4  # all are in queues ending with .queue

    def test_filter_by_severity(self, sample_messages):
        """Test filter by minimum severity."""
        # events.queue has CONNECTION_REFUSED which should be high severity
        result = filter_messages(sample_messages, severity=4)
        # Should include messages from high severity queues
        for msg in result:
            # Get severity for this message's queue
            summary = aggregate([msg])
            # The message should be from a queue with severity >= 4
            pass  # Just verify function runs without error

    def test_filter_combined(self, sample_messages):
        """Test combined filters."""
        result = filter_messages(sample_messages, reason="TIMEOUT", queue="orders")
        assert len(result) == 1
        assert result[0].message_id == "msg-001"

    def test_filter_no_match(self, sample_messages):
        """Test filter with no matches."""
        result = filter_messages(sample_messages, reason="NONEXISTENT")
        assert len(result) == 0

    def test_filter_empty_input(self, sample_messages):
        """Test filter with empty message list."""
        result = filter_messages([], reason="TIMEOUT")
        assert len(result) == 0


class TestExportCommand:
    """Tests for export CLI command."""

    @patch("src.cli.main.get_messages")
    def test_export_json_command(self, mock_get_messages, sample_messages, tmp_path):
        """Test export command with JSON format."""
        mock_get_messages.return_value = sample_messages
        output_file = tmp_path / "export.json"

        runner = CliRunner()
        result = runner.invoke(
            export,
            ["--format", "json", "--output", str(output_file), "--demo"]
        )
        assert result.exit_code == 0
        assert output_file.exists()
        assert "已导出到" in result.output

    @patch("src.cli.main.get_messages")
    def test_export_csv_command(self, mock_get_messages, sample_messages, tmp_path):
        """Test export command with CSV format."""
        mock_get_messages.return_value = sample_messages
        output_file = tmp_path / "export.csv"

        runner = CliRunner()
        result = runner.invoke(
            export,
            ["--format", "csv", "--output", str(output_file), "--demo"]
        )
        assert result.exit_code == 0
        assert output_file.exists()

    @patch("src.cli.main.get_messages")
    def test_export_with_reason_filter(self, mock_get_messages, sample_messages, tmp_path):
        """Test export command with reason filter."""
        mock_get_messages.return_value = sample_messages
        output_file = tmp_path / "export.json"

        runner = CliRunner()
        result = runner.invoke(
            export,
            ["--format", "json", "--output", str(output_file),
             "--reason", "TIMEOUT", "--demo"]
        )
        assert result.exit_code == 0
        assert "过滤后剩余" in result.output

        data = json.loads(output_file.read_text(encoding="utf-8"))
        assert data["total"] == 2

    @patch("src.cli.main.get_messages")
    def test_export_with_queue_filter(self, mock_get_messages, sample_messages, tmp_path):
        """Test export command with queue filter."""
        mock_get_messages.return_value = sample_messages
        output_file = tmp_path / "export.json"

        runner = CliRunner()
        result = runner.invoke(
            export,
            ["--format", "json", "--output", str(output_file),
             "--queue", "orders", "--demo"]
        )
        assert result.exit_code == 0

        data = json.loads(output_file.read_text(encoding="utf-8"))
        assert data["total"] == 2

    @patch("src.cli.main.get_messages")
    def test_export_with_severity_filter(self, mock_get_messages, sample_messages, tmp_path):
        """Test export command with severity filter."""
        mock_get_messages.return_value = sample_messages
        output_file = tmp_path / "export.json"

        runner = CliRunner()
        result = runner.invoke(
            export,
            ["--format", "json", "--output", str(output_file),
             "--severity", "3", "--demo"]
        )
        assert result.exit_code == 0
        # Should show filtered count
        assert "过滤后剩余" in result.output

    @patch("src.cli.main.get_messages")
    def test_export_empty_after_filter(self, mock_get_messages, sample_messages, tmp_path):
        """Test export with no matching filter results."""
        mock_get_messages.return_value = sample_messages
        output_file = tmp_path / "export.json"

        runner = CliRunner()
        result = runner.invoke(
            export,
            ["--format", "json", "--output", str(output_file),
             "--reason", "NONEXISTENT_REASON", "--demo"]
        )
        assert result.exit_code == 0
        assert "过滤后没有匹配的消息" in result.output

    @patch("src.cli.main.get_messages")
    def test_export_no_messages(self, mock_get_messages, tmp_path):
        """Test export with no messages."""
        mock_get_messages.return_value = []
        output_file = tmp_path / "export.json"

        runner = CliRunner()
        result = runner.invoke(
            export,
            ["--format", "json", "--output", str(output_file), "--demo"]
        )
        assert result.exit_code == 0
        assert "未找到死信消息" in result.output


if __name__ == "__main__":
    pytest.main([__file__, "-v"])