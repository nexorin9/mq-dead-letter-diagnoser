"""Tests for watch command and AutoRefreshingDashboard."""

import json
from datetime import datetime
from unittest.mock import patch, MagicMock

import pytest
from click.testing import CliRunner

from src.cli.main import cli, watch, AutoRefreshingDashboard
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


class TestAutoRefreshingDashboard:
    """Test AutoRefreshingDashboard class."""

    def test_init(self):
        """Test dashboard initialization."""
        from rich.console import Console
        dashboard = AutoRefreshingDashboard(Console(), interval=5)
        assert dashboard.interval == 5
        assert dashboard._running is True

    def test_stop(self):
        """Test dashboard stop method."""
        from rich.console import Console
        dashboard = AutoRefreshingDashboard(Console())
        dashboard.stop()
        assert dashboard._running is False

    def test_generate_dashboard(self, sample_messages):
        """Test dashboard table generation."""
        from rich.console import Console
        from io import StringIO
        dashboard = AutoRefreshingDashboard(Console())
        table = dashboard._generate_dashboard(sample_messages)
        assert table is not None
        # Render table to string to verify content
        console = Console(file=StringIO(), force_terminal=True)
        console.print(table)
        output = console.file.getvalue()
        assert "orders.queue" in output


class TestWatchCommand:
    """Test watch command."""

    @patch("src.cli.main.get_messages")
    def test_watch_command_help(self, mock_get_messages):
        """Test watch command help output."""
        mock_get_messages.return_value = []

        runner = CliRunner()
        result = runner.invoke(watch, ["--help"])
        assert result.exit_code == 0
        assert "持续监控" in result.output
        assert "--interval" in result.output

    @patch("src.cli.main.AutoRefreshingDashboard")
    @patch("src.cli.main.get_messages")
    def test_watch_command_with_demo(self, mock_get_messages, mock_dashboard_class, sample_messages):
        """Test watch command with demo data."""
        mock_get_messages.return_value = sample_messages
        mock_dashboard_instance = MagicMock()
        mock_dashboard_class.return_value = mock_dashboard_instance

        runner = CliRunner()
        result = runner.invoke(watch, ["--demo", "--interval", "5"])
        assert result.exit_code == 0
        mock_dashboard_instance.run.assert_called_once()

    @patch("src.cli.main.get_messages")
    def test_watch_interval_minimum(self, mock_get_messages):
        """Test watch command rejects interval less than 3 seconds."""
        mock_get_messages.return_value = []

        runner = CliRunner()
        result = runner.invoke(watch, ["--demo", "--interval", "1"])
        assert result.exit_code == 0
        assert "刷新间隔不能小于 3 秒" in result.output


if __name__ == "__main__":
    pytest.main([__file__, "-v"])