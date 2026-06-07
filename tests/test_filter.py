"""Tests for MessageFilter class and filter command."""

import pytest
from datetime import datetime, timedelta
from click.testing import CliRunner

from src.cli.main import filter, filter_messages, MessageFilter
from src.engine.models import DeadLetterMessage


def make_message(
    msg_id: str,
    reason: str = "TIMEOUT",
    queue: str = "test-queue",
    error_text: str = "connection timeout",
    timestamp: datetime = None,
) -> DeadLetterMessage:
    """Helper to create test messages."""
    return DeadLetterMessage(
        message_id=msg_id,
        timestamp=timestamp or datetime.now(),
        reason=reason,
        error_text=error_text,
        headers={},
        body=None,
        source_queue=queue,
    )


class TestMessageFilter:
    """Tests for MessageFilter class."""

    def test_empty_filter_returns_all(self):
        """Empty filter should return all messages."""
        messages = [
            make_message("1", "TIMEOUT"),
            make_message("2", "FORMAT_ERROR"),
        ]
        msg_filter = MessageFilter()
        result = msg_filter.apply(messages)
        assert len(result) == 2

    def test_by_reason_single_condition(self):
        """Filter by single reason."""
        messages = [
            make_message("1", "TIMEOUT"),
            make_message("2", "FORMAT_ERROR"),
            make_message("3", "TIMEOUT"),
        ]
        msg_filter = MessageFilter().by_reason("TIMEOUT")
        result = msg_filter.apply(messages)
        assert len(result) == 2
        assert all(m.reason == "TIMEOUT" for m in result)

    def test_by_reason_case_insensitive(self):
        """Reason filter should be case insensitive."""
        messages = [
            make_message("1", "TIMEOUT"),
            make_message("2", "timeout"),
            make_message("3", "Timeout"),
        ]
        msg_filter = MessageFilter().by_reason("timeout")
        result = msg_filter.apply(messages)
        assert len(result) == 3

    def test_by_queue(self):
        """Filter by queue name."""
        messages = [
            make_message("1", "TIMEOUT", "queue-a"),
            make_message("2", "TIMEOUT", "queue-b"),
            make_message("3", "TIMEOUT", "queue-a"),
        ]
        msg_filter = MessageFilter().by_queue("queue-a")
        result = msg_filter.apply(messages)
        assert len(result) == 2
        assert all(m.source_queue == "queue-a" for m in result)

    def test_by_keyword(self):
        """Filter by keyword in error_text."""
        messages = [
            make_message("1", "TIMEOUT", error_text="connection timeout error"),
            make_message("2", "TIMEOUT", error_text="read timeout"),
            make_message("3", "FORMAT_ERROR", error_text="parse error"),
        ]
        msg_filter = MessageFilter().by_keyword("timeout")
        result = msg_filter.apply(messages)
        assert len(result) == 2
        assert all("timeout" in m.error_text.lower() for m in result)

    def test_by_time_range(self):
        """Filter by time range."""
        now = datetime.now()
        messages = [
            make_message("1", timestamp=now - timedelta(days=2)),
            make_message("2", timestamp=now - timedelta(days=1)),
            make_message("3", timestamp=now),
        ]
        msg_filter = MessageFilter().by_time_range(
            since=now - timedelta(days=1),
            until=now
        )
        result = msg_filter.apply(messages)
        assert len(result) == 2

    def test_and_mode(self):
        """Multiple conditions with AND logic."""
        messages = [
            make_message("1", "TIMEOUT", "queue-a", error_text="timeout error"),
            make_message("2", "FORMAT_ERROR", "queue-a", error_text="parse error"),
            make_message("3", "TIMEOUT", "queue-b", error_text="timeout error"),
        ]
        msg_filter = MessageFilter(mode="AND")
        msg_filter.by_reason("TIMEOUT").by_queue("queue-a")
        result = msg_filter.apply(messages)
        assert len(result) == 1
        assert result[0].message_id == "1"

    def test_or_mode(self):
        """Multiple conditions with OR logic."""
        messages = [
            make_message("1", "TIMEOUT", "queue-a"),
            make_message("2", "FORMAT_ERROR", "queue-b"),
            make_message("3", "CONNECTION_REFUSED", "queue-c"),
        ]
        msg_filter = MessageFilter(mode="OR")
        msg_filter.by_reason("TIMEOUT").by_reason("FORMAT_ERROR")
        result = msg_filter.apply(messages)
        assert len(result) == 2
        assert all(m.reason in ("TIMEOUT", "FORMAT_ERROR") for m in result)

    def test_chaining(self):
        """Filter conditions can be chained."""
        messages = [
            make_message("1", "TIMEOUT", "queue-a", error_text="timeout"),
            make_message("2", "FORMAT_ERROR", "queue-b", error_text="parse"),
        ]
        result = MessageFilter().by_reason("timeout").by_queue("queue-a").apply(messages)
        assert len(result) == 1


class TestFilterMessages:
    """Tests for filter_messages function."""

    def test_filter_by_reason(self):
        """Filter by reason."""
        messages = [
            make_message("1", "TIMEOUT"),
            make_message("2", "FORMAT_ERROR"),
        ]
        result = filter_messages(messages, reason="TIMEOUT")
        assert len(result) == 1
        assert result[0].reason == "TIMEOUT"

    def test_filter_by_queue(self):
        """Filter by queue."""
        messages = [
            make_message("1", queue="queue-a"),
            make_message("2", queue="queue-b"),
        ]
        result = filter_messages(messages, queue="queue-a")
        assert len(result) == 1

    def test_filter_by_severity(self):
        """Filter by severity - messages in different queues get different severity scores."""
        messages = [
            make_message("1", "CONNECTION_REFUSED", queue="queue-critical"),  # severity 4
            make_message("2", "TIMEOUT", queue="queue-normal"),  # severity 2
        ]
        result = filter_messages(messages, severity=3)
        assert len(result) == 1
        assert result[0].message_id == "1"

    def test_filter_by_keyword(self):
        """Filter by keyword."""
        messages = [
            make_message("1", error_text="connection timeout"),
            make_message("2", error_text="parse error"),
        ]
        result = filter_messages(messages, keyword="timeout")
        assert len(result) == 1

    def test_filter_by_time_range(self):
        """Filter by time range."""
        now = datetime.now()
        messages = [
            make_message("1", timestamp=now - timedelta(days=2)),
            make_message("2", timestamp=now - timedelta(days=1)),
        ]
        result = filter_messages(
            messages,
            since=now - timedelta(days=1.5),
            until=now
        )
        assert len(result) == 1

    def test_filter_combined(self):
        """Filter with multiple conditions."""
        messages = [
            make_message("1", "TIMEOUT", "queue-a", error_text="timeout error"),
            make_message("2", "TIMEOUT", "queue-b", error_text="timeout error"),
            make_message("3", "FORMAT_ERROR", "queue-a", error_text="parse error"),
        ]
        result = filter_messages(
            messages,
            reason="TIMEOUT",
            queue="queue-a"
        )
        assert len(result) == 1


class TestFilterCommand:
    """Tests for the filter CLI command."""

    def test_filter_no_args(self):
        """Filter with no args shows all messages."""
        runner = CliRunner()
        result = runner.invoke(filter, ["--demo"])
        assert result.exit_code == 0
        # Should show table header at least

    def test_filter_by_reason(self):
        """Filter by reason option."""
        runner = CliRunner()
        result = runner.invoke(filter, ["--demo", "--reason", "TIMEOUT"])
        assert result.exit_code == 0

    def test_filter_by_queue(self):
        """Filter by queue option."""
        runner = CliRunner()
        result = runner.invoke(filter, ["--demo", "--queue", "test"])
        assert result.exit_code == 0

    def test_filter_by_time_with_valid_format(self):
        """Filter by time range with valid date format."""
        runner = CliRunner()
        result = runner.invoke(filter, ["--demo", "--since", "2024-01-01", "--until", "2024-12-31"])
        # Should not crash, may return no data if mock file missing
        assert result.exit_code == 0

    def test_filter_with_mode(self):
        """Filter with OR mode."""
        runner = CliRunner()
        result = runner.invoke(filter, ["--demo", "--reason", "TIMEOUT", "--mode", "OR"])
        assert result.exit_code == 0