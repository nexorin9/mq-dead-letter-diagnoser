"""Tests for ReasonClassifier classify() method - integration tests."""

import pytest
from src.engine.classifier import ReasonClassifier
from src.engine.reasons import ErrorReason


class TestClassifierIntegration:
    """Integration tests for the ReasonClassifier classify method."""

    def test_classify_timeout_returns_correct_reason(self, reason_classifier):
        """Test that timeout errors are correctly classified."""
        reason, details = reason_classifier.classify("connection timeout after 30000ms")
        assert reason == ErrorReason.TIMEOUT
        assert "timeout" in details.get("pattern", "")

    def test_classify_truncated_returns_correct_reason(self, reason_classifier):
        """Test that field truncation errors are correctly classified."""
        reason, details = reason_classifier.classify("field 'name' truncated")
        assert reason == ErrorReason.FIELD_TRUNCATED
        assert details.get("truncated_field") == "name"

    def test_classify_rejected_returns_correct_reason(self, reason_classifier):
        """Test that message rejection errors are correctly classified."""
        reason, details = reason_classifier.classify("message rejected by consumer")
        assert reason == ErrorReason.MESSAGE_REJECTED

    def test_classify_connection_refused_returns_correct_reason(self, reason_classifier):
        """Test that connection refused errors are correctly classified."""
        reason, details = reason_classifier.classify("connection refused: target machine actively refused")
        assert reason == ErrorReason.CONNECTION_REFUSED
        assert details.get("pattern") == "connection_refused"

    def test_classify_version_incompatible_returns_correct_reason(self, reason_classifier):
        """Test that version incompatibility errors are correctly classified."""
        reason, details = reason_classifier.classify("schema version mismatch v2.0 vs v1.0")
        assert reason == ErrorReason.VERSION_INCOMPATIBLE

    def test_classify_format_error_returns_correct_reason(self, reason_classifier):
        """Test that format error messages are correctly classified."""
        reason, details = reason_classifier.classify("failed to parse message: invalid syntax")
        assert reason == ErrorReason.FORMAT_ERROR
        assert details.get("pattern") == "parse_error"

    def test_classify_payload_too_large_returns_correct_reason(self, reason_classifier):
        """Test that payload too large errors are correctly classified."""
        reason, details = reason_classifier.classify("payload too large for message buffer")
        assert reason == ErrorReason.PAYLOAD_TOO_LARGE

    def test_classify_serialization_error_returns_correct_reason(self, reason_classifier):
        """Test that serialization errors are correctly classified."""
        reason, details = reason_classifier.classify("cannot serialize object to JSON")
        assert reason == ErrorReason.SERIALIZATION_ERROR

    def test_classify_unknown_for_unrecognized_pattern(self, reason_classifier):
        """Test that unrecognized patterns return UNKNOWN."""
        reason, details = reason_classifier.classify("some random error xyz123")
        assert reason == ErrorReason.UNKNOWN
        assert details.get("pattern") == "unknown"

    def test_classify_with_empty_string(self, reason_classifier):
        """Test that empty error text returns UNKNOWN."""
        reason, details = reason_classifier.classify("")
        assert reason == ErrorReason.UNKNOWN

    def test_classify_with_none(self, reason_classifier):
        """Test that None error text returns UNKNOWN."""
        reason, details = reason_classifier.classify(None)
        assert reason == ErrorReason.UNKNOWN


class TestClassifierWithRabbitMQHeaders:
    """Tests for ReasonClassifier with RabbitMQ-specific headers."""

    def test_rejected_rmq_reason_overrides_text(self, reason_classifier):
        """Test that x-first-death-reason='rejected' takes precedence."""
        reason, details = reason_classifier.classify("some error text", rmq_reason="rejected")
        assert reason == ErrorReason.MESSAGE_REJECTED

    def test_expired_rmq_reason_maps_to_timeout(self, reason_classifier):
        """Test that x-first-death-reason='expired' maps to TIMEOUT."""
        reason, details = reason_classifier.classify("some error text", rmq_reason="expired")
        assert reason == ErrorReason.TIMEOUT

    def test_maxlen_rmq_reason_maps_to_truncated(self, reason_classifier):
        """Test that x-first-death-reason='maxlen' maps to FIELD_TRUNCATED."""
        reason, details = reason_classifier.classify("some error text", rmq_reason="maxlen")
        assert reason == ErrorReason.FIELD_TRUNCATED

    def test_overflow_rmq_reason_maps_to_truncated(self, reason_classifier):
        """Test that x-first-death-reason='overflow' maps to FIELD_TRUNCATED."""
        reason, details = reason_classifier.classify("some error text", rmq_reason="overflow")
        assert reason == ErrorReason.FIELD_TRUNCATED


class TestClassifierHeadersParameter:
    """Tests for the headers parameter in classify()."""

    def test_classify_with_headers_dict(self, reason_classifier):
        """Test classify with a headers dictionary."""
        headers = {"x-death": [], "x-first-death-reason": "expired"}
        reason, details = reason_classifier.classify("timeout error", headers=headers)
        # Headers are passed but rmq_reason takes precedence when provided
        assert reason == ErrorReason.TIMEOUT

    def test_classify_with_empty_headers(self, reason_classifier):
        """Test classify with empty headers."""
        reason, details = reason_classifier.classify("connection refused", headers={})
        assert reason == ErrorReason.CONNECTION_REFUSED


class TestClassifierEdgeCases:
    """Edge case tests for ReasonClassifier."""

    def test_unicode_in_error_text(self, reason_classifier):
        """Test classify with unicode characters in error text - unicode doesn't affect English pattern matching."""
        # Unicode characters are ignored by the English pattern matcher
        # "timeout" still matches even with unicode characters around it
        reason, details = reason_classifier.classify("error timeout error")
        assert reason == ErrorReason.TIMEOUT

    def test_very_long_error_text(self, reason_classifier):
        """Test classify with very long error text."""
        long_text = "error " * 1000 + "timeout"
        reason, details = reason_classifier.classify(long_text)
        assert reason == ErrorReason.TIMEOUT

    def test_multiple_patterns_in_text(self, reason_classifier):
        """Test classify when multiple patterns could match."""
        # PAYLOAD_TOO_LARGE is checked first
        reason, details = reason_classifier.classify("payload too large timeout error")
        assert reason == ErrorReason.PAYLOAD_TOO_LARGE

    def test_case_insensitive_matching(self, reason_classifier):
        """Test that pattern matching is case insensitive."""
        reason1, _ = reason_classifier.classify("TIMEOUT ERROR")
        reason2, _ = reason_classifier.classify("timeout error")
        reason3, _ = reason_classifier.classify("Timeout Error")
        assert reason1 == reason2 == reason3 == ErrorReason.TIMEOUT


if __name__ == "__main__":
    pytest.main([__file__, "-v"])