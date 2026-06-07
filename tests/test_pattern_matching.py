"""Tests for error text pattern matching in ReasonClassifier."""

import pytest
from src.engine.classifier import ReasonClassifier
from src.engine.reasons import ErrorReason


class TestTimeoutPatterns:
    """Tests for timeout-related pattern matching."""

    def test_timeout_simple(self):
        """Test simple timeout pattern detection."""
        classifier = ReasonClassifier()
        reason, details = classifier.classify("connection timeout after 30000ms")
        assert reason == ErrorReason.TIMEOUT
        assert details.get("pattern") == "timeout"

    def test_timeout_with_duration(self):
        """Test timeout with duration extraction."""
        classifier = ReasonClassifier()
        reason, details = classifier.classify("request timed out after 60 seconds")
        assert reason == ErrorReason.TIMEOUT
        assert details.get("timeout_duration") == "60"

    def test_timeout_expired(self):
        """Test message expired detection."""
        classifier = ReasonClassifier()
        reason, details = classifier.classify("message expired due to TTL")
        assert reason == ErrorReason.TIMEOUT

    def test_timeout_deadletter(self):
        """Test deadletter pattern detection."""
        classifier = ReasonClassifier()
        reason, details = classifier.classify("message sent to deadletter queue")
        assert reason == ErrorReason.TIMEOUT

    @pytest.mark.parametrize("text", [
        "connection timeout",
        "request timed out",
        "operation timed out",
        "ttl expired",
        "message deadletter",
    ])
    def test_timeout_various(self, text):
        """Test various timeout phrasings."""
        classifier = ReasonClassifier()
        reason, _ = classifier.classify(text)
        assert reason == ErrorReason.TIMEOUT


class TestTruncatedPatterns:
    """Tests for field truncation pattern matching.

    Note: PATTERN_PAYLOAD_TOO_LARGE is checked before PATTERN_TRUNCATED.
    Some strings containing "size limit" may match PAYLOAD_TOO_LARGE instead.
    """

    def test_truncated_field(self):
        """Test truncated field detection with explicit field name."""
        classifier = ReasonClassifier()
        # "field 'name' truncated" contains "truncated" so matches TRUNCATED pattern
        reason, details = classifier.classify("field 'name' truncated")
        assert reason == ErrorReason.FIELD_TRUNCATED
        # Pattern extracts the field name inside quotes/backticks
        assert details.get("truncated_field") == "name"

    def test_truncated_too_long(self):
        """Test too long message detection."""
        classifier = ReasonClassifier()
        reason, details = classifier.classify("message too long for queue")
        assert reason == ErrorReason.FIELD_TRUNCATED

    def test_truncated_size_limit(self):
        """Test size limit exceeded detection - matches FIELD_TRUNCATED."""
        classifier = ReasonClassifier()
        # "payload size exceed" - does NOT match PAYLOAD_TOO_LARGE (needs "too large" or "exceed" with "limit")
        # But "exceed" alone triggers FIELD_TRUNCATED
        reason, details = classifier.classify("payload size exceed maximum")
        assert reason == ErrorReason.FIELD_TRUNCATED

    def test_truncated_max_length(self):
        """Test max length exceeded detection - matches PAYLOAD_TOO_LARGE."""
        classifier = ReasonClassifier()
        reason, details = classifier.classify("max-length exceeded for field data")
        # "max-length exceeded" matches MAX.*EXCEEDED in PAYLOAD_TOO_LARGE
        assert reason == ErrorReason.PAYLOAD_TOO_LARGE

    @pytest.mark.parametrize("text,expected", [
        ("field truncated", ErrorReason.FIELD_TRUNCATED),
        ("exceeds limit", ErrorReason.FIELD_TRUNCATED),
        ("too long", ErrorReason.FIELD_TRUNCATED),
        ("payload size exceed", ErrorReason.FIELD_TRUNCATED),  # "exceed" matches TRUNCATED pattern
        ("size limit exceeded", ErrorReason.PAYLOAD_TOO_LARGE),  # "size limit" matches PAYLOAD pattern
    ])
    def test_truncated_various(self, text, expected):
        """Test various truncation phrasings."""
        classifier = ReasonClassifier()
        reason, _ = classifier.classify(text)
        assert reason == expected


class TestVersionPatterns:
    """Tests for version incompatibility pattern matching."""

    def test_version_mismatch(self):
        """Test version mismatch detection."""
        classifier = ReasonClassifier()
        reason, details = classifier.classify("schema version mismatch v2.0 vs v1.0")
        assert reason == ErrorReason.VERSION_INCOMPATIBLE
        # Version pattern extracts the first match, may include full version
        assert details.get("version") is not None

    def test_version_incompatible(self):
        """Test incompatible version detection."""
        classifier = ReasonClassifier()
        reason, details = classifier.classify("incompatible version 3.5.1")
        assert reason == ErrorReason.VERSION_INCOMPATIBLE
        # Full version string is extracted as-is
        assert "3.5" in details.get("version", "")

    def test_version_schema(self):
        """Test schema mismatch detection."""
        classifier = ReasonClassifier()
        reason, details = classifier.classify("schema incompatible between producer and consumer")
        assert reason == ErrorReason.VERSION_INCOMPATIBLE


class TestConnectionPatterns:
    """Tests for connection refused pattern matching."""

    def test_connection_refused(self):
        """Test connection refused detection."""
        classifier = ReasonClassifier()
        reason, details = classifier.classify("connection refused: target machine actively refused")
        assert reason == ErrorReason.CONNECTION_REFUSED
        assert details.get("pattern") == "connection_refused"

    def test_connection_failed(self):
        """Test connection failed detection."""
        classifier = ReasonClassifier()
        reason, details = classifier.classify("connect failed: no route to host")
        assert reason == ErrorReason.CONNECTION_REFUSED

    def test_unreachable(self):
        """Test unreachable host detection."""
        classifier = ReasonClassifier()
        reason, details = classifier.classify("host unreachable")
        assert reason == ErrorReason.CONNECTION_REFUSED

    def test_econnrefused(self):
        """Test ECONNREFUSED system error detection."""
        classifier = ReasonClassifier()
        reason, details = classifier.classify("ECONNREFUSED: connection refused by peer")
        assert reason == ErrorReason.CONNECTION_REFUSED

    def test_enotfound(self):
        """Test ENOTFOUND DNS error detection."""
        classifier = ReasonClassifier()
        reason, details = classifier.classify("ENOTFOUND: no such host")
        assert reason == ErrorReason.CONNECTION_REFUSED

    @pytest.mark.parametrize("text", [
        "connection refused",
        "connect fail",
        "unreachable",
        "no route",
        "host down",
    ])
    def test_connection_various(self, text):
        """Test various connection error phrasings."""
        classifier = ReasonClassifier()
        reason, _ = classifier.classify(text)
        assert reason == ErrorReason.CONNECTION_REFUSED


class TestParsePatterns:
    """Tests for parse error pattern matching."""

    def test_parse_error(self):
        """Test parse error detection."""
        classifier = ReasonClassifier()
        reason, details = classifier.classify("failed to parse message: invalid syntax")
        assert reason == ErrorReason.FORMAT_ERROR
        assert details.get("pattern") == "parse_error"

    def test_invalid_format(self):
        """Test invalid format detection."""
        classifier = ReasonClassifier()
        reason, details = classifier.classify("invalid message format")
        assert reason == ErrorReason.FORMAT_ERROR

    def test_malformed(self):
        """Test malformed message detection."""
        classifier = ReasonClassifier()
        reason, details = classifier.classify("malformed message received")
        assert reason == ErrorReason.FORMAT_ERROR

    def test_json_error(self):
        """Test JSON parse error detection."""
        classifier = ReasonClassifier()
        reason, details = classifier.classify("json error: unexpected token at position 0")
        assert reason == ErrorReason.FORMAT_ERROR

    def test_xml_error(self):
        """Test XML parse error detection."""
        classifier = ReasonClassifier()
        reason, details = classifier.classify("xml error: malformed tag")
        assert reason == ErrorReason.FORMAT_ERROR


class TestPayloadTooLargePatterns:
    """Tests for payload too large pattern matching."""

    def test_payload_too_large(self):
        """Test payload too large detection."""
        classifier = ReasonClassifier()
        reason, details = classifier.classify("payload too large for message buffer")
        assert reason == ErrorReason.PAYLOAD_TOO_LARGE

    def test_message_too_large(self):
        """Test message too large detection."""
        classifier = ReasonClassifier()
        reason, details = classifier.classify("message too large: 10MB exceeds limit")
        assert reason == ErrorReason.PAYLOAD_TOO_LARGE

    def test_body_exceed(self):
        """Test body exceed limit detection."""
        classifier = ReasonClassifier()
        reason, details = classifier.classify("body exceeds max size of 1MB")
        assert reason == ErrorReason.PAYLOAD_TOO_LARGE

    def test_max_exceeded(self):
        """Test MAX EXCEEDED pattern detection."""
        classifier = ReasonClassifier()
        reason, details = classifier.classify("MAX_MESSAGE_SIZE_EXCEEDED")
        assert reason == ErrorReason.PAYLOAD_TOO_LARGE


class TestSerializationPatterns:
    """Tests for serialization error pattern matching.

    Note: PATTERN_PARSE is checked before PATTERN_SERIALIZATION in classify().
    "failed to serialize" contains "fail" which matches PATTERN_PARSE first.
    "protobuf decode failed" contains "decode" which matches PATTERN_PARSE first.
    """

    def test_serialization_error(self):
        """Test serialization error detection - uses text without 'fail' keyword."""
        classifier = ReasonClassifier()
        # "cannot serialize" doesn't contain "fail" so it should match SERIALIZATION
        reason, details = classifier.classify("cannot serialize object to JSON")
        assert reason == ErrorReason.SERIALIZATION_ERROR
        assert details.get("pattern") == "serialization_error"

    def test_deserialization_error(self):
        """Test deserialization error detection."""
        classifier = ReasonClassifier()
        reason, details = classifier.classify("cannot deserialize: invalid bytes")
        assert reason == ErrorReason.SERIALIZATION_ERROR

    def test_protobuf_error(self):
        """Test protobuf error detection - uses text without 'decode' keyword."""
        classifier = ReasonClassifier()
        # "protobuf encoding error" - "encoding" is in SERIALIZATION pattern
        reason, details = classifier.classify("protobuf encoding error")
        assert reason == ErrorReason.SERIALIZATION_ERROR


class TestRejectedPatterns:
    """Tests for message rejected pattern matching."""

    def test_rejected(self):
        """Test message rejected detection."""
        classifier = ReasonClassifier()
        reason, details = classifier.classify("message rejected by consumer")
        assert reason == ErrorReason.MESSAGE_REJECTED
        assert details.get("pattern") == "rejected"

    def test_nack(self):
        """Test NACK detection."""
        classifier = ReasonClassifier()
        reason, details = classifier.classify("consumer sent NACK")
        assert reason == ErrorReason.MESSAGE_REJECTED

    def test_negative_ack(self):
        """Test negative acknowledgement detection."""
        classifier = ReasonClassifier()
        reason, details = classifier.classify("negative ack received")
        assert reason == ErrorReason.MESSAGE_REJECTED


class TestExtractErrorDetails:
    """Tests for extract_error_details method."""

    def test_extract_timeout_duration(self):
        """Test timeout duration extraction."""
        classifier = ReasonClassifier()
        details = classifier.extract_error_details("timeout after 5000ms")
        assert details.get("timeout_duration") == "5000"

    def test_extract_truncated_field(self):
        """Test truncated field name extraction with backticks."""
        classifier = ReasonClassifier()
        # Pattern expects field name after backticks or double quotes, not single quotes
        details = classifier.extract_error_details("field `payload_data` too long")
        assert details.get("truncated_field") == "payload_data"

    def test_extract_version(self):
        """Test version number extraction."""
        classifier = ReasonClassifier()
        details = classifier.extract_error_details("version 2.5.1 schema mismatch")
        # Full version is extracted
        assert "2.5" in details.get("version", "")

    def test_extract_queue_name(self):
        """Test queue name extraction with assignment format."""
        classifier = ReasonClassifier()
        details = classifier.extract_error_details("queue:`orders` deadlettered")
        # Pattern expects queue word with assignment operator
        assert details.get("referenced_queue") == "orders"

    def test_extract_empty_text(self):
        """Test with empty text."""
        classifier = ReasonClassifier()
        details = classifier.extract_error_details("")
        assert details == {}

    def test_extract_no_match(self):
        """Test with text that doesn't match any pattern."""
        classifier = ReasonClassifier()
        details = classifier.extract_error_details("some random error message")
        assert details == {}


class TestRabbitMQReasonMapping:
    """Tests for RabbitMQ x-first-death-reason header mapping."""

    def test_rejected_reason(self):
        """Test rejected reason mapping."""
        classifier = ReasonClassifier()
        reason, _ = classifier.classify("some error", rmq_reason="rejected")
        assert reason == ErrorReason.MESSAGE_REJECTED

    def test_expired_reason(self):
        """Test expired reason mapping."""
        classifier = ReasonClassifier()
        reason, _ = classifier.classify("some error", rmq_reason="expired")
        assert reason == ErrorReason.TIMEOUT

    def test_maxlen_reason(self):
        """Test maxlen reason mapping."""
        classifier = ReasonClassifier()
        reason, _ = classifier.classify("some error", rmq_reason="maxlen")
        assert reason == ErrorReason.FIELD_TRUNCATED

    def test_max_length_reason(self):
        """Test max-length reason mapping."""
        classifier = ReasonClassifier()
        reason, _ = classifier.classify("some error", rmq_reason="max-length")
        assert reason == ErrorReason.FIELD_TRUNCATED

    def test_overflow_reason(self):
        """Test overflow reason mapping."""
        classifier = ReasonClassifier()
        reason, _ = classifier.classify("some error", rmq_reason="overflow")
        assert reason == ErrorReason.FIELD_TRUNCATED


class TestUnknownReason:
    """Tests for unknown reason fallback."""

    def test_unknown_for_unrecognized_text(self):
        """Test unknown reason for unrecognized patterns."""
        classifier = ReasonClassifier()
        reason, details = classifier.classify("some completely random error text xyz123")
        assert reason == ErrorReason.UNKNOWN
        assert details.get("pattern") == "unknown"

    def test_empty_error_text(self):
        """Test with empty error text."""
        classifier = ReasonClassifier()
        reason, details = classifier.classify("")
        assert reason == ErrorReason.UNKNOWN

    def test_none_error_text(self):
        """Test with None error text."""
        classifier = ReasonClassifier()
        reason, details = classifier.classify(None)
        assert reason == ErrorReason.UNKNOWN


if __name__ == "__main__":
    pytest.main([__file__, "-v"])