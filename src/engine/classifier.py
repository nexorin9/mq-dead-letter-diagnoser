"""Reason classifier for dead letter messages."""

import re
from typing import Dict, Any, Optional, List, Tuple

from .reasons import ErrorReason


class ReasonClassifier:
    """Classifies dead letter messages into error reason categories.

    Uses pattern matching on error text and headers to determine the most
    likely cause of message delivery failure.
    """

    # Pattern definitions for extracting error details
    PATTERN_TIMEOUT = re.compile(
        r"(?:timeout|timed?\s*out|ttl|expired|deadletter)",
        re.IGNORECASE,
    )
    PATTERN_TIMEOUT_DURATION = re.compile(
        r"(\d+)\s*(?:ms|millisecond|second|sec|minute|min)",
        re.IGNORECASE,
    )
    PATTERN_TRUNCATED = re.compile(
        r"(?:truncat|exceed|too\s*long|field.*limit|payload.*size|size.*exceed|max.*size)",
        re.IGNORECASE,
    )
    PATTERN_TRUNCATED_FIELD = re.compile(
        r"(?:field|column|param|property)\s*[`\"']?(\w+)[`\"']?",
        re.IGNORECASE,
    )
    PATTERN_VERSION = re.compile(
        r"(?:version|incompatible|schema|mismatch)",
        re.IGNORECASE,
    )
    PATTERN_VERSION_NUMBER = re.compile(
        r"v?(\d+[\.\d]*)",
        re.IGNORECASE,
    )
    PATTERN_CONNECTION = re.compile(
        r"(?:connection\s*refused|connect.*fail|unreachable|refused|no\s*route|host\s*down|ECONNREFUSED|ENOTFOUND)",
        re.IGNORECASE,
    )
    PATTERN_PARSE = re.compile(
        r"(?:parse|fail|invalid.*format|malform|cannot.*decode|corrupt|json.*error|xml.*error)",
        re.IGNORECASE,
    )
    PATTERN_REJECTED = re.compile(
        r"(?:reject|nack|negative.*ack|not\s*acknowl|discard)",
        re.IGNORECASE,
    )
    PATTERN_PAYLOAD_TOO_LARGE = re.compile(
        r"(?:payload.*too\s*large|message.*too\s*large|body.*exceed|size.*limit|MAX.*EXCEEDED)",
        re.IGNORECASE,
    )
    PATTERN_SERIALIZATION = re.compile(
        r"(?:serial|deserial|encode|decode|json.*fail|protobuf)",
        re.IGNORECASE,
    )

    # RabbitMQ death reason mappings
    RMQ_REASON_MAP: Dict[str, ErrorReason] = {
        "rejected": ErrorReason.MESSAGE_REJECTED,
        "expired": ErrorReason.TIMEOUT,
        "maxlen": ErrorReason.FIELD_TRUNCATED,
        "max-length": ErrorReason.FIELD_TRUNCATED,
        "overflow": ErrorReason.FIELD_TRUNCATED,
    }

    def classify(
        self,
        error_text: str,
        headers: Optional[Dict[str, Any]] = None,
        rmq_reason: Optional[str] = None,
    ) -> Tuple[ErrorReason, Dict[str, Any]]:
        """Classify the error reason from message data.

        Args:
            error_text: Raw error text or exception message
            headers: Message headers (may contain x-death info)
            rmq_reason: RabbitMQ x-first-death-reason if available

        Returns:
            Tuple of (ErrorReason, extracted_details_dict)
        """
        extracted: Dict[str, Any] = {}

        # First check RabbitMQ death reason header
        if rmq_reason:
            rmq_lower = rmq_reason.lower().replace("_", "").replace("-", "")
            for key, reason in self.RMQ_REASON_MAP.items():
                if key.replace("_", "").replace("-", "") in rmq_lower:
                    return reason, extracted

        # Check error text patterns
        error_text_lower = error_text.lower() if error_text else ""

        if self.PATTERN_PAYLOAD_TOO_LARGE.search(error_text or ""):
            extracted["pattern"] = "payload_too_large"
            return ErrorReason.PAYLOAD_TOO_LARGE, extracted

        if self.PATTERN_TIMEOUT.search(error_text or ""):
            duration = self.PATTERN_TIMEOUT_DURATION.search(error_text or "")
            if duration:
                extracted["timeout_duration"] = duration.group(1)
            extracted["pattern"] = "timeout"
            return ErrorReason.TIMEOUT, extracted

        if self.PATTERN_TRUNCATED.search(error_text or ""):
            field_match = self.PATTERN_TRUNCATED_FIELD.search(error_text or "")
            if field_match:
                extracted["truncated_field"] = field_match.group(1)
            extracted["pattern"] = "truncated"
            return ErrorReason.FIELD_TRUNCATED, extracted

        if self.PATTERN_VERSION.search(error_text or ""):
            version_match = self.PATTERN_VERSION_NUMBER.search(error_text or "")
            if version_match:
                extracted["version"] = version_match.group(1)
            extracted["pattern"] = "version_incompatible"
            return ErrorReason.VERSION_INCOMPATIBLE, extracted

        if self.PATTERN_CONNECTION.search(error_text or ""):
            extracted["pattern"] = "connection_refused"
            return ErrorReason.CONNECTION_REFUSED, extracted

        if self.PATTERN_PARSE.search(error_text or ""):
            extracted["pattern"] = "parse_error"
            return ErrorReason.FORMAT_ERROR, extracted

        if self.PATTERN_SERIALIZATION.search(error_text or ""):
            extracted["pattern"] = "serialization_error"
            return ErrorReason.SERIALIZATION_ERROR, extracted

        if self.PATTERN_REJECTED.search(error_text or ""):
            extracted["pattern"] = "rejected"
            return ErrorReason.MESSAGE_REJECTED, extracted

        # Default to unknown
        extracted["pattern"] = "unknown"
        return ErrorReason.UNKNOWN, extracted

    def extract_error_details(self, text: str) -> Dict[str, Any]:
        """Extract detailed information from error text.

        Args:
            text: Error text to analyze

        Returns:
            Dictionary of extracted details
        """
        details: Dict[str, Any] = {}

        if not text:
            return details

        # Extract timeout duration
        duration_match = self.PATTERN_TIMEOUT_DURATION.search(text)
        if duration_match:
            details["timeout_duration"] = duration_match.group(1)

        # Extract truncated field name
        field_match = self.PATTERN_TRUNCATED_FIELD.search(text)
        if field_match:
            details["truncated_field"] = field_match.group(1)

        # Extract version number
        version_match = self.PATTERN_VERSION_NUMBER.search(text)
        if version_match:
            details["version"] = version_match.group(1)

        # Extract queue name from headers-like text
        queue_match = re.search(r"queue[`\"']?\s*[:=]\s*[`\"']?(\w+)[`\"']?", text, re.IGNORECASE)
        if queue_match:
            details["referenced_queue"] = queue_match.group(1)

        return details