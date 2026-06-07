"""Dead Letter Queue Diagnoser - Core Diagnostic Engine."""

from .models import DeadLetterMessage
from .reasons import ErrorReason
from .classifier import ReasonClassifier
from .diagnose import diagnose
from .aggregator import (
    DiagnosisSummary,
    aggregate,
    cluster_by_pattern,
    severity_score,
)

__all__ = [
    "DeadLetterMessage",
    "ErrorReason",
    "ReasonClassifier",
    "diagnose",
    "DiagnosisSummary",
    "aggregate",
    "cluster_by_pattern",
    "severity_score",
]