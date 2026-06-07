"""Tests for the diagnostic advisor module."""

import pytest

from src.engine.advisor import get_advice, get_advice_summary, _ADVICE_TEMPLATES
from src.engine.reasons import ErrorReason


class TestGetAdvice:
    """Tests for get_advice function."""

    def test_get_advice_timeout(self):
        """Test advice generation for TIMEOUT error."""
        advice = get_advice(ErrorReason.TIMEOUT, {"timeout_duration": "5000"})
        assert "[问题] 消息因超时未被消费" in advice
        assert "检测到超时时间: 5000ms" in advice
        assert "[可能原因]" in advice
        assert "[排查步骤]" in advice
        assert "[参考命令]" in advice

    def test_get_advice_field_truncated(self):
        """Test advice generation for FIELD_TRUNCATED error."""
        advice = get_advice(
            ErrorReason.FIELD_TRUNCATED, {"truncated_field": "order_data"}
        )
        assert "[问题] 消息字段超长被截断" in advice
        assert "检测到截断字段: order_data" in advice

    def test_get_advice_version_incompatible(self):
        """Test advice generation for VERSION_INCOMPATIBLE error."""
        advice = get_advice(ErrorReason.VERSION_INCOMPATIBLE, {"version": "2.1.0"})
        assert "[问题] 消息格式版本与消费端不兼容" in advice
        assert "检测到版本号: 2.1.0" in advice

    def test_get_advice_connection_refused(self):
        """Test advice generation for CONNECTION_REFUSED error."""
        advice = get_advice(ErrorReason.CONNECTION_REFUSED, {})
        assert "[问题] 连接被拒或无法连接到下游服务" in advice

    def test_get_advice_message_rejected(self):
        """Test advice generation for MESSAGE_REJECTED error."""
        advice = get_advice(ErrorReason.MESSAGE_REJECTED, {})
        assert "[问题] 消息被消费者显式拒绝" in advice

    def test_get_advice_format_error(self):
        """Test advice generation for FORMAT_ERROR error."""
        advice = get_advice(ErrorReason.FORMAT_ERROR, {})
        assert "[问题] 消息体格式错误或无法解析" in advice

    def test_get_advice_payload_too_large(self):
        """Test advice generation for PAYLOAD_TOO_LARGE error."""
        advice = get_advice(ErrorReason.PAYLOAD_TOO_LARGE, {})
        assert "[问题] 消息体大小超过限制" in advice

    def test_get_advice_serialization_error(self):
        """Test advice generation for SERIALIZATION_ERROR error."""
        advice = get_advice(ErrorReason.SERIALIZATION_ERROR, {})
        assert "[问题] 序列化或反序列化失败" in advice

    def test_get_advice_unknown(self):
        """Test advice generation for UNKNOWN error."""
        advice = get_advice(ErrorReason.UNKNOWN, {})
        assert "[问题] 无法确定具体原因" in advice

    def test_get_advice_empty_details(self):
        """Test advice generation with no extracted details."""
        advice = get_advice(ErrorReason.TIMEOUT, {})
        assert "[问题]" in advice
        # Should not have any [详情] lines when details is empty
        assert "检测到超时时间" not in advice


class TestGetAdviceSummary:
    """Tests for get_advice_summary function."""

    def test_summary_timeout(self):
        """Test summary for TIMEOUT."""
        summary = get_advice_summary(ErrorReason.TIMEOUT)
        assert "检查消费者存活状态" in summary

    def test_summary_field_truncated(self):
        """Test summary for FIELD_TRUNCATED."""
        summary = get_advice_summary(ErrorReason.FIELD_TRUNCATED)
        assert "max-length" in summary

    def test_summary_message_rejected(self):
        """Test summary for MESSAGE_REJECTED."""
        summary = get_advice_summary(ErrorReason.MESSAGE_REJECTED)
        assert "拒绝原因" in summary

    def test_summary_connection_refused(self):
        """Test summary for CONNECTION_REFUSED."""
        summary = get_advice_summary(ErrorReason.CONNECTION_REFUSED)
        assert "网络" in summary or "服务" in summary

    def test_summary_version_incompatible(self):
        """Test summary for VERSION_INCOMPATIBLE."""
        summary = get_advice_summary(ErrorReason.VERSION_INCOMPATIBLE)
        assert "版本" in summary

    def test_summary_format_error(self):
        """Test summary for FORMAT_ERROR."""
        summary = get_advice_summary(ErrorReason.FORMAT_ERROR)
        assert "格式" in summary

    def test_summary_unknown(self):
        """Test summary for UNKNOWN."""
        summary = get_advice_summary(ErrorReason.UNKNOWN)
        assert "错误信息" in summary or "错误文本" in summary


class TestAdviceTemplates:
    """Tests for advice template completeness."""

    def test_all_reasons_have_templates(self):
        """Verify all ErrorReason enum values have advice templates."""
        for reason in ErrorReason:
            assert reason in _ADVICE_TEMPLATES, f"Missing template for {reason}"

    def test_template_structure(self):
        """Verify all templates have required fields."""
        required_fields = ["problem", "causes", "steps"]
        for reason, template in _ADVICE_TEMPLATES.items():
            for field in required_fields:
                assert field in template, f"Missing {field} in {reason} template"
            assert isinstance(template["causes"], list), f"causes not a list in {reason}"
            assert isinstance(template["steps"], list), f"steps not a list in {reason}"
            assert len(template["causes"]) > 0, f"Empty causes in {reason}"
            assert len(template["steps"]) > 0, f"Empty steps in {reason}"
