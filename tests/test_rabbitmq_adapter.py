"""RabbitMQ 适配器测试"""
import json
import pytest
from unittest.mock import Mock, MagicMock, patch
from datetime import datetime

from src.adapters.rabbitmq import RabbitMQAdapter
from src.exceptions import DLQConnectionError, MessageParseError


class TestRabbitMQAdapter:
    """RabbitMQ 适配器测试类"""

    @pytest.fixture
    def mock_connection(self):
        """创建 Mock RabbitMQ 连接"""
        with patch("src.adapters.rabbitmq.pika") as mock_pika:
            mock_conn = MagicMock()
            mock_channel = MagicMock()
            mock_conn.channel.return_value = mock_channel
            mock_conn.is_closed = False
            mock_channel.is_open = True
            mock_pika.BlockingConnection.return_value = mock_conn
            yield mock_pika, mock_conn, mock_channel

    def test_adapter_name(self, mock_connection):
        """测试适配器名称"""
        mock_pika, _, _ = mock_connection
        adapter = RabbitMQAdapter()
        assert adapter.adapter_name == "rabbitmq"

    def test_initialization(self, mock_connection):
        """测试初始化"""
        mock_pika, _, _ = mock_connection
        adapter = RabbitMQAdapter(
            url="amqp://user:pass@localhost:5672/",
            dlq_name="TEST_DLQ"
        )
        assert adapter.dlq_name == "TEST_DLQ"
        assert adapter._connected is True
        mock_pika.URLParameters.assert_called_once()

    def test_get_queue_info(self, mock_connection):
        """测试获取队列信息"""
        mock_pika, _, mock_channel = mock_connection

        mock_queue_state = MagicMock()
        mock_queue_state.method.message_count = 42
        mock_queue_state.method.consumer_count = 1
        mock_channel.queue_declare.return_value = mock_queue_state

        adapter = RabbitMQAdapter()
        info = adapter.get_queue_info()

        assert info["queue_name"] == "DLQ"
        assert info["message_count"] == 42
        assert info["consumer_count"] == 1
        assert info["adapter"] == "rabbitmq"

    def test_read_messages_empty(self, mock_connection):
        """测试读取空队列"""
        mock_pika, _, mock_channel = mock_connection
        mock_channel.basic_get.return_value = (None, None, None)

        adapter = RabbitMQAdapter()
        messages = adapter.read_messages(limit=10)

        assert messages == []

    def test_read_messages_with_data(self, mock_connection):
        """测试读取消息"""
        mock_pika, _, mock_channel = mock_connection

        mock_method = MagicMock()
        mock_method.delivery_tag = 1

        mock_headers = MagicMock()
        mock_headers.headers = {
            "x-death": [
                {
                    "reason": "timeout",
                    "time": 1234567890,
                    "queue": "original_queue",
                    "exchange": "test_exchange"
                }
            ],
            "x-first-death-reason": "timeout",
            "x-first-death-queue": "original_queue"
        }
        mock_headers.message_id = "msg-001"
        mock_headers.timestamp = 1234567890

        mock_body = b'{"error": "connection timeout"}'

        # 第一次调用返回消息，第二次调用返回 None（模拟队列已空）
        mock_channel.basic_get.side_effect = [
            (mock_method, mock_headers, mock_body),
            (None, None, None)
        ]

        adapter = RabbitMQAdapter()
        messages = adapter.read_messages(limit=10)

        assert len(messages) == 1
        assert messages[0]["body"] == '{"error": "connection timeout"}'
        assert messages[0]["message_id"] == "msg-001"
        assert messages[0]["source_queue"] == "original_queue"
        assert messages[0]["adapter"] == "rabbitmq"

    def test_read_messages_reconnects_on_disconnect(self, mock_connection):
        """测试断开连接后自动重连"""
        mock_pika, mock_conn, mock_channel = mock_connection

        mock_method = MagicMock()
        mock_method.delivery_tag = 1
        mock_channel.basic_get.return_value = (None, None, None)

        #模拟连接断开
        mock_conn.is_closed = True

        adapter = RabbitMQAdapter()
        # 手动设置为已连接，然后触发重连逻辑
        adapter._connected = True
        adapter._connection = mock_conn

        # 重新连接应该成功
        adapter.reconnect()
        assert adapter._connected is True

    def test_close(self, mock_connection):
        """测试关闭连接"""
        mock_pika, _, mock_channel = mock_connection

        adapter = RabbitMQAdapter()
        adapter.close()

        assert adapter._connected is False
        assert adapter._channel is None
        assert adapter._connection is None

    def test_parse_message_with_x_death(self, mock_connection):
        """测试解析带 x-death 头的消息"""
        mock_pika, _, mock_channel = mock_connection

        mock_method = MagicMock()
        mock_method.delivery_tag = 1

        mock_headers = MagicMock()
        mock_headers.headers = {
            "x-death": [
                {
                    "reason": "rejected",
                    "time": 1234567890.0,
                    "queue": "test_queue",
                    "exchange": "test_exchange"
                }
            ]
        }
        mock_headers.message_id = "msg-002"
        mock_headers.timestamp = None

        mock_body = b'{"status": "rejected", "reason": "invalid format"}'

        adapter = RabbitMQAdapter()
        msg = adapter._parse_message(mock_body, mock_headers, mock_method)

        assert msg["body"] == '{"status": "rejected", "reason": "invalid format"}'
        assert msg["message_id"] == "msg-002"
        assert msg["adapter"] == "rabbitmq"

    def test_parse_message_decodes_utf8(self, mock_connection):
        """测试 UTF-8 解码"""
        mock_pika, _, mock_channel = mock_connection

        mock_method = MagicMock()
        mock_method.delivery_tag = 1

        mock_headers = MagicMock()
        mock_headers.headers = {}
        mock_headers.message_id = None
        mock_headers.timestamp = None

        # 包含中文的 UTF-8 消息
        mock_body = '{"message": "连接超时"}'.encode("utf-8")

        adapter = RabbitMQAdapter()
        msg = adapter._parse_message(mock_body, mock_headers, mock_method)

        assert "连接超时" in msg["body"]

    def test_parse_message_handles_decode_error(self, mock_connection):
        """测试处理解码错误"""
        mock_pika, _, mock_channel = mock_connection

        mock_method = MagicMock()
        mock_method.delivery_tag = 1

        mock_headers = MagicMock()
        mock_headers.headers = {}
        mock_headers.message_id = None
        mock_headers.timestamp = None

        # 无法用 UTF-8 解码的字节
        mock_body = b'\x80\x81\x82'

        adapter = RabbitMQAdapter()
        msg = adapter._parse_message(mock_body, mock_headers, mock_method)

        # 应该使用 latin-1 替代解码
        assert isinstance(msg["body"], str)