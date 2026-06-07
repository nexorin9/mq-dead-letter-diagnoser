"""Kafka 适配器测试"""
import pytest
from unittest.mock import Mock, patch, MagicMock
from datetime import datetime

from src.adapters.kafka import KafkaAdapter
from src.exceptions import DLQConnectionError


class MockKafkaMessage:
    """模拟 Kafka 消息"""
    def __init__(
        self,
        value: bytes = b"test message",
        offset: int = 0,
        partition: int = 0,
        topic: str = "DLQ",
        timestamp: int = 1234567890000,
        headers: list = None,
        key: str = None
    ):
        self.value = value
        self.offset = offset
        self.partition = partition
        self.topic = topic
        self.timestamp = timestamp
        self.headers = headers or []
        self.key = key


class MockKafkaConsumer:
    """模拟 KafkaConsumer"""
    def __init__(self, messages=None):
        self._messages = messages or []
        self._closed = False
        self._client = Mock()  # 添加 _client 属性用于测试

    def __iter__(self):
        return iter(self._messages)

    def close(self):
        self._closed = True


@pytest.fixture
def mock_kafka_consumer():
    """创建模拟 Kafka consumer"""
    with patch("src.adapters.kafka.KafkaConsumer") as mock_consumer_class:
        yield mock_consumer_class


@pytest.fixture
def kafka_adapter_with_mock(mock_kafka_consumer):
    """创建带 mock 的 Kafka 适配器"""
    mock_consumer = MockKafkaConsumer()
    mock_kafka_consumer.return_value = mock_consumer

    adapter = KafkaAdapter(
        bootstrap_servers="localhost:9092",
        topic="DLQ",
        consumer_group="test-group"
    )
    return adapter


class TestKafkaAdapterInit:
    """测试 KafkaAdapter 初始化"""

    def test_init_with_defaults(self, mock_kafka_consumer):
        """测试默认参数初始化"""
        adapter = KafkaAdapter()

        mock_kafka_consumer.assert_called_once()
        call_kwargs = mock_kafka_consumer.call_args[1]
        assert call_kwargs["bootstrap_servers"] == ["localhost:9092"]
        assert call_kwargs["group_id"] == "dlq-diagnoser"
        assert call_kwargs["auto_offset_reset"] == "earliest"

    def test_init_with_custom_params(self, mock_kafka_consumer):
        """测试自定义参数初始化"""
        adapter = KafkaAdapter(
            bootstrap_servers="kafka1:9092,kafka2:9092",
            topic="my-dlq",
            consumer_group="my-group",
            auto_offset_reset="latest"
        )

        call_args = mock_kafka_consumer.call_args
        # Topic is first positional argument
        assert call_args[0][0] == "my-dlq"
        call_kwargs = call_args[1]
        assert call_kwargs["bootstrap_servers"] == ["kafka1:9092", "kafka2:9092"]
        assert call_kwargs["group_id"] == "my-group"
        assert call_kwargs["auto_offset_reset"] == "latest"

    def test_connection_failure(self, mock_kafka_consumer):
        """测试连接失败处理"""
        from kafka.errors import NoBrokersAvailable
        mock_kafka_consumer.side_effect = NoBrokersAvailable("No brokers available")

        with pytest.raises(DLQConnectionError) as exc_info:
            KafkaAdapter()

        assert "Kafka 代理不可用" in str(exc_info.value)


class TestKafkaAdapterReadMessages:
    """测试消息读取"""

    def test_read_empty_messages(self, kafka_adapter_with_mock):
        """测试读取空队列"""
        adapter = kafka_adapter_with_mock
        adapter._consumer = MockKafkaConsumer([])

        messages = adapter.read_messages(limit=10)
        assert messages == []

    def test_read_messages_basic(self, kafka_adapter_with_mock):
        """测试基本消息读取"""
        mock_messages = [
            MockKafkaMessage(
                value=b"test message 1",
                offset=0,
                partition=0,
                timestamp=1234567890000
            ),
            MockKafkaMessage(
                value=b"test message 2",
                offset=1,
                partition=0,
                timestamp=1234567891000
            )
        ]
        adapter = kafka_adapter_with_mock
        adapter._consumer = MockKafkaConsumer(mock_messages)

        messages = adapter.read_messages(limit=10)
        assert len(messages) == 2
        assert messages[0]["body"] == "test message 1"
        assert messages[0]["offset"] == 0
        assert messages[0]["adapter"] == "kafka"
        assert messages[1]["body"] == "test message 2"
        assert messages[1]["offset"] == 1

    def test_read_messages_with_headers(self, kafka_adapter_with_mock):
        """测试带 headers 的消息读取"""
        mock_messages = [
            MockKafkaMessage(
                value=b"message with headers",
                offset=5,
                partition=1,
                headers=[(b"death_reason", b"timeout"), (b"source_topic", b"orders")]
            )
        ]
        adapter = kafka_adapter_with_mock
        adapter._consumer = MockKafkaConsumer(mock_messages)

        messages = adapter.read_messages(limit=10)
        assert len(messages) == 1
        assert messages[0]["headers"]["death_reason"] == "timeout"
        assert messages[0]["headers"]["source_topic"] == "orders"
        assert messages[0]["death_reason"] == "timeout"
        assert messages[0]["source_topic"] == "orders"

    def test_read_messages_limit(self, kafka_adapter_with_mock):
        """测试消息数量限制"""
        mock_messages = [
            MockKafkaMessage(offset=i) for i in range(20)
        ]
        adapter = kafka_adapter_with_mock
        adapter._consumer = MockKafkaConsumer(mock_messages)

        messages = adapter.read_messages(limit=5)
        assert len(messages) == 5

    def test_read_messages_with_key(self, kafka_adapter_with_mock):
        """测试带 key 的消息"""
        mock_messages = [
            MockKafkaMessage(
                value=b"keyed message",
                offset=0,
                key="message-key-123"
            )
        ]
        adapter = kafka_adapter_with_mock
        adapter._consumer = MockKafkaConsumer(mock_messages)

        messages = adapter.read_messages(limit=10)
        assert len(messages) == 1
        assert messages[0]["key"] == "message-key-123"

    def test_read_messages_non_utf8_body(self, kafka_adapter_with_mock):
        """测试非 UTF-8 编码消息体"""
        mock_messages = [
            MockKafkaMessage(
                value=b"\x80\x81\x82\x83",  # latin-1 编码
                offset=0
            )
        ]
        adapter = kafka_adapter_with_mock
        adapter._consumer = MockKafkaConsumer(mock_messages)

        messages = adapter.read_messages(limit=10)
        assert len(messages) == 1
        # 应该能处理解码错误
        assert isinstance(messages[0]["body"], str)


class TestKafkaAdapterTopicInfo:
    """测试主题信息获取"""

    def test_get_topic_info(self, kafka_adapter_with_mock):
        """测试获取主题信息"""
        adapter = kafka_adapter_with_mock

        # Mock cluster metadata
        with patch.object(adapter._consumer, '_client') as mock_client:
            mock_cluster = Mock()
            mock_partition = Mock()
            mock_partition.partition_id = 0

            mock_topic_metadata = [Mock(partitions=[mock_partition])]
            mock_client._get_topic_metadata.return_value = mock_topic_metadata

            with patch.object(mock_client, 'fetch_end_offset_metadata', return_value={(adapter.topic, 0): 100}):
                info = adapter.get_topic_info()
                assert info["topic_name"] == "DLQ"
                assert info["consumer_group"] == "test-group"
                assert info["adapter"] == "kafka"

    def test_get_queue_info_alias(self, kafka_adapter_with_mock):
        """测试 get_queue_info 是 get_topic_info 的别名"""
        adapter = kafka_adapter_with_mock
        with patch.object(adapter, 'get_topic_info') as mock_info:
            mock_info.return_value = {"topic_name": "DLQ"}
            result = adapter.get_queue_info()
            mock_info.assert_called_once()


class TestKafkaAdapterClose:
    """测试连接关闭"""

    def test_close_consumer(self, kafka_adapter_with_mock):
        """测试关闭消费者"""
        adapter = kafka_adapter_with_mock
        assert adapter._consumer is not None

        adapter.close()

        assert adapter._connected is False
        assert adapter._consumer is None


class TestKafkaAdapterReconnect:
    """测试重连机制"""

    def test_reconnect(self, mock_kafka_consumer):
        """测试重连功能"""
        adapter = KafkaAdapter()
        adapter._connected = False

        with patch.object(adapter, '_connect') as mock_connect:
            adapter.reconnect(max_retries=3)
            assert mock_connect.call_count == 1

    def test_reconnect_failure(self, mock_kafka_consumer):
        """测试重连失败"""
        from kafka.errors import NoBrokersAvailable

        adapter = KafkaAdapter()
        adapter._connected = False

        mock_kafka_consumer.side_effect = NoBrokersAvailable("Connection refused")

        with pytest.raises(DLQConnectionError):
            adapter.reconnect(max_retries=2)


class TestKafkaAdapterName:
    """测试适配器名称"""

    def test_adapter_name(self, kafka_adapter_with_mock):
        """测试 adapter_name 属性"""
        adapter = kafka_adapter_with_mock
        assert adapter.adapter_name == "kafka"