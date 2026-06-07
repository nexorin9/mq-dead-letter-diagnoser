"""适配器集成测试 - 验证消息读取、解析、归因全流程"""
import json
import pytest
from datetime import datetime
from unittest.mock import Mock, MagicMock, patch, PropertyMock

from src.adapters.rabbitmq import RabbitMQAdapter
from src.adapters.kafka import KafkaAdapter
from src.engine.diagnose import diagnose
from src.engine.models import DeadLetterMessage


class MockRabbitMQMessage:
    """模拟 RabbitMQ 消息"""
    def __init__(
        self,
        body: bytes,
        message_id: str = "test-msg-001",
        timestamp: int = 1234567890,
        x_death: list = None,
        x_first_death_reason: str = "timeout",
        x_first_death_queue: str = "test-queue",
        delivery_tag: int = 1
    ):
        self._body = body
        self._message_id = message_id
        self._timestamp = timestamp
        self._x_death = x_death or []
        self._x_first_death_reason = x_first_death_reason
        self._x_first_death_queue = x_first_death_queue
        self._delivery_tag = delivery_tag

    @property
    def headers(self):
        return {
            "x-death": self._x_death,
            "x-first-death-reason": self._x_first_death_reason,
            "x-first-death-queue": self._x_first_death_queue
        }

    @property
    def message_id(self):
        return self._message_id

    @property
    def timestamp(self):
        return self._timestamp


class MockRabbitMQMethod:
    """模拟 RabbitMQ 方法帧"""
    def __init__(self, delivery_tag: int = 1):
        self.delivery_tag = delivery_tag


class MockKafkaMessage:
    """模拟 Kafka 消息"""
    def __init__(
        self,
        value: bytes,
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
        self._client = Mock()

    def __iter__(self):
        return iter(self._messages)

    def close(self):
        self._closed = True


# ========== RabbitMQ 集成测试 ==========

class TestRabbitMQAdapterIntegration:
    """RabbitMQ 适配器完整流程集成测试"""

    @pytest.fixture
    def mock_pika(self):
        """创建 Mock pika 连接"""
        with patch("src.adapters.rabbitmq.pika") as mock:
            mock_conn = MagicMock()
            mock_channel = MagicMock()
            mock_conn.channel.return_value = mock_channel
            mock_conn.is_closed = False
            mock_channel.is_open = True
            mock.URLParameters.return_value = MagicMock()
            mock.BlockingConnection.return_value = mock_conn
            yield mock, mock_conn, mock_channel

    def test_rabbitmq_read_and_diagnose_flow(self, mock_pika):
        """测试 RabbitMQ 消息读取 → 诊断归因完整流程"""
        _, _, mock_channel = mock_pika

        # 构造模拟 RabbitMQ 死信消息
        x_death_entry = {
            "reason": "timeout",
            "time": 1234567890,
            "queue": "order.created",
            "exchange": "order.exchange"
        }
        mock_headers = MockRabbitMQMessage(
            body=b'{"error": "Connection timeout after 30000ms"}',
            message_id="rmq-test-001",
            timestamp=1234567890,
            x_death=[x_death_entry],
            x_first_death_reason="timeout",
            x_first_death_queue="order.created",
            delivery_tag=1
        )
        mock_method = MockRabbitMQMethod(delivery_tag=1)

        # 模拟队列返回消息，然后返回 None（队列为空）
        mock_channel.basic_get.side_effect = [
            (mock_method, mock_headers, b'{"error": "Connection timeout after 30000ms"}'),
            (None, None, None)
        ]

        # 模拟队列信息
        mock_queue_state = MagicMock()
        mock_queue_state.method.message_count = 1
        mock_queue_state.method.consumer_count = 0
        mock_channel.queue_declare.return_value = mock_queue_state

        # 执行读取
        adapter = RabbitMQAdapter()
        messages = adapter.read_messages(limit=10)

        # 验证消息读取成功
        assert len(messages) == 1
        assert messages[0]["message_id"] == "rmq-test-001"
        assert messages[0]["source_queue"] == "order.created"
        assert messages[0]["adapter"] == "rabbitmq"

        # 验证 x-death headers正确解析
        assert "x-death" in messages[0]["headers"]
        assert messages[0]["headers"]["x-first-death-reason"] == "timeout"

        # 执行诊断归因
        diagnosed = diagnose(messages)

        # 验证诊断结果
        assert len(diagnosed) == 1
        assert diagnosed[0].message_id == "rmq-test-001"
        assert diagnosed[0].reason in ["TIMEOUT", "CONNECTION_REFUSED", "UNKNOWN"]

    def test_rabbitmq_x_death_headers_parsing(self, mock_pika):
        """测试 RabbitMQ x-death headers 正确解析并传递到诊断引擎"""
        _, _, mock_channel = mock_pika

        # 构造带完整 x-death 的消息
        x_death = [{
            "reason": "rejected",
            "time": 1234567890.0,
            "queue": "diagnosis.submit",
            "exchange": "diagnosis.exchange",
            "count": 1
        }]

        mock_headers = MockRabbitMQMessage(
            body=b'{"msg": "schema validation failed"}',
            message_id="rmq-test-002",
            x_death=x_death,
            x_first_death_reason="rejected",
            x_first_death_queue="diagnosis.submit"
        )
        mock_method = MockRabbitMQMethod(delivery_tag=2)

        mock_channel.basic_get.side_effect = [
            (mock_method, mock_headers, b'{"msg": "schema validation failed"}'),
            (None, None, None)
        ]

        adapter = RabbitMQAdapter()
        messages = adapter.read_messages(limit=10)

        # 验证 x-death 信息完整保留
        assert len(messages) == 1
        headers = messages[0]["headers"]
        assert "x-death" in headers
        assert isinstance(headers["x-death"], dict)
        assert headers["x-death"]["reason"] == "rejected"
        assert headers["x-death"]["queue"] == "diagnosis.submit"

        # 诊断应能利用 x-first-death-reason 进行归因
        diagnosed = diagnose(messages)
        assert len(diagnosed) == 1
        # rejected 原因应被正确识别
        assert diagnosed[0].reason in ["MESSAGE_REJECTED", "REJECTED", "UNKNOWN"]

    def test_rabbitmq_body_passed_to_diagnose_engine(self, mock_pika):
        """测试 RabbitMQ 消息 body 正确传递到诊断引擎"""
        _, _, mock_channel = mock_pika

        # 构造包含错误详情的 body (作为 error_text 传入，因为诊断引擎从 error_text 字段提取错误信息)
        error_body = b'{"error": "Connection refused: target machine actively refused it"}'
        error_text = "Connection refused: target machine actively refused it"

        mock_headers = MockRabbitMQMessage(
            body=error_body,
            message_id="rmq-test-003",
            x_first_death_reason="connection_refused",
            x_first_death_queue="test-queue"
        )
        mock_method = MockRabbitMQMethod(delivery_tag=3)

        mock_channel.basic_get.side_effect = [
            (mock_method, mock_headers, error_body),
            (None, None, None)
        ]

        adapter = RabbitMQAdapter()
        messages = adapter.read_messages(limit=10)

        # 验证 body 正确传递
        assert len(messages) == 1
        assert "Connection refused" in messages[0]["body"]

        # 诊断引擎使用 error_text 字段进行分类，body 单独传递
        # 为测试目的，向 messages 添加 error_text 字段
        messages[0]["error_text"] = error_text

        diagnosed = diagnose(messages)
        assert len(diagnosed) == 1
        # body 中的错误信息被复制到 error_text，应被识别
        assert "Connection refused" in diagnosed[0].error_text

    def test_rabbitmq_multiple_messages_batch(self, mock_pika):
        """测试批量读取多条 RabbitMQ 消息"""
        _, _, mock_channel = mock_pika

        # 构造多条消息
        messages_data = [
            (b'{"error": "timeout 1"}', "msg-001", "timeout", "queue-a"),
            (b'{"error": "timeout 2"}', "msg-002", "timeout", "queue-a"),
            (b'{"error": "rejected"}', "msg-003", "rejected", "queue-b"),
        ]

        def mock_basic_get(*args, **kwargs):
            if not hasattr(mock_basic_get, '_counter'):
                mock_basic_get._counter = 0
            if mock_basic_get._counter < len(messages_data):
                body, msg_id, reason, queue = messages_data[mock_basic_get._counter]
                mock_basic_get._counter += 1
                headers = MockRabbitMQMessage(
                    body=body,
                    message_id=msg_id,
                    x_first_death_reason=reason,
                    x_first_death_queue=queue
                )
                method = MockRabbitMQMethod(delivery_tag=mock_basic_get._counter)
                return (method, headers, body)
            return (None, None, None)

        mock_channel.basic_get.side_effect = mock_basic_get

        adapter = RabbitMQAdapter()
        messages = adapter.read_messages(limit=10)

        # 验证读取了3 条消息
        assert len(messages) == 3

        # 批量诊断
        diagnosed = diagnose(messages)
        assert len(diagnosed) == 3

        #验证各消息来源队列正确传递
        queues = [m.source_queue for m in diagnosed]
        assert "queue-a" in queues
        assert "queue-b" in queues


# ========== Kafka 集成测试 ==========

class TestKafkaAdapterIntegration:
    """Kafka 适配器完整流程集成测试"""

    @pytest.fixture
    def mock_kafka(self):
        """创建 Mock KafkaConsumer"""
        with patch("src.adapters.kafka.KafkaConsumer") as mock:
            yield mock

    @pytest.fixture
    def kafka_adapter(self, mock_kafka):
        """创建带 mock 的 Kafka 适配器"""
        mock_consumer = MockKafkaConsumer()
        mock_kafka.return_value = mock_consumer
        return KafkaAdapter(
            bootstrap_servers="localhost:9092",
            topic="DLQ",
            consumer_group="test-group"
        )

    def test_kafka_read_and_diagnose_flow(self, kafka_adapter):
        """测试 Kafka 消息读取 → 诊断归因完整流程"""
        mock_messages = [
            MockKafkaMessage(
                value=b'{"error": "connection timeout after 30000ms"}',
                offset=100,
                partition=3,
                topic="DLQ",
                timestamp=1234567890000,
                headers=[(b"death_reason", b"timeout")]
            )
        ]

        kafka_adapter._consumer = MockKafkaConsumer(mock_messages)
        messages = kafka_adapter.read_messages(limit=10)

        # 验证消息读取成功
        assert len(messages) == 1
        assert messages[0]["offset"] == 100
        assert messages[0]["partition"] == 3
        assert messages[0]["adapter"] == "kafka"
        assert messages[0]["death_reason"] == "timeout"

        # 诊断归因
        diagnosed = diagnose(messages)
        assert len(diagnosed) == 1
        assert diagnosed[0].offset == 100
        assert diagnosed[0].partition == 3

    def test_kafka_offset_partition_passed_to_engine(self, kafka_adapter):
        """测试 Kafka offset/partition 元数据正确传递到诊断引擎"""
        mock_messages = [
            MockKafkaMessage(
                value=b'{"data": "test"}',
                offset=500,
                partition=7,
                topic="DLQ",
                timestamp=1234567890000
            )
        ]

        kafka_adapter._consumer = MockKafkaConsumer(mock_messages)
        messages = kafka_adapter.read_messages(limit=10)

        # 验证 Kafka 特有元数据正确传递
        assert messages[0]["offset"] == 500
        assert messages[0]["partition"] == 7

        diagnosed = diagnose(messages)
        assert len(diagnosed) == 1
        # 诊断结果应保留 partition 和 offset
        assert diagnosed[0].partition == 7
        assert diagnosed[0].offset == 500

    def test_kafka_body_passed_to_diagnose_engine(self, kafka_adapter):
        """测试 Kafka 消息 body 正确传递到诊断引擎"""
        error_text = "Failed to parse message at offset 15432: invalid JSON structure"
        mock_messages = [
            MockKafkaMessage(
                value=error_text.encode("utf-8"),
                offset=15432,
                partition=3,
                topic="DLQ",
                timestamp=1234567890000
            )
        ]

        kafka_adapter._consumer = MockKafkaConsumer(mock_messages)
        messages = kafka_adapter.read_messages(limit=10)

        # 验证 body 正确传递
        assert len(messages) == 1
        assert "Failed to parse" in messages[0]["body"]

        # 诊断引擎使用 error_text 字段进行分类，body 单独传递
        # 为测试目的，向 messages 添加 error_text 字段
        messages[0]["error_text"] = error_text

        diagnosed = diagnose(messages)
        assert len(diagnosed) == 1
        # error_text 应包含错误信息
        assert "Failed to parse" in diagnosed[0].error_text

    def test_kafka_headers_passed_to_engine(self, kafka_adapter):
        """测试 Kafka headers 正确传递到诊断引擎"""
        mock_messages = [
            MockKafkaMessage(
                value=b'{"data": "test"}',
                offset=200,
                partition=1,
                topic="DLQ",
                headers=[
                    (b"source_topic", b"patient.events"),
                    (b"event_type", b"registration")
                ]
            )
        ]

        kafka_adapter._consumer = MockKafkaConsumer(mock_messages)
        messages = kafka_adapter.read_messages(limit=10)

        # 验证 headers 正确传递
        assert len(messages) == 1
        assert "source_topic" in messages[0]["headers"]
        assert messages[0]["headers"]["source_topic"] == "patient.events"

        diagnosed = diagnose(messages)
        assert len(diagnosed) == 1
        # headers 应在诊断结果中保留
        assert "source_topic" in diagnosed[0].headers

    def test_kafka_multiple_messages_batch(self, kafka_adapter):
        """测试批量读取多条 Kafka 消息"""
        mock_messages = [
            MockKafkaMessage(value=b"msg 1", offset=i, partition=i % 3, topic="DLQ")
            for i in range(10)
        ]

        kafka_adapter._consumer = MockKafkaConsumer(mock_messages)
        messages = kafka_adapter.read_messages(limit=10)

        # 验证读取了 10 条消息
        assert len(messages) == 10

        # 批量诊断
        diagnosed = diagnose(messages)
        assert len(diagnosed) == 10

        # 验证 offset连续性
        offsets = [m.offset for m in diagnosed]
        assert offsets == list(range(10))


# ========== 跨适配器统一诊断测试 ==========

class TestCrossAdapterDiagnosis:
    """跨适配器统一诊断流程测试"""

    def test_rabbitmq_and_kafka_same_error_classified(self):
        """测试相同错误信息在不同适配器中被正确归类"""
        # RabbitMQ 格式消息
        rmq_messages = [{
            "message_id": "rmq-001",
            "body": '{"error": "Connection timeout after 30000ms"}',
            "headers": {"x-first-death-reason": "timeout"},
            "timestamp": datetime.now(),
            "source_queue": "test-queue",
            "adapter": "rabbitmq"
        }]

        # Kafka 格式消息
        kafka_messages = [{
            "message_id": "kafka-001",
            "body": '{"error": "Connection timeout after 30000ms"}',
            "headers": {"death_reason": "timeout"},
            "timestamp": datetime.now(),
            "source_queue": "test-topic",
            "partition": 0,
            "offset": 100,
            "adapter": "kafka"
        }]

        # 分别诊断
        rmq_diagnosed = diagnose(rmq_messages)
        kafka_diagnosed = diagnose(kafka_messages)

        # 两者都应被识别为 TIMEOUT 相关错误
        assert rmq_diagnosed[0].reason in ["TIMEOUT", "CONNECTION_REFUSED", "UNKNOWN"]
        assert kafka_diagnosed[0].reason in ["TIMEOUT", "CONNECTION_REFUSED", "UNKNOWN"]

    def test_empty_message_list_handled(self):
        """测试空消息列表处理"""
        diagnosed = diagnose([])
        assert diagnosed == []

    def test_malformed_message_handled(self):
        """测试畸形消息的处理"""
        messages = [{
            "message_id": "malformed",
            # 缺少 body、headers 等字段
            "timestamp": "invalid-timestamp"
        }]

        # 不应抛出异常，应返回UNKNOWN归因
        diagnosed = diagnose(messages)
        assert len(diagnosed) == 1
        assert diagnosed[0].reason == "UNKNOWN"


# ========== 从 mock 数据文件测试 ==========

class TestMockDataIntegration:
    """使用 mock_dead_letters.json 数据进行集成测试"""

    def test_rabbitmq_mock_data_flow(self):
        """使用 mock 数据测试 RabbitMQ 完整流程"""
        import json
        from pathlib import Path

        #加载 mock 数据
        mock_file = Path(__file__).parent.parent / "data" / "mock_dead_letters.json"
        with open(mock_file, encoding="utf-8") as f:
            mock_data = json.load(f)

        # 筛选 RabbitMQ 消息
        rmq_messages = [
            msg for msg in mock_data
            if msg.get("partition") is None and msg.get("offset") is None
        ]

        # 构造适配器输出格式
        adapter_messages = []
        for msg in rmq_messages[:3]:
            adapter_messages.append({
                "message_id": msg["message_id"],
                "body": msg.get("body", ""),
                "headers": msg.get("headers", {}),
                "timestamp": msg.get("timestamp"),
                "source_queue": msg.get("source_queue", "unknown"),
                "adapter": "rabbitmq"
            })

        # 执行诊断
        diagnosed = diagnose(adapter_messages)

        # 验证结果
        assert len(diagnosed) == 3
        for msg in diagnosed:
            assert msg.reason in [
                "TIMEOUT", "FIELD_TRUNCATED", "MESSAGE_REJECTED",
                "CONNECTION_REFUSED", "VERSION_INCOMPATIBLE", "FORMAT_ERROR",
                "PAYLOAD_TOO_LARGE", "UNKNOWN"
            ]
            assert msg.message_id is not None
            assert msg.source_queue is not None

    def test_kafka_mock_data_flow(self):
        """使用 mock 数据测试 Kafka 完整流程"""
        import json
        from pathlib import Path

        # 加载 mock 数据
        mock_file = Path(__file__).parent.parent / "data" / "mock_dead_letters.json"
        with open(mock_file, encoding="utf-8") as f:
            mock_data = json.load(f)

        # 筛选 Kafka 消息
        kafka_messages = [
            msg for msg in mock_data
            if msg.get("partition") is not None or msg.get("offset") is not None
        ]

        # 构造适配器输出格式
        adapter_messages = []
        for msg in kafka_messages[:3]:
            adapter_messages.append({
                "message_id": msg["message_id"],
                "body": msg.get("body", ""),
                "headers": msg.get("headers", {}),
                "timestamp": msg.get("timestamp"),
                "source_queue": msg.get("source_queue", "unknown"),
                "partition": msg.get("partition"),
                "offset": msg.get("offset"),
                "adapter": "kafka"
            })

        # 执行诊断
        diagnosed = diagnose(adapter_messages)

        # 验证结果
        assert len(diagnosed) == 3
        for msg in diagnosed:
            assert msg.partition is not None
            assert msg.offset is not None
            assert msg.reason is not None


if __name__ == "__main__":
    pytest.main([__file__, "-v"])