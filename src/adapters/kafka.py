"""Kafka 适配器 - 读取 Kafka 死信主题消息"""
import logging
from typing import List, Dict, Any, Optional
from datetime import datetime

from kafka import KafkaConsumer
from kafka.errors import KafkaError, NoBrokersAvailable

from src.adapters.base import BaseAdapter
from src.exceptions import DLQConnectionError, MessageParseError
from src.logging_config import get_logger

logger = get_logger(__name__)


class KafkaAdapter(BaseAdapter):
    """Kafka 死信主题适配器"""

    def __init__(
        self,
        bootstrap_servers: str = "localhost:9092",
        topic: str = "DLQ",
        consumer_group: str = "dlq-diagnoser",
        auto_offset_reset: str = "earliest"
    ):
        """
        初始化 Kafka 适配器

        Args:
            bootstrap_servers: Kafka broker 地址
            topic: 死信主题名称
            consumer_group: 消费者组 ID
            auto_offset_reset: 消费起始位置（earliest / latest）
        """
        super().__init__()
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.consumer_group = consumer_group
        self.auto_offset_reset = auto_offset_reset
        self._consumer: Optional[KafkaConsumer] = None
        self._connect()

    def _connect(self) -> None:
        """建立 Kafka 连接"""
        try:
            self._consumer = KafkaConsumer(
                self.topic,
                bootstrap_servers=self.bootstrap_servers.split(","),
                group_id=self.consumer_group,
                auto_offset_reset=self.auto_offset_reset,
                enable_auto_commit=True,
                value_deserializer=lambda m: m,
                key_deserializer=lambda k: k.decode("utf-8") if k else None,
                consumer_timeout_ms=5000,  # 5秒超时，避免阻塞
                metadata_max_age_ms=30000,
            )
            self._connected = True
            logger.info(f"已连接到 Kafka (topic: {self.topic}, group: {self.consumer_group})")
        except NoBrokersAvailable as e:
            self._connected = False
            logger.error(f"Kafka 代理不可用: 请检查 KAFKA_BOOTSTRAP_SERVERS 是否正确配置，错误详情: {e}")
            raise DLQConnectionError(f"Kafka 代理不可用: {e}") from e
        except KafkaError as e:
            self._connected = False
            logger.error(f"Kafka 连接失败: {type(e).__name__}: {e}")
            raise DLQConnectionError(f"Kafka 连接失败: {e}") from e
        except Exception as e:
            self._connected = False
            logger.error(f"Kafka 连接时发生未知错误: {type(e).__name__}: {e}")
            raise DLQConnectionError(f"Kafka 连接失败: {e}") from e

    def reconnect(self, max_retries: int = 3) -> None:
        """
        重新连接（处理连接断开）

        Args:
            max_retries: 最大重试次数
        """
        self.close()
        for attempt in range(max_retries):
            try:
                logger.info(f"尝试重新连接 Kafka (尝试 {attempt + 1}/{max_retries})...")
                self._connect()
                return
            except DLQConnectionError as e:
                logger.warning(f"重连失败: {e}")
                if attempt == max_retries - 1:
                    raise
        self._connected = False

    def read_messages(self, limit: int = 100) -> List[Dict[str, Any]]:
        """
        读取死信主题消息

        Args:
            limit: 最大读取消息数量

        Returns:
            消息列表，每条消息包含 body、headers、offset、partition 等字段
        """
        if not self._connected or self._consumer is None:
            self.reconnect()

        messages = []
        try:
            for i, message in enumerate(self._consumer):
                if i >= limit:
                    break

                msg = self._parse_message(message)
                messages.append(msg)

        except StopIteration:
            # 消费者超时，正常结束
            logger.debug("Kafka 消费者已消费到最新消息")
        except KafkaError as e:
            raise MessageParseError(f"读取消息失败: {e}") from e

        logger.info(f"从 Kafka DLQ 读取了 {len(messages)} 条消息")
        return messages

    def _parse_message(self, message) -> Dict[str, Any]:
        """
        解析 Kafka 消息

        Args:
            message: Kafka 消息对象

        Returns:
            解析后的消息字典
        """
        try:
            body_bytes = message.value
            try:
                body_str = body_bytes.decode("utf-8") if body_bytes else ""
            except UnicodeDecodeError:
                body_str = body_bytes.decode("latin-1", errors="replace")

        except Exception as e:
            raise MessageParseError(f"消息体解析失败: {e}") from e

        # 解析 headers
        headers = {}
        if message.headers:
            for key, value in message.headers:
                # 解码 header key（bytes -> str）
                try:
                    key_str = key.decode("utf-8") if isinstance(key, bytes) else str(key)
                except UnicodeDecodeError:
                    key_str = str(key)
                try:
                    headers[key_str] = value.decode("utf-8") if isinstance(value, bytes) else value
                except UnicodeDecodeError:
                    headers[key_str] = str(value)

        # 处理 Kafka 特有元数据
        timestamp = None
        if message.timestamp > 0:
            timestamp = datetime.fromtimestamp(message.timestamp / 1000)

        # 尝试从 headers 中提取死信原因
        death_reason = headers.get("death_reason", headers.get("x-death-reason", "unknown"))
        source_topic = headers.get("source_topic", headers.get("original-topic", message.topic))

        return {
            "body": body_str,
            "headers": headers,
            "timestamp": timestamp or datetime.now(),
            "offset": message.offset,
            "partition": message.partition,
            "topic": message.topic,
            "key": message.key,
            "death_reason": death_reason,
            "source_topic": source_topic,
            "message_id": f"{message.topic}-{message.partition}-{message.offset}",
            "adapter": "kafka"
        }

    def get_topic_info(self) -> Dict[str, Any]:
        """
        获取主题信息

        Returns:
            包含主题名称、分区数、消费 lag 等信息的字典
        """
        if not self._connected or self._consumer is None:
            self.reconnect()

        try:
            # 获取主题元数据
            topic_metadata = self._consumer._client.cluster._get_topic_metadata(self.topic)
            if not topic_metadata:
                raise DLQConnectionError(f"主题 {self.topic} 不存在")

            partitions = topic_metadata[0].partitions
            partition_count = len(partitions)

            # 估算消费 lag（简单实现）
            end_offsets = {}
            for p in partitions:
                try:
                    end_offset = self._consumer._client.fetch_end_offset_metadata(
                        {self.topic: [p]}, timeout_ms=3000
                    )
                    end_offsets[p] = end_offset.get((self.topic, p), 0)
                except Exception:
                    end_offsets[p] = 0

            return {
                "topic_name": self.topic,
                "partition_count": partition_count,
                "consumer_group": self.consumer_group,
                "bootstrap_servers": self.bootstrap_servers,
                "adapter": "kafka"
            }
        except Exception as e:
            raise DLQConnectionError(f"获取主题信息失败: {e}") from e

    def get_queue_info(self) -> Dict[str, Any]:
        """兼容 BaseAdapter 接口，返回主题信息"""
        return self.get_topic_info()

    def close(self) -> None:
        """关闭连接，释放资源"""
        try:
            if self._consumer:
                self._consumer.close()
        except Exception as e:
            logger.warning(f"关闭 Kafka 消费者时出错: {e}")
        finally:
            self._connected = False
            self._consumer = None

    @property
    def adapter_name(self) -> str:
        """适配器名称"""
        return "kafka"