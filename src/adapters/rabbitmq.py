"""RabbitMQ 适配器 - 读取 RabbitMQ 死信队列消息"""
import logging
from typing import List, Dict, Any, Optional
from datetime import datetime

import pika
from pika.exceptions import AMQPConnectionError, AMQPChannelError

from src.adapters.base import BaseAdapter
from src.exceptions import DLQConnectionError, MessageParseError
from src.logging_config import get_logger

logger = get_logger(__name__)


class RabbitMQAdapter(BaseAdapter):
    """RabbitMQ 死信队列适配器"""

    def __init__(
        self,
        url: str = "amqp://guest:guest@localhost:5672/",
        dlq_name: str = "DLQ",
        virtual_host: str = "/"
    ):
        """
        初始化 RabbitMQ 适配器

        Args:
            url: RabbitMQ 连接 URL
            dlq_name: 死信队列名称
            virtual_host: 虚拟主机路径
        """
        super().__init__()
        self.url = url
        self.dlq_name = dlq_name
        self.virtual_host = virtual_host
        self._connection: Optional[pika.BlockingConnection] = None
        self._channel: Optional[pika.channel.Channel] = None
        self._connect()

    def _connect(self) -> None:
        """建立 RabbitMQ 连接"""
        try:
            parameters = pika.URLParameters(self.url)
            if self.virtual_host != "/":
                parameters.virtual_host = self.virtual_host

            self._connection = pika.BlockingConnection(parameters)
            self._channel = self._connection.channel()
            self._connected = True
            logger.info(f"已连接到 RabbitMQ (DLQ: {self.dlq_name})")
        except AMQPConnectionError as e:
            self._connected = False
            logger.error(f"RabbitMQ 连接失败: 请检查 RABBITMQ_URL 是否正确配置，错误详情: {e}")
            raise DLQConnectionError(f"RabbitMQ 连接失败: {e}") from e
        except Exception as e:
            self._connected = False
            logger.error(f"RabbitMQ 连接时发生未知错误: {type(e).__name__}: {e}")
            raise DLQConnectionError(f"RabbitMQ 连接失败: {e}") from e

    def reconnect(self, max_retries: int = 3) -> None:
        """
        重新连接（处理连接断开）

        Args:
            max_retries: 最大重试次数
        """
        self.close()
        for attempt in range(max_retries):
            try:
                logger.info(f"尝试重新连接 RabbitMQ (尝试 {attempt + 1}/{max_retries})...")
                self._connect()
                return
            except DLQConnectionError as e:
                logger.warning(f"重连失败: {e}")
                if attempt == max_retries - 1:
                    raise
        self._connected = False

    def read_messages(self, limit: int = 100) -> List[Dict[str, Any]]:
        """
        读取死信队列消息

        Args:
            limit: 最大读取消息数量

        Returns:
            消息列表，每条消息包含 body、headers、timestamp 等字段
        """
        if not self._connected or self._connection is None or self._connection.is_closed:
            self.reconnect()

        messages = []
        try:
            for _ in range(limit):
                method_frame, header_frame, body = self._channel.basic_get(
                    queue=self.dlq_name,
                    auto_ack=False
                )
                if method_frame is None:
                    break

                msg = self._parse_message(body, header_frame, method_frame)
                messages.append(msg)

                # 确认消息已处理
                self._channel.basic_ack(delivery_tag=method_frame.delivery_tag)

        except AMQPChannelError as e:
            raise MessageParseError(f"读取消息失败: {e}") from e

        logger.info(f"从 RabbitMQ DLQ 读取了 {len(messages)} 条消息")
        return messages

    def _parse_message(
        self,
        body: bytes,
        header_frame: Optional[pika.spec.BasicProperties],
        method_frame: Any
    ) -> Dict[str, Any]:
        """
        解析 RabbitMQ 消息

        Args:
            body: 消息体
            header_frame: 消息头属性
            method_frame: 方法帧

        Returns:
            解析后的消息字典
        """
        try:
            body_str = body.decode("utf-8") if body else ""
        except UnicodeDecodeError:
            body_str = body.decode("latin-1", errors="replace")

        headers = {}
        if header_frame and header_frame.headers:
            headers = dict(header_frame.headers)

        # 提取 x-death 信息
        x_death = headers.get("x-death", [])
        if isinstance(x_death, list) and len(x_death) > 0:
            first_death = x_death[0] if isinstance(x_death[0], dict) else {}
            headers["x-death"] = first_death

        # 提取 x-first-death-reason 和 x-first-death-queue
        headers["x-first-death-reason"] = headers.get("x-first-death-reason", "unknown")
        headers["x-first-death-queue"] = headers.get("x-first-death-queue", self.dlq_name)

        # 解析时间戳
        timestamp = None
        if header_frame and header_frame.timestamp:
            timestamp = datetime.fromtimestamp(header_frame.timestamp)
        elif "x-death" in headers and isinstance(headers["x-death"], dict):
            death_time = headers["x-death"].get("time")
            if death_time:
                if isinstance(death_time, datetime):
                    timestamp = death_time
                elif isinstance(death_time, (int, float)):
                    timestamp = datetime.fromtimestamp(death_time)

        return {
            "body": body_str,
            "headers": headers,
            "timestamp": timestamp or datetime.now(),
            "delivery_tag": method_frame.delivery_tag if method_frame else None,
            "message_id": header_frame.message_id if header_frame and header_frame.message_id else None,
            "source_queue": headers.get("x-first-death-queue", self.dlq_name),
            "adapter": "rabbitmq"
        }

    def get_queue_info(self) -> Dict[str, Any]:
        """
        获取队列信息

        Returns:
            包含队列名称、死信数量、消费量等信息的字典
        """
        if not self._connected or self._connection is None or self._connection.is_closed:
            self.reconnect()

        try:
            queue_state = self._channel.queue_declare(
                queue=self.dlq_name,
                passive=True  # 只查询，不创建
            )
            message_count = queue_state.method.message_count
            consumer_count = queue_state.method.consumer_count

            return {
                "queue_name": self.dlq_name,
                "message_count": message_count,
                "consumer_count": consumer_count,
                "adapter": "rabbitmq"
            }
        except AMQPChannelError as e:
            raise DLQConnectionError(f"获取队列信息失败: {e}") from e

    def close(self) -> None:
        """关闭连接，释放资源"""
        try:
            if self._channel and self._channel.is_open:
                self._channel.close()
            if self._connection and self._connection.is_open:
                self._connection.close()
        except Exception as e:
            logger.warning(f"关闭 RabbitMQ 连接时出错: {e}")
        finally:
            self._connected = False
            self._channel = None
            self._connection = None

    @property
    def adapter_name(self) -> str:
        """适配器名称"""
        return "rabbitmq"