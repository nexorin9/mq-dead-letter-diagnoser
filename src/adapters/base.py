"""BaseAdapter - 消息适配器抽象基类"""
from abc import ABC, abstractmethod
from typing import List, Dict, Any, Optional


class BaseAdapter(ABC):
    """消息队列适配器抽象基类"""

    @abstractmethod
    def read_messages(self, limit: int = 100) -> List[Dict[str, Any]]:
        """
        读取死信消息

        Args:
            limit: 最大读取消息数量

        Returns:
            消息列表，每条消息包含 body、headers、timestamp 等字段
        """
        pass

    @abstractmethod
    def get_queue_info(self) -> Dict[str, Any]:
        """
        获取队列信息

        Returns:
            包含队列名称、死信数量、消费量等信息的字典
        """
        pass

    @abstractmethod
    def close(self) -> None:
        """关闭连接，释放资源"""
        pass

    @property
    @abstractmethod
    def adapter_name(self) -> str:
        """适配器名称（rabbitmq / kafka / demo）"""
        pass

    @property
    def is_connected(self) -> bool:
        """连接状态"""
        return self._connected

    def __init__(self):
        self._connected = False