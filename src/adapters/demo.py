"""DemoAdapter - Mock 数据适配器，用于无需真实队列的演示场景"""
import json
from datetime import datetime
from pathlib import Path
from typing import List, Dict, Any

from .base import BaseAdapter
from ..engine.models import DeadLetterMessage


class DemoAdapter(BaseAdapter):
    """演示模式适配器，从本地 JSON 文件读取 mock 死信数据"""

    def __init__(self, data_path: str = None):
        """初始化 DemoAdapter

        Args:
            data_path: 可选的自定义 mock 数据文件路径
        """
        super().__init__()
        if data_path:
            self._data_path = Path(data_path)
        else:
            # 默认路径：项目根目录/data/mock_dead_letters.json
            self._data_path = Path(__file__).parent.parent.parent / "data" / "mock_dead_letters.json"
        self._messages: List[DeadLetterMessage] = []
        self._load_messages()

    def _load_messages(self) -> None:
        """从 JSON 文件加载 mock 消息"""
        if not self._data_path.exists():
            self._connected = False
            return

        try:
            with open(self._data_path, "r", encoding="utf-8") as f:
                data = json.load(f)

            items = data if isinstance(data, list) else data.get("messages", [])

            for item in items:
                try:
                    ts_str = item.get("timestamp", "")
                    if ts_str:
                        ts_str = ts_str.replace("Z", "+00:00")
                        timestamp = datetime.fromisoformat(ts_str)
                    else:
                        timestamp = datetime.now()

                    body = item.get("body", "")
                    if isinstance(body, str):
                        body = body.encode("utf-8")

                    msg = DeadLetterMessage(
                        message_id=item["message_id"],
                        timestamp=timestamp,
                        reason=item["reason"],
                        error_text=item["error_text"],
                        headers=item.get("headers", {}),
                        body=body,
                        source_queue=item.get("source_queue", ""),
                        partition=item.get("partition"),
                        offset=item.get("offset"),
                        extracted_details=item.get("extracted_details", {}),
                    )
                    self._messages.append(msg)
                except Exception:
                    continue

            self._connected = True
        except Exception:
            self._connected = False

    @property
    def adapter_name(self) -> str:
        """适配器名称"""
        return "demo"

    def read_messages(self, limit: int = 100) -> List[Dict[str, Any]]:
        """读取死信消息（返回字典列表，兼容原有逻辑）

        Args:
            limit: 最大读取消息数量

        Returns:
            消息列表
        """
        messages = self._messages[:limit]
        result = []
        for msg in messages:
            result.append({
                "message_id": msg.message_id,
                "timestamp": msg.timestamp.isoformat() if msg.timestamp else "",
                "reason": msg.reason,
                "error_text": msg.error_text,
                "headers": msg.headers,
                "body": msg.body,
                "source_queue": msg.source_queue,
                "partition": msg.partition,
                "offset": msg.offset,
                "extracted_details": msg.extracted_details,
            })
        return result

    def get_messages(self) -> List[DeadLetterMessage]:
        """获取 DeadLetterMessage 对象列表（供诊断引擎使用）

        Returns:
            DeadLetterMessage 列表
        """
        return self._messages

    def get_queue_info(self) -> Dict[str, Any]:
        """获取队列信息（demo 模式返回聚合信息）

        Returns:
            队列信息字典
        """
        from ..engine.aggregator import aggregate

        summary = aggregate(self._messages)
        return {
            "name": "demo-queue",
            "total_messages": summary.total,
            "by_reason": summary.by_reason,
            "by_queue": summary.by_queue,
            "source": "demo",
        }

    def close(self) -> None:
        """关闭连接（demo 模式无需操作）"""
        pass