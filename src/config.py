"""配置加载模块 - 支持环境变量 + YAML 配置文件"""
import os
import logging
from pathlib import Path
from typing import Optional, Dict, Any

import yaml

from src.exceptions import ConfigurationError

logger = logging.getLogger(__name__)

DEFAULT_CONFIG_PATHS = [
    "config.yaml",
    "config.yml",
    os.path.join("data", "config.yaml"),
    os.path.join("data", "config.yml"),
]


def _get_env(key: str, default: str = "") -> str:
    """获取环境变量值"""
    return os.environ.get(key, default)


def _load_yaml_config(config_path: Optional[str]) -> Dict[str, Any]:
    """从 YAML 文件加载配置"""
    if config_path is None:
        for path in DEFAULT_CONFIG_PATHS:
            if Path(path).exists():
                config_path = path
                break

    if config_path and Path(config_path).exists():
        with open(config_path, "r", encoding="utf-8") as f:
            return yaml.safe_load(f) or {}
    return {}


class Config:
    """配置管理类"""

    def __init__(self, config_path: Optional[str] = None):
        self.config_path = config_path
        self._yaml_config = _load_yaml_config(config_path)
        self._load_from_env()

    def _load_from_env(self):
        """从环境变量加载配置（优先级最高）"""
        # RabbitMQ 配置
        self.rabbitmq_url = _get_env(
            "RABBITMQ_URL",
            self._yaml_config.get("rabbitmq", {}).get("url", "amqp://guest:guest@localhost:5672/")
        )
        self.rabbitmq_dlq_name = _get_env(
            "RABBITMQ_DLQ_NAME",
            self._yaml_config.get("rabbitmq", {}).get("dlq_name", "DLQ")
        )

        # Kafka 配置
        self.kafka_bootstrap_servers = _get_env(
            "KAFKA_BOOTSTRAP_SERVERS",
            self._yaml_config.get("kafka", {}).get("bootstrap_servers", "localhost:9092")
        )
        self.kafka_topic = _get_env(
            "KAFKA_DLQ_TOPIC",
            self._yaml_config.get("kafka", {}).get("topic", "DLQ")
        )
        self.kafka_consumer_group = _get_env(
            "KAFKA_CONSUMER_GROUP",
            self._yaml_config.get("kafka", {}).get("consumer_group", "dlq-diagnoser")
        )

        # 诊断引擎配置
        self.batch_size = int(_get_env(
            "DLQ_BATCH_SIZE",
            str(self._yaml_config.get("diagnose", {}).get("batch_size", 100))
        ))
        self.severity_threshold = int(_get_env(
            "DLQ_SEVERITY_THRESHOLD",
            str(self._yaml_config.get("diagnose", {}).get("severity_threshold", 3))
        ))

        # 适配器类型
        self.adapter_type = _get_env(
            "DLQ_ADAPTER_TYPE",
            self._yaml_config.get("adapter", {}).get("type", "auto")
        ).lower()

        # Demo 模式
        self.demo_mode = _get_env("DLQ_DEMO", "false").lower() in ("true", "1", "yes")

        # 日志级别
        self.log_level = _get_env("DLQ_LOG_LEVEL", "INFO").upper()

    def get(self, key: str, default: Any = None) -> Any:
        """获取配置项"""
        return getattr(self, key, default)

    def __repr__(self) -> str:
        return (
            f"<Config adapter={self.adapter_type} "
            f"rabbitmq_url={'***' if self.rabbitmq_url else 'not set'} "
            f"kafka_bootstrap_servers={self.kafka_bootstrap_servers} "
            f"demo_mode={self.demo_mode}>"
        )


def load_config(config_path: Optional[str] = None) -> Config:
    """
    加载配置

    Args:
        config_path: YAML 配置文件路径

    Returns:
        Config 实例
    """
    try:
        return Config(config_path=config_path)
    except Exception as e:
        raise ConfigurationError(f"配置加载失败: {e}") from e