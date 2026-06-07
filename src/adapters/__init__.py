"""消息队列适配器层 - 支持 RabbitMQ / Kafka / Demo"""
from src.adapters.base import BaseAdapter
from src.adapters.rabbitmq import RabbitMQAdapter
from src.adapters.kafka import KafkaAdapter
from src.adapters.demo import DemoAdapter

__all__ = ["BaseAdapter", "RabbitMQAdapter", "KafkaAdapter", "DemoAdapter"]