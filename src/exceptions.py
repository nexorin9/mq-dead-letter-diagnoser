"""自定义异常类"""


class DLQError(Exception):
    """DLQ 诊断引擎基础异常"""
    pass


class DLQConnectionError(DLQError):
    """连接死信队列失败"""
    pass


class MessageParseError(DLQError):
    """消息解析失败"""
    pass


class ConfigurationError(DLQError):
    """配置错误"""
    pass


class AdapterNotFoundError(DLQError):
    """未找到适配器"""
    pass