"""统一日志配置模块"""
import logging
import sys
from typing import Optional


# 默认日志格式
DEFAULT_FORMAT = "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s"
DEFAULT_DATE_FORMAT = "%Y-%m-%d %H:%M:%S"

# 调试模式下的详细格式
DEBUG_FORMAT = "%(asctime)s | %(levelname)-8s | %(name)s:%(lineno)d | %(funcName)s | %(message)s"


def setup_logging(level: str = "INFO", debug: bool = False) -> None:
    """
    设置全局日志配置

    Args:
        level: 日志级别（DEBUG/INFO/WARNING/ERROR/CRITICAL）
        debug: 是否为调试模式（启用详细格式和更低的级别）
    """
    if debug:
        level = "DEBUG"

    log_level = getattr(logging, level.upper(), logging.INFO)

    # 选择日志格式
    if debug:
        log_format = DEBUG_FORMAT
    else:
        log_format = DEFAULT_FORMAT

    # 配置根日志记录器
    logging.basicConfig(
        level=log_level,
        format=log_format,
        datefmt=DEFAULT_DATE_FORMAT,
        stream=sys.stdout,
    )

    # 设置第三方库（如 pika、kafka）的日志级别，避免噪音
    logging.getLogger("pika").setLevel(logging.WARNING)
    logging.getLogger("kafka").setLevel(logging.WARNING)
    logging.getLogger("urllib3").setLevel(logging.WARNING)


def get_logger(name: str, level: Optional[str] = None) -> logging.Logger:
    """
    获取指定名称的日志记录器

    Args:
        name: 日志记录器名称（通常使用 __name__）
        level: 可选的日志级别覆盖

    Returns:
        配置好的日志记录器
    """
    logger = logging.getLogger(name)

    if level:
        log_level = getattr(logging, level.upper(), logging.INFO)
        logger.setLevel(log_level)

    return logger


def add_file_handler(
    logger: logging.Logger,
    filename: str,
    level: str = "DEBUG",
    max_bytes: int = 10 * 1024 * 1024,  # 10MB
    backup_count: int = 5,
) -> None:
    """
    为日志记录器添加文件处理器（支持日志轮转）

    Args:
        logger: 日志记录器
        filename: 日志文件路径
        level: 日志级别
        max_bytes: 单个日志文件最大大小
        backup_count: 保留的备份文件数量
    """
    from logging.handlers import RotatingFileHandler

    log_level = getattr(logging, level.upper(), logging.DEBUG)

    handler = RotatingFileHandler(
        filename,
        maxBytes=max_bytes,
        backupCount=backup_count,
        encoding="utf-8",
    )
    handler.setLevel(log_level)
    handler.setFormatter(logging.Formatter(DEFAULT_FORMAT, DEFAULT_DATE_FORMAT))

    logger.addHandler(handler)


def check_required_env_vars() -> tuple[bool, list]:
    """
    检查必要的环境变量是否已配置

    Returns:
        (is_configured, missing_vars): 是否已配置及缺失的环境变量列表
    """
    import os

    required_rabbitmq = ["RABBITMQ_URL"]
    required_kafka = ["KAFKA_BOOTSTRAP_SERVERS"]
    demo_var = ["DLQ_DEMO"]

    missing = []

    # 检查是否配置了 demo 模式
    if os.environ.get("DLQ_DEMO", "").lower() in ("true", "1", "yes"):
        return True, []

    # 检查 RabbitMQ 配置
    for var in required_rabbitmq:
        if not os.environ.get(var):
            missing.append(var)

    # 检查 Kafka 配置
    for var in required_kafka:
        if not os.environ.get(var):
            missing.append(var)

    # 如果至少有一种队列配置，就算通过
    has_rabbitmq = "RABBITMQ_URL" not in missing
    has_kafka = "KAFKA_BOOTSTRAP_SERVERS" not in missing

    if has_rabbitmq or has_kafka:
        return True, []

    return False, missing


def print_env_hint():
    """打印环境变量配置提示（当检测到未配置时）"""
    print("\n" + "=" * 60)
    print("[提示] 环境变量未配置或无可用队列连接")
    print("-" * 60)
    print("请设置以下环境变量之一：")
    print("  # RabbitMQ 配置")
    print("  export RABBITMQ_URL='amqp://user:pass@host:5672/'")
    print("  export RABBITMQ_DLQ_NAME='your-dlq-name'")
    print("")
    print("  # Kafka 配置")
    print("  export KAFKA_BOOTSTRAP_SERVERS='localhost:9092'")
    print("  export KAFKA_DLQ_TOPIC='your-dlq-topic'")
    print("")
    print("  # 或使用 demo 模式（无需真实队列）")
    print("  export DLQ_DEMO='true'")
    print("  mq-dlq show --demo")
    print("=" * 60 + "\n")