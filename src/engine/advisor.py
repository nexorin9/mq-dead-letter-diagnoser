"""Diagnostic advisor for dead letter messages.

Generates structured troubleshooting advice based on error reason classification.
"""

from typing import Dict, Any

from .reasons import ErrorReason


# Advice templates for each error reason
# Format: problem description, possible causes, troubleshooting steps, reference commands
_ADVICE_TEMPLATES: Dict[ErrorReason, Dict[str, Any]] = {
    ErrorReason.TIMEOUT: {
        "problem": "消息因超时未被消费",
        "causes": [
            "下游消费者处理速度慢于消息产生速度",
            "消费者进程挂起或处于阻塞状态",
            "消息本身处理逻辑耗时过长（如复杂查询）",
            "消费者连接异常未及时重连",
        ],
        "steps": [
            "检查消费者进程状态是否存活（ps aux | grep consumer）",
            "查看消费者日志确认是否有慢查询或阻塞操作",
            "确认消费者机器 CPU/内存/磁盘 IO 是否正常",
            "检查网络连通性（telnet <host> <port>）",
            "考虑增大 TTL 或在消费者端启用 prefetch 限流",
        ],
        "commands": [
            "rabbitmqctl list_queues name messages consumers",
            "rabbitmqctl list_consumers",
            "netstat -anp | grep <port>",
        ],
    },
    ErrorReason.FIELD_TRUNCATED: {
        "problem": "消息字段超长被截断或队列满了被丢弃",
        "causes": [
            "队列配置了 max-length 策略，旧消息被丢弃",
            "消息体中某个字段超过消费端定义的长度限制",
            "数据库字段长度定义与消息体不匹配",
            "消息序列化时未做长度校验",
        ],
        "steps": [
            "检查队列的 max-length 策略配置",
            "确认生产端字段长度是否合规",
            "对比消费端 schema 定义与实际消息体结构",
            "检查数据库对应字段的实际长度定义",
            "确认消息体是否有截断前的原始内容可追溯",
        ],
        "commands": [
            "rabbitmqctl list_queues name max_length messages",
            "rabbitmqctl set_policy -p <vhost> max-length <queue>",
        ],
    },
    ErrorReason.MESSAGE_REJECTED: {
        "problem": "消息被消费者显式拒绝（NACK）",
        "causes": [
            "消息格式不符合消费端契约或 schema 定义",
            "业务校验失败（如订单已取消、商品下架等）",
            "消息内容触发消费端异常（如空指针、参数错误）",
            "重复消息被幂等校验拒绝",
        ],
        "steps": [
            "查看消费端拒绝日志，确认具体拒绝原因",
            "对比消息体格式与消费端期望的 schema 是否一致",
            "检查业务规则（如订单状态、商品状态）是否满足",
            "确认是否为重复消息被幂等拦截",
            "检查消费端代码对消息字段的校验逻辑",
        ],
        "commands": [
            "rabbitmqctl trace_on",
            "rabbitmqctl list_queues name messages",
        ],
    },
    ErrorReason.CONNECTION_REFUSED: {
        "problem": "连接被拒或无法连接到下游服务",
        "causes": [
            "下游服务未启动或端口未监听",
            "防火墙规则阻断了连接",
            "服务地址或端口配置错误",
            "下游服务达到最大连接数拒绝新连接",
            "网络分区或 DNS 解析失败",
        ],
        "steps": [
            "确认目标服务进程是否存活（systemctl status <service>）",
            "检查端口监听状态（netstat -tlnp | grep <port>）",
            "验证网络连通性（telnet <host> <port>、ping）",
            "检查防火墙规则（iptables -L、ufw status）",
            "确认连接数是否达到上限（ulimit -n）",
            "检查 DNS 解析是否正常",
        ],
        "commands": [
            "telnet <host> <port>",
            "netstat -tlnp | grep <port>",
            "ss -s",
            "cat /etc/hosts",
        ],
    },
    ErrorReason.VERSION_INCOMPATIBLE: {
        "problem": "消息格式版本与消费端不兼容",
        "causes": [
            "生产端升级了新版本消息格式，消费端未同步升级",
            "消费端使用旧版 schema 解析新版消息",
            "多语言/多版本消费者共池但版本不一致",
            "消息体内嵌版本字段与外层版本不一致",
        ],
        "steps": [
            "确认生产端和消费端的消息格式版本",
            "检查消费端代码是否使用了旧版 schema 解析",
            "查看消息体中的 version 字段或 schema 版本标识",
            "确认是否是多版本消费者混合部署",
            "必要时制定灰度升级方案，避免版本断层",
        ],
        "commands": [
            "对比生产端和消费端 schema 版本",
            "kafka-consumer-groups --describe --group <group>",
        ],
    },
    ErrorReason.FORMAT_ERROR: {
        "problem": "消息体格式错误或无法解析",
        "causes": [
            "序列化/反序列化格式不匹配（如 JSON vs Protobuf）",
            "消息体编码错误（如 UTF-8 包含非法字符）",
            "JSON/XML 结构不完整或字段类型错误",
            "生产端序列化代码异常生成了畸形消息",
        ],
        "steps": [
            "确认生产端和消费端使用的序列化方式是否一致",
            "检查消息体的编码是否为预期格式（UTF-8、GBK）",
            "人工解析消息体验证 JSON/XML 结构是否合法",
            "检查生产端序列化代码是否有异常处理漏斗",
            "尝试用同样编码的测试数据验证消费端解析逻辑",
        ],
        "commands": [
            "cat <message_body> | python -m json.tool",
            "file <message_file>",
            "xxd <message_file>",
        ],
    },
    ErrorReason.UNKNOWN: {
        "problem": "无法确定具体原因",
        "causes": [
            "错误文本不包含常见模式，未被规则匹配",
            "死信队列配置异常或使用了非标准扩展",
            "系统内部异常产生的特殊错误码",
            "跨系统集成中未知的新问题",
        ],
        "steps": [
            "查看完整的错误文本和 headers 信息",
            "检查消息原始 body 内容是否可解析",
            "联系平台支持或查看系统变更日志",
            "在测试环境复现该消息处理流程",
            "检查是否是新上线功能引入的问题",
        ],
        "commands": [
            "查看完整错误日志",
            "联系平台支持团队",
        ],
    },
    ErrorReason.PAYLOAD_TOO_LARGE: {
        "problem": "消息体大小超过限制",
        "causes": [
            "消息体本身超过了队列或消费者的 size limit",
            "批量消息未做分片，单条消息过大",
            "附件或大字段内容内嵌到消息体中",
            "消息头（headers）过大也触发了限制",
        ],
        "steps": [
            "检查消息体实际大小（字节数）",
            "确认队列和消费者的 max body size 配置",
            "考虑压缩消息体或拆分大消息为多条",
            "检查是否可以将附件等大字段移至对象存储",
            "确认 headers 是否过大，必要时精简",
        ],
        "commands": [
            "rabbitmqctl set_policy max-body-size <queue> <max_bytes>",
            "wc -c <message_file>",
        ],
    },
    ErrorReason.SERIALIZATION_ERROR: {
        "problem": "序列化或反序列化失败",
        "causes": [
            "生产端和消费端序列化库版本不兼容",
            "消息体包含不可序列化的对象（如循环引用）",
            "编码问题导致序列化后的数据损坏",
            "使用了不同序列化库（如 Jackson vs Fastjson）",
        ],
        "steps": [
            "确认生产端和消费端使用的序列化库及版本",
            "在本地测试序列化/反序列化往返是否正常",
            "检查消息体内容是否有特殊字符导致编码问题",
            "确认序列化时是否使用了正确的编码格式",
            "尝试用同一条消息在测试环境复现",
        ],
        "commands": [
            "单独测试序列化逻辑",
            "对比生产端和消费端序列化库版本",
        ],
    },
}


def get_advice(reason: ErrorReason, details: Dict[str, Any]) -> str:
    """Generate structured troubleshooting advice for an error reason.

    Args:
        reason: The classified error reason
        details: Extracted details dictionary from classifier

    Returns:
        Formatted multi-line advice string with problem description,
        possible causes, troubleshooting steps, and reference commands.
    """
    template = _ADVICE_TEMPLATES.get(reason, _ADVICE_TEMPLATES[ErrorReason.UNKNOWN])

    lines = []

    # Problem description
    lines.append(f"[问题] {template['problem']}")

    # Dynamic details from extracted data
    if details.get("timeout_duration"):
        lines.append(f"[详情] 检测到超时时间: {details['timeout_duration']}ms")
    if details.get("truncated_field"):
        lines.append(f"[详情] 检测到截断字段: {details['truncated_field']}")
    if details.get("version"):
        lines.append(f"[详情] 检测到版本号: {details['version']}")
    if details.get("referenced_queue"):
        lines.append(f"[详情] 涉及队列: {details['referenced_queue']}")

    # Possible causes
    lines.append("")
    lines.append("[可能原因]")
    for i, cause in enumerate(template["causes"], 1):
        lines.append(f"  {i}. {cause}")

    # Troubleshooting steps
    lines.append("")
    lines.append("[排查步骤]")
    for i, step in enumerate(template["steps"], 1):
        lines.append(f"  {i}. {step}")

    # Reference commands
    if template["commands"]:
        lines.append("")
        lines.append("[参考命令]")
        for cmd in template["commands"]:
            lines.append(f"  $ {cmd}")

    return "\n".join(lines)


def get_advice_summary(reason: ErrorReason) -> str:
    """Get a one-line summary of advice for an error reason.

    Args:
        reason: The classified error reason

    Returns:
        One-line summary string.
    """
    summaries = {
        ErrorReason.TIMEOUT: "检查消费者存活状态和处理耗时",
        ErrorReason.FIELD_TRUNCATED: "检查 max-length 策略和字段长度限制",
        ErrorReason.MESSAGE_REJECTED: "查看消费端拒绝原因和业务校验逻辑",
        ErrorReason.CONNECTION_REFUSED: "检查网络连通性和下游服务健康状态",
        ErrorReason.VERSION_INCOMPATIBLE: "确认生产端和消费端 schema 版本一致性",
        ErrorReason.FORMAT_ERROR: "检查消息体格式和序列化/反序列化逻辑",
        ErrorReason.UNKNOWN: "查看完整错误文本和 headers，联系平台支持",
        ErrorReason.PAYLOAD_TOO_LARGE: "检查消息体大小，考虑压缩或分片",
        ErrorReason.SERIALIZATION_ERROR: "验证序列化库版本和往返测试",
    }
    return summaries.get(reason, "查看完整错误信息进行排查")