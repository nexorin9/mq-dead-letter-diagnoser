"""CLI main entry point for mq-dead-letter-diagnoser."""

import json
import sys
import signal
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional, List, Dict, Any

import click
from rich.console import Console
from rich.table import Table
from rich.panel import Panel
from rich.text import Text
from rich.live import Live
from rich.layout import Layout
from rich.console import Console

from ..engine.models import DeadLetterMessage
from ..engine.reasons import ErrorReason
from ..engine.aggregator import aggregate, DiagnosisSummary
from ..engine.advisor import get_advice, get_advice_summary
from ..config import load_config
from ..logging_config import setup_logging, check_required_env_vars, print_env_hint


console = Console()

# Global config instance
_config = None


def get_config(config_path: str = None) -> "Config":
    """Get or create the global config instance."""
    global _config
    if _config is None:
        _config = load_config(config_path)
    return _config


def reset_config():
    """Reset the global config (useful for testing)."""
    global _config
    _config = None


def load_demo_data() -> List[DeadLetterMessage]:
    """Load demo/mock data from data/mock_dead_letters.json if it exists."""
    data_path = Path(__file__).parent.parent.parent / "data" / "mock_dead_letters.json"
    if not data_path.exists():
        return []

    with open(data_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    messages = []
    # Handle both list format and dict with "messages" key format
    items = data if isinstance(data, list) else data.get("messages", [])

    for item in items:
        try:
            ts_str = item.get("timestamp", "")
            if ts_str:
                # Handle 'Z' suffix (UTC timezone) by replacing with +00:00
                ts_str = ts_str.replace('Z', '+00:00')
                timestamp = datetime.fromisoformat(ts_str)
            else:
                timestamp = datetime.now()
            msg = DeadLetterMessage(
                message_id=item["message_id"],
                timestamp=timestamp,
                reason=item["reason"],
                error_text=item["error_text"],
                headers=item.get("headers", {}),
                body=item.get("body", "").encode("utf-8") if item.get("body") else None,
                source_queue=item.get("source_queue", ""),
                partition=item.get("partition"),
                offset=item.get("offset"),
                extracted_details=item.get("extracted_details", {}),
            )
            messages.append(msg)
        except Exception:
            continue

    return messages


def get_messages(demo: bool = False) -> List[DeadLetterMessage]:
    """Get messages either from demo data or from configured adapter."""
    if demo:
        return load_demo_data()

    # Check if required environment variables are configured
    is_configured, missing_vars = check_required_env_vars()
    if not is_configured:
        print_env_hint()
        console.print("[yellow]警告: 未配置真实队列连接，使用 demo 数据[/yellow]")

    # For non-demo mode, would need real adapter connection
    # For now, return demo data with warning
    return load_demo_data()


def severity_to_color(score: int) -> str:
    """Convert severity score (1-5) to color string."""
    colors = {1: "green", 2: "cyan", 3: "yellow", 4: "red", 5: "bold red"}
    return colors.get(score, "white")


def format_reason_count(reason: str, count: int) -> str:
    """Format reason count with emoji-style indicator."""
    if count > 50:
        return f"[bold red]{count}[/bold red]"
    elif count > 10:
        return f"[yellow]{count}[/yellow]"
    else:
        return f"[green]{count}[/green]"


@click.group()
@click.option("--config", "-c", "config_path", default=None, help="指定配置文件路径（YAML 格式）")
@click.option("--debug", is_flag=True, help="启用调试日志")
@click.version_option(version="1.0.0")
@click.pass_context
def cli(ctx, config_path, debug):
    """mq-dead-letter-diagnoser - 死信队列自动诊断工具

    用于读取 RabbitMQ/Kafka 死信消息，自动归因分析，输出诊断报告。
    """
    # Store config path in context
    ctx.ensure_object(dict)
    ctx.obj["config_path"] = config_path
    ctx.obj["debug"] = debug

    # Configure logging using unified setup
    setup_logging(debug=debug)

    # Load config
    get_config(config_path)


@cli.command()
@click.option("--demo", is_flag=True, help="使用 demo 数据（无需真实队列）")
@click.option("--limit", "-n", default=100, help="最大读取消息数")
def show(demo: bool, limit: int):
    """显示主面板：队列概览、死信数量、各类型分布、严重度"""
    console.print("\n[bold cyan]死信队列诊断面板[/bold cyan]")
    console.print(f"[dim]时间: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}[/dim]\n")

    messages = get_messages(demo)
    if not messages:
        console.print("[yellow]未找到死信消息（使用 --demo 查看示例数据）[/yellow]")
        return

    # Limit messages
    messages = messages[:limit]

    # Aggregate
    summary = aggregate(messages)

    # Create main table
    table = Table(title="队列概览", show_header=True, header_style="bold magenta")
    table.add_column("队列名称", style="cyan", min_width=25)
    table.add_column("总消息数", justify="right", style="bold")
    table.add_column("超时", justify="right", style="yellow")
    table.add_column("截断", justify="right", style="red")
    table.add_column("拒绝", justify="right", style="magenta")
    table.add_column("连接失败", justify="right", style="red")
    table.add_column("其他", justify="right", style="dim")
    table.add_column("严重度", justify="center")

    for queue, count in summary.queue_distribution():
        queue_reasons: Dict[str, int] = {}
        for msg in messages:
            if msg.source_queue == queue:
                queue_reasons[msg.reason] = queue_reasons.get(msg.reason, 0) + 1

        timeout_count = queue_reasons.get("TIMEOUT", 0)
        truncated_count = queue_reasons.get("FIELD_TRUNCATED", 0)
        rejected_count = queue_reasons.get("MESSAGE_REJECTED", 0)
        connfail_count = queue_reasons.get("CONNECTION_REFUSED", 0)
        other_count = count - timeout_count - truncated_count - rejected_count - connfail_count

        severity = summary.severity_scores.get(queue, 1)
        severity_str = f"[{severity_to_color(severity)}]{'★' * severity}[/{severity_to_color(severity)}]"

        table.add_row(
            queue or "unknown",
            str(count),
            format_reason_count("TIMEOUT", timeout_count),
            format_reason_count("FIELD_TRUNCATED", truncated_count),
            format_reason_count("MESSAGE_REJECTED", rejected_count),
            format_reason_count("CONNECTION_REFUSED", connfail_count),
            str(max(0, other_count)),
            severity_str,
        )

    console.print(table)
    console.print()

    # Reason distribution panel
    if summary.by_reason:
        reason_table = Table(title="原因分布", show_header=True, header_style="bold blue")
        reason_table.add_column("原因", style="white")
        reason_table.add_column("数量", justify="right", style="bold cyan")
        reason_table.add_column("占比", justify="right")

        for reason, count in summary.reason_distribution():
            pct = (count / summary.total * 100) if summary.total > 0 else 0
            reason_table.add_row(
                reason,
                str(count),
                f"{pct:.1f}%"
            )
        console.print(reason_table)

    console.print(f"\n[dim]共 {summary.total} 条死信消息[/dim]")


@cli.command()
@click.option("--demo", is_flag=True, help="使用 demo 数据")
def stats(demo: bool):
    """显示统计摘要"""
    messages = get_messages(demo)
    if not messages:
        console.print("[yellow]未找到死信消息[/yellow]")
        return

    summary = aggregate(messages)

    console.print("\n[bold cyan]死信队列统计摘要[/bold cyan]\n")

    # Overview panel
    overview_data = [
        ["总消息数", str(summary.total)],
        ["涉及队列数", str(len(summary.by_queue))],
        ["RabbitMQ 消息", str(summary.by_source.get("rabbitmq", 0))],
        ["Kafka 消息", str(summary.by_source.get("kafka", 0))],
    ]

    overview_table = Table(show_header=False, box=None)
    for label, value in overview_data:
        overview_table.add_row(f"[bold]{label}:[/bold]", value)

    console.print(Panel(overview_table, title="概览", border_style="cyan"))

    # Top queues by severity
    if summary.top_severity_queues():
        console.print("\n[bold]高严重度队列:[/bold]")
        for queue, score in summary.top_severity_queues(5):
            color = severity_to_color(score)
            console.print(f"  [{color}]{queue}[/{color}] → 严重度 {score}/5")

    # Reason breakdown
    console.print("\n[bold]原因分类:[/bold]")
    for reason, count in summary.reason_distribution():
        pct = (count / summary.total * 100) if summary.total > 0 else 0
        bar_len = int(pct / 5)
        bar = "█" * bar_len + "░" * (20 - bar_len)
        console.print(f"  [cyan]{reason:20}[/cyan] {count:4} {bar} {pct:.1f}%")




def render_message_detail(msg: "DeadLetterMessage") -> Panel:
    """Render a dead letter message as a Rich Panel.

    Args:
        msg: The dead letter message to render

    Returns:
        Rich Panel with full message details
    """
    content = Text()
    content.append("Message ID: ", style="bold")
    content.append(f"{msg.message_id}\n")
    content.append("时间: ", style="bold")
    content.append(f"{msg.timestamp.strftime('%Y-%m-%d %H:%M:%S')}\n")
    content.append("来源队列: ", style="bold")
    content.append(f"{msg.source_queue or 'unknown'}\n")
    content.append("归因原因: ", style="bold")
    content.append(f"{msg.reason}\n")

    if msg.is_kafka:
        content.append("Kafka 分区: ", style="bold")
        content.append(f"{msg.partition}, offset: {msg.offset}\n")

    # RabbitMQ x-death headers
    if msg.is_rabbitmq:
        x_death = msg.headers.get("x-death", {})
        if x_death:
            content.append("\n[bold]x-death 信息:[/bold]")
            if isinstance(x_death, dict):
                for key in ["reason", "time", "queue", "exchange"]:
                    val = x_death.get(key)
                    if val is not None:
                        label = {"reason": "原因", "time": "时间", "queue": "原队列", "exchange": "交换机"}.get(key, key)
                        content.append(f"\n  {label}: {val}")
            else:
                content.append("\n  (无法解析 x-death 结构)")

        first_reason = msg.headers.get("x-first-death-reason", "")
        first_queue = msg.headers.get("x-first-death-queue", "")
        if first_reason:
            content.append("\n[bold]首次死亡原因:[/bold] ")
            content.append(first_reason)
        if first_queue:
            content.append("\n[bold]首次死亡队列:[/bold] ")
            content.append(first_queue)

    content.append("\n[bold]错误文本:[/bold]\n")
    content.append(f"{msg.error_text[:300]}")

    if msg.extracted_details:
        content.append("\n\n[bold]提取的详细信息:[/bold]")
        for key, value in msg.extracted_details.items():
            content.append(f"\n  {key}: {value}")

    if msg.body:
        content.append("\n\n[bold]消息体预览 (前200字符):[/bold]\n")
        content.append(msg.body_text[:200])

    # Advice section
    try:
        reason_enum = ErrorReason.from_string(msg.reason)
    except (ValueError, AttributeError):
        reason_enum = ErrorReason.UNKNOWN
    advice = get_advice(reason_enum, msg.extracted_details)
    content.append("\n\n[bold]处置建议:[/bold]\n")
    for line in advice.split("\n"):
        content.append(f"{line}\n")

    return Panel(content, title=f"消息详情: {msg.message_id}", border_style="green")


@cli.command()
@click.argument("msg_id")
@click.option("--demo", is_flag=True, help="使用 demo 数据")
def inspect(msg_id: str, demo: bool):
    """显示单条死信的完整信息"""
    messages = get_messages(demo)

    # Find message by ID
    msg = None
    for m in messages:
        if m.message_id == msg_id or msg_id in m.message_id:
            msg = m
            break

    if not msg:
        console.print(f"[red]未找到消息: {msg_id}[/red]")
        return

    panel = render_message_detail(msg)
    console.print(panel)


def export_json(summary: "DiagnosisSummary", messages: List["DeadLetterMessage"], path: str) -> None:
    """Export diagnostic results as JSON format.

    Args:
        summary: DiagnosisSummary object with aggregated statistics
        messages: List of DeadLetterMessage objects
        path: Output file path
    """
    export_data = {
        "timestamp": datetime.now().isoformat(),
        "total": summary.total,
        "by_reason": summary.by_reason,
        "by_queue": summary.by_queue,
        "by_source": summary.by_source,
        "severity_scores": summary.severity_scores,
        "messages": [msg.to_dict() for msg in messages],
    }
    with open(path, "w", encoding="utf-8") as f:
        json.dump(export_data, f, ensure_ascii=False, indent=2)


def export_csv(messages: List["DeadLetterMessage"], path: str) -> None:
    """Export diagnostic results as CSV format.

    Args:
        messages: List of DeadLetterMessage objects
        path: Output file path
    """
    import csv
    with open(path, "w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([
            "message_id", "timestamp", "reason", "error_text",
            "source_queue", "partition", "offset", "body_preview",
            "is_kafka", "is_rabbitmq"
        ])
        for msg in messages:
            writer.writerow([
                msg.message_id,
                msg.timestamp.isoformat(),
                msg.reason,
                msg.error_text[:200] if msg.error_text else "",
                msg.source_queue or "",
                msg.partition if msg.partition is not None else "",
                msg.offset if msg.offset is not None else "",
                msg.body_text[:200] if msg.body_text else "",
                msg.is_kafka,
                msg.is_rabbitmq,
            ])


from datetime import datetime, timezone
from typing import Optional, List, Dict, Any, Callable


class MessageFilter:
    """Filter messages with AND/OR condition support.

    Supports combining multiple filter conditions with AND (default) or OR logic.
    """

    def __init__(self, mode: str = "AND"):
        """Initialize filter with combination mode.

        Args:
            mode: "AND" or "OR" - how to combine multiple filter conditions
        """
        self.mode = mode.upper()
        self._conditions: List[Callable[["DeadLetterMessage"], bool]] = []

    def add_condition(self, condition: Callable[["DeadLetterMessage"], bool]) -> "MessageFilter":
        """Add a filter condition.

        Args:
            condition: A callable that takes a DeadLetterMessage and returns bool

        Returns:
            self for chaining
        """
        self._conditions.append(condition)
        return self

    def by_reason(self, reason: str) -> "MessageFilter":
        """Filter by reason keyword (case-insensitive substring match).

        Args:
            reason: Reason substring to match

        Returns:
            self for chaining
        """
        reason_upper = reason.upper()
        self._conditions.append(
            lambda m: reason_upper in m.reason.upper()
        )
        return self

    def by_queue(self, queue: str) -> "MessageFilter":
        """Filter by queue name (case-insensitive substring match).

        Args:
            queue: Queue substring to match

        Returns:
            self for chaining
        """
        queue_lower = queue.lower()
        self._conditions.append(
            lambda m: queue_lower in (m.source_queue or "").lower()
        )
        return self

    def by_severity(self, severity: int, severity_scores: Dict[str, int]) -> "MessageFilter":
        """Filter by minimum severity score.

        Args:
            severity: Minimum severity score (1-5)
            severity_scores: Dict mapping queue names to severity scores

        Returns:
            self for chaining
        """
        self._conditions.append(
            lambda m: severity_scores.get(m.source_queue or "unknown", 1) >= severity
        )
        return self

    def by_keyword(self, keyword: str) -> "MessageFilter":
        """Filter by keyword in error_text or body (case-insensitive).

        Args:
            keyword: Keyword to search for

        Returns:
            self for chaining
        """
        keyword_lower = keyword.lower()
        self._conditions.append(
            lambda m: keyword_lower in m.error_text.lower() or keyword_lower in m.body_text.lower()
        )
        return self

    def by_time_range(self, since: Optional[datetime] = None, until: Optional[datetime] = None) -> "MessageFilter":
        """Filter by time range.

        Args:
            since: Filter messages after this time (inclusive)
            until: Filter messages before this time (inclusive)

        Returns:
            self for chaining
        """
        if since:
            self._conditions.append(lambda m: m.timestamp >= since)
        if until:
            self._conditions.append(lambda m: m.timestamp <= until)
        return self

    def apply(self, messages: List["DeadLetterMessage"]) -> List["DeadLetterMessage"]:
        """Apply all filter conditions to messages.

        Args:
            messages: List of messages to filter

        Returns:
            Filtered list of messages
        """
        if not self._conditions:
            return messages

        if self.mode == "OR":
            return [m for m in messages if any(cond(m) for cond in self._conditions)]
        else:  # AND mode
            return [m for m in messages if all(cond(m) for cond in self._conditions)]


def filter_messages(
    messages: List["DeadLetterMessage"],
    reason: Optional[str] = None,
    queue: Optional[str] = None,
    severity: Optional[int] = None,
    keyword: Optional[str] = None,
    since: Optional[datetime] = None,
    until: Optional[datetime] = None,
) -> List["DeadLetterMessage"]:
    """Filter messages by reason, queue, severity, keyword, or time range.

    Args:
        messages: List of DeadLetterMessage objects
        reason: Filter by reason keyword (case-insensitive substring match)
        queue: Filter by queue name (case-insensitive substring match)
        severity: Filter by minimum severity score
        keyword: Filter by keyword in error_text or body
        since: Filter messages after this time (inclusive)
        until: Filter messages before this time (inclusive)

    Returns:
        Filtered list of messages
    """
    filtered = messages

    if reason:
        reason_upper = reason.upper()
        filtered = [m for m in filtered if reason_upper in m.reason.upper()]

    if queue:
        queue_lower = queue.lower()
        filtered = [m for m in filtered if queue_lower in (m.source_queue or "").lower()]

    if severity is not None:
        summary = aggregate(filtered)
        severity_queues = {
            q for q, score in summary.severity_scores.items() if score >= severity
        }
        filtered = [m for m in filtered if m.source_queue in severity_queues or (not m.source_queue and severity <= 1)]

    if keyword:
        keyword_lower = keyword.lower()
        filtered = [
            m for m in filtered
            if keyword_lower in m.error_text.lower() or keyword_lower in m.body_text.lower()
        ]

    if since is not None:
        filtered = [m for m in filtered if m.timestamp >= since]

    if until is not None:
        filtered = [m for m in filtered if m.timestamp <= until]

    return filtered


@cli.command()
@click.option("--format", "-f", type=click.Choice(["json", "csv"]), default="json", help="导出格式")
@click.option("--output", "-o", required=True, help="输出文件路径")
@click.option("--reason", "-r", help="按原因过滤（substring match）")
@click.option("--queue", "-q", help="按队列过滤（substring match）")
@click.option("--severity", "-s", type=int, help="按严重度过滤（>=）")
@click.option("--demo", is_flag=True, help="使用 demo 数据")
def export(format: str, output: str, reason: Optional[str], queue: Optional[str], severity: Optional[int], demo: bool):
    """将诊断结果导出为 JSON 或 CSV（支持过滤）"""
    messages = get_messages(demo)
    if not messages:
        console.print("[yellow]未找到死信消息[/yellow]")
        return

    # Apply filters
    if reason or queue or severity:
        messages = filter_messages(messages, reason=reason, queue=queue, severity=severity)
        console.print(f"[cyan]过滤后剩余 {len(messages)} 条消息[/cyan]")

    if not messages:
        console.print("[yellow]过滤后没有匹配的消息[/yellow]")
        return

    summary = aggregate(messages)

    if format == "json":
        export_json(summary, messages, output)
    else:
        export_csv(messages, output)

    console.print(f"[green]已导出到: {output}[/green]")


@cli.command()
@click.option("--reason", "-r", help="按原因过滤（substring match，大小写不敏感）")
@click.option("--queue", "-q", help="按队列过滤（substring match，大小写不敏感）")
@click.option("--severity", "-s", type=int, help="按严重度过滤（>=，1-5）")
@click.option("--keyword", "-k", help="按关键词过滤（搜索 error_text 和 body）")
@click.option("--since", help="过滤此时间之后的消息（格式: YYYY-MM-DD 或 YYYY-MM-DDTHH:MM:SS）")
@click.option("--until", help="过滤此时间之前的消息（格式: YYYY-MM-DD 或 YYYY-MM-DDTHH:MM:SS）")
@click.option("--mode", "-m", type=click.Choice(["AND", "OR"], case_sensitive=False), default="AND", help="多条件组合模式")
@click.option("--demo", is_flag=True, help="使用 demo 数据")
def filter(
    reason: Optional[str],
    queue: Optional[str],
    severity: Optional[int],
    keyword: Optional[str],
    since: Optional[str],
    until: Optional[str],
    mode: str,
    demo: bool
):
    """实时过滤查询诊断结果，支持多条件组合"""
    messages = get_messages(demo)
    if not messages:
        console.print("[yellow]未找到死信消息[/yellow]")
        return

    # Parse time range
    since_dt = None
    until_dt = None
    if since:
        try:
            since_dt = datetime.fromisoformat(since.replace("Z", "+00:00"))
            # Ensure timezone-aware (fromisoformat returns naive for date-only strings)
            if since_dt.tzinfo is None:
                since_dt = since_dt.replace(tzinfo=timezone.utc)
        except ValueError:
            try:
                since_dt = datetime.strptime(since, "%Y-%m-%d").replace(tzinfo=timezone.utc)
            except ValueError:
                console.print(f"[red]无效的 since 时间格式: {since}[/red]")
                raise SystemExit(1)
    if until:
        try:
            until_dt = datetime.fromisoformat(until.replace("Z", "+00:00"))
            # Ensure timezone-aware (fromisoformat returns naive for date-only strings)
            if until_dt.tzinfo is None:
                until_dt = until_dt.replace(hour=23, minute=59, second=59, tzinfo=timezone.utc)
        except ValueError:
            try:
                until_dt = datetime.strptime(until, "%Y-%m-%d").replace(hour=23, minute=59, second=59, tzinfo=timezone.utc)
            except ValueError:
                console.print(f"[red]无效的 until 时间格式: {until}[/red]")
                raise SystemExit(1)

    # Build filter using MessageFilter class
    msg_filter = MessageFilter(mode=mode)

    if reason:
        msg_filter.by_reason(reason)
    if queue:
        msg_filter.by_queue(queue)
    if severity:
        summary = aggregate(messages)
        msg_filter.by_severity(severity, summary.severity_scores)
    if keyword:
        msg_filter.by_keyword(keyword)
    if since_dt or until_dt:
        msg_filter.by_time_range(since_dt, until_dt)

    # Apply filter if any conditions were added
    if msg_filter._conditions:
        filtered = msg_filter.apply(messages)
    else:
        filtered = messages

    if not filtered:
        console.print("[yellow]没有匹配的消息[/yellow]")
        return

    console.print(f"[green]找到 {len(filtered)} 条匹配消息（模式: {mode}）:[/green]\n")

    table = Table(show_header=True, header_style="bold cyan")
    table.add_column("ID", style="dim")
    table.add_column("队列", style="cyan")
    table.add_column("原因", style="yellow")
    table.add_column("时间", style="dim")
    table.add_column("错误摘要", style="white")

    for msg in filtered[:50]:  # Limit display
        table.add_row(
            msg.message_id[:20],
            msg.source_queue or "unknown",
            msg.reason,
            msg.timestamp.strftime("%m-%d %H:%M"),
            msg.error_text[:60] if msg.error_text else "",
        )

    console.print(table)


class AutoRefreshingDashboard:
    """Auto-refreshing dashboard using Rich Live for continuous monitoring.

    Displays diagnostic information that updates at a specified interval,
    suitable for display on information desk duty screens.
    """

    def __init__(self, console: Console, interval: int = 10):
        """Initialize the auto-refreshing dashboard.

        Args:
            console: Rich Console instance for output
            interval: Refresh interval in seconds (default 10)
        """
        self.console = console
        self.interval = interval
        self._running = True
        self._iteration = 0

    def stop(self):
        """Stop the auto-refresh loop gracefully."""
        self._running = False

    def _generate_dashboard(self, messages: List[DeadLetterMessage]) -> Table:
        """Generate the dashboard table for current messages.

        Args:
            messages: List of dead letter messages to display

        Returns:
            Rich Table with current diagnostic information
        """
        summary = aggregate(messages)

        table = Table(
            title=f"死信队列实时监控 (刷新间隔: {self.interval}秒)",
            show_header=True,
            header_style="bold magenta",
            min_width=100,
        )
        table.add_column("队列名称", style="cyan", min_width=20)
        table.add_column("总消息数", justify="right", style="bold")
        table.add_column("超时", justify="right", style="yellow")
        table.add_column("截断", justify="right", style="red")
        table.add_column("拒绝", justify="right", style="magenta")
        table.add_column("连接失败", justify="right", style="red")
        table.add_column("其他", justify="right", style="dim")
        table.add_column("严重度", justify="center")

        for queue, count in summary.queue_distribution():
            queue_reasons: Dict[str, int] = {}
            for msg in messages:
                if msg.source_queue == queue:
                    queue_reasons[msg.reason] = queue_reasons.get(msg.reason, 0) + 1

            timeout_count = queue_reasons.get("TIMEOUT", 0)
            truncated_count = queue_reasons.get("FIELD_TRUNCATED", 0)
            rejected_count = queue_reasons.get("MESSAGE_REJECTED", 0)
            connfail_count = queue_reasons.get("CONNECTION_REFUSED", 0)
            other_count = count - timeout_count - truncated_count - rejected_count - connfail_count

            severity = summary.severity_scores.get(queue, 1)
            severity_str = f"[{severity_to_color(severity)}]{'★' * severity}[/{severity_to_color(severity)}]"

            table.add_row(
                queue or "unknown",
                str(count),
                format_reason_count("TIMEOUT", timeout_count),
                format_reason_count("FIELD_TRUNCATED", truncated_count),
                format_reason_count("MESSAGE_REJECTED", rejected_count),
                format_reason_count("CONNECTION_REFUSED", connfail_count),
                str(max(0, other_count)),
                severity_str,
            )

        return table

    def _generate_stats_panel(self, messages: List[DeadLetterMessage]) -> Panel:
        """Generate statistics panel.

        Args:
            messages: List of dead letter messages

        Returns:
            Rich Panel with summary statistics
        """
        summary = aggregate(messages)
        stats_lines = [
            f"[bold]总计:[/bold] {summary.total} 条死信",
            f"[bold]涉及队列:[/bold] {len(summary.by_queue)} 个",
            f"[bold]RabbitMQ:[/bold] {summary.by_source.get('rabbitmq', 0)} 条",
            f"[bold]Kafka:[/bold] {summary.by_source.get('kafka', 0)} 条",
            f"[bold]刷新次数:[/bold] {self._iteration}",
        ]

        stats_text = Text("\n".join(stats_lines))
        return Panel(stats_text, title="实时统计", border_style="cyan", width=40)

    def run(self, get_messages_fn):
        """Run the auto-refresh dashboard loop.

        Args:
            get_messages_fn: Function that returns current list of messages
        """
        # Set up signal handler for graceful exit
        def signal_handler(signum, frame):
            self._running = False
            self.console.print("\n[yellow]监控已停止[/yellow]")

        signal.signal(signal.SIGINT, signal_handler)
        signal.signal(signal.SIGTERM, signal_handler)

        self.console.print(f"[bold cyan]死信队列实时监控已启动[/bold cyan]")
        self.console.print(f"[dim]刷新间隔: {self.interval}秒，按 Ctrl+C 停止[/dim]\n")

        with Live(
            self._generate_dashboard(get_messages_fn()),
            console=self.console,
            refresh_per_second=1,
            vertical_scroll=False,
        ) as live:
            while self._running:
                self._iteration += 1
                messages = get_messages_fn()
                live.update(self._generate_dashboard(messages))
                time.sleep(self.interval)


@cli.command()
@click.option("--interval", "-i", default=10, type=int, help="刷新间隔（秒，默认10）")
@click.option("--demo", is_flag=True, help="使用 demo 数据")
def watch(interval: int, demo: bool):
    """持续监控死信队列，每隔 N 秒刷新诊断面板（适合信息科值班大屏）"""
    if interval < 3:
        console.print("[red]刷新间隔不能小于 3 秒[/red]")
        return

    dashboard = AutoRefreshingDashboard(console, interval)

    def get_messages_fn():
        return get_messages(demo)

    dashboard.run(get_messages_fn)


if __name__ == "__main__":
    cli()