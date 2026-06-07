# MQ Dead Letter Diagnoser

死信队列自动诊断引擎 — 读取 RabbitMQ/Kafka 死信消息，按规则自动归因（超时/截断/格式错误/版本不兼容等），输出 CLI 彩色诊断报告，供信息科快速处理死信堆积。

## 核心功能

- **多消息队列支持**：同时支持 RabbitMQ 和 Kafka 死信队列
- **智能归因引擎**：基于规则自动分类死信原因（超时、截断、拒绝、连接失败等）
- **CLI 彩色面板**：基于 Rich 的交互式诊断界面
- **批量诊断聚合**：按队列/原因/严重度聚合统计
- **导出支持**：支持 JSON/CSV 格式导出
- **实时监控**：watch 模式持续监控死信队列
- **演示模式**：无需真实队列，使用 mock 数据演示

## 命令列表

| 命令 | 说明 |
|------|------|
| `mq-dlq show` | 显示主面板：队列概览、死信数量、各类型分布、严重度 |
| `mq-dlq stats` | 显示统计摘要：高严重度队列排名、原因分类占比 |
| `mq-dlq inspect <id>` | 显示单条死信的完整信息（body、headers、归因、建议） |
| `mq-dlq export -f json -o FILE` | 导出诊断结果为 JSON 或 CSV |
| `mq-dlq filter -r TIMEOUT -q my-queue` | 实时过滤查询，支持多条件组合 |
| `mq-dlq watch -i 10` | 持续监控，每隔 N 秒刷新（适合值班大屏） |

## 支持的死信类型

| 错误类型 | 说明 |
|---------|------|
| TIMEOUT | 消息处理超时 |
| FIELD_TRUNCATED | 字段被截断 |
| MESSAGE_REJECTED | 消息被拒绝 |
| CONNECTION_REFUSED | 连接被拒绝 |
| VERSION_INCOMPATIBLE | 版本不兼容 |
| FORMAT_ERROR | 格式错误 |
| UNKNOWN | 未知错误 |

## 技术栈

- Python 3.9+
- `pika` - RabbitMQ 客户端
- `kafka-python` - Kafka 客户端
- `rich` - CLI 彩色输出
- `click` - CLI 框架
- `pyyaml` - 配置解析

## 安装

```bash
pip install -r requirements.txt
```

## 快速开始

### 连接死信队列

配置环境变量或 config.yaml：

```bash
export RABBITMQ_URL="amqp://guest:guest@localhost:5672/"
export KAFKA_BOOTSTRAP_SERVERS="localhost:9092"
export DLQ_NAME="my-dlq"
```

### 查看诊断面板

```bash
mq-dlq show
```

### 查看统计摘要

```bash
mq-dlq stats
```

### 查看单条死信详情

```bash
mq-dlq inspect <message-id>
```

### 导出诊断结果

```bash
mq-dlq export --format json --output results.json
mq-dlq export --format csv --output results.csv
```

### 实时监控

```bash
mq-dlq watch --interval 5
```

### 过滤查询

```bash
mq-dlq filter --reason TIMEOUT --queue my-queue
mq-dlq filter --keyword "timeout" --since 2026-06-01
```

### 演示模式（无需真实队列）

```bash
mq-dlq show --demo
mq-dlq inspect rmq-msg-001 --demo
```

## 项目结构

```
mq-dead-letter-diagnoser/
├── src/
│   ├── adapters/        # 消息队列适配器
│   ├── engine/         # 诊断归因引擎
│   ├── cli/            # CLI 命令
│   └── config.py       # 配置加载
├── tests/              # 测试文件
├── data/                # 示例数据
└── docs/                # 文档
```

## 接入 RabbitMQ

RabbitMQ 死信队列（DLX）配置：

1. 交换机配置死信路由到 `dlq` 队列
2. 设置 `x-dead-letter-exchange` 和 `x-dead-letter-routing-key`

```bash
# 环境变量方式
export RABBITMQ_URL="amqp://guest:guest@localhost:5672/"
export DLQ_NAME="my-dlq"
mq-dlq show
```

## 接入 Kafka

Kafka 死信 topic 配置：

1. consumer group 订阅死信 topic
2. 支持从错误偏移区读取

```bash
# 环境变量方式
export KAFKA_BOOTSTRAP_SERVERS="localhost:9092"
export DLQ_TOPIC="my-dlq-topic"
export KAFKA_CONSUMER_GROUP="dlq-diagnoser"
mq-dlq show
```

## 配置示例 (config.yaml)

```yaml
rabbitmq:
  url: "amqp://guest:guest@localhost:5672/"
  dlq_name: "my-dlq"

kafka:
  bootstrap_servers: "localhost:9092"
  topic: "my-dlq-topic"
  consumer_group: "dlq-diagnoser"

diagnose:
  severity_threshold: 3
  batch_size: 100

adapter:
  type: "auto"  # auto/rabbitmq/kafka/demo

log_level: "INFO"
```

## License

MIT

---

## 支持作者

如果您觉得这个项目对您有帮助，欢迎打赏支持！
Wechat:gdgdmp
![Buy Me a Coffee](buymeacoffee.png)

**Buy me a coffee (crypto)**

| 币种 | 地址 |
|------|------|
| BTC | `bc1qc0f5tv577z7yt59tw8qaq3tey98xehy32frzd` |
| ETH / USDT | `0x3b7b6c47491e4778157f0756102f134d05070704` |
| SOL | `6Xuk373zc6x6XWcAAuqvbWW92zabJdCmN3CSwpsVM6sd` |