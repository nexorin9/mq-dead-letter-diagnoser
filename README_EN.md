# MQ Dead Letter Diagnoser

Dead Letter Queue Auto-Diagnosis Engine — reads RabbitMQ/Kafka dead letter messages, automatically categorizes root causes (timeout/truncation/format error/version incompatibility, etc.) via rules, and outputs a CLI color diagnostic report for IT staff to quickly handle dead letter accumulation.

## Core Features

- **Multi-Message Queue Support**: Simultaneously supports RabbitMQ and Kafka dead letter queues
- **Intelligent Attribution Engine**: Rule-based automatic classification of dead letter causes (timeout, truncation, rejection, connection failure, etc.)
- **CLI Color Panel**: Rich-based interactive diagnostic interface
- **Batch Diagnostic Aggregation**: Aggregate statistics by queue/cause/severity
- **Export Support**: Export in JSON/CSV format
- **Real-time Monitoring**: Watch mode for continuous dead letter queue monitoring
- **Demo Mode**: No real queue required, use mock data for demonstration

## Command List

| Command | Description |
|---------|-------------|
| `mq-dlq show` | Display main panel: queue overview, dead letter count, distribution by type, severity |
| `mq-dlq stats` | Display statistical summary: high-severity queue ranking, cause classification percentage |
| `mq-dlq inspect <id>` | Display complete information for a single dead letter (body, headers, attribution, suggestions) |
| `mq-dlq export -f json -o FILE` | Export diagnostic results as JSON or CSV |
| `mq-dlq filter -r TIMEOUT -q my-queue` | Real-time filtered query, supports multiple condition combinations |
| `mq-dlq watch -i 10` | Continuous monitoring, refresh every N seconds (suitable for duty display board) |

## Supported Dead Letter Types

| Error Type | Description |
|------------|-------------|
| TIMEOUT | Message processing timeout |
| FIELD_TRUNCATED | Field truncated |
| MESSAGE_REJECTED | Message rejected |
| CONNECTION_REFUSED | Connection refused |
| VERSION_INCOMPATIBLE | Version incompatible |
| FORMAT_ERROR | Format error |
| UNKNOWN | Unknown error |

## Tech Stack

- Python 3.9+
- `pika` - RabbitMQ client
- `kafka-python` - Kafka client
- `rich` - CLI color output
- `click` - CLI framework
- `pyyaml` - Configuration parsing

## Installation

```bash
pip install -r requirements.txt
```

## Quick Start

### Connect to Dead Letter Queue

Configure environment variables or config.yaml:

```bash
export RABBITMQ_URL="amqp://guest:guest@localhost:5672/"
export KAFKA_BOOTSTRAP_SERVERS="localhost:9092"
export DLQ_NAME="my-dlq"
```

### View Diagnostic Panel

```bash
mq-dlq show
```

### View Statistical Summary

```bash
mq-dlq stats
```

### View Single Dead Letter Details

```bash
mq-dlq inspect <message-id>
```

### Export Diagnostic Results

```bash
mq-dlq export --format json --output results.json
mq-dlq export --format csv --output results.csv
```

### Real-time Monitoring

```bash
mq-dlq watch --interval 5
```

### Filtered Query

```bash
mq-dlq filter --reason TIMEOUT --queue my-queue
mq-dlq filter --keyword "timeout" --since 2026-06-01
```

### Demo Mode (No Real Queue Required)

```bash
mq-dlq show --demo
mq-dlq inspect rmq-msg-001 --demo
```

## Project Structure

```
mq-dead-letter-diagnoser/
├── src/
│   ├── adapters/        # Message queue adapters
│   ├── engine/         # Diagnostic attribution engine
│   ├── cli/            # CLI commands
│   └── config.py       # Configuration loading
├── tests/              # Test files
├── data/                # Sample data
└── docs/                # Documentation
```

## RabbitMQ Integration

RabbitMQ Dead Letter Queue (DLX) configuration:

1. Configure dead letter routing to `dlq` queue via exchange
2. Set `x-dead-letter-exchange` and `x-dead-letter-routing-key`

```bash
# Environment variable approach
export RABBITMQ_URL="amqp://guest:guest@localhost:5672/"
export DLQ_NAME="my-dlq"
mq-dlq show
```

## Kafka Integration

Kafka dead letter topic configuration:

1. Consumer group subscribes to dead letter topic
2. Support reading from error offset area

```bash
# Environment variable approach
export KAFKA_BOOTSTRAP_SERVERS="localhost:9092"
export DLQ_TOPIC="my-dlq-topic"
export KAFKA_CONSUMER_GROUP="dlq-diagnoser"
mq-dlq show
```

## Configuration Example (config.yaml)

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

## Support the Author

If you find this project helpful, feel free to buy me a coffee! ☕

![Buy Me a Coffee](buymeacoffee.png)

**Buy me a coffee (crypto)**

| Chain | Address |
|-------|---------|
| BTC | `bc1qc0f5tv577z7yt59tw8sqaq3tey98xehy32frzd` |
| ETH / USDT | `0x3b7b6c47491e4778157f0756102f134d05070704` |
| SOL | `6Xuk373zc6x6XWcAAuqvbWW92zabJdCmN3CSwpsVM6sd` |
