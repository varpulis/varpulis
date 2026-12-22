# VPL Connectors

This document describes how to connect Varpulis to external systems for both event ingestion (sources) and output routing (sinks).

## Overview

| Connector | Crate | Input | Output | Status |
|-----------|-------|-------|--------|--------|
| **MQTT** | `varpulis-connector-mqtt` | Yes | Yes | Production |
| **Kafka** | `varpulis-connector-kafka` | Yes | Yes | Production |
| **NATS** | `varpulis-connector-nats` | Yes | Yes | Production |
| **HTTP** | `varpulis-connector-http` | Yes | Yes | Production |
| **Redis** | `varpulis-connector-redis` | Yes | Yes | Available |
| **PostgreSQL/MySQL/SQLite** | `varpulis-connector-database` | Yes | Yes | Available |
| **Elasticsearch** | `varpulis-connector-elasticsearch` | No | Yes | Available |
| **AWS Kinesis** | `varpulis-connector-kinesis` | Yes | Yes | Available |
| **AWS S3** | `varpulis-connector-s3` | No | Yes | Available |
| **Apache Pulsar** | `varpulis-connector-pulsar` | Yes | Yes | Available |
| **PostgreSQL CDC** | `varpulis-connector-cdc` | Yes | No | Available |
| **Console** | built-in | No | Yes | Debug |

### Modular Architecture

Each connector is an independent crate on [crates.io](https://crates.io), depending only on
`varpulis-connector-api` and its own I/O library. Connectors self-register via the `inventory`
crate — linking a connector crate automatically makes it available to the engine.

**Default binary**: includes all connectors. No feature flags needed.

**Custom binary**: create a minimal binary with only the connectors you need:

```toml
# my-varpulis/Cargo.toml
[package]
name = "my-varpulis"

[dependencies]
varpulis-cli = "0.7"
varpulis-connector-mqtt = "0.7"
varpulis-connector-kafka = "0.7"
# Only MQTT and Kafka — no other connector dependencies compiled
```

```rust
// my-varpulis/src/main.rs
use varpulis_connector_mqtt as _;
use varpulis_connector_kafka as _;

fn main() {
    varpulis_cli::main();
}
```

**Feature flags** are still supported for backward compatibility via the `varpulis-connectors`
convenience crate:

```bash
# Build with specific connectors (feature-flag style)
cargo build --release --features mqtt,kafka

# Build with all connectors (default)
cargo build --release --features all-connectors
```

---

## Connector Declaration Syntax

Connectors are declared at the top of a VPL file using `connector Name = type (params)`:

```varpulis
connector MqttSensors = mqtt (
    host: "localhost",
    port: 1883,
    client_id: "varpulis-app"
)

connector KafkaOutput = kafka (
    brokers: ["kafka:9092"],
    group_id: "varpulis-consumer"
)

connector AlertWebhook = http (
    url: "https://hooks.example.com/alerts"
)
```

### Source Binding with `.from()`

Bind a stream to ingest events from a connector:

```varpulis
stream Temperatures = TemperatureReading
    .from(MqttSensors, topic: "sensors/temperature/#")
```

### Sink Routing with `.to()`

Route a stream's output to a connector:

```varpulis
stream AlertsToKafka = AllAlerts
    .to(KafkaOutput)

stream CriticalToWebhook = CriticalAlerts
    .to(AlertWebhook)
```

A `.to()` can name a topic: a string, or a field or a concatenation of
strings and fields computed for each event (`topic: "events-" + region`).
A topic is text: a string as it is, and an integer, a float or a boolean
as `to_string` writes it. Null, a list, a map, a timestamp and a duration
give no text. An event whose topic has no value is not sent to that
connector, and counts in `values_left_out` (see
[Output Routing](syntax.md#output-routing)).

---

## MQTT Connector

MQTT is the recommended connector for IoT and production deployments. It provides reliable message delivery with QoS support.

### Declaration

```varpulis
connector MqttSensors = mqtt (
    host: "localhost",
    port: 1883,
    client_id: "varpulis-app"
)
```

### Parameters

| Parameter | Type | Required | Default | Description |
|-----------|------|----------|---------|-------------|
| `host` | string | Yes | - | MQTT broker hostname or IP address |
| `port` | int | Yes | 1883 | MQTT broker port |
| `client_id` | string | Yes | - | Unique identifier for this client |

### Topic Wildcards

Topics are specified in `.from()` and support MQTT wildcards:

- `#` - Multi-level wildcard (matches any number of levels)
- `+` - Single-level wildcard (matches exactly one level)

**Examples:**
```
sensors/#            # Matches sensors/temp, sensors/humidity, sensors/zone1/temp
sensors/+            # Matches sensors/temp, sensors/humidity (but not sensors/zone1/temp)
sensors/+/temp       # Matches sensors/zone1/temp, sensors/zone2/temp
```

### Event Format

An event is one flat JSON object. `event_type` names its type, and every
other field is a field of the event, under its own name and with the value
it has:

```json
{
  "event_type": "TemperatureReading",
  "timestamp": 1706400000000,
  "sensor_id": "sensor-1",
  "zone": "lobby",
  "value": 23.5
}
```

`timestamp` is the event's time, in epoch milliseconds or in RFC 3339 (see
[The time of an event](syntax.md#the-time-of-an-event)).

An event without an `event_type` is of the type its stream reads: one that
comes in on the topic of
`TemperatureReading.from(MqttSensors, topic: "sensors/#")` is a
`TemperatureReading`. The host gives that type with the payload, as the
first argument of `Program::feed_json`. A field named `type` or `data` is a
field like any other: `type == "limit"` and `data.price > 100` read them.

### Output Format

Stream `.emit()` results are published as one flat JSON object: the
output's type under `event_type`, its time under `timestamp` (RFC 3339,
UTC), then the fields in the order the `.emit()` names them. The events a
`.process()` gives are published the same way, their fields in the order
their `emit` statement names them.

```json
{
  "event_type": "HighTempAlert",
  "timestamp": "2026-02-04T10:30:00Z",
  "alert_type": "HIGH_TEMPERATURE",
  "zone": "lobby",
  "temperature": 45.2
}
```

The type is the stream's name, the `T` of `.emit as T()`, the type a
function's `emit` gives an event in a `.process()` (see
[What a `.process()` gives](syntax.md#what-a-process-gives)), or the value
of an `event_type` field the `.emit()` names. Each key is written once (see
[The names of output fields](syntax.md#the-names-of-output-fields)).

### Complete Example

```varpulis
# Connector declarations
connector MqttSensors = mqtt (
    host: "localhost",
    port: 1883,
    client_id: "fraud-detector-prod"
)

connector KafkaAlerts = kafka (
    brokers: ["kafka:9092"],
    group_id: "fraud-alerts"
)

# Event definitions
event Login:
    user_id: str
    ip_address: str
    device: str

event Transaction:
    user_id: str
    amount: float
    status: str
    merchant: str

# Ingest from MQTT
stream Logins = Login
    .from(MqttSensors, topic: "transactions/login")

stream Transactions = Transaction
    .from(MqttSensors, topic: "transactions/payment")

# Pattern: Login followed by failed transaction within 10 minutes
stream SuspiciousActivity = Login as login
    -> Transaction where user_id == login.user_id and status == "failed" as tx
    .within(10m)
    .emit(
        alert_type: "LOGIN_THEN_FAILED_TX",
        user_id: login.user_id,
        login_ip: login.ip_address,
        failed_amount: tx.amount,
        merchant: tx.merchant,
        severity: if tx.amount > 1000 then "high" else "medium"
    )

# Route alerts to Kafka
stream AlertsOut = SuspiciousActivity
    .to(KafkaAlerts)
```

### Running with MQTT

```bash
# The engine accepts the declarations; a host (Vejas) opens the connections
varpulis check fraud_detection.vpl

```

### Deprecated: `config mqtt` Block

> **Deprecated**: The `config mqtt { }` block syntax is deprecated. Use the `connector` declaration + `.from()` syntax instead. The legacy syntax still works but will be removed in a future version.

```varpulis
# DEPRECATED - do not use
config mqtt {
    broker: "localhost",
    port: 1883,
    client_id: "my-app",
    input_topic: "events/#",
    output_topic: "alerts"
}

# USE THIS INSTEAD
connector MqttBroker = mqtt (
    host: "localhost",
    port: 1883,
    client_id: "my-app"
)

stream Events = MyEvent
    .from(MqttBroker, topic: "events/#")
```

---

## Kafka Connector

Kafka provides high-throughput, durable event streaming. Requires the `kafka` feature flag.

### Declaration

```varpulis
connector KafkaBroker = kafka (
    brokers: ["broker1:9092", "broker2:9092"],
    group_id: "varpulis-consumer"
)
```

### Parameters

| Parameter | Type | Required | Default | Description |
|-----------|------|----------|---------|-------------|
| `brokers` | array | Yes | - | List of Kafka broker addresses |
| `group_id` | string | Yes | - | Consumer group ID |
| `batch_size` | int | No | 65536 | Maximum size (bytes) of a Kafka producer batch |
| `linger_ms` | int | No | 5 | Time (ms) to wait for additional messages before sending a batch |
| `compression_type` | string | No | `lz4` | Compression codec: `none`, `gzip`, `snappy`, `lz4`, `zstd` |
| `message_timeout_ms` | int | No | 30000 | Timeout (ms) for message delivery acknowledgment |
| `exactly_once` | bool | No | false | Enable transactional (exactly-once) delivery semantics |
| `transactional_id` | string | No | - | Explicit transactional ID (implies exactly-once) |

### Batching and Throughput

By default, Varpulis sends Kafka events concurrently: all events in a batch are enqueued into librdkafka's internal buffer, then delivery acknowledgments are awaited together. This lets librdkafka's internal batcher combine messages according to `batch_size` and `linger_ms`, yielding 10x+ throughput compared to per-event delivery.

Tune these parameters for your workload:

```varpulis
connector HighThroughputKafka = kafka (
    brokers: "broker1:9092,broker2:9092",
    batch_size: 131072,
    linger_ms: 10,
    compression_type: "lz4"
)
```

> **Note:** These parameter names use VPL underscore convention. They map to rdkafka's `batch.size`, `linger.ms`, `compression.type`, and `message.timeout.ms` respectively. You can also use the dot-notation names directly.

### Usage

```varpulis
# Ingest from Kafka
stream Events = SensorReading
    .from(KafkaBroker, topic: "sensor-events")

# Output to Kafka
stream AlertsOut = ProcessedAlerts
    .to(KafkaBroker)
```

### Building with Kafka

```bash
# Requires rdkafka (librdkafka)
cargo build --release --features mqtt,kafka
```

### Security

Kafka supports multiple authentication and encryption methods. Security credentials should **not** be placed directly in VPL files. Instead, use an external credentials file with named security profiles.

#### Security Parameters

| Parameter | Type | Description |
|-----------|------|-------------|
| `security_protocol` | string | Protocol: `PLAINTEXT`, `SSL`, `SASL_SSL`, `SASL_PLAINTEXT` |
| `sasl_mechanism` | string | SASL mechanism: `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`, `OAUTHBEARER` |
| `sasl_username` | string | SASL username |
| `sasl_password` | string | SASL password (use credentials file, not inline VPL) |
| `ssl_ca_location` | string | Path to CA certificate (PEM) |
| `ssl_certificate_location` | string | Path to client certificate (PEM) |
| `ssl_key_location` | string | Path to client private key (PEM) |

These parameters are defined in a credentials profile, not in the VPL connector declaration.

#### Profile Usage

Define security credentials in `~/.varpulis/credentials.yaml`:

```yaml
profiles:
  production:
    connector_type: kafka
    properties:
      security_protocol: SASL_SSL
      sasl_mechanism: SCRAM-SHA-512
      sasl_username: varpulis-app
      sasl_password: "ENC[AES256-GCM,base64...]"
      ssl_ca_location: /etc/varpulis/certs/ca.pem
```

Then reference the profile in VPL:

```varpulis
connector Kafka = kafka (
    brokers: "kafka-1:9093,kafka-2:9093",
    group_id: "varpulis-prod",
    profile: "production"
)
```

> Credentials, encryption at rest, TLS and authentication are the host's: a `.from()` or `.to()` in VPL names a connector and a topic, and the host decides how it connects. In [Vejas](https://github.com/cpoder/vejas) that is the bus configuration and its secrets.

---

## NATS Connector

NATS provides lightweight, high-performance messaging. It uses a single multiplexed connection for both subscriptions and publishing. Requires the `nats` feature flag.

### Declaration

```varpulis
connector NatsMarket = nats (
    servers: "nats://localhost:4222",
    queue_group: "varpulis"
)
```

### Parameters

| Parameter | Type | Required | Default | Description |
|-----------|------|----------|---------|-------------|
| `servers` | string | Yes | - | NATS server URL(s), e.g. `nats://host:4222` |
| `queue_group` | string | No | - | Queue group for load-balanced consumption |

### Subject Wildcards

NATS subjects use `.` as a separator with two wildcard tokens:

- `*` — Matches a single token: `trades.*` matches `trades.AAPL` but not `trades.us.AAPL`
- `>` — Matches one or more tokens (must be last): `trades.>` matches `trades.AAPL` and `trades.us.AAPL`

**Examples:**
```
sensors.*              # Matches sensors.temp, sensors.humidity (NOT sensors.zone1.temp)
sensors.>              # Matches sensors.temp, sensors.zone1.temp, sensors.zone1.zone2.temp
market.trades.*        # Matches market.trades.AAPL, market.trades.GOOG
market.>               # Matches market.trades.AAPL, market.quotes.AAPL, etc.
```

### Event Format

An event is one flat JSON object, [as on MQTT](#event-format): its type
under `event_type`, its time under `timestamp`, and its fields beside them.

```json
{"event_type": "Trade", "timestamp": 1706400000000, "symbol": "AAPL", "price": 150.25, "volume": 1000}
```

An event without an `event_type` is of the type the stream bound to its
subject reads: a `Trade` on the subjects of
`Trade.from(NatsMarket, topic: "trades.>")`.

### Queue Groups (Load Balancing)

When multiple Varpulis instances share the same `queue_group`, each NATS message is delivered to exactly one instance:

```varpulis
connector NatsShared = nats (
    servers: "nats://localhost:4222",
    queue_group: "varpulis-workers"
)
```

Without `queue_group`, every instance receives every message (fan-out).

### Usage

```varpulis
# Ingest from NATS
stream Trades = Trade
    .from(NatsMarket, topic: "trades.>")

# Output to NATS
stream Alerts = HighValueTrades
    .to(NatsMarket, topic: "alerts.high-value")
```

### Complete Example

```varpulis
connector NatsMarket = nats (
    servers: "nats://localhost:4222",
    queue_group: "market-processor"
)

connector NatsAlerts = nats (
    servers: "nats://localhost:4222"
)

event Trade:
    symbol: str
    price: float
    volume: int
    exchange: str

# Ingest trades from all exchanges
stream Trades = Trade
    .from(NatsMarket, topic: "market.trades.>")

# Detect large trades and publish alerts
stream LargeTrades = Trade
    .from(NatsMarket, topic: "market.trades.>")
    .where(volume > 10000)
    .emit(
        alert_type: "LARGE_TRADE",
        symbol: symbol,
        price: price,
        volume: volume,
        exchange: exchange
    )
    .to(NatsAlerts, topic: "alerts.large-trades")

# Detect rapid trade sequence: 3 trades for the same symbol within 10s
stream RapidTrading = Trade as t1
    -> Trade where symbol == t1.symbol as t2
    -> Trade where symbol == t1.symbol as t3
    .within(10s)
    .emit(
        alert_type: "RAPID_TRADING",
        symbol: t1.symbol,
        trade_count: 3,
        price_change: t3.price - t1.price
    )
    .to(NatsAlerts, topic: "alerts.rapid-trading")
```

### Running with NATS

```bash
# Start nats-server
docker run -d -p 4222:4222 nats:latest

# Check the pipeline; on a bus it is a Vejas detect unit
varpulis check market_pipeline.vpl

# Publish test events
nats pub market.trades.NYSE '{"event_type":"Trade","symbol":"AAPL","price":150.25,"volume":15000,"exchange":"NYSE"}'
```

### Building with NATS

```bash
# Build with NATS support
cargo build --release --features nats

# Build with multiple connectors
cargo build --release --features mqtt,nats,kafka
```

### NATS Cluster Transport

NATS is also what a host runs the programs on: in [Vejas](https://github.com/cpoder/vejas) a VPL program under `detects/` gets a durable JetStream consumer over its `.from()` subjects.

---

## HTTP Connector

The HTTP connector sends events to webhooks and REST APIs (output only).

### Declaration

```varpulis
connector AlertWebhook = http (
    url: "https://webhook.example.com/alerts"
)
```

### Usage

```varpulis
stream CriticalAlerts = AllAlerts
    .where(severity == "critical")
    .to(AlertWebhook)
```

### HTTP Source (Server Mode)

For HTTP input, use Varpulis in server mode with the REST API:


---

## PostgreSQL CDC Connector

PostgreSQL Change Data Capture (CDC) streams database changes (INSERT, UPDATE, DELETE) as Varpulis events using PostgreSQL logical replication. Requires the `cdc` feature flag.

### Prerequisites

1. PostgreSQL 10+ with `wal_level = logical` in `postgresql.conf`
2. A publication for the tables you want to track:

```sql
-- Create a publication for specific tables
CREATE PUBLICATION my_pub FOR TABLE orders, payments;

-- Or for all tables
CREATE PUBLICATION my_pub FOR ALL TABLES;
```

### Declaration

```varpulis
connector pg = postgres_cdc(
    host: "localhost",
    dbname: "myapp",
    publication: "my_pub",
    slot_name: "varpulis_slot"
)
```

### Parameters

| Parameter | Type | Required | Default | Description |
|-----------|------|----------|---------|-------------|
| `host` | string | Yes | - | PostgreSQL hostname |
| `port` | int | No | 5432 | PostgreSQL port |
| `dbname` | string | Yes | - | Database name |
| `user` | string | No | `postgres` | Database user (must have replication privilege) |
| `password` | string | No | - | Database password |
| `slot_name` | string | No | `varpulis_slot` | Logical replication slot name |
| `publication` | string | No | `varpulis_pub` | Publication name |
| `tables` | array | No | all | Specific tables to track |

### Event Format

Each database change becomes a Varpulis event:

- **Event type**: `{table}.{INSERT|UPDATE|DELETE}` (e.g., `orders.INSERT`)
- **`_table` field**: Table name
- **`_op` field**: Operation (`INSERT`, `UPDATE`, `DELETE`)
- **Column fields**: Each column value as an event field
- **UPDATE events**: Include both old and new column values

### Usage

```varpulis
connector pg = postgres_cdc(
    host: "localhost",
    dbname: "myapp",
    publication: "my_pub"
)

# Stream all order inserts
stream NewOrders = pg.from(orders)
    .where(_op == "INSERT")
    .select(order_id, amount, customer_id)

# Detect rapid price changes
stream PriceChanges = pg.from(products)
    .where(_op == "UPDATE")
    .select(product_id, old_price, new_price)
    .where(abs(new_price - old_price) / old_price > 0.1)
    .emit(alert: "Large price change", product_id: product_id)
```

### Building with CDC

```bash
cargo build --release --features cdc
```

---

## Console Connector

For debugging, [`varpulis simulate`](../reference/cli-reference.md) prints
what every stream emits on stdout, with a `.to()` or without one, and sends
nothing to a connector:

```varpulis
stream DebugOutput = SomeStream
    .where(value > 100)
    .emit(debug_info: "High value detected", value: value)
```

---

## See Also

- [Syntax Reference](syntax.md) - Complete VPL syntax
