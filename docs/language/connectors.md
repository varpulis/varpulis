# Connectors

A program names the brokers and services it reads from and writes to. The
engine checks the names and gives them to its host: it opens no connection.
The host subscribes, feeds each message to the program, and publishes what
the streams emit. In [Vejas](https://github.com/cpoder/vejas), where a
program is a `detect` unit, the topic of a `.from()` is a subject the unit
consumes, and the topic of a `.to()` is the subject the events it takes go to.

## A program with a connector

This program reads trades and publishes those of more than 10 000 shares:

```vpl
connector Bus = nats (
    url: "nats://localhost:4222"
)

event Trade:
    symbol: str
    price: float
    volume: int

stream LargeTrades = Trade
    .from(Bus, topic: "market.trades.>")
    .where(volume > 10000)
    .emit(symbol: symbol, price: price, volume: volume)
    .to(Bus, topic: "alerts.large-trades")
```

- `connector Name = type (...)` declares a connector: its name, its type and
  its parameters.
- `Event.from(Name, topic: "...")` reads an event type from it.
- `.to(Name, topic: "...")` sends it the events that reach it. A stream may
  have several, each for what stands where it is written, and a topic may
  depend on the event (see [Output Routing](syntax.md#output-routing)).

A `.from()` or a `.to()` that names no topic has the one its connector
declares (`connector Bus = nats (url: "...", topic: "orders")`), and none when
the connector declares none.

A connector that is not declared is refused (E030). Credentials do not belong
in a program: the host that opens the connection holds them.

`varpulis check` checks these declarations with the rest of the program.
[`varpulis simulate`](../reference/cli-reference.md) reads its events from a
file and prints what a host gets, a line for each event a `.to()` takes and
for each result that goes by none: it connects to nothing either.

## Types and parameters

A type that is not in this table is refused (E008). A parameter its type does
not take gives a warning (W080), and so do a value of another type than the
parameter's (W081) and a name that nothing declares (W082): the program loads,
and the host decides what it does with them.

| Type | Parameters |
|------|------------|
| `nats` | `url`, `topic`, `queue_group` |
| `mqtt` | `host`, `port` (an integer), `url`, `topic`, `client_id`, `qos` (an integer) |
| `kafka` | `brokers` (a list of strings), `topic`, `group_id`, `partition` (an integer), `auto_offset_reset` |
| `http` | `url`; `path` in a `.from()`; `method` in a `.to()` |
| `pulsar` | `url`, `topic`, `token`; `subscription`, `consumer_name`, `batch_size` (an integer) in a `.from()` |
| `redis_stream` | `url`, `stream_key`; `group`, `consumer`, `batch_size` (an integer) in a `.from()`; `max_len` (an integer) in a `.to()` |
| `postgres_cdc` | in a `.from()`: `host` and `dbname`, which it needs (E009), `port` (an integer), `user`, `password`, `slot_name`, `publication` |
| `console` | `topic` in a `.to()` |
| `websocket`, `file`, `database`, `redis` | not checked |

A parameter is a string unless the table says otherwise. Its value may be a
[top-level constant](syntax.md#variable-declaration), `url: BROKER_URL`, or
the entry of one that is a map, `url: BROKERS.eu`. Each may be in a list or in
a map too, `brokers: [BROKERS.eu, BROKERS.us]`, or be a string that `+` joins
to others, `url: "nats://" + HOSTS.eu`. A name that nothing declares, written
without quotes, is its own text (`host: localhost`) and gives the warning W082:
write `host: "localhost"`. In the topic of a `.to()`, it is read on the event.

A value is worked out when the program loads, as that of a constant is:
`port: BASE + 1`, `max_len: 2 * SIZE`, `url: HOSTS["eu"]`. A `+` adds two numbers
or two durations, and joins a text to a number, a boolean, a duration or another
text: with `BASE` 4000, `port: BASE + 1` is 4001 and `url: "nats://h:" + BASE` is
`nats://h:4000`. In a topic it joins strings alone.

A value that no parameter can hold is refused (E061), whatever the connector's
type: null, a timestamp or a range, written there or held by a constant, an
entry that the constant does not hold, a `var`, whose value can change, a list
or a map beside a `+`, and an expression that calls a function or reads an
event. A constant that is computed, `const SITE = upper("eu")`, has no value to
give and is refused where it is declared (E055). A topic that has no text is
refused too (E061). A topic is a string, strings joined by `+`
(`topic: "in." + REGION`), or a number or a boolean, whose text is the one
`to_string` writes (2.0 gives `2`); in a `.to()` it may read the event too, by the names an
`.emit()` reads it by: `topic: region`, `topic: "eu." + Order.region`
([The topic of a `.to()`](syntax.md#the-topic-of-a-to)).

## What the host reads

| In `varpulis-engine` | Gives |
|----------------------|-------|
| `Program::connectors()` | One entry for each `connector`: its name, its type, and its parameters with their values, a list as a list |
| `Program::sources()` | One entry for each `.from()`: the connector's name, the event type to read, the topic, and the other parameters |
| `Program::sinks()` | One entry for each `.to()`: the stream, the connector's name, the topic, or that the program computes it for each event, and the other parameters |
| `Emit::sink` | With each emit, the `.to()` that took it, with the topic of that event, computed or not. None for a result of the stream that goes by no `.to()` |

Each list is in the order the program writes them. The topic is the one the
connector declares when the `.from()` or the `.to()` names none. The other
parameters of a `.from()` and of a `.to()` are text: a string as it is, a
number or a boolean as `to_string` writes it (`qos: 1` gives `"1"`), and a
duration or a list as a program writes it (`5s`, `["a", "b"]`). Those of a
`connector` keep their type.

A parameter that a warning is about is given like the others. So is a
credential, where the program writes one: a host keeps these parameters out of
its logs.

In the browser build, each output of `processEvent`, `processBatch` and
`finish` names the connector and the topic it goes to under `connector` and
`topic`, and neither when it goes by no `.to()`.

## Messages in and out

`Program::feed_json` reads a message as one flat JSON object. Its
`event_type`, a string, is the event's type; without one, the type is the one
the host gives, which is the `.from()`'s. Every other key is a field of the
event, one named `type` or `data` included, and `timestamp` gives its time
(see [The time of an event](syntax.md#the-time-of-an-event)). An integer in a
field that the program declares `float` is a float
([An Integer in a `float`](types.md#an-integer-in-a-float)):

```json
{
  "event_type": "Trade",
  "timestamp": 1767225600000,
  "symbol": "AAPL",
  "price": 150.25,
  "volume": 15000
}
```

`Emit::to_json` writes an emit as one flat JSON object: the output's type
under `event_type`, its time under `timestamp` (RFC 3339, UTC), then the
fields in the order the `.emit()` names them, or those of the event when it
[names none](syntax.md#an-emit-that-names-no-field). The events a
`.process()` gives are written the same way, their fields in the order their
`emit` statement names them.

```json
{
  "event_type": "LargeTrades",
  "timestamp": "2026-01-01T00:00:00Z",
  "symbol": "AAPL",
  "price": 150.25,
  "volume": 15000
}
```

The type is the stream's name, the `T` of `.emit as T()`, the type a
function's `emit` gives an event in a `.process()` (see
[What a `.process()` gives](syntax.md#what-a-process-gives)), or the value
of a field `event_type` that the output holds. Each key is written once (see
[The names of output fields](syntax.md#the-names-of-output-fields)).

In the browser build, `processEvent` and `processBatch` read a message as
`Program::feed_json` does. A page gives no type with it: without an
`event_type`, the type is the one a line of an event file has
([JSON lines](../reference/cli-reference.md#json-lines)), and a message that
says none is an error.

## Several connectors

Each stream names the connector it reads or writes, so one program can read
from one broker and write to another:

```vpl
connector Sensors = mqtt (
    host: "localhost",
    port: 1883
)

connector Alerts = kafka (
    brokers: ["kafka:9092"]
)

stream HotRooms = Temperature
    .from(Sensors, topic: "building/+/temperature")
    .where(value > 40)
    .emit(room: room, value: value)
    .to(Alerts, topic: "hot-rooms")
```

A topic is text the engine passes on: its wildcards, such as `#` and `+` in
MQTT or `*` and `>` in NATS, are the broker's.

## The `config` block

`config mqtt { ... }` is deprecated. It parses, and a load logs a warning, the
W106 of `varpulis check`: it declares no connector, and nothing is read from
it. Write a `connector`.

## See Also

- [Syntax Reference](syntax.md)
- [Getting started](../tutorials/getting-started.md), which embeds the engine
