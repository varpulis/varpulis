//! Hover documentation provider
//!
//! Each example a hover shows is a program the editor accepts: a test
//! checks every ```vpl block below with the editor's own diagnostics. Some
//! used to show forms the parser or the engine refuses (`.select({ ... })`,
//! `.window(tumbling(5m))`, `.aggregate({ ... })`, `|x| => x`, `match`,
//! `now()`, an event declared with braces, a function body in braces).

use tower_lsp::lsp_types::{Hover, HoverContents, MarkupContent, MarkupKind, Position};
use varpulis_parser::opaque::code_only;

/// Get hover documentation for a position in the document: none for a word in
/// a comment or in a string.
pub fn get_hover(text: &str, position: Position) -> Option<Hover> {
    let word = get_word_at_position(&code_only(text), position)?;

    let docs = get_documentation(&word)?;

    Some(Hover {
        contents: HoverContents::Markup(MarkupContent {
            kind: MarkupKind::Markdown,
            value: docs,
        }),
        range: None,
    })
}

/// Extract the word at the given position
fn get_word_at_position(text: &str, position: Position) -> Option<String> {
    let lines: Vec<&str> = text.lines().collect();
    let line = lines.get(position.line as usize)?;
    let col = position.character as usize;

    if col > line.len() {
        return None;
    }

    // Find word boundaries
    let chars: Vec<char> = line.chars().collect();

    // Find start of word
    let mut start = col;
    while start > 0 && is_word_char(chars.get(start - 1).copied()) {
        start -= 1;
    }

    // Find end of word
    let mut end = col;
    while end < chars.len() && is_word_char(chars.get(end).copied()) {
        end += 1;
    }

    if start == end {
        return None;
    }

    Some(chars[start..end].iter().collect())
}

fn is_word_char(c: Option<char>) -> bool {
    c.is_some_and(|c| c.is_alphanumeric() || c == '_')
}

/// Get documentation for a keyword, function, or type
fn get_documentation(word: &str) -> Option<String> {
    DOCS.iter()
        .find(|(name, _)| *name == word)
        .map(|(_, doc)| (*doc).to_string())
}

/// An aggregate function's hover: what it computes and a stream that uses it.
macro_rules! aggregate {
    ($signature:literal, $what:literal, $item:literal, $field:literal) => {
        concat!(
            "## ",
            $signature,
            "\n\n",
            $what,
            " Used in `.aggregate()`.\n\n```vpl\nstream Stats = Reading\n    .window(1m)\n    .aggregate(",
            $item,
            ")\n    .emit(",
            $field,
            ": ",
            $field,
            ")\n```"
        )
    };
}

/// The hover texts, by the word under the cursor.
static DOCS: &[(&str, &str)] = &[
    // Declarations
    (
        "stream",
        r"## stream

Declares a stream: a source, then operators. The source is an event type, another stream, a sequence (`A as a -> B as b`), a `merge(...)` or a `join(...)`.

```vpl
stream Hot = Reading
    .where(temperature > 25)
    .emit(sensor: sensor_id, temperature: temperature)
```

A sequence: a `Warning`, then an `Error` on the same host within 5 minutes.

```vpl
stream Escalation = Warning as w
    -> Error where host == w.host as e
    .within(5m)
    .emit(host: w.host, code: e.code)
```",
    ),
    (
        "connector",
        r#"## connector

Declares a connection to a broker or a service, read with `.from()` and written with `.to()`.

**Types:** `mqtt`, `kafka`, `nats`, `http`, `websocket`, `file`, `postgres_cdc`; docs/language/connectors.md lists them all.

```vpl
connector Broker = mqtt(host: "localhost", port: 1883)
connector Bus = kafka(brokers: ["kafka:9092"], group_id: "varpulis")
connector Msg = nats(url: "nats://localhost:4222")
```"#,
    ),
    (
        "postgres_cdc",
        r#"## postgres_cdc

A connector that reads a PostgreSQL database's changes by logical replication.

**Parameters:** `host` and `dbname` (required), `port` (default 5432), `user` (default "postgres"), `password`, `slot_name` (default "varpulis_slot"), `publication` (default "varpulis_pub")

**Event format:** `{table}.{INSERT|UPDATE|DELETE}`

```vpl
connector PG = postgres_cdc(host: "localhost", dbname: "myapp", publication: "my_pub")
```"#,
    ),
    (
        "context",
        r"## context

Declares an execution context. The shipped engine refuses it (E101): one program runs on one thread. Run several programs to use several cores.",
    ),
    (
        "event",
        r"## event

Declares an event type and the types of its fields, one per indented line.

```vpl
event TemperatureReading:
    sensor_id: str
    temperature: float
    ts: timestamp
```",
    ),
    (
        "pattern",
        r"## pattern

Declares a named sequence, read by a stream that names it.

```vpl
pattern TemperatureSpike = TempReading as a
    -> TempReading where temp > a.temp + 10 as b
    within 5m

stream Spikes = TemperatureSpike
    .emit(before: a.temp, after: b.temp)
```",
    ),
    (
        "from",
        r#"## .from()

Reads an event type from a connector: `EventType.from(Connector, param: value, ...)`.

```vpl
connector Sensors = mqtt(host: "localhost", port: 1883)

stream Temperatures = TemperatureReading.from(Sensors, topic: "sensors/#")
    .emit(sensor: sensor_id, temperature: temperature)
```"#,
    ),
    // Control flow
    (
        "if",
        r#"## if

As an expression, `if condition then a else b`, with both branches. When the condition is not `true` or `false` (it has no value, as when it reads a field the event does not carry, or it is `null` or a number), the `if` has none and takes neither branch: in an `.emit()` the field is left out and counted in `values_left_out`.

```vpl
stream Labeled = Reading
    .emit(sensor: sensor_id, level: if temperature > 30 then "hot" else "normal")
```

As a statement, in a function: `if`, `elif` and `else` each end with `:` and an indented block. On a condition that is not `true` or `false`, the statement goes on to the next `elif` whose condition is `true`, or to its `else` block. A condition that does not hold for want of a value counts in `statements_without_value`: it is not `true` or `false`, or it is `false` because a part of an `and` or an `or` has none.

```vpl
fn level(t: float) -> str:
    if t > 30.0:
        return "hot"
    elif t < 5.0:
        return "cold"
    else:
        return "normal"
```"#,
    ),
    // Variables
    (
        "let",
        r#"## let

Declares a variable that is not reassigned.

```vpl
let limit = 100
let label: str = "north"
```"#,
    ),
    (
        "var",
        r"## var

Declares a variable that `:=` can reassign.

```vpl
var seen = 0
seen := seen + 1
```",
    ),
    (
        "const",
        r"## const

Declares a constant. Its value is known when the program loads, so a `.window()` or a `.within()` can read it, and so can a function, a merge or a join.

```vpl
const LIMIT = 25
const PERIOD = 5m

stream Hot = Reading
    .where(temperature > LIMIT)
    .window(PERIOD)
    .aggregate(n: count())
    .emit(n: n)
```",
    ),
    (
        "fn",
        r"## fn

Declares a function. Its parameters and its result have types, and its body is an indented block after `:`.

```vpl
fn celsius(f: float) -> float:
    return (f - 32.0) * 5.0 / 9.0

stream Converted = Reading
    .emit(sensor: sensor_id, celsius: celsius(fahrenheit))
```",
    ),
    // Stream operations
    (
        "where",
        r"## .where()

Keeps the events on which the condition holds. An event on which it has no value (it reads a field the event does not carry) is dropped and counted in `filters_without_value`.

```vpl
stream Hot = Reading
    .where(temperature > 25 and humidity < 80)
    .emit(sensor: sensor_id)
```",
    ),
    (
        "select",
        r"## .select()

Gives each event a new shape, from `name: expression` items or field names.

```vpl
stream Converted = Reading
    .select(celsius: (fahrenheit - 32.0) * 5.0 / 9.0, source: sensor_id)
    .emit(celsius: celsius, source: source)
```",
    ),
    (
        "aggregate",
        r"## .aggregate()

Computes `name: function(field)` items over each window: `count()`, `sum`, `avg`, `min`, `max`, `stddev`, `first`, `last`, `count_distinct`, `ema(field, period)`, `median`, `percentile(field, q)`, `p50`, `p95`, `p99`.

```vpl
stream Stats = Reading
    .window(5m)
    .aggregate(avg_temp: avg(temperature), max_temp: max(temperature), n: count())
    .emit(avg_temp: avg_temp, max_temp: max_temp, n: n)
```",
    ),
    (
        "window",
        r"## .window()

Groups events for `.aggregate()`:

- `.window(5m)`: windows of 5 minutes, one after the other;
- `.window(10m, sliding: 1m)`: a window of 10 minutes every minute;
- `.window(session: 30s)`: a window that closes after 30 seconds without an event;
- `.window(100)`: every 100 events.

```vpl
stream Average = Reading
    .window(10m, sliding: 1m)
    .aggregate(avg_value: avg(value))
    .emit(avg_value: avg_value)
```",
    ),
    (
        "sliding",
        r"## sliding

The slide of a sliding window: `.window(10m, sliding: 1m)` gives a window of 10 minutes every minute.

```vpl
stream Average = Reading
    .window(10m, sliding: 1m)
    .aggregate(avg_value: avg(value))
    .emit(avg_value: avg_value)
```",
    ),
    (
        "session",
        r"## session

A session window closes after a gap without an event: `.window(session: 30s)`.

```vpl
stream Visits = Click
    .partition_by(user_id)
    .window(session: 30s)
    .aggregate(clicks: count())
    .emit(clicks: clicks)
```",
    ),
    (
        "emit",
        r"## .emit()

Names what the stream outputs: `.emit(name: expression, ...)`. `.emit()` alone outputs the event as it is. A field whose expression has no value is left out, and counted in `values_left_out`.

```vpl
stream Hot = Reading
    .where(temperature > 25)
    .emit(sensor: sensor_id, temperature: temperature)
```",
    ),
    (
        "to",
        r#"## .to()

Sends what the stream outputs to a connector: `.to(Connector, param: value, ...)`.

```vpl
connector Broker = mqtt(host: "localhost", port: 1883)

stream Alerts = Reading
    .where(temperature > 40)
    .emit(sensor: sensor_id, temperature: temperature)
    .to(Broker, topic: "alerts")
```"#,
    ),
    (
        "alert",
        r#"## .alert()

`.alert(message: "...")` logs the message for each event, with `{field}` replaced by the event's field, and passes the event on.

`.alert(webhook: ...)` is refused by the shipped engine (E104): the webhook is not called. Route the stream with `.to()` instead.

```vpl
stream BigTransfers = Transfer
    .where(amount > 10000)
    .alert(message: "Large transfer: {amount}")
    .emit(user: user_id, amount: amount)
```"#,
    ),
    (
        "forecast",
        r#"## .forecast()

Predicts whether a sequence under way will complete, and when. It follows a sequence.

**Parameters** (a value the engine cannot read is refused when the program loads):
- `mode`: `"fast"`, `"balanced"` (default) or `"accurate"`
- `confidence`: the least probability to emit, from 0 to 1 (default 0.5)
- `horizon`: a duration (default: the sequence's `.within()`)
- `warmup`: events before forecasting starts (default 100)
- `max_depth`: context depth, from 0, which reads no context, to 32 (default 3)
- `hawkes`, `conformal`: `true` or `false` (default `true`)

**Modes:**
- `"fast"`: hawkes and conformal off, warmup 50, max_depth 3
- `"accurate"`: hawkes and conformal on, warmup 200, max_depth 5
- `"balanced"`: hawkes and conformal on, warmup 100, max_depth 3

**Variables** (after `.forecast()`): `forecast_probability`, `forecast_confidence`, `forecast_time`, `forecast_state`, `forecast_context_depth`, `forecast_lower`, `forecast_upper`

```vpl
stream Rising = Reading as e1
    -> Reading where value > e1.value as e2
    .within(5m)
    .forecast(mode: "accurate")
    .where(forecast_confidence > 0.8)
    .emit(probability: forecast_probability, eta: forecast_time)
```"#,
    ),
    (
        "enrich",
        r#"## .enrich()

Adds to an event the fields that a lookup of `key` in a connector returns: `.enrich(Connector, key: expression, fields: [a, b], cache_ttl: 5m, timeout: 2s, fallback: "unknown")`.

The engine makes no lookup and refuses it at load (E103): the host adds the fields to the event before feeding it."#,
    ),
    (
        "partition_by",
        r"## .partition_by()

Splits the stream by a key: each key has its own windows and its own sequences.

```vpl
stream PerSensor = Reading
    .partition_by(sensor_id)
    .window(1m)
    .aggregate(sensor: last(sensor_id), avg_value: avg(value))
    .emit(sensor: sensor, avg_value: avg_value)
```",
    ),
    (
        "join",
        r"## join()

Inner join: emits when every source has an event with the same key within the window, as in `join(Order, Payment).on(Order.order_id == Payment.order_id).window(5m)`. A source is a stream or an event type, and the result's fields are read by source: `Order.amount`. **Variants:** `left_join`, `right_join`, `full_join`

The shipped engine refuses a join at load (E105). To correlate two event types, write a sequence: `Order as o -> Payment as p .where(o.order_id == p.order_id).within(5m)`.",
    ),
    (
        "left_join",
        r"## left_join()

Left outer join: emits each event of the left source at once, with the right source's key `null` and none of its other fields, and again when its match arrives: `left_join(Order, Payment).on(Order.order_id == Payment.order_id).window(5m)`. Test the missing side with `is null`.

The shipped engine refuses a join at load (E105). To correlate two event types, write a sequence: `Order as o -> Payment as p .where(o.order_id == p.order_id).within(5m)`.",
    ),
    (
        "right_join",
        r"## right_join()

Right outer join: emits each event of the right source at once, with the left source's key `null` and none of its other fields, and again when its match arrives: `right_join(Order, Payment).on(Order.order_id == Payment.order_id).window(5m)`. Test the missing side with `is null`.

The shipped engine refuses a join at load (E105). To correlate two event types, write a sequence: `Order as o -> Payment as p .where(o.order_id == p.order_id).within(5m)`.",
    ),
    (
        "full_join",
        r"## full_join()

Full outer join: emits each event of either side at once, with the other side's key `null` and none of its other fields, and again when its match arrives: `full_join(Order, Payment).on(Order.order_id == Payment.order_id).window(5m)`. Test the missing side with `is null`.

The shipped engine refuses a join at load (E105). To correlate two event types, write a sequence: `Order as o -> Payment as p .where(o.order_id == p.order_id).within(5m)`.",
    ),
    // Sequence operators
    (
        "NOT",
        r"## NOT

A step that must not occur: here, no `EventB` between `EventA` and `EventC`.

```vpl
pattern P = EventA -> NOT EventB -> EventC
```",
    ),
    (
        "within",
        r"## within

Bounds the time a sequence may take: `within 30s` after a `pattern`, `.within(30s)` on a stream. **Units:** `ms`, `s`, `m`, `h`, `d`

```vpl
pattern Alert = Warning as a -> Error as b within 30s
```",
    ),
    // Aggregate functions
    (
        "sum",
        aggregate!(
            "sum(field)",
            "The sum of the field over the window.",
            "total: sum(amount)",
            "total"
        ),
    ),
    (
        "avg",
        aggregate!(
            "avg(field)",
            "The mean of the field over the window.",
            "average: avg(temperature)",
            "average"
        ),
    ),
    (
        "count",
        aggregate!(
            "count()",
            "The number of events in the window.",
            "events: count()",
            "events"
        ),
    ),
    (
        "min",
        aggregate!(
            "min(field)",
            "The least value of the field over the window. `min(a, b)` is the lesser of two values.",
            "lowest: min(price)",
            "lowest"
        ),
    ),
    (
        "max",
        aggregate!(
            "max(field)",
            "The greatest value of the field over the window. `max(a, b)` is the greater of two values.",
            "highest: max(price)",
            "highest"
        ),
    ),
    (
        "stddev",
        aggregate!(
            "stddev(field)",
            "The standard deviation of the field over the window.",
            "spread: stddev(value)",
            "spread"
        ),
    ),
    (
        "first",
        aggregate!(
            "first(field)",
            "The field in the first event of the window that carries it.",
            "opening: first(price)",
            "opening"
        ),
    ),
    (
        "last",
        aggregate!(
            "last(field)",
            "The field in the last event of the window that carries it.",
            "latest: last(value)",
            "latest"
        ),
    ),
    (
        "count_distinct",
        aggregate!(
            "count_distinct(field)",
            "The number of distinct values of the field over the window.",
            "users: count_distinct(user_id)",
            "users"
        ),
    ),
    (
        "ema",
        aggregate!(
            "ema(field, period)",
            "The exponential moving average of the field over the given number of events.",
            "trend: ema(price, 12)",
            "trend"
        ),
    ),
    (
        "median",
        aggregate!(
            "median(field)",
            "The median of the field over the window.",
            "middle: median(price)",
            "middle"
        ),
    ),
    (
        "percentile",
        aggregate!(
            "percentile(field, q)",
            "The q-th percentile of the field, q from 0 to 1, by linear interpolation.",
            "slowest: percentile(latency, 0.99)",
            "slowest"
        ),
    ),
    (
        "p50",
        aggregate!(
            "p50(field)",
            "The 50th percentile, `percentile(field, 0.5)`.",
            "typical: p50(latency)",
            "typical"
        ),
    ),
    (
        "p95",
        aggregate!(
            "p95(field)",
            "The 95th percentile, `percentile(field, 0.95)`.",
            "high: p95(latency)",
            "high"
        ),
    ),
    (
        "p99",
        aggregate!(
            "p99(field)",
            "The 99th percentile, `percentile(field, 0.99)`.",
            "tail: p99(latency)",
            "tail"
        ),
    ),
    (
        "variance",
        r"## variance(list)

The variance of a list of numbers. Not an aggregate function: over a window, use `stddev`.

```vpl
let v = variance([1.0, 2.0, 4.0])
```",
    ),
    (
        "collect",
        r"## collect(alias.field)

The values of the field in the events a closure (`all B as b`) took, as a list.

```vpl
stream Burst = Login as login
    -> all FailedLogin where user == login.user as fails
    -> Lockout where user == login.user as lock
    .within(5m)
    .emit(user: login.user, ips: collect(fails.ip))
```",
    ),
    // Built-in functions
    (
        "len",
        r#"## len(value)

The number of characters of a string, or of items of a list.

```vpl
let size = len("hello")
let items = len([1, 2, 3])
```"#,
    ),
    (
        "abs",
        r"## abs(number)

The absolute value. The least 64-bit integer has none.

```vpl
let positive = abs(-5)
```",
    ),
    (
        "sqrt",
        r"## sqrt(number)

The square root, a float.

```vpl
let root = sqrt(16)
```",
    ),
    (
        "pow",
        r"## pow(base, exponent)

`base ** exponent`: an integer for two integers and an exponent from 0 up, a float otherwise. A result past the 64-bit integers has no value.

```vpl
let cube = pow(2, 3)
```",
    ),
    (
        "floor",
        r"## floor(number)

Rounds down to an integer.

```vpl
let down = floor(3.7)
```",
    ),
    (
        "ceil",
        r"## ceil(number)

Rounds up to an integer.

```vpl
let up = ceil(3.2)
```",
    ),
    (
        "round",
        r"## round(number) / round(number, digits)

`round(x)` rounds to the nearest integer. `round(x, n)` keeps `n` decimals, `n` from 0 to 15, as a float.

```vpl
let near = round(3.5)
let cents = round(2.345, 2)
```",
    ),
    // Types
    (
        "int",
        r"## int

A 64-bit signed integer. An operation whose result is past the 64-bit integers has no value.

```vpl
let count: int = 42
```",
    ),
    (
        "float",
        r"## float

A 64-bit floating-point number.

```vpl
let temperature: float = 23.5
```",
    ),
    (
        "bool",
        r"## bool

`true` or `false`.

```vpl
let is_active: bool = true
```",
    ),
    (
        "str",
        r#"## str

A string.

```vpl
let name: str = "sensor-1"
```"#,
    ),
    (
        "timestamp",
        r"## timestamp

A point in time. A literal is `@YYYY-MM-DD`, or `@YYYY-MM-DDTHH:MM:SS`, which is UTC, or followed by `Z` or an offset `+HH:MM`. A literal that is not a time (`@2026-02-31`) is refused.

```vpl
let t = @2024-01-01T12:00:00Z
```",
    ),
    (
        "duration",
        r"## duration

A length of time. **Units:** `ms`, `s`, `m`, `h`, `d`

```vpl
let timeout: duration = 30s
let window_size = 5m
```",
    ),
    // Logical operators
    (
        "and",
        r"## and

Logical and. In a `pattern`, both events in any order, within the pattern's `within`.

```vpl
stream Humid = Reading
    .where(temperature > 25 and humidity > 80)
    .emit(sensor: sensor_id)

pattern BothDocs = DocA as a and DocB where id == a.id as b within 1h
```",
    ),
    (
        "or",
        r#"## or

Logical or. In a `pattern`, either event; `and` binds tighter, `->` looser.

```vpl
stream Failing = Status
    .where(status == "error" or status == "critical")
    .emit(status: status)

pattern Paid = Order as o -> (Card as p or Transfer as p) within 1h
```"#,
    ),
    (
        "not",
        r"## not

Logical not.

```vpl
stream Idle = Device
    .where(not active)
    .emit(device: device_id)
```",
    ),
    (
        "is",
        r"## is

`x is null` holds when `x` is null or the event does not carry it; `x is not null` when it carries a value. `is` compares with `null` only (E063): to compare two values, use `==`.

```vpl
stream Unassigned = Ticket
    .where(owner is null)
    .emit(ticket: ticket_id)
```",
    ),
    (
        "as",
        r"## as

Names the event a step of a sequence takes; the steps after it, and the stream's operators, read its fields through that name.

```vpl
stream Takeover = Login as login
    -> PasswordChange where user_id == login.user_id as pc
    .within(30m)
    .emit(user: login.user_id, at: pc.ts)
```",
    ),
    // Forecast variables
    (
        "forecast_probability",
        r"## forecast_probability

**Type:** `float` (0 to 1)

The probability that the sequence under way completes. Set by `.forecast()`.",
    ),
    (
        "forecast_confidence",
        r"## forecast_confidence

**Type:** `float` (0 to 1)

How stable the prediction is: higher values mean more reliable predictions. Set by `.forecast()`.",
    ),
    (
        "forecast_time",
        r"## forecast_time

**Type:** `int` (nanoseconds)

The expected time until the sequence completes. Set by `.forecast()`.",
    ),
    (
        "forecast_state",
        r"## forecast_state

**Type:** `str`

The label of the sequence's current state. Set by `.forecast()`.",
    ),
    (
        "forecast_context_depth",
        r"## forecast_context_depth

**Type:** `int`

The context depth the prediction used. Set by `.forecast()`.",
    ),
    (
        "forecast_lower",
        r"## forecast_lower

**Type:** `float` (0 to 1)

The lower bound of the prediction interval, with `.forecast(conformal: true)`.",
    ),
    (
        "forecast_upper",
        r"## forecast_upper

**Type:** `float` (0 to 1)

The upper bound of the prediction interval, with `.forecast(conformal: true)`.",
    ),
    // Enrich variables
    (
        "enrich_status",
        r#"## enrich_status

**Type:** `str`

The status of the last `.enrich()` lookup: `"ok"`, `"error"`, `"cached"` or `"timeout"`. The shipped engine refuses `.enrich()` (E103)."#,
    ),
    (
        "enrich_latency_ms",
        r"## enrich_latency_ms

**Type:** `int`

The lookup's latency in milliseconds, 0 for a cache hit. The shipped engine refuses `.enrich()` (E103).",
    ),
    ("true", "## true\n\nBoolean true literal."),
    ("false", "## false\n\nBoolean false literal."),
    (
        "null",
        "## null\n\nNo value. `x is null` holds when `x` is null or the event does not carry it.",
    ),
];

#[cfg(test)]
mod tests {
    use tower_lsp::lsp_types::DiagnosticSeverity;

    use super::*;

    #[test]
    fn test_get_word_at_position() {
        let text = "stream SensorData from";
        let word = get_word_at_position(
            text,
            Position {
                line: 0,
                character: 0,
            },
        );
        assert_eq!(word, Some("stream".to_string()));

        let word = get_word_at_position(
            text,
            Position {
                line: 0,
                character: 7,
            },
        );
        assert_eq!(word, Some("SensorData".to_string()));
    }

    #[test]
    fn test_hover_stream() {
        let text = "stream SensorData from";
        let hover = get_hover(
            text,
            Position {
                line: 0,
                character: 0,
            },
        );
        assert!(hover.is_some());
    }

    /// A word in a comment, in a string or in a name between backticks is no
    /// word of the language.
    #[test]
    fn a_word_that_is_no_code_has_no_hover() {
        let text = "stream /* stream */ S = E # stream\n    .emit(x: \"stream\", y: `stream`)\n";
        let hovered = |line, character| get_hover(text, Position { line, character }).is_some();
        assert!(hovered(0, 2));
        for (line, character) in [(0, 12), (0, 30), (1, 16), (1, 28)] {
            assert!(!hovered(line, character), "{line}, {character}");
        }
    }

    /// The ```vpl blocks of a hover text.
    fn examples(doc: &str) -> Vec<&str> {
        doc.split("```vpl\n")
            .skip(1)
            .map(|rest| rest.split("```").next().unwrap_or(""))
            .collect()
    }

    /// Every example a hover shows is a program the editor accepts: it
    /// parses, and neither the validator nor the engine's support check
    /// refuses it. They used to show `.select({ ... })`, `.aggregate({ ... })`,
    /// `.window(tumbling(5m))`, `|x| => x`, `now()`, `match`, and functions
    /// and events written with braces, which do not parse or are refused.
    #[test]
    fn every_example_is_accepted_by_the_editor() {
        let mut checked = 0;
        for (word, doc) in DOCS {
            for example in examples(doc) {
                let errors: Vec<_> = crate::diagnostics::get_diagnostics(example)
                    .into_iter()
                    .filter(|d| d.severity == Some(DiagnosticSeverity::ERROR))
                    .map(|d| d.message)
                    .collect();
                assert!(
                    errors.is_empty(),
                    "the hover of `{word}` shows a refused form:\n{example}\n{errors:#?}"
                );
                checked += 1;
            }
        }
        assert!(checked > 50, "{checked} examples");
    }

    /// The forms the hovers no longer show.
    #[test]
    fn no_hover_shows_a_refused_form() {
        for (word, doc) in DOCS {
            for refused in [
                "select({",
                "aggregate({",
                "tumbling(",
                "session_window(",
                "|x|",
                "now()",
                "webhook: \"",
                // H34: an inline clause's name and its own `.on()` were
                // never read.
                "stream o = ",
                ".on(order_id)",
            ] {
                assert!(
                    !doc.contains(refused),
                    "the hover of `{word}` shows `{refused}`"
                );
            }
        }
        for gone in ["match", "now", "Stream", "list", "map", "filter", "reduce"] {
            assert!(get_documentation(gone).is_none(), "{gone}");
        }
    }

    #[test]
    fn each_word_has_one_hover() {
        let mut words: Vec<&str> = DOCS.iter().map(|(word, _)| *word).collect();
        words.sort_unstable();
        let count = words.len();
        words.dedup();
        assert_eq!(words.len(), count, "a word listed twice");
    }
}
