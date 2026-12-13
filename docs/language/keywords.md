# Keywords

The words VPL gives a meaning to. Having a meaning does not mean being run. The engine that ships (the
`varpulis-engine` library, the CLI and the WASM build) refuses at load the
constructs it does not execute, with the code given in the tables, rather than
loading them and skipping them. The last sections list the words that are
set aside and not implemented at all.

## Declarations

| Keyword | Description |
|---------|-------------|
| `stream` | Declares a stream |
| `event` | Declares an event type |
| `type` | Declares a type alias |
| `let` | Declares an immutable variable |
| `var` | Declares a mutable variable |
| `const` | Declares a global constant |
| `fn` | Declares a function |
| `context` | Declares an execution context. Refused by the shipped engine (E101): one program runs on one thread |
| `config` | Configuration block |

## Control Flow

| Keyword | Description |
|---------|-------------|
| `if` | Condition: `if c:` and a block, or `if c then x else y` |
| `then` | The value of an `if` expression when its condition holds |
| `else` | Alternative branch |
| `elif` | Alternative condition (else if) |
| `for` | Loop over iterable |
| `while` | Conditional loop |
| `break` | Exit loop |
| `continue` | Skip to next iteration |
| `return` | Return a value |

`if`, `then` and `else` are not names: a field called so is read, and
emitted, between backticks, `` `if` `` (see
[Field names that are not identifiers](syntax.md#field-names-that-are-not-identifiers)).
A line of a function that starts with `if` is a block, `if c:`, or an
expression that has its `then` and its `else`. `if c then return true` is
refused when the program loads: it was read as separate statements, the
last a `return`, which returned on every call.

## Stream Operators

| Keyword | Description |
|---------|-------------|
| `from` | Connector source binding (`.from()`) |
| `where` | Filtering |
| `select` | Projection |
| `join` | Inner stream join. Run by the asynchronous engine; the shipped engine refuses it at load (E105) |
| `left_join` | Left outer join. Run by the asynchronous engine; the shipped engine refuses it at load (E105) |
| `right_join` | Right outer join. Run by the asynchronous engine; the shipped engine refuses it at load (E105) |
| `full_join` | Full outer join. Run by the asynchronous engine; the shipped engine refuses it at load (E105) |
| `merge` | Stream merge |
| `window` | Time window |
| `aggregate` | Aggregation |
| `partition_by` | Partitioning |
| `order_by` | Sorting |
| `limit` | Limitation |
| `distinct` | Deduplication |
| `emit` | Emit output events |
| `forecast` | PST-based pattern forecasting |

### Forecast Built-in Variables

| Variable | Description |
|----------|-------------|
| `forecast_probability` | Pattern completion probability (0.0–1.0) |
| `forecast_time` | Expected time to completion (nanoseconds); none for a wait past the 64-bit integers |
| `forecast_state` | Current NFA state label |
| `forecast_context_depth` | PST context depth used for prediction |

## Patterns

| Keyword | Description |
|---------|-------------|
| `pattern` | Defines a detection pattern |

## Types and Values

| Keyword | Description |
|---------|-------------|
| `true` | Boolean true |
| `false` | Boolean false |
| `null` | Absence of value |
| `int` | Integer type |
| `float` | Floating point type |
| `bool` | Boolean type |
| `str` | String type |
| `timestamp` | Timestamp type |
| `duration` | Duration type |

## Logical Operators

| Keyword | Description |
|---------|-------------|
| `and` | Logical AND, in an expression; in a `pattern`, both events in any order |
| `or` | Logical OR, in an expression; in a `pattern`, either event |
| `not` | Logical NOT, in an expression |

`and` and `or` combine conditions inside a `.where()`. In a `pattern`
declaration they also combine events: `A and B` matches both, in any order,
within the pattern's `within`; `A or B` matches either. They bind tighter than
`->`, and `and` tighter than `or`: `X -> A or B and C` is
`X -> (A or (B and C))`. A sequence is written with `->`, an absence with
`-> NOT B` (uppercase, a step of its own). See
[SASE+ patterns](../guides/sase-patterns.md#both-in-any-order-and).
| `in` | Membership |
| `is` | Null test: `x is null`, `x is not null`. Anything but `null` on its right is refused (E063) |

## Other

| Keyword | Description |
|---------|-------------|
| `as` | Alias/cast |
| `extends` | Event inheritance |
| `import` | Module import. Refused by the shipped engine (E100): imports are not resolved, so a program is one file. `import fn ... from "f.wasm"` loads a WASM function only in builds with the `wasm-udf` feature |

## Stream operators refused by the shipped engine

Not keywords, but parsed and then refused at load, for the same reason:

| Operator | Code | Why |
|----------|------|-----|
| `.enrich(...)` | E103 | The lookup is not performed. The host enriches the event before feeding it |
| `.alert(webhook: ...)` | E104 | The webhook is not called. Route the stream with `.to()`; `.alert(message: ...)` without a webhook only logs |

`timer(5s)` as a stream source is run when the host says what drives it.
A library host compiles with
`Program::compile_with(vpl, &CompileOptions::new().timer_clock(clock))`;
`Program::compile` without a clock refuses the timer (E102), since nothing
would fire it. With `TimerClock::Host`, `Program::next_deadline` says when a
timer is next due and `Program::fire_due(now)` fires it. With
`TimerClock::EventTime`, as `varpulis check` and `varpulis simulate` use,
every event fed also moves the timers' clock to its time when later, and a
timer due at or before that time fires first; an event with no usable time
does not move it. A clock that jumps over
several periods fires a timer once, for the latest of them, and counts the
others as skipped. A timer's event is the engine's own: a `.watermark()`
never judges it late. The period and the `initial_delay` are durations: a
literal, a `const` that holds one, or arithmetic on them. `timer()` reads no
other argument; `timer(10s, delay: 25s)` does not parse:

```vpl
stream Beat = timer(1m, initial_delay: 10s)
    .emit(kind: "beat")
```

Under `TimerClock::EventTime` the clock only moves forward. One event
stamped far in the future (a wrong clock on one machine) moves it there at
once: the timers fire once for that time, and then fire no more until the
data's time catches up with it. A time outside the years 1677 to 2262 is no
time ([The time of an event](syntax.md#the-time-of-an-event)): the event does
not move the clock, and `fire_due` refuses such a time with an error. A timer
whose next deadline would be past 2262 does not fire again, and
`next_deadline` leaves it out.

A period or delay that is not a duration the engine reads at load (a number
with no unit, a `var`), or a period of zero, is refused (E102) whatever the
clock: such a period used to become one second, and a zero period would fire
without end.

<!-- engine-refuses: E102 -->
```vpl
stream Beat = timer(0s)
    .emit(kind: "beat")
```

The WASM build has no clock to fire a timer on and refuses every `timer()`
with E102. The editor shows the verdict of a host that drives its timers.

## Words set aside

These words have no meaning in VPL today; there is no `match` expression and
no `try`/`catch`. The editor tooling may highlight some of them, the engine
gives them none:

- `match`
- `try`, `catch`, `finally`, `raise`
- `export`
- `async`, `await`
- `class`, `trait`, `impl`
- `pub`, `priv`
- `mod`, `use`
- `yield`
- `defer`
- `go`, `spawn`
