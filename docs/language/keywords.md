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
| `let` | Declares a name whose value does not change: at the top level, a constant of the program |
| `var` | Declares a variable, which `:=` gives another value. A stream reads none |
| `const` | Declares a constant of the program |
| `fn` | Declares a function |
| `context` | Declares an execution context. Refused by the shipped engine (E101): one program runs on one thread |
| `config` | Configuration block. Deprecated: no stream and no connector reads it (W106) |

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
refused when the program loads.

## Stream Operators

| Keyword | Description |
|---------|-------------|
| `from` | Connector source binding (`.from()`) |
| `where` | Filtering |
| `select` | Projection |
| `join` | Inner stream join, of two sources or more |
| `left_join` | Left outer join, of two sources |
| `right_join` | Right outer join, of two sources |
| `full_join` | Full outer join, of two sources |
| `merge` | Stream merge |
| `window` | Time window |
| `aggregate` | Aggregation |
| `partition_by` | Partitioning |
| `order_by` | Sorting. Refused at load: not implemented (E090) |
| `limit` | Limitation. Refused at load: not implemented (E090) |
| `distinct` | Deduplication. Refused at load: not implemented (E090) |
| `emit` | Emit output events |
| `forecast` | Pattern forecasting. Refused at load until it is rewritten (E090): a stream on the first steps of the pattern warns before its last one |

## Patterns

| Keyword | Description |
|---------|-------------|
| `pattern` | Defines a detection pattern |
| `all` | Before a step, [a closure](../guides/sase-patterns.md#kleene-plus-all): one event of it or more, and with `strict` on either side, [without a gap](../guides/sase-patterns.md#in-a-closure) |
| `each` | Before a step, [every event that it takes](../guides/sase-patterns.md#every-event-that-follows-each) continues the match, by itself. An event type can have this name |
| `strict` | Before a step, [the very next event](../guides/sase-patterns.md#the-very-next-event-strict) fits it, or the match is over. It also goes [on either side of `all`](../guides/sase-patterns.md#in-a-closure). An event type can have this name |
| `until` | After a closure, [the event that ends it](../guides/sase-patterns.md#until-an-event-until): `all B until C` takes no more B once a C has come. An event type can have this name |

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
| `in` | Membership |
| `is` | Null test: `x is null`, `x is not null`. Anything but `null` on its right is refused (E063) |

`and` and `or` combine conditions inside a `.where()`. In a `pattern`
declaration they also combine events: `A and B` matches both, in any order,
within the pattern's `within`; `A or B` matches either. They bind tighter than
`->`, and `and` tighter than `or`: `X -> A or B and C` is
`X -> (A or (B and C))`. A sequence is written with `->`, an absence with
`-> NOT B` (uppercase, a step of its own). See
[SASE+ patterns](../guides/sase-patterns.md#both-in-any-order-and).

## Other

| Keyword | Description |
|---------|-------------|
| `as` | Names what a step or a source reads, `Login as l`; gives an output its type, `.emit as Alert(...)` |
| `extends` | Event inheritance: `event B extends A:`, where `A` is an `event` (E021) |
| `import` | Module import. Refused by the shipped engine (E100): imports are not resolved, so a program is one file. `import fn ... from "f.wasm"` loads a WASM function only in builds with the `wasm-udf` feature |

## Stream operators refused by the shipped engine

Not keywords, but parsed and then refused at load, for the same reason:

| Operator | Code | Why |
|----------|------|-----|
| `.enrich(...)` | E103 | The lookup is not performed. The host enriches the event before feeding it |
| `.alert(webhook: ...)` | E104 | The webhook is not called. Route the stream with `.to()`; `.alert(message: ...)` without a webhook only logs |
| `.trend_aggregate(...)` | E090 | Refused until it is rewritten, as `.forecast()` is |
| `.map()`, `.filter()`, `.first()`, `.all()`, `.any()`, `.collect()`, `.fork()`, `.concurrent()`, `.on_error()` | E090 | Not implemented |
| `.tap()`, `.score(...)` | none | `.tap()` is not implemented. `.score()` runs in a build of `varpulis-runtime` with the `onnx` feature |

`timer(5s)` as a stream source is run when the host says what drives it.
A library host compiles with
`Program::compile_with(vpl, &CompileOptions::new().timer_clock(clock))`;
`Program::compile` without a clock refuses the timer (E102), since nothing
would fire it. With `TimerClock::Host`, `Program::next_deadline` says when a
timer is next due and `Program::fire_due(now)` fires it. With
`TimerClock::EventTime`, as `varpulis check`, `varpulis simulate` and the
browser build use, every event fed also moves the timers' clock to its time
when later, and a timer due at or before that time fires first; an event with
no usable time does not move it. A clock that jumps over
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
clock: a zero period would fire without end.

<!-- engine-refuses: E102 -->
```vpl
stream Beat = timer(0s)
    .emit(kind: "beat")
```

The editor shows the verdict of a host that drives its timers.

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
