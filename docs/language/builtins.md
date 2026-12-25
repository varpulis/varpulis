# Built-in Functions

This document lists all built-in functions in VPL. Functions are marked as:
- **Implemented** - Working in current version
- **Planned** - Documented for future implementation

---

## How a Function Is Called

A call names a built-in function or a function of the program, and gives it
its arguments in order. A built-in is a method too: `x.f(y)` is `f(x, y)`.
`filter` and `map` are methods only, of a list, and take a lambda. A
function of the program is called by its name.

A call without a value makes a `.where()` drop its event and an `.emit()`
leave its field out, so a call that can have none is refused when the
program loads, wherever it is written: in an operator, the `where` of a
step, a branch of a `merge()`, the argument of an aggregate, a lambda, a
function's body.

An argument without a value (a field the event lacks, a division by zero, a
call that fails) reaches a function as `null`, in its own position: for a
`total` of 0, `coalesce(errors / total, 0)` is 0 and `to_string(errors / total)`
is the text `null`, and `is_null(to_int("4 cm"))` is true. A `coalesce` of
nulls alone has no value.

| Refused | Why | Written instead |
|---|---|---|
| `to_lower(name)`, `name.to_lower()` | No such function (E050); the message gives the nearest name | `lower(name)`, `name.lower()` |
| `x.double()`, `double` a function of the program | No such method (E050) | `double(x)` |
| `filter(xs, x => x > 2)` | `filter` and `map` are methods (E050) | `xs.filter(x => x > 2)` |
| `round(x, 1, 2)`, `substring(s)` | Other arguments than the function reads (E051), the value before the dot of a method among them | `round(x, 1)`, `substring(s, 0)` |
| `round(x, decimals: 2)` | A built-in reads no name (E051) | `round(x, 2)` |
| `area(h: x, w: 3)` for `fn area(w, h)` | A function of the program reads its arguments in order, and each that is named has the name of the parameter at its place (E051) | `area(w: 3, h: x)`, `area(3, x)` |
| `xs.filter(y > 2)` | `.filter()` and `.map()` take one lambda (E051) | `xs.filter(x => x > 2)` |
| `a.upper()`, `a.sum()` for `A as a` | The alias of the source is the event, a map, which these do not read (E051; E053 for a function of lists). `a.len()` reads it where `A` is declared, and is refused where `a` may be a field too | `a.name.upper()`, `a.items.sum()` |
| `regex_match(s, '(?=a)')` | The pattern does not compile (E052, [below](#regular-expressions)) | |
| `.having(count() > 2)` | An aggregate outside an `.aggregate()` (E053, [below](#aggregates-outside-an-aggregate)) | `.aggregate(n: count()).having(n > 2)` |
| `-> B where count(a) > 2` | The events of a step, read in the condition of a step (E054, [below](#kleene-aggregate-functions-implemented)) | `.where(count(a) > 2)` after the last step |

---

## Aggregation Functions (Implemented)

These functions work within `.aggregate()` blocks on windowed streams.

| Function | Description | Example | Status |
|----------|-------------|---------|--------|
| `count()` | Number of events | `count()` | Implemented |
| `count(expr)` | Number of events in which `expr` has a value (not missing, not null) | `count(value)` | Implemented |
| `sum(expr)` | Sum of values | `sum(price)` | Implemented |
| `avg(expr)` | Average | `avg(temperature)` | Implemented |
| `min(expr)` | Minimum value | `min(latency)` | Implemented |
| `max(expr)` | Maximum value | `max(latency)` | Implemented |
| `first(expr)` | Value of `expr` in the first event of the window that has one | `first(timestamp)` | Implemented |
| `last(expr)` | Value of `expr` in the last event of the window that has one | `last(value)` | Implemented |
| `stddev(expr)` | Standard deviation | `stddev(values)` | Implemented |
| `count_distinct(expr)` | Count of distinct values, [as `==` holds them](operators.md#what-is-equal-is-one-value); a null counts for none | `count_distinct(user_id)` | Implemented |
| `ema(expr, period)` | Exponential moving average | `ema(price, 12)` | Implemented |
| `median(expr)` | Median (50th percentile) | `median(latency)` | Implemented |
| `percentile(expr, q)` | Percentile (0.0–1.0) | `percentile(latency, 0.99)` | Implemented |
| `p50(expr)` | 50th percentile | `p50(latency)` | Implemented |
| `p95(expr)` | 95th percentile | `p95(latency)` | Implemented |
| `p99(expr)` | 99th percentile | `p99(latency)` | Implemented |

A float is finite: an aggregate whose result is past the floats (the
`sum` or the `avg` of two readings of 1.0e308, the `stddev` of 1.0e200 and
-1.0e200) has no value for that window, and neither has a field that
combines it (`1.0 / sum(x)`). Each such field is left out of the window's
result and counted in `values_left_out`; the other aggregates of the
window keep theirs.

An aggregate field can also be a literal (`kind: "stats"`), or combine
aggregates and numbers with `+`, `-`, `*` and `/`:
`octets: (max(ifInOctets) - min(ifInOctets)) * 8`, `total: sum(x) + 1`.
Anything else in an `.aggregate()` field (another function, `%`, a
comparison, a bare field) is refused when the program loads, with the name
of the field. The operator after it computes the rest:
`.aggregate(mean: avg(x)).emit(x: round(mean, 1))`.

The argument of an aggregate is an expression, computed on each event of
the window: `sum(price * volume)`, `avg(round(x, 1))`. An aggregate in it
takes a list that the event carries, `sum(avg(readings))`; one that has
nothing to compute from there, `max(x - avg(x))` or `sum(count())`, is
refused (E053). Combine aggregates outside their arguments:
`max(x) - avg(x)`.

### Aggregates outside an `.aggregate()`

A `.where()`, a `.having()`, a `.select()` or an `.emit()` reads one event,
or one result of the window. There, `count`, `sum`, `avg`, `min`, `max`,
`first` and `last` take a list, or a step's alias after a sequence, and the
other aggregates a field of a step's alias only
([below](#kleene-aggregate-functions-implemented)). A call with neither is
refused when the program loads (E053): `.having(count() > 2)`,
`.where(stddev(latency) > 1)`, `.emit(users: count_distinct(user))`,
`.where(latency > avg(latency))`, or `sum(latency)` of a field the event
declares as `float`. Name the aggregate in the `.aggregate()`, and read the
name:

```vpl
stream Busy = Login
    .partition_by(user)
    .window(1m)
    .aggregate(logins: count())
    .having(logins > 2)
    .emit(user: user, logins: logins)
```

A field that no declaration types may hold a list, so `sum(latency)` of it
loads, and has a value for the events where it does. A list named as the
alias of the event, or as its type, is read once it is declared: without
`event Order: items: [str]`, `count(items)` in `stream S = Order as items`
is of the event, and refused.

### Aggregation Example

```vpl
stream Stats = Trades
    .partition_by(symbol)
    .window(5m)
    .aggregate(
        total_volume: sum(volume),
        avg_price: avg(price),
        trade_count: count(),
        price_range: max(price) - min(price)
    )
    .emit(symbol: symbol, stats: "computed")
```

---

## Window Operations (Implemented)

Windows are specified as stream operators, not functions.

| Operation | Description | Example | Status |
|-----------|-------------|---------|--------|
| `.window(duration)` | Tumbling window | `.window(5m)` | Implemented |
| `.window(duration, sliding: interval)` | Sliding window | `.window(5m, sliding: 1m)` | Implemented |
| `.partition_by(field)` | Partition by key | `.partition_by(user_id)` | Implemented |

---

## Join Operations

See the [Joins Reference](../reference/joins.md) for what a join takes, gives
and refuses.

| Function | Description | Example |
|----------|-------------|---------|
| `join(source1, source2, ...)` | Inner join | `join(EMA12, EMA26)` |
| `left_join(source1, source2)` | Left outer join | `left_join(Order, Payment)` |
| `right_join(source1, source2)` | Right outer join | `right_join(Order, Payment)` |
| `full_join(source1, source2)` | Full outer join | `full_join(Order, Payment)` |
| `.on(condition)` | The key of each source: equalities between a field of two sources, joined by `and` | `.on(A.symbol == B.symbol)` |
| `source.timestamp` | The time of the event that source gave the match, in epoch milliseconds | `Payment.timestamp - Order.timestamp` |

### Join Example

```vpl
stream EMA12 = Ema12Event
stream EMA26 = Ema26Event

# Inner join (default)
stream MACD = join(EMA12, EMA26)
    .on(EMA12.symbol == EMA26.symbol)
    .window(1m)
    .emit(symbol: EMA12.symbol, macd_line: EMA12.ema_12 - EMA26.ema_26)

# Left outer join: each order with its payment, or alone when none can come any more
stream Enriched = left_join(Order, Payment)
    .on(Order.order_id == Payment.order_id)
    .window(5m)
    .emit(order_id: Order.order_id, paid: Payment.amount)
```

---

## Planned Functions (Not Yet Implemented)

The following functions are planned for future versions but are **not currently available**.

### Planned Aggregations
| Function | Description |
|----------|-------------|
| `variance(expr)` | Variance |
| `collect()` | Collect all values into list |

### Planned Window Functions
| Function | Description |
|----------|-------------|
| `session_window(gap)` | Session-based windowing |
| `row_number()` | Row number in window |
| `rank()` | Rank in window |
| `lag(expr, n)` | Value n positions before |
| `lead(expr, n)` | Value n positions after |

### String Functions (Implemented)

Available as both functions and methods: `len(s)` or `s.len()`.

| Function / Method | Description |
|----------|-------------|
| `len(s)` / `s.len()` | Number of characters (`len("hé")` is 2) |
| `upper(s)` / `s.upper()` | Convert to uppercase; `uppercase(s)` is the same |
| `lower(s)` / `s.lower()` | Convert to lowercase; `lowercase(s)` is the same |
| `trim(s)` / `s.trim()` | Remove leading/trailing whitespace |
| `contains(s, sub)` / `s.contains(sub)` | Substring check |
| `starts_with(s, pre)` / `s.starts_with(pre)` | Prefix check |
| `ends_with(s, suf)` / `s.ends_with(suf)` | Suffix check |
| `split(s, sep)` / `s.split(sep)` | The parts of `s` between each `sep`, a list. `split(s, "")` is the list of its characters |
| `join(arr, sep)` / `arr.join(sep)` | The items' text joined by `sep`: a string as it is, a duration as `5s` |
| `replace(s, old, new)` / `s.replace(old, new)` | String replacement |
| `substring(s, start, end?)` / `s.substring(start, end?)` | The slice `s[start:end]`: the characters from `start` up to `end`, not included. A position below 0 counts from the end, one past either end stops there, and a float is truncated |
| `reverse(s)` / `s.reverse()` | Reverse string |
| `regex_match(s, pattern)` / `s.regex_match(pattern)` | Whether `pattern` matches anywhere in `s` (see below) |

### Array/Collection Functions (Implemented)

| Function / Method | Description |
|----------|-------------|
| `len(arr)` / `arr.len()` | Element count |
| `first(arr)` / `arr.first()` | First element |
| `last(arr)` / `arr.last()` | Last element |
| `get(arr, i)` / `arr.get(i)` | Element at index `i`, as `arr[i]` |
| `set(arr, i, val)` / `arr.set(i, val)` | Copy with `val` at index `i`; no value for an index outside |
| `push(arr, val)` / `arr.push(val)` | Copy with `val` added at the end |
| `pop(arr)` / `arr.pop()` | Copy without the last element; no value for an empty list |
| `sort(arr)` / `arr.sort()` | Sorted copy: strings in order, numbers by value |
| `reverse(arr)` / `arr.reverse()` | Reversed copy |
| `unique(arr)` / `arr.unique()` | Copy with the first of the elements that `==` holds equal: `unique([7, 7.0])` is `[7]` |
| `contains(arr, val)` / `arr.contains(val)` | Membership test, compared as `==` does (`contains([3.0], 3)` holds) |
| `arr.filter(x => cond)` | Filter with lambda |
| `arr.map(x => expr)` | Transform with lambda; `(a, b) => expr` takes each pair apart |
| `arr.sum()` | Numeric sum; `0.0` for an empty list |
| `arr.avg()` | Numeric average |
| `arr.min()` / `arr.max()` | Least and greatest number, as a float |
| `variance(arr)` / `arr.variance()` | Population variance |
| `count(arr)` / `arr.count()` | Element count |
| `flatten(arr)` / `arr.flatten()` | Nested arrays spliced in, one level |
| `sliding_pairs(arr)` / `arr.sliding_pairs()` | Each element with the next: `[a, b, c]` gives `[[a, b], [b, c]]` |

A list function computes from the whole list or has no value. `sum`, `avg`,
`min`, `max` and `variance` have none for a list that holds anything but
numbers (a string, a null, a nested list) or a NaN, `sum`, `avg` and
`variance` none when a sum they take is past the floats
(`sum([1.0e308, 1.0e308])`), and `avg`, `min`, `max` and `variance` none
for an empty list either: `variance([])`, `variance(["a"])`,
`variance([1, "x", 3])` and `min([1, "a"])` have no value. `map` has none when the result for an element has none, or, with
`(a, b) => expr`, when an element is not a pair of two; `filter` when its
condition has no value for an element. Neither leaves an element out in
silence. `sort` has none for a list that mixes strings and numbers, holds
anything else, or a NaN: `sort([3, 1.5, 2])` is `[1.5, 2, 3]`, and
`sort([3, "a"])` has no value.

As any expression without a value, it makes a `.where()` drop the event and
count it in `filters_without_value`, and an `.emit()` leave the field out
and count it in `values_left_out`.

### Map/Object Functions (Implemented)

| Function / Method | Description |
|----------|-------------|
| `keys(m)` / `m.keys()` | Array of keys |
| `values(m)` / `m.values()` | Array of values |
| `get(m, key)` / `m.get(key)` | Value of `key`; none when the map lacks it |
| `set(m, key, val)` / `m.set(key, val)` | Copy with `key` set to `val` |
| `len(m)` / `m.len()` | Number of entries |

### Math Functions (Implemented)

| Function | Description |
|----------|-------------|
| `abs(x)` | Absolute value |
| `round(x)` / `floor(x)` / `ceil(x)` | To an integer: nearest, down, up |
| `round(x, n)` | To `n` decimals, `n` from 0 to 15, as a float |
| `sqrt(x)` / `pow(x, y)` | Power functions |
| `log(x)` / `log10(x)` / `exp(x)` | Natural logarithm, base 10 logarithm, exponential |
| `sin(x)` / `cos(x)` / `tan(x)` | Sine, cosine and tangent of an angle in radians |
| `min(a, b)` / `max(a, b)` | Min/max of two values: an integer for two integers, a float otherwise |
| `clamp(x, lo, hi)` | Clamp to range |

A math function has no value when its result is past the floats or is not
a number: `sqrt(-1.0)`, `log(0.0)`, `log10(0.0)`, `exp(1000.0)` and
`pow(10.0, 400.0)` have none. `round(x)`, `floor(x)`, `ceil(x)` and
`to_int(x)` have no value for a NaN, an infinity or a float past the 64-bit
integers. `round(x, n)` computes `x` times 10 to the `n` as a float, rounds
that half away from zero, and divides back. A float holds most decimals
approximately, and so does the product, so the result follows neither the
decimals as written nor the float exactly: `round(2.675, 2)` is 2.68, as
2.675 times 100 comes to 267.5 exactly, and `round(1.005, 2)` is 1.0.
`round(x, n)` has no value when the product is past the floats
(`round(1.0e300, 15)`). `min` and `max` have no value when
one side is a NaN, and `abs` none for the least integer.

A program computes the same number on every machine, and in the browser, to
the last digit. No float holds the exact result of most logarithms,
exponentials, sines, cosines, tangents and powers: the engine computes them
itself, within one unit in the last place, where a machine's own library
would round the last digit its own way. `x ** 2` is `x * x`. `min` and `max`,
of two values, of a list, of a window or of the events of a step, put -0.0
below 0.0: `min(0.0, -0.0)` is -0.0, and `max(-0.0, 0.0)` is 0.0.

### Type Functions (Implemented)

| Function | Description |
|----------|-------------|
| `type_of(x)` | Type name as string |
| `to_string(x)` / `to_int(x)` / `to_float(x)` | Type conversions; `to_string` writes a string as it is, a float without a fraction as an integer (`1.0` is `1`), a duration as `5s` and a date as `2026-01-01T00:00:00Z`, with an `@` before it inside a list or a map |
| `is_null(x)` / `is_int(x)` / `is_float(x)` | Type checks |
| `is_string(x)` / `is_bool(x)` / `is_array(x)` / `is_map(x)` | Type checks |

`to_int(x)` of a float truncates toward zero (`to_int(2.9)` is 2,
`to_int(-2.9)` is -2). `to_int` and `to_float` read `true` as 1 and `false` as 0.
`to_float(s)` of text has no value when the text does not read as a finite
float: `to_float("inf")`, `to_float("NaN")` and `to_float("1e400")` have none.

### Utility Functions (Implemented)

| Function | Description |
|----------|-------------|
| `coalesce(a, b, ...)` | First argument that is not null (a field the event lacks is null) |
| `range(n)` / `range(start, end)` | The integers from 0 up to `n`, or from `start` up to `end`, not included: `0..n` and `start..end`. A float is truncated |

There is no `now()`. A rule is judged in the time its events carry, so the
same log replayed next week raises the same alerts; a wall clock would make
the replay and the live run disagree.

### Regular expressions

`regex_match(s, pattern)` searches `s` for `pattern` and is true on the first
match; anchor with `^` and `$` to match the whole value. The syntax is Rust's
[`regex`](https://docs.rs/regex/latest/regex/#syntax): a search goes through
the text once, forward, which is why look-around (`(?=`, `(?!`, `(?<=`,
`(?<!`) and back-references (`\1`) are not available. Flags go inline:
`(?i)` ignores case, `(?s)` lets `.` match a newline, `(?m)` makes `^` and `$`
match at line breaks. Write the pattern in single quotes, so every backslash
reaches the regex engine as written:

```vpl
stream EncodedPowershell = SysmonProcessCreate
    .where(regex_match(CommandLine, '(?i)\s-e(nc|ncodedcommand)?\s+[a-z0-9+/=]{40,}'))
    .emit(host: Hostname, cmd: CommandLine)
```

A literal pattern the engine cannot compile is an error in `varpulis check`
(**E052**), not a rule that loads and never fires.

A search is paid for by the [evaluation](syntax.md#what-an-evaluation-may-spend)
that runs it, in steps: one for each byte it reads, and more for the work the
pattern makes of it. On a command line, most searches take fewer than 100
steps, and one in a hundred more than 500, of the million that an evaluation
has. Over the events of a window it takes them at each event, and the window
[brings 5 000 steps more for each](syntax.md#what-an-evaluation-may-spend).

A pattern that the program writes costs an evaluation its searches alone, and
they jump to where a match may start when each starts with a given text. It may
be an argument, a constant, or an element of a list:

```vpl
const TOOLS = ['(?i)\\certutil\.exe', '(?i)\\bitsadmin\.exe', '\s-enc\s']

stream Tools = SysmonProcessCreate
    .where(TOOLS.filter(p => regex_match(CommandLine, p)).len() > 0)
    .emit(host: Hostname, cmd: CommandLine)
```

A pattern that comes from an event, or that the program builds (`'^' + name`),
costs its compile too to each evaluation that takes it: 4 096 steps, 256 for
each byte of the pattern, and more for its classes and its repetitions. Its
searches take more steps than those of a pattern that the program writes, some
1 000 on a command line. An evaluation that takes too many such patterns, or a
large one, is cut: write them in the program, or give the engine a larger
budget. Under `(?i)`, a class that holds most characters is large, though it is
short to write: `(?s:.)` costs little where `(?i)[\s\S]` is cut.

The compiled form of a pattern takes 10 MiB at most. `\w` alone takes 17 KB of
it, and `\w{100}` a hundred times as much: `[a-zA-Z0-9_]` is smaller. For a
pattern that the program does not write the limit is 128 KiB, and 64 KiB for
its text. The patterns of a program have a limit together too: when a
`regex_match` takes its pattern from a value, every text of the program counts,
since any may be that pattern.

Past a limit, a pattern written as an argument or as a constant is an E052, as
one that does not compile is, and so is a program past the limit of all
together. An element of a list is not checked, nor any other pattern that a call
takes from a value: past a limit, or when it does not compile, it has no value,
and neither has a `.filter()` that reads it.

### Fields the event does not carry

Logs are uneven: one Sysmon version records `OriginalFileName`, the next host's
does not. A condition on a field the event does not carry is **false**, in
`.where()` exactly as in a `->` sequence step:

| Expression, on an event without `b` | Result |
|---|---|
| `b == "y"`, `b != "y"`, `ends_with(b, "y")`, `b > 3` | false |
| `not (b == "y")`, `not ends_with(b, "y")` | true |
| `a == "x" or ends_with(b, "y")` | same as `a == "x"` |
| `is_null(b)`, `b.is_null()` | true |
| `coalesce(b, "none")` | `"none"` |
| `.emit(b: b)` | the emitted event has no `b` |

So `selection and not filter` keeps an event that lacks the filter's field,
and `!=` is itself a condition on the field (false when it is missing), which
is why `not (b == "y")` is the way to say "unless b is y". A missing field
passed to a function is `null` in its own position.

### Planned Functions (Not Yet Implemented)

| Function | Description |
|----------|-------------|
| `uuid()` | Generate UUID |
| `random()` | Random number |
| `year(ts)` / `month(ts)` / `day(ts)` | Date extraction |
| `hour(ts)` / `minute(ts)` / `second(ts)` | Time extraction |

---

## Sequence Pattern Built-in Variables (Implemented)

These variables are available in `.where()` and `.emit()` after a sequence pattern match (`->` or `all` Kleene).
They are the match's own fields: an event's field is read through its step's
alias (`s.user_id`). A bare name the match does not carry, `.where(x > 1)`,
has no value, and is refused when the program loads (E055). It carries the
key of the pattern's `.partition_by()` too, under the key's name: after
`.partition_by(user_id)`, `user_id` is the key that all its events share. A
key named as one of the variables below takes its place: after
`.partition_by(stream)`, `stream` is the key. So does `event_type`: after
`.partition_by(event_type)`, it is the type the events share, and not the
name of the stream.

| Variable | Type | Description |
|----------|------|-------------|
| `stream` | `str` | Name of the stream whose pattern matched |
| `match_count` | `int` | Total events in the matched sequence, those a closure took past [the twenty it lists](operators.md#the-kleene-event-cap) included |
| `match_duration_ms` | `int` | Duration from the earliest matched event to the latest (milliseconds) |
| `match_rate` | `float` | Events per second within the match (`match_count / duration_seconds`) |

A step with the alias `match` may take these names: its field `count` is
`match_count` too. `varpulis check` warns about that alias (W047).

### Sequence Pattern Example

```vpl
# Detect brute force: 3+ failed logins then success
stream BruteForce = failed_login -> all failed_login as f -> successful_login as s .within(5m)
    .where(match_count >= 4)
    .emit(user: s.user_id, failed_attempts: match_count - 1)

# Detect high event rate (> 2 events/sec)
stream HighRate = request -> all request as r .within(30s)
    .where(match_count >= 3 and match_rate > 2.0)
    .emit(endpoint: r.endpoint, rate: match_rate)
```

---

## Kleene Aggregate Functions (Implemented)

These functions read the events a step took, a closure (`all`) or not, in every operator after the last step of the sequence. They need no `.trend_aggregate()`.

| Function | Description | Example |
|----------|-------------|---------|
| `sum(alias.field)` | Sum of field values across Kleene matches | `sum(t.amount)` |
| `avg(alias.field)` | Average of field values | `avg(t.temperature)` |
| `min(alias.field)` | Minimum field value | `min(t.latency)` |
| `max(alias.field)` | Maximum field value | `max(t.amount)` |
| `count(alias)` | Number of events matched by alias | `count(t)` |
| `distinct_count(alias.field)` | Number of unique values, as `count_distinct(alias.field)` | `distinct_count(s.source_ip)` |
| `first(alias).field` | Field from first matched event | `first(f).city` |
| `last(alias).field` | Field from last matched event | `last(f).city` |
| `alias[i].field` | Field of the event at `i`, from 0 | `f[0].city` |
| `collect(alias)`, `collect(alias.field)` | List of the events, or of the values of a field | `collect(t).map(e => e.amount)` |
| `count_distinct`, `stddev`, `median`, `p50`, `p95`, `p99`, `percentile(alias.field, q)`, `ema(alias.field, n)` | The window aggregate of that name, over the events the alias took | `stddev(t.amount)` |

`first(t)`, `last(t)`, `t[0]` and each item of `collect(t)` are maps of the
fields of an event, with its time under `timestamp` and its type under
`event_type` ([The type of an event](syntax.md#the-type-of-an-event)). The alias
of a step that is no closure is that map alone: `is_valid(t)` is given what
`last(t)` gives ([An event by its name](syntax.md#an-event-by-its-name)).

The numeric ones read the numbers of the field, as a window's aggregates
do: an event without the field, or with it `null`, is passed over, and one
where it holds something else (a string, NaN) is skipped and counted in
`values_left_out`. `collect(alias.field)` counts each event it leaves out of
its list for want of the field. They part from a window's in two cases:

- `max(t.timestamp)`, and `min`, `sum`, `avg` and `distinct_count` of the
  times, have no value when one of the events has no usable time;
- where no event has a number in the field, `sum`, `avg`, `min` and `max`
  read the value that the last event holds there: `sum(t.sizes)` is the sum
  of its list, when the event declares one.

In an `.aggregate()` over the matches, the outer call is the window's: it
goes over the matches, and its argument reads a step of each. `sum(count(t))`
is the number of events that `t` took in all of them, `sum(sum(t.amount))` the
total of their amounts, and `sum(t.amount)` that of the last event of each.
`count(t)`, `first(t)` and `last(t)` alone are refused there (E055).

They take the alias or one field of it. The others below have no value,
and are refused when the program loads (E053):

| Refused | Written instead |
|---|---|
| `sum(t.price * t.volume)` | `sum(collect(t).map(e => e.price * e.volume))` |
| `sum(coalesce(t.amount, 0))` | `sum(collect(t).map(e => coalesce(e.amount, 0)))` |
| `sum(t?.amount)`, `sum(t[0].amount)` | `sum(t.amount)`, of the events that have the field |
| `count(t.amount)`, `len(t)`, `t.count()` | `count(t)`, or `t.LEN` |
| `t.map(e => e.amount)`, `sort(t)` | `collect(t).map(e => e.amount)`, `sort(collect(t.amount))` |
| `t.amount.stddev()` | `stddev(t.amount)` |

`t.x` is the field of the event of `t` that the match is of: its own under
`.each()`, the last that `t` took under `.longest()`. Where that field holds a
list, declare it (`event transfer: tags: [str]`): `count(t.tags)` is then
its length, as `len(t.tags)` is, and `sum(t[0].sizes)` the sum of the list
the first event holds, as `t[0].sizes.sum()` is without the declaration.

These functions read a whole match, in an operator after the last step. The
`where` of a step is judged on one event while the pattern still takes
others, and so are a `.where()` before a `->` and the `where` of a
`.not()`: they read `t.amount`, of
[each event of `t`](../guides/sase-patterns.md#each-event-waits-for-its-own) in
turn under `.each()` and of the last one under `.longest()`, and
`count(t)`, `t.LEN`, `t[0]`, `first(t)`, `collect(t)` or `sum(t.amount)` is
refused there (E054). Write the condition in a `.where()` after the last
step:

```vpl
stream ManyTransfers = login as l
    -> all transfer as t
    -> logout as o
    .within(10m)
    .longest()
    .where(count(t) >= 3)
    .emit(user: l.user_id, transfers: count(t))
```

A match keeps its events wherever it goes as it is, so these functions read
the same in the body of a function the stream calls, in the argument of an
aggregate and in a stream that reads the matches of this one:

```vpl
stream Bursts = login as l -> all transfer as t -> logout as o
    .within(10m)
    .longest()

stream Hourly = Bursts
    .window(1h)
    .aggregate(largest: max(sum(t.amount)), transfers: sum(count(t)))
    .emit(largest: largest, transfers: transfers)
```

After a `.select()`, an `.aggregate()` or an `.emit()` that names fields, an
event [holds those fields](syntax.md#the-names-an-event-holds) and no step.

A float is finite here too: `sum(t.amount)` of two amounts of 1.0e308, or
`stddev(t.amount)` of 1.0e200 and -1.0e200, has no value. The `.emit()`
leaves its field out and counts it in `values_left_out`, and a `.where()`
that reads it drops the match and counts it in `filters_without_value`.

`sum` and `avg` of a closure add the floats one by one: the sum of ten times 0.1
is 0.9999999999999999, where a window's `sum`, which adds exactly, gives 1.0.

### Kleene Aggregate Example

```vpl
# Detect large cumulative transfers
stream LargeTransfers = login as l -> all transfer as t .within(10m)
    .where(sum(t.amount) > 5000)
    .emit(user: l.user_id, total: sum(t.amount), avg: avg(t.amount))

# Detect location changes: compare the first and last login cities of a user
stream LocationChange = login as l -> all login where user_id == l.user_id as f .within(1h)
    .where(last(f).city != l.city)
    .emit(user: l.user_id, from: l.city, to: last(f).city)

# Detect distributed attacks from many distinct IPs
stream DDoS = scan -> all scan as s .within(1m)
    .where(distinct_count(s.source_ip) >= 3)
    .emit(target: s.target_ip, unique_ips: distinct_count(s.source_ip))
```

---

## Absence / Negation (Implemented)

The `.not(EventType)` operator invalidates active pattern runs if the forbidden event arrives. Use it for "A then B, but NOT C in between" patterns.

```vpl
# Order followed by shipment, but NOT if cancellation arrives
stream OrderShipped = order as o -> shipment as s .within(24h)
    .not(cancellation)
    .emit(order_id: o.order_id, status: s.status)
```

A `where` on the forbidden event reads the aliases a run has bound while
it waits: `.not(cancellation where order_id == o.order_id)`. The last
step's alias, `s` here, is bound as the match ends, so a `.not()` never
reads it, and `varpulis check` refuses one that does. A closure as the
last step is the exception: its run stays open after its first event. To
forbid an event after the last step, end a pattern with an absence,
`-> NOT X where ... within ...` (see
[Absence](operators.md#absence-not-b)).

"In between" is in time: a `cancellation` stamped at or after the run's
earliest event cancels the run whenever it arrives while the run is open,
and one stamped before it does not, unless the run then takes an event
stamped at or before it (the operands of an `and` that starts the pattern
come in any order). One stamped after the run's last event still cancels
the run if it arrives before that event (see
[Sequence](../guides/sase-patterns.md#sequence)).

---

## See Also

- [Syntax Reference](syntax.md)
- [Connectors](connectors.md)
