# VPL Syntax

## Comments

```vpl
# Single line comment

/* 
   Multi-line
   comment
*/
```

Code after a `/* */` comment goes on with the line where the comment
begins, whether the comment ends there or on a later line. When the comment
begins that line, the code is indented as the comment is: a comment before
some code changes nothing to the block that code is in. A line that begins
inside a string goes on with the line where the string begins.

## Lines and statements

A line ends at a line feed, alone or after a carriage return (`\r\n`). A
carriage return alone does not end a line.

A statement can go on over several lines. A line that starts with `(`, `[`
or `-` can start a statement, and can also continue the statement above
it: as a call, an index or a subtraction on the expression above it, or as
another part of the statement, such as `timer`'s duration or a `return`'s
value. The line's first code decides, past its blanks and a comment that
starts it. Indented further than the line where the statement above
starts, the line continues that statement:

```vpl
fn net(gross: float, fees: float) -> float:
    let net = gross
        - fees
    return net
```

A line is indented further when it starts with the same blanks as the
statement's line, tab for tab and space for space, then more. Indented no
further, the line is refused by the parser, so by `varpulis check` and at
load, at the line and column where it starts, when the grammar reads it as
a call, an index or a subtraction, or as another part the statement could
end without:

```vpl
fn net(gross: float, fees: float) -> float:
    let net = gross
    -fees
    return net
```

So is such a line when its blanks and those of the statement's line mix
tabs and spaces, neither starting with the other's.

Indent such a line further to continue the statement. To start a
statement, begin it otherwise. For a value, that is a `let` anywhere; in a
`fn`, `return` too; in a `fn` or a lambda's block, also the expression
written so that it does not start with the sign, as `3 * (a + 1)` for
`(a + 1) * 3`. At the top level, a statement holds no expression of its
own, so a `let` is the form there.

Inside its [block](#blocks), a line the statement cannot end without goes on
at any indentation: after `=`, an operator, or a keyword such as `and` or
`then`. So does a line inside a bracket the statement opened, and a line
that starts with a sign no statement starts with, such as `.`, `+` or `->`.

The body of a [declaration loop](#declaration-loops) (`for i in 0..3:` at
the top level) is copied once for each value, and a statement is whole in
one copy or whole outside the loop. A line of the body continues only a
statement of its own copy, whatever the line starts with, and a line after
the loop continues none of the body's. A line that goes on with a statement
in each copy is indented further than that statement. A loop's variable at
the start of a line counts as its value, `-1` for `{i}` when `i` is -1.

## Blocks

A line that starts with `fn`, `if`, `elif`, `else`, `for`, `while`, `event`,
`type` or `config` and ends with a colon opens a block. It is one line, from
that word to its colon, with what the word needs between them: a name, a
condition, or nothing for `else` and `config`.

```vpl
fn level(score: int) -> str:
    if score > 90:
        return "high"
    return "low"
```

The lines of the block are the lines of code under it that begin with the
same blanks as the first of them, tab for tab and space for space; the first
is indented further than the line that opens the block. A statement of the
block begins with those blanks and no more, and so does a field of an `event`
or of a `type` and an item of a `config:`; a line that goes on with the one
above it may be indented further. A line that begins with the same blanks as
the line that opened a block, or as the lines of a block further out, closes
the blocks between. Any other line of code is refused by the parser, so by
`varpulis check` and at load, with its indentation and that of the block it is
in or nearest to.

Here the last line, with six spaces, is in no block above it:

```vpl
fn level(score: int) -> str:
    if score > 90:
        return "high"
      return "low"
```

With eight spaces it is in the block of the `if`, and with four, as the `if`
is, it is after that block. With ten it is refused as well: the statements of
that block begin with eight.

A line that starts with `and`, `or`, `in` or `is` goes on with a statement. After
the last line of a block there is none to go on with, and it is refused: to
continue the last statement of the block, indent it further than that statement.

A blank line and a line that holds only a comment may be indented in any way,
and so may a statement of the program itself, which is in no block.

Where the word is a name, it opens no block: that of an argument, `event:` or
`while:` alone on a line with its value under it. `config:` opens one when the
line under it is an item, `name: value`.

## Variable Declaration

```vpl
# Immutable (recommended)
let name = "value"
let count: int = 42

# Mutable
var counter = 0
counter := counter + 1

# A constant
const MAX_RETRIES = 3
const API_URL = "https://api.example.com"
```

One declared `float` holds a float: `const LIMIT: float = 5` is 5.0
([An Integer in a `float`](types.md#an-integer-in-a-float)). One whose value is
of another type than the one it is declared with, `const PORT: int = "1024"`,
is refused (E018).

### Constants

A top-level `let` or `const` is a constant: wherever the program reads its
name, it reads its value, above or below its declaration. The value is made of
literals, of other constants and of operators, `ALLOWED + 1`, `PORTS[0]` or
`if STRICT then 5 else 50`, and is worked out when the program is read. Two
integers divide as integers there too: `95 / 100` is 0, and `95 / 100.0` is
0.95.

```vpl
const FAILURES = ALLOWED + 1
const ALLOWED = 4

stream ManyFailures = AuthEvent
    .where(status == "failed")
    .partition_by(source_ip)
    .window(5m)
    .aggregate(ip: last(source_ip), n: count())
    .where(n >= FAILURES)
    .emit(ip: ip, failures: n)
```

It is read by a stream, a pattern, a function, the parameters of a `connector`,
of a `.from()` and of a `.to()` (`url: API_URL`), and the text of an
[`.alert()`](#alert-notifications). `.select(user, LIMIT)` gives it under its
name, unless an event of the program declares a field `LIMIT`, or an `.emit()`, a
`.select()`, an `.aggregate()` or a function gives the event one: it gives that
field then. On the match of a `join()`, and on the event of an `.emit as T(...)`,
that holds a field `LIMIT`, it is refused (E018).

An entry of a constant is its value as well: `LIMITS.high`, `LIMITS["high"]`,
`PORTS[0]`. One that the constant does not hold, `LIMITS.hihg`, is refused where
a stream or a pattern reads it (E062), unless what is around it answers for a
missing value: a `??`, `coalesce()`, `is null`, an `or`, or a branch of an
`if`.

One whose value is computed, `let limit = to_int("5")`, has none to give: where
a stream, a pattern, a function or an operator reads it, it is refused at its
declaration (E055), and so is one that reads itself, or a `var`. Write its
value there, `let limit = 5`, or the expression where the name is read. One
whose expression has no value, `[1, 2][5]`, is refused as well (E062). A
`const` that nothing reads may be computed.

The engine gives each top-level `let`, `var` and `:=` its value when the program
loads, in the order they are written. One that reads a name without a value
yet, `let twice = base * 2` above `let base = to_int("5")`, is refused (E061).

A stream reads no `var`: its value can change. Its name is refused where the
event [holds no such field](#the-names-an-event-holds) (E055), and warned about
on an event from outside that is not declared with one (W055), and in a
function (W055), which keeps nothing from a call to the next.

A constant comes before a field of the same name: `.where(limit > 3)` reads
`const limit`, whatever the event carries. A stream that reads it so on an event
whose type declares a field of that name, on the match of a `join()` with such an
event, or on the match of a pattern that holds the field of a step under that name
(`t_amount`), gives a warning (W018), and so does one that reads `T` where an
`.emit as T()` gives such an event on. What binds the name closer wins: a sequence
alias (`as a`), a lambda parameter, a function's parameters and the names its body
gives a value, a block's own `let`; and `lower(x)` stays a call to `lower` even
next to a `let lower`.

A name says one thing. Two `let`, `const` or `var` of one name at the top
level are refused (E018), unless they are the same line twice, and so is a
field that an `event` declares twice, with two types. So is the name of a
constant, read where the event holds something else under that name: what an
`.aggregate()`, an `.emit()` or a `.select()` gives, in the stream, in one that
it reads or in a source of its `join()`; a step of the pattern or of the matches
that are read; and a field that the `emit` of a function gives after a
`.process()`, or that an `emit T(...)` or an `.emit as T(...)` gives and no
`event T` declares:

```vpl
const highest = 100

stream Sums = Sale
    .window(5)
    .aggregate(total: sum(amount))
    .where(total > highest)
    .emit(total: total)
```

Were the constant named `total`, the `total` of the `.where()` would say
either of the two: rename one of them. An alias says which: `s.total`, or
`Sums.total` after a `join()`, is the result. A constant given on under its own
name is the constant still: `limit: limit`, and in an `.aggregate()` also
`limit: last(limit)`, or `first`, `min` or `max` of it. A key is the name of a
field, and is refused where a constant has that name: `.partition_by(user)` next
to a `const user`. Every event has a `timestamp` and an `event_type`, and every
match has
[fields of its own](builtins.md#sequence-pattern-built-in-variables-implemented),
as `match_count`: a constant with one of these names is refused where it is
declared, once a stream reads that name where the event, or the match, has it.

A program holds a constant once, however many places read it or an entry of it: a
hundred streams that look a field up in a list of 10,000 addresses share the list.
Only a parameter that is no topic and the text of an `.alert()` have their own
copy. What constants read of each other in an expression, `[A, B]`, and what texts
read of them, is at most 1,000,000 values in a program: the name of a constant
alone, `const B = A`, and the path to an entry count for none. A constant nests
lists and maps 64 deep at most, as any value does. A program past either is
refused when it is read.

### What is read once, at load

Some arguments are read once, when the program loads: a `.within()`, a
window's size, slide and session gap, `.watermark(out_of_order: ...)`,
`.allowed_lateness()`, a pattern's `within`, and the period and
`initial_delay` of a `timer()`. Each is a duration literal, a constant that
holds one, or arithmetic on them (`2 * W`, `1h / 4`), which goes as anywhere
else: two integers divide as integers, `.window(3 / 2 * 2)` is a window of 2
events, and no duration goes below zero on the way. `varpulis check` warns about
a division that leaves a fraction out there (W063), with what keeps it:
`3 / 2 * 10s` is 10 seconds, and `3 / 2.0 * 10s` is 15. A number with no unit
(`.within(5)`), a `var` and a field are refused (E061, E102 for a timer). A
window's size may also be a whole number of events (`.window(100)`), and a
count window slides by a count (`.window(100, sliding: 10)`). A join's window
also takes `lag:`, read the same way, zero or more (`.window(1m, lag: 5m)`, see
[Joins](#joins)); any other window refuses it (E080).

## Stream Declaration

### Simple Stream

```vpl
# From an event source
stream Trades = TradeEvent

# With alias
stream T = Trades
```

### Stream with Filtering

```vpl
stream HighValueTrades = Trades
    .where(price > 10000)

# Multiple conditions
stream FilteredTrades = Trades
    .where(price > 1000 and volume > 100)
    .where(exchange == "NYSE" or exchange == "NASDAQ")
```

### What a condition is

A condition is true or false: a comparison, a call that gives one
(`contains(name, "x")`), a field that holds one, or several of them joined by
`and`, `or` and `not`. A program that writes something else for one is refused
when it loads (E060), with what to write:

| In place of | Write |
|---|---|
| `status == "failed" or "denied"` | `status in ["failed", "denied"]` |
| `.where(len(tags))` | `.where(len(tags) > 0)` |
| `user or "unknown"` | `coalesce(user, "unknown")` |
| `x > 5 or null` | `x > 5 or x is null` |
| `.where(x => x > 5)` | `.where(x > 5)` |

This holds wherever a condition is written: a `.where()`, a `.having()`, the
`where` of a source, of a step and of a `.not()`, an `if`, an `elif`, a
`while`, and the lambda of a `.filter()` or a `.pattern()`.

An operation on two values it does not take has a value on no event, and is
refused too (E062):

| In place of | Write |
|---|---|
| `(b.timestamp - a.timestamp) / 1000 <= 5s` | `b.timestamp - a.timestamp <= 5s` |
| `(x > 1) & (y > 2)` | `x > 1 and y > 2` |
| `(1 < x) < 10` | `1 < x and x < 10` |
| `sum(x > 7)` | `sum(if x > 7 then 1 else 0)` |

So is a comparison that says the same of every event: `count() == "5"` is true
on none, `count() != "none"` on each, and `count() in ["1", "2"]` looks for a
number among strings.

A field may hold a value of any kind, and so may what a function of the
program gives: nothing is refused for those. A name that an `.aggregate()`, a
`.select()` or an `.emit()` gives is what its expression gives, a number for
`n: count()`. Where constants alone decide a condition, as `LIMIT == "none"`,
what it leaves out may be written for another value of them, and is not judged:
the other side of its `and` or its `or`, as in
`LIMIT == "none" or n * 2 > LIMIT`, the branch of an `if` that it does not take,
the body of a `while` that it never enters (`while DEBUG:`), what follows an `if`
that always returns, and a stream whose `.where()` it makes false. The rest is
judged as anywhere. An operation on constants that has no value, as `100 / N`
for an `N` of 0, is refused wherever it stands. The entry that a constant does
not hold, as `LIMITS.eu`, is refused where nothing around it answers for one that
is missing: `LIMITS.eu ?? 10` loads, and so do `LIMITS.eu is null` and
`not LIMITS.eu`.

`varpulis check` warns about a field alone as a condition, `.where(active)`,
unless its event declares it `bool` (W061), and about `not` of a number or a
string (W060): `not len(tags)` is true on the events without `tags`, and has
no value on the others.

### Conditions without a value

A condition decides an event only when it is `true` or `false`. A field the
event does not carry, an order between values that do not compare (`"a" > 1`,
`n < 3` on a null `n`), a division by zero, an integer past the 64-bit
integers (`x ** 2` on a large `x`), a call that fails: the expression has no
value, nor has the condition that reads it, and the event is treated as not
matching. `errors * 100 / total > 5` has none for a `total` of 0. `null` is
a value, tested with `is null`, which holds for a null and for a field the
event does not carry; `==` and `!=` with `null` are refused (E064).
Otherwise `==` and `!=` have a value for any two values, two lists or two maps
among them (see [Comparison operators](operators.md#comparison-operators)), but
for a duration or a date beside a text that writes neither:
[what `==` holds equal](operators.md#what-is-equal-is-one-value) is one value for
`in`, one key and one element of a distinct count. `and` and `or`
read an operand without a value as false, and stop at the operand that
decides. `not` of a condition without a value holds, so `selection and not
filter` keeps the events that lack the filter's field; `not` of a value that
is not a boolean (`not n` on a number) has no value, so the event is dropped
and counted.

An event dropped for want of a value counts in the `filters_without_value`
loss counter: each event a `.where()` or a `.pattern()` matcher drops, and
each event the condition of a sequence step (`-> B where ...`, `-> NOT B
where ...`, `.not(B where ...)`) cannot judge for a run waiting there, once
however many runs it is offered to. An evaluation that is cut (a
user-function call nested too deep, its budget of steps or bytes spent, a
list or map nested past 64 levels; see
[What an evaluation may spend](#what-an-evaluation-may-spend)) counts in
`calls_cut` the same way, once per event at each operator. Both count
judgments: one event that several operators judge (the `.where()` of two
streams) can count at each of them. An event dropped because its key was cut
counts in both. An event
whose time fields hold no time in an accepted form counts once in
`times_unreadable` (see [The time of an event](#the-time-of-an-event)).
An event dropped for coming too late counts in `late_events`. Three places
count one:

- a stream that declares `.allowed_lateness()`, a join aside, drops, before
  reading it, an event stamped before its clock less that lateness. Its
  clock, whether it holds a window or not, is the slowest clock of the
  types feeding it, each held back by what the streams in between may
  still give, and by the patterns above it that time completes, less its
  `.watermark(out_of_order: ...)`. Its windows close on that clock, but
  where they wait for its own pattern (see
  [When windows close](../reference/windows-aggregations.md#when-windows-close)).
  The other streams of the event's type read it, those without
  `.allowed_lateness()` included. The lateness judges the event on the
  clocks as they are, and the event then moves the clock of its type as
  it would without the lateness: the first event of a type starts its
  clock even when every stream of the type drops it, so the windows that
  type feeds wait for it from then on. On a stream that reads the type of
  another stream's `.emit as`, it judges the events of that type that
  come from outside: the results of the stream above are not input
  events. It applies to input events only: on a stream that reads another
  stream (as its source, or a branch of a merge), it is refused when the
  program loads (E024). A step of a sequence or of a named pattern, or a
  `.not()`, that names a stream which only filters an event type reads that
  type ([Steps That Name
  Streams](../guides/sase-patterns.md#steps-that-name-streams)): the lateness
  drops a late event of it, and so does that of the stream it names, for the
  steps that name it;
- a join drops an event that comes further behind its sources' clocks than
  the join waits, whatever its sources are. Its `.watermark(out_of_order:
  ...)` and its `.allowed_lateness()` are part of that wait (see [How Long
  a Join Waits](../reference/joins.md#how-long-a-join-waits)). On a source
  with no operator, whose events the join takes as they come, neither would
  reach the join, and both are refused (E024): declare them on the join;
- at a time window (tumbling, sliding or session, partitioned or not), an
  event stamped before the end of a window that has given its result (for
  a session window, within the gap of a session that has given its
  result), or one that would open a window its stream's clock has already
  passed, goes in no window. So does, at a partitioned session window, an
  event stamped more than two gaps before the clock at which its key's
  window opened, the one the events before had reached: at the key's first
  event, or at its first event once the clock was more than three gaps past
  the last event of the key's last session.

It counts once per event at each place that drops it, each stream, each join
and each window; a late event sent to a side output does not count. A count
window takes every event, late or not. See
[When windows close](../reference/windows-aggregations.md#when-windows-close).

An event that a sequence's open run does not take because it is stamped
before the latest event the run holds counts in
`sequence_steps_out_of_order`, when the run could have taken it in a step:
once per event at each pattern, however many of its runs hid it. See
[Sequence](../guides/sase-patterns.md#sequence).

What a sequence whose steps each take one event, or are an `and` of such steps, reads
for a step, or for an absence at its end, stays until the sources of the steps before,
and of the other operands of an `and`, have come as far: about 100,000 events for a
program, and 10,000 for a step or an operand, several times the first where the types
are read one after another. Past that, the earliest go. A run that comes from before
one that has gone may take a later event, find none, or give the alert of an absence
that was answered. It counts in `late_runs_cut`. So does a run that waits past its
deadline, for an absence or in a closure that ends the pattern, because its events came
behind others of their type, and that ends at the pattern's maximum of open runs: it
gives its match though an event still to come could forbid it. See [Timeout
Handling](../guides/sase-patterns.md#timeout-handling). And so does a run whose closure ends
at an event that comes late, past the [twenty events](operators.md#the-kleene-event-cap) that
it lists: of the others it knows the last alone, and can hold more that came after that event.
So does one where the condition of that event reads the last event of the closure and does not
hold. So does a run whose closure ends at the event of an
[`until`](../guides/sase-patterns.md#until-an-event-until) that comes late, where what leaves the
closure is in no run: under `.stnm()` where the pattern begins with an event of the closure's type,
and in a pattern that is one closure.

A statement of a function body that decides on a value it lacks counts in
`statements_without_value`: an `if`, an `elif` or a `while` whose condition
does not hold for want of a value (it is not `true` or `false`, or it is
`false` because a part of an `and` or an `or` has none), a `for` over a
range whose bound has no value as an integer or over a value that is not a
list, a map or an integer, and a `:=`, a `var`, a `let` or a `const` whose
value has none. The count covers the statements a stream's operators run:
each counts once each time it happens, in the stream whose operator called
the function, a `.process()` included. A statement that runs as the program
loads, in a function that a top-level `var`, `let` or `:=` calls, counts
nowhere. What each statement does then is in [Conditions](#conditions).

A JSON event that holds more than an event can (a text of more than
262,144 bytes, a list of more than 10,000 elements) comes in without the
rest, and counts once in `inputs_cut`. See
[What one JSON event may hold](types.md#what-one-json-event-may-hold).

A Windows event that names no type has two names, its own (`WinEvent5145`) and
that of its log (`WindowsSecurity`), and takes one. Where streams of the program
read both, it takes its own, the streams on the name of its log do not see it,
and it counts in `events_by_one_name`. See
[JSON lines](../reference/cli-reference.md#json-lines).

A pattern holds at most 10,000 open runs, for each key with
`.partition_by()`, unless its host sets another number (`max_runs`). At that
number it lets go first of the runs that nothing can complete any more, then of
those past their `within` whose next event is not on its way: its source is in
time, or has been read over half of the `within` already. Where none can go, it
opens no new run. Each run that is not opened, and each that is let go of and
whose source then gives an event from between its start and its end, counts in
`runs_dropped`: the matches of those runs may be missing, and `max_runs` is what to
raise ([Timeout Handling](../guides/sase-patterns.md#timeout-handling)). Under
[`.latest()`](../guides/sase-patterns.md#latest-one-match-per-event), where none
can go, the first to have begun of those that wait for the same step make room for
the new run: they count in `runs_evicted` alone. A `timer()` whose clock
jumps over several of its deadlines fires once, for the latest, and each of the
others counts in `timer_periods_skipped`. One counter stays at 0 under
`varpulis simulate` and in a host of `Program`: `streams_reset`, which nothing
counts.

A join holds at most 1,000 events of a key for each of its sources. Past
it, each event it lets go of while a match could still take it counts in
`join_events_evicted`, once at each join: that match takes another event of
the source, or is not found. See
[Events Out of Order](../reference/joins.md#events-out-of-order).

An event of an `and` that waits for the operand it reads (`B where id == a.id`,
before the A) may miss its match when more of them wait than a run holds.
`and_events_evicted` counts each event that comes to a full run, once for each
stream that reads the pattern. See
[Both, in any order](../guides/sase-patterns.md#both-in-any-order-and).

At most 10,000 events wait for a stream to read what is due before them, unless
its host sets another number. Past it, the stream reads on without waiting, and
each event it reads before a result due before it counts in
`events_read_early`: what the two give in that order can differ from what they
give in time order. See
[What a stream reads first](../reference/windows-aggregations.md#what-a-stream-reads-first).

An event that a `.to()` does not give the host because the topic it computes
has no value counts in `outputs_without_topic`, once at each such `.to()`:
an output that goes nowhere (see
[The topic of a `.to()`](#the-topic-of-a-to)).

An expression without a value outside a condition leaves its value out,
and counts in `values_left_out`: each field an `.emit()`, a `.select()` or
an `emit` statement leaves out, a field the event does not carry
included, each key a map literal leaves out (`{"a": missing, "b": 1}` is
`{"b": 1}`), and each event an aggregate skips because the expression it
aggregates has no value there (`max(x ** 2)` skips an `x` whose square is
past the integers, and says so). An aggregate of a bare field (`sum(x)`)
reads the events that carry it with a value other than null, and counts
each one it skips because that value is not a number (a string, a bool,
NaN). An aggregate whose value is an
operation without one (`count() / count_distinct(k)` over no `k`), or a
float past the floats (`sum(x)` over two readings of 1e308, and
`1.0 / sum(x)` with it), is left out of the result and counted. After a
sequence, in an `.emit()` or a `.where()`, `collect(b.x)` counts each
event of `b` it leaves out of its list for want of `x`, and `sum(b.x)` and
the other numeric aggregates of a closure each value they skip. It counts
at each operator, so one event can count at several: a `.select()` field that a
later `.emit()` reads again counts at both, and an event that several
sliding windows hold counts at the aggregate of each. It counts in the
stream whose operator evaluated the expression, whatever that operator
is: a `.having()`, a sequence step's condition, a `.pattern()` matcher and
a `merge()` source's `.where()` included. A step's
condition counts a value it leaves out in the order below: once per event
in a part that reads the event alone, and once for each run that reads
any other part that leaves it out. The step reads the parts that read the
event alone whenever a run waits there, even when every run waiting hides
the event (see [Sequence](../guides/sase-patterns.md#sequence)). A run in
a closure waits at the closure and at the step after it, and a run before
an `or` waits at each alternative it is still open to (see
[Either](../guides/sase-patterns.md#either-or)): each of these steps reads
its parts that read the event alone, and they count, even when another of
the steps takes the event. In
`A as a -> all B where k == 1 -> B where status == "x" and price > a.limit`,
a run that holds a B waits at both steps, and a B without `status` that
the closure takes counts once in `filters_without_value` at the step after
it. That step reads its other parts before the closure takes the event, so
a B whose `status` is `"x"` and that has no `price` counts there too. A
step after the first that no run waits at reads nothing and counts nothing.

A step reads the parts of its condition joined by `and` in one order, and
stops at the first part that does not hold:

1. once per event, before any run reads anything: the `.where()` of the
   stream the step names, when it names one, then each part that reads
   the event alone (`region == "eu"`, `len(tags) > 3`), in the order
   written. When one does not hold, no run reads more;
2. then each run: each equality between a field of the event and a field
   of an earlier event (`id == a.id`);
3. its other comparisons of that kind (`price > a.limit`,
   `price > a.limit * 1.5`, `price > a.limit * -1.5`, `tag != a.tag`);
4. the rest: each other part, among them an `or` or a `not` that reads an
   earlier event, and a comparison with one that reads the field of the
   event after a name (`Order.id == a.id`, `m.user == a.user`).

An earlier event is one that a step before this one took: `a.id` names
the alias `a` of such a step. A step that binds the same alias again
still reads that event under it. Any other `name.field` reads the event
(`m.user`, a field of a map `m` the event carries).

A part reads the event alone when it names no earlier event and calls
only [built-in functions](builtins.md): `len`, `contains`, `abs` and the
others, `.filter()` and `.map()` among them when their lambda names no
earlier event. It gives every run waiting at the step the same verdict,
so the step reads it once. A part that calls a function the program
defines (`fn`) is read by each run, as one whose lambda names an earlier
event (`tags.filter(t => t == a.tag)`). An operand of an `and` that waits
for a sibling reads these parts as the event comes, and an event that they
refuse does not wait: once the sibling has matched, each run reads the
rest of the condition on the event it holds.

Each group keeps the order written. In
`-> B where region == "eu" and price > a.limit`, the step reads
`region == "eu"` once per event, then each run reads `price > a.limit`.
A B whose `region` is `"us"` counts nothing, with or without `price`. A B
without `region` counts once in `filters_without_value` when a run waits
at the step, however many wait, even if each hides it. A B in `"eu"`
without `price` counts once when a run reads `price > a.limit`. The stream's
`.where()` counts nothing at the step (see below). With many runs waiting,
the engine looks up the runs whose comparisons an event passes, and
visits every run for which one of them has no value: while no budget runs
out, what a step's condition counts is the same with 7 runs waiting as
with 8. The parts read once per event spend from the input event's budget
before any run. A run the engine does not visit spends nothing, so what a
budget cuts can differ with the number of runs waiting.

Those comparisons are the ones of 2 and 3: where many runs wait for the same
type, write the key as `id == a.id`. An event finds its runs by it, whereas
`Order.id == a.id` is read by each run that passed the comparisons before it.

In event time, a program restored from a snapshot gives what the program
that never stopped gives: the same results, in the same order, and the same
counts. This holds for a program just compiled and for one that went on past
the snapshot, while the budget of each input event lasts. Where it runs out,
it can do so at another run in each of the two, and each counts the cut. A
pattern at its maximum of open runs is another exception. Which of them make
room depends on how far behind each source comes, which a restored program
learns within a few events: until then it can let go of others. Those that made
room before the snapshot count no more. A snapshot keeps the runs in the order
the engine created them, with their start, their deadline and the time of each
event they hold to the nanosecond.
A window keeps its times to the nanosecond too, and a join the clock of each
source and each key's events in the order it took them. This holds for the
snapshots this version writes: one written by an earlier version keeps some
of these times to the millisecond, and a run it holds goes where it took an
event that a condition written after the pattern refuses, since it can give no
match that meets the condition. Under processing time
(`VARPULIS_SASE_TIME=processing`), a deadline follows the wall clock,
which goes on while the program is stopped, so a restore can give other
matches.

A snapshot of v0.11.0 holds no deadline of a run and no clock. Each run
it holds restores with a deadline of the time mode the program runs on.
In event time, the run starts at the event that opened it, or at the
earliest event that an `and` opening the pattern took, and ends one
`within` later: the `within` the pattern gives a run that event opens,
whether or not the program's conditions open one on it. A run that went
through one alternative of an `or` is dated by that alternative, even
when its first event opens a run in another one too. With no `within`,
the run has its start alone. Under processing time, it ends one `within`
after the restore.

An event of the snapshot stamped outside the range of the clocks has no
usable time, and counts in `times_unreadable`: it is placed at the latest
time read of its type that the restored runs hold, whatever their
pattern, else of any type they hold, else at the restore's time. Read
live, such an event goes to the latest time the engine read of its type,
else of any type, else to its arrival. The snapshot keeps none of those
times, and the restore knows only the times its runs hold: where the
time reading the event live uses is in no run, or a run holds a later
one read after the event, the restore places the event elsewhere.

A run at the step before a negated step waits out the absence from the
restore on. v0.11.0 does not watch a negated step: a forbidden event
that came before the snapshot does not end the run, which raises its
alert all the same. The end of the input raises each absence whose
deadline is passed by the latest time read of the events the restored
runs hold, or, since the restore, of the types feeding the pattern or of
the events and results the pattern reads, those the end of the input
gives included.

A `.pattern(name: events => condition)` matcher is such a condition, on the
events of the window before it in its stream, which it lets through or
drops together; with no window before it, on each event alone. `events` (or
the lambda's own parameter) is a list of maps, one per event, with its
fields and its `event_type`. Its body decides as a
`.where()` does: `len(events) > 3 or first(events).severity == "critical"`,
`not (len(events) > 5)`, `events[0].n == 1`.

A condition decides the same way in a `.where()` and on a step, user
functions included. A step that names a stream which only filters
(`stream Failed = Auth.where(status in ["failed", "locked"])`, then
`Failed as f -> ...`) takes the events of its source that the stream lets
through ([Steps That Name
Streams](../guides/sase-patterns.md#steps-that-name-streams)), and leaves to
it the count of those it cannot judge. The steps that name the stream,
however many they are, share one reading of its conditions for an event,
beside the stream's own. Either one counts in `calls_cut` when it goes past
what the input event has left ([What an evaluation may
spend](#what-an-evaluation-may-spend)). The `.watermark()` of such a stream
holds that type back in the clock of the stream that has the step, the
deadlines of its pattern included. Those of a filter and of the filter it
reads add up; where several steps read one type so, the longest of them
holds it.

A closure reads its first event once (`all B where v > x.v as x`, before
the closure gives `x` a value). When the event the step before took
carries every field the condition reads through `x`, the condition reads
that event under `x`: `.increasing()` and `.decreasing()` compare the
first event with it. Otherwise, and when no step comes before, a read of
`x` is unknown. A [key](../guides/sase-patterns.md#one-run-per-trend) of
the closure, `t == x.t` alone or joined to the rest by `and`, is read on
the event before whether it carries `t` or not: after an `A` without `t`,
`A as a -> all B where t == b.t as b` takes no `B`. An arithmetic, bitwise,
comparison or membership operator other than `is` has no value when an
operand has none, whatever `x` holds, and `<`, `<=`, `>`, `>=` and the
arithmetic and bitwise operators have none when an operand is `null`:
`v > x.v` and `(v - x.v) > 0.0`
have none for an event without `v` and for one whose `v` is `null`, and
`(k & x.k) == 0` and `k in [x.k, 2]` have none for an event without `k`.
Such an event is not taken, as at the closure's later events. `and`,
`or`, `not` and `if` combine in three-valued logic. An `if` reads its
condition and its branches by their value, as at the closure's later
events: a condition that is true or false takes its branch, one without
a value gives the `if` none, and under an unknown one the `if` is what
both branches are when they agree, and unknown otherwise. Read for its
value, an `and` is false when an operand has none. For an event without
`flag`, `if flag > 0 then v > x.v else true` has no value, and
`if flag > 0 and v > 0.0 then v > x.v else true` takes `else`. The parts
are read in the order a step reads them, those that read the event alone
first, once per event: `and` stops at its first part that is false
whatever `x` holds, and `or` at its first true one. The event is taken
unless the condition is false whatever `x` holds. Any other expression
that reads `x`, a function call among them, is unknown as a whole, and
counts nothing. A part without a value that makes the condition false
counts the event once in `filters_without_value`, as at the closure's
later events.

### The time of an event

There is one clock: an event's time, the one `.within()`, windows and
timers use. `timestamp` reads it, in epoch milliseconds, and
`alias.timestamp` reads a captured event's, in a `.where()`, a step's
condition, an `.emit()` and an `.aggregate()` (`first(timestamp)`), as do
a closure's `first(b).timestamp`, `last(b).timestamp` and
`b[0].timestamp`:

```vpl
stream Slow = Request as req
    -> Response where id == req.id and timestamp > req.timestamp + 2s as resp
    .within(1m)
    .emit(id: req.id, ms: resp.timestamp - req.timestamp)
```

A difference of two times is a number of milliseconds too. A duration and a date
stand beside either as they are: `resp.timestamp - req.timestamp <= 2s`,
`timestamp >= @2026-01-01` (see
[Durations and Dates](operators.md#durations-and-dates)).

After a join, `Order.timestamp` reads the time of the event that the source
`Order` gave the match (see
[The Times of a Match](../reference/joins.md#the-times-of-a-match)).

An event gets its time from the first of these fields that holds one in
an accepted form, and in no other form:

| Field | Accepted form |
|-------|---------------|
| `@timestamp` | RFC 3339, with `Z` or an offset: `2026-11-29T10:00:01Z` |
| `timestamp` | an integer, epoch milliseconds, or RFC 3339 |
| `ts` | an integer, epoch milliseconds |
| `UtcTime` | RFC 3339, or `2026-11-29 10:00:01.000`, which that field gives in UTC |
| `TimeCreated` | RFC 3339 |

No other form is guessed: not a date without an offset, epoch seconds,
nanoseconds, a float, or a number in a string. An output carries its time
under `timestamp`, which comes before `ts`: one with a `ts` of its own is
read back at its time.

A time in an accepted form counts only inside the range of the engine's
clocks, nanoseconds since the epoch in a 64-bit integer: from
`1677-09-21T00:12:43.145224192Z` to `2262-04-11T23:47:16.854775807Z`.
Outside it, in any form (epoch milliseconds, RFC 3339 up to the year 9999,
`UtcTime`), the field gives no time, as a form that is not accepted does,
and the next field is read. Earlier releases took such a time: an
`@timestamp` in the year 3000 moved the clocks to the year 3000.

An event with none of these fields is placed at its arrival time. An event
with one, but none in an accepted form, is placed at the latest time the
engine has read of its type, else at the latest time it has read of any
type, else at its arrival time. Its own type comes first because windows and the
watermark go by type: at a later time of another type, it would make the
next events of its type late. Only the event types the program reads
count, and a `timer()` fire does not. `timestamp` has no value on it, and
it counts in the `times_unreadable` loss counter. Naming the field that
holds the time, or its format, is not possible yet.

No event is read at a time later than its arrival, where the engine is told
when it came: nothing happens after it has come. A host that embeds the engine
gives the arrival with the event (`Program::feed_json_at`,
`Program::feed_at`): the time its bus stored the message, say, which is the
same however late the message is read.

| The event's fields and its host give | With an arrival | Without |
|---|---|---|
| a time before the arrival, however far back | that time | that time |
| a time after it, from a clock that is ahead | the arrival | that time, or now under an idle grace |
| no time | the arrival | now |
| none in an accepted form | as above, and never after the arrival | as above |

That time is the event's from then on, and `timestamp` reads it. The arrival is
no field: no rule reads it. The fields stay as they came: an event that a program
passes on whole has the time it was read at under `timestamp`, and its own
`@timestamp` beside it, a day ahead still, which whatever reads it next takes
first.

What a machine whose clock is ahead sends is read when it comes, and what the
others send at its own time, which is before it comes. So an event of theirs that
is still on its way as the first one is read comes behind it, and can come too
late, by no more than the time it takes to come. `.watermark(out_of_order: 5s)`
covers that, as it does any event out of order.

An event stamped more than a minute after it came counts in the `times_ahead`
loss counter: the clock of what stamped it is ahead, or the field is not when
it happened. Under an idle grace
([When windows close](../reference/windows-aggregations.md#when-windows-close)),
an event that comes without an arrival has come as it is fed, by the clock of
the machine. With neither, as in `varpulis simulate`, an event keeps the time it
is stamped, and one stamped a day ahead takes the clock of its type there.

An event file has a clock, which stands for the arrival: an event with none
of these fields is at the time of the line before it. An `@` or a `BATCH`
gives the time in place of the fields, and one past 2262 gives none. See
[The time of a line](../reference/cli-reference.md#the-time-of-a-line).

An event with no usable time moves no type's clock, no watermark and no
sequence's watermark, so a replay does not jump to the present, and the runs
and windows it does not join keep their times. The ones it joins go by the
time it was given, which is a guess. At another type's time, or at its
arrival when nothing has been read yet, it can be hours off, and a
`.within()`, an absence or a window judges the event on it. The order of
a sequence's steps does not: a run takes the event, and a `.not()` judges
it, in the order it arrives, and the event moves no run's time. A time
window files it at that time and moves no clock: when the time is ahead of the
others, its window closes when the clock gets there, or at the end of
the input. A join that takes the event moves its own clock to that time,
and evicts the events it holds that the time puts outside its window.

An event that takes its time from such an event has no usable time
either: the event of an `.emit()`, an event a `.process()` function
emits, the event of a stream that passes events on, the match event of a
sequence it completes. It does not count again, and the match's
`match_duration_ms` and `match_rate` have no value when either end has
no usable time. A window's result keeps the window's time.

An event that leaves the engine with no usable time, to an output, a
sink or a log, carries the field `@time_unreadable: true`, and its
`timestamp` is the time the engine placed it at. The field is present only
then. It marks the emit the event triggers, and every match that holds the
event: a match it opens and another event completes, and an absence it
starts, rest on its guessed time, since their `within` judged it there. A
window result that counts it carries no mark.

A match event is at the latest of the time that completed it and the times
of the events it holds: an event placed at its type's time can be behind
an event of another type that the match took before it.

On input the field is read the same way, so an engine that reads another
engine's output keeps the state: an event that comes in with
`@time_unreadable: true` has no usable time, whatever its time fields
hold, and is treated as an event whose time fields gave none. Any other
value of this reserved field is ignored, and an output drops it.

A host that embeds the engine can give each payload a time it knows
(`Program::feed_json_with_time`, with a `TimeHint`): when the log that
carried the payload wrote it, or a time it read from a field its operator
named. As a fallback, that time comes after the time fields. An event
with no time field takes it instead of its arrival time, so a backlog read
after an outage keeps its order and spacing. An event whose time fields
hold none in an accepted form takes it too: it then has a usable time and
no mark, and it counts in the `times_unreadable_replaced` loss counter
instead of `times_unreadable`, since its fields still need fixing. An
event that comes in with `@time_unreadable: true` keeps the mark and has
no usable time: the time a log wrote an engine's output says nothing of
when the event happened. As an override, the host's time is the event's
whatever its time fields hold. They are not read for a time, and an
`@time_unreadable: true` the event comes in with is dropped. A time before
1677 or after 2262 is no time: the event is read as with no hint.

A `timestamp` field that differs from the event's time, as epoch seconds
next to `@timestamp`, is shadowed: `timestamp` reads the event's time, and
the field cannot be read under that name.

### The type of an event

`event_type` reads the type of an event, in every place where `timestamp`
reads its time: in a condition, as the key of a `.partition_by()`, in what
an aggregate reads, of an event that a step took (`req.event_type`,
`first(b).event_type`, `b[0].event_type`), and of the event that the source
of a join gave (`Order.event_type`). The type of a result is the name of its
stream. The event of a `timer()` has the type `Timer_` and the name of its
stream, `Timer_Beat` in `stream Beat = timer(1m)`. `Beat` reads that type:
a stream below it that gives `Timer_Beat` events is in a circle with it,
which is refused (E042).

```vpl
stream PerType = merge(Login, Logout)
    .partition_by(event_type)
    .window(1h)
    .aggregate(n: count())
    .emit(kind: event_type, n: n)
```

A field named `event_type` comes before the type. A result holds one when
its `.emit()` [names one](#the-names-of-output-fields). An event read from
JSON holds none: that key gives its type.

On the match of a sequence, `a_timestamp` and `a_event_type` read what
`a.timestamp` and `a.event_type` do, as `a_x` reads `a.x`. An event given as
a value, by `first(b)`, `last(b)`, `b[0]` or `collect(b)`, is a map of its
fields, with its time under `timestamp` and its type under `event_type`, as
these names read on the event itself: `first(b)` of an event
`B { v: 5.0 }` gives `{v: 5.0, timestamp: 1767261601000, event_type: "B"}`.
It has no `timestamp` when the event has no usable time.

The type a step reads is that of the event it took. A step on a stream that
only filters takes the events of that stream's source: with
`stream Hot = Reading.where(celsius > 80.0)`, `h.event_type` is `Reading` in
`Hot as h -> Reset`, and in a pattern that has this step. To tell such events
from others, name what the condition says, `h.celsius > 80.0`, and not the
stream: `h.event_type == "Hot"` never holds, and gives a warning (W065). A
`.select()`, an `.emit()` or a window in `Hot` gives events of its
own: the step takes those, and `h.event_type` is `Hot` ([Steps That Name
Streams](../guides/sase-patterns.md#steps-that-name-streams)).

### Field names that are not identifiers

A field is read by its name, and a name is letters, digits and underscores,
other than the keywords `if`, `then` and `else`. Web
servers and proxies log in the W3C extended format, whose fields are called
`cs-uri-query` or `sc-status`; write such a name between backticks, wherever
an expression reads a field, bare or after a dot:

```vpl
stream WebShellProbe = Proxy
    .where(`cs-method` == 'POST' and contains(lower(`cs-uri-query`), 'cmd='))
    .emit(client: `c-ip`, query: `cs-uri-query`)

stream LoginThenProbe = Login as l
    -> Proxy where `c-ip` == l.ip as p
    .within(10m)
    .emit(user: l.user, query: p.`cs-uri-query`)
```

A dot between backticks is part of the name: `` `source.ip` `` is a field of
that name, where `source.ip` is the field `ip` of `source`. The matches of a
[join](../reference/joins.md#a-match-as-it-is) have such fields.

An emitted field takes such a name between backticks too,
`` .emit(`c-ip`: ip, `if`: flag) ``, and so does a field of an `event` or of a
`type`, `` `cs-uri-stem`: str ``. The other names you give (streams, aggregates)
stay identifiers.

### The names of output fields

An output carries its type under `event_type`, the event's time under
`timestamp`, and the fields its list names, each key once. A field named
`timestamp` would be left out of it, so it is refused (E048): name it
otherwise, `event_time` for example. `.select(timestamp)` is told to leave
it out, since the output always carries the event's time. A list that
names one field twice would keep the last, and is refused too (E049), with
the place of both. Both hold in `.emit()`, `.emit as T()`, an `emit`
statement, `.select()` and `.aggregate()`.

A field named `event_type` is the type the output is published with:
`.emit(event_type: "SigmaAlert", host: Hostname)` is published as
`{"event_type": "SigmaAlert", "timestamp": ..., "host": ...}`, with the
value as it is. Inside the engine the event keeps its own type: the
stream's name, `T` after `.emit as T()`, or the type a function's `emit`
gave it in a `.process()` (see
[What a `.process()` gives](#what-a-process-gives)). A stream that reads
it names that type, and a host finds it in `Emit::event`.

A stream that reads that type is below the stream that emits it, as when
it reads the stream by its name. Its clock waits for the types feeding the
stream above, and the windows, the absences and the outer joins above close
first, so what they give reaches it before its own windows and absences close
([When windows close](../reference/windows-aggregations.md#when-windows-close)).
When events of that type also come from outside, it waits for their clock
as well, whether the type is `T`, a type a function emits or the stream's
name.

### The names an event holds

An event from outside may carry any field, declared or not, so a read of any
name loads. After an operator that gives names, the event holds those and no
other:

| After | The event holds |
|---|---|
| `.select(symbol, total: price * volume)` | `symbol` and `total` |
| `.aggregate(n: count())` | `n`, and the key of `.partition_by()` |
| `.emit(user: name)`, for a `.to()` after it and the streams that read this one | `user` |
| [`.emit()`](#an-emit-that-names-no-field), for the same | what it held before |
| the last step of a sequence | the fields of each step under its alias (`a.x`), the key of `.partition_by()` under its own name, and the [match's own](builtins.md#sequence-pattern-built-in-variables-implemented) |
| `join(Order, Payment)` | the fields of each source under its name (`Order.id`), and those of the first source that carries them (`id`) |

Its `timestamp` and its `event_type` are read everywhere. A read of another
name has no value on any event, and is refused when the program loads
(E055), with the names the event holds. So is a `.window()` or an
`.aggregate()` by a key that a `.select()` before it leaves out: it would
take no event.

```vpl
stream Failures = Login
    .where(ok == false)
    .emit(user: user, host: host)

stream OnDatabase = Failures
    .where(host == "db1")
    .emit(user: user)
```

Without `host: host` in the `.emit()` of `Failures`, `OnDatabase` is
refused: no event it reads has a `host`.

An event of a `merge()` holds what its branch gives. A bare name is read of
whichever branch gives it, and `Failed.reason` of the events that come from
the branch `Failed`: it has no value on the others. A field that `Failed` does
not give is refused. The events of a branch declared in the merge keep the
name of what it reads: `Trade.price` for `stream Big = Trade .where(...)`.

The match of a join holds the fields of each source under the source's name,
`Payment.amount`, and under their own those of the first source that carries
them. A name of no source, and a field that a source does not give, are refused
as above; [what a match does not hold](../reference/joins.md#names-a-match-does-not-hold)
says which of them load where a source comes from outside.

Where the names cannot be told, any is accepted: after a `.score()` or a
`.process()`, and in the events of a type that an `event` declares.
So are those of a stream whose name an `event` declares too:
declare it when events of that name also come from outside. Those of a type
that a function emits (`emit Note(...)`) and no `event` declares may come
from outside as well, so a name that no function gives it loads, and
`varpulis check` warns about it (W055). It warns in the same way about a field
that `event Alert` declares and that an `.emit as Alert(...)` of the program
leaves out, where a stream reads it: give it there, or declare that it may be
missing, `score: float?`.

`true`, `false` and `null` are written so. `True`, `None` and `NULL` are names
of fields, and refused unless an event declares one (E055).

#### An event by its name

The alias of a step, alone, is the event that the step took, as a map of its
fields:

```vpl
event Order:
    id: int
    amount: float

event Payment:
    order_id: int
    paid: float

fn is_large(order: any) -> bool:
    return order.amount > 1000.0

stream Settled = Order as o -> Payment where order_id == o.id as p
    .within(1h)
    .where(is_large(o))
    .emit(order: o, paid: p.paid)
```

The map has the `timestamp` of the event, in milliseconds, and its `event_type`:
it is what `last(o)` gives. `o["amount"]`, `keys(o)` and, for a name that is
computed, `get(o, name)` read it, and `o == p` compares two. An alias that took
no event, one side of an `or`, is null: `p is null` holds, and `.emit(paid: p)`
leaves the field out, as it does any value that is not there.

The body of a function reads the fields of the event it is called for, beside
its parameters, and no event by its name (W055): give it the event as a
parameter, as `is_large(o)` does.

Other names are an event in the same way: on the match of a join, that of a
source, `Payment is null` in a `left_join`; the alias of the event that a stream
reads and, once it is declared, its type; in the condition of a step, the type
of the event it judges, `Payment where is_large(Payment) as p`. `m.o` is the
event of the step or of the source `o` in the match that `m` is: of the stream
`m`, of one read `as m`, or of a step `m` that took it. `m.o.amount` is a field
of it, and `sum(m.o.amount)` what `sum(o.amount)` is on the match itself. Of a
closure `b` of that match, `m.b.x` is of the last event, and `count(m.b)`,
`first(m.b).x`, `m.b[1].x` and `sum(m.b.x)` read them all. The match `m` itself
is a flat map, with `o_amount` and no `o`: give a function `m.o`.

The alias stands for the event until an operator gives other fields. After
`.select(total: o.amount)`, `o` is refused (E055): give the event there too,
`.select(order: o, total: o.amount)`, and read `order`. `.select(o)` is
`.select(o: o)`.

The alias of a closure, `all Order as o`, is several events, and is refused
alone (E055): `last(o)` is the last of them, `collect(o)` their list and
`count(o)` how many. Refused too are the alias of a `NOT`, which takes no event,
and, in the condition of a step, its own, which is bound once the event is
taken, and that of a later step.

A field of the event at hand comes first, where its type declares one of that
name, an operator gives it, or every event has it, as `timestamp`. So does the
key of a pattern: in a condition of a named pattern, that of its own
`partition by`, and not of a stream that reads it. Else the events may still
carry such a field, and what is around the name tells which of the two is read.
For the event that a stream or a step reads `as user`:

| `user` alone | Its type is declared, without `user` | Nothing declares its type |
|---|---|---|
| Given to a function of the program, or as a value under another name: `is_valid(user)`, `.emit(login: user)` | the event | the event |
| Tested for null, read by a key or by a built-in function, given under its own name: `user is null`, `user ?? 0`, `user["id"]`, `len(user)`, `.emit(user: user)` | the event | the field (W055) |
| Compared or computed with: `user == "ann"`, `user + "@"` | the field (W034) | the field |

Declare the field in the `event` when your events carry it. In
`Login as user -> Action where user is null as a`, with no declaration of
`Action`, `user` is the field of the action, and `varpulis check` says that it
could be the step (W055). Declare `Action` to read the event, or test one of its
fields, `user.id is null`. The name of a type that nothing declares is a field in
each of the forms of the first two rows (W055).

#### A name before a dot

Before a dot the alias comes first. `user.id` is the first of these that there
is, in every expression:

1. the entry `id` of what the program binds to `user`: a parameter of the
   function or of the lambda, or a variable of the function, which a loop that
   binds it reads above its `let` too, as the pass before left it;
2. the field `id` of the event of the step `user`, of the source `user` of a
   join, or of the event that a stream reads `as user`;
3. the field of the event whose one name is `user.id`;
4. on an event of the type `user`, its field `id`;
5. the entry `id` of the map in the field `user` of the event.

The first two decide: where the event of the step `user` has no field `id`,
`user.id` has no value, and no other field is read in its place. A field
`user_id` is none of these, and is read as `user_id`. In the body of a function,
a name that no match of a join it is called for holds is refused where the body
reads it.

### Stream with Projection

```vpl
stream SimpleTrades = Trades
    .select(
        symbol,
        price,
        total: price * volume
    )
```

### Stream with Temporal Window

```vpl
# Tumbling window (5 minutes)
stream WindowedTrades = Trades
    .window(5m)
    .aggregate(
        count: count(),
        avg_price: avg(price)
    )
    .emit(count: count, avg_price: avg_price)

# Sliding window (5 min, slide 1 min)
stream SlidingMetrics = Trades
    .window(5m, sliding: 1m)
    .aggregate(volume: sum(volume))
    .emit(volume: volume)
```

### What comes after `.emit()`

A stream outputs each event its `.emit()` makes, as it makes it. An
operator that computes, written after `.emit()`, would act on nothing the
stream outputs: `.where()`, `.select()`, `.window()`, `.aggregate()`,
`.having()` and a second `.emit()` there are refused (E023). So is
`.partition_by()` on a stream without a sequence, where it would partition
nothing. Write them before `.emit()`. After it come `.to()`, `.print()`,
`.log()` and `.alert()`, which act on the emitted events.

### An `.emit()` that names no field

`.emit()` outputs each event as it is, under the stream's name: with its
fields and its time. A stream that reads this one finds the same names.

```vpl
stream TooHot = Reading
    .where(celsius > 80.0)
    .emit()

stream Alarm = TooHot
    .where(celsius > 120.0)
    .emit(sensor: sensor)
```

After a `merge()`, each event has the fields of its own branch. After a
sequence, the output is the match: the field `x` of the step `a` as `a_x`,
the time and the type of its event as `a_timestamp` and `a_event_type`, the
key of the pattern's `.partition_by()` under its own name, and the
[match's own](builtins.md#sequence-pattern-built-in-variables-implemented).
Of a closure, these are the fields of the event that the match is of: its own
under `.each()`, the last one under `.longest()`. The output
does not say how many it took, nor what the others were: name that in the
`.emit()`, `n: count(b)` or `first: first(b).x`. After a join, the output is
[the join's match](../reference/joins.md#a-match-as-it-is).

Inside the program a match keeps the events it is made of wherever it goes
as it is, past an `.emit()` that names no field, a window, a `merge()` or a
[`join()`](../reference/joins.md#a-match-as-it-is). A
stream below reads `b.x`, `count(b)`, `first(b).x` or `sum(b.x)` off it as
the pattern's own stream does. A step may be named through its match: `m.b.x` is
`b.x`, and `count(m.b)` is `count(b)`. The match `m` is the source that a stream
reads as `m`, the match that a step `m` took, or a source `m` of a join; a
stream's own name does as well, `Matches.b.x`.

A `.to()` with no `.emit()` before it gives the host the same, and a
`.print()` or a `.log()` that names no value writes the same.

## Multi-stream Aggregation

```vpl
stream BuildingMetrics = merge(
    stream S1 = SensorEvent .where(sensor_id == "S1"),
    stream S2 = SensorEvent .where(sensor_id == "S2"),
    stream S3 = SensorEvent .where(sensor_id == "S3")
)
.window(1m, sliding: 10s)
.aggregate(
    avg_temp: avg(temperature),
    min_temp: min(temperature),
    max_temp: max(temperature),
    sensor_count: count(distinct(sensor_id))
)
.emit(
    avg_temp: avg_temp,
    min_temp: min_temp,
    max_temp: max_temp,
    sensor_count: sensor_count
)
```

An event that two branches take comes twice or once, by where the branches
are declared. Two streams of their own each give a result, and the merge
takes both. Branches declared in the merge are tried in order, and the first
that takes the event keeps it:

```vpl
stream Large = Payment
    .where(amount > 10000)

stream Abroad = Payment
    .where(country != "FR")

# A large payment from abroad counts twice.
stream Results = merge(Large, Abroad)
    .window(1h)
    .aggregate(n: count(), total: sum(amount))
    .emit(n: n, total: total)

# And once here, as a large one.
stream Payments = merge(
        stream Big = Payment .where(amount > 10000),
        stream Foreign = Payment .where(country != "FR")
    )
    .window(1h)
    .aggregate(n: count(), total: sum(amount))
    .emit(n: n, total: total)
```

## Joins

A join names its sources, event types or streams, keys each by one field in
`.on()`, and keeps their events for its `.window()`. The window may set the
join's lag: `.window(5m, lag: 10m)` lets a source run behind the newest by up
to the lag and the window, and the lag is one window when it sets none. The
result gives each field under its source, and `OrderEvent.timestamp` is the
time of that source's event.

### Inner Join

```vpl
stream EnrichedOrders = join(OrderEvent, CustomerEvent)
    .on(OrderEvent.customer_id == CustomerEvent.id)
    .window(5m)
    .emit(
        order_id: OrderEvent.id,
        customer_name: CustomerEvent.name,
        amount: OrderEvent.amount
    )
```

### Outer Joins

```vpl
# LEFT JOIN: every order, with its payment, or alone when none can come any more
stream WithPayments = left_join(OrderEvent, PaymentEvent)
    .on(OrderEvent.order_id == PaymentEvent.order_id)
    .window(5m)
    .emit(order_id: OrderEvent.order_id, paid: PaymentEvent.amount)

# RIGHT JOIN: every payment, with its order, or alone when none can come any more
stream AllPayments = right_join(OrderEvent, PaymentEvent)
    .on(OrderEvent.order_id == PaymentEvent.order_id)
    .window(5m)
    .emit(order_id: PaymentEvent.order_id, order_amount: OrderEvent.amount)

# FULL JOIN: the events of both sides, in pairs or alone
stream Reconciliation = full_join(OrderEvent, PaymentEvent)
    .on(OrderEvent.order_id == PaymentEvent.order_id)
    .window(5m)
    .emit(order_id: OrderEvent.order_id, payment_ref: PaymentEvent.order_id)
```

An event alone comes out once, when nothing can match it any more, dated at its
time plus the window. The side with no match gives its key as `null` and none of
its other fields: test it with `is null`. An outer join has two sources; a
third is joined to the result.

See the [Joins Reference](../reference/joins.md) for complete semantics and the [Outer Joins Tutorial](../tutorials/outer-joins-tutorial.md) for step-by-step examples.

## One program, one thread

A program runs on one thread. `context` declarations, `.context()` and the
`context:` of an `.emit()` parse, and every load refuses them (E101). To use
several cores, run several programs: in Vejas, each is a `detect` unit.

## Functions

```vpl
fn calculate_total(price: float, quantity: int) -> float:
    return price * quantity

fn is_valid_order(price: float, quantity: int) -> bool:
    return price > 0 and quantity > 0

stream ValidOrders = OrderEvent as o
    .where(is_valid_order(o.price, o.quantity))
    .emit(id: o.id, total: calculate_total(o.price, o.quantity))
```

A function takes the fields it reads, each a parameter, or a whole event, by its
alias: `is_large(o)` in [An event by its name](#an-event-by-its-name). It
is called by its name, with as many arguments as it has parameters:
`calculate_total(price, 3)`. An argument may carry the name of the parameter
at its place, `calculate_total(price: cost, quantity: 3)`: arguments are read
in order. A built-in function is a method too, `name.upper()` for
`upper(name)`; a function of the program is not. A parameter and a result
declared `float` are floats: `calculate_total(12, 3)` is 36.0
([An Integer in a `float`](types.md#an-integer-in-a-float)).

A name of its body that is no parameter and no variable of it is a top-level
constant, or else what the stream that calls the function reads by that name:
a field of the event, the alias of the source, a step of the match. It is
never a parameter or a variable of what calls the function. A parameter comes
before all of these, and so does that of a lambda: in
`collect(b).map(b => b.x)`, `b.x` is of each event of the list.

A call of a function that does not exist (E050), or with other arguments or
other names than it takes (E051), an aggregate with nothing to compute from
(E053), as in `.having(count() > 2)`, and the events of a step read in the
condition of a step (E054), as in `-> Logout where count(t) > 2`, are
refused when the program loads, in every expression of the program. See
[How a Function Is Called](builtins.md#how-a-function-is-called).

A function may call itself or another function, up to 256 calls deep, the
same in every build; 64 in WebAssembly (the browser playground, wasm
embedders). A call nested deeper is cut, and the cut
fails the whole evaluation that made it, not only that call: no
`coalesce`, `is_null` or `??` sees it as a value, and no `:=` keeps an old
value in its place. The `.where()` and the `.select()` drop their event,
the `.emit()` emits nothing, a `.process()` call emits none of what it had
emitted, and the evaluation counts in the `calls_cut` loss counter. An evaluation that spends its
budget is cut the same way (see
[What an evaluation may spend](#what-an-evaluation-may-spend)).
WebAssembly has the lower limit because its frames also run on the
JavaScript engine's stack, which wasm code cannot grow.

### What a function's statement does

A call gives a value and changes none of its arguments: `push(out, x)` gives a
new list, and leaves `out` as it is. Give it a name to keep it:

```vpl
fn above(values: [float], limit: float) -> [float]:
    var out = []
    for x in values:
        if x > limit:
            out := push(out, x)
    return out

stream Peaks = Reading
    .emit(peaks: above(values, 100.0))
```

The last statement of a body gives the call its value, as a `return` does, and
so does the last of each branch of an `if` that ends the body. A call or an
operation before them whose value nothing reads is refused (E019), `out.push(x)`
above among them, unless it calls a function that emits. So are a statement
that stands after a `return`, a `break` or a `continue` in the same block, and
never runs; a `stream`, an `event` or another declaration in a body, where
nothing reads it; and a `break` or a `continue` outside a loop. Two parameters
of one name are refused (E018).

### A lambda's block

A lambda is written where it is used, `prices.map(p => p * 2)`: it has no
name. Its body is an expression, or a block in braces: `let` and `var`
declarations, then the expression that gives the lambda's value. The
lambda runs each declaration, then the expression.

```vpl
event Basket:
    prices: [float]

stream Discounted = Basket
    .emit(total: prices.map(p => {
        let cut = p * 0.1
        p - cut
    }).sum())
```

A basket of `[10.0, 20.0]` gives `total: 27.0`. The block holds nothing
else. A `const`, a `:=`, an `if` block, a `for` or `while` loop, `return`,
`break`, `continue`, `emit` or a declaration in it is refused by the
parser, so by `varpulis check` and at load, at the line and column where
it starts, and so is an expression before the last, whose value nothing
reads. The error names the first of them, ahead of an error inside it. A
block that does not end with an expression is refused on its closing
brace, and so is `x => {}`: braces right after `=>` hold a block, unless
they hold a map's entries, as in `x => { "a": 1 }`. Write `let` for a
`const` and for the value of an expression before the last, and an `if`
expression, `if c then x else y`, for a choice between values. Write
`x => null` for a lambda that gives null, and `x => ({})` for one that
gives an empty map. Put other statements in a `fn` the lambda calls, and
an `emit` in a `fn` that a `.process()` calls.

### What a `.process()` gives

`.process(f(...))` calls `f` for each event that reaches it, and its
arguments read that event's fields. Each `emit T(...)` statement the call
runs, in `f` or in a function `f` calls, makes an event of type `T` with
the fields it names, at the time of the event the call ran for. The
events a call makes take the place of that event: a call that emits
nothing drops it. A `.process()` alone gives them: anywhere else, in an
`.emit()` or a `.where()`, a call that reaches an `emit` is refused (E019).

```vpl
event Reading:
    sensor: str
    value: float

fn classify(sensor: str, value: float):
    if value > 100.0:
        emit TooHigh(sensor: sensor, value: value)
    else:
        emit InRange(sensor: sensor)

stream Sorted = Reading
    .process(classify(sensor, value))

stream Alerts = TooHigh
    .emit(sensor: sensor, value: value)
```

`Sorted` gives `TooHigh` and `InRange` events, and `Alerts` reads the
`TooHigh` ones. The output and a `.to()` written after the `.process()`
see each event with the type its `emit` gave it, under `event_type`, and
`Program` gives it in an `Emit` whose `stream` is `Sorted`. The output of
the WASM build names `Sorted` under `stream` and the type under
`event_type`. A host gets the same types whether a stream reads them or
not. The event keeps that type through the operators that pass events
on, such as `.where()`, `.select()` and `.window()`, until an operator
builds other events in its place: `.emit()` and `.aggregate()` give
events under the stream's name, `.emit as T()` events of type `T`, and
another `.process()` the types its own functions emit.

The load works out the types each stream's results carry. For a
`.process()` stream, these are all the types an `emit` may make in a
function its call reaches, whatever the conditions the `emit` is under,
and the load refuses a program that would read them otherwise:

- A stream that reads a `.process()` stream by its name, when its
  results do not carry that name, is refused (E043). The message names
  the types to read: `stream Alerts = TooHigh` above, or
  `merge(TooHigh, InRange)` for both. A stream that reads it in a
  `merge()`, a `join()`, a sequence, a `.not()` or a named pattern is
  told which types to read there, and keeps what else it reads. To read
  the results by the stream's name, end the stream with `.emit(...)`. A
  `.process()` whose functions emit nothing gives no event, and a stream
  that reads it by its name is refused too.
- Two streams whose functions may emit one type are refused (E043): an
  event is told apart by its type, and one type comes from one stream.
  Read what both read in one stream, with `merge()`, and call
  `.process()` there once, or end one of them with `.emit(...)`. A type
  a function emits that is another stream's name is refused the same
  way, and so is a type a function emits, or an `.emit as` names, that
  is a named pattern's name: a stream that reads that name reads the
  pattern.
- Streams that read each other in a circle through a function's `emit`
  are refused (E042), as streams that read each other by name are:
  `stream S = X.process(f(n))`, where `f` emits `X`, reads its own
  events.

A stream may read a type a function emits without an `event` declaration
for it (E033).

## Control Structures

### Conditions

```vpl
fn category(price: float) -> str:
    if price > 1000:
        return "high"
    elif price > 100:
        return "medium"
    else:
        return "low"

# Ternary expression
stream Listed = Product
    .emit(
        category: category(price),
        status: if active then "enabled" else "disabled"
    )
```

When the condition of `if ... then ... else` is not `true` or `false` (it
has no value, for one of the causes in
[Conditions without a value](#conditions-without-a-value), or it is another
value, such as `null` or a number), the `if` has no value: it takes neither
branch. In an `.emit()` the field is left out and counted in
`values_left_out`; in a `.where()` the event is dropped and counted in
`filters_without_value`. So `if errors * 100 / total > 5 then "alert" else
"ok"` gives neither word for a `total` of 0. To decide such an event, test
the cause first: `if total == 0 then "no traffic" else if errors * 100 /
total > 5 then "alert" else "ok"`.

The `if` statement of a function body is not an expression: on such a
condition it takes its `else` block (or the next `elif` whose condition is
`true`), and a `while` loop stops. A `for` over a range whose bound has no
value, or over a value that is not a list, a map or an integer, runs no
pass, and a `:=` whose value has none keeps the variable's value. A `var`,
a `let` or a `const` whose value has none binds nothing: the name keeps
what it held (a parameter, what an earlier pass of a loop gave it) or,
holding nothing, reads the event's field of that name. Each of these counts
in the `statements_without_value` loss counter, once each time it happens,
in the stream whose operator called the function; one that runs as the
program loads, in a function that a top-level `var`, `let` or `:=` calls,
counts nowhere. An `if` or a `while`
reads its condition as a `.where()` does, and counts when the condition
does not hold for want of a value: a part of an `and` or an `or` without a
value that makes it `false` counts too. An argument without a value reaches
the function as `null`, so `if n > 0` on that parameter counts. A `return`
of an expression without a value counts where the call's value goes:
`values_left_out` in an `.emit()`, `filters_without_value` in a `.where()`.

### Loops

```vpl
event Job:
    steps: [float]
    tries: int

# The seconds of the steps that fit in the limit.
fn used(steps: [float], limit: float) -> float:
    var seconds = 0.0
    for step in steps:
        if seconds + step > limit:
            break
        seconds := seconds + step
    return seconds

# A first try waits 10 seconds, a second 20, a third 30.
fn waited(tries: int) -> int:
    var seconds = 0
    for n in 1..=tries:
        seconds := seconds + 10 * n
    return seconds

# How many times to halve a time to come under a second.
fn halvings(seconds: float) -> int:
    var left = seconds
    var count = 0
    while left >= 1.0:
        left := left / 2.0
        count := count + 1
    return count

stream Report = Job
    .select(used: used(steps, 60.0), tries: tries)
    .emit(used: used, waited: waited(tries), halvings: halvings(used))
```

A job of `steps: [20.0, 30.5, 40.0, 5.0]` and `tries: 3` gives `used: 50.5`,
`waited: 60` and `halvings: 6`.

`for` over a range (`0..n`, `0..=n`, `range(a, b)`) or over an integer `n`
(0 to `n - 1`) counts through it without building a list. Over a string or a
duration it would run no pass, and is refused when the program loads (E062):
`for i in 0..len(s)` goes through the characters of `s`, each
`substring(s, i, i + 1)`. Each pass of a
loop is a step of the evaluation's budget, and a loop has no other bound:
one that runs past the budget is cut. These loops go in a function: at the
top level, a `for` is a declaration loop.

### Declaration loops

At the top level, a `for` over a range of integers writes declarations: its
body is copied once for each value, with the value written for each `{i}`,
and the program is read then.

```vpl
event Reading:
    sensor: int
    value: float

for i in 1..=3:
    stream Hot{i} = Reading
        .where(sensor == {i} and value > 80.0)
        .emit(alert: "sensor {i} is hot", value: value)
```

This declares the streams `Hot1`, `Hot2` and `Hot3`.

- **The `for` line** is `for NAME in START..END:`, with `START..=END` to take
  `END` as well. It is not indented, and nothing follows its colon but a
  comment that ends on the same line. Any other `for` at the top level is
  refused.
- **The range** has integers for bounds, written there, and counts up. The loop
  is copied before the constants have their values, so a bound is none of them.
  `3..3` holds no value, so the loop writes nothing. A range that ends before it
  starts, such as `3..2` or `3..=2`, is refused, and so is a `..=` up to the
  largest integer.
- **The variable** is a name. `{i}` stands for its value anywhere in the
  body: in a name, in an expression, in a string.
- **The body** is a [block](#blocks): the lines of code after the `for` line
  that begin with the same blanks as the first of them, up to the first line
  of code that is not indented. A copy leaves those blanks out and keeps
  everything after them. A body without a line of code is refused.
- **Strings and comments** are copied whole, with the blanks their lines
  begin with. A line that holds only a comment may be indented as you like. A
  string or a comment that starts in the body and has no end is refused. A
  `for` line inside a string or a comment is not a loop.
- **A loop in a loop's body** may use the outer variable, in its range too:
  `for j in 0..{i}:`. Loops nest at most 9 levels deep.
- **How much they write** is bounded: a loop takes at most 10 000 values,
  and the loops of a program write at most 1 500 000 bytes. At each level of
  loops, a copy counts its text, 16 bytes, and on each line 48 bytes for each
  value and each stretch of text before, between and after the values: the
  record that lets an error point at the line you wrote. The line end is part
  of the stretch before it; with Windows line ends (`\r\n`) it is a stretch of
  its own, 48 bytes on each line, and so is the end of the file. A body of
  one short line with one `{i}`, such as `let step{i} = 10`, takes about 175
  bytes a value.

A loop past a bound is refused, and the error is on its `for` line.

### What an evaluation may spend

Each evaluation the engine makes (a `.where()` on one event, the fields of
an `.emit()` or of a `.select()` on one event, the call of a `.process()`
function, a sequence step's condition, a top-level variable's initial
value, the topic of a `.to()` for one event, an alert's message, the line
`.print()` writes for one event, the text `.log()` writes) runs under a
budget:

- **steps**: a step is a unit of work bounded by a constant. Each node of
  an expression evaluated, statement run, condition of an `if` or of an
  `elif` evaluated, loop pass and user-function call takes one, and so
  does each element a built-in function or the nesting check works
  through (an element of a list or a map, a part `split` makes, a match
  `replace` replaces, a comparison `unique` makes) and each 256 bytes
  read, hashed, compared or copied, the pattern of a search included each
  time it is searched for. `regex_match` pays
  [for its search](builtins.md#regular-expressions), and for compiling a
  pattern that the program does not write. A list or a map given to
  a parameter, a result or a variable whose type holds a `float`
  (`xs: [float]`) is [gone through](types.md#an-integer-in-a-float), a step
  for every four values in it. 1 000 000 by default.
- **bytes**: each value it builds pays what it allocates before it is
  built: a string its bytes, a list its own allocation and 24 bytes a
  slot, a map its own allocation and an entry for each key, an emitted
  event the size it takes once emitted. A list, a map or a text that
  grows (`push`, `set`, `to_string`, `join`, the line `.print()` writes,
  the text `.log()` writes) pays for each allocation it grows into. A string,
  a list and a map are shared: one it reads (`len(xs)`, `xs[i]`), keeps
  (`let ys = xs`), passes or returns costs no byte. A function that changes a
  list or a map (`push(xs, v)`, `set`, `sort`) gives a new one when a name or
  a field holds it: it pays its slots or its entries, and shares what is in
  them. What it gives takes at most its bytes too, written out in full as if
  nothing in it was shared, each name of a field or of a map at its length:
  the events it emits, all together, and each list or map for a top-level
  variable or for an aggregate. 64 MiB by default.

The lists and maps it builds nest at most 64 levels (a list of numbers is
one level, a list of such lists two); a decoded message nests 32 at most.
A list or a map put in a new one is checked down to the depth left, a step
for each element and entry.

Each input event runs under a budget of its own across all the
evaluations it causes, in every stream, stage and run of a pattern it
reaches: their steps come off its steps, and the events they emit, held
until it is done, come off its bytes at their size written out in full, the
names and the values in them included, whatever they share with another event
or with the program. So do the copies of events the engine makes and
holds until it is done: an event a stream passes on under its own name,
the output's copy of an event that something else still holds when it goes
out (the stream's input, a window, a pattern's run, another `.to()`), the
copy a `.score()` adds its fields to, the copy of a late event a side output
takes. So does the text of the topic a `.to()` computes, which goes out with
its event. Every event emitted counts once until the input event is done,
even if a later operator drops it; the events of an evaluation that is cut
are not emitted and do not count. An input event is an event given to the
engine, a window or a session that time closes, or the matches a pattern's
absences complete at one deadline: 128 000 000 steps and 256 MiB by default.

The matches that an event completes are made one at a time: each goes through
the operators after its pattern before the next one is made. A match, or the
result of a join, takes a step for each of its fields and for each event that it
is made of. It takes its bytes, as the result of an `.aggregate()` does, for as
long as something holds it: they come back once a `.where()` has dropped it,
once an `.emit()` has made its event, or once the streams that read it have done
so. A name that the matches of the event give to a field, `a_x`, is paid for
once, by the first that has it, and does not come back. Where a match stays past
the event, in the pattern, the join or the window of a stream below, it takes
the size of all its names and its values too, written out in full, and where it
goes out as it is, by a `.to()`, it takes all of that until the input event is
done. A match that finds too few bytes left is not given, and counts in
`calls_cut`; the one after it may fit. Once the event has no steps left, so does
each match that it still completes. The pattern itself goes on as after any
other match: what it gives of the next events does not change.

When a window or a session gives its events, the input event has 5 000 steps
more for each of them, for whatever reads them next: the operators up to the
aggregate, the arguments of the aggregate, a `.pattern()`, a stream below. It
has 2 KiB more for each too, for the results: `.window(1h)` then
`.partition_by(ip)` gives one for each address. Those that it put in the window
itself, as the matches that it completes, bring neither. The matcher of that
`.pattern()` is one evaluation that reads them all, and has as many steps more
of its own. An evaluation starts with the lesser of its own budget and what its
input event has left. An event that waits until the results due before it have
come is read under what its input event has left, in whichever call that is.

The engine compares and hashes values outside an expression too: two fields
that a sequence's step compares, the key of a `.partition_by()` and of a join's
`.on()`, each value that `count_distinct` counts, the fields of the events that
a `.pattern()` reads. Through a list, a map or a text of more than 256 bytes,
this is an evaluation like the others, which takes a step for each element and
for each 256 bytes. When it is cut, the comparison does not hold, and neither
does its `not`; the event has no key, and is dropped as one that lacks the
field; the count has no value.

An evaluation that goes past its steps or its bytes, past what its input
event has left, or would build a value nested deeper, is cut as a call
nested too deep is: it has no value, the `.where()` and the `.select()`
drop their event, the `.emit()` emits nothing, a `.to()` gives the host
nothing for that event, an alert's message is not
logged, a text `.log()` writes is written as `null`, as are the value a
`.print()` was writing and each after it in its line, and it counts in
`calls_cut`. A match or a copy past the bytes its input event has left is not
made: it goes no further, and it counts in `calls_cut` too. The engine
logs why, at most every ten seconds per thread. A top-level variable whose
initial value is cut refuses the program at load. An embedding host sets both budgets per
program (`CompileOptions::eval_budget`, `CompileOptions::event_budget`,
`Program::set_eval_budget`, `Program::set_event_budget` in
`varpulis-engine`; `Engine::set_eval_budget`, `Engine::set_event_budget`
in `varpulis-runtime`).

## Connectors

A `connector` names a broker or a service, `.from()` reads an event type from
it, and `.to()` sends it the events of a stream that reach it:

```vpl
connector Broker = mqtt (
    host: "localhost",
    port: 1883,
    client_id: "fraud-detector"
)

stream FraudAlert = Transaction
    .from(Broker, topic: "transactions")
    .where(amount > 10000 and status == "pending")
    .emit(alert_type: "high_value_transaction", user_id: user_id, amount: amount)
    .to(Broker, topic: "alerts/fraud")
```

The engine opens no connection: it gives these declarations to its host,
which subscribes and publishes. See [Connectors](connectors.md) for the types,
their parameters, and what the host reads. The `config mqtt { }` block is
deprecated, and names no connector: `varpulis check` warns about it (W106).

## External Enrichment

`.enrich()` names a lookup in an `http` connector: a key, the fields its
answer gives, how long an answer is kept, how long to wait for one, and what
stands in when there is none. It parses and its arguments are checked, and
every load refuses it (E103): the engine opens no connection. The host looks
the values up and adds them to the event before it feeds it, and the program
reads them as fields of the event:

```vpl
stream WetCities = Temperature
    .where(forecast == "rain")
    .emit(city: city, forecast: forecast, humidity: humidity)
```

## Alert Notifications

`.alert(message: "...")` logs a message for each event and passes the event
on. `{name}` in the message is what an expression reads of the event by that
name: a field, its `{timestamp}` or its `{event_type}`, and on a match
`{a.x}`, the field `x` of the step `a`. A name that the event does not
[hold](#the-names-an-event-holds) is refused (E055), and one without a value
on an event stays as it is written. A constant is read there as anywhere:
`{LIMIT}` is the value of `const LIMIT`, and `{LIMITS.high}` that of a key of a
map. Braces hold a name and no other expression: for `count(b)`, write
`.select(n: count(b))` before, and `{n}`.

```vpl
stream FraudAlerts = Login as l -> LargeTransfer as t
    .within(5m)
    .where(t.amount > 10000)
    .select(user: l.user_id, amount: t.amount)
    .alert(message: "Fraud: {amount}")
    .emit(user: user, amount: amount)
```

`.alert(webhook: ...)` is refused at load (E104): the engine calls no
webhook. Route the stream with `.to()`, and the host delivers it.

The message goes to the engine's log, as a `.log()` does.

## Print and Log

`.print()` and `.log()` write a line for each event that passes, and let it
go on down the stream:

```vpl
stream Hot = Reading
    .where(celsius > 80.0)
    .print("hot:", sensor, celsius)
    .log(level: "warn", message: "over the limit", data: celsius)
    .emit(sensor: sensor)
```

```
[PRINT] "hot:" "s1" 91.5
 WARN over the limit stream=Hot data=91.5
```

`.print()` writes its values with a space between them, or the whole event
when it is given none. A duration is written as its number of milliseconds, and
a date as its milliseconds since 1970, as in an output. It writes on standard
error: standard output is for
results, those of [`varpulis simulate`](../reference/cli-reference.md)
among them.

`.log()` writes to the engine's log, at the `level` it names: `error`,
`warn`, `info` (without one), `debug` or `trace`. Its `data:` is any
expression, and without one the line has the whole event. `varpulis
simulate` shows every level, on standard error. A host that embeds the
engine receives them through `tracing`, under the target
`varpulis_runtime::program`.

Both write an event on one line, whatever text it holds: a line break or
another control character is written as its escape, `\n` or `\u{1b}`. So
does the message of an `.alert()`.

When one event completes several matches of a pattern, they go down the stream
one at a time: a `.print()` and the `.log()` after it write their two lines for
the first match, then for the second.

---

## Output Routing

Use `.to()` to route stream output to declared connectors:

```vpl
connector AlertKafka = kafka (
    brokers: ["broker:9092"],
    topic: "alerts"
)

stream Alerts = Detection
    .emit(severity: "high", host: host, detected_at: timestamp)
    .to(AlertKafka)
```

The engine sends nothing itself: it gives its host each event a `.to()` takes,
with the connector and the topic it goes to, and the host sends it. See
[What the host reads](connectors.md#what-the-host-reads).

### Where a `.to()` stands

A `.to()` takes the events that reach it, as they are there, and passes them
on to the operators after it. Each `.to()` of a stream takes its own:

```vpl
connector Bus = nats (
    url: "nats://localhost:4222",
    topic: "readings"
)

event Reading:
    sensor: str
    value: float
    battery: int

stream Readings = Reading
    .to(Bus)
    .where(value > 100)
    .select(sensor: sensor, value: value)
    .to(Bus, topic: "alerts." + sensor)
```

Every reading goes to `readings` with its three fields. One whose value is
above 100 goes to `alerts.` and the name of its sensor too, with the two
fields of the `.select()`: the host gets two outputs for it, in that order.

What a `.to()` takes carries the type the stream's results would have there:
the stream's name, the `T` of an `.emit as T()` before it, or the type a
function's `emit` gave it in a `.process()`.

A stream with an `.emit()`, a `.process()` or a `.to()` gives the host its
results, each once:

- by its last `.to()`, when nothing after it changes them. `.print()`,
  `.log()` and `.alert()` do not;
- by no `.to()`, when it has none or when operators go on after its last one.
  In `.to(Bus).where(x > 5)`, `Bus` gets every event, and what passes the
  `.where()` is a result of the stream that names no connector: the host gets
  it too, and decides where it goes.

An event a `.to()` takes comes before what the operators after it make of it,
and what one input event gives comes before what the next one gives, but where
it waits for a result due before it
([What a stream reads first](../reference/windows-aggregations.md#what-a-stream-reads-first)).
The end of the input gives everything in time order, and what has the same time
in that order.

### The topic of a `.to()`

The topic is the one the `.to()` names, else the one its connector declares:
`.to(AlertKafka)` goes to `alerts`. When neither names one, the host decides.

A string (`topic: "alerts.high"`) is the topic of every event, and so is a
[top-level constant](#variable-declaration), or the entry of one that is a map
(`topic: SITES.eu`). A name (`topic: region`), or strings and names joined by
`+` (`topic: "events-" + region`), is computed for each event, from the event
as the `.to()` takes it. With a name alone the event chooses the whole topic,
so a rule starts it with a string of its own: `topic: "events-" + region`.

A name reads what it reads in an `.emit()` written in the place of the `.to()`:
a field of the event, `meta.site` in one that is an object, `a.host` of a step
on the match of a sequence, `Order.region` of a source on that of a join, and
of a branch after a `merge()`. The key of `.partition_by(k)` is `k` on the
match of a pattern: `topic: "alerts." + k` is a topic for each key.

A topic is text: a string gives it as it is, and an integer, a float or a
boolean gives the text `to_string` writes for it (`topic: shard` on a `shard`
of 3 gives `"3"`). Null, a list, a map, a timestamp and a duration give no
text, and the topic has no value. A concatenation joins strings, so a part
that the event does not carry, or that holds something other than a string,
gives the topic no value.

`event_type` is the type of the event where the `.to()` stands, as
[anywhere](#the-type-of-an-event): in a stream that reads
`merge(Login, Logout)`, `topic: "auth." + event_type` goes to `auth.Login` or
to `auth.Logout`.

An event whose topic has no value is not given to the host by that `.to()`,
whatever topic the connector declares, and counts in
`outputs_without_topic`. The operators after the `.to()`, and the streams
that read this one, get it all the same.

A topic that no event could have is refused when the program loads (E061),
in a `connector` and a `.from()` too: null, a duration, a list or a map
(`topic: 5s`), an entry that its constant does not hold, and in a
concatenation a part of the program that is not a string (`topic: "shard-" + N`
where `N` is a constant of 3: write `const N = "3"`). So is a name that the
event does not [hold](#the-names-an-event-holds) where the `.to()` stands
(E055): after `.emit(n: n)`, `topic: region` reads a field that is no longer
there. So is a whole event, `topic: o` for `Order as o`, which is no text.

Nor does a concatenation join a name that holds no string (E061). Where
`shard` is declared `int`, `float` or `bool`, or as a list, a tuple or a map,
`topic: "shard-" + shard` is refused, and so are `topic: "by-" + n` after an
`.aggregate(n: count())` and `topic: "at-" + timestamp` everywhere: the time
of an event is an integer. A topic computes nothing else, and calls no
function: `topic: upper(region)` is refused (E061). Name the value in the
operator before the `.to()`, `.emit(shard_text: to_string(shard))`, and write
that name.
