# Operators

## Arithmetic Operators

| Operator | Description | Example |
|----------|-------------|---------|
| `+` | Addition | `a + b` |
| `-` | Subtraction | `a - b` |
| `*` | Multiplication | `a * b` |
| `/` | Division | `a / b` |
| `%` | Modulo | `a % b` |
| `**` | Power | `a ** b` |
| `-` (unary) | Negation | `-a` |

Two integers give an integer, and it is exact: `+`, `-`, `*` and `**` have
no value past the 64-bit integers (`9223372036854775807 + 1`, `2 ** 70`,
`x ** 53` for an `x` of 3). `/` truncates toward zero (`-7 / 2` is -3), `%`
takes the sign of its left side (`-7 % 3` is -1), and both have no value
when they divide by zero. `a ** b` of two integers is an integer when `b`
is 0 or more and a float when `b` is below zero (`2 ** -1` is 0.5). An
integer and a float give a float. `-` and `abs()` of the least integer have
no value. `+` also joins two strings.

A float is finite. An operation on floats has no value when its result is
past the floats, about 1.8e308 on either side of zero (`1.0e200 * 1.0e200`,
`2.0 ** 4294967297`), or is not a number (`(-8.0) ** 0.5`), as it has none
when it divides by zero. The built-ins and the aggregates follow the same
rule (see [Built-in Functions](builtins.md)). An operation gives the same
float on every machine, `**` included
([Math Functions](builtins.md#math-functions-implemented)).

Durations add to durations and subtract from them (`1s + 500ms`), and
multiply or divide by a number (`2 * 5s`, `10s / 4`); a duration divided by
a duration is a float. A duration below zero or past 292 years has no
value. Beside a number, a text or a date, a duration is read as
[Durations and Dates](#durations-and-dates) says.

An operation on literals that has no value is refused when the program
loads (E062), with why: `9223372036854775807 + 1`, `1 / 0`, `1 << 64`,
`1.0e200 * 1.0e200`, `5s + 1`. The error quotes the operation as VPL
reads it back, `(-8.0) ** 0.5` with its parentheses. A float literal past
the floats, such as `1.0e999`, is refused at load too, with the error
naming it. The check reads the operators, not the calls: `pow(2, 70)` and
`abs(-9223372036854775807 - 1)` load, and have no value on any event. On a
field an operation has no value on the events where it has none, as any
expression (see [Conditions without a value](syntax.md#conditions-without-a-value)).
Nor does it have one between two kinds of value it does not take, a number and
a list for `<`: that is refused as well where the program says what the two
are (see [What a condition is](syntax.md#what-a-condition-is)).

## Comparison Operators

| Operator | Description | Example |
|----------|-------------|---------|
| `==` | Equality | `a == b` |
| `!=` | Inequality | `a != b` |
| `<` | Less than | `a < b` |
| `<=` | Less than or equal | `a <= b` |
| `>` | Greater than | `a > b` |
| `>=` | Greater than or equal | `a >= b` |
| `is null` | Null test: holds when the value is null or the event does not carry it | `a is null` |
| `is not null` | Holds when the value is not null and the event carries it | `a is not null` |

An `int` and a `float` are compared as the numbers they are, so
`DestinationPort == 445` holds whether the port arrived as `445` or `445.0`, and
`.having(total == 100)` can be satisfied by an aggregate, since every numeric
aggregate returns a `float`. This holds past 2^53 too, where a `float` no longer
holds every integer: `9007199254740993` is greater than `9007199254740992.0`.
The same rule applies inside a `->` sequence step as in `.where()`. Two strings
compare in code point order (`"2026-01-15" < "2026-02-01"`, and `"Z" < "a"`),
two timestamps or two durations in time. A duration or a date compares with a
number and with a text too: see [Durations and Dates](#durations-and-dates).

`==` and `!=` have a value for any two values, but for a duration or a date
beside a text that writes neither: values of different types are unequal, so
`"5" == 5` is false and `"5" != 5` is true. Where the program says that the two
are never of one type, the comparison says nothing, and is refused when the
program loads (E062): for `n: count()`, `n == "none"` is true on no event, and
`n != "none"` on every one. `<`, `<=`, `>` and `>=` have no value for a pair of
different types (a string and an int, say): the predicate is neither true nor
false, does not match, and counts in `filters_without_value`. A field the event
does not carry has no value with any of the six (see
[Conditions without a value](syntax.md#conditions-without-a-value)).

### What is equal is one value

Two lists are equal when they are of one length and each element is equal to
the one in its place, and two maps or two structs when they have the same names,
each with an equal value, in any order: `[7] == [7.0]` holds, as `7 == 7.0`
does. A NaN is equal to a NaN, and to nothing else.

What `==` holds equal of two values of one type is one everywhere, in a list or
a map as alone:

- one value for `==`, `!=`, `in`, `contains` and a step's condition;
- one key for `.partition_by()`, `partition by` and a join's `.on()`;
- one element for `unique`, `count_distinct`, `count(distinct())` and
  `distinct_count`.

An `int` and a `float` are of one type here, the numbers. `2s == 2000` holds
because the operator [reads the number as milliseconds](#durations-and-dates);
they stay two values, two keys and two elements, and `[2s] == [2000]` is false.

A field declared `duration` or `timestamp` is read by its declaration by an
operator and by a join's `.on()`
([Keys That Are Times](../reference/joins.md#keys-that-are-times)). The other
keys and elements of the list above take the value that came: for them `"5s"`
and `"5000ms"` are two. To make one key of two texts that write one time, give
the time a name of its own and key by it, `.select(k: at + 0s)`. A number stays
a number there.

`is` always has a value: `y is null` holds for an event without `y`, and for
a `y` that is null. It takes `null` on its right and nothing else (E063): to
compare two values, use `==`. `y == null`, `null == y` and `y != null` are
refused (E064). Write `y is null` and `y is not null`.

## Logical Operators

| Operator | Description | Example |
|----------|-------------|---------|
| `and` | Logical AND | `a and b` |
| `or` | Logical OR | `a or b` |
| `not` | Logical NOT | `not a` |

Each operand is a condition: `status == "failed" or "denied"` is refused
(E060), and `status in ["failed", "denied"]` is what it means.

`not x` is true when `x` is null, as when the event lacks it. `not not x` does
not parse: write `not (not x)`.

## Bitwise Operators

| Operator | Description | Example |
|----------|-------------|---------|
| `&` | Bitwise AND | `a & b` |
| `\|` | Bitwise OR | `a \| b` |
| `^` | Bitwise XOR | `a ^ b` |
| `~` | Bitwise NOT | `~a` |
| `<<` | Left shift | `a << 2` |
| `>>` | Right shift | `a >> 2` |

They take integers and give one. `>>` keeps the sign (`-8 >> 1` is -4).
`a << b` is `a * 2 ** b`, exact as `*` is: it has no value when a bit
would pass the top (`3 << 62`, `1 << 63`). A
shift by a count outside 0 to 63, or an operand that is not an integer,
has no value ([Where an Integer Is Read](#where-an-integer-is-read)).

## Assignment Operators

| Operator | Description | Example |
|----------|-------------|---------|
| `:=` | Assignment | `x := 5` |

## Chaining Operators

| Operator | Description | Example |
|----------|-------------|---------|
| `.` | Member access / chaining | `stream.where(...).select(...)` |
| `?.` | Optional access | `user?.name` |
| `??` | What stands in for a missing value | `amount ?? 0` |

`a ?? b` is `a` when `a` has a value, and `b` when it has none or is null: on
an event without `amount`, `amount ?? 0` is 0. `a ?? b ?? c` is the first of
the three that has one, as `coalesce(a, b, c)` is, and what follows it is not
computed.

It binds tighter than a range, a comparison, `not`, `and` and `or`, so a
condition takes a default as it is written:

```vpl
const LIMITS = {FR: 10000, BE: 5000}

stream Large = Transfer
    .where(amount > LIMITS[country] ?? 1000)
    .emit(user: user, amount: amount)
```

The amount of a transfer is compared with the limit of its country, and with
1000 where `LIMITS` has none. `port in 1..last ?? 1024` ends at
`last ?? 1024`, and `not ok ?? true` is `not (ok ?? true)`.

Beside an operator that computes (`+`, `*`, `**`, `-x`, `<<`, `&` and the
others of 2 to 9 [below](#operator-precedence-highest-to-lowest)), a `??`
takes parentheses. `used + free ?? 0` is refused, with the two ways to write
it: `(used + free) ?? 0` and `used + (free ?? 0)`. So is a literal before a
`??`, which always has a value: write `(score > 5) ?? true` for
`score > 5 ?? true`. A name that the event does not
[hold](syntax.md#the-names-an-event-holds) is refused before a `??` as it is
anywhere else (E055).

## Collection Operators

| Operator | Description | Example |
|----------|-------------|---------|
| `[]` | Indexing | `array[0]` |
| `[:]` | Slice | `array[1:3]` |
| `in` | Membership | `x in list` |
| `not in` | Non-membership | `x not in list` |

`in` and `not in` compare as `==` does: `x in [3.0]` holds for `x = 3`, as
`x == 3.0` does. `port in 1..1024` holds for the integers of the range: see
[Range Operators](#range-operators). For a float, write its two ends:
`amount >= 1000 and amount < 5000`.

An index of a list or a string is an integer. It counts from 0 at the
start, and from -1 at the end: `xs[-1]` is the last element, and `s[-1]`
the last character of a string. An index outside (`i >= len` or
`i < -len`) has no value. `get(xs, i)` and `set(xs, i, v)` read a position
of a list the same way.

A slice `xs[a:b]` follows the rule of Python slices. A bound below zero
counts from the end, a bound past either end stops at that end, and a start
at or past the end gives an empty slice: `"abc"[:-1]` is `"ab"`, `xs[-2:]`
is the last two elements, `xs[3:1]` is `[]` and `xs[:99]` is all of `xs`.
A bound left out is the start or the end. A bound written is an integer, or
a float within the integers, truncated toward zero; a bound with no value,
or that is not a number, gives the slice no value. A string slices by
character.

## Range Operators

| Operator | Description | Example |
|----------|-------------|---------|
| `..` | Exclusive range | `0..10` (0 to 9) |
| `..=` | Inclusive range | `0..=10` (0 to 10) |

A range is the list of its integers: `0..3` is `[0, 1, 2]`. It binds tighter
than `in` and the comparisons, and looser than `+` and `??`, so a condition
takes one as it is written, and an end may be computed:

```vpl
const FIRST = 1024

stream LowPorts = Connection
    .where(port in 1..FIRST)
    .emit(port: port)

stream NextPorts = Connection
    .where(port in FIRST..FIRST + 1000)
    .emit(port: port)
```

A bound is an integer, or a float within the integers, truncated toward
zero (`0..2.9` is `[0, 1]`). A range with a bound that has no value, or
that is not a number, has no value, and a `for` over it runs no pass (see
[Conditions without a value](syntax.md#conditions-without-a-value)). A bound
that the program itself writes and that is no number is refused when it loads
(E062): `"a".."f"`.

2500.5 is no integer, so it is not in `1000..5000`. Where a field declared
`float`, an average or another float is looked up in a range, and where a bound
is written with a fraction, `temperature in 20.5..30.5`, a warning says it
(W062), with the comparison that keeps what is between the two ends:

```vpl
event Transfer:
    user: str
    amount: float

stream Unusual = Transfer
    .where(amount >= 1000 and amount < 5000)
    .emit(user: user, amount: amount)
```

A range is one value, a list. `port == 8000..8080` compares a port with that
whole list: write `port in 8000..8080`. It is refused where the program says that
the value is no list (E062), a field declared `int` or a `count()`, and gives a
warning where nothing says what it is (W062). In a list, a range is one of its
values, so `port in [22, 8000..8080]` gives a warning (W062): write
`port == 22 or port in 8000..8080`.

## Where an Integer Is Read

Where the engine reads an integer, a float that equals one is that integer:
`xs[2.0]` is `xs[2]`. It reads one:

- as an index, `xs[i]` or `s[i]`, and as the position in `get(xs, i)` and
  `set(xs, i, v)`;
- as the decimals of `round(x, n)`;
- on either side of `&`, `|`, `^`, `<<` and `>>`, and after `~`;
- as what a `for` counts to, `for i in n:`;
- as the number of events that a window counts, `.window(N)`, and slides by,
  `.window(N, sliding: M)`.

So a field or a constant
[declared `float`](types.md#an-integer-in-a-float) can be an index:

```vpl
const LAST: float = 2

event Reading:
    samples: [float]
    rank: float

stream Picked = Reading
    .emit(last: samples[LAST], ranked: samples[rank])
```

A `rank` of 1 and one of 1.0 pick the second sample. Any other float, with a
fraction or past the 64-bit integers, has no value there: with a `rank` of 0.5,
the result has no `ranked`, which counts in `values_left_out`. A number that
equals no integer is refused when the program writes it there itself (E062, and
E061 or E013 for a window): `samples[2.5]`, `round(x, 1.5)`, and
`samples[LAST]` with `const LAST: float = 2.5`.

A bound takes any float within the integers, truncated toward zero: those of a
slice and of `substring(s, start, end)`, of `a..b` and of `range(start, end)`.

## Lambda Operators

| Operator | Description | Example |
|----------|-------------|---------|
| `=>` | Lambda expression | `x => x * 2` |
| `->` | Return type | `fn add(a: int, b: int) -> int` |

## SASE+ Pattern Mode Operators

Stream-level operators that control how SASE+ patterns produce matches.
See [SASE+ Patterns Guide](../guides/sase-patterns.md#selection-and-emission-modes) for details.

### Selection strategy (how runs are spawned)

Without one, every event that can start the pattern opens a run, and each step
takes the next event that fits it (skip-till-next-match).

| Operator | Description | Example |
|----------|-------------|---------|
| `.strict()` | Strict contiguity — each step takes the very next event of the pattern's types; one that the step's condition or the stream it names refuses breaks it | `stream X = A -> B.strict().emit(...)` |
| `.stnm()` | As the default, and an event a run takes does not open a new run | `stream X = A -> B.stnm().emit(...)` |
| `.stam()` | Writes the default out; Varpulis has no [skip-till-any-match](../guides/sase-patterns.md#the-default-skip-till-next-match) | `stream X = A -> B.stam().emit(...)` |

### Emission mode (how matches are produced)

| Operator | Description | Example |
|----------|-------------|---------|
| `.each()` | Emit one match per Kleene event extension (**default**) | `stream X = A as a -> all B as b .each().emit(...)` |
| `.longest()` | Emit one consolidated match when the closure ends | `stream X = A as a -> all B as b .within(5m).longest().emit(...)` |
| `.subsets()` | Emit 2^N − 1 matches, one per subset of the closure's events (expert mode) | `stream X = A as a -> all B as b .within(5m).subsets().emit(...)` |

### Words of a step

| Word | Description | Example |
|------|-------------|---------|
| `each` | Before a step: [every event that it takes](../guides/sase-patterns.md#every-event-that-follows-each) continues the match, by itself, where `A -> B` goes on with the first | `stream X = A -> each B .within(5m).emit(...)` |
| `strict` | Before a step: the event [right after the one just taken](../guides/sase-patterns.md#the-very-next-event-strict) fits it, or the match is over. Beside the `all` of a closure, it says [which of its events come without a gap](../guides/sase-patterns.md#in-a-closure) | `stream X = A -> strict B .within(5m).emit(...)` |
| `until` | After a closure: [the event that ends it](../guides/sase-patterns.md#until-an-event-until). The closure takes no more, and the run goes on | `stream X = A -> all B until C -> D .within(5m).emit(...)` |

`each` is not `.each()`, which says what the events of a closure give. `strict` is said of one
step or closure, and `.strict()` of the whole pattern.

### One match per event

| Operator | Description | Example |
|----------|-------------|---------|
| `.latest()` | Of the matches that one event completes, keep [the one that began last](../guides/sase-patterns.md#latest-one-match-per-event) | `stream X = A -> B.latest().emit(...)` |

### The Kleene event cap

A Kleene closure (`all X`) lists **at most 20 events per match**, each closure of
a pattern its own twenty. With n listed events, `.each()` gives n matches and
`.subsets()` up to 2^n − 1, so the bound is what keeps an unbounded closure from
giving matches without end.

The closure goes on past its list. It ends at the event that would end a shorter
one, a trend at its own first fall, and it still knows the last event it took:

| Read of `all B as b` | After more than 20 Bs |
|---|---|
| `b.x`, `last(b).x`, `b_x`, and `b.x` in the `where` of a step | under `.longest()`, the last B it took; under `.each()`, the B that the match is of, one of its first 20 |
| `match_count`, `match_duration_ms`, `match_rate` | every event of the match, all its Bs among them |
| `count(b)`, `b.LEN`, `b[i]`, `collect(b.x)`, `sum(b.x)` and the other aggregates | its first 20 Bs |

The matches are those of the list as well: one for each of its events under
`.each()`, which holds the closure up to that event, and one for each of its
subsets under `.subsets()`. `match_count` is then the number of events the match
holds.

A count that stops rising is not left unsaid:

- `varpulis check` reports **W003** on every unbounded closure, naming the cap.
- The first event a closure takes past its list is logged at `WARN`.
- Under `.each()`, an event past the list waits for nothing. Where a later step, an
  absence, a `.not()` or the `.where()` asks each event of the closure, the program
  counts it once in `closure_events_unasked`.
- The match carries **`_kleene_truncated`**: how many events its closures took
  past their lists, added up. It is absent when there are none, so you can emit
  it directly. A closure that ends the pattern under `.each()` (the default)
  emits as it grows, one match for each event it lists: past the twentieth the
  run gives no more of them, and the warning and the log are the signal there.
- Of the events past its list, a closure knows the last alone. An event that comes late,
  stamped before some of them, and ends the closure leaves that one out: the event of its
  `until`, or one that the step after it takes, an operand of an `and` included.
  `_kleene_truncated` is then the most that it can be, `b.x` reads the last event of the list,
  and the run counts in
  [`late_runs_cut`](syntax.md#conditions-without-a-value). Where one event alone is past the
  list, that one leaves, the others are known, and nothing counts. A run counts too where the
  condition of such an event reads the last event of the closure and does not hold: the one that
  it read may not be the last before it.

```vpl
stream BruteForce = AuthEvent where status == "failed" as first
    -> all AuthEvent where status == "failed" as fails
    -> AuthEvent where status == "success" as success
    .within(30m)
    .partition_by(source_ip)
    .longest()
    .emit(failed_count: count(fails) + 1, dropped: _kleene_truncated)
```

For the exact count of a long closure, read `match_count` under `.longest()`: it
is every event of the match, those of the other steps included. An exact sum or
average takes a windowed aggregation rather than a closure.

### The other cap: how many matches one run emits

Separate from the 20-event cap, an enumeration emits **at most 10 000 matches**
for one run, its closures together. The two are different losses. The first
leaves events out of a closure's list; this one drops whole matches from the
result set, so what you receive is the first 10 000 of an unknown number rather
than all of them.

A match from a truncated enumeration carries **`_enumeration_truncated`**, set
to `true`. It is absent when the enumeration saw every combination, including
when it reached the cap on the very last one — a complete answer is not marked
incomplete.

There is deliberately no count. Knowing how many matches were dropped would
mean enumerating them, which is the work the cap exists to avoid.

```vpl
stream Combinations = Login as start
    -> all Action as steps
    .within(1h)
    .subsets()
    .emit(steps: count(steps), partial: _enumeration_truncated)
```

### Absence: `NOT B`

A negated step matches when its event does **not** arrive before the pattern's
`within` deadline. "A happened, and B did not follow."

It lives in a `pattern` declaration, and takes `where` and `within` without a
leading dot:

```vpl
event Order:
    id: str
event Ack:
    id: str

pattern Unacked =
    Order as o
    -> NOT Ack where id == o.id
    within 4h
    partition by id

stream Alerts = Unacked
    .emit(order: o.id, violation: "no acknowledgement within 4h")
```

This is not `.not()`. `.not()` is a stream operator that **cancels** a run in
flight when the forbidden event arrives — "A then C, unless B came in between".
It cannot fire on an absence, because with no event to trigger it there is
nothing for the engine to emit. `-> NOT B` is the opposite: the deadline
passing is what produces the match.

The two combine: `stream Alerts = Unacked.not(Cancel)` raises an order that
was neither acknowledged nor cancelled within the four hours. On a stream that
reads a named pattern, `.not()` cancels the pattern's runs as it does an inline
sequence's; with `partition by`, an event cancels the runs of its own
partition only (a `Cancel` for `o-1` leaves `o-2` open).

**The deadline is judged in event time**, the time the events carry, as a
window's end is (see [When windows
close](../reference/windows-aggregations.md#when-windows-close)). It waits
for the clock of the type that can cancel it, `Ack` in the example: the
alert comes with the first event that takes that type's event time past the
deadline, later for an order read behind others (below). A faster type does not
decide it, nor the type that starts the run, so an `Ack` that comes late, but
stamped inside the `within`, still cancels the run. A type not read yet holds
the deadline too, since its first event may still come stamped inside the
`within`. A `.not()` clause holds the deadline the same way, on the clock of the
type it reads, and an event of that type stamped past the deadline cancels
nothing, nor does one stamped before the run's earliest event, unless the run
then takes an event stamped at or before it. A trailing `-> NOT B` is not
cancelled by a B stamped before the step it follows. In `A -> NOT B -> NOT C`,
the clocks of B and C both hold it, and in `A -> all B -> NOT C` too: the run
takes the Bs that come before its deadline. The alert is dated at the deadline,
whichever event moved the clock past it.

**What cancels a run counts by its time, read before the run starts or after.**
Where the orders are read behind their acks, an `Ack` stays until the clock of
`Order` has passed it, and cancels the order that it answers when that one comes.
The alert of an order that no `Ack` answers comes with the order, if its deadline
has passed by then. So a rule gives the same alerts however far behind one another
its sources are read, where each source comes in its own order, for as much as
stays: 10,000 acks and, under an idle grace, as long as the source of the orders is
not silent for longer than that ([Timeout
Handling](../guides/sase-patterns.md#timeout-handling)). Where it can be cut off
for longer, or an order can come behind others, as where several sites send theirs,
give the stream of the orders a `.watermark()` as long:

```vpl
stream Orders = Order
    .watermark(out_of_order: 15m)

pattern Unanswered = Orders as o
    -> NOT Ack where id == o.id
    within 10m

stream Alerts = Unanswered
    .emit(id: o.id)
```

The acks stay fifteen minutes longer for them, and no alert comes later for it.
Without it, the alert of such an order comes though its ack was read, and nothing
counts it.

After a closure, the deadline gives the matches the [emission
mode](#emission-mode-how-matches-are-produced) says, as a step after the closure
would. `A -> all B as b -> NOT C` gives one alert per B under the default
`.each()`, and one under `.longest()`, with every B in `b`.

A run that has not reached the absence yet does not go by that clock. In
`A -> C -> NOT Ack`, a run that waits for its C stays open until no C can come
inside the `within` ([Timeout
Handling](../guides/sase-patterns.md#timeout-handling)), though an `Ack` stamped
past its deadline has been read. A C that comes then, stamped inside the
`within`, starts the wait. An `Ack` read before that C, stamped after it and
inside the `within`, cancels the run there. Where there is none, and unless that C
came behind another (below), the alert follows at once: the clock of `Ack` has
passed the deadline. After a closure or an `or`, with a `.not()` or under
`.strict()`, only an `Ack` read after the event that starts the wait cancels. After
an `and`, what it forbids is judged as [Sequence](../guides/sase-patterns.md#sequence)
says: where the pattern keeps what it has read, an `Ack` read before cancels too.

A step that reads a stream waits for the input types feeding that stream,
through any chain of streams, and not for the stream to give something. So
a rule raises its alerts at the same events wherever its filter is written, in
the step (`-> NOT Ack where id == o.id and ok == true`) or in [a stream that
only filters](../guides/sase-patterns.md#steps-that-name-streams) (`stream Good
= Ack.where(ok == true)`, then `-> NOT Good where id == o.id`): the acks that
the filter drops move the clock of `Ack` as the others do. What the streams on
the way hold back holds the deadline too: a `.watermark()`, the length of a
window whose events go on ([When windows
close](../reference/windows-aggregations.md#when-windows-close)).

Below a `merge()`, the deadline waits for the slowest of its sources, and
for one that has not been read yet, which the idle grace or the end of the
input releases as it does a type (below). In a replay that lacks one of the
sources, every wait below the merge lasts until the end of the input, and
its open run counts against the maximum of
[10,000](syntax.md#conditions-without-a-value): declare `partition by`,
which gives each key its own maximum, or leave that source out of the merge.

A type's clock is the latest time read of that type, across all keys and
partitions. Where one key's events lag behind another's, a run of the slow key
waits as much longer as its events came late: the wait ends once the clock has
passed the deadline by as much as an event of the run was behind the latest of
its own type when it was read, the one furthest behind deciding, but for one
read before the run began. An `Order` read 8 seconds behind another waits 8
seconds more, so an `Ack` of the same key, which lags as much, still cancels it:

| Read, in this order | What it does |
|---|---|
| `Order` of site a, at 20 s | takes the clock of `Order` to 20 s |
| `Order` of site b, at 12 s, `within 5s` | starts a wait, due at 17 s, 8 s behind |
| `Ack` of site a, at 21 s | passes 17 s, and not 25 s |
| `Ack` of site b, at 13 s | cancels the wait of site b |

Which events cancel a run is judged by their own time against the deadline, and
the alert is dated at the deadline: it comes after alerts of other keys with a
later one.

The lag of an event is counted from the latest event of its type that has been
read, so it shows short by the time since the others' latest one. Where their
`Order`s come often, that is little. Where they come less often than a site is
behind, an `Order` of that site can show no lag at all, and its `Ack` come after
the wait has ended. An `Ack` that lags more than the events of its run did can
come too late as well, and it cancels nothing. `.watermark(out_of_order: 30s)`
on the stream covers both, whatever the rate: it holds every deadline 30 seconds
longer, so a lag within that bound still cancels. Under a watermark of 30
seconds, an order 40 seconds behind makes its run wait 10 seconds more.

An event stamped far ahead, by a machine whose clock is a day fast, is read when
it came, where the host tells the engine when that was or sets an idle grace
([The time of an event](syntax.md#the-time-of-an-event)): it moves the clock of
its type no further than that. A replay has only the times of the events. There
it takes the clock of its type a day ahead: the others of that type then come a
day behind, and the waits they start end a day later, or at the [maximum of open
runs](../guides/sase-patterns.md#timeout-handling), until the type catches up.

- On a live stream that goes silent after the trigger, the alert comes all
  the same where the host sets an idle grace (a Vejas detect unit does, 60
  seconds by default): a quiet type's event time then moves on with the time
  that goes by, less the grace, and "no acknowledgement within 4h" is raised
  about a grace after the four hours, with nothing arriving at all. A type not
  read yet moves on the same way from the first event the program read, so
  where no `Ack` ever comes each alert is raised about a grace after its
  deadline. It comes later still by as long as the last `Ack` took to come, or,
  where none ever came, the first event that the program read: an hour later,
  for one that came an hour late. Without a grace (`varpulis simulate`, a
  replay) only events move time.
- Silence is counted between arrivals, those the host gives with its events. A
  backlog read at once, after an outage, then gives what the live run would have
  given: an `Ack` that came in time cancels its alert, and an alert that was due
  while the program was down comes out before the event that came after it. So
  does a program stopped and restored from its snapshot, where a silence goes on
  as it stood.
- A host that gives no arrival has its events come as it feeds them, and counts
  silence on the clock of the machine, from its restart where it restarts. An
  alert then comes later than its deadline by as much as the program was behind
  when it read the events that say so: the `Order`, for a type that was never
  read the first event of all, and by as much again where the `Ack`s read with
  the `Order` are late too and no other comes.
- The end of a replayed file releases the quiet types, and those not read
  yet, to the latest time read of the types feeding the pattern, or of the
  events and results the pattern reads, those of the windows the end of the
  file closes included, whatever `.watermark()` sits above or below the
  pattern: an absence whose deadline that time has passed is raised, one
  whose deadline is later is not. Where a log stops says nothing about what
  came after, so an order placed in the file's last four hours raises no
  alert, and one placed earlier is raised even when no acknowledgement came
  after its four hours. A replay with no `Ack` at all raises its alerts
  there, at its end.
- A program restored from its snapshot keeps the absences it was waiting
  out: its acknowledgement still cancels one, its deadline still raises it.
  A snapshot of v0.11.0 holds no clock: after its restore, the end of the
  input raises each absence whose deadline is passed by the latest time
  read of the events its runs hold, or, since the restore, of the types
  feeding the pattern or of the events and results the pattern reads,
  those the end of the input gives included.

#### Between two steps: `A -> NOT B -> C`

A negated step with a step after it reads "A, then C, with no B in
between". A B that matches its `where` and arrives after A and before the
run takes C invalidates the run; C completes it at once, without waiting
for the `within`, which still bounds the whole run.

```vpl
pattern ShippedUnpaid =
    Order as o
    -> NOT Payment where id == o.id
    -> Shipment where id == o.id as s
    within 1d
```

- Two in a row, `A -> NOT B -> NOT D -> C`, forbid both until C.
- After a closure, `A -> all X -> NOT B -> C`, B is forbidden from the
  closure's first event on.
- Before an `or` or an `and`, the absence ends with the first event of the
  alternative or operand the run takes. One that waits in the `and` for a
  sibling ends it if an operand takes it once the sibling is there.
- The event that takes the step after the absence closes the gap and is not
  inside it, even when it fits the forbidden filter too. So
  `A -> NOT B -> B where id == "k1"` reads "the next B for k1, with no other
  B in between": a B for k2 first cancels the run, a B for k1 completes it.
- An input event is read as it comes: a late B that arrives between A and
  C cancels the run, unless it is stamped before the absence began (A's
  time, or the closure's first event after a closure) or past the run's
  deadline, in which case the run does not see it (see
  [Sequence](../guides/sase-patterns.md#sequence)). Where the
  stream waits for a result of another, it reads what waits in time order
  ([What a stream reads first](../reference/windows-aggregations.md#what-a-stream-reads-first)).
- The match comes out when C arrives, so the event-time tolerance
  (`.watermark(out_of_order: ...)`) does not apply to it: a late B that
  arrives after C retracts nothing. A trailing `-> NOT B` is different: it
  waits for the watermark, which lags by that tolerance.
- A pattern cannot start with `NOT B`, which has no step to be judged from,
  and `all NOT B` repeats nothing (E038).

### Both and either: `and`, `or`

In a `pattern` declaration, `and` and `or` combine steps. `A and B` matches
both events in any order within the pattern's `within`; `A or B` matches
either. They bind tighter than `->`, and `and` tighter than `or`:
`X -> A or B and C -> Y` is `X -> (A or (B and C)) -> Y`. Parentheses group.

```vpl
pattern BothDocs =
    DocumentA as a
    and DocumentB where case_id == a.case_id as b
    within 1h

pattern Paid =
    Order as o
    -> (CardPayment where order_id == o.order_id as p
        or Transfer where order_id == o.order_id as p)
    -> Shipped where order_id == o.order_id
    within 1h
```

- The operands of an `and` are single events, each with its `where` and
  alias, or `or`s of single events (`(A or B) and C`). A `where` that reads a
  sibling's alias (`b`'s above) is judged once that sibling has matched, and
  what it says of the event alone as the event comes. Until then the event waits,
  in the run it opens and in those already open, so the operands match in
  whatever order they come.
  `NOT`, `all` and sequences do not go inside an `and`, and `NOT` and `all`
  not inside an `or` either (E035).
- The alternatives of an `or` can be sequences or `and`s, and a run follows
  all of them at once: the first to complete ends the others, the leftmost
  when several complete on one event. After a closure, an event that it had let go
  [goes on in them](../guides/sase-patterns.md#either-or). Past the first step of an
  alternative,
  [`each`](../guides/sase-patterns.md#every-event-that-follows-each) goes on with every
  event of its step. Only the one
  that matched binds its aliases; a shared alias (`p`) names whichever came.
- A step's `where` takes `and`/`or` into its filter: join a filtered step after
  its alias (`A where x > 1 as a and B`) or in parentheses.

The validator reports what the engine does not run (E035), one alias on two
operands of an `and` (E036), operands that read each other's alias in a
circle (E037), an alias only some alternatives bind read by a later step
(W037), and a `where`
that reads an event type's name as a value (W038). The full account is in
[SASE+ patterns](../guides/sase-patterns.md#both-in-any-order-and).

### Monotonic pattern shortcuts

| Operator | Description | Example |
|----------|-------------|---------|
| `.increasing(field)` | A closure of events whose `field` is each above that of the event before; implies `.longest()` | `all TempReading.increasing(temperature) as rising` |
| `.decreasing(field)` | A closure of events whose `field` is each below that of the event before; implies `.longest()` | `all Sensor.decreasing(pressure) as falling` |


## Durations and Dates

A duration is written with its unit, and a date after an `@`:

```vpl
5s      # 5 seconds
10m     # 10 minutes
2h      # 2 hours
1d      # 1 day
500ms   # 500 milliseconds
100us   # 100 microseconds
50ns    # 50 nanoseconds

@2026-01-01             # midnight, UTC
@2026-01-01T08:30:00Z
```

**Beside a duration or a date, an operator reads a number as milliseconds, those
of a date since 1970, and a text as the duration or the date that it writes.**
The operators are `==`, `!=`, `<`, `<=`, `>`, `>=`, `+`, `-`, and `in` and
`contains`, which compare as `==` does.

The [time of an event](syntax.md#the-time-of-an-event) is a number of
milliseconds, so it stands beside a duration and a date as it is, and so does a
field that holds one:

```vpl
stream Fast = Login as a
    -> Transfer where user == a.user as b
    .within(1h)
    .where(b.timestamp - a.timestamp < 2s and b.timestamp >= @2026-01-01)
    .emit(user: a.user, took: match_duration_ms)

stream Slow = Request
    .where(latency_ms > 1500ms or latency_ms in [250, 1s])
    .emit(path: path, over: latency_ms - 1s)
```

A `latency_ms` of 1800 gives an `over` of 800. The comparison is exact, for a
fraction of a millisecond too: `1.5 == 1500us` holds.

**Two dates subtracted are a number of milliseconds**, as
`b.timestamp - a.timestamp` is. What `+` and `-` give:

| Operation | Gives |
|-----------|-------|
| a duration and a number, in either order | a number of milliseconds: `x + 2s`, `2s - x` |
| a date, and a duration or a number after it | a date: `at + 5m`, `at - 1000` |
| a duration or a number, `+` a date | a date: `5m + at` |
| a date or a number, `-` a date | a number of milliseconds |
| two durations | a duration, with no value below zero |

A number of milliseconds is an integer where it is whole, unless one side is a
float, and a float otherwise: for an `x` of 5, `x + 2s` is 2005, and for 5.0 it is
2005.0. It can be below zero: `2s - x` is -3000 for an `x` of 5000. A date
stays between the years 1677 and 2262, and past them the operation has no value.

A text writes a duration as VPL does, an integer and a unit, `"5s"` or
`"1500ms"`, and a date as VPL does after its `@`, `"2026-01-01"` or
`"2026-01-01T08:30:00+02:00"`, or as RFC 3339 allows, with a fraction of a second
or with a space in place of the `T`: a day is its midnight, and a time without a
`Z` or an offset is UTC. One that writes neither
has no value beside a duration or a date, with `==` and `!=` too, and a `.where()`
drops its event and counts it in `filters_without_value`. Two texts are compared
as texts, whatever they write.

What never has a value is refused when the program loads (E062): a duration or a
date beside `true`, a list, a map, or a text written out that writes neither, as
`2 * 5s > "soon"`. Two more are refused, which are likely a mistake:

- a number and a duration or a date, both written out, added or subtracted:
  `5 + 2s`. Write the number with its unit, `5s + 2s`;
- a time that the program divides into seconds, into minutes, into hours or into
  days, beside a duration or a date: `(b.timestamp - a.timestamp) / 1000 < 5s`, or
  `ring / 1000 < 5s` for a field declared `duration`. Write
  `b.timestamp - a.timestamp < 5s`, `ring < 5s`.

A field [declared `duration` or `timestamp`](types.md#durations-and-dates-in-a-field)
is read so by an operator whatever stands beside it.

A duration and a date leave the engine as the numbers that an operator reads: in
an output, a `.print()` and a `.log()`, a duration is its number of milliseconds,
and a date its milliseconds since 1970. `to_string(90s)` is `"90s"`.

## Operator Precedence (highest to lowest)

In expressions (`where`, `.where()`, `.emit()`, ...). Between the steps of a
`pattern`, `and` binds tightest, then `or`, then `->`; see
[Both and either](#both-and-either-and-or).

1. `()`, `[]`, `.`, `?.`
2. `**`, which groups to the right (`2 ** 3 ** 2` is `2 ** 9`); its right
   side may be negative (`2 ** -1`), and `-x ** 2` is `-(x ** 2)`
3. `-` (unary), `~`
4. `*`, `/`, `%`
5. `+`, `-`
6. `<<`, `>>`
7. `&`
8. `^`
9. `|`
10. `??`, which takes parentheses beside an operator of 2 to 9
11. `..`, `..=`
12. `<`, `<=`, `>`, `>=`, `==`, `!=`, `in`, `not in`, `is`, `is not`: one of
    them between two values, as `1 < x and x < 10`
13. `not`: `not a == b` is `not (a == b)`
14. `and`
15. `or`
16. `:=`
