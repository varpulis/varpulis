# Joins Reference

Complete reference for stream join types in VPL.

> **Joins run on the asynchronous engine only**, `varpulis-runtime`'s
> `Engine`. The synchronous path, which `Program`, `varpulis check`,
> `varpulis simulate` and a Vejas detect unit use, refuses a join when it
> loads the program (E105). It used to load the join and then fail on each
> event that reached it. No shipped command runs the asynchronous path since
> the platform was retired ([ADR-008](../adr/008-engine-only-platform-retired.md)).
> To correlate two event types on the synchronous path, use a sequence:
> `A as a -> B as b .where(b.key == a.key).within(5m)`. It differs from a
> join twice. It matches a `B` that comes after its `A` only. And a `B`
> pairs with each `A` of its key still waiting: two `A` with one key, then
> one `B`, give two results, where a join gives one, with the latest `A`.

## Join Types

| Type | Syntax | Left Preserved | Right Preserved | Unmatched side |
|------|--------|----------------|-----------------|----------------|
| Inner | `join(...)` | Only matched | Only matched | Not emitted |
| Left | `left_join(...)` | All | Only matched | Right key `null` |
| Right | `right_join(...)` | Only matched | All | Left key `null` |
| Full | `full_join(...)` | All | All | Its key `null` |

---

## Writing a Join

A join names its sources, then says in `.on()` which field of each source is
its key, then in `.window()` how far apart in time two events can be and
still match:

<!-- engine-refuses: E105 -->
```vpl
stream Payments = Payment.where(status == "settled")

stream Settled = join(Order, Payments)
    .on(Order.order_id == Payments.order_id)
    .window(5m)
    .emit(order: Order.order_id, amount: Order.amount, paid: Payments.amount)
```

- **A source** is an event type, or a stream declared above the join.
- **`.on()`** holds equalities between a field of one source and a field of
  another, joined by `and`. Each source appears with one field, its key, and
  the equalities link every source: `.on(A.k == B.k and B.k == C.k)` keys
  three sources by `k`. The fields may have different names:
  `.on(Order.id == Payment.order_id)`. A source may be named by the event
  type its stream reads, `Payment.order_id` for `Payments` above, when no
  other source reads that type.
- **`.window(<duration>)`** is how far apart in time two events can be and
  still match. A join without one is refused (E013). `lag:` lets a source
  run behind the newest by up to the lag and the window:
  `.window(5m, lag: 10m)` ([Clocks and Bounds](#clocks-and-bounds)).
- **The result's fields** are read by source, `Order.amount` and
  `Payments.amount`, and by the name `.on()` takes for a source:
  `Payment.amount` for `Payments` above, when no other source reads
  `Payment`. Where two sources read it, `Payment.amount` is refused when
  the program loads, as `.on()` refuses `Payment` (E016): it gave the
  fields of a source with no operator, or nothing. Each field is also
  given under its bare name, from the first source that carries it.

When an event comes, it is matched with the event of each other source that
has the same key value and that the join took last, among those the join
holds within its window ([Window Interaction](#window-interaction)). An inner
join emits one result per event that finds a match on every other source.

### What a join refuses

Each of these loaded and ran otherwise than written, or not at all. They are
refused when the program loads (E016), by `check` and by the engine:

| Written | What the engine did | Write instead |
|---|---|---|
| `join(stream Left = LeftEvent, ...)` | never read the name `Left`, so `Left.key` keyed nothing and `Left.n` had no value | declare `stream Left = LeftEvent` above the join and write `join(Left, ...)`, or `join(LeftEvent, ...)` |
| `RightEvent.on(...)` inside `join(...)` | read a clause's own `.on()` for one side at most | write `.on(...)` once, after the join |
| `.on(order_id)`, or no `.on()` | keyed the join by a field named `symbol`, or guessed one from the event | `.on(Order.order_id == Payment.order_id)` |
| `.on(A.a == B.a and A.b == B.b)` | kept one key per source, the last one written | one field per source; a key of several fields is not read yet |
| `.on(A.k == B.k and A.n > B.n)`, `or`, a constant | dropped every term but the equalities | a condition on a match goes in `.where()` after the join |
| `.on(A.k == B.k and C.k == D.k)` | matched all four on one value | link the two groups: `and B.k == C.k` |
| `join(A, B)` where `A` and `B` both read `Login` with no operator, or `join(Login, Login)` | gave each `Login` to one source only, so the join never matched | a sequence, below |
| `.aggregate()` on a join | aggregated each match alone | read the join from a stream with a time window, below |
| `.partition_by()`, `.print()`, `.log()`, `.pattern()`, `.forecast()` on a join | gathered the matches in a window by partition, or skipped the operator | read the join from another stream |

A `.watermark()` or an `.allowed_lateness()` on a source with no operator,
`stream O = Order.watermark(out_of_order: 10s)`, is refused too (E024): the
join reads such a source by its event type, so the setting did not reach
the join. Write it on the join, after `join(...)`, where it applies to
every source.

A `.where()` after the join tests the match the join made, with the event of
each other source it took last; it does not look for another pair in the
window.

A refused form, for reference:

<!-- engine-refuses: E016, E105 -->
```vpl
stream Result = join(
    stream Left = LeftEvent,
    stream Right = RightEvent.on(Left.key == Right.key)
)
    .window(5m)
    .emit(key: Left.key)
```

To correlate two events of one type, such as two logins of one user from two
countries within 10 minutes, write a sequence. It runs on every engine:

```vpl
stream Travel = Login as a -> Login as b
    .where(a.user == b.user and a.country != b.country)
    .within(10m)
    .emit(user: a.user, first: a.country, second: b.country)
```

To join two readings of one type, read it through streams whose operators
tell them apart, such as `stream Buys = Order.where(side == "buy")`.

---

## Inner Join

Produces output only when every source has an event with the key within the
window.

<!-- engine-refuses: E105 -->
```vpl
stream Result = join(LeftEvent, RightEvent)
    .on(LeftEvent.key == RightEvent.key)
    .window(5m)
    .emit(key: LeftEvent.key, n: LeftEvent.n, m: RightEvent.m)
```

**Behavior:**
- Events are buffered per source, by key value
- When a new event arrives, it is matched with the buffered event of each
  other source that has its key, is stamped within the window of it, and
  that the join took last
- Each source's events are let go once they are older than its bound
  ([Window Interaction](#window-interaction))

---

## Outer Joins

Measured on the asynchronous engine, with two orders and three payments:

| At | Event |
|----|-------|
| 0 ms | `Order { order_id: "o1", amount: 10.0 }` |
| 10 ms | `Order { order_id: "o2", amount: 20.0 }` |
| 20 ms | `Payment { order_id: "o1", paid: 10.0 }` |
| 30 ms | `Payment { order_id: "o3", paid: 5.0 }` |
| 40 ms | `Payment { order_id: "o1", paid: 11.0 }` |

<!-- engine-refuses: E105 -->
```vpl
stream Paid = left_join(Order, Payment)
    .on(Order.order_id == Payment.order_id)
    .window(1m)
    .emit(
        order: Order.order_id,
        payment: Payment.order_id,
        paid: Payment.paid,
        unpaid: Payment.order_id is null
    )
```

| At | `join` | `left_join` | `right_join` | `full_join` |
|----|--------|-------------|--------------|-------------|
| 0 ms | | o1, payment `null`, no `paid`, unpaid | | o1, payment `null`, no `paid`, unpaid |
| 10 ms | | o2, payment `null`, no `paid`, unpaid | | o2, payment `null`, no `paid`, unpaid |
| 20 ms | o1, o1, paid 10.0 | o1, o1, paid 10.0 | o1, o1, paid 10.0 | o1, o1, paid 10.0 |
| 30 ms | | | order `null`, o3, paid 5.0 | order `null`, o3, paid 5.0 |
| 40 ms | o1, o1, paid 11.0 | o1, o1, paid 11.0 | o1, o1, paid 11.0 | o1, o1, paid 11.0 |

- **An unmatched event comes out at once**, with the other side's key field
  `null` and none of the other side's fields: `Payment.order_id` is `null`,
  `Payment.paid` is not there. It is not held until the window closes. An
  `.emit()` that reads `Payment.paid` leaves it out, and counts it in
  `values_left_out`.
- **It comes out again when its match arrives**: in a left join, an order paid
  after it was placed is emitted twice, first unmatched, then matched.
- **Test the missing side with `is null`**: `Payment.order_id is null` and
  `Payment.paid is null` both hold for an unmatched order. `==` and `!=` with
  `null` are refused (E064): for a field the event does not carry they have no
  value, and a `.where()` drops the event.

`right_join(A, B)` is `left_join(B, A)` with the roles of the sources swapped.

### Orders without a payment

To find the events of one type that no event of another type follows, use an
absence. It emits once per order left unpaid, when its 5 minutes have passed,
where a left join emits every order at once, paid or not:

```vpl
pattern Unpaid =
    Order as o
    -> NOT Payment where order_id == o.order_id
    within 5m

stream UnpaidOrders = Unpaid
    .emit(order: o.order_id, amount: o.amount)
```

---

## Aggregating Matches

A join gives each match on its own. To count or sum the matches, read the
join from a stream with a time window:

<!-- engine-refuses: E105 -->
```vpl
stream Matches = join(Order, Payment)
    .on(Order.order_id == Payment.order_id)
    .window(5m)
    .emit(order: Order.order_id, paid: Payment.amount)

stream PaidPerMinute = Matches
    .window(1m)
    .aggregate(n: count(), total: sum(paid))
    .emit(n: n, total: total)
```

A match is dated at the latest event of its pair, so a window over the
join's results closes once the clocks of the join's sources pass its end,
as a window over any stream does. The join's own `.window()`, how far apart
the events of a match can be, does not hold it back.

---

## Multi-Source Joins

Every source is keyed by one field, and the equalities link them all:

<!-- engine-refuses: E105 -->
```vpl
stream Fulfilled = join(Order, Shipment, Invoice)
    .on(Order.order_id == Shipment.order_id and Shipment.order_id == Invoice.order_id)
    .window(1h)
    .emit(order: Order.order_id, carrier: Shipment.carrier, total: Invoice.total)
```

An event is matched with the event of each other source that has its key
value and that the join took last within the window: the join emits once
all three have one.

---

## Window Interaction

A join needs a time window, `.window(<duration>)`: two events match when
they are stamped at most that far apart, either way. Two keys are one when
`==` calls them equal, as for a partition: `7` and `7.0` join, `7` and `"7"`
do not. An event without its key field joins nothing, and counts in
`filters_without_value`. A join without a window, or with a count, a slide
or a session gap, is refused when the program loads (E013).

### Clocks and Bounds

Each source of a join has a clock: the latest time of an event the join has
taken from it, none before its first. The newest clock is the latest of
them. The join's lag is one window, or what its window sets with `lag:`, a
duration of zero or more. `.window(1m, lag: 5m)` matches two events at most
a minute apart, and lets a source run behind the newest by up to the lag
and the window, six minutes. `lag: 0s` gives the join one clock, the
newest: an event older than it less the window is late, and every source's
bound is the newest clock less the window.

The join holds an event of a source while it is not older than the
source's bound: the lowest clock among the other sources, never below the
newest clock less the lag, less the window. A source that has given no
event yet counts at the newest clock less the lag. So the join keeps the
events that an event of the slowest other source can match when it is
stamped at that source's clock or later, and none older than the newest
clock less the lag and the window. A clock only moves forward, and so does
a bound: when a source goes quiet, the bounds of the others follow the
newest clock.

When an event comes, it moves its source's clock to its time if it is
later. It is then matched, for each other source, with the event of its key
that the join took last among those the source holds that are stamped at
most a window before or after it. The event is held if it is not older than
its source's bound.

A longer lag costs memory. Of each source, the join holds at most:

- the events of the lag and the window behind the newest clock, those not
  older than the source's bound: the join lets go of the others each time
  a clock moves;
- 1,000 events per key, also after a restore;
- one entry per key in the source's index, which finds the events the
  bound has passed so that the join lets go of them.

After a burst of keys, a source's key map gives room back once its keys
fill less than a quarter of it, down to room for twice its keys. A map with
room for 1,024 keys or fewer keeps it.

### Events Out of Order

An event comes too late when it is older than its source's clock less the
window, or than the newest clock less the lag and the window. It joins
nothing, gives nothing in an outer join either, is not held and moves no
clock. It counts in `late_events`, as an event a time window refuses does.
An event out of order that is not too late is matched as any other: its
match can be stamped after it.

Each key keeps its events in the order the join took them. When a key holds
1,000 events of one source, the join lets go of those older than the
source's bound, then of the first it took, before it holds the next.

### Window Results

The result of an `.aggregate()` over a time window carries the window's
last instant ([When windows close](windows-aggregations.md#when-windows-close)).
A window partitioned by a key gives the results of the windows its clock
closes by that instant, and by key when two windows end together, so its
results come out in time order when its input does. A join reads each
result as an event of the time it carries, and judges it late as any
other. `examples/hvac_demo.vpl` joins two windows of 5 minutes partitioned
by zone within `.window(1m)`: a zone's temperature and humidity results
pair when their windows end at most a minute apart. Over 20 minutes of
readings of three zones, a temperature and a humidity of each zone every
minute, 10 s apart, fed in time order one event at a time, the join pairs
the 12 windows of each side, 9 while the input runs and 3 at its end, and
drops none as late. Fed in batches, it gives the same: a batch gives what
its events give one at a time, each event's windows closing before the
next event of the batch runs. When one pass closes the windows of several
streams, at the end of the input or after the clock jumps, it takes them in
time order, the earliest last instant first, whatever stream holds them,
and each result reaches the join before the next window closes. Within
the pass, a join below two windowed streams takes their results as it
takes the same results fed in time order after what the earlier passes
gave it: none comes late for it behind a later result of the other stream
from the same pass, but for two things that come after their time. The
absences that a later result makes due come after the results dated
between their deadline and that result: right after that result, in time
order, and a window below waits for them, or, at the end of the input,
before it reaches any stream. A window whose events go on gives them at
their own times when it closes, with what they start or feed ([When
windows close](windows-aggregations.md#when-windows-close)). A result
older than a clock that an earlier pass moved is judged by that clock, as
above.

### Snapshots

A snapshot keeps each source's clock and each event's time to the
nanosecond, and each key's events in the order the join took them. In event
time, a join restored from a snapshot this version writes gives what the
join that never stopped gives: the same results, in the same order, and the
same counts, whether the engine was just loaded or went on past the
snapshot. A snapshot written by an earlier version keeps no clocks: the
restore gives each source the latest time of its events the snapshot holds.
One older still keeps each event's time to the millisecond, and the restore
reads it so. A key that such a snapshot filed under two texts holds its
events in time order. A snapshot does not write the lag: a restore takes the
window and the lag of the program it restores.

### Window Time

A join's window is judged in the time its events carry. On a join,
`.window()` reads a size and `lag:`, and nothing else: a count, a slide or a
session gap is refused (E013), and `policy:` is refused on every window
(E080). Any other window refuses `lag:` (E080). A lag below zero, or one
that is not a duration the load reads, is refused (E061). The longest the
parser reads, `9223372036854775807ns`, holds each bound to the clocks'
range.

---

## Performance Notes

- **Buffer size**: each source holds, by key value, its events not older
  than its bound: at most the lag and the window behind the newest clock,
  at most 1,000 events per key, also after a restore, and one entry per
  key in its index. Its key map gives room back after a burst of keys
  ([Clocks and Bounds](#clocks-and-bounds))
- **Match complexity**: a new event is compared only with the buffered events
  that share its key value
- **Window size**: smaller windows reduce memory

The buffers are keyed by the join key already, so a join takes no
`.partition_by()` (E016).

---

## Implementation

| Component | Location |
|-----------|----------|
| JoinType enum | `varpulis-core/src/ast.rs` |
| How `.on()` is read, for `check` and the engine | `varpulis-core/src/validate/join.rs` |
| Matching and null emission | `varpulis-runtime/src/join.rs` |

---

## See Also

- [Outer Joins Tutorial](../tutorials/outer-joins-tutorial.md): outer joins step by step
- [Language Tutorial Part 5: Joins](../tutorials/language-tutorial.md#part-5-joins): inner joins
- [Windows & Aggregations Reference](windows-aggregations.md): window types
