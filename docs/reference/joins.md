# Joins Reference

Complete reference for stream join types in VPL.

A join pairs the events of several sources that carry one key and lie close
in time, whichever comes first. A sequence correlates two event types too,
`A as a -> B as b .where(b.key == a.key).within(5m)`, and differs from a
join twice. It matches a `B` that comes after its `A` only. And a `B` pairs
with each `A` of its key still waiting: two `A` with one key, then one `B`,
give two results, where a join gives one, with the `A` it took last.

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

```vpl
stream Payments = Payment.where(status == "settled")

stream Settled = join(Order, Payments)
    .on(Order.order_id == Payments.order_id)
    .window(5m)
    .emit(order: Order.order_id, amount: Order.amount, paid: Payments.amount)
```

- **A source** is an event type, or a stream, declared above the join or
  below it.
- **`.on()`** holds equalities between a field of one source and a field of
  another, joined by `and`. Each source appears with one field, its key, and
  the equalities link every source: `.on(A.k == B.k and B.k == C.k)` keys
  three sources by `k`. The fields may have different names:
  `.on(Order.id == Payment.order_id)`. `timestamp` there is the time of the
  event, in milliseconds, as everywhere else:
  `.on(Order.timestamp == Payment.timestamp)` matches two events of one
  instant, however each writes it. Two keys match when they are
  [one value](../language/operators.md#what-is-equal-is-one-value): 2000 and
  2000.0 do. A key that a source declares `timestamp` or `duration` is the time
  that it writes ([Keys That Are Times](#keys-that-are-times)). A source may be
  named by the event type its stream reads, `Payment.order_id` for `Payments`
  above, when no other source reads that type. A sequence, a join or a merge
  reads several events or types: as a source it has its own name only.
- **`.window(<duration>)`** is how far apart in time two events can be and
  still match. A join without one is refused (E013). How long the join waits
  for a source that runs behind, or for events out of order, is set beside
  it ([How Long a Join Waits](#how-long-a-join-waits)).
- **The result's fields** are read by source, `Order.amount` and
  `Payments.amount`, and by the name `.on()` takes for a source:
  `Payment.amount` for `Payments` above, when no other source reads
  `Payment`. Where two sources read it, `Payment.amount` is refused when
  the program loads, as `.on()` refuses `Payment` (E016). Each field is also
  given under its bare name, from the first source that carries it, but for
  `timestamp` and `@timestamp`: the match has its own time.
  `Payment.amount` is the field of a payment and of nothing else: a match
  without one has none, whatever its order carries, an object `Payment` with
  an `amount` included, which is `Order.Payment`. It reads so wherever the
  match goes as it is: in the streams below, in the functions they call, in a
  join that takes it as a source ([A Match as It Is](#a-match-as-it-is)).
- **`Order.timestamp`** is the time of the order's event, in epoch
  milliseconds, as `alias.timestamp` is in a sequence
  ([The Times of a Match](#the-times-of-a-match)), and `Order.event_type` its
  type: the name of the source. A stream with no operator,
  `stream Paid = Payment`, gives the events it reads as they are, and
  `Paid.event_type` is `Payment`. So does one that reads another such stream,
  `stream Recent = Paid`: `Recent.event_type` is `Payment`. The fields of a
  source are read by its own name or by that of what it reads itself,
  `Recent.amount` or `Paid.amount`, not `Payment.amount`.

When an event comes, it is matched with the event of each other source that
has the same key value and that the join took last, among those the join
holds within its window ([Window Interaction](#window-interaction)). An inner
join emits one result per event that finds a match on every other source.
An event that two sources give, `Order` and
`stream Large = Order.where(amount > 100)`, comes by each in turn: first by
the source it reaches through fewer streams, those with no operator left out.
When it goes through as many to reach each, its two ways part at two streams,
and it comes first by the way of the one declared first. So
`left_join(Order, Large)` gives a large order matched with itself, and any
other alone.

A `.where()` after the join tests the match the join made, with the event of
each other source it took last; it does not look for another pair in the
window.

### Keys That Are Times

A field declared `duration` or `timestamp` takes a number of milliseconds or a
text ([Durations and Dates in a Field](../language/types.md#durations-and-dates-in-a-field)).
Where an equality of `.on()` has such a field, the key is that time, as
[`==` reads it](../language/operators.md#durations-and-dates):

```vpl
event Planned:
    train: str
    at: timestamp

event Seen:
    gate: str
    at: timestamp

stream Passed = join(Planned, Seen)
    .on(Planned.at == Seen.at)
    .window(1h)
    .emit(train: Planned.train, gate: Seen.gate)
```

A train planned at `"2025-12-01T10:00:00Z"` and seen at
`"2025-12-01T11:00:00+01:00"`, or at `1764583200000`, is one key. So are
`"5s"`, `"5000ms"` and `5000` in a field declared `duration`.

- The join has one key for all its sources: one equality that declares a time
  has every source read by it, one that declares nothing included.
- A text that writes no such time is itself: `"N/A"` matches `"N/A"`.
- Where one equality declares a duration and another a date, and where none
  declares either, a key is the value that came: a duration and the number of
  its milliseconds, or a date and a text that writes it, are then two keys.
- A join that goes on from a snapshot files the events it holds under the keys
  read so.

### The Times of a Match

The result is dated at the latest of its events, and `timestamp` reads that
time. An event that an outer join gives alone is dated at the last instant a
match could have, its own time plus the window
([Outer Joins](#outer-joins)). `Order.timestamp` reads the time of the order,
and `Payments.timestamp` or `Payment.timestamp` that of the payment:

```vpl
stream Slow = join(Order, Payment)
    .on(Order.order_id == Payment.order_id)
    .window(1h)
    .where(Payment.timestamp - Order.timestamp > 10m)
    .emit(order: Order.order_id, ms: Payment.timestamp - Order.timestamp)
```

- The `.where()`, the `.select()` and the `.emit()` of the join read them,
  and so do the streams below a join that gives its matches
  [as they are](#a-match-as-it-is), an `.aggregate()` of theirs included:
  `max(Payment.timestamp - Order.timestamp)`. After a `.select()`, an
  operator or a stream reads what the `.select()` gives, and a time only
  where it names one, `.select(id: Order.id, at: Order.timestamp)`: any
  other name is refused when the program loads
  ([E055](../language/syntax.md#the-names-an-event-holds)).
- A side with no event, in an outer join, has no time:
  `Payment.timestamp is null` holds.
- They are no fields of the result: an output carries one only where an
  `.emit()` or a `.select()` names it.
- An event whose time fields hold no time has none here either, and a match
  that holds one carries `"@time_unreadable": true`
  ([The time of an event](../language/syntax.md#the-time-of-an-event)).

### A Match as It Is

A join with no `.select()`, and no `.emit()` that names fields, gives its
matches as they are, to the streams below and to its `.to()`. A `.to()`
before one of the two takes them so too. Such a match carries each field of
an event under its source's name, `Payments.amount`, under the source's
other name when it has one, `Payment.amount`, and under its bare name,
`amount`, from the first source that carries it. An object that has the name
of a source is under the name of the source that carries it alone,
`Order.Payment`. A `.select()`, or an `.emit()` that names fields, gives
these fields and nothing else. The topic of a `.to()` reads the match by these
names too: `topic: "paid." + Payment.region`.

A source may give matches itself: those of a sequence, or of another join.
The match of the join holds them, and their steps and their sources are read
through it: `count(b)`, `b.x`, `first(b).x`. Where two sources have a step of
one name, or a source, `b.x` is that of the first in the join that gives `x`, as
a bare name is; `count(b)` and `first(b)` are of the first that has a step `b`.
In one name, `` `b.x` `` is the field of a source `b` and never that of a step,
which the match gives as `b_x`.

The name of a source alone is [its event](../language/syntax.md#an-event-by-its-name),
a map of its fields: `is_valid(Payment)`, `.emit(payment: Payment)`. It is null
where the match has none. An object of that name in the event of another source,
`Payment: map`, is not in its way: the match holds it under the name of its
source alone. A field that the other source declares otherwise is: `Payment` is
that field, and for one declared `any`, which may be either, `varpulis check`
says so (W055).

A step of a sequence below reads the bare fields of a match, `m.amount` in
`Matches as m -> Refund as r`, the event of a source, `m.Payment`, and its
fields, `m.Payment.amount`, or in one name between backquotes
``m.`Payment.amount` ``. An `.emit()` of the join gives the fields it needs names
of their own.

A source gives one event: `sum(Payment.amount)`, `avg()`, `min()` and `max()` of
a number of it, or of its time, are that number, as they are of a step that takes
one event.

### Names a Match Does Not Hold

A name that no match of a join can give a value is refused when the program
loads (E055): in the operators of the join, in the streams that read its
matches as they are, and in the functions they call.

| Written | Why it has no value | Write instead |
|---|---|---|
| `Paymnt.amount` | no source has that name | `Payment.amount` |
| `Payment.amount` where two sources read `Payment`, in a stream below the join | each source's fields are under its own name | `Refunds.amount` or `Charges.amount` |
| `Order.timestamp` after `.select(id: Order.id)` | the `.select()` gives `id` and nothing else | `.select(id: Order.id, at: Order.timestamp)`, then `at` |

A source that is a stream with a `.select()`, an `.aggregate()` or an
`.emit()` gives the names of that operator and no other: `Paid.region` is
refused when `Paid` ends in `.emit(id: id)`, in the `.on()` too, whose keys are
read on the events of the sources. An event type may carry any field,
and `Payment.region` loads: `varpulis check` warns about it where the
type is declared without it (W034). Such an event may also carry an object,
whose fields a bare `user.name` reads: where a source is an event type, the name
of no source loads, with a warning (W055) when it is near a source's and begins
in the same case, as `Paymnt.amount` does, or when it is that of a declared
event type or of a stream which the join does not read. `Payment.amount` where
two sources read `Payment`, and a source's name read as a number or a text,
`Payment > 100`, load with the same warning. A field that its `event` declares
gets none.

A stream may read other events beside the matches, `merge(Matches, Alert)`. An
`Alert` may carry an object `Payment`, and a stream may give a field of that
name: `Payment is null` is about that field there, on the matches too, with a
warning (W055), and `Payment.amount` reads the source. Where none of the events
read can hold one, `Payment` alone is the event of the source.

A key of `.partition_by()` is one name, and `region` below a join is that of
the first source that carries it. To partition by another's, name it first:

```vpl
stream Paid = join(Order, Payment)
    .on(Order.order_id == Payment.order_id)
    .window(5m)
    .select(region: Payment.region, amount: Payment.amount)

stream ByRegion = Paid
    .partition_by(region)
    .window(1h)
    .aggregate(total: sum(amount))
    .emit(region: region, total: total)
```

### What a join refuses

These are refused when the program loads (E016), by `check` and by the
engine:

| Written | Why it is refused | Write instead |
|---|---|---|
| `join(stream Left = LeftEvent, ...)` | a source is an event type or a stream of the program: `Left` is neither | declare `stream Left = LeftEvent` outside the join and write `join(Left, ...)`, or `join(LeftEvent, ...)` |
| `RightEvent.on(...)` inside `join(...)` | one `.on()` keys every source | write `.on(...)` once, after the join |
| `.on(order_id)`, or no `.on()` | it does not say which field keys each source | `.on(Order.order_id == Payment.order_id)` |
| `.on(A.a == B.a and A.b == B.b)` | a source has one key | one field per source; a key of several fields is not read yet |
| `.on(Auth.source.ip == Flow.source.ip)` | a key is a field of the event, not a path inside one | declare `stream AuthIp = Auth.emit(ip: source.ip, user: user)`, the same for `Flow`, and join `AuthIp` and `FlowIp` on `ip` |
| `.on(A.k == B.k and A.n > B.n)`, `or`, a constant | `.on()` holds equalities between two sources, and nothing else | a condition on a match goes in `.where()` after the join |
| `.on(A.k == B.k and C.k == D.k)` | nothing links `A` and `B` to `C` and `D` | link the two groups: `and B.k == C.k` |
| `left_join(A, B, C)`, or a `right_join` or a `full_join` of more than two | an outer join has two sources, the side it keeps and the other | join the third to the result, [below](#multi-source-joins) |
| `join(A, B)` where `A` and `B` both read `Login` with no operator, or through others that have none, or `join(Login, Login)` | each `Login` would be on both sides | a sequence, below |
| `.aggregate()` on a join | no window gathers the matches: it would aggregate each one alone | read the join from a stream with a time window, [below](#aggregating-matches) |
| `.partition_by()`, `.print()`, `.log()`, `.pattern()` on a join | a join runs `.where()`, `.select()`, `.emit()`, `.to()`, `.process()` and `.alert()` on each match | read the join from another stream |

A `.watermark()` or an `.allowed_lateness()` on a source with no operator,
`stream O = Order.watermark(out_of_order: 10s)`, or on such a stream that the
source reads, is refused too (E024): the join takes the events of such a source
as they come, so the setting would not reach it. Write it on the join, after
`join(...)`, where it applies to every source.

An outer join closes on the clock, so neither of its sources is a session
window or a count window whose events go on without an `.aggregate()`, or reads
one through any chain of streams (E017,
[When windows close](windows-aggregations.md#when-windows-close)).

A refused form, for reference:

<!-- engine-refuses: E016 -->
```vpl
stream Result = join(
    stream Left = LeftEvent,
    stream Right = RightEvent.on(Left.key == Right.key)
)
    .window(5m)
    .emit(key: Left.key)
```

To correlate two events of one type, such as two logins of one user from two
countries within 10 minutes, write a sequence:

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

An outer join gives the pairs that the inner join gives, each with the event
that completes it, but for an event that comes when the other one has been
given alone. It gives each event of a side it keeps that is in no pair once,
alone, when nothing can match it any more.

With two orders and three payments, in this order:

| At | Event |
|----|-------|
| 0 ms | `Order { order_id: "o1", amount: 10.0 }` |
| 10 ms | `Order { order_id: "o2", amount: 20.0 }` |
| 20 ms | `Payment { order_id: "o1", paid: 10.0 }` |
| 30 ms | `Payment { order_id: "o3", paid: 5.0 }` |
| 40 ms | `Payment { order_id: "o1", paid: 11.0 }` |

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

Each type of join gives these results, each at the time it carries:

| At | `join` | `left_join` | `right_join` | `full_join` |
|----|--------|-------------|--------------|-------------|
| 20 ms | o1, o1, paid 10.0 | o1, o1, paid 10.0 | o1, o1, paid 10.0 | o1, o1, paid 10.0 |
| 40 ms | o1, o1, paid 11.0 | o1, o1, paid 11.0 | o1, o1, paid 11.0 | o1, o1, paid 11.0 |
| 1 min 10 ms | | o2, payment `null`, no `paid`, unpaid | | o2, payment `null`, no `paid`, unpaid |
| 1 min 30 ms | | | order `null`, o3, paid 5.0 | order `null`, o3, paid 5.0 |

- **An event alone** has the other side's key field `null` and none of the
  other side's fields: `Payment.order_id` is `null`, `Payment.paid` is not
  there. The key is `null` under that side's name only: the bare `order_id`
  is the order's. An `.emit()` that reads `Payment.paid` leaves it out, and
  counts it in `values_left_out`.
- **It is dated at the last instant a match could have**, its own time plus
  the window, as an absence is dated at its deadline. `Order.timestamp` is
  the time of the order.
- **It comes out once the other source's clock has passed that instant**
  ([When an Event Comes Out Alone](#when-an-event-comes-out-alone)): o2 at the
  first payment stamped after 1 min 10 ms, whatever its order, or at the end
  of the input.
- **"In no pair" is what the join did with it.** Of two orders of one key,
  then one payment, the payment takes the last order, and the first comes out
  alone. A match that a `.where()` after the join drops is a pair all the
  same: its events do not come out alone.
- **Test the missing side with `is null`**: `Payment is null` holds for an
  unmatched order, and so do `Payment.order_id is null` and
  `Payment.paid is null`. `==` and `!=` with `null` are refused (E064): for a
  field the event does not carry they have no value, and a `.where()` drops the
  event.

That holds too where the event of one source has an object of the other's name,
as in log schemas that give each subject its object:

```vpl
event network:
    host: str
    port: int
    process: map

event process:
    host: str
    name: str

stream Unknown = left_join(network, process)
    .on(network.host == process.host)
    .window(1m)
    .where(process is null)
    .emit(host: network.host, port: port, by: network.process.name)
```

`Unknown` gives, once, each connection from a host of which no `process` came in
the minute before it or after it, whatever its own object `process` holds: that
is `network.process` on the match ([A Match as It Is](#a-match-as-it-is)).

`right_join(A, B)` is `left_join(B, A)` with the roles of the sources swapped. A
field read by its bare name is still that of the first source written, `A` here,
that carries it.

### When an Event Comes Out Alone

With `.window(5m)`, an order of 9:00 can match a payment stamped 9:05 at the
latest. If none has, the order comes out alone, dated 9:05, once no such
payment can come any more:

- **The clock of the payments is past 9:05.** It is the slowest clock of the
  event types feeding the other source, each held back by the `.watermark()`
  of the streams on the way, by the `.allowed_lateness()` of an outer join
  there, and by the length of a window there whose events go on without an
  `.aggregate()`, as the clock of a window is
  ([When windows close](windows-aggregations.md#when-windows-close)). Each
  event of those types moves it, whatever its key, and those that a filter of
  the source stops too. A type that has not been read yet holds the order, as
  it holds an absence: with `stream Paid = merge(Card, Transfer)` as the other
  source and no transfer yet, a card payment of 9:06 does not let the order
  out.
- **Or the payments are too far behind**: the newest clock of all the types
  feeding the join, each held back by the first two of these alone, less the
  join's lag, is past 9:05. The lag is one window unless `lag:` sets it
  ([Clocks and Bounds](#clocks-and-bounds)), so when no payment comes at all,
  the order comes out at the first order stamped after 9:10.
- **The join's delay comes on top**: with `.watermark(out_of_order: 30s)` or
  `.allowed_lateness(30s)`, a clock has to be 30 seconds further, for the
  payments that come late.
- On a live host with an idle grace, the clock of a type gone quiet moves on
  with the time that goes by, and the order comes out about a grace late.
- At the end of the input, each order left comes out, dated as above.

What has come counts, whichever clock lets the order out. The order waits for
a payment that has come and that the join has yet to read. It also waits while
a stream above the payments can still give one stamped 9:05 or before from
what has come: a window that is still open, an absence whose deadline has not
passed, another outer join. With payments counted by the minute, the count that
a payment of 9:03:50 opens is dated 9:04:49.999999999 and comes with the first
payment of 9:04:50 or later: until then the order waits for it, however far the
orders have gone. If no other payment comes, that minute stays open, and the
orders wait until an idle grace ends it or 10,000 events wait ([What a stream
reads first](windows-aggregations.md#what-a-stream-reads-first)). The lag gives
up the payments that have not come, and no others.

Two orders that come out at one instant follow one another the same way at every
run of a program, and so do the matches of one deadline of a pattern: which
comes first is not promised.

It comes out in time order among the closes of windows and the ends of
absences. A stream below the join reads it in its place, as it reads the
result of a window ([What a stream reads
first](windows-aggregations.md#what-a-stream-reads-first)): a window below
takes it in the window that holds 9:05.

The delay is there for what comes out of order, on both sides. With
`.watermark(out_of_order: 30s)`, the order waits for a payment up to 30 seconds
behind the clock of the payments, and an order up to 30 seconds behind the
others finds the payment made before it: without the delay, the join may have
let go of that payment, and the order comes out alone.

### Orders without a payment

A left join gives each order that no payment matched, once its 5 minutes have
passed: that of 9:00 at the first payment stamped after 9:05, whatever its
order, or at the first order stamped after 9:10.

```vpl
stream UnpaidOrders = left_join(Order, Payment)
    .on(Order.order_id == Payment.order_id)
    .window(5m)
    .where(Payment.order_id is null)
    .emit(order: Order.order_id, amount: Order.amount)
```

An order whose `order_id` is `null` matches a payment whose `order_id` is
`null`, and that pair passes the `.where()` as well. Where a key can be
`null`, write `Payment.timestamp is null`: every payment has a time.

An absence says it of the payments that come after the order:

```vpl
pattern Unpaid =
    Order as o
    -> NOT Payment where order_id == o.order_id
    within 5m

stream UnpaidOrders = Unpaid
    .emit(order: o.order_id, amount: o.amount)
```

When each order has a key of its own and no payment comes before its order,
the two give the same orders at the same times. They differ where:

- a payment is stamped up to 5 minutes before its order: it pays it in the
  join, and does not in the absence;
- two orders have one key: a payment pays one of them in the join, the last one
  taken, and ends the wait of both in the absence;
- the payments are further behind the orders than the join's lag, one window
  unless `lag:` sets it: the join gives them up. The absence waits for the
  clock of the payments, however far the orders have gone, and says nothing
  before the first payment;
- an order has no `order_id`, or comes too late for the join
  ([Events Out of Order](#events-out-of-order)): the absence gives it, and the
  join leaves it out and counts it, in `filters_without_value` or in
  `late_events`;
- the input ends: the join gives every order left. An absence whose 5 minutes
  no event has passed gives nothing.

---

## Aggregating Matches

A join gives each match on its own. To count or sum the matches, read the
join from a stream with a time window:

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

```vpl
stream Fulfilled = join(Order, Shipment, Invoice)
    .on(Order.order_id == Shipment.order_id and Shipment.order_id == Invoice.order_id)
    .window(1h)
    .emit(order: Order.order_id, carrier: Shipment.carrier, total: Invoice.total)
```

The join emits once all three have an event of the key, all within the
window of one another. Each source gives the event it took last. When those
are too far apart, the join takes the latest ones that fit together: with
`.window(10m)`, a shipment at 9:12, an order at 9:00 and then an invoice at
9:05 give nothing, and with another shipment at 9:01, taken before, they give
the match of 9:00, 9:01 and 9:05. The order of the names in `join(...)`
changes nothing, and with one event of the key a source, neither does the
order in which they arrive.

An outer join has two sources. To keep the events of one through a third,
join the third to the result of the first two:

```vpl
stream Paid = left_join(Order, Payment)
    .on(Order.order_id == Payment.order_id)
    .window(1h)
    .emit(order_id: Order.order_id, paid: Payment.paid)

stream Status = left_join(Paid, Shipment)
    .on(Paid.order_id == Shipment.order_id)
    .window(1h)
    .emit(order: Paid.order_id, paid: Paid.paid, carrier: Shipment.carrier)
```

Each order comes out once, with what it has:

| At | Event |
|----|-------|
| 0 min | `Order { order_id: "o1" }` |
| 5 min | `Order { order_id: "o2" }` |
| 10 min | `Shipment { order_id: "o1", carrier: "DHL" }` |
| 15 min | `Shipment { order_id: "o2", carrier: "UPS" }` |
| 20 min | `Payment { order_id: "o1", paid: 10.0 }` |

| At | `Status` |
|----|----------|
| 20 min | o1, paid 10.0, carrier DHL |
| 65 min | o2, no `paid`, carrier UPS |

`Paid` gives o2 alone, dated an hour after the order, and `Status` matches it
at that time: the shipment of 15 min is within the hour before it. An order
with neither comes out of `Status` two hours after it was placed. So give the
second join a window at least as long as the first, to match a shipment sent
right after the order.

A `full_join` keeps the events of both its sides, so the key of its result
is on one side or on the other. Give it from whichever has it, or the events
of one side reach the next join without a key:

```vpl
stream Billed = full_join(Order, Payment)
    .on(Order.id == Payment.order)
    .window(1h)
    .emit(id: coalesce(Order.id, Payment.order), paid: Payment.paid)

stream All = full_join(Billed, Shipment)
    .on(Billed.id == Shipment.order)
    .window(1h)
    .emit(id: coalesce(Billed.id, Shipment.order), paid: Billed.paid, carrier: Shipment.carrier)
```

---

## Window Interaction

A join needs a time window, `.window(<duration>)`: two events match when
they are stamped at most that far apart, either way. Two keys are one when
[`==` calls them equal](../language/operators.md#what-is-equal-is-one-value):
`7` and `7.0` join, and `[7]` and `[7.0]`; `7` and `"7"` do not. A key that is
declared a date or a duration is [the time that it writes](#keys-that-are-times),
which the key of a partition is not.
`null` is a key like another: two events whose key is `null` match.
An event without its key field joins nothing, gives nothing in an
outer join either and moves no clock of the pairs; it counts in
`filters_without_value`.
A join without a window, or with a count, a slide or a session gap, is
refused when the program loads (E013).

### How Long a Join Waits

A match comes out with the event that completes it, whatever the settings:
they say how far behind an event can come and still be matched.

| To allow | Write on the join | Beside it |
|---|---|---|
| events further apart in one match | a longer `.window()`: `.window(10m)` | |
| a source that runs behind another, its own events in order | `lag:`, `.window(5m, lag: 10m)` | the join holds more events |
| events out of order, with the streams below waiting for their matches | `.watermark(out_of_order: 30s)` | the join holds more events, and the windows below close 30 seconds later |
| events out of order, with nothing below an inner join waiting | `.allowed_lateness(30s)` | the join holds more events, and a match dated in a window that has closed below counts there in `late_events` |

The last two add up: with both above, the join allows a minute of disorder,
and the windows below an inner join wait for half of it.

An event that an outer join gives alone waits for all of it
([When an Event Comes Out Alone](#when-an-event-comes-out-alone)), and so does
all that is below an outer join: with both above, a window there closes a
minute later.

### Clocks and Bounds

A join goes by two clocks. The pairs go by what the join has taken from its
sources, as said here. The events that an outer join gives alone go by what
the program has read of the types feeding them, those that a filter stops and
those without a key included
([When an Event Comes Out Alone](#when-an-event-comes-out-alone)).

For the pairs, a source that reads several types,
`stream Paid = merge(Card, Transfer)`, is as far as the one that is ahead. With
`.window(5m)`, a card payment of 9:06 lets the order of 9:00 go from the pairs,
and a transfer of 9:04 that comes after it does not match the order. A
`.watermark()` on a stream above the join changes nothing there: the order waits
for it before it comes out alone, and a payment of 9:04 that comes meanwhile
does not match it. Write how far the payments come behind one another in the
`.watermark()` of the join: with `.watermark(out_of_order: 2m)`, that transfer
matches the order.

Each source of a join has a clock: the latest time of an event the join has
taken from it, none before its first. The newest clock is the latest of
them. The join's delay is its `.watermark(out_of_order: ...)` and its
`.allowed_lateness()` added up, nothing without them, and the join reads
each clock that far behind: below and in
[Events Out of Order](#events-out-of-order), a clock is the clock less the
delay.

The join's lag is one window, or what its window sets with `lag:`, a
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
most a window before or after it. With three sources or more, two of those
can be more than a window apart: the join then takes the latest span, one
window long, that holds the new event and an event of each other source, and
in it the event each took last; with no such span, there is no match. The
event is held if it is not older than its source's bound.

A longer lag or delay costs memory. Of each source, the join holds at most:

- the events of the delay, the lag and the window behind the newest event,
  those not older than the source's bound: the join lets go of the others
  each time a clock moves;
- 1,000 events per key, also after a restore;
- one entry per key in the source's index, which finds the events the
  bound has passed so that the join lets go of them;
- in an outer join, each event of a side it keeps that is in no pair, until
  it comes out alone, however many its key has.

After a burst of keys, a source's key map gives room back once its keys
fill less than a quarter of it, down to room for twice its keys. A map with
room for 1,024 keys or fewer keeps it.

### Events Out of Order

An event comes too late when it is older than its source's clock less the
window, or than the newest clock less the lag and the window. It joins
nothing, gives nothing in an outer join either, is not held and moves no
clock. It counts in `late_events`, as an event a time window refuses does.
An event out of order that is not too late is matched as any other, with what
the join still holds: its match can be stamped after it, and one stamped before
it can be gone, unless the delay keeps it.

Each key keeps its events in the order the join took them. When a key holds
1,000 events of one source, the join lets go of the first it took before it
holds the next. A later event could still have matched it, so it counts in
`join_events_evicted`. An event the join lets go of as older than its
source's bound does not: no event in order could match it any more. In an
outer join, an event of a side it keeps that the join lets go of so, in no
pair, comes out alone at its instant, as any other.

### Window Results

The result of an `.aggregate()` over a time window carries the window's
last instant ([When windows close](windows-aggregations.md#when-windows-close)).
A window partitioned by a key gives the results of the windows its clock
closes by that instant, and by key when two windows end together, so its
results come out in time order when its input does. A join reads each
result as an event of the time it carries, and judges it late as any
other. `examples/hvac_demo.vpl` joins two windows of 5 minutes partitioned
by zone within `.window(1m)`: a zone's temperature and humidity results
pair when their windows end at most a minute apart. Over the events shipped
with it, `examples/hvac_demo.evt`, 20 minutes of readings of three zones, a
temperature and a humidity of each zone every minute, 10 s apart, the join
pairs the 12 windows of each side, 9 while the input runs and 3 at its end,
and drops none as late. Fed in batches, it gives the same: a batch gives what
its events give one at a time, the windows that an event ends closing before
the streams read it. When one pass closes the windows of several streams
after the clock jumps, it takes them in time order, the earliest last instant
first, those of one instant in the order the program declares their streams,
and each result reaches the join before the next window closes. So when two
windows of one key end together, a left join gives their results as one pair,
whichever stream is declared first.

A join below a windowed stream reads the results and the events it is given
in time order, while they come and at the end of the input: an event waits
for the results due before it
([What a stream reads first](windows-aggregations.md#what-a-stream-reads-first)).
So no result comes late for it behind an event, or behind a result of the
other stream. The events of a session window without an `.aggregate()`, and
an input event that comes behind what the join has read, are read as they
come, and judged by the join's clocks as above.

### Snapshots

A snapshot keeps each source's clock and each event's time to the
nanosecond, and each key's events in the order the join took them. In event
time, a join restored from a snapshot this version writes gives what the
join that never stopped gives: the same results, in the same order, and the
same counts, whether the engine was just loaded or went on past the
snapshot. A snapshot written by an earlier version keeps no clocks: the
restore gives each source the latest time of its events the snapshot holds.
A snapshot keeps the events that are still to come out alone too. In one
written by an earlier version there are none, since that version gave each
event of a side the join keeps as it came: after a restore from it, those
events are matched as any other, and do not come out alone.
One older still keeps each event's time to the millisecond, and the restore
reads it so. A key that such a snapshot filed under two texts holds its
events in time order.

A snapshot names the kind of the join, its sources, the key of each, its window,
its lag and its delay. A program where one of them is another refuses it while
the join holds an event: it can lack some that the join of this program still
needs. So does a program where a source that only filters reads another type; its
condition can change, and the events that it let in before stay. A snapshot
written by an earlier version names the sources, their keys and the window
alone, and the restore takes the kind, the lag and the delay of the program.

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
  than its bound: at most the delay, the lag and the window behind the
  newest event, at most 1,000 events per key, also after a restore, and one
  entry per key in its index. Its key map gives room back after a burst of
  keys ([Clocks and Bounds](#clocks-and-bounds))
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
| How the sources and `.on()` are read, for `check` and the engine | `varpulis-core/src/validate/join.rs` |
| Matching and null emission | `varpulis-runtime/src/join.rs` |

---

## See Also

- [Outer Joins Tutorial](../tutorials/outer-joins-tutorial.md): outer joins step by step
- [Language Tutorial Part 5: Joins](../tutorials/language-tutorial.md#part-5-joins): inner joins
- [Windows & Aggregations Reference](windows-aggregations.md): window types
