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
  instant, however each writes it. A source may be named by the event type
  its stream reads, `Payment.order_id` for `Payments` above, when no other
  source reads that type. A sequence, a join or a merge reads several events
  or types: as a source it has its own name only.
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
  `Paid.event_type` is `Payment`.

When an event comes, it is matched with the event of each other source that
has the same key value and that the join took last, among those the join
holds within its window ([Window Interaction](#window-interaction)). An inner
join emits one result per event that finds a match on every other source.
An event that two sources give, `Order` and
`stream Large = Order.where(amount > 100)`, comes by each in turn: first by
the source it reaches through fewer streams. When it goes through as many to
reach each, its two ways part at two streams, and it comes first by the way of
the one declared first. So `left_join(Order, Large)` gives a large order
alone, then matched.

A `.where()` after the join tests the match the join made, with the event of
each other source it took last; it does not look for another pair in the
window.

### The Times of a Match

The result is dated at the latest of its events, and `timestamp` reads that
time. `Order.timestamp` reads the time of the order, and
`Payments.timestamp` or `Payment.timestamp` that of the payment:

```vpl
stream Slow = join(Order, Payment)
    .on(Order.order_id == Payment.order_id)
    .window(1h)
    .where(Payment.timestamp - Order.timestamp > 600000)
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
| `join(A, B)` where `A` and `B` both read `Login` with no operator, or `join(Login, Login)` | each `Login` would be on both sides | a sequence, below |
| `.aggregate()` on a join | no window gathers the matches: it would aggregate each one alone | read the join from a stream with a time window, [below](#aggregating-matches) |
| `.partition_by()`, `.print()`, `.log()`, `.pattern()` on a join | a join runs `.where()`, `.select()`, `.emit()`, `.to()`, `.process()` and `.alert()` on each match | read the join from another stream |

A `.watermark()` or an `.allowed_lateness()` on a source with no operator,
`stream O = Order.watermark(out_of_order: 10s)`, is refused too (E024): the
join takes the events of such a source as they come, so the setting would not
reach it. Write it on the join, after `join(...)`, where it applies to every
source.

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

| At | `join` | `left_join` | `right_join` | `full_join` |
|----|--------|-------------|--------------|-------------|
| 0 ms | | o1, payment `null`, no `paid`, unpaid | | o1, payment `null`, no `paid`, unpaid |
| 10 ms | | o2, payment `null`, no `paid`, unpaid | | o2, payment `null`, no `paid`, unpaid |
| 20 ms | o1, o1, paid 10.0 | o1, o1, paid 10.0 | o1, o1, paid 10.0 | o1, o1, paid 10.0 |
| 30 ms | | | order `null`, o3, paid 5.0 | order `null`, o3, paid 5.0 |
| 40 ms | o1, o1, paid 11.0 | o1, o1, paid 11.0 | o1, o1, paid 11.0 | o1, o1, paid 11.0 |

- **An unmatched event comes out at once**, with the other side's key field
  `null` and none of the other side's fields: `Payment.order_id` is `null`,
  `Payment.paid` is not there. The key is `null` under that side's name only:
  the bare `order_id` is the order's. The event is not held until the window
  closes. An `.emit()` that reads `Payment.paid` leaves it out, and counts it
  in `values_left_out`.
- **It comes out again when its match arrives**: in a left join, an order paid
  after it was placed is emitted twice, first unmatched, then matched.
- **Test the missing side with `is null`**: `Payment is null` holds for an
  unmatched order, and so do `Payment.order_id is null` and
  `Payment.paid is null`. `==` and `!=` with
  `null` are refused (E064): for a field the event does not carry they have no
  value, and a `.where()` drops the event.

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

`Unknown` gives each connection from a host of which no `process` came in the
minute before, whatever its own object `process` holds: that is
`network.process` on the match ([A Match as It Is](#a-match-as-it-is)).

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

Each part comes out when it arrives, the shipment of an order nobody has
paid included:

| At | Event | `Status` |
|----|-------|----------|
| 0 min | `Order { order_id: "o1" }` | o1, no `paid`, no `carrier` |
| 10 min | `Shipment { order_id: "o1", carrier: "DHL" }` | o1, no `paid`, carrier DHL |
| 20 min | `Payment { order_id: "o1", paid: 10.0 }` | o1, paid 10.0, carrier DHL |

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
`==` calls them equal, as for a partition: `7` and `7.0` join, `7` and `"7"`
do not. `null` is a key like another: two events whose key is `null` match.
An event without its key field joins nothing, gives nothing in an
outer join either and moves no clock; it counts in `filters_without_value`.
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
| events out of order, with nothing below waiting | `.allowed_lateness(30s)` | the join holds more events, and a match dated in a window that has closed below counts there in `late_events` |

The last two add up: with both above, the join allows a minute of disorder
and the windows below wait for half of it.

### Clocks and Bounds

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
1,000 events of one source, the join lets go of the first it took before it
holds the next. A later event could still have matched it, so it counts in
`join_events_evicted`. An event the join lets go of as older than its source's
bound does not: nothing could match it any more.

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
windows end together, a left join gives the result of the side it keeps
alone, then with the other's, if the kept side's stream is declared first,
and once, with the other's, if the other side's is.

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
One older still keeps each event's time to the millisecond, and the restore
reads it so. A key that such a snapshot filed under two texts holds its
events in time order. A snapshot does not write the lag or the delay: a
restore takes the window, the lag and the delay of the program it restores.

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
