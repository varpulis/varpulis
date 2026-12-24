# Outer Joins Tutorial

This tutorial teaches you to use LEFT, RIGHT, and FULL outer joins in VPL for stream processing. You'll start with an inner join recap, then build progressively through each outer join type, null handling, and a reconciliation example. The outputs below are what each program gives for the events listed.

## Prerequisites

- Basic VPL knowledge: streams, `where`, `window`, `join` (see [Language Tutorial](language-tutorial.md))
- The [Joins Reference](../reference/joins.md), for what a join takes and refuses

## The events

Every part reads these events, in this order:

| At | Event |
|----|-------|
| 0s | `OrderEvent { order_id: "O1", customer: "alice", amount: 100 }` |
| 1s | `OrderEvent { order_id: "O2", customer: "bob", amount: 200 }` |
| 2s | `OrderEvent { order_id: "O3", customer: "charlie", amount: 300 }` |
| 3s | `PaymentEvent { order_id: "O1", status: "paid", amount: 100 }` |
| 4s | `PaymentEvent { order_id: "O3", status: "partial", amount: 150 }` |
| 5s | `PaymentEvent { order_id: "O4", status: "refund", amount: 50 }` |

Both types have an `amount`. The result of a join gives each field under its
source, `OrderEvent.amount` and `PaymentEvent.amount`, so the two stay apart.

---

## Part 1: Inner Join Recap

An inner join produces output only when both sides have an event with the key:

```vpl
stream PaidOrders = join(OrderEvent, PaymentEvent)
    .on(OrderEvent.order_id == PaymentEvent.order_id)
    .window(5m)
    .emit(
        order_id: OrderEvent.order_id,
        amount: OrderEvent.amount,
        paid: PaymentEvent.amount
    )
```

| At | order_id | amount | paid |
|----|----------|--------|------|
| 3s | O1 | 100 | 100 |
| 4s | O3 | 300 | 150 |

Each payment is matched with the order of its key that the join took last. O2
has no payment and O4 no order: neither comes out.

---

## Part 2: LEFT JOIN, every left-side event

A LEFT JOIN gives the pairs of the inner join, and each event of the left
source that is in none:

```vpl
stream OrdersWithPayments = left_join(OrderEvent, PaymentEvent)
    .on(OrderEvent.order_id == PaymentEvent.order_id)
    .window(5m)
    .emit(
        order_id: OrderEvent.order_id,
        amount: OrderEvent.amount,
        payment_status: PaymentEvent.status,
        paid: PaymentEvent.amount
    )
```

| At | order_id | amount | payment_status | paid |
|----|----------|--------|----------------|------|
| 3s | O1 | 100 | paid | 100 |
| 4s | O3 | 300 | partial | 150 |
| 5m 1s | O2 | 200 | *absent* | *absent* |

Two things to know:

- **Each order comes out once**: in its pair, or alone when no payment can match
  it any more. A payment of O2 can come 5 minutes after it at the latest, so
  the join dates O2 alone at 5m 1s. It gives it at the first payment stamped
  after that, whatever its order, or at the end of the input, as here.
- **An order alone has no payment**: the payment side gives its key,
  `PaymentEvent.order_id`, as `null`, and none of its other fields.
  `payment_status` and `paid` have no value and are left out of the emitted
  event.

---

## Part 3: RIGHT JOIN, every right-side event

A RIGHT JOIN is the mirror of LEFT JOIN. Every payment comes out:

```vpl
stream PaymentReconciliation = right_join(OrderEvent, PaymentEvent)
    .on(OrderEvent.order_id == PaymentEvent.order_id)
    .window(5m)
    .emit(
        order_id: PaymentEvent.order_id,
        order_amount: OrderEvent.amount,
        payment_amount: PaymentEvent.amount,
        status: PaymentEvent.status
    )
```

| At | order_id | order_amount | payment_amount | status |
|----|----------|--------------|----------------|--------|
| 3s | O1 | 100 | 100 | paid |
| 4s | O3 | 300 | 150 | partial |
| 5m 5s | O4 | *absent* | 50 | refund |

O2 does not come out. Payment O4 comes out alone, 5 minutes after it came:
`OrderEvent.order_id` is `null` and `order_amount` is left out.

---

## Part 4: FULL JOIN, both sides

A FULL JOIN gives the pairs, and the events of both sides that are in none:

```vpl
stream FullReconciliation = full_join(OrderEvent, PaymentEvent)
    .on(OrderEvent.order_id == PaymentEvent.order_id)
    .window(5m)
    .emit(
        order_id: OrderEvent.order_id,
        payment_ref: PaymentEvent.order_id,
        order_amount: OrderEvent.amount,
        payment_amount: PaymentEvent.amount
    )
```

| At | order_id | payment_ref | order_amount | payment_amount |
|----|----------|-------------|--------------|----------------|
| 3s | O1 | O1 | 100 | 100 |
| 4s | O3 | O3 | 300 | 150 |
| 5m 1s | O2 | `null` | 200 | *absent* |
| 5m 5s | `null` | O4 | *absent* | 50 |

An outer join has two sources. A third, such as the shipment of each order, is
joined to the result of the first two
([Multi-Source Joins](../reference/joins.md#multi-source-joins)).

---

## Part 5: Null Handling

The side with no match gives its key as `null` and none of its other fields.
Test it with `is null`, which holds for a `null` and for a field the event
does not carry:

```vpl
stream OrderStatus = left_join(OrderEvent, PaymentEvent)
    .on(OrderEvent.order_id == PaymentEvent.order_id)
    .window(5m)
    .emit(
        order_id: OrderEvent.order_id,
        status: if PaymentEvent.status is null then "unpaid" else PaymentEvent.status
    )
```

O1 comes out `paid`, O3 `partial`, and O2 `unpaid` once its 5 minutes have
passed.

`==` and `!=` with `null` are refused (E064): for a field the event does not
carry they have no value, so `.where(PaymentEvent.status == null)` would drop
every unmatched order it was meant to keep.

### Orders with no payment

`.where(PaymentEvent.order_id is null)` on the left join keeps the orders that
no payment matched, O2 here:

```vpl
stream UnpaidOrders = left_join(OrderEvent, PaymentEvent)
    .on(OrderEvent.order_id == PaymentEvent.order_id)
    .window(5m)
    .where(PaymentEvent.order_id is null)
    .emit(order_id: OrderEvent.order_id, amount: OrderEvent.amount, alert: "unpaid_order")
```

An absence says it of the payments that come after their order:

```vpl
pattern Unpaid =
    OrderEvent as o
    -> NOT PaymentEvent where order_id == o.order_id
    within 5m

stream UnpaidOrders = Unpaid
    .emit(order_id: o.order_id, amount: o.amount, alert: "unpaid_order")
```

Both emit O2, dated 5m 1s, at the first payment after that time. At the end of
the input, the left join gives the orders that are left, and the absence only
those whose 5 minutes the events have passed. The other differences are in
[Orders without a payment](../reference/joins.md#orders-without-a-payment).

---

## Part 6: Reconciliation

A full join tells, for each event, whether its other side came:

```vpl
stream Reconciliation = full_join(OrderEvent, PaymentEvent)
    .on(OrderEvent.order_id == PaymentEvent.order_id)
    .window(10m)
    .emit(
        order_id: OrderEvent.order_id,
        payment_ref: PaymentEvent.order_id,
        match_status: if OrderEvent.order_id is not null and PaymentEvent.order_id is not null
            then "matched"
            else if OrderEvent.order_id is not null
                then "order_no_payment"
                else "payment_no_order"
    )
```

O1 and O3 come out as `matched`, each with its payment. O2 comes out as
`order_no_payment` and O4 as `payment_no_order`, each 10 minutes after it came.

---

## Quick Reference

| Join Type | Syntax | Behavior |
|-----------|--------|----------|
| Inner | `join(A, B).on(A.k == B.k)` | One result per event matched on every side |
| Left | `left_join(A, B).on(A.k == B.k)` | The same, and each `A` in none of them, once, alone |
| Right | `right_join(A, B).on(A.k == B.k)` | The same, and each `B` in none of them, once, alone |
| Full | `full_join(A, B).on(A.k == B.k)` | The same, and each event in none of them, once, alone |

An event alone is dated at its time plus the window, and comes out once nothing
can match it any more
([When an Event Comes Out Alone](../reference/joins.md#when-an-event-comes-out-alone)).

### Null Patterns

| Pattern | Purpose |
|---------|---------|
| `B.k is null` | No `B` matched the event, or its key is `null` itself: two events whose key is `null` match |
| `B.k is not null` | The event was matched on `B` |
| `if B.f is null then default else B.f` | A default for a field of an unmatched side |
| `A as a -> NOT B where k == a.k within 5m` | The `A` that no `B` follows |

---

## Next Steps

- [Joins Reference](../reference/joins.md): join semantics and what a join refuses
- [Language Tutorial Part 5: Joins](language-tutorial.md#part-5-joins): inner joins
- [Windows & Aggregations Reference](../reference/windows-aggregations.md): window types
