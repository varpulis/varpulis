# Outer Joins Tutorial

This tutorial teaches you to use LEFT, RIGHT, and FULL outer joins in VPL for stream processing. You'll start with an inner join recap, then build progressively through each outer join type, null handling, and a reconciliation example.

> **Joins run on the asynchronous engine only**, `varpulis-runtime`'s
> `Engine`. The synchronous path, which `Program`, `varpulis check`,
> `varpulis simulate` and a Vejas detect unit use, refuses a join when it
> loads the program (E105). No shipped command runs the asynchronous path since the
> platform was retired ([ADR-008](../adr/008-engine-only-platform-retired.md)).
> The outputs below are the asynchronous engine's, for the events listed. To
> correlate two event types on the synchronous path, use a sequence, or an
> absence as in Part 5.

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

<!-- engine-refuses: E105 -->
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

Each payment is matched with the latest order of its key. O2 has no payment and
O4 no order: neither comes out.

---

## Part 2: LEFT JOIN, every left-side event

A LEFT JOIN emits every event of the left source:

<!-- engine-refuses: E105 -->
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
| 0s | O1 | 100 | *absent* | *absent* |
| 1s | O2 | 200 | *absent* | *absent* |
| 2s | O3 | 300 | *absent* | *absent* |
| 3s | O1 | 100 | paid | 100 |
| 4s | O3 | 300 | partial | 150 |

Two things to know:

- **An order comes out at once**, before any payment could match it. The
  payment side gives its key, `PaymentEvent.order_id`, as `null`, and none of
  its other fields: `payment_status` and `paid` have no value and are left out
  of the emitted event.
- **A paid order comes out twice**: once unmatched when it arrives, and again
  when its payment arrives. O1 and O3 do.

---

## Part 3: RIGHT JOIN, every right-side event

A RIGHT JOIN is the mirror of LEFT JOIN. Every payment comes out:

<!-- engine-refuses: E105 -->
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
| 5s | O4 | *absent* | 50 | refund |

The orders alone emit nothing. Payment O4 comes out with no order:
`OrderEvent.order_id` is `null` and `order_amount` is left out.

---

## Part 4: FULL JOIN, both sides

A FULL JOIN emits the events of both sides, matched or not:

<!-- engine-refuses: E105 -->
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
| 0s | O1 | `null` | 100 | *absent* |
| 1s | O2 | `null` | 200 | *absent* |
| 2s | O3 | `null` | 300 | *absent* |
| 3s | O1 | O1 | 100 | 100 |
| 4s | O3 | O3 | 300 | 150 |
| 5s | `null` | O4 | *absent* | 50 |

---

## Part 5: Null Handling

The side with no match gives its key as `null` and none of its other fields.
Test it with `is null`, which holds for a `null` and for a field the event
does not carry:

<!-- engine-refuses: E105 -->
```vpl
stream OrdersAsTheyCome = left_join(OrderEvent, PaymentEvent)
    .on(OrderEvent.order_id == PaymentEvent.order_id)
    .window(5m)
    .emit(
        order_id: OrderEvent.order_id,
        status: if PaymentEvent.status is null then "awaiting_payment" else PaymentEvent.status
    )
```

`==` and `!=` with `null` are refused (E064): for a field the event does not
carry they have no value, so `.where(PaymentEvent.status == null)` dropped
every unmatched order it was meant to keep.

### Orders with no payment

`.where(PaymentEvent.order_id is null)` on the left join keeps O1, O2 and O3:
each order comes out unmatched when it arrives, paid later or not. To find the
orders no payment follows, use an absence. It emits each order left unpaid,
once its 5 minutes have passed:

```vpl
pattern Unpaid =
    OrderEvent as o
    -> NOT PaymentEvent where order_id == o.order_id
    within 5m

stream UnpaidOrders = Unpaid
    .emit(order_id: o.order_id, amount: o.amount, alert: "unpaid_order")
```

With the events above, it emits O2 once the time of the events passes 5m 1s.

---

## Part 6: Reconciliation

A full join tells, for each event, whether its other side was there when it
arrived:

<!-- engine-refuses: E105 -->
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
                then "order_first"
                else "payment_no_order"
    )
```

Every order comes out first as `order_first`, since it arrives before its
payment. A payment with no order in the window comes out as
`payment_no_order`: O4 here. The orders that stay unpaid are the absence of
Part 5.

---

## Quick Reference

| Join Type | Syntax | Behavior |
|-----------|--------|----------|
| Inner | `join(A, B).on(A.k == B.k)` | One result per event matched on every side |
| Left | `left_join(A, B).on(A.k == B.k)` | Each `A` at once, and again when matched |
| Right | `right_join(A, B).on(A.k == B.k)` | Each `B` at once, and again when matched |
| Full | `full_join(A, B).on(A.k == B.k)` | Each event at once, and again when matched |

### Null Patterns

| Pattern | Purpose |
|---------|---------|
| `B.k is null` | The event had no match on `B` when it came out |
| `B.k is not null` | The event was matched on `B` |
| `if B.f is null then default else B.f` | A default for a field of an unmatched side |
| `A as a -> NOT B where k == a.k within 5m` | The `A` that no `B` follows |

---

## Next Steps

- [Joins Reference](../reference/joins.md): join semantics and what a join refuses
- [Language Tutorial Part 5: Joins](language-tutorial.md#part-5-joins): inner joins
- [Windows & Aggregations Reference](../reference/windows-aggregations.md): window types
