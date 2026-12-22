//! Joins on the engine that ships, as `docs/reference/joins.md` says: what
//! its examples do not show on their own, which run in
//! `silent_results/doc_examples/joins.txt`. And what `alias.field` reads, of
//! a join's match and of a sequence's.

use varpulis_engine::{CompileOptions, Emit, Program, TimerClock};
use varpulis_runtime::{Event, StreamingEventReader};

/// The events of an event file's lines, `@60s Order { id: 1 }` or JSON.
fn events(lines: &str) -> Vec<Event> {
    StreamingEventReader::new(lines.as_bytes())
        .collect::<Result<_, _>>()
        .unwrap_or_else(|e| panic!("{e}\n{lines}"))
}

fn compile(vpl: &str) -> Program {
    let options = CompileOptions::new().timer_clock(TimerClock::EventTime);
    Program::compile_with(vpl, &options).unwrap_or_else(|e| panic!("{e}\n{vpl}"))
}

/// `Stream @<its time, in seconds> field=value ...`, the fields by name.
fn shown(emits: &[Emit]) -> Vec<String> {
    let line = |emit: &Emit| {
        let at = emit.event.timestamp.timestamp_millis() as f64 / 1000.0;
        let json = emit.to_json();
        let fields = json.as_object().unwrap().iter();
        let fields =
            fields.filter(|(name, _)| !matches!(name.as_str(), "event_type" | "timestamp"));
        let fields: Vec<String> = fields.map(|(name, v)| format!(" {name}={v}")).collect();
        format!("{} @{at}{}", emit.stream, fields.concat())
    };
    emits.iter().map(line).collect()
}

/// What `program` gives for `lines`, one event at a time, then the end of
/// the input; and the losses it counts.
fn run_in(mut program: Program, lines: &str) -> (Vec<String>, String) {
    let mut out = Vec::new();
    for event in events(lines) {
        out.extend(shown(&program.feed(event).unwrap()));
    }
    out.extend(shown(&program.end_of_input().unwrap()));
    let losses = program.losses();
    let losses = losses.iter().filter(|(_, n)| *n > 0);
    let losses: Vec<String> = losses.map(|(kind, n)| format!("{kind} {n}")).collect();
    (out, losses.join(", "))
}

fn run(vpl: &str, lines: &str) -> (Vec<String>, String) {
    run_in(compile(vpl), lines)
}

/// An outer join of three sources is refused (E016), and the two joins its
/// hint writes show each part when it comes: the shipment of an order nobody
/// has paid, before the order or after it, then the payment.
#[test]
fn an_order_nobody_paid_shows_its_shipment() {
    let three = "
stream Status = left_join(Order, Payment, Shipment)
    .on(Order.id == Payment.id and Payment.id == Shipment.id)
    .window(1h)
    .emit(order: Order.id, carrier: Shipment.carrier)
";
    let refused = Program::compile(three).err().unwrap().to_string();
    assert!(
        refused.contains("error[E016] an outer join has two sources: join the third to the result")
            && refused.contains("stream OrderPayment = left_join(Order, Payment)")
            && refused.contains("stream Status = left_join(OrderPayment, Shipment)"),
        "{refused}"
    );

    let chained = "
stream Paid = left_join(Order, Payment)
    .on(Order.id == Payment.id)
    .window(1h)
    .emit(id: Order.id, paid: Payment.paid)

stream Status = left_join(Paid, Shipment)
    .on(Paid.id == Shipment.id)
    .window(1h)
    .emit(order: Paid.id, paid: Paid.paid, carrier: Shipment.carrier)
";
    let (out, _) = run(
        chained,
        "@0s Shipment { id: 1, carrier: \"ups\" }\n@10s Order { id: 1 }",
    );
    assert_eq!(
        out,
        ["Paid @10 id=1", "Status @10 carrier=\"ups\" order=1"],
        "the shipment first"
    );
    let (out, _) = run(
        chained,
        "@10s Order { id: 1 }\n@20s Shipment { id: 1, carrier: \"ups\" }\n\
         @30s Payment { id: 1, paid: 9 }",
    );
    assert_eq!(
        out,
        [
            "Paid @10 id=1",
            "Status @10 order=1",
            "Status @20 carrier=\"ups\" order=1",
            "Paid @30 id=1 paid=9",
            "Status @30 carrier=\"ups\" order=1 paid=9",
        ],
        "the order first"
    );
}

/// `Source.timestamp` is the time of the event the source gave, in the
/// join's `.where()`, `.select()` and `.emit()`: under the source's name and
/// under the type its stream reads. A side with no event has none, and `is
/// null` holds for it. A field of that name is not read, as on any event.
#[test]
fn the_time_of_a_sources_event_is_read_on_a_match() {
    let slow = "
stream Slow = join(Order, Payment)
    .on(Order.id == Payment.id)
    .window(1h)
    .where(Payment.timestamp - Order.timestamp > 30000)
    .emit(order: Order.id, ms: Payment.timestamp - Order.timestamp)
";
    // The same, read in a function the join calls.
    let called = "
fn waited() -> int:
    return Payment.timestamp - Order.timestamp

stream Slow = join(Order, Payment)
    .on(Order.id == Payment.id)
    .window(1h)
    .where(waited() > 30000)
    .emit(order: Order.id, ms: waited())
";
    for vpl in [slow, called] {
        assert_eq!(
            run(
                vpl,
                "@0s Order { id: 1 }\n@1s Order { id: 2 }\n@31s Payment { id: 2 }\n\
                 @60s Payment { id: 1 }"
            ),
            (vec!["Slow @60 ms=60000 order=1".to_string()], String::new()),
            "{vpl}"
        );
    }

    let sides = "
stream Paid = full_join(Order, Payment)
    .on(Order.id == Payment.id)
    .window(1h)
    .emit(
        ordered: Order.timestamp,
        paid: Payment.timestamp,
        unpaid: Payment.timestamp is null,
        at: timestamp
    )
";
    assert_eq!(
        run(
            sides,
            "@1s Order { id: 1 }\n@61s Payment { id: 1 }\n@62s Payment { id: 2 }"
        ),
        (
            vec![
                "Paid @1 at=1000 ordered=1000 unpaid=true".to_string(),
                "Paid @61 at=61000 ordered=1000 paid=61000 unpaid=false".to_string(),
                "Paid @62 at=62000 paid=62000 unpaid=false".to_string(),
            ],
            "values_left_out 2".to_string()
        )
    );

    // By its name and by the type it reads. An event timed by `@timestamp`
    // carries a `timestamp` of its own as a field.
    let names = "
stream Big = Order
    .where(n > 1)

stream Paid = join(Big, Payment)
    .on(Big.id == Payment.id)
    .window(1h)
    .select(a: Big.timestamp, b: Order.timestamp)
    .emit(a: a, b: b)
";
    assert_eq!(
        run(
            names,
            "{\"event_type\": \"Order\", \"@timestamp\": \"1970-01-01T00:00:02Z\", \
             \"timestamp\": 7, \"id\": 1, \"n\": 2}\n@3s Payment { id: 1 }"
        )
        .0,
        ["Paid @3 a=2000 b=2000"]
    );
}

const WAITS: &str = "
stream Matches = join(Order, Payment)
    .on(Order.id == Payment.id)
    .window(1h)

stream Waits = Matches
    .window(10m)
    .aggregate(
        n: count(),
        longest: max(Payment.timestamp - Order.timestamp),
        ordered: last(Order.timestamp)
    )
    .emit(n: n, longest: longest, ordered: ordered)
";
const TWO_PAID: &str = "@0s Order { id: 1 }\n@30s Order { id: 2 }\n@40s Payment { id: 1 }\n\
                        @100s Payment { id: 2 }";

/// So do the streams below a join with no `.emit()`, whatever they are: a
/// window with its `.aggregate()`, another join, whose other source has a
/// field of that name, and a program that took the matches back from a
/// snapshot.
#[test]
fn the_time_of_a_sources_event_is_read_below_the_join() {
    let waits = ["Waits @639.999 longest=70000.0 n=2 ordered=30000"];
    let (out, losses) = run(WAITS, TWO_PAID);
    assert_eq!(out, waits);
    assert_eq!(losses, "");
    for cut in 1..=4 {
        let mut first = compile(WAITS);
        let mut before = events(TWO_PAID);
        let after = before.split_off(cut);
        for event in before {
            assert!(first.feed(event).unwrap().is_empty());
        }
        let snapshot = first.snapshot().unwrap();
        let mut second = compile(WAITS);
        second.restore(&snapshot).unwrap();
        for event in after {
            assert!(second.feed(event).unwrap().is_empty());
        }
        assert_eq!(shown(&second.end_of_input().unwrap()), waits, "cut {cut}");
    }

    let chained = "
stream Matches = join(Order, Payment)
    .on(Order.id == Payment.id)
    .window(1h)

stream Sent = join(Matches, Shipment)
    .on(Matches.id == Shipment.id)
    .window(1h)
    .emit(
        order: Order.timestamp,
        payment: Payment.timestamp,
        matched: Matches.timestamp,
        shipment: Shipment.timestamp
    )
";
    assert_eq!(
        run(
            chained,
            "@1s Order { id: 1 }\n@2s Payment { id: 1 }\n\
             {\"event_type\": \"Shipment\", \"timestamp\": 3000, \"id\": 1, \"Payment.timestamp\": 9}"
        ),
        (
            vec!["Sent @3 matched=2000 order=1000 payment=2000 shipment=3000".to_string()],
            String::new()
        )
    );
}

/// The time of a source's event is no field of the match: a join that sends
/// its matches as they are, with a `.to()` and no `.emit()`, gives the
/// fields of its events and nothing else, and so does a stream below it.
#[test]
fn a_match_sent_as_it_is_carries_no_time_of_a_source() {
    let sent = "
connector Out = kafka(brokers: [\"k:9092\"])

stream Sent = left_join(Order, Payment)
    .on(Order.id == Payment.id)
    .window(1h)
    .to(Out, topic: \"sent\")

stream Below = Sent
    .where(Payment.timestamp - Order.timestamp >= 0)
    .to(Out, topic: \"below\")
";
    let (out, losses) = run(
        sent,
        "@1s Order { id: 1, n: 5 }\n@2s Payment { id: 1, paid: 9 }",
    );
    let matched = "@2 Order.id=1 Order.n=5 Payment.id=1 Payment.paid=9 id=1 n=5 paid=9";
    assert_eq!(
        out,
        [
            "Sent @1 Order.id=1 Order.n=5 Payment.id=null id=1 n=5".to_string(),
            format!("Sent {matched}"),
            format!("Below {matched}"),
        ]
    );
    // The first match has no `Payment.timestamp`.
    assert_eq!(losses, "filters_without_value 1");
}

/// A match that holds an event with no usable time has none either: it
/// carries `@time_unreadable`, as every match does, and `timestamp` and the
/// `Source.timestamp` of that event have no value. The others keep theirs.
#[test]
fn a_match_of_an_event_with_no_usable_time_is_marked() {
    let vpl = "
stream Paid = join(Order, Payment)
    .on(Order.id == Payment.id)
    .window(1h)
    .emit(id: id, ordered: Order.timestamp, paid: Payment.timestamp, at: timestamp)

connector Out = kafka(brokers: [\"k:9092\"])

stream Sent = join(Order, Payment)
    .on(Order.id == Payment.id)
    .window(1h)
    .to(Out, topic: \"sent\")
";
    let (out, losses) = run(
        vpl,
        "{\"event_type\": \"Order\", \"timestamp\": 1000, \"id\": 1}\n\
         {\"event_type\": \"Payment\", \"timestamp\": 2000, \"id\": 2}\n\
         {\"event_type\": \"Payment\", \"timestamp\": \"yesterday\", \"id\": 1}",
    );
    assert_eq!(
        out,
        [
            "Paid @2 @time_unreadable=true id=1 ordered=1000",
            "Sent @2 @time_unreadable=true Order.id=1 Payment.id=1 id=1",
        ]
    );
    assert_eq!(losses, "values_left_out 2, times_unreadable 1");
}

/// The payment is 5 minutes behind the newest event, and 10 s after its
/// order.
fn late_payment(window: &str, settings: &str) -> (Vec<String>, String) {
    let vpl = format!(
        "stream Paid = join(Order, Payment)\n    .on(Order.id == Payment.id)\n    \
         .window({window})\n{settings}    .emit(order: Order.id)\n"
    );
    run(
        &vpl,
        "@0s Order { id: 1 }\n@310s Order { id: 2 }\n@10s Payment { id: 1 }",
    )
}

/// `.watermark(out_of_order: d)` and `.allowed_lateness(d)` on a join let an
/// event that comes `d` later match, as `lag:` does for a source that runs
/// behind.
#[test]
fn a_join_waits_for_events_out_of_order_as_told() {
    let matched = (vec!["Paid @10 order=1".to_string()], String::new());
    for (window, settings) in [
        ("1m", "    .watermark(out_of_order: 10m)\n"),
        ("1m", "    .allowed_lateness(10m)\n"),
        (
            "1m",
            "    .watermark(out_of_order: 2m)\n    .allowed_lateness(2m)\n",
        ),
        ("1m, lag: 10m", ""),
    ] {
        assert_eq!(
            late_payment(window, settings),
            matched,
            "{window} {settings}"
        );
    }
    assert_eq!(
        late_payment("1m", ""),
        (Vec::new(), "late_events 1".to_string())
    );
}

/// Where the two settings put the bounds of a join, to the millisecond: an
/// event is late once it is older than its source's clock less the window
/// and the delay, or than the newest clock less the lag, the window and the
/// delay, and the join lets go of one older than its source's bound less the
/// delay.
#[test]
fn a_delay_moves_every_bound_of_a_join() {
    let join = |settings: &str| {
        format!(
            "stream J = full_join(A, B)\n    .on(A.k == B.k)\n    .window(1m)\n{settings}    \
             .emit(a: A.n, b: B.n)\n"
        )
    };
    for (settings, delay) in [
        ("", 0),
        ("    .watermark(out_of_order: 30s)\n", 30),
        ("    .allowed_lateness(30s)\n", 30),
        (
            "    .watermark(out_of_order: 20s)\n    .allowed_lateness(10s)\n",
            30,
        ),
    ] {
        let vpl = join(settings);
        // Its own clock, 200 s, less the window and the delay.
        let last = (200 - 60 - delay) * 1000;
        let (out, losses) = run(
            &vpl,
            &format!(
                "@200s A {{ k: 1, n: 1 }}\n@{last}ms A {{ k: 2, n: 2 }}\n@{}ms A {{ k: 3, n: 3 }}",
                last - 1
            ),
        );
        assert_eq!(out.len(), 2, "{settings}: {out:?}");
        assert_eq!(losses, "values_left_out 2, late_events 1", "{settings}");
        // The newest clock, of the other source, less the lag too.
        let last = (300 - 60 - 60 - delay) * 1000;
        let (out, losses) = run(
            &vpl,
            &format!(
                "@300s A {{ k: 1, n: 1 }}\n@{}ms B {{ k: 2, n: 2 }}\n@{last}ms B {{ k: 3, n: 3 }}",
                last - 1
            ),
        );
        assert_eq!(out.len(), 2, "{settings}: {out:?}");
        assert_eq!(losses, "values_left_out 2, late_events 1", "{settings}");
        // The A of 0 s is held while B's clock is at most the window and the
        // delay past it: a B of 60 s then meets it, or no longer.
        for (clock, met) in [(60 + delay, true), (60 + delay, false)] {
            let clock = clock * 1000 + i64::from(!met);
            let (out, _) = run(
                &vpl,
                &format!(
                    "@0s A {{ k: 1, n: 1 }}\n@{clock}ms B {{ k: 2, n: 2 }}\n@60s B {{ k: 1, n: 3 }}"
                ),
            );
            let last = if met { "J @60 a=1 b=3" } else { "J @60 b=3" };
            assert_eq!(out.last().unwrap(), last, "{settings}: B at {clock} ms");
        }
    }
}

/// `Payment.paid` is the field of a payment: on a match without one, and on
/// any other event, no field `Payment_paid` or `Payment.paid` of its own is
/// read for it.
#[test]
fn a_field_of_a_source_is_read_of_that_source_alone() {
    let paid = "
stream Paid = left_join(Order, Payment)
    .on(Order.id == Payment.id)
    .window(1h)
    .emit(order: Order.id, paid: Payment.paid, unpaid: Payment.paid is null)
";
    let own = "\"Payment_paid\": 99, \"Payment.paid\": 98, \"Payment_timestamp\": 97";
    assert_eq!(
        run(
            paid,
            &format!("{{\"event_type\": \"Order\", \"timestamp\": 0, \"id\": 1, {own}}}")
        ),
        (
            vec!["Paid @0 order=1 unpaid=true".to_string()],
            "values_left_out 1".to_string()
        )
    );
    let plain = "stream S = Order\n    .emit(id: Order.id, paid: Order.paid)\n";
    assert_eq!(
        run(plain, "@0s Order { id: 1, Order_paid: 99 }"),
        (
            vec!["S @0 id=1".to_string()],
            "values_left_out 1".to_string()
        )
    );
}

/// A sequence's match gives a step's fields under its alias, after the last
/// step and in the streams below: `a.x` is the `x` of the event `a` took.
#[test]
fn a_step_of_a_match_is_read_by_its_alias_after_it_and_below() {
    let vpl = "
stream S = A as a -> B as b
    .within(1m)
    .where(a.x < b.x)

stream Below = S
    .where(b.timestamp - a.timestamp == 2000)
    .emit(ax: a.x, bx: b.x, type: a.event_type)
";
    assert_eq!(
        run(
            vpl,
            "@1s A { x: 1 }\n@3s B { x: 2 }\n@4s A { x: 9 }\n@6s B { x: 3 }"
        )
        .0,
        ["Below @3 ax=1 bx=2 type=\"A\""]
    );
}

/// An alias that has taken no event has no field: in a `.not()` that judges
/// an event before the step it reads, or after the other alternative of an
/// `or`. The event at hand gives none of its own, `payment_id` or `card_id`,
/// for it.
#[test]
fn an_alias_that_took_no_event_reads_no_field_of_the_event_at_hand() {
    // The refund, of another payment, comes before this order's.
    let refunded = "
stream Sent = Order as o
    -> Payment where order == o.id as payment
    -> Shipment where order == o.id as s
    .not(Refund where lower(payment_id) == lower(payment.id))
    .emit(order: o.id, payment: payment.id)
";
    assert_eq!(
        run(
            refunded,
            "@1s Order { id: 1 }\n@2s Refund { payment_id: \"P0\" }\n\
             @3s Payment { id: \"p1\", order: 1 }\n@4s Shipment { order: 1 }"
        )
        .0,
        ["Sent @4 order=1 payment=\"p1\""]
    );
    // A transfer, then a shipment: no card was charged for the first.
    let charged = "
pattern Charged = (Card as card or Transfer as transfer)
    -> Shipment where to_string(card_id) == to_string(card.id) as s
    within 1h

stream Sent = Charged
    .emit(n: s.n, card: card.id)
";
    assert_eq!(
        run(
            charged,
            "@1s Transfer { id: 7 }\n@2s Shipment { n: 1, card_id: 9 }\n@3s Card { id: 9 }\n\
             @4s Shipment { n: 2, card_id: 9 }"
        )
        .0,
        ["Sent @4 card=9 n=2"]
    );
}

/// The benchmark's file, and what it gives for `lines`.
fn benchmark(file: &str, lines: &str) -> Vec<String> {
    let root = concat!(env!("CARGO_MANIFEST_DIR"), "/../../benchmarks/");
    let vpl = std::fs::read_to_string(format!("{root}{file}")).unwrap();
    run(&vpl, lines).0
}

/// The joins of the benchmarks, on a few events, against what they are
/// written to give.
#[test]
fn the_joins_of_the_benchmarks_give_what_they_are_written_for() {
    // More than 1 % apart within the second: 100 and 102, then 105 and 100
    // 900 ms later. 101 and 102 are not 1 % apart, 90 has no price of the
    // other market in its second, and ETH none at all.
    let out = benchmark(
        "flink-comparison/scenario4-join/varpulis.vpl",
        "@0ms MarketATick { symbol: \"BTC\", price: 100.0, volume: 5, exchange: \"a\" }\n\
         @100ms MarketBTick { symbol: \"BTC\", price: 102.0, volume: 3, exchange: \"b\" }\n\
         @150ms MarketATick { symbol: \"BTC\", price: 101.0, volume: 5, exchange: \"a\" }\n\
         @200ms MarketBTick { symbol: \"BTC\", price: 100.0, volume: 4, exchange: \"b\" }\n\
         @300ms MarketATick { symbol: \"ETH\", price: 50.0, volume: 1, exchange: \"a\" }\n\
         @1100ms MarketATick { symbol: \"BTC\", price: 105.0, volume: 2, exchange: \"a\" }\n\
         @1201ms MarketATick { symbol: \"BTC\", price: 90.0, volume: 2, exchange: \"a\" }",
    );
    let alert = |at: f64, a: f64, b: f64, spread: f64, buy: &str, sell: &str, profit: f64| {
        format!(
            "ArbitrageOpportunity @{at} alert_type=\"ARBITRAGE_OPPORTUNITY\" buy_on=\"{buy}\" \
             exchange_a=\"a\" exchange_b=\"b\" potential_profit={profit:?} price_a={a:?} \
             price_b={b:?} sell_on=\"{sell}\" spread_pct={spread:?} symbol=\"BTC\""
        )
    };
    assert_eq!(
        out,
        [
            alert(0.1, 100.0, 102.0, 2.0, "a", "b", 6.0),
            alert(1.1, 105.0, 100.0, 5.0, "b", "a", 10.0),
        ]
    );

    // A trade and a quote of one symbol, 5 s apart at most.
    let ticks = "@0s Trade { symbol: \"AAPL\", price: 100.0, volume: 100 }\n\
                 @5s Quote { symbol: \"AAPL\", bid: 99.5, ask: 100.5 }\n\
                 @10s Trade { symbol: \"MSFT\", price: 7.0, volume: 1 }\n\
                 @11s Trade { symbol: \"AAPL\", price: 101.0, volume: 1 }";
    for file in [
        "arroyo-comparison/scenarios/03_join/varpulis.vpl",
        "proton-comparison/scenarios/03_join/varpulis.vpl",
    ] {
        assert_eq!(
            benchmark(file, ticks),
            [
                "Trades @0 price=100.0 symbol=\"AAPL\"",
                "Quotes @5 ask=100.5 bid=99.5 symbol=\"AAPL\"",
                "Enriched @5 ask=100.5 bid=99.5 symbol=\"AAPL\" trade_price=100.0",
                "Trades @10 price=7.0 symbol=\"MSFT\"",
                "Trades @11 price=101.0 symbol=\"AAPL\"",
            ],
            "{file}"
        );
    }
}

/// The examples that hold a join, over the events shipped with each: as many
/// results as `examples_e2e.rs` of `varpulis-runtime` expects, where their
/// values are, and no loss.
#[test]
fn the_examples_that_hold_a_join_run() {
    let root = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples/");
    let read = |file: String| std::fs::read_to_string(format!("{root}{file}")).unwrap();
    for (example, results) in [
        ("vpl-by-example/19_join", 4),
        ("hvac_demo", 28),
        ("financial_markets", 138),
    ] {
        let vpl = read(format!("{example}.vpl"));
        let (out, losses) = run(&vpl, &read(format!("{example}.evt")));
        assert_eq!((out.len(), losses.as_str()), (results, ""), "{example}");
    }
}
