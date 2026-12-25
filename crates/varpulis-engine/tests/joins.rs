//! Joins on the engine that ships, as `docs/reference/joins.md` says: what
//! its examples do not show on their own, which run in
//! `silent_results/doc_examples/joins.txt`. And what `alias.field` reads, of
//! a join's match and of a sequence's.

use varpulis_engine::{CompileOptions, Emit, LossCounters, Program, TimerClock, Utc};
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
/// hint writes give each order once, with what it has: the shipment of an order
/// nobody has paid, before the order or after it, and the payment.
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
    .window(2h)
    .emit(order: Paid.id, paid: Paid.paid, carrier: Shipment.carrier)
";
    for (lines, expected, what) in [
        (
            "@0s Shipment { id: 1, carrier: \"ups\" }\n@10s Order { id: 1 }",
            ["Paid @3610 id=1", "Status @3610 carrier=\"ups\" order=1"],
            "the shipment first",
        ),
        (
            "@10s Order { id: 1 }\n@20s Shipment { id: 1, carrier: \"ups\" }",
            ["Paid @3610 id=1", "Status @3610 carrier=\"ups\" order=1"],
            "the order first",
        ),
        (
            "@10s Order { id: 1 }\n@20s Shipment { id: 1, carrier: \"ups\" }\n\
             @30s Payment { id: 1, paid: 9 }",
            [
                "Paid @30 id=1 paid=9",
                "Status @30 carrier=\"ups\" order=1 paid=9",
            ],
            "then its payment",
        ),
        (
            "@10s Order { id: 1 }",
            ["Paid @3610 id=1", "Status @10810 order=1"],
            "neither",
        ),
    ] {
        assert_eq!(run(chained, lines).0, expected, "{what}");
    }
}

/// A source with no operator gives a join the events its stream reads, as
/// they come: at any place in the program, `stream Sb = B` changes nothing of
/// what the join gives, nor of when it comes to a join that reads it beside
/// another reader of `B`.
#[test]
fn a_source_with_no_operator_is_read_the_same_wherever_it_is_declared() {
    let around = [
        "stream J = join(A, Sb).on(A.k == Sb.k).window(10s).emit(k: A.k, b: Sb.v)\n",
        "stream Fb = B.where(v > 0)\n",
        "stream K = left_join(Fb, J).on(Fb.k == J.k).window(10s)\n    \
         .emit(k: Fb.k, v: Fb.v, j: J.b)\n",
    ];
    // `J` gives `K` the second B before `Fb` does: it meets the first one.
    let lines = "@0s A { k: 1 }\n@1s B { k: 1, v: 5 }\n@2s B { k: 1, v: 6 }\n@3s B { k: 2, v: 7 }";
    for place in 0..=around.len() {
        let mut program = around.to_vec();
        program.insert(place, "stream Sb = B\n");
        let vpl = program.concat();
        let (out, losses) = run(&vpl, lines);
        assert_eq!(
            out,
            [
                "J @1 b=5 k=1",
                "K @1 j=5 k=1 v=5",
                "J @2 b=6 k=1",
                "K @2 j=6 k=1 v=5",
                "K @2 j=6 k=1 v=6",
                "K @13 k=2 v=7",
            ],
            "{vpl}"
        );
        assert_eq!(losses, "values_left_out 1", "{vpl}");
    }
}

/// An event that two sources of a join give comes by each in turn: first by
/// the source it reaches through fewer streams, and through as many, by the
/// way of the stream declared first where the two part. So does each event a
/// window lets go on, as the clock closes it and at the end of the input. The
/// second event of a key shows it: by its first way it meets the event before
/// it, and by its second itself.
#[test]
fn an_event_that_two_sources_give_comes_by_each_in_turn() {
    const LARGE: &str = "stream Large = Order.where(n > 100)\n";
    const ONE: &str = "stream One = Order.where(n > 1)\n";
    const TWO: &str = "stream Two = Order.where(n > 2)\n";
    const FAR: &str = "stream Far = One.where(n > 1)\n";
    const OFF: &str = "stream Off = Two.where(n > 2)\n";
    let join = |left: &str, right: &str| {
        format!(
            "stream J = join({left}, {right})\n    .on({left}.id == {right}.id)\n    \
             .window(1m)\n    .emit(left: {left}.v, right: {right}.v)\n"
        )
    };
    let left_first = ["J @1 left=2 right=1", "J @1 left=2 right=2"];
    let right_first = ["J @1 left=1 right=2", "J @1 left=2 right=2"];
    for (streams, left, right, expected) in [
        (vec![LARGE], "Order", "Large", left_first),
        (vec![LARGE], "Large", "Order", right_first),
        (vec![ONE, TWO], "One", "Two", left_first),
        (vec![TWO, ONE], "One", "Two", right_first),
        (vec![ONE, FAR, TWO], "Far", "Two", right_first),
        (vec![ONE, FAR, TWO], "Two", "Far", left_first),
        (vec![ONE, TWO, OFF, FAR], "Far", "Off", left_first),
        (vec![TWO, ONE, FAR, OFF], "Far", "Off", right_first),
    ] {
        let join = join(left, right);
        for vpl in [streams.concat() + &join, join.clone() + &streams.concat()] {
            let windowed = format!("stream Order = Raw.window(10s)\n{vpl}");
            for (vpl, ty, last) in [
                (&vpl, "Order", ""),
                (&windowed, "Raw", ""),
                (&windowed, "Raw", "\n@20s Raw { id: 2, v: 3, n: 0 }"),
            ] {
                let lines = format!(
                    "@0s {ty} {{ id: 1, v: 1, n: 200 }}\n@1s {ty} {{ id: 1, v: 2, n: 200 }}{last}"
                );
                let (out, _) = run(vpl, &lines);
                let out: Vec<&String> = out.iter().filter(|line| line.contains("@1 ")).collect();
                assert_eq!(out, expected, "{vpl}\n{lines}");
            }
        }
    }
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
            "@1s Order { id: 1 }\n@61s Payment { id: 1 }\n@62s Payment { id: 2 }\n\
             @63s Order { id: 3 }"
        ),
        (
            vec![
                "Paid @61 at=61000 ordered=1000 paid=61000 unpaid=false".to_string(),
                "Paid @3662 at=3662000 paid=62000 unpaid=false".to_string(),
                "Paid @3663 at=3663000 ordered=63000 unpaid=true".to_string(),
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
        "@1s Order { id: 1, n: 5 }\n@2s Payment { id: 1, paid: 9 }\n@3s Order { id: 2, n: 6 }",
    );
    let matched = "@2 Order.id=1 Order.n=5 Payment.id=1 Payment.paid=9 id=1 n=5 paid=9";
    assert_eq!(
        out,
        [
            format!("Sent {matched}"),
            format!("Below {matched}"),
            "Sent @3603 Order.id=2 Order.n=6 Payment.id=null id=2 n=6".to_string(),
        ]
    );
    // The order alone has no `Payment.timestamp`.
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
/// delay: an outer join gives it alone then.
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
        // delay past it: a B of 60 s then meets it, or no longer, and the A has
        // come out alone.
        for (clock, met) in [(60 + delay, true), (60 + delay, false)] {
            let clock = clock * 1000 + i64::from(!met);
            let (out, _) = run(
                &vpl,
                &format!(
                    "@0s A {{ k: 1, n: 1 }}\n@{clock}ms B {{ k: 2, n: 2 }}\n@60s B {{ k: 1, n: 3 }}"
                ),
            );
            let mut expected = if met {
                vec!["J @60 a=1 b=3".to_string()]
            } else {
                vec!["J @60 a=1".to_string(), "J @120 b=3".to_string()]
            };
            expected.push(format!("J @{} b=2", (clock + 60_000) as f64 / 1000.0));
            assert_eq!(out, expected, "{settings}: B at {clock} ms");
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
            vec!["Paid @3600 order=1 unpaid=true".to_string()],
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

/// What an event can carry that looks like the fields `fields` (`"id": 9`)
/// of an event named `name`: nothing, an object of that name, fields named
/// as paths, and the fields that a sequence's match holds of its step
/// `name`. Each goes after the event's own fields, on its JSON line.
fn lookalikes(name: &str, fields: &[(&str, &str)]) -> [String; 4] {
    let each = |sep: &str| -> String {
        let field = |(field, v): &(&str, &str)| format!(", \"{name}{sep}{field}\": {v}");
        fields.iter().map(field).collect()
    };
    let inside: Vec<String> = fields
        .iter()
        .map(|(field, v)| format!("\"{field}\": {v}"))
        .collect();
    [
        String::new(),
        format!(", \"{name}\": {{{}}}", inside.join(", ")),
        each("."),
        format!(", \"_count_{name}\": 1{}", each("_")),
    ]
}

/// What `vpl` gives for `lines`, results and losses, the same whichever of
/// `looks` stands at each `LOOK` in them, the first of which is nothing.
fn whatever_it_carries(vpl: &str, lines: &str, looks: &[String]) -> (Vec<String>, String) {
    let want = run(vpl, &lines.replace("LOOK", &looks[0]));
    for look in &looks[1..] {
        let got = run(vpl, &lines.replace("LOOK", look));
        assert_eq!(got, want, "with{look}\n{vpl}");
    }
    want
}

/// On a match of a join, `Payment.paid` and `Payment.timestamp` read the
/// payment of the match and nothing else, wherever the match is read as it
/// is: by the operators of the join, by the streams below, by a function
/// either calls, by a join of the join. Orders that carry something of that
/// name give what the same orders give without it.
#[test]
fn nothing_an_order_carries_reads_as_a_field_of_the_payment() {
    const FUNCTIONS: &str = "fn paid():\n    return Payment.paid\n\n\
                             fn at():\n    return Payment.timestamp\n\n";
    const MATCHES: &str = "stream Matches = left_join(Order, Payment)\n    \
                           .on(Order.id == Payment.id)\n    .window(1h)\n";
    let own = |ops: &str| format!("{FUNCTIONS}{MATCHES}{ops}");
    let below = |ops: &str| format!("{FUNCTIONS}{MATCHES}\nstream Below = Matches\n{ops}");
    let lines = "{\"event_type\": \"Order\", \"timestamp\": 1000, \"id\": 1LOOK}\n\
                 {\"event_type\": \"Order\", \"timestamp\": 2000, \"id\": 2LOOK}\n\
                 {\"event_type\": \"Payment\", \"timestamp\": 3000, \"id\": 2, \"paid\": 5}\n\
                 {\"event_type\": \"Shipment\", \"timestamp\": 4000, \"id\": 1, \"c\": \"x\"LOOK}\n";
    let looks = lookalikes(
        "Payment",
        &[("id", "9"), ("paid", "99"), ("timestamp", "98")],
    );
    for (vpl, gives) in [
        (
            own("    .where(Payment.paid is null)\n    .emit(id: Order.id)\n"),
            vec!["Matches @3601 id=1"],
        ),
        (
            own("    .where(Payment.paid > 1)\n    .emit(id: Order.id)\n"),
            vec!["Matches @3 id=2"],
        ),
        (
            own("    .where(Payment.timestamp is null)\n    .emit(id: Order.id)\n"),
            vec!["Matches @3601 id=1"],
        ),
        (
            own(
                "    .select(id: Order.id, paid: Payment.paid, at: Payment.timestamp)\n    \
                 .emit(id: id, paid: paid, at: at)\n",
            ),
            vec!["Matches @3 at=3000 id=2 paid=5", "Matches @3601 id=1"],
        ),
        (
            own("    .emit(id: Order.id, paid: Payment.paid, at: Payment.timestamp)\n"),
            vec!["Matches @3 at=3000 id=2 paid=5", "Matches @3601 id=1"],
        ),
        (
            own("    .where(at() is null)\n    .emit(id: Order.id, paid: paid())\n"),
            vec!["Matches @3601 id=1"],
        ),
        (
            below("    .where(Payment.paid is null)\n    .emit(id: Order.id)\n"),
            vec!["Below @3601 id=1"],
        ),
        (
            below("    .select(paid: Payment.paid, at: Payment.timestamp)\n    .emit(paid: paid, at: at)\n"),
            vec!["Below @3 at=3000 paid=5", "Below @3601"],
        ),
        (
            below("    .emit(id: Order.id, paid: paid(), at: at())\n"),
            vec!["Below @3 at=3000 id=2 paid=5", "Below @3601 id=1"],
        ),
        (
            below(
                "    .window(1h)\n    \
                 .aggregate(n: count(), paid: sum(Payment.paid), at: max(Payment.timestamp))\n    \
                 .emit(n: n, paid: paid, at: at)\n",
            ),
            vec!["Below @3602.999 at=3000.0 n=2 paid=5.0"],
        ),
        // A shipment that carries one gives none to the join of the join.
        (
            own(
                "\nstream Sent = left_join(Matches, Shipment)\n    \
                 .on(Matches.id == Shipment.id)\n    .window(1h)\n    \
                 .emit(id: Order.id, paid: Payment.paid, at: Payment.timestamp, c: Shipment.c)\n",
            ),
            vec!["Sent @3601 c=\"x\" id=1", "Sent @3603 at=3000 id=2 paid=5"],
        ),
        // Nor through a filter, a merge and that join as it is.
        (
            own(
                "\nstream Kept = Matches\n    .where(Order.id > 0)\n\n\
                 stream All = merge(Kept, Refund)\n\n\
                 stream Sent = left_join(All, Shipment)\n    .on(All.id == Shipment.id)\n    \
                 .window(1h)\n\n\
                 stream Below = Sent\n    .emit(paid: Payment.paid, at: at(), c: Shipment.c)\n",
            ),
            vec!["Below @3601 c=\"x\"", "Below @3603 at=3000 paid=5"],
        ),
    ] {
        assert_eq!(whatever_it_carries(&vpl, lines, &looks).0, gives, "{vpl}");
    }
}

/// A sequence's match that goes into a join as it is: what its step
/// `payment` took is no field of the join's other source `payment`, and is
/// read under the name of the stream that gives the match.
#[test]
fn a_step_of_a_sources_sequence_is_not_the_other_source() {
    let vpl = "
stream Paid = Order as order -> Payment as payment
    .within(1m)
    .where(order.id == payment.id)

stream Checked = left_join(Paid, payment)
    .on(Paid.order_id == payment.id)
    .window(10s)
    .emit(id: Paid.order_id, amount: payment.amount, none: payment.amount is null, took: Paid.payment_amount)
";
    assert_eq!(
        run(
            vpl,
            "@1s Order { id: 1 }\n@2s Payment { id: 1, amount: 7 }\n@3s payment { id: 1 }\n\
             @4s payment { id: 1, amount: 8 }\n@5s Order { id: 2 }\n@6s Payment { id: 2, amount: 9 }"
        )
        .0,
        [
            "Checked @3 id=1 none=true took=7",
            "Checked @4 amount=8 id=1 none=false took=7",
            "Checked @16 id=2 none=true took=9",
        ]
    );
}

/// The time read under a name that two joins have is that of the event the
/// match has under it: none where a join has no event of its source `B`,
/// though the match it took from the other join holds one, by the source's
/// name or by its second; and of two joins that both read `A`, the first
/// source's, whose fields the match has.
#[test]
fn a_time_goes_with_the_fields_of_its_event() {
    for source in ["B", "Second"] {
        let vpl = format!(
            "stream Second = B\n    .where(v > 0)\n\n\
             stream Pair = join(A, B)\n    .on(A.k == B.k)\n    .window(1m)\n\n\
             stream Again = left_join(Pair, {source})\n    .on(Pair.k == {source}.other)\n    \
             .window(1m)\n    \
             .emit(a: A.timestamp, b: B.timestamp, v: B.v, none: B.v is null)\n"
        );
        assert_eq!(
            run(
                &vpl,
                "@1s A { k: 1 }\n@2s B { k: 1, other: 7, v: 2 }\n@3s B { k: 8, other: 1, v: 3 }\n\
                 @4s A { k: 5 }\n@5s B { k: 5, other: 7, v: 4 }"
            )
            .0,
            [
                "Again @3 a=1000 b=3000 none=false v=3",
                "Again @65 a=4000 none=true"
            ],
            "{vpl}"
        );
    }
    let vpl = "
stream One = join(A, B)
    .on(A.b == B.id)
    .window(1m)

stream Two = join(A, C)
    .on(A.c == C.id)
    .window(1m)

stream Both = join(One, Two)
    .on(One.k == Two.k)
    .window(1m)
    .emit(v: A.v, at: A.timestamp, b: B.timestamp, c: C.timestamp)
";
    let events = "@1s A { k: 7, b: 1, c: 0, v: 1 }\n@2s A { k: 7, b: 0, c: 2, v: 2 }\n\
                  @3s B { id: 1 }\n@4s C { id: 2 }";
    assert_eq!(run(vpl, events).0, ["Both @4 at=1000 b=3000 c=4000 v=1"]);
    let swapped = vpl.replace("join(One, Two)", "join(Two, One)");
    assert_eq!(
        run(&swapped, events).0,
        ["Both @4 at=2000 b=3000 c=4000 v=2"]
    );
}

/// A match carries the time field of its events under their sources' names:
/// a program that reads it back, from the output of another, dates it as the
/// program that made it does.
#[test]
fn a_match_read_back_keeps_its_time() {
    let paid = "
connector Out = kafka(brokers: [\"k:9092\"])

stream Paid = join(Order, Payment)
    .on(Order.id == Payment.id)
    .window(1h)
    .to(Out, topic: \"paid\")
";
    let read = "
stream Slow = Paid
    .emit(id: id, at: timestamp)

stream PerMinute = Paid
    .window(1m)
    .aggregate(n: count())
    .emit(n: n)
";
    let lines = "{\"event_type\": \"Order\", \"@timestamp\": \"1970-01-01T00:10:00Z\", \"id\": 1}\n\
                 {\"event_type\": \"Payment\", \"@timestamp\": \"1970-01-01T00:50:00Z\", \"id\": 1}";
    let mut sent = compile(paid);
    let mut line = String::new();
    for event in events(lines) {
        for emit in sent.feed(event).unwrap() {
            let json = emit.to_json();
            assert_eq!(json["Order.@timestamp"], "1970-01-01T00:10:00Z", "{json}");
            line = json.to_string();
        }
    }
    let one = ["Slow @3000 at=3000000 id=1", "PerMinute @3059.999 n=1"];
    assert_eq!(run(read, &line).0, one);
    let both = run(&format!("{paid}{read}"), lines).0;
    let below: Vec<_> = both.iter().filter(|l| !l.starts_with("Paid ")).collect();
    assert_eq!(below, one.iter().collect::<Vec<_>>());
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

/// Nor one of any other shape: an object of the alias's name, a field named
/// as the path, a field that a sequence's match holds of a step. In a
/// `.not()`, itself or through a function it calls, after an `or`, in the
/// first event of a closure that reads its own alias, and after the last
/// step.
#[test]
fn nothing_an_event_carries_reads_as_a_step_that_took_none() {
    let refunded = |read: &str| {
        format!(
            "fn paid_by():\n    return lower(payment.id)\n\n\
             stream Sent = Order as o\n    -> Payment where order == o.id as payment\n    \
             -> Shipment where order == o.id as s\n    \
             .not(Refund where lower(of) == {read})\n    \
             .emit(order: o.id, payment: payment.id)\n"
        )
    };
    let refund = "{\"event_type\": \"Order\", \"timestamp\": 1000, \"id\": 1}\n\
                  {\"event_type\": \"Refund\", \"timestamp\": 2000, \"of\": \"P0\"LOOK}\n\
                  {\"event_type\": \"Payment\", \"timestamp\": 3000, \"id\": \"p1\", \"order\": 1}\n\
                  {\"event_type\": \"Shipment\", \"timestamp\": 4000, \"order\": 1}";
    let payment = lookalikes("payment", &[("id", "\"P0\"")]);
    for read in ["lower(payment.id)", "paid_by()"] {
        assert_eq!(
            whatever_it_carries(&refunded(read), refund, &payment).0,
            ["Sent @4 order=1 payment=\"p1\""],
            "{read}"
        );
    }

    let charged = |step: &str, after: &str| {
        format!(
            "pattern Charged = (Card as card or Transfer as transfer)\n    -> {step} as s\n    \
             within 1h\n\nstream Sent = Charged\n{after}    .emit(n: s.n, card: card.id)\n"
        )
    };
    let shipped = "{\"event_type\": \"Transfer\", \"timestamp\": 1000, \"id\": 7}\n\
                   {\"event_type\": \"Shipment\", \"timestamp\": 2000, \"n\": 1, \"by\": 9LOOK}\n\
                   {\"event_type\": \"Card\", \"timestamp\": 3000, \"id\": 9}\n\
                   {\"event_type\": \"Shipment\", \"timestamp\": 4000, \"n\": 2, \"by\": 9LOOK}";
    let card = lookalikes("card", &[("id", "9")]);
    for (step, after, gives) in [
        (
            "Shipment where to_string(by) == to_string(card.id)",
            "",
            "Sent @4 card=9 n=2",
        ),
        ("Shipment where by == card.id", "", "Sent @4 card=9 n=2"),
        ("Shipment", "    .where(card.id is null)\n", "Sent @2 n=1"),
    ] {
        let vpl = charged(step, after);
        assert_eq!(
            whatever_it_carries(&vpl, shipped, &card).0,
            [gives],
            "{vpl}"
        );
    }

    let rising = "
stream Rising = Start as s
    -> all Reading where v * 1 > rising.v * 1 as rising
    -> Stop as e
    .within(1h)
    .longest()
    .emit(n: count(rising), first: first(rising).v)
";
    let readings = "{\"event_type\": \"Start\", \"timestamp\": 1000}\n\
                    {\"event_type\": \"Reading\", \"timestamp\": 2000, \"v\": 10LOOK}\n\
                    {\"event_type\": \"Reading\", \"timestamp\": 3000, \"v\": 11LOOK}\n\
                    {\"event_type\": \"Stop\", \"timestamp\": 4000}";
    assert_eq!(
        whatever_it_carries(rising, readings, &lookalikes("rising", &[("v", "99")])).0,
        ["Rising @4 first=10 n=2"]
    );
}

/// A condition judged before any step has bound an alias reads, under that
/// name, the field that the step's own event declares, as `check` takes it:
/// in the first step, and in a `.not()` under the name of the last. In a
/// pattern with a name too.
#[test]
fn a_field_the_event_declares_is_read_where_no_step_has_bound_the_name() {
    const TYPES: &str = "
event Login:
    k: str
    user: map

event Cancel:
    k: str
    user: map

event Action:
    k: str
";
    let steps = "Login where user.role == \"admin\" as l -> Action where k == l.k as user";
    let emit = "    .emit(k: l.k, u: user.k)\n";
    let not = "    .not(Cancel where user.role == \"root\")\n";
    let lines = |canceled_by: &str| {
        format!(
            "{{\"event_type\": \"Login\", \"timestamp\": 1000, \"k\": \"a\", \"user\": {{\"role\": \"guest\"}}}}\n\
             {{\"event_type\": \"Login\", \"timestamp\": 2000, \"k\": \"b\", \"user\": {{\"role\": \"admin\"}}}}\n\
             {{\"event_type\": \"Cancel\", \"timestamp\": 3000, \"k\": \"b\", \"user\": {{\"role\": \"{canceled_by}\"}}}}\n\
             {{\"event_type\": \"Action\", \"timestamp\": 4000, \"k\": \"a\"}}\n\
             {{\"event_type\": \"Action\", \"timestamp\": 5000, \"k\": \"b\"}}"
        )
    };
    let one = ["S @5 k=\"b\" u=\"b\""];
    for vpl in [
        format!("{TYPES}\nstream S = {steps}\n    .within(1h)\n{emit}"),
        format!("{TYPES}\npattern P = {steps} within 1h\n\nstream S = P\n{emit}"),
    ] {
        assert_eq!(run(&vpl, &lines("root")).0, one, "{vpl}");
    }
    let vpl = format!("{TYPES}\nstream S = {steps}\n    .within(1h)\n{not}{emit}");
    assert_eq!(run(&vpl, &lines("guest")).0, one, "{vpl}");
    assert!(run(&vpl, &lines("root")).0.is_empty(), "{vpl}");
}

/// A step that names a stream which filters takes the stream's events, by
/// the stream's own condition, whatever the step is named: `Payment.status`
/// in it is the payment's, though `Payment` is the step's name here, or a
/// later one's.
#[test]
fn a_step_takes_the_events_of_its_stream_whatever_its_name() {
    for steps in [
        "Order as o -> Settled as Payment",
        "Settled as p -> Order as Payment",
    ] {
        let vpl = format!(
            "stream Settled = Payment\n    .where(Payment.status == \"ok\")\n\n\
             stream S = {steps}\n    .within(1m)\n    .emit(n: Payment.n)\n"
        );
        assert_eq!(
            run(
                &vpl,
                "@1s Order { n: 1 }\n@2s Payment { n: 2, status: \"no\" }\n@3s Order { n: 3 }\n\
                 @4s Payment { n: 4, status: \"ok\" }\n@5s Order { n: 5 }"
            )
            .0
            .len(),
            // Each order before the payment, or the one after it.
            if steps.starts_with("Order") { 2 } else { 1 },
            "{vpl}"
        );
    }
}

/// A function reads of a match what the operator that calls it reads there:
/// the times and the types of its events, what a closure gathered, and what
/// a function it calls in turn reads.
#[test]
fn a_function_reads_of_a_match_what_its_caller_reads() {
    let reads = [
        ("b.timestamp - a.timestamp", "2000"),
        ("last(b).timestamp", "3000"),
        ("a.event_type", "\"A\""),
        ("sum(b.v)", "7.0"),
        ("collect(b.v)", "[3,4]"),
        ("b[0].v", "3"),
        ("stddev(b.v)", "0.7071067811865476"),
    ];
    let mut functions = String::new();
    let (mut called, mut written) = (Vec::new(), Vec::new());
    let mut want = Vec::new();
    for (i, (read, value)) in reads.iter().enumerate() {
        functions += &format!(
            "fn inner{i}():\n    if 1 > 0:\n        return {read}\n    return 0\n\n\
             fn outer{i}():\n    let v = inner{i}()\n    return v\n\n"
        );
        called.push(format!("r{i}: outer{i}()"));
        written.push(format!("r{i}: {read}"));
        want.push(format!(" r{i}={value}"));
    }
    let want = [format!("S @4{}", want.concat())];
    for fields in [&written, &called] {
        let vpl = format!(
            "{functions}stream S = A as a -> all B as b -> C as c\n    .within(1m)\n    \
             .longest()\n    .emit({})\n",
            fields.join(", ")
        );
        let events = "@1s A { v: 1 }\n@2s B { v: 3 }\n@3s B { v: 4 }\n@4s C { v: 5 }";
        assert_eq!(run(&vpl, events).0, want, "{vpl}");
    }
}

/// The key of a trend is read as a path is anywhere: `meta.site` is the
/// `site` of the object `meta`, and no field `meta_site`; `meta.timestamp` is
/// another field of it, and no time.
#[test]
fn the_key_of_a_trend_reads_no_field_named_after_its_path() {
    for key in ["site", "timestamp"] {
        let vpl = format!(
            "
stream Rising = Reading as first
    -> all Reading where meta.{key} == first.meta.{key} and v > rising.v as rising
    .within(10m)
    .longest()
    .emit(site: first.meta.{key}, start: first.v, peak: last(rising).v, n: count(rising))
"
        );
        let lines: Vec<String> = [
            (1, "x", 10),
            (2, "y", 50),
            (3, "x", 11),
            (4, "y", 40),
            (5, "x", 12),
            (6, "y", 60),
            (7, "x", 5),
            (8, "y", 55),
        ]
        .iter()
        .map(|(s, site, v)| {
            format!(
                "{{\"event_type\": \"Reading\", \"timestamp\": {}, \"meta\": \
                 {{\"{key}\": \"{site}\"}}, \"v\": {v}LOOK}}",
                s * 1000
            )
        })
        .collect();
        let looks = [
            String::new(),
            format!(", \"meta_{key}\": \"one for all\""),
            format!(", \"meta_{key}\": null"),
        ];
        let given = whatever_it_carries(&vpl, &lines.join("\n"), &looks).0;
        assert_eq!(given.len(), 2, "{given:?}");
        for of in [
            "n=2 peak=12 site=\"x\" start=10",
            "n=1 peak=60 site=\"y\" start=40",
        ] {
            assert!(
                given.iter().any(|line| line.ends_with(of)),
                "{key}, {of}: {given:?}"
            );
        }
    }
}

/// A window gives its result before the event that ends it, and two windows
/// that end together give theirs in the order the program declares their
/// streams, whatever the names. A left join of the two gives one pair, but where
/// the results of the windows before are within its window: the first of the two
/// then meets what the other stream gave last.
#[test]
fn a_join_takes_the_windows_in_the_order_they_close() {
    // The 10 s after a host's first hit, and those after its first slow one:
    // the same 10 s where that hit is slow, as `a`'s two times.
    let lines = "@0s Hit { host: \"a\", ms: 900 }\n@1s Hit { host: \"a\", ms: 10 }\n\
                 @20s Hit { host: \"a\", ms: 800 }\n@21s Hit { host: \"a\", ms: 700 }\n\
                 @21s Hit { host: \"b\", ms: 10 }\n@22s Hit { host: \"a\", ms: 10 }";
    let counted = |name: &str, of: &str| {
        format!(
            "stream {name} = {of}\n    .partition_by(host)\n    .window(10s)\n    \
             .aggregate(host: last(host), n: count())\n\n"
        )
    };
    for slow in ["Asleep", "Zzz"] {
        let all = counted("Load", "Hit");
        let some = counted(slow, "Hit.where(ms > 500)");
        let join = |within: &str| {
            format!(
                "stream J = left_join(Load, {slow})\n    .on(Load.host == {slow}.host)\n    \
                 .window({within})\n    .emit(host: Load.host, all: Load.n, slow: {slow}.n)\n"
            )
        };
        let rows = |vpl: &str| -> Vec<String> {
            let (out, _) = run(vpl, lines);
            out.into_iter().filter(|r| r.starts_with("J ")).collect()
        };
        for streams in [format!("{all}{some}"), format!("{some}{all}")] {
            assert_eq!(
                rows(&(streams.clone() + &join("5s"))),
                [
                    "J @9.999 all=2 host=\"a\" slow=1",
                    "J @29.999 all=3 host=\"a\" slow=2",
                    "J @35.999 all=1 host=\"b\"",
                ],
                "{streams}"
            );
        }
        let within = join("1m");
        assert_eq!(
            rows(&format!("{all}{some}{within}")),
            [
                "J @9.999 all=2 host=\"a\" slow=1",
                "J @29.999 all=3 host=\"a\" slow=1",
                "J @29.999 all=3 host=\"a\" slow=2",
                "J @90.999 all=1 host=\"b\"",
            ],
            "the kept side's first, beside {slow}"
        );
        assert_eq!(
            rows(&format!("{some}{all}{within}")),
            [
                "J @9.999 all=2 host=\"a\" slow=1",
                "J @29.999 all=2 host=\"a\" slow=2",
                "J @29.999 all=3 host=\"a\" slow=2",
                "J @90.999 all=1 host=\"b\"",
            ],
            "{slow} first"
        );
    }

    // The hit that ends a window meets its count.
    let vpl = counted("Load", "Hit")
        + "stream J = join(Load, Hit)\n    .on(Load.host == Hit.host)\n    .window(1m)\n    \
           .emit(all: Load.n, ms: Hit.ms)\n";
    let (out, _) = run(
        &vpl,
        "@0s Hit { host: \"a\", ms: 900 }\n@1s Hit { host: \"a\", ms: 10 }\n\
         @20s Hit { host: \"a\", ms: 800 }\n@21s Hit { host: \"b\", ms: 10 }",
    );
    assert_eq!(
        out.iter()
            .filter(|r| r.starts_with("J "))
            .collect::<Vec<_>>(),
        [
            "J @9.999 all=2 ms=10",
            "J @20 all=2 ms=800",
            "J @29.999 all=1 ms=800",
            "J @30.999 all=1 ms=10",
        ],
    );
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

/// What `program` gives for each event of `lines`, then at the end of the
/// input.
fn by_call(program: &mut Program, lines: &str) -> Vec<Vec<String>> {
    let events = events(lines).into_iter();
    let mut calls: Vec<_> = events
        .map(|event| shown(&program.feed(event).unwrap()))
        .collect();
    calls.push(shown(&program.end_of_input().unwrap()));
    calls
}

/// The orders of `Paid`, a `left_join` of orders and payments within 10 s
/// with the `settings` of the join.
fn paid(settings: &str) -> String {
    format!(
        "stream Paid = left_join(Order, Payment)\n    .on(Order.id == Payment.id)\n    \
         .window(10s)\n{settings}    .emit(order: Order.id, paid: Payment.paid)\n"
    )
}

/// `vpl` gives for `lines` the same results, whether its events come one at a
/// time, in two batches cut anywhere, or with a restore there, into a new
/// program or its own; and counts the same losses, a new program those after the
/// restore.
fn same_however_fed(vpl: &str, lines: &str) -> Vec<String> {
    let (expected, losses) = run(vpl, lines);
    let events = events(lines);
    let ended = |mut program: Program, mut out: Vec<String>, before: LossCounters| {
        out.extend(shown(&program.end_of_input().unwrap()));
        let counted = program.losses();
        let counted = counted.iter().zip(before.iter());
        let counted = counted.map(|((kind, n), (_, m))| (kind, n + m));
        let counted = counted.filter(|(_, n)| *n > 0);
        let counted: Vec<String> = counted.map(|(kind, n)| format!("{kind} {n}")).collect();
        (out, counted.join(", "))
    };
    for cut in 0..=events.len() {
        let mut program = compile(vpl);
        let (before, after) = events.split_at(cut);
        let mut out = shown(&program.feed_batch(before.to_vec()).unwrap());
        let snapshot = program.snapshot().unwrap();
        let mut restored = compile(vpl);
        restored.restore(&snapshot).unwrap();
        let mut again = out.clone();
        again.extend(shown(&restored.feed_batch(after.to_vec()).unwrap()));
        let again = ended(restored, again, program.losses());
        program.restore(&snapshot).unwrap();
        out.extend(shown(&program.feed_batch(after.to_vec()).unwrap()));
        let whole = (expected.clone(), losses.clone());
        let none = LossCounters::default();
        assert_eq!(ended(program, out, none), whole, "cut at {cut}\n{vpl}");
        assert_eq!(again, whole, "a new program, restored at {cut}\n{vpl}");
    }
    expected
}

/// An order that no payment matched comes out alone once, dated at the last
/// instant one could: when an event of the payments' type is stamped past it,
/// whatever its key, and not at that instant itself, where a payment can still
/// match.
#[test]
fn an_event_in_no_pair_comes_out_alone_once_none_can_match_it() {
    let mut program = compile(&paid(""));
    let lines = "@0s Order { id: 1 }\n@10s Payment { id: 9, paid: 1 }\n\
                 @11s Payment { id: 9, paid: 2 }\n@12s Order { id: 9 }";
    let none = Vec::<String>::new();
    assert_eq!(
        by_call(&mut program, lines),
        [
            none.clone(),
            none.clone(),
            vec!["Paid @10 order=1".to_string()],
            vec!["Paid @12 order=9 paid=2".to_string()],
            none,
        ]
    );
}

/// The clock is that of the event types: a payment that the filter of its
/// stream stops moves it, and so does an order far enough past the lag when no
/// payment comes. The end of the input gives what is left.
#[test]
fn the_clocks_of_the_types_say_when_an_event_comes_out_alone() {
    let settled = format!(
        "stream Settled = Payment.where(ok)\n{}",
        paid("").replace("Order, Payment", "Order, Settled")
    )
    .replace("== Payment.id", "== Settled.id");
    let lines = "@0s Order { id: 1 }\n@11s Payment { id: 1, ok: false }";
    assert_eq!(
        by_call(&mut compile(&settled), lines)[1],
        ["Paid @10 order=1"]
    );

    let lines = "@0s Order { id: 1 }\n@20s Order { id: 2 }\n@21s Order { id: 3 }";
    let calls = by_call(&mut compile(&paid("")), lines);
    assert_eq!(calls[1], Vec::<String>::new());
    assert_eq!(calls[2], ["Paid @10 order=1"]);
    assert_eq!(calls[3], ["Paid @30 order=2", "Paid @31 order=3"]);
}

/// With a `.watermark()` or an `.allowed_lateness()` on the join, an event
/// waits that much longer for one that comes late, and keeps its instant. A
/// window below takes it in the window that holds that instant.
#[test]
fn an_event_waits_for_the_delay_of_the_join() {
    for setting in [".watermark(out_of_order: 5s)", ".allowed_lateness(5s)"] {
        let vpl = paid(&format!("    {setting}\n"));
        let lines = "@0s Order { id: 1 }\n@1s Order { id: 2 }\n@15s Payment { id: 9 }\n\
                     @10s Payment { id: 1, paid: 5 }\n@17s Payment { id: 9 }";
        let calls = by_call(&mut compile(&vpl), lines);
        assert_eq!(calls[2], Vec::<String>::new(), "{setting}");
        assert_eq!(calls[3], ["Paid @10 order=1 paid=5"], "{setting}");
        assert_eq!(calls[4], ["Paid @11 order=2"], "{setting}");

        let below =
            format!("{vpl}stream Count = Paid.window(12s).aggregate(n: count()).emit(n: n)\n");
        let lines = "@0s Order { id: 1 }\n@1s Order { id: 2 }\n@12s Order { id: 3 }\n\
                     @12s Payment { id: 3 }\n@24s Order { id: 4 }\n@40s Payment { id: 4 }\n\
                     @40s Order { id: 5 }\n@60s Payment { id: 6 }\n@60s Order { id: 6 }";
        let (out, losses) = run(&below, lines);
        let counts: Vec<_> = out
            .iter()
            .filter(|line| line.starts_with("Count"))
            .collect();
        assert_eq!(counts[0], "Count @21.999 n=3", "{setting}: {out:?}");
        assert!(!losses.contains("late_events"), "{setting}: {losses}");
    }
}

/// "In no pair" is what the join did with an event: of two orders of one key,
/// the payment takes the last, and the first comes out alone. A match that a
/// `.where()` drops is a pair all the same.
#[test]
fn an_event_of_a_match_does_not_come_out_alone() {
    let lines =
        "@0s Order { id: 1, n: 1 }\n@1s Order { id: 1, n: 2 }\n@2s Payment { id: 1, paid: 3 }";
    let vpl = paid("").replace("order: Order.id", "n: Order.n");
    assert_eq!(run(&vpl, lines).0, ["Paid @2 n=2 paid=3", "Paid @10 n=1"]);

    let vpl = paid("    .where(Payment.paid is null)\n");
    let lines = "@0s Order { id: 1 }\n@2s Payment { id: 1, paid: 3 }\n@3s Order { id: 2 }";
    assert_eq!(run(&vpl, lines).0, ["Paid @13 order=2"]);
}

/// In a full join each side comes out by the clock of the other; what comes
/// too late to match anything any more comes out in the call it comes in.
#[test]
fn each_side_of_a_full_join_comes_out_by_the_clock_of_the_other() {
    let vpl = "stream J = full_join(A, B)\n    .on(A.k == B.k)\n    .window(10s, lag: 1h)\n    \
               .emit(a: A.k, b: B.k)\n";
    let lines = "@0s A { k: 1 }\n@1s B { k: 2 }\n@30s B { k: 3 }\n@12s A { k: 4 }\n@15s A { k: 3 }";
    let calls = by_call(&mut compile(vpl), lines);
    assert_eq!(calls[2], ["J @10 a=1 b=null"]);
    // B's event of 1 s is past at 12 s of A's clock, and A's of 12 s at 30 s
    // of B's as it comes.
    assert_eq!(calls[3], ["J @11 a=null b=2", "J @22 a=4 b=null"]);
    assert_eq!(calls[4], ["J @25 a=3 b=null"]);
    assert_eq!(calls[5], ["J @40 a=null b=3"]);
    same_however_fed(vpl, lines);
}

/// Of one instant, the events a full join gives alone come out in the order it
/// took them. Where the clock of one side alone has passed that instant, the
/// event it lets out comes first, and the stream below reads it first.
#[test]
fn of_one_instant_what_a_full_join_gives_first_is_read_first() {
    let vpl = "stream J = full_join(A, B)\n    .on(A.k == B.k)\n    .window(5s)\n    \
               .emit(k: coalesce(A.k, B.k))\n\
               stream W = J\n    .window(2)\n    .aggregate(a: first(k), b: last(k))\n    \
               .emit(a: a, b: b)\n";
    let lines = "@1s A { k: 1 }\n@1s B { k: 2 }";
    assert_eq!(
        same_however_fed(vpl, lines),
        ["J @6 k=1", "J @6 k=2", "W @6 a=1 b=2"]
    );
    let lines = format!("{lines}\n@7s A {{ k: 3 }}\n@7s B {{ k: 4 }}");
    assert_eq!(
        by_call(&mut compile(vpl), &lines)[2..],
        [
            vec!["J @6 k=2"],
            vec!["J @6 k=1", "W @6 a=2 b=1"],
            vec!["J @12 k=3", "J @12 k=4", "W @12 a=3 b=4"]
        ]
    );
    same_however_fed(vpl, &lines);
}

/// What stands below a stream changes nothing to what it gives. One event that
/// comes late makes two rows, both behind what the stream has read: it reads
/// them as they come, `Priced` first as the program declares it, whether a
/// stream below waits for something or not.
#[test]
fn what_stands_below_a_stream_changes_nothing_to_what_it_gives() {
    let above = "stream Priced = join(B, A)\n    .on(B.k == A.k)\n    .window(5s)\n    \
                 .emit(k: A.k, n: A.n * 10)\n\
                 stream Raw = A\n    .emit(k: k, n: n)\n";
    let count = "\n    .window(2s)\n    .aggregate(c: count())\n    .emit(c: c)\n";
    let below = [
        String::new(),
        format!("stream Counted = J{count}"),
        format!(
            "pattern Quiet = C as c -> NOT D where k == c.k within 3s\n\
             stream Alert = Quiet\n    .emit(k: c.k)\n\
             stream Both = merge(J, Alert)\nstream Counted = Both{count}"
        ),
    ];
    let joined = |kind| {
        let vpl = format!(
            "stream J = {kind}(Raw, Priced)\n    .on(Raw.k == Priced.k)\n    .window(4s)\n    \
             .emit(x: Raw.n, y: Priced.n)\n"
        );
        (vpl, vec!["J @5 x=7 y=80", "J @3 x=8 y=80"])
    };
    let counted = "stream Rows = merge(Raw, Priced)\nstream J = Rows\n    .window(2)\n    \
                   .aggregate(x: first(n), y: last(n))\n    .emit(x: x, y: y)\n";
    let streams = ["join", "left_join", "right_join", "full_join"].map(joined);
    let counted = (counted.to_string(), vec!["J @1 x=80 y=8"]);
    let lines = "@3s B { k: 1 }\n@5s A { k: 1, n: 7 }\n@1s A { k: 1, n: 8 }";
    for (stream, gives) in streams.into_iter().chain([counted]) {
        for below in &below {
            let vpl = format!("{above}{stream}{below}");
            let mut late = by_call(&mut compile(&vpl), lines).remove(2);
            late.retain(|line| line.starts_with("J "));
            assert_eq!(late, gives, "{vpl}");
        }
    }
}

/// One order that comes behind the payments brings the stream two rows, the
/// later first. The minute of the order ends between the two, and the clocks
/// have passed it: the earlier row still matches the order, cancels its alert or
/// enters its closure, whatever stands below or beside the stream.
#[test]
fn nothing_closes_between_two_rows_that_one_event_brings() {
    let above = "stream ByCard = join(Order, Card)\n    .on(Order.id == Card.id)\n    \
                 .window(10m)\n    .emit(id: Order.id, by: \"card\")\n\
                 stream ByTransfer = join(Order, Transfer)\n    .on(Order.id == Transfer.id)\n    \
                 .window(10m)\n    .emit(id: Order.id, by: \"transfer\")\n\
                 stream Paid = merge(ByCard, ByTransfer)\n";
    let joined = |sources: &str| {
        format!(
            "stream J = {sources}\n    .on(Order.id == Paid.id)\n    .window(1m)\n    \
             .watermark(out_of_order: 2m)\n    .where(Order.id is not null)\n    \
             .emit(id: Order.id, by: Paid.by)\n"
        )
    };
    let absence = "pattern Unpaid = Order as o -> NOT Paid where id == o.id within 1m\n\
                   stream J = Unpaid\n    .emit(id: o.id)\n";
    let closure = "stream J = Order as o -> all Paid where id == o.id as p\n    .within(1m)\n    \
                   .longest()\n    .emit(id: o.id, n: count(p))\n";
    // A pattern goes by the slowest clock of what it waits for, the orders'
    // among them here: another order has moved it.
    let other_order = "@500s Order { id: 8 }\n";
    let paid = "J @30 by=\"transfer\" id=1";
    let streams = [
        (joined("left_join(Order, Paid)"), "", Some(paid)),
        (joined("right_join(Paid, Order)"), "", Some(paid)),
        (joined("full_join(Order, Paid)"), "", Some(paid)),
        (absence.to_string(), other_order, None),
        (closure.to_string(), other_order, Some("J @60 id=1 n=1")),
    ];
    let count = "\n    .window(1m)\n    .aggregate(c: count())\n    .emit(c: c)\n";
    let quiet = "pattern Quiet = Card as c -> NOT Order where id == c.id within 3s\n\
                 stream Alert = Quiet\n    .emit(id: c.id)\n";
    let others = [
        String::new(),
        format!("stream Counted = J{count}"),
        format!(
            "{quiet}stream Next = J as a -> Alert as b\n    .within(20s)\n    .emit(b: b.id)\n"
        ),
        format!("{quiet}stream Both = merge(Paid, Alert)\nstream Counted = Both{count}"),
    ];
    for (stream, other_order, gives) in &streams {
        let lines = format!(
            "@150s Card {{ id: 1 }}\n@30s Transfer {{ id: 1 }}\n{other_order}\
             @500s Card {{ id: 9 }}\n@500s Transfer {{ id: 9 }}\n@0s Order {{ id: 1 }}"
        );
        for others in &others {
            let vpl = format!("{above}{stream}{others}");
            let mut given = by_call(&mut compile(&vpl), &lines).concat();
            given.retain(|line| line.starts_with("J ") && line.contains(" id=1"));
            assert_eq!(given, Vec::from_iter(*gives), "{vpl}");
        }
    }
}

/// An event that a key lets go of past the thousand it holds comes out alone at
/// its instant, and is counted.
#[test]
fn an_event_let_go_of_past_the_cap_comes_out_alone_at_its_instant() {
    let orders: Vec<String> = (0..1002)
        .map(|n| format!("@{n}ms Order {{ id: 1, n: {n} }}"))
        .collect();
    let lines = orders.join("\n") + "\n@2s Payment { id: 1, paid: 7 }";
    let vpl = paid("").replace("order: Order.id", "n: Order.n");
    let (out, losses) = run(&vpl, &lines);
    assert_eq!(out.len(), 1002);
    assert_eq!(out[0], "Paid @2 n=1001 paid=7");
    assert_eq!(out[1], "Paid @10 n=0");
    assert_eq!(out[1001], "Paid @11 n=1000");
    assert!(losses.contains("join_events_evicted 2"), "{losses}");
}

/// A stream below an outer join reads what it gives in time order: here an
/// order that comes out alone at 97 s, once a payment of 101 s says so, before
/// the match of 100 s that came with an event of that time. Until then the match
/// waits for the payments.
#[test]
fn what_reads_an_outer_join_reads_it_in_time_order() {
    let vpl = paid("")
        + "stream Next = Paid as a -> Paid as b\n    .within(1m)\n    \
           .emit(a: a.order, b: b.order)\n";
    let lines = "@87s Order { id: 1 }\n@95s Payment { id: 2, paid: 1 }\n@100s Order { id: 2 }";
    let mut program = compile(&vpl);
    for event in events(lines) {
        program.feed(event).unwrap();
    }
    let waiting = program.waiting();
    assert_eq!(waiting.len(), 1, "{waiting:?}");
    assert_eq!(waiting[0].stream, "Next");
    assert_eq!(waiting[0].awaits, None);
    let next = events("@101s Payment { id: 9, paid: 1 }").remove(0);
    assert_eq!(
        shown(&program.feed(next).unwrap()),
        ["Paid @97 order=1", "Next @100 a=1 b=2"]
    );
    let lines = format!("{lines}\n@101s Payment {{ id: 9, paid: 1 }}\n@112s Order {{ id: 3 }}");
    same_however_fed(&vpl, &lines);
}

/// Past the number of events that may wait, a join reads the orders that come
/// before the count above it that a payment has opened, and gives alone an order
/// which that count matches: each counts as read early.
#[test]
fn an_order_given_alone_before_the_count_that_matches_it_counts_as_read_early() {
    let vpl = "stream Counted = Payment.partition_by(id)\n    .window(1m)\n    \
               .aggregate(id: last(id), n: count())\n    .emit(id: id, n: n)\n\
               stream J = left_join(Order, Counted)\n    .on(Order.id == Counted.id)\n    \
               .window(5m)\n    .emit(id: Order.id, n: Counted.n)\n";
    let lines = "@0s Order { id: 1 }\n@230s Payment { id: 1 }\n@700s Order { id: 2 }\n\
                 @701s Order { id: 3 }\n@702s Order { id: 4 }";
    let alone = "J @300 id=1";
    for (most, calls) in [
        (10_000, [(None, 0), (None, 0), (None, 0)]),
        (2, [(None, 0), (None, 0), (Some(alone), 4)]),
        (0, [(Some(alone), 2), (None, 3), (None, 4)]),
    ] {
        let mut program = compile(vpl);
        program.set_max_waiting(most);
        let mut feed = |event| {
            let given = shown(&program.feed(event).unwrap());
            (given, program.losses().events_read_early)
        };
        let mut events = events(lines);
        for event in events.drain(..2) {
            assert_eq!(feed(event), (Vec::new(), 0), "{most}");
        }
        for (event, (gives, early)) in events.into_iter().zip(calls) {
            let gives: Vec<String> = gives.into_iter().map(String::from).collect();
            assert_eq!(feed(event), (gives, early), "{most}");
        }
    }
}

/// Past that number, a stream below an outer join reads early the events of the
/// burst alone: with the next order the join gives the event it held first, and
/// what comes from then on waits for the join again. The sequence gives the same
/// either way: the orders that it has read early are still there for that event.
#[test]
fn a_stream_waits_again_once_the_outer_join_above_it_has_moved_on() {
    let vpl = paid("")
        + "stream Next = Paid as a -> Order as b\n    .within(1m)\n    \
           .emit(a: a.order, b: b.id)\n";
    let orders = [0, 11, 12, 13, 30, 35, 43, 51, 59, 67];
    let orders = orders.map(|t| format!("@{t}s Order {{ id: {t} }}"));
    for (most, early) in [(10_000, 0), (2, 3)] {
        let mut program = compile(&vpl);
        program.set_max_waiting(most);
        let mut next = by_call(&mut program, &orders.join("\n")).concat();
        next.retain(|line| line.starts_with("Next"));
        let expected = [
            "Next @11 a=0 b=11",
            "Next @30 a=11 b=30",
            "Next @30 a=12 b=30",
            "Next @30 a=13 b=30",
            "Next @43 a=30 b=43",
            "Next @51 a=35 b=51",
            "Next @59 a=43 b=59",
            "Next @67 a=51 b=67",
        ];
        assert_eq!(next, expected, "{most}");
        assert_eq!(program.losses().events_read_early, early, "{most}");
    }
}

/// On a live host, the clock of a quiet type moves on with the wall clock past
/// the idle grace: an event comes out alone at a tick then, that of a type never
/// read too.
#[test]
fn an_event_comes_out_alone_about_a_grace_after_its_instant() {
    use std::time::Duration;
    for first in ["", "@0s Payment { id: 9 }\n"] {
        let mut program = compile(&paid("    .watermark(out_of_order: 1s)\n"));
        program.set_idle_grace(Some(Duration::from_mins(1)));
        for event in events(&format!("{first}@0s Order {{ id: 1 }}")) {
            assert_eq!(shown(&program.feed(event).unwrap()), Vec::<String>::new());
        }
        let now = Utc::now();
        let mut tick = |secs| shown(&program.tick_at(now + Duration::from_secs(secs)).unwrap());
        assert_eq!(tick(65), Vec::<String>::new());
        assert_eq!(tick(75), ["Paid @10 order=1"]);
        assert_eq!(tick(200), Vec::<String>::new());
    }
}

/// Past the grace, an event read says that one is due as well as a tick does:
/// the order before it comes out alone in its call.
#[test]
fn an_event_past_a_grace_lets_out_the_one_before_it() {
    use std::time::Duration;
    let mut program = compile(&paid("").replace("10s", "1ms, lag: 1h"));
    program.set_idle_grace(Some(Duration::from_millis(50)));
    let mut given = Vec::new();
    for order in events("@0s Order { id: 1 }\n@1s Order { id: 2 }") {
        given.push(shown(&program.feed(order).unwrap()));
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(given.concat(), ["Paid @0.001 order=1"]);
    assert_eq!(given[0].len(), 0);
}

/// `left_join` filtered on the missing payment gives what an absence gives,
/// each order at the same time, when no payment comes before its order.
#[test]
fn a_left_join_says_what_an_absence_says() {
    let join = paid("    .where(Payment.id is null)\n");
    let absence = "pattern Unpaid = Order as o\n    -> NOT Payment where id == o.id\n    \
                   within 10s\n\nstream Paid = Unpaid\n    .emit(order: o.id)\n";
    let lines = "@0s Order { id: 1 }\n@1s Order { id: 2 }\n@2s Payment { id: 1 }\n\
                 @5s Order { id: 3 }\n@11s Payment { id: 8 }\n@12s Payment { id: 9 }\n\
                 @15s Payment { id: 3 }\n@16s Order { id: 4 }\n@27s Payment { id: 9 }";
    let expected = by_call(&mut compile(absence), lines);
    assert_eq!(by_call(&mut compile(&join), lines), expected);
    assert_eq!(expected.concat(), ["Paid @11 order=2", "Paid @26 order=4"]);
}

/// Restored from a snapshot, or fed in batches, an outer join gives what it
/// gives without: with events late for it, others that come out in the call
/// they come in, and a join and a window below.
#[test]
fn an_outer_join_gives_the_same_however_it_is_fed() {
    let lines = "@0s Order { id: 1 }\n@3s Order { id: 1 }\n@5s Payment { id: 1, paid: 1 }\n\
                 @4s Payment { id: 2, paid: 2 }\n@21s Order { id: 3 }\n@2s Order { id: 2 }\n\
                 @12s Order { id: 4 }\n@26s Payment { id: 5, paid: 3 }\n@14s Order { id: 5 }\n\
                 @30s Payment { id: 3, paid: 4 }\n@45s Order { id: 6 }\n@47s Payment { id: 7 }\n\
                 @80s Payment { id: 6 }\n@80s Order { id: 8 }";
    for kind in ["left_join", "right_join", "full_join"] {
        for setting in [
            "",
            "    .watermark(out_of_order: 3s)\n",
            "    .allowed_lateness(3s)\n",
        ] {
            let vpl = paid(setting).replace("left_join", kind);
            let vpl = vpl.replace("order: Order.id", "order: coalesce(Order.id, Payment.id)");
            let below =
                "stream Two = full_join(Paid, Order)\n    .on(Paid.order == Order.id)\n    \
                         .window(20s)\n    .emit(p: Paid.order, o: Order.id)\n\
                         stream Count = Two.window(15s).aggregate(n: count()).emit(n: n)\n";
            same_however_fed(&vpl, lines);
            same_however_fed(&(vpl + below), lines);
        }
    }
}

/// Each result of the stream `join`, with the number of the call it comes with.
fn numbered(join: &str, vpl: &str, lines: &str) -> Vec<(usize, String)> {
    let calls = by_call(&mut compile(vpl), lines).into_iter().enumerate();
    let results = calls.flat_map(|(n, given)| given.into_iter().map(move |line| (n, line)));
    let join = format!("{join} @");
    results
        .filter(|(_, line)| line.starts_with(&join))
        .collect()
}

/// `results` as [`numbered`] gives them.
fn at_calls(results: &[(usize, &str)]) -> Vec<(usize, String)> {
    let results = results.iter();
    results.map(|(n, line)| (*n, (*line).to_string())).collect()
}

/// What has come counts, whichever clock says that an order is due. The minute
/// of the payment of 50 s is open until one comes after 110 s and then counts
/// it at its last instant, where the count matches the order of 105 s: the
/// order waits for it past the lag, which the order of 126 s has passed.
#[test]
fn a_window_above_the_other_source_holds_an_event_that_it_can_match() {
    let vpl = "stream PerMinute = Payment\n    .partition_by(id)\n    .window(1m)\n    \
               .aggregate(n: count())\n    .emit(id: id, n: n)\n\
               stream Paid = left_join(Order, PerMinute)\n    \
               .on(Order.id == PerMinute.id)\n    .window(10s)\n    \
               .emit(order: Order.id, n: PerMinute.n)\n";
    let lines = "@50s Payment { id: 1 }\n@105s Order { id: 1 }\n@126s Order { id: 2 }\n\
                 @127s Payment { id: 9 }";
    let expected = [(3, "Paid @109.999 n=1 order=1"), (4, "Paid @136 order=2")];
    assert_eq!(numbered("Paid", vpl, lines), at_calls(&expected));
    same_however_fed(vpl, lines);
}

/// A payment that waits in front of the join for a result due before it has
/// come too: the payment of 30 s waits for the count of the orders of 15 s, and
/// the clock of the payments, at 80 s, does not let the count it matches out.
#[test]
fn an_event_that_waits_in_front_of_the_join_holds_the_one_it_matches() {
    let vpl = "stream Orders = Order\n    .partition_by(id)\n    .window(10s)\n    \
               .aggregate(n: count())\n    .emit(id: id, n: n)\n\
               stream Paid = left_join(Orders, Payment)\n    .on(Orders.id == Payment.id)\n    \
               .window(1m)\n    .emit(order: Orders.id, paid: Payment.paid)\n";
    let lines = "@0s Order { id: 1 }\n@15s Order { id: 2 }\n@30s Payment { id: 1, paid: 5 }\n\
                 @80s Payment { id: 9, paid: 6 }\n@26s Order { id: 3 }\n@86s Order { id: 4 }";
    let expected = [
        (4, "Paid @30 order=1 paid=5"),
        (6, "Paid @84.999 order=2"),
        (6, "Paid @95.999 order=3"),
        (6, "Paid @155.999 order=4"),
    ];
    assert_eq!(numbered("Paid", vpl, lines), at_calls(&expected));
    same_however_fed(vpl, lines);
}

/// An event waits for what can match it and for nothing else: a count that no
/// `B` matched comes out by the clock of `B`, though a window that counts the
/// same source is open and gives its own count at an earlier time than that.
#[test]
fn a_window_above_its_own_source_holds_no_event() {
    for kind in ["left_join", "full_join"] {
        let vpl = format!(
            "stream Counts = A\n    .partition_by(k)\n    .window(10s)\n    \
             .aggregate(n: count())\n    .emit(k: k, n: n)\n\
             stream J = {kind}(Counts, B)\n    .on(Counts.k == B.k)\n    .window(1m)\n    \
             .where(Counts.k is not null)\n    .emit(k: Counts.k, b: B.k)\n"
        );
        let lines = "@0s A { k: 1 }\n@12s A { k: 2 }\n@80s B { k: 9 }\n@100s A { k: 3 }";
        let expected = [
            (2, "J @69.999 b=null k=1"),
            (4, "J @81.999 b=null k=2"),
            (4, "J @169.999 b=null k=3"),
        ];
        assert_eq!(numbered("J", &vpl, lines), at_calls(&expected), "{kind}");
        same_however_fed(&vpl, lines);
    }
}

/// A type of the other source that has not been read yet holds an event, and
/// the lag alone lets it out: a card payment says nothing of the transfers.
#[test]
fn a_type_not_read_yet_holds_an_event_up_to_the_lag() {
    let vpl = "stream Payments = merge(Card, Transfer)\n\
               stream Paid = left_join(Order, Payments)\n    .on(Order.id == Payments.id)\n    \
               .window(10s)\n    .emit(order: Order.id)\n";
    let lines = "@0s Order { id: 1 }\n@11s Card { id: 9 }\n@12s Transfer { id: 9 }";
    assert_eq!(
        numbered("Paid", vpl, lines),
        at_calls(&[(2, "Paid @10 order=1")])
    );
    let lines = "@0s Order { id: 1 }\n@20s Card { id: 9 }\n@20500ms Card { id: 9 }";
    assert_eq!(
        numbered("Paid", vpl, lines),
        at_calls(&[(2, "Paid @10 order=1")])
    );
}

/// The newest clock, which the lag is counted from, is held back by a
/// `.watermark()` on the way to the join, and by nothing else: not by a window
/// that gives its events once it ends.
#[test]
fn the_newest_clock_is_held_back_by_the_watermarks_on_the_way() {
    let join = "stream Paid = left_join(Orders, Payment)\n    .on(Orders.id == Payment.id)\n    \
                .window(5s)\n    .emit(order: Orders.id)\n";
    let late = format!("stream Orders = Order.where(id > 0).watermark(out_of_order: 5s)\n{join}");
    let lines = "@0s Order { id: 1 }\n@15s Order { id: 2 }\n@16s Order { id: 3 }";
    let expected = [
        (2, "Paid @5 order=1"),
        (3, "Paid @20 order=2"),
        (3, "Paid @21 order=3"),
    ];
    assert_eq!(numbered("Paid", &late, lines), at_calls(&expected));

    let recent = format!("stream Orders = Order.window(10s)\n{join}");
    let lines = "@0s Order { id: 1 }\n@10s Order { id: 2 }\n@11s Order { id: 3 }";
    let expected = [
        (2, "Paid @5 order=1"),
        (3, "Paid @15 order=2"),
        (3, "Paid @16 order=3"),
    ];
    assert_eq!(numbered("Paid", &recent, lines), at_calls(&expected));
}

/// An outer join gives the pairs of the inner join, but for an event that comes
/// when the other one has been given alone. The join's `.watermark()` waits for
/// that event.
#[test]
fn an_event_given_alone_matches_nothing_that_comes_later() {
    let settled = |setting: &str| {
        let vpl = paid(setting).replace("Order, Payment", "Order, Settled");
        "stream Settled = Payment.where(ok)\n".to_string() + &vpl.replace("Payment.", "Settled.")
    };
    let lines = "@0s Order { id: 1 }\n@11s Payment { id: 1, ok: false }\n\
                 @5s Payment { id: 1, ok: true, paid: 7 }";
    let inner = settled("").replace("left_join", "join");
    assert_eq!(run(&inner, lines).0, ["Paid @5 order=1 paid=7"]);
    assert_eq!(run(&settled(""), lines).0, ["Paid @10 order=1"]);
    let waits = settled("    .watermark(out_of_order: 6s)\n");
    assert_eq!(run(&waits, lines).0, ["Paid @5 order=1 paid=7"]);
}

/// A source that reads a type through streams with no operator, wherever they
/// are declared, gives the join the events of that type: the join gives what it
/// does of the type itself, and `event_type` is the type's.
#[test]
fn a_source_gives_the_events_of_its_type_through_streams_with_no_operator() {
    let lines = "@1s A { k: 1, v: 1 }\n@2s B { k: 1, v: 2 }\n@2s A { k: 2, v: 3 }\n\
                 @3s B { k: 3, v: 4 }\n@3s B { k: 2, v: 5 }\n@90s A { k: 9, v: 6 }\n\
                 @91s B { k: 8, v: 7 }";
    for kind in ["join", "left_join", "right_join", "full_join"] {
        let of = |source: &str| {
            format!(
                "stream J = {kind}(A, {source})\n    .on(A.k == {source}.k)\n    .window(1m)\n    \
                 .emit(a: A.v, b: {source}.v, type: {source}.event_type)\n"
            )
        };
        let expected = run(&of("B"), lines).0;
        assert!(expected.len() >= 2, "{kind}: {expected:?}");
        let above = format!("stream P1 = B\nstream P2 = P1\n{}", of("P2"));
        let below = format!("{}stream P2 = P1\nstream P1 = B\n", of("P2"));
        for vpl in [above, below] {
            assert_eq!(run(&vpl, lines).0, expected, "{vpl}");
        }
    }
    // Events of a stream's name, declared, can come from outside too: the
    // source that reads the stream gives them.
    let vpl = "event A:\n    k: int\nevent B:\n    k: int\nevent P1:\n    k: int\n\
               stream P1 = B\nstream P2 = P1\n\
               stream J = join(A, P2)\n    .on(A.k == P2.k)\n    .window(1m)\n    \
               .emit(k: P2.k, type: P2.event_type)\n";
    let lines = "@1s A { k: 1 }\n@2s B { k: 1 }\n@3s P1 { k: 1 }";
    assert_eq!(
        run(vpl, lines).0,
        ["J @2 k=1 type=\"P1\"", "J @3 k=1 type=\"P1\""]
    );
}

/// Small programs over an outer join: each says what it shows, and with which
/// call each result comes.
#[test]
fn small_programs_of_outer_joins() {
    let join = |kind: &str, settings: &str| {
        format!(
            "stream J = {kind}\n    .on(Order.id == Payment.id)\n    {settings}\n    \
             .emit(o: Order.id, p: Payment.id)\n"
        )
    };
    let left = |settings: &str| join("left_join(Order, Payment)", settings);
    let count = "stream Count = J.window(5s).aggregate(n: count()).emit(n: n)\n";
    let named = left(".window(10s).where(event_type == \"J\")").replace("Order.id,", "event_type,");
    let late = |kind: &str| {
        let join = join(kind, ".window(10s)").replace("Order", "Late");
        "stream Late = A.where(id > 0).watermark(out_of_order: 1m)\n\
         stream Both = merge(A, B).where(id > 10)\n"
            .to_string()
            + &join.replace("Payment", "Both")
    };
    let of_both = "@0s B { id: 99 }\n@1s A { id: 1 }\n@21s A { id: 50 }\n@22s A { id: 51 }";
    let given: &[(usize, &str)] = &[
        (3, "J @21 o=50 p=50"),
        (4, "J @11 o=1 p=null"),
        (4, "J @22 o=51 p=51"),
    ];
    let paid = "stream Paid = merge(Payment, Card).partition_by(id).window(1m)\n    \
                .aggregate(id: last(id), n: count()).emit(id: id, n: n)\n"
        .to_string()
        + &left(".window(10s)").replace("Payment", "Paid");
    let waits = 10_000;
    for (shows, most, vpl, lines, expected) in [
        (
            "of two orders of one key, the join lets go of the one given alone",
            waits,
            left(".window(10s, lag: 1h)"),
            "@5s Order { id: 1 }\n@3s Order { id: 1 }\n@13500ms Payment { id: 9 }\n\
             @14s Payment { id: 1 }",
            &[(3, "J @13 o=1 p=null"), (4, "J @14 o=1 p=1")][..],
        ),
        (
            "a window below waits for the join's `.allowed_lateness()`",
            waits,
            left(".window(5s).allowed_lateness(10s)") + count,
            "@1s Order { id: 1 }\n@2s Payment { id: 1 }\n@9s Order { id: 9 }\n\
             @9s Payment { id: 9 }\n@3s Order { id: 2 }\n@4s Payment { id: 2 }\n\
             @40s Order { id: 7 }\n@40s Payment { id: 7 }",
            &[
                (2, "J @2 o=1 p=1"),
                (4, "J @9 o=9 p=9"),
                (6, "J @4 o=2 p=2"),
                (8, "Count @6.999 n=2"),
                (8, "Count @13.999 n=1"),
                (8, "J @40 o=7 p=7"),
                (9, "Count @44.999 n=1"),
            ],
        ),
        (
            "an order given alone has the name of the join as its type, as a pair has",
            waits,
            named,
            "@0s Order { id: 1 }\n@1s Payment { id: 1 }\n@2s Order { id: 2 }\n\
             @13s Payment { id: 9 }",
            &[(2, "J @1 o=\"J\" p=1"), (4, "J @12 o=\"J\" p=null")],
        ),
        (
            "the clock of a type read by two ways is that of the way held back least",
            waits,
            late("left_join(Late, Both)"),
            of_both,
            given,
        ),
        (
            "and so it is whichever of the two comes first",
            waits,
            late("right_join(Both, Late)"),
            of_both,
            given,
        ),
        (
            "where no event may wait, an order does not wait for the count above",
            0,
            paid,
            "@0s Card { id: 1 }\n@1s Payment { id: 1 }\n@55s Order { id: 2 }\n\
             @80s Payment { id: 9 }\n@81s Card { id: 9 }",
            &[
                (4, "J @65 o=2 p=null"),
                (5, "Paid @59.999 id=1 n=2"),
                (6, "Paid @139.999 id=9 n=2"),
            ],
        ),
        (
            "where no event may wait, a window below still holds for an order to come",
            0,
            left(".window(10s)") + count,
            "@4s Order { id: 0 }\n@8s Order { id: 1 }\n@24500ms Order { id: 2 }\n\
             @28500ms Order { id: 3 }",
            &[
                (3, "J @14 o=0 p=null"),
                (4, "J @18 o=1 p=null"),
                (4, "Count @18.999 n=2"),
                (5, "J @34.5 o=2 p=null"),
                (5, "J @38.5 o=3 p=null"),
                (5, "Count @39.499 n=2"),
            ],
        ),
    ] {
        let mut program = compile(&vpl);
        program.set_max_waiting(most);
        let calls = by_call(&mut program, lines).into_iter().zip(1..);
        let given = calls.flat_map(|(given, n)| given.into_iter().map(move |line| (n, line)));
        let given: Vec<(usize, String)> = given.collect();
        assert_eq!(given, at_calls(expected), "{shows}\n{vpl}");
    }
}

/// The ids of each match of `vpl` over `lines`, `a` and `b` of its two first sources.
fn pairs_of(vpl: &str, lines: &str) -> Vec<String> {
    let (out, _) = run(vpl, lines);
    out.iter()
        .map(|line| {
            line.split_once(' ')
                .unwrap()
                .1
                .split_once(' ')
                .unwrap()
                .1
                .to_string()
        })
        .collect()
}

/// A join keyed on two durations, or two dates, that the program makes. Two keys
/// are one when they are one value: a number, or a text that writes the time, is
/// another key.
#[test]
fn a_join_on_two_times_that_the_program_makes() {
    for (time, as_number, as_text) in [
        ("5s", "5000", "\"5s\""),
        ("@2026-01-01", "1767225600000", "\"2026-01-01\""),
    ] {
        for join in ["join", "left_join"] {
            let vpl = format!(
                "stream P1 = A\n    .select(id: id, v: x ?? {time})\n\
                 stream P2 = B\n    .select(id: id, v: x ?? {time})\n\
                 stream J = {join}(P1, P2)\n    .on(P1.v == P2.v)\n    .window(10s)\n    \
                 .emit(a: P1.id, b: P2.id)\n"
            );
            // A 1 and B 3 have the time that the program makes, A 2 and B 1 a number
            // of its milliseconds, A 4 and B 4 a text that writes it.
            let lines = format!(
                "@1s A {{ id: 1 }}\n@1s B {{ id: 1, x: {as_number} }}\n\
                 @1s A {{ id: 2, x: {as_number} }}\n@1s B {{ id: 3 }}\n\
                 @1s B {{ id: 4, x: {as_text} }}\n@1s A {{ id: 4, x: {as_text} }}\n"
            );
            let mut pairs = pairs_of(&vpl, &lines);
            pairs.sort();
            assert_eq!(pairs, ["a=1 b=3", "a=2 b=1", "a=4 b=4"], "{vpl}");
        }
    }
}

/// Two texts that write one time in two ways are one key, where the sources
/// declare it `timestamp` or `duration`.
#[test]
fn a_join_on_two_fields_declared_a_time() {
    for (declared, one, other) in [
        (
            "timestamp",
            "\"2026-01-01T00:00:00Z\"",
            "\"2026-01-01T01:00:00+01:00\"",
        ),
        ("duration", "\"5s\"", "\"5000ms\""),
    ] {
        let events = format!(
        "event A:\n    id: int\n    at: {declared}\nevent B:\n    id: int\n    at: {declared}\n"
        );
        let vpl = format!(
            "{events}stream J = join(A, B)\n    .on(A.at == B.at)\n    .window(10s)\n    \
             .emit(a: A.id, b: B.id)\n"
        );
        let lines = format!(
            "@1s A {{ id: 1, at: {one} }}\n@1s B {{ id: 2, at: {other} }}\n\
             @1s B {{ id: 3, at: {one} }}\n"
        );
        assert_eq!(pairs_of(&vpl, &lines), ["a=1 b=2", "a=1 b=3"], "{vpl}");

        // An outer join gives the match, and neither event alone.
        let outer = vpl.replace("= join(", "= left_join(");
        let lines = format!("@1s A {{ id: 1, at: {one} }}\n@1s B {{ id: 2, at: {other} }}\n");
        assert_eq!(pairs_of(&outer, &lines), ["a=1 b=2"], "{outer}");
    }
}

#[test]
fn a_join_of_three_on_times() {
    let vpl = "stream P1 = A\n    .select(id: id, v: x ?? 5s)\n\
               stream P2 = B\n    .select(id: id, v: x ?? 5s)\n\
               stream P3 = C\n    .select(id: id, v: x ?? 5s)\n\
               stream J = join(P1, P2, P3)\n    .on(P1.v == P2.v and P2.v == P3.v)\n    \
               .window(10s)\n    .emit(a: P1.id, b: P2.id, c: P3.id)\n";
    let lines = "@1s A { id: 1 }\n@1s B { id: 2 }\n@1s C { id: 3, x: 5000 }\n@1s C { id: 4 }\n";
    assert_eq!(pairs_of(vpl, lines), ["a=1 b=2 c=4"]);
}

/// An `A` and a `B`, their `at` declared as said, joined by `.on(A.at == B.at)`
/// or asked for by the same condition after a step.
fn on_at(kind: &str, a: Option<&str>, b: Option<&str>) -> String {
    let event = |name: &str, declared: Option<&str>| match declared {
        Some(declared) => format!("event {name}:\n    id: int\n    at: {declared}\n"),
        None => format!("event {name}:\n    id: int\n"),
    };
    format!(
        "{}{}stream J = {kind}(A, B)\n    .on(A.at == B.at)\n    .window(10s)\n    \
         .emit(a: A.id, b: B.id)\n",
        event("A", a),
        event("B", b)
    )
}

/// The pairs of `on_at` for an `A` whose `at` is written `a` and a `B` whose
/// `at` is written `b`, by the join and by the left join.
fn keyed(declared: [Option<&str>; 2], [a, b]: [&str; 2]) -> (Vec<String>, Vec<String>) {
    let lines = format!("@1s A {{ id: 1, at: {a} }}\n@1s B {{ id: 2, at: {b} }}\n");
    let [of_a, of_b] = declared;
    (
        pairs_of(&on_at("join", of_a, of_b), &lines),
        pairs_of(&on_at("left_join", of_a, of_b), &lines),
    )
}

/// A key declared a date or a duration is the time that it writes, as `==`
/// reads it; so is a side that nothing declares, by the other's declaration.
#[test]
fn a_key_declared_a_time_is_the_time_that_it_writes() {
    let (date, duration) = (Some("timestamp"), Some("duration"));
    let one = (vec!["a=1 b=2".to_string()], vec!["a=1 b=2".to_string()]);
    let two = (Vec::new(), vec!["a=1".to_string()]);
    let noon = "\"2025-12-01T10:00:00Z\"";
    for (declared, values, expected) in [
        ([date, date], [noon, "\"2025-12-01T11:00:00+01:00\""], &one),
        ([date, date], [noon, "\"2025-12-01T10:00:00.000Z\""], &one),
        ([date, date], [noon, "1764583200000"], &one),
        ([date, date], ["1764583200000.0", noon], &one),
        ([date, None], [noon, "\"2025-12-01T11:00:00+01:00\""], &one),
        ([None, date], [noon, "1764583200000"], &one),
        ([duration, duration], ["\"5s\"", "\"5000ms\""], &one),
        ([duration, duration], ["\"5s\"", "5000"], &one),
        ([duration, None], ["5000", "\"5s\""], &one),
        ([duration, duration], ["\"1500us\"", "1.5"], &one),
        // A text that writes no time is itself.
        ([date, date], ["\"N/A\"", "\"N/A\""], &one),
        ([date, date], ["\"N/A\"", "\"n/a\""], &two),
        ([duration, duration], ["\"5s\"", "\"6s\""], &two),
        // A fraction of a millisecond that no whole number of nanoseconds is.
        ([duration, duration], ["\"1ms\"", "1.0000001"], &two),
        ([duration, duration], ["1.0000001", "1.0000002"], &two),
        // Two kinds in one join, and no declaration: the values that came.
        ([duration, date], ["\"5s\"", "\"5000ms\""], &two),
        ([None, None], [noon, "\"2025-12-01T10:00:00.000Z\""], &two),
        ([Some("str"), Some("str")], ["\"5s\"", "\"5000ms\""], &two),
    ] {
        assert_eq!(
            &keyed(declared, values),
            expected,
            "{declared:?} {values:?}"
        );
    }
}

/// One join has one key: an equality that declares a time has every source
/// read by it, and two kinds leave the values that came.
#[test]
fn every_source_of_a_join_reads_its_key_by_the_kind_that_one_equality_declares() {
    let vpl = |c: &str| {
        format!(
            "event A:\n    id: int\n    at: duration\nevent B:\n    id: int\n\
             event C:\n    id: int\n{c}event D:\n    id: int\n\
             stream J = join(B, D, C, A)\n    \
             .on(B.at == D.at and D.at == C.at and C.at == A.at)\n    .window(10s)\n    \
             .emit(a: A.id, b: B.id, c: C.id)\n"
        )
    };
    // `B` and `D` are linked to no declared field themselves.
    let lines = "@1s A { id: 1, at: \"5s\" }\n@1s B { id: 2, at: \"5000ms\" }\n\
                 @1s D { id: 4, at: 5000 }\n@1s C { id: 3, at: \"5000000us\" }\n";
    assert_eq!(pairs_of(&vpl(""), lines), ["a=1 b=2 c=3"]);
    assert_eq!(pairs_of(&vpl("    at: duration\n"), lines), ["a=1 b=2 c=3"]);
    assert_eq!(
        pairs_of(&vpl("    at: timestamp\n"), lines),
        Vec::<String>::new()
    );
}
