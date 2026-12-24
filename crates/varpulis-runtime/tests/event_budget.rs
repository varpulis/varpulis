//! An input event's budget (ADR-009): each event of a batch has its own, in
//! a run through a batch-safe stream too. The copies of events the engine
//! outputs come off the input event's bytes, and so does the copy a side
//! output takes of a late event. What time or the end of the input closes
//! takes the program's patterns compiled, as an event does.

mod common;

use std::sync::mpsc;
use std::time::Duration;

use chrono::Utc;
use common::Engine;
use varpulis_core::Value;
use varpulis_parser::parse;
use varpulis_runtime::event::Event;
use varpulis_runtime::EvalBudget;

/// `spin(n)` counts its loop's passes: `n` of them, three steps each.
const SPIN: &str = "fn spin(n: int) -> int:\n    var c = 0\n    for i in 0..n:\n        c := c + 1\n    return c\n";

/// An engine loaded with `source`, each input event under `budget`, and what
/// it outputs.
fn engine(source: &str, budget: EvalBudget) -> (Engine, mpsc::Receiver<Event>) {
    let (tx, rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&parse(source).expect("parse")).expect("load");
    engine.set_event_budget(budget);
    (engine, rx)
}

/// The events of type `event_type` an engine output, as their `name` field.
fn output(rx: &mpsc::Receiver<Event>, event_type: &str, name: &str) -> Vec<Value> {
    let mut values = Vec::new();
    while let Ok(event) = rx.try_recv() {
        if &*event.event_type == event_type {
            values.push(event.data.get(name).cloned().unwrap_or(Value::Null));
        }
    }
    values
}

#[test]
fn each_event_of_a_batch_has_its_own_budget_in_a_run_too() {
    // `S` emits `n` events of type `E` tagged with their input event's
    // `tag`; `R`, which reads `E`, is batch-safe, so the events of both
    // input events reach it as one run. Each of R's `.where()` takes about
    // 35 steps.
    let source = format!(
        "event T:\n    n: int\n    tag: int\n\nevent E:\n    i: int\n    tag: int\n\n{SPIN}\nfn many(n: int, tag: int):\n    for i in 0..n:\n        emit E(i: i, tag: tag)\n\nstream S = T\n    .process(many(n, tag))\n\nstream R = E\n    .where(spin(10) > 0)\n    .emit(tag: tag, i: i)\n"
    );
    let (mut engine, out) = engine(&source, EvalBudget::new(1_000, 1 << 20));
    let tagged = |n: i64, tag: i64| Event::new("T").with_field("n", n).with_field("tag", tag);
    engine
        .process_batch(vec![tagged(50, 1), tagged(2, 2)])
        .unwrap();
    let tags = output(&out, "R", "tag");
    let first = tags.iter().filter(|tag| **tag == Value::Int(1)).count();
    let second = tags.iter().filter(|tag| **tag == Value::Int(2)).count();
    // The first input event runs out of steps in R; the second has its own.
    assert!((1..50).contains(&first), "{tags:?}");
    assert_eq!(second, 2, "{tags:?}");
    assert_eq!(engine.loss_counters().calls_cut as usize, 50 - first);
}

#[test]
fn in_a_run_each_event_keeps_its_input_event_past_the_events_an_op_drops() {
    // `S` emits four events of type `E` for each input event; `R`,
    // batch-safe, reads `E` and takes the eight as one run. Its first op
    // drops some of them, and its `.where()` then takes about `3 * n`
    // steps an event, of each input event's 1 000.
    let tagged = |tag: i64, cost: i64| {
        Event::new("T")
            .with_field("tag", tag)
            .with_field("cost", cost)
    };
    let head = format!(
        "event T:\n    tag: int\n    cost: int\n\nevent E:\n    i: int\n    tag: int\n    cost: int\n\n{SPIN}\nfn four(tag: int, cost: int):\n    for i in 0..4:\n        emit E(i: i, tag: tag, cost: cost)\n\nstream S = T\n    .process(four(tag, cost))\n\nstream R = E\n"
    );
    // A `.where()` keeps two events of each input event, about 300 steps
    // each: 600 of each input event's 1 000, where four would take 1 200.
    // A `.select()` keeps the four events of the second input event, about
    // 150 steps each; the first input event is spent on the `.select()`s
    // it cuts.
    for (op, n, batch, kept) in [
        (
            "    .where(i >= 2)\n",
            100,
            vec![tagged(1, 0), tagged(2, 0)],
            vec![Value::Int(1), Value::Int(1), Value::Int(2), Value::Int(2)],
        ),
        (
            "    .select(tag: tag, w: spin(cost))\n",
            50,
            vec![tagged(1, 400), tagged(2, 0)],
            vec![Value::Int(2); 4],
        ),
    ] {
        let source = format!("{head}{op}    .where(spin({n}) > 0)\n    .emit(tag: tag)\n");
        let (mut engine, out) = engine(&source, EvalBudget::new(1_000, 1 << 20));
        engine.process_batch(batch).unwrap();
        assert_eq!(output(&out, "R", "tag"), kept, "{op}");
    }
}

/// `S` emits `n` events of type `E` for each `T`, each with a copy of the
/// `T`'s `s`; `W` reads `E` and holds each of them in a window of an hour.
const EMITS: &str = "event T:\n    n: int\n    s: str\n\nevent E:\n    i: int\n    s: str\n\nfn many(n: int, s: str):\n    for i in 0..n:\n        emit E(i: i, s: s)\n\nstream S = T\n    .process(many(n, s))\n\nstream W = E\n    .window(1h)\n";

/// A `T` with `n` and a string `s` of 1 000 bytes.
fn with_string(n: i64) -> Event {
    Event::new("T")
        .with_field("n", n)
        .with_field("s", "x".repeat(1000))
}

#[test]
fn the_copies_the_engine_outputs_come_off_the_input_events_bytes() {
    // `S` emits `n` events, each with a string of 1 000 bytes, about 1.7 KB
    // with the rest of it. They go out once `W` has taken them, and `W`'s
    // window holds each one: the output takes a copy of each event it is
    // sent. `W` gives nothing within the hour: the output's copies are the
    // only ones.
    let budget = EvalBudget::new(EvalBudget::EVENT_DEFAULT.steps(), 64 << 10);
    let (mut engine, out) = engine(EMITS, budget);
    let held = |engine_out: &mpsc::Receiver<Event>| {
        let (mut events, mut bytes) = (0, 0);
        while let Ok(event) = engine_out.try_recv() {
            events += 1;
            if let Some(Value::Str(s)) = event.data.get("s") {
                bytes += s.len();
            }
        }
        (events, bytes)
    };
    // Four events of `S` and their four copies fit in 64 KiB.
    engine.process(with_string(4)).unwrap();
    assert_eq!(held(&out), (4, 4_000));
    assert_eq!(engine.loss_counters().calls_cut, 0);
    // Thirty events of `S` fit, with their values, about 51 KB, and some
    // of their copies: those past the input event's bytes are not made,
    // and each event left without its copy is not sent, counted in
    // `calls_cut`.
    engine.process(with_string(30)).unwrap();
    let (events, bytes) = held(&out);
    let cut = engine.loss_counters().calls_cut;
    assert!((1..30).contains(&events), "{events} events, {bytes} bytes");
    assert_eq!(events + cut as usize, 30);
}

#[test]
fn the_copy_a_side_output_takes_of_a_late_event_comes_off_its_bytes() {
    // A `T` at 0.5 s comes after the clock reached 2 s, past the stream's
    // second of lateness: the side output takes a copy of it, about 4.7 KB
    // with its string of 4 000 bytes. The window the event at 2 s closes
    // emits an event of about 0.6 KB, which its own input event holds with
    // the output's copy.
    let source = "event T:\n    s: str\n\nstream W = T\n    .watermark(out_of_order: 0s)\n    .allowed_lateness(1s)\n    .window(1s)\n    .aggregate(n: count())\n    .emit(n: n)\n";
    let at = |ms: i64| {
        let time = chrono::DateTime::from_timestamp_millis(1_700_000_000_000 + ms).unwrap();
        Event::new("T").with_timestamp(time)
    };
    for (bytes, sent) in [(64 << 10, 1), (2 << 10, 0)] {
        let budget = EvalBudget::new(EvalBudget::EVENT_DEFAULT.steps(), bytes);
        let (mut engine, out) = engine(source, budget);
        engine.set_late_data_side_output("W", "Late");
        engine.process(at(0)).unwrap();
        engine.process(at(2_000)).unwrap();
        assert_eq!(output(&out, "W", "n"), vec![Value::Int(1)], "{bytes}");
        let late = at(500).with_field("s", "x".repeat(4000));
        engine.process(late).unwrap();
        // Past the input event's 2 KiB, the copy is not made, and counts.
        let side = output(&out, "Late", "s");
        assert_eq!(side, vec![Value::str("x".repeat(4000)); sent], "{bytes}");
        assert_eq!(engine.loss_counters().calls_cut, 1 - sent as u64, "{bytes}");
    }
}

/// Compiling `\w{8}` takes more than an evaluation has: a pattern from a list
/// that the program writes answers, and the same one built of a field is cut.
#[test]
fn a_close_has_the_patterns_of_the_program_compiled() {
    let closes: [fn(&mut varpulis_runtime::Engine); 3] = [
        |engine| engine.flush_watermark_sync().unwrap(),
        |engine| engine.flush_end_of_input_sync().unwrap(),
        |engine| engine.tick_sync_at(Utc::now()).unwrap(),
    ];
    for (i, close) in closes.into_iter().enumerate() {
        let patterns = [
            (r"['b', '\w{8}'][1]", 1),
            (r"'\w{' + to_string(len(s)) + '}'", 0),
        ];
        for (pattern, given) in patterns {
            let source = format!(
                "stream S = T\n    .window(1ms)\n    .aggregate(s: first(s))\n    \
                 .where(regex_match(s, {pattern}))\n    .emit(s: s)\n"
            );
            let mut engine = varpulis_runtime::Engine::new_sync();
            engine.load(&parse(&source).expect("parse")).expect("load");
            // Without a grace no clock moves by itself: the window stays open,
            // however long the event takes to be read.
            let one = vec![Event::new("T").with_field("s", "abcdefgh")];
            assert!(engine.process_batch_sync_collect(one).unwrap().is_empty());
            engine.set_idle_grace(Some(Duration::ZERO));
            std::thread::sleep(Duration::from_millis(5));
            close(&mut engine);
            let sent = engine.take_collected_outputs().len();
            let cut = engine.loss_counters().calls_cut;
            assert_eq!((sent, cut), (given, 1 - given as u64), "{i}: {pattern}");
        }
    }
}
