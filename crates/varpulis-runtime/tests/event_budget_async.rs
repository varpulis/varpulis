//! An input event's budget on the asynchronous path (ADR-009): what it has
//! left goes with its handling across the points where it waits, each
//! engine keeps its own, and each event of a batch has its own, in a run
//! through a batch-safe stream too. A handling dropped where it waits
//! leaves the meter of the handling it runs inside as it found it. The
//! copies of events the engine outputs come off the input event's bytes,
//! and so do the copy a side output takes of a late event and the copy an
//! `.enrich()` passes on. A hot reload keeps the budget.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;

use async_trait::async_trait;
use tokio::sync::{mpsc, Mutex};
use varpulis_core::Value;
use varpulis_parser::parse;
use varpulis_runtime::engine::Engine;
use varpulis_runtime::event::Event;
use varpulis_runtime::sink::{Sink, SinkError};
use varpulis_runtime::EvalBudget;

/// A sink that waits once before it takes each batch: the handling of the
/// input event is suspended there, and another task runs on the thread.
#[derive(Debug)]
struct Waiting;

#[async_trait]
impl Sink for Waiting {
    fn name(&self) -> &str {
        "Waiting"
    }

    async fn send(&self, _event: &Event) -> Result<(), SinkError> {
        tokio::task::yield_now().await;
        Ok(())
    }

    async fn send_batch(&self, _events: &[Arc<Event>]) -> Result<(), SinkError> {
        tokio::task::yield_now().await;
        Ok(())
    }

    async fn flush(&self) -> Result<(), SinkError> {
        Ok(())
    }

    async fn close(&self) -> Result<(), SinkError> {
        Ok(())
    }
}

/// `spin(n)` counts its loop's passes: `n` of them, three steps each.
const SPIN: &str = "fn spin(n: int) -> int:\n    var c = 0\n    for i in 0..n:\n        c := c + 1\n    return c\n";

/// An engine loaded with `source`, its sink `Out` waiting once per batch,
/// each input event under `budget`, and what it outputs.
fn engine(source: &str, budget: EvalBudget) -> (Engine, mpsc::Receiver<Event>) {
    let (tx, rx) = mpsc::channel(4096);
    let mut engine = Engine::new(tx);
    engine.load(&parse(source).expect("parse")).expect("load");
    engine.inject_sink("Out", Arc::new(Waiting) as Arc<dyn Sink>);
    engine.set_event_budget(budget);
    (engine, rx)
}

/// The events of type `event_type` an engine output, as their `name` field.
fn output(rx: &mut mpsc::Receiver<Event>, event_type: &str, name: &str) -> Vec<Value> {
    let mut values = Vec::new();
    while let Ok(event) = rx.try_recv() {
        if &*event.event_type == event_type {
            values.push(event.data.get(name).cloned().unwrap_or(Value::Null));
        }
    }
    values
}

fn t(n: i64) -> Event {
    Event::new("T").with_field("n", n)
}

#[tokio::test(flavor = "current_thread")]
async fn an_input_event_keeps_what_it_spent_across_a_wait_and_each_engine_its_own() {
    // `spin(n)` before the sink and after it: about 300 steps each for
    // n = 100, about 600 each for n = 200, of the input event's 1 000.
    let source = format!(
        "connector Out = console()\n\nevent T:\n    n: int\n\n{SPIN}\nstream S = T\n    .where(spin(n) > 0)\n    .to(Out)\n    .where(spin(n) > 0)\n    .emit(v: n)\n"
    );
    let budget = EvalBudget::new(1_000, 1 << 20);
    let (mut first, mut first_out) = engine(&source, budget);
    let (mut second, mut second_out) = engine(&source, budget);
    assert_eq!(first.event_budget(), budget);

    // Alone, n = 100 passes and n = 200 is cut after the sink.
    first.process(t(100)).await.unwrap();
    assert_eq!(output(&mut first_out, "S", "v"), vec![Value::Int(100)]);
    first.process(t(200)).await.unwrap();
    assert!(output(&mut first_out, "S", "v").is_empty());
    assert_eq!(first.loss_counters().calls_cut, 1);

    // On one thread, each suspended at its sink while the other runs: each
    // goes on with what its own input event has left.
    let (a, b) = tokio::join!(first.process(t(200)), second.process(t(100)));
    a.unwrap();
    b.unwrap();
    assert!(output(&mut first_out, "S", "v").is_empty());
    assert_eq!(first.loss_counters().calls_cut, 2);
    assert_eq!(output(&mut second_out, "S", "v"), vec![Value::Int(100)]);
    assert_eq!(second.loss_counters().calls_cut, 0);
}

/// Poll `future` once.
async fn poll_once<F: Future + ?Sized>(future: &mut Pin<Box<F>>) -> Poll<F::Output> {
    std::future::poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
}

#[tokio::test(flavor = "current_thread")]
async fn an_engine_resumed_while_another_waits_goes_on_with_its_own_input_events_budget() {
    // About 600 steps before the sink and 600 after it for n = 200, of the
    // input event's 1 000; about 300 and 300 for n = 100.
    let source = format!(
        "connector Out = console()\n\nevent T:\n    n: int\n\n{SPIN}\nstream S = T\n    .where(spin(n) > 0)\n    .to(Out)\n    .where(spin(n) > 0)\n    .emit(v: n)\n"
    );
    let budget = EvalBudget::new(1_000, 1 << 20);
    let (mut first, mut first_out) = engine(&source, budget);
    let (mut second, mut second_out) = engine(&source, budget);
    // Each engine's handling waits at its sink, the first's suspended
    // before the second's starts; the first then resumes and ends while
    // the second still waits.
    {
        let mut a = Box::pin(first.process(t(200)));
        let mut b = Box::pin(second.process(t(100)));
        assert!(poll_once(&mut a).await.is_pending());
        assert!(poll_once(&mut b).await.is_pending());
        a.await.unwrap();
        b.await.unwrap();
    }
    // The first input event has 400 steps left after its sink: its second
    // `.where()` is cut. The second's has 700, and passes.
    assert!(output(&mut first_out, "S", "v").is_empty());
    assert_eq!(first.loss_counters().calls_cut, 1);
    assert_eq!(output(&mut second_out, "S", "v"), vec![Value::Int(100)]);
    assert_eq!(second.loss_counters().calls_cut, 0);
}

#[tokio::test(flavor = "current_thread")]
async fn each_event_of_a_batch_has_its_own_budget_in_a_run_too() {
    // `S` emits `n` events of type `E` tagged with their input event's
    // `tag`; `R`, which reads `E`, is batch-safe, so the events of both
    // input events reach it as one run. Each of R's `.where()` takes about
    // 35 steps.
    let source = format!(
        "event T:\n    n: int\n    tag: int\n\nevent E:\n    i: int\n    tag: int\n\n{SPIN}\nfn many(n: int, tag: int):\n    for i in 0..n:\n        emit E(i: i, tag: tag)\n\nstream S = T\n    .process(many(n, tag))\n\nstream R = E\n    .where(spin(10) > 0)\n    .emit(tag: tag, i: i)\n"
    );
    let (mut engine, mut out) = engine(&source, EvalBudget::new(1_000, 1 << 20));
    let tagged = |n: i64, tag: i64| Event::new("T").with_field("n", n).with_field("tag", tag);
    engine
        .process_batch(vec![tagged(50, 1), tagged(2, 2)])
        .await
        .unwrap();
    let tags = output(&mut out, "R", "tag");
    let first = tags.iter().filter(|tag| **tag == Value::Int(1)).count();
    let second = tags.iter().filter(|tag| **tag == Value::Int(2)).count();
    // The first input event runs out of steps in R; the second has its own.
    assert!((1..50).contains(&first), "{tags:?}");
    assert_eq!(second, 2, "{tags:?}");
    assert_eq!(engine.loss_counters().calls_cut as usize, 50 - first);
}

#[tokio::test(flavor = "current_thread")]
async fn in_a_run_each_event_keeps_its_input_event_past_the_events_an_op_drops() {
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
        let (mut engine, mut out) = engine(&source, EvalBudget::new(1_000, 1 << 20));
        engine.process_batch(batch).await.unwrap();
        assert_eq!(output(&mut out, "R", "tag"), kept, "{op}");
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_hot_reload_keeps_the_event_budget() {
    let source = format!(
        "event T:\n    n: int\n\n{SPIN}\nstream S = T\n    .where(spin(n) > 0)\n    .emit(v: n)\n"
    );
    let (mut engine, mut out) = engine(&source, EvalBudget::new(500, 1 << 20));
    engine
        .reload(&parse(&source.replace("> 0", ">= 0")).expect("parse"))
        .expect("reload");
    assert_eq!(engine.event_budget(), EvalBudget::new(500, 1 << 20));
    // About 600 steps: past the input event's 500.
    engine.process(t(200)).await.unwrap();
    assert!(output(&mut out, "S", "v").is_empty());
    engine.process(t(100)).await.unwrap();
    assert_eq!(output(&mut out, "S", "v"), vec![Value::Int(100)]);
}

/// A sink that hands each batch to another engine, as a `U`: it waits for
/// that engine to be done, or, when `gives_up`, drops its handling at the
/// first point where it waits, as a timeout or a `select!` does.
struct Forward {
    other: Mutex<Engine>,
    gives_up: bool,
}

impl std::fmt::Debug for Forward {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Forward")
    }
}

#[async_trait]
impl Sink for Forward {
    fn name(&self) -> &str {
        "Forward"
    }

    async fn send(&self, _event: &Event) -> Result<(), SinkError> {
        self.send_batch(&[]).await
    }

    async fn send_batch(&self, _events: &[Arc<Event>]) -> Result<(), SinkError> {
        let mut other = self.other.lock().await;
        let batch = vec![Event::new("U").with_field("n", 1i64)];
        if self.gives_up {
            tokio::select! {
                biased;
                _ = other.process_batch(batch) => {}
                () = std::future::ready(()) => {}
            }
        } else {
            other.process_batch(batch).await.unwrap();
        }
        Ok(())
    }

    async fn flush(&self) -> Result<(), SinkError> {
        Ok(())
    }

    async fn close(&self) -> Result<(), SinkError> {
        Ok(())
    }
}

/// Engine `A` takes about 600 steps before its sink and 600 after it, of
/// an input event's 1 000. Its sink hands a `U` to engine `B`, whose stream
/// is not batch-safe (a `.process()`), and whose own sink waits. What `A`
/// output, and the cuts it counted.
async fn handled_inside_a_sink(gives_up: bool) -> (Vec<Value>, u64) {
    let (b_tx, _b_rx) = mpsc::channel(4096);
    let mut b = Engine::new(b_tx);
    b.load(
        &parse(
            "connector Out = console()\n\nevent U:\n    n: int\n\nevent V:\n    n: int\n\nfn one(n: int):\n    emit V(n: n)\n\nstream X = U\n    .process(one(n))\n    .to(Out)\n",
        )
        .expect("parse"),
    )
    .expect("load");
    b.inject_sink("Out", Arc::new(Waiting) as Arc<dyn Sink>);

    let source = format!(
        "connector Out = console()\n\nevent T:\n    n: int\n\n{SPIN}\nstream S = T\n    .where(spin(n) > 0)\n    .to(Out)\n    .where(spin(n) > 0)\n    .emit(v: n)\n"
    );
    let (a_tx, mut a_out) = mpsc::channel(4096);
    let mut a = Engine::new(a_tx);
    a.load(&parse(&source).expect("parse")).expect("load");
    let forward = Forward {
        other: Mutex::new(b),
        gives_up,
    };
    a.inject_sink("Out", Arc::new(forward) as Arc<dyn Sink>);
    a.set_event_budget(EvalBudget::new(1_000, 1 << 20));
    a.process(t(200)).await.unwrap();
    (output(&mut a_out, "S", "v"), a.loss_counters().calls_cut)
}

#[tokio::test(flavor = "current_thread")]
async fn another_engines_handling_run_inside_a_sink_leaves_the_input_events_budget() {
    // `B` runs to its end inside `A`'s sink: `A`'s second `.where()` goes
    // past what its input event has left, and is cut.
    assert_eq!(handled_inside_a_sink(false).await, (vec![], 1));
}

#[tokio::test(flavor = "current_thread")]
async fn another_engines_handling_dropped_inside_a_sink_leaves_the_input_events_budget() {
    // `B`'s handling is dropped where its sink waits: `A`'s input event
    // goes on with what it has left, and its second `.where()` is cut.
    assert_eq!(handled_inside_a_sink(true).await, (vec![], 1));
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

#[tokio::test(flavor = "current_thread")]
async fn the_copies_the_engine_outputs_come_off_the_input_events_bytes() {
    // `S` emits `n` events, each with a string of 1 000 bytes, about 1.7 KB
    // with the rest of it. They go out once `W` has taken them, and `W`'s
    // window holds each one: the channel takes a copy of each event it is
    // sent. `W` gives nothing within the hour: the output's copies are the
    // only ones.
    let budget = EvalBudget::new(EvalBudget::EVENT_DEFAULT.steps(), 64 << 10);
    let (mut engine, mut out) = engine(EMITS, budget);
    let held = |engine_out: &mut mpsc::Receiver<Event>| {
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
    engine.process(with_string(4)).await.unwrap();
    assert_eq!(held(&mut out), (4, 4_000));
    assert_eq!(engine.loss_counters().calls_cut, 0);
    // Thirty events of `S` fit, with their values, about 51 KB, and some
    // of their copies: those past the input event's bytes are not made,
    // and each event left without its copy is not sent, counted in
    // `calls_cut`.
    engine.process(with_string(30)).await.unwrap();
    let (events, bytes) = held(&mut out);
    let cut = engine.loss_counters().calls_cut;
    assert!((1..30).contains(&events), "{events} events, {bytes} bytes");
    assert_eq!(events + cut as usize, 30);
}

#[tokio::test(flavor = "current_thread")]
async fn the_copy_a_side_output_takes_of_a_late_event_comes_off_its_bytes() {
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
        let (mut engine, mut out) = engine(source, budget);
        engine.set_late_data_side_output("W", "Late");
        engine.process(at(0)).await.unwrap();
        engine.process(at(2_000)).await.unwrap();
        assert_eq!(output(&mut out, "W", "n"), vec![Value::Int(1)], "{bytes}");
        let late = at(500).with_field("s", "x".repeat(4000));
        engine.process(late).await.unwrap();
        // Past the input event's 2 KiB, the copy is not made, and counts.
        let side = output(&mut out, "Late", "s");
        assert_eq!(side, vec![Value::str("x".repeat(4000)); sent], "{bytes}");
        assert_eq!(engine.loss_counters().calls_cut, 1 - sent as u64, "{bytes}");
    }
}

#[tokio::test(flavor = "current_thread")]
async fn the_copy_an_enrich_passes_on_comes_off_the_input_events_bytes() {
    // Nothing listens there: each lookup fails, and the `.enrich()` passes
    // on a copy of the event with its fallback, about 4.7 KB with the
    // event's string of 4 000 bytes. The event the `.emit()` makes of it,
    // with the output's copy, takes about 1.2 KB.
    let source = "connector Api = http(url: \"http://127.0.0.1:9\")\n\nevent T:\n    n: int\n    s: str\n\nstream S = T\n    .enrich(Api, key: n, fields: [name], timeout: 1s, fallback: \"none\")\n    .emit(name: name)\n";
    for (bytes, sent) in [(64 << 10, 1), (2 << 10, 0)] {
        let budget = EvalBudget::new(EvalBudget::EVENT_DEFAULT.steps(), bytes);
        let (mut engine, mut out) = engine(source, budget);
        let event = Event::new("T")
            .with_field("n", 1)
            .with_field("s", "x".repeat(4000));
        engine.process(event).await.unwrap();
        // Past the input event's 2 KiB, the copy is not made, and counts.
        let names = output(&mut out, "S", "name");
        assert_eq!(names, vec![Value::str("none"); sent], "{bytes}");
        assert_eq!(engine.loss_counters().calls_cut, 1 - sent as u64, "{bytes}");
    }
}
