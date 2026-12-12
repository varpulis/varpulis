//! An input event's budget on the asynchronous path (ADR-009): what it has
//! left goes with its handling across the points where it waits, each
//! engine keeps its own, and each event of a batch has its own, in a run
//! through a batch-safe stream too. A hot reload keeps the budget.

use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::mpsc;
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

#[tokio::test(flavor = "current_thread")]
async fn each_event_of_a_batch_has_its_own_budget_in_a_run_too() {
    // `S` emits `n` events tagged with their input event's `tag`; `R`, which
    // reads them, is batch-safe, so the events of both input events reach
    // it as one run. Each of R's `.where()` takes about 35 steps.
    let source = format!(
        "event T:\n    n: int\n    tag: int\n\nevent E:\n    i: int\n    tag: int\n\n{SPIN}\nfn many(n: int, tag: int):\n    for i in 0..n:\n        emit E(i: i, tag: tag)\n\nstream S = T\n    .process(many(n, tag))\n\nstream R = S\n    .where(spin(10) > 0)\n    .emit(tag: tag, i: i)\n"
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
    // `S` emits four events for each input event; `R`, batch-safe, takes the
    // eight as one run. Its first op drops some of them, and its `.where()`
    // then takes about `3 * n` steps an event, of each input event's 1 000.
    let tagged = |tag: i64, cost: i64| {
        Event::new("T")
            .with_field("tag", tag)
            .with_field("cost", cost)
    };
    let head = format!(
        "event T:\n    tag: int\n    cost: int\n\nevent E:\n    i: int\n    tag: int\n    cost: int\n\n{SPIN}\nfn four(tag: int, cost: int):\n    for i in 0..4:\n        emit E(i: i, tag: tag, cost: cost)\n\nstream S = T\n    .process(four(tag, cost))\n\nstream R = S\n"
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
