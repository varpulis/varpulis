//! A statement of a function body that decides on a value it lacks counts
//! in `statements_without_value` on the stream whose operator called the
//! function, whatever that operator is. Each program runs through
//! `Engine::process`, through `Engine::process_batch` and through
//! `Engine::process_batch_sync_collect`, which runs no `.enrich()`. The
//! counter is read by its name through `LossCounters::iter`, the kinds of
//! loss a host reports.

use tokio::sync::mpsc;
use varpulis_core::Value;
use varpulis_parser::parse;
use varpulis_runtime::engine::Engine;
use varpulis_runtime::event::Event;
use varpulis_runtime::LossCounters;

/// `kept(k)` keeps its `c`: `k / 0` has no value. It gives 1, and counts one
/// statement each call.
const KEPT: &str = "fn kept(k: int) -> int:\n    var c = 1\n    c := k / 0\n    return c\n\n";

const TYPES: &str = "event X:\n    k: int\n\nevent Y:\n    k: int\n\n";

fn x(k: i64) -> Event {
    Event::new("X").with_field("k", Value::Int(k))
}

fn y(k: i64) -> Event {
    Event::new("Y").with_field("k", Value::Int(k))
}

/// The statements without a value `losses` counts, as `LossCounters::iter`
/// gives them: `None` when it gives no such kind.
fn statements(losses: &LossCounters) -> Option<u64> {
    losses
        .iter()
        .find(|(kind, _)| *kind == "statements_without_value")
        .map(|(_, n)| n)
}

/// The statements without a value `code` counts over `events`, and the
/// events it emits, through `Engine::process`.
async fn by_process(code: &str, events: &[Event]) -> (Option<u64>, usize) {
    let program = parse(code).unwrap_or_else(|e| panic!("{e}\n{code}"));
    let (tx, mut rx) = mpsc::channel(4096);
    let mut engine = Engine::new(tx);
    engine
        .load(&program)
        .unwrap_or_else(|e| panic!("{e}\n{code}"));
    for event in events {
        engine.process(event.clone()).await.unwrap();
    }
    let mut emitted = 0;
    while rx.try_recv().is_ok() {
        emitted += 1;
    }
    (statements(&engine.loss_counters()), emitted)
}

/// The same through `Engine::process_batch`, all the events in one batch.
async fn by_async_batch(code: &str, events: &[Event]) -> (Option<u64>, usize) {
    let program = parse(code).unwrap_or_else(|e| panic!("{e}\n{code}"));
    let (tx, mut rx) = mpsc::channel(4096);
    let mut engine = Engine::new(tx);
    engine
        .load(&program)
        .unwrap_or_else(|e| panic!("{e}\n{code}"));
    engine.process_batch(events.to_vec()).await.unwrap();
    let mut emitted = 0;
    while rx.try_recv().is_ok() {
        emitted += 1;
    }
    (statements(&engine.loss_counters()), emitted)
}

/// The same through `Engine::process_batch_sync_collect`, one event at a
/// time.
fn by_batch(code: &str, events: &[Event]) -> (Option<u64>, usize) {
    let program = parse(code).unwrap_or_else(|e| panic!("{e}\n{code}"));
    let mut engine = Engine::new_sync();
    engine
        .load(&program)
        .unwrap_or_else(|e| panic!("{e}\n{code}"));
    let mut emitted = 0;
    for event in events {
        emitted += engine
            .process_batch_sync_collect(vec![event.clone()])
            .unwrap()
            .len();
    }
    (statements(&engine.loss_counters()), emitted)
}

/// Each operator that evaluates an expression, calling `kept(k)` once per
/// event it reads: with the statements the stream counts and the events
/// emitted, for two `X` or for an `X` and a `Y`, on each of the three paths.
#[tokio::test]
async fn a_statement_without_a_value_counts_whatever_operator_called_its_function() {
    let two_x = [x(1), x(2)];
    let x_then_y = [x(1), y(1)];
    let cases = [
        (
            "where",
            "stream S = X\n    .where(kept(k) == 1)\n    .emit(k: k)\n".to_string(),
            &two_x,
            (2, 2),
        ),
        (
            "select",
            "stream S = X\n    .select(k: k, n: kept(k))\n    .emit(n: n)\n".to_string(),
            &two_x,
            (2, 2),
        ),
        (
            "emit",
            "stream S = X\n    .emit(n: kept(k))\n".to_string(),
            &two_x,
            (2, 2),
        ),
        (
            "aggregate",
            "stream S = X\n    .window(1)\n    .aggregate(n: max(kept(k)))\n    .emit(n: n)\n"
                .to_string(),
            &two_x,
            (2, 2),
        ),
        (
            "aggregate by key",
            "stream S = X\n    .partition_by(k)\n    .window(1)\n    .aggregate(n: max(kept(k)))\n    \
             .emit(n: n)\n"
                .to_string(),
            &two_x,
            (2, 2),
        ),
        (
            "having",
            "stream S = X\n    .window(1)\n    .aggregate(k: last(k), n: count())\n    \
             .having(kept(k) == 1)\n    .emit(n: n)\n"
                .to_string(),
            &two_x,
            (2, 2),
        ),
        (
            "step condition",
            "stream S = X as a\n    -> Y where kept(k) == 1 as b\n    .within(1m)\n    \
             .emit(k: b.k)\n"
                .to_string(),
            &x_then_y,
            (1, 1),
        ),
        (
            "pattern",
            "stream S = X\n    .pattern(p: events => kept(len(events)) == 1)\n    .emit(k: k)\n"
                .to_string(),
            &two_x,
            (2, 2),
        ),
        (
            "process",
            "fn pr(k: int):\n    var c = 1\n    c := k / 0\n    emit Out(n: c)\n\n\
             stream S = X\n    .process(pr(k))\n"
                .to_string(),
            &two_x,
            (2, 2),
        ),
        (
            "merge",
            "stream S = merge(\n    stream Xs = X .where(kept(k) == 1),\n    stream Ys = Y\n)\n    \
             .emit(k: k)\n"
                .to_string(),
            &x_then_y,
            (1, 2),
        ),
        // Two `X` in a row: `Engine::process_batch` reads them as one run.
        (
            "merge, a run of two",
            "stream S = merge(\n    stream Xs = X .where(kept(k) == 1),\n    stream Ys = Y\n)\n    \
             .emit(k: k)\n"
                .to_string(),
            &two_x,
            (2, 2),
        ),
        // The step re-reads the `.where()` of the stream it names, which
        // that stream counts: once in all. `Big` emits nothing of its own.
        (
            "inherited condition",
            "stream Big = X\n    .where(kept(k) == 1)\n\nstream S = Big as a\n    -> Y as b\n    \
             .within(1m)\n    .emit(k: b.k)\n"
                .to_string(),
            &x_then_y,
            (1, 1),
        ),
        // `twice` calls `kept` twice, and keeps its own `d`: three a call.
        (
            "nested call",
            "fn twice(k: int) -> int:\n    var d = kept(k) + kept(k)\n    d := k / 0\n    return d\n\n\
             stream S = X\n    .emit(n: twice(k))\n"
                .to_string(),
            &two_x,
            (6, 2),
        ),
    ];
    let mut wrong = Vec::new();
    for (op, body, events, (count, emitted)) in cases {
        let code = format!("{TYPES}{KEPT}{body}");
        let processed = by_process(&code, events).await;
        let in_one_batch = by_async_batch(&code, events).await;
        let batched = by_batch(&code, events);
        let expected = (Some(count), emitted);
        if processed != expected || in_one_batch != expected || batched != expected {
            wrong.push(format!(
                "{op}: (statements, emitted) {processed:?} by process, {in_one_batch:?} by \
                 process_batch, {batched:?} by the sync batch, expected {expected:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// An `.enrich()` key counts the statements of the function it calls,
/// around its own evaluation: once for the one `X`. The lookup goes to an
/// address where nothing listens, and the fallback passes the event on.
#[tokio::test]
async fn a_statement_without_a_value_counts_in_an_enrich_key() {
    let key = format!(
        "{TYPES}{KEPT}connector Api = http(url: \"http://127.0.0.1:9\")\n\n\
         stream S = X\n    .enrich(Api, key: kept(k), fields: [name], timeout: 1s, fallback: \"none\")\n    \
         .emit(k: k)\n"
    );
    assert_eq!(by_process(&key, &[x(1)]).await, (Some(1), 1), "key");
}
