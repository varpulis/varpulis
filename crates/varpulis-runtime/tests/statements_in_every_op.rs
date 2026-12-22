//! A statement of a function body that decides on a value it lacks counts
//! in `statements_without_value` on the stream whose operator called the
//! function, whatever that operator is. Each program takes its events one at
//! a time, and in one batch. The counter is read by its name through
//! `LossCounters::iter`, the kinds of loss a host reports.

use varpulis_core::Value;
use varpulis_parser::parse;
use varpulis_runtime::engine::Engine;
use varpulis_runtime::event::Event;
use varpulis_runtime::{EvalBudget, LossCounters};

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

/// The losses `code` counts over `events`, and the number of events it
/// emits, each evaluation within `budget`, `events` fed `size` at a time.
fn fed(code: &str, events: &[Event], budget: EvalBudget, size: usize) -> (LossCounters, usize) {
    let program = parse(code).unwrap_or_else(|e| panic!("{e}\n{code}"));
    let mut engine = Engine::new_sync();
    engine.set_eval_budget(budget);
    engine
        .load(&program)
        .unwrap_or_else(|e| panic!("{e}\n{code}"));
    let mut emitted = 0;
    for batch in events.chunks(size) {
        emitted += engine
            .process_batch_sync_collect(batch.to_vec())
            .unwrap()
            .len();
    }
    (engine.loss_counters(), emitted)
}

/// The statements without a value `code` counts over `events`, and the
/// number of events it emits, one event at a time.
fn by_event(code: &str, events: &[Event]) -> (Option<u64>, usize) {
    let (losses, emitted) = fed(code, events, EvalBudget::DEFAULT, 1);
    (statements(&losses), emitted)
}

/// The same, all the events in one batch.
fn by_batch(code: &str, events: &[Event]) -> (Option<u64>, usize) {
    let (losses, emitted) = fed(code, events, EvalBudget::DEFAULT, events.len());
    (statements(&losses), emitted)
}

/// Each operator that evaluates an expression, calling `kept(k)` once per
/// event it reads: with the statements the stream counts and the events
/// emitted, for two `X` or for an `X` and a `Y`, one event at a time
/// and in one batch.
#[test]
fn a_statement_without_a_value_counts_whatever_operator_called_its_function() {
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
        // Two `X` in a row: a batch reads them as one run.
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
        let each = by_event(&code, events);
        let batched = by_batch(&code, events);
        let expected = (Some(count), emitted);
        if each != expected || batched != expected {
            wrong.push(format!(
                "{op}: (statements, emitted) {each:?} by event, {batched:?} by batch, \
                 expected {expected:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// A statement whose evaluation was cut counts in `calls_cut` alone: `spin`
/// never ends within 1 000 steps, so the `:=` and the `var` whose value
/// calls it are cut, count nothing here, and each event counts once in
/// `calls_cut`.
#[test]
fn a_statement_whose_evaluation_was_cut_counts_in_calls_cut_alone() {
    let code = format!(
        "{TYPES}fn spin(n: int) -> int:\n    var i = 0\n    while true:\n        i := i + 1\n    return i\n\n\
         fn g(k: int) -> int:\n    var c = 0\n    c := spin(k)\n    var d = spin(k)\n    return c\n\n\
         stream S = X\n    .emit(r: g(k))\n"
    );
    let events = [x(1), x(2)];
    let budget = EvalBudget::new(1_000, EvalBudget::DEFAULT.bytes());
    for size in [1, 2] {
        let (losses, _) = fed(&code, &events, budget, size);
        assert_eq!(losses.calls_cut, 2, "{size} at a time: {losses:?}");
        assert_eq!(statements(&losses), Some(0), "{size} at a time: {losses:?}");
    }
}
