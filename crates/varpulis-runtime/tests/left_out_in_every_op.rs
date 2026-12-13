//! A value left out counts in `values_left_out` on the stream that left it
//! out, whatever operator evaluated it: a key a map literal leaves out, in
//! each operator that evaluates an expression, a forecast's time past the
//! integers, and an aggregate field that combines one past the floats.
//! Each program runs through `Engine::process` and through
//! `Engine::process_batch_sync_collect`, which runs no `.enrich()`.

use chrono::{DateTime, Utc};
use tokio::sync::mpsc;
use varpulis_core::Value;
use varpulis_parser::parse;
use varpulis_runtime::engine::Engine;
use varpulis_runtime::event::Event;

/// A map literal whose first key has no value: its `len` is 1.
const MAP: &str = r#"len({"gone": missing, "kept": k})"#;

const TYPES: &str = "event X:\n    k: int\n\nevent Y:\n    k: int\n\n";

fn x(k: i64) -> Event {
    Event::new("X").with_field("k", Value::Int(k))
}

fn y(k: i64) -> Event {
    Event::new("Y").with_field("k", Value::Int(k))
}

/// The values `code` leaves out over `events`, and the events it emits,
/// through `Engine::process`.
async fn by_process(code: &str, events: &[Event]) -> (u64, Vec<Event>) {
    let program = parse(code).unwrap_or_else(|e| panic!("{e}\n{code}"));
    let (tx, mut rx) = mpsc::channel(4096);
    let mut engine = Engine::new(tx);
    engine
        .load(&program)
        .unwrap_or_else(|e| panic!("{e}\n{code}"));
    for event in events {
        engine.process(event.clone()).await.unwrap();
    }
    let mut emitted = Vec::new();
    while let Ok(event) = rx.try_recv() {
        emitted.push(event);
    }
    (engine.loss_counters().values_left_out, emitted)
}

/// The same through `Engine::process_batch_sync_collect`, one event at a
/// time.
fn by_batch(code: &str, events: &[Event]) -> (u64, Vec<Event>) {
    let program = parse(code).unwrap_or_else(|e| panic!("{e}\n{code}"));
    let mut engine = Engine::new_sync();
    engine
        .load(&program)
        .unwrap_or_else(|e| panic!("{e}\n{code}"));
    let mut emitted = Vec::new();
    for event in events {
        emitted.extend(
            engine
                .process_batch_sync_collect(vec![event.clone()])
                .unwrap(),
        );
    }
    (engine.loss_counters().values_left_out, emitted)
}

/// The values left out and the number of events emitted.
fn counts((left_out, emitted): (u64, Vec<Event>)) -> (u64, usize) {
    (left_out, emitted.len())
}

/// Each operator that evaluates an expression, on a map literal whose
/// first key has no value, `{"gone": missing, "kept": k}`: the literal
/// leaves that key out each time it is evaluated. With the values the
/// stream counts as left out and the events emitted, for two `X` or for an
/// `X` and a `Y`.
#[tokio::test]
async fn a_key_a_map_literal_leaves_out_counts_whatever_operator_evaluated_it() {
    let two_x = [x(1), x(2)];
    let x_then_y = [x(1), y(1)];
    let cases = [
        (
            "where",
            format!("stream S = X\n    .where({MAP} == 1)\n    .emit(k: k)\n"),
            &two_x,
            (2, 2),
        ),
        (
            "select",
            format!("stream S = X\n    .select(k: k, n: {MAP})\n    .emit(n: n)\n"),
            &two_x,
            (2, 2),
        ),
        (
            "emit",
            format!("stream S = X\n    .emit(n: {MAP})\n"),
            &two_x,
            (2, 2),
        ),
        (
            "aggregate",
            format!("stream S = X\n    .window(1)\n    .aggregate(n: max({MAP}))\n    .emit(n: n)\n"),
            &two_x,
            (2, 2),
        ),
        (
            "aggregate by key",
            format!(
                "stream S = X\n    .partition_by(k)\n    .window(1)\n    .aggregate(n: max({MAP}))\n    \
                 .emit(n: n)\n"
            ),
            &two_x,
            (2, 2),
        ),
        (
            "having",
            format!(
                "stream S = X\n    .window(1)\n    .aggregate(k: last(k), n: count())\n    \
                 .having({MAP} == 1)\n    .emit(n: n)\n"
            ),
            &two_x,
            (2, 2),
        ),
        (
            "step condition",
            format!(
                "stream S = X as a\n    -> Y where {MAP} == 1 as b\n    .within(1m)\n    \
                 .emit(k: b.k)\n"
            ),
            &x_then_y,
            (1, 1),
        ),
        (
            "pattern",
            "stream S = X\n    .pattern(p: events => len({\"gone\": missing, \"kept\": len(events)}) == 1)\n    \
             .emit(k: k)\n"
                .to_string(),
            &two_x,
            (2, 2),
        ),
        (
            "print",
            format!("stream S = X\n    .print({MAP})\n    .emit(k: k)\n"),
            &two_x,
            (2, 2),
        ),
        (
            "process",
            format!("fn pr(k: int):\n    emit Out(n: {MAP})\n\nstream S = X\n    .process(pr(k))\n"),
            &two_x,
            (2, 2),
        ),
        (
            "merge",
            format!(
                "stream S = merge(\n    stream Xs = X .where({MAP} == 1),\n    stream Ys = Y\n)\n    \
                 .emit(k: k)\n"
            ),
            &x_then_y,
            (1, 2),
        ),
        // The step re-reads the `.where()` of the stream it names, which
        // that stream counts: once in all. `Big` emits nothing of its own.
        (
            "inherited condition",
            format!(
                "stream Big = X\n    .where({MAP} == 1)\n\nstream S = Big as a\n    -> Y as b\n    \
                 .within(1m)\n    .emit(k: b.k)\n"
            ),
            &x_then_y,
            (1, 1),
        ),
    ];
    let mut wrong = Vec::new();
    for (op, body, events, expected) in cases {
        let code = format!("{TYPES}{body}");
        let processed = counts(by_process(&code, events).await);
        let batched = counts(by_batch(&code, events));
        if processed != expected || batched != expected {
            wrong.push(format!(
                "{op}: (left out, emitted) {processed:?} by process, {batched:?} by batch, \
                 expected {expected:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// An `.enrich()` key: the lookup goes to an address where nothing listens,
/// and the fallback passes the event on.
#[tokio::test]
async fn a_key_a_map_literal_leaves_out_in_an_enrich_key_counts() {
    let code = format!(
        "{TYPES}connector Api = http(url: \"http://127.0.0.1:9\")\n\nstream S = X\n    \
         .enrich(Api, key: {MAP}, fields: [name], timeout: 1s, fallback: \"none\")\n    \
         .emit(k: k)\n"
    );
    assert_eq!(counts(by_process(&code, &[x(1)]).await), (1, 1));
}

/// A forecast whose expected wait is past the 64-bit integers has no
/// `forecast_time`: the forecast leaves it out and counts it, and so does
/// the `.emit()` that reads it. The events come about 150 years apart; the
/// first forecast waits 0, the three after it wait past the integers, and
/// the match of the first user's pattern carries no forecast.
#[tokio::test]
async fn a_forecast_time_past_the_integers_counts_where_it_is_left_out() {
    let code = "event Login:\n    user_id: str\n\nevent PasswordChange:\n    user_id: str\n\n\
                event Transaction:\n    user_id: str\n    amount: float\n\n\
                stream P = Login as login\n    \
                -> PasswordChange where user_id == login.user_id as pwd\n    \
                -> Transaction where user_id == login.user_id as tx\n    \
                .within(100000d)\n    \
                .forecast(confidence: 0.0, horizon: 1d, warmup: 1)\n    \
                .emit(p: forecast_probability, t: forecast_time)\n";
    let at = |ms: i64| DateTime::<Utc>::from_timestamp_millis(ms).unwrap();
    let user = |ty: &str, id: &str, ms: i64| {
        Event::new_at(ty, at(ms)).with_field("user_id", Value::str(id))
    };
    let events = [
        user("Login", "u1", 0),
        user("PasswordChange", "u1", 4_730_000_000_000),
        user("Transaction", "u1", 4_730_000_000_001).with_field("amount", Value::Float(1.0)),
        user("Login", "u2", 4_730_000_000_002),
        user("PasswordChange", "u2", 4_730_000_000_003),
    ];
    let expected = (3 * 2 + 2, 5);
    assert_eq!(
        counts(by_process(code, &events).await),
        expected,
        "by process"
    );
    assert_eq!(counts(by_batch(code, &events)), expected, "by batch");
}

/// An aggregate field that combines aggregates, `1.0 / sum(x)`, has no
/// value when the sum is past the floats. Over 40 readings of 1e308, alone
/// and by key, the window leaves `r` and `s` out of its result and counts
/// each, and the `.emit()` that reads them leaves each out and counts it.
#[tokio::test]
async fn an_aggregate_field_past_the_floats_is_left_out_and_counted() {
    let readings: Vec<Event> = (0..40)
        .map(|_| {
            Event::new("R")
                .with_field("k", Value::Int(1))
                .with_field("x", Value::Float(1e308))
        })
        .collect();
    for partition in ["", "    .partition_by(k)\n"] {
        let code = format!(
            "event R:\n    k: int\n    x: float\n\nstream S = R\n{partition}    .window(40)\n    \
             .aggregate(r: 1.0 / sum(x), s: sum(x), n: count())\n    .emit(r: r, s: s, n: n)\n"
        );
        for (path, (left_out, emitted)) in [
            ("by process", by_process(&code, &readings).await),
            ("by batch", by_batch(&code, &readings)),
        ] {
            assert_eq!(emitted.len(), 1, "{partition:?} {path}: {emitted:?}");
            let result = &emitted[0];
            assert_eq!(
                result.get("n"),
                Some(&Value::Int(40)),
                "{partition:?} {path}"
            );
            assert!(
                result.get("r").is_none() && result.get("s").is_none(),
                "{partition:?} {path}: {result:?}"
            );
            assert_eq!(left_out, 4, "{partition:?} {path}");
        }
    }
}

/// A step reads its comparison with `a.k` before the map, which reads the
/// X (`a.k`), through `Engine::process` and the batch path: a Y below every
/// run's bound leaves nothing out, with seven runs waiting and with eight,
/// where the predicate index files them.
#[tokio::test]
async fn a_step_condition_reads_its_comparison_first_with_seven_runs_and_eight() {
    let code = format!(
        "{TYPES}stream S = X as a\n    \
         -> Y where len({{\"gone\": missing, \"kept\": a.k}}) == 1 and k > a.k as b\n    \
         .within(1m)\n    .emit(k: b.k)\n"
    );
    let mut counts = Vec::new();
    for runs in [7, 8] {
        let mut events: Vec<Event> = (0..runs).map(|_| x(100)).collect();
        events.push(y(1));
        counts.push((
            runs,
            by_process(&code, &events).await.0,
            by_batch(&code, &events).0,
        ));
    }
    assert_eq!(
        counts,
        [(7, 0, 0), (8, 0, 0)],
        "(runs, by process, by batch)"
    );
}

/// The map reads the event alone: the step reads it once per event, before
/// any run, through `Engine::process` and the batch path. A Y below every
/// run's bound and a Y above every bound each leave `gone` out once, with
/// seven runs waiting and with eight.
#[tokio::test]
async fn a_part_that_reads_the_event_alone_is_read_once_per_event_with_seven_runs_and_eight() {
    let code = format!(
        "{TYPES}stream S = X as a\n    -> Y where {MAP} == 1 and k > a.k as b\n    \
         .within(1m)\n    .emit(k: b.k)\n"
    );
    let mut counts = Vec::new();
    for k in [1, 1000] {
        for runs in [7, 8] {
            let mut events: Vec<Event> = (0..runs).map(|_| x(100)).collect();
            events.push(y(k));
            counts.push((
                k,
                runs,
                by_process(&code, &events).await.0,
                by_batch(&code, &events).0,
            ));
        }
    }
    assert_eq!(
        counts,
        [(1, 7, 1, 1), (1, 8, 1, 1), (1000, 7, 1, 1), (1000, 8, 1, 1)],
        "(k, runs, by process, by batch)"
    );
}
