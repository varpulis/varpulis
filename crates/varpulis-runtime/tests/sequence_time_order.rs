//! H45: a sequence's steps go forward in time.
//!
//! For an open run, an event stamped before the latest event the run has
//! taken is hidden from it: it does not extend the run, does not break its
//! `.strict()` contiguity, does not cancel it as an absence it is stamped
//! before, and does not count against its `.within()`. Two events at the
//! same time are in order, by arrival. The event can still open a run, and
//! be taken by a run whose latest event is not later than it. A `.not()`
//! judges an event from the run's earliest event, and lets pass one stamped
//! before it until the run takes an event stamped at or before it. Each
//! event a run hid, and could have taken in a step, counts once in
//! `sequence_steps_out_of_order`.
//!
//! Before the fix `A -> B .within(1m)` matched a B stamped before its A, by
//! any amount: the distance between them went negative and passed the
//! window. Each test here that expects no match, or fewer matches, failed on
//! the engine before the fix, and so did each count of the counter.

use chrono::{DateTime, TimeZone, Utc};
use tokio::sync::mpsc;
use varpulis_core::event_time::TIME_UNREADABLE_FIELD;
use varpulis_core::Value;
use varpulis_parser::parse;
use varpulis_runtime::engine::Engine;
use varpulis_runtime::event::Event;
use varpulis_runtime::LossCounters;

// =========================================================================
// Helpers
// =========================================================================

const T0: i64 = 1_790_000_000;

fn at(secs: i64) -> DateTime<Utc> {
    Utc.timestamp_opt(T0 + secs, 0).unwrap()
}

/// An event of type `kind` stamped `secs` after T0, carrying `n: secs`.
fn ev(kind: &str, secs: i64) -> Event {
    Event::new(kind)
        .with_timestamp(at(secs))
        .with_field("n", Value::Int(secs))
}

/// The same, with the partition key `k`.
fn keyed(kind: &str, key: &str, secs: i64) -> Event {
    ev(kind, secs).with_field("k", Value::Str(key.into()))
}

/// The same, with `x`.
fn ev_x(kind: &str, secs: i64, x: i64) -> Event {
    ev(kind, secs).with_field("x", Value::Int(x))
}

fn engine(code: &str) -> (Engine, mpsc::Receiver<Event>) {
    let program = parse(code).expect("parse");
    let (tx, rx) = mpsc::channel(4096);
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");
    (engine, rx)
}

/// Feed the events one at a time, in the order given, as a live source
/// would.
async fn feed(engine: &mut Engine, events: Vec<Event>) {
    for e in events {
        engine.process(e).await.expect("process");
    }
}

fn drain(rx: &mut mpsc::Receiver<Event>) -> Vec<Event> {
    let mut out = Vec::new();
    while let Ok(e) = rx.try_recv() {
        out.push(e);
    }
    out
}

async fn run(code: &str, events: Vec<Event>) -> (Vec<Event>, LossCounters) {
    let (mut engine, mut rx) = engine(code);
    feed(&mut engine, events).await;
    (drain(&mut rx), engine.loss_counters())
}

fn int(e: &Event, field: &str) -> i64 {
    match e.get(field) {
        Some(Value::Int(n)) => *n,
        other => panic!("{field}: {other:?} in {e:?}"),
    }
}

fn ints(out: &[Event], field: &str) -> Vec<i64> {
    out.iter().map(|e| int(e, field)).collect()
}

const HOUR: i64 = 3600;
const DAY: i64 = 24 * HOUR;

// =========================================================================
// Two steps
// =========================================================================

const A_THEN_B: &str = "
stream S = A as a -> B as b
    .within(1m)
    .emit(a: a.n, b: b.n)
";

#[tokio::test]
async fn a_b_stamped_an_hour_before_its_a_does_not_follow_it() {
    let (out, losses) = run(A_THEN_B, vec![ev("A", HOUR), ev("B", 0)]).await;
    assert!(out.is_empty(), "{out:?}");
    assert_eq!(losses.sequence_steps_out_of_order, 1);
}

#[tokio::test]
async fn a_b_stamped_eight_days_before_its_a_does_not_follow_it() {
    let (out, losses) = run(A_THEN_B, vec![ev("A", 8 * DAY), ev("B", 0)]).await;
    assert!(out.is_empty(), "{out:?}");
    assert_eq!(losses.sequence_steps_out_of_order, 1);
}

#[tokio::test]
async fn a_b_at_the_same_time_as_its_a_follows_it() {
    let (out, losses) = run(A_THEN_B, vec![ev("A", 100), ev("B", 100)]).await;
    assert_eq!(ints(&out, "b"), vec![100]);
    assert_eq!(losses.sequence_steps_out_of_order, 0);
}

#[tokio::test]
async fn a_b_after_its_a_matches_inside_the_window_only() {
    let (out, losses) = run(A_THEN_B, vec![ev("A", 100), ev("B", 130)]).await;
    assert_eq!(ints(&out, "b"), vec![130]);
    assert_eq!(losses.sequence_steps_out_of_order, 0);

    // Past the window: not a step out of order, and not counted as one.
    let (out, losses) = run(A_THEN_B, vec![ev("A", 100), ev("B", 200)]).await;
    assert!(out.is_empty(), "{out:?}");
    assert_eq!(losses.sequence_steps_out_of_order, 0);
}

#[tokio::test]
async fn a_hidden_b_is_taken_by_a_run_it_comes_after() {
    // A@0 and A@1h are both open when B@30s arrives. The run of A@1h hides
    // it; the run of A@0 takes it.
    let (out, losses) = run(
        "
stream S = A as a -> B as b
    .within(2h)
    .emit(a: a.n, b: b.n)
",
        vec![ev("A", 0), ev("A", HOUR), ev("B", 30)],
    )
    .await;
    assert_eq!(ints(&out, "a"), vec![0]);
    assert_eq!(ints(&out, "b"), vec![30]);
    assert_eq!(losses.sequence_steps_out_of_order, 1);
}

#[tokio::test]
async fn a_b_hidden_from_every_run_counts_once() {
    // Three runs hide B@5: one event, one count.
    let (out, losses) = run(
        A_THEN_B,
        vec![ev("A", 10), ev("A", 11), ev("A", 12), ev("B", 5)],
    )
    .await;
    assert!(out.is_empty(), "{out:?}");
    assert_eq!(losses.sequence_steps_out_of_order, 1);
}

#[tokio::test]
async fn a_b_counts_only_where_a_run_hid_one_it_would_take() {
    // The runs of x (A@10) and y (A@100) both wait for a B of their own
    // key. B(x)@50 is hidden from y's run, whose `where` would refuse it
    // anyway, and x's run takes it: no count. B(y)@60 is hidden from y's
    // run, which would take it: one.
    let (out, losses) = run(
        "
stream S = A as a -> B where k == a.k as b
    .within(1h)
    .emit(a: a.n, b: b.n)
",
        vec![
            keyed("A", "x", 10),
            keyed("A", "y", 100),
            keyed("B", "x", 50),
            keyed("B", "y", 60),
        ],
    )
    .await;
    assert_eq!(ints(&out, "b"), vec![50]);
    assert_eq!(losses.sequence_steps_out_of_order, 1);
}

// =========================================================================
// Closures, in each emission mode
// =========================================================================

fn closure(mode: &str) -> String {
    format!(
        "
stream S = A as a -> all B as b -> C as c
    .within(1h)
    {mode}
    .emit(a: a.n, n: count(b))
"
    )
}

/// The matches of `A -> all B -> C` under `.each()`, `.longest()` and
/// `.subsets()`, and the counter, which is the same in each mode.
async fn closure_counts(events: &[Event]) -> (usize, Vec<i64>, usize, u64) {
    let (each, l1) = run(&closure(".each()"), events.to_vec()).await;
    let (longest, l2) = run(&closure(".longest()"), events.to_vec()).await;
    let (subsets, l3) = run(&closure(".subsets()"), events.to_vec()).await;
    let counted = l1.sequence_steps_out_of_order;
    assert_eq!(l2.sequence_steps_out_of_order, counted);
    assert_eq!(l3.sequence_steps_out_of_order, counted);
    (each.len(), ints(&longest, "n"), subsets.len(), counted)
}

#[tokio::test]
async fn a_closure_does_not_take_a_b_stamped_before_its_a() {
    // A@10, then B@5 (before A: hidden), B@20, B@25, C@30. The run holds
    // two Bs: .each() gives one match per B (2), .longest() one match with
    // both (n = 2), .subsets() one per non-empty subset (2^2 - 1 = 3).
    // Before the fix the run took B@5 as well: 3, n = 3, and 7.
    let events = [
        ev("A", 10),
        ev("B", 5),
        ev("B", 20),
        ev("B", 25),
        ev("C", 30),
    ];
    assert_eq!(closure_counts(&events).await, (2, vec![2], 3, 1));
}

#[tokio::test]
async fn a_closure_does_not_take_a_b_stamped_before_its_previous_b() {
    // A@10, B@20, then B@15 (before B@20: hidden), B@25, C@30: two Bs
    // again, so 2, n = 2, and 3; before the fix 3, n = 3, and 7.
    let events = [
        ev("A", 10),
        ev("B", 20),
        ev("B", 15),
        ev("B", 25),
        ev("C", 30),
    ];
    assert_eq!(closure_counts(&events).await, (2, vec![2], 3, 1));
}

#[tokio::test]
async fn a_b_one_closure_hides_another_takes() {
    // A@10 takes B@20; A@12 opens a second run; B@15 is hidden from the
    // first (its latest event is B@20) and taken by the second (A@12).
    // At C@30 each run holds one B: 2 matches in every mode, the longest
    // with n = 1 each. Before the fix the first run held B@20 and B@15:
    // 3, n = [2, 1], and 4.
    let events = [
        ev("A", 10),
        ev("B", 20),
        ev("A", 12),
        ev("B", 15),
        ev("C", 30),
    ];
    assert_eq!(closure_counts(&events).await, (2, vec![1, 1], 2, 1));
}

#[tokio::test]
async fn a_step_after_a_closure_does_not_go_back_before_its_last_b() {
    // C@15 comes after the closure has taken B@20: hidden, so the run is
    // still open and C@30 completes it.
    let events = [ev("A", 10), ev("B", 20), ev("C", 15), ev("C", 30)];
    assert_eq!(closure_counts(&events).await, (1, vec![1], 1, 1));
}

// =========================================================================
// Contiguity
// =========================================================================

#[tokio::test]
async fn an_early_event_does_not_break_strict_contiguity() {
    // C@5 arrives while the run of A@10 waits for B. Stamped before A, it
    // is not between A and B, so it does not end the run; it is not a
    // step the run could take either, so it does not count. Before the
    // fix it ended the run, and nothing matched.
    let (out, losses) = run(
        "
stream S = A as a -> B as b -> C as c
    .within(1h)
    .strict()
    .emit(a: a.n, b: b.n, c: c.n)
",
        vec![ev("A", 10), ev("C", 5), ev("B", 20), ev("C", 30)],
    )
    .await;
    assert_eq!(ints(&out, "c"), vec![30]);
    assert_eq!(losses.sequence_steps_out_of_order, 0);
}

#[tokio::test]
async fn an_early_b_is_not_the_next_b_under_strict_or_next() {
    // B@5 arrives first after A@10: before the fix it was the run's B.
    // Hidden, it neither completes nor ends the run, and B@20 completes it.
    for mode in [".strict()", ".stnm()"] {
        let (out, losses) = run(
            &format!(
                "
stream S = A as a -> B as b
    .within(1h)
    {mode}
    .emit(a: a.n, b: b.n)
"
            ),
            vec![ev("A", 10), ev("B", 5), ev("B", 20)],
        )
        .await;
        assert_eq!(ints(&out, "b"), vec![20], "{mode}");
        assert_eq!(losses.sequence_steps_out_of_order, 1, "{mode}");
    }
}

// =========================================================================
// Absences
// =========================================================================

const A_NOT_C_B: &str = "
pattern P = A as a -> NOT C -> B as b within 1m

stream S = P
    .emit(a: a.n, b: b.n)
";

#[tokio::test]
async fn a_c_stamped_before_a_does_not_cancel_a_not_c_b() {
    let (out, losses) = run(A_NOT_C_B, vec![ev("A", 10), ev("C", 5), ev("B", 20)]).await;
    assert_eq!(ints(&out, "b"), vec![20]);
    // The run is right to ignore it: no step was missed.
    assert_eq!(losses.sequence_steps_out_of_order, 0);
}

#[tokio::test]
async fn a_c_stamped_between_a_and_b_cancels_a_not_c_b() {
    let (out, _) = run(A_NOT_C_B, vec![ev("A", 10), ev("C", 15), ev("B", 20)]).await;
    assert!(out.is_empty(), "{out:?}");
}

const A_ALL_X_NOT_B_C: &str = "
pattern P = A as a -> all X as x -> NOT B -> C as c within 1m

stream S = P
    .longest()
    .emit(a: a.n, n: count(x))
";

#[tokio::test]
async fn an_absence_after_a_closure_is_watched_from_its_first_event() {
    // `A -> all X -> NOT B -> C` watches B from the first X. B@15 comes
    // after X@20, stamped between X@10 and X@20: inside the absence, so
    // it cancels the run, though the run hides it from its steps. B@5,
    // stamped before the first X, is not inside it.
    let code = A_ALL_X_NOT_B_C;
    let (out, _) = run(
        code,
        vec![
            ev("A", 0),
            ev("X", 10),
            ev("X", 20),
            ev("B", 15),
            ev("C", 30),
        ],
    )
    .await;
    assert!(out.is_empty(), "{out:?}");

    let (out, _) = run(
        code,
        vec![
            ev("A", 0),
            ev("X", 10),
            ev("X", 20),
            ev("B", 5),
            ev("C", 30),
        ],
    )
    .await;
    assert_eq!(ints(&out, "n"), vec![2]);
}

const A_B_D_NOT_C: &str = "
stream S = A as a -> B as b -> D as d
    .within(1m)
    .not(C)
    .emit(a: a.n, d: d.n)
";

#[tokio::test]
async fn a_not_clause_ignores_a_c_stamped_before_the_run_began() {
    let (out, _) = run(
        A_B_D_NOT_C,
        vec![ev("A", 10), ev("C", 5), ev("B", 20), ev("D", 30)],
    )
    .await;
    assert_eq!(ints(&out, "d"), vec![30]);
}

#[tokio::test]
async fn a_not_clause_sees_a_c_stamped_inside_the_run() {
    // `.not(C)` forbids C between the first and the last step. C@15
    // arrives after B@20, stamped between A@10 and B@20: inside the run.
    let (out, _) = run(
        A_B_D_NOT_C,
        vec![ev("A", 10), ev("B", 20), ev("C", 15), ev("D", 30)],
    )
    .await;
    assert!(out.is_empty(), "{out:?}");
}

#[tokio::test]
async fn a_not_clause_goes_by_the_earliest_event_of_an_and_that_starts_the_run() {
    // The events of an `and` that starts the pattern come in any order:
    // with B@10 and C@5 the run began at 5, and an X stamped 7 is inside
    // it. One stamped 3 is not.
    let code = "
pattern P = (B as b and C as c) -> D as d

stream S = P
    .not(X)
    .emit(b: b.n, c: c.n, d: d.n)
";
    let events = |x: i64| vec![ev("B", 10), ev("C", 5), ev("X", x), ev("D", 12)];
    let (out, _) = run(code, events(7)).await;
    assert!(out.is_empty(), "{out:?}");
    let (out, _) = run(code, events(3)).await;
    assert_eq!(ints(&out, "d"), vec![12]);
}

const LEADING_AND_NOT_X: &str = "
pattern P = (B as b and C as c) -> D as d

stream S = P
    .not(X)
    .emit(b: b.n, c: c.n, d: d.n)
";

#[tokio::test]
async fn a_not_clause_cancels_a_run_that_reaches_back_past_an_event_it_let_pass() {
    // X@7 arrives after B@10 and before C@5. Stamped before the run's
    // earliest event then, it is let pass; C@5 puts it inside the run,
    // which is cancelled. On the engine before H45 any X that arrived
    // while the run was open cancelled it.
    let events = |x: i64| vec![ev("B", 10), ev("X", x), ev("C", 5), ev("D", 12)];
    let (out, _) = run(LEADING_AND_NOT_X, events(7)).await;
    assert!(out.is_empty(), "{out:?}");
    // At the time of the event the run reaches back to, X is inside it.
    let (out, _) = run(LEADING_AND_NOT_X, events(5)).await;
    assert!(out.is_empty(), "{out:?}");
    // X@3 stays outside it.
    let (out, _) = run(LEADING_AND_NOT_X, events(3)).await;
    assert_eq!(ints(&out, "d"), vec![12]);

    // The same in a partition, with a window.
    let code = "
pattern P = (B as b and C as c) -> D as d within 1m partition by k

stream S = P
    .not(X)
    .emit(b: b.n, c: c.n, d: d.n)
";
    let events = [("B", 10), ("X", 7), ("C", 5), ("D", 12)]
        .into_iter()
        .map(|(kind, secs)| keyed(kind, "h1", secs))
        .collect();
    let (out, _) = run(code, events).await;
    assert!(out.is_empty(), "{out:?}");

    // From a random sweep: X@16 and X@20 are let pass by the runs of B@25
    // and B@28, and A@19 takes both back past X@20.
    let code = "
pattern P = (A as a and B as b) -> C as c within 20s

stream S = P
    .not(X)
    .emit(a: a.n, b: b.n, c: c.n)
";
    let events = [
        ("B", 25),
        ("C", 3),
        ("B", 28),
        ("X", 16),
        ("X", 20),
        ("A", 19),
        ("A", 7),
        ("C", 27),
    ];
    let (out, _) = run(code, events.into_iter().map(|(k, s)| ev(k, s)).collect()).await;
    assert!(out.is_empty(), "{out:?}");
}

#[tokio::test]
async fn a_not_clause_cancels_an_and_that_reaches_back_as_it_completes() {
    // The `and` is the whole pattern: C@5 completes the run and puts X@7
    // inside it in the same step. No match comes out.
    let code = "
pattern P = (B as b and C as c) within 1m

stream S = P
    .not(X)
    .emit(b: b.n, c: c.n)
";
    let (out, _) = run(code, vec![ev("B", 10), ev("X", 7), ev("C", 5)]).await;
    assert!(out.is_empty(), "{out:?}");
    let (out, _) = run(code, vec![ev("B", 10), ev("X", 3), ev("C", 5)]).await;
    assert_eq!(ints(&out, "c"), vec![5]);
}

#[tokio::test]
async fn an_absence_after_a_leading_and_starts_when_the_and_completes() {
    // X@11 is after the `and` completes (its latest event is B@10) and
    // before D@12.
    let code = "
pattern P = (B as b and C as c) -> NOT X -> D as d within 1m

stream S = P
    .emit(b: b.n, c: c.n, d: d.n)
";
    let (out, _) = run(
        code,
        vec![ev("B", 10), ev("C", 5), ev("X", 11), ev("D", 12)],
    )
    .await;
    assert!(out.is_empty(), "{out:?}");
}

#[tokio::test]
async fn a_not_clause_still_cancels_for_an_event_stamped_after_the_runs_last() {
    // A known limit, as before H45: C@40 arrives while the run is open,
    // stamped after D@30, the run's last event, which has not arrived. The
    // clause cannot tell yet, and cancels the run.
    let (out, _) = run(
        A_B_D_NOT_C,
        vec![ev("A", 10), ev("B", 20), ev("C", 40), ev("D", 30)],
    )
    .await;
    assert!(out.is_empty(), "{out:?}");
}

// =========================================================================
// `and`
// =========================================================================

const A_THEN_B_AND_C: &str = "
pattern P = A as a -> (B as b and C as c) within 1h

stream S = P
    .emit(a: a.n, b: b.n, c: c.n)
";

#[tokio::test]
async fn the_operands_of_an_and_come_in_any_order_after_the_step_before() {
    // B@15 comes after C@20 and is stamped before it: an `and` takes its
    // operands in any order, all after A.
    let (out, losses) = run(A_THEN_B_AND_C, vec![ev("A", 10), ev("C", 20), ev("B", 15)]).await;
    assert_eq!(ints(&out, "b"), vec![15]);
    assert_eq!(losses.sequence_steps_out_of_order, 0);

    // B@5 is stamped before A: hidden from the run, and counted.
    let (out, losses) = run(A_THEN_B_AND_C, vec![ev("A", 10), ev("C", 20), ev("B", 5)]).await;
    assert!(out.is_empty(), "{out:?}");
    assert_eq!(losses.sequence_steps_out_of_order, 1);
}

/// An event `secs` before the last instant the clocks hold, carrying
/// `n: -secs`.
fn before_last(kind: &str, secs: i64) -> Event {
    Event::new(kind)
        .with_timestamp(varpulis_core::time_range::LAST - chrono::TimeDelta::seconds(secs))
        .with_field("n", Value::Int(-secs))
}

#[tokio::test]
async fn an_and_that_reaches_back_keeps_its_within_when_the_end_is_held_at_the_last_instant() {
    // B, 30 s before the last instant, opens the run: its end, a minute
    // on, is held at the last instant. C, 70 s before it, is 40 s before
    // B, inside the minute, and moves the run's start back: the run ends a
    // minute after C, 10 s before the last instant. The span read back from
    // the held end was 30 s, and C did not fit.
    let code = "
pattern P = (B as b and C as c) -> D as d within 1m

stream S = P
    .emit(b: b.n, c: c.n, d: d.n)
";
    let events = |d: i64| {
        vec![
            before_last("B", 30),
            before_last("C", 70),
            before_last("D", d),
        ]
    };
    let (out, _) = run(code, events(20)).await;
    assert_eq!(ints(&out, "c"), vec![-70]);
    assert_eq!(ints(&out, "d"), vec![-20]);
    let (out, _) = run(code, events(5)).await;
    assert!(out.is_empty(), "{out:?}");
}

// =========================================================================
// Partitions
// =========================================================================

#[tokio::test]
async fn each_partition_goes_by_the_latest_event_of_its_own_runs() {
    // Key y's run (A@100) hides B@50; key x's run (A@10) takes B@20,
    // stamped before y's A, and y's run takes B@110. (Within an hour, so
    // that A@100 does not move the watermark past x's deadline.)
    let (out, losses) = run(
        "
stream S = A as a -> B as b
    .within(1h)
    .partition_by(k)
    .emit(k: a.k, b: b.n)
",
        vec![
            keyed("A", "x", 10),
            keyed("A", "y", 100),
            keyed("B", "y", 50),
            keyed("B", "x", 20),
            keyed("B", "y", 110),
        ],
    )
    .await;
    assert_eq!(ints(&out, "b"), vec![20, 110]);
    assert_eq!(losses.sequence_steps_out_of_order, 1);
}

#[tokio::test]
async fn a_partitioned_closure_hides_early_bs_in_each_key() {
    // The second closure case in two keys, interleaved: each key's run
    // holds two Bs, and each key hides one.
    let code = "
stream S = A as a -> all B as b -> C as c
    .within(1h)
    .partition_by(k)
    .longest()
    .emit(k: a.k, n: count(b))
";
    let (out, losses) = run(
        code,
        vec![
            keyed("A", "x", 10),
            keyed("A", "y", 10),
            keyed("B", "x", 20),
            keyed("B", "y", 20),
            keyed("B", "x", 15),
            keyed("B", "y", 15),
            keyed("B", "x", 25),
            keyed("B", "y", 25),
            keyed("C", "x", 30),
            keyed("C", "y", 30),
        ],
    )
    .await;
    assert_eq!(ints(&out, "n"), vec![2, 2]);
    assert_eq!(losses.sequence_steps_out_of_order, 2);
}

// =========================================================================
// Times that could not be read
// =========================================================================

/// An event of type `kind` whose time could not be read, as the reader
/// marks it, carrying `n: secs`. The engine places it at the latest time
/// read of its type, or else of any type, or else leaves it at `secs`.
fn unread(kind: &str, secs: i64) -> Event {
    ev(kind, secs).with_field(TIME_UNREADABLE_FIELD, Value::Bool(true))
}

#[tokio::test]
async fn a_step_with_no_usable_time_is_taken_in_the_order_it_arrives() {
    // B@5 sets B's time, so the B whose time could not be read goes at 5,
    // behind A@10. Its time is a guess that moves no clock: A's run takes
    // it, as before H45, and nothing is counted.
    let (out, losses) = run(A_THEN_B, vec![ev("B", 5), ev("A", 10), unread("B", 99)]).await;
    assert_eq!(ints(&out, "b"), vec![99]);
    assert_eq!(losses.sequence_steps_out_of_order, 0);
}

#[tokio::test]
async fn an_event_with_no_usable_time_moves_no_runs_time() {
    // No time was read before the A whose time could not be read: it stays
    // where it was put, at 100. B@50 still follows it.
    let (out, _) = run(A_THEN_B, vec![unread("A", 100), ev("B", 50)]).await;
    assert_eq!(ints(&out, "b"), vec![50]);
}

#[tokio::test]
async fn a_not_clause_sees_an_event_with_no_usable_time_in_the_order_it_arrives() {
    // C@5 sets C's time, so the C whose time could not be read goes at 5,
    // before the run's A@10. It arrives inside the run, and cancels it.
    let (out, _) = run(
        A_B_D_NOT_C,
        vec![
            ev("C", 5),
            ev("A", 10),
            unread("C", 99),
            ev("B", 20),
            ev("D", 30),
        ],
    )
    .await;
    assert!(out.is_empty(), "{out:?}");
}

// =========================================================================
// The counter
// =========================================================================

#[tokio::test]
async fn an_event_hidden_only_from_an_absence_is_not_counted() {
    // B@5 is stamped before the first X, outside the absence: the run is
    // right to ignore it, and no step of the run would take it.
    let (out, losses) = run(
        A_ALL_X_NOT_B_C,
        vec![
            ev("A", 0),
            ev("X", 10),
            ev("X", 20),
            ev("B", 5),
            ev("C", 30),
        ],
    )
    .await;
    assert_eq!(ints(&out, "n"), vec![2]);
    assert_eq!(losses.sequence_steps_out_of_order, 0);
    // An A is no step of a run at `all X` either.
    let (_, losses) = run(
        A_ALL_X_NOT_B_C,
        vec![ev("A", 0), ev("X", 10), ev("X", 20), ev("A", 15)],
    )
    .await;
    assert_eq!(losses.sequence_steps_out_of_order, 0);
}

#[tokio::test]
async fn an_and_counts_an_event_one_of_its_operands_would_take() {
    // An A is no operand of `(B and C)`: A@5, hidden from the run of
    // A@10, is not counted, as after a plain step.
    let (_, losses) = run(
        A_THEN_B_AND_C,
        vec![ev("A", 10), ev("A", 5), ev("B", 20), ev("C", 25)],
    )
    .await;
    assert_eq!(losses.sequence_steps_out_of_order, 0);

    // An operand's `where` judges the event, as the operand would.
    let code = "
pattern P = A as a -> (B where x > 5 as b and C as c) within 1h

stream S = P
    .emit(a: a.n, b: b.n, c: c.n)
";
    let (_, losses) = run(code, vec![ev("A", 10), ev("C", 20), ev_x("B", 5, 0)]).await;
    assert_eq!(losses.sequence_steps_out_of_order, 0);
    let (_, losses) = run(code, vec![ev("A", 10), ev("C", 20), ev_x("B", 5, 9)]).await;
    assert_eq!(losses.sequence_steps_out_of_order, 1);
}

#[tokio::test]
async fn the_first_event_of_a_rising_closure_is_counted_as_its_step_judges_it() {
    // The closure's first B is compared with A: B@5 (x 5), hidden from the
    // run of A@10 (x 1), is above it and would be taken.
    let code = "
stream S = A as a -> all B.increasing(x) as b
    .within(1m)
    .emit(a: a.n, n: count(b))
";
    let (_, losses) = run(code, vec![ev_x("A", 10, 1), ev_x("B", 5, 5)]).await;
    assert_eq!(losses.sequence_steps_out_of_order, 1);
    let (_, losses) = run(code, vec![ev_x("A", 10, 1), ev_x("B", 5, 0)]).await;
    assert_eq!(losses.sequence_steps_out_of_order, 0);
}

#[tokio::test]
async fn the_counter_is_listed_and_survives_a_restore() {
    let (mut first, mut rx) = engine(A_THEN_B);
    feed(&mut first, vec![ev("A", HOUR), ev("B", 0)]).await;
    assert!(drain(&mut rx).is_empty());
    let losses = first.loss_counters();
    assert!(losses
        .iter()
        .any(|(kind, n)| kind == "sequence_steps_out_of_order" && n == 1));

    // The run of A@1h, restored, still hides a B stamped before it, and
    // the counter goes on from the checkpoint's count.
    let checkpoint = first.create_checkpoint();
    let (mut second, mut rx) = engine(A_THEN_B);
    second.restore_checkpoint(&checkpoint).expect("restore");
    assert_eq!(second.loss_counters().sequence_steps_out_of_order, 1);
    feed(&mut second, vec![ev("B", HOUR - 10)]).await;
    assert!(drain(&mut rx).is_empty());
    assert_eq!(second.loss_counters().sequence_steps_out_of_order, 2);
    feed(&mut second, vec![ev("B", HOUR + 10)]).await;
    assert_eq!(ints(&drain(&mut rx), "b"), vec![HOUR + 10]);
}

#[tokio::test]
async fn a_restored_and_keeps_the_time_its_operands_come_after() {
    // A@10, C@20, then a restore: the `and` still takes B@15 (after A,
    // though before C) and hides B@5 (before A).
    let (mut first, _rx) = engine(A_THEN_B_AND_C);
    feed(&mut first, vec![ev("A", 10), ev("C", 20)]).await;
    let checkpoint = first.create_checkpoint();

    let (mut second, mut rx) = engine(A_THEN_B_AND_C);
    second.restore_checkpoint(&checkpoint).expect("restore");
    feed(&mut second, vec![ev("B", 5)]).await;
    assert!(drain(&mut rx).is_empty());
    assert_eq!(second.loss_counters().sequence_steps_out_of_order, 1);
    feed(&mut second, vec![ev("B", 15)]).await;
    assert_eq!(ints(&drain(&mut rx), "b"), vec![15]);
}

#[tokio::test]
async fn a_restored_absence_after_a_closure_is_watched_from_its_first_event() {
    // B@15, stamped between X@10 and X@20, cancels the run that never
    // stopped. The checkpoint, stored as text, keeps the time the absence
    // is watched from: the first X, not the latest.
    let (mut first, _rx) = engine(A_ALL_X_NOT_B_C);
    feed(&mut first, vec![ev("A", 0), ev("X", 10), ev("X", 20)]).await;
    let json = serde_json::to_string(&first.create_checkpoint()).expect("to JSON");
    let checkpoint = serde_json::from_str(&json).expect("from JSON");

    let (mut second, mut rx) = engine(A_ALL_X_NOT_B_C);
    second.restore_checkpoint(&checkpoint).expect("restore");
    feed(&mut second, vec![ev("B", 15), ev("C", 30)]).await;
    assert!(drain(&mut rx).is_empty());
}

#[tokio::test]
async fn a_restored_run_watching_from_no_known_time_still_does() {
    // The first X has no usable time: the run begins to watch B before it
    // has read any time, and B@15, which the run hides behind X@20, still
    // cancels it, before and after a restore.
    let events = || vec![unread("A", 0), unread("X", 10), ev("X", 20)];
    let (out, _) = run(
        A_ALL_X_NOT_B_C,
        [events(), vec![ev("B", 15), ev("C", 30)]].concat(),
    )
    .await;
    assert!(out.is_empty(), "{out:?}");

    let (mut first, _rx) = engine(A_ALL_X_NOT_B_C);
    feed(&mut first, events()).await;
    let json = serde_json::to_string(&first.create_checkpoint()).expect("to JSON");
    let checkpoint = serde_json::from_str(&json).expect("from JSON");
    let (mut second, mut rx) = engine(A_ALL_X_NOT_B_C);
    second.restore_checkpoint(&checkpoint).expect("restore");
    feed(&mut second, vec![ev("B", 15), ev("C", 30)]).await;
    assert!(drain(&mut rx).is_empty());
}

#[tokio::test]
async fn an_older_checkpoint_watches_an_absence_from_the_runs_earliest_event() {
    // A checkpoint written before the time was kept: the restored run
    // watches the absence from its earliest event, A@5. B@7 is before the
    // first X, outside the absence of the run that never stopped, and
    // cancels the restored run. B@3, before the run, does not.
    for (b, expected) in [(7, vec![]), (3, vec![2])] {
        let (mut first, _rx) = engine(A_ALL_X_NOT_B_C);
        feed(&mut first, vec![ev("A", 5), ev("X", 10), ev("X", 20)]).await;
        let mut checkpoint = first.create_checkpoint();
        for sase in checkpoint.sase_states.values_mut() {
            for run in &mut sase.active_runs {
                run.absences_from_ns = None;
            }
        }
        let (mut second, mut rx) = engine(A_ALL_X_NOT_B_C);
        second.restore_checkpoint(&checkpoint).expect("restore");
        feed(&mut second, vec![ev("B", b), ev("C", 30)]).await;
        assert_eq!(ints(&drain(&mut rx), "n"), expected, "B@{b}");
    }
}

#[tokio::test]
async fn an_older_checkpoint_watches_a_middle_absence_from_the_step_before_it() {
    // A checkpoint written before the run times were kept. The run is on
    // the negated step, after B@10, and watches the absence from B, as the
    // run that never stopped does: X@5 is before it, X@15 inside it. The
    // earliest event, A@0, is where an absence after a closure is watched
    // from, which this one is not.
    let code = "
pattern P = A as a -> B as b -> NOT X -> C as c within 1m

stream S = P
    .emit(a: a.n, c: c.n)
";
    for (x, expected) in [(5, vec![20]), (15, vec![])] {
        let (mut first, _rx) = engine(code);
        feed(&mut first, vec![ev("A", 0), ev("B", 10)]).await;
        let mut checkpoint = first.create_checkpoint();
        for sase in checkpoint.sase_states.values_mut() {
            sase.total_steps_out_of_order = 0;
            for run in &mut sase.active_runs {
                run.latest_event_ns = None;
                run.and_after_ns = None;
                run.earliest_event_ns = None;
                run.forbidden_let_pass_ns = None;
                run.absences_from_ns = None;
                run.event_time_within_ns = None;
            }
        }
        let (mut second, mut rx) = engine(code);
        second.restore_checkpoint(&checkpoint).expect("restore");
        feed(&mut second, vec![ev("X", x), ev("C", 20)]).await;
        assert_eq!(ints(&drain(&mut rx), "c"), expected, "X@{x}");
    }
}

#[tokio::test]
async fn a_restored_run_keeps_the_events_its_not_clause_let_pass() {
    // X@7 was let pass before the checkpoint; C@5 after the restore puts
    // it inside the run.
    let (mut first, _rx) = engine(LEADING_AND_NOT_X);
    feed(&mut first, vec![ev("B", 10), ev("X", 7)]).await;
    let checkpoint = first.create_checkpoint();

    let (mut second, mut rx) = engine(LEADING_AND_NOT_X);
    second.restore_checkpoint(&checkpoint).expect("restore");
    feed(&mut second, vec![ev("C", 5), ev("D", 12)]).await;
    assert!(drain(&mut rx).is_empty());
}
