//! Regression test for the hot-reload routing bug (audit HIGH).
//!
//! `Engine::reload` used to rebuild the router from each stream's
//! `RuntimeSource`, which only exposes ONE event type for a multi-event
//! Sequence and NONE for a Join. So after any hot reload — an interactive edit
//! or a tenant update — Sequence and Join streams silently stopped receiving
//! their other inputs and never matched again. The fix adopts the freshly
//! compiled router (which registers every event type per stream).

use tokio::sync::mpsc;
use varpulis_parser::parse;
use varpulis_runtime::engine::Engine;
use varpulis_runtime::event::Event;

/// A sequence stream that matches TWO event types (Order then Payment). Before
/// the fix, reload kept only the `Order` route and dropped `Payment`.
const SEQ_VPL: &str = "\
event Order:
    id: str
event Payment:
    order_id: str
stream OrderPaymentMatch = Order as order
    -> Payment where order_id == order.id as payment
    .within(5m)
    .emit(matched_order: order.id)
";

fn order(id: &str) -> Event {
    Event::new("Order").with_field("id", id)
}
fn payment(order_id: &str) -> Event {
    Event::new("Payment").with_field("order_id", order_id)
}

/// The sequence matches Order→Payment before reload, and must STILL match after
/// reloading the same program. Fail-before: reverting `reload`'s router rebuild
/// drops the `Payment` route, so the post-reload sequence never completes and
/// the second assertion fails.
#[tokio::test]
async fn sequence_stream_still_matches_after_hot_reload() {
    let program = parse(SEQ_VPL).expect("parse SEQ_VPL");
    let (tx, mut rx) = mpsc::channel::<Event>(64);
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");

    // Baseline: Order then Payment completes the sequence and emits.
    engine.process(order("o1")).await.expect("process order o1");
    engine
        .process(payment("o1"))
        .await
        .expect("process payment o1");
    assert!(
        rx.try_recv().is_ok(),
        "sequence should match BEFORE reload (sanity check on the test itself)"
    );

    // Hot reload the identical program.
    engine.reload(&program).expect("reload");

    // The sequence must still match — the `Payment` route has to survive reload.
    engine.process(order("o2")).await.expect("process order o2");
    engine
        .process(payment("o2"))
        .await
        .expect("process payment o2");
    assert!(
        rx.try_recv().is_ok(),
        "sequence must STILL match after hot reload — the Payment route must survive"
    );
}

// ---- a stream declared otherwise under the same name ----------------------

fn reading(secs: i64) -> Event {
    Event::new("A")
        .with_field("x", secs)
        .with_timestamp(chrono::DateTime::from_timestamp(1_700_000_000 + secs, 0).unwrap())
}

fn counts(rx: &mut mpsc::Receiver<Event>) -> Vec<i64> {
    let mut out = Vec::new();
    while let Ok(e) = rx.try_recv() {
        if let Some(varpulis_core::Value::Int(n)) = e.data.get("n") {
            out.push(*n);
        }
    }
    out
}

const FIVE_SECONDS: &str =
    "stream W = A\n    .window(5s)\n    .aggregate(n: count())\n    .emit(n: n)\n";

/// A reload that resizes a window runs the new window. It kept the old one,
/// as it kept every stream with as many operators as before.
#[test]
fn a_reload_that_resizes_a_window_runs_the_new_one() {
    let (tx, mut rx) = mpsc::channel::<Event>(64);
    let mut engine = Engine::new(tx);
    engine.load(&parse(FIVE_SECONDS).unwrap()).expect("load");
    engine
        .process_batch_sync(vec![reading(0), reading(1)])
        .expect("process");

    let report = engine
        .reload(&parse(&FIVE_SECONDS.replace("5s", "10s")).unwrap())
        .expect("reload");
    assert_eq!(report.state_reset, vec!["W".to_string()]);
    assert!(report.state_preserved.is_empty());

    for secs in [6, 9, 14, 30] {
        engine
            .process_batch_sync(vec![reading(secs)])
            .expect("process");
    }
    // [6 s, 16 s) holds 6, 9 and 14. The 5 s window gave 2, 2 and 1.
    assert_eq!(counts(&mut rx), vec![3]);
}

/// A reload of the same declaration keeps what the window holds.
#[test]
fn a_reload_of_the_same_window_keeps_what_it_holds() {
    let (tx, mut rx) = mpsc::channel::<Event>(64);
    let mut engine = Engine::new(tx);
    let program = parse(FIVE_SECONDS).unwrap();
    engine.load(&program).expect("load");
    engine
        .process_batch_sync(vec![reading(0), reading(1)])
        .expect("process");
    let report = engine.reload(&program).expect("reload");
    assert_eq!(report.state_preserved, vec!["W".to_string()]);
    engine
        .process_batch_sync(vec![reading(6)])
        .expect("process");
    assert_eq!(counts(&mut rx), vec![2]);
}

/// A changed filter and a changed named pattern run as the new program
/// says, though the stream has as many operators as before.
#[test]
fn a_reload_runs_a_changed_filter_and_a_changed_pattern() {
    let (tx, mut rx) = mpsc::channel::<Event>(64);
    let mut engine = Engine::new(tx);
    let v1 = "pattern P =\n    A as a\n    -> B as b\n    within 1m\n\
              stream S = P\n    .emit(x: a.x)\n\
              stream F = A\n    .where(x > 0)\n    .emit(f: x)\n";
    engine.load(&parse(v1).unwrap()).expect("load");
    let v2 = v1
        .replace("within 1m", "within 2s")
        .replace("x > 0", "x > 10");
    let report = engine.reload(&parse(&v2).unwrap()).expect("reload");
    let mut reset = report.state_reset;
    reset.sort();
    assert_eq!(reset, vec!["F".to_string(), "S".to_string()]);

    let b = |secs: i64| {
        Event::new("B")
            .with_timestamp(chrono::DateTime::from_timestamp(1_700_000_000 + secs, 0).unwrap())
    };
    engine
        .process_batch_sync(vec![reading(5), b(10)])
        .expect("process");
    let mut seen = Vec::new();
    while let Ok(e) = rx.try_recv() {
        seen.push(
            e.data
                .keys()
                .map(|k| k.to_string())
                .collect::<Vec<_>>()
                .join(","),
        );
    }
    // x = 5 does not pass `x > 10`, and B comes 5 s after A, past `within 2s`.
    assert!(seen.is_empty(), "{seen:?}");
}

/// A reload that gives a stream `.allowed_lateness()` drops what comes too
/// late for it from then on; one that takes it away drops nothing.
#[test]
fn a_reload_reads_the_lateness_the_new_program_declares() {
    let v1 = "stream W = A\n    .watermark(out_of_order: 0s)\n    .emit(w: x)\n";
    let v2 = "stream W = A\n    .watermark(out_of_order: 0s)\n    .allowed_lateness(0s)\n    .emit(w: x)\n";
    let (tx, mut rx) = mpsc::channel::<Event>(64);
    let mut engine = Engine::new(tx);
    engine.load(&parse(v1).unwrap()).expect("load");
    engine
        .process_batch_sync(vec![reading(10), reading(5)])
        .expect("process");
    engine.reload(&parse(v2).unwrap()).expect("reload");
    engine
        .process_batch_sync(vec![reading(4)])
        .expect("process");
    engine.reload(&parse(v1).unwrap()).expect("reload");
    engine
        .process_batch_sync(vec![reading(3)])
        .expect("process");
    let mut read = Vec::new();
    while let Ok(e) = rx.try_recv() {
        if let Some(varpulis_core::Value::Int(w)) = e.data.get("w") {
            read.push(*w);
        }
    }
    assert_eq!(read, vec![10, 5, 3]);
    assert_eq!(engine.loss_counters().late_events, 1);
}
