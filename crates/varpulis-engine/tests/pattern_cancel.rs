//! `.not(C)` cancels a run of a named pattern as it does an inline sequence.
//!
//! A stream reading a named pattern compiled the pattern and routed `C` to
//! it, but never gave the pattern the cancellation: `AThenB.not(C)` fired on
//! A, C, B as if `.not(C)` were not there.

use varpulis_engine::Program;

fn feed(program: &mut Program, event_type: &str, json: &str) -> Vec<serde_json::Value> {
    program
        .feed_json(event_type, json.as_bytes())
        .unwrap()
        .iter()
        .map(|emit| emit.to_json())
        .collect()
}

fn at(time: &str) -> String {
    format!(r#"{{"@timestamp": "2026-09-24T{time}Z", "id": "a1"}}"#)
}

#[test]
fn not_cancels_a_run_of_a_named_pattern() {
    for vpl in [
        // Guard: the inline sequence, which always did.
        r"
stream X = A as a
    -> B as b
    .not(C)
    .within(5m)
    .emit(first: a.id)
",
        r"
pattern AThenB =
    A as a
    -> B as b
    within 5m

stream X = AThenB
    .not(C)
    .emit(first: a.id)
",
    ] {
        let mut program = Program::compile(vpl).unwrap();
        let mut out = Vec::new();
        out.extend(feed(&mut program, "A", &at("10:00:00")));
        out.extend(feed(&mut program, "C", &at("10:01:00")));
        out.extend(feed(&mut program, "B", &at("10:02:00")));
        assert!(out.is_empty(), "C came between A and B: {out:?}\n{vpl}");

        // Without C, the pattern still fires.
        let mut program = Program::compile(vpl).unwrap();
        feed(&mut program, "A", &at("10:00:00"));
        let out = feed(&mut program, "B", &at("10:02:00"));
        assert_eq!(out.len(), 1, "{out:?}\n{vpl}");
    }
}

const UNLESS_CANCELLED: &str = r"
pattern Unacked =
    Order as o
    -> NOT Ack where id == o.id
    within 4h
    partition by id

stream Alerts = Unacked
    .not(Cancel)
    .emit(order: o.id)
";

fn order(program: &mut Program, event_type: &str, time: &str, id: &str) -> Vec<serde_json::Value> {
    feed(
        program,
        event_type,
        &format!(r#"{{"@timestamp": "2026-09-24T{time}Z", "id": "{id}"}}"#),
    )
}

#[test]
fn a_cancelled_order_raises_no_absence_and_the_others_still_do() {
    // Partitioned by id: cancelling o-1 cancels o-1, not every open order.
    let mut program = Program::compile(UNLESS_CANCELLED).unwrap();
    order(&mut program, "Order", "10:00:00", "o-1");
    order(&mut program, "Order", "10:00:00", "o-2");
    assert!(order(&mut program, "Cancel", "13:00:00", "o-1").is_empty());
    // The absence waits for the clocks of `Ack` and `Cancel`, which can
    // cancel it: an acknowledgement or a cancellation of o-2 stamped
    // before 14:00 may still come. An order past the deadline does not
    // decide it, nor one of the two types alone.
    assert!(order(&mut program, "Order", "14:00:01", "o-3").is_empty());
    assert!(order(&mut program, "Ack", "14:00:02", "o-9").is_empty());
    let out = order(&mut program, "Cancel", "14:00:03", "o-9");
    let orders: Vec<_> = out.iter().map(|e| e["order"].clone()).collect();
    assert_eq!(orders, vec![serde_json::json!("o-2")], "{out:?}");
    // Dated at its deadline, four hours after the order.
    assert_eq!(out[0]["timestamp"], "2026-09-24T14:00:00Z", "{out:?}");
}

/// The cancellation that comes late, but stamped inside the four hours,
/// still cancels: the clock of an order, a faster type, did not raise the
/// absence before it.
#[test]
fn a_late_cancellation_inside_the_deadline_still_cancels() {
    let mut program = Program::compile(UNLESS_CANCELLED).unwrap();
    order(&mut program, "Cancel", "09:00:00", "o-0");
    order(&mut program, "Order", "10:00:00", "o-1");
    assert!(order(&mut program, "Order", "14:30:00", "o-3").is_empty());
    // The acknowledgements' clock passes o-1's deadline; the
    // cancellations' is still at 09:00.
    assert!(order(&mut program, "Ack", "14:30:00", "o-9").is_empty());
    assert!(order(&mut program, "Cancel", "13:00:00", "o-1").is_empty());
    assert!(order(&mut program, "Cancel", "18:00:00", "o-9").is_empty());
    // o-3's deadline, 18:30, is past the end of the input: not raised.
    assert!(program.end_of_input().unwrap().is_empty());
}

/// The same on a stream without `partition_by`: a C stamped after the
/// `within`, arriving before a late B stamped inside it, cancels nothing,
/// and the B completes the run.
#[test]
fn a_cancellation_past_the_deadline_cancels_nothing_without_a_partition() {
    let vpl = "stream S = A as a -> B as b\n    .within(10s)\n    .not(C)\n    \
               .watermark(out_of_order: 30s)\n    .emit(k: a.k)\n";
    let mut program = Program::compile(vpl).unwrap();
    let mut out = Vec::new();
    for (event_type, secs) in [("A", 0), ("C", 12), ("B", 5)] {
        let json = format!(
            r#"{{"ts": {}, "k": 1}}"#,
            1_700_000_000_000_i64 + secs * 1000
        );
        out.extend(feed(&mut program, event_type, &json));
    }
    out.extend(program.end_of_input().unwrap().iter().map(|e| e.to_json()));
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(out[0]["k"], 1, "{out:?}");
}

/// A cancellation stamped after the deadline comes too late, even when the
/// absence is still waiting for the clock of an acknowledgement.
#[test]
fn a_cancellation_past_the_deadline_cancels_nothing() {
    let mut program = Program::compile(UNLESS_CANCELLED).unwrap();
    order(&mut program, "Ack", "09:00:00", "o-0");
    order(&mut program, "Order", "10:00:00", "o-1");
    assert!(order(&mut program, "Cancel", "15:00:00", "o-1").is_empty());
    let out = order(&mut program, "Ack", "16:00:00", "o-9");
    let orders: Vec<_> = out.iter().map(|e| e["order"].clone()).collect();
    assert_eq!(orders, vec![serde_json::json!("o-1")], "{out:?}");
}
