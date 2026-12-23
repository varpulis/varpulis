//! Integration tests for the pipeline trace/explain mode.

mod common;

use std::sync::mpsc;

use common::Engine;
use varpulis_core::ast::Program;
use varpulis_runtime::engine::trace::TraceEntry;
use varpulis_runtime::event::Event;

fn parse_program(source: &str) -> Program {
    varpulis_parser::parse(source).expect("Failed to parse")
}

#[test]
fn test_trace_records_stream_match_for_filter_pipeline() {
    let source = r"
        event Tick:
            price: float

        stream HighTick = Tick
            .where(price > 100.0)
            .emit(price: price)
    ";

    let program = parse_program(source);
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();
    engine.set_trace_enabled(true);

    // Send event that passes the filter
    let tick = Event::new("Tick").with_field("price", 150.0);
    engine.process(tick).unwrap();

    let entries = engine.drain_trace();
    assert!(!entries.is_empty(), "trace should have entries");

    // First entry should be StreamMatched
    let matched = entries
        .iter()
        .find(|e| matches!(e, TraceEntry::StreamMatched { .. }));
    assert!(matched.is_some(), "should have a StreamMatched entry");
    if let Some(TraceEntry::StreamMatched {
        stream_name,
        event_type,
    }) = matched
    {
        assert_eq!(stream_name, "HighTick");
        assert_eq!(event_type, "Tick");
    }

    // Should have an EventEmitted entry (filter passed, emit produced output)
    let emitted = entries
        .iter()
        .find(|e| matches!(e, TraceEntry::EventEmitted { .. }));
    assert!(emitted.is_some(), "should have an EventEmitted entry");
}

#[test]
fn test_trace_records_filter_block() {
    let source = r"
        event Tick:
            price: float

        stream HighTick = Tick
            .where(price > 100.0)
            .emit(price: price)
    ";

    let program = parse_program(source);
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();
    engine.set_trace_enabled(true);

    // Send event that does NOT pass the filter
    let tick = Event::new("Tick").with_field("price", 50.0);
    engine.process(tick).unwrap();

    let entries = engine.drain_trace();
    assert!(
        !entries.is_empty(),
        "trace should have entries even on filter block"
    );

    // Should still have StreamMatched (the event was routed)
    let matched = entries
        .iter()
        .any(|e| matches!(e, TraceEntry::StreamMatched { .. }));
    assert!(matched, "should have StreamMatched entry");

    // Filter should report BLOCK (passed=false)
    let filter_entry = entries
        .iter()
        .find(|e| matches!(e, TraceEntry::OperatorResult { passed: false, .. }));
    assert!(
        filter_entry.is_some(),
        "should have OperatorResult with passed=false"
    );

    // Should NOT have any EventEmitted (filter blocked)
    let emitted = entries
        .iter()
        .any(|e| matches!(e, TraceEntry::EventEmitted { .. }));
    assert!(!emitted, "should not have EventEmitted when filter blocks");
}

#[test]
fn test_trace_records_sequence_pattern_state() {
    let source = r#"
        stream OrderPayment = Order
            -> Payment as payment
            .emit(status: "matched")
    "#;

    let program = parse_program(source);
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();
    engine.set_trace_enabled(true);

    // First event starts a partial run
    let order = Event::new("Order").with_field("id", 1i64);
    engine.process(order).unwrap();

    let entries = engine.drain_trace();
    let pattern = entries
        .iter()
        .find(|e| matches!(e, TraceEntry::PatternState { .. }));
    assert!(
        pattern.is_some(),
        "should have PatternState entry after first sequence event"
    );

    // Second event completes the sequence
    let payment = Event::new("Payment").with_field("order_id", 1i64);
    engine.process(payment).unwrap();

    let entries = engine.drain_trace();
    // Should have emitted event
    let emitted = entries
        .iter()
        .any(|e| matches!(e, TraceEntry::EventEmitted { .. }));
    assert!(emitted, "should have EventEmitted after sequence completes");
}

/// What each entry says, in a few words.
fn said(entries: &[TraceEntry]) -> Vec<String> {
    let entry = |entry: &TraceEntry| match entry {
        TraceEntry::StreamMatched {
            stream_name,
            event_type,
        } => format!("{stream_name} reads {event_type}"),
        TraceEntry::OperatorResult {
            stream_name,
            op_name,
            passed,
            detail,
        } => {
            let detail = detail
                .as_deref()
                .map_or(String::new(), |d| format!(": {d}"));
            format!("{stream_name} {op_name} {passed}{detail}")
        }
        TraceEntry::PatternState {
            stream_name,
            active_runs,
            completed,
        } => format!("{stream_name} {active_runs} open, {completed} complete"),
        TraceEntry::EventEmitted {
            stream_name,
            fields,
        } => format!("{stream_name} gives {fields:?}"),
        other => format!("{other:?}"),
    };
    entries.iter().map(entry).collect()
}

/// What the clocks close leaves its entries too, a window and an absence,
/// before those of the event that moved them, and at the end of the input:
/// from the operator that closed on, which gave what it held.
#[test]
fn what_the_clocks_close_leaves_entries() {
    let program = parse_program(
        "event Login:\n    k: int\n
stream Load = Login
    .where(k > 0)
    .window(10s)
    .aggregate(n: count())
    .having(n > 1)
    .emit(n: n)

pattern Alone = Login as l -> NOT Login within 5s

stream Quiet = Alone.emit(k: l.k)
",
    );
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();
    engine.set_trace_enabled(true);
    let at = |secs: i64| chrono::DateTime::from_timestamp(1_600_000_000 + secs, 0).unwrap();
    let mut feed = |k: i64, secs: i64| {
        let login = Event::new("Login")
            .with_field("k", k)
            .with_timestamp(at(secs));
        engine.process(login).unwrap();
        said(&engine.drain_trace())
    };
    let reads = |open: usize| {
        [
            "Load reads Login".to_string(),
            "Load Filter false".to_string(),
            "Load Window false: window not yet full".to_string(),
            "Load Aggregate false".to_string(),
            "Load Having false".to_string(),
            "Quiet reads Login".to_string(),
            format!("Quiet {open} open, 0 complete"),
        ]
    };
    assert_eq!(feed(1, 0), reads(1));
    assert_eq!(feed(2, 3), reads(1));
    let mut closed = vec![
        "Quiet 0 open, 1 complete".to_string(),
        "Quiet gives [(\"k\", \"2\")]".to_string(),
        "Load Window true".to_string(),
        "Load Aggregate true".to_string(),
        "Load Having true".to_string(),
        "Load gives [(\"n\", \"2\")]".to_string(),
    ];
    closed.extend(reads(1));
    assert_eq!(feed(3, 20), closed);
    engine.flush_end_of_input().unwrap();
    assert_eq!(
        said(&engine.drain_trace()),
        [
            "Load Window true",
            "Load Aggregate false",
            "Load Having false"
        ]
    );
}

/// A run is open while an event it needs can come: until the clock of its
/// step has passed its deadline, and that of the latest time read has too.
#[test]
fn a_run_is_open_until_the_clock_of_its_step_has_passed_its_end() {
    for by_key in ["", "\n    .partition_by(k)"] {
        let program = parse_program(&format!(
            "stream Pair = A as a -> B where v > a.v as b
    .within(10s){by_key}
    .emit(k: a.k)
"
        ));
        let (tx, _rx) = mpsc::channel();
        let mut engine = Engine::new(tx);
        engine.load(&program).unwrap();
        engine.set_trace_enabled(true);
        let mut open = |ty: &str, v: i64, secs: i64| {
            let at = chrono::DateTime::from_timestamp(1_600_000_000 + secs, 0).unwrap();
            let event = Event::new(ty).with_field("k", 1).with_field("v", v);
            engine.process(event.with_timestamp(at)).unwrap();
            let entries = engine.drain_trace();
            let open = entries.iter().find_map(|entry| match entry {
                TraceEntry::PatternState { active_runs, .. } => Some(*active_runs),
                _ => None,
            });
            open.unwrap()
        };
        assert_eq!(open("A", 5, 0), 1);
        // Past the end of the first, whose B can still come.
        assert_eq!(open("A", 5, 20), 2);
        assert_eq!(open("B", 0, 10), 2);
        // No B at 10 s or before comes any more.
        assert_eq!(open("B", 0, 11), 1);
        assert_eq!(open("B", 0, 30), 1);
        assert_eq!(open("B", 0, 31), 0);
    }
}

/// A trace says of a stream with a `.to()` in its middle what it says of the
/// stream without it: whether its results passed each filter, and the event
/// its `.emit()` made. What the `.to()` takes is no entry, and without an
/// `.emit()` nothing is emitted.
#[test]
fn a_to_in_the_middle_of_a_stream_changes_nothing_its_trace_says() {
    let said = |to: &str, emit: &str, n: i64| -> Vec<String> {
        let program = parse_program(&format!(
            "connector Bus = nats(url: \"nats://h\")\n\n\
             stream S = T{to}\n    .where(n > 1)\n    .print(n){emit}\n"
        ));
        let (tx, results) = mpsc::channel();
        let mut engine = Engine::new(tx);
        engine.load(&program).unwrap();
        engine.set_trace_enabled(true);
        engine.process(Event::new("T").with_field("n", n)).unwrap();
        // The `.to()` takes the event, whatever the filter says of it.
        let by_the_to = usize::from(!to.is_empty());
        assert!(results.try_iter().count() >= by_the_to);
        let entries = engine.drain_trace().into_iter().map(|entry| match entry {
            TraceEntry::StreamMatched {
                stream_name,
                event_type,
            } => format!("{stream_name} reads {event_type}"),
            TraceEntry::OperatorResult {
                op_name, passed, ..
            } => format!("{op_name}: {passed}"),
            TraceEntry::PatternState { completed, .. } => format!("{completed} completed"),
            TraceEntry::EventEmitted { fields, .. } => format!("emits {fields:?}"),
            other => format!("{other:?}"),
        });
        entries.collect()
    };
    let (to, emit) = ("\n    .to(Bus)", "\n    .emit(m: n)");
    for to in ["", to] {
        assert_eq!(said(to, emit, 1), ["S reads T", "Filter: false"]);
        assert_eq!(
            said(to, emit, 2),
            ["S reads T", "Filter: true", "emits [(\"m\", \"2\")]"]
        );
        assert_eq!(said(to, "", 2), ["S reads T", "Filter: true"]);
    }
}

/// A trace writes the fields of the event that the host gets, a match that an
/// `.emit()` with no field outputs as any other.
#[test]
fn a_trace_writes_the_fields_of_a_match_that_goes_out() {
    let program = parse_program("stream S = A as a -> B as b\n    .partition_by(k)\n    .emit()\n");
    let (tx, results) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();
    engine.set_trace_enabled(true);
    for (ty, second) in [("A", 0), ("B", 2)] {
        let at = chrono::DateTime::from_timestamp(second, 0).unwrap();
        let event = Event::new_at(ty, at).with_field("k", "x");
        engine.process(event).unwrap();
    }
    let written = engine
        .drain_trace()
        .into_iter()
        .find_map(|entry| match entry {
            TraceEntry::EventEmitted { fields, .. } => Some(fields),
            _ => None,
        });
    let written: Vec<String> = written.unwrap().into_iter().map(|(name, _)| name).collect();
    let given = results.recv().unwrap();
    assert!(given.data.keys().map(|name| &**name).eq(written.iter()));
    assert_eq!(
        written.join(" "),
        "stream match_duration_ms match_count match_rate a_k a_timestamp a_event_type \
         b_k b_timestamp b_event_type k"
    );
}

#[test]
fn test_trace_disabled_produces_no_entries() {
    let source = r"
        event Tick:
            price: float

        stream HighTick = Tick
            .where(price > 100.0)
            .emit(price: price)
    ";

    let program = parse_program(source);
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();
    // Do NOT enable trace

    let tick = Event::new("Tick").with_field("price", 150.0);
    engine.process(tick).unwrap();

    let entries = engine.drain_trace();
    assert!(
        entries.is_empty(),
        "trace should produce no entries when disabled"
    );
}

#[test]
fn test_trace_no_matching_stream() {
    let source = r"
        event Tick:
            price: float

        stream HighTick = Tick
            .where(price > 100.0)
            .emit(price: price)
    ";

    let program = parse_program(source);
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();
    engine.set_trace_enabled(true);

    // Send an event type that doesn't match any stream
    let unknown = Event::new("Unknown").with_field("x", 1i64);
    engine.process(unknown).unwrap();

    let entries = engine.drain_trace();
    // No stream matched, so no trace entries
    assert!(
        entries.is_empty(),
        "no entries when event matches no stream"
    );
}

#[test]
fn test_trace_drain_clears_entries() {
    let source = r"
        event Tick:
            price: float

        stream HighTick = Tick
            .emit(price: price)
    ";

    let program = parse_program(source);
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();
    engine.set_trace_enabled(true);

    let tick1 = Event::new("Tick").with_field("price", 100.0);
    engine.process(tick1).unwrap();
    let entries1 = engine.drain_trace();
    assert!(!entries1.is_empty());

    // Second drain before processing another event should be empty
    let entries_empty = engine.drain_trace();
    assert!(entries_empty.is_empty(), "drain should clear entries");

    // Process another event
    let tick2 = Event::new("Tick").with_field("price", 200.0);
    engine.process(tick2).unwrap();
    let entries2 = engine.drain_trace();
    assert!(!entries2.is_empty(), "new entries after second event");
}
