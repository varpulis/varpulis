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

/// A trace writes of an emitted event what the host gets of it: a match that
/// an `.emit()` with no field outputs has the fields of its steps, its key and
/// its own, and not what it holds for the streams below alone.
#[test]
fn a_trace_writes_the_fields_that_go_out() {
    let program = parse_program("stream S = A as a -> B as b\n    .partition_by(k)\n    .emit()\n");
    let (tx, results) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();
    engine.set_trace_enabled(true);
    for ty in ["A", "B"] {
        let event = Event::new(ty).with_field("k", "x");
        engine.process(event).unwrap();
    }
    let written = engine
        .drain_trace()
        .into_iter()
        .find_map(|entry| match entry {
            TraceEntry::EventEmitted { fields, .. } => Some(fields),
            _ => None,
        });
    let mut written: Vec<String> = written.unwrap().into_iter().map(|(name, _)| name).collect();
    let given = results.recv().unwrap();
    let mut given: Vec<String> = given.data.keys().map(ToString::to_string).collect();
    written.sort();
    given.sort();
    assert_eq!(written, given);
    let own = |name: &&String| ["k", "a_k", "b_event_type"].contains(&name.as_str());
    assert_eq!(given.iter().filter(own).count(), 3, "{given:?}");
    assert!(
        !given.iter().any(|name| name.starts_with("_count_")),
        "{given:?}"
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
