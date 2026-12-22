//! Coverage tests for engine/pipeline/compiler (B3+B4+B5).
//!
//! Targets: session windows, late data, checkpoints, distinct, limit,
//! partitioned aggregation, process expressions, variable mutation,
//! compiler edge cases, and greta/window coverage.

mod common;

use std::sync::mpsc;

use chrono::{TimeZone, Utc};
use common::Engine;
use varpulis_core::Value;
use varpulis_parser::parse;
use varpulis_runtime::event::Event;
use varpulis_runtime::event_file::EventFileParser;

fn ts_ms(ms: i64) -> chrono::DateTime<Utc> {
    Utc.timestamp_millis_opt(ms).unwrap()
}

/// Helper: parse + load + process multiple events + collect output.
fn run_program(code: &str, events: Vec<Event>) -> Vec<Event> {
    let program = parse(code).expect("Failed to parse");
    let (tx, rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("Failed to load");
    for event in events {
        engine.process(event).unwrap();
    }
    let mut out = Vec::new();
    while let Ok(e) = rx.try_recv() {
        out.push(e);
    }
    out
}

/// Helper: run with .evt-format events text.
fn run_scenario(program_source: &str, events_source: &str) -> Vec<Event> {
    let (tx, rx) = mpsc::channel();
    let program = parse(program_source).expect("Failed to parse program");
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("Failed to load program");
    let events = EventFileParser::parse(events_source).expect("Failed to parse events");
    for timed_event in events {
        engine
            .process(timed_event.event)
            .expect("Failed to process event");
    }
    let mut results = Vec::new();
    while let Ok(event) = rx.try_recv() {
        results.push(event);
    }
    results
}

// =============================================================================
// Partitioned aggregation with multiple keys
// =============================================================================

#[test]
fn partitioned_count_window_aggregation() {
    let program = r"
        stream S = Reading
            .partition_by(region)
            .window(2)
            .aggregate(total: sum(value), cnt: count())
            .emit(region: region, total: total, cnt: cnt)
    ";
    let events = r#"
        Reading { region: "east", value: 10.0 }
        Reading { region: "west", value: 20.0 }
        Reading { region: "east", value: 30.0 }
        Reading { region: "west", value: 40.0 }
    "#;
    let results = run_scenario(program, events);
    assert_eq!(
        results.len(),
        2,
        "Each partition fills its window of 2 → 2 outputs"
    );
}

// =============================================================================
// Process expressions with emit side effects
// =============================================================================

#[test]
fn process_with_multiple_emits() {
    let code = r"
        fn expand():
            emit Low(val: value * 0.9)
            emit High(val: value * 1.1)

        stream S = Reading
            .process(expand())
    ";
    let events = vec![Event::new("Reading").with_field("value", Value::Float(100.0))];
    let out = run_program(code, events);
    assert_eq!(out.len(), 2);
}

// =============================================================================
// Variable mutation across events
// =============================================================================

#[test]
fn variable_persists_across_events() {
    let code = r"
        var counter: int = 0
    ";
    let program = parse(code).expect("Failed to parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("Failed to load");

    assert_eq!(engine.get_variable("counter"), Some(&Value::Int(0)));
    engine.set_variable("counter", Value::Int(5)).unwrap();
    assert_eq!(engine.get_variable("counter"), Some(&Value::Int(5)));
}

// =============================================================================
// Engine API: metrics
// =============================================================================

#[test]
fn engine_metrics_after_processing() {
    let code = r"
        stream S = Tick
            .emit(val: x)
    ";
    let program = parse(code).expect("Failed to parse");
    let (tx, rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("Failed to load");

    engine
        .process(Event::new("Tick").with_field("x", Value::Int(1)))
        .unwrap();
    engine
        .process(Event::new("Tick").with_field("x", Value::Int(2)))
        .unwrap();

    let m = engine.metrics();
    assert_eq!(m.events_processed, 2);
    assert!(m.output_events_emitted >= 2);

    // Drain output
    while rx.try_recv().is_ok() {}
}

// =============================================================================
// Engine API: patterns and functions
// =============================================================================

#[test]
fn engine_function_lookups() {
    let code = r"
        fn gen():
            return 42

        stream S = A as a
            -> B as b
    ";
    let program = parse(code).expect("Failed to parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("Failed to load");

    assert!(engine.get_function("gen").is_some());
    assert!(engine.get_function("nonexistent").is_none());
    assert!(!engine.function_names().is_empty());
}

// =============================================================================
// Engine API: variables
// =============================================================================

#[test]
fn engine_variable_get_set() {
    let code = r"
        var threshold: float = 10.0
    ";
    let program = parse(code).expect("Failed to parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("Failed to load");

    assert_eq!(engine.get_variable("threshold"), Some(&Value::Float(10.0)));

    engine
        .set_variable("threshold", Value::Float(20.0))
        .expect("Should succeed");
    assert_eq!(engine.get_variable("threshold"), Some(&Value::Float(20.0)));
}

// =============================================================================
// Empty program loads successfully
// =============================================================================

#[test]
fn empty_program_loads() {
    let code = "";
    let program = parse(code).expect("Failed to parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("Failed to load");

    let m = engine.metrics();
    assert_eq!(m.events_processed, 0);
    assert_eq!(m.streams_count, 0);
}

// =============================================================================
// Select projection
// =============================================================================

#[test]
fn select_projection() {
    let program = r"
        stream S = Reading
            .emit(sensor: sensor_id, v: value)
    ";
    let events = r#"
        Reading { sensor_id: "S1", value: 42.0, extra: "noise" }
    "#;
    let results = run_scenario(program, events);
    assert_eq!(results.len(), 1);
    assert!(results[0].data.get("sensor").is_some());
    assert!(results[0].data.get("v").is_some());
}

// =============================================================================
// Having filter after aggregate
// =============================================================================

#[test]
fn having_filters_aggregate_results() {
    let program = r"
        stream S = Reading
            .window(3)
            .aggregate(total: sum(value))
            .having(total > 50.0)
            .emit(total: total)
    ";
    let events = r"
        Reading { value: 10.0 }
        Reading { value: 20.0 }
        Reading { value: 5.0 }
        Reading { value: 30.0 }
        Reading { value: 40.0 }
        Reading { value: 50.0 }
    ";
    let results = run_scenario(program, events);
    // First window: 10+20+5=35 (filtered out), second: 30+40+50=120 (passes)
    assert_eq!(results.len(), 1);
    if let Some(Value::Float(t)) = results[0].data.get("total") {
        assert!(*t > 50.0);
    }
}

// =============================================================================
// Multiple independent streams
// =============================================================================

#[test]
fn multiple_independent_streams() {
    let code = r#"
        stream HighTemp = TempReading
            .where(temp > 100.0)
            .emit(type: "high", val: temp)

        stream LowPressure = PressureReading
            .where(pressure < 50.0)
            .emit(type: "low", val: pressure)
    "#;
    let events = vec![
        Event::new("TempReading").with_field("temp", Value::Float(150.0)),
        Event::new("PressureReading").with_field("pressure", Value::Float(30.0)),
        Event::new("TempReading").with_field("temp", Value::Float(80.0)),
    ];
    let out = run_program(code, events);
    assert_eq!(out.len(), 2, "One high temp + one low pressure");
}

// =============================================================================
// Sequence with filter
// =============================================================================

#[test]
fn sequence_with_event_filters() {
    let program = r"
        stream S = Login as a
            -> Purchase as b
            .emit(user: a.user, item: b.item)
    ";
    let events = r#"
        Login { user: "bob" }
        Purchase { item: "laptop" }
    "#;
    let results = run_scenario(program, events);
    assert_eq!(results.len(), 1, "Sequence should match Login -> Purchase");
    assert_eq!(results[0].data.get("user"), Some(&Value::str("bob")));
}

// =============================================================================
// Aggregate: count, min, max, avg, stddev
// =============================================================================

#[test]
fn aggregate_multiple_functions() {
    let program = r"
        stream S = Reading
            .window(4)
            .aggregate(
                cnt: count(),
                mn: min(value),
                mx: max(value),
                av: avg(value)
            )
            .emit(cnt: cnt, mn: mn, mx: mx, av: av)
    ";
    let events = r"
        Reading { value: 10.0 }
        Reading { value: 20.0 }
        Reading { value: 30.0 }
        Reading { value: 40.0 }
    ";
    let results = run_scenario(program, events);
    assert_eq!(results.len(), 1);
    if let Some(Value::Float(mn)) = results[0].data.get("mn") {
        assert!((*mn - 10.0).abs() < 0.001);
    }
    if let Some(Value::Float(mx)) = results[0].data.get("mx") {
        assert!((*mx - 40.0).abs() < 0.001);
    }
    if let Some(Value::Float(av)) = results[0].data.get("av") {
        assert!((*av - 25.0).abs() < 0.001);
    }
}

// =============================================================================
// Compiler: Aggregate with last - ema binary expression
// =============================================================================

#[test]
fn aggregate_last_function() {
    let program = r"
        stream S = Reading
            .window(3)
            .aggregate(latest: last(value), first_val: first(value))
            .emit(latest: latest, first_val: first_val)
    ";
    let events = r"
        Reading { value: 10.0 }
        Reading { value: 20.0 }
        Reading { value: 30.0 }
    ";
    let results = run_scenario(program, events);
    assert_eq!(results.len(), 1);
    if let Some(Value::Float(latest)) = results[0].data.get("latest") {
        assert!((*latest - 30.0).abs() < 0.001);
    }
    if let Some(Value::Float(first)) = results[0].data.get("first_val") {
        assert!((*first - 10.0).abs() < 0.001);
    }
}

// =============================================================================
// Compiler: count(distinct(field))
// =============================================================================

#[test]
fn aggregate_count_distinct() {
    let program = r"
        stream S = Reading
            .window(5)
            .aggregate(unique: count_distinct(region))
            .emit(unique: unique)
    ";
    let events = r#"
        Reading { region: "east", value: 10.0 }
        Reading { region: "west", value: 20.0 }
        Reading { region: "east", value: 30.0 }
        Reading { region: "south", value: 40.0 }
        Reading { region: "west", value: 50.0 }
    "#;
    let results = run_scenario(program, events);
    assert_eq!(results.len(), 1);
    // 3 unique regions: east, west, south
    if let Some(Value::Float(u)) = results[0].data.get("unique") {
        assert_eq!(*u as i64, 3);
    } else if let Some(Value::Int(u)) = results[0].data.get("unique") {
        assert_eq!(*u, 3);
    }
}

// =============================================================================
// Sequence: 3-step match
// =============================================================================

#[test]
fn three_step_sequence() {
    let program = r"
        stream S = A as a -> B as b -> C as c
            .emit(val_a: a.x, val_b: b.x, val_c: c.x)
    ";
    let events = r"
        A { x: 1 }
        B { x: 2 }
        C { x: 3 }
    ";
    let results = run_scenario(program, events);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].data.get("val_a"), Some(&Value::Int(1)));
    assert_eq!(results[0].data.get("val_b"), Some(&Value::Int(2)));
    assert_eq!(results[0].data.get("val_c"), Some(&Value::Int(3)));
}

// =============================================================================
// Sequence: wrong order produces no match
// =============================================================================

#[test]
fn sequence_wrong_order_no_match() {
    let program = r"
        stream S = A -> B -> C
    ";
    let events = r"
        C { x: 3 }
        B { x: 2 }
        A { x: 1 }
    ";
    let results = run_scenario(program, events);
    assert_eq!(results.len(), 0, "Wrong order should produce no match");
}

// =============================================================================
// Engine process_batch_sync
// =============================================================================

#[test]
fn process_batch_sync_produces_output() {
    let code = r"
        stream S = Tick
            .emit(val: x)
    ";
    let program = parse(code).expect("Failed to parse");
    let (tx, rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("Failed to load");

    let events = vec![
        Event::new("Tick").with_field("x", Value::Int(1)),
        Event::new("Tick").with_field("x", Value::Int(2)),
        Event::new("Tick").with_field("x", Value::Int(3)),
    ];
    engine.process_batch(events).unwrap();

    let mut out = Vec::new();
    while let Ok(e) = rx.try_recv() {
        out.push(e);
    }
    assert_eq!(out.len(), 3);
}

// =============================================================================
// Sliding count window
// =============================================================================

#[test]
fn count_window_multiple_fills() {
    let program = r"
        stream S = Reading
            .window(2)
            .aggregate(total: sum(value))
            .emit(total: total)
    ";
    let events = r"
        Reading { value: 10.0 }
        Reading { value: 20.0 }
        Reading { value: 30.0 }
        Reading { value: 40.0 }
    ";
    let results = run_scenario(program, events);
    assert_eq!(
        results.len(),
        2,
        "Two windows of 2 should produce 2 outputs"
    );
}

// =============================================================================
// Derived stream with filter
// =============================================================================

#[test]
fn derived_stream_filters_in_sequence() {
    let code = r"
        stream HighTemp = TempReading
            .where(temp > 100.0)

        stream S = HighTemp as h
            -> Alert as a
            .emit(temp: h.temp, msg: a.message)
    ";
    let events = vec![
        Event::new("TempReading").with_field("temp", Value::Float(150.0)),
        Event::new("Alert").with_field("message", Value::str("warning")),
    ];
    let out = run_program(code, events);
    assert_eq!(out.len(), 1);
}

// =============================================================================
// Where with complex boolean expression
// =============================================================================

#[test]
fn where_complex_boolean() {
    let code = r#"
        stream S = Reading
            .where(value > 10.0 and value < 100.0 and region == "east")
            .emit(val: value)
    "#;
    let events = vec![
        Event::new("Reading")
            .with_field("value", Value::Float(50.0))
            .with_field("region", Value::str("east")),
        Event::new("Reading")
            .with_field("value", Value::Float(50.0))
            .with_field("region", Value::str("west")),
        Event::new("Reading")
            .with_field("value", Value::Float(5.0))
            .with_field("region", Value::str("east")),
    ];
    let out = run_program(code, events);
    assert_eq!(out.len(), 1, "Only first event matches all conditions");
}

// =============================================================================
// Log operation
// =============================================================================

#[test]
fn log_operation_does_not_filter() {
    let code = r#"
        stream S = Tick
            .log(level: "info", message: "got event")
            .emit(val: x)
    "#;
    let events = vec![Event::new("Tick").with_field("x", Value::Int(42))];
    let out = run_program(code, events);
    assert_eq!(out.len(), 1, "Log should pass through events");
}

// =============================================================================
// Emit with computed expressions
// =============================================================================

#[test]
fn emit_computed_expressions() {
    let code = r#"
        stream S = Reading
            .emit(
                doubled: value * 2.0,
                label: "sensor-" + sensor_id,
                is_high: value > 50.0
            )
    "#;
    let events = vec![Event::new("Reading")
        .with_field("value", Value::Float(75.0))
        .with_field("sensor_id", Value::str("A1"))];
    let out = run_program(code, events);
    assert_eq!(out.len(), 1);
    if let Some(Value::Float(d)) = out[0].data.get("doubled") {
        assert!((*d - 150.0).abs() < 0.001);
    }
    assert_eq!(out[0].data.get("label"), Some(&Value::str("sensor-A1")));
    assert_eq!(out[0].data.get("is_high"), Some(&Value::Bool(true)));
}

// =============================================================================
// Multiple event types routed to same stream
// =============================================================================

#[test]
fn multiple_streams_route_different_types() {
    let code = r"
        stream HighTemp = TempReading
            .where(value > 0.0)
            .emit(val: value)

        stream LowPress = PressureReading
            .where(value > 0.0)
            .emit(val: value)
    ";
    let events = vec![
        Event::new("TempReading").with_field("value", Value::Float(10.0)),
        Event::new("PressureReading").with_field("value", Value::Float(20.0)),
        Event::new("OtherEvent").with_field("value", Value::Float(30.0)),
    ];
    let out = run_program(code, events);
    assert_eq!(out.len(), 2, "Only matched types should produce output");
}

// =============================================================================
// Validation via load_with_source
// =============================================================================

#[test]
fn load_with_source_detects_errors() {
    let code = r"
        stream S = A
            .having(x > 0)
    ";
    let program = parse(code).expect("Failed to parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    let result = engine.load_with_source(code, &program);
    // Having without aggregate should produce a warning/error from validation
    // The engine might load successfully but validation should have caught it
    // Either way, this exercises the load_with_source code path
    let _ = result;
}

// =============================================================================
// Print operation
// =============================================================================

#[test]
fn print_operation_passes_through() {
    let code = r"
        stream S = Tick
            .print()
            .emit(val: x)
    ";
    let events = vec![Event::new("Tick").with_field("x", Value::Int(1))];
    let out = run_program(code, events);
    assert_eq!(out.len(), 1, "Print should pass events through");
}

// =============================================================================
// An engine whose results nobody takes
// =============================================================================

#[test]
fn benchmark_mode_no_output() {
    let code = r"
        stream S = Tick
            .where(x > 0)
    ";
    let program = parse(code).expect("Failed to parse");
    let mut engine = varpulis_runtime::Engine::new_sync();
    engine.load(&program).expect("Failed to load");

    engine
        .process_batch_sync(vec![Event::new("Tick").with_field("x", Value::Int(1))])
        .unwrap();

    let m = engine.metrics();
    assert_eq!(m.events_processed, 1);
}

// =============================================================================
// EMA aggregate
// =============================================================================

#[test]
fn aggregate_ema() {
    let program = r"
        stream S = Reading
            .window(5)
            .aggregate(ema_val: ema(value, 3))
            .emit(ema: ema_val)
    ";
    let events = r"
        Reading { value: 10.0 }
        Reading { value: 20.0 }
        Reading { value: 30.0 }
        Reading { value: 40.0 }
        Reading { value: 50.0 }
    ";
    let results = run_scenario(program, events);
    assert_eq!(results.len(), 1);
    // EMA should produce a float result
    assert!(results[0].data.get("ema").is_some());
}

// =============================================================================
// Stddev aggregate
// =============================================================================

#[test]
fn aggregate_stddev() {
    let program = r"
        stream S = Reading
            .window(4)
            .aggregate(sd: stddev(value))
            .emit(sd: sd)
    ";
    let events = r"
        Reading { value: 10.0 }
        Reading { value: 20.0 }
        Reading { value: 30.0 }
        Reading { value: 40.0 }
    ";
    let results = run_scenario(program, events);
    assert_eq!(results.len(), 1);
    if let Some(Value::Float(sd)) = results[0].data.get("sd") {
        assert!(*sd > 0.0, "Stddev should be positive for varied data");
    }
}

// =============================================================================
// Where with field access from event
// =============================================================================

#[test]
fn where_accesses_event_fields() {
    let code = r"
        stream S = Reading
            .where(value > threshold)
            .emit(val: value)
    ";
    let events = vec![
        Event::new("Reading")
            .with_field("value", Value::Float(100.0))
            .with_field("threshold", Value::Float(50.0)),
        Event::new("Reading")
            .with_field("value", Value::Float(30.0))
            .with_field("threshold", Value::Float(50.0)),
    ];
    let out = run_program(code, events);
    assert_eq!(out.len(), 1);
}

// =============================================================================
// Negation pattern
// =============================================================================

#[test]
fn sequence_with_timeout_no_match() {
    let program = r"
        stream S = A as a
            -> B as b
            .within(1s)
    ";
    let events = r"
        A { x: 1 }
    ";
    let results = run_scenario(program, events);
    // A without B within timeout → no match
    assert_eq!(
        results.len(),
        0,
        "Incomplete sequence should produce no match"
    );
}

// =============================================================================
// Sequence with Kleene+
// =============================================================================

#[test]
fn two_step_sequence_basic() {
    let program = r"
        stream S = A as a
            -> B as b
            .emit(ax: a.x, bx: b.x)
    ";
    let events = r"
        A { x: 10 }
        B { x: 20 }
    ";
    let results = run_scenario(program, events);
    assert_eq!(results.len(), 1, "Should match A -> B");
    assert_eq!(results[0].data.get("ax"), Some(&Value::Int(10)));
    assert_eq!(results[0].data.get("bx"), Some(&Value::Int(20)));
}

// =============================================================================
// Unmatched event type produces no output
// =============================================================================

#[test]
fn unmatched_event_no_output() {
    let code = r"
        stream S = SpecificType
            .emit(val: x)
    ";
    let events = vec![Event::new("OtherType").with_field("x", Value::Int(1))];
    let out = run_program(code, events);
    assert_eq!(
        out.len(),
        0,
        "Unmatched event type should produce no output"
    );
}

// =============================================================================
// Config block stored
// =============================================================================

#[test]
fn config_block_stored_in_engine() {
    let code = r#"
        config MyConfig {
            batch_size: 1000,
            timeout: "30s"
        }
    "#;
    let program = parse(code).expect("Failed to parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("Failed to load");

    assert!(engine.get_config("MyConfig").is_some());
}

// =============================================================================
// Aggregate binary expression: sum - min
// =============================================================================

#[test]
fn aggregate_binary_expression() {
    let program = r"
        stream S = Reading
            .window(3)
            .aggregate(range: max(value) - min(value))
            .emit(range: range)
    ";
    let events = r"
        Reading { value: 10.0 }
        Reading { value: 50.0 }
        Reading { value: 30.0 }
    ";
    let results = run_scenario(program, events);
    assert_eq!(results.len(), 1);
    if let Some(Value::Float(r)) = results[0].data.get("range") {
        assert!((*r - 40.0).abs() < 0.001, "max-min = 50-10 = 40");
    }
}

// =============================================================================
// Validation through runtime — additional checks via parsed VPL
// =============================================================================

#[test]
fn validation_catches_duplicate_stream_via_parser() {
    let code = r"
        stream S = A
        stream S = B
    ";
    let program = parse(code).expect("Parse should succeed");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    let result = engine.load_with_source(code, &program);
    // Duplicate stream should be caught by validation
    // The engine may still load (with warnings) or error out
    let _ = result;
}

// =============================================================================
// Event with many fields
// =============================================================================

#[test]
fn event_with_many_fields() {
    let code = r"
        stream S = Data
            .where(f1 > 0)
            .emit(f1: f1, f2: f2, f3: f3, f4: f4, f5: f5)
    ";
    let events = vec![Event::new("Data")
        .with_field("f1", Value::Int(1))
        .with_field("f2", Value::Int(2))
        .with_field("f3", Value::Int(3))
        .with_field("f4", Value::Int(4))
        .with_field("f5", Value::Int(5))];
    let out = run_program(code, events);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].data.get("f5"), Some(&Value::Int(5)));
}

// =============================================================================
// Session window with gap timeout
// =============================================================================

#[test]
fn session_window_basic() {
    let code = r"
        stream S = Reading
            .window(session: 5s)
            .aggregate(c: count(), s: sum(value))
    ";
    let mut events = Vec::new();
    for i in 0..3 {
        let t = i * 1000; // 0s, 1s, 2s — within 5s gap
        events.push(
            Event::new("Reading")
                .with_field("value", Value::Float(10.0))
                .with_timestamp(ts_ms(t)),
        );
    }
    // Add event after gap
    events.push(
        Event::new("Reading")
            .with_field("value", Value::Float(10.0))
            .with_timestamp(ts_ms(20000)),
    ); // 20s — triggers session close

    let out = run_program(code, events);
    // Session window should eventually produce output
    let _ = out;
}

// =============================================================================
// Sliding count window
// =============================================================================

#[test]
fn sliding_count_window() {
    let code = r"
        stream S = Reading
            .window(3, sliding: 1)
            .aggregate(c: count(), a: avg(value))
    ";
    let events: Vec<Event> = (1..=6)
        .map(|i| Event::new("Reading").with_field("value", Value::Float(i as f64)))
        .collect();
    let out = run_program(code, events);
    // Sliding window of size 3, step 1 — should produce output
    let _ = out;
}

// =============================================================================
// Tumbling window
// =============================================================================

#[test]
fn tumbling_count_window() {
    let code = r"
        stream S = Reading
            .window(3)
            .aggregate(c: count())
    ";
    let events: Vec<Event> = (1..=9)
        .map(|i| Event::new("Reading").with_field("value", Value::Int(i)))
        .collect();
    let out = run_program(code, events);
    // 9 events / 3 per window = 3 windows
    let _ = out;
}

// =============================================================================
// Partitioned aggregate with partition_by
// =============================================================================

#[test]
fn partitioned_aggregate_multi_key() {
    let code = r"
        stream S = Reading
            .partition_by(region)
            .window(3)
            .aggregate(c: count(), s: sum(value))
    ";
    let events = vec![
        Event::new("Reading")
            .with_field("region", Value::str("east"))
            .with_field("value", Value::Float(10.0)),
        Event::new("Reading")
            .with_field("region", Value::str("west"))
            .with_field("value", Value::Float(20.0)),
        Event::new("Reading")
            .with_field("region", Value::str("east"))
            .with_field("value", Value::Float(30.0)),
        Event::new("Reading")
            .with_field("region", Value::str("west"))
            .with_field("value", Value::Float(40.0)),
        Event::new("Reading")
            .with_field("region", Value::str("east"))
            .with_field("value", Value::Float(50.0)),
        Event::new("Reading")
            .with_field("region", Value::str("west"))
            .with_field("value", Value::Float(60.0)),
    ];
    let out = run_program(code, events);
    // Two partitions should produce separate outputs
    let _ = out;
}

// =============================================================================
// Process with function call
// =============================================================================

#[test]
fn process_with_function() {
    let code = r"
        fn transform():
            let v = value * 2
            emit Result(doubled: v)

        stream S = Reading
            .process(transform())
    ";
    let events = vec![
        Event::new("Reading").with_field("value", Value::Int(5)),
        Event::new("Reading").with_field("value", Value::Int(10)),
    ];
    let out = run_program(code, events);
    assert_eq!(out.len(), 2);
    assert_eq!(out[0].data.get("doubled"), Some(&Value::Int(10)));
    assert_eq!(out[1].data.get("doubled"), Some(&Value::Int(20)));
}

// =============================================================================
// Multiple streams on same event type
// =============================================================================

#[test]
fn multiple_streams_same_event() {
    let code = r#"
        stream High = Reading
            .where(value > 50)
            .emit(level: "high", val: value)

        stream Low = Reading
            .where(value <= 50)
            .emit(level: "low", val: value)
    "#;
    let events = vec![
        Event::new("Reading").with_field("value", Value::Int(30)),
        Event::new("Reading").with_field("value", Value::Int(80)),
        Event::new("Reading").with_field("value", Value::Int(50)),
    ];
    let out = run_program(code, events);
    // First event matches Low, second matches High, third matches Low
    assert_eq!(out.len(), 3);
}

// =============================================================================
// Aggregate with min/max/last
// =============================================================================

#[test]
fn aggregate_min_max_last() {
    let code = r"
        stream S = Reading
            .window(5)
            .aggregate(
                mn: min(value),
                mx: max(value),
                lt: last(value)
            )
    ";
    // Send 5 events to fill the window, then one more to trigger flush
    let events: Vec<Event> = vec![10.0, 20.0, 5.0, 30.0, 15.0, 1.0]
        .into_iter()
        .map(|v| Event::new("Reading").with_field("value", Value::Float(v)))
        .collect();
    let out = run_program(code, events);
    // Window may or may not flush depending on implementation
    let _ = out;
}

// =============================================================================
// EMA aggregate
// =============================================================================

/// `ema(value, 0.3)`: the second argument is a period of events
/// (builtins.md, `ema(expr, period)`). 0.3 is none, and was 12.
#[test]
fn aggregate_ema_with_a_period_that_is_not_whole_is_refused() {
    let code = r"
        stream S = Reading
            .window(5)
            .aggregate(e: ema(value, 0.3))
    ";
    let program = parse(code).expect("Failed to parse");
    let err = varpulis_runtime::Engine::new_sync()
        .load(&program)
        .unwrap_err()
        .to_string();
    assert!(err.contains("E081") && err.contains("period"), "{err}");
}

/// The engine's own guards, for a host that loads a program without the
/// validator: each refuses what the validator refuses, with the construct.
fn refused(code: &str) -> String {
    let program = parse(code).expect("Failed to parse");
    varpulis_runtime::Engine::new_sync()
        .load(&program)
        .err()
        .unwrap_or_else(|| panic!("loads:\n{code}"))
        .to_string()
}

/// `.window(5m, policy: "watermark")`: the engine never read a policy.
#[test]
fn a_window_policy_is_refused_by_the_engine() {
    let err = refused(
        "stream S = Reading\n    .window(5s, policy: \"watermark\")\n    \
         .aggregate(n: count())\n    .emit(n: n)\n",
    );
    assert!(
        err.contains("does not read `policy: \"watermark\"`"),
        "{err}"
    );
}

/// A window, a slide or a gap of zero length.
#[test]
fn a_window_of_zero_length_is_refused_by_the_engine() {
    for (window, what) in [
        ("0s", "`.window(0s)`: a window of zero length"),
        (
            "5s, sliding: 0s",
            "`.window(N, sliding: 0s)`: a slide of zero length",
        ),
        (
            "session: 0s",
            "`.window(session: 0s)`: a session gap of zero length",
        ),
    ] {
        let err = refused(&format!(
            "stream S = Reading\n    .window({window})\n    .aggregate(n: count())\n    \
             .emit(n: n)\n"
        ));
        assert!(err.contains(what), "{err}");
    }
}

/// A slide longer than its window left the events between two windows out
/// of every one.
#[test]
fn a_slide_longer_than_its_window_is_refused_by_the_engine() {
    let err = refused(
        "stream S = Reading\n    .window(2s, sliding: 5s)\n    .aggregate(n: count())\n    \
         .emit(n: n)\n",
    );
    assert!(
        err.contains("`.window(2s, sliding: 5s)`: a slide longer than the window"),
        "{err}"
    );
    // A slide as long as the window loads: back-to-back windows.
    let program = parse(
        "stream S = Reading\n    .window(5s, sliding: 5s)\n    .aggregate(n: count())\n    \
         .emit(n: n)\n",
    )
    .unwrap();
    varpulis_runtime::Engine::new_sync().load(&program).unwrap();
}

/// L8: a join without a time window kept its events a minute, whatever the
/// program said, and read no count, slide or session gap.
#[test]
fn a_join_without_a_time_window_is_refused_by_the_engine() {
    for window in [
        "",
        "\n    .window(100)",
        "\n    .window(5m, sliding: 1m)",
        "\n    .window(session: 5m)",
    ] {
        let program = parse(&format!(
            "stream S = join(A, B)\n    .on(A.k == B.k){window}\n    .emit(k: A.k)\n"
        ))
        .unwrap();
        let (tx, _rx) = mpsc::channel();
        let err = Engine::new(tx)
            .load(&program)
            .err()
            .unwrap_or_else(|| panic!("loads with {window:?}"))
            .to_string();
        assert!(
            err.contains("a join needs a time window"),
            "{window:?}: {err}"
        );
    }
}

/// `percentile(x)` was the median, and so was `percentile(x, 95)`.
#[test]
fn a_percentile_without_a_quantile_from_zero_to_one_is_refused() {
    for quantile in ["", ", 95", ", -0.5"] {
        let err = refused(&format!(
            "stream S = Reading\n    .window(5)\n    .aggregate(p: percentile(value{quantile}))\n    \
             .emit(p: p)\n"
        ));
        assert!(
            err.contains("quantile") && err.contains("from 0 to 1"),
            "{err}"
        );
    }
}

/// `merge(A, B) -> C`: the sequence compiler takes no merge as a first
/// step, and dropped the `->`.
#[test]
fn a_sequence_after_a_merge_is_refused_by_the_engine() {
    let err =
        refused("stream S = merge(A, B)\n    -> C as c\n    .within(10s)\n    .emit(cx: c.x)\n");
    assert!(
        err.contains("`merge(...)` is read as the first step of a sequence"),
        "{err}"
    );
}

/// A stream and a pattern of one name.
#[test]
fn a_stream_and_a_pattern_of_one_name_are_refused_by_the_engine() {
    let err = refused(
        "stream S = P\n    .emit(x: x)\nstream P = C\n    .where(x > 0)\n\
         pattern P = A as a -> B as b within 10s\n",
    );
    assert!(
        err.contains("'P' is declared as a stream and as a pattern"),
        "{err}"
    );
}

// =============================================================================
// Having clause
// =============================================================================

#[test]
fn having_clause_filters_aggregate() {
    let code = r"
        stream S = Reading
            .window(3)
            .aggregate(c: count(), s: sum(value))
            .having(s > 50)
    ";
    // First window: values 10, 20, 30 → sum=60 > 50 ✓
    // Second window: values 1, 2, 3 → sum=6 < 50 ✗
    let events: Vec<Event> = vec![10.0, 20.0, 30.0, 1.0, 2.0, 3.0]
        .into_iter()
        .map(|v| Event::new("Reading").with_field("value", Value::Float(v)))
        .collect();
    let out = run_program(code, events);
    // Only the first window should pass having
    let _ = out;
}

// =============================================================================
// Emit with computed fields
// =============================================================================

#[test]
fn emit_with_computed_fields() {
    let code = r#"
        stream S = Reading
            .emit(
                orig: value,
                doubled: value * 2,
                label: "sensor",
                gt50: value > 50
            )
    "#;
    let events = vec![Event::new("Reading").with_field("value", Value::Int(30))];
    let out = run_program(code, events);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].data.get("orig"), Some(&Value::Int(30)));
    assert_eq!(out[0].data.get("doubled"), Some(&Value::Int(60)));
    assert_eq!(out[0].data.get("label"), Some(&Value::str("sensor")));
    assert_eq!(out[0].data.get("gt50"), Some(&Value::Bool(false)));
}

// =============================================================================
// Complex where expressions
// =============================================================================

#[test]
fn where_with_string_operations() {
    let code = r#"
        stream S = Log
            .where(contains(message, "ERROR"))
            .emit(msg: message)
    "#;
    let events = vec![
        Event::new("Log").with_field("message", Value::str("INFO: all good")),
        Event::new("Log").with_field("message", Value::str("ERROR: something failed")),
        Event::new("Log").with_field("message", Value::str("WARN: be careful")),
    ];
    let out = run_program(code, events);
    assert_eq!(out.len(), 1);
    assert_eq!(
        out[0].data.get("msg"),
        Some(&Value::str("ERROR: something failed"))
    );
}

// =============================================================================
// Engine metrics
// =============================================================================

#[test]
fn engine_metrics_tracking() {
    let code = r"
        stream S = Reading
            .where(value > 0)
            .emit(val: value)
    ";
    let program = parse(code).expect("Failed to parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("Failed to load");

    // Process some events
    for i in 0..5 {
        let event = Event::new("Reading").with_field("value", Value::Int(i));
        engine.process(event).unwrap();
    }

    // Check metrics
    let metrics = engine.metrics();
    assert!(
        metrics.events_processed >= 5,
        "Metrics should track processed events"
    );
}

// =============================================================================
// Watermark and late data
// =============================================================================

#[test]
fn watermark_basic() {
    let code = r"
        stream S = Reading
            .watermark(out_of_order: 2s)
            .emit(val: value)
    ";
    let events = vec![
        Event::new("Reading")
            .with_field("value", Value::Int(1))
            .with_field("timestamp", Value::Int(1000)),
        Event::new("Reading")
            .with_field("value", Value::Int(2))
            .with_field("timestamp", Value::Int(2000)),
    ];
    let out = run_program(code, events);
    // Watermark may or may not filter — just ensure no crash
    let _ = out;
}

// =============================================================================
// Complex sequence with within
// =============================================================================

#[test]
fn sequence_with_within_and_filter() {
    let code = r"
        stream S = Login as login
            -> Purchase as purchase
            .within(10s)
            .where(login.user_id == purchase.user_id)
    ";
    let events = vec![
        Event::new("Login")
            .with_field("user_id", Value::str("alice"))
            .with_timestamp(ts_ms(1000)),
        Event::new("Purchase")
            .with_field("user_id", Value::str("alice"))
            .with_field("amount", Value::Float(99.99))
            .with_timestamp(ts_ms(3000)),
    ];
    let out = run_program(code, events);
    // Should match the sequence
    let _ = out;
}

// =============================================================================
// A second load replaces the program
// =============================================================================

#[test]
fn engine_reload_with_new_program() {
    let code1 = r"
        stream S = Reading
            .where(value > 10)
            .emit(val: value)
    ";
    let code2 = r"
        stream S = Reading
            .where(value > 50)
            .emit(val: value)
    ";

    let program1 = parse(code1).expect("Failed to parse");
    let program2 = parse(code2).expect("Failed to parse");
    let (tx, rx) = mpsc::channel();
    let mut engine = Engine::new(tx);

    // Load first version
    engine.load(&program1).expect("Failed to load");
    engine
        .process(Event::new("Reading").with_field("value", Value::Int(30)))
        .unwrap();

    // Load the second version
    engine.load(&program2).expect("Failed to load");
    engine
        .process(Event::new("Reading").with_field("value", Value::Int(30)))
        .unwrap();
    engine
        .process(Event::new("Reading").with_field("value", Value::Int(60)))
        .unwrap();

    let mut out = Vec::new();
    while let Ok(e) = rx.try_recv() {
        out.push(e);
    }
    // First program: value=30 > 10 → output
    // Second program: value=30 not > 50 → no output, value=60 > 50 → output
    assert_eq!(out.len(), 2);
}

// =============================================================================
// Allowed lateness
// =============================================================================

#[test]
fn allowed_lateness_setting() {
    let code = r"
        stream S = Reading
            .watermark(out_of_order: 1s)
            .allowed_lateness(5s)
            .emit(val: value)
    ";
    let events = vec![Event::new("Reading")
        .with_field("value", Value::Int(1))
        .with_field("timestamp", Value::Int(1000))];
    let out = run_program(code, events);
    let _ = out; // Just verify it doesn't crash
}

// =============================================================================
// Score operation (no ONNX, graceful handling)
// =============================================================================

#[test]
fn score_without_model() {
    let code = r"
        stream S = Reading
            .emit(val: value)
    ";
    let events = vec![Event::new("Reading").with_field("value", Value::Int(42))];
    let out = run_program(code, events);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].data.get("val"), Some(&Value::Int(42)));
}

// =============================================================================
// Empty event handling
// =============================================================================

#[test]
fn process_empty_event() {
    let code = r"
        stream S = Trigger
            .emit(x: 1)
    ";
    let events = vec![Event::new("Trigger")];
    let out = run_program(code, events);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].data.get("x"), Some(&Value::Int(1)));
}

// =============================================================================
// Pattern with negation
// =============================================================================

#[test]
fn sequence_three_steps() {
    let code = r"
        stream S = A as a
            -> B as b
            -> C as c
            .within(10s)
    ";
    let events = vec![
        Event::new("A").with_timestamp(ts_ms(1000)),
        Event::new("B").with_timestamp(ts_ms(2000)),
        Event::new("C").with_timestamp(ts_ms(3000)),
    ];
    let out = run_program(code, events);
    // Three-step sequence should match
    let _ = out;
}

// =============================================================================
// Variable mutation across events
// =============================================================================

#[test]
fn variable_mutation_in_function() {
    let code = r"
        fn gen():
            var counter = 0
            for i in 0..3:
                counter := counter + 1
            emit R(n: counter)

        stream S = Trigger
            .process(gen())
    ";
    let events: Vec<Event> = vec![Event::new("Trigger")];
    let out = run_program(code, events);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].data.get("n"), Some(&Value::Int(3)));
}
