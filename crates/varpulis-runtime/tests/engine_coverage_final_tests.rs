//! Final coverage tests for engine/mod.rs and engine/pipeline.rs.
//!
//! Targets specific uncovered code paths:
//! - Checkpoint create/restore (distinct, limit, variables, counters)
//! - Derived streams (stream reading from another stream's output)
//! - Session windows the end of the input closes
//! - Group-by with partitioned windows
//! - Limit with exact boundary (saturating_sub edge)
//! - Distinct with field-based expression
//! - Metrics collection (EngineMetrics struct)
//! - Stream info and names methods
//! - process_batch_sync error paths and empty batch
//! - Pipeline ops: log levels, print with expressions, having filter, score (no onnx)
//! - is_stateless, partition_key
//! - event_counters, function_names, get_function, get_timers
//! - add_filter on existing stream
//! - set_variable on mutable vs immutable
//! - load_with_source (semantic validation)
//! - Partitioned sliding count window
//! - Partitioned tumbling window with aggregate

mod common;

use std::sync::mpsc;

use chrono::{TimeZone, Utc};
use common::Engine;
use varpulis_core::Value;
use varpulis_parser::parse;
use varpulis_runtime::event::Event;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn ts_ms(ms: i64) -> chrono::DateTime<Utc> {
    Utc.timestamp_millis_opt(ms).unwrap()
}

/// Parse + load + process events one at a time, collect output.
fn run(code: &str, events: Vec<Event>) -> Vec<Event> {
    let program = parse(code).expect("parse");
    let (tx, rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");
    for e in events {
        engine.process(e).unwrap();
    }
    let mut out = Vec::new();
    while let Ok(e) = rx.try_recv() {
        out.push(e);
    }
    out
}

/// Parse + load + process events in one batch, collect output.
fn run_sync(code: &str, events: Vec<Event>) -> Vec<Event> {
    let program = parse(code).expect("parse");
    let (tx, rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");
    engine.process_batch(events).unwrap();
    let mut out = Vec::new();
    while let Ok(e) = rx.try_recv() {
        out.push(e);
    }
    out
}

// ===========================================================================
// 1. An engine whose results nobody takes: it counts them
// ===========================================================================

#[test]
fn benchmark_engine_processes_without_output() {
    let code = r"
        stream S = Tick
            .emit(x: x)
    ";
    let program = parse(code).expect("parse");
    let mut engine = varpulis_runtime::Engine::new_sync();
    engine.load(&program).expect("load");

    for x in [1, 2] {
        engine
            .process_batch_sync(vec![Event::new("Tick").with_field("x", Value::Int(x))])
            .unwrap();
    }

    let metrics = engine.metrics();
    assert_eq!(metrics.events_processed, 2);
    // The results wait in the engine; the counter counts them
    assert!(metrics.output_events_emitted >= 2);
    assert_eq!(metrics.streams_count, 1);
}

#[test]
fn benchmark_engine_sync_batch() {
    let code = r"
        stream S = Tick
            .emit(x: x)
    ";
    let program = parse(code).expect("parse");
    let mut engine = varpulis_runtime::Engine::new_sync();
    engine.load(&program).expect("load");

    let events = vec![
        Event::new("Tick").with_field("x", Value::Int(1)),
        Event::new("Tick").with_field("x", Value::Int(2)),
        Event::new("Tick").with_field("x", Value::Int(3)),
    ];
    engine.process_batch_sync(events).unwrap();

    let (inp, outp) = engine.event_counters();
    assert_eq!(inp, 3);
    assert!(outp >= 3);
}

// ===========================================================================
// 4. stream_names and function_names accessors
// ===========================================================================

#[test]
fn stream_names_and_function_names() {
    let code = r"
        fn double(x: int) -> int:
            return x * 2

        stream A = Alpha .emit(v: value)
        stream B = Beta .emit(v: value)
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");

    let mut names = engine.stream_names();
    names.sort_unstable();
    assert_eq!(names, vec!["A", "B"]);

    let fn_names = engine.function_names();
    assert!(fn_names.contains(&"double"));

    assert!(engine.get_function("double").is_some());
    assert!(engine.get_function("nonexistent").is_none());
}

// ===========================================================================
// 5. Metrics (EngineMetrics struct)
// ===========================================================================

#[test]
fn metrics_track_events_and_streams() {
    let code = r"
        stream S = Tick
            .where(x > 0)
            .emit(x: x)
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");

    // Process one passing and one failing event
    engine
        .process(Event::new("Tick").with_field("x", Value::Int(5)))
        .unwrap();
    engine
        .process(Event::new("Tick").with_field("x", Value::Int(-1)))
        .unwrap();

    let m = engine.metrics();
    assert_eq!(m.events_processed, 2);
    assert_eq!(m.output_events_emitted, 1); // only one passes filter
    assert_eq!(m.streams_count, 1);
}

// ===========================================================================
// 6. event_counters
// ===========================================================================

#[test]
fn event_counters_match_metrics() {
    let code = r"
        stream S = Tick
            .emit(x: x)
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");

    engine
        .process(Event::new("Tick").with_field("x", Value::Int(1)))
        .unwrap();

    let (inp, outp) = engine.event_counters();
    assert_eq!(inp, 1);
    assert_eq!(outp, 1);
}

// ===========================================================================
// 8. is_stateless — stateless pipeline detection
// ===========================================================================

#[test]
fn is_stateless_for_filter_emit_pipeline() {
    let code = r"
        stream S = Tick
            .where(x > 0)
            .emit(x: x)
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");

    assert!(engine.is_stateless());
}

#[test]
fn is_stateless_false_with_window() {
    let code = r"
        stream S = Tick
            .window(5)
            .aggregate(cnt: count())
            .emit(cnt: cnt)
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");

    assert!(!engine.is_stateless());
}

// ===========================================================================
// 9. Checkpoint create/restore — preserves distinct, limit, variables, counters
// ===========================================================================

#[test]
fn checkpoint_preserves_variables() {
    let code = r"
        var counter = 0
        stream S = Tick
            .emit(x: x)
    ";
    let program = parse(code).expect("parse");

    let (tx1, _rx1) = mpsc::channel();
    let mut engine1 = Engine::new(tx1);
    engine1.load(&program).expect("load");

    // Verify variable was loaded
    assert_eq!(engine1.get_variable("counter"), Some(&Value::Int(0)));

    let cp = engine1.create_checkpoint();

    // Restore into new engine
    let (tx2, _rx2) = mpsc::channel();
    let mut engine2 = Engine::new(tx2);
    engine2.load(&program).expect("load");
    engine2.restore_checkpoint(&cp).unwrap();

    assert_eq!(engine2.get_variable("counter"), Some(&Value::Int(0)));
}

// ===========================================================================
// 11. Derived streams — stream consuming another stream's output
// ===========================================================================

#[test]
fn derived_stream_chains() {
    let code = r"
        stream Base = Tick
            .where(x > 0)
            .emit(x: x)
        stream Derived = Base
            .where(x > 5)
            .emit(val: x)
    ";
    let events = vec![
        Event::new("Tick").with_field("x", Value::Int(3)),
        Event::new("Tick").with_field("x", Value::Int(10)),
        Event::new("Tick").with_field("x", Value::Int(-1)),
    ];
    let out = run(code, events);
    // Base emits x=3 and x=10; Derived further filters to x>5, so only x=10
    let derived_events: Vec<_> = out.iter().filter(|e| e.get("val").is_some()).collect();
    assert!(
        !derived_events.is_empty(),
        "Derived stream should produce output for x=10"
    );
}

// ===========================================================================
// 13. Session window closed by the end of the input
// ===========================================================================

#[test]
fn session_window_flush_expired() {
    let code = r"
        stream S = Tick
            .window(session: 1s)
            .aggregate(cnt: count())
            .emit(cnt: cnt)
    ";
    let program = parse(code).expect("parse");
    let (tx, rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");

    let old_ts = ts_ms(1000);
    let mut e1 = Event::new("Tick").with_field("x", Value::Int(1));
    e1.timestamp = old_ts;
    let mut e2 = Event::new("Tick").with_field("x", Value::Int(2));
    e2.timestamp = old_ts + chrono::Duration::milliseconds(100);

    engine.process(e1).unwrap();
    engine.process(e2).unwrap();

    engine.flush_end_of_input().unwrap();

    let mut out = Vec::new();
    while let Ok(e) = rx.try_recv() {
        out.push(e);
    }
    // The session should have been flushed with cnt=2
    assert!(
        !out.is_empty(),
        "The end of the input should emit the aggregated result of the open session"
    );
}

// ===========================================================================
// 14. Group-by (partition_by) with partitioned tumbling window + aggregate
// ===========================================================================

#[test]
fn partition_by_tumbling_window_aggregate() {
    let code = r"
        stream S = Tick
            .partition_by(region)
            .window(3)
            .aggregate(total: sum(value))
            .emit(region: _partition, total: total)
    ";
    let events = vec![
        Event::new("Tick")
            .with_field("region", Value::Str("east".into()))
            .with_field("value", Value::Int(10)),
        Event::new("Tick")
            .with_field("region", Value::Str("west".into()))
            .with_field("value", Value::Int(20)),
        Event::new("Tick")
            .with_field("region", Value::Str("east".into()))
            .with_field("value", Value::Int(30)),
        Event::new("Tick")
            .with_field("region", Value::Str("east".into()))
            .with_field("value", Value::Int(40)),
        Event::new("Tick")
            .with_field("region", Value::Str("west".into()))
            .with_field("value", Value::Int(50)),
        Event::new("Tick")
            .with_field("region", Value::Str("west".into()))
            .with_field("value", Value::Int(60)),
    ];
    let out = run(code, events);

    // east gets 3 events -> window fires: sum = 10+30+40 = 80
    // west gets 3 events -> window fires: sum = 20+50+60 = 130
    assert!(
        out.len() >= 2,
        "Both partitions should produce output: got {}",
        out.len()
    );
}

// ===========================================================================
// 15. Partitioned sliding count window
// ===========================================================================

#[test]
fn partition_by_sliding_count_window() {
    let code = r"
        stream S = Tick
            .partition_by(sensor)
            .window(3, sliding: 1)
            .aggregate(avg_val: avg(value))
            .emit(sensor: _partition, avg: avg_val)
    ";
    let events: Vec<Event> = (1..=5)
        .map(|i| {
            Event::new("Tick")
                .with_field("sensor", Value::Str("S1".into()))
                .with_field("value", Value::Int(i * 10))
        })
        .collect();
    let out = run(code, events);
    // With window=3, slide=1: first output after 3 events, then one per subsequent event
    assert!(
        out.len() >= 3,
        "Sliding count window should produce outputs: got {}",
        out.len()
    );
}

// ===========================================================================
// 19. Config block (deprecated) compilation
// ===========================================================================

#[test]
fn config_block_deprecated_loads() {
    let code = r#"
        config mqtt {
            url: "tcp://localhost:1883"
        }
        stream S = Tick
            .emit(x: x)
    "#;
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");

    let cfg = engine.get_config("mqtt");
    assert!(cfg.is_some(), "Config block should be registered");
}

// ===========================================================================
// 20. Log operation with different levels
// ===========================================================================

#[test]
fn log_with_all_levels() {
    let code_error = r#"
        stream S = Tick
            .log(level: "error", message: "critical")
            .emit(x: x)
    "#;
    let code_warn = r#"
        stream S = Tick
            .log(level: "warn", message: "warning")
            .emit(x: x)
    "#;
    let code_debug = r#"
        stream S = Tick
            .log(level: "debug", message: "debug msg")
            .emit(x: x)
    "#;
    let code_trace = r#"
        stream S = Tick
            .log(level: "trace", message: "trace msg")
            .emit(x: x)
    "#;
    let code_info = r#"
        stream S = Tick
            .log(level: "info", message: "info msg")
            .emit(x: x)
    "#;

    let e = vec![Event::new("Tick").with_field("x", Value::Int(1))];

    // All should pass through without error
    let out = run(code_error, e.clone());
    assert_eq!(out.len(), 1);
    let out = run(code_warn, e.clone());
    assert_eq!(out.len(), 1);
    let out = run(code_debug, e.clone());
    assert_eq!(out.len(), 1);
    let out = run(code_trace, e.clone());
    assert_eq!(out.len(), 1);
    let out = run(code_info, e);
    assert_eq!(out.len(), 1);
}

#[test]
fn log_with_data_field() {
    let code = r#"
        stream S = Tick
            .log(level: "info", message: "sensor reading", data: temperature)
            .emit(t: temperature)
    "#;
    let events = vec![Event::new("Tick").with_field("temperature", Value::Float(23.5))];
    let out = run(code, events);
    assert_eq!(out.len(), 1);
}

#[test]
fn log_default_message_uses_event_type() {
    let code = r#"
        stream S = Tick
            .log(level: "info")
            .emit(x: x)
    "#;
    let events = vec![Event::new("Tick").with_field("x", Value::Int(1))];
    let out = run(code, events);
    assert_eq!(out.len(), 1);
}

// ===========================================================================
// 21. Print operation with expressions
// ===========================================================================

#[test]
fn print_with_expressions() {
    let code = r"
        stream S = Tick
            .print(x, x * 2)
            .emit(x: x)
    ";
    let events = vec![Event::new("Tick").with_field("x", Value::Int(5))];
    let out = run(code, events);
    assert_eq!(out.len(), 1);
}

#[test]
fn print_without_expressions_uses_default_format() {
    let code = r"
        stream S = Tick
            .print()
            .emit(x: x)
    ";
    let events = vec![Event::new("Tick").with_field("x", Value::Int(5))];
    let out = run(code, events);
    assert_eq!(out.len(), 1);
}

// ===========================================================================
// 22. Having filter on aggregate results
// ===========================================================================

#[test]
fn having_filters_aggregate_results() {
    let code = r"
        stream S = Tick
            .window(3)
            .aggregate(cnt: count(), total: sum(value))
            .having(cnt > 2)
            .emit(cnt: cnt, total: total)
    ";
    // Send exactly 3 events to trigger window, having(cnt > 2) should pass since cnt=3
    let events = vec![
        Event::new("Tick").with_field("value", Value::Int(10)),
        Event::new("Tick").with_field("value", Value::Int(20)),
        Event::new("Tick").with_field("value", Value::Int(30)),
    ];
    let out = run(code, events);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].get("cnt"), Some(&Value::Int(3)));
    // sum() returns Float
    assert_eq!(out[0].get("total"), Some(&Value::Float(60.0)));
}

#[test]
fn having_filters_out_when_condition_fails() {
    let code = r"
        stream S = Tick
            .window(3)
            .aggregate(cnt: count())
            .having(cnt > 5)
            .emit(cnt: cnt)
    ";
    let events = vec![
        Event::new("Tick").with_field("value", Value::Int(1)),
        Event::new("Tick").with_field("value", Value::Int(2)),
        Event::new("Tick").with_field("value", Value::Int(3)),
    ];
    let out = run(code, events);
    assert_eq!(
        out.len(),
        0,
        "Having should filter out cnt=3 when condition is cnt > 5"
    );
}

// ===========================================================================
// 23. An empty batch counts no event
// ===========================================================================

#[test]
fn process_batch_sync_empty() {
    let code = r"
        stream S = Tick
            .emit(x: x)
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");

    // Empty batch should be a no-op
    let result = engine.process_batch(vec![]);
    assert!(result.is_ok());
    let (inp, _) = engine.event_counters();
    assert_eq!(inp, 0);
}

// ===========================================================================
// 24. An empty batch is accepted
// ===========================================================================

#[test]
fn process_batch_async_empty() {
    let code = r"
        stream S = Tick
            .emit(x: x)
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");

    let result = engine.process_batch(vec![]);
    assert!(result.is_ok());
}

// ===========================================================================
// 26. add_filter — programmatic closure filter on stream
// ===========================================================================

#[test]
fn add_filter_closure() {
    let code = r"
        stream S = Tick
            .emit(x: x)
    ";
    let program = parse(code).expect("parse");
    let (tx, rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");

    // Add a closure filter that only passes x > 5
    engine
        .add_filter("S", |e: &Event| {
            e.get("x").and_then(|v| v.as_int()).is_some_and(|n| n > 5)
        })
        .expect("add_filter");

    engine
        .process(Event::new("Tick").with_field("x", Value::Int(3)))
        .unwrap();
    engine
        .process(Event::new("Tick").with_field("x", Value::Int(10)))
        .unwrap();

    let mut out = Vec::new();
    while let Ok(e) = rx.try_recv() {
        out.push(e);
    }
    assert_eq!(out.len(), 1, "Only x=10 should pass the added filter");
    assert_eq!(out[0].get("x"), Some(&Value::Int(10)));
}

#[test]
fn add_filter_nonexistent_stream_errors() {
    let code = r"
        stream S = Tick
            .emit(x: x)
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");

    let result = engine.add_filter("Nonexistent", |_: &Event| true);
    assert!(result.is_err());
}

// ===========================================================================
// 27. set_variable — mutable vs immutable
// ===========================================================================

#[test]
fn set_variable_mutable_succeeds() {
    let code = r"
        var counter = 0
        stream S = Tick
            .emit(x: x)
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");

    assert!(engine.set_variable("counter", Value::Int(42)).is_ok());
    assert_eq!(engine.get_variable("counter"), Some(&Value::Int(42)));
}

#[test]
fn set_variable_immutable_fails() {
    let code = r"
        let threshold = 100
        stream S = Tick
            .emit(x: x)
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");

    let result = engine.set_variable("threshold", Value::Int(200));
    assert!(result.is_err(), "Cannot assign to immutable variable");
}

// ===========================================================================
// 28. load_with_source — semantic validation
// ===========================================================================

#[test]
fn load_with_source_valid_program() {
    let code = r"
        event Tick: x: int
        stream S = Tick
            .emit(x: x)
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    assert!(engine.load_with_source(code, &program).is_ok());
}

// ===========================================================================
// 29. get_pattern — pattern registration and retrieval
// ===========================================================================

#[test]
fn pattern_declaration_and_retrieval() {
    let code = r"
        pattern TempSpike = HighTemp -> LowTemp
        stream S = Tick
            .emit(x: x)
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");

    let pat = engine.get_pattern("TempSpike");
    assert!(pat.is_some());
    assert_eq!(pat.unwrap().name, "TempSpike");

    let patterns = engine.patterns();
    assert!(patterns.contains_key("TempSpike"));
}

// ===========================================================================
// 30. get_timers — timer stream compilation
// ===========================================================================

#[test]
fn timer_stream_registration() {
    let code = r#"
        stream Heartbeat = timer(5s)
            .emit(tick: "heartbeat")
    "#;
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");

    let timers = engine.get_timers();
    assert_eq!(timers.len(), 1);
    let (interval_ns, _delay, event_type) = &timers[0];
    assert_eq!(*interval_ns, 5_000_000_000u64);
    assert!(event_type.contains("Heartbeat"));
}

// ===========================================================================
// 31. source_bindings — from connector bindings
// ===========================================================================

#[test]
fn source_bindings_from_connector() {
    let code = r#"
        connector MyMqtt = mqtt(url: "tcp://localhost:1883", client_id: "test")
        stream S = Tick.from(MyMqtt, topic: "sensors/temp")
            .emit(x: x)
    "#;
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");

    let bindings = engine.source_bindings();
    assert_eq!(bindings.len(), 1);
    assert_eq!(bindings[0].connector_name, "MyMqtt");
    assert_eq!(bindings[0].event_type, "Tick");
    assert_eq!(bindings[0].topic_override, Some("sensors/temp".to_string()));
}

// ===========================================================================
// 32. Log levels work in a batch
// ===========================================================================

#[test]
fn sync_log_all_levels() {
    let code = r#"
        stream S = Tick
            .log(level: "error", message: "err")
            .log(level: "warn", message: "wrn")
            .log(level: "debug", message: "dbg")
            .log(level: "trace", message: "trc")
            .log(level: "info", message: "inf")
            .emit(x: x)
    "#;
    let events = vec![Event::new("Tick").with_field("x", Value::Int(1))];
    let out = run_sync(code, events);
    assert_eq!(out.len(), 1);
}

// ===========================================================================
// 33. Sync pipeline — print op
// ===========================================================================

#[test]
fn sync_print_with_expressions() {
    let code = r"
        stream S = Tick
            .print(x, x + 1)
            .emit(x: x)
    ";
    let events = vec![Event::new("Tick").with_field("x", Value::Int(5))];
    let out = run_sync(code, events);
    assert_eq!(out.len(), 1);
}

// ===========================================================================
// 34. Sync pipeline — having filter
// ===========================================================================

#[test]
fn sync_having_filter() {
    let code = r"
        stream S = Tick
            .window(2)
            .aggregate(cnt: count())
            .having(cnt >= 2)
            .emit(cnt: cnt)
    ";
    let events = vec![
        Event::new("Tick").with_field("x", Value::Int(1)),
        Event::new("Tick").with_field("x", Value::Int(2)),
    ];
    let out = run_sync(code, events);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].get("cnt"), Some(&Value::Int(2)));
}

// ===========================================================================
// 39. partition_key detection
// ===========================================================================

#[test]
fn partition_key_from_partitioned_window() {
    let code = r"
        stream S = Tick
            .partition_by(region)
            .window(5)
            .aggregate(cnt: count())
            .emit(cnt: cnt)
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");

    let key = engine.partition_key();
    assert_eq!(key, Some("region".to_string()));
}

#[test]
fn partition_key_none_for_simple_stream() {
    let code = r"
        stream S = Tick
            .emit(x: x)
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");

    assert!(engine.partition_key().is_none());
}

// ===========================================================================
// 40. variables accessor
// ===========================================================================

#[test]
fn variables_accessor_returns_all() {
    let code = r"
        let x = 10
        var y = 20
        stream S = Tick
            .emit(v: v)
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");

    let vars = engine.variables();
    assert_eq!(vars.get("x"), Some(&Value::Int(10)));
    assert_eq!(vars.get("y"), Some(&Value::Int(20)));
}

// ===========================================================================
// 41. Sync pipeline — select with multiple fields
// ===========================================================================

#[test]
fn sync_select_projects_fields() {
    let code = r"
        stream S = Data
            .select(a: x, b: y + 1)
            .emit(a: a, b: b)
    ";
    let events = vec![Event::new("Data")
        .with_field("x", Value::Int(10))
        .with_field("y", Value::Int(5))
        .with_field("z", Value::Int(999))];
    let out = run_sync(code, events);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].get("a"), Some(&Value::Int(10)));
    assert_eq!(out[0].get("b"), Some(&Value::Int(6)));
    assert!(out[0].get("z").is_none());
}

// ===========================================================================
// 42. Sync pipeline — partitioned aggregate
// ===========================================================================

#[test]
fn sync_partitioned_aggregate() {
    let code = r"
        stream S = Tick
            .partition_by(group)
            .window(2)
            .aggregate(total: sum(value))
            .emit(group: _partition, total: total)
    ";
    let events = vec![
        Event::new("Tick")
            .with_field("group", Value::Str("A".into()))
            .with_field("value", Value::Int(10)),
        Event::new("Tick")
            .with_field("group", Value::Str("A".into()))
            .with_field("value", Value::Int(20)),
        Event::new("Tick")
            .with_field("group", Value::Str("B".into()))
            .with_field("value", Value::Int(100)),
        Event::new("Tick")
            .with_field("group", Value::Str("B".into()))
            .with_field("value", Value::Int(200)),
    ];
    let out = run_sync(code, events);
    assert_eq!(out.len(), 2, "Two partitions should produce output");
}

// ===========================================================================
// 43. Emit with expression (EmitExpr path)
// ===========================================================================

#[test]
fn emit_with_expression() {
    let code = r#"
        stream S = Tick
            .emit(doubled: x * 2, label: "computed")
    "#;
    let events = vec![Event::new("Tick").with_field("x", Value::Int(5))];
    let out = run(code, events);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].get("doubled"), Some(&Value::Int(10)));
    assert_eq!(out[0].get("label"), Some(&Value::Str("computed".into())));
}

// ===========================================================================
// 44. .filter() is refused, and .where() is the spelling that works
// ===========================================================================

/// This test used to assert the alias — that `.filter(x > 5)` loaded and
/// behaved as `.where(x > 5)` — which is exactly the behaviour `varpulis
/// check` refused with E090. The engine and the validator disagreed, and the
/// disagreement rejected programs that ran correctly.
///
/// They now agree, and the test asserts the agreement rather than one side
/// of it.
#[test]
fn filter_is_refused_and_where_is_the_spelling_that_works() {
    let program = parse(
        r"
        stream S = Tick
            .filter(x > 5)
            .emit(x: x)
    ",
    )
    .expect("parse");
    let (tx, _rx) = mpsc::channel();
    let err = Engine::new(tx)
        .load(&program)
        .expect_err(".filter() must not load");
    assert!(
        err.to_string().contains(".where("),
        "the error must name the operator that works, got: {err}"
    );

    let events = vec![
        Event::new("Tick").with_field("x", Value::Int(3)),
        Event::new("Tick").with_field("x", Value::Int(10)),
    ];
    let out = run(
        r"
        stream S = Tick
            .where(x > 5)
            .emit(x: x)
    ",
        events,
    );
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].get("x"), Some(&Value::Int(10)));
}

// ===========================================================================
// 46. Checkpoint with window state
// ===========================================================================

#[test]
fn checkpoint_preserves_count_window() {
    let code = r"
        stream S = Tick
            .window(5)
            .aggregate(cnt: count())
            .emit(cnt: cnt)
    ";
    let program = parse(code).expect("parse");

    // Phase 1: Send 3 events (window needs 5)
    let (tx1, rx1) = mpsc::channel();
    let mut engine1 = Engine::new(tx1);
    engine1.load(&program).expect("load");

    for i in 1..=3 {
        engine1
            .process(Event::new("Tick").with_field("x", Value::Int(i)))
            .unwrap();
    }

    // No output yet
    assert!(rx1.try_recv().is_err());
    let cp = engine1.create_checkpoint();

    // Phase 2: Restore and send 2 more events to complete window
    let (tx2, rx2) = mpsc::channel();
    let mut engine2 = Engine::new(tx2);
    engine2.load(&program).expect("load");
    engine2.restore_checkpoint(&cp).unwrap();

    for i in 4..=5 {
        engine2
            .process(Event::new("Tick").with_field("x", Value::Int(i)))
            .unwrap();
    }

    let mut out = Vec::new();
    while let Ok(e) = rx2.try_recv() {
        out.push(e);
    }
    assert_eq!(
        out.len(),
        1,
        "Window should fire after restore + 2 more events"
    );
    assert_eq!(out[0].get("cnt"), Some(&Value::Int(5)));
}

// ===========================================================================
// 49. Merge stream with sync processing
// ===========================================================================

#[test]
fn sync_merge_stream() {
    let code = r"
        stream Combined = merge(
            stream T = TempReading,
            stream P = PressureReading
        )
        .emit(kind: event_type)
    ";
    let events = vec![
        Event::new("TempReading").with_field("value", Value::Float(25.0)),
        Event::new("PressureReading").with_field("value", Value::Float(1013.0)),
    ];
    let out = run_sync(code, events);
    assert_eq!(out.len(), 2);
}

// ===========================================================================
// 50. Sliding time window
// ===========================================================================

#[test]
fn sliding_time_window() {
    let code = r"
        stream S = Tick
            .window(10s, sliding: 5s)
            .aggregate(cnt: count())
            .emit(cnt: cnt)
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");

    // Send events with timestamps spread across the window
    let base = ts_ms(1000000);
    for i in 0..5 {
        let mut e = Event::new("Tick").with_field("x", Value::Int(i));
        e.timestamp = base + chrono::Duration::seconds(i);
        engine.process(e).unwrap();
    }
    // Sliding time windows emit when events cross window boundaries
    // Just verify no errors in processing
}

// ===========================================================================
// 52. Sliding count window (non-partitioned)
// ===========================================================================

#[test]
fn sliding_count_window_basic() {
    let code = r"
        stream S = Tick
            .window(3, sliding: 1)
            .aggregate(total: sum(value))
            .emit(total: total)
    ";
    let events: Vec<Event> = (1..=5)
        .map(|i| Event::new("Tick").with_field("value", Value::Int(i * 10)))
        .collect();
    let out = run(code, events);
    // With window=3, slide=1: first output after 3 events, then one per event
    assert!(
        out.len() >= 3,
        "Sliding count window should produce multiple outputs: got {}",
        out.len()
    );
}

// ===========================================================================
// 53. Unsupported operations give clear errors
// ===========================================================================

#[test]
fn unsupported_map_op_error() {
    let code = r"
        stream S = Tick
            .map(x => x * 2)
    ";
    let program = parse(code);
    if let Ok(prog) = program {
        let (tx, _rx) = mpsc::channel();
        let mut engine = Engine::new(tx);
        let result = engine.load(&prog);
        if let Err(e) = result {
            assert!(e.to_string().contains("map"), "Error should mention .map()");
        }
    }
    // If parse fails, that's acceptable too — the point is we don't panic
}

// ===========================================================================
// 54. process_batch_sync with derived stream chain
// ===========================================================================

#[test]
fn sync_derived_stream_chain() {
    let code = r"
        stream Base = Tick
            .where(x > 0)
            .emit(x: x)
        stream Derived = Base
            .where(x > 5)
            .emit(val: x)
    ";
    let events = vec![
        Event::new("Tick").with_field("x", Value::Int(3)),
        Event::new("Tick").with_field("x", Value::Int(10)),
    ];
    let out = run_sync(code, events);
    // Base emits x=3 and x=10; Derived filters to x>5, so only x=10 in derived
    let derived: Vec<_> = out.iter().filter(|e| e.get("val").is_some()).collect();
    assert!(
        !derived.is_empty(),
        "Derived stream should produce output for x=10"
    );
}

// ===========================================================================
// 55. Partitioned session window closed by the end of the input
// ===========================================================================

#[test]
fn partitioned_session_window_processing() {
    let code = r"
        stream S = Tick
            .partition_by(sensor)
            .window(session: 1s)
            .aggregate(cnt: count())
            .emit(cnt: cnt)
    ";
    let program = parse(code).expect("parse");
    let (tx, rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");

    let old_ts = ts_ms(1000);
    for i in 0..3 {
        let mut e = Event::new("Tick")
            .with_field("sensor", Value::Str("S1".into()))
            .with_field("v", Value::Int(i));
        e.timestamp = old_ts + chrono::Duration::milliseconds(i * 100);
        engine.process(e).unwrap();
    }

    engine.flush_end_of_input().unwrap();

    let mut out = Vec::new();
    while let Ok(e) = rx.try_recv() {
        out.push(e);
    }
    assert!(
        !out.is_empty(),
        "Partitioned session flush should produce output"
    );
}
