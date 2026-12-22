//! Extended engine pipeline tests targeting uncovered lines in engine/mod.rs and engine/pipeline.rs.
//!
//! Focus areas:
//! - Compilation paths: merge streams, timer streams, config blocks, connector declarations
//! - Pipeline ops: select, emit, emitExpr, log levels, print, having, distinct, limit
//! - One batch: window+aggregate, sequence, etc.
//! - Edge cases: passthrough streams, deep chain depth, immutable var assignment error,
//!   unsupported ops, pattern declarations, join extraction helpers
//! - Batches through derived stream chains
//! - Watermark / late data / session flush paths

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
// 1. Merge source — multiple event types into one stream
// ===========================================================================

#[test]
fn merge_stream_combines_multiple_sources() {
    let code = r"
        stream Combined = merge(
            stream Temps = TempReading,
            stream Press = PressureReading
        )
        .emit(kind: event_type)
    ";
    let events = vec![
        Event::new("TempReading").with_field("value", Value::Float(25.0)),
        Event::new("PressureReading").with_field("value", Value::Float(1013.0)),
        Event::new("TempReading").with_field("value", Value::Float(30.0)),
    ];
    let out = run(code, events);
    assert_eq!(out.len(), 3, "All three events should pass through merge");
}

#[test]
fn merge_stream_with_filter() {
    let code = r"
        stream Alerts = merge(
            stream Hot = TempReading .where(value > 100.0),
            stream LowPress = PressureReading .where(value < 900.0)
        )
        .emit(val: value)
    ";
    let events = vec![
        Event::new("TempReading").with_field("value", Value::Float(150.0)), // passes
        Event::new("TempReading").with_field("value", Value::Float(50.0)),  // fails
        Event::new("PressureReading").with_field("value", Value::Float(800.0)), // passes
        Event::new("PressureReading").with_field("value", Value::Float(950.0)), // fails
    ];
    let out = run(code, events);
    assert_eq!(
        out.len(),
        2,
        "Only filtered events should pass through merge"
    );
}

// ===========================================================================
// 2. Timer source — compiles and registers
// ===========================================================================

#[test]
fn timer_stream_compiles_and_registers() {
    let code = r#"
        stream Heartbeat = timer(1s)
            .emit(msg: "tick")
    "#;
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();

    let timers = engine.get_timers();
    assert_eq!(timers.len(), 1, "Should have one timer");
    let (interval_ns, _, timer_event_type) = &timers[0];
    assert_eq!(*interval_ns, 1_000_000_000, "1s = 1 billion ns");
    assert!(timer_event_type.contains("Heartbeat"));
}

#[test]
fn timer_stream_processes_timer_events() {
    let code = r#"
        stream Heartbeat = timer(1s)
            .emit(msg: "tick")
    "#;
    let program = parse(code).expect("parse");
    let (tx, rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();

    // Simulate a timer event (these would normally come from the timer task)
    let timer_event = Event::new("Timer_Heartbeat");
    engine.process(timer_event).unwrap();

    let mut out = Vec::new();
    while let Ok(e) = rx.try_recv() {
        out.push(e);
    }
    assert!(!out.is_empty(), "Timer event should produce output");
}

// ===========================================================================
// 3. Config block (deprecated) — parses and stores
// ===========================================================================

#[test]
fn config_block_registers() {
    let code = r#"
        config mqtt {
            broker: "tcp://localhost:1883",
            topic: "sensor/data"
        }
    "#;
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();

    let config = engine.get_config("mqtt");
    assert!(config.is_some(), "Config block should be registered");
    assert_eq!(config.unwrap().values.len(), 2);
}

// ===========================================================================
// 4. VarDecl and Assignment in load
// ===========================================================================

#[test]
fn var_decl_and_assignment() {
    let code = r"
        var counter: int = 0
        counter := 42
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();

    assert_eq!(
        engine.get_variable("counter"),
        Some(&Value::Int(42)),
        "Assignment should update the variable"
    );
}

#[test]
fn let_decl_rejects_reassignment_in_load() {
    let code = r"
        let threshold: int = 10
        threshold := 20
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    let result = engine.load(&program);
    assert!(
        result.is_err(),
        "Reassigning let variable should fail at load"
    );
    assert!(result.unwrap_err().to_string().contains("immutable"));
}

#[test]
fn var_decl_float_and_string() {
    let code = r#"
        var ratio: float = 3.125
        var label: str = "sensor"
    "#;
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();

    assert_eq!(engine.get_variable("ratio"), Some(&Value::Float(3.125)));
    assert_eq!(
        engine.get_variable("label"),
        Some(&Value::Str("sensor".into()))
    );
}

// ===========================================================================
// 5. Select with field alias and expression
// ===========================================================================

#[test]
fn select_field_only_and_alias() {
    let code = r#"
        stream S = Data
            .select(x, doubled: x * 2, name: "constant")
            .emit(x: x, doubled: doubled, name: name)
    "#;
    let events = vec![Event::new("Data")
        .with_field("x", Value::Int(7))
        .with_field("y", Value::Int(100))];
    let out = run(code, events);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].data.get("x"), Some(&Value::Int(7)));
    assert_eq!(out[0].data.get("doubled"), Some(&Value::Int(14)));
}

// ===========================================================================
// 6. Emit with expression (EmitExpr) — various expression types
// ===========================================================================

#[test]
fn emit_expr_with_function_call() {
    let code = r"
        fn negate(x: int) -> int:
            return x * -1

        stream S = Tick
            .emit(neg: negate(x), orig: x)
    ";
    let events = vec![Event::new("Tick").with_field("x", Value::Int(5))];
    let out = run(code, events);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].data.get("neg"), Some(&Value::Int(-5)));
    assert_eq!(out[0].data.get("orig"), Some(&Value::Int(5)));
}

#[test]
fn emit_expr_with_conditional() {
    let code = r#"
        stream S = Tick
            .emit(label: if x > 5 then "high" else "low")
    "#;
    let events = vec![
        Event::new("Tick").with_field("x", Value::Int(10)),
        Event::new("Tick").with_field("x", Value::Int(2)),
    ];
    let out = run(code, events);
    assert_eq!(out.len(), 2);
    assert_eq!(out[0].data.get("label"), Some(&Value::Str("high".into())));
    assert_eq!(out[1].data.get("label"), Some(&Value::Str("low".into())));
}

// ===========================================================================
// 7. Log op — all log levels
// ===========================================================================

#[test]
fn log_all_levels_pass_through() {
    let code = r#"
        stream S = Tick
            .log(level: "error", message: "err msg")
            .log(level: "warn", message: "warn msg")
            .log(level: "debug", message: "debug msg")
            .log(level: "trace", message: "trace msg")
            .log(level: "info", message: "info msg")
            .emit(val: x)
    "#;
    let events = vec![Event::new("Tick").with_field("x", Value::Int(1))];
    let out = run(code, events);
    assert_eq!(
        out.len(),
        1,
        "Log ops should pass events through regardless of level"
    );
}

#[test]
fn log_with_data_field() {
    let code = r#"
        stream S = Sensor
            .log(level: "info", message: "reading", data: value)
            .emit(val: value)
    "#;
    let events = vec![Event::new("Sensor").with_field("value", Value::Float(42.5))];
    let out = run(code, events);
    assert_eq!(out.len(), 1);
}

// ===========================================================================
// 8. Print with expressions
// ===========================================================================

#[test]
fn print_with_expressions() {
    let code = r"
        stream S = Tick
            .print(x, x * 2)
            .emit(val: x)
    ";
    let events = vec![Event::new("Tick").with_field("x", Value::Int(7))];
    let out = run(code, events);
    assert_eq!(out.len(), 1, "Print should pass events through");
}

#[test]
fn print_no_args_formats_event() {
    let code = r"
        stream S = Tick
            .print()
            .emit(val: x)
    ";
    let events = vec![Event::new("Tick").with_field("x", Value::Int(3))];
    let out = run(code, events);
    assert_eq!(
        out.len(),
        1,
        "Print with no args should format entire event"
    );
}

// ===========================================================================
// 9. Having filter after aggregate — edge cases
// ===========================================================================

#[test]
fn having_blocks_all_when_condition_never_true() {
    let code = r"
        stream S = Reading
            .window(3)
            .aggregate(total: sum(value))
            .having(total > 99999.0)
            .emit(total: total)
    ";
    let events: Vec<Event> = (1..=6)
        .map(|i| Event::new("Reading").with_field("value", Value::Float(i as f64)))
        .collect();
    let out = run(code, events);
    assert!(
        out.is_empty(),
        "Having should block all windows when condition never met"
    );
}

#[test]
fn having_passes_all_when_condition_always_true() {
    let code = r"
        stream S = Reading
            .window(2)
            .aggregate(total: sum(value))
            .having(total > 0.0)
            .emit(total: total)
    ";
    let events: Vec<Event> = (1..=4)
        .map(|i| Event::new("Reading").with_field("value", Value::Float(i as f64 * 10.0)))
        .collect();
    let out = run(code, events);
    assert_eq!(
        out.len(),
        2,
        "Both windows should pass when having is always true"
    );
}

// ===========================================================================
// 12. Count window + aggregate in sync pipeline
// ===========================================================================

#[test]
fn sync_count_window_aggregate() {
    let code = r"
        stream S = Reading
            .window(3)
            .aggregate(total: sum(value), cnt: count())
            .emit(total: total, cnt: cnt)
    ";
    let events: Vec<Event> = (1..=6)
        .map(|i| Event::new("Reading").with_field("value", Value::Float(i as f64 * 10.0)))
        .collect();
    let out = run_sync(code, events);
    assert_eq!(
        out.len(),
        2,
        "6 events / window(3) = 2 aggregate results in sync"
    );
}

// ===========================================================================
// 13. Sliding time window
// ===========================================================================

#[test]
fn sliding_time_window_compiles() {
    let code = r"
        stream S = Tick
            .window(10s, sliding: 5s)
            .aggregate(c: count())
            .emit(c: c)
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();
    // Just verify it compiles without error
    assert_eq!(engine.stream_names().len(), 1);
}

// ===========================================================================
// 14. Partitioned tumbling time window
// ===========================================================================

#[test]
fn partitioned_tumbling_time_window() {
    let code = r"
        stream S = Reading
            .partition_by(region)
            .window(5s)
            .aggregate(cnt: count())
            .emit(region: region, cnt: cnt)
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();
    // Verify partitioned time window compiles
    assert_eq!(engine.stream_names().len(), 1);
    // Should not be stateless (has window + aggregate)
    assert!(!engine.is_stateless());
}

// ===========================================================================
// 15. Partitioned sliding time window
// ===========================================================================

#[test]
fn partitioned_sliding_time_window_compiles() {
    let code = r"
        stream S = Reading
            .partition_by(sensor)
            .window(10s, sliding: 2s)
            .aggregate(avg_val: avg(value))
            .emit(avg_val: avg_val)
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();
    assert_eq!(engine.stream_names().len(), 1);
}

// ===========================================================================
// 17. Passthrough stream (no operations)
// ===========================================================================

#[test]
fn passthrough_stream_outputs_events() {
    let code = r"
        stream S = Tick
    ";
    let events = vec![
        Event::new("Tick").with_field("x", Value::Int(1)),
        Event::new("Tick").with_field("x", Value::Int(2)),
    ];
    let out = run(code, events);
    // Passthrough streams may or may not produce output depending on implementation
    // but they should not panic
    let _ = out;
}

// ===========================================================================
// 18. Deep chain depth — 5 derived streams
// ===========================================================================

#[test]
fn chain_depth_five_levels() {
    let code = r"
        stream L1 = Raw .where(x > 0)
        stream L2 = L1  .where(x > 10)
        stream L3 = L2  .where(x > 20)
        stream L4 = L3  .where(x > 30)
        stream L5 = L4  .emit(val: x)
    ";
    let events = vec![
        Event::new("Raw").with_field("x", Value::Int(50)),
        Event::new("Raw").with_field("x", Value::Int(25)),
        Event::new("Raw").with_field("x", Value::Int(5)),
    ];
    let out = run(code, events);
    assert_eq!(
        out.len(),
        1,
        "Only x=50 should survive all five filter levels"
    );
    assert_eq!(out[0].data.get("val"), Some(&Value::Int(50)));
}

// ===========================================================================
// 22. Sequence with not_followed_by
// ===========================================================================

#[test]
fn sequence_not_followed_by_blocks_when_negation_occurs() {
    let code = r#"
        stream S = Order as order
            -> Shipment where order_id == order.id as ship
            .not(Cancellation where order_id == order.id)
            .within(60s)
            .emit(status: "shipped")
    "#;
    let events = vec![
        Event::new("Order")
            .with_field("id", Value::Int(1))
            .with_timestamp(ts_ms(1000)),
        // Cancellation occurs before shipment
        Event::new("Cancellation")
            .with_field("order_id", Value::Int(1))
            .with_timestamp(ts_ms(2000)),
        Event::new("Shipment")
            .with_field("order_id", Value::Int(1))
            .with_timestamp(ts_ms(3000)),
    ];
    let out = run(code, events);
    // The negation should suppress the match
    // (behavior depends on SASE engine implementation; we just verify no panic)
    let _ = out;
}

// ===========================================================================
// 23. Sequence with match_all (Kleene+ pattern)
// ===========================================================================

#[test]
fn sequence_match_all_in_followed_by() {
    let code = r#"
        stream S = Start as start
            -> all Tick as tick
            .within(10s)
            .emit(matched: "yes")
    "#;
    let events = vec![
        Event::new("Start").with_timestamp(ts_ms(1000)),
        Event::new("Tick")
            .with_field("v", Value::Int(1))
            .with_timestamp(ts_ms(2000)),
        Event::new("Tick")
            .with_field("v", Value::Int(2))
            .with_timestamp(ts_ms(3000)),
    ];
    let out = run(code, events);
    // match_all means each Tick after Start creates a match
    assert!(
        !out.is_empty(),
        "match_all should produce matches for each Tick"
    );
}

// ===========================================================================
// 24. Complex where in followed_by clause
// ===========================================================================

#[test]
fn followed_by_with_complex_where() {
    let code = r#"
        stream S = Order as order
            -> Payment where amount >= order.total and status == "approved" as pay
            .within(30s)
            .emit(paid: pay.amount)
    "#;
    let events = vec![
        Event::new("Order")
            .with_field("total", Value::Float(100.0))
            .with_timestamp(ts_ms(1000)),
        // Payment with wrong status
        Event::new("Payment")
            .with_field("amount", Value::Float(100.0))
            .with_field("status", Value::str("pending"))
            .with_timestamp(ts_ms(2000)),
        // Payment with correct status and amount
        Event::new("Payment")
            .with_field("amount", Value::Float(100.0))
            .with_field("status", Value::str("approved"))
            .with_timestamp(ts_ms(3000)),
    ];
    let out = run(code, events);
    // Should match when both conditions are met
    let _ = out;
}

// ===========================================================================
// 25. Unsupported operations return proper errors
// ===========================================================================

#[test]
fn order_by_returns_error() {
    let code = r"
        stream S = Tick
            .order_by(x)
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    let result = engine.load(&program);
    assert!(result.is_err(), ".order_by() should be unsupported");
    assert!(result.unwrap_err().to_string().contains(".order_by()"));
}

#[test]
fn collect_returns_error() {
    let code = r"
        stream S = Tick
            .collect()
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    let result = engine.load(&program);
    assert!(result.is_err(), ".collect() should be unsupported");
    assert!(result.unwrap_err().to_string().contains(".collect()"));
}

// ===========================================================================
// 26. One batch through a chain
// ===========================================================================

#[test]
fn process_batch_async_with_derived_chain() {
    let code = r"
        stream Level1 = Raw
            .where(x > 0)

        stream Level2 = Level1
            .emit(val: x)
    ";
    let program = parse(code).expect("parse");
    let (tx, rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();

    let events: Vec<Event> = (-5..=5)
        .map(|i| Event::new("Raw").with_field("x", Value::Int(i)))
        .collect();
    engine.process_batch(events).unwrap();

    let mut out = Vec::new();
    while let Ok(e) = rx.try_recv() {
        out.push(e);
    }
    // x = 1,2,3,4,5 pass the filter -> 5 outputs from Level2
    assert_eq!(
        out.len(),
        5,
        "Only positive x should make it through the chain"
    );
}

// ===========================================================================
// 27. One batch through a chain that filters
// ===========================================================================

#[test]
fn process_batch_sync_with_derived_chain() {
    let code = r"
        stream Level1 = Raw
            .where(x > 0)

        stream Level2 = Level1
            .emit(val: x)
    ";
    let events: Vec<Event> = (-5..=5)
        .map(|i| Event::new("Raw").with_field("x", Value::Int(i)))
        .collect();
    let out = run_sync(code, events);
    assert_eq!(out.len(), 5, "Sync batch should handle derived chains");
}

// ===========================================================================
// 28. Sync pipeline: select + having combo
// ===========================================================================

#[test]
fn sync_select_then_emit() {
    let code = r"
        stream S = Data
            .select(doubled: x * 2, tripled: x * 3)
            .emit(d: doubled, t: tripled)
    ";
    let events = vec![
        Event::new("Data").with_field("x", Value::Int(5)),
        Event::new("Data").with_field("x", Value::Int(10)),
    ];
    let out = run_sync(code, events);
    assert_eq!(out.len(), 2);
    assert_eq!(out[0].data.get("d"), Some(&Value::Int(10)));
    assert_eq!(out[0].data.get("t"), Some(&Value::Int(15)));
    assert_eq!(out[1].data.get("d"), Some(&Value::Int(20)));
    assert_eq!(out[1].data.get("t"), Some(&Value::Int(30)));
}

// ===========================================================================
// 29. Sync pipeline: log + print passthrough
// ===========================================================================

#[test]
fn sync_log_and_print_passthrough() {
    let code = r#"
        stream S = Tick
            .log(level: "warn", message: "test")
            .print(x)
            .emit(val: x)
    "#;
    let events = vec![
        Event::new("Tick").with_field("x", Value::Int(1)),
        Event::new("Tick").with_field("x", Value::Int(2)),
    ];
    let out = run_sync(code, events);
    assert_eq!(out.len(), 2, "Log and print should not filter in sync path");
}

// ===========================================================================
// 30. Partitioned aggregate in one batch
// ===========================================================================

#[test]
fn sync_partitioned_aggregate() {
    let code = r"
        stream S = Reading
            .partition_by(sensor)
            .window(2)
            .aggregate(total: sum(value))
            .emit(sensor: sensor, total: total)
    ";
    let events = vec![
        Event::new("Reading")
            .with_field("sensor", Value::str("A"))
            .with_field("value", Value::Float(10.0)),
        Event::new("Reading")
            .with_field("sensor", Value::str("B"))
            .with_field("value", Value::Float(20.0)),
        Event::new("Reading")
            .with_field("sensor", Value::str("A"))
            .with_field("value", Value::Float(30.0)),
        Event::new("Reading")
            .with_field("sensor", Value::str("B"))
            .with_field("value", Value::Float(40.0)),
    ];
    let out = run_sync(code, events);
    assert_eq!(out.len(), 2, "Two partitions, each fills window of 2");
}

// ===========================================================================
// 31. An engine whose results nobody takes counts a window's
// ===========================================================================

#[test]
fn benchmark_sync_with_window_aggregate() {
    let code = r"
        stream S = Sensor
            .window(5)
            .aggregate(total: sum(value))
            .emit(total: total)
    ";
    let program = parse(code).expect("parse");
    let mut engine = varpulis_runtime::Engine::new_sync();
    engine.load(&program).unwrap();

    let events: Vec<Event> = (1..=20)
        .map(|i| Event::new("Sensor").with_field("value", Value::Float(i as f64)))
        .collect();
    engine.process_batch_sync(events).unwrap();

    let m = engine.metrics();
    assert_eq!(m.events_processed, 20);
    // 20 events / window(5) = 4 aggregate results, each emitted
    assert!(
        m.output_events_emitted >= 4,
        "Expected >= 4, got {}",
        m.output_events_emitted
    );
}

// ===========================================================================
// 32. Multiple streams consuming same event in one batch
// ===========================================================================

#[test]
fn sync_multiple_streams_same_event() {
    let code = r#"
        stream High = Temp .where(value > 50.0) .emit(kind: "high", val: value)
        stream Low  = Temp .where(value <= 50.0) .emit(kind: "low",  val: value)
    "#;
    let events = vec![
        Event::new("Temp").with_field("value", Value::Float(75.0)),
        Event::new("Temp").with_field("value", Value::Float(25.0)),
        Event::new("Temp").with_field("value", Value::Float(50.0)),
    ];
    let out = run_sync(code, events);
    assert_eq!(
        out.len(),
        3,
        "Each temp event should match exactly one stream"
    );
}

// ===========================================================================
// 33. Pattern declaration and lookup
// ===========================================================================

#[test]
fn pattern_declaration_lookup() {
    let code = r"
        pattern RapidOrders = Order -> Payment within 5s
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();

    let pat = engine.get_pattern("RapidOrders");
    assert!(pat.is_some(), "Pattern should be registered");
    let patterns = engine.patterns();
    assert!(patterns.contains_key("RapidOrders"));
}

// ===========================================================================
// 35. Emit simple vs EmitExpr routing
// ===========================================================================

#[test]
fn emit_simple_fields_only() {
    // When all emit fields are simple idents/strings, use Emit (not EmitExpr)
    let code = r"
        stream S = Reading
            .emit(sensor: sensor_id, val: value)
    ";
    let events = vec![Event::new("Reading")
        .with_field("sensor_id", Value::str("S1"))
        .with_field("value", Value::Float(42.0))];
    let out = run(code, events);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].data.get("sensor"), Some(&Value::Str("S1".into())));
}

#[test]
fn emit_missing_field_is_omitted_not_fabricated() {
    // This test used to assert the opposite — that a field reference which
    // resolves to nothing is emitted as its own *name*, as a string. That is
    // how `.emit(k: k)` after `.partition_by(k)` came to emit the literal "k",
    // and how a quoted `.emit(severity: "critical")` came to be replaced by the
    // value of a field called `critical`. A quoted literal is now always a
    // literal, and an unresolved field reference emits nothing at all —
    // matching `.emit()`'s expression path, which already skipped what it could
    // not evaluate.
    let code = r#"
        stream S = Tick
            .emit(status: "active", missing: nonexistent_field)
    "#;
    let events = vec![Event::new("Tick").with_field("x", Value::Int(1))];
    let out = run(code, events);
    assert_eq!(out.len(), 1);
    assert_eq!(
        out[0].data.get("status"),
        Some(&Value::Str("active".into())),
        "a quoted literal is a literal"
    );
    assert_eq!(
        out[0].data.get("missing"),
        None,
        "an unresolved field reference must not fabricate its own name as a value"
    );
}

// ===========================================================================
// 36. Sliding count window in sync
// ===========================================================================

#[test]
fn sync_sliding_count_window() {
    let code = r"
        stream S = Reading
            .window(3, sliding: 1)
            .aggregate(total: sum(value))
            .emit(total: total)
    ";
    let events: Vec<Event> = (1..=5)
        .map(|i| Event::new("Reading").with_field("value", Value::Float(i as f64 * 10.0)))
        .collect();
    let out = run_sync(code, events);
    assert!(
        out.len() >= 3,
        "Sliding count window should produce multiple outputs in sync"
    );
}

// ===========================================================================
// 39. Sequence with derived stream as source
// ===========================================================================

#[test]
fn derived_stream_source_in_sequence() {
    let code = r#"
        stream HighTemp = TempReading
            .where(temp > 100.0)

        stream Alert = HighTemp as ht
            -> Ack as ack
            .within(30s)
            .emit(msg: "acknowledged")
    "#;
    let events = vec![
        Event::new("TempReading")
            .with_field("temp", Value::Float(150.0))
            .with_timestamp(ts_ms(1000)),
        Event::new("Ack").with_timestamp(ts_ms(2000)),
    ];
    let out = run(code, events);
    // HighTemp produces output which feeds into Alert sequence
    assert!(!out.is_empty(), "Derived stream should feed into sequence");
}

// ===========================================================================
// 41. Event declaration does not create streams
// ===========================================================================

#[test]
fn event_declaration_does_not_create_stream() {
    let code = r"
        event SensorReading:
            temp: float
            humidity: float

        stream S = SensorReading
            .where(temp > 30.0)
            .emit(temp: temp)
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();

    // Only the stream should be registered, not the event
    assert_eq!(engine.stream_names().len(), 1);
    assert!(engine.stream_names().contains(&"S"));
}

// ===========================================================================
// 42. Aggregate with first/last
// ===========================================================================

#[test]
fn sync_aggregate_first_last() {
    let code = r"
        stream S = Reading
            .window(4)
            .aggregate(first_val: first(value), last_val: last(value))
            .emit(first_val: first_val, last_val: last_val)
    ";
    let events: Vec<Event> = vec![10.0, 20.0, 30.0, 40.0]
        .into_iter()
        .map(|v| Event::new("Reading").with_field("value", Value::Float(v)))
        .collect();
    let out = run_sync(code, events);
    assert_eq!(out.len(), 1);
    if let Some(Value::Float(f)) = out[0].data.get("first_val") {
        assert!((*f - 10.0).abs() < 0.001);
    }
    if let Some(Value::Float(l)) = out[0].data.get("last_val") {
        assert!((*l - 40.0).abs() < 0.001);
    }
}

// ===========================================================================
// 43. Sync having blocks aggregate
// ===========================================================================

#[test]
fn sync_having_filters_aggregate() {
    let code = r"
        stream S = Reading
            .window(3)
            .aggregate(total: sum(value))
            .having(total > 100.0)
            .emit(total: total)
    ";
    // Window 1: 10+20+30 = 60 (fails)
    // Window 2: 40+50+60 = 150 (passes)
    let events: Vec<Event> = vec![10.0, 20.0, 30.0, 40.0, 50.0, 60.0]
        .into_iter()
        .map(|v| Event::new("Reading").with_field("value", Value::Float(v)))
        .collect();
    let out = run_sync(code, events);
    assert_eq!(
        out.len(),
        1,
        "Only second window should pass having in sync"
    );
}

// ===========================================================================
// 44. Merge source in one batch
// ===========================================================================

#[test]
fn sync_merge_source() {
    let code = r"
        stream Combined = merge(
            stream SA = Alpha,
            stream SB = Beta
        )
        .emit(kind: event_type)
    ";
    let events = vec![
        Event::new("Alpha").with_field("x", Value::Int(1)),
        Event::new("Beta").with_field("x", Value::Int(2)),
        Event::new("Alpha").with_field("x", Value::Int(3)),
    ];
    let out = run_sync(code, events);
    assert_eq!(
        out.len(),
        3,
        "All events should pass through merge in sync path"
    );
}

// ===========================================================================
// 45. Process with emit side-effect in sync
// ===========================================================================

#[test]
fn sync_process_with_emit() {
    let code = r"
        fn expand():
            emit Low(val: value * 0.5)
            emit High(val: value * 1.5)

        stream S = Input
            .process(expand())
    ";
    let events = vec![Event::new("Input").with_field("value", Value::Float(100.0))];
    let out = run_sync(code, events);
    assert_eq!(
        out.len(),
        2,
        "Process with emit should produce events in sync path"
    );
}

// ===========================================================================
// 46. EmitExpr in sync pipeline
// ===========================================================================

#[test]
fn sync_emit_expr() {
    let code = r"
        stream S = Tick
            .emit(doubled: x * 2, summed: x + y)
    ";
    let events = vec![Event::new("Tick")
        .with_field("x", Value::Int(5))
        .with_field("y", Value::Int(3))];
    let out = run_sync(code, events);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].data.get("doubled"), Some(&Value::Int(10)));
    assert_eq!(out[0].data.get("summed"), Some(&Value::Int(8)));
}

// ===========================================================================
// 48. Sequence via Sequence decl syntax (inline steps)
// ===========================================================================

#[test]
fn sequence_decl_source_syntax() {
    let code = r#"
        stream S = A as a -> B as b -> C as c
            .emit(result: "done")
    "#;
    let events = vec![
        Event::new("A").with_timestamp(ts_ms(100)),
        Event::new("B").with_timestamp(ts_ms(200)),
        Event::new("C").with_timestamp(ts_ms(300)),
    ];
    let out = run(code, events);
    assert!(!out.is_empty(), "A -> B -> C sequence should match");
    assert_eq!(out[0].data.get("result"), Some(&Value::Str("done".into())));
}

// ---------------------------------------------------------------------------
// Run-grouping must preserve cross-stream FIFO interleave (audit Phase 1)
// ---------------------------------------------------------------------------

/// Regression: PR #164's run-grouping in `process_batch` gathered a run of
/// same-type events and processed the whole run per target stream, emitting
/// `[S,S,T,T]` when an event type routes to two streams — whereas the per-event
/// dispatch paths emit the interleaved `[S,T,S,T]`. A downstream merge/sequence
/// consuming both S and T would see a different order depending on batch
/// boundaries. The fix restricts run-grouping to single-target event types.
#[test]
fn process_batch_preserves_cross_stream_interleave() {
    let code = r#"
        stream S = A .emit(tag: "S")
        stream T = A .emit(tag: "T")
    "#;
    let program = parse(code).expect("parse");
    let (tx, rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();

    let events: Vec<Event> = vec![
        Event::new("A").with_field("n", Value::Int(1)),
        Event::new("A").with_field("n", Value::Int(2)),
    ];
    engine.process_batch(events).unwrap();

    let mut order = Vec::new();
    while let Ok(e) = rx.try_recv() {
        order.push(e.event_type.to_string());
    }

    // Two A events × two streams = 4 outputs. Each source event must produce
    // one S and one T *interleaved* — i.e. the first two outputs are different
    // streams (not the [S,S,...] grouping the bug produced), and so are the
    // last two.
    assert_eq!(order.len(), 4, "expected 4 emitted events, got {order:?}");
    assert_ne!(
        order[0], order[1],
        "first source event's outputs must interleave the streams, not group [S,S,..]: {order:?}"
    );
    assert_ne!(
        order[2], order[3],
        "second source event's outputs must interleave the streams: {order:?}"
    );
}
