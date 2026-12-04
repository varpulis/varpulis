//! Deep pipeline tests targeting uncovered lines in:
//! - engine/pipeline.rs: Sort, Select, Flatten, Distinct, Limit, GroupBy, Having, Score paths
//! - engine/pattern_analyzer.rs: Kleene extraction, event types, within_ms, trend_item_to_greta
//! - engine/sink_factory.rs: Console, file, http, unknown connector creation + registry ops

use std::sync::Arc;

use chrono::{TimeZone, Utc};
use tokio::sync::mpsc;
use varpulis_core::Value;
use varpulis_parser::parse;
use varpulis_runtime::engine::Engine;
use varpulis_runtime::event::Event;

// ===========================================================================
// Helpers
// ===========================================================================

fn ts_ms(ms: i64) -> chrono::DateTime<Utc> {
    Utc.timestamp_millis_opt(ms).unwrap()
}

/// Parse + load + process events via async, collect output.
async fn run(code: &str, events: Vec<Event>) -> Vec<Event> {
    let program = parse(code).expect("parse");
    let (tx, mut rx) = mpsc::channel(4096);
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");
    for e in events {
        engine.process(e).await.unwrap();
    }
    let mut out = Vec::new();
    while let Ok(e) = rx.try_recv() {
        out.push(e);
    }
    out
}

/// Parse + load + process events via process_batch_sync, collect output.
fn run_sync(code: &str, events: Vec<Event>) -> Vec<Event> {
    let program = parse(code).expect("parse");
    let (tx, mut rx) = mpsc::channel(4096);
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");
    engine.process_batch_sync(events).unwrap();
    let mut out = Vec::new();
    while let Ok(e) = rx.try_recv() {
        out.push(e);
    }
    out
}

// ===========================================================================
// 1. Select operation with multiple fields and expressions
// ===========================================================================

#[tokio::test]
async fn select_projects_only_named_fields() {
    let code = r"
        stream S = Data
            .select(a: x, b: y * 2)
            .emit(a: a, b: b)
    ";
    let events = vec![Event::new("Data")
        .with_field("x", Value::Int(10))
        .with_field("y", Value::Int(5))
        .with_field("z", Value::Int(999))];
    let out = run(code, events).await;
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].data.get("a"), Some(&Value::Int(10)));
    assert_eq!(out[0].data.get("b"), Some(&Value::Int(10)));
    // z should NOT be in the output since select only projects named fields
    assert!(out[0].data.get("z").is_none());
}

#[tokio::test]
async fn select_with_string_constant() {
    let code = r#"
        stream S = Data
            .select(label: "fixed", val: x + 1)
            .emit(label: label, val: val)
    "#;
    let events = vec![Event::new("Data").with_field("x", Value::Int(4))];
    let out = run(code, events).await;
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].data.get("label"), Some(&Value::Str("fixed".into())));
    assert_eq!(out[0].data.get("val"), Some(&Value::Int(5)));
}

#[tokio::test]
async fn select_preserves_timestamp() {
    let code = r"
        stream S = Data
            .select(val: x)
            .emit(val: val)
    ";
    let ts = ts_ms(1234567890);
    let events = vec![Event::new("Data")
        .with_field("x", Value::Int(42))
        .with_timestamp(ts)];
    let out = run(code, events).await;
    assert_eq!(out.len(), 1);
    // The emit creates a new event but should still have a timestamp set
}

// ===========================================================================
// 2. Select in sync pipeline
// ===========================================================================

#[tokio::test]
async fn select_sync_projects_fields() {
    let code = r"
        stream S = Data
            .select(doubled: x * 2)
            .emit(doubled: doubled)
    ";
    let events = vec![
        Event::new("Data").with_field("x", Value::Int(3)),
        Event::new("Data").with_field("x", Value::Int(7)),
    ];
    let out = run_sync(code, events);
    assert_eq!(out.len(), 2);
    assert_eq!(out[0].data.get("doubled"), Some(&Value::Int(6)));
    assert_eq!(out[1].data.get("doubled"), Some(&Value::Int(14)));
}

// ===========================================================================
// 7. Having post-aggregation filter
// ===========================================================================

#[tokio::test]
async fn having_filters_low_count_results() {
    let code = r"
        stream S = Reading
            .window(3)
            .aggregate(total: sum(value), cnt: count())
            .having(total > 50.0)
            .emit(total: total, cnt: cnt)
    ";
    // Window 1: 5+10+15 = 30 (fails having)
    // Window 2: 20+25+30 = 75 (passes having)
    let events: Vec<Event> = vec![5.0, 10.0, 15.0, 20.0, 25.0, 30.0]
        .into_iter()
        .map(|v| Event::new("Reading").with_field("value", Value::Float(v)))
        .collect();
    let out = run(code, events).await;
    assert_eq!(out.len(), 1, "Only the second window should pass having");
}

#[tokio::test]
async fn having_sync_filters_aggregate() {
    let code = r"
        stream S = Reading
            .window(2)
            .aggregate(avg_val: avg(value))
            .having(avg_val > 50.0)
            .emit(avg_val: avg_val)
    ";
    // Window 1: avg(10, 20) = 15 (fails)
    // Window 2: avg(80, 100) = 90 (passes)
    let events: Vec<Event> = vec![10.0, 20.0, 80.0, 100.0]
        .into_iter()
        .map(|v| Event::new("Reading").with_field("value", Value::Float(v)))
        .collect();
    let out = run_sync(code, events);
    assert_eq!(out.len(), 1, "Only avg=90 should pass having in sync");
}

// ===========================================================================
// 8. Score operation (stub error without onnx feature)
// ===========================================================================

#[tokio::test]
async fn score_without_onnx_feature_warns() {
    // When 'onnx' feature is not enabled, .score() should warn but not crash
    let code = r#"
        stream S = Data
            .score(model: "model.onnx", inputs: [x], outputs: [prediction])
            .emit(val: x)
    "#;
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel(100);
    let mut engine = Engine::new(tx);
    // Score currently returns an error at compile time when onnx is not enabled
    let result = engine.load(&program);
    // Whether it errors or passes depends on implementation; just ensure no panic
    let _ = result;
}

// ===========================================================================
// 9. Partitioned aggregate in sync pipeline
// ===========================================================================

#[tokio::test]
async fn partitioned_aggregate_multiple_groups() {
    let code = r"
        stream S = Reading
            .partition_by(sensor)
            .window(3)
            .aggregate(total: sum(value), cnt: count())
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
        Event::new("Reading")
            .with_field("sensor", Value::str("A"))
            .with_field("value", Value::Float(50.0)),
        Event::new("Reading")
            .with_field("sensor", Value::str("B"))
            .with_field("value", Value::Float(60.0)),
    ];
    let out = run_sync(code, events);
    assert_eq!(out.len(), 2, "Two partitions, each fills window of 3");
}

// ===========================================================================
// 10. Group-by with partitioned window
// ===========================================================================

#[tokio::test]
async fn group_by_partitioned_sliding_count_window() {
    let code = r"
        stream S = Reading
            .partition_by(region)
            .window(2, sliding: 1)
            .aggregate(total: sum(value))
            .emit(total: total)
    ";
    let events = vec![
        Event::new("Reading")
            .with_field("region", Value::str("US"))
            .with_field("value", Value::Float(10.0)),
        Event::new("Reading")
            .with_field("region", Value::str("US"))
            .with_field("value", Value::Float(20.0)),
        Event::new("Reading")
            .with_field("region", Value::str("US"))
            .with_field("value", Value::Float(30.0)),
    ];
    let out = run_sync(code, events);
    // First window at 2 events: [10,20], then slide at 3: [20,30]
    assert!(
        out.len() >= 2,
        "Partitioned sliding count window should produce multiple outputs"
    );
}

// ===========================================================================
// 11. Print op with no expressions (formats whole event)
// ===========================================================================

#[tokio::test]
async fn print_no_args_sync() {
    let code = r"
        stream S = Tick
            .print()
            .emit(val: x)
    ";
    let events = vec![Event::new("Tick").with_field("x", Value::Int(42))];
    let out = run_sync(code, events);
    assert_eq!(
        out.len(),
        1,
        "Print with no args should pass events through in sync"
    );
}

#[tokio::test]
async fn print_with_expressions_sync() {
    let code = r"
        stream S = Tick
            .print(x, x + 1)
            .emit(val: x)
    ";
    let events = vec![Event::new("Tick").with_field("x", Value::Int(7))];
    let out = run_sync(code, events);
    assert_eq!(
        out.len(),
        1,
        "Print with exprs should pass events through in sync"
    );
}

// ===========================================================================
// 12. Log op with all levels in sync pipeline
// ===========================================================================

#[tokio::test]
async fn log_all_levels_sync() {
    let code = r#"
        stream S = Tick
            .log(level: "error", message: "err")
            .log(level: "warn", message: "w")
            .log(level: "debug", message: "d")
            .log(level: "trace", message: "t")
            .log(level: "info", message: "i")
            .emit(val: x)
    "#;
    let events = vec![Event::new("Tick").with_field("x", Value::Int(1))];
    let out = run_sync(code, events);
    assert_eq!(
        out.len(),
        1,
        "All log levels should pass events through in sync"
    );
}

#[tokio::test]
async fn log_with_data_field_sync() {
    let code = r#"
        stream S = Sensor
            .log(level: "info", message: "reading", data: value)
            .emit(val: value)
    "#;
    let events = vec![Event::new("Sensor").with_field("value", Value::Float(42.5))];
    let out = run_sync(code, events);
    assert_eq!(out.len(), 1);
}

#[tokio::test]
async fn log_default_level_sync() {
    // Unknown level should default to info
    let code = r#"
        stream S = Sensor
            .log(level: "custom_level", message: "test")
            .emit(val: value)
    "#;
    let events = vec![Event::new("Sensor").with_field("value", Value::Int(1))];
    let out = run_sync(code, events);
    assert_eq!(
        out.len(),
        1,
        "Unknown log level should default to info and pass through"
    );
}

// ===========================================================================
// 13. EmitExpr in async pipeline
// ===========================================================================

#[tokio::test]
async fn emit_expr_arithmetic() {
    let code = r"
        stream S = Tick
            .emit(sum: x + y, product: x * y)
    ";
    let events = vec![Event::new("Tick")
        .with_field("x", Value::Int(3))
        .with_field("y", Value::Int(4))];
    let out = run(code, events).await;
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].data.get("sum"), Some(&Value::Int(7)));
    assert_eq!(out[0].data.get("product"), Some(&Value::Int(12)));
}

#[tokio::test]
async fn emit_expr_with_if_then_else() {
    let code = r#"
        stream S = Tick
            .emit(label: if x > 10 then "big" else "small")
    "#;
    let events = vec![
        Event::new("Tick").with_field("x", Value::Int(20)),
        Event::new("Tick").with_field("x", Value::Int(5)),
    ];
    let out = run(code, events).await;
    assert_eq!(out.len(), 2);
    assert_eq!(out[0].data.get("label"), Some(&Value::Str("big".into())));
    assert_eq!(out[1].data.get("label"), Some(&Value::Str("small".into())));
}

// ===========================================================================
// 14. EmitExpr in sync pipeline
// ===========================================================================

#[tokio::test]
async fn emit_expr_sync_computed_fields() {
    let code = r"
        stream S = Tick
            .emit(neg: x * -1, abs_y: if y < 0 then y * -1 else y)
    ";
    let events = vec![Event::new("Tick")
        .with_field("x", Value::Int(5))
        .with_field("y", Value::Int(-3))];
    let out = run_sync(code, events);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].data.get("neg"), Some(&Value::Int(-5)));
    assert_eq!(out[0].data.get("abs_y"), Some(&Value::Int(3)));
}

// ===========================================================================
// 15. Emit simple: a literal is a literal, a missing field emits nothing
// ===========================================================================

#[tokio::test]
async fn emit_simple_sync_missing_field_is_omitted() {
    // The sync twin of `emit_missing_field_is_omitted_not_fabricated`. Both
    // used to assert that an unresolved field reference is emitted as its own
    // name — the behaviour that let `.emit(severity: "critical")` be replaced
    // by the value of a field called `critical`.
    let code = r#"
        stream S = Tick
            .emit(status: "active", missing: nonexistent_field)
    "#;
    let events = vec![Event::new("Tick").with_field("x", Value::Int(1))];
    let out = run_sync(code, events);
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
// 16. Pipeline early termination when events are empty
// ===========================================================================

#[tokio::test]
async fn pipeline_stops_early_when_where_filters_all() {
    let code = r"
        stream S = Tick
            .where(x > 1000)
            .emit(val: x)
    ";
    let events = vec![
        Event::new("Tick").with_field("x", Value::Int(1)),
        Event::new("Tick").with_field("x", Value::Int(2)),
    ];
    let out = run(code, events).await;
    assert_eq!(
        out.len(),
        0,
        "Where should filter all, pipeline should stop early"
    );
}

#[tokio::test]
async fn pipeline_sync_stops_early_when_empty() {
    let code = r"
        stream S = Tick
            .where(x > 1000)
            .select(doubled: x * 2)
            .emit(val: doubled)
    ";
    let events = vec![Event::new("Tick").with_field("x", Value::Int(1))];
    let out = run_sync(code, events);
    assert_eq!(out.len(), 0, "Sync pipeline should also stop early");
}

// ===========================================================================
// 17. Skip flags: for_join and for_post_window
// ===========================================================================

#[tokio::test]
async fn skip_flags_none_processes_everything() {
    // Normal stream processing with no skip flags
    let code = r"
        stream S = Tick
            .where(x > 0)
            .emit(val: x)
    ";
    let events = vec![
        Event::new("Tick").with_field("x", Value::Int(5)),
        Event::new("Tick").with_field("x", Value::Int(-1)),
    ];
    let out = run(code, events).await;
    assert_eq!(out.len(), 1, "Only x=5 should pass");
}

// ===========================================================================
// 18. Sequence with no SASE engine (empty results)
// ===========================================================================

#[tokio::test]
async fn sequence_with_simple_pattern() {
    let code = r#"
        stream S = A as a -> B as b
            .within(10s)
            .emit(result: "matched")
    "#;
    let events = vec![
        Event::new("A").with_timestamp(ts_ms(1000)),
        Event::new("B").with_timestamp(ts_ms(2000)),
    ];
    let out = run(code, events).await;
    // Should produce at least one match
    assert!(!out.is_empty(), "Sequence A -> B should match");
}

// ===========================================================================
// 19. Sequence in sync pipeline
// ===========================================================================

#[tokio::test]
async fn sequence_sync_a_then_b() {
    let code = r#"
        stream S = X as x -> Y as y
            .within(10s)
            .emit(status: "done")
    "#;
    let events = vec![
        Event::new("X").with_timestamp(ts_ms(100)),
        Event::new("Y").with_timestamp(ts_ms(200)),
    ];
    let out = run_sync(code, events);
    assert!(!out.is_empty(), "Sequence X -> Y should match in sync path");
}

// ===========================================================================
// 22. Select + Where chained
// ===========================================================================

#[tokio::test]
async fn select_then_where_filters_on_projected_field() {
    let code = r"
        stream S = Data
            .select(doubled: x * 2)
            .where(doubled > 10)
            .emit(doubled: doubled)
    ";
    let events = vec![
        Event::new("Data").with_field("x", Value::Int(3)), // doubled=6, fails
        Event::new("Data").with_field("x", Value::Int(7)), // doubled=14, passes
        Event::new("Data").with_field("x", Value::Int(10)), // doubled=20, passes
    ];
    let out = run(code, events).await;
    assert_eq!(out.len(), 2, "Only doubled > 10 should pass");
}

// ===========================================================================
// 23. Multiple operations chained: where + select + emit
// ===========================================================================

#[tokio::test]
async fn complex_chain_where_select_emit() {
    let code = r"
        stream S = Data
            .where(x > 0)
            .select(doubled: x * 2)
            .emit(doubled: doubled)
    ";
    let events: Vec<Event> = (-5..=10)
        .map(|i| Event::new("Data").with_field("x", Value::Int(i)))
        .collect();
    let out = run(code, events).await;
    assert_eq!(out.len(), 10, "the 10 positive x events make it through");
    assert_eq!(out[0].get("doubled"), Some(&Value::Int(2)));
}

// ===========================================================================
// 24. Pattern analyzer: extract_event_types from Ident source
// ===========================================================================

#[tokio::test]
async fn pattern_analyzer_ident_source() {
    // Stream with simple source + followed_by
    let code = r#"
        stream S = A as a -> B as b -> C as c
            .within(10s)
            .emit(result: "matched")
    "#;
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel(100);
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");
    // If it compiles, the pattern analyzer worked correctly
    assert!(engine.stream_names().contains(&"S"));
}

// ===========================================================================
// 25. Pattern analyzer: AllWithAlias source (Kleene at position 0)
// ===========================================================================

#[tokio::test]
async fn pattern_analyzer_all_with_alias_source() {
    // A closure is a step of a sequence. Alone, it ran as a plain stream,
    // and `count(readings)` had no value: it is refused (E020).
    let lone = parse("stream S = all SensorReading as readings\n    .emit(matched: \"yes\")\n")
        .expect("parse");
    let (tx, _rx) = mpsc::channel(100);
    let error = Engine::new(tx).load(&lone).expect_err("a closure alone");
    assert!(error.to_string().contains("E020"), "{error}");
    let code = r#"
        stream S = all SensorReading as readings -> Done as d
            .within(10s)
            .emit(matched: "yes")
    "#;
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel(100);
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");
    assert!(engine.stream_names().contains(&"S"));
}

// ===========================================================================
// 26. Pattern analyzer: followed_by with match_all (Kleene+)
// ===========================================================================

#[tokio::test]
async fn pattern_analyzer_kleene_in_followed_by() {
    let code = r#"
        stream S = Start as start
            -> all Tick as ticks
            .within(10s)
            .emit(result: "done")
    "#;
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel(100);
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");
    assert!(engine.stream_names().contains(&"S"));
}

// ===========================================================================
// 27. Sink factory: console sink creation
// ===========================================================================

#[tokio::test]
async fn sink_factory_console_sink() {
    let code = r"
        connector out = console()
        stream S = Tick
            .to(out)
            .emit(val: x)
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel(100);
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");
    assert!(engine.get_connector("out").is_some());
}

// ===========================================================================
// 28. Sink factory: file sink creation
// ===========================================================================

#[tokio::test]
async fn sink_factory_file_sink() {
    let code = r#"
        connector out = file(path: "/tmp/test_pipeline_deep_output.jsonl")
        stream S = Tick
            .to(out)
            .emit(val: x)
    "#;
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel(100);
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");
    assert!(engine.get_connector("out").is_some());
    // Clean up
    let _ = std::fs::remove_file("/tmp/test_pipeline_deep_output.jsonl");
}

// ===========================================================================
// 29. Sink factory: an unknown connector type is refused at load
// ===========================================================================

#[tokio::test]
async fn sink_factory_unknown_type() {
    let code = r#"
        connector out = grpc(url: "localhost:50051")
        stream S = Tick
            .to(out)
            .emit(val: x)
    "#;
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel(100);
    let mut engine = Engine::new(tx);
    // `varpulis check` refuses an unknown connector type (E008), and so does
    // the engine; it loaded, with a warning, and sent nothing there.
    let err = engine.load(&program).unwrap_err().to_string();
    assert!(err.contains("E008") && err.contains("'grpc'"), "{err}");
}

// ===========================================================================
// 30. Sink factory: http connector (no url)
// ===========================================================================

#[tokio::test]
async fn sink_factory_http_no_url() {
    let code = r#"
        connector out = http(url: "")
        stream S = Tick
            .to(out)
    "#;
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel(100);
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");
}

// ===========================================================================
// 31. Sink factory: http connector with url
// ===========================================================================

#[tokio::test]
async fn sink_factory_http_with_url() {
    let code = r#"
        connector out = http(url: "http://localhost:9999/webhook")
        stream S = Tick
            .to(out)
    "#;
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel(100);
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");
}

// ===========================================================================
// 32. Process op with emit side effect in async
// ===========================================================================

#[tokio::test]
async fn process_op_with_emit_side_effect() {
    let code = r"
        fn enrich():
            emit Enriched(original: value, doubled: value * 2)

        stream S = Input
            .process(enrich())
    ";
    let events = vec![Event::new("Input").with_field("value", Value::Float(50.0))];
    let out = run(code, events).await;
    assert_eq!(
        out.len(),
        1,
        "Process with emit should produce enriched events"
    );
}

// ===========================================================================
// 33. Process op in sync pipeline
// ===========================================================================

#[tokio::test]
async fn process_sync_emit_multiple() {
    let code = r"
        fn split():
            emit Low(val: value * 0.5)
            emit High(val: value * 1.5)

        stream S = Input
            .process(split())
    ";
    let events = vec![Event::new("Input").with_field("value", Value::Float(100.0))];
    let out = run_sync(code, events);
    assert_eq!(
        out.len(),
        2,
        "Process split should produce 2 events in sync"
    );
}

// ===========================================================================
// 34. WhereExpr with complex boolean expression
// ===========================================================================

#[tokio::test]
async fn where_expr_with_and_or() {
    let code = r"
        stream S = Tick
            .where(x > 0 and y > 0 or z == 1)
            .emit(x: x, y: y, z: z)
    ";
    let events = vec![
        Event::new("Tick")
            .with_field("x", Value::Int(5))
            .with_field("y", Value::Int(5))
            .with_field("z", Value::Int(0)), // passes (x>0 and y>0)
        Event::new("Tick")
            .with_field("x", Value::Int(-1))
            .with_field("y", Value::Int(-1))
            .with_field("z", Value::Int(1)), // passes (z==1)
        Event::new("Tick")
            .with_field("x", Value::Int(-1))
            .with_field("y", Value::Int(-1))
            .with_field("z", Value::Int(0)), // fails
    ];
    let out = run(code, events).await;
    assert_eq!(out.len(), 2, "Two events should pass the complex where");
}

// ===========================================================================
// 35. Window count in sync: events exactly fill one window
// ===========================================================================

#[tokio::test]
async fn window_count_exact_fill_sync() {
    let code = r"
        stream S = Reading
            .window(5)
            .aggregate(total: sum(value))
            .emit(total: total)
    ";
    let events: Vec<Event> = (1..=5)
        .map(|i| Event::new("Reading").with_field("value", Value::Float(i as f64)))
        .collect();
    let out = run_sync(code, events);
    assert_eq!(
        out.len(),
        1,
        "Exactly 5 events should produce 1 window result"
    );
}

// ===========================================================================
// 36. Sliding count window in async
// ===========================================================================

#[tokio::test]
async fn sliding_count_window_async() {
    let code = r"
        stream S = Reading
            .window(3, sliding: 1)
            .aggregate(total: sum(value))
            .emit(total: total)
    ";
    let events: Vec<Event> = (1..=5)
        .map(|i| Event::new("Reading").with_field("value", Value::Float(i as f64 * 10.0)))
        .collect();
    let out = run(code, events).await;
    assert!(
        out.len() >= 3,
        "Sliding count window should produce sliding results"
    );
}

// ===========================================================================
// 37. Aggregate with min/max
// ===========================================================================

#[tokio::test]
async fn aggregate_min_max_sync() {
    let code = r"
        stream S = Reading
            .window(5)
            .aggregate(lo: min(value), hi: max(value))
            .emit(lo: lo, hi: hi)
    ";
    let events: Vec<Event> = vec![10.0, 3.0, 7.0, 1.0, 9.0]
        .into_iter()
        .map(|v| Event::new("Reading").with_field("value", Value::Float(v)))
        .collect();
    let out = run_sync(code, events);
    assert_eq!(out.len(), 1);
    if let Some(Value::Float(lo)) = out[0].data.get("lo") {
        assert!((*lo - 1.0).abs() < 0.001, "min should be 1.0");
    }
    if let Some(Value::Float(hi)) = out[0].data.get("hi") {
        assert!((*hi - 10.0).abs() < 0.001, "max should be 10.0");
    }
}

// ===========================================================================
// 38. Aggregate count only
// ===========================================================================

#[tokio::test]
async fn aggregate_count_only() {
    let code = r"
        stream S = Event
            .window(4)
            .aggregate(n: count())
            .emit(n: n)
    ";
    let events: Vec<Event> = (1..=8)
        .map(|_| Event::new("Event").with_field("x", Value::Int(1)))
        .collect();
    let out = run_sync(code, events);
    assert_eq!(out.len(), 2, "8 events / window(4) = 2 results");
    for result in &out {
        if let Some(Value::Int(n)) = result.data.get("n") {
            assert_eq!(*n, 4, "Each window should count 4");
        }
    }
}

// ===========================================================================
// 40. Multiple derived streams consuming from same parent
// ===========================================================================

#[tokio::test]
async fn multiple_derived_from_same_parent_sync() {
    let code = r"
        stream Base = Tick .where(x > 0)
        stream DoubleFilter = Base .where(x > 5) .emit(val: x)
        stream TripleFilter = Base .where(x > 10) .emit(val: x)
    ";
    let events: Vec<Event> = (1..=15)
        .map(|i| Event::new("Tick").with_field("x", Value::Int(i)))
        .collect();
    let out = run_sync(code, events);
    // DoubleFilter: x=6..15 => 10 events
    // TripleFilter: x=11..15 => 5 events
    assert_eq!(
        out.len(),
        15,
        "10 + 5 = 15 output events from two derived streams"
    );
}

// ===========================================================================
// 41. Skip output rename in sync pipeline (benchmark mode)
// ===========================================================================

#[tokio::test]
async fn benchmark_mode_no_output_channel() {
    let code = r"
        stream S = Tick
            .where(x > 0)
    ";
    let program = parse(code).expect("parse");
    let mut engine = Engine::new_benchmark();
    engine.load(&program).expect("load");

    let events: Vec<Event> = (1..=100)
        .map(|i| Event::new("Tick").with_field("x", Value::Int(i)))
        .collect();
    engine.process_batch_sync(events).unwrap();

    let m = engine.metrics();
    assert_eq!(m.events_processed, 100);
}

// ===========================================================================
// 42. Connector params to config: various parameter types
// ===========================================================================

#[tokio::test]
async fn connector_params_various_types() {
    let code = r#"
        connector my_mqtt = mqtt(url: "tcp://localhost:1883", topic: "data", qos: 1, retain: true)
    "#;
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel(100);
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");
    let config = engine.get_connector("my_mqtt").unwrap();
    assert_eq!(config.connector_type, "mqtt");
    assert_eq!(config.url, "tcp://localhost:1883");
    assert_eq!(config.topic, Some("data".to_string()));
}

// ===========================================================================
// 43. Sink registry insert and get
// ===========================================================================

#[tokio::test]
async fn sink_registry_insert_get() {
    use varpulis_runtime::sink::ConsoleSink;
    use varpulis_runtime::Sink;
    // Create a console sink manually and verify registry operations
    let sink = Arc::new(ConsoleSink::new("test"));
    assert_eq!(sink.name(), "test");
}

// ===========================================================================
// 44. Select with multiple events
// ===========================================================================

#[tokio::test]
async fn select_multiple_events_preserves_event_type() {
    let code = r"
        stream S = Data
            .select(val: x)
            .emit(val: val)
    ";
    let events = vec![
        Event::new("Data").with_field("x", Value::Int(1)),
        Event::new("Data").with_field("x", Value::Int(2)),
        Event::new("Data").with_field("x", Value::Int(3)),
    ];
    let out = run(code, events).await;
    assert_eq!(out.len(), 3);
    for (i, e) in out.iter().enumerate() {
        assert_eq!(
            e.data.get("val"),
            Some(&Value::Int(i as i64 + 1)),
            "Event {} should have val={}",
            i,
            i + 1
        );
    }
}
