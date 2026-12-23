//! Extended engine tests targeting uncovered paths in engine/mod.rs and engine/pipeline.rs.
//!
//! Covers: distinct, limit, group_by (partition_by), filter alias, first shorthand,
//! session/sliding/count windows, window+aggregate combos, batches, pattern
//! matching, edge cases, add_filter, and more.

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

/// Parse + load + process events, collect output.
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

/// Parse + load + process events via process_batch_sync, collect output.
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
// An aggregate function registered from Rust
// ===========================================================================

struct Total(f64);

impl varpulis_runtime::udf::Accumulator for Total {
    fn update(&mut self, value: &Value) {
        match value {
            Value::Int(n) => self.0 += *n as f64,
            Value::Float(x) => self.0 += x,
            _ => {}
        }
    }
    fn merge(&mut self, other: &dyn varpulis_runtime::udf::Accumulator) {
        self.update(&other.finish());
    }
    fn finish(&self) -> Value {
        Value::Float(self.0)
    }
    fn reset(&mut self) {
        self.0 = 0.0;
    }
    fn clone_box(&self) -> Box<dyn varpulis_runtime::udf::Accumulator> {
        Box::new(Self(self.0))
    }
}

struct TotalUdf;

impl varpulis_runtime::udf::AggregateUDF for TotalUdf {
    fn name(&self) -> &'static str {
        "total"
    }
    fn signature(&self) -> varpulis_runtime::udf::Signature {
        varpulis_runtime::udf::Signature {
            input_types: vec![varpulis_runtime::udf::TypeConstraint::Numeric],
            return_type: varpulis_core::Type::Float,
            variadic: None,
        }
    }
    fn init(&self) -> Box<dyn varpulis_runtime::udf::Accumulator> {
        Box::new(Total(0.0))
    }
}

#[test]
fn an_aggregate_registered_from_rust_loads_and_computes() {
    let program = parse(
        r"
        stream S = Reading
            .window(2)
            .aggregate(t: total(value))
            .emit(t: t)
    ",
    )
    .expect("parse");
    let (tx, rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.register_aggregate_udf(std::sync::Arc::new(TotalUdf));
    engine
        .load(&program)
        .expect("an aggregate registered from Rust loads");
    engine
        .process_batch(vec![
            Event::new("Reading").with_field("value", Value::Int(2)),
            Event::new("Reading").with_field("value", Value::Float(1.5)),
        ])
        .unwrap();
    let out = rx.try_recv().expect("one result");
    assert_eq!(out.data.get("t"), Some(&Value::Float(3.5)));
}

struct Twice;

impl varpulis_runtime::udf::ScalarUDF for Twice {
    fn name(&self) -> &'static str {
        "twice"
    }
    fn signature(&self) -> varpulis_runtime::udf::Signature {
        varpulis_runtime::udf::Signature {
            input_types: vec![varpulis_runtime::udf::TypeConstraint::Numeric],
            return_type: varpulis_core::Type::Int,
            variadic: None,
        }
    }
    fn evaluate(&self, args: &[Value]) -> Option<Value> {
        match args {
            [Value::Int(n)] => Some(Value::Int(n * 2)),
            _ => None,
        }
    }
}

/// No expression calls a scalar function registered from Rust: the
/// validator, which every load runs, refuses it as unknown (E050). It
/// loaded, and had no value, so `.where(twice(value) > 2)` never passed.
#[test]
fn a_scalar_function_registered_from_rust_is_refused() {
    let program = parse("stream S = Reading\n    .where(twice(value) > 2)\n    .emit(v: value)\n")
        .expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.register_scalar_udf(std::sync::Arc::new(Twice));
    let err = engine.load(&program).unwrap_err().to_string();
    assert!(err.contains("E050") && err.contains("'twice'"), "{err}");
}

// ===========================================================================
// 3. Partition_by with count window + aggregate
// ===========================================================================

#[test]
fn partition_by_count_window_aggregate() {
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
    let out = run(code, events);
    // Each partition fills its count window of 2 => 2 outputs
    assert_eq!(out.len(), 2, "Expected 2 partitioned results");
}

// ===========================================================================
// 4. Sliding count window
// ===========================================================================

#[test]
fn sliding_count_window_produces_multiple_outputs() {
    let code = r"
        stream S = Reading
            .window(3, sliding: 1)
            .aggregate(total: sum(value))
            .emit(total: total)
    ";
    let events: Vec<Event> = (1..=5)
        .map(|i| Event::new("Reading").with_field("value", Value::Float(i as f64 * 10.0)))
        .collect();
    let out = run(code, events);
    // Window size 3, slide 1: first output after 3 events, then one per event => 3 outputs
    assert!(
        out.len() >= 3,
        "Sliding count window should produce multiple outputs, got {}",
        out.len()
    );
}

// ===========================================================================
// 5. Count window basic
// ===========================================================================

#[test]
fn count_window_exact_fill() {
    let code = r"
        stream S = Reading
            .window(3)
            .aggregate(cnt: count())
            .emit(cnt: cnt)
    ";
    let events: Vec<Event> = (1..=6)
        .map(|i| Event::new("Reading").with_field("value", Value::Int(i)))
        .collect();
    let out = run(code, events);
    assert_eq!(out.len(), 2, "6 events / window of 3 = 2 outputs");
}

// ===========================================================================
// 6. Session window (event-time based)
// ===========================================================================

#[test]
fn session_window_with_aggregate() {
    let code = r"
        stream S = Click
            .window(session: 5s)
            .aggregate(clicks: count())
    ";
    let events = vec![
        Event::new("Click")
            .with_field("user", Value::str("u1"))
            .with_timestamp(ts_ms(1000)),
        Event::new("Click")
            .with_field("user", Value::str("u1"))
            .with_timestamp(ts_ms(3000)),
        // Large gap — triggers session close
        Event::new("Click")
            .with_field("user", Value::str("u1"))
            .with_timestamp(ts_ms(20000)),
    ];
    let out = run(code, events);
    // It should compile and run without errors.
    let _ = out;
}

// ===========================================================================
// 8. stream_names()
// ===========================================================================

#[test]
fn stream_names_returns_all() {
    let code = r"
        stream Alpha = X .emit(v: v)
        stream Beta  = Y .emit(v: v)
        stream Gamma = Z .emit(v: v)
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();

    let names = engine.stream_names();
    assert_eq!(names.len(), 3);
    assert!(names.contains(&"Alpha"));
    assert!(names.contains(&"Beta"));
    assert!(names.contains(&"Gamma"));
}

// ===========================================================================
// 9. Sync processing — process_batch_sync
// ===========================================================================

#[test]
fn process_batch_sync_filter_and_emit() {
    let code = r"
        stream S = Tick
            .where(x > 5)
            .emit(val: x)
    ";
    let events: Vec<Event> = (1..=10)
        .map(|i| Event::new("Tick").with_field("x", Value::Int(i)))
        .collect();
    let out = run_sync(code, events);
    assert_eq!(out.len(), 5, "Only x=6..10 should pass filter");
}

#[test]
fn process_batch_sync_empty_batch() {
    let code = r"
        stream S = Tick .emit(val: x)
    ";
    let program = parse(code).expect("parse");
    let (tx, rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();

    engine.process_batch(vec![]).unwrap();
    assert!(rx.try_recv().is_err(), "Empty batch => no output");
}

#[test]
fn process_batch_sync_with_sequence() {
    let code = r#"
        stream S = A as a -> B as b
            .emit(status: "matched")
    "#;
    let events = vec![Event::new("A"), Event::new("B")];
    let out = run_sync(code, events);
    assert!(
        !out.is_empty(),
        "Sync batch should handle sequence patterns"
    );
}

// ===========================================================================
// 10. Pattern matching — sequence with within + cross-event refs
// ===========================================================================

#[test]
fn sequence_with_within_cross_ref() {
    let code = r"
        stream S = Order as order
            -> Payment where amount == order.total as pay
            .within(10s)
            .emit(order_id: order.id, paid: pay.amount)
    ";
    let events = vec![
        Event::new("Order")
            .with_field("id", Value::Int(100))
            .with_field("total", Value::Float(50.0))
            .with_timestamp(ts_ms(1000)),
        Event::new("Payment")
            .with_field("amount", Value::Float(50.0))
            .with_timestamp(ts_ms(2000)),
    ];
    let out = run(code, events);
    assert!(!out.is_empty(), "Should match Payment with matching amount");
}

#[test]
fn sequence_three_step_chain() {
    let code = r#"
        stream Pipeline = Start as s
            -> Middle as m
            -> End as e
            .within(30s)
            .emit(label: "complete")
    "#;
    let events = vec![
        Event::new("Start").with_timestamp(ts_ms(1000)),
        Event::new("Middle").with_timestamp(ts_ms(2000)),
        Event::new("End").with_timestamp(ts_ms(3000)),
    ];
    let out = run(code, events);
    assert!(!out.is_empty(), "Three-step sequence should match");
    assert_eq!(
        out[0].data.get("label"),
        Some(&Value::Str("complete".into()))
    );
}

#[test]
fn sequence_no_match_when_out_of_order() {
    let code = r#"
        stream S = A -> B -> C
            .emit(ok: "yes")
    "#;
    let events = vec![Event::new("C"), Event::new("B"), Event::new("A")];
    let out = run(code, events);
    assert!(out.is_empty(), "Reversed order should not match");
}

// ===========================================================================
// 11. Edge cases
// ===========================================================================

#[test]
fn processing_event_with_no_matching_stream() {
    let code = r"
        stream S = Alpha
            .emit(val: x)
    ";
    let events = vec![
        Event::new("Beta").with_field("x", Value::Int(1)),
        Event::new("Gamma").with_field("x", Value::Int(2)),
    ];
    let out = run(code, events);
    assert!(
        out.is_empty(),
        "Unmatched event types should produce no output"
    );
}

#[test]
fn empty_program_processes_events() {
    let code = "";
    let events = vec![Event::new("Anything")];
    let out = run(code, events);
    assert!(out.is_empty(), "Empty program should produce no output");
}

#[test]
fn program_with_only_event_decls() {
    let code = r"
        event Sensor:
            temp: float
            humidity: float
    ";
    let events = vec![Event::new("Sensor")
        .with_field("temp", Value::Float(25.0))
        .with_field("humidity", Value::Float(60.0))];
    let out = run(code, events);
    assert!(
        out.is_empty(),
        "Event-only program with no streams should produce no output"
    );
}

#[test]
fn multiple_streams_consuming_same_event_type() {
    let code = r#"
        stream Hot  = Temp .where(value > 100.0) .emit(kind: "hot",  v: value)
        stream Cold = Temp .where(value < 0.0)   .emit(kind: "cold", v: value)
        stream Warm = Temp .where(value >= 0.0 and value <= 100.0) .emit(kind: "warm", v: value)
    "#;
    let events = vec![
        Event::new("Temp").with_field("value", Value::Float(150.0)),
        Event::new("Temp").with_field("value", Value::Float(-10.0)),
        Event::new("Temp").with_field("value", Value::Float(50.0)),
    ];
    let out = run(code, events);
    assert_eq!(out.len(), 3, "Each event should match exactly one stream");

    let kinds: Vec<&Value> = out.iter().filter_map(|e| e.data.get("kind")).collect();
    assert!(kinds.contains(&&Value::Str("hot".into())));
    assert!(kinds.contains(&&Value::Str("cold".into())));
    assert!(kinds.contains(&&Value::Str("warm".into())));
}

// ===========================================================================
// 12. An engine whose results nobody takes: it counts them
// ===========================================================================

#[test]
fn benchmark_engine_processes_without_panic() {
    let code = r"
        stream S = Tick
            .where(x > 0)
            .emit(val: x)
    ";
    let program = parse(code).expect("parse");
    let mut engine = varpulis_runtime::Engine::new_sync();
    engine.load(&program).unwrap();

    for i in 1..=100 {
        engine
            .process_batch_sync(vec![Event::new("Tick").with_field("x", Value::Int(i))])
            .unwrap();
    }

    let m = engine.metrics();
    assert_eq!(m.events_processed, 100);
    assert!(m.output_events_emitted > 0);
}

#[test]
fn benchmark_engine_sync_batch() {
    let code = r"
        stream S = Tick
            .where(x > 0)
            .emit(val: x)
    ";
    let program = parse(code).expect("parse");
    let mut engine = varpulis_runtime::Engine::new_sync();
    engine.load(&program).unwrap();

    let events: Vec<Event> = (1..=50)
        .map(|i| Event::new("Tick").with_field("x", Value::Int(i)))
        .collect();
    engine.process_batch_sync(events).unwrap();

    let m = engine.metrics();
    assert_eq!(m.events_processed, 50);
    assert!(m.output_events_emitted > 0);
}

// ===========================================================================
// 13. add_filter() programmatic API
// ===========================================================================

#[test]
fn add_filter_closure_to_stream() {
    let code = r"
        stream S = Tick
            .emit(val: x)
    ";
    let program = parse(code).expect("parse");
    let (tx, rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();

    // Add a programmatic closure filter that only passes even x values
    engine
        .add_filter("S", |e| {
            e.data
                .get("x")
                .and_then(|v| v.as_int())
                .is_some_and(|n| n % 2 == 0)
        })
        .unwrap();

    for i in 1..=6 {
        engine
            .process(Event::new("Tick").with_field("x", Value::Int(i)))
            .unwrap();
    }

    let mut out = Vec::new();
    while let Ok(e) = rx.try_recv() {
        out.push(e);
    }
    assert_eq!(out.len(), 3, "Only even x (2,4,6) should pass");
}

#[test]
fn add_filter_to_nonexistent_stream_returns_error() {
    let code = r"
        stream S = Tick .emit(val: x)
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();

    let result = engine.add_filter("NonExistent", |_| true);
    assert!(result.is_err(), "add_filter on missing stream should fail");
}

/// A step reads its events through a stream that only filters with the
/// conditions the program gives it: a filter added to that stream would not be
/// one of them.
#[test]
fn add_filter_is_refused_on_a_stream_that_a_step_reads_through() {
    let program = parse(
        "stream Warm = Tick\n    .where(x > 0)\n\
         stream Hot = Warm\n    .where(x > 1)\n\
         stream Kept = Tick\n    .where(x > 1)\n    .select(x)\n\
         stream S = Hot as a -> Kept as b\n    .within(1m)\n    .emit(x: b.x)\n",
    )
    .expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();

    // Each stream between the step and its events.
    for stream in ["Hot", "Warm"] {
        let refused = engine.add_filter(stream, |_| true).unwrap_err().to_string();
        assert!(
            refused.contains(&format!(
                "a step of stream 'S' reads its events through '{stream}'"
            )) && refused.contains(&format!("as a `.where()` of '{stream}'")),
            "{refused}"
        );
    }
    // A step takes the results of `Kept`, and so what its filters let by.
    for stream in ["Kept", "S"] {
        engine.add_filter(stream, |_| true).unwrap();
    }
}

// ===========================================================================
// 14. Variables — immutable assignment error
// ===========================================================================

#[test]
fn immutable_variable_rejects_set() {
    let code = r"
        let threshold: int = 10
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();

    assert_eq!(engine.get_variable("threshold"), Some(&Value::Int(10)));

    let result = engine.set_variable("threshold", Value::Int(20));
    assert!(result.is_err(), "Setting an immutable variable should fail");
}

#[test]
fn mutable_variable_allows_set() {
    let code = r"
        var counter: int = 0
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();

    engine.set_variable("counter", Value::Int(42)).unwrap();
    assert_eq!(engine.get_variable("counter"), Some(&Value::Int(42)));
}

// ===========================================================================
// 15. Engine metrics tracking
// ===========================================================================

#[test]
fn metrics_count_events_and_outputs() {
    let code = r"
        stream S = Tick
            .emit(val: x)
    ";
    let program = parse(code).expect("parse");
    let (tx, rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();

    for i in 1..=5 {
        engine
            .process(Event::new("Tick").with_field("x", Value::Int(i)))
            .unwrap();
    }

    let m = engine.metrics();
    assert_eq!(m.events_processed, 5);
    assert_eq!(m.output_events_emitted, 5);
    assert_eq!(m.streams_count, 1);

    // Drain output
    while rx.try_recv().is_ok() {}
}

#[test]
fn metrics_count_events_in_and_out() {
    let code = r"
        stream S = Tick .emit(val: x)
    ";
    let program = parse(code).expect("parse");
    let (tx, rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();

    engine
        .process(Event::new("Tick").with_field("x", Value::Int(1)))
        .unwrap();
    engine
        .process(Event::new("Tick").with_field("x", Value::Int(2)))
        .unwrap();

    let metrics = engine.metrics();
    assert_eq!(metrics.events_processed, 2);
    assert_eq!(metrics.output_events_emitted, 2);

    while rx.try_recv().is_ok() {}
}

// ===========================================================================
// 16. Window + aggregate combos
// ===========================================================================

#[test]
fn count_window_with_multiple_aggregates() {
    let code = r"
        stream S = Sensor
            .window(4)
            .aggregate(
                cnt: count(),
                s: sum(value),
                mn: min(value),
                mx: max(value),
                av: avg(value)
            )
            .emit(cnt: cnt, s: s, mn: mn, mx: mx, av: av)
    ";
    let events: Vec<Event> = vec![10.0, 20.0, 30.0, 40.0]
        .into_iter()
        .map(|v| Event::new("Sensor").with_field("value", Value::Float(v)))
        .collect();
    let out = run(code, events);
    assert_eq!(out.len(), 1, "Window of 4 with 4 events => 1 output");
    if let Some(Value::Float(av)) = out[0].data.get("av") {
        assert!((*av - 25.0).abs() < 0.001, "avg(10,20,30,40) should be 25");
    }
    if let Some(Value::Float(mn)) = out[0].data.get("mn") {
        assert!((*mn - 10.0).abs() < 0.001);
    }
    if let Some(Value::Float(mx)) = out[0].data.get("mx") {
        assert!((*mx - 40.0).abs() < 0.001);
    }
}

#[test]
fn window_with_having_filter() {
    let code = r"
        stream S = Sensor
            .window(3)
            .aggregate(total: sum(value))
            .having(total > 100.0)
            .emit(total: total)
    ";
    let events: Vec<Event> = vec![10.0, 20.0, 30.0, 50.0, 60.0, 40.0]
        .into_iter()
        .map(|v| Event::new("Sensor").with_field("value", Value::Float(v)))
        .collect();
    let out = run(code, events);
    // Window 1: 10+20+30=60 (filtered), Window 2: 50+60+40=150 (passes)
    assert_eq!(out.len(), 1, "Only second window should pass having");
    if let Some(Value::Float(t)) = out[0].data.get("total") {
        assert!((*t - 150.0).abs() < 0.001);
    }
}

// ===========================================================================
// 17. Select projection
// ===========================================================================

#[test]
fn select_projects_specific_fields() {
    let code = r"
        stream S = Data
            .select(a: x, doubled: x * 2)
            .emit(a: a, doubled: doubled)
    ";
    let events = vec![Event::new("Data")
        .with_field("x", Value::Int(5))
        .with_field("y", Value::Int(100))
        .with_field("z", Value::str("noise"))];
    let out = run(code, events);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].data.get("a"), Some(&Value::Int(5)));
    assert_eq!(out[0].data.get("doubled"), Some(&Value::Int(10)));
}

// ===========================================================================
// 18. Derived stream consumed in sequence
// ===========================================================================

#[test]
fn derived_stream_in_sequence() {
    let code = r#"
        stream HighTemp = Reading
            .where(temp > 100.0)

        stream Alert = HighTemp as ht
            -> Ack as ack
            .emit(msg: "alert acknowledged")
    "#;
    let events = vec![
        Event::new("Reading").with_field("temp", Value::Float(200.0)),
        Event::new("Ack"),
    ];
    let out = run(code, events);
    // The HighTemp stream produces an output event that then triggers the sequence
    assert!(!out.is_empty(), "Derived stream should feed into sequence");
}

// ===========================================================================
// 20. partition_key()
// ===========================================================================

#[test]
fn partition_key_detected() {
    let code = r"
        stream S = Reading
            .partition_by(region)
            .window(3)
            .aggregate(c: count())
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();

    assert_eq!(
        engine.partition_key(),
        Some("region".to_string()),
        "partition_key should detect partition_by(region)"
    );
}

// ===========================================================================
// 21. Emit with expression (EmitExpr path)
// ===========================================================================

#[test]
fn emit_with_arithmetic_expression() {
    let code = r#"
        stream S = Tick
            .emit(doubled: x * 2, sum: x + y, label: "computed")
    "#;
    let events = vec![Event::new("Tick")
        .with_field("x", Value::Int(5))
        .with_field("y", Value::Int(3))];
    let out = run(code, events);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].data.get("doubled"), Some(&Value::Int(10)));
    assert_eq!(out[0].data.get("sum"), Some(&Value::Int(8)));
    assert_eq!(
        out[0].data.get("label"),
        Some(&Value::Str("computed".into()))
    );
}

// ===========================================================================
// 22. Log and Print passthrough
// ===========================================================================

#[test]
fn log_and_print_do_not_filter() {
    let code = r#"
        stream S = Tick
            .log(level: "debug", message: "test")
            .print()
            .emit(val: x)
    "#;
    let events = vec![Event::new("Tick").with_field("x", Value::Int(1))];
    let out = run(code, events);
    assert_eq!(
        out.len(),
        1,
        "Log and print should pass events through unmodified"
    );
}

// ===========================================================================
// 25. Chain depth — derived streams feeding each other
// ===========================================================================

#[test]
fn chain_depth_three_levels() {
    let code = r"
        stream Level1 = Raw
            .where(x > 0)

        stream Level2 = Level1
            .where(x > 5)

        stream Level3 = Level2
            .emit(val: x)
    ";
    let events = vec![
        Event::new("Raw").with_field("x", Value::Int(10)),
        Event::new("Raw").with_field("x", Value::Int(3)),
        Event::new("Raw").with_field("x", Value::Int(0)),
    ];
    let out = run(code, events);
    assert_eq!(
        out.len(),
        1,
        "Only x=10 should pass through all three levels"
    );
    assert_eq!(out[0].data.get("val"), Some(&Value::Int(10)));
}

// ===========================================================================
// 26. process_batch with bulk events
// ===========================================================================

#[test]
fn process_batch_gives_what_each_event_emits() {
    let code = r"
        stream S = Tick
            .where(x > 5)
            .emit(val: x)
    ";
    let program = parse(code).expect("parse");
    let (tx, rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();

    let events: Vec<Event> = (1..=20)
        .map(|i| Event::new("Tick").with_field("x", Value::Int(i)))
        .collect();
    engine.process_batch(events).unwrap();

    let mut out = Vec::new();
    while let Ok(e) = rx.try_recv() {
        out.push(e);
    }
    assert_eq!(out.len(), 15, "x=6..20 should pass filter (15 events)");
}

// ===========================================================================
// 28. Filter alias (.filter = .where)
// ===========================================================================

/// Retargeted: this asserted that `.filter()` behaved as `.where()`, which is
/// the behaviour `varpulis check` refused with E090. The engine and the
/// validator now agree that `.where()` is the spelling, and the `.where()`
/// half of the old assertion is kept so the predicate itself stays covered.
#[test]
fn filter_is_refused_and_where_passes_the_same_events() {
    let program = parse(
        r"
        stream S = Tick
            .filter(x > 5)
            .emit(val: x)
    ",
    )
    .expect("parse");
    let (tx, _rx) = mpsc::channel();
    let err = Engine::new(tx)
        .load(&program)
        .expect_err(".filter() should return an error");
    assert!(
        err.to_string().contains(".where("),
        "the error should name .where(), got: {err}"
    );

    let events: Vec<Event> = (1..=10)
        .map(|i| Event::new("Tick").with_field("x", Value::Int(i)))
        .collect();
    let out = run(
        r"
        stream S = Tick
            .where(x > 5)
            .emit(val: x)
    ",
        events,
    );
    assert_eq!(out.len(), 5, ".where(x>5) should pass x=6..10");
}

// ===========================================================================
// 29. Unsupported operations produce errors
// ===========================================================================

#[test]
fn map_operation_returns_error() {
    let code = r"
        stream S = Tick
            .map(x * 2)
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    let result = engine.load(&program);
    assert!(result.is_err(), ".map() should return an error");
    assert!(
        result.unwrap_err().to_string().contains(".map()"),
        "Error should mention .map()"
    );
}

// ===========================================================================
// 30. Partitioned sliding count window
// ===========================================================================

#[test]
fn partitioned_sliding_count_window() {
    let code = r"
        stream S = Reading
            .partition_by(sensor)
            .window(3, sliding: 1)
            .aggregate(s: sum(value))
            .emit(total: s)
    ";
    let events = vec![
        Event::new("Reading")
            .with_field("sensor", Value::str("A"))
            .with_field("value", Value::Float(1.0)),
        Event::new("Reading")
            .with_field("sensor", Value::str("A"))
            .with_field("value", Value::Float(2.0)),
        Event::new("Reading")
            .with_field("sensor", Value::str("A"))
            .with_field("value", Value::Float(3.0)),
        Event::new("Reading")
            .with_field("sensor", Value::str("A"))
            .with_field("value", Value::Float(4.0)),
        Event::new("Reading")
            .with_field("sensor", Value::str("A"))
            .with_field("value", Value::Float(5.0)),
    ];
    let out = run(code, events);
    // Sliding window of 3 with step 1: first output after 3 events, then one per event
    // => at least 3 outputs
    assert!(
        out.len() >= 3,
        "Partitioned sliding window should produce multiple outputs, got {}",
        out.len()
    );
}

// ===========================================================================
// 31. Function declaration and lookup
// ===========================================================================

#[test]
fn function_declaration_accessible() {
    let code = r"
        fn double(x: int) -> int:
            return x * 2

        fn triple(x: int) -> int:
            return x * 3

        stream S = Tick .emit(val: x)
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();

    assert!(engine.get_function("double").is_some());
    assert!(engine.get_function("triple").is_some());
    assert!(engine.get_function("nonexistent").is_none());

    let names = engine.function_names();
    assert!(names.contains(&"double"));
    assert!(names.contains(&"triple"));
}

// ===========================================================================
// 32. Process with function that emits multiple events
// ===========================================================================

#[test]
fn process_function_multiple_emits() {
    let code = r"
        fn fan_out():
            emit Low(v: value * 0.5)
            emit Mid(v: value * 1.0)
            emit High(v: value * 1.5)

        stream S = Input
            .process(fan_out())
    ";
    let events = vec![Event::new("Input").with_field("value", Value::Float(100.0))];
    let out = run(code, events);
    assert_eq!(out.len(), 3, "fan_out should emit 3 events per input");
}

// ===========================================================================
// 33. Variables map is accessible
// ===========================================================================

#[test]
fn variables_map_accessible() {
    let code = r"
        var x: int = 10
        var y: float = 3.14
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();

    let vars = engine.variables();
    assert!(vars.contains_key("x"));
    assert!(vars.contains_key("y"));
    assert_eq!(vars.get("x"), Some(&Value::Int(10)));
}

// ===========================================================================
// 35. Aggregate with partition_by and having
// ===========================================================================

#[test]
fn partitioned_aggregate_with_having() {
    let code = r"
        stream S = Reading
            .partition_by(region)
            .window(2)
            .aggregate(total: sum(value))
            .having(total > 50.0)
            .emit(region: region, total: total)
    ";
    let events = vec![
        // Region "east": 10 + 20 = 30 (fails having)
        Event::new("Reading")
            .with_field("region", Value::str("east"))
            .with_field("value", Value::Float(10.0)),
        Event::new("Reading")
            .with_field("region", Value::str("east"))
            .with_field("value", Value::Float(20.0)),
        // Region "west": 40 + 60 = 100 (passes having)
        Event::new("Reading")
            .with_field("region", Value::str("west"))
            .with_field("value", Value::Float(40.0)),
        Event::new("Reading")
            .with_field("region", Value::str("west"))
            .with_field("value", Value::Float(60.0)),
    ];
    let out = run(code, events);
    // Only "west" partition total (100) passes having > 50
    assert!(
        !out.is_empty(),
        "At least west partition should pass having filter"
    );
}

// ===========================================================================
// 36. load_with_source semantic validation
// ===========================================================================

#[test]
fn load_with_source_validates() {
    let code = r"
        event Reading: value: float
        stream S = Reading
            .emit(val: value)
    ";
    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    // load_with_source should succeed for a valid program
    engine.load_with_source(code, &program).unwrap();

    assert_eq!(engine.stream_names().len(), 1);
}
