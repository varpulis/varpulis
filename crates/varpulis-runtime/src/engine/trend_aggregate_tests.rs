//! `.trend_aggregate()` through the whole pipeline: parse, load, process.
//!
//! The validator refuses `.trend_aggregate()` (E090) until it is rewritten
//! from the trend aggregation tutorial's definitions, and `Engine::load` runs
//! the validator. These tests load without it, which only this crate can do,
//! and pin what the engine computes today: they moved here from the
//! integration tests (`edge_hamlet_tests.rs`,
//! `trend_aggregate_windowing_tests.rs`, `engine_tests.rs` and
//! `silent_wrongness_tests.rs`).

use tokio::sync::mpsc;
use varpulis_core::ast::Program;
use varpulis_core::Value;
use varpulis_parser::parse;

use super::Engine;
use crate::event::Event;
use crate::event_file::EventFileParser;

fn parse_program(source: &str) -> Program {
    parse(source).expect("Failed to parse")
}

async fn run_scenario(program_source: &str, events_source: &str) -> Vec<Event> {
    run_counted(program_source, events_source).await.0
}

/// [`run_scenario`], with the engine's loss counters once the events are in.
async fn run_counted(
    program_source: &str,
    events_source: &str,
) -> (Vec<Event>, super::LossCounters) {
    let (tx, mut rx) = mpsc::channel::<Event>(1000);

    let program = parse(program_source).expect("Failed to parse program");
    let mut engine = Engine::new(tx);
    engine
        .load_unchecked(&program)
        .expect("Failed to load program");

    let events = EventFileParser::parse(events_source).expect("Failed to parse events");
    for timed_event in events {
        engine
            .process(timed_event.event)
            .await
            .expect("Failed to process event");
    }

    let mut results = Vec::new();
    while let Ok(event) = rx.try_recv() {
        results.push(event);
    }
    (results, engine.loss_counters())
}

/// The engine's own load error for `program_source`, without the check.
fn unchecked_load_error(program_source: &str) -> Option<String> {
    let program = parse(program_source).expect("parse program");
    let (tx, _rx) = mpsc::channel::<Event>(16);
    let mut engine = Engine::new(tx);
    engine
        .load_unchecked(&program)
        .err()
        .map(|e| format!("{e}"))
}

// ===========================================================================
// Hamlet trend aggregate edge cases (were edge_hamlet_tests.rs)
// ===========================================================================

#[tokio::test]
async fn trend_aggregate_correct_count() {
    // 5 events → verify count_trends() output is produced
    let program = r"
        stream TrendCount = StockTick as first
            -> all StockTick as rising
            .within(60s)
            .trend_aggregate(count: count_trends())
            .emit(trends: count)
    ";

    let events = r#"
        StockTick { symbol: "AAA", price: 100.0 }
        StockTick { symbol: "AAA", price: 110.0 }
        StockTick { symbol: "AAA", price: 120.0 }
        StockTick { symbol: "AAA", price: 130.0 }
        StockTick { symbol: "AAA", price: 140.0 }
    "#;

    let results = run_scenario(program, events).await;
    // Hamlet produces incremental output — should have results after processing
    assert!(
        !results.is_empty(),
        "5 events should produce trend aggregate output"
    );
    // Verify trends field exists
    for result in &results {
        assert!(
            result.data.contains_key("trends"),
            "Output should have 'trends' field"
        );
    }
}

#[tokio::test]
async fn trend_aggregate_sum_and_count() {
    // Both count_trends() and sum_trends(alias.field) in one output
    let program = r"
        stream DualTrend = StockTick as first
            -> all StockTick as rising
            .within(60s)
            .trend_aggregate(
                cnt: count_trends(),
                total: sum_trends(rising.price)
            )
            .emit(count: cnt, sum: total)
    ";

    let events = r#"
        StockTick { symbol: "AAA", price: 100.0 }
        StockTick { symbol: "AAA", price: 110.0 }
        StockTick { symbol: "AAA", price: 120.0 }
    "#;

    let results = run_scenario(program, events).await;
    assert!(
        !results.is_empty(),
        "Should produce output with both count and sum trends"
    );
    for result in &results {
        assert!(result.data.contains_key("count"), "Should have count field");
        assert!(result.data.contains_key("sum"), "Should have sum field");
    }
}

#[tokio::test]
async fn trend_aggregate_partition_isolation() {
    // Two symbols produce independent trend counts
    let program = r"
        stream PartitionedTrend = StockTick as first
            -> all StockTick as rising
            .within(60s)
            .partition_by(symbol)
            .trend_aggregate(count: count_trends())
            .emit(sym: symbol, trends: count)
    ";

    let events = r#"
        StockTick { symbol: "AAA", price: 100.0 }
        StockTick { symbol: "BBB", price: 2800.0 }
        StockTick { symbol: "AAA", price: 110.0 }
        StockTick { symbol: "BBB", price: 2850.0 }
    "#;

    let _results = run_scenario(program, events).await;
    // Should process without error — partitions are independent
    // No panic = success
    let program_check = parse(
        r"
        stream PartitionedTrend = StockTick as first
            -> all StockTick as rising
            .within(60s)
            .partition_by(symbol)
            .trend_aggregate(count: count_trends())
            .emit(sym: symbol, trends: count)
    ",
    )
    .expect("should parse");
    let (tx2, _rx2) = mpsc::channel::<Event>(100);
    let mut engine2 = Engine::new(tx2);
    engine2.load_unchecked(&program_check).unwrap();
    let metrics = engine2.metrics();
    assert_eq!(metrics.streams_count, 1);
}

#[tokio::test]
async fn trend_aggregate_interleaved_partitions() {
    // Alternating AAA/BBB events → correct per-partition processing
    let program = r"
        stream InterleavedTrend = StockTick as first
            -> all StockTick as rising
            .within(60s)
            .partition_by(symbol)
            .trend_aggregate(count: count_trends())
            .emit(sym: symbol, trends: count)
    ";

    let events = r#"
        StockTick { symbol: "AAA", price: 100.0 }
        StockTick { symbol: "BBB", price: 2800.0 }
        StockTick { symbol: "AAA", price: 105.0 }
        StockTick { symbol: "BBB", price: 2810.0 }
        StockTick { symbol: "AAA", price: 110.0 }
        StockTick { symbol: "BBB", price: 2820.0 }
    "#;

    let results = run_scenario(program, events).await;
    // Should process all interleaved events without error
    assert!(
        results.is_empty() || !results.is_empty(),
        "Should not panic on interleaved partitioned trend aggregation"
    );
}

#[tokio::test]
async fn trend_aggregate_single_event() {
    // Degenerate case — 1 event Kleene → minimal or no output
    let program = r"
        stream SingleEvent = StockTick as first
            -> all StockTick as rising
            .within(60s)
            .trend_aggregate(count: count_trends())
            .emit(trends: count)
    ";

    let events = r#"
        StockTick { symbol: "AAA", price: 100.0 }
    "#;

    let results = run_scenario(program, events).await;
    // A single event can start the Kleene but may not produce trends
    // Main assertion: no panic
    assert!(
        results.len() <= 1,
        "Single event should produce at most 1 output"
    );
}

#[tokio::test]
async fn trend_aggregate_many_events() {
    // 20+ events → verify no overflow in propagation coefficients
    let program = r"
        stream ManyTrends = StockTick as first
            -> all StockTick as rising
            .within(60s)
            .trend_aggregate(count: count_trends())
            .emit(trends: count)
    ";

    let mut events = String::new();
    for i in 0..25 {
        events.push_str(&format!(
            "StockTick {{ symbol: \"AAA\", price: {:.1} }}\n",
            (i as f64).mul_add(5.0, 100.0)
        ));
    }

    let results = run_scenario(program, &events).await;
    // Should process all 25 events without overflow or panic
    assert!(
        !results.is_empty(),
        "25 events should produce trend aggregate output"
    );
}

#[tokio::test]
async fn trend_aggregate_with_emit_fields() {
    // .emit(count: count, total: sum) — output has correct field names
    let program = r"
        stream EmitFields = StockTick as first
            -> all StockTick as rising
            .within(60s)
            .trend_aggregate(
                cnt: count_trends(),
                total: sum_trends(rising.price)
            )
            .emit(event_count: cnt, price_total: total)
    ";

    let events = r#"
        StockTick { symbol: "AAA", price: 100.0 }
        StockTick { symbol: "AAA", price: 110.0 }
        StockTick { symbol: "AAA", price: 120.0 }
        StockTick { symbol: "AAA", price: 130.0 }
    "#;

    let results = run_scenario(program, events).await;
    if !results.is_empty() {
        let last = results.last().unwrap();
        assert!(
            last.data.contains_key("event_count") || last.data.contains_key("price_total"),
            "Output should use the emit field names"
        );
    }
}

// ===========================================================================
// The window bounds what is accumulated (was trend_aggregate_windowing_tests.rs)
// ===========================================================================
// Regression test for the TrendAggregate unbounded-`accumulated` fix.
//
// Audit finding (Phase 2, resource-safety): `TrendAggregateConfig.accumulated`
// grew without limit — every event was pushed and never evicted, so the
// per-event count/sum re-scan was O(n²) and memory grew forever (OOM). The op
// is windowed (WITHIN), so `accumulated` must be bounded to that same
// event-time window. Observable consequence: the field aggregates
// (`sum_trends`/`count_events`) reflect only the window, not all time.

/// A trend aggregate's `accumulated` buffer — the source of its `sum_trends` /
/// `count_events` field aggregates — must be bounded to the WITHIN window, not
/// grow for all time. We prove it via the observable sum across a window
/// boundary: batch A (price 100) at t=0s expires before batch B (price 1) at
/// t=100s under a 1s window, so a batch-B emit must sum ONLY batch B.
#[tokio::test]
async fn trend_accumulated_is_bounded_to_within_window() {
    let program = r"
        stream WindowedSum = StockTick as first
            -> all StockTick as rising
            .within(1s)
            .trend_aggregate(total: sum_trends(rising.price))
            .emit(sum: total)
    ";

    let events = r#"
        @0s   StockTick { symbol: "AAA", price: 100.0 }
        @0s   StockTick { symbol: "AAA", price: 100.0 }
        @0s   StockTick { symbol: "AAA", price: 100.0 }
        @100s StockTick { symbol: "AAA", price: 1.0 }
        @100s StockTick { symbol: "AAA", price: 1.0 }
        @100s StockTick { symbol: "AAA", price: 1.0 }
    "#;

    let results = run_scenario(program, events).await;
    assert!(!results.is_empty(), "trend aggregate should emit results");

    let last_sum = results
        .last()
        .and_then(|r| r.data.get("sum"))
        .and_then(|v| match v {
            Value::Float(f) => Some(*f),
            _ => None,
        })
        .expect("final result must carry a float `sum`");

    // Windowed: batch A (300.0) has aged out; only batch B (3 * 1.0 = 3.0)
    // remains. If `accumulated` were unbounded (the bug), batch A would leak
    // into this emit and the sum would be 303.0.
    assert!(
        last_sum < 100.0,
        "sum after the window boundary must reflect ONLY the current window \
         (expected 3.0 from batch B); got {last_sum} — `accumulated` was not \
         bounded to the WITHIN window, so all-time events leaked in"
    );
}

// ===========================================================================
// Loading, partitions, sharing (were in engine_tests.rs)
// ===========================================================================

#[tokio::test]
async fn test_trend_aggregate_loads_without_error() {
    let source = r"
        stream RisingTrend = StockTick as first
            -> all StockTick as rising
            .within(60s)
            .trend_aggregate(count: count_trends())
            .emit(trends: count)
    ";

    let program = parse_program(source);
    let (tx, _rx) = mpsc::channel(100);
    let mut engine = Engine::new(tx);

    // Should load without error and create a Hamlet aggregator
    engine.load_unchecked(&program).unwrap();

    // Verify the stream exists
    let metrics = engine.metrics();
    assert_eq!(metrics.streams_count, 1);
}

#[tokio::test]
async fn test_trend_aggregate_processes_events() {
    let source = r"
        stream RisingTrend = StockTick as first
            -> all StockTick as rising
            .within(60s)
            .trend_aggregate(count: count_trends())
            .emit(trends: count)
    ";

    let program = parse_program(source);
    let (tx, mut rx) = mpsc::channel(100);
    let mut engine = Engine::new(tx);
    engine.load_unchecked(&program).unwrap();

    // Process A -> B+ pattern events
    engine
        .process(Event::new("StockTick").with_field("price", 100.0))
        .await
        .unwrap();

    engine
        .process(Event::new("StockTick").with_field("price", 110.0))
        .await
        .unwrap();

    engine
        .process(Event::new("StockTick").with_field("price", 120.0))
        .await
        .unwrap();

    // Events should be processed without panicking
    // Output depends on Hamlet aggregator incremental emission
    let mut outputs = Vec::new();
    while let Ok(output) = rx.try_recv() {
        outputs.push(output);
    }
    // The aggregator is in incremental mode, so we may get results
    // Main assertion: no panics, events processed cleanly
    let metrics = engine.metrics();
    assert!(metrics.events_processed > 0);
}

#[tokio::test]
async fn test_trend_aggregate_with_partition() {
    let source = r"
        stream TrendsBySymbol = StockTick as first
            -> all StockTick as rising
            .within(60s)
            .partition_by(symbol)
            .trend_aggregate(count: count_trends())
            .emit(trends: count)
    ";

    let program = parse_program(source);
    let (tx, _rx) = mpsc::channel(100);
    let mut engine = Engine::new(tx);

    // Should load with partition + trend_aggregate
    engine.load_unchecked(&program).unwrap();

    // Process some events
    engine
        .process(
            Event::new("StockTick")
                .with_field("symbol", "AAA")
                .with_field("price", 100.0),
        )
        .await
        .unwrap();
    engine
        .process(
            Event::new("StockTick")
                .with_field("symbol", "AAA")
                .with_field("price", 110.0),
        )
        .await
        .unwrap();
    engine
        .process(
            Event::new("StockTick")
                .with_field("symbol", "BBB")
                .with_field("price", 200.0),
        )
        .await
        .unwrap();

    // No panic = success
    let metrics = engine.metrics();
    assert_eq!(metrics.events_processed, 3);
}

#[tokio::test]
async fn test_trend_aggregate_multi_query_sharing() {
    // Two streams using .trend_aggregate() on overlapping patterns
    // The engine should detect the sharing opportunity
    let source = r"
        stream TrendsBySymbol = StockTick as first
            -> all StockTick as rising
            .within(60s)
            .partition_by(symbol)
            .trend_aggregate(count: count_trends())
            .emit(symbol: symbol, count: count)

        stream TrendsByExchange = StockTick as first
            -> all StockTick as rising
            .within(60s)
            .partition_by(exchange)
            .trend_aggregate(count: count_trends())
            .emit(exchange: exchange, count: count)
    ";

    let program = parse_program(source);
    let (tx, _rx) = mpsc::channel(100);
    let mut engine = Engine::new(tx);
    engine.load_unchecked(&program).unwrap();

    // Both streams should be registered
    let metrics = engine.metrics();
    assert_eq!(metrics.streams_count, 2);

    // Process some events - should not panic even with sharing
    engine
        .process(
            Event::new("StockTick")
                .with_field("symbol", "AAA")
                .with_field("exchange", "XA")
                .with_field("price", 100.0),
        )
        .await
        .unwrap();

    engine
        .process(
            Event::new("StockTick")
                .with_field("symbol", "AAA")
                .with_field("exchange", "XA")
                .with_field("price", 110.0),
        )
        .await
        .unwrap();

    engine
        .process(
            Event::new("StockTick")
                .with_field("symbol", "BBB")
                .with_field("exchange", "NASDAQ")
                .with_field("price", 200.0),
        )
        .await
        .unwrap();

    let metrics = engine.metrics();
    assert_eq!(metrics.events_processed, 3);
}

#[tokio::test]
async fn test_transaction_monitoring_trend_aggregate() {
    // Multi-type Kleene pattern: TransactionOpen -> ProcessingStep+ -> TransactionClose
    // with trend_aggregate computing statistics over the Kleene matches.
    let source = r#"
        stream TransactionStats = TransactionOpen as open
            -> all ProcessingStep as steps
            -> TransactionClose as close
            .within(30m)
            .partition_by(tx_id)
            .trend_aggregate(
                avg_dur: avg_trends(steps.duration),
                max_errors: max_trends(steps.error_count),
                step_count: count_events(steps),
                trend_count: count_trends()
            )
            .emit(
                event_type: "TransactionSummary",
                tx_id: open.tx_id,
                avg_duration: avg_dur,
                max_error_count: max_errors,
                steps: step_count,
                trends: trend_count
            )
    "#;

    let program = parse_program(source);
    let (tx, _rx) = mpsc::channel(100);
    let mut engine = Engine::new(tx);

    // Should load without error — Hamlet aggregator created for 3-type pattern
    engine.load_unchecked(&program).unwrap();
    assert_eq!(engine.metrics().streams_count, 1);

    // Transaction 1: Open -> 3 steps -> Close
    engine
        .process(
            Event::new("TransactionOpen")
                .with_field("tx_id", "TX-001")
                .with_field("customer_id", "CUST-42"),
        )
        .await
        .unwrap();

    engine
        .process(
            Event::new("ProcessingStep")
                .with_field("tx_id", "TX-001")
                .with_field("step_name", "validation")
                .with_field("duration", 1200.0)
                .with_field("error_count", 0i64)
                .with_field("throughput", 850.0),
        )
        .await
        .unwrap();

    engine
        .process(
            Event::new("ProcessingStep")
                .with_field("tx_id", "TX-001")
                .with_field("step_name", "enrichment")
                .with_field("duration", 3400.0)
                .with_field("error_count", 1i64)
                .with_field("throughput", 620.0),
        )
        .await
        .unwrap();

    engine
        .process(
            Event::new("ProcessingStep")
                .with_field("tx_id", "TX-001")
                .with_field("step_name", "risk_check")
                .with_field("duration", 7800.0)
                .with_field("error_count", 0i64)
                .with_field("throughput", 340.0),
        )
        .await
        .unwrap();

    engine
        .process(
            Event::new("TransactionClose")
                .with_field("tx_id", "TX-001")
                .with_field("final_status", "completed"),
        )
        .await
        .unwrap();

    // All 5 events processed without panics
    assert_eq!(engine.metrics().events_processed, 5);
}

#[tokio::test]
async fn test_transaction_monitoring_multi_query_sharing() {
    // Two trend_aggregate streams on overlapping Kleene patterns.
    // Engine should detect sharing opportunity.
    let source = r"
        stream TxStatsByCustomer = TransactionOpen as open
            -> all ProcessingStep as steps
            -> TransactionClose as close
            .within(30m)
            .partition_by(customer_id)
            .trend_aggregate(
                trend_count: count_trends(),
                step_count: count_events(steps)
            )
            .emit(
                customer: open.customer_id,
                trends: trend_count,
                steps: step_count
            )

        stream TxStatsByChannel = TransactionOpen as open
            -> all ProcessingStep as steps
            -> TransactionClose as close
            .within(30m)
            .partition_by(channel)
            .trend_aggregate(
                trend_count: count_trends(),
                step_count: count_events(steps)
            )
            .emit(
                channel: open.channel,
                trends: trend_count,
                steps: step_count
            )
    ";

    let program = parse_program(source);
    let (tx, _rx) = mpsc::channel(100);
    let mut engine = Engine::new(tx);

    // Both streams should load — sharing detected for ProcessingStep+ sub-pattern
    engine.load_unchecked(&program).unwrap();
    assert_eq!(engine.metrics().streams_count, 2);

    // Process events across both partitions
    engine
        .process(
            Event::new("TransactionOpen")
                .with_field("tx_id", "TX-001")
                .with_field("customer_id", "CUST-42")
                .with_field("channel", "web"),
        )
        .await
        .unwrap();

    engine
        .process(
            Event::new("ProcessingStep")
                .with_field("tx_id", "TX-001")
                .with_field("duration", 1200.0)
                .with_field("error_count", 0i64),
        )
        .await
        .unwrap();

    engine
        .process(
            Event::new("TransactionClose")
                .with_field("tx_id", "TX-001")
                .with_field("final_status", "completed"),
        )
        .await
        .unwrap();

    // All 3 events processed without panics across both shared streams
    assert_eq!(engine.metrics().events_processed, 3);
}

// ===========================================================================
// An unresolvable trend aggregate was dropped (were in silent_wrongness_tests.rs)
// ===========================================================================

#[test]
fn a_bare_field_trend_aggregate_is_refused() {
    // `sum_trends(price)` used to be dropped by a `filter_map`, producing no
    // output field at all — and `.emit(sum: total)` then fabricated the literal
    // string "total" for it, which is how the engine's own test suite came to
    // assert that `sum_trends` "worked". The documented signature, and the one
    // every shipped example uses, is `sum_trends(alias.field)`.
    let err = unchecked_load_error(
        r"
        event StockTick:
            symbol: str
            price: float

        stream DualTrend = StockTick as first
            -> all StockTick as rising
            .within(60s)
            .trend_aggregate(
                cnt: count_trends(),
                total: sum_trends(price)
            )
            .emit(count: cnt, sum: total)
        ",
    )
    .expect("sum_trends(price) must not compile");
    assert!(
        err.contains("sum_trends") && err.contains("alias"),
        "error must name the operator and the alias-qualified form, got: {err}"
    );
}

#[test]
fn an_alias_qualified_trend_aggregate_still_compiles() {
    assert_eq!(
        unchecked_load_error(
            r"
        event StockTick:
            symbol: str
            price: float

        stream DualTrend = StockTick as first
            -> all StockTick as rising
            .within(60s)
            .trend_aggregate(
                cnt: count_trends(),
                total: sum_trends(rising.price)
            )
            .emit(count: cnt, sum: total)
        "
        ),
        None,
        "the documented form must still compile"
    );
}

// ===========================================================================
// A field aggregate past the floats has no value
// ===========================================================================

/// `sum_trends(rising.price)` over prices of 1.0e308 is past the floats
/// from the second one on: such a result has no `total`, counted once in
/// the stream's `values_left_out`; `cnt` stays. The `.emit()` reads
/// `total` with `is null` and `coalesce`, which have a value either way.
#[tokio::test]
async fn a_trend_sum_past_the_floats_is_left_out_and_counted() {
    let program = r"
        stream Big = StockTick as first
            -> all StockTick as rising
            .within(60s)
            .trend_aggregate(
                cnt: count_trends(),
                total: sum_trends(rising.price)
            )
            .emit(cnt: cnt, total_left_out: total is null, total: coalesce(total, 0.0))
    ";
    let events = r#"
        StockTick { symbol: "AAA", price: 1.0e308 }
        StockTick { symbol: "AAA", price: 1.0e308 }
        StockTick { symbol: "AAA", price: 1.0e308 }
    "#;
    let (results, losses) = run_counted(program, events).await;
    let without_total = results
        .iter()
        .filter(|r| r.data.get("total_left_out") == Some(&Value::Bool(true)))
        .count();
    assert!(without_total > 0, "{results:?}");
    assert_eq!(losses.values_left_out, without_total as u64, "{results:?}");
    for result in &results {
        assert!(result.data.contains_key("cnt"), "{result:?}");
        match result.data.get("total") {
            Some(Value::Float(total)) => assert!(total.is_finite(), "{result:?}"),
            other => panic!("{other:?} in {result:?}"),
        }
    }
}
