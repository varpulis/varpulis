//! Tests for periodic timer functionality

mod common;

use std::sync::mpsc;

use common::Engine;
use varpulis_parser::parse;
use varpulis_runtime::event::Event;

#[test]
fn test_timer_stream_parsing_and_registration() {
    let code = r#"
        stream heartbeat = timer(1s)
            .emit(type: "heartbeat")
    "#;

    let program = parse(code).expect("Failed to parse");

    let (output_tx, _output_rx) = mpsc::channel::<Event>();
    let mut engine = Engine::new(output_tx);
    engine.load(&program).expect("Failed to load program");

    // Check that timer was registered
    let timers = engine.get_timers();
    assert_eq!(timers.len(), 1, "Expected 1 timer");

    let (interval_ns, initial_delay_ns, timer_event_type) = &timers[0];
    assert_eq!(*interval_ns, 1_000_000_000); // 1 second in nanoseconds
    assert_eq!(*initial_delay_ns, None);
    assert_eq!(timer_event_type, "Timer_heartbeat");
}

#[test]
fn test_timer_with_initial_delay() {
    let code = r#"
        stream delayed = timer(5s, initial_delay: 2s)
            .emit(type: "delayed")
    "#;

    let program = parse(code).expect("Failed to parse");

    let (output_tx, _output_rx) = mpsc::channel::<Event>();
    let mut engine = Engine::new(output_tx);
    engine.load(&program).expect("Failed to load program");

    let timers = engine.get_timers();
    assert_eq!(timers.len(), 1);

    let (interval_ns, initial_delay_ns, timer_event_type) = &timers[0];
    assert_eq!(*interval_ns, 5_000_000_000); // 5 seconds
    assert_eq!(*initial_delay_ns, Some(2_000_000_000)); // 2 seconds
    assert_eq!(timer_event_type, "Timer_delayed");
}

#[test]
fn test_timer_event_processing_through_engine() {
    let code = r#"
        stream heartbeat = timer(1s)
            .emit(type: "heartbeat", count: 0)
    "#;

    let program = parse(code).expect("Failed to parse");

    let (output_tx, _output_rx) = mpsc::channel::<Event>();
    let mut engine = Engine::new(output_tx);
    engine.load(&program).expect("Failed to load program");

    // Create a timer event manually and process it
    let mut timer_event = Event::new("Timer_heartbeat");
    timer_event.data.insert(
        "timestamp".into(),
        varpulis_core::Value::Int(chrono::Utc::now().timestamp_millis()),
    );

    // Process the timer event through the engine
    let result = engine.process(timer_event);
    assert!(
        result.is_ok(),
        "Engine should process timer events: {:?}",
        result.err()
    );
}
