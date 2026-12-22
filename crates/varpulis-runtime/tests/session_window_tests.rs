//! A session window closes on the first event of its key past its gap, and
//! gives its result then; a session no later event closes gives nothing.

use varpulis_parser::parse;
use varpulis_runtime::event::Event;
use varpulis_runtime::Engine;

/// What `program_source` gives over `events`, one at a time, before the end
/// of the input.
fn run(program_source: &str, events: Vec<Event>) -> Vec<Event> {
    let program = parse(program_source).expect("Failed to parse program");
    let mut engine = Engine::new_sync();
    engine.load(&program).expect("Failed to load program");
    let mut results = Vec::new();
    for event in events {
        results.extend(
            engine
                .process_batch_sync_collect(vec![event])
                .expect("Failed to process event"),
        );
    }
    results
}

#[test]
fn test_session_window_basic() {
    let program = r"
        stream SessionAvg = SensorReading
            .window(session: 5s)
            .aggregate(avg_temp: avg(temperature), count: count())
            .emit(average: avg_temp, total: count)
    ";

    let base_time = chrono::Utc::now();
    let events = vec![
        // Session 1: t=0, t=1, t=2 (all within 5s gap)
        Event::new("SensorReading")
            .with_timestamp(base_time)
            .with_field("temperature", 100.0),
        Event::new("SensorReading")
            .with_timestamp(base_time + chrono::Duration::seconds(1))
            .with_field("temperature", 200.0),
        Event::new("SensorReading")
            .with_timestamp(base_time + chrono::Duration::seconds(2))
            .with_field("temperature", 300.0),
        // Gap of 6s -> session 1 closes when this event arrives
        Event::new("SensorReading")
            .with_timestamp(base_time + chrono::Duration::seconds(8))
            .with_field("temperature", 400.0),
    ];

    let results = run(program, events);

    assert_eq!(
        results.len(),
        1,
        "Should emit 1 aggregation event when session closes"
    );
    assert_eq!(&*results[0].event_type, "SessionAvg");

    // Average of session 1: (100 + 200 + 300) / 3 = 200
    if let Some(avg) = results[0].get_float("average") {
        assert!(
            (avg - 200.0).abs() < 0.01,
            "Average should be 200.0, got {avg}"
        );
    }
    if let Some(count) = results[0].get_int("total") {
        assert_eq!(count, 3, "Session should have 3 events");
    }
}

#[test]
fn test_session_window_multiple_closures() {
    // Three sessions: events close two sessions, third stays open (not emitted)
    let program = r"
        stream SessionCount = SensorReading
            .window(session: 3s)
            .aggregate(count: count(), total: sum(temperature))
            .emit(event_count: count, temp_total: total)
    ";

    let base_time = chrono::Utc::now();
    let events = vec![
        // Session 1: t=0, t=1
        Event::new("SensorReading")
            .with_timestamp(base_time)
            .with_field("temperature", 10.0),
        Event::new("SensorReading")
            .with_timestamp(base_time + chrono::Duration::seconds(1))
            .with_field("temperature", 20.0),
        // Gap of 4s -> session 1 closes
        // Session 2: t=5, t=6
        Event::new("SensorReading")
            .with_timestamp(base_time + chrono::Duration::seconds(5))
            .with_field("temperature", 30.0),
        Event::new("SensorReading")
            .with_timestamp(base_time + chrono::Duration::seconds(6))
            .with_field("temperature", 40.0),
        // Gap of 5s -> session 2 closes
        // Session 3: t=11 (stays open — no subsequent event to trigger closure)
        Event::new("SensorReading")
            .with_timestamp(base_time + chrono::Duration::seconds(11))
            .with_field("temperature", 50.0),
    ];

    let results = run(program, events);

    assert_eq!(
        results.len(),
        2,
        "Should emit 2 closed sessions (third stays open)"
    );

    // Session 1: count=2, total=30
    if let Some(count) = results[0].get_int("event_count") {
        assert_eq!(count, 2, "Session 1 should have 2 events");
    }
    if let Some(total) = results[0].get_float("temp_total") {
        assert!(
            (total - 30.0).abs() < 0.01,
            "Session 1 total should be 30.0, got {total}"
        );
    }

    // Session 2: count=2, total=70
    if let Some(count) = results[1].get_int("event_count") {
        assert_eq!(count, 2, "Session 2 should have 2 events");
    }
    if let Some(total) = results[1].get_float("temp_total") {
        assert!(
            (total - 70.0).abs() < 0.01,
            "Session 2 total should be 70.0, got {total}"
        );
    }
}

#[test]
fn test_session_window_partitioned() {
    // Two partitions with independent session tracking
    let program = r"
        stream PerSensorSession = SensorReading
            .partition_by(sensor_id)
            .window(session: 3s)
            .aggregate(
                sensor: last(sensor_id),
                count: count(),
                avg_temp: avg(temperature)
            )
            .emit(sensor: sensor, event_count: count, average: avg_temp)
    ";

    let base_time = chrono::Utc::now();
    let events = vec![
        // S1 session 1: t=0
        Event::new("SensorReading")
            .with_timestamp(base_time)
            .with_field("sensor_id", "S1")
            .with_field("temperature", 100.0),
        // S2 session 1: t=1
        Event::new("SensorReading")
            .with_timestamp(base_time + chrono::Duration::seconds(1))
            .with_field("sensor_id", "S2")
            .with_field("temperature", 200.0),
        // S1 session 1: t=2 (within 3s gap for S1)
        Event::new("SensorReading")
            .with_timestamp(base_time + chrono::Duration::seconds(2))
            .with_field("sensor_id", "S1")
            .with_field("temperature", 120.0),
        // S2 session 1: t=2 (within 3s gap for S2)
        Event::new("SensorReading")
            .with_timestamp(base_time + chrono::Duration::seconds(2))
            .with_field("sensor_id", "S2")
            .with_field("temperature", 220.0),
        // S1: gap of 5s -> S1 session 1 closes when this arrives at t=7
        Event::new("SensorReading")
            .with_timestamp(base_time + chrono::Duration::seconds(7))
            .with_field("sensor_id", "S1")
            .with_field("temperature", 140.0),
        // S2: gap of 5s -> S2 session 1 closes when this arrives at t=7
        Event::new("SensorReading")
            .with_timestamp(base_time + chrono::Duration::seconds(7))
            .with_field("sensor_id", "S2")
            .with_field("temperature", 240.0),
    ];

    let results = run(program, events);

    assert_eq!(
        results.len(),
        2,
        "Should emit 2 session closures (one per partition)"
    );

    // Both sessions should have count=2
    for result in &results {
        if let Some(count) = result.get_int("event_count") {
            assert_eq!(count, 2, "Each partition session should have 2 events");
        }
    }

    // Check that both sensors are represented
    let sensors: Vec<String> = results
        .iter()
        .filter_map(|r| r.get_str("sensor").map(|s| s.to_string()))
        .collect();
    assert!(
        sensors.contains(&"S1".to_string()),
        "S1 session should be emitted"
    );
    assert!(
        sensors.contains(&"S2".to_string()),
        "S2 session should be emitted"
    );

    // Verify averages per sensor
    for result in &results {
        let sensor = result.get_str("sensor").unwrap_or_default().to_string();
        let avg = result.get_float("average").unwrap_or(0.0);
        match sensor.as_str() {
            "S1" => assert!(
                (avg - 110.0).abs() < 0.01,
                "S1 avg should be 110.0, got {avg}"
            ),
            "S2" => assert!(
                (avg - 210.0).abs() < 0.01,
                "S2 avg should be 210.0, got {avg}"
            ),
            _ => panic!("Unexpected sensor: {sensor}"),
        }
    }
}
