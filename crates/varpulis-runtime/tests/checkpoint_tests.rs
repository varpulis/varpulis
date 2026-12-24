//! Integration tests for engine checkpoint/restore
//!
//! Each test is backed by a `.vpl` file in `tests/scenarios/` and optionally
//! by `.evt` event files. The VPL programs are loaded from disk, validated,
//! and tested end-to-end.

mod common;

use std::sync::mpsc;

use common::Engine;
use varpulis_parser::parse;
use varpulis_runtime::codec::{deserialize, serialize, CheckpointFormat};
use varpulis_runtime::event::Event;
use varpulis_runtime::event_file::EventFileParser;
use varpulis_runtime::persistence::{EngineCheckpoint, CHECKPOINT_VERSION};

/// Path to the test scenarios directory (relative to workspace root)
const SCENARIOS_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../tests/scenarios");

/// Load a VPL program from a scenario file
fn load_vpl(filename: &str) -> varpulis_core::ast::Program {
    let path = format!("{SCENARIOS_DIR}/{filename}");
    let source =
        std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("Failed to read {path}: {e}"));
    parse(&source).unwrap_or_else(|e| panic!("Failed to parse {path}: {e:?}"))
}

/// Load and parse an event file from the scenarios directory
fn load_events(filename: &str) -> Vec<varpulis_runtime::event_file::TimedEvent> {
    let path = format!("{SCENARIOS_DIR}/{filename}");
    let source =
        std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("Failed to read {path}: {e}"));
    EventFileParser::parse(&source).unwrap_or_else(|e| panic!("Failed to parse events {path}: {e}"))
}

/// Helper to create a test engine and output receiver
fn create_engine() -> (Engine, mpsc::Receiver<Event>) {
    let (tx, rx) = mpsc::channel::<Event>();
    (Engine::new(tx), rx)
}

// =============================================================================
// Basic Checkpoint/Restore Tests
// =============================================================================

#[test]
fn test_engine_checkpoint_restore_count_window() {
    // Uses: checkpoint_count_window.vpl + checkpoint_count_window_phase1.evt
    let program = load_vpl("checkpoint_count_window.vpl");

    // Phase 1: Process 2 events, then checkpoint
    let (mut engine1, rx1) = create_engine();
    engine1.load(&program).expect("Failed to load program");

    // Use first 2 events from phase1 event file
    let phase1_events = load_events("checkpoint_count_window_phase1.evt");
    for timed in phase1_events.iter().take(2) {
        engine1
            .process(timed.event.clone())
            .expect("Failed to process");
    }

    // No output yet (window needs 5 events, only 2 sent)
    assert!(
        rx1.try_recv().is_err(),
        "Window should not have emitted yet"
    );

    // Checkpoint
    let checkpoint = engine1.create_checkpoint();
    assert_eq!(checkpoint.events_processed, 2);

    // Phase 2: Restore into new engine, send 3rd event from phase1 + 2 from phase2
    let (mut engine2, rx2) = create_engine();
    engine2.load(&program).expect("Failed to load program");
    engine2.restore_checkpoint(&checkpoint).unwrap();

    // Send remaining event from phase1
    engine2
        .process(phase1_events[2].event.clone())
        .expect("Failed to process");

    // Send 2 events from phase2 to fill the window (2 restored + 1 + 2 = 5)
    let phase2_events = load_events("checkpoint_count_window_phase2.evt");
    for timed in &phase2_events {
        engine2
            .process(timed.event.clone())
            .expect("Failed to process");
    }

    // Window should now emit (5 events total)
    let output = rx2
        .try_recv()
        .expect("Should have emitted after window fill");
    assert_eq!(
        output.data.get("n"),
        Some(&varpulis_core::Value::Int(5)),
        "Count should be 5"
    );
}

#[test]
fn test_engine_checkpoint_restore_metrics() {
    // Uses: checkpoint_passthrough.vpl + checkpoint_passthrough.evt
    let program = load_vpl("checkpoint_passthrough.vpl");
    let events = load_events("checkpoint_passthrough.evt");

    let (mut engine1, _rx1) = create_engine();
    engine1.load(&program).expect("Failed to load program");

    for timed in &events {
        engine1
            .process(timed.event.clone())
            .expect("Failed to process");
    }

    let checkpoint = engine1.create_checkpoint();
    assert_eq!(checkpoint.events_processed, 5);
    assert_eq!(checkpoint.output_events_emitted, 5);

    // Restore and verify metrics continue
    let (mut engine2, _rx2) = create_engine();
    engine2.load(&program).expect("Failed to load program");
    engine2.restore_checkpoint(&checkpoint).unwrap();

    let metrics = engine2.metrics();
    assert_eq!(metrics.events_processed, 5);
    assert_eq!(metrics.output_events_emitted, 5);

    // Process more events
    for i in 5..8 {
        let event = Event::new("TestEvent").with_field("value", i);
        engine2.process(event).expect("Failed to process");
    }

    let metrics2 = engine2.metrics();
    assert_eq!(metrics2.events_processed, 8);
    assert_eq!(metrics2.output_events_emitted, 8);
}

#[test]
fn test_engine_checkpoint_serialization_roundtrip() {
    // Uses: checkpoint_serialization.vpl
    let program = load_vpl("checkpoint_serialization.vpl");

    let (mut engine, _rx) = create_engine();
    engine.load(&program).expect("Failed to load program");

    for i in 0..3 {
        let event = Event::new("TestEvent").with_field("value", i * 10);
        engine.process(event).expect("Failed to process");
    }

    let checkpoint = engine.create_checkpoint();

    // Serialize to JSON and back
    let json = serde_json::to_string(&checkpoint).expect("Failed to serialize");
    let restored: EngineCheckpoint = serde_json::from_str(&json).expect("Failed to deserialize");

    assert_eq!(restored.events_processed, checkpoint.events_processed);
    assert_eq!(
        restored.output_events_emitted,
        checkpoint.output_events_emitted
    );
}

#[test]
fn test_engine_checkpoint_empty_state() {
    // Uses: checkpoint_passthrough.vpl (but no events)
    let program = load_vpl("checkpoint_passthrough.vpl");
    let (mut engine, _rx) = create_engine();
    engine.load(&program).expect("Failed to load program");

    // Checkpoint with no events processed
    let checkpoint = engine.create_checkpoint();
    assert_eq!(checkpoint.events_processed, 0);
    assert_eq!(checkpoint.output_events_emitted, 0);

    // Restore empty checkpoint and verify engine works
    let (mut engine2, rx2) = create_engine();
    engine2.load(&program).expect("Failed to load program");
    engine2.restore_checkpoint(&checkpoint).unwrap();

    let event = Event::new("TestEvent").with_field("value", 42);
    engine2.process(event).expect("Failed to process");

    let output = rx2.try_recv().expect("Should have emitted");
    assert_eq!(
        output.data.get("value"),
        Some(&varpulis_core::Value::Int(42))
    );
}

// =============================================================================
// Kill/Restart Persistence Tests
//
// These tests run what a host does to keep an engine's state:
// 1. Start engine, load VPL from file, process events from .evt file
// 2. Write the engine's checkpoint as bytes
// 3. Drop the engine (simulating kill)
// 4. Create a new engine, read the checkpoint back from the bytes
// 5. Restore state and verify continuity
// =============================================================================

/// The checkpoint as the bytes the host keeps, in the format the build writes.
fn persist_engine_checkpoint(store: &mut Vec<u8>, engine_cp: EngineCheckpoint) {
    *store = serialize(&engine_cp, CheckpointFormat::active()).expect("Failed to write checkpoint");
}

/// The checkpoint the host kept.
fn recover_engine_checkpoint(store: &[u8]) -> EngineCheckpoint {
    deserialize(store).expect("Failed to read checkpoint")
}

#[test]
fn test_kill_restart_count_window_state_continuity() {
    // Uses: checkpoint_count_window.vpl + phase1/phase2 event files
    let program = load_vpl("checkpoint_count_window.vpl");

    let mut store = Vec::new();

    // --- Phase 1: Process 3 events from file, then "kill" ---
    {
        let (mut engine, rx) = create_engine();
        engine.load(&program).expect("Failed to load");

        let phase1_events = load_events("checkpoint_count_window_phase1.evt");
        for timed in &phase1_events {
            engine
                .process(timed.event.clone())
                .expect("Failed to process");
        }

        // Window not full yet (need 5)
        assert!(
            rx.try_recv().is_err(),
            "Window should not emit with only 3 events"
        );

        // Checkpoint and persist
        let engine_cp = engine.create_checkpoint();
        assert_eq!(engine_cp.events_processed, 3);
        persist_engine_checkpoint(&mut store, engine_cp);

        // Engine is dropped here (simulating kill)
    }

    // --- Phase 2: Restart from checkpoint, continue processing ---
    {
        let engine_cp = recover_engine_checkpoint(&store);
        assert_eq!(engine_cp.events_processed, 3);

        let (mut engine, rx) = create_engine();
        engine.load(&program).expect("Failed to load");
        engine.restore_checkpoint(&engine_cp).unwrap();

        // Process 2 more events from phase2 file to fill the window (3 restored + 2 new = 5)
        let phase2_events = load_events("checkpoint_count_window_phase2.evt");
        for timed in &phase2_events {
            engine
                .process(timed.event.clone())
                .expect("Failed to process");
        }

        // Window should emit now with sum = 10+20+30+40+50 = 150
        let output = rx
            .try_recv()
            .expect("Window should have emitted after 5 total events");
        assert_eq!(
            output.data.get("n"),
            Some(&varpulis_core::Value::Int(5)),
            "Count should be 5"
        );
        assert_eq!(
            output.data.get("sum"),
            Some(&varpulis_core::Value::Float(150.0)),
            "Sum should be 10+20+30+40+50=150"
        );
    }
}

#[test]
fn test_kill_restart_session_window_state() {
    // Uses: checkpoint_session_window.vpl + phase1/phase2 event files
    let program = load_vpl("checkpoint_session_window.vpl");

    let mut store = Vec::new();

    let base_time = chrono::Utc::now();

    // --- Phase 1: Start a session with 3 events, then kill ---
    {
        let (mut engine, rx) = create_engine();
        engine.load(&program).expect("Failed to load");

        // Use phase1 timestamps but apply relative to base_time
        for i in 0..3 {
            let event = Event::new("SensorEvent")
                .with_field("value", 100)
                .with_timestamp(base_time + chrono::Duration::seconds(i));
            engine.process(event).expect("Failed to process");
        }

        // Session still open (no gap exceeded)
        assert!(rx.try_recv().is_err(), "Session should still be open");

        persist_engine_checkpoint(&mut store, engine.create_checkpoint());
    }

    // --- Phase 2: Restart, close the session with a gap ---
    {
        let engine_cp = recover_engine_checkpoint(&store);

        let (mut engine, rx) = create_engine();
        engine.load(&program).expect("Failed to load");
        engine.restore_checkpoint(&engine_cp).unwrap();

        // Send event with 6s gap from last event (closes the session)
        let event = Event::new("SensorEvent")
            .with_field("value", 999)
            .with_timestamp(base_time + chrono::Duration::seconds(9));
        engine.process(event).expect("Failed to process");

        // The session with the 3 restored events should have closed
        let output = rx.try_recv().expect("Session should have closed after gap");
        assert_eq!(
            output.data.get("n"),
            Some(&varpulis_core::Value::Int(3)),
            "Session should contain the 3 events from before restart"
        );
        assert_eq!(
            output.data.get("sum"),
            Some(&varpulis_core::Value::Float(300.0)),
            "Sum should be 3 * 100 = 300"
        );
    }
}

#[test]
fn test_kill_restart_variables_preserved() {
    // Uses: checkpoint_variables.vpl
    let program = load_vpl("checkpoint_variables.vpl");

    let mut store = Vec::new();

    // Phase 1: Load program with variable, checkpoint
    {
        let (mut engine, _rx) = create_engine();
        engine.load(&program).expect("Failed to load");

        // Verify variable exists
        assert!(engine.get_variable("counter").is_some());

        engine
            .process(Event::new("TestEvent").with_field("value", 1))
            .expect("Failed to process");

        persist_engine_checkpoint(&mut store, engine.create_checkpoint());
    }

    // Phase 2: Restore and verify variable is still there
    {
        let engine_cp = recover_engine_checkpoint(&store);

        let (mut engine, _rx) = create_engine();
        engine.load(&program).expect("Failed to load");
        engine.restore_checkpoint(&engine_cp).unwrap();

        let val = engine.get_variable("counter");
        assert!(val.is_some(), "Variable 'counter' should survive restart");
        assert_eq!(
            *val.unwrap(),
            varpulis_core::Value::Int(0),
            "Variable value should be preserved"
        );
    }
}

#[test]
fn test_kill_restart_watermark_state_preserved() {
    // Uses: watermark_basic.vpl + watermark_basic.evt
    let program = load_vpl("watermark_basic.vpl");

    let mut store = Vec::new();

    let base_time = chrono::Utc::now();

    // Phase 1: Process events with watermark tracking
    {
        let (mut engine, _rx) = create_engine();
        engine.load(&program).expect("Failed to load");

        for i in 0..5 {
            let event = Event::new("SensorEvent")
                .with_field("value", i)
                .with_timestamp(base_time + chrono::Duration::seconds(i));
            engine.process(event).expect("Failed to process");
        }

        let engine_cp = engine.create_checkpoint();
        assert!(
            engine_cp.watermark_state.is_some(),
            "Watermark state should be present in checkpoint"
        );
        persist_engine_checkpoint(&mut store, engine_cp);
    }

    // Phase 2: Restore and verify watermark state
    {
        let engine_cp = recover_engine_checkpoint(&store);
        assert!(
            engine_cp.watermark_state.is_some(),
            "Watermark state should survive the round trip"
        );

        let (mut engine, _rx) = create_engine();
        engine.load(&program).expect("Failed to load");
        engine.restore_checkpoint(&engine_cp).unwrap();

        // Continue processing - should work with restored watermark
        let event = Event::new("SensorEvent")
            .with_field("value", 99_i64)
            .with_timestamp(base_time + chrono::Duration::seconds(10));
        engine
            .process(event)
            .expect("Should process after watermark restore");
    }
}

/// Test that a checkpoint that holds no event is written in version 2, which
/// has no list of events.
#[test]
fn test_checkpoint_without_an_event_is_of_version_2() {
    let program = load_vpl("checkpoint_variables.vpl");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("Failed to load");

    let cp = engine.create_checkpoint();
    assert_eq!(cp.version, 2);
    assert!(cp.events.is_empty() && cp.waiting.is_none());
}

/// The version of a checkpoint that `engine` takes: 3 when it holds an event,
/// which version 2 has no list for. The engine that comes back from it.
fn taken_and_restored(
    engine: &varpulis_runtime::Engine,
    program: &varpulis_core::ast::Program,
) -> varpulis_runtime::Engine {
    let cp = engine.create_checkpoint();
    assert_eq!(cp.version, if cp.events.is_empty() { 2 } else { 3 });
    let mut restored = varpulis_runtime::Engine::new_sync();
    restored.load(program).expect("Failed to load");
    restored.restore_checkpoint(&cp).unwrap();
    restored
}

/// Test that a run goes on from a checkpoint taken after each event: one with
/// two places in one family, in an `or` that starts an alternative of another,
/// one in an `or` further in an alternative, and one in an `and`, whether the
/// event that waits there came before one that the absence forbids or after.
#[test]
fn test_checkpoint_of_a_run_in_an_or_and_in_an_and() {
    let nested = "X as x -> (((A as a or (Z as z -> B as b)) -> C as c) or D as d)";
    let further = "X as x -> ((A as a -> ((B as b -> Y as y) or C as c)) or D as d)";
    let absence = "X as x -> NOT N -> (A as a and B where v == a.v as b)";
    for (pattern, events, matches) in [
        (nested, "X Z B C", 1),
        (further, "X A B Y", 1),
        (absence, "X B N A", 1),
        (absence, "X N B A", 0),
    ] {
        for by in ["", "partition by k"] {
            let program =
                format!("pattern P = {pattern} within 1h {by}\nstream S = P.emit(x: x.v)\n");
            let program = parse(&program).expect("Failed to parse");
            let mut engine = varpulis_runtime::Engine::new_sync();
            engine.load(&program).expect("Failed to load");
            let mut given = 0;
            for (at, kind) in events.split(' ').enumerate() {
                let time = chrono::DateTime::from_timestamp(1_600_000_000 + at as i64, 0);
                let event = Event::new(kind).with_field("k", 1i64).with_field("v", 1i64);
                let event = event.with_timestamp(time.unwrap());
                engine.process_batch_sync(vec![event]).unwrap();
                given += engine.take_collected_outputs().len();
                engine = taken_and_restored(&engine, &program);
            }
            assert_eq!(given, matches, "{pattern} {by}, {events}");
        }
    }
}

/// Test that a run which holds an event that came behind the clock of its type
/// goes on from a checkpoint, past its deadline by as much. So it is when the
/// event waits in an `and`.
#[test]
fn test_checkpoint_of_a_run_that_came_late() {
    let absence = "A as a -> NOT B where k == a.k";
    let waits = "(A as a and B where k == a.k as b) -> NOT C where k == a.k";
    for (pattern, late, end) in [(absence, "A", "B"), (waits, "B", "C")] {
        let program = format!("pattern P = {pattern} within 10s\n\nstream S = P.emit(k: a.k)\n");
        let program = parse(&program).expect("Failed to parse");
        let mut engine = varpulis_runtime::Engine::new_sync();
        engine.load(&program).expect("Failed to load");
        let mut given = 0;
        // A run of key 2 opens 8 s behind another of the same type.
        let mut read = vec![(late, 1i64, 20), (late, 2, 12)];
        if late == "B" {
            read.push(("A", 2, 13));
        }
        // Key 1 goes on, and key 2 cancels its own.
        read.extend([(end, 1, 21), (end, 2, 14)]);
        for (kind, k, secs) in read {
            let time = chrono::DateTime::from_timestamp(1_600_000_000 + secs, 0);
            let event = Event::new(kind).with_field("k", k);
            let event = event.with_timestamp(time.unwrap());
            engine.process_batch_sync(vec![event]).unwrap();
            given += engine.take_collected_outputs().len();
            engine = taken_and_restored(&engine, &program);
        }
        assert_eq!(given, 0, "{pattern}");
    }
}

/// Test that a checkpoint in which an event waits is written in version 3,
/// which an engine that reads no further than version 2 refuses, and that
/// one whose events are lost is refused.
#[test]
fn test_checkpoint_with_an_event_waiting_is_of_version_3() {
    let program = parse(
        "stream Count = A.window(10s).aggregate(n: count()).emit(n: n)\n\n\
         stream Next = Count as c -> B as b .within(1m) .emit(n: c.n)\n",
    )
    .expect("Failed to parse");
    let engine = || {
        let mut engine = varpulis_runtime::Engine::new_sync();
        engine.load(&program).expect("Failed to load");
        engine
    };
    let event = |ty: &str, secs: i64| {
        let at = chrono::DateTime::from_timestamp(1_600_000_000 + secs, 0).unwrap();
        Event::new(ty).with_timestamp(at)
    };
    let mut first = engine();
    first
        .process_batch_sync(vec![event("A", 0), event("B", 12)])
        .unwrap();
    let cp = first.create_checkpoint();
    assert_eq!(cp.version, 3);

    let mut second = engine();
    second.restore_checkpoint(&cp).unwrap();
    second.process_batch_sync(vec![event("A", 20)]).unwrap();
    let given = second.take_collected_outputs();
    let given: Vec<&str> = given.iter().map(|event| &*event.event_type).collect();
    assert_eq!(given, ["Count", "Next"]);

    let mut lost = cp;
    lost.events.pop().unwrap();
    let err = engine().restore_checkpoint(&lost).unwrap_err();
    let says = "stream 'Next' holds an event that the checkpoint does not have";
    assert!(err.to_string().contains(says), "{err}");
}

/// `vpl`, restored from `cp`.
fn restored(vpl: &str, cp: &EngineCheckpoint) -> varpulis_runtime::Engine {
    let mut engine = varpulis_runtime::Engine::new_sync();
    engine.load(&parse(vpl).unwrap()).expect("Failed to load");
    engine.restore_checkpoint(cp).unwrap();
    engine
}

/// `vpl` after `events`: a type, a second and an `n`, each of the key 1.
fn after(vpl: &str, events: &[(&str, i64)]) -> varpulis_runtime::Engine {
    let mut engine = varpulis_runtime::Engine::new_sync();
    engine.load(&parse(vpl).unwrap()).expect("Failed to load");
    read_each(&mut engine, events);
    engine
}

/// What `engine` gives for each of `events`, by the name of its stream.
fn read_each(engine: &mut varpulis_runtime::Engine, events: &[(&str, i64)]) -> Vec<Event> {
    for (ty, second) in events {
        let at = chrono::DateTime::from_timestamp(1_600_000_000 + second, 0).unwrap();
        let event = Event::new(*ty).with_timestamp(at);
        let event = event.with_field("k", 1i64).with_field("n", *second);
        engine.process_batch_sync(vec![event]).unwrap();
    }
    engine.take_collected_outputs()
}

/// Streams that hold the same events: a window, one by key, two joins, a run
/// with a closure, one in an `and`, a match in a window, and an inbox.
const HOLD: &str = "\
stream Window = B
    .window(1h)
    .aggregate(n: count())
    .emit(n: n)

stream Join = left_join(A, B)
    .on(A.k == B.k)
    .window(1h)
    .emit(n: B.n)

stream Run = A as a -> all B as b -> C as c
    .within(1h)
    .longest()
    .emit(n: count(b))

stream Match = A as a -> B as b
    .within(1h)

stream Held = Match
    .window(100)
    .aggregate(n: sum(b.n))
    .emit(n: n)

stream Keyed = B
    .partition_by(k)
    .window(100)
    .aggregate(n: count())
    .emit(n: n)

stream Count = D
    .window(10s)
    .aggregate(n: count())
    .emit(n: n)

stream Waits = Count as c -> B as b
    .within(1h)
    .emit(n: b.n)

stream Alone = left_join(B, C)
    .on(B.k == C.k)
    .window(1h)
    .emit(n: B.n)

pattern InAnyOrder = (C as c and B where n > c.n as b) within 1h

stream Both = InAnyOrder
    .emit(n: b.n)
";

/// What they read before a checkpoint, which has each of them.
const HELD: &[(&str, i64)] = &[("D", 0), ("A", 11), ("B", 12), ("B", 13)];

/// Test that a checkpoint has one place for each event, whatever holds it, and
/// that all of them share the event again after a restore: the engine then
/// writes the same list, with one event for each place.
#[test]
fn test_what_held_an_event_shares_it_after_a_restore() {
    let first = after(HOLD, HELD);
    let cp = first.create_checkpoint();
    let types = cp.events.iter().map(|event| event.event_type.as_str());
    let mut types: Vec<_> = types.collect();
    types.sort_unstable();
    assert_eq!(types, ["A", "B", "B", "D", "Match"]);
    let second = restored(HOLD, &cp);
    let as_json = |cp: &EngineCheckpoint| serde_json::to_value(cp).unwrap();
    assert_eq!(as_json(&second.create_checkpoint()), as_json(&cp));

    let gives = |mut engine: varpulis_runtime::Engine| {
        let given = read_each(&mut engine, &[("D", 20), ("C", 21), ("B", 22)]);
        let of = |name: &str| given.iter().any(|event| &*event.event_type == name);
        assert!(
            ["Count", "Join", "Run", "Waits"].into_iter().all(of),
            "{given:?}"
        );
        let given = given.into_iter();
        let given: Vec<_> = given.map(|event| (event.event_type, event.data)).collect();
        given
    };
    assert_eq!(gives(second), gives(first));
}

/// Test that a checkpoint is refused where a part of it, whichever it is, names
/// an event that the checkpoint does not have, with the name of its stream and
/// whatever version it says.
#[test]
fn test_a_part_that_names_an_event_that_is_not_there_is_refused() {
    let mut engine = after(HOLD, HELD);
    let cp = serde_json::to_value(engine.create_checkpoint()).unwrap();
    let first_key = |of: &str| {
        let keys = cp.pointer(of).and_then(serde_json::Value::as_object);
        keys.unwrap().keys().next().unwrap().clone()
    };
    let by_key = first_key("/window_states/Keyed/partitions");
    let joined = first_key("/join_states/Join/buffers/A");
    let run = |of: &str, held: &str| format!("/sase_states/{of}/active_runs/0/{held}");
    for (stream, path) in [
        ("Window", "/window_states/Window/events/0".to_string()),
        (
            "Keyed",
            format!("/window_states/Keyed/partitions/{by_key}/events/0"),
        ),
        ("Join", format!("/join_states/Join/buffers/A/{joined}/0/1")),
        ("Alone", "/join_states/Alone/unmatched/0/event".to_string()),
        ("Run", run("Run", "stack/0/event")),
        ("Run", run("Run", "captured/a")),
        ("Run", run("Run", "closures/0/events/0")),
        ("Both", run("Both", "and_waiting/0")),
        ("Waits", "/waiting/streams/Waits/items/0/event".to_string()),
    ] {
        let mut changed = cp.clone();
        let place = changed
            .pointer_mut(&path)
            .unwrap_or_else(|| panic!("{path}\n{cp}"));
        assert!(place.is_u64(), "{path}: {place}");
        *place = serde_json::json!(5);
        let mut changed: EngineCheckpoint = serde_json::from_value(changed).unwrap();
        for version in [2, 3] {
            changed.version = version;
            let refused = engine.restore_checkpoint(&changed).unwrap_err().to_string();
            let says =
                format!("stream '{stream}' holds an event that the checkpoint does not have");
            assert!(
                refused.contains(&says),
                "{path}, version {version}: {refused}"
            );
        }
    }
}

/// Test that a restore changes an event for the runs alone, where the engine
/// reads it in another way than the one that wrote it: the run has one of its
/// own, and the window that held the same one keeps it as it was. `F` gave events
/// of its own, and lets those of `A` through now; and an event is at a time that
/// no clock reads. The checkpoint says nothing of how the program was built, as
/// those of v0.11.0.
#[test]
fn test_a_run_has_its_own_copy_of_an_event_that_it_reads_in_another_way() {
    let program = |f: &str| {
        format!(
            "stream F = A\n    {f}\n\n\
             stream Window = F\n    .window(2)\n    .aggregate(of: first(event_type), n: sum(n))\n    \
             .emit(of: of, n: n)\n\n\
             stream Run = F as f -> B as b\n    .within(1h)\n    .emit(of: f.event_type, n: f.n)\n"
        )
    };
    let [gives_its_own, filters] = [".select(k: k, n: n)", ".where(n >= 0)"].map(program);
    let mut cp = after(&gives_its_own, &[("A", 1)]).create_checkpoint();
    cp.window_states.get_mut("Window").unwrap().shape = None;
    cp.sase_states.get_mut("Run").unwrap().layout = None;
    let types = |cp: EngineCheckpoint| {
        let types = cp.events.into_iter().map(|event| event.event_type);
        types.collect::<Vec<_>>()
    };
    assert_eq!(types(cp.clone()), ["F"]);

    let mut back = restored(&filters, &cp);
    // That of the run, then that of the window.
    assert_eq!(types(back.create_checkpoint()), ["A", "F"]);
    let given = read_each(&mut back, &[("B", 2), ("A", 3)]).into_iter();
    let given = given.filter(|event| &*event.event_type != "F");
    let given = given.map(|event| (event.event_type.to_string(), event.get("of").cloned()));
    let expected = [("Run", "A"), ("Window", "F")];
    let expected = expected.map(|(stream, of)| (stream.to_string(), Some(of.into())));
    assert_eq!(given.collect::<Vec<_>>(), expected);

    cp.events[0].timestamp_ns = None;
    cp.events[0].timestamp_ms = -11_676_096_000_000;
    let back = restored(&gives_its_own, &cp);
    assert_eq!(back.loss_counters().times_unreadable, 1);
    let events = back.create_checkpoint().events.into_iter();
    let unreadable = events.map(|event| event.fields.contains_key("@time_unreadable"));
    assert_eq!(unreadable.collect::<Vec<_>>(), [true, false]);
}

/// Test that a checkpoint in a form that no release wrote is refused: a match
/// with a list of its own, what waits with one, and a join or a closure that
/// says how many events it has, or where among its own.
#[test]
fn test_a_checkpoint_in_a_form_that_no_release_wrote_is_refused() {
    use serde_json::json;
    let holds = "\
stream Match = A as a -> B as b
    .within(1h)

stream Held = Match
    .window(100)
    .aggregate(n: sum(b.n))
    .emit(n: n)
";
    let closes =
        "stream Run = A as a -> all B as b -> C as c\n    .within(1h)\n    .longest()\n    \
                  .emit(n: count(b))\n";
    let joins =
        "stream Join = left_join(A, B)\n    .on(A.k == B.k)\n    .window(1h)\n    .emit(n: B.n)\n";
    let waits =
        "stream Count = D\n    .window(10s)\n    .aggregate(n: count())\n    .emit(n: n)\n\n\
                 stream Waits = Count as c -> B as b\n    .within(1h)\n    .emit(n: b.n)\n";
    /// Writes a checkpoint in such a form, with the events of its list.
    type Form = fn(&mut serde_json::Value, Vec<serde_json::Value>);
    /// The program, the events it reads before the checkpoint, and the form.
    type Row = (&'static str, &'static [(&'static str, i64)], Form);
    let forms: [Row; 4] = [
        (holds, &[("A", 1), ("B", 2)], |cp, mut events| {
            let mut held = events.pop().unwrap();
            held["taken"] = json!(events);
            cp["window_states"]["Held"]["events"] = json!([held]);
            cp["sase_states"] = json!({});
        }),
        (closes, &[("A", 1), ("B", 2)], |cp, events| {
            let run = &mut cp["sase_states"]["Run"]["active_runs"][0];
            run["stack"][0]["event"] = events[0].clone();
            run["stack"][1]["event"] = events[1].clone();
            run["captured"] = json!({ "a": events[0], "b": events[1] });
            run["kleene_events"] = json!([events[1]]);
            run["closures"] = json!([{ "alias": "b", "listed": 1, "truncated": 0 }]);
        }),
        (joins, &[("A", 1)], |cp, events| {
            let join = &mut cp["join_states"]["Join"];
            let key = join["buffers"]["A"].as_object().unwrap().keys().next();
            let key = key.unwrap().clone();
            join["buffers"]["A"][&key][0][1] = events[0].clone();
            join["unmatched"] = json!([{ "source": "A", "key": key, "event": { "Held": 0 } }]);
        }),
        (waits, &[("D", 0), ("B", 12)], |cp, events| {
            cp["window_states"]["Count"]["events"] = json!([events[0]]);
            cp["waiting"]["events"] = json!([events[1]]);
            let items = &mut cp["waiting"]["streams"]["Waits"]["items"];
            items[0]["event"] = json!(0);
        }),
    ];
    for (vpl, events, form) in forms {
        let mut engine = after(vpl, events);
        let cp = engine.create_checkpoint();
        restored(vpl, &cp);
        let mut cp = serde_json::to_value(cp).unwrap();
        let events = cp["events"].take();
        cp.as_object_mut().unwrap().remove("events");
        form(&mut cp, serde_json::from_value(events).unwrap());
        let read = serde_json::from_value::<EngineCheckpoint>(cp.clone());
        let refused = match read {
            Ok(read) => engine.restore_checkpoint(&read).map_err(|e| e.to_string()),
            Err(unread) => Err(unread.to_string()),
        };
        assert!(refused.is_err(), "{vpl}\n{cp}");
    }
}

/// Test that restoring a checkpoint with a future version is rejected.
#[test]
fn test_reject_future_checkpoint_version() {
    let program = load_vpl("checkpoint_variables.vpl");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("Failed to load");

    let mut cp = engine.create_checkpoint();
    cp.version = CHECKPOINT_VERSION + 1;

    let result = engine.restore_checkpoint(&cp);
    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(
        err.to_string().contains("newer than supported"),
        "Expected version mismatch error, got: {err}"
    );
}

/// Test that validate_and_migrate succeeds for current version.
#[test]
fn test_validate_and_migrate_current_version() {
    let program = load_vpl("checkpoint_variables.vpl");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("Failed to load");

    let mut cp = engine.create_checkpoint();
    assert!(cp.validate_and_migrate().is_ok());
    assert_eq!(cp.version, CHECKPOINT_VERSION);
}

/// Test that a v1 checkpoint (pre-versioning, via serde default) deserializes correctly.
#[test]
fn test_pre_versioning_checkpoint_deserialization() {
    // Simulate a checkpoint JSON without the "version" field (pre-versioning)
    let json = r#"{
        "window_states": {},
        "sase_states": {},
        "join_states": {},
        "variables": {},
        "events_processed": 42,
        "output_events_emitted": 10
    }"#;

    let cp: EngineCheckpoint = serde_json::from_str(json).expect("Should deserialize");
    assert_eq!(cp.version, 1, "Missing version field should default to 1");
    assert_eq!(cp.events_processed, 42);
    assert_eq!(cp.output_events_emitted, 10);
}

// =============================================================================
// Audit C1 — a checkpoint keeps a window and its aggregate.
// =============================================================================

fn c1_ts(ms: i64) -> chrono::DateTime<chrono::Utc> {
    use chrono::TimeZone;
    chrono::Utc.timestamp_millis_opt(ms).unwrap()
}

/// C1 fix, end-to-end: a `partition_by + tumbling window + sum` pipeline
/// snapshots its in-flight window state, and after a kill/restart the restored
/// engine closes the window with the pre-crash events included in the aggregate.
#[test]
fn checkpoint_planned_partition_window_survives_restart() {
    let code = r"
        event Reading:
            device_id: str
            temperature: float

        stream DeviceAgg = Reading
            .partition_by(device_id)
            .window(1s)
            .aggregate(total: sum(temperature))
            .emit(total: total)
    ";
    let program = parse(code).expect("parse");

    // --- Phase 1: fill a partial window on engine1, then checkpoint ---------
    let (tx1, _rx1) = mpsc::channel::<Event>();
    let mut engine1 = Engine::new(tx1);
    engine1.load(&program).expect("load");

    // Window opens at t=100ms → [100ms, 1100ms). Three events land inside it;
    // none crosses the boundary, so nothing emits yet.
    for (t, temp) in [(100_i64, 10.0_f64), (200, 20.0), (300, 30.0)] {
        engine1
            .process(
                Event::new("Reading")
                    .with_timestamp(c1_ts(t))
                    .with_field("device_id", "d1")
                    .with_field("temperature", temp),
            )
            .expect("process");
    }

    let cp = engine1.create_checkpoint();
    let wcp = cp
        .window_states
        .get("DeviceAgg")
        .expect("the checkpoint must hold the window op's state");
    let part = wcp
        .partitions
        .get("d1")
        .expect("partition d1 must be snapshotted");
    assert_eq!(
        part.events.len(),
        3,
        "all three in-flight events must be captured; got {}",
        part.events.len()
    );

    // --- Phase 2: kill engine1, restore into a fresh engine2, finish window --
    let (tx2, rx2) = mpsc::channel::<Event>();
    let mut engine2 = Engine::new(tx2);
    engine2.load(&program).expect("load");
    engine2.restore_checkpoint(&cp).expect("restore");

    // t=1200ms ≥ window_end(1100ms) closes [100,1100), emitting sum over the
    // three restored events (10+20+30 = 60).
    engine2
        .process(
            Event::new("Reading")
                .with_timestamp(c1_ts(1200))
                .with_field("device_id", "d1")
                .with_field("temperature", 99.0_f64),
        )
        .expect("process");

    let out = rx2
        .try_recv()
        .expect("restored window must close and emit after the boundary event");
    assert_eq!(
        out.data.get("total"),
        Some(&varpulis_core::Value::Float(60.0)),
        "aggregate must include the pre-checkpoint events (10+20+30); got {:?}",
        out.data.get("total")
    );
}

/// In a build with `arrow` or without, the window's in-flight events are in
/// the checkpoint.
#[test]
fn a_partitioned_window_is_checkpointed_in_every_build() {
    let code = r"
        event Reading:
            device_id: str
            temperature: float

        stream DeviceAgg = Reading
            .partition_by(device_id)
            .window(1s)
            .aggregate(total: sum(temperature))
            .emit(total: total)
    ";
    let program = parse(code).expect("parse");

    let (tx, _rx) = mpsc::channel::<Event>();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");

    for (t, temp) in [(100_i64, 10.0_f64), (200, 20.0), (300, 30.0)] {
        engine
            .process(
                Event::new("Reading")
                    .with_timestamp(c1_ts(t))
                    .with_field("device_id", "d1")
                    .with_field("temperature", temp),
            )
            .expect("process");
    }

    let cp = engine.create_checkpoint();
    let held = cp
        .window_states
        .get("DeviceAgg")
        .and_then(|w| w.partitions.get("d1"))
        .map(|p| p.events.len());
    assert_eq!(held, Some(3), "{:?}", cp.window_states.get("DeviceAgg"));
}

/// A variable that holds NaN, inf or -inf comes back from a checkpoint's
/// bytes, in a new engine.
#[test]
fn a_variable_that_holds_a_float_that_is_not_finite_comes_back() {
    use varpulis_core::Value;

    let code = "
        var x = 1.0
        var y = 2.0
        var z = 3.0

        event Reading:
            temperature: float

        stream Readings = Reading
            .emit(t: temperature)
    ";
    let program = parse(code).expect("parse");
    let (mut engine, _rx) = create_engine();
    engine.load(&program).expect("load");
    engine.set_variable("x", Value::Float(f64::NAN)).unwrap();
    engine
        .set_variable("y", Value::Float(f64::INFINITY))
        .unwrap();
    engine
        .set_variable("z", Value::Float(f64::NEG_INFINITY))
        .unwrap();

    let mut store = Vec::new();
    persist_engine_checkpoint(&mut store, engine.create_checkpoint());
    let cp = recover_engine_checkpoint(&store);

    let (mut restored, _rx) = create_engine();
    restored.load(&program).expect("load");
    restored.restore_checkpoint(&cp).expect("restore");
    assert!(
        matches!(restored.get_variable("x"), Some(Value::Float(f)) if f.is_nan()),
        "{:?}",
        restored.get_variable("x")
    );
    assert_eq!(
        restored.get_variable("y"),
        Some(&Value::Float(f64::INFINITY))
    );
    assert_eq!(
        restored.get_variable("z"),
        Some(&Value::Float(f64::NEG_INFINITY))
    );
}
