//! Snapshots that v0.11.0 wrote, restored on processing time
//! (`VARPULIS_SASE_TIME=processing`), and a snapshot written on processing
//! time restored on event time.
//!
//! A snapshot of v0.11.0 holds no deadline of a run. Restored on processing
//! time, such a run ends one `within` after the restore, as a run that
//! starts then; on
//! event time, it gets the window of a run that read its events, as
//! `snapshots_of_v0_11_0.rs` shows. The time mode is read when a program is
//! compiled: each compile here sets it, holding [`TIME_MODE`].

use std::sync::Mutex;

use chrono::{TimeZone, Utc};
use varpulis_engine::{Event, Program};
use varpulis_runtime::codec::{self, CheckpointFormat};
use varpulis_runtime::persistence::{EngineCheckpoint, RunCheckpoint};

const FIXTURES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/v0.11.0");

/// The programs of the fixtures, with the `within` of their pattern in
/// seconds.
const PROGRAMS: [(&str, i64); 4] = [
    ("sequence", 3600),
    ("keyed", 3600),
    ("absence", 1800),
    ("closure", 3600),
];

const CUTS: [usize; 2] = [4, 8];

/// Held by every compile, as the time mode is read from the environment.
static TIME_MODE: Mutex<()> = Mutex::new(());

#[derive(Clone, Copy)]
enum Time {
    Event,
    Processing,
}

fn compile_on(time: Time, source: &str) -> Program {
    let _held = TIME_MODE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    match time {
        Time::Processing => std::env::set_var("VARPULIS_SASE_TIME", "processing"),
        Time::Event => std::env::remove_var("VARPULIS_SASE_TIME"),
    }
    let program = Program::compile(source).unwrap_or_else(|e| panic!("{e}"));
    std::env::remove_var("VARPULIS_SASE_TIME");
    program
}

fn fixture(name: &str) -> Vec<u8> {
    std::fs::read(format!("{FIXTURES}/{name}")).unwrap_or_else(|e| panic!("{name}: {e}"))
}

/// A fixture as `Program::restore` takes it in this build: a build without
/// `varpulis-runtime/binary-codec` restores JSON only, so there a
/// MessagePack fixture is read as the binary codec reads it.
fn restorable(name: &str) -> Vec<u8> {
    let bytes = fixture(name);
    if name.ends_with(".msgpack") && CheckpointFormat::active() == CheckpointFormat::Json {
        let checkpoint: EngineCheckpoint = rmp_serde::from_slice(&bytes).unwrap();
        serde_json::to_vec(&checkpoint).unwrap()
    } else {
        bytes
    }
}

fn checkpoint(program: &Program) -> EngineCheckpoint {
    codec::deserialize(&program.snapshot().unwrap()).unwrap()
}

fn runs(checkpoint: &EngineCheckpoint) -> Vec<&RunCheckpoint> {
    checkpoint
        .sase_states
        .values()
        .flat_map(|sase| {
            sase.active_runs
                .iter()
                .chain(sase.partitioned_runs.values().flatten())
        })
        .collect()
}

#[test]
fn a_run_of_v0_11_0_restored_on_processing_time_ends_one_within_after_the_restore() {
    for (program, within) in PROGRAMS {
        let source = String::from_utf8(fixture(&format!("{program}.vpl"))).unwrap();
        for cut in CUTS {
            for format in ["json", "msgpack"] {
                let at = format!("{program}.{cut}.{format}");
                let mut restored = compile_on(Time::Processing, &source);
                let snapshot = restorable(&at);
                let before = Utc::now().timestamp_millis();
                restored
                    .restore(&snapshot)
                    .unwrap_or_else(|e| panic!("{at}: {e}"));
                let after = Utc::now().timestamp_millis();
                let state = checkpoint(&restored);
                let runs = runs(&state);
                assert!(!runs.is_empty(), "{at}: no run restored");
                for run in runs {
                    let deadline = run
                        .deadline_ms
                        .unwrap_or_else(|| panic!("{at}: no deadline"));
                    assert!(
                        (before + within * 1000..=after + within * 1000).contains(&deadline),
                        "{at}: deadline {deadline}, restored between {before} and {after}"
                    );
                }
            }
        }
    }
}

/// An `and` that opens a pattern, then a step.
const BOTH_THEN_C: &str = "
event A:
    k: str

event B:
    k: str

event C:
    k: str

pattern BothThenC =
    (A as a and B as b)
    -> C as c
    within 10s

stream Done = BothThenC
    .emit(a: a.k, b: b.k, c: c.k)
";

fn at(second: u32, event_type: &str) -> Event {
    Event::new_at(
        event_type,
        Utc.with_ymd_and_hms(2026, 11, 29, 10, 0, second).unwrap(),
    )
    .with_field("k", event_type.to_lowercase())
}

fn payloads(program: &mut Program, events: &[Event]) -> Vec<String> {
    events
        .iter()
        .flat_map(|event| program.feed(event.clone()).unwrap())
        .map(|emit| String::from_utf8(emit.to_payload()).unwrap())
        .collect()
}

/// A run written on processing time carries no event-time window. Restored
/// on event time, it gets the window of a run that read its events: the
/// `and` took B at 10:00:05, then A stamped 10:00:00, so the window starts
/// at A, the earliest, and ends at 10:00:10. A C at 10:00:12 comes after
/// it, a C at 10:00:08 within it, as for a program on event time that read
/// the same events.
#[test]
fn a_run_written_on_processing_time_restored_on_event_time_starts_at_its_earliest_event() {
    let read = [at(5, "B"), at(0, "A")];
    let mut writer = compile_on(Time::Processing, BOTH_THEN_C);
    assert!(payloads(&mut writer, &read).is_empty());
    let snapshot = writer.snapshot().unwrap();
    let written = checkpoint(&writer);
    assert!(
        runs(&written)
            .iter()
            .all(|run| run.event_time_deadline_ms.is_none() && run.deadline_ms.is_some()),
        "not a run on processing time"
    );

    for (c, matches) in [(at(12, "C"), 0), (at(8, "C"), 1)] {
        let mut restored = compile_on(Time::Event, BOTH_THEN_C);
        restored.restore(&snapshot).unwrap();
        let both = runs(&checkpoint(&restored))
            .into_iter()
            .find(|run| run.stack.len() == 2)
            .map(|run| (run.event_time_started_at_ms, run.event_time_deadline_ms));
        let ten = Utc
            .with_ymd_and_hms(2026, 11, 29, 10, 0, 0)
            .unwrap()
            .timestamp_millis();
        assert_eq!(both, Some((Some(ten), Some(ten + 10_000))));

        let mut fresh = compile_on(Time::Event, BOTH_THEN_C);
        assert!(payloads(&mut fresh, &read).is_empty());
        let expected = payloads(&mut fresh, std::slice::from_ref(&c));
        assert_eq!(expected.len(), matches, "{expected:?}");
        assert_eq!(payloads(&mut restored, &[c]), expected);
    }
}
