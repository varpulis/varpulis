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
use std::time::Duration;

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

/// Under a deadline that goes by when events arrive, no length of events by
/// their own times is enough.
#[test]
fn a_program_on_processing_time_has_no_reach() {
    let source = "stream S = A as a\n    -> B as b\n    .within(1h)\n    .emit(v: b.v)\n";
    let reach = |time| compile_on(time, source).reach();
    assert_eq!(reach(Time::Event), Some(Duration::from_secs(3600)));
    assert_eq!(reach(Time::Processing), None);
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

/// The events of `fixtures/v0.11.0/<file>`: a type, a time and
/// `name=value` fields on each line; a value that reads as an integer is
/// one, any other a string.
fn events_in(file: &str) -> Vec<Event> {
    String::from_utf8(fixture(file))
        .unwrap()
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .map(|line| {
            let mut words = line.split_whitespace();
            let event_type = words.next().unwrap();
            let at: chrono::DateTime<Utc> = words.next().unwrap().parse().unwrap();
            words.fold(Event::new_at(event_type, at), |event, field| {
                let (name, value) = field.split_once('=').unwrap();
                match value.parse::<i64>() {
                    Ok(n) => event.with_field(name, n),
                    Err(_) => event.with_field(name, value),
                }
            })
        })
        .collect()
}

/// v0.11.0 opens a run for each A of `refused`, whatever its `v`; this
/// program's first step takes only a `v` in [6, 7], and opens no run for
/// the A of y (-9) or of z (no `v`). Their runs are the snapshot's, and the
/// restore goes on with them, each with the `within` the pattern's start
/// gives a run, 30 seconds. On event time a run starts at its A and ends 30
/// seconds later: the B of y at 10:00:20 completes the run of y, the B of z
/// at 10:00:40 comes after the end of z's. On processing time each ends 30
/// seconds after the restore.
#[test]
fn a_run_of_v0_11_0_this_program_opens_none_for_ends_one_within_after_its_start() {
    let source = String::from_utf8(fixture("refused.vpl")).unwrap();
    let events = events_in("refused.events.txt");
    let pair = |k: &str, to: i64, second: u32| {
        format!(
            r#"{{"event_type":"Pairs","timestamp":"2026-11-29T10:00:{second}Z","k":"{k}","to":{to}}}"#
        )
    };
    for format in ["json", "msgpack"] {
        let at = format!("refused.3.{format}");
        let mut restored = compile_on(Time::Event, &source);
        restored.restore(&restorable(&at)).unwrap();
        let mut windows: Vec<_> = runs(&checkpoint(&restored))
            .into_iter()
            .map(|run| (run.event_time_started_at_ms, run.event_time_deadline_ms))
            .collect();
        windows.sort_unstable();
        let opened = events[..3]
            .iter()
            .map(|a| a.timestamp.timestamp_millis())
            .map(|ms| (Some(ms), Some(ms + 30_000)))
            .collect::<Vec<_>>();
        assert_eq!(windows, opened, "{at}");
        let out: Vec<Vec<String>> = events[3..]
            .iter()
            .map(|b| payloads(&mut restored, std::slice::from_ref(b)))
            .collect();
        assert_eq!(
            out,
            [vec![pair("y", 1, 20)], vec![pair("x", 2, 25)], vec![]],
            "{at}"
        );

        let mut restored = compile_on(Time::Processing, &source);
        let before = Utc::now().timestamp_millis();
        restored.restore(&restorable(&at)).unwrap();
        let after = Utc::now().timestamp_millis();
        let state = checkpoint(&restored);
        let deadlines: Vec<_> = runs(&state).iter().map(|run| run.deadline_ms).collect();
        assert_eq!(deadlines.len(), 3, "{at}");
        for deadline in deadlines {
            let deadline = deadline.unwrap_or_else(|| panic!("{at}: no deadline"));
            assert!(
                (before + 30_000..=after + 30_000).contains(&deadline),
                "{at}: deadline {deadline}, restored between {before} and {after}"
            );
        }
    }
}

/// An `or` opens each pattern, and an `and` the alternative that a run
/// written on processing time went through. In the first, the other
/// alternative, a sequence, starts with B too, and the run read B at
/// 10:00:05, then A at 10:00:00. In the second, the other alternative is an
/// `and` of two operands, one of them B, and the run read B at 10:00:05, C
/// at 10:00:07, then A at 10:00:00. Restored on event time, the run past the
/// `and` starts at A, the earliest event its `and` took, and ends at
/// 10:00:10, as the run of a program on event time that read the same
/// events: a D at 10:00:12 comes after it, a D at 10:00:08 within it.
#[test]
fn a_run_written_on_processing_time_through_an_and_in_an_or_starts_at_the_and_s_earliest_event() {
    let header = "
event A:
    k: str

event B:
    k: str

event C:
    k: str

event D:
    k: str

event E:
    k: str
";
    let programs = [
        (
            "pattern P = ((B as x -> C as c) or (A as a and B as b)) -> D as d within 10s",
            vec![at(5, "B"), at(0, "A")],
        ),
        (
            "pattern P = ((B as b and E as e) or (B as b2 and C as c2 and A as a2)) -> D as d within 10s",
            vec![at(5, "B"), at(7, "C"), at(0, "A")],
        ),
    ];
    let ten = Utc
        .with_ymd_and_hms(2026, 11, 29, 10, 0, 0)
        .unwrap()
        .timestamp_millis();
    for (pattern, read) in programs {
        let source = format!("{header}\n{pattern}\n\nstream Done = P\n    .emit(d: d.k)\n");
        let mut writer = compile_on(Time::Processing, &source);
        assert!(payloads(&mut writer, &read).is_empty(), "{pattern}");
        let snapshot = writer.snapshot().unwrap();
        for (d, matches) in [(at(12, "D"), 0), (at(8, "D"), 1)] {
            let mut restored = compile_on(Time::Event, &source);
            restored.restore(&snapshot).unwrap();
            let past_the_and = runs(&checkpoint(&restored))
                .into_iter()
                .filter(|run| run.stack.len() == read.len())
                .map(|run| (run.event_time_started_at_ms, run.event_time_deadline_ms))
                .collect::<Vec<_>>();
            assert_eq!(past_the_and, [(Some(ten), Some(ten + 10_000))], "{pattern}");

            let mut fresh = compile_on(Time::Event, &source);
            assert!(payloads(&mut fresh, &read).is_empty(), "{pattern}");
            let expected = payloads(&mut fresh, std::slice::from_ref(&d));
            assert_eq!(expected.len(), matches, "{pattern}: {expected:?}");
            assert_eq!(payloads(&mut restored, &[d]), expected, "{pattern}");
        }
    }
}

/// An event of `event_type` at 10:00:`second` whose `k` is x.
fn of_x(second: u32, event_type: &str) -> Event {
    at(second, event_type).with_field("k", "x")
}

/// A run is dated by the entry of the pattern its events went through,
/// when the event that opened it opens a run at another entry too. In the
/// first pattern both alternatives of the `or` take B as `b`, and the run
/// read B at 10:00:05, then A at 10:00:00. In the second, the B at
/// 10:00:05 waits in the `and` for the A its condition reads, and the run
/// read E at 10:00:00, then A at 10:00:06. In the third, the run read B at
/// 10:00:05, then A at 10:00:00, in the `and` that opens the pattern, and
/// the D at 10:00:06 waits in the next `and` for the C its condition
/// reads. In the fourth, the condition of the first alternative opens no
/// run, and the run read B at 10:00:05, then C at 10:00:00, in the `and`,
/// then D: past the `or`, its events read by type alone lead there through
/// the first alternative too. Written on processing time and restored on
/// event time, the run that went through the `and` starts at 10:00:00, the
/// earliest event that `and` took, and ends at 10:00:10, as the run of a
/// program on event time that read the same events: the last event comes
/// too late after 10:00:10, and completes the run before.
#[test]
fn a_run_written_on_processing_time_is_dated_by_the_entry_it_went_through() {
    let header = "
event A:
    k: str

event B:
    k: str

event C:
    k: str

event D:
    k: str

event E:
    k: str
";
    type Through = fn(&RunCheckpoint) -> bool;
    // The pattern, the events read before the snapshot and after the
    // restore, the event that completes the run after 10:00:10 and before,
    // and which of the runs went through the `and`.
    type Case = (&'static str, Vec<Event>, Vec<Event>, [Event; 2], Through);
    let programs: [Case; 4] = [
        (
            "pattern P = ((B as b -> C as c) or (A as a and B as b)) -> D as d within 10s",
            vec![of_x(5, "B"), of_x(0, "A")],
            vec![],
            [of_x(12, "D"), of_x(8, "D")],
            |run| run.stack.len() == 2,
        ),
        (
            "pattern P = ((B as x -> C as c) or (A as a and B where k == a.k as b and E as e)) -> D as d within 10s",
            vec![of_x(5, "B"), of_x(0, "E")],
            vec![of_x(6, "A")],
            [of_x(14, "D"), of_x(9, "D")],
            |run| run.stack.len() == 1 && !run.and_waiting.is_empty(),
        ),
        (
            "pattern P = (A as a and B as b) -> (C as c and D where k == c.k as d) within 10s",
            vec![of_x(5, "B"), of_x(0, "A"), of_x(6, "D")],
            vec![],
            [of_x(12, "C"), of_x(9, "C")],
            |run| run.stack.len() == 2 && !run.and_waiting.is_empty(),
        ),
        (
            "pattern P = ((B where k == \"none\" as b -> C as c) or (B as b2 and C as c2)) -> D as d -> E as e within 10s",
            vec![of_x(5, "B"), of_x(0, "C"), of_x(6, "D")],
            vec![],
            [of_x(12, "E"), of_x(9, "E")],
            |run| run.stack.len() == 3,
        ),
    ];
    let ten = Utc
        .with_ymd_and_hms(2026, 11, 29, 10, 0, 0)
        .unwrap()
        .timestamp_millis();
    for (pattern, read, then, [late, early], through) in programs {
        let source = format!("{header}\n{pattern}\n\nstream Done = P\n    .emit(d: d.k)\n");
        let mut writer = compile_on(Time::Processing, &source);
        assert!(payloads(&mut writer, &read).is_empty(), "{pattern}");
        let snapshot = writer.snapshot().unwrap();
        for (last, matches) in [(late, 0), (early, 1)] {
            let mut restored = compile_on(Time::Event, &source);
            restored.restore(&snapshot).unwrap();
            let dated = runs(&checkpoint(&restored))
                .into_iter()
                .filter(|run| through(run))
                .map(|run| (run.event_time_started_at_ms, run.event_time_deadline_ms))
                .collect::<Vec<_>>();
            assert_eq!(dated, [(Some(ten), Some(ten + 10_000))], "{pattern}");

            let rest: Vec<Event> = then.iter().cloned().chain([last]).collect();
            let mut fresh = compile_on(Time::Event, &source);
            assert!(payloads(&mut fresh, &read).is_empty(), "{pattern}");
            let expected = payloads(&mut fresh, &rest);
            assert_eq!(expected.len(), matches, "{pattern}: {expected:?}");
            assert_eq!(payloads(&mut restored, &rest), expected, "{pattern}");
        }
    }
}
