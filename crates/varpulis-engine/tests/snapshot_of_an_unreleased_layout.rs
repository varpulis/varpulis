//! A MessagePack snapshot holding a run in the layout that no release
//! wrote is refused, and the program is left as it was.
//!
//! The builds from #219 to 1245d83d write a run's wall-clock deadline and
//! start before its partition key. No release carries that layout: read
//! here, a run written in it has its start where `invalidated` stands, a
//! boolean, and is refused.
//!
//! `fixtures/snapshot_with_run_at_1245d83d.msgpack` was written by
//! `Program::snapshot` at 1245d83d, with `--features
//! varpulis-runtime/binary-codec`, from [`PROGRAM`] after [`a`] at second
//! 0. A build without that feature restores JSON only: there the snapshot
//! is read as the binary codec reads it.

use chrono::{TimeZone, Utc};
use varpulis_engine::{Event, Program};
use varpulis_runtime::codec::CheckpointFormat;
use varpulis_runtime::persistence::EngineCheckpoint;

const PROGRAM: &str = "
event A:
    k: str
    v: int

event B:
    k: str
    v: int

stream Pair = A as a
    -> B where k == a.k as b
    .within(1h)
    .emit(k: a.k, from: a.v, to: b.v)
";

fn a(second: u32) -> Event {
    Event::new_at(
        "A",
        Utc.with_ymd_and_hms(2026, 11, 29, 10, 0, second).unwrap(),
    )
    .with_field("k", "x")
    .with_field("v", 1i64)
}

fn b(second: u32) -> Event {
    Event::new_at(
        "B",
        Utc.with_ymd_and_hms(2026, 11, 29, 10, 0, second).unwrap(),
    )
    .with_field("k", "x")
    .with_field("v", 2i64)
}

fn payloads(program: &mut Program, events: &[Event]) -> Vec<String> {
    let mut out = Vec::new();
    for event in events {
        for emit in program.feed(event.clone()).unwrap() {
            out.push(String::from_utf8(emit.to_payload()).unwrap());
        }
    }
    for emit in program.end_of_input().unwrap() {
        out.push(String::from_utf8(emit.to_payload()).unwrap());
    }
    out
}

#[test]
fn a_run_in_the_layout_no_release_wrote_is_refused() {
    let snapshot = include_bytes!("fixtures/snapshot_with_run_at_1245d83d.msgpack");
    let read = rmp_serde::from_slice::<EngineCheckpoint>(snapshot).map(|_| ());
    let err = read.unwrap_err().to_string();
    assert!(err.ends_with("expected a boolean"), "{err}");
    if CheckpointFormat::active() == CheckpointFormat::Json {
        eprintln!("restore skipped: not a binary-codec build");
        return;
    }
    let mut refused = Program::compile(PROGRAM).unwrap();
    let err = refused.restore(snapshot).unwrap_err().to_string();
    assert!(
        err.starts_with("snapshot: Serialization error: invalid type: integer")
            && err.ends_with("expected a boolean"),
        "{err}"
    );
    // Fed the events, it gives what a program never given the snapshot
    // gives: one pair. The run that the snapshot held would have taken the
    // first B, and given another.
    let events = [b(1), a(3), b(4)];
    let mut never_given = Program::compile(PROGRAM).unwrap();
    let expected = payloads(&mut never_given, &events);
    assert_eq!(expected.len(), 1, "{expected:?}");
    assert!(expected[0].contains(r#""timestamp":"2026-11-29T10:00:04Z""#));
    assert_eq!(payloads(&mut refused, &events), expected);
    assert_eq!(
        format!("{:?}", refused.losses()),
        format!("{:?}", never_given.losses())
    );
}
