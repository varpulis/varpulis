//! A snapshot holding a list or a map nested past 64 levels is refused,
//! whichever version wrote it, and the program is left as it was.
//!
//! `fixtures/snapshot_with_match_maps_at_e5e06031.msgpack` was written in
//! MessagePack by `Program::snapshot` at e5e06031, from [`PROGRAM`], after
//! the first two of [`events`]. The window of `W` holds a match whose maps
//! `_first_a`, `_last_a`, `_first_b` and `_last_b` each hold the field
//! `deep`, a list 64 levels deep: each map nests 65 levels.
//!
//! Run with `--features varpulis-runtime/binary-codec`; a build that writes
//! JSON skips it.

use chrono::{TimeZone, Utc};
use varpulis_engine::{Event, Program};
use varpulis_runtime::codec::CheckpointFormat;

const PROGRAM: &str = "
event D:
    k: str
    seq: int

fn nest(n: int) -> any:
    var x = []
    for i in 0..n:
        x := [x]
    return x

stream E = D
    .emit(k: k, seq: seq, deep: nest(63))

pattern Twice =
    E as a
    -> E where seq > a.seq as b
    within 1h

stream W = Twice
    .window(3)
    .aggregate(n: count())
    .emit(n: n)
";

/// Five events, one a second.
fn events() -> Vec<Event> {
    (1..=5)
        .map(|i| {
            Event::new_at("D", Utc.with_ymd_and_hms(2026, 11, 29, 10, 0, i).unwrap())
                .with_field("k", "x")
                .with_field("seq", i64::from(i))
        })
        .collect()
}

/// The payloads `program` emits over `events`, then at the end of input.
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
fn a_snapshot_whose_match_maps_nest_65_levels_is_refused_and_leaves_the_program_as_it_was() {
    if CheckpointFormat::active() == CheckpointFormat::Json {
        eprintln!("skipped: not a binary-codec build");
        return;
    }
    let snapshot = include_bytes!("fixtures/snapshot_with_match_maps_at_e5e06031.msgpack");
    let events = events();
    let mut refused = Program::compile(PROGRAM).unwrap_or_else(|e| panic!("{e}"));
    let err = refused.restore(snapshot).unwrap_err();
    assert_eq!(
        err.to_string(),
        "snapshot: Serialization error: a list or a map nested deeper than 64 levels"
    );
    // Fed the five events, it gives what a program never given the
    // snapshot gives, and counts what that one counts.
    let mut never_given = Program::compile(PROGRAM).unwrap();
    let expected = payloads(&mut never_given, &events);
    assert!(
        expected.iter().any(|p| p.contains(r#""n":"#)),
        "{expected:?}"
    );
    assert_eq!(payloads(&mut refused, &events), expected);
    assert_eq!(refused.losses(), never_given.losses());
}
