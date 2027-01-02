//! A trend followed by a step that a copy of its run takes: `each`, or an alternative of an
//! `or` that needs more events. The run stays in its trend, and for the trend that event is
//! one that it does not take, as any other: it begins no other trend in a group that has one,
//! begins one in a group that has none, and becomes the base of a trend that has no first
//! point yet.
//!
//! Each program here is fed one event at a time, restarted from its snapshot after every
//! event, and in batches: the results are the same.

mod common;

use common::steps::{given, lines, shown, TYPES};
use varpulis_engine::Program;
use varpulis_runtime::StreamingEventReader;

#[test]
fn what_a_copy_of_the_run_takes_is_not_in_the_trend() {
    let program = |pattern: &str, emit: &str| {
        format!("pattern P = {pattern} within 1m\n\nstream S = P\n    .emit({emit})\n")
    };
    // `k` makes the groups; `b` is the last point of the trend, and `n` counts them.
    let keyed = |after: &str| {
        let pattern = format!("A as a -> all B.increasing(x) where k == a.k as b -> {after}");
        program(&pattern, "a: a.x, b: b.x, n: count(b), c: c.x ?? e.x")
    };
    // A pattern that starts with its trend, whose first event is the base.
    let first = |after: &str| {
        let pattern = format!("all A.increasing(x) as b -> {after}");
        program(&pattern, "b: b.x, n: count(b), c: c.x ?? e.x")
    };
    let sequence = "((A as c -> D) or C as e)";
    let both = "((A as c and D) or C as e)";
    let waits = "((D as d and A where x > d.x as c) or C as e)";
    let ended_by_a = "((D -> A as c) or C as e)";
    let each = program(
        "A as a -> all B.increasing(x) where k == a.k as b -> each A as c",
        "a: a.x, b: b.x, n: count(b), c: c.x",
    );
    let each_first = program(
        "all A.increasing(x) as b -> each A as c",
        "b: b.x, n: count(b), c: c.x",
    );
    for (program, text, expected) in [
        // An A of the group begins no other trend while this one lasts.
        (
            each.clone(),
            "A1 B2 A3 B4 A5",
            &["a1 b2 c3 n1 @3", "a1 b4 c5 n2 @5"][..],
        ),
        (keyed(sequence), "A1 B2 A3 B4 C5", &["a1 b4 c5 n2 @5"]),
        (keyed(both), "A1 B2 A3 B4 C5", &["a1 b4 c5 n2 @5"]),
        // Nor one that an `and` holds until it has read the event that it is compared with.
        (keyed(waits), "A1 B2 A3 B4 C5", &["a1 b4 c5 n2 @5"]),
        // Nor one that comes late, and that the run hides.
        (
            keyed("((D -> D as c) or C as e)"),
            "A1 B2 D3 B4@5 A9@4 B10@6 C7@7",
            &["a1 b10 c7 n3 @7"],
        ),
        // One of another group begins its own.
        (
            each.clone(),
            "A1 B2 A3v B4v A5",
            &["a1 b2 c3 n1 @3", "a1 b2 c5 n1 @5", "a3 b4 c5 n1 @5"],
        ),
        (
            keyed(sequence),
            "A1 B2 A3v B4v C5",
            &["a1 b2 c5 n1 @5", "a3 b4 c5 n1 @5"],
        ),
        (
            keyed(both),
            "A1 B2 A3v B4v C5",
            &["a1 b2 c5 n1 @5", "a3 b4 c5 n1 @5"],
        ),
        // Or is the base of that group's trend, which had no first point yet.
        (
            each,
            "A3v A1 B2 A4v B5v A6",
            &["a1 b2 c4 n1 @4", "a1 b2 c6 n1 @6", "a4 b5 c6 n1 @6"],
        ),
        // The A that completes the match ends the trend, and begins the next.
        (
            keyed(ended_by_a),
            "A1 B2 D3 A4 B5 D6 A7",
            &["a1 b2 c4 n1 @4", "a4 b5 c7 n1 @7"],
        ),
        (
            keyed(both),
            "A1 B2 D3 A4 B5 D6 A7",
            &["a1 b2 c4 n1 @4", "a4 b5 c7 n1 @7"],
        ),
        // The 3 is below the 5 that the trend would rise from: it takes its place, also where
        // a copy of the run has it for the next step.
        (
            each_first,
            "A5 A3 A4 A2 A6",
            &["b5 c3 n1 @2", "b4 c2 n2 @4"],
        ),
        (first(sequence), "A5 A3 A4 A6 C7", &["b6 c7 n3 @5"]),
        (first(waits), "A5 A3 A4 A6 C7", &["b6 c7 n3 @5"]),
    ] {
        assert_eq!(given(&program, text), expected, "{program}{text}");
    }
}

/// With room for one open run, the copy takes the place of its run, which leaves its trend, and
/// its group: an A that begins the next trend there finds no room, and counts as the first does.
#[test]
fn at_the_bound_a_run_whose_copy_takes_its_place_leaves_its_group() {
    for after in ["each A as c -> D as d", "((A as c -> D as d) or C as e)"] {
        let vpl = format!(
            "{TYPES}pattern P = A as a -> all B.increasing(x) as b -> {after} within 1m\n\n\
             stream S = P\n    .longest()\n    .emit(a: a.x, b: b.x, c: c.x)\n"
        );
        let mut program = Program::compile(&vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
        program.set_max_runs(1);
        let given: Vec<String> = StreamingEventReader::new(lines("A1 B2 A3 B4 D5").as_bytes())
            .flat_map(|event| shown(&program.feed(event.unwrap()).unwrap()))
            .collect();
        assert_eq!(given, ["a1 b2 c3 @5"], "{vpl}");
        assert_eq!(program.losses().runs_dropped, 2, "{vpl}");
    }
}
