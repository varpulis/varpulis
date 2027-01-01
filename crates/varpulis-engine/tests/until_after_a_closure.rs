//! `until C` after a closure, `A -> all B until C`: the closure takes no B from the first C
//! past the step before it. What a program that writes it gives, and what its streams read.

mod common;

use common::steps::{given, TYPES};
use common::{results, warnings, Events};

fn stream(steps: &str, ops: &str, emit: &str) -> String {
    format!("stream S = {steps}\n{ops}    .emit({emit})\n")
}

fn pattern(steps: &str, ops: &str, emit: &str) -> String {
    format!("pattern P = {steps}\n\nstream S = P\n{ops}    .emit({emit})\n")
}

/// The events of the closure `b`, and the A and the D around it.
const ALL: &str = "a: a.x, b: collect(b.x), d: d.x";

/// In a stream and in a named pattern, one event at a time, restarted after each and in
/// batches: the closure ends at the first C, which is not in the match, whether it follows a
/// step or starts the pattern.
#[test]
fn a_closure_ends_at_the_first_event_that_it_names() {
    for (steps, emit, text, expected) in [
        (
            "A as a -> all B as b until C -> D as d",
            ALL,
            "A1 B1 B2 C1 B3 D1",
            &["a1 b[1,2] d1 @6"][..],
        ),
        // The C before the first B ends the run.
        (
            "A as a -> all B as b until C -> D as d",
            ALL,
            "A1 C1 B1 D1 A2 B2 D2",
            &["a2 b[2] d2 @7"],
        ),
        (
            "all B as b until C -> D as d",
            "b: collect(b.x), d: d.x",
            "C1 B1 B2 C2 B3 D1",
            &["b[1,2] d1 @6", "b[2] d1 @6", "b[3] d1 @6"],
        ),
        // Its condition reads its own event, the steps before and the last event taken.
        (
            "A as a -> all B as b until C where x > a.x -> D as d",
            ALL,
            "A2 B1 C1 B2 C3 B3 D1",
            &["a2 b[1,2] d1 @7"],
        ),
        (
            "all B as b until C where x > b.x -> D as d",
            "b: collect(b.x), d: d.x",
            "B5 C3 B6 C7 B8 D1",
            &["b[5,6] d1 @6", "b[6] d1 @6", "b[8] d1 @6"],
        ),
        // The step after the closure can take the event that ends it.
        (
            "A as a -> all B as b until C -> C as d",
            ALL,
            "A1 B1 B2 C1 B3 C2",
            &["a1 b[1,2] d1 @4"],
        ),
    ] {
        let bounded = format!("{steps} within 1m");
        for program in [
            stream(steps, "    .within(1m)\n    .longest()\n", emit),
            pattern(&bounded, "    .longest()\n", emit),
        ] {
            let mut given = given(&program, text);
            given.sort();
            assert_eq!(given, expected, "{program}{text}");
        }
    }
}

/// A D that waits for the A that its condition reads leaves the closure open, which the C then
/// ends: the D goes on waiting, and the closure takes no more. So does a D that is the event that
/// ends it, as it begins to wait. The last event of the closure is the last that it took, also
/// where the condition of the stream gives no match for that one, which it took beside the D or
/// before.
#[test]
fn a_closure_ends_beside_an_and_too() {
    let and = "(A as e and D where k == e.k as d)";
    let all = "b: collect(b.x), d: d.x, e: e.x";
    for (end, ops, emit, text, expected) in [
        (
            "C",
            "longest()",
            all,
            "A1 B1 D1v B2 C1 B3 D2 A2",
            &["b[1,2] d2 e2 @8"][..],
        ),
        (
            "D",
            "longest()",
            all,
            "A1 B1 D1v B2 D2 A2",
            &["b[1] d2 e2 @6"],
        ),
        (
            "C where k == b.k",
            "where(b.x > 5)",
            "b: b.x, d: d.x",
            "A1 B6 D1v B2w C1 B7w B3v C2w C3v B8 D2 A2",
            &["b6 d2 @12", "b7 d2 @12"],
        ),
        (
            "C where k == b.k",
            "where(b.x > 5)",
            "b: b.x, d: d.x",
            "A1 B6 B2w D1v C1 B7w C2w B8 D2 A2",
            &["b6 d2 @10", "b7 d2 @10"],
        ),
    ] {
        let steps = format!("A as a -> all B as b until {end} -> {and} within 1m");
        let program = pattern(&steps, &format!("    .{ops}\n"), emit);
        assert_eq!(given(&program, text), expected, "{program}{text}");
    }
}

/// A pattern that ends with the closure loads without a bound in time: under `.longest()` and
/// `.subsets()` it gives its match at the C, and under `.each()` one at each B up to it.
#[test]
fn a_closure_that_ends_the_pattern_needs_no_bound_in_time() {
    let text = "A1 B1 B2 C1 B3 C2";
    let (after, alone) = ("A as a -> all B as b until C", "all B as b until C");
    let emit = "b: collect(b.x)";
    for (steps, mode, expected) in [
        (after, "longest", &["b[1,2] @4"][..]),
        (after, "each", &["b[1,2] @3", "b[1] @2"]),
        (after, "subsets", &["b[1,2] @4", "b[1] @4", "b[2] @4"]),
        // A closure alone is one run, and the next one begins past its end.
        (alone, "longest", &["b[1,2] @4", "b[3] @6"]),
    ] {
        let mode = format!("    .{mode}()\n");
        let mut programs = vec![pattern(steps, &mode, emit)];
        if steps == after {
            programs.push(stream(steps, &mode, emit));
        }
        for program in programs {
            let mut given = given(&program, text);
            given.sort();
            assert_eq!(given, expected, "{program}{text}");
            // It is warned of once: nothing else bounds the start.
            let kept = warnings(&format!("{TYPES}{program}"));
            let kept = kept.iter().filter(|w| w.contains("[W045]")).count();
            assert_eq!(kept, 1, "{program}");
        }
    }
}

/// The event that ends a closure is read through whatever gives it: a stream that filters or
/// that gives other fields, a merge, a type that a stream emits. With a key, it ends the
/// closures of its own.
#[test]
fn what_ends_a_closure_can_be_a_stream() {
    let high = "stream High = C\n    .where(x > 5)\n\n";
    let keys = "stream High = C\n    .where(x > 5)\n    .select(y: x, k)\n\n";
    let either =
        "stream High = merge(stream One = C .where(x > 5), stream Two = A .where(x > 8))\n\n";
    let named = "event Stop:\n    x: int\n\nstream Stops = C\n    .where(x > 5)\n    \
                 .emit as Stop (x: x)\n\n";
    for (before, end, text) in [
        (high, "High", "B1 C1 B2 C7 B3 D1"),
        (keys, "High where y > 6", "B1 C6 B2 C7 B3 D1"),
        (either, "High", "B1 A2 B2 A9 B3 D1"),
        (named, "Stop", "B1 C1 B2 C7 B3 D1"),
    ] {
        let first = format!("all B as b until {end} -> D as d");
        let after = format!("B as a -> all B as b until {end} -> D as d");
        for (steps, expected) in [
            (first, &["b[1,2] d1 @6", "b[2] d1 @6", "b[3] d1 @6"][..]),
            (after, &["b[2] d1 @6"]),
        ] {
            let emit = "b: collect(b.x), d: d.x";
            let bounded = format!("{steps} within 1m");
            for program in [
                stream(&steps, "    .within(1m)\n    .longest()\n", emit),
                pattern(&bounded, "    .longest()\n", emit),
            ] {
                let program = format!("{before}{program}");
                let mut given = given(&program, text);
                given.retain(|line| line.starts_with('b'));
                given.sort();
                assert_eq!(given, expected, "{program}{text}");
            }
        }
    }
    // By the key of each event: the C of `v` ends no closure of `u`.
    for steps in [
        "all B as b until C -> D as d",
        "A as a -> all B as b until C -> D as d",
    ] {
        let ops = "    .partition_by(k)\n    .within(1m)\n    .longest()\n";
        let program = stream(steps, ops, "b: collect(b.x), d: d.x");
        let mut given = given(&program, "A1 B1 C1v B2 C2 B3 D1");
        given.retain(|line| line.starts_with("b[1"));
        assert_eq!(given, ["b[1,2] d1 @7"], "{program}");
    }
}

/// A type, an alias and a field called `until` are what they were, beside the word too.
#[test]
fn a_type_an_alias_or_a_field_called_until_is_one() {
    let types = "event until:\n    until: int\n\n";
    let events: Events<'_> = &[
        ("A", r#""x": 1, "k": "u""#),
        ("until", r#""until": 2"#),
        ("until", r#""until": 9"#),
        ("until", r#""until": 3"#),
        ("D", r#""x": 4, "k": "u""#),
    ];
    for (steps, emit, expected) in [
        (
            "A as a -> all until as until -> D as d",
            "n: count(until)",
            &[3][..],
        ),
        (
            "A as a -> until as b -> D where x > b.until as d",
            "n: b.until",
            &[2],
        ),
        (
            "A as until -> all until as b until until where until > 5 -> D as d",
            "n: count(b)",
            &[1],
        ),
        // The one that ends a closure begins one, as each `until` does here.
        (
            "all until as b until until where until > b.until -> D as d",
            "n: count(b)",
            &[1, 1, 2],
        ),
    ] {
        let bounded = format!("{steps} within 1m");
        for program in [
            stream(steps, "    .within(1m)\n    .longest()\n", emit),
            pattern(&bounded, "    .longest()\n", emit),
        ] {
            let program = format!("{TYPES}{types}{program}");
            let given = results(&program, events).into_iter();
            let mut given: Vec<_> = given.map(|m| m["n"].as_i64().unwrap()).collect();
            given.sort_unstable();
            assert_eq!(given, expected, "{program}");
        }
    }
}
