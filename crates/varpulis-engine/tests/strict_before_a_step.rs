//! `strict` before a step, `A -> strict B`: the event that comes right after the one that A
//! took, among those that the pattern reads, is the step's, or the match is over. It goes with
//! a closure too, before its `all`, after it, or both.

mod common;

use common::steps::{given, TYPES};
use common::{check_refused, refused, results, warnings};
use serde_json::json;
use varpulis_engine::Program;

fn named(pattern: &str) -> String {
    format!("pattern P = {pattern} within 5s\n\nstream S = P\n    .emit(x: a.x)\n")
}

fn written(steps: &str) -> String {
    format!("stream S = A as a\n    {steps}\n    .within(5s)\n    .emit(x: a.x)\n")
}

/// In a stream and in a named pattern, one event at a time, restarted after each and in
/// batches: the event right after is the step's, among those of the types that the pattern
/// names and of the match's own key, or the match is over.
#[test]
fn the_event_right_after_continues_the_match_or_ends_it() {
    let stream = |steps: &str, ops: &str, emit: &str| {
        format!("stream S = {steps}\n    .within(1m)\n{ops}    .emit({emit})\n")
    };
    let pattern = |steps: &str, emit: &str| {
        format!("pattern P = {steps} within 1m\n\nstream S = P\n    .emit({emit})\n")
    };
    let two = "a: a.x, b: b.x";
    let three = "a: a.x, b: b.x, c: c.x";
    for (program, text, expected) in [
        // C is of a type that nothing here names.
        (
            stream("A as a -> strict B as b", "", two),
            "A1 C1 B1 A2 A3 B2 B3",
            &["a1 b1 @3", "a3 b2 @6"][..],
        ),
        (
            pattern("A as a -> strict B as b", two),
            "A1 C1 B1 A2 A3 B2 B3",
            &["a1 b1 @3", "a3 b2 @6"],
        ),
        (
            stream("A as a -> strict B where x > 1 as b", "", two),
            "A1 B1 B2 A2 B3",
            &["a2 b3 @5"],
        ),
        (
            stream("A as a -> B as b -> strict C as c", "", three),
            "A1 B1 A2 C1 B2 C2",
            &["a2 b2 c2 @6"],
        ),
        // A key keeps the matches apart, and a condition does not.
        (
            stream("A as a -> strict B as b", "    .partition_by(k)\n", two),
            "A1 B1v B2",
            &["a1 b2 @3"],
        ),
        (
            stream("A as a -> strict B where k == a.k as b", "", two),
            "A1 B1v B2",
            &[],
        ),
        (
            pattern("A as a -> NOT D -> strict C as c", "a: a.x, c: c.x"),
            "A1 C1 A2 D1 C2 A3 B1 C3",
            &["a1 c1 @2", "a3 c3 @8"],
        ),
    ] {
        assert_eq!(given(&program, text), expected, "{program}{text}");
    }
}

/// The word is refused where no step takes an event after another, beside another word on one
/// step, and where a mode says it already (E095). Before the `all` of a closure it is refused
/// where it is before a step; after it, where the closure is a trend, or has `each`.
#[test]
fn strict_is_refused_where_a_step_takes_no_event_after_another() {
    let first = [
        "`strict` before the first event, which comes after none",
        "remove it, or write it before a step that follows another: in `A -> strict B`, the event \
         right after A is a B, or the match is over",
    ];
    let both = [
        "`each` and `strict` on `B`",
        "keep one: `each B` takes every `B` that follows, and `strict B` the one event that comes \
         right after",
    ];
    let mode = [
        "`.strict()` on a sequence with `strict B`",
        "under `.strict()` each step takes the event right after the one before it: remove one \
         of the two",
    ];
    let closure_first = [
        first[0],
        "remove it, or write it after `all`: in `all strict B`, each B past the first comes right \
         after the one before it",
    ];
    let with_each = [
        "`each` and `all` on `B`",
        "keep one: with `each B` the match goes on from each `B` by itself, and `all B` is a \
         closure, which holds those that it took",
    ];
    let trend = [
        "`strict` on a trend of `B`",
        "a trend ends at the first event of its group that does not continue it: remove `strict`",
    ];
    let trend_before = [
        trend[0],
        "a trend that does not end the pattern skips the events that do not continue it: remove \
         `strict`, or write `.strict()` for the whole sequence",
    ];
    let under_strict = |closure| [closure, mode[1]];
    for (program, place, says) in [
        (named("strict A as a -> B"), "1:1", first),
        (named("(strict A as a -> C) or B"), "1:1", first),
        (named("strict all A as a -> B"), "1:1", closure_first),
        (named("strict all strict A as a -> B"), "1:1", closure_first),
        (
            named("A as a -> strict NOT B -> C"),
            "1:1",
            [
                "`strict` on `NOT B`",
                "an absence takes no event: remove `strict`, or write it before the step after \
                 the absence (`A -> NOT B -> strict C`)",
            ],
        ),
        (
            named("A as a -> NOT strict B -> C"),
            "1:1",
            ["`strict` on `NOT B`", "an absence takes no event"],
        ),
        (named("A as a -> each all strict B"), "1:1", with_each),
        (named("A as a -> strict all each B -> C"), "1:1", with_each),
        (named("A as a -> strict B.increasing(x)"), "1:1", trend),
        (named("A as a -> all strict B.increasing(x)"), "1:1", trend),
        // One by its condition, which reads the event that the closure took before.
        (
            named("A as a -> all strict B where x > b.x as b"),
            "1:1",
            trend,
        ),
        (
            named("A as a -> strict all B where x > b.x as b"),
            "1:1",
            trend,
        ),
        (
            named("A as a -> (strict B or C) -> D"),
            "1:1",
            [
                "`strict B` starts an alternative of an `or`",
                "an `or` waits for any of its alternatives: remove `strict`, or write one pattern \
                 for each, with the types of the others in a `NOT` \
                 (`pattern P = A -> NOT C -> strict B`)",
            ],
        ),
        (
            named("A as a -> (B or strict C) -> D"),
            "1:1",
            [
                "`strict C` starts an alternative of an `or`",
                "(`pattern P = A -> NOT B -> strict C`)",
            ],
        ),
        (
            named("A as a -> (C or (strict B -> D))"),
            "1:1",
            [
                "`strict B` starts an alternative of an `or`",
                "remove `strict`",
            ],
        ),
        (
            named("A as a -> (strict all B or C) -> D"),
            "1:1",
            [
                "`strict all B` starts an alternative of an `or`",
                "an `or` waits for any of its alternatives: remove `strict`",
            ],
        ),
        (
            named("A as a -> B and strict all strict C"),
            "1:1",
            [
                "`strict all strict C` inside an `and`",
                "in any order: remove `strict`",
            ],
        ),
        (
            named("A as a -> B and strict C"),
            "1:1",
            [
                "`strict C` inside an `and`",
                "an `and` takes one event for each of its operands, in any order: remove `strict`",
            ],
        ),
        (named("A as a -> each strict B"), "1:1", both),
        (named("A as a -> strict each B"), "1:1", both),
        (written("-> each strict B"), "2:5", both),
        (written("-> strict each B -> C"), "2:5", both),
        (written("-> each strict all strict B"), "2:5", with_each),
        (written("-> strict B.decreasing(x)"), "2:5", trend),
        (written("-> all strict B where x > b.x as b"), "2:5", trend),
        (
            written("-> all strict B where x > b.x as b -> C"),
            "2:5",
            trend_before,
        ),
        (named("A as a -> strict B.increasing(x) as b"), "1:1", trend),
        (
            named("A as a -> strict B.increasing(x) as b -> C"),
            "1:1",
            trend_before,
        ),
        (
            named("A as a -> all strict B.increasing(x) as b -> NOT C"),
            "1:1",
            trend_before,
        ),
        (
            written("-> B\n    .not(strict C)"),
            "3:5",
            [
                "`.not(strict C)`",
                "a `.not()` cancels a match at the first event that it names: remove `strict`",
            ],
        ),
        (written("-> strict B\n    .strict()"), "3:5", mode),
        (written("-> C -> strict B\n    .strict()"), "3:5", mode),
        (
            written("-> strict all B\n    .strict()"),
            "3:5",
            under_strict("`.strict()` on a sequence with `strict all B`"),
        ),
        (
            written("-> all strict B -> C\n    .strict()"),
            "3:5",
            under_strict("`.strict()` on a sequence with `all strict B`"),
        ),
        (
            written("-> B\n    .strict()").replace("= A", "= all strict A"),
            "3:5",
            under_strict("`.strict()` on a sequence with `all strict A`"),
        ),
        (
            named("A as a -> strict B").replace("S = P\n", "S = P\n    .strict()\n"),
            "4:5",
            mode,
        ),
    ] {
        check_refused(&program, place, "E095", &says);
    }
    // Two words that a step does not go with: each is refused, and says why.
    let two = refused(&written("-> each strict B.increasing(x)"));
    for says in ["`each` on a trend of `B`", "`strict` on a trend of `B`"] {
        assert!(two.contains(says), "{two}");
    }
    // An operand and an alternative take one event: a closure is refused there (E035), and what
    // `strict` says after its `all` is not.
    for pattern in [
        "A as a -> (all strict B or C)",
        "A as a -> all strict B and C",
    ] {
        let error = refused(&named(pattern));
        let one = error.contains("error[E035] `all strict B` inside `and` / `or`");
        assert!(one && !error.contains("E095"), "{error}");
    }
    // Nor does an alternative start with an absence, as after any other step: a run whose
    // closure is over never waits at one with another step beside it.
    let error = refused(&named("A as a -> all strict B -> ((NOT D -> C) or E)"));
    let one = error.contains("error[E035] `NOT D` inside `and` / `or`");
    assert!(one, "{error}");
    // What the parser refuses: a group, a second word, an absence among a stream's steps, the
    // steps of `sequence(…)`.
    let group = [
        "`strict` stands before one event, not before a group",
        "write it before an event: `A -> strict B -> C` for a sequence, and one pattern for each \
         event of an `or`, `A -> NOT C -> strict B` and `A -> NOT B -> strict C`",
    ];
    let twice = [
        "`strict` is written once before a step",
        "remove one: in `A -> strict B`, the event right after A is a B, or the match is over",
    ];
    for (program, line, column, [message, hint]) in [
        (named("A as a -> strict (B or C)"), 1, 23, group),
        (written("-> strict (B -> C)"), 2, 8, group),
        (named("A as a -> strict strict B"), 1, 30, twice),
        (named("A as a -> strict all strict strict B"), 1, 41, twice),
        (written("-> strict strict B"), 2, 15, twice),
        (
            written("-> strict NOT B -> C"),
            2,
            8,
            [
                "`strict` on `NOT B`",
                "remove `strict`: `.not(B)` after the steps watches the whole match, and a named \
                 pattern watches one gap (`pattern P = A -> NOT B -> C`)",
            ],
        ),
        (
            "stream S = sequence(a: A, b: strict B)\n    .emit(x: a.x)\n".to_string(),
            1,
            30,
            [
                "`strict` is not read in `sequence(…)`",
                "write the steps with `->`: `A as a -> strict B as b`",
            ],
        ),
    ] {
        assert_eq!(
            refused(&program),
            format!("VPL does not parse: Line {line}, column {column}: {message}\n  hint: {hint}"),
            "{program}"
        );
    }
}

/// Where a step takes one event after another, the word goes with everything else.
#[test]
fn strict_goes_before_any_step_that_takes_an_event_after_another() {
    for program in [
        named("A as a -> strict B"),
        named("A as a -> strict B -> C -> strict D"),
        named("A as a -> NOT B -> strict C"),
        named("A as a -> strict B -> NOT C"),
        named("A as a -> ((C -> strict B) or D) -> strict A"),
        named("(A as a or B) -> strict C"),
        named("(A as a and B) -> strict C"),
        named("A as a -> all B -> strict C"),
        named("A as a -> all B -> NOT D -> strict C"),
        named("A as a -> each B -> strict C"),
        named("A as a -> strict B -> each C"),
        written("-> strict B -> all C as c -> strict D"),
        written("-> strict B\n    .stam()\n    .longest()"),
        written("-> all B -> strict C\n    .subsets()"),
        written("-> strict B\n    .latest()\n    .not(C)"),
        written("-> strict B -> A\n    .stnm()"),
        written("-> strict B -> C\n    .partition_by(k)"),
        // A closure: its first event, those past that one, or all.
        named("A as a -> strict all B"),
        named("A as a -> all strict B -> C"),
        named("A as a -> strict all strict B -> strict C"),
        named("all strict A as a"),
        named("all strict A as a -> B"),
        named("(A as a or B) -> strict all C"),
        named("(A as a and B) -> strict all strict C"),
        named("A as a -> all B -> strict all C -> D"),
        named("A as a -> each B -> strict all strict C"),
        named("A as a -> NOT B -> strict all strict C"),
        named("A as a -> all strict B -> NOT C"),
        named("A as a -> all strict B -> NOT D -> C"),
        named("A as a -> all strict B -> each C"),
        named("A as a -> all strict B -> (C or D)"),
        named("A as a -> all strict B -> C and D"),
        written("-> all strict B").replace("= A", "= all strict A"),
        written("-> all strict B where x > 1 as b -> C\n    .longest()"),
        written("-> strict all B where x > a.x as b\n    .each()\n    .latest()"),
        written("-> all strict B -> C\n    .subsets()\n    .not(D)"),
        written("-> all strict B -> A\n    .stnm()"),
        written("-> all strict B\n    .partition_by(k)"),
    ] {
        let program = format!("{TYPES}{program}");
        Program::check(&program).unwrap_or_else(|e| panic!("{program}\n{e}"));
    }
}

/// A match that waits at strict steps alone is over at the next event if it does not go on: it
/// is not kept for want of a `within`. One that waits elsewhere is.
#[test]
fn a_start_is_kept_where_a_step_is_not_strict() {
    let kept = |steps: &str| {
        let programs = [
            format!("stream S = A as a -> {steps}\n    .emit(x: a.x)\n"),
            format!("pattern P = A as a -> {steps}\n\nstream S = P\n    .emit(x: a.x)\n"),
        ];
        programs.map(|program| warnings(&program).concat().contains("W045"))
    };
    for (steps, is_kept) in [
        ("strict B", false),
        ("strict B -> strict C", false),
        ("strict B -> C", true),
        ("B -> strict C", true),
        ("all B -> strict C", true),
        ("each B -> strict C", true),
        ("strict all B -> strict C", false),
        ("strict all strict B -> strict C", false),
        ("strict all strict B -> C", true),
        // Its first event can come after any other.
        ("all strict B -> strict C", true),
    ] {
        assert_eq!(kept(steps), [is_kept; 2], "{steps}");
    }
    for (pattern, is_kept) in [
        ("A as a -> NOT B -> strict C", false),
        ("(A as a or B) -> strict C", false),
        ("((A as a -> strict B) or D) -> strict C", false),
        ("(A as a and B) -> strict C", true),
        ("A as a -> (B or C) -> strict D", true),
        ("A as a -> ((B -> strict C) or D)", true),
        ("all A as a -> strict B", true),
        ("all strict A as a -> strict B", true),
    ] {
        let program = format!("pattern P = {pattern}\n\nstream S = P\n    .emit(x: a.x)\n");
        let warned = warnings(&program).concat();
        assert_eq!(warned.contains("W045"), is_kept, "{pattern}: {warned}");
    }
}

/// An event type called `strict` is one everywhere that a type can stand, and matches; so is a
/// stream, and a field.
#[test]
fn a_type_called_strict_matches() {
    let events = [
        ("strict", r#""x": 1, "k": "a""#),
        ("B", r#""x": 2, "k": "a""#),
        ("strict", r#""x": 3, "k": "a""#),
        ("strict", r#""x": 4, "k": "a""#),
    ];
    let event = "event strict:\n    x: int\n    k: str\n\nevent B:\n    x: int\n    k: str\n\n";
    for (program, expected) in [
        (
            "stream S = strict\n    .emit(x: x)\n",
            vec![json!({"x": 1}), json!({"x": 3}), json!({"x": 4})],
        ),
        (
            "stream S = strict where x > 3 as e\n    .emit(strict: e.x)\n",
            vec![json!({"strict": 4})],
        ),
        (
            "stream S = B as b -> strict\n    .within(5m)\n    .emit(x: b.x)\n",
            vec![json!({"x": 2})],
        ),
        (
            "stream S = B as b -> strict as strict\n    .within(5m)\n    .emit(x: strict.x)\n",
            vec![json!({"x": 3})],
        ),
        // The second does not come right after: nothing has the word.
        (
            "stream S = B as b -> strict where x > 3 as e\n    .within(5m)\n    .emit(x: e.x)\n",
            vec![json!({"x": 4})],
        ),
        (
            "stream S = B as b -> all strict as e\n    .within(5m)\n    .emit(x: e.x)\n",
            vec![json!({"x": 3}), json!({"x": 4})],
        ),
        (
            "stream S = B as b -> each strict as e\n    .within(5m)\n    .emit(x: e.x)\n",
            vec![json!({"x": 3}), json!({"x": 4})],
        ),
        (
            "stream S = strict as e -> B as b\n    .not(strict)\n    .within(5m)\n    \
             .emit(x: e.x)\n",
            vec![json!({"x": 1})],
        ),
        (
            "pattern P = B as b -> strict as e within 5m partition by k\n\nstream S = P\n    \
             .emit(x: e.x)\n",
            vec![json!({"x": 3})],
        ),
        (
            "pattern P = (strict as e and B as b) within 5m\n\nstream S = P\n    .emit(x: e.x)\n",
            vec![json!({"x": 1}), json!({"x": 3})],
        ),
        (
            "pattern P = strict as e -> NOT strict -> B within 1m\n\nstream S = P\n    \
             .emit(x: e.x)\n",
            vec![json!({"x": 1})],
        ),
        // A field.
        (
            "stream T = B\n    .select(strict: x)\n\nstream S = T\n    .where(strict > 1)\n    \
             .emit(strict: strict)\n",
            vec![json!({"strict": 2})],
        ),
    ] {
        let program = format!("{event}{program}");
        assert_eq!(results(&program, &events), expected, "{program}");
    }
    // A stream of that name, read alone and by a step.
    let of_a_stream =
        "event B:\n    x: int\n    k: str\n\nstream strict = B\n    .where(x > 2)\n\n";
    let events = [2, 3, 4].map(|x| ("B", format!("\"x\": {x}")));
    let events: Vec<_> = events.iter().map(|(ty, fields)| (*ty, &**fields)).collect();
    for (program, expected) in [
        (
            "stream S = strict\n    .emit(x: x)\n",
            vec![json!({"x": 3}), json!({"x": 4})],
        ),
        (
            "stream S = B where x == 2 as b -> strict as s\n    .within(5m)\n    .emit(x: s.x)\n",
            vec![json!({"x": 3})],
        ),
    ] {
        let program = format!("{of_a_stream}{program}");
        assert_eq!(results(&program, &events), expected, "{program}");
    }
}
