//! `each` before a step, `A -> each B`: every B that follows continues the match, by
//! itself, where `A -> B` goes on with the first.
//!
//! Each program here is fed one event at a time, restarted from its snapshot after every
//! event, and in batches: the results are the same.

mod common;

use common::{check_refused, results, warnings};
use serde_json::json;
use varpulis_engine::Program;

/// The word is refused where it says nothing, or where another word says otherwise (E095),
/// and what the hint says to write loads.
#[test]
fn each_is_refused_where_a_step_takes_no_event_after_another() {
    let named = |pattern: &str| {
        format!("pattern P = {pattern} within 5s\n\nstream S = P\n    .emit(x: a.x)\n")
    };
    let written = |steps: &str| {
        format!("stream S = A as a\n    {steps}\n    .within(5s)\n    .emit(x: a.x)\n")
    };
    let first = "`each` before the first event: every one starts a match already";
    let after = "remove it, or write it before a step that follows another: in `A -> each B`, \
                 every B that follows continues the match";
    for (program, place, says) in [
        (named("each A as a -> B"), "1:1", [first, after]),
        (named("(each A as a -> C) or B"), "1:1", [first, after]),
        (
            named("A as a -> each NOT B -> C"),
            "1:1",
            [
                "`each` on `NOT B`",
                "an absence takes no event: remove `each`, or write it before the step after the \
                 absence (`A -> NOT B -> each C`)",
            ],
        ),
        (
            named("A as a -> each all B"),
            "1:1",
            [
                "`each` and `all` on `B`",
                "keep one: with `each B` the match goes on from each `B` by itself, and `all B` \
                 is a closure, which holds those that it took",
            ],
        ),
        (
            named("A as a -> each B.increasing(x)"),
            "1:1",
            [
                "`each` on a trend of `B`",
                "a trend holds its events in one match: remove `each`",
            ],
        ),
        (
            named("A as a -> (each B or C) -> D"),
            "1:1",
            [
                "`each B` starts an alternative of an `or`",
                "an `or` is over once an event has taken one of its alternatives: remove `each`, \
                 or write a stream for each alternative (`A -> each B`)",
            ],
        ),
        (
            named("A as a -> B and each C"),
            "1:1",
            [
                "`each C` inside an `and`",
                "an `and` takes one event for each of its operands, in any order: remove `each`",
            ],
        ),
        (
            written("-> all each B"),
            "2:5",
            ["`each` and `all` on `B`", "keep one: with `each B`"],
        ),
        (
            written("-> each B.decreasing(x)"),
            "2:5",
            ["`each` on a trend of `B`", "remove `each`"],
        ),
        (
            written("-> B\n    .not(each C)"),
            "3:5",
            [
                "`.not(each C)`",
                "a `.not()` cancels a match at the first event that it names: remove `each`",
            ],
        ),
        (
            written("-> each B\n    .strict()"),
            "3:5",
            [
                "`.strict()` on a sequence with `each B`",
                "under `.strict()` each step takes the event right after the one before it: \
                 remove one of the two",
            ],
        ),
        (
            written("-> C -> each B\n    .stnm()"),
            "3:5",
            [
                "`.stnm()` on a sequence with `each B`",
                "under `.stnm()` each event has one place in one match: remove one of the two",
            ],
        ),
        (
            named("A as a -> each B").replace("S = P\n", "S = P\n    .stnm()\n"),
            "4:5",
            [
                "`.stnm()` on a sequence with `each B`",
                "remove one of the two",
            ],
        ),
    ] {
        check_refused(&program, place, "E095", &says);
    }
    for program in [
        named("A as a -> each B"),
        named("A as a -> NOT B -> each C"),
        named("A as a -> ((C -> each B) or D) -> each A"),
        named("(A as a or B) -> each C"),
        named("(A as a and B) -> each C"),
        named("A as a -> all B -> each C"),
        written("-> each B -> all C as c -> each D"),
        written("-> each B\n    .stam()\n    .longest()"),
        written("-> each B\n    .latest()\n    .not(C)"),
    ] {
        Program::check(&program).unwrap_or_else(|e| panic!("{program}\n{e}"));
    }
}

/// Nothing but the `within` ends a start that waits for each: without one, the load says
/// that every start is kept.
#[test]
fn a_start_that_waits_for_each_is_kept_until_its_end() {
    let said = |program: &str| warnings(program).concat();
    let kept = "a start waits for each `B` that comes, and is kept, and once the engine holds as \
                many as it may, it drops each new start";
    for program in [
        "stream S = A as a -> each B as b\n    .emit(x: a.x)\n",
        "stream S = A as a -> each B as b -> C\n    .emit(x: a.x)\n",
        "pattern P = A as a -> each B as b\n\nstream S = P\n    .emit(x: a.x)\n",
    ] {
        let warned = said(program);
        assert!(warned.contains("W045") && warned.contains(kept), "{warned}");
    }
    let bounded = "stream S = A as a -> each B as b\n    .within(5m)\n    .emit(x: a.x)\n";
    assert!(!said(bounded).contains("W045"), "{bounded}");
}

/// An event type called `each` is one everywhere that a type can stand, and matches.
#[test]
fn a_type_called_each_matches() {
    let events = [
        ("each", r#""x": 1, "k": "a""#),
        ("B", r#""x": 2, "k": "a""#),
        ("each", r#""x": 3, "k": "a""#),
        ("each", r#""x": 4, "k": "a""#),
    ];
    let event = "event each:\n    x: int\n    k: str\n\nevent B:\n    x: int\n    k: str\n\n";
    for (program, expected) in [
        (
            "stream S = each\n    .emit(x: x)\n",
            vec![json!({"x": 1}), json!({"x": 3}), json!({"x": 4})],
        ),
        (
            "stream S = each as e\n    .where(e.x > 1)\n    .emit(x: e.x)\n",
            vec![json!({"x": 3}), json!({"x": 4})],
        ),
        (
            "stream S = each where x > 3 as e\n    .emit(x: e.x)\n",
            vec![json!({"x": 4})],
        ),
        // The first that follows, as for any other type.
        (
            "stream S = B as b -> each\n    .within(5m)\n    .emit(x: b.x)\n",
            vec![json!({"x": 2})],
        ),
        (
            "stream S = B as b -> each as each\n    .within(5m)\n    .emit(x: each.x)\n",
            vec![json!({"x": 3})],
        ),
        (
            "stream S = B as b -> each where x > 3 as e\n    .within(5m)\n    .emit(x: e.x)\n",
            vec![json!({"x": 4})],
        ),
        (
            "stream S = B as b -> all each as e\n    .within(5m)\n    .emit(x: e.x)\n",
            vec![json!({"x": 3}), json!({"x": 4})],
        ),
        (
            "stream S = each as e -> B as b\n    .not(each)\n    .within(5m)\n    .emit(x: e.x)\n",
            vec![json!({"x": 1})],
        ),
        (
            "pattern P = B as b -> each as e within 5m partition by k\n\nstream S = P\n    \
             .emit(x: e.x)\n",
            vec![json!({"x": 3})],
        ),
        (
            "pattern P = (each as e and B as b) within 5m\n\nstream S = P\n    .emit(x: e.x)\n",
            vec![json!({"x": 1}), json!({"x": 3})],
        ),
        (
            "pattern P = each as e -> NOT each -> B within 1m\n\nstream S = P\n    .emit(x: e.x)\n",
            vec![json!({"x": 1})],
        ),
    ] {
        let program = format!("{event}{program}");
        assert_eq!(results(&program, &events), expected, "{program}");
    }
}
