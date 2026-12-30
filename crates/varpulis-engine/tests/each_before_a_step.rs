//! `each` before a step, `A -> each B`: every B that follows continues the match, by
//! itself, where `A -> B` goes on with the first.
//!
//! Each program here is fed one event at a time, restarted from its snapshot after every
//! event, and in batches: the results are the same.

mod common;

use common::{check_refused, refused, results, warnings};
use serde_json::json;
use varpulis_engine::{Emit, LossCounters, Program};
use varpulis_runtime::persistence::EngineCheckpoint;
use varpulis_runtime::{codec, StreamingEventReader};

const TYPES: &str = "event A:\n    x: int\n    k: str\n\nevent B:\n    x: int\n    k: str\n\n\
                     event C:\n    x: int\n    k: str\n\nevent D:\n    x: int\n    k: str\n\n";

/// The events that `text` names, a second apart from 1 s on, as the lines of an event file:
/// `B2` is of type `B` and has 2 in `x`, and `B2v` has `v` in `k` (`u` where none is
/// written).
fn lines(text: &str) -> String {
    let line = |(at, word): (usize, &str)| {
        let digits = word[1..].trim_end_matches(|c: char| c.is_ascii_lowercase());
        let (ty, k) = (&word[..1], &word[1 + digits.len()..]);
        let k = if k.is_empty() { "u" } else { k };
        format!("@{}s {ty} {{ x: {digits}, k: \"{k}\" }}\n", at + 1)
    };
    text.split_whitespace().enumerate().map(line).collect()
}

/// Each result as the values of its fields, by the fields' names, and its second.
fn shown(emits: &[Emit]) -> Vec<String> {
    let line = |emit: &Emit| {
        let json = emit.to_json();
        let fields = json.as_object().unwrap().iter();
        let fields = fields.filter(|(name, value)| {
            !matches!(name.as_str(), "event_type" | "timestamp") && !value.is_null()
        });
        let fields: Vec<String> = fields.map(|(name, v)| format!("{name}{v} ")).collect();
        format!("{}@{}", fields.concat(), emit.event.timestamp.timestamp())
    };
    emits.iter().map(line).collect()
}

/// What `stream`, after the types, gives for the events of `text`, then at the end of the
/// input: one event at a time, restarted from its snapshot after each, and in batches. It
/// loses nothing.
fn given(stream: &str, text: &str) -> Vec<String> {
    let vpl = format!("{TYPES}{stream}");
    let compile = || Program::compile(&vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
    let input: Vec<_> = StreamingEventReader::new(lines(text).as_bytes())
        .collect::<Result<_, _>>()
        .unwrap_or_else(|e| panic!("{e}\n{text}"));
    let (mut program, mut restarted) = (compile(), compile());
    let mut given = Vec::new();
    for event in &input {
        let results = shown(&program.feed(event.clone()).unwrap());
        let snapshot = restarted.snapshot().unwrap();
        restarted = compile();
        restarted.restore(&snapshot).unwrap();
        let after_a_restore = shown(&restarted.feed(event.clone()).unwrap());
        assert_eq!(after_a_restore, results, "restarted, at {event:?}\n{vpl}");
        given.extend(results);
    }
    let last = shown(&program.end_of_input().unwrap());
    let after_a_restore = shown(&restarted.end_of_input().unwrap());
    assert_eq!(after_a_restore, last, "restarted, at the end\n{vpl}");
    given.extend(last);
    for size in [2, 3, input.len()] {
        let mut batches = compile();
        let mut out = Vec::new();
        for batch in input.chunks(size) {
            out.extend(shown(&batches.feed_batch(batch.to_vec()).unwrap()));
        }
        out.extend(shown(&batches.end_of_input().unwrap()));
        assert_eq!(out, given, "{size} events at a time\n{vpl}");
        assert_eq!(batches.losses(), LossCounters::default(), "{vpl}");
    }
    assert_eq!(program.losses(), LossCounters::default(), "{vpl}");
    given
}

/// In a stream and in a named pattern, one event at a time, restarted after each and in
/// batches: a match for each B, by itself, where the step without the word gives the first.
#[test]
fn every_event_that_follows_continues_the_match() {
    let stream = |steps: &str, ops: &str, emit: &str| {
        format!("stream S = {steps}\n    .within(1m)\n{ops}    .emit({emit})\n")
    };
    let named = |pattern: &str, emit: &str| {
        format!("pattern P = {pattern}\n\nstream S = P\n    .emit({emit})\n")
    };
    let two = "a: a.x, b: b.x";
    let three = "a: a.x, b: b.x, c: c.x";
    let on_the_last = ["a1 b1 @2", "a1 b2 @3", "a1 b3 @5"];
    let pairs = ["a1 b1 c1 @3", "a1 b1 c2 @5", "a1 b2 c2 @5"];
    for (program, text, expected) in [
        (
            stream("A as a -> B as b", "", two),
            "A1 B1 B2 C1 B3",
            &on_the_last[..1],
        ),
        (
            stream("A as a -> each B as b", "", two),
            "A1 B1 B2 C1 B3",
            &on_the_last,
        ),
        (
            named("A as a -> each B as b within 1m", two),
            "A1 B1 B2 C1 B3",
            &on_the_last,
        ),
        (
            stream("A as a -> each B as b -> each C as c", "", three),
            "A1 B1 C1 B2 C2",
            &pairs,
        ),
        // Those of its key, by a condition or by the partition.
        (
            stream("A as a -> each B where k == a.k as b", "", two),
            "A1 B1 A2v B2v B3",
            &["a1 b1 @2", "a2 b2 @4", "a1 b3 @5"],
        ),
        (
            stream("A as a -> each B as b", "    .partition_by(k)\n", two),
            "A1 B1 A2v B2v B3",
            &["a1 b1 @2", "a2 b2 @4", "a1 b3 @5"],
        ),
        (
            named(
                "A as a -> each B as b -> C as c within 1m partition by k",
                three,
            ),
            "A1 A2v B1 B2v B3 C1 C2v",
            &["a1 b1 c1 @6", "a1 b3 c1 @6", "a2 b2 c2 @7"],
        ),
        // The absence: before the step, and to the end of the match.
        (
            named("A as a -> NOT D -> each B as b -> C as c within 1m", three),
            "A1 B1 B2 D1 B3 C1",
            &["a1 b1 c1 @6", "a1 b2 c1 @6"],
        ),
        (
            stream("A as a -> each B as b -> C as c", "    .not(D)\n", three),
            "A1 B1 C1 B2 D1 C2 A2 B3 C3",
            &["a1 b1 c1 @3", "a2 b3 c3 @9"],
        ),
        // Past the first step of an alternative.
        (
            named(
                "A as a -> ((B as b -> each C as c) or D as d) within 1m",
                "c: c.x ?? 0, d: d.x ?? 0",
            ),
            "A1 B1 C1 D1 C2",
            &["c1 d0 @3", "c2 d0 @5"],
        ),
        // In the middle of one: each copy completes it by its own way, at one event.
        (
            named(
                "A as a -> ((B as b -> each C as c -> B as last) or D as d) within 1m",
                "c: c.x ?? 0, d: d.x ?? 0, last: last.x ?? 0",
            ),
            "A1 B1 C1 C2 B2 D1 C3 B3",
            &["c1 d0 last2 @5", "c2 d0 last2 @5", "c3 d0 last3 @8"],
        ),
        // Before a closure, and after one.
        (
            stream(
                "A as a -> each B as b -> all C as c",
                "",
                "b: b.x, n: count(c)",
            ),
            "A1 B1 C1 B2 C2",
            &["b1 n1 @3", "b1 n2 @5", "b2 n1 @5"],
        ),
        (
            stream(
                "A as a -> all B as b -> each C as c",
                "    .longest()\n",
                "c: c.x, n: count(b)",
            ),
            "A1 B1 C1 B2 C2",
            &["c1 n1 @3", "c2 n2 @5"],
        ),
        // An event gives one match at most: that of the last A, then of the last B.
        (
            stream("A as a -> each B as b -> C as c", "    .latest()\n", three),
            "A1 B1 A2 B2 B3 C1 B4 C2",
            &["a2 b3 c1 @6", "a2 b4 c2 @8"],
        ),
    ] {
        assert_eq!(given(&program, text), expected, "{program}{text}");
    }
}

/// The copies that a program makes after a restore go through an `or` on ways of their own,
/// apart from those of the runs that the snapshot holds, whatever numbers these have.
#[test]
fn a_copy_made_after_a_restore_goes_its_own_way() {
    let vpl = format!(
        "{TYPES}pattern P = A as a -> ((B as b -> each C as c -> B as last) or D as d) within 1h\n\n\
         stream S = P\n    .emit(c: c.x ?? 0, d: d.x ?? 0)\n"
    );
    let compile = || Program::compile(&vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
    // The number of the `C`s, one of them read before the restore.
    let copies = 300;
    let text: Vec<_> = (0..copies).map(|n| format!("C{n}")).collect();
    let text = format!("A1 B1 {} B2", text.join(" "));
    let input: Vec<_> = StreamingEventReader::new(lines(&text).as_bytes())
        .collect::<Result<_, _>>()
        .unwrap();
    let mut program = compile();
    for event in &input[..3] {
        assert!(program.feed(event.clone()).unwrap().is_empty());
    }
    let snapshot: EngineCheckpoint = codec::deserialize(&program.snapshot().unwrap()).unwrap();
    let mut snapshot = serde_json::to_string(&snapshot).unwrap();
    let (before, after) = snapshot.split_once("\"way\":").expect("a copy went on");
    let digits = after.len() - after.trim_start_matches(|c: char| c.is_ascii_digit()).len();
    let way: u64 = after[..digits].parse().unwrap();
    // As if another process had numbered it: one of the numbers that come next here.
    let ahead = way + copies / 2;
    snapshot = format!("{before}\"way\":{ahead}{}", &after[digits..]);
    let snapshot: EngineCheckpoint = serde_json::from_str(&snapshot).unwrap();
    let format = codec::CheckpointFormat::active();
    let mut program = compile();
    program
        .restore(&codec::serialize(&snapshot, format).unwrap())
        .unwrap();
    let mut given = Vec::new();
    for event in &input[3..] {
        given.extend(shown(&program.feed(event.clone()).unwrap()));
    }
    assert_eq!(given.len() as u64, copies, "a match for each `C`");
}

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
        (
            written("-> each B -> each all C"),
            "2:15",
            ["`each` and `all` on `C`", "keep one: with `each C`"],
        ),
    ] {
        check_refused(&program, place, "E095", &says);
    }
    // What the parser refuses: a group, a second word, an absence among a stream's steps.
    let group = [
        "`each` stands before one event, not before a group",
        "write it before an event: `A -> each B -> C` for a sequence, and one pattern for each \
         event of an `or`, `A -> each B` and `A -> each C`",
    ];
    let twice = [
        "`each` is written once before a step",
        "remove one: in `A -> each B`, every B that follows continues the match",
    ];
    for (program, line, column, [message, hint]) in [
        (named("A as a -> each (B or C)"), 1, 23, group),
        (named("A as a -> each (B -> C)"), 1, 23, group),
        (named("A as a -> each each B"), 1, 28, twice),
        (written("-> each (B or C)"), 2, 8, group),
        (written("-> each (B -> C)"), 2, 8, group),
        (written("-> each each B"), 2, 13, twice),
        (
            written("-> each NOT B -> C"),
            2,
            8,
            [
                "`each` on `NOT B`",
                "an absence takes no event, and a stream writes it `.not(B)` after its steps: \
                 write `each` before a step that takes an event (`A -> each C`)",
            ],
        ),
    ] {
        assert_eq!(
            refused(&program),
            format!("VPL does not parse: Line {line}, column {column}: {message}\n  hint: {hint}"),
            "{program}"
        );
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
        written("-> each C\n    .not(B)"),
        written("-> each B -> C"),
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
        // And with the word before it, each that follows.
        (
            "stream S = B as b -> each each as e\n    .within(5m)\n    .emit(x: e.x)\n",
            vec![json!({"x": 3}), json!({"x": 4})],
        ),
    ] {
        let program = format!("{event}{program}");
        assert_eq!(results(&program, &events), expected, "{program}");
    }
}
