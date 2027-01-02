//! Where a closure of a pattern (`all B`) ends, and what it counts.
//!
//! - Once it holds an event, an event that the step after it takes goes to
//!   that step, whether or not the closure's own condition fits it. A trend
//!   takes what continues it.
//! - It lists twenty events of its own, whatever the other closures of the
//!   pattern took. Past them it still knows the last event it took, and the
//!   match counts them all.
//! - A trend gives the same with a name or without.
//! - An absence that ends the pattern completes it as a step does: one match
//!   per event of the closure under `.each()`, one per subset under
//!   `.subsets()`, one under `.longest()`, `.strict()` included.
//!
//! Each program here is fed one event at a time, restarted from its snapshot
//! after every event, and in batches: the results are the same. The longest are
//! fed in one batch ([`at_once`]).

use varpulis_engine::{Emit, Program};
use varpulis_runtime::persistence::{EngineCheckpoint, HeldEvent, StackEntryCheckpoint};
use varpulis_runtime::{codec, Event, StreamingEventReader};

/// The events of an event file's lines, `@60s Order { id: 1 }`.
fn events(lines: &str) -> Vec<Event> {
    StreamingEventReader::new(lines.as_bytes())
        .collect::<Result<_, _>>()
        .unwrap_or_else(|e| panic!("{e}\n{lines}"))
}

fn compile(vpl: &str) -> Program {
    Program::compile(vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"))
}

/// Each result as `field=value ... @second`, the fields by name, a field
/// without a value left out.
fn shown(emits: &[Emit]) -> Vec<String> {
    let line = |emit: &Emit| {
        let at = emit.event.timestamp.timestamp_millis() as f64 / 1e3;
        let json = emit.to_json();
        let fields = json.as_object().unwrap().iter();
        let fields = fields.filter(|(name, value)| {
            !matches!(name.as_str(), "event_type" | "timestamp") && !value.is_null()
        });
        let fields: Vec<String> = fields.map(|(name, v)| format!("{name}={v} ")).collect();
        format!("{}@{at}", fields.concat())
    };
    emits.iter().map(line).collect()
}

/// What `vpl` gives for the events of `lines`, then at the end of the input.
fn given(vpl: &str, lines: &str) -> Vec<String> {
    let input = events(lines);
    let mut program = compile(vpl);
    let mut restarted = compile(vpl);
    let mut given = Vec::new();
    for event in &input {
        let results = shown(&program.feed(event.clone()).unwrap());
        let snapshot = restarted.snapshot().unwrap();
        restarted = compile(vpl);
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
        let mut batches = compile(vpl);
        let mut out = Vec::new();
        for batch in input.chunks(size) {
            out.extend(shown(&batches.feed_batch(batch.to_vec()).unwrap()));
        }
        out.extend(shown(&batches.end_of_input().unwrap()));
        assert_eq!(out, given, "{size} events at a time\n{vpl}");
    }
    given
}

/// As [`given`], in one batch and without a restart.
fn at_once(vpl: &str, lines: &str) -> Vec<String> {
    let mut program = compile(vpl);
    let mut results = program.feed_batch(events(lines)).unwrap();
    results.extend(program.end_of_input().unwrap());
    shown(&results)
}

/// `n` events of the type `ty`, a second apart from `from` on, each with its
/// second in `v`.
fn risen(ty: &str, from: usize, n: usize) -> String {
    let lines = (from..from + n).map(|second| format!("@{second}s {ty} {{ v: {second} }}\n"));
    lines.collect()
}

const SELECTIONS: [&str; 3] = ["", ".stnm()", ".strict()"];

/// `steps` as a pattern that a stream reads, and, where a stream can write
/// them in its own sequence, as that; each with `ops`.
fn written(steps: &str, within: &str, ops: &str) -> Vec<String> {
    let mut written = vec![format!(
        "pattern P = {steps} within {within}\nstream S = P {ops}\n"
    )];
    let of_a_pattern = steps.contains("NOT ") || steps.contains('(') && !steps.contains("ing(");
    if !of_a_pattern && !steps.starts_with("all ") {
        written.push(format!("stream S = {steps} .within({within}) {ops}\n"));
    }
    written
}

/// The first event that the step after a closure takes ends the closure,
/// also when the closure's own condition fits it: before a step, an `and`,
/// an `or` and an absence, in a stream and in a named pattern, under every
/// mode and selection.
#[test]
fn the_step_after_a_closure_comes_first() {
    let lines = "
        @0s A { v: 0 }
        @1s B { v: 1 }
        @2s B { v: 2 }
        @3s B { v: 7 }
        @4s C { v: 4 }
        @5s B { v: 8 }
    ";
    let after = [
        ("B where v > 5 as c", 3),
        ("(B where v > 5 as c and C as d)", 4),
        ("(B where v > 5 as c or C as d)", 3),
        ("NOT D -> B where v > 5 as c", 3),
        ("NOT D -> (C as d and B where v > 5 as c)", 4),
    ];
    let modes = [
        (".each()", vec![(1, 1), (2, 2)]),
        (".longest()", vec![(2, 2)]),
        (".subsets()", vec![(2, 1), (1, 1), (2, 2)]),
    ];
    let emit = ".emit(n: count(b), last: b.v, taken: c.v)";
    for (step, at) in after {
        for (mode, of) in &modes {
            let matches = of.iter();
            let matches: Vec<String> = matches
                .map(|(last, n)| format!("last={last} n={n} taken=7 @{at}"))
                .collect();
            for selection in SELECTIONS {
                let steps = format!("A as a -> all B as b -> {step}");
                let ops = format!("{selection} {mode} {emit}");
                for vpl in written(&steps, "1m", &ops) {
                    let mut given = given(&vpl, lines);
                    let mut matches = matches.clone();
                    if *mode == ".subsets()" {
                        // In any order: the subsets are what is asked.
                        given.sort();
                        matches.sort();
                    }
                    assert_eq!(given, matches, "{vpl}");
                }
            }
        }
    }
}

/// The attempts of a session, then the one that succeeds: a closure without
/// a condition has the failures, and the first success ends it.
#[test]
fn the_first_success_ends_the_attempts() {
    let vpl = r#"
        stream Told = Session as s
            -> all Auth where user == s.user as tries
            -> Auth where user == s.user and status == "ok" as ok
            .within(10m)
            .longest()
            .emit(user: s.user, failed: count(tries), first: first(tries).n, ok: ok.n)
    "#;
    let lines = r#"
        @0s Session { user: "ada" }
        @1s Auth { user: "ada", n: 1, status: "failed" }
        @2s Auth { user: "bob", n: 2, status: "ok" }
        @3s Auth { user: "ada", n: 3, status: "failed" }
        @4s Auth { user: "ada", n: 4, status: "ok" }
        @5s Auth { user: "ada", n: 5, status: "ok" }
    "#;
    assert_eq!(
        given(vpl, lines),
        [r#"failed=2 first=1 ok=4 user="ada" @4"#]
    );
}

/// A closure takes its first event whatever the step after it says, and a
/// trend every event that continues it.
#[test]
fn a_first_event_and_a_trend_are_the_closures() {
    let emit = ".longest() .emit(n: count(b), last: b.v, taken: c.v)";
    let lines = "
        @0s A { v: 0 }
        @1s B { v: 6 }
        @2s B { v: 7 }
        @3s B { v: 9 }
        @4s B { v: 8 }
    ";
    for (closure, matches) in [
        ("all B as b", "last=6 n=1 taken=7 @2"),
        ("all B.increasing(v) as b", "last=9 n=3 taken=8 @4"),
        ("all B where v > b.v as b", "last=9 n=3 taken=8 @4"),
        ("all B where v > b.v - 1 as b", "last=9 n=3 taken=8 @4"),
    ] {
        let steps = format!("A as a -> {closure} -> B where v > 5 as c");
        for selection in SELECTIONS {
            for vpl in written(&steps, "1m", &format!("{selection} {emit}")) {
                assert_eq!(given(&vpl, lines), [matches], "{vpl}");
            }
        }
    }
}

/// An `or` whose alternative goes on past its first event: the run that has
/// taken it goes on, and the closure goes on for the other alternatives, as
/// if each were alone in the pattern. The first to complete is the match.
/// Under `.strict()` an event that ends the one leaves it closed.
#[test]
fn an_alternative_that_goes_on_leaves_the_closure_open_to_the_others() {
    let vpl = |select: &str| {
        format!(
            "pattern P = A as a
                 -> all B as b
                 -> ((B where v > 5 as c -> D as d) or C as e)
                 within 1m
             stream S = P {select} .longest()
                 .emit(n: count(b), last: b.v, taken: c.v, d: d.v, e: e.v)\n"
        )
    };
    let start = "
        @0s A { v: 0 }
        @1s B { v: 1 }
        @2s B { v: 7 }
    ";
    let first = "d=5 last=1 n=1 taken=7 @5";
    for (select, end, matches) in [
        ("", "@3s B { v: 8 }\n@5s D { v: 5 }\n", vec![first]),
        (".strict()", "@3s B { v: 8 }\n@5s D { v: 5 }\n", vec![]),
        ("", "@5s D { v: 5 }\n@6s C { v: 6 }\n", vec![first]),
        (".strict()", "@5s D { v: 5 }\n", vec![first]),
        (
            "",
            "@3s B { v: 8 }\n@4s C { v: 4 }\n@5s D { v: 5 }\n",
            vec!["e=4 last=8 n=3 @4"],
        ),
        (
            ".strict()",
            "@3s B { v: 8 }\n@4s C { v: 4 }\n",
            vec!["e=4 last=8 n=3 @4"],
        ),
    ] {
        let given = given(&vpl(select), &format!("{start}{end}"));
        assert_eq!(given, matches, "{select} {end}");
    }
}

/// An event that an `and` after the closure would only hold, for the operand
/// that it reads, is the closure's when the closure's condition fits it.
#[test]
fn an_event_an_and_would_hold_stays_in_the_closure() {
    let vpl = "
        pattern P = A as a
            -> all B as b
            -> (C as c and B where v == c.v as d)
            within 1m
        stream S = P
            .longest()
            .emit(n: count(b), last: b.v, c: c.v, d: d.v)
    ";
    let lines = "
        @0s A { v: 0 }
        @1s B { v: 1 }
        @2s B { v: 3 }
        @3s C { v: 3 }
        @4s B { v: 2 }
        @5s B { v: 3 }
    ";
    assert_eq!(given(vpl, lines), ["c=3 d=3 last=3 n=2 @5"]);
}

/// The events that `text` names, as the lines of an event file: `D3.5:2` is of type `D`, comes
/// at 3.5 s and has 2 in `v` (nothing where none is written), `D3:2/7` has 7 in `w` too; `id`
/// is its second.
fn named(text: &str) -> String {
    let line = |word: &str| {
        let (at, values) = word[1..].split_once(':').unwrap_or((&word[1..], ""));
        let ms = (at.parse::<f64>().unwrap() * 1e3) as i64;
        let values = values.split('/').filter(|value| !value.is_empty());
        let fields = [", v: ", ", w: "].iter().zip(values);
        let fields: Vec<String> = fields
            .map(|(name, value)| format!("{name}{value}"))
            .collect();
        format!("@{ms}ms {} {{ id: {at}{} }}\n", &word[..1], fields.concat())
    };
    text.split_whitespace().map(line).collect()
}

/// What `steps` gives for the events of `text` ([`named`]) under `mode`: the events of the
/// closure `b`, and the one under each alias of `also`.
fn of_the_and(steps: &str, mode: &str, also: &str, text: &str) -> Vec<String> {
    let of_b = if [".each()", ".stnm()"].contains(&mode) {
        "b.id"
    } else {
        "collect(b.id)"
    };
    let also = also.chars().map(|alias| format!(", {alias}: {alias}.id"));
    let also: Vec<String> = also.collect();
    let also = also.concat();
    let vpl =
        format!("pattern P = {steps} within 1m\nstream S = P {mode} .emit(b: {of_b}{also})\n");
    given(&vpl, &named(text))
}

/// An event that only waits in the `and` after a closure ends nothing: the closure holds the
/// events that came before the first event that the `and` takes, under every emission mode.
#[test]
fn an_event_that_waits_does_not_end_the_closure() {
    let and = "A as a -> all B as b -> (E as c and D where v == c.v as d)";
    let rows = [
        // The first to wait is refused.
        ("A1 B2 D3:0 B4 D5:2 E6:2", "b=[2,4] c=6 d=5 @6"),
        ("A1 B2 D3:0 B4 E5:2 D6:2", "b=[2,4] c=5 d=6 @6"),
        // It is taken: the `and` began there.
        ("A1 B2 D3:2 B4 E5:2", "b=[2] c=5 d=3 @5"),
        // The `and` has begun at the E.
        ("A1 B2 D3:0 B4 E5:2 B6 D7:2", "b=[2,4] c=5 d=7 @7"),
        // The second to wait is taken, and the third.
        ("A1 B2 D3:0 B4 D5:2 B6 D7:2 E8:2", "b=[2,4] c=8 d=5 @8"),
        ("A1 B2 D3:0 B4 D5:1 B6 D7:2 B8 E9:2", "b=[2,4,6] c=9 d=7 @9"),
        // Nothing comes between.
        ("A1 B2 D3:2 E4:2", "b=[2] c=4 d=3 @4"),
        ("A1 B2 B3 E4:2 D5:0 B6 D7:2", "b=[2,3] c=4 d=7 @7"),
    ];
    for (text, expected) in rows {
        assert_eq!(
            of_the_and(and, ".longest()", "cd", text),
            [expected],
            "{text}"
        );
    }

    let (refused, taken) = ("A1 B2 D3:0 B4 D5:2 E6:2", "A1 B2 D3:2 B4 E5:2");
    let each = |text| of_the_and(and, ".each()", "cd", text);
    assert_eq!(each(refused), ["b=2 c=6 d=5 @6", "b=4 c=6 d=5 @6"]);
    assert_eq!(each(taken), ["b=2 c=5 d=3 @5"]);
    let subsets = |text| of_the_and(and, ".subsets()", "cd", text);
    let of = |b: &str| format!("b=[{b}] c=6 d=5 @6");
    let mut given = subsets(refused);
    given.sort();
    assert_eq!(given, [of("2,4"), of("2"), of("4")]);
    assert_eq!(subsets(taken), ["b=[2] c=5 d=3 @5"]);
}

/// An operand of the closure's own type: while nothing waits, the closure takes what both would.
/// Beside an event that waits, one that the closure takes waits for the operand too, and leaves
/// the closure where the `and` takes it.
#[test]
fn an_operand_of_the_type_of_the_closure_waits_beside_it() {
    let and = "B as a -> all A where v != 0 as b -> (D as d and A where v == d.v as e)";
    let given = |text| of_the_and(and, ".longest()", "de", text);
    assert_eq!(given("B1 A2:2 A3:2 D4:2 A5:2"), ["b=[2,3] d=4 e=5 @5"]);
    assert_eq!(given("B1 A2:2 A3:0 A4:3 D5:2 A6:2"), ["b=[2,4] d=5 e=6 @6"]);
    assert_eq!(given("B1 A2:2 A3:0 A4:2 D5:2"), ["b=[2] d=5 e=4 @5"]);
    assert_eq!(given("B1 A2:2 A3:0 A4:2 D5:0"), ["b=[2] d=5 e=3 @5"]);
}

/// Of three operands, the last to be taken can be the first that came: the `and` began there.
#[test]
fn the_and_begins_at_the_first_of_the_events_that_it_takes() {
    let and = "A as a -> all B as b
        -> (E as c and D where v == c.v as d and F where v == d.v as f)";
    let given = |text| of_the_and(and, ".longest()", "cdf", text);
    let taken = "b=[2] c=5 d=6 f=3 @6";
    assert_eq!(given("A1 B2 F3:2 B4 E5:2 D6:2"), [taken]);
    let refused = "b=[2,4] c=5 d=6 f=7 @7";
    assert_eq!(given("A1 B2 F3:0 B4 E5:2 D6:2 F7:2"), [refused]);
    let both = "b=[2] c=7 d=5 f=3 @7";
    assert_eq!(given("A1 B2 F3:2 B4 D5:2 B6 E7:2"), [both]);
}

/// Under every emission mode, `steps` give for `text` the events `b` of the closure beside
/// `rest`: all in one match, a match for each, or one for each of their subsets.
fn gives_in_every_mode(steps: &str, also: &str, text: &str, b: &[u32], rest: &str) {
    let given = |mode| of_the_and(steps, mode, also, text);
    let list = |of: &[u32]| {
        let of: Vec<String> = of.iter().map(u32::to_string).collect();
        format!("b=[{}] {rest}", of.join(","))
    };
    assert_eq!(given(".longest()"), [list(b)], "{text}");
    let of_each: Vec<String> = b.iter().map(|b| format!("b={b} {rest}")).collect();
    assert_eq!(given(".each()"), of_each, "{text}");
    assert_eq!(given(".stnm()"), of_each, "{text}");
    let subset = |bits: usize| {
        let its = b.iter().enumerate().filter(|(at, _)| bits >> at & 1 == 1);
        list(&its.map(|(_, b)| *b).collect::<Vec<_>>())
    };
    let mut subsets: Vec<String> = (1..1 << b.len()).map(subset).collect();
    subsets.sort();
    let mut given = given(".subsets()");
    given.sort();
    assert_eq!(given, subsets, "{text}");
}

/// What the closure takes beside an event that waits, an operand can take: each that it could
/// take later waits, those of the closure among them, and the first that came is asked first.
#[test]
fn an_event_can_wait_and_be_the_closures() {
    let and = "A as a -> all B as b
        -> (D as c and E where v == c.v as d and B where v >= d.v as e)";
    for (text, b, rest) in [
        ("A1 B2 E3:1 B4:1 D5:1", &[2][..], "c=5 d=3 e=4 @5"),
        // The first of them that the operand takes, or the next to come.
        ("A1 B2 E3:1 B4:0 B5:1 B6:1 D7:1", &[2], "c=7 d=3 e=5 @7"),
        ("A1 B2 E3:1 B4:0 D5:1 B6:1", &[2], "c=5 d=3 e=6 @6"),
        // The B before the D begins the `and` once the E has come, or it is the closure's.
        ("A1 B2 E3:0 B4:9 D5:5 E6:5", &[2], "c=5 d=6 e=4 @6"),
        ("A1 B2 E3:0 B4:3 D5:5 E6:5 B7:5", &[2, 4], "c=5 d=6 e=7 @7"),
        // It begins at an event that comes late, at hand and one that waited.
        ("A1 B2 E3:0 B4:9 D3.5:5 E5:5", &[2], "c=3.5 d=5 e=4 @5"),
        ("A1 B2 E3:0 B4:9 E3.5:5 D5:5", &[2], "c=5 d=3.5 e=4 @5"),
    ] {
        gives_in_every_mode(and, "cde", text, b, rest);
    }

    // Of two that an operand would take, the first, whichever the closure refuses.
    let beside = |refused: u32| {
        format!(
            "A as a -> all B where id != {refused} as b
                -> (E as c and D where v == c.v as d and B where v == c.v as e)"
        )
    };
    let text = "A1 B2:2 D3:2 B4:2 B5:2 E6:2";
    for refused in [4, 5] {
        gives_in_every_mode(&beside(refused), "cde", text, &[2], "c=6 d=3 e=4 @6");
    }
    // Also where the closure ends at the D, then before it at the F.
    let four = "A as a -> all B as b -> (E as c and D where v == c.v as d
        and F where v == d.v as f and B where v == c.v as e)";
    let text = "A1 B2 F3:2 B4:2 D5:2 B6:2 E7:2";
    gives_in_every_mode(four, "cdef", text, &[2], "c=7 d=5 e=4 f=3 @7");
}

/// An operand reads a sibling that reads another: what it takes had waited for both, though the
/// closure took it as it came.
#[test]
fn an_operand_that_reads_one_that_reads_another_takes_what_the_closure_had() {
    let and = "(D as c and A where v != c.v as d and B where v <= d.v as e)";
    for steps in [
        format!("F as a -> all A as b -> {and}"),
        format!("F as a -> all A as b -> NOT X -> {and}"),
    ] {
        for (text, b, rest) in [
            ("F1 A2:1 B3:0 A4:0 D5:2", &[2][..], "c=5 d=4 e=3 @5"),
            // Of two As the first is refused, and stays.
            ("F1 A2:1 A3:2 B4:0 A5:0 D6:2", &[2, 3], "c=6 d=5 e=4 @6"),
            // The B that waits first is refused: the `and` begins at the next.
            (
                "F1 A2:1 B3:3 A4:2 B5:0 D6:2 A7:0",
                &[2, 4],
                "c=6 d=7 e=5 @7",
            ),
        ] {
            gives_in_every_mode(&steps, "cde", text, b, rest);
        }
    }
}

/// What `vpl` gives for the events of `text` ([`named`]), and how many events a full `and` let
/// go of: no other loss counts.
fn with_evicted(vpl: &str, text: &str) -> (Vec<String>, u64) {
    let given = given(vpl, &named(text));
    let mut program = compile(vpl);
    program.feed_batch(events(&named(text))).unwrap();
    let losses = program.losses();
    assert_eq!(
        losses.iter().map(|(_, count)| count).sum::<u64>(),
        losses.and_events_evicted
    );
    (given, losses.and_events_evicted)
}

/// `n` events of a second each from `from` on, all of the type `ty` with `v`, as [`named`]
/// reads them.
fn in_a_row(ty: &str, from: u32, n: u32, v: u32) -> String {
    let words = (from..from + n).map(|second| format!("{ty}{second}:{v} "));
    words.collect()
}

/// Past the twenty that the closure lists, its events wait beside the `and` as those before
/// them: one that an operand takes leaves the closure.
#[test]
fn an_event_past_the_list_of_the_closure_waits_too() {
    let steps = "A as a -> all B as b
        -> (D as c and E where v == c.v as d and B where v >= d.v as e)";
    let vpl = format!(
        "pattern P = {steps} within 5m
        stream S = P.longest()
            .emit(last: b.id, c: c.id, d: d.id, e: e.id, more: _kleene_truncated ?? 0)"
    );
    // It lists B2 to B21. The E waits, then B23 to B25.
    let text = |at_24: u32| {
        let bs = in_a_row("B", 2, 20, 0);
        format!("A1 {bs} E22:1 B23:0 B24:{at_24} B25:0 D26:1 B27:1")
    };
    let given = |text: String| with_evicted(&vpl, &text);
    let taken = "c=26 d=22 e=24 last=21 more=0 @26".to_string();
    assert_eq!(given(text(1)), (vec![taken], 0));
    let refused = "c=26 d=22 e=27 last=21 more=0 @27".to_string();
    assert_eq!(given(text(0)), (vec![refused], 0));
}

/// A run holds twenty events that wait in its `and`, those of the closure among them: past it
/// the oldest waits no more, and is the closure's as before.
#[test]
fn an_event_of_the_closure_that_waits_no_more_is_its_own_still() {
    let vpl = "pattern P = A as a -> all B as b
            -> (E as c and D where v == c.v as d and B where v == d.v as e) within 5m
        stream S = P.longest()
            .emit(n: count(b), last: b.id, c: c.id, d: d.id, e: e.id, more: _kleene_truncated)";
    // The D and the 25 Bs after it wait: the D and five Bs leave for the others.
    let text = format!("A1 B2 D3:0 {} E29:2 D30:2 B31:2", in_a_row("B", 4, 25, 7));
    let given = vec!["c=29 d=30 e=31 last=28 more=6 n=20 @31".to_string()];
    assert_eq!(with_evicted(vpl, &text), (given, 6));
}

/// A B that comes late, stamped before the last that the closure has taken, is not the
/// closure's and counts as a step out of order, unless its condition refuses it: so it is where
/// the run is at the `and` too, which can hold it for an operand.
#[test]
fn an_event_of_the_closure_that_comes_late_counts_beside_the_and() {
    let late = |steps: &str, text: &str, expected: &[&str]| {
        let vpl = format!("pattern P = {steps} within 1m\nstream S = P.emit(b: b.id, d: d.id)");
        assert_eq!(given(&vpl, &named(text)), expected, "{text}");
        let mut program = compile(&vpl);
        program.feed_batch(events(&named(text))).unwrap();
        program.losses().sequence_steps_out_of_order
    };
    let and = "(E as c and D where v == c.v as d)";
    let steps = format!("A as a -> all B where v > 0 as b -> {and}");
    let both = ["b=2 d=6 @7", "b=5 d=6 @7"];
    let at_the_and = |b: &str| format!("A1 B2:1 D3:0 B5:1 {b} D6:2 E7:2");
    assert_eq!(late(&steps, &at_the_and("B4:1"), &both), 1);
    // Before the D that waits too, as it was read after the closure's first, and before that.
    assert_eq!(late(&steps, &at_the_and("B2.5:1"), &both), 1);
    assert_eq!(late(&steps, &at_the_and("B1.5:1"), &both), 1);
    assert_eq!(late(&steps, &at_the_and("B4:0"), &both), 0);
    // As in the closure.
    let in_it = |b: &str| format!("A1 B2:1 B5:1 {b} D6:2 E7:2");
    assert_eq!(late(&steps, &in_it("B4:1"), &both), 1);
    assert_eq!(late(&steps, &in_it("B1.5:1"), &both), 1);
    assert_eq!(late(&steps, &in_it("B4:0"), &both), 0);
    // An operand of its type takes it at last.
    let of_the_type = "A as a -> all B where v > 0 as b -> (E as c and B where v == c.v as d)";
    let held = "A1 B2:1 B3:0 B5:1 B4:2 E7:2";
    assert_eq!(late(of_the_type, held, &["b=2 d=4 @7"]), 1);
}

/// An event of the closure whose time cannot be read has its place by when it was read: it stays
/// before an operand read after it, whatever the time of that one.
#[test]
fn an_event_without_a_usable_time_stays_before_a_late_operand() {
    let vpl = "pattern P = A as a -> all B where v > 0 as b -> (E as c and D where v == c.v as d)
            within 1m
        stream S = P.longest().emit(b: collect(b.id), c: c.id, d: d.id)";
    // It is placed at the latest time of its type, that of the B that the closure refuses.
    let no_time = r#"{"event_type": "B", "id": 99, "v": 1, "timestamp": "no time"}"#;
    let (before, after) = (named("A1 B2:1 D3:0 B9:0"), named("E8:2 D10:2"));
    let given = given(vpl, &format!("{before}{no_time}\n{after}"));
    assert_eq!(given, ["@time_unreadable=true b=[2,99] c=8 d=10 @10"]);
}

/// What the program `after` gives for the events of `rest`, restored from what `before` holds
/// after those of `taken` ([`named`]), and with a restart after each event of `rest`: sorted.
fn restored(before: &str, taken: &str, after: &str, rest: &str) -> Vec<String> {
    restored_through(&[before, after], taken, rest)
}

/// As [`restored`], from the first of `programs` through those between to the last.
fn restored_through(programs: &[&str], taken: &str, rest: &str) -> Vec<String> {
    let restored = |program: &Program, after: &str| {
        let mut again = compile(after);
        again.restore(&program.snapshot().unwrap()).unwrap();
        again
    };
    let [before, between @ .., after] = programs else {
        panic!("two programs at the least");
    };
    let restarted = |program: &Program| restored(program, after);
    let mut program = compile(before);
    program.feed_batch(events(&named(taken))).unwrap();
    for vpl in between {
        program = restored(&program, vpl);
    }
    let (mut whole, mut again) = (restarted(&program), restarted(&program));
    let (mut given, mut after_restarts) = (Vec::new(), Vec::new());
    for event in events(&named(rest)) {
        given.extend(shown(&whole.feed(event.clone()).unwrap()));
        after_restarts.extend(shown(&again.feed(event).unwrap()));
        again = restarted(&again);
    }
    given.sort();
    after_restarts.sort();
    assert_eq!(after_restarts, given, "restarts, after {taken}\n{after}");
    given
}

/// Restored in a program whose closure takes the events of one value, an event taken on other
/// terms waits by itself, and takes no more beside it: each B to come gives one match, in the
/// run that it leaves, whether or not another waits there. The same at an `and` that holds a D,
/// also where it is an alternative of an `or`, and when the program is then again as it was.
#[test]
fn an_event_set_apart_at_a_restore_takes_no_more_beside_the_and() {
    let and = "(E as c and D where v == c.v as d)";
    let vpl = |own: &str, and: &str| {
        let steps = format!("A as a -> all B {own} as b -> {and}");
        format!("pattern P = {steps} within 1m\nstream S = P.emit(b: b.id, c: c.id, d: d.id)")
    };
    let of = |bs: &[u32]| -> Vec<String> {
        let line = |b: &u32| format!("b={b} c=9 d=8 @9");
        bs.iter().map(line).collect()
    };
    for (taken, expected) in [
        // In the closure, then at the `and`, which holds a D.
        ("A1:7 B2:0 B3:7", of(&[2, 3, 5, 7])),
        ("A1:7 B2:0 B3:7 D4:1", of(&[2, 3, 5, 7])),
        ("A1:7 B2:0", of(&[2, 5, 7])),
        ("A1:7 B2:0 D4:1", of(&[2, 5, 7])),
    ] {
        for and in [and.to_string(), format!("({and} or G as g)")] {
            let (before, after) = (vpl("", &and), vpl("where v == a.v", &and));
            let rest = "B5:7 D6:1 B7:7 D8:2 E9:2 G10";
            let given = |programs: &[&str]| restored_through(programs, taken, rest);
            assert_eq!(given(&[&before, &after]), expected, "{taken}\n{after}");
            let again = given(&[&before, &after, &before]);
            assert_eq!(again, expected, "{taken}\n{after}, and as it was");
        }
    }
}

/// A run from which a restore sets events apart goes on at the `and` while none of its own
/// waits there, also when the next one gives no match. What ends its closure is compared with
/// the last that it took and would take now.
#[test]
fn a_run_whose_events_are_set_apart_goes_on_beside_the_and() {
    let vpl = |own: &str, end: &str, and: &str, ops: &str| {
        let steps = format!("A as a -> all B {own} as b {end} -> {and}");
        let emit = "b: b.id, c: c.id, d: d.id";
        format!("pattern P = {steps} within 1m\nstream S = P{ops}.emit({emit})")
    };
    let and = "(E as c and D where w == c.w as d)";
    let reads_b = "(E as c and D where v == b.v and w == c.w as d)";
    let (any, tied) = ("", "where v == a.v");
    let end = "until C where w == b.w";
    for (end, and, ops, taken, rest, expected) in [
        (
            any,
            and,
            ".where(b.id != 4)",
            "A1:7 B2:0 D3:7/1",
            "B4:7 B5:7 D6:7/2 E7:0/2",
            &["b=2 c=7 d=6 @7", "b=5 c=7 d=6 @7"][..],
        ),
        // B3 waits apart: the C is compared with B2.
        (
            end,
            and,
            any,
            "A1:7 B2:7/1 B3:0/2 D4:0/9",
            "C5:0/1 B6:7/1 D7:0/5 E8:0/5",
            &["b=2 c=8 d=7 @8", "b=3 c=8 d=7 @8"],
        ),
        (
            end,
            reads_b,
            any,
            "A1:7 B2:7/1 B3:0/2",
            "D4:7/5 C5:0/2 B6:7/3 C7:0/3 B8:7/1 D9:7/6 E10:0/6",
            &["b=2 c=10 d=9 @10", "b=6 c=10 d=9 @10"],
        ),
    ] {
        let (before, after) = (vpl(any, end, and, ops), vpl(tied, end, and, ops));
        let given = restored(&before, taken, &after, rest);
        assert_eq!(given, expected, "{taken} | {rest}\n{after}");
    }
}

/// Restored in a program whose closure has another condition, a run goes on from the last
/// event that the closure took and would take now: an absence that says one thing of them all
/// is read of it, the next event is compared with it, and so is what ends the closure. In the
/// program as it was, it goes on from the last that it took.
#[test]
fn a_restored_closure_goes_on_from_the_last_that_it_would_take() {
    let until_u = "until U where w == b.w";
    let forms = [
        ("", "NOT X where w == b.w -> "),
        (".not(X where w == b.w)", ""),
    ];
    let vpl = |own: &str, until: &str, (clause, step): (&str, &str)| {
        let steps = format!("A as a -> all B {own} as b {until} -> {step}C where v == b.v as c");
        let stream = format!("stream S = P{clause}.each().emit(b: b.id, c: c.id)");
        format!("pattern P = {steps} within 1m\n{stream}")
    };
    let any = ("", "where w == 1");
    let rising = ("where v >= b.v", "where v >= b.v and w == 1");
    // The closure would take B1, which waits, and not B2, which the X3 ended.
    let taken = "A0 B1:2/1 B2:4/0 X3:0/0";
    for ((before, after), until, rest, expected) in [
        (any, "", "X4:0/0 B5:5/1 C6:2", &["b=1 c=6 @6"][..]),
        // An X forbidden to B1 is so to each that the closure would take: it ends the run.
        (any, "", "X4:0/1 B5:2/1 C6:2", &[]),
        (
            rising,
            "",
            "X4:0/0 B5:3/1 C6:2 C7:3",
            &["b=1 c=6 @6", "b=5 c=7 @7"],
        ),
        (
            any,
            until_u,
            "U4:0/0 B5:5/1 C6:5 C7:2",
            &["b=1 c=7 @7", "b=5 c=6 @6"],
        ),
    ] {
        for form in forms {
            let (before, after) = (vpl(before, until, form), vpl(after, until, form));
            let given = restored(&before, taken, &after, rest);
            assert_eq!(given, expected, "{rest}\n{before}\n{after}");
        }
    }
    for form in forms {
        let (before, after) = (vpl(any.0, until_u, form), vpl(any.1, until_u, form));
        let as_it_was = [&*before, &*after, &*before];
        let given = restored_through(&as_it_was, taken, "U4:0/0 B5:5/1 C6:5 C7:2");
        assert_eq!(given, ["b=1 c=7 @7"], "{before}\n{after}, and as it was");
    }
}

/// An event set apart at a restore is out of the `or` with the alternative that gives its
/// match, and the others are in it still: for them each alternative is open.
#[test]
fn an_event_set_apart_at_a_restore_leaves_the_or_by_itself() {
    let vpl = |own: &str| {
        let or = "((E as c and D where w == b.w as d) or G as g)";
        let steps = format!("A as a -> all B {own} as b -> {or}");
        let fields = "b: b.id, c: c.id, d: d.id, g: g.id";
        format!("pattern P = {steps} within 1m\nstream S = P.emit({fields})")
    };
    let given = restored(
        &vpl(""),
        "A1:7 B2:0/1 B3:7/2 E4",
        &vpl("where v == a.v"),
        "D5:0/1 G6 D7:0/2",
    );
    assert_eq!(given, ["b=2 c=4 d=5 @5", "b=3 g=6 @6"]);
}

/// An alternative that had begun before the event was read goes on without it, and an `and`
/// leaves it out with the first event that it takes from before: as where there is no `or`, the
/// event gets no match there. It is in the `or` still, for the other alternative, at the end of
/// the pattern and before a step.
#[test]
fn an_event_set_apart_has_the_alternatives_that_had_not_begun() {
    let and = "(E as c and D where v == c.v as d)";
    for (alternative, log, rest, first) in [
        (
            and,
            "A1:7 B2:7 D3:1 B4:0",
            "E5:1 D6:2 E7:2",
            "b=2 c=5 d=3 @5",
        ),
        (
            "(C as c -> D as d)",
            "A1:7 B2:7 C3 B4:0",
            "C5 D6 D7",
            "b=2 c=3 d=6 @6",
        ),
    ] {
        for then in ["", " -> F as f"] {
            let vpl = |own: &str| {
                let steps =
                    format!("A as a -> all B {own} as b -> ({alternative} or G as g){then}");
                let fields = "b: b.id, c: c.id, d: d.id, g: g.id";
                format!("pattern P = {steps} within 1m\nstream S = P.emit({fields})")
            };
            let after = vpl("where v == a.v");
            let given = restored(&vpl(""), log, &after, &format!("{rest} G8 F9"));
            let at = |line: &str| match then {
                "" => line.to_string(),
                _ => format!("{} @9", line.rsplit_once(" @").unwrap().0),
            };
            assert_eq!(given, [at(first), at("b=4 g=8 @8")], "{after}");
        }
    }
}

/// What the closure's condition read as it took an event is read again at a restore, where an
/// alternative has taken an alias again since: the closure's, or one that its condition reads.
/// The same program goes on as it was, and in another one the event has one match.
#[test]
fn an_alias_taken_again_in_an_alternative_sets_no_event_apart() {
    let vpl = |own: &str, again: &str| {
        let or = format!("((C as {again} -> D as d) or F as f)");
        let steps = format!("A as a -> all B {own} as b -> {or}");
        format!("pattern P = {steps} within 1m\nstream S = P.emit(d: d.id, f: f.id)")
    };
    let (own, two) = ("where w == a.w", ["d=5 @5", "d=5 @5"]);
    for (before, again, taken, expected) in [
        (own, "a", "A1:0/0 B2:0/0 C3:0/1", &two[..1]),
        (own, "a", "A1:0/0 B2:0/0 B3:0/0 C4:0/1", &two),
        ("", "b", "A1:0/0 B2:0/1 B3:0/1 C4:0/0", &two),
        ("", "a", "A1:0/0 B2:0/1 B3:0/1 C4:0/1", &two),
    ] {
        let (before, after) = (vpl(before, again), vpl(own, again));
        let given = |rest| restored(&before, taken, &after, rest);
        assert_eq!(given("D5 F6"), expected, "{taken}\n{after}");
        let expected = vec!["f=5 @5"; expected.len()];
        assert_eq!(given("F5 D6"), expected, "{taken}\n{after}");
    }
}

/// What an absence asked of each event of a closure forbids to one of them it forbids to that
/// one alone. In an alternative of an `or` too, however deep, each of the others has a match
/// of its own, and goes through the steps after the `and` by itself.
#[test]
fn each_event_of_a_closure_has_its_match_of_an_and_in_an_or() {
    let and = "(E as c and D where v == c.v as d)";
    let then = &format!("{and} -> F as f");
    let in_an_or = [
        format!("({and} or G as g)"),
        format!("(G as g or ({and} or H as h))"),
    ];
    // The step after it in the alternative, after the `or`, and in an `or` after it.
    let then_in_an_or = [
        format!("(({then}) or G as g)"),
        format!("({and} or G as g) -> F as f"),
        format!("({and} or G as g) -> (H as h or F as f)"),
    ];
    for (log, alone, in_an_or, expected) in [
        // The absence has ended with D4 for the B that X5 forbids it to.
        (
            "A1 B2:7 B3:8 D4:1 X5:7 E6:1",
            and,
            &in_an_or[..],
            &["b=3 c=6 d=4 @6", "b=2 c=6 d=4 @6"][..],
        ),
        // With E6 taken, D4 leaves: B2 waits no more, and B3 goes on with E6.
        (
            "A1 B2:7 B3:8 D4:1 X5:7 E6:2 D7:3 E8:3 D9:2",
            and,
            &in_an_or,
            &["b=3 c=6 d=9 @9"],
        ),
        (
            "A1 B2:7 B3:8 D4:1 X5:7 E6:1 F7 F8",
            then,
            &then_in_an_or,
            &["b=3 c=6 d=4 @7", "b=2 c=6 d=4 @7"],
        ),
    ] {
        for steps in in_an_or.iter().map(String::as_str).chain([alone]) {
            let steps = format!("A as a -> all B as b -> NOT X where v == b.v -> {steps}");
            let given = of_the_and(&steps, ".each()", "cd", log);
            assert_eq!(given, expected, "{steps}: {log}");
        }
    }
}

/// The same where the event forbidden to one of them is one that the `and` of the alternative
/// holds: it ends the absence for that one if an operand takes it, and waits as any other for
/// the rest.
#[test]
fn an_and_in_an_or_holds_what_is_forbidden_to_one_event_of_a_closure() {
    let and = "(E as c and X where w == c.w as d)";
    for (log, expected) in [
        ("A1 B2:7 B3:8 X4:7/1 X5:9/2 E6:0/2", &["b=3 c=6 d=5 @6"][..]),
        (
            "A1 B2:7 B3:8 X4:7/1 E5:0/1",
            &["b=3 c=5 d=4 @5", "b=2 c=5 d=4 @5"],
        ),
        // Forbidden to both.
        ("A1 B2:7 B3:7 X4:7/1 X5:9/2 E6:0/2", &[]),
    ] {
        for steps in [
            and,
            &format!("({and} or G as g)"),
            &format!("(G as g or ({and} or H as h))"),
            &format!("({and} or (G as g and X where w == g.w as h))"),
        ] {
            let steps = format!("A as a -> all B as b -> NOT X where v == b.v -> {steps}");
            let given = of_the_and(&steps, ".each()", "cd", log);
            assert_eq!(given, expected, "{steps}: {log}");
        }
    }
}

/// What `steps` gives under `.each()` for the events of `log` ([`named`]), with a key and
/// without: the event of the closure `b`, and the one under each alias of `also`.
fn for_each_b(steps: &str, also: &str, log: &str) -> Vec<String> {
    let also = also.chars().map(|alias| format!(", {alias}: {alias}.id"));
    let also = also.collect::<Vec<String>>().concat();
    let given = |by: &str| {
        let stream = format!("stream S = P {by} .each() .emit(b: b.id{also})");
        let vpl = format!("pattern P = {steps} within 1m\n{stream}\n");
        given(&vpl, &named(log).replace("{ id", "{ k: 1, id"))
    };
    let whole = given("");
    assert_eq!(given(".partition_by(k)"), whole, "{steps}: {log}, by key");
    whole
}

/// What [`for_each_b`] gives for each B alone in the log, in their order.
fn for_each_b_alone(steps: &str, also: &str, log: &str) -> Vec<String> {
    let is_b = |event: &&str| event.starts_with('B');
    let alone = |b: &str| {
        let events = log.split(' ').filter(|event| !is_b(event) || *event == b);
        for_each_b(steps, also, &events.collect::<Vec<_>>().join(" "))
    };
    log.split(' ').filter(is_b).flat_map(alone).collect()
}

/// An alternative of an `or` that completes ends the others for the events of the closure that
/// it holds. One that it had let go, at an absence asked of each event, goes on in the others:
/// each B gives what it gives alone in the log.
#[test]
fn an_alternative_ends_the_others_for_the_events_that_it_holds() {
    let one = "A1 B2:7 B3:8 D4:0/1 X5:7 F6 E7:0/1";
    let both_at_once = "A1 B2:7/1 B3:8/2 D4 X5:7 F6 F7 G8:0/2 G9:0/1";
    let three = "A1 B2:7 B3:8 B4:9 D5 X6:7 F7 X8:8 G9 H10 E11";
    let inside = "(((D as d or (G as g -> H as h)) -> E as e) or F as f)";
    for (or, also, log, expected) in [
        (
            "((D as d -> E as e) or F as f)",
            "def",
            one,
            &["b=3 f=6 @6", "b=2 d=4 e=7 @7"][..],
        ),
        (
            "(F as f or (D as d -> E as e))",
            "def",
            one,
            &["b=3 f=6 @6", "b=2 d=4 e=7 @7"],
        ),
        // One event completes both, and the one on the left holds B3 alone, or the two Bs.
        (
            "(F as f or (D as d -> F as e))",
            "def",
            both_at_once,
            &["b=3 f=6 @6", "b=2 d=4 e=6 @6"],
        ),
        (
            "((D as d -> F as e) or F as f)",
            "def",
            both_at_once,
            &["b=2 d=4 e=6 @6", "b=3 d=4 e=6 @6"],
        ),
        // Past the `or`, each goes on with its own.
        (
            "(F as f or (D as d -> F as e)) -> G where w == b.w as g",
            "defg",
            both_at_once,
            &["b=3 f=6 g=8 @8", "b=2 d=4 e=6 g=9 @9"],
        ),
        // Three alternatives, which three events complete, then one.
        (
            "((D as d -> E as e) or (F as f -> H as h) or G as g)",
            "defgh",
            three,
            &["b=4 g=9 @9", "b=3 f=7 h=10 @10", "b=2 d=5 e=11 @11"],
        ),
        (
            "(G as g or (F as f -> G as h) or (D as d -> G as e))",
            "defgh",
            three,
            &["b=4 g=9 @9", "b=2 d=5 e=9 @9", "b=3 f=7 h=9 @9"],
        ),
        // One of them on two ways: B2 has its matches through it alone.
        (
            "((D as d -> each E as e -> G as g) or (F as f -> G as h) or (H as i -> G as j))",
            "defghij",
            "A1 B2:7 B3:8 D4 E5 E6 F7 X8:7 H9 G10",
            &[
                "b=2 d=4 e=5 g=10 @10",
                "b=3 d=4 e=5 g=10 @10",
                "b=2 d=4 e=6 g=10 @10",
                "b=3 d=4 e=6 g=10 @10",
            ],
        ),
        // An `and`, which has begun, or only holds the D.
        (
            "((D as d and E as e) or F as f)",
            "def",
            one,
            &["b=3 f=6 @6", "b=2 d=4 e=7 @7"],
        ),
        (
            "((E as e and D where w == e.w as d) or F as f)",
            "def",
            one,
            &["b=3 f=6 @6", "b=2 d=4 e=7 @7"],
        ),
        // E8 completes the `and` for B3, and the other alternative for the two Bs. The `and`
        // that holds the D of B2 apart ends with it.
        (
            "((E as e and D where w == e.w as d) or (F as f -> E as g))",
            "defg",
            "A1 B2:7 B3:8 D4:0/1 F5 X6:7 D7:0/2 E8:0/2 E9:0/1",
            &["b=2 f=5 g=8 @8", "b=3 d=7 e=8 @8"],
        ),
        // An `or` inside an alternative: B2 goes on in it, then through the one around it.
        (
            inside,
            "defgh",
            "A1 B2:7 B3:8 D4 X5:7 F6 E7",
            &["b=3 f=6 @6", "b=2 d=4 e=7 @7"],
        ),
        (
            inside,
            "defgh",
            "A1 B2:7 B3:8 G4 X5:7 D6 H7 E8",
            &["b=2 e=8 g=4 h=7 @8", "b=3 d=6 e=8 @8"],
        ),
        (
            inside,
            "defgh",
            "A1 B2:7 B3:8 G4 X5:7 D6 E7 H8 E9",
            &["b=3 d=6 e=7 @7", "b=2 e=9 g=4 h=8 @9"],
        ),
        // Another `or` after it.
        (
            "((D as d -> E as e) or F as f) -> ((G as g -> H as h) or I as i)",
            "defghi",
            "A1 B2:7 B3:8 D4 X5:7 F6 E7 G8 I9 H10",
            &["b=3 f=6 i=9 @9", "b=2 d=4 e=7 i=9 @9"],
        ),
        // A step of an alternative that reads the closure reads the last of those that wait.
        (
            "((D as d -> E where w == b.w as e) or F as f)",
            "def",
            "A1 B2:7/1 B3:8/2 D4 X5:7 F6 E7:0/2 E8:0/1",
            &["b=3 f=6 @6", "b=2 d=4 e=8 @8"],
        ),
        // F and E are read late, past the end of the run, which is kept for them.
        (
            "((D as d -> E as e) or F as f)",
            "def",
            "A1 B2:7 B3:8 D4 X5:7 A90 F6 E7",
            &["b=3 f=6 @6", "b=2 d=4 e=7 @7"],
        ),
        (
            "(F as f or (D as d -> F as e))",
            "def",
            "A1 B2:7 B3:8 D4 X5:7 A90 F6",
            &["b=3 f=6 @6", "b=2 d=4 e=6 @6"],
        ),
        // Every way through an alternative goes on with what the other had let go.
        (
            "((D as d -> each E as e -> G as g) or F as f)",
            "defg",
            "A1 B2:7 B3:8 D4 E5 E6 X7:7 F8 G9",
            &["b=3 f=8 @8", "b=2 d=4 e=5 g=9 @9", "b=2 d=4 e=6 g=9 @9"],
        ),
    ] {
        let steps = format!("A as a -> all B as b -> NOT X where v == b.v -> {or}");
        let mut given = for_each_b(&steps, also, log);
        assert_eq!(given, expected, "{steps}: {log}");
        let mut alone = for_each_b_alone(&steps, also, log);
        given.sort();
        alone.sort();
        assert_eq!(given, alone, "{steps}: {log}, each B alone");
    }
    // The run before the `or` ends whole. It does not see X4.5, which is read after a B that
    // it took since and the copy did not: B2 is over in it all the same, as alone in the log,
    // and so are the B that it took since and the one to come.
    let steps = "A as a -> all B as b -> NOT X where v == b.v
         -> ((E as e and D where w == e.w as d) or F as f)";
    let log = "A1 B2:7 B3:8 D4:0/1 B5:9 X4.5:7 D6:0/2 E7:0/2 F8 B9 F10";
    assert_eq!(for_each_b(steps, "def", log), ["b=3 d=6 e=7 @7"]);
    // And with a B that a `.not()` forbids to the alternative alone, by its D.
    let vpl = "pattern P = A as a -> all B as b -> ((D as d -> E as e) or F as f) within 1m
        stream S = P .each() .not(X where v == b.v and w == d.w)
        .emit(b: b.id, d: d.id, e: e.id, f: f.id)";
    let log = "A1 B2:7 B3:8 D4:0/1 X5:7/1 E6 F7";
    assert_eq!(given(vpl, &named(log)), ["b=3 d=4 e=6 @6"]);
}

/// Where each event of the closure before the `or` has no match of its own, a run ends whole:
/// under `.longest()`, and where the last closure is another.
#[test]
fn an_alternative_ends_the_others_whole_where_the_closure_gives_one_match() {
    let or = "((D as d -> E as e) or F as f)";
    let log = "A1 B2:7 B3:8 D4 X5:7 F6 E7 G8 G9 H10";
    let steps = format!("A as a -> all B as b -> NOT X where v == 7 and w == 1 -> {or}");
    let longest = of_the_and(&steps, ".longest()", "def", log);
    assert_eq!(longest, ["b=[2,3] f=6 @6"]);
    let steps =
        format!("A as a -> all B as b -> NOT X where v == b.v -> {or} -> all G as g -> H as h");
    let given = of_the_and(&steps, ".each()", "defgh", log);
    assert_eq!(given, ["b=3 f=6 g=8 h=10 @10", "b=3 f=6 g=9 h=10 @10"]);
}

/// Past the twenty events of its list, the closure counts those that came before the `and`,
/// and its alias reads the last of them.
#[test]
fn the_closure_counts_the_events_before_the_and_past_its_list() {
    let given = |waits: &str| {
        let vpl = "pattern P = A as a -> all B as b -> (E as c and D where v == c.v as d) within 5m
            stream S = P .longest()
            .emit(n: count(b), last: b.id, d: d.id, more: _kleene_truncated)";
        let bs = |seconds: std::ops::Range<u32>| {
            let bs = seconds.map(|second| format!("B{second}"));
            bs.collect::<Vec<_>>().join(" ")
        };
        let text = format!("A1 {} D24:{waits} {} E27:2 D28:2", bs(2..24), bs(25..27));
        given(vpl, &named(&text))
    };
    assert_eq!(given("2"), ["d=24 last=23 more=2 n=20 @27"]);
    assert_eq!(given("0"), ["d=28 last=26 more=4 n=20 @28"]);
}

/// An absence between the closure and the `and`: past an event that it forbids, only what
/// waited by then can begin the `and`, and the closure is over.
#[test]
fn an_absence_before_the_and_ends_the_closure_where_it_is_broken() {
    let and = "A as a -> all B as b -> NOT X -> (E as c and D where v == c.v as d)";
    let given = |mode, text| of_the_and(and, mode, "cd", text);
    for (text, expected) in [
        ("A1 B2 D3:2 X4 E5:2", vec!["b=[2] c=5 d=3 @5"]),
        ("A1 B2 X3 D4:2 E5:2", vec![]),
        ("A1 B2 D3:0 X4 D5:2 E6:2", vec![]),
        ("A1 B2 D3:2 B4 X5 E6:2", vec!["b=[2] c=6 d=3 @6"]),
        ("A1 B2 D3:0 B4 D5:2 X6 B7 E8:2", vec!["b=[2,4] c=8 d=5 @8"]),
        ("A1 B2 D3:0 B4 D5:2 E6:2", vec!["b=[2,4] c=6 d=5 @6"]),
    ] {
        assert_eq!(given(".longest()", text), expected, "{text}");
    }
    let given = |text| given(".each()", text);
    assert_eq!(
        given("A1 B2 D3:0 B4 D5:2 E6:2"),
        ["b=2 c=6 d=5 @6", "b=4 c=6 d=5 @6"]
    );
    assert_eq!(given("A1 B2 D3:2 B4 X5 E6:2"), ["b=2 c=6 d=3 @6"]);

    // Asked of each event of the closure, it has the closure end at the first that waits.
    let and = "A as a -> all B as b -> NOT X where v == b.v -> (E as c and D where v == c.v as d)";
    let given = |text| of_the_and(and, ".each()", "cd", text);
    let to_come = "A1 B2:7 D3:0 X4:7 B5:8 D6:2 E7:2";
    assert_eq!(given(to_come), [""; 0]);
    let the_other = "A1 B2:7 B3:8 D4:0 X5:7 D6:2 E7:2";
    assert_eq!(given(the_other), ["b=3 c=7 d=6 @7"]);
    let by_then = "A1 B2:7 B3:8 D4:2 X5:7 B6:9 E7:2";
    assert_eq!(given(by_then), ["b=3 c=7 d=4 @7", "b=2 c=7 d=4 @7"]);
}

/// The `and` as an alternative of an `or`: the closure goes on for each alternative.
#[test]
fn an_and_in_an_or_leaves_the_closure_open() {
    let or = "A as a -> all B as b -> ((E as c and D where v == c.v as d) or F as f)";
    let given = |text| of_the_and(or, ".longest()", "cdf", text);
    assert_eq!(given("A1 B2 D3:0 B4 D5:2 E6:2"), ["b=[2,4] c=6 d=5 @6"]);
    assert_eq!(given("A1 B2 D3:0 B4 F5"), ["b=[2,4] f=5 @5"]);
    assert_eq!(given("A1 B2 D3:2 B4 E5:2"), ["b=[2] c=5 d=3 @5"]);
}

/// The closure ends at the first event that the `and` takes by its time, at one time in the
/// order read: also at one that comes late, as it is read or once it has waited.
#[test]
fn the_time_of_the_first_event_of_the_and_ends_the_closure() {
    let and = "A as a -> all B as b -> (E as c and D where v == c.v as d)";
    for (text, b, rest) in [
        ("A1 B2 D3:0 B4 E3.5:2 D5:2", &[2][..], "c=3.5 d=5 @5"),
        ("A1 B2 D3:0 B4 D3.5:2 E5:2", &[2], "c=5 d=3.5 @5"),
        ("A1 B2 D3:0 B5 B6 E5.5:2 D7:2", &[2, 5], "c=5.5 d=7 @7"),
        // The D and the second B are of one time.
        ("A1 B2 D4:2 B4 E5:2", &[2], "c=5 d=4 @5"),
        ("A1 B2 D3:0 B4 D4:2 E5:2", &[2, 4], "c=5 d=4 @5"),
        ("A1 B2 D3:0 B4 E4:2 D5:2", &[2, 4], "c=4 d=5 @5"),
    ] {
        gives_in_every_mode(and, "cd", text, b, rest);
    }
    let of_two = of_the_and(and, ".longest()", "cd", "A1 B2 D2:2 B2 E3:2");
    assert_eq!(of_two, ["b=[2] c=3 d=2 @3"]);
}

/// Where an operand, or a `.not()` that is asked once for the run, reads a field of the
/// closure that can differ from one of its events to the next, the closure ends at the first
/// event that waits. One that its own condition holds to one value leaves it open.
#[test]
fn a_closure_whose_events_are_told_apart_ends_at_an_event_that_waits() {
    let text = "A1 B2:7 D3:0 B4:8 D5:2 E6:2";
    let read = "A as a -> all B as b -> (E as c and D where v == c.v and id > b.id as d)";
    let not = "A as a -> all B as b -> (E as c and D where v == c.v as d)";
    for (steps, mode) in [
        (read, ".longest()"),
        (not, ".longest().not(X where v == b.v)"),
    ] {
        assert_eq!(of_the_and(steps, mode, "cd", text), ["b=[2] c=6 d=5 @6"]);
    }
    let of_one_value = "A as a -> all B where v == a.v as b
        -> (E as c and D where id > c.id - 2 and v == b.v as d)";
    let text = "A1:7 B2:7 D3:7 B4:7 E6 D7:7";
    gives_in_every_mode(of_one_value, "cd", text, &[2, 4], "c=6 d=7 @7");
}

/// An operand can take the alias of the closure again: the name is then its event's, and the
/// closure still holds what came before the `and`.
#[test]
fn an_operand_takes_the_alias_of_the_closure_again() {
    let given = |text: &str| {
        let vpl = "pattern P = A as a -> all B as b -> (E as c and D where v == c.v as b) within 1m
            stream S = P.longest().emit(b: b.id, all: collect(b.id), c: c.id)";
        given(vpl, &named(text))
    };
    assert_eq!(given("A1 B2 D3:2 B4 E5:2"), ["all=[2,3] b=3 c=5 @5"]);
    assert_eq!(given("A1 B2 D3:0 B4 D5:2 E6:2"), ["all=[2,4,5] b=5 c=6 @6"]);
}

/// What a `.not()` or an absence forbids to the run ends it at the `and` too, closure
/// included. One that is asked of each event of the closure has the closure end at the first
/// event that waits, also in an alternative of an `or`.
#[test]
fn what_is_forbidden_beside_the_and_is_asked_as_in_the_closure() {
    let and = "(E as c and D where v == c.v as d)";
    let steps = format!("A as a -> all B as b -> {and}");
    let once = |mode| {
        let mode = format!("{mode}.not(X where v == 9)");
        let given = |text| of_the_and(&steps, &mode, "cd", text);
        let ended = given("A1 B2 D3:0 X4:9 B5 D6:2 E7:2");
        assert_eq!(ended, <[&str; 0]>::default(), "{mode}");
        given("A1 B2 D3:0 X4:8 B5 D6:2 E7:2")
    };
    assert_eq!(once(".longest()"), ["b=[2,5] c=7 d=6 @7"]);
    assert_eq!(once(".subsets()").len(), 3);
    assert_eq!(once("").len(), 2);

    let absent = |absence: &str, text| {
        let steps = format!("A as a -> all B as b -> NOT X {absence} -> {and}");
        of_the_and(&steps, ".each()", "cd", text)
    };
    let plain = absent("", "A1 B2 D3:0 X4 B5 D6:2 E7:2");
    assert_eq!(plain, <[&str; 0]>::default());
    // The `and` begins at the D that waited as the X came, and one of the Bs came before it.
    let read_late = absent("", "A1 B2 D3:2 X4 B2.5 B5 E6:2");
    assert_eq!(read_late, ["b=2 c=6 d=3 @6", "b=2.5 c=6 d=3 @6"]);
    // The D that waited is taken for the B before it, and the closure had ended there.
    let before_the_x = absent("where v == b.v", "A1 B2:7 D3:2 X4:7 B5:8 E6:2 D7:2");
    assert_eq!(before_the_x, ["b=2 c=6 d=3 @6"]);
    let without_an_x = absent("where v == b.v", "A1 B2:7 D3:0 B4:8 D5:2 E6:2");
    assert_eq!(without_an_x, ["b=2 c=6 d=5 @6"]);

    let of_each = |steps: &str, text: &str| {
        let vpl = format!(
            "pattern P = {steps} within 1m
            stream S = P.not(X where v == b.v).emit(b: b.id, c: c.id, d: d.id)"
        );
        given(&vpl, &named(text))
    };
    let of_an_or = format!("A as a -> all B as b -> ({and} or F as f)");
    for steps in [&steps, &of_an_or] {
        let others = of_each(steps, "A1 B2:7 B3:8 D4:0 X5:7 B6:8 D7:2 E8:2");
        assert_eq!(others, ["b=3 c=8 d=7 @8"], "{steps}");
    }
}

/// An `and` after a closure, beside what else a pattern can have: a row for each.
#[test]
fn an_and_after_a_closure_among_other_steps() {
    let and = "(E as c and D where v == c.v as d)";
    let in_a_row = (2..23).map(|second| format!("B{second}"));
    let in_a_row: Vec<String> = in_a_row.collect();
    let more_than_it_lists = format!("A1 {} D23:0 B24 B25 E23.5:2 D27:2", in_a_row.join(" "));
    let rows = [
        // An event that leaves the closure is asked the operand's own condition,
        (
            "all B as b -> (D as c and E where w == c.w as d and B where v == 7 and w == c.w as e)",
            ".longest()",
            "b: collect(b.id), c: c.id, d: d.id, e: e.id",
            "A1:0/0 B2:0/0 E3:0/0 B4:0/0 D5:0/0",
            "",
        ),
        // and where each event is to be taken it is the operand's at once.
        (
            "all B as b -> (D as c and E where w == c.w as d and B where w == c.w as e)",
            ".strict().longest()",
            "b: collect(b.id), c: c.id, d: d.id, e: e.id",
            "A1:0/0 B2:0/0 E3:0/0 B4:0/0 D5:0/0",
            "b=[2] c=5 d=3 e=4 @5",
        ),
        // An X that the absence before the `and` forbids ends the run: the next A begins another.
        (
            &format!("all A as b -> NOT X -> {and}"),
            ".stnm().longest()",
            "a: a.id, b: collect(b.id), c: c.id, d: d.id",
            "A1 A2 D3:2 X4 A5 A6 D7:3 E8:3",
            "a=5 b=[6] c=8 d=7 @8",
        ),
        // An event that has left the closure keeps no step out by its time.
        (
            &format!("all B as b -> {and} -> F as f"),
            ".longest()",
            "b: collect(b.id), c: c.id, d: d.id, f: f.id",
            "A1 B2 D3:2 B4 E3.5:2 F3.7",
            "b=[2] c=3.5 d=3 f=3.7 @3.7",
        ),
        // An operand gives the closure's alias again,
        (
            "all B as b -> (E as c and F as b and D where v == c.v as d) -> G where w == b.w as g",
            ".longest()",
            "c: c.id, d: d.id, g: g.id",
            "A1:0/0 B2:0/0 D3:2/0 B4:0/0 F5:0/5 E6:2/0 G7:0/5",
            "c=6 d=3 g=7 @7",
        ),
        // another closure follows, held to a value of its own,
        (
            "all B as b -> (E as c and D where v == c.v and w >= b.w as d)
                -> all F where w == a.w as f -> G as g",
            ".longest()",
            "b: collect(b.id), c: c.id, d: d.id, g: g.id",
            "A1:0/1 B2:0/1 D3:0/5 B4:0/9 E5:2/0 D6:2/5 F7:0/1 G8:0/0",
            "b=[2] c=5 d=6 g=8 @8",
        ),
        // or a step that reads the event that the match is for, not the last of the list.
        (
            &format!(
                "all B as b -> NOT X where w == b.w -> {and} -> (G where w == b.w as g or H as h)"
            ),
            ".each()",
            "b: b.id, c: c.id, d: d.id, g: g.id",
            "A1:0/0 B2:0/2 B3:0/1 X4:0/1 D5:2/0 B6:0/3 E7:2/0 G8:0/2",
            "b=2 c=7 d=5 g=8 @8",
        ),
        // Once the X has forbidden the only event that waits, a Y ends the run still.
        (
            &format!("all B as b -> NOT X where w == b.w -> NOT Y -> {and}"),
            ".each()",
            "b: b.id, c: c.id, d: d.id",
            "A1:0/0 B2:0/0 D3:0/0 X4:0/0 Y5:0/0 B6:0/1 D7:2/0 E8:2/0",
            "",
        ),
        // Of the events past the list, the closure knows how many there are and the last: where
        // one comes late to the `and`, behind it, that one is not in the count.
        (
            &format!("all B as b -> {and}"),
            ".longest()",
            "last: b.id, c: c.id, d: d.id, more: _kleene_truncated",
            &more_than_it_lists,
            "c=23.5 d=27 last=22 more=2 @27",
        ),
        // An event that the condition of the match refuses waits for nothing: one that leaves the
        // closure leaves nothing of it behind.
        (
            &format!("all B as b -> {and}"),
            ".where(b.w > 5)",
            "b: b.id, c: c.id, d: d.id",
            "A1:0/0 B2:0/9 D3:0/0 B4:0/1 E3.5:2/0 D6:2/0",
            "b=2 c=3.5 d=6 @6",
        ),
        // The last known is one that it comes after, whatever has waited since,
        (
            &format!("all B as b -> {and}"),
            ".longest()",
            "last: b.id, c: c.id, d: d.id, more: _kleene_truncated",
            &more_than_it_lists.replace("B25", "B25 D26:0"),
            "c=23.5 d=27 last=22 more=2 @27",
        ),
        // and the nearest to it, where it waited itself beside others.
        (
            "all B as b -> (E as c and F as f and D where v == c.v as d and D where v == f.v as g)",
            ".longest()",
            "last: b.id, d: d.id, g: g.id, more: _kleene_truncated",
            &format!(
                "A1 {} D22.2:0 B23 D23.2:0 B24 D23.5:2 B25 E27:2 F28:9 D29:9",
                in_a_row.join(" ")
            ),
            "d=23.5 g=29 last=23 more=3 @29",
        ),
    ];
    for (steps, mode, emitted, text, expected) in rows {
        let vpl = format!(
            "pattern P = A as a -> {steps} within 1m\nstream S = P {mode} .emit({emitted})\n"
        );
        let given = given(&vpl, &named(text));
        assert_eq!(given.join(", "), expected, "{vpl}{text}");
    }
}

/// Where a `.not()` asked once for the run reads the closure, an event that waits in the `and`
/// ends it. In an `or`, what comes after is for the other alternatives: that `and` is over with
/// the run that the `.not()` ends, as it is without the `or`.
#[test]
fn an_and_that_ended_its_closure_does_not_begin_again() {
    for steps in [
        "(E as c and D where v == c.v as d)",
        "((E as c and D where v == c.v as d) or F as f)",
    ] {
        let vpl = format!(
            "pattern P = A as a -> all B as b -> {steps} within 1m
            stream S = P.longest().not(X where v == b.v).emit(b: collect(b.id), c: c.id, d: d.id)"
        );
        let given = |text: &str| given(&vpl, &named(text));
        assert_eq!(given("A1 B2:9 D3:2 B4:7 X5:9 D6:2 E7:2"), [""; 0], "{vpl}");
        assert_eq!(
            given("A1 B2:9 D3:2 B4:7 X5:7 D6:2 E7:2"),
            ["b=[2] c=7 d=3 @7"],
            "{vpl}"
        );
    }
}

/// A snapshot taken as an event waits, nothing having come to the closure since, says nothing
/// of the closure, as one of 0.12.0: the closure goes on from there. Once an event has come to
/// the closure it does, and is of version 4: an engine that knows no closure beside an `and`
/// refuses it.
#[test]
fn a_run_of_0_12_0_at_the_and_goes_on_in_its_closure() {
    let vpl = "pattern P = A as a -> all B as b -> (E as c and D where v == c.v as d) within 1m
        stream S = P.longest().emit(b: collect(b.id), c: c.id, d: d.id)";
    let mut before = compile(vpl);
    before.feed_batch(events(&named("A1 B2 D3:0"))).unwrap();
    let snapshot = before.snapshot().unwrap();
    let format = codec::CheckpointFormat::active();
    let written: EngineCheckpoint = codec::deserialize(&snapshot).unwrap();
    let runs = written.sase_states.values();
    let mut runs = runs.flat_map(|sase| &sase.active_runs);
    assert!(runs.all(|run| run.and_had_taken.is_none() && run.and_waiting.len() == 1));
    let mut program = compile(vpl);
    let again = codec::serialize(&written, format).unwrap();
    program.restore(&again).unwrap();
    let rest = program.feed_batch(events(&named("B4 D5:2 E6:2"))).unwrap();
    assert_eq!(shown(&rest), ["b=[2,4] c=6 d=5 @6"]);

    before.feed_batch(events(&named("B4"))).unwrap();
    let since: EngineCheckpoint = codec::deserialize(&before.snapshot().unwrap()).unwrap();
    assert_eq!((written.version, since.version), (3, 4));
}

/// Unchanged by an event that waits: `.strict()`, `all strict` and a trend end at it.
#[test]
fn an_event_that_waits_ends_a_closure_in_a_row_and_a_trend() {
    let and = |all: &str| format!("A as a -> {all} as b -> (E as c and D where v == c.v as d)");
    let given = |all: &str, text| of_the_and(&and(all), ".longest()", "cd", text);
    let text = "A1 B2:1 D3:0 B4:2 E5:2 D6:2";
    assert_eq!(given("all strict B", text), ["b=[2] c=5 d=6 @6"]);
    assert_eq!(given("all B.increasing(v)", text), ["b=[2] c=5 d=6 @6"]);
    assert_eq!(given("all B", text), ["b=[2,4] c=5 d=6 @6"]);
    let strict = |text| of_the_and(&and("all B"), ".longest().strict()", "cd", text);
    assert_eq!(strict("A1 B2 D3:2 E4:2"), ["b=[2] c=4 d=3 @4"]);
    assert_eq!(strict("A1 B2 D3:2 B4 E5:2"), <[&str; 0]>::default());
}

/// Each closure of a pattern lists twenty events of its own. The match says
/// how many its closures took past them.
#[test]
fn each_closure_lists_twenty_events_of_its_own() {
    let vpl = |mode: &str| {
        format!(
            "stream S = A as a -> all B as b -> all C as c -> D as d .within(5m) {mode}
                .emit(b: count(b), c: count(c), from: first(c).v, to: c.v, more: _kleene_truncated)\n"
        )
    };
    let lines = |b, c| {
        let (bs, cs) = (risen("B", 1, b), risen("C", 101, c));
        format!("@0s A {{ v: 0 }}\n{bs}{cs}@200s D {{ v: 0 }}\n")
    };
    for (b, c, matches) in [
        (20, 1, "b=20 c=1 from=101 to=101 @200"),
        (20, 3, "b=20 c=3 from=101 to=103 @200"),
        (20, 20, "b=20 c=20 from=101 to=120 @200"),
        (24, 1, "b=20 c=1 from=101 more=4 to=101 @200"),
        (22, 23, "b=20 c=20 from=101 more=5 to=123 @200"),
    ] {
        assert_eq!(
            given(&vpl(".longest()"), &lines(b, c)),
            [matches],
            "{b} {c}"
        );
    }
    let each: Vec<String> = (1..=3)
        .map(|n| format!("b=20 c={n} from=101 more=1 to={} @200", 100 + n))
        .collect();
    assert_eq!(given(&vpl(".each()"), &lines(21, 3)), each);
}

/// A closure that took more events than it lists has the last it took: a
/// trend ends at its own fall, the next one opens there, and a step reads the
/// last event. The list, and `count()` and the last of the list with it, stop
/// at the twentieth.
#[test]
fn past_its_list_a_closure_knows_its_last_event() {
    let trend = "
        pattern P = all R.increasing(v) as r
        stream S = P
            .emit(n: count(r), from: first(r).v, to: r.v, last: last(r).v, listed: r[r.LEN - 1].v,
                ms: match_duration_ms, more: _kleene_truncated)
    ";
    let lines = risen("R", 1, 30) + "@31s R { v: 5 }\n@32s R { v: 6 }\n@33s R { v: 3 }\n";
    assert_eq!(
        given(trend, &lines),
        [
            "from=1 last=30 listed=20 more=10 ms=29000 n=20 to=30 @31",
            "from=5 last=6 listed=6 ms=1000 n=2 to=6 @33",
        ]
    );

    let step = "
        stream S = Enter as e
            -> all Page as p
            -> Leave where page == p.v as l
            .within(5m)
            .longest()
            .emit(n: count(p), at: p.v, page: l.page, more: _kleene_truncated)
    ";
    let lines = format!(
        "@0s Enter {{ v: 0 }}\n{}@30s Leave {{ page: 20 }}\n@31s Leave {{ page: 25 }}\n",
        risen("Page", 1, 25)
    );
    assert_eq!(given(step, &lines), ["at=25 more=5 n=20 page=25 @31"]);
}

/// A match counts every event it is made of, those a closure took past its
/// list among them, and its rate is that number over its duration. A match of
/// `.each()` has its last closure up to one event of the list, and ends there.
#[test]
fn a_match_counts_each_of_its_events() {
    for n in [19, 20, 21, 146] {
        for (first, bs, before) in [("", 0, 1), ("all B as b -> ", n, 1 + n)] {
            // The second at which each match comes, but for those of a closure
            // that ends the pattern: as it grows, or at the deadline.
            for (end, of_d, at) in [
                ("", 0, None),
                (" -> NOT D", 0, Some(600)),
                (" -> D as d", 1, Some(400)),
            ] {
                let (b, c) = (risen("B", 1, bs), risen("C", 201, n));
                let d = ["", "@400s D { v: 0 }\n"][of_d];
                let lines = format!("@0s A {{ v: 0 }}\n{b}{c}{d}@700s A {{ v: 0 }}\n");
                let matched = |cs: usize, at: usize| {
                    let events = before + cs + of_d;
                    let seconds = if of_d == 1 { 400 } else { 200 + cs };
                    let rate = events as f64 / seconds as f64;
                    let listed = cs.min(20);
                    format!("events={events} listed={listed} ms={seconds}000 rate={rate:?} @{at}")
                };
                let each = (1..=n.min(20)).map(|cs| matched(cs, at.unwrap_or(200 + cs)));
                let longest = matched(n, at.unwrap_or(600));
                for (mode, matches) in [(".each()", each.collect()), (".longest()", vec![longest])]
                {
                    for selection in SELECTIONS {
                        let steps = format!("A as a -> {first}all C as c{end}");
                        let ops = format!(
                            "{selection} {mode} .emit(events: match_count, listed: count(c),
                                ms: match_duration_ms, rate: match_rate)"
                        );
                        for vpl in written(&steps, "10m", &ops) {
                            let given = if n == 21 { given } else { at_once };
                            assert_eq!(given(&vpl, &lines), matches, "{n} {vpl}");
                        }
                    }
                }
            }
        }
    }
}

/// A step may have the name of the closure beside it. A match has the events of
/// both under that name, and it is still one for each event, or for each subset,
/// that the closure alone took.
#[test]
fn a_step_shares_the_name_of_the_closure_beside_it() {
    let of = |steps: &str, mode: &str, types: &str| {
        let emit = ".emit(n: a.x, m: count(a), c: collect(a.x))";
        let vpl = format!("stream S = {steps}\n    .within(1h){mode}\n    {emit}\n");
        let line = |(i, ty)| format!("@{0}s {ty} {{ x: {0} }}\n", i + 1);
        let lines: String = types.chars().enumerate().map(line).collect();
        given(&vpl, &lines)
    };
    let modes = ["", ".longest()", ".subsets()"];
    for mode in modes {
        // The step after it: the closure took one event.
        let after = of("A as z -> all A as a -> B as a", mode, "AAB");
        assert_eq!(after, ["c=[2,3] m=2 n=3 @3"], "{mode}");
        let after = of("A as z -> all A as a -> A as a", mode, "AAAA");
        let twice = ["c=[2,3] m=2 n=3 @3", "c=[3,4] m=2 n=4 @4"];
        assert_eq!(after, twice, "{mode}");
    }
    // The step before it: the first run's closure took two events, the second's
    // one.
    let [each, longest, subsets] =
        modes.map(|mode| of("A as a -> all A as a -> B as b", mode, "AAAB"));
    let whole = ["c=[1,2,3] m=3 n=3 @4", "c=[2,3] m=2 n=3 @4"];
    assert_eq!(longest, whole);
    assert_eq!(each, ["c=[1,2] m=2 n=2 @4", whole[0], whole[1]]);
    let alone = "c=[1,3] m=2 n=3 @4";
    assert_eq!(subsets, [alone, "c=[1,2] m=2 n=2 @4", whole[0], whole[1]]);
}

/// A match of `.subsets()` has a subset of each list, and counts its own
/// events. It says how many came past the lists, as every match does.
#[test]
fn a_subset_counts_its_own_events() {
    let vpl = |first: &str, of_b: &str| {
        format!(
            "pattern P = A as a -> {first}all C as c -> NOT D within 10m
            stream S = P
                .subsets()
                .emit(own: match_count == 1 + count(c){of_b} and match_duration_ms == c.v * 1000,
                    more: _kleene_truncated)\n"
        )
    };
    let lines = |b, c| {
        let (bs, cs) = (risen("B", 1, b), risen("C", 201, c));
        format!("@0s A {{ v: 0 }}\n{bs}{cs}@700s A {{ v: 0 }}\n")
    };
    let (one, two) = (vpl("", ""), vpl("all B as b -> ", " + count(b)"));
    assert_eq!(given(&one, &lines(0, 3)), ["own=true @600"; 7]);
    assert_eq!(given(&two, &lines(2, 3)), ["own=true @600"; 21]);
    for (n, more) in [(19, 0), (20, 0), (21, 1), (146, 126)] {
        for (vpl, lines, more) in [(&one, lines(0, n), more), (&two, lines(n, n), 2 * more)] {
            let own = match more {
                0 => "own=true @600".to_string(),
                more => format!("more={more} own=true @600"),
            };
            let matches = at_once(vpl, &lines);
            assert_eq!(matches.len(), 10_000, "{n} {vpl}");
            assert!(matches.iter().all(|m| *m == own), "{n} {vpl}");
        }
    }
}

/// A match that waits in a window, a restart in between too, has the last
/// event its closure took and the count of those it lists: with the whole
/// list, for the stream that reads it, and without.
#[test]
fn a_match_in_a_window_has_the_last_event_of_its_closure() {
    for reads_the_list in ["", ".where(sum(b.v) > 0)"] {
        let vpl = format!(
            "stream M = A as a -> all B as b -> C as c .within(5m) .longest() {reads_the_list}
             stream S = M
                 .window(2)
                 .aggregate(last: sum(b.v), fields: sum(b_v), n: sum(count(b)))
                 .emit(last: last, fields: fields, n: n)\n"
        );
        let lines = format!(
            "@0s A {{ v: 0 }}\n{}@24s C {{ v: 0 }}\n\
             @25s A {{ v: 0 }}\n@26s B {{ v: 26 }}\n@27s C {{ v: 0 }}\n",
            risen("B", 1, 23)
        );
        assert_eq!(given(&vpl, &lines), ["fields=49.0 last=49.0 n=21.0 @27"]);
    }
}

/// `.increasing()` and `.decreasing()` compare a closure's events with the
/// last it took, whether or not it has a name.
#[test]
fn a_trend_gives_the_same_without_a_name() {
    let lines = "
        @0s A { v: 0 }
        @1s R { v: 1 }
        @2s R { v: 3 }
        @3s R { v: 7 }
        @4s R { v: 5 }
        @5s R { v: 4 }
        @6s R { v: 6 }
        @7s A { v: 9 }
    ";
    let emit = ".emit(n: match_count, ms: match_duration_ms)";
    for (pattern, matches) in [
        ("all R.increasing(v)", vec!["ms=2000 n=3 @4", "ms=0 n=1 @5"]),
        (
            "all R.decreasing(v)",
            vec!["ms=0 n=1 @2", "ms=0 n=1 @3", "ms=2000 n=3 @6"],
        ),
        ("all R.increasing(timestamp)", vec![]),
        ("A as a -> all R.increasing(v)", vec!["ms=3000 n=4 @4"]),
        (
            "A as a -> all R.increasing(v) -> R as c",
            vec!["ms=4000 n=5 @4"],
        ),
        (
            "A as a -> all R.increasing(v) -> all R.decreasing(v) -> R as c",
            vec!["ms=6000 n=7 @6"],
        ),
    ] {
        for name in ["", "r"] {
            let named = |pattern: &str| {
                let mut parts = pattern.split("ing(").enumerate();
                let first = parts.next().unwrap().1.to_string();
                parts.fold(first, |text, (i, part)| {
                    let (field, rest) = part.split_once(')').unwrap();
                    let alias = match name {
                        "" => String::new(),
                        name => format!(" as {name}{i}"),
                    };
                    format!("{text}ing({field}){alias}{rest}")
                })
            };
            for vpl in written(&named(pattern), "1m", emit) {
                assert_eq!(given(&vpl, lines), matches, "{vpl}");
            }
        }
    }
}

/// An absence completes a closure at its deadline as a step completes it when
/// it comes: a match for each event the closure lists, for each subset, or one,
/// with how many events the closure took past them.
#[test]
fn an_absence_completes_a_closure_as_a_step_does() {
    let vpl = |end: &str, mode: &str| {
        format!(
            "pattern P = A as a -> all B as b -> {end} within 1m
            stream S = P {mode} .emit(n: count(b), to: b.v, more: _kleene_truncated)\n"
        )
    };
    let few = format!("@0s A {{ v: 0 }}\n{}", risen("B", 1, 3));
    let many = format!("@0s A {{ v: 0 }}\n{}", risen("B", 1, 25));
    // Time passes on the forbidden type, or the input ends past the deadline.
    for clock in [
        "@70s A { v: 1 }\n",
        "@70s C { v: 1 }\n",
        "@60s C { v: 1 }\n@70s C { v: 1 }\n",
    ] {
        for (mode, few_matches, many_matches) in [
            (".each()", 3, 20),
            (".longest()", 1, 1),
            (".subsets()", 7, 0),
        ] {
            for (lines, count) in [(&few, few_matches), (&many, many_matches)] {
                if count == 0 {
                    continue;
                }
                let absent = given(&vpl("NOT C", mode), &format!("{lines}{clock}"));
                let step = given(&vpl("C as c", mode), &format!("{lines}@60s C {{ v: 1 }}\n"));
                assert_eq!(step.len(), count, "{mode} {step:?}");
                if clock.starts_with("@60s") {
                    // One in the wait: no match.
                    assert_eq!(absent, [""; 0], "{mode} {clock}");
                } else {
                    assert_eq!(absent, step, "{mode} {clock}");
                }
            }
        }
    }
    assert_eq!(
        given(
            &vpl("NOT C", ".longest()"),
            &format!("{many}@70s C {{ v: 1 }}\n")
        ),
        ["more=5 n=20 to=25 @60"]
    );
}

/// Under `.strict()` the event that a closure refuses ends the closure, and
/// the absence after it completes the match as after a step.
#[test]
fn under_strict_an_event_the_closure_refuses_ends_the_closure_alone() {
    let lines = "
        @0s A { v: 0 }
        @1s B { v: 1 }
        @2s B { v: 2 }
        @3s B { v: 0 }
        @4s B { v: 3 }
    ";
    let later = "@70s A { v: 4 }\n";
    let vpl = |closure: &str, end: &str, mode: &str| {
        format!(
            "pattern P = A as a -> {closure} -> {end} within 1m
            stream S = P .strict() {mode} .emit(n: match_count, to: b.v)\n"
        )
    };
    for end in ["NOT C", "NOT C -> NOT D"] {
        for (closure, mode, matches) in [
            (
                "all B where v > 0 as b",
                ".each()",
                vec!["n=2 to=1 @60", "n=3 to=2 @60"],
            ),
            ("all B where v > 0 as b", ".longest()", vec!["n=3 to=2 @60"]),
            ("B where v > 0 as b", "", vec!["n=2 to=1 @60"]),
        ] {
            let vpl = vpl(closure, end, mode);
            assert_eq!(given(&vpl, &format!("{lines}{later}")), matches, "{vpl}");
            // The forbidden event still ends the match.
            let forbidden = format!("{lines}@10s C {{ v: 1 }}\n{later}");
            assert_eq!(given(&vpl, &forbidden), [""; 0], "{vpl}");
        }
    }
}

/// What the guide says of a closure where its list ends, where the step after
/// it starts, and where it has no name.
#[test]
fn a_closure_at_its_edges_gives_what_the_guide_says() {
    let a = "@0s A { v: 0 }\n";
    let falling = (1..=25).map(|s| format!("@{s}s B {{ v: {} }}\n", 126 - s));
    let falling: String = falling.collect();
    let no_time = r#"{"event_type": "B", "v": 99, "timestamp": "no time"}"#;
    for (edge, vpl, lines, matches) in [
        (
            "under .stnm(), an event past the list opens no run",
            "stream S = B as a -> all B as b -> C as c .within(5m) .stnm() .longest()
                .emit(from: a.v, n: count(b), to: b.v)",
            risen("B", 0, 26) + "@30s C { v: 0 }\n",
            vec!["from=0 n=20 to=25 @30"],
        ),
        (
            "a trend rises from the last event of the closure before it",
            "pattern P = A as a -> all B where v > 100 as b -> all B where v > c.v as c within 5m
            stream S = P .longest() .emit(b: b.v, n: count(b), rise: count(c), to: c.v)",
            format!("{a}{falling}@30s B {{ v: 103 }}\n@31s B {{ v: 104 }}\n@32s B {{ v: 1 }}\n"),
            vec!["b=101 n=20 rise=2 to=104 @32"],
        ),
        (
            "an event past the list has no usable time",
            "stream S = A as a -> all B as b -> C as c .within(5m) .longest()
                .emit(ms: match_duration_ms, n: count(b), to: b.v)",
            format!("{a}{}{no_time}\n@40s C {{ v: 0 }}\n", risen("B", 1, 22)),
            vec!["@time_unreadable=true ms=40000 n=20 to=99 @40"],
        ),
        (
            "and the match ends there",
            "stream S = A as a -> all B as b .within(5m) .longest()
                .emit(ms: match_duration_ms, n: count(b), to: b.v)",
            format!("{a}{}{no_time}\n@400s B {{ v: 0 }}\n", risen("B", 1, 22)),
            vec!["@time_unreadable=true n=20 to=99 @300"],
        ),
        (
            "under .stnm(), an event that starts an alternative opens no run",
            "pattern P = B as a -> all B where v <= 5 as b
                -> ((B where v > 5 as c -> D as d) or C as e) within 5m
            stream S = P .stnm() .longest() .emit(from: a.v, n: count(b), to: b.v)",
            risen("B", 0, 2) + "@2s B { v: 7 }\n@3s B { v: 3 }\n@4s C { v: 0 }\n",
            vec!["from=0 n=2 to=3 @4"],
        ),
        (
            "under .strict(), an alternative that an event ended does not start again",
            "pattern P = A as a -> all B as b -> ((B where v > 5 as c -> D as d) or C as e) within 5m
            stream S = P .strict() .longest() .emit(c: c.v, n: count(b))",
            format!("{a}@1s B {{ v: 1 }}\n@2s B {{ v: 6 }}\n@3s B {{ v: 3 }}\n@4s B {{ v: 7 }}\n")
                + "@5s D { v: 0 }\n@6s C { v: 0 }\n",
            vec![],
        ),
        (
            "an `and` keeps the event of an operand that reads the other",
            "pattern P = A as a -> all B as b -> (C as c and D where v == c.v as d) within 5m
            stream S = P .longest() .emit(c: c.v, d: d.v, n: count(b))",
            format!(
                "{a}{}@3s D {{ v: 7 }}\n@4s C {{ v: 7 }}\n",
                risen("B", 1, 2)
            ),
            vec!["c=7 d=7 n=2 @4"],
        ),
        (
            "a trend without a name reads the time of its own events",
            "pattern P = A as a -> all B.increasing(timestamp) -> C as c within 5m
            stream S = P .longest() .emit(events: match_count, ms: match_duration_ms)",
            format!("{a}@2s B {{ v: 0 }}\n@3s B {{ v: 0 }}\n@3s B {{ v: 0 }}\n")
                + "@2500ms B { v: 0 }\n@6s C { v: 0 }\n",
            vec!["events=4 ms=6000 @6"],
        ),
        (
            "a trend without a name needs no `within`",
            "stream S = A as a -> all B.increasing(v) .longest() .emit(events: match_count)",
            format!("{a}{}@4s B {{ v: 0 }}\n", risen("B", 1, 3)),
            vec!["events=4 @4"],
        ),
        (
            "an absence is watched from the closure's first event, once the closure is over too",
            "pattern P = A as a -> all B where v > 0 as b -> NOT C within 5m
            stream S = P .strict() .longest() .emit(n: count(b))",
            format!(
                "{a}{}@4s B {{ v: 0 }}\n@1500ms C {{ v: 0 }}\n",
                risen("B", 1, 3)
            ) + "@400s B { v: 0 }\n@400s C { v: 0 }\n",
            vec![],
        ),
    ] {
        assert_eq!(given(vpl, &lines), matches, "{edge}\n{vpl}");
    }
}

/// The checkpoint of a program, with its runs as v0.11.0 writes them: each event
/// whole wherever a run holds it, the first twenty that its closures took in one
/// list, without the one that brought the run from a closure into the next, and
/// no name for a closure written without one.
fn as_v0_11_0(program: &Program) -> Vec<u8> {
    let snapshot = program.snapshot().unwrap();
    let mut checkpoint: EngineCheckpoint = codec::deserialize(&snapshot).unwrap();
    let events = std::mem::take(&mut checkpoint.events);
    let whole = |held: &mut HeldEvent| {
        if let HeldEvent::At(place) = held {
            *held = HeldEvent::Whole(Box::new(events[*place].clone()));
        }
    };
    checkpoint.version = 2;
    for sase in checkpoint.sase_states.values_mut() {
        let partitions = sase.partitioned_runs.values_mut().flatten();
        for run in sase.active_runs.iter_mut().chain(partitions) {
            let closures = std::mem::take(&mut run.closures);
            // What a closure took: its place among them, and the event's type.
            let taken = |entry: &StackEntryCheckpoint| {
                let HeldEvent::At(place) = entry.event else {
                    unreachable!("a place, in a checkpoint just taken")
                };
                let mut each = closures.iter().map(|closure| closure.events.iter());
                let took = |held: &HeldEvent| matches!(held, HeldEvent::At(at) if *at == place);
                let closure = each.position(|mut held| held.any(took));
                closure.map(|closure| (closure, &events[place].event_type))
            };
            let mut listed = Vec::new();
            let mut before = None;
            for entry in &run.stack {
                let by = taken(entry);
                let from_a_closure = before.is_some() && before != by;
                if by.is_some() && !from_a_closure && listed.len() < 20 {
                    listed.push(entry.event.clone());
                }
                before = by;
            }
            run.captured.retain(|alias, _| !alias.starts_with('#'));
            for entry in &mut run.stack {
                entry.alias = entry.alias.take().filter(|alias| !alias.starts_with('#'));
                whole(&mut entry.event);
            }
            let held = run.captured.values_mut().chain(&mut listed);
            held.for_each(whole);
            run.kleene_events = Some(listed);
        }
    }
    codec::serialize(&checkpoint, codec::CheckpointFormat::active()).unwrap()
}

/// A checkpoint of v0.11.0 says which events a run holds and under which
/// alias, not what each of its closures took. It lists the first twenty that
/// its closures took, has the first event of a closure that follows another on
/// the stack alone, and gives no name to the events of a closure written without
/// one.
#[test]
fn a_run_of_v0_11_0_goes_on_with_what_each_closure_holds() {
    let lines = |b, c| {
        let (bs, cs) = (risen("B", 1, b), risen("C", 101, c));
        format!("@0s A {{ v: 0 }}\n{bs}{cs}")
    };
    for (names, mode, matches) in [
        ((" as b", " as c"), ".longest()", vec!["n=25 @200"]),
        (("", ""), ".longest()", vec!["n=25 @200"]),
        (
            (" as b", " as c"),
            ".each()",
            vec!["n=23 @200", "n=24 @200", "n=25 @200"],
        ),
        (
            ("", ""),
            ".each()",
            vec!["n=23 @200", "n=24 @200", "n=25 @200"],
        ),
    ] {
        let (b, c) = names;
        let vpl = format!(
            "stream S = A as a -> all B{b} -> all C{c} -> D as d .within(5m) {mode}
                .emit(n: match_count, more: _kleene_truncated)\n"
        );
        let mut written = compile(&vpl);
        for event in events(&lines(20, 1)) {
            assert!(written.feed(event).unwrap().is_empty());
        }
        let mut restored = compile(&vpl);
        restored.restore(&as_v0_11_0(&written)).unwrap();
        let mut out = Vec::new();
        for event in events(&(risen("C", 102, 2) + "@200s D { v: 0 }\n")) {
            out.extend(shown(&restored.feed(event).unwrap()));
        }
        assert_eq!(out, matches, "{vpl}");
    }
}

/// A program whose closure reads one key is put back with a run of v0.11.0 that
/// took others: each event waits for its own, as in a run of this version.
#[test]
fn a_run_of_v0_11_0_in_a_program_that_changed_has_each_event_wait_for_its_own() {
    let reading = |condition: &str| {
        format!(
            "stream S = A as a -> all B{condition} as b -> C where k == b.k as c .within(5m) .each()
                .emit(v: b.v, c: c.v)\n"
        )
    };
    let (any, one) = (reading(""), reading(" where k == a.k"));
    let mut before = compile(&any);
    let held = "@0s A { k: 1, v: 0 }\n@1s B { k: 1, v: 1 }\n@2s B { k: 2, v: 2 }\n";
    for event in events(held) {
        assert!(before.feed(event).unwrap().is_empty());
    }
    let [own, of_v0_11_0] = [before.snapshot().unwrap(), as_v0_11_0(&before)].map(|snapshot| {
        let mut restored = compile(&one);
        restored.restore(&snapshot).unwrap();
        let rest = events("@3s C { k: 2, v: 3 }\n@4s C { k: 1, v: 4 }\n").into_iter();
        let given = rest.map(|event| shown(&restored.feed(event).unwrap()));
        given.collect::<Vec<_>>()
    });
    assert_eq!(own, [["c=3 v=2 @3"], ["c=4 v=1 @4"]]);
    assert_eq!(of_v0_11_0, own);
}

/// The step before a closure can read its type under its name, or under none
/// either: its event is not the closure's once the list of the run is full, nor
/// before. Of what a closure read past its list, a run of v0.11.0 says nothing,
/// and the `match_count` of the longest match has not that.
#[test]
fn a_run_of_v0_11_0_with_a_full_list_has_the_event_of_the_step_before_apart() {
    for (read, each) in [(20, 190), (21, 210), (25, 290)] {
        for (mode, results) in [("", each), (".each()", each), (".longest()", read - 1)] {
            let said = mode != ".longest()" || read <= 21;
            let count = if said { "match_count" } else { "0" };
            for (name, emit) in [(" as b", "of: collect(b.v), n: "), ("", "n: ")] {
                let vpl = format!(
                    "stream S = B{name} -> all B{name} -> C as c .within(5m) {mode}
                        .emit({emit}{count})\n"
                );
                let mut never = compile(&vpl);
                for event in events(&risen("B", 1, read)) {
                    assert!(never.feed(event).unwrap().is_empty());
                }
                let mut restored = compile(&vpl);
                restored.restore(&as_v0_11_0(&never)).unwrap();
                let last = &events("@200s C { v: 0 }\n")[0];
                let ends = |program: &mut Program| shown(&program.feed(last.clone()).unwrap());
                let given = ends(&mut never);
                assert_eq!(given.len(), results, "{read} events\n{vpl}");
                assert_eq!(ends(&mut restored), given, "{read} events\n{vpl}");
            }
        }
    }
}

/// The closures of a run of v0.11.0 have what they took, after any event, where
/// a step beside them reads the same type and has no name either, or has the
/// closure's: the run's list, the steps and the conditions tell which is which.
#[test]
fn a_run_of_v0_11_0_has_the_events_of_each_closure_apart() {
    for (steps, fed) in [
        (
            "A as a -> all B where v < 9 -> B where v == 9 -> C as c",
            "A0 B1 B2 B3 B9 C10",
        ),
        (
            "A as a -> all B where v < 5 -> all B where v >= 5 -> C as c",
            "A0 B1 B2 B7 B8 C9",
        ),
        (
            "A as a -> all B where v < 5 -> all B where v >= 5 and v < 9 \
             -> B where v == 9 -> C as c",
            "A0 B1 B2 B7 B8 B9 C10",
        ),
        ("all B as b -> C as b -> D as d", "B1 B2 C3 D4"),
        ("C as b -> all B as b -> D as d", "C1 B2 B3 D4"),
        (
            "all A as a -> B as b -> all B as b -> C as c",
            "A0 A1 B2 B3 B4 C5",
        ),
        (
            "A as a -> (B as b or B as b -> B as b) -> all B as b -> C as c",
            "A0 B1 B2 B3 B4 C5",
        ),
        (
            "all B as b -> B where v == 9 as b -> D as d",
            "B1 B2 B9 D10",
        ),
        (
            "A as a -> all B where v < 3 -> B where v == 3 -> all B where v > 3 -> C as c",
            "A0 B1 B2 B3 B4 B5 C6",
        ),
        (
            "A as a -> all B where v < 9 -> D as d -> all B where v < 9 -> C as c",
            "A0 B1 D2 B3 B4 C5",
        ),
    ] {
        let lines = fed.split(' ').map(|event| {
            let (ty, second) = event.split_at(1);
            format!("@{second}s {ty} {{ v: {second} }}\n")
        });
        let input = events(&lines.collect::<String>());
        for mode in [".each()", ".longest()", ".subsets()"] {
            let emit = if steps.contains(" as b") {
                "n: match_count, of_b: count(b), last: b.v"
            } else {
                "n: match_count"
            };
            let vpl = &written(steps, "5m", &format!("{mode} .emit({emit})"))[0];
            let feed = |program: &mut Program, events: &[Event]| -> Vec<_> {
                let each = events.iter().map(|event| program.feed(event.clone()));
                each.map(|results| shown(&results.unwrap())).collect()
            };
            let whole = feed(&mut compile(vpl), &input);
            assert!(!whole.last().unwrap().is_empty(), "{vpl}");
            for cut in 1..input.len() {
                let mut before = compile(vpl);
                feed(&mut before, &input[..cut]);
                let mut restored = compile(vpl);
                restored.restore(&as_v0_11_0(&before)).unwrap();
                let rest = feed(&mut restored, &input[cut..]);
                assert_eq!(rest, whole[cut..], "after {cut} events\n{vpl}");
            }
        }
    }
}

/// Two events of v0.11.0 that differ in their time alone are two, each with the
/// run that it began.
#[test]
fn two_events_of_v0_11_0_that_differ_in_their_time_alone_are_two() {
    let vpl = "stream S = A as a -> B as b .within(5m) .emit(ms: match_duration_ms)\n";
    let input = events("@0s A { v: 1 }\n@2s A { v: 1 }\n@9s B { v: 1 }\n");
    let mut before = compile(vpl);
    for event in &input[..2] {
        before.feed(event.clone()).unwrap();
    }
    let mut restored = compile(vpl);
    restored.restore(&as_v0_11_0(&before)).unwrap();
    let results = restored.feed(input[2].clone()).unwrap();
    assert_eq!(shown(&results), ["ms=9000 @9", "ms=7000 @9"]);
}
