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

/// An operand of the closure's own type: the closure takes what both would, and the `and`
/// holds what the closure refuses.
#[test]
fn an_operand_of_the_type_of_the_closure_waits_beside_it() {
    let and = "B as a -> all A where v != 0 as b -> (D as d and A where v == d.v as e)";
    let given = |text| of_the_and(and, ".longest()", "de", text);
    assert_eq!(given("B1 A2:2 A3:0 A4:2 D5:2 A6:2"), ["b=[2,4] d=5 e=6 @6"]);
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

/// An event that the closure had taken after the first that the `and` takes leaves the
/// closure, and is offered to the `and`, as those that come next are.
#[test]
fn an_event_that_leaves_the_closure_is_offered_to_the_and() {
    let and = "A as a -> all B as b
        -> (D as c and E where v == c.v as d and B where v >= d.v as e)";
    for (text, b, rest) in [
        ("A1 B2 E3:1 B4:1 D5:1", &[2][..], "c=5 d=3 e=4 @5"),
        // The first of them that the operand takes, or the next to come.
        ("A1 B2 E3:1 B4:0 B5:1 B6:1 D7:1", &[2], "c=7 d=3 e=5 @7"),
        ("A1 B2 E3:1 B4:0 D5:1 B6:1", &[2], "c=5 d=3 e=6 @6"),
        // The `and` begins at the D: the B before it is the closure's.
        ("A1 B2 E3:0 B4:9 D5:5 E6:5 B7:5", &[2, 4], "c=5 d=6 e=7 @7"),
        // It begins at an event that comes late, at hand and one that waited.
        ("A1 B2 E3:0 B4:9 D3.5:5 E5:5", &[2], "c=3.5 d=5 e=4 @5"),
        ("A1 B2 E3:0 B4:9 E3.5:5 D5:5", &[2], "c=5 d=3.5 e=4 @5"),
    ] {
        gives_in_every_mode(and, "cde", text, b, rest);
    }

    // They are asked in the order that they came, among those that waited: of two that an
    // operand would take, the first.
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

/// What `vpl` gives for the events of `text` ([`named`]), and the counters of `losses` that it
/// leaves: of the events past the list of a closure, then of those that a full `and` let go of.
fn with_losses(vpl: &str, text: &str) -> (Vec<String>, u64, u64) {
    let given = given(vpl, &named(text));
    let mut program = compile(vpl);
    program.feed_batch(events(&named(text))).unwrap();
    let losses = program.losses();
    let counted = (losses.closure_events_unasked, losses.and_events_evicted);
    (given, counted.0, counted.1)
}

/// `n` events of a second each from `from` on, all of the type `ty` with `v`, as [`named`]
/// reads them.
fn in_a_row(ty: &str, from: u32, n: u32, v: u32) -> String {
    let words = (from..from + n).map(|second| format!("{ty}{second}:{v} "));
    words.collect()
}

/// Past its twenty the closure lists none: such an event is offered to no operand, and counts
/// while one could take it.
#[test]
fn an_event_past_the_list_that_leaves_the_closure_counts() {
    let vpl = |absence: &str, mode: &str| {
        format!(
            "pattern P = A as a -> all B as b {absence}
                -> (D as c and E where v == c.v as d and B where v >= d.v as e) within 5m
            stream S = P {mode}
                .emit(b: b.id, n: count(b), c: c.id, d: d.id, e: e.id, more: _kleene_truncated)"
        )
    };
    // Of the 24 Bs, B2 stays, the 19 after the E are asked, and four are past the list.
    let text = |first: u32, last: u32| {
        let bs = in_a_row("B", 5, 22, 0);
        format!("A1 B2:0 E3:1 B4:{first} {bs} D27:1 B28:1 B29:{last}")
    };
    let of_the_next = |mode| with_losses(&vpl("", mode), &text(0, 0));
    let expected = vec!["b=2 c=27 d=3 e=28 n=1 @28".to_string()];
    for mode in ["", ".longest()", ".subsets()", ".stnm()"] {
        assert_eq!(of_the_next(mode), (expected.clone(), 4, 0), "{mode}");
        let of_the_first = with_losses(&vpl("", mode), &text(1, 0));
        let taken = vec!["b=2 c=27 d=3 e=4 n=1 @27".to_string()];
        assert_eq!(of_the_first, (taken, 0, 0), "{mode}");
    }
    // Each asked of the absence, they have counted as they came.
    let asked = with_losses(&vpl("-> NOT X where v == b.v", ".each()"), &text(0, 0));
    assert_eq!(asked, (expected, 4, 0));
}

/// A run holds twenty events that wait in its `and`, those that have left the closure among
/// them: past it the oldest leaves.
#[test]
fn the_events_that_leave_the_closure_wait_within_the_cap() {
    let vpl = "pattern P = A as a -> all B as b -> (E as c and D where v == c.v as d and F as f
            and B where v == f.v as e and G where v == f.v as g) within 5m
        stream S = P .emit(b: b.id, c: c.id, d: d.id, e: e.id, f: f.id, g: g.id)";
    let (gs, bs) = (in_a_row("G", 4, 12, 7), in_a_row("B", 16, 12, 7));
    let text = format!("A1 B2:0 D3:2 {gs} {bs} E28:2 F29:7");
    let given = vec!["b=2 c=28 d=3 e=16 f=29 g=8 @29".to_string()];
    assert_eq!(with_losses(vpl, &text), (given, 0, 1));
}

/// A B that comes late, stamped before the last that the closure has taken, is not the
/// closure's and counts as a step out of order, also where the run is at the `and`: unless its
/// condition refuses it, or the `and` holds it for an operand.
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
    // Before the D that waits too, as it was read after the closure's first.
    assert_eq!(late(&steps, &at_the_and("B2.5:1"), &both), 1);
    assert_eq!(late(&steps, &at_the_and("B4:0"), &both), 0);
    // As in the closure.
    let in_it = |b: &str| format!("A1 B2:1 B5:1 {b} D6:2 E7:2");
    assert_eq!(late(&steps, &in_it("B4:1"), &both), 1);
    assert_eq!(late(&steps, &in_it("B4:0"), &both), 0);
    // An operand of its type takes it at last.
    let of_the_type = "A as a -> all B where v > 0 as b -> (E as c and B where v == c.v as d)";
    let held = "A1 B2:1 B3:0 B5:1 B4:2 E7:2";
    assert_eq!(late(of_the_type, held, &["b=2 d=4 @7"]), 0);
}

/// Restored in a program whose closure takes the events of one value, an event taken on other
/// terms waits by itself, and takes no more beside it: each B to come gives one match, in the
/// run that it leaves. At an `and` that holds a D, that run ends when no other waits.
#[test]
fn an_event_set_apart_at_a_restore_takes_no_more_beside_the_and() {
    let vpl = |own: &str| {
        let steps = format!("A as a -> all B {own} as b -> (E as c and D where v == c.v as d)");
        format!("pattern P = {steps} within 1m\nstream S = P.emit(b: b.id, c: c.id, d: d.id)")
    };
    let rest = "B5:7 D6:1 B7:7 D8:2 E9:2";
    let of = |bs: &[u32]| -> Vec<String> {
        let line = |b: &u32| format!("b={b} c=9 d=8 @9");
        bs.iter().map(line).collect()
    };
    for (taken, expected) in [
        // In the closure, then at the `and`, which holds a D.
        ("A1:7 B2:0 B3:7", of(&[2, 3, 5, 7])),
        ("A1:7 B2:0 B3:7 D4:1", of(&[2, 3, 5, 7])),
        ("A1:7 B2:0", of(&[2, 5, 7])),
        ("A1:7 B2:0 D4:1", of(&[2])),
    ] {
        let mut before = compile(&vpl(""));
        before.feed_batch(events(&named(taken))).unwrap();
        let after = vpl("where v == a.v");
        let restarted = |program: &Program| {
            let mut again = compile(&after);
            again.restore(&program.snapshot().unwrap()).unwrap();
            again
        };
        // Then in one go, and with a restart after each event.
        let (mut whole, mut again) = (restarted(&before), restarted(&before));
        let (mut given, mut after_restarts) = (Vec::new(), Vec::new());
        for event in events(&named(rest)) {
            given.extend(shown(&whole.feed(event.clone()).unwrap()));
            after_restarts.extend(shown(&again.feed(event).unwrap()));
            again = restarted(&again);
        }
        for mut given in [given, after_restarts] {
            given.sort();
            assert_eq!(given, expected, "{taken}");
        }
    }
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

    // Asked of each event of the closure, those to come wait for theirs.
    let and = "A as a -> all B as b -> NOT X where v == b.v -> (E as c and D where v == c.v as d)";
    let given = |text| of_the_and(and, ".each()", "cd", text);
    let to_come = "A1 B2:7 D3:0 X4:7 B5:8 D6:2 E7:2";
    assert_eq!(given(to_come), ["b=5 c=7 d=6 @7"]);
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
/// included. Asked of each event of the closure, it leaves the closure open for those to come,
/// also in an alternative of an `or`.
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
    // The D that waited is taken for the B before it, and the B to come has its own.
    let both = absent("where v == b.v", "A1 B2:7 D3:2 X4:7 B5:8 E6:2 D7:2");
    assert_eq!(both, ["b=2 c=6 d=3 @6", "b=5 c=6 d=7 @7"]);

    let of_each = |steps: &str, text: &str| {
        let vpl = format!(
            "pattern P = {steps} within 1m
            stream S = P.not(X where v == b.v).emit(b: b.id, c: c.id, d: d.id)"
        );
        given(&vpl, &named(text))
    };
    let of_an_or = format!("A as a -> all B as b -> ({and} or F as f)");
    for steps in [&steps, &of_an_or] {
        let to_come = of_each(steps, "A1 B2:7 D3:0 X4:7 B5:8 D6:2 E7:2");
        assert_eq!(to_come, ["b=5 c=7 d=6 @7"], "{steps}");
        let others = of_each(steps, "A1 B2:7 B3:8 D4:0 X5:7 B6:8 D7:2 E8:2");
        assert_eq!(others, ["b=3 c=8 d=7 @8", "b=6 c=8 d=7 @8"], "{steps}");
    }
}

/// Under `.each()` each event of the closure waits for an `and` of its own. Once the older ones
/// wait no more, the `and` takes nothing that came before the first that still does: neither
/// what waited there nor what comes late. Where none waits, the closure goes on by itself.
#[test]
fn the_and_takes_nothing_that_came_before_all_the_events_that_wait() {
    const NONE: [&str; 0] = [];
    let and = "(E as c and D where v == c.v as d)";
    let vpl = |absence: &str, not: &str, and: &str, also: &str| {
        format!(
            "pattern P = A as a -> all B as b {absence} -> {and} within 1m
            stream S = P{not}.emit(b: b.id, c: c.id, d: d.id{also})"
        )
    };
    let of_each = vpl("", ".not(X where v == b.v)", and, "");
    let not = |text: &str| given(&of_each, &named(text));
    // The D came before the B that waits.
    let its_own = ["b=4 c=6 d=7 @7"];
    assert_eq!(not("A1 B2:7 D3:2 B4:8 X5:7 E6:2 D7:2"), its_own);
    // Also at its time, when it was read before, and late.
    assert_eq!(not("A1 B2:7 D4:2 B4:8 X5:7 E6:2 D7:2"), its_own);
    assert_eq!(not("A1 B2:7 B4:8 D4:2 X5:7 E6:2"), ["b=4 c=6 d=4 @6"]);
    assert_eq!(not("A1 B2:7 D3:0 B4:8 D3.5:2 X5:7 E6:2 D7:2"), its_own);
    // An E that comes late, once the B before it waits no more.
    let late = "A1 B2:7 D3:0 B4:8 X5:7 E3.5:2 D6:3 E7:3";
    assert_eq!(not(late), ["b=4 c=7 d=6 @7"]);
    // Nothing waits in the `and` any more: the closure goes on by itself, and hides a D that
    // comes late.
    let two = |b: u32| ["4".to_string(), b.to_string()].map(|b| format!("b={b} c=7 d=8 @8"));
    assert_eq!(not("A1 B2:7 D3:2 B4:8 X5:7 B6:8 E7:2 D8:2"), two(6));
    assert_eq!(not("A1 B2:7 D3:0 B4:8 B5:8 X6:7 D4.5:2 E7:2 D8:2"), two(5));
    // The `and` had begun at the D, for the first B: the second has left the closure.
    let begun = "A1 B2:7 D3:2 B4:8 E5:2 X6:7 D7:2";
    assert_eq!(not(begun), ["b=2 c=5 d=3 @5"]);
    // An event can wait while the `and` has another.
    let three = "(E as c and D where v == c.v as d and F where v == d.v as f)";
    let three = vpl("", ".not(X where v == b.v)", three, ", f: f.id");
    let text = "A1 B2:7 F3:2 B4:8 E5:2 X6:7 D7:2 F8:2";
    assert_eq!(given(&three, &named(text)), ["b=4 c=5 d=7 f=8 @8"]);

    // None waits: the closure hides a B that comes late, as where no D waited.
    for d in ["D3:0", ""] {
        let text = format!("A1 B2:7 {d} B4:7 X5:7 B3.5:9 E6:2 D7:2");
        assert_eq!(not(&text), NONE, "{text}");
        let mut program = compile(&of_each);
        program.feed_batch(events(&named(&text))).unwrap();
        assert_eq!(program.losses().sequence_steps_out_of_order, 1, "{text}");
    }

    // Before an absence, what waited by then can have ended it for the older ones.
    let both = ["b=2 c=6 d=3 @6", "b=4 c=6 d=7 @7"];
    let absent = |forbids: &str, text: &str| {
        let absence = format!("-> NOT {forbids}");
        given(&vpl(&absence, "", and, ""), &named(text))
    };
    let same = "X where v == b.v";
    assert_eq!(absent(same, "A1 B2:7 D3:2 B4:8 X5:7 E6:2 D7:2"), both);
    // One that comes late forbids nothing to the Bs after it.
    assert_eq!(absent(same, "A1 B2:7 D3:2 B4:7 X3.5:7 E6:2 D7:2"), both);
    // The event forbidden can be the closure's next, or an operand's.
    let higher = "A1 B2:7 D3:2 B4:9 E6:2 D7:2";
    assert_eq!(absent("B where v > b.v", higher), both);
    let same = "D where v == b.v";
    assert_eq!(absent(same, "A1 B2:7 D3:7 B4:9 E6:7 D7:7"), both);
    assert_eq!(absent(same, "A1 B2:7 D3:7 B4:9 E6:2 D7:2"), its_own);

    // In an alternative of an `or`, the closure goes on beside an `and` where nothing waits.
    let text = "A1 B2:7 D3:0 B4:8 X5:7 B6:8 E7:2 D8:2";
    let or = format!("({and} or F as f)");
    let of_a_not = vpl("", ".not(X where v == b.v)", &or, "");
    let of_an_absence = vpl("-> NOT X where v == b.v", "", &or, "");
    for of_the_or in [of_a_not, of_an_absence] {
        assert_eq!(given(&of_the_or, &named(text)), two(6), "{of_the_or}");
    }

    // Asked once for the run, it had not ended for the B after the D as the X came.
    let once = vpl("-> NOT X", ".not(Y where v == b.v)", and, "");
    let once = |text: &str| given(&once, &named(text));
    assert_eq!(once("A1 B2:7 D3:2 B4:8 X5 Y6:7 E7:2 D8:2"), NONE);
    assert_eq!(once("A1 B2:7 B3:8 D4:2 X5 Y6:7 E7:2"), ["b=3 c=7 d=4 @7"]);
}

/// The closure goes on beside an `and` that held a D when an X ends the wait of all its events:
/// those to come find a D and an E of their own, in an alternative of an `or` as without one.
/// What is read while none waits is for none of them.
#[test]
fn an_and_that_only_held_events_is_open_to_those_of_the_closure_to_come() {
    let and = "(E as c and D where v == c.v as d)";
    let beside_a_step = format!("({and} or F as f)");
    let beside_an_and = format!("((H as h and G where v == h.v as g) or {and})");
    for steps in [and, &beside_a_step, &beside_an_and] {
        let absent = format!("-> NOT X where v == b.v -> {steps} within 1m stream S = P");
        let not = format!("-> {steps} within 1m stream S = P.not(X where v == b.v)");
        for steps in [absent, not] {
            let vpl =
                format!("pattern P = A as a -> all B as b {steps}.emit(b: b.id, c: c.id, d: d.id)");
            let given = |text: &str| given(&vpl, &named(text));
            let its_own = given("A1 B2:7 D3:0 X4:7 B5:8 D6:2 E7:2");
            assert_eq!(its_own, ["b=5 c=7 d=6 @7"], "{vpl}");
            let after_a_d = given("A1 B2:7 D3:0 X4:7 D5:2 B6:8 E7:2 D8:2");
            assert_eq!(after_a_d, ["b=6 c=7 d=8 @8"], "{vpl}");
            let after_an_e = given("A1 B2:7 D3:0 G4:0 X5:7 E6:2 B7:8 D8:2 E9:2");
            assert_eq!(after_an_e, ["b=7 c=9 d=8 @9"], "{vpl}");
        }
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
        // Those of the closure after an event that comes late to the `and` are not in the count.
        (
            &format!("all B as b -> {and}"),
            ".longest()",
            "last: b.id, c: c.id, d: d.id, more: _kleene_truncated",
            &more_than_it_lists,
            "c=23.5 d=27 last=22 more=1 @27",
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

/// What an absence asked of each event forbids to one of them it forbids to that one alone: in
/// an `or` too, each of the others has a match of its own.
#[test]
fn each_event_of_a_closure_has_its_match_of_an_and_in_an_or() {
    let steps = [
        "(E as c and D where v == c.v as d)",
        "((E as c and D where v == c.v as d) or G as g)",
    ];
    for log in [
        "A1 B2:7 D3:1 B4:8 D5:1 X6:7 E7:1",
        "A1 B2:7 B3:8 D4:1 X5:7 E6:1",
        "A1 B2:7 D3:1 B4:8 X5:7 D6:1 E7:1",
    ] {
        let [alone, beside] = steps.map(|steps| {
            let vpl = format!(
                "pattern P = A as a -> all B as b -> NOT X where v == b.v -> {steps} within 1m
                stream S = P.emit(b: b.id, c: c.id, d: d.id)"
            );
            given(&vpl, &named(log))
        });
        assert_eq!(alone.len(), 2, "{log}: {alone:?}");
        assert_eq!(alone, beside, "{log}");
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
    assert!(runs.all(|run| run.and_had_taken.is_empty() && run.and_waiting.len() == 1));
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
