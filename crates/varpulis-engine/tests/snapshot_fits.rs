//! A snapshot is put back whole, or refused with what differs between the
//! program that took it and this one, which goes on as if it had not been
//! handed it. What a changed program can use is put back.

use serde_json::{json, Value};
use varpulis_engine::{CompileOptions, Error, EvalBudget, Program, TimerClock};
use varpulis_runtime::codec::deserialize;
use varpulis_runtime::persistence::EngineCheckpoint;

fn compile(vpl: &str) -> Program {
    let options = CompileOptions::new().timer_clock(TimerClock::EventTime);
    Program::compile_with(vpl, &options).unwrap_or_else(|e| panic!("{vpl}\n{e}"))
}

/// The event of the `nth` second: an `A`, a `B`, an `A`, a `B`, a `C`, for one
/// of two keys.
fn feed(program: &mut Program, nth: i64) -> Vec<String> {
    let event_type = ["A", "B", "A", "B", "C"][nth as usize % 5];
    let event = json!({ "k": nth / 2 % 2, "n": nth, "timestamp": 1000 * nth });
    let emits = program.feed_json(event_type, event.to_string().as_bytes());
    let emits = emits.unwrap().into_iter();
    emits.map(|emit| emit.to_json().to_string()).collect()
}

/// What `program` gives for the events of these seconds.
fn gives(program: &mut Program, seconds: std::ops::Range<i64>) -> Vec<Vec<String>> {
    seconds.map(|nth| feed(program, nth)).collect()
}

/// A snapshot as JSON, whatever codec wrote it.
fn read(program: &Program) -> Value {
    let checkpoint: EngineCheckpoint = deserialize(&program.snapshot().unwrap()).unwrap();
    serde_json::to_value(&checkpoint).unwrap()
}

/// The snapshot of a program after the events of `seconds` seconds.
fn taken(vpl: &str, seconds: i64) -> Value {
    let mut program = compile(vpl);
    gives(&mut program, 0..seconds);
    read(&program)
}

/// What `program` gives for `events`, each of a type, at a second, with its
/// `n`.
fn feed_each(program: &mut Program, events: &[(&str, i64, i64)]) -> Vec<String> {
    let feed = |(event_type, second, n): &(&str, i64, i64)| {
        let event = json!({ "k": 1, "n": n, "timestamp": 1000 * second });
        let emits = program.feed_json(event_type, event.to_string().as_bytes());
        let emits = emits.unwrap().into_iter();
        emits.map(|emit| emit.to_json().to_string())
    };
    events.iter().flat_map(feed).collect()
}

/// The snapshot of a program after `events`.
fn taken_after(vpl: &str, events: &[(&str, i64, i64)]) -> Value {
    let mut program = compile(vpl);
    feed_each(&mut program, events);
    read(&program)
}

fn restored(vpl: &str, snapshot: &Value) -> Program {
    let mut program = compile(vpl);
    let put_back = program.restore(snapshot.to_string().as_bytes());
    put_back.unwrap_or_else(|e| panic!("{e}\n{vpl}\n{snapshot}"));
    program
}

/// Events after which two wait for the `S` of [`TURNS`]: the window that it
/// reads has yet to give what comes before them.
const TWO_WAIT: &[(&str, i64, i64)] = &[("A", 0, 0), ("B", 1, 1), ("B", 11, 11), ("B", 13, 13)];

/// What to do next, which each refusal ends with.
const NEXT: &str = ". Start without it, or feed the events again, as far back as `reach()` says, \
    if it gives a length";

/// The words `vpl` refuses `snapshot` with, but for [`NEXT`]. It is named
/// once, at the start. A program that was handed it goes on as one that never
/// was.
fn refusal(vpl: &str, snapshot: &Value) -> String {
    let (mut handed, mut never) = (compile(vpl), compile(vpl));
    assert_eq!(gives(&mut handed, 0..12), gives(&mut never, 0..12));
    let before = read(&handed);
    let refused = match handed.restore(snapshot.to_string().as_bytes()) {
        Err(refused @ Error::Snapshot(_)) => refused.to_string(),
        other => panic!("{other:?}\n{vpl}\n{snapshot}"),
    };
    assert_eq!(read(&handed), before, "{refused}");
    assert_eq!(gives(&mut handed, 12..40), gives(&mut never, 12..40));
    let end = |program: &mut Program| {
        let emits = program.end_of_input().unwrap().into_iter();
        let emits: Vec<_> = emits.map(|emit| emit.to_json().to_string()).collect();
        (emits, program.losses())
    };
    assert_eq!(end(&mut handed), end(&mut never), "{refused}");
    let differs = refused.strip_prefix("snapshot: ");
    let differs = differs.and_then(|differs| differs.strip_suffix(NEXT));
    let differs = differs.unwrap_or_else(|| panic!("{refused}"));
    assert!(!differs.contains("snapshot"), "{refused}");
    differs.to_string()
}

const SEQUENCE: &str = "\
stream S = A as a
    -> B as b
    -> C as c
    .within(20s)
    .emit(a: a.n)
";

const CLOSURE: &str = "\
stream S = A as a
    -> all B as b
    -> C as c
    .within(20s)
    .longest()
    .emit(a: a.n, b: count(b))
";

const WINDOW: &str = "\
stream W = A
    .window(7s)
    .aggregate(n: count(), last: last(n))
    .emit(n: n, last: last)
";

const JOIN: &str = "\
stream J = join(A, B)
    .on(A.k == B.k)
    .window(7s)
    .emit(a: A.n, b: B.n)
";

const TIMER: &str = "\
stream Beat = timer(5s)
    .emit(ok: true)
";

/// `S` reads the window's result and the `B`s in the order of their times.
const TURNS: &str = "\
stream W = A
    .window(10s)
    .aggregate(n: count())
    .emit(n: n)

stream S = W as w
    -> B as b
    .within(60s)
    .emit(n: w.n, b: b.n)
";

/// A rule edited between the snapshot and the restore, in what the state
/// refers to: the error says of which stream, and what differs.
#[test]
fn a_snapshot_that_the_program_has_no_place_for_is_refused_with_what_differs() {
    const PATTERN: &str = "the pattern of `S` is built another way than when it was taken: a \
        step, its type, its alias or the key changed in the program, or the engine is another \
        version";
    let window = |was: &str, now: &str| {
        format!("the window of `W` was `{was}` when it was taken, and is `{now}` in this program")
    };
    let join = |now: &str| {
        format!(
            "the join `J` was `join(A, B).on(A.k == B.k).window(7s)` when it was taken, and is \
             `{now}` in this program"
        )
    };
    let not_there = |name: &str| {
        format!("it holds the state of a stream `{name}`, which this program does not have")
    };
    for (program, edited, edit, says) in [
        // A step more, a step less.
        (
            SEQUENCE,
            "-> C as c",
            "-> C as c\n    -> A as d",
            PATTERN.to_string(),
        ),
        (SEQUENCE, "\n    -> C as c", "", PATTERN.to_string()),
        (SEQUENCE, "B as b", "B as x", PATTERN.to_string()),
        (SEQUENCE, "-> B as b", "-> all B as b", PATTERN.to_string()),
        (CLOSURE, "all B", "all B.increasing(n)", PATTERN.to_string()),
        (
            SEQUENCE,
            "A as a\n    -> B as b",
            "B as b\n    -> A as a",
            PATTERN.to_string(),
        ),
        (
            SEQUENCE,
            "    .within",
            "    .partition_by(k)\n    .within",
            PATTERN.to_string(),
        ),
        (SEQUENCE, "stream S", "stream Paid", not_there("S")),
        (WINDOW, "stream W", "stream Hits", not_there("W")),
        (WINDOW, "7s", "9s", window("A.window(7s)", "A.window(9s)")),
        (
            WINDOW,
            "7s",
            "7s, sliding: 1s",
            window("A.window(7s)", "A.window(7s, sliding: 1s)"),
        ),
        (
            WINDOW,
            "7s",
            "session: 7s",
            window("A.window(7s)", "A.window(session: 7s)"),
        ),
        (WINDOW, "7s", "7", window("A.window(7s)", "A.window(7)")),
        (
            WINDOW,
            "W = A",
            "W = B",
            window("A.window(7s)", "B.window(7s)"),
        ),
        (
            WINDOW,
            "    .window",
            "    .partition_by(k)\n    .window",
            window("A.window(7s)", "A.partition_by(k).window(7s)"),
        ),
        (
            WINDOW,
            "    .window(7s)\n    .aggregate(n: count(), last: last(n))\n",
            "",
            "it holds the window of `W`, and `W` has none in this program".to_string(),
        ),
        (
            JOIN,
            "7s",
            "9s",
            join("join(A, B).on(A.k == B.k).window(9s)"),
        ),
        (
            JOIN,
            "7s",
            "7s, lag: 1m",
            join("join(A, B).on(A.k == B.k).window(7s, lag: 1m)"),
        ),
        (
            JOIN,
            "join(",
            "left_join(",
            join("left_join(A, B).on(A.k == B.k).window(7s)"),
        ),
        // It keeps no event without its key: some that have the new one alone.
        (
            JOIN,
            "B.k",
            "B.n",
            join("join(A, B).on(A.k == B.n).window(7s)"),
        ),
    ] {
        assert!(program.contains(edited), "{edited}");
        let snapshot = taken(program, 12);
        assert_eq!(refusal(&program.replace(edited, edit), &snapshot), says);
    }

    let snapshot = taken(JOIN, 12);
    assert_eq!(
        refusal(&JOIN.replace('B', "C"), &snapshot),
        join("join(A, C).on(A.k == C.k).window(7s)")
    );
    // What a stream that only filters reads is another type.
    let filter = |program: String| format!("stream F = A\n    .where(n >= 0)\n\n{program}");
    for (program, says) in [
        (
            filter(SEQUENCE.replace("S = A as a", "S = F as a")),
            PATTERN.to_string(),
        ),
        (
            filter(WINDOW.replace("W = A", "W = F")),
            window("A.window(7s)", "C.window(7s)"),
        ),
        (
            filter(JOIN.replace('A', "F")),
            join("join(stream F = C, B).on(F.k == B.k).window(7s)")
                .replace("join(A, B).on(A.k", "join(stream F = A, B).on(F.k"),
        ),
    ] {
        let edited = program.replace("F = A", "F = C");
        assert_eq!(refusal(&edited, &taken(&program, 12)), says);
    }
    // Its name is there, and what it does is another thing.
    for (then, now, says) in [
        (
            SEQUENCE.to_string(),
            "stream S = A\n    .emit(n: n)\n".to_string(),
            "it holds matches of the pattern of `S`, and `S` has no pattern in this program",
        ),
        (
            JOIN.to_string(),
            "stream J = A\n    .emit(n: n)\n".to_string(),
            "it holds the events that the join `J` kept, and `J` joins nothing in this program",
        ),
        (
            WINDOW.to_string(),
            JOIN.replace('J', "W"),
            "it holds the window of `W`, and `W` is a join in this program",
        ),
        (
            JOIN.replace('J', "W"),
            WINDOW.to_string(),
            "it holds the events that the join `W` kept, and `W` joins nothing in this program",
        ),
    ] {
        assert_eq!(refusal(&now, &taken(&then, 12)), says);
    }
}

/// A match whose events fit its steps in more than one way: an `and` whose
/// two operands take the first of them, an alias on an operand and on an
/// alternative.
#[test]
fn a_match_that_its_events_give_in_two_ways_is_put_back() {
    for (steps, emit, word) in [
        ("((B or A where n > 5) and A) -> D as d", "d: d.n", "ABD"),
        (
            "(A as a and C as c) -> (A as a or B as b) -> all D.increasing(n) as d -> E as e",
            "a: a.n, b: b.n, c: c.n, n: count(d), e: e.n",
            "ACABDDE",
        ),
    ] {
        let vpl = format!("pattern P = {steps} within 60s\n\nstream S = P\n    .emit({emit})\n");
        let events = word.char_indices().map(|(at, _)| at);
        let events: Vec<_> = events
            .map(|at| (&word[at..=at], at as i64, at as i64))
            .collect();
        let (before, last) = events.split_at(events.len() - 1);
        let mut never = compile(&vpl);
        assert!(feed_each(&mut never, before).is_empty(), "{vpl}");
        let results = feed_each(&mut never, last);
        assert!(!results.is_empty(), "{vpl}");
        for cut in 1..events.len() {
            let mut back = restored(&vpl, &taken_after(&vpl, &events[..cut]));
            assert_eq!(
                feed_each(&mut back, &events[cut..]),
                results,
                "{vpl}\ncut {cut}"
            );
        }
    }
}

/// An outer join holds, with its events, which of them it is to give alone.
#[test]
fn an_outer_join_is_put_back_with_what_it_is_to_give_alone() {
    let of_kind = |kind: &str| JOIN.replace("join(", &format!("{kind}("));
    let written = |kind: &str| format!("`{kind}(A, B).on(A.k == B.k).window(7s)`");
    let left = of_kind("left_join");
    // The `B` is that of the last `A`.
    let events = [("A", 0, 0), ("A", 1, 1), ("B", 2, 2)];
    let after = [("B", 3, 3), ("A", 4, 4), ("B", 30, 30)];
    let waits = taken_after(&left, &events);
    assert_eq!(waits["version"], 3);
    let mut never = compile(&left);
    feed_each(&mut never, &events);
    let given = feed_each(&mut restored(&left, &waits), &after);
    assert_eq!(given, feed_each(&mut never, &after));
    let is_alone = |given: &[String]| given.iter().any(|one| one.contains("\"a\":0"));
    assert!(is_alone(&given), "{given:?}");

    for kind in ["join", "right_join", "full_join"] {
        assert_eq!(
            refusal(&of_kind(kind), &waits),
            format!(
                "the join `J` was {} when it was taken, and is {} in this program",
                written("left_join"),
                written(kind)
            )
        );
    }
    // One without a shape says which side its join kept, by what it was to give
    // alone.
    let mut no_shape = waits.clone();
    no_shape["join_states"]["J"]["shape"] = json!(null);
    let of_side = |source: &str, kind: &str| {
        format!(
            "an event of `{source}` waits in it to come out of the join `J` alone, and `J` is {} \
             in this program",
            written(kind)
        )
    };
    for kind in ["join", "right_join"] {
        assert_eq!(refusal(&of_kind(kind), &no_shape), of_side("A", kind));
    }
    let given = feed_each(&mut restored(&of_kind("full_join"), &no_shape), &after);
    assert!(is_alone(&given), "{given:?}");

    // An event that the join has let go of, and holds for this alone.
    let mut let_go = waits;
    let join = &mut let_go["join_states"]["J"];
    assert_eq!(join["unmatched"], json!([{ "source": "A", "event": 0 }]));
    join["buffers"] = json!({});
    let_go["events"].as_array_mut().unwrap().truncate(1);
    let given = feed_each(&mut restored(&left, &let_go), &after[2..]);
    assert!(is_alone(&given), "{given:?}");
    assert_eq!(
        refusal(SEQUENCE, &let_go),
        "it holds the state of a stream `J`, which this program does not have"
    );
    let mut undated = let_go.clone();
    undated["events"][0]["timestamp_ns"] = json!(null);
    undated["events"][0]["timestamp_ms"] = json!(i64::MAX);
    assert_eq!(
        refusal(&left, &undated),
        "it was changed since it was taken: what `J` had to join is not as it was written"
    );
    let mut twice = let_go.clone();
    let alone = twice["join_states"]["J"]["unmatched"].as_array_mut();
    let alone = alone.unwrap();
    alone.push(alone[0].clone());
    assert_eq!(
        refusal(&left, &twice),
        "it was changed since it was taken: what `J` had to join is not as it was written"
    );
    let_go["join_states"]["J"]["unmatched"][0]["source"] = json!("B");
    assert_eq!(refusal(&left, &let_go), of_side("B", "left_join"));
}

/// A rule that holds nothing as the snapshot is taken is removed, or changed:
/// what the others hold is put back, and it starts as one that is added does.
/// Once it holds an event it is refused.
#[test]
fn a_rule_that_holds_nothing_can_be_removed_or_changed() {
    let kept = SEQUENCE.replace("20s", "10m");
    // The end of a window comes by the time of an event that it does not take.
    const CLOSED: &[(&str, i64, i64)] = &[("X", 1, 1), ("X", 30, 0)];
    const TWO: &[(&str, i64, i64)] = &[("X", 1, 1), ("Y", 2, 2)];
    let window = |of: &str| {
        let aggregate = "    .aggregate(n: count())\n    .emit(n: n)\n";
        format!("stream R = X\n    .where(n > 0)\n{of}{aggregate}")
    };
    let sequence = "stream R = X as x\n    -> Y as y\n    .within(9s)\n    .emit(n: x.n)\n";
    let matches = |of: &str| {
        let window = format!("{of}    .aggregate(n: count())\n    .emit(n: n)");
        sequence.replace("    .emit(n: x.n)", &window)
    };
    let join = "stream R = join(X, Y)\n    .on(X.k == Y.k)\n    .window(9s)\n    .emit(n: X.n)\n";
    for (rule, edited, edit, read_before) in [
        (sequence.to_string(), "Y as y", "Z as y", TWO),
        (
            sequence.replace("X as x", "X as x\n    -> all Z as z"),
            "all Z as z",
            "Z as z",
            &[("X", 1, 1), ("Z", 2, 2), ("Y", 3, 3)],
        ),
        (
            sequence.replace("    .within", "    .partition_by(k)\n    .within"),
            "(k)",
            "(n)",
            TWO,
        ),
        (matches("    .window(1)\n"), "Y as y", "Z as y", TWO),
        (
            matches("    .window(9s)\n").replace("X as x", "X where n > 0 as x"),
            "Y as y",
            "Z as y",
            &[("X", 1, 1), ("Y", 2, 2), ("X", 12, 0), ("Y", 13, 0)],
        ),
        (window("    .window(9s)\n"), "9s", "20s", CLOSED),
        (window("    .window(9s, sliding: 3s)\n"), "3s", "1s", CLOSED),
        (
            window("    .window(session: 9s)\n"),
            "session: 9s",
            "9s",
            CLOSED,
        ),
        (
            window("    .partition_by(k)\n    .window(9s)\n"),
            "(k)",
            "(n)",
            CLOSED,
        ),
        (
            window("    .window(2)\n"),
            "2",
            "3",
            &[("X", 1, 1), ("X", 2, 2)],
        ),
        (join.to_string(), "9s", "20s", &[]),
        (join.to_string(), "Y.k", "Y.n", &[]),
        (join.replace("join(", "left_join("), "left_", "full_", &[]),
    ] {
        let with = |rule: &str| format!("{kept}\n{rule}");
        let (before, gone) = (with(&rule), kept.clone());
        assert!(rule.contains(edited), "{rule}");
        let changed = with(&rule.replace(edited, edit));
        for events in [&[], read_before] {
            let events = [&[("A", 0, 0)], events].concat();
            let snapshot = taken_after(&before, &events);
            // The rule as it was takes back what it had read, too.
            assert_eq!(read(&restored(&before, &snapshot)), snapshot, "{before}");
            for now in [&gone, &changed] {
                let mut back = restored(now, &snapshot);
                let mut added = restored(now, &taken_after(&kept, &events));
                let (part, afresh) = (read(&back), read(&compile(now)));
                for part_of in ["sase_states", "window_states", "join_states"] {
                    assert_eq!(part[part_of]["R"], afresh[part_of]["R"], "{now}");
                }
                let after = [
                    ("B", 31, 31),
                    ("X", 32, 1),
                    ("Y", 33, 1),
                    ("Z", 34, 1),
                    ("C", 35, 35),
                    ("X", 36, 1),
                    ("Y", 37, 1),
                    ("X", 38, 1),
                    ("X", 39, 1),
                    ("X", 70, 0),
                    ("Z", 71, 0),
                ];
                let given = feed_each(&mut back, &after);
                let of = |stream: &str| given.iter().filter(|one| one.contains(stream)).count();
                assert_eq!(of("\"S\""), 1, "{now}: {given:?}");
                assert_eq!(of("\"R\"") > 0, *now == changed, "{now}: {given:?}");
                assert_eq!(given, feed_each(&mut added, &after), "{now}");
            }
        }

        let holds = taken_after(&before, &[("A", 0, 0), ("X", 1, 1)]);
        assert_eq!(
            refusal(&gone, &holds),
            "it holds the state of a stream `R`, which this program does not have"
        );
        assert!(refusal(&changed, &holds).contains("`R`"), "{changed}");
        // What another rule holds is refused as ever.
        let other = taken_after(&before, &[("A", 0, 0)]);
        assert!(refusal(&before.replace("B as b", "C as b"), &other).contains("`S`"));
    }

    // No match had begun, and one is in the window behind the pattern: none of
    // another pattern comes after it.
    let counted = matches("    .window(2)\n");
    let one = taken_after(&counted, TWO);
    assert_eq!(one["sase_states"]["R"]["active_runs"], json!([]));
    let another = refusal(&counted.replace("Y as y", "Z as y"), &one);
    let says = "the pattern of `R` is built another way than when it was taken";
    assert!(another.starts_with(says), "{another}");
    assert_eq!(
        refusal(&window("    .window(2)\n"), &one),
        "it holds matches of the pattern of `R`, and `R` has no pattern in this program"
    );
    assert_eq!(
        refusal(&counted.replace("(2)", "(3)"), &one),
        "the window of `R` was `.window(2)` when it was taken, and is `.window(3)` in this program"
    );
    // The window alone holds nothing: another one has the match that had begun.
    let each = matches("    .window(1)\n");
    let begun = taken_after(&each, &[TWO, &[("X", 3, 3)]].concat());
    let mut by_two = restored(&each.replace("(1)", "(2)"), &begun);
    let given = feed_each(&mut by_two, &[("Y", 4, 4), ("X", 5, 5), ("Y", 6, 6)]);
    assert_eq!(given.len(), 1, "{given:?}");
    assert!(given[0].contains("\"n\":2"), "{given:?}");
}

/// Events wait for `S`, and none for `R`, which reads what `S` gives: the
/// snapshot says how far it had read.
#[test]
fn a_rule_that_nothing_waits_for_can_be_removed_or_changed() {
    let rule = "\nstream R = S as s\n    -> C as c\n    .within(60s)\n    .emit(n: s.n, c: c.n)\n";
    let below = format!("{TURNS}{rule}");
    let snapshot = taken_after(&below, TWO_WAIT);
    let inboxes = &snapshot["waiting"]["streams"];
    assert_eq!(inboxes["S"]["items"].as_array().map(Vec::len), Some(2));
    assert_eq!(inboxes["R"]["items"], json!([]));
    assert_eq!(read(&restored(&below, &snapshot)), snapshot);
    let mut cut = snapshot.clone();
    let inboxes = cut["waiting"]["streams"].as_object_mut();
    inboxes.unwrap().remove("R");
    assert!(refusal(&below, &cut).starts_with("it is not whole"));

    let after = [("A", 14, 14), ("D", 15, 15), ("C", 16, 16), ("A", 30, 30)];
    let another_step = below.replace("-> C as c", "-> D as c");
    let reads_none = below.replace("R = S as s", "R = A as s");
    let all_four: &[&str] = &["W", "S", "R", "W"];
    for (now, results) in [
        (&*below, all_four),
        (&*another_step, all_four),
        (&*reads_none, all_four),
        (TURNS, &["W", "S", "W"]),
    ] {
        let mut back = restored(now, &snapshot);
        let mut added = restored(now, &taken_after(TURNS, TWO_WAIT));
        let read_by = |program: &Program| read(program)["waiting"]["streams"]["R"].clone();
        assert_eq!(read_by(&back) == read_by(&added), now != below, "{now}");
        let given = feed_each(&mut back, &after);
        assert_eq!(given, feed_each(&mut added, &after), "{now}");
        let of = |emit: &String| -> Value {
            let emit: Value = serde_json::from_str(emit).unwrap();
            emit["event_type"].clone()
        };
        assert_eq!(given.iter().map(of).collect::<Vec<_>>(), results, "{now}");
    }

    // A pattern goes on where it had read, whatever window comes behind it.
    let counted = "    .window(2)\n    .aggregate(n: count())\n    .emit(n: n)\n";
    let counted = below.replace("    .emit(n: s.n, c: c.n)\n", counted);
    let snapshot = taken_after(&counted, TWO_WAIT);
    let by_three = restored(&counted.replace("(2)", "(3)"), &snapshot);
    assert_eq!(read(&by_three)["waiting"], snapshot["waiting"]);

    // `S` had stopped waiting for a type, until its clock moves: that of a type
    // that nobody reads does not, and `S` waits again.
    let mut stopped = taken_after(TURNS, TWO_WAIT);
    stopped["waiting"]["streams"]["S"]["stopped"] = json!(["W", null]);
    let (window, _) = TURNS.split_once("\n\n").unwrap();
    let by_another = format!("{window}\n\n{}", TURNS.replace('W', "V"));
    for (now, stops) in [(TURNS, json!(["W", null])), (&by_another, Value::Null)] {
        let waiting = &read(&restored(now, &stopped))["waiting"]["streams"]["S"];
        assert_eq!(waiting["stopped"], stops, "{now}");
        assert_eq!(waiting["items"].as_array().map(Vec::len), Some(2), "{now}");
    }
}

/// A timer goes on by its schedule. One that has another period, or that was
/// not there, starts at the time of the snapshot; one that is gone costs the
/// others nothing.
#[test]
fn a_timer_keeps_its_schedule_while_it_has_its_period() {
    // Started at 0, fired at 5 and 10, and at 11 as the snapshot is taken.
    let snapshot = taken(TIMER, 12);
    let fires = |vpl: &str, snapshot: &Value| -> Vec<String> {
        let given = gives(&mut restored(vpl, snapshot), 12..40).concat();
        let at = |emit: &String| {
            let emit: Value = serde_json::from_str(emit).unwrap();
            emit["timestamp"].as_str().unwrap()[17..19].to_string()
        };
        given.iter().map(at).collect()
    };
    let slower = TIMER.replace("5s", "8s");
    let another = TIMER.replace("Beat", "Tick");
    assert_eq!(fires(TIMER, &snapshot), ["15", "20", "25", "30", "35"]);
    assert_eq!(fires(&slower, &snapshot), ["19", "27", "35"]);
    assert_eq!(fires(&another, &snapshot), ["16", "21", "26", "31", "36"]);
    // A snapshot of an earlier version does not say the period.
    let mut older = snapshot;
    let timers = older["timers"].as_object_mut().unwrap();
    assert_eq!(
        timers.remove("every_ns"),
        Some(json!({ "Timer_Beat": 5_000_000_000_i64 }))
    );
    assert_eq!(fires(TIMER, &older), ["15", "20", "25", "30", "35"]);
    assert_eq!(fires(&slower, &older), ["15", "23", "31", "39"]);

    let beside = taken(&format!("{SEQUENCE}\n{TIMER}"), 7);
    let given = gives(&mut restored(SEQUENCE, &beside), 7..12);
    assert_eq!(
        given,
        gives(&mut restored(SEQUENCE, &taken(SEQUENCE, 7)), 7..12)
    );
    assert!(!given.concat().is_empty());
}

/// The same edits on a snapshot that says neither how its patterns are built
/// nor what its windows and its joins are, as those of earlier versions: it is
/// judged by what it holds.
#[test]
fn an_older_snapshot_is_judged_by_what_it_holds() {
    const RUN: &str = "the pattern of `S` is not the one that it was taken with: a match that \
        had begun has no place in it";
    let older = |vpl: &str| {
        let mut snapshot = taken(vpl, 12);
        for (states, said) in [
            ("sase_states", "layout"),
            ("window_states", "shape"),
            ("join_states", "shape"),
        ] {
            for state in snapshot[states].as_object_mut().unwrap().values_mut() {
                state.as_object_mut().unwrap().remove(said);
            }
        }
        snapshot
    };
    let goes_on = |vpl: &str, snapshot: &Value| {
        let (mut never, mut back) = (compile(vpl), compile(vpl));
        gives(&mut never, 0..12);
        back.restore(snapshot.to_string().as_bytes()).unwrap();
        assert_eq!(gives(&mut back, 12..40), gives(&mut never, 12..40));
    };
    let keyed = SEQUENCE.replace("    .within", "    .partition_by(k)\n    .within");
    let count = WINDOW.replace("7s", "7");
    let by_key = WINDOW.replace("    .window", "    .partition_by(k)\n    .window");
    for (then, now, says) in [
        (SEQUENCE, &*SEQUENCE.replace("\n    -> C as c", ""), RUN),
        (SEQUENCE, &*SEQUENCE.replace("B as b", "B as x"), RUN),
        (
            SEQUENCE,
            &*keyed,
            "the pattern of `S` had another key when it was taken, and has `k` in this program",
        ),
        (
            &*keyed,
            SEQUENCE,
            "the pattern of `S` had another key when it was taken, and has none in this program",
        ),
        (
            &*count,
            &*WINDOW.replace("7s", "3"),
            "the window of `W` held 5 events when it was taken, and is `A.window(3)` in this \
             program",
        ),
        (
            &*by_key,
            WINDOW,
            "the window of `W` was one for each key when it was taken, and is `A.window(7s)` in \
             this program",
        ),
        (
            JOIN,
            &*JOIN.replace("7s", "9s"),
            "the join `J` was `join(A, B).on(A.k == B.k).window(7s)` when it was taken, and is \
             `join(A, B).on(A.k == B.k).window(9s)` in this program",
        ),
        (
            JOIN,
            &*JOIN.replace("B.k", "B.n"),
            "the join `J` was `join(A, B).on(A.k == B.k).window(7s)` when it was taken, and is \
             `join(A, B).on(A.k == B.n).window(7s)` in this program",
        ),
        (
            JOIN,
            &*JOIN.replace('B', "C"),
            "the join `J` was `join(A, B).on(A.k == B.k).window(7s)` when it was taken, and is \
             `join(A, C).on(A.k == C.k).window(7s)` in this program",
        ),
    ] {
        assert_eq!(refusal(now, &older(then)), says, "{now}");
        // And the program it was taken with goes on from it.
        goes_on(then, &older(then));
    }

    // v0.11.0 can leave out the key of a source.
    let mut one_key = older(JOIN);
    one_key["join_states"]["J"]["join_keys"] = json!({ "B": "k" });
    goes_on(JOIN, &one_key);
}

/// What a rule does with its events can change between the snapshot and the
/// restore: what was begun goes on, under the rule as it is now.
#[test]
fn a_rule_that_changed_in_no_part_of_its_state_goes_on() {
    // What the program `vpl`, edited, gives for the events of `seconds`, put
    // back where it was once it had read seven.
    let after = |vpl: &str, edited: &str, edit: &str, seconds| -> Vec<Value> {
        assert!(vpl.contains(edited), "{edited}");
        let mut program = compile(&vpl.replace(edited, edit));
        let snapshot = taken(vpl, 7).to_string();
        program.restore(snapshot.as_bytes()).unwrap();
        let results = gives(&mut program, seconds).concat().into_iter();
        let fields = |text: String| {
            let mut result: Value = serde_json::from_str(&text).unwrap();
            result.as_object_mut().unwrap().remove("timestamp");
            result
        };
        results.map(fields).collect()
    };

    const THREE: &str = "\
stream S = A as a
    -> B as b
    -> C where n > 0 as c
    .within(20s)
    .emit(a: a.n, c: c.n)
";
    let same = after(THREE, "n > 0", "n > 0", 7..10);
    assert!(!same.is_empty());
    assert_eq!(after(THREE, "n > 0", "n > 8", 7..10), same);
    assert!(after(THREE, "n > 0", "n > 9", 7..10).is_empty());
    let pairs = same.iter();
    let pairs = pairs.map(|one| json!({ "event_type": "S", "pair": [one["a"], one["c"]] }));
    assert_eq!(
        after(THREE, "a: a.n, c: c.n", "pair: [a.n, c.n]", 7..10),
        pairs.collect::<Vec<_>>()
    );
    // What was begun keeps the deadline that it had.
    let later = after(THREE, "20s", "1m", 30..45);
    assert!(!later.is_empty());
    assert!(later.iter().all(|one| one["a"].as_i64() >= Some(30)));

    // So does a match under another mode, by another constant, or with another
    // time for late events.
    for (edited, edit) in [
        ("    .within", "    .stnm()\n    .within"),
        ("    .within", "    .subsets()\n    .within"),
        (
            "    .within",
            "    .watermark(out_of_order: 3s)\n    .within",
        ),
        ("    .within", "    .allowed_lateness(3s)\n    .within"),
    ] {
        assert_eq!(after(THREE, edited, edit, 7..10), same, "{edit}");
    }
    // Under `.strict()` the event that comes between ends it.
    assert_eq!(
        after(THREE, "    .within", "    .strict()\n    .within", 7..10),
        [json!({ "event_type": "S", "a": 7, "c": 9 })]
    );
    // A condition after the pattern comes, or goes. One that comes ends the
    // match begun with the `A` of 5 s and the `B` of 6 s, if it refuses either.
    const NAMED: &str = "\
pattern P = A as a -> B as b -> C as c within 20s

stream S = P
    .emit(a: a.n, c: c.n)
";
    for (condition, comes, goes) in [
        ("c.n > 8", &[5, 7][..], &[0, 2, 5, 7][..]),
        ("c.n > 9", &[], &[0, 2, 5, 7]),
        ("b.n > 5 and c.n > a.n", &[5, 7], &[0, 2, 5, 7]),
        ("b.n > 6", &[7], &[0, 2, 5, 7]),
        ("a.n > 4", &[5, 7], &[5, 7]),
        ("a.n > 5 and b.n > 0", &[7], &[7]),
    ] {
        for vpl in [THREE, NAMED] {
            let with = format!("    .where({condition})\n    .emit");
            let conditioned = vpl.replace("    .emit", &with);
            let of = |given: Vec<Value>| -> Vec<i64> {
                assert!(given.iter().all(|one| one["c"] == json!(9)), "{given:?}");
                given.iter().filter_map(|one| one["a"].as_i64()).collect()
            };
            assert_eq!(of(after(vpl, "    .emit", &with, 7..10)), comes, "{with}");
            let gone = after(&conditioned, &with, "    .emit", 7..10);
            assert_eq!(of(gone), goes, "{with}, gone");
        }
    }

    let by_constant = format!("const LEAST = 0\n\n{}", THREE.replace("n > 0", "n > LEAST"));
    assert_eq!(after(&by_constant, "= 0", "= 1", 7..10), same);
    assert!(after(&by_constant, "= 0", "= 9", 7..10).is_empty());

    // An `.on()` says the same whichever side comes first.
    let joined = after(JOIN, "A.k == B.k", "A.k == B.k", 7..10);
    assert!(!joined.is_empty());
    assert_eq!(after(JOIN, "A.k == B.k", "B.k == A.k", 7..10), joined);

    // What has been let in, and what a stream has given, stays as it was.
    let over = WINDOW.replace("W = A", "W = F");
    let filter = format!("stream F = A\n    .where(n >= 0)\n\n{over}");
    let select = format!("stream F = A\n    .select(k: k, n: n)\n\n{over}");
    for (program, edited, edit) in [
        (&filter, "n >= 0", "n > 5"),
        (&select, "n: n)\n\n", "n: n * 2)\n\n"),
        // The window reads the events of `A`, by any name of what filters them.
        (&filter, "F", "G"),
    ] {
        assert_eq!(
            after(program, edited, edit, 7..10),
            [json!({ "event_type": "W", "n": 3, "last": 5 })],
            "{edit}"
        );
    }

    // The window has its events, and gives its result a time later.
    for edit in [".watermark(out_of_order: 2s)", ".allowed_lateness(2s)"] {
        let edit = format!("7s)\n    {edit}\n");
        let closed = after(WINDOW, "7s)\n", &edit, 7..13);
        let first = json!({ "event_type": "W", "n": 3, "last": 5 });
        assert_eq!(closed.first(), Some(&first), "{edit}");
    }

    // The window has its events for another aggregate.
    let closed = json!({ "event_type": "W", "n": 7.0, "last": 5 });
    let sum = after(WINDOW, "n: count()", "n: sum(n)", 7..10);
    assert_eq!(sum, [closed]);
    // A stream that comes with the edit starts afresh.
    let beside = format!("{WINDOW}\nstream Every = C\n    .emit(n: n)\n");
    assert_eq!(
        after(WINDOW, WINDOW, &beside, 7..10),
        [
            json!({ "event_type": "W", "n": 3, "last": 5 }),
            json!({ "event_type": "Every", "n": 9 }),
        ]
    );
}

/// What a sequence has read for a later step, ahead of the source of an earlier
/// one, goes on under the rule as it is now: a step takes what its condition
/// lets through now, and a rule that does not keep such events any more, or is
/// another one, starts without them.
#[test]
fn what_a_rule_had_read_ahead_goes_on_under_the_rule_as_it_is_now() {
    let read_ahead: &[(&str, i64, i64)] = &[
        ("B", 2, 2),
        ("B", 6, 6),
        ("C", 8, 8),
        ("C", 8, 9),
        ("B", 7, 1),
    ];
    let snapshot = taken_after(SEQUENCE, read_ahead);
    let held = &snapshot["sase_states"]["S"];
    assert_eq!(held["active_runs"], json!([]));
    let of = |held: &Value| {
        let events = held["events"].as_array().unwrap().iter();
        let events = events.map(|at| &snapshot["events"][at.as_u64().unwrap() as usize]);
        let events =
            events.map(|event| (event["event_type"].clone(), event["fields"]["n"].clone()));
        json!(events.collect::<Vec<_>>())
    };
    // In time order, those of one time in the order they came.
    assert_eq!(
        of(&held["read_ahead"]),
        json!([
            ["B", { "Int": 2 }],
            ["B", { "Int": 6 }],
            ["B", { "Int": 1 }],
            ["C", { "Int": 8 }],
            ["C", { "Int": 9 }]
        ])
    );
    assert_eq!(
        held["read_ahead"]["steps"],
        json!([
            { "holds": [0, 1, 2], "cut_ns": null },
            { "holds": [3, 4], "cut_ns": null }
        ])
    );

    let late: &[(&str, i64, i64)] = &[("A", 1, 0), ("A", 5, 5)];
    let gives = |edited: &str, edit: &str| {
        let emits = "    .emit(a: a.n, b: b.n, c: c.n)";
        let vpl = SEQUENCE.replace("    .emit(a: a.n)", emits);
        assert!(vpl.contains(edited), "{edited}");
        let mut program = restored(&vpl.replace(edited, edit), &snapshot);
        let given = feed_each(&mut program, late).into_iter();
        let of = |text: String| {
            let one: Value = serde_json::from_str(&text).unwrap();
            ["a", "b", "c"].map(|name| one[name].as_i64().unwrap())
        };
        given.map(of).collect::<Vec<_>>()
    };
    assert_eq!(gives("B as b", "B as b"), [[0, 2, 8], [5, 6, 8]]);
    // Another condition, and another key.
    assert_eq!(
        gives("B as b", "B where n < 6 as b"),
        [[0, 2, 8], [5, 1, 8]]
    );
    assert_eq!(
        gives("C as c", "C where n > 8 as c"),
        [[0, 2, 9], [5, 6, 9]]
    );
    assert_eq!(gives("C as c", "C where n == b.n + 3 as c"), [[5, 6, 9]]);
    assert_eq!(gives("C as c", "C where n > 9 as c").len(), 0);
    // One that keeps no such event.
    for kept_nowhere in ["    .not(D)\n    .within", "    .strict()\n    .within"] {
        assert_eq!(gives("    .within", kept_nowhere).len(), 0);
    }
    // Another rule: no match of it had begun.
    assert_eq!(gives("-> B as b", "-> D as b").len(), 0);
    let another = restored("stream S = B\n    .emit(n: n)\n", &snapshot);
    assert_eq!(read(&another)["sase_states"], json!({}));
}

/// The first event that a restored program reads can be a late one: it finds
/// what was read before the snapshot, for an absence as for a step.
#[test]
fn a_late_first_event_after_a_restore_finds_what_was_read_ahead() {
    let rows = [
        ("-> NOT B where n == a.n", 0),
        ("-> B where n == a.n as b", 1),
    ];
    for (then, expected) in rows {
        // No `C` comes: nothing moves the clock of `O` on as the `A` is read.
        let vpl = format!(
            "stream O = merge(A, C)\n\npattern P = O as a {then} within 10s\n\n\
             stream S = P\n    .emit(a: a.n)\n"
        );
        // The second `B` passes the deadline of the `A` to come.
        let snapshot = taken_after(&vpl, &[("B", 15, 1), ("B", 100, 9)]);
        let mut program = restored(&vpl, &snapshot);
        let given = feed_each(&mut program, &[("A", 10, 1)]);
        assert_eq!(given.len(), expected, "{vpl}{given:?}");
    }
}

/// Each absence at the end of a sequence has what it forbids in a snapshot, in the
/// order of the pattern, but for what it refuses by itself. A snapshot with nothing
/// for them is taken as it is: what was read before it cancels nothing.
#[test]
fn what_an_absence_had_read_ahead_goes_on_from_a_snapshot() {
    let vpl = "\
pattern P = A as a -> NOT C where n == a.n -> NOT B where n > 5 within 10s

stream S = P
    .emit(a: a.n)
";
    let read_ahead = [
        ("B", 5, 7),
        ("B", 6, 2),
        ("C", 8, 4),
        ("B", 30, 0),
        ("C", 30, 0),
    ];
    let mut snapshot = taken_after(vpl, &read_ahead);
    assert_eq!(
        snapshot["sase_states"]["S"]["read_ahead"]["steps"],
        json!([
            { "holds": [1, 2], "cut_ns": null },
            { "holds": [0], "cut_ns": null }
        ])
    );
    // A `B` cancels the first, a `C` the second.
    let late = [("A", 1, 1), ("A", 6, 4), ("A", 7, 3)];
    let gives = |snapshot: &Value| {
        let given = feed_each(&mut restored(vpl, snapshot), &late).into_iter();
        let of = |text: String| serde_json::from_str::<Value>(&text).unwrap()["a"].take();
        given.map(of).collect::<Vec<_>>()
    };
    assert_eq!(gives(&snapshot), [3]);
    // One without an event is of version 2.
    snapshot["sase_states"]["S"]["read_ahead"].take();
    snapshot["events"] = json!([]);
    snapshot["version"] = json!(2);
    assert_eq!(gives(&snapshot), [1, 4, 3]);
}

/// A match that waits for its trend keeps its base through a restart, once what an absence
/// before the base forbids has come: one that waits longer for its late event too. A snapshot
/// that an earlier release took does not say that it has come, and the base moves on.
#[test]
fn a_base_that_an_absence_holds_stays_after_a_restart() {
    let vpl = "\
pattern P = A as a -> NOT X -> B as b -> all C.increasing(n) as c within 10s

stream S = P
    .each()
    .emit(a: a.n, b: b.n, c: c.n)
";
    // The second `A` comes two seconds behind the first.
    let events = [
        ("A", 4, 4),
        ("A", 2, 2),
        ("B", 5, 0),
        ("X", 6, 0),
        ("B", 7, 1),
        ("C", 8, 3),
    ];
    let of = |given: Vec<String>| {
        let fields = |text: String| {
            let mut result: Value = serde_json::from_str(&text).unwrap();
            ["a", "b", "c"].map(|name| result[name].take())
        };
        given.into_iter().map(fields).collect::<Vec<_>>()
    };
    let matches_from = |base: i64| [4, 2].map(|first| [first, base, 3].map(Value::from));
    for cut in 0..events.len() {
        let (before, after) = events.split_at(cut);
        let mut program = compile(vpl);
        assert!(feed_each(&mut program, before).is_empty());
        let mut again = compile(vpl);
        again.restore(&program.snapshot().unwrap()).unwrap();
        let given = of(feed_each(&mut again, after));
        assert_eq!(given, matches_from(0), "restarted after {before:?}");
    }

    let mut snapshot = taken_after(vpl, &events[..4]);
    let runs = &mut snapshot["sase_states"]["S"]["active_runs"];
    let runs = runs.as_array_mut().unwrap();
    let said = |run: &Value| ["late_ns", "in_a_trend"].map(|name| run[name].clone());
    let stays = json!({ "base_stays": true, "aside": false });
    assert_eq!(
        runs.iter().map(said).collect::<Vec<_>>(),
        [[Value::Null, stays.clone()], [json!(2_000_000_000), stays]]
    );
    for run in runs {
        run.as_object_mut().unwrap().remove("in_a_trend");
    }
    let given = of(feed_each(&mut restored(vpl, &snapshot), &events[4..]));
    assert_eq!(given, matches_from(1));

    // In its trend a run has no base to keep.
    let past = taken_after(vpl, &events);
    let runs = past["sase_states"]["S"]["active_runs"].as_array().unwrap();
    assert_eq!(runs.len(), 2);
    assert!(runs.iter().all(|run| run.get("in_a_trend").is_none()));
}

/// A snapshot has the events that a step's condition lets through, and says the
/// same whether the step had been asked of them or not.
#[test]
fn a_snapshot_says_the_same_whatever_had_been_asked_before() {
    let vpl = "\
stream S = A where n > 0 as a
    -> B where n > 2 as b
    .within(20s)
    .emit(a: a.n)
";
    // The number of `B`s, before an `A` that comes behind most of them: the first
    // step refuses it, or it finds its `B`, and the match is over.
    for many in [30, 300] {
        let of = |n: i64| {
            let read = (0..many).map(|i| ("B", 10 + i / 7 - i % 3, i % 5));
            let read: Vec<_> = read.chain([("A", 11, n)]).collect();
            let mut snapshot = taken_after(vpl, &read);
            let after = read.iter().filter(|(_, at, n)| *at > 11 && *n > 2);
            let held = &mut snapshot["sase_states"]["S"];
            assert_eq!(
                held["read_ahead"]["events"].as_array().unwrap().len(),
                after.count()
            );
            assert_eq!(held["active_runs"], json!([]));
            let counts = ["total_runs_created", "total_runs_completed"];
            let counts = counts.map(|name| held[name].take());
            let given = snapshot["output_events_emitted"].take();
            (snapshot, counts, given)
        };
        let ((refused, none, _), (found, one, _)) = (of(0), of(1));
        assert_eq!((none, one), ([json!(0), json!(0)], [json!(1), json!(1)]));
        assert_eq!(refused, found);
    }
}

/// A step refuses an event whose condition goes past the budget of the program,
/// for a snapshot too.
#[test]
fn a_snapshot_has_what_the_budget_of_the_program_lets_through() {
    let vpl = "\
stream S = A as a
    -> B where len(xs.map(x => x + n)) > 1 as b
    .within(20s)
    .emit(a: a.n)
";
    let small = EvalBudget::new(100, EvalBudget::DEFAULT.bytes());
    for (budget, held) in [(EvalBudget::DEFAULT, 6), (small, 3)] {
        let mut program = compile(vpl);
        program.set_eval_budget(budget);
        for (second, long) in [2, 200, 3, 300, 400, 4].into_iter().enumerate() {
            let event = json!({ "n": 1, "timestamp": 1000 * second, "xs": vec![0; long] });
            let given = program.feed_json("B", event.to_string().as_bytes());
            assert!(given.unwrap().is_empty());
        }
        let snapshot = read(&program);
        let events = &snapshot["sase_states"]["S"]["read_ahead"]["events"];
        assert_eq!(events.as_array().unwrap().len(), held, "{budget:?}");
    }
}

/// A snapshot that no engine wrote: what a run, a window, a join or what waits
/// says of itself does not hold together, or a part of it is not there.
#[test]
fn a_snapshot_changed_by_hand_is_refused() {
    const RUN: &str = "a match that had begun has no place in it";
    const CHANGED: &str = "it was changed since it was taken";
    let edit = |part: &mut Value, path: &str, to: Value| {
        let (of, name) = path.rsplit_once('/').unwrap_or(("", path));
        let of = if of.is_empty() {
            part
        } else {
            part.pointer_mut(&format!("/{of}")).unwrap()
        };
        match name.parse::<usize>() {
            Ok(at) => of[at] = to,
            Err(_) => of[name] = to,
        }
    };

    const PATTERN: &str = "\
pattern P = (A as a and B as b) -> ((B as x -> A as d) or C as y) -> C as c within 20s

stream S = P
    .emit(a: a.n, b: b.n)
";
    for (vpl, seconds, path, to) in [
        (SEQUENCE, 2, "current_state", json!(1)),
        (SEQUENCE, 2, "current_state", json!(3)),
        (SEQUENCE, 2, "current_state", json!(99)),
        (SEQUENCE, 2, "stack", json!([])),
        (SEQUENCE, 2, "stack/0/alias", json!("z")),
        // The place of the `B`.
        (SEQUENCE, 2, "stack/0/event", json!(1)),
        (SEQUENCE, 2, "captured/a", json!(1)),
        (SEQUENCE, 2, "captured", json!({})),
        (SEQUENCE, 2, "and_completed", json!([true])),
        (SEQUENCE, 2, "and_completed", json!([])),
        (SEQUENCE, 2, "and_anchored", json!(true)),
        (
            SEQUENCE,
            2,
            "closures",
            json!([{ "alias": "b", "events": [1], "truncated": 0 }]),
        ),
        (CLOSURE, 4, "closures/0/alias", json!("a")),
        (CLOSURE, 4, "closures/0/events", json!([])),
        // That of the event of `a`.
        (CLOSURE, 4, "closures/0/events", json!([0])),
        // The one list of v0.11.0, beside the closure's own.
        (CLOSURE, 4, "kleene_events", json!([1])),
        (PATTERN, 1, "and_completed", json!([true, false, false])),
        (PATTERN, 1, "and_completed", json!([false, true])),
        (PATTERN, 1, "and_waits_for", json!([[[0, 0]]])),
        (PATTERN, 4, "or_families/0/group", json!(1)),
        (PATTERN, 4, "or_families/0/rank", json!(2)),
        (PATTERN, 4, "or_families/0/forked", json!([0])),
        (PATTERN, 4, "or_families/0/family", json!(u64::MAX)),
        (PATTERN, 4, "or_families/0/way", json!(u64::MAX)),
    ] {
        let mut snapshot = taken(vpl, seconds);
        let runs = snapshot["sase_states"]["S"]["active_runs"].as_array_mut();
        // The one that went the furthest.
        let run = runs
            .unwrap()
            .iter_mut()
            .max_by_key(|run| run["current_state"].as_u64());
        edit(run.unwrap(), path, to);
        let refused = refusal(vpl, &snapshot);
        assert!(refused.contains(RUN), "{path}: {refused}");
    }

    // What one closure took is there once.
    let mut twice = taken(CLOSURE, 4);
    let runs = &mut twice["sase_states"]["S"]["active_runs"];
    let run = runs.as_array_mut().unwrap().last_mut().unwrap();
    let closures = run["closures"].as_array_mut().unwrap();
    closures.push(closures[0].clone());
    let refused = refusal(CLOSURE, &twice);
    assert!(refused.contains(RUN), "{refused}");

    let mut listed_twice = taken(CLOSURE, 4);
    let runs = &mut listed_twice["sase_states"]["S"]["active_runs"];
    let run = runs.as_array_mut().unwrap().last_mut().unwrap();
    let events = run["closures"][0]["events"].as_array_mut().unwrap();
    assert_eq!(events.len(), 1);
    events.push(events[0].clone());
    assert!(refusal(CLOSURE, &listed_twice).contains(RUN));

    let keyed = SEQUENCE.replace("    .within", "    .partition_by(k)\n    .within");
    let mut elsewhere = taken(&keyed, 2);
    let runs = elsewhere["sase_states"]["S"]["partitioned_runs"].as_object_mut();
    let run = &mut runs.unwrap().values_mut().next().unwrap()[0];
    run["current_state"] = json!(3);
    assert!(refusal(&keyed, &elsewhere).contains(RUN));

    // Where an event waits, a run that says of no operand has none.
    let any_order = "pattern P = (A as a and B as b and C where n > b.n as c) -> D as d within \
        60s\n\nstream S = P\n    .emit(a: a.n, b: b.n, c: c.n, d: d.n)\n";
    let mut silent = taken_after(any_order, &[("A", 0, 0), ("C", 1, 5)]);
    let given = feed_each(
        &mut restored(any_order, &silent),
        &[("B", 2, 2), ("D", 3, 3)],
    );
    assert_eq!(given.len(), 1);
    let run = &mut silent["sase_states"]["S"]["active_runs"][0];
    assert_eq!(run["and_waiting"].as_array().unwrap().len(), 1);
    assert_eq!(run["and_completed"].take(), json!([true]));
    assert!(refusal(any_order, &silent).contains(RUN));

    // Of the events that wait in the `and`, how many came before a `D`.
    let absence = "pattern P = A as a -> NOT D -> (B as b and C where n > b.n as c) within 60s\n\n\
        stream S = P\n    .emit(a: a.n, b: b.n, c: c.n)\n";
    let held = taken_after(absence, &[("A", 0, 0), ("C", 1, 5), ("D", 2, 2)]);
    let mut another = held.clone();
    let waits = &another["sase_states"]["S"]["active_runs"][0]["and_waiting"];
    assert_eq!(waits, &json!([1]));
    another["events"][1]["event_type"] = json!("D");
    assert!(refusal(absence, &another).contains(RUN));
    let before = "/sase_states/S/active_runs/0/and_before_forbidden";
    assert_eq!(held.pointer(before), Some(&json!(1)));
    assert_eq!(held["version"], 3);
    let given = feed_each(&mut restored(absence, &held), &[("B", 3, 3)]);
    assert_eq!(given.len(), 1);
    for number in [0, 2] {
        let mut changed = held.clone();
        *changed.pointer_mut(before).unwrap() = json!(number);
        let refused = refusal(absence, &changed);
        assert!(refused.contains(RUN), "{number}: {refused}");
    }

    // Of the events that wait in the `and` after a closure, how many of its events it had
    // taken as each was read, up to the last that it had not taken all of them for, and the last
    // of them where it is past its list. One read late had seen less than one before it.
    let closure = "pattern P = A as a -> all B as b -> (E as c and D where n == c.n as d)
            within 60s
        stream S = P.longest().emit(b: collect(b.n), c: c.n)";
    let input = [
        ("A", 0, 0),
        ("B", 1, 1),
        ("D", 2, 9),
        ("B", 3, 2),
        ("D", 4, 8),
    ];
    let held = taken_after(closure, &[&input[..], &[("B", 5, 3)]].concat());
    let had = "/sase_states/S/active_runs/0/and_had_taken";
    let counts = |of: &[u32]| of.iter().map(|count| json!({ "count": count })).collect();
    assert_eq!(held.pointer(had), Some(&counts(&[1, 2])));
    let types: Vec<&Value> = held["events"].as_array().unwrap().iter().collect();
    let of_type = |ty: &str| types.iter().position(|event| event["event_type"] == ty);
    let past = |ty: &str| json!([{ "count": 1, "past": of_type(ty).unwrap() }]);
    for (said, fits) in [
        (counts(&[1, 2]), true),
        (counts(&[1]), true),
        (counts(&[2, 2]), true),
        (counts(&[2, 1]), true),
        (counts(&[3, 1]), true),
        (past("B"), true),
        (past("A"), false),
        (counts(&[0, 2]), false),
        (counts(&[1, 3]), false),
        (counts(&[4, 1]), false),
        (counts(&[1, 1, 1]), false),
    ] {
        let mut changed = held.clone();
        *changed.pointer_mut(had).unwrap() = said;
        if fits {
            restored(closure, &changed);
        } else {
            assert!(refusal(closure, &changed).contains(RUN), "{changed}");
        }
    }
    // A closure that lists none of its events, though it counts some past its list.
    let mut listless = held.clone();
    let its = "/sase_states/S/active_runs/0/closures/0";
    let its = listless.pointer_mut(its).unwrap();
    assert_eq!(its["events"].as_array().unwrap().len(), 3);
    its["events"] = json!([]);
    its["truncated"] = json!(3);
    *listless.pointer_mut(had).unwrap() = past("B");
    assert!(refusal(closure, &listless).contains(RUN));

    // Whether that closure is over, of a run alone that only holds events at the `and` right after
    // it. A run that says nothing of it writes nothing.
    let ends = "pattern P = A as a -> all B as b until X
            -> (E as c and F as f and D where n == c.n as d) within 60s
        stream S = P.longest().emit(b: collect(b.n), c: c.n)";
    let between = "pattern P = A as a -> all B as b -> X as x
            -> (E as c and F as f and D where n == c.n as d) within 60s
        stream S = P.longest().emit(b: collect(b.n), c: c.n)";
    let [a, b, d, x] = [("A", 0, 0), ("B", 1, 1), ("D", 2, 9), ("X", 3, 3)];
    let of_the_run = |held: &mut Value| held["sase_states"]["S"]["active_runs"][0].take();
    let held = taken_after(ends, &[a, b, d, x]);
    let run = of_the_run(&mut held.clone());
    assert_eq!(run["and_closure_is_over"], true);
    assert_eq!(run["and_had_taken"], json!([]));
    assert_eq!(held["version"], 4);
    let rest = [("B", 4, 2), ("F", 5, 5), ("E", 6, 9)];
    let given = feed_each(&mut restored(ends, &held), &rest);
    let [only] = &given[..] else {
        panic!("one match: {given:?}");
    };
    assert_eq!(
        serde_json::from_str::<Value>(only).unwrap()["b"],
        json!([1])
    );
    for (vpl, events) in [
        (ends, &[a, b][..]),
        (ends, &[a, b, d, ("F", 3, 3)]),
        (between, &[a, b, x, ("D", 4, 9)]),
        (absence, &[a, ("C", 1, 5)]),
    ] {
        let mut held = taken_after(vpl, events);
        let run = of_the_run(&mut held.clone());
        let written = run.as_object().unwrap();
        assert!(!written.contains_key("and_closure_is_over"), "{events:?}");
        assert!(!written.contains_key("and_had_taken"), "{events:?}");
        restored(vpl, &held);
        held["sase_states"]["S"]["active_runs"][0]["and_closure_is_over"] = json!(true);
        assert!(refusal(vpl, &held).contains(RUN), "{events:?}");
    }

    let count =
        "stream W = A\n    .window(5, sliding: 2)\n    .aggregate(n: count())\n    .emit(n: n)\n";
    // The number of a turn is past the last one that the snapshot gave.
    let start = json!({ "due_ns": 0, "closed_by": null, "number": 99 });
    let last = json!({ "start": start, "index": 0, "way": [], "after": null });
    for (vpl, path, to) in [
        (count, "window_states/W/since_emit", json!(5)),
        (
            JOIN,
            "join_states/J/join_keys",
            json!({ "A": "k", "B": "n" }),
        ),
        (
            SEQUENCE,
            "sase_states/S/total_runs_created",
            json!(u64::MAX),
        ),
        (SEQUENCE, "events_processed", json!(u64::MAX)),
        (TURNS, "waiting/numbers", json!(0)),
        (TURNS, "waiting/streams/S/items/0/turn/after", start),
        (TURNS, "waiting/streams/S/read_last", last),
        (
            TURNS,
            "waiting/streams/S/read_through_ns",
            json!(3_600_000_000_000_i64),
        ),
    ] {
        let mut snapshot = if vpl == TURNS {
            taken_after(TURNS, TWO_WAIT)
        } else {
            taken(vpl, 9)
        };
        edit(&mut snapshot, path, to);
        let refused = refusal(vpl, &snapshot);
        assert!(refused.contains(CHANGED), "{path}: {refused}");
    }
    // Two `B`s and a `C`, read before the `A` that they follow.
    let read_ahead = taken_after(SEQUENCE, &[("B", 2, 2), ("B", 3, 3), ("C", 4, 4)]);
    let more_than_it_may = json!({ "events": vec![0; 10_001], "steps": [
        { "holds": (0..10_001).collect::<Vec<_>>(), "cut_ns": null },
        { "holds": [], "cut_ns": null },
    ] });
    for (path, to) in [
        ("read_ahead/events", json!([1, 0, 2])),
        ("read_ahead/events", json!([0, 1, 2, 2])),
        ("read_ahead/steps/0/holds", json!([1, 0])),
        ("read_ahead/steps/0/holds", json!([0, 0, 1])),
        ("read_ahead/steps/0/holds", json!([0])),
        ("read_ahead/steps/1/holds", json!([2, 3])),
        // One of another type, and one step more than the pattern has.
        ("read_ahead/steps/1/holds", json!([1, 2])),
        (
            "read_ahead/steps",
            json!([{ "holds": [0, 1] }, { "holds": [2] }, { "holds": [2] }]),
        ),
        ("read_ahead", more_than_it_may),
    ] {
        let mut snapshot = read_ahead.clone();
        edit(&mut snapshot["sase_states"]["S"], path, to);
        // The one that has another event for each has no other in its list.
        if path == "read_ahead" {
            let events = snapshot["events"].as_array_mut().unwrap();
            events.truncate(1);
        }
        let refused = refusal(SEQUENCE, &snapshot);
        assert!(refused.contains(CHANGED), "{path}: {refused}");
        assert!(refused.contains("`S`"), "{path}: {refused}");
    }
    let mut elsewhere = read_ahead;
    let events = "sase_states/S/read_ahead/events";
    edit(&mut elsewhere, events, json!([0, 1, 3]));
    let error = compile(SEQUENCE).restore(elsewhere.to_string().as_bytes());
    let error = error.unwrap_err().to_string();
    let says = "stream 'S' holds an event that the checkpoint does not have";
    assert!(error.contains(says), "{error}");

    let mut renamed = taken(JOIN, 9);
    let mut undated = renamed.clone();
    let kept = renamed["join_states"]["J"]["buffers"].as_object_mut();
    let kept = kept.unwrap();
    let of_a = kept.remove("A").unwrap();
    kept.insert("Z".to_string(), of_a);
    assert!(refusal(JOIN, &renamed).contains(CHANGED));
    // The event is at a count of milliseconds that no date has.
    undated["events"][0]["timestamp_ns"] = json!(null);
    undated["events"][0]["timestamp_ms"] = json!(i64::MAX);
    assert!(refusal(JOIN, &undated).contains(CHANGED));

    // A clock of a type, or the place of an event among those of its instant,
    // by the name of a stream or of a type that the program does not have.
    let after = [("A", 14, 14), ("B", 15, 15), ("A", 30, 30), ("B", 31, 31)];
    let whole = taken_after(TURNS, TWO_WAIT);
    let goes_on = feed_each(&mut restored(TURNS, &whole), &after);
    assert!(goes_on.len() > 2, "{goes_on:?}");
    for (path, to) in [
        ("step_clocks_ns", json!({ "Z": 0 })),
        ("stopped", json!(["Z", null])),
        ("items/0/turn/start/closed_by", json!("Z")),
    ] {
        let mut changed = whole.clone();
        edit(&mut changed["waiting"]["streams"]["S"], path, to);
        let given = feed_each(&mut restored(TURNS, &changed), &after);
        assert_eq!(given, goes_on, "{path}");
    }

    // A match that was cancelled is over.
    let mut cancelled = taken(SEQUENCE, 3);
    cancelled["sase_states"]["S"]["active_runs"][0]["invalidated"] = json!(true);
    let given = |snapshot: &Value| gives(&mut restored(SEQUENCE, snapshot), 3..5).concat();
    let (both, one) = (given(&taken(SEQUENCE, 3)), given(&cancelled));
    assert_eq!((both.len(), one.len()), (2, 1));
    assert_eq!(one[0], both[1]);
    let held = &read(&restored(SEQUENCE, &cancelled))["sase_states"]["S"]["active_runs"];
    assert_eq!(held.as_array().map(Vec::len), Some(1));
}

/// Each match is of another stream than those it is made of: one that comes
/// through more streams than there are is refused. Rules that held nothing can
/// be gone since the snapshot was taken, a hundred at the most.
#[test]
fn a_match_comes_through_no_more_streams_than_there_are() {
    const M: &str = "stream M = A as a -> B as b\n    .within(1m)\n";
    const N: &str = "stream N = M as m -> C as c\n    .within(1m)\n";
    let counted = |of: &str| {
        format!("stream W = {of}\n    .window(3)\n    .aggregate(n: count())\n    .emit(n: n)\n")
    };
    let vpl = format!("{M}\n{}", counted("M"));
    let whole = taken_after(&vpl, &[("A", 0, 0), ("B", 1, 1)]);
    // The match that `W` holds, inside another, and so on.
    let through = |streams: usize| {
        let mut snapshot = whole.clone();
        let events = snapshot["events"].as_array_mut().unwrap();
        for _ in 1..streams {
            let mut outer = events.last().unwrap().clone();
            assert_eq!(outer["event_type"], "M");
            outer["steps"][0]["events"] = json!([events.len() - 1]);
            events.push(outer);
        }
        let last = events.len() - 1;
        snapshot["window_states"]["W"]["events"] = json!([last]);
        snapshot
    };
    let after = [("A", 2, 2), ("B", 3, 3), ("A", 4, 4), ("B", 5, 5)];
    let given = feed_each(&mut restored(&vpl, &whole), &after);
    assert_eq!(given.len(), 1);
    assert_eq!(feed_each(&mut restored(&vpl, &through(102)), &after), given);
    assert_eq!(
        refusal(&vpl, &through(103)),
        "a match of `M` in it comes through 103 streams, each reading the one before it, and this \
         program has 2"
    );

    // One through two streams, where the program has neither any more.
    let both = format!("{M}\n{N}\n{}", counted("N"));
    let matched = taken_after(&both, &[("A", 0, 0), ("B", 1, 1), ("C", 2, 2)]);
    let alone = &mut restored(&counted("N"), &matched);
    let given = feed_each(alone, &[("N", 3, 3), ("N", 4, 4)]);
    assert_eq!(given.len(), 1, "{given:?}");
}

/// What waits to be read is put back whole, in the inboxes that it was taken
/// from, or the snapshot is refused.
#[test]
fn no_event_that_waits_is_left_out() {
    let snapshot = taken_after(TURNS, TWO_WAIT);
    let waiting = &snapshot["waiting"];
    let inbox = &waiting["streams"]["S"];
    assert_eq!(inbox["items"].as_array().map(Vec::len), Some(2));
    const NOT_WHOLE: &str = "it is not whole: it has events that nothing in it holds";

    let mut one_less = inbox.clone();
    one_less["items"].as_array_mut().unwrap().pop();
    let mut another = snapshot["events"].clone();
    let first = inbox["items"][0]["event"].as_u64().unwrap();
    another[usize::try_from(first).unwrap()]["event_type"] = json!("C");
    let one_more = |part: &Value| {
        let mut part = part.as_array().unwrap().clone();
        part.push(part[0].clone());
        json!(part)
    };
    for (path, to, says) in [
        ("/events", one_more(&snapshot["events"]), NOT_WHOLE),
        (
            "/waiting/budgets",
            one_more(&waiting["budgets"]),
            "it is not whole: some of the events that wait to be read in it wait for no stream",
        ),
        ("/waiting/streams", json!({}), NOT_WHOLE),
        ("/waiting/streams/S", one_less, NOT_WHOLE),
        ("/waiting", json!(null), NOT_WHOLE),
        (
            "/waiting/streams",
            json!({ "S": inbox, "Z": inbox }),
            "it holds the state of a stream `Z`, which this program does not have",
        ),
        (
            "/events",
            another,
            "an event of type `C` waits for `S` in it, and `S` reads none in this program",
        ),
        (
            "/waiting/streams/S/items/0/refused_by",
            json!(["Z"]),
            "an event that waits for `S` in it came too late for `Z`, which this program does not \
             have",
        ),
    ] {
        let mut changed = snapshot.clone();
        *changed.pointer_mut(path).unwrap() = to;
        assert_eq!(refusal(TURNS, &changed), says, "{path}");
    }

    // `S` reads no window any more: it reads its events at once.
    let at_once = TURNS.replace("S = W as w", "S = A as w");
    assert_eq!(
        refusal(&at_once, &snapshot),
        "it holds what `S` had yet to read, and nothing waits for `S` in this program"
    );
}

/// What a snapshot says of a window and of a join, for the versions to come:
/// the same text from one to the next.
#[test]
fn a_snapshot_says_what_its_windows_and_its_joins_are() {
    // `F` and `G` only filter, `G` what `F` lets through; `H` gives its own.
    const ABOVE: &str = "\
stream F = A
    .where(n > 1)

stream G = F
    .where(n > 2)

stream H = F
    .select(k: k, n: n)

";
    let aggregate = "\n    .aggregate(n: count())\n    .emit(n: n)\n";
    for (source, shape) in [
        ("A\n    .window(5m)", "A.window(5m)"),
        ("A\n    .window(90s)", "A.window(90s)"),
        ("A\n    .window(1500ms)", "A.window(1500ms)"),
        (
            "A\n    .window(1h, sliding: 5m)",
            "A.window(1h, sliding: 5m)",
        ),
        ("A\n    .window(session: 30m)", "A.window(session: 30m)"),
        ("A\n    .window(100)", "A.window(100)"),
        (
            "A\n    .window(100, sliding: 10)",
            "A.window(100, sliding: 10)",
        ),
        (
            "A\n    .partition_by(k)\n    .window(5m)",
            "A.partition_by(k).window(5m)",
        ),
        (
            "A\n    .partition_by(k)\n    .window(1h, sliding: 5m)",
            "A.partition_by(k).window(1h, sliding: 5m)",
        ),
        (
            "A\n    .partition_by(k)\n    .window(session: 30m)",
            "A.partition_by(k).window(session: 30m)",
        ),
        (
            "A\n    .partition_by(k)\n    .window(100)",
            "A.partition_by(k).window(100)",
        ),
        (
            "A\n    .partition_by(k)\n    .window(100, sliding: 10)",
            "A.partition_by(k).window(100, sliding: 10)",
        ),
        ("merge(A, B)\n    .window(5m)", "merge(A, B).window(5m)"),
        ("merge(B, A)\n    .window(5m)", "merge(A, B).window(5m)"),
        ("G\n    .window(5m)", "A.window(5m)"),
        ("merge(G, H)\n    .window(5m)", "merge(A, H).window(5m)"),
        // A pattern has its layout, and its window reads its matches.
        (
            "A as a\n    -> B as b\n    .within(1m)\n    .window(5m)",
            ".window(5m)",
        ),
    ] {
        let program = compile(&format!("{ABOVE}stream S = {source}{aggregate}"));
        let snapshot = read(&program);
        assert_eq!(snapshot["window_states"]["S"]["shape"], shape, "{source}");
    }
    for (source, shape) in [
        (
            "join(A, B)\n    .on(A.k == B.k)\n    .window(5m)",
            "join(A, B).on(A.k == B.k).window(5m)",
        ),
        (
            "left_join(A, B)\n    .on(A.k == B.k)\n    .window(5m, lag: 5m)",
            "left_join(A, B).on(A.k == B.k).window(5m)",
        ),
        (
            "right_join(A, B)\n    .on(A.k == B.k)\n    .window(5m, lag: 1h)",
            "right_join(A, B).on(A.k == B.k).window(5m, lag: 1h)",
        ),
        (
            "full_join(A, B)\n    .on(A.k == B.k)\n    .window(5m)\n    \
             .watermark(out_of_order: 10s)\n    .allowed_lateness(20s)",
            "full_join(A, B).on(A.k == B.k).window(5m) with 30s of lateness",
        ),
        (
            "join(A, B, C)\n    .on(C.id == A.k and B.k == A.k)\n    .window(5m)",
            "join(A, B, C).on(A.k == B.k and B.k == C.id).window(5m)",
        ),
        (
            "join(G, H, B)\n    .on(G.k == H.k and H.k == B.k)\n    .window(5m)",
            "join(stream G = A, H, B).on(G.k == H.k and H.k == B.k).window(5m)",
        ),
    ] {
        let program = compile(&format!("{ABOVE}stream S = {source}\n    .emit(n: B.n)\n"));
        let snapshot = read(&program);
        assert_eq!(snapshot["join_states"]["S"]["shape"], shape, "{source}");
        assert_eq!(snapshot["window_states"]["S"]["shape"], Value::Null);
    }
}

/// Programs, and how far back in seconds each needs its events
/// ([`Program::reach`]); `None` when it needs them all.
const REACHES: &[(&str, Option<i64>)] = &[
    // Nothing goes from one event to the next.
    ("stream S = A.where(n > 1).emit(n: n)", Some(0)),
    ("stream S = merge(A, B).emit(n: n)", Some(0)),
    ("stream F = A.where(n > 1)\nstream S = F.emit(n: n)", Some(0)),
    // A pattern: its `within`.
    ("stream S = A as a -> B as b .partition_by(k).within(9s).emit(a: a.n, b: b.n)", Some(9)),
    ("stream S = A as a -> B as b -> C as c .partition_by(k).within(9s).emit(a: a.n, c: c.n)", Some(9)),
    ("stream S = A as a -> B as b .partition_by(k).within(9s).strict().emit(a: a.n, b: b.n)", Some(9)),
    ("stream S = A as a -> B as b .partition_by(k).within(9s).not(C).emit(a: a.n, b: b.n)", Some(9)),
    ("stream S = A as a -> B as b .partition_by(k).within(9s).allowed_lateness(2s).emit(a: a.n, b: b.n)", Some(9)),
    ("stream S = A as a -> B where k == a.k as b .within(9s).emit(a: a.n, b: b.n)", Some(9)),
    ("pattern P = A as a -> B as b within 9s partition by k\nstream S = P.emit(a: a.n, b: b.n)", Some(9)),
    ("stream S = A as a -> all D as d .within(9s).emit(a: a.n, n: count(d))", Some(9)),
    ("stream S = A as a -> all D as d .within(9s).longest().emit(a: a.n, n: count(d))", Some(9)),
    ("stream S = A as a -> all C as c -> D as d .partition_by(k).within(14s).subsets().emit(a: a.n, n: count(c))", Some(14)),
    ("stream S = all A as a -> B as b .partition_by(k).within(9s).emit(n: count(a), b: b.n)", Some(9)),
    ("pattern P = (A as a and B as b) -> C as c within 9s partition by k\nstream S = P.emit(a: a.n, c: c.n)", Some(9)),
    ("pattern P = A as a -> (B as b or D as d) within 9s partition by k\nstream S = P.emit(a: a.n, b: b.n)", Some(9)),
    ("pattern P = A as a -> NOT B where k == a.k within 7s\nstream S = P.emit(a: a.n)", Some(7)),
    ("pattern P = A as a -> NOT D where k == a.k -> C where k == a.k as c within 9s\nstream S = P.emit(a: a.n, c: c.n)", Some(9)),
    // And what holds its clock back.
    ("stream S = A as a -> B as b .partition_by(k).within(9s).watermark(out_of_order: 5s).emit(a: a.n, b: b.n)", Some(14)),
    // A join: its window, and how late an event can come.
    ("stream S = join(A, B).on(A.k == B.k).window(9s).emit(a: A.n, b: B.n)", Some(9)),
    ("stream S = join(A, B).on(A.k == B.k).window(9s, lag: 2s).emit(a: A.n, b: B.n)", Some(9)),
    ("stream S = join(A, B).on(A.k == B.k).window(9s).watermark(out_of_order: 5s).emit(a: A.n, b: B.n)", Some(14)),
    ("stream S = join(A, B).on(A.k == B.k).window(9s).watermark(out_of_order: 5s).allowed_lateness(2s).emit(a: A.n, b: B.n)", Some(16)),
    ("stream S = join(A, B, C).on(A.k == B.k and B.k == C.k).window(9s).emit(a: A.n, b: B.n, c: C.n)", Some(9)),
    // An outer join: the event that matched one can be a window before it.
    ("stream S = left_join(A, B).on(A.k == B.k).window(9s).emit(a: A.n, b: B.n)", Some(18)),
    ("stream F = B.where(n % 8 > 3)\nstream S = full_join(A, F).on(A.k == F.k).window(9s).watermark(out_of_order: 5s).emit(a: A.n, b: F.n)", Some(23)),
    ("stream F = B.where(n % 8 > 3)\nstream S = left_join(A, F).on(A.k == F.k).window(9s).emit(k: A.k, n: A.n, b: F.n)\nstream T = S as s -> D as d .partition_by(k).within(4s).emit(s: s.n, b: s.b, d: d.n)", Some(22)),
    // Side by side, the longest.
    ("stream S = A as a -> B as b .partition_by(k).within(9s).emit(a: a.n, b: b.n)\nstream T = B as b -> D as d .within(4s).emit(b: b.n, d: d.n)", Some(9)),
    // One that reads another has its own on top.
    ("stream F = B.where(n > 1)\nstream S = A as a -> F as f .partition_by(k).within(9s).emit(a: a.n, f: f.n)", Some(9)),
    ("stream F = B.where(n > 1).watermark(out_of_order: 3s)\nstream S = A as a -> F as f .partition_by(k).within(9s).emit(a: a.n, f: f.n)", Some(12)),
    ("stream S = A as a -> B as b .partition_by(k).within(9s).emit(k: a.k, b: b.n)\nstream T = S as s -> D as d .partition_by(k).within(4s).emit(b: s.b, d: d.n)", Some(13)),
    ("stream S = A as a -> B as b .partition_by(k).within(9s).emit(k: a.k, b: b.n)\nstream T = S as s -> D as d .partition_by(k).within(4s).emit(k: s.k, d: d.n)\nstream U = T as t -> A as a .partition_by(k).within(5s).emit(d: t.d, a: a.n)", Some(18)),
    ("stream S = A as a -> B as b .partition_by(k).within(9s).emit(k: a.k, n: b.n)\nstream T = join(S, D).on(S.k == D.k).window(4s).emit(s: S.n, d: D.n)", Some(13)),
    ("stream S = join(A, B).on(A.k == B.k).window(9s).emit(k: A.k, n: B.n)\nstream T = S as s -> D as d .partition_by(k).within(4s).emit(s: s.n, d: d.n)", Some(13)),
    ("pattern P = A as a -> NOT C where k == a.k within 7s\nstream S = P.emit(k: a.k, n: a.n)\nstream T = S as s -> D as d .partition_by(k).within(6s).emit(s: s.n, d: d.n)", Some(13)),
    ("fn tell(k: int, n: int):\n    emit Told(k: k, n: n)\nstream S = A as a -> B as b .partition_by(k).within(9s).process(tell(a.k, b.n))\nstream T = Told as t -> D as d .partition_by(k).within(4s).emit(t: t.n, d: d.n)", Some(13)),
    ("stream S = A as a -> B as b .partition_by(k).within(9s).emit(n: b.n)\nstream T = B as b -> D as d .within(4s).emit(n: d.n)\nstream U = merge(S, T).emit(n: n)", Some(9)),
    // A window opens where the one before it ended.
    ("stream S = A.window(9s).aggregate(n: count()).emit(n: n)", None),
    ("stream S = A.partition_by(k).window(20s).aggregate(n: count()).emit(n: n)", None),
    ("stream S = A.window(9s, sliding: 3s).aggregate(n: count()).emit(n: n)", None),
    ("stream S = A.partition_by(k).window(session: 3s).aggregate(n: count()).emit(n: n)", None),
    ("stream S = A.window(5).aggregate(n: count(), l: last(n)).emit(n: n, l: l)", None),
    ("stream S = A.partition_by(k).window(2, sliding: 1).aggregate(n: count(), l: last(n)).emit(n: n, l: l)", None),
    ("stream S = A.window(9s).aggregate(n: count()).emit(n: n)\nstream T = S as s -> B as b .within(9s).emit(n: s.n, b: b.n)", None),
    ("stream S = A as a -> B as b .partition_by(k).within(9s).window(9s).aggregate(n: count()).emit(n: n)", None),
    // A run opens by what the runs before it took.
    ("stream S = A as a -> B as b .partition_by(k).emit(a: a.n, b: b.n)", None),
    ("stream S = A as a -> B as b .within(9s).stnm().emit(a: a.n, b: b.n)", None),
    ("pattern P = all A as a within 9s\nstream S = P.longest().emit(n: count(a), l: last(a).n)", None),
    ("stream S = A as a -> D.increasing(n) as d .within(9s).emit(a: a.n, n: count(d))", None),
    // It fires so long after its last fire.
    ("stream S = timer(5s).emit(ok: true)", None),
    ("stream S = timer(5s).emit(ok: true)\nstream T = A as a -> B as b .within(9s).emit(a: a.n, b: b.n)", None),
];

/// An event of each type each second, `behind` seconds behind for a `B`, and
/// `late` more for one in five of them. The key of an `A` comes back for a `B`
/// and a `C` nine seconds after it, and for a `D` thirteen.
fn input(behind: i64, late: i64) -> Vec<(i64, &'static str, i64, i64)> {
    let of = |second: i64| {
        let b = behind + if second % 5 == 0 { late } else { 0 };
        // When it comes, then its key and its time.
        [("A", 0, 0), ("B", 9, b), ("C", 9, 0), ("D", 13, 0)].map(|(event_type, after, behind)| {
            (second + behind, event_type, second - after, second)
        })
    };
    let mut events: Vec<_> = (90..145).flat_map(of).collect();
    events.sort_by_key(|event| event.0);
    let event = |((_, event_type, key, second), nth)| (nth, event_type, key % 16, second);
    events.into_iter().zip(0..).map(event).collect()
}

fn feed_at(program: &mut Program, event: &(i64, &str, i64, i64)) -> Vec<String> {
    let (nth, event_type, key, second) = event;
    let event = json!({ "k": key, "n": nth, "timestamp": 1000 * second });
    let emits = program.feed_json(event_type, event.to_string().as_bytes());
    let emits = emits.unwrap().into_iter();
    emits.map(|emit| emit.to_json().to_string()).collect()
}

/// What it gives for each of `events`, then at the end of the input.
fn all(program: &mut Program, events: &[(i64, &str, i64, i64)]) -> Vec<Vec<String>> {
    let mut given: Vec<_> = events.iter().map(|event| feed_at(program, event)).collect();
    let end = program.end_of_input().unwrap().into_iter();
    given.push(end.map(|emit| emit.to_json().to_string()).collect());
    given
}

#[test]
fn a_program_says_how_far_back_it_needs_its_events() {
    for (vpl, reach) in REACHES {
        let seconds = compile(vpl).reach().map(|reach| reach.as_secs_f64());
        assert_eq!(seconds, reach.map(|reach| reach as f64), "{vpl}");
    }
}

/// Fed again the events of its reach, and those alone, a program goes on as
/// one that never stopped; where events come later in their type than its
/// `.watermark()` says, those of so much more.
#[test]
fn a_program_has_its_state_back_from_the_events_of_its_reach() {
    for (vpl, reach) in REACHES {
        let Some(reach) = reach else { continue };
        let watermark = vpl.split_once("out_of_order: ");
        let watermark = watermark.and_then(|(_, text)| text.split_once('s'));
        let watermark = watermark.map_or(0, |(seconds, _)| seconds.parse().unwrap());
        let mut results = 0;
        for (behind, late) in [(0, 0), (3, 0), (0, 5)] {
            let events = input(behind, late);
            let later = (late - watermark).max(0);
            let whole = all(&mut compile(vpl), &events);
            results += whole[120..].concat().len();
            for cut in (120..events.len()).step_by(7) {
                let read = ["A", "B", "C", "D"]
                    .into_iter()
                    .filter(|read| vpl.contains(read));
                let clocks = read.map(|read| {
                    let of_it = events[..cut].iter().filter(|event| event.1 == read);
                    of_it.map(|event| event.3).max().unwrap()
                });
                let since = clocks.min().unwrap() - reach - later;
                let from = events.iter().position(|event| event.3 >= since).unwrap();
                assert!(from > 0, "{vpl}");
                let again = all(&mut compile(vpl), &events[from..]);
                assert_eq!(
                    again[cut - from..],
                    whole[cut..],
                    "{vpl}\ncut {cut}, from {from}"
                );
            }
        }
        assert!(results > 20, "{vpl}: {results}");
    }
}

/// A join holds an order for a payment that comes half a second behind another,
/// which its filter kept out: the host adds that half second to the reach.
#[test]
fn an_event_later_than_the_watermark_adds_to_the_reach() {
    let vpl = "\
stream Payments = Payment
    .where(status == \"settled\")

stream Paid = join(Order, Payments)
    .on(Order.id == Payments.order)
    .window(5m)
    .emit(id: Order.id)
";
    let payment = |order: i64, status: &str, at: i64| {
        let payment = json!({ "order": order, "status": status, "timestamp": at });
        ("Payment", at, payment.to_string())
    };
    let order = |id: i64, at: i64| {
        let order = json!({ "id": id, "timestamp": at });
        ("Order", at, order.to_string())
    };
    let events = [
        order(3, 9_000),
        order(1, 10_000),
        payment(2, "pending", 310_400),
        order(2, 310_500),
        payment(1, "settled", 309_900),
    ];
    let reach = compile(vpl).reach().unwrap().as_millis() as i64;
    // The latest payment is earlier than the latest order.
    let since = 310_400 - reach - 500;
    let from = events.iter().position(|(_, at, _)| *at >= since);
    assert_eq!(from, Some(1));
    for fed in [&events[..], &events[1..]] {
        let mut program = compile(vpl);
        let feed = |(event_type, _, event): &(&str, i64, String)| {
            program.feed_json(event_type, event.as_bytes()).unwrap()
        };
        let results: Vec<_> = fed.iter().flat_map(feed).collect();
        let ids: Vec<_> = results
            .iter()
            .map(|paid| paid.to_json()["id"].clone())
            .collect();
        assert_eq!(ids, [json!(1)]);
    }
}

/// The events of `x` come 9 and 13 seconds behind those of `y`, and its match
/// waits for them as much longer: the host adds as much to the reach.
#[test]
fn a_match_that_waits_for_late_events_adds_to_the_reach() {
    let vpl = "\
stream S = A as a
    -> B as b
    -> C as c
    .partition_by(k)
    .within(10s)
    .emit(k: a.k)
";
    let events = [
        ("B", 1, "y"),
        ("A", 10, "x"),
        ("B", 13, "y"),
        ("B", 20, "y"),
        ("B", 11, "x"),
        ("C", 21, "y"),
        ("A", 28, "y"),
        ("B", 28, "y"),
        ("C", 28, "y"),
        ("C", 15, "x"),
    ];
    let reach = compile(vpl).reach().unwrap().as_secs() as i64;
    for (since, matches) in [(0, 1), (28 - reach, 0), (28 - reach - 13, 1)] {
        let from = events.iter().position(|(_, at, _)| *at >= since);
        let mut program = compile(vpl);
        let feed = |(event_type, at, k): &(&str, i64, &str)| {
            let event = json!({ "k": k, "timestamp": 1000 * at }).to_string();
            program.feed_json(event_type, event.as_bytes()).unwrap()
        };
        let last = events[from.unwrap()..].iter().map(feed).last();
        assert_eq!(last.unwrap().len(), matches, "since {since}");
    }
}

/// A program takes back the snapshot it gave, wherever it stopped.
#[test]
fn a_program_takes_its_own_snapshot_back() {
    let events = input(1, 3);
    for (vpl, _) in REACHES.iter().chain(&[(TURNS, None), (WAYS, None)]) {
        let whole = all(&mut compile(vpl), &events);
        let mut program = compile(vpl);
        for (cut, event) in events.iter().enumerate() {
            if cut % 11 == 1 {
                let mut back = compile(vpl);
                back.restore(&program.snapshot().unwrap())
                    .unwrap_or_else(|e| panic!("{vpl}\ncut {cut}: {e}"));
                assert_eq!(
                    all(&mut back, &events[cut..]),
                    whole[cut..],
                    "{vpl}\ncut {cut}"
                );
            }
            feed_at(&mut program, event);
        }
    }
}

/// Each kind of number a run says something by: the operands of an `and`, in
/// which events wait, the alternatives of an `or`, closures with a name and
/// without.
const WAYS: &str = "\
pattern P = A as a -> (B as b and (C as c or A as d)) -> all B -> all B as e -> C as f within 40s

pattern Q = (A as a or B as b) -> (C as c and A as d and B as e) -> NOT C within 30s

stream S = P
    .subsets()
    .emit(a: a.n, b: b.n, c: c.n, d: d.n, e: count(e), f: f.n)

stream T = Q
    .emit(a: a.n, b: b.n, c: c.n, d: d.n, e: e.n)
";
