//! A snapshot is put back whole, or refused with what differs between the
//! program that took it and this one, which goes on as if it had not been
//! handed it. What a changed program can use is put back.

use serde_json::{json, Value};
use varpulis_engine::{CompileOptions, Error, Program, TimerClock};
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

/// A snapshot of [`TURNS`] in which two events wait for `S`: the window that
/// it reads has yet to give what comes before them.
fn waiting() -> Value {
    let mut program = compile(TURNS);
    for (event_type, second) in [("A", 0), ("B", 1), ("B", 11), ("B", 13)] {
        let event = json!({ "n": second, "timestamp": 1000 * second });
        let emits = program.feed_json(event_type, event.to_string().as_bytes());
        assert!(emits.unwrap().is_empty());
    }
    read(&program)
}

/// What to do next, which each refusal ends with.
const NEXT: &str =
    ". Start without this snapshot, or feed the events again, as far back as `reach()` says";

/// The words `vpl` refuses `snapshot` with, but for [`NEXT`]. A program that
/// was handed it goes on as one that never was.
fn refusal(vpl: &str, snapshot: &Value) -> String {
    let (mut handed, mut never) = (compile(vpl), compile(vpl));
    assert_eq!(gives(&mut handed, 0..12), gives(&mut never, 0..12));
    let refused = match handed.restore(snapshot.to_string().as_bytes()) {
        Err(Error::Snapshot(why)) => why,
        other => panic!("{other:?}\n{vpl}\n{snapshot}"),
    };
    assert_eq!(gives(&mut handed, 12..40), gives(&mut never, 12..40));
    let end = |program: &mut Program| {
        let emits = program.end_of_input().unwrap().into_iter();
        let emits: Vec<_> = emits.map(|emit| emit.to_json().to_string()).collect();
        (emits, program.losses())
    };
    assert_eq!(end(&mut handed), end(&mut never), "{refused}");
    let differs = refused.strip_suffix(NEXT);
    differs.unwrap_or_else(|| panic!("{refused}")).to_string()
}

const SEQUENCE: &str = "\
stream S = A as a
    -> B as b
    -> C as c
    .within(20s)
    .emit(a: a.n)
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
    const PATTERN: &str = "the pattern of `S` is built another way than when the snapshot was \
        taken: a step, its type, its alias or the key changed in the program, or the engine is \
        another version";
    let window = |was: &str, now: &str| {
        format!(
            "the window of `W` was `{was}` when the snapshot was taken, and is `{now}` in this \
             program"
        )
    };
    let join = |now: &str| {
        format!(
            "the join `J` was `join(A, B).on(A.k == B.k).window(7s)` when the snapshot was taken, \
             and is `{now}` in this program"
        )
    };
    let not_there = |name: &str| {
        format!(
            "the snapshot holds the state of a stream `{name}`, which this program does not have"
        )
    };
    for (program, edited, edit, says) in [
        // A step more, a step less.
        (SEQUENCE, "-> C as c", "-> C as c\n    -> A as d", PATTERN.to_string()),
        (SEQUENCE, "\n    -> C as c", "", PATTERN.to_string()),
        (SEQUENCE, "B as b", "B as x", PATTERN.to_string()),
        (SEQUENCE, "-> B as b", "-> all B as b", PATTERN.to_string()),
        (SEQUENCE, "A as a\n    -> B as b", "B as b\n    -> A as a", PATTERN.to_string()),
        (SEQUENCE, "    .within", "    .partition_by(k)\n    .within", PATTERN.to_string()),
        (SEQUENCE, "stream S", "stream Paid", not_there("S")),
        (WINDOW, "stream W", "stream Hits", not_there("W")),
        (WINDOW, "7s", "9s", window("A.window(7s)", "A.window(9s)")),
        (WINDOW, "7s", "7s, sliding: 1s", window("A.window(7s)", "A.window(7s, sliding: 1s)")),
        (WINDOW, "7s", "session: 7s", window("A.window(7s)", "A.window(session: 7s)")),
        (WINDOW, "7s", "7", window("A.window(7s)", "A.window(7)")),
        (WINDOW, "W = A", "W = B", window("A.window(7s)", "B.window(7s)")),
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
            "the snapshot holds the window of `W`, and `W` has none in this program".to_string(),
        ),
        (JOIN, "7s", "9s", join("join(A, B).on(A.k == B.k).window(9s)")),
        (JOIN, "7s", "7s, lag: 1m", join("join(A, B).on(A.k == B.k).window(7s, lag: 1m)")),
        (JOIN, "join(", "left_join(", join("left_join(A, B).on(A.k == B.k).window(7s)")),
        // It keeps no event without its key: some that have the new one alone.
        (JOIN, "B.k", "B.n", join("join(A, B).on(A.k == B.n).window(7s)")),
        (TIMER, "Beat", "Tick", "the snapshot says when the timer `Beat` fires next, and this program has no such timer".to_string()),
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
            "the snapshot holds the matches that the pattern of `S` had begun, and `S` has no \
             pattern in this program",
        ),
        (
            JOIN.to_string(),
            "stream J = A\n    .emit(n: n)\n".to_string(),
            "the snapshot holds the events that the join `J` kept, and `J` joins nothing in this \
             program",
        ),
        (
            WINDOW.to_string(),
            JOIN.replace('J', "W"),
            "the snapshot holds the window of `W`, and `W` is a join in this program",
        ),
        (
            JOIN.replace('J', "W"),
            WINDOW.to_string(),
            "the snapshot holds the events that the join `W` kept, and `W` joins nothing in this \
             program",
        ),
    ] {
        assert_eq!(refusal(&now, &taken(&then, 12)), says);
    }
}

/// The same edits on a snapshot that says neither how its patterns are built
/// nor what its windows and its joins are, as those of earlier versions: it is
/// judged by what it holds.
#[test]
fn an_older_snapshot_is_judged_by_what_it_holds() {
    const RUN: &str = "the pattern of `S` is not the one that the snapshot was taken with: a \
        match that had begun has no place in it";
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
            "the pattern of `S` had another key when the snapshot was taken, and has `k` in this \
             program",
        ),
        (
            &*keyed,
            SEQUENCE,
            "the pattern of `S` had another key when the snapshot was taken, and has none in this \
             program",
        ),
        (
            &*count,
            &*WINDOW.replace("7s", "3"),
            "the window of `W` held 5 events when the snapshot was taken, and is `A.window(3)` in \
             this program",
        ),
        (
            &*by_key,
            WINDOW,
            "the window of `W` was one for each key when the snapshot was taken, and is \
             `A.window(7s)` in this program",
        ),
        (
            JOIN,
            &*JOIN.replace("7s", "9s"),
            "the join `J` was `join(A, B).on(A.k == B.k).window(7s)` when the snapshot was taken, \
             and is `join(A, B).on(A.k == B.k).window(9s)` in this program",
        ),
        (
            JOIN,
            &*JOIN.replace("B.k", "B.n"),
            "the join `J` was `join(A, B).on(A.k == B.k).window(7s)` when the snapshot was taken, \
             and is `join(A, B).on(A.k == B.n).window(7s)` in this program",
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

/// A snapshot that no engine wrote: what a run, a window, a join or what waits
/// says of itself does not hold together, or a part of it is not there.
#[test]
fn a_snapshot_changed_by_hand_is_refused() {
    const RUN: &str = "a match that had begun has no place in it";
    const CHANGED: &str = "the snapshot was changed since it was taken";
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
        (SEQUENCE, 2, "stack/0/event/event_type", json!("C")),
        (SEQUENCE, 2, "captured/a/event_type", json!("C")),
        (SEQUENCE, 2, "captured", json!({})),
        (SEQUENCE, 2, "and_completed", json!([true])),
        (SEQUENCE, 2, "and_anchored", json!(true)),
        (
            SEQUENCE,
            2,
            "closures",
            json!([{ "alias": "b", "listed": 1, "truncated": 0 }]),
        ),
        (PATTERN, 1, "and_completed", json!([true, false, false])),
        (PATTERN, 1, "and_completed", json!([false, true])),
        (PATTERN, 1, "and_waits_for", json!([[[0, 0]]])),
        (PATTERN, 4, "or_families/0/group", json!(1)),
        (PATTERN, 4, "or_families/0/rank", json!(2)),
        (PATTERN, 4, "or_families/0/forked", json!([0])),
        (PATTERN, 4, "or_families/0/family", json!(u64::MAX)),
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

    let count =
        "stream W = A\n    .window(5, sliding: 2)\n    .aggregate(n: count())\n    .emit(n: n)\n";
    for (vpl, path, to) in [
        (count, "window_states/W/since_emit", json!(5)),
        (JOIN, "join_states/J/buffers", json!({ "Z": {} })),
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
        (
            TURNS,
            "waiting/streams/S/read_through_ns",
            json!(3_600_000_000_000_i64),
        ),
        (TURNS, "waiting/streams/S/step_clocks_ns", json!({ "Z": 0 })),
        (TURNS, "waiting/streams/S/stopped", json!(["Z", null])),
        (
            TURNS,
            "waiting/streams/S/items/0/turn/start/closed_by",
            json!("Z"),
        ),
    ] {
        let mut snapshot = if vpl == TURNS {
            waiting()
        } else {
            taken(vpl, 9)
        };
        edit(&mut snapshot, path, to);
        let refused = refusal(vpl, &snapshot);
        assert!(refused.contains(CHANGED), "{path}: {refused}");
    }
}

/// What waits to be read is put back whole, in the inboxes that it was taken
/// from, or the snapshot is refused.
#[test]
fn no_event_that_waits_is_left_out() {
    let snapshot = waiting();
    let waiting = &snapshot["waiting"];
    let inbox = &waiting["streams"]["S"];
    assert_eq!(inbox["items"].as_array().map(Vec::len), Some(2));
    const NOT_WHOLE: &str = "the snapshot is not whole: some of the events that wait to be read \
        in it wait for no stream";

    let mut one_less = inbox.clone();
    one_less["items"].as_array_mut().unwrap().pop();
    let mut another = waiting["events"].clone();
    another[0]["event_type"] = json!("C");
    for (path, to, says) in [
        ("/waiting/streams", json!({}), NOT_WHOLE),
        ("/waiting/streams/S", one_less, NOT_WHOLE),
        (
            "/waiting",
            json!(null),
            "the snapshot says that events wait to be read, and does not hold them: it is not \
             whole",
        ),
        (
            "/waiting/streams",
            json!({ "S": inbox, "Z": inbox }),
            "the snapshot holds the state of a stream `Z`, which this program does not have",
        ),
        (
            "/waiting/events",
            another,
            "an event of type `C` waits for `S` in the snapshot, and `S` reads none in this \
             program",
        ),
    ] {
        let mut changed = snapshot.clone();
        *changed.pointer_mut(path).unwrap() = to;
        assert_eq!(refusal(TURNS, &changed), says, "{path}");
    }

    // `S` reads no window any more: it reads its events at once.
    let at_once = TURNS.replace("S = W as w", "S = A as w");
    let mut alone = snapshot;
    alone["sase_states"] = json!({});
    assert_eq!(
        refusal(&at_once, &alone),
        "the snapshot holds what `S` had yet to read, and nothing waits for `S` in this program"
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
    ("stream S = left_join(A, B).on(A.k == B.k).window(9s).emit(a: A.n, b: B.n)", Some(9)),
    ("stream S = join(A, B, C).on(A.k == B.k and B.k == C.k).window(9s).emit(a: A.n, b: B.n, c: C.n)", Some(9)),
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
