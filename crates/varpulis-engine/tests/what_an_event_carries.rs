//! What an event carries beside the fields it came with: its type and its
//! time, read by name wherever a field is; on a match, the key of its
//! pattern; and past an `.emit()` that names no field, all that it held.
//!
//! Each program that [`run`] runs gives the same one event at a time, in one
//! batch, and in a program restored from a snapshot taken before any of its
//! events.

use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::{json, Value};
use varpulis_engine::{event_from_json, Emit, LossCounters, Program};
use varpulis_runtime::codec::{deserialize, serialize, CheckpointFormat};
use varpulis_runtime::persistence::EngineCheckpoint;

/// Events in the order they come: the second each is stamped at, its type
/// and its fields.
type Events<'a> = &'a [(u32, &'a str, &'a str)];

/// 10:00 and `second` more, as an event and an output write it.
fn clock(second: u32) -> String {
    format!("2026-12-22T10:{:02}:{:02}Z", second / 60, second % 60)
}

/// The same as `timestamp` reads it.
fn millis(second: u32) -> i64 {
    1_797_933_600_000 + i64::from(second) * 1000
}

/// What `vpl` gives for `events`, then at the end of the input: each output
/// with its stream, in order. The program loses nothing.
fn run(vpl: &str, events: Events<'_>) -> Vec<(String, Value)> {
    let compile = || Program::compile(vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
    let payload = |(second, _, fields): &(u32, &str, &str)| {
        format!(r#"{{"timestamp": "{}", {fields}}}"#, clock(*second)).into_bytes()
    };
    let out = |emits: Vec<Emit>| -> Vec<(String, Value)> {
        emits
            .iter()
            .map(|emit| (emit.stream.clone(), emit.to_json()))
            .collect()
    };

    let mut never_stopped = compile();
    let (mut snapshots, mut gives) = (Vec::new(), Vec::new());
    for event in events {
        snapshots.push(never_stopped.snapshot().unwrap());
        gives.push(out(never_stopped
            .feed_json(event.1, &payload(event))
            .unwrap()));
    }
    gives.push(out(never_stopped.end_of_input().unwrap()));
    let none = LossCounters::default();
    assert_eq!(never_stopped.losses(), none, "{gives:?}\n{vpl}");

    let mut batched = compile();
    let batch = events
        .iter()
        .map(|event| event_from_json(event.1, &payload(event)).unwrap());
    let mut given = out(batched.feed_batch(batch.collect()).unwrap());
    given.extend(out(batched.end_of_input().unwrap()));
    assert_eq!(given, gives.concat(), "in one batch:\n{vpl}");
    assert_eq!(batched.losses(), none, "in one batch:\n{vpl}");

    // One program takes each in turn: a restore leaves nothing of what it
    // did before.
    let mut restored = compile();
    for (before, snapshot) in snapshots.iter().enumerate() {
        restored.restore(snapshot).unwrap();
        let mut rest: Vec<_> = events[before..]
            .iter()
            .map(|event| out(restored.feed_json(event.1, &payload(event)).unwrap()))
            .collect();
        rest.push(out(restored.end_of_input().unwrap()));
        assert_eq!(rest, gives[before..], "restored before {before}:\n{vpl}");
        assert_eq!(restored.losses(), none, "restored before {before}:\n{vpl}");
    }
    gives.concat()
}

/// The outputs of the stream `S` of `vpl`, without their type and their
/// time.
fn given(vpl: &str, events: Events<'_>) -> Vec<Value> {
    run(vpl, events)
        .into_iter()
        .filter(|(stream, _)| stream == "S")
        .map(|(_, mut output)| {
            let fields = output.as_object_mut().unwrap();
            fields.remove("event_type");
            fields.remove("timestamp");
            output
        })
        .collect()
}

/// [`given`] is `expected`.
fn check(vpl: &str, events: Events<'_>, expected: &[Value]) {
    assert_eq!(given(vpl, events), expected, "{vpl}");
}

/// Run `each` on every one of `programs`, on threads: the parser waits for
/// its own in steps of a few milliseconds.
fn on_threads<T: Sync>(programs: &[T], each: impl Fn(&T) + Sync) {
    let next = AtomicUsize::new(0);
    let work = || {
        while let Some(program) = programs.get(next.fetch_add(1, Ordering::Relaxed)) {
            each(program);
        }
    };
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(work);
        }
    });
}

// ---------------------------------------------------------------------------
// An `.emit()` that names no field
// ---------------------------------------------------------------------------

const READINGS: Events<'_> = &[
    (
        0,
        "Reading",
        r#""sensor": "s1", "celsius": 91.5, "tags": ["a", {"b": 1}]"#,
    ),
    (1, "Reading", r#""sensor": "s2", "celsius": 20.0"#),
    (2, "Door", r#""open": true"#),
];

/// The event goes out under the stream's name with its fields and its time,
/// and a stream below reads them.
#[test]
fn an_emit_with_no_field_outputs_the_event_as_it_is() {
    let vpl = "stream Hot = Reading\n    .where(celsius > 80.0)\n    .emit()\n\n\
               stream Below = Hot\n    .where(celsius > 90.0)\n    \
               .emit(sensor: sensor, of: event_type, at: timestamp)\n";
    let hot = json!({
        "event_type": "Hot", "timestamp": clock(0),
        "sensor": "s1", "celsius": 91.5, "tags": ["a", { "b": 1 }],
    });
    let below = json!({
        "event_type": "Below", "timestamp": clock(0),
        "sensor": "s1", "of": "Hot", "at": millis(0),
    });
    assert_eq!(
        run(vpl, READINGS),
        [("Hot".to_string(), hot), ("Below".to_string(), below)]
    );

    // As the operators before it have made it.
    for (operator, fields) in [
        (
            ".select(sensor, fahrenheit: celsius * 2.0 + 32.0)",
            json!({ "sensor": "s1", "fahrenheit": 215.0 }),
        ),
        (
            ".partition_by(sensor)\n    .window(1)\n    .aggregate(n: count())",
            json!({ "_partition": "s1", "sensor": "s1", "n": 1 }),
        ),
    ] {
        let vpl = format!(
            "stream S = Reading\n    .where(celsius > 80.0)\n    {operator}\n    .emit()\n"
        );
        check(&vpl, READINGS, &[fields]);
    }

    // Under the type that it names.
    let vpl = "event Reading:\n    sensor: str\n    celsius: float\n\n\
               event Heat:\n    sensor: str\n    celsius: float\n\n\
               stream Hot = Reading\n    .where(celsius > 80.0)\n    .emit as Heat()\n\n\
               stream S = Heat\n    .emit(sensor: sensor, of: event_type)\n";
    check(vpl, READINGS, &[json!({ "sensor": "s1", "of": "Heat" })]);
}

/// Each event of a merge goes out with the fields of its own branch.
#[test]
fn an_emit_with_no_field_after_a_merge_outputs_each_event_as_it_is() {
    let vpl = "stream Hot = Reading\n    .where(celsius > 80.0)\n    \
               .emit(sensor: sensor, why: \"hot\")\n\n\
               stream S = merge(Hot, stream Cold = Reading .where(celsius < 30.0), Door)\n    \
               .emit()\n";
    check(
        vpl,
        READINGS,
        &[
            json!({ "sensor": "s1", "why": "hot" }),
            json!({ "sensor": "s2", "celsius": 20.0 }),
            json!({ "open": true }),
        ],
    );
}

/// An event with no usable time says so past an `.emit()` that names no
/// field, as it does past one that names some.
#[test]
fn an_emit_with_no_field_keeps_what_the_event_says_of_its_time() {
    let mut program = Program::compile("stream S = A\n    .emit()\n").unwrap();
    let first = format!(r#"{{"timestamp": "{}", "v": 1}}"#, clock(5));
    program.feed_json("A", first.as_bytes()).unwrap();
    let emits = program
        .feed_json("A", br#"{"timestamp": "yesterday", "v": 2}"#)
        .unwrap();
    assert_eq!(emits.len(), 1);
    assert_eq!(
        emits[0].to_json(),
        json!({
            "event_type": "S", "timestamp": clock(5), "@time_unreadable": true, "v": 2,
        })
    );
}

// ---------------------------------------------------------------------------
// A match that goes out whole
// ---------------------------------------------------------------------------

const TRANSFERS: Events<'_> = &[
    (0, "Login", r#""user": "ann""#),
    (20, "Transfer", r#""user": "ann", "amount": 10"#),
    (25, "Transfer", r#""user": "bob", "amount": 70"#),
    (30, "Transfer", r#""user": "ann", "amount": 20"#),
    (40, "Logout", r#""user": "ann""#),
];

const MATCH: &str = "Login as l -> all Transfer as t\n    .within(5m)\n    .partition_by(user)";

/// The match of `count` events of [`TRANSFERS`] that the stream `stream`
/// makes with [`MATCH`], its last one stamped at `second`: the fields of its
/// steps, each under its alias, its own, and the key.
fn a_match(stream: &str, second: u32, amount: i64, count: i64) -> Value {
    json!({
        "stream": stream, "match_count": count, "match_rate": 0.1,
        "match_duration_ms": i64::from(second) * 1000,
        "l_user": "ann", "l_timestamp": millis(0), "l_event_type": "Login",
        "t_user": "ann", "t_amount": amount, "t_timestamp": millis(second),
        "t_event_type": "Transfer",
        "user": "ann",
    })
}

/// A match goes out with the fields of its steps, its own and its key, past
/// an `.emit()` that names no field or none at all, by a `.to()` in the middle
/// of a stream or at its end, from its own stream and from one that passes it
/// on; and a stream below reads the same of it.
#[test]
fn a_match_goes_out_with_the_fields_of_its_steps_and_its_key() {
    let out = "connector Out = console()\n\n";
    for (vpl, made_by) in [
        (format!("{out}stream S = {MATCH}\n    .emit()\n"), "S"),
        (format!("{out}stream S = {MATCH}\n    .to(Out)\n"), "S"),
        (
            format!("{out}stream S = {MATCH}\n    .to(Out)\n    .where(match_count > 9)\n"),
            "S",
        ),
        (
            format!("{out}stream S = {MATCH}\n    .where(match_count > 0)\n    .to(Out)\n"),
            "S",
        ),
        (
            format!("{out}stream M = {MATCH}\n\nstream S = M\n    .to(Out)\n"),
            "M",
        ),
        (
            format!("{out}stream M = {MATCH}\n    .emit()\n\nstream S = M\n    .emit()\n"),
            "M",
        ),
        (
            format!("{out}stream M = {MATCH}\n\nstream S = merge(M, Door)\n    .to(Out)\n"),
            "M",
        ),
    ] {
        check(
            &vpl,
            TRANSFERS,
            &[a_match(made_by, 20, 10, 2), a_match(made_by, 30, 20, 3)],
        );
    }

    for end in ["", "\n    .emit()", "\n    .to(Out)"] {
        let vpl = format!(
            "{out}stream M = {MATCH}{end}\n\nstream S = M\n    \
             .emit(n: count(t), len: t.LEN, first: first(t).amount, last: last(t).amount, \
             amount: t.amount, who: l.user, user: user, at: t.timestamp, of: t.event_type, \
             first_of: first(t).event_type, kind: event_type)\n"
        );
        let seen = |second, n, amount| {
            json!({
                "n": n, "len": n, "first": 10, "last": amount, "amount": amount,
                "who": "ann", "user": "ann", "at": millis(second), "of": "Transfer",
                "first_of": "Transfer", "kind": "M",
            })
        };
        check(&vpl, TRANSFERS, &[seen(20, 1, 10), seen(30, 2, 20)]);
    }
}

/// A match that a step took goes out under the step's name, in the same
/// way, with its type and its time.
#[test]
fn a_match_that_a_step_took_goes_out_with_the_same_fields() {
    let vpl = format!(
        "connector Out = console()\n\nstream M = {MATCH}\n\n\
         stream S = M as m -> Logout as o\n    .within(5m)\n    .to(Out)\n"
    );
    let taken = |second: u32, amount, count| {
        let mut fields = json!({
            "stream": "S", "match_count": 2,
            "match_duration_ms": i64::from(40 - second) * 1000,
            "match_rate": 2.0 / f64::from(40 - second),
            "m_timestamp": millis(second), "m_event_type": "M",
            "o_user": "ann", "o_timestamp": millis(40), "o_event_type": "Logout",
        });
        let of_the_step = a_match("M", second, amount, count);
        for (name, value) in of_the_step.as_object().unwrap() {
            fields[format!("m_{name}")] = value.clone();
        }
        fields
    };
    check(&vpl, TRANSFERS, &[taken(20, 10, 2), taken(30, 20, 3)]);
}

/// Eight patterns, each over the matches of the one before: the last match
/// holds each event of the chain once, and goes out with its fields under
/// the names of the steps it went through, nine more at each level. A window
/// holds two of them, across the snapshots [`run`] takes.
#[test]
fn a_match_of_a_match_holds_each_event_once() {
    const LEVELS: u32 = 8;
    let mut vpl = "stream M0 = A as a -> T0 as b\n    .within(1h)\n\n".to_string();
    for level in 1..LEVELS {
        vpl += &format!(
            "stream M{level} = M{} as s -> T{level} as b\n    .within(1h)\n\n",
            level - 1
        );
    }
    vpl += &format!("stream S = M{}\n    .window(2)\n    .emit()\n", LEVELS - 1);

    let types: Vec<String> = (0..LEVELS).map(|level| format!("T{level}")).collect();
    let mut events = Vec::new();
    for start in [0, 100] {
        events.push((start, "A", r#""n": 0"#));
        let after = (start + 1..).zip(&types);
        events.extend(after.map(|(second, of)| (second, of.as_str(), r#""n": 1"#)));
    }

    // The match of the level `level`, whose first event comes at `start`.
    let matched = |start: u32, level: u32, taken: Option<&Value>| {
        let second = start + 1 + level;
        let mut fields = json!({
            "stream": format!("M{level}"), "match_count": 2, "match_duration_ms": 1000,
            "match_rate": 2.0,
            "b_n": 1, "b_timestamp": millis(second), "b_event_type": format!("T{level}"),
        });
        let (step, of) = match taken {
            Some(taken) => {
                for (name, value) in taken.as_object().unwrap() {
                    fields[format!("s_{name}")] = value.clone();
                }
                ("s", format!("M{}", level - 1))
            }
            None => {
                fields["a_n"] = json!(0);
                ("a", "A".to_string())
            }
        };
        fields[format!("{step}_timestamp")] = millis(second - 1).into();
        fields[format!("{step}_event_type")] = of.into();
        assert_eq!(fields.as_object().unwrap().len() as u32, 10 + 9 * level);
        fields
    };
    let last = [0, 100].map(|start| {
        let first = matched(start, 0, None);
        (1..LEVELS).fold(first, |taken, level| matched(start, level, Some(&taken)))
    });
    check(&vpl, &events, &last);
}

// ---------------------------------------------------------------------------
// The key of a match
// ---------------------------------------------------------------------------

/// Two users, and a third match of ann's in a later window.
const LOGINS: Events<'_> = &[
    (0, "Login", r#""user": "ann""#),
    (10, "Login", r#""user": "bob""#),
    (20, "Transfer", r#""user": "ann", "amount": 10"#),
    (30, "Transfer", r#""user": "bob", "amount": 20"#),
    (60, "Login", r#""user": "ann""#),
    (70, "Transfer", r#""user": "ann", "amount": 5"#),
    (800, "Login", r#""user": "ann""#),
    (810, "Transfer", r#""user": "ann", "amount": 7"#),
];

/// The stream `S` of the matches of a login and a transfer by `user`, up to
/// the operators that read them: in the pattern's own stream, inline or
/// named, and in a stream below.
fn by_user() -> [String; 6] {
    let pair = "Login as l -> Transfer as t";
    let keyed = format!("{pair}\n    .within(5m)\n    .partition_by(user)");
    [
        format!("stream S = {keyed}"),
        format!("stream S = {pair}\n    .within(5m)\n    .partition_by(t.user)"),
        format!("pattern P = {pair} within 5m partition by user\n\nstream S = P"),
        format!("stream M = {keyed}\n\nstream S = M\n    .partition_by(user)"),
        format!("stream M = {keyed}\n    .emit()\n\nstream S = M\n    .partition_by(user)"),
        format!(
            "pattern P = {pair} within 5m partition by user\n\nstream M = P\n\n\
             stream S = M\n    .partition_by(user)"
        ),
    ]
}

/// A window over the matches of a pattern by key has one count per key, in
/// the pattern's own stream as in a stream below, whichever window it is.
#[test]
fn a_window_over_the_matches_of_a_pattern_by_key_counts_per_key() {
    let count = "    .aggregate(n: count(), total: sum(t.amount))\n    \
                 .emit(user: user, n: n, total: total)\n";
    let of = |user, n, total| json!({ "user": user, "n": n, "total": total });
    let windows = [
        (
            "10m",
            vec![of("ann", 2, 15.0), of("bob", 1, 20.0), of("ann", 1, 7.0)],
        ),
        (
            "10m, sliding: 5m",
            vec![of("ann", 2, 15.0), of("bob", 1, 20.0), of("ann", 1, 7.0)],
        ),
        (
            "session: 1m",
            vec![of("bob", 1, 20.0), of("ann", 2, 15.0), of("ann", 1, 7.0)],
        ),
        ("2", vec![of("ann", 2, 15.0)]),
        (
            "2, sliding: 1",
            vec![of("ann", 2, 15.0), of("ann", 2, 12.0)],
        ),
    ];
    for (window, expected) in &windows {
        for stream in by_user() {
            let vpl = format!("{stream}\n    .window({window})\n{count}");
            check(&vpl, LOGINS, expected);
        }
        // The key below the window, which is then one for every user: a
        // window of time counts the same for each.
        if window.starts_with("10m") {
            let below = by_user()[0].replace(
                "\n    .partition_by(user)",
                &format!("\n    .window({window})\n    .partition_by(user)"),
            );
            check(&format!("{below}\n{count}"), LOGINS, expected);
        }
    }
}

/// The key is a name of the match: each operator reads it, and so does a
/// stream below.
#[test]
fn a_match_gives_the_key_of_its_pattern() {
    let ann = |amount| json!({ "user": "ann", "amount": amount });
    let bob = json!({ "user": "bob", "amount": 20 });
    for stream in by_user() {
        // A stream below that partitions the matches has a window.
        let stream = stream.replace("stream S = M\n    .partition_by(user)", "stream S = M");
        for operators in [
            ".emit(user: user, amount: t.amount)",
            ".select(user, amount: t.amount)\n    .emit()",
            ".where(user == \"ann\" or user == \"bob\")\n    .emit(user: user, amount: t.amount)",
        ] {
            check(
                &format!("{stream}\n    {operators}\n"),
                LOGINS,
                &[ann(10), bob.clone(), ann(5), ann(7)],
            );
        }
        check(
            &format!(
                "{stream}\n    .where(user == \"bob\")\n    .emit(user: user, amount: t.amount)\n"
            ),
            LOGINS,
            std::slice::from_ref(&bob),
        );
    }
}

/// The key is as the first event of the match holds it, and the field of a
/// step as its own event does.
#[test]
fn the_key_of_a_match_leaves_the_fields_of_its_steps() {
    let keyed = |key: &str, emit: &str| {
        format!(
            "stream S = A as a -> B as b\n    .within(1m)\n    .partition_by({key})\n    \
             .emit({emit})\n"
        )
    };
    let rows: [(String, Events<'_>, Value); 7] = [
        // `7` and `7.0` are one key.
        (
            keyed("k", "k: k, a: a.k, b: b.k"),
            &[(0, "A", r#""k": 7.0"#), (1, "B", r#""k": 7"#)],
            json!({ "k": 7.0, "a": 7.0, "b": 7 }),
        ),
        (
            keyed("k", "k: k, a: a.k, b: b.k"),
            &[(0, "A", r#""k": null"#), (1, "B", r#""k": null"#)],
            json!({ "k": null, "a": null, "b": null }),
        ),
        // The key's name is the one a step's field has on the match, or the
        // match's own.
        (
            keyed("a_id", "key: a_id, step: a.id, other: b.a_id"),
            &[
                (0, "A", r#""id": 1, "a_id": 9"#),
                (1, "B", r#""id": 2, "a_id": 9"#),
            ],
            json!({ "key": 9, "step": 1, "other": 9 }),
        ),
        (
            keyed("a_id", "key: a_id, step: a.id is null"),
            &[(0, "A", r#""a_id": 9"#), (1, "B", r#""a_id": 9"#)],
            json!({ "key": 9, "step": true }),
        ),
        (
            keyed("stream", "key: stream, of: event_type"),
            &[
                (0, "A", r#""stream": "cam 1""#),
                (1, "B", r#""stream": "cam 1""#),
            ],
            json!({ "key": "cam 1", "of": "S" }),
        ),
        // A closure, and an absence, which its first event opened.
        (
            "pattern P = all A as a within 1m partition by k\n\n\
             stream S = P\n    .emit(k: k, n: count(a))\n"
                .to_string(),
            &[(0, "A", r#""k": "x""#), (1, "B", r#""k": "x""#)],
            json!({ "k": "x", "n": 1 }),
        ),
        (
            "pattern P = A as a -> NOT B within 10s partition by k\n\n\
             stream S = P\n    .emit(k: k, a: a.v)\n"
                .to_string(),
            &[
                (0, "A", r#""k": "x", "v": 1"#),
                (20, "A", r#""k": "y", "v": 2"#),
            ],
            json!({ "k": "x", "a": 1 }),
        ),
    ];
    for (vpl, events, expected) in rows {
        let outputs = given(&vpl, events);
        assert_eq!(outputs.first(), Some(&expected), "{outputs:?}\n{vpl}");
    }
    // Both orders of an `and`.
    let either = "pattern P = (A as a and B as b) within 1m partition by k\n\n\
                  stream S = P\n    .emit(k: k, a: a.v, b: b.v)\n";
    for events in [
        [(0, "A", r#""k": 7, "v": 1"#), (1, "B", r#""k": 7, "v": 2"#)],
        [(0, "B", r#""k": 7, "v": 2"#), (1, "A", r#""k": 7, "v": 1"#)],
    ] {
        check(either, &events, &[json!({ "k": 7, "a": 1, "b": 2 })]);
    }
}

/// A snapshot whose matches carry no key: the run it holds gives its match
/// the key, which is read off its events, and each match its windows hold,
/// by key now, joins no key and counts in `filters_without_value`.
///
/// `Program::snapshot` wrote the fixture at e0b535c2, from this program,
/// after four events that make a match for `x` and one for `y`, and an `A`
/// of `x` that waits.
#[test]
fn a_run_of_a_snapshot_without_keys_gives_its_match_the_key() {
    let vpl = "pattern P = A as a -> B as b within 5m partition by k\n\n\
               stream S = P\n    .window(10m)\n    .aggregate(n: count())\n    \
               .emit(k: k, n: n)\n\n\
               stream Three = P\n    .window(3)\n    .aggregate(n: count())\n    \
               .emit(k: k, n: n)\n";
    let snapshot = include_bytes!("fixtures/matches_without_key_at_e0b535c2.json");
    let mut program = Program::compile(vpl).unwrap();
    program.restore(snapshot).unwrap();
    assert_eq!(program.losses().filters_without_value, 2 + 2);
    let last = format!(r#"{{"timestamp": "{}", "k": "x"}}"#, clock(5));
    let mut emits = program.feed_json("B", last.as_bytes()).unwrap();
    emits.extend(program.end_of_input().unwrap());
    let given: Vec<Value> = emits.iter().map(Emit::to_json).collect();
    assert_eq!(given.len(), 1, "{given:?}");
    assert_eq!((&given[0]["k"], &given[0]["n"]), (&json!("x"), &json!(1)));
    assert_eq!(program.losses().filters_without_value, 2 + 2);
}

/// A match that a snapshot of an earlier version holds has its fields, and
/// not the events its steps took: `b_v` reads the one, and `b.v`, `sum(b.v)`
/// and `count(b)` have no value on it. A match made after the restore has all.
///
/// `Program::snapshot` wrote the fixture at 531e4d24, from this program, after
/// four events that make one match.
#[test]
fn a_match_of_an_older_snapshot_has_its_fields_alone() {
    let vpl = "stream M = A as a -> all B as b -> C as c\n    .within(1m)\n    .longest()\n\n\
               stream S = M\n    .window(2)\n    \
               .aggregate(fields: sum(b_v), steps: sum(b.v), n: sum(count(b)), \
               first: first(b_timestamp))\n    \
               .emit(fields: fields, steps: steps, n: n, first: first)\n";
    let snapshot = include_bytes!("fixtures/match_in_a_window_at_531e4d24.json");
    let mut program = Program::compile(vpl).unwrap();
    program.restore(snapshot).unwrap();
    let mut given = Vec::new();
    for (second, ty) in [(5, "A"), (6, "B"), (7, "B"), (8, "C")] {
        let payload = format!(r#"{{"timestamp": {}, "v": {}}}"#, second * 1000, second);
        given.extend(program.feed_json(ty, payload.as_bytes()).unwrap());
    }
    let [emit] = given.as_slice() else {
        panic!("{given:?}");
    };
    let given = ["fields", "steps", "n", "first"].map(|name| emit.to_json()[name].clone());
    assert_eq!(given, [json!(10.0), json!(7.0), json!(2.0), json!(2000)]);
}

/// A snapshot with a match that lacks an event one of its steps took is
/// refused, wherever it holds the match, and leaves the program as it was.
#[test]
fn a_match_without_an_event_of_its_steps_is_not_restored() {
    /// Change the step `b` of each match in `snapshot`; how many there are.
    fn change(snapshot: &mut Value, how: fn(&mut Value)) -> usize {
        match snapshot {
            Value::Object(fields) => match fields.get_mut("steps") {
                Some(steps) => {
                    how(&mut steps[1]);
                    1
                }
                None => fields.values_mut().map(|v| change(v, how)).sum(),
            },
            Value::Array(items) => items.iter_mut().map(|v| change(v, how)).sum(),
            _ => 0,
        }
    }
    // Of a list of five events, the step took those at 1, 2 and 3.
    let changes: [fn(&mut Value); 6] = [
        |b| b["events"][1] = json!(33),
        |b| b["events"][1] = json!(5),
        |b| b["events"] = json!([]),
        |b| b["count"] = json!(2),
        |b| b["count"] = json!(5),
        // Without a count it is a source of a join, which gives one event.
        |b| (b["count"], b["events"]) = (Value::Null, json!([1, 2])),
    ];
    for reader in [
        "M\n    .window(2)\n    .aggregate(n: count())\n    .emit(n: n)",
        "M\n    .partition_by(k)\n    .window(2)\n    .aggregate(n: count())\n    .emit(n: n)",
        "M as m -> D as d\n    .within(1m)\n    .emit(v: m.b_v)",
        "join(M, D)\n    .on(M.k == D.k)\n    .window(1m)\n    .emit(v: M.b_v)",
    ] {
        let vpl = format!(
            "stream M = A as a -> all B as b -> C as c\n    .partition_by(k)\n    .within(1m)\n    \
             .longest()\n    .where(sum(b.v) > 0)\n\nstream S = {reader}\n"
        );
        let mut program = Program::compile(&vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
        for (v, ty) in ["A", "B", "B", "B", "C"].into_iter().enumerate() {
            let payload = format!(r#"{{"timestamp": {}, "k": 1, "v": {v}}}"#, v * 1000);
            program.feed_json(ty, payload.as_bytes()).unwrap();
        }
        let held = |program: &Program| -> Value {
            let checkpoint: EngineCheckpoint = deserialize(&program.snapshot().unwrap()).unwrap();
            serde_json::to_value(checkpoint).unwrap()
        };
        let before = held(&program);
        for (i, how) in changes.into_iter().enumerate() {
            let mut changed = before.clone();
            assert_ne!(change(&mut changed, how), 0, "{vpl}");
            let changed: EngineCheckpoint = serde_json::from_value(changed).unwrap();
            let changed = serialize(&changed, CheckpointFormat::active()).unwrap();
            let refused = program.restore(&changed).map_err(|e| e.to_string());
            let why = "snapshot: Serialization error: \
                       a match of 'M' without an event that its step 'b' took";
            assert_eq!(refused, Err(why.into()), "change {i}:\n{vpl}");
            assert_eq!(held(&program), before, "change {i}:\n{vpl}");
        }
    }
}

// ---------------------------------------------------------------------------
// The type and the time of an event
// ---------------------------------------------------------------------------

const MIXED: Events<'_> = &[
    (0, "A", r#""v": 1"#),
    (1, "B", r#""v": 2"#),
    (1, "A", r#""v": 3"#),
    (3, "B", r#""v": 4"#),
    (3, "B", r#""v": 5"#),
];

/// `event_type` is the type of the event, and `timestamp` its time, in each
/// operator of a stream: as the key of a window and in what an aggregate
/// reads too. On a result, the type is the stream's name.
#[test]
fn a_stream_reads_the_type_and_the_time_of_its_events() {
    let of = |operators: &str| format!("stream S = merge(A, B)\n    {operators}\n");
    for (operators, expected) in [
        (
            ".where(event_type == \"B\")\n    .emit(v: v, of: event_type)",
            vec![
                json!({ "v": 2, "of": "B" }),
                json!({ "v": 4, "of": "B" }),
                json!({ "v": 5, "of": "B" }),
            ],
        ),
        (
            ".select(v, of: event_type, at: timestamp)\n    .where(of == \"A\")\n    .emit()",
            vec![
                json!({ "v": 1, "of": "A", "at": millis(0) }),
                json!({ "v": 3, "of": "A", "at": millis(1) }),
            ],
        ),
        (
            ".partition_by(event_type)\n    .window(1m)\n    \
             .aggregate(n: count(), last: last(v), kinds: count_distinct(event_type))\n    \
             .emit(of: event_type, n: n, last: last, kinds: kinds)",
            vec![
                json!({ "of": "A", "n": 2, "last": 3, "kinds": 1 }),
                json!({ "of": "B", "n": 3, "last": 5, "kinds": 1 }),
            ],
        ),
        (
            ".partition_by(event_type)\n    .window(2)\n    .aggregate(sum: sum(v))\n    \
             .emit(of: event_type, sum: sum)",
            vec![
                json!({ "of": "A", "sum": 4.0 }),
                json!({ "of": "B", "sum": 6.0 }),
            ],
        ),
        (
            ".partition_by(timestamp)\n    .window(2)\n    \
             .aggregate(sum: sum(v), at: last(timestamp))\n    .emit(at: at, sum: sum)",
            vec![
                json!({ "at": millis(1), "sum": 5.0 }),
                json!({ "at": millis(3), "sum": 9.0 }),
            ],
        ),
        (
            ".window(5)\n    .aggregate(first: first(event_type), last: last(event_type), \
             kinds: count_distinct(event_type), from: first(timestamp))\n    \
             .emit(first: first, last: last, kinds: kinds, from: from, of: event_type)",
            vec![json!({
                "first": "A", "last": "B", "kinds": 2, "from": millis(0), "of": "S",
            })],
        ),
    ] {
        check(&of(operators), MIXED, &expected);
    }

    // In a function, of the event it is called on.
    let vpl = "fn kind() -> str:\n    return event_type\n\n\
               stream S = merge(A, B)\n    .where(kind() == \"A\")\n    .emit(v: v)\n";
    check(vpl, MIXED, &[json!({ "v": 1 }), json!({ "v": 3 })]);
}

/// On a stream with no `->`, the alias of the source names the event in the
/// body of a function too, wherever the stream calls it. A parameter of that
/// name comes first.
#[test]
fn the_alias_of_a_source_names_its_event_in_the_body_of_a_function() {
    let program = |operators: &str| {
        format!(
            "fn v() -> any:\n    return s.v\n\n\
             fn of() -> any:\n    return s.event_type\n\n\
             fn other(s: any) -> any:\n    return s.v\n\n\
             fn give():\n    emit Given(v: s.v, at: s.timestamp)\n\n\
             stream S = B as s\n    {operators}\n"
        )
    };
    for (operators, expected) in [
        (
            ".emit(v: v(), of: of(), other: other({ v: 7 }))",
            [2, 4, 5]
                .map(|v| json!({ "v": v, "of": "B", "other": 7 }))
                .to_vec(),
        ),
        (
            ".where(v() > 2)\n    .select(v: s.v, twice: [v(), v()])\n    .emit(v: s.v, twice: twice)",
            [4, 5]
                .map(|v| json!({ "v": v, "twice": [v, v] }))
                .to_vec(),
        ),
        (
            ".window(3)\n    .aggregate(top: max(v()), n: count(distinct(v())))\n    \
             .emit(top: top, n: n)",
            vec![json!({ "top": 5.0, "n": 3 })],
        ),
        (
            ".process(give())",
            [(2, 1), (4, 3), (5, 3)]
                .map(|(v, at)| json!({ "v": v, "at": millis(at) }))
                .to_vec(),
        ),
    ] {
        check(&program(operators), MIXED, &expected);
    }
}

/// A pattern by the type or by the time of its events takes the events that
/// share it.
#[test]
fn a_pattern_by_the_type_or_the_time_of_its_events_takes_those_that_share_it() {
    let pair = |first: &str, second: &str, key: &str| {
        format!(
            "stream S = {first} as x -> {second} as y\n    .within(1m)\n    \
             .partition_by({key})\n    .emit(x: x.v, y: y.v, key: {key})\n"
        )
    };
    let of_two = |x, y, key: Value| json!({ "x": x, "y": y, "key": key });
    check(
        &pair("B", "B", "event_type"),
        MIXED,
        &[of_two(2, 4, json!("B")), of_two(4, 5, json!("B"))],
    );
    check(&pair("A", "B", "event_type"), MIXED, &[]);
    check(
        &pair("B", "A", "timestamp"),
        MIXED,
        &[of_two(2, 3, json!(millis(1)))],
    );
    check(
        &pair("B", "B", "timestamp"),
        MIXED,
        &[of_two(4, 5, json!(millis(3)))],
    );
}

/// The condition of a step reads the type of its own event and of those of
/// the steps before it, in its `where` and in the `.where()` after the last
/// step: with one run that waits, and with more than it takes for the runs
/// to be filed by what the condition compares.
#[test]
fn the_condition_of_a_step_reads_the_types_of_its_events() {
    let filtered = "stream Big = A\n    .where(v > 0)\n\nstream Late = B\n    .where(v > 0)\n\n";
    let mut programs = Vec::new();
    for runs in [1, 10] {
        for (condition, holds) in [
            ("y.event_type == \"B\"", true),
            ("y.event_type == \"A\"", false),
            ("y.event_type != \"B\"", false),
            ("y.event_type != x.event_type", true),
            ("y.event_type == x.event_type", false),
            ("x.event_type == \"A\"", true),
            ("x.event_type == \"B\"", false),
            ("y.after == x.event_type", true),
            ("y.after == y.event_type", false),
            ("starts_with(y.event_type, \"B\")", true),
            ("starts_with(x.event_type, y.event_type)", false),
            ("y.v > 1 and x.v < y.v and x.event_type == y.after", true),
        ] {
            for (first, second) in [("A", "B"), ("Big", "B"), ("A", "Late"), ("Big", "Late")] {
                let own = condition.replace("y.", "");
                for steps in [
                    format!("{first} as x -> {second} where {own} as y\n    .within(1m)"),
                    format!(
                        "{first} as x -> {second} as y\n    .within(1m)\n    .where({condition})"
                    ),
                ] {
                    let vpl = format!(
                        "{filtered}stream S = {steps}\n    \
                         .emit(a: x.event_type, b: y.event_type)\n"
                    );
                    programs.push((vpl, runs, holds));
                }
            }
        }
    }
    on_threads(&programs, |(vpl, runs, holds)| {
        let mut events = vec![(0, "A", r#""v": 1"#); *runs];
        events.push((1, "B", r#""v": 2, "after": "A""#));
        let matches = if *holds { *runs } else { 0 };
        check(vpl, &events, &vec![json!({ "a": "A", "b": "B" }); matches]);
    });
}

/// A step that reads the results of a stream finds the stream's name, in its
/// condition as on the match, and one that names a stream which only filters
/// the type of its source: in a sequence as in a pattern of its own.
#[test]
fn a_step_on_a_stream_reads_one_type_in_its_condition_and_on_the_match() {
    let streams = "stream Big = A\n    .where(v > 0)\n\n\
                   stream Told = A\n    .emit(v: v)\n\n";
    for (pattern, of) in [
        (
            "stream S = Told as x -> B where @ as y\n    .within(1m)",
            "Told",
        ),
        (
            "stream S = Big as x -> B where @ as y\n    .within(1m)",
            "A",
        ),
        (
            "pattern P = Told as x -> B where @ as y within 1m\n\nstream S = P",
            "Told",
        ),
        (
            "pattern P = Big as x -> B where @ as y within 1m\n\nstream S = P",
            "A",
        ),
    ] {
        let events: Events<'_> = &[(0, "A", r#""v": 1"#), (1, "B", r#""v": 2"#)];
        for (name, expected) in [(of, vec![json!({ "of": of })]), ("Other", vec![])] {
            let condition = format!("x.event_type == \"{name}\"");
            let step = format!(
                "{streams}{}\n    .emit(of: x.event_type)\n",
                pattern.replace('@', &condition)
            );
            check(&step, events, &expected);
            let on_the_match = format!(
                "{streams}{}\n    .where({condition})\n    .emit(of: x.event_type)\n",
                pattern.replace("where @ ", "")
            );
            check(&on_the_match, events, &expected);
        }
    }
}

/// A join reads the results of a source, under the name of its stream. One
/// with no operator, wherever it is declared, gives the events it reads, and so
/// does one that reads another such stream.
#[test]
fn a_join_reads_the_type_its_source_gives() {
    let join = "stream S = join(A, F)\n    .on(A.k == F.k)\n    .window(1m)\n    \
                .where(F.event_type == A.next)\n    .emit(of: F.event_type, a: A.event_type)\n";
    for (streams, of) in [
        ("stream F = B\n    .where(v > 0)\n\n@", "F"),
        ("stream F = B\n    .emit(k: k)\n\n@", "F"),
        ("stream F = merge(B, C)\n\n@", "F"),
        ("@\nstream F = B\n", "B"),
        ("stream F = B\n\n@", "B"),
        ("stream G = B\n\nstream F = G\n\n@", "B"),
        ("@\nstream F = G\n\nstream G = B\n", "B"),
        ("stream G = B\n    .where(v > 0)\n\nstream F = G\n\n@", "G"),
    ] {
        let vpl = streams.replace('@', join);
        let a = format!(r#""k": 1, "next": "{of}""#);
        let events: Events<'_> = &[(0, "A", &a), (1, "B", r#""k": 1, "v": 2"#)];
        check(&vpl, events, &[json!({ "of": of, "a": "A" })]);
    }
}

/// The matches that a join takes may have a source of one name, or a step:
/// `Seen.name` is then that of the first in the join that gives it a value, as
/// a bare name is, wherever the match goes.
#[test]
fn a_name_that_two_sources_have_is_read_where_it_has_a_value() {
    let sources = "stream Seen = process\n\n\
        stream Counts = Seen\n    .partition_by(host)\n    .window(1)\n    \
        .aggregate(seen: count())\n\n\
        stream Explained = join(network, Seen)\n    \
        .on(network.host == Seen.host)\n    .window(1m)\n\n\
        stream Counted = left_join(network, Counts)\n    \
        .on(network.host == Counts.host)\n    .window(1m)\n\n\
        stream First = A as a -> B as b\n    .within(1m)\n\n\
        stream Second = A as a -> C as b\n    .within(1m)\n\n\
        stream b = process\n\n\
        stream Known = join(network, b)\n    \
        .on(network.host == b.host)\n    .window(1m)\n\n\
        stream c = A as a -> C as c\n    .within(1m)\n\n\
        fn name():\n    return Seen.name\n\n";
    let events: Events<'_> = &[
        (0, "process", r#""host": "h", "name": "curl""#),
        (1, "network", r#""host": "h", "port": 443"#),
        (2, "A", r#""k": "h""#),
        (3, "B", r#""v": 2"#),
        (4, "C", r#""w": 3"#),
    ];
    let of_sources = json!({ "name": "curl", "seen": 1, "host": "h" });
    let of_steps = json!({ "v": 2, "w": 3, "n": 1 });
    let of_both = json!({ "name": "curl", "w": 3, "first": 3, "n": 1 });
    let of_its_own = json!({ "first": 3, "last": 3, "n": 1 });
    let mut programs = Vec::new();
    for [one, other] in [["Explained", "Counted"], ["Counted", "Explained"]] {
        let join =
            format!("join({one}, {other})\n    .on({one}.host == {other}.host)\n    .window(1m)\n");
        for (reader, name, of) in [
            ("stream S = @", "Seen.name", "Seen"),
            ("stream S = @", "`Seen.name`", "Seen"),
            ("stream S = @", "name()", "Seen"),
            ("stream All = @\nstream S = All\n", "Seen.name", "Seen"),
            ("stream All = @\nstream S = All\n", "name()", "Seen"),
            (
                "stream All = @\nstream S = All as m\n",
                "m.Seen.name",
                "m.Seen",
            ),
        ] {
            let read = format!("    .where({name} == \"curl\")\n    ")
                + &format!(".emit(name: {name}, seen: {of}.seen, host: {of}.host)\n");
            let vpl = [sources, &reader.replace('@', &join), &read].concat();
            programs.push((vpl, &of_sources));
        }
    }
    for [one, other] in [["First", "Second"], ["Second", "First"]] {
        let vpl = format!(
            "{sources}stream S = join({one}, {other})\n    .on({one}.a_k == {other}.a_k)\n    \
             .window(1m)\n    .emit(v: b.v, w: b.w, n: count(b))\n"
        );
        programs.push((vpl, &of_steps));
    }
    // A source of one, a step of the other: `count(b)` is of a step.
    for (join, on) in [
        ("join(Known, Second)", "Known.host == Second.a_k"),
        ("join(Second, Known)", "Second.a_k == Known.host"),
    ] {
        let vpl = format!(
            "{sources}stream S = {join}\n    .on({on})\n    .window(1m)\n    \
             .emit(name: b.name, w: b.w, first: first(b).w, n: count(b))\n"
        );
        programs.push((vpl, &of_both));
    }
    // So it is where the stream that gives the match has the step's name.
    let vpl = format!(
        "{sources}stream S = join(c, network)\n    .on(c.a_k == network.host)\n    \
         .window(1m)\n    .emit(first: first(c).w, last: c[0].w, n: count(c))\n"
    );
    programs.push((vpl, &of_its_own));
    on_threads(&programs, |(vpl, gives)| {
        check(vpl, events, std::slice::from_ref(*gives));
    });
}

/// An event may carry an object under the name of its type: `process.name` is
/// the event's field `name`, then what that object holds.
#[test]
fn an_object_with_the_name_of_its_event_is_read() {
    let events: Events<'_> = &[
        (
            0,
            "process",
            r#""k": 1, "process": {"name": "curl", "pid": 7}"#,
        ),
        (
            1,
            "process",
            r#""k": 2, "pid": 8, "process": {"name": "nc", "pid": 9}"#,
        ),
        (2, "Host", r#""k": 1, "host": "h""#),
    ];
    let both = &[
        json!({ "name": "curl", "pid": 7, "k": 1 }),
        json!({ "name": "nc", "pid": 8, "k": 2 }),
    ];
    let emit = "    .where(process.name != \"\")\n    \
                .emit(name: process.name, pid: process.pid, k: process.k)\n";
    let by_alias = "stream S = process as p\n    .where(p.process.name != \"\")\n    \
                    .emit(name: p.process.name, pid: p.process.pid, k: p.k)\n";
    let by_body = "fn name():\n    return process.name\n\nfn pid():\n    return process.pid\n\n\
                   stream S = process\n    .emit(name: name(), pid: pid(), k: k)\n";
    for vpl in [&format!("stream S = process\n{emit}"), by_alias, by_body] {
        check(vpl, events, both);
    }
    // The matches of a join that has the name of the object, in its own
    // operators and below.
    let join = "stream process = join(Seen, Host)\n    .on(Seen.k == Host.k)\n    .window(1m)\n";
    let seen = "stream Seen = Process\n\n";
    let events: Events<'_> = &[
        (
            0,
            "Process",
            r#""k": 1, "process": {"name": "curl", "pid": 7}"#,
        ),
        (2, "Host", r#""k": 1, "host": "h""#),
    ];
    for vpl in [
        format!("{seen}{join}{emit}\nstream S = process\n    .emit(name: name, pid: pid, k: k)\n"),
        format!("{seen}{join}\nstream S = process\n{emit}"),
    ] {
        check(&vpl, events, &both[..1]);
    }
}

/// Two events that share an alias are told apart by their type, on the
/// match and in the condition of a later step.
#[test]
fn an_alias_of_two_types_is_told_apart_by_its_type() {
    let events: Events<'_> = &[
        (1, "Transfer", r#""order": 1"#),
        (2, "Card", r#""order": 2"#),
        (3, "Shipped", r#""order": 1"#),
        (4, "Shipped", r#""order": 2"#),
    ];
    for (by, order) in [("Transfer", 1), ("Card", 2)] {
        let expected = [json!({ "order": order, "by": by })];
        let pattern = |and: &str| {
            format!(
                "pattern Paid = (Card as p or Transfer as p)\n    \
                 -> Shipped where order == p.order{and} as s within 1h\n\nstream S = Paid\n"
            )
        };
        let is = format!("p.event_type == \"{by}\"");
        let emit = "    .emit(order: s.order, by: p.event_type)\n";
        check(
            &format!("{}{emit}", pattern(&format!(" and {is}"))),
            events,
            &expected,
        );
        check(
            &format!("{}    .where({is})\n{emit}", pattern("")),
            events,
            &expected,
        );
    }
}

const CLOSURE: Events<'_> = &[
    (0, "A", r#""v": 0"#),
    (1, "B", r#""v": 1"#),
    (2, "B", r#""v": 2"#),
    (3, "C", r#""v": 3"#),
];

/// The type and the time of an event that a closure took are read alike,
/// whichever way the expression comes to the event, and in every operator.
#[test]
fn the_events_a_closure_took_give_their_type_and_their_time() {
    let functions = "fn ty(e: any) -> any:\n    return e.event_type\n\n\
                     fn tm(e: any) -> any:\n    return e.timestamp\n\n\
                     fn through(e: any) -> any:\n    let of = ty(e)\n    return of\n\n\
                     fn show(x: any):\n    emit Shown(x: x)\n\n";
    let pattern = "stream S = A as a -> all B as b -> C as c\n    .within(1m)\n    .longest()\n";
    let (ty, tm) = (json!("B"), json!(millis(1)));
    let rows = [
        ("first(b).@", ty.clone(), tm.clone()),
        ("last(b).@", ty.clone(), json!(millis(2))),
        ("b.@", ty.clone(), json!(millis(2))),
        ("b[0].@", ty.clone(), tm.clone()),
        ("b[b.LEN - 1].@", ty.clone(), json!(millis(2))),
        ("b[0][\"@\"]", ty.clone(), tm.clone()),
        ("get(b[0], \"@\")", ty.clone(), tm.clone()),
        ("collect(b)[0].@", ty.clone(), tm.clone()),
        ("[b[0]][0].@", ty.clone(), tm.clone()),
        ("{\"e\": b[0]}[\"e\"].@", ty.clone(), tm.clone()),
        ("(if a.v > 0 then b[1] else b[0]).@", ty.clone(), tm.clone()),
        ("#(b[0])", ty.clone(), tm.clone()),
        ("#(first(b))", ty.clone(), tm.clone()),
        ("#(collect(b)[0])", ty, tm),
        (
            "collect(b.@)",
            json!(["B", "B"]),
            json!([millis(1), millis(2)]),
        ),
        (
            "collect(b).map(e => e.@)",
            json!(["B", "B"]),
            json!([millis(1), millis(2)]),
        ),
        (
            "collect(b).filter(e => e.@ == b[0].@).len()",
            json!(2),
            json!(1),
        ),
    ];
    let mut programs = Vec::new();
    for (read, of_the_type, of_the_time) in rows {
        for (name, function, expected) in [
            ("event_type", "ty", of_the_type),
            ("timestamp", "tm", of_the_time),
        ] {
            let read = read.replace('@', name).replace('#', function);
            for operators in [
                format!(".emit(x: {read})"),
                format!(".select(x: {read})\n    .emit(x: x)"),
                format!(".where({read} == {read})\n    .emit(x: {read})"),
                format!(".process(show({read}))"),
            ] {
                let vpl = format!("{functions}{pattern}    {operators}\n");
                programs.push((vpl, json!({ "x": expected })));
            }
        }
    }
    on_threads(&programs, |(vpl, expected)| {
        check(vpl, CLOSURE, std::slice::from_ref(expected));
    });
    check(
        &format!("{functions}{pattern}    .emit(x: through(b[0]))\n"),
        CLOSURE,
        &[json!({ "x": "B" })],
    );
    // An event given whole has both, whatever the program reads.
    check(
        &format!("{pattern}    .emit(x: keys(b[0]))\n"),
        CLOSURE,
        &[json!({ "x": ["timestamp", "v", "event_type"] })],
    );
}

/// A field with one of the two names: the event's time is read before it,
/// and its type after it, wherever it is read.
#[test]
fn a_field_named_as_the_type_is_read_before_it() {
    // A result holds one that its `.emit()` names.
    let named = "stream Q = A\n    .emit(event_type: 7, v: v)\n\n\
                 stream Both = merge(Q, B)\n\n";
    let events: Events<'_> = &[
        (0, "A", r#""v": 1"#),
        (1, "B", r#""v": 2"#),
        (2, "A", r#""v": 3"#),
        (3, "C", r#""v": 4"#),
    ];
    for (stream, expected) in [
        (
            "stream S = merge(Q, B)\n    .emit(of: event_type)\n",
            vec![json!({ "of": 7 }), json!({ "of": "B" }), json!({ "of": 7 })],
        ),
        (
            "stream S = merge(Q, B)\n    .partition_by(event_type)\n    .window(1m)\n    \
             .aggregate(n: count(), of: last(event_type))\n    .emit(key: event_type, of: of, n: n)\n",
            vec![
                json!({ "key": 7, "of": 7, "n": 2 }),
                json!({ "key": "B", "of": "B", "n": 1 }),
            ],
        ),
        (
            "stream S = Q as a -> Q where event_type == a.event_type as b\n    .within(1m)\n    \
             .emit(of: a.event_type, v: b.v, first: first(b).event_type)\n",
            vec![json!({ "of": 7, "v": 3, "first": 7 })],
        ),
        (
            "stream S = A as a -> all Both as b -> C as c\n    .within(1m)\n    \
             .where(count(b) == 2)\n    .emit(of: collect(b).map(e => e.event_type))\n",
            vec![json!({ "of": [7, "Both"] })],
        ),
        // The type an output is published with, which the stream below reads.
        (
            "stream R = A\n    .emit(event_type: \"Alert\", v: v)\n\n\
             stream S = R\n    .where(event_type == \"Alert\")\n    .emit(of: event_type, v: v)\n",
            vec![json!({ "of": "Alert", "v": 1 }), json!({ "of": "Alert", "v": 3 })],
        ),
    ] {
        check(&format!("{named}{stream}"), events, &expected);
    }
}

/// Both names are read of any event: nothing is said of them where the
/// events a program reads are declared without them.
#[test]
fn nothing_is_said_of_the_type_nor_of_the_time_of_a_declared_event() {
    let declared = "event A:\n    k: str\n\nevent B:\n    k: str\n\n";
    for stream in [
        "stream S = A\n    .where(event_type == \"A\" and timestamp > 0)\n    \
         .emit(of: event_type, at: timestamp)\n",
        "stream S = A as a\n    .partition_by(event_type)\n    .window(5)\n    \
         .aggregate(of: last(a.event_type), at: last(timestamp))\n    .emit(of: of, at: at)\n",
        "stream S = A as a -> B where event_type != a.event_type and timestamp > a.timestamp as b\n    \
         .within(1m)\n    .partition_by(k)\n    \
         .emit(k: k, of: a.event_type, at: b.timestamp, s: event_type)\n",
        "stream S = A as a -> B as b\n    .within(1m)\n    .partition_by(timestamp)\n    \
         .emit(of: b.event_type)\n",
        "stream S = A\n    .partition_by(k)\n    .window(session: 1m)\n    \
         .aggregate(n: count())\n    .emit(k: k, of: event_type)\n",
    ] {
        let warnings = Program::check_with_warnings(&format!("{declared}{stream}")).unwrap();
        assert_eq!(warnings, Vec::<String>::new(), "{stream}");
    }
}

/// The type, the time and the names near them, each in a place that nothing
/// else shares: what a window and an aggregate count, a step compares, a
/// pattern is keyed by, a result has.
#[test]
fn a_name_that_every_event_has_is_read_in_each_place() {
    let either = |ops: &str, r: &str| {
        format!("stream S = merge(A, B)\n{ops}    .aggregate(r: {r})\n    .emit(r: r)\n")
    };
    let pair = |second: &str| format!("stream S = A as a -> {second} as b\n    .within(1m)\n");
    let closure = |b: &str, r: &str| {
        format!(
            "stream S = A as a -> all B{b} as b -> C as c\n    .within(1m)\n    .longest()\n    \
             .emit(r: {r})\n"
        )
    };
    let by_type = "    .partition_by(event_type)\n";
    let matches = "stream M = A as a -> all B as b -> C as c\n    .within(1m)\n    .longest()\n";
    let programs: Vec<(String, Events<'_>, Value)> = vec![
        // What a window holds.
        (
            either("    .window(3)\n", "count(distinct(event_type))"),
            &[(1, "A", r#""v": 1"#), (2, "B", ""), (3, "A", "")],
            json!([2]),
        ),
        (
            either("    .window(2)\n", "last(event_type)"),
            &[(1, "A", ""), (2, "B", "")],
            json!(["B"]),
        ),
        (
            either(&format!("{by_type}    .window(2, sliding: 1)\n"), "sum(v)"),
            &[(1, "A", r#""v": 1"#), (2, "B", r#""v": 10"#), (3, "A", r#""v": 2"#), (4, "B", r#""v": 20"#)],
            json!([3.0, 30.0]),
        ),
        (
            either(&format!("{by_type}    .window(10s)\n"), "sum(v)"),
            &[(1, "A", r#""v": 1"#), (2, "B", r#""v": 10"#), (3, "A", r#""v": 2"#), (30, "A", r#""v": 5"#)],
            json!([3.0, 10.0, 5.0]),
        ),
        (
            either(&format!("    .window(3)\n{by_type}"), "sum(v)"),
            &[(1, "A", r#""v": 1"#), (2, "B", r#""v": 10"#), (3, "A", r#""v": 2"#)],
            json!([3.0, 10.0]),
        ),
        // What a step compares with the event before it.
        (
            format!("{}    .emit(r: b.v)\n", pair("B where event_type == a.t")),
            &[(1, "A", r#""t": "B""#), (2, "B", r#""v": 2"#)],
            json!([2]),
        ),
        (
            format!("{}    .emit(r: b.v)\n", pair("B where t == a.event_type")),
            &[(1, "A", ""), (2, "B", r#""t": "Z", "v": 1"#), (3, "B", r#""t": "A", "v": 2"#)],
            json!([2]),
        ),
        // The first event of a closure has none before it.
        (
            closure(" where event_type == b.event_type", "count(b)"),
            CLOSURE,
            json!([]),
        ),
        (
            closure(".increasing(event_type)", "count(b)"),
            &[(1, "A", ""), (2, "B", ""), (3, "C", "")],
            json!([1]),
        ),
        // The key of a pattern.
        (
            format!(
                "stream S = A where v == 1 as a -> A where v == 7 as b\n    .not(A where v == 9)\n    \
                 .within(1m)\n{by_type}    .emit(r: b.v)\n"
            ),
            &[(1, "A", r#""v": 1"#), (2, "A", r#""v": 9"#), (3, "A", r#""v": 7"#)],
            json!([]),
        ),
        (
            format!("{}{by_type}    .emit(r: b.v)\n", pair("A")),
            &[(1, "A", ""), (3, "A", r#""v": 7"#)],
            json!([7]),
        ),
        // The type of a result is the name of its stream, in it too.
        (
            "stream S = A\n    .partition_by(k)\n    .window(2)\n    .aggregate(n: count())\n    \
             .emit(r: event_type)\n"
                .to_string(),
            &[(1, "A", r#""k": "q""#), (2, "A", r#""k": "q""#)],
            json!(["S"]),
        ),
        (
            "stream S = A\n    .window(2)\n    .aggregate(n: count())\n    .emit(r: S.n)\n"
                .to_string(),
            &[(1, "A", ""), (2, "A", "")],
            json!([2]),
        ),
        (
            "stream S = join(A, B)\n    .on(A.k == B.k)\n    .window(1m)\n    .emit(r: event_type)\n"
                .to_string(),
            &[(1, "A", r#""k": "q""#), (2, "B", r#""k": "q""#)],
            json!(["S"]),
        ),
        // A source by the name of what its stream reads.
        (
            "stream P = B\n    .where(k != \"\")\n\nstream J = join(A, P)\n    .on(A.k == P.k)\n    \
             .window(1m)\n\nstream S = J\n    .window(2)\n    .aggregate(r: first(B.timestamp))\n    \
             .emit(r: r)\n"
                .to_string(),
            &[(1, "A", r#""k": "q""#), (2, "B", r#""k": "q", "v": 3"#), (3, "B", r#""k": "q", "v": 4"#)],
            json!([millis(2)]),
        ),
        // A field that has the name of something else.
        (
            closure("", "b.LEN"),
            &[(1, "A", ""), (2, "B", r#""LEN": 77"#), (3, "B", r#""LEN": 78"#), (4, "C", "")],
            json!([2]),
        ),
        (
            "stream S = A\n    .emit(r: A.v)\n".to_string(),
            &[(1, "A", r#""v": 1, "A.v": 5"#)],
            json!([5]),
        ),
        // The condition after the last step chooses its event.
        (
            "stream S = A as a -> B as b\n    .where(b.v > 3)\n    .within(1m)\n    .emit(r: b.v)\n"
                .to_string(),
            &[(1, "A", ""), (2, "B", r#""v": 1"#), (3, "B", r#""v": 9"#)],
            json!([9]),
        ),
        // A parameter comes before the alias of the source.
        (
            format!(
                "fn f(s: any) -> any:\n    return s.b.v\n\n{matches}\nstream S = M as s\n    \
                 .emit(r: f({{b: {{v: 77}}}}))\n"
            ),
            CLOSURE,
            json!([77]),
        ),
    ];
    on_threads(&programs, |(vpl, events, results)| {
        let events: Vec<_> = events
            .iter()
            .map(|&(second, event_type, fields)| {
                let fields = if fields.is_empty() {
                    r#""z": 0"#
                } else {
                    fields
                };
                (second, event_type, fields)
            })
            .collect();
        let of_each = results.as_array().unwrap().iter();
        let expected: Vec<Value> = of_each.map(|r| json!({ "r": r })).collect();
        check(vpl, &events, &expected);
    });

    // The type that a `.select()` gives a field of that name.
    let named = "stream X = A\n    .select(k: k, event_type: \"zz\")\n\n\
                 stream S = X as a -> B as b\n    .within(1m)\n    .emit()\n";
    let out = given(named, &[(1, "A", r#""k": 1"#), (2, "B", r#""k": 1"#)]);
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(out[0]["a_event_type"], json!("zz"), "{out:?}");

    // The topic of an output.
    let topic = "connector Out = console()\n\nstream S = A\n    .to(Out, topic: event_type)\n";
    let mut program = Program::compile(topic).unwrap();
    let emits = program.feed_json("A", br#"{"v": 1}"#).unwrap();
    let topics = emits
        .iter()
        .map(|emit| emit.sink.as_ref()?.topic.as_deref());
    assert_eq!(topics.collect::<Vec<_>>(), [Some("A")]);

    // No event is read where the program loads.
    let at_load = "var t: any = 0\nt := timestamp\n\nstream S = A\n    .emit(r: t)\n";
    assert!(Program::compile(at_load).is_err());
}

/// A step whose event has no usable time: its time is no value, in an
/// aggregate too, and the match goes out with its other fields.
#[test]
fn a_step_without_a_usable_time_has_none_in_its_match() {
    let steps = "stream S = A as a -> all B as b -> C as c\n    .within(1m)\n    .longest()\n";
    for (vpl, whole) in [
        (
            format!("{steps}    .emit(r: max(b.timestamp), v: b.v)\n"),
            false,
        ),
        (
            "stream S = A as a -> B as b\n    .within(1m)\n    .emit()\n".to_string(),
            true,
        ),
    ] {
        let mut program = Program::compile(&vpl).unwrap();
        let mut out = Vec::new();
        for (event_type, second, v) in [("A", 1, 1), ("B", 0, 3), ("B", 3, 4), ("C", 4, 9)] {
            let at = if second == 0 {
                "no time".to_string()
            } else {
                clock(second)
            };
            let json = format!(r#"{{"@timestamp": "{at}", "v": {v}}}"#);
            out.extend(program.feed_json(event_type, json.as_bytes()).unwrap());
        }
        out.extend(program.end_of_input().unwrap());
        assert_eq!(out.len(), 1, "{vpl}");
        let out = out[0].to_json();
        if whole {
            assert_eq!(out["b_v"], json!(3), "{out}");
            let names = out.as_object().unwrap().keys();
            let of_the_step = names.filter(|name| name.starts_with("b_"));
            let carried = ["b_@timestamp", "b_event_type", "b_v"];
            assert_eq!(of_the_step.collect::<Vec<_>>(), carried);
        } else {
            assert_eq!((&out["r"], &out["v"]), (&Value::Null, &json!(4)), "{out}");
        }
    }
}
