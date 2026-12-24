//! A sequence step's condition decides as the same condition decides in a
//! `.where()`, and a condition without a value matches nothing and is
//! counted.
//!
//! Three ways a step went wrong without a word:
//!
//! - a step that names a derived stream lost the stream's `.where()` when
//!   the condition used an operator the step compiler did not translate
//!   (`in [...]`, `not in`, `xor`...): the step then took every event of
//!   the stream's source type, and the pattern raised alerts on events the
//!   stream itself rejects;
//! - a call to a user function in a step's `where` had no value, so the step
//!   never matched, and nothing counted it;
//! - a `.pattern()` matcher with no value let every event through.

use varpulis_engine::{LossCounters, Program};

fn compile(vpl: &str) -> Program {
    Program::check(vpl).unwrap_or_else(|e| panic!("{e}"));
    Program::compile(vpl).unwrap_or_else(|e| panic!("{e}"))
}

/// Feed `(type, json)` pairs; the emits of `stream`, as JSON.
fn run(program: &mut Program, stream: &str, events: &[(&str, String)]) -> Vec<serde_json::Value> {
    let mut out = Vec::new();
    for (event_type, json) in events {
        for emit in program.feed_json(event_type, json.as_bytes()).unwrap() {
            if emit.stream == stream {
                out.push(emit.to_json());
            }
        }
    }
    out
}

fn at(second: u32, body: &str) -> String {
    format!(r#"{{"@timestamp": "2026-11-29T10:00:{second:02}Z", {body}}}"#)
}

const PICKED: &str = r#"
event A:
    k: str
    v: str

event B:
    k: str

stream Picked = A
    .where(v in ["x", "y"])

stream ViaStream = Picked as a
    -> B where k == a.k as b
    .within(1h)
    .emit(k: a.k, v: a.v)
"#;

#[test]
fn a_step_that_names_a_stream_keeps_its_in_filter() {
    let mut program = compile(PICKED);
    let out = run(
        &mut program,
        "ViaStream",
        &[
            ("A", at(0, r#""k": "1", "v": "z""#)),
            ("B", at(1, r#""k": "1""#)),
        ],
    );
    assert!(out.is_empty(), "\"z\" is not in [\"x\", \"y\"]: {out:?}");

    let out = run(
        &mut program,
        "ViaStream",
        &[
            ("A", at(2, r#""k": "2", "v": "x""#)),
            ("B", at(3, r#""k": "2""#)),
        ],
    );
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(out[0]["v"], "x");
}

#[test]
fn a_negated_membership_in_a_step_is_kept_too() {
    for (filter, kept, dropped) in [
        (r#"v not in ["x", "y"]"#, "z", "x"),
        (r#"v in ["x", "y"] and k != "0""#, "x", "z"),
        (r#"not (v in ["x", "y"])"#, "z", "y"),
        (r#"v in ["x"] or k == "9""#, "x", "z"),
    ] {
        let vpl = PICKED.replace(r#"v in ["x", "y"]"#, filter);
        let mut program = compile(&vpl);
        let out = run(
            &mut program,
            "ViaStream",
            &[
                ("A", at(0, &format!(r#""k": "1", "v": "{dropped}""#))),
                ("A", at(1, &format!(r#""k": "2", "v": "{kept}""#))),
                ("B", at(2, r#""k": "1""#)),
                ("B", at(3, r#""k": "2""#)),
            ],
        );
        assert_eq!(out.len(), 1, "{filter}: {out:?}");
        assert_eq!(out[0]["v"], kept, "{filter}: {out:?}");
    }
}

#[test]
fn an_inline_step_condition_keeps_every_conjunct() {
    // The list is that of the event captured: the comparison of the keys
    // beside it decides too.
    let mut program = compile(
        r"
event A:
    k: str
    allowed: str

event B:
    k: str
    v: str

stream Inline = A as a
    -> B where k == a.k and v in a.allowed as b
    .within(1h)
    .emit(k: a.k, v: b.v)
",
    );
    let out = run(
        &mut program,
        "Inline",
        &[
            ("A", at(0, r#""k": "1", "allowed": ["x", "y"]"#)),
            ("B", at(1, r#""k": "2", "v": "x""#)),
            ("B", at(2, r#""k": "1", "v": "z""#)),
            ("B", at(3, r#""k": "1", "v": "y""#)),
        ],
    );
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(out[0]["v"], "y");
}

#[test]
fn a_negation_keeps_every_conjunct() {
    // Only a C for the same key whose reason is in the captured list cancels
    // the run.
    let mut program = compile(
        r"
event A:
    k: str
    reasons: str

event B:
    k: str

event C:
    k: str
    reason: str

pattern Unexcused =
    A as a
    -> NOT C where k == a.k and reason in a.reasons
    -> B where k == a.k as b
    within 1h

stream Guarded = Unexcused
    .emit(k: a.k)
",
    );
    let out = run(
        &mut program,
        "Guarded",
        &[
            ("A", at(0, r#""k": "1", "reasons": ["fraud", "abuse"]"#)),
            ("C", at(1, r#""k": "1", "reason": "typo""#)),
            ("C", at(2, r#""k": "9", "reason": "fraud""#)),
            ("B", at(3, r#""k": "1""#)),
        ],
    );
    assert_eq!(
        out.len(),
        1,
        "a typo, or another key, does not cancel: {out:?}"
    );

    let out = run(
        &mut program,
        "Guarded",
        &[
            ("A", at(10, r#""k": "2", "reasons": ["fraud", "abuse"]"#)),
            ("C", at(11, r#""k": "2", "reason": "fraud""#)),
            ("B", at(12, r#""k": "2""#)),
        ],
    );
    assert!(out.is_empty(), "fraud cancels: {out:?}");
}

#[test]
fn a_negation_that_names_a_stream_reads_its_filter() {
    // `.not(Fraud ...)` named a stream that only filters C; the run was
    // cancelled by no event at all, since no event has the type `Fraud`.
    let mut program = compile(
        r#"
event A:
    k: str

event B:
    k: str

event C:
    k: str
    reason: str

stream Fraud = C
    .where(reason in ["fraud", "abuse"])

stream M = A as a
    -> B where k == a.k as b
    .within(1h)
    .not(Fraud where k == a.k)
    .emit(k: a.k)
"#,
    );
    let out = run(
        &mut program,
        "M",
        &[
            ("A", at(0, r#""k": "1""#)),
            ("C", at(1, r#""k": "1", "reason": "fraud""#)),
            ("B", at(2, r#""k": "1""#)),
            ("A", at(3, r#""k": "2""#)),
            ("C", at(4, r#""k": "2", "reason": "typo""#)),
            ("B", at(5, r#""k": "2""#)),
        ],
    );
    let keys: Vec<&str> = out.iter().map(|e| e["k"].as_str().unwrap()).collect();
    assert_eq!(keys, ["2"], "fraud cancels k=1, a typo does not cancel k=2");
    // The stream counts its own events; the negation does not count them again.
    assert_eq!(program.losses(), LossCounters::default());
}

#[test]
fn a_step_condition_without_a_value_is_counted() {
    // `k == a.k` on a B without `k`: the run cannot take it, and the event
    // counts once, however many runs it was offered to.
    let mut program = compile(
        "event A:\n    k: str\n\nevent B:\n    k: str\n\n\
         stream M = A as a\n    -> B where k == a.k as b\n    .within(1h)\n    .emit(k: a.k)\n",
    );
    let out = run(
        &mut program,
        "M",
        &[
            ("A", at(0, r#""k": "1""#)),
            ("A", at(1, r#""k": "2""#)),
            ("B", at(2, r#""x": 0"#)),
        ],
    );
    assert!(out.is_empty(), "{out:?}");
    assert_eq!(
        program.losses().filters_without_value,
        1,
        "{:?}",
        program.losses()
    );
    let out = run(&mut program, "M", &[("B", at(3, r#""k": "2""#))]);
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(program.losses().filters_without_value, 1);
}

#[test]
fn a_step_condition_without_a_value_is_counted_with_many_runs_waiting() {
    // From a few runs on, the engine files them by `a.k` and an event
    // visits only the runs of its own key: one without `k` visits none, and
    // is counted all the same.
    let mut program = compile(
        "event A:\n    k: str\n\nevent B:\n    k: str\n\n\
         stream M = A as a\n    -> B where k == a.k as b\n    .within(1h)\n    .emit(k: a.k)\n",
    );
    let starts: Vec<(&str, String)> = (0..20)
        .map(|i| ("A", at(i, &format!(r#""k": "{i}""#))))
        .collect();
    assert!(run(&mut program, "M", &starts).is_empty());
    let out = run(&mut program, "M", &[("B", at(30, r#""x": 0"#))]);
    assert!(out.is_empty(), "{out:?}");
    assert_eq!(
        program.losses().filters_without_value,
        1,
        "{:?}",
        program.losses()
    );
    let out = run(&mut program, "M", &[("B", at(31, r#""k": "7""#))]);
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(program.losses().filters_without_value, 1);
}

const WITH_FN: &str = r"
event T:
    n: int

fn g(n: int) -> int:
    return n
";

#[test]
fn a_user_function_in_a_step_condition_is_called() {
    let mut program = compile(&format!(
        "{WITH_FN}\nstream S = T as a\n    -> T where g(n) > 0 as b\n    .within(1h)\n    .emit(first: a.n, second: b.n)\n"
    ));
    let out = run(
        &mut program,
        "S",
        &[
            ("T", at(0, r#""n": -1"#)),
            ("T", at(1, r#""n": -2"#)),
            ("T", at(2, r#""n": 3"#)),
        ],
    );
    // -1 -> 3 and -2 -> 3; -1 -> -2 does not hold.
    let pairs: Vec<(i64, i64)> = out
        .iter()
        .map(|e| (e["first"].as_i64().unwrap(), e["second"].as_i64().unwrap()))
        .collect();
    assert_eq!(pairs, vec![(-1, 3), (-2, 3)], "{out:?}");
    assert_eq!(program.losses(), LossCounters::default());
}

#[test]
fn a_user_function_in_the_stream_a_step_names_is_called() {
    let mut program = compile(&format!(
        "{WITH_FN}\nevent Beat:\n    n: int\n\n\
         stream Positive = T\n    .where(g(n) > 0)\n\n\
         stream S = Positive as p\n    -> Beat as b\n    .within(1h)\n    .emit(n: p.n)\n"
    ));
    let out = run(
        &mut program,
        "S",
        &[
            ("T", at(0, r#""n": -1"#)),
            ("T", at(1, r#""n": 4"#)),
            ("Beat", at(2, r#""n": 0"#)),
        ],
    );
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(out[0]["n"], 4);
}

#[test]
fn a_user_function_cut_in_a_step_condition_is_counted() {
    std::thread::Builder::new()
        .stack_size(2 << 20)
        .spawn(|| {
            let mut program = compile(
                "event T:\n    n: int\n\n\
                 fn f(n: int) -> int:\n    return if n <= 0 then 0 else 1 + f(n - 1)\n\n\
                 stream S = T as a\n    -> T where f(n) > 0 as b\n    .within(1h)\n    .emit(n: b.n)\n",
            );
            let out = run(
                &mut program,
                "S",
                &[
                    ("T", at(0, r#""n": 0"#)),
                    ("T", at(1, r#""n": 5"#)),
                    ("T", at(2, r#""n": 100000"#)),
                ],
            );
            // 0 -> 5 and 5 -> ... ; 100000 nests past the limit and matches nothing.
            assert_eq!(out.len(), 1, "{out:?}");
            assert_eq!(out[0]["n"], 5);
            assert!(program.losses().calls_cut >= 1, "{:?}", program.losses());
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn a_pattern_matcher_without_a_value_lets_nothing_through() {
    let mut program = compile(
        "event T:\n    n: int\n\n\
         stream S = T\n    .pattern(p: events => events[0].missing > 0)\n    .emit(n: n)\n",
    );
    let out = run(&mut program, "S", &[("T", at(0, r#""n": 1"#))]);
    assert!(out.is_empty(), "no value is not a match: {out:?}");
    assert_eq!(program.losses().filters_without_value, 1);

    // A matcher with a value still decides.
    let mut program = compile(
        "event T:\n    n: int\n\n\
         stream S = T\n    .pattern(p: events => len(events) > 0)\n    .emit(n: n)\n",
    );
    let out = run(&mut program, "S", &[("T", at(0, r#""n": 1"#))]);
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(program.losses(), LossCounters::default());
}

/// A step that names a stream whose `.where()` reads a map of the event
/// itself, `m.user`, in a pattern whose first step is aliased `m` too.
const OWN_MAP: &str = r"
event Login:
    user: str

event T:
    user: str

stream Own = T
    .where(user == m.user)

stream R = Login as m
    -> Own as t
    .within(1h)
    .emit(login: m.user, t: t.user)
";

#[test]
fn a_where_a_step_takes_reads_the_event_alone_with_the_index_on_and_off() {
    // The `.where()` reads the event's own map: the `T` passes it, and the
    // step has no other condition, so every run waiting takes it. With 3
    // runs waiting, as from INDEX_ON_RUNS on, when the index files them.
    use varpulis_runtime::sase::INDEX_ON_RUNS;
    for logins in [3, INDEX_ON_RUNS, 3 * INDEX_ON_RUNS] {
        let mut program = compile(OWN_MAP);
        let mut events: Vec<(&str, String)> = (0..logins)
            .map(|i| ("Login", at(i as u32, &format!(r#""user": "u{i}""#))))
            .collect();
        events.push(("T", at(59, r#""user": "u1", "m": {"user": "u1"}"#)));
        let out = run(&mut program, "R", &events);
        assert_eq!(out.len(), logins, "{logins} runs waiting: {out:?}");
        assert_eq!(program.losses(), LossCounters::default());
    }
}

#[test]
fn a_pattern_matcher_decides_as_a_where_does() {
    // `and` and `or` read an operand without a value as false and stop at
    // the operand that decides; `not` of false holds (docs/language/syntax.md).
    for (matcher, passes, without_value) in [
        ("len(events) > 0", true, 0),
        (
            r#"len(events) > 0 or first(events).severity == "critical""#,
            true,
            0,
        ),
        (
            r#"first(events).severity == "critical" or len(events) > 0"#,
            true,
            0,
        ),
        ("events[0].nope > 1 or len(events) > 0", true, 0),
        ("not (len(events) > 5)", true, 0),
        ("len(events) > 0 and true", true, 0),
        ("events[0].n == 1", true, 0),
        ("events[0].n == 2", false, 0),
        ("events[0].n in [1, 2]", true, 0),
        (
            "if len(events) > 1 then false else events[0].n > 0",
            true,
            0,
        ),
        ("events.filter(e => e.n > 0).len() == 1", true, 0),
        ("events[0].missing > 0", false, 1),
        (r#"first(events).severity == "critical""#, false, 1),
        ("not events[0].n", false, 1),
    ] {
        let mut program = compile(&format!(
            "event T:\n    n: int\n\nstream S = T\n    .pattern(p: events => {matcher})\n    .emit(n: n)\n"
        ));
        let out = run(&mut program, "S", &[("T", at(0, r#""n": 1"#))]);
        assert_eq!(out.len(), usize::from(passes), "{matcher}: {out:?}");
        assert_eq!(
            program.losses().filters_without_value,
            without_value,
            "{matcher}"
        );
    }
}

#[test]
fn a_pattern_body_that_is_not_a_lambda_is_refused() {
    // `.pattern(p: A -> B)` parses, and no evaluator ever matched it: it let
    // every event through, then dropped every one.
    for body in ["A -> B", "A and B", "A or B", "(A -> B) and not C"] {
        let vpl = format!(
            "event A:\n    n: int\n\nstream S = A\n    .pattern(p: {body})\n    .emit(n: n)\n"
        );
        let err = Program::compile(&vpl)
            .err()
            .unwrap_or_else(|| panic!("{body} loaded"));
        assert!(err.to_string().contains("=>"), "{body}: {err}");
    }
}

#[test]
fn a_cut_counts_once_per_event_and_site() {
    // However many runs an event is offered to, whether the index files
    // them or not, and however many fields of an `.emit()` it cuts.
    std::thread::Builder::new()
        .stack_size(4 << 20)
        .spawn(|| {
            use varpulis_runtime::sase::INDEX_ON_RUNS;
            const F: &str = "fn f(n: int) -> int:\n    return if n <= 0 then 0 else 1 + f(n - 1)\n";
            for runs in [1, 3, INDEX_ON_RUNS, 3 * INDEX_ON_RUNS] {
                let mut program = compile(&format!(
                    "event A:\n    k: str\n\nevent B:\n    k: str\n    n: int\n\n{F}\n\
                     stream S = A as a\n    -> B where k == a.k and f(n) > 0 as b\n    .within(1h)\n    .emit(k: a.k)\n"
                ));
                let mut events: Vec<(&str, String)> = (0..runs)
                    .map(|i| ("A", at(i as u32, r#""k": "1""#)))
                    .collect();
                events.push(("B", at(59, r#""k": "1", "n": 100000"#)));
                assert!(run(&mut program, "S", &events).is_empty());
                let losses = program.losses();
                assert_eq!(losses.calls_cut, 1, "{runs} runs: {losses:?}");
                assert_eq!(losses.filters_without_value, 0, "{runs} runs");
            }

            let mut program = compile(&format!(
                "event B:\n    n: int\n\n{F}\nstream E = B\n    .emit(x: f(n), y: f(n))\n"
            ));
            assert!(run(&mut program, "E", &[("B", at(0, r#""n": 100000"#))]).is_empty());
            assert_eq!(program.losses().calls_cut, 1);

            let mut program = compile(&format!(
                "event B:\n    n: int\n\n{F}\nstream P = B\n    .pattern(p: events => f(events[0].n) > 0)\n    .emit(n: n)\n"
            ));
            assert!(run(&mut program, "P", &[("B", at(0, r#""n": 100000"#))]).is_empty());
            assert_eq!(program.losses().calls_cut, 1);
            assert_eq!(program.losses().filters_without_value, 0);
        })
        .unwrap()
        .join()
        .unwrap();
}

/// A condition keeps the same events wherever it is written: in a `.where()`,
/// in the `where` of a source, of a step written with `->`, in a `pattern` or in
/// a `sequence(...)`, in a `.where()` after each of these, and in that of a
/// `.not()`, which drops them.
#[test]
fn a_condition_keeps_the_same_events_wherever_it_is_written() {
    const EVENTS: [&str; 6] = [
        r#""n": 3, "f": 2.5, "s": "root", "tags": ["x"]"#,
        r#""n": 4, "f": 3.0, "s": "admin", "tags": ["x", "y"], "nick": "r""#,
        r#""n": -7, "f": -0.5, "s": "", "tags": []"#,
        r#""n": 22, "f": 22.0, "s": "rosa", "nick": null"#,
        r#""s": "root""#,
        r#""n": "3", "f": 4, "s": 5, "tags": "x""#,
    ];
    let conditions = [
        "s in [\"root\", \"admin\"]",
        "s not in [\"root\"]",
        "not s in [\"root\"]",
        "not (s in [\"root\"])",
        "n in PORTS",
        "n in PORTS or s == \"root\"",
        "s == \"root\" and n in [3, 22]",
        "f in 2..=LOW",
        "n in LOW - 1..LOW * 2",
        "n not in 1..4",
        "n % 2 == 0",
        "n ** 2 > 10",
        "n & 1 == 1",
        "~n < -3 or n | 4 == 7",
        "n << 1 > 6",
        "s < \"m\"",
        "s[0:2] == \"ro\"",
        "s[0] == \"r\"",
        "tags[-1] == \"y\" or n == 22",
        "tags == [\"x\"]",
        "[n, s] == [3, \"root\"]",
        "{a: n}.a == LOW",
        "nick ?? s == \"root\"",
        "n ?? 0 > LOW and f ?? 9.0 < 4",
        "n in LOW..=f ?? 30",
        "not nick ?? \"x\" == \"r\"",
        "nick is null and tags is not null",
        "if n > 3 then f > 3 else s == \"root\"",
        "(tags.filter(t => t != \"x\").len() > 0)",
        "tags.contains(\"x\") and s.starts_with(\"r\")",
        "is_high(n) or f / 2 == 1.25",
    ];
    let head =
        "const LOW = 3\nconst PORTS = [LOW, 22]\nfn is_high(n: int) -> bool:\n    return n > LOW\n";
    // Each event is in a run of its own: an `A` before it, a `C` after it.
    let mut events = Vec::new();
    for (i, fields) in EVENTS.iter().enumerate() {
        let i = u32::try_from(i).unwrap() * 10;
        events.push(("A", at(i, &format!(r#""i": {i}"#))));
        events.push(("B", at(i + 1, &format!(r#""i": {i}, {fields}"#))));
        events.push(("C", at(i + 2, &format!(r#""i": {i}"#))));
    }
    let kept = |program: &str| -> Vec<i64> {
        let mut program = compile(&format!("{head}{program}"));
        let out = run(&mut program, "S", &events);
        out.iter().map(|emit| emit["i"].as_i64().unwrap()).collect()
    };
    // The condition on the event of the step `b`.
    let of_b = |condition: &str| {
        let (mut written, mut word) = (String::new(), String::new());
        for c in condition.chars().chain([' ']) {
            if c.is_alphanumeric() || c == '_' {
                word.push(c);
                continue;
            }
            let is_a_field = matches!(&*word, "n" | "f" | "s" | "tags" | "nick");
            written.push_str(if is_a_field { "b." } else { "" });
            written.push_str(&word);
            word.clear();
            written.push(c);
        }
        written
    };
    let (mut some, mut all) = (0, 0);
    for condition in conditions {
        let meant = kept(&format!(
            "stream S = B\n    .where({condition})\n    .emit(i: i)\n"
        ));
        for written in [
            format!("stream S = B where {condition} as b\n    .emit(i: b.i)\n"),
            format!(
                "stream S = A as a -> B where {condition} as b\n    .within(5s)\n    \
                 .emit(i: b.i)\n"
            ),
            format!(
                "pattern P = A as a -> B where {condition} as b within 5s\nstream S = P\n    \
                 .emit(i: b.i)\n"
            ),
            format!(
                "stream S = sequence(a: A, b: B where {condition})\n    .within(5s)\n    \
                 .emit(i: b.i)\n"
            ),
        ] {
            assert_eq!(kept(&written), meant, "{written}");
        }
        // After the pattern: a `B` that the condition does not keep comes first.
        let mut runs = Vec::new();
        let is_meant = |i: usize| meant.contains(&(i as i64 * 10));
        let other = (0..EVENTS.len()).find(|i| !is_meant(*i)).unwrap();
        for (i, fields) in EVENTS.iter().enumerate() {
            let i = u32::try_from(i).unwrap() * 10;
            runs.push(("A", at(i, "\"i\": 0")));
            runs.push(("B", at(i + 1, &format!(r#""i": -1, {}"#, EVENTS[other]))));
            runs.push(("B", at(i + 2, &format!(r#""i": {i}, {fields}"#))));
            runs.push(("C", at(i + 3, "\"i\": 0")));
        }
        for pattern in [
            "stream S = A as a -> B as b\n    .within(5s)",
            "stream S = A as a -> B as b -> C as c\n    .within(5s)",
            "stream S = sequence(a: A, b: B)\n    .within(5s)",
            "pattern P = A as a -> B as b within 5s\nstream S = P",
        ] {
            let program = format!(
                "{head}{pattern}\n    .where({})\n    .emit(i: b.i)\n",
                of_b(condition)
            );
            let given = run(&mut compile(&program), "S", &runs);
            let given: Vec<_> = given.iter().map(|emit| emit["i"].as_i64()).collect();
            let meant: Vec<_> = meant.iter().copied().map(Some).collect();
            assert_eq!(given, meant, "{program}");
        }
        let left = kept(&format!(
            "stream S = A as a -> C as c\n    .not(B where {condition})\n    .within(5s)\n    \
             .emit(i: c.i)\n"
        ));
        let others = (0..60).step_by(10).filter(|i| !meant.contains(i));
        assert_eq!(left, others.collect::<Vec<_>>(), "{condition}");
        some += usize::from(!meant.is_empty());
        all += usize::from(meant.len() == EVENTS.len());
    }
    assert_eq!((some, all), (conditions.len(), 0));
}

/// In the condition of a step on `T`, `T.x` is read of the event that it judges, as
/// in the `.where()` of a stream on `T`: its field `x`, else the entry `x` of an
/// object `T` that it carries, which `T.T.x` always is. So it is by the name `B` of
/// the stream that the step is written with, and by the type `T` that `B` filters, also
/// where the step has that name for its alias, in a sequence and between two operands. A
/// closure has its last event by what it is written with (`events_by_name.rs`).
#[test]
fn a_step_reads_the_event_it_judges_by_its_type() {
    const EVENTS: [&str; 8] = [
        r#""x": 1"#,
        r#""x": 2"#,
        r#""@": {"x": 1}"#,
        r#""x": 2, "@": {"x": 1}"#,
        r#""x": 1, "@": {"x": 2}"#,
        r#""@": 5"#,
        r#""x": 1.0, "@": {"x": 1.0}"#,
        r#""o": {"x": 1}, "xs": [1, 2]"#,
    ];
    // Each condition, `@` for the name, with the events it keeps.
    let conditions: [(&str, &[usize]); 11] = [
        ("@.x == 1", &[0, 2, 4, 6]),
        ("1 == @?.x", &[0, 2, 4, 6]),
        ("is_one(@.x)", &[0, 2, 4, 6]),
        ("[1, 3].contains(@.x)", &[0, 2, 4, 6]),
        ("body()", &[0, 2, 4, 6]),
        ("not (@.x == 1)", &[1, 3, 5, 7]),
        ("@.@.x == 1", &[2, 3, 6]),
        ("@.@.x == @.x", &[2, 6]),
        ("@.x == 1 or @.@.x == 1", &[0, 2, 3, 4, 6]),
        ("@.o.x == 1 and @.xs.len() == 2", &[7]),
        ("x == @.x", &[0, 1, 3, 4, 6]),
    ];
    // What the step is written with, the name that its condition reads the event
    // by, and the streams above.
    let of_b = "stream B = T\n    .where(i >= 0)\n";
    let of_c = format!("{of_b}stream C = B\n    .where(i < 100)\n");
    let ways = [
        ("T", "T", ""),
        ("B", "T", of_b),
        ("C", "T", &*of_c),
        ("B", "B", of_b),
    ];
    let declarations = [
        "",
        "event T:\n    i: int\n    x: any\n    T: any\n    o: any\n    xs: any\n",
        "event T:\n    i: int\n",
    ];
    let places = [
        "stream S = * where % as t -> D where i == t.i as d\n    .within(1h)\n    .emit(i: t.i)\n",
        "stream S = * as t\n    .where(%)\n    -> D where i == t.i as d\n    .within(1h)\n    \
         .emit(i: t.i)\n",
        "stream S = * where % -> D as d\n    .partition_by(i)\n    .within(1h)\n    \
         .emit(i: d.i)\n",
        "stream S = sequence(t: * where %, d: D where i == t.i)\n    .within(1h)\n    \
         .emit(i: t.i)\n",
        "stream S = A as a -> * where i == a.i and (%) as t\n    .within(1h)\n    .emit(i: t.i)\n",
        "stream S = A as a -> * where @.i == a.i and (%) as t\n    .within(1h)\n    \
         .emit(i: t.i)\n",
        "stream S = A as a -> * where (%) and a.i == @.i as t\n    .within(1h)\n    \
         .emit(i: t.i)\n",
        "stream S = A as a -> all * where i == a.i and (%) as t -> D where i == a.i as d\n    \
         .within(1h)\n    .emit(i: t.i)\n",
        "pattern P = (* where % as t and D where i == t.i as d) within 1h\nstream S = P\n    \
         .emit(i: t.i)\n",
        "pattern P = A as a -> (* where i == a.i and (%) as t or A where i < 0 as o) within 1h\n\
         stream S = P\n    .emit(i: t.i)\n",
        "stream S = A as a -> D where i == a.i as d\n    .not(* where i == a.i and (%))\n    \
         .within(1h)\n    .emit(i: d.i)\n",
        "stream S = A as a -> * where i == a.i and (%) as @ -> D where i == a.i as d\n    \
         .within(1h)\n    .emit(i: @.i)\n",
        "pattern P = (* where % as @ and D where i == @.i as d) within 1h\nstream S = P\n    \
         .emit(i: @.i)\n",
        "pattern P = (* where % as @ or A where i < 0 as o) within 1h\nstream S = P\n    \
         .emit(i: @.i)\n",
        "pattern P = A as a -> (* where i == a.i and (%) as @ or A where i < 0 as o) within 1h\n\
         stream S = P\n    .emit(i: @.i)\n",
    ];
    let compile =
        |program: &str| Program::compile(program).unwrap_or_else(|e| panic!("{program}\n{e}"));
    let kept = |loaded: &mut Program, events: &[(&str, String)]| -> Vec<usize> {
        let out = run(loaded, "S", events);
        let mut kept: Vec<_> = out.iter().map(|emit| emit["i"].as_u64().unwrap()).collect();
        kept.sort_unstable();
        kept.into_iter()
            .map(|i| usize::try_from(i).unwrap())
            .collect()
    };
    let codes = |loaded: &Program| -> Vec<String> {
        let code = |text: &String| text.split(['[', ']']).nth(1).map(str::to_string);
        // Left out: what a closure lists (W003), a stream above that nothing else reads
        // (W004), and a field that the type is declared without (W034, and W035 for a
        // bare name), which is said of an operator and not of the `where` of a step.
        let mut codes: Vec<_> = loaded.warnings().iter().filter_map(code).collect();
        codes.retain(|code| !["W003", "W004", "W034", "W035"].contains(&code.as_str()));
        codes.sort_unstable();
        codes.dedup();
        codes
    };
    for (step, name, above) in ways {
        // Each event is in a run of its own, one run after the other or, for the runs
        // to be found by what they wait for, all of them at once.
        let one = |ty: &'static str, second: usize, i: usize| {
            let fields = if ty == "T" {
                EVENTS[i].replace('@', name)
            } else {
                String::new()
            };
            let comma = if fields.is_empty() { "" } else { ", " };
            (
                ty,
                at(second as u32, &format!(r#""i": {i}{comma}{fields}"#)),
            )
        };
        let n = EVENTS.len();
        let in_turn = (0..n)
            .flat_map(|i| ["A", "T", "D"].map(|ty| (ty, i)))
            .enumerate();
        let in_turn: Vec<_> = in_turn.map(|(at, (ty, i))| one(ty, at, i)).collect();
        let at_once = ["A", "T", "D"]
            .into_iter()
            .flat_map(|ty| (0..n).map(move |i| (ty, i)));
        let at_once: Vec<_> = at_once
            .enumerate()
            .map(|(at, (ty, i))| one(ty, at, i))
            .collect();
        for declared in declarations {
            let head = format!("{declared}fn is_one(v: any) -> bool:\n    return v == 1\n{above}");
            let head = if declared.is_empty() {
                head
            } else {
                format!("event A:\n    i: int\nevent D:\n    i: int\n{head}")
            };
            for (condition, meant) in &conditions {
                // The body of a function reads the type of the event, and not a
                // stream's name.
                if *condition == "body()" && name == "B" {
                    continue;
                }
                let head = if *condition == "body()" {
                    format!("{head}fn body() -> bool:\n    return T.x == 1\n")
                } else {
                    head.clone()
                };
                let written = condition.replace('@', name);
                let read = if name == "B" { "B" } else { "T" };
                let alone =
                    format!("{head}stream S = {read}\n    .where({written})\n    .emit(i: i)\n");
                let mut loaded = compile(&alone);
                assert_eq!(kept(&mut loaded, &in_turn), *meant, "{alone}");
                let said = codes(&loaded);
                for place in places {
                    // Nor does it read an event by the alias of a step.
                    let of_the_last = step == name && place.contains("all *");
                    if of_the_last || (*condition == "body()" && place.contains("as @")) {
                        continue;
                    }
                    let program = place
                        .replace('*', step)
                        .replace('%', &written)
                        .replace('@', name);
                    let program = format!("{head}{program}");
                    let others: Vec<_> = (0..n).filter(|i| !meant.contains(i)).collect();
                    let meant = if place.contains(".not(") {
                        &*others
                    } else {
                        meant
                    };
                    let mut loaded = compile(&program);
                    assert_eq!(codes(&loaded), said, "{program}");
                    assert_eq!(kept(&mut loaded, &in_turn), meant, "{program}");
                    let at_once = kept(&mut compile(&program), &at_once);
                    assert_eq!(at_once, meant, "at once\n{program}");
                }
            }
        }
    }
}

/// `T.event_type` in the condition of a step is the type of the event that it judges, as
/// `event_type` alone is: a type that this event never has is warned of, by each name.
#[test]
fn a_type_that_the_event_of_a_step_never_has_is_warned_of_by_its_type_too() {
    let head = "event T:\n    i: int\nevent D:\n    i: int\nstream B = T\n    .where(i >= 0)\n";
    let events = [("T", at(0, r#""i": 1"#)), ("D", at(1, r#""i": 1"#))];
    for (step, read) in [
        ("T", "event_type"),
        ("T", "T.event_type"),
        ("B", "T.event_type"),
        ("B", "B.event_type"),
    ] {
        let program = |ty: &str| {
            format!(
                "{head}stream S = {step} where {read} == \"{ty}\" as t -> D where i == t.i as d\n    \
                 .within(1h)\n    .emit(i: t.i)\n"
            )
        };
        let never = format!("`{read}` is never \"D\": the step takes events of type \"T\"");
        let is_said = |ty: &str| {
            let said = Program::check_with_warnings(&program(ty)).unwrap();
            said.iter()
                .any(|said| said.contains("W065") && said.contains(&never))
        };
        assert!(is_said("D") && !is_said("T"), "{}", program("D"));
        let out = run(&mut compile(&program("T")), "S", &events);
        assert_eq!(out.len(), 1, "{}", program("T"));
    }
}

/// The alias of a closure may be the type of its events. Alone, the name is the event
/// that the condition judges, declared or not; before a dot, the last that the closure
/// took.
#[test]
fn the_type_of_a_closure_alone_is_the_event_judged_also_as_its_alias() {
    let events = [
        ("A", at(0, r#""k": 0"#)),
        ("B", at(1, r#""k": 1, "x": 1"#)),
        ("B", at(2, r#""k": 2, "x": 5"#)),
        ("B", at(3, r#""k": 3, "x": 1"#)),
        ("C", at(4, r#""k": 4"#)),
    ];
    let declared = "event A:\n    k: int\nevent B:\n    k: int\n    x: int\nevent C:\n    k: int\n";
    for declared in ["", declared] {
        let program = format!(
            "{declared}fn is_one(e: any) -> bool:\n    return e.x == 1\n\
             stream S = A as a -> all B where is_one(B) as B -> C as c\n    .within(1m)\n    \
             .emit(k: B.k, n: count(B))\n"
        );
        let out = run(&mut compile(&program), "S", &events);
        let out: Vec<_> = out
            .iter()
            .map(|e| (e["k"].clone(), e["n"].clone()))
            .collect();
        assert_eq!(
            out,
            [(1.into(), 1.into()), (3.into(), 2.into())],
            "{program}"
        );
    }
}

/// Between the operands of an `and` or an `or` that a pattern starts with, no step
/// comes before another: `C.x` in the condition of `B` is of an object `C` that this
/// event carries, also where `C` is the type of the other operand.
#[test]
fn an_object_of_the_event_has_its_name_beside_an_operand_of_that_type() {
    let events = [
        ("B", at(0, r#""k": 1, "x": 5, "C": {"x": 1}"#)),
        ("B", at(1, r#""k": 2, "x": 1"#)),
        ("C", at(2, r#""k": 3, "x": 1"#)),
    ];
    let declared = "event B:\n    k: int\n    x: int\nevent C:\n    k: int\n    x: int\n";
    let null = serde_json::Value::Null;
    for declared in ["", declared] {
        for (op, meant) in [
            ("and", vec![(1.into(), 3.into())]),
            (
                "or",
                vec![(1.into(), null.clone()), (null.clone(), 3.into())],
            ),
        ] {
            let program = format!(
                "{declared}pattern P = (B where C.x == 1 as b {op} C as c) within 1m\n\
                 stream S = P\n    .emit(b: b.k, c: c.k)\n"
            );
            let out = run(&mut compile(&program), "S", &events);
            let out: Vec<_> = out
                .iter()
                .map(|e| (e["b"].clone(), e["c"].clone()))
                .collect();
            assert_eq!(out, meant, "{program}");
        }
    }
}

/// A condition after the last step decides which event completes the run, as
/// the `where` of the step does, whether it compares, looks a value up in a
/// range or in a constant, or gives a default. The transfer of another user,
/// which comes first, does not.
#[test]
fn a_condition_after_the_last_step_picks_the_event_whatever_it_is_written_with() {
    let head = "const LOW = 1000\nconst LIMITS = {high: 5000, FR: 100}\n\
                const STEPS = [10, 2000]\n";
    let events = [
        ("Login", at(0, r#""user": "bob", "rank": 1"#)),
        (
            "Transfer",
            at(
                1,
                r#""user": "alice", "amount": 2000, "country": "FR", "rank": 1"#,
            ),
        ),
        (
            "Transfer",
            at(
                2,
                r#""user": "bob", "amount": 2000, "country": "BE", "rank": 1"#,
            ),
        ),
    ];
    for condition in [
        "t.amount >= 1000 and t.amount < 5000",
        "t.amount in 1000..5000",
        "t.amount in LOW..LIMITS.high",
        "t.amount in (LOW..=2000)",
        "t.amount not in 0..l.rank",
        "l.rank in 0..t.amount",
        "t.amount in [2000, 3000]",
        "t.amount < LIMITS.high",
        "t.amount < LIMITS[\"high\"]",
        "t.amount == STEPS[1]",
        "t.amount ?? 0 < 5000",
        "t.limit ?? LOW < 5000",
        "coalesce(t.amount, 0) < 5000",
        "t.amount > LIMITS[t.country] ?? LOW",
        "t.amount == STEPS[l.rank]",
        "{paid: t.amount} == {paid: STEPS[1]}",
    ] {
        let after = format!("t.user == l.user and {condition}");
        let own = after.replace("t.", "");
        for program in [
            format!(
                "stream S = Login as l -> Transfer as t\n    .within(5m)\n    \
                 .where({after})\n    .emit(user: t.user)\n"
            ),
            format!(
                "pattern P = Login as l -> Transfer as t within 5m\nstream S = P\n    \
                 .where({after})\n    .emit(user: t.user)\n"
            ),
            format!(
                "stream S = Login as l -> Transfer where {own} as t\n    .within(5m)\n    \
                 .emit(user: t.user)\n"
            ),
        ] {
            let program = format!("{head}{program}");
            let given = run(&mut compile(&program), "S", &events);
            assert_eq!(given.len(), 1, "{program}\n{given:?}");
            assert_eq!(given[0]["user"], "bob", "{program}");
        }
    }
}

/// The events that `written` lists, a second apart: `A x=1; B xs=[2] s='ok'`.
fn a_second_apart(written: &str) -> Vec<(&str, String)> {
    let events = written.split("; ").enumerate().map(|(second, event)| {
        let (event_type, fields) = event.split_once(' ').unwrap();
        let fields = fields.split(' ').map(|field| {
            let (name, value) = field.split_once('=').unwrap();
            format!("\"{name}\": {}", value.replace('\'', "\""))
        });
        let fields = fields.collect::<Vec<_>>().join(", ");
        // One that says its own time is at no other.
        let json = if fields.contains("timestamp") {
            format!("{{{fields}}}")
        } else {
            at(second as u32, &fields)
        };
        (event_type, json)
    });
    events.collect()
}

/// A condition after the pattern reads what it names, on the step as on the match,
/// and `check` says once that it filters the match where it does (W039).
#[test]
fn a_condition_after_the_pattern_reads_what_it_names() {
    let ab = |condition: &str| {
        format!("stream S = A as a -> B as b .within(1h) .where({condition}) .emit(v: b.x)")
    };
    let held = |field: &str, condition: &str| {
        let types = "event A:\n    x: int\nevent B:\n    x: int\n    w: {str: int}\nevent S:\n    ";
        format!("{types}{field}\n{}", ab(condition))
    };
    let user = |condition: &str| {
        format!(
            "stream S = A as a -> B as user .within(1h) .partition_by(user_id)\n    \
             .where({condition}) .emit(v: user.x)"
        )
    };
    let closure = |mode: &str, condition: &str, gives: &str| {
        format!(
            "stream S = A as a -> all B as b -> C as c .within(1h) .{mode}()\n    \
             .where({condition}) .emit(v: {gives})"
        )
    };
    let given = |rest: &str| format!("stream S = {rest}");
    let events_of_two_users = "A user_id=4; B user_id=4 id=7 x=1";
    let rows: Vec<(String, &str, &[i64], bool)> = vec![
        // The step has a condition of its own: it keeps it.
        (
            given("A as a -> B where x > 5 as b .within(1h) .where(b.y > 1) .emit(v: b.x)"),
            "A x=0; B x=1 y=9; B x=9 y=1; B x=8 y=9",
            &[8],
            false,
        ),
        // `t` is the event of the last step of that name.
        (
            given("A as a -> B as t -> C as t .within(1h) .where(t.x > 5) .emit(v: t.x)"),
            "A x=0; B x=1; C x=1; C x=9",
            &[9],
            false,
        ),
        // The key of the stream, not the field `id` of the step `user`.
        (user("user_id == 4"), events_of_two_users, &[1], false),
        (user("user_id == 7"), events_of_two_users, &[], false),
        (
            "pattern P = A as a -> B as user within 1h partition by user_id\n\
             stream S = P .where(user_id == 4) .emit(v: user.x)"
                .to_string(),
            events_of_two_users,
            &[1],
            false,
        ),
        // From the first event, whose alias another step takes: the match alone has it.
        (
            given(
                "A as a -> B as a -> C as c .within(1h) .where(match_duration_ms > 1500) \
                 .emit(v: c.x)",
            ),
            "A x=0; B x=0; C x=1; C x=2",
            &[1],
            true,
        ),
        (
            ab("match_duration_ms is null"),
            "A x=0; B x=1 timestamp='none'",
            &[1],
            false,
        ),
        // Each part on its own step, and none on the operand of an `and`.
        (
            "pattern P = A as a -> B as b -> (C as c and D as d) within 1h\n\
             stream S = P .where(b.x == a.x and c.y > 1) .emit(v: b.x)"
                .to_string(),
            "A x=1; B x=2; B x=1; C y=5; D x=0",
            &[1],
            true,
        ),
        // A condition between two steps is that of the step before it.
        (
            given(
                "A as a -> B as b .where(x > 5) -> C as c .within(1h) .where(c.x > b.x) \
                 .emit(v: c.x)",
            ),
            "A x=0; B x=1; B x=6; C x=2; C x=8",
            &[8],
            false,
        ),
        // What a function reads by name, or one that it calls, and what it binds.
        (
            "fn inner() -> bool:\n    return b.x == a.x\nfn outer(v: int) -> bool:\n    \
             return inner() and v > 0\n"
                .to_string()
                + &ab("outer(b.x)"),
            "A x=1; B x=1",
            &[1],
            true,
        ),
        (
            "fn far(v: int) -> bool:\n    let limit = 5\n    return v > limit\n".to_string()
                + &ab("far(b.x)"),
            "A x=0; B x=1; B x=9",
            &[9],
            false,
        ),
        // A lambda's parameter and a `let` that have the name of a field.
        (
            ab("b.xs.filter(b_x => b_x > 5).len() > 0"),
            "A x=0; B x=9 xs=[1]; B x=1 xs=[9]",
            &[1],
            false,
        ),
        (
            ab("b.xs.map(e => { let x = 1 b.x > 5 })[0]"),
            "A x=0; B x=1 xs=[0]; B x=9 xs=[0]",
            &[9],
            false,
        ),
        // A field that has the name of a step.
        (
            given("A as user -> B as b .within(1h) .where(b.user.id == user.id) .emit(v: b.x)"),
            "A id=7; B x=1 user={'id':5}; B x=2 user={'id':7}",
            &[2],
            false,
        ),
        // `event_type` is that of the match, whatever a step `event` holds.
        (
            given("A as a -> B as event .within(1h) .where(event_type == \"S\") .emit(v: event.x)"),
            "A x=0; B x=1",
            &[1],
            false,
        ),
        // The greater of two values, and a method of a field by either name.
        (ab("max(b.x, 1) > 5"), "A x=0; B x=1; B x=9", &[9], false),
        (
            ab("b_s.upper() == \"OK\""),
            "A x=0; B x=1 s='no'; B x=2 s='ok'",
            &[2],
            false,
        ),
        (
            ab("b.s.upper() == \"OK\""),
            "A x=0; B x=1 s='no'; B x=2 s='ok'",
            &[2],
            false,
        ),
        // A field named `LEN`; `b.LEN` is how many events the step took.
        (
            ab("b_LEN == a_LEN"),
            "A LEN=5; B x=1 LEN=1; B x=2 LEN=5",
            &[2],
            false,
        ),
        (ab("b.LEN == 1"), "A x=0; B x=1 LEN=7", &[1], false),
        // Two parts of which there is one thing to say.
        (
            ab("first(b).x > 1 and first(b).x < 9"),
            "A x=0; B x=5",
            &[5],
            true,
        ),
        // Under `.strict()`, a closure passes over what the step after it refuses.
        (
            closure("strict", "first(c).x > 5", "c.x"),
            "A x=0; B x=1; C x=9",
            &[9],
            true,
        ),
        // Field by field a step reads the last event of the closure, and otherwise each
        // event has its match.
        (
            closure("each", "c.k == b.k", "c.x"),
            "A x=0; B x=1 k=1; C x=1 k=2; C x=2 k=1",
            &[2],
            false,
        ),
        (
            closure("subsets", "c.k.id == b.k.id", "b.x"),
            "A x=0; B x=1 k={'id':1}; B x=2 k={'id':2}; C k={'id':1}",
            &[1],
            true,
        ),
        // A name of the match is what an `event` of the stream's name says it is.
        (
            held("b_x: float", "b_x / 4 > 1"),
            "A x=0; B x=3; B x=5",
            &[5],
            false,
        ),
        (
            held("b_x: float", "b.x / 4 > 1"),
            "A x=0; B x=5; B x=8",
            &[8],
            false,
        ),
        (
            held("b_w: {str: float}", "b_w.n / 4 > 1"),
            "A x=0; B x=1 w={'n':3}; B x=2 w={'n':5}",
            &[2],
            false,
        ),
        (
            held("match_duration_ms: float", "match_duration_ms / 4000 > 0"),
            "A x=0; B x=1; B x=2",
            &[1],
            false,
        ),
        // The events of the stream above are not its matches.
        (
            "stream M = A as a -> B as b .within(1h) .emit(b_x: b.x)\n\
             stream S = M .where(b_x > 5) .emit(v: b_x)"
                .to_string(),
            "A x=0; B x=9",
            &[9],
            false,
        ),
        // The first step, of a type that a later one reads through a filter.
        (
            "stream F = A .where(x > 0)\n\
             stream S = A as a -> all F as f -> C as c .within(1h) .longest() .stnm()\n    \
             .where(a.x > 5) .emit(v: f.x)"
                .to_string(),
            "A x=1; A x=9; A x=3; C x=0",
            &[3],
            false,
        ),
    ];
    for (program, events, gives, warned) in rows {
        let program = program + "\n";
        let mut read = compile(&program);
        let given = run(&mut read, "S", &a_second_apart(events));
        let given: Vec<i64> = given
            .iter()
            .map(|emit| emit["v"].as_i64().unwrap())
            .collect();
        assert_eq!(given, gives, "{program}");
        let warnings = read.warnings().iter().filter(|w| w.contains("W039"));
        assert_eq!(
            warnings.count(),
            usize::from(warned),
            "{program}{:?}",
            read.warnings()
        );
    }
}

/// `??` binds tighter than a range, a comparison, `not`, `and` and `or`: a
/// default written bare keeps the events meant, in a `.where()`, in a step, in
/// the body of a function and in a constant.
#[test]
fn a_default_in_a_condition_keeps_the_events_meant() {
    // What each event has, and as constants what the condition reads.
    const EVENTS: [(&str, &str); 5] = [
        (r#""v": 7"#, "v = 7"),
        (r#""v": 3"#, "v = 3"),
        (
            r#""v": 9, "lim": 8, "ok": false, "k": "a", "xs": [9]"#,
            "v = 9, lim = 8, ok = false, k = \"a\", xs = [9]",
        ),
        (
            r#""v": 2, "lim": 1, "ok": true, "k": "b", "xs": []"#,
            "v = 2, lim = 1, ok = true, k = \"b\", xs = []",
        ),
        (r#""zz": 1"#, ""),
    ];
    let conditions: [(&str, &[usize]); 16] = [
        ("v ?? 0 > 5", &[0, 2]),
        ("v > lim ?? 5", &[0, 2, 3]),
        ("v == lim ?? 7", &[0]),
        ("ok ?? false and v > 5", &[]),
        ("v > 5 and ok ?? true", &[0]),
        ("not ok ?? true", &[2]),
        ("v in xs ?? [7]", &[0, 2]),
        ("k ?? \"none\" == \"none\"", &[0, 1, 4]),
        ("v > lim ?? 5 or ok ?? false", &[0, 2, 3]),
        ("v ?? lim ?? 0 > 5", &[0, 2]),
        ("v in 1..lim ?? 9", &[0, 1]),
        ("v in lim ?? 1..5", &[1, 3]),
        ("v > lim ?? -1", &[0, 1, 2, 3]),
        ("v > xs[0] ?? 5", &[0]),
        ("if ok ?? false then true else v > 5", &[0, 2, 3]),
        ("(v > lim) ?? true", &[0, 1, 2, 3, 4]),
    ];
    let mut events = Vec::new();
    for (i, (fields, _)) in EVENTS.iter().enumerate() {
        let i = u32::try_from(i).unwrap();
        events.push(("S0", at(i * 10, &format!(r#""i": {i}"#))));
        events.push(("A", at(i * 10 + 1, &format!(r#""i": {i}, {fields}"#))));
    }
    let kept = |program: &str| -> Vec<usize> {
        let out = run(&mut compile(program), "S", &events);
        let index = |emit: &serde_json::Value| emit["i"].as_u64().unwrap() as usize;
        out.iter().map(index).collect()
    };
    for (condition, meant) in conditions {
        for program in [
            format!("stream S = A\n    .where({condition})\n    .emit(i: i)\n"),
            format!("stream S = A where {condition}\n    .emit(i: i)\n"),
            format!(
                "stream S = S0 as s -> A where {condition} as a\n    .within(5s)\n    \
                 .emit(i: a.i)\n"
            ),
            format!(
                "fn holds(v: any, lim: any, ok: any, k: any, xs: any) -> bool:\n    \
                 if {condition}:\n        return true\n    return false\n\
                 stream S = A\n    .where(holds(v, lim, ok, k, xs))\n    .emit(i: i)\n"
            ),
        ] {
            assert_eq!(kept(&program), meant, "{program}");
        }
        for (i, (_, has)) in EVENTS.iter().enumerate() {
            // A comparison of `null`, written so, is refused (E064).
            if condition.starts_with("v ==") && has.is_empty() {
                continue;
            }
            let given: Vec<_> = has.split(", ").filter(|one| !one.is_empty()).collect();
            let of = |name: &str| {
                let is_it = |one: &&&str| one.split(" = ").next() == Some(name);
                given
                    .iter()
                    .find(is_it)
                    .map_or("null", |one| &one[name.len() + 3..])
            };
            let constants: String = ["v", "lim", "ok", "k", "xs"]
                .map(|name| format!("const {name} = {}\n", of(name)))
                .concat();
            let program = format!(
                "{constants}const HOLDS = ({condition}) ?? false\nstream S = S0\n    \
                 .where(HOLDS and i == {i})\n    .emit(i: i)\n"
            );
            let expected: &[usize] = if meant.contains(&i) { &[i] } else { &[] };
            assert_eq!(kept(&program), expected, "{program}");
        }
    }
}
