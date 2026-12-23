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
/// a `sequence(...)`, and in that of a `.not()`, which drops them.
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
        "(nick ?? s) == \"root\"",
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
