//! What the engine reads once, at load, is honoured as written or refused
//! there, with a message that names it, gives its line and says what is
//! accepted. `varpulis check` and the load give the same verdict and the
//! same message: every program below goes through both.

use varpulis_engine::{CompileOptions, Program, TimerClock};

/// Programs the load refuses, each with the text its message must hold
/// (the line and column, then the construct as written).
const REFUSED: &[(&str, &str, &str)] = &[
    // H17: a number has no unit; `.within(5)` was five minutes.
    (
        "stream S = A as a -> B as b\n    .within(5)\n    .emit(x: b.x)\n",
        "2:5:",
        "`.within(5)`",
    ),
    // H17: a `var` can change; it was five minutes too.
    (
        "var w = 5s\nstream S = A as a -> B as b\n    .within(w)\n    .emit(x: b.x)\n",
        "3:5:",
        "`.within(w)`",
    ),
    // H16: was zero.
    (
        "stream S = A\n    .watermark(out_of_order: 3)\n    .window(5s)\n    \
         .aggregate(n: count())\n    .emit(n: n)\n",
        "2:5:",
        "`.watermark(out_of_order: 3)`",
    ),
    (
        "stream S = A\n    .watermark(out_of_order: 1s)\n    .allowed_lateness(2)\n    \
         .window(5s)\n    .aggregate(n: count())\n    .emit(n: n)\n",
        "3:5:",
        "`.allowed_lateness(2)`",
    ),
    // M5: was a one-minute slide.
    (
        "stream S = A\n    .window(5s, policy: \"watermark\")\n    .aggregate(n: count())\n    \
         .emit(n: n)\n",
        "2:5:",
        "`policy: \"watermark\"`",
    ),
    // M6: was five minutes, a one-minute slide, a five-minute gap.
    (
        "stream S = A\n    .window(2.5)\n    .aggregate(n: count())\n    .emit(n: n)\n",
        "2:5:",
        "`.window(2.5)`",
    ),
    (
        "stream S = A\n    .window(5s, sliding: 2)\n    .aggregate(n: count())\n    .emit(n: n)\n",
        "2:5:",
        "`.window(N, sliding: 2)`",
    ),
    (
        "stream S = A\n    .window(2, sliding: 1s)\n    .aggregate(n: count())\n    .emit(n: n)\n",
        "2:5:",
        "`.window(N, sliding: 1s)`",
    ),
    (
        "stream S = A\n    .partition_by(k)\n    .window(session: 5)\n    \
         .aggregate(n: count())\n    .emit(n: n)\n",
        "3:5:",
        "`.window(session: 5)`",
    ),
    // A window of zero length loaded and closed on every event, a count of 1.
    (
        "stream S = A\n    .window(0s)\n    .aggregate(n: count())\n    .emit(n: n)\n",
        "2:5:",
        "`.window(0s)`: a window of zero length",
    ),
    // A pattern's `within` that was not a literal did not parse, or bounded
    // nothing.
    (
        "pattern P = A as a -> B as b within 5\nstream S = P\n    .emit(x: b.x)\n",
        "1:1:",
        "`pattern P = ... within 5`",
    ),
    // M10: `delay:` was dropped and the timer fired with no delay.
    (
        "stream T = timer(10s, delay: 25s)\n    .emit(t: 1)\n",
        "Line 1, column 23:",
        "`delay:`",
    ),
    // A timer's period that is not a duration was one second.
    (
        "stream T = timer(5)\n    .emit(t: 1)\n",
        "1:1:",
        "`timer(5)`",
    ),
    // M7: a named argument was dropped and the sum was 0.
    (
        "stream S = A\n    .window(5s)\n    .aggregate(s: sum(field: x))\n    .emit(s: s)\n",
        "3:5:",
        "`field:`",
    ),
    // H18: the B events were emitted as the stream's own.
    (
        "stream S = A\n    .not(B)\n    .emit(x: x)\n",
        "2:5:",
        "`.not(B)`",
    ),
    // L2: the last one won, or the mode was dropped.
    (
        "stream S = A as a -> B as b\n    .within(10s)\n    .strict()\n    .stam()\n    \
         .emit(x: b.x)\n",
        "4:5:",
        "`.stam()` after `.strict()`",
    ),
    (
        "stream S = A as a -> B as b\n    .within(10s)\n    .partition_by(k)\n    \
         .partition_by(x)\n    .emit(x: b.x)\n",
        "4:",
        "`.partition_by()` is written twice",
    ),
    (
        "stream S = A as a -> B where k == a.k as b\n    .within(5s)\n    .within(1h)\n    \
         .emit(x: b.x)\n",
        "3:5:",
        "`.within()` is written twice",
    ),
    (
        "stream S = A\n    .strict()\n    .emit(k: k)\n",
        "2:5:",
        "`.strict()` on a stream with no sequence",
    ),
    // M11: the step's bound was never read.
    (
        "stream S = sequence(a: A, b: B .within(2s))\n    .emit(ak: a.k, bk: b.k)\n",
        "1:1:",
        "the `.within()` of step `b`",
    ),
    // H11: the emit acted on the match, whose events had no fields.
    (
        "stream S = A\n    .emit(k: k)\n    -> B as b\n    .within(10s)\n    .emit(x: b.x)\n",
        "2:5:",
        "`.emit()` is written before `->`",
    ),
    // A `.where()` before a `->` is the condition of the step it follows,
    // and reads that step's fields. Reading an alias it never passed (its
    // own), or it stopped firing (a later one, which main read on the
    // match), with `check` saying ok.
    (
        "stream S = A as a\n    .where(a.x > 5)\n    -> B as b\n    .within(10s)\n    \
         .emit(x: b.x)\n",
        "2:5:",
        "reads `a`, that step's own alias",
    ),
    (
        "stream S = A as a\n    .where(b.x > 5)\n    -> B as b\n    .within(10s)\n    \
         .emit(ak: a.k, bx: b.x)\n",
        "2:5:",
        "reads `b`, which a later step binds",
    ),
    (
        "stream S = A as a -> B as b\n    .where(a.k == k)\n    -> C as c\n    \
         .within(10s)\n    .emit(cx: c.x)\n",
        "2:5:",
        "filters step 'B' and reads `a`: it reads the fields of that step only",
    ),
    (
        "stream S = merge(A, B)\n    .where(x > 5)\n    -> C as c\n    .within(10s)\n    \
         .emit(cx: c.x)\n",
        "2:5:",
        "`merge(...)` is not a step that takes a condition",
    ),
    // A pattern's stream reads the pattern's `within`, not its own.
    (
        "pattern P = A as a -> B as b within 5s\nstream S = P\n    .within(1s)\n    \
         .emit(x: b.x)\n",
        "3:5:",
        "reads pattern 'P'",
    ),
    // M4: the pattern's key replaced the stream's, with no word.
    (
        "pattern P = A as a -> B as b within 10s partition by user\nstream S = P\n    \
         .partition_by(account)\n    .emit(ak: a.k)\n",
        "3:5:",
        "`.partition_by(account)` on a stream that reads pattern 'P', which is partitioned by \
         `user`",
    ),
    // H13: a named pattern read as a step, with an alias or beside another
    // source was taken as an event type that never comes.
    (
        "pattern P = A as a -> B as b within 5s\nstream S = P -> C as c\n    .emit(x: c.x)\n",
        "2:1:",
        "pattern 'P' is read as an event type here",
    ),
    (
        "pattern P = A as a -> B as b within 5s\nstream S = P as p\n    .emit(x: 1)\n",
        "2:1:",
        "pattern 'P' is read as an event type here",
    ),
    (
        "pattern P = A as a -> B as b within 5s\nstream S = C as c\n    -> P\n    .within(5s)\n    \
         .emit(x: c.x)\n",
        "3:5:",
        "pattern 'P' is read as an event type here",
    ),
    (
        "pattern P = A as a -> B as b within 5s\nstream S = merge(P, C)\n    .emit(x: 1)\n",
        "2:1:",
        "pattern 'P' is read as an event type here",
    ),
    // H19: a step's `where` that reads an alias it cannot have never
    // passed.
    (
        "stream S = A as a\n    -> B where k == b.k as b\n    .within(10s)\n    .emit(k: a.k)\n",
        "2:5:",
        "reads `b.`: `b` is its own alias",
    ),
    (
        "stream S = A where k == b.k as a\n    -> B as b\n    .within(10s)\n    .emit(k: a.k)\n",
        "1:1:",
        "reads `b.`: `b` is bound by a later step",
    ),
    (
        "stream S = A\n    -> B where k == A.k as b\n    .within(10s)\n    .emit(k: b.k)\n",
        "2:5:",
        "reads `A.`: `A` is an event type",
    ),
    // H9: streams that read each other went round until a cap of ten.
    (
        "stream S1 = S2\n    .where(x > 0)\nstream S2 = S1\n    .where(x > 0)\nstream Out = A\n    \
         .emit(x: x)\n",
        "1:1:",
        "streams read each other in a circle: S1 -> S2 -> S1",
    ),
    // M7: a second argument that was not the expected literal fell back,
    // and one too many was dropped.
    (
        "stream S = A\n    .window(5s)\n    .aggregate(p: percentile(x, 95))\n    .emit(p: p)\n",
        "3:5:",
        "`percentile(x, 95)`: the quantile is a number from 0 to 1",
    ),
    (
        "stream S = A\n    .window(5s)\n    .aggregate(e: ema(x, 2.5))\n    .emit(e: e)\n",
        "3:5:",
        "`ema(x, 2.5)`: the period is a whole number of events above zero",
    ),
    (
        "stream S = A\n    .window(5s)\n    .aggregate(s: sum(x, 5))\n    .emit(s: s)\n",
        "3:5:",
        "`sum(x, 5)` does not take 2 arguments",
    ),
    // M12: a stream that reads S when S's events are `Alert` events.
    (
        "event A:\n    k: str\nevent Alert:\n    k: str\nstream S = A\n    .emit as Alert(k: k)\n\
         stream T = S\n    .emit(k: k)\n",
        "7:1:",
        "stream 'T' reads 'S', whose events are `Alert` events",
    ),
    // M12: an emitted type a host could not tell the stream of.
    (
        "event A:\n    k: str\nevent Alert:\n    k: str\nstream S1 = A\n    .emit as Alert(k: k)\n\
         stream S2 = A\n    .emit as Alert(k: k)\n",
        "7:1:",
        "stream 'S2' emits `as Alert`, as 'S1' does",
    ),
    (
        "event A:\n    k: str\nstream Alert = A\n    .emit(k: k)\nstream S = A\n    \
         .emit as Alert(k: k)\n",
        "5:1:",
        "stream 'S' emits `as Alert`, and 'Alert' is a stream",
    ),
    // What `check` refused and the load ran: a function the engine does not
    // know has no value.
    (
        "stream S = A\n    .emit(t: now())\n",
        "2:5:",
        "unknown function 'now'",
    ),
];

#[test]
fn check_and_load_refuse_the_same_programs_with_the_same_message() {
    let options = CompileOptions::new().timer_clock(TimerClock::EventTime);
    // Every program is tried, and every one that fails is listed.
    let mut failures = Vec::new();
    for (vpl, at, construct) in REFUSED {
        let checked = Program::check_with(vpl, &options)
            .err()
            .map(|e| e.to_string());
        let loaded = Program::compile_with(vpl, &options)
            .err()
            .map(|e| e.to_string());
        match (checked, loaded) {
            (None, _) => failures.push(format!("`check` accepts:\n{vpl}")),
            (_, None) => failures.push(format!("the load accepts:\n{vpl}")),
            (Some(checked), Some(loaded)) if checked != loaded => failures.push(format!(
                "`check` says\n{checked}\nthe load says\n{loaded}\n{vpl}"
            )),
            (_, Some(loaded)) if !(loaded.contains(at) && loaded.contains(construct)) => {
                failures.push(format!(
                    "the message does not say `{at}` and `{construct}`:\n{loaded}\n{vpl}"
                ));
            }
            _ => {}
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n---\n"));
}

/// What the program emits over `events` (`(type, seconds, fields)`).
fn emits(vpl: &str, events: &[(&str, i64, &str)]) -> Vec<serde_json::Value> {
    let mut program = Program::compile(vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
    let mut out = Vec::new();
    for (ty, secs, fields) in events {
        let sep = if fields.is_empty() { "" } else { "," };
        let json = format!(
            "{{\"ts\":{}{sep}{fields}}}",
            1_700_000_000_000 + secs * 1000
        );
        out.extend(program.feed_json(ty, json.as_bytes()).unwrap());
    }
    out.extend(program.end_of_input().unwrap());
    out.iter()
        .map(|e| {
            let mut json = e.to_json();
            if let Some(map) = json.as_object_mut() {
                map.remove("timestamp");
                map.remove("event_type");
            }
            json
        })
        .collect()
}

/// `2 * 5s` is ten seconds: a pair nine seconds apart matches, one eleven
/// seconds apart does not.
#[test]
fn a_constant_duration_expression_is_honoured() {
    for bound in ["2 * 5s", "W + W", "2 * W"] {
        let vpl = format!(
            "const W = 5s\nstream S = A as a -> B as b\n    .within({bound})\n    .emit(x: b.x)\n"
        );
        let out = emits(
            &vpl,
            &[
                ("A", 0, ""),
                ("B", 9, r#""x":1"#),
                ("A", 100, ""),
                ("B", 111, r#""x":2"#),
            ],
        );
        assert_eq!(out, vec![serde_json::json!({"x": 1})], "{bound}");
    }
}

/// A pattern's `within` may be a constant, as a stream's may.
#[test]
fn a_pattern_within_may_be_a_constant() {
    let vpl =
        "const W = 5s\npattern P = A as a -> B as b within W\nstream S = P\n    .emit(x: b.x)\n";
    let out = emits(
        vpl,
        &[
            ("A", 0, ""),
            ("B", 4, r#""x":1"#),
            ("A", 100, ""),
            ("B", 106, r#""x":2"#),
        ],
    );
    assert_eq!(out, vec![serde_json::json!({"x": 1})]);
}

/// A pattern's `within` that is an expression is evaluated at load, as a
/// stream's is: `2 * 5s` bounds the pattern at ten seconds.
#[test]
fn a_pattern_within_expression_is_evaluated() {
    let vpl = "pattern P = A as a -> B as b within 2 * 5s\nstream S = P\n    .emit(x: b.x)\n";
    let out = emits(
        vpl,
        &[
            ("A", 0, ""),
            ("B", 9, r#""x":1"#),
            ("A", 100, ""),
            ("B", 111, r#""x":2"#),
        ],
    );
    assert_eq!(out, vec![serde_json::json!({"x": 1})]);
}

/// M6: a constant that holds a duration expression, or arithmetic on
/// another constant, is that duration; it was refused as if it were a
/// `var`, and main ran it with a default.
#[test]
fn a_constant_that_holds_a_duration_expression_is_honoured() {
    for consts in ["const W = 2 * 5s", "const V = 5s\nconst W = V * 2"] {
        let vpl = format!(
            "{consts}\nstream S = A as a -> B where k == a.k as b\n    .within(W)\n    \
             .emit(x: b.x)\n"
        );
        let out = emits(
            &vpl,
            &[
                ("A", 0, r#""k":"u""#),
                ("B", 8, r#""k":"u","x":1"#),
                ("A", 100, r#""k":"w""#),
                ("B", 111, r#""k":"w","x":2"#),
            ],
        );
        assert_eq!(out, vec![serde_json::json!({"x": 1})], "{consts}");
    }
    // A constant whose value load cannot compute is named as one.
    let err = Program::check(
        "const W = now() * 2\nstream S = A as a -> B as b\n    \
                              .within(W)\n    .emit(x: b.x)\n",
    )
    .unwrap_err()
    .to_string();
    assert!(
        err.contains("`.within(W)`: the value of `W` is not one the engine can read at load"),
        "{err}"
    );
}

/// M1: a `.where()` written after a step and before the next `->` is that
/// step's condition, the `all` first step's included. Both never passed.
#[test]
fn a_where_before_an_arrow_filters_the_step_it_follows() {
    let events: &[(&str, i64, &str)] = &[
        ("A", 0, r#""k":"u","x":10"#),
        ("B", 1, r#""k":"u","x":20"#),
        ("C", 2, r#""k":"u","x":30"#),
        ("A", 3, r#""k":"v","x":1"#),
        ("B", 4, r#""k":"v","x":2"#),
        ("C", 5, r#""k":"v","x":3"#),
    ];
    let later = "stream S = A as a -> B as b\n    .where(x > 5)\n    -> C as c\n    \
                 .within(10s)\n    .emit(ak: a.k, cx: c.x)\n";
    assert_eq!(
        emits(later, events),
        vec![serde_json::json!({"ak": "u", "cx": 30})]
    );
    let all = "stream S = all A as a\n    .where(x > 5)\n    -> C as c\n    .within(10s)\n    \
               .emit(cx: c.x)\n";
    let unfiltered = all.replace("    .where(x > 5)\n", "");
    assert_eq!(emits(&unfiltered, events).len(), 2);
    assert_eq!(emits(all, events), vec![serde_json::json!({"cx": 30})]);
}

/// M4: a stream that reads a partitioned pattern may name the pattern's
/// key again, as `user` or as `a.user`.
#[test]
fn a_pattern_stream_may_repeat_the_pattern_key() {
    for key in ["user", "a.user"] {
        let vpl = format!(
            "pattern P = A as a -> B as b within 10s partition by user\nstream S = P\n    \
             .partition_by({key})\n    .emit(ak: a.k)\n"
        );
        Program::compile(&vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
    }
}

/// L3: `check` gives the warnings of a program it refuses, next to its
/// errors.
#[test]
fn a_refusal_keeps_the_warnings() {
    let vpl = "stream S = A as a\n    -> all B where k == a.k as b\n    -> C as c\n    \
               .within(10s)\n    .emit(n: nosuchfn(a.k))\n";
    let err = Program::check(vpl).unwrap_err().to_string();
    assert!(err.contains("warning[W003]"), "{err}");
    assert!(err.contains("error[E050]"), "{err}");
}

/// A timer's period may be a constant.
#[test]
fn a_timer_period_may_be_a_constant() {
    let options = CompileOptions::new().timer_clock(TimerClock::EventTime);
    let vpl = "const P = 10s\nstream T = timer(P, initial_delay: P / 2)\n    .emit(t: 1)\n";
    Program::compile_with(vpl, &options).unwrap_or_else(|e| panic!("{e}"));
}

/// Doc ambiguity 12: a stream whose results go nowhere loads, with a
/// warning `check` and the load both give.
#[test]
fn a_stream_whose_results_go_nowhere_is_warned_about() {
    let vpl = "stream S = A\n    .window(5s)\n    .aggregate(n: count())\n";
    let program = Program::compile(vpl).unwrap();
    assert!(
        program.warnings().iter().any(|w| w.contains("W004")),
        "{:?}",
        program.warnings()
    );
    assert_eq!(
        Program::check_with_warnings(vpl).unwrap(),
        program.warnings()
    );
    let read = "stream S = A\n    .window(5s)\n    .aggregate(n: count())\nstream T = S\n    .emit(n: n)\n";
    assert!(Program::compile(read).unwrap().warnings().is_empty());
    // A stream that brings a connector's events in is read through their
    // type.
    let ingest =
        "connector Bus = http (\n    url: \"http://localhost:9000\"\n)\nevent A:\n    x: int\n\
                  stream In = A.from(Bus, path: \"/a\")\nstream Out = A\n    .emit(x: x)\n";
    assert_eq!(
        Program::check_with_warnings(ingest).unwrap(),
        Vec::<String>::new()
    );
}

/// H19: a step's `where` that reads `z.k`, where `z` is no alias and the
/// step's event is declared without `z`, loads with a warning: an event
/// carries fields its declaration does not list, and `z` may be a map.
#[test]
fn a_name_that_may_be_an_undeclared_field_is_warned_about() {
    let vpl = "event A:\n    k: str\nevent B:\n    k: str\nstream S = A as a\n    \
               -> B where k == z.k as b\n    .within(10s)\n    .emit(k: a.k)\n";
    let program = Program::compile(vpl).unwrap_or_else(|e| panic!("{e}"));
    let warned = program.warnings();
    assert!(
        warned.iter().any(|w| w.starts_with("6:5: warning[W034]")
            && w.contains(
                "reads `z.`: no step before it is named `z`, and 'B' declares no field `z`"
            )),
        "{warned:?}"
    );
    // Not declared, `B` says nothing of its fields.
    let open =
        "stream S = A as a\n    -> B where k == z.k as b\n    .within(10s)\n    .emit(k: a.k)\n";
    assert!(Program::compile(open).unwrap().warnings().is_empty());
}

/// M7: `percentile(x, 1)` is the largest value, `ema(x, 2.0)` is
/// `ema(x, 2)`, and `count(distinct(x + 1))` counts the values of `x + 1`.
#[test]
fn aggregate_arguments_are_read_as_written() {
    let events: Vec<(&str, i64, String)> = (1..=5)
        .map(|i| ("A", i, format!("\"x\":{}", i % 3)))
        .collect();
    let events: Vec<(&str, i64, &str)> = events
        .iter()
        .map(|(t, s, f)| (*t, *s, f.as_str()))
        .collect();
    let agg = |items: &str| {
        let vpl =
            format!("stream S = A\n    .window(1m)\n    .aggregate({items})\n    .emit(v: v)\n");
        emits(&vpl, &events)
    };
    assert_eq!(agg("v: percentile(x, 1)"), agg("v: max(x)"));
    assert_eq!(agg("v: ema(x, 2.0)"), agg("v: ema(x, 2)"));
    // x is 1, 2, 0, 1, 2: x + 1 takes 3 values.
    assert_eq!(
        agg("v: count(distinct(x + 1))"),
        vec![serde_json::json!({"v": 3})]
    );
}

/// M12: `.emit as Alert(...)` emits `Alert` events, which a stream that
/// reads `Alert` receives. The host is told the stream they came from, and
/// that stream's `.to()`.
#[test]
fn an_emit_as_a_type_emits_that_type() {
    let vpl = "connector Out = console()\nevent A:\n    k: str\nevent Alert:\n    k: str\n\
               stream S = A\n    .emit as Alert(k: k)\n    .to(Out)\n\
               stream T = Alert\n    .emit(seen: k)\n";
    let mut program = Program::compile(vpl).unwrap_or_else(|e| panic!("{e}"));
    let out = program
        .feed_json("A", br#"{"ts": 1700000000000, "k": "u"}"#)
        .unwrap();
    let seen: Vec<(String, String, bool)> = out
        .iter()
        .map(|e| {
            (
                e.stream.clone(),
                e.event.event_type.to_string(),
                e.sink.is_some(),
            )
        })
        .collect();
    assert_eq!(
        seen,
        vec![
            ("S".to_string(), "Alert".to_string(), true),
            ("T".to_string(), "T".to_string(), false)
        ],
        "{out:?}"
    );
}
