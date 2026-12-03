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
    (
        "stream S = A as a\n    .where(a.x > 5)\n    -> B as b\n    .within(10s)\n    \
         .emit(x: b.x)\n",
        "2:5:",
        "reads `a`, the alias of the step it filters",
    ),
    // A pattern's stream reads the pattern's `within`, not its own.
    (
        "pattern P = A as a -> B as b within 5s\nstream S = P\n    .within(1s)\n    \
         .emit(x: b.x)\n",
        "3:5:",
        "reads pattern 'P'",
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
