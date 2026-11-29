//! Values that went missing from an emit, or were computed from part of
//! their input, without a word.
//!
//! - an aggregate combined with a number (`(max(x) - min(x)) * 8`) was left
//!   out of every result, and so was any other aggregate field the engine
//!   could not compute;
//! - `alias.timestamp` had no value for an event stamped any other way than
//!   by a `timestamp` field (a timer's event has one);
//! - a closure's condition that reads its own alias inside an expression
//!   (`v > x.v * 1.1`) never matched;
//! - list built-ins skipped what was not a number.

use varpulis_engine::{CompileOptions, Program, TimerClock};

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

/// An event at `second` past 10:00:00 on 2026-11-29, stamped by
/// `@timestamp` (so it has no `timestamp` field).
fn at(second: u32, body: &str) -> String {
    format!(
        r#"{{"@timestamp": "2026-11-29T10:{:02}:{:02}Z", {body}}}"#,
        second / 60,
        second % 60
    )
}

/// Epoch milliseconds of `second` past 10:00:00 on 2026-11-29.
fn ms(second: u32) -> i64 {
    1_795_946_400_000 + i64::from(second) * 1000
}

// ---------------------------------------------------------------------------
// Aggregates and numbers
// ---------------------------------------------------------------------------

const RATE: &str = r#"
event M:
    x: int

stream Rate = M
    .window(1m)
    .aggregate(
        span: (max(x) - min(x)) * 8,
        plus: sum(x) + 1,
        neg: sum(x) * -1,
        half: 0.5 * max(x),
        top: max(x),
        kind: "rate"
    )
    .emit(span: span, plus: plus, neg: neg, half: half, top: top, kind: kind)
"#;

#[test]
fn an_aggregate_combined_with_a_number_is_emitted() {
    let mut program = compile(RATE);
    let out = run(
        &mut program,
        "Rate",
        &[
            ("M", at(0, r#""x": 1"#)),
            ("M", at(10, r#""x": 4"#)),
            ("M", at(20, r#""x": 2"#)),
            ("M", at(61, r#""x": 9"#)),
        ],
    );
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(out[0]["span"], 24.0, "{out:?}");
    assert_eq!(out[0]["plus"], 8.0, "{out:?}");
    assert_eq!(out[0]["neg"], -7.0, "{out:?}");
    assert_eq!(out[0]["half"], 2.0, "{out:?}");
    assert_eq!(out[0]["top"], 4.0, "{out:?}");
    assert_eq!(out[0]["kind"], "rate", "{out:?}");
}

#[test]
fn an_aggregate_field_the_engine_cannot_compute_is_a_load_error() {
    for item in [
        "r: max(x) % 2",
        "r: nope(x)",
        "r: x",
        "r: max(x) > 1",
        "r: max(x) + \"a\"",
    ] {
        let vpl = format!("event M:\n    x: int\n\nstream S = M\n    .window(1m)\n    .aggregate(top: max(x), {item})\n");
        let err = match Program::compile(&vpl) {
            Ok(_) => panic!("`{item}` loaded, and its field would never be emitted"),
            Err(e) => e.to_string(),
        };
        assert!(err.contains("cannot compute `r`"), "{item}: {err}");
        assert_eq!(err.contains("last(...)"), item == "r: x", "{item}: {err}");
    }
}

// ---------------------------------------------------------------------------
// alias.timestamp
// ---------------------------------------------------------------------------

const STAMPS: &str = r"
event A:
    k: str

event B:
    k: str

stream Late = A
    .where(timestamp >= 1795946405000)
    .emit(k: k, t: timestamp)

stream Pair = A as a
    -> B where k == a.k and timestamp > a.timestamp + 500 as b
    .within(1m)
    .emit(k: a.k, ta: a.timestamp, tb: b.timestamp, gap: b.timestamp - a.timestamp)
";

#[test]
fn timestamp_is_the_events_time_when_it_has_no_such_field() {
    let mut program = compile(STAMPS);
    let events = [
        ("A", at(1, r#""k": "x""#)),
        ("B", at(1, r#""k": "x""#)),
        ("B", at(3, r#""k": "x""#)),
        ("A", at(6, r#""k": "y""#)),
    ];
    let mut pairs = Vec::new();
    let mut late = Vec::new();
    for (event_type, json) in &events {
        for emit in program.feed_json(event_type, json.as_bytes()).unwrap() {
            match emit.stream.as_str() {
                "Pair" => pairs.push(emit.to_json()),
                "Late" => late.push(emit.to_json()),
                _ => {}
            }
        }
    }
    // The B at the same second is not 500 ms later; the one at 3 s is.
    assert_eq!(pairs.len(), 1, "{pairs:?}");
    assert_eq!(pairs[0]["ta"], ms(1), "{pairs:?}");
    assert_eq!(pairs[0]["tb"], ms(3), "{pairs:?}");
    assert_eq!(pairs[0]["gap"], 2000, "{pairs:?}");

    assert_eq!(late.len(), 1, "{late:?}");
    assert_eq!(late[0]["k"], "y");
    assert_eq!(late[0]["t"], ms(6));
    assert_eq!(program.losses().filters_without_value, 0);
}

#[test]
fn a_timestamp_field_wins_over_the_events_time() {
    let mut program = compile(STAMPS);
    // `ts` stamps the event; its own `timestamp` field is what it reads.
    let out = run(
        &mut program,
        "Late",
        &[(
            "A",
            r#"{"ts": 1795946401000, "timestamp": 1795946409000, "k": "z"}"#.to_string(),
        )],
    );
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(out[0]["t"], 1_795_946_409_000_i64);
}

#[test]
fn a_timers_timestamp_and_an_events_have_the_same_type() {
    let vpl = r"
event A:
    k: str

stream Tick = timer(10s)

stream Both = A as a
    -> Tick as t
    .within(1m)
    .emit(k: a.k, ta: a.timestamp, tt: t.timestamp, gap: t.timestamp - a.timestamp)
";
    let mut program = Program::compile_with(
        vpl,
        &CompileOptions::new().timer_clock(TimerClock::EventTime),
    )
    .unwrap_or_else(|e| panic!("{e}"));
    let out = run(
        &mut program,
        "Both",
        &[("A", at(1, r#""k": "x""#)), ("A", at(25, r#""k": "w""#))],
    );
    assert!(!out.is_empty(), "{out:?}");
    let first = &out[0];
    assert_eq!(first["ta"], ms(1), "{out:?}");
    assert!(first["tt"].is_i64(), "{out:?}");
    assert_eq!(
        first["gap"].as_i64(),
        Some(first["tt"].as_i64().unwrap() - ms(1)),
        "{out:?}"
    );
}

// ---------------------------------------------------------------------------
// Closures that read their own alias in an expression
// ---------------------------------------------------------------------------

/// `B as base -> all V where <cond> as x -> Stop as s`, emitting how many
/// events the closure took and the last one's value.
fn closure(cond: &str) -> String {
    format!(
        r"
event B:
    v: float

event V:
    v: float

event Stop:
    k: int

pattern P = B as base -> all V where {cond} as x -> Stop as s within 1m

stream Out = P
    .emit(n: count(x), last: x.v)
"
    )
}

fn closure_emits(cond: &str, values: &[f64]) -> Vec<serde_json::Value> {
    let mut program = compile(&closure(cond));
    let mut events = vec![("B", at(0, r#""v": 1.0"#))];
    for (i, v) in values.iter().enumerate() {
        events.push(("V", at(1 + i as u32, &format!(r#""v": {v:?}"#))));
    }
    events.push(("Stop", at(1 + values.len() as u32, r#""k": 1"#)));
    run(&mut program, "Out", &events)
}

#[test]
fn a_closure_compares_with_an_expression_of_its_last_event() {
    // Each value must beat the last one taken by 10 %, the first one the
    // base (1.0): 1.05 no, 1.2 yes, 1.25 no, 1.4 yes.
    let out = closure_emits("v > x.v * 1.1", &[1.05, 1.2, 1.25, 1.4]);
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(out[0]["n"], 2, "{out:?}");
    assert_eq!(out[0]["last"], 1.4, "{out:?}");
}

/// The same condition written as a comparison of fields and as an
/// expression gives the same matches.
#[test]
fn a_closure_condition_decides_the_same_as_an_expression_or_a_comparison() {
    let series: [&[f64]; 4] = [
        &[2.0, 1.5, 3.0, 3.0, 2.5, 4.0],
        &[0.5, 0.25, 0.75, 0.1],
        &[1.0, 1.0, 1.0, 2.0],
        &[3.0, 2.0, 2.0, 1.0, 5.0],
    ];
    let pairs = [
        ("v > x.v", "v > x.v * 1.0"),
        ("v > x.v", "v > abs(x.v)"),
        ("v < x.v", "v < x.v - 0.0"),
        ("v >= x.v", "v >= x.v * 1"),
        ("v == x.v", "v == x.v + 0.0"),
        ("v <= x.v", "v <= max(x.v, 0.0)"),
    ];
    for (plain, expression) in pairs {
        for values in series {
            let want = closure_emits(plain, values);
            let got = closure_emits(expression, values);
            assert_eq!(got, want, "`{expression}` against `{plain}` on {values:?}");
        }
    }
    // Not vacuous: the comparisons do take more than one event.
    assert_eq!(closure_emits("v >= x.v", &[1.0, 1.0, 1.0, 2.0])[0]["n"], 4);
    assert_eq!(closure_emits("v == x.v", &[1.0, 1.0, 2.0])[0]["n"], 2);
    assert_eq!(closure_emits("v < x.v", &[0.5, 0.25, 0.75, 0.1])[0]["n"], 3);
}

// ---------------------------------------------------------------------------
// List built-ins
// ---------------------------------------------------------------------------

#[test]
fn a_list_built_in_on_part_of_its_input_has_no_value_and_is_counted() {
    let vpl = r"
event A:
    k: str
    xs: [float]

stream Spread = A
    .where(variance(xs) >= 0.0)
    .emit(k: k, var: variance(xs), low: min(xs), doubled: xs.map(x => x * 2))
";
    let mut program = compile(vpl);
    let out = run(
        &mut program,
        "Spread",
        &[
            ("A", r#"{"k": "ok", "xs": [1, 2, 3]}"#.to_string()),
            ("A", r#"{"k": "text", "xs": [1, "x", 3]}"#.to_string()),
            ("A", r#"{"k": "empty", "xs": []}"#.to_string()),
        ],
    );
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(out[0]["k"], "ok");
    assert_eq!(out[0]["low"], 1.0);
    assert_eq!(out[0]["doubled"], serde_json::json!([2, 4, 6]));
    assert_eq!(program.losses().filters_without_value, 2);
}
