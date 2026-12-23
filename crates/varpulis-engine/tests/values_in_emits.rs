//! Values that went missing from an emit, or were computed from part of
//! their input, without a word.
//!
//! - an aggregate combined with a number (`(max(x) - min(x)) * 8`) was left
//!   out of every result, and so was any other aggregate field the engine
//!   could not compute;
//! - `alias.timestamp` had no value for an event stamped any other way than
//!   by a `timestamp` field (a timer's event has one), and read such a field
//!   where it differed from the event's time: there is one clock now;
//! - a closure's condition that reads its own alias inside an expression
//!   (`v > x.v * 1.1`) never matched;
//! - list built-ins skipped what was not a number.

use chrono::{DateTime, Utc};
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
    // The validator, which the load runs first, refuses two of them with
    // its line; the engine refuses the others.
    for (item, expected) in [
        ("r: max(x) % 2", "cannot compute `r`"),
        (
            "r: nope(x)",
            "6:5: error[E070] unknown aggregate function 'nope'",
        ),
        ("r: x", "6:5: error[E073] bare field reference 'x'"),
        ("r: max(x) > 1", "cannot compute `r`"),
        ("r: max(x) + \"a\"", "cannot compute `r`"),
    ] {
        let vpl = format!("event M:\n    x: int\n\nstream S = M\n    .window(1m)\n    .aggregate(top: max(x), {item})\n");
        let err = match Program::compile(&vpl) {
            Ok(_) => panic!("`{item}` loaded, and its field would never be emitted"),
            Err(e) => e.to_string(),
        };
        assert!(err.contains(expected), "{item}: {err}");
        // A bare field is told how to keep it.
        assert_eq!(err.contains("last(x)"), item == "r: x", "{item}: {err}");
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
fn the_events_time_shadows_a_timestamp_field() {
    let mut program = compile(STAMPS);
    // `@timestamp` stamps the event, and `timestamp` reads that time.
    let out = run(
        &mut program,
        "Late",
        &[(
            "A",
            r#"{"@timestamp": "2026-11-29T10:00:05Z", "timestamp": 1795946409000, "k": "z"}"#
                .to_string(),
        )],
    );
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(out[0]["t"], 1_795_946_405_000_i64);
}

const GAP: &str = "
event A:
    k: str

event B:
    k: str

stream Gap = A as a
    -> B where k == a.k as b
    .within(1m)
    .where(b.timestamp - a.timestamp >= 0)
    .emit(k: a.k, ta: a.timestamp, tb: b.timestamp, gap: b.timestamp - a.timestamp)
";

/// One clock: a `timestamp` field of another form than the event's time is
/// shadowed by it, and an RFC 3339 one alone stamps the event.
#[test]
fn a_timestamp_field_of_another_form_reads_the_events_time() {
    for a in [
        r#""k": "x", "timestamp": "2026-11-29T10:00:01Z""#,
        r#""k": "x", "timestamp": 1795946401"#,
    ] {
        let mut program = compile(GAP);
        let out = run(
            &mut program,
            "Gap",
            &[("A", at(1, a)), ("B", at(3, r#""k": "x""#))],
        );
        assert_eq!(out.len(), 1, "{a}: {out:?}");
        assert_eq!(out[0]["ta"], ms(1), "{a}: {out:?}");
        assert_eq!(out[0]["tb"], ms(3), "{a}: {out:?}");
        assert_eq!(out[0]["gap"], 2000, "{a}: {out:?}");
        assert_eq!(program.losses().filters_without_value, 0, "{a}");
    }
    let mut program = compile(GAP);
    let out = run(
        &mut program,
        "Gap",
        &[
            (
                "A",
                r#"{"k": "x", "timestamp": "2020-01-01T00:00:00Z"}"#.to_string(),
            ),
            (
                "B",
                r#"{"k": "x", "timestamp": "2020-01-01T00:00:02Z"}"#.to_string(),
            ),
        ],
    );
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(out[0]["ta"], 1_577_836_800_000_i64, "{out:?}");
    assert_eq!(out[0]["gap"], 2000, "{out:?}");
}

#[test]
fn an_aggregate_of_timestamp_reads_the_events_time() {
    let vpl = "
event A:
    k: str

stream W = A
    .window(1m)
    .aggregate(t0: first(timestamp), t1: last(timestamp), lo: min(timestamp), n: count())
    .emit(t0: t0, t1: t1, lo: lo, n: n)
";
    let mut program = compile(vpl);
    let out = run(
        &mut program,
        "W",
        &[
            ("A", at(1, r#""k": "x""#)),
            ("A", at(2, r#""k": "y", "timestamp": 5"#)),
            ("A", at(70, r#""k": "z""#)),
        ],
    );
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(out[0]["t0"], ms(1), "{out:?}");
    assert_eq!(out[0]["t1"], ms(2), "{out:?}");
    assert_eq!(out[0]["lo"], ms(1) as f64, "{out:?}");
    assert_eq!(out[0]["n"], 2, "{out:?}");
}

#[test]
fn a_closures_accessors_read_the_events_time() {
    let vpl = "
event A:
    k: str

event B:
    k: str

event Stop:
    k: str

stream S = A as a -> all B as b -> Stop as s
    .within(1m)
    .emit(n: count(b), tf: first(b).timestamp, tl: last(b).timestamp, t0: b[0].timestamp,
          span: max(b.timestamp) - min(b.timestamp))
";
    let mut program = compile(vpl);
    let out = run(
        &mut program,
        "S",
        &[
            ("A", at(1, r#""k": "x""#)),
            ("B", at(3, r#""k": "x""#)),
            ("B", at(4, r#""k": "x", "timestamp": 5"#)),
            ("Stop", at(5, r#""k": "x""#)),
        ],
    );
    let both = out.iter().find(|o| o["n"] == 2).expect("a match of both B");
    assert_eq!(both["tf"], ms(3), "{out:?}");
    assert_eq!(both["tl"], ms(4), "{out:?}");
    assert_eq!(both["t0"], ms(3), "{out:?}");
    assert_eq!(both["span"], 1000.0, "{out:?}");
}

#[test]
fn a_type_name_on_a_stream_reads_the_events_time() {
    let vpl = "
event A:
    k: str

stream S = A
    .where(A.timestamp > 0)
    .emit(k: k, t: A.timestamp, u: timestamp)
";
    let mut program = compile(vpl);
    let out = run(
        &mut program,
        "S",
        &[("A", at(1, r#""k": "x", "timestamp": 5"#))],
    );
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(out[0]["t"], ms(1), "{out:?}");
    assert_eq!(out[0]["u"], ms(1), "{out:?}");
    assert_eq!(program.losses().filters_without_value, 0);
}

/// A stream without `.emit()` passes its match events on as they are: the
/// streams that read it read each alias's time.
#[test]
fn a_stream_reading_a_pattern_reads_its_aliases_times() {
    let vpl = "
event A:
    k: str

event B:
    k: str

stream S = A as a -> B where k == a.k as b
    .within(1m)

stream T = S
    .where(b.timestamp - a.timestamp >= 1000)
    .emit(k: a.k, gap: b.timestamp - a.timestamp)

stream U = S
    .emit(k: a.k, kb: b.k, gap: b.timestamp - a.timestamp)
";
    let mut program = compile(vpl);
    let (mut t, mut u) = (Vec::new(), Vec::new());
    for (event_type, json) in [("A", at(1, r#""k": "x""#)), ("B", at(3, r#""k": "x""#))] {
        for emit in program.feed_json(event_type, json.as_bytes()).unwrap() {
            match emit.stream.as_str() {
                "T" => t.push(emit.to_json()),
                "U" => u.push(emit.to_json()),
                _ => {}
            }
        }
    }
    assert_eq!(t.len(), 1, "{t:?}");
    assert_eq!(t[0]["gap"], 2000, "{t:?}");
    assert_eq!(u.len(), 1, "{u:?}");
    assert_eq!(u[0]["gap"], 2000, "{u:?}");
    assert_eq!(program.losses().filters_without_value, 0);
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

/// The closure's first event, after a step without `v`: the conjunct that
/// reads the alias has nothing to compare with and holds, and `ok == 1`
/// still decides. `V{v: 5, ok: 0}` is not taken.
#[test]
fn a_closures_first_event_is_judged_on_what_does_not_read_its_alias() {
    let vpl = |cond: &str| {
        format!(
            "
event Start:
    k: int

event V:
    v: float
    ok: int

event Stop:
    k: int

pattern P = Start as base -> all V where {cond} as x -> Stop as s within 1m

stream Out = P
    .emit(n: count(x), first: first(x).v, last: x.v)
"
        )
    };
    let events = [
        ("Start", at(0, r#""k": 1"#)),
        ("V", at(1, r#""v": 5.0, "ok": 0"#)),
        ("V", at(2, r#""v": 6.0, "ok": 1"#)),
        ("V", at(3, r#""v": 7.0, "ok": 1"#)),
        ("Stop", at(4, r#""k": 1"#)),
    ];
    for cond in [
        "v > x.v * 1.0 and ok == 1",
        "v > x.v and ok == 1",
        "ok == 1 and v > x.v * 1.0",
    ] {
        let mut program = compile(&vpl(cond));
        let out = run(&mut program, "Out", &events);
        assert!(!out.is_empty(), "`{cond}`");
        assert!(out.iter().all(|o| o["first"] == 6.0), "`{cond}`: {out:?}");
        let last = out.last().unwrap();
        assert_eq!(last["n"], 2, "`{cond}`: {out:?}");
        assert_eq!(last["last"], 7.0, "`{cond}`: {out:?}");
    }
}

/// A closure that starts the pattern, and conditions with `or` and `not`
/// around a read of the alias: on the first event that read is unknown,
/// and the event is taken unless the condition is false whatever it holds.
#[test]
fn a_closures_first_event_is_judged_in_three_valued_logic() {
    let vpl = |head: &str, cond: &str| {
        format!(
            "
event Start:
    k: int

event V:
    v: float
    ok: int
    flag: int

event Stop:
    k: int

pattern P = {head}all V where {cond} as x -> Stop as s within 1m

stream Out = P
    .emit(n: count(x), firstok: first(x).ok, firstflag: first(x).flag)
"
        )
    };
    let events = |with_start: bool| {
        let mut events = Vec::new();
        if with_start {
            events.push(("Start", at(0, r#""k": 1"#)));
        }
        events.push(("V", at(1, r#""v": 5.0, "ok": 0, "flag": 1"#)));
        events.push(("V", at(2, r#""v": 6.0, "ok": 1, "flag": 1"#)));
        events.push(("V", at(3, r#""v": 7.0, "ok": 1, "flag": 1"#)));
        events.push(("Stop", at(4, r#""k": 1"#)));
        events
    };
    for (head, cond) in [
        ("", "v > x.v and ok == 1"),
        ("", "v > x.v * 1.0 and ok == 1"),
        (
            "Start as base -> ",
            "(v > x.v * 1.0 and ok == 1) or flag == 2",
        ),
        ("Start as base -> ", "not (v <= x.v * 1.0 or ok == 0)"),
        ("Start as base -> ", "v > x.v * 1.0 and ok != 0"),
        ("", "if ok == 1 then v > x.v * 1.0 else false"),
        (
            "Start as base -> ",
            "if ok == 1 then v > x.v * 1.0 else false",
        ),
    ] {
        let mut program = compile(&vpl(head, cond));
        let out = run(&mut program, "Out", &events(!head.is_empty()));
        assert!(!out.is_empty(), "`{cond}`");
        assert!(out.iter().all(|o| o["firstok"] == 1), "`{cond}`: {out:?}");
        assert_eq!(
            out.iter().filter_map(|o| o["n"].as_i64()).max(),
            Some(2),
            "`{cond}`: {out:?}"
        );
    }
}

#[test]
fn a_pattern_matcher_and_a_distinct_count_read_the_events_time() {
    let vpl = "
event A:
    k: str

stream S = A
    .pattern(p: events => first(events).timestamp > 0)
    .emit(k: k)

stream W = A
    .window(1m)
    .aggregate(n: count(distinct(timestamp)))
    .emit(n: n)
";
    let mut program = compile(vpl);
    let mut s = 0;
    let mut w = Vec::new();
    for (second, k) in [(1, "x"), (2, "y"), (70, "z")] {
        let json = at(second, &format!(r#""k": "{k}", "timestamp": 5"#));
        for emit in program.feed_json("A", json.as_bytes()).unwrap() {
            match emit.stream.as_str() {
                "S" => s += 1,
                "W" => w.push(emit.to_json()),
                _ => {}
            }
        }
    }
    assert_eq!(s, 3);
    assert_eq!(w.len(), 1, "{w:?}");
    assert_eq!(w[0]["n"], 2, "{w:?}");
}

/// A time field in no accepted form: the event is placed at its arrival
/// time, `timestamp` has no value on it, and it is counted.
#[test]
fn a_time_in_no_accepted_form_is_counted_and_has_no_value() {
    let vpl = "
event A:
    k: str

stream S = A
    .where(timestamp > 0)
    .emit(k: k)
";
    for body in [
        r#"{"k": "x", "timestamp": "2026-11-29T10:00:01"}"#,
        r#"{"k": "x", "timestamp": "yesterday"}"#,
        r#"{"k": "x", "@timestamp": "2026-13-29T10:00:01Z"}"#,
        r#"{"k": "x", "timestamp": "1795946401000"}"#,
        r#"{"k": "x", "timestamp": 1795946401.5}"#,
        r#"{"k": "x", "ts": 1795946401000000000}"#,
    ] {
        let mut program = compile(vpl);
        let out = run(&mut program, "S", &[("A", body.to_string())]);
        assert!(out.is_empty(), "{body}: {out:?}");
        let losses = program.losses();
        assert_eq!(losses.times_unreadable, 1, "{body}");
        assert_eq!(losses.filters_without_value, 1, "{body}");
    }
    let mut program = compile(vpl);
    let out = run(&mut program, "S", &[("A", at(1, r#""k": "x""#))]);
    assert_eq!(out.len(), 1);
    assert_eq!(program.losses().times_unreadable, 0);
    assert!(out[0].get("@time_unreadable").is_none(), "{:?}", out[0]);
}

/// An event with no usable time is placed at the latest time read of its
/// type, and moves no type's clock or watermark. In this replay, the
/// `.within()` and the time window around it hold, and the event after it
/// is on time, where its arrival time made that one late.
#[test]
fn an_unreadable_time_moves_no_clock() {
    let mut program = compile(
        "
event A:
    k: str

stream Guard = A
    .watermark(out_of_order: 0s)
    .allowed_lateness(0s)
    .where(k == \"none\")

stream Pair = A as first -> A as second
    .within(1h)
    .emit(a: first.k, b: second.k)

stream Count = A
    .window(1m)
    .aggregate(n: count())
    .emit(n: n)
",
    );
    let mut out = outputs(&mut program, "A", &at(1, r#""k": "x""#));
    let unreadable = outputs(&mut program, "A", r#"{"k": "u", "timestamp": "yesterday"}"#);
    out.extend(unreadable.iter().cloned());
    out.extend(outputs(&mut program, "A", &at(3, r#""k": "z""#)));
    out.extend(
        program
            .end_of_input()
            .unwrap()
            .iter()
            .map(|e| (e.stream.clone(), e.to_json())),
    );

    // Placed at 10:00:01, the latest time read.
    let (_, pair) = unreadable
        .iter()
        .find(|(stream, _)| stream == "Pair")
        .expect("x then u");
    assert_eq!(pair["timestamp"], "2026-11-29T10:00:01Z", "{pair}");
    assert_eq!(pair["@time_unreadable"], true, "{pair}");
    // z is on time, and the pattern takes it.
    assert!(
        out.iter().any(|(s, p)| s == "Pair" && p["b"] == "z"),
        "{out:?}"
    );
    assert!(
        out.iter().any(|(s, p)| s == "Count" && p["n"] == 3),
        "{out:?}"
    );
    let losses = program.losses();
    assert_eq!(losses.times_unreadable, 1);
    assert_eq!(losses.late_events, 0);
}

/// The outputs of one JSON event: the stream, the time the engine placed
/// it at, and the payload.
fn placed(
    program: &mut Program,
    event_type: &str,
    json: &str,
) -> Vec<(String, DateTime<Utc>, serde_json::Value)> {
    program
        .feed_json(event_type, json.as_bytes())
        .unwrap()
        .into_iter()
        .map(|emit| (emit.stream.clone(), emit.event.timestamp, emit.to_json()))
        .collect()
}

/// The time `stream`'s output was placed at.
fn time_in(out: &[(String, DateTime<Utc>, serde_json::Value)], stream: &str) -> DateTime<Utc> {
    out.iter()
        .find(|(s, ..)| s == stream)
        .map(|(_, at, _)| *at)
        .unwrap_or_else(|| panic!("no {stream} in {out:?}"))
}

/// `second` past 10:00:00 on 2026-11-29.
fn time(second: u32) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(ms(second)).unwrap()
}

/// An event at `hour`:00:00 on 2026-11-29.
fn at_hour(hour: u32, body: &str) -> String {
    format!(r#"{{"@timestamp": "2026-11-29T{hour:02}:00:00Z", {body}}}"#)
}

/// An event whose time field holds no usable time.
fn no_time(k: &str) -> String {
    format!(r#"{{"k": "{k}", "timestamp": "yesterday"}}"#)
}

/// Two event types, each passed on by a stream of its own.
const A_AND_B: &str = "
event A:
    k: str

event B:
    k: str

stream S = A
    .emit(k: k, t: timestamp)

stream T = B
    .emit(k: k)
";

/// Before any time has been read, an event with no usable time keeps its
/// arrival time, and it starts no clock: the engine's times start at the
/// first usable one. Started at the arrival, a clock stayed there through a
/// replay, whose events are older, and the next event with no usable time
/// went to the present too.
#[test]
fn a_leading_unreadable_time_starts_no_clock() {
    let before = Utc::now();

    // Of its own type: u goes at x's time.
    let mut program = compile(A_AND_B);
    let lead = placed(&mut program, "A", &no_time("lead"));
    assert!(time_in(&lead, "S") >= before, "{lead:?}");
    let (_, _, s) = &lead[0];
    assert!(s.get("t").is_none(), "{s}");
    assert_eq!(s["@time_unreadable"], true, "{s}");
    placed(&mut program, "A", &at(1, r#""k": "x""#));
    let u = placed(&mut program, "A", &no_time("u"));
    assert_eq!(time_in(&u, "S"), time(1), "{u:?}");

    // Of a type with no time yet: u goes at the latest time read, y's.
    let mut program = compile(A_AND_B);
    placed(&mut program, "A", &no_time("lead"));
    placed(&mut program, "B", &at(1, r#""k": "y""#));
    let u = placed(&mut program, "A", &no_time("u"));
    assert_eq!(time_in(&u, "S"), time(1), "{u:?}");
    assert_eq!(program.losses().times_unreadable, 2);
}

/// Nor does it start a sequence's own clock. Its watermark went to the
/// arrival with the first event, and every run of the replay behind it
/// expired before its next event: after the lead's pair, no pair came.
#[test]
fn a_leading_unreadable_time_expires_no_run() {
    let pairs = "
event A:
    k: str

stream Pair = A as first -> A as second
    .within(1h)
    .emit(a: first.k, b: second.k)
";
    let mut program = compile(pairs);
    let mut out = placed(&mut program, "A", &no_time("lead"));
    out.extend(placed(&mut program, "A", &at(1, r#""k": "x""#)));
    out.extend(placed(&mut program, "A", &no_time("u")));
    out.extend(placed(&mut program, "A", &at(3, r#""k": "z""#)));
    let pairs: Vec<(&str, &str)> = out
        .iter()
        .filter(|(stream, ..)| stream == "Pair")
        .map(|(_, _, p)| (p["a"].as_str().unwrap(), p["b"].as_str().unwrap()))
        .collect();
    assert_eq!(pairs, [("lead", "x"), ("x", "u"), ("u", "z")], "{out:?}");
}

/// An event with no usable time goes at the latest time read of its own
/// type before the latest of any, as windows and the watermark go by type.
/// At A's later time, an event of B moved B's watermark past the B events
/// still to come, and one was dropped; it closed B's window early, which
/// gave two results for one minute.
#[test]
fn an_unreadable_time_takes_its_own_types_time() {
    let behind_a_watermark = "
event A:
    k: str

event B:
    k: str

stream G = B
    .watermark(out_of_order: 0s)
    .allowed_lateness(0s)
    .emit(k: k)

stream SA = A
    .emit(k: k)
";
    let mut program = compile(behind_a_watermark);
    let mut out = placed(&mut program, "B", &at(0, r#""k": "b1""#));
    out.extend(placed(&mut program, "A", &at_hour(12, r#""k": "a""#)));
    out.extend(placed(&mut program, "B", &no_time("bu")));
    out.extend(placed(&mut program, "B", &at(30, r#""k": "b2""#)));
    let g: Vec<(String, DateTime<Utc>)> = out
        .iter()
        .filter(|(stream, ..)| stream == "G")
        .map(|(_, at, p)| (p["k"].as_str().unwrap().to_string(), *at))
        .collect();
    assert_eq!(
        g,
        vec![
            ("b1".to_string(), time(0)),
            ("bu".to_string(), time(0)),
            ("b2".to_string(), time(30)),
        ]
    );
    assert_eq!(program.losses().late_events, 0);

    let in_a_window = "
event A:
    k: str

event B:
    k: str

stream WB = B
    .window(1m)
    .aggregate(n: count())
    .emit(n: n)

stream SA = A
    .emit(k: k)
";
    let mut program = compile(in_a_window);
    let mut out = placed(&mut program, "B", &at(0, r#""k": "b1""#));
    out.extend(placed(&mut program, "A", &at_hour(12, r#""k": "a""#)));
    out.extend(placed(&mut program, "B", &no_time("bu")));
    out.extend(placed(&mut program, "B", &at(30, r#""k": "b2""#)));
    for emit in program.end_of_input().unwrap() {
        out.push((emit.stream.clone(), emit.event.timestamp, emit.to_json()));
    }
    let counts: Vec<&serde_json::Value> = out
        .iter()
        .filter(|(stream, ..)| stream == "WB")
        .map(|(_, _, p)| &p["n"])
        .collect();
    assert_eq!(counts, vec![3], "{out:?}");
    assert_eq!(program.losses().late_events, 0);
}

/// The time of its type is the latest one read, not the last: after b2,
/// late and dropped, an event with no usable time goes at b1's time and is
/// kept. At b2's it would be dropped too.
#[test]
fn an_unreadable_time_takes_the_latest_time_read_not_the_last() {
    let behind_a_watermark = "
event B:
    k: str

stream G = B
    .watermark(out_of_order: 0s)
    .allowed_lateness(0s)
    .emit(k: k)
";
    let mut program = compile(behind_a_watermark);
    let mut out = placed(&mut program, "B", &at(30, r#""k": "b1""#));
    out.extend(placed(&mut program, "B", &at(25, r#""k": "b2""#)));
    out.extend(placed(&mut program, "B", &no_time("u")));
    let g: Vec<(&str, DateTime<Utc>)> = out
        .iter()
        .map(|(_, at, p)| (p["k"].as_str().unwrap(), *at))
        .collect();
    assert_eq!(g, vec![("b1", time(30)), ("u", time(30))], "{out:?}");
    assert_eq!(program.losses().late_events, 1);
}

/// Only the event types the program reads give it a time: an event of a
/// type it does not read, stamped hours ahead, would otherwise set where an
/// event with no usable time and no time of its own type goes.
#[test]
fn a_type_the_program_does_not_read_gives_no_time() {
    let mut program = compile(A_AND_B);
    placed(&mut program, "B", &at(1, r#""k": "b""#));
    assert!(placed(&mut program, "H", &at_hour(23, r#""k": "h""#)).is_empty());
    let u = placed(&mut program, "A", &no_time("u"));
    assert_eq!(time_in(&u, "S"), time(1), "{u:?}");
}

/// An event with no usable time starts no clock or watermark of its type.
/// Placed at its arrival before any time was read, it started its type's
/// watermark at the present, and every event of the replay read after it
/// was dropped as late. It started its type's clock there too, which closed
/// the window of each event read after it as soon as that event came,
/// though the event with no usable time never reached the window.
#[test]
fn an_unreadable_time_starts_no_clock_of_its_type() {
    let watermark = "
event B:
    k: str

stream G = B
    .watermark(out_of_order: 0s)
    .allowed_lateness(0s)
    .emit(k: k)
";
    let mut program = compile(watermark);
    let mut out = placed(&mut program, "B", &no_time("lead"));
    out.extend(placed(&mut program, "B", &at(0, r#""k": "b1""#)));
    out.extend(placed(&mut program, "B", &at(30, r#""k": "b2""#)));
    let read: Vec<(&str, DateTime<Utc>)> = out
        .iter()
        .filter(|(_, _, p)| p["k"] != "lead")
        .map(|(_, at, p)| (p["k"].as_str().unwrap(), *at))
        .collect();
    assert_eq!(read, vec![("b1", time(0)), ("b2", time(30))], "{out:?}");
    assert_eq!(program.losses().late_events, 0);

    let clock = "
event B:
    k: str

stream WB = B
    .where(k != \"u\")
    .window(1m)
    .aggregate(n: count())
    .emit(n: n)
";
    let mut program = compile(clock);
    let mut out = placed(&mut program, "B", &no_time("u"));
    out.extend(placed(&mut program, "B", &at(30, r#""k": "x""#)));
    out.extend(placed(&mut program, "B", &at(40, r#""k": "y""#)));
    for emit in program.end_of_input().unwrap() {
        out.push((emit.stream.clone(), emit.event.timestamp, emit.to_json()));
    }
    let counts: Vec<&serde_json::Value> = out.iter().map(|(_, _, p)| &p["n"]).collect();
    assert_eq!(counts, vec![2], "{out:?}");
    assert_eq!(program.losses().late_events, 0);
}

/// A program of [`A_AND_B`] with a heartbeat, whose timer the host fires.
fn with_a_beat() -> Program {
    let vpl = format!(
        "{A_AND_B}
event C:
    k: str

stream U = C
    .emit(k: k)

stream Beat = timer(10s)
    .emit(kind: \"beat\")
"
    );
    Program::compile_with(&vpl, &CompileOptions::new().timer_clock(TimerClock::Host))
        .unwrap_or_else(|e| panic!("{e}"))
}

/// The host's clock, a day after the replay: the heartbeat fires at
/// 02:00:10 on 2026-11-30.
fn host_clock(program: &mut Program) {
    let wall = DateTime::parse_from_rfc3339("2026-11-30T02:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let beat_at = wall + chrono::Duration::seconds(10);
    program.fire_due(wall).unwrap();
    let beat = program.fire_due(beat_at).unwrap();
    assert_eq!(beat.len(), 1, "{beat:?}");
    assert_eq!(beat[0].event.timestamp, beat_at);
}

/// A `timer()` fire is the host's, not the data's: it gives the program no
/// time, and a host clock a day ahead of a replay does not draw an event
/// with no usable time there.
#[test]
fn a_timer_gives_no_time() {
    let mut program = with_a_beat();
    host_clock(&mut program);
    placed(&mut program, "A", &at(1, r#""k": "x""#));
    let u = placed(&mut program, "B", &no_time("u"));
    assert_eq!(time_in(&u, "T"), time(1), "{u:?}");
}

/// A snapshot keeps where an event with no usable time goes: the latest
/// time read of each type, and of any. Restored, that time came from the
/// clocks of the types, the timers' among them, and an event with no usable
/// time went to the host's clock.
#[test]
fn a_snapshot_keeps_where_an_unreadable_time_goes() {
    let mut program = with_a_beat();
    host_clock(&mut program);
    placed(&mut program, "C", &at_hour(11, r#""k": "c""#));
    placed(&mut program, "A", &at(1, r#""k": "x""#));
    let snapshot = program.snapshot().unwrap();

    let mut restored = with_a_beat();
    restored.restore(&snapshot).unwrap();
    let a = placed(&mut restored, "A", &no_time("u"));
    assert_eq!(time_in(&a, "S"), time(1), "{a:?}");
    let b = placed(&mut restored, "B", &no_time("v"));
    assert_eq!(
        time_in(&b, "T").to_rfc3339(),
        "2026-11-29T11:00:00+00:00",
        "{b:?}"
    );
}

/// Restored into a program that has read further, a snapshot gives it back
/// the latest time read of each type, and of any, that the snapshot holds:
/// the program goes on as the one that wrote it.
#[test]
fn a_restore_gives_back_the_snapshots_latest_times() {
    let three = "
event A:
    k: str

event B:
    k: str

event C:
    k: str

stream S = A
    .emit(k: k)

stream T = B
    .emit(k: k)

stream U = C
    .emit(k: k)
";
    let mut earlier = compile(three);
    placed(&mut earlier, "A", &at(1, r#""k": "x""#));
    placed(&mut earlier, "B", &at(2, r#""k": "y""#));
    let snapshot = earlier.snapshot().unwrap();

    let mut program = compile(three);
    placed(&mut program, "A", &at_hour(12, r#""k": "a""#));
    program.restore(&snapshot).unwrap();
    // A: 10:00:01 in the snapshot, 12:00 here.
    let u = placed(&mut program, "A", &no_time("u"));
    assert_eq!(time_in(&u, "S"), time(1), "{u:?}");
    // No C read: the latest time of any type the snapshot holds, 10:00:02.
    let v = placed(&mut program, "C", &no_time("v"));
    assert_eq!(time_in(&v, "U"), time(2), "{v:?}");
}

/// `@time_unreadable: true` on an input event makes its time unreadable,
/// whatever its time fields hold: it is placed at its arrival, `timestamp`
/// has no value on it, it is counted, and its outputs carry the field. Any
/// other value of the field marks nothing, and an output drops it.
#[test]
fn the_reserved_field_on_input_makes_the_time_unreadable() {
    let vpl = "
connector Out = console()

event A:
    k: str

stream S = A
    .emit(k: k, t: timestamp)

stream P = A
    .where(k == \"x\")
    .to(Out)
";
    let mut program = compile(vpl);
    let body = r#"{"k": "x", "@timestamp": "2020-01-01T00:00:01Z", "@time_unreadable": true}"#;
    let out = outputs(&mut program, "A", body);
    assert_eq!(out.len(), 2, "{out:?}");
    for (stream, payload) in &out {
        assert!(payload.get("t").is_none(), "{stream}: {payload}");
        assert_eq!(payload["@time_unreadable"], true, "{stream}: {payload}");
        // At its arrival, not at the time its fields give.
        let placed = payload["timestamp"].as_str().unwrap();
        assert!(!placed.starts_with("2020"), "{stream}: {payload}");
    }
    assert_eq!(program.losses().times_unreadable, 1);

    for value in ["false", r#""true""#, "1", "null"] {
        let mut program = compile(vpl);
        let body = at(2, &format!(r#""k": "x", "@time_unreadable": {value}"#));
        let out = outputs(&mut program, "A", &body);
        assert_eq!(out.len(), 2, "{value}: {out:?}");
        for (stream, payload) in &out {
            assert!(
                payload.get("@time_unreadable").is_none(),
                "{value}, {stream}: {payload}"
            );
        }
        assert!(out.iter().any(|(_, p)| p["t"] == ms(2)), "{value}: {out:?}");
        assert_eq!(program.losses().times_unreadable, 0, "{value}");
    }
}

/// Engines that read each other's output keep the state: an output of one
/// Program without a usable time, fed to another, has none there either,
/// it counts there, and the second Program's output carries the field
/// again. An output with a usable time keeps that time.
#[test]
fn a_chained_program_keeps_an_unreadable_time() {
    let mut first = compile(
        "
event A:
    k: str

stream E = A
    .emit(k: k, t: timestamp)
",
    );
    let mut second = compile(
        "
event E:
    k: str

stream F = E
    .emit(k: k, t: timestamp)
",
    );
    let mut out = Vec::new();
    for body in [
        at(1, r#""k": "y""#),
        r#"{"k": "x", "timestamp": "yesterday"}"#.to_string(),
    ] {
        for (stream, payload) in outputs(&mut first, "A", &body) {
            assert_eq!(stream, "E", "{payload}");
            out.extend(outputs(&mut second, "E", &payload.to_string()));
        }
    }
    assert_eq!(out.len(), 2, "{out:?}");
    let (readable, unreadable) = (&out[0].1, &out[1].1);
    assert_eq!(unreadable["k"], "x", "{unreadable}");
    assert!(unreadable.get("t").is_none(), "{unreadable}");
    assert_eq!(unreadable["@time_unreadable"], true, "{unreadable}");
    assert_eq!(readable["k"], "y", "{readable}");
    assert_eq!(readable["t"], ms(1), "{readable}");
    assert!(readable.get("@time_unreadable").is_none(), "{readable}");
    assert_eq!(first.losses().times_unreadable, 1);
    assert_eq!(second.losses().times_unreadable, 1);
}

/// Every output of one JSON event, each checked to carry the reserved field
/// at its top level only, and only as `true`.
fn outputs(
    program: &mut Program,
    event_type: &str,
    json: &str,
) -> Vec<(String, serde_json::Value)> {
    let mut out = Vec::new();
    for emit in program.feed_json(event_type, json.as_bytes()).unwrap() {
        let payload = emit.to_json();
        let mut rest = payload.clone();
        if let Some(flag) = rest
            .as_object_mut()
            .and_then(|fields| fields.remove("@time_unreadable"))
        {
            assert_eq!(flag, true, "{payload}");
        }
        assert!(!rest.to_string().contains("@time_unreadable"), "{payload}");
        out.push((emit.stream.clone(), payload));
    }
    out
}

/// An event that takes its time from one without a usable time has none
/// either: the event of an `.emit()`, of a stream that passes events on, of
/// a sequence it completes. It counts once in `times_unreadable`, a
/// downstream read of `timestamp` counts in `filters_without_value`, and no
/// output carries the mark.
#[test]
fn an_event_derived_from_an_unreadable_time_has_none() {
    let unreadable = |k: &str| format!(r#"{{"k": "{k}", "timestamp": "yesterday"}}"#);
    for upstream in [
        // An `.emit()`.
        "stream E = A\n    .emit(k: k)\n",
        // A stream that passes events on, to a sink.
        "stream E = A\n    .where(k == \"x\")\n    .to(Out)\n",
    ] {
        let mut program = compile(&format!(
            "
connector Out = console()

event A:
    k: str

{upstream}
stream F = E
    .where(timestamp > 0)
    .emit(k: k)

stream G = E
    .emit(k: k, t: timestamp)
"
        ));
        // E's event and G's; F's `.where()` has no time to judge.
        let out = outputs(&mut program, "A", &unreadable("x"));
        assert_eq!(out.len(), 2, "{upstream}: {out:?}");
        for (_, payload) in &out {
            assert_eq!(payload["k"], "x", "{upstream}: {payload}");
            assert!(payload.get("t").is_none(), "{upstream}: {payload}");
            assert_eq!(payload["@time_unreadable"], true, "{upstream}: {payload}");
        }
        let losses = program.losses();
        assert_eq!(losses.times_unreadable, 1, "{upstream}");
        assert_eq!(losses.filters_without_value, 1, "{upstream}");
    }

    // A sequence the event completes: the match event has no time.
    let mut program = compile(
        "
event A:
    k: str

event B:
    k: str

stream E = A as a -> B as b
    .emit(k: b.k, t: timestamp, d: match_duration_ms)

stream F = E
    .where(timestamp > 0)
    .emit(k: k)
",
    );
    assert!(outputs(&mut program, "A", &at(1, r#""k": "a""#)).is_empty());
    let out = outputs(&mut program, "B", &unreadable("b"));
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(out[0].1["k"], "b");
    assert!(out[0].1.get("t").is_none(), "{:?}", out[0].1);
    assert!(out[0].1.get("d").is_none(), "{:?}", out[0].1);
    assert_eq!(out[0].1["@time_unreadable"], true);
    let losses = program.losses();
    assert_eq!(losses.times_unreadable, 1);
    assert_eq!(losses.filters_without_value, 1);
}

/// A match lasts from the earliest time of its events to the latest, in
/// whatever order an `and` took them. An event with no usable time gives
/// none, wherever the engine placed it: between two others it changes
/// nothing, and as the first event the run took, or the last, it leaves the
/// match without a duration.
#[test]
fn a_match_lasts_between_the_usable_times_of_its_events() {
    let steps = "A as a -> B where k == a.k as b -> C where k == a.k as c";
    let both = "A as a -> (B where k == a.k as b and C where k == a.k as c)";
    let of = |second: u32| at(second, r#""k": "x""#);
    let other = |second: u32| at(second, r#""k": "y""#);
    let (none, ten) = (None, Some(10_000));
    for (pattern, events, lasts) in [
        (steps, [("A", of(0)), ("B", of(5)), ("C", of(10))], ten),
        (
            steps,
            [("A", of(0)), ("B", no_time("x")), ("C", of(10))],
            ten,
        ),
        (
            steps,
            [("A", of(0)), ("B", of(5)), ("C", no_time("x"))],
            none,
        ),
        (
            steps,
            [("A", no_time("x")), ("B", of(5)), ("C", of(10))],
            none,
        ),
        (both, [("A", of(0)), ("C", of(10)), ("B", of(5))], ten),
        (
            both,
            [("A", of(0)), ("B", no_time("x")), ("C", of(10))],
            ten,
        ),
        (
            both,
            [("A", of(0)), ("C", of(10)), ("B", no_time("x"))],
            none,
        ),
    ] {
        // Where an event of `B` with no usable time is placed.
        for read_before in [3, 50] {
            let mut program = compile(&format!(
                "
event A:
    k: str

event B:
    k: str

event C:
    k: str

pattern P = {pattern} within 100s

stream S = P
    .emit(ms: match_duration_ms, rate: match_rate)
"
            ));
            let mut input = vec![("B", other(read_before))];
            input.extend(events.clone());
            let out = run(&mut program, "S", &input);
            assert_eq!(out.len(), 1, "{pattern}, {events:?}: {out:?}");
            let ms = out[0].get("ms").and_then(|ms| ms.as_i64());
            assert_eq!(ms, lasts, "{pattern}, {events:?}: {out:?}");
            assert_eq!(out[0].get("rate").is_some(), lasts.is_some(), "{out:?}");
        }
    }
}

/// An event with no usable time goes at the latest time read of an input
/// event of its type, whatever the program does with the type: a pattern
/// that waits for one a stream makes of it, by the times of those, moves
/// nothing.
#[test]
fn a_step_on_a_made_type_moves_no_unreadable_time() {
    let seen = "
stream T = A
    .window(2)
    .select(k: k)

stream Seen = T
    .emit(k: k)
";
    let step = "
stream Pair = Z as z -> T as t
    .within(1000s)
    .emit(k: t.k)
";
    for vpl in [seen.to_string(), format!("{seen}{step}")] {
        for (raw, goes) in [(true, 10), (false, 500)] {
            let mut program = compile(&vpl);
            let mut input = vec![("Z", at(0, r#""k": "z""#))];
            if raw {
                input.push(("T", at(10, r#""k": "raw""#)));
            }
            input.push(("A", at(400, r#""k": "a""#)));
            input.push(("A", at(500, r#""k": "b""#)));
            assert_eq!(run(&mut program, "Seen", &input).len(), input.len() - 1);
            let out = placed(&mut program, "T", &no_time("t"));
            assert_eq!(time_in(&out, "Seen"), time(goes), "a raw T: {raw}{vpl}");
        }
    }
}

/// The events a `.process()` function emits take the time of the event it
/// ran for, and its state: none usable when that event had none.
#[test]
fn a_process_emit_inherits_an_unreadable_time() {
    let vpl = "
event A:
    k: str

event Out:
    k: str

fn relay(k: str):
    emit Out(k: k)

stream P = A
    .process(relay(k))

stream PT = Out
    .emit(k: k, t: timestamp)
";
    let pt = |out: Vec<(String, serde_json::Value)>| -> Vec<serde_json::Value> {
        out.into_iter()
            .filter(|(stream, _)| stream == "PT")
            .map(|(_, payload)| payload)
            .collect()
    };
    let mut program = compile(vpl);
    let out = pt(outputs(
        &mut program,
        "A",
        r#"{"k": "date", "timestamp": "2026-11-29"}"#,
    ));
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(out[0]["k"], "date");
    assert!(out[0].get("t").is_none(), "{}", out[0]);
    assert_eq!(out[0]["@time_unreadable"], true, "{}", out[0]);
    let out = pt(outputs(&mut program, "A", &at(1, r#""k": "ok""#)));
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(out[0]["t"], ms(1), "{}", out[0]);
    assert!(out[0].get("@time_unreadable").is_none(), "{}", out[0]);
    assert_eq!(program.losses().times_unreadable, 1);
}

/// `.increasing(timestamp)` in a named pattern compares each event's time
/// with the closure's last event, as `.increasing(v)` compares `v`.
#[test]
fn increasing_timestamp_in_a_pattern_compares_event_times() {
    let vpl = "
event A:
    k: str
    v: int

event Stop:
    k: str

pattern P = all A.increasing(timestamp) as r -> Stop as s within 1m

pattern Q = all A.increasing(v) as r -> Stop as s within 1m

stream IncT = P
    .emit(n: count(r))

stream IncV = Q
    .emit(n: count(r))
";
    let events = [
        ("A", at(1, r#""k": "a", "v": 1"#)),
        ("A", at(2, r#""k": "b", "v": 2"#)),
        ("A", at(3, r#""k": "c", "v": 3"#)),
        ("Stop", at(4, r#""k": "s""#)),
    ];
    let counts = |stream: &str| -> Vec<i64> {
        let mut program = compile(vpl);
        let out = run(&mut program, stream, &events);
        out.iter().filter_map(|o| o["n"].as_i64()).collect()
    };
    let (by_time, by_v) = (counts("IncT"), counts("IncV"));
    assert_eq!(by_time.iter().max(), Some(&3), "{by_time:?}");
    assert_eq!(by_time, by_v);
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
    assert_eq!(out[0]["doubled"], serde_json::json!([2.0, 4.0, 6.0]));
    assert_eq!(program.losses().filters_without_value, 2);
}
