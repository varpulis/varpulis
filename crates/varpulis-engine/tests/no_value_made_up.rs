//! An operation has a value or none, and none is counted where the value
//! would have gone: a `.where()` drops its event (`filters_without_value`),
//! an `.emit()` leaves its field out (`values_left_out`), a window leaves
//! its aggregate out (`values_left_out`).
//!
//! - A float that is not finite has no value: arithmetic, built-ins and
//!   aggregates past the floats or not a number, and text that reads as
//!   one. A float literal past the floats is refused at load.
//! - A float is an integer when it is finite and within the integers,
//!   truncated toward zero: a slice bound, a range bound and a loop's.
//! - A slice follows the rule of Python slices; an index, `get` and `set`
//!   count a position below 0 from the end, and have no value outside the
//!   list.
//! - A map literal leaves out a key whose value has none, and counts it.

use std::fmt::Write;

use varpulis_engine::{LossCounters, Program, Value};

fn compile(vpl: &str) -> Program {
    Program::check(vpl).unwrap_or_else(|e| panic!("{e}"));
    Program::compile(vpl).unwrap_or_else(|e| panic!("{e}"))
}

/// `vpl` fed one event of type `X` per JSON object in `events`: the fields
/// of each emit (without `event_type` and `timestamp`) and the losses.
fn run(
    vpl: &str,
    events: &[&str],
) -> (
    Vec<serde_json::Map<String, serde_json::Value>>,
    LossCounters,
) {
    let mut program = compile(vpl);
    let mut out = Vec::new();
    for json in events {
        for emit in program.feed_json("X", json.as_bytes()).unwrap() {
            let serde_json::Value::Object(mut fields) = emit.to_json() else {
                panic!("an emit is an object");
            };
            fields.remove("event_type");
            fields.remove("timestamp");
            out.push(fields);
        }
    }
    (out, program.losses())
}

/// The fields of the one emit `vpl` makes of `event`, and the losses.
fn one(vpl: &str, event: &str) -> (serde_json::Map<String, serde_json::Value>, LossCounters) {
    let (mut emits, losses) = run(vpl, &[event]);
    assert_eq!(emits.len(), 1, "{emits:?}");
    (emits.remove(0), losses)
}

/// The names of `fields`, sorted.
fn names(fields: &serde_json::Map<String, serde_json::Value>) -> Vec<&str> {
    let mut names: Vec<&str> = fields.keys().map(String::as_str).collect();
    names.sort_unstable();
    names
}

const X: &str = "event X:\n    k: int\n\n";

// ---------------------------------------------------------------------------
// Floats that are not finite
// ---------------------------------------------------------------------------

/// For x = 1e200 and y = 2.0, each of `x * x`, `-x * x`, `x / (1.0 / x)`,
/// `y ** 4294967297` is past the floats and `(y - 3.0) ** 0.5` is not a
/// number: the `.emit()` leaves each out and counts it, a `.where()` that
/// reads one drops the event and counts it, and a window's `sum(x * x)`
/// leaves that event out and counts it.
#[test]
fn arithmetic_past_the_floats_has_no_value_where_it_goes() {
    let event = r#"{"x": 1e200, "y": 2.0}"#;
    let (fields, losses) = one(
        &format!(
            "{X}stream S = X\n    .emit(ok: x * 2.0, a: x * x, b: -x * x, c: x / (1.0 / x), \
             d: y ** 4294967297, e: (y - 3.0) ** 0.5)\n"
        ),
        event,
    );
    assert_eq!(names(&fields), ["ok"]);
    assert_eq!(fields["ok"], serde_json::json!(2e200));
    assert_eq!(losses.values_left_out, 5);

    let (emits, losses) = run(
        &format!("{X}stream S = X\n    .where(x * x > 1.0)\n    .emit(k: 1)\n"),
        &[event],
    );
    assert!(emits.is_empty(), "{emits:?}");
    assert_eq!(losses.filters_without_value, 1);

    let (emits, losses) = run(
        &format!(
            "{X}stream S = X\n    .window(2)\n    .aggregate(s: sum(x * x), n: count())\n    \
             .emit(s: s, n: n)\n"
        ),
        &[r#"{"x": 1e200}"#, r#"{"x": 3.0}"#],
    );
    assert_eq!(emits.len(), 1, "{emits:?}");
    assert_eq!(emits[0]["s"], serde_json::json!(9.0));
    assert_eq!(emits[0]["n"], serde_json::json!(2));
    assert_eq!(losses.values_left_out, 1);
}

/// For x = 1.0: `sqrt(x - 2.0)` is not a number, `log(x - x)` and
/// `log10(x - x)` are an infinity, `exp(x * 1000.0)` and
/// `pow(x * 10.0, 400.0)` are past the floats, and so are `sum`, `avg`,
/// `variance` and `.sum()` of [1e308, 1e308]. `to_float` of "inf", "NaN"
/// and "1e400" reads a float that is not finite. Each has no value, in an
/// `.emit()`, in a `.where()` and in a window's aggregate.
#[test]
fn a_built_in_past_the_floats_has_no_value() {
    let event = r#"{"x": 1.0, "ys": [1e308, 1e308], "t1": "inf", "t2": "NaN", "t3": "1e400"}"#;
    let (fields, losses) = one(
        &format!(
            "{X}stream S = X\n    .emit(ok: sqrt(x * 4.0), sqrt: sqrt(x - 2.0), log: log(x - x), \
             log10: log10(x - x), exp: exp(x * 1000.0), pow: pow(x * 10.0, 400.0), sum: sum(ys), \
             avg: avg(ys), variance: variance(ys), method: ys.sum(), inf: to_float(t1), \
             nan: to_float(t2), big: to_float(t3))\n"
        ),
        event,
    );
    assert_eq!(names(&fields), ["ok"]);
    assert_eq!(fields["ok"], serde_json::json!(2.0));
    assert_eq!(losses.values_left_out, 12);

    let (emits, losses) = run(
        &format!(
            "{X}stream S = X\n    .where(sqrt(x - 2.0) < 1.0)\n    .emit(k: 1)\n\n\
             stream T = X\n    .where(to_float(t1) > 1.0)\n    .emit(k: 2)\n"
        ),
        &[event],
    );
    assert!(emits.is_empty(), "{emits:?}");
    assert_eq!(losses.filters_without_value, 2);

    let (emits, losses) = run(
        &format!(
            "{X}stream S = X\n    .window(2)\n    \
             .aggregate(r: sum(sqrt(v)), f: sum(to_float(t)))\n    .emit(r: r, f: f)\n"
        ),
        &[r#"{"v": -1.0, "t": "inf"}"#, r#"{"v": 4.0, "t": "2.5"}"#],
    );
    assert_eq!(emits.len(), 1, "{emits:?}");
    assert_eq!(emits[0]["r"], serde_json::json!(2.0));
    assert_eq!(emits[0]["f"], serde_json::json!(2.5));
    assert_eq!(losses.values_left_out, 2);
}

/// A window of two readings of 1e308: `sum`, `avg` and `max(x) * 10.0` are
/// past the floats, and so is the `stddev` of 1e200 and -1e200. Each is
/// left out of the window's result and counted once; `max` and `count`
/// stay. The `.emit()` reads only what the window gave, and a `.where()`
/// that reads a sum left out drops the window's result and counts it.
#[test]
fn a_window_aggregate_past_the_floats_is_left_out_and_counted() {
    let (emits, losses) = run(
        &format!(
            "{X}stream S = X\n    .window(2)\n    \
             .aggregate(s: sum(x), a: avg(x), m: max(x), big: max(x) * 10.0, n: count())\n    \
             .emit(m: m, n: n, s_left_out: s is null, a_left_out: a is null, big_left_out: big is null)\n"
        ),
        &[r#"{"x": 1e308}"#, r#"{"x": 1e308}"#],
    );
    assert_eq!(emits.len(), 1, "{emits:?}");
    assert_eq!(emits[0]["m"], serde_json::json!(1e308));
    assert_eq!(emits[0]["n"], serde_json::json!(2));
    assert_eq!(emits[0]["s_left_out"], serde_json::json!(true));
    assert_eq!(emits[0]["a_left_out"], serde_json::json!(true));
    assert_eq!(emits[0]["big_left_out"], serde_json::json!(true));
    assert_eq!(losses.values_left_out, 3);

    let (emits, losses) = run(
        &format!(
            "{X}stream S = X\n    .window(2)\n    .aggregate(s: sum(x))\n    .where(s > 0.0)\n    \
             .emit(k: 1)\n"
        ),
        &[r#"{"x": 1e308}"#, r#"{"x": 1e308}"#],
    );
    assert!(emits.is_empty(), "{emits:?}");
    assert_eq!(losses.values_left_out, 1);
    assert_eq!(losses.filters_without_value, 1);

    let (emits, losses) = run(
        &format!(
            "{X}stream S = X\n    .window(2)\n    .aggregate(sd: stddev(x), n: count())\n    \
             .emit(n: n, sd_left_out: sd is null)\n"
        ),
        &[r#"{"x": 1e200}"#, r#"{"x": -1e200}"#],
    );
    assert_eq!(emits.len(), 1, "{emits:?}");
    assert_eq!(emits[0]["sd_left_out"], serde_json::json!(true));
    assert_eq!(losses.values_left_out, 1);
}

/// The aggregates of the events a closure took: `sum(b.v)` and `avg(b.v)`
/// of two 1e308 are past the floats, and so is `stddev(b.v)` of 1e200 and
/// -1e200. Each has no value: the `.emit()` leaves it out and counts it,
/// and a `.where()` that reads it drops the match and counts it.
#[test]
fn a_closure_aggregate_past_the_floats_has_no_value() {
    let vpl = "event A:\n    k: str\n\nevent B:\n    v: float\n\nevent C:\n    k: str\n\n\
               stream S = A as a -> all B as b -> C as c\n    .within(1m)\n    \
               .emit(n: count(b), s: sum(b.v), m: avg(b.v), sd: stddev(b.v))\n";
    let cases: [(&[f64], &[&str]); 2] =
        [(&[1e308, 1e308], &["s", "m"]), (&[1e200, -1e200], &["sd"])];
    for (values, left_out) in cases {
        let mut program = compile(vpl);
        program.feed_json("A", br#"{"k": "a"}"#).unwrap();
        for v in values {
            program
                .feed_json("B", format!(r#"{{"v": {v:e}}}"#).as_bytes())
                .unwrap();
        }
        let emits: Vec<serde_json::Value> = program
            .feed_json("C", br#"{"k": "c"}"#)
            .unwrap()
            .iter()
            .map(varpulis_engine::Emit::to_json)
            .collect();
        // The match of both B; a match of one keeps `s` and `m`.
        let both = emits
            .iter()
            .find(|e| e["n"] == 2)
            .unwrap_or_else(|| panic!("{emits:?}"));
        for name in ["n", "s", "m", "sd"] {
            assert_eq!(
                both.get(name).is_none(),
                left_out.contains(&name),
                "{values:?}: {both}"
            );
        }
        for one in emits.iter().filter(|e| e["n"] == 1) {
            assert!(one.get("s").is_some() && one.get("m").is_some(), "{one}");
        }
        assert_eq!(
            program.losses().values_left_out,
            left_out.len() as u64,
            "{emits:?}"
        );
    }

    let mut program = compile(&vpl.replace(
        "    .emit(n: count(b), s: sum(b.v), m: avg(b.v), sd: stddev(b.v))\n",
        "    .where(sum(b.v) > 0.0)\n    .emit(n: count(b))\n",
    ));
    program.feed_json("A", br#"{"k": "a"}"#).unwrap();
    for _ in 0..2 {
        program.feed_json("B", br#"{"v": 1e308}"#).unwrap();
    }
    let emits = program.feed_json("C", br#"{"k": "c"}"#).unwrap();
    assert!(emits.iter().all(|e| e.to_json()["n"] == 1), "{emits:?}");
    assert_eq!(program.losses().filters_without_value, 1);
}

/// A step's condition whose bound is past the floats has no value, and the
/// sequence counts each event it judges, with one run waiting and with ten:
/// from eight runs on, a predicate index files the runs by their bound, and
/// leaves out of it a run whose bound has no value.
#[test]
fn a_step_condition_past_the_floats_counts_with_few_runs_and_many() {
    let vpl = "event A:\n    limit: float\n\nevent B:\n    price: float\n\n\
               stream S = A as a -> B where price > a.limit * 1.0e300 as b\n    \
               .within(1m)\n    .emit(p: b.price)\n";
    for runs in [1, 10] {
        let mut program = compile(vpl);
        for _ in 0..runs {
            program.feed_json("A", br#"{"limit": 1e10}"#).unwrap();
        }
        for price in ["1.0", "2.0", "3.0"] {
            let emits = program
                .feed_json("B", format!(r#"{{"price": {price}}}"#).as_bytes())
                .unwrap();
            assert!(emits.is_empty(), "{runs} runs");
        }
        assert_eq!(program.losses().filters_without_value, 3, "{runs} runs");
    }
}

/// A float literal past the floats is refused where it is written: in an
/// expression, an operator's argument and a config value. `1e999` is no
/// float literal: one has a decimal point.
#[test]
fn a_float_literal_past_the_floats_is_refused_at_load() {
    for vpl in [
        format!("{X}stream S = X\n    .emit(r: 1.0e999)\n"),
        format!("{X}stream S = X\n    .window(1.0e999)\n    .aggregate(n: count())\n    .emit(n: n)\n"),
        format!("connector Feed = mqtt(host: \"localhost\", rate: 1.0e999)\n\n{X}stream S = X\n    .emit(k: k)\n"),
    ] {
        let err = Program::compile(&vpl).err().unwrap_or_else(|| panic!("loads: {vpl}"));
        assert!(err.to_string().contains("`1.0e999` is past the floats"), "{err}");
    }
    assert!(Program::compile(&format!("{X}stream S = X\n    .emit(r: 1e999)\n")).is_err());
    // The largest float loads.
    compile(&format!(
        "{X}stream S = X\n    .emit(r: 1.7976931348623157e308)\n"
    ));
}

/// An operation on two float literals with no value is refused at load
/// (E062), with why.
#[test]
fn a_float_operation_on_literals_past_the_floats_is_refused_at_load() {
    for (expr, why) in [
        ("1.0e200 * 1.0e200", "the result is past the floats"),
        (
            "(-8.0) ** 0.5",
            "a number below zero to a power that is not whole is not a number",
        ),
    ] {
        let vpl = format!("{X}stream S = X\n    .emit(r: {expr})\n");
        let err = Program::compile(&vpl)
            .err()
            .unwrap_or_else(|| panic!("loads: {expr}"));
        let err = err.to_string();
        assert!(
            err.contains("has no value") && err.contains(why),
            "{expr}: {err}"
        );
    }
}

// ---------------------------------------------------------------------------
// Floats as integers
// ---------------------------------------------------------------------------

/// A bound of a slice or of a range is an integer, or a float that is
/// finite and within the integers, truncated toward zero. 9.3e18 and
/// -9.3e18 are past the integers, `a / z` for a = z = 0.0 has no value, and
/// a string is no bound: each slice, index and range has no value, and the
/// `.emit()` counts it.
#[test]
fn a_bound_that_is_not_an_integer_has_no_value() {
    let event = r#"{"xs": [1, 2, 3], "big": 9.3e18, "small": -9.3e18, "a": 0.0, "z": 0.0, "f": 2.9, "s": "abc"}"#;
    let (fields, losses) = one(
        &format!(
            "{X}stream S = X\n    .emit(truncated: xs[0:f], range: 0..f, upto: xs[0:big], \
             from: xs[small:], index: xs[big], none: xs[a / z : 2], text: xs[s:], r_big: 0..small, \
             r_none: 0..(a / z))\n"
        ),
        event,
    );
    assert_eq!(names(&fields), ["range", "truncated"]);
    assert_eq!(fields["truncated"], serde_json::json!([1, 2]));
    assert_eq!(fields["range"], serde_json::json!([0, 1]));
    assert_eq!(losses.values_left_out, 7);
}

/// A `for` over a range whose bound has no value runs no pass, as an `if`
/// statement takes its `else`: `sqrt(v)` for v = -1.0, `v / 0.0`, and
/// -9.3e18, past the integers. A bound of 2.9 runs two passes.
#[test]
fn a_for_over_a_range_whose_bound_has_no_value_runs_no_pass() {
    let vpl = format!(
        "fn from_root(v: float) -> int:\n    var c = 0\n    for i in sqrt(v)..3:\n        c := c + 1\n    return c\n\n\
         fn to_quotient(v: float) -> int:\n    var c = 0\n    for i in 0..(v / 0.0):\n        c := c + 1\n    return c\n\n\
         fn to(v: float) -> int:\n    var c = 0\n    for i in 0..v:\n        c := c + 1\n    return c\n\n\
         {X}stream S = X\n    .emit(root: from_root(m), quotient: to_quotient(m), small: to(small), \
         truncated: to(f))\n"
    );
    let (fields, losses) = one(&vpl, r#"{"m": -1.0, "small": -9.3e18, "f": 2.9}"#);
    assert_eq!(fields["root"], serde_json::json!(0));
    assert_eq!(fields["quotient"], serde_json::json!(0));
    assert_eq!(fields["small"], serde_json::json!(0));
    assert_eq!(fields["truncated"], serde_json::json!(2));
    assert_eq!(losses.values_left_out, 0);
}

/// `:=` with an expression that has no value keeps the variable's value.
#[test]
fn an_assignment_without_a_value_keeps_the_variable() {
    let vpl = format!(
        "fn kept(x: float) -> float:\n    var c = 1.5\n    c := x * x\n    return c\n\n\
         {X}stream S = X\n    .emit(r: kept(x))\n"
    );
    let (fields, losses) = one(&vpl, r#"{"x": 1e200}"#);
    assert_eq!(fields["r"], serde_json::json!(1.5));
    assert_eq!(losses.values_left_out, 0);
}

// ---------------------------------------------------------------------------
// Slices and positions
// ---------------------------------------------------------------------------

/// Each expression on s = "abcde", xs = [1, 2, 3, 4, 5] and u = "héllo",
/// with what Python gives for it, as JSON; `None` where Python raises an
/// `IndexError`, and the expression has no value.
const PYTHON: &[(&str, Option<&str>)] = &[
    ("s[:-1]", Some("\"abcd\"")),
    ("s[-2:]", Some("\"de\"")),
    ("s[-7:]", Some("\"abcde\"")),
    ("s[:-7]", Some("\"\"")),
    ("s[1:-1]", Some("\"bcd\"")),
    ("s[-3:-1]", Some("\"cd\"")),
    ("s[3:1]", Some("\"\"")),
    ("s[2:2]", Some("\"\"")),
    ("s[5:]", Some("\"\"")),
    ("s[7:]", Some("\"\"")),
    ("s[:7]", Some("\"abcde\"")),
    ("s[-1:-3]", Some("\"\"")),
    ("s[0:]", Some("\"abcde\"")),
    ("s[-5:-4]", Some("\"a\"")),
    ("s[-6:2]", Some("\"ab\"")),
    ("s[4:9]", Some("\"e\"")),
    ("xs[:-1]", Some("[1, 2, 3, 4]")),
    ("xs[-2:]", Some("[4, 5]")),
    ("xs[-7:]", Some("[1, 2, 3, 4, 5]")),
    ("xs[:-7]", Some("[]")),
    ("xs[1:-1]", Some("[2, 3, 4]")),
    ("xs[-3:-1]", Some("[3, 4]")),
    ("xs[3:1]", Some("[]")),
    ("xs[2:2]", Some("[]")),
    ("xs[5:]", Some("[]")),
    ("xs[7:]", Some("[]")),
    ("xs[:7]", Some("[1, 2, 3, 4, 5]")),
    ("xs[-1:-3]", Some("[]")),
    ("xs[0:]", Some("[1, 2, 3, 4, 5]")),
    ("xs[-5:-4]", Some("[1]")),
    ("xs[-6:2]", Some("[1, 2]")),
    ("xs[4:9]", Some("[5]")),
    ("u[1:3]", Some("\"él\"")),
    ("u[-2:]", Some("\"lo\"")),
    ("set(xs, 0, 9)", Some("[9, 2, 3, 4, 5]")),
    ("set(xs, 4, 9)", Some("[1, 2, 3, 4, 9]")),
    ("set(xs, -1, 9)", Some("[1, 2, 3, 4, 9]")),
    ("set(xs, -5, 9)", Some("[9, 2, 3, 4, 5]")),
    ("set(xs, 5, 9)", None),
    ("set(xs, -6, 9)", None),
    ("get(xs, 0)", Some("1")),
    ("get(xs, 4)", Some("5")),
    ("get(xs, -1)", Some("5")),
    ("get(xs, -5)", Some("1")),
    ("get(xs, 5)", None),
    ("get(xs, -6)", None),
    ("xs[0]", Some("1")),
    ("xs[4]", Some("5")),
    ("xs[-1]", Some("5")),
    ("xs[-5]", Some("1")),
    ("xs[5]", None),
    ("xs[-6]", None),
    ("s[0]", Some("\"a\"")),
    ("s[4]", Some("\"e\"")),
    ("s[-1]", Some("\"e\"")),
    ("s[-5]", Some("\"a\"")),
    ("s[5]", None),
    ("s[-6]", None),
];

#[test]
fn slices_and_positions_give_what_python_gives() {
    let fields: Vec<String> = PYTHON
        .iter()
        .enumerate()
        .map(|(i, (expr, _))| format!("f{i}: {expr}"))
        .collect();
    let vpl = format!("{X}stream S = X\n    .emit({})\n", fields.join(", "));
    let (got, losses) = one(
        &vpl,
        r#"{"s": "abcde", "xs": [1, 2, 3, 4, 5], "u": "héllo"}"#,
    );
    for (i, (expr, python)) in PYTHON.iter().enumerate() {
        let expected = python.map(|json| serde_json::from_str::<serde_json::Value>(json).unwrap());
        assert_eq!(got.get(&format!("f{i}")), expected.as_ref(), "{expr}");
    }
    let none = PYTHON.iter().filter(|(_, python)| python.is_none()).count();
    assert_eq!(losses.values_left_out, none as u64);
}

/// `"abc"[:-1]` is "ab", and a `.where()` reads it as such.
#[test]
fn a_slice_below_zero_counts_from_the_end_in_a_where() {
    let (emits, losses) = run(
        &format!("{X}stream S = X\n    .where(s[:-1] == \"ab\")\n    .emit(k: 1)\n"),
        &[r#"{"s": "abc"}"#],
    );
    assert_eq!(emits.len(), 1);
    assert_eq!(losses.filters_without_value, 0);
}

// ---------------------------------------------------------------------------
// Map literals
// ---------------------------------------------------------------------------

/// `{"a": missing, "b": 1}` is `{"b": 1}`: the key without a value is left
/// out, and counted once.
#[test]
fn a_map_literal_leaves_out_a_key_without_a_value_and_counts_it() {
    let (fields, losses) = one(
        &format!("{X}stream S = X\n    .emit(m: {{\"a\": missing, \"b\": 1}})\n"),
        r#"{"k": 1}"#,
    );
    assert_eq!(fields["m"], serde_json::json!({"b": 1}));
    assert_eq!(losses.values_left_out, 1);
}

// ---------------------------------------------------------------------------
// Text decoders
// ---------------------------------------------------------------------------

/// An `.evt` value that reads as a float past the floats or not a number is
/// read as its text, a string, as the CSV converter reads it. Where it is
/// used, it is a string: a `.where()` that compares it with a number drops
/// the event and counts it, an `.emit()` field that computes with it is
/// left out and counted, and a window's `sum` leaves it out and counts it.
#[test]
fn a_number_read_as_text_has_no_value_where_it_is_used() {
    const WORDS: [&str; 7] = ["inf", "-inf", "nan", "NaN", "Infinity", "1e400", "-1e400"];
    let mut lines = String::new();
    for word in WORDS {
        writeln!(lines, "X {{ v: {word} }}").unwrap();
    }
    let events = varpulis_runtime::event_file::EventFileParser::parse(&lines).unwrap();
    assert_eq!(events.len(), WORDS.len());
    for (timed, word) in events.iter().zip(WORDS) {
        assert_eq!(
            timed.event.get("v"),
            Some(&Value::Str(word.into())),
            "{word}"
        );
    }

    let mut filter = compile(&format!(
        "{X}stream S = X\n    .where(v > 1.0)\n    .emit(k: 1)\n"
    ));
    let mut arithmetic = compile(&format!("{X}stream S = X\n    .emit(k: 1, r: v * 2.0)\n"));
    for timed in &events {
        assert!(filter.feed(timed.event.clone()).unwrap().is_empty());
        let emits = arithmetic.feed(timed.event.clone()).unwrap();
        assert_eq!(emits.len(), 1);
        assert!(
            emits[0].to_json().get("r").is_none(),
            "{}",
            emits[0].to_json()
        );
    }
    assert_eq!(filter.losses().filters_without_value, WORDS.len() as u64);
    assert_eq!(arithmetic.losses().values_left_out, WORDS.len() as u64);

    let mut sum = compile(&format!(
        "{X}stream S = X\n    .window(2)\n    .aggregate(s: sum(v))\n    .emit(s: s)\n"
    ));
    let pair = varpulis_runtime::event_file::EventFileParser::parse("X { v: inf }\nX { v: 2.5 }\n")
        .unwrap();
    let mut emits = Vec::new();
    for timed in pair {
        emits.extend(
            sum.feed(timed.event)
                .unwrap()
                .iter()
                .map(|e| e.to_json()["s"].clone()),
        );
    }
    assert_eq!(emits, [serde_json::json!(2.5)]);
    assert_eq!(sum.losses().values_left_out, 1);
}
