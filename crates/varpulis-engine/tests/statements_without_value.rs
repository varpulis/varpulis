//! A statement of a function body that decides on a value it lacks counts
//! once, each time, in `statements_without_value`, and does what it does on
//! such a value:
//!
//! - an `if` or `elif` condition that does not hold for want of a value, as
//!   a `.where()` reads it: the next branch runs;
//! - a `while` condition the same way: the loop stops;
//! - a `for` over a range whose bound has no value as an integer, or over a
//!   value that is not a list, a map or an integer: no pass runs;
//! - a `:=` whose value has none: the variable keeps its value;
//! - a `var`, a `let` or a `const` whose value has none: the name keeps what
//!   it held, or reads the event's field of that name.
//!
//! Through `Program`. Each test reads the counter by its name through
//! `LossCounters::iter`, the kinds of loss a host reports. An argument
//! without a value reaches a function as `null`, and each "no value" here is
//! a field the event does not carry, a division by zero or the square root
//! of a number below zero.

use varpulis_engine::{LossCounters, Program};

fn compile(vpl: &str) -> Program {
    Program::check(vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
    Program::compile(vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"))
}

/// `vpl` fed one event of type `X` per JSON object in `events`: the fields
/// of each emit (without `event_type` and `timestamp`), and the losses.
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

/// The statements without a value `losses` counts, as `LossCounters::iter`
/// gives them: `None` when it gives no such kind.
fn statements(losses: &LossCounters) -> Option<u64> {
    losses
        .iter()
        .find(|(kind, _)| *kind == "statements_without_value")
        .map(|(_, n)| n)
}

/// The value of `field` in each emit, `null` where the emit leaves it out.
fn column(
    emits: &[serde_json::Map<String, serde_json::Value>],
    field: &str,
) -> Vec<serde_json::Value> {
    emits
        .iter()
        .map(|fields| {
            fields
                .get(field)
                .cloned()
                .unwrap_or(serde_json::Value::Null)
        })
        .collect()
}

const X: &str = "event X:\n    k: int\n\n";

/// An `if` whose condition has no value takes the next branch: `t > 30.0`
/// on an event without `t` gives "normal", counted once. An `elif` counts
/// the same, once for each condition read without a value: neither `t` nor
/// `u` counts two, `u` alone one. A condition that holds counts nothing.
#[test]
fn an_if_or_elif_without_a_value_takes_the_next_branch_and_counts() {
    let vpl = format!(
        "fn label(t: float) -> str:\n    if t > 30.0:\n        return \"hot\"\n    return \"normal\"\n\n\
         fn level(t: float, u: float) -> str:\n    if t > 30.0:\n        return \"hot\"\n    \
         elif u > 30.0:\n        return \"humid\"\n    else:\n        return \"normal\"\n\n\
         {X}stream S = X\n    .emit(label: label(t), level: level(t, u))\n"
    );
    let (emits, losses) = run(
        &vpl,
        &[
            r#"{"k": 1}"#,
            r#"{"k": 2, "u": 40.0}"#,
            r#"{"k": 3, "t": 40.0}"#,
            r#"{"k": 4, "t": 20.0, "u": 20.0}"#,
        ],
    );
    assert_eq!(
        column(&emits, "label"),
        ["normal", "normal", "hot", "normal"]
    );
    assert_eq!(
        column(&emits, "level"),
        ["normal", "humid", "hot", "normal"]
    );
    // label: 1 + 1; level: 2 + 1.
    assert_eq!(statements(&losses), Some(5), "{losses:?}");
    assert_eq!(losses.values_left_out, 0, "{losses:?}");
}

/// An `if` reads its condition as a `.where()` does. `t > 30.0 and u > 30.0`
/// without `t` is false for want of a value: the `if` counts it in
/// `statements_without_value` as the `.where()` counts it in
/// `filters_without_value`. `t > 30.0 or u > 30.0` with `u` of 40 holds, and
/// counts in neither.
#[test]
fn an_if_counts_a_condition_as_a_where_counts_it() {
    let vpl = format!(
        "fn both(t: float, u: float) -> str:\n    if t > 30.0 and u > 30.0:\n        return \"both\"\n    \
         return \"not both\"\n\n\
         fn either(t: float, u: float) -> str:\n    if t > 30.0 or u > 30.0:\n        return \"either\"\n    \
         return \"neither\"\n\n\
         {X}stream S = X\n    .emit(both: both(t, u), either: either(t, u))\n\n\
         stream W = X\n    .where(t > 30.0 and u > 30.0)\n    .emit(k: k)\n\n\
         stream V = X\n    .where(t > 30.0 or u > 30.0)\n    .emit(k: k)\n"
    );
    let (emits, losses) = run(&vpl, &[r#"{"k": 1, "u": 40.0}"#]);
    // S's emit and V's, in either order; W drops the event.
    assert_eq!(emits.len(), 2, "{emits:?}");
    let s = emits
        .iter()
        .find(|fields| fields.contains_key("both"))
        .expect("S emits");
    assert_eq!(s["both"], "not both");
    assert_eq!(s["either"], "either");
    assert!(
        emits
            .iter()
            .any(|fields| fields.get("k") == Some(&1.into())),
        "{emits:?}"
    );
    assert_eq!(losses.filters_without_value, 1, "{losses:?}");
    assert_eq!(statements(&losses), Some(1), "{losses:?}");
}

/// A `while` whose condition has no value stops: `i < n` with no `n` gives
/// 0 passes, counted once. With `n` of 3 it runs three passes and counts
/// nothing.
#[test]
fn a_while_without_a_value_stops_and_counts_once() {
    let vpl = format!(
        "fn steps(n: int) -> int:\n    var i = 0\n    while i < n:\n        i := i + 1\n    return i\n\n\
         {X}stream S = X\n    .emit(steps: steps(n))\n"
    );
    let (emits, losses) = run(&vpl, &[r#"{"k": 1}"#, r#"{"k": 2, "n": 3}"#]);
    assert_eq!(column(&emits, "steps"), [0, 3]);
    assert_eq!(statements(&losses), Some(1), "{losses:?}");
}

/// A `for` that cannot run over its value runs no pass, counted once: a
/// range whose bound has no value (`0..sqrt(-1.0)`), no value at all
/// (`range(n)` with no `n`, a missing list), and a string. A range to 2.0,
/// a list of two and `range(3)` run their passes, and a range to 0.0,
/// `range(0)` and an empty list run none: they count nothing.
#[test]
fn a_for_that_cannot_run_over_its_value_runs_no_pass_and_counts_once() {
    let vpl = format!(
        "fn upto(n: float) -> int:\n    var c = 0\n    for i in 0..n:\n        c := c + 1\n    return c\n\n\
         fn ranged(n: int) -> int:\n    var c = 0\n    for i in range(n):\n        c := c + 1\n    return c\n\n\
         fn each(xs: list) -> int:\n    var c = 0\n    for x in xs:\n        c := c + 1\n    return c\n\n\
         {X}stream S = X\n    .emit(upto: upto(sqrt(v)), ranged: ranged(n), each: each(xs))\n"
    );
    let (emits, losses) = run(
        &vpl,
        &[
            r#"{"k": 1, "v": -1.0, "n": 3, "xs": [1, 2]}"#,
            r#"{"k": 2, "v": 4.0}"#,
            r#"{"k": 3, "v": 4.0, "n": 3, "xs": "ab"}"#,
            r#"{"k": 4, "v": 0.0, "n": 0, "xs": []}"#,
        ],
    );
    assert_eq!(column(&emits, "upto"), [0, 2, 2, 0]);
    assert_eq!(column(&emits, "ranged"), [3, 0, 3, 0]);
    assert_eq!(column(&emits, "each"), [2, 0, 0, 0]);
    // upto on the first event; ranged and each on the second; each on the
    // third; nothing on the fourth.
    assert_eq!(statements(&losses), Some(4), "{losses:?}");
}

/// A `:=` whose value has none keeps the variable's value: `c := x / 0.0`
/// keeps 1.5, counted once. A `:=` with a value counts nothing.
#[test]
fn an_assignment_without_a_value_keeps_the_variable_and_counts_once() {
    let vpl = format!(
        "fn kept(x: float) -> float:\n    var c = 1.5\n    c := x / 0.0\n    c := c * 2.0\n    return c\n\n\
         {X}stream S = X\n    .emit(r: kept(x))\n"
    );
    let (emits, losses) = run(&vpl, &[r#"{"k": 1, "x": 2.0}"#]);
    assert_eq!(column(&emits, "r"), [3.0]);
    assert_eq!(statements(&losses), Some(1), "{losses:?}");
}

/// A `var`, a `let` or a `const` whose value has none binds nothing, and
/// counts once. `var n = n / 0` keeps the parameter `n`; `var a = n / 0`,
/// with no `a` bound, reads the event's field `a`, and so do `let` and
/// `const`; `var y = x * 2` on the string of the second pass keeps the 2 of
/// the first, which the sum then adds again. A `var` in a lambda's block
/// counts the same, once for each element.
#[test]
fn a_declaration_without_a_value_binds_nothing_and_counts_once() {
    let vpl = format!(
        "fn shadow(n: int) -> int:\n    var n = n / 0\n    return n\n\n\
         fn from_event(n: int) -> int:\n    var a = n / 0\n    return a\n\n\
         fn by_let(n: int) -> int:\n    let a = n / 0\n    return a\n\n\
         fn by_const(n: int) -> int:\n    const a = n / 0\n    return a\n\n\
         fn per_pass(xs: list) -> int:\n    var total = 0\n    for x in xs:\n        var y = x * 2\n        \
         total := total + y\n    return total\n\n\
         {X}stream S = X\n    .emit(shadow: shadow(b), from_event: from_event(b), by_let: by_let(b), \
         by_const: by_const(b), per_pass: per_pass(xs), block: [1, 2].map(x => {{ var a = x / 0\n a }}))\n"
    );
    let (emits, losses) = run(&vpl, &[r#"{"k": 1, "a": 42, "b": 7, "xs": [1, "x", 3]}"#]);
    assert_eq!(column(&emits, "shadow"), [7]);
    assert_eq!(column(&emits, "from_event"), [42]);
    assert_eq!(column(&emits, "by_let"), [42]);
    assert_eq!(column(&emits, "by_const"), [42]);
    assert_eq!(column(&emits, "per_pass"), [10]);
    assert_eq!(column(&emits, "block"), [serde_json::json!([42, 42])]);
    // One for each function, two for the block.
    assert_eq!(statements(&losses), Some(7), "{losses:?}");
}

/// A loop that decides on a missing value at each of its three passes
/// counts three: `level > i` with no `level`. With a `level` of 1.5 it runs
/// its passes, takes two, and counts nothing.
#[test]
fn a_loop_that_decides_without_a_value_at_each_pass_counts_each() {
    let vpl = format!(
        "fn over(level: float) -> int:\n    var c = 0\n    for i in 0..3:\n        if level > i:\n            \
         c := c + 1\n    return c\n\n\
         {X}stream S = X\n    .emit(over: over(level))\n"
    );
    let (emits, losses) = run(&vpl, &[r#"{"k": 1}"#, r#"{"k": 2, "level": 1.5}"#]);
    assert_eq!(column(&emits, "over"), [0, 2]);
    assert_eq!(statements(&losses), Some(3), "{losses:?}");
}

/// A function called from a `.where()` and from a sequence step's
/// condition counts where it is called. `big(v)` on an event without `v`
/// counts once and gives false: the `.where()` drops the X with a value
/// false, which is not `filters_without_value`. The step reads `big(v)` for
/// each run waiting there: the Y without `v` counts once for each of the
/// two runs, and the Y with a `v` of 20 matches both.
#[test]
fn a_function_called_from_a_where_and_a_step_counts_each_call() {
    let vpl = "event X:\n    k: int\n\nevent Y:\n    k: int\n\n\
               fn big(v: float) -> bool:\n    if v > 10.0:\n        return true\n    return false\n\n\
               stream W = X\n    .where(big(v))\n    .emit(k: k)\n\n\
               stream P = X as a\n    -> Y where big(v) as b\n    .within(1m)\n    \
               .emit(a: a.k, b: b.k)\n";
    let mut program = compile(vpl);
    let mut out = Vec::new();
    for (ty, json) in [
        ("X", r#"{"k": 1, "v": 20.0}"#),
        ("X", r#"{"k": 2}"#),
        ("Y", r#"{"k": 3}"#),
        ("Y", r#"{"k": 4, "v": 20.0}"#),
    ] {
        for emit in program.feed_json(ty, json.as_bytes()).unwrap() {
            out.push(emit.to_json().to_string());
        }
    }
    out.sort();
    assert_eq!(out.len(), 3, "{out:?}");
    assert!(out[0].contains(r#""a":1,"b":4"#), "{out:?}");
    assert!(out[1].contains(r#""a":2,"b":4"#), "{out:?}");
    assert!(out[2].contains(r#""event_type":"W""#), "{out:?}");
    let losses = program.losses();
    assert_eq!(losses.filters_without_value, 0, "{losses:?}");
    // The X without `v` at the `.where()`, the Y without `v` for each run.
    assert_eq!(statements(&losses), Some(3), "{losses:?}");
}

/// A function that calls a function counts the statements of both: each
/// call of `inner` keeps its `c`, and `outer` keeps its `d`.
#[test]
fn a_nested_call_counts_the_statements_of_each_function() {
    let vpl = format!(
        "fn inner(n: int) -> int:\n    var c = 1\n    c := n / 0\n    return c\n\n\
         fn outer(n: int) -> int:\n    var d = inner(n) + inner(n)\n    d := n / 0\n    return d\n\n\
         {X}stream S = X\n    .emit(r: outer(k))\n"
    );
    let (emits, losses) = run(&vpl, &[r#"{"k": 1}"#]);
    assert_eq!(column(&emits, "r"), [2]);
    assert_eq!(statements(&losses), Some(3), "{losses:?}");
}

/// A `.process()` function, an aggregate and an `.emit()` each count what
/// the function they call decides without a value, in their stream.
#[test]
fn a_function_called_from_a_process_an_aggregate_and_an_emit_counts() {
    let vpl = format!(
        "fn kept(k: int) -> int:\n    var c = 1\n    c := k / 0\n    return c\n\n\
         fn pr(k: int):\n    var c = 1\n    c := k / 0\n    emit Out(n: c)\n\n\
         {X}stream P = X\n    .process(pr(k))\n\n\
         stream A = X\n    .window(2)\n    .aggregate(n: sum(kept(k)))\n    .emit(n: n)\n\n\
         stream E = X\n    .emit(n: kept(k))\n"
    );
    let (emits, losses) = run(&vpl, &[r#"{"k": 1}"#, r#"{"k": 2}"#]);
    // Two `Out` of 1, two `E` of 1, and the window's sum of 2.0.
    let mut ns = column(&emits, "n")
        .into_iter()
        .map(|n| n.as_f64().unwrap())
        .collect::<Vec<_>>();
    ns.sort_by(f64::total_cmp);
    assert_eq!(ns, [1.0, 1.0, 1.0, 1.0, 2.0], "{emits:?}");
    // Two events at each of the three streams.
    assert_eq!(statements(&losses), Some(6), "{losses:?}");
}

/// `for i in 0..n` with an `n` of 1e300, a float past the 64-bit integers,
/// runs no pass and counts once. This test runs at the head and at main
/// only, both of which bound each evaluation.
#[test]
fn a_for_over_a_range_past_the_integers_runs_no_pass_and_counts_once() {
    let vpl = format!(
        "fn upto(n: float) -> int:\n    var c = 0\n    for i in 0..n:\n        c := c + 1\n    return c\n\n\
         {X}stream S = X\n    .emit(upto: upto(n))\n"
    );
    let (emits, losses) = run(&vpl, &[r#"{"k": 1, "n": 1e300}"#]);
    assert_eq!(column(&emits, "upto"), [0]);
    assert_eq!(statements(&losses), Some(1), "{losses:?}");
}

/// A statement that runs as the program loads counts nowhere: no stream's
/// operator ran it. `f(null)`, called as the program loads to give the
/// top-level `v` its value, runs an `if` whose condition has none.
#[test]
fn a_statement_the_load_runs_counts_nowhere() {
    let vpl = format!(
        "fn f(n: int) -> int:\n    if n > 0:\n        return 1\n    return 2\n\n\
         var v = f(null)\n\n{X}stream S = X\n    .emit(k: k)\n"
    );
    let (emits, losses) = run(&vpl, &[r#"{"k": 1}"#]);
    assert_eq!(column(&emits, "k"), [1]);
    assert_eq!(statements(&losses), Some(0), "{losses:?}");
}

/// A statement with a value counts nothing: a function whose loop and
/// conditions all have values.
#[test]
fn statements_with_values_count_nothing() {
    let vpl = format!(
        "fn score(xs: list, limit: float) -> int:\n    var c = 0\n    var i = 0\n    \
         while i < len(xs):\n        if xs[i] > limit:\n            c := c + 2\n        \
         elif xs[i] == limit:\n            c := c + 1\n        i := i + 1\n    \
         for x in xs:\n        let y = x * 2.0\n        c := c + 0\n    return c\n\n\
         {X}stream S = X\n    .emit(s: score(xs, limit))\n"
    );
    let (emits, losses) = run(&vpl, &[r#"{"k": 1, "xs": [1.0, 2.0, 3.0], "limit": 2.0}"#]);
    assert_eq!(column(&emits, "s"), [3]);
    assert_eq!(statements(&losses), Some(0), "{losses:?}");
    assert_eq!(losses, LossCounters::default(), "{losses:?}");
}
