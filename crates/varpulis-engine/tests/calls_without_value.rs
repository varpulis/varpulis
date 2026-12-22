//! A call that has no value whatever the events is refused at load, and the
//! nearest one that has a value gives it.
//!
//! A `.where()` drops the events its condition has no value for, and an
//! `.emit()` leaves out a field without one: a rule with such a call loads,
//! checks and never fires. Each table below holds programs that are refused,
//! with the code, the place and what the message says to write, then the
//! programs that work, run, with what they give.

use serde_json::{json, Value};
use varpulis_engine::Program;

/// Events of a second each, `(type, fields)`.
type Events<'a> = &'a [(&'a str, &'a str)];

/// One event of each type a sequence of the tables takes, two of `B`.
const EVENTS: Events<'_> = &[
    (
        "A",
        r#""k": "a", "v": 5.0, "w": 2.0, "xs": [1, 2, 3], "s": "abc""#,
    ),
    ("B", r#""k": "a", "v": 7.0, "xs": [4, 5]"#),
    ("B", r#""k": "a", "v": 9.0, "xs": [6]"#),
    ("C", r#""k": "a", "v": 1.0, "ys": [1, 1]"#),
    ("D", r#""k": "a", "v": 1.0"#),
];

/// The error of a program that does not load, as `line:column: error[code]
/// message` and `hint: ...`.
fn refused(program: &str) -> String {
    match Program::compile(program) {
        Ok(_) => panic!("loaded:\n{program}"),
        Err(e) => e.to_string(),
    }
}

/// What the stream `S` of `program` gives for `events`, then at the end of
/// the input: the fields of each result.
fn results(program: &str, events: Events<'_>) -> Vec<Value> {
    let mut loaded = Program::compile(program).unwrap_or_else(|e| panic!("{program}\n{e}"));
    let mut emits = Vec::new();
    for (second, (event_type, fields)) in events.iter().enumerate() {
        let json = format!(r#"{{"@timestamp": "2026-12-22T10:00:0{second}Z", {fields}}}"#);
        emits.extend(loaded.feed_json(event_type, json.as_bytes()).unwrap());
    }
    emits.extend(loaded.end_of_input().unwrap());
    let fields = |emit: &varpulis_engine::Emit| {
        let mut json = emit.to_json();
        let map = json.as_object_mut().unwrap();
        map.remove("event_type");
        map.remove("timestamp");
        json
    };
    emits
        .iter()
        .filter(|e| e.stream == "S")
        .map(fields)
        .collect()
}

/// `program` is refused with `code` at `place`, and its message and hint say
/// each of `says`.
fn check_refused(program: &str, place: &str, code: &str, says: &[&str]) {
    let error = refused(program);
    let at = format!("{place}: error[{code}] ");
    assert!(error.contains(&at), "{at}\n{program}\n{error}");
    for text in says {
        assert!(error.contains(text), "{text}\n{program}\n{error}");
    }
    // One mistake, said once.
    let line = error
        .lines()
        .find(|line| line.contains(&at))
        .unwrap()
        .to_string();
    let times = error.lines().filter(|l| *l == line).count();
    assert_eq!(times, 1, "{program}\n{error}");
}

/// The value `x` of the last result of `program`.
fn check_gives(program: &str, value: &Value) {
    let out = results(program, EVENTS);
    let last = out.last().unwrap_or_else(|| panic!("nothing:\n{program}"));
    assert_eq!(&last["x"], value, "{program}\n{out:?}");
}

/// The declarations of the four types. A program that declares one declares
/// each it reads.
const DECLARED: &str = "\
event A:
    v: float
    xs: [int]
event B:
    v: float
    xs: [int]
event C:
    v: float
    ys: [int]
event D:
    v: float
";

const TWICE: &str = "fn twice(x: float) -> float:\n    return x * 2\n";

/// `x: call` on each `A`.
fn on_a(call: &str) -> String {
    format!("{TWICE}stream S = A\n    .emit(x: {call})\n")
}

/// `x: call` on the match of `A -> all B -> C`.
fn on_a_match(call: &str) -> String {
    format!(
        "stream S = A as a -> all B as b -> C as c\n    .within(1m)\n    .longest()\n    \
         .emit(x: {call})\n"
    )
}

/// `x: call` over a window of the five events, whose `v` are 5, 7, 9, 1, 1.
fn in_an_aggregate(call: &str) -> String {
    format!(
        "{TWICE}stream All = merge(A, B, C, D)\nstream S = All\n    .window(5)\n    \
         .aggregate(x: {call})\n    .emit(x: x)\n"
    )
}

// ---------------------------------------------------------------------------
// Functions and methods the engine does not know (E050)
// ---------------------------------------------------------------------------

/// Each place an expression is evaluated: the program with `{}` for the
/// function, the place its error has, and what the stream gives when it
/// calls a function of the program.
#[test]
fn an_unknown_function_is_refused_where_it_is_written() {
    let pattern = "A as a -> all B as b -> C as c";
    let places: Vec<(String, &str, Value)> = vec![
        ("stream S = A\n    .where({}(v) == 10)\n    .emit(x: v)\n".into(), "4:5", json!(5.0)),
        ("stream S = A\n    .select(y: {}(v))\n    .emit(x: y)\n".into(), "4:5", json!(10.0)),
        ("stream S = A\n    .window(1)\n    .aggregate(y: sum(v))\n    .having({}(y) == 10)\n    .emit(x: y)\n".into(), "6:5", json!(5.0)),
        ("stream S = A\n    .window(1)\n    .aggregate(x: sum({}(v)))\n    .emit(x: x)\n".into(), "5:5", json!(10.0)),
        ("stream S = A\n    .window(1)\n    .aggregate(x: count(distinct({}(v))))\n    .emit(x: x)\n".into(), "5:5", json!(1)),
        ("stream S = A\n    .window(1)\n    .aggregate(x: max({}(v)) - min(v))\n    .emit(x: x)\n".into(), "5:5", json!(5.0)),
        ("stream S = A\n    .emit(x: {}(v))\n".into(), "4:5", json!(10.0)),
        ("stream S = A\n    .emit(x: xs.map(e => {}(e)).sum())\n".into(), "4:5", json!(12.0)),
        ("stream S = A\n    .emit(x: { \"a\": [{}(v)] })\n".into(), "4:5", json!({"a": [10.0]})),
        ("stream S = A where {}(v) == 10 as a\n    .emit(x: a.v)\n".into(), "3:1", json!(5.0)),
        ("stream S = A as a -> C where {}(a.v) == 10 as c\n    .within(1m)\n    .emit(x: a.v)\n".into(), "3:19", json!(5.0)),
        ("stream S = A as a\n    .where({}(v) == 10)\n    -> C as c\n    .within(1m)\n    .emit(x: a.v)\n".into(), "4:5", json!(5.0)),
        (format!("stream S = {pattern}\n    .within(1m)\n    .longest()\n    .not(D where {{}}(v) == 9)\n    .emit(x: count(b))\n"), "6:5", json!(2)),
        ("stream S = sequence(a: A, c: C where {}(v) == 2)\n    .within(1m)\n    .emit(x: a.v)\n".into(), "3:1", json!(5.0)),
        ("stream S = merge(stream L = A.where({}(v) == 10), stream R = C)\n    .emit(x: v)\n".into(), "3:1", json!(1.0)),
        ("pattern P = A where {}(v) == 10 as a -> C as c within 1m\nstream S = P\n    .emit(x: a.v)\n".into(), "3:1", json!(5.0)),
        ("fn four(x: float) -> float:\n    let y = {}(x)\n    return y * 2\nstream S = A\n    .emit(x: four(v))\n".into(), "4:5", json!(20.0)),
        ("fn sign(x: float) -> float:\n    if {}(x) > 1:\n        return 1.0\n    return 0.0\nstream S = A\n    .emit(x: sign(v))\n".into(), "4:5", json!(1.0)),
        ("fn note(x: float):\n    emit Note(x: {}(x))\nstream N = A\n    .process(note(v))\nstream S = Note\n    .emit(x: x)\n".into(), "4:5", json!(10.0)),
    ];
    for (program, place, value) in &places {
        let program = format!("{TWICE}{program}");
        let typo = program.replacen("{}", "twise", 1);
        check_refused(
            &typo,
            place,
            "E050",
            &["unknown function 'twise'", "did you mean 'twice'?"],
        );
        check_gives(&program.replacen("{}", "twice", 1), value);
    }
}

#[test]
fn a_method_is_a_built_in_or_takes_a_lambda() {
    for (call, says) in [
        (
            "s.uppr()",
            ["unknown method '.uppr()'", "did you mean '.upper()'?"],
        ),
        (
            "s.to_upper().len()",
            ["unknown method '.to_upper()'", "hint: "],
        ),
        (
            "v.twice()",
            [
                "unknown method '.twice()': `twice` is a function of the program",
                "call it by its name: `twice(v)`",
            ],
        ),
        (
            "map(xs, e => e + 1)",
            [
                "unknown function 'map'",
                "it is a method of a list: `xs.map(x => ...)`",
            ],
        ),
        (
            "xs?.sum()",
            ["`xs?.sum()` calls no function", "write `xs.sum(...)`"],
        ),
        (
            "xs[0]()",
            ["`xs[0]()` calls no function", "a call is `f(x)`"],
        ),
    ] {
        check_refused(&on_a(call), "4:5", "E050", &says);
    }
    // A chain of calls is refused where it first calls no function.
    let chain = refused(&on_a("twice(v)()()()"));
    assert!(chain.contains("`twice(v)()` calls no function"), "{chain}");
    assert_eq!(chain.matches("error[").count(), 1, "{chain}");
    for (call, shown) in [
        ("xs.filter(v > 1)", "`xs.filter(v > 1)`"),
        ("xs.filter()", "`xs.filter()`"),
        ("xs.map(e => e, 2)", "`xs.map(..., 2)`"),
    ] {
        let says = [shown, "takes one lambda", "for each element of the list"];
        check_refused(&on_a(call), "4:5", "E051", &says);
    }
    check_gives(&on_a("s.upper()"), &json!("ABC"));
    check_gives(&on_a("s.upper().len()"), &json!(3));
    check_gives(&on_a("twice(v)"), &json!(10.0));
    check_gives(&on_a("xs.map(e => e + 1)"), &json!([2, 3, 4]));
    check_gives(&on_a("xs.filter(e => e > 1)"), &json!([2, 3]));
    check_gives(&on_a("xs.sum()"), &json!(6.0));

    // The bound of a sequence, written in the condition of its last step.
    let steps = "stream S = sequence(a: A, c: C where v == 1";
    check_refused(
        &format!("{steps} .within(1m))\n    .emit(x: a.v)\n"),
        "1:1",
        "E050",
        &[
            "unknown method '.within()'",
            "write `.within(...)` after the last step",
        ],
    );
    check_gives(
        &format!("{steps})\n    .within(1m)\n    .emit(x: a.v)\n"),
        &json!(5.0),
    );
}

// ---------------------------------------------------------------------------
// The arguments of a built-in (E051), a pattern that does not compile (E052)
// ---------------------------------------------------------------------------

#[test]
fn a_built_in_takes_the_arguments_it_reads() {
    for (call, says) in [
        (
            "round(v, 1, 2)",
            [
                "function 'round' expects 1 or 2 argument(s), but 3 provided",
                "write `round(x)` or `round(x, decimals)`",
            ],
        ),
        (
            "substring(s)",
            [
                "function 'substring' expects 2 or 3 argument(s), but 1 provided",
                "write `substring(s, start)` or `substring(s, start, end)`",
            ],
        ),
        (
            "s.replace(\"a\")",
            [
                "function 'replace' expects 3 argument(s), the value before the dot among them, \
                 but 2 provided",
                "write `replace(s, old, new)`",
            ],
        ),
        (
            "sum(xs, 1)",
            [
                "function 'sum' expects 1 argument(s), but 2 provided",
                "write `sum(list)`",
            ],
        ),
        (
            "coalesce(q, default: 3)",
            [
                "takes its arguments in order, and does not read the name `default:`",
                "write `coalesce(a, b, ...)`",
            ],
        ),
        (
            "twice(v, v)",
            [
                "function 'twice' expects 1 argument(s), but 2 provided",
                "function declared here",
            ],
        ),
    ] {
        check_refused(&on_a(call), "4:5", "E051", &says);
    }
    check_gives(&on_a("round(v / 3, 1)"), &json!(1.7));
    check_gives(&on_a("substring(s, 1)"), &json!("bc"));
    check_gives(&on_a("s.replace(\"a\", \"x\")"), &json!("xbc"));
    check_gives(&on_a("sum(xs)"), &json!(6.0));
    check_gives(&on_a("coalesce(q, 3)"), &json!(3));
}

#[test]
fn a_regular_expression_is_compiled_wherever_it_is_written() {
    for (program, place) in [
        (on_a("xs.map(e => regex_match(s, '(?=a)'))"), "4:5"),
        (on_a("s.regex_match('(?=a)')"), "4:5"),
        (on_a("if regex_match(s, '(?=a)') then 1 else 2"), "4:5"),
        (on_a("coalesce(regex_match(s, '(?=a)'), false)"), "4:5"),
        (
            in_an_aggregate("max(to_int(regex_match(s, '(?=a)')))"),
            "6:5",
        ),
        (
            "fn hit(s: str) -> bool:\n    return regex_match(s, '(?=a)')\n".to_string(),
            "2:5",
        ),
    ] {
        check_refused(
            &program,
            place,
            "E052",
            &["regex_match pattern does not compile: look-around"],
        );
    }
    check_gives(&on_a("s.regex_match('^a')"), &json!(true));
}

// ---------------------------------------------------------------------------
// An aggregate function outside an `.aggregate()` (E053)
// ---------------------------------------------------------------------------

#[test]
fn an_aggregate_is_computed_in_the_aggregate_of_a_window() {
    let window = "stream S = A\n    .window(1)\n    .aggregate(y: sum(v))\n";
    let named = ".aggregate(";
    for (program, place, says) in [
        (
            format!("{window}    .having(count() > 0)\n    .emit(x: y)\n"),
            "4:5",
            [
                "`count()` has no value here: outside an `.aggregate()`, `count` takes a list, \
                 or a step's alias after a sequence",
                "name it in the `.aggregate()` of a window and read the name: \
                 `.aggregate(n: count()).having(n > 2)`",
            ],
        ),
        (
            format!("{window}    .having(stddev(v) >= 0)\n    .emit(x: y)\n"),
            "4:5",
            [
                "`stddev(v)` has no value here: outside an `.aggregate()`, `stddev` takes a \
                 field of a step's alias, after a sequence",
                "`.aggregate(x: stddev(v)).having(x > 2)`",
            ],
        ),
        (
            "stream S = A\n    .where(count_distinct(k) > 0)\n    .emit(x: v)\n".into(),
            "2:5",
            ["`count_distinct(k)` has no value here", "`.aggregate(n: count_distinct(k))"],
        ),
        (
            "stream S = A\n    .emit(x: count())\n".into(),
            "2:5",
            ["`count()` has no value here", named],
        ),
        (
            "stream S = A\n    .emit(x: percentile(v, 0.95))\n".into(),
            "2:5",
            ["`percentile(v, 0.95)` has no value here", named],
        ),
        (
            "stream S = A\n    .emit(x: count(distinct(k)))\n".into(),
            "2:5",
            ["`count(distinct(k))` has no value here", named],
        ),
        (
            "event A:\n    v: float\nstream S = A\n    .where(sum(v) > 0)\n    .emit(x: v)\n".into(),
            "4:5",
            ["`sum(v)` has no value here", "takes a list, and `v` is declared `float`"],
        ),
        (
            "event A:\n    v: float\nstream S = A as a\n    .where(max(a.v) > 0)\n    .emit(x: v)\n"
                .into(),
            "4:5",
            ["`max(a.v)` has no value here", "`a.v` is declared `float`"],
        ),
        (
            "stream S = A\n    .where(v > avg(v))\n    .emit(x: v)\n".into(),
            "2:5",
            ["`avg(v)` has no value here", "`v` is read as one value beside it"],
        ),
        (
            "stream S = A\n    .emit(x: sum(v * 2))\n".into(),
            "2:5",
            ["`sum(v * 2)` has no value here", "is no list"],
        ),
        (
            "stream S = A as a\n    .where(count(a) > 0)\n    .emit(x: v)\n".into(),
            "2:5",
            ["`count(a)` has no value: `a` stands for an event", named],
        ),
        (
            "stream S = A\n    .emit(x: v.stddev())\n".into(),
            "2:5",
            ["`v.stddev()` has no value: `stddev` is no method", "write `stddev("],
        ),
        (
            "fn total() -> int:\n    return count()\nstream S = A\n    .emit(x: total())\n".into(),
            "2:5",
            ["`count()` has no value here", named],
        ),
    ] {
        check_refused(&program, place, "E053", &says);
    }
    let named = |aggregate: &str, having: &str| {
        format!(
            "stream All = merge(A, B, C, D)\nstream S = All\n    .window(5)\n    \
             .aggregate(x: {aggregate})\n    .having({having})\n    .emit(x: x)\n"
        )
    };
    check_gives(&named("count()", "x > 0"), &json!(5));
    check_gives(
        &named("stddev(v)", "x > 3"),
        &json!(3.577_708_763_999_663_4),
    );
    check_gives(&named("count_distinct(k)", "x > 0"), &json!(1));
    check_gives(&named("percentile(v, 0.95)", "x > 0"), &json!(8.6));
    check_gives(&named("count(distinct(k))", "x > 0"), &json!(1));
    // Of a list an event carries, declared or not.
    for call in ["sum(xs)", "xs.sum()", "sum(a.xs)"] {
        let stream = format!("stream S = A as a\n    .where({call} > 0)\n    .emit(x: {call})\n");
        check_gives(&stream, &json!(6.0));
        let declared = format!("event A:\n    xs: [int]\n{stream}");
        check_gives(&declared, &json!(6.0));
    }
    check_gives(&on_a("count(xs)"), &json!(3));
    check_gives(&on_a("max(v, w)"), &json!(5.0));
    check_gives(&on_a("xs.filter(e => e > avg(xs)).len()"), &json!(1));
    check_gives(&on_a("xs.map(v => v * 2).sum()"), &json!(12.0));
}

/// The argument of an aggregate is an expression of each event of the
/// window: an aggregate in it takes a list the event carries.
#[test]
fn the_argument_of_an_aggregate_is_computed_on_each_event() {
    let combine = "combine aggregates outside their arguments, as in `max(x) - avg(x)`";
    for (call, says) in [
        (
            "max(v - avg(v))",
            [
                "`avg(v)` has no value here: the argument of an aggregate is computed on each \
                 event, where `avg` takes a list, and `v` is read as one value beside it",
                combine,
            ],
        ),
        ("sum(count())", ["`count()` has no value here", combine]),
        ("max(stddev(v))", ["`stddev(v)` has no value here", combine]),
        (
            "sum(avg(v * 2))",
            ["`avg(v * 2)` has no value here", combine],
        ),
    ] {
        check_refused(&in_an_aggregate(call), "6:5", "E053", &says);
    }
    check_refused(
        &in_an_aggregate("sum(distinct(v))"),
        "6:5",
        "E050",
        &[
            "unknown function 'distinct': it is read in `count(distinct(x))` only",
            "`count_distinct(x)`",
        ],
    );
    check_refused(
        &in_an_aggregate("1 + twice(v)"),
        "6:5",
        "E070",
        &["unknown aggregate function 'twice' in alias 'x'"],
    );
    check_gives(&in_an_aggregate("max(v) - avg(v)"), &json!(9.0 - 4.6));
    check_gives(&in_an_aggregate("count(distinct(v))"), &json!(4));
    check_gives(&in_an_aggregate("count_distinct(v)"), &json!(4));
    check_gives(&in_an_aggregate("sum(twice(v))"), &json!(46.0));
    check_gives(&in_an_aggregate("sum(max(v, 3))"), &json!(27.0));
    // Of a list each event carries.
    check_gives(&in_an_aggregate("sum(sum(xs))"), &json!(21.0));
    check_gives(&in_an_aggregate("max(count(xs))"), &json!(3.0));
}

// ---------------------------------------------------------------------------
// The events of a step, after the last step (E053)
// ---------------------------------------------------------------------------

#[test]
fn an_aggregate_of_a_step_takes_its_alias_or_a_field_of_it() {
    for (call, says) in [
        (
            "sum(b.v * 2)",
            [
                "`sum(b.v * 2)` has no value here",
                "for each of them, write `sum(collect(b).map(e => e.v * 2))`",
            ],
        ),
        (
            "count(b.v)",
            [
                "`count(b.v)` counts no event: `b.v` is a field of the last event `b` took",
                "`count(b)` counts the events `b` took",
            ],
        ),
        (
            "len(b)",
            [
                "`len(b)` has no value: `b` stands for an event, and `len` takes a list",
                "`count(b)` reads the events the step `b` took",
            ],
        ),
        (
            "b.count()",
            ["`b.count()` has no value", "`count(b)` reads the events"],
        ),
        (
            "b.map(e => e.v)",
            ["has no value", "`collect(b).map(...)` reads the events"],
        ),
        (
            "sort(b)",
            ["`sort(b)` has no value", "`collect(b.x)` reads the events"],
        ),
        (
            "stddev(b.v * 2)",
            [
                "`stddev(b.v * 2)` has no value here",
                "`collect(b).map(e => e.v * 2)` is the list",
            ],
        ),
        (
            "b.v.median()",
            [
                "`b.v.median()` has no value: `median` is no method",
                "write `median(b.v)`",
            ],
        ),
        (
            "stddev(b.timestamp)",
            [
                "`stddev(b.timestamp)` has no value: `stddev` reads a field of the events",
                "`min(b.timestamp)` and `max(b.timestamp)`",
            ],
        ),
        (
            "stddev(a.v)",
            [
                "`stddev(a.v)` has no value: the step `a` takes one event",
                "`a.v` reads the field of its event",
            ],
        ),
        (
            "count()",
            [
                "`count()` has no value here",
                "`count(b)` reads the events the step `b` took",
            ],
        ),
        (
            "median()",
            [
                "`median()` has no value here",
                "`median(b.x)` reads the events",
            ],
        ),
    ] {
        check_refused(&on_a_match(call), "4:5", "E053", &says);
    }
    for (call, says) in [
        (
            "percentile(b.v, 95)",
            "the quantile is a number from 0 to 1",
        ),
        (
            "percentile(b.v, a.v)",
            "the quantile is a number from 0 to 1",
        ),
        (
            "percentile(b.v, 1 - 0.5)",
            "the quantile is a number from 0 to 1",
        ),
        (
            "ema(b.v, 2.5)",
            "the period is a whole number of events above zero",
        ),
    ] {
        check_refused(&on_a_match(call), "4:5", "E081", &[says]);
    }
    for call in ["sum(b.v, 1)", "count(b, 1)", "median(b.v, 1)", "ema(b.v)"] {
        check_refused(&on_a_match(call), "4:5", "E051", &["argument(s), but"]);
    }
    for (call, value) in [
        ("sum(b.v)", json!(16.0)),
        ("sum(collect(b).map(e => e.v * 2))", json!(32.0)),
        ("count(b)", json!(2)),
        ("b.LEN", json!(2)),
        ("sum(collect(b.v))", json!(16.0)),
        ("collect(b).map(e => e.v)", json!([7.0, 9.0])),
        ("first(b).v", json!(7.0)),
        ("b[0].v", json!(7.0)),
        ("stddev(b.v)", json!(std::f64::consts::SQRT_2)),
        ("max(b.v, 100)", json!(100.0)),
        ("median(b.v)", json!(8.0)),
        ("percentile(b.v, 0.5)", json!(8.0)),
        ("percentile(b.v, 2 - 1)", json!(9.0)),
        ("max(b.timestamp) - min(b.timestamp)", json!(1000.0)),
        // A list the last event carries.
        ("sum(b.xs)", json!(6.0)),
        ("len(b.xs)", json!(1)),
        ("b.xs.count()", json!(1)),
        // Of a step that takes one event.
        ("sum(a.v)", json!(5.0)),
        ("count(a)", json!(1)),
        ("first(a).v", json!(5.0)),
        ("median(a.v)", json!(5.0)),
        ("sum(a.xs)", json!(6.0)),
    ] {
        check_gives(&on_a_match(call), &value);
    }
}

/// `count(b.xs)` is the length of the list the last event holds once `xs` is
/// declared one.
#[test]
fn a_declared_list_of_a_closure_is_counted() {
    let program = on_a_match("count(b.xs)");
    check_refused(&program, "4:5", "E053", &["`len(b.xs)`"]);
    check_gives(&format!("{DECLARED}{program}"), &json!(1));
}

/// What a match carries of a step's events follows it into the stream that
/// reads it by name; the values computed from them are the pattern's own.
#[test]
fn a_stream_of_matches_reads_what_they_carry() {
    let read = |own: &str, call: &str| {
        format!(
            "stream M = A as a -> all B as b -> C as c\n    .within(1m)\n    .longest()\n{own}\n\
             stream S = M\n    .emit(x: {call})\n"
        )
    };
    let says = "it is read in the stream of the sequence, before its `.aggregate()`";
    for (call, named) in [
        ("sum(b.v)", "name it there, `.select(x: sum(b.v))`"),
        ("stddev(b.v)", "name it there, `.select(x: stddev(b.v))`"),
        ("b[0].v", "name it there, `.select(x: b[0])`"),
        ("collect(b.v)", "name it there, `.select(x: collect(b.v))`"),
    ] {
        check_refused(&read("", call), "6:5", "E053", &[says, named]);
    }
    check_gives(&read("", "count(b)"), &json!(2));
    check_gives(&read("", "b.LEN"), &json!(2));
    check_gives(&read("", "first(b).v"), &json!(7.0));
    check_gives(&read("", "b.v"), &json!(9.0));
    // The pattern's stream reads it: the match carries it.
    check_gives(
        &read("    .where(sum(b.v) > 0 and stddev(b.v) > 0)", "sum(b.v)"),
        &json!(16.0),
    );
    check_gives(
        &read(
            "    .where(sum(b.v) > 0 and stddev(b.v) > 0)",
            "stddev(b.v)",
        ),
        &json!(std::f64::consts::SQRT_2),
    );
    check_gives(&read("    .select(total: sum(b.v))", "total"), &json!(16.0));
}

// ---------------------------------------------------------------------------
// The events of a step, in the condition of a step (E054)
// ---------------------------------------------------------------------------

/// The condition of a step in each of the forms it is written in, with its
/// place, after `all B as b`.
fn conditions(condition: &str) -> Vec<(String, &'static str, &'static str)> {
    let seq = "stream S = A as a -> all B as b -> ";
    let ends = "    .within(1m)\n    .longest()\n";
    vec![
        (
            format!("{seq}C where {condition} as c\n{ends}    .emit(x: a.v)\n"),
            "1:33",
            "the `where` of step 'C'",
        ),
        (
            format!(
                "{seq}C as c\n    .where({condition})\n    -> D as d\n{ends}    .emit(x: a.v)\n"
            ),
            "2:5",
            "the `.where()` after step 'C'",
        ),
        (
            format!("{seq}D as d\n{ends}    .not(C where {condition})\n    .emit(x: a.v)\n"),
            "4:5",
            "the `where` of `.not(C)`",
        ),
        (
            format!(
                "pattern P = A as a -> all B as b -> C where {condition} as c within 1m\n\
                 stream S = P\n    .longest()\n    .emit(x: a.v)\n"
            ),
            "1:1",
            "the `where` of step 'C'",
        ),
    ]
}

#[test]
fn a_step_does_not_read_the_events_of_another() {
    for (read, after) in [
        (
            "count(b)",
            "read `count(b)` in a `.where()` after the last step",
        ),
        ("b.LEN", "read `b.LEN` in a `.where()` after the last step"),
        (
            "first(b).v",
            "read `first(b)` in a `.where()` after the last step",
        ),
        ("b[0].v", "read `b[0]` in a `.where()` after the last step"),
        (
            "sum(b.v)",
            "read `sum(b.v)` in a `.where()` after the last step",
        ),
        (
            "max(b.v)",
            "read `max(b.v)` in a `.where()` after the last step",
        ),
        (
            "count(b.v)",
            "read `count(b)` in a `.where()` after the last step",
        ),
        (
            "stddev(b.v)",
            "read `stddev(b.v)` in a `.where()` after the last step",
        ),
        (
            "len(collect(b))",
            "read `collect(b)` in a `.where()` after the last step",
        ),
    ] {
        for (program, place, whose) in conditions(&format!("{read} > 0")) {
            check_refused(
                &program,
                place,
                "E054",
                &[whose, "which has no value there", after],
            );
        }
    }
    // Of a step that takes one event: its fields are read as they are.
    for read in ["count(a)", "first(a).v", "a[0].v", "stddev(a.v)"] {
        for (program, place, whose) in conditions(&format!("{read} > 0")) {
            check_refused(
                &program,
                place,
                "E054",
                &[
                    whose,
                    "`a` takes one event, whose fields a step reads as `a.x`",
                ],
            );
        }
    }
    // Read after the last step, they have a value.
    for read in ["count(b)", "b.LEN", "first(b).v", "b[0].v", "sum(b.v)"] {
        check_gives(
            &format!(
                "stream S = A as a -> all B as b -> C as c\n    .within(1m)\n    .longest()\n    \
                 .where({read} > 1)\n    .emit(x: a.v)\n"
            ),
            &json!(5.0),
        );
    }
}

/// A step reads the fields of the last event a closure took, a list it
/// declares included, and those of its own event.
#[test]
fn a_step_reads_the_last_event_of_a_closure() {
    for condition in [
        "b.v > 1",
        "b.timestamp > 0",
        "sum(b.xs) > 1",
        "count(b.xs) > 0",
        "len(b.xs) > 0",
        "max(a.v, 1) > 1",
        "sum(a.xs) > 1",
    ] {
        for (program, _, _) in conditions(condition) {
            if program.contains(".not(") {
                Program::compile(&format!("{DECLARED}{program}")).unwrap();
                continue;
            }
            check_gives(&format!("{DECLARED}{program}"), &json!(5.0));
        }
    }
    // Of its own event.
    let own = "stream S = A as a -> C where sum(ys) == 2 and count(ys) == 2 as c\n    \
               .within(1m)\n    .emit(x: a.v)\n";
    check_gives(own, &json!(5.0));
}
