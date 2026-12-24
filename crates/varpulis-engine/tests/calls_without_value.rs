//! A call that has no value whatever the events is refused at load, and the
//! nearest one that has a value gives it.
//!
//! A `.where()` drops the events its condition has no value for, and an
//! `.emit()` leaves out a field without one: a rule with such a call loads,
//! checks and never fires. Each table below holds programs that are refused,
//! with the code, the place and what the message says to write, then the
//! programs that work, run, with what they give.

mod common;

use common::{
    check_gives, check_refused, followed, refused, results, said_of, Events, DECLARED, EVENTS,
    TWICE,
};
use serde_json::{json, Value};
use varpulis_engine::Program;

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
        // Far from every name.
        (
            "random(v)",
            [
                "unknown function 'random'",
                "hint: check the function name or declare it with fn",
            ],
        ),
        (
            "now()",
            [
                "unknown function 'now'",
                "the time of the event is `timestamp`",
            ],
        ),
    ] {
        check_refused(&on_a(call), "4:5", "E050", &says);
    }
    check_refused(
        "fn show(x: float):\n    print(x)\nstream S = A\n    .process(show(v))\n",
        "2:5",
        "E050",
        &["unknown function 'print'", "with its operator `.print(x)`"],
    );
    // A chain of calls is refused where it first calls no function.
    let chain = refused(&on_a("twice(v)()()()"));
    assert!(chain.contains("`twice(v)()` calls no function"), "{chain}");
    assert_eq!(chain.matches("error[").count(), 1, "{chain}");
    for (call, shown) in [
        ("xs.filter(v > 1)", "`xs.filter(v > 1)`"),
        ("xs.filter()", "`xs.filter()`"),
        ("xs.map(e => e, 2)", "`xs.map(e => e, 2)`"),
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

    // The names that other languages give the functions, and the near ones.
    for (call, means, value) in [
        ("mean(xs)", "avg", json!(2.0)),
        ("average(xs)", "avg", json!(2.0)),
        ("xs.mean()", ".avg", json!(2.0)),
        ("size(xs)", "len", json!(3)),
        ("s.length()", ".len", json!(3)),
        ("str(3)", "to_string", json!("3")),
        ("string(3)", "to_string", json!("3")),
        ("int(v)", "to_int", json!(5)),
        ("float(3)", "to_float", json!(3.0)),
        ("s.to_upper()", ".upper", json!("ABC")),
        ("power(v, 2)", "pow", json!(25.0)),
        ("ifnull(q, 1)", "coalesce", json!(1)),
        ("substrin(s, 1)", "substring", json!("bc")),
    ] {
        let program = on_a(call);
        let says = format!("did you mean '{means}");
        check_refused(&program, "4:5", "E050", &["unknown ", &says]);
        let name = call.split('(').next().unwrap();
        let name = name.rsplit('.').next().unwrap();
        let right = call.replacen(name, means.trim_start_matches('.'), 1);
        check_gives(&on_a(&right), &value);
    }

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

/// `program` with each of its names in braces, `{w: }`, written or left
/// out: every way of it.
fn named_or_not(program: &str) -> Vec<String> {
    let Some((before, after)) = program.split_once('{') else {
        return vec![program.to_string()];
    };
    let (name, after) = after.split_once('}').unwrap();
    named_or_not(after)
        .iter()
        .flat_map(|after| [format!("{before}{after}"), format!("{before}{name}{after}")])
        .collect()
}

/// An argument may carry the name of the parameter at its place: the call
/// gives what it gives without the name, wherever an expression stands.
#[test]
fn an_argument_may_carry_the_name_of_its_parameter() {
    const FUNCTIONS: &str = "\
fn area(w: float, h: float) -> float:
    return w * h
fn far(a: float, b: float) -> bool:
    return abs(a - b) > 1
fn note(v: float, k: str):
    emit Note(x: v, k: k)
";
    for (program, value) in [
        ("stream S = A\n    .emit(x: area({w: }v, {h: }w))\n", json!(10.0)),
        ("stream S = A\n    .select(x: area({w: }v, {h: }w))\n    .emit(x: x)\n", json!(10.0)),
        ("stream S = A\n    .where(far({a: }v, {b: }w))\n    .emit(x: v)\n", json!(5.0)),
        ("stream S = A where far({a: }v, {b: }w) as a\n    .emit(x: a.v)\n", json!(5.0)),
        (
            "stream S = merge(stream L = A.where(far({a: }v, {b: }w)), stream R = Other)\n    \
             .emit(x: v)\n",
            json!(5.0),
        ),
        ("stream S = A\n    .emit(x: xs.map(e => area({w: }e, {h: }2)).sum())\n", json!(12.0)),
        (
            "stream S = A\n    .window(1)\n    .aggregate(x: max(area({w: }v, {h: }w)))\n    \
             .emit(x: x)\n",
            json!(10.0),
        ),
        (
            "stream S = A\n    .window(1)\n    .aggregate(x: sum(v))\n    \
             .having(area({w: }x, {h: }2) > 9)\n    .emit(x: x)\n",
            json!(5.0),
        ),
        (
            "fn cube(x: float) -> float:\n    return area({w: }area(x, {h: }x), {h: }x)\n\
             stream S = A\n    .emit(x: cube({x: }v))\n",
            json!(125.0),
        ),
        (
            "fn size(n: float) -> str:\n    if far({a: }n, {b: }0):\n        return \"big\"\n    \
             return \"small\"\nstream S = A\n    .emit(x: size({n: }v))\n",
            json!("big"),
        ),
        (
            "stream N = A\n    .process(note({v: }v, {k: }k))\nstream S = Note\n    .emit(x: x)\n",
            json!(5.0),
        ),
        (
            "stream S = A as a -> B where far({a: }v, {b: }a.v) as b\n    .within(1m)\n    \
             .emit(x: b.v)\n",
            json!(7.0),
        ),
        (
            "stream S = A as a\n    .where(far({a: }v, {b: }w))\n    -> B as b\n    .within(1m)\n    \
             .emit(x: b.v)\n",
            json!(7.0),
        ),
        (
            "pattern P = A as a -> B where far({a: }v, {b: }a.v) as b within 1m\nstream S = P\n    \
             .emit(x: b.v)\n",
            json!(7.0),
        ),
        // A `B` that is far enough cancels the match.
        (
            "stream S = A as a -> C as c\n    .not(B where far({a: }v, {b: }a.v))\n    \
             .within(1m)\n    .emit(x: c.v)\n",
            json!(null),
        ),
    ] {
        for program in named_or_not(program) {
            let program = format!("{FUNCTIONS}{program}");
            if value.is_null() {
                assert_eq!(results(&program, EVENTS), Vec::<Value>::new(), "{program}");
            } else {
                check_gives(&program, &value);
            }
        }
    }

    // A name that is no parameter, or not the one at its place.
    for (call, says) in [
        (
            "area(h: v, w: 3)",
            "`area(h: v, w: 3)`: function 'area' reads its arguments in order, and `h:` stands \
             at the place of `w`",
        ),
        ("area(v, w: 3)", "`w:` stands at the place of `h`"),
        ("area(w: v, w: 3)", "`w:` stands at the place of `h`"),
        (
            "area(width: v, h: 3)",
            "`area(width: v, h: 3)`: function 'area' has no parameter `width`",
        ),
    ] {
        let program = format!("{FUNCTIONS}stream S = A\n    .emit(x: {call})\n");
        let declared = "1:1: function declared here";
        check_refused(&program, "8:5", "E051", &[says, "write `area(", declared]);
        check_gives(&followed(&program, call), &json!(15.0));
    }
    check_refused(
        &format!("{FUNCTIONS}stream S = A\n    .emit(x: area(w: v))\n"),
        "8:5",
        "E051",
        &[
            "function 'area' expects 2 argument(s), but 1 provided",
            "write `area(w, h)`",
        ],
    );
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
            "stream S = A\n    .where(median() > 2)\n    .emit(x: v)\n".into(),
            "2:5",
            [
                "`median()` has no value here",
                "`.aggregate(x: median(v)).having(x > 2)`",
            ],
        ),
        (
            "event A:\n    v: float\nstream S = A\n    .where(variance(v) > 2)\n    .emit(x: v)\n"
                .into(),
            "4:5",
            [
                "`variance(v)` has no value here",
                "whose square is the variance of a sample: \
                 `.aggregate(x: stddev(v)).having(x * x > 2)`",
            ],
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
    check_gives(
        &named("stddev(v)", "x * x > 2"),
        &json!(3.577_708_763_999_663_4),
    );
    check_gives(&named("median(v)", "x > 2"), &json!(5.0));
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
                "`count(b.v)` counts no event: `b.v` is a field of one event that `b` took",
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
            "percentile(b.v, 1 + 0.5)",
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
        ("sum(b?.v)", json!(16.0)),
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
        ("median(b.timestamp) - min(b.timestamp)", json!(500.0)),
        // A list the last event carries.
        ("sum(b.xs)", json!(6.0)),
        ("sum(b?.xs)", json!(6.0)),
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

/// An aggregate over a value read from one event of a closure is written
/// over each of them. Each hint, written in place of the call, gives what
/// its row says.
#[test]
fn an_aggregate_over_one_event_of_a_closure_is_written_over_each() {
    for (call, why, value) in [
        (
            "sum(coalesce(b.v, 0))",
            "`coalesce(b.v, 0)` is no list",
            json!(16.0),
        ),
        (
            "avg(coalesce(b.v, 0))",
            "`coalesce(b.v, 0)` is no list",
            json!(8.0),
        ),
        (
            "min(coalesce(b.v, 0))",
            "`coalesce(b.v, 0)` is no list",
            json!(7.0),
        ),
        (
            "max(coalesce(b?.v, 0))",
            "`coalesce(b?.v, 0)` is no list",
            json!(9.0),
        ),
        (
            "variance(coalesce(b.v, 0))",
            "`coalesce(b.v, 0)` is no list",
            json!(1.0),
        ),
        (
            "count(coalesce(b.v, 0))",
            "`coalesce(b.v, 0)` is no list",
            json!(2),
        ),
        ("sum(coalesce(b[0].v, b.w, 0))", "is no list", json!(16.0)),
        (
            "sum(if b.v > 8 then b.v else 0)",
            "`if b.v > 8 then b.v else 0` is no list",
            json!(9.0),
        ),
        (
            "avg(b[0].v)",
            "`b[0].v` is a field of one of the events `b` took",
            json!(8.0),
        ),
        (
            "sum(first(b).v)",
            "`first(b).v` is a field of one of the events",
            json!(16.0),
        ),
        (
            "max(last(b).v)",
            "`last(b).v` is a field of one of the events",
            json!(9.0),
        ),
        (
            "variance(b.v)",
            "`b.v` is a field of one of the events",
            json!(1.0),
        ),
        (
            "count(b?.v)",
            "`b?.v` is a field of one of the events",
            json!(2),
        ),
        (
            "first(b?.v)",
            "`b?.v` is a field of one of the events",
            json!(7.0),
        ),
        (
            "last(b[0].v)",
            "`b[0].v` is a field of one of the events",
            json!(9.0),
        ),
    ] {
        let program = on_a_match(call);
        let has_none = format!("`{call}` has no value here");
        check_refused(&program, "4:5", "E053", &[&has_none, why]);
        check_gives(&followed(&program, call), &value);
        // Once the event declares the field a number too, `last` of a
        // value aside: a field of the last event is read as a list there.
        let declared = format!("{DECLARED}{program}");
        check_refused(&declared, "15:5", "E053", &[&has_none]);
        check_gives(&followed(&declared, call), &value);
    }

    // In a step's condition, where the match carries none of it yet.
    for (program, place, _) in conditions("sum(coalesce(b.v, 0)) > 0") {
        let says = "write `sum(collect(b).map(e => coalesce(e.v, 0)))`, in a `.where()` after \
                    the last step";
        check_refused(&program, place, "E053", &[says]);
    }

    // Of a list that the event declares, they are the last event's, or the
    // first one's.
    for (call, value) in [
        ("sum(coalesce(b.xs, 0))", json!(6.0)),
        ("first(b?.xs)", json!(6)),
        ("sum(b[0].xs)", json!(9.0)),
        ("avg(first(b).xs)", json!(4.5)),
        ("variance(first(b).xs)", json!(0.25)),
        ("count(first(b).xs)", json!(2)),
        ("last(first(b).xs)", json!(5)),
    ] {
        check_refused(&on_a_match(call), "4:5", "E053", &["has no value here"]);
        check_gives(&format!("{DECLARED}{}", on_a_match(call)), &value);
    }
    for (call, method) in [
        (
            "sum(b[0].xs)",
            "`b[0].xs.sum()` is that of a list the event holds",
        ),
        ("avg(first(b).xs)", "`first(b).xs.avg()` is that of a list"),
        ("last(first(b).xs)", "`first(b).xs.last()` the last element"),
        ("count(first(b).xs)", "`len(first(b).xs)` is the length"),
    ] {
        check_refused(&on_a_match(call), "4:5", "E053", &[method]);
    }
    for (call, value) in [
        ("b?.xs.sum()", json!(6.0)),
        ("first(b).xs.avg()", json!(4.5)),
        ("first(b).xs.last()", json!(5)),
        ("len(first(b).xs)", json!(2)),
        // A list among the values may be the one that `coalesce` gives.
        ("sum(coalesce(b.q, [1, 2]))", json!(3.0)),
    ] {
        check_gives(&on_a_match(call), &value);
    }
}

/// `count(b.xs)` is the length of the list the last event holds once `xs` is
/// declared one, by the event or by one it extends.
#[test]
fn a_declared_list_of_a_closure_is_counted() {
    let program = on_a_match("count(b.xs)");
    check_refused(&program, "4:5", "E053", &["`len(b.xs)`"]);
    check_gives(&format!("{DECLARED}{program}"), &json!(1));
}

/// An event has the fields of those it extends, with their types, wherever
/// each is written.
#[test]
fn a_field_of_an_extended_event_is_declared() {
    let root = "event Root:\n    v: float\n    xs: [int]\n    k: str\n";
    let middle = "event Middle extends Root:\n    w: float\n";
    let b = "event B extends Middle:\n    u: float\n";
    let others = "event A:\n    v: float\n    k: str\nevent C:\n    v: float\n    k: str\n";
    for events in [[root, middle, b], [b, middle, root], [middle, b, root]] {
        let events = format!("{others}{}", events.concat());
        let lines = events.lines().count();
        let program = |call: &str| format!("{events}{}", on_a_match(call));
        for (call, value) in [
            ("count(b.xs)", json!(1)),
            ("sum(b?.xs)", json!(6.0)),
            ("first(b).v", json!(7.0)),
        ] {
            check_gives(&program(call), &value);
        }
        let place = format!("{}:5", lines + 4);
        check_refused(
            &program("b.v.sum()"),
            &place,
            "E053",
            &["`b.v` is declared `float`"],
        );
        let place = format!("{}:33", lines + 1);
        for (condition, says) in [
            ("sum(b.v) > 1", "`sum(b.v)`"),
            ("count(b.w) > 1", "`count(b.w)`"),
        ] {
            let (step, _, _) = conditions(condition).swap_remove(0);
            check_refused(&format!("{events}{step}"), &place, "E054", &[says]);
        }
        let (step, _, _) = conditions("sum(b.xs) > 1 and count(b.xs) > 0").swap_remove(0);
        check_gives(&format!("{events}{step}"), &json!(5.0));

        // No warning says that one of them is not declared.
        let program = format!(
            "{events}stream S = A as a -> B where v > a.v and xs is not null as b\n    \
             .within(1m)\n    .partition_by(k)\n    .where(b.v > 0 and b.k == a.k)\n    \
             .emit(x: b.v + b.w)\n"
        );
        let warnings = Program::check_with_warnings(&program).unwrap();
        assert_eq!(warnings, Vec::<String>::new(), "{program}");
        // One that is not in any of them is said, with those they have.
        let program = program.replace("b.w", "b.q");
        let warnings = Program::check_with_warnings(&program).unwrap().join("\n");
        assert_eq!(warnings.matches("warning[").count(), 1, "{warnings}");
        let says = "warning[W034] reference to undeclared field 'q' on event 'B'";
        assert!(warnings.contains(says), "{warnings}");
    }
    // Two that extend each other are refused.
    let circle =
        format!("{others}event B extends E:\n    v: float\nevent E extends B:\n    xs: [int]\n");
    let program = format!("{circle}{}", on_a_match("count(b.xs)"));
    check_refused(&program, "7:1", "E021", &["an event extends 32 at most"]);
}

/// A field may have the name of the event's alias or of its type: a list
/// once declared. The type of an event that nothing declares is read as the
/// field.
#[test]
fn a_list_named_as_its_event_is_read_once_declared() {
    let events: Events<'_> = &[("xs", r#""xs": [1, 2, 3], "ys": [4, 5]"#)];
    let gives = |program: &str, value: &Value| {
        let out = results(program, events);
        assert_eq!(&out.last().unwrap()["x"], value, "{program}");
    };
    let of_xs = [json!(3), json!(3.0), json!(1)];
    let of_ys = [json!(2), json!(5.0), json!(4)];
    for (stream, name, values) in [
        ("stream S = xs", "xs", &of_xs),
        ("stream S = xs as ys", "ys", &of_ys),
        ("stream S = xs as ys", "xs", &of_xs),
    ] {
        for (function, value) in ["count", "max", "first"].iter().zip(values) {
            // Before a `.`, the alias of the source is the event, whatever
            // the event declares: its field of that name is `ys.ys`.
            let method = format!("{stream}\n    .emit(x: {name}.{function}())\n");
            if name == "ys" {
                let hint = format!("for a field named `ys`, write `ys.ys.{function}()`");
                check_refused(&method, "2:5", "E053", &[&hint]);
                let declared = format!("event xs:\n    ys: [int]\n{method}");
                check_refused(&declared, "4:5", "E053", &[&hint]);
                gives(&method.replace("ys.", "ys.ys."), value);
            } else {
                gives(&method, value);
            }
            let program = format!("{stream}\n    .emit(x: {function}({name}))\n");
            let says = [
                format!("`{function}({name})` has no value: `{name}` stands for an event"),
                format!(
                    "a field the event holds under the name `{name}` is read once declared, \
                     `{name}: [float]`"
                ),
            ];
            let without = format!("event xs:\n    v: int\n{program}");
            check_refused(&without, "4:5", "E053", &[&says[0], &says[1]]);
            if name == "ys" {
                check_refused(&program, "2:5", "E053", &[&says[0], &says[1]]);
            } else {
                gives(&program, value);
            }
            let list = format!("event xs:\n    xs: [int]\n    ys: [int]\n{program}");
            gives(&list, value);
        }
    }
    // The alias of a step, in its own condition.
    let step = "stream S = A as a -> C where count(ys) == 2 as ys\n    .within(1m)\n    \
                .emit(x: a.v)\n";
    check_refused(step, "1:19", "E054", &["`count(ys)`", "`ys: [float]`"]);
    check_gives(&format!("{DECLARED}{step}"), &json!(5.0));
}

/// In the condition of a step too, a name of the event judged is no list, alone: what the
/// step is written with, and the type that its stream filters. Nor is a number of it by
/// that name. Each is refused once, as in the `.where()` of a stream, where the type of
/// the event is declared, with no field of that name.
#[test]
fn an_aggregate_over_the_event_a_step_judges_is_refused_by_each_name_of_it() {
    let types = "event B:\n    v: int\nevent A:\n    v: int\nstream F = B\n    .where(v > 0)\n";
    let places = [
        (
            "stream S = # where % as b -> A as a\n    .within(1m)\n",
            "7:1",
        ),
        (
            "stream S = A as a -> all # where % as b -> A as c\n    .within(1m)\n",
            "7:19",
        ),
        (
            "stream S = A as a -> # as b\n    .where(%)\n    -> A as c\n    .within(1m)\n",
            "8:5",
        ),
        (
            "stream S = A as a -> A as b\n    .within(1m)\n    .not(# where %)\n",
            "9:5",
        ),
        (
            "pattern P = (# where % as b and A as a) within 1m\nstream S = P\n",
            "7:1",
        ),
        ("stream S = #\n    .where(%)\n", "8:5"),
    ];
    let read = "in the `.aggregate()` of a window, `$(@.x)` is computed from a field of its events";
    let count = "count the events of a window in its `.aggregate()` and read the name";
    for (step, name) in [("B", "B"), ("F", "F"), ("F", "B")] {
        for function in ["count", "sum", "avg", "min", "max", "first", "last"] {
            for (text, place) in places {
                // The stream of a filter has its own name for its events.
                if step != name && !text.contains("within") {
                    continue;
                }
                let program = |read: &str| {
                    let condition = format!("{function}({read}) == 1");
                    let text = text.replace('#', step).replace('%', &condition);
                    format!("{types}{text}    .emit(x: 1)\n")
                };
                let hint = if function == "count" { count } else { read };
                let hint = hint.replace('$', function).replace('@', name);
                let event =
                    format!("`{function}({name})` has no value: `{name}` stands for an event");
                let number = format!("{name}.v` is declared `int`");
                let a_closure = text.contains("all #") && step == name;
                for (read, says) in [
                    (name.to_string(), [&*event, &*hint]),
                    (format!("{name}.v"), ["has no value here", &*number]),
                ] {
                    // In a closure, `B.v` is of two events too (E039).
                    if read != name && a_closure {
                        continue;
                    }
                    let program = program(&read);
                    check_refused(&program, place, "E053", &says);
                    let error = refused(&program);
                    assert_eq!(error.matches("error[").count(), 1, "{program}\n{error}");
                    assert!(!error.contains("[W034]"), "{program}\n{error}");
                }
            }
        }
    }
    // Where no type is declared, or a field is under that name, the name alone is the list
    // that the event may carry.
    let carried: Events<'_> = &[
        ("B", r#""v": 1, "F": [1], "B": [1]"#),
        ("B", r#""v": 2, "F": [3, 4], "B": [3, 4]"#),
        ("A", r#""v": 9"#),
    ];
    let declared = types.replacen("v: int\n", "v: int\n    F: [int]\n    B: [int]\n", 1);
    for types in [&types[types.find("stream").unwrap()..], &*declared] {
        for (step, name) in [("B", "B"), ("F", "F"), ("F", "B")] {
            for function in ["count", "sum", "avg", "min", "max", "first", "last"] {
                for (text, _) in [places[0], places[4]] {
                    let condition = format!("{function}({name}) == 1");
                    let text = text.replace('#', step).replace('%', &condition);
                    let program = format!("{types}{text}    .emit(x: b.v)\n");
                    assert_eq!(results(&program, carried), [json!({ "x": 1 })], "{program}");
                }
            }
        }
    }
}

/// A method is called on a value: the alias of the source is the event
/// before a `.`, also where a field of the event has its name.
#[test]
fn a_method_of_the_sources_alias_is_called_on_nothing() {
    let fields = "event A:\n    xs: [int]\n    s: str\n    v: float\n    w: float\n";
    for (alias, method, code, value) in [
        ("xs", "len()", "E053", json!(3)),
        ("xs", "sum()", "E053", json!(6.0)),
        ("xs", "sort()", "E053", json!([1, 2, 3])),
        ("xs", "contains(2)", "E051", json!(true)),
        ("s", "upper()", "E051", json!("ABC")),
        ("s", "starts_with(\"a\")", "E051", json!(true)),
        ("v", "round(0)", "E051", json!(5.0)),
        ("v", "is_null()", "E051", json!(false)),
        ("v", "coalesce(0)", "E051", json!(5.0)),
    ] {
        let call = format!("{alias}.{method}");
        let stream = format!("stream S = A as {alias}\n    .emit(x: {call})\n");
        let says = format!("`{call}` has no value: `{alias}` stands for an event");
        for (program, place) in [
            (stream.clone(), "2:5"),
            (format!("{fields}{stream}"), "7:5"),
        ] {
            check_refused(&program, place, code, &[&says]);
            check_gives(&followed(&program, &call), &value);
        }
    }
    // Of a field, in every operator.
    let on = |call: &str| format!("stream S = A as a\n    .where({call} > 2)\n    .emit(x: a.v)\n");
    let hint = "call it on a field of the event, `a.x.len()`";
    check_refused(&on("a.len()"), "2:5", "E053", &[hint]);
    check_gives(&on("a.xs.len()"), &json!(5.0));
    let list = "stream S = A as xs\n    .emit(x: xs.map(e => e + 1))\n";
    let hint = "for a field named `xs`, write `xs.xs.map(e => e + 1)`";
    check_refused(list, "2:5", "E053", &[hint]);
    check_gives(&list.replace("xs.map", "xs.xs.map"), &json!([2, 3, 4]));
    check_refused(
        "stream S = A as a\n    .where(a.get(\"v\") > 2)\n    .emit(x: a.v)\n",
        "2:5",
        "E051",
        &["`a.get(\"v\")` has no value", "write `a.v`"],
    );
    // A parameter of that name is a value.
    check_gives(
        "stream S = A as a\n    .emit(x: [a.xs].map(a => a.len()))\n",
        &json!([3]),
    );
}

/// A deviation is that of several events: a step that takes one has none.
#[test]
fn a_deviation_is_that_of_a_closure() {
    let on = |step: &str, call: &str| {
        format!(
            "stream S = A as a -> {step} as b -> C\n    .within(1m)\n    .longest()\n    \
             .emit(x: {call})\n"
        )
    };
    let hint = "`all B as b` takes several, and `stddev(b.x)` reads them";
    for call in ["stddev()", "stddev(5)"] {
        check_refused(&on("B", call), "4:5", "E053", &[hint]);
    }
    check_gives(
        &on("all B", "stddev(b.v)"),
        &json!(std::f64::consts::SQRT_2),
    );
}

/// A stream that reads the matches of another by its name reads their steps
/// as the stream of the pattern does, and so does every operator of the two.
#[test]
fn a_stream_of_matches_reads_their_steps() {
    let pattern = "A as a -> all B as b -> C as c\n    .within(1m)\n    .longest()\n";
    let read = |own: &str, call: &str| {
        format!("stream M = {pattern}{own}\nstream S = M\n    .emit(x: {call})\n")
    };
    let log = |call: &str| {
        format!("stream S = {pattern}    .log(message: \"m\", data: {call})\n    .emit(x: 1)\n")
    };
    for (call, value) in [
        ("count(b)", json!(2)),
        ("b.LEN", json!(2)),
        ("b.v", json!(9.0)),
        ("first(b).v", json!(7.0)),
        ("b[0].v", json!(7.0)),
        ("collect(b.v)", json!([7.0, 9.0])),
        ("sum(b.v)", json!(16.0)),
        ("stddev(b.v)", json!(std::f64::consts::SQRT_2)),
        // Of a list that the last event holds.
        ("sum(b.xs)", json!(6.0)),
        ("avg(b.xs)", json!(6.0)),
        ("min(b.xs)", json!(6.0)),
        ("max(b.xs)", json!(6.0)),
    ] {
        check_gives(&read("", call), &value);
        check_gives(&log(call), &json!(1));
    }
    let program = format!("{DECLARED}{}", read("", "first(b.v)"));
    let says = [
        "`first` takes a list, and `b.v` is declared `float`",
        "`first(b).v` reads the field of the first event `b` took",
    ];
    check_refused(&program, "17:5", "E053", &says);
    let each = "sum(collect(b).map(e => coalesce(e.v, 0)))";
    let hint = format!("for each of them, write `{each}`");
    let program = read("", "sum(coalesce(b.v, 0))");
    check_refused(&program, "6:5", "E053", &[&hint]);
    check_gives(&read("", each), &json!(16.0));
    check_gives(&read("    .select(x: sum(b.v))", "x"), &json!(16.0));
}

/// What `check` says of a value that `program` reads: all but W003, that of a
/// long closure.
fn said_of_a_value(program: &str) -> String {
    let said = said_of(program);
    let of_a_value = |line: &&str| line.contains("error[") || line.contains("[W055]");
    said.lines().filter(of_a_value).collect()
}

/// `first()` and `last()` of a step's field are of the list it holds: they are
/// warned about where nothing says that it is one, with the field of an event
/// and the element of the list to write, and refused where it is declared as
/// none.
#[test]
fn the_first_of_a_field_is_that_of_the_list_it_holds() {
    let pattern = "A as a -> all B as b -> C as c\n    .within(1m)\n    .longest()\n";
    let own = |call: &str| format!("stream S = {pattern}    .emit(x: {call})\n");
    let below = |call: &str| format!("stream M = {pattern}stream S = M\n    .emit(x: {call})\n");
    let taken = |call: &str| {
        format!(
            "stream P = A\n    .select(k: k, xs: xs, y: v)\n\
             stream S = P as p -> C as c\n    .within(1m)\n    .emit(x: {call})\n"
        )
    };
    // The field of a step of the match that `p` takes.
    let further = |call: &str| {
        format!(
            "stream M = {pattern}stream S = M as p -> D as d\n    .within(1m)\n    \
             .emit(x: {call})\n"
        )
    };
    let warned = |program: &str, call: &str, field: &str, says: [&str; 2]| {
        let why = format!("`{call}` has no value here unless `{field}` is a list");
        let hint = format!(
            "hint: read the field of that event: `{}`; of a list, write `{}`",
            says[0], says[1]
        );
        let said = said_of(program);
        assert!(said.contains(&format!("warning[W055] {why}")), "{said}");
        assert!(said.contains(&hint), "{said}");
    };
    for (program, declared, call, event, element, value) in [
        (
            own("first(b.xs)"),
            true,
            "first(b.xs)",
            "first(b).xs",
            "b.xs[0]",
            6,
        ),
        (
            own("last(b.xs)"),
            true,
            "last(b.xs)",
            "last(b).xs",
            "b.xs[-1]",
            6,
        ),
        (
            own("last(a.xs)"),
            true,
            "last(a.xs)",
            "last(a).xs",
            "a.xs[-1]",
            3,
        ),
        (
            below("first(b.xs)"),
            true,
            "first(b.xs)",
            "first(b).xs",
            "b.xs[0]",
            6,
        ),
        (
            further("last(p.b_xs)"),
            true,
            "last(p.b_xs)",
            "last(p).b_xs",
            "p.b_xs[-1]",
            6,
        ),
        (
            taken("last(p.xs)"),
            false,
            "last(p.xs)",
            "last(p).xs",
            "p.xs[-1]",
            3,
        ),
    ] {
        let field = if call.contains("b_xs") { "b_xs" } else { "xs" };
        warned(&program, call, field, [event, element]);
        check_gives(&program, &json!(value));
        // Nothing is said of the element, or once the list is declared.
        let element = program.replace(call, element);
        assert_eq!(said_of_a_value(&element), "", "{element}");
        check_gives(&element, &json!(value));
        if declared {
            let program = format!("{DECLARED}{program}");
            assert_eq!(said_of_a_value(&program), "", "{program}");
            check_gives(&program, &json!(value));
        }
    }
    // An event that holds no `zz` is told so, and nothing else.
    let none = "stream F = B\n    .select(k: k)\nstream S = A as a -> all F as b -> C as c\n    \
                .within(1m)\n    .emit(x: first(b.zz))\n";
    let said = said_of_a_value(none);
    let (codes, held) = (
        said.matches("[E055]").count(),
        "the results of `F` hold `k`",
    );
    assert!(
        codes == 1 && said.contains(held) && !said.contains("[W055]"),
        "{said}"
    );
    // One event's field, which `first()` has no value of.
    for (program, declared) in [(own("first(b.v)"), true), (taken("first(p.y)"), false)] {
        let (step, field) = if declared { ("b", "v") } else { ("p", "y") };
        let call = format!("first({step}.{field})");
        let event = format!("first({step}).{field}");
        warned(
            &program,
            &call,
            field,
            [&event, &format!("{step}.{field}[0]")],
        );
        assert_eq!(results(&program, EVENTS).last().unwrap().get("x"), None);
        let value = if declared { 7.0 } else { 5.0 };
        check_gives(&program.replace(&call, &event), &json!(value));
        if declared {
            let says = ["reads `first(b.v)`, which has no value", "`first(b).v`"];
            check_refused(&format!("{DECLARED}{program}"), "15:5", "E046", &says);
        }
    }
    // A step's event of the match of one alone, below: nothing takes it for
    // another.
    let merged = "merge(M, E)\n    .emit(x: first(a.xs))\n";
    let merged = below("").replace("M\n    .emit(x: )\n", merged);
    for program in [below("first(a.xs)"), merged] {
        assert_eq!(said_of_a_value(&program), "", "{program}");
        check_gives(&program, &json!(1));
    }
}

/// By the alias of the source, `m.b` is the step `b`: what is said of a call on
/// `b` is said of one on `m.b`.
#[test]
fn a_call_on_a_step_is_read_through_the_alias_of_the_source() {
    let pattern = "A as a -> all B as b -> C as c\n    .within(1m)\n    .longest()\n";
    let on = |call: &str| format!("stream M = {pattern}stream S = M as m\n    .emit(x: {call})\n");
    let over_a_merge = |call: &str| {
        format!(
            "stream M = {pattern}stream F = E\n    .select(q: 1)\nstream N = merge(M, F)\n\
             stream S = N as m\n    .emit(x: {call})\n"
        )
    };
    let of_one = "`sum` takes a list, and `m.b[0].v` is a field of one of the events `b` took";
    let of_first = "`first(m.b).v` is a field of one of the events `b` took";
    for (call, says) in [
        ("sum(m.b[0].v)", [of_one, "hint: write `sum(b.v)`"]),
        ("sum(first(m.b).v)", [of_first, "hint: write `sum(b.v)`"]),
        (
            "stddev(m.a.v)",
            [
                "has no value: the step `a` takes one event, and a deviation is that of two",
                "`m.a.v` reads the field of its event",
            ],
        ),
    ] {
        check_refused(&on(call), "5:5", "E053", &says);
        // The other event of a merge may hold a map `b`, a deviation has none.
        if call.starts_with("stddev") {
            check_refused(&over_a_merge(call), "8:5", "E053", &says);
        }
    }
    for (call, value) in [
        ("sum(b.v)", json!(16.0)),
        ("sum(m.b.v)", json!(16.0)),
        ("sum(m.b?.v)", json!(16.0)),
        ("sum(b?.v)", json!(16.0)),
        ("avg(m.b.v)", json!(8.0)),
        ("min(m.b.v)", json!(7.0)),
        ("max(m.a.v)", json!(5.0)),
        ("m.b[0].v", json!(7.0)),
        ("first(m.b).v", json!(7.0)),
        ("m.a.v", json!(5.0)),
        ("stddev(m.b.v)", json!(std::f64::consts::SQRT_2)),
        ("sum(m.b.xs)", json!(6.0)),
        ("count(m.b.xs)", json!(1)),
        ("first(m.b.xs)", json!(6)),
        ("count(m.b)", json!(2)),
    ] {
        for program in [on(call), over_a_merge(call)] {
            let declared = format!("{DECLARED}event E:\n    v: float\n{program}");
            for program in [program, declared] {
                assert_eq!(said_of_a_value(&program), "", "{program}");
                check_gives(&program, &value);
            }
        }
    }
    // Between brackets, `"v"` is a key, which a step has none of.
    let key = ["`m.b` has no value here", "hint: write `m.b.v`"];
    check_refused(&on("m.b[\"v\"]"), "5:5", "E055", &key);
    check_gives(&on("m.b.v"), &json!(9.0));
}

/// By another name of its match, `m.b` is the step `b` too: a step that took the
/// match, or the stream that makes it.
#[test]
fn a_call_on_a_step_is_read_by_the_name_of_its_match() {
    let pattern = "A as a -> all B as b -> C as c\n    .within(1m)\n    .longest()\n";
    let above = format!("stream M = {pattern}\n");
    for (stream, of) in [
        (format!("stream S = {pattern}"), "S"),
        (format!("{above}stream S = M\n"), "M"),
        (
            format!("{above}stream S = M as m -> D as d\n    .within(1m)\n"),
            "m",
        ),
    ] {
        for (call, says) in [
            (
                "count(@.b.v)",
                [
                    "`count(@.b.v)` counts no event: `@.b.v` is a field of one event that `@.b` took",
                    "`count(@.b)` counts the events `@.b` took",
                ],
            ),
            (
                "stddev(@.a.v)",
                [
                    "has no value: the step `a` takes one event, and a deviation is that of two",
                    "`@.a.v` reads the field of its event",
                ],
            ),
        ] {
            let program = format!("{stream}    .emit(x: {})\n", call.replace('@', of));
            let place = format!("{}:5", program.lines().count());
            let says = says.map(|text| text.replace('@', of));
            check_refused(&program, &place, "E053", &[&*says[0], &*says[1]]);
        }
    }
    // In the condition of a step, an event of `m.b` and their number are of their kind.
    for (condition, code, says) in [
        (
            "sum(m.b[0].v) > 0",
            "E053",
            "`m.b[0].v` is a field of one of the events `b` took",
        ),
        (
            "m.b.LEN",
            "E060",
            "`m.b.LEN` is a number, neither true nor false",
        ),
    ] {
        let program = format!(
            "{above}stream S = M as m -> D where {condition} as d\n    .within(1m)\n    \
             .emit(x: d.v)\n"
        );
        check_refused(&program, "5:19", code, &[says]);
    }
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

/// A stream that reads the matches under an alias may name a step through it:
/// `m.b` is the step `b`, in each call that takes one, wherever it is written.
#[test]
fn a_step_is_named_through_the_alias_of_the_matches() {
    let above = "stream M = A as a -> all B as b -> C as c\n    .within(1m)\n    .longest()\n";
    for alias in ["m", "b"] {
        let of = |ops: &str| format!("{above}stream S = M as {alias}\n{ops}");
        let places = [
            of("    .emit(x: @)\n"),
            of("    .select(y: @)\n    .emit(x: y)\n"),
            of("    .window(1)\n    .aggregate(y: last(@))\n    .emit(x: y)\n"),
            format!(
                "fn f() -> any:\n    return @\n{}",
                of("    .emit(x: f())\n")
            ),
        ];
        for (call, value) in [
            ("count(#.b)", json!(2)),
            ("first(#.b).v", json!(7.0)),
            ("last(#.b).v", json!(9.0)),
            ("#.b[0].v", json!(7.0)),
            ("collect(#.b.v)", json!([7.0, 9.0])),
            ("collect(#.b).map(e => e.v)", json!([7.0, 9.0])),
            ("collect(#.b).filter(e => e.v > 8).len()", json!(1)),
            ("len(collect(#.b))", json!(2)),
            ("sum(#.b.v)", json!(16.0)),
            ("max(#.b.v) - min(#.b.v)", json!(2.0)),
            ("stddev(#.b.v)", json!(std::f64::consts::SQRT_2)),
            ("median(#.b.v)", json!(8.0)),
            ("percentile(#.b.v, 0.5)", json!(8.0)),
            ("count_distinct(#.b.v)", json!(2)),
            ("distinct_count(#.b.v)", json!(2)),
            ("sum(#?.b.v)", json!(16.0)),
            ("stddev(#.b?.v)", json!(std::f64::consts::SQRT_2)),
            // Of the list that the last event holds, and of one event.
            ("sum(#.b.xs)", json!(6.0)),
            ("median(#.a.v)", json!(5.0)),
            ("count(#.a)", json!(1)),
        ] {
            let call = call.replace('#', alias);
            for program in &places {
                check_gives(&program.replace('@', &call), &value);
            }
        }
        for (condition, holds) in [("count(#.b) == 2", true), ("stddev(#.b.v) > 2", false)] {
            let condition = condition.replace('#', alias);
            let program = of(&format!("    .where({condition})\n    .emit(x: 1)\n"));
            assert_eq!(!results(&program, EVENTS).is_empty(), holds, "{program}");
        }
        let call = |call: &str| of(&format!("    .emit(x: {})\n", call.replace('#', alias)));
        for (wrong, says) in [
            // A step that takes one event has no deviation.
            ("stddev(#.a.v)", "the step `a` takes one event"),
            ("sum(#.b.v * 2)", "has no value here"),
            ("len(#.b)", "`b` is a step of the match"),
        ] {
            let error = refused(&call(wrong));
            assert!(error.contains(says), "{wrong}\n{error}");
        }
        // The matches of a window are counted as such.
        let counted = of(&format!(
            "    .window(1)\n    .aggregate(x: count({alias}.b))\n    .emit(x: x)\n"
        ));
        let error = refused(&counted);
        assert!(error.contains("`sum(count(b))`"), "{error}");
        check_gives(
            &counted.replace(&format!("count({alias}.b)"), "sum(count(b))"),
            &json!(2.0),
        );
    }
    // A step may have the name of the time of the match, or of its number.
    for step in ["timestamp", "match_count"] {
        let named = above.replace("B as b", &format!("B as {step}"));
        for (call, value) in [("count(m.#)", json!(2)), ("first(m.#).v", json!(7.0))] {
            let call = call.replace('#', step);
            let program = format!("{named}stream S = M as m\n    .emit(x: {call})\n");
            check_gives(&program, &value);
        }
    }
    // The matches come through a merge, or joined.
    for from in [
        "merge(M, D)\n",
        "join(M, D)\n    .on(M.a_k == D.k)\n    .window(1m)\n",
    ] {
        for (call, value) in [
            ("stddev(m.b.v)", json!(std::f64::consts::SQRT_2)),
            ("median(m.b.v)", json!(8.0)),
            ("collect(m.b.v)", json!([7.0, 9.0])),
            ("count(m.b)", json!(2)),
        ] {
            let read = format!("    .where(a_k == \"a\")\n    .emit(x: {call})\n");
            let program = format!("{above}stream N = {from}stream S = N as m\n{read}");
            check_gives(&program, &value);
        }
    }
    // A function reads the aliases of the matches it is called for, and no
    // other.
    for call in ["stddev(q.b.v)", "stddev(m.q.v)"] {
        let program = format!(
            "fn f() -> any:\n    return {call}\n{above}stream S = M as m\n    .emit(x: f())\n"
        );
        check_refused(&program, "2:5", "E053", &["has no value here"]);
    }
    // The events of the list are those of the step, and the parameter of a
    // lambda is no alias.
    let of_a_stream = |call: &str| {
        format!(
            "stream Y = B\n    .select(w: v, b: b)\nstream M = A as a -> Y as b\n    \
             .within(1m)\nstream S = M as m\n    .emit(x: {call})\n"
        )
    };
    let error = refused(&of_a_stream("collect(m.b).map(e => e.v)"));
    let says = "`e.v` has no value here: the results of `Y` hold `w` and `b`, and nothing else";
    assert!(error.contains(says), "{error}");
    let events: Events<'_> = &[("A", "\"v\": 1.0"), ("B", r#""v": 7.0, "b": [{"zz": 3}]"#)];
    for (call, value) in [
        ("collect(m.b).map(e => e.w)", json!([7.0])),
        ("collect(m.b).map(m => first(m.b).zz)", json!([3])),
    ] {
        let out = results(&of_a_stream(call), events);
        assert_eq!(out, [json!({ "x": value })], "{call}");
    }
}

/// A function over what an aggregate gives is computed by the operator after
/// the `.aggregate()`: the hint writes the two, with a name for each aggregate
/// that no other has, and they give its value.
#[test]
fn a_function_over_an_aggregate_is_computed_after_it() {
    let program = |item: &str| {
        format!(
            "fn half_sum(x: float) -> float:\n    return x / 2\nfn a_count() -> int:\n    return 2\n\
             stream All = merge(A, B, C, D)\n    .emit(v: v, `v.1`: v)\n\
             stream S = All\n    .window(5)\n    .aggregate(n: count(), x: {item})\n    .emit(x: x)\n"
        )
    };
    for (item, first, value) in [
        ("round(avg(v), 1)", "avg_v: avg(v)", json!(4.6)),
        ("coalesce(sum(v), 0)", "sum_v: sum(v)", json!(23.0)),
        (
            "half_sum(sum(v)) - sum(v) / 2 + 1",
            "sum_v: sum(v)",
            json!(1.0),
        ),
        (
            "round(sum(v) / count() + sum(v), 1)",
            "sum_v: sum(v), n2: count()",
            json!(27.6),
        ),
        (
            "round(percentile(v, 0.95) - percentile(v, 0.5), 1)",
            "percentile_v: percentile(v, 0.95), percentile_v2: percentile(v, 0.5)",
            json!(3.6),
        ),
        ("abs(sum(v * 2))", "n2: sum(v * 2)", json!(46.0)),
        ("a_count() + count()", "n2: count()", json!(7)),
    ] {
        let program = program(item);
        let error = refused(&program);
        let says = "9:5: error[E070] unknown aggregate function";
        assert!(error.contains(says), "{program}\n{error}");
        let hint = error.lines().find(|line| line.contains("hint: "));
        let code = hint.and_then(|hint| hint.rsplit('`').nth(1)).unwrap();
        let written = format!(".aggregate({first}).emit(x: ");
        assert!(code.starts_with(&written), "{written}\n{error}");
        let ops = format!(".aggregate(n: count(), x: {item})\n    .emit(x: x)");
        check_gives(&program.replace(&ops, code), &value);
    }
    // The name of an item is made of a field's where that is a plain one.
    let quoted = "round(sum(`v.1`), 1)";
    let written = ".aggregate(n2: sum(`v.1`)).emit(x: round(n2, 1))";
    let error = refused(&program(quoted));
    assert!(error.contains(&format!("the rest, {written}")), "{error}");
    let ops = format!(".aggregate(n: count(), x: {quoted})\n    .emit(x: x)");
    check_gives(&program(quoted).replace(&ops, written), &json!(23.0));
    // A field is read before the window, and a text may have the words of a call.
    for item in [
        "half_sum(v) + sum(v)",
        r#"concat("sum(v) = ", sum(v))"#,
        "concat('sum(v) = ', sum(v))",
    ] {
        let error = refused(&program(item));
        let says = "computes the rest, as in `.aggregate(mean: avg(x)).emit(y: round(mean, 1))`";
        assert!(error.contains(says), "{item}\n{error}");
    }
    let known = refused(&program("avgg(v)"));
    for says in [
        "known aggregate functions: count, sum, avg",
        "did you mean 'avg'?",
    ] {
        assert!(known.contains(says), "{known}");
    }
}
