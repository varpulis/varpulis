//! An index, the bounds of `range`, the digits of `round`, the positions of
//! `substring`, `get` and `set`, what a `for` counts to, and what a bit
//! operator takes are integers: a float there has no value, whatever the
//! event. One that the program writes there is refused when it loads (E062),
//! and so are the value of a constant, a field declared `float`, and
//! arithmetic on one (`docs/language/operators.md`, Where an Integer Is Read).
//!
//! An event that extends itself, or more than 32 events one above the other,
//! is refused too (E021, `docs/language/types.md`).

mod common;

use std::fmt::Write as _;

use common::{check_refused, results};
use serde_json::json;
use varpulis_engine::Program;

const HEAD: &str = "\
const N: float = 2.0
event E:
    xs: [int]
    s: str
    n: int
    f: float
    g: float?
    timestamp: float

";

const EVENTS: common::Events<'_> = &[(
    "E",
    r#""xs": [1, 2, 3], "s": "abc", "n": 1, "f": 1.5, "g": 2.0, "k": 1"#,
)];

/// An expression, the float it holds as the message says it, and what is read
/// there.
const NO_VALUE: &[(&str, &str, &str)] = &[
    ("xs[2.0]", "`2.0` is a float", "an index is an integer"),
    ("s[1.0]", "`1.0` is a float", "an index is an integer"),
    ("xs[-1.0]", "`-1.0` is a float", "an index is an integer"),
    ("xs[N]", "`2.0` is a float", "an index is an integer"),
    ("xs[f]", "`f` is declared `float`", "an index is an integer"),
    ("xs[g]", "`g` is declared `float`", "an index is an integer"),
    (
        "xs[e.f]",
        "`e.f` is declared `float`",
        "an index is an integer",
    ),
    (
        "range(0, 2.0)",
        "`2.0` is a float",
        "`range` takes an integer",
    ),
    (
        "range(0.0, 2)",
        "`0.0` is a float",
        "`range` takes an integer",
    ),
    ("range(N)", "`2.0` is a float", "`range` takes an integer"),
    (
        "round(1.234, 2.0)",
        "`2.0` is a float",
        "`round` takes an integer",
    ),
    ("f.round(N)", "`2.0` is a float", "`round` takes an integer"),
    (
        "round(1.234, f)",
        "`f` is declared `float`",
        "`round` takes an integer",
    ),
    (
        "substring(s, 1.0)",
        "`1.0` is a float",
        "`substring` takes an integer",
    ),
    (
        "s.substring(0, 2.0)",
        "`2.0` is a float",
        "`substring` takes an integer",
    ),
    ("get(xs, 1.0)", "`1.0` is a float", "`get` takes an integer"),
    (
        "xs.set(1.0, 5)",
        "`1.0` is a float",
        "`set` takes an integer",
    ),
    ("n & 1.0", "`1.0` is a float", "`&` takes two integers"),
    ("1.0 | n", "`1.0` is a float", "`|` takes two integers"),
    ("n ^ f", "`f` is declared `float`", "`^` takes two integers"),
    ("n << 1.0", "`1.0` is a float", "`<<` takes two integers"),
    (
        "f >> n",
        "`f` is declared `float`",
        "`>>` takes two integers",
    ),
    ("~f", "`f` is declared `float`", "`~` takes an integer"),
    // Arithmetic on a float gives one.
    (
        "xs[N - 1]",
        "`2.0 - 1` is a float",
        "an index is an integer",
    ),
    ("xs[-f]", "`-f` is a float", "an index is an integer"),
    (
        "range(0, n + f * 2)",
        "`n + f * 2` is a float",
        "`range` takes an integer",
    ),
    (
        "n & n ** g",
        "`n ** g` is a float",
        "`&` takes two integers",
    ),
];

#[test]
fn a_float_where_an_integer_is_read_is_refused_at_load() {
    for (read, float, takes) in NO_VALUE {
        let program = format!("{HEAD}stream S = E as e\n    .emit(x: {read})\n");
        // The value of a constant is in the place of its name.
        let read = read.replace('N', "2.0");
        let says = format!("`{read}` has no value: {float}, where {takes}");
        let float = float.split('`').nth(1).unwrap();
        let to_int = format!("to_int({float})");
        let (integer, hint) = if float.parse::<f64>().is_ok() {
            let hint = "write an integer, or declare `int` the constant that holds it";
            ("1", hint.to_string())
        } else if float.contains([' ', '-']) {
            let hint = format!("write `{to_int}`, or declare `int` what it is computed from");
            (&*to_int, hint)
        } else {
            (
                &*to_int,
                format!("declare the field `int`, or write `{to_int}`"),
            )
        };
        check_refused(&program, "11:5", "E062", &[&says, &hint]);
        // What the hint says to write has a value.
        let read = read.replace(float, integer);
        let program = format!("{HEAD}stream S = E as e\n    .emit(x: {read})\n");
        let given = results(&program, EVENTS);
        assert!(given[0]["x"] != json!(null), "{program}\n{given:?}");
    }
}

/// Wherever the expression stands.
#[test]
fn it_is_refused_in_every_place_an_expression_has() {
    for (ops, place) in [
        (
            "stream S = E\n    .where(xs[2.0] > 1)\n    .emit(n: n)\n",
            "11:5",
        ),
        (
            "stream S = E as a\n    -> E where xs[2.0] > a.n as b\n    .emit(n: b.n)\n",
            "11:5",
        ),
        (
            "stream S = E as a\n    -> E as b\n    .emit(x: a.xs[b.f])\n",
            "12:5",
        ),
        (
            "stream S = E\n    .window(2)\n    .aggregate(x: sum(n & 1.0))\n    .emit(x: x)\n",
            "12:5",
        ),
        (
            "event F:\n    n: int\nstream S = join(E, F)\n    .on(E.n == F.n)\n    .window(1m)\n    \
             .emit(x: E.xs[E.f])\n",
            "15:5",
        ),
        (
            "event F:\n    n: int\nstream P = E\n    .where(n > 0)\nstream J = join(P, F)\n    \
             .on(P.n == F.n)\n    .window(1m)\nstream S = J\n    .emit(x: P.xs[E.g + 1])\n",
            "18:5",
        ),
        (
            "fn at(xs: [int]):\n    return xs[2.0]\nstream S = E\n    .emit(x: at(xs))\n",
            "11:5",
        ),
        ("stream S = E\n    .emit(x: xs.map(x => x & 1.0))\n", "11:5"),
        (
            "stream S = E\n    .emit(x: if n > 1 then xs[1.0] else 0)\n",
            "11:5",
        ),
    ] {
        check_refused(&format!("{HEAD}{ops}"), place, "E062", &["is"]);
    }
}

/// A `for` over an integer counts from 0, and one over a float runs no pass.
#[test]
fn a_loop_counts_to_an_integer() {
    let program = |to: &str| {
        format!(
            "const N: float = 2.0\nfn passes():\n    var n = 0\n    for i in {to}:\n        \
             n := n + 1\n    return n\nstream S = E\n    .emit(x: passes())\n"
        )
    };
    for (to, float) in [("N", "2.0"), ("2.0", "2.0"), ("N - 1", "2.0 - 1")] {
        let says = format!(
            "`for i in {float}` runs no pass: `{float}` is a float, where a loop counts to an integer"
        );
        let hint = "write an integer, or declare `int` the constant that holds it";
        check_refused(&program(to), "4:5", "E062", &[&says, hint]);
    }
    for to in ["2", "0..N", "to_int(N)"] {
        assert_eq!(results(&program(to), EVENTS), [json!({"x": 2})], "{to}");
    }
}

/// What reads a float as an integer, a field that may be one, and a function
/// of the program with the name of a built-in.
#[test]
fn what_has_a_value_loads_and_gives_it() {
    for (read, gives) in [
        ("xs[n]", json!(2)),
        ("xs[1.0:2.0]", json!([2])),
        ("xs[N:]", json!([3])),
        ("0..N", json!([0, 1])),
        ("round(f, 1)", json!(1.5)),
        ("round(2.5)", json!(3)),
        ("range(n)", json!([0])),
        ("n & 1", json!(1)),
        ("k & 1", json!(1)),
        ("xs[k]", json!(2)),
        ("get(xs, to_int(2.0))", json!(3)),
        ("timestamp & 0", json!(0)),
        ("half(xs, 2.0)", json!(1.0)),
        ("substring(s, 2.0)", json!([2.0])),
    ] {
        let program = format!(
            "{HEAD}fn half(xs: [int], n: float):\n    return n / 2\n\
             fn substring(s: str, n: float):\n    return [n]\n\
             stream S = E\n    .emit(x: {read})\n"
        );
        let given = results(&program, EVENTS);
        assert_eq!(given, [json!({ "x": gives })], "{program}");
    }
}

/// A field that one of the types of an event declares otherwise may hold an
/// integer.
#[test]
fn a_field_that_may_be_an_integer_is_read() {
    let program = "event A:\n    xs: [int]\n    i: float\nevent B:\n    xs: [int]\n    i: int\n\
                   stream S = merge(A, B)\n    .emit(x: xs[i])\n";
    let given = results(program, &[("B", r#""xs": [4, 5], "i": 1"#)]);
    assert_eq!(given, [json!({"x": 5})]);
}

/// `event E0`, and each of the others extends the one before.
fn chain(events: usize) -> String {
    let mut program = "event E0:\n    x: int\n".to_string();
    for i in 1..events {
        let _ = write!(program, "event E{i} extends E{}:\n    y{i}: int\n", i - 1);
    }
    let last = events - 1;
    let _ = write!(program, "stream S = E{last}\n    .emit(x: x)\n");
    program
}

#[test]
fn an_event_extends_32_events_at_most_and_never_itself() {
    let given = results(&chain(33), &[("E32", r#""x": 1"#)]);
    assert_eq!(given, [json!({"x": 1})]);
    let hint = "an event extends 32 at most, and never itself";
    let says = "event 'E33' extends more than 32 events, one above the other";
    check_refused(&chain(34), "67:1", "E021", &[says, hint]);

    for (program, place) in [
        ("event A extends A:\n    x: int\n", "1:1"),
        (
            "event A extends B:\n    x: int\nevent B extends A:\n    y: int\n",
            "3:1",
        ),
    ] {
        let program = format!("{program}stream S = A\n    .emit(x: x)\n");
        let says = "extends more than 32 events, one above the other";
        check_refused(&program, place, "E021", &[says, hint]);
    }
    // One that no `event` declares extends nothing.
    let nothing = "event A extends B:\n    x: int\nstream S = A\n    .emit(x: x)\n";
    Program::check(nothing).unwrap();
}
