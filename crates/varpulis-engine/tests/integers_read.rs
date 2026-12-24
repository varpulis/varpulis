//! An index, the digits of `round`, the positions of `get` and `set`, what a
//! `for` counts to, and what a bit operator takes are integers, and a float that
//! equals one is that integer: `xs[2.0]` is `xs[2]`. A float with a fraction, or
//! past the 64-bit integers, has no value there and is counted; a number that the
//! program writes there and that equals no integer is refused when it loads (E062)
//! (`docs/language/operators.md`, Where an Integer Is Read). The size of a
//! window that counts events is read alike. The bounds of `range` and of
//! `substring` are truncated, as those of a slice are, and refused past the
//! integers.
//!
//! An event that extends itself, or more than 32 events one above the other,
//! is refused too (E021, `docs/language/types.md`).

mod common;

use std::fmt::Write as _;

use common::{check_refused, given, refused, results};
use serde_json::{json, Value};

/// Each place that reads an integer, the `I`, and its value for 2.
fn places() -> Vec<(&'static str, Value)> {
    vec![
        ("xs[I]", json!(30)),
        ("xs[-I]", json!(30)),
        ("s[I]", json!("c")),
        ("get(xs, I)", json!(30)),
        ("xs.get(I - 1)", json!(20)),
        ("set(xs, I, 0)", json!([10, 20, 0, 40])),
        ("range(I)", json!([0, 1])),
        ("range(I, 4)", json!([2, 3])),
        ("range(1, I)", json!([1])),
        ("round(1.2345, I)", json!(1.23)),
        ("substring(s, I)", json!("cd")),
        ("s.substring(0, I)", json!("ab")),
        ("I & 3", json!(2)),
        ("1 | I", json!(3)),
        ("I ^ 3", json!(1)),
        ("I << 1", json!(4)),
        ("1 << I", json!(4)),
        ("8 >> I", json!(2)),
        ("~I", json!(-3)),
    ]
}

/// Whether `place` is a bound, of which a float is truncated.
fn truncates(place: &str) -> bool {
    place.contains("range") || place.contains("substring")
}

/// How a number gets there: a program that reads it, the place in it written
/// `{}`, and the name the number has there. The event holds it in each of
/// its fields, and no type declares `raw`.
const READERS: &[(&str, &str)] = &[
    ("stream S = E\n    .emit(x: {})\n", "rank"),
    ("stream S = E\n    .emit(x: {})\n", "maybe"),
    ("stream S = E\n    .emit(x: {})\n", "rate"),
    ("stream S = E\n    .emit(x: {})\n", "at.row"),
    ("stream S = E\n    .emit(x: {})\n", "at.cell[0]"),
    ("stream S = E\n    .emit(x: {})\n", "raw"),
    ("stream S = E\n    .emit(x: {})\n", "(raw * 1.0)"),
    ("stream S = E as e\n    .emit(x: {})\n", "e.rank"),
    (
        "fn f(xs: [int], s: str, i: float):\n    return {}\n\
         stream S = E\n    .emit(x: f(xs, s, raw))\n",
        "i",
    ),
    (
        "fn f(xs: [int], s: str, n: any):\n    let i: float = n\n    return {}\n\
         stream S = E\n    .emit(x: f(xs, s, raw))\n",
        "i",
    ),
    (
        "fn f(n: any) -> float:\n    return n\nstream S = E\n    .emit(x: {})\n",
        "f(raw)",
    ),
    (
        "stream S = E\n    .window(1)\n    \
         .aggregate(xs: last(xs), s: last(s), i: last(rank))\n    .emit(x: {})\n",
        "i",
    ),
];

const TYPES: &str = "\
type Rate = float
type Place:
    row: float
    cell: [Rate]
event E:
    xs: [int]
    s: str
    n: int
    rank: float
    maybe: float?
    rate: Rate
    at: Place

";

/// An event of type `E` that holds `number` in each field that `TYPES` gives
/// a `float`, and in `raw`.
fn event(number: &str) -> String {
    format!(
        r#""xs": [10, 20, 30, 40], "s": "abcd", "n": 1, "raw": {number}, "rank": {number},
           "maybe": {number}, "rate": {number}, "at": {{"row": {number}, "cell": [{number}]}}"#
    )
}

#[test]
fn a_float_that_equals_an_integer_is_that_integer() {
    let numbers = ["2", "2.0", "2.5", "1e300"].map(event);
    let events = numbers.each_ref().map(|fields| ("E", fields.as_str()));
    for (program, number) in READERS {
        for (place, value) in places() {
            let read = place.replace('I', number);
            let program = format!("{TYPES}{}", program.replace("{}", &read));
            let read = json!({ "x": value });
            let with_a_fraction = if truncates(place) {
                read.clone()
            } else {
                json!({})
            };
            let wanted = [read.clone(), read, with_a_fraction, json!({})];
            assert_eq!(results(&program, &events), wanted, "{program}");
            let (_, losses) = given(&program, &events[2..]);
            assert_ne!(losses.values_left_out, 0, "{program}");
        }
    }
}

/// `substring(s, a, b)` is `s[a:b]`, whatever the two bounds: before the text, after
/// it, crossed, or with a fraction.
#[test]
fn a_part_of_a_text_is_its_slice() {
    let bounds = ["-9", "-4", "-1.5", "-1", "0", "0.9", "1", "2.5", "4", "9"];
    let mut read = String::new();
    for (i, (a, b)) in bounds
        .iter()
        .flat_map(|a| bounds.iter().map(move |b| (a, b)))
        .enumerate()
    {
        let _ = write!(read, "p{i}: substring(s, {a}, {b}), q{i}: s[{a}:{b}], ");
    }
    for (i, a) in bounds.iter().enumerate() {
        let _ = write!(read, "from{i}: s.substring({a}), to_end{i}: s[{a}:], ");
    }
    let program = format!("{TYPES}stream S = E\n    .emit({read}all: substring(s, 0, 99))\n");
    for text in ["abcd", "h\u{e9}\u{20ac}\u{1f600}", "a", ""] {
        let fields = json!({ "s": text }).to_string();
        let fields = fields.trim_matches(['{', '}']);
        let given = results(&program, &[("E", fields)]).remove(0);
        assert_eq!(given["all"], json!(text));
        for (part, slice) in [("p", "q"), ("from", "to_end")] {
            let count = if part == "p" { 100 } else { 10 };
            for i in 0..count {
                let (part, slice) = (&given[format!("{part}{i}")], &given[format!("{slice}{i}")]);
                assert!(part.is_string(), "{text:?} {i}: {part}");
                assert_eq!(part, slice, "{text:?} {i}");
            }
        }
    }
}

/// Nothing stands between two characters, so a text split by nothing is its
/// characters; and `true` is 1, a float for the function that gives one.
#[test]
fn a_text_split_by_nothing_and_a_boolean_as_a_float() {
    for (read, value) in [
        ("split(s, \"\")", json!(["a", "\u{e9}", "b"])),
        ("s.split(\"\")", json!(["a", "\u{e9}", "b"])),
        ("split(none, \"\")", json!([])),
        ("split(s, \"\u{e9}\")", json!(["a", "b"])),
        ("join(split(s, \"\"), \"-\")", json!("a-\u{e9}-b")),
        ("to_float(yes)", json!(1.0)),
        ("to_float(false)", json!(0.0)),
        ("to_float(yes) / 2", json!(0.5)),
        ("to_int(yes)", json!(1)),
    ] {
        for program in [
            format!("stream S = E\n    .emit(x: {read})\n"),
            format!("fn f(s: str, none: str, yes: bool):\n    return {read}\nstream S = E\n    .emit(x: f(s, none, yes))\n"),
        ] {
            let fields = "\"s\": \"a\u{e9}b\", \"none\": \"\", \"yes\": true";
            assert_eq!(
                results(&program, &[("E", fields)]),
                [json!({ "x": value })],
                "{program}"
            );
        }
    }
}

/// `b[i]` is the event of the closure `b` that `i` gives.
#[test]
fn an_index_picks_an_event_of_a_closure_alike() {
    let program = "event A:\n    v: int\nevent B:\n    v: int\nevent C:\n    at: float\n\n\
                   stream S = A as a\n    -> all B as b\n    -> C as c\n    \
                   .emit(v: b[c.at].v, whole: get(b[c.at], \"v\"))\n";
    let of = |v: i64| json!({"v": v, "whole": v});
    for (at, wanted) in [
        ("1", [json!({}), of(2)]),
        ("1.0", [json!({}), of(2)]),
        ("-1.0", [of(1), of(2)]),
        ("0.5", [json!({}), json!({})]),
        ("1e300", [json!({}), json!({})]),
    ] {
        let at = format!("\"at\": {at}");
        let events = [
            ("A", "\"v\": 0"),
            ("B", "\"v\": 1"),
            ("B", "\"v\": 2"),
            ("C", &*at),
        ];
        assert_eq!(results(program, &events), wanted, "{at}");
    }
}

/// The programs that write `number` in `place`: itself, by a constant that
/// holds it, by arithmetic on one, and by an entry of one.
fn written(place: &str, number: &str) -> [String; 4] {
    ["(NUMBER)", "N", "(N * 1)", "AT[0]"].map(|by| {
        format!(
            "{TYPES}const N: float = {number}\nconst AT: [float] = [{number}]\n\
             stream S = E\n    .emit(x: {})\n",
            place.replace('I', by).replace("NUMBER", number)
        )
    })
}

/// A number that the program writes there is read alike, and one that equals
/// no integer is refused at load, once.
#[test]
fn a_number_written_there_equals_an_integer_or_is_refused() {
    let event = event("0");
    let events = [("E", event.as_str())];
    for (place, value) in places() {
        let with_a_fraction = truncates(place).then_some("2.5");
        for number in ["2", "2.0"].into_iter().chain(with_a_fraction) {
            for program in written(place, number) {
                assert_eq!(
                    results(&program, &events),
                    [json!({ "x": value })],
                    "{program}"
                );
            }
        }
        for number in ["2.5", "-0.5", "1.0e300"] {
            if truncates(place) && number != "1.0e300" {
                continue;
            }
            for program in written(place, number) {
                check_refused(&program, "17:5", "E062", &["has no value: "]);
                assert_eq!(
                    refused(&program).matches(": error[").count(),
                    1,
                    "{program}"
                );
            }
        }
    }
}

#[test]
fn the_refusal_says_the_number_and_what_reads_it() {
    for (read, number, takes) in [
        (
            "xs[2.5]",
            "2.5",
            "an index is an integer, or in a map a text",
        ),
        (
            "s[-0.5]",
            "-0.5",
            "an index is an integer, or in a map a text",
        ),
        (
            "xs[N - 1]",
            "N - 1",
            "an index is an integer, or in a map a text",
        ),
        (
            "range(0, 5.0e300 / 2)",
            "5.0e300 / 2",
            "`range` takes an integer",
        ),
        ("rank.round(N)", "N", "`round` takes an integer"),
        (
            "substring(s, 1.0e300, 2)",
            "1.0e300",
            "`substring` takes an integer",
        ),
        ("get(xs, 0.5)", "0.5", "`get` takes an integer"),
        ("xs.set(0.5, 1)", "0.5", "`set` takes an integer"),
        ("n & 1.5", "1.5", "`&` takes two integers"),
        ("N >> n", "N", "`>>` takes two integers"),
        ("~(N + 1)", "N + 1", "`~` takes an integer"),
    ] {
        let program = format!("{TYPES}const N: float = 2.5\nstream S = E\n    .emit(x: {read})\n");
        let says = format!("`{read}` has no value: `{number}` is no 64-bit integer, and {takes}");
        let hint = "write an integer, here or in the constant that gives this value";
        check_refused(&program, "16:5", "E062", &[&says, hint]);
    }
    for (read, why) in [
        ("3 & 1.5", "the bit operators take two integers"),
        ("~2.5", "`~` takes an integer"),
        ("1 << 64.0", "an integer shifts by 0 to 63 places"),
        ("3.0 << 62", "the result is past the 64-bit integers"),
    ] {
        let program = format!("{TYPES}stream S = E\n    .emit(x: {read})\n");
        check_refused(
            &program,
            "15:5",
            "E062",
            &[&format!("`{read}` has no value: {why}")],
        );
    }
    // An argument with a name is refused for its name, and for that alone.
    let named = format!("{TYPES}stream S = E\n    .emit(x: round(n: 1, x: 2.5))\n");
    check_refused(&named, "15:5", "E051", &["`n:`"]);
    assert_eq!(refused(&named).matches(": error[").count(), 1, "{named}");
}

/// Wherever the expression stands.
#[test]
fn it_is_refused_in_every_place_an_expression_has() {
    for (ops, place) in [
        (
            "stream S = E\n    .where(xs[2.5] > 1)\n    .emit(n: n)\n",
            "15:5",
        ),
        (
            "stream S = E as a\n    -> E where xs[2.5] > a.n as b\n    .emit(n: b.n)\n",
            "15:5",
        ),
        (
            "stream S = E\n    .window(2)\n    .aggregate(x: sum(n & 1.5))\n    .emit(x: x)\n",
            "16:5",
        ),
        (
            "fn at(xs: [int]):\n    return xs[2.5]\nstream S = E\n    .emit(x: at(xs))\n",
            "15:5",
        ),
        ("stream S = E\n    .emit(x: xs.map(x => x & 1.5))\n", "15:5"),
        (
            "stream S = E\n    .emit(x: if n > 1 then xs[1.5] else 0)\n",
            "15:5",
        ),
    ] {
        let program = format!("{TYPES}{ops}");
        check_refused(&program, place, "E062", &["is no 64-bit integer"]);
    }
}

/// A `for` over a number counts from 0 to the integer it equals. Over one
/// that equals none it runs no pass, and is counted. A bound of `range` is
/// truncated.
#[test]
fn a_loop_counts_to_an_integer() {
    let program = |to: &str| {
        format!(
            "const N: float = 2\nfn passes(m: float):\n    var n = 0\n    for i in {to}:\n        \
             n := n + 1\n    return n\nstream S = E\n    .emit(x: passes(m))\n"
        )
    };
    let two = [("E", r#""m": 2"#)];
    for to in [
        "2", "2.0", "N", "N * 1", "m", "range(m)", "0..m", "0..2.5", "0..N",
    ] {
        assert_eq!(results(&program(to), &two), [json!({"x": 2})], "{to}");
    }
    let none = [("E", r#""m": 2.5"#), ("E", r#""m": 1e300"#)];
    for (to, of_the_first, without) in [("m", 0, 2), ("range(m)", 2, 1), ("range(0, m)", 2, 1)] {
        let (emits, losses) = given(&program(to), &none);
        let passes = emits.iter().map(|emit| emit.to_json()["x"].clone());
        assert_eq!(passes.collect::<Vec<_>>(), [of_the_first, 0], "{to}");
        assert_eq!(losses.statements_without_value, without, "{to}");
    }
    for to in ["2.5", "N / 4", "-0.5"] {
        let says = format!(
            "`for i in {to}` runs no pass: `{to}` is no 64-bit integer, and a loop counts to one"
        );
        let hint = "write an integer, here or in the constant that gives this value";
        check_refused(&program(to), "4:5", "E062", &[&says, hint]);
    }
}

/// A window counts an integer of events, and slides by one.
#[test]
fn a_window_counts_an_integer_of_events() {
    let program = |window: &str| {
        format!(
            "const N: float = 2\nstream S = E\n    {window}\n    .aggregate(x: sum(n))\n    \
             .emit(x: x)\n"
        )
    };
    let events = [
        ("E", r#""n": 1"#),
        ("E", r#""n": 2"#),
        ("E", r#""n": 4"#),
        ("E", r#""n": 8"#),
    ];
    for window in [
        ".window(2)",
        ".window(2.0)",
        ".window(N)",
        ".window(4 / N)",
        ".window(N, sliding: N)",
        ".window(2, sliding: 2.0)",
    ] {
        let sums = [json!({"x": 3.0}), json!({"x": 12.0})];
        assert_eq!(results(&program(window), &events), sums, "{window}");
    }
    for (window, code, says) in [
        (
            ".window(2.5)",
            "E061",
            "`.window(2.5)`: a number with no unit",
        ),
        (
            ".window(N / 4)",
            "E061",
            "`.window(N / 4)`: a number with no unit",
        ),
        (
            ".window(-N)",
            "E013",
            "window size must be positive, got -2",
        ),
        (".window(1.0e300)", "E061", "a number with no unit"),
        (
            ".window(4, sliding: 2.5)",
            "E013",
            "`.window(N, sliding: 2.5)`",
        ),
        (
            ".window(4, sliding: 1m)",
            "E013",
            "`.window(N, sliding: 1m)`",
        ),
    ] {
        check_refused(&program(window), "3:5", code, &[says]);
    }
}

/// A slice and a range `a..b` cut the fraction of a bound, arithmetic gives
/// an integer or not, and a function of the program takes what it declares,
/// whatever built-in has its name.
#[test]
fn what_has_a_value_loads_and_gives_it() {
    let event = event("0.5");
    for (read, gives) in [
        ("xs[1.5:2.5]", json!([20])),
        ("xs[0.5:]", json!([10, 20, 30, 40])),
        ("0..2.5", json!([0, 1])),
        ("xs[5 / 2]", json!(30)),
        ("xs[2 * 0.5]", json!(20)),
        ("xs[2 * rank]", json!(20)),
        ("round(rank, 1)", json!(0.5)),
        ("substring(s, 2.5)", json!([2.5])),
    ] {
        let program = format!(
            "{TYPES}fn substring(s: str, n: float):\n    return [n]\n\
             stream S = E\n    .emit(x: {read})\n"
        );
        let given = results(&program, &[("E", &event)]);
        assert_eq!(given, [json!({ "x": gives })], "{program}");
    }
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
    // Each event has the fields of those above it: 1,000,000 at most in all.
    let field = |i| format!("    x{i}: float\n");
    let fields: String = (0..1_000).map(field).collect();
    let mut program = format!("event A:\n{fields}");
    for i in 1..=1_001 {
        let _ = write!(program, "event B{i} extends A:\n    y: float\n");
    }
    let says = "the events declared up to 'B1001' have more than 1000000 fields from those \
                they extend";
    let hint = "extend one with fewer fields";
    check_refused(&program, "3002:1", "E021", &[says, hint]);
    // It extends an event, one that the program declares.
    let nothing = "event A extends B:\n    x: int\nstream S = A\n    .emit(x: x)\n";
    let says = "event 'A' extends `B`, which no `event` declares";
    check_refused(nothing, "1:1", "E021", &[says]);
}
