//! What a constant holds, and what is said of one that holds nothing where
//! something reads it.
//!
//! The value of a `let` or a `const` made of literals, of other constants and
//! of operators is worked out when the program is read, and stands in the place
//! of its name (`constants.rs` of `varpulis-parser`). The first test here gives
//! each operator the same operands in a constant, where that value is written
//! and in the body of a function, which the evaluator computes: the three say
//! the same. The others read a constant that is computed otherwise wherever a
//! program may write a value, and declare constants in each order.

mod common;

use std::collections::BTreeMap;

use common::{
    check_gives, check_refused, check_warned, emitted, given, refused, results, Events, DECLARED,
    EVENTS,
};
use serde_json::{json, Value};
use varpulis_engine::{CompileOptions, Program, TimerClock};

/// Operands of every kind, those at the ends of the integers among them.
const OPERANDS: &[&str] = &[
    "null",
    "true",
    "false",
    "0",
    "3",
    "-2",
    "9223372036854775807",
    "9007199254740993",
    "9007199254740992.0",
    "9223372036854775808.0",
    "2.5",
    "3.0",
    "-0.5",
    "\"\"",
    "\"abc\"",
    "\"b\"",
    "5s",
    "2m",
    "@2026-12-01",
    "[]",
    "[1, 2.0, \"b\"]",
    "{a: 3}",
    "(1..4)",
];

/// Operations on two values, `x` and `y`.
const OPERATIONS: &[&str] = &[
    "x + y",
    "x - y",
    "x * y",
    "x / y",
    "x % y",
    "x ** y",
    "x == y",
    "x != y",
    "x < y",
    "x <= y",
    "x > y",
    "x >= y",
    "x in y",
    "x not in y",
    "x and y",
    "x or y",
    "x ?? y",
    "x & y",
    "x | y",
    "x ^ y",
    "x << y",
    "x >> y",
    "x..y",
    "x..=y",
    "x in y..3",
    "3 in x..=y",
    "x[y]",
    "x[y:]",
    "x[:y]",
    "x[y:2]",
    "if x then y else 1",
    "[x, y]",
    "{a: x, b: y}",
    "{a: x}.a == y",
];

/// Operations on one value.
const OF_ONE: &[&str] = &[
    "-x",
    "~x",
    "not x",
    "x is null",
    "x is not null",
    "x.a",
    "x?.a",
    "x.b",
    "x[0]",
    "x[-1]",
    "x[:]",
    "not (x in [3, \"b\"])",
    "[x][0]",
    "{a: x}[\"a\"]",
];

/// The errors of `program`, each by its line; none when it loads.
fn errors(program: &str) -> BTreeMap<usize, String> {
    let error = match Program::check(program) {
        Ok(()) => return BTreeMap::new(),
        Err(error) => error.to_string(),
    };
    let of_a_line = |said: &str| {
        let (line, said) = said.split_once(':')?;
        Some((line.parse().ok()?, said.split_once("error[")?.1.to_string()))
    };
    let errors: BTreeMap<_, _> = error.lines().filter_map(of_a_line).collect();
    assert!(!errors.is_empty(), "{program}\n{error}");
    errors
}

/// The kind of a value and the value.
type Given = (Value, Value);

/// What the field `x` of the one result of `program` holds: pairs of a kind and
/// a value, and `null` for what has none.
fn pairs(program: &str) -> Vec<Option<Given>> {
    let given = results(program, &EVENTS[..1]).remove(0);
    let pairs = given["x"].as_array().expect("a list").iter();
    pairs
        .map(|pair| Some((pair.get(0)?.clone(), pair.get(1)?.clone())))
        .collect()
}

/// What `operation` gives on each of `operands` in the body of a function.
fn evaluated(operation: &str, operands: &[(&str, &str)]) -> Vec<Option<Given>> {
    let operands: Vec<_> = operands
        .iter()
        .map(|(x, y)| format!("[{x}, {y}]"))
        .collect();
    pairs(&format!(
        "fn f(x: any, y: any) -> any:\n    return {operation}\n\
         fn both(of: any) -> any:\n    let given = f(of[0], of[1])\n    \
         return [type_of(given), given] ?? null\n\
         stream S = A\n    .emit(x: [{}].map(of => both(of)))\n",
        operands.join(", ")
    ))
}

/// What a constant that holds each of `written` gives, or its error.
fn held(written: &[String]) -> Vec<Result<Given, String>> {
    let declared: Vec<_> = written
        .iter()
        .enumerate()
        .map(|(i, written)| format!("const c{i} = {written}\n"))
        .collect();
    let names: Vec<_> = (0..written.len()).map(|i| format!("c{i}")).collect();
    let mut errors = errors(&format!(
        "{}stream S = A\n    .emit(x: [{}])\n",
        declared.concat(),
        names.join(", ")
    ));
    let (mut constants, mut read) = (String::new(), Vec::new());
    for (i, declared) in declared.iter().enumerate() {
        if !errors.contains_key(&(i + 1)) {
            constants.push_str(declared);
            read.push(format!("[type_of(c{i}), c{i}]"));
        }
    }
    let read = read.join(", ");
    let mut given = pairs(&format!(
        "{constants}stream S = A\n    .emit(x: [{read}])\n"
    ))
    .into_iter();
    (1..=written.len())
        .map(|line| match errors.remove(&line) {
            Some(error) => Err(error),
            None => Ok(given.next().flatten().expect("a constant has a value")),
        })
        .collect()
}

/// The error of each of `written` where a stream of its own gives it.
fn errors_there(written: &[&String]) -> Vec<Option<String>> {
    let streams: Vec<_> = written
        .iter()
        .enumerate()
        .map(|(i, written)| format!("stream T{i} = A .emit(x: {written})\n"))
        .collect();
    let mut errors = errors(&streams.concat());
    (1..=written.len())
        .map(|line| errors.remove(&line))
        .collect()
}

/// `operation` on `x` and `y`, written in their places.
fn written(operation: &str, x: &str, y: &str) -> String {
    let (mut written, mut word) = (String::new(), String::new());
    for c in operation.chars().chain([' ']) {
        if c.is_alphanumeric() || c == '_' {
            word.push(c);
            continue;
        }
        match word.as_str() {
            "x" => written.push_str(&format!("({x})")),
            "y" => written.push_str(&format!("({y})")),
            other => written.push_str(other),
        }
        word.clear();
        written.push(c);
    }
    written.trim_end().to_string()
}

/// A constant holds what the evaluator gives its expression. It is refused when
/// the evaluator gives it no value, and where the expression itself is refused,
/// written in the place of the constant.
#[test]
fn a_constant_holds_what_its_expression_gives() {
    let mut without = 0;
    for operation in OPERATIONS.iter().chain(OF_ONE) {
        let two = OPERATIONS.contains(operation);
        let ys = if two { OPERANDS } else { &OPERANDS[..1] };
        // A list longer than one may be ends the evaluation of the event.
        let too_long =
            |(x, y): &(&str, &str)| operation.starts_with("x..") && y.len() > 15 && x != y;
        let operands = OPERANDS
            .iter()
            .flat_map(|x| ys.iter().map(move |y| (*x, *y)));
        let operands: Vec<_> = operands.filter(|pair| !too_long(pair)).collect();
        let written: Vec<_> = operands
            .iter()
            .map(|(x, y)| written(operation, x, y))
            .collect();
        let mut valued = Vec::new();
        let all = evaluated(operation, &operands).into_iter();
        for ((written, evaluated), held) in written.iter().zip(all).zip(held(&written)) {
            match (held, evaluated) {
                (Err(error), None) => {
                    assert!(error.starts_with("E06"), "{written}\n{error}");
                    without += 1;
                }
                (Err(error), Some(_)) => valued.push((written, Some(error))),
                (Ok(held), evaluated) => {
                    assert_eq!(Some(held), evaluated, "{written}");
                    valued.push((written, None));
                }
            }
        }
        // An entry is its value where a stream reads it, and a declaration is
        // quoted as it is written.
        let said = |error: Option<String>| match error {
            Some(error) if operation.starts_with("{a: x}.a") => Some(error[..4].to_string()),
            error => error,
        };
        let (written, errors): (Vec<_>, Vec<_>) = valued.into_iter().unzip();
        for ((written, error), there) in written.iter().zip(errors).zip(errors_there(&written)) {
            assert_eq!(said(error), said(there), "{written}");
        }
    }
    assert!(without > 5_000, "{without}");
}

/// A number looked up in a range is found where it is found in the list of the
/// same integers.
#[test]
fn a_range_holds_what_its_list_holds() {
    let ends = [
        "-3",
        "0",
        "2",
        "5",
        "2.0",
        "2.5",
        "null",
        "\"a\"",
        "9223372036854775807",
    ];
    let mut program = String::from(
        "fn f(x: any, a: any, b: any) -> any:\n    return x in a..b\n\
         fn g(x: any, a: any, b: any) -> any:\n    let list = a..b\n    return x in list\n\
         fn h(x: any, a: any, b: any) -> any:\n    return x not in a..=b\n\
         fn i(x: any, a: any, b: any) -> any:\n    let list = a..=b\n    return x not in list\n\
         stream S = A\n    .emit(none: 0",
    );
    let mut asked = 0;
    for x in [
        "-3", "0", "1", "2", "5", "2.0", "2.5", "-0.0", "1.0e300", "null", "true", "\"2\"", "[2]",
        "{a: 2}", "2s",
    ] {
        for a in ends {
            for b in ends {
                // Past what a list may hold.
                if b.len() > 4 && a.len() < 4 {
                    continue;
                }
                for f in ["f", "g", "h", "i"] {
                    program.push_str(&format!(", {f}{asked}: {f}({x}, {a}, {b})"));
                }
                asked += 1;
            }
        }
    }
    program.push_str(")\n");
    let given = results(&program, &EVENTS[..1]).remove(0);
    let of = |f: &str, n: usize| given.get(format!("{f}{n}"));
    let mut found = 0;
    for n in 0..asked {
        assert_eq!(of("f", n), of("g", n), "{n}\n{program}");
        assert_eq!(of("h", n), of("i", n), "{n}\n{program}");
        found += usize::from(of("f", n) == Some(&json!(true)));
    }
    assert!(found > 20, "{found} of {asked}");
}

/// Whatever is looked up in a range, on an event and in a constant, it is by
/// the two ends, however far apart they are: a list of what is between them
/// would take all that an event may compute.
#[test]
fn a_range_of_any_width_is_read_by_its_two_ends() {
    const LAST: i64 = i64::MAX;
    let program = |x: &str| {
        format!(
            "const HELD = [{x} in 1..{LAST}, {x} not in -{LAST}..=4]\n\
             fn f(x: any, low: any, high: any) -> any:\n    \
             return [x in low..high, x not in -high..=low + 3]\n\
             stream S = A\n    .emit(x: f({x}, 1, {LAST}), y: HELD)\n"
        )
    };
    for (x, found, not_found) in [
        ("5", true, true),
        ("4", true, false),
        ("0", false, false),
        ("5.0", true, true),
        ("4.0", true, false),
        ("5.5", false, true),
        ("9.0e18", true, true),
        ("1.0e300", false, true),
        ("null", false, true),
        ("true", false, true),
        ("\"5\"", false, true),
        ("[5]", false, true),
        ("{a: 5}", false, true),
        // A duration and a date are read as their milliseconds.
        ("5s", true, true),
        ("4ms", true, false),
        ("1500us", false, true),
        ("@2026-12-01", true, true),
    ] {
        let (program, both) = (program(x), json!([found, not_found]));
        let given = vec![json!({ "x": both, "y": both })];
        assert_eq!(results(&program, &EVENTS[..1]), given, "{x}");
        assert_eq!(emitted(&program, &EVENTS[..1]).1.calls_cut, 0, "{x}");
    }
    // A field declared `float` that holds a whole number, and one that the
    // event does not have: no answer.
    let typed = "event P:\n    v: float\n    w: float\n\
                 stream S = P\n    .where(v in 1000..2000000)\n    \
                 .emit(v: v, w: w in 1000..2000000)\n";
    let events: Events<'_> = &[("P", r#""v": 2500"#), ("P", r#""v": 2500.5"#)];
    assert_eq!(results(typed, events), vec![json!({ "v": 2500.0 })]);
}

/// Constants are declared in any order, and each may read any other.
#[test]
fn a_constant_reads_another_wherever_it_is_declared() {
    let declarations = [
        "const total = part * 2 + 1\n",
        "let part = limits[\"low\"] + 1\n",
        "const limits = {low: base, high: 9}\n",
        "let base: int = if strict then 2 else 5\n",
        "const strict = 1 > 2\n",
    ];
    let stream = "stream S = A\n    .where(total > 12)\n    .emit(x: total)\n";
    for turn in 0..declarations.len() {
        let (after, before) = declarations.split_at(turn);
        let above = format!("{}{}{stream}", before.concat(), after.concat());
        check_gives(&above, &json!(13));
        let around = format!("{}{stream}{}", after.concat(), before.concat());
        check_gives(&around, &json!(13));
    }
    // What a `var` starts with, and what a `:=` gives it, is one of them.
    let var = "var last = total\nlast := total + part\n";
    check_gives(
        &format!("{var}{stream}{}", declarations.concat()),
        &json!(13),
    );
}

/// A chain of constants, each reading the next one, or an entry of it, is gone
/// through once.
#[test]
fn a_long_chain_of_constants_ends() {
    for (next, last, read, gives) in [
        ("@ + 1", "0", "c0", json!(5_000)),
        ("[@[0]]", "[7]", "c0[0]", json!(7)),
        ("[[@[0][0], 1]]", "[[7]]", "c0[0][0]", json!(7)),
        ("{a: @.a, b: 1}", "{a: [7]}", "c0.a[0]", json!(7)),
        ("{a: [@?.a[-1]]}", "{a: [7]}", "c0[\"a\"][0]", json!(7)),
    ] {
        let mut program = format!("stream S = A\n    .emit(x: {read})\n");
        for i in 0..5_000 {
            let next = next.replace('@', &format!("c{}", i + 1));
            program.push_str(&format!("const c{i} = {next}\n"));
        }
        check_gives(&format!("{program}const c5000 = {last}\n"), &gives);
        // The last one reads the first.
        let error = refused(&format!("{program}const c5000 = c0\n"));
        assert_eq!(error.matches("error[").count(), 1, "{error}");
        assert!(error.contains("error[E055]"), "{error}");
    }
}

/// A constant that is computed is refused where it is declared, once, and what
/// its hint says to write gives the program its value.
#[test]
fn a_constant_without_a_value_is_refused_at_its_declaration() {
    let read = "stream S = A\n    .where(v > low)\n    .emit(x: low)\n";
    // The declarations, the place of the error, its code, what it says, and,
    // where a declaration is written anew as its hint says, what `low` is.
    type Row<'a> = (
        &'a str,
        &'a str,
        &'a str,
        &'a [&'a str],
        Option<(&'a str, &'a str, Value)>,
    );
    let rows: &[Row<'_>] = &[
        (
            "const low = max(1, 2)\n",
            "1:1",
            "E055",
            &[
                "`low` has no value where it is read: it is computed by `max(1, 2)`, and a constant \
                 is made of literals, of other constants and of operators",
                "hint: write its value in its declaration, or the expression where `low` is read",
            ],
            Some(("max(1, 2)", "2", json!(2))),
        ),
        (
            "let low = 1 + max(1, 2) * 1\n",
            "1:1",
            "E055",
            &["it is computed by `max(1, 2)`"],
            Some(("max(1, 2)", "2", json!(3))),
        ),
        // The one to change is another.
        (
            "let half = max(1, 2)\nlet low = half * 2\n",
            "1:1",
            "E055",
            &["`half` has no value where it is read: it is computed by `max(1, 2)`"],
            Some(("max(1, 2)", "2", json!(4))),
        ),
        (
            "var base = 2\nconst low = base + 1\n",
            "2:1",
            "E055",
            &[
                "`low` has no value where it is read: it reads `base`, a `var`, whose value can \
                 change",
                "hint: declare `let base = ...`",
            ],
            Some(("var base", "let base", json!(3))),
        ),
        (
            "const base = 2\nconst low = bas + 1\n",
            "2:1",
            "E055",
            &[
                "it reads `bas`, which nothing declares",
                "hint: a declaration reads constants, and no field: declare `bas`; did you mean \
                 'base'?",
            ],
            Some(("bas +", "base +", json!(3))),
        ),
        (
            "const low = S.x\n",
            "1:1",
            "E055",
            &[
                "it reads `S`, which is no constant",
                "hint: a declaration reads constants alone: write its value",
            ],
            Some(("S.x", "3", json!(3))),
        ),
        (
            "const low = high - 1\nconst high = low + 1\n",
            "1:1",
            "E055",
            &[
                "`low` has no value where it is read: it reads itself, through `high`",
                "hint: write the value of one of them",
            ],
            Some(("low + 1", "3", json!(2))),
        ),
        (
            "const low = low\n",
            "1:1",
            "E055",
            &["it reads itself", "hint: write its value"],
            Some(("= low", "= 1", json!(1))),
        ),
        (
            "const low = [1, 2][5]\n",
            "1:1",
            "E062",
            &[
                "`[1, 2][5]` has no value",
                "hint: an index is a place in a list or a text, from 0",
            ],
            Some(("[5]", "[1]", json!(2))),
        ),
        // Each of its steps has a value, or it has none.
        (
            "const low = (9223372036854775807 + 1) / 2\n",
            "1:1",
            "E062",
            &["`9223372036854775807 + 1` has no value: the result is past the 64-bit integers"],
            Some(("9223372036854775807 + 1", "8", json!(4))),
        ),
        (
            "const low = (10s - 20s) / 5s\n",
            "1:1",
            "E062",
            &["`10s - 20s` has no value", "the result is not below zero"],
            Some(("10s - 20s", "20s - 10s", json!(2.0))),
        ),
        (
            "const low = {a: 1, b: [1, 2][5]}.a\n",
            "1:1",
            "E062",
            &["`[1, 2][5]` has no value"],
            Some(("[5]", "[0]", json!(1))),
        ),
        (
            "const low = {a: 1}.b\n",
            "1:1",
            "E062",
            &["`{\"a\": 1}.b` has no value", "hint: a map has a value for its keys alone"],
            Some((".b", ".a", json!(1))),
        ),
        (
            "const low = x => x + 1\n",
            "1:1",
            "E055",
            &["`low` has no value where it is read: it is a lambda", "`fn low(x: int) -> int:`"],
            None,
        ),
    ];
    for (declared, place, code, says, followed) in rows {
        let program = format!("{declared}{read}");
        check_refused(&program, place, code, says);
        assert_eq!(refused(&program).matches("error[").count(), 1, "{program}");
        // Whatever reads it, and however often.
        let many = format!("{program}{}", read.replace("S =", "T ="));
        assert_eq!(refused(&many).matches("error[").count(), 1, "{program}");
        if let Some((old, new, low)) = followed {
            assert_eq!(declared.matches(old).count(), 1, "{declared}");
            check_gives(&format!("{}{read}", declared.replace(old, new)), low);
        }
        // A `const` that nothing reads may be computed, or have no value but
        // by an operation on numbers, refused wherever it is written.
        let of_numbers = declared.contains("low = (");
        if declared.starts_with("const") && !declared.contains("low = low") && !of_numbers {
            let unread = declared.replace("let ", "const ");
            let program = format!("{unread}stream S = A\n    .emit(x: v)\n");
            check_gives(&program, &json!(5.0));
        }
    }
}

/// A `let` whose expression has no value is refused, whether anything reads it
/// or not: the engine gives it one when the program loads.
#[test]
fn a_let_without_a_value_is_refused_when_nothing_reads_it() {
    for (value, says) in [
        ("[1, 2][5]", "`[1, 2][5]` has no value"),
        ("{a: 1}.b", "`{\"a\": 1}.b` has no value"),
        ("\"abc\"[7]", "`\"abc\"[7]` has no value"),
    ] {
        let program = format!("let low = {value}\nstream S = A\n    .emit(x: v)\n");
        check_refused(&program, "1:1", "E062", &[says]);
        assert_eq!(refused(&program).matches("error[").count(), 1, "{program}");
        check_gives(&program.replace("let", "const"), &json!(5.0));
    }
}

/// A message quotes the first 160 characters of a value, which may hold thousands,
/// and a constant by its name.
#[test]
fn a_message_cuts_a_long_value() {
    let list = format!("[{}]", vec!["12345"; 2_000].join(", "));
    let text = format!("\"{}\"", "abcde".repeat(2_000));
    let window = |of: &str| {
        format!("stream S = A\n    .window({of})\n    .aggregate(x: count())\n    .emit(x: x)\n")
    };
    let says = |program: &str, code: &str| {
        let error = refused(program);
        assert!(
            error.contains(&format!("error[{code}]")),
            "{code}\n{error:.2000}"
        );
        let quoted = error.split('`').skip(1).step_by(2);
        let longest = quoted.map(|part| part.chars().count()).max();
        assert!(longest <= Some(163), "{code} {longest:?}\n{error:.2000}");
        error
    };
    let count = "fn count_of(xs: [int]) -> int:\n    return len(xs)\n";
    for (code, program) in [
        ("E060", "stream S = A\n    .where(@)\n    .emit(x: v)\n"),
        (
            "E061",
            "stream S = A as a -> B as b\n    .within(@)\n    .emit(x: 1)\n",
        ),
        (
            "E061",
            "connector M = nats(url: \"nats://h\", topic: [@])\n",
        ),
        (
            "E062",
            "stream S = A\n    .where(count_of(xs) - @ > 1)\n    .emit(x: v)\n",
        ),
        (
            "E064",
            "stream S = A\n    .where(@ == null)\n    .emit(x: v)\n",
        ),
        ("E013", &window("5, sliding: @")),
        ("E080", &window("5, lag: @")),
        ("E081", &window("5").replace("count()", "percentile(v, @)")),
    ] {
        for value in [&list, &text] {
            let error = says(&format!("{count}{}", program.replace('@', value)), code);
            assert!(error.contains("...`"), "{code}\n{error:.2000}");
            let named = program.replace('@', "K");
            let error = says(&format!("const K = {value}\n{count}{named}"), code);
            assert!(error.contains('K'), "{code}\n{error:.2000}");
            assert!(!error.contains(&value[..12]), "{code}\n{error:.2000}");
        }
    }
    for value in [&list, &text] {
        let declared = format!("const K: bool = {value}\nstream S = A\n    .emit(x: v)\n");
        let error = says(&declared, "E018");
        assert!(error.contains("...`"), "{error:.2000}");
    }
}

/// A constant that holds a lambda is said once, where it is read and where it is
/// called, and what the hint says to write has a value.
#[test]
fn a_constant_that_holds_a_lambda_is_said_once() {
    let program =
        |declared: &str, read: &str| format!("{declared}stream S = A\n    .emit(x: {read})\n");
    let declared = "const twice = x => x * 2\n";
    let function = "`fn twice(x: int) -> int:`";
    for (read, place, code, says) in [
        (
            "xs.map(twice)",
            "1:1",
            "E055",
            "write the lambda in the `.map()` or the `.filter()`",
        ),
        (
            "len(xs.filter(twice))",
            "1:1",
            "E055",
            "write the lambda in the `.map()`",
        ),
        ("twice", "1:1", "E055", function),
        ("twice(v)", "3:5", "E050", function),
    ] {
        let program = program(declared, read);
        check_refused(&program, place, code, &[says]);
        assert_eq!(refused(&program).matches("error[").count(), 1, "{program}");
    }
    check_gives(&program("", "xs.map(x => x * 2)"), &json!([2, 4, 6]));
    let function = "fn twice(x: float) -> float:\n    return x * 2\n";
    check_gives(&program(function, "twice(v)"), &json!(10.0));
}

/// A stream reads no `var`: neither its first value nor the last it is given. A
/// name that the event may carry is a field, warned about.
#[test]
fn a_stream_reads_no_value_of_a_var() {
    for declared in ["var limit = 3\n", "var limit = 100\nlimit := 3\n"] {
        for (read, results) in [
            (".where(v > limit)\n    .emit(x: v)\n", 0),
            (".where(v < limit)\n    .emit(x: v)\n", 0),
            (".where(limit is null)\n    .emit(x: v)\n", 2),
            (".where(v > limit ?? 6)\n    .emit(x: v)\n", 1),
        ] {
            let program = format!("{declared}stream S = merge(A, B)\n    {read}");
            let line = declared.lines().count() + 2;
            let says = "`limit` has no value here unless the event carries a field `limit`";
            check_warned(&program, &format!("{line}:5"), "W055", &[says]);
            let given = given(&program, &EVENTS[..2]).0;
            assert_eq!(given.len(), results, "{program}\n{given:?}");
        }
        let program = format!("{declared}stream S = A\n    .emit(x: limit)\n");
        assert_eq!(results(&program, &EVENTS[..1]), [json!({})], "{program}");
        // Over the results of a stream, which hold none, it is refused.
        let given = "stream T = A\n    .emit(v: v)\nstream S = T\n    .where(v > limit)\n";
        let line = declared.lines().count() + 4;
        let says = "hint: a stream reads no `var`";
        check_refused(
            &format!("{declared}{given}"),
            &format!("{line}:5"),
            "E055",
            &[says],
        );
    }
}

/// The engine computes each `let`, `var` and `:=` in their order: one that reads
/// a name without a value yet is refused.
#[test]
fn a_declaration_computed_at_load_reads_what_is_above_it() {
    let stream = "stream S = A\n    .emit(x: v)\n";
    for (declared, place, says) in [
        (
            "let b = a + 1\nlet a = max(1, 2)\n",
            "1:1",
            [
                "`b` is computed when the program loads, and reads `a`, which has its value further \
                 down",
                "hint: write `a` above it",
            ],
        ),
        (
            "const a = max(1, 2)\nvar b = a + 1\n",
            "2:1",
            [
                "`b` is computed when the program loads, and reads `a`, a `const` that is not \
                 computed then",
                "hint: declare `let a = ...` above it, or write the value of `a`",
            ],
        ),
        (
            "var b = 1\nb := nobody\n",
            "2:1",
            [
                "`b` is computed when the program loads, and reads `nobody`, which nothing declares",
                "hint: a declaration reads constants, and no field: declare `nobody`",
            ],
        ),
        (
            "let b = S.x\n",
            "1:1",
            [
                "`b` is computed when the program loads, and reads `S`, which is no constant",
                "hint: a declaration reads constants alone: write its value",
            ],
        ),
        (
            "let b = c + max(1, 2)\nlet c = b\n",
            "1:1",
            ["reads itself, through `c`", "write the value of one of them"],
        ),
    ] {
        let program = format!("{declared}{stream}");
        check_refused(&program, place, "E061", &says);
        assert_eq!(refused(&program).matches("error[").count(), 1, "{program}");
    }
    for fine in [
        "let a = max(1, 2)\nlet b = a + 1\nvar c = b * a\nc := c + b\n",
        "let b = a + 1\nlet a = 2\n",
        "var b = a + 1\nconst a = 2\n",
        "y := 5\ny := y + 1\n",
    ] {
        check_gives(&format!("{fine}{stream}"), &json!(5.0));
    }
}

/// Every place where a program writes a value: the value that stands there, one
/// that a call computes, and the program, `@` standing for it.
const PLACES: &[(&str, &str, &str)] = &[
    ("5", "max(1, 5)", "stream S = A\n    .where(v < @ + 1)\n    .emit(x: v)\n"),
    ("5", "max(1, 5)", "stream S = A where v < @ + 1 as a\n    .emit(x: a.v)\n"),
    (
        "5",
        "max(1, 5)",
        "stream S = A as a -> B where v > @ as b\n    .within(1m)\n    .emit(x: b.v)\n",
    ),
    (
        "5",
        "max(1, 5)",
        "stream S = sequence(a: A, b: B where v > @)\n    .within(1m)\n    .emit(x: b.v)\n",
    ),
    (
        "5",
        "max(1, 5)",
        "stream S = A as a -> C as c\n    .not(B where v < @)\n    .within(1m)\n    .emit(x: c.v)\n",
    ),
    (
        "5",
        "max(1, 5)",
        "stream S = A as a -> C as c\n    .within(1m)\n    .where(a.v + c.v > @)\n    .emit(x: c.v)\n",
    ),
    (
        "5",
        "max(1, 5)",
        "pattern P = A as a -> B where v > @ as b within 1m\nstream S = P\n    .emit(x: b.v)\n",
    ),
    ("5", "max(1, 5)", "stream S = merge(stream L = A.where(v < @ + 1), D)\n    .emit(x: v)\n"),
    (
        "\"a\"",
        "lower(\"A\")",
        "stream S = join(A, C)\n    .on(A.k == C.k)\n    .window(1m)\n    .where(A.k == @)\n    \
         .emit(x: A.v)\n",
    ),
    ("5", "max(1, 5)", "stream S = A\n    .emit(x: @)\n"),
    ("{a: 5}", "first([{\"a\": 5}])", "stream S = A\n    .emit(x: @.a)\n"),
    ("{a: 5}", "first([{\"a\": 5}])", "stream S = A\n    .emit(x: @[\"a\"], y: @?.a)\n"),
    ("[5, 6]", "sort([6, 5])", "stream S = A\n    .emit(x: @[1:], y: len(@))\n"),
    ("5", "max(1, 5)", "stream S = A\n    .select(x: @ * 2)\n    .emit(x: x)\n"),
    ("5", "max(1, 5)", "stream S = A\n    .select(v, @)\n    .emit(x: v)\n"),
    ("5", "max(1, 5)", "stream S = A\n    .emit(x: xs.map(e => e + @))\n"),
    ("5", "max(1, 5)", "stream S = A\n    .emit(x: xs.map(e => { let y = @\n e + y }))\n"),
    ("5", "max(1, 5)", "stream S = A\n    .print(@)\n    .emit(x: v)\n"),
    ("\"w\"", "lower(\"W\")", "stream S = A\n    .log(message: @, data: @)\n    .emit(x: v)\n"),
    (
        "5",
        "max(1, 5)",
        "stream S = merge(A, B)\n    .window(2)\n    .aggregate(x: sum(v * @))\n    .emit(x: x)\n",
    ),
    (
        "5",
        "max(1, 5)",
        "stream S = merge(A, B)\n    .window(2)\n    .aggregate(x: sum(v) + @)\n    .emit(x: x)\n",
    ),
    (
        "5",
        "max(1, 5)",
        "stream S = merge(A, B)\n    .window(2)\n    .aggregate(x: @, n: count())\n    .emit(x: x)\n",
    ),
    (
        "0.5",
        "max(0.5, 0.2)",
        "stream S = merge(A, B)\n    .window(2)\n    .aggregate(x: percentile(v, @))\n    .emit(x: x)\n",
    ),
    (
        "5",
        "max(1, 5)",
        "stream S = merge(A, B)\n    .window(2)\n    .aggregate(x: ema(v, @))\n    .emit(x: x)\n",
    ),
    (
        "5",
        "max(1, 5)",
        "stream S = merge(A, B)\n    .window(2)\n    .aggregate(x: sum(v))\n    .having(x > @)\n    \
         .emit(x: x)\n",
    ),
    ("2", "max(1, 2)", "stream S = B\n    .window(@)\n    .aggregate(x: sum(v))\n"),
    ("2", "max(1, 2)", "stream S = B\n    .window(2, sliding: @)\n    .aggregate(x: sum(v))\n"),
    ("1m", "max(5s, 1m)", "stream S = B\n    .window(@)\n    .aggregate(x: sum(v))\n"),
    ("1m", "max(5s, 1m)", "stream S = B\n    .window(2m, sliding: @)\n    .aggregate(x: sum(v))\n"),
    ("1m", "max(5s, 1m)", "stream S = B\n    .window(session: @)\n    .aggregate(x: sum(v))\n"),
    (
        "1m",
        "max(5s, 1m)",
        "stream S = join(A, C)\n    .on(A.k == C.k)\n    .window(1h, lag: @)\n    .emit(x: A.v)\n",
    ),
    ("1m", "max(5s, 1m)", "stream S = A as a -> B as b\n    .within(@)\n    .emit(x: b.v)\n"),
    (
        "1m",
        "max(5s, 1m)",
        "pattern P = A as a -> B as b within @\nstream S = P\n    .emit(x: b.v)\n",
    ),
    ("1m", "max(5s, 1m)", "stream S = B\n    .watermark(out_of_order: @)\n    .emit(x: v)\n"),
    (
        "2",
        "max(1, 2)",
        "stream S = B\n    .window(2)\n    .pattern(p: events => events.len() == @)\n    \
         .emit(x: 1)\n",
    ),
    (
        "5",
        "max(1, 5)",
        "fn f(v: float):\n    emit Note(x: v)\nstream S = A\n    .process(f(@))\n",
    ),
    (
        "5",
        "max(1, 5)",
        "fn f(v: float) -> float:\n    return v + @\nstream S = A\n    .emit(x: f(v))\n",
    ),
    (
        "5",
        "max(1, 5)",
        "fn f(v: float) -> float:\n    let y = @\n    if v > @:\n        return y\n    return v + y\n\
         stream S = A\n    .emit(x: f(v))\n",
    ),
    (
        "5",
        "max(1, 5)",
        "fn f(v: float):\n    emit Note(x: @)\nstream S = A\n    .process(f(v))\n",
    ),
    (
        "5",
        "max(1, 5)",
        "fn f(v: float):\n    emit Note(x: v)\nstream S = A\n    .process(f(v))\n    \
         .where(x < @ + 1)\n    .emit(x: x)\n",
    ),
    (
        "[1, 2]",
        "sort([2, 1])",
        "fn f() -> int:\n    var n = 0\n    for i in @:\n        n := n + i\n    return n\n\
         stream S = A\n    .emit(x: f())\n",
    ),
    // A line that says what the function is for, and computes nothing.
    (
        "\"a\"",
        "lower(\"A\")",
        "fn f(v: float) -> float:\n    @\n    return v\nstream S = A\n    .emit(x: f(v))\n",
    ),
    ("5", "max(1, 5)", "stream S = A\n    .alert(message: \"over {@}\")\n    .emit(x: v)\n"),
    ("5", "max(1, 5)", "let y = @ + 1\nstream S = A\n    .emit(x: y)\n"),
    (
        "\"nats://h\"",
        "lower(\"NATS://H\")",
        "connector M = nats(url: @)\nstream S = A\n    .emit(x: v)\n    .to(M)\n",
    ),
    (
        "\"t\"",
        "lower(\"T\")",
        "connector M = nats(url: \"nats://h\")\nstream S = A\n    .emit(x: v)\n    \
         .to(M, topic: \"out.\" + @)\n",
    ),
    (
        "\"t\"",
        "lower(\"T\")",
        "connector M = nats(url: \"nats://h\")\nstream S = A.from(M, topic: @)\n    .emit(x: v)\n",
    ),
];

/// The ways that a program gives a value, `@`, to a constant, and what reads it.
const FORMS: &[(&str, &str)] = &[
    ("const K = @\n", "K"),
    ("let K = @\n", "K"),
    ("const K = [null, @][1]\n", "K"),
    ("let K = if N is null then @ else 0\nconst N = null\n", "K"),
    ("const K = J\nconst J = @\n", "K"),
    ("const K = {here: @, there: 0}\n", "K.here"),
    ("const K = [{here: @}]\n", "K[-1][\"here\"]"),
    // An entry, or an item, that is a constant itself.
    ("const K = {here: J, there: 0}\nconst J = @\n", "K.here"),
    ("const K = [{here: J}]\nconst J = @\n", "K[-1][\"here\"]"),
    ("const K = {by: {here: J}}\nconst J = @\n", "K.by.here"),
    (
        "const K = HELD.here\nconst HELD = {here: J}\nconst J = @\n",
        "K",
    ),
    ("const J = @\n", "[J][0]"),
];

/// What `program` gives, with the topic of each result, its connectors and
/// what it lost.
fn whole(program: &str) -> String {
    let (emits, losses) = emitted(program, EVENTS);
    let shown = |e: &varpulis_engine::Emit| format!("{} {} {:?}", e.stream, e.to_json(), e.sink);
    let results: Vec<_> = emits.iter().map(shown).collect();
    let loaded = Program::compile(program).unwrap();
    let warnings = loaded.warnings().len();
    let connectors: Vec<_> = loaded
        .connectors()
        .iter()
        .map(|c| format!("{:?}", c.params))
        .collect();
    let topics: Vec<_> = loaded
        .sources()
        .iter()
        .map(|s| s.topic_override.clone())
        .collect();
    format!("{results:#?} {losses:?} {connectors:?} {topics:?} {warnings}")
}

/// In each place, a constant gives what its value gives there. One that a call
/// computes is refused at its declaration, once.
#[test]
fn every_place_reads_a_constant_as_its_value() {
    for (value, computed, program) in PLACES {
        for declared in ["", DECLARED] {
            // The keys of a join are declared in none of the types.
            if program.contains("join(") && !declared.is_empty() {
                continue;
            }
            // `.select(v, 5)` names nothing.
            let meant = program.replace(".select(v, @)", ".select(v, K: 5)");
            let meant = meant.replace('@', value).replace("{5}", "5");
            let meant = whole(&format!("{declared}{meant}"));
            let read = program.replace('@', "K");
            for (form, name) in FORMS {
                // A list of names, and a text that holds one, take no index.
                if name.len() > 1 && program.contains(".select(v, @)")
                    || name.contains('[') && program.contains("{@}")
                {
                    continue;
                }
                let form = form.replace('@', value);
                let read = program.replace('@', name);
                assert_eq!(
                    whole(&format!("{declared}{form}{read}")),
                    meant,
                    "{form}{read}"
                );
                assert_eq!(
                    whole(&format!("{declared}{read}{form}")),
                    meant,
                    "{read}{form}"
                );
            }
            for word in ["const", "let"] {
                // A `let` that is computed at load reads no such `const` (E061).
                if word == "const" && read.starts_with("let ") {
                    continue;
                }
                let source = format!("{declared}{word} K = {computed}\n{read}");
                let line = declared.lines().count() + 1;
                let says = format!("it is computed by `{computed}`");
                check_refused(&source, &format!("{line}:1"), "E055", &[&says]);
                assert_eq!(refused(&source).matches("error[").count(), 1, "{source}");
            }
        }
    }
}

/// What is refused of a value is refused of a constant that holds it, once, and
/// the message quotes what reads the constant.
#[test]
fn a_constant_is_refused_where_its_value_is() {
    for (value, code, reads) in [
        ("\"a\"", "E060", ".where(@)"),
        ("5", "E060", ".where(k == \"a\" or @)"),
        ("5", "E060", ".select(v, y: if @ then 1 else 0)"),
        ("0", "E062", ".where(1 / @ > v)"),
        ("true", "E062", ".where(len(k) > @)"),
        ("[1, 2]", "E062", ".where(@ - v > 0)"),
        ("\"5\"", "E062", ".where(len(k) == @)"),
        // On constants alone, and on a part of one.
        ("\"fast\"", "E062", ".where(@ > 1 or v > 1)"),
        (
            "\"fast\"",
            "E062",
            ".select(v, y: if not (1 < @) then 1 else 0)",
        ),
        ("[1, 2, 3]", "E062", ".where(v > @[1:])"),
    ] {
        let program = |form: &str, read: &str| {
            let reads = reads.replace('@', read);
            let form = form.replace('@', value);
            format!("{form}stream S = A\n    {reads}\n    .emit(x: v)\n")
        };
        for (form, name) in std::iter::once(&("", value)).chain(FORMS) {
            let source = program(form, name);
            let error = refused(&source);
            assert_eq!(error.matches("error[").count(), 1, "{source}\n{error}");
            let says = format!("error[{code}]");
            assert!(
                error.contains(&says) && error.contains(name),
                "{source}\n{error}"
            );
        }
    }
}

/// An entry of a constant is its value. One that the constant does not hold has
/// no value on any event: what reads it is refused, by the names written there.
#[test]
fn an_entry_that_a_constant_does_not_hold_is_refused() {
    let constants = "const LIMITS = {high: 7, low: 1, by: {eu: 3}}\nconst PORTS = [22, 443]\n";
    let near = "hint: its entries are `high, low, by`; did you mean 'high'?";
    let entries = "hint: its entries are `high, low, by`";
    for (path, says, hint) in [
        ("LIMITS.hig", "`LIMITS` has no entry `hig`", near),
        ("LIMITS[\"hig\"]", "`LIMITS` has no entry `hig`", near),
        ("LIMITS?.most", "`LIMITS` has no entry `most`", entries),
        (
            "LIMITS.by.fr",
            "`LIMITS.by` has no entry `fr`",
            "hint: its entries are `eu`",
        ),
        (
            "PORTS[9]",
            "`PORTS` holds 2 values",
            "hint: an index is a place in the list",
        ),
        (
            "PORTS.first",
            "`PORTS` is `[22, 443]`",
            "hint: a map has a value for its keys",
        ),
        (
            "LIMITS.high.x",
            "`LIMITS.high` is `7`",
            "hint: a map has a value for its keys",
        ),
        (
            "{high: 1}.hig",
            "`{\"high\": 1}` has no entry `hig`",
            "did you mean 'high'?",
        ),
    ] {
        for (place, read) in [
            ("4:5", "stream S = A\n    .where(v > @)\n    .emit(x: v)\n"),
            ("4:5", "stream S = A\n    .emit(x: @, y: v)\n"),
            ("4:5", "stream S = A\n    .emit(x: [v, abs(@ + 1)])\n"),
            ("3:1", "stream S = A where v > @ as a\n    .emit(x: a.v)\n"),
            (
                "3:1",
                "pattern P = A as a -> B where v > @ as b within 1m\n",
            ),
            (
                "5:5",
                "stream S = A as a -> B as b\n    .within(1m)\n    \
                 .where(b.v > a.v and b.v < @)\n    .emit(x: 1)\n",
            ),
            (
                "5:5",
                "stream S = A\n    .window(1)\n    .aggregate(x: sum(v * @))\n    .emit(x: x)\n",
            ),
        ] {
            let program = format!("{constants}{}", read.replace('@', path));
            let says = format!("`{path}` has no value: {says}");
            // The text of a map is written as one is printed.
            let says = says.replace("{high: 1}.", "{\"high\": 1}.");
            check_refused(&program, place, "E062", &[&says, hint]);
            assert_eq!(refused(&program).matches("error[").count(), 1, "{program}");
        }
    }
    // What is around it answers for one that is missing.
    let first = &EVENTS[..1];
    for (condition, holds) in [
        ("coalesce(LIMITS.zz, 1) == 1", true),
        ("(LIMITS.zz ?? 1) == 1", true),
        ("LIMITS.zz is null", true),
        ("LIMITS[\"zz\"] is not null", false),
        ("is_null(PORTS[9])", true),
        (
            "(if \"zz\" in LIMITS then LIMITS[\"zz\"] else 1) == 1",
            true,
        ),
        ("(if v > 100 then LIMITS.zz else 1) == 1", true),
        ("v < 100 or LIMITS.zz > 1", true),
        ("\"zz\" in LIMITS and LIMITS.zz > 5", false),
        ("not (LIMITS.zz > 5)", true),
        ("first_of(LIMITS.zz, v) == 5", true),
        ("FOUND == 0", true),
    ] {
        let program = format!(
            "const FOUND = if \"zz\" in LIMITS then LIMITS.zz else 0\n{}\
             fn first_of(x: any, y: any) -> any:\n    if x is null:\n        return y\n    \
             return x\nstream S = A\n    .where({condition})\n    .emit(x: v)\n",
            constants.replace("by:", "none: null, by:")
        );
        let given = results(&program, first).len();
        assert_eq!(given, usize::from(holds), "{program}");
    }
    // One that a constant holds stands where a literal alone does.
    let read_at_load = "const M = {wait: 1m, size: [1, 2], items: 3}\n\
                        stream S = A as a -> B as b\n    .within(M.wait)\n    .emit(x: M.len())\n\
                        stream W = B\n    .window(M.size[1], sliding: M[\"size\"][0])\n    \
                        .aggregate(x: sum(v))\n    .emit(x: x)\n";
    check_gives(read_at_load, &json!(3));
}

/// A quantile is worked out as the value of a constant is, and two integers
/// divide as integers: one that such a division leaves without its fraction is
/// refused, and what the hint says to write gives the one meant.
#[test]
fn a_quantile_keeps_its_fraction() {
    let program = |declared: &str, quantile: &str| {
        format!(
            "{declared}stream S = merge(A, B)\n    .window(3)\n    \
             .aggregate(x: percentile(v, {quantile}))\n    .emit(x: x)\n"
        )
    };
    // `v` is 5, 7 and 9.
    for (declared, quantile, says, meant) in [
        ("", "50 / 100", "`50 / 100` is 0", "50 / 100.0"),
        (
            "const PCT = 50\n",
            "PCT / 100",
            "`PCT / 100` is 0",
            "PCT / 100.0",
        ),
        (
            "const PCT = 50\nconst ALL = 100\n",
            "PCT / ALL",
            "`PCT / ALL` is 0",
            "PCT / 100.0",
        ),
        ("", "1 - 50 / 100", "`50 / 100` is 0", "50 / 100.0"),
        ("const Q = 50 / 100\n", "Q", "`50 / 100` is 0", "50 / 100.0"),
        (
            "const Q: float = 50 / 100\n",
            "Q",
            "`50 / 100` is 0",
            "50 / 100.0",
        ),
        (
            "const PCT = 50\nconst Q = PCT / 100\n",
            "Q",
            "`PCT / 100` is 0",
            "PCT / 100.0",
        ),
    ] {
        let program = program(declared, quantile);
        let line = declared.lines().count() + 3;
        let why = format!("{says}, since two integers divide as integers");
        let hint = format!("hint: write `{meant}`");
        check_refused(&program, &format!("{line}:5"), "E081", &[&why, &hint]);
        let written = meant
            .replace("100.0", "100")
            .replace("PCT / 100", "PCT / ALL");
        let written = if program.contains(&written) {
            written
        } else {
            meant.replace("100.0", "100")
        };
        check_gives(&program.replace(&written, meant), &json!(7.0));
    }
    for (declared, quantile, value) in [
        ("", "0", 5.0),
        ("", "1", 9.0),
        ("", "1 - 0.5", 7.0),
        ("", "100 / 100", 9.0),
        ("const LEAST = 0\n", "LEAST", 5.0),
        ("const Q = {half: 0.5}\n", "Q.half", 7.0),
        // The division is that of another constant of the stream.
        ("const Q = 0\nconst N = 1 / 2\n", "Q) + sum(N", 5.0),
    ] {
        check_gives(&program(declared, quantile), &json!(value));
    }
    for outside in ["95", "0 - 0.5", "1 + 0.5", "3 / 2.0", "\"0.5\"", "null"] {
        let says = "the quantile is a number from 0 to 1";
        check_refused(&program("", outside), "3:5", "E081", &[says]);
    }
}

/// Where a duration is read once, when the program loads, and the line that reads
/// it.
const DURATIONS: &[(&str, usize)] = &[
    ("stream S = A\n    .window({})\n    .aggregate(n: count())\n    .emit(n: n)\n", 2),
    ("stream S = A\n    .window(1m, sliding: {})\n    .aggregate(n: count())\n    .emit(n: n)\n", 2),
    ("stream S = A\n    .window(session: {})\n    .aggregate(n: count())\n    .emit(n: n)\n", 2),
    ("stream S = join(A, B).on(A.k == B.k)\n    .window(5s, lag: {})\n    .emit(a: A.v, b: B.v)\n", 2),
    ("stream S = A as a\n    -> B as b\n    .within({})\n    .emit(a: a.v, b: b.v)\n", 3),
    ("pattern P = A as a -> B as b within {}\nstream S = P\n    .emit(a: a.v, b: b.v)\n", 1),
    (
        "stream S = A\n    .watermark(out_of_order: {})\n    .window(10s)\n    \
         .aggregate(n: count())\n    .emit(n: n)\n",
        2,
    ),
    ("stream S = A\n    .allowed_lateness({})\n    .emit(v: v)\n", 2),
    ("stream S = timer({})\n    .emit(n: 1)\n", 1),
    ("stream S = timer(20s, initial_delay: {})\n    .emit(n: 1)\n", 1),
];

/// Two integers divide as integers where a duration or a count of events is read
/// once too. A division that leaves a fraction out there is said, written in place
/// or in the declaration of a constant, and what the hint says to write gives the
/// duration, or the count, that has it.
#[test]
fn a_fraction_left_out_of_what_is_read_at_load_is_said() {
    let options = CompileOptions::new().timer_clock(TimerClock::EventTime);
    let said = |program: &str| {
        let said = Program::check_with(program, &options);
        said.unwrap_or_else(|e| panic!("{program}\n{e}")).join("\n")
    };
    // The `A` of 23 comes 13 seconds late, and the `B` of 28 comes 14.
    let events = "A0 B12 A14 A26 A36 A23 A42 B28 A58".split(' ');
    let given = |program: &str| -> Vec<Value> {
        let mut loaded = Program::compile_with(program, &options).unwrap();
        let mut out = Vec::new();
        for (event_type, second) in events.clone().map(|event| event.split_at(1)) {
            let json = format!(
                r#"{{"@timestamp": "2026-12-22T10:00:{second:0>2}Z", "k": "a", "v": {second}}}"#
            );
            out.extend(loaded.feed_json(event_type, json.as_bytes()).unwrap());
        }
        out.extend(loaded.end_of_input().unwrap());
        out.retain(|emit| emit.stream == "S");
        out.iter().map(|emit| emit.to_json()).collect()
    };
    let counted = "stream S = A\n    .window({})\n    .aggregate(n: count())\n    .emit(n: n)\n";
    let slides = counted.replace("{}", "4, sliding: {}");
    let counts = [(counted, 2), (&*slides, 2)];
    // What is declared, what is read, and what the division there is.
    let durations = [
        ("", "3 / 2 * 10s", "`3 / 2` is 1"),
        ("const W = 3 / 2 * 10s\n", "W", "`3 / 2` is 1"),
        ("const N = 3\n", "N / 2 * 10s", "`N / 2` is 1"),
        ("const N = 3\nconst W = N / 2 * 10s\n", "W", "`N / 2` is 1"),
        ("", "10s + 1 / 2 * 10s", "`1 / 2` is 0"),
        ("", "9 / 2 / 3 * 10s", "`9 / 2 / 3` is 1"),
    ];
    let numbers = [
        ("", "3 / 2 * 2", "`3 / 2` is 1"),
        ("const W = 3 / 2 * 2\n", "W", "`3 / 2` is 1"),
        ("const N = 3\n", "N / 2 * 2", "`N / 2` is 1"),
    ];
    // Nothing is left out of these.
    let whole_durations = ["4 / 2 * 5s", "1m / 4", "10s * 3 / 2", "3 / 2.0 * 10s"];
    let whole_numbers = ["6 / 2", "3 / 2.0 * 2"];
    for (places, written, whole, is, has) in [
        (
            DURATIONS,
            &durations[..],
            &whole_durations[..],
            "10s",
            "15s",
        ),
        (&counts, &numbers[..], &whole_numbers[..], "2", "3"),
    ] {
        for (form, line) in places {
            let [now, meant] = [is, has].map(|value| given(&form.replace("{}", value)));
            assert_ne!(now, meant, "{form}");
            for value in whole {
                let program = form.replace("{}", value);
                assert_eq!(said(&program), "", "{program}");
            }
            for (declared, read, says) in written {
                let program = format!("{declared}{}", form.replace("{}", read));
                let warned = said(&program);
                let column = if *line == 1 { 1 } else { 5 };
                let at = format!(
                    "{}:{column}: warning[W063] `",
                    declared.lines().count() + line
                );
                assert!(warned.starts_with(&at), "{at}\n{program}\n{warned}");
                assert_eq!(warned.matches("warning[").count(), 1, "{program}\n{warned}");
                let says = format!("{says}, since two integers divide as integers\n");
                assert!(warned.contains(&says), "{says}\n{program}\n{warned}");
                assert_eq!(given(&program), now, "{program}");

                // The constant says what the division says in its place.
                let (others, whole) = declared
                    .split_once("const W = ")
                    .map_or((*declared, *read), |(others, whole)| (others, whole.trim()));
                let in_place = said(&format!("{others}{}", form.replace("{}", whole)));
                let told = |warned: &str| warned.split_once(": ").unwrap().1.to_string();
                assert_eq!(told(&warned), told(&in_place), "{program}");

                let hint = warned.split("hint: write `").nth(1).unwrap();
                let followed = program.replace(whole, hint.split('`').next().unwrap());
                assert_eq!(said(&followed), "", "{followed}");
                assert_eq!(given(&followed), meant, "{followed}");
            }
        }
    }
    // No window holds three events and a half.
    let warned = said(&counted.replace("{}", "7 / 2"));
    assert!(warned.contains("`7 / 2` is 3, "), "{warned}");
    assert!(warned.contains("hint: write `3` or `4`"), "{warned}");
}

/// Of the names that a constant and a result have, the text of an `.alert()`
/// tells as an expression does, and what has no value in one has none in it.
#[test]
fn the_text_of_an_alert_reads_a_constant_as_an_expression_does() {
    let consts = "const LIMIT = 5\nconst LIMITS = {high: 7}\nconst NOTE = \"see {v}\"\n";
    let program = |operators: &str, text: &str| {
        format!(
            "{consts}stream S = A\n    {operators}.alert(message: \"{text}\")\n    .emit(x: 1)\n"
        )
    };
    for operators in ["", ".select(v)\n    ", ".select(v, LIMIT: LIMIT)\n    "] {
        for text in ["{LIMIT} {v}", "{LIMITS.high} {timestamp}", "{ LIMIT } {}"] {
            let program = program(operators, text);
            let warned = Program::check_with_warnings(&program).unwrap();
            assert!(warned.is_empty(), "{program}\n{warned:?}");
            check_gives(&program, &json!(1));
        }
    }
    let given = ".select(LIMIT: v, v)\n    ";
    check_refused(
        &program(given, "over {LIMIT}"),
        "6:5",
        "E018",
        &["`LIMIT` says two things here: a constant, and what the `.select()` before gives"],
    );
    check_refused(
        &program("", "over {LIMITS.low}"),
        "5:5",
        "E055",
        &[
            "`{LIMITS.low}` has no value here: `LIMITS` is `{\"high\": 7}`",
            "hint: a map has a value for its keys, and nothing else has a value by a name",
        ],
    );
    check_refused(
        &program("", "{NOTE}: over"),
        "5:5",
        "E055",
        &[
            "`{NOTE}` has no value here: the text of `NOTE` names `{v}`, and what takes the place \
             of a name is not read again",
            "hint: write the text of `NOTE` in the message",
        ],
    );
    for wrong in ["{LIMIT}{LIMIT.x}", "{NOTE} {LIMIT}"] {
        assert_eq!(
            refused(&program("", wrong)).matches("error[").count(),
            1,
            "{wrong}"
        );
    }
}

/// A constant is of the type it is declared with, when it may be.
#[test]
fn a_constant_is_of_its_declared_type() {
    let program = |word: &str, ty: &str, value: &str| {
        format!(
            "type Level = int\ntype Site:\n    name: str\nevent A:\n    v: float\n{word} C: {ty} = \
             {value}\nstream S = A\n    .emit(x: v)\n"
        )
    };
    for (ty, value) in [
        ("int", "5"),
        ("float", "5"),
        ("int", "5.0"),
        ("duration", "5m"),
        ("duration", "\"5m\""),
        ("timestamp", "@2026-12-01"),
        ("timestamp", "\"2026-12-01\""),
        ("str", "\"a\""),
        ("bool", "1 > 2"),
        ("int?", "null"),
        ("int", "null"),
        ("[int]", "[1, 2]"),
        ("[int]", "1..4"),
        ("[float]", "1..4"),
        ("[[str]]", "[[], [\"a\"]]"),
        ("{str: int}", "{a: 1}"),
        ("Level", "5"),
        ("Site", "{name: \"eu\"}"),
        ("Nobody", "5"),
        ("any", "\"a\""),
    ] {
        for word in ["const", "let", "var"] {
            check_gives(&program(word, ty, value), &json!(5.0));
        }
    }
    for (ty, value, says) in [
        (
            "int",
            "\"1024\"",
            "`C` is declared `int`, and `\"1024\"` is no `int`",
        ),
        (
            "bool",
            "[1]",
            "`C` is declared `bool`, and `[1]` is no `bool`",
        ),
        (
            "str",
            "2 * 5",
            "`C` is declared `str`, and `10` is no `str`",
        ),
        ("[int]", "[1, \"a\"]", "is no `[int]`"),
        ("[int]", "5", "is no `[int]`"),
        // `5.0` is an integer, and a number with a fraction is none.
        ("int", "2.5", "`C` is declared `int`, and `2.5` is no `int`"),
        ("[int]", "[1, 2.5]", "is no `[int]`"),
        (
            "Level",
            "5 / 2.0",
            "`C` is declared `Level`, and `2.5` is no `Level`",
        ),
        ("{str: int}", "{a: \"b\"}", "is no `{str: int}`"),
        (
            "Level",
            "\"high\"",
            "`C` is declared `Level`, and `\"high\"` is no `Level`",
        ),
        ("duration", "true", "is no `duration`"),
        ("float?", "\"a\"", "is no `float?`"),
    ] {
        for word in ["const", "let"] {
            let program = program(word, ty, value);
            check_refused(
                &program,
                "6:1",
                "E018",
                &[says, "hint: write a value of that type"],
            );
            // What it would be in a `var`, whose value may change.
            check_gives(
                &program
                    .replace("const C", "var C")
                    .replace("let C", "var C"),
                &json!(5.0),
            );
        }
    }
}

/// A `sequence(...)` step reads both sides of an `or`, which is of its
/// condition, and a constant in it.
#[test]
fn a_named_step_reads_its_whole_condition() {
    let events: Events<'_> = &[
        ("A", r#""v": 1.0"#),
        ("B", r#""v": 7.0"#),
        ("A", r#""v": 1.0"#),
        ("B", r#""v": 2.0"#),
        ("A", r#""v": 1.0"#),
        ("B", r#""v": 9.0"#),
    ];
    let of = |condition: &str| {
        let program = format!(
            "const HIGH = 9\nstream S = sequence(a: A, b: B where {condition})\n    .within(1m)\n    \
             .emit(x: b.v)\n"
        );
        let gives = results(&program, events);
        gives
            .iter()
            .map(|given| given["x"].as_f64().unwrap())
            .collect::<Vec<_>>()
    };
    let seven_and_nine = of("(v == 7 or v == HIGH)");
    assert!(!seven_and_nine.is_empty());
    assert_eq!(of("v == 7 or v == HIGH"), seven_and_nine);
    assert_eq!(of("v in [7, HIGH]"), seven_and_nine);
    assert_eq!(of("v in 3..=HIGH"), seven_and_nine);
    assert_eq!(of("not v < 3"), seven_and_nine);
    assert_eq!(of("(v ?? 0) > 3"), seven_and_nine);
}
