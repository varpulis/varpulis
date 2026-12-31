//! What a program writes has an effect, or the program does not load. The
//! message says what does nothing, and its hint, followed, gives what was
//! meant.
//!
//! A condition or an operand that is neither true nor false, an operation
//! that has a value on no event, a statement of a function whose value
//! nothing reads, a name that says two things: each is refused where it is
//! written, and beside each refusal stands the nearest program that works.
//! That no event makes such a writing do something is checked on the engine
//! itself, in `varpulis-runtime` (`idle_writings_tests.rs`).

mod common;

use common::{
    check_gives, check_refused, check_warned, followed, refused, results, warnings, Events,
    DECLARED, EVENTS,
};
use serde_json::{json, Value};
use varpulis_engine::Program;

/// A condition, or an operand, that is neither true nor false.
const NO_TRUTH: &str = "E060";
/// An operation that has no value.
const NO_VALUE: &str = "E062";
/// A statement of a function that does nothing.
const DOES_NOTHING: &str = "E019";
/// One name for two things.
const ONE_NAME: &str = "E018";

const WHERE: &str = "stream S = A\n    .where(@)\n    .emit(x: v)\n";
const EMIT: &str = "stream S = A\n    .emit(x: @)\n";
const MATCH: &str = "stream S = A as a -> C as c\n    .within(1m)\n    .where(@)\n    \
                     .emit(x: c.v)\n";

/// A program with `@` for what is written, which does nothing; the place of
/// the error and what it says; and the value `x` of the last result once its
/// hint is followed.
type Row<'a> = (&'a str, &'a str, &'a str, &'a [&'a str], Value);

/// `program` has one error.
fn once(program: &str) {
    let error = refused(program);
    assert_eq!(error.matches("error[").count(), 1, "{program}\n{error}");
}

fn check(code: &str, rows: &[Row<'_>]) {
    for (program, written, place, says, gives) in rows {
        let program = program.replace('@', written);
        check_refused(&program, place, code, says);
        once(&program);
        check_gives(&followed(&program, written), gives);
    }
}

/// `program` loads with nothing to say of it, and gives `x`.
fn check_fair(program: &str, gives: &Value) {
    let warned = warnings(program);
    assert!(warned.is_empty(), "{program}\n{warned:#?}");
    check_gives(program, gives);
}

/// `and` and `or` join conditions: one operand for each value it is compared
/// with, or a list of them.
#[test]
fn an_operand_is_true_or_false() {
    check(
        NO_TRUTH,
        &[
            (
                WHERE,
                r#"s == "abc" or "def""#,
                "2:5",
                &[
                    "`\"def\"` is a string, neither true nor false: `or` reads it as false",
                    "hint: write `s in [\"abc\", \"def\"]`",
                ],
                json!(5.0),
            ),
            (
                WHERE,
                r#"s != "x" and "y""#,
                "2:5",
                &[
                    "`\"y\"` is a string, neither true nor false: `and` reads it as false",
                    "hint: write `s not in [\"x\", \"y\"]`",
                ],
                json!(5.0),
            ),
            (
                WHERE,
                "v == 5 or 7 or 9",
                "2:5",
                &["`7` is a number", "hint: write `v in [5, 7, 9]`"],
                json!(5.0),
            ),
            (
                WHERE,
                "v > 9 or 2",
                "2:5",
                &["`2` is a number", "hint: write `v > 9 or v > 2`"],
                json!(5.0),
            ),
            (
                WHERE,
                r#"s in ("abc" or "def")"#,
                "2:5",
                &[
                    "`\"abc\"` is a string",
                    "hint: write `s in [\"abc\", \"def\"]`",
                ],
                json!(5.0),
            ),
            (
                WHERE,
                r#"s == ("abc" or "def")"#,
                "2:5",
                &[
                    "`\"abc\"` is a string",
                    "hint: write `s in [\"abc\", \"def\"]`",
                ],
                json!(5.0),
            ),
            (
                WHERE,
                "v > 1 and len(xs)",
                "2:5",
                &[
                    "`len(xs)` is a number, neither true nor false: `and` reads it as false",
                    "hint: write a test of it: `len(xs) > 0`",
                ],
                json!(5.0),
            ),
            (
                WHERE,
                "v > 1 or null",
                "2:5",
                &[
                    "`null` is neither true nor false: `or` reads it as false",
                    "hint: write `v > 1 or v is null`",
                ],
                json!(5.0),
            ),
            (
                WHERE,
                "null and v > 1",
                "2:5",
                &[
                    "`null` is neither",
                    "`and` reads it as false",
                    "hint: write `x is null`",
                ],
                json!(5.0),
            ),
        ],
    );
    // Of another kind than the value before it: a test of something else.
    let or = |operand: &str| WHERE.replace('@', &format!("v > 9 or {operand}"));
    let says = [
        "`\"abc\"` is a string",
        "hint: write a test of it: `x == \"abc\"`",
    ];
    check_refused(&or("\"abc\""), "2:5", NO_TRUTH, &says);
    check_gives(&or("s == \"abc\""), &json!(5.0));
    // A value, where another stands in for one that is missing.
    check(
        NO_TRUTH,
        &[(
            EMIT,
            r#"nick or "unknown""#,
            "2:5",
            &[
                "`\"unknown\"` is a string, neither true nor false: `or` reads it as false",
                "hint: write `coalesce(nick, \"unknown\")`",
            ],
            json!("unknown"),
        )],
    );
}

/// `not` of a value that is always there has none. Of one that an event may
/// not carry, it is true on those events, and a warning says so.
#[test]
fn a_not_is_of_a_condition() {
    for (written, says, hint) in [
        ("not \"abc\"", "`\"abc\"` is a string", "`x != \"abc\"`"),
        ("not [1, 2]", "`[1, 2]` is a list", "`x not in [1, 2]`"),
    ] {
        let program = WHERE.replace('@', written);
        let says = format!("{says}, neither true nor false: `not` of it has no value");
        let hint = format!("hint: write a test of it: {hint}");
        check_refused(&program, "2:5", NO_TRUTH, &[&says, &hint]);
        once(&program);
    }
    check_fair(&WHERE.replace('@', "not null"), &json!(5.0));
    let missing = WHERE.replace('@', "not len(zs)");
    check_warned(
        &missing,
        "2:5",
        "W060",
        &[
            "`not len(zs)` is true where `len(zs)` has no value, and has none itself on every \
             other event",
            "hint: write a test of it: `len(zs) == 0`",
        ],
    );
    check_gives(&missing, &json!(5.0));
    // Two of the five events carry no `xs`.
    let every = "stream S = merge(A, B, C, D)\n    .where(not len(xs))\n    .emit(x: v)\n";
    assert_eq!(results(every, EVENTS).len(), 2);
    check_fair(&WHERE.replace('@', "not (len(xs) > 9)"), &json!(5.0));
}

/// The `where` of a source, of a `->` and of a `.not()` takes what a
/// `.where()` takes, a list included: the hint is the same.
#[test]
fn a_hint_is_the_same_in_the_condition_of_a_step() {
    check(
        NO_TRUTH,
        &[
            (
                "stream S = A where @ as a\n    .emit(x: a.v)\n",
                r#"s == "def" or "abc""#,
                "1:1",
                &["hint: write `s in [\"def\", \"abc\"]`"],
                json!(5.0),
            ),
            (
                "stream S = A as a -> C where @ as c\n    .within(1m)\n    .emit(x: c.v)\n",
                "v != 3 and 4",
                "1:19",
                &["hint: write `v not in [3, 4]`"],
                json!(1.0),
            ),
            (
                "stream S = A as a -> C as c\n    .not(D where @)\n    .within(1m)\n    \
                 .emit(x: c.v)\n",
                "v == 5 or 7",
                "2:5",
                &["hint: write `v in [5, 7]`"],
                json!(1.0),
            ),
        ],
    );
}

/// What stands for each kind of value, and its name in a message.
const KINDS: &[(&str, &str)] = &[
    ("\"a\"", "a string"),
    ("7", "a number"),
    ("2.5", "a number"),
    ("[1]", "a list"),
    ("{a: 1}", "a map"),
    ("5m", "a duration"),
    ("@2026-01-01", "a timestamp"),
    // A number beside a date is one of milliseconds, and gives a date.
    ("v + 1", "a number or a timestamp"),
    ("v * 2", "a number or a duration"),
    ("lower(s)", "a string"),
    ("split(s, \"b\")", "a list"),
    ("xs[1:]", "a string or a list"),
    ("xs.map(e => e + 1)", "a list"),
    ("timestamp", "a number"),
    ("if v > 1 then 1 else 0", "a number"),
    ("coalesce(5, \"a\")", "a number or a string"),
    ("(1..5)", "a list"),
    ("(e => e > 1)", "a lambda"),
];

#[test]
fn a_message_names_the_kind_of_the_value() {
    for (written, kind) in KINDS {
        let operand = WHERE.replace('@', &format!("v > 1 and ({written})"));
        let says = format!("is {kind}, neither true nor false: `and` reads it as false");
        check_refused(&operand, "2:5", NO_TRUTH, &[&says]);
        once(&operand);
        let whole = WHERE.replace('@', written);
        let says = format!("is {kind}, neither true nor false: the `.where()` never holds");
        check_refused(&whole, "2:5", NO_TRUTH, &[&says]);
        once(&whole);
    }
}

/// The sum and the difference of two numbers are a number, and a field declared one is a
/// number there: a string beside it gives nothing. Of a field that nothing declares, the
/// sum may be a date.
#[test]
fn a_sum_of_two_numbers_is_a_number() {
    let declared = "type Port = int?\nevent A:\n    s: str\n    n: int\n    x: float\n    \
                    port: Port\n\n";
    let program = |sum: &str| format!("stream S = A\n    .emit(x: \"to \" + lower(s) + ({sum}))\n");
    for sum in ["1 + n", "x - n", "port + 1", "n + x - 1", "len(s) + n"] {
        let says = format!("`{sum}` is a number, where `+` takes");
        let program = format!("{declared}{}", program(sum));
        check_refused(&program, "9:5", NO_VALUE, &[&says]);
    }
    Program::compile(&program("1 + n")).unwrap();
}

/// Each place where a condition is written: a program with `@` for it, the
/// place of its error, how the message names it, and what the program gives
/// when the condition is on a list that is there.
const CONDITIONS: &[(&str, &str, &str, f64)] = &[
    (WHERE, "2:5", "the `.where()`", 5.0),
    (
        "stream S = A\n    .window(1)\n    .aggregate(x: last(v), xs: last(xs))\n    \
         .having(@)\n    .emit(x: x)\n",
        "4:5",
        "the `.having()`",
        5.0,
    ),
    (
        "stream S = A where @ as a\n    .emit(x: a.v)\n",
        "1:1",
        "the `where` of 'A'",
        5.0,
    ),
    (
        "stream S = A as a -> B where @ as b\n    .within(1m)\n    .emit(x: b.v)\n",
        "1:19",
        "the `where` of step 'B'",
        7.0,
    ),
    (
        "stream S = A as a\n    -> B as b\n    .where(@)\n    -> C as c\n    .within(1m)\n    \
         .emit(x: b.v)\n",
        "3:5",
        "the `.where()` after step 'B'",
        7.0,
    ),
    (
        "stream S = sequence(a: A, b: B where @)\n    .within(1m)\n    .emit(x: b.v)\n",
        "1:1",
        "the `where` of step 'B'",
        7.0,
    ),
    (
        "pattern P = A as a -> B where @ as b within 1m\nstream S = P\n    .emit(x: b.v)\n",
        "1:1",
        "the `where` of step 'B'",
        7.0,
    ),
    (
        "stream S = A as a -> C as c\n    .not(D where @)\n    .within(1m)\n    .emit(x: c.v)\n",
        "2:5",
        "the `where` of `.not(D)`",
        1.0,
    ),
    (
        "stream S = merge(stream L = A.where(@), stream R = C.where(v > 8))\n    .emit(x: v)\n",
        "1:1",
        "the `.where()` of a branch",
        5.0,
    ),
    (
        "fn f(xs: [int]) -> float:\n    if @:\n        return 1.0\n    return 0.0\n\
         stream S = A\n    .emit(x: f(xs))\n",
        "2:5",
        "the `if`",
        1.0,
    ),
    (
        "fn f(xs: [int]) -> float:\n    if xs is null:\n        return 2.0\n    elif @:\n        \
         return 1.0\n    return 0.0\nstream S = A\n    .emit(x: f(xs))\n",
        "2:5",
        "the `elif`",
        1.0,
    ),
    (
        "fn f(xs: [int]) -> float:\n    while @:\n        return 1.0\n    return 0.0\n\
         stream S = A\n    .emit(x: f(xs))\n",
        "2:5",
        "the `while`",
        1.0,
    ),
    (
        "stream S = A\n    .emit(x: if @ then 1.0 else 0.0)\n",
        "2:5",
        "the `if`",
        1.0,
    ),
];

#[test]
fn a_condition_is_true_or_false_wherever_it_is_written() {
    for (written, place, named, gives) in CONDITIONS {
        let program = written.replace('@', "len(xs)");
        let says = format!("`len(xs)` is a number, neither true nor false: {named} never holds");
        let hint = "hint: write a test of it: `len(xs) > 0`";
        check_refused(&program, place, NO_TRUTH, &[&says, hint]);
        once(&program);
        check_gives(&followed(&program, "len(xs)"), &json!(gives));
        let program = written.replace('@', "null");
        let says = format!("`null` is neither true nor false: {named} never holds");
        check_refused(
            &program,
            place,
            NO_TRUTH,
            &[&says, "hint: write `x is null`"],
        );
        once(&program);
    }
    // A lambda takes a parameter that nothing gives it.
    check_refused(
        &WHERE.replace('@', "e => e > 5"),
        "2:5",
        NO_TRUTH,
        &[
            "`e => e > 5` is a lambda, neither true nor false: the `.where()` never holds",
            "hint: write the condition alone, on the fields of the event",
        ],
    );
    // The condition of a lambda: an element is kept when it is true.
    check(
        NO_TRUTH,
        &[(
            "stream S = A\n    .emit(x: xs.filter(e => @))\n",
            "e - 1",
            "2:5",
            &[
                "`e - 1` is a number or a timestamp, neither true nor false: the `.filter()` \
                 never holds",
                "hint: write a test of it: `e - 1 > 0`",
            ],
            json!([2, 3]),
        )],
    );
    check_refused(
        "stream S = A\n    .pattern(p: events => len(events))\n    .emit(x: v)\n",
        "2:5",
        NO_TRUTH,
        &["`len(events)` is a number", "the `.pattern()` never holds"],
    );
}

/// Each place where an expression is written that is no condition.
const VALUES: &[&str] = &[
    "stream S = A\n    .emit(x: @)\n",
    "stream S = A\n    .select(x: @)\n",
    "stream S = A\n    .print(@)\n    .emit(x: v)\n",
    "stream S = A\n    .log(message: \"m\", data: @)\n    .emit(x: v)\n",
    "stream S = A\n    .tap(log: @)\n    .emit(x: v)\n",
    "fn f(v: float):\n    emit Note(x: v)\nstream S = A\n    .process(f(@))\n",
    "fn f(k: bool) -> any:\n    return @\n",
    "fn f(k: bool) -> any:\n    @\n",
    "fn f(k: bool) -> any:\n    let y = @\n    return y\n",
    "fn f(k: bool) -> any:\n    var y = 1\n    y := @\n    return y\n",
    "fn f(k: bool):\n    emit Note(x: @)\n",
    "stream S = A\n    .emit(x: coalesce(w, @))\n",
    "stream S = A\n    .emit(x: [1, @])\n",
    "stream S = A\n    .emit(x: {a: @})\n",
    "stream S = A\n    .emit(x: xs.map(e => @))\n",
    "stream S = A\n    .emit(x: xs.map(e => { let y = @\n y }))\n",
    "stream S = A\n    .emit(x: if v > 1 then @ else false)\n",
    "stream S = A\n    .emit(x: not (@))\n",
    "stream S = A\n    .emit(x: (@) == true)\n",
    "var xs = null\nlet y = @\n",
    "const Y = @\n",
    "var xs = null\nvar y = @\n",
];

#[test]
fn an_operand_is_looked_at_wherever_it_is_written() {
    let written = "xs is null and \"denied\"";
    let says = "`\"denied\"` is a string, neither true nor false: `and` reads it as false";
    let conditions = CONDITIONS.iter().map(|(program, ..)| *program);
    for program in VALUES.iter().copied().chain(conditions) {
        let program = program.replace('@', written);
        let error = refused(&program);
        assert!(error.contains("error[E060]"), "{program}\n{error}");
        assert_eq!(error.matches(says).count(), 1, "{program}\n{error}");
        once(&program);
    }
}

/// An operation on values it does not take has no value on any event.
#[test]
fn an_operation_takes_the_values_it_is_given() {
    let takes = "takes two numbers, two strings, two durations or two timestamps";
    check(
        NO_VALUE,
        &[
            (
                WHERE,
                "(v > 1) & (w > 1)",
                "2:5",
                &[
                    "`v > 1` is true or false and `w > 1` is true or false, where `&` takes two \
                     integers",
                    "hint: write `v > 1 and w > 1`",
                ],
                json!(5.0),
            ),
            (
                WHERE,
                "(v > 9) | (w > 1)",
                "2:5",
                &[
                    "where `|` takes two integers",
                    "hint: write `v > 9 or w > 1`",
                ],
                json!(5.0),
            ),
            (
                WHERE,
                "(1 < v) < 10",
                "2:5",
                &[
                    "`1 < v` is true or false and `10` is a number",
                    takes,
                    "hint: write `1 < v and v < 10`",
                ],
                json!(5.0),
            ),
            (
                WHERE,
                "v in 5",
                "2:5",
                &[
                    "`v in 5` has no value: `5` is a number, where `in` looks in a list, or for a \
                     string in a map or a string",
                    "hint: write `v == 5`",
                ],
                json!(5.0),
            ),
            (
                WHERE,
                "len(xs) > \"2\"",
                "2:5",
                &[
                    "`len(xs)` is a number and `\"2\"` is a string, where `>`",
                    "hint: write `len(xs) > 2`",
                ],
                json!(5.0),
            ),
            // The same on every event.
            (
                WHERE,
                "len(xs) == \"3\"",
                "2:5",
                &[
                    "`len(xs) == \"3\"` is true on no event: `len(xs)` is a number and `\"3\"` is a \
                     string",
                    "hint: write `len(xs) == 3`",
                ],
                json!(5.0),
            ),
            (
                WHERE,
                "len(xs) in [\"3\", \"4\"]",
                "2:5",
                &[
                    "`len(xs) in [\"3\", \"4\"]` is true on no event: `len(xs)` is a number and each \
                     value of `[\"3\", \"4\"]` is a string",
                    "hint: write `len(xs) in [3, 4]`",
                ],
                json!(5.0),
            ),
            (
                WHERE,
                "len(xs) not in [\"4\"]",
                "2:5",
                &["is true on every event", "hint: write `len(xs) not in [4]`"],
                json!(5.0),
            ),
            (
                EMIT,
                "\"seen \" + len(xs)",
                "2:5",
                &[
                    "where `+` takes two numbers, two durations or two strings",
                    "hint: write `\"seen \" + to_string(len(xs))`",
                ],
                json!("seen 3"),
            ),
            (
                EMIT,
                "~(v > 9)",
                "2:5",
                &[
                    "`v > 9` is true or false, where `~` takes an integer",
                    "hint: write `not v > 9`",
                ],
                json!(true),
            ),
            (
                "stream S = A\n    .window(1)\n    .aggregate(x: @)\n    .emit(x: x)\n",
                "sum(v > 3)",
                "3:5",
                &[
                    "`sum(v > 3)` has no value: `v > 3` is true or false, where `sum` takes \
                     numbers",
                    "hint: `sum(if v > 3 then 1 else 0)` counts the events where it holds",
                ],
                json!(1.0),
            ),
        ],
    );
    let refused_alone: &[(&str, &[&str])] = &[
        (
            "(v > 1) + (w > 1)",
            &["where `+`", "hint: `if v > 1 then 1 else 0` is a number"],
        ),
        ("-(v > 1)", &["where `-` takes a number"]),
        (
            "len(xs) - \"a\"",
            &["where `-` takes two numbers, two durations or two timestamps"],
        ),
        (
            "lower(s) * 2",
            &["where `*` takes two numbers, or a duration"],
        ),
        (
            "v in len(xs)",
            &["`len(xs)` is a number, where `in` looks in a list"],
        ),
        (
            "len(xs) != \"none\"",
            &[
                "`len(xs) != \"none\"` is true on every event: `len(xs)` is a number and \
                 `\"none\"` is a string",
                "hint: compare two values of one kind",
            ],
        ),
        (
            "lower(s) in [1, 2]",
            &[
                "is true on no event",
                "hint: compare two values of one kind",
            ],
        ),
    ];
    for (written, says) in refused_alone {
        let program = EMIT.replace('@', written);
        check_refused(&program, "2:5", NO_VALUE, says);
        once(&program);
    }
}

/// Beside a duration or a date a number is one of milliseconds, as the time of an
/// event and a difference of two are. One that the program divides into seconds,
/// into minutes, into hours or into days is refused there.
#[test]
fn a_time_is_compared_in_milliseconds() {
    for test in [
        "c.timestamp - a.timestamp <= 5s",
        "match_duration_ms < 5s",
        "c.timestamp > @1960-01-01",
        "c.timestamp <= a.timestamp + 5s",
        // Half of a time is a time, and so is its share of 500 events.
        "(c.timestamp - a.timestamp) / 2 < 5s",
        "(c.timestamp - a.timestamp) / 500 < 5s",
        "(c.timestamp - a.timestamp) / c.v < 5s",
    ] {
        check_fair(&MATCH.replace('@', test), &json!(1.0));
    }
    check(
        NO_VALUE,
        &[
            (
                MATCH,
                "(c.timestamp - a.timestamp) / 1000 < 5s",
                "3:5",
                &[
                    "`(c.timestamp - a.timestamp) / 1000 < 5s` reads \
                     `(c.timestamp - a.timestamp) / 1000` as milliseconds, beside a duration, and \
                     it is a number of seconds",
                    "hint: compare the milliseconds: write `c.timestamp - a.timestamp < 5s`",
                ],
                json!(1.0),
            ),
            // The hint is for the difference alone.
            (
                "stream S = A as a -> C where @ > 0 as c\n    .within(1m)\n    .emit(x: c.v)\n",
                "a.timestamp / 3600000 + 5m",
                "1:19",
                &["is a number of hours", "write `a.timestamp + 5m`"],
                json!(1.0),
            ),
        ],
    );
}

/// A string written out beside a duration or a date is the one that it writes, and
/// is refused where it writes neither.
#[test]
fn a_string_beside_a_time_writes_one() {
    let declared = "event A:\n    at: timestamp\n    v: float\n";
    let program = |test: &str| format!("{declared}{}", WHERE.replace('@', test));
    for test in [
        "at != \"2020-01-01T00:00:00Z\"",
        "at in [\"2020-01-01T00:00:00Z\"]",
        "5s < \"6s\"",
        "at - \"1d\" < @2020-01-01",
    ] {
        assert_eq!(common::said_of(&program(test)), "", "{test}");
    }
    // Beside a number too, once it is written as one.
    for (test, says) in [
        (
            "timestamp >= \"1970-01-01\"",
            "write `timestamp >= @1970-01-01T00:00:00Z`",
        ),
        ("\"2h\" < timestamp - 1", "write `2h < timestamp - 1`"),
        (
            "timestamp not in [\"5s\", \"6ms\"]",
            "write `timestamp not in [5s, 6ms]`",
        ),
    ] {
        let program = program(test);
        check_refused(&program, "5:5", NO_VALUE, &[says]);
        check_gives(&followed(&program, test), &json!(5.0));
    }
    let neither =
        "where `@` reads a string beside a duration or a timestamp as the one that it writes";
    let ordered = "as milliseconds, a string as the one that it writes";
    for (test, says) in [
        ("@2026-01-01 == \"soon\"", neither.replace('@', "==")),
        ("5s != \"soon\"", neither.replace('@', "!=")),
        ("@2026-01-01 - 1m > \"soon\"", ordered.to_string()),
        ("\"5 s\" >= 5s", ordered.to_string()),
        (
            "@2026-01-01 + \"soon\" > at",
            "`+` joins two strings".to_string(),
        ),
    ] {
        let program = program(test);
        check_refused(&program, "5:5", NO_VALUE, &["has no value: ", &says]);
        once(&program);
    }
}

/// A hint put in the place of what it is for keeps the events that were meant,
/// and no other: of two events, or of two matches, one.
#[test]
fn a_hint_keeps_what_was_meant() {
    // A match of one second, then one of three.
    let events: Events<'_> = &[
        ("A", r#""v": 1.0, "xs": [1]"#),
        ("C", r#""v": 7.0"#),
        ("A", r#""v": 2.0, "xs": []"#),
        ("D", r#""v": 7.0"#),
        ("D", r#""v": 7.0"#),
        ("C", r#""v": 7.0"#),
    ];
    let matches = MATCH.replace("c.v", "a.v");
    for (program, written, hint, kept) in [
        (
            &*matches,
            "(c.timestamp - a.timestamp) / 1000 < 2s",
            "compare the milliseconds: write `c.timestamp - a.timestamp < 2s`",
            1.0,
        ),
        (
            &*matches,
            "2s > (c.timestamp - a.timestamp) / 1000",
            "compare the milliseconds: write `2s > c.timestamp - a.timestamp`",
            1.0,
        ),
        (
            &*matches,
            "round(match_duration_ms / 1000.0) < 2s",
            "a number of seconds\n  hint: write `round(match_duration_ms / 1000.0) < 2`",
            1.0,
        ),
        (
            &*matches,
            "abs(c.timestamp - a.timestamp) / 60000 < 2s",
            "compare the milliseconds: write `abs(c.timestamp - a.timestamp) < 2s`",
            1.0,
        ),
        (
            WHERE,
            "not len(xs)",
            "write a test of it: `len(xs) == 0`",
            2.0,
        ),
        (WHERE, "len(xs)", "write a test of it: `len(xs) > 0`", 1.0),
        (WHERE, "len(xs) in [\"1\"]", "write `len(xs) in [1]`", 1.0),
        (
            WHERE,
            "len(xs) not in [\"1\"]",
            "write `len(xs) not in [1]`",
            2.0,
        ),
        (WHERE, "v > 1 or null", "write `v > 1 or v is null`", 2.0),
        (
            WHERE,
            "xs.map(x => x > 0)",
            "write a test of it: `len(xs.map(x => x > 0)) > 0`",
            1.0,
        ),
    ] {
        let program = program.replace('@', written);
        let said = Program::check_with_warnings(&program);
        let said = said.map_or_else(|e| e.to_string(), |warned| warned.join("\n"));
        assert!(said.contains(hint), "{hint}\n{program}\n{said}");
        let (_, instead) = hint.split_once("write ").unwrap();
        let instead = instead.split('`').nth(1).unwrap();
        let followed = program.replace(written, instead);
        assert_eq!(
            results(&followed, events),
            vec![json!({ "x": kept })],
            "{followed}"
        );
    }
}

/// A match of a join is judged as any event: `A.timestamp` is a number, and a
/// field of a source can be anything, next to a constant of that name.
#[test]
fn a_match_of_a_join_is_judged_as_any_event() {
    let joined = "stream S = join(A, C)\n    .on(A.k == C.k)\n    .window(1m)\n    \
                  .where(@)\n    .emit(x: A.v)\n";
    let below = "stream J = join(A, C)\n    .on(A.k == C.k)\n    .window(1m)\nstream S = J\n    \
                 .where(@)\n    .emit(x: A.v)\n";
    for (program, place) in [(joined, "4:5"), (below, "5:5")] {
        check(
            NO_VALUE,
            &[(
                program,
                "(C.timestamp - A.timestamp) / 1000 <= 5s",
                place,
                &[
                    "is a number of seconds",
                    "write `C.timestamp - A.timestamp <= 5s`",
                ],
                json!(5.0),
            )],
        );
    }
    check(
        NO_TRUTH,
        &[
            (
                joined,
                "len(A.xs)",
                "4:5",
                &["hint: write a test of it: `len(A.xs) > 0`"],
                json!(5.0),
            ),
            (
                joined,
                r#"A.s == "x" or "abc""#,
                "4:5",
                &["hint: write `A.s in [\"x\", \"abc\"]`"],
                json!(5.0),
            ),
        ],
    );
    let over_a_constant = |ops: &str| {
        format!(
            "const total = 3\nstream T = A\n    .emit(k: k, total: v)\nstream S = join(T, C)\n    \
             .on(T.k == C.k)\n    .window(1m)\n{ops}"
        )
    };
    // A name alone is a field of a source, by its first that has it.
    for (ops, place, gives) in [
        (
            "    .where(T.total > total)\n    .emit(x: T.total)\n",
            "7:5",
            "a result of `T`",
        ),
        (
            "    .select(total: T.total + C.v)\n    .where(total > 4)\n    .emit(x: 1)\n",
            "8:5",
            "what the `.select()` before gives",
        ),
    ] {
        let says = format!("`total` says two things here: a constant, and {gives}");
        check_refused(&over_a_constant(ops), place, ONE_NAME, &[&says]);
    }
    // Of a window it does not take, it says what a join takes, and no more.
    let time = "a join needs a time window, `.window(<duration>)`";
    for window in ["1m, sliding: 1ms", "session: 0s", "5, sliding: 10", "0"] {
        let program = joined.replace("window(1m)", &format!("window({window})"));
        let program = program.replace('@', "A.v > 1");
        check_refused(&program, "3:5", "E013", &[time]);
        once(&program);
    }
    // A field that a source declares `bool` is a condition.
    let declared =
        "event A:\n    k: str\n    v: float\n    ok: @\nevent C:\n    k: str\n    v: float\n";
    for (program, place) in [(joined, "11:5"), (below, "12:5")] {
        for field in ["A.ok", "ok"] {
            let program = format!(
                "{}{}",
                declared.replace('@', "bool"),
                program.replace('@', field)
            );
            assert!(warnings(&program).is_empty(), "{:?}", warnings(&program));
            let program = program.replace("ok: bool", "ok: int");
            check_warned(
                &program,
                place,
                "W061",
                &[field, "expected a boolean expression"],
            );
        }
    }
    // Before a `.`, the name of a source is its event, and alone it is none.
    let a_constant = format!("const A = 3\n{joined}");
    check_fair(&a_constant.replace('@', "A.v > 1"), &json!(5.0));
    check_warned(
        &a_constant.replace('@', "A > 1").replace("x: A.v", "x: 1"),
        "5:5",
        "W055",
        &["hint: `A` is the name of an event there: rename one of the two"],
    );
}

/// The names of an `.aggregate()`, a `.select()` or an `.emit()` are what
/// their expressions give, in the operators below and in the streams that
/// read the results.
#[test]
fn a_result_is_what_its_expression_gives() {
    let of_a_window = "stream T = merge(A, C)\n    .window(2)\n    \
                       .aggregate(n: count(), first: min(timestamp), last: max(timestamp))\n";
    let after = format!("{of_a_window}stream S = T\n    .where(@)\n    .emit(x: n)\n");
    let having = format!("{of_a_window}    .having(@)\nstream S = T\n    .emit(x: n)\n");
    for (program, place) in [(&after, "5:5"), (&having, "4:5")] {
        check(
            NO_VALUE,
            &[
                (
                    program,
                    "last - first > \"1\"",
                    place,
                    &[
                        "`last - first` is a number and `\"1\"` is a string",
                        "write `last - first > 1`",
                    ],
                    json!(2),
                ),
                (
                    program,
                    "n == \"2\"",
                    place,
                    &[
                        "is true on no event",
                        "`n` is a number and `\"2\"` is a string",
                    ],
                    json!(2),
                ),
            ],
        );
        check(
            NO_TRUTH,
            &[(program, "(n)", place, &["`n` is a number"], json!(2))],
        );
    }
    // An event of the window gives `last()` what the expression has on each.
    let one =
        "stream S = A\n    .window(1)\n    .aggregate(l: last(len(s)), f: first(len(s)))\n    \
               .where(@)\n    .emit(x: l)\n";
    for written in ["l < \"5\"", "f < \"5\""] {
        let says = format!("`{}` is a number and `\"5\"` is a string", &written[..1]);
        let hint = format!("write `{} < 5`", &written[..1]);
        check(
            NO_VALUE,
            &[(one, written, "4:5", &[&says, &hint], json!(3))],
        );
    }
    // A field declared a number, too.
    let declared = format!("{DECLARED}{WHERE}");
    check_fair(&declared.replace('@', "v < 5001us"), &json!(5.0));
    // Of a step, `t.LEN` is how many events it took, and no field.
    check_fair(
        "stream T = A\n    .select(LEN: \"long\", v)\nstream S = T as t -> C as c\n    \
         .within(1m)\n    .where(t.LEN < 2)\n    .emit(x: c.v)\n",
        &json!(1.0),
    );
    // An event of the program may hold there what its type does not say.
    check_fair(
        "event A:\n    v: float\nevent L:\n    span: float\nstream T = A\n    \
         .emit as L(span: 10s)\nstream S = L\n    .where(span > 5s)\n    .emit(x: 1)\n",
        &json!(1),
    );
}

/// What may be true or false, or have a value, on some event loads: a field
/// may hold any kind of value, and so may what a function gives.
#[test]
fn a_fair_operand_loads() {
    let where_: &[&str] = &[
        "k != true and v > 1",
        "ok(v) and v > 1",
        "contains(s, \"b\") and not is_null(v)",
        "coalesce(active, true) and v > 1",
        "(if v > 1 then true else \"no\") and v > 1",
        "first([true]) and v > 1",
        "[true][0] or v > 9",
        "(v == 5) == true",
        "(v > 5) != (w > 1)",
        "v in (1..8)",
        "v in range(1, 8)",
        "s in \"abcd\"",
        "2 in xs",
        "v > w",
        "v + w > 1",
        "to_int(v) << 1 > 1",
        "timestamp - 5000 > 0",
        "timestamp > 5",
        "5s > 1s and v > 1",
        "2 * 5s < 1m",
        "len(xs) == 3.0",
        "v in [5, 6]",
        "len(s) in [\"1\", 3]",
        "len(s) in [null, 3]",
        "v in [] or v > 1",
    ];
    let ok = "fn ok(v: float) -> bool:\n    return v > 1\n";
    for condition in where_ {
        check_fair(
            &format!("{ok}{}", WHERE.replace('@', condition)),
            &json!(5.0),
        );
    }
    // `active` alone is no comparison, which a warning says unless the event
    // declares it.
    let alone = WHERE.replace('@', "active");
    check_warned(&alone, "2:5", "W061", &["bare identifier 'active'"]);
    let declared = format!("event A:\n    v: float\n    active: bool\n{alone}");
    assert!(warnings(&declared).is_empty(), "{:?}", warnings(&declared));
    let carried: Events<'_> = &[("A", r#""v": 5.0, "active": true"#)];
    assert_eq!(results(&declared, carried), vec![json!({ "x": 5.0 })]);
    // So does a result that is a test.
    check_fair(
        "stream S = A\n    .select(high: v > 1, v)\n    .where(high)\n    .emit(x: v)\n",
        &json!(5.0),
    );
}

/// A string has no escapes: a path whose backslashes are each written twice, as
/// JSON has them, is the path of nothing. The hint has the one that was meant.
#[test]
fn a_path_is_not_written_as_json_has_it() {
    let path = r"C:\\Windows\\Temp\\a.exe";
    let events: Events<'_> = &[("A", r#""v": 5.0, "path": "C:\\Windows\\Temp\\a.exe""#)];
    for condition in [
        "path == \"@\"",
        "'@' == path",
        "path != \"@\" and v < 1",
        "path in ['x', '@', '@']",
        "path not in ['@'] and v < 1",
        "contains(path, '@')",
        "path.contains('@')",
        "starts_with(path, \"@\")",
        "ends_with(path, \"@\")",
        "not path.ends_with('@') and v < 1",
        "path == PATH",
        "path in PATHS",
        "contains(PATHS, path)",
        "['x', '@'].contains(path)",
    ] {
        let program = |path: &str| {
            let constants = format!("const PATH = '{path}'\nconst PATHS = ['{path}']\n");
            let condition = condition.replace('@', path);
            constants + &WHERE.replace('@', &condition)
        };
        let written_once = path.replace(r"\\", r"\");
        let hint = format!("unless the events hold it twice: \"{written_once}\"");
        check_warned(&program(path), "4:5", "W064", &[&hint]);
        assert_eq!(
            results(&program(path), events),
            [Value::Null; 0],
            "{condition}"
        );
        assert!(warnings(&program(&written_once)).is_empty(), "{condition}");
        if !condition.contains("v < 1") {
            let given = results(&program(&written_once), events);
            assert_eq!(given, vec![json!({ "x": 5.0 })], "{condition}");
        }
    }
    // The end of a path that names its program alone.
    let end = WHERE.replace('@', r"ends_with(path, '\\a.exe')");
    check_warned(&end, "2:5", "W064", &[r#"hold it twice: "\a.exe""#]);
    // A share as JSON has it, and the condition of a step.
    let share = WHERE.replace('@', r"path == '\\\\srv-9\\c$'");
    check_warned(&share, "2:5", "W064", &[r#"hold it twice: "\\srv-9\c$""#]);
    let step =
        "stream S = A as a\n    -> A where path == '@' as b\n    .within(1m)\n    .emit(x: b.v)\n";
    check_warned(&step.replace('@', path), "2:5", "W064", &[]);
    // A share begins with two, a pattern writes each twice, and a function of the
    // program has its own arguments.
    for fair in [
        r"path == '\\srv-9\c$\a.exe'",
        r"starts_with(path, '\\srv-9')",
        r"contains(path, ' \\srv-9\c$')",
        r"ends_with(path, 'net view \\dc01')",
        r"path == '/node:\\srv-9'",
        r"regex_match(path, '(?i)^C:\\Windows\\')",
    ] {
        let program = WHERE.replace('@', fair);
        assert!(warnings(&program).is_empty(), "{:?}", warnings(&program));
    }
    let own = "fn contains(s: str, t: str) -> bool:\n    return s != t\n".to_string();
    let program = own + &WHERE.replace('@', &format!("contains(path, '{path}')"));
    check_fair(&program, &json!(5.0));
}

/// `in` looks a value up in a range as in the list of its integers, and the
/// bounds of the range are the sums on either side of the `..`.
#[test]
fn a_value_is_looked_for_in_a_range() {
    // On `A`, `v` is 5.0, `w` 2.0, and `xs` has three elements.
    for (condition, holds) in [
        ("v in 1..8", true),
        ("v in 1..5", false),
        ("v in 1..=5", true),
        ("v not in 1..8", false),
        ("v not in 1..5", true),
        ("not v in 1..5", true),
        ("len(xs) in 1..3", false),
        ("len(xs) in 1..=3", true),
        ("len(xs) in 3..=3", true),
        ("len(xs) in 5..1", false),
        ("-len(xs) in -3..0", true),
        ("v + 1 in 2 * 2..3 * 3", true),
        ("v in 1..3 or v in 5..8", true),
        ("v > 1 and v in 1..=5 and w > 1", true),
        ("(v in 1..8) == true", true),
        ("v in to_int(w)..len(xs) + 3", true),
        ("[1, 2, 3] == 1..4", true),
        ("sort(xs) != 1..=3", false),
        ("len(1..8) == 7", true),
        ("(1..8)[4] == v", true),
    ] {
        let program = EMIT.replace('@', &format!("if {condition} then 1 else 0"));
        check_fair(&program, &json!(i32::from(holds)));
        let gives = results(&WHERE.replace('@', condition), &EVENTS[..1]).len();
        assert_eq!(gives, usize::from(holds), "{condition}");
        // The step takes the first `A`, or none.
        let step = "stream S = A where @ as a -> C as c\n    .within(1m)\n    .emit(x: c.v)\n";
        let gives = results(&step.replace('@', condition), EVENTS).len();
        assert_eq!(gives, usize::from(holds), "{condition}");
    }
    for range in ["1..8", "1..=8"] {
        let count = |list: &str| {
            let program = format!(
                "fn f() -> int:\n    var n = 0\n    for i in {list}:\n        \
                                   n := n + i\n    return n\nstream S = A\n    .emit(x: f())\n"
            );
            results(&program, &EVENTS[..1])[0]["x"].clone()
        };
        assert_eq!(count(range), count(&format!("({range})")));
    }
}

/// What a range beside `==` or `!=` was written for is `in`.
#[test]
fn a_range_is_equal_to_a_list_alone() {
    let says = "with a whole list, that of the integers of";
    let declared = "event A:\n    v: int\n    f: float\n    xs: [int]\nstream S = A\n    \
                    .where(@)\n    .emit(x: v)\n";
    check(
        NO_VALUE,
        &[
            (
                declared,
                "v == 1..8",
                "6:5",
                &[
                    "`v == 1..8` compares `v` with a whole list, that of the integers of `1..8`",
                    "hint: write `v in 1..8`",
                ],
                json!(5.0),
            ),
            (
                declared,
                "v != 6..=8",
                "6:5",
                &[says, "write `v not in 6..=8`"],
                json!(5.0),
            ),
            (
                declared,
                "(1..8) == v",
                "6:5",
                &[says, "write `v in 1..8`"],
                json!(5.0),
            ),
            // A number, whatever the event.
            (
                WHERE,
                "len(xs) == 1..5",
                "2:5",
                &[says, "write `len(xs) in 1..5`"],
                json!(5.0),
            ),
            // No integer: what lies between the two ends is meant.
            (
                declared,
                "v * 0.5 == 1..8",
                "6:5",
                &[says, "write `v * 0.5 >= 1 and v * 0.5 < 8`"],
                json!(5.0),
            ),
            (
                declared,
                "v != 6.5..=8",
                "6:5",
                &[says, "write `v < 6.5 or v > 8`"],
                json!(5.0),
            ),
        ],
    );
    // Nothing says what `v` and `xs` are, and one of them is a list.
    let ports = |condition: &str| format!("const PORTS = 1..4\n{}", WHERE.replace('@', condition));
    for (condition, meant, keeps) in [
        ("v == 1..8", "v in 1..8", 0),
        ("v == PORTS", "v in PORTS", 0),
        ("v != PORTS", "v not in PORTS", 1),
        ("xs == 1..4", "xs in 1..4", 1),
        ("PORTS == xs", "xs in PORTS", 1),
    ] {
        let program = ports(condition);
        let hint = format!("hint: write `{meant}`");
        check_warned(&program, "3:5", "W062", &[says, &hint]);
        let kept = results(&program, &EVENTS[..1]).len();
        assert_eq!(kept, keeps, "{program}");
    }
    // A constant that holds the range, and a field that is declared.
    let number = format!(
        "const PORTS = 1..8\n{}",
        declared.replace('@', "v == PORTS")
    );
    check_refused(
        &number,
        "7:5",
        NO_VALUE,
        &[says, "hint: write `v in PORTS`"],
    );
    once(&number);
    for condition in [
        "xs == 1..4",
        "xs == PORTS",
        "PORTS != xs",
        "[1, 2, 3] == PORTS",
    ] {
        let list = format!("const PORTS = 1..4\n{}", declared.replace('@', condition));
        assert_eq!(warnings(&list), Vec::<String>::new(), "{list}");
        let gives = results(&list, &EVENTS[..1]).len();
        assert_eq!(gives, usize::from(!condition.contains("!=")), "{condition}");
    }
}

/// A range is the list of its integers. Where a float is looked up in one, or
/// where one of its ends is no integer, an interval may be meant: a warning says
/// it, and its hint, followed, keeps what is between the two ends.
#[test]
fn a_float_in_a_range_is_said() {
    let events: Events<'_> = &[
        ("A", r#""v": 2.5, "n": 3, "s": "a""#),
        ("A", r#""v": 20.0, "n": 20, "s": "b""#),
        ("A", r#""v": 30.5, "n": 30, "s": "c""#),
        ("A", r#""v": 41.5, "n": 41, "s": "d""#),
    ];
    let declared = "const LOW = 20\nconst HIGH = 30.5\nevent A:\n    v: float\n    n: int\n    \
                    s: str\n";
    let kept = |program: &str| -> Vec<Value> {
        let given = results(program, events);
        given.iter().map(|given| given["x"].clone()).collect()
    };
    let a_float = "a range is the list of its integers, and `v` is a float";
    // The condition, what is said, what to write, and what each of the two keeps.
    for (condition, says, meant, keeps, then) in [
        ("v in 20..31", a_float, "v >= 20 and v < 31", "b", "bc"),
        ("v in 20..=41", a_float, "v >= 20 and v <= 41", "b", "bc"),
        ("v not in 20..31", a_float, "v < 20 or v >= 31", "acd", "ad"),
        (
            "v not in LOW..=41",
            a_float,
            "v < LOW or v > 41",
            "acd",
            "ad",
        ),
        (
            "v + 1 in 20..32",
            "and `v + 1` is a float",
            "v + 1 >= 20 and v + 1 < 32",
            "b",
            "bc",
        ),
        (
            "v in 20..HIGH",
            "and `HIGH` is no integer",
            "v >= 20 and v < HIGH",
            "b",
            "b",
        ),
        (
            "n in 19.5..=HIGH",
            "and `19.5` is no integer",
            "n >= 19.5 and n <= HIGH",
            "bc",
            "bc",
        ),
        (
            "n not in 19.5..30.5",
            "and `19.5` is no integer",
            "n < 19.5 or n >= 30.5",
            "acd",
            "ad",
        ),
        (
            "n * 0.5 in 1..11",
            "and `n * 0.5` is a float",
            "n * 0.5 >= 1 and n * 0.5 < 11",
            "b",
            "ab",
        ),
    ] {
        let program = |condition: &str| {
            format!("{declared}stream S = A\n    .where({condition})\n    .emit(x: s)\n")
        };
        let letters = |written: &str| -> Vec<Value> {
            written.chars().map(|c| json!(c.to_string())).collect()
        };
        let written = program(condition);
        check_warned(
            &written,
            "8:5",
            "W062",
            &[says, &format!("hint: write `{meant}`")],
        );
        assert_eq!(kept(&written), letters(keeps), "{written}");
        let followed = program(meant);
        assert_eq!(warnings(&followed), Vec::<String>::new(), "{followed}");
        assert_eq!(kept(&followed), letters(then), "{followed}");
    }
    // An average is a float, and so is the result that gives one.
    for (aggregate, says) in [
        ("m: avg(n)", "`m` is a float"),
        ("m: sum(n) * 1.5", "`m` is a float"),
    ] {
        let program = format!(
            "{declared}stream S = A\n    .window(4)\n    .aggregate({aggregate})\n    \
             .where(m in 1..200)\n    .emit(x: m)\n"
        );
        check_warned(
            &program,
            "10:5",
            "W062",
            &[says, "hint: write `m >= 1 and m < 200`"],
        );
    }
    // An integer, a sum of integers, a count, and what nothing says the kind of.
    for condition in [
        "n in 1..50",
        "n * 2 in LOW..=60",
        "to_int(v) in 1..50",
        "timestamp in 1..50",
        "s in 1..50",
        "other in 1..50",
    ] {
        let program =
            format!("{declared}event B:\n    k: str\nstream S = A\n    .where({condition})\n");
        let warned = warnings(&program.replace("event B", "event C"));
        assert!(
            !warned.iter().any(|w| w.contains("W062")),
            "{program}{warned:?}"
        );
    }
    let totals = format!(
        "{declared}stream S = A\n    .window(4)\n    .aggregate(t: sum(n), c: count(), l: last(n))\n    \
         .where(t in 1..200 and c in 1..=4 and l in 1..50)\n    .emit(x: t)\n"
    );
    assert_eq!(warnings(&totals), Vec::<String>::new(), "{totals}");
}

/// A range among the values of a list is one of them, a list itself: `in` looks
/// for the value beside it.
#[test]
fn a_range_among_the_values_of_a_list_is_said() {
    for (condition, meant, holds) in [
        ("v in [22, 1..8]", "v == 22 or v in 1..8", true),
        ("v in [1..8]", "v in 1..8", true),
        ("v in [1, 2, 4..=9]", "v in [1, 2] or v in 4..=9", true),
        ("v in [1..3, 4..=9]", "v in 1..3 or v in 4..=9", true),
        ("v not in [22, 1..8]", "v != 22 and v not in 1..8", false),
        (
            "v not in [1, 2, 6..8]",
            "v not in [1, 2] and v not in 6..8",
            true,
        ),
        ("v in PORTS", "v == 22 or v in 1..8", true),
    ] {
        let program = |condition: &str| {
            format!(
                "const PORTS = [22, 1..8]\n{}",
                WHERE.replace('@', condition)
            )
        };
        let says = "among the values of the list, and `";
        let hint = format!("hint: write `{meant}`");
        let written = program(condition);
        check_warned(&written, "3:5", "W062", &[says, "a list itself", &hint]);
        // None of the values is a number of the range.
        let kept = results(&written, &EVENTS[..1]).len();
        assert_eq!(kept, usize::from(condition.contains("not")), "{written}");
        let meant = program(meant);
        assert_eq!(warnings(&meant), Vec::<String>::new(), "{meant}");
        let kept = results(&meant, &EVENTS[..1]).len();
        assert_eq!(kept, usize::from(holds), "{meant}");
    }
}

/// `a ?? b` is `coalesce(a, b)`: the first of the two that the event has.
#[test]
fn a_value_stands_in_for_one_that_is_missing() {
    // No event has `nick`.
    for (written, value) in [
        ("nick ?? \"unknown\"", json!("unknown")),
        ("s ?? \"unknown\"", json!("abc")),
        ("nick ?? null ?? s", json!("abc")),
        ("nick ?? s ?? \"unknown\"", json!("abc")),
        ("nick ?? (v + 1)", json!(6.0)),
        ("nick ?? v > 1 and w > 1", json!(true)),
        ("(nick > 1) ?? \"none\"", json!("none")),
        ("xs[9] ?? xs[0] ?? 0", json!(1)),
        ("{a: 1}.b ?? 7", json!(7)),
        ("(nick ?? v) + 1", json!(6.0)),
        ("[nick ?? 1, v ?? 1]", json!([1, 5.0])),
        ("if nick ?? true then 1 else 0", json!(1)),
        ("len(nick ?? [])", json!(0)),
        (
            "xs.map(e => {\n        let y = null\n        y ?? e\n    })",
            json!([1, 2, 3]),
        ),
        ("nick ?? if v > 1 then 1 else 0", json!(1)),
    ] {
        check_fair(&EMIT.replace('@', written), &value);
        let body = "fn f(v: float, w: float, s: str, xs: [int], nick: any) -> any:\n    \
                    let given = @\n    return given\nstream S = A\n    \
                    .emit(x: f(v, w, s, xs, nick ?? null))\n";
        check_gives(&body.replace('@', written), &value);
    }
    check_fair(&WHERE.replace('@', "nick ?? v > 1"), &json!(5.0));
    check_fair(&WHERE.replace('@', "(nick ?? 9) > v"), &json!(5.0));
    // A name that nothing gives is refused on either side, as in `coalesce`.
    let given = "stream S = A\n    .select(v)\n    .emit(x: @)\n";
    for written in ["nick ?? v", "v ?? nick", "nick.x ?? v"] {
        let program = given.replace('@', written);
        check_refused(
            &program,
            "3:5",
            "E055",
            &["has no value here: the `.select()`"],
        );
        once(&program);
        let called = given.replace('@', &format!("coalesce({})", written.replace(" ??", ",")));
        assert_eq!(refused(&program).replace(written, "@"), refused(&called));
    }
    // On the match too, for a step that took no event.
    check_fair(
        "stream S = A as a -> C as c\n    .within(1m)\n    .emit(x: a.nick ?? c.v)\n",
        &json!(1.0),
    );
    // A condition that a later step completes.
    check_fair(
        "stream S = A as a -> B as b -> C as c\n    .within(1m)\n    \
         .where(a.nick ?? b.v > c.v)\n    .emit(x: b.v)\n",
        &json!(7.0),
    );
}

/// A constant decides at load what a program tests: what it leaves out is
/// not judged.
#[test]
fn a_test_that_a_constant_decides_loads() {
    let programs: &[(&str, Value)] = &[
        (
            "const LIMIT = \"none\"\nstream S = A\n    .where(LIMIT == \"none\" or v * 2 > LIMIT)\n    \
             .emit(x: v)\n",
            json!(5.0),
        ),
        (
            "const LIMIT = null\nstream S = A\n    .where(is_null(LIMIT) or v > LIMIT)\n    \
             .emit(x: v)\n",
            json!(5.0),
        ),
        (
            "const EXTRA = null\nstream S = A\n    .where(EXTRA is null or v > EXTRA)\n    \
             .emit(x: v)\n",
            json!(5.0),
        ),
        (
            "const DEBUG = false\nfn f(v: float) -> float:\n    if DEBUG:\n        return len([1]) and 2\n    \
             return v\nstream S = A\n    .emit(x: f(v))\n",
            json!(5.0),
        ),
        (
            "const ONLY = []\nstream S = A\n    .where(len(ONLY) == 0 or s in ONLY)\n    \
             .emit(x: v)\n",
            json!(5.0),
        ),
        // What the constant leaves out would have no value.
        (
            "const MODE = \"slow\"\nstream S = A\n    .where(MODE == \"slow\" or v > 1)\n    \
             .emit(x: if MODE == \"slow\" then v else v * MODE)\n",
            json!(5.0),
        ),
        (
            "const STRICT = 5 > 3\nstream S = A\n    .where(STRICT or v > STRICT)\n    \
             .emit(x: v)\n",
            json!(5.0),
        ),
        // What follows an `if` that always returns.
        (
            "const FAST = true\nfn f(v: float) -> float:\n    if FAST:\n        return v\n    \
             return v * \"slow\"\nstream S = A\n    .emit(x: f(v))\n",
            json!(5.0),
        ),
        // An order that has no value is judged where the constant leaves it in.
        (
            "const LIMIT = \"none\"\nstream S = A\n    .where(LIMIT == \"none\" or LIMIT > 5)\n    \
             .emit(x: v)\n",
            json!(5.0),
        ),
        // A stream, a step and a pattern that it turns off, whatever condition the
        // stream has below.
        (
            "const ON = false\nstream Off = A\n    .where(ON)\n    .where(len(s))\n    .where(k)\n    \
             .window(2)\n    .aggregate(n: count())\n    .having(n)\n    .emit(x: n)\n\
             stream S = A\n    .emit(x: v)\n",
            json!(5.0),
        ),
        (
            "const ON = false\nstream Off = A\n    .where(ON)\n    .emit(x: v * \"off\")\n\
             stream S = A\n    .emit(x: v)\n",
            json!(5.0),
        ),
        (
            "const MODE = \"fast\"\nstream Off = A where (MODE == \"slow\") as a -> C as c\n    \
             .within(1m)\n    .where(a.v * \"off\" > 1)\n    .emit(x: 1)\nstream S = A\n    \
             .emit(x: v)\n",
            json!(5.0),
        ),
        (
            "const ON = false\npattern Off = A where (ON) as a -> C where (v > \"off\") as c within 1m\n\
             stream S = A\n    .emit(x: v)\n",
            json!(5.0),
        ),
    ];
    for (program, gives) in programs {
        check_gives(program, gives);
    }
}

/// What a constant does not leave out is judged, beside what it decides, around
/// it and below it.
#[test]
fn a_test_that_a_constant_decides_excuses_nothing_else() {
    let written = r#"s == "abc" or "def""#;
    let says: &[&str] = &[
        "`\"def\"` is a string, neither true nor false: `or` reads it as false",
        "hint: write `s in [\"abc\", \"def\"]`",
    ];
    let of_a_join = "stream S = join(A, C)\n    .on(A.k == C.k)\n    .window(1m)\n    \
                     .where(LIMIT > 2)\n    .emit(x: if A.@ then A.v else 0)\n";
    let programs = [
        (
            "const DEBUG = false\nfn f(s: str, v: float) -> any:\n    if DEBUG:\n        return 0\n    \
             if @:\n        return v\n    return 2\nstream S = A\n    .emit(x: f(s, v))\n",
            "5:5",
        ),
        (
            "const LEVEL = 3\nfn f(s: str, v: float) -> any:\n    if LEVEL > 2:\n        if @:\n            \
             return v\n    return 2\nstream S = A\n    .emit(x: f(s, v))\n",
            "4:9",
        ),
        (
            "const LIMIT = 3\nstream S = A\n    .where(LIMIT > 2 and (@))\n    .emit(x: v)\n",
            "3:5",
        ),
        (
            "const DEBUG = false\nstream S = A\n    .where(@)\n    .emit(x: if DEBUG then 0 else v)\n",
            "3:5",
        ),
        (
            "const DEBUG = false\nstream S = A\n    \
             .emit(x: if @ then v else 0, y: if DEBUG then v else 0)\n",
            "3:5",
        ),
        (
            "stream S = A\n    .where(1 == 1)\n    .emit(x: if @ then v else 0)\n",
            "3:5",
        ),
        // Another step.
        (
            "const LIMIT = 3\nstream S = A where (@) as a -> C where (LIMIT > 2) as c\n    \
             .within(1m)\n    .emit(x: a.v)\n",
            "2:1",
        ),
        (
            "const LIMIT = 3\npattern P = A where (@) as a -> C where (LIMIT > 2) as c within 1m\n\
             stream S = P\n    .emit(x: a.v)\n",
            "2:1",
        ),
    ];
    let rows = programs.map(|(program, place)| (program, written, place, says, json!(5.0)));
    check(NO_TRUTH, &rows);
    let of_a_join = format!("const LIMIT = 3\n{of_a_join}");
    let says: &[&str] = &[
        "`\"def\"` is a string",
        "hint: write `A.s in [\"abc\", \"def\"]`",
    ];
    let of_a_join = of_a_join.replace("A.@", "@");
    let written = r#"A.s == "abc" or "def""#;
    check(NO_TRUTH, &[(&of_a_join, written, "6:5", says, json!(5.0))]);
    // An operation on constants is worked out wherever it stands.
    for (program, place, code, says) in [
        (
            "const UNIT = \"a\"\nstream S = A\n    .where(UNIT + 5 > 1)\n    .emit(x: v)\n",
            "3:5",
            NO_VALUE,
            "`UNIT + 5` has no value",
        ),
        (
            "const NONE = 0\nstream S = A\n    .where(1 / NONE > 1 or v > 1)\n    .emit(x: v)\n",
            "3:5",
            NO_VALUE,
            "`1 / NONE` has no value: a division by zero has no value",
        ),
    ] {
        check_refused(program, place, code, &[says]);
        once(program);
    }
}

const IN_A_LOOP: &str = "fn f(xs: [int]) -> any:\n    var out = []\n    for a in xs:\n        \
                         if a > 1:\n            @\n    return out\nstream S = A\n    \
                         .emit(x: f(xs))\n";
const IN_A_BODY: &str = "fn f(v: float, xs: [int]) -> any:\n    var t = 0.0\n    @\n    \
                         return t\nstream S = A\n    .emit(x: f(v, xs))\n";

/// A call gives a value and changes none: `out.push(a)` leaves `out` as it
/// is.
#[test]
fn a_statement_whose_value_nothing_reads_is_refused() {
    let copy = "does nothing: it gives a changed copy of `out`, which nothing reads";
    check(
        DOES_NOTHING,
        &[
            (
                IN_A_LOOP,
                "out.push(a)",
                "5:13",
                &["`out.push(a)` ", copy, "hint: write `out := push(out, a)`"],
                json!([2, 3]),
            ),
            (
                IN_A_LOOP,
                "push(out, a * 2)",
                "5:13",
                &[copy, "hint: write `out := push(out, a * 2)`"],
                json!([4, 6]),
            ),
            // Each pass of the loop gives `a` a value.
            (
                IN_A_LOOP,
                "a.push(1)",
                "5:13",
                &[
                    "it gives a changed copy of `a`, which nothing reads",
                    "hint: name the copy, `let y = push(a, 1)`, and read `y`: each pass gives `a` \
                     a value",
                ],
                json!([]),
            ),
            (
                IN_A_BODY,
                "t == v",
                "3:5",
                &[
                    "`t == v` does nothing: nothing reads whether the two are equal",
                    "hint: to give `t` a value, write `t := v`",
                ],
                json!(5.0),
            ),
        ],
    );
    let nothing_reads = "does nothing: nothing reads its value";
    for written in [
        "t + v",
        "abs(v)",
        "v.abs()",
        "[v, t]",
        "if v > 1 then 1 else 2",
        "xs[0]",
        "len(xs) > 2",
        "twice(v)",
        // A list that a constant holds, as one written there.
        "HELD",
        "HELD[0]",
        "DEEP.k",
    ] {
        let others = "fn twice(v: float) -> float:\n    return v * 2\n\
                      const HELD = [[1, 2], [3]]\nconst DEEP = {k: [1, 2]}\n";
        let alone = |line: &str| format!("{}{others}", IN_A_BODY.replace('@', line));
        let program = alone(written);
        let says = format!("`{written}` {nothing_reads}");
        let hint = "hint: name it, `let y = ...`, and read the name, or take the line out";
        check_refused(&program, "3:5", DOES_NOTHING, &[&says, hint]);
        once(&program);
        let named = alone(&format!("t := coalesce({written}, 1)"));
        assert!(Program::compile(&named).is_ok(), "{}", refused(&named));
    }
    // The last statement of a loop is not that of the call, nor is one of an
    // `if` with a statement after it.
    for program in [
        "fn f(xs: [int]) -> any:\n    for a in xs:\n        @\n",
        "fn f(a: int) -> any:\n    if a > 1:\n        @\n    return 1\n",
        "fn f(a: int) -> any:\n    while a > 1:\n        @\n",
    ] {
        let program = program.replace('@', "a + 1");
        let place = "3:9";
        check_refused(&program, place, DOES_NOTHING, &["`a + 1` does nothing"]);
    }
}

/// The last statement of a body gives the value of the call, and so does the
/// last of each branch of an `if` that ends the body. A call that emits does
/// something wherever it stands.
#[test]
fn a_statement_that_something_reads_loads() {
    let call = "stream S = A\n    .emit(x: f(v, xs))\n";
    let bodies: &[(&str, Value)] = &[
        ("push(xs, 9)", json!([1, 2, 3, 9])),
        (
            "if v > 9:\n        push(xs, 9)\n    elif v > 1:\n        push(xs, 7)\n    else:\n        \
             push(xs, 8)",
            json!([1, 2, 3, 7]),
        ),
        ("\"gives v\"\n    v", json!(5.0)),
        ("NOTE\n    MOST.one\n    TWO + 1\n    v", json!(5.0)),
        ("pass\n    return v", json!(5.0)),
        (
            "var out = []\n    for a in xs:\n        out := push(out, a)\n    return out",
            json!([1, 2, 3]),
        ),
    ];
    for (body, gives) in bodies {
        let program = format!(
            "const NOTE = \"gives v\"\nconst TWO = 2\nconst MOST = {{one: 9}}\n\
             fn f(v: float, xs: [int]) -> any:\n    {body}\n{call}"
        );
        check_gives(&program, gives);
    }
    // Through another function, in an argument, in a lambda.
    for statement in [
        "note(v)",
        "both(v)",
        "abs(note(v))",
        "[v].map(a => note(a))",
        "if v > 1 then note(v) else 0",
    ] {
        let program = format!(
            "fn note(v: float) -> float:\n    emit Note(x: v)\n    return v\n\
             fn both(v: float) -> float:\n    note(v)\n    return note(v)\n\
             fn f(v: float) -> float:\n    {statement}\n    return v\n\
             stream T = A\n    .process(f(v))\nstream S = Note\n    .emit(x: x)\n"
        );
        check_fair(&program, &json!(5.0));
    }
}

/// A function computes: what it declares, no other part of the program
/// reads.
#[test]
fn a_declaration_in_a_body_is_refused() {
    let declarations = [
        ("a `stream`", "stream T = B"),
        ("a `pattern`", "pattern P = B as b -> C as c within 1m"),
        ("an `event`", "event E:\n        x: int"),
        ("a `type`", "type T = int"),
        (
            "a `connector`",
            "connector M = mqtt (host: \"localhost\", port: 1883)",
        ),
        ("a `config`", "config c {\n        a: 1\n    }"),
        ("a `fn`", "fn g(x: int) -> int:\n        return x"),
    ];
    for (named, declaration) in declarations {
        let program = IN_A_BODY.replace('@', declaration);
        let says = format!("{named} in the body of a function declares nothing");
        let word = named.split('`').nth(1).unwrap();
        let hint = format!("write the `{word}` outside the function, from the start of its line");
        check_refused(&program, "3:5", DOES_NOTHING, &[&says, &hint]);
        once(&program);
    }
}

/// What stands after a `return`, a `break` or a `continue` in its block never
/// runs.
#[test]
fn nothing_stands_after_a_return() {
    let after = |word: &str| format!("nothing runs after a `{word}`");
    let hint = |word: &str| format!("hint: write it before the `{word}`, or take it out");
    let body = "fn f(v: float) -> float:\n    return v\n    let y = 2\n    y + 1\n\
                stream S = A\n    .emit(x: f(v))\n";
    let (says, hint_of) = (after("return"), hint("return"));
    check_refused(body, "3:5", DOES_NOTHING, &[&says, &hint_of]);
    once(body);
    let of_a_branch = "fn f(v: float) -> float:\n    if v > 1:\n        return v\n        @\n    \
                       return 0.0\nstream S = A\n    .emit(x: f(v))\n";
    let program = of_a_branch.replace('@', "return 1.0");
    check_refused(&program, "4:9", DOES_NOTHING, &[&says, &hint_of]);
    once(&program);
    // The branch ends, and the function goes on without it.
    check_fair(&of_a_branch.replace("        @\n", ""), &json!(5.0));
    for word in ["break", "continue"] {
        let written = |line: &str| IN_A_LOOP.replace('@', &format!("{word}\n{line}"));
        let program = written("            out := push(out, a)");
        check_refused(&program, "6:13", DOES_NOTHING, &[&after(word), &hint(word)]);
        once(&program);
        check_fair(&written("        out := push(out, a)"), &json!([1]));
    }
}

/// A `for` goes through a list, a map or up to an integer: over another value
/// it runs no pass.
#[test]
fn a_for_goes_through_something() {
    let count = "fn f(k: str, xs: [int]) -> any:\n    var out = []\n    for c in @:\n        \
                 out := push(out, c)\n    return out\nstream S = A\n    .emit(x: f(s, xs))\n";
    let passes = "where a `for` takes a list, a map or an integer";
    for (written, says, hint) in [
        (
            "\"abc\"",
            "`\"abc\"` is a string",
            "for each of its characters, write `for i in 0..len(\"abc\"):` and read \
             `substring(\"abc\", i, i + 1)`",
        ),
        (
            "lower(k)",
            "`lower(k)` is a string",
            "write `for i in 0..len(lower(k)):` and read `substring(lower(k), i, i + 1)`",
        ),
        (
            "5s",
            "`5s` is a duration",
            "a `for` goes through a list, `for x in xs:`, or counts, `for i in 0..10:`",
        ),
        (
            "len(k) > 2",
            "`len(k) > 2` is true or false",
            "counts, `for i in 0..10:`",
        ),
    ] {
        let program = count.replace('@', written);
        let says = format!("`for c in {written}` runs no pass: {says}, {passes}");
        check_refused(&program, "3:5", NO_VALUE, &[&says, hint]);
        once(&program);
    }
    for (written, gives) in [
        ("xs", json!([1, 2, 3])),
        ("{a: 1}", json!([["a", 1]])),
        ("len(k)", json!([0, 1, 2])),
        ("1..3", json!([1, 2])),
        ("split(k, \"b\")", json!(["a", "c"])),
        // An argument can be anything.
        ("k", json!([])),
    ] {
        check_fair(&count.replace('@', written), &gives);
    }
    let characters = count
        .replace("for c in @:", "for i in 0..len(k):")
        .replace("push(out, c)", "push(out, substring(k, i, i + 1))");
    check_fair(&characters, &json!(["a", "b", "c"]));
}

/// A `.process()` gives what a function emits, and nothing else does.
#[test]
fn what_a_function_emits_is_given_by_a_process() {
    let functions = "fn note(x: float) -> float:\n    emit Note(x: x)\n    return x\n\
                     fn twice(x: float) -> float:\n    return note(x) * 2\n";
    let says =
        "the `emit` of `note` does nothing here: a `.process()` alone gives what a function \
                emits";
    let through = "the `emit` of `note`, reached by `twice`, does nothing here";
    let value = "or take the `emit` out of `note` to call it for its value";
    // Each place where an expression is written: in the body of a function, it
    // is for what calls it.
    let conditions = CONDITIONS.iter().map(|(program, ..)| *program);
    for place in VALUES.iter().copied().chain(conditions) {
        let program = |call: &str| format!("{functions}{}", place.replace('@', call));
        let (of_note, of_twice) = (program("note(1.0) > 0"), program("twice(1.0) > 0"));
        if !place.contains("fn f(") {
            let error = refused(&of_note);
            assert!(error.contains(says), "{of_note}\n{error}");
            assert!(
                error.contains("hint: write `.process(note(1.0))`, "),
                "{error}"
            );
            assert!(error.contains(value), "{of_note}\n{error}");
            once(&of_note);
            let error = refused(&of_twice);
            assert!(error.contains(through), "{of_twice}\n{error}");
            assert!(error.contains(value), "{of_twice}\n{error}");
            once(&of_twice);
        } else if place.contains(".emit(x: f(") {
            let error = refused(&of_note);
            assert!(
                error.contains("`note`, reached by `f`, does"),
                "{of_note}\n{error}"
            );
            once(&of_note);
        } else {
            assert!(Program::compile(&of_note).is_ok(), "{}", refused(&of_note));
        }
    }
    // What a lambda binds is read in the lambda.
    check_refused(
        &format!("{functions}{}", EMIT.replace('@', "xs.map(e => note(e))")),
        "7:5",
        DOES_NOTHING,
        &[says, "hint: call `note` in a `.process(...)`, "],
    );
    let read = "stream S = Note\n    .emit(x: x)\n";
    let written = ".emit(y: note(v))";
    let program = format!("{functions}stream T = A\n    {written}\n{read}");
    check_refused(&program, "7:5", DOES_NOTHING, &[says, value]);
    check_fair(&program.replace(written, ".process(note(v))"), &json!(5.0));
    // A call in a `.process()` leaves the others where they are.
    let both = format!(
        "{functions}stream T = A\n    .process(twice(v))\nstream S = A\n    .where(note(v) > 1)\n    \
         .emit(x: v)\n"
    );
    check_refused(&both, "9:5", DOES_NOTHING, &[says]);
    once(&both);
    // One that nothing calls, and one with the name of a built-in, which a
    // method reads.
    check_fair(
        &format!("{functions}{}", EMIT.replace('@', "v")),
        &json!(5.0),
    );
    let trim = "fn trim(k: str) -> str:\n    emit Note(x: k)\n    return \"none\"\n";
    check_fair(
        &format!("{trim}{}", EMIT.replace('@', "s.trim()")),
        &json!("abc"),
    );
}

#[test]
fn a_break_is_in_a_loop() {
    for word in ["break", "continue"] {
        let says =
            format!("`{word}` is in no loop: it ends the call, and the function gives no value");
        let outside = IN_A_BODY.replace('@', word);
        check_refused(&outside, "3:5", DOES_NOTHING, &[&says, "hint: `return x`"]);
        once(&outside);
        let in_an_if = IN_A_BODY.replace('@', &format!("if v > 1:\n        {word}"));
        check_refused(&in_an_if, "4:9", DOES_NOTHING, &[&says]);
        check_gives(
            &IN_A_LOOP.replace('@', &format!("{word}\n        out := push(out, a)")),
            &json!([1]),
        );
    }
}

/// A program reads one value under a name.
#[test]
fn a_name_is_declared_once() {
    let two = |first: &str, second: &str| {
        format!("{first}\nstream S = A\n    .where(v > LIMIT)\n    .emit(x: v)\n{second}\n")
    };
    for (first, second) in [
        ("const LIMIT = 100", "const LIMIT = 3"),
        ("let LIMIT = 100", "let LIMIT = 3"),
        ("const LIMIT = 100", "let LIMIT = 3"),
        ("const LIMIT = 4", "const LIMIT = 2 * 2"),
        ("const LIMIT = 100", "var LIMIT = 100"),
        ("var LIMIT = 1", "var LIMIT = 2"),
    ] {
        let program = two(first, second);
        let says = "`LIMIT` is declared twice, and the program reads one value";
        check_refused(
            &program,
            "5:1",
            ONE_NAME,
            &[says, "hint: rename one of them"],
        );
        once(&program);
    }
    // The same line twice says one thing.
    for line in ["const LIMIT = 3", "const LIMIT = 1 + 2"] {
        check_fair(&two(line, line), &json!(5.0));
    }
    // So does a field that an event declares twice with one type.
    let fields = |types: [&str; 2]| {
        let [one, other] = types;
        format!(
            "event A:\n    v: {one}\n    k: str\n    v: {other}\n{}",
            EMIT.replace('@', "v")
        )
    };
    let twice = fields(["float", "[int]?"]);
    check_refused(
        &twice,
        "1:1",
        ONE_NAME,
        &[
            "event `A` declares `v` twice, as `float` and as `[int]?`",
            "hint: keep the one its events carry",
        ],
    );
    once(&twice);
    check_fair(&fields(["float", "float"]), &json!(5.0));
    // A constant may use an earlier one.
    check_fair(&two("let base = 1\nlet LIMIT = base * 2", ""), &json!(5.0));
}

/// A program where `total`, or `lim`, is the constant of the first line and a
/// result, with `@` for the name of the constant; the place where the name
/// is read, and what gives the result.
const RESULTS: &[(&str, &str, &str)] = &[
    (
        "stream S = A\n    .window(1)\n    .aggregate(total: sum(v))\n    .where(total > 50)\n    \
         .emit(x: 1)\n",
        "5:5",
        "what the `.aggregate()` before gives",
    ),
    (
        "stream S = A\n    .window(1)\n    .aggregate(total: sum(v))\n    .having(total > 50)\n    \
         .emit(x: 1)\n",
        "5:5",
        "what the `.aggregate()` before gives",
    ),
    (
        "stream S = A\n    .window(1)\n    .aggregate(total: sum(v))\n    .emit(x: total + 1)\n",
        "5:5",
        "what the `.aggregate()` before gives",
    ),
    (
        "stream S = A\n    .select(total: v)\n    .select(x: total)\n",
        "4:5",
        "what the `.select()` before gives",
    ),
    (
        "stream S = A\n    .select(total: v)\n    .print(total)\n    .emit(x: 1)\n",
        "4:5",
        "what the `.select()` before gives",
    ),
    (
        "stream T = A\n    .emit(total: v)\nstream S = T\n    .where(total > 50)\n    .emit(x: 1)\n",
        "5:5",
        "a result of `T`",
    ),
    // The field that a `.select()` gives on by its name.
    (
        "stream T = A\n    .emit(total: v, k: k)\nstream S = T\n    .select(total, k)\n    \
         .where(total > 50)\n    .emit(x: 1)\n",
        "6:5",
        "what the `.select()` before gives",
    ),
    (
        "stream T = D\n    .emit(total: v)\nstream S = A as a -> C as c\n    \
         .not(T where total > 50)\n    .within(1m)\n    .emit(x: 1)\n",
        "5:5",
        "a result of `T`",
    ),
    (
        "stream T = A\n    .emit(total: v)\nstream S = sequence(t: T where total > 50, c: C)\n    \
         .within(1m)\n    .emit(x: 1)\n",
        "4:1",
        "a result of `T`",
    ),
    // Through a stream that passes the events on.
    (
        "stream T = A\n    .emit(total: v)\nstream U = T\n    .where(timestamp > 0)\nstream S = U\n    \
         .emit(x: total)\n",
        "7:5",
        "a result of `T`",
    ),
    (
        "stream T = A\n    .emit(total: v)\nstream S = merge(T, C)\n    .emit(x: total)\n",
        "5:5",
        "a result of `T`",
    ),
    (
        "stream T = A\n    .emit(total: v)\nstream S = merge(stream L = T.where(total > 50), \
         stream R = C)\n    .emit(x: 1)\n",
        "4:1",
        "a result of `T`",
    ),
    (
        "stream T = A\n    .emit(total: v)\nstream S = T where total > 50 as t\n    .emit(x: 1)\n",
        "4:1",
        "a result of `T`",
    ),
    (
        "stream T = C\n    .emit(total: v)\nstream S = A as a -> T where total > 50 as t\n    \
         .within(1m)\n    .emit(x: 1)\n",
        "4:19",
        "a result of `T`",
    ),
    (
        "stream T = B\n    .emit(total: v)\nstream S = A as a -> T as t\n    .where(total > 50)\n    \
         -> C as c\n    .within(1m)\n    .emit(x: 1)\n",
        "5:5",
        "a result of `T`",
    ),
    (
        "stream T = C\n    .emit(total: v)\npattern P = A as a -> T where total > 50 as t \
         within 1m\nstream S = P\n    .emit(x: 1)\n",
        "4:1",
        "a result of `T`",
    ),
    (
        "connector Out = nats(url: \"nats://localhost:4222\")\nstream S = A\n    \
         .select(total: k)\n    .to(Out, topic: \"by.\" + total)\n",
        "5:5",
        "what the `.select()` before gives",
    ),
    (
        "connector Out = nats(url: \"nats://localhost:4222\")\nstream S = A\n    \
         .select(total: k)\n    .to(Out, topic: total.x)\n",
        "5:5",
        "what the `.select()` before gives",
    ),
    // A field that the type of the event declares, where the constant has no
    // value to give: the topic may be meant for either.
    (
        "connector Out = nats(url: \"nats://localhost:4222\")\nevent D:\n    \
         total: {str: str}\nstream S = D\n    .to(Out, topic: total.x)\n",
        "6:5",
        "a field of the event",
    ),
    (
        "stream T = A\n    .emit(total: v)\nstream M = merge(T, C)\nstream S = M\n    \
         .where(total > 50)\n    .emit(x: 1)\n",
        "6:5",
        "a result of `T`",
    ),
    // One of the two gives the constant itself.
    (
        "stream L = A\n    .select(total: total, v)\nstream R = C\n    .select(total: v * 2, v)\n\
         stream S = merge(L, R)\n    .where(v > total)\n    .emit(x: 1)\n",
        "7:5",
        "a result of `R`",
    ),
    // Where several give it, who does is not said.
    (
        "stream L = A\n    .select(total: v)\nstream R = C\n    .select(total: v * 2)\n\
         stream S = merge(L, R)\n    .where(total > 50)\n    .emit(x: 1)\n",
        "7:5",
        "a result that the stream reads",
    ),
    // The match of a join, where a name alone is a field of one of its sources.
    (
        "stream T = A\n    .emit(k: k, total: v)\nstream S = join(T, C)\n    \
         .on(T.k == C.k)\n    .window(1m)\n    .where(total > 1)\n    .emit(x: 1)\n",
        "7:5",
        "a result of `T`",
    ),
    (
        "stream T = A\n    .emit(k: k, total: v)\nstream S = join(T, C)\n    \
         .on(T.k == C.k)\n    .window(1m)\n    .select(total)\n    .emit(x: 1)\n",
        "7:5",
        "a result of `T`",
    ),
    (
        "stream T = A\n    .emit(k: k, total: v)\nstream J = join(T, C)\n    \
         .on(T.k == C.k)\n    .window(1m)\nstream S = J\n    .emit(x: total)\n",
        "8:5",
        "a result of `T`",
    ),
    // Each event of a step that takes them all.
    (
        "stream T = A\n    .emit(total: v)\nstream S = all T as t\n    .where(total > 50)\n    \
         -> C as c\n    .within(1m)\n    .emit(x: count(t))\n",
        "5:5",
        "a result of `T`",
    ),
    // A field that a `.select()` keeps by its name.
    (
        "event A:\n    v: float\n    total: float\nstream T = A\n    .select(total, v)\n\
         stream S = T\n    .where(total > 50)\n    .emit(x: v)\n",
        "8:5",
        "a result of `T`",
    ),
    // A field that the `event` of its type does not declare.
    (
        "event A:\n    v: float\nevent Sums:\n    n: float\nstream T = A\n    \
         .emit as Sums(n: v, total: v)\nstream S = Sums\n    .where(total > 50)\n    \
         .emit(x: 1)\n",
        "9:5",
        "a field that the `.emit as Sums(...)` of `T` gives",
    ),
    // One of the events of a `merge()`, which another stream passes on.
    (
        "event A:\n    v: float\nevent B:\n    v: float\nevent Sums:\n    n: float\nstream T = A\n    \
         .emit as Sums(n: v, total: v)\nstream M = merge(Sums, B)\nstream S = M\n    \
         .where(total > 50)\n    .emit(x: 1)\n",
        "12:5",
        "a field that the `.emit as Sums(...)` of `T` gives",
    ),
    // A block's own `let` is read from there on.
    (
        "stream T = A\n    .emit(total: v)\nstream S = T\n    .emit(x: [1].map(e => { let y = total\n\
         let total = e\ny + total }))\n",
        "5:5",
        "a result of `T`",
    ),
    // The step of a named pattern, or of the matches that a stream gives.
    (
        "pattern P = A as total -> C as c within 1m\nstream S = P\n    .emit(x: total.v)\n",
        "4:5",
        "the event of a step",
    ),
    (
        "pattern P = A as total -> C as c within 1m\nstream S = P\n    \
         .alert(message: \"by {total.k}\")\n    .emit(x: 1)\n",
        "4:5",
        "the event of a step",
    ),
    (
        "pattern P = A as total -> C as c within 1m\nstream S = P\n    \
         .not(D where v > total.v)\n    .emit(x: 1)\n",
        "4:5",
        "the event of a step",
    ),
    (
        "stream M = A as total -> C as c\n    .within(1m)\nstream S = M\n    \
         .where(total.v > 1)\n    .emit(x: 1)\n",
        "5:5",
        "the event of a step",
    ),
    (
        "stream M = A as total -> C as c\n    .within(1m)\nstream S = M\n    .window(1)\n    \
         .aggregate(x: sum(total.v))\n    .emit(x: x)\n",
        "6:5",
        "the event of a step",
    ),
    (
        "stream M = A as total -> C as c\n    .within(1m)\nstream S = merge(M, D)\n    \
         .emit(x: total.v)\n",
        "5:5",
        "the event of a step",
    ),
    // A field that an `emit` gives, of the function called or of one it calls.
    (
        "fn f(q: float):\n    emit Note(total: q)\nstream S = A\n    .process(f(v))\n    \
         .where(total > 1)\n    .emit(x: 1)\n",
        "6:5",
        "a field that a function emits",
    ),
    (
        "fn f(q: float):\n    g(q)\nfn g(q: float):\n    if q > 1:\n        \
         emit Note(total: q)\nstream S = A\n    .process(f(v))\n    .emit(x: total)\n",
        "9:5",
        "a field that a function emits",
    ),
    (
        "fn f(q: float):\n    emit Note(total: q)\nstream T = A\n    .process(f(v))\n\
         stream S = Note\n    .emit(x: total)\n",
        "7:5",
        "a field that a function emits",
    ),
    // A value made of the constant is another.
    (
        "stream S = A\n    .window(1)\n    .aggregate(total: sum(total))\n    \
         .where(total > 50)\n    .emit(x: 1)\n",
        "5:5",
        "what the `.aggregate()` before gives",
    ),
    // An event given on as it is, under another type.
    (
        "event A:\n    k: str\n    v: float\nevent Note:\n    k: str\nstream T = A\n    \
         .select(total: v, k: k)\n    .emit as Note()\nstream S = Note\n    .emit(x: total)\n",
        "11:5",
        "a field that the `.emit as Note(...)` of `T` gives",
    ),
    (
        "event A:\n    k: str\n    v: float\nevent Note:\n    k: str\nevent Last:\n    k: str\n\
         stream T = A\n    .emit(total: v, k: k)\nstream U = T\n    .emit as Note()\n\
         stream W = Note\n    .emit as Last()\nstream S = Last\n    .where(total > 50)\n    \
         .emit(x: 1)\n",
        "16:5",
        "a field that the `.emit as Last(...)` of `W` gives",
    ),
    (
        "event A:\n    k: str\n    v: float\nevent C:\n    k: str\nevent Note:\n    k: str\n\
         stream T = A\n    .emit(total: v, k: k)\nstream U = join(T, C)\n    .on(T.k == C.k)\n    \
         .window(1m)\n    .emit as Note()\nstream S = Note\n    .emit(x: total)\n",
        "16:5",
        "a field that the `.emit as Note(...)` of `U` gives",
    ),
];

/// A result with the name of a constant: what the name says below is not
/// plain, and one of them is to be renamed.
#[test]
fn a_result_does_not_take_the_name_of_a_constant() {
    for (program, place, given) in RESULTS {
        let clash = format!("const total = 100\n{program}");
        let says = format!("`total` says two things here: a constant, and {given}");
        check_refused(
            &clash,
            place,
            ONE_NAME,
            &[&says, "hint: rename one of them"],
        );
        once(&clash);
        // Renamed, the constant is out of the way.
        let renamed = format!("const highest = 100\n{program}");
        assert!(Program::compile(&renamed).is_ok(), "{}", refused(&renamed));
    }
    // Alone in an `.aggregate()`, it is that before being a field out of a
    // function (E073).
    let alone = "const total = 100\nstream T = A\n    .emit(total: v)\nstream S = T\n    \
                 .window(1)\n    .aggregate(x: total)\n    .emit(x: x)\n";
    let says = "`total` says two things here: a constant, and a result of `T`";
    check_refused(alone, "6:5", ONE_NAME, &[says]);
    once(alone);
    // The alias of the source, in a topic, where a name alone may be either.
    let alias = |constant: &str| {
        format!(
            "const {constant} = \"by.key\"\nconnector Out = nats(url: \"nats://localhost:4222\")\n\
             stream S = A as a\n    .to(Out, topic: a)\n    .emit(x: v)\n"
        )
    };
    let says = "`a` says two things here: a constant, and the name of an event";
    check_refused(
        &alias("a"),
        "4:5",
        ONE_NAME,
        &[says, "hint: rename one of them"],
    );
    once(&alias("a"));
}

/// What every event has, or every match, is no name for a constant that a stream
/// reads: it is refused where it is declared, once.
#[test]
fn a_constant_does_not_take_the_name_of_what_every_event_has() {
    let of_a_match = "stream S = A as a -> C as c\n    .within(1m)\n    @\n    .emit(x: 1)\n";
    let of_an_event =
        "stream S = A\n    @\n    .emit(x: 1)\nstream T = C\n    @\n    .emit(x: 1)\n";
    for (name, reads, held) in [
        ("timestamp", of_an_event, "the time of every event"),
        ("event_type", of_an_event, "the type of every event"),
        (
            "match_duration_ms",
            of_a_match,
            "what every match holds under that name",
        ),
        (
            "match_count",
            of_a_match,
            "what every match holds under that name",
        ),
        (
            "match_rate",
            of_a_match,
            "what every match holds under that name",
        ),
    ] {
        for reader in [
            ".where(@ == 1)",
            ".where(1 in [@])",
            ".select(x: @)",
            ".select(@)",
            ".print(@)",
            ".alert(message: \"{@}\")",
        ] {
            let program = format!(
                "const {name} = 1\n{}",
                reads.replace('@', &reader.replace('@', name))
            );
            let says =
                format!("`{name}` says two things where a stream reads it: a constant, and {held}");
            let line = if reads == of_a_match { "4:5" } else { "3:5" };
            check_refused(
                &program,
                "1:1",
                ONE_NAME,
                &[
                    &says,
                    "hint: give the constant another name",
                    &format!("{line}: `{name}` is read here"),
                ],
            );
            // The output has its own `timestamp`, whatever a `.select()` gives (E048).
            if reader != ".select(@)" || reads == of_a_match {
                once(&program);
            }
        }
        // A function reads no event, nor does a stream that does not name it.
        let program = format!(
            "const {name} = 1\nfn most() -> int:\n    return {name}\nstream S = A\n    \
             .emit(x: most())\n"
        );
        check_gives(&program, &json!(1));
    }
    // Where no match is read, no event has that name. One given on whole has it.
    let read = "stream S = A\n    .emit(x: match_count)\n";
    check_gives(&format!("const match_count = 1\n{read}"), &json!(1));
    let whole = format!(
        "const match_count = 1\nevent A:\n    k: str\nevent Note:\n    k: str\n\
         stream M = A as a -> A as b\n    .within(1m)\n    .emit as Note()\n{}",
        read.replace("= A", "= Note")
    );
    check_refused(
        &whole,
        "10:5",
        ONE_NAME,
        &[
            "`match_count` says two things here: a constant, and a field that the \
           `.emit as Note(...)` of `M` gives",
        ],
    );
}

/// A `.select()` names by its place a field that an event of the program declares,
/// or a result of the event it reads, and the constant of that name otherwise.
#[test]
fn a_select_by_place_gives_the_field_or_the_constant() {
    let declared = "event A:\n    v: float\n    total: float\n";
    for (events, ops, gives) in [
        ("", ".select(total)", json!(100)),
        ("", ".where(v > 1)\n    .select(v, total)", json!(100)),
        ("event A:\n    v: float\n", ".select(v, total)", json!(100)),
        ("", ".select(total: total)\n    .select(total)", json!(100)),
        ("", ".select(total: v)\n    .select(total)", json!(5.0)),
        (
            "",
            ".window(1)\n    .aggregate(total: sum(v))\n    .select(total)",
            json!(5.0),
        ),
        // The event at hand has none.
        (declared, ".select(total)", Value::Null),
        (
            declared,
            ".select(total: v)\n    .select(total)",
            json!(5.0),
        ),
    ] {
        let stream = format!("stream S = A\n    {ops}\n    .emit()\n");
        let program = format!("const total = 100\n{events}{stream}");
        let result = results(&program, &EVENTS[..1]).remove(0);
        assert_eq!(result["total"], gives, "{program}");
    }
}

/// A key is the name of a field: a constant of that name is not read there.
#[test]
fn a_key_does_not_take_the_name_of_a_constant() {
    let says = [
        "`k` says two things here: a constant, and the field to partition by",
        "hint: rename one of them: a key is the name of a field, and no constant is read there",
    ];
    for (place, program) in [
        (
            "3:5",
            "stream S = A\n    .partition_by(k)\n    .window(1)\n    .aggregate(x: count())\n    \
             .emit(x: x)\n",
        ),
        (
            "4:5",
            "stream S = A as a -> B as b\n    .within(1m)\n    .partition_by(k)\n    \
             .emit(x: 1)\n",
        ),
        (
            "2:1",
            "pattern P = A as a -> B as b within 1m partition by k\nstream S = P\n    \
             .emit(x: 1)\n",
        ),
    ] {
        let program = format!("const k = \"z\"\n{program}");
        check_refused(&program, place, ONE_NAME, &says);
        once(&program);
        check_gives(&program.replace("const k", "const zone"), &json!(1));
        // One that is computed has no value there either.
        let computed = program.replace("= \"z\"", "= upper(\"z\")");
        let says = "`k` has no value where it is read: it is computed by `upper(\"z\")`";
        check_refused(&computed, "1:1", "E055", &[says]);
        once(&computed);
        check_gives(&computed.replace("const k", "const zone"), &json!(1));
    }
    // The event has the field for certain: it is the key, which a warning says.
    let declared = "const k = upper(\"z\")\nevent A:\n    k: str\nstream S = A\n    \
                    .partition_by(k)\n    .window(1)\n    .aggregate(x: count())\n    \
                    .emit(x: x)\n";
    let says =
        "`k` says two things here: a constant, which is computed, and a field of the event, \
                which is the one read";
    check_warned(declared, "5:5", "W018", &[says, "hint: rename one of them"]);
    check_gives(declared, &json!(1));
}

/// The name of a constant is the constant's wherever no result has it.
#[test]
fn a_constant_is_read_where_no_result_has_its_name() {
    let programs: &[(&str, Value)] = &[
        // Two streams that never meet.
        (
            "const total = 1\nstream T = B\n    .window(1)\n    .aggregate(total: sum(v))\n\
             stream S = A\n    .where(v > total)\n    .emit(x: v)\n",
            json!(5.0),
        ),
        // Nothing below reads it.
        (
            "const total = 1\nstream S = A\n    .where(v > total)\n    .window(1)\n    \
             .aggregate(total: sum(v), x: last(v))\n    .emit(x: x)\n",
            json!(5.0),
        ),
        // The result is the constant itself.
        (
            "const lim = 1\nstream T = A\n    .where(v > lim)\n    .emit(v: v, lim: lim)\n\
             stream S = T\n    .where(v > lim)\n    .emit(x: lim)\n",
            json!(1),
        ),
        (
            "const lim = 1\nstream T = A\n    .emit(v: v, lim: 1)\nstream S = T\n    \
             .where(v > lim)\n    .emit(x: v)\n",
            json!(5.0),
        ),
        (
            "const one = 1\nconst lims = {a: [one, [2, 3]], b: 0..one}\nstream T = A\n    \
             .emit(v: v, lims: {a: [1, [2, 3]], b: 0..1})\nstream S = T\n    \
             .where(v > lims.a[0])\n    .emit(x: v)\n",
            json!(5.0),
        ),
        // So it is through an `.aggregate()`, whose window has it alone.
        (
            "const site = \"rome\"\nstream S = A\n    .window(1)\n    \
             .aggregate(n: count(), site: last(site))\n    .where(n == 1)\n    \
             .emit(x: site)\n",
            json!("rome"),
        ),
        (
            "const lim = 4\nstream S = A\n    .window(1)\n    \
             .aggregate(v: last(v), lim: lim)\n    .where(v > lim)\n    .emit(x: lim)\n",
            json!(4),
        ),
        // The alias says which of the two is read.
        (
            "const lim = 100\nstream T = A\n    .emit(lim: v)\nstream S = T as t\n    \
             .where(t.lim < 50)\n    .emit(x: t.lim)\n",
            json!(5.0),
        ),
        // A function reads the constant.
        (
            "const total = 100\nfn most() -> int:\n    return total\nstream S = A\n    \
             .window(1)\n    .aggregate(total: sum(v))\n    .emit(x: most())\n",
            json!(100),
        ),
        // So does the parameter of a lambda bind its own.
        (
            "const x = 100\nstream T = A\n    .emit(x: v, xs: xs)\nstream S = T\n    \
             .emit(x: xs.map(x => x + 1))\n",
            json!([2, 3, 4]),
        ),
        // The events of a declared type come from outside too.
        (
            "const v = 1\nevent A:\n    v: float\nevent T:\n    v: float\nstream T = A\n    \
             .emit(v: 7)\nstream S = T\n    .where(v < 5)\n    .emit(x: 1)\n",
            json!(1),
        ),
        // An event given on as it is has the constant itself.
        (
            "const total = 100\nevent A:\n    k: str\nevent Other:\n    total: int\n\
             event Note:\n    k: str\nevent Last:\n    k: str\nstream T = A\n    \
             .select(total: total, k: k)\n    .emit as Note()\nstream U = Note\n    \
             .emit as Last()\nstream S = Last\n    .emit(x: total)\n",
            json!(100),
        ),
        // A computed `let` takes the place of no name: the result is read.
        (
            "let total = max([100, 2])\nstream S = A\n    .window(1)\n    \
             .aggregate(total: sum(v))\n    .emit(x: total)\n",
            json!(5.0),
        ),
        // A match has the fields of its steps under their aliases, and
        // what a function emits has its own names.
        (
            "const total = 100\nstream T = A\n    .emit(total: v)\nstream S = T as t -> C as c\n    \
             .within(1m)\n    .emit(x: total)\n",
            json!(100),
        ),
        // No stream reads the step, nor the field that a function emits.
        (
            "const total = 4\npattern P = A as a -> C as total within 1m\nstream T = P\n    \
             .emit(y: a.v)\nstream S = A\n    .where(v > total)\n    .emit(x: total)\n",
            json!(4),
        ),
        (
            "const total = 100\nfn f(q: float):\n    emit Other(total: q)\nfn g(q: float):\n    \
             emit Note(n: q)\nstream T = A\n    .process(f(v))\nstream S = A\n    \
             .process(g(v))\n    .where(n < total)\n    .emit(x: total)\n",
            json!(100),
        ),
        // The function emits the constant itself.
        (
            "const total = 100\nfn f(q: float):\n    emit Note(total: total, n: q)\nstream S = A\n    \
             .process(f(v))\n    .where(n < total)\n    .emit(x: total)\n",
            json!(100),
        ),
        // One that is computed takes the place of no field that is emitted.
        (
            "let total = max([100, 2])\nfn f(q: float):\n    emit Note(total: q)\nstream S = A\n    \
             .process(f(v))\n    .emit(x: total)\n",
            json!(5.0),
        ),
        // In the argument of the aggregate itself, the event before it.
        (
            "const total = 2\nstream S = A\n    .window(1)\n    .aggregate(total: sum(v * total))\n    \
             .emit(x: 1)\n",
            json!(1),
        ),
        // The name in a `.select()` alone is that of a field, and so is the
        // one that a trend compares.
        (
            "const total = 100\nstream S = A\n    .select(total: v)\n    .select(total)\n    \
             .emit(x: 1)\n",
            json!(1),
        ),
        (
            "const v = 100\nstream S = A as a -> all B.increasing(v) as b -> C as c\n    \
             .within(1m)\n    .emit(x: count(b))\n",
            json!(2),
        ),
    ];
    for (program, gives) in programs {
        check_gives(program, gives);
    }
    // A parameter of a `.to()` that is no topic is read when the program loads.
    let program = "const level = 1\nconnector Out = mqtt(host: \"localhost\")\nstream S = A\n    \
                   .emit(level: v)\n    .to(Out, topic: \"t\", qos: level)\n";
    let loaded = Program::compile(program).unwrap();
    assert_eq!(loaded.sinks()[0].extra_params["qos"], "1");
}

/// The value of a `let` may be an expression of the constants before it.
#[test]
fn a_let_of_constants_is_a_constant() {
    check_fair(
        "const A2 = 5\nlet B2 = A2 * 2 - 6\nstream S = A\n    .where(v > B2)\n    .emit(x: B2)\n",
        &json!(4),
    );
}

/// A function reads what it is given, its own names and the constants of the
/// program: a `var` of the program is none of these.
#[test]
fn a_function_reads_no_var() {
    let counts = "var seen = 0\nfn f() -> int:\n    seen := seen + 1\n    return seen\n\
                  stream S = A\n    .emit(x: f())\n";
    check_warned(
        counts,
        "3:5",
        "W055",
        &[
            "`seen` has no value here unless the event carries a field `seen`",
            "hint: a function reads no `var`, whose value changes, and keeps nothing from a call \
             to the next: declare it `let seen = ...`, or count in an `.aggregate()`",
        ],
    );
    let tests = "@ limit = 2\nfn high(v: float) -> bool:\n    return v > limit\nstream S = A\n    \
                 .where(high(v))\n    .emit(x: v)\n";
    check_warned(
        &tests.replace('@', "var"),
        "3:5",
        "W055",
        &["`limit` has no value here", "declare it `let limit = ...`"],
    );
    check_fair(&tests.replace('@', "let"), &json!(5.0));
    let computed = tests.replace("@ limit = 2", "let limit = max([1, 2])");
    check_refused(
        &computed,
        "1:1",
        "E055",
        &[
            "`limit` has no value where it is read: it is computed by `max([1, 2])`",
            "3:5: `limit` is read here",
        ],
    );
    // A step of the match that it is called for, by itself or by another
    // function, or of one that comes before the step whose condition calls it.
    let of_a_step = |alias: &str, read: &str| {
        format!(
            "var {alias} = 0\nfn f() -> any:\n    return {read}\nfn g() -> any:\n    return f()\n\
             stream S = A as a -> B as b\n    .within(1m)\n    .emit(x: g())\n"
        )
    };
    for (read, value) in [
        ("b.v", json!(7.0)),
        ("b?.v", json!(7.0)),
        ("b.LEN", json!(1)),
        ("count(b)", json!(1)),
        ("first(b).v", json!(7.0)),
        ("b[0].v", json!(7.0)),
        ("collect(b.v)", json!([7.0])),
        ("sum(b.v) + a.v", json!(12.0)),
    ] {
        check_fair(&of_a_step("b", read), &value);
    }
    let in_a_step = "var a = 0\nfn above(v: float) -> bool:\n    return v > a.v\n\
                     stream S = A as a -> B where above(v) as b\n    .within(1m)\n    .emit(x: b.v)\n";
    check_fair(in_a_step, &json!(7.0));
    let below = of_a_step("b", "b.v").replace("stream S", "stream M");
    let below = below.replace(
        "    .emit(x: g())\n",
        "stream S = M as m\n    .emit(x: g())\n",
    );
    check_fair(&below, &json!(7.0));
    // The alias alone is no value, and another name none of its steps.
    for (alias, read) in [("b", "b + 1"), ("c", "c.v")] {
        check_warned(
            &of_a_step(alias, read),
            "3:5",
            "W055",
            &[&format!(
                "has no value here unless the event carries a field `{alias}`"
            )],
        );
    }
    // Its own variable of that name, a parameter, and that of a `for`.
    check_fair(
        "var seen = 0\nfn f() -> int:\n    var seen = 1\n    seen := seen + 1\n    return seen\n\
         stream S = A\n    .emit(x: f())\n",
        &json!(2),
    );
    check_fair(
        "var seen = 5\nfn f(xs: [int]) -> int:\n    var t = 0\n    for seen in xs:\n        \
         t := t + seen\n    return t\nstream S = A\n    .emit(x: f(xs))\n",
        &json!(6),
    );
    // One that it gives further down.
    check_warned(
        "const top = 5\nfn f(v: float) -> float:\n    let double = top * v\n    let top = 7\n    \
         return double + top\nstream S = A\n    .emit(x: f(v))\n",
        "3:5",
        "W055",
        &[
            "`top` has no value here unless the event carries a field `top`",
            "hint: the function gives `top` a value further down: rename one of the two",
        ],
    );
}

#[test]
fn a_map_gives_a_key_once() {
    let twice = EMIT.replace('@', "{a: 1, b: 2, a: v}");
    check_refused(
        &twice,
        "2:5",
        "E049",
        &["a map gives its key `a` twice, and keeps the last"],
    );
    once(&twice);
    check_fair(
        &EMIT.replace('@', "{a: 1, b: 2, c: {a: v}}"),
        &json!({ "a": 1, "b": 2, "c": { "a": 5.0 } }),
    );
    // The map of a constant is refused where it is declared, whatever reads it.
    let read = "stream S = A\n    .where(MAP[\"a\"] < v)\n    .emit(x: MAP)\n";
    let declared = "const MAP = {a: 1, a: 2}\n";
    for (program, place) in [
        (format!("{declared}{read}"), "1:1"),
        (format!("{read}{declared}"), "4:1"),
    ] {
        check_refused(&program, place, "E049", &["a map gives its key `a` twice"]);
        once(&program);
    }
    // So is one that it holds deeper, and one that is written beside a constant.
    let read = EMIT.replace('@', "MAP");
    let beside = EMIT.replace('@', "[{a: 1, a: 2}, MAP][0]");
    for (program, place) in [
        (format!("const MAP = {{b: {{a: 1, a: 2}}}}\n{read}"), "1:1"),
        (
            format!("const MAP = {{b: [1, {{a: 1, a: 2}}]}}\n{read}"),
            "1:1",
        ),
        (format!("{beside}const MAP = {{b: 1}}\n"), "2:5"),
    ] {
        check_refused(&program, place, "E049", &["a map gives its key `a` twice"]);
        once(&program);
    }
}

#[test]
fn a_parameter_has_a_name_of_its_own() {
    let twice = "fn f(a: float, a: float) -> float:\n    return a\nstream S = A\n    \
                 .emit(x: f(v, w))\n";
    check_refused(
        twice,
        "1:1",
        ONE_NAME,
        &[
            "function 'f' has two parameters `a`, and reads the last under that name",
            "hint: rename one of them",
        ],
    );
    once(twice);
    let lambda = EMIT.replace('@', "xs.sliding_pairs().map((a, a) => a)");
    check_refused(
        &lambda,
        "2:5",
        ONE_NAME,
        &["a lambda has two parameters `a`"],
    );
    // `_` is not read.
    let unread = "fn f(_: float, _: float, a: float) -> float:\n    return a\nstream S = A\n    \
                  .emit(x: f(v, v, w))\n";
    check_fair(unread, &json!(2.0));
}

/// `true`, `false` and `null` are written so: `True` is the name of a field.
#[test]
fn a_word_of_another_language_is_no_field() {
    let read =
        |name: &str| format!("`{name}` has no value here: it is read as a field of the event");
    for (name, word) in [
        ("True", "true"),
        ("TRUE", "true"),
        ("False", "false"),
        ("None", "null"),
        ("NULL", "null"),
        ("Null", "null"),
    ] {
        let program = EMIT.replace('@', &format!("coalesce({name}, 1)"));
        let hint = format!(
            "hint: write `{word}`; a field that the event holds under the name `{name}` is read \
             once declared"
        );
        check_refused(&program, "2:5", "E055", &[&read(name), &hint]);
        once(&program);
    }
    check(
        "E055",
        &[
            (
                WHERE,
                "zs == None",
                "2:5",
                &[&read("None"), "hint: write `zs is null`"],
                json!(5.0),
            ),
            (
                WHERE,
                "None != s",
                "2:5",
                &[&read("None"), "hint: write `s is not null`"],
                json!(5.0),
            ),
        ],
    );
    // Said once, where more is wrong with it.
    let compared = WHERE.replace('@', "v > None");
    check_refused(
        &compared,
        "2:5",
        "E055",
        &[&read("None"), "hint: write `null`"],
    );
    once(&compared);
    let is = WHERE.replace('@', "zs is None");
    check_refused(
        &is,
        "2:5",
        "E063",
        &["`zs is None`: `is` compares with `null` only"],
    );
    once(&is);
    // A field of that name, once declared, and a parameter.
    let carried: Events<'_> = &[("A", r#""v": 5.0, "None": 3"#)];
    let declared = "event A:\n    v: float\n    None: int\nstream S = A\n    .emit(x: None)\n";
    assert_eq!(results(declared, carried), vec![json!({ "x": 3 })]);
    check_fair(
        "fn f(None: float) -> float:\n    return None\nstream S = A\n    .emit(x: f(v))\n",
        &json!(5.0),
    );
}

/// A field that a type declares and that the `.emit as` of the program
/// leaves out is read as missing.
#[test]
fn a_field_left_out_by_the_program_is_warned_about() {
    let program = |field: &str, given: &str| {
        format!(
            "event A:\n    k: str\n    v: float\nevent Al:\n    who: str\n    {field}\nstream T = A\n    \
             .emit as Al(who: k{given})\nstream S = Al\n    .emit(x: who, y: score)\n"
        )
    };
    check_warned(
        &program("score: float", ""),
        "10:5",
        "W055",
        &[
            "`score` has no value here for the events of `T`: its `.emit as Al(...)` leaves out \
             `score`, which `event Al` declares",
            "hint: give it there, `score: ...`, or end its type with `?` in `event Al`",
        ],
    );
    // A `.select()` that gives it on by its name reads it too.
    let on = program("score: float", "").replace(".emit(x: who, y: score)", ".select(who, score)");
    let says = "`score` has no value here for the events of `T`";
    check_warned(&format!("{on}    .emit(x: who)\n"), "10:5", "W055", &[says]);
    let of_the_event = program("timestamp: int", "").replace("y: score", "y: timestamp");
    for fair in [
        program("score: float", ", score: v"),
        program("score: float?", ""),
        program("score: [float]?", ""),
        program("score: {str: int}?", ""),
        // The time of an event is read on each.
        of_the_event,
        // With nothing named, the event has the fields it came with.
        "event A:\n    who: str\n    v: float\nevent Al:\n    who: str\n    v: float\nstream T = A\n    \
         .emit as Al()\nstream S = Al\n    .emit(x: who, y: v)\n"
            .to_string(),
    ] {
        assert!(warnings(&fair).is_empty(), "{fair}\n{:?}", warnings(&fair));
    }
}

/// An absence is known once a time has passed, and a pattern says which.
#[test]
fn an_absence_has_a_within() {
    // Two streams read it: what is missing is in the pattern, once.
    let absence = |within: &str| {
        format!(
            "pattern P = A as a -> NOT D{within}\nstream S = P\n    .emit(x: a.v)\nstream T = P\n    \
             .emit(y: a.v)\n"
        )
    };
    check_refused(
        &absence(""),
        "1:1",
        "E045",
        &[
            "`pattern P = ...` ends with `NOT D` and has no `within`: an absence is known once a \
             time has passed with no `D`, so the stream never emits",
            "hint: add `within 5m` to `pattern P = ...`: the match comes out when it passes",
        ],
    );
    once(&absence(""));
    // The `D` comes past the second of the first `A`, and within that of the
    // other.
    let later: Events<'_> = &[
        ("A", r#""v": 5.0"#),
        ("A", r#""v": 6.0"#),
        ("D", r#""v": 7.0"#),
    ];
    let bounded = absence(" within 1s");
    assert!(warnings(&bounded).is_empty(), "{:?}", warnings(&bounded));
    assert_eq!(results(&bounded, later), vec![json!({ "x": 5.0 })]);
}

/// With no `within`, a closure held to the very next event ends at any other
/// type that the pattern reads, were it only an absence's or an operand's.
#[test]
fn a_strict_closure_ends_at_the_type_of_an_absence_or_of_an_operand() {
    let (a, b) = (("A", r#""v": 1.0"#), ("B", r#""v": 2.0"#));
    let (c, d) = (("C", r#""v": 3.0"#), ("C", r#""v": 4.0"#));
    let program = |steps: &str, strict: &str| {
        format!("pattern P = {steps}\nstream S = P{strict}\n    .longest()\n    .emit(x: z.v)\n")
    };
    let rows: [(&str, Events<'_>); 2] = [
        ("(A as a and B as b)", &[a, b, c, a, d]),
        ("C as a -> NOT A", &[c, c, a, d]),
    ];
    for (before, events) in rows {
        for ended in [
            program(&format!("{before} -> all strict C as z"), ""),
            program(&format!("{before} -> all C as z"), "\n    .strict()"),
        ] {
            assert_eq!(results(&ended, events), [json!({ "x": 3.0 })], "{ended}");
        }
    }
    // Nothing ends it in a pattern that reads the closure's type alone.
    for before in ["C as a", "(C as a and C as b)"] {
        let endless = program(&format!("{before} -> all strict C as z"), "");
        let why = "the pattern reads no type but `C`";
        check_refused(&endless, "3:5", "E045", &[why]);
    }
}

/// A sequence with no bound keeps each start that nothing completes, up to
/// as many as the engine holds: right on a file, and a warning.
#[test]
fn a_sequence_without_a_within_is_warned_about() {
    let kept = "a start that no later step completes is kept, and once the engine holds as many \
                as it may, it drops each new start";
    let written = "stream S = A as a -> C as c\n    .emit(x: c.v)\n";
    check_warned(
        written,
        "1:19",
        "W045",
        &[
            "the sequence has no `.within()`: ",
            kept,
            "hint: add `.within(5m)`, the longest time from the first step to the last",
        ],
    );
    check_gives(written, &json!(1.0));
    let named = "pattern P = A as a -> C as c\nstream S = P\n    .emit(x: c.v)\n";
    check_warned(
        named,
        "2:1",
        "W045",
        &[
            "`pattern P = ...` has no `within`: ",
            kept,
            "hint: add `within 5m` to `pattern P = ...`",
        ],
    );
    check_warned(
        "stream S = sequence(a: A, c: C)\n    .emit(x: c.v)\n",
        "1:1",
        "W045",
        &["the sequence has no `.within()`"],
    );
    for fair in [
        "stream S = A as a -> C as c\n    .within(1m)\n    .emit(x: c.v)\n",
        "pattern P = A as a -> C as c within 1m\nstream S = P\n    .emit(x: c.v)\n",
        // A run ends at the first event that does not follow.
        "stream S = C as c -> D as d\n    .strict()\n    .emit(x: d.v)\n",
        // One step.
        "pattern P = C as c\nstream S = P\n    .emit(x: c.v)\n",
    ] {
        check_fair(fair, &json!(1.0));
    }
    // A trend moves its start: the engine holds one for each group.
    for trend in [
        "stream S = A as a -> all A.increasing(v) as r\n    .emit(x: r.v)\n",
        "stream S = A as a -> all A where v > r.v as r -> C as c\n    .emit(x: r.v)\n",
        "pattern P = A as a -> all A where v > r.v as r\nstream S = P\n    .emit(x: r.v)\n",
    ] {
        let warned = warnings(trend).join("\n");
        assert!(!warned.contains("W045"), "{trend}\n{warned}");
    }
}

/// A window slides over each event, and over a bounded number of times.
#[test]
fn a_window_slides_within_its_size() {
    let window = |args: &str| {
        format!("stream S = A\n    .window({args})\n    .aggregate(x: count())\n    .emit(x: x)\n")
    };
    for (args, says) in [
        (
            "5, sliding: 10",
            "`.window(5, sliding: 10)`: a slide longer than the window would leave the events \
             between two windows out of every one",
        ),
        (
            "5s, sliding: 10s",
            "`.window(5s, sliding: 10s)`: a slide longer",
        ),
    ] {
        check_refused(
            &window(args),
            "2:5",
            "E013",
            &[says, "hint: make the slide at most the window's size"],
        );
        once(&window(args));
    }
    check_refused(
        &window("1h, sliding: 1ms"),
        "2:5",
        "E013",
        &[
            "`.window(1h, sliding: 1ms)` puts each event in 3600000 windows, and the most is 100000",
            "hint: slide by `36ms` or more",
        ],
    );
    for fair in [
        "1",
        "5, sliding: 5",
        "1h, sliding: 36ms",
        "10s, sliding: 1s",
    ] {
        assert!(warnings(&window(fair)).is_empty(), "{fair}");
    }
    check_gives(&window("1h, sliding: 36ms"), &json!(1));
}

#[test]
fn an_argument_is_given_once() {
    let connector = "connector M = mqtt (host: \"localhost\", port: 1883@)\nstream S = A.from(M, \
                     topic: \"t\"#)\n    .emit(x: v)\n    .to(M, topic: \"u\"%)\n";
    let given = |c: &str, from: &str, to: &str| {
        connector
            .replace('@', c)
            .replace('#', from)
            .replace('%', to)
    };
    let once_each = "hint: give each argument once";
    for (program, place, says) in [
        (
            given(", host: \"other\"", "", ""),
            "1:1",
            "the connector declaration is given `host:` twice",
        ),
        (
            given("", ", topic: \"v\"", ""),
            "2:1",
            "`.from()` is given `topic:` twice",
        ),
        (
            given("", "", ", topic: \"v\""),
            "4:5",
            "`.to()` is given `topic:` twice",
        ),
        (
            "stream S = A\n    .log(level: \"info\", message: \"m\", level: \"warn\")\n    \
             .emit(x: v)\n"
                .to_string(),
            "2:5",
            "`.log()` is given `level:` twice",
        ),
        (
            "stream S = A\n    .watermark(out_of_order: 5s, out_of_order: 1s)\n    .emit(x: v)\n"
                .to_string(),
            "2:5",
            "`.watermark()` is given `out_of_order:` twice",
        ),
    ] {
        check_refused(&program, place, "E080", &[says, once_each]);
        once(&program);
    }
    assert!(Program::check(&given("", "", "")).is_ok());
}

#[test]
fn a_config_block_that_nothing_reads_is_warned_about() {
    let program = "config mqtt {\n    broker: \"localhost\"\n}\nstream S = A\n    .emit(x: v)\n";
    check_warned(
        program,
        "1:1",
        "W106",
        &[
            "no stream and no connector reads the block `config mqtt`",
            "hint: declare the connection, `connector Name = mqtt (...)`, and name it in a \
             `.from()` or a `.to()`",
        ],
    );
    check_warned(
        &program.replace("mqtt", "limits"),
        "1:1",
        "W106",
        &["hint: take it out, unless the program that the engine is built into reads it"],
    );
}

/// A `.partition_by()` gives each key a window, an aggregate or a sequence of
/// its own: with none of them it does nothing.
#[test]
fn a_partition_has_something_to_keep_by_key() {
    check_warned(
        "stream S = A\n    .partition_by(k)\n    .where(v > 1)\n    .emit(x: v)\n",
        "2:5",
        "W002",
        &[
            ".partition_by() partitions nothing here: a window, an aggregate or a sequence keeps \
             its events by the key, and the stream has none",
            "hint: remove it, or write the .window() it is for after it",
        ],
    );
    for fair in [
        "stream S = A\n    .partition_by(k)\n    .window(1)\n    .aggregate(x: count())\n    .emit(x: x)\n",
        "stream S = A as a -> C as c\n    .partition_by(k)\n    .within(1m)\n    .emit(x: 1)\n",
        "pattern P = A as a -> C as c within 1m\nstream S = P\n    .partition_by(k)\n    \
         .emit(x: 1)\n",
        "stream S = sequence(a: A, c: C)\n    .partition_by(k)\n    .within(1m)\n    .emit(x: 1)\n",
    ] {
        check_fair(fair, &json!(1));
    }
}

/// The second step to take an alias is the one it reads, before a field.
#[test]
fn an_alias_names_one_step() {
    let twice = "stream S = A as a -> C as a\n    .within(1m)\n    .emit(x: @)\n";
    for (read, value) in [
        ("a.v", json!(1.0)),
        ("first(a).v", json!(5.0)),
        ("count(a)", json!(2)),
        ("collect(a.v)", json!([5.0, 1.0])),
    ] {
        let twice = twice.replace('@', read);
        check_warned(
            &twice,
            "1:19",
            "W036",
            &[
                "`a` names two steps, 'A' and 'C': `a.x` reads the event of the second",
                "hint: give each step an alias of its own",
            ],
        );
        check_gives(&twice, &value);
    }
    let named = "pattern P = A as a -> C as a within 1m\nstream S = P\n    .emit(x: a.v)\n";
    check_warned(named, "1:1", "W036", &["`a` names two steps, 'A' and 'C'"]);
    for fair in [
        // Each step compared with the one before.
        "stream S = A as t -> C where v < t.v as t\n    .within(1m)\n    .emit(x: t.v)\n",
        // One of the two, whichever came.
        "pattern P = (A as a) or (C as a) within 1m\nstream S = P\n    .emit(x: a.v)\n",
        "pattern P = A as a -> (C as c or D as c) within 1m\nstream S = P\n    .emit(x: c.v)\n",
    ] {
        check_fair(fair, &json!(1.0));
    }
}

/// `match_count` is a number of the match, and the field `count` of a step
/// named `match`.
#[test]
fn an_alias_is_not_match() {
    let program = "stream S = A as match -> C as c\n    .within(1m)\n    .emit(x: match.v)\n";
    check_warned(
        program,
        "1:1",
        "W047",
        &[
            "the alias `match` starts the names of the numbers of the match: `match_count` is the \
             field `count` of that step where its event has one",
            "hint: rename it",
        ],
    );
    check_gives(program, &json!(5.0));
    // Its field of the name of one can be anything.
    let named = program.replace(
        ".within(1m)",
        ".within(1m)\n    .where(match.match_count != \"b\")",
    );
    check_warned(
        &named,
        "1:1",
        "W047",
        &["the alias `match` starts the names"],
    );
}

/// The events of the tables hold what the rows say of them.
#[test]
fn the_events_carry_no_name_of_a_constant() {
    for (_, fields) in EVENTS {
        for name in ["total", "lim", "limit", "nick", "zs", "active", "seen"] {
            assert!(!fields.contains(&format!("\"{name}\"")), "{name}: {fields}");
        }
    }
}
