//! A name that nothing gives has no value whatever the events, and is
//! refused at load; the nearest program that gives it works.
//!
//! After a `.select()`, an `.aggregate()` or an `.emit()` with fields, an
//! event holds the names the operator gave and no other, for the operators
//! after it and for the streams that read the stream. A read of another name
//! drops every event from a `.where()` and leaves the field out of an
//! `.emit()`; a window by a key that is not there takes no event.

mod common;

use common::{check_gives, check_refused, refused, results, Events, DECLARED, EVENTS, TWICE};
use serde_json::{json, Value};
use varpulis_engine::Program;

const NAMES: &str = "E055";

/// A stream whose results hold `k` and `total`.
const BIG: &str = "stream Big = A\n    .where(v > 1)\n    .emit(k: k, total: v)\n";
/// The five events, in one stream.
const ALL: &str = "stream All = merge(A, B, C, D)\n";

/// Each row: a program with `@` for the name it reads, a name that nothing
/// gives, with the place of its error and what it says, and a name that has
/// a value, with it.
struct Row {
    program: String,
    refused: &'static str,
    place: &'static str,
    says: [&'static str; 2],
    works: &'static str,
    gives: Value,
}

fn row(
    program: impl Into<String>,
    (refused, place, says): (&'static str, &'static str, [&'static str; 2]),
    (works, gives): (&'static str, Value),
) -> Row {
    Row {
        program: program.into(),
        refused,
        place,
        says,
        works,
        gives,
    }
}

fn check(rows: Vec<Row>) {
    for row in rows {
        let program = row.program.replace('@', row.refused);
        check_refused(&program, row.place, NAMES, &row.says);
        check_gives(&row.program.replace('@', row.works), &row.gives);
    }
}

#[test]
fn after_a_select_the_event_holds_its_names() {
    let gives_v = "the `.select()` before gives `v` and nothing else";
    check(vec![
        row(
            "stream S = A\n    .select(v)\n    .emit(x: @)\n",
            (
                "k",
                "3:5",
                [gives_v, "hint: give it in the `.select()`: `k: k`"],
            ),
            ("v", json!(5.0)),
        ),
        row(
            "stream S = A\n    .select(v)\n    .where(@ > 1)\n    .emit(x: v)\n",
            ("w", "3:5", ["`w` has no value here", gives_v]),
            ("v", json!(5.0)),
        ),
        row(
            "stream S = A\n    .select(total: v, k)\n    .emit(x: @)\n",
            (
                "totl",
                "3:5",
                [
                    "gives `total` and `k`, and nothing else",
                    "hint: did you mean `total`?",
                ],
            ),
            ("total", json!(5.0)),
        ),
        // The names of a second list are read in the first.
        row(
            "stream S = A\n    .select(v, w)\n    .select(@, y: v)\n    .emit(x: y)\n",
            ("k", "3:5", ["`k` has no value here", "gives `v` and `w`"]),
            ("w", json!(5.0)),
        ),
        // The type of the event and the alias of the source read it as it
        // has become.
        row(
            "stream S = A\n    .select(v)\n    .emit(x: A.@)\n",
            ("k", "3:5", ["`A.k` has no value here", gives_v]),
            ("v", json!(5.0)),
        ),
        row(
            "stream S = A as a\n    .select(v)\n    .emit(x: a.@)\n",
            ("k", "3:5", ["`a.k` has no value here", gives_v]),
            ("v", json!(5.0)),
        ),
        row(
            "stream S = A as a\n    .select(v)\n    .emit(x: a?.@)\n",
            ("k", "3:5", ["`a.k` has no value here", gives_v]),
            ("v", json!(5.0)),
        ),
        // In each operator that evaluates an expression.
        row(
            "stream S = A\n    .select(v)\n    .print(@)\n    .emit(x: v)\n",
            ("k", "3:5", ["`k` has no value here", gives_v]),
            ("v", json!(5.0)),
        ),
        row(
            "stream S = A\n    .select(v)\n    .log(message: \"m\", data: @)\n    .emit(x: v)\n",
            ("k", "3:5", ["`k` has no value here", gives_v]),
            ("v", json!(5.0)),
        ),
        row(
            format!(
                "{TWICE}fn note(x: float):\n    emit Note(y: twice(x))\nstream S = A\n    \
                 .select(v)\n    .process(note(@))\n    .emit(x: y)\n"
            ),
            ("w", "7:5", ["`w` has no value here", gives_v]),
            ("v", json!(10.0)),
        ),
        row(
            "stream S = A\n    .select(v)\n    .window(1)\n    .aggregate(t: sum(@))\n    \
             .emit(x: t)\n",
            ("w", "4:5", ["`w` has no value here", gives_v]),
            ("v", json!(5.0)),
        ),
        row(
            "stream S = A\n    .select(v)\n    .window(1)\n    .aggregate(t: count(distinct(@)))\n    \
             .emit(x: t)\n",
            ("k", "4:5", ["`k` has no value here", gives_v]),
            ("v", json!(1)),
        ),
    ]);
}

#[test]
fn after_an_aggregate_the_event_holds_its_names_and_the_key() {
    check(vec![
        row(
            format!(
                "{ALL}stream S = All\n    .window(5)\n    .aggregate(total: count())\n    \
                 .having(@ > 3)\n    .emit(x: total)\n"
            ),
            (
                "n",
                "5:5",
                [
                    "`n` has no value here: the `.aggregate()` before gives `total` and nothing \
                     else",
                    "hint: name it in the `.aggregate()`: `.aggregate(n: last(n))`",
                ],
            ),
            ("total", json!(5)),
        ),
        row(
            format!(
                "{ALL}stream S = All\n    .window(5)\n    .aggregate(n: count())\n    \
                 .emit(x: @)\n"
            ),
            (
                "k",
                "5:5",
                ["`k` has no value here", "`.aggregate(k: last(k))`"],
            ),
            ("n", json!(5)),
        ),
        // Each result of an aggregate by key holds the key.
        row(
            format!(
                "{ALL}stream S = All\n    .partition_by(k)\n    .window(5)\n    \
                 .aggregate(n: count())\n    .emit(x: @)\n"
            ),
            (
                "v",
                "6:5",
                ["gives `n` and `k`, and nothing else", "last(v)"],
            ),
            ("k", json!("a")),
        ),
        row(
            "stream S = A as a\n    .window(1)\n    .aggregate(v: last(v))\n    .emit(x: a.@)\n",
            ("k", "4:5", ["`a.k` has no value here", "gives `v`"]),
            ("v", json!(5.0)),
        ),
    ]);
    // The hint, applied.
    check_gives(
        &format!(
            "{ALL}stream S = All\n    .window(5)\n    .aggregate(n: count(), k: last(k))\n    \
             .emit(x: k)\n"
        ),
        &json!("a"),
    );
}

#[test]
fn a_stream_reads_the_names_another_gives() {
    let holds = "the results of `Big` hold `k` and `total`, and nothing else";
    let give = "hint: give it in the last operator of `Big`: `v: v`";
    check(vec![
        row(
            format!("{BIG}stream S = Big\n    .where(@ > 1)\n    .emit(x: k)\n"),
            ("v", "5:5", [holds, give]),
            ("total", json!("a")),
        ),
        row(
            format!("{BIG}stream S = Big\n    .emit(x: Big.@)\n"),
            ("v", "5:5", ["`Big.v` has no value here", holds]),
            ("total", json!(5.0)),
        ),
        row(
            format!("{BIG}stream S = Big as b\n    .emit(x: b.@)\n"),
            ("v", "5:5", ["`b.v` has no value here", holds]),
            ("total", json!(5.0)),
        ),
        // Through a stream that passes the events on.
        row(
            format!(
                "{BIG}stream On = Big\n    .where(total > 1)\nstream S = On\n    .emit(x: @)\n"
            ),
            ("v", "7:5", [holds, give]),
            ("total", json!(5.0)),
        ),
        // As a step: in its own condition, in that of a later step, and
        // after the match.
        row(
            format!(
                "{BIG}stream S = Big where @ > 1 as b -> C as c\n    .within(1m)\n    \
                 .emit(x: b.k)\n"
            ),
            ("v", "4:1", ["`v` has no value here", holds]),
            ("total", json!("a")),
        ),
        row(
            format!(
                "{BIG}stream S = Big as b -> C where v < b.@ as c\n    .within(1m)\n    \
                 .emit(x: b.k)\n"
            ),
            ("v", "4:21", ["`b.v` has no value here", holds]),
            ("total", json!("a")),
        ),
        row(
            format!("{BIG}stream S = Big as b -> C as c\n    .within(1m)\n    .emit(x: b.@)\n"),
            ("v", "6:5", ["`b.v` has no value here", holds]),
            ("total", json!(5.0)),
        ),
        // The field of a trend.
        row(
            "stream Q = merge(A, B)\n    .emit(total: v)\nstream S = Q as b -> all \
             Q.increasing(@) as r -> D as d\n    .within(1m)\n    .longest()\n    \
             .emit(x: b.total)\n",
            (
                "v",
                "3:19",
                [
                    "`v` has no value here: the results of `Q` hold `total`",
                    "the last operator of `Q`",
                ],
            ),
            ("total", json!(5.0)),
        ),
        // Of either branch of a merge.
        row(
            "stream L = A\n    .select(p: v)\nstream R = C\n    .select(q: v)\n\
             stream S = merge(L, R)\n    .emit(x: @)\n",
            (
                "v",
                "6:5",
                [
                    "the results of `L` and `R` hold `p` and `q`, and nothing else",
                    "the last operator of `L` or `R`",
                ],
            ),
            ("q", json!(1.0)),
        ),
    ]);
}

#[test]
fn a_match_holds_the_fields_of_its_steps_under_their_aliases() {
    let seq = "stream S = A as a -> C as c\n    .within(1m)\n";
    let steps = "`c.v`; the steps are `a`, `c`";
    check(vec![
        row(
            format!("{seq}    .where(@ > 1)\n    .emit(x: a.v)\n"),
            (
                "v",
                "3:5",
                ["`v` has no value here: the match does not carry it", steps],
            ),
            ("a.v", json!(5.0)),
        ),
        row(
            format!("{seq}    .emit(x: @.v)\n"),
            ("q", "3:5", ["`q.v` has no value here", steps]),
            ("a", json!(5.0)),
        ),
        row(
            format!("{seq}    .emit(x: @)\n"),
            ("v", "3:5", ["`v` has no value here", steps]),
            ("a_v", json!(5.0)),
        ),
        row(
            format!("{seq}    .emit(x: @)\n"),
            ("k", "3:5", ["`k` has no value here", "`c.k`"]),
            ("match_duration_ms", json!(3000)),
        ),
        // In a stream that reads the matches.
        row(
            "stream M = A as a -> C as c\n    .within(1m)\nstream S = M\n    .emit(x: @)\n",
            ("v", "4:5", ["the matches of `M` do not carry it", steps]),
            ("a.v", json!(5.0)),
        ),
    ]);
}

/// The key a window, an aggregate or a pattern reads on each event it gets.
#[test]
fn a_key_is_a_name_of_the_events() {
    check(vec![
        row(
            format!(
                "{ALL}stream S = All\n    .partition_by(k)\n    .select(@: v, k2: k)\n    \
                 .window(1)\n    .aggregate(n: count())\n    .emit(x: n)\n"
            ),
            (
                "v",
                "4:5",
                [
                    "the `.window()` takes the events by their `k`, and the `.select()` before \
                     gives `v` and `k2`, and nothing else: it takes none",
                    "hint: give it in the `.select()`: `k: k`",
                ],
            ),
            ("k", json!(1)),
        ),
        row(
            format!(
                "{ALL}stream S = All\n    .select(v)\n    .partition_by(@)\n    .window(1)\n    \
                 .aggregate(n: count())\n    .emit(x: n)\n"
            ),
            (
                "k",
                "4:5",
                [
                    "the `.window()` takes the events by their `k`, and the `.select()` before \
                     gives `v` and nothing else: it takes none",
                    "hint: give it in the `.select()`: `k: k`",
                ],
            ),
            ("v", json!(1)),
        ),
        row(
            format!(
                "{BIG}stream S = Big\n    .partition_by(@)\n    .window(1)\n    \
                 .aggregate(n: count())\n    .emit(x: n)\n"
            ),
            (
                "w",
                "5:5",
                [
                    "the `.window()` takes the events by their `w`, and the results of `Big` hold",
                    "hint: give it in the last operator of `Big`: `w: w`",
                ],
            ),
            ("k", json!(1)),
        ),
        row(
            "stream M = A as a -> C as c\n    .within(1m)\nstream S = M\n    \
             .partition_by(@)\n    .window(1)\n    .aggregate(n: count())\n    .emit(x: n)\n",
            (
                "k",
                "4:5",
                [
                    "the `.window()` takes the events by their `k`, and the matches of `M` do \
                     not carry it: it takes none",
                    "hint: end `M` with an `.emit()` that gives it: `k: a.k`",
                ],
            ),
            ("a_k", json!(1)),
        ),
        row(
            format!(
                "{BIG}stream S = Big as b -> C as c\n    .partition_by(@)\n    .within(1m)\n    \
                 .emit(x: b.total)\n"
            ),
            (
                "w",
                "5:5",
                [
                    "the step 'Big' takes the events by their `w`",
                    "the results of `Big` hold",
                ],
            ),
            ("k", json!(5.0)),
        ),
    ]);
    // The key of a sequence is read on the event of each step, wherever it
    // is written.
    for end in [
        ".emit(x: b.v)\n    .partition_by(k)",
        ".select(y: b.v)\n    .partition_by(k)\n    .emit(x: y)",
    ] {
        let program = format!("stream S = A as a -> B as b\n    .within(1m)\n    {end}\n");
        check_gives(&program, &json!(7.0));
    }
    // One that nothing reads takes no event from anything.
    check_gives(
        "stream S = A\n    .select(v)\n    .partition_by(k)\n    .emit(x: v)\n",
        &json!(5.0),
    );
}

/// Under `coalesce()`, a comparison with null or an `if`, the read is still
/// one of a name that no event holds.
#[test]
fn a_default_does_not_give_a_name() {
    for read in [
        "coalesce(@, 0)",
        "is_null(@)",
        "@ is not null",
        "if @ > 1 then 1 else 2",
        "abs(@)",
        "[@]",
        "{\"y\": @}",
        "0 - @",
    ] {
        let program = format!("stream S = A\n    .select(v)\n    .emit(x: {read})\n");
        check_refused(
            &program.replace('@', "w"),
            "3:5",
            NAMES,
            &["`w` has no value here", "gives `v` and nothing else"],
        );
        let out = results(&program.replace('@', "v"), EVENTS);
        assert!(!out[0]["x"].is_null(), "{program}\n{out:?}");
    }
}

/// Where the checker cannot tell what an event holds, it refuses nothing.
#[test]
fn a_name_that_may_be_there_is_accepted() {
    let loads = |program: &str| {
        Program::compile(program).unwrap_or_else(|e| panic!("{program}\n{e}"));
    };
    // An event of the outside carries what it carries, declared or not.
    loads("stream S = A\n    .emit(x: nowhere)\n");
    loads("event A:\n    v: float\nstream S = A\n    .where(nowhere > 1)\n    .emit(x: v)\n");
    // One branch of a merge is of the outside.
    check_gives(
        "stream L = A\n    .select(p: v)\nstream S = merge(L, C)\n    .emit(x: v)\n",
        &json!(1.0),
    );
    // Events of a stream's name come from outside too, as an `event` says.
    check_gives(
        &format!("{DECLARED}stream B = A\n    .emit(v: v)\nstream S = B\n    .emit(x: xs)\n"),
        &json!([6]),
    );
    // What a function emits.
    check_gives(
        "fn note(x: float):\n    emit Note(y: x)\nstream S = A\n    .select(v)\n    \
         .process(note(v))\n    .emit(x: y)\n",
        &json!(5.0),
    );
    // The entry of a map that the event holds.
    check_gives(
        "stream Q = A\n    .emit(m: {\"a\": v, \"b\": {\"c\": k}})\nstream S = Q\n    \
         .select(m)\n    .emit(x: m.b.c)\n",
        &json!("a"),
    );
    loads("stream Q = A\n    .select(m: k)\n    .emit(x: m.other)\n");
    // The names of the program, not of the event.
    check_gives(
        "let limit = 3\nconst HALF = 0.5\nstream S = A\n    .select(v)\n    \
         .where(v > limit)\n    .emit(x: HALF)\n",
        &json!(0.5),
    );
    check_gives(
        "stream S = A\n    .select(xs)\n    .emit(x: xs.map(e => e * 2))\n",
        &json!([2, 4, 6]),
    );
    // The time of an event is read everywhere. Nothing is said of its type.
    loads("stream S = A\n    .select(v)\n    .emit(x: timestamp, y: event_type)\n");
    // Nothing is said of a name of the event before an `.emit()` with no field.
    loads("stream Q = A\n    .select(v)\n    .emit()\nstream S = Q\n    .emit(x: v)\n");
    // Nor of the key a match was found by.
    loads(
        "stream M = A as a -> C as c\n    .partition_by(k)\n    .within(1m)\nstream S = M\n    \
         .partition_by(k)\n    .window(1)\n    .aggregate(n: count())\n    .emit(x: k)\n",
    );
}

/// A type that a function emits, and that no `event` declares, may come from
/// outside too: a read of a name that no function gives it loads, with a
/// warning.
#[test]
fn a_name_that_no_function_gives_is_warned_about() {
    let program = |read: &str| {
        format!(
            "fn note(x: float):\n    if x > 5:\n        emit Note(high: x)\n    else:\n        \
             emit Note(low: x)\nstream N = merge(A, B)\n    .process(note(v))\nstream S = Note\n    \
             .emit(x: {read})\n"
        )
    };
    let warned = |program: &str| -> Vec<String> {
        let warnings = Program::check_with_warnings(program).unwrap();
        warnings
            .into_iter()
            .filter(|w| w.contains("[W055]"))
            .collect()
    };
    let holds = "the events `Note` that the program's functions emit hold `high` and `low`, and \
                 nothing else";
    for (read, hint) in [
        ("hihg", "did you mean `high`?"),
        (
            "level",
            "give it where a function emits `Note`: `level: ...`",
        ),
        ("level", "declare `event Note:` with it"),
    ] {
        let warning = format!("9:5: warning[W055] `{read}` has no value here: {holds}");
        assert_eq!(warned(&program(read)), vec![warning.clone()]);
        // Its hint is said beside an error.
        let error = refused(&format!(
            "{}stream T = A\n    .emit(x: nosuch(v))\n",
            program(read)
        ));
        let said = error.split_once(&warning).map_or("", |(_, after)| after);
        let said = said.lines().nth(1).unwrap_or_default();
        assert!(said.contains(hint), "{hint}\n{error}");
    }
    for read in ["high", "low", "timestamp", "event_type"] {
        assert_eq!(warned(&program(read)), Vec::<String>::new(), "{read}");
    }
    check_gives(&program("high"), &json!(9.0));
    // An event from outside may hold it, and then it is read.
    let outside: Events<'_> = &[("Note", r#""level": 3"#)];
    assert_eq!(results(&program("level"), outside), vec![json!({ "x": 3 })]);
    // Declared with it, the type says that events from outside hold it.
    let declared = format!(
        "{DECLARED}event Note:\n    level: float\n{}",
        program("level")
    );
    assert_eq!(warned(&declared), Vec::<String>::new());
}

/// A name that a `.select()` or an `.aggregate()` gives is looked for among
/// the names it gives, not among the fields the source's event declares.
#[test]
fn a_name_an_operator_gives_is_not_warned_about() {
    let declared = "event A:\n    v: float\n    w: float\n";
    for (stream, value) in [
        (
            "stream S = A\n    .select(total: v * w)\n    .where(total > 1)\n    .emit(x: total)\n",
            json!(10.0),
        ),
        (
            "stream S = A\n    .window(1)\n    .aggregate(s: sum(v), n: count())\n    \
             .select(mean: s / n)\n    .where(mean > 1)\n    .emit(x: mean)\n",
            json!(5.0),
        ),
    ] {
        let program = format!("{declared}{stream}");
        let warned = Program::check_with_warnings(&program).unwrap();
        assert_eq!(warned, Vec::<String>::new(), "{program}");
        check_gives(&program, &value);
    }
    let typo = format!("{declared}stream S = A\n    .where(vv > 1)\n    .emit(x: v)\n");
    let warned = Program::check_with_warnings(&typo).unwrap();
    assert!(
        warned.iter().any(|w| w.contains("warning[W035]")),
        "{warned:?}"
    );
}
