//! A name that nothing gives has no value whatever the events, and is
//! refused at load; the nearest program that gives it works.
//!
//! After a `.select()`, an `.aggregate()` or an `.emit()` with fields, an
//! event holds the names the operator gave and no other, for the operators
//! after it and for the streams that read the stream. A read of another name
//! drops every event from a `.where()` and leaves the field out of an
//! `.emit()`; a window by a key that is not there takes no event.

mod common;

use common::{
    check_gives, check_refused, followed, given, refused, results, Events, DECLARED, EVENTS, TWICE,
};
use serde_json::{json, Value};
use varpulis_engine::{Emit, Program};

const NAMES: &str = "E055";

/// A stream whose results hold `k` and `total`.
const BIG: &str = "stream Big = A\n    .where(v > 1)\n    .emit(k: k, total: v)\n";
/// The five events, in one stream.
const ALL: &str = "stream All = merge(A, B, C, D)\n";
/// Two streams whose results hold `k` and `low`, and `k` and `high`.
const LOW_HIGH: &str = "stream Low = A\n    .emit(k: k, low: v)\nstream High = B\n    \
                        .select(k, high: v)\n";
/// The match of three steps, one of them a closure.
const SEQ: &str = "stream S = A as a -> all B as b -> C as c\n    .within(1m)\n    .longest()\n";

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

/// On a `merge()`, the name of a branch is that of the events that come from
/// it: `High.high` has a value on them, and none on those of another branch.
#[test]
fn a_branch_of_a_merge_is_read_by_its_name() {
    let merged = format!("{LOW_HIGH}stream S = merge(Low, High)\n");
    let of_low = "the results of `Low` hold `k` and `low`, and nothing else";
    let of_high = "the results of `High` hold `k` and `high`, and nothing else";
    let no_low = ["`High.low` has no value here", of_high];
    check(vec![
        row(
            format!("{merged}    .emit(x: @)\n"),
            (
                "High.low",
                "6:5",
                [
                    of_high,
                    "hint: give it in the last operator of `High`: `low: low`",
                ],
            ),
            ("High.high", json!(9.0)),
        ),
        row(
            format!("{merged}    .where(@ > 8)\n    .emit(x: high)\n"),
            ("Low.high", "6:5", ["`Low.high` has no value here", of_low]),
            ("High.high", json!(9.0)),
        ),
        row(
            format!("{merged}    .where(Low.low > 4 or @ > 8)\n    .emit(x: high)\n"),
            ("High.low", "6:5", no_low),
            ("High.high", json!(9.0)),
        ),
        row(
            format!("{merged}    .select(y: @)\n    .emit(x: y)\n"),
            ("High.low", "6:5", no_low),
            ("High.high", json!(9.0)),
        ),
        row(
            format!("{merged}    .window(3)\n    .aggregate(t: sum(@))\n    .emit(x: t)\n"),
            ("High.low", "7:5", no_low),
            ("High.high", json!(16.0)),
        ),
        row(
            format!("{merged}    .window(3)\n    .aggregate(t: sum(@))\n    .emit(x: t)\n"),
            ("Low.high", "7:5", ["`Low.high` has no value here", of_low]),
            ("Low.low", json!(5.0)),
        ),
        row(
            format!(
                "fn note(x: float):\n    emit Note(y: x)\n{merged}    .process(note(@))\n    \
                 .emit(x: y)\n"
            ),
            ("High.low", "8:5", no_low),
            ("High.high", json!(9.0)),
        ),
        row(
            format!("{merged}    .print(@)\n    .emit(x: high)\n"),
            ("High.low", "6:5", no_low),
            ("High.high", json!(9.0)),
        ),
        row(
            format!("{merged}    .log(message: \"m\", data: @)\n    .emit(x: high)\n"),
            ("High.low", "6:5", no_low),
            ("High.high", json!(9.0)),
        ),
        // An event keeps the name of its branch through a `.select()`, and
        // holds what that gives.
        row(
            format!("{merged}    .select(y: High.high)\n    .emit(x: @)\n"),
            (
                "High.high",
                "7:5",
                [
                    "`High.high` has no value here: the `.select()` before gives `y` and nothing",
                    "hint: give it in the `.select()`: `high: high`",
                ],
            ),
            ("High.y", json!(9.0)),
        ),
        // What a stream passes on has that stream's name.
        row(
            format!(
                "{LOW_HIGH}stream Both = merge(Low, High)\n    .where(k == \"a\")\n\
                 stream S = Both\n    .emit(x: @)\n"
            ),
            (
                "High.high",
                "8:5",
                ["`High.high` has no value here", "hint: write `high`"],
            ),
            ("Both.high", json!(9.0)),
        ),
        // The branch beside it is of the outside.
        row(
            "stream Low = A\n    .emit(k: k, low: v)\nstream S = merge(Low, C)\n    .emit(x: @)\n",
            ("Low.v", "4:5", ["`Low.v` has no value here", of_low]),
            ("C.v", json!(1.0)),
        ),
        // The events of a branch declared in the `merge()` have the name of
        // what it reads.
        row(
            "stream S = merge(stream Big = A .where(v > 1), B)\n    .emit(x: @)\n",
            (
                "Big.v",
                "2:5",
                [
                    "the events of the branch `Big` keep the name of what they come from, `A`",
                    "hint: write `A.v`",
                ],
            ),
            ("B.v", json!(9.0)),
        ),
    ]);
    let branch = "stream S = merge(stream Big = A .where(v > 1), C)\n    .where(Big.v > 1)\n    \
                  .emit(x: v)\n";
    check_gives(&followed(branch, "Big.v"), &json!(5.0));
    // Each branch gives its own events a value, and leaves the field out of
    // the others'.
    let both = format!("{merged}    .emit(low: Low.low, high: High.high)\n");
    assert_eq!(
        results(&both, EVENTS),
        vec![
            json!({ "low": 5.0 }),
            json!({ "high": 7.0 }),
            json!({ "high": 9.0 }),
        ]
    );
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

/// The hints on a match that a step takes, and on the results of an
/// aggregate, load and give the value.
#[test]
fn a_hint_reads_what_the_stream_holds() {
    let of_matches =
        "stream M = A as a -> B as b\n    .within(1m)\nstream S = M as m -> C as c\n    \
                      .within(1m)\n    .emit(x: @)\n";
    let counted =
        "stream G = merge(A, B)\n    .window(3)\n    .aggregate(n: count(), v: last(v))\n\
                   stream S = G\n    .emit(x: @)\n";
    check(vec![
        row(
            of_matches,
            (
                "m.v",
                "5:5",
                [
                    "`m.v` has no value here: the matches of `M` do not carry it",
                    "under its alias, `m.b_v`; its steps are `a`, `b`",
                ],
            ),
            ("m.b_v", json!(7.0)),
        ),
        row(
            of_matches,
            (
                "m.b.v",
                "5:5",
                [
                    "`m.b` has no value here: the matches of `M` do not carry it",
                    "the field `x` of its step `b` is `m.b_x`",
                ],
            ),
            ("m.b_v", json!(7.0)),
        ),
        row(
            of_matches,
            (
                "m.match_duration",
                "5:5",
                [
                    "`m.match_duration` has no value here",
                    "did you mean `m.match_duration_ms`?",
                ],
            ),
            ("m.match_duration_ms", json!(1000)),
        ),
        row(
            "stream S = A as a -> C as c\n    .within(1m)\n    .emit(x: @)\n",
            (
                "match_duration",
                "3:5",
                [
                    "`match_duration` has no value here",
                    "did you mean `match_duration_ms`?",
                ],
            ),
            ("match_duration_ms", json!(3000)),
        ),
        row(
            counted,
            (
                "w",
                "5:5",
                [
                    "the results of `G` hold `n` and `v`, and nothing else",
                    "hint: name it in the `.aggregate()` of `G`: `w: last(w)`",
                ],
            ),
            ("v", json!(9.0)),
        ),
    ]);
    // The source's alias that is also a step's stands for the match.
    let same = "stream M = A as a -> B as b\n    .within(1m)\nstream S = M as b\n    .emit(x: @)\n";
    check(vec![row(
        same,
        (
            "b.v",
            "4:5",
            ["`b.v` has no value here", "under its alias, `b.b_v`"],
        ),
        ("b.b_v", json!(7.0)),
    )]);
    check_gives(&same.replace('@', "b.b.v"), &json!(7.0));
}

/// An event taken out of a list holds what the events of the step do, and so
/// does each that a lambda reads.
#[test]
fn an_event_taken_out_of_a_list_holds_its_names() {
    let taken = "stream Q = merge(A, B)\n    .emit(total: v)\nstream S = Q as q -> C as c\n    \
                 .within(1m)\n";
    let holds = "the results of `Q` hold `total` and nothing else";
    let mut rows = Vec::new();
    for (read, of, gives) in [
        ("first(q).@", "`first(q).v`", json!(9.0)),
        ("last(q).@", "`last(q).v`", json!(9.0)),
        ("q[0].@", "`q[0].v`", json!(9.0)),
        ("q[0][\"@\"]", "`q[0].v`", json!(9.0)),
        ("collect(q)[0].@", "`collect(q)[0].v`", json!(9.0)),
        ("first(collect(q)).@", "`first(collect(q)).v`", json!(9.0)),
        ("collect(q).last().@", "`collect(q).last().v`", json!(9.0)),
        ("collect(q).map(e => e.@)", "`e.v`", json!([9.0])),
        ("collect(q)[0:1].map(e => e.@)", "`e.v`", json!([9.0])),
        ("collect(q).filter(e => e.@ > 1).len()", "`e.v`", json!(1)),
        (
            "collect(q).filter(e => e.total > 1).map(e => e.@)",
            "`e.v`",
            json!([9.0]),
        ),
    ] {
        rows.push(row(
            format!("{taken}    .emit(x: {read})\n"),
            ("v", "5:5", [of, holds]),
            ("total", gives),
        ));
    }
    // The events of a window, which a matcher reads through its parameter,
    // and as `events` whatever that is named.
    let given = "stream S = A\n    .select(u: v)\n    .window(1)\n";
    for (matcher, of) in [
        ("events => events[0].@ > 1", "`events[0].v`"),
        ("es => first(es).@ > 1", "`first(es).v`"),
        ("es => events[0].@ > 1", "`events[0].v`"),
        ("es => es.map(e => e.@).sum() > 1", "`e.v`"),
        ("es => events.filter(e => e.@ > 1).len() > 0", "`e.v`"),
    ] {
        rows.push(row(
            format!("{given}    .pattern(p: {matcher})\n    .emit(x: u)\n"),
            (
                "v",
                "4:5",
                [of, "the `.select()` before gives `u` and nothing else"],
            ),
            ("u", json!(5.0)),
        ));
    }
    check(rows);
    // Of the outside, nothing is said.
    check_gives(
        "stream S = A\n    .window(1)\n    .pattern(p: es => events[0].v > first(es).w)\n    \
         .emit(x: v)\n",
        &json!(5.0),
    );
}

/// An alias, the name of an event's type or of a branch stands for the
/// event: alone, it is no value. The hint gives what reads the event there.
#[test]
fn an_alias_alone_has_no_value() {
    let high = "fn high(e: any) -> bool:\n    return e.v > 6\n";
    let over = "fn over(x: float) -> bool:\n    return x > 1\n";
    let declared = "event A:\n    v: float\n    w: float\nevent B:\n    v: float\n    w: float\n";
    let alone = "has no value here: alone, it stands for an event";
    let merged = format!("{LOW_HIGH}stream S = merge(Low, High)\n");
    let mut rows = vec![
        row(
            format!("{high}{SEQ}    .where(high(@))\n    .emit(x: a.v)\n"),
            (
                "b",
                "6:5",
                [
                    alone,
                    "`first(b)` is the event itself, and `b.x` one of its fields",
                ],
            ),
            ("first(b)", json!(5.0)),
        ),
        row(
            format!("{SEQ}    .emit(x: [@].len())\n"),
            ("b", "4:5", [alone, "`first(b)` is the event itself"]),
            ("first(b)", json!(1)),
        ),
        row(
            "pattern One = A as p or C as q within 1m\nstream S = One\n    \
             .emit(x: if @ then \"q\" else \"p\")\n",
            (
                "p is null",
                "3:5",
                [
                    "`p` has no value here",
                    "`first(p) is null` holds when `p` took no event",
                ],
            ),
            ("first(p) is null", json!("q")),
        ),
        row(
            format!("{declared}stream S = A as a -> B as b\n    .within(1m)\n    .emit(x: @)\n"),
            (
                "a == b",
                "9:5",
                [
                    "`a` has no value here",
                    "compare a field of each: `a.v == b.v`",
                ],
            ),
            ("a.v == b.v", json!(false)),
        ),
        row(
            format!("{SEQ}    .emit(x: @)\n"),
            ("a[\"v\"]", "4:5", ["`a` has no value here", "write `a.v`"]),
            ("a.v", json!(5.0)),
        ),
        row(
            format!("{SEQ}    .emit(x: @)\n"),
            (
                "get(a, \"v\")",
                "4:5",
                ["`a` has no value here", "write `a.v`"],
            ),
            ("a.v", json!(5.0)),
        ),
        row(
            format!("{SEQ}    .emit(x: len(@[0:1]))\n"),
            (
                "b",
                "4:5",
                [alone, "`collect(b)` is the list of the events `b` took"],
            ),
            ("collect(b)", json!(1)),
        ),
        row(
            format!("{SEQ}    .emit(x: if a.v > 1 then @ else 0)\n"),
            ("a", "4:5", ["`a` has no value here", "`a.x` one of its"]),
            ("a.v", json!(5.0)),
        ),
        row(
            format!("{merged}    .emit(x: @)\n"),
            (
                "High",
                "6:5",
                [
                    "`High` has no value here",
                    "hint: read one of its fields: `High.k`",
                ],
            ),
            ("High.high", json!(9.0)),
        ),
    ];
    // A function takes the fields it reads.
    let field = "give `over` the fields it reads, each a parameter: `over(";
    for (stream, alias, place, gives) in [
        (
            "stream S = A as a\n    .select(v)\n    .where(over(@))\n    .emit(x: v)\n",
            "a",
            "11:5",
            json!(5.0),
        ),
        (
            "stream S = A as a\n    .where(over(@))\n    .emit(x: v)\n",
            "a",
            "10:5",
            json!(5.0),
        ),
        (
            "stream S = A\n    .where(over(@))\n    .emit(x: v)\n",
            "A",
            "10:5",
            json!(5.0),
        ),
        (
            "stream S = A as a -> B where over(@) as b\n    .within(1m)\n    .emit(x: b.v)\n",
            "a",
            "9:19",
            json!(7.0),
        ),
    ] {
        let works = if alias == "a" { "a.v" } else { "A.v" };
        rows.push(row(
            format!("{over}{declared}{stream}"),
            (alias, place, [alone, field]),
            (works, gives),
        ));
    }
    // On the event it is judged on, a step reads the fields by their names.
    rows.push(row(
        format!(
            "{over}{declared}stream S = A as a -> B where over(@) as b\n    .within(1m)\n    \
             .emit(x: b.v)\n"
        ),
        ("b", "9:19", ["`b` has no value here", "`over(v)`"]),
        ("v", json!(7.0)),
    ));
    check(rows);
}

/// An event of the outside may hold a field with the name of an alias: where
/// it may be meant, nothing is refused. Declared without it, the read is
/// warned about.
#[test]
fn a_field_may_have_the_name_of_an_alias() {
    let paid =
        "stream S = Order as order -> Payment where order == order.id as p\n    .within(1m)\n    \
                .emit(x: p.amount)\n";
    let events: Events<'_> = &[
        ("Order", r#""id": 7"#),
        ("Payment", r#""order": 7, "amount": 3"#),
    ];
    let declared = "event Order:\n    id: int\nevent Payment:\n    amount: int\n";
    let with_the_field = format!("{declared}    order: int\n");
    for before in ["", declared, with_the_field.as_str()] {
        let program = format!("{before}{paid}");
        assert_eq!(results(&program, events), vec![json!({ "x": 3 })]);
        let warned = Program::check_with_warnings(&program).unwrap().join("\n");
        let says = "5:27: warning[W034] reference to undeclared field 'order' on event 'Payment'";
        assert_eq!(warned.contains(says), before == declared, "{warned}");
    }
    for (operators, gives) in [
        ("    .where(v > 1)\n    .emit(x: w)\n", json!(2.0)),
        ("    .emit(x: v + 0)\n", json!(5.0)),
        ("    .select(v)\n    .emit(x: v)\n", json!(5.0)),
    ] {
        check_gives(&format!("stream S = A as v\n{operators}"), &gives);
    }
    // Given where the event may be meant as well, it has to be declared.
    let shown = "stream S = A as v\n    .emit(x: v)\n";
    check_refused(
        shown,
        "2:5",
        NAMES,
        &["a field the event holds under the name `v` is read once declared"],
    );
    check_gives(&format!("event A:\n    v: float\n{shown}"), &json!(5.0));
}

/// A name that an operator gives is what it gave, also where the source has
/// that alias. Before a `.`, the alias is still the event.
#[test]
fn a_name_an_operator_gives_is_what_it_gave() {
    let list = "stream S = A as xs\n    .select(xs: xs.xs)\n    .emit(x: @)\n";
    for (read, gives) in [
        ("count(xs)", json!(3)),
        ("sum(xs)", json!(6.0)),
        ("max(xs)", json!(3.0)),
        ("first(xs)", json!(1)),
        ("len(xs)", json!(3)),
        ("xs[0]", json!(1)),
        ("xs[0:2]", json!([1, 2])),
        ("xs.xs.sum()", json!(6.0)),
    ] {
        check_gives(&list.replace('@', read), &gives);
    }
    let method = list.replace('@', "xs.sum()");
    check_refused(&method, "3:5", "E053", &["write `xs.xs.sum()`"]);
    check_gives(&followed(&method, "xs.sum()"), &json!(6.0));
    check_gives(
        "stream S = A as a\n    .window(1)\n    .aggregate(a: last(a.xs))\n    .emit(x: max(a))\n",
        &json!(3.0),
    );
    check_gives(
        "stream Q = A\n    .emit(xs: xs)\nstream S = Q as xs\n    .where(count(xs) > 1)\n    \
         .emit(x: sum(xs))\n",
        &json!(6.0),
    );
    check(vec![
        row(
            "stream S = A as a\n    .select(a_v: a.v)\n    .emit(x: @)\n",
            ("a.v", "3:5", ["`a.v` has no value here", "write `a_v`"]),
            ("a_v", json!(5.0)),
        ),
        row(
            "stream S = A as a\n    .select(a: {\"k\": v})\n    .emit(x: @)\n",
            (
                "a.k",
                "3:5",
                [
                    "`a.k` has no value here",
                    "the entry `k` of a map given as `a` is `a.a.k`",
                ],
            ),
            ("a.a.k", json!(5.0)),
        ),
    ]);
}

/// A step is read by its alias in a lambda too, by one that is bound there.
#[test]
fn a_lambda_reads_the_steps_by_their_aliases() {
    let step = "stream S = A as a -> B where len(xs.filter(t => t > @.v)) > 0 as b -> C as c\n    \
                .within(1m)\n    .emit(x: b.v)\n";
    let after = format!("{SEQ}    .emit(x: b.xs.filter(t => t > @.v).len())\n");
    let by_type = "`A` is an event type";
    for (program, read, place, says, gives) in [
        (step, "A", "1:19", by_type, json!(9.0)),
        (step, "b", "1:19", "`b` is its own alias", json!(9.0)),
        (step, "c", "1:19", "reads `c.`", json!(9.0)),
        (
            "stream S = A as a -> D as d\n    .not(B where len(xs.filter(t => t > @.v)) > 9)\n    \
             .within(1m)\n    .emit(x: a.v)\n",
            "A",
            "2:5",
            by_type,
            json!(5.0),
        ),
        (after.as_str(), "A", "4:5", by_type, json!(1)),
        (
            "pattern P = A as a -> B where xs.filter(t => t > @.v).len() > 0 as b within 1m\n\
             stream S = P\n    .emit(x: b.v)\n",
            "A",
            "1:1",
            by_type,
            json!(9.0),
        ),
    ] {
        check_refused(&program.replace('@', read), place, "E039", &[says]);
        check_gives(&program.replace('@', "a"), &gives);
    }
    // A parameter hides the type and the alias of its name.
    for parameter in ["A", "b", "c"] {
        check_gives(
            &step.replace("t => t > @.v", &format!("{parameter} => {parameter} > 5")),
            &json!(9.0),
        );
    }
    check_gives(
        &format!("{SEQ}    .emit(x: collect(b).map(A => A.v))\n"),
        &json!([7.0, 9.0]),
    );
}

/// A literal takes the place of the `let` or the `const` that names it; a
/// `var`, or a `let` that is computed, gives a stream no name.
#[test]
fn a_stream_reads_no_var() {
    let says = "a stream reads no `var`, whose value changes: declare it `let lim = ...`";
    let of_v = "`lim` has no value here: the `.select()` before gives `v` and nothing else";
    let filtered = "stream S = A\n    .select(v)\n    .where(v > lim)\n    .emit(x: v)\n";
    check(vec![
        row(
            format!("@ lim = 2\n{filtered}"),
            ("var", "4:5", [of_v, says]),
            ("let", json!(5.0)),
        ),
        row(
            "@ lim = 2\nstream S = A\n    .window(1)\n    .aggregate(mean: avg(v))\n    \
             .having(mean > lim)\n    .emit(x: mean)\n",
            ("var", "5:5", ["`lim` has no value here", says]),
            ("let", json!(5.0)),
        ),
        row(
            "@ lim = 2\nstream S = A as a -> C as c\n    .within(1m)\n    .where(a.v > lim)\n    \
             .emit(x: a.v)\n",
            ("var", "4:5", ["`lim` has no value here", says]),
            ("let", json!(5.0)),
        ),
        row(
            format!("let lim = @\n{filtered}"),
            (
                "to_int(\"2\")",
                "4:5",
                [of_v, "`lim` is computed: write the expression in its place"],
            ),
            ("2", json!(5.0)),
        ),
    ]);
    check_gives(&filtered.replace("lim", "to_int(\"2\")"), &json!(5.0));
    // An event of the outside may hold a field of that name.
    let outside = "stream S = A\n    .where(v > lim)\n    .emit(x: v)\n";
    let warned = |program: &str| Program::check_with_warnings(program).unwrap().join("\n");
    let warning = "3:5: warning[W055] `lim` has no value here unless the event carries a field \
                   `lim`";
    let of_the_program = format!("var lim = 2\n{outside}");
    let warnings = warned(&of_the_program);
    assert!(warnings.contains(warning), "{warnings}");
    assert!(warnings.contains(says), "{warnings}");
    let carried: Events<'_> = &[("A", r#""v": 5.0, "lim": 3"#)];
    assert_eq!(results(&of_the_program, carried), vec![json!({ "x": 5.0 })]);
    let declared = format!("event A:\n    v: float\n    lim: int\n{of_the_program}");
    assert_eq!(warned(&declared), "");
    assert_eq!(warned(outside), "");
}

/// The text of an `.alert()` shows the fields it names in braces, and leaves
/// one the event does not carry as it is written.
#[test]
fn the_text_of_an_alert_names_fields_of_the_event() {
    let of_a_match = "stream S = A as a -> C as c\n    .within(1m)\n    \
                      .alert(message: \"v is {@}\")\n    .emit(x: a.v)\n";
    check(vec![
        row(
            "stream S = A\n    .select(u: v)\n    .alert(message: \"v is {@}\")\n    .emit(x: u)\n",
            (
                "v",
                "3:5",
                [
                    "`{v}` has no value here: the `.select()` before gives `u` and nothing else",
                    "hint: give it in the `.select()`: `v: v`",
                ],
            ),
            ("u", json!(5.0)),
        ),
        row(
            of_a_match,
            ("a.v", "3:5", ["`{a.v}` has no value here", "write `{a_v}`"]),
            ("a_v", json!(5.0)),
        ),
        row(
            of_a_match,
            (
                "v",
                "3:5",
                [
                    "`{v}` has no value here",
                    "a match holds a step's field under its alias: `{c_v}`",
                ],
            ),
            ("c_v", json!(5.0)),
        ),
        row(
            "stream S = A\n    .window(1)\n    .aggregate(n: count())\n    \
             .alert(message: \"{@} of them\")\n    .emit(x: n)\n",
            (
                "total",
                "4:5",
                [
                    "`{total}` has no value here",
                    "name it in the `.aggregate()`",
                ],
            ),
            ("n", json!(1)),
        ),
        row(
            format!(
                "{LOW_HIGH}stream S = High\n    .alert(message: \"{{@}}\")\n    .emit(x: high)\n"
            ),
            (
                "High.high",
                "6:5",
                ["`{High.high}` has no value here", "write `{high}`"],
            ),
            ("high", json!(9.0)),
        ),
        row(
            "stream S = A\n    .select(v, at: timestamp)\n    .alert(message: \"{@}\")\n    \
             .emit(x: v)\n",
            (
                "timestamp",
                "3:5",
                [
                    "`{timestamp}` has no value here",
                    "give it in the `.select()`: `at: timestamp`, and write `{at}`",
                ],
            ),
            ("at", json!(5.0)),
        ),
    ]);
    // Braces around anything else are text, and an event of the outside
    // carries what it carries.
    for text in ["{not a name}", "{}", "{1}", "{u} and {u}", "{u"] {
        let given = format!(
            "stream S = A\n    .select(u: v)\n    .alert(message: \"{text}\")\n    .emit(x: u)\n"
        );
        check_gives(&given, &json!(5.0));
    }
    check_gives(
        "stream S = A\n    .alert(message: \"{nowhere}\")\n    .emit(x: v)\n",
        &json!(5.0),
    );
}

/// The topic of a `.to()` is read on the event it takes: a name that no event
/// holds there gives none, and nothing goes out. The connector is declared on
/// the line before the program.
#[test]
fn the_topic_of_a_to_names_fields_of_the_event() {
    const BUS: &str = "connector Bus = nats(url: \"nats://h\")\n";
    // The topic of each event that goes out, and how many do not.
    let sent = |program: &str, events: Events<'_>| {
        let (emits, losses) = given(program, events);
        let topic = |emit: &Emit| emit.sink.as_ref()?.topic.clone();
        let topics: Vec<String> = emits.iter().filter_map(topic).collect();
        (topics, losses.outputs_without_topic)
    };
    let of_a_match = "stream S = A as a -> C as c\n    .within(1m)\n    .to(Bus, topic: @)\n";
    let step = "a match holds a step's field under its alias: `c_k`";
    for (program, refused, place, says, works, topic) in [
        (
            "stream S = A\n    .emit(v: v)\n    .to(Bus, topic: @)\n",
            "k",
            "4:5",
            [
                "`k` has no value here: the `.emit()` before gives `v` and nothing else",
                "hint: give it in the `.emit()`: `k: k`",
            ],
            "v",
            "5",
        ),
        (
            "stream S = A\n    .select(total: v, site: k)\n    .to(Bus, topic: \"at.\" + @)\n",
            "sites",
            "4:5",
            ["`sites` has no value here", "hint: did you mean `site`?"],
            "site",
            "at.a",
        ),
        (
            "stream S = A\n    .partition_by(k)\n    .window(1)\n    .aggregate(n: count())\n    \
             .to(Bus, topic: \"at.\" + @)\n    .having(n > 5)\n",
            "s",
            "6:5",
            [
                "`s` has no value here",
                "name it in the `.aggregate()`: `.aggregate(s: last(s))`",
            ],
            "k",
            "at.a",
        ),
        // A step's field is read as the match holds it.
        (
            of_a_match,
            "k",
            "4:5",
            ["`k` has no value here: the match does not carry it", step],
            "c_k",
            "a",
        ),
        (
            of_a_match,
            "a",
            "4:5",
            [
                "`a` has no value here",
                "the field `x` of its step `a` is `a_x`",
            ],
            "a_k",
            "a",
        ),
        (
            "stream S = A -> C\n    .within(1m)\n    .to(Bus, topic: @)\n",
            "k",
            "4:5",
            [
                "`k` has no value here",
                "end the step you mean with `as x` and write `x_k`",
            ],
            "match_count",
            "2",
        ),
        // The results of another stream.
        (
            "stream Big = A\n    .emit(k: k, total: v)\nstream S = Big\n    .to(Bus, topic: @)\n",
            "w",
            "5:5",
            [
                "`w` has no value here: the results of `Big` hold `k` and `total`",
                "hint: give it in the last operator of `Big`: `w: w`",
            ],
            "total",
            "5",
        ),
        (
            "@ zone = \"eu\"\nstream S = A\n    .select(v)\n    .to(Bus, topic: \"at.\" + zone)\n",
            "var",
            "5:5",
            [
                "`zone` has no value here: the `.select()` before gives `v`",
                "a stream reads no `var`, whose value changes: declare it `let zone = ...`",
            ],
            "let",
            "at.eu",
        ),
    ] {
        let program = format!("{BUS}{program}");
        check_refused(&program.replace('@', refused), place, NAMES, &says);
        let works = program.replace('@', works);
        assert_eq!(
            sent(&works, EVENTS),
            (vec![topic.to_string()], 0),
            "{works}"
        );
    }

    // An event from outside may carry any field, declared or not: the program
    // loads, and the events that carry the field go out.
    let carried: Events<'_> = &[("A", r#""zone": "eu""#), ("A", r#""v": 1.0"#)];
    for declared in ["", DECLARED] {
        let program = format!("{declared}{BUS}stream S = A\n    .to(Bus, topic: \"at.\" + zone)\n");
        let warnings = Program::check_with_warnings(&program).unwrap();
        assert!(warnings.is_empty(), "{warnings:?}");
        assert_eq!(sent(&program, carried), (vec!["at.eu".to_string()], 1));
        // A `var` of that name is not what the topic reads.
        let warnings = Program::check_with_warnings(&format!("{program}var zone = 1\n"));
        let warnings = warnings.unwrap().join("\n");
        let of_the_var = "warning[W055] `zone` has no value here unless the event carries a field";
        assert!(warnings.contains(of_the_var), "{warnings}");
    }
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
        // The time of an event is no field, which a key is.
        row(
            "stream S = A\n    .select(v, at: timestamp)\n    .partition_by(@)\n    .window(1)\n    \
             .aggregate(n: count())\n    .emit(x: n)\n",
            (
                "timestamp",
                "3:5",
                [
                    "the `.window()` takes the events by their `timestamp`",
                    "`at: timestamp`, and write `.partition_by(at)`",
                ],
            ),
            ("at", json!(1)),
        ),
        row(
            "stream M = A as a -> C as c\n    .within(1m)\nstream S = M\n    \
             .partition_by(@)\n    .window(1)\n    .aggregate(n: count())\n    .emit(x: n)\n",
            (
                "timestamp",
                "4:5",
                [
                    "the matches of `M` do not carry it",
                    "end `M` with an `.emit()` that gives it: `at: a.timestamp`",
                ],
            ),
            ("a_timestamp", json!(1)),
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
        ("hgh", "did you mean `high`?"),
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
    // As a branch of a merge too, by its name or not.
    let merged = |read: &str| {
        let program = program(read).replace("stream S = Note", "stream S = merge(Note, Big)");
        format!("{BIG}{program}")
    };
    for read in ["level", "Note.level"] {
        let warnings = warned(&merged(read));
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        let warning = format!("12:5: warning[W055] `{read}` has no value here");
        assert!(warnings[0].starts_with(&warning), "{warnings:?}");
    }
    for read in ["high", "total", "Note.high", "Big.total"] {
        assert_eq!(warned(&merged(read)), Vec::<String>::new(), "{read}");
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

/// The match of a join of two types of the outside, and of the two streams of
/// [`LOW_HIGH`]: the `A` with each `B`.
const OF_TYPES: &str = "join(A, B)\n    .on(A.k == B.k)\n    .window(1m)\n";
const OF_STREAMS: &str = "join(Low, High)\n    .on(Low.k == High.k)\n    .window(1m)\n";

/// What `check` says of a program, refused or not.
fn said_of(program: &str) -> String {
    match Program::check_with_warnings(program) {
        Ok(said) => said.join("\n"),
        Err(e) => e.to_string(),
    }
}

/// `program` loads and nothing is said of a name it reads; the last result of
/// `S` for `events` holds `x`, `value`.
fn check_reads(program: &str, events: Events<'_>, value: &Value) {
    let said = said_of(program);
    let of_a_name = ["error[", "[W055]"].iter().any(|code| said.contains(code));
    assert!(!of_a_name, "{program}\n{said}");
    let out = results(program, events);
    let last = out.last().unwrap_or_else(|| panic!("nothing:\n{program}"));
    assert_eq!(&last["x"], value, "{program}\n{out:?}");
}

/// The warnings of a program that loads, without their hints.
fn warnings(program: &str) -> Vec<String> {
    let said = Program::check_with_warnings(program);
    let mut said = said.unwrap_or_else(|e| panic!("{program}\n{e}"));
    said.retain(|line| line.contains("warning["));
    said
}

/// The match of a join gives a field under the name of its source, and under
/// its own that of the first source that carries it. Where each source gives
/// its names, those are all it holds.
#[test]
fn a_match_of_a_join_holds_the_fields_of_its_sources() {
    let of_it = format!("{LOW_HIGH}stream S = {OF_STREAMS}");
    let below = format!("{LOW_HIGH}stream J = {OF_STREAMS}stream S = J\n");
    let holds = "the results of `Low` and `High` hold `k`, `low` and `high`, and nothing else";
    check(vec![
        row(
            format!("{of_it}    .emit(x: @)\n"),
            (
                "Hgh.high",
                "8:5",
                [
                    "`Hgh.high` has no value here: `Hgh` is no source of the join, and no field",
                    "hint: did you mean `High.high`?",
                ],
            ),
            ("High.high", json!(9.0)),
        ),
        row(
            format!("{below}    .where(@ > 1)\n    .emit(x: High.high)\n"),
            (
                "C.low",
                "9:5",
                [
                    "`C.low` has no value here: `C` is no source of the join",
                    "is read by the name of its source, `Low` or `High`: `Low.low`",
                ],
            ),
            // The type that the stream reads names it too.
            ("A.low", json!(9.0)),
        ),
        row(
            format!("{of_it}    .select(y: @)\n    .emit(x: y)\n"),
            (
                "Low.high",
                "8:5",
                [
                    "`Low.high` has no value here: the results of `Low` hold `k` and `low`, and",
                    "hint: give it in the last operator of `Low`: `high: high`",
                ],
            ),
            ("High.high", json!(9.0)),
        ),
        row(
            format!("{below}    .where(@ > 1)\n    .emit(x: high)\n"),
            (
                "hgh",
                "9:5",
                ["`hgh` has no value here", "hint: did you mean `high`?"],
            ),
            ("low", json!(9.0)),
        ),
        row(
            format!("{of_it}    .emit(x: @)\n"),
            ("v", "8:5", ["`v` has no value here", holds]),
            ("low", json!(5.0)),
        ),
        // In one name, as the match holds it, and as a text shows it.
        row(
            format!("{below}    .emit(x: @)\n"),
            (
                "`Low.high`",
                "9:5",
                ["`Low.high` has no value here", "the results of `Low` hold"],
            ),
            ("`High.high`", json!(9.0)),
        ),
        row(
            format!("{of_it}    .alert(message: \"{{@}}\")\n    .emit(x: high)\n"),
            (
                "Hgh.high",
                "8:5",
                [
                    "`{Hgh.high}` has no value here: `Hgh` is no source of the join",
                    "did you mean `High.high`?",
                ],
            ),
            ("High.high", json!(9.0)),
        ),
        // A time is no field, whatever the sources are.
        row(
            format!("stream S = {OF_TYPES}    .alert(message: \"{{@}}\")\n    .emit(x: B.v)\n"),
            (
                "A.timestamp",
                "4:5",
                [
                    "`{A.timestamp}` has no value here: the time of an event is no field of it",
                    "`.select(at: A.timestamp, ...)`, and write `{at}`",
                ],
            ),
            ("A.v", json!(9.0)),
        ),
        // The match of a join that joins matches: `Tick` is `D`.
        row(
            format!(
                "{LOW_HIGH}stream J = {OF_STREAMS}stream Last = D\n    .emit(k: k, last: v)\n\
                 stream S = join(J, Last)\n    .on(J.k == Last.k)\n    .window(1m)\n    \
                 .emit(x: @)\n"
            ),
            (
                "Hih.high",
                "13:5",
                [
                    "`Hih.high` has no value here: `Hih` is no source of the join",
                    "did you mean `High.high`?",
                ],
            ),
            ("High.high", json!(9.0)),
        ),
    ]);
}

/// A source alone stands for an event. Written as the hint says, the test of a
/// side that is missing holds where it is.
#[test]
fn a_source_of_a_join_alone_has_no_value() {
    let types = format!("stream S = {OF_TYPES}");
    let below = format!("stream J = {OF_TYPES}stream S = J\n");
    let streams = format!("{LOW_HIGH}stream S = {OF_STREAMS}");
    let mut rows = Vec::new();
    for (read, says, works, gives) in [
        (
            "if B is null then 0 else 1",
            "test its key: `B.k is null` holds where the match has no event of `B`",
            "if B.k is null then 0 else 1",
            json!(1),
        ),
        (
            "is_null(B)",
            "test its key: `B.k is null` holds",
            "is_null(B.k)",
            json!(false),
        ),
        ("B", "read one of its fields: `B.k`", "B.v", json!(9.0)),
        ("[B, 1]", "read one of its fields: `B.k`", "B.v", json!(9.0)),
        (
            "A == B",
            "compare a field of each: `A.k == B.k`",
            "A.k == B.k",
            json!(true),
        ),
        ("B[\"v\"]", "write `B.v`", "B.v", json!(9.0)),
        ("get(B, \"v\")", "write `B.v`", "B.v", json!(9.0)),
    ] {
        for (program, place) in [(&types, "4:5"), (&below, "5:5")] {
            rows.push(row(
                format!("{program}    .emit(x: @)\n"),
                (
                    read,
                    place,
                    ["`B` has no value here: alone, it stands for", says],
                ),
                (works, gives.clone()),
            ));
        }
    }
    for (read, place, says, works, gives) in [
        (
            "High > 1",
            "8:5",
            "read one of its fields: `High.k`",
            "High.high > 1",
            json!(9.0),
        ),
        (
            "Low is not null",
            "8:5",
            "test its key: `Low.k is null`",
            "Low.k is not null",
            json!(9.0),
        ),
    ] {
        rows.push(row(
            format!("{streams}    .where(@)\n    .emit(x: High.high)\n"),
            (read, place, ["alone, it stands for an event", says]),
            (works, gives),
        ));
    }
    check(rows);
    // The orders that nobody has paid, as the hint writes them.
    let unpaid = format!("stream S = left_{OF_TYPES}    .where(B is null)\n    .emit(x: A.v)\n");
    let followed = followed(&unpaid, "B is null");
    assert_eq!(
        results(&followed, EVENTS),
        [json!({ "x": 5.0 })],
        "{followed}"
    );
    // `==` and `!=` with `null`, once, and by the same key.
    for (program, place, key) in [
        (&types, "4:5", "`B.k is null`"),
        (&below, "5:5", "`B.k is null`"),
    ] {
        let program = format!("{program}    .where(B == null)\n    .emit(x: A.v)\n");
        check_refused(&program, place, "E064", &[key]);
        assert!(!refused(&program).contains(NAMES), "{program}");
    }
}

/// Two streams of one type: below their join, the type names neither. On the
/// join itself, the check of its sources says it (E016), in the operators it
/// reads. An event of the outside may carry an object that has the name of
/// its type: where the streams pass it on, it is read, with a warning.
#[test]
fn a_name_that_two_sources_read_has_no_value() {
    let open = "stream Big = B\n    .where(v > 8)\nstream Small = B\n    .where(v <= 8)\n\
                stream J = join(Big, Small)\n    .on(Big.k == Small.k)\n    .window(1m)\n";
    let closed = open.replace("8)\n", "8)\n    .select(k, v)\n");
    let either = "`B` could be `Big` or `Small`, and the match gives the fields of each source \
                  under its own name";
    check(vec![
        row(
            format!("{closed}stream S = J\n    .emit(x: @)\n"),
            ("B.v", "11:5", [either, "hint: write `Big.v` or `Small.v`"]),
            ("Big.v", json!(9.0)),
        ),
        row(
            format!("{closed}stream S = J\n    .where(@)\n    .emit(x: Big.v)\n"),
            (
                "B is null",
                "11:5",
                [
                    "`B` has no value here: it could be `Big` or `Small`",
                    "`Big.k is null`",
                ],
            ),
            ("Small.v < 8", json!(9.0)),
        ),
    ]);
    for join in [open, closed.as_str()] {
        let on_the_join = join.replace("stream J", "stream S");
        let program = format!("{on_the_join}    .emit(x: B.v)\n");
        let error = refused(&program);
        assert!(error.contains("error[E016] `B` could be `Big` or `Small`"));
        assert!(!error.contains(NAMES), "{program}\n{error}");
    }
    let events: Events<'_> = &[
        ("B", r#""k": 1, "v": 9, "B": {"v": 4}"#),
        ("B", r#""k": 1, "v": 7"#),
    ];
    for (read, value, hint) in [
        ("B.v", json!(4), "hint: write `Big.v` or `Small.v`"),
        ("J.B.v", json!(4), "hint: write `Big.v` or `Small.v`"),
        ("B is null", json!(false), "`Big.k` is one of its fields"),
    ] {
        let program = format!("{open}stream S = J\n    .emit(x: {read})\n");
        assert_eq!(results(&program, events), [json!({ "x": value })]);
        let said = said_of(&program);
        let warned = "has no value here unless an event carries a field `B`";
        assert_eq!(said.matches("[W055]").count(), 1, "{program}\n{said}");
        assert!(said.contains(warned) && said.contains(hint), "{said}");
    }
}

/// After the `.select()` of a join, the names it gives. The hint gives a name
/// of its own to a field whose name another source's has.
#[test]
fn after_the_select_of_a_join_the_event_holds_its_names() {
    let of_it = format!("stream S = {OF_TYPES}");
    check(vec![
        row(
            format!("{of_it}    .select(k: A.k, v: A.v)\n    .emit(x: @)\n"),
            (
                "B.v",
                "5:5",
                [
                    "`B.v` has no value here: the `.select()` before gives `k` and `v`, and",
                    "hint: give it in the `.select()`: `b_v: B.v`",
                ],
            ),
            ("v", json!(5.0)),
        ),
        row(
            format!("{of_it}    .select(k: A.k, total: B.v)\n    .emit(x: @)\n"),
            (
                "B.v",
                "5:5",
                ["`B.v` has no value here", "hint: write `total`"],
            ),
            ("total", json!(9.0)),
        ),
        row(
            format!("{of_it}    .select(k: A.k)\n    .emit(x: @)\n"),
            (
                "A.timestamp",
                "5:5",
                [
                    "`A.timestamp` has no value here: the `.select()` before gives `k` and",
                    "give it in the `.select()`: `a_timestamp: A.timestamp`",
                ],
            ),
            ("k", json!("a")),
        ),
    ]);
}

/// A step that takes the match of a join reads a field of a source in one
/// name.
#[test]
fn a_step_reads_a_field_of_a_source_in_one_name() {
    let step = format!("stream J = {OF_TYPES}stream S = J as m -> C as c\n    .within(1m)\n");
    let under_one = "the match gives it under one name, `B.v`";
    let mut rows = Vec::new();
    for (read, says, works) in [
        ("m.B.v", ["`m.B.v` has no value here", under_one], "m.`B.v`"),
        (
            "first(m).B.v",
            ["`first(m).B.v` has no value here", under_one],
            "first(m).`B.v`",
        ),
        (
            "B.v",
            [
                "`B.v` has no value here: the match does not carry it",
                "hint: write m.`B.v`",
            ],
            "m.`B.v`",
        ),
        (
            "m.B",
            [
                "`m.B` has no value here: alone, it stands for an event",
                "m.`B.k`",
            ],
            "m.`B.v`",
        ),
    ] {
        rows.push(row(
            format!("{step}    .emit(x: @)\n"),
            (read, "6:5", says),
            (works, json!(9.0)),
        ));
    }
    rows.push(row(
        format!("{step}    .where(@)\n    .emit(x: m.`B.v`)\n"),
        (
            "m.B is null",
            "6:5",
            [
                "`m.B` has no value here",
                "test its key: m.`B.k` is null holds where the match has no event of `B`",
            ],
        ),
        ("m.`B.k` is not null", json!(9.0)),
    ));
    rows.push(row(
        format!("{step}    .emit(x: @)\n"),
        (
            "m.A.timestamp",
            "6:5",
            [
                "`m.A.timestamp` has no value here",
                "name the time in `J`, `.select(at: A.timestamp, ...)`, and read `m.at`",
            ],
        ),
        ("m.v", json!(5.0)),
    ));
    check(rows);
}

/// The body of a function reads the fields of the matches it is called for,
/// through the functions it calls: what one of them gives is accepted.
#[test]
fn a_function_reads_the_matches_it_is_called_for() {
    let joined = format!("stream S = {OF_TYPES}");
    let unpaid = |test: &str| {
        format!(
            "fn unpaid() -> bool:\n    return {test}\nfn worth() -> float:\n    \
             if unpaid():\n        return 0\n    return A.v + B.v\n"
        )
    };
    check(vec![row(
        format!("{}{joined}    .emit(x: worth())\n", unpaid("@")),
        (
            "B is null",
            "2:5",
            [
                "`B` has no value here: alone, it stands for an event",
                "test its key: `B.k is null`",
            ],
        ),
        ("B.k is null", json!(14.0)),
    )]);
    let said = refused(&format!(
        "{}{joined}    .emit(x: worth())\n",
        unpaid("B is null")
    ));
    assert!(
        said.contains("  10:5: the function is called here"),
        "{said}"
    );
    // A name that the function binds is its own, and so is a field that
    // another event it is called for gives.
    for (body, value) in [
        ("fn f() -> int:\n    let B = 3\n    return B\n", json!(3)),
        ("fn f(B: int) -> int:\n    return B\n", json!(9)),
    ] {
        let call = if body.contains("(B") { "f(9)" } else { "f()" };
        check_gives(&format!("{body}{joined}    .emit(x: {call})\n"), &value);
    }
    // One of the matches that a function is called for gives the name: it has
    // a value there, and it may be read.
    let called = |on_a_match_without: &str, on_one_with: &str| {
        format!(
            "{LOW_HIGH}fn total() -> float:\n    return Low.low + 1\nstream Q = A\n    \
             .emit(k: k, q: v)\nstream J = join(Q, High)\n    .on(Q.k == High.k)\n    \
             .window(1m)\n    .emit(y: {on_a_match_without})\nstream S = {OF_STREAMS}    \
             .emit(x: {on_one_with})\n"
        )
    };
    let says = [
        "`Low.low` has no value here: `Low` is no source of the join",
        "  12:5: the function is called here",
    ];
    check_refused(&called("total()", "low"), "6:5", NAMES, &says);
    check_gives(&called("total()", "total()"), &json!(6.0));
}

/// A key is one name: that of a source's field alone may be another source's.
#[test]
fn a_key_names_no_source() {
    let below = |select: &str, key: &str| {
        format!(
            "stream J = {OF_TYPES}{select}stream S = J\n    .partition_by({key})\n    \
             .window(1)\n    .aggregate(n: count(), v: last(v))\n    .emit(x: v)\n"
        )
    };
    let says = [
        "`.partition_by()` takes the name of one field, and `B.v` names a source and its field",
        "give it a name first in `J`, `.select(v: B.v, ...)`, then `.partition_by(v)`",
    ];
    check_refused(&below("", "B.v"), "5:5", "E092", &says);
    check_gives(&below("    .select(v: B.v)\n", "v"), &json!(9.0));
    let step = |select: &str, key: &str| {
        format!(
            "stream J = {OF_TYPES}{select}stream S = J as m -> C as c\n    .partition_by({key})\n    \
             .within(1m)\n    .emit(x: m.k)\n"
        )
    };
    check_refused(
        &step("", "B.k"),
        "5:5",
        "E092",
        &["`B.k` names a source", "in `J`, `.select(k: B.k, ...)`"],
    );
    check_gives(&step("    .select(k: B.k)\n", "k"), &json!("a"));
    let time = format!(
        "stream J = {OF_TYPES}stream S = J\n    .partition_by(`A.timestamp`)\n    \
                        .window(1)\n    .aggregate(n: count())\n    .emit(x: n)\n"
    );
    check_refused(
        &time,
        "5:5",
        NAMES,
        &[
            "the time of an event is no field",
            "write `.partition_by(at)`",
        ],
    );
}

/// An event of the outside carries what it carries: a name of no source may be
/// an object of one, and the name of a source a field. It is read, and warned
/// about where it looks like a mistake.
#[test]
fn a_name_that_a_source_of_the_outside_may_carry_is_accepted() {
    let events: Events<'_> = &[
        (
            "Order",
            r#""k": 1, "paid": 3, "Ordr": {"v": 7}, "net": {"ip": "::1"}"#,
        ),
        ("paid", r#""k": 1, "v": 2"#),
    ];
    let joined = "stream S = join(Order, paid)\n    .on(Order.k == paid.k)\n    .window(1m)\n";
    let declared = "event Order:\n    k: int\n    paid: int\nevent paid:\n    k: int\n";
    // A name near that of a source; the name of a source as a number, and the
    // same once it is declared as a field.
    for (program, value, warned) in [
        (
            format!("{joined}    .emit(x: Ordr.v)\n"),
            json!(7),
            "`Ordr.v` has no value here unless an event the join reads carries a field `Ordr`",
        ),
        (format!("{joined}    .emit(x: net.ip)\n"), json!("::1"), ""),
        (
            format!("{joined}    .where(paid > 2)\n    .emit(x: Order.paid)\n"),
            json!(3),
            "`paid` has no value here unless an event carries a field `paid`",
        ),
        (
            format!("{declared}{joined}    .where(paid > 2)\n    .emit(x: paid)\n"),
            json!(3),
            "",
        ),
    ] {
        let gives = [json!({ "x": value })];
        assert_eq!(results(&program, events), gives, "{program}");
        let said = warnings(&program);
        let expected = usize::from(!warned.is_empty());
        assert_eq!(said.len(), expected, "{program}\n{said:?}");
        let warned = format!("warning[W055] {warned}");
        let mut said = said.iter();
        assert!(said.all(|said| said.contains(&warned)), "{program}");
    }
    // The name of a stream that is no source, and one that no source is
    // declared with.
    for before in ["stream Late = Order\n", declared] {
        let program = format!("{before}{joined}    .emit(x: Late.v)\n");
        let said = warnings(&program);
        let warned = "warning[W055] `Late.v` has no value here unless";
        let said = said.iter().filter(|said| said.contains(warned));
        assert_eq!(said.count(), 1, "{program}");
    }
}

/// What the match of a sequence gives to the name of a step, it gives below a
/// join of its matches: on the join, in a stream that reads it, in a function,
/// and in the condition of a step that takes its match.
#[test]
fn the_steps_of_a_match_that_is_joined_are_read() {
    let mut later = EVENTS.to_vec();
    later.push(("C", r#""k": "a", "v": 2.0"#));
    let found = "stream Q = A as a -> all B as b -> C as c\n    .within(1m)\n    .longest()\n    \
                 .where(len(collect(b)) > 0)\n";
    let gives_its_names = "stream E = D\n    .emit(k: k, e: v)\n";
    for (streams, other) in [(gives_its_names, "E"), ("", "D")] {
        let before = format!("{found}{streams}");
        let joined = format!("join(Q, {other})\n    .on(Q.a_k == {other}.k)\n    .window(1m)\n");
        for (read, value) in [
            ("count(b)", json!(2)),
            ("count(b) >= 2", json!(true)),
            ("first(b).v", json!(7.0)),
            ("last(b).v", json!(9.0)),
            ("get(first(b), \"v\")", json!(7.0)),
            ("first(b) is null", json!(false)),
            ("b[0].v", json!(7.0)),
            ("b[-1].v", json!(9.0)),
            ("len(collect(b))", json!(2)),
            ("collect(b).map(e => e.v)", json!([7.0, 9.0])),
            ("b.v", json!(9.0)),
            ("b.LEN", json!(2)),
        ] {
            for program in [
                format!("{before}stream S = {joined}    .emit(x: {read})\n"),
                format!("{before}stream J = {joined}stream S = J\n    .emit(x: {read})\n"),
                format!(
                    "fn f():\n    return {read}\n{before}stream S = {joined}    .emit(x: f())\n"
                ),
            ] {
                check_reads(&program, &later, &value);
            }
        }
        for test in [
            "count(b) == 2",
            "first(b).v == 7",
            "b[0].v == 7",
            "b.LEN == 2",
        ] {
            let step = |of: &str, last: &str| {
                format!("stream S = {of} where {test} as m -> {last} as l\n    .within(1m)\n    .emit(x: m.k)\n")
            };
            let program = format!("{before}stream J = {joined}{}", step("J", "C"));
            check_reads(&program, &later, &json!("a"));
            // The same on the match itself.
            let program = format!("{found}{}", step("Q", "D").replace("m.k", "m.a_k"));
            check_reads(&program, &later, &json!("a"));
        }
    }
}

/// A merge that reads events of the outside beside the matches of a join: one
/// of them may hold an object, or a number, under the name of a source.
/// Nothing is refused, and `check` warns where the types are declared without
/// it.
#[test]
fn an_event_that_is_no_match_may_hold_the_name_of_a_source() {
    let events: Events<'_> = &[
        ("A", r#""k": 1, "v": 5"#),
        ("B", r#""k": 1, "v": 9"#),
        ("Alert", r#""k": 1, "A": 3, "B": {"v": 7}"#),
    ];
    let merged = format!("stream J = {OF_TYPES}stream N = merge(J, Alert)\n");
    let types = "event A:\n    k: int\n    v: int\nevent B:\n    k: int\n    v: int\n\
                 event Alert:\n    k: int\n";
    for (read, value, warned) in [
        ("@.v", json!(7), false),
        ("@[\"v\"]", json!(7), true),
        ("get(@, \"v\")", json!(7), true),
        ("@ is null", json!(false), true),
        ("is_null(@)", json!(false), true),
        ("@", json!({ "v": 7 }), true),
        ("[@]", json!([{ "v": 7 }]), true),
    ] {
        let below = |of: &str| format!("stream S = N\n    .emit(x: {})\n", read.replace('@', of));
        let in_a_function = format!("fn f():\n    return {}\n", read.replace('@', "B"));
        let step = "stream S = N as m -> N as n\n    .within(1m)\n    .emit(x: @)\n";
        for (program, warned) in [
            (format!("{merged}{}", below("B")), warned),
            (format!("{merged}{}", below("N.B")), warned),
            (
                format!("{in_a_function}{merged}stream S = N\n    .emit(x: f())\n"),
                warned,
            ),
            (
                format!("{merged}{}", step.replace('@', &read.replace('@', "n.B"))),
                warned,
            ),
        ] {
            check_reads(&program, events, &value);
            let declared = format!("{types}{program}");
            assert_eq!(results(&declared, events).last().unwrap()["x"], value);
            let said = said_of(&declared);
            let times = usize::from(warned);
            assert_eq!(said.matches("[W055]").count(), times, "{declared}\n{said}");
        }
    }
    // Where the other events give their names, none holds it.
    let closed = merged.replace("merge(J, Alert)", "merge(J, Low)");
    let closed = format!("{LOW_HIGH}{}", closed.replace(OF_TYPES, OF_STREAMS));
    for read in ["High is null", "High", "N.High", "[High]"] {
        let program = format!("{closed}stream S = N\n    .emit(x: {read})\n");
        check_refused(&program, "10:5", NAMES, &["has no value here: alone, it"]);
    }
}

/// A field that the type of a source is not declared with is warned about in
/// every operator, and a bare name where every source is declared.
#[test]
fn a_field_that_no_source_is_declared_with_is_warned_about() {
    let types = "event A:\n    k: str\n    v: float\nevent B:\n    k: str\n    v: float\n";
    let undeclared = "[W034] reference to undeclared field 'w' on event 'B'";
    let of_it = format!("{types}stream S = {OF_TYPES}");
    let below = format!("{types}stream J = {OF_TYPES}stream S = J\n");
    for program in [
        format!("{of_it}    .where(B.w > 1)\n    .emit(x: A.v)\n"),
        format!("{of_it}    .select(y: B.w)\n    .emit(x: y)\n"),
        format!("{of_it}    .emit(x: B.w)\n"),
        format!("{of_it}    .alert(message: \"{{B.w}}\")\n    .emit(x: A.v)\n"),
        format!("{below}    .where(B.w > 1)\n    .emit(x: A.v)\n"),
        format!("fn f() -> float:\n    return B.w\n{of_it}    .emit(x: f())\n"),
    ] {
        let said = warnings(&program);
        assert_eq!(said.len(), 1, "{program}\n{said:?}");
        assert!(said[0].contains(undeclared), "{program}\n{said:?}");
        let declared = program.replace("B.w", "B.v");
        assert_eq!(warnings(&declared), Vec::<String>::new(), "{declared}");
    }
    // A stream that gives its names is declared with none.
    let half = format!(
        "{types}stream Low = B\n    .emit(k: k, low: v)\nstream S = join(A, Low)\n    \
         .on(A.k == Low.k)\n    .window(1m)\n    .where(low > 1)\n    .emit(x: low)\n"
    );
    assert_eq!(warnings(&half), Vec::<String>::new());
    let typo = format!("{of_it}    .where(vv > 1)\n    .emit(x: v)\n");
    let said = warnings(&typo).join("\n");
    assert!(
        said.contains("[W035] unknown field 'vv' in .where()"),
        "{said}"
    );
}
