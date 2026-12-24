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
    assert_linear, check_gives, check_refused, check_warned, followed, given, refused, results,
    said_of, Events, DECLARED, EVENTS, TWICE,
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
                    "hint: write `y`",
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
        // The events a step took, and their number, are no fields of it.
        row(
            format!("{SEQ}    .emit(x: @)\n"),
            (
                "_count_b",
                "4:5",
                ["`_count_b` has no value here", "write `count(b)`"],
            ),
            ("count(b)", json!(2)),
        ),
        row(
            format!("{SEQ}    .emit(x: @.v)\n"),
            (
                "_first_b",
                "4:5",
                ["`_first_b.v` has no value here", "write `first(b).v`"],
            ),
            ("first(b)", json!(7.0)),
        ),
        row(
            format!("{SEQ}    .emit(x: @)\n"),
            (
                "_agg_sum_b_v",
                "4:5",
                ["`_agg_sum_b_v` has no value here", "write `sum(b.v)`"],
            ),
            ("sum(b.v)", json!(16.0)),
        ),
        row(
            format!("{SEQ}    .emit(x: @)\n"),
            (
                "_agg_distinct_b_v",
                "4:5",
                [
                    "`_agg_distinct_b_v` has no value here",
                    "write `distinct_count(b.v)`",
                ],
            ),
            ("distinct_count(b.v)", json!(2)),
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
        // A `.select()` gives the name it writes, and `b.v` is not `b_v`.
        row(
            format!("{SEQ}    .select(b_v: b.v)\n    .emit(x: @)\n"),
            (
                "b.v",
                "5:5",
                [
                    "`b.v` has no value here: the `.select()` before gives `b_v` and nothing else",
                    "write `b_v`",
                ],
            ),
            ("b_v", json!(9.0)),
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
            [
                "`b.v` has no value here",
                "`b` is the match here, by the alias of its source: its step `b` is read as `b.b.v`",
            ],
        ),
        ("b.b.v", json!(7.0)),
    )]);
    for (read, value) in [
        ("b.b_v", json!(7.0)),
        ("b.b.LEN", json!(1)),
        ("sum(b.b.v)", json!(7.0)),
        ("count(b)", json!(1)),
    ] {
        check_gives(&same.replace('@', read), &value);
    }
    // Another alias of the source: the step has its own name.
    let own = same.replace("M as b", "M as m");
    check(vec![
        row(
            &*own,
            (
                "len(m.b)",
                "4:5",
                [
                    "`m.b` has no value here: the matches of `M` do not carry it",
                    "`b` is a step of the match: write `count(b)`, `b.x`",
                ],
            ),
            ("count(b)", json!(1)),
        ),
        row(
            &*own,
            (
                "m._count_b",
                "4:5",
                ["`m._count_b` has no value here", "write `count(b)`"],
            ),
            ("count(b)", json!(1)),
        ),
    ]);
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
    // Of the matches of a sequence, what a step took is named before.
    for (read, reads) in [
        ("events[0]._count_b", "`n: count(b)`"),
        ("events[0]._first_b", "`n: first(b)`"),
        ("events[0]._agg_max_b_v", "`n: max(b.v)`"),
    ] {
        rows.push(row(
            format!("{SEQ}    .window(1)\n    .pattern(p: events => @ > 1)\n    .emit(x: b.v)\n"),
            (read, "5:5", ["and read `events[0].n`", reads]),
            ("events[0].b_v", json!(9.0)),
        ));
    }
    // A matcher reads no event by the names every event has.
    for (name, read) in [
        ("timestamp", "`events => events[0].timestamp > 0`"),
        ("event_type", "`events => events[0].event_type > 0`"),
    ] {
        rows.push(row(
            "stream S = A\n    .window(1)\n    .pattern(p: events => to_string(@) != \"\")\n    \
             .emit(x: v)\n",
            (
                name,
                "3:5",
                ["reads its parameter, constants and functions", read],
            ),
            ("events[0].timestamp", json!(5.0)),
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

/// The aggregates of a window go over the matches it holds: the number of
/// events that a step took, and its first and its last, are of one match.
#[test]
fn an_aggregate_of_a_window_is_over_the_matches() {
    let alone = "`b` has no value here: alone, it stands for an event";
    let own = format!("{SEQ}    .window(1h)\n    .aggregate(x: @)\n    .emit(x: x)\n");
    let below = format!(
        "{}\nstream S = M\n    .window(1h)\n    .aggregate(x: @)\n    .emit(x: x)\n",
        SEQ.replace("stream S", "stream M")
    );
    for (program, place) in [(own, "5:5"), (below, "7:5")] {
        check(vec![
            row(
                &*program,
                ("count(b)", place, [alone, "write `sum(count(b))`"]),
                ("sum(count(b))", json!(2.0)),
            ),
            row(
                &*program,
                ("first(b)", place, [alone, "write `first(first(b))`"]),
                ("first(first(b).v)", json!(7.0)),
            ),
            row(
                &*program,
                ("last(b)", place, [alone, "write `last(last(b))`"]),
                ("last(last(b).v)", json!(9.0)),
            ),
        ]);
    }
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
        // Of a match, `v` is the field of one step and not of another.
        row(
            format!("{SEQ}    .select(v: b.v)\n    .emit(x: @)\n"),
            (
                "a.v",
                "5:5",
                [
                    "`a.v` has no value here",
                    "give it in the `.select()`: `a_v: a.v`, and write `a_v`",
                ],
            ),
            ("v", json!(9.0)),
        ),
        row(
            "stream Q = A as a -> B as b\n    .within(1m)\nstream S = merge(Q, Other)\n    \
             .select(v: b.v)\n    .emit(x: @)\n",
            (
                "a.v",
                "5:5",
                [
                    "`a.v` has no value here",
                    "give it in the `.select()`: `a_v: a.v`, and write `a_v`",
                ],
            ),
            ("v", json!(7.0)),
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

/// After an operator that gives a field the name of an event's type, that name
/// is the field, and its entries are read after a dot.
#[test]
fn a_field_that_has_the_name_of_a_type_is_read() {
    let events: Events<'_> = &[
        ("process", r#""k": "a", "who": {"name": "ann"}"#),
        ("C", r#""k": "a""#),
    ];
    let of = |by: &str| {
        format!(
            "stream S = process as p -> C as c\n    .within(1m)\n{by}    .emit(x: process.name)\n"
        )
    };
    for by in [
        "    .select(process: p.who, k: c.k)\n",
        "    .select(process: p.who)\n    .where(process.name == \"ann\")\n",
        "    .window(1)\n    .aggregate(process: last(p.who))\n",
    ] {
        check_reads(&of(by), events, &json!("ann"));
    }
    for (by, place) in [("", "3:5"), ("    .select(k: c.k)\n", "4:5")] {
        let says = ["`.emit()` after the last step reads `process.`: `process` is an event type"];
        check_refused(&of(by), place, "E039", &says);
    }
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
                "1:1",
                [
                    "`lim` has no value where it is read: it is computed by `to_int(\"2\")`",
                    "write its value in its declaration, or the expression where `lim` is read",
                ],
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

/// A name in braces in the text of an `.alert()` reads what it reads in an
/// expression, a constant among them, and one that the event does not carry is
/// left as written.
#[test]
fn the_text_of_an_alert_names_what_an_expression_reads() {
    let of_a_match = "stream S = A as a -> C as c\n    .within(1m)\n    \
                      .alert(message: \"v is {@}\")\n    .emit(x: a.v)\n";
    check(vec![
        row(
            "stream S = A\n    .select(u: v)\n    .alert(message: \"v is {@}\")\n    .emit(x: u)\n",
            (
                "v",
                "3:5",
                [
                    "`v` has no value here: the `.select()` before gives `u` and nothing else",
                    "hint: give it in the `.select()`: `v: v`",
                ],
            ),
            ("u", json!(5.0)),
        ),
        row(
            of_a_match,
            ("q.v", "3:5", ["`q.v` has no value here", "`c.v`"]),
            ("a.v", json!(5.0)),
        ),
        row(
            of_a_match,
            (
                "v",
                "3:5",
                [
                    "`v` has no value here",
                    "a step's field is read through its alias, `c.v`",
                ],
            ),
            ("c_v", json!(5.0)),
        ),
        // A step is read by its alias, and not by the type of its event.
        row(
            of_a_match,
            (
                "C.v",
                "3:5",
                [
                    "`C.v` has no value here",
                    "a step's field is read through its alias, `c.v`",
                ],
            ),
            ("c.v", json!(5.0)),
        ),
        row(
            "stream S = A as a -> C\n    .within(1m)\n    .alert(message: \"v is {@}\")\n    \
             .emit(x: a.v)\n",
            (
                "C.v",
                "3:5",
                [
                    "`C.v` has no value here",
                    "end the step you mean with `as x` and read `x.v`",
                ],
            ),
            ("a.v", json!(5.0)),
        ),
        row(
            "stream S = A\n    .window(1)\n    .aggregate(n: count())\n    \
             .alert(message: \"{@} of them\")\n    .emit(x: n)\n",
            (
                "total",
                "4:5",
                ["`total` has no value here", "name it in the `.aggregate()`"],
            ),
            ("n", json!(1)),
        ),
        row(
            format!(
                "{LOW_HIGH}stream S = High\n    .alert(message: \"{{@}}\")\n    .emit(x: high)\n"
            ),
            ("High.low", "6:5", ["`High.low` has no value here", ""]),
            ("High.high", json!(9.0)),
        ),
        row(
            "var limit = 5\nconst LIMIT = 5\nstream S = A\n    .select(u: v)\n    \
             .alert(message: \"over {@}\")\n    .emit(x: u)\n",
            (
                "limit",
                "5:5",
                [
                    "`limit` has no value here: the `.select()` before gives `u` and nothing else",
                    "a stream reads no `var`, whose value changes: declare it `let limit = ...`",
                ],
            ),
            ("LIMIT", json!(5.0)),
        ),
    ]);
    for name in [
        "timestamp",
        "event_type",
        "A.v",
        "A.timestamp",
        "A.event_type",
    ] {
        let given = format!(
            "stream S = A\n    .select(v)\n    .alert(message: \"{{{name}}}\")\n    .emit(x: v)\n"
        );
        check_gives(&given, &json!(5.0));
    }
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
    let warned = |constant: &str, source: &str| {
        let program = format!(
            "const {constant} = 5\nstream S = {source}\n    .alert(message: \
             \"{{{constant}}}\")\n    .emit(x: 1)\n"
        );
        Program::check_with_warnings(&program).unwrap().join("\n")
    };
    // The constant, whether the event has that name or not.
    for (constant, source) in [
        ("LIMIT", "A"),
        ("LIMIT", "A.select(v)"),
        ("LIMIT", "A.select(LIMIT: LIMIT)"),
        ("event_type", "A"),
        ("a_v", "A as a -> C as c .within(1m)"),
    ] {
        assert_eq!(warned(constant, source), "");
    }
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
    let step = "a step's field is read through its alias, `c.k`";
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
        // A step's field is read of the step, or as the match holds it.
        (
            of_a_match,
            "k",
            "4:5",
            ["`k` has no value here: the match does not carry it", step],
            "c.k",
            "a",
        ),
        (
            "stream M = A as a -> B as b\n    .within(1m)\nstream S = M as m -> C as c\n    \
             .within(1m)\n    .to(Bus, topic: @)\n",
            "b_k",
            "6:5",
            [
                "`b_k` has no value here: the match does not carry it",
                "a step's field is read through its alias, `m.b_k`; the steps are `m`, `c`",
            ],
            "m.b_k",
            "a",
        ),
        (
            of_a_match,
            "a",
            "4:5",
            ["`a` has no value here", "`a.x` one of its fields"],
            "a_k",
            "a",
        ),
        (
            "stream S = A -> C\n    .within(1m)\n    .to(Bus, topic: @)\n",
            "k",
            "4:5",
            [
                "`k` has no value here",
                "end the step you mean with `as x` and read `x.k`",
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

    // A concatenation joins strings, and the type of an event is one.
    let program = format!("{BUS}stream S = A\n    .to(Bus, topic: \"at.\" + event_type)\n");
    assert_eq!(sent(&program, EVENTS), (vec!["at.A".to_string()], 0));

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
        // Of the step whose events hold it.
        row(
            format!(
                "{LOW_HIGH}stream M = Low as p -> High as q\n    .within(1m)\nstream S = M\n    \
                 .partition_by(@)\n    .window(1)\n    .aggregate(n: count())\n    .emit(x: n)\n"
            ),
            (
                "high",
                "8:5",
                [
                    "the `.window()` takes the events by their `high`, and the matches of `M`",
                    "hint: end `M` with an `.emit()` that gives it: `high: q.high`",
                ],
            ),
            ("q_high", json!(1)),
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
    let by = "    .partition_by(@)\n    .window(1)\n    .aggregate(n: count())\n    .emit(x: n)\n";
    let matches = "stream M = Low as p -> High as q\n    .within(1m)\n";
    check(vec![
        // A field of a step that takes the results of a stream: that stream
        // is to give it.
        row(
            format!("{LOW_HIGH}{matches}stream S = M\n{by}"),
            (
                "p_w",
                "8:5",
                [
                    "by their `p_w`, and the results of `Low` hold `k` and `low`, and nothing else",
                    "hint: give it in the last operator of `Low`: `w: w`",
                ],
            ),
            ("p_low", json!(1)),
        ),
        // Of two streams that give matches, the one whose step holds it.
        row(
            format!(
                "{LOW_HIGH}stream M = Low as p -> C as c\n    .within(1m)\n\
                 stream N = High as q -> C as d\n    .within(1m)\nstream S = merge(M, N)\n{by}"
            ),
            (
                "high",
                "10:5",
                [
                    "by their `high`, and the matches of `M` and `N` do not carry it",
                    "hint: end `N` with an `.emit()` that gives it: `high: q.high`",
                ],
            ),
            ("p_low", json!(1)),
        ),
        // A match that a step takes holds it under the alias of its own step.
        row(
            format!(
                "{LOW_HIGH}{matches}stream N = M as m -> C as c\n    .within(1m)\nstream S = N\n{by}"
            ),
            (
                "q_high",
                "10:5",
                [
                    "by their `q_high`, and the matches of `N` do not carry it",
                    "hint: end `N` with an `.emit()` that gives it: `q_high: m.q_high`",
                ],
            ),
            ("m_q_high", json!(1)),
        ),
        // One name, which an `.emit()` gives between backquotes too.
        row(
            format!(
                "{LOW_HIGH}{matches}stream N = M as m -> C as c\n    .within(1m)\nstream S = N\n{by}"
            ),
            (
                "`q.high`",
                "10:5",
                [
                    "by their `q.high`, and the matches of `N` do not carry it",
                    "hint: end `N` with an `.emit()` that gives it: `q.high`: m.q_high",
                ],
            ),
            ("m_q_high", json!(1)),
        ),
    ]);
    let given = format!(
        "{LOW_HIGH}{matches}stream N = M as m -> C as c\n    .within(1m)\n    \
         .emit(`q.high`: m.q_high)\nstream S = N\n{by}"
    );
    check_gives(&given.replace('@', "`q.high`"), &json!(1));
    // Where no step holds it, it is to be given a value.
    let program = format!("{LOW_HIGH}{matches}stream S = M\n{by}").replace('@', "zz");
    let said = refused(&program);
    assert!(said.contains("that gives it: `zz: ...`"), "{said}");
    // Every event has a time and a type, whatever names it was given.
    for key in ["timestamp", "event_type"] {
        let count = format!(
            "    .partition_by({key})\n    .window(1)\n    .aggregate(n: count())\n    \
             .emit(x: n)\n"
        );
        for from in [
            "stream S = A\n    .select(v)\n",
            "stream M = A\n    .select(v)\nstream S = M\n",
            "stream M = A as a -> C as c\n    .within(1m)\nstream S = M\n",
        ] {
            check_gives(&format!("{from}{count}"), &json!(1));
        }
        // A sequence by such a key takes the events that share it: two of
        // one type, and none of two times.
        let pair = |last: &str| {
            let program = format!("stream S = B as a -> {last} as c\n    .within(1m)\n{count}");
            results(&program, EVENTS).len()
        };
        assert_eq!(
            (pair("B"), pair("C")),
            (usize::from(key == "event_type"), 0)
        );
    }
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
    // The time of an event and its type are read everywhere.
    assert_eq!(
        results(
            "stream S = A\n    .select(v)\n    .emit(x: timestamp, y: event_type)\n",
            EVENTS
        ),
        vec![json!({ "x": 1_797_933_600_000_i64, "y": "A" })]
    );
    // An `.emit()` with no field gives the names of the event before it.
    check_gives(
        "stream Q = A\n    .select(v)\n    .emit()\nstream S = Q\n    .emit(x: v)\n",
        &json!(5.0),
    );
    // A match gives the key it was found by.
    check_gives(
        "stream M = A as a -> C as c\n    .partition_by(k)\n    .within(1m)\nstream S = M\n    \
         .partition_by(k)\n    .window(1)\n    .aggregate(n: count())\n    .emit(x: k)\n",
        &json!("a"),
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

/// A name that a match, a `.select()` or an `.aggregate()` gives is looked
/// for among the names it gives, not among the fields the source's event
/// declares.
#[test]
fn a_name_an_operator_gives_is_not_warned_about() {
    let declared = "event A:\n    v: float\n    w: float\nevent B:\n    v: float\n";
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
        (
            "stream S = A as a\n    -> B as b\n    .within(1m)\n    \
             .where(match_count == 2 and a_v == 5.0)\n    \
             .where(b_timestamp > a_timestamp and b_event_type == \"B\")\n    .emit(x: b_v)\n",
            json!(7.0),
        ),
    ] {
        let program = format!("{declared}{stream}");
        let warned = Program::check_with_warnings(&program).unwrap();
        assert_eq!(warned, Vec::<String>::new(), "{program}");
        check_gives(&program, &value);
    }
    for (typo, stream) in [
        ("vv", "A\n    .where(vv > 1)\n    .emit(x: v)"),
        (
            "a_vv",
            "A as a\n    -> B as b\n    .where(a_vv > 1)\n    .emit(x: a.v)",
        ),
    ] {
        let program = format!("{declared}stream S = {stream}\n");
        let warned = Program::check_with_warnings(&program).unwrap();
        let says = format!("warning[W035] unknown field '{typo}'");
        let said = warned.iter().any(|w| w.contains(&says));
        assert!(said, "{program}\n{warned:?}");
    }
}

/// The match of a join of two types of the outside, and of the two streams of
/// [`LOW_HIGH`]: the `A` with each `B`.
const OF_TYPES: &str = "join(A, B)\n    .on(A.k == B.k)\n    .window(1m)\n";
const OF_STREAMS: &str = "join(Low, High)\n    .on(Low.k == High.k)\n    .window(1m)\n";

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

/// A match has the field `x` of its step `a` as `a_x`. Where a function emits
/// what the step takes, an event of its type may come from outside with more:
/// a name that the function does not give is warned about, as `a.x` is.
#[test]
fn a_field_of_a_step_that_a_function_emits_is_warned_about() {
    let matches = "fn note(x: float):\n    emit Note(k: \"a\", high: x)\nstream N = A\n    \
                   .process(note(v))\nstream M = Note as a -> B as b\n    .within(1m)\n";
    let emitted = "the events `Note` that the program's functions emit hold `k` and `high`, and \
                   nothing else";
    let outside: Events<'_> = &[
        ("Note", r#""k": "a", "high": 1.0, "hgh": 2, "level": 3"#),
        ("B", r#""k": "a", "v": 7.0"#),
        ("C", r#""k": "a", "v": 1.0"#),
    ];
    let told = |program: &str| {
        let mut said = warnings(program);
        said.retain(|line| !line.contains("[W004]"));
        said
    };
    let made = "stream S = Note as a -> B as b\n    .within(1m)\n";
    let taken = "stream S = M as m -> C as c\n    .within(1m)\n";
    let joined = "stream S = join(M, C)\n    .on(M.a_k == C.k)\n    .window(1m)\n";
    // The step `a` of another match takes the results of a stream.
    let beside_another = "stream O = Big as a -> C as c\n    .within(1m)\nstream S = merge(O, M)\n";
    for (stream, read) in [
        (made, "a_@"),
        (made, "S.a_@"),
        ("stream S = M\n", "a_@"),
        ("stream S = M as m\n", "m.a_@"),
        ("stream S = merge(M, Big)\n", "a_@"),
        ("stream S = merge(M, Big)\n", "M.a_@"),
        (beside_another, "a_@"),
        (taken, "m.a_@"),
        (taken, "m_a_@"),
        (joined, "M.a_@"),
        (joined, "`M.a_@`"),
    ] {
        let program = |name: &str| {
            let read = read.replace('@', name);
            format!("{BIG}{matches}{stream}    .emit(x: {read})\n")
        };
        let said = |name: &str| read.trim_matches('`').replace('@', name);
        for (name, value, hint) in [
            ("hgh", 2, format!("did you mean `{}`?", said("high"))),
            (
                "level",
                3,
                "give it where a function emits `Note`: `level: ...`".to_string(),
            ),
        ] {
            let program = program(name);
            let message = format!("[W055] `{}` has no value here: {emitted}", said(name));
            let said = told(&program);
            assert!(
                matches!(&*said, [said] if said.contains(&message)),
                "{program}\n{said:?}"
            );
            // Its hint is said beside an error.
            let error = refused(&format!("{program}stream T = A\n    .emit(x: nosuch(v))\n"));
            assert!(error.contains(&hint), "{hint}\n{error}");
            assert_eq!(results(&program, outside), [json!({ "x": value })]);
        }
        let program = program("high");
        assert_eq!(told(&program), Vec::<String>::new(), "{program}");
        assert_eq!(results(&program, outside), [json!({ "x": 1.0 })]);
    }
    // An event of that type, read beside a match, may hold `a_level` itself:
    // a step whose events have no `level` does not make it an error.
    let beside = format!(
        "{BIG}{matches}stream O = Big as a -> C as c\n    .within(1m)\n\
         stream S = merge(O, Note)\n    .emit(x: a_level)\n"
    );
    let said = told(&beside);
    let message = "[W055] `a_level` has no value here: the matches of `O` do not carry it, and the";
    assert!(
        matches!(&*said, [said] if said.contains(message)),
        "{said:?}"
    );
    let holding = [("Note", r#""a_level": 4"#)];
    assert_eq!(results(&beside, &holding), [json!({ "x": 4 })]);
    let key = format!(
        "{matches}stream S = M\n    .partition_by(a_level)\n    .window(1)\n    \
         .aggregate(n: count())\n    .emit(x: n)\n"
    );
    let said = warnings(&key).join("\n");
    let message = format!("takes the events by their `a_level`, and {emitted}: it takes none");
    assert!(said.contains(&message), "{said}");
    assert_eq!(results(&key, outside), [json!({ "x": 1 })]);
    let topic = format!(
        "connector Bus = nats(url: \"nats://h\")\n{matches}stream S = M\n    \
         .to(Bus, topic: a_level)\n"
    );
    let said = warnings(&topic).join("\n");
    let message = format!("[W055] `a_level` has no value here: {emitted}");
    assert!(said.contains(&message), "{said}");
    // So is an entry of such a field: that of the field is said.
    let object = "fn note(k: str):\n    emit Out(k: k)\nstream N = D\n    .process(note(k))\n\
                  stream M = Out as a -> B as b\n    .within(1m)\n";
    let events: Events<'_> = &[
        ("Out", r#""k": "a", "who": {"name": "ann"}"#),
        ("B", r#""k": "a", "v": 7.0"#),
    ];
    let own = format!("{object}    .emit(x: @)\n").replace("stream M", "stream S");
    let merged = format!(
        "{object}stream F = E\n    .select(q: 1)\nstream S = merge(M, F)\n    .emit(x: @)\n"
    );
    for program in [own, merged] {
        let program = program.replace('@', "a_who.name");
        let said = said_of(&program);
        let why = "warning[W055] `a_who` has no value here: the events `Out` that the program's \
                   functions emit hold `k` and nothing else";
        assert!(said.contains(why), "{said}");
        let out = results(&program, events);
        assert_eq!(out.last().unwrap()["x"], json!("ann"), "{program}");
    }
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
        row(
            format!("@ sizes = {{\"small\": 5}}\n{of_it}    .emit(x: sizes.small)\n"),
            (
                "var",
                "9:5",
                [
                    "`sizes.small` has no value here: `sizes` is no source of the join",
                    "a stream reads no `var`, whose value changes: declare it `let sizes = ...`",
                ],
            ),
            ("let", json!(5)),
        ),
        // In one name, as the match holds it.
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
            format!("{below}    .emit(x: @)\n"),
            (
                "`J.low`",
                "9:5",
                [
                    "`J.low` has no value here: `J` is no source of the join",
                    "is read by the name of its source, `Low` or `High`",
                ],
            ),
            ("J.low", json!(5.0)),
        ),
        row(
            format!("{of_it}    .alert(message: \"{{@}}\")\n    .emit(x: high)\n"),
            (
                "Hgh.high",
                "8:5",
                [
                    "`Hgh.high` has no value here: `Hgh` is no source of the join",
                    "did you mean `High.high`?",
                ],
            ),
            ("High.high", json!(9.0)),
        ),
        // The match of a join that joins matches.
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

/// The time and the type of the match, and of the event of each source, are
/// read in an expression, a text and a key. In one name they are no field.
#[test]
fn the_time_and_the_type_of_a_source_are_read() {
    let of = |ops: &str| format!("{LOW_HIGH}stream J = {OF_STREAMS}stream S = J\n{ops}");
    for name in ["timestamp", "event_type"] {
        for read in [
            name.to_string(),
            format!("J.{name}"),
            format!("Low.{name}"),
            format!("A.{name}"),
        ] {
            let text =
                format!("    .alert(message: \"{{{read}}}\")\n    .emit(x: {read} == {read})\n");
            check_reads(&of(&text), EVENTS, &json!(true));
        }
        let by = format!(
            "    .partition_by({name})\n    .window(1)\n    .aggregate(n: count())\n    .emit(x: n)\n"
        );
        check_reads(&of(&by), EVENTS, &json!(1));
    }
    check(vec![
        row(
            of("    .emit(x: @ is null)\n"),
            (
                "`Low.timestamp`",
                "9:5",
                [
                    "`Low.timestamp` has no value here: the time of an event is no field of it",
                    "write it without the backquotes",
                ],
            ),
            ("Low.timestamp", json!(false)),
        ),
        row(
            of("    .emit(x: @)\n"),
            (
                "`Low.event_type`",
                "9:5",
                [
                    "`Low.event_type` has no value here: the type of an event is no field of it",
                    "write it without the backquotes",
                ],
            ),
            ("Low.event_type", json!("Low")),
        ),
        row(
            of("").replace("stream S = J", "stream S = J as m") + "    .emit(x: @)\n",
            (
                "m.`Low.event_type`",
                "9:5",
                [
                    "m.`Low.event_type` has no value here: the type of an event is no field of it",
                    "write `Low.event_type`",
                ],
            ),
            ("Low.event_type", json!("Low")),
        ),
        row(
            of("").replace("stream S = J", "stream S = J as m") + "    .emit(x: @)\n",
            (
                "m.`Low.zz`",
                "9:5",
                [
                    "m.`Low.zz` has no value here: the results of `Low` hold `k` and `low`",
                    "give it in the last operator of `Low`: `zz: zz`",
                ],
            ),
            ("m.`Low.low`", json!(5.0)),
        ),
        // A source has no number of events.
        row(
            of("    .emit(x: @)\n"),
            (
                "Low.LEN",
                "9:5",
                [
                    "`Low.LEN` has no value here: the results of `Low` hold `k` and `low`, and",
                    "give it in the last operator of `Low`: `LEN: LEN`",
                ],
            ),
            ("Low.low", json!(5.0)),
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
        (
            "B",
            "read one of its fields: `B.k`; a field an event holds under the name `B` is read \
             once declared",
            "B.v",
            json!(9.0),
        ),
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
    // The orders that nobody has paid, as the hint writes them: that of
    // `EVENTS` has been, and one of another key has not.
    let unpaid = format!("stream S = left_{OF_TYPES}    .where(B is null)\n    .emit(x: A.v)\n");
    let followed = followed(&unpaid, "B is null");
    let unmatched = ("A", r#""k": "z", "v": 3.0"#);
    let events = [&[unmatched], EVENTS].concat();
    assert_eq!(
        results(&followed, &events),
        [json!({ "x": 3.0 })],
        "{followed}"
    );
    // `==` and `!=` with `null`, once, and by the same key.
    let step = format!("stream J = {OF_TYPES}stream S = J as m -> C as c\n    .within(1m)\n");
    let in_a_function = format!("fn f():\n    return B == null\n{types}");
    for (program, test, place, key) in [
        (&types, "B == null", "4:5", "write `B.k is null`"),
        (&below, "B == null", "5:5", "write `B.k is null`"),
        (&step, "m.B == null", "6:5", "write m.`B.k` is null"),
        (&in_a_function, "f()", "2:5", "write `B.k is null`"),
    ] {
        let program = format!("{program}    .where({test})\n    .emit(x: 1)\n");
        check_refused(&program, place, "E064", &[key]);
        assert_eq!(refused(&program).matches("error[").count(), 1, "{program}");
    }
    // The call is refused, and not what it is given too.
    let of_two = format!("{streams}    .emit(x: abs(High, 1))\n");
    check_refused(&of_two, "8:5", "E051", &["`abs(High, 1)`"]);
    assert!(!refused(&of_two).contains(NAMES));
    // The alias of a step before is that step, and no source of the match.
    check(vec![row(
        format!(
            "{LOW_HIGH}stream J = {OF_STREAMS}stream Last = B\n    .emit(k: k, last: v)\n\
             stream S = Last as Low -> J where @ as m\n    .within(1m)\n    .emit(x: m.low)\n"
        ),
        (
            "Low is null",
            "10:24",
            ["`Low` has no value here", "read one of its fields: `Low.k`"],
        ),
        ("Low.last == 7", json!(5.0)),
    )]);
    // A text and a topic read a name as an expression does.
    let bus = "connector Bus = nats(url: \"nats://h\")\n";
    for (program, op, [alone, says, hint]) in [
        (
            &streams,
            ".alert(message: \"{High}\")\n    .emit(x: 1)",
            [
                "error[E055] `High` has no value here",
                ": alone, it stands for an event",
                "hint: read one of its fields: `High.k`",
            ],
        ),
        (
            &types,
            ".alert(message: \"{B}\")\n    .emit(x: 1)",
            [
                "error[E055] `B` has no value here",
                ": alone, it stands for an event",
                "hint: read one of its fields: `B.k`; a field an event holds under the name `B`",
            ],
        ),
        (
            &streams,
            ".to(Bus, topic: High)",
            [
                "error[E055] `High` has no value here",
                ": alone, it stands for an event",
                "hint: read one of its fields: `High.k`",
            ],
        ),
        (
            &types,
            ".to(Bus, topic: B)",
            [
                "error[E055] `B` has no value here",
                ": alone, it stands for an event",
                "hint: read one of its fields: `B.k`; a field an event holds under the name `B`",
            ],
        ),
    ] {
        let said = said_of(&format!("{bus}{program}    {op}\n"));
        assert_eq!(said.matches("55]").count(), 1, "{said}");
        assert!(
            [alone, says, hint].iter().all(|says| said.contains(says)),
            "{said}"
        );
    }
    let of_a_field = format!("{bus}{types}    .to(Bus, topic: B.k)\n");
    let (sent, _) = given(&of_a_field, EVENTS);
    let topic = sent
        .last()
        .and_then(|emit| emit.sink.as_ref()?.topic.clone());
    assert_eq!(topic.as_deref(), Some("a"), "{of_a_field}");
}

/// Two streams of one type: below their join, the type names neither. On the
/// join itself, the check of its sources says it (E016), in the operators it
/// reads. An event of the outside may carry an object that has the name of
/// its type: where the streams pass it on, it is read, with a warning; and
/// with none where the type declares it, or where one of the streams gives it.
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
            format!("{closed}stream S = J\n    .emit(x: @)\n"),
            (
                "`B.v`",
                "11:5",
                [either, "hint: write `Big.v` or `Small.v`"],
            ),
            ("`Small.v`", json!(7.0)),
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
        ("C", r#""k": 1"#),
    ];
    let reads = "could be `Big` or `Small`, and a source is read by its own name";
    let declare = ", or declare the field `B` in the `event` that carries it";
    let below = "stream S = J\n";
    let step = "stream S = J as m -> C as c\n    .within(1m)\n";
    let passed_on = [
        format!("event B:\n    k: int\n    v: int\n    B: map\nevent C:\n    k: int\n{open}"),
        open.replace("8)\n", "8)\n    .emit(k: k, v: v, B: B)\n"),
        closed.replacen(".select(k, v)", ".select(k, v, B)", 1),
    ];
    for (stream, read, value, write) in [
        (below, "B.v", json!(4), "write `Big.v` or `Small.v`"),
        (below, "J.B.v", json!(4), "write J.`Big.v` or J.`Small.v`"),
        (below, "B[\"v\"]", json!(4), "write `Big.v`"),
        (below, "B is null", json!(false), "its key: `Big.k is null`"),
        (step, "m.B.v", json!(4), "write m.`Big.v` or m.`Small.v`"),
        (
            step,
            "m.B is null",
            json!(false),
            "its key: m.`Big.k` is null",
        ),
    ] {
        let program = format!("{open}{stream}    .emit(x: {read})\n");
        let last = results(&program, events).pop().unwrap();
        assert_eq!(last["x"], value, "{program}");
        let said = said_of(&program);
        assert_eq!(said.matches("[W055]").count(), 1, "{program}\n{said}");
        let hint = format!("{write}{declare}");
        assert!(said.contains(reads) && said.contains(&hint), "{said}");
        for joined in &passed_on {
            let program = format!("{joined}{stream}    .emit(x: {read})\n");
            check_reads(&program, events, &value);
        }
    }
    // A field that each source gives, whose name has a dot. A step reads it in
    // one name alone.
    let events: Events<'_> = &[
        ("B", r#""k": 1, "v": 9, "B.v": 4"#),
        ("B", r#""k": 1, "v": 7"#),
        ("C", r#""k": 1"#),
    ];
    let given = open.replace("8)\n", "8)\n    .emit(k: k, v: v, `B.v`: `B.v`)\n");
    for (stream, read) in [
        (below, "B.v"),
        (below, "`B.v`"),
        (below, "J.`B.v`"),
        (step, "m.`B.v`"),
    ] {
        let program = format!("{given}{stream}    .emit(x: {read})\n");
        check_reads(&program, events, &json!(4));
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
            format!("{of_it}    .select(v: B.v * 2)\n    .emit(x: @)\n"),
            ("B.v", "5:5", ["`B.v` has no value here", "hint: write `v`"]),
            ("v", json!(18.0)),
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
                "`m.A.timestamp` has no value here: the time of an event is no field of it",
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
    // The first of its calls is shown.
    let twice = called("total()", "low").replace(
        "    .emit(y: total())\n",
        "    .where(total() > 1)\n    .emit(y: total())\n",
    );
    check_refused(
        &twice,
        "6:5",
        NAMES,
        &["  12:5: the function is called here"],
    );
}

/// A body reads the constants of the program and the names its statements
/// give, beside the fields. What it returns and emits is read as well.
#[test]
fn a_body_reads_constants_and_its_own_names() {
    let streams = format!("{LOW_HIGH}stream S = {OF_STREAMS}");
    for (body, value) in [
        ("    for i in [1, 2]:\n        if Low.low > i:\n            return i\n", 1),
        (
            "    for i in [1, 2]:\n        let y = i + 1\n        if y > 1:\n            return y\n",
            2,
        ),
        ("    if Low.low > 1:\n        let y = 4\n        return y\n", 4),
        // What an earlier pass of the loop gave.
        (
            "    for i in [1, 2]:\n        if i > 1:\n            return prev\n        prev := i\n",
            1,
        ),
        (
            "    for i in [1, 2, 3]:\n        if i > 2:\n            return one + two\n        \
             elif i > 1:\n            two := 3\n        else:\n            one := 2\n",
            5,
        ),
        (
            "    for i in [1, 2]:\n        if i > 1:\n            return last\n        \
             let n = 0\n        while n < 3:\n            n := n + 1\n            last := n\n",
            3,
        ),
        // The field, before the body gives the name a value.
        (
            "    let y = low\n    let low = 1\n    if y > low:\n        return to_int(y)\n",
            5,
        ),
    ] {
        let program = format!("fn f() -> int:\n{body}    return 0\n{streams}    .emit(x: f())\n");
        check_reads(&program, EVENTS, &json!(value));
    }
    let types = format!("stream S = {OF_TYPES}");
    check(vec![
        row(
            format!(
                "fn f():\n    let y = @\n    let hgh = 1\n    return y\n{streams}    .emit(x: f())\n"
            ),
            (
                "hgh",
                "2:5",
                ["`hgh` has no value here", "hint: did you mean `high`?"],
            ),
            ("high", json!(9.0)),
        ),
        row(
            format!("let limit = @\nfn f():\n    return limit\n{streams}    .emit(x: f())\n"),
            (
                "len([1, 2, 3])",
                "1:1",
                [
                    "`limit` has no value where it is read: it is computed by `len([1, 2, 3])`",
                    "3:5: `limit` is read here",
                ],
            ),
            ("1 + 2", json!(3)),
        ),
        row(
            format!("@ limit = 3\nfn f():\n    return limit\n{streams}    .emit(x: f())\n"),
            (
                "var",
                "3:5",
                [
                    "`limit` has no value here",
                    "a function reads no `var`, whose value changes, and keeps nothing",
                ],
            ),
            ("let", json!(3)),
        ),
        row(
            format!("fn f():\n    return @\n{types}    .emit(x: f())\n"),
            (
                "B",
                "2:5",
                [
                    "`B` has no value here: alone",
                    "read one of its fields: `B.k`",
                ],
            ),
            ("B.k", json!("a")),
        ),
    ]);
    let emitted = format!("fn g():\n    emit Out(x: B)\n{types}    .process(g())\n");
    check_refused(&emitted, "2:5", NAMES, &["`B` has no value here", "`B.k`"]);
    // What it reads twice is said once.
    let twice = format!("fn f():\n    return Hgh.high == Hgh.high\n{streams}    .emit(x: f())\n");
    check_refused(&twice, "2:5", NAMES, &["did you mean `High.high`?"]);
}

/// Of the events that a function is called for, one may hold the name: then
/// the least is said that is said of one. What the event of a step holds is
/// not looked at, in a sequence or in a named pattern, and nothing is where
/// no match of a join is among them.
#[test]
fn a_function_is_read_for_each_event_it_is_called_for() {
    let misspelt = "fn f() -> bool:\n    return Ordr.k is null\n";
    let joined = format!("{LOW_HIGH}stream J = {OF_STREAMS}    .where(f())\n    .emit(k: k)\n");
    let of_the_outside = "stream K = join(Order, Paid)\n    .on(Order.k == Paid.k)\n    \
                          .window(1m)\n    .where(f())\n    .emit(k: Order.k)\n";
    let last = "stream S = J\n    .emit(x: k)\n";
    for (calls, code, called) in [
        (joined.clone(), "error[E055]", "10:5"),
        (format!("{joined}{of_the_outside}"), "warning[W055]", "15:5"),
        (format!("{of_the_outside}{joined}"), "warning[W055]", "6:5"),
    ] {
        let said = said_of(&format!("{misspelt}{calls}{last}"));
        assert_eq!(said.matches("55]").count(), 1, "{calls}\n{said}");
        assert!(said.contains(code), "{calls}\n{said}");
        let called = format!("{called}: the function is called here");
        assert!(said.contains(&called), "{calls}\n{said}");
    }
    for elsewhere in [
        "stream R = D where f() as m -> C as c\n    .within(1m)\n    .emit(k: m.k)\n",
        "pattern P = D where f() as m -> C as c\n",
    ] {
        check_reads(
            &format!("{misspelt}{joined}{elsewhere}{last}"),
            EVENTS,
            &json!("a"),
        );
    }
    let of_no_match = "fn f():\n    return v\nstream Low = A\n    .emit(k: k, low: v)\n\
                       stream S = Low\n    .emit(x: f())\n";
    assert_eq!(said_of(of_no_match), "");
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
    // The aggregate gives the key: what reads it is not refused too.
    let read = below("", "B.k").replace(".emit(x: v)", ".emit(x: k)");
    check_refused(&read, "5:5", "E092", &["`B.k` names a source"]);
    assert!(!refused(&read).contains(NAMES), "{read}");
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
    // Where the sources give their names.
    let by = |select: &str, key: &str| {
        format!(
            "{LOW_HIGH}stream J = {OF_STREAMS}{select}stream S = J\n    .partition_by({key})\n    \
             .window(1)\n    .aggregate(n: count())\n    .emit(x: n)\n"
        )
    };
    for (key, code, says, select, name) in [
        (
            "Low.timestamp",
            "E092",
            "`.select(at: Low.timestamp, ...)`, then `.partition_by(at)`",
            "at: Low.timestamp",
            "at",
        ),
        (
            "Hgh.high",
            "E092",
            "`.select(high: High.high, ...)`, then `.partition_by(high)`",
            "high: High.high",
            "high",
        ),
        (
            "C.low",
            NAMES,
            "is read by the name of its source, `Low` or `High`: `Low.low`",
            "low: Low.low",
            "low",
        ),
        (
            "High.low",
            NAMES,
            "hint: give it in the last operator of `High`: `low: low`",
            "low: Low.low",
            "low",
        ),
    ] {
        let program = by("", key);
        check_refused(&program, "9:5", code, &[says]);
        assert_eq!(refused(&program).matches("error[").count(), 1, "{program}");
        let select = format!("    .select({select})\n");
        check_reads(&by(&select, name), EVENTS, &json!(1));
    }
    // An alias of the pattern comes before a source of the match it takes.
    let alias = format!(
        "{LOW_HIGH}stream J = {OF_STREAMS}stream S = J as Low -> C as c\n    \
         .partition_by(Low.k)\n    .within(1m)\n    .emit(x: Low.high)\n"
    );
    check_reads(&alias, EVENTS, &json!(9.0));
    // The stream's own name is no source: the engine says what a key is.
    let own = refused(&by("", "J.k"));
    assert!(own.contains(".partition_by(J.k) names 'J'"), "{own}");
}

/// A key is the name of one field: what is further down is given a name first,
/// in what a step takes or in the stream, and that name is the key.
#[test]
fn a_key_is_the_name_of_one_field() {
    let events = WITH_AN_OBJECT;
    let taken = |given: &str, key: &str| {
        format!(
            "stream P = A as a -> B as b\n    .within(1m)\n{given}\
             stream N = C\n    .select(name: name)\n\
             stream S = P as p -> N as n\n    .within(1m)\n    .partition_by({key})\n    \
             .emit(x: n.name)\n"
        )
    };
    let says = [
        "`.partition_by()` takes the name of one field, and `p.a_who.name` reads `name` in `p.a_who`",
        "hint: give it a name in what the step `p` takes, `.select(name: a_who.name)`, then \
         `.partition_by(name)`",
    ];
    check_refused(&taken("", "p.a_who.name"), "7:5", "E092", &says);
    let named = taken("    .select(name: a_who.name)\n", "name");
    check_reads(&named, events, &json!("ann"));
    let counted = |given: &str, key: &str| {
        format!(
            "stream S = A as e\n{given}    .partition_by({key})\n    .window(1)\n    \
             .aggregate(x: last(k))\n    .emit(x: x)\n"
        )
    };
    let says = [
        "and `e.who.at.city` reads `city` in `e.who.at`",
        "hint: give it a name first, `.select(city: ...)`, then `.partition_by(city)`",
    ];
    check_refused(&counted("", "e.who.at.city"), "2:5", "E092", &says);
    let named = counted("    .select(city: e.who.at.city, k: k)\n", "city");
    check_reads(&named, events, &json!("a"));
}

/// The key that `.on()` gives a source is read on the events of that source.
#[test]
fn a_key_of_a_join_is_a_name_of_its_source() {
    let on = |low: &str, high: &str| {
        format!(
            "{LOW_HIGH}stream S = join(Low, High)\n    .on({low} == {high})\n    .window(1m)\n    \
             .emit(x: low)\n"
        )
    };
    let again = format!(
        "{LOW_HIGH}stream J = {OF_STREAMS}stream E = D\n    .emit(k: k, e: v)\n\
         stream S = join(J, E)\n    .on(@ == E.k)\n    .window(1m)\n    .emit(x: low)\n"
    );
    check(vec![
        row(
            on("Low.k", "@"),
            (
                "High.w",
                "6:5",
                [
                    "the `.on()` takes the events by their `w`, and the results of `High` hold `k` \
                     and `high`, and nothing else: it takes none",
                    "hint: give it in the last operator of `High`: `w: w`",
                ],
            ),
            ("High.k", json!(5.0)),
        ),
        // By the other name of a source, and one name of a match it joins.
        row(
            on("@", "High.k"),
            (
                "A.v",
                "6:5",
                ["by their `v`, and the results of `Low` hold `k` and `low`", "`v: v`"],
            ),
            ("A.k", json!(5.0)),
        ),
        row(
            again,
            (
                "J.`High.low`",
                "11:5",
                ["`High.low` has no value here: the results of `High`", "`low: low`"],
            ),
            ("J.`High.k`", json!(5.0)),
        ),
    ]);
    // The time of an event is a key there.
    let said = said_of(&on("Low.timestamp", "High.timestamp"));
    assert_eq!(said, "");
}

/// A source that is a stream and a declared event gives what either has: a key
/// that is in one of them is right, and one in neither is said, with the names
/// of both.
#[test]
fn a_key_of_a_stream_named_as_an_event_is_looked_for_in_both() {
    let types = "event A:\n    k: str\n    v: float\nevent C:\n    k: str\n    v: float\n\
                 event Hot:\n    k: str\n    size: int\n";
    let on = |made: &str, key: &str| {
        format!(
            "{types}stream Hot = A\n    {made}\nstream S = join(Hot, C)\n    \
             .on(Hot.{key} == C.k)\n    .window(1m)\n    .emit(x: C.v)\n"
        )
    };
    let select = ".select(who: k, high: v)";
    let filter = ".where(v > 1)";
    let own: Events<'_> = &[("Hot", r#""k": "a", "size": 2"#), EVENTS[3]];
    for (made, key, events) in [
        (select, "who", EVENTS),
        (select, "k", own),
        (filter, "k", EVENTS),
    ] {
        check_reads(&on(made, key), events, &json!(1.0));
        assert_eq!(said_of(&on(made, key)), "", "{made} {key}");
    }
    // One that no event can have is refused, and said once.
    let none = "stream F = A\n    .select(who: k)\nstream S = join(F, C)\n    \
                .on(F.zz == C.k)\n    .window(1m)\n    .emit(x: C.v)\n";
    assert_eq!(said_of(none).matches("zz").count(), 3, "{}", said_of(none));
    // What has a value of one of them says nothing, equal or not.
    assert_eq!(said_of(&on(filter, "v")), "");
    assert_eq!(said_of(&on(filter, "size")), "");
    for (made, names) in [(select, "k, size, who, high"), (filter, "k, v, size")] {
        let program = on(made, "sizes");
        let says = [
            "unknown field 'sizes' in .on()",
            &format!("hint: available fields of 'Hot': {names}; did you mean 'size'?"),
        ];
        check_warned(&program, "13:5", "W035", &says);
        assert_eq!(results(&program, EVENTS), Vec::<Value>::new());
    }
}

/// An event of the outside carries what it carries: a name of no source may be
/// an object of one, and is read. It is warned about where it is near the name
/// of a source and written as one, with a capital or without, and where the
/// program gives it to an event that is not joined; not where a type declares
/// it. So is the name of a source read as a number.
#[test]
fn a_name_that_a_source_of_the_outside_may_carry_is_accepted() {
    let events: Events<'_> = &[
        (
            "Order",
            r#""k": 1, "v": 8, "paid": 3, "Ordr": {"v": 7}, "order": {"v": 6}, "Late": {"v": 5}"#,
        ),
        ("paid", r#""k": 1, "w": 2"#),
    ];
    let joined = "join(Order, paid)\n    .on(Order.k == paid.k)\n    .window(1m)\n";
    let types = "event Order:\n    k: int\n    v: int\nevent paid:\n    k: int\n    w: int\n";
    let declared = types.replace("v: int\n", "v: int\n    paid: int\n    Ordr: {str: int}\n");
    let late = format!("{declared}event Late:\n    k: int\n");
    let ordr = [
        "reads the field `Ordr` of the events: no source of the join is named `Ordr`",
        "hint: write `Order.v`, or declare the field `Ordr` in the `event` that carries it",
    ];
    let of_a_source = [
        "reads the field `Late` of the events: no source of the join is named `Late`",
        "hint: a field is read by the name of its source, `Order` or `paid`, or declare the \
         field `Late` in the `event` that carries it",
    ];
    let paid = [
        "`paid` reads the field `paid` of the events, and not the source `paid`",
        "hint: read one of its fields: `paid.k`, or declare the field `paid` in the `event` that \
         carries it",
    ];
    let nothing = ["", ""];
    for (before, read, value, says) in [
        ("", "Ordr.v", 7, ordr),
        (types, "Ordr.v", 7, ordr),
        (&declared, "Ordr.v", 7, nothing),
        ("", "order.v", 6, nothing),
        (types, "order.v", 6, nothing),
        ("", "Late.v", 5, nothing),
        (types, "Late.v", 5, nothing),
        ("stream Late = paid\n", "Late.v", 5, of_a_source),
        (&late, "Late.v", 5, of_a_source),
        ("", "paid + 1", 4, paid),
        (&declared, "paid + 1", 4, nothing),
        (&declared, "paid", 3, nothing),
    ] {
        for program in [
            format!("{before}stream S = {joined}    .emit(x: {read})\n"),
            format!("{before}stream J = {joined}stream S = J\n    .emit(x: {read})\n"),
            format!("fn f():\n    return {read}\n{before}stream S = {joined}    .emit(x: f())\n"),
        ] {
            let gives = [json!({ "x": value })];
            assert_eq!(results(&program, events), gives, "{program}");
            let said = said_of(&program);
            let times = usize::from(says != nothing);
            assert_eq!(said.matches("[W055]").count(), times, "{program}\n{said}");
            assert!(says.iter().all(|says| said.contains(says)), "{said}");
        }
    }
    // Through a name of the match, and in one name, which no type declares.
    for (read, hint) in [
        ("J.Ordr.v", "hint: write J.`Order.v`, or declare the field"),
        ("`Ordr.v`", "hint: write `Order.v`"),
    ] {
        let program = format!("stream J = {joined}stream S = J\n    .emit(x: {read})\n");
        let said = said_of(&program);
        assert!(said.contains("[W055]") && said.contains(hint), "{said}");
        assert_eq!(said.contains("declare"), hint.contains("declare"), "{said}");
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
            ("b_v", json!(9.0)),
            ("collect(b.v)", json!([7.0, 9.0])),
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
            // By the alias of the source, but for the list of one field.
            if read != "collect(b.v)" {
                let read = read.replace('b', "m.b");
                let program =
                    format!("{before}stream J = {joined}stream S = J as m\n    .emit(x: {read})\n");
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
    // The same through a `merge()` that reads the match.
    let merged = format!(
        "{found}stream M = merge(Q, C)\nstream S = join(M, D)\n    .on(M.a_k == D.k)\n    \
         .window(1m)\n    .emit(x: @)\n"
    );
    for (read, value) in [("count(b)", json!(2)), ("first(b).v", json!(7.0))] {
        check_reads(&merged.replace('@', read), &later, &value);
    }
    // The events of a step hold what their stream gives, and nothing else.
    let of_streams = format!(
        "{LOW_HIGH}stream Q = Low as a -> all High as b -> C as c\n    .within(1m)\n    \
         .longest()\n    .where(len(collect(b)) > 0)\n{gives_its_names}stream S = join(Q, E)\n    \
         .on(Q.a_k == E.k)\n    .window(1m)\n    .emit(x: @)\n"
    );
    for (read, value) in [
        ("b.high", json!(9.0)),
        ("b_high", json!(9.0)),
        ("b.LEN", json!(2)),
        ("count(b)", json!(2)),
    ] {
        check_reads(&of_streams.replace('@', read), &later, &value);
    }
    // An `.aggregate()` goes over the matches.
    let over = format!(
        "{found}{gives_its_names}stream J = join(Q, E)\n    .on(Q.a_k == E.k)\n    .window(1m)\n\
         stream S = J\n    .window(1)\n    .aggregate(n: @)\n    .emit(x: n)\n"
    );
    check(vec![
        row(
            of_streams,
            (
                "b.low",
                "14:5",
                [
                    "`b.low` has no value here: the results of `High` hold `k` and `high`",
                    "hint: give it in the last operator of `High`: `low: low`",
                ],
            ),
            ("a.low", json!(5.0)),
        ),
        row(
            over,
            (
                "count(b)",
                "12:5",
                [
                    "`b` has no value here: alone, it stands for an event",
                    "in an `.aggregate()`, `count` is over the matches: write `sum(count(b))`",
                ],
            ),
            ("sum(count(b))", json!(2.0)),
        ),
    ]);
    // A step that took the match of a join: what it gives has a name with a
    // dot, which is one name.
    let taken = format!(
        "{LOW_HIGH}stream J = {OF_STREAMS}stream Q = J as a -> J as b\n    .within(1m)\n\
         stream E = D\n    .emit(k: k, e: v)\nstream S = join(Q, E)\n    .on(Q.a_k == E.k)\n    \
         .window(1m)\n"
    );
    for read in [
        "`a_High.high`",
        "Q.`a_High.high`",
        "a_High.high",
        "a.`High.high`",
    ] {
        let program = format!("{taken}    .emit(x: {read})\n");
        check_reads(&program, EVENTS, &json!(7.0));
    }
    let said = said_of(&format!(
        "{taken}    .alert(message: \"{{a_High.high}}\")\n"
    ));
    assert!(!said.contains("error["), "{said}");
}

/// An event of the outside may hold an object under the name of a source: one
/// that a `merge()` reads beside the matches of the join, itself or in a match
/// of another join, and what a join or a sequence takes of that merge. Nothing
/// is refused there. `check` warns where each type is declared, and none with
/// it.
#[test]
fn an_event_that_is_no_match_may_hold_the_name_of_a_source() {
    let events: Events<'_> = &[
        ("A", r#""k": 1, "v": 5"#),
        ("B", r#""k": 1, "v": 9"#),
        ("Alert", r#""k": 1, "B": {"v": 7}"#),
        ("Login", r#""k": 1"#),
        ("Ticket", r#""k": 1"#),
        ("Ticket", r#""k": 1"#),
    ];
    let types = "event A:\n    k: int\n    v: int\nevent B:\n    k: int\n    v: int\n\
                 event Login:\n    k: int\nevent Ticket:\n    k: int\nevent Alert:\n    k: int\n";
    let declared = format!("{types}    B: map\n");
    let on_k =
        |a: &str, b: &str| format!("join({a}, {b})\n    .on({a}.k == {b}.k)\n    .window(1m)\n");
    let joined = format!("stream J = {OF_TYPES}");
    let risky = format!("{joined}stream Risky = {}", on_k("Alert", "Login"));
    let gives = format!("{joined}stream Low = Alert\n    .emit(k: k, B: B)\n");
    let again = format!("stream N = {}", on_k("M", "Ticket"));
    let step = "stream S = N as m -> N as n\n    .within(1m)\n";
    let sequence = "stream S = N as s -> Ticket as t\n    .within(1m)\n";
    let below_it = sequence.replace("stream S", "stream Q") + "stream S = Q\n";
    let below = "stream S = N\n";
    for (merged, is_given) in [
        (format!("{joined}stream N = merge(J, Alert)\n"), false),
        (format!("{risky}stream N = merge(J, Risky)\n"), false),
        (format!("{gives}stream N = merge(J, Low)\n"), true),
        (
            format!("{joined}stream M = merge(J, Alert)\n{again}"),
            false,
        ),
        (format!("{risky}stream M = merge(J, Risky)\n{again}"), false),
    ] {
        for (read, value) in [
            ("@.v", json!(7)),
            ("@[\"v\"]", json!(7)),
            ("@ is null", json!(false)),
            ("@", json!({ "v": 7 })),
        ] {
            let of = |name: &str| read.replace('@', name);
            let function = format!("fn f():\n    return {}\n", of("B"));
            // The matches of `J` hold `B.v`.
            let is_of_a_source = read == "@.v";
            for (before, stream, read, is_held) in [
                ("", below, of("B"), is_of_a_source),
                (&function, below, "f()".to_string(), is_of_a_source),
                ("", below, of("N.B"), false),
                ("", step, of("n.B"), false),
                ("", step, of("first(n).B"), false),
                ("", sequence, of("s.B"), false),
                ("", &below_it, of("s.B"), false),
                ("", &below_it, of("first(s).B"), false),
            ] {
                let program = format!("{before}{merged}{stream}    .emit(x: {read})\n");
                check_reads(&program, events, &value);
                let times = usize::from(!is_given && !is_held);
                for (types, times) in [(&*declared, 0), (types, times)] {
                    let program = format!("{types}{program}");
                    let said = said_of(&program);
                    assert!(!said.contains("error["), "{program}\n{said}");
                    assert_eq!(said.matches("[W055]").count(), times, "{program}\n{said}");
                }
            }
        }
    }
    // The warning gives both ways out.
    let merged = format!("{types}{joined}stream N = merge(J, Alert)\n");
    for (stream, read, says) in [
        (
            step,
            "n.B.v",
            "`n.B.v` reads the field `B` of the events: the match gives that of `B` under one \
             name, `B.v`\n  hint: write n.`B.v`, or declare the field `B` in the `event` that \
             carries it",
        ),
        (
            below,
            "B is null",
            "`B` reads the field `B` of the events, and not the source `B`\n  hint: test its \
             key: `B.k is null`, or declare the field `B` in the `event` that carries it",
        ),
    ] {
        let said = said_of(&format!("{merged}{stream}    .emit(x: {read})\n"));
        assert!(said.contains(says), "{said}");
    }
    // None holds it where each gives its names, nor where the match drops it
    // for the fields that another of its sources gives under that name.
    let closed = format!("{LOW_HIGH}stream J = {OF_STREAMS}stream Last = D\n    .emit(k: k)\n");
    for (program, place, of) in [
        (format!("{closed}stream N = merge(J, Last)\n"), "12", "High"),
        (
            format!(
                "{closed}stream M = merge(J, Last)\nstream N = {}",
                on_k("M", "Last")
            ),
            "15",
            "High",
        ),
        (
            format!("{joined}stream Last = D\n    .emit(k: k)\nstream N = merge(J, Last)\n"),
            "8",
            "B",
        ),
        (
            format!("{joined}stream N = {}", on_k("J", "Alert")),
            "8",
            "B",
        ),
    ] {
        for (stream, line, read) in [
            (below, 0, "@ is null"),
            (below, 0, "@[\"k\"]"),
            (below, 0, "[@]"),
            (below, 0, "N.@"),
            (below, 0, "N.@.k"),
            (step, 1, "n.@"),
            (step, 1, "n.@.k"),
        ] {
            let program = format!("{program}{stream}    .emit(x: {})\n", read.replace('@', of));
            let place = format!("{}:5", place.parse::<usize>().unwrap() + line);
            check_refused(&program, &place, NAMES, &["has no value here: "]);
        }
    }
}

/// A name that looks like a source's, and that something else gives: a source
/// in one name, another match, or an event that is read beside the matches.
#[test]
fn a_name_that_another_event_gives_is_read() {
    let mut later = EVENTS.to_vec();
    later.push(("C", r#""k": "a", "v": 2.0"#));
    let joined = format!("{LOW_HIGH}stream J = {OF_STREAMS}");
    let last = "stream Last = D\n    .emit(k: k, last: v)\n";
    let step = "stream S = N as m -> C as t\n    .within(1m)\n";
    let below = "stream S = N\n";
    // `Low.n`, which a stream gives in one name.
    let flat = format!(
        "{joined}stream Flat = D\n    .emit(k: k, `Low.n`: v)\nstream N = merge(J, Flat)\n"
    );
    for (stream, value) in [
        ("stream S = N\n    .emit(x: `Low.n`)\n", json!(1.0)),
        ("stream S = N\n    .emit(x: Low.n)\n", json!(1.0)),
        ("stream S = N\n    .emit(x: N.`Low.n`)\n", json!(1.0)),
        (
            "stream S = N as m -> C as t\n    .within(1m)\n    .emit(x: m.`Low.n`)\n",
            json!(1.0),
        ),
        (
            "stream S = join(N, C)\n    .on(N.k == C.k)\n    .window(1m)\n    .emit(x: N.`Low.n`)\n",
            json!(1.0),
        ),
        (
            "stream S = join(N, C)\n    .on(N.k == C.k)\n    .window(1m)\n    .emit(x: Low.n)\n",
            json!(1.0),
        ),
        (
            "stream S = N\n    .alert(message: \"{Low.n}\")\n    .emit(x: k)\n",
            json!("a"),
        ),
        (
            "stream S = N\n    .partition_by(`Low.n`)\n    .window(1)\n    .aggregate(n: count())\n    \
             .emit(x: n)\n",
            json!(1),
        ),
    ] {
        check_reads(&format!("{flat}{stream}"), &later, &value);
    }
    // `Zz.v`, and a plain value under the name of a source.
    let named = joined.replace(".select(k, high: v)", ".emit(k: k, `Zz.v`: v, Low: v)");
    let named = format!("{named}stream N = J\n");
    // Two joins, of which one alone has the source `Last`.
    let two = format!(
        "{joined}{last}stream K = join(Low, Last)\n    .on(Low.k == Last.k)\n    .window(1m)\n\
         stream N = merge(J, K)\n"
    );
    for (program, stream, read, value) in [
        (&named, below, "`Zz.v`", json!(9.0)),
        (&named, below, "Zz.v", json!(9.0)),
        (&named, below, "N.`Zz.v`", json!(9.0)),
        (&named, step, "m.`Zz.v`", json!(9.0)),
        (&named, below, "Low", json!(9.0)),
        (&named, below, "N.Low", json!(9.0)),
        (&named, step, "m.Low", json!(9.0)),
        (&two, below, "Low.low", json!(5.0)),
        (&two, below, "Last.last", json!(1.0)),
        (&two, step, "m.`Last.last`", json!(1.0)),
    ] {
        check_reads(
            &format!("{program}{stream}    .emit(x: {read})\n"),
            &later,
            &value,
        );
    }
    let missed = format!("{two}stream S = N\n    .emit(x: @)\n");
    check(vec![row(
        missed,
        (
            "Hih.high",
            "15:5",
            [
                "`Hih.high` has no value here: `Hih` is no source of the join",
                "did you mean `High.high`?",
            ],
        ),
        ("Last.last", json!(1.0)),
    )]);
    // In one name, a field of an event of the outside, under the name of a
    // source, and one that a source gives, near the name of another.
    let mut carried = later.clone();
    carried.push(("D", r#""k": "a", "v": 2.0, "Low.zz": 4.0"#));
    let one_name = format!(
        "{joined}stream N = merge(J, D)\nstream S = join(N, C)\n    .on(N.k == C.k)\n    \
         .window(1m)\n    .emit(x: `Low.zz`)\n"
    );
    check_reads(&one_name, &carried, &json!(4.0));
    let near = "stream P = A\n    .emit(k: k, `Hgh.v`: v)\nstream High = B\nstream S = join(P, High)\n    \
                .on(P.k == High.k)\n    .window(1m)\n    .emit(x: `Hgh.v`)\n";
    check_reads(near, &later, &json!(5.0));
    // An event that is no match may hold any name.
    let beside = format!("{joined}stream N = merge(J, D)\n");
    for (stream, read) in [(below, "Hgh.high"), (step, "m.Hgh.high")] {
        let program = format!("{beside}{stream}    .emit(x: {read})\n");
        assert_eq!(said_of(&program), "", "{program}");
    }
}

/// An object that a source gives is read in a step as the match holds it: by
/// its own name, or in one name under that of the source.
#[test]
fn a_step_reads_an_object_of_a_source() {
    let events: Events<'_> = &[
        (
            "A",
            r#""k": "a", "v": 5.0, "who": {"name": "ann", "at": {"k": 7}}"#,
        ),
        ("B", r#""k": "a", "v": 7.0"#),
        ("C", r#""k": "a", "v": 2.0"#),
    ];
    let program = |gives: &str, read: &str| {
        let sources = LOW_HIGH.replace("low: v", &format!("low: v{gives}"));
        format!(
            "{sources}stream J = {OF_STREAMS}stream S = J as m -> C as t\n    .within(1m)\n    \
             .emit(x: {read})\n"
        )
    };
    let given = ", who: who";
    for read in ["m.who.name", "m.`Low.who`.name"] {
        check_reads(&program(given, read), events, &json!("ann"));
    }
    for (gives, read, says) in [
        (
            "",
            "m.who.name",
            [
                "`m.who.name` has no value here: `who` is no source of the join",
                "a field is read by the name of its source, `Low` or `High`",
            ],
        ),
        (
            "",
            "m.`Low.who`.name",
            [
                "m.`Low.who` has no value here: the results of `Low` hold `k` and `low`",
                "give it in the last operator of `Low`: `who: who`",
            ],
        ),
        (
            given,
            "m.Low.who.name",
            [
                "`m.Low.who` has no value here: the match gives it under one name, `Low.who`",
                "write m.`Low.who`",
            ],
        ),
    ] {
        check_refused(&program(gives, read), "10:5", NAMES, &says);
    }
    // An entry that has a name of its own then, which none of the source has.
    let on_it = |gives: &str, read: &str| {
        let sources = LOW_HIGH.replace("low: v", &format!("low: v{gives}"));
        format!("{sources}stream S = {OF_STREAMS}    .emit(x: {read})\n")
    };
    let taken = ", name: v, who_name: v";
    for (program, given, read, give, write, value) in [
        (
            &program as &dyn Fn(&str, &str) -> String,
            "",
            "m.`Low.who.name`",
            ", name: who.name",
            "m.`Low.name`",
            json!("ann"),
        ),
        (
            &program,
            "",
            "m.`Low.who.at.k`",
            ", at_k: who.at.k",
            "m.`Low.at_k`",
            json!(7),
        ),
        (
            &program,
            taken,
            "m.`Low.who.name`",
            ", who_name2: who.name",
            "m.`Low.who_name2`",
            json!("ann"),
        ),
        (
            &on_it,
            "",
            "Low.`who.name`",
            ", name: who.name",
            "Low.name",
            json!("ann"),
        ),
        (
            &on_it,
            taken,
            "Low.`who.name`",
            ", who_name2: who.name",
            "Low.who_name2",
            json!("ann"),
        ),
    ] {
        let said = said_of(&program(given, read));
        let hint = format!(
            "give it in the last operator of `Low`: `{}`, and write {}",
            &give[2..],
            if write.contains('`') {
                write.to_string()
            } else {
                format!("`{write}`")
            }
        );
        assert!(said.contains(&hint), "{hint}\n{said}");
        let program = program(&format!("{given}{give}"), write);
        check_reads(&program, events, &value);
    }
    // One that has a name already.
    let named = program(", n: who.name", "m.`Low.who.name`");
    let said = said_of(&named);
    assert!(said.contains("hint: write m.`Low.n`"), "{named}\n{said}");
    let named = named.replace("m.`Low.who.name`", "m.`Low.n`");
    check_reads(&named, events, &json!("ann"));
}

/// An event of the outside that holds an object, one of each type after it, and
/// what its entries are.
const WITH_AN_OBJECT: Events<'_> = &[
    (
        "A",
        r#""k": "a", "v": 5.0, "who": {"name": "ann", "at": {"city": "rome"}}"#,
    ),
    ("B", r#""k": "a", "v": 7.0"#),
    ("C", r#""k": "a", "v": 1.0, "name": "ann""#),
    ("D", r#""k": "a", "v": 2.0"#),
];

/// A match holds an object of a step as it holds its other fields, under the
/// step's alias: its entries are read after a dot, however many matches,
/// merges and joins are between, as they are of the event.
#[test]
fn an_object_of_a_step_is_read_through_the_match() {
    let events = WITH_AN_OBJECT;
    let ann = json!("ann");
    let pair = "stream P = A as a -> B as b\n    .within(1m)\n";
    let takes = |by: &str| format!("{pair}stream S = P as p -> C as c\n    .within(1m)\n{by}");
    for (read, value) in [
        ("p.a_who.name", "ann"),
        ("first(p).a_who.name", "ann"),
        ("p.a_who[\"name\"]", "ann"),
        ("p?.a_who?.name", "ann"),
        ("S.p_a_who.name", "ann"),
        ("p.a_who.at.city", "rome"),
    ] {
        check_reads(
            &takes(&format!("    .emit(x: {read})\n")),
            events,
            &json!(value),
        );
    }
    for by in [
        "    .where(p.a_who.name == \"ann\")\n    .emit(x: c.name)\n",
        "    .select(n: p.a_who.name)\n    .emit(x: n)\n",
        "    .window(1)\n    .aggregate(n: last(p.a_who.name))\n    .emit(x: n)\n",
    ] {
        check_reads(&takes(by), events, &ann);
    }
    let judged = takes("    .emit(x: c.name)\n");
    let judged = judged.replace("C as c", "C where name == p.a_who.name as c");
    check_reads(&judged, events, &ann);
    // In a topic.
    let bus = "connector Bus = nats(url: \"nats://h\")\n";
    let sent = takes("    .to(Bus, topic: \"at.\" + p.a_who.name)\n");
    let (emits, _) = given(&format!("{bus}{sent}"), events);
    let topic = |emit: &Emit| emit.sink.as_ref()?.topic.clone();
    assert_eq!(emits.iter().find_map(topic).as_deref(), Some("at.ann"));
    // Two matches further, and by the name of the stream that makes the last.
    let two = takes("").replace("stream S", "stream Q");
    for (after, read) in [
        ("Q as q -> D as d\n    .within(1m)\n", "q.p_a_who.name"),
        (
            "Q as q -> D as d\n    .within(1m)\n",
            "first(q).p_a_who.name",
        ),
        ("Q as q -> D as d\n    .within(1m)\n", "S.q_p_a_who.name"),
        ("Q\n", "Q.p_a_who.name"),
    ] {
        let program = format!("{two}stream S = {after}    .emit(x: {read})\n");
        check_reads(&program, events, &ann);
    }
    // Over a merge, whatever its other branch gives, and a join of the matches.
    let others = "stream P2 = E as a -> B as b\n    .within(1m)\nstream F = E\n    .select(q: 1)\n\
                  stream M1 = merge(P, E)\n";
    let both = [
        "merge(P, E)",
        "merge(P, P2)",
        "merge(P, F)",
        "merge(M1, F)",
        "M1\n    .where(true)",
    ];
    let joined = "join(P, C)\n    .on(P.a_k == C.k)\n    .window(1m)\n    .emit(x: P.a_who.name)\n";
    let mut programs = vec![format!("{pair}stream S = {joined}")];
    for both in both {
        for after in [
            "M as m -> C as c\n    .within(1m)\n    .emit(x: m.a_who.name)\n",
            "M\n    .emit(x: M.a_who.name)\n",
            &joined.replace('P', "M"),
        ] {
            programs.push(format!(
                "{pair}{others}stream M = {both}\nstream S = {after}"
            ));
        }
    }
    for program in programs {
        check_reads(&program, events, &ann);
    }
}

/// The match of a join gives a field of a source one name, `A.v`, which has no
/// other through a step that takes it; an object has its own name there too.
#[test]
fn a_field_of_a_joined_source_has_one_name_in_a_step() {
    let events = WITH_AN_OBJECT;
    let of = |read: &str| {
        format!(
            "stream J = {OF_TYPES}stream S = J as j -> C as c\n    .within(1m)\n    \
             .emit(x: {read})\n"
        )
    };
    for read in [
        "S.j_who.name",
        "S.`j_A.who`.name",
        "j.who.name",
        "j.`A.who`.name",
    ] {
        check_reads(&of(read), events, &json!("ann"));
    }
    for (read, name, write, value) in [
        ("S.j_A.v", "j_A.v", "S.`j_A.v`", json!(5.0)),
        ("j.A.v", "A.v", "j.`A.v`", json!(5.0)),
        ("first(j).A.v", "A.v", "first(j).`A.v`", json!(5.0)),
        (
            "j.A.who.name",
            "A.who",
            "j.`A.who`",
            json!({"name": "ann", "at": {"city": "rome"}}),
        ),
    ] {
        let why = format!("the match gives it under one name, `{name}`");
        let says = [why.as_str(), &format!("hint: write {write}")];
        check_refused(&of(read), "6:5", NAMES, &says);
        check_reads(&of(write), events, &value);
    }
}

/// `` `a_who.name` ``, one name, is the field `who.name` of the step `a`: where
/// its event has none, the entry `name` of its object `who` is meant.
#[test]
fn an_entry_of_an_object_in_one_name_is_a_field_of_the_step() {
    let events = WITH_AN_OBJECT;
    let of = |given: &str, first: &str, read: &str| {
        format!(
            "{given}stream P = {first} as a -> B as b\n    .within(1m)\n\
             stream S = P as p -> C as c\n    .within(1m)\n    .emit(x: {read})\n"
        )
    };
    let given = "stream F = A\n    .select(k: k, who: who)\n";
    let types = "event A:\n    k: str\n    who: map\nevent B:\n    k: str\nevent C:\n    k: str\n";
    for (read, write) in [
        ("p.`a_who.name`", "p.a_who.name"),
        ("S.`p_a_who.name`", "S.p_a_who.name"),
    ] {
        let hint = format!("hint: write it without the backquotes: `{write}`");
        let place = "7:5";
        check_refused(&of(given, "F", read), place, NAMES, &[&hint]);
        check_reads(&of(given, "F", write), events, &json!("ann"));
        let said = said_of(&of(types, "A", read));
        let undeclared = "[W034] reference to undeclared field 'who.name' on event 'A'";
        assert_eq!(said.matches(undeclared).count(), 1, "{said}");
        assert_eq!(said_of(&of(types, "A", write)), "");
        check_reads(&of(types, "A", write), events, &json!("ann"));
        // An event that nothing declares may have a field of that name.
        assert_eq!(said_of(&of("", "A", read)), "");
    }
    let flat: Events<'_> = &[
        ("A", r#""k": "a", "who.name": "bob""#),
        ("B", r#""k": "a""#),
        ("C", r#""k": "a""#),
    ];
    check_reads(&of("", "A", "p.`a_who.name`"), flat, &json!("bob"));
    // Alone, and where one branch of a merge gives a field of that name.
    let alone = |source: &str| {
        format!(
            "{types}stream F = A\n    .emit(k: k, `who.name`: k)\n\
             stream P = A as a -> B as b\n    .within(1m)\n\
             stream Q = F as a -> B as b\n    .within(1m)\n\
             stream S = {source}\n    .emit(x: `a_who.name`)\n"
        )
    };
    let undeclared = "[W034] reference to undeclared field 'who.name' on event 'A'";
    assert!(said_of(&alone("P")).contains(undeclared));
    assert!(!said_of(&alone("merge(P, Q)")).contains(undeclared));
    assert!(!said_of(&alone("Q")).contains(undeclared));
    check_reads(&alone("Q"), events, &json!("a"));
    // A number has no entry: `who.name` is the field that has that name.
    let number = "stream F = A\n    .emit(k: k, who: len(k), `who.name`: k)\n";
    let hint = "hint: write p.`a_who.name`";
    check_refused(&of(number, "F", "p.a_who.name"), "7:5", NAMES, &[hint]);
    check_reads(&of(number, "F", "p.`a_who.name`"), events, &json!("a"));
    // On the event itself.
    let itself = |read: &str| format!("{given}stream S = F\n    .emit(x: {read})\n");
    let hint = "hint: write it without the backquotes: `who.name`";
    check_refused(&itself("`who.name`"), "4:5", NAMES, &[hint]);
    check_reads(&itself("who.name"), events, &json!("ann"));
}

/// Of a set of rules, each result of the one before with a match of its own,
/// `check` looks at each match once.
#[test]
fn a_chain_of_merges_is_checked_in_linear_time() {
    let chain = |n: usize| {
        let mut program = "stream M0 = A as a -> B as b\n    .within(1m)\n".to_string();
        for i in 1..=n {
            let before = i - 1;
            program.push_str(&format!(
                "stream P{i} = A as a -> B as b\n    .within(1m)\n\
                 stream M{i} = merge(M{before}, P{i})\n    .where(a_v > {i} or b.v > {i})\n"
            ));
        }
        program.push_str(&format!("stream S = M{n}\n    .emit(x: b.v)\n"));
        program
    };
    check_reads(&chain(3), EVENTS, &json!(7.0));
    assert_linear("merges, each of a match of its own", 60, 3, |n| {
        assert_eq!(said_of(&chain(n)), "");
    });
}

/// Two joins of a stream, as it is and through one that counts its events, and
/// a join of the two: `Proc` is a source of both. What either gives under that
/// name is read, wherever the name is written and whichever comes first.
#[test]
fn a_name_that_two_joined_matches_have_is_read() {
    let events: Events<'_> = &[
        ("A", r#""k": "a", "v": 5.0"#),
        ("B", r#""k": "a", "v": 7.0"#),
        ("A", r#""k": "a", "v": 6.0"#),
        ("C", r#""k": "a", "v": 2.0"#),
    ];
    for sources in ["One, Two", "Two, One"] {
        let all = format!(
            "stream Proc = A\n    .emit(k: k, low: v)\nstream PerKey = Proc\n    \
             .partition_by(k)\n    .window(1)\n    .aggregate(seen: count())\n\
             stream One = join(B, Proc)\n    .on(B.k == Proc.k)\n    .window(1h)\n\
             stream Two = left_join(B, PerKey)\n    .on(B.k == PerKey.k)\n    .window(1h)\n\
             stream All = join({sources})\n    .on(One.k == Two.k)\n    .window(1h)\n"
        );
        let above = all.replace("stream All", "stream S");
        let step = "stream S = All @ -> C as t\n    .within(1h)\n    .emit(x: #)\n";
        let read = |name: &str| {
            [
                format!("{above}    .emit(x: {name})\n"),
                format!("{all}stream S = All\n    .emit(x: {name})\n"),
                format!("{all}stream S = All as m\n    .emit(x: m.{name})\n"),
                format!("fn f():\n    return {name}\n{all}stream S = All\n    .emit(x: f())\n"),
            ]
        };
        for (name, value) in [("Proc.low", json!(6.0)), ("Proc.seen", json!(1))] {
            let one = format!("`{name}`");
            for program in read(name).into_iter().chain(read(&one)) {
                check_reads(&program, events, &value);
            }
            let step = format!("{all}{step}");
            let by_the_stream = format!("{all}stream S = All\n    .emit(x: All.{one})\n");
            check_reads(&by_the_stream, events, &value);
            let taken = step.replace('@', "as m");
            check_reads(&taken.replace('#', &format!("m.{one}")), events, &value);
            for name in [name, &one] {
                let judged = step.replace('@', &format!("where {name} == {value} as m"));
                check_reads(&judged.replace('#', "m.k"), events, &json!("a"));
            }
            let by = format!(
                "{all}stream S = All\n    .partition_by({one})\n    .window(1)\n    \
                 .aggregate(x: count())\n    .emit(x: x)\n"
            );
            check_reads(&by, events, &json!(1));
        }
        // The field `B` that the second gives, and not the source of the first.
        let named = all.replace("seen: count()", "B: count()");
        let named = named.replace("stream Proc = A\n    .emit(k: k, low: v)\n", "");
        let proc = "stream Proc = join(A, B)\n    .on(A.k == B.k)\n    .window(1h)\n";
        let program = format!("{proc}{named}stream S = All\n    .emit(x: Proc.B)\n");
        check_reads(&program, events, &json!(1));
        // A field that one of them is declared without, and the other gives.
        let declared = "event A:\n    k: str\n    v: float\nevent B:\n    k: str\n    v: float\n";
        let of_a = all.replace("stream Proc = A\n    .emit(k: k, low: v)\n", "");
        let of_a = format!("{declared}{}", of_a.replace("Proc", "A"));
        for (name, value) in [("A.v", json!(6.0)), ("A.seen", json!(1))] {
            let program = format!("{of_a}stream S = All\n    .emit(x: {name})\n");
            check_reads(&program, events, &value);
            let said = said_of(&program);
            assert!(!said.contains("W034"), "{program}\n{said}");
        }
        for program in read("Proc.zz").into_iter().chain(read("`Proc.zz`")) {
            let said = said_of(&program);
            assert!(said.contains("error[E055]"), "{program}\n{said}");
            assert!(
                said.contains("Proc.zz` has no value here"),
                "{program}\n{said}"
            );
        }
    }
}

/// Two joined matches have one name, a step of the first and a source of the
/// second. In one name, `Low.low`, the source answers: the match has the fields
/// of the step as `Low_high`. In two, each is asked in turn.
#[test]
fn a_name_that_a_step_and_a_source_have_is_read() {
    let mut events = EVENTS.to_vec();
    events.push(("C", r#""k": "a", "v": 2.0"#));
    for sources in ["Q, J", "J, Q"] {
        let all = format!(
            "{LOW_HIGH}stream Q = High as Low -> C as c\n    .within(1m)\nstream J = {OF_STREAMS}\
             stream All = join({sources})\n    .on(Q.Low_k == J.k)\n    .window(1m)\n"
        );
        let above = all.replace("stream All", "stream S");
        let again = "stream E = D\n    .emit(k: k, e: v)\nstream S = join(All, E)\n    \
                     .on(All.k == E.k)\n    .window(1m)\n";
        for (name, value) in [
            ("`Low.low`", 5.0),
            ("Low.low", 5.0),
            ("Low.high", 9.0),
            ("Low_high", 9.0),
        ] {
            for program in [
                format!("{above}    .emit(x: {name})\n"),
                format!("{all}stream S = All\n    .emit(x: {name})\n"),
                format!("{all}{again}    .emit(x: {name})\n"),
                format!("fn f():\n    return {name}\n{all}stream S = All\n    .emit(x: f())\n"),
            ] {
                check_reads(&program, &events, &json!(value));
            }
        }
        let below = format!("{all}stream S = All\n    .emit(x: @)\n");
        let step =
            format!("{all}stream S = All as m -> C as t\n    .within(1m)\n    .emit(x: @)\n");
        let key = format!(
            "{all}stream S = All\n    .partition_by(@)\n    .window(1)\n    .aggregate(n: count())\n    \
             .emit(x: n)\n"
        );
        for (program, read, write, value) in [
            (&below, "`Low.high`", "Low_high", json!(9.0)),
            (&key, "`Low.high`", "Low_high", json!(1)),
            (&step, "m.`Low.high`", "m.Low_high", json!(9.0)),
            (&step, "m.Low.high", "m.Low_high", json!(9.0)),
            (&step, "m.Low.low", "m.`Low.low`", json!(5.0)),
        ] {
            let said = refused(&program.replace('@', read));
            let hint = if write.contains('`') {
                format!("hint: write {write}")
            } else {
                format!("hint: write `{write}`")
            };
            assert!(said.contains(&hint), "{read}\n{program}\n{said}");
            check_reads(&program.replace('@', write), &events, &value);
        }
    }
}

/// The match of a join, and that of a sequence, has the type of its stream: in
/// the operators of that stream, `S.low` is its field `low`.
#[test]
fn a_match_is_read_by_the_name_of_its_stream_where_it_is_made() {
    let of_streams = format!("{LOW_HIGH}stream S = {OF_STREAMS}");
    let of_types = format!("stream S = {OF_TYPES}");
    let of_steps = format!("{LOW_HIGH}stream S = Low as a -> High as b\n    .within(1m)\n");
    for (of, field, in_one_name, value) in [
        (&of_streams, "low", "`Low.low`", json!(5.0)),
        (&of_types, "v", "`A.v`", json!(5.0)),
        (&of_steps, "b_high", "b_high", json!(7.0)),
    ] {
        let name = format!("S.{field}");
        for (read, value) in [
            (name.clone(), &value),
            (format!("S?.{field}"), &value),
            (format!("S.{in_one_name}"), &value),
            ("S.event_type".to_string(), &json!("S")),
        ] {
            for program in [
                format!("{of}    .emit(x: {read})\n"),
                format!("{of}    .where({read} == {value})\n    .emit(x: {read})\n"),
                format!("{of}    .select(n: {read})\n    .emit(x: S.n)\n"),
                format!("fn f():\n    return {read}\n{of}    .emit(x: f())\n"),
                format!("{of}    .alert(message: \"{{{read}}}\")\n    .emit(x: {read})\n"),
            ] {
                check_reads(&program, EVENTS, value);
            }
        }
        let time = format!("{of}    .emit(x: S.timestamp == timestamp)\n");
        check_reads(&time, EVENTS, &json!(true));
    }
    let gives = "the results of `Low` and `High` hold `k`, `low` and `high`, and nothing else";
    check(vec![
        row(
            format!("{of_streams}    .emit(x: @)\n"),
            ("S.zz", "8:5", ["`S.zz` has no value here", gives]),
            ("S.low", json!(5.0)),
        ),
        row(
            format!("{of_streams}    .emit(x: @)\n"),
            (
                "S.Low.low",
                "8:5",
                [
                    "the match gives it under one name, `Low.low`",
                    "hint: write `Low.low`",
                ],
            ),
            ("Low.low", json!(5.0)),
        ),
        row(
            format!("{of_steps}    .emit(x: @)\n"),
            ("S.high", "7:5", ["`S.high` has no value here", "`b.high`"]),
            ("S.b_high", json!(7.0)),
        ),
        // Before a `.` alone: that name is no value, and starts no other name.
        row(
            format!("{of_streams}    .emit(x: @)\n"),
            (
                "S",
                "8:5",
                [
                    "`S` has no value here: alone, it stands for an event",
                    "read one of its fields: `S.k`",
                ],
            ),
            ("S.low", json!(5.0)),
        ),
        row(
            format!("{of_steps}    .emit(x: @)\n"),
            (
                "`S.b_high`",
                "7:5",
                ["`S.b_high` has no value here", "write `b_high`"],
            ),
            ("b_high", json!(7.0)),
        ),
        // An alias is the event, and no field of it.
        row(
            format!("{LOW_HIGH}stream S = Low as m\n    .emit(x: @)\n"),
            (
                "m.m.low",
                "6:5",
                [
                    "`m.low` has no value here",
                    "the results of `Low` hold `k` and `low`, and nothing else",
                ],
            ),
            ("m.low", json!(5.0)),
        ),
    ]);
}

/// What is said of a name is said of what it stands for there.
#[test]
fn a_message_names_what_is_read() {
    let of_types = format!("stream S = {OF_TYPES}    .emit(@)\n");
    let of_streams = format!("{LOW_HIGH}stream S = {OF_STREAMS}    .emit(x: @)\n");
    let step = "stream S = J as m -> C as t\n    .within(1m)\n    .emit(x: @)\n";
    let joined = format!("{LOW_HIGH}stream J = {OF_STREAMS}");
    let in_a_step = format!("{joined}{step}");
    let found = "stream Q = A as a -> all B as b -> C as c\n    .within(1m)\n    .longest()\n";
    let on_steps = "stream J = join(Q, D)\n    .on(Q.a_k == D.k)\n    .window(1m)\n";
    let steps = format!("{found}{on_steps}stream S = J\n    .emit(x: @)\n");
    let taken = format!("{found}{on_steps}{step}");
    let of_closed_steps = steps
        .replace("all B as b", "all High as b")
        .replace("stream Q", &format!("{LOW_HIGH}stream Q"));
    let two = "stream J = join(Big, Small)\n    .on(Big.k == Small.k)\n    .window(1m)\n";
    let beside = "stream N = merge(J, D)\nstream S = N\n    .emit(x: @)\n";
    let orders = "event Order:\n    id: str\n    Paymnt: str\nevent Payment:\n    id: str\n\
                  stream S = join(Order, Payment)\n    .on(Order.id == Payment.id)\n    \
                  .window(1m)\n    .emit(x: @)\n";
    let tells = "fn tell(x: str):\n    emit Note(k: x)\nstream T = A\n    .process(tell(k))\n";
    let again = "event Order:\n    id: str\nevent Payment:\n    id: str\n\
                 stream J = join(Order, Payment)\n    .on(Order.id == Payment.id)\n    \
                 .window(1m)\nstream S = join(J, D)\n    .on(J.id == D.id)\n    .window(1m)\n    \
                 .emit(x: @)\n";
    let and_a_step =
        "stream Q = High as Low -> C as c\n    .within(1m)\nstream S = join(J, Q)\n    \
                      .on(J.k == Q.Low_k)\n    .window(1m)\n    .emit(x: @)\n";
    let two_of_low = "stream More = Low\n    .where(low > 1)\n    .select(k, more: low)\n\
                      stream Less = Low\n    .where(low > 2)\nstream T = join(More, Less, J)\n    \
                      .on(More.k == Less.k and Less.k == J.k)\n    .window(1m)\nstream S = T\n    \
                      .emit(x: @)\n";
    let bus = "connector Bus = nats(url: \"nats://h\")\n";
    let given_so = joined.replace(".select(k, high: v)", ".emit(k: k, high: v, Low: k)");
    let to_a_topic = "stream S = J\n    .to(Bus, topic: @)\n";
    let by_a_key = "stream S = J\n    .partition_by(@)\n    .window(1)\n    \
                    .aggregate(n: count())\n    .emit(n: n)\n";
    let on_a_key = format!(
        "{joined}stream S = join(J, D)\n    .on(@ == D.k)\n    .window(1m)\n    .emit(x: 1)\n"
    );
    for (program, read, says, not) in [
        // A source, under its own name, and given to a function.
        (
            of_types.clone(),
            "B: B",
            &[
                "warning[W055] `B` reads the field `B` of the events, and not the source `B`",
                "give a field of it a name: `b_k: B.k`",
            ][..],
            "error[",
        ),
        (
            format!("fn same(x: str) -> str:\n    return x\n{of_types}"),
            "x: same(B)",
            &["error[E055] `B` has no value here: alone"],
            "W055",
        ),
        // Compared with `null`, it is said of the comparison alone.
        (
            format!("stream J = {OF_TYPES}{step}"),
            "m.B == null",
            &["error[E064]", "write m.`B.k` is null"],
            "W055",
        ),
        (
            joined.replace(".select(k, high: v)", ".emit(k: k, high: v, Low: v)") + step,
            "m.Low == null",
            &["error[E064]", "write `m.Low is null`"],
            "Low.k",
        ),
        // A step of a sequence that is joined, computed with, and in a step.
        (
            steps.clone(),
            "b > 1",
            &[
                "warning[W055] `b` reads the field `b` of the events, and not the step `b`",
                "read one of its fields: `b.x`",
            ],
            "first(b)",
        ),
        (
            taken.clone(),
            "m.b",
            &["`m.b` has no value here: alone", "one of its fields: `m.b_x`"],
            "first(b)",
        ),
        (
            taken,
            "m.b.v",
            &["`m.b.v` has no value here: the match gives it under one name, `b_v`"],
            "`b.v`",
        ),
        (
            steps,
            "`b.v`",
            &["the match gives it under one name, `b_v`", "hint: write `b_v`"],
            "W055",
        ),
        (
            of_closed_steps,
            "`b.low`",
            &["give it in the last operator of `High`: `low: low`, and write `b.low`"],
            "W055",
        ),
        // A field that the source does not give, and a time in one name.
        (
            of_streams.clone(),
            "High[\"zz\"]",
            &["read one of its fields: `High.k`"],
            "High.zz",
        ),
        (
            in_a_step.clone(),
            "m.Hgh.timestamp",
            &["did you mean the source `High`?"],
            "High.timestamp",
        ),
        // The name of another stream is not near that of a source.
        (
            format!("stream Other = C\n    .emit(low: v)\n{of_streams}"),
            "Other.low",
            &[
                "`Other` is no source of the join, and no field of one",
                "a field is read by the name of its source, `Low` or `High`",
            ],
            "Low.low",
        ),
        (
            format!(
                "{joined}stream K = join(Low, D)\n    .on(Low.k == D.k)\n    .window(1m)\n\
                 stream N = merge(J, K)\nstream S = N\n    .emit(x: @)\n"
            ),
            "Low.zz > 0 and J.zz",
            &["by the name of its source, `Low` or `High` or `D`"],
            "`D` or `Low`",
        ),
        // A variable of the program, and a field that an `event` declares.
        (
            format!("var sizes = {{\"small\": 5}}\n{of_types}"),
            "x: sizes.small",
            &[
                "warning[W055] `sizes.small` has no value here unless the event carries",
                "declare it `let sizes = ...`",
            ],
            "source",
        ),
        (orders.to_string(), "Paymnt.amount", &[], "Paymnt"),
        (orders.to_string(), "Paymet.amount", &["W055", "Payment.amount"], "E055"),
        // Another event that is read may hold what looks like a source's.
        (
            format!(
                "stream Big = A\n    .where(v > 1)\nstream Small = A\n    .where(v <= 9)\n{two}{beside}"
            ),
            "A.v",
            &[],
            "A.v",
        ),
        (format!("{joined}{beside}"), "`Low.zz`", &[], "Low.zz"),
        (
            format!("{tells}{joined}stream N = merge(J, Note)\nstream S = N\n    .emit(x: @)\n"),
            "Low is null",
            &[],
            "`Low`",
        ),
        (
            format!("{DECLARED}{joined}stream M = merge(C, D)\n{}", beside.replace("(J, D)", "(J, M)")),
            "Low is null",
            &["warning[W055] `Low` reads the field `Low` of the events, and not the source `Low`"],
            "E055",
        ),
        (
            format!(
                "{joined}stream K = join(J, C)\n    .on(J.k == C.k)\n    .window(1m)\n\
                 stream S = join(K, D)\n    .on(K.k == D.k)\n    .window(1m)\n    .emit(x: @)\n"
            ),
            "Low is null",
            &["error[E055] `Low` has no value here: alone", "test its key: `Low.k is null`"],
            "W055",
        ),
        // A name that the first gives to a source, and the second to a step.
        (
            format!("{joined}{and_a_step}"),
            "Low is null",
            &["error[E055] `Low` has no value here: alone", "test its key: `Low.k is null`"],
            "first(Low)",
        ),
        (
            format!("{joined}{and_a_step}"),
            "count(Low) + first(Low).high + Low[0].high + last(Low.high)",
            &[],
            "`Low`",
        ),
        // A name near that of a source, or of what one reads, or of a step.
        (
            "stream Orders = A\n    .emit(k: k, v: v)\nstream Refunds = B\n    \
             .emit(k: k, w: v)\nstream S = join(Orders, Refunds)\n    \
             .on(Orders.k == Refunds.k)\n    .window(1m)\n    .emit(x: @)\n"
                .to_string(),
            "Refund",
            &[
                "error[E055] `Refund` has no value here",
                "did you mean a field of the source `Refunds`, such as `Refunds.k`?",
            ],
            "give it",
        ),
        (
            "stream Paid = Payment\n    .where(amount > 1)\nstream S = join(Order, Paid)\n    \
             .on(Order.id == Paid.id)\n    .window(1m)\n    .emit(x: @)\n"
                .to_string(),
            "Paymnt.amount",
            &["no source of the join is named `Paymnt`", "write `Payment.amount`"],
            "E055",
        ),
        (
            format!(
                "{LOW_HIGH}stream Q = Low as first_one -> High as second_one\n    .within(1m)\n\
                 stream E = D\n    .emit(k: k, e: v)\nstream S = join(Q, E)\n    \
                 .on(Q.first_one_k == E.k)\n    .window(1m)\n    .emit(x: @)\n"
            ),
            "secnd_one.high",
            &["error[E055] `secnd_one.high`", "did you mean `second_one.high`?"],
            "W055",
        ),
        // The match of a join that is joined again.
        (
            again.to_string(),
            "J.`Payment.xyz`",
            &["warning[W034] reference to undeclared field 'xyz' on event 'Payment'"],
            "E055",
        ),
        (
            again.to_string(),
            "J.`Paymnt.id`",
            &[
                "warning[W055] J.`Paymnt.id` reads the field `Paymnt.id` of the events",
                "no source of the join is named `Paymnt`",
                "write J.`Payment.id`",
            ],
            "E055",
        ),
        // Two sources that read `Low`, beside a match with a source `Low`: what
        // that one gives is read, and no other.
        (
            format!("{joined}{two_of_low}"),
            "Low.low",
            &[],
            "`Low",
        ),
        (
            format!("{joined}{two_of_low}"),
            "Low.more",
            &["error[E055] `Low.more` has no value here: the results of `Low` hold `k` and `low`"],
            "could be",
        ),
        // The key of a step beside one that takes the match of a join.
        (
            format!(
                "{joined}stream S = J as m -> C as c\n    .within(1m)\n    .partition_by(@)\n    \
                 .emit(x: c.k)\n"
            ),
            "c.k",
            &[],
            "partition_by",
        ),
        (
            format!("stream J = {OF_TYPES}{by_a_key}"),
            "B",
            &["warning[W055] `B` reads the field `B` of the events, and not the source `B`"],
            "E055",
        ),
        // A topic and a key that are a source alone, or a field of that name.
        (format!("{bus}{given_so}{to_a_topic}"), "Low", &[], "`Low`"),
        (format!("{given_so}{by_a_key}"), "Low", &[], "`Low`"),
        // The match of the join itself has no stream to name a field in.
        (
            format!(
                "{LOW_HIGH}stream S = {OF_STREAMS}    .partition_by(@)\n    .emit(x: low)\n"
            ),
            "Low.low",
            &["give it a name first, `.select(low: Low.low, ...)`"],
            "first in",
        ),
        // A source of the join, or what one reads, decides alone.
        (
            format!(
                "{joined}stream Last = Low\n    .emit(k: k, last: low)\n\
                 stream S = join(J, Last)\n    .on(J.k == Last.k)\n    .window(1m)\n    \
                 .emit(x: @)\n"
            ),
            "Low.low",
            &["the results of `Last` hold `k` and `last`, and nothing else"],
            "`Low` hold",
        ),
        // `Low` is a source of the first match, and a step of the second.
        (
            format!(
                "{joined}stream Q = A -> High as Low\n    .within(1m)\nstream E = D\n    \
                 .emit(k: k, e: v)\nstream K = join(Q, E)\n    .on(Q.Low_k == E.k)\n    \
                 .window(1m)\nstream J1 = J\nstream N = join(J1, K)\n    .on(J1.k == K.k)\n    \
                 .window(1m)\nstream S = N as m -> C as t\n    .within(1m)\n    .emit(x: @)\n"
            ),
            "m.Low.low",
            &["the match gives it under one name, `Low.low`", "write m.`Low.low`"],
            "Low_low",
        ),
        // A constant that has the name of a source: `m.Low` is no constant.
        (
            format!("let Low = 3\n{of_streams}"),
            "Low",
            &["`Low` is the name of an event there: rename one of the two"],
            "read one of its fields",
        ),
        (
            format!("let Low = 3\n{in_a_step}"),
            "m.Low",
            &["read one of its fields: m.`Low.k`"],
            "write `Low: Low`",
        ),
        (
            format!("var Low = 3\n{of_streams}"),
            "Low",
            &["read one of its fields: `Low.k`"],
            "`var`",
        ),
        (
            format!("{joined}{by_a_key}"),
            "Hgh.low",
            &["`Hgh` is no source of the join", "did you mean the source `High`?"],
            "High.low",
        ),
        (
            on_a_key.clone(),
            "J.`Low.timestamp`",
            &[
                "the time of an event is no field of it",
                "name the time in `J`, `.select(at: Low.timestamp, ...)`, and write `J.at`",
            ],
            "partition_by",
        ),
        (
            on_a_key,
            "J.Low",
            &["`Low` has no value here: alone", "`.select(low_k: Low.k, ...)`, then `J.low_k`"],
            "partition_by",
        ),
    ] {
        let program = program.replace('@', read);
        let said = said_of(&program);
        for says in says {
            assert!(said.contains(says), "{says}\n{program}\n{said}");
        }
        assert!(!said.contains(not), "{not}\n{program}\n{said}");
    }
}

/// The writing that a hint gives has a value: in place of the name, nothing is
/// said of it, and it is the field of the source.
#[test]
fn what_a_hint_writes_has_a_value() {
    let mut later = EVENTS.to_vec();
    later.push(("C", r#""k": "a", "v": 2.0"#));
    let types = DECLARED.replace("    v: float\n", "    v: float\n    k: str\n");
    let same = "fn same(x: str) -> str:\n    return x\n";
    let on_it = format!("stream S = {OF_TYPES}    .emit(x: @)\n");
    let below = format!("stream J = {OF_TYPES}stream S = J\n    .emit(x: @)\n");
    let streams = format!("{LOW_HIGH}stream S = {OF_STREAMS}    .emit(x: @)\n");
    let step = "stream S = J as m -> C as t\n    .within(1m)\n    .emit(x: @)\n";
    let of_types = format!("stream J = {OF_TYPES}{step}");
    let of_streams = format!("{LOW_HIGH}stream J = {OF_STREAMS}{step}");
    // The match of a sequence, joined, and that match joined again.
    let joined = format!(
        "{types}stream Q = A as a -> all B as b -> C as c\n    .within(1m)\n    .longest()\n\
         stream J = join(Q, D)\n    .on(Q.a_k == D.k)\n    .window(1m)\n"
    );
    let under = format!("{joined}stream S = J\n    .emit(x: @)\n");
    let taken = format!("{joined}{step}");
    let again = format!(
        "{joined}stream S = join(J, C)\n    .on(J.a_k == C.k)\n    .window(1m)\n    .emit(x: @)\n"
    );
    // A sequence whose steps take matches of a join, and that joined.
    let pair =
        format!("{LOW_HIGH}stream J = {OF_STREAMS}stream Q = J as a -> J as b\n    .within(1m)\n");
    let of_it = format!("{pair}    .emit(x: @)\n").replace("stream Q", "stream S");
    let of_a_pair = format!(
        "{pair}stream E = D\n    .emit(k: k, e: v)\nstream S = join(Q, E)\n    \
         .on(Q.a_k == E.k)\n    .window(1m)\n    .emit(x: @)\n"
    );
    // The match that the stream makes: of a join, of a sequence; and the
    // matches that another gives.
    let own = streams.clone();
    let sequence = "A as a -> all B as b -> C as c\n    .within(1m)\n    .longest()\n";
    let made = format!("{types}stream S = {sequence}    .emit(x: @)\n");
    let read_as = |alias: &str| {
        format!("{types}stream M = {sequence}stream S = M as {alias}\n    .emit(x: @)\n")
    };
    // A sequence whose first step takes the matches of another, and one whose
    // steps take the results of two streams.
    let nested = format!(
        "{types}stream M = {sequence}stream S = M as m -> D as d\n    .within(1m)\n    .emit(x: @)\n"
    );
    let closed =
        format!("{LOW_HIGH}stream S = Low as a -> High as b\n    .within(1m)\n    .emit(x: @)\n");
    let of_a_type =
        "stream M = A as a -> B as v\n    .within(1m)\nstream S = M\n    .emit(x: @)\n".to_string();
    let branch = "stream P = A as a -> B as b\n    .within(1m)\n    .select(n: b.v, who: a.k)\n\
                  stream F = A\n    .select(n: v)\nstream S = merge(F, P)\n    .emit(x: @)\n"
        .to_string();
    // The results of a stream, and a step that takes them.
    let results_of =
        "stream P = A\n    .select(k: k, y: v)\nstream S = P\n    .emit(x: @)\n".to_string();
    let taken_of = results_of.replace("= P\n", "= P as m -> C as c\n    .within(1m)\n");
    // A sequence whose events have a field that is no plain name.
    let dashed =
        "stream N = B\n    .emit(k: k, `n-b`: v)\nstream S = A as a -> all N as b -> C as c\n    \
                  .within(1m)\n    .longest()\n    .emit(x: @)\n"
            .to_string();
    // A join of the matches, and a text.
    let second = format!(
        "stream J = {OF_TYPES}stream S = join(J, D)\n    .on(J.k == D.k)\n    .window(1m)\n    \
         .emit(x: @)\n"
    );
    let in_a_text = format!(
        "{LOW_HIGH}stream S = {OF_STREAMS}    .alert(message: \"{{@}}\")\n    .emit(x: k)\n"
    );
    let is = |program: &str| program.replace('@', "if @ then 0 else 1");
    for (program, read, write, value) in [
        (is(&on_it), "B is null", "B.k is null", json!(1)),
        (is(&below), "B is null", "B.k is null", json!(1)),
        (is(&of_types), "m.B is null", "m.`B.k` is null", json!(1)),
        (below.clone(), "B", "B.k", json!("a")),
        (below.clone(), "J.B", "B.k", json!("a")),
        (
            below.replace("= J\n", "= J as m\n"),
            "m.B",
            "B.k",
            json!("a"),
        ),
        (second.clone(), "J.B.v", "B.v", json!(9.0)),
        (second, "J.B", "J.`B.k`", json!("a")),
        (in_a_text, "High", "High.k", json!("a")),
        (below.clone(), "A == B", "A.k == B.k", json!(true)),
        (below.clone(), "B[\"v\"]", "B.v", json!(9.0)),
        (below.clone(), "get(B, \"v\")", "B.v", json!(9.0)),
        (format!("{same}{below}"), "same(B)", "same(B.k)", json!("a")),
        (
            on_it.replace(".emit(x: @)", ".select(@)\n    .emit(x: b_k)"),
            "B",
            "b_k: B.k",
            json!("a"),
        ),
        (streams.clone(), "Hgh.high", "High.high", json!(9.0)),
        (streams, "C.low", "Low.low", json!(5.0)),
        (of_types.clone(), "m.B.v", "m.`B.v`", json!(9.0)),
        (
            of_types.clone(),
            "first(m).B.v",
            "first(m).`B.v`",
            json!(9.0),
        ),
        (of_types.clone(), "B.v", "m.`B.v`", json!(9.0)),
        (of_types.clone(), "m.B", "m.`B.k`", json!("a")),
        (of_types, "m", "m.k", json!("a")),
        (of_streams, "m.Hgh.high", "m.`High.high`", json!(9.0)),
        (under.clone(), "b", "b.v", json!(9.0)),
        (under.clone(), "b is null", "first(b) is null", json!(false)),
        (under, "is_null(b)", "first(b) is null", json!(false)),
        (taken.clone(), "m.b.v", "m.b_v", json!(9.0)),
        // A match has the time of its step as a field.
        (
            taken.clone(),
            "m.b.timestamp",
            "m.b_timestamp",
            json!(1_797_933_602_000_i64),
        ),
        (taken.clone(), "m.b", "m.b_v", json!(9.0)),
        (taken.clone(), "b.v", "m.b_v", json!(9.0)),
        (taken.clone(), "m.Q.b_v", "m.`Q.b_v`", json!(9.0)),
        (taken, "m.Q", "m.`Q.a_k`", json!("a")),
        (again.clone(), "J.b.v", "b.v", json!(9.0)),
        (again.clone(), "J.b", "J.b_v", json!(9.0)),
        (again, "J.Q", "J.`Q.a_k`", json!("a")),
        (of_it.clone(), "`High.high`", "b.`High.high`", json!(9.0)),
        (of_it.clone(), "High.high", "b.`High.high`", json!(9.0)),
        (of_it, "high", "b.high", json!(9.0)),
        (
            of_a_pair.clone(),
            "Q.`High.high`",
            "Q.`b_High.high`",
            json!(9.0),
        ),
        (
            of_a_pair.clone(),
            "Q.b_High.high",
            "Q.`b_High.high`",
            json!(9.0),
        ),
        (of_a_pair, "Q.b.high", "Q.b_k", json!("a")),
        // The match that the stream makes, by the stream's name.
        (own.clone(), "S", "S.k", json!("a")),
        (own.clone(), "S[\"low\"]", "S.low", json!(5.0)),
        (own.clone(), "S == Low", "S.k == Low.k", json!(true)),
        (own, "S.Low", "Low.k", json!("a")),
        (made.clone(), "S", "S.c_v", json!(1.0)),
        (made.clone(), "S[\"b_v\"]", "S.b_v", json!(9.0)),
        (made.clone(), "S.b", "count(b)", json!(2)),
        (made.clone(), "`S.b_v`", "b_v", json!(9.0)),
        (made, "`b.v`", "b.v", json!(9.0)),
        (
            dashed.clone(),
            "_first_b.`n-b`",
            "first(b).`n-b`",
            json!(7.0),
        ),
        (dashed, "`_agg_max_b_n-b`", "max(b.`n-b`)", json!(9.0)),
        // One name, of a stream and a name it gives.
        (results_of.clone(), "`P.y`", "y", json!(5.0)),
        (
            results_of.replace("= P\n", "= P as m\n"),
            "m.`P.y`",
            "y",
            json!(5.0),
        ),
        (taken_of, "m.`P.y`", "m.y", json!(5.0)),
        // The matches that it reads, by the alias of their source.
        (read_as("m"), "m", "m.c_v", json!(1.0)),
        (read_as("m"), "m.b", "count(b)", json!(2)),
        (read_as("m"), "`m.b`", "count(b)", json!(2)),
        (read_as("m"), "M.b", "count(b)", json!(2)),
        (read_as("m"), "`m.b_v`", "b_v", json!(9.0)),
        (read_as("m"), "m.`b.v`", "m.b.v", json!(9.0)),
        (read_as("m"), "m._count_b", "count(b)", json!(2)),
        (read_as("b"), "b.b", "count(b)", json!(2)),
        (read_as("b"), "b.xs", "b.b.xs", json!([6])),
        (read_as("b"), "b.`b.v`", "b.b.v", json!(9.0)),
        // The match that a step takes has the fields of its own steps.
        (nested.clone(), "b_v", "m.b_v", json!(9.0)),
        (nested.clone(), "b.v", "m.b_v", json!(9.0)),
        (nested.clone(), "`b.v`", "m.b_v", json!(9.0)),
        (nested.clone(), "b", "m.b_v", json!(9.0)),
        (nested.clone(), "first(b).v", "m.b_v", json!(9.0)),
        (nested.clone(), "m_b", "m_b_v", json!(9.0)),
        (
            nested,
            "m_match_duration",
            "m_match_duration_ms",
            json!(3000),
        ),
        (closed.clone(), "b_hgh", "b_high", json!(7.0)),
        (closed.clone(), "q.b_high", "b_high", json!(7.0)),
        (closed, "q.b", "count(b)", json!(1)),
        (of_a_type, "A.v", "a.v", json!(5.0)),
        // One name, of what the match and a branch hold.
        (
            read_as("whole"),
            "`whole.match_count`",
            "match_count",
            json!(4),
        ),
        (branch, "`P.who`", "who", json!("a")),
    ] {
        let said = said_of(&program.replace('@', read));
        // That of a long closure (W003) names `count(b)` whatever is read.
        let lines = said.lines().zip(said.lines().skip(1));
        let mut hints = lines
            .filter(|(of, hint)| hint.contains("hint: ") && !of.contains("[W003]"))
            .map(|(_, hint)| hint);
        let written = if write.contains('`') {
            write.to_string()
        } else {
            format!("`{write}`")
        };
        assert!(
            hints.any(|hint| hint.contains(&written)),
            "{read}: {written}\n{program}\n{said}"
        );
        check_reads(&program.replace('@', write), &later, &value);
    }
    let said = said_of(&read_as("b").replace('@', "b.b"));
    assert!(said.contains("write `count(b)`, `b.b.x`"), "{said}");
    // The field of one step may begin as the alias of another.
    let paid = "event Order:\n    id: str\n    total: float\nevent Pay:\n    order_id: str\n\
                stream Big = Order\n    .select(total: total)\n\
                stream S = Big as order -> Pay as pay -> Order as next\n    .within(1m)\n    \
                .emit(x: @)\n";
    let said = said_of(&paid.replace('@', "order_id"));
    assert!(
        said.contains("through its alias, `pay.order_id`;"),
        "{said}"
    );
    let orders: Events<'_> = &[
        ("Order", r#""id": "o1", "total": 5.0"#),
        ("Pay", r#""order_id": "o1""#),
        ("Order", r#""id": "o2", "total": 6.0"#),
    ];
    check_reads(&paid.replace('@', "pay.order_id"), orders, &json!("o1"));
    // Of a name in backquotes, the hint that names another field is all.
    let misspelt = format!(
        "{LOW_HIGH}stream M = Low as a -> High as b\n    .within(1m)\n\
         stream S = join(M, D)\n    .on(M.a_k == D.k)\n    .window(1m)\n    .emit(x: `b.hgh`)\n"
    );
    let said = said_of(&misspelt);
    let whole = |line: &str| line.trim() == "hint: did you mean `high`?";
    assert!(said.lines().any(whole), "{said}");
    check_gives(&misspelt.replace("`b.hgh`", "b.high"), &json!(7.0));
    // A name to give first, and then to read.
    let after = format!("stream S = {OF_TYPES}    .select(k: A.k, v: A.v@)\n    .emit(x: #)\n");
    let at = format!("stream J = {OF_TYPES}@{}", step.replace("@)", "#)"));
    let by = format!(
        "stream J = {OF_TYPES}@stream S = J\n    .partition_by(#)\n    .window(1)\n    \
         .aggregate(x: count())\n    .emit(x: x)\n"
    );
    let time = "    .select(at: A.timestamp, k: A.k)\n";
    let kind = "    .select(kind: A.event_type, k: A.k)\n";
    let key = "    .select(v: B.v)\n";
    // In the source that lacks it, and in no other.
    let low =
        "stream Low = A\n    .emit(k: k, low: v@)\nstream High = B\n    .select(k, high: v)\n";
    let last =
        "stream Low = A\n    .window(1)\n    .aggregate(k: last(k), low: last(v)@)\nstream High = B\n    .select(k, high: v)\n";
    let joined = |streams: &str| format!("{streams}stream J = {OF_STREAMS}");
    let read = |of: &str| format!("{of}    .emit(x: #)\n");
    let below = read(&format!("{}stream S = J\n", joined(low)));
    let step = "stream S = J as m -> C as t\n    .within(1m)\n";
    let in_a_step = read(&format!("{}{step}", joined(low)));
    let of_a_last = read(&format!("{}{step}", joined(last)));
    let in_a_last = format!(
        "{}{step}    .window(1)\n    .aggregate(x: last(#))\n    .emit(x: x)\n",
        joined(low)
    );
    let again = read(&format!(
        "{}stream S = join(J, D)\n    .on(J.k == D.k)\n    .window(1m)\n",
        joined(low)
    ));
    let text = format!(
        "{}stream S = J\n    .alert(message: \"{{#}}\")\n    .emit(x: low)\n",
        joined(low)
    );
    // Of a step that takes the results of `Low`.
    let sequence = "Low as a -> High as b\n    .within(1m)\n";
    let of_a_step = read(&format!("{low}stream S = {sequence}"));
    let passed_on = read(&format!("{low}stream M = {sequence}stream S = M as m\n"));
    let of_a_match = read(&format!(
        "{low}stream M = {sequence}stream S = M as m -> D as d\n    .within(1m)\n"
    ));
    let by_a_source = by.replace(OF_TYPES, OF_STREAMS);
    let by_a_source = format!("{LOW_HIGH}{by_a_source}");
    let w = "give it in the last operator of `Low`: `w: w`";
    for (program, read, [give, write], hint, value) in [
        (&below, "`Low.w`", [", w: w", "`Low.w`"], w, json!(2.0)),
        (&below, "J.`Low.w`", [", w: w", "J.`Low.w`"], w, json!(2.0)),
        (&below, "Low.w", [", w: w", "Low.w"], w, json!(2.0)),
        (
            &in_a_step,
            "m.`Low.w`",
            [", w: w", "m.`Low.w`"],
            w,
            json!(2.0),
        ),
        (
            &in_a_step,
            "m.Low.w",
            [", w: w", "m.`Low.w`"],
            w,
            json!(2.0),
        ),
        (
            &in_a_last,
            "m.`Low.w`",
            [", w: w", "m.`Low.w`"],
            w,
            json!(2.0),
        ),
        (&again, "J.`Low.w`", [", w: w", "J.`Low.w`"], w, json!(2.0)),
        (
            &of_a_last,
            "m.`Low.w`",
            [", w: last(w)", "m.`Low.w`"],
            "name it in the `.aggregate()` of `Low`: `w: last(w)`",
            json!(2.0),
        ),
        (&of_a_step, "a_w", [", w: w", "a_w"], w, json!(2.0)),
        (&of_a_step, "S.a_w", [", w: w", "S.a_w"], w, json!(2.0)),
        (&passed_on, "m.a_w", [", w: w", "m.a_w"], w, json!(2.0)),
        (&of_a_match, "m.a_w", [", w: w", "m.a_w"], w, json!(2.0)),
        (&of_a_match, "m_a_w", [", w: w", "m_a_w"], w, json!(2.0)),
        (
            &text,
            "Low.who.name",
            [", who: who", "Low.who.name"],
            "give it in the last operator of `Low`: `who: who`",
            json!(5.0),
        ),
        (
            &by_a_source,
            "High",
            ["    .select(high_k: High.k)\n", "high_k"],
            "give a field of it a name first in `J`, `.select(high_k: High.k, ...)`, then \
             `.partition_by(high_k)`",
            json!(1),
        ),
        (
            &after,
            "B.v",
            [", b_v: B.v", "b_v"],
            "give it in the `.select()`: `b_v: B.v`, and write `b_v`",
            json!(9.0),
        ),
        (
            &at,
            "m.A.timestamp",
            [time, "m.at - m.at"],
            "name the time in `J`, `.select(at: A.timestamp, ...)`, and read `m.at`",
            json!(0),
        ),
        (
            &at,
            "A.timestamp",
            [time, "m.at - m.at"],
            "name the time in `J`, `.select(at: A.timestamp, ...)`, and read `m.at`",
            json!(0),
        ),
        (
            &at,
            "m.A.event_type",
            [kind, "m.kind"],
            "name the type in `J`, `.select(kind: A.event_type, ...)`, and read `m.kind`",
            json!("A"),
        ),
        (
            &by,
            "B.v",
            [key, "v"],
            "give it a name first in `J`, `.select(v: B.v, ...)`, then `.partition_by(v)`",
            json!(1),
        ),
    ] {
        let said = said_of(&program.replace('@', "").replace('#', read));
        assert!(said.contains(hint), "{said}");
        let program = program.replace('@', give).replace('#', write);
        check_reads(&program, &later, &value);
    }
}

/// `.select()`, `.aggregate()` and a function's `emit` give plain names, and a
/// field that has none is given one there: `` c_ip: `c-ip` ``.
#[test]
fn a_field_that_has_no_plain_name_is_given_one() {
    let events: Events<'_> = &[
        ("A", r#""k": "a", "c-ip": "10.0.0.1""#),
        ("C", r#""k": "a""#),
        ("C", r#""k": "a""#),
    ];
    let select = "stream F = A\n    .select(k: k@)\n";
    let aggregate = "stream F = A\n    .window(1)\n    .aggregate(k: last(k)@)\n";
    let gives = "give it in the last operator of `F`: `c_ip: `c-ip``, and write ";
    let named = "name it in the `.aggregate()` of `F`: `c_ip: last(`c-ip`)`, and write ";
    let of_a_step = "stream S = F as f -> C as c\n    .within(1m)\n    .emit(x: #)\n";
    let join = "join(F, C)\n    .on(F.k == C.k)\n    .window(1m)\n";
    let joined = format!("stream S = {join}    .emit(x: #)\n");
    let taken =
        format!("stream J = {join}stream S = J as j -> C as c\n    .within(1m)\n    .emit(x: #)\n");
    let of_a_match = "stream M = F as f -> C as c\n    .within(1m)\nstream S = join(M, C)\n    \
                      .on(M.f_k == C.k)\n    .window(1m)\n    .emit(x: #)\n";
    let plain = ", c_ip: `c-ip`";
    for (made, give, reads, read, hint, write) in [
        (
            select,
            plain,
            "stream S = F\n    .emit(x: #)\n",
            "`c-ip`",
            gives,
            "c_ip",
        ),
        (
            aggregate,
            ", c_ip: last(`c-ip`)",
            "stream S = F\n    .emit(x: #)\n",
            "`c-ip`",
            named,
            "c_ip",
        ),
        (select, plain, of_a_step, "f.`c-ip`", gives, "f.c_ip"),
        (select, plain, of_a_step, "`f_c-ip`", gives, "f_c_ip"),
        (select, plain, &joined, "F.`c-ip`", gives, "F.c_ip"),
        (select, plain, &taken, "j.`F.c-ip`", gives, "j.`F.c_ip`"),
        (select, plain, of_a_match, "`f.c-ip`", gives, "f.c_ip"),
    ] {
        let said = said_of(&format!(
            "{}{}",
            made.replace('@', ""),
            reads.replace('#', read)
        ));
        let written = if write.contains('`') {
            write.to_string()
        } else {
            format!("`{write}`")
        };
        let hint = format!("hint: {hint}{written}");
        assert!(said.lines().any(|line| line.trim() == hint), "{said}");
        let program = format!("{}{}", made.replace('@', give), reads.replace('#', write));
        check_reads(&program, events, &json!("10.0.0.1"));
    }
    // A word of the language and a number first, which begin no plain name.
    for (field, name) in [("if", "if_"), ("2xx", "n2xx")] {
        let program = |give: &str, read: &str| {
            format!("stream F = A\n    .select(k: k{give})\nstream S = F\n    .emit(x: {read})\n")
        };
        let said = said_of(&program("", &format!("`{field}`")));
        let give = format!("{name}: `{field}`");
        let hint = format!("of `F`: `{give}`, and write `{name}`");
        assert!(said.contains(&hint), "{said}");
        let fields = format!(r#""k": "a", "{field}": 7"#);
        let followed = program(&format!(", {give}"), name);
        check_reads(&followed, &[("A", &fields)], &json!(7));
    }
    // An `.emit()` gives that name itself.
    let itself = "stream F = A\n    .emit(`c-ip`: `c-ip`)\nstream S = F\n    .emit(x: `c-ip`)\n";
    check_reads(itself, events, &json!("10.0.0.1"));
    // The event of a function too, where it comes from no other place.
    let program = |give: &str, read: &str| {
        format!(
            "fn note(x: float):\n    emit Note(k: \"a\"{give})\nstream N = A\n    \
             .process(note(v))\nstream S = Note as n -> C as c\n    .within(1m)\n    \
             .emit(x: {read})\n"
        )
    };
    let said = said_of(&program("", "n.`c-ip`"));
    let hint = "emits `Note`: `c_ip: ...`, and write `n.c_ip`; where such events also come";
    assert!(said.contains(hint), "{said}");
    let events: Events<'_> = &[("A", r#""k": "a", "v": 5.0"#), ("C", r#""k": "a""#)];
    check_reads(&program(", c_ip: x", "n.c_ip"), events, &json!(5.0));
    // An event of the window of a `.pattern()` has it.
    let said = said_of("stream S = A\n    .window(1)\n    .pattern(p: es => `c-ip` == k)\n");
    assert!(said.contains("`events => events[0].`c-ip` > 0`"), "{said}");
    // A timer gives no field.
    let said = said_of("stream S = timer(5s)\n    .emit(x: `c-ip`)\n");
    let hint = "hint: a timer's event has no field of its own\n";
    assert!(said.contains(hint), "{said}");
}

/// What a hint says to write in an operator is what that one can read: the
/// field of a step under its alias where it got a match, and what the operator
/// before it is to give first where that one drops the field.
#[test]
fn a_hint_gives_what_the_operator_can_read() {
    let events: Events<'_> = &[
        (
            "A",
            r#""k": "a", "v": 5.0, "w": 2.0, "who": {"name": "ann"}"#,
        ),
        ("B", r#""k": "a", "v": 7.0"#),
        ("B", r#""k": "a", "v": 9.0"#),
        ("C", r#""k": "a", "v": 1.0"#),
        ("D", r#""k": "a", "v": 3.0"#),
    ];
    // `@G` is where an item is written in the last operator of `G`.
    let read = "stream S = G\n    .emit(x: #)\n";
    let a_match =
        "stream G = A as a -> all B as b -> C as c\n    .within(1m)\n    .longest()\n    \
                   .select(k: a.k@G)\n";
    let over_a_match = format!("{a_match}{read}");
    let select = "stream P = A\n    .select(k: k@P)\n";
    let chain = format!("{select}stream G = P\n    .select(q: k@G)\n{read}");
    let taken = "stream G = P as p -> C as c\n    .within(1m)\n    .select(q: p.k@G)\n";
    let after_a_step = format!("{select}{taken}{read}");
    let of_a_match = format!(
        "stream M = A as a -> B as b\n    .within(1m)\n\
         stream G = M as m -> C as c\n    .within(1m)\n    .select(k: m.a_k@G)\n{read}"
    );
    let merged = format!(
        "{select}stream Q = B as b -> C as c\n    .within(1m)\n    .select(k: b.k@Q)\n\
         stream G = merge(P, Q)\n{read}"
    );
    let later = merged.replace("P = A", "P = D");
    // Of two streams, one reads what drops the field; and both do.
    let one_drops = format!(
        "{select}stream Q = P\n    .select(k: k@Q)\nstream T = B\n    .select(k: k@T)\n\
         stream G = merge(Q, T)\n{read}"
    );
    let both_drop = format!(
        "stream P = D\n    .select(k: k@P)\nstream O = A\n    .select(k: k)\n\
         stream Q = P\n    .select(k: k@Q)\nstream T = O\n    .select(k: k)\n\
         stream G = merge(Q, T)\n{read}"
    );
    let over_a_merge = format!(
        "stream M = A as a -> B as b\n    .within(1m)\nstream G = merge(M, A)\n    \
         .select(k: k@G)\n{read}"
    );
    let over_a_join = format!(
        "{select}stream G = join(P, C)\n    .on(P.k == C.k)\n    .window(1m)\n    \
         .select(q: P.k@G)\n{read}"
    );
    let a_join = "stream G = join(A, C)\n    .on(A.k == C.k)\n    .window(1m)\n    \
                  .select(q: A.k@G)\n";
    let a_merge = "stream G = merge(A, E)\n    .select(k: k@G)\n";
    let step = "stream S = G as m -> D as d\n    .within(1m)\n    .emit(x: #)\n";
    let of_a_step = format!("{a_match}{step}");
    let over_two = format!("{a_join}{read}");
    let of_a_join = format!("{a_join}{step}");
    let of_a_merge = format!("{a_merge}{step}");
    let of_closed_steps = format!(
        "stream P = B\n    .select(k: k@P)\nstream G = P as p -> P as q\n    .within(1m)\n    \
         .select(k: p.k@G)\n{read}"
    );
    let object = format!("stream G = A\n    .select(k: k@G)\n{step}");
    let aggregate = "stream G = P\n    .window(1)\n    .aggregate(q: last(k)@G)\n";
    let aggregated = format!("{select}{aggregate}{read}");
    let own = format!(
        "{}    .emit(x: #)\n",
        a_match.replace("stream G", "stream S")
    );
    let declared = format!("{DECLARED}{over_a_match}");
    for (program, read, items, write, value) in [
        (&over_a_match, "v", &["v: c.v"][..], "v", json!(1.0)),
        (&over_a_match, "a.v", &["v: a.v"], "v", json!(5.0)),
        (&over_a_match, "A.w", &["w: a.w"], "w", json!(2.0)),
        (&over_a_match, "`b.v`", &["v: b.v"], "v", json!(9.0)),
        // Alone, a step stands for an event: it is one of its fields.
        (&declared, "b", &["b_v: b.v"], "b_v", json!(9.0)),
        (&of_a_step, "m.v", &["v: c.v"], "m.v", json!(1.0)),
        (&of_a_step, "m.a.v", &["v: a.v"], "m.v", json!(5.0)),
        (&chain, "v", &["v: v", "v: v"], "v", json!(5.0)),
        (&chain, "k", &["k: k"], "k", json!("a")),
        (&chain, "P.v", &["v: v", "v: P.v"], "v", json!(5.0)),
        (&chain, "A.v", &["v: A.v", "v: v"], "v", json!(5.0)),
        (
            &chain,
            "who.name",
            &["name: who.name", "name: name"],
            "name",
            json!("ann"),
        ),
        (&after_a_step, "p.v", &["v: v", "v: p.v"], "v", json!(5.0)),
        (
            &after_a_step,
            "p_v",
            &["v: v", "p_v: p.v"],
            "p_v",
            json!(5.0),
        ),
        (&after_a_step, "c.v", &["v: c.v"], "v", json!(1.0)),
        (&of_a_match, "b.v", &["v: m.b_v"], "v", json!(7.0)),
        (&of_a_match, "m.v", &["v: m.b_v"], "v", json!(7.0)),
        // Of the streams of a merge, the one whose match has the step.
        (&merged, "c.v", &["Q v: c.v"], "v", json!(1.0)),
        (&later, "P.v", &["P v: v"], "v", json!(3.0)),
        (&one_drops, "v", &["T v: v"], "v", json!(9.0)),
        (&both_drop, "v", &["P v: v", "Q v: v"], "v", json!(3.0)),
        (&over_a_merge, "M.v", &["v: b.v"], "v", json!(7.0)),
        (&over_a_join, "P.v", &["v: v", "v: P.v"], "v", json!(5.0)),
        // An object keeps its name, and a source of the operator gives its field.
        (
            &over_two,
            "who.name",
            &["name: who.name"],
            "name",
            json!("ann"),
        ),
        (&of_a_join, "m.A.v", &["v: A.v"], "m.v", json!(5.0)),
        (&of_a_merge, "m.A.v", &["v: A.v"], "m.v", json!(5.0)),
        (&object, "m.A.v", &["v: A.v"], "m.v", json!(5.0)),
        (&of_closed_steps, "v", &["v: v", "v: q.v"], "v", json!(9.0)),
        (&over_a_match, "a_v", &["a_v: a_v"], "a_v", json!(5.0)),
        (
            &object,
            "m.who.name",
            &["who: who"],
            "m.who.name",
            json!("ann"),
        ),
        (&aggregated, "v", &["v: v", "v: last(v)"], "v", json!(5.0)),
        (&own, "v", &["v: c.v"], "v", json!(1.0)),
        (&own, "a.v", &["v: a.v"], "v", json!(5.0)),
    ] {
        let mut followed = program.replace('#', write);
        let mut hint = Vec::new();
        for (at, item) in items.iter().rev().enumerate() {
            let (of, item) = match item.split_once(' ') {
                Some((of @ ("P" | "Q" | "T"), item)) => (of, item),
                _ => (["G", "P"][at], *item),
            };
            hint.push(if program == &own {
                format!("give it in the `.select()`: `{item}`")
            } else if item.contains("last(") {
                format!("name it in the `.aggregate()` of `{of}`: `{item}`")
            } else {
                format!("give it in the last operator of `{of}`: `{item}`")
            });
            followed = followed.replace(&format!("@{of}"), &format!(", {item}"));
        }
        hint.reverse();
        let hint = format!("hint: {}", hint.join("; then "));
        let and_write = format!("{hint}, and write `{write}`");
        let as_it_is = |program: &str| {
            ["@G", "@P", "@Q", "@T"]
                .iter()
                .fold(program.to_string(), |p, at| p.replace(at, ""))
        };
        let said = said_of(&as_it_is(&program.replace('#', read)));
        let hint = if read == write { hint } else { and_write };
        assert!(
            said.lines().any(|line| line.trim() == hint),
            "{hint}\n{said}"
        );
        check_reads(&as_it_is(&followed), events, &value);
    }
    // Where no step has an alias, and where more operators drop the field than
    // a hint names.
    let unnamed = "stream G = A -> C\n    .within(1m)\n    .select(k: 1)\n";
    let row = "stream P = A\n    .select(k: k)\nstream Q = P\n    .select(k: k)\n\
               stream T = Q\n    .select(k: k)\nstream G = T\n    .select(k: k)\n";
    let timer = "stream G = timer(5s)\n    .select(k: timestamp)\n";
    let one_named = unnamed.replace("A ->", "A as a ->");
    for (made, name, says) in [
        (
            &*one_named,
            "C.v",
            "hint: end the step you mean with `as x`; then give it in the last operator of `G`: \
             `v: x.v`, and write `v`",
        ),
        (
            unnamed,
            "v",
            "hint: end the step you mean with `as x`; then give it in the last operator of `G`: \
             `v: x.v`",
        ),
        (
            row,
            "v",
            "hint: give it in each operator before; then give it in the last operator of `Q`: \
             `v: v`; then give it in the last operator of `T`: `v: v`; then give it in the last \
             operator of `G`: `v: v`",
        ),
        (timer, "v", "hint: a timer's event has no field of its own"),
    ] {
        let said = said_of(&format!("{made}{}", read.replace('#', name)));
        assert!(said.lines().any(|line| line.trim() == says), "{said}");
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
        format!("{of_it}    .where(B.w == 1 or B.w == 2)\n    .emit(x: A.v)\n"),
        format!("{of_it}    .select(y: B.w)\n    .emit(x: y)\n"),
        format!("{of_it}    .emit(x: B.w)\n"),
        format!("{of_it}    .alert(message: \"{{B.w}}\")\n    .emit(x: A.v)\n"),
        format!("{below}    .where(B.w > 1)\n    .emit(x: A.v)\n"),
        format!("fn f() -> float:\n    return B.w\n{of_it}    .emit(x: f())\n"),
        // The entry of an object, and after an operator that may add fields.
        format!("{of_it}    .emit(x: B.w.id)\n"),
        format!("fn g():\n    emit Out(k: k)\nevent Out:\n    k: str\n{of_it}    .process(g())\n    .where(B.w > 1)\n    .emit(x: 1)\n"),
    ] {
        let said = warnings(&program);
        assert_eq!(said.len(), 1, "{program}\n{said:?}");
        assert!(said[0].contains(undeclared), "{program}\n{said:?}");
        let declared = program.replace("B.w", "B.v");
        assert_eq!(warnings(&declared), Vec::<String>::new(), "{declared}");
    }
    // A time is no field, and needs no declaration.
    let times = format!("{of_it}    .emit(x: B.timestamp - A.timestamp)\n");
    assert_eq!(warnings(&times), Vec::<String>::new());
    // The entry of an object that the type declares, in one name.
    let entry = format!("{of_it}    .emit(x: `B.who`.name)\n");
    assert!(warnings(&entry)
        .join("")
        .contains("undeclared field 'who' on event 'B'"));
    let entry = entry.replace("event B:\n", "event B:\n    who: map\n");
    assert_eq!(warnings(&entry), Vec::<String>::new());
    // A name of two events is declared where one of them has it.
    let either = |field: &str| {
        let pair = |n: u8, of: &str| {
            format!(
                "stream Q{n} = A as a -> {of} as o\n    .within(1m)\nstream J{n} = join(Q{n}, D)\n    \
                 .on(Q{n}.a_k == D.k)\n    .window(1m)\n"
            )
        };
        let types = DECLARED.replace("    v: float\n", "    v: float\n    k: str\n");
        let (one, other) = (pair(1, "B"), pair(2, "C"));
        format!("{types}{one}{other}stream S = merge(J1, J2)\n    .emit(x: o.{field})\n")
    };
    assert_eq!(warnings(&either("ys")), Vec::<String>::new());
    assert!(warnings(&either("zz"))
        .join("")
        .contains("[W034] reference to undeclared field 'zz'"));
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

/// The alternatives of an `or` may share an alias, which stands for the event
/// of the one that came: what either stream gives is read of it, wherever an
/// expression stands, and what neither gives is refused.
#[test]
fn an_alias_of_two_alternatives_stands_for_either() {
    let pattern = "stream X = B\n    .select(k: k, u: v, r: v * 2)\n\
                   stream Y = D\n    .select(k: k, w: v, r: s + \"!\")\n\
                   pattern P = A as a -> (X as s or Y as s) -> C@ as c within 1m\n";
    let on = |ops: &str| format!("{}stream S = P\n{ops}", pattern.replace('@', ""));
    let first = r#""k": "a", "v": 1.0"#;
    let (of_y, last) = (r#""k": "a", "v": 3.0, "s": "y""#, r#""k": "a", "v": 9.0"#);
    let events: Events<'_> = &[("A", first), ("D", of_y), ("C", last)];
    let below = format!(
        "{}stream M = P\nstream S = M as m\n    .emit(x: #)\n",
        pattern.replace('@', "")
    );
    let anywhere = [
        on("    .emit(x: #)\n"),
        on("    .select(y: #)\n    .emit(x: y)\n"),
        on("    .window(1)\n    .aggregate(y: last(#))\n    .emit(x: y)\n"),
        format!(
            "fn f() -> any:\n    return #\n{}",
            on("    .emit(x: f())\n")
        ),
        below.clone(),
    ];
    for program in &anywhere {
        for (read, value) in [
            ("s.w", json!(3.0)),
            ("s_w", json!(3.0)),
            ("s.r", json!("y!")),
            ("s.u ?? s.w", json!(3.0)),
            ("s.w is null", json!(false)),
            ("s.u is null", json!(true)),
            ("first(s).w", json!(3.0)),
            ("s[0].w", json!(3.0)),
            ("collect(s.w)", json!([3.0])),
            ("max(s.w)", json!(3.0)),
        ] {
            check_reads(&program.replace('#', read), events, &value);
        }
    }
    for (read, value) in [
        ("m.s.w", json!(3.0)),
        ("m.s_w", json!(3.0)),
        ("first(m.s).w", json!(3.0)),
    ] {
        check_reads(&below.replace('#', read), events, &value);
    }
    // In a condition: of the match, of a step after it and of a `.not()`.
    let later = |condition: &str| pattern.replace('@', &format!(" where {condition}"));
    let conditions = [
        on("    .where(#)\n    .emit(x: c.v)\n"),
        format!("{}stream S = P\n    .emit(x: c.v)\n", later("#")),
        on("    .not(D where k != a.k and #)\n    .emit(x: c.v)\n"),
    ];
    for program in &conditions {
        for read in ["s.w == 3.0", "s.r == \"y!\"", "s.r != 3.0", "s.u is null"] {
            check_reads(&program.replace('#', read), events, &json!(9.0));
        }
    }
    // Of the other stream, whose number is compared with one.
    let of_x: Events<'_> = &[("A", first), ("B", r#""k": "a", "v": 4.0"#), ("C", last)];
    for read in ["s.u == 4.0", "s.r == 8.0", "s.r > 1", "s.w is null"] {
        check_reads(&conditions[0].replace('#', read), of_x, &json!(9.0));
        check_reads(&conditions[1].replace('#', read), of_x, &json!(9.0));
    }
    // What neither gives, and a kind that neither has.
    for program in anywhere.iter().chain(&conditions) {
        let of_a_function = program.starts_with("fn ");
        let said = said_of(&program.replace('#', "s.zz == 1"));
        assert_eq!(
            said.contains("error[E055]"),
            !of_a_function,
            "{program}\n{said}"
        );
        assert!(
            of_a_function || said.contains("`s.zz` has no value"),
            "{said}"
        );
    }
    let said = said_of(&conditions[0].replace('#', "s.r == true"));
    assert!(said.contains("error[E062]"), "{said}");
    // A step after them takes another event under that alias: the first is
    // still that of either.
    let again = |read: &str| {
        let pattern = pattern.replace("C@ as c", "C as s");
        format!("{pattern}stream S = P\n    .emit(x: {read})\n")
    };
    for (read, value) in [
        ("first(s).w", json!(3.0)),
        ("s.v", json!(9.0)),
        ("count(s)", json!(2)),
    ] {
        check_reads(&again(read), events, &value);
    }
    let said = said_of(&again("first(s).zz"));
    assert!(
        said.contains("`first(s).zz` has no value here: the results of `X` and `Y` hold"),
        "{said}"
    );
}

/// Two steps in a row may have one alias. It reads the last event taken under
/// it, and its aggregates and its list take the events of both.
#[test]
fn an_alias_of_two_steps_reads_the_last_and_counts_both() {
    let program = |read: &str| {
        format!("stream S = A as a -> B as a\n    .within(1m)\n    .emit(x: {read})\n")
    };
    let events: Events<'_> = &[("A", r#""v": 1.0"#), ("B", r#""v": 3.0"#)];
    for (read, value) in [
        ("a.v", json!(3.0)),
        ("first(a).v", json!(1.0)),
        ("a[0].v", json!(1.0)),
        ("count(a)", json!(2)),
        ("sum(a.v)", json!(4.0)),
        ("collect(a.v)", json!([1.0, 3.0])),
        ("stddev(a.v)", json!(std::f64::consts::SQRT_2)),
    ] {
        check_reads(&program(read), events, &value);
    }
    // The events of each by the stream that gives them.
    let pattern = |read: &str| {
        format!(
            "stream X = A\n    .select(u: v)\nstream Y = B\n    .select(w: v)\n\
             pattern P = X as s -> Y as s -> C as c within 1m\nstream S = P\n    .emit(x: {read})\n"
        )
    };
    let events: Events<'_> = &[
        ("A", r#""v": 1.0"#),
        ("B", r#""v": 3.0"#),
        ("C", "\"v\": 9.0"),
    ];
    for (read, value) in [
        ("first(s).u", json!(1.0)),
        ("s[1].w", json!(3.0)),
        ("s.w", json!(3.0)),
    ] {
        check_reads(&pattern(read), events, &value);
    }
    let said = said_of(&pattern("s.zz"));
    assert!(said.contains("error[E055]"), "{said}");
    // The first is that of the first step.
    for read in ["first(s).w", "s[0].w"] {
        let said = said_of(&pattern(read));
        let of_the_first = "has no value here: the results of `X` hold `u` and nothing else";
        assert!(said.contains(&format!("`{read}` {of_the_first}")), "{said}");
    }
    // Alone it stands for an event: the hint names a field of it, in the
    // condition of the second step a field of the first event.
    let conditional = "stream X = A\n    .select(u: v)\nstream Y = B\n    .select(w: v)\n\
                       pattern P = X as s -> Y where s > 1 as s within 1m\nstream S = P\n    \
                       .emit(x: s.w)\n";
    let typed = "event A:\n    k: str\nevent B:\n    k: str\nstream S = A as s -> B as s\n    \
                 .within(1m)\n    .emit(x: s)\n";
    for (program, hint) in [
        (conditional, "read one of its fields: `s.u`"),
        (
            typed,
            "`first(s)` is the event itself, and `s.k` one of its fields",
        ),
    ] {
        let said = said_of(program);
        assert!(
            said.contains("error[E055] `s` has no value here: alone"),
            "{said}"
        );
        assert!(said.contains(hint), "{said}");
    }
    check_reads(
        &conditional.replace("s > 1", "s.u == 1.0"),
        events,
        &json!(3.0),
    );
    // Each step takes its events by the key that they have.
    let keyed = "stream X = A\n    .select(u: v)\nstream Y = B\n    .select(w: v)\n\
                 stream S = X as s -> Y as s\n    .within(1m)\n    .partition_by(u)\n    .emit(x: 1)\n";
    let said = said_of(keyed);
    assert!(
        said.contains("error[E055] the step 'Y' takes the events by their `u`"),
        "{said}"
    );
}

/// The key of a pattern may have the name of a number of its match: that name
/// is then the key's, and its value what the field holds.
#[test]
fn a_key_named_as_a_number_of_the_match_is_the_field() {
    for key in ["match_count", "match_rate", "match_duration_ms"] {
        let steps = "A as a -> B as b\n    .within(1m)\n";
        let by = format!("    .partition_by({key})\n");
        let read = format!("    .where({key} == \"x\")\n    .emit(x: {key} + \"!\")\n");
        let field = format!(r#""{key}": "x""#);
        let events: Events<'_> = &[("A", &field), ("B", &field)];
        for program in [
            format!("stream S = {steps}{by}{read}"),
            format!("stream M = {steps}{by}stream S = M\n{read}"),
            format!("stream M = {steps}{by}stream S = merge(M, D)\n{read}"),
            format!(
                "pattern P = A as a -> B as b within 1m partition by {key}\nstream S = P\n{read}"
            ),
        ] {
            check_reads(&program, events, &json!("x!"));
        }
        // With another key, it is a number.
        let program = format!("stream S = {steps}    .partition_by(k)\n{read}");
        check_refused(&program, "4:5", "E062", &["is a number"]);
    }
    // So is a field of a step `match`.
    let step =
        "stream S = A as match -> B as b\n    .within(1m)\n    .emit(x: match_count + \"!\")\n";
    let events: Events<'_> = &[("A", r#""count": "x""#), ("B", r#""v": 1"#)];
    check_reads(step, events, &json!("x!"));
}

/// An event may carry an object that has the name of its type. An entry of it
/// is no field of the event, and is looked for in the type of the object.
#[test]
fn the_entry_of_an_object_named_as_its_event_is_looked_for_there() {
    let events: Events<'_> = &[(
        "process",
        r#""k": "a", "process": {"name": "curl", "at": {"line": 3}}"#,
    )];
    let of = |ty: &str, read: &str| {
        format!(
            "type At:\n    line: int\ntype Proc:\n    name: str\n    at: At\ntype Same = Proc\n\
             event process:\n    k: str\n    process: {ty}\nevent B:\n    k: str\n{read}"
        )
    };
    let places = [
        "stream S = process\n    .emit(x: @)\n",
        "stream S = process\n    .where(@ != \"\")\n    .emit(x: @)\n",
        "stream S = merge(process, B)\n    .emit(x: @)\n",
    ];
    for ty in ["Proc", "Same", "Proc?", "{str: any}", "any"] {
        for place in places {
            let program = of(ty, &place.replace('@', "process.name"));
            assert_eq!(warnings(&program), Vec::<String>::new(), "{program}");
            assert_eq!(
                results(&program, events),
                [json!({ "x": "curl" })],
                "{program}"
            );
        }
        // What the struct is declared without, by the name of the type or
        // through an alias; of a map, nothing is said.
        let near = "warning[W034] reference to undeclared field 'nam' on type 'Proc'";
        for program in [
            of(ty, &places[0].replace('@', "process.nam")),
            of(ty, "stream S = process as p\n    .emit(x: p.process.nam)\n"),
            of(
                ty,
                "stream S = process\n    .emit(x: process.process.nam)\n",
            ),
        ] {
            let said = said_of(&program);
            assert_eq!(
                said.contains(near),
                !ty.contains("any"),
                "{program}\n{said}"
            );
            let hint = "declared fields: name, at; did you mean 'name'?";
            assert_eq!(
                said.contains(hint),
                !ty.contains("any"),
                "{program}\n{said}"
            );
        }
    }
    let deeper = of(
        "Proc",
        "stream S = process\n    .emit(x: process.at.line)\n",
    );
    assert_eq!(warnings(&deeper), Vec::<String>::new());
    assert_eq!(results(&deeper, events), [json!({ "x": 3 })]);
    let said = said_of(&deeper.replace("at.line", "at.lin"));
    assert!(
        said.contains("undeclared field 'lin' on type 'At'"),
        "{said}"
    );
    // Through an alias, the name of a field of the event is that field.
    let aliased = of("Proc", "stream S = process as p\n    .emit(x: p.name)\n").replace(
        "    k: str\n    process:",
        "    k: str\n    p: Proc\n    process:",
    );
    let says = "undeclared field 'name' on event 'process'";
    assert!(said_of(&aliased).contains(says), "{}", said_of(&aliased));
    // A text has no entry: the name is a field of the event, declared or not.
    let text = of("str", "stream S = process\n    .emit(x: process.name)\n");
    assert!(said_of(&text).contains(says), "{}", said_of(&text));
}

/// A name that an event of a `merge()` or of a `join()` is given, by an
/// operator or by a match, is known in a `.where()` and as a key.
#[test]
fn a_name_that_a_merged_event_is_given_is_known() {
    let types =
        "event A:\n    k: str\n    v: float\n    w: float\nevent B:\n    k: str\n    v: float\n\
                 event C:\n    k: str\n    ys: [int]\nevent D:\n    k: str\n    z: int\n";
    // Read by S, or by a merge that S reads.
    let read_by = |source: &str| {
        let through = format!("stream N = {source}\nstream S = merge(N, D)\n");
        [format!("stream S = {source}\n"), through]
    };
    let matches = "stream M = A as a -> B as b\n    .within(1m)\n";
    let given = "stream M = A\n    .select(k: k, low: v)\n";
    let counted = "stream M = A\n    .window(1)\n    .aggregate(low: last(v))\n";
    let filtered = "stream M = A\n    .where(v > 0)\n";
    let joined = "stream J = join(A, B)\n    .on(A.k == B.k)\n    .window(1m)\n";
    for (streams, source, condition, key) in [
        (matches, "merge(M, C)", "match_count == 2", "a_k"),
        (
            matches,
            "merge(M, C)",
            "a_v == 5.0 and b_v == 7.0",
            "b_timestamp",
        ),
        (
            matches,
            "merge(M, C)",
            "match_rate > 0 and stream == \"M\"",
            "match_count",
        ),
        (
            matches,
            "merge(M, C)",
            "match_duration_ms > 0",
            "a_event_type",
        ),
        (given, "merge(M, C)", "low == 5.0", "low"),
        (counted, "merge(M, C)", "low == 5.0", "low"),
        (filtered, "merge(M, C)", "w == 2.0", "w"),
        (joined, "merge(J, C)", "w == 2.0", "w"),
        (joined, "merge(J, C)", "`A.w` == 2.0 and `B.v` == 7.0", "v"),
    ] {
        let programs = read_by(source).map(|read| {
            let filter =
                format!("{types}{streams}{read}    .where({condition})\n    .emit(x: 1)\n");
            let by = format!(
                "{types}{streams}{read}    .partition_by({key})\n    .window(1)\n    \
                 .aggregate(x: count())\n    .emit(x: x)\n"
            );
            [filter, by]
        });
        for program in programs.into_iter().flatten() {
            let mut said = warnings(&program);
            // A sequence of its own is not what is looked at.
            said.retain(|line| line.contains("W035") || line.contains("W034"));
            assert_eq!(said, Vec::<String>::new(), "{program}");
            let out = results(&program, EVENTS);
            assert!(out.contains(&json!({ "x": 1 })), "{program}\n{out:?}");
        }
    }
    // A field of a source, in one name, in the join itself.
    let own = format!("{types}{}", joined.replace("stream J", "stream S"));
    let program = format!("{own}    .where(`A.w` == 2.0)\n    .emit(x: `B.v`)\n");
    assert_eq!(warnings(&program), Vec::<String>::new());
    check_gives(&program, &json!(9.0));
    // A step is read by its alias, which is no field.
    let through =
        format!("{matches}stream K = join(M, C)\n    .on(M.a_k == C.k)\n    .window(1m)\n");
    for (streams, source) in [(matches, "merge(M, C)"), (&*through, "merge(K, C)")] {
        for condition in [
            "count(b) == 1",
            "first(b).v == 7.0",
            "b[0].v == last(b).v",
            "len(collect(b)) == 1",
        ] {
            let program = format!(
                "{types}{streams}stream S = {source}\n    .where({condition})\n    .emit(x: 1)\n"
            );
            let said = warnings(&program).join("\n");
            assert!(!said.contains("W035"), "{program}\n{said}");
            let out = results(&program, EVENTS);
            assert!(out.contains(&json!({ "x": 1 })), "{program}\n{out:?}");
        }
    }
    // The name of a source is none either, and nothing reads the source alone.
    let program = format!(
        "{types}{joined}stream S = merge(J, C)\n    .where(count(B) == 1)\n    .emit(x: 1)\n"
    );
    let said = warnings(&program).join("\n");
    assert!(
        said.contains("[W055] `B` reads the field `B` of the events, and not the source `B`"),
        "{said}"
    );
    assert!(!said.contains("W035"), "{said}");
    // One that none of them has. The names of the match are among those to
    // choose from.
    for (streams, source) in [
        (matches, "merge(M, C)"),
        (given, "merge(M, C)"),
        (joined, "merge(J, C)"),
    ] {
        for read in read_by(source) {
            for name in ["zz", "a_zz"] {
                let program =
                    format!("{types}{streams}{read}    .where({name} > 1)\n    .emit(x: 1)\n");
                let said = warnings(&program).join("\n");
                assert!(
                    said.contains(&format!("[W035] unknown field '{name}' in .where()")),
                    "{program}\n{said}"
                );
            }
        }
    }
    let of_two = format!("{matches}stream Q = B as a -> C as c\n    .within(1m)\n");
    let keyed = counted.replace("    .window", "    .partition_by(k)\n    .window");
    let of_a_match = "match_count, match_duration_ms, match_rate, stream";
    for (streams, source, name, others, near) in [
        (
            &*of_two,
            "merge(M, Q, C)",
            "match_cont",
            format!("{of_a_match}, a_k, a_v, a_w, b_k, b_v, c_k, c_ys"),
            "match_count",
        ),
        (
            matches,
            "merge(M, C)",
            "b_vv",
            format!("{of_a_match}, a_k, a_v, a_w, b_k, b_v"),
            "b_v",
        ),
        (&*keyed, "merge(M, C)", "lov", "low".to_string(), "low"),
        (joined, "merge(J, C)", "zz", "v, w".to_string(), ""),
    ] {
        let said = said_of(&format!(
            "{types}{streams}stream S = {source}\n    .where({name} > 1)\n    .emit(x: 1)\n"
        ));
        let near = match near {
            "" => String::new(),
            near => format!("; did you mean '{near}'?"),
        };
        let hint = format!("hint: available fields: k, ys, {others}{near}\n");
        assert!(format!("{said}\n").contains(&hint), "{hint}{said}");
    }
}

/// A stream may read the matches of another beside what a `.select()` gives:
/// a name is refused where neither has it, and read where one does.
#[test]
fn a_name_that_neither_a_match_nor_a_result_has_is_refused() {
    let matches = SEQ.replace("stream S", "stream M");
    let streams = format!("{matches}stream F = D\n    .select(k: k, w: v)\n");
    let program = format!("{streams}stream S = merge(M, F)\n    .emit(x: @)\n");
    // By another merge too.
    let again =
        format!("{streams}stream Q = merge(M, F)\nstream S = merge(Q, F)\n    .emit(x: @)\n");
    for program in [&program, &again] {
        for (read, value) in [
            ("b_v", json!(9.0)),
            ("b.v", json!(9.0)),
            ("count(b)", json!(2)),
            ("first(b).v", json!(7.0)),
            ("match_count", json!(4)),
            ("b.unknown is null", json!(true)),
        ] {
            let program = program.replace(
                "    .emit(x: @)",
                &format!("    .where(a_k == \"a\")\n    .emit(x: {read})"),
            );
            check_reads(&program, EVENTS, &value);
        }
        check_reads(&program.replace('@', "w"), EVENTS, &json!(1.0));
        let said = said_of(&program.replace('@', "zz"));
        assert!(said.contains("error[E055] `zz` has no value"), "{said}");
    }
    let what = "the matches of `M` do not carry it, and the results of `F` hold `k` and `w`, and nothing else";
    for ops in [
        "    .emit(x: @)\n",
        "    .where(@ > 1)\n    .emit(x: 1)\n",
        "    .window(1)\n    .aggregate(x: last(@))\n    .emit(x: x)\n",
    ] {
        let program = format!("{streams}stream S = merge(M, F)\n{ops}").replace('@', "zz");
        let said = said_of(&program);
        assert!(
            said.contains("error[E055] `zz` has no value"),
            "{program}\n{said}"
        );
        assert!(said.contains(what), "{said}");
    }
    // With a type of the outside, which may hold it.
    let open = format!("{streams}stream S = merge(M, F, A)\n    .emit(x: zz)\n");
    let said = said_of(&open);
    assert!(!said.contains("`zz`"), "{open}\n{said}");
    // `b_v` is what a result holds, and a match of its step: of either kind.
    let either = matches + "stream F = D\n    .select(b_v: \"x\")\nstream S = merge(M, F)\n";
    let number = format!("{either}    .where(a_k == \"a\")\n    .emit(x: b_v * 2.0)\n");
    check_reads(&number, EVENTS, &json!(18.0));
    check_reads(
        &format!("{either}    .emit(x: b_v + \"!\")\n"),
        EVENTS,
        &json!("x!"),
    );
    // `b` is a step of one match, and a source of another.
    let two =
        "stream b = A\n    .select(k: k, low: v)\nstream High = B\n    .select(k: k, high: v)\n\
               stream M = b as a -> High as b\n    .within(1m)\n\
               stream J = join(b, High)\n    .on(b.k == High.k)\n    .window(1m)\n\
               stream S = merge(M, J)\n";
    for (read, value) in [("b.low", json!(5.0)), ("b.high", json!(7.0))] {
        let program = format!("{two}    .where({read} is not null)\n    .emit(x: {read})\n");
        check_reads(&program, EVENTS, &value);
    }
    for read in ["b.zz", "b_low"] {
        let said = said_of(&format!("{two}    .emit(x: {read})\n"));
        let refused = format!("error[E055] `{read}` has no value");
        assert!(said.contains(&refused), "{said}");
    }
}

/// `_count_b`, `_first_b` and their kin read nothing of a step `b`, below a
/// `merge()` either. Where an event of the outside may carry a field of that
/// name, it loads with a warning, and the call to write.
#[test]
fn a_name_of_the_events_of_a_step_is_warned_about_below_a_merge() {
    let matches = SEQ.replace("stream S", "stream M");
    let program = |others: &str, read: &str| {
        format!("{matches}stream S = merge(M, {others})\n    .emit(x: {read})\n")
    };
    for (read, field, write, value) in [
        ("_count_b", "_count_b", "count(b)", json!(2)),
        ("_first_b.v", "_first_b", "first(b).v", json!(7.0)),
        ("_last_b.v", "_last_b", "last(b).v", json!(9.0)),
        ("_agg_sum_b_v", "_agg_sum_b_v", "sum(b.v)", json!(16.0)),
    ] {
        let read_of = |read: &str| {
            program("D", read).replace("    .emit", "    .where(a_k == \"a\")\n    .emit")
        };
        let said = said_of(&read_of(read));
        let says = format!(
            "warning[W055] `{read}` has no value here unless the event carries a field `{field}`"
        );
        assert!(said.contains(&says), "{read}\n{said}");
        assert!(
            said.contains(&format!("hint: write `{write}`")),
            "{read}\n{said}"
        );
        check_reads(&read_of(write), EVENTS, &value);
        // Through the alias of the source, and in a join of the matches.
        let aliased =
            format!("{matches}stream N = merge(M, D)\nstream S = N as m\n    .emit(x: m.{read})\n");
        let joined = format!(
            "{matches}stream S = join(M, D)\n    .on(M.a_k == D.k)\n    .window(1m)\n    \
             .emit(x: {read})\n"
        );
        for program in [&aliased, &joined] {
            let said = said_of(program);
            assert!(said.contains("warning[W055]"), "{program}\n{said}");
            assert!(said.contains(&format!("hint: write `{write}`")), "{said}");
        }
        check_reads(&joined.replace(read, write), EVENTS, &value);
        // Beside what a `.select()` gives, it is refused.
        let closed = format!("stream F = D\n    .select(w: v)\n{}", program("F", read));
        let said = said_of(&closed);
        assert!(
            said.contains(&format!("error[E055] `{read}` has no value")),
            "{said}"
        );
        assert!(said.contains(&format!("hint: write `{write}`")), "{said}");
    }
}

/// `` `b.v` `` in backquotes is one name. What the event has is written
/// without them, or as the match gives the field of a step; as a key, `b_v`.
#[test]
fn one_name_in_backquotes_is_read_as_one() {
    const BUS: &str = "connector Bus = nats(url: \"nats://h\")\n";
    let low = "stream Low = A\n    .select(k: k, low: v)\n";
    let high = "stream High = B\n    .select(k: k, high: v)\n";
    let of = |source: &str, read: &str| {
        format!("{low}{high}stream S = {source}\n    .emit(x: {read})\n")
    };
    let matches = SEQ.replace("stream S", "stream M");
    let below = format!("{matches}stream S = M\n    .emit(x: @)\n");
    let own = format!("{SEQ}    .emit(x: @)\n");
    for (program, read, write, value) in [
        (of("Low", "@"), "`Low.low`", "low", json!(5.0)),
        (of("Low as l", "@"), "`l.low`", "low", json!(5.0)),
        (
            of("merge(Low, High)", "@"),
            "`High.high`",
            "high",
            json!(9.0),
        ),
        (below, "`b.v`", "b.v", json!(9.0)),
        (own, "`b.v`", "b.v", json!(9.0)),
    ] {
        let said = said_of(&program.replace('@', read));
        let name = read.trim_matches('`');
        assert!(
            said.contains(&format!("error[E055] `{name}` has no value")),
            "{program}\n{said}"
        );
        assert!(said.contains(&format!("`{write}`")), "{program}\n{said}");
        check_reads(&program.replace('@', write), EVENTS, &value);
    }
    // By the name of a stream that passes the matches on, below a merge.
    let passed = format!(
        "{matches}stream R = M\nstream F = D\n    .select(q: v)\nstream S = merge(R, F)\n    \
         .where(a_k == \"a\")\n    .emit(x: @)\n"
    );
    let said = said_of(&passed.replace('@', "`R.b_v`"));
    assert!(said.contains("hint: write `b_v`"), "{said}");
    check_reads(&passed.replace('@', "b_v"), EVENTS, &json!(9.0));
    // Of the last step, as of the others.
    let last = format!("{BUS}{SEQ}");
    for (by, x) in [
        ("    .emit(x: @)\n", "x"),
        ("    .select(n: @)\n    .emit(x: n)\n", "x"),
        (
            "    .window(1)\n    .aggregate(n: last(@))\n    .emit(x: n)\n",
            "x",
        ),
        ("    .to(Bus, topic: \"at.\" + @)\n", ""),
    ] {
        for (step, value) in [("a", 5.0), ("c", 1.0)] {
            let program = format!("{last}{by}").replace('@', &format!("`{step}.v`"));
            let said = said_of(&program);
            let error =
                format!("error[E055] `{step}.v` has no value here: the match does not carry");
            assert!(said.contains(&error), "{program}\n{said}");
            let write = format!("write it without the backquotes: `{step}.v`");
            assert!(said.contains(&write), "{program}\n{said}");
            let program = program.replace('`', "");
            assert_eq!(said_of(&program).matches("E055").count(), 0, "{program}");
            if !x.is_empty() {
                check_reads(&program, EVENTS, &json!(value));
            }
        }
    }
    // One that is no step's field is a field of that name of a step.
    let said = said_of(&format!("{SEQ}    .emit(x: `at.v`)\n"));
    let hint = "a step's field is read through its alias, c.`at.v`; the steps are";
    assert!(said.contains(hint), "{said}");
    let flat: Events<'_> = &[
        ("A", r#""v": 1.0"#),
        ("B", r#""v": 1.0"#),
        ("C", r#""at.v": 3.0"#),
    ];
    check_reads(&format!("{SEQ}    .emit(x: c.`at.v`)\n"), flat, &json!(3.0));
    // A field of that name, and one of an event of the outside.
    let named =
        "stream Low = A\n    .emit(`Low.low`: v)\nstream S = Low\n    .emit(x: `Low.low`)\n";
    check_reads(named, EVENTS, &json!(5.0));
    let events: Events<'_> = &[("A", r#""v": 1.0, "A.v": 5.0"#)];
    check_reads("stream S = A\n    .emit(x: `A.v`)\n", events, &json!(5.0));
    // The `.where()` after the last step may judge its event, whose field it
    // then reads.
    let last = format!(
        "stream S = {}    .where(`c.v` == 1.0)\n    .emit(x: 1)\n",
        "A as a -> B as b -> C as c\n    .within(1m)\n"
    );
    check_reads(&last, EVENTS, &json!(1));
    let other = last.replace("`c.v` == 1.0", "`b.v` == 7.0");
    let said = said_of(&other);
    assert!(said.contains("error[E055] `b.v` has no value"), "{said}");
    check_reads(&other.replace("`b.v`", "b.v"), EVENTS, &json!(1));
    // One in another stream reads the match.
    let after = format!("{matches}stream S = M\n    .where(`c.v` == 1.0)\n    .emit(x: 1)\n");
    let said = said_of(&after);
    assert!(said.contains("error[E055] `c.v` has no value"), "{said}");
    check_reads(&after.replace('`', ""), EVENTS, &json!(1));

    // As a key of the matches.
    let by = |name: &str| {
        format!(
            "{matches}stream S = M\n    .partition_by({name})\n    .window(1)\n    \
             .aggregate(x: count())\n    .emit(x: x)\n"
        )
    };
    let said = said_of(&by("`b.v`"));
    let write = "the match gives it under one name, `b_v`: write `.partition_by(b_v)`";
    assert!(said.contains(write), "{said}");
    check_reads(&by("b_v"), EVENTS, &json!(1));
    // As a key, where one source of a join is of the outside.
    let key = |name: &str| {
        format!(
            "{matches}stream J = join(M, D)\n    .on(M.a_k == D.k)\n    .window(1m)\n\
             stream S = J\n    .partition_by({name})\n    .window(1)\n    .aggregate(x: count())\n    \
             .emit(x: x)\n"
        )
    };
    let said = said_of(&key("`b.v`"));
    assert!(said.contains("error[E055]"), "{said}");
    assert!(said.contains("`b_v`"), "{said}");
    check_reads(&key("b_v"), EVENTS, &json!(1));
    check_reads(&key("`D.v`"), EVENTS, &json!(1));
}

/// `b_zz`, on the match of a step `b`, is the field `zz` of its event, as `b.zz`
/// is: `check` warns where the type is declared without it, once for each.
#[test]
fn the_field_of_a_step_in_one_name_is_looked_for_in_its_type() {
    let types = "event A:\n    k: str\n    v: float\nevent B:\n    k: str\n    v: float\n";
    let steps = "stream S = A as a -> B as b\n    .within(1m)\n";
    let undeclared = "warning[W034] reference to undeclared field 'zz' on event 'B'";
    let one = |program: &str, says: &str| {
        let said = warnings(program);
        assert_eq!(said.len(), 1, "{program}\n{said:?}");
        assert!(said[0].contains(says), "{program}\n{said:?}");
    };
    let bus = "connector Bus = nats(url: \"nats://h\")\n";
    for read in ["b.zz", "b_zz", "S.b_zz", "b.zz.id", "b_zz.id"] {
        for ops in [
            "    .emit(x: @)\n",
            "    .emit(x: coalesce(@, 0))\n",
            "    .to(Bus, topic: @)\n",
            "    .to(Bus, topic: \"at.\" + @)\n",
        ] {
            one(
                &format!("{bus}{types}{steps}{}", ops.replace('@', read)),
                undeclared,
            );
        }
    }
    for read in ["b.zz", "S.b_zz"] {
        one(
            &format!("{types}{steps}    .where({read} == 1)\n    .emit(x: 1)\n"),
            undeclared,
        );
    }
    // A bare name of a `.where()` is said to be no field of the match.
    let bare = format!("{types}{steps}    .where(b_zz == 1)\n    .emit(x: 1)\n");
    one(&bare, "warning[W035] unknown field 'b_zz' in .where()");
    // One step alone is declared, the other takes what a stream gives.
    let of_a_stream =
        format!("stream Low = A\n    .select(low: v)\n{steps}").replace("= A as", "= Low as");
    one(
        &format!("{types}{of_a_stream}    .where(b_zz == 1)\n    .emit(x: 1)\n"),
        undeclared,
    );
    // A `var` gives it no value, nor a constant to a field of the match.
    for (declaration, read) in [("var b_zz = 1", "b_zz"), ("let b_zz = 1", "S.b_zz")] {
        one(
            &format!("{declaration}\n{types}{steps}    .emit(x: {read})\n"),
            undeclared,
        );
    }
    // Nothing more is said of a name that is refused: a constant that is
    // computed, a step without an alias, and one of two aliases that collide.
    for (program, code) in [
        (
            format!("let b_zz = len([1])\n{types}{steps}    .emit(x: b_zz)\n"),
            "E055",
        ),
        (
            format!("{types}{steps}    .emit(x: B_zz)\n").replace("B as b", "B"),
            "E055",
        ),
        (
            format!("{types}{steps}    .emit(x: a_b_v)\n").replace("B as b", "B as a_b"),
            "E047",
        ),
    ] {
        let said = refused(&program);
        assert!(said.contains(&format!("error[{code}]")), "{said}");
        assert!(!said.contains("W034"), "{program}\n{said}");
    }
    // What the match is given: a field that is declared, and its key.
    for program in [
        format!("{types}{steps}    .emit(x: b_v, y: S.b_k, z: b_timestamp)\n"),
        format!("{types}{steps}    .partition_by(b_zz)\n    .emit(x: b_zz)\n"),
        format!(
            "fn b_zz(x: float) -> float:\n    return x\n{types}{steps}    .emit(x: b_zz(1.0))\n"
        ),
        format!("let b_zz = 1\n{types}{steps}    .emit(x: b_zz)\n"),
    ] {
        let mut said = warnings(&program);
        said.retain(|line| !line.contains("W035"));
        assert_eq!(said, Vec::<String>::new(), "{program}");
    }
    // Two matches of a join have a source of one name: `B.zz` is that of the
    // first which gives it, and here neither does.
    let either = |second: &str, read: &str| {
        format!(
            "{types}event C:\n    k: str\nstream Low = B\n    .select(k: k, low: v{second})\n\
             stream One = join(B, C)\n    .on(B.k == C.k)\n    .window(1m)\n\
             stream Two = join(Low, C)\n    .on(Low.k == C.k)\n    .window(1m)\n\
             stream S = join(One, Two)\n    .on(One.k == Two.k)\n    .window(1m)\n    \
             .emit(x: {read})\n"
        )
    };
    one(&either("", "B.zz"), undeclared);
    // So of a step that two matches of a merge have, of two types.
    let of_two = |read: &str| {
        format!(
            "{types}event C:\n    k: str\n    w: float\n\
             stream One = A as a -> B as b\n    .within(1m)\n\
             stream Two = A as a -> C as b\n    .within(1m)\n\
             stream S = merge(One, Two)\n    .emit(x: {read})\n"
        )
    };
    one(&of_two("b.zz"), undeclared);
    for read in ["b.w", "b.v"] {
        let program = of_two(read);
        assert_eq!(warnings(&program), Vec::<String>::new(), "{program}");
    }
    for (second, read) in [(", zz: v", "B.zz"), ("", "B.v"), ("", "B.low")] {
        let program = either(second, read);
        assert_eq!(warnings(&program), Vec::<String>::new(), "{program}");
    }
}

/// A misspelt field is looked for in every form of an expression: a name alone
/// in a `.where()`, one after the alias of its event in each operator.
#[test]
fn a_misspelt_field_is_told_in_every_form_of_an_expression() {
    let types = "event A:\n    k: str\n    n: int\n    xs: [int]\n    s: str\n";
    let program = |ops: &str| format!("{types}stream S = A as a\n{ops}");
    let one = |program: &str, code: &str| {
        let said = warnings(program);
        assert_eq!(said.len(), 1, "{program}\n{said:?}");
        assert!(said[0].contains(code), "{program}\n{said:?}");
    };
    for form in [
        "@ > 1",
        "-@ < 1",
        "not (@ > 1)",
        "n > 0 and @ > 1",
        "(@ ?? 0) > 1",
        "(xs[7] ?? @) > 1",
        "coalesce(@, 0) > 1",
        "3 in 1..@",
        "3 in @..=9",
        "3 in [2, @]",
        "get({a: @}, \"a\") == 3",
        "(if @ > 1 then n else 0) > 1",
        "(if n > 1 then @ else 0) > 1",
        "(if n > 1 then 0 else @) > 1",
        "xs[@] > 1",
        "len(s[@:2]) > 1",
        "len(s[0:@]) > 1",
        "xs.map(x => x + @).sum() > 1",
        "xs.map(x => {\n        let y = @\n        x + y\n    }).sum() > 1",
        "xs.filter(x => x > 1).len() > @",
        "to_string(@) == \"1\"",
    ] {
        let bare = program(&format!("    .where({form})\n    .emit(x: 1)\n"));
        one(
            &bare.replace('@', "nn"),
            "[W035] unknown field 'nn' in .where()",
        );
        assert_eq!(
            warnings(&bare.replace('@', "n")),
            Vec::<String>::new(),
            "{bare}"
        );
        for ops in [
            format!("    .where({form})\n    .emit(x: 1)\n"),
            format!("    .emit(x: {form})\n"),
        ] {
            let program = program(&ops);
            for read in ["a.nn", "a?.nn"] {
                let undeclared = "[W034] reference to undeclared field 'nn' on event 'A'";
                one(&program.replace('@', read), undeclared);
            }
            for read in ["a.n", "a?.n"] {
                let said = warnings(&program.replace('@', read));
                assert_eq!(said, Vec::<String>::new(), "{program}");
            }
        }
    }
    // The parameter of a lambda is one in its body alone.
    let after = "len(xs.filter(nn => nn > 1)) > 0 and @ > 1";
    let bare = program(&format!("    .where({after})\n    .emit(x: 1)\n"));
    one(
        &bare.replace('@', "nn"),
        "[W035] unknown field 'nn' in .where()",
    );
    // What a lambda, or its block, names is no field.
    for form in [
        "xs.map(nn => nn + 1).sum() > 1",
        "xs.map(x => {\n        let nn = x\n        nn + 1\n    }).sum() > 1",
    ] {
        let own = program(&format!("    .where({form})\n    .emit(x: 1)\n"));
        assert_eq!(warnings(&own), Vec::<String>::new(), "{own}");
    }
}

/// A stream may have the name of a declared event type. What reads that name
/// gets its results, and the events of the outside: nothing is said of a name
/// that either may hold, through a join and a merge too. One that neither
/// holds is told.
#[test]
fn a_stream_named_as_a_declared_event_gives_what_either_holds() {
    let types = "event M:\n    k: str\nevent A:\n    k: str\n    v: float\nevent B:\n    k: str\n    v: float\n\
                 event C:\n    k: str\n    v: float\nevent D:\n    k: str\n    s: str\n";
    let of_steps = format!("{types}{}", SEQ.replace("stream S", "stream M"));
    let undeclared =
        |field: &str| format!("[W034] reference to undeclared field '{field}' on event 'M'");
    for source in [
        "M\n",
        "merge(M, D)\n",
        "join(M, D)\n    .on(M.a_k == D.k)\n    .window(1m)\n",
    ] {
        let of = |ops: &str| format!("{of_steps}stream S = {source}{ops}");
        // A field of the match, by the name of the stream.
        let named = of("    .where(M.match_count > 1)\n    .emit(x: M.b_v)\n");
        check_reads(
            &named.replace("    .emit", "    .where(a_k == \"a\")\n    .emit"),
            EVENTS,
            &json!(9.0),
        );
        let said = said_of(&named);
        assert!(!said.contains("[W034]"), "{named}\n{said}");
        let bare = said_of(&of("    .where(zz > 1)\n    .emit(x: M.zz)\n"));
        assert!(
            bare.contains("[W035] unknown field 'zz' in .where()"),
            "{source}{bare}"
        );
        assert!(bare.contains(&undeclared("zz")), "{source}{bare}");
        for (read, value) in [
            ("b.v", json!(9.0)),
            ("b_v", json!(9.0)),
            ("count(b)", json!(2)),
            ("first(b).v", json!(7.0)),
            ("collect(b.v)", json!([7.0, 9.0])),
            ("match_count", json!(4)),
        ] {
            for ops in [
                format!("    .where(match_count > 1)\n    .emit(x: {read})\n"),
                format!("    .where({read} is not null)\n    .where(a_k == \"a\")\n    .emit(x: {read})\n"),
            ] {
                let program = format!("{of_steps}stream S = {source}{ops}");
                check_reads(&program, EVENTS, &value);
                let said = said_of(&program);
                assert!(!said.contains("[W034]") && !said.contains("[W035]"), "{program}\n{said}");
            }
        }
    }
    // A step may take them, and another stream pass them on.
    let taken = |read: &str| {
        let last = "stream S = D as d -> N as m\n    .within(1m)\n";
        format!("{of_steps}stream N = M\n{last}    .emit(x: {read})\n").replace("N as m", "M as m")
    };
    let mut later = EVENTS.to_vec();
    later.insert(0, ("D", r#""k": "a""#));
    for read in ["m.b_v", "m_b_v"] {
        let program = taken(read);
        check_reads(&program, &later, &json!(9.0));
        let said = said_of(&program);
        assert!(!said.contains("[W034]"), "{program}\n{said}");
    }
    for read in ["m.zz", "m_zz"] {
        let said = said_of(&taken(read));
        assert!(said.contains(&undeclared("zz")), "{read}\n{said}");
    }
    // The fields of the type, which the results of the stream have not.
    let named = "event M:\n    k: str\n    only: int\nevent A:\n    k: str\n    v: float\n\
                 stream M = A\n    .select(k: k, low: v)\nstream S = M\n    .where(@)\n    .emit(x: 1)\n";
    let outside: Events<'_> = &[("M", r#""k": "a", "only": 3"#)];
    for (condition, events) in [("low == 5.0", EVENTS), ("only == 3", outside)] {
        let program = named.replace('@', condition);
        assert_eq!(warnings(&program), Vec::<String>::new(), "{program}");
        assert_eq!(results(&program, events), [json!({ "x": 1 })], "{program}");
    }
    let said = said_of(&named.replace('@', "lov > 1"));
    let hint = "available fields: k, only, low; did you mean 'low'?";
    assert!(said.contains("[W035]") && said.contains(hint), "{said}");
}

/// The body of a function reads the steps of the match it is called for. In
/// the condition of a step those are the ones that have taken an event, and
/// where one of its calls gives a name a value, nothing is said of it.
#[test]
fn a_function_reads_the_steps_that_are_bound_where_it_is_called() {
    let of = |name: &str, steps: &str| {
        format!(
            "var {name} = 5\nfn f() -> any:\n    return {name}.v\npattern P = {steps} within 1m\n\
             stream S = P\n    .emit(x: 1)\n"
        )
    };
    let one = json!(1);
    for (name, steps) in [
        ("a", "A as a -> B where f() == 5.0 as b"),
        ("b", "A as a -> B as b -> C where f() == 7.0 as c"),
        (
            "b",
            "A as a -> B where f() is null as b -> C where f() == 7.0 as c",
        ),
        ("a", "B where f() == 5.0 as b and A as a"),
    ] {
        let program = of(name, steps);
        check_reads(&program, EVENTS, &one);
    }
    // The event itself: by the alias of the source, by its type, by the stream
    // that gives it; and the one that a step judges, by its type.
    let reads = |name: &str, stream: &str| {
        format!(
            "var {name} = 5\nfn f() -> any:\n    return {name}.v\n\
             stream P = A\n    .where(v > 1)\nstream S = {stream}\n"
        )
    };
    for (name, stream) in [
        ("e", "A as e\n    .emit(x: f())"),
        ("A", "A\n    .emit(x: f())"),
        ("P", "P\n    .emit(x: f())"),
    ] {
        check_reads(&reads(name, stream), EVENTS, &json!(5.0));
    }
    let judged = "A as a -> B where f() == 7.0 as b\n    .within(1m)\n    .emit(x: 1)";
    check_reads(&reads("B", judged), EVENTS, &one);
    let said = said_of(&reads("q", "A\n    .emit(x: f())"));
    assert!(said.contains("[W055] `q.v` has no value here"), "{said}");
    // The step that is judged has taken none.
    let program = of("b", "A as a -> B where f() is not null as b");
    let said = said_of(&program);
    assert!(
        said.contains("warning[W055] `b.v` has no value here"),
        "{said}"
    );
    assert_eq!(results(&program, EVENTS), Vec::<Value>::new());
    // The alias of a `NOT` is that of no event.
    let negated = "pattern P = A as a -> NOT D as d -> B where d == b as b within 1m\n\
                   stream S = P\n    .emit(x: 1)\n";
    let said = refused(negated);
    assert!(
        said.contains("`d` has no value here: alone, it stands for an event"),
        "{said}"
    );
    // The match of a join has no `v`, and the event that a step judges has.
    let joined = format!(
        "fn f() -> any:\n    return v\n{LOW_HIGH}stream J = {OF_STREAMS}    .emit(x: f())\n"
    );
    let said = refused(&joined);
    assert!(said.contains("error[E055] `v` has no value here"), "{said}");
    let judged = "stream S = A as a -> B where f() == 7.0 as b\n    .within(1m)\n    .emit(x: 1)\n";
    check_reads(&format!("{joined}{judged}"), EVENTS, &one);
}

/// The name of a stream is that of a field where the match it makes has one:
/// `a_v`, of the step `a`, or one that comes from outside, in an event of a
/// type that a function gives too.
#[test]
fn a_stream_named_as_a_field_of_its_match_reads_that_field() {
    let program = "stream a_v = A as a -> B as b\n    .within(1m)\n    .emit(x: a_v)\n\
                   stream S = a_v\n    .emit(x: x)\n";
    check_reads(program, EVENTS, &json!(5.0));
    let outside = "fn note(x: float):\n    emit Note(k: \"a\", high: x)\nstream N = A\n    \
                   .process(note(v))\nstream Q = B\n    .select(k: k, q: v)\n\
                   stream S = join(Note, Q)\n    .on(Note.k == Q.k)\n    .window(1m)\n    .emit(x: S)\n";
    let events: Events<'_> = &[
        ("Note", r#""k": "a", "S": 3"#),
        ("B", r#""k": "a", "v": 1.0"#),
    ];
    assert_eq!(results(outside, events), [json!({ "x": 3 })]);
    let said = warnings(outside).join("\n");
    assert!(said.contains("[W055] `S` has no value here"), "{said}");
}
