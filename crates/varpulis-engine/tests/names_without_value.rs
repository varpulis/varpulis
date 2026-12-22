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
                "count(m.b)",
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

/// A name in braces in the text of an `.alert()` reads what it reads in an
/// expression, and one that the event does not carry is left as written.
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
        // A constant is no name of the event.
        row(
            "const LIMIT = 5\nstream S = A\n    .select(u: v, LIMIT: LIMIT)\n    .select(u)\n    \
             .alert(message: \"over {@}\")\n    .emit(x: u)\n",
            (
                "LIMIT",
                "5:5",
                [
                    "`LIMIT` has no value here: the `.select()` before gives `u` and nothing else",
                    "give it in a `.select()` before, `LIMIT: LIMIT`",
                ],
            ),
            ("u", json!(5.0)),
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
    let warnings = warned("LIMIT", "A");
    for says in [
        "3:5: warning[W055] `LIMIT` has no value here unless the event carries a field `LIMIT`",
        "give it in a `.select()` before, `LIMIT: LIMIT`",
    ] {
        assert!(warnings.contains(says), "{warnings}");
    }
    // The event has that name.
    for (constant, source) in [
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
