//! What an `and` and an `or` take, in whatever order the events come.
//!
//! An event of an operand that reads a sibling (`B where id == a.id` beside
//! `A as a`) waits for it, in the run it opened and in every run that is open
//! by then. While it waits it is in no operand yet: an absence before the `and`
//! goes on, and under `.stnm()` it opens a run.

use serde_json::{json, Value};
use varpulis_engine::{CompileOptions, Program, TimerClock};

/// The pattern over events of seven types, each with a user `u` and a number `n`.
fn program(pattern: &str, more: &str, emit: &str) -> String {
    let types = ["Vpn", "Badge", "Copy", "Print", "Order", "Cancel", "Other"];
    let declared = types.map(|t| format!("event {t}:\n    u: str\n    n: int\n"));
    format!(
        "{}\npattern P = {pattern}\n    within 1h\nstream S = P{more}\n    .emit({emit})\n",
        declared.concat()
    )
}

/// `(type, user, n)` as the fields of an event.
fn events(of: &[(&'static str, &str, i64)]) -> Vec<(&'static str, String)> {
    of.iter()
        .map(|(kind, u, n)| (*kind, format!(r#""u": "{u}", "n": {n}"#)))
        .collect()
}

/// What `program` gives for these events, a second after each other, then at
/// the end of the input.
fn gives(program: &str, of: &[(&'static str, &str, i64)]) -> Vec<Value> {
    let (given, lost) = gives_and_loses(program, of);
    assert_eq!(lost, 0, "{program}");
    given
}

/// The same, with how many events its `and` let go of (`and_events_evicted`).
fn gives_and_loses(program: &str, of: &[(&'static str, &str, i64)]) -> (Vec<Value>, u64) {
    let mut loaded = Program::compile(program).unwrap_or_else(|e| panic!("{program}\n{e}"));
    let mut out = Vec::new();
    for (at, (kind, fields)) in events(of).iter().enumerate() {
        let (minute, second) = (at / 60, at % 60);
        let time = format!("2026-12-22T10:{minute:02}:{second:02}Z");
        let json = format!(r#"{{"@timestamp": "{time}", {fields}}}"#);
        out.extend(loaded.feed_json(kind, json.as_bytes()).unwrap());
    }
    out.extend(loaded.end_of_input().unwrap());
    let given = out.iter().map(fields_of).collect();
    (given, loaded.losses().and_events_evicted)
}

/// What `program` gives for events of one user, each stamped at its second,
/// which is its `n` too.
fn gives_at(program: &str, of: &[(&str, i64)]) -> Vec<Value> {
    let mut loaded = Program::compile(program).unwrap_or_else(|e| panic!("{program}\n{e}"));
    let mut out = Vec::new();
    for (kind, at) in of {
        let time = format!("2026-12-22T10:00:{at:02}Z");
        let json = format!(r#"{{"@timestamp": "{time}", "u": "ann", "n": {at}}}"#);
        out.extend(loaded.feed_json(kind, json.as_bytes()).unwrap());
    }
    out.extend(loaded.end_of_input().unwrap());
    out.iter().map(fields_of).collect()
}

fn fields_of(emit: &varpulis_engine::Emit) -> Value {
    let mut json = emit.to_json();
    let map = json.as_object_mut().unwrap();
    map.remove("event_type");
    map.remove("timestamp");
    json
}

/// Every order of `of`, each once.
fn orders<T: Copy + PartialEq>(of: &[T]) -> Vec<Vec<T>> {
    if of.is_empty() {
        return vec![Vec::new()];
    }
    let mut all: Vec<Vec<T>> = Vec::new();
    for (at, first) in of.iter().enumerate() {
        if of[..at].contains(first) {
            continue;
        }
        let rest: Vec<T> = [&of[..at], &of[at + 1..]].concat();
        all.extend(orders(&rest).into_iter().map(|mut order| {
            order.insert(0, *first);
            order
        }));
    }
    all
}

const THREE: &str = "Vpn as v and Badge where u == v.u as b and Copy where u == v.u as c";

/// Three operands, two of which read the third: one match in each of the six
/// orders, and in each of the twenty-four of four operands.
#[test]
fn an_and_matches_in_every_order_of_its_events() {
    let three = program(THREE, "", "v: v.n, b: b.n, c: c.n");
    let of_three = [("Vpn", "ann", 1), ("Badge", "ann", 2), ("Copy", "ann", 3)];
    for order in orders(&of_three) {
        assert_eq!(
            gives(&three, &order),
            [json!({"v": 1, "b": 2, "c": 3})],
            "{order:?}"
        );
    }
    // `d` reads `c`, which reads `v`, as `b` does.
    let chain = format!("{THREE} and Print where n > c.n and u == v.u as d");
    let four = program(&chain, "", "v: v.n, b: b.n, c: c.n, d: d.n");
    let of_four = [of_three[0], of_three[1], of_three[2], ("Print", "ann", 4)];
    for order in orders(&of_four) {
        let expected = [json!({"v": 1, "b": 2, "c": 3, "d": 4})];
        assert_eq!(gives(&four, &order), expected, "{order:?}");
    }
}

/// Events of another user, which the operands refuse, change nothing: each
/// user's three events give that user's match, once.
#[test]
fn each_match_holds_the_event_that_opened_its_run_and_comes_once() {
    let vpl = program(THREE, "", "v: v.n, b: b.n, c: c.n");
    let of = [
        ("Badge", "ann", 1),
        ("Copy", "bob", 2),
        ("Copy", "ann", 3),
        ("Vpn", "ann", 4),
        ("Badge", "bob", 5),
    ];
    for order in orders(&of) {
        assert_eq!(
            gives(&vpl, &order),
            [json!({"v": 4, "b": 1, "c": 3})],
            "{order:?}"
        );
    }
    // Both users' three events, the logins last.
    let both = [
        ("Badge", "ann", 1),
        ("Copy", "bob", 2),
        ("Badge", "bob", 3),
        ("Copy", "ann", 4),
        ("Vpn", "bob", 5),
        ("Vpn", "ann", 6),
    ];
    let expected = [
        json!({"v": 5, "b": 3, "c": 2}),
        json!({"v": 6, "b": 1, "c": 4}),
    ];
    assert_eq!(gives(&vpl, &both), expected);
}

/// Where the run's first event reads a sibling that reads another, a sibling
/// it refuses is left out, and the next one that it accepts is taken.
#[test]
fn a_waiting_event_that_the_first_one_refuses_is_left_out() {
    let vpl = program(
        "Vpn as v and Badge where u == v.u as b and Copy where n == b.n as c",
        "",
        "b: b.n, c: c.n",
    );
    let of = [
        ("Copy", "ann", 2),
        ("Badge", "ann", 1),
        ("Badge", "ann", 2),
        ("Vpn", "ann", 0),
    ];
    assert_eq!(gives(&vpl, &of), [json!({"b": 2, "c": 2})]);
}

/// An event of another key does not wait in a run: two operands that compare a
/// field with the same field of a sibling hold events of one key. So a rule
/// without `partition by` finds its match however many come in between, and
/// loses nothing.
#[test]
fn an_event_of_another_key_does_not_wait_in_the_run() {
    let users: Vec<String> = (0..60).map(|n| format!("user {n}")).collect();
    let others = |from: usize| {
        let users = users[from..from + 30].iter().map(String::as_str);
        users.flat_map(|user| [("Badge", user, 0), ("Copy", user, 0)])
    };
    for pattern in [
        THREE,
        "Vpn as v and Badge where v.u == u as b and (Copy where n > 0 and u == v.u as c or Print as c)",
    ] {
        let vpl = program(pattern, "", "v: v.n, b: b.n, c: c.n");
        for (first, second) in [("Badge", "Copy"), ("Copy", "Badge")] {
            let mut of = vec![(first, "ann", 1)];
            of.extend(others(0));
            of.push((second, "ann", 1));
            of.extend(others(30));
            of.push(("Vpn", "ann", 2));
            let expected = [json!({"v": 2, "b": 1, "c": 1})];
            assert_eq!(gives(&vpl, &of), expected, "{pattern}\n{first} first");
        }
    }
}

/// What the conditions have equal follows through any number of siblings:
/// `c.u == b.u` and `b.u == v.u` give `c.u == v.u`. So an event of another
/// user takes no operand of a run that one of the first user's opened, and
/// waits in none, wherever it comes.
#[test]
fn an_equality_follows_through_any_number_of_siblings() {
    for (pattern, kinds) in [
        ("Vpn as v and Badge where u == v.u as b and Copy where u == b.u as c", 3),
        ("Vpn where u == b.u as v and Badge where u == c.u as b and Copy as c", 3),
        ("Vpn as v and Badge as b and Copy where u == v.u and u == b.u as c", 3),
        ("Vpn as v and (Badge where u == v.u as b or Other where u == v.u as b) and Copy where u == b.u as c", 3),
        ("Vpn as v and Badge where u == v.u as b and (Copy where u == b.u as c or Other as c)", 3),
        ("Vpn as v and Badge where u == v.u as b and Copy where u == b.u as c and Print where u == c.u as p", 4),
        ("Order as o -> (Vpn as v and Badge where u == v.u as b and Copy where u == b.u and u == o.u as c)", 3),
    ] {
        let kinds = &["Vpn", "Badge", "Copy", "Print"][..kinds];
        let mut all = orders(kinds);
        if kinds.len() == 4 {
            all.retain(|order| order[0] == "Print");
        }
        let mut cases = Vec::new();
        for order in all {
            for other in kinds {
                cases.extend((0..=order.len()).map(|at| (order.clone(), *other, at)));
            }
        }
        // One arrangement after the other, each with users of its own.
        let names = (0..cases.len()).map(|n| (format!("ann {n}"), format!("bob {n}")));
        let names: Vec<(String, String)> = names.collect();
        let mut of = Vec::new();
        for ((order, other, place), (ann, bob)) in cases.iter().zip(&names) {
            if pattern.starts_with("Order") {
                of.push(("Order", ann.as_str(), 0));
            }
            let mut arranged: Vec<_> = order.iter().map(|kind| (*kind, ann.as_str(), 1)).collect();
            arranged.insert(*place, (*other, bob.as_str(), 2));
            of.extend(arranged);
        }
        let given = gives(&program(pattern, "", "u: v.u, v: v.n, b: b.n, c: c.n"), &of);
        for ((order, other, place), (ann, _)) in cases.iter().zip(&names) {
            let of_ann: Vec<_> = given.iter().filter(|m| m["u"] == ann.as_str()).collect();
            let expected = json!({"u": ann, "v": 1, "b": 1, "c": 1});
            assert_eq!(of_ann, [&expected], "{pattern}\n{order:?}, {other} of another user at {place}");
        }
        assert_eq!(given.len(), cases.len(), "{pattern}");
    }
}

/// An event that makes false a condition of the one that opened the run, or
/// one of its own, is left out as it comes, whatever the siblings still to
/// come will be: the run waits for another, and holds no place for it.
#[test]
fn an_event_that_makes_a_condition_false_is_left_out_as_it_comes() {
    let copy = |condition: &str| {
        let pattern = format!(
            "Vpn as v and Badge where u == v.u as b and Copy where {condition} and u == b.u as c"
        );
        program(&pattern, "", "v: v.n, b: b.n, c: c.n")
    };
    for (condition, n) in [("n > v.n", 9), ("n != v.n", 5)] {
        let of = [
            ("Copy", "ann", 5),
            ("Vpn", "ann", n),
            ("Vpn", "ann", 3),
            ("Badge", "ann", 1),
        ];
        let expected = [json!({"v": 3, "b": 1, "c": 5})];
        assert_eq!(gives(&copy(condition), &of), expected, "{condition}");
    }

    let pattern = "Vpn as v and Badge where n > c.n and u == v.u as b and Copy where u == v.u as c";
    let mut of = vec![("Badge", "ann", 5)];
    of.extend([("Copy", "ann", 9); 25]);
    of.extend([("Copy", "ann", 3), ("Vpn", "ann", 1)]);
    let expected = [json!({"v": 1, "b": 5, "c": 3})];
    assert_eq!(
        gives(&program(pattern, "", "v: v.n, b: b.n, c: c.n"), &of),
        expected
    );

    // Its own, on the step before the `and`.
    for condition in ["n > o.n", "n == o.n + 4"] {
        let pattern =
            format!("Order as o -> (Vpn as v and Badge where {condition} and u == v.u as b)");
        let mut of = vec![("Order", "ann", 5), ("Badge", "ann", 9)];
        of.extend([("Badge", "ann", 3); 25]);
        of.push(("Vpn", "ann", 1));
        let expected = [json!({"v": 1, "b": 9})];
        let vpl = program(&pattern, "", "v: v.n, b: b.n");
        assert_eq!(gives(&vpl, &of), expected, "{condition}");
    }
}

/// After a step nothing says whose events an `and` waits for, until an operand
/// takes one: those of others leave then, and no more of them wait.
#[test]
fn events_that_can_no_longer_be_taken_leave_their_place() {
    let users: Vec<String> = (0..30).map(|n| format!("user {n}")).collect();
    let others =
        |of: std::ops::Range<usize>| users[of].iter().map(|user| ("Copy", user.as_str(), 0));
    let pattern =
        "Order as o -> (Vpn as v and Badge where u == v.u as b and Copy where u == b.u as c)";
    let mut of = vec![("Order", "ann", 0)];
    of.extend(others(0..15));
    of.push(("Vpn", "ann", 1));
    of.extend(others(15..30));
    of.extend([("Copy", "ann", 3), ("Badge", "ann", 2)]);
    let expected = [json!({"v": 1, "b": 2, "c": 3})];
    assert_eq!(
        gives(&program(pattern, "", "v: v.n, b: b.n, c: c.n"), &of),
        expected
    );
}

/// A run begins at the event that opened it, while that one waits too: what a
/// `.not()` forbids is let pass when it is stamped before, and is inside the
/// run once an operand is stamped at or before it.
#[test]
fn a_forbidden_event_stamped_before_the_one_that_waits_is_let_pass() {
    let pattern = "Vpn as v and Badge where u == v.u as b";
    let vpl = program(pattern, "\n    .not(Cancel)", "v: v.n, b: b.n");
    for last in [6, 4] {
        let given = gives_at(&vpl, &[("Badge", 5), ("Cancel", 3), ("Vpn", last)]);
        assert_eq!(given, [json!({"v": last, "b": 5})], "a Vpn at {last} s");
    }
    for (forbidden, last) in [(3, 3), (3, 2), (5, 6), (6, 7)] {
        let given = gives_at(&vpl, &[("Badge", 5), ("Cancel", forbidden), ("Vpn", last)]);
        assert!(given.is_empty(), "a Cancel at {forbidden} s: {given:?}");
    }
}

/// No match has an event without a field that an equality needs. It is left out
/// as it comes, before or after what it is compared with, takes the place of no
/// other, and counts.
#[test]
fn an_event_without_a_field_that_is_compared_is_left_out() {
    let (ann, none) = (r#""u": "ann""#, r#""n": 0"#);
    for (pattern, of) in [
        (
            "Order as o -> (Vpn as v and Badge where u == v.u as b)",
            [("Order", ann), ("Vpn", none), ("Vpn", ann), ("Badge", ann)],
        ),
        (
            "Vpn as v and Badge where u == v.u as b",
            [
                ("Badge", none),
                ("Badge", ann),
                ("Vpn", ann),
                ("Other", ann),
            ],
        ),
    ] {
        let vpl = program(pattern, "", "v: v.u, b: b.u");
        let mut loaded = Program::compile(&vpl).unwrap_or_else(|e| panic!("{vpl}\n{e}"));
        let mut out = Vec::new();
        for (kind, fields) in of {
            let json = format!(r#"{{"@timestamp": "2026-12-22T10:00:00Z", {fields}}}"#);
            out.extend(loaded.feed_json(kind, json.as_bytes()).unwrap());
        }
        let out: Vec<Value> = out.iter().map(fields_of).collect();
        assert_eq!(out, [json!({"v": "ann", "b": "ann"})], "{pattern}");
        assert_eq!(loaded.losses().filters_without_value, 1, "{pattern}");
    }
}

/// An option of an `or` that does not bind the alias that a sibling compares
/// with is in no match: it takes no event, and the run waits for another. One
/// that the sibling can do without takes it.
#[test]
fn an_option_that_a_sibling_cannot_read_takes_no_event() {
    let of = [
        ("Order", "ann", 0),
        ("Vpn", "ann", 1),
        ("Vpn", "ann", 7),
        ("Badge", "ann", 2),
        ("Copy", "ann", 3),
    ];
    let vpn = "Order as o -> ((Vpn where n > 5 as v or Vpn as w)";
    for (badge, expected) in [
        ("Badge where u == v.u as b", json!({"v": 7, "b": 2})),
        ("Badge where n != v.n as b", json!({"v": 7, "b": 2})),
        (
            "(Badge where u == v.u as b or Badge where u == w.u as b)",
            json!({"w": 1, "b": 2}),
        ),
        (
            "(Badge where u == v.u as b or Copy as c)",
            json!({"w": 1, "c": 3}),
        ),
    ] {
        let copy = if badge.contains("Copy") {
            ", c: c.n"
        } else {
            ""
        };
        let vpl = program(
            &format!("{vpn} and {badge})"),
            "",
            &format!("v: v.n, w: w.n, b: b.n{copy}"),
        );
        let given = gives(&vpl, &of);
        let given: Vec<Value> = given
            .iter()
            .map(|m| {
                let there = m
                    .as_object()
                    .unwrap()
                    .iter()
                    .filter(|(_, value)| !value.is_null());
                there
                    .map(|(name, value)| (name.clone(), value.clone()))
                    .collect()
            })
            .collect();
        assert_eq!(given, [expected], "{badge}");
    }

    // What is left of its operand has the equality in every option: the copy
    // of another user is no partner of the badge.
    let pattern = "(Vpn where n > 5 and u == c.u as v or Vpn as w) and Badge where u == v.u as b and Copy as c";
    let of = [
        ("Badge", "ann", 2),
        ("Copy", "bob", 4),
        ("Copy", "ann", 3),
        ("Vpn", "ann", 7),
    ];
    let expected = [json!({"v": 7, "b": 2, "c": 3})];
    let vpl = program(pattern, "", "v: v.n, b: b.n, c: c.n");
    assert_eq!(gives(&vpl, &of), expected);
}

/// The key is compared as the operands compare it: a float is equal to the
/// integer that it is, past 2^53 too, and to no other.
#[test]
fn a_key_is_one_that_a_sibling_is_equal_to() {
    let vpl = "event A:\n    k: float\nevent B:\n    k: int\nevent C:\n    k: int\n\
               pattern P = A as a and B where k == a.k as b and C where k == a.k as c\n    \
               within 1h\nstream S = P\n    .emit(b: b.k, c: c.k)\n";
    let one = 1_i64 << 53;
    for (b, matched) in [(one, true), (one + 1, false)] {
        let mut program = Program::compile(vpl).unwrap_or_else(|e| panic!("{vpl}\n{e}"));
        let mut out = Vec::new();
        for (kind, k) in [
            ("B", b.to_string()),
            ("C", one.to_string()),
            ("A", format!("{one}.0")),
        ] {
            let json = format!(r#"{{"@timestamp": "2026-12-22T10:00:00Z", "k": {k}}}"#);
            out.extend(program.feed_json(kind, json.as_bytes()).unwrap());
        }
        let out: Vec<Value> = out.iter().map(fields_of).collect();
        let wanted = matched.then(|| json!({"b": b, "c": one}));
        assert_eq!(out, Vec::from_iter(wanted), "{b}");
    }
}

/// Twenty events wait in a run at most: past it the oldest leaves, and the
/// one that opened the run stays. An event that comes to a full run counts,
/// once however many runs are full.
#[test]
fn the_event_that_opened_the_run_stays_when_others_leave_at_the_cap() {
    // The two that wait compare different fields: nothing says their key.
    let vpl = program(
        "Vpn as v and Badge where u == v.u as b and Copy where n == v.n as c",
        "",
        "v: v.n, b: b.n, c: c.n",
    );
    let mut of = vec![("Badge", "ann", 1), ("Badge", "ann", 2)];
    of.extend((0..30).map(|n| ("Copy", "bob", n)));
    of.extend([("Copy", "bob", 40), ("Vpn", "ann", 40)]);
    let expected = [1, 2].map(|b| json!({"v": 40, "b": b, "c": 40}));
    // Each run has nineteen places beside its first event, for 31 copies.
    assert_eq!(gives_and_loses(&vpl, &of), (expected.to_vec(), 12));
    // The copy that the login reads was let go of.
    of.pop();
    of.push(("Vpn", "ann", 3));
    assert_eq!(gives_and_loses(&vpl, &of), (Vec::new(), 12));
}

const INVOICED: &str =
    "Order as o -> NOT Cancel where u == o.u -> (Vpn where u == o.u as v and Badge where n == v.n as b)";

/// An absence before an `and` ends with the first event an operand takes. An
/// event that waits for a sibling is taken, or not, once the sibling is there:
/// what the absence forbids, read since, cancels the run when it is not.
#[test]
fn an_event_that_waits_ends_the_absence_before_the_and_only_if_it_is_taken() {
    let vpl = program(INVOICED, "", "o: o.n, v: v.n, b: b.n");
    let order = ("Order", "ann", 0);
    let cancel = ("Cancel", "ann", 0);
    let (mine, other) = (("Badge", "ann", 7), ("Badge", "bob", 9));
    let login = ("Vpn", "ann", 7);
    let matched = [json!({"o": 0, "v": 7, "b": 7})];
    // Another's badge waits, and no operand takes it: the order was cancelled first.
    assert_eq!(
        gives(&vpl, &[order, other, cancel, login, mine]),
        [] as [Value; 0]
    );
    assert_eq!(
        gives(&vpl, &[order, other, cancel, mine, login]),
        [] as [Value; 0]
    );
    // The order's own badge came before the cancellation, and is taken.
    assert_eq!(gives(&vpl, &[order, mine, cancel, login]), matched);
    assert_eq!(gives(&vpl, &[order, other, mine, cancel, login]), matched);
    assert_eq!(gives(&vpl, &[order, other, mine, login]), matched);
    // A cancellation after an operand took an event is past the absence.
    assert_eq!(gives(&vpl, &[order, login, cancel, mine]), matched);
}

/// So does one that is read late, stamped inside the closure that the absence
/// follows: it comes after the event that waits, which an operand takes.
#[test]
fn an_event_that_waits_ends_the_absence_before_a_forbidden_one_that_is_late() {
    let pattern =
        "Order as o -> all Print as p -> NOT Cancel -> (Vpn as v and Badge where u == v.u as b)";
    let vpl = program(pattern, "\n    .longest()", "p: count(p), v: v.n, b: b.n");
    let printed = [("Order", 0), ("Print", 5), ("Print", 8)];
    let gives = |of: [(&str, i64); 3]| gives_at(&vpl, &[&printed[..], &of[..]].concat());
    for late in [6, 9] {
        let given = gives([("Badge", 10), ("Cancel", late), ("Vpn", 12)]);
        assert_eq!(given, [json!({"p": 2, "v": 12, "b": 10})], "at {late} s");
        let given = gives([("Cancel", late), ("Badge", 10), ("Vpn", 12)]);
        assert!(given.is_empty(), "first, at {late} s: {given:?}");
    }
}

/// The same in an alternative of an `or`, and in a program put back from its
/// snapshot between the forbidden event and the one that decides.
#[test]
fn a_snapshot_keeps_what_the_absence_before_the_and_has_seen() {
    let alternative = format!("{} or Other as x)", INVOICED.replace("-> (", "-> (("));
    for pattern in [INVOICED, &alternative] {
        let vpl = program(pattern, "", "o: o.n, b: b.n");
        let first = [
            ("Order", "ann", 0),
            ("Badge", "bob", 9),
            ("Cancel", "ann", 0),
        ];
        let kept = [
            ("Order", "ann", 0),
            ("Badge", "ann", 7),
            ("Cancel", "ann", 0),
        ];
        let last = [("Vpn", "ann", 7), ("Badge", "ann", 7)];
        assert_eq!(
            across_a_restore(&vpl, &first, &last),
            [] as [Value; 0],
            "{pattern}"
        );
        assert_eq!(
            across_a_restore(&vpl, &kept, &last),
            [json!({"o": 0, "b": 7})],
            "{pattern}"
        );
    }
}

fn across_a_restore(
    vpl: &str,
    first: &[(&'static str, &str, i64)],
    last: &[(&'static str, &str, i64)],
) -> Vec<Value> {
    let options = CompileOptions::new().timer_clock(TimerClock::Host);
    let load = || Program::compile_with(vpl, &options).unwrap_or_else(|e| panic!("{vpl}\n{e}"));
    let (mut program, mut out) = (load(), Vec::new());
    for (at, (kind, fields)) in events(&[first, last].concat()).iter().enumerate() {
        if at == first.len() {
            let snapshot = program.snapshot().unwrap();
            program = load();
            program.restore(&snapshot).unwrap();
        }
        let json = format!(r#"{{"@timestamp": "2026-12-22T10:00:{at:02}Z", {fields}}}"#);
        out.extend(program.feed_json(kind, json.as_bytes()).unwrap());
    }
    out.extend(program.end_of_input().unwrap());
    out.iter().map(fields_of).collect()
}

/// Under `.strict()` each event a run reads is in one of its steps: an event
/// that waited in an `and`, and that no operand takes, ends the run.
#[test]
fn under_strict_an_event_that_no_operand_takes_at_last_ends_the_run() {
    let vpl = program(
        "Order as o -> (Vpn as v and Badge where u == v.u as b)",
        "\n    .strict()",
        "v: v.n, b: b.n",
    );
    let (order, login) = (("Order", "ann", 0), ("Vpn", "ann", 1));
    let (mine, other) = (("Badge", "ann", 2), ("Badge", "bob", 3));
    assert_eq!(
        gives(&vpl, &[order, mine, login]),
        [json!({"v": 1, "b": 2})]
    );
    assert_eq!(gives(&vpl, &[order, other, mine, login]), [] as [Value; 0]);
    assert_eq!(gives(&vpl, &[order, mine, other, login]), [] as [Value; 0]);
}

/// Under `.strict()` an event stamped more than the `within` before those a
/// run holds is hidden from it, as from a run past its first step.
#[test]
fn under_strict_an_event_stamped_too_long_before_does_not_end_a_starting_and() {
    let declared = "event A:\n    n: int\nevent B:\n    n: int\n";
    let vpl = format!(
        "{declared}pattern P = A as a and B where n == a.n as b\n    within 10s\n\
         stream S = P\n    .strict()\n    .emit(a: a.n, b: b.n)\n"
    );
    let mut program = Program::compile(&vpl).unwrap_or_else(|e| panic!("{vpl}\n{e}"));
    let mut out = Vec::new();
    // The As are read thirty seconds behind the Bs.
    for (kind, second, n) in [("B", 40, 1), ("A", 10, 0), ("A", 41, 1)] {
        let json = format!(r#"{{"@timestamp": "2026-12-22T10:00:{second}Z", "n": {n}}}"#);
        out.extend(program.feed_json(kind, json.as_bytes()).unwrap());
    }
    let out: Vec<Value> = out.iter().map(fields_of).collect();
    assert_eq!(out, [json!({"a": 1, "b": 1})]);
}

/// Under `.stnm()` an event that a run takes opens no run, and one that waits
/// is not taken yet: it opens one, whose match is its own.
#[test]
fn under_stnm_an_event_that_waits_opens_a_run() {
    let vpl = program(
        "Vpn as v and Badge where u == v.u as b and Copy where n == b.n as c",
        "\n    .stnm()",
        "v: v.n, b: b.n, c: c.n",
    );
    let of = [
        ("Vpn", "ann", 0),
        ("Copy", "bob", 5),
        ("Vpn", "bob", 1),
        ("Badge", "bob", 5),
    ];
    assert_eq!(gives(&vpl, &of), [json!({"v": 1, "b": 5, "c": 5})]);
}

/// Under `.stnm()` an event that starts an alternative of an `or` opens no
/// run, though the absence before the `or` forbids it to the others.
#[test]
fn under_stnm_an_event_that_a_copy_takes_opens_no_run() {
    let vpl = program(
        "Badge as p -> NOT Badge -> (Copy where u == p.u as c or (Badge where n < p.n as w -> Print as d))",
        "\n    .stnm()",
        "p: p.n, w: w.n, c: c.n, d: d.n",
    );
    let of = [
        ("Badge", "ann", 4),
        ("Badge", "bob", 3),
        ("Print", "ann", 1),
        ("Copy", "bob", 2),
    ];
    let expected = [json!({"p": 4, "w": 3, "d": 1})];
    assert_eq!(gives(&vpl, &of), expected);
}

/// An `or` inside an `or`, one event completing two alternatives of the inner
/// one: the leftmost gives the match, once, whichever started first.
#[test]
fn an_event_that_completes_two_alternatives_of_an_inner_or_gives_one_match() {
    let vpl = program(
        "Vpn as v -> (Cancel as k or (Order as o -> ((Badge as b -> Print as p) \
         or (Copy as c -> Print as q))))",
        "",
        "b: b.n, c: c.n, p: p.n, q: q.n",
    );
    let (login, order, print) = (("Vpn", "ann", 0), ("Order", "ann", 1), ("Print", "ann", 9));
    let (badge, copy) = (("Badge", "ann", 2), ("Copy", "ann", 3));
    let left = [json!({"b": 2, "p": 9})];
    assert_eq!(gives(&vpl, &[login, order, badge, copy, print]), left);
    assert_eq!(gives(&vpl, &[login, order, copy, badge, print]), left);
    let right = [json!({"c": 3, "q": 9})];
    assert_eq!(gives(&vpl, &[login, order, copy, print]), right);
}

/// Where an `or` starts an alternative of another, the first alternative of the
/// inner one to be complete ends its others, those that an event started and
/// those that none has yet. The outer `or` stays open.
#[test]
fn the_first_complete_alternative_of_an_inner_or_ends_the_others() {
    let either = "((((Badge where n > 1 as b -> Copy as c) or Badge where n < 3 as x) \
                  -> Print as p) or Order as o)";
    let badge = |n| ("Badge", "ann", n);
    let (login, copy, print) = (("Vpn", "ann", 0), ("Copy", "ann", 7), ("Print", "ann", 8));
    let emit = "b: b.n, c: c.n, x: x.n, p: p.n, o: o.n";
    let first = program(either, "", emit);
    let after = program(&format!("Vpn as v -> {either}"), "", emit);
    // Badge 2 starts the left alternative and completes the right one.
    let right = |x| [json!({"x": x, "p": 8})];
    assert_eq!(gives(&first, &[badge(2), copy, print]), right(2));
    assert_eq!(gives(&after, &[login, badge(2), copy, print]), right(2));
    // Badge 5 comes too late to start the left one.
    let of = [login, badge(1), badge(5), copy, print];
    assert_eq!(gives(&after, &of), right(1));
    let left = [json!({"b": 5, "c": 7, "p": 8})];
    assert_eq!(gives(&after, &[login, badge(5), copy, print]), left);
    let of = [login, badge(1), badge(5), copy, ("Order", "ann", 9), print];
    assert_eq!(gives(&after, &of), [json!({"o": 9})]);

    // Under `.stnm()`: an alternative that has ended takes no event, so the
    // third badge opens a run.
    let vpl = program(
        "Badge as s -> (((Badge as x or (Badge as b -> Badge as c)) -> Print as p) or Order as o)",
        "\n    .stnm()",
        "s: s.n, x: x.n, p: p.n",
    );
    let of = [badge(1), badge(2), badge(3), print, badge(5), print];
    let expected = [(1, 2), (3, 5)].map(|(s, x)| json!({"s": s, "x": x, "p": 8}));
    assert_eq!(gives(&vpl, &of), expected);
}

/// What each program shows, its pattern, what its stream says of it if it does,
/// the events, and what comes: a match by the places of its events, or a count.
///
/// `B.7.5` is a B whose `k` is 7 and whose `v` is 5: 1 and 0 when left out. An
/// event comes a second after the one before, `B+2` two seconds after, `B@20` at
/// second 20; `20*B` is twenty of them.
const PROGRAMS: &str = "
The B that fits the A came after an N: that another N follows it changes nothing.
    X as x -> NOT N -> (A as a and B where k == a.k as b) within 1h
    X B.9 N B.1 N A.1
    nothing

What the operands take came after the N: a C that waited before it fits neither.
    X as x -> NOT N -> (A as a and B where k == a.k as b and C where k == b.k as c) within 1h
    X C.1 N B.7 A.7 C.7
    nothing

An N read once an operand has taken an event changes nothing.
    X as x -> NOT N -> (A as a and B where k == a.k as b and C as c) within 1h
    X B.1 A.1 N C
    a3 b2 c5 x1

The event that waits is the forbidden one.
    X as x -> NOT B where v == 5 -> (A as a and B where k == a.k as b) within 1h
    X B.9.5 B.1 A.1
    nothing

It is, and comes while another waits.
    X as x -> NOT B where v == 5 -> (A as a and B where k == a.k as b) within 1h
    X B.8 B.9.5 B.1 A.1
    nothing

It is, in an alternative.
    X as x -> NOT B where v == 5 -> ((A as a and B where k == a.k as b) or C as c) within 1h
    X B.9.5 B.1 A.1
    nothing

The only event that came before the N leaves a full run: the run is over.
    X as x -> NOT N -> (A as a and B where k == a.k as b) within 1h
    X B.9 N 20*B.8 B.1 A.1
    and_events_evicted=1

Two absences before the `and`: the first one watches what waits too.
    X as x -> NOT N -> NOT D -> (A as a and B where k == a.k as b) within 1h
    X B.9 N B.1 A.1
    nothing

A B that waits is not taken: it opens a run.
    B as s -> (A as a and B where k == a.k as b) within 1h
    .stnm()
    B.1 B.2 A.2 B.2
    a3 b2 s1, a3 b4 s2

So does one that waits in an alternative.
    B as s -> ((A as a and B where k == a.k as b) or C as c) within 1h
    .stnm()
    B.1 B.2 A.2 B.2
    a3 b2 s1, a3 b4 s2

An event that a copy takes opens no run, though the `.not()` reads it too.
    A as s -> ((A as a -> B as b) or C as c) within 1h
    .stnm().not(A where k == a.k)
    A.1 A.2 C
    c3 s1

An event that a copy takes opens no run, though it ends the run that was copied.
    B as p -> NOT B -> (C where v == p.v as c or (B where v < p.v as w -> D as d)) within 1h
    .stnm()
    B.1.4 B.1.3 D C.1.3
    d3 p1 w2

The same with a key.
    B as p -> NOT B -> (C where v == p.v as c or (B where v < p.v as w -> D as d)) within 1h partition by k
    .stnm()
    B.1.4 B.1.3 D C.1.3
    d3 p1 w2

Of two events that wait for one operand, the first is taken.
    X as x -> (A as a and B where k == a.k as b) within 1h
    X B.1 B.1 A.1
    a4 b2 x1

The window counts the event that waits: the C at 5 is too long before it.
    A as a and C as c and B where k == c.k as b within 10s
    B@20 A@12 C@5 C@13
    a2 b1 c4, sequence_steps_out_of_order=3

An event that waited is too long before the A.
    A as a and B where k == a.k as b and C where k == a.k as c within 10s
    C@10 B@5 A@16 B@17
    a3 b4 c1, sequence_steps_out_of_order=1

Events that do not fit in the window take no place.
    A as a and B where k == a.k as b and C where k == a.k as c within 10s
    B@20 C@15 20*C@5 A@21
    a23 b1 c2, sequence_steps_out_of_order=21

An event that the window has passed leaves without being counted.
    D as d and A as a and B where k == a.k as b and C where k == a.k as c within 10s
    B@20 19*C@15 D@28 C@22 C@22
    sequence_steps_out_of_order=21

The C at 5, too long before the B that waits, is hidden: it does not end the run.
    A as a and C as c and B where k == c.k as b within 10s
    .strict()
    B@20 A@12 C@5 C@13
    a2 b1 c4

An event of another key does not wait.
    A as a and B where k == a.k as b and C where k == a.k as c within 1h
    B.1 C.2 C.1 A.1
    a4 b1 c3

An alternative of the inner `or` is complete: the other is over, though it is the run's own.
    X as x -> ((((A as a -> B as b) or (C as c -> D as d)) -> Y where k == d.k as y) or (N as e -> Z as z)) within 1h
    X A N C B D Y
    nothing

One event completes an alternative of each: the leftmost of the outer `or` counts first.
    X as x -> ((A as a -> (N as q or (B as b -> Y as y))) or (D as d -> (Y as z or N as r))) within 1h
    X A D B Y
    a2 b4 x1 y5

One event completes two alternatives of the inner `or`: the leftmost alone goes on.
    X as x -> (((A as a or A where v == 5 as b) -> B where k == b.k as c) or (N as e -> Z as z)) within 1h
    X A.1.5 B.1
    nothing

A log lags: once an alternative is complete, the run takes no other. The runs
that the last thirty opened could have taken the C, had it come in order.
    X as x -> ((A as a -> B as b) or (C as c -> D as d)) within 10s
    X@0 A@1 X@100 29*X+2 B@2 C@3 D@4
    a2 b33 x1, sequence_steps_out_of_order=1

A log lags: once the inner `or` is complete, the outer one is still open, as it
is to the last thirty, which could have taken the N.
    X as x -> ((((A as a -> B as b) or C as c) -> Y as y) or (N as e -> Z as z)) within 10s
    X@0 A@1 X@100 29*X+2 B@2 N@3 Z@4
    e34 x1 z35, sequence_steps_out_of_order=1

Each run that an alternative opens ends by itself.
    A as p or (A as q and B as b and D as d) within 1h
    B B A D
    p3, b1 d4 q3, b2 d4 q3

An event out of order that only a started alternative could have taken is not counted.
    X as x -> ((B as b -> C as c) or N as d) within 1h
    X@100 B@101 B@95
    nothing

One that would have waited is.
    X as x -> (A as a and B where k == a.k as b) within 1h
    X@100 B@95
    sequence_steps_out_of_order=1

An N comes while a B waits that no A will fit.
    X as x -> NOT N -> (A as a and B where k == a.k as b) within 1h
    X B.9 N B.1 A.1
    nothing

An N dated in the closure comes once a B waits.
    X as x -> all Y as y -> NOT N -> (A as a and B where k == a.k as b) within 1h
    X@0 Y@5 Y@8 B.9@10 N@6 B.1@11 A.1@12
    nothing

The first of two absences is broken while a B waits.
    X as x -> NOT N -> NOT D -> (A as a and B where k == a.k as b) within 1h
    X B.9 N B.1 A.1
    nothing
";

/// Each of [`PROGRAMS`] gives what it says, stopped and restored before each event too.
#[test]
fn each_program_gives_what_it_says() {
    let mut wrong = Vec::new();
    let programs: Vec<&str> = PROGRAMS.trim().split("\n\n").collect();
    assert_eq!(programs.len(), 31);
    for text in programs {
        let (says, lines) = text.split_once("\n    ").unwrap();
        let lines: Vec<&str> = lines.lines().map(str::trim).collect();
        let (pattern, more, events, expected) = match lines[..] {
            [pattern, events, expected] => (pattern, "", events, expected),
            [pattern, more, events, expected] => (pattern, more, events, expected),
            _ => panic!("{text}"),
        };
        let aliases = pattern.split(" as ").skip(1);
        let mut aliases: Vec<&str> = aliases.map(|rest| &rest[..1]).collect();
        aliases.sort_unstable();
        let emit: Vec<String> = aliases.iter().map(|a| format!("{a}: {a}.n")).collect();
        let vpl = format!(
            "{}pattern P = {pattern}\nstream S = P{more}.emit({})\n",
            ["A", "B", "C", "D", "N", "X", "Y", "Z"]
                .map(|t| format!("event {t}:\n    k: int\n    v: int\n    n: int\n"))
                .concat(),
            emit.join(", ")
        );
        let mut loaded = Program::compile(&vpl).unwrap_or_else(|e| panic!("{says}\n{e}"));
        let mut again = Program::compile(&vpl).unwrap();
        let (mut out, mut after) = (Vec::new(), Vec::new());
        for (kind, json) in read_events(events) {
            out.extend(loaded.feed_json(&kind, json.as_bytes()).unwrap());
            let snapshot = again.snapshot().unwrap();
            again = Program::compile(&vpl).unwrap();
            again.restore(&snapshot).unwrap();
            after.extend(again.feed_json(&kind, json.as_bytes()).unwrap());
        }
        out.extend(loaded.end_of_input().unwrap());
        after.extend(again.end_of_input().unwrap());
        let of_match = |emit: &varpulis_engine::Emit| {
            let fields = fields_of(emit);
            let of = |a: &&str| fields.get(*a).map(|n| format!("{a}{n}"));
            let events: Vec<String> = aliases.iter().filter_map(of).collect();
            events.join(" ")
        };
        let mut given: Vec<String> = out.iter().map(of_match).collect();
        let after: Vec<String> = after.iter().map(of_match).collect();
        assert_eq!(after, given, "restored: {says}\n{vpl}");
        let losses = loaded.losses();
        for (name, count) in [
            ("and_events_evicted", losses.and_events_evicted),
            (
                "sequence_steps_out_of_order",
                losses.sequence_steps_out_of_order,
            ),
        ] {
            given.extend((count > 0).then(|| format!("{name}={count}")));
        }
        let given = if given.is_empty() {
            "nothing".to_string()
        } else {
            given.join(", ")
        };
        if given != expected {
            wrong.push(format!("{says} {expected} expected, {given} given"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The events that a line of [`PROGRAMS`] names: the type of each and its
/// fields, `n` being its place.
fn read_events(line: &str) -> Vec<(String, String)> {
    let start = chrono::DateTime::from_timestamp(1_600_000_000, 0).unwrap();
    let (mut events, mut last) = (Vec::new(), -1);
    for word in line.split(' ') {
        let (times, word) = word.split_once('*').unwrap_or(("1", word));
        for _ in 0..times.parse::<usize>().unwrap() {
            let (event, second) = match (word.split_once('@'), word.split_once('+')) {
                (Some((event, second)), _) => (event, second.parse::<i64>().unwrap()),
                (_, Some((event, later))) => (event, last + later.parse::<i64>().unwrap()),
                _ => (word, last + 1),
            };
            last = second;
            let mut parts = event.split('.');
            let kind = parts.next().unwrap().to_string();
            let (k, v) = (parts.next().unwrap_or("1"), parts.next().unwrap_or("0"));
            let time = (start + chrono::Duration::seconds(second)).to_rfc3339();
            let n = events.len() + 1;
            let json = format!(r#"{{"@timestamp": "{time}", "k": {k}, "v": {v}, "n": {n}}}"#);
            events.push((kind, json));
        }
    }
    events
}

/// Operands that compare their key with one another, each with any of those before it,
/// give what a pattern partitioned by that key does, whatever the order of the events.
#[test]
fn a_chain_of_equal_keys_is_a_partition() {
    let mut state = 11_u64;
    let mut pick = |n: u64| {
        state = state.wrapping_mul(6_364_136_223_846_793_005);
        state = state.wrapping_add(1_442_695_040_888_963_407);
        (state >> 33) % n
    };
    let mut matches = 0;
    for _ in 0..120 {
        let count = 3 + pick(2) as usize;
        let names = &["A", "B", "C", "D"][..count];
        let alias = |at: usize| names[at].to_lowercase();
        let own = |at: usize| format!("{} as {}", names[at], alias(at));
        let compared: Vec<String> = (0..count)
            .map(|at| match at {
                0 => own(0),
                _ => {
                    let other = alias(pick(at as u64) as usize);
                    let (name, own) = (names[at], alias(at));
                    format!("{name} where k == {other}.k as {own}")
                }
            })
            .collect();
        let keyed: Vec<String> = (0..count).map(own).collect();
        let emit: Vec<String> = (0..count)
            .map(alias)
            .map(|a| format!("{a}: {a}.n"))
            .collect();
        let program = |operands: &[String], key: &str| {
            format!(
                "pattern P = ({}) within 1h{key}\nstream S = P.emit({})\n",
                operands.join(" and "),
                emit.join(", ")
            )
        };
        let events: Vec<(&str, String)> = (0..12)
            .map(|n| {
                let name = names[pick(count as u64) as usize];
                (name, format!("{{\"k\": {}, \"n\": {n}}}", pick(2)))
            })
            .collect();
        let given = |vpl: &str| {
            let mut loaded = Program::compile(vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
            let mut out = Vec::new();
            for (kind, json) in &events {
                let emits = loaded.feed_json(kind, json.as_bytes()).unwrap();
                let mut texts: Vec<String> = emits
                    .iter()
                    .map(|e| format!("{:?}", fields_of(e)))
                    .collect();
                texts.sort();
                out.push(texts);
            }
            out
        };
        let (chain, partition) = (program(&compared, ""), program(&keyed, " partition by k"));
        let meant = given(&partition);
        assert_eq!(given(&chain), meant, "{chain}{partition}{events:?}");
        matches += meant.concat().len();
    }
    assert!(matches > 300, "{matches}");
}
