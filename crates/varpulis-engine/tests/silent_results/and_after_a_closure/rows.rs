//! Logs whose matches the rule gives by hand. The simulator is held to them, then the engine, whole
//! and restored from a snapshot after each event, or after two of a long log.
//!
//! In a log, `D3(v2,w1)` is the third event, a D, stamped at three seconds; a field that is not
//! written is 0. `b{2,4} c6 d5` is a match whose closure has the events 2 and 4, and the operands
//! `c` and `d` the events 6 and 5; `b{2,3}+1` has one event more, past its list.

use super::With::{Closure, First, Number, Sibling};
use super::{Ask, Case, Emission, Filter, Match, Seen, ALIASES};
use crate::engine::Feeding;

/// What `c`, `d` and `e` are compared with, in the operands after them.
const V_OF_C: Ask = ("v", "==", Sibling(0));
const V_OF_D: Ask = ("v", "==", Sibling(1));

fn step(ty: &'static str, asks: &[Ask]) -> Filter {
    let asks = asks.to_vec();
    Filter { ty, asks }
}

/// `(E as c and D where v == c.v as d)`.
fn two() -> Vec<Filter> {
    vec![step("E", &[]), step("D", &[V_OF_C])]
}

/// `(E as c and D where v == c.v as d and F where v == d.v as e)`.
fn three() -> Vec<Filter> {
    [two(), vec![step("F", &[V_OF_D])]].concat()
}

/// `A as a -> all B as b -> (…)` under `.longest()`, over a log.
fn longest(log: &str, operands: Vec<Filter>) -> Case {
    let seen = |(place, text): (usize, &str)| {
        let (named, fields) = text.split_once('(').unwrap_or((text, ""));
        let place = place as i64 + 1;
        assert_eq!(named[1..], place.to_string(), "{log}");
        let types = ["A", "B", "C", "D", "E", "F", "X"];
        let value = |field: &str| {
            let mut fields = fields.trim_end_matches(')').split(',');
            let value = fields.find_map(|text| text.strip_prefix(field));
            value.map_or(0, |value| value.parse().expect("a number"))
        };
        Seen {
            ty: types
                .into_iter()
                .find(|ty| named.starts_with(ty))
                .expect("a type"),
            at: 1000 * place,
            v: value("v"),
            w: value("w"),
            k: "u",
        }
    };
    Case {
        closure: step("B", &[]),
        strict: false,
        absence: None,
        ways: vec![operands],
        emission: Emission::Longest,
        stnm: false,
        keyed: false,
        within: 60_500,
        log: log.split(' ').enumerate().map(seen).collect(),
        restart: 0,
        ends_at_a_wait: false,
    }
}

/// The same under `.each()`.
fn each(log: &str, operands: Vec<Filter>) -> Case {
    Case {
        emission: Emission::Each,
        ..longest(log, operands)
    }
}

/// The same with `NOT X` after the closure.
fn without_x(case: Case) -> Case {
    Case {
        absence: Some(step("X", &[])),
        ..case
    }
}

/// `2,3,4`, or with a type `B2 B3 B4`.
fn places(ty: &str, first: usize, last: usize) -> String {
    let places = (first..=last).map(|place| format!("{ty}{place}"));
    places
        .collect::<Vec<_>>()
        .join(if ty.is_empty() { "," } else { " " })
}

impl Case {
    /// A match as the rows write it.
    fn written(&self, found: &Match) -> String {
        let listed: Vec<String> = found.listed.iter().map(|b| (b + 1).to_string()).collect();
        let more = if found.more > 0 {
            format!("+{}", found.more)
        } else {
            String::new()
        };
        let took = found.took.iter().zip(&ALIASES[3 * found.way..]);
        let took: Vec<String> = took
            .map(|(of, alias)| format!("{alias}{}", of + 1))
            .collect();
        format!("b{{{}}}{more} {}", listed.join(","), took.join(" "))
    }
}

fn rows() -> Vec<(Case, String)> {
    let mut rows = vec![
        // The D that waited is refused: it had ended nothing.
        (
            longest("A1 B2 D3(v0) B4 D5(v2) E6(v2)", two()),
            "b{2,4} c6 d5",
        ),
        (
            longest("A1 B2 D3(v0) B4 E5(v2) D6(v2)", two()),
            "b{2,4} c5 d6",
        ),
        // It is taken: the `and` began with it.
        (longest("A1 B2 D3(v2) B4 E5(v2)", two()), "b{2} c5 d3"),
        // The closure ends at the first that is taken.
        (
            longest("A1 B2 D3(v0) B4 E5(v2) B6 D7(v2)", two()),
            "b{2,4} c5 d7",
        ),
        (
            each("A1 B2 D3(v0) B4 D5(v2) E6(v2)", two()),
            "b{2} c6 d5; b{2,4} c6 d5",
        ),
        (each("A1 B2 D3(v2) B4 E5(v2)", two()), "b{2} c5 d3"),
        (
            Case {
                emission: Emission::Subsets,
                ..longest("A1 B2 D3(v0) B4 D5(v2) E6(v2)", two())
            },
            "b{2} c6 d5; b{4} c6 d5; b{2,4} c6 d5",
        ),
        // Beside the B3 that the closure refuses, one that it fits waits too: it is the closure's
        // until the `and` takes it.
        (
            Case {
                closure: step("B", &[("w", "!=", Number(0))]),
                ..longest(
                    "A1 B2(w2) B3 B4(w2) D5(w2) B6(w2)",
                    vec![step("D", &[]), step("B", &[("w", "==", Sibling(0))])],
                )
            },
            "b{2} c5 d4",
        ),
        (
            Case {
                closure: step("B", &[("w", "!=", Number(0))]),
                ..longest(
                    "A1 B2(w2) B3 B4(w1) D5(w2) B6(w2)",
                    vec![step("D", &[]), step("B", &[("w", "==", Sibling(0))])],
                )
            },
            "b{2,4} c5 d6",
        ),
        // Of three, the last that is taken came first.
        (
            longest("A1 B2 F3(v2) B4 E5(v2) D6(v2)", three()),
            "b{2} c5 d6 e3",
        ),
        (
            longest("A1 B2 F3(v0) B4 E5(v2) D6(v2) F7(v2)", three()),
            "b{2,4} c5 d6 e7",
        ),
        // After an X, what waited before it can begin the `and`, and nothing else.
        (
            without_x(longest("A1 B2 D3(v2) X4 E5(v2)", two())),
            "b{2} c5 d3",
        ),
        (without_x(longest("A1 B2 X3 D4(v2) E5(v2)", two())), ""),
        (
            without_x(longest("A1 B2 D3(v0) X4 D5(v2) E6(v2)", two())),
            "",
        ),
        (
            without_x(longest("A1 B2 D3(v2) B4 X5 E6(v2)", two())),
            "b{2} c6 d3",
        ),
        (
            without_x(each("A1 B2 D3(v0) X4 B5 D6(v2) E7(v2)", two())),
            "",
        ),
        (
            without_x(longest("A1 B2 F3(v2) X4 E5(v2) D6(v2)", three())),
            "b{2} c5 d6 e3",
        ),
        (
            without_x(longest("A1 B2 F3(v0) X4 E5(v2) D6(v2) F7(v2)", three())),
            "",
        ),
        // An X after the first that is taken forbids nothing.
        (
            without_x(longest("A1 B2 D3(v0) B4 E5(v2) X6 D7(v2)", two())),
            "b{2,4} c5 d7",
        ),
        // `all strict B`: what waits ends the closure.
        (
            Case {
                strict: true,
                ..longest("A1 B2 D3(v0) B4 D5(v2) E6(v2)", two())
            },
            "b{2} c6 d5",
        ),
        // Each alternative has its own closure.
        (
            Case {
                ways: vec![two(), vec![step("F", &[])]],
                ..longest("A1 B2 D3(v2) B4 F5", two())
            },
            "b{2,4} f5",
        ),
        (
            Case {
                ways: vec![vec![step("F", &[])], two()],
                ..longest("A1 B2 D3(v2) B4 E5(v2)", two())
            },
            "b{2} f5 g3",
        ),
    ];
    // Beside an event that waits, one that an operand could take waits, the closure's or not.
    let b_after = |is| {
        let d = step("E", &[("w", "==", Sibling(0))]);
        vec![step("D", &[]), d, step("B", &[("w", is, Sibling(1))])]
    };
    let taken = "b{2} c5 d3 e4";
    rows.extend([
        (longest("A1 B2 E3(w1) B4(w1) D5(w1)", b_after(">=")), taken),
        (each("A1 B2 E3(w1) B4(w1) D5(w1)", b_after("==")), taken),
        // The first that came is asked first, and one that nothing takes is in no match.
        (
            longest("A1 B2 E3(w1) B4 B5(w1) B6(w1) D7(w1)", b_after("==")),
            "b{2} c7 d3 e5",
        ),
        (
            longest("A1 B2 E3(w1) B4 D5(w1) B6(w1)", b_after("==")),
            "b{2} c5 d3 e6",
        ),
        (
            without_x(longest("A1 B2 E3(w1) B4(w1) X5 D6(w1)", b_after("=="))),
            "b{2} c6 d3 e4",
        ),
    ]);
    // `w >= b.w`: the Bs are told apart, and the first event that waits ends the closure.
    let past_b = || vec![step("E", &[]), step("D", &[V_OF_C, ("w", ">=", Closure)])];
    rows.extend([
        (
            longest("A1 B2(w1) D3(v2,w5) B4(w9) E5(v2)", past_b()),
            "b{2} c5 d3",
        ),
        (
            longest("A1 B2(w1) D3(v0,w5) B4(w9) E5(v2) D6(v2,w5)", past_b()),
            "b{2} c5 d6",
        ),
        (
            each("A1 B2(w1) D3(v0,w5) B4(w1) E5(v2) D6(v2,w5)", past_b()),
            "b{2} c5 d6",
        ),
        // Below the last B, the D does not wait.
        (
            longest("A1 B2(w1) D3(v2) B4(w2) E5(v2) D6(v2,w5)", past_b()),
            "b{2,4} c5 d6",
        ),
        // One value in all the Bs: nothing tells them apart.
        (
            Case {
                closure: step("B", &[("w", "==", First)]),
                ..longest("A1(w1) B2(w1) D3(v0,w1) B4(w1) E5(v2) D6(v2,w5)", past_b())
            },
            "b{2,4} c5 d6",
        ),
    ]);
    let stnm = |closure: Filter, case: Case| Case {
        stnm: true,
        closure,
        ..case
    };
    let e_and_a = vec![step("E", &[]), step("A", &[V_OF_C])];
    let a_and_c = vec![step("A", &[]), step("C", &[V_OF_C])];
    let last = step("B", &[V_OF_D, ("v", "==", Closure)]);
    rows.extend([
        // Under `.stnm()`, an A that waits opens its own run.
        (
            stnm(
                step("B", &[]),
                longest("A1 B2 A3(v2) B4 E5(v2) A6(v2)", e_and_a),
            ),
            "b{2} c5 d3; b{4} c5 d6",
        ),
        // So does one that the closure takes beside one that waits, which can leave it.
        (
            stnm(
                step("A", &[]),
                longest("A1 A2 D3 A4 A5 E6(v2) D7(v2)", two()),
            ),
            "b{2,4,5} c6 d7; b{5} c6 d7",
        ),
        // A5 is no `c` of a match in the run that X4 cancels, and opens its own.
        (
            stnm(
                step("A", &[]),
                without_x(longest("A1 A2 C3 X4 A5(v1) A6 A7(v1) C8(v1)", a_and_c)),
            ),
            "b{6} c7 d8",
        ),
        // B3 can be no `c`: `e` is equal to it and to `b`.
        (
            Case {
                closure: step("B", &[("v", "==", First)]),
                ..longest(
                    "A1(v1) B2(v1) B3 E4(v1) B5(v1) B6(v1)",
                    vec![step("B", &[]), step("E", &[V_OF_C]), last],
                )
            },
            "b{2} c5 d4 e6",
        ),
    ]);
    let mut rows: Vec<(Case, String)> = (rows.into_iter())
        .map(|(case, gives)| (case, gives.to_string()))
        .collect();
    // Past the twenty that a closure lists: B22 and B23, then B25 and B26, which leave it.
    let long = format!("A1 {} D24(v2) B25 B26 E27(v2)", places("B", 2, 23));
    let listed = places("", 2, 21);
    rows.push((longest(&long, two()), format!("b{{{listed}}}+2 c27 d24")));
    // One that waits is an operand's, listed by the closure or past its list.
    let log = |w: i64| {
        let first = places("B", 2, 19);
        format!("A1 {first} E20(w1) B21(w{w}) B22(w1) D23(w1) B24(w1)")
    };
    let listed = places("", 2, 19);
    let gives = format!("b{{{listed}}} c23 d20 e21");
    rows.push((longest(&log(1), b_after("==")), gives));
    let first = places("B", 2, 21);
    let log = format!("A1 {first} E22(w1) B23(w1) D24(w1) B25(w1)");
    let gives = format!("b{{{}}} c24 d22 e23", places("", 2, 21));
    rows.push((longest(&log, b_after("==")), gives));
    rows
}

#[test]
fn the_simulator_gives_what_the_rule_gives_by_hand() {
    for (case, gives) in rows() {
        let matches = case.play();
        let given: Vec<String> = matches.iter().map(|found| case.written(found)).collect();
        assert_eq!(given.join("; "), gives, "{}{:?}", case.vpl(), case.log);
    }
}

#[test]
fn the_engine_gives_what_the_rule_gives_by_hand() {
    let wrong = rows().into_iter().filter_map(|(case, _)| {
        // The last events of a long log are those that its row is about.
        let events = case.log.len();
        let restarts = match events {
            0..=10 => Feeding::RestoreEachEvent,
            _ => Feeding::RestoreAfter([events - 4, events - 2]),
        };
        let why = case.differs(restarts)?;
        Some(format!("{}{why}", case.vpl()))
    });
    let wrong: Vec<String> = wrong.collect();
    assert!(
        wrong.is_empty(),
        "{} differ\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}
