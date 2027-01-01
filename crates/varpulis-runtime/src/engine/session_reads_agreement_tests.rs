//! E017 and E045 give the pattern engine's answers: whether time completes
//! a stream's matches, and whether nothing ends a closure that ends its
//! pattern.
//!
//! The validator answers on the syntax tree
//! (`varpulis_core::validate::session_reads`, `check_closure_end`), the
//! engine on the pattern it compiles ([`Engine::completes_on_time`], and
//! the load, which refuses a closure nothing ends). Over a family of
//! programs, each a stream that reads a session window whose events go on
//! through a pattern, E017 refuses a program that no other check refuses
//! exactly when the engine says that time completes the stream's matches;
//! the engine loads every program the validator accepts; it refuses every
//! program E045 alone refuses for a closure; and it gives no match of one
//! E045 alone refuses for an absence with no `within`. A second family holds
//! what decides E045 under `.strict()`, and for a closure with `strict` after
//! its `all`: the types the pattern reads, through the streams its steps name,
//! and its `.not()`s.
//!
//! The first family also comes through a stream between the session window
//! and the reader, read by its name or as the type of its `.emit as`, and
//! through the session window's own `.emit as`. E017 and the engine follow
//! each: where time completes the reader's matches, the engine's clock for
//! it waits for `Click`, under the session window.

use std::collections::{BTreeMap, BTreeSet};

use varpulis_core::validate::{validate, Severity};

use super::idle_writings_tests::{at, on_threads, outputs};
use super::Engine;
use crate::event::Event;

/// The session window whose events go on, which every program reads.
const SESSION: &str = "stream Visits = Click\n    .window(session: 5m)\n";

/// [`SESSION`] with an `.aggregate()` that gives the fields the programs
/// read: E017 refuses nothing over it, and the engine compiles a stream that
/// reads it as one that reads [`SESSION`].
const COUNTED: &str = "stream Visits = Click\n    .window(session: 5m)\n    \
                       .aggregate(n: count(), x: last(x), y: last(y))\n";

/// Each mode as written, none included.
const MODES: [&str; 4] = ["", "\n    .each()", "\n    .longest()", "\n    .subsets()"];

/// The closures, each a step of its own. The conditions read `b`, the
/// closure's alias, in each form the engine counts: a field of it compared,
/// in an aggregate, as a function's argument, nested, written as one name
/// on the right. Then the forms it does not count: a bare `b`, which names
/// a field of the event, alone or as an argument, and `b.x` written as one
/// name on the left of a comparison, which names a field; the engine counts
/// that name in a condition that calls a function, which it keeps whole.
/// Then the trend operators, with and without an alias, closures with
/// no alias, and closures that an event ends.
const CLOSURES: [&str; 28] = [
    "all Visits where x > b.x as b",
    "all Visits where b.x < x as b",
    "all Visits where x > b?.x as b",
    "all Visits where x > b[0] as b",
    "all Visits where sum(b.x) < 100 as b",
    "all Visits where abs(x - b.x) < 5 as b",
    "all Visits where x > b.x + 1 as b",
    "all Visits where not (x <= b.x) as b",
    "all Visits where y > 0 and x > b.x as b",
    "all Visits where y > 0 or x > b.x as b",
    "all Visits where x > `b.x` as b",
    "all Visits where timestamp > b.timestamp as b",
    "all Visits where b > 3 as b",
    "all Visits where count(b) < 5 as b",
    "all Visits where `b.x` > 3 as b",
    "all Visits where `b.x` > s0.x as b",
    "all Visits where `b.x` > 3 or abs(y) > 0 as b",
    "all Visits where x > 3 as b",
    "all Visits as b",
    "Visits.increasing(x) as b",
    "all Visits.decreasing(x) as b",
    "all Visits.increasing(timestamp) as b",
    "all Visits.increasing(x)",
    "all Visits where b > 3",
    "all Visits where x > 3",
    "all Visits",
    "all Visits as b until Visits where x > 5",
    "all Visits where x > 1 as b until Visits where x > b.x",
];

/// Steps that are not closures: a negated step, which time completes, and
/// a plain one.
const OTHER_STEPS: [&str; 2] = ["NOT Visits where x > 3", "Visits as b"];

/// The steps a join of four takes at each position: a closure with no
/// condition, a trend, a closure whose condition reads a field named like
/// its alias, a trend operator with no `all`, a negated step and a plain
/// one.
const FOUR_STEPS: [&str; 6] = [
    "all Visits as b",
    "all Visits where x > b.x as b",
    "all Visits where b > 3 as b",
    "Visits.increasing(x) as b",
    "NOT Visits where x > 3",
    "Visits as b",
];

/// The operators that join steps.
const OPERATORS: [&str; 3] = ["->", "and", "or"];

/// Every way the parser takes to join the steps `lo..hi`, each once: two
/// or more parts joined by one operator other than `outer`, each part a
/// step or a join by another operator in parentheses (the parser reads
/// `(A or B) or C` as `A or B or C`). Step `i` is written `@i`.
fn joins(lo: usize, hi: usize, outer: Option<&str>) -> Vec<String> {
    let mut out = Vec::new();
    for op in OPERATORS.into_iter().filter(|op| Some(*op) != outer) {
        // Each way to cut `lo..hi` into two or more parts, by its cuts.
        for cuts in 1u32..(1 << (hi - lo - 1)) {
            let mut bounds = vec![lo];
            bounds.extend((lo + 1..hi).filter(|&at| cuts & (1 << (at - lo - 1)) != 0));
            bounds.push(hi);
            let mut joined = vec![String::new()];
            for part in bounds.windows(2) {
                let written: Vec<String> = if part[1] - part[0] == 1 {
                    vec![format!("@{}", part[0])]
                } else {
                    joins(part[0], part[1], Some(op))
                        .into_iter()
                        .map(|j| format!("({j})"))
                        .collect()
                };
                joined = joined
                    .iter()
                    .flat_map(|before| {
                        written.iter().map(move |w| {
                            if before.is_empty() {
                                w.clone()
                            } else {
                                format!("{before} {op} {w}")
                            }
                        })
                    })
                    .collect();
            }
            out.extend(joined);
        }
    }
    out
}

/// The programs: a named pattern of 1 to 4 steps joined in every way, with
/// a step of [`CLOSURES`] or [`OTHER_STEPS`] at each position, one of
/// [`FOUR_STEPS`] in a join of four; a sequence written in the stream, with
/// each step at each position; a stream that adds a `->` to a named
/// pattern; a `sequence()` source. Each with and without `within`, and a
/// pattern that ends with an absence with another, under each mode.
fn programs() -> Vec<String> {
    let mut out = Vec::new();
    let steps: Vec<&str> = CLOSURES.iter().chain(OTHER_STEPS.iter()).copied().collect();
    for n in 1..=4 {
        let joined = if n == 1 {
            vec!["@0".to_string()]
        } else {
            joins(0, n, None)
        };
        let here: &[&str] = if n == 4 { &FOUR_STEPS } else { &steps };
        for join in joined {
            for at in 0..n {
                for step in here {
                    let mut pattern = join.clone();
                    for i in 0..n {
                        let written = if i == at {
                            (*step).to_string()
                        } else {
                            format!("Visits as s{i}")
                        };
                        pattern = pattern.replace(&format!("@{i}"), &written);
                    }
                    // Nothing completes an absence with no `within` (E045).
                    let absence = pattern.trim_end_matches(')').ends_with(OTHER_STEPS[0]);
                    let more = absence.then_some(" within 1h");
                    for within in ["", " within 10m"].into_iter().chain(more) {
                        for mode in MODES {
                            out.push(format!(
                                "{SESSION}pattern P = {pattern}{within}\nstream R = P{mode}\n"
                            ));
                        }
                    }
                }
            }
        }
    }
    // A sequence written in the stream; its source is the only step that
    // can be `all`.
    for n in 1..=4 {
        for at in 0..n {
            let at_source: &[&str] = &["all Visits as b", "all Visits"];
            let here: Vec<&str> = if at == 0 {
                at_source.to_vec()
            } else {
                steps.clone()
            };
            for step in here {
                let mut stream = String::from("stream R = ");
                for i in 0..n {
                    let written = if i == at {
                        step.to_string()
                    } else {
                        format!("Visits as s{i}")
                    };
                    if i > 0 {
                        stream.push_str("\n    -> ");
                    }
                    stream.push_str(&written);
                }
                for within in ["", "\n    .within(10m)"] {
                    for mode in MODES {
                        out.push(format!("{SESSION}{stream}{within}{mode}\n"));
                    }
                }
            }
        }
    }
    // A stream that adds a `->` to a named pattern, and a `sequence()`
    // source, with and without one.
    for step in &steps {
        for within in ["", "\n    .within(10m)"] {
            for mode in MODES {
                out.push(format!(
                    "{SESSION}pattern P = Visits as s0 within 10m\nstream R = P\n    -> \
                     {step}{within}{mode}\n"
                ));
                out.push(format!(
                    "{SESSION}pattern P = Visits as s0 -> {step} within 10m\nstream R = P\n    \
                     -> Visits as s2{within}{mode}\n"
                ));
                out.push(format!(
                    "{SESSION}stream R = sequence(s0: Visits, s1: Visits)\n    -> \
                     {step}{within}{mode}\n"
                ));
            }
        }
    }
    for within in ["", "\n    .within(10m)"] {
        for mode in MODES {
            out.push(format!(
                "{SESSION}stream R = sequence(s0: Visits, s1: Visits){within}{mode}\n"
            ));
        }
    }
    out
}

/// Twelve sessions of one click within an hour or so, whose `x` cancels no
/// absence, and a click long after them.
fn clicks() -> Vec<Event> {
    let seconds = (0..12).map(|i| i * 360).chain([36_000]);
    let click = |(i, second): (i64, i64)| {
        let click = Event::new_at("Click", at(second));
        click.with_field("x", i % 3).with_field("y", i % 3)
    };
    (0..).zip(seconds).map(click).collect()
}

/// What the engine says when it refuses a closure that nothing ends.
const NOTHING_ENDS: &str = "a closure that ends the pattern, with no `.within()`: nothing ends it";

/// The streams between the session window and the reader, each with the
/// name the reader then takes in place of `Visits` and the declarations it
/// needs: a stream that reads it by its name; one that gives its events as
/// `Hop` with `.emit as`; and the session window itself giving them as
/// `Hop`, which follows [`SESSION`] (and [`COUNTED`]).
const RELAYS: [(&str, &str, &str); 3] = [
    ("", "stream Relay = Visits\n", "Relay"),
    (
        HOP,
        "stream Relay = Visits\n    .emit as Hop(x: x, y: y)\n",
        "Hop",
    ),
    (HOP, "    .emit as Hop(x: x, y: y)\n", "Hop"),
];

/// The type the session window's events go on as, through `.emit as`. A
/// program that declares an event type declares every type it reads.
const HOP: &str = "event Click:\n    x: int\n    y: int\n\nevent Hop:\n    x: int\n    y: int\n\n";

/// The programs of [`programs`] that take the relay `k` of [`RELAYS`], each
/// a third of them in turn, with the reader taking the session window's
/// events through it.
fn relayed_programs(k: usize) -> Vec<String> {
    let (head, relay, read) = RELAYS[k];
    programs()
        .into_iter()
        .skip(k)
        .step_by(RELAYS.len())
        .map(|vpl| {
            let rest = vpl
                .strip_prefix(SESSION)
                .expect("each program starts with the session window");
            format!("{head}{SESSION}{relay}{}", rest.replace("Visits", read))
        })
        .collect()
}

/// What became of a program.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Outcome {
    /// The parser refuses it.
    Parser,
    /// The validator refuses it with these codes, E017 aside, and E045 is
    /// not the only one.
    Validator(String),
    /// E045 refuses it for its closure, with no code but E017 beside it, and
    /// the engine refuses it when it loads as a closure that nothing ends, or
    /// not. Under E017 the engine loads the same program over [`COUNTED`].
    NeverEnds { engine_refuses: bool },
    /// E045 refuses it for the absence that ends its pattern, with no code
    /// but E017 beside it: whether the engine gives a match of it over
    /// [`clicks`], and of the same pattern `within 1h`.
    NeverKnown { emits: bool, within_an_hour: bool },
    /// The validator refuses nothing but E017, and the engine refuses the
    /// program (or, under E017, the same program over [`COUNTED`]).
    Engine(String),
    /// The engine loads it, in [`strict_programs`], which E017 does not
    /// judge.
    Loads,
    /// E017 refuses it, or not, as the engine's answer says.
    Agrees { closes_on_the_clock: bool },
    /// E017 refuses it, or not, against the engine's answer.
    Differs { refused: bool },
    /// E017 refuses it, as the engine's answer says, and the engine's clock
    /// for the stream that reads the session window does not wait for
    /// `Click`.
    Unlinked,
}

/// Judge one program: the validator's verdict, then the engine's. Where
/// stream `R` reads the session window (`e017`), the engine's answer on
/// `R`: a program E017 refuses does not load, and the engine answers on the
/// same program over [`COUNTED`], whose reader it compiles the same. Where
/// time completes `R`'s matches, its clock waits for `Click`.
fn judge(vpl: &str, e017: bool) -> Outcome {
    let Ok(program) = varpulis_parser::parse(vpl) else {
        return Outcome::Parser;
    };
    let said = validate(vpl, &program).diagnostics;
    let codes: BTreeSet<&str> = said
        .iter()
        .filter(|d| d.severity == Severity::Error)
        .map(|d| d.code.unwrap_or("no code"))
        .collect();
    let refused = e017 && codes.contains("E017");
    let others: Vec<&str> = codes
        .into_iter()
        .filter(|c| !(e017 && *c == "E017"))
        .collect();
    let never_ends = others == ["E045"];
    if !others.is_empty() && !never_ends {
        return Outcome::Validator(others.join(" "));
    }
    let vpl = if refused {
        &vpl.replacen(SESSION, COUNTED, 1)
    } else {
        vpl
    };
    if never_ends && said.iter().any(|d| d.message.contains("ends with `NOT")) {
        // `R` is the last stream of the program.
        let emits = |vpl: &str| {
            let vpl = format!("{vpl}    .emit(a: 1)\n");
            let program = varpulis_parser::parse(&vpl).unwrap();
            let given = outputs(&vpl, &program, &clicks());
            given.iter().any(|event| &*event.event_type == "R")
        };
        return Outcome::NeverKnown {
            emits: emits(vpl),
            within_an_hour: emits(&vpl.replacen("\nstream R =", " within 1h\nstream R =", 1)),
        };
    }
    let loaded = varpulis_parser::parse(vpl).unwrap();
    let mut engine = Engine::new_sync();
    let load = engine.load_unchecked(&loaded).map_err(|e| e.to_string());
    if never_ends {
        return Outcome::NeverEnds {
            engine_refuses: load.is_err_and(|e| e.contains(NOTHING_ENDS)),
        };
    }
    if let Err(e) = load {
        return Outcome::Engine(e.chars().take(60).collect());
    }
    if !e017 {
        return Outcome::Loads;
    }
    let closes_on_the_clock = Engine::completes_on_time(&engine.streams["R"]);
    if closes_on_the_clock
        && refused
        && !engine
            .close_sources("R")
            .is_some_and(|types| types.iter().any(|t| t == "Click"))
    {
        return Outcome::Unlinked;
    }
    if closes_on_the_clock == refused {
        Outcome::Agrees {
            closes_on_the_clock,
        }
    } else {
        Outcome::Differs { refused }
    }
}

/// Judge every program, on threads (the parser waits for its own thread in
/// steps of a few milliseconds), and print how many fall in each class.
/// Then the answers the validator and the engine share: E017 refuses a
/// program exactly when the engine says time completes its stream's
/// matches (with `e017`, see [`judge`]); the engine loads every program the
/// validator accepts; and of those E045 alone refuses, it refuses each with a
/// closure nothing ends, and gives no match of the others.
fn judge_all(programs: Vec<String>, e017: bool) -> BTreeMap<Outcome, usize> {
    let programs: Vec<String> = programs
        .into_iter()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let mut classes: BTreeMap<Outcome, usize> = BTreeMap::new();
    let mut against = Vec::new();
    for (outcome, vpl) in on_threads(&programs, |vpl| (judge(vpl, e017), vpl)) {
        if matches!(
            outcome,
            Outcome::Differs { .. }
                | Outcome::Unlinked
                | Outcome::Engine(_)
                | Outcome::NeverEnds {
                    engine_refuses: false
                }
                | Outcome::NeverKnown { emits: true, .. }
        ) {
            against.push(format!("{outcome:?}\n{vpl}"));
        }
        *classes.entry(outcome).or_default() += 1;
    }
    eprintln!("{} programs", programs.len());
    for (outcome, count) in &classes {
        eprintln!("{count:>7}  {outcome:?}");
    }
    assert!(
        against.is_empty(),
        "{} programs:\n{}",
        against.len(),
        against
            .iter()
            .take(20)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    );
    classes
}

/// For every program of the family that no other check refuses, E017
/// refuses it exactly when the engine says time completes the matches of
/// the stream that reads the session window. The engine loads every
/// program the validator accepts, and answers as E045 does on those it alone
/// refuses. Each answer occurs many times over, and the counts of each class
/// are printed.
#[test]
fn e017_refuses_a_pattern_exactly_when_the_engine_completes_it_on_time() {
    let classes = judge_all(programs(), true);
    for closes_on_the_clock in [true, false] {
        let n = classes
            .get(&Outcome::Agrees {
                closes_on_the_clock,
            })
            .copied()
            .unwrap_or(0);
        assert!(
            n >= 1000,
            "{n} programs where time completes: {closes_on_the_clock}"
        );
    }
    let n = classes
        .get(&Outcome::NeverEnds {
            engine_refuses: true,
        })
        .copied()
        .unwrap_or(0);
    assert!(n >= 400, "{n} programs E045 alone refuses");
    let bounded = Outcome::NeverKnown {
        emits: false,
        within_an_hour: true,
    };
    let n = classes.get(&bounded).copied().unwrap_or(0);
    assert!(n >= 60, "{n} absences a `within` completes");
}

/// Through a stream between the session window and the reader, read by
/// its name or as the type of its `.emit as`, and through the session
/// window's own `.emit as`, E017 refuses a program exactly when the engine
/// says time completes the reader's matches; and where it does, the
/// engine's clock for the reader waits for `Click`. Each answer occurs many
/// times over through each.
#[test]
fn e017_and_the_engine_follow_a_relay_and_an_emit_as() {
    for k in 0..RELAYS.len() {
        let classes = judge_all(relayed_programs(k), true);
        for closes_on_the_clock in [true, false] {
            let n = classes
                .get(&Outcome::Agrees {
                    closes_on_the_clock,
                })
                .copied()
                .unwrap_or(0);
            assert!(
                n >= 400,
                "relay {k}: {n} programs where time completes: {closes_on_the_clock}"
            );
        }
    }
}

/// E017 refuses an outer join that reads the session window by one source or
/// the other, and no inner one: the engine gives events alone, once nothing can
/// match them, in the first and not in the second.
#[test]
fn e017_refuses_a_join_exactly_when_the_engine_gives_its_events_alone() {
    for kind in ["join", "left_join", "right_join", "full_join"] {
        for (one, other) in [("Visits", "Tap"), ("Tap", "Visits")] {
            let vpl = format!(
                "{SESSION}stream R = {kind}({one}, {other})\n    .on({one}.x == {other}.x)\n    \
                 .window(1m)\n    .emit(x: {one}.x)\n"
            );
            let closes_on_the_clock = kind != "join";
            let agrees = Outcome::Agrees {
                closes_on_the_clock,
            };
            assert_eq!(judge(&vpl, true), agrees, "{vpl}");
        }
    }
}

/// Streams the steps of [`strict_programs`] name, declared above the
/// reader: one that does nothing but read `Visits`, and one that filters
/// it. The engine reads a step that names one as a step of `Visits`, through
/// the stream's condition. `Visits` is [`COUNTED`], which E017 lets any stream
/// read: a stream that reads only `Click` closes on the clock as it may.
const NAMED: &str = "stream Copy = Visits\nstream Hot = Visits\n    .where(x > 0)\n";

/// The same, declared below the reader, the second through the first.
const BELOW: &str = "stream Later = Visits\nstream Last = Later\n    .where(x > 0)\n    .log()\n";

/// The names a step of [`strict_programs`] reads.
const NAMES: [&str; 6] = ["Visits", "Click", "Copy", "Hot", "Later", "Last"];

/// The selection modes, none included.
const SELECTIONS: [&str; 3] = ["", "\n    .strict()", "\n    .stnm()"];

/// What decides E045 where a closure ends at an event: under `.strict()`, and
/// with `strict` after its `all`. A closure that ends the pattern refuses an
/// event its condition refuses, and one of another type the pattern reads. A
/// sequence written in the stream, from each name, to a closure of each name,
/// with no condition, a condition, no alias, a trend operator with no alias and
/// a trend, and a `.not()` of a type, of another or of a stream that filters.
/// Then named patterns whose other steps read the closure's type or another, in
/// an `and`, a negated step or an `or`, with the closure's condition in each
/// form, read with a `.within()` or a `.not()` of the stream's. Each with and
/// without `within`, under each selection mode, with and without `.longest()`.
///
/// `all` is what the closures are written with: `all`, or `all strict`, which no
/// trend has, nor any closure under `.strict()` (E095).
fn strict_programs(all: &str) -> Vec<String> {
    let mut out = Vec::new();
    let head = format!("{COUNTED}{NAMED}");
    let has_the_word = all != "all";
    let selections = SELECTIONS.into_iter();
    let selections: Vec<&str> = selections
        .filter(|mode| !(has_the_word && mode.contains("strict")))
        .collect();
    for source in NAMES {
        for name in NAMES {
            let mut closures = vec![
                format!("{all} {name} as b"),
                format!("{all} {name} where x > 3 as b"),
                format!("{all} {name}"),
            ];
            if !has_the_word {
                closures.push(format!("{name}.increasing(x)"));
                closures.push(format!("all {name} where x > b.x as b"));
            }
            for closure in closures {
                for not in [
                    "",
                    "\n    .not(Visits)",
                    "\n    .not(Click)",
                    "\n    .not(Hot)",
                ] {
                    for within in ["", "\n    .within(10m)"] {
                        for selection in &selections {
                            for mode in ["", "\n    .longest()"] {
                                out.push(format!(
                                    "{head}stream R = {source} as a\n    -> \
                                     {closure}{not}{within}{selection}{mode}\n{BELOW}"
                                ));
                            }
                        }
                    }
                }
            }
        }
    }
    let mut shapes = Vec::new();
    for other in ["Visits", "Click"] {
        for name in NAMES {
            shapes.push(format!("{other} as a -> {all} {name} as b"));
        }
        shapes.push(format!(
            "({other} as c and Visits as v) -> {all} Visits as b"
        ));
        shapes.push(format!("Visits as a -> NOT {other} -> {all} Visits as b"));
        shapes.push(format!(
            "Visits as a -> ({other} as c or Visits as d) -> {all} Visits as b"
        ));
    }
    for condition in ["x > 3", "x > b.x", "b > 3"] {
        shapes.push(format!(
            "Visits as a -> {all} Visits where {condition} as b"
        ));
    }
    for shape in &shapes {
        for within in ["", " within 10m"] {
            for read in ["", "\n    .within(10m)", "\n    .not(Click)"] {
                for selection in &selections {
                    for mode in ["", "\n    .longest()"] {
                        out.push(format!(
                            "{head}pattern P = {shape}{within}\nstream R = \
                             P{read}{selection}{mode}\n{BELOW}"
                        ));
                    }
                }
            }
        }
    }
    out
}

/// Over the programs that decide E045 where a closure ends at an event, the engine
/// loads every program the validator accepts and refuses every program E045
/// alone refuses.
#[test]
fn e045_refuses_a_closure_exactly_when_the_engine_does() {
    // With `all strict`, more load than have a `within`: an event can end the closure.
    for (all, refused, load) in [("all", 1000, 1000), ("all strict", 300, 3000)] {
        let classes = judge_all(strict_programs(all), false);
        let n = classes
            .get(&Outcome::NeverEnds {
                engine_refuses: true,
            })
            .copied()
            .unwrap_or(0);
        assert!(n >= refused, "`{all}`: {n} programs E045 alone refuses");
        let loads = classes.get(&Outcome::Loads).copied().unwrap_or(0);
        assert!(loads >= load, "`{all}`: {loads} programs load");
    }
}
