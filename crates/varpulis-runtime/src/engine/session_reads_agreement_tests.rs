//! E017 and the pattern engine give one answer to whether time completes a
//! stream's matches.
//!
//! The validator answers on the syntax tree
//! (`varpulis_core::validate::session_reads`), the engine on the pattern it
//! compiles ([`Engine::completes_on_time`]). Over a family of programs, each
//! a stream that reads a session window whose events go on through a
//! pattern, E017 refuses a program that no other check refuses exactly when
//! the engine says that time completes the stream's matches.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};

use varpulis_core::validate::{validate, Severity};

use super::Engine;

/// The session window whose events go on, which every program reads.
const SESSION: &str = "stream Visits = Click\n    .window(session: 5m)\n";

/// [`SESSION`] with an `.aggregate()`: E017 refuses nothing over it, and the
/// engine compiles a stream that reads it as one that reads [`SESSION`].
const COUNTED: &str =
    "stream Visits = Click\n    .window(session: 5m)\n    .aggregate(n: count())\n";

/// Each mode as written, none included.
const MODES: [&str; 4] = ["", "\n    .each()", "\n    .longest()", "\n    .subsets()"];

/// The closures, each a step of its own. The conditions read `b`, the
/// closure's alias, in each form the engine counts: a field of it compared,
/// in an aggregate, as a function's argument, nested, written as one name
/// on the right. Then the forms it does not count: a bare `b`, which names
/// a field of the event, alone or as an argument, and `b.x` written as one
/// name on the left of a comparison, which names a field; the engine counts
/// that name in a condition that calls a function, which it keeps whole.
/// Then the trend operators, with and without an alias, and closures with
/// no alias.
const CLOSURES: [&str; 26] = [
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
/// pattern; a `sequence()` source. Each with and without `within`, under
/// each mode.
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
                    for within in ["", " within 10m"] {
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

/// What became of a program.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Outcome {
    /// The parser refuses it.
    Parser,
    /// The validator refuses it with these codes, E017 aside.
    Validator(String),
    /// The validator refuses nothing but E017, and the engine refuses the
    /// program (or, under E017, the same program over [`COUNTED`]).
    Engine(String),
    /// E017 refuses it, or not, as the engine's answer says.
    Agrees { closes_on_the_clock: bool },
    /// E017 refuses it, or not, against the engine's answer.
    Differs { refused: bool },
}

/// Judge one program: the validator's verdict, then the engine's answer on
/// stream `R`. A program E017 refuses does not load: the engine answers on
/// the same program over [`COUNTED`], whose reader it compiles the same.
fn judge(vpl: &str) -> Outcome {
    let Ok(program) = varpulis_parser::parse(vpl) else {
        return Outcome::Parser;
    };
    let codes: BTreeSet<&str> = validate(vpl, &program)
        .diagnostics
        .iter()
        .filter(|d| d.severity == Severity::Error)
        .map(|d| d.code.unwrap_or("no code"))
        .collect();
    let refused = codes.contains("E017");
    let others: Vec<&str> = codes.into_iter().filter(|c| *c != "E017").collect();
    if !others.is_empty() {
        return Outcome::Validator(others.join(" "));
    }
    let loaded = if refused {
        varpulis_parser::parse(&vpl.replacen(SESSION, COUNTED, 1)).unwrap()
    } else {
        program
    };
    let mut engine = Engine::new_sync();
    if let Err(e) = engine.load_unchecked(&loaded) {
        let e = e.to_string();
        return Outcome::Engine(e.chars().take(60).collect());
    }
    let closes_on_the_clock = Engine::completes_on_time(&engine.streams["R"]);
    if closes_on_the_clock == refused {
        Outcome::Agrees {
            closes_on_the_clock,
        }
    } else {
        Outcome::Differs { refused }
    }
}

/// For every program of the family that no other check refuses, E017
/// refuses it exactly when the engine says time completes the matches of
/// the stream that reads the session window. Both answers occur many times
/// over, and the counts of each class are printed.
#[test]
fn e017_refuses_a_pattern_exactly_when_the_engine_completes_it_on_time() {
    let programs: Vec<String> = programs()
        .into_iter()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    // On threads: the parser waits for its own thread in steps of a few
    // milliseconds.
    let next = AtomicUsize::new(0);
    let judged: Vec<Vec<(Outcome, &str)>> = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..16)
            .map(|_| {
                scope.spawn(|| {
                    let mut judged = Vec::new();
                    while let Some(vpl) = programs.get(next.fetch_add(1, Ordering::Relaxed)) {
                        judged.push((judge(vpl), vpl.as_str()));
                    }
                    judged
                })
            })
            .collect();
        workers.into_iter().map(|w| w.join().unwrap()).collect()
    });
    let mut classes: BTreeMap<Outcome, usize> = BTreeMap::new();
    let mut differs = Vec::new();
    for (outcome, vpl) in judged.into_iter().flatten() {
        if matches!(outcome, Outcome::Differs { .. }) {
            differs.push(format!("{outcome:?}\n{vpl}"));
        }
        *classes.entry(outcome).or_default() += 1;
    }
    eprintln!("{} programs", programs.len());
    for (outcome, count) in &classes {
        eprintln!("{count:>7}  {outcome:?}");
    }
    assert!(
        differs.is_empty(),
        "{} programs:\n{}",
        differs.len(),
        differs
            .iter()
            .take(20)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    );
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
}
