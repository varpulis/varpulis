//! Selection strategies and `and` between steps, against the docs.
//!
//! The rules, from sase-patterns.md ("Selection Strategies", "Both, in any
//! order (`and`)") and operators.md ("Both and either"):
//!
//! - Default, `.stam()`: "Every event that can start the pattern opens a run,
//!   in addition to extending the runs that are open"; a run takes "the next
//!   event that fits its step", and "Each run completes once, with
//!   the first partner read after it": A, B1, B2 gives one match.
//! - `.stnm()`: "An event that a run takes, to extend it or to complete it,
//!   does not also open a new run. That is the only difference from the
//!   default": A1, A2, B1 gives two matches.
//! - `.strict()`: "Each step must take the very next event the pattern
//!   receives. A pattern receives only the event types it names ... a B that
//!   fails the step's condition does [break it]": the run fails.
//! - `.latest()`: "An event gives one match at most: of those that it completes, the
//!   one that began last", under each of the three.
//! - `A and B` "matches when both events have come, in either order, within
//!   the pattern's `within`"; "Each operand takes a different event. ... An
//!   event takes the first operand, in source order, that it satisfies";
//!   "The window counts from the earliest of the events"; under the default
//!   "every event opens a run", and "A1, A2, B gives two matches, (A1, B) and
//!   (A2, B)"; "`.stnm()` and `.strict()` behave as they do for a sequence".
//! - Partition-By Attribute: each key's runs see only its events.
//!
//! The cases keep away from what the docs leave open: under `.strict()` the
//! types of the first step come at no later step, so no event a run takes
//! could also open one (the docs do not say whether it does); no event is
//! stamped at a `within` deadline (doc ambiguity 4); no operand reads a
//! sibling's alias (its waiting events are judged in an order the docs do
//! not give).

use std::collections::BTreeMap;
use std::fmt::Write as _;

use crate::differential::{evt_text, reduce};
use crate::engine::{self, Feeding};
use crate::model::{Ev, Rec, Val, T0};
use crate::rng::Rng;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Strategy {
    Stam,
    Stnm,
    Strict,
}

#[derive(Clone, Debug)]
enum Pred {
    /// `x > n`
    Above(i64),
    /// `x == n`
    Is(i64),
    /// `x > e.x`
    AboveOf(String),
    /// `x == e.x`
    SameAs(String),
}

#[derive(Clone, Debug)]
struct Op {
    ty: &'static str,
    alias: String,
    pred: Option<Pred>,
}

#[derive(Clone, Debug)]
struct Case {
    /// One operand: a step; two: an `and`.
    positions: Vec<Vec<Op>>,
    strategy: Strategy,
    within: i64,
    partitioned: bool,
    latest: bool,
    events: Vec<Ev>,
}

impl Op {
    fn text(&self) -> String {
        let pred = match &self.pred {
            None => String::new(),
            Some(Pred::Above(n)) => format!(" where x > {n}"),
            Some(Pred::Is(n)) => format!(" where x == {n}"),
            Some(Pred::AboveOf(a)) => format!(" where x > {a}.x"),
            Some(Pred::SameAs(a)) => format!(" where x == {a}.x"),
        };
        format!("{}{pred} as {}", self.ty, self.alias)
    }
}

impl Case {
    fn vpl(&self) -> String {
        let steps: Vec<String> = self
            .positions
            .iter()
            .map(|ops| {
                if ops.len() == 1 {
                    ops[0].text()
                } else {
                    let inner: Vec<String> = ops.iter().map(Op::text).collect();
                    format!("({})", inner.join(" and "))
                }
            })
            .collect();
        let mut out = format!(
            "pattern P = {}\n    within {}ms\n",
            steps.join("\n    -> "),
            self.within
        );
        if self.partitioned {
            out.push_str("    partition by k\n");
        }
        out.push_str("\nstream S = P\n");
        match self.strategy {
            Strategy::Stam => {}
            Strategy::Stnm => out.push_str("    .stnm()\n"),
            Strategy::Strict => out.push_str("    .strict()\n"),
        }
        if self.latest {
            out.push_str("    .latest()\n");
        }
        let fields: Vec<String> = self
            .positions
            .iter()
            .flatten()
            .map(|op| format!("{0}: {0}.x", op.alias))
            .collect();
        let _ = writeln!(out, "    .emit({})", fields.join(", "));
        out
    }

    fn names(&self, ty: &str) -> bool {
        self.positions.iter().flatten().any(|op| op.ty == ty)
    }
}

fn x_of(ev: &Ev) -> i64 {
    match ev.fields.get("x") {
        Some(Val::Int(x)) => *x,
        _ => 0,
    }
}

fn key_of(ev: &Ev) -> Option<String> {
    match ev.fields.get("k") {
        Some(Val::Str(k)) => Some(k.clone()),
        _ => None,
    }
}

fn holds(pred: Option<&Pred>, x: i64, bound: &BTreeMap<String, i64>) -> bool {
    match pred {
        None => true,
        Some(Pred::Above(n)) => x > *n,
        Some(Pred::Is(n)) => x == *n,
        Some(Pred::AboveOf(a)) => bound.get(a).is_some_and(|v| x > *v),
        Some(Pred::SameAs(a)) => bound.get(a).is_some_and(|v| x == *v),
    }
}

#[derive(Clone, Debug)]
struct Run {
    start: i64,
    next: usize,
    taken: Vec<bool>,
    bound: BTreeMap<String, i64>,
    key: Option<String>,
}

fn record(case: &Case, bound: &BTreeMap<String, i64>) -> String {
    let mut fields = BTreeMap::new();
    for op in case.positions.iter().flatten() {
        fields.insert(op.alias.clone(), Val::Int(bound[&op.alias]));
    }
    Rec {
        stream: "S".to_string(),
        fields,
    }
    .canon()
}

/// The documented matches of each feed, as canonical records.
fn oracle(case: &Case) -> Vec<Vec<String>> {
    let last = case.positions.len();
    let mut runs: Vec<Run> = Vec::new();
    let mut trace = Vec::new();
    for ev in &case.events {
        let mut out = Vec::new();
        if !case.names(&ev.ty) {
            trace.push(Vec::new());
            continue;
        }
        let key = if case.partitioned { key_of(ev) } else { None };
        let x = x_of(ev);
        let mut any_taken = false;
        let mut kept = Vec::new();
        for mut run in std::mem::take(&mut runs) {
            if run.key != key {
                kept.push(run);
                continue;
            }
            if ev.ts - run.start > case.within {
                continue;
            }
            let ops = &case.positions[run.next];
            let slot = ops.iter().enumerate().position(|(i, op)| {
                !run.taken[i] && op.ty == ev.ty && holds(op.pred.as_ref(), x, &run.bound)
            });
            let Some(i) = slot else {
                if case.strategy != Strategy::Strict {
                    kept.push(run);
                }
                continue;
            };
            any_taken = true;
            run.taken[i] = true;
            run.bound.insert(ops[i].alias.clone(), x);
            if run.taken.iter().all(|t| *t) {
                run.next += 1;
                if run.next == last {
                    out.push((run.start, record(case, &run.bound)));
                    continue;
                }
                run.taken = vec![false; case.positions[run.next].len()];
            }
            kept.push(run);
        }
        runs = kept;
        if case.strategy != Strategy::Stnm || !any_taken {
            let ops = &case.positions[0];
            let empty = BTreeMap::new();
            if let Some(i) = ops
                .iter()
                .position(|op| op.ty == ev.ty && holds(op.pred.as_ref(), x, &empty))
            {
                let mut taken = vec![false; ops.len()];
                taken[i] = true;
                let mut bound = BTreeMap::new();
                bound.insert(ops[i].alias.clone(), x);
                let (next, taken) = if ops.len() == 1 {
                    (1, vec![false; case.positions[1].len()])
                } else {
                    (0, taken)
                };
                runs.push(Run {
                    start: ev.ts,
                    next,
                    taken,
                    bound,
                    key: key.clone(),
                });
            }
        }
        if case.latest {
            // No two events have one time.
            out = out.into_iter().max().into_iter().collect();
        }
        trace.push(out.into_iter().map(|(_, record)| record).collect());
    }
    trace.push(Vec::new());
    trace
}

const TYPES: [&str; 3] = ["A", "B", "C"];

fn gen(rng: &mut Rng) -> Case {
    let strategy = *rng.pick(&[
        Strategy::Stam,
        Strategy::Stam,
        Strategy::Stnm,
        Strategy::Strict,
    ]);
    let n = rng.range(1, 3) as usize;
    let mut positions: Vec<Vec<Op>> = Vec::new();
    let mut aliases: Vec<String> = Vec::new();
    for p in 0..n {
        // A lone position is an `and`; otherwise one in three.
        let pair = n == 1 || (rng.chance(33) && !(p == 0 && strategy == Strategy::Strict));
        let mut ops = Vec::new();
        for _ in 0..if pair { 2 } else { 1 } {
            let alias = format!("e{}", aliases.len() + ops.len());
            let ty = if strategy == Strategy::Strict && p > 0 {
                // The first step's type never comes again under `.strict()`.
                let first = positions[0][0].ty;
                *rng.pick(
                    &TYPES
                        .iter()
                        .copied()
                        .filter(|t| *t != first)
                        .collect::<Vec<_>>(),
                )
            } else {
                *rng.pick(&TYPES)
            };
            let earlier = aliases.clone();
            let pred = match rng.range(0, 7) {
                0 => Some(Pred::Above(rng.range(0, 3))),
                1 => Some(Pred::Is(rng.range(0, 4))),
                2 if !earlier.is_empty() => Some(Pred::AboveOf(rng.pick(&earlier).clone())),
                3 if !earlier.is_empty() => Some(Pred::SameAs(rng.pick(&earlier).clone())),
                _ => None,
            };
            ops.push(Op { ty, alias, pred });
        }
        aliases.extend(ops.iter().map(|op| op.alias.clone()));
        positions.push(ops);
    }
    // A strict case with an `and` first is turned into a step.
    if strategy == Strategy::Strict && positions[0].len() > 1 {
        positions[0].truncate(1);
        if positions.len() == 1 {
            let first = positions[0][0].ty;
            let ty = if first == "A" { "B" } else { "A" };
            positions.push(vec![Op {
                ty,
                alias: "e9".to_string(),
                pred: None,
            }]);
        }
    }
    let partitioned = rng.chance(30);
    // Gaps are whole seconds and the `within` is not: no event is stamped
    // at a deadline.
    let within = *rng.pick(&[4500, 9500, 60_500]);
    let mut ts = T0;
    let mut events = Vec::new();
    for i in 0..rng.range(8, 24) {
        if i > 0 {
            ts += *rng.pick(&[1000, 1000, 2000, 3000]);
        }
        let ty = *rng.pick(&["A", "A", "B", "B", "C", "C", "Z"]);
        let mut fields = BTreeMap::new();
        fields.insert("x".to_string(), Val::Int(rng.range(0, 4)));
        fields.insert(
            "k".to_string(),
            Val::Str((*rng.pick(&["u", "v"])).to_string()),
        );
        events.push(Ev {
            ty: ty.to_string(),
            ts,
            fields,
        });
    }
    Case {
        positions,
        strategy,
        within,
        partitioned,
        latest: rng.chance(30),
        events,
    }
}

/// `None` when the engine gives, feed by feed, the documented matches.
fn differs(case: &Case) -> Option<String> {
    let want = oracle(case);
    let got = match engine::run(&case.vpl(), &case.events, Feeding::OneByOne) {
        Ok(o) => o,
        Err(e) => return Some(format!("the run failed: {e}")),
    };
    let mut out = String::new();
    for (i, (w, g)) in want.iter().zip(&got.trace).enumerate() {
        let mut ws = w.clone();
        let mut gs: Vec<String> = g.iter().map(Rec::canon).collect();
        ws.sort();
        gs.sort();
        if ws != gs {
            let when = case.events.get(i).map_or_else(
                || "at the end of the input".to_string(),
                |e| format!("at event {} (@{}ms {})", i + 1, e.ts - T0, e.ty),
            );
            let _ = writeln!(out, "{when}:\n  documented: {ws:?}\n  engine:     {gs:?}");
        }
    }
    (!out.is_empty()).then_some(out)
}

/// Sequences of two or three positions, each a step or an `and` of two,
/// under each strategy, partitioned or not, against the rules above.
#[test]
fn strategies_and_and_match_as_documented() {
    let total = crate::cases();
    let first = crate::first_seed(70);
    let mut wrong = Vec::new();
    let mut by: BTreeMap<String, (u64, u64)> = BTreeMap::new();
    let (mut matched, mut decisive) = (0u64, 0u64);
    for seed in first..first + total {
        let case = gen(&mut Rng::new(seed));
        let label = format!(
            "{:?}{}{}",
            case.strategy,
            if case.latest { ", latest" } else { "" },
            if case.positions.iter().any(|p| p.len() > 1) {
                " with and"
            } else {
                ""
            }
        );
        let entry = by.entry(label).or_default();
        entry.0 += 1;
        let want = oracle(&case);
        if want.iter().any(|s| !s.is_empty()) {
            matched += 1;
        }
        let stam = Case {
            strategy: Strategy::Stam,
            latest: false,
            ..case.clone()
        };
        if oracle(&stam) != want {
            decisive += 1;
        }
        if let Some(why) = differs(&case) {
            entry.1 += 1;
            if wrong.len() < 3 {
                let small = reduce(&case.events, |evs| {
                    let mut c = case.clone();
                    c.events = evs.to_vec();
                    differs(&c).is_some()
                });
                let mut c = case.clone();
                c.events = small;
                let why = differs(&c).unwrap_or(why);
                wrong.push(format!(
                    "--- seed {seed} ---\n{}{}{why}",
                    c.vpl(),
                    evt_text(&c.events)
                ));
            }
        }
    }
    let counts: Vec<String> = by
        .iter()
        .map(|(k, (n, d))| format!("{k}: {n} cases, {d} differ"))
        .collect();
    println!(
        "{total} cases from seed {first}, {matched} with a match, {decisive} where the strategy \
         or `.latest()` changes the matches; {}",
        counts.join("; ")
    );
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    assert!(
        matched * 3 >= total,
        "the generator has drifted: {matched} of {total} match"
    );
}
