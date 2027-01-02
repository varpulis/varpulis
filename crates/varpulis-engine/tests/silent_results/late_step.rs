//! A step read late, after a closure: `A -> all B -> C` with the log of `C` behind that of `B`.
//!
//! The law: the logs of the types named after the closure, its `until` and the absences among
//! them, all lag behind the others by one constant, and the program gives what it gives for the
//! same events in time order.
//!
//! In some programs the step stays hidden instead, and there the program gives the same, or counts
//! a late event or a run:
//! - where something past the step would have had to say what it makes of the events read before
//!   it: an absence, an `until`, a `.not()` that reads what the step takes, a step that takes
//!   events of the closure's own type;
//! - where an event of the closure that a run has taken opens none of its own, those that leave
//!   the closure would be in no run: under `.stnm()` with the closure first, and in a pattern that
//!   is one closure. Such a program is drawn without an absence: one that is read late ends the
//!   run, with what the closure took after it.
//!
//! A step that takes events of the closure's own type is read late as another log would be: those
//! that the closure refuses lag, and the step takes no other.
//!
//! The closure of a run has then taken events stamped after the step that ends it, as that step
//! is read. Left out, as the guide says: a step after `strict`, every step under `.strict()`, and
//! two sources after the closure that lag each by its own. So is what depends on when an event
//! is read: an event of the `until` stamped before the closure's first, an absence after the
//! closure or a `.not()` that reads the closure's last event, and what a closure that ends the
//! pattern has given under `.each()` by the time of its end.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use varpulis_engine::{Emit, LossCounters, Program};

use crate::differential::{evt_text, reduce};
use crate::engine::record;
use crate::model::{Ev, Val, T0};
use crate::rng::Rng;

mod draw;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Emission {
    Each,
    Longest,
    Subsets,
}

#[derive(Clone, Debug)]
struct Case {
    /// The pattern.
    steps: String,
    emission: Emission,
    stnm: bool,
    latest: bool,
    keyed: bool,
    /// Written in the stream, and not as a pattern with a name.
    inline: bool,
    within: Option<i64>,
    /// `.not(N)`, whose events lag too.
    not: Option<String>,
    /// By how much the later types are read behind the others, in milliseconds.
    lag: i64,
    /// The step after the closure takes events of the closure's type, those with `x` above 1,
    /// which lag too. The closure takes none of them.
    of_its_type: bool,
    /// In time order.
    events: Vec<Ev>,
}

/// The types that the pattern names, each once: a capital alone.
fn types(steps: &str) -> Vec<&str> {
    let words = steps.split(|c: char| !c.is_ascii_alphanumeric());
    let mut types: Vec<&str> = Vec::new();
    for word in
        words.filter(|word| word.len() == 1 && word.starts_with(|c: char| c.is_ascii_uppercase()))
    {
        if !types.contains(&word) {
            types.push(word);
        }
    }
    types
}

/// Whether the log of the type lags: it is none of the closure nor of what comes before it.
fn is_late(ty: &str) -> bool {
    !matches!(ty, "A" | "B" | "F" | "G")
}

impl Case {
    fn vpl(&self) -> String {
        let mut out = String::new();
        if self.inline {
            let _ = writeln!(out, "stream S = {}", self.steps);
            if let Some(within) = self.within {
                let _ = writeln!(out, "    .within({within}ms)");
            }
            if self.keyed {
                out.push_str("    .partition_by(k)\n");
            }
        } else {
            let _ = write!(out, "pattern P = {}", self.steps);
            if let Some(within) = self.within {
                let _ = write!(out, "\n    within {within}ms");
            }
            if self.keyed {
                out.push_str("\n    partition by k");
            }
            out.push_str("\n\nstream S = P\n");
        }
        for (said, written) in [
            (".stnm()", self.stnm),
            (".longest()", self.emission == Emission::Longest),
            (".subsets()", self.emission == Emission::Subsets),
            (".latest()", self.latest),
        ] {
            if written {
                let _ = writeln!(out, "    {said}");
            }
        }
        if let Some(not) = &self.not {
            let _ = writeln!(out, "    .not({not})");
        }
        let mut words = self.steps.split_whitespace().peekable();
        let mut fields = Vec::new();
        let mut closure = false;
        while let Some(word) = words.next() {
            match word.trim_start_matches('(') {
                "all" => closure = true,
                "->" => closure = false,
                "as" => {
                    let alias = words.peek().map_or("", |alias| alias.trim_end_matches(')'));
                    fields.push(if closure {
                        format!("{alias}: collect({alias}.n), of_{alias}: count({alias})")
                    } else {
                        // Nothing is 0: an alias of an alternative that the match did not take.
                        format!("{alias}: {alias}.n ?? 0")
                    });
                    closure = false;
                }
                _ => {}
            }
        }
        let _ = writeln!(out, "    .emit({})", fields.join(", "));
        out
    }

    /// Whether an event of the `until` is stamped before the first event of the closure of a run:
    /// it ends the run where it is read in time and, read late, is hidden.
    fn ends_before_it_begins(&self) -> bool {
        if !self.steps.contains("all B as b until") {
            return false;
        }
        let mut in_it: BTreeMap<String, bool> = BTreeMap::new();
        self.events.iter().any(|ev| {
            let in_it = in_it.entry(ev.fields["k"].json()).or_default();
            if !is_late(&ev.ty) {
                *in_it = ev.ty == "B";
            }
            ev.ty == "C" && !*in_it
        })
    }

    /// Whether an event of the closure that a run has taken opens none of its own.
    fn takes_for_good(&self) -> bool {
        self.steps.starts_with("all B") && (self.stnm || !self.steps.contains("->"))
    }

    /// Whether the step after the closure stays hidden once the closure has gone past it.
    fn hides_the_step(&self) -> bool {
        let Some((_, closure)) = self.steps.split_once("all B") else {
            return false;
        };
        let Some((_, mut step)) = closure.split_once(" -> ") else {
            return false;
        };
        while step.starts_with("NOT ") {
            let Some((_, next)) = step.split_once(" -> ") else {
                return false;
            };
            step = next;
        }
        let past = if step.starts_with('(') {
            let mut open = 0;
            let close = step.find(|c: char| {
                open += i32::from(c == '(') - i32::from(c == ')');
                open == 0
            });
            &step[close.unwrap_or(0)..]
        } else {
            step.split_once(" -> ").map_or("", |(_, past)| past)
        };
        let is_for_one = !step.starts_with('(') && !step.starts_with("each");
        let takes_its_type = if is_for_one { past } else { step };
        let reads_a_step = |not: &String| not.contains("c.");
        step.contains("until")
            || past.contains("NOT")
            || takes_its_type.contains('B')
            || self.not.as_ref().is_some_and(reads_a_step)
    }

    /// Whether `ev` is read behind the others.
    fn lags(&self, ev: &Ev) -> bool {
        let for_the_step = || ev.ty == "B" && matches!(ev.fields["x"], Val::Int(x) if x > 1);
        is_late(&ev.ty) || self.of_its_type && for_the_step()
    }

    /// The log in the order in which the sources are read.
    fn as_read(&self) -> Vec<Ev> {
        let mut events = self.events.clone();
        events.sort_by_key(|ev| ev.ts + if self.lags(ev) { self.lag } else { 0 });
        events
    }
}

/// What the program gives for `events`, each match with its time, sorted, and how many late
/// events and runs it counts. `restored`: after each event the program goes on from its snapshot.
fn given(vpl: &str, events: &[Ev], restored: bool) -> Result<(Vec<String>, u64), String> {
    let compile = || Program::compile(vpl).map_err(|e| e.to_string());
    let late = |lost: LossCounters| lost.sequence_steps_out_of_order + lost.late_runs_cut;
    let mut program = compile()?;
    let mut lines = Vec::new();
    let mut counted = 0;
    let mut push = |emits: Vec<Emit>| {
        for (rec, time) in emits.iter().map(record) {
            lines.push(format!("{} @{}", rec.canon(), time - T0));
        }
    };
    for ev in events {
        let read = program.feed_json(&ev.ty, ev.json().as_bytes());
        push(read.map_err(|e| e.to_string())?);
        if restored {
            counted += late(program.losses());
            let snapshot = program.snapshot().map_err(|e| e.to_string())?;
            program = compile()?;
            program.restore(&snapshot).map_err(|e| e.to_string())?;
        }
    }
    push(program.end_of_input().map_err(|e| e.to_string())?);
    counted += late(program.losses());
    lines.sort();
    Ok((lines, counted))
}

/// What `case` gives that the law does not say, or the other way.
fn differs(case: &Case, seen: &mut Seen) -> Option<String> {
    if case.ends_before_it_begins() {
        return None;
    }
    let vpl = case.vpl();
    let (in_time, _) = match given(&vpl, &case.events, false) {
        Ok(given) => given,
        Err(why) => {
            seen.refused += 1;
            return why.contains("parse").then_some(why);
        }
    };
    let as_read = case.as_read();
    let mut differ = |restored: bool| {
        let late = given(&vpl, &as_read, restored);
        let (late, counted) = late.unwrap_or_else(|why| (vec![why], 0));
        let may_tell = case.takes_for_good() || case.hides_the_step();
        let is_told = late != in_time && counted > 0 && may_tell;
        seen.told += u64::from(is_told && !restored);
        (late != in_time && !is_told).then(|| {
            let list = |lines: &[String]| lines.join("\n  ");
            let how = if restored { ", restored" } else { "" };
            format!(
                "in time:\n  {}\nlate{how}:\n  {}",
                list(&in_time),
                list(&late)
            )
        })
    };
    let why = differ(false).or_else(|| differ(true));
    if why.is_none() && !in_time.is_empty() {
        seen.matched += 1;
        let read_before = |of: &Ev, other: &Ev| {
            let place = |ev: &Ev| as_read.iter().position(|e| e.fields["n"] == ev.fields["n"]);
            place(of) < place(other)
        };
        let is_passed = |late: &Ev| {
            let end = case.events.last().map_or(0, |last| last.ts) - 100_000;
            let taken =
                |b: &&Ev| b.ty == "B" && b.ts < end && b.ts > late.ts && read_before(b, late);
            case.events.iter().any(|b| taken(&b))
        };
        seen.passed += u64::from(case.events.iter().any(|ev| case.lags(ev) && is_passed(ev)));
    }
    why
}

/// What the cases drawn reach.
#[derive(Debug, Default)]
struct Seen {
    refused: u64,
    /// Those that give a match.
    matched: u64,
    /// Of these, those where an event of the closure is read before a late one that it follows
    /// in time.
    passed: u64,
    /// Those that give something else, and count it.
    told: u64,
}

#[test]
fn a_step_read_late_ends_the_closure_at_its_time() {
    // Each is played three times: fewer of them than of its neighbours.
    let total = crate::cases() * 2 / 5;
    let first = std::env::var("VARPULIS_SILENT_SEED").map_or(2_701_000, |_| crate::first_seed(0));
    let mut seen = Seen::default();
    let mut wrong = Vec::new();
    let mut differ = Vec::new();
    for seed in first..first + total {
        let case = draw::gen(&mut Rng::new(seed));
        let Some(why) = differs(&case, &mut seen) else {
            continue;
        };
        differ.push(seed);
        if wrong.len() < 3 {
            let with = |events: &[Ev]| Case {
                events: events.to_vec(),
                ..case.clone()
            };
            let differs = |case: &Case| differs(case, &mut Seen::default());
            let small = with(&reduce(&case.events, |evs| differs(&with(evs)).is_some()));
            let why = differs(&small).unwrap_or(why);
            let (vpl, events) = (small.vpl(), evt_text(&small.as_read()));
            wrong.push(format!("--- seed {seed} ---\n{vpl}{events}{why}\n"));
        }
    }
    let count = differ.len();
    println!("{total} cases from seed {first}, {count} differ");
    println!("{:?}", &differ[..count.min(60)]);
    println!("{seen:?}");
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    // A draw that reaches nothing passes everything.
    let enough = [(seen.matched, 18), (seen.passed, 15)];
    let reached = enough.iter().all(|(of, least)| of * 100 >= least * total);
    assert!(
        total < 100 || reached,
        "the generator has drifted: {seen:?}"
    );
}
