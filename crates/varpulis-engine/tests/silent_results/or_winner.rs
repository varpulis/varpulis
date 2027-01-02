//! An `or` after a closure, under `.each()`, where each event of the closure has a match of its
//! own: `A -> all B -> NOT X where v == b.v -> ((D -> E) or F)`.
//!
//! The law: each B alone in the log, with the others left out, gives the matches that it gives
//! among them. An alternative that completes ends the others for the Bs that it holds, and a B
//! that it had let go has its match through another.
//!
//! Every B is read before an alternative begins, or its `and` holds an event: the closure of the
//! run that follows it takes no more, where a B alone would open it later. To a B that is read
//! after, the alternative opens once no run follows it, for the events to come: the one that ends
//! the last of these runs could begin it for a B alone, and does not among the others. Left out
//! too: a step of an alternative that reads `b`, as it reads the last of the Bs that wait.

use std::fmt::Write as _;

use varpulis_engine::{event_from_json, Emit, Program};

use crate::differential::{evt_text, reduce};
use crate::engine::record;
use crate::model::{Ev, Val, T0};
use crate::rng::Rng;

mod draw;

#[derive(Clone, Debug)]
struct Case {
    /// The pattern.
    steps: String,
    /// The aliases of each alternative of the first `or`.
    alternatives: Vec<Vec<String>>,
    /// Those of the steps after it.
    after: Vec<String>,
    within: Option<i64>,
    keyed: bool,
    /// As they are read: some types can be read behind the others.
    events: Vec<Ev>,
}

impl Case {
    fn vpl(&self) -> String {
        let mut out = format!("pattern P = {}", self.steps);
        if let Some(within) = self.within {
            let _ = write!(out, "\n    within {within}ms");
        }
        if self.keyed {
            out.push_str("\n    partition by k");
        }
        out.push_str("\n\nstream S = P\n    .emit(a: a.n, b: b.n");
        for alias in self.aliases() {
            // Nothing is 0: an alias of an alternative that the match did not take.
            let _ = write!(out, ", {alias}: {alias}.n ?? 0");
        }
        out.push_str(")\n");
        out
    }

    /// Those of the steps after the closure.
    fn aliases(&self) -> impl Iterator<Item = &String> {
        self.alternatives.iter().flatten().chain(&self.after)
    }
}

/// The number of an event, its place in the whole log.
fn number(ev: &Ev) -> i64 {
    match ev.fields["n"] {
        Val::Int(n) => n,
        _ => 0,
    }
}

/// A match. Each event by its number.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Found {
    b: i64,
    a: i64,
    /// The steps after the closure, and the time.
    what: String,
    /// The alternative of the first `or` that it went through, and the event that completed it.
    through: Option<(usize, i64)>,
    /// The event that gives it, 0 in a batch.
    at: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Way {
    OneByOne,
    /// After each event another program goes on from the snapshot.
    Restored,
    InBatches,
}

/// The program twice, and its snapshot before the first event, to begin again from.
struct Host {
    programs: [Program; 2],
    empty: Vec<u8>,
}

impl Host {
    fn of(vpl: &str) -> Result<Self, String> {
        let compile = || Program::compile(vpl).map_err(|e| e.to_string());
        let programs = [compile()?, compile()?];
        let empty = programs[0].snapshot().map_err(|e| e.to_string())?;
        Ok(Self { programs, empty })
    }

    /// What the program of `case` gives for `events`, in the order of the Bs.
    fn given(&mut self, case: &Case, events: &[Ev], way: Way) -> Result<Vec<Found>, String> {
        fn error(e: varpulis_engine::Error) -> String {
            e.to_string()
        }
        let mut found = Vec::new();
        let mut push = |at: i64, emits: Vec<Emit>| {
            for (rec, time) in emits.iter().map(record) {
                let of = |alias: &str| match rec.fields.get(alias) {
                    Some(Val::Int(n)) => *n,
                    _ => 0,
                };
                let last = |aliases: &Vec<String>| aliases.iter().map(|alias| of(alias)).max();
                let last = case.alternatives.iter().map(last).enumerate();
                let took = last.filter_map(|(i, last)| Some((i, last.filter(|last| *last > 0)?)));
                let mut what = String::new();
                for alias in case.aliases().filter(|alias| of(alias) > 0) {
                    let _ = write!(what, "{alias}={} ", of(alias));
                }
                let _ = write!(what, "@{}", time - T0);
                found.push(Found {
                    b: of("b"),
                    a: of("a"),
                    what,
                    through: took.min(),
                    at,
                });
            }
        };
        let [one, other] = &mut self.programs;
        let (mut one, mut other) = (one, other);
        one.restore(&self.empty).map_err(error)?;
        if way == Way::InBatches {
            for chunk in events.chunks(3) {
                let of = |ev: &Ev| event_from_json(&ev.ty, ev.json().as_bytes());
                let batch: Result<Vec<_>, _> = chunk.iter().map(of).collect();
                push(0, one.feed_batch(batch.map_err(error)?).map_err(error)?);
            }
        } else {
            for ev in events {
                let read = one.feed_json(&ev.ty, ev.json().as_bytes());
                push(number(ev), read.map_err(error)?);
                if way == Way::Restored {
                    let snapshot = one.snapshot().map_err(error)?;
                    other.restore(&snapshot).map_err(error)?;
                    std::mem::swap(&mut one, &mut other);
                }
            }
        }
        push(0, one.end_of_input().map_err(error)?);
        found.sort();
        Ok(found)
    }

    /// What each B of `case` gives alone in the log, in the order of the Bs.
    fn given_alone(&mut self, case: &Case) -> Result<Vec<Found>, String> {
        let mut found = Vec::new();
        for b in case.events.iter().filter(|ev| ev.ty == "B") {
            let stays = |ev: &&Ev| ev.ty != "B" || number(ev) == number(b);
            let log: Vec<Ev> = case.events.iter().filter(stays).cloned().collect();
            found.extend(self.given(case, &log, Way::OneByOne)?);
        }
        found.sort();
        Ok(found)
    }
}

/// What `case` gives that the law does not say, or the other way.
fn differs(case: &Case, seen: &mut Seen) -> Option<String> {
    let mut host = match Host::of(&case.vpl()) {
        Ok(host) => host,
        Err(why) => return Some(why),
    };
    let mut alone = match host.given_alone(case) {
        Ok(alone) => alone,
        Err(why) => return Some(why),
    };
    seen.count(case, &alone);
    for way in [Way::OneByOne, Way::Restored, Way::InBatches] {
        let among = match host.given(case, &case.events, way) {
            Ok(among) => among,
            Err(why) => return Some(why),
        };
        if way == Way::InBatches {
            for found in &mut alone {
                found.at = 0;
            }
            alone.sort();
        }
        if among != alone {
            let line = |f: &Found| format!("  b={} a={} {}, given at {}\n", f.b, f.a, f.what, f.at);
            let lines = |found: &[Found]| found.iter().map(line).collect::<String>();
            let (among, alone) = (lines(&among), lines(&alone));
            return Some(format!(
                "among the others, {way:?}:\n{among}alone:\n{alone}"
            ));
        }
    }
    None
}

/// What the cases drawn reach, by what each B gives alone in the log.
#[derive(Debug, Default)]
struct Seen {
    /// Those that give a match.
    matched: u64,
    /// Those where two Bs of a run go through different alternatives: the first to complete had
    /// let go a B that waited in another.
    apart: u64,
    /// Of these, those where one event completes the two.
    at_once: u64,
    /// Of these, those where both are completed past the end of the run, by events read late.
    past_the_end: u64,
}

impl Seen {
    fn count(&mut self, case: &Case, alone: &[Found]) {
        // The events that complete the two, for each pair of them.
        let mut apart: Vec<[i64; 2]> = Vec::new();
        for one in alone {
            let other = |other: &&Found| other.a == one.a && other.b > one.b;
            for other in alone.iter().filter(other) {
                let (one, other) = (one.through, other.through);
                let pair = one.zip(other).filter(|(one, other)| one.0 != other.0);
                apart.extend(pair.map(|(one, other)| [one.1, other.1]));
            }
        }
        // The last A is stamped past the end of the runs.
        let of_a = case.events.iter().filter(|ev| ev.ty == "A");
        let end = of_a.map(number).max();
        let past = |at: &i64| case.within.is_some() && Some(*at) > end;
        let at_once = apart.iter().any(|[one, other]| one == other);
        self.matched += u64::from(!alone.is_empty());
        self.apart += u64::from(!apart.is_empty());
        self.at_once += u64::from(at_once);
        self.past_the_end += u64::from(apart.iter().any(|at| at.iter().all(past)));
    }
}

#[test]
fn each_event_goes_through_an_or_as_it_does_alone() {
    // Each is played six times: fewer of them than of its neighbours.
    let total = crate::cases() * 2 / 5;
    let first = std::env::var("VARPULIS_SILENT_SEED").map_or(2_801_000, |_| crate::first_seed(0));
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
            let (vpl, events) = (small.vpl(), evt_text(&small.events));
            wrong.push(format!("--- seed {seed} ---\n{vpl}{events}{why}\n"));
        }
    }
    let count = differ.len();
    println!("{total} cases from seed {first}, {count} differ");
    println!("{:?}", &differ[..count.min(60)]);
    println!("{seen:?}");
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    // A draw that reaches nothing passes everything.
    let enough = [(seen.apart, 25), (seen.at_once, 1), (seen.past_the_end, 1)];
    let reached = enough.iter().all(|(of, least)| of * 100 >= least * total);
    assert!(
        total < 100 || reached,
        "the generator has drifted: {seen:?}"
    );
}
