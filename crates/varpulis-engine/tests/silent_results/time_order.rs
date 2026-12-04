//! Time windows over events that come out of order within their type, with
//! and without `.watermark()` and `.allowed_lateness()`, and session
//! windows: the engine against the rules of windows-aggregations.md ("When
//! windows close", "Tumbling Windows", "Session Windows") and syntax.md
//! ("An event dropped for coming too late counts in `late_events`").
//!
//! The rules, as the oracle reads them:
//!
//! - "A program keeps a clock per input event type, the latest timestamp
//!   read of that type. A stream's clock is the slowest clock of the types
//!   feeding it ..., less its `.watermark(out_of_order: ...)`." One type
//!   here, so the stream's clock is the latest time read less the watermark.
//! - "The clocks move at the end of the batch, so an event stamped before
//!   another of its batch is filed where its time puts it": an event is
//!   judged on the clock before it, then the clock moves, then the windows
//!   it reached close.
//! - Tumbling: "A window opens at the time of its earliest event and lasts
//!   `<duration>` of event time: `[start, start + duration)`"; "It closes
//!   once its stream's clock reaches its end"; "The first event at or after
//!   its end opens the next window".
//! - Session: "Events no more than `<gap>` apart in time are one session,
//!   whatever order they come in; an event that falls within the gap of two
//!   sessions joins them"; "A session closes once its stream's clock is more
//!   than `<gap>` past its last event".
//! - Late: "an event stamped before the end of a window that has given its
//!   result (for a session window, within the gap of a session that has
//!   given its result), or one that would open a window its stream's clock
//!   has already passed" is dropped and counted in `late_events`; so is an
//!   event "stamped before its clock less that lateness" on a stream that
//!   declares `.allowed_lateness()`.
//! - "A window dates its result at its last event"; "Each result of
//!   `.aggregate()` carries its key under the key field's name"; "At the end
//!   of a bounded input, every window closes."
//!
//! One case the rules leave open, and the oracle leaves undecided: an event
//! stamped before the start of its key's open tumbling window, within a
//! window's length of it, and late by none of the rules. Whether it joins
//! that window, opens one that overlaps it, or moves it, the docs do not
//! say. Doc ambiguity 15 in the audit's findings.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use varpulis_engine::LossCounters;

use crate::differential::{evt_text, reduce};
use crate::engine;
use crate::model::{canon_bag, canon_trace, Ev, Rec, Trace, Val, T0};
use crate::rng::Rng;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Win {
    /// `.window(d)`, milliseconds.
    Tumbling(i64),
    /// `.window(session: gap)`.
    Session(i64),
    /// `.window(size, sliding: slide)`.
    Sliding(i64, i64),
}

#[derive(Clone, Debug)]
pub struct Case {
    pub win: Win,
    pub partitioned: bool,
    pub watermark: Option<i64>,
    pub lateness: Option<i64>,
    /// The events in time order (ties in the order they were made).
    pub sorted: Vec<Ev>,
    /// The same events in the order they arrive.
    pub arrival: Vec<Ev>,
}

impl Case {
    pub fn vpl(&self) -> String {
        let mut out = String::from("stream S = A\n");
        if self.partitioned {
            out.push_str("    .partition_by(k)\n");
        }
        if let Some(w) = self.watermark {
            let _ = writeln!(out, "    .watermark(out_of_order: {w}ms)");
        }
        if let Some(l) = self.lateness {
            let _ = writeln!(out, "    .allowed_lateness({l}ms)");
        }
        let _ = match self.win {
            Win::Tumbling(d) => writeln!(out, "    .window({d}ms)"),
            Win::Session(g) => writeln!(out, "    .window(session: {g}ms)"),
            Win::Sliding(size, slide) => writeln!(out, "    .window({size}ms, sliding: {slide}ms)"),
        };
        out.push_str("    .aggregate(n: count(), s: sum(x), lo: min(x), hi: max(x))\n");
        if self.partitioned {
            out.push_str("    .emit(k: k, n: n, s: s, lo: lo, hi: hi)\n");
        } else {
            out.push_str("    .emit(n: n, s: s, lo: lo, hi: hi)\n");
        }
        out
    }
}

/// What a run gave: the emits and their times after each event, then at
/// the end of the input, and the loss counters.
pub struct Run {
    pub trace: Trace,
    pub times: Vec<Vec<i64>>,
    pub losses: LossCounters,
}

pub fn run(vpl: &str, events: &[Ev]) -> Result<Run, String> {
    let mut program = engine::compile(vpl)?;
    let (mut trace, mut times) = (Vec::new(), Vec::new());
    let mut push = |emits: Vec<varpulis_engine::Emit>| {
        let (recs, at): (Vec<Rec>, Vec<i64>) = emits.iter().map(engine::record).unzip();
        trace.push(recs);
        times.push(at);
    };
    for ev in events {
        push(
            program
                .feed_json(&ev.ty, ev.json().as_bytes())
                .map_err(|e| e.to_string())?,
        );
    }
    push(program.end_of_input().map_err(|e| e.to_string())?);
    Ok(Run {
        trace,
        times,
        losses: program.losses(),
    })
}

fn sorted_times(times: &[Vec<i64>]) -> Vec<Vec<i64>> {
    times
        .iter()
        .map(|t| {
            let mut t = t.clone();
            t.sort_unstable();
            t
        })
        .collect()
}

/// A window the oracle holds open.
#[derive(Clone, Debug)]
struct Open {
    key: Option<String>,
    /// Tumbling: the window's start. Session: its first event.
    start: i64,
    /// The events: time and `x`.
    events: Vec<(i64, i64)>,
}

impl Open {
    fn last(&self) -> i64 {
        self.events.iter().map(|e| e.0).max().unwrap_or(self.start)
    }

    fn first(&self) -> i64 {
        self.events.iter().map(|e| e.0).min().unwrap_or(self.start)
    }

    fn result(&self) -> (Rec, i64) {
        let mut fields = BTreeMap::new();
        if let Some(k) = &self.key {
            fields.insert("k".to_string(), Val::Str(k.clone()));
        }
        let xs: Vec<i64> = self.events.iter().map(|e| e.1).collect();
        fields.insert("n".to_string(), Val::Int(xs.len() as i64));
        fields.insert(
            "s".to_string(),
            Val::Float(xs.iter().map(|&x| x as f64).sum()),
        );
        fields.insert("lo".to_string(), Val::Int(*xs.iter().min().unwrap_or(&0)));
        fields.insert("hi".to_string(), Val::Int(*xs.iter().max().unwrap_or(&0)));
        (
            Rec {
                stream: "S".to_string(),
                fields,
            },
            self.last(),
        )
    }
}

/// What the docs say a case gives, arrival order as given.
pub struct Expected {
    pub trace: Trace,
    pub times: Vec<Vec<i64>>,
    pub late: u64,
}

fn key_of(ev: &Ev, partitioned: bool) -> Option<String> {
    if !partitioned {
        return None;
    }
    match ev.fields.get("k") {
        Some(Val::Str(s)) => Some(s.clone()),
        _ => None,
    }
}

fn x_of(ev: &Ev) -> i64 {
    match ev.fields.get("x") {
        Some(Val::Int(i)) => *i,
        _ => 0,
    }
}

/// The documented result of a tumbling or session case. `Err` names the
/// rule the docs leave open, or the finding a case would only show again
/// (`reach_known` false).
pub fn oracle(case: &Case, reach_known: bool) -> Result<Expected, &'static str> {
    let held = case.watermark.unwrap_or(0);
    let mut latest: Option<i64> = None;
    let mut open: Vec<Open> = Vec::new();
    // The windows that have given their result, per key: (first, end) for a
    // tumbling window, (first, last event) for a session.
    let mut given: BTreeMap<Option<String>, Vec<(i64, i64)>> = BTreeMap::new();
    let (mut trace, mut times) = (Vec::new(), Vec::new());
    let mut late = 0;
    let close = |open: &mut Vec<Open>,
                 given: &mut BTreeMap<Option<String>, Vec<(i64, i64)>>,
                 shut: &dyn Fn(&Open) -> bool|
     -> (Vec<Rec>, Vec<i64>) {
        let (mut recs, mut at) = (Vec::new(), Vec::new());
        let mut i = 0;
        while i < open.len() {
            if shut(&open[i]) {
                let o = open.remove(i);
                let span = match case.win {
                    Win::Tumbling(d) => (o.start, o.start + d),
                    _ => (o.first(), o.last()),
                };
                given.entry(o.key.clone()).or_default().push(span);
                let (rec, t) = o.result();
                recs.push(rec);
                at.push(t);
            } else {
                i += 1;
            }
        }
        (recs, at)
    };
    for ev in &case.arrival {
        let (key, t, x) = (key_of(ev, case.partitioned), ev.ts, x_of(ev));
        let clock = latest.map(|l| l - held);
        let mut is_late = case
            .lateness
            .is_some_and(|l| clock.is_some_and(|c| t < c - l));
        if !is_late {
            let done = given.get(&key).cloned().unwrap_or_default();
            match case.win {
                Win::Tumbling(d) => {
                    if done.iter().any(|&(_, end)| t < end) {
                        is_late = true;
                    } else if let Some(o) = open
                        .iter_mut()
                        .find(|o| o.key == key && o.start <= t && t < o.start + d)
                    {
                        o.events.push((t, x));
                    } else if open
                        .iter()
                        .any(|o| o.key == key && o.start > t && o.start < t + d)
                    {
                        return Err("an event before its key's open window, within a window of it");
                    } else if clock.is_some_and(|c| c >= t + d) {
                        is_late = true;
                    } else {
                        open.push(Open {
                            key: key.clone(),
                            start: t,
                            events: vec![(t, x)],
                        });
                    }
                }
                Win::Session(g) => {
                    let near = |first: i64, last: i64| t >= first - g && t <= last + g;
                    if done.iter().any(|&(f, l)| near(f, l)) {
                        if !reach_known
                            && case.partitioned
                            && open
                                .iter()
                                .any(|o| o.key == key && near(o.first(), o.last()))
                        {
                            return Err("H39, pinned: late within the gap of a session given, \
                                        and of an open one of its key");
                        }
                        is_late = true;
                    } else {
                        let (touching, rest): (Vec<Open>, Vec<Open>) = std::mem::take(&mut open)
                            .into_iter()
                            .partition(|o| o.key == key && near(o.first(), o.last()));
                        open = rest;
                        if touching.is_empty() {
                            if clock.is_some_and(|c| c - t > g) {
                                is_late = true;
                            } else {
                                open.push(Open {
                                    key: key.clone(),
                                    start: t,
                                    events: vec![(t, x)],
                                });
                            }
                        } else {
                            let mut events: Vec<(i64, i64)> =
                                touching.into_iter().flat_map(|o| o.events).collect();
                            events.push((t, x));
                            let start = events.iter().map(|e| e.0).min().unwrap_or(t);
                            open.push(Open {
                                key: key.clone(),
                                start,
                                events,
                            });
                        }
                    }
                }
                Win::Sliding(..) => return Err("sliding windows: no oracle"),
            }
        }
        if is_late {
            late += 1;
        }
        latest = Some(latest.map_or(t, |l| l.max(t)));
        let c = latest.unwrap_or(t) - held;
        let (recs, at) = match case.win {
            Win::Tumbling(d) => close(&mut open, &mut given, &|o: &Open| o.start + d <= c),
            Win::Session(g) => close(&mut open, &mut given, &|o: &Open| c - o.last() > g),
            Win::Sliding(..) => (Vec::new(), Vec::new()),
        };
        trace.push(recs);
        times.push(at);
    }
    let (recs, at) = close(&mut open, &mut given, &|_: &Open| true);
    trace.push(recs);
    times.push(at);
    Ok(Expected { trace, times, late })
}

const KEYS: &[&str] = &["u", "v"];

/// Events of type `A` in time order: a key, an int `x`, gaps of 0 to 5 s.
fn timeline(rng: &mut Rng, gaps: &[i64]) -> Vec<Ev> {
    let n = rng.range(3, 14);
    let mut ts = T0;
    let mut out = Vec::new();
    for i in 0..n {
        if i > 0 {
            ts += *rng.pick(gaps);
        }
        let mut fields = BTreeMap::new();
        fields.insert("k".to_string(), Val::Str((*rng.pick(KEYS)).to_string()));
        fields.insert("x".to_string(), Val::Int(rng.range(-3, 9)));
        out.push(Ev {
            ty: "A".to_string(),
            ts,
            fields,
        });
    }
    out
}

/// The events in an order where none arrives after one stamped more than
/// `jitter` later than itself.
fn jittered(rng: &mut Rng, sorted: &[Ev], jitter: i64) -> Vec<Ev> {
    let mut keyed: Vec<(i64, usize, Ev)> = sorted
        .iter()
        .enumerate()
        .map(|(i, e)| (e.ts + rng.range(0, jitter), i, e.clone()))
        .collect();
    keyed.sort_by_key(|(at, i, _)| (*at, *i));
    keyed.into_iter().map(|(_, _, e)| e).collect()
}

const GAPS: &[i64] = &[0, 500, 1000, 1000, 1500, 2000, 3000, 5000];

fn window(rng: &mut Rng, sliding: bool) -> Win {
    match rng.below(if sliding { 3 } else { 2 }) {
        0 => Win::Tumbling(*rng.pick(&[2000, 3000, 5000])),
        1 => Win::Session(*rng.pick(&[1000, 1500, 2000, 3000])),
        _ => {
            let size = *rng.pick(&[2000, 3000, 5000]);
            Win::Sliding(size, *rng.pick(&[1000, size / 2, size]))
        }
    }
}

/// A watermark, and events that arrive out of order by no more than it.
fn covered(rng: &mut Rng) -> Case {
    let watermark = *rng.pick(&[1000, 2000, 4000]);
    let sorted = timeline(rng, GAPS);
    let jitter = *rng.pick(&[watermark / 2, watermark]);
    let arrival = jittered(rng, &sorted, jitter);
    Case {
        win: window(rng, true),
        partitioned: rng.chance(50),
        watermark: Some(watermark),
        lateness: if rng.chance(25) {
            Some(*rng.pick(&[0, 1000]))
        } else {
            None
        },
        sorted,
        arrival,
    }
}

/// Tumbling or session, any disorder, with or without a watermark and a
/// lateness.
fn any_disorder(rng: &mut Rng) -> Case {
    let sorted = timeline(rng, GAPS);
    let jitter = *rng.pick(&[0, 0, 1000, 2500, 5000]);
    let arrival = jittered(rng, &sorted, jitter);
    Case {
        win: window(rng, false),
        partitioned: rng.chance(50),
        watermark: if rng.chance(40) {
            Some(*rng.pick(&[1000, 2000]))
        } else {
            None
        },
        lateness: if rng.chance(30) {
            Some(*rng.pick(&[0, 500, 1500]))
        } else {
            None
        },
        sorted,
        arrival,
    }
}

fn describe(case: &Case, events: &[Ev]) -> String {
    format!("{}\n{}", case.vpl(), evt_text(events))
}

/// The in-order run against the out-of-order one, both with the watermark:
/// the same results, the same times, nothing late.
fn covered_differs(case: &Case) -> Option<String> {
    let vpl = case.vpl();
    let (Ok(sorted), Ok(arrival)) = (run(&vpl, &case.sorted), run(&vpl, &case.arrival)) else {
        return Some("a run failed".to_string());
    };
    let bag = |r: &Run| -> Vec<(String, i64)> {
        let mut out: Vec<(String, i64)> = r
            .trace
            .iter()
            .zip(&r.times)
            .flat_map(|(recs, at)| recs.iter().map(Rec::canon).zip(at.iter().copied()))
            .collect();
        out.sort();
        out
    };
    let (a, b) = (bag(&sorted), bag(&arrival));
    if a == b && arrival.losses.late_events == 0 {
        return None;
    }
    let mut out = String::new();
    if canon_bag(&sorted.trace) == canon_bag(&arrival.trace) {
        let _ = writeln!(out, "same results, other times or late events");
    }
    let _ = writeln!(
        out,
        "  in time order: {a:?}, late {}\n  as they arrive: {b:?}, late {}",
        sorted.losses.late_events, arrival.losses.late_events
    );
    Some(out)
}

/// The run against the oracle: the same results after each event, the same
/// times, and `late_events` counts what the rules drop.
fn oracle_differs(case: &Case, reach_known: bool) -> Result<Option<String>, &'static str> {
    let expected = match oracle(case, reach_known) {
        Ok(e) => e,
        Err(why) => {
            return match conservation(case) {
                Some(lost) => Ok(Some(lost)),
                None => Err(why),
            };
        }
    };
    let Ok(got) = run(&case.vpl(), &case.arrival) else {
        return Ok(Some("the run failed".to_string()));
    };
    let same = canon_trace(&expected.trace) == canon_trace(&got.trace)
        && sorted_times(&expected.times) == sorted_times(&got.times)
        && expected.late == got.losses.late_events;
    if same {
        return Ok(None);
    }
    let mut out = String::new();
    let (e, g) = (canon_trace(&expected.trace), canon_trace(&got.trace));
    let (et, gt) = (sorted_times(&expected.times), sorted_times(&got.times));
    for i in 0..e.len().max(g.len()) {
        if e.get(i) != g.get(i) || et.get(i) != gt.get(i) {
            let at = case.arrival.get(i).map_or_else(
                || "the end of the input".to_string(),
                |ev| format!("event {} (@{}ms)", i + 1, ev.ts - T0),
            );
            let _ = writeln!(
                out,
                "at {at}:\n  documented: {:?} at {:?}\n  engine:     {:?} at {:?}",
                e.get(i),
                et.get(i)
                    .map(|t| t.iter().map(|t| t - T0).collect::<Vec<_>>()),
                g.get(i),
                gt.get(i)
                    .map(|t| t.iter().map(|t| t - T0).collect::<Vec<_>>()),
            );
        }
    }
    let _ = writeln!(
        out,
        "late_events: documented {}, engine {}",
        expected.late, got.losses.late_events
    );
    Ok(Some(out))
}

/// Where the docs leave a tumbling case open, one thing holds whichever way
/// it is read: each event is in one window's result, or counted late.
fn conservation(case: &Case) -> Option<String> {
    if !matches!(case.win, Win::Tumbling(_)) {
        return None;
    }
    let got = run(&case.vpl(), &case.arrival).ok()?;
    let taken: i64 = got
        .trace
        .iter()
        .flatten()
        .map(|r| match r.fields.get("n") {
            Some(Val::Int(n)) => *n,
            _ => 0,
        })
        .sum();
    let late = got.losses.late_events as i64;
    let total = case.arrival.len() as i64;
    (taken + late != total).then(|| {
        format!(
            "undecided by the docs, but {total} events gave windows of {taken} and {late} late: \
             events lost or counted twice, in silence\n  engine: {:?}",
            canon_trace(&got.trace)
        )
    })
}

/// Keep the events a difference needs, in their arrival order.
fn shrink(case: &Case, fails: impl Fn(&Case) -> bool) -> Case {
    let arrival = reduce(&case.arrival, |evs| {
        let mut smaller = case.clone();
        smaller.arrival = evs.to_vec();
        smaller.sorted = evs.to_vec();
        smaller.sorted.sort_by_key(|e| e.ts);
        fails(&smaller)
    });
    let mut out = case.clone();
    out.sorted = arrival.clone();
    out.sorted.sort_by_key(|e| e.ts);
    out.arrival = arrival;
    out
}

fn check(test: u64, make: fn(&mut Rng) -> Case, oracle_mode: bool, reach_known: bool) {
    let total = crate::cases();
    let first = crate::first_seed(test);
    let (mut same, mut differ) = (0u64, 0u64);
    let (mut disordered, mut with_late) = (0u64, 0u64);
    let mut undecided: BTreeMap<&'static str, u64> = BTreeMap::new();
    let mut shown = Vec::new();
    for seed in first..first + total {
        let mut rng = Rng::new(seed);
        let case = make(&mut rng);
        if case
            .arrival
            .iter()
            .zip(&case.sorted)
            .any(|(a, b)| a.ts != b.ts)
        {
            disordered += 1;
        }
        if oracle_mode && oracle(&case, true).is_ok_and(|e| e.late > 0) {
            with_late += 1;
        }
        let verdict = if oracle_mode {
            oracle_differs(&case, reach_known)
        } else {
            Ok(covered_differs(&case))
        };
        match verdict {
            Err(why) => *undecided.entry(why).or_default() += 1,
            Ok(None) => same += 1,
            Ok(Some(_)) => {
                differ += 1;
                if shown.len() < 4 {
                    let fails = |c: &Case| {
                        if oracle_mode {
                            matches!(oracle_differs(c, reach_known), Ok(Some(_)))
                        } else {
                            covered_differs(c).is_some()
                        }
                    };
                    let small = shrink(&case, fails);
                    let why = if oracle_mode {
                        oracle_differs(&small, reach_known).ok().flatten()
                    } else {
                        covered_differs(&small)
                    }
                    .unwrap_or_default();
                    shown.push(format!(
                        "--- seed {seed} ---\n{}{why}",
                        describe(&small, &small.arrival)
                    ));
                }
            }
        }
    }
    let skipped: u64 = undecided.values().sum();
    println!(
        "{total} cases from seed {first}: {same} as documented, {skipped} undecided by the docs, \
         {differ} differ; {disordered} out of order, {with_late} with late events"
    );
    for (why, n) in &undecided {
        println!("  undecided: {n} x {why}");
    }
    assert!(
        same * 2 >= total,
        "only {same} of {total} cases were compared: the generator has drifted"
    );
    assert!(
        shown.is_empty(),
        "{differ} of {total} cases differ from the documented result:\n{}",
        shown.join("\n")
    );
}

/// windows-aggregations.md: "A window holds its events in time order,
/// whatever order they come in"; "`.watermark(out_of_order: 30s)` on a
/// stream holds its windows 30 seconds longer, for events that arrive
/// late"; "an event stamped before another of its batch is filed where its
/// time puts it". Out of order by no more than the watermark, a stream
/// gives what it gives in time order, and drops nothing.
#[test]
fn out_of_order_within_the_watermark_gives_the_in_order_results() {
    check(40, covered, false, false);
}

/// The clock, the closing and the lateness rules of the module comment,
/// tumbling and session windows, in order and out of order.
#[test]
fn time_windows_close_and_drop_as_documented() {
    check(41, any_disorder, true, false);
}

/// The same, with the cases of H39 in: a late event that also falls within
/// the gap of an open session of its key.
#[test]
#[ignore = "H39: a partitioned session takes an event within the gap of a session it gave"]
fn time_windows_close_and_drop_as_documented_with_h39() {
    check(41, any_disorder, true, true);
}
