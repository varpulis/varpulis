//! Timers and the idle grace, against what the host API documents.
//!
//! The rules, from the engine's README ("`Program::compile_with` /
//! `next_deadline` / `fire_due`") and `Program`'s own docs, which docs.rs
//! publishes (keywords.md says the same in fewer words):
//!
//! - "The first call starts the timers: a `timer(p, initial_delay: d)`
//!   first fires at `now + d + p`, then every `p`, and this call fires
//!   nothing"; under `TimerClock::EventTime`, the first event fed starts
//!   them.
//! - "Under `TimerClock::EventTime`, each event moves the timers' clock to
//!   its time when later, and a timer due at or before that time fires just
//!   before the event, what it emits coming first."
//! - "Late by more than a period, a timer fires **once**, stamped with the
//!   latest deadline `now` has reached, and the periods before it are
//!   counted in `timer_periods_skipped` ... Its next deadline stays on its
//!   schedule."
//! - "The event a timer fires has the type `Timer_<stream>`, the deadline as
//!   its time and as a `timestamp` field (epoch milliseconds)."
//! - "A `now` that is not later than the clock does nothing."
//! - `end_of_input`: "Timers do not fire here."
//! - "A snapshot keeps the timers' clock and each one's next deadline."
//! - `set_idle_grace`: "once an event type has sent nothing for `grace` of
//!   wall-clock time, its event time moves on with the wall clock, less the
//!   grace, so the windows it feeds close even when it has nothing more to
//!   say"; "A type not read yet that can cancel an absence is quiet from the
//!   first event the program read: where it never comes, the absence is
//!   raised about a grace after its deadline"; "`None`, the default, judges
//!   the program in event time alone".

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use varpulis_engine::{CompileOptions, Emit, Program, TimerClock};

use crate::engine;
use crate::model::{canon_trace, Rec, Val, T0};
use crate::rng::Rng;

#[derive(Clone, Copy, Debug)]
struct Timer {
    period: i64,
    delay: i64,
    /// `at: timestamp` in its emit.
    at: bool,
}

#[derive(Clone, Copy, Debug)]
enum Step {
    /// `feed` of an `A` at this time.
    Feed(i64, i64),
    /// `fire_due` at this time (the host clock only).
    Fire(i64),
}

#[derive(Clone, Debug)]
struct Case {
    timers: Vec<Timer>,
    host: bool,
    steps: Vec<Step>,
}

impl Case {
    fn vpl(&self) -> String {
        let mut out = String::new();
        for (i, t) in self.timers.iter().enumerate() {
            let at = if t.at { ", at: timestamp" } else { "" };
            let _ = writeln!(
                out,
                "stream T{i} = timer({}ms, initial_delay: {}ms)\n    .emit(kind: \"beat\"{at})\n",
                t.period, t.delay
            );
        }
        out.push_str("stream S = A\n    .emit(x: x)\n");
        out
    }

    fn describe(&self) -> String {
        let mut out = format!(
            "clock: {}\n{}",
            if self.host { "host" } else { "event time" },
            self.vpl()
        );
        for step in &self.steps {
            let _ = match step {
                Step::Feed(t, x) => writeln!(out, "@{}ms A {{ x: {x} }}", t - T0),
                Step::Fire(t) => writeln!(out, "fire_due(@{}ms)", t - T0),
            };
        }
        out
    }
}

/// What a run gave, step by step: the records in the order they came, and
/// their times; then the skipped periods.
struct Got {
    steps: Vec<Vec<(Rec, i64)>>,
    skipped: u64,
}

fn at(ms: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(ms).unwrap_or_default()
}

fn run(case: &Case) -> Result<Got, String> {
    let clock = if case.host {
        TimerClock::Host
    } else {
        TimerClock::EventTime
    };
    let mut program = Program::compile_with(&case.vpl(), &CompileOptions::new().timer_clock(clock))
        .map_err(|e| e.to_string())?;
    let mut steps = Vec::new();
    let recs = |emits: Vec<Emit>| emits.iter().map(engine::record).collect::<Vec<_>>();
    for step in &case.steps {
        let emits = match step {
            Step::Feed(t, x) => program
                .feed_json("A", format!("{{\"ts\":{t},\"x\":{x}}}").as_bytes())
                .map_err(|e| e.to_string())?,
            Step::Fire(t) => program.fire_due(at(*t)).map_err(|e| e.to_string())?,
        };
        steps.push(recs(emits));
    }
    steps.push(recs(program.end_of_input().map_err(|e| e.to_string())?));
    Ok(Got {
        steps,
        skipped: program.losses().timer_periods_skipped,
    })
}

fn beat(i: usize, t: &Timer, deadline: i64) -> (Rec, i64) {
    let mut fields = BTreeMap::new();
    fields.insert("kind".to_string(), Val::Str("beat".to_string()));
    if t.at {
        fields.insert("at".to_string(), Val::Int(deadline));
    }
    (
        Rec {
            stream: format!("T{i}"),
            fields,
        },
        deadline,
    )
}

/// The documented run: timer records first in each step, then the `S`
/// record of a feed.
fn oracle(case: &Case) -> (Vec<Vec<(Rec, i64)>>, u64) {
    let mut clock: Option<i64> = None;
    let mut next: Vec<i64> = Vec::new();
    let mut skipped = 0u64;
    let mut steps = Vec::new();
    for step in &case.steps {
        let mut out = Vec::new();
        let now = match step {
            Step::Feed(t, _) if !case.host => Some(*t),
            Step::Fire(t) => Some(*t),
            Step::Feed(..) => None,
        };
        if let Some(now) = now {
            match clock {
                None => {
                    clock = Some(now);
                    next = case
                        .timers
                        .iter()
                        .map(|t| now + t.delay + t.period)
                        .collect();
                }
                Some(c) if now > c => {
                    for (i, t) in case.timers.iter().enumerate() {
                        if next[i] <= now {
                            let due = (now - next[i]) / t.period + 1;
                            let latest = next[i] + (due - 1) * t.period;
                            out.push(beat(i, t, latest));
                            skipped += (due - 1) as u64;
                            next[i] = latest + t.period;
                        }
                    }
                    clock = Some(now);
                }
                Some(_) => {}
            }
        }
        if let Step::Feed(t, x) = step {
            let mut fields = BTreeMap::new();
            fields.insert("x".to_string(), Val::Int(*x));
            out.push((
                Rec {
                    stream: "S".to_string(),
                    fields,
                },
                *t,
            ));
        }
        steps.push(out);
    }
    steps.push(Vec::new());
    (steps, skipped)
}

fn gen(rng: &mut Rng) -> Case {
    let n = rng.range(1, 2);
    let timers = (0..n)
        .map(|_| Timer {
            period: *rng.pick(&[1000, 2000, 5000]),
            delay: *rng.pick(&[0, 500, 3000]),
            at: rng.chance(50),
        })
        .collect();
    let host = rng.chance(40);
    let mut t = T0;
    let mut steps = Vec::new();
    for i in 0..rng.range(3, 14) {
        if i > 0 {
            t += *rng.pick(&[0, 300, 700, 1000, 2500, 6000, 15000]);
        }
        // Now and then a step back in time, which moves no clock.
        let when = if i > 0 && rng.chance(15) {
            t - *rng.pick(&[500, 4000])
        } else {
            t
        };
        if host && rng.chance(50) {
            steps.push(Step::Fire(when));
        } else {
            steps.push(Step::Feed(when, rng.range(-3, 9)));
        }
    }
    Case {
        timers,
        host,
        steps,
    }
}

fn texts(step: &[(Rec, i64)]) -> Vec<String> {
    step.iter()
        .map(|(r, t)| format!("{}@{}", r.canon(), t - T0))
        .collect()
}

/// `None` when the run is the documented one: each step the same records
/// at the same times, the timers' before the feed's own, and the skipped
/// periods counted.
fn differs(case: &Case) -> Option<String> {
    let (want, skipped) = oracle(case);
    let got = match run(case) {
        Ok(g) => g,
        Err(e) => return Some(format!("the run failed: {e}")),
    };
    let mut out = String::new();
    for (i, (w, g)) in want.iter().zip(&got.steps).enumerate() {
        let (mut ws, mut gs) = (texts(w), texts(g));
        // The timers' records come first; among them the order is not
        // documented.
        let first_s = |s: &[String]| s.iter().position(|x| x.starts_with("S {"));
        let in_order = first_s(&gs).is_none_or(|p| p + 1 == gs.len());
        ws.sort();
        gs.sort();
        if ws != gs || !in_order {
            let when = case.steps.get(i).map_or_else(
                || "at the end of the input".to_string(),
                |s| format!("at step {} ({s:?})", i + 1),
            );
            let _ = writeln!(
                out,
                "{when}:\n  documented: {:?}\n  engine:     {:?}",
                texts(w),
                texts(g)
            );
        }
    }
    if got.skipped != skipped {
        let _ = writeln!(
            out,
            "timer_periods_skipped: documented {skipped}, engine {}",
            got.skipped
        );
    }
    (!out.is_empty()).then_some(out)
}

/// The timers against the rules of the module comment, on the event clock
/// and on the host's.
#[test]
fn timers_fire_as_documented() {
    let total = crate::cases();
    let first = crate::first_seed(50);
    let mut wrong = Vec::new();
    let (mut fired, mut skipping) = (0u64, 0u64);
    for seed in first..first + total {
        let case = gen(&mut Rng::new(seed));
        let (want, skipped) = oracle(&case);
        if want
            .iter()
            .flatten()
            .any(|(r, _)| r.stream.starts_with('T'))
        {
            fired += 1;
        }
        if skipped > 0 {
            skipping += 1;
        }
        if let Some(why) = differs(&case) {
            if wrong.len() < 4 {
                wrong.push(format!("--- seed {seed} ---\n{}{why}", case.describe()));
            }
        }
    }
    println!("{total} cases from seed {first}: {fired} where a timer fires, {skipping} with skipped periods");
    assert!(
        fired * 2 >= total,
        "the generator has drifted: {fired} of {total} fire"
    );
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A timer program fed in batches, restored after each event, or moved in
/// time, gives what it gives fed one by one: `feed_batch` fires "just
/// before the event" as `feed` does, "a snapshot keeps the timers' clock and
/// each one's next deadline", and the first event starts the schedules.
#[test]
fn timers_keep_their_schedule_across_batches_restores_and_shifts() {
    use crate::engine::Feeding;
    use crate::model::{canon_bag, Ev};
    // A restore loads the program again after each event: a fifth of the
    // cases keeps the default run short.
    let total = (crate::cases() / 5).max(10);
    let first = crate::first_seed(51);
    let mut wrong = Vec::new();
    for seed in first..first + total {
        let mut case = gen(&mut Rng::new(seed));
        case.host = false;
        for t in &mut case.timers {
            t.at = false;
        }
        let events: Vec<Ev> = case
            .steps
            .iter()
            .map(|s| {
                let (t, x) = match *s {
                    Step::Feed(t, x) => (t, x),
                    Step::Fire(t) => (t, 0),
                };
                let mut fields = BTreeMap::new();
                fields.insert("x".to_string(), Val::Int(x));
                Ev {
                    ty: "A".to_string(),
                    ts: t,
                    fields,
                }
            })
            .collect();
        let vpl = case.vpl();
        let run = |events: &[Ev], feeding| engine::run_with(&vpl, events, feeding, true);
        let Ok(one) = run(&events, Feeding::OneByOne) else {
            wrong.push(format!("--- seed {seed}: the run failed\n{vpl}"));
            continue;
        };
        let mut problems = Vec::new();
        for size in [2, 3, events.len().max(1)] {
            match run(&events, Feeding::Batches(size)) {
                Ok(b) if canon_bag(&b.trace) == canon_bag(&one.trace) => {}
                Ok(b) => problems.push(format!(
                    "in batches of {size}:\n  one by one: {:?}\n  batched:    {:?}",
                    canon_bag(&one.trace),
                    canon_bag(&b.trace)
                )),
                Err(e) => problems.push(format!("in batches of {size}: {e}")),
            }
        }
        match run(&events, Feeding::RestoreEachEvent) {
            Ok(r) if canon_trace(&r.trace) == canon_trace(&one.trace) && r.times == one.times => {}
            Ok(r) => problems.push(format!(
                "restored after each event:\n  straight: {:?} at {:?}\n  restored: {:?} at {:?}",
                canon_trace(&one.trace),
                one.times,
                canon_trace(&r.trace),
                r.times
            )),
            Err(e) => problems.push(format!("restored after each event: {e}")),
        }
        let by = 3 * 86_400_000 + 7_654_321;
        let moved: Vec<Ev> = events
            .iter()
            .map(|e| Ev {
                ts: e.ts + by,
                ..e.clone()
            })
            .collect();
        match run(&moved, Feeding::OneByOne) {
            Ok(m) => {
                let shifted: Vec<Vec<i64>> = one
                    .times
                    .iter()
                    .map(|t| t.iter().map(|t| t + by).collect())
                    .collect();
                if canon_trace(&m.trace) != canon_trace(&one.trace) || m.times != shifted {
                    problems.push(format!(
                        "moved {by} ms later:\n  as given: {:?} at {:?}\n  moved:    {:?} at {:?}",
                        canon_trace(&one.trace),
                        one.times,
                        canon_trace(&m.trace),
                        m.times
                    ));
                }
            }
            Err(e) => problems.push(format!("moved: {e}")),
        }
        if !problems.is_empty() && wrong.len() < 4 {
            wrong.push(format!(
                "--- seed {seed} ---\n{vpl}{}{}",
                crate::differential::evt_text(&events),
                problems.join("\n")
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A program fed one event stamped now, then left alone.
fn quiet(vpl: &str, grace: Option<u64>) -> (Program, i64, Instant) {
    let mut program = Program::compile(vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
    program.set_idle_grace(grace.map(Duration::from_secs));
    let now = Utc::now().timestamp_millis();
    let out = program
        .feed_json("A", format!("{{\"ts\":{now},\"id\":1}}").as_bytes())
        .unwrap();
    assert!(out.is_empty(), "{out:?}");
    (program, now, Instant::now())
}

fn times(emits: &[Emit]) -> Vec<i64> {
    emits
        .iter()
        .map(|e| e.event.timestamp.timestamp_millis())
        .collect()
}

/// `set_idle_grace`: a window of a type that has sent nothing for the grace
/// closes "about a grace after its window ends", and not before.
#[test]
fn a_quiet_type_closes_its_window_about_a_grace_after_its_end() {
    let vpl = "stream S = A\n    .window(5s)\n    .aggregate(n: count())\n    .emit(n: n)\n";
    let (mut program, _, base) = quiet(vpl, Some(60));
    // Quiet for less than the grace: event time has not moved.
    assert!(program
        .tick_at(base + Duration::from_secs(30))
        .unwrap()
        .is_empty());
    // Past the grace by 3 s: event time is about 3 s on, short of the end.
    assert!(program
        .tick_at(base + Duration::from_secs(63))
        .unwrap()
        .is_empty());
    // Past it by 7 s: the window has ended.
    let out = program.tick_at(base + Duration::from_secs(67)).unwrap();
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(out[0].to_json()["n"], serde_json::json!(1));
}

/// `None`, the default: "judges the program in event time alone".
#[test]
fn without_a_grace_only_events_move_time() {
    let vpl = "stream S = A\n    .window(5s)\n    .aggregate(n: count())\n    .emit(n: n)\n";
    let (mut program, _, base) = quiet(vpl, None);
    assert!(program
        .tick_at(base + Duration::from_hours(1))
        .unwrap()
        .is_empty());
    assert_eq!(program.end_of_input().unwrap().len(), 1);
}

/// `set_idle_grace`: "A type not read yet that can cancel an absence is
/// quiet from the first event the program read: where it never comes, the
/// absence is raised about a grace after its deadline." operators.md: "The
/// alert is dated at the deadline".
#[test]
fn an_absence_whose_canceller_never_came_is_raised_about_a_grace_after_its_deadline() {
    let vpl = "pattern P = A as a -> NOT B within 10s\n\nstream S = P\n    .emit(id: a.id)\n";
    let (mut program, ts, base) = quiet(vpl, Some(60));
    assert!(program
        .tick_at(base + Duration::from_secs(65))
        .unwrap()
        .is_empty());
    let out = program.tick_at(base + Duration::from_secs(75)).unwrap();
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(out[0].to_json()["id"], serde_json::json!(1));
    assert_eq!(times(&out), vec![ts + 10_000]);
}
