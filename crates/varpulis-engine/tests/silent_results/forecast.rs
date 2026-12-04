//! `.forecast()`, on what the docs fix about it: its output is a
//! probability no page gives, but its bounds, its warmup and its
//! independence from how the events are fed are stated.
//!
//! syntax.md, "Forecast Parameters" and "Forecast Built-in Variables":
//! - `confidence`: "Minimum probability threshold to emit forecast", so no
//!   forecast below it;
//! - `warmup`: "Min events before forecasting starts"; under `mode:
//!   "fast"` the adaptive warmup is off;
//! - `forecast_probability`, `forecast_confidence`, `forecast_lower` and
//!   `forecast_upper` are from 0.0 to 1.0; `forecast_context_depth` is "PST
//!   context depth used for prediction", at most `max_depth`;
//!   `forecast_time` is a time to completion.
//!
//! `Program::snapshot`: forecasts are not in a snapshot and "start empty
//! after a restore", so a program restored after each event never ends its
//! warmup. Fed in batches or moved in time, a program gives what it gives
//! fed event by event (the relations of `metamorphic`).
//!
//! Which events count toward the warmup is not said: the cases count only
//! the events of the pattern's types, and check the warmup on cases with no
//! other event.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use crate::differential::evt_text;
use crate::engine::{self, Feeding, Outcome};
use crate::model::{canon_bag, canon_trace, Ev, Val, T0};
use crate::rng::Rng;

#[derive(Clone, Debug)]
struct Case {
    confidence: f64,
    warmup: i64,
    max_depth: i64,
    within: i64,
    noise: bool,
    events: Vec<Ev>,
}

impl Case {
    fn vpl(&self) -> String {
        format!(
            "stream F = A as a\n    -> B as b\n    -> C as c\n    .within({}ms)\n    \
             .forecast(mode: \"fast\", confidence: {:?}, warmup: {}, max_depth: {})\n    \
             .emit(p: forecast_probability, s: forecast_confidence, t: forecast_time, \
             d: forecast_context_depth, lo: forecast_lower, hi: forecast_upper)\n",
            self.within, self.confidence, self.warmup, self.max_depth
        )
    }
}

fn gen(rng: &mut Rng) -> Case {
    let noise = rng.chance(30);
    let mut ts = T0;
    let mut events = Vec::new();
    // Runs of A, B, C with a slip now and then, so that the forecaster has
    // something to learn.
    for i in 0..rng.range(20, 160) {
        if i > 0 {
            ts += *rng.pick(&[0, 500, 1000, 1000, 2000]);
        }
        let ty = if noise && rng.chance(15) {
            "Z"
        } else if rng.chance(80) {
            ["A", "B", "C"][i as usize % 3]
        } else {
            *rng.pick(&["A", "B", "C"])
        };
        let mut fields = BTreeMap::new();
        fields.insert("x".to_string(), Val::Int(rng.range(0, 5)));
        events.push(Ev {
            ty: ty.to_string(),
            ts,
            fields,
        });
    }
    Case {
        confidence: *rng.pick(&[0.0, 0.3, 0.5, 0.8]),
        warmup: *rng.pick(&[0, 2, 5, 20, 50]),
        max_depth: *rng.pick(&[0, 1, 3, 5]),
        within: *rng.pick(&[3500, 10_500, 60_500]),
        noise,
        events,
    }
}

fn num(fields: &BTreeMap<String, Val>, name: &str) -> Option<f64> {
    fields.get(name).and_then(Val::num)
}

/// The bounds and the warmup, on a run fed event by event.
fn bounds(case: &Case, run: &Outcome) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = 0;
    for (i, step) in run.trace.iter().enumerate() {
        if case.events.get(i).is_some_and(|e| e.ty != "Z") {
            seen += 1;
        }
        for rec in step {
            let Some(p) = num(&rec.fields, "p") else {
                continue;
            };
            let mut bad = Vec::new();
            if !(case.confidence..=1.0).contains(&p) {
                bad.push(format!(
                    "forecast_probability {p} outside [{}, 1]",
                    case.confidence
                ));
            }
            for name in ["s", "lo", "hi"] {
                if let Some(v) = num(&rec.fields, name) {
                    if !(0.0..=1.0).contains(&v) {
                        bad.push(format!("{name} {v} outside [0, 1]"));
                    }
                }
            }
            if let (Some(lo), Some(hi)) = (num(&rec.fields, "lo"), num(&rec.fields, "hi")) {
                if lo > hi {
                    bad.push(format!("forecast_lower {lo} above forecast_upper {hi}"));
                }
            }
            if let Some(d) = num(&rec.fields, "d") {
                if d < 0.0 || d > case.max_depth as f64 {
                    bad.push(format!(
                        "forecast_context_depth {d} outside [0, {}]",
                        case.max_depth
                    ));
                }
            }
            if num(&rec.fields, "t").is_some_and(|t| t < 0.0) {
                bad.push("a negative forecast_time".to_string());
            }
            if !case.noise && seen < case.warmup {
                bad.push(format!(
                    "a forecast after {seen} events, warmup {}",
                    case.warmup
                ));
            }
            if !bad.is_empty() {
                out.push(format!(
                    "at event {}: {}: {}",
                    i + 1,
                    rec.canon(),
                    bad.join("; ")
                ));
            }
        }
    }
    out
}

fn forecasts(run: &Outcome) -> usize {
    run.trace
        .iter()
        .flatten()
        .filter(|r| r.fields.contains_key("p"))
        .count()
}

fn problems(case: &Case) -> Vec<String> {
    let vpl = case.vpl();
    let run = |events: &[Ev], feeding| engine::run(&vpl, events, feeding);
    let one = match run(&case.events, Feeding::OneByOne) {
        Ok(o) => o,
        Err(e) => return vec![format!("the run failed: {e}")],
    };
    let mut out = bounds(case, &one);
    for size in [2, 7, case.events.len().max(1)] {
        match run(&case.events, Feeding::Batches(size)) {
            Ok(b) if canon_bag(&b.trace) == canon_bag(&one.trace) => {}
            Ok(_) => out.push(format!("in batches of {size}, other forecasts")),
            Err(e) => out.push(format!("in batches of {size}: {e}")),
        }
    }
    let by = 3 * 86_400_000 + 7_654_321;
    let moved: Vec<Ev> = case
        .events
        .iter()
        .map(|e| Ev {
            ts: e.ts + by,
            ..e.clone()
        })
        .collect();
    match run(&moved, Feeding::OneByOne) {
        Ok(m) if canon_trace(&m.trace) == canon_trace(&one.trace) => {}
        Ok(_) => out.push(format!("moved {by} ms later, other forecasts")),
        Err(e) => out.push(format!("moved: {e}")),
    }
    if case.warmup >= 2 {
        // A restore loads the program again: thirty events tell as much as
        // all of them.
        let head = &case.events[..case.events.len().min(30)];
        match run(head, Feeding::RestoreEachEvent) {
            Ok(r) if forecasts(&r) == 0 => {}
            Ok(r) => out.push(format!(
                "restored after each event, {} forecasts, though a restore empties the forecaster",
                forecasts(&r)
            )),
            Err(e) => out.push(format!("restored: {e}")),
        }
    }
    out
}

#[test]
fn forecasts_keep_their_bounds_warmup_and_feeding() {
    // A forecast case runs the program six times over up to 160 events.
    let total = (crate::cases() / 10).max(10);
    let first = crate::first_seed(80);
    let (mut with, mut all) = (0u64, 0usize);
    let mut wrong = Vec::new();
    for seed in first..first + total {
        let case = gen(&mut Rng::new(seed));
        if let Ok(one) = engine::run(&case.vpl(), &case.events, Feeding::OneByOne) {
            let n = forecasts(&one);
            all += n;
            if n > 0 {
                with += 1;
            }
        }
        let found = problems(&case);
        if !found.is_empty() && wrong.len() < 3 {
            let mut text = format!("--- seed {seed} ---\n{}", case.vpl());
            let shown: Vec<Ev> = case.events.iter().take(12).cloned().collect();
            let _ = writeln!(
                text,
                "{}(first 12 of {} events)",
                evt_text(&shown),
                case.events.len()
            );
            for p in found.iter().take(6) {
                let _ = writeln!(text, "  {p}");
            }
            wrong.push(text);
        }
    }
    println!("{total} cases from seed {first}: {with} with a forecast, {all} forecasts in all");
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    assert!(
        with * 3 >= total,
        "the generator has drifted: {with} of {total} forecast"
    );
}
