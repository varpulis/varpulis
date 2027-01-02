//! The engine under test, driven through `varpulis_engine::Program` the way
//! a host drives it.

use std::collections::BTreeMap;

use varpulis_engine::{CompileOptions, Emit, Program, TimerClock};

use crate::model::{Ev, Rec, Trace, Val};

/// What one run gave.
#[derive(Debug, Clone)]
pub struct Outcome {
    /// The emits of each feed, then of the end of the input.
    pub trace: Trace,
    /// The event time of each emit, in the same shape, epoch milliseconds.
    pub times: Vec<Vec<i64>>,
    /// `Program::losses()` at the end, every counter added up: zero when the
    /// engine says it let go of nothing.
    pub losses: u64,
    /// Those of them that say an event came behind the last of a sequence.
    pub out_of_order: u64,
}

/// How the events reach the program.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Feeding {
    /// `feed` per event.
    OneByOne,
    /// `feed_batch` of this many events at a time.
    Batches(usize),
    /// `feed` per event, and after each one a snapshot restored into a
    /// program compiled afresh, which takes over.
    RestoreEachEvent,
    /// The same, after two of the events alone, by their place.
    RestoreAfter([usize; 2]),
}

fn val(json: &serde_json::Value) -> Val {
    match json {
        serde_json::Value::Null => Val::Null,
        serde_json::Value::Bool(b) => Val::Bool(*b),
        serde_json::Value::Number(n) => n
            .as_i64()
            .map(Val::Int)
            .or_else(|| n.as_f64().map(Val::Float))
            .unwrap_or_else(|| Val::Other(n.to_string())),
        serde_json::Value::String(s) => Val::Str(s.clone()),
        other => Val::Other(other.to_string()),
    }
}

pub fn record(emit: &Emit) -> (Rec, i64) {
    let mut fields = BTreeMap::new();
    if let serde_json::Value::Object(map) = emit.to_json() {
        for (k, v) in &map {
            if k != "event_type" && k != "timestamp" {
                fields.insert(k.clone(), val(v));
            }
        }
    }
    (
        Rec {
            stream: emit.stream.clone(),
            fields,
        },
        emit.event.timestamp.timestamp_millis(),
    )
}

/// Every loss counter added up, read from the counters' `Debug` text so
/// that a counter added later is counted without a change here.
pub fn total(program: &Program) -> u64 {
    format!("{:?}", program.losses())
        .split(|c: char| !c.is_ascii_digit())
        .filter_map(|n| n.parse::<u64>().ok())
        .sum()
}

/// Load `vpl` as a host does. `Err` is a load error: the engine said no.
pub fn compile(vpl: &str) -> Result<Program, String> {
    compile_on(vpl, false)
}

/// [`compile`], with `timer()` sources on the events' clock when
/// `event_clock` (as `varpulis simulate` runs them).
pub fn compile_on(vpl: &str, event_clock: bool) -> Result<Program, String> {
    if event_clock {
        let options = CompileOptions::new().timer_clock(TimerClock::EventTime);
        Program::check_with(vpl, &options).map_err(|e| e.to_string())?;
        return Program::compile_with(vpl, &options).map_err(|e| e.to_string());
    }
    Program::check(vpl).map_err(|e| e.to_string())?;
    Program::compile(vpl).map_err(|e| e.to_string())
}

/// Run `vpl` over `events`. `Err` is a load or run error: not silent.
pub fn run(vpl: &str, events: &[Ev], feeding: Feeding) -> Result<Outcome, String> {
    run_with(vpl, events, feeding, false)
}

/// [`run`], with timers on the events' clock when `event_clock`.
pub fn run_with(
    vpl: &str,
    events: &[Ev],
    feeding: Feeding,
    event_clock: bool,
) -> Result<Outcome, String> {
    run_on(vpl, events, feeding, event_clock, None)
}

/// As [`run`], with at most `max_runs` open runs for a key.
pub fn run_at_most(
    vpl: &str,
    events: &[Ev],
    feeding: Feeding,
    max_runs: Option<usize>,
) -> Result<Outcome, String> {
    run_on(vpl, events, feeding, false, max_runs)
}

fn run_on(
    vpl: &str,
    events: &[Ev],
    feeding: Feeding,
    event_clock: bool,
    max_runs: Option<usize>,
) -> Result<Outcome, String> {
    let compiled = || {
        let mut program = compile_on(vpl, event_clock)?;
        if let Some(max_runs) = max_runs {
            program.set_max_runs(max_runs);
        }
        Ok::<_, String>(program)
    };
    let mut program = compiled()?;
    let mut trace = Vec::new();
    let mut times = Vec::new();
    let (mut losses, mut out_of_order) = (0, 0);
    let mut push = |emits: Vec<Emit>| {
        let (recs, at): (Vec<Rec>, Vec<i64>) = emits.iter().map(record).unzip();
        trace.push(recs);
        times.push(at);
    };
    match feeding {
        Feeding::OneByOne | Feeding::RestoreEachEvent | Feeding::RestoreAfter(_) => {
            for (i, ev) in events.iter().enumerate() {
                let emits = program
                    .feed_json(&ev.ty, ev.json().as_bytes())
                    .map_err(|e| e.to_string())?;
                push(emits);
                let restarts = match feeding {
                    Feeding::RestoreAfter(places) => places.contains(&i),
                    _ => feeding == Feeding::RestoreEachEvent,
                };
                if restarts {
                    let snapshot = program.snapshot().map_err(|e| e.to_string())?;
                    losses += total(&program);
                    out_of_order += program.losses().sequence_steps_out_of_order;
                    program = compiled()?;
                    program.restore(&snapshot).map_err(|e| e.to_string())?;
                }
            }
        }
        Feeding::Batches(size) => {
            for chunk in events.chunks(size.max(1)) {
                let batch = chunk
                    .iter()
                    .map(|ev| {
                        varpulis_engine::event_from_json(&ev.ty, ev.json().as_bytes())
                            .map_err(|e| e.to_string())
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                push(program.feed_batch(batch).map_err(|e| e.to_string())?);
            }
        }
    }
    push(program.end_of_input().map_err(|e| e.to_string())?);
    losses += total(&program);
    out_of_order += program.losses().sequence_steps_out_of_order;
    Ok(Outcome {
        trace,
        times,
        losses,
        out_of_order,
    })
}
