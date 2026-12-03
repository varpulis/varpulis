//! The engine under test, driven through `varpulis_engine::Program` the way
//! a host drives it.

use std::collections::BTreeMap;

use varpulis_engine::{Emit, Program};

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

fn record(emit: &Emit) -> (Rec, i64) {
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
    Program::check(vpl).map_err(|e| e.to_string())?;
    Program::compile(vpl).map_err(|e| e.to_string())
}

/// Run `vpl` over `events`. `Err` is a load or run error: not silent.
pub fn run(vpl: &str, events: &[Ev], feeding: Feeding) -> Result<Outcome, String> {
    let mut program = compile(vpl)?;
    let mut trace = Vec::new();
    let mut times = Vec::new();
    let mut losses = 0;
    let mut push = |emits: Vec<Emit>| {
        let (recs, at): (Vec<Rec>, Vec<i64>) = emits.iter().map(record).unzip();
        trace.push(recs);
        times.push(at);
    };
    match feeding {
        Feeding::OneByOne | Feeding::RestoreEachEvent => {
            for ev in events {
                let emits = program
                    .feed_json(&ev.ty, ev.json().as_bytes())
                    .map_err(|e| e.to_string())?;
                push(emits);
                if feeding == Feeding::RestoreEachEvent {
                    let snapshot = program.snapshot().map_err(|e| e.to_string())?;
                    losses += total(&program);
                    program = compile(vpl)?;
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
    Ok(Outcome {
        trace,
        times,
        losses,
    })
}

/// Whether this build's tumbling time windows are fixed bins on the epoch
/// instead of opening with their first event. `varpulis-runtime`'s `arrow`
/// feature (in its defaults, so in any build of the whole workspace, CI's
/// included; `varpulis-engine` alone turns it off) swaps in a columnar
/// aggregator that bins that way. The harness asks, because the same test
/// binary must be green in both builds; `regressions` pins the difference.
pub fn windows_are_bins_on_the_epoch() -> bool {
    static ANSWER: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ANSWER.get_or_init(|| {
        let vpl =
            "stream S = A\n    .window(4500ms)\n    .aggregate(n: count())\n    .emit(n: n)\n";
        // 3 s then 5 s after a multiple of 4.5 s: one window by the
        // documentation, two bins on the epoch.
        let base = 4500 * 377_777_780_i64;
        let events: Vec<Ev> = [3000, 5000]
            .iter()
            .map(|offset| Ev {
                ty: "A".to_string(),
                ts: base + offset,
                fields: BTreeMap::new(),
            })
            .collect();
        run(vpl, &events, Feeding::OneByOne).is_ok_and(|o| !o.trace[1].is_empty())
    })
}
