//! The programs Vejas ships, through the metamorphic relations: fed in
//! batches, restored after each event, moved in time, among events of a
//! type they do not read, and out of order. They are what customers run.
//!
//! The programs are in `vejas/`, copied from the Vejas repository with the
//! commit they come from. `VARPULIS_SILENT_VPL_DIRS` (directories, `:`
//! between them) adds the `.vpl` files of a host that keeps its programs
//! elsewhere, for a local run.
//!
//! The events come from each program's `event` and `type` declarations: a
//! value of each declared field, drawn from the literals of the program (so
//! that its filters hold now and then) and a few others, most events of a
//! case sharing one value per field (so that a partition fills and a count
//! reaches its threshold).

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use crate::differential::{evt_text, reduce};
use crate::engine::{self, Feeding, Outcome};
use crate::metamorphic::{same_bag, same_steps, Rel};
use crate::model::{Ev, Val, T0};
use crate::rng::Rng;

#[derive(Clone, Debug)]
pub struct Shipped {
    pub name: String,
    pub vpl: String,
}

/// The programs: `vejas/*.vpl`, then those of `VARPULIS_SILENT_VPL_DIRS`.
pub fn programs() -> Vec<Shipped> {
    let mut dirs = vec![Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/silent_results/vejas")];
    if let Ok(extra) = std::env::var("VARPULIS_SILENT_VPL_DIRS") {
        dirs.extend(
            extra
                .split(':')
                .filter(|d| !d.is_empty())
                .map(PathBuf::from),
        );
    }
    let mut out = Vec::new();
    for dir in dirs {
        let mut files: Vec<PathBuf> = std::fs::read_dir(&dir)
            .map(|d| d.flatten().map(|e| e.path()).collect())
            .unwrap_or_default();
        files.retain(|p| p.extension().is_some_and(|e| e == "vpl"));
        files.sort();
        for file in files {
            out.push(Shipped {
                name: file.display().to_string(),
                vpl: std::fs::read_to_string(&file).unwrap(),
            });
        }
    }
    out
}

#[derive(Clone, Debug)]
enum Ty {
    Str,
    Int,
    Float,
    Bool,
    Record(String),
}

/// `event` and `type` declarations: name, then fields in order.
#[derive(Debug, Default)]
struct Decls {
    events: BTreeMap<String, Vec<(String, Ty)>>,
    types: BTreeMap<String, Vec<(String, Ty)>>,
}

fn decls(vpl: &str) -> Decls {
    let mut out = Decls::default();
    let mut current: Option<(bool, String)> = None;
    for line in vpl.lines() {
        let head = line
            .strip_prefix("event ")
            .map(|r| (true, r))
            .or_else(|| line.strip_prefix("type ").map(|r| (false, r)));
        if let Some((is_event, rest)) = head {
            let name = rest.trim().trim_end_matches(':').trim().to_string();
            if is_event {
                out.events.entry(name.clone()).or_default();
            } else {
                out.types.entry(name.clone()).or_default();
            }
            current = Some((is_event, name));
            continue;
        }
        if !line.starts_with(' ') && !line.trim().is_empty() {
            current = None;
            continue;
        }
        let Some((is_event, name)) = &current else {
            continue;
        };
        let Some((field, ty)) = line.trim().split_once(':') else {
            continue;
        };
        let ty = match ty.trim() {
            "str" => Ty::Str,
            "int" => Ty::Int,
            "float" => Ty::Float,
            "bool" => Ty::Bool,
            other => Ty::Record(other.to_string()),
        };
        let fields = if *is_event {
            out.events.get_mut(name)
        } else {
            out.types.get_mut(name)
        };
        if let Some(fields) = fields {
            fields.push((field.trim().to_string(), ty));
        }
    }
    out
}

/// The values a case draws from: the literals of the lines that test a
/// value (`where`, a comparison, a string test, `if`), and a few others,
/// numbers written as strings among them.
#[derive(Debug, Default)]
struct Pools {
    tested_strs: Vec<String>,
    tested_ints: Vec<i64>,
    strs: Vec<String>,
    ints: Vec<i64>,
    floats: Vec<f64>,
}

fn pools(vpl: &str) -> Pools {
    let mut p = Pools {
        strs: ["", "a", "b", "0", "12.5", "-3", "150.00"]
            .iter()
            .map(|s| (*s).to_string())
            .collect(),
        ints: vec![0, 1, 2, 3],
        floats: vec![0.5, -1.0, 150.0],
        ..Pools::default()
    };
    let tests = [
        "where",
        "==",
        "!=",
        "<",
        ">",
        "ends_with",
        "starts_with",
        "contains",
        "matches",
        "if ",
    ];
    for line in vpl.lines().filter(|l| !l.trim_start().starts_with('#')) {
        if !tests.iter().any(|t| line.contains(t)) {
            continue;
        }
        // String literals, in either quote.
        for quote in ['"', '\''] {
            let parts: Vec<&str> = line.split(quote).collect();
            for lit in parts.iter().skip(1).step_by(2) {
                if lit.is_empty() || lit.len() > 200 {
                    continue;
                }
                p.tested_strs.push((*lit).to_string());
                p.tested_strs.push(format!("x{lit}"));
                p.tested_strs.push(format!("{lit}x"));
            }
        }
        for word in line.split(|c: char| !(c.is_ascii_alphanumeric() || c == '.')) {
            if let Ok(i) = word.parse::<i64>() {
                p.tested_ints.push(i);
                p.tested_ints.push(i + 1);
            } else if word.contains('.') {
                if let Ok(f) = word.parse::<f64>() {
                    p.floats.push(f);
                }
            }
        }
    }
    p.tested_strs.sort();
    p.tested_strs.dedup();
    p.tested_ints.sort_unstable();
    p.tested_ints.dedup();
    p
}

/// A value that most events of a case share: a tested literal half the time.
fn hot(rng: &mut Rng, ty: &Ty, d: &Decls, p: &Pools) -> String {
    match ty {
        Ty::Str if !p.tested_strs.is_empty() && rng.chance(50) => {
            serde_json::Value::String(rng.pick(&p.tested_strs).clone()).to_string()
        }
        Ty::Int if !p.tested_ints.is_empty() && rng.chance(60) => {
            rng.pick(&p.tested_ints).to_string()
        }
        _ => value(rng, ty, d, p, 0),
    }
}

/// A value of `ty`, as JSON text.
fn value(rng: &mut Rng, ty: &Ty, d: &Decls, p: &Pools, depth: usize) -> String {
    match ty {
        Ty::Str => serde_json::Value::String(rng.pick(&p.strs).clone()).to_string(),
        Ty::Int => rng.pick(&p.ints).to_string(),
        Ty::Float => format!("{:?}", rng.pick(&p.floats)),
        Ty::Bool => rng.chance(50).to_string(),
        Ty::Record(name) => {
            let fields = d.types.get(name).cloned().unwrap_or_default();
            if depth > 3 || fields.is_empty() {
                return "null".to_string();
            }
            let items: Vec<String> = fields
                .iter()
                .map(|(f, t)| format!("\"{f}\":{}", value(rng, t, d, p, depth + 1)))
                .collect();
            format!("{{{}}}", items.join(","))
        }
    }
}

/// Events for `vpl`: its declared types, in time order.
fn events(rng: &mut Rng, d: &Decls, p: &Pools) -> Vec<Ev> {
    let types: Vec<&String> = d.events.keys().collect();
    if types.is_empty() {
        return Vec::new();
    }
    // One value per field name that most events share, whatever their type,
    // so that `host == smb.host` holds now and then.
    let mut shared: BTreeMap<String, String> = BTreeMap::new();
    for fields in d.events.values() {
        for (f, t) in fields {
            if !shared.contains_key(f) {
                let v = hot(rng, t, d, p);
                shared.insert(f.clone(), v);
            }
        }
    }
    let gaps: &[i64] = if rng.chance(50) {
        &[0, 500, 1000, 2000]
    } else {
        &[0, 1000, 2000, 5000, 20_000, 70_000, 200_000]
    };
    let mut ts = T0;
    let mut out = Vec::new();
    for i in 0..rng.range(8, 40) {
        if i > 0 {
            ts += *rng.pick(gaps);
        }
        let ty = (*rng.pick(&types)).clone();
        let mut fields = BTreeMap::new();
        for (f, t) in &d.events[&ty] {
            if rng.chance(4) {
                continue;
            }
            let v = if rng.chance(65) {
                shared[f].clone()
            } else {
                hot(rng, t, d, p)
            };
            fields.insert(f.clone(), Val::Other(v));
        }
        out.push(Ev { ty, ts, fields });
    }
    out
}

fn has_timer(vpl: &str) -> bool {
    vpl.contains("timer(")
}

fn run(vpl: &str, events: &[Ev], feeding: Feeding) -> Result<Outcome, Rel> {
    engine::run_with(vpl, events, feeding, has_timer(vpl)).map_err(Rel::Refused)
}

macro_rules! attempt {
    ($e:expr) => {
        match $e {
            Ok(v) => v,
            Err(rel) => return rel,
        }
    };
}

fn batching(vpl: &str, events: &[Ev], _: &mut Rng) -> Rel {
    let single = attempt!(run(vpl, events, Feeding::OneByOne));
    for size in [2, 3, events.len().max(1)] {
        let batched = attempt!(run(vpl, events, Feeding::Batches(size)));
        let rel = same_bag(
            &format!("fed one by one, then in batches of {size}:"),
            ("one by one", &single),
            ("batched", &batched),
        );
        if !matches!(rel, Rel::Same) {
            return rel;
        }
    }
    Rel::Same
}

fn restore(vpl: &str, events: &[Ev], _: &mut Rng) -> Rel {
    let straight = attempt!(run(vpl, events, Feeding::OneByOne));
    let restored = attempt!(run(vpl, events, Feeding::RestoreEachEvent));
    same_steps(
        "uninterrupted, then restored from a snapshot after every event:",
        ("uninterrupted", &straight),
        ("restored", &restored),
        0,
    )
}

fn shift(vpl: &str, events: &[Ev], _: &mut Rng) -> Rel {
    // A program that emits the time itself gives another value moved.
    if vpl.contains("timestamp") {
        return Rel::Skip("emits the time");
    }
    let by: i64 = 3 * 86_400_000 + 7_654_321;
    let moved: Vec<Ev> = events
        .iter()
        .map(|e| Ev {
            ts: e.ts + by,
            ..e.clone()
        })
        .collect();
    let base = attempt!(run(vpl, events, Feeding::OneByOne));
    let later = attempt!(run(vpl, &moved, Feeding::OneByOne));
    same_steps(
        &format!("as given, then with every timestamp {by} ms later:"),
        ("as given", &base),
        ("moved", &later),
        by,
    )
}

fn noise(vpl: &str, events: &[Ev], rng: &mut Rng) -> Rel {
    // Under the event clock, every event moves the timers' clock (the
    // engine's README): an event of another type is not neutral there.
    if has_timer(vpl) {
        return Rel::Skip("timers on the event clock");
    }
    let mut with = Vec::new();
    let mut is_noise = Vec::new();
    for ev in events {
        if rng.chance(40) {
            let mut extra = ev.clone();
            extra.ty = "Zzz".to_string();
            with.push(extra);
            is_noise.push(true);
        }
        with.push(ev.clone());
        is_noise.push(false);
    }
    let base = attempt!(run(vpl, events, Feeding::OneByOne));
    let mut noisy = attempt!(run(vpl, &with, Feeding::OneByOne));
    let (mut trace, mut times) = (Vec::new(), Vec::new());
    let (mut carry, mut carry_t) = (Vec::new(), Vec::new());
    for (i, (step, at)) in noisy.trace.drain(..).zip(noisy.times.drain(..)).enumerate() {
        carry.extend(step);
        carry_t.extend(at);
        if !is_noise.get(i).copied().unwrap_or(false) {
            trace.push(std::mem::take(&mut carry));
            times.push(std::mem::take(&mut carry_t));
        }
    }
    noisy.trace = trace;
    noisy.times = times;
    same_steps(
        &format!(
            "as given, then with events of a type the program does not read:\n{}",
            evt_text(&with)
        ),
        ("as given", &base),
        ("with noise", &noisy),
        0,
    )
}

/// Out of order by up to 30 s, against in time order. windows-aggregations.md:
/// a window "holds its events in time order, whatever order they come in",
/// and an event that comes too late "is dropped and counted in
/// `late_events`". A sequence takes its events "in the order they arrive",
/// so a program with one is left out.
fn disorder(vpl: &str, events: &[Ev], rng: &mut Rng) -> Rel {
    if vpl.contains("->") || has_timer(vpl) {
        return Rel::Skip("a sequence or a timer: arrival order is meant");
    }
    let mut keyed: Vec<(i64, usize, Ev)> = events
        .iter()
        .enumerate()
        .map(|(i, e)| (e.ts + rng.range(0, 30_000), i, e.clone()))
        .collect();
    keyed.sort_by_key(|(at, i, _)| (*at, *i));
    let shuffled: Vec<Ev> = keyed.into_iter().map(|(_, _, e)| e).collect();
    let base = attempt!(run(vpl, events, Feeding::OneByOne));
    let other = attempt!(run(vpl, &shuffled, Feeding::OneByOne));
    same_bag(
        &format!("in time order, then out of order:\n{}", evt_text(&shuffled)),
        ("in time order", &base),
        ("out of order", &other),
    )
}

type Relation = fn(&str, &[Ev], &mut Rng) -> Rel;

const RELATIONS: &[(&str, Relation)] = &[
    ("batches", batching),
    ("restore after each event", restore),
    ("time shift", shift),
    ("foreign events", noise),
    ("out of order", disorder),
];

/// Each program, each relation, `cases() / 50` cases (5 by default): the
/// restore relation loads the program again after every event, so a case
/// costs some forty loads in a debug build.
#[test]
fn the_programs_vejas_ships_hold_the_relations() {
    let per = (crate::cases() / 50).max(5);
    let first = crate::first_seed(60);
    let mut problems = Vec::new();
    let mut lines = Vec::new();
    for program in programs() {
        let d = decls(&program.vpl);
        let p = pools(&program.vpl);
        let short = program.name.rsplit('/').next().unwrap_or(&program.name);
        let mut fired = 0u64;
        for seed in first..first + per {
            let evs = events(&mut Rng::new(seed), &d, &p);
            if run(&program.vpl, &evs, Feeding::OneByOne)
                .is_ok_and(|o| o.trace.iter().any(|step| !step.is_empty()))
            {
                fired += 1;
            }
        }
        lines.push(format!("{short}: {fired} of {per} cases emit"));
        for (what, relation) in RELATIONS {
            let (mut same, mut skipped, mut counted) = (0u64, 0u64, 0u64);
            for seed in first..first + per {
                let mut rng = Rng::new(seed);
                let evs = events(&mut rng, &d, &p);
                let mut rel_rng = Rng::new(seed ^ 0x5eed);
                match relation(&program.vpl, &evs, &mut rel_rng) {
                    Rel::Same => same += 1,
                    Rel::Skip(_) => skipped += 1,
                    Rel::Counted => counted += 1,
                    Rel::Refused(e) => {
                        problems.push(format!("{}: {what}: refused: {e}", program.name));
                        break;
                    }
                    Rel::Differ(_) => {
                        let fails = |evs: &[Ev]| {
                            let mut r = Rng::new(seed ^ 0x5eed);
                            matches!(relation(&program.vpl, evs, &mut r), Rel::Differ(_))
                        };
                        let small = reduce(&evs, fails);
                        let mut r = Rng::new(seed ^ 0x5eed);
                        let why = match relation(&program.vpl, &small, &mut r) {
                            Rel::Differ(why) => why,
                            _ => String::new(),
                        };
                        let mut text = format!(
                            "--- {}: {what}, seed {seed} ---\n{}",
                            program.name,
                            evt_text(&small)
                        );
                        let _ = write!(text, "{why}");
                        problems.push(text);
                        break;
                    }
                }
            }
            lines.push(format!(
                "{short}: {what}: {same} same, {counted} differ with a loss counted, {skipped} skipped"
            ));
        }
    }
    println!("{}", lines.join("\n"));
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}
