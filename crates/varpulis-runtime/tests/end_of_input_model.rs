//! The end of the input against a model of what the docs say a bounded
//! input gives.
//!
//! The model: a window closes at its end, and the end of the input closes
//! the rest; a stream between gives what it reads, a `.process()` each of
//! the two types it emits. A wait completes, dated at its deadline, once
//! the latest event or result its pattern reads, or the latest event from
//! outside that feeds it, has passed that deadline; a result inside the
//! wait that it forbids cancels it. A closure takes every event of its type
//! inside the `within`; a sequence pairs with the first event after. Each
//! stream reads its inputs in time order, so the streams below a pattern
//! read its matches in time order with everything else they read.
//!
//! Generated programs (tumbling, sliding and session windows, keyed or
//! not, windows over windows, filters, projections and `.process()`
//! between, absences, closures and sequences, chains of patterns, a
//! `.watermark()` here and there) run over generated inputs that end
//! before the first window end and the first deadline, so that the end of
//! the input closes everything: on both engines, one event at a time and in
//! one batch, and restored after the input on each, they give what the
//! model gives, with nothing late.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use tokio::sync::mpsc;
use varpulis_runtime::codec::{deserialize, serialize, CheckpointFormat};
use varpulis_runtime::{Engine, Event};

const BASE: i64 = 1_600_010_000;
const SEC: i64 = 1_000_000_000;

fn at_ns(ns: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_nanos(BASE * SEC + ns)
}

fn ns_of(at: DateTime<Utc>) -> i64 {
    (at - at_ns(0)).num_nanoseconds().unwrap()
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        // xorshift64*
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn range(&mut self, lo: i64, hi: i64) -> i64 {
        lo + (self.next() % ((hi - lo + 1) as u64)) as i64
    }
    fn chance(&mut self, pct: u64) -> bool {
        self.next() % 100 < pct
    }
    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.range(0, items.len() as i64 - 1) as usize]
    }
}

const OUTSIDE: [&str; 3] = ["A", "B", "C"];
const GROUPS: [&str; 3] = ["k", "m", "z"];

#[derive(Clone, Copy, Debug, PartialEq)]
enum WindowKind {
    Tumbling,
    /// `.window(size, sliding: slide)`.
    Sliding(i64),
    /// `.window(session: size)`.
    Session,
}

#[derive(Clone, Debug)]
struct Window {
    name: String,
    over: String,
    size: i64,
    keyed: bool,
    held: Option<i64>,
    kind: WindowKind,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    Absence,
    Closure,
    /// `X as x -> Y where g == x.g as y within D`: the first `Y` after.
    Positive,
}

#[derive(Clone, Debug)]
struct Pattern {
    name: String,
    stream: String,
    kind: Kind,
    start: String,
    other: String,
    within: i64,
    held: Option<i64>,
    below: Option<(String, i64)>,
    /// `partition by g` on the pattern.
    partition: bool,
}

/// How a stream between a window and the patterns reads it.
#[derive(Clone, Copy, Debug, PartialEq)]
enum BetweenKind {
    /// `.where(n > 0)`, which every result passes.
    Filter,
    Projection,
    /// `.process()` of a function that emits each result as two types.
    Process,
}

/// A stream between a window `W<i>` and the patterns: `F<i>`, or `S<i>`
/// whose `.process()` emits `Fa<i>` and `Fb<i>`.
#[derive(Clone, Debug)]
struct Between {
    name: String,
    of: String,
    kind: BetweenKind,
}

impl Between {
    /// The types its results carry.
    fn gives(&self) -> Vec<String> {
        if self.kind == BetweenKind::Process {
            let i = &self.name[1..];
            vec![format!("Fa{i}"), format!("Fb{i}")]
        } else {
            vec![self.name.clone()]
        }
    }
}

#[derive(Clone, Debug)]
struct Program {
    windows: Vec<Window>,
    betweens: Vec<Between>,
    patterns: Vec<Pattern>,
}

impl Program {
    fn src(&self) -> String {
        let mut src = String::new();
        for ty in OUTSIDE {
            src.push_str(&format!(
                "event {ty}:\n    u: str\n    g: str\n    v: int\n\n"
            ));
        }
        for w in &self.windows {
            let held = w.held.map_or(String::new(), |h| {
                format!("\n    .watermark(out_of_order: {h}s)")
            });
            let key = if w.keyed {
                "\n    .partition_by(g)"
            } else {
                ""
            };
            let window = match w.kind {
                WindowKind::Tumbling => format!("{}s", w.size),
                WindowKind::Sliding(slide) => format!("{}s, sliding: {slide}s", w.size),
                WindowKind::Session => format!("session: {}s", w.size),
            };
            src.push_str(&format!(
                "stream {} = {}{held}{key}\n    .window({window})\n    .aggregate(g: last(g), n: count())\n    .emit(g: g, n: n)\n\n",
                w.name, w.over
            ));
        }
        for b in &self.betweens {
            if b.kind == BetweenKind::Process {
                let i = &b.name[1..];
                src.push_str(&format!(
                    "fn split{i}(g: str, n: int):\n    emit Fa{i}(g: g, n: n)\n    emit Fb{i}(g: g, n: n)\n\nstream {} = {}\n    .process(split{i}(g, n))\n\n",
                    b.name, b.of
                ));
            } else {
                let filter = if b.kind == BetweenKind::Filter {
                    "\n    .where(n > 0)"
                } else {
                    ""
                };
                src.push_str(&format!(
                    "stream {} = {}{filter}\n    .emit(g: g, n: n)\n\n",
                    b.name, b.of
                ));
            }
        }
        for p in &self.patterns {
            let held = p.held.map_or(String::new(), |h| {
                format!("\n    .watermark(out_of_order: {h}s)")
            });
            let part = if p.partition { " partition by g" } else { "" };
            match p.kind {
                Kind::Absence => src.push_str(&format!(
                    "pattern {} =\n    {} as x\n    -> NOT {} where g == x.g\n    within {}s{part}\n\nstream {} = {}{held}\n    .emit(g: x.g)\n\n",
                    p.name, p.start, p.other, p.within, p.stream, p.name
                )),
                Kind::Closure => src.push_str(&format!(
                    "pattern {} =\n    {} as x\n    -> all {} where g == x.g as y\n    within {}s{part}\n\nstream {} = {}{held}\n    .longest()\n    .emit(g: x.g, n: count(y))\n\n",
                    p.name, p.start, p.other, p.within, p.stream, p.name
                )),
                Kind::Positive => src.push_str(&format!(
                    "pattern {} =\n    {} as x\n    -> {} where g == x.g as y\n    within {}s{part}\n\nstream {} = {}{held}\n    .emit(g: x.g)\n\n",
                    p.name, p.start, p.other, p.within, p.stream, p.name
                )),
            }
            if let Some((below, size)) = &p.below {
                src.push_str(&format!(
                    "stream {below} = {}\n    .window({size}s)\n    .aggregate(n: count())\n    .emit(n: n)\n\n",
                    p.stream
                ));
            }
        }
        src
    }

    /// The types from outside that feed a stream reading `ty`.
    fn feeding(&self, ty: &str) -> Vec<String> {
        if OUTSIDE.contains(&ty) {
            return vec![ty.to_string()];
        }
        if let Some(w) = self.windows.iter().find(|w| w.name == ty) {
            return self.feeding(&w.over);
        }
        if let Some(b) = self
            .betweens
            .iter()
            .find(|b| b.gives().iter().any(|given| given == ty))
        {
            return self.feeding(&b.of);
        }
        if let Some(p) = self.patterns.iter().find(|p| p.stream == ty) {
            let mut all = self.feeding(&p.start);
            all.extend(self.feeding(&p.other));
            return all;
        }
        panic!("unknown type {ty}");
    }

    fn outputs(&self) -> Vec<String> {
        let mut types: Vec<String> = self.windows.iter().map(|w| w.name.clone()).collect();
        types.extend(self.betweens.iter().flat_map(Between::gives));
        for p in &self.patterns {
            types.push(p.stream.clone());
            if let Some((below, _)) = &p.below {
                types.push(below.clone());
            }
        }
        types
    }
}

/// One item: an event or a result.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Item {
    at: i64,
    ty: String,
    g: Option<String>,
    n: Option<i64>,
}

impl Item {
    fn shown(&self) -> String {
        let mut fields = Vec::new();
        if let Some(g) = &self.g {
            fields.push(format!("g=\"{g}\""));
        }
        if let Some(n) = self.n {
            fields.push(format!("n={n}"));
        }
        format!("{}@{}ns {}", self.ty, self.at, fields.join(" "))
    }
}

fn shown_event(e: &Event) -> String {
    let mut fields: Vec<String> = e
        .data
        .iter()
        .filter(|(k, _)| matches!(k.as_ref(), "g" | "n"))
        .map(|(k, v)| format!("{k}={v}"))
        .collect();
    fields.sort();
    format!(
        "{}@{}ns {}",
        e.event_type,
        ns_of(e.timestamp),
        fields.join(" ")
    )
}

/// Tumbling windows of `size` over `items` (in time order), keyed by `g`
/// or not, each closing at its end; the end of the input closes the rest.
fn tumbling(name: &str, items: &[Item], size: i64, keyed: bool, with_g: bool) -> Vec<Item> {
    let mut open: BTreeMap<String, (i64, Option<String>, i64)> = BTreeMap::new();
    let mut out = Vec::new();
    for item in items {
        let key = if keyed {
            item.g.clone().unwrap_or_default()
        } else {
            String::new()
        };
        if let Some((start, g, n)) = open.get(&key).cloned() {
            if item.at >= start + size {
                out.push(Item {
                    at: start + size - 1,
                    ty: name.to_string(),
                    g: if with_g { g } else { None },
                    n: Some(n),
                });
                open.insert(key, (item.at, item.g.clone(), 1));
            } else {
                open.insert(key, (start, item.g.clone(), n + 1));
            }
        } else {
            open.insert(key, (item.at, item.g.clone(), 1));
        }
    }
    for (_, (start, g, n)) in open {
        out.push(Item {
            at: start + size - 1,
            ty: name.to_string(),
            g: if with_g { g } else { None },
            n: Some(n),
        });
    }
    out.sort();
    out
}

/// The open windows of a key, by start: each its last event's group, and how
/// many events it holds.
type Windows = BTreeMap<i64, (Option<String>, i64)>;

/// Sliding windows of `size` every `slide` over `items` (in time order),
/// keyed by `g` or not: a series starts at the first event, and again at an
/// event past the end of every window of the series that holds an event.
fn sliding(name: &str, items: &[Item], size: i64, slide: i64, keyed: bool) -> Vec<Item> {
    // Per key: series start, windows (start -> (g, n)).
    let mut state: BTreeMap<String, (i64, Windows)> = BTreeMap::new();
    let mut out = Vec::new();
    let flush = |windows: &mut Windows, out: &mut Vec<Item>| {
        for (start, (g, n)) in std::mem::take(windows) {
            out.push(Item {
                at: start + size - 1,
                ty: name.to_string(),
                g,
                n: Some(n),
            });
        }
    };
    for item in items {
        let key = if keyed {
            item.g.clone().unwrap_or_default()
        } else {
            String::new()
        };
        let entry = state.entry(key).or_insert((item.at, BTreeMap::new()));
        let latest_end = entry.1.keys().next_back().map(|s| s + size);
        if latest_end.is_some_and(|end| item.at >= end) {
            flush(&mut entry.1, &mut out);
            entry.0 = item.at;
        } else if entry.1.is_empty() {
            entry.0 = item.at;
        }
        let s0 = entry.0;
        let last_k = (item.at - s0) / slide;
        for k in 0..=last_k {
            let start = s0 + k * slide;
            if item.at < start + size {
                let w = entry.1.entry(start).or_insert((None, 0));
                w.0 = item.g.clone();
                w.1 += 1;
            }
        }
    }
    for (_, (_, mut windows)) in state {
        flush(&mut windows, &mut out);
    }
    out.sort();
    out
}

/// Session windows of `gap` over `items` (in time order), keyed or not:
/// each result at its last event plus the gap.
fn sessions(name: &str, items: &[Item], gap: i64, keyed: bool) -> Vec<Item> {
    let mut open: BTreeMap<String, (i64, Option<String>, i64)> = BTreeMap::new();
    let mut out = Vec::new();
    for item in items {
        let key = if keyed {
            item.g.clone().unwrap_or_default()
        } else {
            String::new()
        };
        if let Some((last, g, n)) = open.get(&key).cloned() {
            if item.at - last > gap {
                out.push(Item {
                    at: last + gap,
                    ty: name.to_string(),
                    g,
                    n: Some(n),
                });
                open.insert(key, (item.at, item.g.clone(), 1));
            } else {
                open.insert(key, (item.at, item.g.clone(), n + 1));
            }
        } else {
            open.insert(key, (item.at, item.g.clone(), 1));
        }
    }
    for (_, (last, g, n)) in open {
        out.push(Item {
            at: last + gap,
            ty: name.to_string(),
            g,
            n: Some(n),
        });
    }
    out.sort();
    out
}

/// What the model gives: every stream's items; `None` when the case has
/// ties the model leaves to the engine.
fn model(program: &Program, input: &[Item]) -> Option<BTreeMap<String, Vec<Item>>> {
    let mut by_type: BTreeMap<String, Vec<Item>> = BTreeMap::new();
    for item in input {
        by_type
            .entry(item.ty.clone())
            .or_default()
            .push(item.clone());
    }
    let latest_of = |ty: &str| input.iter().filter(|e| e.ty == ty).map(|e| e.at).max();
    for w in &program.windows {
        let items = by_type.get(&w.over).cloned().unwrap_or_default();
        let results = match w.kind {
            WindowKind::Tumbling => tumbling(&w.name, &items, w.size * SEC, w.keyed, true),
            WindowKind::Sliding(slide) => {
                sliding(&w.name, &items, w.size * SEC, slide * SEC, w.keyed)
            }
            WindowKind::Session => sessions(&w.name, &items, w.size * SEC, w.keyed),
        };
        by_type.insert(w.name.clone(), results);
    }
    for b in &program.betweens {
        let read = by_type.get(&b.of).cloned().unwrap_or_default();
        for ty in b.gives() {
            let items = read
                .iter()
                .map(|i| Item {
                    ty: ty.clone(),
                    ..i.clone()
                })
                .collect();
            by_type.insert(ty, items);
        }
    }
    for p in &program.patterns {
        let starts = by_type.get(&p.start).cloned().unwrap_or_default();
        let others = by_type.get(&p.other).cloned().unwrap_or_default();
        let mut read: Vec<i64> = if p.start == p.other {
            starts.iter().map(|i| i.at).collect()
        } else {
            starts.iter().chain(others.iter()).map(|i| i.at).collect()
        };
        read.sort_unstable();
        // Ties among what the pattern reads leave the order to arrival.
        if read.windows(2).any(|w| w[0] == w[1]) {
            return None;
        }
        let mut feeding = program.feeding(&p.start);
        feeding.extend(program.feeding(&p.other));
        let release = feeding
            .iter()
            .filter_map(|ty| latest_of(ty))
            .chain(read.iter().copied())
            .max();
        let within = p.within * SEC;
        let mut matches = Vec::new();
        for x in &starts {
            let deadline = x.at + within;
            // A deadline at an item's time leaves the order to the engine.
            if read.contains(&deadline) {
                return None;
            }
            let inside: Vec<&Item> = others
                .iter()
                .filter(|y| {
                    y.g == x.g
                        && y.at >= x.at
                        && y.at <= deadline
                        && !(p.start == p.other && y.at == x.at)
                })
                .collect();
            if inside.iter().any(|y| y.at == x.at) {
                return None;
            }
            let passed = release.is_some_and(|r| deadline < r);
            match p.kind {
                Kind::Absence => {
                    if inside.is_empty() && passed {
                        matches.push(Item {
                            at: deadline,
                            ty: p.stream.clone(),
                            g: x.g.clone(),
                            n: None,
                        });
                    }
                }
                Kind::Closure => {
                    if !inside.is_empty() && passed {
                        matches.push(Item {
                            at: deadline,
                            ty: p.stream.clone(),
                            g: x.g.clone(),
                            n: Some(inside.len() as i64),
                        });
                    }
                }
                Kind::Positive => {
                    if let Some(first) = inside.iter().filter(|y| y.at > x.at).min_by_key(|y| y.at)
                    {
                        matches.push(Item {
                            at: first.at,
                            ty: p.stream.clone(),
                            g: x.g.clone(),
                            n: None,
                        });
                    }
                }
            }
        }
        matches.sort();
        if let Some((below, size)) = &p.below {
            let results = tumbling(below, &matches, size * SEC, false, false);
            by_type.insert(below.clone(), results);
        }
        by_type.insert(p.stream.clone(), matches);
    }
    Some(by_type)
}

fn load(engine: &mut Engine, src: &str) {
    let program = varpulis_parser::parse(src).unwrap_or_else(|e| panic!("{e:?}\n{src}"));
    engine
        .load(&program)
        .unwrap_or_else(|e| panic!("{e}\n{src}"));
}

fn drain(rx: &mut mpsc::Receiver<Event>, out: &mut Vec<Event>) {
    while let Ok(e) = rx.try_recv() {
        out.push(e);
    }
}

fn event_of(item: &Item, i: usize) -> Event {
    Event::new(item.ty.as_str())
        .with_timestamp(at_ns(item.at))
        .with_field("u", format!("u{i}").as_str())
        .with_field("g", item.g.as_deref().unwrap())
        .with_field("v", 1i64)
}

#[derive(Clone, Copy, Debug)]
enum Path {
    SyncOne,
    SyncBatch,
    AsyncOne,
    AsyncBatch,
    RestoreSync,
    RestoreAsync,
}

const PATHS: [Path; 6] = [
    Path::SyncOne,
    Path::SyncBatch,
    Path::AsyncOne,
    Path::AsyncBatch,
    Path::RestoreSync,
    Path::RestoreAsync,
];

/// Everything the path gives (during the input and at its end), and how
/// many it dropped as late.
async fn run(src: &str, input: &[Event], path: Path) -> (Vec<Event>, u64) {
    match path {
        Path::SyncOne | Path::SyncBatch => {
            let mut engine = Engine::new_sync();
            load(&mut engine, src);
            let mut out = Vec::new();
            if matches!(path, Path::SyncOne) {
                for e in input {
                    out.extend(engine.process_batch_sync_collect(vec![e.clone()]).unwrap());
                }
            } else {
                out.extend(engine.process_batch_sync_collect(input.to_vec()).unwrap());
            }
            engine.flush_end_of_input_sync().unwrap();
            out.extend(engine.take_collected_outputs());
            (out, engine.loss_counters().late_events)
        }
        Path::AsyncOne | Path::AsyncBatch => {
            let (tx, mut rx) = mpsc::channel(1 << 16);
            let mut engine = Engine::new(tx);
            load(&mut engine, src);
            let mut out = Vec::new();
            if matches!(path, Path::AsyncOne) {
                for e in input {
                    engine.process(e.clone()).await.unwrap();
                    drain(&mut rx, &mut out);
                }
            } else {
                engine.process_batch(input.to_vec()).await.unwrap();
                drain(&mut rx, &mut out);
            }
            engine.flush_end_of_input().await.unwrap();
            drain(&mut rx, &mut out);
            (out, engine.loss_counters().late_events)
        }
        Path::RestoreSync | Path::RestoreAsync => {
            let mut engine = Engine::new_sync();
            load(&mut engine, src);
            let mut out = Vec::new();
            for e in input {
                out.extend(engine.process_batch_sync_collect(vec![e.clone()]).unwrap());
            }
            let bytes = serialize(&engine.create_checkpoint(), CheckpointFormat::Json).unwrap();
            let late = engine.loss_counters().late_events;
            if matches!(path, Path::RestoreSync) {
                let mut engine = Engine::new_sync();
                load(&mut engine, src);
                engine
                    .restore_checkpoint(&deserialize(&bytes).unwrap())
                    .unwrap();
                engine.flush_end_of_input_sync().unwrap();
                out.extend(engine.take_collected_outputs());
                (out, late + engine.loss_counters().late_events)
            } else {
                let (tx, mut rx) = mpsc::channel(1 << 16);
                let mut engine = Engine::new(tx);
                load(&mut engine, src);
                engine
                    .restore_checkpoint(&deserialize(&bytes).unwrap())
                    .unwrap();
                engine.flush_end_of_input().await.unwrap();
                drain(&mut rx, &mut out);
                (out, late + engine.loss_counters().late_events)
            }
        }
    }
}

struct Options {
    betweens: bool,
    closures: bool,
    chains: bool,
    held: bool,
    /// Every event before the first window end and the first deadline:
    /// nothing closes during the input, everything at its end.
    short_span: bool,
    positive: bool,
    partition: bool,
    more_windows: bool,
    /// The first pattern forbids `F0`, a stream between `W0` and it; the
    /// second starts on its matches and forbids or takes `W0` itself.
    shape: bool,
    /// A pattern that starts on a result forbids or takes a result too:
    /// one that forbids an event from outside reads it, during the input,
    /// before the result it would cancel (on the clock as well).
    derived_needs_derived: bool,
    /// Windows over the results of earlier windows.
    window_over_window: bool,
    /// `.process()` between a window and the patterns.
    process: bool,
}

fn generate(rng: &mut Rng, opts: &Options) -> (Program, Vec<Item>) {
    let mut windows = Vec::new();
    for i in 0..rng.range(0, 3) {
        let over = if opts.window_over_window && i > 0 && rng.chance(40) {
            format!("W{}", rng.range(0, i - 1))
        } else {
            rng.pick(&OUTSIDE).to_string()
        };
        windows.push(Window {
            name: format!("W{i}"),
            over,
            size: rng.range(5, 30),
            keyed: rng.chance(50),
            held: (opts.held && rng.chance(30)).then(|| rng.range(1, 20)),
            kind: WindowKind::Tumbling,
        });
        if opts.more_windows {
            let w = windows.last_mut().unwrap();
            w.kind = match rng.range(0, 2) {
                0 => WindowKind::Tumbling,
                1 => WindowKind::Sliding(rng.range(1, w.size)),
                _ => WindowKind::Session,
            };
            if w.kind == WindowKind::Session {
                w.size = rng.range(2, 15);
            }
        }
    }
    let mut betweens = Vec::new();
    if opts.betweens {
        for w in &windows {
            if rng.chance(50) {
                let i = &w.name[1..];
                let (name, kind) = if opts.process && rng.chance(35) {
                    (format!("S{i}"), BetweenKind::Process)
                } else if rng.chance(50) {
                    (format!("F{i}"), BetweenKind::Filter)
                } else {
                    (format!("F{i}"), BetweenKind::Projection)
                };
                betweens.push(Between {
                    name,
                    of: w.name.clone(),
                    kind,
                });
            }
        }
    }
    let mut patterns: Vec<Pattern> = Vec::new();
    for j in 0..rng.range(1, 4) {
        let mut readable: Vec<String> = OUTSIDE.iter().map(|s| s.to_string()).collect();
        readable.extend(windows.iter().map(|w| w.name.clone()));
        readable.extend(betweens.iter().flat_map(Between::gives));
        if opts.chains {
            readable.extend(patterns.iter().map(|p| p.stream.clone()));
        }
        let picked = rng.pick(&readable).clone();
        let start = match patterns.last() {
            Some(last) if opts.chains && rng.chance(50) => last.stream.clone(),
            _ => picked,
        };
        let derived: Vec<String> = readable
            .iter()
            .filter(|t| !OUTSIDE.contains(&t.as_str()))
            .cloned()
            .collect();
        let other = if opts.derived_needs_derived
            && !OUTSIDE.contains(&start.as_str())
            && !derived.is_empty()
        {
            rng.pick(&derived).clone()
        } else {
            rng.pick(&readable).clone()
        };
        let kind = if opts.closures && rng.chance(30) {
            Kind::Closure
        } else if opts.positive && rng.chance(25) {
            Kind::Positive
        } else {
            Kind::Absence
        };
        let below = rng.chance(35).then(|| (format!("R{j}"), rng.range(2, 20)));
        patterns.push(Pattern {
            name: format!("P{j}"),
            stream: format!("Q{j}"),
            kind,
            start,
            other,
            within: rng.range(3, 30),
            held: (opts.held && rng.chance(30)).then(|| rng.range(1, 20)),
            below,
            partition: opts.partition && rng.chance(40),
        });
    }
    if opts.shape {
        if windows.is_empty() {
            windows.push(Window {
                name: "W0".to_string(),
                over: rng.pick(&OUTSIDE).to_string(),
                size: rng.range(5, 30),
                keyed: rng.chance(50),
                held: (opts.held && rng.chance(30)).then(|| rng.range(1, 20)),
                kind: WindowKind::Tumbling,
            });
        }
        if !betweens.iter().any(|b| b.name == "F0") {
            let kind = if rng.chance(50) {
                BetweenKind::Filter
            } else {
                BetweenKind::Projection
            };
            betweens.retain(|b| b.of != "W0");
            betweens.insert(
                0,
                Between {
                    name: "F0".to_string(),
                    of: "W0".to_string(),
                    kind,
                },
            );
        }
        while patterns.len() < 2 {
            let j = patterns.len();
            patterns.push(Pattern {
                name: format!("P{j}"),
                stream: format!("Q{j}"),
                kind: Kind::Absence,
                start: "A".to_string(),
                other: "A".to_string(),
                within: rng.range(3, 30),
                held: None,
                below: None,
                partition: false,
            });
        }
        let starts = ["A", "B", "C", "W0", "F0"];
        patterns[0].start = rng.pick(&starts).to_string();
        patterns[0].other = "F0".to_string();
        patterns[0].kind = Kind::Absence;
        patterns[1].start = "Q0".to_string();
        patterns[1].other = "W0".to_string();
    }
    // Events in time order, a millisecond offset in 1..=997, never at the
    // same time.
    let span = windows
        .iter()
        .map(|w| w.size)
        .chain(patterns.iter().map(|p| p.within))
        .min()
        .unwrap_or(3)
        * SEC;
    let mut input = Vec::new();
    let mut at: i64 = 0;
    for _ in 0..rng.range(3, 26) {
        if opts.short_span {
            at = rng.range(1, span / 1_000_000 - 1) * 1_000_000;
            if at % SEC > 997_000_000 || at % SEC == 0 {
                continue;
            }
        } else {
            at += rng.range(0, 12) * SEC + rng.range(1, 997) * 1_000_000;
            at = at / SEC * SEC + (at % SEC).clamp(1_000_000, 997_000_000);
        }
        input.push(Item {
            at,
            ty: rng.pick(&OUTSIDE).to_string(),
            g: Some(rng.pick(&GROUPS).to_string()),
            n: None,
        });
    }
    input.sort();
    input.dedup_by_key(|i| i.at);
    (
        Program {
            windows,
            betweens,
            patterns,
        },
        input,
    )
}

/// Run `count` generated programs from `seed`: how many the model left out
/// for ties, how many matches it dates past the last event, and the
/// failures, each with its program, input, path and the difference.
async fn campaign(
    seed: u64,
    count: usize,
    opts: &Options,
    verbose: usize,
) -> (usize, usize, Vec<String>) {
    let mut rng = Rng(seed | 1);
    let mut ran = 0;
    let mut skipped = 0;
    let mut failures = Vec::new();
    let mut matches_at_end = 0;
    while ran < count {
        let (program, input) = generate(&mut rng, opts);
        let Some(wanted) = model(&program, &input) else {
            skipped += 1;
            continue;
        };
        ran += 1;
        let src = program.src();
        let events: Vec<Event> = input
            .iter()
            .enumerate()
            .map(|(i, item)| event_of(item, i))
            .collect();
        let outputs = program.outputs();
        let mut want: Vec<String> = outputs
            .iter()
            .flat_map(|ty| wanted.get(ty).cloned().unwrap_or_default())
            .map(|i| i.shown())
            .collect();
        want.sort();
        let last_input = input.last().map_or(0, |i| i.at);
        matches_at_end += program
            .patterns
            .iter()
            .flat_map(|p| wanted.get(&p.stream).cloned().unwrap_or_default())
            .filter(|m| m.at > last_input)
            .count();
        for path in PATHS {
            let (out, late) = run(&src, &events, path).await;
            let mut got: Vec<String> = out
                .iter()
                .filter(|e| outputs.iter().any(|t| *t == *e.event_type))
                .map(shown_event)
                .collect();
            got.sort();
            if got != want || late != 0 {
                let missing: Vec<&String> = want.iter().filter(|w| !got.contains(w)).collect();
                let extra: Vec<&String> = got.iter().filter(|g| !want.contains(g)).collect();
                let shown_input: Vec<String> = input.iter().map(|i| i.shown()).collect();
                let report = format!(
                    "--- case {ran} path {path:?} late={late}\nmissing: {missing:#?}\nextra: {extra:#?}\n{src}\ninput: {shown_input:#?}\n"
                );
                if failures.len() < verbose {
                    eprintln!("{report}");
                }
                failures.push(report);
                break;
            }
        }
    }
    eprintln!(
        "ran {ran}, skipped {skipped} for ties, {} failing, {matches_at_end} matches dated past the last event",
        failures.len()
    );
    (skipped, matches_at_end, failures)
}

/// The options every campaign starts from: windows of every kind, keyed or
/// not, absences and sequences, `partition by`, a `.watermark()` here and
/// there, every event before the first window end and the first deadline.
fn options() -> Options {
    Options {
        betweens: false,
        closures: false,
        chains: false,
        held: true,
        short_span: true,
        positive: true,
        partition: true,
        more_windows: true,
        shape: false,
        derived_needs_derived: true,
        window_over_window: false,
        process: false,
    }
}

/// `count` cases of `opts` from `seed` give what the model gives, and at
/// least `past` of their matches come past the last event.
async fn holds(seed: u64, count: usize, opts: &Options, past: usize) {
    let (_, matches_past, failures) = campaign(seed, count, opts, 3).await;
    assert!(failures.is_empty(), "{} of {count} failing", failures.len());
    assert!(
        matches_past >= past,
        "{matches_past} matches past the input"
    );
}

#[tokio::test]
async fn absences_and_sequences_over_events_and_windows() {
    holds(0x5EED_0001, 300, &options(), 150).await;
}

#[tokio::test]
async fn chains_of_patterns_and_closures() {
    let opts = Options {
        closures: true,
        chains: true,
        ..options()
    };
    holds(0x5EED_0002, 300, &opts, 40).await;
}

#[tokio::test]
async fn streams_windows_and_process_between() {
    let opts = Options {
        betweens: true,
        closures: true,
        chains: true,
        window_over_window: true,
        process: true,
        ..options()
    };
    holds(0x5EED_0003, 300, &opts, 40).await;
}

/// The first pattern forbids a stream between a window and it; the second
/// starts on its matches and forbids or takes the window's results.
#[tokio::test]
async fn a_pattern_below_reads_the_window_a_pattern_above_reads_through_a_stream_between() {
    let opts = Options {
        betweens: true,
        closures: true,
        chains: true,
        shape: true,
        ..options()
    };
    holds(0x5EED_0004, 300, &opts, 250).await;
}
