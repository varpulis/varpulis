//! What a trend costs changes nothing it gives.
//!
//! An event leaves alone the runs of a trend's other groups
//! ([`crate::fingerprint`]), and at the pattern's first step a base moves
//! without opening a run (`SaseEngine::move_base`). Each generated case, a
//! pattern with a trend, the engine's options and a stream of events, runs
//! through two engines: this one, and the same with every run reading every
//! event and every base that moves opening a run (`SaseEngine::make_plain`).
//! After each event the two gave the same matches in the same order, hold
//! the same runs in the same order, and count the same; and they made the
//! evaluator the same calls in the same order, so they spend the same of
//! the event's budget and lose the same parts to it.
//!
//! `VARPULIS_TREND_DIFFERENTIAL_CASES` sets the number of cases, and
//! `VARPULIS_TREND_DIFFERENTIAL_SEED` the first seed.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use rustc_hash::FxHashMap;
use varpulis_core::ast::{BinOp, Expr};
use varpulis_core::{Event, Value};

use crate::ahead::When;
use crate::clock::set_now;
use crate::{
    BackpressureStrategy, CompareOp, EmissionMode, ExprEvaluator, Fingerprint, MatchResult,
    MetricsSummary, Predicate, Run, SaseEngine, SasePattern, SelectionStrategy, SharedEvent,
    StackEntry, Timestamp,
};

/// xorshift64*: deterministic, no dependency.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        // Distinct, never zero, for small seeds.
        Self(seed.wrapping_add(1).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: usize) -> usize {
        ((self.next() >> 16) % n as u64) as usize
    }

    /// True `percent` times in a hundred.
    fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }

    fn pick<'a, T: ?Sized>(&mut self, of: &[&'a T]) -> &'a T {
        of[self.below(of.len())]
    }
}

// ---------------------------------------------------------------------------
// The patterns
// ---------------------------------------------------------------------------

fn cref(field: &str, op: CompareOp, alias: &str, ref_field: &str) -> Predicate {
    Predicate::CompareRef {
        field: field.into(),
        op,
        ref_alias: alias.into(),
        ref_field: ref_field.into(),
    }
}

fn ident(name: &str) -> Expr {
    Expr::Ident(name.into())
}

fn member(of: Expr, name: &str) -> Expr {
    Expr::Member {
        expr: Box::new(of),
        member: name.into(),
    }
}

fn binary(left: Expr, op: BinOp, right: Expr) -> Expr {
    Expr::Binary {
        op,
        left: Box::new(left),
        right: Box::new(right),
    }
}

fn expr(of: Expr) -> Predicate {
    Predicate::Expr(Box::new(of))
}

fn both(left: Predicate, right: Predicate) -> Predicate {
    Predicate::And(Box::new(left), Box::new(right))
}

/// `field == 1`, compared by the engine or by the evaluator.
fn alone(rng: &mut Rng, field: &str) -> Predicate {
    if rng.chance(50) {
        Predicate::Compare {
            field: field.into(),
            op: CompareOp::Eq,
            value: Value::Int(1),
        }
    } else {
        expr(binary(ident(field), BinOp::Eq, Expr::Int(1)))
    }
}

/// `field == alias.field`, a key: compared by the engine, or, written the
/// other way round, by the evaluator.
fn key(rng: &mut Rng, field: &str, alias: &str) -> Predicate {
    if rng.chance(85) {
        cref(field, CompareOp::Eq, alias, field)
    } else {
        expr(binary(member(ident(alias), field), BinOp::Eq, ident(field)))
    }
}

/// A part of a condition that reads `bound`, the aliases bound by then.
fn part(rng: &mut Rng, bound: &[&str], deep: bool) -> Predicate {
    if bound.is_empty() {
        return alone(rng, "ok");
    }
    let alias = rng.pick(bound);
    match rng.below(if deep { 14 } else { 12 }) {
        0..=2 => key(rng, "g", alias),
        3 => key(rng, "h", alias),
        // A key inside a map.
        4 => expr(binary(
            member(ident("meta"), "k"),
            BinOp::Eq,
            member(member(ident(alias), "meta"), "k"),
        )),
        // Equalities that are no key.
        5 => cref("g", CompareOp::Eq, alias, "h"),
        6 => expr(binary(
            ident("g"),
            BinOp::Eq,
            binary(member(ident(alias), "g"), BinOp::Add, Expr::Int(0)),
        )),
        7 => cref("v", CompareOp::Ge, alias, "w"),
        8 => cref("g", CompareOp::NotEq, alias, "h"),
        9 => alone(rng, "ok"),
        10 => expr(binary(
            binary(ident("v"), BinOp::Add, Expr::Int(1)),
            BinOp::Gt,
            member(ident(alias), "w"),
        )),
        // A field of this name makes no group.
        11 => cref("timestamp", CompareOp::Eq, alias, "timestamp"),
        12 => Predicate::Or(
            Box::new(part(rng, bound, false)),
            Box::new(part(rng, bound, false)),
        ),
        _ => Predicate::Not(Box::new(part(rng, bound, false))),
    }
}

/// `parts` joined by `and`, in a random order, nested either way; after the
/// answer of a stream the step names, one time in eight.
fn joined(rng: &mut Rng, mut parts: Vec<Predicate>) -> Predicate {
    let mut whole = parts.swap_remove(rng.below(parts.len()));
    while !parts.is_empty() {
        let next = parts.swap_remove(rng.below(parts.len()));
        whole = if rng.chance(50) {
            both(whole, next)
        } else {
            both(next, whole)
        };
    }
    if rng.chance(12) {
        whole = both(Predicate::LetThrough(rng.below(2)), whole);
    }
    whole
}

/// The condition of the trend `own` after the steps that bind `bound`: a
/// comparison with its own last point, and other parts.
fn trend_condition(rng: &mut Rng, bound: &[&str], own: &str) -> Predicate {
    let mut parts = vec![match rng.below(5) {
        0 => cref("v", CompareOp::Ge, own, "v"),
        1 => cref("v", CompareOp::Lt, own, "v"),
        2 => expr(binary(ident("v"), BinOp::Gt, member(ident(own), "v"))),
        _ => cref("v", CompareOp::Gt, own, "v"),
    }];
    let mut names = bound.to_vec();
    names.push(own);
    if rng.chance(80) {
        let alias = rng.pick(&names);
        parts.push(key(rng, "g", alias));
    }
    for _ in 0..rng.below(3) {
        parts.push(part(rng, &names, true));
    }
    joined(rng, parts)
}

/// The condition of another step, after the steps that bind `bound`.
fn condition(rng: &mut Rng, bound: &[&str]) -> Option<Predicate> {
    let parts = match rng.below(10) {
        0..=4 => return None,
        5..=7 => vec![part(rng, bound, true)],
        _ => vec![part(rng, bound, true), part(rng, bound, true)],
    };
    Some(joined(rng, parts))
}

/// The event types of the steps, few so that steps share them.
const TYPES: [&str; 5] = ["T", "S", "U", "N", "W"];

struct Pattern {
    /// The type of the trend's events: more than its share of the steps.
    trend: &'static str,
    bound: Vec<&'static str>,
}

impl Pattern {
    fn a_type(&self, rng: &mut Rng) -> &'static str {
        if rng.chance(35) {
            self.trend
        } else {
            TYPES[rng.below(TYPES.len())]
        }
    }

    fn step(&mut self, rng: &mut Rng, alias: &'static str) -> SasePattern {
        let step = SasePattern::Event {
            event_type: self.a_type(rng).into(),
            predicate: condition(rng, &self.bound),
            alias: Some(alias.into()),
        };
        self.bound.push(alias);
        step
    }

    fn not(&self, rng: &mut Rng) -> SasePattern {
        SasePattern::Not(Box::new(SasePattern::Event {
            event_type: self.a_type(rng).into(),
            predicate: condition(rng, &self.bound),
            alias: None,
        }))
    }

    /// One absence, or two.
    fn absences(&self, rng: &mut Rng) -> Vec<SasePattern> {
        let count = 1 + usize::from(rng.chance(30));
        (0..count).map(|_| self.not(rng)).collect()
    }

    fn trend(&mut self, rng: &mut Rng, alias: &'static str) -> SasePattern {
        let trend = SasePattern::KleenePlus(Box::new(SasePattern::Event {
            event_type: self.trend.into(),
            predicate: Some(trend_condition(rng, &self.bound, alias)),
            alias: Some(alias.into()),
        }));
        self.bound.push(alias);
        trend
    }

    fn or(left: SasePattern, right: SasePattern) -> SasePattern {
        SasePattern::Or(Box::new(left), Box::new(right))
    }

    fn and(left: SasePattern, right: SasePattern) -> SasePattern {
        SasePattern::And(Box::new(left), Box::new(right))
    }

    /// The steps before the trend.
    fn before(&mut self, rng: &mut Rng) -> Vec<SasePattern> {
        match rng.below(18) {
            // One anchor.
            0..=5 => vec![self.step(rng, "s")],
            // Absences between the anchor and the trend.
            6 | 7 => [vec![self.step(rng, "s")], self.absences(rng)].concat(),
            // An `or` of single steps.
            8 | 9 => {
                let (s, r) = (self.step(rng, "s"), self.step(rng, "r"));
                vec![Self::or(s, r)]
            }
            10 => {
                let (s, r) = (self.step(rng, "s"), self.step(rng, "r"));
                [vec![Self::or(s, r)], self.absences(rng)].concat()
            }
            // A step before the anchor, one step or an `or`, and absences between them.
            at @ (11 | 12) => {
                let mut steps = vec![self.step(rng, "a")];
                if rng.chance(50) {
                    steps.extend(self.absences(rng));
                }
                let s = self.step(rng, "s");
                steps.push(match at {
                    11 => s,
                    _ => Self::or(s, self.step(rng, "r")),
                });
                steps
            }
            // Anchors of several events.
            13 => {
                let (s, r) = (self.step(rng, "s"), self.step(rng, "r"));
                vec![Self::and(s, r)]
            }
            14 => {
                let s = self.step(rng, "s");
                let sequence = SasePattern::Seq(vec![self.step(rng, "a"), self.step(rng, "r")]);
                vec![Self::or(s, sequence)]
            }
            // A closure that is no trend.
            15 => {
                let s = self.step(rng, "s");
                vec![s, SasePattern::KleenePlus(Box::new(self.step(rng, "b")))]
            }
            // The same before the anchor, where there may be none of it.
            16 => {
                let b = SasePattern::KleeneStar(Box::new(self.step(rng, "b")));
                vec![b, self.step(rng, "s")]
            }
            // The trend starts the pattern.
            _ => Vec::new(),
        }
    }

    /// The steps after the trend.
    fn after(&mut self, rng: &mut Rng) -> Vec<SasePattern> {
        match rng.below(14) {
            0..=3 => Vec::new(),
            4..=7 => vec![self.step(rng, "u")],
            8 => vec![self.not(rng)],
            9 => vec![self.not(rng), self.step(rng, "u")],
            10 => {
                let (u, w) = (self.step(rng, "u"), self.step(rng, "w"));
                vec![Self::and(u, w)]
            }
            11 => {
                let (u, w) = (self.step(rng, "u"), self.step(rng, "w"));
                vec![Self::or(u, w)]
            }
            12 => {
                let u = self.step(rng, "u");
                let sequence = SasePattern::Seq(vec![self.step(rng, "w"), self.step(rng, "x")]);
                vec![Self::or(u, sequence)]
            }
            // Another trend, of the same type or not.
            _ => {
                let first = self.trend;
                self.trend = self.a_type(rng);
                let second = self.trend(rng, "t2");
                self.trend = first;
                vec![second]
            }
        }
    }
}

fn pattern(rng: &mut Rng) -> SasePattern {
    let mut pattern = Pattern {
        trend: "T",
        bound: Vec::new(),
    };
    let mut steps = pattern.before(rng);
    let trend = pattern.trend(rng, "t");
    if rng.chance(8) {
        // The trend, or a sequence, after the anchor.
        let sequence = SasePattern::Seq(vec![pattern.step(rng, "y"), pattern.step(rng, "z")]);
        steps.push(Pattern::or(trend, sequence));
    } else {
        steps.push(trend);
        steps.extend(pattern.after(rng));
    }
    if rng.chance(12) {
        // All of it, or another trend after its own anchor.
        let mut other = Pattern {
            trend: pattern.a_type(rng),
            bound: Vec::new(),
        };
        let other = vec![other.step(rng, "c"), other.trend(rng, "d")];
        steps = vec![Pattern::or(
            SasePattern::Seq(steps),
            SasePattern::Seq(other),
        )];
    }
    let whole = SasePattern::Seq(steps);
    if rng.chance(65) {
        SasePattern::Within(
            Box::new(whole),
            Duration::from_secs(rng.below(20) as u64 + 3),
        )
    } else {
        whole
    }
}

// ---------------------------------------------------------------------------
// The events
// ---------------------------------------------------------------------------

/// The values a case's keys take, mostly the first ones: numbers of both
/// kinds, equal or that differ past what a float holds, strings, and the
/// values an equality has no hash for.
fn keys(rng: &mut Rng) -> Vec<Value> {
    let all = [
        Value::Int(1),
        Value::Float(1.0),
        Value::Int(2),
        Value::str("a"),
        Value::str("1"),
        Value::Int(1 << 53),
        Value::Int((1 << 53) + 1),
        Value::Float((1_u64 << 53) as f64),
        Value::Int(0),
        Value::Float(-0.0),
        Value::Float(f64::NAN),
        Value::Bool(true),
        Value::Null,
        Value::array(vec![Value::Int(1)]),
        Value::Timestamp(1),
        Value::Duration(1),
    ];
    let mut keys = vec![Value::Int(1), Value::Int(2)];
    for _ in 0..rng.below(5) {
        keys.push(all[rng.below(all.len())].clone());
    }
    keys
}

fn time(ms: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(1_700_000_000_000 + ms).expect("a time")
}

fn events(rng: &mut Rng, count: usize) -> Vec<Event> {
    let keys = keys(rng);
    let key = |rng: &mut Rng| keys[rng.below(keys.len())].clone();
    let gaps = rng.chance(50);
    let disorder = rng.chance(40);
    let mut clock = 0_i64;
    (0..count)
        .map(|id| {
            clock += rng.below(1500) as i64;
            let at = if disorder && rng.chance(20) {
                clock - rng.below(6000) as i64
            } else {
                clock
            };
            let ty = if rng.chance(55) {
                "T"
            } else if rng.chance(10) {
                "Other"
            } else {
                TYPES[rng.below(TYPES.len())]
            };
            let mut event = Event::new_at(ty, time(at)).with_field("id", id as i64);
            let there = |rng: &mut Rng| !gaps || rng.chance(92);
            if there(rng) {
                event = event.with_field("g", key(rng));
            }
            if there(rng) {
                event = event.with_field("h", key(rng));
            }
            if there(rng) {
                event = event.with_field("meta", {
                    let mut map = varpulis_core::value::FxIndexMap::default();
                    map.insert(Arc::from("k"), key(rng));
                    Value::map(map)
                });
            }
            if there(rng) {
                event = event.with_field("p", Value::Int(rng.below(3) as i64));
            }
            event = event.with_field("timestamp", i64::from(rng.chance(80)));
            let level = |rng: &mut Rng| match rng.below(if gaps { 30 } else { 26 }) {
                0..=24 => Value::Int(rng.below(6) as i64),
                25 => Value::Float(rng.below(12) as f64 / 2.0),
                26 => Value::Null,
                27 => Value::str("high"),
                _ => Value::Float(f64::NAN),
            };
            if there(rng) {
                event = event.with_field("v", level(rng));
            }
            if there(rng) {
                event = event.with_field("w", level(rng));
            }
            if there(rng) {
                event = event.with_field("ok", i64::from(rng.chance(80)));
            }
            if rng.chance(3) {
                event = event.with_field("@time_unreadable", true);
            }
            event
        })
        .collect()
}

// ---------------------------------------------------------------------------
// The evaluator
// ---------------------------------------------------------------------------

/// A call of the evaluator: how, what it read, on which event and with which
/// events held.
#[derive(Debug, PartialEq)]
struct Call {
    how: &'static str,
    expr: Expr,
    on: i64,
    held: BTreeMap<String, i64>,
}

/// Reads the expressions above as the runtime does, and writes down each
/// call: what it reads is what an event's budget is spent on.
#[derive(Default)]
struct Recorder {
    calls: Mutex<Vec<Call>>,
    /// What it answers the predicate index and the parts read once.
    indexable: bool,
    reads_only: bool,
}

impl Recorder {
    fn read(
        expr: &Expr,
        event: &Event,
        captured: &FxHashMap<String, SharedEvent>,
    ) -> Option<Value> {
        match expr {
            Expr::Int(i) => Some(Value::Int(*i)),
            Expr::Ident(name) => event.get(name).cloned(),
            Expr::Member { expr, member } => {
                if let Expr::Ident(alias) = expr.as_ref() {
                    if let Some(held) = captured.get(alias) {
                        return held.get(member).cloned();
                    }
                }
                match Self::read(expr, event, captured)? {
                    Value::Map(map) => map.get(member.as_str()).cloned(),
                    _ => None,
                }
            }
            Expr::Binary { op, left, right } => {
                let left = Self::read(left, event, captured)?;
                let right = Self::read(right, event, captured)?;
                let number = |v: &Value| match v {
                    Value::Int(i) => Some(*i as f64),
                    Value::Float(f) => Some(*f),
                    _ => None,
                };
                match op {
                    BinOp::Eq => Some(Value::Bool(left.vpl_eq(&right))),
                    BinOp::Gt => Some(Value::Bool(number(&left)? > number(&right)?)),
                    BinOp::Add => match (&left, &right) {
                        (Value::Int(a), Value::Int(b)) => a.checked_add(*b).map(Value::Int),
                        _ => Some(Value::Float(number(&left)? + number(&right)?)),
                    },
                    other => unreachable!("no generated condition has {other:?}"),
                }
            }
            other => unreachable!("no generated condition has {other:?}"),
        }
    }

    fn note(
        &self,
        how: &'static str,
        expr: &Expr,
        event: &Event,
        captured: &FxHashMap<String, SharedEvent>,
    ) {
        self.calls.lock().expect("the calls").push(Call {
            how,
            expr: expr.clone(),
            on: id(event),
            held: captured.iter().map(|(a, e)| (a.clone(), id(e))).collect(),
        });
    }

    fn take(&self) -> Vec<Call> {
        std::mem::take(&mut *self.calls.lock().expect("the calls"))
    }
}

impl ExprEvaluator for Recorder {
    fn eval(
        &self,
        expr: &Expr,
        event: &Event,
        captured: &FxHashMap<String, SharedEvent>,
    ) -> Option<Value> {
        self.note("eval", expr, event, captured);
        Self::read(expr, event, captured)
    }

    fn eval_uncounted(
        &self,
        expr: &Expr,
        event: &Event,
        captured: &FxHashMap<String, SharedEvent>,
    ) -> Option<Value> {
        self.note("uncounted", expr, event, captured);
        Self::read(expr, event, captured)
    }

    /// Stream 0 lets the events through whose `ok` is 1, stream 1 all.
    fn lets_through(&self, stream: usize, event: &Event) -> bool {
        self.note("stream", &ident("ok"), event, &FxHashMap::default());
        stream == 1 || Self::read(&ident("ok"), event, &FxHashMap::default()) == Some(Value::Int(1))
    }

    fn indexable_comparisons(&self) -> bool {
        self.indexable
    }

    fn reads_only_events(&self, _: &Expr) -> bool {
        self.reads_only
    }
}

// ---------------------------------------------------------------------------
// The engines, and what they hold
// ---------------------------------------------------------------------------

/// The options of a case.
#[derive(Debug, Clone)]
struct Options {
    strategy: SelectionStrategy,
    event_time: bool,
    lateness: Duration,
    partitioned: bool,
    index: Option<bool>,
    cap: Option<(usize, BackpressureStrategy)>,
    mode: Option<EmissionMode>,
    not: Option<(&'static str, Option<Predicate>)>,
    kleene: u32,
    indexable: bool,
    reads_only: bool,
    host_clock: bool,
}

impl Options {
    fn of(rng: &mut Rng) -> Self {
        Self {
            strategy: match rng.below(20) {
                0..=10 => SelectionStrategy::SkipTillAnyMatch,
                11..=17 => SelectionStrategy::SkipTillNextMatch,
                _ => SelectionStrategy::StrictContiguous,
            },
            event_time: rng.chance(70),
            lateness: Duration::from_millis([0, 0, 2000, 8000][rng.below(4)]),
            partitioned: rng.chance(35),
            index: [None, Some(true), Some(false)][rng.below(3)],
            cap: rng.chance(30).then(|| {
                let strategy = match rng.below(5) {
                    0 => BackpressureStrategy::Drop,
                    1 => BackpressureStrategy::Error,
                    2 => BackpressureStrategy::EvictOldest,
                    3 => BackpressureStrategy::EvictLeastProgress,
                    _ => BackpressureStrategy::Sample { rate: 0.5 },
                };
                (rng.below(6), strategy)
            }),
            mode: [
                None,
                None,
                Some(EmissionMode::Each),
                Some(EmissionMode::Longest),
                Some(EmissionMode::Subsets),
            ][rng.below(5)],
            not: rng.chance(12).then(|| {
                let ty = TYPES[rng.below(TYPES.len())];
                (ty, condition(rng, &["t"]))
            }),
            kleene: 2 + rng.below(4) as u32,
            indexable: rng.chance(50),
            reads_only: rng.chance(50),
            host_clock: rng.chance(15),
        }
    }

    fn engine(&self, pattern: &SasePattern) -> (SaseEngine, Arc<Recorder>) {
        let recorder = Arc::new(Recorder {
            calls: Mutex::default(),
            indexable: self.indexable,
            reads_only: self.reads_only,
        });
        let mut engine = SaseEngine::new(pattern.clone())
            .with_strategy(self.strategy)
            .with_max_kleene_events(self.kleene)
            .with_max_enumeration_results(40)
            .with_max_out_of_orderness(self.lateness);
        if !self.event_time {
            engine = engine.with_processing_time();
        }
        if self.partitioned {
            engine = engine.with_partition_by("p".into());
        }
        if let Some(index) = self.index {
            engine = engine.with_predicate_index(index);
        }
        if let Some((cap, strategy)) = &self.cap {
            engine = engine
                .with_max_runs(*cap)
                .with_backpressure(strategy.clone());
        }
        if let Some(mode) = self.mode {
            engine = engine.with_emission_mode(mode);
        }
        if let Some((ty, predicate)) = &self.not {
            engine.add_negation((*ty).into(), predicate.clone());
        }
        engine.set_evaluator(Arc::clone(&recorder) as Arc<dyn ExprEvaluator>);
        (engine, recorder)
    }
}

fn id(event: &Event) -> i64 {
    match event.get("id") {
        Some(Value::Int(id)) => *id,
        other => panic!("an event has its id, not {other:?}"),
    }
}

/// The events of a stack: each with its alias and when it was taken.
type Taken<'r> = Vec<(i64, Option<&'r str>, Timestamp)>;

fn taken(stack: &[StackEntry]) -> Taken<'_> {
    stack
        .iter()
        .map(|e| (id(&e.event), e.alias.as_deref(), e.timestamp))
        .collect()
}

fn held(captured: &FxHashMap<String, SharedEvent>) -> BTreeMap<&str, i64> {
    captured.iter().map(|(a, e)| (a.as_str(), id(e))).collect()
}

/// All a match says.
#[derive(Debug, PartialEq)]
struct Match<'m> {
    captured: BTreeMap<&'m str, i64>,
    stack: Taken<'m>,
    duration: Duration,
    truncated: (u32, u32, bool),
    completed_at: Option<DateTime<Utc>>,
}

fn matches(of: &[MatchResult]) -> Vec<Match<'_>> {
    of.iter()
        .map(|m| {
            let MatchResult {
                captured,
                stack,
                duration,
                kleene_truncated,
                unlisted,
                enumeration_truncated,
                completed_at,
            } = m;
            Match {
                captured: held(captured),
                stack: taken(stack),
                duration: *duration,
                truncated: (*kleene_truncated, *unlisted, *enumeration_truncated),
                completed_at: *completed_at,
            }
        })
        .collect()
}

/// An absence a run watches: the type it forbids, its deadline on the clock
/// and in event time, and the state it leads to.
type Absence<'r> = (&'r str, Option<Timestamp>, Option<DateTime<Utc>>, usize);

/// The branches of an `and`: those that are done, when their events were read, those
/// that wait, and how many of these came before an event that the absence forbids.
type Branches<'r> = (&'r [bool], &'r [When], Vec<i64>, Option<usize>);

/// What a closure took: its alias, the events it lists, and how many it took
/// past them.
type Closure<'r> = (Option<&'r str>, Vec<i64>, u32);

/// All a run holds, but for its fingerprint, the number of its creation
/// (its place in the list says as much) and the ids of its families, given
/// in the order they are met.
#[derive(Debug, PartialEq)]
struct Held<'r> {
    state: usize,
    stack: Taken<'r>,
    captured: BTreeMap<&'r str, i64>,
    started_at: Timestamp,
    deadline: Option<Timestamp>,
    within: Option<Duration>,
    late: Duration,
    /// Its start, its deadline, its latest and earliest events, the latest
    /// a `.not()` let pass and the first its absences see.
    times: [Option<DateTime<Utc>>; 6],
    partition_key: Option<&'r Value>,
    invalidated: bool,
    base_stays: bool,
    aside: bool,
    absences: Vec<Absence<'r>>,
    and: Option<Branches<'r>>,
    and_from: Option<(Option<i64>, Option<DateTime<Utc>>)>,
    /// What its closures took.
    closures: Option<Vec<Closure<'r>>>,
    families: Vec<(usize, usize, &'r [usize], usize)>,
}

fn a_run<'r>(run: &'r Run, families: &mut BTreeMap<u64, usize>) -> Held<'r> {
    let Run {
        current_state,
        stack,
        captured,
        started_at,
        deadline,
        event_time_started_at,
        event_time_deadline,
        event_time_within,
        partition_key,
        invalidated,
        base_stays,
        aside,
        pending_negations,
        and_state,
        kleene_capture,
        seq: _,
        or_families,
        latest_event_time,
        latest_event_place: _,
        earliest_event_time,
        forbidden_let_pass,
        absences_from,
        fingerprint: _,
        late,
    } = run;
    Held {
        state: *current_state,
        stack: taken(stack),
        captured: held(captured),
        started_at: *started_at,
        deadline: *deadline,
        within: *event_time_within,
        late: *late,
        times: [
            *event_time_started_at,
            *event_time_deadline,
            *latest_event_time,
            *earliest_event_time,
            *forbidden_let_pass,
            *absences_from,
        ],
        partition_key: partition_key.as_ref(),
        invalidated: *invalidated,
        base_stays: *base_stays,
        aside: *aside,
        absences: pending_negations
            .iter()
            .map(|n| {
                let until = n.event_time_deadline;
                (n.forbidden_type.as_str(), n.deadline, until, n.next_state)
            })
            .collect(),
        and: and_state.as_ref().map(|and| {
            let waiting = and.waiting.iter().map(|w| id(&w.event)).collect();
            let before = and.before_forbidden;
            (&and.completed[..], &and.taken[..], waiting, before)
        }),
        and_from: and_state
            .as_ref()
            .map(|and| (and.anchor.as_deref().map(id), and.after)),
        closures: kleene_capture.as_ref().map(|kc| {
            let listed = |events: &[SharedEvent]| events.iter().map(|e| id(e)).collect();
            let closures = kc.by_closure();
            let closures = closures.map(|(alias, events, past)| (alias, listed(events), past));
            closures.collect()
        }),
        families: or_families
            .iter()
            .map(|m| {
                let next = families.len();
                let family = *families.entry(m.family).or_insert(next);
                (m.group, family, &m.forked[..], m.rank)
            })
            .collect(),
    }
}

/// What the engine holds and counts.
#[derive(Debug, PartialEq)]
struct State<'e> {
    /// By partition, how many runs are listed, then every run, listed or
    /// parked, in the order the engine created them.
    runs: Vec<(String, usize, Vec<Held<'e>>)>,
    counts: String,
}

fn state(engine: &SaseEngine) -> State<'_> {
    let mut partitions = vec![(
        String::new(),
        &engine.runs[..],
        engine.parked_runs().collect::<Vec<_>>(),
    )];
    for (key, partition) in &engine.partitioned_runs {
        let parked = partition.parked_runs().collect();
        partitions.push((format!("{key:?}"), &partition.runs[..], parked));
    }
    partitions.sort_by(|a, b| a.0.cmp(&b.0));
    let mut families = BTreeMap::new();
    let mut runs = Vec::new();
    for (key, listed, parked) in partitions {
        assert!(listed.is_sorted_by_key(|r| r.seq), "in creation order");
        let mut all: Vec<&Run> = listed.iter().chain(parked).collect();
        all.sort_by_key(|r| r.seq);
        let held = all.into_iter().map(|run| a_run(run, &mut families));
        runs.push((key, listed.len(), held.collect()));
    }
    let metrics = MetricsSummary {
        // How long the events took.
        event_latency_p50_us: 0,
        event_latency_p99_us: 0,
        event_latency_mean_us: 0,
        ..engine.metrics().summary()
    };
    let counts = format!(
        "{:?} {metrics:?} without a value {} out of order {} let go {} deadline {:?}",
        engine.extended_stats(),
        engine.total_events_without_value,
        engine.total_steps_out_of_order,
        engine.total_and_events_evicted,
        engine.earliest_deadline(),
    );
    State { runs, counts }
}

/// Give `engine` an event by one of its entries: its matches, and what one
/// of the entries says besides.
fn offer(engine: &mut SaseEngine, event: &Event, entry: usize) -> (Vec<MatchResult>, String) {
    match entry {
        0 => (engine.process(event), String::new()),
        1 => {
            let shared = Arc::new(event.clone());
            (engine.process_shared(shared), String::new())
        }
        2 => (engine.process_instrumented(event), String::new()),
        _ => {
            let result = engine.process_with_result(event);
            let said = format!("{:?} {:?}", result.stats, result.warnings);
            (result.matches, said)
        }
    }
}

/// What the cases met, so that none of it is left untried.
#[derive(Debug, Default)]
struct Met {
    matches: usize,
    left_alone: u64,
    moved: u64,
    without_value: u64,
    out_of_order: u64,
    evicted: u64,
    dropped: u64,
    calls: usize,
}

fn run(seed: u64, met: &mut Met) {
    let mut rng = Rng::new(seed);
    let pattern = pattern(&mut rng);
    let options = Options::of(&mut rng);
    let events = events(&mut rng, 40);
    // The clock is set before the engines are made: each counts from there
    // the time to its next cleanup.
    let mut now = 0_i64;
    set_now(Some(time(now)));
    let (mut engine, calls) = options.engine(&pattern);
    let (mut plain, plain_calls) = options.engine(&pattern);
    plain.make_plain();
    if options.host_clock {
        engine.follow_host_clock();
        plain.follow_host_clock();
    }
    let context = || format!("seed {seed}\n{pattern:?}\n{options:?}");
    for (at, event) in events.iter().enumerate() {
        now += rng.below(1500) as i64;
        set_now(Some(time(now)));
        // The host moves the clock on, as another stream's events do.
        if rng.chance(5) {
            let on = event.timestamp + TimeDelta::milliseconds(rng.below(4000) as i64);
            assert_eq!(
                matches(&engine.advance_watermark(on)),
                matches(&plain.advance_watermark(on)),
                "on the way to event {at}\n{}",
                context()
            );
        }
        // The host lowers the cap, or restores runs: without fingerprints,
        // and, from a snapshot of an earlier version, several of one group.
        if let (Some((cap, _)), true) = (&options.cap, rng.chance(5)) {
            let cap = rng.below(cap + 1);
            engine.set_max_runs(cap);
            plain.set_max_runs(cap);
        }
        if rng.chance(10) {
            let partitions = engine.partitioned_runs.values_mut();
            let runs = partitions.flat_map(|partition| &mut partition.runs);
            for run in runs.chain(&mut engine.runs) {
                run.fingerprint = Fingerprint::default();
            }
        }
        if !options.partitioned && !engine.runs.is_empty() && rng.chance(8) {
            let twin = rng.below(engine.runs.len());
            for engine in [&mut engine, &mut plain] {
                let mut twin = engine.runs[twin].clone();
                if twin.or_families.is_empty() {
                    twin.seq = Run::next_seq();
                    engine.runs.push(twin);
                    engine.rebuild_deadlines();
                }
            }
        }
        let entry = rng.below(4);
        let (got, said) = offer(&mut engine, event, entry);
        let (expected, plain_said) = offer(&mut plain, event, entry);
        assert_eq!(
            (matches(&got), said),
            (matches(&expected), plain_said),
            "event {at} {event:?}\n{}",
            context()
        );
        assert_eq!(
            calls.take(),
            {
                let calls = plain_calls.take();
                met.calls += calls.len();
                calls
            },
            "the calls to the evaluator at event {at} {event:?}\n{}",
            context()
        );
        assert_eq!(
            state(&engine),
            state(&plain),
            "after event {at} {event:?}\n{}",
            context()
        );
        met.matches += got.len();
    }
    set_now(Some(time(now + 60_000)));
    let end = time(120_000);
    assert_eq!(
        matches(&engine.advance_watermark(end)),
        matches(&plain.advance_watermark(end)),
        "at the end\n{}",
        context()
    );
    assert_eq!(state(&engine), state(&plain), "at the end\n{}", context());
    set_now(None);
    met.left_alone += engine.runs_left_alone();
    met.moved += engine.bases_moved;
    met.without_value += engine.total_events_without_value;
    met.out_of_order += engine.total_steps_out_of_order;
    met.evicted += engine.total_runs_evicted;
    met.dropped += engine.total_runs_dropped;
    assert_eq!(plain.runs_left_alone() + plain.bases_moved, 0);
}

fn env(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

#[test]
fn a_trend_costs_less_and_gives_the_same() {
    let cases = env("VARPULIS_TREND_DIFFERENTIAL_CASES", 1000);
    let first = env("VARPULIS_TREND_DIFFERENTIAL_SEED", 0);
    let mut met = Met::default();
    for seed in first..first + cases {
        run(seed, &mut met);
    }
    println!("{cases} cases: {met:?}");
    if cases >= 1000 {
        assert!(
            met.left_alone > 5000
                && met.moved > 600
                && met.matches > 700
                && met.without_value > 2000
                && met.out_of_order > 40
                && met.evicted > 200
                && met.dropped > 400
                && met.calls > 7000,
            "the cases leave something untried: {met:?}"
        );
    }
}
