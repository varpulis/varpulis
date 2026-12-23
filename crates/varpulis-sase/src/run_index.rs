//! IDX-02: predicate index over waiting runs.
//!
//! Without it, every event visits every non-partitioned run. A run waiting
//! for `B where id == a.id` is offered every `B` and turns nearly all of them
//! down: ten thousand open orders cost ten thousand predicate evaluations per
//! event, whether or not the event concerns any of them.
//!
//! The values a waiting run compares against are fields of events it has
//! already captured, so they stay fixed for as long as it waits. The index
//! files the run under them, and an event looks up the runs it can advance
//! instead of asking each one:
//!
//! - an equality conjunct `field == alias.f` files the run in a hash bucket
//!   under the captured value (several equalities make a composite key);
//! - an order conjunct (`<`, `<=`, `>`, `>=`) files it in an ordered set under
//!   the captured bound; a lower and an upper bound on the same field make an
//!   interval, kept in an interval tree and found with a stabbing query.
//!
//! `alias` is the alias of a step before the one the run waits for
//! ([`Earlier`]); any other `name.f` reads the event. The captured side may
//! also be `alias.f` combined with a number by `+`, `-`, `*` or `/`
//! (`price > a.p * 1.05`), and the two sides may come in either order
//! (`a.id == id`). Such a conjunct reaches the engine as an
//! expression; the index computes the bound exactly as the expression
//! evaluator does, so it files the run under the very value the predicate
//! will compare against.
//!
//! This is the textbook layout of content-based publish/subscribe matching
//! and of active-database predicate indexing: equality hashing first, ordered
//! bounds next, a residual check last.
//!
//! # Narrowing only
//!
//! Every run the index hands back is still advanced by `advance_run_shared`,
//! which reads the step's condition as it would without the index.
//! Candidates may be a superset of the runs the event advances (hash
//! collisions, `<` searched as `<=`, integers compared as `f64`), never a
//! subset. A run is filed only when that guarantee is plain to see:
//!
//! - its state has exactly one outgoing transition and no epsilon
//!   transition, to a plain (`Normal` or `Accept`, non-Kleene) step with an
//!   event type, so the event's type and that step's predicate decide alone
//!   whether the run can move;
//! - the run has no pending negation, AND state or Kleene capture, any of
//!   which can react to events the predicate does not mention;
//! - the values it is filed under are scalars the comparison understands.
//!
//! Every other run stays in the engine's list and is visited as before. The
//! engine also keeps the index off when the shape of the whole pattern rules
//! it out (strict contiguity, global negations): see
//! `SaseEngine::with_predicate_index`. Under `partition by`, each partition
//! that holds enough runs has its own index, on one plan the engine computes
//! once ([`IndexPlan`], IDX-03).
//!
//! # Nothing to count in the runs left behind
//!
//! A step reads its condition in one order. The parts that read the event
//! alone (the `.where()` of the stream it names, then the parts that name
//! no earlier step, in the order written) are read once per event, before
//! any run (`crate::event_parts`): when they do not all hold, the index
//! looks up no run of the step. Each run then reads its equalities with
//! fields of earlier events, then its other comparisons with them, then
//! the rest ([`in_reading_order`]). A run the index leaves behind stops, in
//! that order, at a comparison that has a value and does not hold: had the
//! event visited it, it would have read nothing more and counted nothing.
//! So, while the input event's budget lasts, what a condition counts does
//! not depend on the index (a run left behind spends none of that budget):
//!
//! - a run is filed only when each comparison with an earlier event has a
//!   value on the run's side: present, computed, and a number or a string
//!   for an ordering;
//! - an event looks up as planned only when it gives each of them a value:
//!   its field present and, for an ordering, of the kind the runs are filed
//!   under (each state counts, per ordering, its runs filed under a string);
//! - otherwise it wakes the runs that would read a comparison without a
//!   value: those of the bucket its equalities find, or every run of the
//!   state when an equality is the one without a value. They judge the event
//!   as they would without the index, where they are filed: a run leaves
//!   the index only when it takes the event or ends.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::hash::{Hash, Hasher};
use std::iter::repeat_n;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use rustc_hash::{FxHashMap, FxHasher};
use varpulis_core::ast::{BinOp, Expr, UnaryOp};
use varpulis_core::event::every_event_has;
use varpulis_core::{Event, Value};

use crate::clock::Timestamp;
use crate::engine::INDEX_OFF_RUNS;
use crate::interval_tree::{IntervalTree, Slot};
use crate::kept::Left;
use crate::nfa::{Nfa, StateType};
use crate::predicate::compare_values;
use crate::run::Run;
use crate::types::{CompareOp, Predicate};

/// Arithmetic applied to a captured value before it is compared.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ArithOp {
    Add,
    Sub,
    Mul,
    Div,
}

/// `alias.f <op> literal`, or `literal <op> alias.f`.
#[derive(Debug, Clone, PartialEq)]
struct Arith {
    op: ArithOp,
    literal: Value,
    literal_first: bool,
}

/// A field of a captured event, possibly combined with a number: what a
/// waiting run compares against.
#[derive(Debug, Clone, PartialEq)]
struct CapturedRef {
    alias: String,
    field: String,
    arith: Option<Arith>,
}

impl CapturedRef {
    /// The value, computed exactly as the predicate computes it: a plain
    /// lookup as `eval_predicate` does it, arithmetic as the expression
    /// evaluator does it. `None` when the predicate would see no value, in
    /// which case the comparison has none for any event, and the run is not
    /// filed.
    fn value<'r>(&self, run: &'r Run) -> Option<Cow<'r, Value>> {
        let base = run
            .captured
            .get(&self.alias)
            .and_then(|event| event.get(&self.field))?;
        match &self.arith {
            None => Some(Cow::Borrowed(base)),
            Some(arith) => {
                let (left, right) = if arith.literal_first {
                    (&arith.literal, base)
                } else {
                    (base, &arith.literal)
                };
                apply_arith(arith.op, left, right).map(Cow::Owned)
            }
        }
    }
}

/// The expression evaluator's `+`, `-`, `*` and `/` on numbers, operation
/// for operation, so the bound the index computes is the bound the predicate
/// compares against. A float result that is not finite has no value, as in
/// the evaluator ([`varpulis_core::arith::finite`]): the run is not filed,
/// and its predicate judges each event.
fn apply_arith(op: ArithOp, left: &Value, right: &Value) -> Option<Value> {
    use varpulis_core::arith::finite;
    use Value::{Float, Int};
    match (op, left, right) {
        (ArithOp::Add, Int(a), Int(b)) => a.checked_add(*b).map(Int),
        (ArithOp::Add, Float(a), Float(b)) => finite(a + b),
        (ArithOp::Add, Int(a), Float(b)) => finite(*a as f64 + b),
        (ArithOp::Add, Float(a), Int(b)) => finite(a + *b as f64),
        (ArithOp::Sub, Int(a), Int(b)) => a.checked_sub(*b).map(Int),
        (ArithOp::Sub, Float(a), Float(b)) => finite(a - b),
        (ArithOp::Sub, Int(a), Float(b)) => finite(*a as f64 - b),
        (ArithOp::Sub, Float(a), Int(b)) => finite(a - *b as f64),
        (ArithOp::Mul, Int(a), Int(b)) => a.checked_mul(*b).map(Int),
        (ArithOp::Mul, Float(a), Float(b)) => finite(a * b),
        (ArithOp::Mul, Int(a), Float(b)) => finite(*a as f64 * b),
        (ArithOp::Mul, Float(a), Int(b)) => finite(a * *b as f64),
        (ArithOp::Div, Int(a), Int(b)) => a.checked_div(*b).map(Int),
        (ArithOp::Div, Float(a), Float(b)) if *b != 0.0 => finite(a / b),
        (ArithOp::Div, Int(a), Float(b)) if *b != 0.0 => finite(*a as f64 / b),
        (ArithOp::Div, Float(a), Int(b)) if *b != 0 => finite(a / *b as f64),
        _ => None,
    }
}

/// `event.field == captured`.
#[derive(Debug, Clone)]
struct EqTerm {
    event_field: String,
    captured: CapturedRef,
}

/// Feed `hasher` the values the equalities `eq` compare with on `run`.
/// `false` when one has no value there, or one the index does not file.
#[inline]
fn hash_captured(eq: &[EqTerm], run: &Run, hasher: &mut FxHasher) -> bool {
    eq.iter().all(|term| {
        let value = term.captured.value(run);
        value.is_some_and(|value| hash_eq_value(&value, hasher))
    })
}

/// What an event gives the equalities of a step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Equal {
    /// A value for each, that a filed run can hold.
    Hashed,
    /// One that equals no filed run's (a list, a null, a time): an equality
    /// is false for every run, and none reads further.
    ToNone,
    /// None for one of them: every run of the state reads it without a
    /// value.
    NoValue,
}

/// Feed `hasher` the values `event` gives the equalities `eq`.
#[inline]
fn hash_read(eq: &[EqTerm], event: &Event, hasher: &mut FxHasher) -> Equal {
    let mut read = Equal::Hashed;
    for term in eq {
        let Some(value) = event.get(&term.event_field) else {
            return Equal::NoValue;
        };
        if read == Equal::Hashed && !hash_eq_value(value, hasher) {
            read = Equal::ToNone;
        }
    }
    read
}

/// How an event finds the runs that wait in one state for one plain step
/// ([`plain_step`]), where they are filed by its equalities alone
/// ([`super::kept`]).
#[derive(Debug)]
pub(crate) struct Lookup {
    event_type: String,
    eq: Vec<EqTerm>,
}

impl Lookup {
    /// `None` for a state whose runs do not wait for one plain step.
    /// `expressions` as for [`IndexPlan::new`], and `before` the aliases of
    /// the steps before each state.
    pub(crate) fn of(
        nfa: &Nfa,
        state: usize,
        expressions: bool,
        before: &[Vec<String>],
    ) -> Option<Self> {
        let event_type = nfa.states[plain_step(nfa, state)?].event_type.clone()?;
        let eq = plan_state(nfa, state, expressions, before).map(|(_, plan)| plan.eq);
        Some(Self {
            event_type,
            eq: eq.unwrap_or_default(),
        })
    }

    /// Whether the step takes events of type `ty`.
    pub(crate) fn takes(&self, ty: &str) -> bool {
        self.event_type == ty
    }

    /// Feed `hasher` what `run` is filed by. `false` when it cannot be.
    pub(crate) fn hash_run(&self, run: &Run, hasher: &mut FxHasher) -> bool {
        waits_for_its_step_alone(run) && hash_captured(&self.eq, run, hasher)
    }

    /// Feed `hasher` what the runs `event` can be for are filed by.
    pub(crate) fn hash_event(&self, event: &Event, hasher: &mut FxHasher) -> Equal {
        hash_read(&self.eq, event, hasher)
    }

    /// Whether `event` finds `run` by what it is filed by. `None` when it
    /// cannot be filed.
    pub(crate) fn finds(&self, run: &Run, event: &Event) -> Option<bool> {
        let (mut filed, mut read) = (FxHasher::default(), FxHasher::default());
        if !self.hash_run(run, &mut filed) {
            return None;
        }
        let found = self.takes(&event.event_type)
            && match self.hash_event(event, &mut read) {
                Equal::Hashed => filed.finish() == read.finish(),
                Equal::ToNone => false,
                Equal::NoValue => true,
            };
        Some(found)
    }
}

/// Which side(s) of an event field the step's predicate bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Bounds {
    /// `event.field > captured` or `>=`.
    Lower,
    /// `event.field < captured` or `<=`.
    Upper,
    /// Both: the run waits for a value inside an interval.
    Both,
}

/// One ordered dimension: an event field bounded by captured values.
#[derive(Debug, Clone)]
struct RangePlan {
    event_field: String,
    bounds: Bounds,
    /// The lower bound: its place in [`StatePlan::others`].
    lower: Option<usize>,
    /// The upper bound: its place in [`StatePlan::others`].
    upper: Option<usize>,
}

/// A comparison of the step with a field of an earlier event that is not
/// an equality: `!=`, or an ordering, the range's own bounds among them.
#[derive(Debug, Clone)]
struct OtherTerm {
    event_field: String,
    /// `<`, `<=`, `>` or `>=`; else `!=`, which has a value for any two
    /// values.
    ordering: bool,
    captured: CapturedRef,
}

/// The most comparisons other than equalities a planned step may make: a
/// run keeps which of its bounds are strings in one `u64`.
const MAX_OTHER_TERMS: usize = 64;

/// How the runs waiting in one NFA state are filed.
#[derive(Debug, Clone)]
struct StatePlan {
    /// Equality dimensions, hashed together into the bucket key.
    eq: Vec<EqTerm>,
    /// At most one ordered dimension, searched inside the bucket.
    range: Option<RangePlan>,
    /// Every other comparison with an earlier event, in the order the step
    /// reads them. The index files no run without a value for each, and an
    /// event looks up as planned only when it gives each a value.
    others: Vec<OtherTerm>,
}

/// An `f64` that is never NaN and never `-0.0`, so `total_cmp` agrees with
/// the `partial_cmp` the predicates use.
#[derive(Debug, Clone, Copy)]
struct OrdF64(f64);

impl PartialEq for OrdF64 {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for OrdF64 {}

impl PartialOrd for OrdF64 {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrdF64 {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0)
    }
}

/// A bound as the ordered sets keep it.
#[derive(Debug, Clone)]
enum OrdKey {
    Num(OrdF64),
    Text(Arc<str>),
}

/// What a run is filed under, computed from the run before it moves.
#[derive(Debug)]
pub(crate) struct ParkKey {
    eq_hash: u64,
    range: RangeKey,
    /// An interval's upper bound. The parked run keeps only the lower one,
    /// which is all it takes to find it in the tree again.
    hi: Option<Hi>,
    /// Bit `i` set: the run's bound for the ordering `others[i]` of its
    /// state's plan is a string (else a number).
    text_bounds: u64,
}

#[derive(Debug, Clone)]
enum RangeKey {
    /// No ordered dimension: the bucket's plain list.
    None,
    /// A one-sided numeric bound (which side is the plan's).
    Num(OrdF64),
    /// A numeric interval `[lo, hi]`.
    NumInterval { lo: OrdF64 },
    /// A one-sided string bound.
    Text(Arc<str>),
    /// A string interval `[lo, hi]`.
    TextInterval { lo: Arc<str> },
}

/// The runs of one state that share an equality key with an ordered
/// dimension, or more than one run without.
#[derive(Debug, Default)]
struct BucketBody {
    /// Runs without an ordered dimension.
    plain: Vec<Slot>,
    /// Numeric bound, then slot.
    num: BTreeSet<(OrdF64, Slot)>,
    /// Numeric intervals.
    num_intervals: IntervalTree<OrdF64>,
    /// String bound, then slot.
    text: BTreeSet<(Arc<str>, Slot)>,
    /// String intervals.
    text_intervals: IntervalTree<Arc<str>>,
}

impl BucketBody {
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn len(&self) -> usize {
        self.plain.len()
            + self.num.len()
            + self.num_intervals.len()
            + self.text.len()
            + self.text_intervals.len()
    }

    /// Append the slot of every run filed here.
    fn slots(&self, out: &mut Vec<Slot>) {
        out.extend_from_slice(&self.plain);
        out.extend(self.num.iter().map(|&(_, slot)| slot));
        out.extend(self.text.iter().map(|(_, slot)| *slot));
        self.num_intervals.slots(out);
        self.text_intervals.slots(out);
    }
}

/// The runs of one state that share an equality key. With distinct keys,
/// the common case, a bucket holds one run with no ordered dimension: it is
/// then that run's slot alone, with nothing allocated.
#[derive(Debug)]
enum Bucket {
    One(Slot),
    Many(Box<BucketBody>),
}

impl Bucket {
    /// Append the slot of every run filed here.
    fn slots(&self, out: &mut Vec<Slot>) {
        match self {
            Self::One(slot) => out.push(*slot),
            Self::Many(body) => body.slots(out),
        }
    }

    /// The body, made from a lone run first if needed.
    fn body(&mut self) -> &mut BucketBody {
        if let Self::One(slot) = *self {
            let body = BucketBody {
                plain: vec![slot],
                ..BucketBody::default()
            };
            *self = Self::Many(Box::new(body));
        }
        match self {
            Self::Many(body) => body,
            Self::One(_) => unreachable!("made into a body above"),
        }
    }
}

/// A run in the index, with what is needed to take it out again: where it
/// was filed, which it keeps while an event leaves it where it is.
#[derive(Debug)]
struct Parked {
    run: Run,
    state: usize,
    eq_hash: u64,
    range: RangeKey,
    /// Position in `BucketBody::plain`, for `RangeKey::None`.
    plain_pos: usize,
    /// See [`ParkKey::text_bounds`].
    text_bounds: u64,
}

/// The runs filed in one NFA state, the kind of their bounds, and their ends.
#[derive(Debug, Default)]
struct Filed {
    runs: usize,
    /// The event-time deadline of each that has one, for watermark expiry.
    ends: BTreeSet<(DateTime<Utc>, Slot)>,
    /// For each ordering of the state's plan (`StatePlan::others`), the
    /// runs filed under a string bound for it; the other runs are filed
    /// under a number.
    text: Box<[usize]>,
}

impl Filed {
    fn add(&mut self, text_bounds: u64) {
        self.runs += 1;
        for_each_bit(text_bounds, |at| self.text[at] += 1);
    }

    fn remove(&mut self, text_bounds: u64) {
        self.runs -= 1;
        for_each_bit(text_bounds, |at| self.text[at] -= 1);
    }
}

/// Whether an ordering has a value for every one of `runs` runs, `text` of
/// them filed under a string bound for it, with `value` on the event's side:
/// numbers order with numbers, strings with strings, and nothing else with
/// either.
fn orders(value: &Value, text: usize, runs: usize) -> bool {
    match value {
        Value::Int(_) | Value::Float(_) => text == 0,
        Value::Str(_) => text == runs,
        _ => false,
    }
}

/// `f` of the position of each bit set in `bits`.
fn for_each_bit(mut bits: u64, mut f: impl FnMut(usize)) {
    while bits != 0 {
        f(bits.trailing_zeros() as usize);
        bits &= bits - 1;
    }
}

/// Where a run an event may be for is, among those the event visits after
/// the list.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Woken {
    /// In the index of its list.
    Filed(Slot),
    /// Kept past its end ([`super::kept`]).
    Kept(Slot),
    /// Left past its end at this place of the list
    /// ([`super::kept::Finds::Kept`]).
    Listed(Slot),
}

/// A state's map of buckets is not shrunk below this many entries' room.
const MIN_BUCKET_ROOM: usize = 64;

/// The end of a run that has none.
const NEVER: DateTime<Utc> = DateTime::<Utc>::MAX_UTC;

/// Runs filed by the values their next step compares against.
#[derive(Debug)]
pub(crate) struct RunIndex {
    /// How each state's runs are filed, shared by every index of one engine
    /// (one per partition under `partition by`).
    plan: Arc<IndexPlan>,
    /// Per NFA state: equality key -> bucket.
    buckets: Vec<FxHashMap<u64, Bucket>>,
    /// Per NFA state: the runs filed there, the kinds of their bounds, and
    /// their ends.
    filed: Vec<Filed>,
    slab: Vec<Option<Parked>>,
    free: Vec<Slot>,
    len: usize,
    /// Whether it takes runs. One that does not holds those past their end
    /// that it had ([`Self::close`]).
    open: bool,
    /// Wall-clock deadlines, for processing-time expiry.
    deadlines: BTreeSet<(Timestamp, Slot)>,
    /// [`INDEX_OFF_RUNS`] of its runs or more end no sooner, when it is known
    /// ([`Self::in_time`]).
    enough_until: Option<DateTime<Utc>>,
    /// Reused between lookups.
    scratch: Vec<Slot>,
}

/// How the runs of each NFA state are filed, if they can be. Computed once
/// per engine from its NFA; every [`RunIndex`] of the engine reads it.
#[derive(Debug)]
pub(crate) struct IndexPlan {
    /// Per NFA state: how its runs are filed, if they can be.
    plans: Vec<Option<StatePlan>>,
    /// Event type -> the states whose runs wait for it.
    by_type: FxHashMap<String, Vec<usize>>,
}

impl IndexPlan {
    /// Plan every state of `nfa`. `None` when no state's runs can be filed,
    /// so an engine that cannot use the index does not carry one.
    ///
    /// `expressions`: whether comparisons written as expressions may be
    /// planned, which the engine's evaluator decides
    /// (`ExprEvaluator::indexable_comparisons`). Without it, a step that
    /// compares an expression with an earlier event is not planned: what
    /// the comparison gives each run cannot be told from here.
    pub(crate) fn new(nfa: &Nfa, expressions: bool) -> Option<Arc<Self>> {
        let mut plans = Vec::with_capacity(nfa.states.len());
        let mut by_type: FxHashMap<String, Vec<usize>> = FxHashMap::default();
        let before = crate::nfa::aliases_before(nfa);
        for state_id in 0..nfa.states.len() {
            match plan_state(nfa, state_id, expressions, &before) {
                Some((event_type, plan)) => {
                    by_type.entry(event_type).or_default().push(state_id);
                    plans.push(Some(plan));
                }
                None => plans.push(None),
            }
        }
        if by_type.is_empty() {
            return None;
        }
        Some(Arc::new(Self { plans, by_type }))
    }
}

impl RunIndex {
    /// An index for the engine whose NFA `nfa` is; `None` when no state's
    /// runs can be filed. See [`IndexPlan::new`].
    #[cfg(test)]
    pub(crate) fn new(nfa: &Nfa, expressions: bool) -> Option<Self> {
        IndexPlan::new(nfa, expressions).map(Self::with_plan)
    }

    /// An empty index filing runs by `plan`. Nothing is allocated until a
    /// run is filed.
    pub(crate) fn with_plan(plan: Arc<IndexPlan>) -> Self {
        Self {
            buckets: (0..plan.plans.len())
                .map(|_| FxHashMap::default())
                .collect(),
            filed: plan
                .plans
                .iter()
                .map(|state| Filed {
                    runs: 0,
                    ends: BTreeSet::new(),
                    text: vec![0; state.as_ref().map_or(0, |plan| plan.others.len())].into(),
                })
                .collect(),
            plan,
            slab: Vec::new(),
            free: Vec::new(),
            len: 0,
            open: true,
            deadlines: BTreeSet::new(),
            enough_until: None,
            scratch: Vec::new(),
        }
    }

    /// Number of parked runs.
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// The parked runs, in no particular order.
    pub(crate) fn runs(&self) -> impl Iterator<Item = &Run> {
        self.slab.iter().flatten().map(|parked| &parked.run)
    }

    /// The parked run with the least `key`, and the slot it is in.
    pub(crate) fn min_by_key<K: Ord>(&self, key: impl Fn(&Run) -> K) -> Option<(K, Slot)> {
        self.slab
            .iter()
            .enumerate()
            .filter_map(|(slot, parked)| {
                let parked = parked.as_ref()?;
                Some((key(&parked.run), Slot::try_from(slot).ok()?))
            })
            .min_by(|a, b| a.0.cmp(&b.0))
    }

    /// Take out the run at `slot`, as returned by [`RunIndex::min_by_key`]
    /// or [`RunIndex::candidates`].
    pub(crate) fn remove(&mut self, slot: Slot) -> Run {
        self.take(slot)
    }

    /// Where `run` would be filed, or `None` if it has to stay with the
    /// runs every event visits.
    ///
    /// A filed run keeps its deadlines while it is filed, and leaves the
    /// index under them ([`RunIndex::remove`]). Only an `and` moves them
    /// (`advance::admit_event_time`, for an event stamped before the run's
    /// first), and no run in an `and` is filed here. The event that takes
    /// a filed run into an `and` is stamped at or after the run's latest
    /// event, as the run hides any other, so it moves neither.
    pub(crate) fn key_for(&self, run: &Run) -> Option<ParkKey> {
        if !self.open {
            return None;
        }
        let plan = self.plan.plans.get(run.current_state)?.as_ref()?;
        let mut hasher = FxHasher::default();
        if !waits_for_its_step_alone(run) || !hash_captured(&plan.eq, run, &mut hasher) {
            return None;
        }
        let eq_hash = hasher.finish();

        // Each other comparison needs the run's side to have a value, and
        // an ordering one that orders: a number or a string. A run without
        // one would judge an event that reaches that comparison as one
        // without a value, whatever the event.
        let mut text_bounds = 0;
        let (mut lower, mut upper) = (None, None);
        for (at, term) in plan.others.iter().enumerate() {
            let value = term.captured.value(run)?;
            if !term.ordering {
                continue;
            }
            match &*value {
                Value::Int(_) | Value::Float(_) => {}
                Value::Str(_) => text_bounds |= 1 << at,
                _ => return None,
            }
            if let Some(range) = &plan.range {
                if range.lower == Some(at) {
                    lower = Some(ord_key(&value)?);
                }
                if range.upper == Some(at) {
                    upper = Some(ord_key(&value)?);
                }
            }
        }

        let (range, hi) = match &plan.range {
            None => (RangeKey::None, None),
            Some(_) => {
                match (lower, upper) {
                    // An empty interval (lo > hi) holds no value: no search
                    // finds it, and the predicate would refuse every event.
                    (Some(OrdKey::Num(lo)), Some(OrdKey::Num(hi))) => {
                        (RangeKey::NumInterval { lo }, Some(Hi::Num(hi)))
                    }
                    (Some(OrdKey::Num(bound)), None) | (None, Some(OrdKey::Num(bound))) => {
                        (RangeKey::Num(bound), None)
                    }
                    (Some(OrdKey::Text(lo)), Some(OrdKey::Text(hi))) => {
                        (RangeKey::TextInterval { lo }, Some(Hi::Text(hi)))
                    }
                    (Some(OrdKey::Text(bound)), None) | (None, Some(OrdKey::Text(bound))) => {
                        (RangeKey::Text(bound), None)
                    }
                    // A string bound and a numeric one: no value satisfies
                    // both, which is the predicate's business, not ours.
                    _ => return None,
                }
            }
        };
        Some(ParkKey {
            eq_hash,
            range,
            hi,
            text_bounds,
        })
    }

    /// File `run` under `key`, which `key_for` computed for this same run.
    pub(crate) fn insert(&mut self, run: Run, key: ParkKey) {
        let state = run.current_state;
        let deadline = run.deadline;
        let event_time_deadline = run.event_time_deadline;
        let ParkKey {
            eq_hash,
            range,
            hi,
            text_bounds,
        } = key;
        let slot = self.alloc(Parked {
            run,
            state,
            eq_hash,
            range: range.clone(),
            plain_pos: 0,
            text_bounds,
        });
        self.filed[state].add(text_bounds);

        let buckets = &mut self.buckets[state];
        let mut plain_pos = 0;
        match range {
            RangeKey::None => match buckets.entry(eq_hash) {
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(Bucket::One(slot));
                }
                std::collections::hash_map::Entry::Occupied(mut entry) => {
                    let body = entry.get_mut().body();
                    plain_pos = body.plain.len();
                    body.plain.push(slot);
                }
            },
            RangeKey::Num(bound) => {
                bucket_body(buckets, eq_hash).num.insert((bound, slot));
            }
            RangeKey::NumInterval { lo } => {
                let Some(Hi::Num(hi)) = hi else {
                    unreachable!("a numeric interval carries a numeric upper bound")
                };
                bucket_body(buckets, eq_hash)
                    .num_intervals
                    .insert(lo, hi, slot);
            }
            RangeKey::Text(bound) => {
                bucket_body(buckets, eq_hash).text.insert((bound, slot));
            }
            RangeKey::TextInterval { lo } => {
                let Some(Hi::Text(hi)) = hi else {
                    unreachable!("a string interval carries a string upper bound")
                };
                bucket_body(buckets, eq_hash)
                    .text_intervals
                    .insert(lo, hi, slot);
            }
        }
        if let Some(parked) = self.slab[slot as usize].as_mut() {
            parked.plain_pos = plain_pos;
        }

        if let Some(deadline) = deadline {
            self.deadlines.insert((deadline, slot));
        }
        if let Some(deadline) = event_time_deadline {
            self.filed[state].ends.insert((deadline, slot));
        }
        self.len += 1;
    }

    /// Wake every parked run that `event` might advance, and every run that
    /// would read a comparison without a value on it: append the slot of
    /// each to `out`, with the run's creation number (`Run::seq`). The runs
    /// stay filed where they are; one leaves the index only when it takes
    /// the event or ends ([`RunIndex::remove`]).
    ///
    /// No run of a state for which `refuses` holds is woken: the parts of
    /// the condition of the step its runs wait for that read the event
    /// alone do not hold, and no run reads further. A run left behind
    /// otherwise reads its comparisons in their order ([`in_reading_order`])
    /// and stops at one that has a value and does not hold, so the event
    /// neither moves it nor leaves it anything to count.
    ///
    /// An event for which a comparison of a state's plan has no value (its
    /// field missing, or for an ordering a kind the filed bounds do not
    /// order) wakes the runs that would read that comparison: those of the
    /// bucket its equalities find, and every run of the state when one of
    /// the equalities is the comparison without a value. They judge it as
    /// they would without the index.
    ///
    /// Of the runs `left` here past their end, it wakes those the event
    /// finds ([`Left`]): by the equalities, whatever the other comparisons.
    pub(crate) fn candidates(
        &mut self,
        event: &Event,
        refuses: impl Fn(usize) -> bool,
        left: Option<&Left<'_>>,
        out: &mut Vec<(u64, Woken)>,
    ) {
        if self.len == 0 {
            return;
        }
        let Some(states) = self.plan.by_type.get(&*event.event_type) else {
            return;
        };

        let mut slots = std::mem::take(&mut self.scratch);
        slots.clear();
        for &state in states {
            let Some(plan) = self.plan.plans[state].as_ref() else {
                continue;
            };
            let filed = &self.filed[state];
            if filed.runs == 0 || refuses(state) {
                continue;
            }
            let buckets = &self.buckets[state];

            // The equalities, read first.
            let mut hasher = FxHasher::default();
            match hash_read(&plan.eq, event, &mut hasher) {
                Equal::Hashed => {}
                Equal::ToNone => continue,
                Equal::NoValue => {
                    for bucket in buckets.values() {
                        bucket.slots(&mut slots);
                    }
                    continue;
                }
            }
            let Some(bucket) = buckets.get(&hasher.finish()) else {
                continue;
            };

            // The other comparisons, read by the runs whose equalities
            // hold, which this bucket holds: one without a value on the
            // event for some run filed here wakes them all.
            let mut range_value = None;
            let judged = plan.others.iter().enumerate().all(|(at, term)| {
                let Some(value) = event.get(&term.event_field) else {
                    return false;
                };
                if !term.ordering {
                    return true;
                }
                if plan
                    .range
                    .as_ref()
                    .is_some_and(|range| range.lower == Some(at) || range.upper == Some(at))
                {
                    range_value = Some(value);
                }
                let (text, runs) = self.bounds_in_time(state, at, left);
                orders(value, text, runs)
            });
            if !judged {
                bucket.slots(&mut slots);
                continue;
            }

            let body = match bucket {
                Bucket::One(slot) => {
                    // A lone run is in a plain bucket: no ordered dimension.
                    slots.push(*slot);
                    continue;
                }
                Bucket::Many(body) => body,
            };
            let Some(range) = &plan.range else {
                slots.extend_from_slice(&body.plain);
                continue;
            };
            match range_value {
                Some(Value::Str(x)) => collect_text(body, range.bounds, x, &mut slots),
                // NaN compares false with every number.
                Some(value) => {
                    if let Some(OrdKey::Num(x)) = ord_key(value) {
                        collect_num(body, range.bounds, x, &mut slots);
                    }
                }
                // A range's bounds are among the others, so this is not
                // reached; waking the bucket would still be exact.
                None => body.slots(&mut slots),
            }
            // None of those left ends at the event's time or later unless the
            // clock has passed that time too.
            if let Some(left) = left.filter(|left| left.is_passed(event.timestamp)) {
                // Those left whose equalities hold: sought among all that are
                // left at the state, or in the bucket if it holds fewer runs.
                let ends = filed.ends.range((event.timestamp, 0)..);
                let passed = ends.take_while(|(end, _)| left.is_passed(*end));
                let (from, in_bucket) = (slots.len(), body.len());
                slots.extend(passed.take(in_bucket).map(|&(_, slot)| slot));
                if slots.len() - from == in_bucket {
                    slots.truncate(from);
                    body.slots(&mut slots);
                }
                let eq_hash = hasher.finish();
                let is_left = |slot: Slot| {
                    let parked = self.slab[slot as usize].as_ref();
                    parked.is_some_and(|parked| {
                        let end = parked.run.event_time_deadline;
                        parked.eq_hash == eq_hash && end.is_some_and(|end| left.is_passed(end))
                    })
                };
                let others = slots.extract_if(from.., |slot| !is_left(*slot));
                others.for_each(drop);
                slots.sort_unstable();
                slots.dedup();
            }
        }

        out.reserve(slots.len());
        for &slot in &slots {
            let run = self.run(slot);
            if left.is_none_or(|left| !left.misses(run)) {
                out.push((run.seq, Woken::Filed(slot)));
            }
        }
        self.scratch = slots;
    }

    /// How many runs filed at `state` have a string bound for the ordering
    /// `at` of its plan, and how many it files, but for those `left` there
    /// past their end where the bounds are of both kinds.
    fn bounds_in_time(&self, state: usize, at: usize, left: Option<&Left<'_>>) -> (usize, usize) {
        let filed = &self.filed[state];
        let (mut text, mut runs) = (filed.text[at], filed.runs);
        if let Some(left) = left.filter(|_| text != 0 && text != runs) {
            let passed = filed
                .ends
                .iter()
                .take_while(|(end, _)| left.is_passed(*end));
            for parked in passed.filter_map(|&(_, slot)| self.slab[slot as usize].as_ref()) {
                text -= usize::from(parked.text_bounds & (1 << at) != 0);
                runs -= 1;
            }
        }
        (text, runs)
    }

    /// How many of its runs are not past their end at `own`, up to
    /// [`INDEX_OFF_RUNS`]. As many as that stay in time until the first of
    /// them ends or leaves, so an event seldom has to look.
    pub(crate) fn in_time(&mut self, own: DateTime<Utc>) -> usize {
        if self.enough_until.is_some_and(|until| own <= until) {
            return INDEX_OFF_RUNS;
        }
        let ends = self.filed.iter().flat_map(|filed| {
            let endless = repeat_n(NEVER, filed.runs - filed.ends.len());
            let latest_first = filed.ends.iter().rev().map(|(end, _)| *end);
            endless.chain(latest_first.take_while(|end| own <= *end))
        });
        let (count, first) = ends
            .take(INDEX_OFF_RUNS)
            .fold((0, NEVER), |(count, first), end| {
                (count + 1, end.min(first))
            });
        self.enough_until = (count == INDEX_OFF_RUNS).then_some(first);
        count
    }

    /// The states where a filed run waits for `event`: one that is not past
    /// its end, or one of those `left` there that the event finds ([`Left`]).
    pub(crate) fn filed_states<'a>(
        &'a self,
        event: &'a Event,
        left: Option<&'a Left<'a>>,
    ) -> impl Iterator<Item = usize> + 'a {
        let states = self.plan.by_type.get(&*event.event_type);
        let states = states.into_iter().flatten().copied();
        states.filter(move |&state| self.one_waits(state, event, left))
    }

    /// Whether a run filed at `state`, whose step takes events of the type of
    /// `event`, waits for it ([`Self::filed_states`]).
    fn one_waits(&self, state: usize, event: &Event, left: Option<&Left<'_>>) -> bool {
        let filed = &self.filed[state];
        let (Some(left), Some(&(end, last))) = (left, filed.ends.last()) else {
            return filed.runs > 0;
        };
        if filed.runs > filed.ends.len() || !left.is_passed(end) {
            return true;
        }
        // They are all past their end.
        if event.timestamp > end {
            return false;
        }
        let found = |slot: Slot| !left.misses(self.run(slot));
        let eq = self.plan.plans[state]
            .as_ref()
            .map_or(&[][..], |plan| &plan.eq);
        let mut hasher = FxHasher::default();
        match hash_read(eq, event, &mut hasher) {
            Equal::ToNone => false,
            Equal::Hashed if !eq.is_empty() => {
                let mut slots = Vec::new();
                if let Some(bucket) = self.buckets[state].get(&hasher.finish()) {
                    bucket.slots(&mut slots);
                }
                slots.into_iter().any(found)
            }
            // Its values tell none apart: the last to end is found, or none.
            Equal::Hashed | Equal::NoValue => found(last),
        }
    }

    /// The run filed at `slot`, as [`RunIndex::candidates`] hands it.
    pub(crate) fn run(&self, slot: Slot) -> &Run {
        &self.slab[slot as usize]
            .as_ref()
            .expect("index refers to an empty slot")
            .run
    }

    /// The run filed at `slot`, judged where it is. A run that the event
    /// leaves as it was stays filed; one that takes the event or ends
    /// leaves ([`RunIndex::remove`]).
    pub(crate) fn run_mut(&mut self, slot: Slot) -> &mut Run {
        &mut self.slab[slot as usize]
            .as_mut()
            .expect("index refers to an empty slot")
            .run
    }

    /// Drop the runs whose wall-clock deadline has passed (`Run::is_timed_out`),
    /// each handed to `expired` first.
    pub(crate) fn expire_processing_time(
        &mut self,
        now: Timestamp,
        mut expired: impl FnMut(Run),
    ) -> usize {
        let mut count = 0;
        while let Some(&(deadline, slot)) = self.deadlines.first() {
            if now <= deadline {
                break;
            }
            expired(self.take(slot));
            count += 1;
        }
        count
    }

    /// Drop the runs the watermark has passed (`Run::is_timed_out_event_time`),
    /// each handed to `expired` first: state by state, the first to end first.
    pub(crate) fn expire_event_time(
        &mut self,
        watermark: DateTime<Utc>,
        mut expired: impl FnMut(Run),
    ) -> usize {
        let mut count = 0;
        for state in 0..self.filed.len() {
            while let Some(&(deadline, slot)) = self.filed[state].ends.first() {
                if watermark <= deadline {
                    break;
                }
                expired(self.take(slot));
                count += 1;
            }
        }
        count
    }

    /// The first event-time deadline the parked runs hold.
    pub(crate) fn first_deadline(&self) -> Option<DateTime<Utc>> {
        let first = self.filed.iter().filter_map(|filed| filed.ends.first());
        first.map(|(end, _)| *end).min()
    }

    /// The first one they hold at `at` or later.
    pub(crate) fn first_deadline_from(&self, at: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let from = |filed: &Filed| Some(filed.ends.range((at, 0)..).next()?.0);
        self.filed.iter().filter_map(from).min()
    }

    /// Whether nothing is left to do for the index of a list to take runs
    /// exactly when `wanted`. One that takes none goes once it is empty.
    pub(crate) fn is_settled(index: Option<&Self>, wanted: bool) -> bool {
        index.map_or(!wanted, |index| {
            if index.open {
                wanted
            } else {
                !wanted && index.len > 0
            }
        })
    }

    /// Whether it takes runs.
    pub(crate) const fn is_open(&self) -> bool {
        self.open
    }

    /// Take runs, from here on.
    pub(crate) const fn open(&mut self) {
        self.open = true;
    }

    /// Take no more runs, and give back those that are not past their end at
    /// `own`: every one without it. The others stay until they leave.
    pub(crate) fn close(&mut self, own: Option<DateTime<Utc>>) -> Vec<Run> {
        self.open = false;
        let Some(own) = own else {
            return self.drain();
        };
        let in_time = |parked: &Parked| !parked.run.is_timed_out_event_time(own);
        let slots = (0..).zip(&self.slab).filter_map(|(slot, parked)| {
            let parked = parked.as_ref()?;
            in_time(parked).then_some(slot)
        });
        let slots: Vec<Slot> = slots.collect();
        slots.into_iter().map(|slot| self.take(slot)).collect()
    }

    /// Take every run out, leaving the index empty.
    pub(crate) fn drain(&mut self) -> Vec<Run> {
        let runs = self
            .slab
            .drain(..)
            .flatten()
            .map(|parked| parked.run)
            .collect();
        for buckets in &mut self.buckets {
            buckets.clear();
        }
        for filed in &mut self.filed {
            filed.runs = 0;
            filed.ends.clear();
            filed.text.fill(0);
        }
        self.free.clear();
        self.deadlines.clear();
        self.enough_until = None;
        self.len = 0;
        runs
    }

    fn alloc(&mut self, parked: Parked) -> Slot {
        if let Some(slot) = self.free.pop() {
            self.slab[slot as usize] = Some(parked);
            slot
        } else {
            // A slot holds a whole run, a few hundred bytes. Growing by half
            // rather than doubling leaves a third of the slab unused at
            // worst, not half: under `partition by`, with an index in each of
            // many small partitions, that unused half was most of what the
            // indexes cost.
            if self.slab.len() == self.slab.capacity() {
                self.slab.reserve_exact((self.slab.len() / 2).max(4));
            }
            self.slab.push(Some(parked));
            Slot::try_from(self.slab.len() - 1).expect("more than u32::MAX parked runs")
        }
    }

    /// Make room for `additional` more runs without growing the slab again.
    pub(crate) fn reserve_exact(&mut self, additional: usize) {
        self.slab.reserve_exact(additional);
    }

    /// Remove the run at `slot` from every structure that refers to it.
    fn take(&mut self, slot: Slot) -> Run {
        let parked = self.slab[slot as usize]
            .take()
            .expect("index refers to an empty slot");
        self.free.push(slot);
        self.len -= 1;
        self.filed[parked.state].remove(parked.text_bounds);
        let end = parked.run.event_time_deadline.unwrap_or(NEVER);
        self.enough_until = self.enough_until.filter(|until| end < *until);

        let buckets = &mut self.buckets[parked.state];
        let now_empty = match buckets.get_mut(&parked.eq_hash) {
            None => false,
            Some(Bucket::One(_)) => true,
            Some(Bucket::Many(body)) => {
                match &parked.range {
                    RangeKey::None => {
                        body.plain.swap_remove(parked.plain_pos);
                        if let Some(&moved) = body.plain.get(parked.plain_pos) {
                            if let Some(other) = self.slab[moved as usize].as_mut() {
                                other.plain_pos = parked.plain_pos;
                            }
                        }
                    }
                    RangeKey::Num(bound) => {
                        body.num.remove(&(*bound, slot));
                    }
                    RangeKey::NumInterval { lo } => {
                        body.num_intervals.remove(lo, slot);
                    }
                    RangeKey::Text(bound) => {
                        body.text.remove(&(bound.clone(), slot));
                    }
                    RangeKey::TextInterval { lo } => {
                        body.text_intervals.remove(lo, slot);
                    }
                }
                body.is_empty()
            }
        };
        if now_empty {
            buckets.remove(&parked.eq_hash);
            // A map keeps its room when its entries leave. After a burst of
            // keys it would keep the burst's for good, and the wake scan in
            // `candidates` walks all of it. Shrinking only once it is
            // an eighth full, to twice the entries left, rehashes fewer
            // entries than were removed since the map last changed size.
            if buckets.capacity() > MIN_BUCKET_ROOM && buckets.len() * 8 < buckets.capacity() {
                buckets.shrink_to(buckets.len() * 2);
            }
        }

        // The run leaves under the deadlines it was filed under, which are
        // its own (see `RunIndex::key_for`).
        if let Some(deadline) = parked.run.deadline {
            let found = self.deadlines.remove(&(deadline, slot));
            debug_assert!(found, "a filed run's deadline moved while it was filed");
        }
        if let Some(deadline) = parked.run.event_time_deadline {
            let ends = &mut self.filed[parked.state].ends;
            let found = ends.remove(&(deadline, slot));
            debug_assert!(
                found,
                "a filed run's event-time deadline moved while it was filed"
            );
        }
        parked.run
    }
}

/// The body of the bucket under `eq_hash`, created if needed.
fn bucket_body(buckets: &mut FxHashMap<u64, Bucket>, eq_hash: u64) -> &mut BucketBody {
    buckets
        .entry(eq_hash)
        .or_insert_with(|| Bucket::Many(Box::default()))
        .body()
}

/// The upper bound of an interval, carried from `key_for` to `insert`.
#[derive(Debug)]
enum Hi {
    Num(OrdF64),
    Text(Arc<str>),
}

/// Slots of the numeric entries of `body` that may hold `x`.
fn collect_num(body: &BucketBody, bounds: Bounds, x: OrdF64, out: &mut Vec<Slot>) {
    match bounds {
        // `x > lo` (or `>=`): every run whose bound is at most `x`.
        Bounds::Lower => out.extend(body.num.range(..=(x, Slot::MAX)).map(|&(_, s)| s)),
        // `x < hi` (or `<=`): every run whose bound is at least `x`.
        Bounds::Upper => out.extend(body.num.range((x, 0)..).map(|&(_, s)| s)),
        // `lo <= x <= hi`, searched inclusively.
        Bounds::Both => body.num_intervals.stab(&x, out),
    }
}

/// Slots of the string entries of `body` that may hold `x`.
fn collect_text(body: &BucketBody, bounds: Bounds, x: &Arc<str>, out: &mut Vec<Slot>) {
    let from = |slot| (x.clone(), slot);
    match bounds {
        Bounds::Lower => out.extend(body.text.range(..=from(Slot::MAX)).map(|(_, s)| *s)),
        Bounds::Upper => out.extend(body.text.range(from(0)..).map(|(_, s)| *s)),
        Bounds::Both => body.text_intervals.stab(x, out),
    }
}

/// One comparison between a field of the event and a captured value.
struct Comparison<'p> {
    field: &'p str,
    op: CompareOp,
    captured: CapturedRef,
}

/// Where a step reads a conjunct of its condition: see [`in_reading_order`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Reading {
    /// The `.where()` of the stream the step names
    /// ([`Predicate::inherited`]).
    Inherited,
    /// `field == alias.f`, with a field of an earlier event.
    Equality,
    /// `!=`, `<`, `<=`, `>` or `>=` with a field of an earlier event.
    Comparison,
    /// Everything else.
    Rest,
}

/// The names under which a step's condition reads an earlier event: the
/// aliases of the steps a run can have taken before it, the events the
/// evaluator finds a run captured under them. A step that binds one of them
/// again still reads an earlier event under it: the run captures the
/// step's own event once the step's condition holds.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Earlier<'a> {
    /// The aliases of the steps before it ([`crate::nfa::aliases_before`]).
    pub(crate) before: &'a [String],
}

impl Earlier<'_> {
    /// Whether `name.field` reads an event a run captured before the step.
    fn reads(&self, name: &str) -> bool {
        self.before.iter().any(|alias| alias == name)
    }
}

/// Where a step reads `conjunct`.
fn reading(conjunct: &Predicate, step: Earlier<'_>) -> Reading {
    if conjunct.as_inherited().is_some() {
        return Reading::Inherited;
    }
    match comparison(conjunct, step) {
        Some(Comparison {
            op: CompareOp::Eq, ..
        }) => Reading::Equality,
        Some(_) => Reading::Comparison,
        None => Reading::Rest,
    }
}

/// A step's condition in the order the engine reads it: the `.where()` of
/// the stream it names first ([`Predicate::inherited`]), then its
/// equalities with fields of the run's earlier events, then its other
/// comparisons with them, then the rest, each group in the order written.
/// A conjunct is read only while the ones before it hold. The parts that
/// read the event alone, the stream's `.where()` and those of the rest
/// that name no earlier step, give every run the same verdict: the engine
/// reads them once per event, before any run, in this order, and each run
/// reads what is left (`crate::event_parts`).
///
/// So, while the input event's budget lasts, what a run's condition counts
/// does not depend on which runs an event visits. The stream's `.where()`
/// counts nothing at the step, and the other parts read once per event
/// count once. The rest is read only by a run whose comparisons all hold,
/// which the predicate index always hands back, and the comparisons
/// themselves leave no value out.
///
/// A comparison with an earlier event names the alias of a step before this
/// one (`step`), as the evaluator reads that name: it finds there the event
/// a run captured. Any other `name.field` reads the event, and the conjunct
/// is among the rest.
///
/// The groups are fixed by the condition and the steps before it, whatever
/// evaluator the engine has. A condition that is not a conjunction, and the
/// stream's `.where()` alone, are returned as they are; the stream's
/// `.where()` is never taken apart.
pub(crate) fn in_reading_order(predicate: Predicate, step: Earlier<'_>) -> Predicate {
    let mut conjuncts = Vec::new();
    collect_conjuncts(&predicate, &mut conjuncts);
    if conjuncts.iter().map(|c| reading(c, step)).is_sorted() {
        return predicate;
    }
    let mut ordered: Vec<(Reading, Predicate)> = Vec::with_capacity(conjuncts.len());
    take_conjuncts(predicate, &mut ordered, step);
    // Stable: each group keeps the order written.
    ordered.sort_by_key(|(reading, _)| *reading);
    let mut ordered = ordered.into_iter().map(|(_, conjunct)| conjunct);
    let first = ordered.next().expect("a conjunction has conjuncts");
    ordered.fold(first, |left, right| {
        Predicate::And(Box::new(left), Box::new(right))
    })
}

/// [`collect_conjuncts`], taking the conjuncts out of `predicate`, each
/// with where the step reads it.
fn take_conjuncts(predicate: Predicate, out: &mut Vec<(Reading, Predicate)>, step: Earlier<'_>) {
    if predicate.as_inherited().is_none() {
        if let Predicate::And(left, right) = predicate {
            take_conjuncts(*left, out, step);
            take_conjuncts(*right, out, step);
            return;
        }
    }
    out.push((reading(&predicate, step), predicate));
}

/// Whether no event fits both `one` and `other`, the conditions of two steps
/// a run is at, by a comparison of each with an earlier event (`step`): of
/// the same field with the same value, by operators that never both hold
/// (`v <= a.v * 2` and `v > a.v * 2`).
pub(crate) fn exclude_each_other(one: &Predicate, other: &Predicate, step: Earlier<'_>) -> bool {
    let comparisons = |condition| {
        let mut parts = Vec::new();
        collect_conjuncts(condition, &mut parts);
        let compared = parts.into_iter().filter_map(|part| comparison(part, step));
        compared.collect::<Vec<_>>()
    };
    // The field is below the value, equal to it, or above.
    let both_hold = |a: CompareOp, b: CompareOp| {
        [-1, 0, 1].map(Value::Int).iter().any(|field| {
            let holds = |op| compare_values(field, &Value::Int(0), op);
            holds(a) && holds(b)
        })
    };
    let others = comparisons(other);
    comparisons(one).iter().any(|a| {
        others
            .iter()
            .any(|b| a.field == b.field && a.captured == b.captured && !both_hold(a.op, b.op))
    })
}

/// `cmp` read the other way round: `a op b` is `b flip(op) a`.
fn flip(op: CompareOp) -> CompareOp {
    match op {
        CompareOp::Lt => CompareOp::Gt,
        CompareOp::Le => CompareOp::Ge,
        CompareOp::Gt => CompareOp::Lt,
        CompareOp::Ge => CompareOp::Le,
        other => other,
    }
}

/// The comparison a conjunct makes between the event and a captured value,
/// if it is one the index understands: the captured side names the alias of
/// a step before this one (`step`).
///
/// One written as an expression is recognized whatever the evaluator; the
/// plan files runs by it only under an evaluator that reads it as the index
/// does ([`IndexPlan::new`]).
fn comparison<'p>(conjunct: &'p Predicate, step: Earlier<'_>) -> Option<Comparison<'p>> {
    match conjunct {
        Predicate::CompareRef {
            field,
            op,
            ref_alias,
            ref_field,
        } => step.reads(ref_alias).then(|| Comparison {
            field,
            op: *op,
            captured: CapturedRef {
                alias: ref_alias.clone(),
                field: ref_field.clone(),
                arith: None,
            },
        }),
        Predicate::Expr(expr) => {
            let Expr::Binary { op, left, right } = expr.as_ref() else {
                return None;
            };
            let op = match op {
                BinOp::Eq => CompareOp::Eq,
                BinOp::NotEq => CompareOp::NotEq,
                BinOp::Lt => CompareOp::Lt,
                BinOp::Le => CompareOp::Le,
                BinOp::Gt => CompareOp::Gt,
                BinOp::Ge => CompareOp::Ge,
                _ => return None,
            };
            // The evaluator reads a bare name as a field of the event, but
            // `timestamp` as the event's time, and `event_type` as its type
            // when no field has the name: the index, which reads the fields,
            // would file and find the runs by another value than the
            // condition compares.
            match (left.as_ref(), right.as_ref()) {
                (Expr::Ident(field), other) if !every_event_has(field) => Some(Comparison {
                    field,
                    op,
                    captured: captured_term(other, step)?,
                }),
                (other, Expr::Ident(field)) if !every_event_has(field) => Some(Comparison {
                    field,
                    op: flip(op),
                    captured: captured_term(other, step)?,
                }),
                _ => None,
            }
        }
        _ => None,
    }
}

/// `alias.f`, or `alias.f` and a number joined by `+ - * /`, for the alias
/// of a step before this one (`step`). The number may carry a minus sign
/// (`a.limit * -1.5`).
fn captured_term(expr: &Expr, step: Earlier<'_>) -> Option<CapturedRef> {
    let member = |e: &Expr| -> Option<(String, String)> {
        let Expr::Member { expr, member } = e else {
            return None;
        };
        let Expr::Ident(alias) = expr.as_ref() else {
            return None;
        };
        // `alias.LEN` reads a Kleene count from the event, `$` the previous
        // event, `alias.timestamp` the captured event's time and
        // `alias.event_type` its type: none is a captured field. A name no
        // step before this one binds reads the event.
        if member == "LEN" || every_event_has(member) || alias == "$" || !step.reads(alias) {
            return None;
        }
        Some((alias.clone(), member.clone()))
    };
    let number = |e: &Expr| match e {
        Expr::Int(i) => Some(Value::Int(*i)),
        Expr::Float(f) => Some(Value::Float(*f)),
        _ => None,
    };
    // A number with its minus sign: the evaluator negates it as here
    // (`arith::negate`), and one whose negation overflows is no literal.
    let literal = |e: &Expr| match e {
        Expr::Unary {
            op: UnaryOp::Neg,
            expr,
        } => number(expr).and_then(|n| varpulis_core::arith::negate(&n)),
        _ => number(e),
    };

    if let Some((alias, field)) = member(expr) {
        return Some(CapturedRef {
            alias,
            field,
            arith: None,
        });
    }
    let Expr::Binary { op, left, right } = expr else {
        return None;
    };
    let op = match op {
        BinOp::Add => ArithOp::Add,
        BinOp::Sub => ArithOp::Sub,
        BinOp::Mul => ArithOp::Mul,
        BinOp::Div => ArithOp::Div,
        _ => return None,
    };
    let ((alias, field), literal, literal_first) =
        if let (Some(m), Some(l)) = (member(left), literal(right)) {
            (m, l, false)
        } else if let (Some(l), Some(m)) = (literal(left), member(right)) {
            (m, l, true)
        } else {
            return None;
        };
    Some(CapturedRef {
        alias,
        field,
        arith: Some(Arith {
            op,
            literal,
            literal_first,
        }),
    })
}

/// Whether the step `run` waits for decides alone what an event does to it,
/// where that step is a plain one ([`plain_step`]): it watches no absence, is
/// in no `and` or closure, and follows no alternative of an `or`, where the
/// member of its family that leaves the `or` first ends it.
fn waits_for_its_step_alone(run: &Run) -> bool {
    !run.invalidated
        && run.pending_negations.is_empty()
        && run.and_state.is_none()
        && run.kleene_capture.is_none()
        && run.or_families.is_empty()
}

/// The one step the runs waiting in `state_id` can take next, when an event's
/// type and that step's condition decide alone whether the event moves them.
fn plain_step(nfa: &Nfa, state_id: usize) -> Option<usize> {
    let state = &nfa.states[state_id];
    if state.state_type != StateType::Normal
        || state.self_loop
        || !state.epsilon_transitions.is_empty()
        || state.and_config.is_some()
        || state.negation_info.is_some()
    {
        return None;
    }
    let [next_id] = state.transitions[..] else {
        return None;
    };
    let next = &nfa.states[next_id];
    if !matches!(next.state_type, StateType::Normal | StateType::Accept)
        || next.self_loop
        || next.and_config.is_some()
        || next.negation_info.is_some()
        || next.postponed_predicate.is_some()
    {
        return None;
    }
    next.event_type.is_some().then_some(next_id)
}

/// How runs waiting in `state_id` can be filed, and the event type they
/// wait for; `None` when they cannot be.
fn plan_state(
    nfa: &Nfa,
    state_id: usize,
    expressions: bool,
    before: &[Vec<String>],
) -> Option<(String, StatePlan)> {
    let next_id = plain_step(nfa, state_id)?;
    let next = &nfa.states[next_id];
    let event_type = next.event_type.clone()?;

    let mut conjuncts = Vec::new();
    collect_conjuncts(next.predicate.as_ref()?, &mut conjuncts);

    let mut eq = Vec::new();
    let mut others = Vec::new();
    let mut ranges: Vec<RangePlan> = Vec::new();
    for conjunct in conjuncts {
        let Some(Comparison {
            field,
            op,
            captured,
        }) = comparison(
            conjunct,
            Earlier {
                before: &before[next_id],
            },
        )
        else {
            continue;
        };
        if !expressions && matches!(conjunct, Predicate::Expr(_)) {
            return None;
        }
        let is_lower = match op {
            CompareOp::Eq => {
                eq.push(EqTerm {
                    event_field: field.to_string(),
                    captured,
                });
                continue;
            }
            CompareOp::NotEq => {
                others.push(OtherTerm {
                    event_field: field.to_string(),
                    ordering: false,
                    captured,
                });
                continue;
            }
            CompareOp::Gt | CompareOp::Ge => true,
            CompareOp::Lt | CompareOp::Le => false,
        };
        let at = others.len();
        others.push(OtherTerm {
            event_field: field.to_string(),
            ordering: true,
            captured,
        });
        let range = if let Some(i) = ranges.iter().position(|r| r.event_field == field) {
            &mut ranges[i]
        } else {
            ranges.push(RangePlan {
                event_field: field.to_string(),
                bounds: Bounds::Lower,
                lower: None,
                upper: None,
            });
            ranges.last_mut().expect("just pushed")
        };
        let side = if is_lower {
            &mut range.lower
        } else {
            &mut range.upper
        };
        // Any one bound per side narrows correctly; keep the first.
        if side.is_none() {
            *side = Some(at);
        }
    }
    if others.len() > MAX_OTHER_TERMS {
        return None;
    }

    for range in &mut ranges {
        range.bounds = match (&range.lower, &range.upper) {
            (Some(_), Some(_)) => Bounds::Both,
            (Some(_), None) => Bounds::Lower,
            _ => Bounds::Upper,
        };
    }
    // An interval narrows the most: prefer a field bounded on both sides.
    let pick = ranges
        .iter()
        .position(|r| r.bounds == Bounds::Both)
        .or(if ranges.is_empty() { None } else { Some(0) });
    let range = pick.map(|i| ranges.swap_remove(i));

    if eq.is_empty() && range.is_none() {
        return None;
    }
    Some((event_type, StatePlan { eq, range, others }))
}

/// The top-level conjuncts of `predicate`: a run that satisfies it satisfies
/// each of them, so any one can narrow the search.
///
/// A condition the step took from the stream it names
/// ([`Predicate::inherited`]) is one conjunct, never read inside: it reads
/// the event alone, so its `m.user` is a field of the event's own map `m`,
/// not of the event a run captured as `m`. Filing runs by it found the
/// wrong runs, and the event advanced none of those that waited for it.
pub(crate) fn collect_conjuncts<'p>(predicate: &'p Predicate, out: &mut Vec<&'p Predicate>) {
    match predicate {
        Predicate::And(left, right) if predicate.as_inherited().is_none() => {
            collect_conjuncts(left, out);
            collect_conjuncts(right, out);
        }
        other => out.push(other),
    }
}

/// Feed `value` to `hasher` so that values `Value::vpl_eq` calls equal hash
/// alike. `false` for the kinds the index does not file.
pub(crate) fn hash_eq_value(value: &Value, hasher: &mut FxHasher) -> bool {
    match value {
        Value::Bool(b) => {
            0u8.hash(hasher);
            b.hash(hasher);
        }
        // `vpl_eq` widens an integer to compare it with a float, so both
        // kinds hash the widened value. Integers that widen to the same f64
        // share a bucket; the predicate tells them apart.
        Value::Int(i) => {
            1u8.hash(hasher);
            canonical_bits(*i as f64).hash(hasher);
        }
        Value::Float(f) => {
            1u8.hash(hasher);
            canonical_bits(*f).hash(hasher);
        }
        Value::Str(s) => {
            2u8.hash(hasher);
            s.hash(hasher);
        }
        _ => return false,
    }
    true
}

/// One bit pattern per equality class of `float_eq`: every NaN, and both
/// zeros, compare equal there.
fn canonical_bits(f: f64) -> u64 {
    if f.is_nan() {
        f64::NAN.to_bits()
    } else if f == 0.0 {
        0
    } else {
        f.to_bits()
    }
}

/// `value` as an ordered-set key, for the kinds `<` and `>` compare.
/// Integers widen to `f64` as the comparison does when kinds mix; when they
/// do not mix, the widening is monotonic, so an inclusive search cannot miss.
fn ord_key(value: &Value) -> Option<OrdKey> {
    let num = |f: f64| OrdF64(if f == 0.0 { 0.0 } else { f });
    match value {
        Value::Int(i) => Some(OrdKey::Num(num(*i as f64))),
        Value::Float(f) if !f.is_nan() => Some(OrdKey::Num(num(*f))),
        Value::Str(s) => Some(OrdKey::Text(s.clone())),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::nfa::NfaCompiler;
    use crate::types::SasePattern;

    fn ev(event_type: &str, fields: &[(&str, Value)]) -> Event {
        let mut event = Event::new(event_type);
        for (k, v) in fields {
            event = event.with_field(*k, v.clone());
        }
        event
    }

    fn cref(field: &str, op: CompareOp, alias: &str, ref_field: &str) -> Predicate {
        Predicate::CompareRef {
            field: field.into(),
            op,
            ref_alias: alias.into(),
            ref_field: ref_field.into(),
        }
    }

    fn and(l: Predicate, r: Predicate) -> Predicate {
        Predicate::And(Box::new(l), Box::new(r))
    }

    /// `A as a -> B where <pred>`.
    fn seq(pred: Predicate) -> Nfa {
        NfaCompiler::new().compile(&SasePattern::Seq(vec![
            SasePattern::Event {
                event_type: "A".into(),
                predicate: None,
                alias: Some("a".into()),
            },
            SasePattern::Event {
                event_type: "B".into(),
                predicate: Some(pred),
                alias: Some("b".into()),
            },
        ]))
    }

    /// A run that matched `a` and waits in the state after it.
    fn run_after(nfa: &Nfa, a: Event) -> Run {
        let state = nfa.states[nfa.start_state].transitions[0];
        let mut run = Run::new(state);
        run.captured.insert("a".into(), Arc::new(a));
        run
    }

    impl RunIndex {
        fn new_test(nfa: &Nfa) -> Option<Self> {
            Self::new(nfa, true)
        }
    }

    #[test]
    fn expressions_are_planned_only_when_the_evaluator_says_so() {
        use varpulis_core::ast::{BinOp, Expr};
        let swapped = Predicate::Expr(Box::new(Expr::Binary {
            op: BinOp::Eq,
            left: Box::new(Expr::Member {
                expr: Box::new(Expr::Ident("a".into())),
                member: "key".into(),
            }),
            right: Box::new(Expr::Ident("key".into())),
        }));
        let nfa = seq(swapped);
        assert!(RunIndex::new(&nfa, false).is_none());
        let mut index = RunIndex::new(&nfa, true).expect("plannable");
        for k in 0..10 {
            park(
                &mut index,
                run_after(&nfa, ev("A", &[("key", Value::Int(k))])),
            );
        }
        assert_eq!(
            candidates(&mut index, &ev("B", &[("key", Value::Int(4))])).len(),
            1
        );
    }

    /// The evaluator reads `timestamp` as the event's time, which the index
    /// has no key for: a comparison with it is judged run by run.
    #[test]
    fn a_comparison_with_the_time_is_not_planned() {
        use varpulis_core::ast::{BinOp, Expr};
        let of_a = |member: &str| Expr::Member {
            expr: Box::new(Expr::Ident("a".into())),
            member: member.into(),
        };
        for (left, right) in [
            (Expr::Ident("timestamp".into()), of_a("key")),
            (Expr::Ident("key".into()), of_a("timestamp")),
        ] {
            let nfa = seq(Predicate::Expr(Box::new(Expr::Binary {
                op: BinOp::Ge,
                left: Box::new(left),
                right: Box::new(right),
            })));
            assert!(RunIndex::new(&nfa, true).is_none());
        }
    }

    /// A bound past the floats has no value, as in the evaluator: the run
    /// is not filed, and stays where its predicate judges each event. A
    /// bound within the floats is filed.
    #[test]
    fn a_bound_past_the_floats_is_not_filed() {
        use varpulis_core::ast::{BinOp, Expr};
        let nfa = seq(Predicate::Expr(Box::new(Expr::Binary {
            op: BinOp::Gt,
            left: Box::new(Expr::Ident("price".into())),
            right: Box::new(Expr::Binary {
                op: BinOp::Mul,
                left: Box::new(Expr::Member {
                    expr: Box::new(Expr::Ident("a".into())),
                    member: "limit".into(),
                }),
                right: Box::new(Expr::Float(1.0e300)),
            }),
        })));
        let index = RunIndex::new(&nfa, true).expect("plannable");
        let run = |limit: f64| run_after(&nfa, ev("A", &[("limit", Value::Float(limit))]));
        assert!(index.key_for(&run(1.0e10)).is_none());
        assert!(index.key_for(&run(-1.0e10)).is_none());
        assert!(index.key_for(&run(1.0)).is_some());

        let float = |a: f64, b: f64| apply_arith(ArithOp::Mul, &Value::Float(a), &Value::Float(b));
        assert_eq!(float(1.0e200, 1.0e200), None);
        assert_eq!(float(1.0e200, 2.0), Some(Value::Float(2.0e200)));
        assert_eq!(
            apply_arith(ArithOp::Mul, &Value::Int(10), &Value::Float(f64::MAX)),
            None
        );
        assert_eq!(
            apply_arith(
                ArithOp::Div,
                &Value::Float(1.0e300),
                &Value::Float(1.0e-300)
            ),
            None
        );
    }

    fn park(index: &mut RunIndex, run: Run) {
        let key = index.key_for(&run).expect("indexable run");
        index.insert(run, key);
    }

    /// The runs `event` wakes, taken out of the index.
    fn candidates(index: &mut RunIndex, event: &Event) -> Vec<Run> {
        let mut woken = Vec::new();
        index.candidates(event, |_| false, None, &mut woken);
        woken
            .into_iter()
            .map(|(_, at)| match at {
                Woken::Filed(slot) | Woken::Kept(slot) | Woken::Listed(slot) => index.remove(slot),
            })
            .collect()
    }

    #[test]
    fn equality_finds_only_the_run_with_the_key() {
        let nfa = seq(cref("key", CompareOp::Eq, "a", "key"));
        let mut index = RunIndex::new(&nfa, true).expect("plannable");
        for k in 0..100 {
            park(
                &mut index,
                run_after(&nfa, ev("A", &[("key", Value::Int(k))])),
            );
        }
        let hit = candidates(&mut index, &ev("B", &[("key", Value::Int(42))]));
        assert_eq!(hit.len(), 1);
        assert_eq!(index.len(), 99);
        assert!(candidates(&mut index, &ev("B", &[("key", Value::Int(1000))])).is_empty());
        // Wrong type: nothing.
        assert!(candidates(&mut index, &ev("C", &[("key", Value::Int(7))])).is_empty());
        assert_eq!(index.len(), 99);
        // The field missing: every run, each of whose conditions judges the
        // event, as without the index.
        assert_eq!(candidates(&mut index, &ev("B", &[])).len(), 99);
        assert_eq!(index.len(), 0);
    }

    #[test]
    fn equality_widens_like_vpl_eq() {
        let nfa = seq(cref("key", CompareOp::Eq, "a", "key"));
        let mut index = RunIndex::new(&nfa, true).expect("plannable");
        park(
            &mut index,
            run_after(&nfa, ev("A", &[("key", Value::Int(3))])),
        );
        park(
            &mut index,
            run_after(&nfa, ev("A", &[("key", Value::Float(-0.0))])),
        );
        park(
            &mut index,
            run_after(&nfa, ev("A", &[("key", Value::Float(f64::NAN))])),
        );
        assert_eq!(
            candidates(&mut index, &ev("B", &[("key", Value::Float(3.0))])).len(),
            1
        );
        assert_eq!(
            candidates(&mut index, &ev("B", &[("key", Value::Int(0))])).len(),
            1
        );
        assert_eq!(
            candidates(&mut index, &ev("B", &[("key", Value::Float(f64::NAN))])).len(),
            1
        );
        assert_eq!(index.len(), 0);
    }

    #[test]
    fn unfileable_values_stay_out() {
        let nfa = seq(cref("key", CompareOp::Eq, "a", "key"));
        let index = RunIndex::new(&nfa, true).expect("plannable");
        assert!(index
            .key_for(&run_after(&nfa, ev("A", &[("key", Value::Null)])))
            .is_none());
        assert!(index.key_for(&run_after(&nfa, ev("A", &[]))).is_none());
        let mut negated = run_after(&nfa, ev("A", &[("key", Value::Int(1))]));
        negated.invalidated = true;
        assert!(index.key_for(&negated).is_none());
    }

    #[test]
    fn one_sided_bounds() {
        let nfa = seq(cref("price", CompareOp::Gt, "a", "limit"));
        let mut index = RunIndex::new(&nfa, true).expect("plannable");
        for limit in 0..10 {
            park(
                &mut index,
                run_after(&nfa, ev("A", &[("limit", Value::Int(limit))])),
            );
        }
        // `price > limit` for limit 0..=4 (and 5, searched as `>=`).
        let woken = candidates(&mut index, &ev("B", &[("price", Value::Float(5.0))]));
        assert_eq!(woken.len(), 6);
        assert_eq!(index.len(), 4);

        let nfa = seq(cref("price", CompareOp::Le, "a", "cap"));
        let mut index = RunIndex::new(&nfa, true).expect("plannable");
        for cap in 0..10 {
            park(
                &mut index,
                run_after(&nfa, ev("A", &[("cap", Value::Int(cap))])),
            );
        }
        assert_eq!(
            candidates(&mut index, &ev("B", &[("price", Value::Int(7))])).len(),
            3
        );
    }

    #[test]
    fn intervals_are_stabbed() {
        let nfa = seq(and(
            cref("price", CompareOp::Ge, "a", "lo"),
            cref("price", CompareOp::Lt, "a", "hi"),
        ));
        let mut index = RunIndex::new(&nfa, true).expect("plannable");
        for i in 0..1000 {
            let lo = f64::from(i);
            park(
                &mut index,
                run_after(
                    &nfa,
                    ev(
                        "A",
                        &[("lo", Value::Float(lo)), ("hi", Value::Float(lo + 1.0))],
                    ),
                ),
            );
        }
        // A long interval widens the search window but must still be found.
        park(
            &mut index,
            run_after(
                &nfa,
                ev(
                    "A",
                    &[("lo", Value::Float(-1e6)), ("hi", Value::Float(1e6))],
                ),
            ),
        );
        let woken = candidates(&mut index, &ev("B", &[("price", Value::Float(500.5))]));
        assert_eq!(woken.len(), 2);
        // Taken out, the long interval no longer widens the search. Bounds
        // are searched inclusively ([9, 10) comes back for 10); the
        // predicate decides.
        let woken = candidates(&mut index, &ev("B", &[("price", Value::Int(10))]));
        assert_eq!(woken.len(), 2);
        assert_eq!(index.len(), 1001 - 4);
    }

    #[test]
    fn equality_then_interval() {
        let nfa = seq(and(
            cref("key", CompareOp::Eq, "a", "key"),
            and(
                cref("price", CompareOp::Ge, "a", "lo"),
                cref("price", CompareOp::Lt, "a", "hi"),
            ),
        ));
        let mut index = RunIndex::new(&nfa, true).expect("plannable");
        for key in 0..10 {
            for lo in 0..10 {
                let lo = f64::from(lo);
                park(
                    &mut index,
                    run_after(
                        &nfa,
                        ev(
                            "A",
                            &[
                                ("key", Value::Int(key)),
                                ("lo", Value::Float(lo)),
                                ("hi", Value::Float(lo + 1.0)),
                            ],
                        ),
                    ),
                );
            }
        }
        let woken = candidates(
            &mut index,
            &ev("B", &[("key", Value::Int(3)), ("price", Value::Float(4.5))]),
        );
        assert_eq!(woken.len(), 1);
        assert_eq!(woken[0].captured["a"].get("lo"), Some(&Value::Float(4.0)));
    }

    #[test]
    fn strings_are_ordered_and_hashed() {
        let nfa = seq(cref("name", CompareOp::Ge, "a", "from"));
        let mut index = RunIndex::new(&nfa, true).expect("plannable");
        for from in ["b", "d", "f"] {
            park(
                &mut index,
                run_after(&nfa, ev("A", &[("from", Value::Str(from.into()))])),
            );
        }
        assert_eq!(
            candidates(&mut index, &ev("B", &[("name", Value::Str("e".into()))])).len(),
            2
        );
        // A number does not order against a string: the run left ("f") has
        // no value for its comparison, and judges the event.
        assert_eq!(
            candidates(&mut index, &ev("B", &[("name", Value::Int(1))])).len(),
            1
        );
    }

    #[test]
    fn removal_keeps_plain_positions_consistent() {
        let nfa = seq(cref("key", CompareOp::Eq, "a", "key"));
        let mut index = RunIndex::new(&nfa, true).expect("plannable");
        // Five runs under one key, then take them out from the middle.
        for _ in 0..5 {
            park(
                &mut index,
                run_after(&nfa, ev("A", &[("key", Value::Int(1))])),
            );
        }
        let slot_of_third = 2;
        drop(index.take(slot_of_third));
        drop(index.take(0));
        assert_eq!(index.len(), 3);
        assert_eq!(
            candidates(&mut index, &ev("B", &[("key", Value::Int(1))])).len(),
            3
        );
        assert!(index.buckets.iter().all(FxHashMap::is_empty));
        assert!(index.drain().is_empty());
    }

    #[test]
    fn deadlines_expire_parked_runs() {
        let nfa = seq(cref("key", CompareOp::Eq, "a", "key"));
        let mut index = RunIndex::new(&nfa, true).expect("plannable");
        let base = DateTime::from_timestamp(1_000, 0).expect("valid");
        for k in 0..10 {
            let mut run = run_after(&nfa, ev("A", &[("key", Value::Int(k))]));
            run.event_time_deadline = Some(base + chrono::Duration::seconds(k));
            park(&mut index, run);
        }
        assert_eq!(
            index.expire_event_time(base + chrono::Duration::seconds(4), drop),
            4
        );
        assert_eq!(index.len(), 6);
        assert!(candidates(&mut index, &ev("B", &[("key", Value::Int(2))])).is_empty());
        assert_eq!(
            candidates(&mut index, &ev("B", &[("key", Value::Int(7))])).len(),
            1
        );
    }

    /// As many runs in time as keep the index stay so until one of them ends
    /// or leaves. A run is in time at its end, and one with no end always is.
    #[test]
    fn the_runs_in_time_are_counted_again_once_one_ends_or_leaves() {
        let nfa = seq(cref("key", CompareOp::Eq, "a", "key"));
        let mut index = RunIndex::new(&nfa, true).expect("plannable");
        let at = |secs| DateTime::from_timestamp(1_000 + secs, 0).expect("valid");
        let of_key = |ty, key| ev(ty, &[("key", Value::Int(key))]);
        for end in 0..6 {
            let mut run = run_after(&nfa, of_key("A", end));
            run.event_time_deadline = Some(at(end));
            park(&mut index, run);
        }
        assert_eq!(index.in_time(at(2)), 4, "those of 2, 3, 4 and 5");
        assert_eq!(index.in_time(at(3)), 3);
        park(&mut index, run_after(&nfa, of_key("A", 9)));
        assert_eq!(index.in_time(at(3)), 4);
        for (key, left) in [(0, 4), (4, 3), (9, 2)] {
            assert_eq!(candidates(&mut index, &of_key("B", key)).len(), 1);
            assert_eq!(index.in_time(at(3)), left, "without that of {key}");
        }
    }

    /// An index that takes no more runs gives back those in time, and stays
    /// for the others until the last has left, or until it takes runs again.
    #[test]
    fn an_index_that_closes_holds_the_runs_past_their_end() {
        let nfa = seq(cref("key", CompareOp::Eq, "a", "key"));
        let mut index = RunIndex::new(&nfa, true).expect("plannable");
        let at = |secs| DateTime::from_timestamp(1_000 + secs, 0).expect("valid");
        let of_key = |ty, key| ev(ty, &[("key", Value::Int(key))]);
        for end in 0..4 {
            let mut run = run_after(&nfa, of_key("A", end));
            run.event_time_deadline = Some(at(end));
            park(&mut index, run);
        }
        let given = index.close(Some(at(2)));
        let mut ends: Vec<_> = given.iter().map(|run| run.event_time_deadline).collect();
        ends.sort_unstable();
        assert_eq!(ends, [Some(at(2)), Some(at(3))]);
        assert!(index.key_for(&given[0]).is_none());
        for key in [0, 1] {
            assert!(RunIndex::is_settled(Some(&index), false));
            assert!(!RunIndex::is_settled(Some(&index), true));
            assert_eq!(candidates(&mut index, &of_key("B", key)).len(), 1);
        }
        assert!(!RunIndex::is_settled(Some(&index), false), "it is empty");
        index.open();
        assert!(index.key_for(&given[0]).is_some());
    }

    #[test]
    fn a_condition_taken_from_a_stream_is_never_planned() {
        // `S = T.where(key == a.key)`, named by `A as a -> S`: there `a.key`
        // is the event's own map, not the run's capture.
        use varpulis_core::ast::{BinOp, Expr};
        let own_map = Predicate::Expr(Box::new(Expr::Binary {
            op: BinOp::Eq,
            left: Box::new(Expr::Ident("key".into())),
            right: Box::new(Expr::Member {
                expr: Box::new(Expr::Ident("a".into())),
                member: "key".into(),
            }),
        }));
        assert!(RunIndex::new(&seq(Predicate::inherited(own_map.clone())), true).is_none());
        // Beside a comparison of the step's own, only that one files runs.
        let nfa = seq(and(
            Predicate::inherited(own_map),
            cref("k", CompareOp::Eq, "a", "k"),
        ));
        let index = RunIndex::new(&nfa, true).expect("plannable");
        let fields: Vec<&str> = index
            .plan
            .plans
            .iter()
            .flatten()
            .flat_map(|plan| plan.eq.iter().map(|term| term.event_field.as_str()))
            .collect();
        assert_eq!(fields, ["k"]);
    }

    #[test]
    fn a_burst_of_keys_gives_its_room_back() {
        let nfa = seq(cref("key", CompareOp::Eq, "a", "key"));
        let mut index = RunIndex::new(&nfa, true).expect("plannable");
        let room = |index: &RunIndex| index.buckets.iter().map(FxHashMap::capacity).max();
        for k in 0..10_000 {
            park(
                &mut index,
                run_after(&nfa, ev("A", &[("key", Value::Int(k))])),
            );
        }
        assert!(room(&index) >= Some(10_000));
        // The burst's runs end; ten are left.
        for k in 0..9_990 {
            let hit = candidates(&mut index, &ev("B", &[("key", Value::Int(k))]));
            assert_eq!(hit.len(), 1);
        }
        assert_eq!(index.len(), 10);
        assert!(room(&index) <= Some(MIN_BUCKET_ROOM), "{:?}", room(&index));
        // Those ten are still found: by key, and when an event without the
        // key wakes every run of the state.
        for k in 9_990..9_995 {
            let hit = candidates(&mut index, &ev("B", &[("key", Value::Int(k))]));
            assert_eq!(hit.len(), 1);
        }
        assert_eq!(candidates(&mut index, &ev("B", &[])).len(), 5);
        assert_eq!(index.len(), 0);
    }

    #[test]
    fn plans_refuse_what_they_cannot_narrow() {
        // No captured value to file under.
        assert!(RunIndex::new_test(&seq(Predicate::Compare {
            field: "x".into(),
            op: CompareOp::Eq,
            value: Value::Int(1),
        }))
        .is_none());
        // A disjunction cannot be narrowed by either side.
        assert!(RunIndex::new_test(&seq(Predicate::Or(
            Box::new(cref("k", CompareOp::Eq, "a", "k")),
            Box::new(cref("j", CompareOp::Eq, "a", "j")),
        )))
        .is_none());
        // Inequality says nothing about where to look.
        assert!(RunIndex::new_test(&seq(cref("k", CompareOp::NotEq, "a", "k"))).is_none());
    }

    fn member(alias: &str, name: &str) -> varpulis_core::ast::Expr {
        varpulis_core::ast::Expr::Member {
            expr: Box::new(varpulis_core::ast::Expr::Ident(alias.into())),
            member: name.into(),
        }
    }

    /// `field op right`, as an expression.
    fn expr_cmp(
        op: varpulis_core::ast::BinOp,
        field: &str,
        right: varpulis_core::ast::Expr,
    ) -> Predicate {
        Predicate::Expr(Box::new(varpulis_core::ast::Expr::Binary {
            op,
            left: Box::new(varpulis_core::ast::Expr::Ident(field.into())),
            right: Box::new(right),
        }))
    }

    /// `p0 and p1 and ...`, as the parser nests it.
    fn chain(conjuncts: Vec<Predicate>) -> Predicate {
        conjuncts
            .into_iter()
            .reduce(and)
            .expect("at least one conjunct")
    }

    /// The conjuncts of `predicate` in the order a step reads them, after
    /// steps bound to `a` and `b`.
    fn reading_order(predicate: Predicate) -> Vec<String> {
        let before = ["a".to_string(), "b".to_string()];
        let ordered = in_reading_order(predicate, Earlier { before: &before });
        let mut conjuncts = Vec::new();
        collect_conjuncts(&ordered, &mut conjuncts);
        conjuncts.iter().map(|c| format!("{c:?}")).collect()
    }

    fn written(conjuncts: &[&Predicate]) -> Vec<String> {
        conjuncts.iter().map(|c| format!("{c:?}")).collect()
    }

    #[test]
    fn a_step_reads_its_stream_then_its_equalities_then_its_comparisons_then_the_rest() {
        use varpulis_core::ast::{BinOp, Expr};
        let rest = Predicate::Compare {
            field: "x".into(),
            op: CompareOp::Gt,
            value: Value::Int(0),
        };
        // The step's own alias, `c`, is no earlier event: no step before
        // it binds `c`.
        let own = cref("v", CompareOp::Gt, "c", "v");
        let above = cref("price", CompareOp::Gt, "a", "limit");
        let other = expr_cmp(BinOp::NotEq, "tag", member("a", "tag"));
        let key = cref("key", CompareOp::Eq, "a", "key");
        let twice = expr_cmp(
            BinOp::Eq,
            "id",
            Expr::Binary {
                op: BinOp::Mul,
                left: Box::new(member("a", "id")),
                right: Box::new(Expr::Int(2)),
            },
        );
        let condition = chain(vec![
            rest.clone(),
            own.clone(),
            above.clone(),
            other.clone(),
            key.clone(),
            twice.clone(),
        ]);
        assert_eq!(
            reading_order(condition),
            written(&[&key, &twice, &above, &other, &rest, &own])
        );

        // Neither a disjunction nor a condition taken from a stream is
        // taken apart. The latter is read first, before the step's own
        // conjuncts, wherever it is written.
        let either = Predicate::Or(Box::new(rest.clone()), Box::new(key.clone()));
        assert_eq!(reading_order(either.clone()), written(&[&either]));
        let inherited = Predicate::inherited(and(rest.clone(), key.clone()));
        assert_eq!(reading_order(inherited.clone()), written(&[&inherited]));
        assert_eq!(
            reading_order(chain(vec![inherited.clone(), rest.clone(), key.clone()])),
            written(&[&inherited, &key, &rest])
        );
        assert_eq!(
            reading_order(chain(vec![rest.clone(), above.clone(), inherited.clone()])),
            written(&[&inherited, &above, &rest])
        );
    }

    /// A name no step before this one binds reads the event: a map the
    /// event carries (`m.user`), or a step after it (`d.v`). The part is
    /// among the rest, in its written place.
    #[test]
    fn a_name_no_earlier_step_binds_is_read_with_the_rest() {
        use varpulis_core::ast::BinOp;
        let rest = Predicate::Compare {
            field: "x".into(),
            op: CompareOp::Gt,
            value: Value::Int(0),
        };
        let map_field = expr_cmp(BinOp::Eq, "user", member("m", "user"));
        let later = cref("v", CompareOp::Gt, "d", "v");
        let key = cref("key", CompareOp::Eq, "a", "key");
        assert_eq!(
            reading_order(chain(vec![
                rest.clone(),
                map_field.clone(),
                later.clone(),
                key.clone()
            ])),
            written(&[&key, &rest, &map_field, &later])
        );
    }

    /// `key == a.key and price > a.lo and qty > a.min and tag != a.tag`:
    /// filed by `key` and `price`, with `qty` and `tag` read too.
    fn four_comparisons() -> Nfa {
        seq(chain(vec![
            cref("key", CompareOp::Eq, "a", "key"),
            cref("price", CompareOp::Gt, "a", "lo"),
            cref("qty", CompareOp::Gt, "a", "min"),
            cref("tag", CompareOp::NotEq, "a", "tag"),
        ]))
    }

    #[test]
    fn a_run_is_filed_only_with_a_value_for_each_comparison() {
        let nfa = four_comparisons();
        let index = RunIndex::new(&nfa, true).expect("plannable");
        let run = |change: (&str, Option<Value>)| {
            let mut fields = vec![
                ("key", Value::Int(1)),
                ("lo", Value::Int(0)),
                ("min", Value::Int(0)),
                ("tag", Value::Str("t".into())),
            ];
            fields.retain(|(name, _)| *name != change.0);
            if let Some(value) = change.1 {
                fields.push((change.0, value));
            }
            run_after(&nfa, ev("A", &fields))
        };
        assert!(index.key_for(&run(("", None))).is_some());
        // Without `min`, `qty > a.min` has no value for any event.
        assert!(index.key_for(&run(("min", None))).is_none());
        // A bool orders with nothing.
        assert!(index
            .key_for(&run(("min", Some(Value::Bool(true)))))
            .is_none());
        // `!=` has no value without `tag`, and one with a null.
        assert!(index.key_for(&run(("tag", None))).is_none());
        assert!(index.key_for(&run(("tag", Some(Value::Null)))).is_some());
        // A string bound is filed, as one.
        assert!(index
            .key_for(&run(("min", Some(Value::Str("m".into())))))
            .is_some_and(|key| key.text_bounds == 0b10));
    }

    #[test]
    fn an_event_without_a_value_for_a_comparison_wakes_the_runs_that_read_it() {
        let nfa = four_comparisons();
        // Five runs for each of four keys, bounded by `lo` 0 to 4.
        let filled = || {
            let mut index = RunIndex::new(&nfa, true).expect("plannable");
            for key in 0..4 {
                for lo in 0..5 {
                    park(
                        &mut index,
                        run_after(
                            &nfa,
                            ev(
                                "A",
                                &[
                                    ("key", Value::Int(key)),
                                    ("lo", Value::Int(lo)),
                                    ("min", Value::Int(0)),
                                    ("tag", Value::Str("t".into())),
                                ],
                            ),
                        ),
                    );
                }
            }
            index
        };
        let b = |change: (&str, Option<Value>)| {
            let mut fields = vec![
                ("key", Value::Int(2)),
                ("price", Value::Int(1)),
                ("qty", Value::Int(1)),
                ("tag", Value::Str("u".into())),
            ];
            fields.retain(|(name, _)| *name != change.0);
            if let Some(value) = change.1 {
                fields.push((change.0, value));
            }
            ev("B", &fields)
        };
        let woken = |event: Event| candidates(&mut filled(), &event).len();
        // A value for each: the plan narrows to key 2 and `lo` up to 1.
        assert_eq!(woken(b(("", None))), 2);
        // `qty` or `tag` missing, or `price` a string against numeric
        // bounds: the five runs of key 2 read it.
        assert_eq!(woken(b(("qty", None))), 5);
        assert_eq!(woken(b(("tag", None))), 5);
        assert_eq!(woken(b(("price", Some(Value::Str("1".into()))))), 5);
        assert_eq!(woken(b(("price", None))), 5);
        // A NaN compares false, with a value: nothing.
        assert_eq!(woken(b(("price", Some(Value::Float(f64::NAN))))), 0);
        // `key` missing: every run reads it.
        assert_eq!(woken(b(("key", None))), 20);
        // A `key` no filed one equals (a list) stops every run at the
        // equality, whatever comes after.
        let list = Value::array(vec![Value::Int(2)]);
        assert_eq!(woken(b(("key", Some(list.clone())))), 0);
        assert_eq!(
            woken(ev("B", &[("key", list), ("price", Value::Int(1))])),
            0
        );
    }

    #[test]
    fn bounds_of_both_kinds_wake_every_run_the_bucket_holds() {
        let nfa = seq(cref("name", CompareOp::Ge, "a", "from"));
        let mut index = RunIndex::new(&nfa, true).expect("plannable");
        for from in [
            Value::Str("b".into()),
            Value::Str("d".into()),
            Value::Int(1),
            Value::Int(2),
        ] {
            park(&mut index, run_after(&nfa, ev("A", &[("from", from)])));
        }
        // A string orders against two of them and not the other two: all
        // four judge it.
        assert_eq!(
            candidates(&mut index, &ev("B", &[("name", Value::Str("c".into()))])).len(),
            4
        );
        // Strings alone: a string looks up as planned.
        for from in ["b", "d", "f"] {
            park(
                &mut index,
                run_after(&nfa, ev("A", &[("from", Value::Str(from.into()))])),
            );
        }
        assert_eq!(
            candidates(&mut index, &ev("B", &[("name", Value::Str("e".into()))])).len(),
            2
        );
    }

    /// Two comparisons of the same field with the same earlier value exclude
    /// each other when no two values fit both, and only then; so do two
    /// conditions that hold one of them each.
    #[test]
    fn two_conditions_exclude_each_other_when_no_value_fits_both() {
        use varpulis_core::ast::{BinOp, Expr};
        use CompareOp::{Eq, Ge, Gt, Le, Lt, NotEq};
        /// After a step bound to `a`.
        fn exclude(one: &Predicate, other: &Predicate) -> bool {
            let before = ["a".to_string()];
            exclude_each_other(one, other, Earlier { before: &before })
        }
        let big = 1_i64 << 53;
        let values = [
            Value::Int(0),
            Value::Int(big),
            Value::Int(big + 1),
            Value::Float(big as f64),
            Value::Float(-0.0),
            Value::Float(0.5),
            Value::Float(f64::NAN),
            Value::Str("x".into()),
            Value::Str("y".into()),
            Value::Bool(true),
            Value::Null,
        ];
        let ops = [Eq, NotEq, Lt, Le, Gt, Ge];
        for (one, other) in ops.iter().flat_map(|one| ops.map(|other| (*one, other))) {
            let fits_both = values.iter().any(|v| {
                let both = |w| compare_values(v, w, one) && compare_values(v, w, other);
                values.iter().any(both)
            });
            let (one, other) = (cref("v", one, "a", "v"), cref("v", other, "a", "v"));
            assert_eq!(exclude(&one, &other), !fits_both, "{one:?}, {other:?}");
        }

        let times = |n| Expr::Binary {
            op: BinOp::Mul,
            left: Box::new(member("a", "v")),
            right: Box::new(Expr::Int(n)),
        };
        let below = expr_cmp(BinOp::Le, "v", times(2));
        let key = cref("k", Eq, "a", "k");
        // `a.v * 2 < v`, and in an `and`.
        let above = Predicate::Expr(Box::new(Expr::Binary {
            op: BinOp::Lt,
            left: Box::new(times(2)),
            right: Box::new(Expr::Ident("v".into())),
        }));
        assert!(exclude(&below, &above));
        assert!(exclude(
            &and(key.clone(), below.clone()),
            &and(above.clone(), key.clone())
        ));

        // Another field, another value, a part of an `or`, and a name no
        // step before binds, which reads the event.
        for of in [
            expr_cmp(BinOp::Gt, "w", times(2)),
            expr_cmp(BinOp::Gt, "v", times(3)),
            cref("v", Gt, "a", "v"),
            Predicate::Or(Box::new(above), Box::new(key)),
        ] {
            assert!(!exclude(&below, &of), "{of:?}");
        }
        assert!(!exclude(&cref("v", Le, "c", "v"), &cref("v", Gt, "c", "v")));
    }

    #[test]
    fn a_step_comparing_an_expression_is_planned_only_by_an_evaluator_that_reads_it() {
        use varpulis_core::ast::{BinOp, Expr};
        let nfa = seq(and(
            cref("key", CompareOp::Eq, "a", "key"),
            expr_cmp(
                BinOp::Gt,
                "price",
                Expr::Binary {
                    op: BinOp::Mul,
                    left: Box::new(member("a", "lo")),
                    right: Box::new(Expr::Int(2)),
                },
            ),
        ));
        assert!(RunIndex::new(&nfa, false).is_none());
        assert!(RunIndex::new(&nfa, true).is_some());
    }
}
