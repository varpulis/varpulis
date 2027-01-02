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
//! - an event ends no run at its state for not being the next one
//!   ([`State::strict`](crate::nfa::State::strict));
//! - its state has exactly one outgoing transition and no epsilon
//!   transition, to a plain (`Normal` or `Accept`, non-Kleene) step with an
//!   event type, so the event's type and that step's predicate decide alone
//!   whether the run can move; or to an `and`; or it is the state of an `and`,
//!   where an event is for the operands that take its type and that the run
//!   lacks;
//! - the run has no pending negation, whose event ends it, no closure under
//!   way, which takes events of its own, and is in no `or` family, which ends
//!   the others as one leaves the `or`: each can react to events that the step
//!   does not mention. Nor does it hold an event that waits in its `and` for a
//!   sibling;
//! - the values it is filed under are scalars the comparison understands.
//!
//! A step that compares nothing with an earlier event has its runs filed by its
//! type alone. A run in an `and` is filed by the operands that it has, and again
//! as it takes one: an event of a type wakes the runs that lack an operand that
//! takes it. These runs are filed once many are listed only
//! ([`crate::INDEX_BY_TYPE_ON_RUNS`]): an event of another type passes one over at
//! its type.
//!
//! Every other run stays in the engine's list and is visited as before. The
//! engine also keeps the index off when the shape of the whole pattern rules
//! it out (each state strict, global negations): see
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
//! So, while no budget runs out, what a condition counts does not depend on
//! the index (a run left behind spends nothing, not even the steps that a
//! comparison of two long texts takes):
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
use std::sync::Arc;

use chrono::{DateTime, Utc};
use rustc_hash::{FxHashMap, FxHasher};
use varpulis_core::ast::{BinOp, Expr, UnaryOp};
use varpulis_core::beside::{self, Time};
use varpulis_core::event::every_event_has;
use varpulis_core::validate::match_conditions::Tied;
use varpulis_core::{Event, Value};

use crate::clock::Timestamp;
use crate::interval_tree::{IntervalTree, Slot};
use crate::kept::Left;
use crate::nfa::{operand_names, Nfa, Place, StateType};
use crate::predicate::{compare_values, predicate_references_alias};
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
    /// What each side is declared to hold, if it is a time.
    declared: [Option<Time>; 2],
}

/// A field of a captured event, possibly combined with a number: what a
/// waiting run compares against.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CapturedRef {
    pub(crate) alias: String,
    pub(crate) field: String,
    arith: Option<Arith>,
}

impl CapturedRef {
    /// A field of an event at hand, under no alias.
    pub(crate) fn own(field: &str) -> Self {
        Self {
            alias: String::new(),
            field: field.to_string(),
            arith: None,
        }
    }

    /// The same field of the event under `alias`.
    pub(crate) fn under(&self, alias: &str) -> Self {
        Self {
            alias: alias.to_string(),
            ..self.clone()
        }
    }

    /// The value, computed exactly as the predicate computes it: a plain
    /// lookup as `eval_predicate` does it, arithmetic as the expression
    /// evaluator does it. `None` when the predicate would see no value, in
    /// which case the comparison has none for any event, and the run is not
    /// filed.
    fn value<'r>(&self, run: &'r Run) -> Option<Cow<'r, Value>> {
        self.of(run.captured.get(&self.alias)?)
    }

    /// [`CapturedRef::value`] where `event` is the one under the alias.
    pub(crate) fn of<'e>(&self, event: &'e Event) -> Option<Cow<'e, Value>> {
        self.from(event.get(&self.field)?)
    }

    /// Whether the value is that of the field as it is.
    #[inline]
    pub(crate) const fn is_the_field(&self) -> bool {
        self.arith.is_none()
    }

    /// The value, `base` being that of the field.
    #[inline]
    pub(crate) fn from<'e>(&self, base: &'e Value) -> Option<Cow<'e, Value>> {
        match &self.arith {
            None => Some(Cow::Borrowed(base)),
            Some(arith) => {
                let (left, right) = if arith.literal_first {
                    (&arith.literal, base)
                } else {
                    (base, &arith.literal)
                };
                apply_arith(arith, left, right)
            }
        }
    }

    /// The field in `event`, one of several of a type. Their fields come most often in one
    /// order, under names that they share: `last` is where the event before has it, if
    /// one does, and its name there.
    #[inline]
    pub(crate) fn field_of_the_next<'e>(
        &self,
        event: &'e Event,
        last: &mut (usize, &'e str),
    ) -> Option<&'e Value> {
        let (place, same) = *last;
        match event.data.get_index(place) {
            Some((name, value)) if std::ptr::eq(name.as_ref(), same) || **name == *self.field => {
                Some(value)
            }
            _ => {
                let (place, name, value) = event.data.get_full(self.field.as_str())?;
                *last = (place, name);
                Some(value)
            }
        }
    }
}

/// The expression evaluator's `+`, `-`, `*` and `/`, operation for operation, so
/// the bound the index computes is the bound the predicate compares against. A
/// float result that is not finite has no value, as in the evaluator
/// ([`varpulis_core::arith::finite`]): the run is not filed, and its predicate
/// judges each event.
fn apply_arith(arith: &Arith, left: &Value, right: &Value) -> Option<Cow<'static, Value>> {
    use varpulis_core::arith::finite;
    use Value::{Float, Int};
    let number = match (arith.op, left, right) {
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
        _ => return of_another_kind(arith, left, right),
    };
    number.map(Cow::Owned)
}

/// [`apply_arith`] on values that are not two numbers: a duration, a date, or a
/// text that a field declared so holds.
#[cold]
#[inline(never)]
fn of_another_kind(arith: &Arith, left: &Value, right: &Value) -> Option<Cow<'static, Value>> {
    let op = match arith.op {
        ArithOp::Add => BinOp::Add,
        ArithOp::Sub => BinOp::Sub,
        ArithOp::Mul => BinOp::Mul,
        ArithOp::Div => BinOp::Div,
    };
    let sum = beside::added_as_declared(op, [left, right], arith.declared);
    sum.unwrap_or_else(|| varpulis_core::arith::binary(op, left, right))
        .map(Cow::Owned)
}

/// `event.field == captured`.
#[derive(Debug, Clone)]
struct EqTerm {
    event_field: String,
    captured: CapturedRef,
    /// What a side of it is declared to hold, if it is a time.
    time: Option<Time>,
}

/// `value`, of a comparison of which a side is declared to hold a `time`, as the
/// index files it: a text as the milliseconds of the time that it writes, so that
/// two that `==` holds equal are filed under one, and in their order. Any other
/// value as it is.
fn as_filed(value: Cow<'_, Value>, time: Time) -> Cow<'_, Value> {
    match &*value {
        Value::Str(_) => time.milliseconds_of(&value).map_or(value, Cow::Owned),
        _ => value,
    }
}

/// Feed `hasher` the values the equalities `eq` compare with on `run`.
/// `false` when one has no value there, or one the index does not file.
#[inline]
fn hash_captured(eq: &[EqTerm], run: &Run, hasher: &mut FxHasher) -> bool {
    eq.iter().all(|term| {
        term.captured
            .value(run)
            .is_some_and(|value| match term.time {
                None => hash_eq_value(&value, hasher),
                Some(time) => hash_eq_value(&as_filed(value, time), hasher),
            })
    })
}

/// What an event gives the equalities of a step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Equal {
    /// A value for each, that a filed run can hold.
    Hashed,
    /// One that equals no filed run's (a list, a null): an equality is false for
    /// every run, and none reads further.
    ToNone,
    /// None for one of them, or a duration or a date, beside which `==` reads a
    /// number and a text: every run of the state compares it.
    ToEach,
}

/// Feed `hasher` the values `event` gives the equalities `eq`.
#[inline]
fn hash_read(eq: &[EqTerm], event: &Event, hasher: &mut FxHasher) -> Equal {
    let mut read = Equal::Hashed;
    for term in eq {
        let Some(value) = event.get(&term.event_field) else {
            return Equal::ToEach;
        };
        let mut hash = || match term.time {
            None => hash_eq_value(value, hasher),
            Some(time) => hash_eq_value(&as_filed(Cow::Borrowed(value), time), hasher),
        };
        if read == Equal::Hashed && !hash() {
            if is_time(value) {
                return Equal::ToEach;
            }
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
        let step = Place::step(plain_step(nfa, state)?);
        Self::at(nfa, step, expressions, before)
    }

    /// The same for the runs that wait for an event at `place`, or watch for what
    /// the step there, negated, forbids. `None` when it takes no event of one type.
    pub(crate) fn at(
        nfa: &Nfa,
        place: Place,
        expressions: bool,
        before: &[Vec<String>],
    ) -> Option<Self> {
        let (event_type, condition) = nfa.reads_at(place)?;
        let before = &before[place.state];
        let plan = condition.and_then(|of| {
            let operands = nfa.states[place.state].and_config.as_ref();
            let Some(((branch, _), config)) = place.option.zip(operands) else {
                return plan_condition(of, expressions, before);
            };
            plan_condition(of, expressions, &operand_names(before, config)[branch])
        });
        Some(Self {
            event_type: event_type.to_string(),
            eq: plan.map(|plan| plan.eq).unwrap_or_default(),
        })
    }

    /// Whether it compares nothing: every run finds every event.
    pub(crate) fn is_empty(&self) -> bool {
        self.eq.is_empty()
    }

    /// Whether the step takes events of type `ty`.
    pub(crate) fn takes(&self, ty: &str) -> bool {
        self.event_type == ty
    }

    /// Feed `hasher` what `run` is filed by. `false` when it cannot be.
    pub(crate) fn hash_run(&self, run: &Run, hasher: &mut FxHasher) -> bool {
        waits_for_its_step_alone(run) && self.hash_taken(run, hasher)
    }

    /// Feed `hasher` what the events that `run` took give the equalities. `false`
    /// when one of them has no value, or one that is not filed.
    pub(crate) fn hash_taken(&self, run: &Run, hasher: &mut FxHasher) -> bool {
        hash_captured(&self.eq, run, hasher)
    }

    /// Feed `hasher` what the runs `event` can be for are filed by.
    pub(crate) fn hash_event(&self, event: &Event, hasher: &mut FxHasher) -> Equal {
        hash_read(&self.eq, event, hasher)
    }

    /// Whether `run` is one to file, and `event` not one that finds it by what
    /// it is filed by.
    pub(crate) fn turns_down(&self, run: &Run, event: &Event) -> bool {
        let (mut filed, mut read) = (FxHasher::default(), FxHasher::default());
        self.hash_run(run, &mut filed)
            && !(self.takes(&event.event_type)
                && match self.hash_event(event, &mut read) {
                    Equal::Hashed => filed.finish() == read.finish(),
                    Equal::ToNone => false,
                    Equal::ToEach => true,
                })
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
    /// values, but for a duration or a date beside a text.
    ordering: bool,
    captured: CapturedRef,
    /// What a side of it is declared to hold, if it is a time.
    time: Option<Time>,
}

/// The most comparisons other than equalities a planned step may make: a
/// run keeps which of its bounds are strings in one `u64`.
const MAX_OTHER_TERMS: usize = 64;

/// How the runs waiting in one NFA state are filed. By nothing at all, the
/// default, they are one bucket, which an event of the type they wait for wakes.
#[derive(Debug, Clone, Default)]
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

impl StatePlan {
    /// Whether an event finds the runs filed here by a value, not by its type alone.
    fn by_value(&self) -> bool {
        !self.eq.is_empty() || self.range.is_some()
    }
}

/// Which runs an index files, of those that it can.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Files {
    /// Those that an event finds by a value.
    ByValue,
    /// Those as well that it finds by its type alone.
    All,
}

/// An `f64` that is never NaN and never `-0.0`, so `total_cmp` agrees with
/// the order of the predicates.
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

    /// The slots of the runs filed here with no ordered dimension, from the last
    /// that came, but for those that took the place of one that left.
    fn latest_first(&self) -> impl Iterator<Item = Slot> + '_ {
        let plain = match self {
            Self::One(slot) => std::slice::from_ref(slot),
            Self::Many(body) => &body.plain,
        };
        plain.iter().rev().copied()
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
    /// Its event-time deadline as it was filed ([`Filed::ends`]). An `and` that
    /// takes an event stamped before the run's first moves the run's own.
    end: Option<DateTime<Utc>>,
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

const fn is_time(value: &Value) -> bool {
    matches!(value, Value::Duration(_) | Value::Timestamp(_))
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
}

/// A state's map of buckets is not shrunk below this many entries' room.
const MIN_BUCKET_ROOM: usize = 64;

/// Runs filed by what they wait for.
#[derive(Debug)]
pub(crate) struct RunIndex {
    /// How each state's runs are filed, shared by every index of one engine
    /// (one per partition under `partition by`).
    plan: Arc<IndexPlan>,
    /// Which runs it files from now on: one that is filed stays until it moves.
    files: Files,
    /// Per NFA state: equality key -> bucket.
    buckets: Vec<FxHashMap<u64, Bucket>>,
    /// Per NFA state: the runs filed there, the kinds of their bounds, and
    /// their ends.
    filed: Vec<Filed>,
    slab: Vec<Option<Parked>>,
    free: Vec<Slot>,
    len: usize,
    /// Wall-clock deadlines, for processing-time expiry.
    deadlines: BTreeSet<(Timestamp, Slot)>,
    /// Reused between lookups.
    scratch: Vec<Slot>,
}

/// How the runs of each NFA state are filed, if they can be. Computed once
/// per engine from its NFA; every [`RunIndex`] of the engine reads it.
#[derive(Debug)]
pub(crate) struct IndexPlan {
    /// Per NFA state: how its runs are filed, if they can be.
    plans: Vec<Option<StatePlan>>,
    /// Event type -> the states whose runs wait for it, each with the operands
    /// that take it of the `and` that the runs there are in, a bit each: none
    /// where they are in no `and`.
    by_type: FxHashMap<String, Vec<(usize, u64)>>,
    /// The states whose runs an event finds by its type alone.
    by_type_alone: Vec<usize>,
    /// Whether an event finds the runs of some state by a value.
    pub(crate) by_value: bool,
}

impl IndexPlan {
    /// Plan every state of `nfa`. `None` when no state's runs can be filed,
    /// so an engine that cannot use the index does not carry one.
    ///
    /// `expressions`: whether comparisons written as expressions may be
    /// planned, which the engine's evaluator decides
    /// (`ExprEvaluator::indexable_comparisons`). Without it, the runs that wait
    /// for a step that compares an expression with an earlier event are filed by
    /// the step's type alone: what the comparison gives each run cannot be told
    /// from here.
    pub(crate) fn new(nfa: &Nfa, expressions: bool) -> Option<Arc<Self>> {
        let mut plans = Vec::with_capacity(nfa.states.len());
        let mut by_type: FxHashMap<String, Vec<(usize, u64)>> = FxHashMap::default();
        let before = crate::nfa::aliases_before(nfa);
        for state_id in 0..nfa.states.len() {
            match plan_state(nfa, state_id, expressions, &before) {
                Some((types, plan)) => {
                    for (event_type, operands) in types {
                        let states = by_type.entry(event_type).or_default();
                        states.push((state_id, operands));
                    }
                    plans.push(Some(plan));
                }
                None => plans.push(None),
            }
        }
        if by_type.is_empty() {
            return None;
        }
        let by_type_alone = |&state: &usize| plans[state].as_ref().is_some_and(|p| !p.by_value());
        let by_type_alone = (0..plans.len()).filter(by_type_alone).collect();
        let by_value = plans.iter().flatten().any(StatePlan::by_value);
        Some(Arc::new(Self {
            plans,
            by_type,
            by_type_alone,
            by_value,
        }))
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
            files: Files::All,
            slab: Vec::new(),
            free: Vec::new(),
            len: 0,
            deadlines: BTreeSet::new(),
            scratch: Vec::new(),
        }
    }

    /// Number of parked runs.
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// Which runs it files.
    pub(crate) const fn files(&self) -> Files {
        self.files
    }

    /// File these from now on.
    pub(crate) const fn file(&mut self, files: Files) {
        self.files = files;
    }

    /// Number of parked runs that an event finds by its type alone.
    pub(crate) fn by_type_alone(&self) -> usize {
        let states = self.plan.by_type_alone.iter();
        states.map(|&state| self.filed[state].runs).sum()
    }

    /// The parked runs, in no particular order.
    pub(crate) fn runs(&self) -> impl Iterator<Item = &Run> {
        self.slab.iter().flatten().map(|parked| &parked.run)
    }

    /// The parked runs, each after its slot.
    pub(crate) fn runs_by_slot(&self) -> impl Iterator<Item = (Slot, &Run)> {
        (0..)
            .zip(&self.slab)
            .filter_map(|(slot, parked)| Some((slot, &parked.as_ref()?.run)))
    }

    /// Whether the run numbered `seq` is at `slot`.
    pub(crate) fn is_at(&self, slot: Slot, seq: u64) -> bool {
        let parked = self.slab.get(slot as usize).and_then(Option::as_ref);
        parked.is_some_and(|parked| parked.run.seq == seq)
    }

    /// The parked run with the least `key` among those that are not `spared`, and the slot
    /// it is in.
    pub(crate) fn min_by_key_except<K: Ord>(
        &self,
        key: impl Fn(&Run) -> K,
        spared: impl Fn(&Run) -> bool,
    ) -> Option<(K, Slot)> {
        self.runs_by_slot()
            .filter(|(_, run)| !spared(run))
            .map(|(slot, run)| (key(run), slot))
            .min_by(|a, b| a.0.cmp(&b.0))
    }

    /// Take out the run at `slot`, as returned by [`RunIndex::min_by_key_except`]
    /// or [`RunIndex::candidates`].
    pub(crate) fn remove(&mut self, slot: Slot) -> Run {
        self.take(slot)
    }

    /// Where `run` would be filed, or `None` if it has to stay with the
    /// runs every event visits.
    ///
    /// A filed run leaves the index under the deadlines that it was filed
    /// under ([`RunIndex::remove`]). Only an `and` moves one, that of event
    /// time, as it takes an event stamped before the run's first
    /// (`advance::admit_event_time`): the run leaves with that event, and is
    /// filed again under its new end.
    pub(crate) fn key_for(&self, run: &Run) -> Option<ParkKey> {
        let plan = self.plan.plans.get(run.current_state)?.as_ref()?;
        if self.files == Files::ByValue && !plan.by_value() {
            return None;
        }
        let mut hasher = FxHasher::default();
        if !waits_for_its_step_alone(run) || !hash_captured(&plan.eq, run, &mut hasher) {
            return None;
        }
        // In an `and`, under the operands that it has.
        let in_and = run.and_state.as_ref().map(|and| and.matched());
        let eq_hash = in_and.unwrap_or_else(|| hasher.finish());

        // Each other comparison needs the run's side to have a value, and
        // an ordering one that orders: a number or a string. A run without
        // one would judge an event that reaches that comparison as one
        // without a value, whatever the event.
        let mut text_bounds = 0;
        let (mut lower, mut upper) = (None, None);
        for (at, term) in plan.others.iter().enumerate() {
            let mut value = term.captured.value(run)?;
            if !term.ordering {
                if is_time(&value) {
                    return None;
                }
                continue;
            }
            if let Some(time) = term.time {
                value = as_filed(value, time);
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
            end: event_time_deadline,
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
    /// Of the runs `left` here past their end, it wakes none that the event
    /// misses ([`Left`]).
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
        for &(state, operands) in states {
            let Some(plan) = self.plan.plans[state].as_ref() else {
                continue;
            };
            let filed = &self.filed[state];
            if filed.runs == 0 || refuses(state) {
                continue;
            }
            let buckets = &self.buckets[state];

            // In an `and`: the runs that lack one of these operands.
            if operands != 0 {
                let lack = buckets.iter().filter(|(has, _)| operands & !**has != 0);
                lack.for_each(|(_, bucket)| bucket.slots(&mut slots));
                continue;
            }

            // The equalities, read first.
            let mut hasher = FxHasher::default();
            match hash_read(&plan.eq, event, &mut hasher) {
                Equal::Hashed => {}
                Equal::ToNone => continue,
                Equal::ToEach => {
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
                    return !is_time(value);
                }
                let mut value = Cow::Borrowed(value);
                if let Some(time) = term.time {
                    value = as_filed(value, time);
                }
                let judged = orders(&value, filed.text[at], filed.runs);
                if plan
                    .range
                    .as_ref()
                    .is_some_and(|range| range.lower == Some(at) || range.upper == Some(at))
                {
                    range_value = Some(value);
                }
                judged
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
            match range_value.as_deref() {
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

    /// The states where a filed run waits for `event`: one that is not past
    /// its end, or one of those `left` there that the event finds ([`Left`]).
    /// None of those whose `within` ends before the event. With the state of
    /// an `and`, the operands that take its type and that such a run lacks, a
    /// bit each.
    pub(crate) fn filed_states<'a>(
        &'a self,
        event: &'a Event,
        left: Option<&'a Left<'a>>,
    ) -> impl Iterator<Item = (usize, u64)> + 'a {
        let states = self.plan.by_type.get(&*event.event_type);
        states
            .into_iter()
            .flatten()
            .filter_map(move |&(state, operands)| {
                if operands == 0 {
                    return self.one_waits(state, event, left).then_some((state, 0));
                }
                let lacked = self.lacked(state, operands, event, left);
                (lacked != 0).then_some((state, lacked))
            })
    }

    /// The operands, of `operands` of the `and` at `state`, that a run filed there
    /// lacks which waits for `event` ([`Self::filed_states`]).
    fn lacked(&self, state: usize, operands: u64, event: &Event, left: Option<&Left<'_>>) -> u64 {
        let waits = |slot: Slot| {
            let run = self.run(slot);
            !run.event_time_excludes(event.timestamp) && !left.is_some_and(|left| left.misses(run))
        };
        let mut lacked = 0;
        for (has, bucket) in &self.buckets[state] {
            let more = operands & !has & !lacked;
            if more != 0 && bucket.latest_first().any(waits) {
                lacked |= more;
            }
        }
        lacked
    }

    /// Whether a run filed at `state`, whose step takes events of the type of
    /// `event`, waits for it ([`Self::filed_states`]).
    fn one_waits(&self, state: usize, event: &Event, left: Option<&Left<'_>>) -> bool {
        let filed = &self.filed[state];
        let Some(&(end, _)) = filed.ends.last() else {
            return filed.runs > 0;
        };
        if filed.runs > filed.ends.len() {
            return true;
        }
        // They are all over for the event, stamped past the `within` of each.
        if event.timestamp > end {
            return false;
        }
        let Some(left) = left.filter(|left| left.is_passed(end)) else {
            return true;
        };
        // They are all past their end.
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
            // Its values tell none apart. As a rule the last to end is found, or
            // none; one that waits longer, for how late its events came
            // (`Run::late`), can be before it.
            Equal::Hashed | Equal::ToEach => {
                let in_time = filed.ends.range((event.timestamp, 0)..).rev();
                in_time.map(|&(_, slot)| slot).any(found)
            }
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

    /// Drop the runs that end before the time `by` gives for their state
    /// (`Run::is_timed_out_event_time`), each handed to `expired` first: state by
    /// state, the first to end first.
    pub(crate) fn expire_event_time(
        &mut self,
        by: impl Fn(usize) -> DateTime<Utc>,
        mut expired: impl FnMut(Run),
    ) -> usize {
        let mut count = 0;
        for state in 0..self.filed.len() {
            let watermark = by(state);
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

    /// The parked runs that end before the time `by` gives for their state, each
    /// after its slot.
    pub(crate) fn passed_by(
        &self,
        by: impl Fn(usize) -> DateTime<Utc>,
    ) -> impl Iterator<Item = (Slot, &Run)> {
        let states = self.filed.iter().enumerate();
        let passed = states.flat_map(move |(state, filed)| filed.ends.range(..(by(state), 0)));
        passed.map(|&(_, slot)| (slot, self.run(slot)))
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

        // The run leaves under the deadlines it was filed under (see
        // `RunIndex::key_for`).
        if let Some(deadline) = parked.run.deadline {
            let found = self.deadlines.remove(&(deadline, slot));
            debug_assert!(found, "a filed run's deadline moved while it was filed");
        }
        if let Some(deadline) = parked.end {
            let ends = &mut self.filed[parked.state].ends;
            let found = ends.remove(&(deadline, slot));
            debug_assert!(found, "a filed run has the end it was filed under");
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
pub(crate) struct Comparison<'p> {
    pub(crate) field: &'p str,
    pub(crate) op: CompareOp,
    pub(crate) captured: CapturedRef,
    /// The time that the field is declared to hold, and that what it is compared with
    /// is: one, where the two are.
    pub(crate) declared: [Option<Time>; 2],
}

impl Comparison<'_> {
    /// What a side of it is declared to hold, if it is a time.
    fn time(&self) -> Option<Time> {
        self.declared[0].or(self.declared[1])
    }
}

/// Where a step reads a conjunct of its condition: see [`in_reading_order`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Reading {
    /// Whether the stream the step names lets the event through
    /// ([`Predicate::LetThrough`]).
    LetThrough,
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
    if matches!(conjunct, Predicate::LetThrough(_)) {
        return Reading::LetThrough;
    }
    match comparison(conjunct, step) {
        Some(Comparison {
            op: CompareOp::Eq, ..
        }) => Reading::Equality,
        Some(_) => Reading::Comparison,
        None => Reading::Rest,
    }
}

/// A step's condition in the order the engine reads it: whether the stream
/// it names lets the event through ([`Predicate::LetThrough`]), then its
/// equalities with fields of the run's earlier events, then its other
/// comparisons with them, then the rest, each group in the order written.
/// A conjunct is read only while the ones before it hold. The parts that
/// read the event alone, the stream's answer and those of the rest that
/// name no earlier step, give every run the same verdict: the engine
/// reads them once per event, before any run, in this order, and each run
/// reads what is left (`crate::event_parts`).
///
/// So, while no budget runs out, what a run's condition counts does not
/// depend on which runs an event visits. The stream's answer counts nothing
/// at the step, and the other parts read once per event count once. The rest
/// is read only by a run whose comparisons all hold, which the predicate
/// index always hands back, and the comparisons themselves leave no value
/// out.
///
/// A comparison with an earlier event names the alias of a step before this
/// one (`step`), as the evaluator reads that name: it finds there the event
/// a run captured. Any other `name.field` reads the event, and the conjunct
/// is among the rest.
///
/// The groups are fixed by the condition and the steps before it, whatever
/// evaluator the engine has. A condition that is not a conjunction is
/// returned as it is.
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
    match predicate {
        Predicate::And(left, right) => {
            take_conjuncts(*left, out, step);
            take_conjuncts(*right, out, step);
        }
        other => out.push((reading(&other, step), other)),
    }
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
        others.iter().any(|b| {
            let alike = a.field == b.field && a.captured == b.captured && a.time() == b.time();
            alike && !both_hold(a.op, b.op)
        })
    })
}

/// Whether `condition` reads of the event under `alias` nothing but fields that are
/// `tied`, each compared as it is with a field of the event at hand. It holds then for
/// an event whichever of those of the closure is under the alias.
pub(crate) fn compares_only(condition: &Predicate, alias: &str, tied: &Tied) -> bool {
    let mut parts = Vec::new();
    collect_conjuncts(condition, &mut parts);
    let before = &[alias.to_string()];
    parts.retain(|part| predicate_references_alias(part, alias));
    parts.into_iter().all(|part| {
        comparison(part, Earlier { before }).is_some_and(|compared| {
            let (with, as_a_time) = (compared.captured, compared.declared[1].is_some());
            with.arith.is_none() && tied.has(&with.field, as_a_time)
        })
    })
}

/// Whether `condition` reads of the event under `alias` nothing but fields that are
/// `tied`, in whatever form: it says one thing of all the events of the closure.
pub(crate) fn reads_only(condition: &Predicate, alias: &str, tied: &Tied) -> bool {
    match condition {
        Predicate::CompareRef {
            ref_alias,
            ref_field,
            ..
        } => ref_alias != alias || tied.has(ref_field, false),
        Predicate::And(left, right) | Predicate::Or(left, right) => {
            reads_only(left, alias, tied) && reads_only(right, alias, tied)
        }
        Predicate::Not(inner) => reads_only(inner, alias, tied),
        Predicate::OfTimes {
            comparison,
            declared,
        } => match &**comparison {
            Predicate::CompareRef { ref_field, .. }
                if tied.has(ref_field, declared[1].is_some()) =>
            {
                true
            }
            comparison => reads_only(comparison, alias, tied),
        },
        Predicate::Expr(expr) => {
            let mut only = true;
            expr.alias_reads_of_times(alias, &mut |field, as_a_time| {
                only &= field.is_some_and(|field| tied.has(field, as_a_time));
            });
            only
        }
        Predicate::Compare { .. } | Predicate::LetThrough(_) => true,
    }
}

/// The comparisons of `condition` with fields of earlier events (`step`): each
/// field of the event they compare, how, and what with. `expressions` as for
/// [`IndexPlan::new`].
pub(crate) fn compared_with<'p>(
    condition: &'p Predicate,
    step: Earlier<'_>,
    expressions: bool,
) -> Vec<Comparison<'p>> {
    let mut parts = Vec::new();
    collect_conjuncts(condition, &mut parts);
    parts.retain(|part| expressions || !matches!(part, Predicate::Expr(_)));
    let compared = parts.into_iter().filter_map(|part| comparison(part, step));
    compared.collect()
}

/// [`compared_with`], up to the first part that is no such comparison, but for the
/// answer of the stream that the step names: what a condition in its reading order
/// ([`in_reading_order`]) reads of a run first.
pub(crate) fn compared_first<'p>(
    condition: &'p Predicate,
    step: Earlier<'_>,
    expressions: bool,
) -> Vec<Comparison<'p>> {
    let mut parts = Vec::new();
    collect_conjuncts(condition, &mut parts);
    parts.retain(|part| !matches!(part, Predicate::LetThrough(_)));
    let compared = parts.into_iter().map_while(|part| {
        let read = expressions || !matches!(part, Predicate::Expr(_));
        read.then(|| comparison(part, step)).flatten()
    });
    compared.collect()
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
    // Two sides that are declared to hold two kinds are read as two.
    let of_one_kind = |declared: &[Option<Time>; 2]| match declared {
        [Some(one), Some(other)] if one != other => None,
        declared => Some(*declared),
    };
    match conjunct {
        Predicate::OfTimes {
            comparison: of,
            declared,
        } => Some(Comparison {
            declared: of_one_kind(declared)?,
            ..comparison(of, step)?
        }),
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
            declared: [None, None],
        }),
        Predicate::Expr(expr) => {
            let (expr, [of_left, of_right]) = match expr.as_ref() {
                Expr::OfTimes {
                    operation,
                    declared,
                } => (operation.as_ref(), of_one_kind(declared)?),
                expr => (expr, [None, None]),
            };
            let Expr::Binary { op, left, right } = expr else {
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
                    declared: [of_left, of_right],
                }),
                (other, Expr::Ident(field)) if !every_event_has(field) => Some(Comparison {
                    field,
                    op: flip(op),
                    captured: captured_term(other, step)?,
                    declared: [of_right, of_left],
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
        // step before this one binds reads the event. Without a member, it is
        // the captured event itself.
        let is_a_field = !(member.is_empty() || member == "LEN" || every_event_has(member));
        if !is_a_field || alias == "$" || !step.reads(alias) {
            return None;
        }
        Some((alias.clone(), member.clone()))
    };
    let number = |e: &Expr| match e.literal() {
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
    let (expr, declared) = match expr {
        Expr::OfTimes {
            operation,
            declared,
        } => (operation.as_ref(), *declared),
        expr => (expr, [None, None]),
    };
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
            declared,
        }),
    })
}

/// Whether the step `run` waits for decides alone what an event does to it,
/// where that step is a plain one ([`plain_step`]), or the operands of an `and`
/// that it lacks: it watches no absence, holds no event that waits in the `and`,
/// is in no closure, and follows no alternative of an `or`, where the member of
/// its family that leaves the `or` first ends it.
fn waits_for_its_step_alone(run: &Run) -> bool {
    !run.invalidated
        && run.pending_negations.is_empty()
        && (run.and_state.as_ref()).is_none_or(|and| and.waiting.is_empty())
        && run.kleene_capture.is_none()
        && run.or_families.is_empty()
}

/// The state of the step, or of the `and`, that alone follows a step of one event
/// or the `and` that joins at `state_id`.
pub(crate) fn step_or_and(nfa: &Nfa, state_id: usize) -> Option<usize> {
    let and = |next: &usize| nfa.states[*next].and_config.is_some();
    plain_step(nfa, state_id).or_else(|| only_next(nfa, state_id).filter(and))
}

/// The one state that follows a step of one event, or the join of an `and`, at
/// `state_id`, where nothing but an event for it moves or ends a run
/// ([`State::strict`](crate::nfa::State::strict)).
fn only_next(nfa: &Nfa, state_id: usize) -> Option<usize> {
    let state = &nfa.states[state_id];
    if state.state_type != StateType::Normal
        || state.self_loop
        || !state.epsilon_transitions.is_empty()
        || state.and_config.is_some()
        || state.negation_info.is_some()
        || state.strict
    {
        return None;
    }
    let [next_id] = state.transitions[..] else {
        return None;
    };
    Some(next_id)
}

/// The one step the runs waiting in `state_id` can take next, when an event's
/// type and that step's condition decide alone whether the event moves them.
pub(crate) fn plain_step(nfa: &Nfa, state_id: usize) -> Option<usize> {
    let next_id = only_next(nfa, state_id)?;
    let next = &nfa.states[next_id];
    if !matches!(next.state_type, StateType::Normal | StateType::Accept)
        || next.self_loop
        || next.and_config.is_some()
        || next.negation_info.is_some()
    {
        return None;
    }
    next.event_type.is_some().then_some(next_id)
}

/// How runs waiting in `state_id` can be filed, and the event types they wait
/// for, each with the operands that take it of the `and` they are in, a bit
/// each; `None` when they cannot be. Where the step compares nothing with an
/// earlier event, or nothing that finds a run, they are filed by that type
/// alone, and where an `and` follows, by those of its operands.
fn plan_state(
    nfa: &Nfa,
    state_id: usize,
    expressions: bool,
    before: &[Vec<String>],
) -> Option<(Vec<(String, u64)>, StatePlan)> {
    let state = &nfa.states[state_id];
    if let Some(config) = state.and_config.as_ref().filter(|_| !state.strict) {
        return Some((config.types()?, StatePlan::default()));
    }
    let next_id = step_or_and(nfa, state_id)?;
    if let Some(config) = &nfa.states[next_id].and_config {
        let types = config.types()?.into_iter().map(|(ty, _)| (ty, 0));
        return Some((types.collect(), StatePlan::default()));
    }
    let (event_type, condition) = nfa.states[next_id].reads()?;
    let plan = condition.and_then(|of| plan_condition(of, expressions, &before[next_id]));
    Some((vec![(event_type.to_string(), 0)], plan.unwrap_or_default()))
}

/// How the runs that `condition` judges can be filed by the values that it compares
/// with, `before` being the aliases that it reads an earlier event under; `None` when
/// none finds a run.
fn plan_condition(
    condition: &Predicate,
    expressions: bool,
    before: &[String],
) -> Option<StatePlan> {
    let mut conjuncts = Vec::new();
    collect_conjuncts(condition, &mut conjuncts);

    let mut eq = Vec::new();
    let mut others = Vec::new();
    let mut ranges: Vec<RangePlan> = Vec::new();
    for conjunct in conjuncts {
        let Some(compared) = comparison(conjunct, Earlier { before }) else {
            continue;
        };
        let time = compared.time();
        let Comparison {
            field,
            op,
            captured,
            ..
        } = compared;
        if !expressions && matches!(conjunct, Predicate::Expr(_)) {
            return None;
        }
        let is_lower = match op {
            CompareOp::Eq => {
                eq.push(EqTerm {
                    event_field: field.to_string(),
                    captured,
                    time,
                });
                continue;
            }
            CompareOp::NotEq => {
                others.push(OtherTerm {
                    event_field: field.to_string(),
                    ordering: false,
                    captured,
                    time,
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
            time,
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
    Some(StatePlan { eq, range, others })
}

/// The top-level conjuncts of `predicate`: a run that satisfies it satisfies
/// each of them, so any one can narrow the search.
pub(crate) fn collect_conjuncts<'p>(predicate: &'p Predicate, out: &mut Vec<&'p Predicate>) {
    match predicate {
        Predicate::And(left, right) => {
            collect_conjuncts(left, out);
            collect_conjuncts(right, out);
        }
        other => out.push(other),
    }
}

/// Feed `value` to `hasher`: two values that `==` holds equal hash alike.
/// `false` for the kinds the index does not file.
pub(crate) fn hash_eq_value(value: &Value, hasher: &mut FxHasher) -> bool {
    let filed = matches!(
        value,
        Value::Str(_) | Value::Int(_) | Value::Float(_) | Value::Bool(_)
    );
    if filed {
        value.hash(hasher);
    }
    filed
}

/// `value` as an ordered-set key, for the kinds `<` and `>` compare. An
/// integer is filed as the float nearest to it, which keeps the order of the
/// numbers: an inclusive search cannot miss, and the condition tells the rest.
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
    use crate::and_op::{AndState, WaitingEvent};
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

    /// An operand of an `and` is filed as a step is, by what its `where` compares
    /// with the steps before the `and` and with its siblings: a run finds nothing by
    /// it until it has taken the events of these.
    #[test]
    fn an_operand_is_filed_by_the_steps_before_and_its_siblings() {
        let of = |ty: &str, predicate| {
            Box::new(SasePattern::Event {
                event_type: ty.into(),
                predicate,
                alias: Some(ty.to_lowercase()),
            })
        };
        let condition = and(
            cref("k", CompareOp::Eq, "x", "k"),
            cref("j", CompareOp::Eq, "a", "j"),
        );
        let either = SasePattern::And(of("A", None), of("B", Some(condition)));
        let nfa = NfaCompiler::new().compile(&SasePattern::Seq(vec![*of("X", None), either]));
        let state = nfa.states.iter().find(|state| state.and_config.is_some());
        let state = state.unwrap().id;
        let at = |branch: usize| {
            let place = Place::option(state, (branch, 0));
            Lookup::at(&nfa, place, true, &crate::nfa::aliases_before(&nfa)).unwrap()
        };
        assert!(at(0).takes("A") && at(0).is_empty());

        let of_b = at(1);
        let hash_of = |k: i64, j: i64| {
            let (event, mut hasher) = (
                ev("B", &[("k", Value::Int(k)), ("j", Value::Int(j))]),
                FxHasher::default(),
            );
            assert!(matches!(
                of_b.hash_event(&event, &mut hasher),
                Equal::Hashed
            ));
            hasher.finish()
        };
        let mut run = Run::new(state);
        let of_x = ev("X", &[("k", Value::Int(1))]);
        run.captured.insert("x".into(), Arc::new(of_x));
        assert!(!of_b.hash_taken(&run, &mut FxHasher::default()));
        let of_a = ev("A", &[("j", Value::Int(2))]);
        run.captured.insert("a".into(), Arc::new(of_a));
        let mut hasher = FxHasher::default();
        assert!(of_b.takes("B") && of_b.hash_taken(&run, &mut hasher));
        let found = hasher.finish();
        assert_eq!(found, hash_of(1, 2));
        assert!(found != hash_of(2, 2) && found != hash_of(1, 1));
    }

    /// Whether the runs that wait for a step of `nfa` are filed by its type alone.
    fn by_the_type_alone(nfa: &Nfa, expressions: bool) -> bool {
        let plan = IndexPlan::new(nfa, expressions).expect("a plain step");
        let mut plans = plan.plans.iter().flatten();
        plans.all(|plan| plan.eq.is_empty() && plan.range.is_none() && plan.others.is_empty())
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
        assert!(by_the_type_alone(&nfa, false));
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
            assert!(by_the_type_alone(&nfa, true));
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

        let float = |a: f64, b: f64| given(ArithOp::Mul, Value::Float(a), Value::Float(b));
        assert_eq!(float(1.0e200, 1.0e200), None);
        assert_eq!(float(1.0e200, 2.0), Some(Value::Float(2.0e200)));
        let int = given(ArithOp::Mul, Value::Int(10), Value::Float(f64::MAX));
        assert_eq!(int, None);
        let small = Value::Float(1.0e-300);
        assert_eq!(given(ArithOp::Div, Value::Float(1.0e300), small), None);
    }

    /// `a.f op literal`, for a field that the program does not declare.
    fn given(op: ArithOp, field: Value, literal: Value) -> Option<Value> {
        let arith = Arith {
            op,
            literal,
            literal_first: false,
            declared: [None, None],
        };
        apply_arith(&arith, &field, &arith.literal).map(Cow::into_owned)
    }

    /// A bound that is a sum of a duration or a date is what the evaluator adds.
    #[test]
    fn a_bound_after_a_time() {
        const S: u64 = 1_000_000_000;
        let after = |field| given(ArithOp::Add, field, Value::Int(500));
        assert_eq!(after(Value::Duration(2 * S)), Some(Value::Int(2500)));
        let date = |ns: u64| Value::Timestamp(ns as i64);
        assert_eq!(after(date(2 * S)), Some(date(2 * S + S / 2)));
        assert_eq!(after(Value::str("2s")), None);
        assert_eq!(given(ArithOp::Mul, date(S), Value::Int(2)), None);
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
                Woken::Filed(slot) | Woken::Kept(slot) => index.remove(slot),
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
    fn an_int_and_a_float_find_each_other() {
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
            index.expire_event_time(|_| base + chrono::Duration::seconds(4), drop),
            4
        );
        assert_eq!(index.len(), 6);
        assert!(candidates(&mut index, &ev("B", &[("key", Value::Int(2))])).is_empty());
        assert_eq!(
            candidates(&mut index, &ev("B", &[("key", Value::Int(7))])).len(),
            1
        );
    }

    /// An order between two fields declared dates finds the runs by the dates that their
    /// texts write, whichever way each is written.
    #[test]
    fn an_order_of_declared_dates_finds_the_runs_by_their_dates() {
        let later = Predicate::OfTimes {
            comparison: Box::new(cref("at", CompareOp::Gt, "a", "at")),
            declared: [Some(Time::Date); 2],
        };
        let nfa = seq(later);
        let mut index = RunIndex::new(&nfa, true).expect("plannable");
        let dates = [
            Value::str("2026-01-01T00:00:00Z"),
            Value::str("2026-01-02"),
            Value::str("2026-01-03T09:00:00+09:00"),
            Value::Int(1_767_484_800_000),
            Value::str("2026-01-05T00:00:00.000Z"),
            Value::str("2026-01-06"),
        ];
        for at in dates {
            park(&mut index, run_after(&nfa, ev("A", &[("at", at)])));
        }
        // The fourth is the date of the event: the bound itself is found, and refused.
        let fourth = Value::str("2026-01-04T02:00:00+02:00");
        let hit = candidates(&mut index, &ev("B", &[("at", fourth)]));
        assert_eq!(hit.len(), 4);
        assert_eq!(index.len(), 2);
    }

    #[test]
    fn what_a_stream_answers_files_no_run() {
        assert!(by_the_type_alone(&seq(Predicate::LetThrough(0)), true));
        // Beside a comparison of the step's own, that one files runs.
        let nfa = seq(and(
            Predicate::LetThrough(0),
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
        assert!(by_the_type_alone(&seq(on_its_own()), true));
        // A disjunction cannot be narrowed by either side.
        let either = Predicate::Or(
            Box::new(cref("k", CompareOp::Eq, "a", "k")),
            Box::new(cref("j", CompareOp::Eq, "a", "j")),
        );
        assert!(by_the_type_alone(&seq(either), true));
        // Inequality says nothing about where to look.
        let other = cref("k", CompareOp::NotEq, "a", "k");
        assert!(by_the_type_alone(&seq(other), true));
        assert!(!by_the_type_alone(
            &seq(cref("k", CompareOp::Eq, "a", "k")),
            true
        ));
    }

    /// A condition that reads the event alone.
    fn on_its_own() -> Predicate {
        Predicate::Compare {
            field: "x".into(),
            op: CompareOp::Eq,
            value: Value::Int(1),
        }
    }

    /// The runs that wait for a step that finds none of them by a value are all woken
    /// by an event of its type, whatever it carries, and by no other.
    #[test]
    fn a_step_that_compares_nothing_wakes_its_runs_by_its_type() {
        let other = cref("k", CompareOp::NotEq, "a", "k");
        for condition in [on_its_own(), other, Predicate::LetThrough(0)] {
            let nfa = seq(condition);
            let mut index = RunIndex::new(&nfa, true).expect("a plain step");
            for k in 0..5 {
                let run = run_after(&nfa, ev("A", &[("k", Value::Int(k % 2))]));
                park(&mut index, run);
            }
            // One that has no value to compare is filed as the others.
            park(&mut index, run_after(&nfa, ev("A", &[])));
            for ty in ["A", "C"] {
                assert!(candidates(&mut index, &ev(ty, &[("k", Value::Int(1))])).is_empty());
            }
            assert_eq!(candidates(&mut index, &ev("B", &[])).len(), 6);
            assert_eq!(index.len(), 0);
        }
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

        // A disjunction is not taken apart. The answer of the stream the step
        // names is read first, wherever it is written.
        let either = Predicate::Or(Box::new(rest.clone()), Box::new(key.clone()));
        assert_eq!(reading_order(either.clone()), written(&[&either]));
        let through = Predicate::LetThrough(0);
        assert_eq!(reading_order(through.clone()), written(&[&through]));
        assert_eq!(
            reading_order(chain(vec![through.clone(), rest.clone(), key.clone()])),
            written(&[&through, &key, &rest])
        );
        assert_eq!(
            reading_order(chain(vec![rest.clone(), above.clone(), through.clone()])),
            written(&[&through, &above, &rest])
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
        assert!(by_the_type_alone(&nfa, false));
        assert!(!by_the_type_alone(&nfa, true));
    }

    fn on(ty: &str) -> SasePattern {
        SasePattern::Event {
            event_type: ty.into(),
            predicate: None,
            alias: Some(ty.to_lowercase()),
        }
    }

    fn both(one: SasePattern, other: SasePattern) -> SasePattern {
        SasePattern::And(Box::new(one), Box::new(other))
    }

    fn state_of_the_and(nfa: &Nfa) -> usize {
        let and = |state: &usize| nfa.states[*state].and_config.is_some();
        (0..nfa.states.len()).find(and).expect("an `and`")
    }

    /// A run in the `and` at `state` that has taken the operands of `has`, a bit each.
    fn run_that_has(state: usize, has: u64) -> Run {
        let mut run = Run::new(state);
        let mut and = AndState::new();
        and.completed = (0..4).map(|at| has & (1 << at) != 0).collect();
        run.and_state = Some(Box::new(and));
        run
    }

    /// The sets of operands of the runs that `event` wakes, which stay filed.
    fn woken_sets(index: &mut RunIndex, event: &Event) -> Vec<u64> {
        let mut woken = Vec::new();
        index.candidates(event, |_| false, None, &mut woken);
        let mut sets: Vec<u64> = woken
            .into_iter()
            .map(|(_, at)| match at {
                Woken::Filed(slot) | Woken::Kept(slot) => {
                    index.run(slot).and_state.as_ref().unwrap().matched()
                }
            })
            .collect();
        sets.sort_unstable();
        sets
    }

    /// A run in an `and` is woken by the types of the operands that it lacks, whichever
    /// it has taken: of three and four operands, where one takes two types and where
    /// two take one.
    #[test]
    fn a_run_in_an_and_is_woken_by_the_operands_that_it_lacks() {
        let either = SasePattern::Or(Box::new(on("A")), Box::new(on("D")));
        let again = SasePattern::Event {
            event_type: "A".into(),
            predicate: None,
            alias: Some("again".into()),
        };
        // The operands, and those of them that take `A`, `B`, `C` and `D`.
        let rows = [
            (vec![on("A"), on("B")], [1, 2, 0, 0]),
            (vec![on("A"), on("B"), on("C")], [1, 2, 4, 0]),
            (vec![either, on("B"), on("C")], [1, 2, 4, 1]),
            (vec![on("A"), again, on("B"), on("C")], [3, 4, 8, 0]),
            (vec![on("A"), on("B"), on("C"), on("D")], [1, 2, 4, 8]),
        ];
        for (operands, takes) in rows {
            let full = (1u64 << operands.len()) - 1;
            let pattern = operands.into_iter().reduce(both).unwrap();
            let nfa = NfaCompiler::new().compile(&pattern);
            let state = state_of_the_and(&nfa);
            let mut index = RunIndex::new(&nfa, true).expect("an `and`");
            for has in 0..full {
                park(&mut index, run_that_has(state, has));
            }
            for (ty, taking) in ["A", "B", "C", "D", "X"]
                .into_iter()
                .zip(takes.into_iter().chain([0]))
            {
                let event = ev(ty, &[]);
                let which = format!("{pattern:?}: {ty}");
                let lack: Vec<u64> = (0..full).filter(|has| taking & !has != 0).collect();
                assert_eq!(woken_sets(&mut index, &event), lack, "{which}");
                let filed: Vec<_> = index.filed_states(&event, None).collect();
                let expected: Vec<_> = (taking != 0)
                    .then_some((state, taking))
                    .into_iter()
                    .collect();
                assert_eq!(filed, expected, "{which}");
            }
        }
    }

    /// The operands that a filed `and` is said to wait for are those that a run lacks
    /// which the event is not too late for.
    #[test]
    fn an_and_waits_for_no_operand_of_a_run_that_has_ended() {
        let nfa = NfaCompiler::new().compile(&both(on("A"), both(on("B"), on("C"))));
        let state = state_of_the_and(&nfa);
        let mut index = RunIndex::new(&nfa, true).expect("an `and`");
        let mut at = ev("B", &[]);
        at.timestamp = chrono::DateTime::from_timestamp(100, 0).unwrap();
        // One has `A` and has ended, one has `B` and has not.
        for (has, end) in [(1, 99), (2, 100)] {
            let mut run = run_that_has(state, has);
            run.event_time_deadline = chrono::DateTime::from_timestamp(end, 0);
            park(&mut index, run);
        }
        assert_eq!(index.filed_states(&at, None).count(), 0);
        at.event_type = "A".into();
        assert_eq!(
            index.filed_states(&at, None).collect::<Vec<_>>(),
            [(state, 1)]
        );
    }

    /// A run that holds an event of its `and` for a sibling stays in the list.
    #[test]
    fn a_run_with_an_event_that_waits_is_not_filed() {
        let nfa = NfaCompiler::new().compile(&both(on("A"), on("B")));
        let index = RunIndex::new(&nfa, true).expect("an `and`");
        let mut run = run_that_has(state_of_the_and(&nfa), 1);
        assert!(index.key_for(&run).is_some());
        run.and_state.as_mut().unwrap().waiting.push(WaitingEvent {
            had_taken: None,
            event: Arc::new(ev("B", &[])),
            options: vec![(1, 0)],
            place: 1,
        });
        assert!(index.key_for(&run).is_none());
    }

    /// An `and` that takes an event stamped before its run's first moves the run's end
    /// while the run is judged in its slot: it leaves under the end it was filed under.
    #[test]
    fn a_run_whose_end_moved_leaves_under_the_one_it_was_filed_under() {
        let nfa = NfaCompiler::new().compile(&both(on("A"), on("B")));
        let state = state_of_the_and(&nfa);
        let mut index = RunIndex::new(&nfa, true).expect("an `and`");
        let mut run = run_that_has(state, 1);
        run.event_time_deadline = chrono::DateTime::from_timestamp(100, 0);
        park(&mut index, run);
        let mut woken = Vec::new();
        index.candidates(&ev("B", &[]), |_| false, None, &mut woken);
        let (Woken::Filed(slot) | Woken::Kept(slot)) = woken[0].1;
        index.run_mut(slot).event_time_deadline = chrono::DateTime::from_timestamp(50, 0);
        let run = index.remove(slot);
        assert_eq!(index.filed[state].ends.len(), 0);
        park(&mut index, run);
        assert_eq!(
            index.first_deadline(),
            chrono::DateTime::from_timestamp(50, 0)
        );
    }

    /// A run that waits before an `and` is woken by the types of its operands.
    #[test]
    fn a_step_before_an_and_wakes_its_runs_by_the_types_of_the_operands() {
        let nfa =
            NfaCompiler::new().compile(&SasePattern::Seq(vec![on("X"), both(on("A"), on("B"))]));
        let state = nfa.states[nfa.start_state].transitions[0];
        for (ty, waits) in [("A", true), ("B", true), ("C", false), ("X", false)] {
            let mut index = RunIndex::new(&nfa, true).expect("a step before an `and`");
            park(&mut index, run_after(&nfa, ev("X", &[])));
            let event = ev(ty, &[]);
            let filed: Vec<_> = index.filed_states(&event, None).collect();
            let expected: Vec<_> = waits.then_some((state, 0)).into_iter().collect();
            assert_eq!(filed, expected, "{ty}");
            assert_eq!(
                candidates(&mut index, &event).len(),
                usize::from(waits),
                "{ty}"
            );
        }
    }
}
