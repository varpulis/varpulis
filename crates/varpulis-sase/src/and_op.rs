//! AND operator state tracking (AND-01)

use std::cell::Cell;
use std::sync::{Arc, Once};

use chrono::{DateTime, Utc};
use rustc_hash::FxHashMap;
use varpulis_core::{beside, Event, Value};

use super::nfa::{operand_aliases, operand_names};
use super::open_closure::HadTaken;
use super::predicate::{are_equal, note_without_value};
use super::run_index::{compared_with, CapturedRef, Earlier};
use super::types::{CompareOp, Predicate, SharedEvent};
use super::ExprEvaluator;
use crate::ahead::When;

thread_local! {
    /// Set when a run lets go, at the cap, of an event that an operand of its
    /// AND could still take. The engine reads and clears it once per event
    /// (`SaseEngine::total_and_events_evicted`).
    static EVICTED: Cell<bool> = const { Cell::new(false) };
}

/// A run let go of a waiting event at the cap.
pub(crate) fn note_evicted() {
    EVICTED.with(|c| c.set(true));
}

/// Whether a run let go of a waiting event at the cap since the last call,
/// and clear it.
pub(crate) fn take_evicted() -> bool {
    EVICTED.with(|c| c.replace(false))
}

/// One event an AND branch accepts: `A where x > 1 as a`. A branch made of
/// an `or` (`(A as e or B as e) and C`) has one option per alternative.
#[derive(Debug, Clone)]
pub struct AndOption {
    /// Event type this option takes
    pub event_type: String,
    /// Optional predicate
    pub predicate: Option<Predicate>,
    /// Alias for the captured event, which each run shares
    pub alias: Option<Arc<str>>,
    /// The other branches whose alias `predicate` reads
    /// (`B where id == a.id as b` next to `A as a`). The option is judged
    /// only once all of them have matched; an event that arrives earlier
    /// waits in [`AndState::waiting`].
    pub sibling_refs: Vec<usize>,
}

/// Configuration for an AND branch: the events, any one of which completes it.
#[derive(Debug, Clone)]
pub struct AndBranch {
    /// What the branch accepts, in source order. An event takes the first
    /// option it satisfies.
    pub options: Vec<AndOption>,
}

/// Configuration for AND states in the NFA
#[derive(Debug, Clone)]
pub struct AndConfig {
    /// The branches that need to be completed
    pub branches: Vec<AndBranch>,
    /// State to transition to after all branches complete
    pub join_state: usize,
    /// Done once a run let go of a waiting event at the cap, which is said
    /// once for each AND of a program and not for each of its runs.
    pub cap_told: Arc<Once>,
}

impl AndConfig {
    /// Its options, in the order written, each with its operand and its place there.
    pub(crate) fn options(&self) -> impl Iterator<Item = ((usize, usize), &AndOption)> {
        self.branches.iter().enumerate().flat_map(|(idx, branch)| {
            let options = branch.options.iter().enumerate();
            options.map(move |(at, option)| ((idx, at), option))
        })
    }

    /// The types of the events that its operands take, each with those of them that
    /// take it, a bit each by their places ([`AndState::matched`]). `None` when there
    /// are more operands than bits.
    pub(crate) fn types(&self) -> Option<Vec<(String, u64)>> {
        if self.branches.len() > u64::BITS as usize {
            return None;
        }
        let mut types: Vec<(String, u64)> = Vec::new();
        for ((idx, _), option) in self.options() {
            let operand = 1 << idx;
            match types.iter_mut().find(|(ty, _)| *ty == option.event_type) {
                Some((_, operands)) => *operands |= operand,
                None => types.push((option.event_type.clone(), operand)),
            }
        }
        Some(types)
    }

    /// Whether a run gives the same events to the same operands in whichever order it
    /// reads the types, the events of each in their own.
    ///
    /// Not where an operand takes events of two types: it takes the first to come. An
    /// option is judged once the operands that it reads have matched, so nor does it
    /// where of two options for one type
    /// - of one operand, either is judged before the other: the operand can take an
    ///   event by the one while an earlier event waits for the other;
    /// - of two operands, the second in the order written is judged before the first: it
    ///   can take an event that is the first's.
    pub(crate) fn takes_alike_in_any_order(&self) -> bool {
        let options: Vec<_> = self.options().collect();
        let mut pairs = options.iter().enumerate().flat_map(|(at, one)| {
            let later = options[at + 1..].iter();
            later.map(move |other| (one, other))
        });
        pairs.all(|(&((idx, _), one), &((other_idx, _), other))| {
            let is_no_later = |one: &AndOption, other: &AndOption| {
                let before = self.matched_before(other);
                one.sibling_refs.iter().all(|read| before.contains(read))
            };
            let is_one_type = one.event_type == other.event_type;
            if idx == other_idx {
                return is_one_type && is_no_later(one, other) && is_no_later(other, one);
            }
            // The first may wait for the operand of the second: both are never judged
            // for one event.
            !is_one_type || is_no_later(one, other) || self.matched_before(one).contains(&other_idx)
        })
    }

    /// The operands that have matched, in every run, once `option` is judged: those it
    /// reads, and those that one of them waits for whichever option it takes.
    fn matched_before(&self, option: &AndOption) -> Vec<usize> {
        let mut matched = option.sibling_refs.clone();
        let mut at = 0;
        while let Some(&operand) = matched.get(at) {
            let options = &self.branches[operand].options;
            for read in options.iter().flat_map(|option| &option.sibling_refs) {
                let is_always = options.iter().all(|o| o.sibling_refs.contains(read));
                if is_always && !matched.contains(read) {
                    matched.push(*read);
                }
            }
            at += 1;
        }
        matched
    }
}

/// A field that an `==` of an `and` compares: of the event that the operand
/// here takes, or, under its alias, of an earlier step's.
type Compared = (Option<usize>, CapturedRef);

/// A comparison that an option makes: the alias that it reads, without which it
/// does not hold, and, of an `==`, the two fields, its own event's first.
type Comparison = (String, Option<[Compared; 2]>);

/// What the events of a match of an `and` have equal: each `==` that its
/// `where`s make between a field of an operand's event and one of a sibling's
/// or of an earlier step's, and what follows from them, through any number of
/// siblings (`c.k == b.k` and `b.k == a.k` give `c.k == a.k`). Fields that
/// are equal have one number.
///
/// An `==` that not every option of an `or` operand has holds for the events
/// of its own option: nothing follows from it for the other operands.
#[derive(Debug, Clone, Default)]
pub(crate) struct EqualFields {
    /// By branch and option: those of the event it takes. `None` for an option
    /// that no match has, as it does not bind the alias by which another
    /// operand, whichever option that one takes, reads its event.
    own: Vec<Vec<Option<Vec<OwnField>>>>,
    /// Those of the events a run has taken: of an operand's, once it has
    /// matched, and of an earlier step's.
    taken: Vec<(Compared, usize)>,
}

/// A field of the event that an option takes, and the number of those it is
/// equal to. `needed`: whichever options the others take, no match has an event
/// without it.
#[derive(Debug, Clone)]
struct OwnField {
    field: CapturedRef,
    number: usize,
    needed: bool,
}

impl EqualFields {
    /// Those of `config`, which comes after steps that bind the aliases
    /// `before`. `expressions` as for [`super::run_index::IndexPlan::new`].
    pub(crate) fn new(config: &AndConfig, before: &[String], expressions: bool) -> Self {
        let aliases = operand_aliases(&config.branches);
        let names = operand_names(before, config);
        // The operand that has an alias, or none: an earlier step has it. One
        // that two of them have can name the event of either.
        let whose = |alias: &String| {
            let mut has = (0..aliases.len()).filter(|&idx| aliases[idx].contains(alias));
            let operand = has.next();
            let one = has.next().is_none() && !(operand.is_some() && before.contains(alias));
            one.then_some(operand)
        };
        let compared = |idx: usize, option: &AndOption| -> Vec<Comparison> {
            let (conditions, before) = (option.predicate.iter(), &names[idx]);
            let all = conditions.flat_map(|c| compared_with(c, Earlier { before }, expressions));
            let all = all.filter_map(|compared| {
                let (field, op, with) = (compared.field, compared.op, compared.captured);
                let operand = whose(&with.alias)?;
                let same = operand.map_or(with.clone(), |_| with.under(""));
                let pair = [(Some(idx), CapturedRef::own(field)), (operand, same)];
                Some((with.alias, (op == CompareOp::Eq).then_some(pair)))
            });
            all.collect()
        };
        let branches = config.branches.iter().enumerate();
        let mut read: Vec<Vec<Option<Vec<Comparison>>>> = branches
            .map(|(idx, branch)| {
                let options = branch.options.iter();
                options.map(|o| Some(compared(idx, o))).collect()
            })
            .collect();
        // The options that no match has go first: what a match has equal does
        // not depend on them.
        let unread = |read: &[Vec<Option<Vec<Comparison>>>]| {
            let branches = config.branches.iter().enumerate();
            let mut places = branches.flat_map(|(idx, branch)| {
                let options = branch.options.iter().enumerate();
                options.map(move |(at, option)| (idx, at, option.alias.as_deref()))
            });
            places.find(|&(idx, at, binds)| {
                let mut others = aliases[idx].iter().filter(|a| binds != Some(a.as_str()));
                read[idx][at].is_some() && others.any(|alias| is_always_read(alias, read))
            })
        };
        while let Some((idx, at, _)) = unread(&read) {
            read[idx][at] = None;
        }

        // Fields that are equal whichever options are taken, together.
        let mut classes: Vec<Vec<Compared>> = Vec::new();
        let of = |classes: &[Vec<Compared>], field| classes.iter().position(|c| c.contains(field));
        let left = read.iter().flatten().flatten();
        for field in left.flat_map(|all| equalities(all)).flatten() {
            if of(&classes, field).is_none() {
                classes.push(vec![field.clone()]);
            }
        }
        for options in &read {
            for pair in options.iter().flatten().flat_map(|all| equalities(all)) {
                let has = |all: &Vec<Comparison>| equalities(all).any(|same| same == pair);
                let numbers = pair.each_ref().map(|field| of(&classes, field));
                if let [Some(one), Some(other)] = numbers {
                    if one != other && options.iter().flatten().all(has) {
                        let same = std::mem::take(&mut classes[other]);
                        classes[one].extend(same);
                    }
                }
            }
        }
        let numbered = |operand: Option<usize>| {
            let classes = classes.iter().enumerate();
            let fields = classes.flat_map(|(number, class)| class.iter().map(move |f| (f, number)));
            fields.filter(move |((of, _), _)| *of == operand)
        };

        let own = read.iter().enumerate().map(|(idx, options)| {
            let own = options.iter().map(|all| {
                let fields = numbered(Some(idx)).map(|((_, field), number)| OwnField {
                    field: field.clone(),
                    number,
                    needed: classes[number].len() > 1,
                });
                let of_its_own = equalities(all.as_ref()?).filter_map(|[(_, field), with]| {
                    Some(OwnField {
                        field: field.clone(),
                        number: of(&classes, with)?,
                        needed: true,
                    })
                });
                Some(fields.chain(of_its_own).collect())
            });
            own.collect()
        });
        let steps = numbered(None).map(|(field, number)| (field.clone(), number));
        let mut taken: Vec<(Compared, usize)> = steps.collect();
        for (idx, aliases) in aliases.iter().enumerate() {
            for alias in aliases.iter().filter(|alias| whose(alias).is_some()) {
                for ((_, field), number) in numbered(Some(idx)) {
                    let field = ((Some(idx), field.under(alias)), number);
                    if !taken.contains(&field) {
                        taken.push(field);
                    }
                }
            }
        }
        Self {
            own: own.collect(),
            taken,
        }
    }

    /// Whether `event`, taken by an option, can be in one match with the
    /// events that a run has taken: `captured`, for the operands that have
    /// `matched`. The fields that it has equal are, and none that it needs is
    /// missing: an event left out for want of one is noted.
    pub(crate) fn with_the_taken(
        &self,
        (branch, at): (usize, usize),
        event: &Event,
        captured: &FxHashMap<String, SharedEvent>,
        matched: impl Fn(usize) -> bool,
        evaluator: Option<&dyn ExprEvaluator>,
    ) -> bool {
        let Some(own) = &self.own[branch][at] else {
            return false;
        };
        own.iter().all(|own| {
            let value = own.field.of(event);
            if own.needed && value.is_none() {
                note_without_value();
                return false;
            }
            let alike = self.taken.iter().filter(|(_, same)| *same == own.number);
            let mut there = alike.filter(|((operand, _), _)| operand.is_none_or(&matched));
            there.all(|((_, with), _)| {
                let other = captured.get(&with.alias);
                other.is_none_or(|other| {
                    equal(value.as_deref(), with.of(other).as_deref(), evaluator)
                })
            })
        })
    }

    /// Whether two events, each taken by the option beside it, can be in one
    /// match.
    pub(crate) fn between(
        &self,
        (one, (branch, at)): (&Event, (usize, usize)),
        (other, (its, place)): (&Event, (usize, usize)),
        evaluator: Option<&dyn ExprEvaluator>,
    ) -> bool {
        let (Some(own), Some(fields)) = (&self.own[branch][at], &self.own[its][place]) else {
            return false;
        };
        own.iter().all(|own| {
            let value = own.field.of(one);
            let mut equals = fields.iter().filter(|with| with.number == own.number);
            equals.all(|with| equal(value.as_deref(), with.field.of(other).as_deref(), evaluator))
        })
    }
}

/// The `==`s among the comparisons of an option.
fn equalities(all: &[Comparison]) -> impl Iterator<Item = &[Compared; 2]> {
    all.iter().filter_map(|(_, equal)| equal.as_ref())
}

/// Whether an operand reads `alias` whichever option it takes, of those that a
/// match can have.
fn is_always_read(alias: &str, read: &[Vec<Option<Vec<Comparison>>>]) -> bool {
    read.iter().any(|options| {
        let mut options = options.iter().flatten().peekable();
        let reads = |all: &Vec<Comparison>| all.iter().any(|(with, _)| with == alias);
        options.peek().is_some() && options.all(reads)
    })
}

/// Whether the events that hold two values can be in one match that has them
/// equal: not when there is none, nor when it is cut. Two that are not equal can
/// each be, beside a duration or a date, the milliseconds or the text of it
/// (`a.k == b.k and b.k == c.k`).
fn equal(
    one: Option<&Value>,
    other: Option<&Value>,
    evaluator: Option<&dyn ExprEvaluator>,
) -> bool {
    one.zip(other).is_some_and(|(one, other)| {
        are_equal(one, other, evaluator) || beside::is_one_time(one, other)
    })
}

/// An event an AND holds until the siblings its operands read have matched.
#[derive(Debug, Clone)]
pub struct WaitingEvent {
    /// The event.
    pub event: SharedEvent,
    /// The options that may take it, each by its branch and its place there:
    /// those of its type whose `where` holds in the parts that read the event
    /// alone, read as it came. Once its siblings have matched, an option is
    /// judged on the rest of its `where`. Empty in a run from a snapshot that
    /// does not hold them, until the engine resumes.
    pub options: Vec<(usize, usize)>,
    /// Its place among the events that the pattern has read ([`super::run::Arrival::place`]).
    pub place: u64,
    /// What the closure right before the `and` had taken when it was read, where that one goes
    /// on while the `and` only holds events. A run from a snapshot that does not say so had
    /// taken nothing more: the engine says it as it resumes.
    pub had_taken: Option<HadTaken>,
}

impl WaitingEvent {
    /// When it was read.
    pub(crate) fn when(&self) -> When {
        (self.event.timestamp, self.place)
    }
}

/// Runtime state tracking for AND pattern completion
#[derive(Debug, Clone)]
pub struct AndState {
    /// Which branches have been completed (indexed by branch position)
    pub completed: Vec<bool>,
    /// When each event that a branch has taken was read, in the order that the run took
    /// them. Not in a snapshot, whose events say it ([`super::ReadAhead`]).
    pub(crate) taken: Vec<When>,
    /// Events of a branch's type that arrived before the siblings its
    /// predicate reads, oldest first: `B` in `A as a and B where id == a.id`
    /// arriving before any `A`. Each is judged when those siblings have
    /// matched, and is not taken until then. Bounded by the Kleene event cap;
    /// past it the oldest leaves, but for the anchor. Those that have left the
    /// closure before the `and` are among them.
    pub waiting: Vec<WaitingEvent>,
    /// The waiting event that opened this run, when an AND at the start of
    /// the pattern opened it with one (see `offer_to_and`). The oldest of
    /// those that wait, for as long as it waits.
    pub anchor: Option<SharedEvent>,
    /// How many of the events that wait were there once an event came that
    /// the absence before the `and` forbids (`X -> NOT N -> (A and B)`), that
    /// one included when it waits too. The absence ends with the first event
    /// an operand takes: one of these, or it did not hold. `None` while no
    /// forbidden event has come, and once one of these is taken.
    pub before_forbidden: Option<usize>,
    /// The time of the latest event the run took before this `and`: its
    /// branches come in any order, but after that event (`Run::hides`), or
    /// after the first that waits of the closure before it, once older ones
    /// wait no more. For an `and` that starts the pattern, that of the event
    /// that opened the run, where the pattern holds what it reads ahead: one
    /// stamped before opens a run of its own. `None` where it holds nothing,
    /// and where that time was not read.
    pub after: Option<DateTime<Utc>>,
    /// Whether the closure right before the `and`, which goes on while the `and` only holds
    /// events ([`super::open_closure`]), is over for the run all the same: a run that waits
    /// on for some of the closure's events takes no more of them.
    pub(crate) closure_is_over: bool,
}

impl AndState {
    /// Create a new empty AND state with no completed branches.
    pub fn new() -> Self {
        Self {
            completed: Vec::new(),
            taken: Vec::new(),
            waiting: Vec::new(),
            anchor: None,
            before_forbidden: None,
            after: None,
            closure_is_over: false,
        }
    }

    /// An AND state for a run whose latest event, before the `and`, is at
    /// `after`.
    pub fn after(after: Option<DateTime<Utc>>) -> Self {
        Self {
            after,
            ..Self::new()
        }
    }

    /// Check whether the branch at position `idx` has been completed.
    pub fn is_branch_completed(&self, idx: usize) -> bool {
        self.completed.get(idx).copied().unwrap_or(false)
    }

    /// The branches that have been completed, a bit each by their places, where there are
    /// no more than bits ([`AndConfig::types`]).
    pub(crate) fn matched(&self) -> u64 {
        let completed = self.completed.iter().enumerate();
        completed.fold(0, |all, (idx, &is)| all | u64::from(is) << idx)
    }

    /// How many branches have been completed.
    pub(crate) fn how_many_matched(&self) -> usize {
        self.completed.iter().filter(|is| **is).count()
    }

    /// Whether every sibling that `option` reads has matched.
    pub(crate) fn siblings_matched(&self, option: &AndOption) -> bool {
        let mut siblings = option.sibling_refs.iter();
        siblings.all(|&sibling| self.is_branch_completed(sibling))
    }

    /// Whether `event` is the waiting event that opened the run.
    pub(crate) fn is_anchor(&self, event: &SharedEvent) -> bool {
        let anchor = self.anchor.as_ref();
        anchor.is_some_and(|anchor| Arc::ptr_eq(anchor, event))
    }

    /// The event that opened the run, while it waits.
    pub(crate) fn waiting_anchor(&self) -> Option<&WaitingEvent> {
        let oldest = self.waiting.first()?;
        self.is_anchor(&oldest.event).then_some(oldest)
    }

    /// Whether no operand has taken an event: the `and` has not begun, though
    /// it may hold some.
    pub(crate) fn only_holds(&self) -> bool {
        !self.completed.contains(&true)
    }

    /// An event has come that the absence before the `and` forbids, and no
    /// operand took it: `false` when nothing waits that came by then, for the
    /// absence to have ended with.
    pub(crate) fn note_forbidden(&mut self) -> bool {
        let held = self.waiting.len();
        *self.before_forbidden.get_or_insert(held) > 0
    }

    /// The closure before the `and` had taken `event` after `count` others, and the `and` had
    /// begun by then: the event waits for `options`, among those that wait at its place in the
    /// order that they were read.
    pub(crate) fn wait_since(
        &mut self,
        count: u32,
        event: SharedEvent,
        options: Vec<(usize, usize)>,
    ) {
        let had = |its: &WaitingEvent| its.had_taken.as_ref().map(|had| had.count);
        let came_before = |its: &WaitingEvent| had(its).is_some_and(|had| had <= count);
        let at = self.waiting.partition_point(came_before);
        let before = at.checked_sub(1).map(|before| self.waiting[before].place);
        let waiting = WaitingEvent {
            event,
            options,
            place: before.unwrap_or_default(),
            had_taken: Some(HadTaken { count, past: None }),
        };
        self.waiting.insert(at, waiting);
        // The closure takes none past an event that the absence before the `and` forbids.
        self.before_forbidden = self.before_forbidden.map(|before| before + 1);
    }

    /// The waiting event at `at` leaves, `taken` by an operand or by none.
    pub(crate) fn leaves(&mut self, at: usize, taken: bool) -> SharedEvent {
        if let Some(before) = self.before_forbidden.filter(|&before| at < before) {
            self.before_forbidden = (!taken).then_some(before - 1);
        }
        let event = self.waiting.remove(at).event;
        if self.is_anchor(&event) {
            self.anchor = None;
        }
        event
    }

    /// Mark branch `idx` as completed with the event read at `when`.
    pub(crate) fn complete_branch(&mut self, idx: usize, when: When) {
        while self.completed.len() <= idx {
            self.completed.push(false);
        }
        self.completed[idx] = true;
        self.taken.push(when);
    }

    /// Restore the completed branches of a checkpointed run. The events
    /// themselves are in the run's captures and stack.
    pub fn from_completed(completed: Vec<bool>) -> Self {
        Self {
            completed,
            taken: Vec::new(),
            waiting: Vec::new(),
            anchor: None,
            before_forbidden: None,
            after: None,
            closure_is_over: false,
        }
    }

    /// Return true if all `total` branches have been completed.
    pub fn all_completed(&self, total: usize) -> bool {
        self.completed.len() >= total && self.completed.iter().take(total).all(|&c| c)
    }
}

impl Default for AndState {
    fn default() -> Self {
        Self::new()
    }
}

/// Information about what to forbid in negation states
#[derive(Debug, Clone)]
pub struct NegationInfo {
    /// Event type that must NOT occur
    pub forbidden_type: String,
    /// Optional predicate for the forbidden event
    pub predicate: Option<Predicate>,
    /// NFA state to transition to once negation is confirmed
    pub continue_state: usize,
    /// Whether only negated steps follow this one to the end of the pattern:
    /// `A -> NOT B`, and `A -> NOT B -> NOT C`, where B cancels the run until
    /// the deadline that completes it, as C does.
    pub ends_pattern: bool,
    /// Whether it is asked of each event of the last closure that waits
    /// ([`super::nfa::Nfa::let_each_wait`]): it ends the wait of those that it
    /// fits, and the run once none waits.
    pub(crate) asks_each: bool,
}
