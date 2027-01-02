//! A trend's groups told apart without reading its condition.
//!
//! A trend has one run per group ([`TrendGroup`]), and an event is offered
//! to the runs of every group of its partition. The run of another group
//! refuses it at a key (`g == a.g`), which the trend's condition reads
//! before the rest. Two hashes say as much without a read: the run's, of
//! the values its keys hold, and the event's, of the values it holds in the
//! same fields. Values that VPL's `==` calls equal have the same hash, so
//! two hashes that differ are two groups, and the event leaves the run
//! alone. Two equal hashes prove nothing: the run reads the event.
//!
//! Leaving a run alone stands for reading it, so it is done only where a
//! read leaves the run as it is, counts nothing, and spends nothing of the
//! event's budget but the steps of a comparison of two long texts, which the
//! event then keeps:
//!
//! - the keys hashed are those the condition reads before any other part
//!   that reads an earlier event, each a field compared with the same field
//!   of that event, which the engine compares itself ([`keys_read_first`]).
//!   What comes before any other key (a comparison without a value is
//!   counted) or reads it (the evaluator, for a path or `a.g == g`) would
//!   be missed;
//! - each of them has a value on both sides: a key without one is counted
//!   (`SaseEngine::total_events_without_value`);
//! - no other step the run can take reads events of the event's type, nor
//!   does an absence before the anchor of the trend that it waits for, nor the
//!   end of the trend that it is in ([`Site::read_beside`]), and no absence the
//!   run watches forbids it;
//! - the run does not wait for the very next event ([`State::strict`]), where
//!   an event it does not take ends it.
//!
//! [`TrendGroup`]: crate::nfa::TrendGroup

use std::borrow::Borrow;
use std::hash::Hasher;

use rustc_hash::FxHasher;
use varpulis_core::{Event, Value};

use crate::advance::{holder, of_the_group, read_in_event, read_in_held};
use crate::nfa::{GroupKey, Nfa, State};
use crate::run::Run;
use crate::run_index::{collect_conjuncts, hash_eq_value};
use crate::types::{CompareOp, Predicate};

/// The fingerprint of a group at a trend: a hash of the values its keys
/// hold, in a run at the trend or waiting for it, or in an event.
///
/// A run's is taken at the first event that asks for it, and again once the
/// run has taken another step or another anchor. A checkpoint does not keep
/// it: a restored run starts without one, as a new run does.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Fingerprint(u64);

impl Fingerprint {
    /// Not taken: no event asked for it.
    const NOT_YET: Self = Self(0);
    /// A key has no value, or one of a kind that is not hashed: a run with
    /// it, or that the event has it for, reads the event.
    const NO_HASH: Self = Self(1);
    /// The top bit, which every hash has and no other fingerprint.
    const HASH: u64 = 1 << 63;

    /// That of a group whose keys hold `values`: the same for values that
    /// `==` calls equal one by one ([`hash_eq_value`]).
    pub(crate) fn of<V: Borrow<Value>>(mut values: impl Iterator<Item = Option<V>>) -> Self {
        let mut hasher = FxHasher::default();
        let hashed =
            values.all(|value| value.is_some_and(|v| hash_eq_value(v.borrow(), &mut hasher)));
        if hashed {
            Self(hasher.finish() | Self::HASH)
        } else {
            Self::NO_HASH
        }
    }

    /// Whether both are hashes: one test, asked for every run.
    const fn are_hashes(one: Self, other: Self) -> bool {
        one.0 & other.0 & Self::HASH != 0
    }
}

/// The trends of a pattern whose groups fingerprints tell apart, and what
/// the event being processed gave each.
#[derive(Debug, Default)]
pub(crate) struct Fingerprints {
    trends: Box<[Keyed]>,
    /// Whether the event being processed leaves runs alone.
    used: bool,
    /// By state, the fingerprint of the event being processed for the runs
    /// there: they read the event where it is no hash.
    of_event: Box<[Fingerprint]>,
    /// What a pass starts [`Self::of_event`] as: not taken for the sites of
    /// the trends, no hash for the other states.
    untaken: Box<[Fingerprint]>,
    /// How many times an event left a run alone.
    #[cfg(test)]
    pub(crate) left_alone: u64,
}

/// A trend whose condition reads some of its keys first.
#[derive(Debug)]
struct Keyed {
    /// The trend's state.
    trend: usize,
    /// Those keys ([`keys_read_first`]).
    keys: Box<[GroupKey]>,
    /// The states of the runs at the trend or waiting for it.
    sites: Box<[Site]>,
}

/// A state of the runs at a trend or waiting for it.
#[derive(Debug)]
struct Site {
    state: usize,
    /// The event types that the other steps a run here can take read, and
    /// those that can hold its base where it is or end its trend: it reads
    /// events of these types.
    read_beside: Box<[String]>,
}

impl Fingerprints {
    /// The trends of `nfa` with keys their condition reads first, each run
    /// at a state being at, or waiting for, the trend `trend_of` gives. A run at
    /// a state marked [`State::strict`] reads every event.
    pub(crate) fn of(nfa: &Nfa, trend_of: impl Fn(usize) -> Option<usize>) -> Self {
        let mut trends: Vec<Keyed> = Vec::new();
        let mut untaken = vec![Fingerprint::NO_HASH; nfa.states.len()];
        for (trend, state) in nfa.states.iter().enumerate() {
            let keys = keys_read_first(state);
            if keys.is_empty() {
                continue;
            }
            let sites: Vec<Site> = (0..nfa.states.len())
                .filter(|&at| trend_of(at) == Some(trend) && !nfa.states[at].strict)
                .filter_map(|at| {
                    Some(Site {
                        state: at,
                        read_beside: types_read_beside(nfa, at, trend)?.into_boxed_slice(),
                    })
                })
                .collect();
            if sites.is_empty() {
                continue;
            }
            for site in &sites {
                untaken[site.state] = Fingerprint::NOT_YET;
            }
            trends.push(Keyed {
                trend,
                keys: keys.into_boxed_slice(),
                sites: sites.into_boxed_slice(),
            });
        }
        Self {
            trends: trends.into_boxed_slice(),
            used: false,
            of_event: untaken.clone().into_boxed_slice(),
            untaken: untaken.into_boxed_slice(),
            #[cfg(test)]
            left_alone: 0,
        }
    }

    /// Start the pass of an event over `runs` runs. It leaves none alone
    /// when no trend has a fingerprint, or there is one run, which reads the
    /// event as soon.
    pub(crate) fn start_pass(&mut self, runs: usize) {
        self.used = !self.trends.is_empty() && runs > 1;
        if self.used {
            self.of_event.copy_from_slice(&self.untaken);
        }
    }

    /// The place in `runs` of the next run, from the place `from` on, that
    /// `event` visits: it leaves alone the runs before it.
    #[inline]
    pub(crate) fn next_run(
        &mut self,
        nfa: &Nfa,
        runs: &mut [Run],
        from: usize,
        event: &Event,
    ) -> Option<usize> {
        if self.used {
            self.next_not_left_alone(nfa, runs, from, event)
        } else {
            (from < runs.len()).then_some(from)
        }
    }

    /// [`Self::next_run`] when the event leaves runs alone: a loop of its
    /// own, for the many runs it goes past. A run past its `within`, or
    /// cancelled, is visited: it ends there.
    #[inline(never)]
    fn next_not_left_alone(
        &mut self,
        nfa: &Nfa,
        runs: &mut [Run],
        from: usize,
        event: &Event,
    ) -> Option<usize> {
        let visited = |run: &mut Run| {
            run.is_timed_out() || run.invalidated || !self.leave_alone(nfa, run, event)
        };
        let skipped = runs.get_mut(from..)?.iter_mut().position(visited)?;
        Some(from + skipped)
    }

    /// Whether `event` leaves `run` alone: by their fingerprints it is of
    /// another group, and reading it would change nothing (see the module).
    #[inline]
    fn leave_alone(&mut self, nfa: &Nfa, run: &mut Run, event: &Event) -> bool {
        let mut of_event = self.of_event[run.current_state];
        if !Fingerprint::are_hashes(of_event, run.fingerprint) {
            if of_event == Fingerprint::NO_HASH {
                return false;
            }
            of_event = self.take(nfa, run, event);
            if !Fingerprint::are_hashes(of_event, run.fingerprint) {
                return false;
            }
        }
        let apart = of_event != run.fingerprint
            && !run
                .pending_negations
                .iter()
                .any(|absence| absence.forbidden_type == *event.event_type);
        debug_assert!(!apart || self.of_two_groups(nfa, run, event));
        #[cfg(test)]
        {
            self.left_alone += u64::from(apart);
        }
        apart
    }

    /// The fingerprint of `event` for `run`, at a site of a trend: taken
    /// for the runs at every site of the trend if it is not yet, as is that
    /// of `run`.
    #[inline(never)]
    fn take(&mut self, nfa: &Nfa, run: &mut Run, event: &Event) -> Fingerprint {
        let state = run.current_state;
        if let Some(keyed) = keyed_at(&self.trends, state) {
            if self.of_event[state] == Fingerprint::NOT_YET {
                let held = keyed.keys.iter().map(|k| read_in_event(event, &k.path));
                let taken = Fingerprint::of(held);
                for site in &keyed.sites {
                    let beside = site.read_beside.iter().any(|ty| *ty == *event.event_type);
                    let here = if beside { Fingerprint::NO_HASH } else { taken };
                    self.of_event[site.state] = here;
                }
            }
            if run.fingerprint == Fingerprint::NOT_YET {
                run.fingerprint = keyed.fingerprint_of(nfa, run);
            }
        }
        self.of_event[state]
    }

    /// What two fingerprints that differ say, read from the values: `run`
    /// still holds those its fingerprint stands for, and `event` is of
    /// another group.
    fn of_two_groups(&self, nfa: &Nfa, run: &Run, event: &Event) -> bool {
        keyed_at(&self.trends, run.current_state).is_some_and(|keyed| {
            run.fingerprint == keyed.fingerprint_of(nfa, run)
                && !of_the_group(&nfa.states[keyed.trend], run, event, None)
        })
    }
}

/// The trend of `trends` that the runs at `state` are at or wait for.
fn keyed_at(trends: &[Keyed], state: usize) -> Option<&Keyed> {
    trends
        .iter()
        .find(|keyed| keyed.sites.iter().any(|site| site.state == state))
}

impl Keyed {
    /// The fingerprint of `run`, at the trend or waiting for it.
    fn fingerprint_of(&self, nfa: &Nfa, run: &Run) -> Fingerprint {
        let trend = &nfa.states[self.trend];
        let held = |key| holder(trend, run, key).and_then(|h| read_in_held(h, &key.path));
        Fingerprint::of(self.keys.iter().map(held))
    }
}

/// The keys of the trend `state` ([`crate::nfa::TrendGroup::keys`]) that a
/// run reads before any other part of its condition: the condition is in
/// reading order, its equalities with earlier events first
/// ([`crate::run_index::in_reading_order`]), and the parts that read the
/// event alone are read once for every run (`crate::event_parts`). None for
/// a state that is no trend.
fn keys_read_first(state: &State) -> Vec<GroupKey> {
    let (Some(group), Some(condition)) = (&state.trend_group, &state.predicate) else {
        return Vec::new();
    };
    let mut parts = Vec::new();
    collect_conjuncts(condition, &mut parts);
    parts
        .into_iter()
        .filter(|part| !matches!(part, Predicate::LetThrough(_)))
        .map_while(|part| {
            let Predicate::CompareRef {
                field,
                op: CompareOp::Eq,
                ref_alias,
                ref_field,
            } = part
            else {
                return None;
            };
            let key = GroupKey {
                path: vec![field.clone()],
                alias: ref_alias.clone(),
                declared: [None, None],
            };
            (field == ref_field && group.keys.contains(&key)).then_some(key)
        })
        .collect()
}

/// The event types read by the steps a run at `state` can take besides
/// `trend`, those that the absences before its anchor forbid
/// ([`State::hold_the_base`]) and that of the event that ends the closure it is
/// in ([`State::until`]), or `None` when one of these steps reads every type.
fn types_read_beside(nfa: &Nfa, state: usize, trend: usize) -> Option<Vec<String>> {
    let mut types = Vec::new();
    let hold_the_base = nfa.states[state].hold_the_base.iter();
    let absences = hold_the_base.filter_map(|&at| nfa.states[at].negation_info.as_ref());
    types.extend(absences.map(|absence| absence.forbidden_type.clone()));
    let its_end = nfa.states[state].until.iter();
    types.extend(its_end.map(|until| until.event_type.clone()));
    for step in nfa.steps_after(state) {
        if step == trend {
            continue;
        }
        let step = &nfa.states[step];
        match &step.and_config {
            Some(and) => types.extend(
                and.branches
                    .iter()
                    .flat_map(|branch| &branch.options)
                    .map(|option| option.event_type.clone()),
            ),
            None => types.push(step.event_type.clone()?),
        }
    }
    Some(types)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use chrono::DateTime;
    use varpulis_core::ast::{BinOp, Expr};

    use super::*;
    use crate::clock::set_now;
    use crate::{SaseEngine, SasePattern, SelectionStrategy};

    fn cref(field: &str, op: CompareOp, alias: &str, ref_field: &str) -> Predicate {
        Predicate::CompareRef {
            field: field.into(),
            op,
            ref_alias: alias.into(),
            ref_field: ref_field.into(),
        }
    }

    fn and(left: Predicate, right: Predicate) -> Predicate {
        Predicate::And(Box::new(left), Box::new(right))
    }

    /// `v > t.v`, what makes the closure `t` a trend.
    fn rising() -> Predicate {
        cref("v", CompareOp::Gt, "t", "v")
    }

    /// `g == s.g`, a key.
    fn key() -> Predicate {
        cref("g", CompareOp::Eq, "s", "g")
    }

    fn step(event_type: &str, alias: &str, predicate: Option<Predicate>) -> SasePattern {
        SasePattern::Event {
            event_type: event_type.into(),
            predicate,
            alias: Some(alias.into()),
        }
    }

    /// `S as s -> all T where <condition> as t`, then the steps `after`.
    fn trend(condition: Predicate, after: Vec<SasePattern>) -> SasePattern {
        let trend = SasePattern::KleenePlus(Box::new(step("T", "t", Some(condition))));
        let mut steps = vec![step("S", "s", None), trend];
        steps.extend(after);
        SasePattern::Seq(steps)
    }

    fn event(event_type: &str, g: impl Into<Value>, v: i64) -> Event {
        Event::new(event_type).with_field("g", g).with_field("v", v)
    }

    /// How many runs `event` leaves alone.
    fn left_alone(engine: &mut SaseEngine, event: &Event) -> u64 {
        let before = engine.runs_left_alone();
        engine.process(event);
        engine.runs_left_alone() - before
    }

    /// An engine with a run waiting for its trend in each of the groups 1
    /// to 3.
    fn three_groups(pattern: SasePattern) -> SaseEngine {
        let mut engine = SaseEngine::new(pattern).with_processing_time();
        for g in 1..=3 {
            engine.process(&event("S", g, 0));
        }
        assert_eq!(engine.runs.len(), 3);
        engine
    }

    /// The runs of the other groups are left alone, wherever the key is
    /// written in the condition, while they wait for the trend and at it.
    #[test]
    fn an_event_leaves_the_runs_of_the_other_groups_alone() {
        for condition in [and(key(), rising()), and(rising(), key())] {
            let mut engine = three_groups(trend(condition, vec![step("U", "u", None)]));
            for v in 1..4 {
                for g in 1..=3 {
                    assert_eq!(left_alone(&mut engine, &event("T", g, v)), 2);
                }
            }
            assert!(engine.runs.iter().all(|run| run.stack.len() == 4));
        }
    }

    /// A key through the closure's own alias reads the base until the first
    /// point, and the last point after it.
    #[test]
    fn a_key_through_the_trends_own_alias_tells_groups_apart() {
        let own = and(rising(), cref("g", CompareOp::Eq, "t", "g"));
        let mut engine = three_groups(trend(own, vec![step("U", "u", None)]));
        for v in 1..4 {
            for g in 1..=3 {
                assert_eq!(left_alone(&mut engine, &event("T", g, v)), 2);
            }
        }
    }

    /// Values that `==` calls equal are one group, whatever their kinds.
    #[test]
    fn equal_values_have_one_fingerprint() {
        let mut engine = three_groups(trend(and(rising(), key()), vec![]));
        assert_eq!(left_alone(&mut engine, &event("T", 2.0, 1)), 2);
        let taken: Vec<usize> = engine.runs.iter().map(|run| run.stack.len()).collect();
        assert_eq!(taken, [1, 2, 1], "the run of group 2 took 2.0");

        let hash_of = |value: Value| Fingerprint::of(std::iter::once(Some(&value)));
        let same = [
            (Value::Int(3), Value::Float(3.0)),
            (Value::Int(0), Value::Float(-0.0)),
            (Value::Float(f64::NAN), Value::Float(-f64::NAN)),
            (Value::Int(1 << 53), Value::Float((1_u64 << 53) as f64)),
        ];
        for (one, other) in same {
            assert!(one.vpl_eq(&other), "{one:?} == {other:?}");
            assert_eq!(hash_of(one), hash_of(other));
        }
        assert_ne!(hash_of(Value::Int(1)), hash_of(Value::str("1")));
        assert_ne!(hash_of(Value::Int(1)), hash_of(Value::Bool(true)));
    }

    /// Several keys: any of them tells two groups apart.
    #[test]
    fn every_key_read_first_counts() {
        let keys = and(key(), cref("k", CompareOp::Eq, "s", "k"));
        let mut engine = SaseEngine::new(trend(and(rising(), keys), vec![])).with_processing_time();
        let of = |ty: &str, g: i64, k: i64, v: i64| event(ty, g, v).with_field("k", k);
        for (g, k) in [(1, 1), (1, 2), (2, 1)] {
            engine.process(&of("S", g, k, 0));
        }
        assert_eq!(left_alone(&mut engine, &of("T", 1, 1, 1)), 2);
        assert_eq!(left_alone(&mut engine, &of("T", 2, 2, 1)), 3);
    }

    /// A key without a value on either side is counted, and one of a kind
    /// that has no hash is compared: the runs read the event.
    #[test]
    fn a_key_without_a_hash_is_read() {
        let mut engine = three_groups(trend(and(rising(), key()), vec![]));
        let without = Event::new("T").with_field("v", 1_i64);
        assert_eq!(left_alone(&mut engine, &without), 0);
        assert_eq!(engine.total_events_without_value, 1);
        for none in [Value::Null, Value::array(vec![Value::Int(1)])] {
            assert_eq!(left_alone(&mut engine, &event("T", none, 1)), 0);
        }
        // A run without one: only the three others are left alone.
        engine.process(&Event::new("S").with_field("v", 0_i64));
        assert_eq!(engine.runs.len(), 4);
        let counted = engine.total_events_without_value;
        assert_eq!(left_alone(&mut engine, &event("T", 9, 1)), 3);
        assert_eq!(engine.total_events_without_value, counted + 1);
    }

    /// What comes before a key may count or call the evaluator, and so may
    /// a key the evaluator reads: such a key is no part of the fingerprint.
    #[test]
    fn only_the_keys_read_first_count() {
        let reversed = |alias: &str, field: &str| {
            Predicate::Expr(Box::new(Expr::Binary {
                op: BinOp::Eq,
                left: Box::new(Expr::Member {
                    expr: Box::new(Expr::Ident(alias.into())),
                    member: field.into(),
                }),
                right: Box::new(Expr::Ident(field.into())),
            }))
        };
        let other = || cref("v", CompareOp::Eq, "s", "w");
        let keys = |condition: Predicate| {
            let engine = SaseEngine::new(trend(and(rising(), condition), vec![]));
            engine
                .nfa
                .states
                .iter()
                .map(|s| keys_read_first(s).len())
                .max()
        };
        assert_eq!(keys(key()), Some(1));
        assert_eq!(keys(and(key(), other())), Some(1));
        assert_eq!(
            keys(and(other(), key())),
            Some(0),
            "another equality is before it"
        );
        let crossed = cref("g", CompareOp::Eq, "s", "w");
        assert_eq!(keys(and(crossed, key())), Some(0), "of the key's field too");
        assert_eq!(keys(reversed("s", "g")), Some(0), "the evaluator reads it");
        let k = || cref("k", CompareOp::Eq, "s", "k");
        assert_eq!(keys(and(key(), and(k(), other()))), Some(2));
        assert_eq!(keys(and(key(), and(other(), k()))), Some(1));
        // What the stream the step names answers is read once for the event.
        assert_eq!(keys(and(Predicate::LetThrough(0), key())), Some(1));
        // Equalities that make no group: with an alias of no earlier step,
        // and between two times.
        assert_eq!(keys(cref("g", CompareOp::Eq, "nobody", "g")), Some(0));
        let time = cref("timestamp", CompareOp::Eq, "s", "timestamp");
        assert_eq!(keys(and(time, key())), Some(0));
    }

    /// A run that another step could take the event into reads it: that
    /// step may ask for no key, or for another.
    #[test]
    fn a_run_reads_the_types_of_its_other_steps() {
        let below = || cref("v", CompareOp::Lt, "s", "v");
        let after = [
            step("T", "d", Some(below())),
            SasePattern::Or(
                Box::new(step("U", "u", None)),
                Box::new(step("T", "d", Some(below()))),
            ),
            SasePattern::And(
                Box::new(step("U", "u", None)),
                Box::new(step("T", "d", Some(below()))),
            ),
        ];
        for next in after {
            let mut engine = three_groups(trend(and(rising(), key()), vec![next]));
            // Waiting for the trend, the runs can take nothing else.
            assert_eq!(left_alone(&mut engine, &event("T", 1, 1)), 2);
            // Group 1 is at the trend: its run reads the T of group 2,
            // below its anchor, and takes it as the step after.
            let taken = |engine: &SaseEngine| engine.runs[0].stack.len();
            let (before, runs) = (taken(&engine), engine.runs.len());
            assert_eq!(left_alone(&mut engine, &event("T", 2, -1)), 1);
            assert!(engine.runs.len() < runs || taken(&engine) == before + 1);
        }
    }

    /// An event of the type an absence the run watches forbids is read: the
    /// absence may forbid it in any group.
    #[test]
    fn a_run_reads_the_type_its_absence_forbids() {
        let absence = |ty: &str| SasePattern::Not(Box::new(step(ty, "n", None)));
        let pattern = |ty: &str| {
            SasePattern::Within(
                Box::new(SasePattern::Seq(vec![
                    step("S", "s", None),
                    absence(ty),
                    SasePattern::KleenePlus(Box::new(step("T", "t", Some(and(rising(), key()))))),
                ])),
                Duration::from_hours(1),
            )
        };
        let mut engine = three_groups(pattern("T"));
        assert_eq!(left_alone(&mut engine, &event("T", 1, 1)), 0);
        assert!(engine.runs.len() < 3, "it cancels the runs of the others");
        let mut engine = three_groups(pattern("N"));
        assert_eq!(left_alone(&mut engine, &event("T", 1, 1)), 2);
        assert_eq!(engine.runs.len(), 3);
    }

    /// Under strict contiguity an event that a run does not take ends it.
    #[test]
    fn every_run_reads_every_event_under_strict_contiguity() {
        let pattern = trend(and(rising(), key()), vec![]);
        let mut engine =
            SaseEngine::new(pattern).with_strategy(SelectionStrategy::StrictContiguous);
        for run in 1..=3 {
            let mut waiting = Run::new(1);
            waiting.push(Arc::new(event("S", run, 0)), Some("s".into()));
            engine.runs.push(waiting);
        }
        assert_eq!(left_alone(&mut engine, &event("T", 1, 1)), 0);
        assert_eq!(engine.runs.len(), 1, "the runs of the others ended");
    }

    /// So does one that the trend and the step after it do not take, where that step comes
    /// after `strict`: a run at the trend reads the events of every group. One that waits
    /// for the trend's first point does not.
    #[test]
    fn a_run_at_a_trend_that_a_strict_step_follows_reads_every_event() {
        let next = SasePattern::Strict(Box::new(step("D", "d", None)));
        let mut engine = three_groups(trend(and(rising(), key()), vec![next]));
        assert_eq!(left_alone(&mut engine, &event("T", 1, 1)), 2);
        assert_eq!(engine.runs.len(), 3, "they wait for their first point");
        assert_eq!(left_alone(&mut engine, &event("T", 2, 2)), 1);
        assert_eq!(engine.runs.len(), 2, "that of the first group ended");
    }

    /// `strict` before the step that a trend starts from asks nothing of the runs past it.
    #[test]
    fn a_strict_step_before_a_trend_leaves_the_other_groups_alone() {
        let mut steps = vec![step("R", "r", None)];
        steps.push(SasePattern::Strict(Box::new(step("S", "s", None))));
        let condition = and(rising(), key());
        steps.push(SasePattern::KleenePlus(Box::new(step(
            "T",
            "t",
            Some(condition),
        ))));
        let mut engine = SaseEngine::new(SasePattern::Seq(steps)).with_processing_time();
        for g in 1..=3 {
            engine.process(&event("R", g, 0));
            engine.process(&event("S", g, 0));
        }
        assert_eq!(engine.runs.len(), 3);
        assert_eq!(left_alone(&mut engine, &event("T", 1, 1)), 2);
        assert_eq!(left_alone(&mut engine, &event("T", 2, 2)), 2);
        assert_eq!(engine.runs.len(), 3);
    }

    /// A run past its `within` by the clock, or that the event has just
    /// cancelled, ends at the event, in any group.
    #[test]
    fn a_run_that_ends_is_not_left_alone() {
        let now = |ms: i64| DateTime::from_timestamp_millis(1_700_000_000_000 + ms);
        let within = Duration::from_millis(10);
        let over = Predicate::Compare {
            field: "v".into(),
            op: CompareOp::Gt,
            value: Value::Int(100),
        };
        // The clock reads 5 ms after the runs opened, then 15.
        for (ms, v, left) in [(5, 1, 3), (5, 200, 0), (15, 1, 0)] {
            set_now(now(0));
            let pattern = trend(and(rising(), key()), vec![step("U", "u", None)]);
            let mut engine = three_groups(SasePattern::Within(Box::new(pattern), within));
            engine.add_negation("T".into(), Some(over.clone()));
            set_now(now(ms));
            engine.process(&event("T", 1, v));
            assert_eq!(engine.runs.len(), left, "after {ms} ms, v = {v}");
        }
        set_now(None);
    }

    /// Alone, a run reads its event and takes no fingerprint. One of several
    /// keeps the fingerprint it took until it takes another step, or
    /// another anchor.
    #[test]
    fn a_fingerprint_is_taken_when_an_event_asks_several_runs() {
        let none = Fingerprint::default();
        let mut engine = SaseEngine::new(trend(and(rising(), key()), vec![step("U", "u", None)]))
            .with_processing_time();
        let mut after = |event: Event| -> Vec<Fingerprint> {
            engine.process(&event);
            engine.runs.iter().map(|run| run.fingerprint).collect()
        };
        assert_eq!(after(event("S", 1, 0)), [none]);
        assert_eq!(after(event("T", 2, 1)), [none], "one run");
        assert_eq!(after(event("S", 2, 0)), [none, none]);
        let [one, two] = after(event("T", 3, 1))[..] else {
            panic!("two runs");
        };
        assert!(one != none && two != none && one != two);
        assert_eq!(after(event("T", 1, 1)), [none, two], "at the trend");
        assert_eq!(after(event("T", 1, 2)), [one, two]);
        assert_eq!(after(event("T", 1, 3)), [one, two], "one more point");
        assert_eq!(after(event("S", 2, 5)), [one, none], "another anchor");
    }
}
