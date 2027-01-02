//! SASE+ Engine

use std::sync::{Arc, LazyLock};
use std::time::Duration;

use chrono::{DateTime, Utc};
use rustc_hash::{FxHashMap, FxHashSet};
use varpulis_core::validate::match_conditions::{Judged, Tied};
use varpulis_core::{PartitionKey, Value};

use super::advance::{
    absence_follows_closure, advance_run_shared, complete_at_deadline, complete_run, could_take,
    holds_whatever_is_taken, join_ors, leave_or_families, of_the_group, offer_to_and, only_holds,
    passes_over, same_group, says_nothing, step_matches, taken_on_other_terms,
    takes_on_first_entry, AndOffer, Effects, Fork, Listed, OnOtherTerms, OrLeft, OrsLeft,
    RunAdvanceResult, Step, Uncounted,
};
use super::ahead::{apart, offer, Ahead, HeldAhead, LateRunsCut, ReadAhead, ReadingOn};
use super::and_op::take_evicted;
use super::backpressure::{
    BackpressureStrategy, ProcessResult, ProcessStats, ProcessWarning, SaseExtendedStats,
};
use super::completed::{Completed, Matches};
use super::deadlines::{ListedDeadlines, PartitionDeadlines};
use super::each::{take_past_the_list, Asks, Look, Waited};
use super::event_index::EventTypeIndex;
use super::event_parts::{rest_holds, EventParts};
use super::event_time::{EventTimeConfig, EventTimeManager, EventTimeResult};
use super::fingerprint::Fingerprints;
use super::fits::{Held, Paths, Stands};
use super::interval_tree::Slot;
use super::kept::{KeptRuns, Late, Left, LetGo, PastEnd, Room, RoomFor, PART};
use super::kleene::{KleeneCapture, KleeneLimits};
use super::late_step::{back_to_its_time, AtItsTime};
use super::metrics::SaseMetrics;
use super::negation::NegationConstraint;
use super::nfa::{Nfa, NfaCompiler, Place, State, StateType};
use super::open_closure::{ends_late, resume_beside_the_closure};
use super::partition::Partition;
use super::predicate::{eval_predicate, predicate_references_alias, quietly, take_without_value};
use super::run::{Arrival, OrFamily, Run};
use super::run_index::{in_reading_order, Earlier, Files, IndexPlan, ParkKey, RunIndex, Woken};
use super::steps::{is_wait, StepClocks, Steps};
use super::types::{
    EmissionMode, GlobalNegation, MatchResult, Predicate, SasePattern, SaseStats,
    SelectionStrategy, SharedEvent, StackEntry, TimeSemantics, MAX_ENUMERATION_RESULTS,
    MAX_KLEENE_EVENTS,
};
use crate::clock::Timestamp;
use crate::ExprEvaluator;

/// Whether the clock of a pattern, at `own`, has passed `run`, which waits for
/// one of its `steps`: a restore keeps such a run apart from the others
/// ([`SaseEngine::keep_the_passed`]).
fn is_passed(run: &Run, steps: &Steps, own: DateTime<Utc>) -> bool {
    run.is_timed_out_event_time(own)
        && !run.invalidated
        && steps.waits_for_a_step(run.current_state)
}

/// PERF: Static empty captured map to avoid allocations in try_start_run
static EMPTY_CAPTURED: LazyLock<FxHashMap<String, SharedEvent>> = LazyLock::new(FxHashMap::default);

/// The clock that ends a pattern's runs, under event time.
#[derive(Clone, Copy, Debug)]
enum Clock {
    /// Its own: the latest time read, less its tolerance.
    Own,
    /// Its host's, which ends them ([`SaseEngine::follow_host_clock`]).
    Host,
}

/// The SASE+ pattern matching engine.
///
/// Compiles a [`SasePattern`] into an NFA and maintains active partial-match
/// runs, advancing them as new events arrive.  Supports partition-by
/// optimization, backpressure, event-time semantics, and instrumentation.
pub struct SaseEngine {
    /// Compiled NFA
    pub(crate) nfa: Nfa,
    /// Active runs
    pub runs: Vec<Run>,
    /// Maximum concurrent runs
    max_runs: usize,
    /// Event selection strategy
    strategy: SelectionStrategy,
    /// Partition-by field: the runs are kept apart by its value
    partition_by: Option<String>,
    /// The runs of each partition. IDX-03: each partition may file its
    /// waiting runs in its own predicate index (`Partition`).
    pub partitioned_runs: FxHashMap<PartitionKey, Partition>,
    /// The event-time deadlines the partitioned runs hold, each with its
    /// partition, in order: the watermark sweep visits the partitions
    /// holding a run it has made due, instead of every partition on every
    /// event. Exact between two events: a pair is here exactly while a run
    /// of its partition holds its deadline, as a restore builds it
    /// (`rebuild_deadlines`).
    partition_deadlines: PartitionDeadlines,
    /// The same, of the runs in `runs`, for a pattern without partitions.
    listed_deadlines: ListedDeadlines,
    /// What its runs wait for, when its host gives the clock of each type
    /// ([`Self::follow_step_clocks`]).
    steps: Option<Steps>,
    /// The types whose clocks it asks for ([`Self::asked_types`]).
    asked: Box<[Arc<str>]>,
    /// What it has read ahead of a source that lags.
    ahead: Option<Ahead>,
    /// The runs long past their end that wait for a step whose events can
    /// still come. They are in none of the lists, indexes and partitions
    /// above, so an event in time order visits none of them.
    kept: KeptRuns,
    /// The runs that made room at a bound and may be lost
    /// ([`Self::count_the_lost`]). In no snapshot.
    let_go: LetGo,
    /// How many events the pattern has read since its last sweep
    /// ([`Self::sweep`]), counted from its [`turn`] before the first.
    unswept: u8,
    /// The watermark at the last sweeps, the latest first.
    swept_at: [Option<DateTime<Utc>>; STAYS],
    /// Global negation conditions that invalidate active runs
    global_negations: Vec<GlobalNegation>,
    /// Time semantics (processing time vs event time)
    time_semantics: TimeSemantics,
    /// Whose clock ends its runs.
    clock: Clock,
    /// The event time its clock has reached: every run whose deadline is
    /// before it has ended or is `kept`, but for those `behind_from` speaks
    /// of, and, in a pattern that leaves them where they are for a while,
    /// those it has passed since it last swept them out.
    pub watermark: Option<DateTime<Utc>>,
    /// The earliest deadline a run can hold that the watermark had passed
    /// when the clock last ended runs, or that an event behind it can have
    /// started or moved a run to since: that run ends, or is kept, a next
    /// time the clock ends runs. No deadline before it was passed then;
    /// `None` when none was.
    behind_from: Option<DateTime<Utc>>,
    /// Maximum out-of-orderness tolerance for watermark generation
    max_out_of_orderness: Duration,
    /// Maximum observed event timestamp (for watermark generation)
    pub max_timestamp: Option<DateTime<Utc>>,
    /// [`Self::held_at_restore`].
    held_at_restore: Option<DateTime<Utc>>,
    /// BP-01: Backpressure strategy
    backpressure: BackpressureStrategy,
    /// Cumulative count of runs dropped due to backpressure: those not opened
    /// at the cap, and those that gave their place there while an event they
    /// waited for could still come: at once where how late their events came alone
    /// kept them open, or where more are awaited than the cap over all the keys
    /// allows; the others as such an event comes.
    pub total_runs_dropped: u64,
    /// Cumulative count of runs evicted due to backpressure.
    pub total_runs_evicted: u64,
    /// Cumulative count of runs created since engine creation.
    pub total_runs_created: u64,
    /// Cumulative count of runs that completed with a match.
    pub total_runs_completed: u64,
    /// Cumulative count of events a step's condition could not judge: the
    /// event was of the step's type, a run waited there (or the step starts
    /// the pattern), and the condition had no true/false value for it (a
    /// missing field, a type mismatch, a failed call), so the run did not
    /// take it. One per event, however many runs or steps it was offered
    /// to; not kept in a checkpoint. The predicate index hands back every
    /// run that would read a comparison without a value, so, while the
    /// input event's budget lasts, the count is the same with the index and
    /// without (`run_index`).
    pub total_events_without_value: u64,
    /// Cumulative count of events that a closure took past those it lists, where a later
    /// step, an absence, a `.not()` or a condition on the closure's event asks each: such
    /// an event waits for nothing, and gives no match. One per event, however many runs
    /// took it so; not kept in a checkpoint.
    pub total_closure_events_unasked: u64,
    /// See [`Self::late_runs_cut`]: what the pattern holds `ahead` counts there too.
    late_runs_cut: Arc<LateRunsCut>,
    /// Cumulative count of events an open run hid for being stamped before
    /// the latest event it took ([`Run::hides`], H45), and could have taken
    /// in a step (`advance::could_take`): under event time, a step out of
    /// order. One per event, however many runs hid it. Kept in a
    /// checkpoint.
    pub total_steps_out_of_order: u64,
    /// Cumulative count of events for which a run let go, at its cap, of one
    /// that waited in its AND and that an operand could still take
    /// ([`crate::and_op::AndState::waiting`]). One per event that comes,
    /// however many runs let go of one. Kept in a checkpoint.
    pub total_and_events_evicted: u64,
    /// Optional expression evaluator for Expr predicates
    evaluator: Option<Arc<dyn ExprEvaluator>>,
    /// IDX-01: Event type index for O(1) state lookup
    event_type_index: EventTypeIndex,
    /// ET-01: Event-time manager for robust late event handling
    event_time_manager: Option<EventTimeManager>,
    /// ET-01: Event-time configuration
    event_time_config: EventTimeConfig,
    /// MET-01: Comprehensive metrics
    metrics: Arc<SaseMetrics>,
    /// MET-01: Whether instrumented processing is enabled
    instrumentation_enabled: bool,
    /// Maximum events in a single Kleene closure before accumulation stops.
    /// Bounds the 2^n growth of `.subsets()`. Default: `MAX_KLEENE_EVENTS` (20).
    max_kleene_events: u32,
    /// How many matches one run gives under `.subsets()`, at most.
    /// Default: `MAX_ENUMERATION_RESULTS` (10 000).
    max_enumeration_results: usize,
    /// PERF(Opt5): Last time cleanup_timeouts() actually ran
    last_cleanup: Timestamp,
    /// PERF(Opt5): Minimum interval between cleanup_timeouts() invocations
    cleanup_interval: Duration,
    /// User-specified emission mode override. `None` means auto-resolve from
    /// the NFA: greedy patterns (`.increasing()`/`.decreasing()`) → Longest,
    /// otherwise → Each.
    pub(crate) emission_mode_override: Option<EmissionMode>,
    /// Whether an event completes one match at most ([`Self::with_latest`]).
    latest: bool,
    /// IDX-02: when the run index is used (`with_predicate_index`).
    index_mode: IndexMode,
    /// IDX-02: no state of the pattern can be planned, so the index is
    /// never built.
    index_unplannable: bool,
    /// IDX-02: non-partitioned runs filed by the values their next step
    /// compares against. Built on first use, and only while the engine's
    /// shape allows it (`sync_run_index`).
    run_index: Option<Box<RunIndex>>,
    /// How the indexes file runs, planned once for all of them when the
    /// first is needed.
    index_plan: Option<Arc<IndexPlan>>,
    /// The runs leaving the list during a pass, kept from one pass to the
    /// next with their room.
    leaving: Leaving,
    /// The parts of the conditions that read the event alone, read once per
    /// event before any run ([`EventParts`]).
    parts: EventParts,
    /// What a restore asks of the runs it brings back
    /// ([`Self::judge_restored_runs`]), each with the state of its step: a run at it,
    /// or past it, took its event.
    judged_again: Vec<(usize, Judged)>,
    /// [`Self::with_fields_tied`].
    tied: Tied,
    /// Where the runs stand with respect to the pattern's trends: one run
    /// per group ([`Self::open_runs`]).
    trends: Trends,
    /// The trends whose groups an event tells apart without reading their
    /// condition ([`Fingerprints`]).
    fingerprints: Fingerprints,
    /// How many times a base moved without opening a run.
    #[cfg(test)]
    pub(crate) bases_moved: u64,
    /// How many times a copy that found no free place had the open runs looked over.
    #[cfg(test)]
    looks_for_room: u64,
    /// How many partitions were looked over for runs past their end.
    #[cfg(test)]
    partitions_looked_over: u64,
    /// How many runs the events have visited, listed or woken.
    #[cfg(test)]
    visited: u64,
}

/// IDX-02: in `Auto` mode, the number of non-partitioned runs from which the
/// engine files them in the predicate index.
///
/// IDX-03: under `partition by`, the number of runs of one partition from
/// which that partition files them in its own index.
pub const INDEX_ON_RUNS: usize = 8;

/// IDX-02: in `Auto` mode, the number of runs under which the engine puts
/// them back in the visited list (IDX-03: of one partition, under
/// `partition by`).
///
/// Lower than [`INDEX_ON_RUNS`], so a count hovering around the threshold
/// does not move runs back and forth.
pub const INDEX_OFF_RUNS: usize = 4;

/// IDX-02: in `Auto` mode, the number of listed runs (IDX-03: of one
/// partition) from which those are filed too that a type alone finds.
///
/// The next step of such a run compares nothing with an earlier event. Well above [`INDEX_ON_RUNS`]: an event that is not for such a run passes
/// it over at its type, which costs less than filing it does as long as they
/// are few.
pub const INDEX_BY_TYPE_ON_RUNS: usize = 64;

/// IDX-02: in `Auto` mode, the number of these runs, with those listed, under
/// which they are listed again as they move.
pub const INDEX_BY_TYPE_OFF_RUNS: usize = 32;

/// IDX-02: when the predicate index is used.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IndexMode {
    /// From [`INDEX_ON_RUNS`] runs on, down to [`INDEX_OFF_RUNS`], where a
    /// step finds runs by a value; from [`INDEX_BY_TYPE_ON_RUNS`] on, down to
    /// [`INDEX_BY_TYPE_OFF_RUNS`], for those that a type alone finds.
    Auto,
    /// Whatever the number of runs.
    Always,
    /// Never.
    Never,
}

impl IndexMode {
    /// What the runs of a list call for, `listed` there and the others in its
    /// `index`: whether there is to be one, and which runs it files (the
    /// thresholds of one that is there differ, see [`INDEX_OFF_RUNS`]).
    /// `by_value`: whether a step of the pattern finds runs by a value.
    fn wants(self, listed: usize, index: Option<&RunIndex>, by_value: bool) -> Option<Files> {
        match self {
            Self::Never => return None,
            Self::Always => return Some(Files::All),
            Self::Auto => {}
        }
        let (runs, by_type) = index.map_or((listed, listed), |index| {
            (listed + index.len(), listed + index.by_type_alone())
        });
        let (least, least_by_type) = match index.map(RunIndex::files) {
            None => (INDEX_ON_RUNS, INDEX_BY_TYPE_ON_RUNS),
            Some(Files::ByValue) => (INDEX_OFF_RUNS, INDEX_BY_TYPE_ON_RUNS),
            Some(Files::All) => (INDEX_OFF_RUNS, INDEX_BY_TYPE_OFF_RUNS),
        };
        if by_type >= least_by_type {
            Some(Files::All)
        } else {
            (by_value && runs >= least).then_some(Files::ByValue)
        }
    }

    /// `VARPULIS_SASE_INDEX=1` forces the index, `0` disables it; anything
    /// else leaves the automatic default.
    fn from_env() -> Self {
        match std::env::var("VARPULIS_SASE_INDEX").as_deref() {
            Ok("1") => Self::Always,
            Ok("0") => Self::Never,
            _ => Self::Auto,
        }
    }
}

/// How many events there are from one sweep to the next
/// ([`SaseEngine::sweep`]).
const SWEEP: u8 = 8;

/// For how many sweeps a run stays where it is past its end, at the least.
const STAYS: usize = 4;

/// At which event of [`SWEEP`] a pattern sweeps, by what it says. So those of a
/// program do not all end their runs at one event, and the memory that the runs
/// of one leave serves the next.
fn turn(pattern: &SasePattern) -> u8 {
    format!("{pattern:?}").bytes().fold(0, u8::wrapping_add) % SWEEP
}

impl std::fmt::Debug for SaseEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SaseEngine")
            .field("nfa", &self.nfa)
            .field("runs", &self.runs.len())
            .field("parked_runs", &self.parked_run_count())
            .field("kept_runs", &self.kept.len())
            .field("max_runs", &self.max_runs)
            .field("strategy", &self.strategy)
            .field("partition_by", &self.partition_by)
            .field("partitioned_runs", &self.partitioned_runs.len())
            .field("global_negations", &self.global_negations)
            .field("time_semantics", &self.time_semantics)
            .field("watermark", &self.watermark)
            .field("behind_from", &self.behind_from)
            .field("max_out_of_orderness", &self.max_out_of_orderness)
            .field("backpressure", &self.backpressure)
            .field("total_runs_dropped", &self.total_runs_dropped)
            .field("total_runs_evicted", &self.total_runs_evicted)
            .field("total_runs_created", &self.total_runs_created)
            .field("total_runs_completed", &self.total_runs_completed)
            .field(
                "total_events_without_value",
                &self.total_events_without_value,
            )
            .field(
                "total_closure_events_unasked",
                &self.total_closure_events_unasked,
            )
            .field("late_runs_cut", &self.late_runs_cut())
            .field("total_steps_out_of_order", &self.total_steps_out_of_order)
            .field("total_and_events_evicted", &self.total_and_events_evicted)
            .field("instrumentation_enabled", &self.instrumentation_enabled)
            .field("max_kleene_events", &self.max_kleene_events)
            .field("max_enumeration_results", &self.max_enumeration_results)
            .field("emission_mode_override", &self.emission_mode_override)
            .finish_non_exhaustive()
    }
}

/// Retain the runs matching `keep` within each partition, then drop partitions
/// that went empty.
///
/// Without the empty-partition removal, high-cardinality or short-lived
/// ("poison") partition keys leave empty `Vec`s behind in `partitioned_runs`
/// forever — an unbounded memory leak for streams partitioned on something like
/// a session id or request id.
///
/// IDX-03: a partition's parked runs expire by their wall-clock deadline
/// (`now`), as `keep` drops the visited ones.
fn retain_and_evict_empty_partitions<F: Fn(&Run) -> bool>(
    partitioned_runs: &mut FxHashMap<PartitionKey, Partition>,
    deadlines: &mut PartitionDeadlines,
    keep: F,
    now: Timestamp,
) {
    partitioned_runs.retain(|key, partition| {
        partition.runs.retain(|run| {
            let kept = keep(run);
            if !kept {
                deadlines.release(run, key);
            }
            kept
        });
        if let Some(index) = partition.index.as_mut() {
            index.expire_processing_time(now, |run| {
                deadlines.release(&run, key);
            });
        }
        !partition.is_empty()
    });
}

/// IDX-02, IDX-03: build or release the index of `partition` so that it has
/// one that files the runs `wanted`, or none. The plan is computed on the first
/// build, from `nfa`, and shared by every index of the engine; when no state can
/// be planned, `unplannable` is set and no index is built, as where only those
/// that a value finds are wanted and none does.
fn sync_index(
    partition: &mut Partition,
    wanted: Option<Files>,
    plan: &mut Option<Arc<IndexPlan>>,
    unplannable: &mut bool,
    nfa: &Nfa,
    expressions: bool,
) {
    let Some(files) = wanted else {
        partition.release_index();
        return;
    };
    if let Some(index) = partition.index.as_mut() {
        let files_more = files == Files::All && index.files() != files;
        index.file(files);
        if !files_more {
            return;
        }
    }
    if plan.is_none() {
        *plan = IndexPlan::new(nfa, expressions);
    }
    let Some(plan) = plan.as_ref() else {
        // No state of this pattern can be planned: stop asking.
        *unplannable = true;
        return;
    };
    if files == Files::ByValue && !plan.by_value {
        return;
    }
    let mut index =
        (partition.index.take()).unwrap_or_else(|| Box::new(RunIndex::with_plan(Arc::clone(plan))));
    index.file(files);
    // The runs already waiting move in, as far as they can, with room for
    // half as many again (the threshold is crossed one run at a time).
    let waiting = partition.runs.len();
    index.reserve_exact(waiting + waiting / 2);
    let mut leaving = Leaving::default();
    for (at, run) in partition.runs.iter().enumerate() {
        if let Some(key) = index.key_for(run) {
            leaving.file(at, key);
        }
    }
    leaving.take_out(&mut partition.runs, Some(&mut index), drop);
    // The list keeps its capacity otherwise: as many whole runs again, empty,
    // in every partition that moved its runs in.
    partition.runs.shrink_to(partition.runs.len());
    partition.index = Some(index);
}

/// What happened to `or` families during one pass over the runs: the
/// copies made of runs, those that wait for the other events of a closure among
/// them, the members that left their `or`, and the alternatives whose copy died
/// otherwise, as (family, first state of the alternative).
#[derive(Default)]
struct OrPass {
    forks: Vec<Fork>,
    left: Vec<OrLeft>,
    /// What the closures of those that left list ([`Effects::listed`]).
    listed: Vec<Listed>,
    /// From where on `left` is what the last run to have left an `or` left, and its copies.
    last: usize,
    released: Vec<Followed>,
}

/// An alternative of an `or` that a run follows, or followed until it ended.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Followed {
    family: u64,
    /// Its first state.
    entry: usize,
    /// The way of the run through it ([`OrFamily::way`]).
    way: u64,
}

impl OrPass {
    /// Move what a run's advance did to its `or`s into the pass, leaving none
    /// of it in `effects` for the next run.
    fn take(&mut self, effects: &mut Effects) {
        self.forks.append(&mut effects.forks);
        self.last = self.left.len();
        self.left.append(&mut effects.left);
        self.listed.append(&mut effects.listed);
    }

    /// The members that win the `or`s left during the pass. In each, the leftmost
    /// alternative (lowest rank) wins, and one member for each of the ways that went
    /// through it ([`OrFamily::way`]). Two that leave it on one way are told apart by the
    /// `or` inside it, which they leave too; the one created first wins among equals. So
    /// the outcome depends neither on the order the pass visited them in nor on how the
    /// run forked, and one alternative wins every `or` that its members left.
    ///
    /// An event of a closure that some of them had let go has its winners among the others.
    fn winners(&self) -> OrsLeft {
        let all = &self.left;
        // The ranks of a member from an `or` it left inwards: what it left on
        // one event stands together, outermost first.
        let ranks = |at: usize| {
            let same = move |l: &&OrLeft| l.seq == all[at].seq;
            all[at..].iter().take_while(same).map(|l| l.rank)
        };
        let or = |at: &usize| (all[*at].family, all[*at].group);
        let way = |at: &usize| (or(at), all[*at].way);
        // The first on each way, the ways of one `or` together.
        let mut first: Vec<usize> = (0..all.len()).collect();
        first.sort_unstable_by(|one, other| {
            let by_seq = || all[*one].seq.cmp(&all[*other].seq);
            let by_rank = || ranks(*one).cmp(ranks(*other)).then_with(by_seq);
            way(one).cmp(&way(other)).then_with(by_rank)
        });
        let mut let_go: Vec<_> = self.listed.iter().filter(|listed| listed.gone).collect();
        let_go.sort_unstable_by_key(|listed| listed.seq);
        let all_in_order = if let_go.is_empty() {
            Vec::new()
        } else {
            first.clone()
        };
        first.dedup_by_key(|at| way(at));
        let mut winners = Vec::with_capacity(first.len());
        for ways in first.chunk_by(|one, next| or(one) == or(next)) {
            winners.extend(leftmost(ways.iter().map(|&at| all[at])));
        }
        let mut winners = OrsLeft::new(winners);
        for left in all_in_order.chunk_by(|one, next| or(one) == or(next)) {
            self.won_by_those_that_held(left, &let_go, &mut winners);
        }
        winners
    }

    /// Add to `winners`, for each event that a member had let go as it left one `or`, those
    /// among the others: `left` are the places of all that left it, by way, the first on each
    /// before those that it beats, and `let_go` the events that all of the pass had let go, by
    /// the number of each run.
    #[inline(never)]
    fn won_by_those_that_held(&self, left: &[usize], let_go: &[&Listed], winners: &mut OrsLeft) {
        let left: Vec<OrLeft> = left.iter().map(|&at| self.left[at]).collect();
        let members: FxHashSet<u64> = left.iter().map(|l| l.seq).collect();
        let mut by_event: FxHashMap<_, (&SharedEvent, FxHashSet<u64>)> = FxHashMap::default();
        for seq in members {
            let of_it = &let_go[let_go.partition_point(|listed| listed.seq < seq)..];
            for listed in of_it.iter().take_while(|listed| listed.seq == seq) {
                let of_the_event = by_event.entry(Arc::as_ptr(&listed.event));
                let (_, by) = of_the_event.or_insert_with(|| (&listed.event, FxHashSet::default()));
                by.insert(seq);
            }
        }
        for (event, by) in by_event.into_values() {
            let held = left.iter().copied().filter(|l| !by.contains(&l.seq));
            let mut first: Vec<OrLeft> = held.collect();
            first.dedup_by_key(|l| l.way);
            let won = leftmost(first.iter().copied()).collect();
            winners.add(left[0], Arc::clone(event), won);
        }
    }

    /// End the families that the `winners` left ([`Self::winners`]). Every member that
    /// this ends ([`Run::others_left`]) is marked invalidated in `runs` (the caller
    /// sweeps them out), or dropped from the forks, where the copy that a loser left to
    /// wait goes with it. What the losers of a tie gave goes from `completed`.
    fn settle(
        &mut self,
        nfa: &Nfa,
        runs: &mut [Run],
        winners: &OrsLeft,
        completed: &mut Vec<Completed>,
    ) {
        if self.left.is_empty() {
            return;
        }
        if winners.one_had_let_go() {
            self.settle_for_each(nfa, runs, winners, completed);
        } else {
            let losers = self.left.iter().filter(|l| !winners.holds(l));
            let losers: FxHashSet<u64> = losers.map(|l| l.seq).collect();
            for run in runs.iter_mut() {
                run.others_left(nfa, winners);
                run.invalidated |= losers.contains(&run.seq);
            }
            let ends = |r: &Run| r.or_families.iter().any(|m| m.is_left(winners, None));
            let lost = |f: &Fork| {
                losers.contains(&f.run.seq) || (f.waits && losers.contains(&f.of)) || ends(&f.run)
            };
            self.forks.retain(|fork| !lost(fork));
            if !losers.is_empty() {
                completed.retain(|done| !losers.contains(&done.seq()));
            }
        }
        self.left.clear();
        self.listed.clear();
        self.last = 0;
    }

    /// [`Self::settle`] where one of those that left had let go an event of its closure: each
    /// member ends, and each loser, for the events that the winners held.
    #[inline(never)]
    fn settle_for_each(
        &mut self,
        nfa: &Nfa,
        runs: &mut [Run],
        winners: &OrsLeft,
        completed: &mut Vec<Completed>,
    ) {
        // By its number, what each left, and the events of its closure that waited.
        let mut own: FxHashMap<u64, (Vec<OrLeft>, Vec<&SharedEvent>)> = FxHashMap::default();
        for left in &self.left {
            own.entry(left.seq).or_default().0.push(*left);
        }
        for listed in self.listed.iter().filter(|listed| !listed.gone) {
            let (_, waiting) = own.entry(listed.seq).or_default();
            waiting.push(&listed.event);
        }
        let loses = |seq: u64, event: Option<&SharedEvent>| {
            let of_it = own.get(&seq);
            of_it.is_some_and(|(left, _)| left.iter().any(|l| winners.beat(l, event)))
        };
        // No copy waits where a run left an `or` at this event: a step that asks each event of
        // the closure is in no alternative, and an `and` that only holds the event goes on.
        let settle = |run: &mut Run| {
            run.others_left(nfa, winners);
            let seq = run.seq;
            if own.contains_key(&seq) {
                run.goes_on_without(nfa, |event| loses(seq, event));
            }
        };
        for run in runs.iter_mut() {
            settle(run);
        }
        self.forks.retain_mut(|fork| {
            settle(&mut fork.run);
            !fork.run.invalidated
        });
        completed.retain_mut(|done| {
            let seq = done.seq();
            match own.get(&seq) {
                Some((_, waiting)) if !waiting.is_empty() => {
                    done.keep(waiting.iter().map(|event| !loses(seq, Some(event))))
                }
                _ => !loses(seq, None),
            }
        });
    }

    /// Whether the run numbered `seq` left an `or` during this pass. Such a
    /// run stays listed until the pass settles its families: it may lose a
    /// tie there, and the settle only sweeps the listed runs. The pass then
    /// files it if it can be (`file_settled`), as a restore does. Asked right
    /// after the visit of the run.
    fn left_now(&self, seq: u64) -> bool {
        self.left[self.last..].iter().any(|l| l.seq == seq)
    }

    /// The `seq` of each run that left an `or` during this pass, sorted.
    fn left_seqs(&self) -> Vec<u64> {
        let mut seqs: Vec<u64> = self.left.iter().map(|l| l.seq).collect();
        seqs.sort_unstable();
        seqs
    }

    /// Note that `run`, a member of `or` families, ended at `state` other than by its
    /// family settling (refuted, evicted): the alternative it followed is
    /// open to the run before the `or` again. One that was to take the next event there
    /// ([`State::strict`]) leaves it closed, as the run before would be over if it had no
    /// other: under strict contiguity such a run is still there only in the closure before
    /// the `or`, and its alternative was to start at the event that forked it.
    fn release(&mut self, nfa: &Nfa, state: usize, run: &Run) {
        if !nfa.states[state].strict {
            released_alternatives(nfa, run, &mut self.released);
        }
    }

    /// Give the released alternatives back to the runs before their `or`.
    fn reopen(&mut self, nfa: &Nfa, runs: &mut [Run]) {
        reopen_alternatives(nfa, runs, &self.forks, &self.released);
        self.released.clear();
    }
}

/// Of the first to leave one `or` on each `way`, those of the leftmost alternative.
fn leftmost(ways: impl Iterator<Item = OrLeft> + Clone) -> impl Iterator<Item = OrLeft> {
    let leftmost = ways.clone().map(|l| l.rank).min();
    ways.filter(move |l| Some(l.rank) == leftmost)
}

/// The alternatives `run` follows in its `or` families. The run before an `or` follows
/// none.
fn released_alternatives(nfa: &Nfa, run: &Run, out: &mut Vec<Followed>) {
    for m in &run.or_families {
        if !m.forked.is_empty() {
            continue;
        }
        if let Some(&entry) = nfa.or_groups[m.group].entries.get(m.rank) {
            let (family, way) = (m.family, m.way);
            out.push(Followed { family, entry, way });
        }
    }
}

/// An evicted run's alternatives, given back to the runs before their `or`.
fn release_evicted(nfa: &Nfa, runs: &mut [Run], victim: &Run) {
    if victim.or_families.is_empty() {
        return;
    }
    let mut released = Vec::new();
    released_alternatives(nfa, victim, &mut released);
    reopen_alternatives(nfa, runs, &[], &released);
}

/// The runs before an `or` may start these alternatives again, but for one that a run goes
/// through another way still, among `runs` and `forks`: a copy that a step after `each`
/// made there, one that holds events of a closure apart, or the run that it was made from.
fn reopen_alternatives(nfa: &Nfa, runs: &mut [Run], forks: &[Fork], released: &[Followed]) {
    if released.is_empty() {
        return;
    }
    let of = |a: &Followed| (a.family, a.entry);
    let mut followed = Vec::new();
    if nfa.waited.is_some() || nfa.states.iter().any(|state| state.each) {
        let copies = forks.iter().map(|fork| &fork.run);
        for run in runs.iter().chain(copies).filter(|run| !run.invalidated) {
            released_alternatives(nfa, run, &mut followed);
        }
        let mut asked: Vec<_> = released.iter().map(of).collect();
        asked.sort_unstable();
        followed.retain(|f| asked.binary_search(&of(f)).is_ok());
    }
    followed.sort_unstable_by_key(|f| (of(f), f.way));
    // Its ways in their order: all are that of `a`, or the first or the last is not.
    let is_free = |a: &&Followed| {
        let ways = &followed[followed.partition_point(|f| of(f) < of(a))..];
        let ways = &ways[..ways.partition_point(|f| of(f) == of(a))];
        [ways.first(), ways.last()]
            .into_iter()
            .flatten()
            .all(|f| f.way == a.way)
    };
    let mut released: Vec<_> = released.iter().filter(is_free).map(of).collect();
    released.sort_unstable();
    for run in runs.iter_mut() {
        for m in &mut run.or_families {
            m.forked
                .retain(|&t| released.binary_search(&(m.family, t)).is_err());
        }
    }
}

/// The copies a pass forked, in the order of the runs they were forked
/// from (`parent`, by `seq`), each numbered afresh in that order, with `numbers`
/// in a row ([`Nfa::numbers_a_run`]). One that waits on for events of a closure has
/// its number already, right after its parent's.
///
/// A copy is numbered when its parent forks it, in the order the pass
/// visits the parents, and that order depends on the list's history and on
/// the predicate index (woken runs come last, in the index's order). Copies
/// are admitted in their numbering, which decides which one a full run cap
/// keeps, and their matches later come out in it. Numbering them by parent
/// makes both independent of the visit order.
fn in_parent_order(mut forks: Vec<Fork>, numbers: u32) -> Vec<Fork> {
    if forks.len() < 2 && numbers == 1 {
        return forks;
    }
    // Stable: a parent's own copies keep the order it forked them in.
    forks.sort_by_key(|fork| (fork.of, fork.run.seq));
    for fork in forks.iter_mut().filter(|fork| !fork.waits) {
        fork.run.seq = Run::next_seqs(numbers);
    }
    forks
}

/// Put the runs that completed in the order they were created. An event
/// visits the listed runs and then the woken ones, each in that order, so
/// they need putting together.
fn in_creation_order(completed: &mut [Completed]) {
    completed.sort_by_key(Completed::seq);
}

/// The runs that completed in several partitions, `by_key`, in the order of
/// their keys, as windows that close at one instant come.
fn in_key_order(
    mut by_key: Vec<(PartitionKey, Vec<Completed>)>,
) -> impl Iterator<Item = Completed> {
    by_key.sort_by(|(a, _), (b, _)| a.cmp(b));
    by_key.into_iter().flat_map(|(_, matches)| matches)
}

/// Put `runs` back in the order the engine created them (`seq`), the
/// order an event visits them in. A list keeps that order as runs come and
/// go; it loses it only when the index hands back runs it does not file
/// again, or a copy takes its parent's place, and one merge (a stable
/// sort) puts it back.
fn back_in_creation_order(runs: &mut [Run]) {
    if !runs.is_sorted_by_key(|r| r.seq) {
        runs.sort_by_key(|r| r.seq);
    }
}

/// The listed runs that leave the list, by position in increasing order,
/// each ended or filed in the index under its key. They are taken out
/// together once the list has been visited, so the list keeps its order.
/// The engine keeps one from pass to pass, and its room with it.
#[derive(Default)]
struct Leaving {
    at: Vec<usize>,
    keys: Vec<Option<ParkKey>>,
}

impl Leaving {
    /// The run at `at` ended: it is dropped.
    fn end(&mut self, at: usize) {
        self.at.push(at);
        self.keys.push(None);
    }

    /// The run at `at` waits on a step the index files it on, under `key`.
    fn file(&mut self, at: usize, key: ParkKey) {
        self.at.push(at);
        self.keys.push(Some(key));
    }

    /// Take the runs out of `runs`, the others keeping their order: file in
    /// `index` those that have a key, and hand the ended ones to `ended`.
    /// Leaves `self` empty, with its room, for the next pass.
    fn take_out(
        &mut self,
        runs: &mut Vec<Run>,
        mut index: Option<&mut RunIndex>,
        mut ended: impl FnMut(Run),
    ) {
        let Self { at, keys } = self;
        if at.is_empty() {
            return;
        }
        let (mut position, mut next) = (0, 0);
        let taken = runs.extract_if(.., |_| {
            let leaves = at.get(next) == Some(&position);
            next += usize::from(leaves);
            position += 1;
            leaves
        });
        for (run, key) in taken.zip(keys.drain(..)) {
            match (key, index.as_deref_mut()) {
                (Some(key), Some(index)) => index.insert(run, key),
                _ => ended(run),
            }
        }
        at.clear();
    }
}

/// The runs an event can be for that it visits after the list: those in the
/// list's index, and those kept past their end.
struct Apart<'a> {
    index: Option<&'a mut RunIndex>,
    kept: &'a mut KeptRuns,
}

impl Apart<'_> {
    #[inline]
    fn run_mut(&mut self, at: Woken) -> &mut Run {
        match (at, &mut self.index) {
            (Woken::Filed(slot), Some(index)) => index.run_mut(slot),
            (Woken::Filed(slot) | Woken::Kept(slot), _) => self.kept.run_mut(slot),
        }
    }

    #[inline]
    fn remove(&mut self, at: Woken) -> Run {
        match (at, &mut self.index) {
            (Woken::Filed(slot), Some(index)) => index.remove(slot),
            (Woken::Filed(slot) | Woken::Kept(slot), _) => self.kept.remove(slot),
        }
    }
}

/// Add to `woken` the kept runs `late` found, but for those whose step
/// refuses the event for what it carries (`refuses`, by state).
fn wake_late(late: &[Late], refuses: impl Fn(usize) -> bool, woken: &mut Vec<(u64, Woken)>) {
    let read = late.iter().filter(|late| !refuses(late.state));
    woken.extend(read.map(|late| (late.seq, Woken::Kept(late.slot))));
}

/// What visiting a run did to it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Visit {
    /// The event left it as it was (`RunAdvanceResult::NoMatch`, `Stays`): a woken
    /// run stays where the index filed it.
    Unmoved,
    /// It took the event and lives on.
    Moved,
    /// It ended.
    Ended,
}

impl Visit {
    /// The visit whose run lives on when `keep`, and was left as it was
    /// when `unmoved`.
    const fn of(keep: bool, unmoved: bool) -> Self {
        if !keep {
            Self::Ended
        } else if unmoved {
            Self::Unmoved
        } else {
            Self::Moved
        }
    }
}

/// Whether a run that `advanced` so is as it was before the event.
const fn is_unmoved(advanced: &RunAdvanceResult) -> bool {
    matches!(
        advanced,
        RunAdvanceResult::NoMatch | RunAdvanceResult::Stays
    )
}

/// Where the runs of a pattern with a trend stand with respect to it, read
/// once at load: one run per group ([`SaseEngine::open_runs`]).
#[derive(Debug, Default)]
struct Trends {
    /// By state, the trend a run there is at or waits for: empty without a
    /// trend.
    sites: Box<[Option<TrendSite>]>,
    /// The states of the anchor steps, past the pattern's first step, that
    /// take an event in place of a waiting run's anchor
    /// ([`TrendSite::rebind`]).
    rebinds: Box<[usize]>,
    /// Every run the pattern's start opens holds a trend's base or its
    /// first point: none starts inside an anchor step of several events
    /// (an `and`, a sequence in an `or`), nor before an anchor step.
    opens_at_sites: bool,
    /// A run the pattern's start opens at a trend's site holds, under each
    /// key, the value the event holds there: each key reads a field (not a
    /// path) through the alias of every step that opens such a run, or
    /// through the closure's own. What the open runs noted of the event's
    /// group is then the group of the run it opens.
    keyed_by_event: bool,
    /// The steps the pattern's start opens its runs at, in the order it
    /// tries them, when each completes a trend's anchor step alone: the
    /// anchor is one step, or an `or` of single steps. A run waiting there
    /// for the trend holds its base only, and the event that moves the base
    /// opens no other run ([`SaseEngine::move_base`]). None otherwise.
    anchors: Box<[usize]>,
}

/// A state a run is at a trend from ([`Trends`]).
#[derive(Debug, Clone, Copy)]
struct TrendSite {
    /// The trend's state.
    trend: usize,
    /// The run waits for the trend's first point: it holds the trend's
    /// base, and nothing of the trend.
    waiting: bool,
    /// At the trend of a pattern that starts with it and has a step after
    /// it: a run that holds one event of it holds only the trend's base.
    first_is_base: bool,
    /// The trend's anchor step is the pattern's first step, or the trend
    /// is, or, for a trend right after another trend, the other trend's
    /// is: a run that arrives at a waiting site, completing the anchor
    /// step, takes the place of its group's run waiting for the trend
    /// ([`SaseEngine::settle_arrivals`]), and the group's run keeps the
    /// group from any other ([`Offered::group_holds`]).
    first: bool,
    /// Past the pattern's first step, an anchor step of one step, or an
    /// `or` of single steps: the range of [`Trends::rebinds`] that holds
    /// their states, each of which takes an event in place of the waiting
    /// run's anchor. `None` for an anchor step that is an `and` or holds a
    /// sequence, which keeps the anchor that completed it first, and for one after
    /// `each`, where each event that it takes is the anchor of a run.
    rebind: Option<(u32, u32)>,
}

/// The anchor step a run waiting at a trend's site has completed, by the
/// states that complete it ([`Trends::of`]).
enum AnchorStep<'n> {
    /// One step.
    Single(usize),
    /// An `or`: its alternatives.
    Or(&'n crate::nfa::OrGroup),
    /// An `and`: its state.
    And(usize),
}

impl<'n> AnchorStep<'n> {
    /// The anchor step that `ends`, the states a run arrives at as it
    /// completes it, close: the widest `or` whose alternatives end there,
    /// the `and` they join, or a step. `None` for anything else (a
    /// closure, whose next step hangs off a state of its own).
    fn of(nfa: &'n Nfa, ends: &[usize]) -> Option<Self> {
        let end = *ends.first()?;
        if let Some(group) = nfa
            .or_groups
            .iter()
            .filter(|g| ends.iter().all(|e| g.ends.contains(e)))
            .max_by_key(|g| g.inside.len())
        {
            return Some(Self::Or(group));
        }
        if ends.len() > 1 {
            return None;
        }
        if let Some(and) = nfa.states.iter().position(|s| {
            s.and_config
                .as_ref()
                .is_some_and(|config| config.join_state == end)
        }) {
            return Some(Self::And(and));
        }
        nfa.states[end]
            .event_type
            .is_some()
            .then_some(Self::Single(end))
    }

    /// The states of its single steps: the steps that complete it alone.
    fn singles(&self, nfa: &Nfa) -> Vec<usize> {
        let single = |s: usize| {
            nfa.states[s].state_type == StateType::Normal && nfa.states[s].event_type.is_some()
        };
        match self {
            Self::Single(state) => vec![*state],
            Self::Or(group) => group
                .entries
                .iter()
                .copied()
                .filter(|e| group.ends.contains(e) && single(*e))
                .collect(),
            Self::And(_) => Vec::new(),
        }
    }

    /// Whether each of its alternatives is a single step.
    fn all_single(&self, nfa: &Nfa) -> bool {
        match self {
            Self::Single(_) => true,
            Self::Or(group) => self.singles(nfa).len() == group.entries.len(),
            Self::And(_) => false,
        }
    }
}

impl Trends {
    fn of(nfa: &Nfa) -> Self {
        if !nfa.has_greedy_kleene() {
            return Self::default();
        }
        let start = &nfa.states[nfa.start_state];
        // Where the runs the pattern's start opens begin.
        let opening: Vec<usize> = start
            .transitions
            .iter()
            .chain(
                start
                    .epsilon_transitions
                    .iter()
                    .flat_map(|&e| &nfa.states[e].transitions),
            )
            .copied()
            .collect();
        let first = |state: usize| opening.contains(&state);
        let mut sites = vec![None; nfa.states.len()].into_boxed_slice();
        let mut rebinds: Vec<usize> = Vec::new();
        // The states the start opens a run at that holds a trend's base or
        // point.
        let mut at_sites: Vec<usize> = Vec::new();
        let mut keyed_by_event = true;
        // The trends whose first point follows no anchor step.
        let mut unanchored = Vec::new();
        for (trend, state) in nfa.states.iter().enumerate().filter(|(_, s)| s.is_greedy) {
            let keys = state.trend_group.as_ref().map_or(&[][..], |g| &g.keys[..]);
            let own = state.alias.as_deref();
            // A run the start opens at `opens` holds the event under the
            // alias of `opens`'s step, and as its last event.
            let mut keyed = |opens: &[usize]| {
                keyed_by_event &= keys.iter().all(|key| {
                    key.path.len() == 1
                        && (own == Some(key.alias.as_str())
                            || opens.iter().all(|&s| {
                                nfa.states[s].alias.as_deref() == Some(key.alias.as_str())
                            }))
                });
            };
            if first(trend) {
                at_sites.push(trend);
                keyed(&[trend]);
            }
            sites[trend] = Some(TrendSite {
                trend,
                waiting: false,
                first_is_base: first(trend) && !state.has_epsilon_to_accept,
                first: first(trend),
                rebind: None,
            });
            let (mut anchored, mut anchored_first) = (false, false);
            // The anchor steps the trend's first point follows, by where a
            // run that completed one waits: where it arrived, or at the first
            // of the absences between the anchor and the trend.
            for (at, ends) in nfa.waits_for(trend) {
                let Some(anchor) = AnchorStep::of(nfa, &ends) else {
                    continue;
                };
                let at_first = match &anchor {
                    AnchorStep::Single(state) => first(*state),
                    AnchorStep::Or(group) => group.prevs.contains(&nfa.start_state),
                    AnchorStep::And(and) => first(*and),
                };
                // After `each`, the run before the anchor opens one with the event; after
                // `strict`, the event is not the next one.
                let has_a_word = matches!(anchor, AnchorStep::Single(at)
                    if nfa.states[at].each || nfa.is_the_next_at(at));
                let rebind = (!at_first && !has_a_word && anchor.all_single(nfa)).then(|| {
                    let from = rebinds.len() as u32;
                    rebinds.extend(anchor.singles(nfa));
                    (from, rebinds.len() as u32)
                });
                if at_first {
                    let singles = anchor.singles(nfa);
                    keyed(&singles);
                    at_sites.extend(singles);
                }
                sites[at] = Some(TrendSite {
                    trend,
                    waiting: true,
                    first_is_base: false,
                    first: at_first,
                    rebind,
                });
                anchored |= true;
                anchored_first |= at_first;
            }
            // A run at the trend is past an anchor step that is the
            // pattern's first, or the trend is.
            if let Some(site) = sites[trend].as_mut() {
                site.first |= anchored_first;
            }
            if !anchored {
                unanchored.push(trend);
            }
        }
        // A trend that follows a closure (another trend) keeps its group as
        // the trend before it does: from the pattern's first step when the
        // pattern opens runs there.
        let opens = sites.iter().flatten().any(|site| site.first);
        for trend in unanchored {
            if let Some(site) = sites[trend].as_mut() {
                site.first |= opens;
            }
        }
        let one_step = |s: usize| {
            nfa.states[s].state_type == StateType::Normal
                && nfa
                    .or_split(nfa.start_state, s)
                    .is_none_or(|g| nfa.or_groups[g].ends.contains(&s))
        };
        let opens_at_sites = opening.iter().all(|s| at_sites.contains(s));
        let anchors = if opens_at_sites && opening.iter().all(|&s| one_step(s)) {
            opening
        } else {
            Vec::new()
        };
        Self {
            sites,
            rebinds: rebinds.into_boxed_slice(),
            opens_at_sites,
            keyed_by_event,
            anchors: anchors.into_boxed_slice(),
        }
    }

    /// Where the runs of `nfa` stand with respect to its trends, with their
    /// fingerprints there, once each state where the base of a trend moves has the
    /// absences that hold it ([`State::hold_the_base`]).
    fn read_in(nfa: &mut Nfa) -> (Self, Fingerprints) {
        let trends = Self::of(nfa);
        for (at, site) in trends.sites.iter().enumerate() {
            // They stand before each alternative of the anchor step.
            let anchor = site.and_then(|site| trends.anchors_past_the_first(site).first());
            let before = anchor.map(|&anchor| nfa.absences_before(anchor));
            nfa.states[at].hold_the_base = before.unwrap_or_default().into_boxed_slice();
        }
        let trend_of = |at| trends.site(at).map(|site| site.trend);
        let fingerprints = Fingerprints::of(nfa, trend_of);
        (trends, fingerprints)
    }

    /// The states that take an event in place of the anchor of a run that waits
    /// at `site` ([`TrendSite::rebind`]).
    fn anchors_past_the_first(&self, site: TrendSite) -> &[usize] {
        let range = site.rebind.map(|(from, to)| from as usize..to as usize);
        range.map_or(&[], |range| &self.rebinds[range])
    }

    /// Whether an absence before the anchor of `run`, which waits at `site` for the first
    /// point of its trend, forbids `event`, read after the step before that absence: no later
    /// event completes the anchor step for the run. The anchor itself can be one that they
    /// forbid, as an event that takes the step is not inside the gap that it closes.
    ///
    /// `hidden`: the run hides the event ([`Run::hides`]), so its time says whether it is
    /// in the gap, after the step before. The conditions read what the run held there.
    #[allow(clippy::too_many_arguments)]
    #[inline]
    fn holds_the_base(
        &self,
        site: TrendSite,
        nfa: &Nfa,
        run: &Run,
        event: &varpulis_core::Event,
        hidden: bool,
        evaluator: Option<&dyn ExprEvaluator>,
        parts: &EventParts,
    ) -> bool {
        // Asked for each open run: most patterns have no such absence.
        let absences = &nfa.states[run.current_state].hold_the_base;
        !absences.is_empty()
            && self.one_holds_the_base(absences, site, nfa, run, event, hidden, evaluator, parts)
    }

    /// [`Self::holds_the_base`], where the states of `absences` are there.
    #[allow(clippy::too_many_arguments)]
    #[inline(never)]
    fn one_holds_the_base(
        &self,
        absences: &[usize],
        site: TrendSite,
        nfa: &Nfa,
        run: &Run,
        event: &varpulis_core::Event,
        hidden: bool,
        evaluator: Option<&dyn ExprEvaluator>,
        parts: &EventParts,
    ) -> bool {
        let mut absences = absences
            .iter()
            .filter_map(|&at| nfa.states[at].negation_info.as_ref())
            .filter(|absence| absence.forbidden_type == *event.event_type)
            .peekable();
        if absences.peek().is_none() {
            return false;
        }
        let from = hidden.then(|| run.began_before_the_anchor()).flatten();
        if from.is_some_and(|from| event.timestamp < from) {
            return false;
        }
        let anchors = self.anchors_past_the_first(site).iter();
        let aliases = anchors.filter_map(|&at| nfa.states[at].alias.as_deref());
        let captured = run.captured_before_the_anchor(aliases);
        absences.any(|absence| absence.forbids(event, &captured, evaluator, parts))
    }

    /// Whether the pattern has a trend.
    #[inline]
    const fn any(&self) -> bool {
        !self.sites.is_empty()
    }

    /// The trend a run at `state` is at or waits for.
    #[inline]
    fn site(&self, state: usize) -> Option<TrendSite> {
        self.sites.get(state).copied().flatten()
    }

    /// Whether `run`, past its `within` at `event`, is at a trend or
    /// waiting for it, and `event` of its group and ends it
    /// ([`Self::ends_by`]): it does as the clock would, and then counts as if
    /// the group had no run.
    fn ends_at(
        &self,
        nfa: &Nfa,
        run: &Run,
        event: &varpulis_core::Event,
        mode: EmissionMode,
        evaluator: Option<&dyn ExprEvaluator>,
    ) -> bool {
        self.site(run.current_state)
            .is_some_and(|site| of_the_group(&nfa.states[site.trend], run, event, evaluator))
            && self.ends_by(nfa, run, &event.event_type, mode)
    }

    /// Whether an event of `event_type` and of the group of `run`, at a trend or
    /// waiting for it, ends the run where it is past its `within`. When time
    /// completes the run, one of the trend's type does, as a dip does: the
    /// group's readings have come that far. One of another type says nothing of
    /// them. With an absence after the trend no event does: the clock ends the
    /// run, once the type the absence forbids has come that far too, as it ends
    /// a run whose group has gone silent ([`SaseEngine::holding_types`]).
    fn ends_by(&self, nfa: &Nfa, run: &Run, event_type: &str, mode: EmissionMode) -> bool {
        let Some(site) = self.site(run.current_state) else {
            return false;
        };
        let state = &nfa.states[run.current_state];
        if !is_wait(nfa, state, mode != EmissionMode::Each) {
            return true;
        }
        takes_type(&nfa.states[site.trend], event_type) && !absence_follows_closure(nfa, state)
    }
}

/// Whether the step at `state` takes events of `event_type`.
fn takes_type(state: &State, event_type: &str) -> bool {
    state
        .event_type
        .as_deref()
        .is_none_or(|of| of == event_type)
}

/// What the open runs did with an event, as far as the runs it opens go
/// ([`SaseEngine::open_runs`]).
#[derive(Debug, Default)]
struct Offered {
    /// A run took the event, to extend or complete it: under `.stnm()` it
    /// opens no run.
    consumed: bool,
    /// A run of the event's group at a trend whose anchor step is the
    /// pattern's first step, at the trend or waiting for its first point,
    /// keeps the group: it took the event into its trend, or the event did
    /// not continue the trend (a dip), says nothing about it (without the
    /// value the trend compares) or is hidden from the run (stamped before
    /// its latest event). The event opens no run that holds the trend's
    /// base.
    group_holds: bool,
    /// The runs, by `seq`, that keep the group so and that follow an alternative
    /// of an `or`, or have a copy that does: one that the event ended, as it
    /// completed another alternative, keeps it no more ([`SaseEngine::holds`]).
    hold_in_an_or: Seqs,
    /// The runs, by `seq`, that hold only their trend's base, at the
    /// pattern's first step, and did not take the event, of their group, as
    /// the trend's first point: a run the event opens that holds the
    /// trend's base replaces them, so that a trend starts at the last event
    /// before its first point.
    giving_way: Seqs,
    /// The runs, by `seq`, that the event moved into their trend's site
    /// from inside an anchor step that is the pattern's first step (the
    /// second half of an `and`, the last step of a sequence in an `or`):
    /// each takes the place of its group's run waiting for the trend
    /// ([`SaseEngine::settle_arrivals`]).
    arrived: Vec<u64>,
    /// The runs at a trend, or waiting for it, that the event, of their
    /// group and stamped past their `within`, ended as the clock would.
    ended: usize,
    /// Those, by `seq`, that wait for a step whose events can still come:
    /// kept, they are of the group no more ([`SaseEngine::keep_aside`]).
    aside: Vec<u64>,
    /// How late the event comes ([`StepClocks::late_by`]).
    late: Duration,
}

/// Runs of the event's group, by `seq`: a group has one run at a trend or
/// waiting for it, as a rule, and one run takes no list.
#[derive(Debug, Default)]
enum Seqs {
    #[default]
    None,
    One(u64),
    Several(Vec<u64>),
}

impl Seqs {
    fn push(&mut self, seq: u64) {
        match self {
            Self::None => *self = Self::One(seq),
            Self::One(first) => *self = Self::Several(vec![*first, seq]),
            Self::Several(seqs) => seqs.push(seq),
        }
    }

    const fn as_slice(&self) -> &[u64] {
        match self {
            Self::None => &[],
            Self::One(seq) => std::slice::from_ref(seq),
            Self::Several(seqs) => seqs.as_slice(),
        }
    }
}

impl Offered {
    /// `run`, of the event's group, keeps it ([`Self::group_holds`]).
    fn keeps_its_group(&mut self, run: &Run) {
        if run.or_families.is_empty() {
            self.group_holds = true;
        } else {
            self.hold_in_an_or.push(run.seq);
        }
    }

    /// Note what `run`, of a pattern with a trend, at `before` until the
    /// event, did with `event` (`advanced`). The index parks no run at a
    /// trend or waiting for its first point ([`crate::run_index`]), so the
    /// runs it leaves unwoken have nothing to note.
    #[allow(clippy::too_many_arguments)]
    fn note_trend(
        &mut self,
        trends: &Trends,
        nfa: &Nfa,
        run: &mut Run,
        before: usize,
        advanced: &RunAdvanceResult,
        event: &SharedEvent,
        evaluator: Option<&dyn ExprEvaluator>,
        parts: &EventParts,
    ) {
        let Some(site) = trends.site(run.current_state) else {
            return;
        };
        match advanced {
            // Into the trend: its first point, or one more.
            RunAdvanceResult::Continue | RunAdvanceResult::CompleteAndContinue
                if !site.waiting
                    && run
                        .last_event()
                        .is_some_and(|last| Arc::ptr_eq(last, event)) =>
            {
                if site.first {
                    self.keeps_its_group(run);
                }
                run.base_stays = false;
            }
            // Out of an anchor step, the pattern's first, that it was in.
            RunAdvanceResult::Continue
                if site.waiting && site.first && trends.site(before).is_none() =>
            {
                self.arrived.push(run.seq);
            }
            // It took its anchor.
            RunAdvanceResult::Continue if site.waiting => {
                run.base_stays =
                    trends.holds_the_base(site, nfa, run, event, false, evaluator, parts);
            }
            // The run did not take it. A copy may have, for a step after the trend, or hold
            // it in an `and` there: for the run, which is in its trend still, it is an event
            // like any other that the trend does not take.
            RunAdvanceResult::Continue
            | RunAdvanceResult::CompleteAndContinue
            | RunAdvanceResult::Stays
            | RunAdvanceResult::Held
            | RunAdvanceResult::NoMatch => {
                self.not_taken(trends, site, nfa, run, event, evaluator, parts);
            }
            _ => {}
        }
    }

    /// `run`, at `site`, did not take `event`: it refused it, or passed
    /// over it (an event of another type than the steps it waits for). It
    /// moves the trend's base to it, unless an absence before the anchor step has it
    /// stay ([`Run::base_stays`]), which this event can do for those after it.
    #[allow(clippy::too_many_arguments)]
    fn not_taken(
        &mut self,
        trends: &Trends,
        site: TrendSite,
        nfa: &Nfa,
        run: &mut Run,
        event: &SharedEvent,
        evaluator: Option<&dyn ExprEvaluator>,
        parts: &EventParts,
    ) {
        if !run.base_stays {
            self.move_the_base(trends, site, nfa, run, event, evaluator, parts);
            run.base_stays = trends.holds_the_base(site, nfa, run, event, false, evaluator, parts);
        }
    }

    /// An event of another group leaves the run as it is. Holding only its
    /// trend's base, the run moves the base to an event of its group that
    /// says something about the trend and that the anchor step takes. At
    /// the pattern's first step, a run the event opens with that base
    /// takes its place. Past it, an anchor step of one step, or an `or` of
    /// single steps, takes the event in place of the run's anchor, the run
    /// keeping its earlier steps and its `within`. Otherwise the run keeps
    /// its group.
    #[allow(clippy::too_many_arguments)]
    fn move_the_base(
        &mut self,
        trends: &Trends,
        site: TrendSite,
        nfa: &Nfa,
        run: &mut Run,
        event: &SharedEvent,
        evaluator: Option<&dyn ExprEvaluator>,
        parts: &EventParts,
    ) {
        let trend = &nfa.states[site.trend];
        if !of_the_group(trend, run, event, evaluator) {
            return;
        }
        let base_only = site.waiting || (site.first_is_base && run.took_one_event());
        if !base_only || says_nothing(trend, event) {
            if site.first {
                self.keeps_its_group(run);
            }
            return;
        }
        if site.first {
            self.giving_way.push(run.seq);
            return;
        }
        // At an absence, the run stays there; otherwise it is at the step
        // that took its anchor.
        let moves = nfa.states[run.current_state].state_type != StateType::Negation;
        for &anchor in trends.anchors_past_the_first(site) {
            let step = &nfa.states[anchor];
            if step_matches(event, step, &run.captured, evaluator, parts, false) {
                let now = Timestamp::now();
                let arrival = Arrival {
                    now,
                    late: self.late,
                    place: 0,
                };
                run.anchor_again(Arc::clone(event), step.alias.as_deref(), arrival);
                if moves {
                    run.current_state = anchor;
                }
                self.consumed = true;
                return;
            }
        }
    }

    /// `run` hides `event`, stamped before its latest event: a run of the
    /// event's group at a trend, or waiting for it, keeps its group. One that waits past
    /// an absence keeps its base from there on where the event is one that the absence
    /// forbids, stamped after the step before it.
    fn hidden(
        &mut self,
        trends: &Trends,
        nfa: &Nfa,
        run: &mut Run,
        event: &varpulis_core::Event,
        evaluator: Option<&dyn ExprEvaluator>,
        parts: &EventParts,
    ) {
        if let Some(site) = trends.site(run.current_state) {
            if site.first && of_the_group(&nfa.states[site.trend], run, event, evaluator) {
                self.keeps_its_group(run);
            }
            run.base_stays |= trends.holds_the_base(site, nfa, run, event, true, evaluator, parts);
        }
    }
}

/// Give each late run of `runs` that `ends` says is late no more its deadline
/// back, `held` in all, and return the earliest of those.
fn no_longer_late<'a>(
    runs: impl Iterator<Item = &'a mut Run>,
    held: u32,
    ends: impl FnMut(&mut Run) -> bool,
) -> Option<DateTime<Utc>> {
    let mut ends = ends;
    let over = runs.filter_map(|run| ends(run).then_some(run.event_time_deadline));
    let mut found = 0;
    let first = over
        .take(held as usize)
        .inspect(|_| found += 1)
        .flatten()
        .min();
    debug_assert_eq!(found, held, "the late runs of one end");
    first
}

/// Whether the runs the index files at `state` wait for a step whose parts
/// that read the event alone refuse the event ([`EventParts`]): the index
/// wakes none of them.
fn refuses_after(nfa: &Nfa, parts: &EventParts, state: usize) -> bool {
    matches!(nfa.states[state].transitions[..], [next] if parts.refuses_step(next))
}

/// IDX-02: file in `index` the runs that left an `or` during the pass that
/// has just settled their families (`left`, sorted by `seq`), each that has
/// a key, given to `filed` first. The others keep their place in `runs`.
fn file_settled(
    runs: &mut Vec<Run>,
    index: &mut RunIndex,
    left: &[u64],
    leaving: &mut Leaving,
    mut filed: impl FnMut(&Run),
) {
    for (at, run) in runs.iter().enumerate() {
        if left.binary_search(&run.seq).is_ok() {
            if let Some(key) = index.key_for(run) {
                filed(run);
                leaving.file(at, key);
            }
        }
    }
    leaving.take_out(runs, Some(index), drop);
}

/// What a watermark completes as it ends runs: an absence whose deadline it
/// passed, and a closure that ends the pattern, whose `within` it passed.
struct Ending<'a> {
    nfa: &'a Nfa,
    watermark: DateTime<Utc>,
    limits: KleeneLimits,
    mode: EmissionMode,
}

impl Ending<'_> {
    /// Add to `completed` what the watermark completes on `run`, dated at the
    /// deadline that completed it.
    fn end(&self, run: &mut Run, completed: &mut Vec<Completed>) {
        let passed = |of: &NegationConstraint| of.is_confirmed_event_time(self.watermark);
        if let Some(absence) = confirm_absences(self.nfa, run, passed) {
            let done = complete_run(run, self.limits, self.mode, self.nfa);
            completed.extend(done.map(|done| done.at(absence.event_time_deadline)));
        }
        if run.is_timed_out_event_time(self.watermark) {
            let deadline = run.event_time_deadline;
            let done = complete_at_deadline(self.nfa, run, self.limits, self.mode);
            completed.extend(done.map(|done| done.at(deadline)));
        }
    }
}

/// Take from `run` each absence whose deadline has `passed`, the run moving
/// on to where it leads. Returns the one that completes the pattern: landing
/// on Accept means the pattern completed *because time passed*, which is the
/// whole point of a negated step: "A happened, and B did not follow within
/// D". The run then gives the matches it would give had an event completed
/// it ([`complete_run`]): one per event of its closure under `.each()`, one
/// per subset under `.subsets()`, one under `.longest()`.
fn confirm_absences(
    nfa: &Nfa,
    run: &mut Run,
    passed: impl Fn(&NegationConstraint) -> bool,
) -> Option<NegationConstraint> {
    let mut completes = None;
    // The last watched first: the run ends where the first of them leads.
    for at in (0..run.pending_negations.len()).rev() {
        if !passed(&run.pending_negations[at]) {
            continue;
        }
        let absence = run.pending_negations.remove(at);
        run.current_state = absence.next_state;
        if nfa.states[absence.next_state].state_type == StateType::Accept {
            completes = Some(absence);
        }
    }
    completes
}

/// Add to `completed` what the wall clock completes on `run`, whose deadline it
/// may have passed: an absence, and a closure that ends the pattern.
fn end_on_the_wall_clock(
    nfa: &Nfa,
    run: &mut Run,
    limits: KleeneLimits,
    mode: EmissionMode,
    completed: &mut Vec<Completed>,
) {
    if run.invalidated {
        return;
    }
    if confirm_absences(nfa, run, NegationConstraint::is_confirmed_processing_time).is_some() {
        completed.extend(complete_run(run, limits, mode, nfa));
    }
    if run.is_timed_out() {
        completed.extend(complete_at_deadline(nfa, run, limits, mode));
    }
}

impl SaseEngine {
    /// Create a new engine that matches the given pattern.
    pub fn new(pattern: SasePattern) -> Self {
        let mut nfa = NfaCompiler::new().compile(&pattern);
        // IDX-01: Build event type index from NFA
        let event_type_index = EventTypeIndex::from_nfa(&nfa);
        let parts = EventParts::new(&nfa, &[], None);
        let (trends, fingerprints) = Trends::read_in(&mut nfa);
        let mut engine = Self {
            nfa,
            runs: Vec::new(),
            max_runs: 10000,
            strategy: SelectionStrategy::SkipTillAnyMatch,
            partition_by: None,
            partitioned_runs: FxHashMap::default(),
            partition_deadlines: PartitionDeadlines::default(),
            listed_deadlines: ListedDeadlines::default(),
            steps: None,
            asked: Box::default(),
            ahead: None,
            kept: KeptRuns::default(),
            let_go: LetGo::default(),
            unswept: turn(&pattern),
            swept_at: [None; STAYS],
            global_negations: Vec::new(),
            // WITHIN measures the distance between the events themselves, not
            // the distance between their arrivals. Defaulting to event time is
            // what makes `.within()` mean anything on a replayed log; opt back
            // out with `with_processing_time()`.
            time_semantics: TimeSemantics::EventTime,
            clock: Clock::Own,
            watermark: None,
            behind_from: None,
            max_out_of_orderness: Duration::from_secs(0),
            max_timestamp: None,
            held_at_restore: None,
            backpressure: BackpressureStrategy::default(),
            total_runs_dropped: 0,
            total_runs_evicted: 0,
            total_runs_created: 0,
            total_runs_completed: 0,
            total_events_without_value: 0,
            total_closure_events_unasked: 0,
            late_runs_cut: Arc::default(),
            total_steps_out_of_order: 0,
            total_and_events_evicted: 0,
            event_type_index,
            event_time_manager: None,
            event_time_config: EventTimeConfig::default(),
            metrics: Arc::new(SaseMetrics::new()),
            instrumentation_enabled: false,
            max_kleene_events: MAX_KLEENE_EVENTS,
            max_enumeration_results: MAX_ENUMERATION_RESULTS,
            last_cleanup: Timestamp::now(),
            cleanup_interval: Duration::from_millis(100),
            evaluator: None,
            emission_mode_override: None,
            latest: false,
            index_mode: IndexMode::from_env(),
            index_unplannable: false,
            run_index: None,
            index_plan: None,
            leaving: Leaving::default(),
            parts,
            judged_again: Vec::new(),
            tied: Tied::default(),
            trends,
            fingerprints,
            #[cfg(test)]
            bases_moved: 0,
            #[cfg(test)]
            looks_for_room: 0,
            #[cfg(test)]
            partitions_looked_over: 0,
            #[cfg(test)]
            visited: 0,
        };
        engine.let_each_wait();
        engine
    }

    /// How many times an event left a run alone, of another group by their
    /// fingerprints.
    #[cfg(test)]
    pub(crate) const fn runs_left_alone(&self) -> u64 {
        self.fingerprints.left_alone
    }

    /// Have every run read every event, and every base that moves at the
    /// pattern's first step open a run: the engine a test compares this one
    /// with.
    #[cfg(test)]
    pub(crate) fn make_plain(&mut self) {
        self.fingerprints = Fingerprints::default();
        self.trends.anchors = Box::default();
    }

    /// IDX-02: index waiting runs by the captured values their next step
    /// compares against, so an event visits the runs it can advance
    /// instead of every run.
    ///
    /// A run waiting for `B where id == a.id` is filed under `a.id`; one
    /// waiting for `B where price >= a.lo and price < a.hi` under the
    /// interval. One whose next step compares nothing with an earlier event is
    /// filed by the type of the event it waits for, and one in an `and` by the
    /// operands it lacks. Runs the index cannot file, or whose state it cannot
    /// plan, stay in the list every event visits. Matches, and their order, are
    /// the same with and without it.
    ///
    /// By default the engine uses the index once it holds
    /// [`INDEX_ON_RUNS`] non-partitioned runs, and stops below
    /// [`INDEX_OFF_RUNS`]: under a few runs, visiting them all is cheaper.
    /// The runs that a type alone finds are filed from
    /// [`INDEX_BY_TYPE_ON_RUNS`] listed ones on, down to
    /// [`INDEX_BY_TYPE_OFF_RUNS`]. Under `partition by` each partition decides alone, on its own runs:
    /// an event visits only its partition's runs, so that is the count the
    /// index saves visits on.
    /// `true` uses it whatever the number of runs, `false` never. The
    /// `VARPULIS_SASE_INDEX` environment variable sets the default: `1` for
    /// always, `0` for never.
    ///
    /// Inactive (every run visited, as without it) under strict contiguity
    /// or with global negations. A run that waits for a step after `strict`
    /// ([`SasePattern::Strict`]) is visited too.
    pub fn with_predicate_index(mut self, enabled: bool) -> Self {
        self.index_mode = if enabled {
            IndexMode::Always
        } else {
            IndexMode::Never
        };
        if !enabled {
            self.release_run_index();
        }
        self
    }

    /// IDX-02: number of runs currently held by the run indexes: the
    /// non-partitioned one and, under `partition by`, every partition's.
    pub fn parked_run_count(&self) -> usize {
        self.listed_parked_count()
            + self
                .partitioned_runs
                .values()
                .map(Partition::parked_run_count)
                .sum::<usize>()
    }

    /// The runs parked in the index of the non-partitioned runs.
    fn listed_parked_count(&self) -> usize {
        self.run_index.as_deref().map_or(0, RunIndex::len)
    }

    /// IDX-02: the runs held by the index of the non-partitioned runs, in no
    /// particular order. A checkpoint must include them: they are not in
    /// `runs`. A partition's are [`Partition::parked_runs`].
    pub fn parked_runs(&self) -> impl Iterator<Item = &Run> {
        self.run_index.iter().flat_map(|index| index.runs())
    }

    /// The runs past their end that wait for a step whose events can still
    /// come ([`SaseEngine::follow_step_clocks`]), each with the key of its
    /// partition, in no particular order. A checkpoint must include them:
    /// they are neither in `runs` nor in `partitioned_runs`, nor parked.
    pub fn kept_runs(&self) -> impl Iterator<Item = (Option<&PartitionKey>, &Run)> {
        self.kept.runs()
    }

    /// IDX-02: drop the runs held by the run indexes, and those kept past
    /// their end, for a restore that is about to replace every run.
    pub fn discard_parked_runs(&mut self) {
        self.kept.clear();
        self.run_index = None;
        for partition in self.partitioned_runs.values_mut() {
            partition.index = None;
        }
    }

    /// IDX-02: put the indexes' runs back in the visited lists and drop the
    /// indexes. They are rebuilt on the next event if the engine still
    /// allows it.
    fn release_run_index(&mut self) {
        if let Some(mut index) = self.run_index.take() {
            self.runs.extend(index.drain());
            back_in_creation_order(&mut self.runs);
            self.listed_deadlines.list(&self.runs);
        }
        for partition in self.partitioned_runs.values_mut() {
            partition.release_index();
        }
    }

    /// Whether an event can do nothing to a run but through the step it waits
    /// for, wherever that is: any event can end a run that takes the next one
    /// or its closure ([`Nfa::strict`]), and one a `.not()` forbids cancels it.
    fn steps_decide_alone(&self) -> bool {
        !self.nfa.strict && self.files_runs()
    }

    /// Whether runs can be filed by the step they wait for, those of the states that
    /// allow it: an event that a `.not()` forbids cancels a run at any.
    fn files_runs(&self) -> bool {
        self.global_negations.is_empty()
    }

    /// IDX-02: whether the shape of the engine allows an index at all.
    fn index_usable(&self) -> bool {
        !self.index_unplannable && self.files_runs()
    }

    /// Whether comparisons written as expressions can be planned
    /// ([`IndexPlan::new`]).
    fn plans_expressions(&self) -> bool {
        self.evaluator
            .as_deref()
            .is_some_and(ExprEvaluator::indexable_comparisons)
    }

    /// Read how a late event finds the runs the pattern keeps, before it
    /// keeps the first.
    fn plan_kept(&mut self) {
        if self.steps.is_some() && !self.kept.is_planned() {
            let expressions = self.plans_expressions();
            let filed = self.files_runs();
            self.kept.plan(&self.nfa, expressions, filed);
        }
    }

    /// Put the kept runs back with the others, where the clock finds them the
    /// next time it ends runs: what a late event finds them by changes.
    fn release_kept(&mut self) {
        for (key, run) in self.kept.dissolve() {
            if let Some(end) = run.event_time_deadline {
                self.note_behind(end);
            }
            self.list_again(vec![run], key);
        }
    }

    /// IDX-02: whether the runs not partitioned are filed in the predicate
    /// index now (under `partition by`, see [`Partition::is_indexed`]). A
    /// checkpoint keeps it, and [`SaseEngine::restore_predicate_indexes`]
    /// puts it back.
    pub fn is_indexed(&self) -> bool {
        self.run_index.is_some()
    }

    /// IDX-02: the keys whose predicate index a restore puts back, for a
    /// checkpoint: those that have one, with a run that stays there. A restore
    /// takes out at once the runs that the pattern's clock has passed, which
    /// the clock leaves there for a while.
    pub fn indexed_keys(&self) -> impl Iterator<Item = &PartitionKey> {
        let clock = self.steps.as_ref().zip(self.watermark);
        let stays = move |run: &Run| {
            !run.invalidated && clock.is_none_or(|(steps, own)| !is_passed(run, steps, own))
        };
        let partitions = self.partitioned_runs.iter();
        partitions
            .filter(move |(_, runs)| runs.is_indexed() && runs.all_runs().any(stays))
            .map(|(key, _)| key)
    }

    /// IDX-02: once a restore has put the runs back
    /// ([`SaseEngine::resume_after_restore`]), put the predicate indexes
    /// back as the checkpoint had them: the index of the runs not
    /// partitioned as `listed` says, and each partition's as `partition`
    /// says for its key. An index that was on is on again below
    /// [`INDEX_ON_RUNS`] runs, as it stays on in an engine that never
    /// stopped.
    ///
    /// What the checkpoint does not say (`None`) follows the number of runs,
    /// as when they come one by one: an index from [`INDEX_ON_RUNS`] runs
    /// on. An index forced on or off ([`SaseEngine::with_predicate_index`])
    /// stays so, and an engine whose shape allows none has none.
    pub fn restore_predicate_indexes(
        &mut self,
        listed: Option<bool>,
        partition: impl Fn(&PartitionKey) -> Option<bool>,
    ) {
        let mode = self.index_mode;
        let expressions = self.plans_expressions();
        if self.index_plan.is_none() {
            self.index_plan = IndexPlan::new(&self.nfa, expressions);
        }
        let by_value = (self.index_plan.as_ref()).is_some_and(|plan| plan.by_value);
        // Which runs an index that was on filed is not said: no result tells.
        let wanted = |recorded: Option<bool>, runs: usize| match (mode, recorded) {
            (IndexMode::Auto, Some(false)) => None,
            (IndexMode::Auto, Some(true)) if by_value && runs < INDEX_BY_TYPE_OFF_RUNS => {
                Some(Files::ByValue)
            }
            (IndexMode::Auto, Some(true)) => Some(Files::All),
            _ => mode.wants(runs, None, by_value),
        };
        if self.partition_by.is_none() {
            let runs = self.runs.len() + self.listed_parked_count();
            let files = wanted(listed, runs).filter(|_| self.index_usable());
            self.set_run_index(files);
            return;
        }
        let shape_allows = self.files_runs();
        for (key, part) in &mut self.partitioned_runs {
            let on = shape_allows && !self.index_unplannable;
            sync_index(
                part,
                wanted(partition(key), part.len()).filter(|_| on),
                &mut self.index_plan,
                &mut self.index_unplannable,
                &self.nfa,
                expressions,
            );
        }
    }

    /// IDX-02: build the index if it was asked for and the engine allows it;
    /// release it if the engine no longer does.
    fn sync_run_index(&mut self) {
        let wanted = if self.index_usable() && self.partition_by.is_none() {
            let by_value = (self.index_plan.as_ref()).is_none_or(|plan| plan.by_value);
            let index = self.run_index.as_deref();
            self.index_mode.wants(self.runs.len(), index, by_value)
        } else {
            None
        };
        self.set_run_index(wanted);
    }

    /// IDX-02: [`sync_index`] for the runs not partitioned.
    fn set_run_index(&mut self, wanted: Option<Files>) {
        if wanted == self.run_index.as_deref().map(RunIndex::files) {
            return;
        }
        let expressions = self.plans_expressions();
        let mut all = Partition {
            runs: std::mem::take(&mut self.runs),
            index: self.run_index.take(),
        };
        sync_index(
            &mut all,
            wanted,
            &mut self.index_plan,
            &mut self.index_unplannable,
            &self.nfa,
            expressions,
        );
        (self.runs, self.run_index) = (all.runs, all.index);
        self.listed_deadlines.list(&self.runs);
    }

    /// IDX-02: file `run` in the index if it can be, else in `runs`.
    fn file_run(&mut self, run: Run) {
        if let Some(index) = self.run_index.as_mut() {
            if let Some(key) = index.key_for(&run) {
                index.insert(run, key);
                return;
            }
        }
        self.listed_deadlines.hold(&run);
        self.runs.push(run);
    }

    /// Override the emission mode for this engine. By default, the engine
    /// auto-resolves: monotonic patterns (`.increasing()`/`.decreasing()`)
    /// use `Longest`, all others use `Each` (one emit per Kleene event).
    pub fn with_emission_mode(mut self, mode: EmissionMode) -> Self {
        self.emission_mode_override = Some(mode);
        self.let_each_wait();
        self
    }

    /// Of the runs that one event completes, only the one that began last gives: its
    /// match, or those that its emission mode gives of it.
    ///
    /// An event that the pattern has read ahead of a source that lags
    /// ([`Self::follow_step_clocks`]) has given once a run that was open, or the first
    /// that comes behind, has gone on to it: a later one ends there without a match.
    ///
    /// It says nothing of a match that time completes: that of an absence, or of a
    /// closure, that ends the pattern.
    pub fn with_latest(mut self) -> Self {
        self.latest = true;
        self
    }

    /// What an event of the pattern's last closure has to meet to give a match
    /// under `.each()`: a condition on that event, read as the closure lists it,
    /// with the event at hand and those the run took before. An event that does not
    /// meet it is in the closure as any other, is counted with those before the
    /// next, and waits for nothing: no step takes an event for it.
    pub fn with_matches_where(mut self, condition: Predicate) -> Self {
        let mut closures = self.nfa.states.iter_mut().rev();
        let is_closure = |s: &&mut State| s.state_type == StateType::Kleene && s.self_loop;
        if let Some(last) = closures.find(is_closure) {
            last.gives = Some(Box::new(condition));
        }
        self.let_each_wait();
        self
    }

    /// The fields that say one thing of all the events of the pattern's last closure, by
    /// its own condition or by that of the stream it reads. A condition that reads no
    /// other of the closure's event is asked once for them all. The key of the partition
    /// has one value in them, said here or not.
    pub fn with_fields_tied(mut self, fields: Tied) -> Self {
        self.tied = fields;
        self.let_each_wait();
        self
    }

    /// Settle what the parts of the pattern ask of each event of its last closure
    /// ([`Nfa::let_each_wait`]), from what the engine knows now.
    fn let_each_wait(&mut self) {
        self.let_each_wait_where(false);
    }

    /// [`Self::let_each_wait`], where runs may have come back from a restore with events
    /// that wait no more (`some_are_gone`).
    fn let_each_wait_where(&mut self, some_are_gone: bool) {
        let each = self.resolved_emission_mode() == EmissionMode::Each;
        let mut tied = self.tied.clone();
        tied.fields.extend(self.partition_by.clone());
        let key = Tied {
            fields: self.partition_by.iter().cloned().collect(),
            ..Tied::default()
        };
        let evaluator = self.evaluator.as_deref();
        let expressions = evaluator.is_some_and(|e| e.indexable_comparisons());
        self.nfa.let_each_wait(
            each,
            some_are_gone,
            &tied,
            expressions,
            &mut self.global_negations,
        );
        (self.nfa).leave_closures_open(&key, &tied, &self.global_negations);
        let once = !self.opens_after(true);
        (self.nfa).let_steps_end_late(once, &key, &tied, &self.global_negations);
    }

    /// Whether time alone completes some of this pattern's matches: an
    /// absence (`-> NOT B`) whose deadline passes, or a closure that ends the
    /// pattern under `.longest()` or `.subsets()`, whose `within` ends it.
    pub fn completes_on_time(&self) -> bool {
        self.nfa.has_negation()
            || (self.nfa.has_final_kleene() && self.resolved_emission_mode() != EmissionMode::Each)
    }

    /// The event types whose clock holds back the deadlines time completes:
    /// the type an absence waits not to see, the type of a closure that ends
    /// the pattern under `.longest()` or `.subsets()`, or that an absence
    /// follows (the run takes its events while it waits), and the types of
    /// the `.not()` clauses. With the type of either closure comes that of the event that
    /// ends it (`all B until C`). Under `.strict()`, a closure that ends the pattern
    /// ends at the first event it refuses, so every type the pattern reads is
    /// among them. An event of one of them that comes late, but inside a run's
    /// `within`, cancels, extends or ends the run; so a run that time
    /// completes is complete once each of their clocks has passed its
    /// deadline, and a faster type, the one that opened the run say, does
    /// not decide it. A host that knows those clocks gives the pattern the
    /// slowest of them ([`Self::follow_host_clock`]); on its own clock, the
    /// pattern goes by the latest time read of any type, and its tolerance
    /// covers what comes later. Empty when time completes nothing.
    pub fn holding_types(&self) -> Box<[Arc<str>]> {
        let closure_extends = self.resolved_emission_mode() != EmissionMode::Each;
        // A negated step with a step after it completes nothing: that step
        // does, and the run has passed the negated one by then. Negated
        // steps that only negated steps follow, `A -> NOT B -> NOT C`, are
        // all waited out until the deadline.
        let ending: Vec<&str> = self
            .nfa
            .states
            .iter()
            .filter(|state| is_wait(&self.nfa, state, closure_extends))
            .flat_map(|state| {
                let waited = match &state.negation_info {
                    Some(info) => Some(info.forbidden_type.as_str()),
                    None => state.event_type.as_deref(),
                };
                let until = state.until.iter().map(|until| until.event_type.as_str());
                waited.into_iter().chain(until)
            })
            .collect();
        if ending.is_empty() {
            return Box::new([]);
        }
        let negations = self.global_negations.iter().map(|n| n.event_type.as_str());
        let states = self.nfa.states.iter();
        let any_ends =
            closure_extends && { states }.any(|state| state.strict && state.is_final_kleene());
        let read = any_ends.then(|| self.nfa.types_read());
        let mut types: Vec<Arc<str>> = Vec::new();
        for ty in ending
            .into_iter()
            .chain(negations)
            .chain(read.into_iter().flatten())
        {
            if !types.iter().any(|known| &**known == ty) {
                types.push(Arc::from(ty));
            }
        }
        types.into_boxed_slice()
    }

    /// Go by the clock of a host that knows what feeds each type the
    /// pattern reads, in place of the times of the events it reads, when
    /// time completes matches of the pattern ([`Self::holding_types`]). Time
    /// ends a run then only where the host says so, between two events
    /// ([`Self::complete_through`]): an event the pattern reads ends none by
    /// its time. A pattern whose every match comes with an event keeps its
    /// own clock, which only drops its runs. The host sets it once the
    /// pattern has its modes and its `.not()`s.
    pub fn follow_host_clock(&mut self) {
        if self.time_semantics == TimeSemantics::EventTime && !self.holding_types().is_empty() {
            self.clock = Clock::Host;
        }
    }

    /// Keep the runs that wait for a step for as long as an event they need
    /// can come, which a host that knows what feeds each type gives with
    /// each event ([`Self::process_shared_by`]). A run ends then once both
    /// the pattern's clock has passed its deadline and that of a type it
    /// waits for ([`Self::step_types`]), so a source that lags finds the runs
    /// that wait for it. On its own, the pattern ends them on its own clock,
    /// the latest time read of any type.
    ///
    /// At the run cap, runs the latest time read has passed make room for a
    /// new one: those that are over, and an eighth at a time of those whose next
    /// event is not on its way, the earliest deadlines first. The others are
    /// awaited: the type that they wait for lags behind the pattern's clock, and
    /// has not been read over half of the `within`. Under
    /// `partition by`, whose keys each have a cap of their own for the other runs,
    /// no more than one cap of the runs past it stay in all, the awaited ones
    /// among them. The host sets it once the pattern has its modes.
    ///
    /// A pattern that is a sequence of steps, each of one event or an `and` of such
    /// steps, with absences at its end or none, holds what it has read for a step, or
    /// that such an absence forbids, while an event of an earlier step, or of another
    /// operand, can still come before it, in the `room` that it shares with the host's
    /// other patterns. An absence waits for the type that it forbids too, where a step
    /// takes it. Where the steps take no other, the host says whether that type can come
    /// behind its own events ([`Self::follow_types_that_lag`]).
    pub fn follow_step_clocks(&mut self, room: &HeldAhead) {
        if self.time_semantics == TimeSemantics::EventTime {
            self.release_kept();
            let closure_waits = self.resolved_emission_mode() != EmissionMode::Each;
            // A trend ends by group ([`Trends`]).
            let takes_starts =
                self.strategy == SelectionStrategy::SkipTillNextMatch && !self.trends.any();
            self.steps = Steps::new(&self.nfa, closure_waits, takes_starts);
            self.hold_ahead(room, &|_| false);
            let states = self.wait_states();
            self.partition_deadlines.time_completes(Arc::clone(&states));
            self.listed_deadlines.time_completes(states);
        }
    }

    /// Say which of the types that the pattern reads can come behind their own
    /// events (`lags`): the clock of what two sources give is that of the slower
    /// one. The host knows it once it has all of its streams, and says it before
    /// any event, after [`Self::follow_step_clocks`], with the same `room`.
    pub fn follow_types_that_lag(&mut self, room: &HeldAhead, lags: &dyn Fn(&str) -> bool) {
        if self.time_semantics == TimeSemantics::EventTime {
            self.hold_ahead(room, lags);
        }
    }

    /// What the pattern holds of what it reads ([`Ahead`]), and the types whose
    /// clock it asks for that and for its steps.
    fn hold_ahead(&mut self, room: &HeldAhead, lags: &dyn Fn(&str) -> bool) {
        // A trend ends by group ([`Trends`]).
        let takes_starts =
            self.strategy == SelectionStrategy::SkipTillNextMatch && !self.trends.any();
        let mut asked = self.step_types().to_vec();
        let alone = self.steps_decide_alone() && !self.trends.any();
        let ahead = alone.then(|| Ahead::new(&self.nfa, takes_starts, &mut asked, room, lags));
        self.ahead = ahead.flatten();
        if let Some(ahead) = &mut self.ahead {
            ahead.count_in(&self.late_runs_cut);
        }
        if let Some(steps) = &mut self.steps {
            steps.holds = self.ahead.is_some();
        }
        self.asked = asked.into_boxed_slice();
    }

    /// Have a restore ask each of `conditions` of the runs it brings back that took
    /// the event of its step. A run whose event does not meet it goes, and counts
    /// nowhere.
    ///
    /// They are conditions of steps that take one event, written after the pattern.
    /// An earlier version of the host asked them of the match: a run that it wrote
    /// may hold an event that the step refuses, and gave no match there either.
    pub fn judge_restored_runs(&mut self, conditions: Vec<Judged>) {
        let states = self.nfa.states.iter();
        let waits_for_its_own = states.filter(|state| state.event_type.is_some());
        let states: Vec<usize> = waits_for_its_own.map(|state| state.id).collect();
        let judged = conditions.into_iter();
        let judged = judged.filter_map(|judged| Some((*states.get(judged.step)?, judged)));
        self.judged_again = judged.collect();
    }

    /// The types the pattern's runs wait for at a step, the first that
    /// [`StepClocks`] asks the clocks of ([`Self::asked_types`]). Empty before
    /// [`Self::follow_step_clocks`], and when no run waits for a step.
    pub fn step_types(&self) -> &[Arc<str>] {
        self.steps.as_ref().map_or(&[], Steps::types)
    }

    /// The types whose clock [`StepClocks`] gives, in that order: those its runs
    /// wait for ([`Self::step_types`]), then the others that a step takes before
    /// another, or before an absence at the end. What the pattern has read ahead of
    /// the slowest of them stays with it, for the runs that come behind.
    pub fn asked_types(&self) -> &[Arc<str>] {
        &self.asked
    }

    /// What the pattern has read ahead of a source that lags and still holds, by
    /// `clocks`, for a snapshot. `None` when that is nothing.
    pub fn read_ahead(&self, clocks: &StepClocks<'_>) -> Option<ReadAhead<&SharedEvent>> {
        let evaluator = self.evaluator.as_deref();
        let runs = self.runs.iter().chain(self.parked_runs());
        let partitions = self.partitioned_runs.values();
        let runs = runs.chain(partitions.flat_map(|partition| partition.all_runs()));
        let runs = runs.chain(self.kept_runs().map(|(_, run)| run));
        let of_ands = runs.flat_map(Run::of_its_and);
        self.ahead.as_ref()?.held(clocks, of_ands, |place, event| {
            self.parts.may_take(place, event, evaluator)
        })
    }

    /// The type of each step that it holds events for, those of the absences at
    /// its end last, in the order of [`ReadAhead::steps`]. `None` for a pattern that
    /// holds none.
    pub fn read_ahead_types(&self) -> Option<Vec<&str>> {
        Some(self.ahead.as_ref()?.types().collect())
    }

    /// Hold what a snapshot has ([`Self::read_ahead`]) in place of what the
    /// pattern holds, but for the events that a condition of the program refuses
    /// now. A pattern that holds none takes none. The runs are back already: each
    /// event of an `and` has its place among these, or was read after them.
    pub fn restore_read_ahead(&mut self, held: Option<ReadAhead<SharedEvent>>) {
        let evaluator = self.evaluator.as_deref();
        let Some(ahead) = &mut self.ahead else {
            return;
        };
        let mut places = FxHashMap::default();
        let mut place_of = |event: &SharedEvent| {
            let next = places.len() as u64;
            *places.entry(Arc::as_ptr(event) as usize).or_insert(next)
        };
        for event in held.iter().flat_map(|held| &held.events) {
            place_of(event);
        }
        ahead.hold_again(held, |place, event| {
            self.parts.may_take(place, event, evaluator)
        });
        let partitions = self.partitioned_runs.values_mut();
        let of_keys = partitions.flat_map(|partition| &mut partition.runs);
        for run in self.runs.iter_mut().chain(of_keys) {
            run.read_again(&mut place_of);
        }
        ahead.goes_on_from(places.len() as u64);
    }

    /// How many times a run behind the clocks has gone without all that was to come to
    /// it, for want of room. One that takes a late event has gone on, some of what the
    /// pattern had read after it having made room for later events. One that waits for
    /// time has ended at its deadline, before the events that were still to come to it: it
    /// left its place to another run, or was one too many past their deadline over all
    /// the keys ([`Self::end_lateness`]). An event that it did not find may have been the
    /// one that forbids its match. One whose closure ends at a late event, past the events
    /// that it lists, goes on without knowing which of these came before it, and so does one
    /// that a step refuses there by the last of them. And where an event that a run has taken
    /// opens none, what leaves a closure for the late event that ends it is in no run. Not in
    /// a snapshot.
    pub fn late_runs_cut(&self) -> u64 {
        self.late_runs_cut.runs()
    }

    /// Whether an event behind the clocks can leave, among the runs the host's
    /// passes end, one whose deadline they have passed long ago
    /// ([`Self::follow_step_clocks`]): in `A -> B -> NOT C`, a run that waited
    /// for its `B` and waits for time now; in `A -> NOT B -> C`, one put back
    /// for the event.
    pub fn leaves_runs_due(&self) -> bool {
        self.steps.as_ref().is_some_and(|steps| steps.on_time)
    }

    /// How many runs are open. The engine holds a few more: those that are
    /// over by `clocks`, until it sorts them out
    /// ([`Self::follow_step_clocks`]).
    pub fn open_run_count(&self, clocks: &StepClocks<'_>) -> usize {
        let Some(steps) = &self.steps else {
            return self.total_run_count();
        };
        let kept = self.kept.runs().map(|(_, run)| run);
        let over = kept.filter(|run| steps.is_over(run, clocks)).count();
        let past = self.leaves_the_passed(clocks);
        let past = past.or_else(|| self.over_at_a_step(clocks));
        let left = past.map_or(0, |past| {
            let partitioned = self.partitioned_runs.values();
            let held = self.runs.iter().chain(self.parked_runs());
            held.chain(partitioned.flat_map(Partition::all_runs))
                .filter(|run| run.is_timed_out_event_time(past) && steps.is_over(run, clocks))
                .count()
        });
        self.total_run_count() - over - left
    }

    /// End the runs past their deadline that are over by `clocks`. A host
    /// calls it before the clock of a type goes back (that of a type it reads
    /// for the first time itself, once a stream or the host's own clock has
    /// moved it): what the clock has passed is over, whenever the pattern
    /// next sorts its runs out, and what it has read ahead of that clock goes.
    pub fn end_runs_over(&mut self, clocks: &StepClocks<'_>) {
        self.keep_the_passed(None, Some(clocks), false);
        if let Some(ahead) = &mut self.ahead {
            ahead.before_a_clock_goes_back(clocks);
        }
        self.sort_out_the_kept(clocks);
    }

    /// Drop those of the runs kept past their end that are over by `clocks`, and
    /// forget those that made room at a bound and are.
    fn sort_out_the_kept(&mut self, clocks: &StepClocks<'_>) {
        if let Some(steps) = &self.steps {
            let over = |run: &Run| steps.is_over(run, clocks);
            self.kept.sort_out(steps.over_before(clocks), over);
            let over = |state, to| steps.over_by(state, to, clocks);
            self.let_go.sort_out(over);
        }
    }

    /// Let go of what the pattern has read ahead of a source whose clock has come
    /// to it: a host calls it when time alone has moved a clock.
    pub fn let_go_of_the_passed(&mut self, clocks: &StepClocks<'_>) {
        if let Some(ahead) = &mut self.ahead {
            ahead.follow(clocks);
        }
    }

    /// Whether its host gives the pattern its clock
    /// ([`Self::follow_host_clock`]).
    pub fn follows_host_clock(&self) -> bool {
        matches!(self.clock, Clock::Host)
    }

    /// Whether a closure ends this pattern that nothing ends: no `within`, not a trend, no
    /// event that ends it (`all B until C`), and not under `.strict()` with an event it refuses.
    /// Under `.longest()` or `.subsets()` its match would never come out;
    /// under `.each()` its runs would never close, and once the engine held
    /// as many as it may, it would drop each new start.
    ///
    /// Under `.strict()` the closure ends at the first event it refuses: one
    /// its condition refuses, or one of another type the pattern reads (a
    /// step's, an absence's or a `.not()`'s). With no condition and no other
    /// type, it refuses none.
    ///
    /// The validator finds the same closure on the syntax tree, as the
    /// runtime compiles it (`check_closure_end` in
    /// `varpulis_core::validate::at_load`, E045).
    pub fn closure_never_ends(&self) -> bool {
        if self.nfa.states.iter().any(|s| s.timeout.is_some()) {
            return false;
        }
        let read = || {
            let forbidden = self.global_negations.iter().map(|n| n.event_type.as_str());
            self.nfa.types_read().chain(forbidden)
        };
        self.nfa.states.iter().any(|s| {
            s.state_type == StateType::Kleene
                && s.self_loop
                && s.has_epsilon_to_accept
                && !s.is_greedy
                && s.until.is_none()
                && (!s.strict
                    || (s.predicate.is_none()
                        && read().all(|t| Some(t) == s.event_type.as_deref())))
        })
    }

    /// How far before the clock of this pattern the events can be that what it
    /// gives next depends on: its `within`. An event that comes further behind
    /// its type keeps its match open that much longer, so a host whose sources
    /// lag goes as much further back.
    ///
    /// `None` when no length is enough: without a `within`; on processing
    /// time, which the events do not tell; and where a run opens or not by
    /// what the runs before it took, and those by the ones before them: with
    /// a trend, with a closure that is the whole pattern, and when an event
    /// serves once ([`SelectionStrategy::SkipTillNextMatch`]).
    pub fn reach(&self) -> Option<Duration> {
        let by_runs_before = self.nfa.has_greedy_kleene()
            || self.nfa.is_kleene_final_from_start()
            || self.strategy == SelectionStrategy::SkipTillNextMatch;
        if by_runs_before || self.time_semantics != TimeSemantics::EventTime {
            return None;
        }
        let entries = self.start_entries();
        let mut withins = entries.iter().map(|&entry| self.within_at(entry));
        withins.try_fold(Duration::ZERO, |longest, within| Some(longest.max(within?)))
    }

    /// Resolve the active emission mode for this engine, taking the user
    /// override if set, otherwise auto-detecting from NFA shape.
    pub fn resolved_emission_mode(&self) -> EmissionMode {
        if let Some(m) = self.emission_mode_override {
            return m;
        }
        // Greedy (monotonic) patterns default to Longest — users want one
        // "rising sequence ended" event, not one per data point.
        if self.nfa.has_greedy_kleene() {
            EmissionMode::Longest
        } else {
            // Default for everything else: emit on each Kleene event extension
            EmissionMode::Each
        }
    }

    /// Get the partition-by field name, if set.
    pub fn partition_by(&self) -> Option<&str> {
        self.partition_by.as_deref()
    }

    /// Set the expression evaluator for Expr predicates.
    pub fn set_evaluator(&mut self, evaluator: Arc<dyn ExprEvaluator>) {
        // IDX-02: whether expressions can be planned depends on the
        // evaluator; the index is planned again on the next event.
        self.release_run_index();
        self.release_kept();
        self.index_unplannable = false;
        self.index_plan = None;
        self.evaluator = Some(evaluator);
        self.let_each_wait();
        // What a condition calls decides which of its parts read the event
        // alone.
        self.parts = EventParts::new(&self.nfa, &self.global_negations, self.evaluator.as_deref());
    }

    /// Enable event-time processing with watermarks
    fn kleene_limits(&self) -> KleeneLimits {
        KleeneLimits {
            max_events: self.max_kleene_events,
            max_results: self.max_enumeration_results,
        }
    }

    /// Enable event-time semantics (watermark-based window completion).
    ///
    /// This is the default; the builder is kept so call sites can say so.
    pub fn with_event_time(mut self) -> Self {
        self.time_semantics = TimeSemantics::EventTime;
        self
    }

    /// Measure WITHIN bounds against wall-clock arrival time instead of event
    /// timestamps.
    ///
    /// Only correct for a live stream whose events carry no meaningful time of
    /// their own. On replayed or backfilled data every temporal bound becomes
    /// a function of how fast the reader happens to run, so this is opt-in.
    pub fn with_processing_time(mut self) -> Self {
        self.time_semantics = TimeSemantics::ProcessingTime;
        self
    }

    /// ET-01: Configure event-time processing with full configuration
    pub fn with_event_time_config(mut self, config: EventTimeConfig) -> Self {
        self.time_semantics = TimeSemantics::EventTime;
        self.max_out_of_orderness = config.max_out_of_orderness;
        self.event_time_config = config.clone();
        self.event_time_manager = Some(EventTimeManager::new(config));
        self
    }

    /// ET-01: Set allowed lateness for late event handling
    pub fn with_allowed_lateness(mut self, duration: Duration) -> Self {
        self.event_time_config.allowed_lateness = duration;
        // Recreate event time manager if it exists
        if self.event_time_manager.is_some() {
            self.event_time_manager = Some(EventTimeManager::new(self.event_time_config.clone()));
        }
        self
    }

    /// Set maximum out-of-orderness tolerance for watermark generation
    /// The watermark will be: max_timestamp - max_out_of_orderness
    pub fn with_max_out_of_orderness(mut self, duration: Duration) -> Self {
        self.max_out_of_orderness = duration;
        self.event_time_config.max_out_of_orderness = duration;
        // Update event time manager if it exists
        if self.event_time_manager.is_some() {
            self.event_time_manager = Some(EventTimeManager::new(self.event_time_config.clone()));
        }
        self
    }

    /// MET-01: Enable instrumented processing for detailed metrics
    pub fn with_instrumentation(mut self) -> Self {
        self.instrumentation_enabled = true;
        self
    }

    /// MET-01: Get access to the metrics
    pub fn metrics(&self) -> &SaseMetrics {
        &self.metrics
    }

    /// MET-01: Get a clone of the metrics Arc (for sharing with other threads)
    pub fn metrics_arc(&self) -> Arc<SaseMetrics> {
        Arc::clone(&self.metrics)
    }

    /// ET-01: Get access to late events that were emitted (if emit_late_events is enabled)
    pub fn take_late_events(&mut self) -> Vec<SharedEvent> {
        if let Some(ref mut etm) = self.event_time_manager {
            etm.take_late_events()
        } else {
            Vec::new()
        }
    }

    /// ET-01: Get the event time manager's late event statistics
    pub fn late_event_stats(&self) -> (u64, u64) {
        if let Some(ref etm) = self.event_time_manager {
            (etm.late_events_accepted(), etm.late_events_dropped())
        } else {
            (0, 0)
        }
    }

    /// Get current time semantics
    pub fn time_semantics(&self) -> TimeSemantics {
        self.time_semantics
    }

    /// Get current watermark
    pub fn watermark(&self) -> Option<DateTime<Utc>> {
        self.watermark
    }

    /// The earliest event-time deadline of the runs held: a match that time
    /// completes from now on is dated at its deadline
    /// ([`MatchResult::completed_at`]), so none is dated before it. `None`
    /// when no run has a deadline.
    pub fn earliest_deadline(&self) -> Option<DateTime<Utc>> {
        let parked = self.run_index.as_deref().and_then(RunIndex::first_deadline);
        let listed = self.listed_deadlines.first();
        let partitioned = self.partition_deadlines.first();
        [parked, listed, partitioned].into_iter().flatten().min()
    }

    /// The earliest time the pattern's clock ends a run past: the earliest
    /// deadline, but for a run that time completes and that an event behind its
    /// type started or moved, which is over as much later as that event came
    /// late ([`StepClocks::late_by`]). The match of that one is dated at its
    /// deadline all the same ([`Self::earliest_deadline`]).
    pub fn earliest_end(&self) -> Option<DateTime<Utc>> {
        let parked = self.run_index.as_deref().and_then(RunIndex::first_deadline);
        let listed = self.listed_deadlines.first_end();
        let partitioned = self.partition_deadlines.first_end();
        [parked, listed, partitioned].into_iter().flatten().min()
    }

    /// Whether a run that time completes is over later than its deadline
    /// ([`Self::earliest_end`]).
    pub fn has_late_waits(&self) -> bool {
        self.partition_deadlines.has_late() || self.listed_deadlines.has_late()
    }

    /// Whether what the pattern has read since [`Self::end_lateness`] ended one
    /// of those, or moved it: [`Self::earliest_deadline`] can have gone on with
    /// no clock moving.
    pub fn let_a_late_wait_go(&self) -> bool {
        self.partition_deadlines.let_a_late_one_go() || self.listed_deadlines.let_a_late_one_go()
    }

    /// The pattern's clock has come to `clock`: the runs that time completes
    /// and that it finds over ([`Self::earliest_end`]) are late no more. Each
    /// is due at its deadline from now on, among the others
    /// ([`Self::earliest_deadline`], [`Self::complete_through`]).
    ///
    /// So are some of those that it finds past their deadline alone, where they
    /// are more than one run cap in all, the earliest deadlines first: under
    /// `partition by`, each key has a cap of its own, and no other cap holds
    /// them. Each of these counts ([`Self::late_runs_cut`]): an event still to come
    /// could forbid its match.
    ///
    /// A host whose clock goes through several times in one go, each a close,
    /// calls it first: a late run can be over by the last of them and due at
    /// one of the first. The closes leave that cap to it.
    pub fn end_lateness(&mut self, clock: DateTime<Utc>) {
        self.end_lateness_by(clock, Some(self.max_runs));
    }

    /// [`Self::end_lateness`], `most` waits past their deadline alone being
    /// left, or however many there are.
    fn end_lateness_by(&mut self, clock: DateTime<Utc>, most: Option<usize>) {
        let mut due = None;
        let mut cut = 0;
        while let Some(those) = self.partition_deadlines.no_more_late(clock, most) {
            cut += those.too_many();
            let key = those.key.as_ref();
            let partition = key.and_then(|key| self.partitioned_runs.get_mut(key));
            let runs = partition.into_iter().flat_map(|of| of.runs.iter_mut());
            let deadlines = &mut self.partition_deadlines;
            let found = |run: &mut Run| deadlines.no_longer_late(run, &those);
            let first = no_longer_late(runs, those.held, found);
            due = due.into_iter().chain(first).min();
        }
        while let Some(those) = self.listed_deadlines.no_more_late(clock, most) {
            cut += those.too_many();
            let deadlines = &mut self.listed_deadlines;
            let runs = self.runs.iter_mut();
            let found = |run: &mut Run| deadlines.no_longer_late(run, &those);
            let first = no_longer_late(runs, those.held, found);
            due = due.into_iter().chain(first).min();
        }
        self.count_cut(cut);
        if due.is_some() {
            self.behind_from = self.behind_from.into_iter().chain(due).min();
        }
    }

    /// What [`Self::earliest_deadline`] gives once time has completed the
    /// pattern by `at` ([`Self::complete_through`]): the earliest deadline
    /// at `at` or later, or that of a run that is over later than its deadline
    /// says ([`Self::earliest_end`]).
    pub fn earliest_deadline_from(&self, at: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let index = self.run_index.as_ref();
        let parked = index.and_then(|index| index.first_deadline_from(at));
        let listed = self.listed_deadlines.first_from(at);
        let partitioned = self.partition_deadlines.first_from(at);
        [parked, listed, partitioned].into_iter().flatten().min()
    }

    /// The earliest deadline of the runs held that time completes
    /// ([`Self::completes_on_time`]): a run that waits for a step gives
    /// nothing by itself. For a host that has asked for it
    /// ([`Self::follow_waits`]).
    pub fn earliest_wait(&self) -> Option<DateTime<Utc>> {
        if self.steps.is_none() {
            // No run waits for a step.
            return self.earliest_deadline();
        }
        let listed = self.listed_deadlines.first_wait();
        let partitioned = self.partition_deadlines.first_wait();
        listed.into_iter().chain(partitioned).min()
    }

    /// Know the first of the deadlines that complete a run
    /// ([`Self::earliest_wait`]). The host asks for it once the pattern has
    /// its modes and follows the clocks of its steps
    /// ([`Self::follow_step_clocks`]), before any event.
    pub fn follow_waits(&mut self) {
        if self.steps.is_some() {
            let states = self.wait_states();
            self.partition_deadlines.follow_waits(Arc::clone(&states));
            self.listed_deadlines.follow_waits(states);
        }
    }

    /// By state, whether a run there waits for time, not for a step.
    fn wait_states(&self) -> Arc<[bool]> {
        let steps = self.steps.as_ref();
        let waits = |at| steps.is_none_or(|steps| !steps.waits_for_a_step(at));
        (0..self.nfa.states.len()).map(waits).collect()
    }

    /// Manually advance the watermark (useful for testing or external control)
    /// NEG-01: This also confirms any pending negations whose deadline has passed
    /// Advance the watermark, returning any matches that time completed.
    ///
    /// A negated step finishes when its deadline passes without the forbidden
    /// event, so the only thing that can deliver such a match is time moving —
    /// there is no event to hang it off. A closure that ends the pattern under
    /// `.longest()` or `.subsets()` finishes the same way, when its `within`
    /// passes.
    #[must_use = "advancing the watermark can complete a negated pattern; \
                  dropping the result loses those matches"]
    pub fn advance_watermark(&mut self, new_watermark: DateTime<Utc>) -> Vec<MatchResult> {
        self.watermark = Some(new_watermark);
        // Cleanup confirms negations itself and returns what they completed,
        // before dropping the runs whose deadline has passed.
        Matches::from(self.cleanup_by_watermark(None)).collect()
    }

    /// Complete what time has passed by `at`, a time the host's clocks have
    /// reached, and return the matches that completes, each dated at its
    /// deadline: [`Self::advance_watermark`] when the watermark is behind
    /// `at`. Otherwise the watermark stays where it is, and only the runs
    /// whose deadline is before `at` end: those that an event behind the
    /// watermark started or moved to a deadline it had passed already. A run
    /// that is over later than its deadline says stays until a clock has
    /// passed that time ([`Self::end_lateness`]).
    #[must_use = "completing what time has passed can complete a negated pattern; \
                  dropping the result loses those matches"]
    pub fn complete_through(&mut self, at: DateTime<Utc>) -> Matches {
        self.end_lateness_by(at, None);
        match self.watermark {
            Some(own) if own >= at => {
                if self.behind_from.is_none_or(|from| from >= at) {
                    return Matches::default();
                }
                let completed = self.end_runs_passed_by(at, None);
                // Those left behind the watermark end after `at`.
                self.behind_from = (at < own).then_some(at);
                completed.into()
            }
            _ => {
                self.watermark = Some(at);
                self.behind_from = None;
                self.end_runs_passed_by(at, None).into()
            }
        }
    }

    /// Whether [`Self::complete_through`] `at` can end a run: the watermark
    /// is behind `at`, or a run that an event behind the watermark started
    /// can have a deadline before `at`.
    pub fn may_end_runs_by(&self, at: DateTime<Utc>) -> bool {
        self.watermark.is_none_or(|own| own < at) || self.behind_from.is_some_and(|from| from < at)
    }

    /// The cleanup an event starts with, before it runs: on its own clock,
    /// the pattern ends the runs whose deadline it has passed, and returns
    /// the matches that completes, in time order. On its host's, the host
    /// ends them ([`Self::complete_through`]).
    ///
    /// Then the runs kept past their end are opened to the event
    /// ([`Self::open_kept`]).
    #[inline]
    fn cleanup_before(
        &mut self,
        event: &varpulis_core::Event,
        clocks: &StepClocks<'_>,
    ) -> Vec<Completed> {
        let completed = match self.clock {
            Clock::Own => match self.leaves_the_passed(clocks) {
                Some(own) => self.sweep(own, clocks),
                None => self.cleanup_timeouts(clocks),
            },
            Clock::Host => Vec::new(),
        };
        self.note_behind(event.timestamp);
        if self.steps.as_ref().is_some_and(|steps| steps.near_bound) {
            self.note_pace(event, clocks);
        }
        if !self.kept.is_empty() {
            self.open_kept(event, clocks);
        }
        if !self.let_go.is_empty() {
            self.count_the_lost(event, clocks);
        }
        completed
    }

    /// The pattern's clock, when the pattern leaves the runs it passes where
    /// they are for a while ([`Self::sweep`]): each waits for a step, and
    /// nothing but the events of that step moves or ends it. An event finds
    /// of them those it would find among the kept runs ([`Left`]).
    ///
    /// A pattern whose runs its host ends too ([`Self::completes_on_time`])
    /// leaves none: the host goes by the deadlines it holds. Nor does one
    /// with a trend, whose runs end by group.
    #[inline]
    fn leaves_the_passed(&self, clocks: &StepClocks<'_>) -> Option<DateTime<Utc>> {
        let steps = self.steps.as_ref()?;
        let leaves =
            clocks.are_known() && !steps.on_time && self.steps_decide_alone() && !self.trends.any();
        self.watermark.filter(|_| leaves)
    }

    /// Which runs the event at hand can find past their end where they were:
    /// those the pattern leaves there ([`Self::leaves_the_passed`]). In a
    /// pattern whose host ends its runs, those are the runs at a step that are
    /// over, the pattern having read past them, before the clock of the host
    /// has passed them: only an event that comes behind its type is stamped
    /// inside one.
    #[inline]
    fn past_end(&self, clocks: &StepClocks<'_>) -> Option<PastEnd> {
        if let Some(own) = self.leaves_the_passed(clocks) {
            return Some(PastEnd::Left(own));
        }
        if clocks.late().is_zero() {
            return None;
        }
        self.over_at_a_step(clocks).map(PastEnd::Over)
    }

    /// In a pattern whose host ends its runs, none that waits for a step and
    /// that ends at this time or later is over: the latest time the pattern
    /// has read, less its `.watermark()`, has not passed it, or the clocks of
    /// its step have not. `None` when none is over at all before the host's
    /// clock has passed it.
    #[inline]
    fn over_at_a_step(&self, clocks: &StepClocks<'_>) -> Option<DateTime<Utc>> {
        if !clocks.are_known() || self.trends.any() {
            return None;
        }
        let steps = self.steps.as_ref().filter(|steps| steps.on_time)?;
        Some(steps.over_before(clocks)?.min(self.read_past()?))
    }

    /// The latest time the pattern has read, less its `.watermark()`: its clock,
    /// where that ends its runs. Where its host does, it can be far ahead of the
    /// clock, and says at a bound which runs the pattern has read past.
    fn read_past(&self) -> Option<DateTime<Utc>> {
        let latest = self.max_timestamp?;
        Some(varpulis_core::time_range::sub_std(
            latest,
            self.max_out_of_orderness,
        ))
    }

    /// Every [`SWEEP`] events, end the runs that are over in a pattern that
    /// leaves those its clock, at `own`, has passed where they are
    /// ([`Self::leaves_the_passed`]). The others stay for an eighth of the
    /// `within` past their end, and for [`STAYS`] sweeps at the least; then
    /// they are kept.
    ///
    /// So where a source lags by little, no run is kept for it, and the
    /// clocks of the steps are asked once for the runs of several events. An
    /// event visits a run past its end for as long at the most, and an event
    /// in time order turns it down at its end.
    ///
    /// Under `partition by`, the runs past their end are no more than one run
    /// cap over all the keys, those left where they are among them: past
    /// that, all are kept, and [`Self::open_kept`] makes room.
    fn sweep(&mut self, own: DateTime<Utc>, clocks: &StepClocks<'_>) -> Vec<Completed> {
        self.plan_kept();
        self.unswept += 1;
        let room = self.max_runs.saturating_sub(self.kept.len());
        let crowded = self.partition_deadlines.more_passed_than(room, own);
        let due = crowded || self.unswept >= SWEEP;
        let Some(steps) = self.steps.as_ref().filter(|_| due) else {
            return Vec::new();
        };
        self.unswept = 0;
        let long_ago = varpulis_core::time_range::sub_std(own, steps.stays());
        let long_ago = self.swept_at[STAYS - 1].min(Some(long_ago));
        self.swept_at.rotate_right(1);
        self.swept_at[0] = Some(own);
        let to = if crowded {
            Some(own)
        } else {
            steps.all_over_by(clocks).max(long_ago)
        };
        // `None` is before any time.
        let to = to.map_or(DateTime::<Utc>::MIN_UTC, |to| to.min(own));
        self.behind_from = (to < own).then_some(to);
        self.end_runs_passed_by(to, Some(clocks))
    }

    /// Take the runs at a step that the pattern's clock has passed out of the
    /// partition `key`, or out of every one (the list and the index, without
    /// partitions): they are kept, but for those that are over by `clocks`.
    /// The clock does it where it ends runs; this is for those that are
    /// there: left where they were ([`Self::sweep`]), opened or moved on by an
    /// event behind the clock, put back for one ([`Self::list_again`]), and
    /// those a restore brings back.
    ///
    /// `awaited_stay`: those that are awaited ([`Steps::awaited_from`]) stay where
    /// they are. They make no room at the cap of a pattern without partitions,
    /// which counts them here and there alike: the next late event would only have
    /// to put them back.
    fn keep_the_passed(
        &mut self,
        key: Option<&PartitionKey>,
        clocks: Option<&StepClocks<'_>>,
        awaited_stay: bool,
    ) {
        self.plan_kept();
        let read = self.read_past();
        let (Some(steps), Some(own)) = (&self.steps, self.watermark) else {
            return;
        };
        // The end from which on a run at each state stays, worked out once.
        let awaited = clocks.zip(read).filter(|_| awaited_stay);
        let from: Option<Vec<DateTime<Utc>>> = awaited.map(|(clocks, read)| {
            (0..self.nfa.states.len())
                .map(|state| steps.awaited_from(state, read, clocks).min(own))
                .collect()
        });
        let to = |state: usize| from.as_ref().map_or(own, |from| from[state]);
        let leaves = |run: &mut Run| {
            is_passed(run, steps, own) && run.is_timed_out_event_time(to(run.current_state))
        };
        let kept = &mut self.kept;
        let mut keep = |run: Run, key: Option<&PartitionKey>| {
            if clocks.is_none_or(|clocks| !steps.is_over(&run, clocks)) {
                kept.insert(run, key.cloned());
            }
        };
        if self.partition_by.is_none() {
            for run in self.runs.extract_if(.., leaves) {
                self.listed_deadlines.release(&run);
                keep(run, None);
            }
            if let Some(index) = self.run_index.as_mut() {
                // Each waits for a step.
                index.expire_event_time(to, |run| keep(run, None));
            }
            return;
        }
        let deadlines = &mut self.partition_deadlines;
        // Among all of them, those that hold a deadline that the clock has passed: no
        // run of another leaves, however many keys are open.
        let passed = match key {
            Some(_) => Vec::new(),
            None => deadlines.passed_partitions(own),
        };
        for key in key.into_iter().chain(&passed) {
            let Some(partition) = self.partitioned_runs.get_mut(key) else {
                continue;
            };
            #[cfg(test)]
            {
                self.partitions_looked_over += 1;
            }
            let mut leave = |run: Run| {
                deadlines.release(&run, key);
                keep(run, Some(key));
            };
            for run in partition.runs.extract_if(.., leaves) {
                leave(run);
            }
            if let Some(index) = partition.index.as_mut() {
                index.expire_event_time(to, leave);
            }
            if partition.is_empty() {
                self.partitioned_runs.remove(key);
            }
        }
    }

    /// Open the runs kept past their end to an event: drop those that are
    /// over, every so many events ([`KeptRuns::is_due`]), and make room under
    /// `partition by`, where each key has a run cap of its own, when they are
    /// more than one cap in all: where more than that are awaited, those that
    /// end last leave too, and are lost ([`KeptRuns::cut`]). Then put back in
    /// the list those the event finds there, when it is stamped no later than
    /// the end of one: the runs that wait for more than one plain step
    /// ([`KeptRuns::take_unfiled`]). They leave it again where the clock next
    /// ends runs.
    #[inline(never)]
    fn open_kept(&mut self, event: &varpulis_core::Event, clocks: &StepClocks<'_>) {
        if self.kept.is_due() {
            self.sort_out_the_kept(clocks);
        }
        self.look_near_the_bound(self.kept.len());
        if self.partition_by.is_some() && self.kept.len() > self.max_runs {
            self.make_room_among_the_kept(RoomFor::Start, clocks);
            if self.kept.len() > self.max_runs {
                let cut = self.kept.cut(self.max_runs);
                self.total_runs_dropped += cut.len() as u64;
            }
        }
        if !self.kept.reaches(event.timestamp) {
            return;
        }
        let Some(steps) = &self.steps else {
            return;
        };
        let over = |run: &Run| steps.is_over(run, clocks);
        let key = match &self.partition_by {
            Some(field) => match key_of(event, field, self.evaluator.as_deref()) {
                Some(key) => Some(key),
                // It is of no partition.
                None => return,
            },
            None => None,
        };
        let back = self.kept.take_unfiled(event.timestamp, key.as_ref(), over);
        if !back.is_empty() {
            self.list_again(back, key);
        }
    }

    /// Once `held` runs are more than seven eighths of what the pattern may hold,
    /// the events of the types that the runs wait for say how far behind those
    /// come ([`Self::note_pace`]).
    #[inline]
    fn look_near_the_bound(&mut self, held: usize) {
        if held > self.max_runs - self.max_runs.div_ceil(PART) {
            if let Some(steps) = &mut self.steps {
                steps.near_bound = true;
            }
        }
    }

    /// Take in how far behind the pattern's clock `event` comes
    /// ([`Steps::note_pace`]).
    #[inline(never)]
    fn note_pace(&mut self, event: &varpulis_core::Event, clocks: &StepClocks<'_>) {
        if let (Some(own), Some(steps)) = (self.read_past(), &mut self.steps) {
            steps.note_pace(&event.event_type, event.timestamp, own, clocks);
        }
    }

    /// Count the runs of `left`, which made room at a bound. One that is over is
    /// not lost; one that only how late its events came kept open is
    /// ([`Steps::late_alone_keeps`]). The others are if their event still comes
    /// ([`Self::count_the_lost`]).
    fn count_what_left(&mut self, left: &[Run], clocks: &StepClocks<'_>) {
        let Some(steps) = &self.steps else {
            return;
        };
        let open = left.iter().filter(|run| !steps.is_over(run, clocks));
        let (lost, unsure): (Vec<&Run>, Vec<&Run>) =
            open.partition(|run| steps.late_alone_keeps(run, clocks));
        self.total_runs_dropped += lost.len() as u64;
        self.let_go.add(unsure.into_iter().filter_map(|run| {
            let end = run.event_time_deadline?;
            let over = varpulis_core::time_range::add_std(end, run.late);
            Some((run.current_state, run.takes_from(), over))
        }));
    }

    /// Count the runs that made room at a bound and that waited for `event`, which
    /// comes behind the pattern's clock: it may be for one of them
    /// ([`LetGo::lost`]).
    #[cold]
    fn count_the_lost(&mut self, event: &varpulis_core::Event, clocks: &StepClocks<'_>) {
        let (Some(steps), Some(own)) = (&self.steps, self.read_past()) else {
            return;
        };
        if event.timestamp < own {
            let over = |state, to| steps.over_by(state, to, clocks);
            self.let_go.sort_out(over);
            let waits = |state| steps.waits_for(state, &event.event_type);
            let timed = !event.time_unreadable();
            let no_more = self
                .ahead
                .as_ref()
                .and_then(|ahead| ahead.let_go_to(clocks));
            let lost = self.let_go.lost(event.timestamp, timed, no_more, waits);
            self.total_runs_dropped += lost;
        }
    }

    /// The kept runs an event can move where they are filed, among those of
    /// the partition `key` ([`KeptRuns::wake`]).
    fn wake_kept(
        &mut self,
        event: &varpulis_core::Event,
        key: Option<&PartitionKey>,
        clocks: &StepClocks<'_>,
    ) -> Vec<Late> {
        match &self.steps {
            Some(steps) if self.kept.reaches(event.timestamp) => {
                let over = |run: &Run| steps.is_over(run, clocks);
                self.kept.wake(event, key, over)
            }
            _ => Vec::new(),
        }
    }

    /// Put `back`, runs of the partition `key`, in the list an event visits,
    /// in the order the engine created them. One that was aside is of its group
    /// again.
    fn list_again(&mut self, mut back: Vec<Run>, key: Option<PartitionKey>) {
        for run in &mut back {
            run.aside = false;
        }
        let runs = match key {
            Some(key) => {
                for run in &back {
                    self.partition_deadlines.hold(run, &key);
                }
                &mut self.partitioned_runs.entry(key).or_default().runs
            }
            None => {
                for run in &back {
                    self.listed_deadlines.hold(run);
                }
                &mut self.runs
            }
        };
        runs.extend(back);
        back_in_creation_order(runs);
    }

    /// After the cleanup an event starts with: a run the event starts or
    /// moves takes a deadline no earlier than the event, which the
    /// watermark has passed when the event is behind it.
    fn note_behind(&mut self, at: DateTime<Utc>) {
        if self.watermark.is_some_and(|own| at < own) {
            self.behind_from = Some(self.behind_from.map_or(at, |from| from.min(at)));
        }
    }

    /// Rebuild what a checkpoint does not keep, after its runs were put back:
    /// the latest time read of the events they hold
    /// ([`Self::held_at_restore`]), what each closure took in the runs of an
    /// older checkpoint, the deadline of each run that came back without the
    /// one this engine's time semantics end it by, the constraint of each run
    /// waiting out a negated step, the operands of an `and` that a waiting
    /// event waits for, and the order of the runs' deadlines. The
    /// runs that were kept past their end are kept again. Those that hold an
    /// event their step refuses go ([`Self::judge_restored_runs`]).
    pub fn resume_after_restore(&mut self) {
        self.held_at_restore = self.latest_time_held();
        self.date_restored_runs();
        self.restore_what_each_waits_for();
        self.restore_pending_negations();
        self.number_restored_runs();
        self.drop_refused_runs();
        self.restore_what_waits();
        self.rebuild_deadlines();
        self.keep_those_aside();
        self.keep_the_passed(None, None, false);
        // Those that are over go before the others are counted against the cap.
        self.kept.sort_out_next();
        // What the runs of before waited for, and how far behind it came.
        self.let_go.clear();
        if let Some(steps) = &mut self.steps {
            steps.forget_paces();
        }
        let own = self.watermark;
        self.behind_from = self
            .earliest_deadline()
            .filter(|deadline| own.is_some_and(|own| *deadline < own));
    }

    /// Keep the restored runs that were aside ([`Run::aside`]): the pattern's
    /// clock, by which the others are kept, can be behind the end of these.
    fn keep_those_aside(&mut self) {
        if self.steps.is_none() {
            return;
        }
        let some_are = |runs: &[Run]| runs.iter().any(|run| run.aside);
        if some_are(&self.runs) {
            self.keep_aside(None, |run| run.aside);
        }
        let partitions = self.partitioned_runs.iter();
        let keys = partitions.filter(|(_, partition)| some_are(&partition.runs));
        let keys: Vec<PartitionKey> = keys.map(|(key, _)| key.clone()).collect();
        for key in &keys {
            self.keep_aside(Some(key), |run| run.aside);
        }
    }

    /// Give each restored run the numbers that those cut from it take
    /// ([`Nfa::numbers_a_run`]), in the order of the checkpoint.
    fn number_restored_runs(&mut self) {
        let numbers = self.nfa.numbers_a_run(self.max_kleene_events);
        if numbers == 1 {
            return;
        }
        let of_the_keys = self.partitioned_runs.values_mut();
        let of_the_keys = of_the_keys.flat_map(|partition| partition.runs.iter_mut());
        for run in self.runs.iter_mut().chain(of_the_keys) {
            run.seq = Run::next_seqs(numbers);
        }
    }

    /// Let go of the restored runs that hold an event which its step refuses
    /// ([`Self::judge_restored_runs`]). A condition that is asked of each event of
    /// a closure ends the wait of those that do not meet it, and the run goes once
    /// nothing can come of it.
    fn drop_refused_runs(&mut self) {
        let Some(evaluator) = self.evaluator.as_deref() else {
            return;
        };
        let nfa = &self.nfa;
        let most = self.max_kleene_events;
        let judged_again = &self.judged_again;
        let holds = |condition: &_, event: &SharedEvent, captured: &_| {
            evaluator.eval_uncounted(condition, event, captured) == Some(Value::Bool(true))
        };
        let meets = |run: &mut Run| {
            judged_again.iter().all(|(state, it)| {
                if run.current_state < *state {
                    return true;
                }
                let of_each = |waited: &&Waited| {
                    let of_the_closure = waited.each && *state == waited.closure;
                    of_the_closure || nfa.states[*state].asks == Asks::Each
                };
                if let Some(waited) = nfa.waited_in(run).filter(of_each) {
                    let at_hand = it.alias.as_ref().and_then(|alias| run.captured.get(alias));
                    let at_hand = at_hand.or_else(|| run.stack.last().map(|entry| &entry.event));
                    let at_hand = at_hand.cloned();
                    let answers = waited.ask(run, |taken, captured| {
                        let event = at_hand.as_ref().filter(|_| *state != waited.closure);
                        !holds(&it.condition, event.unwrap_or(taken), captured)
                    });
                    waited.let_go(run, &answers.yes);
                    return !waited.is_over(nfa, run, most);
                }
                let event = match &it.alias {
                    Some(alias) => run.captured.get(alias),
                    // It ends the pattern, or the condition does not read it.
                    None => run.stack.last().map(|entry| &entry.event),
                };
                event.is_none_or(|event| holds(&it.condition, event, &run.captured))
            })
        };
        self.runs.retain_mut(meets);
        self.partitioned_runs.retain(|_, partition| {
            partition.runs.retain_mut(meets);
            !partition.runs.is_empty()
        });
    }

    /// The latest time read of the events the runs the last restore brought
    /// back hold (taken, captured, taken by a closure or waiting in an
    /// `and`): the end of the input releases the pattern's absences no
    /// earlier than it (the host's close). A snapshot written before the
    /// engine kept its clocks holds no other time the pattern read. `None`
    /// before a restore, and after one whose runs hold no such event.
    pub fn held_at_restore(&self) -> Option<DateTime<Utc>> {
        self.held_at_restore
    }

    /// The latest time read of the events the runs hold: taken, captured,
    /// taken by a closure or waiting in an `and`. An event with no usable
    /// time (`@time_unreadable`) is left out.
    fn latest_time_held(&self) -> Option<DateTime<Utc>> {
        self.runs
            .iter()
            .chain(
                self.partitioned_runs
                    .values()
                    .flat_map(|partition| partition.runs.iter()),
            )
            .flat_map(|run| {
                run.stack
                    .iter()
                    .map(|entry| &entry.event)
                    .chain(run.captured.values())
                    .chain(
                        run.kleene_capture
                            .iter()
                            .flat_map(|capture| capture.events()),
                    )
                    .chain(
                        run.and_state
                            .iter()
                            .flat_map(|and| and.waiting.iter().map(|waiting| &waiting.event)),
                    )
            })
            .filter(|event| !event.time_unreadable())
            .map(|event| event.timestamp)
            .max()
    }

    /// Say which closure took each event that a run of v0.11.0 lists for its
    /// closures, `paths` and `entries` as in [`Self::date_as_opened`]. Such a
    /// run has one list for all of them, in the order it took them, and comes
    /// back with it under no alias ([`KleeneCapture::put_back`]). Its stack
    /// has these events too, those of a closure written without an alias under
    /// none: they take the name the engine gives it.
    ///
    /// An event of the stack is a closure's when it is the next of the list, or
    /// when no other step can have taken it: v0.11.0 leaves out of the list the
    /// event that brings a run from a closure into the next, and those that come
    /// once it has twenty. A step, or a closure, can have taken an event of its
    /// type under its alias when the run's events, each taken as it was so far,
    /// still lead where the run is. Of several closures, it is the first whose
    /// condition takes the event, or the first when none does, the condition
    /// being that of another program.
    ///
    /// A stack with more than twenty-one events for each state is one that no
    /// version writes. Its events are not followed to where the run is: that
    /// goes through the whole stack for each of them.
    fn share_out_closures(&self, run: &mut Run, paths: &Paths<'_>, entries: &[usize]) {
        let listed = run.kleene_capture.take_if(|taken| {
            let mut closures = taken.by_closure();
            closures.any(|(alias, ..)| alias.is_none())
        });
        let Some(listed) = listed else {
            return;
        };
        let evaluator = self.evaluator.as_deref().map(Uncounted);
        let evaluator = evaluator.as_ref().map(|e| e as &dyn ExprEvaluator);
        let twenty_one = MAX_KLEENE_EVENTS as usize + 1;
        let followed = run.stack.len() <= self.nfa.states.len() * twenty_one;
        let leads = |run: &Run, by_a_closure: &[bool]| {
            !followed || (self.entry_through(paths, entries, run, by_a_closure)).is_some()
        };
        let mut listed = listed.events().peekable();
        let mut closures = KleeneCapture::new();
        // Of the events so far, those that a closure took.
        let mut by_a_closure: Vec<bool> = Vec::with_capacity(run.stack.len());
        for at in 0..run.stack.len() {
            let StackEntry { event, alias, .. } = run.stack[at].clone();
            let (mut taken_by, another_step) = paths.taken_by(&Held {
                event_type: &event.event_type,
                alias: alias.as_deref(),
                by_a_closure: None,
            });
            let is_next = listed.peek().is_some_and(|next| Arc::ptr_eq(next, &event));
            by_a_closure.push(false);
            if !is_next && another_step && leads(run, &by_a_closure) {
                continue;
            }
            by_a_closure[at] = true;
            taken_by.retain(|closure| {
                run.stack[at].alias.clone_from(&closure.alias);
                leads(run, &by_a_closure)
            });
            let takes = |closure: &&&State| {
                let condition = closure.predicate.as_ref();
                condition.is_none_or(|it| {
                    quietly(|| eval_predicate(it, &event, &run.captured, evaluator))
                })
            };
            let first = taken_by.first();
            let closure = match taken_by.len() {
                0 | 1 => first,
                _ => taken_by.iter().find(takes).or(first),
            };
            let Some(name) = closure.and_then(|closure| closure.alias.clone()) else {
                by_a_closure[at] = false;
                run.stack[at].alias = alias;
                continue;
            };
            listed.next_if(|_| is_next);
            closures.put_back(Some(&name), Some(Arc::clone(&event)), 0);
            if alias.is_none() {
                run.captured.insert(name.to_string(), event);
            }
            run.stack[at].alias = Some(name);
        }
        run.kleene_capture = (!closures.is_empty()).then(|| Box::new(closures));
    }

    /// Date each restored run that came back without the deadline this
    /// engine's time semantics end it by, as the pattern's start dates a run
    /// it opens ([`Self::new_run_at`]). A checkpoint written under the other
    /// time semantics does not hold that deadline, nor does a checkpoint of
    /// v0.11.0, which runs every pattern on processing time and holds no
    /// deadline of a run.
    ///
    /// The run's entry, the state the pattern's start opened it at, the
    /// alternative of an `or` it went through ([`Self::entry_through`]),
    /// gives the `within` ([`Self::within_at`]), whether or not the run's
    /// opening event opens a run here: the run is the snapshot's, and the
    /// restore continues it. Under processing time
    /// the deadline is the restore's time plus the `within`. Under event
    /// time the run starts at its opening event and ends the `within` after
    /// its start. An `and` that opens the pattern takes its events in any
    /// order: those the run holds from it move the start back, as they do
    /// when it takes them ([`Run::start_no_later_than`]). A sequence takes
    /// no event stamped before its latest one ([`Run::hides`]), and its
    /// start stays at its opening event. An event with no usable time
    /// (`@time_unreadable`) is at the time the engine gave it: live, the
    /// latest time read of its type, else of any type, else its arrival; in
    /// a restore, the time the restore gave it.
    ///
    /// A run that holds the deadline of this engine's time semantics keeps
    /// it, as under event time a run that holds its start; a run whose entry
    /// has no `within` gets its start alone.
    ///
    /// The closures of a run of v0.11.0 have their events first
    /// ([`Self::share_out_closures`]).
    fn date_restored_runs(&mut self) {
        // Out of the engine while they are dated.
        let mut runs = std::mem::take(&mut self.runs);
        let mut partitions = std::mem::take(&mut self.partitioned_runs);
        let entries = self.start_entries();
        let paths = Paths::new(&self.nfa, entries.clone());
        for run in runs.iter_mut().chain(
            partitions
                .values_mut()
                .flat_map(|partition| partition.runs.iter_mut()),
        ) {
            self.share_out_closures(run, &paths, &entries);
            self.date_as_opened(run, &paths, &entries);
        }
        self.runs = runs;
        self.partitioned_runs = partitions;
    }

    /// [`Self::date_restored_runs`] for one run, `entries` the states the
    /// pattern's start opens a run at ([`Self::start_entries`]) and `paths`
    /// the ways on from them.
    fn date_as_opened(&self, run: &mut Run, paths: &Paths<'_>, entries: &[usize]) {
        let event_time = self.time_semantics == TimeSemantics::EventTime;
        let dated = if event_time {
            run.event_time_started_at.is_some()
        } else {
            run.deadline.is_some()
        };
        if dated {
            return;
        }
        // The event that opened the run: the one its `and` holds waiting
        // for a sibling (its anchor), or the first it took.
        let anchor = run.and_state.as_ref().and_then(|and| and.anchor.as_ref());
        let Some(opening) = anchor
            .map(|anchor| anchor.timestamp)
            .or_else(|| run.stack.first().map(|first| first.event.timestamp))
        else {
            return;
        };
        let entry = self.entry_through(paths, entries, run, &[]);
        let within = match entry {
            Some(entry) => self.within_at(entry),
            // The run's events lead to its state from no entry of the
            // pattern: the longest `within` the start gives.
            None => entries.iter().filter_map(|&e| self.within_at(e)).max(),
        };
        if !event_time {
            if let Some(within) = within {
                run.deadline = Some(Timestamp::now() + within);
            }
            return;
        }
        run.event_time_started_at = Some(opening);
        if let Some(within) = within {
            run.set_event_time_deadline(within);
        }
        // An `and` that opens the pattern took the first events of the
        // stack, each for the operand that reads its type under the alias
        // the run took it under.
        let Some(and) = entry.and_then(|e| self.nfa.states[e].and_config.as_ref()) else {
            return;
        };
        let mut filled = vec![false; and.branches.len()];
        let mut taken = Vec::with_capacity(filled.len());
        for held in &run.stack {
            let operand = (0..filled.len()).find(|&i| {
                !filled[i]
                    && and.branches[i].options.iter().any(|option| {
                        *option.event_type == *held.event.event_type && option.alias == held.alias
                    })
            });
            let Some(i) = operand else {
                break;
            };
            filled[i] = true;
            taken.push(held.event.timestamp);
        }
        for at in taken {
            run.start_no_later_than(at);
        }
    }

    /// The states the pattern's start opens a run at, in the order it tries
    /// them ([`Self::try_start_run_inner`]): its transitions, then those of
    /// the states its epsilon transitions lead to.
    pub(crate) fn start_entries(&self) -> Vec<usize> {
        let start = &self.nfa.states[self.nfa.start_state];
        start
            .transitions
            .iter()
            .copied()
            .chain(
                start
                    .epsilon_transitions
                    .iter()
                    .flat_map(|&eps| self.nfa.states[eps].transitions.iter().copied()),
            )
            .collect()
    }

    /// The entry a restored run came in by, of `entries` in the order the
    /// start tries them: the first from which the events of the run's stack,
    /// read in order, lead where the run is ([`Paths::lead_from`]).
    /// Conditions are left out: the run is the snapshot's, whatever this
    /// program's conditions say of its events. `None` when they lead there
    /// from no entry, as for a run of a pattern that compiled otherwise.
    ///
    /// `by_a_closure` says of the first of these events whether a closure took
    /// each, or another step.
    fn entry_through(
        &self,
        paths: &Paths<'_>,
        entries: &[usize],
        run: &Run,
        by_a_closure: &[bool],
    ) -> Option<usize> {
        let held = run.stack.iter().enumerate().map(|(at, entry)| Held {
            event_type: &entry.event.event_type,
            alias: entry.alias.as_deref(),
            by_a_closure: by_a_closure.get(at).copied(),
        });
        let held: Vec<Held<'_>> = held.collect();
        let stands = Stands {
            state: run.current_state,
            operands: run.and_state.as_deref().map(|and| &and.completed[..]),
        };
        let mut entries = entries.iter().copied();
        entries.find(|&entry| paths.lead_from(&[entry], &held, stands))
    }

    /// Find the operands of its `and` that each waiting event of a restored
    /// run waits for, where the snapshot does not hold them: those of its type
    /// that do not refuse it on what their `where` says of the event alone,
    /// read now, and counted nowhere. One that none takes leaves at the next
    /// operand to match; a run that it opened takes nothing more.
    fn restore_what_waits(&mut self) {
        let evaluator = self.evaluator.as_deref();
        for run in self.runs.iter_mut().chain(
            self.partitioned_runs
                .values_mut()
                .flat_map(|partition| partition.runs.iter_mut()),
        ) {
            let Some(and) = &mut run.and_state else {
                continue;
            };
            let state = self.nfa.states.get(run.current_state);
            let config = state.and_then(|state| state.and_config.as_ref());
            // None in a run of another program, at a state that is no `and`.
            let branches = config.map_or(&[][..], |config| &config.branches);
            for waiting in &mut and.waiting {
                let event = &waiting.event;
                let of_its_type = |&(branch, at): &(usize, usize)| {
                    let branch = branches.get(branch);
                    let option = branch.and_then(|branch| branch.options.get(at));
                    option.is_some_and(|option| *option.event_type == *event.event_type)
                };
                waiting.options.retain(of_its_type);
                if waiting.options.is_empty() {
                    let options = branches.iter().enumerate().flat_map(|(i, branch)| {
                        (0..branch.options.len()).map(move |option| (i, option))
                    });
                    let may_take = |&option: &(usize, usize)| {
                        let place = Place::option(run.current_state, option);
                        self.parts.may_take(place, event, evaluator)
                    };
                    waiting.options = options.filter(of_its_type).filter(may_take).collect();
                }
            }
            resume_beside_the_closure(&self.nfa, run);
        }
    }

    /// Settle what the pattern asks of each event of its last closure with what the
    /// restored runs hold of it: they took it under the pattern as it was, which may
    /// have had other conditions and another mode.
    ///
    /// An event that the closure's condition would not take now can differ from those it
    /// takes next where the condition holds a field equal in them all
    /// ([`Self::with_fields_tied`]): it waits in a run of its own. The key of the partition
    /// is one in them whatever the condition was. In a run whose events
    /// do not all wait, the alias of the closure names the last that does. In a run that goes
    /// on in the closure, it names the last that the closure took, and would take now, as in a
    /// program that never stopped: where each event gives its match, where the closure
    /// compares each event with the one before, and for what ends the closure.
    fn restore_what_each_waits_for(&mut self) {
        // As where some wait no more, until the runs have told.
        self.let_each_wait_where(true);
        let Some(waited) = self.nfa.waited.take() else {
            return;
        };
        let nfa = &self.nfa;
        let closure = &nfa.states[waited.closure];
        let own = closure.predicate.as_ref();
        let compares_its_own =
            own.is_some_and(|own| predicate_references_alias(own, &waited.alias));
        let key = self.partition_by.as_ref();
        let tied_fields = self.tied.fields.iter().filter(|&field| Some(field) != key);
        let is_tied = tied_fields.count() > 0 || !self.tied.times.is_empty();
        let own = own.filter(|_| waited.each && is_tied);
        let evaluator = self.evaluator.as_deref();
        let mut some_are_gone = false;
        let mut families = FxHashMap::default();
        let mut settle = |runs: &mut Vec<Run>| {
            for run in std::mem::take(runs) {
                let OnOtherTerms {
                    waiting: apart,
                    first: first_apart,
                    last,
                } = taken_on_other_terms(own, &waited.alias, &run, evaluator);
                let first = runs.len();
                let ends = first_apart && waited.opened(&run);
                if apart.is_empty() && !ends {
                    runs.push(run);
                } else {
                    runs.extend(waited.set_apart(nfa, run, &apart, ends, &mut families));
                }
                for run in &mut runs[first..] {
                    if !waited.some_are_gone(run) {
                        continue;
                    }
                    some_are_gone = true;
                    if !waited.has_the_alias(run) {
                        continue;
                    }
                    let goes_on = (waited.is_open(run) && (compares_its_own || waited.each))
                        || (closure.end_reads_it() && waited.goes_on(nfa, run));
                    match last.as_ref().filter(|_| goes_on) {
                        Some(last) => waited.name(run, Arc::clone(last)),
                        None => waited.name_the_last(run),
                    };
                }
            }
        };
        settle(&mut self.runs);
        for partition in self.partitioned_runs.values_mut() {
            settle(&mut partition.runs);
        }
        self.let_each_wait_where(some_are_gone);
    }

    /// Each partitioned run there is, with its partition.
    fn runs_by_key(&self) -> impl Iterator<Item = (&PartitionKey, &Run)> {
        let partitions = self.partitioned_runs.iter();
        partitions.flat_map(|(key, partition)| partition.all_runs().map(move |run| (key, run)))
    }

    /// Count the deadlines of the runs there are now, and no others.
    pub(super) fn rebuild_deadlines(&mut self) {
        let mut deadlines = std::mem::take(&mut self.partition_deadlines);
        deadlines.list(self.runs_by_key());
        self.partition_deadlines = deadlines;
        self.listed_deadlines.list(&self.runs);
    }

    /// The deadlines counted are those the runs hold, checked at the end of
    /// each pass in a debug build.
    fn check_deadlines(&self) {
        if cfg!(debug_assertions) {
            self.listed_deadlines.check(&self.runs);
            self.partition_deadlines.check(self.runs_by_key());
        }
    }

    /// Give each run waiting out a negated step its constraint back.
    ///
    /// A checkpoint records the state a run is in, not the constraint that
    /// entering the negated step attached to it. Without it the forbidden
    /// event would not cancel a restored run, and at its deadline the run
    /// would be dropped instead of completing. The constraint is the step's,
    /// with the run's deadline, as entering the step built it; a step in the
    /// middle of the pattern also forbids the negated steps right after it,
    /// and has no deadline.
    ///
    /// The run watches them from the time it began to ([`Run::absences_from`]).
    /// On a negated step, that is its latest event: the step before took
    /// it, and the run takes none while it waits, so watching again gives
    /// the time back. After a closure, in it or on the negated step once
    /// an event has ended it or the run waits there for some of the
    /// closure's events ([`super::each`]), it is the closure's first event,
    /// which the run's times do not give: the checkpoint keeps it, and an
    /// older checkpoint, written without it, gives the run's earliest event.
    ///
    /// A run at the step before a negated step, where v0.11.0 keeps a run
    /// until its next event comes, enters the negated step as a run that
    /// takes the step before it does (`advance::enter_negation_if_next`). One
    /// in an `and` that only holds events is still in the gap before it.
    fn restore_pending_negations(&mut self) {
        let nfa = &self.nfa;
        for run in self.runs.iter_mut().chain(
            self.partitioned_runs
                .values_mut()
                .flat_map(|partition| partition.runs.iter_mut()),
        ) {
            if !run.pending_negations.is_empty() {
                continue;
            }
            let absences_from = run.absences_from;
            // A closure followed by a negated step watches it from inside.
            super::advance::watch_absence_after_closure(nfa, run);
            if !run.pending_negations.is_empty() {
                run.absences_from = absences_from;
            } else if nfa
                .states
                .get(run.current_state)
                .is_some_and(|state| state.state_type == StateType::Negation)
            {
                let negated = run.current_state;
                super::advance::watch_negations(nfa, run, negated);
                let left = |state: &State| {
                    let closed = state.can_close() && nfa.after_closure(state) == Some(negated);
                    closed || super::advance::absence_after_closure(nfa, state) == Some(negated)
                };
                let waited = nfa.waited.as_deref();
                if waited.is_some_and(|waited| waited.after == negated)
                    || nfa.states.iter().any(left)
                {
                    run.absences_from = absences_from;
                }
            } else if only_holds(run) {
                for negated in nfa.absences_before(run.current_state) {
                    super::advance::watch_negations(nfa, run, negated);
                }
                run.absences_from = absences_from;
            } else {
                super::advance::enter_negation_if_next(nfa, run);
            }
        }
    }

    /// Add a global negation condition that invalidates active runs. Its
    /// condition is read as a step reads its own: once per event, the
    /// `.where()` of the stream it names, then its other parts that read the
    /// event alone; then for each run the equalities with fields of the
    /// run's earlier events, the other comparisons with them, and the rest.
    pub fn add_negation(&mut self, event_type: String, predicate: Option<Predicate>) {
        // A global negation must see every run: none may stay parked.
        self.release_run_index();
        self.release_kept();
        // It judges a run wherever it waits: every step's alias is earlier.
        let aliases = super::nfa::all_aliases(&self.nfa);
        let step = Earlier { before: &aliases };
        self.global_negations.push(GlobalNegation {
            event_type,
            predicate: predicate.map(|p| in_reading_order(p, step)),
            asks_each: false,
        });
        self.let_each_wait();
        self.parts = EventParts::new(&self.nfa, &self.global_negations, self.evaluator.as_deref());
    }

    /// Builder method to add a global negation
    pub fn with_negation(mut self, event_type: String, predicate: Option<Predicate>) -> Self {
        self.add_negation(event_type, predicate);
        self
    }

    /// Set the maximum number of concurrent active runs.
    pub fn with_max_runs(mut self, max: usize) -> Self {
        self.max_runs = max;
        self
    }

    /// The cap on concurrent runs: on the whole pattern, or on each
    /// partition when the pattern is partitioned. A run that would exceed it
    /// is handled by the backpressure strategy; the default drops it and
    /// counts it in [`Self::total_runs_dropped`].
    pub const fn max_runs(&self) -> usize {
        self.max_runs
    }

    /// [`Self::with_max_runs`] on a running engine. Runs already open are
    /// kept even when they exceed a lower cap; the cap applies to the next
    /// run to open.
    pub fn set_max_runs(&mut self, max: usize) {
        self.max_runs = max;
    }

    /// Set the event selection strategy.
    pub fn with_strategy(mut self, strategy: SelectionStrategy) -> Self {
        self.strategy = strategy;
        // Under the others an event has one place in one match, or comes right after the
        // one before it: a step takes the first alone ([`SasePattern::Each`]).
        let one_way = strategy != SelectionStrategy::SkipTillAnyMatch;
        if one_way && self.nfa.states.iter().any(|state| state.each) {
            (self.nfa.states.iter_mut()).for_each(|state| state.each = false);
            (self.trends, self.fingerprints) = Trends::read_in(&mut self.nfa);
        }
        if strategy == SelectionStrategy::StrictContiguous {
            self.nfa.wait_for_the_next(|_, _| true);
            let trend_of = |at| self.trends.site(at).map(|site| site.trend);
            self.fingerprints = Fingerprints::of(&self.nfa, trend_of);
        }
        self.let_each_wait();
        self
    }

    /// BP-01: Set the backpressure strategy
    pub fn with_backpressure(mut self, strategy: BackpressureStrategy) -> Self {
        self.backpressure = strategy;
        self
    }

    /// Set the maximum number of events accumulated in a single Kleene closure.
    /// `n` events have 2^n − 1 subsets, so this cap bounds the exponential
    /// blowup of `.subsets()`.  Default: 20 (~1 M subsets).
    pub fn with_max_kleene_events(mut self, max: u32) -> Self {
        self.max_kleene_events = max;
        self
    }

    /// Set the maximum number of matches one run gives under `.subsets()`.
    /// Default: 10 000.
    pub fn with_max_enumeration_results(mut self, max: usize) -> Self {
        self.max_enumeration_results = max;
        self
    }

    /// IDX-01: Check if the engine has any interest in events of this type
    /// Can be used for early rejection to avoid unnecessary processing
    pub fn has_interest(&self, event_type: &str) -> bool {
        // Check if any NFA state expects this event type
        if self.event_type_index.has_interest(event_type) {
            return true;
        }
        // Also check global negations
        self.global_negations
            .iter()
            .any(|n| n.event_type == event_type)
    }

    /// The NFA the pattern compiled to.
    pub fn nfa(&self) -> &Nfa {
        &self.nfa
    }

    /// The NFA the pattern compiled to, for a test to change.
    #[cfg(test)]
    pub(crate) const fn nfa_mut(&mut self) -> &mut Nfa {
        &mut self.nfa
    }

    /// Keep the runs apart by the value of a field
    pub fn with_partition_by(mut self, field: String) -> Self {
        self.release_run_index();
        self.partition_by = Some(field);
        self.let_each_wait();
        self
    }

    /// Process an incoming event, returns completed matches
    pub fn process(&mut self, event: &varpulis_core::Event) -> Vec<MatchResult> {
        // PERF-01: Create SharedEvent once and reuse throughout processing
        // This avoids multiple deep clones when the event is captured by multiple runs
        let shared_event = Arc::new(event.clone());
        self.process_shared(shared_event)
    }

    /// BP-01: Process an event with detailed results including warnings and stats
    pub fn process_with_result(&mut self, event: &varpulis_core::Event) -> ProcessResult {
        let shared_event = Arc::new(event.clone());
        self.counting(|this| this.process_shared_with_result(shared_event))
    }

    /// MET-01: Process an event with full instrumentation and metrics recording
    /// This version records detailed metrics including latency histograms
    pub fn process_instrumented(&mut self, event: &varpulis_core::Event) -> Vec<MatchResult> {
        self.counting(|this| this.process_instrumented_inner(event))
    }

    fn process_instrumented_inner(&mut self, event: &varpulis_core::Event) -> Vec<MatchResult> {
        let start = Timestamp::now();
        let shared_event = Arc::new(event.clone());

        // Record event being processed
        self.metrics.record_event_processed();
        self.metrics.update_last_event_time(event.timestamp);

        // ET-01: Handle event-time with robust late event handling
        if self.time_semantics == TimeSemantics::EventTime {
            if let Some(ref mut etm) = self.event_time_manager {
                match etm.process_event(&shared_event) {
                    EventTimeResult::TooLate { .. } => {
                        self.metrics.record_late_event_dropped();
                        self.metrics.record_event_latency(start.elapsed());
                        return Vec::new();
                    }
                    EventTimeResult::Late { .. } => {
                        self.metrics.record_late_event_accepted();
                    }
                    EventTimeResult::OnTime => {}
                }
                // Update watermark from manager
                if matches!(self.clock, Clock::Own) {
                    self.watermark = etm.watermark();
                }
                if let Some(wm) = self.watermark {
                    self.metrics.update_watermark(wm);
                }
            } else {
                // Fallback to simple watermark update
                self.update_watermark(&shared_event);
            }
        }

        // Clean up timed-out runs. A deadline can *complete* a negated step
        // as well as expire a run, so what it returns is carried into this
        // call's output rather than dropped.
        let runs_before_cleanup = self.total_run_count();
        let clocks = StepClocks::own();
        let timeout_matches = self.cleanup_before(&shared_event, &clocks);
        let expired_count = runs_before_cleanup.saturating_sub(self.total_run_count());
        for _ in 0..expired_count {
            self.metrics.record_run_expired();
        }

        // Check global negations
        let invalidated_before = self.count_invalidated_runs();
        self.check_global_negations(&shared_event);
        let newly_invalidated = self.count_invalidated_runs() - invalidated_before;
        for _ in 0..newly_invalidated {
            self.metrics.record_run_invalidated();
        }

        // Check if any state is interested in this event (for "ignored" metric)
        let has_interest = self.has_interest(&shared_event.event_type);

        let mut completed = timeout_matches;

        // Process runs
        if let Some(ref partition_field) = self.partition_by.clone() {
            let Some(partition_key) =
                partition_of(&shared_event, partition_field, self.evaluator.as_deref())
            else {
                let completed = self.hand_on(completed).collect();
                self.metrics.record_event_latency(start.elapsed());
                return completed;
            };

            let (advanced, offered) =
                self.process_partition_shared(&partition_key, Arc::clone(&shared_event), &clocks);
            completed.extend(advanced);
            // A run a `within` ends at an event counts as one the clock ends.
            let mut ended = offered.ended;
            ended += self.open_runs(
                &shared_event,
                Some(&partition_key),
                offered,
                &clocks,
                &mut completed,
                Self::record_opened,
            );
            for _ in 0..ended {
                self.metrics.record_run_expired();
            }
        } else {
            let (advanced, offered) = self.process_runs_shared(Arc::clone(&shared_event), &clocks);
            completed.extend(advanced);
            let mut ended = offered.ended;
            ended += self.open_runs(
                &shared_event,
                None,
                offered,
                &clocks,
                &mut completed,
                Self::record_opened,
            );
            for _ in 0..ended {
                self.metrics.record_run_expired();
            }
        }
        self.keep_the_latest(&shared_event, &mut completed);

        let completed: Vec<MatchResult> = self.hand_on(completed).collect();

        // Record metrics
        if !completed.is_empty() {
            self.metrics.record_event_matched();
            self.metrics.record_matches(completed.len());
            for result in &completed {
                self.metrics.record_run_completed();
                self.metrics.record_match_duration(result.duration);
            }
        } else if !has_interest {
            self.metrics.record_event_ignored();
        }

        // Update peak runs
        self.metrics.update_peak_runs(self.total_run_count());

        // Record latency
        self.metrics.record_event_latency(start.elapsed());

        completed
    }

    /// Helper to count invalidated runs (for metrics)
    fn count_invalidated_runs(&self) -> usize {
        let in_runs = self.runs.iter().filter(|r| r.invalidated).count();
        let in_partitions: usize = self
            .partitioned_runs
            .values()
            .map(|partition| partition.runs.iter().filter(|r| r.invalidated).count())
            .sum();
        in_runs + in_partitions
    }

    /// BP-01: Process shared event with detailed results
    fn process_shared_with_result(&mut self, event: SharedEvent) -> ProcessResult {
        let mut warnings = Vec::new();
        let mut stats = ProcessStats::default();

        // Check utilization and warn if approaching limit
        let current_runs = self.total_run_count();
        let utilization = current_runs as f64 / self.max_runs as f64;
        if utilization > 0.8 {
            warnings.push(ProcessWarning::ApproachingLimit {
                current: current_runs,
                max: self.max_runs,
                utilization,
            });
        }

        // Update watermark tracking for event-time processing
        if self.time_semantics == TimeSemantics::EventTime {
            self.update_watermark(&event);
        }

        // Clean up timed-out runs (a deadline can complete a negated step)
        let clocks = StepClocks::own();
        let timeout_matches = self.cleanup_before(&event, &clocks);

        // Check global negations
        self.check_global_negations(&event);

        let mut completed = timeout_matches;
        // What each run opened gave: counted, and its warning kept.
        let mut opened = |_: &mut Self, added: bool, warning: Option<ProcessWarning>| {
            if added {
                stats.runs_created += 1;
            }
            warnings.extend(warning);
        };

        // PERF(Opt7): Borrow partition_by instead of cloning per event
        if let Some(ref partition_field) = self.partition_by {
            let Some(partition_key) =
                partition_of(&event, partition_field, self.evaluator.as_deref())
            else {
                let matches: Vec<MatchResult> = self.hand_on(completed).collect();
                stats.runs_completed = matches.len();
                stats.active_runs = self.total_run_count();
                return ProcessResult {
                    matches,
                    warnings,
                    stats,
                };
            };

            let (advanced, offered) =
                self.process_partition_shared(&partition_key, Arc::clone(&event), &clocks);
            completed.extend(advanced);
            self.open_runs(
                &event,
                Some(&partition_key),
                offered,
                &clocks,
                &mut completed,
                &mut opened,
            );
        } else {
            let (advanced, offered) = self.process_runs_shared(Arc::clone(&event), &clocks);
            completed.extend(advanced);
            self.open_runs(&event, None, offered, &clocks, &mut completed, &mut opened);
        }
        self.keep_the_latest(&event, &mut completed);

        let matches: Vec<MatchResult> = self.hand_on(completed).collect();
        stats.runs_completed = matches.len();
        stats.active_runs = self.total_run_count();

        ProcessResult {
            matches,
            warnings,
            stats,
        }
    }

    /// When a freshly-started run's current state is a Kleene self-loop, the
    /// first event landed there directly (e.g., for a Kleene-final pattern
    /// like `B+`). The standard Kleene accumulation/emission code in
    /// `advance_run_shared` was bypassed because the run was just created.
    /// This helper applies the equivalent Kleene-entry handling: initializes
    /// `kleene_capture` and produces an `Each`-mode match if appropriate.
    fn post_start_kleene_handling(
        &self,
        run: &mut Run,
        event: &SharedEvent,
        mode: EmissionMode,
    ) -> Option<Completed> {
        let state = &self.nfa.states[run.current_state];
        if !(state.state_type == StateType::Kleene && state.self_loop) {
            return None;
        }

        // Initialize kleene_capture and add the first event so Subsets/Longest
        // modes can enumerate or capture later.
        run.kleene_capture.get_or_insert_with(Box::default).take(
            event,
            state.alias.as_deref(),
            self.max_kleene_events,
        );
        if state.gives.is_some() {
            let evaluator = self.evaluator.as_deref();
            state.let_the_last_go(run, &self.nfa, event, evaluator);
        }

        // For Each mode, emit immediately with current bindings, when the
        // closure ends the pattern
        (mode == EmissionMode::Each && state.has_epsilon_to_accept).then(|| Completed::so_far(run))
    }

    /// Process a shared event reference (avoids redundant cloning)
    pub fn process_shared(&mut self, event: SharedEvent) -> Vec<MatchResult> {
        self.process_shared_by(event, &StepClocks::own()).collect()
    }

    /// [`Self::process_shared`] for a host that knows the clock of each type
    /// the pattern's runs wait for ([`Self::follow_step_clocks`]): `clocks`,
    /// as `event` finds them. The pattern has taken the event when it returns,
    /// and the matches are made as the host goes through them.
    pub fn process_shared_by(&mut self, event: SharedEvent, clocks: &StepClocks<'_>) -> Matches {
        self.counting(|this| this.process_shared_inner(event, clocks))
    }

    /// Run `process` for one event, and count the event in
    /// [`Self::total_events_without_value`] when a step's condition could
    /// not judge it, in [`Self::total_and_events_evicted`] when a run let go of a
    /// waiting one, in [`Self::total_closure_events_unasked`], and in
    /// [`Self::late_runs_cut`] the runs whose closure it ended late at a loss ([`note_cut`]).
    fn counting<R>(&mut self, process: impl FnOnce(&mut Self) -> R) -> R {
        take_without_value();
        take_evicted();
        take_past_the_list();
        let result = process(self);
        self.total_events_without_value += u64::from(take_without_value());
        let past_the_list = take_past_the_list();
        self.total_closure_events_unasked += u64::from(past_the_list.unasked);
        if past_the_list.cut > 0 {
            self.late_runs_cut.note_a_late_end(past_the_list.cut.into());
        }
        self.total_and_events_evicted += u64::from(take_evicted());
        result
    }

    /// Under `.latest()`, leave out of the runs that are `completed` at `event` all but
    /// the one that began last, for each event that completes some ([`Completed::end`]):
    /// the one at hand, or one read before it. That of an event which has completed one
    /// before is left out too.
    fn keep_the_latest(&mut self, event: &SharedEvent, completed: &mut Vec<Completed>) {
        if !self.latest || completed.is_empty() {
            return;
        }
        let mut last = FxHashMap::default();
        for run in completed.iter() {
            if let Some(end) = run.end(event) {
                let of_it = last.entry(Arc::as_ptr(end));
                let (_, began) = of_it.or_insert_with(|| (Arc::clone(end), run.began()));
                *began = run.began().max(*began);
            }
        }
        if let Some(ahead) = &mut self.ahead {
            last.retain(|_, (end, _)| ahead.completes_first(end));
        }
        completed.retain(|run| {
            let kept = |end| last.get(&Arc::as_ptr(end));
            run.end(event)
                .is_none_or(|end| kept(end).is_some_and(|(_, began)| *began == run.began()))
        });
    }

    /// Count the matches of the runs an event completed, and hand them on.
    fn hand_on(&mut self, completed: Vec<Completed>) -> Matches {
        let matches = Matches::from(completed);
        self.total_runs_completed += matches.len() as u64;
        matches
    }

    fn process_shared_inner(&mut self, event: SharedEvent, clocks: &StepClocks<'_>) -> Matches {
        // Update watermark tracking for event-time processing
        if self.time_semantics == TimeSemantics::EventTime {
            self.update_watermark(&event);
        }

        // Clean up timed-out runs (uses watermark in EventTime mode). A
        // deadline can complete a negated step, so keep what it returns.
        let mut completed = self.cleanup_before(&event, clocks);

        // Check global negations - invalidate runs that match
        self.check_global_negations(&event);

        let ahead = self.ahead.as_mut();
        if ahead.is_some_and(|ahead| ahead.has_to_ask(&event)) {
            self.ask_ahead(&event, clocks);
        }

        // PERF(Opt7): Borrow partition_by instead of cloning per event
        if let Some(ref partition_field) = self.partition_by {
            let Some(partition_key) =
                partition_of(&event, partition_field, self.evaluator.as_deref())
            else {
                return self.hand_on(completed);
            };

            // Process partitioned runs
            let (advanced, offered) =
                self.process_partition_shared(&partition_key, Arc::clone(&event), clocks);
            completed.extend(advanced);
            self.open_runs(
                &event,
                Some(&partition_key),
                offered,
                clocks,
                &mut completed,
                |_, _, _| {},
            );
        } else {
            // Non-partitioned processing
            let (advanced, offered) = self.process_runs_shared(Arc::clone(&event), clocks);
            completed.extend(advanced);
            self.open_runs(&event, None, offered, clocks, &mut completed, |_, _, _| {});
        }
        self.keep_the_latest(&event, &mut completed);

        if let Some(ahead) = &mut self.ahead {
            let refused = self.parts.has_read_some()
                && ahead.is_refused(&event, |place| self.parts.has_refused(place));
            if !refused {
                ahead.note(&event);
            }
        }
        self.hand_on(completed)
    }

    /// Have the pattern ask what it holds ahead of `event`, which it is to read,
    /// as [`Ahead::has_to_ask`] says.
    #[cold]
    fn ask_ahead(&mut self, event: &SharedEvent, clocks: &StepClocks<'_>) {
        let Some(ahead) = &mut self.ahead else {
            return;
        };
        let field = self.partition_by.as_deref();
        let evaluator = self.evaluator.as_deref();
        apart(evaluator, &mut || {
            ahead.ask(
                event,
                clocks,
                &self.nfa,
                field,
                evaluator,
                |place, event| self.parts.may_take(place, event, evaluator),
            );
        });
    }

    /// Open the runs `event` starts in the partition `key` (among all runs
    /// without `.partition_by()`), once the open runs have had it
    /// (`offered`). Every path that processes an event opens its runs here;
    /// `opened` hears of each, with whether the run cap let it in and any
    /// warning.
    ///
    /// Every event that can start the pattern opens a run, but for two
    /// shapes. A pattern with a trend (a closure whose condition reads its
    /// own alias: `.increasing()`, `.decreasing()`) has one run per group
    /// ([`crate::nfa::TrendGroup`]) past the trend's anchor step: it starts
    /// at the last event before the trend's first point, and while the
    /// trend lasts an event that does not continue it opens no other run
    /// there ([`Offered::group_holds`]). At the pattern's first step, a run
    /// that completes the anchor step takes the place of its group's run
    /// waiting for the trend ([`Offered::giving_way`],
    /// [`Self::settle_arrivals`]). A closure that starts and ends the
    /// pattern, without a trend (`all B as b`), has one run per partition
    /// and `within`, which every event it takes would otherwise open again
    /// (ADR-006).
    ///
    /// Returns how many runs a `within` ended here ([`Self::settle_arrivals`]).
    fn open_runs(
        &mut self,
        event: &SharedEvent,
        key: Option<&PartitionKey>,
        offered: Offered,
        clocks: &StepClocks<'_>,
        completed: &mut Vec<Completed>,
        mut opened: impl FnMut(&mut Self, bool, Option<ProcessWarning>),
    ) -> usize {
        let trend = self.trends.any();
        let mut expired = 0;
        if !offered.aside.is_empty() {
            self.keep_aside(key, |run| offered.aside.contains(&run.seq));
        }
        // What the runs noted of the event's group is the group of the run
        // it opens, and no other run arrived at a trend's site.
        let noted = trend && offered.arrived.is_empty() && self.trends.keyed_by_event;
        let group_holds = noted && self.holds(key, &offered);
        if trend {
            if group_holds && self.trends.opens_at_sites {
                return expired;
            }
            if let Seqs::One(waiting) = offered.giving_way {
                let moves =
                    noted && !self.trends.anchors.is_empty() && self.opens_after(offered.consumed);
                if let Some(moved) = moves
                    .then(|| self.move_base(event, key, waiting, clocks.late()))
                    .flatten()
                {
                    if moved {
                        self.total_runs_created += 1;
                        opened(self, true, None);
                    }
                    return expired;
                }
            }
        } else if self.nfa.is_kleene_final_from_start() && self.holds_a_run_for(key, event, clocks)
        {
            return expired;
        }
        let mut rest = Vec::new();
        let mut first = self.try_start_run_after(Arc::clone(event), offered.consumed, &mut rest);
        if trend {
            // A run the event opens that holds a trend's base or point.
            let at_site = first.as_ref().is_some_and(|run| {
                self.trends
                    .site(run.current_state)
                    .is_some_and(|site| site.first)
            });
            let stays = if noted {
                let giving_way = offered.giving_way.as_slice();
                if at_site && !group_holds && !giving_way.is_empty() {
                    self.give_way(key, giving_way);
                }
                !(at_site && group_holds)
            } else if at_site || !offered.arrived.is_empty() {
                let opening = first.as_ref().filter(|_| at_site);
                let arrived = &offered.arrived;
                let (stays, ended) =
                    self.settle_arrivals(key, event, arrived, opening, clocks, completed);
                expired = ended;
                stays
            } else {
                true
            };
            if !stays {
                first = None;
            }
        }
        let first = match first {
            Some(run) => run,
            None if !rest.is_empty() => rest.remove(0),
            None => return expired,
        };
        let mode = self.resolved_emission_mode();
        let mut open = |this: &mut Self, mut run: Run| {
            run.late = clocks.late();
            completed.extend(this.post_start_kleene_handling(&mut run, event, mode));
            let (added, warning) = if this.ends_reading_on(&mut run, key, completed) {
                (true, None)
            } else {
                this.admit_new_run(run, key, clocks, completed)
            };
            if added {
                this.total_runs_created += 1;
            }
            opened(this, added, warning);
        };
        open(self, first);
        for run in rest {
            open(self, run);
        }
        expired
    }

    /// Offer `run`, which an event has just opened in the partition `key`, what
    /// the pattern holds after that event, and whether it has ended there.
    fn ends_reading_on(
        &self,
        run: &mut Run,
        key: Option<&PartitionKey>,
        completed: &mut Vec<Completed>,
    ) -> bool {
        let Some(ahead) = Ahead::after_the_event(&self.ahead) else {
            return false;
        };
        let reading = ReadingOn {
            nfa: &self.nfa,
            limits: self.kleene_limits(),
            arrival: Arrival::in_time(),
            evaluator: self.evaluator.as_deref(),
            parts: &self.parts,
            mode: self.resolved_emission_mode(),
            ahead,
            key,
        };
        let mut effects = Effects::default();
        let advanced = reading.read_on(run, &mut effects);
        completed.append(&mut effects.completed);
        !Self::apply_advance(advanced, &mut false)
    }

    /// Whether a run of the event's group keeps it ([`Offered::group_holds`]), among the runs
    /// of the partition `key` (all runs without one): one in an `or` does while it is there.
    fn holds(&self, key: Option<&PartitionKey>, offered: &Offered) -> bool {
        let in_an_or = offered.hold_in_an_or.as_slice();
        if offered.group_holds || in_an_or.is_empty() {
            return offered.group_holds;
        }
        let runs = match key {
            Some(key) => self
                .partitioned_runs
                .get(key)
                .map_or(&[][..], |partition| &partition.runs[..]),
            None => &self.runs,
        };
        in_an_or
            .iter()
            .any(|seq| runs.binary_search_by_key(seq, |run| run.seq).is_ok())
    }

    /// At the pattern's first step ([`Trends::anchors`]), move the base of
    /// `waiting` (a run, by `seq`), which waits for its trend's first point,
    /// to `event`, of its group: the run becomes the one the event opens
    /// ([`Run::restart`]), the last created of the partition `key` (of all
    /// runs without one). The event reads what it reads to open a run, and
    /// leaves the runs that a run opened in the place of `waiting` leaves.
    ///
    /// Returns whether the event opened a run so. `None` when it is to open
    /// one as usual, nothing read: the runs are past their cap, which
    /// decides what becomes of a run opened, or `waiting` is not there.
    fn move_base(
        &mut self,
        event: &SharedEvent,
        key: Option<&PartitionKey>,
        waiting: u64,
        late: Duration,
    ) -> Option<bool> {
        let (parked, runs) = match key {
            Some(key) => {
                let partition = self.partitioned_runs.get_mut(key)?;
                (partition.parked_run_count(), &mut partition.runs)
            }
            None => (self.listed_parked_count(), &mut self.runs),
        };
        if runs.len() + parked > self.max_runs {
            return None;
        }
        let at = runs.binary_search_by_key(&waiting, |r| r.seq).ok()?;
        let nfa = &self.nfa;
        let evaluator = self.evaluator.as_deref();
        // As `start_at` finds the step that opens the run.
        let takes = |&&step: &&usize| {
            let step = &nfa.states[step];
            step_matches(event, step, &EMPTY_CAPTURED, evaluator, &self.parts, true)
        };
        let Some(&anchor) = self.trends.anchors.iter().find(takes) else {
            return Some(false);
        };
        let step = &nfa.states[anchor];
        let run = &mut runs[at];
        let was = run.held();
        run.restart(
            anchor,
            Arc::clone(event),
            step.alias.as_deref(),
            self.time_semantics,
            step.timeout,
            late,
        );
        super::advance::enter_negation_if_next(nfa, run);
        match key {
            Some(key) => self.partition_deadlines.moved(was, run, key),
            None => self.listed_deadlines.moved(was, run),
        }
        if at + 1 < runs.len() {
            let run = runs.remove(at);
            runs.push(run);
        }
        #[cfg(test)]
        {
            self.bases_moved += 1;
        }
        Some(true)
    }

    /// At the pattern's first step, the runs that completed a trend's
    /// anchor step at `event`: those that arrived at the trend's site from
    /// inside it (`arrived`, by `seq`), and the run the event opens there
    /// (`opening`). Each takes the place of its group's run waiting for the
    /// trend ([`crate::advance::same_group`]); several at one event, the one
    /// the selection opened last stays. They leave instead while their
    /// group's trend lasts, and when the group's waiting run hides the
    /// event (stamped before its latest event) or the event says nothing
    /// about the trend. A run of the group past its `within` at the event ends
    /// first, as the clock would end it (its matches on `completed`), is kept
    /// for the step it waits for ([`Self::keep_aside`]), or waits on
    /// ([`Trends::ends_by`]), and counts as no run of the group. Returns whether
    /// `opening` stays, and how many runs a `within` ended.
    fn settle_arrivals(
        &mut self,
        key: Option<&PartitionKey>,
        event: &SharedEvent,
        arrived: &[u64],
        opening: Option<&Run>,
        clocks: &StepClocks<'_>,
        completed: &mut Vec<Completed>,
    ) -> (bool, usize) {
        let ordered = self.time_semantics == TimeSemantics::EventTime && !event.time_unreadable();
        let runs: &[Run] = match key {
            Some(key) => self
                .partitioned_runs
                .get(key)
                .map_or(&[][..], |partition| &partition.runs[..]),
            None => &self.runs,
        };
        let (trends, mode) = (&self.trends, self.resolved_emission_mode());
        let at = |run: &Run| trends.site(run.current_state);
        let mut arrivals: Vec<&Run> = runs
            .iter()
            .filter(|r| !r.invalidated && arrived.contains(&r.seq) && at(r).is_some())
            .collect();
        arrivals.extend(opening);
        let mut leaving: Vec<u64> = Vec::new();
        let mut expired: Vec<u64> = Vec::new();
        let mut aside: Vec<u64> = Vec::new();
        let steps = self.steps.as_ref();
        let mut settled = vec![false; arrivals.len()];
        for one in 0..arrivals.len() {
            if settled[one] {
                continue;
            }
            let Some(site) = at(arrivals[one]) else {
                continue;
            };
            let trend = &self.nfa.states[site.trend];
            let group = |run: &Run| {
                at(run).is_some_and(|s| s.trend == site.trend)
                    && same_group(trend, arrivals[one], run, self.evaluator.as_deref())
            };
            let mut mine = Vec::new();
            for other in one..arrivals.len() {
                if !settled[other] && group(arrivals[other]) {
                    settled[other] = true;
                    mine.push(arrivals[other].seq);
                }
            }
            let mut waiting = Vec::new();
            let mut stays = false;
            for run in runs
                .iter()
                .filter(|r| !r.invalidated && !arrived.contains(&r.seq) && group(r))
            {
                if ordered && run.event_time_excludes(event.timestamp) {
                    if !trends.ends_by(&self.nfa, run, &event.event_type, mode) {
                        continue;
                    }
                    if steps.is_some_and(|steps| steps.is_of_use(run, clocks)) {
                        aside.push(run.seq);
                    } else {
                        expired.push(run.seq);
                    }
                    continue;
                }
                let site = at(run).unwrap_or(site);
                let base_only = site.waiting || (site.first_is_base && run.took_one_event());
                stays |= !base_only
                    || says_nothing(trend, event)
                    || (ordered && run.hides(event.timestamp));
                waiting.push(run.seq);
            }
            if stays {
                leaving.extend(mine);
            } else {
                let last = mine.iter().copied().max();
                leaving.extend(waiting);
                leaving.extend(mine.into_iter().filter(|seq| Some(*seq) != last));
            }
        }
        let opening_stays = opening.is_none_or(|run| !leaving.contains(&run.seq));
        if !aside.is_empty() {
            self.keep_aside(key, |run| aside.contains(&run.seq));
        }
        if !expired.is_empty() {
            let ending = Ending {
                nfa: &self.nfa,
                watermark: event.timestamp,
                limits: self.kleene_limits(),
                mode,
            };
            let runs = match key {
                Some(key) => self
                    .partitioned_runs
                    .get_mut(key)
                    .map(|partition| &mut partition.runs),
                None => Some(&mut self.runs),
            };
            let mut ended = Vec::new();
            for run in runs.into_iter().flatten() {
                if expired.contains(&run.seq) {
                    ending.end(run, &mut ended);
                }
            }
            in_creation_order(&mut ended);
            completed.extend(ended);
            leaving.extend(&expired);
        }
        if !leaving.is_empty() {
            self.give_way(key, &leaving);
        }
        (opening_stays, expired.len())
    }

    /// The runs of the partition `key` (of all runs without one) that are
    /// in `giving_way` leave: a run that completed the anchor step of
    /// their trend takes their place, or their group keeps the run it has
    /// ([`Self::open_runs`], [`Self::settle_arrivals`]). Each is at a
    /// trend's site, so it is listed, never parked ([`Offered::note_trend`]),
    /// and follows no alternative of an `or`: the alternatives it forked
    /// into, after the trend, go on without it, as when it moves on.
    fn give_way(&mut self, key: Option<&PartitionKey>, giving_way: &[u64]) {
        let leaves = |r: &mut Run| giving_way.contains(&r.seq);
        match key {
            Some(key) => {
                let Some(partition) = self.partitioned_runs.get_mut(key) else {
                    return;
                };
                for run in partition.runs.extract_if(.., leaves) {
                    self.partition_deadlines.release(&run, key);
                }
            }
            None => {
                for run in self.runs.extract_if(.., leaves) {
                    self.listed_deadlines.release(&run);
                }
            }
        }
    }

    /// Keep the runs of the partition `key` (of all runs without one) that
    /// `leaves` says are aside: at a trend, or waiting for it, an event of their
    /// group came past their `within`, and the step they wait for can still come.
    fn keep_aside(&mut self, key: Option<&PartitionKey>, leaves: impl Fn(&Run) -> bool) {
        self.plan_kept();
        let leaves = |run: &mut Run| leaves(run);
        let aside = |run: Run| Run { aside: true, ..run };
        let Some(key) = key else {
            for run in self.runs.extract_if(.., leaves) {
                self.listed_deadlines.release(&run);
                self.kept.insert(aside(run), None);
            }
            return;
        };
        let Some(partition) = self.partitioned_runs.get_mut(key) else {
            return;
        };
        for run in partition.runs.extract_if(.., leaves) {
            self.partition_deadlines.release(&run, key);
            self.kept.insert(aside(run), Some(key.clone()));
        }
        if partition.is_empty() {
            self.partitioned_runs.remove(key);
        }
    }

    /// Whether the partition `key` (the engine, without one) holds a run,
    /// listed or parked, that no `.not()` clause cancelled and whose
    /// `within`, from its first event, `event` falls in. A run stays past
    /// its `within` while the clock is behind its deadline (`.watermark()`,
    /// or a type of the pattern whose clock lags), for the events that come
    /// late: it takes no event past it, so such an event opens the next
    /// run. An event that comes late, stamped before the run's first, opens
    /// its own; one whose time could not be read counts at the time it was
    /// placed at, as for the run that would take it. A run that stays past
    /// its end for such events counts for those it takes.
    fn holds_a_run_for(
        &self,
        key: Option<&PartitionKey>,
        event: &SharedEvent,
        clocks: &StepClocks<'_>,
    ) -> bool {
        let ordered = self.time_semantics == TimeSemantics::EventTime && !event.time_unreadable();
        let at = event.timestamp;
        let own = self.steps.as_ref().and(self.watermark);
        let is_passed = |r: &Run| own.is_some_and(|own| r.is_timed_out_event_time(own));
        let past = self.leaves_the_passed(clocks).map(PastEnd::Left);
        let left = Left::to(event, past, &self.kept, self.steps.as_ref(), clocks);
        let covers = |r: &Run| {
            !(r.invalidated
                || r.event_time_excludes(at)
                || (ordered && r.began_after(at))
                || (ordered && r.hides(at) && is_passed(r))
                || left.as_ref().is_some_and(|left| left.misses(r)))
        };
        // The latest run first: it is the one that still takes events.
        match key {
            Some(key) => self.partitioned_runs.get(key).is_some_and(|partition| {
                partition.runs.iter().rev().any(covers) || partition.parked_runs().any(covers)
            }),
            None => self.runs.iter().rev().any(covers) || self.parked_runs().any(covers),
        }
    }

    /// The metrics of a run an event opened: created, or dropped at the
    /// run cap.
    fn record_opened(&mut self, added: bool, _: Option<ProcessWarning>) {
        if added {
            self.metrics.record_run_created();
        } else {
            self.metrics.record_run_dropped();
        }
    }

    /// Keep a run an event just opened, within the run cap; or, when that
    /// one event completed the pattern (`A or B`, a single step), emit its
    /// match: there is nothing left for a run to wait for.
    fn admit_new_run(
        &mut self,
        mut run: Run,
        partition_key: Option<&PartitionKey>,
        clocks: &StepClocks<'_>,
        completed: &mut Vec<Completed>,
    ) -> (bool, Option<ProcessWarning>) {
        if self.nfa.states[run.current_state].state_type == StateType::Accept {
            completed.push(Completed::whole(&mut run));
            return (true, None);
        }
        match partition_key {
            Some(key) => self.handle_backpressure_partitioned(key, run, clocks, completed),
            None => self.handle_backpressure(run, clocks, completed),
        }
    }

    /// Whether there is room for one more run, `what_comes`, in the partition `key` or in
    /// the pattern without one, where the cap was reached: runs past their
    /// end make it, but for those that are awaited ([`Steps::awaited_from`]); for a copy,
    /// those that are over alone do, and no wait ends ([`RoomFor`]).
    /// Those are the kept ones, in a pattern whose cap they are under too; and
    /// in one that time completes, whose clock can be far behind the latest
    /// time read, those that wait for a step and that this time has passed,
    /// less the pattern's `.watermark()`; and under `.latest()`, runs that others
    /// outdo ([`Self::make_room_among_the_first`]). A run that waits for time leaves
    /// with its match: before all of them, one that is over later than its
    /// deadline says ([`Self::end_late_waits`]).
    #[cold]
    fn make_room(
        &mut self,
        what_comes: RoomFor<'_>,
        key: Option<&PartitionKey>,
        clocks: &StepClocks<'_>,
        completed: &mut Vec<Completed>,
    ) -> bool {
        if self.leaves_the_passed(clocks).is_some() || self.behind_from.is_some() {
            self.keep_the_passed(key, Some(clocks), key.is_none());
        }
        loop {
            let (held, kept) = match key {
                Some(key) => (self.partitioned_runs.get(key).map_or(0, Partition::len), 0),
                None => {
                    let listed = self.runs.len() + self.listed_parked_count();
                    (listed, self.kept.len())
                }
            };
            if held + kept < self.max_runs {
                return true;
            }
            let made = self.end_late_waits(what_comes, key, completed)
                || (kept > 0 && self.make_room_among_the_kept(what_comes, clocks))
                || self.make_room_among_the_passed(what_comes, key, clocks)
                || (self.latest && self.make_room_among_the_first(key));
            if !made {
                return false;
            }
        }
    }

    /// Make room for `what_comes` among the runs kept past their end
    /// ([`KeptRuns::make_room`]). Whether any left.
    fn make_room_among_the_kept(
        &mut self,
        what_comes: RoomFor<'_>,
        clocks: &StepClocks<'_>,
    ) -> bool {
        let (Some(steps), Some(own)) = (&self.steps, self.read_past()) else {
            return false;
        };
        let stay_from = |state| steps.stay_from(what_comes, state, own, clocks);
        let over = |run: &Run| steps.is_over(run, clocks);
        let left = self
            .kept
            .make_room(what_comes, stay_from, over, self.max_runs);
        self.count_what_left(&left, clocks);
        !left.is_empty()
    }

    /// Make room for `what_comes` among the runs of the partition `key` (among all runs
    /// without one) that time completes, that are over later than their deadline says
    /// ([`Self::earliest_end`]), and whose deadline the pattern's clock has
    /// passed. At the cap they wait no longer than the others do: an eighth of
    /// them ([`Room`]) leaves with the match its deadline gives. None does for a copy,
    /// whose run goes on with the event: one read late can still forbid that match.
    /// Whether any left.
    fn end_late_waits(
        &mut self,
        what_comes: RoomFor<'_>,
        key: Option<&PartitionKey>,
        completed: &mut Vec<Completed>,
    ) -> bool {
        let end = self.has_late_waits() && !matches!(what_comes, RoomFor::Copy);
        let Some(watermark) = self.watermark.filter(|_| end) else {
            return false;
        };
        let ending = Ending {
            nfa: &self.nfa,
            watermark,
            limits: self.kleene_limits(),
            mode: self.resolved_emission_mode(),
        };
        let runs = match key {
            Some(key) => match self.partitioned_runs.get_mut(key) {
                Some(partition) => &mut partition.runs,
                None => return false,
            },
            None => &mut self.runs,
        };
        let steps = self.steps.as_ref();
        let waits = |run: &Run| steps.is_none_or(|of| !of.waits_for_a_step(run.current_state));
        let mut room = Room::default();
        for (at, run) in runs.iter().enumerate() {
            let ends = !run.late.is_zero() && run.is_timed_out_event_time(watermark);
            if ends && waits(run) && !what_comes.spares(run.seq) {
                room.offer(run, false, at);
            }
        }
        let mut leave = room.leave(self.max_runs);
        leave.sort_unstable();
        let mut leaving = Leaving::default();
        for &at in &leave {
            leaving.end(at);
        }
        let mut given = Vec::new();
        leaving.take_out(runs, None, |mut run| {
            match key {
                Some(key) => self.partition_deadlines.release(&run, key),
                None => self.listed_deadlines.release(&run),
            }
            ending.end(&mut run, &mut given);
        });
        in_creation_order(&mut given);
        given.sort_by_key(Completed::completed_at);
        completed.extend(given);
        self.count_cut(leave.len());
        !leave.is_empty()
    }

    /// Count `waits` that ended before the events that were still to come to them
    /// ([`Self::late_runs_cut`]).
    #[inline]
    fn count_cut(&self, waits: usize) {
        if waits > 0 {
            self.late_runs_cut.note(waits as u64);
        }
    }

    /// Make room for `what_comes` among the runs of the partition `key` (among all runs
    /// without one) that wait for a step, in a pattern that time completes, and that
    /// the pattern has read past ([`Self::read_past`]): as among the kept runs
    /// ([`Room`]). Whether any left.
    fn make_room_among_the_passed(
        &mut self,
        what_comes: RoomFor<'_>,
        key: Option<&PartitionKey>,
        clocks: &StepClocks<'_>,
    ) -> bool {
        let (Clock::Host, Some(steps), Some(own)) = (&self.clock, &self.steps, self.read_past())
        else {
            return false;
        };
        // From which end on a run stays, worked out once for each state: at
        // no time for one that waits for no step, so no run there has passed it.
        let from: Vec<DateTime<Utc>> = (0..self.nfa.states.len())
            .map(|state| {
                if steps.waits_for_a_step(state) {
                    steps.stay_from(what_comes, state, own, clocks).min(own)
                } else {
                    DateTime::<Utc>::MIN_UTC
                }
            })
            .collect();
        let Some((runs, index)) = self.runs_of(key) else {
            return false;
        };
        let mut room = Room::new(what_comes);
        for (at, run) in runs.iter().enumerate() {
            let passed = run.is_timed_out_event_time(from[run.current_state]);
            if passed && !what_comes.spares(run.seq) {
                room.offer(run, steps.is_over(run, clocks), at);
            }
        }
        // Each waits for a step.
        let filed = index
            .iter()
            .flat_map(|index| index.passed_by(|state| from[state]))
            .filter(|(_, run)| !what_comes.spares(run.seq));
        for (slot, run) in filed {
            room.offer(run, steps.is_over(run, clocks), runs.len() + slot as usize);
        }
        let left = self.take_out(key, room.leave(self.max_runs));
        self.count_what_left(&left, clocks);
        !left.is_empty()
    }

    /// Under `.latest()`, make room among the runs of the partition `key` (among
    /// all runs without one). Of those that have come as far, an event completes
    /// for the one that began last: where the most of them are, the first to have
    /// begun leave, an eighth of these ([`Room`]). A run that is alone there stays.
    /// Whether any left.
    fn make_room_among_the_first(&mut self, key: Option<&PartitionKey>) -> bool {
        let Some((runs, index)) = self.runs_of(key) else {
            return false;
        };
        let filed = index.iter().flat_map(|index| index.runs_by_slot());
        let filed = filed.map(|(slot, run)| (runs.len() + slot as usize, run));
        // How far a run has come: its step, and which operands of an `and` it has. A closure
        // that an event has ended is a step further.
        let mut come: FxHashMap<(usize, &[bool]), Room> = FxHashMap::default();
        for (at, run) in runs.iter().enumerate().chain(filed) {
            let has = run.and_state.as_ref().map_or(&[][..], |and| &and.completed);
            let as_far = come.entry((run.current_state, has));
            as_far.or_default().began(run, at);
        }
        let most = come.into_iter().map(|(far, room)| (room.len(), far, room));
        let most = most.max_by_key(|&(runs, far, _)| (runs, far));
        let Some((2.., _, room)) = most else {
            return false;
        };
        let left = self.take_out(key, room.leave(self.max_runs));
        let mut released = Vec::new();
        for run in &left {
            released_alternatives(&self.nfa, run, &mut released);
        }
        let runs = match key {
            Some(key) => self.partitioned_runs.get_mut(key).map(|of| &mut of.runs),
            None => Some(&mut self.runs),
        };
        reopen_alternatives(&self.nfa, runs.map_or(&mut [], |runs| runs), &[], &released);
        self.total_runs_evicted += left.len() as u64;
        true
    }

    /// The runs of the partition `key` (all runs without one): the listed ones, and
    /// the index that holds the others.
    fn runs_of(&self, key: Option<&PartitionKey>) -> Option<(&[Run], Option<&RunIndex>)> {
        match key {
            Some(key) => {
                let partition = self.partitioned_runs.get(key)?;
                Some((&partition.runs, partition.index.as_deref()))
            }
            None => Some((&self.runs, self.run_index.as_deref())),
        }
    }

    /// Take out the runs at `leave` among those of [`Self::runs_of`]: the listed ones
    /// by their positions, the filed ones by their slots after them.
    fn take_out(&mut self, key: Option<&PartitionKey>, mut leave: Vec<usize>) -> Vec<Run> {
        let (runs, mut index) = match key {
            Some(key) => match self.partitioned_runs.get_mut(key) {
                Some(partition) => (&mut partition.runs, partition.index.as_deref_mut()),
                None => return Vec::new(),
            },
            None => (&mut self.runs, self.run_index.as_deref_mut()),
        };
        let listed = runs.len();
        leave.sort_unstable();
        let mut leaving = Leaving::default();
        let mut left = Vec::with_capacity(leave.len());
        for &at in &leave {
            if at < listed {
                leaving.end(at);
            } else if let Some(index) = &mut index {
                let run = index.remove((at - listed) as Slot);
                if let Some(key) = key {
                    self.partition_deadlines.release(&run, key);
                }
                left.push(run);
            }
        }
        leaving.take_out(runs, None, |run| {
            match key {
                Some(key) => self.partition_deadlines.release(&run, key),
                None => self.listed_deadlines.release(&run),
            }
            left.push(run);
        });
        left
    }

    /// BP-01: Handle backpressure for non-partitioned runs
    /// Returns (was_added, optional_warning)
    fn handle_backpressure(
        &mut self,
        run: Run,
        clocks: &StepClocks<'_>,
        completed: &mut Vec<Completed>,
    ) -> (bool, Option<ProcessWarning>) {
        let held = self.runs.len() + self.listed_parked_count() + self.kept.len();
        self.look_near_the_bound(held);
        if held < self.max_runs || self.make_room(RoomFor::Start, None, clocks, completed) {
            // IDX-02: the event that started this run has already been
            // looked up, so filing it now cannot offer it that event again.
            self.file_run(run);
            return (true, None);
        }

        match &self.backpressure {
            BackpressureStrategy::Drop => {
                self.total_runs_dropped += 1;
                (
                    false,
                    Some(ProcessWarning::RunDropped {
                        reason: "Max runs exceeded (Drop strategy)".to_string(),
                    }),
                )
            }
            BackpressureStrategy::Error => {
                // In the simple process() method, we just drop with a warning
                // The process_with_result method allows checking for this
                self.total_runs_dropped += 1;
                (
                    false,
                    Some(ProcessWarning::RunDropped {
                        reason: format!(
                            "Max runs exceeded: {} / {} (Error strategy)",
                            self.runs.len() + self.listed_parked_count(),
                            self.max_runs
                        ),
                    }),
                )
            }
            BackpressureStrategy::EvictOldest => {
                // Find and evict the oldest run, listed or parked. Ties go to
                // the run created first (`seq`).
                let evicted = self.evict_min_by_key(|r| (r.started_at, r.seq));
                self.file_run(run);
                match evicted {
                    Some(age) => {
                        self.total_runs_evicted += 1;
                        (true, Some(ProcessWarning::RunEvicted { age }))
                    }
                    None => (true, None),
                }
            }
            BackpressureStrategy::EvictLeastProgress => {
                // Find and evict the run with least progress
                let evicted = self.evict_min_by_key(|r| (r.stack.len(), r.seq));
                self.file_run(run);
                match evicted {
                    Some(age) => {
                        self.total_runs_evicted += 1;
                        (true, Some(ProcessWarning::RunEvicted { age }))
                    }
                    None => (true, None),
                }
            }
            BackpressureStrategy::Sample { rate } => {
                // Simple deterministic sampling based on run count
                let should_accept =
                    (self.total_runs_created as f64 * rate) as u64 > self.total_runs_dropped;
                if should_accept {
                    // Evict oldest to make room
                    if let Some(age) = self.evict_min_by_key(|r| (r.started_at, r.seq)) {
                        self.file_run(run);
                        self.total_runs_evicted += 1;
                        (true, Some(ProcessWarning::RunEvicted { age }))
                    } else {
                        (false, None)
                    }
                } else {
                    self.total_runs_dropped += 1;
                    (
                        false,
                        Some(ProcessWarning::RunDropped {
                            reason: "Sampled out".to_string(),
                        }),
                    )
                }
            }
        }
    }

    /// BP-01: remove the run with the least `key`, listed or parked, and
    /// return its age. IDX-02: the parked runs are compared where they are,
    /// so evicting does not take the index apart.
    fn evict_min_by_key<K: Ord>(&mut self, key: impl Fn(&Run) -> K) -> Option<Duration> {
        self.evict_min_by_key_except(key, |_| false)
    }

    /// [`Self::evict_min_by_key`] among the runs `spared` does not protect,
    /// those kept past their end among them, which at the cap are awaited. An
    /// evicted member of an `or` family gives its alternative back to the run
    /// before the `or`.
    fn evict_min_by_key_except<K: Ord>(
        &mut self,
        key: impl Fn(&Run) -> K,
        spared: impl Fn(&Run) -> bool,
    ) -> Option<Duration> {
        enum At {
            Listed(usize),
            Parked(Slot),
            Kept(Slot),
        }
        let listed = self.runs.iter().enumerate();
        let listed = listed
            .filter(|(_, run)| !spared(run))
            .map(|(at, run)| (key(run), At::Listed(at)));
        let parked = self.run_index.as_ref();
        let parked = parked.and_then(|ix| ix.min_by_key_except(&key, &spared));
        let kept = self.kept.min_by_key_except(&key, &spared);
        let (_, first) = listed
            .chain(parked.map(|(key, slot)| (key, At::Parked(slot))))
            .chain(kept.map(|(key, slot)| (key, At::Kept(slot))))
            .min_by(|one, other| one.0.cmp(&other.0))?;
        let victim = match first {
            At::Listed(at) => {
                self.listed_deadlines.release(&self.runs[at]);
                self.runs.remove(at)
            }
            At::Parked(slot) => self.run_index.as_mut()?.remove(slot),
            At::Kept(slot) => self.kept.remove(slot),
        };
        if !victim.or_families.is_empty() {
            let mut released = Vec::new();
            released_alternatives(&self.nfa, &victim, &mut released);
            reopen_alternatives(&self.nfa, &mut self.runs, &[], &released);
        }
        Some(victim.started_at.elapsed())
    }

    /// BP-01: Handle backpressure for partitioned runs. A run the cap drops
    /// holds no deadline.
    fn handle_backpressure_partitioned(
        &mut self,
        partition_key: &PartitionKey,
        run: Run,
        clocks: &StepClocks<'_>,
        completed: &mut Vec<Completed>,
    ) -> (bool, Option<ProcessWarning>) {
        let held = self.partitioned_runs.get(partition_key);
        let held = held.map_or(0, Partition::len);
        self.look_near_the_bound(held);
        let key = Some(partition_key);
        if held < self.max_runs || self.make_room(RoomFor::Start, key, clocks, completed) {
            // IDX-03: the event that started this run has already been
            // looked up, so filing it now cannot offer it that event again.
            let partitions = &mut self.partitioned_runs;
            let partition = partitions.entry(partition_key.clone()).or_default();
            self.partition_deadlines.hold(&run, partition_key);
            partition.file_run(run);
            return (true, None);
        }

        let nfa = &self.nfa;
        let deadlines = &mut self.partition_deadlines;
        let partition = self
            .partitioned_runs
            .entry(partition_key.clone())
            .or_default();

        // Evict the run with the least `key`, visited or parked, and file the
        // new one in its place. Ties go to the run created first (`seq`).
        let mut evict = |partition: &mut Partition, run: Run, oldest: bool| {
            let victim = if oldest {
                partition.remove_min_by_key_except(|r| (r.started_at, r.seq), |_| false)
            } else {
                partition.remove_min_by_key_except(|r| (r.stack.len(), r.seq), |_| false)
            };
            let age = victim.map(|victim| {
                deadlines.release(&victim, partition_key);
                release_evicted(nfa, &mut partition.runs, &victim);
                victim.started_at.elapsed()
            });
            deadlines.hold(&run, partition_key);
            partition.file_run(run);
            age
        };

        // Apply same backpressure logic as non-partitioned
        match &self.backpressure {
            BackpressureStrategy::Drop => {
                self.total_runs_dropped += 1;
                (
                    false,
                    Some(ProcessWarning::RunDropped {
                        reason: "Max runs exceeded in partition (Drop strategy)".to_string(),
                    }),
                )
            }
            BackpressureStrategy::Error => {
                self.total_runs_dropped += 1;
                (
                    false,
                    Some(ProcessWarning::RunDropped {
                        reason: format!(
                            "Max runs exceeded in partition: {} / {}",
                            partition.len(),
                            self.max_runs
                        ),
                    }),
                )
            }
            BackpressureStrategy::EvictOldest | BackpressureStrategy::EvictLeastProgress => {
                let oldest = matches!(self.backpressure, BackpressureStrategy::EvictOldest);
                match evict(partition, run, oldest) {
                    Some(age) => {
                        self.total_runs_evicted += 1;
                        (true, Some(ProcessWarning::RunEvicted { age }))
                    }
                    None => (true, None),
                }
            }
            BackpressureStrategy::Sample { rate } => {
                let should_accept =
                    (self.total_runs_created as f64 * rate) as u64 > self.total_runs_dropped;
                if should_accept {
                    if partition.is_empty() {
                        // `max_runs` is 0: nothing to evict, nowhere to go.
                        (false, None)
                    } else {
                        let age = evict(partition, run, true);
                        self.total_runs_evicted += 1;
                        (true, age.map(|age| ProcessWarning::RunEvicted { age }))
                    }
                } else {
                    self.total_runs_dropped += 1;
                    (
                        false,
                        Some(ProcessWarning::RunDropped {
                            reason: "Sampled out".to_string(),
                        }),
                    )
                }
            }
        }
    }

    /// Get total run count across all partitions
    fn total_run_count(&self) -> usize {
        let held = if self.partition_by.is_some() {
            self.partitioned_runs.values().map(Partition::len).sum()
        } else {
            self.runs.len() + self.listed_parked_count()
        };
        held + self.kept.len()
    }

    // =========================================================================
    // PERF-01: SharedEvent versions of internal methods
    // These avoid redundant cloning by accepting pre-wrapped Arc<Event>
    // =========================================================================

    fn process_partition_shared(
        &mut self,
        partition_key: &PartitionKey,
        event: SharedEvent,
        clocks: &StepClocks<'_>,
    ) -> (Vec<Completed>, Offered) {
        let mut woken = Vec::new();
        let late = if self.kept.is_empty() {
            Vec::new()
        } else {
            self.wake_kept(&event, Some(partition_key), clocks)
        };
        let mut offered = Offered {
            late: clocks.late(),
            ..Offered::default()
        };
        if !self.partitioned_runs.contains_key(partition_key) {
            // No run is open for the key, nor kept for the event: it can only
            // open some.
            if late.is_empty() {
                self.parts.pass_without_runs();
                return (Vec::new(), offered);
            }
            self.partitioned_runs
                .insert(partition_key.clone(), Partition::default());
        }
        let usable = self.index_usable();
        let past = self.past_end(clocks);
        // One run per trend (`Self::open_runs`): what the runs did with the
        // event, noted only for a pattern with a trend.
        let trend = self.trends.any();
        let limits = self.kleene_limits();
        let now = Timestamp::now();
        let arrival = Arrival {
            now,
            late: clocks.late(),
            place: Ahead::place_at_hand(&self.ahead),
        };
        let mode = self.resolved_emission_mode();
        let processing_time = self.time_semantics == TimeSemantics::ProcessingTime;
        // H45: whether some run hid the event, one that could have taken
        // it in a step (`Run::hides`, `could_take`). An event placed at a
        // guessed time is taken in the order it arrives.
        let mut hidden = false;
        let ordered = !processing_time && !event.time_unreadable();

        let mut pass = OrPass::default();
        // What the runs give as they complete, in its list, and what a run at
        // an `or` did, taken out after each.
        let mut effects = Effects::default();
        let nfa = &self.nfa;
        let trends = &self.trends;
        let evaluator = self.evaluator.as_deref();
        let ahead = Ahead::after_the_event(&self.ahead);
        let deadlines = &mut self.partition_deadlines;
        let steps = self.steps.as_ref();
        let kept = &mut self.kept;
        let leaving = &mut self.leaving;
        let metrics = &self.metrics;
        let parts = &mut self.parts;
        let fingerprints = &mut self.fingerprints;
        if let Some(partition) = self.partitioned_runs.get_mut(partition_key) {
            // IDX-03: the partition's own index, under the same thresholds as
            // the non-partitioned one, counted on this partition's runs.
            let index = partition.index.as_deref();
            let by_value = (self.index_plan.as_ref()).is_none_or(|plan| plan.by_value);
            let wants = |mode: IndexMode| mode.wants(partition.runs.len(), index, by_value);
            let wanted = usable.then(|| wants(self.index_mode)).flatten();
            if wanted != index.map(RunIndex::files) {
                sync_index(
                    partition,
                    wanted,
                    &mut self.index_plan,
                    &mut self.index_unplannable,
                    nfa,
                    evaluator.is_some_and(ExprEvaluator::indexable_comparisons),
                );
            }

            // IDX-03: as for the non-partitioned index, a parked run whose
            // processing-time deadline has passed leaves at this pass.
            if processing_time {
                if let Some(index) = partition.index.as_mut() {
                    index.expire_processing_time(now, |run| {
                        deadlines.release(&run, partition_key);
                    });
                }
            }
            let left = Left::to(&event, past, kept, steps, clocks);
            // As in the pass over a list of runs: the loop below has its own.
            let before = left;
            // The parts of each condition that read the event alone, once
            // in this partition, before any run.
            if parts.waits() {
                parts.read_before_runs(
                    nfa,
                    &partition.runs,
                    partition.index.as_deref(),
                    &late,
                    before.as_ref(),
                    &event,
                    now,
                    evaluator,
                );
            }
            let parts = &*parts;
            // The parked runs this event may advance, and those past their
            // end, judged where they are after the listed runs.
            let refuses = |state| parts.waits() && refuses_after(nfa, parts, state);
            if let Some(index) = partition.index.as_mut() {
                index.candidates(&event, refuses, before.as_ref(), &mut woken);
            }
            wake_late(&late, refuses, &mut woken);
            // An absence, or a closure, that ends the pattern gives its match
            // as its `within` ends it, before the pass below drops the run (the
            // index parks no run at one).
            if processing_time {
                for run in partition.runs.iter_mut().filter(|r| r.is_timed_out()) {
                    end_on_the_wall_clock(nfa, run, limits, mode, &mut effects.completed);
                }
            }

            // The runs a `within` ends at this event.
            let mut ended = Vec::new();
            // Advance one run: whether it lives on, and moved. `deadlines` are
            // those it is counted in: `None` for a kept run, counted once it
            // is back in the partition.
            let mut advance = |run: &mut Run,
                               pass: &mut OrPass,
                               deadlines: Option<&mut PartitionDeadlines>,
                               offered: &mut Offered|
             -> Visit {
                let was = run.held();
                let advanced = offer(
                    nfa,
                    run,
                    Arc::clone(&event),
                    limits,
                    &arrival,
                    evaluator,
                    parts,
                    mode,
                    &mut effects,
                    ahead,
                    Some(partition_key),
                );
                if effects.are_to_settle() {
                    offered.consumed |= effects.took();
                    pass.take(&mut effects);
                }
                let unmoved = is_unmoved(&advanced);
                // An `and` that takes an event stamped before the run's start
                // moves the run's window, deadline included, earlier.
                if let Some(deadlines) = deadlines.filter(|_| !unmoved) {
                    deadlines.moved(was, run, partition_key);
                }
                if matches!(advanced, RunAdvanceResult::Invalidate) && !run.or_families.is_empty() {
                    pass.release(nfa, was.state, run);
                }
                // Cancelled by an event a `.not()` clause let pass.
                if run.invalidated {
                    metrics.record_run_invalidated();
                }
                if trend {
                    offered.note_trend(
                        trends, nfa, run, was.state, &advanced, &event, evaluator, parts,
                    );
                }
                let keep = Self::apply_advance(advanced, &mut offered.consumed);
                Visit::of(keep, unmoved)
            };

            // The listed runs first, then the woken runs, each in the order
            // they were created, as in `process_runs_shared`.
            debug_assert!(partition.runs.is_sorted_by_key(|r| r.seq));
            // The runs of a trend's other groups are left alone.
            fingerprints.start_pass(partition.runs.len());
            let mut next = 0;
            while let Some(i) = fingerprints.next_run(nfa, &mut partition.runs, next, &event) {
                next = i + 1;
                #[cfg(test)]
                {
                    self.visited += 1;
                }
                let run = &mut partition.runs[i];
                if run.is_timed_out() || run.invalidated {
                    leaving.end(i);
                    continue;
                }

                // WITHIN bounds the distance between the events, so an event
                // whose own timestamp is past the run's deadline cannot extend
                // it — even when the watermark still lags behind the deadline
                // because of `max_out_of_orderness`. Skip rather than drop: a
                // later-arriving, earlier-stamped event may still complete this
                // run. Culling stays with the watermark, which is the only
                // thing that can promise no such event is coming.
                if run.event_time_excludes(event.timestamp) {
                    // One run per trend, as in `process_runs_shared`.
                    if trend && trends.ends_at(nfa, run, &event, mode, evaluator) {
                        if steps.is_some_and(|steps| steps.is_of_use(run, clocks)) {
                            offered.aside.push(run.seq);
                            continue;
                        }
                        let ending = Ending {
                            nfa,
                            watermark: event.timestamp,
                            limits,
                            mode,
                        };
                        ending.end(run, &mut ended);
                        offered.ended += 1;
                        if !run.or_families.is_empty() {
                            pass.release(nfa, run.current_state, run);
                        }
                        leaving.end(i);
                    }
                    continue;
                }
                if passes_over(nfa, run, &event) {
                    if let Some(site) = trends.site(run.current_state) {
                        if ordered && run.hides(event.timestamp) {
                            offered.hidden(trends, nfa, run, &event, evaluator, parts);
                        } else {
                            offered.not_taken(trends, site, nfa, run, &event, evaluator, parts);
                        }
                    }
                    continue;
                }
                // Past its end, the event finds it as it finds the kept runs.
                if left.is_some_and(|left| left.skips(run, refuses)) {
                    continue;
                }
                // H45: hidden from a run whose latest event is later, as
                // in `process_runs_shared`.
                let visit = if ordered
                    && run.hides(event.timestamp)
                    && !Ahead::hides_no_more(&self.ahead, run)
                    && !ends_late(nfa, run, &event, evaluator, parts)
                {
                    let then = back_to_its_time(nfa, run, &event, evaluator, parts, &mut hidden);
                    let AtItsTime::Takes(after) = then else {
                        if run.absence_ends_with(nfa, &event, limits, evaluator, parts) {
                            if !run.or_families.is_empty() {
                                pass.release(nfa, run.current_state, run);
                            }
                            leaving.end(i);
                            continue;
                        }
                        if trend {
                            offered.hidden(trends, nfa, run, &event, evaluator, parts);
                        }
                        hidden = hidden
                            || matches!(then, AtItsTime::NotAsked)
                                && could_take(nfa, run, &event, evaluator, parts);
                        continue;
                    };
                    let copies = pass.forks.len();
                    let visit = advance(run, &mut pass, Some(deadlines), &mut offered);
                    after.goes_on(nfa, run, &mut pass.forks[copies..]);
                    visit
                } else {
                    advance(run, &mut pass, Some(deadlines), &mut offered)
                };
                if visit == Visit::Ended {
                    leaving.end(i);
                    continue;
                }

                // IDX-03: a run now waiting on a step the index can plan
                // moves into it, unless it just left an `or` (`left_now`):
                // it is filed once the pass has settled its families.
                if let Some(index) = partition.index.as_ref().filter(|_| !pass.left_now(run.seq)) {
                    if let Some(key) = index.key_for(run) {
                        leaving.file(i, key);
                    }
                }
            }
            leaving.take_out(&mut partition.runs, partition.index.as_deref_mut(), |run| {
                deadlines.release(&run, partition_key);
            });

            // IDX-03: the woken runs, exactly as the pass above treats a run,
            // in the order they were created, each judged where it is. One
            // that takes the event leaves there, and is filed again once they
            // are all judged; one the index cannot file goes to the end of
            // the list, put back in that order below. A kept run holds no
            // deadline of the partition.
            woken.sort_unstable();
            let mut moved = Vec::new();
            let mut apart = Apart {
                index: partition.index.as_deref_mut(),
                kept,
            };
            for &(_, at) in &woken {
                #[cfg(test)]
                {
                    self.visited += 1;
                }
                let run = apart.run_mut(at);
                if run.is_timed_out() || run.invalidated {
                    let run = apart.remove(at);
                    if matches!(at, Woken::Filed(_)) {
                        deadlines.release(&run, partition_key);
                    }
                    continue;
                }
                if run.event_time_excludes(event.timestamp) || passes_over(nfa, run, &event) {
                    continue;
                }
                // A run not woken may keep its `and_after_ns` (snapshot); it is asked here before use.
                if ordered && run.hides(event.timestamp) && !Ahead::hides_no_more(&self.ahead, run)
                {
                    hidden = hidden || could_take(nfa, run, &event, evaluator, parts);
                    continue;
                }
                let counted = matches!(at, Woken::Filed(_)).then_some(&mut *deadlines);
                let visit = advance(run, &mut pass, counted, &mut offered);
                if visit == Visit::Unmoved {
                    continue;
                }
                let run = apart.remove(at);
                match (visit, at) {
                    (Visit::Moved, Woken::Kept(_)) => deadlines.hold(&run, partition_key),
                    (Visit::Ended, Woken::Filed(_)) => deadlines.release(&run, partition_key),
                    _ => {}
                }
                if visit == Visit::Moved {
                    moved.push(run);
                }
            }
            let listed = partition.runs.len();
            for run in moved {
                partition.file_run(run);
            }
            if partition.runs.len() > listed {
                back_in_creation_order(&mut partition.runs);
            }
            effects.completed.extend(ended);

            // Runs of an `or` family stay visited (the index does not park
            // them), so ending a family's other members is a sweep of the
            // visited runs.
            pass.reopen(&self.nfa, &mut partition.runs);
            if !pass.left.is_empty() {
                let left = pass.left_seqs();
                let winners = pass.winners();
                kept.end_families(&self.nfa, &winners);
                let completed = &mut effects.completed;
                pass.settle(&self.nfa, &mut partition.runs, &winners, completed);
                partition.runs.retain(|r| {
                    if r.invalidated {
                        deadlines.release(r, partition_key);
                    }
                    !r.invalidated
                });
                // IDX-03: the runs that left an `or` and won are filed now,
                // as any other run that waits on a step the index plans.
                if let Some(index) = partition.index.as_deref_mut() {
                    file_settled(&mut partition.runs, index, &left, leaving, |_| {});
                }
            }
            // A partition whose runs are all gone leaves the map now: the
            // watermark sweep only visits the partitions with a deadline due.
            if partition.is_empty() && pass.forks.is_empty() {
                self.partitioned_runs.remove(partition_key);
            }
        }
        self.parts.end_pass();
        if !pass.forks.is_empty() {
            let (copies, given) = (std::mem::take(&mut pass.forks), &mut effects.completed);
            self.admit_copies(copies, Some(partition_key), &woken, clocks, given);
            if let Some(partition) = self.partitioned_runs.get_mut(partition_key) {
                back_in_creation_order(&mut partition.runs);
            }
        }
        self.check_deadlines();

        // Emit in run creation order, as `process_runs_shared` does.
        let mut completed = effects.completed;
        in_creation_order(&mut completed);
        if hidden || effects.hidden {
            self.total_steps_out_of_order += 1;
        }

        (completed, offered)
    }

    /// File the copies that runs made of themselves for the event at hand, in their order
    /// ([`in_parent_order`]). One that goes into an alternative of an `or`, or that waits for
    /// the events of a closure that this one did not fit, finds its place as a start does
    /// ([`Self::finds_a_place`]). Where there is none, the run commits to the alternative
    /// itself: the copy takes its place, and the alternatives that the run still held open are
    /// lost, counted as a dropped run. A copy that waits is lost itself, and counted so: the
    /// run has taken the event.
    ///
    /// One for a step after `each` takes a free place under the run cap, or that of a run
    /// that nothing can complete any more ([`Self::has_place`]). Else it takes the place of
    /// the run it was made from, which leaves ([`Self::take_the_places`]): with no room left
    /// the run itself takes the event, as it does without the word, so such a copy never
    /// costs a match that another run would give. Once one has found no place, no later one
    /// does, and none looks again before a run leaves for another reason.
    ///
    /// Where no run could leave for a start, none can for a later copy of the same event, before
    /// one takes a place that could itself leave ([`Self::can_leave`]): the open runs are not
    /// looked over again for it. The copies that take the place of their run take it together,
    /// before the next look.
    ///
    /// Where runs leave for others, under `.latest()` and the evicting strategies, each of
    /// these looks for itself ([`RoomFor::Evicting`]), and an evicting strategy evicts a run
    /// outside its own family before it takes the place of its run. The matches of the waits
    /// that make room so go to `completed`, numbered after those that the event gives.
    ///
    /// `woken`: where the event found the runs that it visited after the list.
    fn admit_copies(
        &mut self,
        forks: Vec<Fork>,
        key: Option<&PartitionKey>,
        woken: &[(u64, Woken)],
        clocks: &StepClocks<'_>,
        completed: &mut Vec<Completed>,
    ) {
        let numbers = self.nfa.numbers_a_run(self.max_kleene_events);
        let mut copies = in_parent_order(forks, numbers);
        // Cancelled as it was copied (`Run::let_pass`).
        copies.retain(|copy| !copy.run.invalidated);
        let evicting = self.evicts();
        // Where runs leave for others, each copy looks for itself.
        let each_looks = self.latest || evicting;
        let one_by_one = each_looks && copies.iter().any(|copy| copy.each);
        let mut taken = FxHashSet::default();
        let held = self.runs_of(key).map_or(0, |(runs, index)| {
            debug_assert!(
                runs.iter().all(|run| !run.invalidated),
                "a cancelled run leaves with its event"
            );
            runs.len() + index.map_or(0, RunIndex::len) + self.kept.len()
        });
        if one_by_one && held + copies.len() > self.max_runs {
            taken.extend(copies.iter().flat_map(|copy| [copy.of, copy.run.seq]));
        }
        let what_comes = if one_by_one {
            RoomFor::Evicting(&taken)
        } else {
            RoomFor::Copy
        };
        // Whether a look over the runs would find none to leave: the last one, for a start,
        // found none, and no copy that has a place since can leave.
        let mut in_vain = false;
        // By whether the copy is past its end, where these are counted apart.
        let mut full = [false; 2];
        // The copies that have found no place, each to take that of its run. The first `placed`
        // have it already for a look over the runs, which they are to take before it.
        let mut without = Vec::new();
        let mut placed = 0;
        for copy in copies {
            if !copy.each {
                full = [false; 2];
                if !in_vain {
                    // It looks over the runs as the copies before it leave them.
                    self.take_the_places(std::mem::take(&mut without), key, woken);
                    if self.finds_a_place(&copy, key, clocks, completed) {
                        self.file_copy(copy.run, key);
                        self.total_runs_created += 1;
                        placed = 0;
                        continue;
                    }
                    in_vain = !each_looks;
                }
                if copy.waits {
                    self.total_runs_dropped += 1;
                } else {
                    in_vain = in_vain && !self.can_leave(&copy.run, key, clocks);
                    without.push(copy);
                }
                placed = without.len();
                continue;
            }
            let past = usize::from(key.is_some() && self.is_past_its_end(&copy.run));
            let given = completed.len();
            let mut place = if full[past] || past == 0 && in_vain {
                false
            } else {
                self.take_the_places(without.drain(..placed).collect(), key, woken);
                placed = 0;
                in_vain = false;
                self.has_place(what_comes, past == 1, key, clocks, completed)
            };
            for wait in &mut completed[given..] {
                wait.comes_with(copy.run.seq);
            }
            if !place && evicting {
                place = self.evict_for(&copy, key);
            }
            if place {
                self.file_copy(copy.run, key);
                self.total_runs_created += 1;
                continue;
            }
            in_vain = in_vain && !self.can_leave(&copy.run, key, clocks);
            without.push(copy);
            if one_by_one {
                self.take_the_places(std::mem::take(&mut without), key, woken);
            } else {
                full[past] = true;
            }
        }
        self.take_the_places(without, key, woken);
    }

    /// Whether there is a place for `copy`, which a run forked into an `or` alternative, or
    /// which waits for the events of its closure that the event did not fit: free under the
    /// run cap, or that of a run that leaves for it ([`Self::make_room`]), or that an evicting
    /// strategy evicts outside its own family. The matches of the waits that make room for
    /// the copy go to `completed`, numbered after those that the event gives.
    fn finds_a_place(
        &mut self,
        copy: &Fork,
        key: Option<&PartitionKey>,
        clocks: &StepClocks<'_>,
        completed: &mut Vec<Completed>,
    ) -> bool {
        let held = self.held_with(key);
        self.look_near_the_bound(held);
        if held < self.max_runs {
            return true;
        }
        self.count_a_look_for_room();
        let given = completed.len();
        let room = self.make_room(RoomFor::Start, key, clocks, completed);
        if completed.len() > given {
            let after = if copy.waits {
                Run::next_seq()
            } else {
                copy.run.seq
            };
            for wait in &mut completed[given..] {
                wait.comes_with(after);
            }
        }
        room || (self.evicts() && self.evict_for(copy, key))
    }

    /// Whether `run`, which takes a place at the bound in the partition `key` (in the pattern
    /// without one), can leave it for the next that comes with the same event: whether
    /// [`Self::make_room`] finds it. That is a wait for time that is late and past its
    /// deadline, or one for a step that the pattern has read past and that is not awaited.
    /// With a key, one that the clock has passed goes under another cap, awaited or not
    /// ([`Self::keep_the_passed`]).
    fn can_leave(&self, run: &Run, key: Option<&PartitionKey>, clocks: &StepClocks<'_>) -> bool {
        let passed = |at: DateTime<Utc>| run.is_timed_out_event_time(at);
        let by_the_clock = self.watermark.is_some_and(passed);
        let steps = self.steps.as_ref();
        let Some(steps) = steps.filter(|steps| steps.waits_for_a_step(run.current_state)) else {
            return by_the_clock && !run.late.is_zero();
        };
        let kept = self.leaves_the_passed(clocks).is_some() || self.behind_from.is_some();
        if by_the_clock && kept && key.is_some() {
            return true;
        }
        let read = self.read_past();
        let awaited_from = |read| steps.awaited_from(run.current_state, read, clocks);
        (by_the_clock || read.is_some_and(passed))
            && read.is_none_or(|read| passed(awaited_from(read)))
    }

    /// Whether a run is evicted for another that finds no room.
    const fn evicts(&self) -> bool {
        matches!(
            self.backpressure,
            BackpressureStrategy::EvictOldest | BackpressureStrategy::EvictLeastProgress
        )
    }

    /// How many runs are under the cap that the partition `key` has, or the pattern
    /// without one, whose runs kept past their end are under it too.
    fn held_with(&self, key: Option<&PartitionKey>) -> usize {
        match key {
            Some(key) => self.partitioned_runs.get(key).map_or(0, Partition::len),
            None => self.runs.len() + self.listed_parked_count() + self.kept.len(),
        }
    }

    /// Whether the clock of the pattern has passed the end of `run`, which waits for a step.
    fn is_past_its_end(&self, run: &Run) -> bool {
        let clock = self.steps.as_ref().zip(self.watermark);
        clock.is_some_and(|(steps, own)| is_passed(run, steps, own))
    }

    /// Whether there is a place for the copy `what_comes` under the run cap, free or made
    /// ([`Self::make_room`]). Under `partition by`, the runs `past` their end have one cap
    /// over all the keys ([`Self::sweep`]), and room is made for one among those.
    fn has_place(
        &mut self,
        what_comes: RoomFor<'_>,
        past: bool,
        key: Option<&PartitionKey>,
        clocks: &StepClocks<'_>,
        completed: &mut Vec<Completed>,
    ) -> bool {
        let Some(own) = self.watermark.filter(|_| past) else {
            let held = self.held_with(key);
            self.look_near_the_bound(held);
            if held < self.max_runs {
                return true;
            }
            self.count_a_look_for_room();
            return self.make_room(what_comes, key, clocks, completed);
        };
        let places = self.max_runs.saturating_sub(self.kept.len());
        if places > 0 && !self.partition_deadlines.more_passed_than(places - 1, own) {
            return true;
        }
        self.count_a_look_for_room();
        // Those of all the keys are kept then, but for those that are over.
        self.keep_the_passed(None, Some(clocks), false);
        self.look_near_the_bound(self.kept.len());
        if self.kept.len() >= self.max_runs {
            self.make_room_among_the_kept(what_comes, clocks);
        }
        self.kept.len() < self.max_runs
    }

    /// For the tests: the open runs are looked over, for a copy that finds no free place.
    #[inline]
    fn count_a_look_for_room(&mut self) {
        #[cfg(test)]
        {
            self.looks_for_room += 1;
        }
    }

    /// Under an evicting strategy, evict a run for `copy`, outside its own family. Whether
    /// there was one.
    fn evict_for(&mut self, copy: &Fork, key: Option<&PartitionKey>) -> bool {
        let families: Vec<u64> = copy.run.or_families.iter().map(|m| m.family).collect();
        let kin = |r: &Run| {
            r.seq == copy.of || r.or_families.iter().any(|m| families.contains(&m.family))
        };
        let oldest = matches!(self.backpressure, BackpressureStrategy::EvictOldest);
        let evicted = match key {
            None if oldest => self.evict_min_by_key_except(|r| (r.started_at, r.seq), kin),
            None => self.evict_min_by_key_except(|r| (r.stack.len(), r.seq), kin),
            Some(key) => {
                let nfa = &self.nfa;
                let deadlines = &mut self.partition_deadlines;
                self.partitioned_runs.get_mut(key).and_then(|partition| {
                    let victim = if oldest {
                        partition.remove_min_by_key_except(|r| (r.started_at, r.seq), kin)
                    } else {
                        partition.remove_min_by_key_except(|r| (r.stack.len(), r.seq), kin)
                    }?;
                    deadlines.release(&victim, key);
                    release_evicted(nfa, &mut partition.runs, &victim);
                    Some(victim.started_at.elapsed())
                })
            }
        };
        self.total_runs_evicted += u64::from(evicted.is_some());
        evicted.is_some()
    }

    /// The `copies` that have found no place, those of a run one after the other: the first of
    /// each run takes that of the run, which so goes on with the event itself. One for a step
    /// after `each` takes it wherever the run waits, and the later events of the step are lost.
    /// One that went into an alternative of an `or` takes it in the list, where such a run
    /// stays, and the other alternatives are lost. Each counts as a dropped run, and so does
    /// each other copy.
    fn take_the_places(
        &mut self,
        mut copies: Vec<Fork>,
        key: Option<&PartitionKey>,
        woken: &[(u64, Woken)],
    ) {
        if copies.is_empty() {
            return;
        }
        self.total_runs_dropped += copies.len() as u64;
        // Of those that take it in the list, the first copy of the run alone can.
        copies.dedup_by(|copy, before| !copy.each && copy.of == before.of);
        let (copies, into_or): (Vec<Fork>, Vec<Fork>) =
            copies.into_iter().partition(|copy| copy.each);
        self.commit_to(into_or, key);
        if copies.is_empty() {
            return;
        }
        let of: FxHashSet<u64> = copies.iter().map(|copy| copy.of).collect();
        let gone = self.take_numbered(&of, key, woken);
        let gone = gone.iter().filter(|run| !run.invalidated);
        let mut free: FxHashSet<u64> = gone.map(|run| run.seq).collect();
        for copy in copies {
            if free.remove(&copy.of) {
                self.file_copy(copy.run, key);
            }
        }
    }

    /// The runs that `copies` were made from, one each, commit to the alternatives of an `or`
    /// that these went into: a copy takes the place of its run where the list still has it. One
    /// walk of the list puts them all in.
    fn commit_to(&mut self, mut copies: Vec<Fork>, key: Option<&PartitionKey>) {
        if copies.is_empty() {
            return;
        }
        let runs = match key {
            Some(key) => &mut self.partitioned_runs.entry(key.clone()).or_default().runs,
            None => &mut self.runs,
        };
        let copy_of = copies.iter().enumerate().map(|(at, copy)| (copy.of, at));
        let copy_of: FxHashMap<u64, usize> = copy_of.collect();
        let mut moved = false;
        for run in runs.iter_mut().filter(|run| !run.invalidated) {
            let Some(&at) = copy_of.get(&run.seq) else {
                continue;
            };
            let was = run.held();
            std::mem::swap(run, &mut copies[at].run);
            match key {
                Some(key) => self.partition_deadlines.moved(was, run, key),
                None => self.listed_deadlines.moved(was, run),
            }
            moved = true;
        }
        if moved {
            back_in_creation_order(runs);
        }
    }

    /// Take the runs numbered `seqs`, which the event visited, out of where they wait: in the
    /// list, or where it found them after the list (`woken`). One that has moved since, to
    /// make room or as it left an `or`, is looked for among all.
    fn take_numbered(
        &mut self,
        seqs: &FxHashSet<u64>,
        key: Option<&PartitionKey>,
        woken: &[(u64, Woken)],
    ) -> Vec<Run> {
        let mut places = Vec::new();
        let mut kept = Vec::new();
        if let Some((runs, index)) = self.runs_of(key) {
            let listed = runs.iter().enumerate();
            let listed = listed.filter(|(_, run)| seqs.contains(&run.seq));
            places.extend(listed.map(|(at, _)| at));
            for &(seq, at) in woken.iter().filter(|(seq, _)| seqs.contains(seq)) {
                match at {
                    Woken::Filed(slot) if index.is_some_and(|index| index.is_at(slot, seq)) => {
                        places.push(runs.len() + slot as usize);
                    }
                    Woken::Kept(slot) if self.kept.is_at(slot, seq) => kept.push(slot),
                    _ => {}
                }
            }
        }
        let mut gone = self.take_out(key, places);
        gone.extend(kept.into_iter().map(|slot| self.kept.remove(slot)));
        if gone.len() < seqs.len() {
            let filed = self.runs_of(key).and_then(|(runs, index)| {
                let filed = index?.runs_by_slot();
                let filed = filed.filter(|(_, run)| seqs.contains(&run.seq));
                Some(filed.map(|(slot, _)| runs.len() + slot as usize).collect())
            });
            gone.extend(self.take_out(key, filed.unwrap_or_default()));
            gone.extend(self.kept.take_numbered(seqs));
        }
        gone
    }

    /// File `copy`, as the end of a pass files a run that moved: in the index when it waits
    /// on a step that this one plans, which no member of an `or` family does, nor a run
    /// that holds a closure.
    fn file_copy(&mut self, copy: Run, partition_key: Option<&PartitionKey>) {
        match partition_key {
            Some(key) => {
                self.partition_deadlines.hold(&copy, key);
                let partition = self.partitioned_runs.entry(key.clone()).or_default();
                partition.file_run(copy);
            }
            None => self.file_run(copy),
        }
    }

    fn process_runs_shared(
        &mut self,
        event: SharedEvent,
        clocks: &StepClocks<'_>,
    ) -> (Vec<Completed>, Offered) {
        self.sync_run_index();
        // IDX-02: under processing time a listed run whose deadline has
        // passed leaves when this pass reaches it. A parked run must leave at
        // the same point, not when `cleanup_timeouts` next runs (it is
        // throttled), or it would still count towards capacity and the active
        // runs. After `sync_run_index`, which may have just filed runs.
        if self.time_semantics == TimeSemantics::ProcessingTime {
            if let Some(index) = self.run_index.as_mut() {
                index.expire_processing_time(Timestamp::now(), drop);
            }
        }
        let mut offered = Offered {
            late: clocks.late(),
            ..Offered::default()
        };
        // No run is listed, parked or kept: the event can only open some.
        if self.runs.is_empty() && self.kept.is_empty() && self.listed_parked_count() == 0 {
            self.parts.pass_without_runs();
            return (Vec::new(), offered);
        }
        let past = self.past_end(clocks);
        // One run per trend (`Self::open_runs`): what the runs did with the
        // event, noted only for a pattern with a trend.
        let trend = self.trends.any();
        let limits = self.kleene_limits();
        let now = Timestamp::now();
        let arrival = Arrival {
            now,
            late: clocks.late(),
            place: Ahead::place_at_hand(&self.ahead),
        };
        let mode = self.resolved_emission_mode();
        // H45: whether some run hid the event, one that could have taken
        // it in a step (`Run::hides`, `could_take`). An event placed at a
        // guessed time is taken in the order it arrives.
        let event_time =
            self.time_semantics == TimeSemantics::EventTime && !event.time_unreadable();
        let mut hidden = false;
        let late = if self.kept.is_empty() {
            Vec::new()
        } else {
            self.wake_kept(&event, None, clocks)
        };
        let left = Left::to(&event, past, &self.kept, self.steps.as_ref(), clocks);
        // What comes before the loop reads a copy: nothing points to the
        // loop's own, which it need not load again for each run.
        let before = left;

        // The parts of each condition that read the event alone, once,
        // before any run.
        if self.parts.waits() {
            self.parts.read_before_runs(
                &self.nfa,
                &self.runs,
                self.run_index.as_deref(),
                &late,
                before.as_ref(),
                &event,
                now,
                self.evaluator.as_deref(),
            );
        }
        // IDX-02: the parked runs this event may advance, and those past
        // their end, judged where they are after the listed runs.
        let (nfa, parts) = (&self.nfa, &self.parts);
        let refuses = |state| parts.waits() && refuses_after(nfa, parts, state);
        let mut woken = Vec::new();
        if let Some(index) = self.run_index.as_mut() {
            index.candidates(&event, refuses, before.as_ref(), &mut woken);
        }
        wake_late(&late, refuses, &mut woken);
        let ahead = Ahead::after_the_event(&self.ahead);
        let mut pass = OrPass::default();
        // What the runs give as they complete, in its list, and what a run at
        // an `or` did, taken out after each.
        let mut effects = Effects::default();

        // The listed runs first, then the woken runs, each in the order they
        // were created (`seq`): the list is kept in that order, and a run that
        // leaves it here (ended, or filed in the index) is taken out once
        // every listed run has been visited.
        debug_assert!(self.runs.is_sorted_by_key(|r| r.seq));
        // The runs of a trend's other groups are left alone.
        self.fingerprints.start_pass(self.runs.len());
        let leaving = &mut self.leaving;
        let mut next = 0;
        while let Some(i) = self
            .fingerprints
            .next_run(&self.nfa, &mut self.runs, next, &event)
        {
            next = i + 1;
            #[cfg(test)]
            {
                self.visited += 1;
            }
            let run = &mut self.runs[i];
            if run.is_timed_out() || run.invalidated {
                // An absence, or a closure, that ends the pattern gives its
                // match as its `within` ends it (the index parks no run at one).
                if run.is_timed_out() {
                    let given = &mut effects.completed;
                    end_on_the_wall_clock(&self.nfa, run, limits, mode, given);
                }
                leaving.end(i);
                continue;
            }

            // WITHIN bounds the distance between the events, so an event
            // whose own timestamp is past the run's deadline cannot extend
            // it — even when the watermark still lags behind the deadline
            // because of `max_out_of_orderness`. Skip rather than drop: a
            // later-arriving, earlier-stamped event may still complete this
            // run. Culling stays with the watermark, which is the only
            // thing that can promise no such event is coming. One run per
            // trend: a run at a trend, or waiting for it, ends at such an
            // event of its group, as the clock would end it, or is kept for
            // the step it waits for (`keep_aside`).
            if run.event_time_excludes(event.timestamp) {
                if trend
                    && self
                        .trends
                        .ends_at(&self.nfa, run, &event, mode, self.evaluator.as_deref())
                {
                    let steps = self.steps.as_ref();
                    if steps.is_some_and(|steps| steps.is_of_use(run, clocks)) {
                        offered.aside.push(run.seq);
                        continue;
                    }
                    let ending = Ending {
                        nfa: &self.nfa,
                        watermark: event.timestamp,
                        limits,
                        mode,
                    };
                    ending.end(run, &mut effects.completed);
                    offered.ended += 1;
                    if !run.or_families.is_empty() {
                        pass.release(&self.nfa, run.current_state, run);
                    }
                    leaving.end(i);
                }
                continue;
            }
            if passes_over(&self.nfa, run, &event) {
                if let Some(site) = self.trends.site(run.current_state) {
                    if event_time && run.hides(event.timestamp) {
                        offered.hidden(
                            &self.trends,
                            &self.nfa,
                            run,
                            &event,
                            self.evaluator.as_deref(),
                            &self.parts,
                        );
                    } else {
                        offered.not_taken(
                            &self.trends,
                            site,
                            &self.nfa,
                            run,
                            &event,
                            self.evaluator.as_deref(),
                            &self.parts,
                        );
                    }
                }
                continue;
            }
            // Past its end, the event finds it as it finds the kept runs.
            if left.is_some_and(|left| left.skips(run, refuses)) {
                continue;
            }
            // H45: stamped before the run's latest event, the event is not
            // after it in time. Hidden from the run, it neither extends nor
            // breaks it, nor cancels it unless an absence the run watches
            // since before its time forbids it; it opens no run in the
            // group of a run at a trend, and may open one elsewhere. One that
            // ends the closure of the run does so at its time (`ends_late`),
            // and so does one that a step after it takes (`back_to_its_time`).
            let seq = run.seq;
            let was = run.held();
            let advanced = if event_time
                && run.hides(event.timestamp)
                && !Ahead::hides_no_more(&self.ahead, run)
                && !ends_late(
                    &self.nfa,
                    run,
                    &event,
                    self.evaluator.as_deref(),
                    &self.parts,
                ) {
                let then = back_to_its_time(
                    &self.nfa,
                    run,
                    &event,
                    self.evaluator.as_deref(),
                    &self.parts,
                    &mut hidden,
                );
                let AtItsTime::Takes(after) = then else {
                    if run.absence_ends_with(
                        &self.nfa,
                        &event,
                        limits,
                        self.evaluator.as_deref(),
                        &self.parts,
                    ) {
                        if !run.or_families.is_empty() {
                            pass.release(&self.nfa, run.current_state, run);
                        }
                        leaving.end(i);
                        continue;
                    }
                    if trend {
                        offered.hidden(
                            &self.trends,
                            &self.nfa,
                            run,
                            &event,
                            self.evaluator.as_deref(),
                            &self.parts,
                        );
                    }
                    hidden = hidden
                        || matches!(then, AtItsTime::NotAsked)
                            && could_take(
                                &self.nfa,
                                run,
                                &event,
                                self.evaluator.as_deref(),
                                &self.parts,
                            );
                    continue;
                };
                // A pattern with a closure holds nothing ahead.
                let advanced = advance_run_shared(
                    &self.nfa,
                    run,
                    Arc::clone(&event),
                    limits,
                    &arrival,
                    self.evaluator.as_deref(),
                    &self.parts,
                    mode,
                    &mut effects,
                );
                after.goes_on(&self.nfa, run, &mut effects.forks);
                advanced
            } else {
                offer(
                    &self.nfa,
                    run,
                    Arc::clone(&event),
                    limits,
                    &arrival,
                    self.evaluator.as_deref(),
                    &self.parts,
                    mode,
                    &mut effects,
                    ahead,
                    None,
                )
            };
            if effects.are_to_settle() {
                offered.consumed |= effects.took();
                pass.take(&mut effects);
            }
            if matches!(advanced, RunAdvanceResult::Invalidate) && !run.or_families.is_empty() {
                pass.release(&self.nfa, was.state, run);
            }
            // Cancelled by an event a `.not()` clause let pass.
            if run.invalidated {
                self.metrics.record_run_invalidated();
            }
            if trend {
                offered.note_trend(
                    &self.trends,
                    &self.nfa,
                    run,
                    was.state,
                    &advanced,
                    &event,
                    self.evaluator.as_deref(),
                    &self.parts,
                );
            }
            // An `and` that takes an event stamped before the run's start
            // moves the run's window, deadline included, earlier.
            if !is_unmoved(&advanced) {
                self.listed_deadlines.moved(was, run);
            }
            let keep = Self::apply_advance(advanced, &mut offered.consumed);
            if !keep {
                leaving.end(i);
                continue;
            }

            // IDX-02: a run now waiting on a step the index can plan moves
            // into it, unless it just left an `or` (`OrPass::left_now`): it
            // is filed once the pass has settled its families.
            if let Some(index) = self.run_index.as_ref().filter(|_| !pass.left_now(seq)) {
                if let Some(key) = index.key_for(run) {
                    self.listed_deadlines.release(run);
                    leaving.file(i, key);
                }
            }
        }
        leaving.take_out(&mut self.runs, self.run_index.as_deref_mut(), |run| {
            self.listed_deadlines.release(&run);
        });

        // IDX-02: the woken runs, exactly as the pass above treats a run, in
        // the order they were created, each judged where it is. One that
        // takes the event leaves there, and is filed again once they are all
        // judged; one the index cannot file goes to the end of the list,
        // which is put back in that order below.
        woken.sort_unstable();
        let mut moved = Vec::new();
        let mut apart = Apart {
            index: self.run_index.as_deref_mut(),
            kept: &mut self.kept,
        };
        for &(_, at) in &woken {
            #[cfg(test)]
            {
                self.visited += 1;
            }
            let run = apart.run_mut(at);
            if run.is_timed_out() || run.invalidated {
                drop(apart.remove(at));
                continue;
            }
            if run.event_time_excludes(event.timestamp) || passes_over(&self.nfa, run, &event) {
                continue;
            }
            // A run not woken may keep its `and_after_ns` (snapshot); it is asked here before use.
            if event_time && run.hides(event.timestamp) && !Ahead::hides_no_more(&self.ahead, run) {
                hidden = hidden
                    || could_take(
                        &self.nfa,
                        run,
                        &event,
                        self.evaluator.as_deref(),
                        &self.parts,
                    );
                continue;
            }
            let before = run.current_state;
            let advanced = offer(
                &self.nfa,
                run,
                Arc::clone(&event),
                limits,
                &arrival,
                self.evaluator.as_deref(),
                &self.parts,
                mode,
                &mut effects,
                ahead,
                None,
            );
            if effects.are_to_settle() {
                offered.consumed |= effects.took();
                pass.take(&mut effects);
            }
            if run.invalidated {
                self.metrics.record_run_invalidated();
            }
            if trend {
                offered.note_trend(
                    &self.trends,
                    &self.nfa,
                    run,
                    before,
                    &advanced,
                    &event,
                    self.evaluator.as_deref(),
                    &self.parts,
                );
            }
            let unmoved = is_unmoved(&advanced);
            let keep = Self::apply_advance(advanced, &mut offered.consumed);
            match Visit::of(keep, unmoved) {
                Visit::Unmoved => {}
                Visit::Moved => moved.push(apart.remove(at)),
                Visit::Ended => drop(apart.remove(at)),
            }
        }
        let listed = self.runs.len();
        for run in moved {
            self.file_run(run);
        }
        if self.runs.len() > listed {
            back_in_creation_order(&mut self.runs);
        }
        // Runs of an `or` family stay listed (the index does not park them),
        // so ending a family's other members is a sweep of the list.
        if !self.nfa.or_groups.is_empty() {
            pass.reopen(&self.nfa, &mut self.runs);
            if !pass.left.is_empty() {
                let left = pass.left_seqs();
                let winners = pass.winners();
                self.kept.end_families(&self.nfa, &winners);
                let completed = &mut effects.completed;
                pass.settle(&self.nfa, &mut self.runs, &winners, completed);
                for run in self.runs.extract_if(.., |r| r.invalidated) {
                    self.listed_deadlines.release(&run);
                }
                // IDX-02: the runs that left an `or` and won are filed now,
                // as any other run that waits on a step the index plans.
                if let Some(index) = self.run_index.as_mut() {
                    let filed = |run: &Run| self.listed_deadlines.release(run);
                    file_settled(&mut self.runs, index, &left, &mut self.leaving, filed);
                }
            }
        }
        if !pass.forks.is_empty() {
            let (copies, given) = (std::mem::take(&mut pass.forks), &mut effects.completed);
            self.admit_copies(copies, None, &woken, clocks, given);
            back_in_creation_order(&mut self.runs);
        }
        self.parts.end_pass();
        self.check_deadlines();

        // Emit in run creation order. The listed runs and the woken runs are
        // each visited in that order, one after the other; the copies an
        // `or` forks are numbered by parent (`in_parent_order`). A run's own
        // matches keep their order (stable sort).
        let mut completed = effects.completed;
        in_creation_order(&mut completed);
        if hidden || effects.hidden {
            self.total_steps_out_of_order += 1;
        }

        (completed, offered)
    }

    /// Whether a run that `advanced` lives on; `consumed` when it took the
    /// event.
    const fn apply_advance(advanced: RunAdvanceResult, consumed: &mut bool) -> bool {
        match advanced {
            // `.each()` gives a match of a run that goes on, and a step after `each`
            // takes the event on a copy.
            RunAdvanceResult::Continue
            | RunAdvanceResult::CompleteAndContinue
            | RunAdvanceResult::Stays => {
                *consumed = true;
                true
            }
            // `.each()` gave the matches of a run that is drained as it grew.
            RunAdvanceResult::Complete | RunAdvanceResult::Drained => {
                *consumed = true;
                false
            }
            // The event that ends the closure is not in the run.
            RunAdvanceResult::Broken | RunAdvanceResult::Invalidate => false,
            // An event that waits in an `and` is not taken.
            RunAdvanceResult::Held | RunAdvanceResult::NoMatch => true,
        }
    }

    /// Create a run parked on `state_id`, under the engine's time semantics and
    /// carrying that state's WITHIN deadline (if any).
    ///
    /// Every run-creation path routes through here, so a WITHIN bound holds
    /// too for a pattern that starts through an epsilon transition or an AND
    /// branch.
    fn new_run_at(&self, state_id: usize, event: &SharedEvent) -> Run {
        let mut run = Run::new(state_id);
        let numbers = self.nfa.numbers_a_run(self.max_kleene_events);
        if numbers > 1 {
            run.seq = Run::next_seqs(numbers);
        }
        run.starts(
            self.time_semantics,
            event.timestamp,
            self.within_at(state_id),
        );
        run
    }

    /// The `within` that ends a run the pattern's start opens at
    /// `state_id`, if the part of the pattern it opens has one: what
    /// [`Self::new_run_at`] dates a run by, and a restore a run it brings
    /// back ([`Self::date_restored_runs`]).
    #[inline]
    fn within_at(&self, state_id: usize) -> Option<Duration> {
        self.nfa.states[state_id].timeout
    }

    /// Start a run for `event` unless, under `.stnm()`, a run already took it:
    /// four failed logins and a success then make one alert, not one per
    /// failure.
    fn try_start_run_after(
        &self,
        event: SharedEvent,
        consumed: bool,
        rest: &mut Vec<Run>,
    ) -> Option<Run> {
        if !self.opens_after(consumed) {
            return None;
        }
        self.try_start_run_shared(event, rest)
    }

    /// Whether an event opens a run when a run has taken it (`consumed`):
    /// not under `.stnm()`.
    fn opens_after(&self, consumed: bool) -> bool {
        !(consumed && self.strategy == SelectionStrategy::SkipTillNextMatch)
    }

    /// Start a run for `event`, entering a negated step straight away if the
    /// pattern's next item is one. Several runs when the pattern starts with
    /// an `or` whose alternatives the event starts (`(B -> C) or (B -> D)`),
    /// one family (see [`crate::nfa::OrGroup`]).
    ///
    /// The entry is here rather than at each of the `return` points inside,
    /// so a new one cannot be added that forgets it.
    fn try_start_run_shared(&self, event: SharedEvent, rest: &mut Vec<Run>) -> Option<Run> {
        let mut first = self.try_start_run_inner(event, rest);
        for run in first.iter_mut().chain(rest.iter_mut()) {
            // "A, and then NOT B" must begin waiting for B's absence the
            // moment A matches. Waiting for the next event to notice would
            // mean the absence is only observable when something else
            // arrives, which is precisely what an absence does not guarantee.
            super::advance::enter_negation_if_next(&self.nfa, run);
        }
        first
    }

    /// A run opened by `event` in the AND state `and_id`, if a branch takes it.
    ///
    /// Where the pattern holds what it reads ahead of a source that lags, the run
    /// takes nothing stamped before that event: what does opens a run of its own,
    /// which reads on ([`ReadingOn`]).
    fn start_in_and(&self, and_id: usize, event: &SharedEvent) -> Option<Run> {
        let mut run = self.new_run_at(and_id, event);
        let step = Step {
            nfa: &self.nfa,
            event,
            limits: self.kleene_limits(),
            arrival: &Arrival {
                place: Ahead::place_at_hand(&self.ahead),
                ..Arrival::in_time()
            },
            evaluator: self.evaluator.as_deref(),
            parts: &self.parts,
            mode: self.resolved_emission_mode(),
            strict: self.nfa.states[and_id].strict,
        };
        match offer_to_and(&step, &mut run, and_id, None) {
            AndOffer::Held | AndOffer::Taken | AndOffer::Completed => {}
            AndOffer::NotTaken | AndOffer::Refuted => return None,
        }
        if self.ahead.is_some() && !event.time_unreadable() {
            if let Some(and) = &mut run.and_state {
                and.after = Some(event.timestamp);
            }
        }
        Some(run)
    }

    /// The run `event` opens at `next_id`, a transition of the start state.
    fn start_at(&self, next_id: usize, event: &SharedEvent) -> Option<Run> {
        let next_state = &self.nfa.states[next_id];
        // AND-01: a run starts in an AND when one of its branches takes
        // the event (or holds it until the sibling it refers to comes).
        if next_state.state_type == StateType::And {
            return self.start_in_and(next_id, event);
        }

        // A closure whose condition reads its own alias: its first event
        // has nothing to compare with. The parts that read the event alone
        // decide first; the rest is read in three values, a read of the
        // alias unknown.
        let evaluator = self.evaluator.as_deref();
        let matches = if next_state.is_greedy {
            next_state
                .event_type
                .as_ref()
                .is_none_or(|et| *event.event_type == *et)
                && match self.parts.step(next_state, event, evaluator, true) {
                    None => false,
                    Some(None) => true,
                    Some(Some(rest)) => takes_on_first_entry(
                        rest,
                        event,
                        &EMPTY_CAPTURED,
                        next_state.alias.as_deref().unwrap_or_default(),
                        evaluator,
                    ),
                }
        } else {
            step_matches(
                event,
                next_state,
                &EMPTY_CAPTURED,
                evaluator,
                &self.parts,
                true,
            )
        };
        // The event that ends the closure is not its first.
        let until = next_state.until.as_ref();
        let can_end = until.is_some_and(|until| !until.reads_the_closure);
        let is_its_end =
            || next_state.ends_at(event, &EMPTY_CAPTURED, evaluator, &self.parts, true);
        if !matches || (can_end && is_its_end()) {
            return None;
        }
        let mut run = self.new_run_at(next_id, event);
        // Capture event - use Arc::clone instead of cloning the event
        run.push(Arc::clone(event), next_state.alias.clone());
        Some(run)
    }

    /// The run `event` opens, if any; the other members of a family go to
    /// `rest`, which the caller hands in empty.
    fn try_start_run_inner(&self, event: SharedEvent, rest: &mut Vec<Run>) -> Option<Run> {
        let start = self.nfa.start_state;
        let start_state = &self.nfa.states[start];
        // PERF: Use static empty map instead of allocating on every call
        let empty_captured = &*EMPTY_CAPTURED;

        // The first transition that takes the event opens the run. When it
        // starts an alternative of an `or` that needs more events, every
        // other alternative the event starts opens a run too, all one
        // family; an alternative the event completes wins alone.
        // The group and first member; the others are pushed on `rest`.
        let mut family: Option<(usize, Run)> = None;
        for &next_id in &start_state.transitions {
            let group = self.nfa.or_split(start, next_id);
            if let Some((g, _)) = &family {
                if group != Some(*g) {
                    continue;
                }
            }
            let Some(mut run) = self.start_at(next_id, &event) else {
                continue;
            };
            let open_alternative = group.filter(|&g| {
                !self.nfa.or_groups[g].ends.contains(&next_id)
                    && self.nfa.states[next_id].state_type != StateType::Kleene
            });
            if open_alternative.is_some() {
                // Its places, should it join a family below.
                join_ors(&self.nfa, &mut run, 0, start, next_id);
            }
            match (open_alternative, &family) {
                (Some(g), None) => family = Some((g, run)),
                (Some(_), Some(_)) => rest.push(run),
                (None, _) => {
                    rest.clear();
                    run.or_families.clear();
                    return Some(run);
                }
            }
        }
        if let Some((_, mut first)) = family {
            if !rest.is_empty() {
                let id = OrFamily::next_id();
                let (mut pass, mut effects) = (OrPass::default(), Effects::default());
                rest.insert(0, first);
                for run in rest.iter_mut() {
                    for m in &mut run.or_families {
                        m.family = id;
                    }
                    leave_or_families(&self.nfa, run, &mut effects);
                }
                pass.take(&mut effects);
                let winners = pass.winners();
                pass.settle(&self.nfa, rest, &winners, &mut effects.completed);
                rest.retain(|run| !run.invalidated);
                first = rest.remove(0);
            }
            if rest.is_empty() {
                // Alone, it has no family.
                first.or_families.clear();
            }
            return Some(first);
        }

        // Check epsilon transitions
        for &eps_id in &start_state.epsilon_transitions {
            let eps_state = &self.nfa.states[eps_id];
            for &next_id in &eps_state.transitions {
                let next_state = &self.nfa.states[next_id];

                // AND-01: Handle AND states in epsilon paths
                if next_state.state_type == StateType::And {
                    if let Some(run) = self.start_in_and(next_id, &event) {
                        return Some(run);
                    }
                    continue;
                }

                if step_matches(
                    &event,
                    next_state,
                    empty_captured,
                    self.evaluator.as_deref(),
                    &self.parts,
                    true,
                ) {
                    let mut run = self.new_run_at(next_id, &event);
                    run.push(Arc::clone(&event), next_state.alias.clone());
                    return Some(run);
                }
            }
        }

        None
    }

    /// Drop runs whose deadline has passed, and return the matches that
    /// deadline *completed* — a negated step whose forbidden event never came.
    fn cleanup_timeouts(&mut self, clocks: &StepClocks<'_>) -> Vec<Completed> {
        // PERF(Opt5): For ProcessingTime, skip cleanup if we ran recently — the per-run
        // is_timed_out() checks in process_partition_shared/process_runs_shared still
        // catch expired runs. For EventTime, always run since watermark can jump
        // arbitrarily and per-run checks don't use watermark.
        if self.time_semantics == TimeSemantics::ProcessingTime
            && self.last_cleanup.elapsed() < self.cleanup_interval
        {
            return Vec::new();
        }
        self.last_cleanup = Timestamp::now();

        match self.time_semantics {
            TimeSemantics::ProcessingTime => {
                // NEG-01: Confirm negations based on processing time
                let completed = self.confirm_negations_processing_time();
                // Use wall-clock time for timeout check
                let ended = |r: &mut Run| r.is_timed_out() || r.invalidated;
                for run in self.runs.extract_if(.., ended) {
                    self.listed_deadlines.release(&run);
                }
                if let Some(index) = self.run_index.as_mut() {
                    index.expire_processing_time(Timestamp::now(), drop);
                }
                retain_and_evict_empty_partitions(
                    &mut self.partitioned_runs,
                    &mut self.partition_deadlines,
                    |r| !r.is_timed_out() && !r.invalidated,
                    Timestamp::now(),
                );
                self.check_deadlines();
                completed
            }
            TimeSemantics::EventTime => {
                // Use watermark for timeout check
                self.cleanup_by_watermark(Some(clocks))
            }
        }
    }

    /// NEG-01: Confirm negations based on processing time (deadline passed),
    /// and complete the closures that end the pattern whose `within` passed.
    fn confirm_negations_processing_time(&mut self) -> Vec<Completed> {
        let (limits, mode) = (self.kleene_limits(), self.resolved_emission_mode());
        let nfa = &self.nfa;
        let end = |run: &mut Run, completed: &mut Vec<Completed>| {
            end_on_the_wall_clock(nfa, run, limits, mode, completed);
        };
        let mut out = Vec::new();
        for run in &mut self.runs {
            end(run, &mut out);
        }
        in_creation_order(&mut out);
        // Each partition's in creation order too.
        let mut by_key = Vec::new();
        for (key, partition) in &mut self.partitioned_runs {
            let mut completed = Vec::new();
            for run in &mut partition.runs {
                end(run, &mut completed);
            }
            if !completed.is_empty() {
                in_creation_order(&mut completed);
                by_key.push((key.clone(), completed));
            }
        }
        out.extend(in_key_order(by_key));
        out
    }

    /// Cleanup runs based on watermark (for event-time processing)
    fn cleanup_by_watermark(&mut self, clocks: Option<&StepClocks<'_>>) -> Vec<Completed> {
        let Some(watermark) = self.watermark else {
            return Vec::new();
        };
        // Every run that is over by the watermark ends here.
        self.end_lateness(watermark);
        self.behind_from = None;
        self.end_runs_passed_by(watermark, clocks)
    }

    /// End every run whose deadline `watermark` has passed, and return the
    /// matches that completes, in time order; those of one deadline in key
    /// order, and those of one key in the order the runs were created. A run
    /// that time completes and that is late stays ([`Self::end_lateness`]).
    ///
    /// A run that waits for a step is kept past its deadline instead, for the
    /// events of that step that come late ([`Self::follow_step_clocks`]),
    /// unless it is over by `clocks` already; without them (the host moves
    /// the pattern's clock, not an event), whether it is over is asked later
    /// ([`Self::open_kept`]).
    fn end_runs_passed_by(
        &mut self,
        watermark: DateTime<Utc>,
        clocks: Option<&StepClocks<'_>>,
    ) -> Vec<Completed> {
        self.plan_kept();
        let steps = self.steps.as_ref();
        let stays = |run: &Run| {
            steps.is_some_and(|steps| {
                !run.invalidated
                    && match clocks {
                        Some(clocks) => steps.is_of_use(run, clocks),
                        None => steps.waits_for_a_step(run.current_state),
                    }
            })
        };
        // NEG-01: Confirm negations based on watermark.
        //
        // A run whose deadline has passed is completed by it as it goes: an
        // absence, or a closure that ends the pattern under `.longest()` and
        // `.subsets()`.
        let ending = Ending {
            nfa: &self.nfa,
            watermark,
            limits: self.kleene_limits(),
            mode: self.resolved_emission_mode(),
        };
        // The `or` families a run completed here has left: no other member
        // of them gives a match, but for an event of a closure that it had let go.
        let mut settled = OrPass::default();
        let mut end = |mut run: Run, completed: &mut Vec<Completed>| {
            let given = completed.len();
            ending.end(&mut run, completed);
            if completed.len() > given && !run.or_families.is_empty() {
                let left = run.or_families.iter().map(|m| m.left_by(run.seq));
                settled.left.extend(left);
                if let Some(waited) = self.nfa.waited_in(&run) {
                    waited.list(&run, &mut settled.listed);
                }
            }
        };
        let ends = |r: &Run| {
            let passed = r.is_timed_out_event_time(watermark);
            let waits = || steps.is_none_or(|steps| !steps.waits_for_a_step(r.current_state));
            let ends = passed && (r.late.is_zero() || !waits());
            debug_assert!(!r.invalidated, "a cancelled run leaves with its event");
            debug_assert!(
                passed
                    || r.pending_negations
                        .iter()
                        .all(|of| !of.is_confirmed_event_time(watermark)),
                "the deadline of an absence is its run's"
            );
            ends
        };
        let mut completed = Vec::new();
        // As a rule the watermark has passed no listed run, and none is read:
        // the list is read as far as the last of those it has passed.
        let passed = self.listed_deadlines.take_passed(watermark);
        if passed > 0 {
            for run in self.runs.extract_if(.., |run| ends(run)).take(passed) {
                if stays(&run) {
                    self.kept.insert(run, None);
                } else {
                    end(run, &mut completed);
                }
            }
        }
        in_creation_order(&mut completed);
        // IDX-02: parked runs have no pending negation to confirm; expiring
        // them is all the watermark does, in deadline order.
        if let Some(index) = self.run_index.as_mut() {
            index.expire_event_time(
                |_| watermark,
                |run| {
                    if stays(&run) {
                        self.kept.insert(run, None);
                    }
                },
            );
        }

        // Partitioned runs: only the partitions holding a run whose deadline
        // the watermark has passed, so an event visits a partition only to
        // end runs there, however many keys are open (orders awaiting an
        // acknowledgement under an absence). A partition is visited for the
        // first of its pairs the watermark has passed. The visit ends every
        // run of the partition the watermark has passed: those that hold
        // that pair, taken out before the visit, and the others, whose
        // deadlines it releases.
        let deadlines = &mut self.partition_deadlines;
        let mut by_key = Vec::new();
        let mut visited = passed > 0;
        // The watermark has passed every run that holds the first pair, and
        // the visit ends them all: the pair goes first, and they are counted
        // against it.
        while let Some(((due, key), held)) = deadlines.take_passed(watermark) {
            visited = true;
            let mut ended = 0;
            let mut release = |deadlines: &mut PartitionDeadlines, run: &Run| {
                if run.event_time_deadline == Some(due) {
                    ended += 1;
                } else {
                    deadlines.release(run, &key);
                }
            };
            let mut of_key = Vec::new();
            if let Some(partition) = self.partitioned_runs.get_mut(&key) {
                for run in partition.runs.extract_if(.., |run| ends(run)) {
                    release(deadlines, &run);
                    if stays(&run) {
                        self.kept.insert(run, Some(key.clone()));
                    } else {
                        end(run, &mut of_key);
                    }
                }
                // IDX-03: as for the non-partitioned index, expiring is all
                // the watermark does to parked runs.
                if let Some(index) = partition.index.as_mut() {
                    index.expire_event_time(
                        |_| watermark,
                        |run| {
                            release(deadlines, &run);
                            if stays(&run) {
                                self.kept.insert(run, Some(key.clone()));
                            }
                        },
                    );
                }
                if partition.is_empty() {
                    self.partitioned_runs.remove(&key);
                }
            }
            debug_assert_eq!(ended, held, "the runs that held the pair swept");
            if !of_key.is_empty() {
                in_creation_order(&mut of_key);
                by_key.push((key, of_key));
            }
        }
        if !settled.left.is_empty() {
            self.kept.end_families(&self.nfa, &settled.winners());
        }
        if visited {
            self.check_deadlines();
        }
        completed.extend(in_key_order(by_key));
        completed.sort_by_key(Completed::completed_at);
        completed
    }

    /// Take in the time of an incoming event: the latest time read, and with
    /// it the watermark of a pattern on its own clock.
    ///
    /// An event with no usable time ([`varpulis_core::Event::time_unreadable`])
    /// moves nothing: its time was given to it, a time already read or its
    /// arrival, and a first one at its arrival would expire every run of a
    /// replay behind it.
    fn update_watermark(&mut self, event: &varpulis_core::Event) {
        if event.time_unreadable() {
            return;
        }
        let latest = self
            .max_timestamp
            .map_or(event.timestamp, |latest| latest.max(event.timestamp));
        self.max_timestamp = Some(latest);
        if matches!(self.clock, Clock::Own) {
            self.watermark = Some(varpulis_core::time_range::sub_std(
                latest,
                self.max_out_of_orderness,
            ));
        }
    }

    /// Check global negation conditions and invalidate matching runs
    fn check_global_negations(&mut self, event: &varpulis_core::Event) {
        // PERF(Opt6): Skip iteration when no global negations are configured
        if self.global_negations.is_empty() {
            return;
        }
        // H45: under event time, an event stamped before a run's first
        // event is not inside the run. One placed at a guessed time is
        // judged in the order it arrives.
        let ordered = self.time_semantics == TimeSemantics::EventTime && !event.time_unreadable();
        let evaluator = self.evaluator.as_deref();
        let limits = self.kleene_limits();
        for (clause, negation) in self.global_negations.iter().enumerate() {
            // Check if event type matches the negation
            if *event.event_type != negation.event_type {
                continue;
            }
            // Under `partition by`, the partition of the event: `None` when
            // it does not carry the key.
            let key = self
                .partition_by
                .as_ref()
                .map(|field| key_of(event, field, evaluator));
            let judged = !self.runs.is_empty()
                || match &key {
                    None => self.partitioned_runs.values().any(|p| !p.runs.is_empty()),
                    Some(None) => false,
                    Some(Some(key)) => self
                        .partitioned_runs
                        .get(key)
                        .is_some_and(|p| !p.runs.is_empty()),
                };
            if !judged {
                continue;
            }
            // The parts of the clause's `where` that read the event alone,
            // once for every run it judges: when they do not hold, it
            // cancels none.
            let Some(rest) =
                self.parts
                    .clause(clause, negation.predicate.as_ref(), event, evaluator)
            else {
                continue;
            };

            // Invalidate runs where the predicate matches (or all runs if no
            // predicate), as `judge_not` judges each. A clause that is asked of
            // each event of a closure ends the wait of those that it fits.
            let nfa = &self.nfa;
            let judge = |run: &mut Run| {
                let waited = nfa.waited.as_deref().filter(|_| negation.asks_each);
                match waited.filter(|_| nfa.waited_in(run).is_some()) {
                    None => {
                        let closure = nfa.final_closure_of(run).filter(|_| negation.asks_each);
                        judge_not(run, rest, event, ordered, evaluator, closure);
                    }
                    Some(waited) => {
                        let look = waited.before_clause(clause);
                        judge_not_of_each(
                            nfa, waited, look, run, rest, event, ordered, limits, evaluator,
                        );
                    }
                }
            };
            for run in &mut self.runs {
                judge(run);
            }

            // Also check partitioned runs — but only the partition this event
            // belongs to.
            //
            // With `.partition_by(device)`, one device acknowledging its own
            // alarm leaves every *other* device's pending match, under the
            // bare `.not(X)` as under `.not(X where ...)`.
            //
            // The key is derived exactly as the routing path derives it,
            // including `unwrap_or_default()` for an event that does not carry
            // the partition field, so a negation event lands in the same
            // partition an ordinary event of that shape would.
            match key {
                // An event without the key is in no partition: it cancels none.
                Some(None) => {}
                // IDX-03: global negations keep every index off, so no run
                // of the partition is parked.
                Some(Some(key)) => {
                    if let Some(partition) = self.partitioned_runs.get_mut(&key) {
                        partition.runs.iter_mut().for_each(judge);
                    }
                }
                None => {
                    for partition in self.partitioned_runs.values_mut() {
                        partition.runs.iter_mut().for_each(judge);
                    }
                }
            }
        }
    }

    /// Get statistics
    pub fn stats(&self) -> SaseStats {
        SaseStats {
            active_runs: self.total_run_count(),
            partitions: self.partitioned_runs.len(),
            nfa_states: self.nfa.states.len(),
        }
    }

    /// BP-01: Get extended statistics including backpressure metrics
    pub fn extended_stats(&self) -> SaseExtendedStats {
        let total_runs = self.total_run_count();
        let utilization = total_runs as f64 / self.max_runs as f64;

        SaseExtendedStats {
            active_runs: total_runs,
            partitions: self.partitioned_runs.len(),
            nfa_states: self.nfa.states.len(),
            total_runs_dropped: self.total_runs_dropped,
            total_runs_evicted: self.total_runs_evicted,
            total_runs_created: self.total_runs_created,
            total_runs_completed: self.total_runs_completed,
            utilization,
        }
    }
}

/// The partition `event` belongs to under `partition by field`, or none when
/// it does not carry the key: as in a condition, a field the event does not
/// carry has no value, so the event joins no partition. It opens no run and
/// no run takes it, and it counts among the events a condition could not
/// judge ([`SaseEngine::total_events_without_value`]).
fn partition_of(
    event: &varpulis_core::Event,
    field: &str,
    evaluator: Option<&dyn ExprEvaluator>,
) -> Option<PartitionKey> {
    let key = key_of(event, field, evaluator);
    if key.is_none() {
        crate::predicate::note_without_value();
    }
    key
}

/// The key `event` has under `partition by field`. A long one is `evaluator`'s
/// to pay for ([`ExprEvaluator::hashes`]).
#[inline]
fn key_of(
    event: &varpulis_core::Event,
    field: &str,
    evaluator: Option<&dyn ExprEvaluator>,
) -> Option<PartitionKey> {
    PartitionKey::read_paid(event, field, |key| {
        evaluator.is_none_or(|eval| eval.hashes(key))
    })
}

/// Judge `event`, of the type a `.not()` clause forbids, for `run`: cancel
/// the run when the event is inside it and the clause's `where` holds. The
/// parts of the `where` that read the event alone were read once for every
/// run, and held; the run reads `rest`, what is left (`None`: nothing). An
/// event stamped past the run's deadline is not inside the run, as for its
/// steps: it may arrive while the run waits for the clocks of the types
/// that can cancel it. Under event time (`ordered`, H45) one stamped before
/// the run's earliest event is not inside it either, unless the run takes
/// an event stamped at or before it later: the run lets it pass and keeps
/// its time ([`Run::let_pass`]). `closure` is the alias of the closure that ends the
/// pattern, when the clause reads its event and the run is in it: each event has
/// given its match as it came, so the clause cancels the run only when it holds
/// whatever the closure takes. Known limit: an event that arrives while the run is
/// open, stamped after the event that ends the run, still cancels it, as it
/// did before H45.
fn judge_not(
    run: &mut Run,
    rest: Option<&Predicate>,
    event: &varpulis_core::Event,
    ordered: bool,
    evaluator: Option<&dyn ExprEvaluator>,
    closure: Option<&str>,
) {
    if run.event_time_excludes(event.timestamp) {
        return;
    }
    let captured = &run.captured;
    let forbids = match closure {
        None => rest_holds(Some(rest), event, captured, evaluator),
        Some(alias) => {
            rest.is_none_or(|rest| holds_whatever_is_taken(rest, event, captured, alias, evaluator))
        }
    };
    if !forbids {
        return;
    }
    if ordered && run.began_after(event.timestamp) {
        run.let_pass(event.timestamp);
    } else {
        run.invalidated = true;
    }
}

/// [`judge_not`] for a clause that is asked of each event of the closure `waited`
/// (`each`), which `run` went through: it ends the wait of the events that it fits
/// and that come before `event`, and cancels the run once nothing can come of it.
///
/// A run in the closure stands for the events still to come too, and `event` comes
/// between their start and their end. It cancels the run when the clause fits it
/// whatever the closure takes (`where kind == "all" or order == p.order`), which is
/// read with the closure's alias unknown: `not p.vip` turns on each.
///
/// `look`, read first, says of most runs that the clause fits none of their events.
#[allow(clippy::too_many_arguments)]
fn judge_not_of_each(
    nfa: &Nfa,
    waited: &Waited,
    look: Option<&Look>,
    run: &mut Run,
    rest: Option<&Predicate>,
    event: &varpulis_core::Event,
    ordered: bool,
    limits: KleeneLimits,
    evaluator: Option<&dyn ExprEvaluator>,
) {
    if run.event_time_excludes(event.timestamp) {
        return;
    }
    if waited.is_open(run)
        && !look.is_some_and(Look::reads_the_closure)
        && rest.is_none_or(|rest| {
            // Counted as each is asked.
            let uncounted = evaluator.map(Uncounted);
            let evaluator = uncounted.as_ref().map(|e| e as &dyn ExprEvaluator);
            let (alias, captured) = (&waited.alias, &run.captured);
            quietly(|| holds_whatever_is_taken(rest, event, captured, alias, evaluator))
        })
    {
        judge_not(run, None, event, ordered, evaluator, None);
        return;
    }
    if look.is_none_or(|look| look.may_fit(waited, run, event)) {
        let answers = waited.ask(run, |taken, captured| {
            !(ordered && taken.timestamp > event.timestamp)
                && rest_holds(Some(rest), event, captured, evaluator)
        });
        waited.let_go(run, &answers.yes);
    }
    if waited.is_over(nfa, run, limits.max_events) {
        run.invalidated = true;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::CompareOp;

    #[test]
    fn retain_and_evict_removes_emptied_partitions() {
        // A "poison" partition whose runs all die must be dropped from the map,
        // not left behind as an empty Vec (the unbounded-growth leak).
        let mut parts: FxHashMap<PartitionKey, Partition> = FxHashMap::default();
        let key = |k: &str| PartitionKey::of(&varpulis_core::Value::str(k));
        let dead = || {
            let mut r = Run::new(0);
            r.invalidated = true;
            r
        };
        parts.insert(key("keep"), vec![Run::new(0), dead()].into()); // one survives
        parts.insert(key("poison"), vec![dead(), dead()].into()); // all die

        let mut deadlines = PartitionDeadlines::default();
        retain_and_evict_empty_partitions(
            &mut parts,
            &mut deadlines,
            |r| !r.invalidated,
            Timestamp::now(),
        );

        assert!(
            parts.contains_key(&key("keep")),
            "a partition with a live run must remain"
        );
        assert_eq!(
            parts[&key("keep")].len(),
            1,
            "dead run pruned within the partition"
        );
        assert!(
            !parts.contains_key(&key("poison")),
            "an emptied partition must be evicted, not kept as an empty Vec"
        );
        assert_eq!(parts.len(), 1);
    }

    #[test]
    fn an_evicted_copy_gives_its_alternative_back() {
        // A -> ((B -> C) or D): after A, B the run waits for D and its copy
        // for C. With the copy evicted, the run can take a later B itself.
        let step = |t: &str| SasePattern::Event {
            event_type: t.into(),
            predicate: None,
            alias: Some(t.to_lowercase()),
        };
        let pattern = SasePattern::Seq(vec![
            step("A"),
            SasePattern::Or(
                Box::new(SasePattern::Seq(vec![step("B"), step("C")])),
                Box::new(step("D")),
            ),
        ]);
        let mut engine = SaseEngine::new(pattern);
        let ev = |t: &str| varpulis_core::Event::new(t);
        assert!(engine.process(&ev("A")).is_empty());
        assert!(engine.process(&ev("B")).is_empty());
        assert_eq!(engine.runs.len(), 2);
        let parent = engine
            .runs
            .iter()
            .find(|r| r.or_families.iter().any(|m| !m.forked.is_empty()))
            .map(|r| r.seq)
            .expect("the run before the `or`");
        assert!(engine
            .evict_min_by_key_except(|r| r.seq, |r| r.seq == parent)
            .is_some());
        assert_eq!(engine.runs.len(), 1);
        assert!(engine.process(&ev("B")).is_empty());
        assert_eq!(engine.runs.len(), 2, "the run forked into B again");
        assert_eq!(engine.process(&ev("C")).len(), 1);
    }

    /// The members that win the `or`s left on one event, and those that this ends, are found
    /// by family: they are those that a walk over all of them finds.
    #[test]
    fn families_are_settled_as_a_walk_over_all_settles_them() {
        let mut state = 1u64;
        let mut draw = |below: u64| {
            state = state.wrapping_mul(6_364_136_223_846_793_005);
            state = state.wrapping_add(1_442_695_040_888_963_407);
            (state >> 33) % below
        };
        let mut ended = 0;
        for _ in 0..3000 {
            // Each member leaves an `or`, or the one inside it too, the outer one first.
            let mut pass = OrPass::default();
            for seq in 0..draw(9) {
                let (family, way) = (draw(3), draw(3));
                for group in 0..=draw(2) as usize {
                    let rank = draw(3) as usize;
                    pass.left.push(OrLeft {
                        family,
                        group,
                        seq,
                        rank,
                        way,
                    });
                }
            }
            let all = &pass.left;
            let or = |l: &OrLeft| (l.family, l.group);
            let turn = |l: &OrLeft| -> (Vec<usize>, u64) {
                let inwards = all.iter().filter(|o| o.seq == l.seq && o.group >= l.group);
                (inwards.map(|o| o.rank).collect(), l.seq)
            };
            let is_first = |l: &OrLeft| {
                let mut same = all.iter().filter(|o| or(o) == or(l) && o.way == l.way);
                same.all(|o| turn(o) >= turn(l))
            };
            let wins = |l: &OrLeft| {
                let mut first = all.iter().filter(|o| or(o) == or(l) && is_first(o));
                is_first(l) && first.all(|o| o.rank >= l.rank)
            };
            let winners = pass.winners();
            assert!(all.iter().all(|l| winners.holds(l) == wins(l)), "{all:?}");
            let won: Vec<OrLeft> = all.iter().filter(|l| wins(l)).copied().collect();
            for (left, found) in [(&won, &winners), (all, &OrsLeft::new(all.clone()))] {
                for n in 0..4 * 2 * 3 * 4 * 2 {
                    let member = OrFamily {
                        family: n % 4,
                        group: (n / 4 % 2) as usize,
                        rank: (n / 8 % 3) as usize,
                        way: n / 24 % 4,
                        forked: vec![7; (n / 96) as usize],
                    };
                    let beside = |l: &OrLeft| {
                        member.forked.is_empty() && l.rank == member.rank && l.way != member.way
                    };
                    let own = |l: &&OrLeft| or(l) == (member.family, member.group);
                    let ends = left.iter().filter(own).any(|l| !beside(l));
                    assert_eq!(member.is_left(found, None), ends, "{member:?} {left:?}");
                    ended += u32::from(ends);
                }
            }
        }
        assert!(ended > 100_000, "{ended} members end");
    }

    /// At the bound, the copies of one event have the open runs looked over once for them all:
    /// where they wait in time, and past their end, with a key a run or without.
    #[test]
    fn the_copies_of_an_event_look_for_room_once() {
        let step = |ty: &str| SasePattern::Event {
            event_type: ty.into(),
            predicate: None,
            alias: Some(ty.to_lowercase()),
        };
        let pattern = SasePattern::Within(
            Box::new(SasePattern::Seq(vec![
                step("A"),
                SasePattern::Each(Box::new(step("B"))),
                step("C"),
            ])),
            Duration::from_secs(10),
        );
        for index in [false, true] {
            let engine = SaseEngine::new(pattern.clone()).with_event_time();
            let mut engine = engine.with_predicate_index(index).with_max_runs(8);
            let ev = |ty: &str, at| {
                let at = DateTime::from_timestamp(at, 0).unwrap();
                varpulis_core::Event::new(ty).with_timestamp(at)
            };
            for _ in 0..8 {
                assert!(engine.process(&ev("A", 1)).is_empty());
            }
            assert!(engine.process(&ev("B", 2)).is_empty());
            assert_eq!(engine.looks_for_room, 1, "index {index}");
            let stats = engine.extended_stats();
            assert_eq!((stats.active_runs, stats.total_runs_dropped), (8, 8));
            assert_eq!(engine.process(&ev("C", 3)).len(), 8);
        }
    }

    /// At the bound, the copies that go into an alternative of an `or` have the open runs looked
    /// over once for them all, however many they are, and each goes on in the place of its run.
    #[test]
    fn the_copies_into_an_or_look_for_room_once() {
        let step = |ty: &str| SasePattern::Event {
            event_type: ty.into(),
            predicate: None,
            alias: Some(ty.to_lowercase()),
        };
        let into = SasePattern::Seq(vec![step("C"), step("D")]);
        let or = SasePattern::Or(Box::new(step("B")), Box::new(into));
        let pattern = SasePattern::Within(
            Box::new(SasePattern::Seq(vec![step("A"), or])),
            Duration::from_secs(10),
        );
        for (most, by_key) in [(8, false), (8, true), (64, false), (64, true)] {
            let engine = SaseEngine::new(pattern.clone()).with_event_time();
            let mut engine = engine.with_max_runs(most);
            if by_key {
                engine = engine.with_partition_by("k".to_string());
            }
            for _ in 0..most {
                assert!(engine.process(&keyed("A", "k", 1)).is_empty());
            }
            assert!(engine.process(&keyed("C", "k", 2)).is_empty());
            assert_eq!(engine.looks_for_room, 1, "{most} runs, by key: {by_key}");
            let stats = engine.extended_stats();
            assert_eq!(stats.active_runs, most);
            assert_eq!(stats.total_runs_dropped, most as u64);
            // Each has left the alternative that waits for a B.
            assert!(engine.process(&keyed("B", "k", 3)).is_empty());
            assert_eq!(engine.process(&keyed("D", "k", 4)).len(), most);
        }
    }

    /// Where the runs past their end are at their bound, a copy that is past its own has the
    /// partitions looked over that hold one, and none of the others.
    #[test]
    fn a_copy_past_its_end_looks_over_no_partition_in_time() {
        let step = |ty: &str| SasePattern::Event {
            event_type: ty.into(),
            predicate: None,
            alias: Some(ty.to_lowercase()),
        };
        let pattern = SasePattern::Within(
            Box::new(SasePattern::Seq(vec![
                step("A"),
                SasePattern::Each(Box::new(step("B"))),
                step("C"),
            ])),
            Duration::from_secs(10),
        );
        let at = |secs: i64| keyed("A", "k", secs).timestamp;
        for index in [false, true] {
            let engine = SaseEngine::new(pattern.clone()).with_event_time();
            let engine = engine.with_partition_by("k".to_string());
            let mut engine = engine.with_predicate_index(index).with_max_runs(8);
            engine.follow_step_clocks(&HeldAhead::default());
            // The source of the Bs and the Cs is read a hundred seconds behind.
            let mut give = |ty: &str, key: &str, secs: i64| {
                let clock = |_| Some(at(secs.min(100)));
                let clocks = StepClocks::new(&clock);
                let event = Arc::new(keyed(ty, key, secs));
                engine.process_shared_by(event, &clocks).count()
            };
            for n in 0..8 {
                give("A", &format!("old {n}"), 100);
            }
            for n in 0..50 {
                give("A", &format!("in time {n}"), 200);
            }
            assert_eq!(give("B", "old 0", 101), 0);
            assert_eq!(give("B", "old 1", 102), 0);
            // Neither copy finds a place: each takes that of its run, in the partition, where
            // the second finds the first.
            let looks = (engine.looks_for_room, engine.partitions_looked_over);
            assert_eq!(looks, (2, 1), "index {index}");
            assert_eq!(engine.extended_stats().total_runs_dropped, 2);
        }
    }

    /// Where many runs are open, an event visits those that wait for its type: a step
    /// that compares nothing, an `and` or the operands that they lack of the one they
    /// are in. The same in a partition.
    #[test]
    fn an_event_visits_the_runs_that_wait_for_its_type() {
        use crate::builder::PatternBuilder;
        const OPEN: u64 = INDEX_BY_TYPE_ON_RUNS as u64;
        // A pattern, the type that opens its runs, and each event after those with
        // the runs that it visits.
        type Row = (SasePattern, &'static str, &'static [(&'static str, u64)]);

        let step = |ty: &str| PatternBuilder::event_as(ty, &ty.to_lowercase());
        let and = |one, other| SasePattern::And(Box::new(one), Box::new(other));
        let steps = PatternBuilder::seq(vec![step("A"), step("B"), step("C")]);
        let before = PatternBuilder::seq(vec![step("X"), and(step("A"), step("B"))]);
        let three = and(and(step("A"), step("B")), step("C"));
        let rows: [Row; 3] = [
            // The second `B` comes once no run waits for it.
            (
                steps,
                "A",
                &[
                    ("A", 0),
                    ("C", 0),
                    ("B", OPEN + 1),
                    ("B", 0),
                    ("A", 0),
                    ("C", OPEN + 1),
                ],
            ),
            // The last visits those that have an `A`, and the one that waits for the `and`.
            (
                before,
                "X",
                &[
                    ("X", 0),
                    ("A", OPEN + 1),
                    ("A", 0),
                    ("X", 0),
                    ("B", OPEN + 2),
                ],
            ),
            // Each `B` opens a run as well, which lacks an `A`.
            (
                three,
                "A",
                &[
                    ("A", 0),
                    ("B", OPEN + 1),
                    ("B", 0),
                    ("A", 2),
                    ("C", OPEN + 4),
                ],
            ),
        ];
        for (pattern, first, events) in rows {
            for keyed_by in [None, Some("k")] {
                let mut engine = SaseEngine::new(pattern.clone());
                if let Some(key) = keyed_by {
                    engine = engine.with_partition_by(key.to_string());
                }
                let mut at = 0;
                let mut visits = |ty: &str| {
                    at += 1;
                    let before = engine.visited;
                    engine.process(&keyed(ty, "one", at));
                    engine.visited - before
                };
                // One at a time until they are many.
                for already in 0..OPEN {
                    assert_eq!(visits(first), already, "{pattern:?}, by {keyed_by:?}");
                }
                for (nth, &(ty, expected)) in events.iter().enumerate() {
                    let which = format!("{pattern:?}, by {keyed_by:?}: event {nth}, {ty}");
                    assert_eq!(visits(ty), expected, "{which}");
                }
            }
        }
    }

    /// The runs that a value finds are filed from a few on, those that a type alone finds
    /// once many are listed, and as long as they are not few again.
    #[test]
    fn the_runs_that_a_type_alone_finds_are_filed_once_they_are_many() {
        use crate::builder::PatternBuilder;
        let same_key = Predicate::CompareRef {
            field: "k".into(),
            op: CompareOp::Eq,
            ref_alias: "a".into(),
            ref_field: "k".into(),
        };
        let mut engine = SaseEngine::new(PatternBuilder::seq(vec![
            PatternBuilder::event_as("A", "a"),
            PatternBuilder::event_where("B", same_key),
            PatternBuilder::event("C"),
        ]));
        let mut at = 0;
        // Which runs are filed once the event has come, how many, and how many are listed.
        let mut after = |ty: &str, key: usize| {
            at += 1;
            engine.process(&keyed(ty, &format!("key {key}"), at));
            let files = engine.run_index.as_deref().map(RunIndex::files);
            (files, engine.parked_run_count(), engine.runs.len())
        };
        let (many, few) = (INDEX_BY_TYPE_ON_RUNS, INDEX_BY_TYPE_OFF_RUNS);
        for open in 1..=2 * many {
            let filed = open > INDEX_ON_RUNS;
            let expected = (
                filed.then_some(Files::ByValue),
                if filed { open } else { 0 },
            );
            let (files, parked, listed) = after("A", open);
            assert_eq!((files, parked), expected, "{open} open");
            assert_eq!(parked + listed, open);
        }
        // Each `B` moves the run of its key on, to wait for any `C`.
        for moved in 1..=many {
            let expected = (Some(Files::ByValue), 2 * many - moved, moved);
            assert_eq!(after("B", moved), expected, "{moved} moved on");
        }
        assert_eq!(after("B", many + 1), (Some(Files::All), 2 * many, 0));
        // The `C` completes those that wait for it: the next are few, and listed.
        assert_eq!(after("C", 0), (Some(Files::All), many - 1, 0));
        assert_eq!(
            after("B", many + 2),
            (Some(Files::ByValue), many - 2, 1),
            "under {few}"
        );
    }

    /// Of the runs that leave one `or` at one event, the one in the leftmost
    /// alternative wins, those of the `or`s inside it told apart by these, then the
    /// one created first: the others lose, in whichever order they are noted.
    #[test]
    fn one_run_wins_each_or_that_is_left() {
        let mut drawn = 1_u64;
        let mut below = |most: u64| {
            drawn = drawn
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            (drawn >> 33) % most
        };
        let mut lost = 0;
        for _ in 0..500 {
            // Each run leaves the `or` of its family, and one inside it or not.
            let mut runs: Vec<Vec<OrLeft>> = Vec::new();
            for seq in 0..=below(8) {
                let (family, inside) = (below(3), below(2));
                let or = |group: u64, rank: u64| OrLeft {
                    family,
                    group: group as usize,
                    seq,
                    rank: rank as usize,
                    way: 0,
                };
                runs.push((0..=inside).map(|group| or(group, below(2))).collect());
            }
            let place = below(runs.len() as u64) as usize;
            runs.rotate_left(place);
            let ranks = |of: &[OrLeft]| of.iter().map(|l| l.rank).collect::<Vec<_>>();
            let beaten = |(at, left): (usize, &OrLeft)| {
                let of = |run: &Vec<OrLeft>, from: usize| (ranks(&run[from..]), run[0].seq);
                let same = |l: &OrLeft| (l.family, l.group) == (left.family, left.group);
                let one = |run: &&Vec<OrLeft>| run[0].seq == left.seq;
                let own = of(runs.iter().find(one).unwrap(), at);
                let there = |run: &Vec<OrLeft>| run.iter().position(same).map(|at| of(run, at));
                runs.iter().filter_map(there).any(|other| other < own)
            };
            let each = |run: &Vec<OrLeft>| run.clone().into_iter().enumerate();
            let all: Vec<(usize, OrLeft)> = runs.iter().flat_map(each).collect();
            let expected = all.iter().filter(|(at, left)| beaten((*at, left)));
            let expected: FxHashSet<u64> = expected.map(|(_, left)| left.seq).collect();
            let mut pass = OrPass {
                left: all.iter().map(|&(_, left)| left).collect(),
                ..OrPass::default()
            };
            let of = |run: &Vec<OrLeft>| {
                Completed::whole(&mut Run {
                    seq: run[0].seq,
                    ..Run::default()
                })
            };
            let mut completed: Vec<Completed> = runs.iter().map(of).collect();
            let winners = pass.winners();
            pass.settle(&Nfa::new(), &mut [], &winners, &mut completed);
            let stays = |left: &OrLeft| completed.iter().any(|run| run.seq() == left.seq);
            let settled = all.iter().filter(|(_, left)| !stays(left));
            let settled: FxHashSet<u64> = settled.map(|(_, left)| left.seq).collect();
            assert_eq!(settled, expected, "{runs:?}");
            lost += expected.len();
        }
        assert!(lost > 500, "{lost} lost");
    }

    /// A base moves in place where the pattern starts with single steps
    /// that each complete the trend's anchor, and nowhere else.
    #[test]
    fn a_base_moves_in_place_at_single_anchor_steps() {
        let step = |ty: &str, alias: &str| SasePattern::Event {
            event_type: ty.into(),
            predicate: None,
            alias: Some(alias.into()),
        };
        let trend = |alias: &str| {
            SasePattern::KleenePlus(Box::new(SasePattern::Event {
                event_type: "T".into(),
                predicate: Some(Predicate::CompareRef {
                    field: "v".into(),
                    op: CompareOp::Gt,
                    ref_alias: alias.into(),
                    ref_field: "v".into(),
                }),
                alias: Some(alias.into()),
            }))
        };
        let or = |l: SasePattern, r: SasePattern| SasePattern::Or(Box::new(l), Box::new(r));
        let and = |l: SasePattern, r: SasePattern| SasePattern::And(Box::new(l), Box::new(r));
        let seq = SasePattern::Seq;
        let not = SasePattern::Not(Box::new(step("N", "n")));
        let some = SasePattern::KleeneStar(Box::new(step("X", "x")));
        let (a, b) = (|| step("T", "a"), || step("T", "b"));
        for (pattern, expected) in [
            (vec![a(), trend("t")], vec!["a"]),
            (vec![a(), not, trend("t")], vec!["a"]),
            (vec![or(a(), b()), trend("t")], vec!["a", "b"]),
            (
                vec![or(or(a(), b()), step("S", "s")), trend("t")],
                vec!["a", "b", "s"],
            ),
            // The trend starts the pattern.
            (vec![trend("t")], vec![]),
            // A step before the anchor, or a closure there may be none of.
            (vec![step("S", "s"), a(), trend("t")], vec![]),
            (vec![some, a(), trend("t")], vec![]),
            // An anchor step of several events.
            (vec![and(a(), b()), trend("t")], vec![]),
            (
                vec![or(a(), seq(vec![step("S", "s"), b()])), trend("t")],
                vec![],
            ),
            // The anchor of one alternative: its run is one of a family.
            (
                vec![or(seq(vec![a(), trend("t")]), seq(vec![b(), trend("u")]))],
                vec![],
            ),
        ] {
            let nfa = NfaCompiler::new().compile(&seq(pattern.clone()));
            let anchors: Vec<_> = Trends::of(&nfa)
                .anchors
                .iter()
                .filter_map(|&s| nfa.states[s].alias.as_deref())
                .collect();
            assert_eq!(anchors, expected, "{pattern:?}");
        }
    }

    /// Several runs of one group that wait for the trend, as a snapshot of
    /// an earlier version may hold, all give way to the last base.
    #[test]
    fn every_waiting_run_of_a_group_gives_way() {
        let event = |ty: &str, v: i64| keyed(ty, "k", v).with_field("v", v);
        for runs in 1..=3 {
            let mut engine = SaseEngine::new(SasePattern::Seq(vec![
                SasePattern::Event {
                    event_type: "S".into(),
                    predicate: None,
                    alias: Some("s".into()),
                },
                SasePattern::KleenePlus(Box::new(SasePattern::Event {
                    event_type: "T".into(),
                    predicate: Some(Predicate::CompareRef {
                        field: "v".into(),
                        op: CompareOp::Gt,
                        ref_alias: "t".into(),
                        ref_field: "v".into(),
                    }),
                    alias: Some("t".into()),
                })),
            ]));
            engine.process(&event("S", 1));
            for _ in 1..runs {
                let mut twin = engine.runs[0].clone();
                twin.seq = Run::next_seq();
                engine.runs.push(twin);
            }
            engine.process(&event("S", 2));
            assert_eq!(engine.runs.len(), 1, "of {runs} runs");
            assert_eq!(engine.runs[0].stack[0].event.get_int("v"), Some(2));
        }
    }

    /// The watermark ends each run it passes, once: an absence it confirms
    /// gives its match, and the run is gone.
    #[test]
    fn the_watermark_ends_the_runs_it_passes() {
        let step = |t: &str| SasePattern::Event {
            event_type: t.into(),
            predicate: None,
            alias: Some(t.to_lowercase()),
        };
        // `A as a -> not B within 1m`.
        let mut engine = SaseEngine::new(SasePattern::Within(
            Box::new(SasePattern::Seq(vec![
                step("A"),
                SasePattern::Not(Box::new(step("B"))),
            ])),
            Duration::from_mins(1),
        ));
        let at = |secs: i64| keyed("A", "k", secs).timestamp;
        assert!(engine.process(&keyed("A", "k", 0)).is_empty());
        assert!(engine.process(&keyed("A", "k", 20)).is_empty());
        for (secs, matches, open) in [(60, 0, 2), (61, 1, 1), (62, 0, 1), (90, 1, 0), (200, 0, 0)] {
            assert_eq!(
                engine.advance_watermark(at(secs)).len(),
                matches,
                "at {secs}"
            );
            assert_eq!(engine.runs.len(), open, "at {secs}");
        }
    }

    /// The first deadline is that of a run still open, whichever order the
    /// runs opened in and however each left.
    #[test]
    fn the_first_deadline_is_that_of_a_run_still_open() {
        let step = |t: &str| SasePattern::Event {
            event_type: t.into(),
            predicate: None,
            alias: Some(t.to_lowercase()),
        };
        let at = |secs: i64| Some(keyed("A", "k", secs).timestamp);
        for by_key in [false, true] {
            // `A as a -> not B within 1m`.
            let mut engine = SaseEngine::new(SasePattern::Within(
                Box::new(SasePattern::Seq(vec![
                    step("A"),
                    SasePattern::Not(Box::new(step("B"))),
                ])),
                Duration::from_mins(1),
            ));
            if by_key {
                engine = engine.with_partition_by("k".to_string());
            }
            for secs in [20, 0, 10] {
                assert!(engine.process(&keyed("A", "k", secs)).is_empty());
            }
            assert_eq!(engine.earliest_deadline(), at(60));
            assert_eq!(engine.earliest_deadline_from(at(61).unwrap()), at(70));
            assert_eq!(engine.advance_watermark(at(61).unwrap()).len(), 1);
            assert_eq!(engine.earliest_deadline(), at(70));
            // It cancels the two that are left.
            assert!(engine.process(&keyed("B", "k", 65)).is_empty());
            assert_eq!(engine.earliest_deadline(), None);
        }
    }

    /// The first wait is the first deadline of the runs that time completes:
    /// those that have come to the absence, and none that waits for a step.
    #[test]
    fn the_first_wait_is_that_of_a_run_that_time_completes() {
        let step = |t: &str| SasePattern::Event {
            event_type: t.into(),
            predicate: None,
            alias: Some(t.to_lowercase()),
        };
        let at = |secs: i64| Some(keyed("A", "k", secs).timestamp);
        for by_key in [false, true] {
            // `A as a -> B as b -> not C within 1m`.
            let mut engine = SaseEngine::new(SasePattern::Within(
                Box::new(SasePattern::Seq(vec![
                    step("A"),
                    step("B"),
                    SasePattern::Not(Box::new(step("C"))),
                ])),
                Duration::from_mins(1),
            ));
            if by_key {
                engine = engine.with_partition_by("k".to_string());
            }
            engine.follow_step_clocks(&HeldAhead::default());
            engine.follow_waits();
            assert!(engine.process(&keyed("A", "k", 0)).is_empty());
            assert_eq!(
                (engine.earliest_deadline(), engine.earliest_wait()),
                (at(60), None)
            );
            assert!(engine.process(&keyed("B", "k", 10)).is_empty());
            assert!(engine.process(&keyed("A", "k", 20)).is_empty());
            assert_eq!(engine.earliest_wait(), at(60));
            assert_eq!(engine.advance_watermark(at(61).unwrap()).len(), 1);
            assert_eq!(engine.earliest_wait(), None);
            assert!(engine.process(&keyed("B", "k", 62)).is_empty());
            assert_eq!(engine.earliest_wait(), at(80));
            assert!(engine.process(&keyed("C", "k", 63)).is_empty());
            assert_eq!(engine.earliest_wait(), None);
        }
    }

    /// `X as x`, then or not, `A as a and B where k == a.k as b and C as c`, within a
    /// minute, with the clock of each type.
    fn an_and(after_a_step: bool) -> SaseEngine {
        let of = |ty: &str, predicate| SasePattern::Event {
            event_type: ty.into(),
            predicate,
            alias: Some(ty.to_lowercase()),
        };
        let same_key = Predicate::CompareRef {
            field: "k".into(),
            op: CompareOp::Eq,
            ref_alias: "a".into(),
            ref_field: "k".into(),
        };
        let and = |one, other| SasePattern::And(Box::new(one), Box::new(other));
        let all = and(and(of("A", None), of("B", Some(same_key))), of("C", None));
        let steps = after_a_step.then(|| of("X", None)).into_iter().chain([all]);
        let pattern = SasePattern::Within(
            Box::new(SasePattern::Seq(steps.collect())),
            Duration::from_mins(1),
        );
        let mut engine = SaseEngine::new(pattern);
        engine.follow_step_clocks(&HeldAhead::default());
        engine
    }

    /// The time from which each open run of `engine` takes an event of its `and`.
    fn takes_after(engine: &SaseEngine) -> Vec<Option<i64>> {
        let after = |run: &Run| run.and_state.as_ref().unwrap().after;
        let secs = |at: DateTime<Utc>| at.timestamp() - 1_790_000_000;
        engine.runs.iter().map(|run| after(run).map(secs)).collect()
    }

    /// A run that an `and` opens takes nothing stamped before the event that opened it,
    /// whether that one is taken or waits: what comes from before it opens a run of its
    /// own. An event with no usable time opens one that takes what comes.
    #[test]
    fn a_run_that_an_and_opens_takes_nothing_from_before_its_first_event() {
        let mut engine = an_and(false);
        assert!(engine.process(&keyed("A", "x", 50)).is_empty());
        assert!(engine.process(&keyed("B", "x", 40)).is_empty());
        assert_eq!(takes_after(&engine), [Some(50), Some(40)]);
        let taken = engine.runs.iter().map(|run| run.stack.len());
        assert_eq!(taken.collect::<Vec<_>>(), [1, 2]);
        assert_eq!(engine.process(&keyed("C", "x", 60)).len(), 1);
        let given = engine.process(&keyed("B", "x", 70));
        let of_a = given.iter().map(|one| one.captured["a"].timestamp);
        assert_eq!(of_a.collect::<Vec<_>>(), [keyed("A", "x", 50).timestamp]);

        let mut engine = an_and(false);
        let mut unreadable = keyed("A", "x", 50);
        let mark = varpulis_core::event_time::TIME_UNREADABLE_FIELD;
        let marked = varpulis_core::Value::Bool(true);
        unreadable.data.insert(Arc::from(mark), marked);
        engine.process(&unreadable);
        assert_eq!(takes_after(&engine), [None]);
        engine.process(&keyed("B", "x", 40));
        assert_eq!(engine.runs[0].stack.len(), 2);
    }

    /// A run comes back to its `and` with what its snapshot says: from when it takes the
    /// events, or that it takes what comes, as the engine that wrote it did.
    #[test]
    fn a_restored_run_of_an_and_takes_what_it_took() {
        for after in [Some(50), None] {
            let mut engine = an_and(false);
            engine.process(&keyed("A", "x", 50));
            assert_eq!(takes_after(&engine), [Some(50)]);
            if after.is_none() {
                engine.runs[0].and_state.as_mut().unwrap().after = None;
                engine.restore_read_ahead(None);
            }
            engine.resume_after_restore();
            assert_eq!(takes_after(&engine), [after]);
            engine.process(&keyed("B", "x", 40));
            let taken = engine.runs.iter().map(|run| run.stack.len());
            let expected = if after.is_some() { [1, 2] } else { [2, 0] };
            assert_eq!(taken.collect::<Vec<_>>(), expected);
        }
    }

    fn keyed(event_type: &str, key: &str, secs: i64) -> varpulis_core::Event {
        let mut event = varpulis_core::Event::new(event_type).with_field("k", key);
        event.timestamp = DateTime::<Utc>::from_timestamp(1_790_000_000 + secs, 0).unwrap();
        event
    }

    fn a_then_b_within_a_minute() -> SaseEngine {
        use crate::builder::PatternBuilder;
        SaseEngine::new(PatternBuilder::within(
            PatternBuilder::seq(vec![
                PatternBuilder::event_as("A", "a"),
                PatternBuilder::event("B"),
            ]),
            Duration::from_mins(1),
        ))
        .with_partition_by("k".to_string())
    }

    #[test]
    fn a_time_it_could_not_read_moves_no_watermark() {
        // A first event with no usable time is left at its arrival, here a
        // day after the replay. Were the watermark to follow it, x's run
        // would expire before its B.
        let mut engine = a_then_b_within_a_minute();
        let mut lead = keyed("A", "lead", 86_400);
        lead.data.insert(
            Arc::from(varpulis_core::event_time::TIME_UNREADABLE_FIELD),
            varpulis_core::Value::Bool(true),
        );
        assert!(engine.process(&lead).is_empty());
        assert_eq!(engine.watermark(), None);
        assert!(engine.process(&keyed("A", "x", 0)).is_empty());
        assert_eq!(engine.process(&keyed("B", "x", 30)).len(), 1);
    }

    #[test]
    fn a_partition_whose_runs_completed_leaves_the_map() {
        // The watermark sweep does not visit every partition, so a
        // partition emptied by its own events must go when they empty it.
        let mut engine = a_then_b_within_a_minute();
        for i in 0..100 {
            let key = format!("key-{i}");
            let _ = engine.process(&keyed("A", &key, i));
            assert_eq!(engine.process(&keyed("B", &key, i)).len(), 1);
        }
        assert_eq!(engine.stats().partitions, 0);
    }

    #[test]
    fn the_deadline_index_does_not_outgrow_the_runs() {
        // Runs that complete long before their deadline leave no entry
        // behind.
        use crate::builder::PatternBuilder;
        let mut engine = SaseEngine::new(PatternBuilder::within(
            PatternBuilder::seq(vec![
                PatternBuilder::event_as("A", "a"),
                PatternBuilder::event("B"),
            ]),
            Duration::from_hours(24),
        ))
        .with_partition_by("k".to_string());
        for i in 0..20_000 {
            let key = format!("key-{i}");
            let _ = engine.process(&keyed("A", &key, i));
            assert_eq!(engine.process(&keyed("B", &key, i)).len(), 1);
        }
        assert_eq!(engine.stats().partitions, 0);
        assert_eq!(engine.partition_deadlines.len(), 0, "for no open run");
    }

    #[test]
    fn a_partition_whose_runs_expired_leaves_the_map() {
        let at = |secs: i64| DateTime::<Utc>::from_timestamp(1_790_000_000 + secs, 0).unwrap();
        let mut engine = a_then_b_within_a_minute();
        // Half the keys open at 0 s (due at 60 s), half at 30 s (due at 90 s).
        for i in 0..100 {
            let _ = engine.process(&keyed(
                "A",
                &format!("key-{i}"),
                if i < 50 { 0 } else { 30 },
            ));
        }
        assert_eq!(engine.stats().partitions, 100);
        let _ = engine.advance_watermark(at(61));
        assert_eq!(engine.stats().partitions, 50);
        let _ = engine.advance_watermark(at(91));
        assert_eq!(engine.stats().partitions, 0);
    }
}
