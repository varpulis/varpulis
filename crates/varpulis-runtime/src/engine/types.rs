//! Type definitions for the Varpulis engine
//!
//! This module contains all the structs, enums and type definitions used by the engine.

use std::borrow::Cow;
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use indexmap::IndexMap;
use rustc_hash::{FxHashMap, FxHashSet};
use varpulis_core::ast::{ConfigValue, Expr, SasePatternExpr};
use varpulis_core::{PartitionKey, Value};

use super::budget::ran_out;
use super::evaluator::walks::key_of;
use crate::aggregation::Aggregator;
use crate::event::SharedEvent;
use crate::field_names::StepNames;
use crate::join::JoinBuffer;
use crate::sase::SaseEngine;
use crate::window::{
    CountWindow, EventTimeWindow, Filled, PartitionedSessionWindow, PartitionedSlidingWindow,
    PartitionedTumblingWindow, SessionWindow, SlidingCountWindow, SlidingWindow, TumblingWindow,
    WindowEnd,
};

// =============================================================================
// Public Types (exported from crate)
// =============================================================================

/// Configuration block parsed from VPL
#[derive(Debug, Clone)]
pub struct EngineConfig {
    pub name: String,
    pub values: HashMap<String, ConfigValue>,
}

/// User-defined function, its types as its calls read them: one that holds a
/// `float` has a name of the engine's own, and any other is `Any`, or `None`
/// for the result and in the body.
#[derive(Debug, Clone)]
pub struct UserFunction {
    pub name: String,
    pub params: Vec<(String, varpulis_core::Type)>, // (name, type)
    pub return_type: Option<varpulis_core::Type>,
    pub body: Vec<varpulis_core::span::Spanned<varpulis_core::Stmt>>,
}

/// Engine performance metrics
#[derive(Debug, Clone)]
pub struct EngineMetrics {
    pub events_processed: u64,
    pub output_events_emitted: u64,
    pub streams_count: usize,
}

/// What an engine has let go of without an error, counted since it was built.
///
/// Each number is a detection the engine may have missed, so a host
/// publishes them: before these counters, every one of them was silent.
///
/// On an [`crate::Engine`], the run counters, `and_events_evicted` and
/// `sequence_steps_out_of_order` are part of a checkpoint and restoring one
/// sets them to the checkpoint's values, while `filters_without_value`,
/// `closure_events_unasked` and `late_runs_cut` are not and keep counting.
/// `varpulis-engine`'s `Program::losses` evens this out: there all of them count
/// since the `Program` was built, whatever is restored.
///
/// In event time, a program restored from a snapshot goes on as the
/// program that never stopped: each later event adds the same to each
/// counter, and gives the same results in the same order, whether the
/// program was just compiled or went on past the snapshot. Where the budget
/// of an event runs out, it can do so at another run in each of the two, and
/// each counts the cut. Where a pattern holds its maximum of runs, the restored
/// program can let go of others, and fewer count in `runs_dropped`: how far
/// behind each type comes, and which runs made room before the snapshot, are not
/// in it. This holds for the snapshots this version writes,
/// which keep the times of sequences, windows and joins to the nanosecond.
/// One written by an earlier version keeps some of them to the millisecond,
/// and a restore from it can take, refuse or order otherwise the events of
/// one millisecond. Sequences under processing time
/// (`VARPULIS_SASE_TIME=processing`) follow the wall clock, which goes on
/// while a program is stopped, and are left out.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct LossCounters {
    /// Pattern runs that were never opened because the pattern already held
    /// its maximum of concurrent runs (see [`crate::Engine::set_max_runs`]),
    /// and runs that were let go of there. Each is a match the pattern may not
    /// have found: the maximum is what to raise.
    ///
    /// Room is made by the runs that nothing can complete any more, which do not
    /// count, then by those past their deadline whose next event is not on its
    /// way: its type is in time, or has been read over half of the `within`
    /// already. Such a run counts once an event of a type that it waits for comes
    /// that is stamped between its start and its deadline, with the others that
    /// left with it (for an `and` that opens the pattern, whose events come in
    /// any order, from its `within` before its start). One that only the lag of its own events kept open counts as it leaves.
    /// So does one that is awaited, where the runs past their deadline are more
    /// than the maximum over all the keys of a `.partition_by()`.
    pub runs_dropped: u64,
    /// Open pattern runs closed early to make room for a new one: under
    /// `.latest()`, the first to have begun of those that wait for the same step,
    /// since an event that completes them all is for the last; and under an
    /// eviction backpressure strategy. A pattern without either refuses the new
    /// run instead (`runs_dropped`).
    pub runs_evicted: u64,
    /// Events a join let go of while a match could still take them. It holds
    /// at most 1,000 events of a key for each of its sources: past them, it
    /// lets go of the first it took for each one it takes. A match that one
    /// would have been in takes another event of its source, or is not
    /// found.
    ///
    /// Counted once per event at each join, on an event and at a restore. An
    /// event that the join's clocks have passed, which no event to come can
    /// match, is not counted when the join lets go of it.
    pub join_events_evicted: u64,
    /// Events an `and` let go of while an operand could still take them. An
    /// event of an operand that reads a sibling (`B where id == a.id` beside
    /// `A as a`) waits for it in each run it may be in the match of, and a run
    /// holds at most 20 that wait: past them it lets go of the oldest for each
    /// one it takes, but for the one that opened it. The match that one would
    /// have been in takes another event of its operand, or is not found.
    ///
    /// Counted once for each event that finds a run full, at each stream that
    /// reads the pattern, however many of its runs let one go. An event of
    /// another key does not wait, and is not counted.
    pub and_events_evicted: u64,
    /// Events discarded because a condition had no true/false value: a
    /// missing field, a type mismatch, a failed call. The event was treated
    /// as not matching.
    ///
    /// Counted for each event a `.where()`, a `.having()` or a `.pattern()`
    /// matcher discarded, and for each event a sequence step's condition (a
    /// `where` on a step, a `-> NOT` step, a `.not()`) could not judge for a
    /// run waiting there, once however many runs it was offered to. A step
    /// reads first, once per event and before any run, the parts of its
    /// condition that read the event alone (they name no earlier step and call
    /// only builtin functions), in the order written. It reads them whenever a
    /// run waits at the step, even when every run waiting hides the event
    /// (stamped before a run's latest event). An absence reads them whenever a
    /// run watches it, and a `.not()` whenever the sequence holds a run; an
    /// operand of an `and` reads them as the event comes, also when the rest
    /// waits for a sibling. In a partitioned sequence, these are the runs of
    /// the event's partition. A run in a closure waits at the closure and at
    /// the step after it, and a run before an `or` waits at each alternative it
    /// is still open to: each of these steps reads its parts that read the
    /// event alone, and they count, even when another of them takes the event.
    /// A step after the first, an absence or a `.not()` that has no run to read
    /// for reads nothing and counts nothing. Each run then reads its equalities
    /// with fields of earlier events (those the steps before it took, named by
    /// their aliases), then its other comparisons with them, then the rest, up
    /// to the first part that does not hold or has no value. An event counts
    /// when a part read once per event has no value on it, or when a comparison
    /// a run reads has none, even if a part of the rest would reject it. Every
    /// run that would read a comparison without a value is offered the event,
    /// so, while the input event's budget lasts, the count does not depend on
    /// how many runs wait, nor on how the engine finds them. A step that names
    /// a stream which only filters takes the events that the stream lets
    /// through, and leaves to it the count of those it cannot judge. As
    /// [`LossCounters::calls_cut`], it counts judgments per operator, so one
    /// event can count at several operators.
    ///
    /// A partitioned window or aggregate, and a join, count here each event
    /// they drop for want of its key field, one that the window of a snapshot
    /// holds without it included, and one whose key was cut
    /// ([`LossCounters::calls_cut`]). A join counts too each event a restore
    /// drops as its field gives no key, nor the text the snapshot filed it
    /// under.
    pub filters_without_value: u64,
    /// Periods of a `timer()` that passed without firing because its clock
    /// jumped past more than one deadline at once: the timer fired once, for
    /// the latest of them, and skipped the others. Counted by
    /// `varpulis-engine`'s `Program`, which fires the timers; an
    /// [`crate::Engine`] fires none and leaves it at 0.
    pub timer_periods_skipped: u64,
    /// Events an evaluation was cut for: a user-function call in it nested
    /// deeper than the runtime's limit (`MAX_CALL_DEPTH`: 256 calls, 64 in
    /// WebAssembly), it went past its budget of steps or bytes
    /// ([`crate::EvalBudget`]) or past what the budget of the input event that
    /// caused it had left (ADR-009), or a list or map it built nested deeper
    /// than [`crate::MAX_VALUE_DEPTH`] levels. A `.where()` or a `.pattern()`
    /// matcher that dropped its events, an `.emit()` or a `.process()` that
    /// emitted nothing, a sequence step's condition that matched nothing, an
    /// alert not logged, an event a `.to()` did not give the host as its topic
    /// was cut, a `.print()` value and each after it in its line, or
    /// a `.log()` text, written as `null`; an event whose key, a list, a map
    /// or a long text, took more to hash than there was left, which the
    /// operator dropped as one without a key; a `count_distinct` left out of
    /// its result for the same reason. The whole evaluation fails, not only
    /// the part that was cut, so no `coalesce` or `is_null` turns it into a
    /// value. A line in the log says why, at most every ten seconds per thread.
    ///
    /// It counts too each event the engine did not copy because the copy
    /// went past the bytes its input event had left (ADR-009): an event a
    /// stream passes on under its own name, the output's copy of an event
    /// that something else still holds when it goes out (the stream's input,
    /// a window, a pattern's run, another `.to()`), the copy a `.score()`
    /// makes, the copy a side output takes. That event goes no further. So
    /// does an event stopped after more streams than the program has, on a
    /// circle that the load refuses.
    ///
    /// And it counts each match, of a pattern or of a join, that its input
    /// event could not pay for: one that is not made, or that does not go out,
    /// into a window, a pattern or a join below. What follows the pattern does
    /// not see one that is not made, and the pattern goes on as after any
    /// other. Once the input event has no steps left, each match that it still
    /// completes counts.
    ///
    /// Counted once per event per operator, however many evaluations the
    /// operator made for it: one per run a sequence offered the event to,
    /// one per field of an `.emit()` or a `.select()`.
    ///
    /// This counter and [`LossCounters::filters_without_value`] count
    /// judgments, one per event at each operator that judged it: an event
    /// that the `.where()` of two streams cannot judge counts twice.
    pub calls_cut: u64,
    /// Values left out because their expression had none: each field an
    /// `.emit()`, a `.select()` or an `emit` statement of a `.process()`
    /// function left out, each key a map literal left out
    /// (`{"a": missing, "b": 1}` is `{"b": 1}`), each event an aggregate
    /// skipped because the expression it aggregates had no value on it
    /// (`max(x ** 2)` on an `x` whose square is past the 64-bit integers),
    /// and each aggregate a window left out of its result because it is past
    /// the floats or has no value (`sum(x)` over two readings of 1e308, and
    /// `1.0 / sum(x)` with it).
    ///
    /// It counts in the stream whose operator evaluated the expression,
    /// whatever that operator is: a `.where()`, a `.having()`, a sequence
    /// step's condition, a `.pattern()` matcher, a `merge()` source's
    /// `.where()`. A step's condition counts a value it leaves out in the
    /// order the step reads its parts (see
    /// [`LossCounters::filters_without_value`]): once per event in a part that
    /// reads the event alone, which the step reads once per event before any
    /// run whenever a run waits there, even one that hides the event, and once
    /// for each run that reads any other part that leaves it out. A run in a
    /// closure waits at the closure and at the step after it, and a run before
    /// an `or` waits at each alternative it is still open to: the parts read
    /// once of each of these steps count, even when another of them takes the
    /// event. A part read after the comparisons with earlier events counts
    /// only for the runs whose comparisons hold. While the input event's
    /// budget lasts, the count does not depend on how the engine finds the
    /// runs, with the predicate index or without.
    ///
    /// The causes are those of a condition without a value: a field the
    /// event does not carry, a division by zero, an integer past 64 bits, a
    /// float past the floats or not a number (`1.0e200 * 1.0e200`,
    /// `sqrt(-1.0)`), a duration below zero or past 292 years, a float
    /// read as an integer that is not finite or is past 64 bits (a slice
    /// or a range bound), a position outside a list (`get(xs, 5)` on five
    /// elements), a call that fails, an `if` whose condition has no value.
    /// An aggregate of a bare field (`sum(x)`) reads the events that carry
    /// it and counts none. A field whose call was cut is counted in
    /// [`LossCounters::calls_cut`] alone.
    ///
    /// Counted once per value at each operator that leaves it out: a
    /// `.select()` field that a later `.emit()` reads again counts at
    /// both, and an event in two sliding windows at each aggregate that
    /// skips it.
    ///
    /// It counts too the fields a pattern's match leaves out of the maps it
    /// builds of the events it took, which `first(a)`, `last(a)`, `a[i]`
    /// and `collect(a.f)` read. So that no value the engine builds nests
    /// past [`crate::MAX_VALUE_DEPTH`] levels, a field nests at most 63
    /// levels in the map of `first(a)` or `last(a)`, and 62 in a map of
    /// `a[i]`, which `collect(a.f)` reads too. A deeper one is left out:
    /// reading it there has no value, and `collect(a.f)` leaves it out of
    /// its list, while `a.f` reads it on the match. A field counts once for
    /// each event the match took, when a map the match builds of that event
    /// leaves it out, whether an event or time completed the match.
    pub values_left_out: u64,
    /// Events a `.to()` did not give the host because the topic it computes
    /// had no value on them: a field the event does not carry, or that holds
    /// null, a list, a map, a timestamp or a duration, and in a concatenation
    /// anything but a string. Each is an output that goes nowhere; the
    /// operators after the `.to()` and the streams below read that event all
    /// the same.
    ///
    /// Counted once per event at each `.to()` that does not give it. An event
    /// whose topic was cut counts in [`LossCounters::calls_cut`] alone.
    pub outputs_without_topic: u64,
    /// Statements of a function body that decided on a value they lacked, a
    /// `.process()` function's included, once each time:
    ///
    /// - an `if` or `elif` condition that does not hold for want of a value,
    ///   read as a `.where()` reads it: it is not `true` or `false`, or it is
    ///   `false` because a part of an `and` or an `or` has none. The next
    ///   `elif` whose condition holds, or the `else` block, runs;
    /// - a `while` condition the same way: the loop stops;
    /// - a `for` over a range whose bound has no value as an integer (`0..n`
    ///   with `n` missing, `null`, not a number or past the 64-bit integers),
    ///   or over a value that is not a list, a map or an integer: it runs no
    ///   pass;
    /// - a `:=` whose value has none: the variable keeps its value;
    /// - a `var`, a `let` or a `const` whose value has none: the name keeps
    ///   what it held (a parameter of that name, what an earlier pass of a
    ///   loop gave it) or, holding nothing, reads the event's field of that
    ///   name. A `var` or a `let` in a lambda's block (`x => { var y = ... }`)
    ///   counts the same.
    ///
    /// An argument without a value reaches a function as `null`, so a
    /// condition or a loop on that parameter counts here. Each statement
    /// counts each time it decides so: an `if` whose condition has no value
    /// at each of three passes of a loop counts three. A `return` of an
    /// expression without a value, and an expression statement whose value
    /// is not used, count nothing here: a call without a value is counted
    /// where it goes, in [`LossCounters::values_left_out`] or
    /// [`LossCounters::filters_without_value`]. A statement whose evaluation
    /// was cut counts in [`LossCounters::calls_cut`] alone.
    ///
    /// It counts in the stream whose operator called the function, whatever
    /// that operator is (a `.where()`, an `.emit()`, a `.process()`, an
    /// aggregate, a sequence step's condition), as
    /// [`LossCounters::values_left_out`] does. A step's condition reads a part
    /// that calls a function once for each run that reads it, and each read
    /// counts. The count covers the statements a stream's operators run: one
    /// that runs as the program loads, in a function that a top-level `var`,
    /// `let` or `:=` calls, counts nowhere.
    pub statements_without_value: u64,
    /// Events whose time fields (`@timestamp`, `timestamp`, `ts`, `UtcTime`,
    /// `TimeCreated`) gave no time in an accepted form, or that came in with
    /// `@time_unreadable: true`: each was placed at the latest time the
    /// engine had read of its type, else of any type, else left at its
    /// arrival time, and `timestamp` has no value on it. A restore counts
    /// each event the runs of its snapshot hold stamped outside the clocks'
    /// range, once however many runs hold it: a snapshot written before
    /// the engine read times only inside that range can hold one
    /// ([`crate::Engine::restore_checkpoint`]).
    pub times_unreadable: u64,
    /// Events whose time fields gave no time in an accepted form, and that
    /// took the time their host gave for them instead (a fallback time
    /// hint, `varpulis-engine`'s `Program::feed_json_with_time`). Each has
    /// a usable time, so it is not counted in
    /// [`LossCounters::times_unreadable`]; the time is only as right as the
    /// host's, and the fields need fixing. Counted by `varpulis-engine`'s
    /// `Program`, which takes the hint; an [`crate::Engine`] takes none and
    /// leaves it at 0.
    pub times_unreadable_replaced: u64,
    /// Events stamped more than a minute after they came: by a clock that is
    /// ahead, or in a field that is not when they happened. Each is read at its
    /// arrival, as one that is ahead by less is, which does not count. Only an
    /// event whose arrival is known counts: the one its host gives
    /// ([`crate::Engine::process_batch_sync_at`]), or, under an idle grace, when
    /// it was fed.
    pub times_ahead: u64,
    /// Events dropped for coming too late: by a stream that declares
    /// `.allowed_lateness()`, before it reads them, when they are stamped
    /// before its clock less that lateness (the other streams of their
    /// type read them); or at a time window (tumbling, sliding or session,
    /// partitioned or not), stamped before the end of a window it belongs
    /// to that has given its result, or opening a window whose end the
    /// clock had already passed. No window takes such an event. A count
    /// window takes every event. A join drops an event older than the
    /// latest time it had taken from the event's source less its window, or
    /// than the latest time it had taken from any source less twice its
    /// window: the event joins nothing, gives nothing in an outer join, is
    /// not held and moves no clock.
    ///
    /// Counted once per event at each place that drops it: at each stream
    /// whose lateness drops it, at a window or at a join. An event that the
    /// windows of two streams let go of counts at each of them. A late
    /// event routed to a side output is not counted.
    pub late_events: u64,
    /// Always 0: only a reload starts a stream over, and the engine has none.
    pub streams_reset: u64,
    /// Events a sequence's open run did not take because they are stamped
    /// before the latest event the run had taken, when the run could have
    /// taken them in a step: a `B` stamped before its run's `A` does not
    /// follow it. Such an event can still start a run, and be taken by a
    /// run whose latest event is not later than it, so a count here is a
    /// sign that events came out of order. Where the pattern holds what it
    /// has read, the run that begins with such an event, or one that comes
    /// behind it, finds what it is to follow; in the other forms a match may
    /// be missing.
    ///
    /// Counted once per event at each pattern that hid it, however many of
    /// its runs did. An event that a run hid only as an absence it is
    /// stamped before (`-> NOT C`, `.not(C)`), or that would have broken
    /// its `.strict()` contiguity, is not counted: the run is right to
    /// ignore it. A pattern under processing time hides nothing.
    pub sequence_steps_out_of_order: u64,
    /// Events and results a stream read without waiting for what was due
    /// before them, as many already waiting as may
    /// ([`crate::Engine::set_max_waiting`]). A stream reads what it is given
    /// in time order, so an event waits for the results that the streams
    /// above can still give with an earlier time: when the type that would
    /// bring them stays behind, up to 10,000 wait, unless the host set
    /// another number. Past it the stream reads them all, then each as it
    /// comes, until what it waited for moves on; a result that comes later is
    /// read after events it precedes, and a match, a join or a window can lack
    /// it. An outer join does not wait either then to give alone an event that
    /// such a result could match.
    ///
    /// Counted once per event at each stream that reads it so, and once per
    /// event that an outer join gives alone so.
    pub events_read_early: u64,
    /// Input events that a limit of an input cut ([`varpulis_core::limits`]):
    /// the fields of an object past the first 1,024, the end of a text past
    /// 262,144 bytes, the elements of a list past 10,000 or a value nested
    /// deeper than 32 levels did not come in, and what reads them reads less
    /// than what was sent. Counted once per event, whatever was cut from it.
    ///
    /// Counted by the JSON decoder
    /// ([`varpulis_core::decode::EventDecoder::inputs_cut`]):
    /// `varpulis-engine`'s `Program` gives the count of its `feed_json`, and
    /// `varpulis simulate` that of its event file. An [`crate::Engine`] is
    /// given events, not payloads, and leaves it at 0.
    pub inputs_cut: u64,
    /// Events that a closure (`all B as b`) took past the twenty that it lists, where a
    /// later step, an absence, a `.not()` or the `.where()` asks each event of the
    /// closure: such an event waits for nothing, and the match that it would have given
    /// does not come.
    ///
    /// Counted once per event at each stream whose pattern takes it so, however many of
    /// its runs did. A closure whose events all have the same answer counts none, nor
    /// does one under `.longest()` or `.subsets()`: its matches say in
    /// `_kleene_truncated` how many came past the list.
    pub closure_events_unasked: u64,
    /// Runs of a sequence that went on, or ended, without all that was to come to them,
    /// for want of room: their match can be missing, be one that an event forbids, or have
    /// other events than it should.
    ///
    /// A sequence whose steps each take one event, or are an `and` of such steps,
    /// keeps what it reads for a later step, or that an absence at its end forbids,
    /// until the sources of the steps before that one, and of the other operands of an
    /// `and`, have come to its time: about 100,000 events for a program, and 10,000 for
    /// a step or an operand. The bound is counted as each step takes an event, so
    /// where the types are read one after another several times that can be held.
    /// Past it the earliest leave. An event stamped before one that left opens or
    /// moves on a run that no longer finds it: its match takes a later event, or is
    /// not found, and an absence is reported though the event has come. It counts
    /// once for each such event that it takes, whether one that
    /// left was for that run or not. An event leaves uncounted once the sources of
    /// the steps before have come to its time: none of theirs can come before it.
    ///
    /// A run whose events came behind others of their type waits on past its deadline
    /// for as long, for an absence at the end of its pattern, or in a closure that ends
    /// it under `.longest()` or `.subsets()`. At the maximum of open runs, those with the
    /// earliest deadlines end for others; over all the keys of a `partition by`, no more
    /// than that maximum wait on. A run that ends so gives the match of its deadline
    /// then, though an event still to come could have forbidden it, or have been for its
    /// closure. It counts once.
    ///
    /// Past the events that it lists, a closure knows the last alone. Where one that comes
    /// late ends it, that last one leaves, and others that came after the late one can stay:
    /// its run counts at each such event, and at one that a step refuses there by what it
    /// reads of the closure. So does one whose closure ends at the event of its `until`, read
    /// late, where an event that a run has taken opens none (`.stnm()`, or a pattern that is
    /// one closure): what came after it is in no run.
    pub late_runs_cut: u64,
    /// Events that streams of the program read by another name than the one they took.
    ///
    /// A Windows event that names no type has two names: its own, `WinEvent5145`, and
    /// that of its log, `WindowsSecurity`. Where the program reads both, it takes its
    /// own, and the streams on the name of its log do not see it. A log with two names
    /// gives its events to the streams on one of them in the same way. To read the log
    /// whole, read it by its name everywhere, with a condition on `EventID`.
    ///
    /// Counted where a payload is given a name: `varpulis-engine`'s `Program` gives the
    /// count of its `read_json`, and `varpulis simulate` that of its event file. An
    /// [`crate::Engine`] is given events, and leaves it at 0.
    pub events_by_one_name: u64,
}

impl LossCounters {
    /// Every kind of loss, by the name of its field, with its count, zeros
    /// included, in the order of the fields.
    ///
    /// A host that reports each kind, as a metric label or a log line,
    /// takes the kinds from here: with a list of its own, a kind added
    /// later would be left out of its reports without a word.
    pub fn iter(&self) -> impl Iterator<Item = (&'static str, u64)> {
        // Every field, by name: a field added to the struct and not here
        // does not compile.
        let Self {
            runs_dropped,
            runs_evicted,
            join_events_evicted,
            and_events_evicted,
            filters_without_value,
            timer_periods_skipped,
            calls_cut,
            values_left_out,
            outputs_without_topic,
            statements_without_value,
            times_unreadable,
            times_unreadable_replaced,
            times_ahead,
            late_events,
            streams_reset,
            sequence_steps_out_of_order,
            events_read_early,
            inputs_cut,
            closure_events_unasked,
            late_runs_cut,
            events_by_one_name,
        } = *self;
        [
            ("runs_dropped", runs_dropped),
            ("runs_evicted", runs_evicted),
            ("join_events_evicted", join_events_evicted),
            ("and_events_evicted", and_events_evicted),
            ("filters_without_value", filters_without_value),
            ("timer_periods_skipped", timer_periods_skipped),
            ("calls_cut", calls_cut),
            ("values_left_out", values_left_out),
            ("outputs_without_topic", outputs_without_topic),
            ("statements_without_value", statements_without_value),
            ("times_unreadable", times_unreadable),
            ("times_unreadable_replaced", times_unreadable_replaced),
            ("times_ahead", times_ahead),
            ("late_events", late_events),
            ("streams_reset", streams_reset),
            ("sequence_steps_out_of_order", sequence_steps_out_of_order),
            ("events_read_early", events_read_early),
            ("inputs_cut", inputs_cut),
            ("closure_events_unasked", closure_events_unasked),
            ("late_runs_cut", late_runs_cut),
            ("events_by_one_name", events_by_one_name),
        ]
        .into_iter()
    }

    /// Each kind of `self` and `other` combined by `f`, kind by kind:
    /// `now.zip_with(base, u64::saturating_sub)` counts since `base`.
    #[must_use]
    pub fn zip_with(self, other: Self, mut f: impl FnMut(u64, u64) -> u64) -> Self {
        let Self {
            runs_dropped,
            runs_evicted,
            join_events_evicted,
            and_events_evicted,
            filters_without_value,
            timer_periods_skipped,
            calls_cut,
            values_left_out,
            outputs_without_topic,
            statements_without_value,
            times_unreadable,
            times_unreadable_replaced,
            times_ahead,
            late_events,
            streams_reset,
            sequence_steps_out_of_order,
            events_read_early,
            inputs_cut,
            closure_events_unasked,
            late_runs_cut,
            events_by_one_name,
        } = self;
        Self {
            runs_dropped: f(runs_dropped, other.runs_dropped),
            runs_evicted: f(runs_evicted, other.runs_evicted),
            join_events_evicted: f(join_events_evicted, other.join_events_evicted),
            and_events_evicted: f(and_events_evicted, other.and_events_evicted),
            filters_without_value: f(filters_without_value, other.filters_without_value),
            timer_periods_skipped: f(timer_periods_skipped, other.timer_periods_skipped),
            calls_cut: f(calls_cut, other.calls_cut),
            values_left_out: f(values_left_out, other.values_left_out),
            outputs_without_topic: f(outputs_without_topic, other.outputs_without_topic),
            statements_without_value: f(statements_without_value, other.statements_without_value),
            times_unreadable: f(times_unreadable, other.times_unreadable),
            times_unreadable_replaced: f(
                times_unreadable_replaced,
                other.times_unreadable_replaced,
            ),
            times_ahead: f(times_ahead, other.times_ahead),
            late_events: f(late_events, other.late_events),
            streams_reset: f(streams_reset, other.streams_reset),
            sequence_steps_out_of_order: f(
                sequence_steps_out_of_order,
                other.sequence_steps_out_of_order,
            ),
            events_read_early: f(events_read_early, other.events_read_early),
            inputs_cut: f(inputs_cut, other.inputs_cut),
            closure_events_unasked: f(closure_events_unasked, other.closure_events_unasked),
            late_runs_cut: f(late_runs_cut, other.late_runs_cut),
            events_by_one_name: f(events_by_one_name, other.events_by_one_name),
        }
    }
}

/// What a stream has yet to read ([`crate::Engine::waiting`]).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Waiting {
    /// The stream.
    pub stream: String,
    /// How many events and results wait for it to read them.
    pub events: usize,
    /// The time of the earliest of them.
    pub since: DateTime<Utc>,
    /// The type whose next events let it read on: of the types that what is
    /// due first goes by, the one whose clock is furthest behind, or one
    /// that has not been read yet. `None` below an outer join, where any later
    /// event can let it read on, and after a restore until the next event or
    /// tick.
    pub awaits: Option<String>,
}

/// Source connector binding from .from() declarations
#[derive(Debug, Clone)]
pub struct SourceBinding {
    pub connector_name: String,
    pub event_type: String,
    /// The topic the `.from()` names, else the one its connector declares:
    /// `None` when neither names one.
    pub topic_override: Option<String>,
    /// The other parameters of the `.from()` (e.g. client_id, qos), each as
    /// text: a string as it is, a number or a boolean as `to_string` writes
    /// it, and a duration or a list as the program writes it.
    pub extra_params: HashMap<String, String>,
}

/// Sink connector binding from a stream's `.to()` declaration: what an
/// embedding host needs to publish an event the `.to()` takes.
///
/// [`crate::Engine::sink_bindings`] gives one for each `.to()` of the
/// program, and `varpulis-engine`'s `Emit` the one its event goes by, which
/// then holds the topic of that event.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SinkBinding {
    /// The stream the `.to()` is written in.
    pub stream: String,
    /// The connector it names.
    pub connector_name: String,
    /// The topic the `.to()` names, else the one its connector declares:
    /// `None` when neither names one, for the host to decide. A topic the
    /// program computes for each event (`dynamic_topic`) is `None` in the
    /// list of the program's `.to()`s, whatever the connector declares, and
    /// the text computed for its event in an `Emit`.
    pub topic: Option<String>,
    /// Whether the program computes the topic for each event, from a field
    /// or a concatenation of strings and fields.
    pub dynamic_topic: bool,
    /// The other parameters of the `.to()` (e.g. qos, method), each as text,
    /// as [`SourceBinding::extra_params`] gives those of a `.from()`. The
    /// binding of each event shares them. A credential the program writes
    /// there is one of them, and `Debug` writes it.
    pub extra_params: Arc<HashMap<String, String>>,
}

/// Named SASE+ pattern definition
#[derive(Debug, Clone)]
pub struct NamedPattern {
    /// Pattern name
    pub name: String,
    /// SASE+ pattern expression (SEQ, AND, OR, NOT)
    pub expr: SasePatternExpr,
    /// Optional time constraint
    pub within: Option<Expr>,
    /// Optional partition key expression
    pub partition_by: Option<Expr>,
}

// =============================================================================
// Internal Types (crate-visible)
// =============================================================================

/// How a step, or a `.not()`, of a pattern reads the type it takes
/// (`varpulis_core::validate::filters`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Way {
    /// The type of the events it takes, a stream's name for the results of a
    /// stream.
    pub source: String,
    /// The stream it names, if that one only filters, by its place
    /// ([`StreamDefinition::declared`]). The way goes through it and those
    /// above it (`evaluator::through`): their `.watermark()`s hold the type
    /// back (`Engine::steps_behind`), and the `.allowed_lateness()` of the
    /// first drops an event for the step (`Engine::drop_late`).
    pub through: Option<usize>,
}

/// Runtime stream definition
#[allow(dead_code)]
pub struct StreamDefinition {
    pub name: String,
    /// Its place among the streams of the program, in the order they are
    /// declared: what decides between two streams at one instant when
    /// neither reads what the other gives (`Engine::upstream_first`).
    pub declared: usize,
    /// It takes turns while events come (`dispatch::Turns`): it has something
    /// to wait for, or is joined to a stream that has. A pass and an input
    /// event leave it out. Set at the end of the load.
    pub in_turns: bool,
    /// Cached `Arc<str>` of the stream name — avoids repeated `String→Arc<str>` conversions
    /// in the hot path (output event renaming, emit/sequence event construction).
    pub name_arc: Arc<str>,
    /// The types its results carry, in name order: its name, the type of
    /// its `.emit as`, or each type an `emit` names in the functions its
    /// last `.process()` calls ([`varpulis_core::validate::results`]). The
    /// streams below it read them. Set at load.
    pub carries: Box<[Arc<str>]>,
    /// Whether its results have their type as they are made: the events of
    /// its last `.process()`, which keep the types their `emit` names, or
    /// those of its `.emit()`. The end of its pipeline passes them on
    /// without giving them its name.
    pub keeps_types: bool,
    /// The way its results go out: `None` when they do not, the stream
    /// having no `.emit()`, no `.process()` and no `.to()`, or when its last
    /// `.to()` gives them as they pass. Set at load from its operators
    /// ([`super::output::place`]).
    pub gives: Option<Arc<super::output::Route>>,
    pub source: RuntimeSource,
    /// What the stream runs. A path that changes them places its
    /// `.aggregate()`s anew ([`Self::place_aggregates`]).
    pub operations: Vec<RuntimeOp>,
    /// The indices of its `.aggregate()`s among `operations`, in order: a
    /// time window that closes leaves its last instant on those after it
    /// (`dispatch::date_aggregates`). Derived from `operations` by
    /// [`Self::place_aggregates`].
    pub aggregates: Box<[usize]>,
    /// The aliases of its sequence that a condition of a step reads as the
    /// pattern's, whatever the event at hand carries
    /// ([`varpulis_core::validate::names::step_aliases`]). Set at load.
    pub step_aliases: Arc<[String]>,
    /// What its operators evaluate their expressions in
    /// (`at_load::context`). Set at load.
    pub context: crate::sequence::SequenceContext<'static>,
    /// SASE+ pattern matching engine (NFA-based, primary engine for sequences)
    pub sase_engine: Option<SaseEngine>,
    /// How the steps and the `.not()`s of its pattern read their types.
    /// Empty for a stream with no pattern.
    pub ways: Box<[Way]>,
    /// Join buffer for correlating events from multiple sources
    pub join_buffer: Option<JoinBuffer>,
    /// Mapping from event type to join source name (for join streams)
    pub event_type_to_source: FxHashMap<String, String>,
    /// Hamlet aggregator for trend aggregation mode
    pub hamlet_aggregator: Option<crate::hamlet::HamletAggregator>,
    /// Shared Hamlet aggregator reference (when multi-query sharing is active)
    pub shared_hamlet_ref: Option<Arc<std::sync::Mutex<crate::hamlet::HamletAggregator>>>,
    /// Events a `.where()` or `.having()` predicate let through as false
    /// because it had no true/false value: a missing field, a type mismatch,
    /// a failed call.
    pub filters_without_value: u64,
    /// Evaluations of this stream in which a user-function call was cut
    /// (see `evaluator::MAX_CALL_DEPTH`).
    pub calls_cut: u64,
    /// Values this stream left out because their expression had none (see
    /// [`LossCounters::values_left_out`]).
    pub values_left_out: u64,
    /// Events its `.to()`s did not give for want of a topic (see
    /// [`LossCounters::outputs_without_topic`]).
    pub outputs_without_topic: u64,
    /// Statements of the functions this stream's operators called that
    /// decided on a value they lacked (see
    /// [`LossCounters::statements_without_value`]).
    pub statements_without_value: u64,
}

impl StreamDefinition {
    /// The source of its join that the events of type `ty` come from.
    pub(super) fn join_source<'a>(&'a self, ty: &'a str) -> &'a str {
        self.event_type_to_source.get(ty).map_or(ty, String::as_str)
    }

    /// Place its `.aggregate()`s from its operations. Every path that
    /// changes `operations` calls it: the load and `Engine::add_filter`.
    pub fn place_aggregates(&mut self) {
        self.aggregates = aggregates_among(&self.operations).collect();
    }

    /// Whether its `.aggregate()`s are where its operations hold them, as
    /// [`Self::place_aggregates`] leaves them. A close checks it in a debug
    /// build.
    pub fn aggregates_in_place(&self) -> bool {
        aggregates_among(&self.operations).eq(self.aggregates.iter().copied())
    }
}

/// The indices of the `.aggregate()`s among `ops`, in order.
fn aggregates_among(ops: &[RuntimeOp]) -> impl Iterator<Item = usize> + '_ {
    ops.iter()
        .enumerate()
        .filter(|(_, op)| {
            matches!(
                op,
                RuntimeOp::Aggregate(_) | RuntimeOp::PartitionedAggregate(_)
            )
        })
        .map(|(i, _)| i)
}

/// Source of events for a stream
pub enum RuntimeSource {
    EventType(String),
    Stream(String),
    Join(Vec<String>),
    /// Merge multiple event types with optional filters
    Merge(Vec<MergeSource>),
    /// Periodic timer source
    Timer(TimerConfig),
}

impl RuntimeSource {
    /// Get a description of this source for logging
    pub fn describe(&self) -> String {
        match self {
            Self::EventType(t) => format!("event:{t}"),
            Self::Stream(s) => format!("stream:{s}"),
            Self::Join(sources) => format!("join:{}", sources.join(",")),
            Self::Merge(sources) => format!("merge:{} sources", sources.len()),
            Self::Timer(config) => {
                format!("timer:{}ms", config.interval_ns / 1_000_000)
            }
        }
    }
}

/// Configuration for a periodic timer source
pub struct TimerConfig {
    /// Interval between timer fires in nanoseconds
    pub interval_ns: u64,
    /// Optional initial delay before first fire in nanoseconds
    pub initial_delay_ns: Option<u64>,
    /// Event type name for timer events (e.g., "Timer_MyStream")
    pub timer_event_type: String,
}

/// A source in a merge construct with optional filter
pub struct MergeSource {
    pub event_type: String,
    pub filter: Option<varpulis_core::ast::Expr>,
}

/// What the match event of a pattern is built from, known at load.
#[derive(Debug)]
pub struct SequenceMatchConfig {
    /// Each step that has a name, in the pattern's order.
    pub steps: Box<[NamedStep]>,
    /// The key of the pattern's `.partition_by()`, which the match event
    /// carries under that name ([`key_field`]).
    pub key: Option<Arc<str>>,
    pub(super) names: MatchNames,
}

impl SequenceMatchConfig {
    /// The matches of one event offered to the pattern are over: a few of the
    /// names of their fields stay, for those to come
    /// ([`StepNames::keep_few`]).
    pub(super) fn keep_few_names(&mut self) {
        for step in &mut self.steps {
            step.fields.keep_few();
        }
    }
}

/// The names of the fields that a match has of its own, beside those of its
/// steps. Its engine has them to itself, and its matches share them.
#[derive(Debug)]
pub(super) struct MatchNames {
    pub stream: Arc<str>,
    pub duration: Arc<str>,
    pub count: Arc<str>,
    pub rate: Arc<str>,
    pub kleene_truncated: Arc<str>,
    pub enumeration_truncated: Arc<str>,
}

impl SequenceMatchConfig {
    /// For the pattern whose steps are named `aliases`, partitioned by `key`.
    /// `read_whole` are the names of which the program reads every event a
    /// step took ([`super::sequence_analysis::read_whole`]).
    pub fn new(aliases: &[String], read_whole: &FxHashSet<&str>, key: Option<&str>) -> Self {
        let step = |alias: &String| NamedStep {
            alias: alias.as_str().into(),
            fields: StepNames::new(alias),
            time: format!("{alias}_timestamp").into(),
            ty: format!("{alias}_event_type").into(),
            whole: read_whole.contains(alias.as_str()),
        };
        Self {
            steps: aliases.iter().map(step).collect(),
            key: key.and_then(key_field),
            names: MatchNames {
                stream: "stream".into(),
                duration: "match_duration_ms".into(),
                count: "match_count".into(),
                rate: "match_rate".into(),
                kleene_truncated: "_kleene_truncated".into(),
                enumeration_truncated: "_enumeration_truncated".into(),
            },
        }
    }
}

/// A step that has a name, and what a match has of it beside the fields of
/// its last event.
#[derive(Debug)]
pub struct NamedStep {
    pub alias: Arc<str>,
    /// `a_x` for the field `x` of its last event.
    pub(crate) fields: StepNames,
    /// `a_timestamp`, the field that holds the time of its last event.
    pub time: Arc<str>,
    /// `a_event_type`, the field that holds the type of its last event.
    pub ty: Arc<str>,
    /// Whether the match holds every event the step took, for the program
    /// reads more than the first, the last and how many.
    pub whole: bool,
}

/// The field a result by `key` carries its key under: the key's own name. A
/// key `timestamp` has none, as that name reads the time of the result.
pub(super) fn key_field(key: &str) -> Option<Arc<str>> {
    (key != "timestamp").then(|| Arc::from(key))
}

/// Runtime operations that can be applied to a stream
#[allow(dead_code)]
pub enum RuntimeOp {
    /// Filter with closure (for sequence filters with context)
    WhereClosure(Box<dyn Fn(&SharedEvent) -> bool + Send + Sync>),
    /// Filter with expression (evaluated at runtime with user functions)
    WhereExpr(varpulis_core::ast::Expr),
    /// Window with optional partition support
    Window(WindowType),
    /// Partitioned window - maintains separate windows per partition key (tumbling)
    PartitionedWindow(PartitionedWindowState),
    /// Partitioned sliding count window - maintains separate sliding windows per partition key
    PartitionedSlidingCountWindow(PartitionedSlidingCountWindowState),
    Aggregate(AggregatorState),
    /// Partitioned aggregate - maintains separate aggregators per partition key
    PartitionedAggregate(PartitionedAggregatorState),
    /// Having filter - filter aggregation results (post-aggregate filtering)
    Having(varpulis_core::ast::Expr),
    /// Select/projection with computed fields
    Select(SelectConfig),
    Emit(EmitConfig),
    /// Emit with expression evaluation for computed fields
    EmitExpr(EmitExprConfig),
    /// Print a line for each event on standard error
    Print(PrintConfig),
    /// Log with level
    Log(LogConfig),
    /// The matches of the stream's pattern, and what they are built from
    Sequence(SequenceMatchConfig),
    /// Pattern matching with lambda expression
    Pattern(PatternConfig),
    /// Process with expression: `.process(expr)` - evaluates for side effects (emit)
    Process(varpulis_core::ast::Expr),
    /// `.to(ConnectorName)`: the host sends that connector the events that
    /// reach it, which go on
    To(super::output::To),
    /// Trend aggregation via Hamlet engine (replaces Sequence for this stream)
    TrendAggregate(TrendAggregateConfig),
    /// ONNX model scoring: extract input fields, run inference, add output fields
    #[allow(dead_code)]
    Score(ScoreConfig),
    /// Log a message for each event: `.alert(message: "...")`
    Alert(AlertConfig),
}

impl RuntimeOp {
    /// Whether this op takes the events that come to it at once (the matches
    /// one event completes, or one moment) one at a time, each through what
    /// follows before the next: a count window, which gives a window on the
    /// event that fills it, and a `.pattern()` with no window before it,
    /// which sees each event alone.
    pub(super) const fn takes_one_at_a_time(&self) -> bool {
        match self {
            Self::Pattern(matcher) => !matcher.windowed,
            op => op.is_count_window(),
        }
    }

    /// Whether it keeps something from one event to the next, or from one
    /// moment to the next: a window, and `.trend_aggregate()`.
    pub(super) const fn keeps(&self) -> bool {
        match self {
            Self::Window(_)
            | Self::PartitionedWindow(_)
            | Self::PartitionedSlidingCountWindow(_)
            | Self::TrendAggregate(_) => true,
            Self::WhereClosure(_)
            | Self::WhereExpr(_)
            | Self::Aggregate(_)
            | Self::PartitionedAggregate(_)
            | Self::Having(_)
            | Self::Select(_)
            | Self::Emit(_)
            | Self::EmitExpr(_)
            | Self::Print(_)
            | Self::Log(_)
            | Self::Sequence(_)
            | Self::Pattern(_)
            | Self::Process(_)
            | Self::To(_)
            | Self::Score(_)
            | Self::Alert(_) => false,
        }
    }

    /// Whether this is a count window.
    pub(super) const fn is_count_window(&self) -> bool {
        matches!(
            self,
            Self::Window(WindowType::Count(_) | WindowType::SlidingCount(_))
                | Self::PartitionedWindow(_)
                | Self::PartitionedSlidingCountWindow(_)
        )
    }

    /// Return a short human-readable name for this operation.
    ///
    /// Used by the topology builder to create operation summaries.
    pub const fn summary_name(&self) -> &'static str {
        match self {
            Self::WhereClosure(_) => "Filter",
            Self::WhereExpr(_) => "Filter",
            Self::Window(_) => "Window",
            Self::PartitionedWindow(_) => "PartitionedWindow",
            Self::PartitionedSlidingCountWindow(_) => "PartitionedSlidingCountWindow",
            Self::Aggregate(_) => "Aggregate",
            Self::PartitionedAggregate(_) => "PartitionedAggregate",
            Self::Having(_) => "Having",
            Self::Select(_) => "Select",
            Self::Emit(_) => "Emit",
            Self::EmitExpr(_) => "EmitExpr",
            Self::Print(_) => "Print",
            Self::Log(_) => "Log",
            Self::Sequence(_) => "Sequence",
            Self::Pattern(_) => "Pattern",
            Self::Process(_) => "Process",
            Self::To(_) => "Sink",
            Self::TrendAggregate(_) => "TrendAggregate",
            Self::Score(_) => "Score",
            Self::Alert(_) => "Alert",
        }
    }
}

/// Configuration for trend aggregation via Hamlet engine
pub struct TrendAggregateConfig {
    /// Fields to compute: (output_alias, aggregate_function)
    pub fields: Vec<(String, crate::greta::GretaAggregate)>,
    /// Query ID in the Hamlet aggregator
    pub query_id: crate::greta::QueryId,
    /// Field-based aggregate info for runtime computation (sum/avg/min/max)
    pub field_aggregates: Vec<FieldAggregateInfo>,
    /// Maps type index (u16) to event type name (for count_events resolution)
    pub type_index_to_name: Vec<String>,
    /// Accumulated events across invocations (persists between execute_op calls)
    pub accumulated: Vec<SharedEvent>,
    /// Trend window in milliseconds (the WITHIN duration). `accumulated` is
    /// bounded to this event-time window so it cannot grow without limit.
    /// 0 means "no WITHIN clause": a defensive count cap applies instead.
    pub window_ms: u64,
}

/// Info for computing field-based aggregates at runtime.
/// Populated at compile time from `sum_trends(alias.field)` etc.
pub struct FieldAggregateInfo {
    /// Output alias in the emitted event (e.g., "total")
    pub output_alias: String,
    /// Aggregate function name: "sum", "avg", "min", "max"
    pub func: String,
    /// Event type to filter on (e.g., "sensor_reading")
    pub event_type: String,
    /// Field name to aggregate (e.g., "temperature")
    pub field_name: String,
}

/// Configuration for `.alert()`
pub struct AlertConfig {
    /// Optional message template with `{field}` interpolation
    pub message_template: Option<String>,
}

/// Configuration for ONNX model scoring
#[allow(dead_code)]
pub struct ScoreConfig {
    #[cfg(feature = "onnx")]
    pub model: std::sync::Arc<crate::scoring::OnnxModel>,
    pub input_fields: Vec<String>,
    pub output_fields: Vec<String>,
    pub batch_size: usize,
}

/// Configuration for select/projection operation
pub struct SelectConfig {
    /// Fields to include: (output_name, expression) with pre-interned names.
    pub fields: Vec<(std::sync::Arc<str>, varpulis_core::ast::Expr)>,
}

/// Result of processing a stream
#[derive(Default)]
pub struct StreamProcessResult {
    /// What goes out to the host, in order: the events its `.to()`s took,
    /// and its results when they go out.
    pub given: super::output::OutgoingEvents,
    /// The stream's results, for the streams that read it.
    pub output_events: Vec<SharedEvent>,
    /// How many results it had that no stream reads and that do not go out:
    /// they end with the stream.
    pub(super) unread: usize,
}

impl StreamProcessResult {
    /// What `next` gave, after what this one holds.
    pub(super) fn take(&mut self, next: Self) {
        self.given.extend(next.given);
        self.output_events.extend(next.output_events);
        self.unread += next.unread;
    }

    /// How many results the stream had.
    pub(super) fn results(&self) -> usize {
        self.output_events.len() + self.unread
    }
}

/// A count window per value of a key field, `.partition_by(<field>)`.
/// Two events share a key when `==` calls their values equal; an event
/// without the field joins no window, and is counted in `without_key`. A key
/// is held while its window holds an event.
pub struct PartitionedWindowState {
    pub partition_key: String,
    pub window_size: usize, // For count-based windows
    pub windows: FxHashMap<PartitionKey, CountWindow>,
    /// Events dropped for want of the key field.
    pub without_key: u64,
}

impl PartitionedWindowState {
    pub fn new(partition_key: String, window_size: usize) -> Self {
        Self {
            partition_key,
            window_size,
            windows: FxHashMap::default(),
            without_key: 0,
        }
    }

    /// [`CountWindow::put`] in the window of the key of `event`.
    pub(crate) fn put(&mut self, event: SharedEvent, by: u64) -> Option<Filled> {
        let Some(key) = key_of(&event, &self.partition_key) else {
            self.without_key += 1;
            return None;
        };

        let mut window = match self.windows.entry(key) {
            Entry::Occupied(entry) => entry,
            Entry::Vacant(entry) => entry.insert_entry(CountWindow::new(self.window_size)),
        };
        let given = window.get_mut().put(event, by);
        // A key whose window holds nothing is forgotten.
        if window.get().current_count() == 0 {
            window.remove();
        }
        given
    }
}

/// A sliding count window per value of a key field, keyed as
/// [`PartitionedWindowState`] is.
pub struct PartitionedSlidingCountWindowState {
    pub partition_key: String,
    pub window_size: usize,
    pub slide_size: usize,
    pub windows: FxHashMap<PartitionKey, SlidingCountWindow>,
    /// Events dropped for want of the key field.
    pub without_key: u64,
}

impl PartitionedSlidingCountWindowState {
    pub fn new(partition_key: String, window_size: usize, slide_size: usize) -> Self {
        Self {
            partition_key,
            window_size,
            slide_size,
            windows: FxHashMap::default(),
            without_key: 0,
        }
    }

    /// [`SlidingCountWindow::put`] in the window of the key of `event`.
    pub(crate) fn put(&mut self, event: SharedEvent, by: u64) -> Option<Filled> {
        let Some(key) = key_of(&event, &self.partition_key) else {
            self.without_key += 1;
            return None;
        };

        let window = self
            .windows
            .entry(key)
            .or_insert_with(|| SlidingCountWindow::new(self.window_size, self.slide_size));

        window.put(event, by)
    }
}

/// State for non-partitioned `.aggregate(...)`.
#[derive(Debug)]
pub struct AggregatorState {
    pub aggregator_template: Aggregator,
    /// While the pipeline runs what a time window gave as it closed, that
    /// window's last instant, which the aggregate gives its result: the
    /// close leaves it here for the run and takes it off after. `None` on
    /// every other run.
    pub(crate) last_instant: Option<chrono::DateTime<chrono::Utc>>,
}

impl AggregatorState {
    pub fn new(aggregator: Aggregator) -> Self {
        Self {
            aggregator_template: aggregator,
            last_instant: None,
        }
    }

    /// The aggregates of one window's events.
    pub fn apply(&mut self, events: &[SharedEvent]) -> IndexMap<String, Value> {
        self.aggregator_template.apply_shared(events)
    }
}

/// An aggregate per value of a key field.
///
/// `.partition_by(<field>)` before `.aggregate()`. Two events share a group
/// when `==` calls their keys equal ([`PartitionKey`]); an event without
/// the field joins no group, and is counted in `without_key`.
#[derive(Debug)]
pub struct PartitionedAggregatorState {
    pub partition_key: String,
    /// The name each result carries its key under ([`key_field`]).
    pub(crate) key_field: Option<Arc<str>>,
    pub aggregator_template: Aggregator,
    /// Events dropped for want of the key field.
    pub without_key: u64,
    /// While the pipeline runs what a time window gave as it closed, that
    /// window's last instant, which the aggregate gives its result: the
    /// close leaves it here for the run and takes it off after. `None` on
    /// every other run.
    pub(crate) last_instant: Option<chrono::DateTime<chrono::Utc>>,
}

impl PartitionedAggregatorState {
    pub fn new(partition_key: String, aggregator: Aggregator) -> Self {
        Self {
            key_field: key_field(&partition_key),
            partition_key,
            aggregator_template: aggregator,
            without_key: 0,
            last_instant: None,
        }
    }

    /// The aggregates of each key's events among one window's, with the key
    /// as the first of these events holds it: `7` and `7.0` are one key. The
    /// results come by key, in the order of [`PartitionKey`].
    pub fn apply(&mut self, events: &[SharedEvent]) -> Vec<(Value, IndexMap<String, Value>)> {
        self.by_key(events, Aggregator::apply_shared)
    }

    /// The keys of `events`, each with no aggregate: some of the window's
    /// events are missing ([`Aggregator::without_value`]).
    pub(super) fn without_value(
        &mut self,
        events: &[SharedEvent],
    ) -> Vec<(Value, IndexMap<String, Value>)> {
        self.by_key(events, |aggregator, _| aggregator.without_value())
    }

    /// What `give` gives of each key's events, as [`Self::apply`] groups
    /// them.
    fn by_key(
        &mut self,
        events: &[SharedEvent],
        give: impl Fn(&Aggregator, &[SharedEvent]) -> IndexMap<String, Value>,
    ) -> Vec<(Value, IndexMap<String, Value>)> {
        // The close of a partitioned window gives the events of one key:
        // nothing to group. A key that takes a walk is paid for below.
        let field = &self.partition_key;
        let first = events.first().and_then(|e| e.read(field));
        if let Some(first) = first.filter(|first| !first.is_walked()) {
            let key = PartitionKey::of(&first);
            if events[1..].iter().all(|e| key.is_read_on(e, field)) {
                let result = give(&self.aggregator_template, events);
                return vec![(first.into_owned(), result)];
            }
        }

        // Group events by partition key - use Arc::clone to avoid deep clones
        let mut partitions: FxHashMap<PartitionKey, (Value, Vec<SharedEvent>)> =
            FxHashMap::default();
        let before = ran_out();

        for event in events {
            match key_of(event, field) {
                Some(key) => partitions
                    .entry(key)
                    .or_insert_with(|| {
                        let held = event.read(field).map_or(Value::Null, Cow::into_owned);
                        (held, Vec::new())
                    })
                    .1
                    .push(Arc::clone(event)),
                None => self.without_key += 1,
            }
        }

        // A key cut for want of the input event's budget leaves its group
        // short of an event: no group then has a value.
        let whole = ran_out() == before;
        let mut partitions: Vec<_> = partitions.into_iter().collect();
        partitions.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let result = |events: &[SharedEvent]| {
            if whole {
                give(&self.aggregator_template, events)
            } else {
                self.aggregator_template.without_value()
            }
        };
        partitions
            .into_iter()
            .map(|(_, (key, events))| (key, result(&events)))
            .collect()
    }
}

/// Configuration for pattern matching
pub struct PatternConfig {
    pub matcher: varpulis_core::ast::Expr,
    /// A window comes before it in its stream: the events it sees are those
    /// of one window.
    pub windowed: bool,
}

/// Configuration for print operation
pub struct PrintConfig {
    pub exprs: Vec<varpulis_core::ast::Expr>,
}

/// Configuration for log operation
pub struct LogConfig {
    pub level: String,
    pub message: Option<String>,
    /// What it writes of the event; all its fields without one.
    pub data: Option<varpulis_core::ast::Expr>,
}

/// Types of windows supported
pub enum WindowType {
    Tumbling(TumblingWindow),
    Sliding(SlidingWindow),
    Count(CountWindow),
    SlidingCount(SlidingCountWindow),
    PartitionedTumbling(PartitionedTumblingWindow),
    PartitionedSliding(PartitionedSlidingWindow),
    Session(SessionWindow),
    PartitionedSession(PartitionedSessionWindow),
}

/// What the clocks do to a window. They do nothing to a count window.
impl WindowType {
    /// The span of event time a time window covers: its size, or a session
    /// window's gap; `None` for a count window. A tumbling or sliding window
    /// still open holds no event more than its size before its stream's
    /// clock.
    pub(super) fn span(&self) -> Option<Duration> {
        match self {
            Self::Tumbling(w) => Some(w.duration()),
            Self::Sliding(w) => Some(w.window_size()),
            Self::Session(w) => Some(w.gap()),
            Self::PartitionedTumbling(w) => Some(w.duration()),
            Self::PartitionedSliding(w) => Some(w.window_size()),
            Self::PartitionedSession(w) => Some(w.gap()),
            Self::Count(_) | Self::SlidingCount(_) => None,
        }
    }

    /// The clock at which a close takes something from it: its next window's
    /// end while it holds an event, or, per key, the next key's.
    pub(super) fn next_close(&self) -> Option<DateTime<Utc>> {
        match self {
            Self::Tumbling(w) => w.next_close(),
            Self::Sliding(w) => w.next_close(),
            Self::Session(w) => w.next_close(),
            Self::PartitionedTumbling(w) => w.next_close(),
            Self::PartitionedSliding(w) => w.next_close(),
            Self::PartitionedSession(w) => w.next_close(),
            Self::Count(_) | Self::SlidingCount(_) => None,
        }
    }

    /// Take the earliest of what event time `wm` has closed, `most` windows at
    /// most, onto `closes`: one entry per window and partition, each with
    /// where the window ends, the earliest first and by key at one end. The
    /// clock the window was last closed at moves to `wm`; in a `pass`, that of
    /// a session window per key moves once the event is read
    /// (`Engine::move_session_clocks`).
    pub(super) fn close_onto(
        &mut self,
        wm: DateTime<Utc>,
        pass: bool,
        closes: &mut Vec<(WindowEnd, Vec<SharedEvent>)>,
        most: usize,
    ) {
        match self {
            Self::Tumbling(w) => w.close_onto(wm, closes, most),
            Self::Sliding(w) => w.close_onto(wm, closes, most),
            Self::Session(w) => w.close_onto(wm, closes, most),
            Self::PartitionedTumbling(w) => w.close_onto(wm, closes, most),
            Self::PartitionedSliding(w) => w.close_onto(wm, closes, most),
            Self::PartitionedSession(w) if pass => w.take_closed_onto(wm, closes, most),
            Self::PartitionedSession(w) => w.close_onto(wm, closes, most),
            Self::Count(_) | Self::SlidingCount(_) => {}
        }
    }

    /// [`Self::close_onto`] of no window, in a pass.
    pub(super) fn move_clock(&mut self, wm: DateTime<Utc>) {
        match self {
            Self::Tumbling(w) => w.move_clock(wm),
            Self::Sliding(w) => w.move_clock(wm),
            Self::Session(w) => w.move_clock(wm),
            Self::PartitionedTumbling(w) => w.move_clock(wm),
            Self::PartitionedSliding(w) => w.move_clock(wm),
            Self::PartitionedSession(w) => w.put_off(wm),
            Self::Count(_) | Self::SlidingCount(_) => {}
        }
    }
}

/// Where one `.emit()` item's value comes from.
///
/// A quoted string and a field name are told apart at load, whatever the
/// event holds: `.emit(severity: "critical")` gives the text `critical`, and
/// `.emit(k: k)` gives the field `k`, or nothing where the event has none.
#[derive(Debug, Clone)]
pub enum EmitSource {
    /// `.emit(out: field)` — copy the named field. Absent field, absent output.
    Field(String),
    /// `.emit(out: "text")` — a literal, never a field lookup.
    Literal(varpulis_core::Value),
}

/// Configuration for simple emit operation
#[allow(dead_code)]
pub struct EmitConfig {
    /// (output_name, source). Output names are pre-interned `Arc<str>` so the
    /// per-event emit loop clones a pointer instead of re-allocating the key
    /// for every emitted event. With none, `.emit()`, each event is output as
    /// it is.
    pub fields: Vec<(std::sync::Arc<str>, EmitSource)>,
    /// `.emit as Alert(...)`: the type of the emitted events; the stream's
    /// name when `None`.
    pub event_type: Option<std::sync::Arc<str>>,
}

/// Configuration for emit with expressions
#[allow(dead_code)]
pub struct EmitExprConfig {
    /// (output_name, expression) with pre-interned output names.
    pub fields: Vec<(std::sync::Arc<str>, varpulis_core::ast::Expr)>,
    /// `.emit as Alert(...)`: the type of the emitted events; the stream's
    /// name when `None`.
    pub event_type: Option<std::sync::Arc<str>>,
}

/// Configuration for late data handling in watermark-based windowing.
#[allow(dead_code)]
pub struct LateDataConfig {
    /// How much lateness to tolerate beyond the watermark.
    /// Events arriving within this window after watermark advancement are still processed.
    pub allowed_lateness: chrono::Duration,
    /// Optional stream name to route late events that exceed allowed_lateness.
    /// If None, late events are dropped.
    pub side_output_stream: Option<String>,
}

#[cfg(test)]
mod aggregator_state_tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::aggregation::{Aggregator, Avg, Count, Max, Min, Sum};
    use crate::event::Event;

    /// An `apply` result sorted by key.
    fn normalise(
        results: Vec<(Value, IndexMap<String, Value>)>,
    ) -> BTreeMap<PartitionKey, BTreeMap<String, Value>> {
        results
            .into_iter()
            .map(|(k, inner)| (PartitionKey::from_value(k), inner.into_iter().collect()))
            .collect()
    }

    /// Build a state freshly configured with sum/avg/min/max/count on `value`.
    fn make_state() -> PartitionedAggregatorState {
        PartitionedAggregatorState::new(
            "device_id".to_string(),
            Aggregator::new()
                .add("s", Box::new(Sum), Some("value".to_string()))
                .add("a", Box::new(Avg), Some("value".to_string()))
                .add("mn", Box::new(Min), Some("value".to_string()))
                .add("mx", Box::new(Max), Some("value".to_string()))
                .add("c", Box::new(Count), None),
        )
    }

    /// Build a non-partitioned `AggregatorState` with sum/avg/min/max/count on `value`.
    fn make_np_state() -> AggregatorState {
        AggregatorState::new(
            Aggregator::new()
                .add("s", Box::new(Sum), Some("value".to_string()))
                .add("a", Box::new(Avg), Some("value".to_string()))
                .add("mn", Box::new(Min), Some("value".to_string()))
                .add("mx", Box::new(Max), Some("value".to_string()))
                .add("c", Box::new(Count), None),
        )
    }

    /// 40 readings of `value`, the first `first` and the others `rest`,
    /// every one keyed `device_id: key(i)`.
    fn readings(
        first: Option<Value>,
        rest: Value,
        key: impl Fn(usize) -> Value,
    ) -> Vec<SharedEvent> {
        (0..40)
            .map(|i| {
                let mut event = Event::new("Reading").with_field("device_id", key(i));
                let value = if i == 0 {
                    first.clone()
                } else {
                    Some(rest.clone())
                };
                if let Some(value) = value {
                    event = event.with_field("value", value);
                }
                Arc::new(event)
            })
            .collect()
    }

    #[test]
    fn handles_nan_values() {
        // NaN among the values: sum, avg, min and max each skip it and
        // count it (M22).
        use crate::engine::evaluator::values_left_out;
        let mut events = Vec::new();
        for i in 0..200 {
            let v = if i % 10 == 0 { f64::NAN } else { i as f64 };
            events.push(Arc::new(
                Event::new("Reading")
                    .with_field("device_id", Value::Str(format!("d{}", i % 4).into()))
                    .with_field("value", Value::Float(v)),
            ));
        }
        let before = values_left_out();
        let out = normalise(make_state().apply(&events));
        assert_eq!(values_left_out() - before, 20 * 4);
        assert_eq!(out.len(), 4);
        // d0: the readings 0, 4, .. 196, less the ten that are NaN.
        let d0 = PartitionKey::of(&Value::str("d0"));
        assert_eq!(out[&d0]["s"], Value::Float(4000.0));
        assert_eq!(out[&d0]["c"], Value::Int(50));
    }

    #[test]
    fn empty_input_is_empty_output() {
        let events: Vec<SharedEvent> = vec![];
        let out = make_state().apply(&events);
        assert!(out.is_empty());
    }

    #[test]
    fn np_handles_nan_values() {
        // As `handles_nan_values`, with one group.
        use crate::engine::evaluator::values_left_out;
        let mut events = Vec::new();
        for i in 0..500 {
            let v = if i % 10 == 0 { f64::NAN } else { i as f64 };
            events.push(Arc::new(
                Event::new("Reading").with_field("value", Value::Float(v)),
            ));
        }
        let before = values_left_out();
        let out = make_np_state().apply(&events);
        assert_eq!(values_left_out() - before, 50 * 4);
        // 0 + 1 + .. + 499, less the multiples of ten.
        assert_eq!(out.get("s"), Some(&Value::Float(112_500.0)));
        assert_eq!(out.get("c"), Some(&Value::Int(500)));
    }

    /// 40 readings of 1e308: their sum and their average are past the
    /// floats. Both are left out of the result and counted; `min`, `max` and
    /// `count` stay.
    #[test]
    fn np_a_sum_past_the_floats_is_left_out() {
        use crate::engine::evaluator::values_left_out;
        let events: Vec<SharedEvent> = (0..40)
            .map(|_| Arc::new(Event::new("Reading").with_field("value", Value::Float(1e308))))
            .collect();
        let before = values_left_out();
        let out = make_np_state().apply(&events);
        assert_eq!(values_left_out() - before, 2);
        assert!(!out.contains_key("s") && !out.contains_key("a"), "{out:?}");
        assert_eq!(out.get("mx"), Some(&Value::Float(1e308)));
        assert_eq!(out.get("c"), Some(&Value::Int(40)));
    }

    /// As above, in two groups of 20: each group's sum and average are left
    /// out and counted.
    #[test]
    fn a_sum_past_the_floats_is_left_out_of_each_group() {
        use crate::engine::evaluator::values_left_out;
        let events: Vec<SharedEvent> = (0..40)
            .map(|i| {
                Arc::new(
                    Event::new("Reading")
                        .with_field("device_id", Value::Str(format!("d{}", i % 2).into()))
                        .with_field("value", Value::Float(1e308)),
                )
            })
            .collect();
        let before = values_left_out();
        let out = normalise(make_state().apply(&events));
        assert_eq!(values_left_out() - before, 4);
        assert_eq!(out.len(), 2);
        for group in out.values() {
            assert!(
                !group.contains_key("s") && !group.contains_key("a"),
                "{group:?}"
            );
            assert_eq!(group.get("c"), Some(&Value::Int(20)));
        }
    }

    /// Ints and floats in one field are both read; a first reading without
    /// the field, or with a string, leaves the others their sum.
    #[test]
    fn a_sum_reads_every_number_of_a_mixed_field() {
        let device = |i: usize| Value::str(if i.is_multiple_of(2) { "d0" } else { "d1" });
        let cases = [
            (Some(Value::Int(1)), Value::Float(1.5), 59.5, 29.5, 30.0),
            (None, Value::Float(1.5), 58.5, 28.5, 30.0),
            (Some(Value::str("x")), Value::Float(1.5), 58.5, 28.5, 30.0),
            (Some(Value::Int(1)), Value::Int(2), 79.0, 39.0, 40.0),
            (Some(Value::Float(0.5)), Value::Int(2), 78.5, 38.5, 40.0),
        ];
        for (first, rest, all, d0, d1) in cases {
            let events = readings(first.clone(), rest, device);
            let out = make_np_state().apply(&events);
            assert_eq!(out.get("s"), Some(&Value::Float(all)), "{first:?}");
            let groups = make_state().apply(&events);
            assert_eq!(groups[0].1["s"], Value::Float(d0), "{first:?}");
            assert_eq!(groups[1].1["s"], Value::Float(d1), "{first:?}");
        }
    }

    /// A NaN, or a string among floats, is passed over and counted in
    /// `values_left_out` (M22). An event without the field, or with null, is
    /// passed over in silence.
    #[test]
    fn a_value_that_is_no_number_is_counted() {
        use crate::engine::evaluator::values_left_out;
        let device = |i: usize| Value::str(if i.is_multiple_of(2) { "d0" } else { "d1" });
        let with_fifth = |value: Option<Value>| {
            let mut events = readings(Some(Value::Float(0.5)), Value::Float(1.5), device);
            let mut fifth = Event::new("Reading").with_field("device_id", device(5));
            if let Some(value) = value {
                fifth = fifth.with_field("value", value);
            }
            events[5] = Arc::new(fifth);
            events
        };
        for skipped in [Value::Float(f64::NAN), Value::str("x")] {
            let events = with_fifth(Some(skipped.clone()));
            // Sum, avg, min and max each skip it, and count it.
            let before = values_left_out();
            let result = make_np_state().apply(&events);
            assert_eq!(values_left_out() - before, 4, "{skipped:?}");
            assert_eq!(result.get("s"), Some(&Value::Float(0.5 + 1.5 * 38.0)));
        }
        for passed in [None, Some(Value::Null)] {
            let events = with_fifth(passed.clone());
            let before = values_left_out();
            let result = make_np_state().apply(&events);
            assert_eq!(values_left_out(), before, "{passed:?}");
            assert_eq!(result.get("s"), Some(&Value::Float(0.5 + 1.5 * 38.0)));
        }
        // A group of no number has a null sum.
        let mut events = readings(Some(Value::Float(0.5)), Value::Float(1.5), device);
        events.push(Arc::new(
            Event::new("Reading").with_field("device_id", Value::str("d2")),
        ));
        let groups = make_state().apply(&events);
        assert_eq!(groups[2].1.get("s"), Some(&Value::Null));
    }

    /// `7` and `"7"` are two keys, as are `7.0` and `7.5`; an event without
    /// the key field joins no group and is counted.
    #[test]
    fn keys_of_two_kinds_are_two_groups() {
        let mixed = |i: usize| {
            if i.is_multiple_of(2) {
                Value::Int(7)
            } else {
                Value::str("7")
            }
        };
        let floats = |i: usize| Value::Float(if i.is_multiple_of(2) { 7.0 } else { 7.5 });
        let events = readings(Some(Value::Float(1.0)), Value::Float(1.5), floats);
        assert_eq!(make_state().apply(&events).len(), 2);
        // Two keys of two kinds, two groups; the keyless event, counted.
        let events = readings(Some(Value::Float(1.0)), Value::Float(1.5), mixed);
        assert_eq!(make_state().apply(&events).len(), 2);
        let mut keyless = readings(Some(Value::Float(1.0)), Value::Float(1.5), |_| {
            Value::str("d0")
        });
        keyless.push(Arc::new(
            Event::new("Reading").with_field("value", Value::Float(9.0)),
        ));
        let mut state = make_state();
        let out = state.apply(&keyless);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].1["c"], Value::Int(40));
        assert_eq!(state.without_key, 1);
    }

    #[test]
    fn np_empty_input_returns_zero_aggregates() {
        let events: Vec<SharedEvent> = vec![];
        let out = make_np_state().apply(&events);
        assert_eq!(out.len(), 5, "should have all 5 aliases present");
        assert_eq!(out.get("c"), Some(&Value::Int(0)));
    }
}

#[cfg(test)]
mod loss_counters_tests {
    use super::LossCounters;

    fn numbered() -> LossCounters {
        LossCounters {
            runs_dropped: 1,
            runs_evicted: 2,
            join_events_evicted: 3,
            and_events_evicted: 4,
            filters_without_value: 5,
            timer_periods_skipped: 6,
            calls_cut: 7,
            values_left_out: 8,
            outputs_without_topic: 9,
            statements_without_value: 10,
            times_unreadable: 11,
            times_unreadable_replaced: 12,
            times_ahead: 13,
            late_events: 14,
            streams_reset: 15,
            sequence_steps_out_of_order: 16,
            events_read_early: 17,
            inputs_cut: 18,
            closure_events_unasked: 19,
            late_runs_cut: 20,
            events_by_one_name: 21,
        }
    }

    /// `iter()` gives every kind under its field's name, zeros included,
    /// so that a host reports each one without a list of its own.
    #[test]
    fn every_kind_is_given_under_its_name() {
        let counters = numbered();
        let kinds: Vec<(&str, u64)> = counters.iter().collect();
        // `Debug` writes each field as `name: count`.
        let debug = format!("{counters:?}");
        for (name, count) in &kinds {
            assert!(
                debug.contains(&format!("{name}: {count},"))
                    || debug.contains(&format!("{name}: {count} }}")),
                "{name}: {debug}"
            );
        }
        assert_eq!(kinds.len(), debug.matches(": ").count(), "{debug}");
        let counts: Vec<u64> = kinds.iter().map(|(_, count)| *count).collect();
        assert_eq!(counts, (1..=21).collect::<Vec<u64>>());
        assert!(LossCounters::default().iter().all(|(_, count)| count == 0));
        assert_eq!(LossCounters::default().iter().count(), 21);
    }

    /// `zip_with` combines two counters kind by kind.
    #[test]
    fn zip_with_combines_each_kind() {
        let counters = numbered();
        let doubled = counters.zip_with(counters, u64::saturating_add);
        for ((name, twice), (_, once)) in doubled.iter().zip(counters.iter()) {
            assert_eq!(twice, 2 * once, "{name}");
        }
        let base = LossCounters {
            late_events: 14,
            calls_cut: 2,
            ..LossCounters::default()
        };
        let since = counters.zip_with(base, u64::saturating_sub);
        assert_eq!(
            since.iter().map(|(_, count)| count).collect::<Vec<_>>(),
            vec![1, 2, 3, 4, 5, 6, 5, 8, 9, 10, 11, 12, 13, 0, 15, 16, 17, 18, 19, 20, 21]
        );
    }
}
