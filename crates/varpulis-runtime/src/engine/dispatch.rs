//! Event dispatch: processing incoming events through stream pipelines.
//!
//! This module contains the `impl Engine` methods for event processing:
//! `process()`, `process_shared()`, `process_inner()`, `process_batch()`,
//! `process_batch_shared()`, `process_batch_sync()`, and their helpers.

mod gate;
mod pass;

use std::collections::VecDeque;
use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use gate::CloseGate;
pub(crate) use gate::GateShape;
use pass::Settle;
use rustc_hash::FxHashMap;
use tracing::{debug, warn};
use varpulis_core::time_range;

use super::budget::{InputId, Inputs};
use super::trace::TraceEntry;
use super::types::{
    RuntimeOp, RuntimeSource, StreamDefinition, StreamProcessResult, UserFunction, WindowType,
};
use super::{evaluator, pipeline, Engine};
use crate::event::{Event, SharedEvent};
use crate::sequence::SequenceContext;
use crate::window::WindowEnd;

/// When windows close on the event clock. A time window used to close only
/// when a later event reached it; now it closes once the clock of the event
/// types feeding it has passed its end, on any event of those types. An
/// absence (`-> NOT B within X`) completes the same way, once that clock has
/// passed its deadline; the pattern's own engine completes it sooner when
/// the clocks of the types that can cancel it have passed it (see
/// `SaseEngine::holding_types`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CloseAt {
    /// After an input event: every window the clocks of its sources have
    /// passed, with the stream's declared out-of-orderness, and every absence
    /// whose deadline they have passed.
    Clock,
    /// The end of a bounded input: every window, as far as it goes. The
    /// quiet types are released to the latest time read of the types
    /// feeding the stream, or of the events and results its pattern reads,
    /// those the end of the input gives included, whatever `.watermark()`
    /// sits above or below the pattern: every absence, and every closure
    /// that ends its pattern under `.longest()` or `.subsets()`, whose
    /// deadline that time has passed completes, dated at its deadline. One
    /// whose deadline is later stays open: where a log stops says nothing
    /// about the time after it.
    EndOfInput,
}

/// What [`Engine::place`] made of an input event's time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Placed {
    /// Its time was usable, and it keeps it.
    AtItsTime,
    /// It had no usable time, and goes at this time; at its arrival time
    /// when `None`.
    Unreadable(Option<DateTime<Utc>>),
}

/// The streams of its type an input event came too late for, by their
/// `.allowed_lateness()`: it skips them. `None` for every event a stream
/// outputs.
type LateFor = Option<Box<[String]>>;

/// An event waiting for the streams that read its type: how many streams
/// it has passed through, the streams it came too late for, and the input
/// event that caused it, an index in its batch's [`Inputs`]
/// (`Inputs::CURRENT` when the input event's meter is in force already).
type Queued = (SharedEvent, usize, LateFor, InputId);

/// An event on its way to the output, with its input event: a copy the
/// output takes of it comes off that input event's bytes.
type Emitted = (SharedEvent, InputId);

/// The patterns above a stream that time completes, by their place in close
/// order, each with how far behind the pattern's earliest deadline the
/// stream's clock stays ([`WindowCloser::held_at`]).
type HeldAt = Box<[(usize, Duration)]>;

/// The room the list of queued events of `dispatch_batch` starts with: an
/// input event and a few events the streams make of it, without growing
/// the list.
const CHAIN_ROOM: usize = 4;

/// The events of a time window that closed, with where it ends.
pub(super) type DatedEvents = (WindowEnd, Vec<SharedEvent>);

/// How many windows a clock's close takes from a stream at a time, into the
/// engine's list of closes, which keeps room for them from one close to the
/// next (`Engine::closes`). Windows the clock closes past those come in the
/// next few.
const CLOSES_AT_ONCE: usize = 64;

/// Leave the last instant of a time window that closed, which `ended`
/// gives, on the `.aggregate()`s among the ops of `stream` from
/// `start_idx`, which run on what the window gave: each gives it its
/// result. The stream knows its `.aggregate()`s from its load
/// (`StreamDefinition::aggregates`), and the last instant is worked out
/// only when one follows the window. Where it left it, when it did: the
/// first of those `.aggregate()`s, from which [`undate_aggregates`] takes
/// it off once the run is over, whether or not the window's events reached
/// them.
#[inline]
fn date_aggregates(
    stream: &mut StreamDefinition,
    start_idx: usize,
    ended: Option<WindowEnd>,
) -> Option<usize> {
    debug_assert!(
        stream.aggregates_in_place(),
        "stream '{}' changed its operations, and its `.aggregate()`s were not placed anew",
        stream.name
    );
    let ended = ended?;
    let from = stream.aggregates.partition_point(|&i| i < start_idx);
    if from == stream.aggregates.len() {
        return None;
    }
    set_last_instant(stream, from, Some(ended.last_instant()));
    Some(from)
}

/// Take off what [`date_aggregates`] left from the `from`th `.aggregate()`.
#[inline]
fn undate_aggregates(stream: &mut StreamDefinition, from: usize) {
    set_last_instant(stream, from, None);
}

/// `at` on the `.aggregate()`s of `stream` from its `from`th.
fn set_last_instant(stream: &mut StreamDefinition, from: usize, at: Option<DateTime<Utc>>) {
    for &i in &stream.aggregates[from..] {
        match &mut stream.operations[i] {
            RuntimeOp::Aggregate(state) => state.last_instant = at,
            RuntimeOp::PartitionedAggregate(state) => state.last_instant = at,
            _ => {}
        }
    }
}

/// What the lateness of the streams of its type leaves of an input event.
enum Lateness {
    /// The streams of its type read it, except these.
    Read(LateFor),
    /// Every stream of its type dropped it, or sent it to its side output.
    Dropped,
}

/// Whether `stream` is one of the streams an event came too late for.
fn came_late_for(late_for: Option<&[String]>, stream: &str) -> bool {
    late_for.is_some_and(|late| late.iter().any(|name| name == stream))
}

/// The types a set of events carries, each once.
type Carried = smallvec::SmallVec<[Arc<str>; 2]>;

/// The earliest time of `events`, and the types they carry, each once.
/// `None` when there are none.
fn earliest_and_types(events: &[SharedEvent]) -> Option<(DateTime<Utc>, Carried)> {
    let at = events.iter().map(|event| event.timestamp).min()?;
    let mut types = Carried::new();
    for event in events {
        if !types.contains(&event.event_type) {
            types.push(Arc::clone(&event.event_type));
        }
    }
    Some((at, types))
}

/// The streams that read each route: what feeds each stream, by event
/// type or by the name of the stream it reads.
fn stream_inputs(routes: &FxHashMap<String, Arc<[String]>>) -> FxHashMap<&str, Vec<&str>> {
    let mut inputs: FxHashMap<&str, Vec<&str>> = FxHashMap::default();
    for (key, streams) in routes {
        for stream in streams.iter() {
            inputs
                .entry(stream.as_str())
                .or_default()
                .push(key.as_str());
        }
    }
    inputs
}

/// The streams whose results carry each type
/// ([`StreamDefinition::carries`]), by name.
fn makers(streams: &FxHashMap<String, StreamDefinition>) -> FxHashMap<&str, Vec<&str>> {
    let mut makers: FxHashMap<&str, Vec<&str>> = FxHashMap::default();
    for (name, stream) in streams {
        for ty in &stream.carries {
            makers.entry(ty).or_default().push(name.as_str());
        }
    }
    for made_by in makers.values_mut() {
        made_by.sort_unstable();
    }
    makers
}

/// A stream holding a time window or an absence, and what its clock waits
/// for: the types that feed it, through any chain of streams, and the
/// patterns above it that time completes. A stream is above the streams
/// that read the types its results carry: its name, the type of its
/// `.emit as`, or those the functions its `.process()` calls emit
/// ([`StreamDefinition::carries`]).
pub(crate) struct WindowCloser {
    stream: String,
    /// Each type feeding it, with how far behind that type's clock its own
    /// stays. Each type it reads, held back by nothing; and the types
    /// feeding each stream whose results carry it, held back as far as the
    /// streams in between may still date what they give
    /// ([`Engine::window_span`]). A type whose events come from outside has
    /// a clock of its own. A type that streams make has one only once
    /// events of it come from outside, and is left out until then
    /// ([`Graph::input_of`]). A tumbling or sliding window above it whose
    /// events go on without an `.aggregate()` gives each at its own time,
    /// up to its size before its own clock; one that feeds an
    /// `.aggregate()` holds nothing back. No session window whose events go
    /// on is above it: the load refuses that program (E017). A
    /// `.watermark(out_of_order: X)` above it holds that stream's clock X
    /// behind.
    sources: Box<[(String, Duration)]>,
    /// Its place in close order.
    place: usize,
    /// Where a pass reads the clock of each type of [`Self::sources`]: its
    /// place among the types feeding the streams of the close order
    /// (`Engine::pass_sources`), with how far behind that type's clock its
    /// own stays.
    clocks: Box<[(usize, Duration)]>,
    /// Each pattern above it that time completes, with how far behind the
    /// pattern's earliest deadline its clock stays: such a match is dated
    /// at its deadline, which a type that holds it back can leave behind
    /// the clocks.
    held_by: Box<[(String, Duration)]>,
    /// Time alone completes some of its pattern's matches: a negated step,
    /// or a closure that ends the pattern under `.longest()` or `.subsets()`.
    absences: bool,
    /// It holds a time window. A stream that holds none has only its
    /// pattern to close.
    windows: bool,
    /// Its first time window is a session window per key: a key it opens
    /// takes its bound from the clock the window was last closed at, which
    /// moves after an event whose pass a batch leaves out
    /// (`Engine::pass_left_out`).
    keyed_sessions: bool,
    /// Its own `.watermark(out_of_order: ...)`, which holds its windows
    /// that much behind the clock they close on.
    out_of_order: Option<Duration>,
    /// The streams below it that hold a time window or an absence, by their
    /// place in close order: what it gives can reach them, through any chain
    /// of streams, and make a close of theirs due in the same pass
    /// ([`pass`]).
    below: Box<[usize]>,
    /// The streams above it that hold a time window or an absence, by their
    /// place in close order, each with how far before the last instant of
    /// one of its closes what that close gives can reach this stream: the
    /// spans of the windows on the way whose events go on without an
    /// `.aggregate()`, its own among them ([`Engine::window_span`]). `None`
    /// where the walk that works them out stops: past a circle of streams,
    /// which the load refuses (E042), or at a stream it reaches further back
    /// more times than there are streams, as the ways down a ladder of
    /// merges can. The load refuses this stream below a count window of
    /// more than one event whose events go on (E017). A pass takes this
    /// stream no further than that while they have closes due, and not at
    /// all past a `None` ([`pass::reach`]).
    above: Box<[(usize, Option<Duration>)]>,
    /// How far past when one of its closes is due, at the least, what that
    /// close gives can make a close of a stream below it due: for each
    /// stream below it, the least time from what it takes to the close
    /// that can make due ([`pass::opens_after`]), less how far before the
    /// close's last instant what it gives can reach that stream. `None`
    /// when every stream below it waits until it has closed all it has due
    /// (see [`Self::above`]). A pass lets it close that far before any
    /// stream below it closes ([`pass`]).
    due_below_after: Option<Duration>,
    /// The span of its time window when the window's events go on without
    /// an `.aggregate()` ([`Engine::window_span`]): it gives the events it
    /// holds at their own times when it closes, from its open window's
    /// start.
    goes_on: Option<Duration>,
    /// Each pattern above it that time completes ([`Self::held_by`]), by
    /// its place in close order, with how far behind the pattern's earliest
    /// deadline its clock stays.
    held_at: HeldAt,
    /// The streams above it, by their place in close order, whose closes
    /// can complete a wait of its pattern: those whose results reach it,
    /// through any chain of streams, as an event of a type that holds its
    /// deadlines back (the type an absence waits not to see, the type of a
    /// closure that ends it, the type of a `.not()`). Empty when time
    /// completes nothing in it. At the end of the input every stream in
    /// [`Self::above`] can complete one: what the pattern reads takes its
    /// release past the deadline ([`Engine::close_times`]).
    completers: Box<[usize]>,
    /// How far the latest clock is past the time its windows close at, at
    /// the least: its own `.watermark()`, and the least of how far behind
    /// their clocks the types feeding it stay. A window closes once every
    /// type feeding it, held back so, has passed its end, so no sooner
    /// than the latest clock is that far past it ([`gate::CloseGate`]).
    lag: Duration,
}

impl WindowCloser {
    /// Whether its close times stay where they are through a pass: no
    /// pattern above holds its clock back, and it has no pattern of its own
    /// that time completes, whose close time what the pass gives can move.
    pub(super) fn steady(&self) -> bool {
        !self.absences && self.held_by.is_empty()
    }

    /// [`Self::lag`] of a stream fed by `sources`, with its own
    /// `.watermark()`.
    fn lag_of(sources: &[(String, Duration)], out_of_order: Option<Duration>) -> Duration {
        let held = sources
            .iter()
            .map(|(_, behind)| *behind)
            .min()
            .unwrap_or_else(Duration::zero);
        match out_of_order {
            Some(out_of_order) => held.checked_add(&out_of_order).unwrap_or(Duration::MAX),
            None => held,
        }
    }
}

/// The event time a stream's windows close at, and the time its absences
/// complete at, if it holds any and any is due ([`Engine::close_times`]).
pub(crate) type CloseTimes = (DateTime<Utc>, Option<DateTime<Utc>>);

/// What a pass has worked out ahead for a stream after the first in close
/// order with streams below it and something due (`pass`).
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Ahead {
    /// Its close times ([`Engine::close_times`]).
    times: Option<CloseTimes>,
    /// It has nothing due by them, and nothing the pass gives before its
    /// turn can make anything due by them.
    quiet: bool,
}

/// Where a pass of several streams stands with the patterns that time
/// completes, which hold what the cleanup of an event the pass gives them
/// completes ([`crate::sase::SaseEngine::set_in_pass`]).
///
/// A call on the async runtime stops only at a wait, and every wait of a
/// pass comes in a close that runs something, after
/// `Engine::hold_in_pass` (`Engine::close_collected_async`), or as the
/// pass gives what the patterns hold (`Engine::give_held_async`): a call
/// the host drops in a pass leaves the hold `Off` or `On`, never
/// `Pending`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum PassHold {
    /// No pass of several streams is under way, and none left the patterns
    /// holding.
    #[default]
    Off,
    /// A pass of several streams is under way and none of its closes has
    /// run anything: no pattern has taken anything from it, and none holds
    /// a match. A pass starts `Pending` only from `Off`: after a call
    /// dropped in a pass, which left the patterns holding, it starts `On`
    /// ([`Engine::begin_hold`]).
    Pending,
    /// The patterns hold what the pass gives them, from the first close of
    /// the pass that ran something ([`Engine::hold_in_pass`]), or from its
    /// start when a call dropped in an earlier pass left them holding
    /// ([`Engine::begin_hold`]). Between calls the hold is `On` only after
    /// a dropped call.
    On,
}

/// `at - span`, held at the earliest time a `DateTime` can carry.
fn before(at: DateTime<Utc>, span: Duration) -> DateTime<Utc> {
    // Most clocks are held back by nothing.
    if span.is_zero() {
        return at;
    }
    at.checked_sub_signed(span)
        .unwrap_or(DateTime::<Utc>::MIN_UTC)
}

/// `clock` held back by the `.watermark()` of the stream of `closer`: the
/// time its windows close at on that clock ([`Engine::close_times`]).
#[inline]
fn tolerated(closer: &WindowCloser, clock: DateTime<Utc>) -> DateTime<Utc> {
    match closer.out_of_order {
        Some(out_of_order) => before(clock, out_of_order),
        None => clock,
    }
}

/// What the results of a stream reach below it ([`Engine::closers_reached`]).
struct Reached {
    /// The streams below it that hold a time window or an absence, by their
    /// place in close order, each with how far before the last instant of
    /// one of its closes what that close gives can reach it.
    below: Vec<(usize, Option<Duration>)>,
    /// The patterns among them whose waits what it gives can complete
    /// ([`WindowCloser::completers`]).
    completes: Vec<usize>,
}

/// What reaches a stream from above, which its clock waits for (see
/// [`WindowCloser`]): each input event type, and each pattern that time
/// completes, with how far behind it.
#[derive(Clone, Default)]
pub(crate) struct Upstream {
    types: Vec<(String, Duration)>,
    held_by: Vec<(String, Duration)>,
}

impl Upstream {
    /// Keep `name` at `behind`, or further behind where another path holds
    /// it so.
    fn note(list: &mut Vec<(String, Duration)>, name: &str, behind: Duration) {
        match list.iter_mut().find(|(known, _)| known == name) {
            Some((_, known)) => *known = (*known).max(behind),
            None => list.push((name.to_string(), behind)),
        }
    }

    /// Take in what reaches `other`, held back a further `behind`.
    fn add(&mut self, other: &Self, behind: Duration) {
        // Held at the longest span a `Duration` holds.
        let further = |b: &Duration| b.checked_add(&behind).unwrap_or(Duration::MAX);
        for (name, b) in &other.types {
            Self::note(&mut self.types, name, further(b));
        }
        for (name, b) in &other.held_by {
            Self::note(&mut self.held_by, name, further(b));
        }
    }
}

/// The streams and what each reads, for [`Upstream`].
struct Graph<'a> {
    inputs: FxHashMap<&'a str, Vec<&'a str>>,
    /// The streams whose results carry each type ([`makers`]).
    makers: FxHashMap<&'a str, Vec<&'a str>>,
    streams: &'a FxHashMap<String, StreamDefinition>,
    out_of_order: &'a FxHashMap<String, Duration>,
    /// The clock of each type read so far.
    clocks: &'a FxHashMap<String, DateTime<Utc>>,
    /// The types that streams make, read, and left out for having no clock
    /// yet.
    unclocked: Vec<&'a str>,
    /// What each stream's output waits for; `None` while it is worked out,
    /// so that a circle of streams ends.
    outputs: FxHashMap<&'a str, Option<Upstream>>,
}

impl<'a> Graph<'a> {
    /// What reaches the input of the stream `name`: for each type it reads,
    /// what the output of each stream whose results carry it waits for, and
    /// the type itself, whose clock moves when input events carry it. A
    /// type that streams make has a clock only once events of it come from
    /// outside: until then it is left out, and noted in `unclocked`, so
    /// that a program that never sends one looks no clock up for it.
    /// [`Engine::start_clock`] then works the clocks out again.
    fn input_of(&mut self, name: &str) -> Upstream {
        let mut found = Upstream::default();
        let inputs = self.inputs.get(name).cloned().unwrap_or_default();
        for input in inputs {
            let makers = self.makers.get(input).cloned().unwrap_or_default();
            let made = !makers.is_empty();
            for maker in makers {
                let output = self.out_of(maker);
                found.add(&output, Duration::zero());
            }
            if !made || self.clocks.contains_key(input) {
                Upstream::note(&mut found.types, input, Duration::zero());
            } else if !self.unclocked.contains(&input) {
                self.unclocked.push(input);
            }
        }
        found
    }

    /// What the output of the stream `name` waits for: what reaches its
    /// input, held back by its `.watermark()` and by the span of its time
    /// window when the window's events go on without an `.aggregate()`
    /// ([`Engine::window_span`]), and the stream itself when time completes
    /// its pattern.
    fn out_of(&mut self, name: &'a str) -> Upstream {
        match self.outputs.get(name) {
            Some(Some(done)) => return done.clone(),
            Some(None) => return Upstream::default(),
            None => {}
        }
        self.outputs.insert(name, None);
        let mut output = Upstream::default();
        if let Some(stream) = self.streams.get(name) {
            let span = Engine::window_span(stream).unwrap_or_default();
            let out_of_order = self.out_of_order.get(name).copied().unwrap_or_default();
            let input = self.input_of(name);
            output.add(
                &input,
                out_of_order.checked_add(&span).unwrap_or(Duration::MAX),
            );
            if Engine::completes_on_time(stream) {
                Upstream::note(&mut output.held_by, name, Duration::zero());
            }
        }
        self.outputs.insert(name, Some(output.clone()));
        output
    }
}

impl Engine {
    /// An input event's time, before anything reads it. An event with no
    /// usable time is counted ([`super::LossCounters::times_unreadable`])
    /// and placed at the latest time read of its own type, else at the
    /// latest time read of any type, else left at its arrival time. It
    /// feeds neither time, and it starts or moves no type's clock or
    /// watermark (see [`Self::process_batch_sync`] and
    /// [`Self::pre_dispatch_watermark`]): windows and the watermark go by
    /// type, and at a time its type has not reached, it would make the next
    /// events of that type late.
    ///
    /// Only the types the program reads feed these times, so what is kept
    /// is bounded by the program, not by its input. A `timer()` fire, which
    /// the host makes, feeds neither.
    #[inline]
    fn place(&mut self, event: &Event) -> Placed {
        if event.time_unreadable() {
            self.times_unreadable += 1;
            let at = self
                .latest_event_time_by_type
                .get(&*event.event_type)
                .copied()
                .or(self.latest_event_time);
            return Placed::Unreadable(at.filter(|at| *at != event.timestamp));
        }
        match self.latest_event_time_by_type.get_mut(&*event.event_type) {
            Some(latest) => {
                if event.timestamp > *latest {
                    *latest = event.timestamp;
                }
            }
            None => {
                if !self.reads_time_of(&event.event_type) {
                    return Placed::AtItsTime;
                }
                self.latest_event_time_by_type
                    .insert(Arc::clone(&event.event_type), event.timestamp);
            }
        }
        if self.latest_event_time.is_none_or(|t| event.timestamp > t) {
            self.latest_event_time = Some(event.timestamp);
        }
        Placed::AtItsTime
    }

    /// Whether the events of a type feed the times [`Self::place`] keeps:
    /// the program reads the type, and it is not a `timer()` fire.
    pub(super) fn reads_time_of(&self, event_type: &str) -> bool {
        self.router.get_routes(event_type).is_some() && !self.is_timer_event(event_type)
    }

    /// Whether an input event is stamped outside the clocks' range, where a
    /// time is no time, whatever gave it: a payload's time fields
    /// ([`varpulis_core::event_time`]) or a host that stamped the event.
    #[inline]
    fn outside_the_clocks(event: &Event) -> bool {
        !time_range::holds(event.timestamp)
    }

    /// Mark such an event as one with no usable time, at its arrival, for
    /// [`Self::place`] to place.
    fn mark_outside_the_clocks(event: &mut Event) {
        varpulis_core::event_time::stamp(event, varpulis_core::event_time::EventTime::Unreadable);
        event.timestamp = Utc::now();
    }

    /// [`Self::place`] an owned input event. Returns whether its time was
    /// usable.
    #[inline]
    fn note_time(&mut self, event: &mut Event) -> bool {
        if Self::outside_the_clocks(event) {
            Self::mark_outside_the_clocks(event);
        }
        match self.place(event) {
            Placed::AtItsTime => true,
            Placed::Unreadable(at) => {
                if let Some(at) = at {
                    event.timestamp = at;
                }
                false
            }
        }
    }

    /// [`Self::place`] a shared input event, copied only when it moves.
    /// Returns whether its time was usable.
    #[cfg(feature = "async-runtime")]
    #[inline]
    fn note_time_shared(&mut self, event: &mut SharedEvent) -> bool {
        if Self::outside_the_clocks(event) {
            Self::mark_outside_the_clocks(Arc::make_mut(event));
        }
        match self.place(event) {
            Placed::AtItsTime => true,
            Placed::Unreadable(at) => {
                if let Some(at) = at {
                    Arc::make_mut(event).timestamp = at;
                }
                false
            }
        }
    }

    /// Process an incoming event (async-runtime only).
    #[cfg(feature = "async-runtime")]
    #[tracing::instrument(level = "trace", skip(self))]
    pub async fn process(&mut self, mut event: Event) -> Result<(), super::error::EngineError> {
        // A fenced engine has lost ownership of its partition: refuse before
        // anything is emitted, mutated or acknowledged. See `Engine::fence`.
        if self.is_fenced() {
            return Err(super::error::EngineError::Fenced);
        }
        self.events_processed += 1;
        let readable = self.note_time(&mut event);
        self.observe_pause_on_ingest(1);
        let budget = self.eval_budget;
        let input = super::budget::Meter::full(self.event_budget);
        let inner = std::pin::pin!(self.process_inner(Arc::new(event), readable));
        super::budget::scoped(budget, input, inner).await
    }

    /// Process a pre-wrapped SharedEvent (async-runtime only).
    #[cfg(feature = "async-runtime")]
    #[tracing::instrument(level = "trace", skip(self))]
    pub async fn process_shared(
        &mut self,
        mut event: SharedEvent,
    ) -> Result<(), super::error::EngineError> {
        // A fenced engine has lost ownership of its partition: refuse before
        // anything is emitted, mutated or acknowledged. See `Engine::fence`.
        if self.is_fenced() {
            return Err(super::error::EngineError::Fenced);
        }
        self.events_processed += 1;
        let readable = self.note_time_shared(&mut event);
        self.observe_pause_on_ingest(1);
        let budget = self.eval_budget;
        let input = super::budget::Meter::full(self.event_budget);
        let inner = std::pin::pin!(self.process_inner(event, readable));
        super::budget::scoped(budget, input, inner).await
    }

    /// Hot-path check for the source pause flag.
    ///
    /// Single relaxed atomic load on the not-paused fast path (compiles to a
    /// plain load on x86/aarch64). When the flag is set, increments
    /// `events_ingested_while_paused` so operators and tests can verify the
    /// pause signal reached the connectors. Does NOT refuse the batch — the
    /// in-flight events must drain so the next checkpoint snapshot is
    /// coherent; refusing connector input mid-flight is the connector's job
    /// (it cooperates by checking [`source_pause_handle`] before polling
    /// upstream).
    #[inline]
    pub(super) fn observe_pause_on_ingest(&mut self, batch_size: usize) {
        if self
            .source_paused
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            self.events_ingested_while_paused = self
                .events_ingested_while_paused
                .saturating_add(batch_size as u64);
        }
    }

    /// Internal processing logic shared by process() and process_shared() (async-runtime only).
    #[cfg(feature = "async-runtime")]
    #[tracing::instrument(level = "trace", skip(self))]
    async fn process_inner(
        &mut self,
        event: SharedEvent,
        readable: bool,
    ) -> Result<(), super::error::EngineError> {
        // Record incoming event in Prometheus
        if let Some(ref m) = self.metrics {
            m.record_event(&event.event_type);
        }

        // Lateness, the watermark and the clock of its type, shared with the
        // batch dispatch paths: the streams of its type that the event came
        // too late for skip it.
        let Lateness::Read(late_for) = self.pre_dispatch_watermark(&event, readable) else {
            return Ok(());
        };

        // The event runs at once: the list holds what the streams make.
        self.run_async_chain(
            Some((event, 0, late_for, Inputs::CURRENT)),
            VecDeque::new(),
            false,
        )
        .await?;

        // Then the windows the event moved the clocks past close.
        self.flush_watermark().await?;

        // Update active streams gauge
        if let Some(ref m) = self.metrics {
            m.set_stream_count(self.streams.len());
        }

        Ok(())
    }

    /// Run events through the streams that read their type, and what those
    /// streams output through the streams below, in order (async-runtime
    /// only), all under the input event's meter in force: `first`, then
    /// `pending_events`. Each event carries how many streams it has passed
    /// through. What the streams emit goes out once they have all run, as a
    /// batch sends it ([`Self::send_emitted_async`]): moved, so the output
    /// copies only an event that a stream below still holds. In a pass at
    /// the end of the input (`end`), before each event reaches the streams,
    /// the patterns that read it complete the waits it passes, after what
    /// the chain emitted so far goes out ([`Self::complete_passed`]).
    #[cfg(feature = "async-runtime")]
    async fn run_async_chain(
        &mut self,
        mut first: Option<Queued>,
        mut pending_events: VecDeque<Queued>,
        end: bool,
    ) -> Result<(), super::error::EngineError> {
        // A chain with no circle passes its event on whatever its length;
        // see `max_chain_depth`. SharedEvent avoids cloning.
        let max_chain_depth = self.max_chain_depth();
        // What the streams emit, with what a `.process()` or `.to()` stream
        // that emits nothing outputs. With no output channel, it is counted
        // alone.
        let mut emitted: smallvec::SmallVec<[SharedEvent; 4]> = smallvec::SmallVec::new();
        let mut ran = Ok(());

        // Process events iteratively, feeding output to dependent streams
        'chain: while let Some((current_event, depth, late_for, _)) =
            first.take().or_else(|| pending_events.pop_front())
        {
            if depth >= max_chain_depth {
                warn!(
                    "an event of type {} went round a circle of streams the load could not see; \
                     stopped after {max_chain_depth} streams",
                    current_event.event_type
                );
                continue;
            }
            if end {
                let types = std::slice::from_ref(&current_event.event_type);
                if self.passes_a_wait(types, current_event.timestamp) {
                    for event in emitted.drain(..) {
                        self.send_output_shared_async(event).await;
                    }
                    if let Err(e) = self
                        .complete_passed_async(types, current_event.timestamp)
                        .await
                    {
                        ran = Err(e);
                        break 'chain;
                    }
                }
            }

            // Collect stream names to avoid borrowing issues
            // PERF: Arc<[String]> clone is O(1) - just atomic increment, not deep copy
            let stream_names: Arc<[String]> = self
                .router
                .get_routes(&current_event.event_type)
                .cloned()
                .unwrap_or_else(|| Arc::from([]));

            for stream_name in stream_names.iter() {
                if came_late_for(late_for.as_deref(), stream_name) {
                    continue;
                }
                if let Some(stream) = self.streams.get_mut(stream_name) {
                    // Record trace: event routed to stream
                    if self.trace_collector.is_enabled() {
                        self.trace_collector.record(TraceEntry::StreamMatched {
                            stream_name: stream_name.clone(),
                            event_type: current_event.event_type.to_string(),
                        });
                    }

                    let start = std::time::Instant::now();
                    let result = match Self::process_stream_with_functions(
                        stream,
                        Arc::clone(&current_event),
                        &self.functions,
                        self.sinks.cache(),
                    )
                    .await
                    {
                        Ok(result) => result,
                        Err(e) => {
                            // What the streams emitted before goes out.
                            ran = Err(e);
                            break 'chain;
                        }
                    };

                    // Record trace: pipeline result
                    if self.trace_collector.is_enabled() {
                        Self::record_trace_for_result(
                            &mut self.trace_collector,
                            stream_name,
                            stream,
                            &result,
                        );
                    }

                    // Record per-stream processing metrics
                    if let Some(ref m) = self.metrics {
                        m.record_processing(stream_name, start.elapsed().as_secs_f64());
                    }

                    // Check if we need to send output_events to the output channel.
                    // This is true when there are no .emit() events AND the stream has
                    // a .process() UDF or a .to() sink (so sink events appear in the
                    // live event stream / WebSocket relay).
                    let send_outputs = result.emitted_events.is_empty() && stream.forwards_outputs;

                    // What the stream emits goes out once the streams below
                    // have run.
                    if self.output_channel.is_some() {
                        for event in result.emitted_events {
                            self.output_events_emitted += 1;
                            if let Some(ref m) = self.metrics {
                                m.record_output_event("pipeline", &event.event_type);
                            }
                            emitted.push(event);
                        }
                        if send_outputs {
                            for output in &result.output_events {
                                self.output_events_emitted += 1;
                                if let Some(ref m) = self.metrics {
                                    m.record_output_event("pipeline", &output.event_type);
                                }
                                emitted.push(Arc::clone(output));
                            }
                        }
                    } else {
                        // Benchmark mode: just count, don't send
                        self.output_events_emitted += result.emitted_events.len() as u64;
                        if send_outputs {
                            self.output_events_emitted += result.output_events.len() as u64;
                        }
                    }

                    // Count events sent to connector sinks via .to() operations.
                    // Skip if already counted via output_events above (avoids double-counting).
                    if !send_outputs {
                        self.output_events_emitted += result.sink_events_sent;
                    }

                    // Queue output events for processing by dependent streams
                    for output_event in result.output_events {
                        pending_events.push_back((output_event, depth + 1, None, Inputs::CURRENT));
                    }
                }
            }
        }
        if !emitted.is_empty() {
            for event in emitted {
                self.send_output_shared_async(event).await;
            }
        }
        ran
    }

    /// Lateness, the watermark and the clock of an input event's type,
    /// before any stream reads the event. Shared by every dispatch path, and
    /// synchronous so that the sync batch path calls it too, event by
    /// event: a batch drops what its events drop one by one.
    ///
    /// A stream that declares `.allowed_lateness()` drops an event stamped
    /// before its clock less that lateness (see [`Self::lateness_clock`]).
    /// The event goes to the stream's side output if it has one, and
    /// counts in `late_events` otherwise, once per stream that drops it.
    /// The other streams of its type read it, those without
    /// `.allowed_lateness()` included. An event that every stream of its
    /// type dropped, or with no usable time, moves no watermark.
    ///
    /// The lateness judges the event on the clocks as they are. Then, when
    /// the event has a usable time (`readable`, see [`Self::place`]), the
    /// clock of its type moves as it would without lateness, whatever the
    /// verdict ([`Self::observe_source_clock`]). A dropped event is behind
    /// the clock of its type when that type has one, since every stream
    /// that judged it measures from a clock at most that one. So the first
    /// event of a type starts its clock even when every stream of the type
    /// drops it, and the idle grace counts the type's silence from then.
    fn pre_dispatch_watermark(&mut self, event: &SharedEvent, readable: bool) -> Lateness {
        let lateness = self.judge_lateness(event);
        if readable {
            self.observe_source_clock(event);
        }
        lateness
    }

    /// The lateness of [`Self::pre_dispatch_watermark`], and the watermark.
    fn judge_lateness(&mut self, event: &SharedEvent) -> Lateness {
        // A `timer()` fire is made by the engine's host, not read from a
        // source: it is never late, and it is no source of the watermark.
        // Judged against the data's clock, a timer driven by a clock behind
        // the data would be dropped on every fire, and counted nowhere.
        if (self.watermark_tracker.is_some() || !self.late_data_configs.is_empty())
            && self.is_timer_event(&event.event_type)
        {
            return Lateness::Read(None);
        }
        let lateness = if self.late_data_configs.is_empty() {
            Lateness::Read(None)
        } else {
            self.drop_late(event)
        };
        // An event with no usable time is not observed: at a time its type
        // has not reached (another type's, or its arrival), it would start
        // or move its type's watermark (see `place`).
        if let (Lateness::Read(_), Some(tracker)) = (&lateness, &mut self.watermark_tracker) {
            if !event.time_unreadable() {
                tracker.observe_event(&event.event_type, event.timestamp);
            }
        }
        lateness
    }

    /// [`Self::pre_dispatch_watermark`] for input `id` of a batch, under its
    /// meter: the copy a late event's side output takes comes off its
    /// bytes.
    fn pre_dispatch_input(
        &mut self,
        event: &SharedEvent,
        readable: bool,
        inputs: &mut Inputs,
        id: InputId,
    ) -> Lateness {
        if self.late_data_configs.is_empty() {
            return self.pre_dispatch_watermark(event, readable);
        }
        let _input = inputs.lend(id);
        self.pre_dispatch_watermark(event, readable)
    }

    /// Drop an input event for each stream of its type that it comes too
    /// late for: send it to that stream's side output, or count it.
    fn drop_late(&mut self, event: &SharedEvent) -> Lateness {
        let Some(routes) = self.router.get_routes(&event.event_type).cloned() else {
            return Lateness::Read(None);
        };
        let sources = self.lateness_sources();
        let mut late: Vec<String> = Vec::new();
        for stream in routes.iter() {
            let Some(cfg) = self.late_data_configs.get(stream) else {
                continue;
            };
            let Some(clock) = sources
                .get(stream)
                .and_then(|upstream| self.lateness_clock(stream, upstream))
            else {
                continue;
            };
            if event.timestamp >= before(clock, cfg.allowed_lateness) {
                continue;
            }
            match cfg.side_output_stream.clone() {
                Some(side_stream) => {
                    debug!(
                        "Routing late event to side-output '{}' type={} ts={}",
                        side_stream, event.event_type, event.timestamp
                    );
                    // A copy, held in the output until the input event is
                    // done: past the bytes it has left, the copy is not
                    // made, and counts in `calls_cut`.
                    match pipeline::copied(event) {
                        Some(mut late_event) => {
                            late_event.event_type = side_stream.into();
                            self.send_output(late_event);
                        }
                        None => self.copies_cut += 1,
                    }
                }
                None => {
                    debug!(
                        "Dropping late event for stream {} type={} ts={} (clock={})",
                        stream, event.event_type, event.timestamp, clock
                    );
                    self.late_events += 1;
                }
            }
            late.push(stream.clone());
        }
        if late.is_empty() {
            Lateness::Read(None)
        } else if late.len() == routes.len() {
            Lateness::Dropped
        } else {
            Lateness::Read(Some(late.into_boxed_slice()))
        }
    }

    /// The clock a stream's `.allowed_lateness()` is measured from: the
    /// clock its windows close on, whether it holds a window or not. That is
    /// the slowest clock of the types feeding it, each held back by what the
    /// streams in between may still give, and by the patterns above it that
    /// time completes ([`Self::slowest_clock`] over what reaches it,
    /// `upstream`), less its `.watermark(out_of_order: ...)`. A type not
    /// read yet holds nothing back; `None` while none has been read.
    fn lateness_clock(&self, stream: &str, upstream: &Upstream) -> Option<DateTime<Utc>> {
        let slowest = self.slowest_clock(&upstream.types, &upstream.held_by)?;
        Some(match self.window_out_of_order.get(stream) {
            Some(out_of_order) => before(slowest, *out_of_order),
            None => slowest,
        })
    }

    /// What reaches each stream that declares `.allowed_lateness()`, for
    /// [`Self::lateness_clock`] ([`Graph::input_of`]). Worked out once per
    /// set of streams, and again when a type that streams make first comes
    /// from outside ([`Self::start_clock`]).
    fn lateness_sources(&mut self) -> Arc<FxHashMap<String, Upstream>> {
        if let Some(sources) = &self.lateness_sources {
            return Arc::clone(sources);
        }
        let mut graph = self.graph();
        let sources: FxHashMap<String, Upstream> = self
            .late_data_configs
            .keys()
            .map(|name| (name.clone(), graph.input_of(name)))
            .collect();
        let unclocked: Vec<String> = graph.unclocked.iter().map(|t| t.to_string()).collect();
        self.made_unclocked.extend(unclocked);
        let sources = Arc::new(sources);
        self.lateness_sources = Some(Arc::clone(&sources));
        sources
    }

    /// The streams and what each reads, as loaded, with the clocks read so
    /// far, for [`Self::window_close_order`] and [`Self::lateness_sources`]
    /// to work out what reaches each stream.
    fn graph(&self) -> Graph<'_> {
        Graph {
            inputs: stream_inputs(self.router.all_routes()),
            makers: makers(&self.streams),
            streams: &self.streams,
            out_of_order: &self.window_out_of_order,
            clocks: &self.source_clocks,
            unclocked: Vec::new(),
            outputs: FxHashMap::default(),
        }
    }

    /// Forget what the clocks wait for, to work it out again: the streams
    /// have changed, or the clocks have (a restore, or the first clock of a
    /// type that streams make, see [`Self::start_clock`]).
    pub(super) fn forget_what_clocks_wait_for(&mut self) {
        self.window_close_order = None;
        self.patterns_read.clear();
        self.lateness_sources = None;
        self.batch_gate_shape = None;
        self.made_unclocked.clear();
    }

    /// Whether `event_type` is what a `timer()` source fires: a
    /// `Timer_<stream>` routed only to timer streams.
    fn is_timer_event(&self, event_type: &str) -> bool {
        if !event_type.starts_with("Timer_") {
            return false;
        }
        self.router.get_routes(event_type).is_some_and(|names| {
            !names.is_empty()
                && names.iter().all(|sn| {
                    self.streams
                        .get(sn.as_str())
                        .is_some_and(|s| matches!(s.source, RuntimeSource::Timer(_)))
                })
        })
    }

    /// Effective event-time watermark across all sources, if watermark tracking
    /// is enabled. Exposed for CLI/host loops and tests that need to observe
    /// event-time progress. (Fully-qualified return type: this method is also
    /// part of the sync path, available without `async-runtime`.)
    pub fn effective_watermark(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        self.watermark_tracker
            .as_ref()
            .and_then(|t| t.effective_watermark())
    }

    /// Process a batch of events for improved throughput (async-runtime only).
    ///
    /// A batch gives what its events give one at a time
    /// (`Self::dispatch_batch`). Consecutive events of one type that a
    /// single stream reads, with no stream below it, go through its
    /// pipeline in one `execute_pipeline` call when it is batch-safe (see
    /// `stream_is_batch_safe`): this amortizes the per-event dispatch cost
    /// and lets `.to()` hand such a run to its sink connector in one call
    /// instead of one event at a time.
    #[cfg(feature = "async-runtime")]
    #[tracing::instrument(level = "trace", skip(self))]
    pub async fn process_batch(
        &mut self,
        events: Vec<Event>,
    ) -> Result<(), super::error::EngineError> {
        let budget = self.eval_budget;
        let inner = std::pin::pin!(self.process_batch_unscoped(events));
        super::budget::scoped(budget, super::budget::Meter::NONE, inner).await
    }

    /// [`Self::process_batch`], under the budget its caller entered.
    #[cfg(feature = "async-runtime")]
    async fn process_batch_unscoped(
        &mut self,
        events: Vec<Event>,
    ) -> Result<(), super::error::EngineError> {
        // A fenced engine has lost ownership of its partition: refuse before
        // anything is emitted, mutated or acknowledged. See `Engine::fence`.
        if self.is_fenced() {
            return Err(super::error::EngineError::Fenced);
        }
        if events.is_empty() {
            return Ok(());
        }

        let batch_size = events.len();
        self.events_processed += batch_size as u64;
        let mut readable = Vec::with_capacity(batch_size);
        let events: Vec<SharedEvent> = events
            .into_iter()
            .map(|mut event| {
                readable.push(self.note_time(&mut event));
                Arc::new(event)
            })
            .collect();
        self.observe_pause_on_ingest(batch_size);
        self.dispatch_batch(events, readable).await
    }

    /// Run a batch of input events, `readable` telling for each whether its
    /// time was usable, as one event at a time runs them (async-runtime
    /// only). Each event runs in turn: its lateness, its clock, the streams
    /// that read it and the streams below; what they emitted goes out; then
    /// the close its clocks call for; then the next event. A close that can
    /// close nothing is left out (see [`CloseGate`]).
    ///
    /// Consecutive events of one type, each at or after the clocks, that a
    /// single stream reads ([`Self::runs_as_one`]), run through it as one
    /// run: what that stream gives reaches no other stream, and their
    /// clocks move no window's, so they give what they give one at a time.
    /// Within what one event makes, consecutive events of one type at one
    /// depth that a single batch-safe stream reads run through it as one
    /// run too. With several target streams, a run would reach them stream
    /// after stream ([S,S,T,T]) where events one by one reach them in turn
    /// ([S,T,S,T]), and a stream below that reads both would see another
    /// order.
    #[cfg(feature = "async-runtime")]
    async fn dispatch_batch(
        &mut self,
        events: Vec<SharedEvent>,
        readable: Vec<bool>,
    ) -> Result<(), super::error::EngineError> {
        // Update Prometheus metrics
        if let Some(ref m) = self.metrics {
            for event in &events {
                m.record_event(&event.event_type);
            }
        }

        // Each event of the batch is an input event with a budget of its own.
        let mut inputs = Inputs::new(self.event_budget, events.len());
        // Input events and what the streams make of them, in FIFO order
        // (critical for sequence patterns!).
        let mut pending: VecDeque<Queued> = VecDeque::with_capacity(CHAIN_ROOM);
        // What they emitted, each with its input event.
        let mut emitted: Vec<Emitted> = Vec::new();
        let mut gate = self.batch_gate(events.len());
        // Whether the events of the last type asked run as one.
        let mut one_reader: Option<(Arc<str>, bool)> = None;
        let mut events = events.into_iter().zip(readable).peekable();

        while let Some((event, readable)) = events.next() {
            let at = event.timestamp;
            // A pass left out goes before an event behind the clocks, which
            // the clocks it moves judge, and before an event that starts the
            // clock of a type feeding a stream's (see `CloseGate`).
            if gate
                .as_mut()
                .is_some_and(|gate| gate.owed_before(at, &event.event_type, readable))
            {
                self.close_after_event_async(gate.as_mut()).await?;
            }
            // The pass every dispatch path shares drops a late event, or
            // sends it to a side output, and moves the clock of its type
            // (see `pre_dispatch_watermark`).
            let input = inputs.add();
            let Lateness::Read(late_for) =
                self.pre_dispatch_input(&event, readable, &mut inputs, input)
            else {
                let due = events.peek().is_none()
                    || gate
                        .as_mut()
                        .is_none_or(|gate| gate.due_after(at, readable, false));
                if due {
                    self.close_after_event_async(gate.as_mut()).await?;
                } else {
                    self.pass_left_out(gate.as_ref());
                }
                continue;
            };
            let mut due = gate
                .as_mut()
                .is_none_or(|gate| gate.due_after(at, readable, true));
            let event_type = Arc::clone(&event.event_type);
            pending.push_back((event, 0, late_for, input));
            if self.runs_as_one(&event_type, &mut one_reader) {
                while events.peek().is_some_and(|(next, _)| {
                    next.event_type == event_type
                        && gate
                            .as_ref()
                            .is_none_or(|gate| !gate.behind(next.timestamp))
                }) {
                    let Some((next, readable)) = events.next() else {
                        break;
                    };
                    let at = next.timestamp;
                    let input = inputs.add();
                    // Judged in its turn, it moves its type's clock, which
                    // no window waits for; its stream has no lateness.
                    if let Lateness::Read(late_for) =
                        self.pre_dispatch_input(&next, readable, &mut inputs, input)
                    {
                        pending.push_back((next, 0, late_for, input));
                    }
                    if let Some(gate) = gate.as_mut() {
                        due |= gate.due_after(at, readable, true);
                    }
                }
            }
            self.run_batch_chain(&mut pending, &mut inputs, &mut emitted)
                .await?;
            if !emitted.is_empty() {
                self.send_emitted_async(&mut emitted, &mut inputs).await;
            }
            if due || events.peek().is_none() {
                self.close_after_event_async(gate.as_mut()).await?;
            } else {
                self.pass_left_out(gate.as_ref());
            }
        }

        if let Some(ref m) = self.metrics {
            m.set_stream_count(self.streams.len());
        }
        Ok(())
    }

    /// Whether the input events of `event_type` run through their stream as
    /// one run ([`Self::dispatch_batch`]): a single stream reads them, it
    /// declares no `.allowed_lateness()`, every op of it treats a batch as
    /// events one by one ([`Self::stream_is_batch_safe`]), and no stream
    /// reads what it gives. Then no window waits for their clock: it feeds
    /// no stream but that one. `memo` keeps the answer for the last type
    /// asked (async-runtime only).
    #[cfg(feature = "async-runtime")]
    fn runs_as_one(&self, event_type: &Arc<str>, memo: &mut Option<(Arc<str>, bool)>) -> bool {
        if let Some((known, answer)) = memo {
            if Arc::ptr_eq(known, event_type) || **known == **event_type {
                return *answer;
            }
        }
        let answer = self.router.get_routes(event_type).is_some_and(|names| {
            let [name] = &names[..] else {
                return false;
            };
            !self.late_data_configs.contains_key(name)
                && self.streams.get(name).is_some_and(|stream| {
                    Self::stream_is_batch_safe(stream) && !output_routed(&self.router, stream)
                })
        });
        *memo = Some((Arc::clone(event_type), answer));
        answer
    }

    /// Run `pending`, input events and what the streams make of them,
    /// through the streams that read them, in FIFO order, each under its
    /// input event's meter, collecting what they emit into `emitted`
    /// (async-runtime only). Consecutive events of one type at one depth
    /// that a single batch-safe stream reads go through it in one pass
    /// (see [`Self::dispatch_batch`]).
    #[cfg(feature = "async-runtime")]
    async fn run_batch_chain(
        &mut self,
        pending: &mut VecDeque<Queued>,
        inputs: &mut Inputs,
        emitted: &mut Vec<Emitted>,
    ) -> Result<(), super::error::EngineError> {
        let max_chain_depth = self.max_chain_depth();
        while let Some((current_event, depth, late_for, input)) = pending.pop_front() {
            if depth >= max_chain_depth {
                warn!(
                    "an event of type {} went round a circle of streams the load could not see; \
                     stopped after {max_chain_depth} streams",
                    current_event.event_type
                );
                continue;
            }

            // Get stream names for this event type (Arc clone is O(1)).
            let stream_names: Arc<[String]> = self
                .router
                .get_routes(&current_event.event_type)
                .cloned()
                .unwrap_or_else(|| Arc::from([]));

            // Gather a run of consecutive pending events of the same type and
            // depth, when the type routes to a single stream (see
            // `dispatch_batch`). Each event keeps its input event.
            let mut run: smallvec::SmallVec<[SharedEvent; 1]> = smallvec::smallvec![current_event];
            let mut owners: smallvec::SmallVec<[InputId; 1]> = smallvec::smallvec![input];
            if stream_names.len() == 1 && late_for.is_none() {
                while let Some((next, next_depth, next_late_for, _)) = pending.front() {
                    if *next_depth == depth
                        && next_late_for.is_none()
                        && next.event_type == run[0].event_type
                    {
                        let (event, _, _, owner) =
                            pending.pop_front().expect("front() just returned Some");
                        run.push(event);
                        owners.push(owner);
                    } else {
                        break;
                    }
                }
            }

            for stream_name in stream_names.iter() {
                if came_late_for(late_for.as_deref(), stream_name) {
                    continue;
                }
                if let Some(stream) = self.streams.get_mut(stream_name) {
                    // Record trace: event routed to stream
                    if self.trace_collector.is_enabled() {
                        self.trace_collector.record(TraceEntry::StreamMatched {
                            stream_name: stream_name.clone(),
                            event_type: run[0].event_type.to_string(),
                        });
                    }

                    // Timed only for the metrics.
                    let start = self.metrics.is_some().then(std::time::Instant::now);

                    if run.len() > 1 && Self::stream_is_batch_safe(stream) {
                        // Stateless run: one pipeline pass over the whole run,
                        // each event under its input event's meter.
                        let mut run_owners = owners.to_vec();
                        let mut emitted_owners = Vec::new();
                        let result = Self::process_stream_run(
                            stream,
                            run.to_vec(),
                            &mut run_owners,
                            &mut emitted_owners,
                            inputs,
                            &self.functions,
                            self.sinks.cache(),
                        )
                        .await?;
                        Self::fold_stream_result(
                            stream,
                            stream_name,
                            result,
                            &mut self.trace_collector,
                            &mut self.output_events_emitted,
                            emitted,
                            pending,
                            depth,
                            |i| emitted_owners[i],
                            |i| run_owners[i],
                        );
                    } else {
                        // Stateful/order-sensitive stream: per-event, each
                        // under its input event's meter, lent on each poll.
                        for (event, &owner) in run.iter().zip(&owners) {
                            let result = {
                                let handled = std::pin::pin!(Self::process_stream_with_functions(
                                    stream,
                                    Arc::clone(event),
                                    &self.functions,
                                    self.sinks.cache(),
                                ));
                                super::budget::lending(inputs.meter(owner), handled).await?
                            };
                            Self::fold_stream_result(
                                stream,
                                stream_name,
                                result,
                                &mut self.trace_collector,
                                &mut self.output_events_emitted,
                                emitted,
                                pending,
                                depth,
                                |_| owner,
                                |_| owner,
                            );
                        }
                    }

                    // Record per-stream processing in Prometheus
                    if let (Some(m), Some(start)) = (&self.metrics, start) {
                        m.record_processing(stream_name, start.elapsed().as_secs_f64());
                    }
                }
            }
        }
        Ok(())
    }

    /// Send what an input event and the close after it emitted, each event
    /// moved out of the list under its input event's meter: a copy the
    /// output takes comes off its bytes (async-runtime only).
    #[cfg(feature = "async-runtime")]
    async fn send_emitted_async(&mut self, emitted: &mut Vec<Emitted>, inputs: &mut Inputs) {
        if let Some(ref m) = self.metrics {
            for (event, _) in emitted.iter() {
                m.record_output_event("pipeline", &event.event_type);
            }
        }
        for (event, owner) in emitted.drain(..) {
            let send = std::pin::pin!(self.send_output_shared_async(event));
            super::budget::lending(inputs.meter(owner), send).await;
        }
    }

    /// The close an input event's clocks call for, as one event at a time
    /// runs it ([`Self::flush_watermark`]); then what `gate` waits for
    /// (async-runtime only).
    #[cfg(feature = "async-runtime")]
    async fn close_after_event_async(
        &mut self,
        gate: Option<&mut CloseGate>,
    ) -> Result<(), super::error::EngineError> {
        let closes = self.pass_closes;
        self.flush_watermark().await?;
        if let Some(gate) = gate {
            self.note_pass(gate, self.pass_closes != closes);
        }
        Ok(())
    }

    /// Synchronous batch processing for maximum throughput.
    /// Use this when no .to() sink operations are in the pipeline (e.g., benchmark mode).
    /// Avoids async runtime overhead completely.
    ///
    /// A batch gives what its events give one at a time. Each event runs in
    /// turn: its lateness, its clock, the streams that read it and the
    /// streams below; then the close its clocks call for; then what they
    /// emitted goes out, and the next event runs. A close that can close
    /// nothing is left out (see `CloseGate`).
    pub fn process_batch_sync(
        &mut self,
        events: Vec<Event>,
    ) -> Result<(), super::error::EngineError> {
        let _budget = super::budget::enter(self.eval_budget);
        let _outside = super::budget::begin_input(None);
        // A fenced engine has lost ownership of its partition: refuse before
        // anything is emitted, mutated or acknowledged. See `Engine::fence`.
        if self.is_fenced() {
            return Err(super::error::EngineError::Fenced);
        }
        if events.is_empty() {
            return Ok(());
        }

        let batch_size = events.len();
        self.events_processed += batch_size as u64;
        self.observe_pause_on_ingest(batch_size);

        // Each event of the batch is an input event with a budget of its own.
        let mut inputs = Inputs::new(self.event_budget, batch_size);
        // What the streams make of an input event, in FIFO order (critical
        // for sequence patterns!). The input event runs at once, so the list
        // takes no room until a stream reads what another makes.
        let mut pending: VecDeque<Queued> = VecDeque::new();
        // What an input event and the close after it emitted, each with its
        // input event.
        let mut emitted: Vec<Emitted> = Vec::new();
        let max_chain_depth = self.max_chain_depth();
        let mut gate = self.batch_gate(batch_size);
        let last = batch_size - 1;

        for (i, mut event) in events.into_iter().enumerate() {
            // Placed first: an event with no usable time moves no type's
            // clock (see `place`).
            let readable = self.note_time(&mut event);
            let event = Arc::new(event);
            let at = event.timestamp;
            // A pass left out goes before an event behind the clocks, which
            // the clocks it moves judge, and before an event that starts the
            // clock of a type feeding a stream's (see `CloseGate`).
            if gate
                .as_mut()
                .is_some_and(|gate| gate.owed_before(at, &event.event_type, readable))
            {
                self.close_after_event(&mut inputs, &mut emitted, gate.as_mut())?;
            }
            // The pass every dispatch path shares drops a late event, or
            // sends it to a side output, and moves the clock of its type
            // (see `pre_dispatch_watermark`).
            let input = inputs.add();
            let ran = match self.pre_dispatch_input(&event, readable, &mut inputs, input) {
                Lateness::Read(late_for) => {
                    let first = (event, 0, late_for, input);
                    self.run_sync_chain(
                        first,
                        &mut pending,
                        &mut inputs,
                        &mut emitted,
                        max_chain_depth,
                    )?;
                    true
                }
                Lateness::Dropped => false,
            };
            // Then every window its clocks have passed closes, upstream
            // first, whichever stream or partition its last event belonged
            // to. A pass follows the last event of the batch, due or not.
            let due = i == last
                || gate
                    .as_mut()
                    .is_none_or(|gate| gate.due_after(at, readable, ran));
            if due {
                self.close_after_event(&mut inputs, &mut emitted, gate.as_mut())?;
            } else {
                self.pass_left_out(gate.as_ref());
            }
            if !emitted.is_empty() {
                self.send_emitted(&mut emitted, &mut inputs);
            }
        }

        Ok(())
    }

    /// Run an input event, `first`, then what the streams make of it,
    /// through the streams that read them, in FIFO order (critical for
    /// sequence patterns!), each under its input event's meter. `pending`
    /// holds what the streams make, and is empty when the chain is done.
    fn run_sync_chain(
        &mut self,
        first: Queued,
        pending: &mut VecDeque<Queued>,
        inputs: &mut Inputs,
        emitted: &mut Vec<Emitted>,
        max_chain_depth: usize,
    ) -> Result<(), super::error::EngineError> {
        let mut first = Some(first);
        while let Some((current_event, depth, late_for, input)) =
            first.take().or_else(|| pending.pop_front())
        {
            if depth >= max_chain_depth {
                warn!(
                    "an event of type {} went round a circle of streams the load could not see; \
                     stopped after {max_chain_depth} streams",
                    current_event.event_type
                );
                continue;
            }
            let _input = inputs.lend(input);
            self.dispatch_sync_event(
                current_event,
                depth,
                late_for.as_deref(),
                input,
                pending,
                emitted,
            )?;
        }
        Ok(())
    }

    /// The close an input event's clocks call for, as one event at a time
    /// runs it: every window they have passed, with an idle grace a type
    /// gone quiet having moved on too, collected into `emitted`. Then what
    /// `gate` waits for.
    fn close_after_event(
        &mut self,
        inputs: &mut Inputs,
        emitted: &mut Vec<Emitted>,
        gate: Option<&mut CloseGate>,
    ) -> Result<(), super::error::EngineError> {
        if self.idle_grace.is_some() {
            self.advance_quiet_sources(std::time::Instant::now());
        }
        let closes = self.pass_closes;
        self.close_windows_into(CloseAt::Clock, inputs, emitted)?;
        if let Some(gate) = gate {
            self.note_pass(gate, self.pass_closes != closes);
        }
        Ok(())
    }

    /// Send what was emitted (non-blocking, to avoid async overhead), each
    /// event moved out of the list under its input event's meter: a copy
    /// the output takes comes off that input event's bytes.
    fn send_emitted(&mut self, emitted: &mut Vec<Emitted>, inputs: &mut Inputs) {
        for (event, input) in emitted.drain(..) {
            let _input = inputs.lend(input);
            self.send_output_shared(event);
        }
    }

    /// Move the clock of an input event's type to its timestamp when later,
    /// or start it there, whether a stream reads the event or every stream
    /// of its type drops it ([`Self::pre_dispatch_watermark`]). With an idle
    /// grace set, the type's silence counts from now.
    fn observe_source_clock(&mut self, event: &SharedEvent) {
        match self.source_clocks.get_mut(&*event.event_type) {
            Some(clock) => {
                if event.timestamp > *clock {
                    *clock = event.timestamp;
                }
            }
            None => self.start_clock(&event.event_type, event.timestamp),
        }
        if self.idle_grace.is_some() {
            let now = std::time::Instant::now();
            self.first_read.get_or_insert((event.timestamp, now));
            match self.source_seen.get_mut(&*event.event_type) {
                Some((latest, seen_at)) => {
                    if event.timestamp > *latest {
                        *latest = event.timestamp;
                    }
                    *seen_at = now;
                }
                None => {
                    self.source_seen
                        .insert(event.event_type.to_string(), (event.timestamp, now));
                }
            }
        }
    }

    /// Start the clock of `event_type` at `at`: at its first input event
    /// with a usable time, even one that every stream of its type drops for
    /// coming too late ([`Self::pre_dispatch_watermark`]), or at the first
    /// watermark a host gives of it. Until then the clocks leave out a type
    /// that streams make ([`Graph::input_of`]): they are worked out again,
    /// with it.
    pub(super) fn start_clock(&mut self, event_type: &str, at: DateTime<Utc>) {
        self.source_clocks.insert(event_type.to_string(), at);
        if !self.made_unclocked.is_empty() && self.made_unclocked.contains(event_type) {
            self.forget_what_clocks_wait_for();
        }
    }

    /// For a live host: once an input event type has sent nothing for
    /// `grace` of wall-clock time, its event time moves on with the wall
    /// clock, less the grace (events still in flight may be that late), so
    /// the windows it feeds close even when it has nothing more to say. A
    /// brute force on a sparse source is then raised about a grace after its
    /// window ends, instead of whenever that source speaks again.
    ///
    /// `None`, the default, judges a program in event time alone, which a
    /// replay needs: the same events give the same alerts however fast they
    /// are fed. [`Self::tick_sync_at`] applies it while nothing arrives.
    pub fn set_idle_grace(&mut self, grace: Option<std::time::Duration>) {
        self.idle_grace = grace;
        if grace.is_none() {
            self.source_seen.clear();
            self.first_read = None;
            self.unread_clock = None;
        }
        self.seed_quiet_sources();
    }

    /// Start counting silence from now for every type whose clock is known
    /// but that has not been read since (a restored snapshot, a grace just
    /// set), and for the types not read yet, from the latest time read.
    pub(super) fn seed_quiet_sources(&mut self) {
        if self.idle_grace.is_none() {
            return;
        }
        let now = std::time::Instant::now();
        for (source, clock) in &self.source_clocks {
            self.source_seen
                .entry(source.clone())
                .or_insert((*clock, now));
        }
        if self.first_read.is_none() {
            if let Some(latest) = self.source_clocks.values().max() {
                self.first_read = Some((*latest, now));
            }
        }
    }

    /// Move the clock of every type that has been quiet past the grace to
    /// its latest event time plus the silence beyond the grace, as of `now`.
    pub(super) fn advance_quiet_sources(&mut self, now: std::time::Instant) {
        let Some(grace) = self.idle_grace else {
            return;
        };
        for (source, (latest, seen_at)) in &self.source_seen {
            let silent = now.saturating_duration_since(*seen_at);
            let Some(beyond) = silent.checked_sub(grace) else {
                continue;
            };
            let moved = time_range::add_std(*latest, beyond);
            match self.source_clocks.get_mut(source) {
                Some(clock) => {
                    if moved > *clock {
                        *clock = moved;
                    }
                }
                None => {
                    self.source_clocks.insert(source.clone(), moved);
                }
            }
        }
        // A type not read yet has been quiet since the first event read.
        self.unread_clock = self.first_read.and_then(|(first, read_at)| {
            let beyond = now.saturating_duration_since(read_at).checked_sub(grace)?;
            Some(time_range::add_std(first, beyond))
        });
    }

    /// Close, as of `now`, the windows that time has closed while nothing
    /// arrived: with an idle grace set, a quiet type's event time has moved
    /// on (see [`Self::set_idle_grace`]). A live host calls it when it has
    /// had nothing to feed for a while; without a grace it only closes what
    /// the clocks already passed. What is emitted is collected like the
    /// output of a batch.
    pub fn tick_sync_at(
        &mut self,
        now: std::time::Instant,
    ) -> Result<(), super::error::EngineError> {
        let _budget = super::budget::enter(self.eval_budget);
        let _outside = super::budget::begin_input(None);
        self.advance_quiet_sources(now);
        self.close_windows_sync(CloseAt::Clock)
    }

    /// The streams holding a time window or an absence, upstream first, so
    /// that at one instant a pass closes a stream before the streams below
    /// it (`pass`), each with what its clock waits for and the streams
    /// above and below it (see [`WindowCloser`]). The
    /// streams below a stream read the types its results carry
    /// ([`StreamDefinition::carries`]). Worked out once per set
    /// of streams, and again when a type that streams make first comes from
    /// outside ([`Self::start_clock`]).
    fn window_close_order(&mut self) -> Arc<[WindowCloser]> {
        if let Some(order) = &self.window_close_order {
            return Arc::clone(order);
        }
        let routes = self.router.all_routes();

        /// Each stream below `name` (the streams that read the types its
        /// results carry), then `name`.
        fn downstream_first<'a>(
            name: &'a str,
            streams: &'a FxHashMap<String, StreamDefinition>,
            routes: &'a FxHashMap<String, Arc<[String]>>,
            seen: &mut rustc_hash::FxHashSet<&'a str>,
            post: &mut Vec<&'a str>,
        ) {
            if !seen.insert(name) {
                return;
            }
            let carried = streams
                .get(name)
                .map_or(&[][..], |stream| &stream.carries[..]);
            for ty in carried {
                for child in routes.get(&**ty).into_iter().flat_map(|c| c.iter()) {
                    downstream_first(child, streams, routes, seen, post);
                }
            }
            post.push(name);
        }

        let mut names: Vec<&str> = self.streams.keys().map(String::as_str).collect();
        names.sort_unstable();
        let mut seen = rustc_hash::FxHashSet::default();
        let mut post = Vec::with_capacity(names.len());
        for name in names {
            downstream_first(name, &self.streams, routes, &mut seen, &mut post);
        }
        let mut graph = self.graph();
        let mut closers: Vec<WindowCloser> = post
            .into_iter()
            .rev()
            .filter_map(|name| {
                let stream = self.streams.get(name)?;
                let absences = Self::completes_on_time(stream);
                let windows = stream.operations.iter().any(Self::is_time_window);
                (absences || windows).then_some((
                    name,
                    absences,
                    windows,
                    gate::keyed_sessions(stream),
                ))
            })
            .map(|(name, absences, windows, keyed_sessions)| {
                let upstream = graph.input_of(name);
                let out_of_order = self.window_out_of_order.get(name).copied();
                WindowCloser {
                    stream: name.to_string(),
                    lag: WindowCloser::lag_of(&upstream.types, out_of_order),
                    sources: upstream.types.into_boxed_slice(),
                    place: 0,
                    clocks: Box::default(),
                    held_by: upstream.held_by.into_boxed_slice(),
                    absences,
                    windows,
                    keyed_sessions,
                    out_of_order,
                    below: Box::default(),
                    above: Box::default(),
                    due_below_after: None,
                    goes_on: self.streams.get(name).and_then(Self::window_span),
                    held_at: Box::default(),
                    completers: Box::default(),
                }
            })
            .collect();
        let unclocked: Vec<String> = graph.unclocked.iter().map(|t| t.to_string()).collect();
        // Each type feeding a stream, once: a pass reads its clock there.
        let pass_sources = &mut self.pass_sources;
        pass_sources.clear();
        for (place, closer) in closers.iter_mut().enumerate() {
            closer.place = place;
            closer.clocks = closer
                .sources
                .iter()
                .map(|(source, behind)| {
                    let place = match pass_sources.iter().position(|s| s == source) {
                        Some(place) => place,
                        None => {
                            pass_sources.push(source.clone());
                            pass_sources.len() - 1
                        }
                    };
                    (place, *behind)
                })
                .collect();
        }
        self.pass_clocks.clear();
        self.pass_clocks.resize(self.pass_sources.len(), None);
        self.pass_patterns = closers.iter().any(|closer| closer.absences);
        self.patterns_read.clear();
        if self.pass_patterns {
            self.patterns_read.resize(closers.len(), false);
        }
        let (reached, held_at): (Vec<Reached>, Vec<HeldAt>) = {
            let place: FxHashMap<&str, usize> = closers
                .iter()
                .enumerate()
                .map(|(idx, closer)| (closer.stream.as_str(), idx))
                .collect();
            let holding: FxHashMap<&str, Box<[Arc<str>]>> = closers
                .iter()
                .filter(|closer| closer.absences)
                .filter_map(|closer| {
                    let sase = self.streams.get(&closer.stream)?.sase_engine.as_ref()?;
                    Some((closer.stream.as_str(), sase.holding_types()))
                })
                .collect();
            let reached = closers
                .iter()
                .map(|closer| self.closers_reached(&closer.stream, &place, routes, &holding))
                .collect();
            let held_at = closers
                .iter()
                .map(|closer| {
                    closer
                        .held_by
                        .iter()
                        .filter_map(|(pattern, behind)| {
                            Some((*place.get(pattern.as_str())?, *behind))
                        })
                        .collect()
                })
                .collect();
            (reached, held_at)
        };
        let mut completers: Vec<Vec<usize>> = vec![Vec::new(); closers.len()];
        for (idx, reached) in reached.iter().enumerate() {
            for &pattern in &reached.completes {
                completers[pattern].push(idx);
            }
        }
        let reached: Vec<Vec<(usize, Option<Duration>)>> =
            reached.into_iter().map(|reached| reached.below).collect();
        let mut above: Vec<Vec<(usize, Option<Duration>)>> = vec![Vec::new(); closers.len()];
        for (idx, reached) in reached.iter().enumerate() {
            for &(below, behind) in reached {
                above[below].push((idx, behind));
            }
        }
        let opens: Vec<Duration> = closers
            .iter()
            .map(|closer| {
                self.streams
                    .get(&closer.stream)
                    .map_or_else(Duration::zero, |stream| {
                        pass::opens_after(stream, closer.absences)
                    })
            })
            .collect();
        for ((((closer, reached), above), held_at), completers) in closers
            .iter_mut()
            .zip(reached)
            .zip(above)
            .zip(held_at)
            .zip(completers)
        {
            closer.held_at = held_at;
            closer.completers = completers.into_boxed_slice();
            closer.due_below_after = reached
                .iter()
                .filter_map(|&(below, behind)| {
                    Some(opens[below].checked_sub(&behind?).unwrap_or(Duration::MIN))
                })
                .min()
                .map(|least| {
                    least
                        .checked_sub(&Duration::nanoseconds(1))
                        .unwrap_or(Duration::MIN)
                });
            let mut below: Vec<usize> = reached.into_iter().map(|(below, _)| below).collect();
            below.sort_unstable();
            closer.below = below.into_boxed_slice();
            closer.above = above.into_boxed_slice();
        }
        let order: Arc<[WindowCloser]> = closers.into();
        self.made_unclocked.extend(unclocked);
        self.window_close_order = Some(Arc::clone(&order));
        order
    }

    /// The streams below `name` that hold a time window or an absence, by
    /// their place in close order (`place`): those that read the type its
    /// results carry, and so on through any chain of streams. Each comes
    /// with how far before the last instant of a close of `name` what that
    /// close gives can reach it ([`WindowCloser::above`]), the most of its
    /// ways there. With them, the patterns among them that what it gives
    /// reaches as a type that holds their deadlines back (`holding`, each
    /// pattern's [`crate::sase::SaseEngine::holding_types`]).
    fn closers_reached(
        &self,
        name: &str,
        place: &FxHashMap<&str, usize>,
        routes: &FxHashMap<String, Arc<[String]>>,
        holding: &FxHashMap<&str, Box<[Arc<str>]>>,
    ) -> Reached {
        // How far back what reaches each stream can be. A way that reaches a
        // stream again only matters further back, and a stream reached
        // further back more times than there are streams ends in `None`: a
        // cycle, which the load does not let a program make, does that, and
        // so can the ways down a ladder of merges, which double at each step.
        // Below a count window of more than one event whose events go on,
        // the load lets no stream hold a time window or an absence (E017).
        let mut reach: FxHashMap<&str, Option<Duration>> = FxHashMap::default();
        let mut visits: FxHashMap<&str, usize> = FxHashMap::default();
        let gives = |stream: &StreamDefinition, behind: Option<Duration>| {
            let behind = behind?;
            let span = Self::window_span(stream).unwrap_or_else(Duration::zero);
            Some(behind.checked_add(&span).unwrap_or(Duration::MAX))
        };
        let mut stack: Vec<(&str, Option<Duration>)> = match self.streams.get(name) {
            Some(stream) => vec![(name, gives(stream, Some(Duration::zero())))],
            None => Vec::new(),
        };
        let mut completes: Vec<usize> = Vec::new();
        while let Some((above, behind)) = stack.pop() {
            let Some(stream) = self.streams.get(above) else {
                continue;
            };
            let children = stream.carries.iter().flat_map(|carried| {
                routes
                    .get(&**carried)
                    .into_iter()
                    .flat_map(|c| c.iter())
                    .map(move |child| (child.as_str(), carried))
            });
            for (child, carried) in children {
                // What reaches a pattern as a type that holds its deadlines
                // back can complete its waits.
                if child != name
                    && holding
                        .get(child)
                        .is_some_and(|types| types.iter().any(|t| **t == **carried))
                {
                    if let Some(&pattern) = place.get(child) {
                        if !completes.contains(&pattern) {
                            completes.push(pattern);
                        }
                    }
                }
                let further = match reach.get(child) {
                    None => true,
                    Some(None) => false,
                    Some(Some(was)) => behind.is_none_or(|behind| behind > *was),
                };
                if !further || child == name {
                    continue;
                }
                let visit = visits.entry(child).or_default();
                *visit += 1;
                let behind = behind.filter(|_| *visit <= self.streams.len());
                reach.insert(child, behind);
                if let Some(stream) = self.streams.get(child) {
                    stack.push((child, gives(stream, behind)));
                }
            }
        }
        let mut below: Vec<(usize, Option<Duration>)> = reach
            .into_iter()
            .filter_map(|(stream, behind)| Some((*place.get(stream)?, behind)))
            .collect();
        below.sort_unstable_by_key(|&(idx, _)| idx);
        Reached { below, completes }
    }

    /// The input event types the clock of `stream` waits for, when it holds
    /// a time window or an absence (see [`WindowCloser`]).
    #[cfg(test)]
    pub(super) fn close_sources(&mut self, stream: &str) -> Option<Vec<String>> {
        self.window_close_order()
            .iter()
            .find(|closer| closer.stream == stream)
            .map(|closer| closer.sources.iter().map(|(t, _)| t.clone()).collect())
    }

    /// Whether time completes some of a stream's matches: an absence, or a
    /// closure that ends its pattern under `.longest()` or `.subsets()`.
    /// The validator gives the same answer on the syntax tree (E017,
    /// `session_reads_agreement_tests`).
    pub(super) fn completes_on_time(stream: &StreamDefinition) -> bool {
        stream.sase_engine.as_ref().is_some_and(|sase| {
            sase.time_semantics() == crate::sase::TimeSemantics::EventTime
                && sase.completes_on_time()
        })
    }

    /// Whether an op holds events for a span of event time.
    fn is_time_window(op: &RuntimeOp) -> bool {
        Self::time_span(op).is_some()
    }

    /// How far before its stream's clock a stream may still date what it
    /// gives, past its `.watermark()`: the span of its time window when the
    /// window's events go on without an `.aggregate()`, and nothing
    /// otherwise.
    ///
    /// - A tumbling or sliding window whose events go on without an
    ///   `.aggregate()` gives each event at its own time, up to the window's
    ///   size before the clock that closes it ([`Self::time_span`]).
    /// - A session window whose events go on gives each event at its own
    ///   time when its session closes, and nothing bounds how far before
    ///   the clock that is: events out of order that join a session take
    ///   it back as far as where the session before it closed. No stream
    ///   that closes on the clock reads one, through any chain of streams:
    ///   the load refuses that program (E017,
    ///   `varpulis_core::validate::session_reads`). Its gap holds back no
    ///   window and no pattern.
    /// - A time window that feeds an `.aggregate()` gives each result at
    ///   its window's last instant, which the clock that closes the window
    ///   has just passed. No window opens whose last instant its clock has
    ///   passed: the event that would open it is late. So every result
    ///   still to come is dated at or after the clock that closed the last
    ///   window, and the streams below wait for no more than its
    ///   `.watermark()`. The ops after the window in its stream run on each
    ///   window it gives, the windows and patterns among them aside
    ///   ([`pipeline::SkipFlags::for_post_window`]), so every event it
    ///   passes on comes out of the `.aggregate()` or after it, at the
    ///   time the `.aggregate()` gave.
    /// - A join's `.window()` is how far apart the events of a match can
    ///   be, and it dates each result at the latest event of the pair,
    ///   which its sources' clocks have reached: a time window below the
    ///   join waits for those clocks and no longer.
    ///
    /// A pass takes the closes of all the streams in time order, upstream
    /// first at one instant, and a close that what a stream above gave
    /// makes due right after the close that made it due (`pass`), or, at
    /// the end of the input, before what that close gives reaches any
    /// stream ([`Self::complete_passed`]): what a close gives reaches the
    /// streams below before their next close, and a stream below closes no
    /// further than what the streams above still have due can reach it,
    /// this span before the last instant of each ([`WindowCloser::above`]).
    fn window_span(stream: &StreamDefinition) -> Option<Duration> {
        if stream.join_buffer.is_some() {
            return None;
        }
        let (idx, span) = stream
            .operations
            .iter()
            .enumerate()
            .find_map(|(idx, op)| Some((idx, Self::time_span(op)?)))?;
        let aggregated = stream.operations[idx + 1..].iter().any(|op| {
            matches!(
                op,
                RuntimeOp::Aggregate(_) | RuntimeOp::PartitionedAggregate(_)
            )
        });
        (!aggregated).then_some(span)
    }

    /// The span of event time a time window covers: its size, or a session
    /// window's gap; `None` for a count window. A tumbling or sliding window
    /// still open holds no event more than its size before its stream's
    /// clock.
    fn time_span(op: &RuntimeOp) -> Option<Duration> {
        let RuntimeOp::Window(window) = op else {
            return None;
        };
        match window {
            WindowType::Tumbling(w) => Some(w.duration()),
            WindowType::Sliding(w) => Some(w.window_size()),
            WindowType::Session(w) => Some(w.gap()),
            WindowType::PartitionedTumbling(w) => Some(w.duration()),
            WindowType::PartitionedSliding(w) => Some(w.window_size()),
            WindowType::PartitionedSession(w) => Some(w.gap()),
            WindowType::Count(_) | WindowType::SlidingCount(_) => None,
        }
    }

    /// Close the windows `at` calls for, send what they emit, and pass what
    /// they output to the streams below. See [`CloseAt`].
    pub(super) fn close_windows_sync(
        &mut self,
        at: CloseAt,
    ) -> Result<(), super::error::EngineError> {
        let mut inputs = Inputs::new(self.event_budget, 0);
        let mut emitted_batch = Vec::new();
        self.close_windows_into(at, &mut inputs, &mut emitted_batch)?;
        self.send_emitted(&mut emitted_batch, &mut inputs);
        Ok(())
    }

    /// [`Self::close_windows_sync`], collecting what is emitted into
    /// `emitted_batch` so it goes out in order with what the input events
    /// emit.
    /// Each close is an input event of `inputs`, whose meter holds until
    /// what it emitted is sent.
    fn close_windows_into(
        &mut self,
        at: CloseAt,
        inputs: &mut Inputs,
        emitted_batch: &mut Vec<Emitted>,
    ) -> Result<(), super::error::EngineError> {
        let order = self.window_close_order();
        // A call dropped in a pass leaves it set.
        self.end_pass = false;
        if let [closer] = &order[..] {
            if let Some((wm, absences_at)) = self.close_times::<false>(closer, at) {
                self.close_stream(closer, wm, absences_at, wm, inputs, emitted_batch)?;
            }
            return Ok(());
        }
        self.read_pass_clocks();
        // The patterns that time completes hold what the pass gives them
        // from its first close that runs something (`hold_in_pass`), or
        // from its start after a dropped call (`begin_hold`); with none,
        // nothing is held.
        if self.pass_patterns {
            self.begin_hold();
        }
        self.end_pass = at == CloseAt::EndOfInput;
        let closed = self.close_several_into(&order, at, inputs, emitted_batch);
        let ran = if self.pass_hold == PassHold::On {
            debug_assert!(
                closed.is_err() || self.earliest_held(&order).is_none(),
                "a pass left a match held"
            );
            let given = self.give_held(&order, inputs, emitted_batch);
            self.set_in_pass(&order, false);
            closed.and(given)
        } else {
            // No close ran anything: no pattern took anything from the pass.
            closed
        };
        self.pass_hold = PassHold::Off;
        self.end_pass = false;
        ran
    }

    /// Read the clock of each type feeding the streams of a pass of several
    /// streams as it starts (`pass_clocks`): no clock moves in a pass, and
    /// its streams read them there ([`Self::close_times`]).
    fn read_pass_clocks(&mut self) {
        for (clock, source) in self.pass_clocks.iter_mut().zip(&*self.pass_sources) {
            *clock = self.source_clocks.get(source.as_str()).copied();
        }
    }

    /// As a pass of several streams starts, with a pattern that time
    /// completes in the close order: the patterns hold what the pass gives
    /// them from its first close that runs something
    /// ([`Self::hold_in_pass`]). After a call dropped in a pass, which left
    /// them holding ([`PassHold::On`]), the pass holds from its start, with
    /// every pattern of its close order, one that a reload since brought in
    /// included: it gives what they hold, each at its time, and ends the
    /// hold.
    #[inline]
    fn begin_hold(&mut self) {
        if self.pass_hold == PassHold::On {
            self.start_holding();
        } else {
            self.pass_hold = PassHold::Pending;
        }
    }

    /// Before a close of a pass of several streams runs anything: from then
    /// on, the patterns that time completes hold what the cleanup of an
    /// event the pass gives them completes ([`Self::set_in_pass`]). Until a
    /// close runs something, none has taken anything from the pass, and
    /// none holds a match ([`PassHold::Pending`]); a pass that a dropped
    /// call left holding holds from its start ([`Self::begin_hold`]).
    /// Outside a pass of several streams the hold is never `Pending`
    /// ([`PassHold`]), so the close of a stream alone, which calls this
    /// too, starts no hold.
    #[inline]
    fn hold_in_pass(&mut self) {
        if self.pass_hold == PassHold::Pending {
            self.start_holding();
        }
    }

    /// [`Self::hold_in_pass`] at the first close of the pass that runs
    /// something, and [`Self::begin_hold`] after a dropped call.
    #[inline(never)]
    fn start_holding(&mut self) {
        self.pass_hold = PassHold::On;
        let order = self.window_close_order();
        self.set_in_pass(&order, true);
    }

    /// While `in_pass` holds, the patterns of `order` that time completes
    /// hold a match that the cleanup of an event the pass gives them
    /// completes, dated after that event, and the pass gives it at its
    /// deadline (`SaseEngine::set_in_pass`).
    fn set_in_pass(&mut self, order: &[WindowCloser], in_pass: bool) {
        for closer in order.iter().filter(|closer| closer.absences) {
            let stream = self.streams.get_mut(&closer.stream);
            if let Some(sase) = stream.and_then(|stream| stream.sase_engine.as_mut()) {
                sase.set_in_pass(in_pass);
            }
        }
    }

    /// The pattern of `order` that holds the earliest match, and that
    /// match's time; at one time, the first in close order.
    fn earliest_held(&self, order: &[WindowCloser]) -> Option<(usize, DateTime<Utc>)> {
        let mut earliest: Option<(usize, DateTime<Utc>)> = None;
        for (idx, closer) in order.iter().enumerate() {
            if !closer.absences {
                continue;
            }
            let held = self
                .streams
                .get(&closer.stream)
                .and_then(|stream| stream.sase_engine.as_ref())
                .and_then(|sase| sase.earliest_held());
            if let Some(at) = held {
                if earliest.is_none_or(|(_, was)| at < was) {
                    earliest = Some((idx, at));
                }
            }
        }
        earliest
    }

    /// Last in a pass, what its patterns still hold, which the closes of a
    /// pass that stopped early leave: in time order, each through the rest
    /// of its stream and the streams below. Nothing is held after it.
    fn give_held(
        &mut self,
        order: &[WindowCloser],
        inputs: &mut Inputs,
        emitted_batch: &mut Vec<Emitted>,
    ) -> Result<(), super::error::EngineError> {
        while let Some((idx, at)) = self.earliest_held(order) {
            let stream_name = &order[idx].stream;
            let through = time_range::add(at, Duration::nanoseconds(1));
            let collected = self
                .streams
                .get_mut(stream_name)
                .and_then(|stream| Self::collect_absences(stream, None, through));
            let Some((sequence_idx, matches)) = collected else {
                self.drop_held(order);
                break;
            };
            self.pass_closes += 1;
            let input = inputs.add();
            let _input = inputs.lend(input);
            let ran = self.run_closed(
                stream_name,
                matches,
                sequence_idx + 1,
                pipeline::SkipFlags::none(),
                None,
                input,
                emitted_batch,
            );
            if ran.is_err() {
                self.drop_held(order);
                return ran;
            }
        }
        Ok(())
    }

    /// Drop what the patterns of `order` still hold: nothing, unless a
    /// close failed while it gave them.
    fn drop_held(&mut self, order: &[WindowCloser]) {
        for closer in order.iter().filter(|closer| closer.absences) {
            let stream = self.streams.get_mut(&closer.stream);
            if let Some(sase) = stream.and_then(|stream| stream.sase_engine.as_mut()) {
                drop(sase.take_held_before(DateTime::<Utc>::MAX_UTC));
            }
        }
    }

    /// A nanosecond past the latest match the pattern of `closer` holds in
    /// a pass ([`pass::held_through`]), those a dropped call left included
    /// ([`Self::begin_hold`]); `None` when it holds none, as while the hold
    /// is `Pending` ([`PassHold`]).
    #[inline]
    fn held_through(&self, closer: &WindowCloser) -> Option<DateTime<Utc>> {
        if !closer.absences || self.pass_hold != PassHold::On {
            return None;
        }
        pass::held_through(self.streams.get(&closer.stream)?)
    }

    /// [`Self::close_windows_into`] when it has several streams to close.
    fn close_several_into(
        &mut self,
        order: &[WindowCloser],
        at: CloseAt,
        inputs: &mut Inputs,
        emitted_batch: &mut Vec<Emitted>,
    ) -> Result<(), super::error::EngineError> {
        // Upstream first, as long as the closes come in time order that way;
        // then in order (see `pass`).
        let mut waiting = None;
        let mut ahead_of = None;
        for (idx, closer) in order.iter().enumerate() {
            let ahead = (ahead_of.is_some_and(|ahead| idx > ahead) && closer.steady())
                .then(|| self.pass_times[idx]);
            let times = match ahead {
                Some(ahead) => ahead.times,
                None => self.close_times::<true>(closer, at),
            };
            let Some((wm, absences_at)) = times else {
                continue;
            };
            if ahead.is_some_and(|ahead| ahead.quiet) {
                self.move_clock(closer, wm);
                continue;
            }
            let due = match self.settle(closer, (wm, absences_at)) {
                Settle::Quiet => continue,
                Settle::Close(collected) => {
                    self.close_collected(closer, wm, collected, inputs, emitted_batch)?;
                    continue;
                }
                Settle::Due(due) => due,
            };
            if waiting.is_some() {
                return self.close_in_order(order, at, inputs, emitted_batch);
            }
            if closer.below.is_empty() {
                waiting = Some((idx, wm, absences_at));
                continue;
            }
            // The matches its pattern holds are due too, however far.
            let limit = absences_at.map_or(wm, |at| at.max(wm));
            let limit = match self.held_through(closer) {
                Some(held) => held.max(limit),
                None => limit,
            };
            let through = self.alone_through(order, idx, due, limit, at, &mut ahead_of);
            if through < due {
                return self.close_in_order(order, at, inputs, emitted_batch);
            }
            self.close_stream(
                closer,
                wm.min(through),
                absences_at.map(|at| at.min(through)),
                through,
                inputs,
                emitted_batch,
            )?;
            if through < limit {
                match self.settle(closer, (wm, absences_at)) {
                    Settle::Quiet => {}
                    Settle::Close(collected) => {
                        self.close_collected(closer, wm, collected, inputs, emitted_batch)?;
                    }
                    Settle::Due(_) => return self.close_in_order(order, at, inputs, emitted_batch),
                }
            }
        }
        if let Some((idx, wm, absences_at)) = waiting {
            let all = DateTime::<Utc>::MAX_UTC;
            self.close_stream(&order[idx], wm, absences_at, all, inputs, emitted_batch)?;
        }
        Ok(())
    }

    /// The closes of a pass `at` that need putting in order, in the order
    /// of the pass (see `pass`), then each stream in close order on the
    /// close times it has at its turn: what is due closes, which is nothing
    /// after the steps, and its windows and pattern take its close times as
    /// the clock they were last closed at.
    fn close_in_order(
        &mut self,
        order: &[WindowCloser],
        at: CloseAt,
        inputs: &mut Inputs,
        emitted_batch: &mut Vec<Emitted>,
    ) -> Result<(), super::error::EngineError> {
        let mut pass = self.pass_order(order, at);
        while let Some(step) = pass.next_step(order) {
            let closer = &order[step.idx];
            self.close_stream(
                closer,
                step.windows_at,
                step.absences_at,
                step.held_at,
                inputs,
                emitted_batch,
            )?;
            if !self.after_pass_step(order, &mut pass, step, at) {
                break;
            }
        }
        for closer in order {
            if let Some((wm, absences_at)) = self.close_times::<true>(closer, at) {
                let all = DateTime::<Utc>::MAX_UTC;
                self.close_stream(closer, wm, absences_at, all, inputs, emitted_batch)?;
            }
        }
        Ok(())
    }

    /// Close in the stream of `closer` what is due by `wm` and
    /// `absences_at` ([`Self::close_times`]): its absences, with the
    /// matches its pattern holds in a pass dated before `held_at`, then its
    /// windows. Each run through the rest of the stream and the streams
    /// below, and what each emits is collected into `emitted_batch`.
    fn close_stream(
        &mut self,
        closer: &WindowCloser,
        wm: DateTime<Utc>,
        absences_at: Option<DateTime<Utc>>,
        held_at: DateTime<Utc>,
        inputs: &mut Inputs,
        emitted_batch: &mut Vec<Emitted>,
    ) -> Result<(), super::error::EngineError> {
        let collected = if closer.absences {
            let Some(stream) = self.streams.get_mut(&closer.stream) else {
                return Ok(());
            };
            Self::collect_absences(stream, absences_at, held_at)
        } else {
            None
        };
        self.close_collected(closer, wm, collected, inputs, emitted_batch)
    }

    /// The rest of a close of the stream of `closer` ([`Self::close_stream`])
    /// once its pattern has completed what is due, `collected`
    /// ([`Self::collect_absences`]): the matches, then its windows by `wm`.
    fn close_collected(
        &mut self,
        closer: &WindowCloser,
        wm: DateTime<Utc>,
        collected: Option<(usize, Vec<SharedEvent>)>,
        inputs: &mut Inputs,
        emitted_batch: &mut Vec<Emitted>,
    ) -> Result<(), super::error::EngineError> {
        let stream_name = &closer.stream;
        if let Some((sequence_idx, matches)) = collected {
            self.pass_closes += 1;
            self.hold_in_pass();
            // The matches completed at once are one input event.
            let input = inputs.add();
            let _input = inputs.lend(input);
            self.run_closed(
                stream_name,
                matches,
                sequence_idx + 1,
                pipeline::SkipFlags::none(),
                None,
                input,
                emitted_batch,
            )?;
        }
        if !closer.windows {
            return Ok(());
        }
        // The windows close a few at a time, each an input event, and what
        // each gives is dated at its last instant.
        let mut closed = false;
        while let Some(stream) = self.streams.get_mut(stream_name) {
            let Some(window_idx) = Self::collect_clock_closes(stream, wm, &mut self.closes) else {
                break;
            };
            closed = true;
            self.hold_in_pass();
            let mut closes = std::mem::take(&mut self.closes);
            let more = closes.len() == CLOSES_AT_ONCE;
            // `drain` keeps the list's room for the next close.
            #[allow(clippy::iter_with_drain)]
            for (ended, expired) in closes.drain(..) {
                let input = inputs.add();
                let _input = inputs.lend(input);
                self.run_closed(
                    stream_name,
                    expired,
                    window_idx + 1,
                    pipeline::SkipFlags::for_post_window(),
                    Some(ended),
                    input,
                    emitted_batch,
                )?;
            }
            self.closes = closes;
            if !more {
                break;
            }
        }
        self.pass_closes += u64::from(closed);
        Ok(())
    }

    /// The clock a stream's windows close on, before its own
    /// `.watermark()`: the slowest clock of the types feeding it, each held
    /// back by what the streams in between may still give it (`sources`),
    /// and the earliest deadline of each pattern above it that time
    /// completes (`held_by`, see [`WindowCloser`]). `None` when none of
    /// those types has been read.
    fn slowest_clock(
        &self,
        sources: &[(String, Duration)],
        held_by: &[(String, Duration)],
    ) -> Option<DateTime<Utc>> {
        let slowest = sources
            .iter()
            .filter_map(|(source, behind)| {
                let clock = self.source_clocks.get(source.as_str())?;
                Some(before(*clock, *behind))
            })
            .min()?;
        let held = held_by
            .iter()
            .filter_map(|(pattern, behind)| {
                let sase = self.streams.get(pattern)?.sase_engine.as_ref()?;
                Some(before(sase.earliest_deadline()?, *behind))
            })
            .min();
        Some(held.map_or(slowest, |held| held.min(slowest)))
    }

    /// [`Self::slowest_clock`] of the stream of `closer` in a pass of several
    /// streams, on the clocks the pass read as it started (`pass_clocks`).
    #[inline]
    fn pass_slowest_clock(&self, closer: &WindowCloser) -> Option<DateTime<Utc>> {
        let mut slowest: Option<DateTime<Utc>> = None;
        for &(place, behind) in &*closer.clocks {
            if let Some(clock) = self.pass_clocks.get(place).copied().flatten() {
                let clock = before(clock, behind);
                if slowest.is_none_or(|slowest| clock < slowest) {
                    slowest = Some(clock);
                }
            }
        }
        let slowest = slowest?;
        if closer.held_by.is_empty() {
            return Some(slowest);
        }
        let held = closer
            .held_by
            .iter()
            .filter_map(|(pattern, behind)| {
                let sase = self.streams.get(pattern)?.sase_engine.as_ref()?;
                Some(before(sase.earliest_deadline()?, *behind))
            })
            .min();
        Some(held.map_or(slowest, |held| held.min(slowest)))
    }

    /// The event time a stream's windows close at on the clocks, as
    /// [`Self::close_times`] gives it: the slowest clock of the types
    /// feeding it ([`Self::slowest_clock`]), its own `.watermark()` behind.
    /// `None` when none of those types has been read.
    fn clock_close_time(&self, closer: &WindowCloser) -> Option<DateTime<Utc>> {
        let clock = self.slowest_clock(&closer.sources, &closer.held_by)?;
        Some(match closer.out_of_order {
            Some(out_of_order) => before(clock, out_of_order),
            None => clock,
        })
    }

    /// When `at` closes a stream: the event time its windows close at, and
    /// the time its absences complete at, if it holds any and any is due.
    /// `None` when none of the types feeding it has been read. In a pass of
    /// several streams (`PASS`), on the clocks the pass read as it started
    /// ([`Self::read_pass_clocks`]).
    #[inline]
    fn close_times<const PASS: bool>(
        &mut self,
        closer: &WindowCloser,
        at: CloseAt,
    ) -> Option<(DateTime<Utc>, Option<DateTime<Utc>>)> {
        let wm = match at {
            CloseAt::EndOfInput => DateTime::<Utc>::MAX_UTC,
            CloseAt::Clock if PASS => tolerated(closer, self.pass_slowest_clock(closer)?),
            CloseAt::Clock => tolerated(
                closer,
                self.slowest_clock(&closer.sources, &closer.held_by)?,
            ),
        };
        if !closer.absences {
            return Some((wm, None));
        }
        self.absence_times::<PASS>(closer, at, wm)
    }

    /// [`Self::close_times`] of a stream whose pattern time completes, its
    /// windows' close time `wm` worked out.
    fn absence_times<const PASS: bool>(
        &mut self,
        closer: &WindowCloser,
        at: CloseAt,
        wm: DateTime<Utc>,
    ) -> Option<(DateTime<Utc>, Option<DateTime<Utc>>)> {
        // The end of the input releases the quiet sources feeding it to the
        // latest clock among them; one never seen does not hold it back.
        let latest = match at {
            CloseAt::EndOfInput if PASS => closer
                .clocks
                .iter()
                .filter_map(|&(place, _)| self.pass_clocks.get(place).copied().flatten())
                .max(),
            CloseAt::EndOfInput => closer
                .sources
                .iter()
                .filter_map(|(source, _)| self.source_clocks.get(source.as_str()).copied())
                .max(),
            CloseAt::Clock => None,
        };
        // Only event time confirms an absence: the clocks, or the end of the
        // input, which releases the quiet types to the latest time read of
        // the types feeding the stream or of the events and results its
        // pattern has read, those the end of the input gives included, and
        // no earlier than the latest time read of the events the runs a
        // restore brought back hold: a snapshot written before the engine
        // kept its clocks holds no other. Nothing comes after the end of the
        // input, so no `.watermark()` holds that release back.
        // A type that can cancel or extend a run and has not been read holds
        // them all: live, until it has been quiet past the idle grace since
        // the first event read; in a replay, until the end of the input.
        if at == CloseAt::Clock && self.patterns_read.get(closer.place) == Some(&true) {
            return Some((wm, Some(wm)));
        }
        let unread_clock = self.unread_clock;
        let stream = self.streams.get_mut(&closer.stream)?;
        let absences_at = match at {
            CloseAt::Clock => {
                let awaits = stream
                    .sase_engine
                    .as_mut()
                    .is_some_and(|sase| sase.awaits_an_unread_type());
                if awaits {
                    unread_clock.map(|clock| tolerated(closer, clock).min(wm))
                } else {
                    if let Some(read) = self.patterns_read.get_mut(closer.place) {
                        *read = true;
                    }
                    Some(wm)
                }
            }
            // What the pattern reads in this pass, a result the end of the
            // input gives past the latest input event among it, moves the
            // release: the close times of a stream below what gives it are
            // worked out again after each step (`Self::after_pass_step`).
            CloseAt::EndOfInput => {
                let sase = stream.sase_engine.as_ref();
                latest
                    .max(sase.and_then(|sase| sase.held_at_restore()))
                    .max(sase.and_then(|sase| sase.max_timestamp))
            }
        };
        Some((wm, absences_at))
    }

    /// [`Self::close_windows_into`] on the async runtime: what a close takes
    /// runs through the rest of its stream's pipeline with its `.to()` and
    /// `.enrich()`, and on through the streams below (async-runtime only).
    #[cfg(feature = "async-runtime")]
    pub(super) async fn close_windows_async(
        &mut self,
        at: CloseAt,
    ) -> Result<(), super::error::EngineError> {
        let order = self.window_close_order();
        // A call dropped in a pass leaves it set.
        self.end_pass = false;
        if let [closer] = &order[..] {
            if let Some((wm, absences_at)) = self.close_times::<false>(closer, at) {
                let collected = self.collect_closed(closer, absences_at, wm);
                self.close_collected_async(closer, wm, collected).await?;
            }
            return Ok(());
        }
        self.read_pass_clocks();
        // As `close_windows_into` holds the patterns.
        if self.pass_patterns {
            self.begin_hold();
        }
        self.end_pass = at == CloseAt::EndOfInput;
        let closed = self.close_several_async(&order, at).await;
        let ran = if self.pass_hold == PassHold::On {
            debug_assert!(
                closed.is_err() || self.earliest_held(&order).is_none(),
                "a pass left a match held"
            );
            let given = self.give_held_async(&order).await;
            self.set_in_pass(&order, false);
            closed.and(given)
        } else {
            closed
        };
        self.pass_hold = PassHold::Off;
        self.end_pass = false;
        ran
    }

    /// [`Self::give_held`] on the async runtime (async-runtime only).
    #[cfg(feature = "async-runtime")]
    async fn give_held_async(
        &mut self,
        order: &[WindowCloser],
    ) -> Result<(), super::error::EngineError> {
        while let Some((idx, at)) = self.earliest_held(order) {
            let stream_name = &order[idx].stream;
            let through = time_range::add(at, Duration::nanoseconds(1));
            let collected = self
                .streams
                .get_mut(stream_name)
                .and_then(|stream| Self::collect_absences(stream, None, through));
            let Some((sequence_idx, matches)) = collected else {
                self.drop_held(order);
                break;
            };
            self.pass_closes += 1;
            let mut input = super::budget::Meter::full(self.event_budget);
            let ran = {
                let run = std::pin::pin!(self.run_closed_async(
                    stream_name,
                    matches,
                    sequence_idx + 1,
                    pipeline::SkipFlags::none(),
                    None,
                ));
                super::budget::lending(Some(&mut input), run).await
            };
            if ran.is_err() {
                self.drop_held(order);
                return ran;
            }
        }
        Ok(())
    }

    /// [`Self::close_windows_async`] when it has several streams to close
    /// (async-runtime only).
    #[cfg(feature = "async-runtime")]
    async fn close_several_async(
        &mut self,
        order: &[WindowCloser],
        at: CloseAt,
    ) -> Result<(), super::error::EngineError> {
        // As `close_windows_into` takes the streams.
        let mut waiting = None;
        let mut ahead_of = None;
        for (idx, closer) in order.iter().enumerate() {
            let ahead = (ahead_of.is_some_and(|ahead| idx > ahead) && closer.steady())
                .then(|| self.pass_times[idx]);
            let times = match ahead {
                Some(ahead) => ahead.times,
                None => self.close_times::<true>(closer, at),
            };
            let Some((wm, absences_at)) = times else {
                continue;
            };
            if ahead.is_some_and(|ahead| ahead.quiet) {
                self.move_clock(closer, wm);
                continue;
            }
            let due = match self.settle(closer, (wm, absences_at)) {
                Settle::Quiet => continue,
                Settle::Close(collected) => {
                    self.close_collected_async(closer, wm, collected).await?;
                    continue;
                }
                Settle::Due(due) => due,
            };
            if waiting.is_some() {
                return self.close_in_order_async(order, at).await;
            }
            if closer.below.is_empty() {
                waiting = Some((idx, wm, absences_at));
                continue;
            }
            // The matches its pattern holds are due too, however far.
            let limit = absences_at.map_or(wm, |at| at.max(wm));
            let limit = match self.held_through(closer) {
                Some(held) => held.max(limit),
                None => limit,
            };
            let through = self.alone_through(order, idx, due, limit, at, &mut ahead_of);
            if through < due {
                return self.close_in_order_async(order, at).await;
            }
            let collected =
                self.collect_closed(closer, absences_at.map(|at| at.min(through)), through);
            self.close_collected_async(closer, wm.min(through), collected)
                .await?;
            if through < limit {
                match self.settle(closer, (wm, absences_at)) {
                    Settle::Quiet => {}
                    Settle::Close(collected) => {
                        self.close_collected_async(closer, wm, collected).await?;
                    }
                    Settle::Due(_) => return self.close_in_order_async(order, at).await,
                }
            }
        }
        if let Some((idx, wm, absences_at)) = waiting {
            let all = DateTime::<Utc>::MAX_UTC;
            let collected = self.collect_closed(&order[idx], absences_at, all);
            self.close_collected_async(&order[idx], wm, collected)
                .await?;
        }
        Ok(())
    }

    /// [`Self::close_in_order`] on the async runtime (async-runtime only).
    #[cfg(feature = "async-runtime")]
    async fn close_in_order_async(
        &mut self,
        order: &[WindowCloser],
        at: CloseAt,
    ) -> Result<(), super::error::EngineError> {
        let mut pass = self.pass_order(order, at);
        while let Some(step) = pass.next_step(order) {
            let closer = &order[step.idx];
            let (wm, absences_at) = (step.windows_at, step.absences_at);
            let collected = self.collect_closed(closer, absences_at, step.held_at);
            self.close_collected_async(closer, wm, collected).await?;
            if !self.after_pass_step(order, &mut pass, step, at) {
                break;
            }
        }
        for closer in order {
            if let Some((wm, absences_at)) = self.close_times::<true>(closer, at) {
                let all = DateTime::<Utc>::MAX_UTC;
                let collected = self.collect_closed(closer, absences_at, all);
                self.close_collected_async(closer, wm, collected).await?;
            }
        }
        Ok(())
    }

    /// The first part of a close of the stream of `closer` on the async
    /// runtime ([`Self::close_stream`]): what its pattern completes by
    /// `absences_at`, with the matches it holds in a pass dated before
    /// `held_at` ([`Self::collect_absences`]). The caller awaits the rest,
    /// [`Self::close_collected_async`], where what a close takes runs
    /// through the rest of its stream's pipeline with its `.to()` and
    /// `.enrich()`, and on through the streams below (async-runtime only).
    #[cfg(feature = "async-runtime")]
    fn collect_closed(
        &mut self,
        closer: &WindowCloser,
        absences_at: Option<DateTime<Utc>>,
        held_at: DateTime<Utc>,
    ) -> Option<(usize, Vec<SharedEvent>)> {
        if !closer.absences {
            return None;
        }
        let stream = self.streams.get_mut(&closer.stream)?;
        Self::collect_absences(stream, absences_at, held_at)
    }

    /// [`Self::close_collected`] on the async runtime (async-runtime only).
    #[cfg(feature = "async-runtime")]
    async fn close_collected_async(
        &mut self,
        closer: &WindowCloser,
        wm: DateTime<Utc>,
        collected: Option<(usize, Vec<SharedEvent>)>,
    ) -> Result<(), super::error::EngineError> {
        let stream_name = &closer.stream;
        if let Some((sequence_idx, matches)) = collected {
            self.pass_closes += 1;
            self.hold_in_pass();
            // The matches completed at once are one input event, whose
            // meter is lent on each poll.
            let mut input = super::budget::Meter::full(self.event_budget);
            let run = std::pin::pin!(self.run_closed_async(
                stream_name,
                matches,
                sequence_idx + 1,
                pipeline::SkipFlags::none(),
                None,
            ));
            super::budget::lending(Some(&mut input), run).await?;
        }
        if !closer.windows {
            return Ok(());
        }
        // The windows close a few at a time, each an input event whose meter
        // is lent on each poll, and what each gives is dated at its last
        // instant.
        let mut closed = false;
        while let Some(stream) = self.streams.get_mut(stream_name) {
            let Some(window_idx) = Self::collect_clock_closes(stream, wm, &mut self.closes) else {
                break;
            };
            closed = true;
            self.hold_in_pass();
            let mut closes = std::mem::take(&mut self.closes);
            let more = closes.len() == CLOSES_AT_ONCE;
            // `drain` keeps the list's room for the next close.
            #[allow(clippy::iter_with_drain)]
            for (ended, expired) in closes.drain(..) {
                let mut input = super::budget::Meter::full(self.event_budget);
                let run = std::pin::pin!(self.run_closed_async(
                    stream_name,
                    expired,
                    window_idx + 1,
                    pipeline::SkipFlags::for_post_window(),
                    Some(ended),
                ));
                super::budget::lending(Some(&mut input), run).await?;
            }
            self.closes = closes;
            if !more {
                break;
            }
        }
        self.pass_closes += u64::from(closed);
        Ok(())
    }

    /// [`Self::run_closed`] on the async runtime.
    #[cfg(feature = "async-runtime")]
    async fn run_closed_async(
        &mut self,
        stream_name: &str,
        events: Vec<SharedEvent>,
        start_idx: usize,
        skip_flags: pipeline::SkipFlags,
        ended: Option<WindowEnd>,
    ) -> Result<(), super::error::EngineError> {
        let Some(stream) = self.streams.get_mut(stream_name) else {
            return Ok(());
        };
        let forwards = stream.forwards_outputs;
        let dated = date_aggregates(stream, start_idx, ended);
        let result = pipeline::execute_pipeline(
            stream,
            events,
            start_idx,
            skip_flags,
            &self.functions,
            self.sinks.cache(),
        )
        .await;
        if let Some(from) = dated {
            undate_aggregates(stream, from);
        }
        let result = result?;
        if self.end_pass {
            if let Some((at, types)) = earliest_and_types(&result.output_events) {
                self.complete_passed_async(&types, at).await?;
            }
        }
        let forward_outputs = result.emitted_events.is_empty() && forwards;
        // The output events, run through the streams below, hold each
        // emitted event: it is lent, and the Owned channel takes a copy.
        for emitted in &result.emitted_events {
            self.output_events_emitted += 1;
            self.send_output_shared_async(emitted).await;
        }
        if forward_outputs {
            for output in &result.output_events {
                self.output_events_emitted += 1;
                self.send_output_shared_async(output).await;
            }
        } else {
            self.output_events_emitted += result.sink_events_sent;
        }
        // What the close gives runs through the streams below, its first
        // event at once: the list holds the others.
        let mut below = result
            .output_events
            .into_iter()
            .map(|e| (e, 1, None, Inputs::CURRENT));
        let Some(first) = below.next() else {
            return Ok(());
        };
        let downstream: VecDeque<Queued> = below.collect();
        let end = self.end_pass;
        self.run_async_chain(Some(first), downstream, end).await
    }

    /// [`Self::complete_passed`] on the async runtime (async-runtime only).
    #[cfg(feature = "async-runtime")]
    fn complete_passed_async<'a>(
        &'a mut self,
        types: &'a [Arc<str>],
        at: DateTime<Utc>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<(), super::error::EngineError>> + Send + 'a>,
    > {
        Box::pin(async move {
            if !self.passes_a_wait(types, at) {
                return Ok(());
            }
            let order = self.window_close_order();
            let readers = self.readers_of(&order, types);
            let mut done: smallvec::SmallVec<[usize; 2]> = smallvec::SmallVec::new();
            while let Some((idx, deadline, collected)) =
                self.next_passed(&order, &readers, at, &done)
            {
                let Some((sequence_idx, matches)) = collected else {
                    self.done_with(&order, idx, deadline, &mut done);
                    continue;
                };
                self.pass_closes += 1;
                self.run_closed_async(
                    &order[idx].stream,
                    matches,
                    sequence_idx + 1,
                    pipeline::SkipFlags::none(),
                    None,
                )
                .await?;
            }
            Ok(())
        })
    }

    /// Run what a close took from a stream through the rest of its pipeline,
    /// from `start_idx`: send what it emits, and pass what it outputs to the
    /// streams below, all under the meter in force of its input event,
    /// `input`. `ended`: where the time window that closed ends, which gives
    /// the last instant an `.aggregate()` dates its result at.
    #[allow(clippy::too_many_arguments)]
    fn run_closed(
        &mut self,
        stream_name: &str,
        events: Vec<SharedEvent>,
        start_idx: usize,
        skip_flags: pipeline::SkipFlags,
        ended: Option<WindowEnd>,
        input: InputId,
        emitted_batch: &mut Vec<Emitted>,
    ) -> Result<(), super::error::EngineError> {
        let max_chain_depth = self.max_chain_depth();
        let Some(stream) = self.streams.get_mut(stream_name) else {
            return Ok(());
        };
        let routed = output_routed(&self.router, stream);
        let forwards = stream.forwards_outputs;
        let dated = date_aggregates(stream, start_idx, ended);
        let result = pipeline::execute_pipeline_sync(
            stream,
            events,
            start_idx,
            skip_flags,
            &self.functions,
            false,
        );
        if let Some(from) = dated {
            undate_aggregates(stream, from);
        }
        let result = result?;
        if self.end_pass && routed {
            self.complete_before(&result.output_events, input, emitted_batch)?;
        }
        self.output_events_emitted += result.emitted_events.len() as u64;
        let has_emitted = !result.emitted_events.is_empty();
        emitted_batch.extend(result.emitted_events.into_iter().map(|e| (e, input)));
        // Outputs reach the output channel as on the dispatch path: from a
        // `.process()` or `.to()` stream without an `.emit()`. A stream with
        // none of the three outputs nothing, whatever closes its window.
        let forward_outputs = !has_emitted && forwards;
        if forward_outputs {
            self.output_events_emitted += result.output_events.len() as u64;
            emitted_batch.extend(result.output_events.iter().map(|e| (Arc::clone(e), input)));
        } else {
            self.output_events_emitted += result.sink_events_sent;
        }
        if routed {
            let mut downstream: VecDeque<Queued> = result
                .output_events
                .into_iter()
                .map(|e| (e, 1, None, input))
                .collect();
            while let Some((event, depth, _, input)) = downstream.pop_front() {
                if depth >= max_chain_depth {
                    continue;
                }
                if self.end_pass {
                    let types = std::slice::from_ref(&event.event_type);
                    self.complete_passed(types, event.timestamp, input, emitted_batch)?;
                }
                self.dispatch_sync_event(
                    event,
                    depth,
                    None,
                    input,
                    &mut downstream,
                    emitted_batch,
                )?;
            }
        }
        Ok(())
    }

    /// [`Self::complete_passed`] for what a close gives, `outputs`, before
    /// any of it goes out or reaches a stream: from its earliest time, for
    /// the types it carries.
    fn complete_before(
        &mut self,
        outputs: &[SharedEvent],
        input: InputId,
        emitted_batch: &mut Vec<Emitted>,
    ) -> Result<(), super::error::EngineError> {
        let Some((at, types)) = earliest_and_types(outputs) else {
            return Ok(());
        };
        self.complete_passed(&types, at, input, emitted_batch)
    }

    /// At the end of the input, before results of `types` dated from `at`
    /// on reach any stream: the patterns that read one of them complete
    /// the waits whose deadline `at` passes, in the order of their
    /// deadlines, upstream first at one instant, each as far as the streams
    /// above it let it ([`Self::next_passed`]), and the matches run through
    /// the rest of their stream and the streams below as they come. So
    /// those streams take the matches before the result that passes them,
    /// in time order, where the matches come at their deadlines. The output
    /// takes them before a close's own result, and after a result that a
    /// stream below the close gives, which goes out as that stream gives it.
    fn complete_passed(
        &mut self,
        types: &[Arc<str>],
        at: DateTime<Utc>,
        input: InputId,
        emitted_batch: &mut Vec<Emitted>,
    ) -> Result<(), super::error::EngineError> {
        if !self.passes_a_wait(types, at) {
            return Ok(());
        }
        let order = self.window_close_order();
        let readers = self.readers_of(&order, types);
        let mut done: smallvec::SmallVec<[usize; 2]> = smallvec::SmallVec::new();
        while let Some((idx, deadline, collected)) = self.next_passed(&order, &readers, at, &done) {
            let Some((sequence_idx, matches)) = collected else {
                self.done_with(&order, idx, deadline, &mut done);
                continue;
            };
            self.pass_closes += 1;
            self.run_closed(
                &order[idx].stream,
                matches,
                sequence_idx + 1,
                pipeline::SkipFlags::none(),
                None,
                input,
                emitted_batch,
            )?;
        }
        Ok(())
    }

    /// Whether a stream that reads one of `types` has a pattern that time
    /// completes ([`Self::completes_on_time`]) with a deadline before `at`,
    /// or holding a match dated before it.
    fn passes_a_wait(&self, types: &[Arc<str>], at: DateTime<Utc>) -> bool {
        types.iter().any(|ty| {
            self.router.get_routes(ty).is_some_and(|routes| {
                routes.iter().any(|stream| {
                    self.streams
                        .get(stream)
                        .filter(|stream| Self::completes_on_time(stream))
                        .and_then(|stream| stream.sase_engine.as_ref())
                        .and_then(|sase| sase.earliest_deadline())
                        .is_some_and(|deadline| deadline < at)
                })
            })
        })
    }

    /// The patterns of `order` that read one of `types`, by their place.
    fn readers_of(
        &self,
        order: &[WindowCloser],
        types: &[Arc<str>],
    ) -> smallvec::SmallVec<[usize; 4]> {
        order
            .iter()
            .enumerate()
            .filter(|(_, closer)| closer.absences && self.reads_one_of(&closer.stream, types))
            .map(|(idx, _)| idx)
            .collect()
    }

    /// What comes next of the waits that a result dated `at` passes
    /// ([`Self::complete_passed`]): of the patterns of `readers`, which
    /// read it, the one whose earliest deadline comes first, upstream first
    /// at one instant, as far as the streams above each let it
    /// ([`Self::end_reach`]): a window whose events go on, which can still
    /// give it earlier events, or a pattern above whose waits a result has
    /// yet to complete holds it back. Its place, its earliest deadline, and
    /// what it completes before the earliest deadline of the next of them,
    /// or through it, for the one upstream: `None` if that is nothing
    /// ([`Self::done_with`]).
    #[allow(clippy::type_complexity)]
    fn next_passed(
        &mut self,
        order: &[WindowCloser],
        readers: &[usize],
        at: DateTime<Utc>,
        done: &[usize],
    ) -> Option<(usize, DateTime<Utc>, Option<(usize, Vec<SharedEvent>)>)> {
        // The patterns with a deadline before `at`, earliest first, and
        // upstream first at one instant.
        let mut waiting: smallvec::SmallVec<[(DateTime<Utc>, usize); 4]> = readers
            .iter()
            .filter(|idx| !done.contains(idx))
            .filter_map(|&idx| {
                let deadline = self.earliest_deadline(&order[idx].stream)?;
                (deadline < at).then_some((deadline, idx))
            })
            .collect();
        waiting.sort_unstable();
        // The first the streams above let complete: its deadline, its place
        // and how far it may complete; then the deadline of the next.
        let mut first: Option<(DateTime<Utc>, usize, DateTime<Utc>)> = None;
        let mut next: Option<DateTime<Utc>> = None;
        for (deadline, idx) in waiting {
            let through = self.end_reach(order, idx).map_or(at, |reach| reach.min(at));
            if deadline >= through {
                continue;
            }
            if first.is_some() {
                next = Some(deadline);
                break;
            }
            first = Some((deadline, idx, through));
        }
        let (deadline, idx, through) = first?;
        // At one instant, the one upstream completes first, through it.
        let until = match next {
            Some(next) if next == deadline => through.min(next + chrono::TimeDelta::nanoseconds(1)),
            Some(next) => through.min(next),
            None => through,
        };
        let collected = self
            .streams
            .get_mut(&order[idx].stream)
            .and_then(|stream| Self::collect_absences(stream, Some(until), until));
        Some((idx, deadline, collected))
    }

    /// The pattern at `idx` completed nothing before the result: the runs
    /// it let end, if any, ended without a match. Its next wait comes in its
    /// turn, where that moved its earliest deadline from `deadline`;
    /// otherwise it is `done` for this result.
    fn done_with(
        &self,
        order: &[WindowCloser],
        idx: usize,
        deadline: DateTime<Utc>,
        done: &mut smallvec::SmallVec<[usize; 2]>,
    ) {
        if self.earliest_deadline(&order[idx].stream) == Some(deadline) {
            done.push(idx);
        }
    }

    /// Whether the stream `name` reads one of `types`.
    fn reads_one_of(&self, name: &str, types: &[Arc<str>]) -> bool {
        types.iter().any(|ty| {
            self.router
                .get_routes(ty)
                .is_some_and(|routes| routes.iter().any(|stream| stream == name))
        })
    }

    /// The earliest deadline of the pattern of the stream `name`, or the
    /// time of the earliest match it holds, if earlier.
    fn earliest_deadline(&self, name: &str) -> Option<DateTime<Utc>> {
        self.streams
            .get(name)
            .and_then(|stream| stream.sase_engine.as_ref())
            .and_then(|sase| sase.earliest_deadline())
    }

    /// What event time `wm` has completed in a stream's pattern: each run
    /// whose negated step saw no forbidden event before its deadline, and
    /// each closure that ends the pattern whose `within` has passed (under
    /// `.longest()` or `.subsets()`), as the event the pattern emits for it,
    /// in the order of the times they carry, and the index of the pattern's
    /// op.
    ///
    /// In a pass, the matches its pattern holds dated before `held_at` come
    /// with them, in time order ([`crate::sase::SaseEngine::set_in_pass`]).
    fn collect_absences(
        stream: &mut StreamDefinition,
        absences_at: Option<DateTime<Utc>>,
        held_at: DateTime<Utc>,
    ) -> Option<(usize, Vec<SharedEvent>)> {
        let sase = stream.sase_engine.as_mut()?;
        // Where the pattern's own events have already taken it there is
        // nothing new to confirm but a wait that an event behind its clock
        // started, and its watermark does not move back.
        let mut completed = match absences_at {
            Some(at) if sase.may_end_runs_by(at) => {
                // What the deadline evaluates counts in the stream, as on an
                // event.
                let before = evaluator::values_left_out();
                let statements = evaluator::statements_without_value();
                let completed = sase.complete_through(at);
                stream.values_left_out += evaluator::values_left_out() - before;
                stream.statements_without_value +=
                    evaluator::statements_without_value() - statements;
                completed
            }
            _ => Vec::new(),
        };
        let sase = stream.sase_engine.as_mut()?;
        if sase.earliest_held().is_some_and(|time| time < held_at) {
            completed.extend(sase.take_held_before(held_at));
            completed.sort_by_key(|completed| completed.completed_at);
        }
        Self::match_events(stream, &completed, absences_at.unwrap_or(held_at))
    }

    /// The events the pattern of `stream` emits for the matches time
    /// `completed` by `wm`, in the order of the times they carry, and the
    /// index of the pattern's op. `None` when there are none.
    fn match_events(
        stream: &mut StreamDefinition,
        completed: &[crate::sase::MatchResult],
        wm: DateTime<Utc>,
    ) -> Option<(usize, Vec<SharedEvent>)> {
        if completed.is_empty() {
            return None;
        }
        let (sequence_idx, seq_cfg) =
            stream
                .operations
                .iter()
                .enumerate()
                .find_map(|(idx, op)| match op {
                    RuntimeOp::Sequence(seq_cfg) => Some((idx, seq_cfg)),
                    _ => None,
                })?;
        let left_out = &mut stream.values_left_out;
        let mut matches: Vec<SharedEvent> = completed
            .iter()
            .map(|m| {
                pipeline::sequence_match_event(&stream.name_arc, seq_cfg, m, wm, false, left_out)
            })
            .collect();
        // The pattern ends its runs in the order it started them; each match
        // takes its place at its deadline, the time it carries.
        matches.sort_by_key(|e| e.timestamp);
        Some((sequence_idx, matches))
    }

    /// Take from a stream's first time window the earliest of what event
    /// time `wm` has closed, [`CLOSES_AT_ONCE`] at most, onto `closes`, which
    /// is empty: one emission per window and partition, each with where the
    /// window ends, the earliest first and by key at one end. The index of
    /// the window op, when it closed one.
    fn collect_clock_closes(
        stream: &mut StreamDefinition,
        wm: DateTime<Utc>,
        closes: &mut Vec<DatedEvents>,
    ) -> Option<usize> {
        Self::clock_closes_onto(stream, wm, closes, CLOSES_AT_ONCE)
    }

    /// [`Self::collect_clock_closes`], `most` windows at most: with none,
    /// what a close does when nothing is due by `wm`, which moves the clock
    /// the window was last closed at.
    pub(super) fn clock_closes_onto(
        stream: &mut StreamDefinition,
        wm: DateTime<Utc>,
        closes: &mut Vec<DatedEvents>,
        most: usize,
    ) -> Option<usize> {
        for (idx, op) in stream.operations.iter_mut().enumerate() {
            match op {
                RuntimeOp::Window(window) => match window {
                    WindowType::Tumbling(w) => w.close_onto(wm, closes, most),
                    WindowType::Sliding(w) => w.close_onto(wm, closes, most),
                    WindowType::Session(w) => w.close_onto(wm, closes, most),
                    WindowType::PartitionedTumbling(w) => w.close_onto(wm, closes, most),
                    WindowType::PartitionedSliding(w) => w.close_onto(wm, closes, most),
                    WindowType::PartitionedSession(w) => w.close_onto(wm, closes, most),
                    WindowType::Count(_) | WindowType::SlidingCount(_) => continue,
                },
                _ => continue,
            }
            return (!closes.is_empty()).then_some(idx);
        }
        None
    }

    /// Route one event to the streams that read its type, except those it
    /// came too late for, run each of them, and queue what they output for
    /// the streams below, as caused by the same input event, `input`.
    fn dispatch_sync_event(
        &mut self,
        current_event: SharedEvent,
        depth: usize,
        late_for: Option<&[String]>,
        input: InputId,
        pending_events: &mut VecDeque<Queued>,
        emitted_batch: &mut Vec<Emitted>,
    ) -> Result<(), super::error::EngineError> {
        // Get stream names (Arc clone is O(1))
        let stream_names: Arc<[String]> = self
            .router
            .get_routes(&current_event.event_type)
            .cloned()
            .unwrap_or_else(|| Arc::from([]));

        for stream_name in stream_names.iter() {
            if came_late_for(late_for, stream_name) {
                continue;
            }
            if let Some(stream) = self.streams.get_mut(stream_name) {
                // Record trace: event routed to stream
                if self.trace_collector.is_enabled() {
                    self.trace_collector.record(TraceEntry::StreamMatched {
                        stream_name: stream_name.clone(),
                        event_type: current_event.event_type.to_string(),
                    });
                }

                // The results take the stream's name wherever a stream or
                // the output can see them (see `execute_pipeline_sync`).
                // Those no one sees keep the type they came in with, and are
                // not queued for the streams below, where they would loop
                // back to the same streams.
                let routed = output_routed(&self.router, stream);
                let result = Self::process_stream_sync(
                    stream,
                    Arc::clone(&current_event),
                    &self.functions,
                    !routed,
                )?;

                // Record trace: pipeline result
                if self.trace_collector.is_enabled() {
                    Self::record_trace_for_result(
                        &mut self.trace_collector,
                        stream_name,
                        stream,
                        &result,
                    );
                }

                // Collect emitted events for batch sending
                self.output_events_emitted += result.emitted_events.len() as u64;
                let has_emitted = !result.emitted_events.is_empty();
                emitted_batch.extend(result.emitted_events.into_iter().map(|e| (e, input)));

                // If .process() or .to() was used but no .emit(), send output_events
                // to the output channel so they appear in the live event stream.
                let forward_outputs = !has_emitted && stream.forwards_outputs;
                if forward_outputs {
                    self.output_events_emitted += result.output_events.len() as u64;
                    emitted_batch
                        .extend(result.output_events.iter().map(|e| (Arc::clone(e), input)));
                }

                // Count sink events only when not already counted via forwarded outputs
                if !forward_outputs {
                    self.output_events_emitted += result.sink_events_sent;
                }

                // Queue output events for downstream routing, when a
                // stream reads them.
                if routed {
                    for output_event in result.output_events {
                        pending_events.push_back((output_event, depth + 1, None, input));
                    }
                }
            }
        }
        Ok(())
    }

    /// Synchronous stream processing - no async operations.
    /// Skips .to() sink operations (which are the only async parts).
    /// `unread`: no stream reads the stream's results
    /// ([`pipeline::execute_pipeline_sync`]).
    fn process_stream_sync(
        stream: &mut StreamDefinition,
        event: SharedEvent,
        functions: &FxHashMap<String, UserFunction>,
        unread: bool,
    ) -> Result<StreamProcessResult, super::error::EngineError> {
        // For merge sources, check if the event passes the appropriate filter
        if let RuntimeSource::Merge(ref sources) = stream.source {
            let mut passes_filter = false;
            let mut dropped_without_value = false;
            let cuts = evaluator::calls_cut();
            let left_out = evaluator::values_left_out();
            let statements = evaluator::statements_without_value();
            for ms in sources {
                if ms.event_type == *event.event_type {
                    if let Some(ref filter) = ms.filter {
                        let ctx = SequenceContext::new();
                        let (keep, no_value) = evaluator::filter_verdict(
                            filter,
                            &event,
                            &ctx,
                            functions,
                            &FxHashMap::default(),
                        );
                        if keep {
                            passes_filter = true;
                            break;
                        }
                        dropped_without_value |= no_value;
                    } else {
                        passes_filter = true;
                        break;
                    }
                }
            }
            stream.calls_cut += evaluator::calls_cut() - cuts;
            stream.values_left_out += evaluator::values_left_out() - left_out;
            stream.statements_without_value += evaluator::statements_without_value() - statements;
            if !passes_filter {
                if dropped_without_value {
                    stream.filters_without_value += 1;
                }
                return Ok(StreamProcessResult {
                    emitted_events: vec![],
                    output_events: vec![],
                    sink_events_sent: 0,
                });
            }
        }

        // Join sources are not implemented on the synchronous path.
        //
        // This used to return an empty result, so every match was silently
        // discarded and the caller saw a successful run that emitted nothing.
        // Callers that can choose now consult `Engine::requires_async_dispatch`
        // and take the async path; anything genuinely confined to this path
        // (the WASM build) gets a loud error instead of wrong results.
        if matches!(stream.source, RuntimeSource::Join(_)) {
            return Err(super::error::EngineError::Compilation(format!(
                "stream '{}' is a join, which the synchronous execution path \
                 does not implement; run it on the asynchronous path",
                stream.name
            )));
        }

        // Use synchronous pipeline execution
        pipeline::execute_pipeline_sync(
            stream,
            vec![event],
            0,
            pipeline::SkipFlags::none(),
            functions,
            unread,
        )
    }

    /// Process a batch of pre-wrapped SharedEvents (async-runtime only).
    #[cfg(feature = "async-runtime")]
    #[tracing::instrument(level = "trace", skip(self))]
    pub async fn process_batch_shared(
        &mut self,
        events: Vec<SharedEvent>,
    ) -> Result<(), super::error::EngineError> {
        let budget = self.eval_budget;
        let inner = std::pin::pin!(self.process_batch_shared_unscoped(events));
        super::budget::scoped(budget, super::budget::Meter::NONE, inner).await
    }

    /// [`Self::process_batch_shared`], under the budget its caller entered.
    #[cfg(feature = "async-runtime")]
    async fn process_batch_shared_unscoped(
        &mut self,
        mut events: Vec<SharedEvent>,
    ) -> Result<(), super::error::EngineError> {
        // A fenced engine has lost ownership of its partition: refuse before
        // anything is emitted, mutated or acknowledged. See `Engine::fence`.
        if self.is_fenced() {
            return Err(super::error::EngineError::Fenced);
        }
        if events.is_empty() {
            return Ok(());
        }

        let batch_size = events.len();
        self.events_processed += batch_size as u64;
        let readable: Vec<bool> = events
            .iter_mut()
            .map(|event| self.note_time_shared(event))
            .collect();
        self.observe_pause_on_ingest(batch_size);
        self.dispatch_batch(events, readable).await
    }

    /// Whether a whole same-type run of events can be pushed through this
    /// stream's pipeline in one `execute_pipeline` call without changing
    /// semantics.
    ///
    /// True only when every operator treats a batch exactly like a sequence
    /// of single events, each under its input event's meter: filters
    /// (`retain`), projections (per-event map), sinks and logging (see
    /// `pipeline::treats_events_one_by_one`). Stateful operators whose
    /// output depends on call granularity (aggregations fire once per call,
    /// `Pattern` matches over the current set, `Forecast` samples the first
    /// event of the call, windows/sequences interleave with derived events)
    /// keep the per-event path.
    #[cfg(feature = "async-runtime")]
    fn stream_is_batch_safe(stream: &StreamDefinition) -> bool {
        if matches!(
            stream.source,
            RuntimeSource::Join(_) | RuntimeSource::Timer(_)
        ) {
            return false;
        }
        stream
            .operations
            .iter()
            .all(super::pipeline::treats_events_one_by_one)
    }

    /// Run a whole same-type event run through a batch-safe stream, each
    /// event under the meter of its input event, `owners` holding the input
    /// event of each, then of each output event, and `emitted` that of each
    /// event emitted.
    ///
    /// Mirrors [`Self::process_stream_with_functions`] minus the join
    /// handling (join streams are never batch-safe).
    #[cfg(feature = "async-runtime")]
    #[allow(clippy::too_many_arguments)]
    async fn process_stream_run(
        stream: &mut StreamDefinition,
        mut events: Vec<SharedEvent>,
        owners: &mut Vec<InputId>,
        emitted: &mut Vec<InputId>,
        inputs: &mut Inputs,
        functions: &FxHashMap<String, UserFunction>,
        sinks: &FxHashMap<String, Arc<dyn crate::sink::Sink>>,
    ) -> Result<StreamProcessResult, super::error::EngineError> {
        if let RuntimeSource::Merge(ref sources) = stream.source {
            let mut without_value = 0u64;
            let cuts = evaluator::calls_cut();
            let left_out = evaluator::values_left_out();
            let statements = evaluator::statements_without_value();
            let mut owner = owners.iter();
            let mut kept = Vec::with_capacity(owners.len());
            events.retain(|event| {
                let input = *owner.next().expect("an input event for each event");
                let _input = inputs.lend(input);
                let mut dropped_without_value = false;
                let keep = sources.iter().any(|ms| {
                    ms.event_type == *event.event_type
                        && ms.filter.as_ref().is_none_or(|filter| {
                            let ctx = SequenceContext::new();
                            let (keep, no_value) = evaluator::filter_verdict(
                                filter,
                                event,
                                &ctx,
                                functions,
                                &FxHashMap::default(),
                            );
                            dropped_without_value |= no_value;
                            keep
                        })
                });
                if !keep && dropped_without_value {
                    without_value += 1;
                }
                if keep {
                    kept.push(input);
                }
                keep
            });
            *owners = kept;
            stream.filters_without_value += without_value;
            stream.calls_cut += evaluator::calls_cut() - cuts;
            stream.values_left_out += evaluator::values_left_out() - left_out;
            stream.statements_without_value += evaluator::statements_without_value() - statements;
            if events.is_empty() {
                return Ok(StreamProcessResult {
                    emitted_events: vec![],
                    output_events: vec![],
                    sink_events_sent: 0,
                });
            }
        }

        pipeline::execute_run(stream, events, owners, emitted, inputs, functions, sinks).await
    }

    /// Fold one pipeline result into the batch accumulator state: trace
    /// entries, emitted/output counters, the emitted batch, and the pending
    /// queue for downstream streams, each emitted event with its input
    /// event, `emitted_owner` of its index, and each output event with its
    /// own, `owner` of its index. Shared by the batched and per-event
    /// dispatch paths so their bookkeeping cannot drift.
    #[cfg(feature = "async-runtime")]
    #[allow(clippy::too_many_arguments)]
    fn fold_stream_result(
        stream: &StreamDefinition,
        stream_name: &str,
        result: StreamProcessResult,
        trace_collector: &mut super::trace::TraceCollector,
        output_events_emitted: &mut u64,
        emitted_batch: &mut Vec<Emitted>,
        pending_events: &mut VecDeque<Queued>,
        depth: usize,
        emitted_owner: impl Fn(usize) -> InputId,
        owner: impl Fn(usize) -> InputId,
    ) {
        // Record trace: pipeline result
        if trace_collector.is_enabled() {
            Self::record_trace_for_result(trace_collector, stream_name, stream, &result);
        }

        // Collect emitted events for batch sending
        *output_events_emitted += result.emitted_events.len() as u64;
        let has_emitted = !result.emitted_events.is_empty();
        emitted_batch.extend(
            result
                .emitted_events
                .into_iter()
                .enumerate()
                .map(|(i, e)| (e, emitted_owner(i))),
        );

        // If .process() or .to() was used but no .emit(), send output_events
        // to the output channel so they appear in the live event stream.
        let forward_outputs = !has_emitted && stream.forwards_outputs;
        if forward_outputs {
            *output_events_emitted += result.output_events.len() as u64;
            emitted_batch.extend(
                result
                    .output_events
                    .iter()
                    .enumerate()
                    .map(|(i, e)| (Arc::clone(e), owner(i))),
            );
        }

        // Count sink events only when not already counted via forwarded outputs
        if !forward_outputs {
            *output_events_emitted += result.sink_events_sent;
        }

        // Queue output events (push_back to maintain order)
        for (i, output_event) in result.output_events.into_iter().enumerate() {
            pending_events.push_back((output_event, depth + 1, None, owner(i)));
        }
    }

    #[cfg(feature = "async-runtime")]
    async fn process_stream_with_functions(
        stream: &mut StreamDefinition,
        event: SharedEvent,
        functions: &FxHashMap<String, UserFunction>,
        sinks: &FxHashMap<String, Arc<dyn crate::sink::Sink>>,
    ) -> Result<StreamProcessResult, super::error::EngineError> {
        // For merge sources, check if the event passes the appropriate filter
        if let RuntimeSource::Merge(ref sources) = stream.source {
            let mut passes_filter = false;
            let mut dropped_without_value = false;
            let mut matched_source_name = None;
            let cuts = evaluator::calls_cut();
            let left_out = evaluator::values_left_out();
            let statements = evaluator::statements_without_value();
            for ms in sources {
                if ms.event_type == *event.event_type {
                    if let Some(ref filter) = ms.filter {
                        let ctx = SequenceContext::new();
                        let (keep, no_value) = evaluator::filter_verdict(
                            filter,
                            &event,
                            &ctx,
                            functions,
                            &FxHashMap::default(),
                        );
                        if keep {
                            passes_filter = true;
                            matched_source_name = Some(&ms.name);
                            break;
                        }
                        dropped_without_value |= no_value;
                    } else {
                        // No filter means it passes
                        passes_filter = true;
                        matched_source_name = Some(&ms.name);
                        break;
                    }
                }
            }
            stream.calls_cut += evaluator::calls_cut() - cuts;
            stream.values_left_out += evaluator::values_left_out() - left_out;
            stream.statements_without_value += evaluator::statements_without_value() - statements;
            if !passes_filter {
                if dropped_without_value {
                    stream.filters_without_value += 1;
                }
                return Ok(StreamProcessResult {
                    emitted_events: vec![],
                    output_events: vec![],
                    sink_events_sent: 0,
                });
            }
            // Log which merge source matched (uses ms.name)
            if let Some(source_name) = matched_source_name {
                tracing::trace!("Event matched merge source: {}", source_name);
            }
        }

        // For join sources, route through the JoinBuffer for correlation
        if let RuntimeSource::Join(ref _sources) = stream.source {
            if let Some(ref mut join_buffer) = stream.join_buffer {
                // Determine which source this event came from using the event_type_to_source mapping
                // This maps event types (e.g., "MarketATick") to source names (e.g., "MarketA")
                let source_name = stream
                    .event_type_to_source
                    .get(&*event.event_type)
                    .cloned()
                    .unwrap_or_else(|| event.event_type.to_string());

                tracing::debug!(
                    "Join stream {}: Adding event from source '{}' (event_type: {})",
                    stream.name,
                    source_name,
                    event.event_type
                );

                // Add event to join buffer and try to correlate (join still needs owned Event)
                match join_buffer.add_event(&source_name, (*event).clone()) {
                    Some(correlated_event) => {
                        tracing::debug!(
                            "Join stream {}: Correlated event with {} fields",
                            stream.name,
                            correlated_event.data.len()
                        );
                        // Continue processing with the correlated event
                        return Self::process_join_result(
                            stream,
                            Arc::new(correlated_event),
                            functions,
                            sinks,
                        )
                        .await;
                    }
                    None => {
                        // No correlation yet - need events from all sources
                        tracing::debug!(
                            "Join stream {}: No correlation yet, waiting for more events (buffer stats: {:?})",
                            stream.name,
                            join_buffer.stats()
                        );
                        return Ok(StreamProcessResult {
                            emitted_events: vec![],
                            output_events: vec![],
                            sink_events_sent: 0,
                        });
                    }
                }
            }
            tracing::warn!("Join stream {} has no JoinBuffer configured", stream.name);
            return Ok(StreamProcessResult {
                emitted_events: vec![],
                output_events: vec![],
                sink_events_sent: 0,
            });
        }

        // Delegate to unified pipeline execution
        pipeline::execute_pipeline(
            stream,
            vec![event],
            0,
            pipeline::SkipFlags::none(),
            functions,
            sinks,
        )
        .await
    }

    /// Process a join result (async-runtime only).
    #[cfg(feature = "async-runtime")]
    async fn process_join_result(
        stream: &mut StreamDefinition,
        correlated_event: SharedEvent,
        functions: &FxHashMap<String, UserFunction>,
        sinks: &FxHashMap<String, Arc<dyn crate::sink::Sink>>,
    ) -> Result<StreamProcessResult, super::error::EngineError> {
        // Delegate to unified pipeline with join-specific skip flags
        pipeline::execute_pipeline(
            stream,
            vec![correlated_event],
            0,
            pipeline::SkipFlags::for_join(),
            functions,
            sinks,
        )
        .await
    }

    // =========================================================================
    // Session Window Sweep
    // =========================================================================

    /// Close the sessions the wall clock has expired, those whose last
    /// event is more than the gap before it, in each session window. Each
    /// runs below its window as a session the clock closes does: through
    /// the rest of its stream, then through the streams below. The sessions
    /// of several streams come in time order, as a pass takes the closes of
    /// several streams (async-runtime only).
    #[cfg(feature = "async-runtime")]
    #[tracing::instrument(skip(self))]
    pub async fn flush_expired_sessions(&mut self) -> Result<(), super::error::EngineError> {
        let budget = self.eval_budget;
        let inner = std::pin::pin!(self.flush_expired_sessions_unscoped());
        super::budget::scoped(budget, super::budget::Meter::NONE, inner).await
    }

    /// [`Self::flush_expired_sessions`], under the budget its caller entered.
    ///
    /// The sessions come in the order a pass takes closes (`pass`): the
    /// earliest last instant first, upstream first at one instant, and what
    /// each gives runs through the streams below before the next.
    #[cfg(feature = "async-runtime")]
    async fn flush_expired_sessions_unscoped(&mut self) -> Result<(), super::error::EngineError> {
        let now = chrono::Utc::now();
        let order = self.window_close_order();
        // What the sweep takes from several streams goes in time order, as
        // a pass takes what it closes (see `pass`): the earliest last
        // instant first, upstream first at one instant, what each session
        // gives through the streams below before the next.
        if order.len() > 1 {
            let mut due: Vec<Option<DateTime<Utc>>> = vec![None; order.len()];
            for (idx, closer) in order.iter().enumerate() {
                let bound = pass::reach(closer, &due).map_or(now, |cap| cap.min(now));
                due[idx] = self.session_due(closer, bound, None);
            }
            if pass::needs_order(&order, &due) {
                // Where each stream's last step stopped: what it holds up
                // to there is only keys whose windows hold nothing.
                let mut after: Vec<Option<DateTime<Utc>>> = vec![None; order.len()];
                while let Some((idx, through)) = pass::next_due(&order, &due) {
                    let closer = &order[idx];
                    let bound = pass::reach(closer, &due).map_or(now, |cap| cap.min(now));
                    let to = bound.min(through);
                    self.sweep_stream(closer, to, after[idx]).await?;
                    after[idx] = Some(to);
                    let was = due[idx];
                    for j in std::iter::once(idx).chain(closer.below.iter().copied()) {
                        let below = &order[j];
                        let bound = pass::reach(below, &due).map_or(now, |cap| cap.min(now));
                        due[j] = self.session_due(below, bound, after[j]);
                    }
                    // A step takes what is due through its bound, and the
                    // next is due past it; one that took nothing ends the
                    // order, and the rest closes stream after stream below.
                    if due[idx] == was {
                        debug_assert!(false, "a sweep of {} took nothing", closer.stream);
                        break;
                    }
                }
                for (idx, closer) in order.iter().enumerate() {
                    self.sweep_stream(closer, now, after[idx]).await?;
                }
                return Ok(());
            }
        }
        for closer in order.iter() {
            self.sweep_stream(closer, now, None).await?;
        }
        Ok(())
    }

    /// The sessions the wall clock `now` has expired in the stream of
    /// `closer`, each run below its window; for sessions per key, those
    /// past `after`, where the sweep's last step of the stream stopped
    /// (async-runtime only).
    #[cfg(feature = "async-runtime")]
    async fn sweep_stream(
        &mut self,
        closer: &WindowCloser,
        now: DateTime<Utc>,
        after: Option<DateTime<Utc>>,
    ) -> Result<(), super::error::EngineError> {
        let stream_name = &closer.stream;
        // The first session window of the stream, and the sessions the wall
        // clock has expired in it, each with where it closes, its last
        // instant: the earliest first, and by key at one instant.
        let Some((window_idx, expired)) = self
            .streams
            .get_mut(stream_name)
            .and_then(|stream| Self::collect_expired_sessions(stream, now, after))
        else {
            return Ok(());
        };
        // Each session runs below its window as a window the clock closes
        // does: through the rest of the stream's pipeline, its result dated
        // at its last instant, and on through the streams below, as an input
        // event of its own whose meter is lent on each poll.
        for (ended, events) in expired {
            let mut input = super::budget::Meter::full(self.event_budget);
            let run = std::pin::pin!(self.run_closed_async(
                stream_name,
                events,
                window_idx + 1,
                pipeline::SkipFlags::for_post_window(),
                Some(ended),
            ));
            super::budget::lending(Some(&mut input), run).await?;
        }
        Ok(())
    }

    /// The sessions of a stream's first session window that the wall clock
    /// `now` has expired, each with where it closes, its last instant, the
    /// earliest first and by key at one instant, and the index of the window
    /// op; for sessions per key, those due past `after`. `None` when it
    /// expired none (async-runtime only).
    #[cfg(feature = "async-runtime")]
    fn collect_expired_sessions(
        stream: &mut StreamDefinition,
        now: DateTime<Utc>,
        after: Option<DateTime<Utc>>,
    ) -> Option<(usize, Vec<DatedEvents>)> {
        let (idx, expired) =
            stream
                .operations
                .iter_mut()
                .enumerate()
                .find_map(|(idx, op)| match op {
                    RuntimeOp::Window(WindowType::Session(w)) => {
                        Some((idx, w.check_expired_dated(now)))
                    }
                    RuntimeOp::Window(WindowType::PartitionedSession(w)) => {
                        Some((idx, w.check_expired_unkeyed_after(after, now)))
                    }
                    _ => None,
                })?;
        (!expired.is_empty()).then_some((idx, expired))
    }

    /// Record trace entries for a pipeline result.
    ///
    /// Inspects the stream's operations and the result to produce per-operator
    /// trace entries and, for SASE streams, pattern-state entries.
    fn record_trace_for_result(
        trace: &mut super::trace::TraceCollector,
        stream_name: &str,
        stream: &StreamDefinition,
        result: &StreamProcessResult,
    ) {
        // Record per-operator summary based on the stream's operations
        for op in &stream.operations {
            let op_name = op.summary_name();
            match op {
                RuntimeOp::WhereExpr(_) | RuntimeOp::WhereClosure(_) | RuntimeOp::Having(_) => {
                    // For filter-type ops, report whether events survived
                    let passed =
                        !result.output_events.is_empty() || !result.emitted_events.is_empty();
                    trace.record(TraceEntry::OperatorResult {
                        stream_name: stream_name.to_string(),
                        op_name: op_name.to_string(),
                        passed,
                        detail: None,
                    });
                }
                RuntimeOp::Aggregate(_) | RuntimeOp::PartitionedAggregate(_) => {
                    let passed =
                        !result.output_events.is_empty() || !result.emitted_events.is_empty();
                    trace.record(TraceEntry::OperatorResult {
                        stream_name: stream_name.to_string(),
                        op_name: op_name.to_string(),
                        passed,
                        detail: None,
                    });
                }
                RuntimeOp::Window(_)
                | RuntimeOp::PartitionedWindow(_)
                | RuntimeOp::PartitionedSlidingCountWindow(_) => {
                    let passed =
                        !result.output_events.is_empty() || !result.emitted_events.is_empty();
                    trace.record(TraceEntry::OperatorResult {
                        stream_name: stream_name.to_string(),
                        op_name: op_name.to_string(),
                        passed,
                        detail: if passed {
                            None
                        } else {
                            Some("window not yet full".to_string())
                        },
                    });
                }
                _ => {}
            }
        }

        // Record SASE pattern state
        if let Some(ref sase) = stream.sase_engine {
            let active_runs = sase.runs.len()
                + sase.parked_run_count()
                + sase
                    .partitioned_runs
                    .values()
                    .map(|partition| partition.runs.len())
                    .sum::<usize>();
            let completed = result.emitted_events.len().max(result.output_events.len());
            trace.record(TraceEntry::PatternState {
                stream_name: stream_name.to_string(),
                active_runs,
                completed,
            });
        }

        // Record emitted output events
        for emitted in &result.emitted_events {
            let fields: Vec<(String, String)> = emitted
                .data
                .iter()
                .map(|(k, v)| (k.to_string(), format!("{v}")))
                .collect();
            trace.record(TraceEntry::EventEmitted {
                stream_name: stream_name.to_string(),
                fields,
            });
        }
    }
}

/// Whether a stream's results have readers: the streams that read a type
/// they carry ([`StreamDefinition::carries`]).
fn output_routed(router: &super::router::EventRouter, stream: &StreamDefinition) -> bool {
    stream
        .carries
        .iter()
        .any(|ty| router.get_routes(ty).is_some())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Three streams whose windows close with events a `.where()` drops
    /// before the aggregate: tumbling, keyed, and session.
    const FILTERED: &str = "event R:\n    k: str\n    v: int\n\
        stream S = R\n    .window(1m)\n    .where(v > 9)\n    .aggregate(n: count())\n    \
        .emit(n: n)\n\
        stream P = R\n    .partition_by(k)\n    .window(1m)\n    .where(v > 9)\n    \
        .aggregate(n: count())\n    .emit(n: n)\n\
        stream Q = R\n    .window(session: 1m)\n    .where(v > 9)\n    \
        .aggregate(n: count())\n    .emit(n: n)\n";

    fn reading(secs: i64) -> Event {
        Event::new("R")
            .with_timestamp(DateTime::from_timestamp(1_600_000_000 + secs, 0).unwrap())
            .with_field("k", "a")
            .with_field("v", 1i64)
    }

    /// The last instants the aggregates of `stream` hold.
    fn held(engine: &Engine, stream: &str) -> Vec<Option<DateTime<Utc>>> {
        engine.streams[stream]
            .operations
            .iter()
            .filter_map(|op| match op {
                RuntimeOp::Aggregate(state) => Some(state.last_instant),
                RuntimeOp::PartitionedAggregate(state) => Some(state.last_instant),
                _ => None,
            })
            .collect()
    }

    /// A close leaves its window's last instant on the aggregates only while
    /// it runs: a window whose events the `.where()` drops all leaves none,
    /// on each path a window closes by.
    #[cfg(feature = "async-runtime")]
    #[tokio::test]
    async fn a_close_leaves_no_last_instant_on_the_aggregates_once_it_ran() {
        let program = varpulis_parser::parse(FILTERED).unwrap();

        // The clock, on the async path: the event at 70 s closes the first
        // window of each stream.
        let (tx, _rx) = tokio::sync::mpsc::channel(64);
        let mut engine = Engine::new(tx);
        engine.load(&program).unwrap();
        for secs in [0, 70] {
            engine.process(reading(secs)).await.unwrap();
        }
        for stream in ["S", "P", "Q"] {
            assert_eq!(held(&engine, stream), [None], "{stream} after its close");
        }
        // The sweep of a live host closes the session the event at 70 s
        // opened.
        engine.flush_expired_sessions().await.unwrap();
        assert_eq!(held(&engine, "Q"), [None], "Q after the sweep");

        // The clock, on the synchronous path.
        let mut engine = Engine::new_sync();
        engine.load(&program).unwrap();
        engine
            .process_batch_sync(vec![reading(0), reading(70)])
            .unwrap();
        for stream in ["S", "P", "Q"] {
            assert_eq!(held(&engine, stream), [None], "{stream} after its close");
        }
    }

    /// An output event as a line: its type, its time, and its fields.
    fn shown(event: &Event) -> String {
        let mut fields: Vec<String> = event
            .data
            .iter()
            .map(|(name, value)| format!("{name}={value}"))
            .collect();
        fields.sort();
        format!(
            "{} {} {}",
            event.event_type,
            event.timestamp.format("%H:%M:%S%.9f"),
            fields.join(" ")
        )
    }

    /// A filter [`Engine::add_filter`] puts in front of a stream leaves it
    /// as a `.where()` written there does: the result of its `.aggregate()`
    /// carries its window's last instant, and the window below takes it.
    #[test]
    fn a_filter_added_in_front_of_a_stream_leaves_its_results_dated() {
        let run = |filter: &str, added: bool| {
            let program = varpulis_parser::parse(&format!(
                "event R:\n    k: str\n    v: int\n\
                 stream S = R{filter}\n    .window(1m)\n    .aggregate(n: count())\n    \
                 .emit(n: n)\n\
                 stream W = S\n    .window(10s)\n    .aggregate(m: sum(n))\n    .emit(m: m)\n"
            ))
            .unwrap();
            let mut engine = Engine::new_sync();
            engine.load(&program).unwrap();
            if added {
                engine
                    .add_filter("S", |e| e.get_int("v").unwrap_or(0) > 0)
                    .unwrap();
            }
            let mut out = Vec::new();
            for (secs, v) in [(0, 1i64), (5, 1), (30, 0), (70, 1)] {
                let event = reading(secs).with_field("v", v);
                out.extend(engine.process_batch_sync_collect(vec![event]).unwrap());
            }
            engine.flush_end_of_input_sync().unwrap();
            out.extend(engine.take_collected_outputs());
            let late = engine.loss_counters().late_events;
            (out.iter().map(shown).collect::<Vec<_>>(), late)
        };
        let (added, late) = run("", true);
        assert_eq!((&added, late), (&run("\n    .where(v > 0)", false).0, 0));
        // The event at 70 s closes S's first window, whose two events give
        // their count at its last instant, and W's window takes it.
        assert!(
            added.contains(&"S 12:27:39.999999999 n=2".to_string())
                && added.contains(&"W 12:27:49.999999998 m=2".to_string()),
            "{added:#?}"
        );
    }

    /// A path that changes a stream's operations and does not place its
    /// `.aggregate()`s anew fails at the next close, in a debug build.
    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "its `.aggregate()`s were not placed anew")]
    fn a_close_checks_that_the_aggregates_are_placed_from_the_operations() {
        let program = varpulis_parser::parse(
            "event R:\n    k: str\n    v: int\n\
             stream S = R\n    .window(1m)\n    .aggregate(n: count())\n    .emit(n: n)\n",
        )
        .unwrap();
        let mut engine = Engine::new_sync();
        engine.load(&program).unwrap();
        // What `add_filter` does, but the placing.
        let stream = engine.streams.get_mut("S").unwrap();
        let keep = |_: &SharedEvent| true;
        stream
            .operations
            .insert(0, RuntimeOp::WhereClosure(Box::new(keep)));
        let _ = engine.process_batch_sync(vec![reading(0), reading(70)]);
    }

    /// The windows a clock closes go through the engine's list of closes a
    /// few at a time, all of them in one pass, and the list keeps its room
    /// for the next close.
    #[test]
    fn a_clock_closes_its_windows_a_few_at_a_time_in_a_list_it_keeps() {
        let program = varpulis_parser::parse(
            "event R:\n    k: str\n    v: int\n\
             stream P = R\n    .partition_by(k)\n    .window(1m)\n    \
             .aggregate(n: count())\n    .emit(n: n)\n",
        )
        .unwrap();
        let keyed = |k: usize, secs: i64| reading(secs).with_field("k", format!("k{k}"));
        let mut engine = Engine::new_sync();
        engine.load(&program).unwrap();

        // The event at 70 s closes the window of one key.
        let results = engine
            .process_batch_sync_collect(vec![keyed(0, 0), keyed(0, 70)])
            .unwrap();
        assert_eq!(results.len(), 1);
        assert!(engine.closes.is_empty());
        assert!(engine.closes.capacity() > 0, "the list is kept");

        // The event at 200 s closes the windows of all the keys at once.
        let keys = CLOSES_AT_ONCE * 4 + 1;
        let many = (0..keys)
            .map(|k| keyed(k, 130))
            .chain([keyed(0, 200)])
            .collect();
        let results = engine.process_batch_sync_collect(many).unwrap();
        assert_eq!(
            results.len(),
            1 + keys,
            "key 0's window to 130 s, and each key's to 190 s"
        );
        assert!(engine.closes.is_empty());
        assert!(
            engine.closes.capacity() <= CLOSES_AT_ONCE,
            "room kept for {} closes",
            engine.closes.capacity()
        );
    }

    /// On the asynchronous engine, one event at a time, the windows a clock
    /// closes go through the list a few at a time, all of them in its pass:
    /// each result leaves in the pass the synchronous engine gives it, and
    /// the window below takes those of one pass together, none late.
    #[cfg(feature = "async-runtime")]
    #[tokio::test]
    async fn the_async_engine_closes_all_a_clock_s_windows_in_its_pass() {
        let program = varpulis_parser::parse(
            "event R:\n    k: str\n    v: int\n\
             stream P = R\n    .partition_by(k)\n    .window(1m)\n    \
             .aggregate(k: last(k), n: count())\n    .emit(k: k, n: n)\n\
             stream W = P\n    .window(10s)\n    .aggregate(m: sum(n))\n    .emit(m: m)\n",
        )
        .unwrap();
        let keys = CLOSES_AT_ONCE * 3 + 8;
        let keyed = |k: usize, secs: i64| reading(secs).with_field("k", format!("k{k:03}"));
        // One event in each key's window, which the event at 200 s closes.
        let input: Vec<Event> = (0..keys)
            .map(|k| keyed(k, 130))
            .chain([keyed(0, 200), keyed(0, 300)])
            .collect();

        let (tx, mut rx) = tokio::sync::mpsc::channel(1 << 16);
        let mut engine = Engine::new(tx);
        engine.load(&program).unwrap();
        let mut passes = Vec::new();
        for event in &input {
            engine.process(event.clone()).await.unwrap();
            let mut pass = Vec::new();
            while let Ok(out) = rx.try_recv() {
                pass.push(shown(&out));
            }
            passes.push(pass);
        }
        assert_eq!(engine.loss_counters().late_events, 0);
        assert!(engine.closes.is_empty());
        assert!(
            (1..=CLOSES_AT_ONCE).contains(&engine.closes.capacity()),
            "the list is kept, with room for {} closes",
            engine.closes.capacity()
        );

        let mut sync = Engine::new_sync();
        sync.load(&program).unwrap();
        let sync_passes: Vec<Vec<String>> = input
            .iter()
            .map(|event| {
                let out = sync
                    .process_batch_sync_collect(vec![event.clone()])
                    .unwrap();
                out.iter().map(shown).collect()
            })
            .collect();
        assert_eq!(passes, sync_passes);
        assert!(
            passes[keys].contains(&format!("W 12:29:59.999999998 m={keys}")),
            "{:#?}",
            passes[keys]
        );
    }

    /// A type that streams make, read below by the stream's name or as the
    /// type of its `.emit as`, holds back no clock and costs the clocks no
    /// look-up while no event of it comes from outside. Once one does, the
    /// windows of its readers wait for its clock, and so does the lateness
    /// of the reader that declares it.
    #[test]
    fn a_made_type_joins_the_clocks_once_it_comes_from_outside() {
        let program = varpulis_parser::parse(
            "event A:\n    v: int\n\nevent X:\n    n: int\n\n\
             stream S = A\n    .window(1m)\n    .aggregate(n: count())\n    .emit(n: n)\n\n\
             stream T = A\n    .window(1m)\n    .aggregate(n: count())\n    \
             .emit as X(n: n)\n\n\
             stream W = S\n    .window(5m)\n    .aggregate(c: count())\n    .emit(c: c)\n\n\
             stream V = X\n    .allowed_lateness(1m)\n    .window(5m)\n    \
             .aggregate(c: count())\n    .emit(c: c)\n",
        )
        .unwrap();
        let event = |event_type: &str, secs: i64| {
            Event::new(event_type)
                .with_timestamp(DateTime::from_timestamp(1_600_000_000 + secs, 0).unwrap())
                .with_field("v", 1i64)
                .with_field("n", 1i64)
        };
        // What the windows of `W` and `V` and the lateness of `V` wait for.
        let waits = |engine: &mut Engine| {
            let lateness = engine.lateness_sources();
            let names = |types: &[(String, Duration)]| -> Vec<String> {
                types.iter().map(|(t, _)| t.clone()).collect()
            };
            (
                engine.close_sources("W").unwrap(),
                engine.close_sources("V").unwrap(),
                names(&lateness["V"].types),
            )
        };
        let mut engine = Engine::new_sync();
        engine.load(&program).unwrap();
        engine.process_batch_sync(vec![event("A", 0)]).unwrap();
        let only_a = vec!["A".to_string()];
        assert_eq!(waits(&mut engine), (only_a.clone(), only_a.clone(), only_a));
        engine
            .process_batch_sync(vec![event("S", 10), event("X", 10)])
            .unwrap();
        let with = |made: &str| vec!["A".to_string(), made.to_string()];
        assert_eq!(waits(&mut engine), (with("S"), with("X"), with("X")));
    }
}
