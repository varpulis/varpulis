//! Event dispatch: processing incoming events through stream pipelines.
//!
//! This module contains the `impl Engine` methods for event processing:
//! `process_batch_sync()`, the clocks that close windows and absences, and
//! their helpers. What goes by when an event comes, and `tick_sync_at()`, are
//! in `silence`.

mod gate;
mod pass;
mod reach;
mod silence;
mod turns;

use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use gate::CloseGate;
pub(crate) use gate::GateShape;
use pass::Settle;
use rustc_hash::{FxHashMap, FxHashSet};
use silence::Arrival;
pub(crate) use silence::{Heard, HostClock, SilenceKept};
use tracing::{debug, warn};
pub(crate) use turns::Turns;
use varpulis_core::time_range;

use super::budget::{InputId, Inputs};
use super::evaluator::matches;
use super::output::{Outgoing, Output};
use super::trace::TraceEntry;
use super::types::{
    RuntimeOp, RuntimeSource, StreamDefinition, StreamProcessResult, UserFunction, Way,
};
use super::{evaluator, pipeline, Engine};
use crate::event::{Event, SharedEvent};
use crate::join::JoinBuffer;
use crate::sase::{Matches, SaseEngine, StepClocks};
use crate::sequence::SequenceContext;
use crate::window::WindowEnd;

/// What [`Engine::place`] made of an input event's time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Placed {
    /// Its time was usable, and it keeps it.
    AtItsTime,
    /// It had no usable time, and goes at this time; at its arrival time
    /// when `None`.
    Unreadable(Option<DateTime<Utc>>),
}

/// The streams of its type that skip an input event, by their places in the
/// type's routes, in order: it came too late for their `.allowed_lateness()`,
/// or for that of the streams a pattern reads the type through. `None` for
/// every event a stream outputs.
type LateFor = Option<Box<[usize]>>;

/// What a stream made, waiting for the streams that read its type, with
/// those it has passed through.
type Queued = (SharedEvent, Passed);

/// The streams that what an input event or a close gives has passed through:
/// how many, and the place of the first among those that read the input
/// event.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
struct Passed {
    streams: usize,
    first: usize,
}

/// What the events that run at once come from: an input event, or a close of
/// a pass.
struct Cause {
    /// The input event it is, or counts as, whose meter is in force.
    input: InputId,
    /// The time of the input event, or when the close is due.
    due: DateTime<Utc>,
    /// 0 and the number of the input event among those that the turns take
    /// in ([`turns`]), or one more than the place of the stream that closed
    /// ([`WindowCloser::place`]).
    from: (usize, u64),
    /// How far the clock of its type was past the time of the input event as
    /// it was read ([`Engine::late_by`]). Zero for a close.
    late: std::time::Duration,
}

/// Where a result comes among all that goes out around one input event: when
/// its cause is due, which it is, and the streams passed through from there.
/// The closes come in the order of the clock, those of one instant as the
/// streams that closed are placed, and what the input event gives comes level
/// by level. Streams that nothing joins never share one.
type Rank = (DateTime<Utc>, (usize, u64), Passed);

/// An event on its way to the output, with its input event: a copy the
/// output takes of it comes off that input event's bytes.
type Emitted = (Outgoing, InputId, Rank);

/// What a close took from its stream.
#[derive(Clone, Copy)]
struct Closed {
    /// The operator it took it from: the pattern, or a time window. `None` for
    /// an outer join, whose events run through all of them.
    op: Option<usize>,
    /// Where the window that closed ends, which gives the last instant an
    /// `.aggregate()` dates its result at; `None` for anything else.
    ended: Option<WindowEnd>,
    /// The time of the first event it took: the deadline of the waits, when
    /// the pattern gave them.
    first: Option<DateTime<Utc>>,
    /// The input event it counts as, whose meter is in force.
    input: InputId,
}

/// How the streams below take what a close gives ([`Engine::give_closed`]).
enum Below<'a> {
    /// At once, before the next close: a pass (`pass`). What the stream and
    /// they emit goes on this list.
    AtOnce(&'a mut Vec<Emitted>),
    /// Each at its turn ([`turns`]).
    InTurn(&'a mut Turns),
}

impl Below<'_> {
    /// Whether the close is one of the clocks', and not of the end of the
    /// input.
    const fn on_the_clock(&self) -> bool {
        match self {
            Self::AtOnce(_) => true,
            Self::InTurn(turns) => !turns.end,
        }
    }
}

/// The streams below a stream that close on the clock ([`closes_on_time`]), by
/// their place in close order, each with how far before the last instant of
/// one of its closes what that close gives can reach it
/// ([`Engine::closers_reached`]).
type Reached = Vec<(usize, Option<Duration>)>;

/// The clock of a pattern that time completes matches of: what can still
/// cancel or extend one of its waits, an absence, or a closure that ends it
/// under `.longest()` or `.subsets()`. A wait completes once this clock has
/// passed its deadline ([`Self::slowest`]), in the pass that finds it has
/// ([`pass`]). The type that starts the pattern is not in it, nor a faster
/// one: neither can change a wait.
///
/// Each type a run can wait for at a step has one too ([`StepInputs`]).
#[derive(Debug)]
pub(crate) struct PatternClock {
    /// Each input event type feeding a type that can cancel or extend a wait
    /// ([`crate::sase::SaseEngine::holding_types`]), or the type a step takes,
    /// with how far behind that type's clock this one stays: as far as the
    /// streams in between may still date what they give, as for a window
    /// ([`WindowCloser::sources`]), and the `.watermark()` of the pattern's own
    /// stream. A type that streams make is read once the input types feeding it
    /// are, whether or not the streams have given one. The waits open in a
    /// stream in between hold this clock back no further: each goes by some of
    /// these types, held back no more than here, and is complete once they have
    /// passed its deadline. They do hold back the clock of a window
    /// ([`WindowCloser::held_by`]), which goes on without a type not read yet.
    types: Box<[(String, Duration)]>,
}

impl PatternClock {
    /// The time it has reached: the slowest of its types' clocks, `clocks`,
    /// each held back. A wait whose deadline is before it is complete:
    /// nothing that could cancel or extend it is still to come. `unread`
    /// stands for the clock of a type not read yet, which holds every wait
    /// while there is none: live, until it has been quiet past the idle
    /// grace since the first event read; in a replay, until the end of the
    /// input.
    fn slowest(
        &self,
        clocks: &FxHashMap<String, DateTime<Utc>>,
        unread: Option<DateTime<Utc>>,
    ) -> Option<DateTime<Utc>> {
        self.slowest_of(|source| clocks.get(source).copied().or(unread))
    }

    /// The slowest of its types' clocks, as `clock_of` gives them, each held
    /// back. `None` when one of them has none.
    #[inline]
    fn slowest_of(
        &self,
        clock_of: impl Fn(&str) -> Option<DateTime<Utc>>,
    ) -> Option<DateTime<Utc>> {
        let mut slowest: Option<DateTime<Utc>> = None;
        for (source, behind) in &*self.types {
            let clock = before(clock_of(source)?, *behind);
            slowest = Some(slowest.map_or(clock, |slowest| slowest.min(clock)));
        }
        slowest
    }
}

/// How far the clocks have come for the events that an outer join gives
/// alone ([`crate::join::JoinBuffer::take_unmatched`]).
#[derive(Debug)]
struct JoinClocks {
    /// The types feeding each of its two sources, each with how far behind that
    /// type's clock what it gives can be dated, as in [`PatternClock::types`].
    sources: [PatternClock; 2],
    /// Those of both, each with how far the `.watermark()`s on its way hold it
    /// back.
    newest: Box<[(String, Duration)]>,
    /// How far behind the latest of those clocks a source counts.
    lag: Duration,
    /// How far behind the clocks an event of a source can still come.
    delay: Duration,
    /// The sources whose events it keeps.
    keeps: [bool; 2],
}

impl JoinClocks {
    /// The close times of the join: the time that the events still to come
    /// from one source start at is when those of the other that are in no pair
    /// are due, once it is past the last instant they could match at. It is the
    /// slowest clock of the source, that of a type not read yet counting for
    /// nothing, or the latest clock of the join less the lag where that is
    /// further; less the delay. The second of the two is that of the side the
    /// join keeps, of its first source when it keeps both, and the first of the
    /// two is that of the other then. `None` while no type has been read.
    fn times(
        &self,
        clocks: &FxHashMap<String, DateTime<Utc>>,
        unread: Option<DateTime<Utc>>,
    ) -> Option<CloseTimes> {
        let reached = self.newest.iter().filter_map(|(ty, behind)| {
            let clock = clocks.get(ty.as_str()).copied().or(unread)?;
            Some(before(clock, *behind))
        });
        let least = before(reached.max()?, self.lag);
        let past = |source: &PatternClock| {
            let slowest = source.slowest(clocks, unread);
            before(slowest.map_or(least, |clock| clock.max(least)), self.delay)
        };
        let [first, second] = &self.sources;
        let kept = past(if self.keeps[0] { second } else { first });
        let other = if self.keeps == [true; 2] {
            past(first)
        } else {
            kept
        };
        Some((other, Some(kept)))
    }

    /// How far the latest clock is past those times, at the least.
    fn behind(&self) -> Duration {
        let further = |a: Duration, b: Duration| a.checked_add(&b).unwrap_or(Duration::MAX);
        let sources = self.sources.iter();
        let slowest = sources.map(|source| least_behind(&source.types));
        let newest = further(least_behind(&self.newest), self.lag);
        further(slowest.fold(newest, Duration::min), self.delay)
    }
}

/// The outer join `stream` is, if it is one: time completes what it gives
/// alone, as it completes the waits of a pattern.
fn outer_join(stream: &StreamDefinition) -> Option<&JoinBuffer> {
    stream.join_buffer.as_ref().filter(|join| join.is_outer())
}

/// The earliest deadline of what time completes in `stream`: a wait of its
/// pattern, or an event that an outer join is to give alone.
fn earliest_deadline(stream: &StreamDefinition) -> Option<DateTime<Utc>> {
    match &stream.sase_engine {
        Some(sase) => sase.earliest_deadline(),
        None => stream.join_buffer.as_ref()?.earliest_unmatched(),
    }
}

/// What the runs of each pattern wait for at a step.
#[derive(Default)]
pub(crate) struct StepInputs {
    /// By stream, the clock of each type its pattern asks for, in the order of
    /// [`crate::sase::SaseEngine::asked_types`].
    by_stream: FxHashMap<String, Box<[StepClock]>>,
    /// The types that a pattern reads and that have a clock of their own
    /// ([`StepClock::Own`]): what comes late of them does by that clock.
    own: FxHashSet<String>,
    /// By stream, how far back the clock of each type that the runs of its
    /// pattern wait for is held at the least, by the `.watermark()`s and the
    /// windows on the way. A run already waits that much longer than its
    /// deadline says. Left out for a pattern that waits for a type held back
    /// by none.
    held_back: FxHashMap<String, std::time::Duration>,
}

/// The clock of a type that a step takes.
enum StepClock {
    /// That of the input types feeding it.
    Fed(PatternClock),
    /// The latest time of an event of the type itself
    /// (`Engine::made_type_clocks`), less what the `.watermark()`s on the way
    /// hold back. A stream on the way dates what it gives with nothing to
    /// bound how far behind its inputs that is ([`gives_undated`]), so no
    /// clock of theirs says that the events of a time have all come.
    Own(String, Duration),
}

impl StepClock {
    /// How far back it is held behind each type it goes by.
    fn held_back(&self) -> impl Iterator<Item = Duration> + '_ {
        let (fed, own) = match self {
            Self::Fed(clock) => (&*clock.types, None),
            Self::Own(_, behind) => (&[][..], Some(*behind)),
        };
        fed.iter().map(|(_, behind)| *behind).chain(own)
    }

    /// Whether an event of the type can come behind this clock: it goes by the
    /// events of the type itself, or by several sources, of which one can be
    /// read behind another, or it is held back, for what comes out of order. One
    /// source read in its order has each event's time as its clock reads it.
    fn can_lag(&self) -> bool {
        match self {
            Self::Own(..) => true,
            Self::Fed(clock) => {
                clock.types.len() > 1 || clock.types.iter().any(|(_, behind)| !behind.is_zero())
            }
        }
    }
}

/// The clocks a pass follows, as they stood before what moved them: the input
/// event the pass goes before, or the silence of quiet types. What the pass
/// gives finds them there, or as far as the instant that closes
/// ([`StepTimes`]).
#[derive(Default)]
pub(crate) struct Moved {
    /// Each type whose clock moved, with that clock before: the first time
    /// there is when it had none.
    types: Vec<(Arc<str>, DateTime<Utc>)>,
    /// The clock of a type not read yet before it moved, the same way.
    unread: Option<DateTime<Utc>>,
    /// Each type whose own clock moved ([`StepClock::Own`]), the same way.
    made: Vec<(Arc<str>, DateTime<Utc>)>,
}

impl Moved {
    /// The clock of `source` before it moved, when it did.
    fn before(&self, source: &str) -> Option<DateTime<Utc>> {
        Self::first(&self.types, source)
    }

    fn first(moved: &[(Arc<str>, DateTime<Utc>)], source: &str) -> Option<DateTime<Utc>> {
        let mut types = moved.iter();
        types.find(|(ty, _)| **ty == *source).map(|(_, was)| *was)
    }

    /// The own clock of `ty` moves, from where it `was`.
    fn note_made(&mut self, ty: &Arc<str>, was: Option<DateTime<Utc>>) {
        if Self::first(&self.made, ty).is_none() {
            let was = was.unwrap_or(DateTime::<Utc>::MIN_UTC);
            self.made.push((Arc::clone(ty), was));
        }
    }

    fn clear(&mut self) {
        self.types.clear();
        self.unread = None;
        self.made.clear();
    }
}

/// What a pattern can still take at its steps when it reads an event:
/// nothing dated before the clock of the step's type
/// ([`crate::sase::StepClocks`]).
pub(super) struct StepTimes<'a> {
    steps: Option<&'a StepInputs>,
    /// The clock of each input type read.
    read: &'a FxHashMap<String, DateTime<Utc>>,
    /// The clock of each type that has one of its own ([`StepClock::Own`]).
    made: &'a FxHashMap<String, DateTime<Utc>>,
    /// The clock of a type not read yet, as for [`PatternClock::slowest`].
    unread: Option<DateTime<Utc>>,
    moved: &'a Moved,
    /// The instant of what a pass gives, in time order: the rest of what the
    /// clocks it follows (`moved`) have passed is still to come, so it finds
    /// those no further than this, and where they stood before if that is
    /// later. An input event finds nothing due, and the last time there is
    /// here.
    upto: DateTime<Utc>,
    /// At the end of the input, which a stream reads in time order
    /// ([`turns`]): nothing it still has to read is dated before this time,
    /// and no clock is behind it.
    from: Option<DateTime<Utc>>,
    /// For a stream that has something waiting to be read: where a clock
    /// stood before the call counts only as far as the stream has read since
    /// that began.
    seen: Option<&'a turns::Seen>,
    /// For a stream that reads as things come, in its turn: the latest time it
    /// has read in this call of each type with a clock of its own. A pass moves
    /// such a clock as the event is read, and the turns as it is given.
    read_of_own: Option<&'a [(Arc<str>, DateTime<Utc>)]>,
    /// How late the input event at hand came, or the one that the event at
    /// hand is made of ([`Cause::late`]).
    pub(super) late: std::time::Duration,
}

/// The clocks as they stand, for the steps of the patterns of `$engine`,
/// whose streams stay free to change: [`StepTimes`] of an input event.
macro_rules! step_times {
    ($engine:ident) => {
        StepTimes {
            steps: $engine.step_inputs.as_ref(),
            read: &$engine.source_clocks,
            made: &$engine.made_type_clocks,
            unread: $engine.unread_clock,
            moved: &$engine.moved,
            upto: DateTime::<Utc>::MAX_UTC,
            from: None,
            seen: None,
            read_of_own: None,
            late: std::time::Duration::ZERO,
        }
    };
}
use step_times;

impl StepTimes<'_> {
    /// How late the event at hand comes for the pattern of `stream`: by more
    /// than what holds back the clocks its runs wait for, which covers the
    /// rest ([`StepInputs::held_back`]).
    pub(super) fn late_for(&self, stream: &str) -> std::time::Duration {
        if self.late.is_zero() {
            return self.late;
        }
        let held = self.steps.and_then(|steps| steps.held_back.get(stream));
        held.map_or(self.late, |held| self.late.saturating_sub(*held))
    }

    /// The clock of the `step`th type the pattern of `stream` asks for.
    /// `None` while a type feeding it has none: it ends no run.
    pub(super) fn of(&self, stream: &str, step: usize) -> Option<DateTime<Utc>> {
        let clock = || match self.steps?.by_stream.get(stream)?.get(step)? {
            StepClock::Fed(clock) => clock.slowest_of(|source| self.clock_of(source)),
            StepClock::Own(ty, behind) => {
                let made = *self.made.get(ty.as_str())?;
                let was = || Moved::first(&self.moved.made, ty);
                let made = match self.read_of_own {
                    Some(read) => was().map_or(made, |was| {
                        Moved::first(read, ty).map_or(was, |read| read.max(was))
                    }),
                    None => self.come_to(made, was),
                };
                Some(before(made, *behind))
            }
        };
        let clock = clock();
        let seen = self.seen.and_then(|seen| seen.of(step));
        // `None` is before any time.
        clock.max(self.from).max(seen)
    }

    /// The clock of the input type `source`.
    #[inline]
    fn clock_of(&self, source: &str) -> Option<DateTime<Utc>> {
        let read = self.read.get(source).copied();
        let clock = read.or(self.unread)?;
        Some(self.come_to(clock, || match read {
            Some(_) => self.moved.before(source),
            None => self.moved.unread,
        }))
    }

    /// How far a clock that stands at `clock` has come for the event at
    /// hand. `was`: where it stood before it moved, when it did.
    #[inline]
    fn come_to(
        &self,
        clock: DateTime<Utc>,
        was: impl FnOnce() -> Option<DateTime<Utc>>,
    ) -> DateTime<Utc> {
        if clock <= self.upto {
            return clock;
        }
        let stood = was().unwrap_or(clock);
        let stood = self.seen.map_or(stood, |seen| stood.min(seen.through()));
        stood.max(self.upto)
    }
}

/// The events of a time window that closed, with where it ends.
pub(super) type DatedEvents = (WindowEnd, Vec<SharedEvent>);

/// How many windows a clock's close takes from a stream at a time, into the
/// engine's list of closes, which keeps room for them from one close to the
/// next (`Engine::closes`). Windows the clock closes past those come in the
/// next few.
const CLOSES_AT_ONCE: usize = 64;

/// What time has completed in a stream ([`Engine::collect_absences`]).
#[derive(Debug)]
enum Completed {
    /// The matches of its pattern, and the index of the pattern's op.
    Matches(usize, Matches),
    /// The events that its outer join gives alone, each with its source. They
    /// can be many: the result of each is made as its close begins.
    Alone(Vec<(usize, SharedEvent)>),
}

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
    /// No stream reads its type, which has no clock.
    Unread,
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

/// A stream holding a time window or an absence, or an outer join, whose
/// events in no pair time completes as it does the waits of an absence; and
/// what its clock waits for: the types that feed it, through any chain of
/// streams, and the patterns above it that time completes. A stream is above
/// the streams that read the types its results carry: its name, the type of
/// its `.emit as`, or those the functions its `.process()` calls emit
/// ([`StreamDefinition::carries`]).
pub(crate) struct WindowCloser {
    stream: String,
    /// The place of the stream among all those of the program, upstream first
    /// ([`Engine::upstream_first`]).
    place: usize,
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
    /// behind. Empty for an outer join, which goes by [`Self::unmatched`].
    sources: Box<[(String, Duration)]>,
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
    /// Time alone completes some of its pattern's matches, a negated step,
    /// or a closure that ends the pattern under `.longest()` or
    /// `.subsets()`; or ends its runs, a negation before its last step. Or it
    /// is an outer join.
    absences: bool,
    /// The clocks of the events it gives alone, when it is an outer join.
    unmatched: Option<Box<JoinClocks>>,
    /// The clock of its pattern, when time completes matches of it. A
    /// pattern whose negation comes before its last step gives a match with
    /// an event only: it has none, and its close moves it to the clock the
    /// stream's windows close on.
    pattern_clock: Option<PatternClock>,
    /// It holds a time window. A stream that holds none has only its
    /// pattern to close.
    windows: bool,
    /// Its first time window is a session window per key: a key an event
    /// opens takes its bound from the clock before the event, so that clock
    /// moves once the event is read ([`Engine::move_session_clocks`]).
    keyed_sessions: bool,
    /// Its own `.watermark(out_of_order: ...)`, which holds its windows
    /// that much behind the clock they close on.
    out_of_order: Option<Duration>,
    /// The streams below it that close on the clock ([`closes_on_time`]), by their
    /// place in close order: what it gives can reach them, through any chain
    /// of streams, and make a close of theirs due in the same pass
    /// ([`pass`]).
    below: Box<[usize]>,
    /// The streams above it that close on the clock ([`closes_on_time`]), by their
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
    /// all past a `None` ([`Engine::step_reach`]).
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
    /// How far the latest clock is past the time its windows close at, and
    /// its pattern's waits complete at, at the least: its own
    /// `.watermark()`, and the least of how far behind their clocks the
    /// types feeding it stay. A window closes once every type feeding it,
    /// held back so, has passed its end, so no sooner than the latest clock
    /// is that far past it ([`gate::CloseGate`]).
    lag: Duration,
}

impl WindowCloser {
    /// Whether its close times stay where they are through a pass: no
    /// pattern above holds its clock back, and it has no pattern of its own
    /// that time completes, whose waits its windows stay behind.
    pub(super) fn steady(&self) -> bool {
        !self.absences && self.held_by.is_empty()
    }
}

/// The event time a stream's windows close at, and the time its absences
/// complete at, if it holds any and any is due ([`Engine::close_times`]). Of an
/// outer join, which holds neither, those of the events it gives alone
/// ([`JoinClocks::times`]).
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

/// The event time the windows of `stream` close at, `wm` but for its own
/// pattern, whose matches go into them: no later than the earliest match it
/// still holds back once it has given those due by `given`, its clock, which
/// holds the clocks of the streams below too ([`Engine::slowest_clock`]). A
/// late wait gives its match, dated at its deadline, once that clock has passed
/// it by as much as it is late.
fn behind_its_pattern(
    stream: &StreamDefinition,
    given: Option<DateTime<Utc>>,
    wm: DateTime<Utc>,
) -> DateTime<Utc> {
    let held = stream.sase_engine.as_ref().and_then(|sase| match given {
        // What is left is due at its clock or later, but for the late waits.
        Some(given) if given >= wm && !sase.has_late_waits() => None,
        Some(given) => sase.earliest_deadline_from(given),
        None => sase.earliest_deadline(),
    });
    held.map_or(wm, |held| held.min(wm))
}

/// The pattern of `stream`, when time completes matches of it: the engine
/// gives it its clock then ([`PatternClock`]).
fn completed_by_time(stream: &StreamDefinition) -> Option<&crate::sase::SaseEngine> {
    stream
        .sase_engine
        .as_ref()
        .filter(|sase| sase.follows_host_clock())
}

/// The least of how far behind their clocks `types` stay.
fn least_behind(types: &[(String, Duration)]) -> Duration {
    types
        .iter()
        .map(|(_, behind)| *behind)
        .min()
        .unwrap_or_default()
}

/// What reaches a stream from above, which its clock waits for (see
/// [`WindowCloser`]): each input event type, and each pattern that time
/// completes, with how far behind it.
#[derive(Clone, Default)]
pub(crate) struct Upstream {
    types: Vec<(String, Duration)>,
    held_by: Vec<(String, Duration)>,
    /// The same types, each with how far the `.watermark()`s on its way hold
    /// it back, and nothing else, by the way that does the least.
    newest: Vec<(String, Duration)>,
    /// A stream on the way gives its events with nothing to bound how far
    /// behind these clocks they are dated ([`gives_undated`]). No stream
    /// that closes on the clock reads one: the load refuses it (E017). A
    /// step can, and goes by the times of those events.
    undated: bool,
    /// How far the `.watermark()`s on the way hold back what comes through
    /// them, by the longest way.
    tolerance: Duration,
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

    /// Keep `name` at `behind`, or less far behind where another path holds
    /// it so.
    fn note_newest(list: &mut Vec<(String, Duration)>, name: &str, behind: Duration) {
        match list.iter_mut().find(|(known, _)| known == name) {
            Some((_, known)) => *known = (*known).min(behind),
            None => list.push((name.to_string(), behind)),
        }
    }

    /// Take in what reaches `other`, held back a further `tolerance` by a
    /// `.watermark()`, and `span` by a window whose events go on.
    fn add(&mut self, other: &Self, tolerance: Duration, span: Duration) {
        // Held at the longest span a `Duration` holds.
        let further = |b: Duration, by: Duration| b.checked_add(&by).unwrap_or(Duration::MAX);
        let behind = further(tolerance, span);
        for (name, b) in &other.types {
            Self::note(&mut self.types, name, further(*b, behind));
        }
        for (name, b) in &other.held_by {
            Self::note(&mut self.held_by, name, further(*b, behind));
        }
        for (name, b) in &other.newest {
            Self::note_newest(&mut self.newest, name, further(*b, tolerance));
        }
        self.undated |= other.undated;
        self.tolerance = self.tolerance.max(further(other.tolerance, tolerance));
    }
}

/// Whether `stream` gives events at their own times with nothing to bound
/// how far behind its clock they are: those a count window or a session
/// window lets go on, without an `.aggregate()`.
fn gives_undated(stream: &StreamDefinition) -> bool {
    let session = gate::is_session(stream) && Engine::window_span(stream).is_some();
    gate::count_window_goes_on(stream) || session
}

/// The streams and what each reads, for [`Upstream`].
struct Graph<'a> {
    inputs: FxHashMap<&'a str, Vec<&'a str>>,
    /// The streams whose results carry each type ([`makers`]).
    makers: FxHashMap<&'a str, Vec<&'a str>>,
    streams: &'a FxHashMap<String, StreamDefinition>,
    /// Those that only filter, which a step reads its source through.
    through: &'a evaluator::through::Through,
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
        self.input_through(name, |_| true)
    }

    /// [`Self::input_of`] through the types that are `among` those the
    /// stream reads.
    fn input_through(&mut self, name: &str, among: impl Fn(&str) -> bool) -> Upstream {
        let mut found = Upstream::default();
        let inputs = self.inputs.get(name).cloned().unwrap_or_default();
        for input in inputs.into_iter().filter(|input| among(input)) {
            let behind = self.steps_behind(name, input);
            let makers = self.makers.get(input).cloned().unwrap_or_default();
            let made = !makers.is_empty();
            for maker in makers {
                let output = self.out_of(maker);
                found.add(&output, behind, Duration::zero());
            }
            if !made || self.clocks.contains_key(input) {
                Upstream::note(&mut found.types, input, behind);
                Upstream::note_newest(&mut found.newest, input, behind);
            } else if !self.unclocked.contains(&input) {
                self.unclocked.push(input);
            }
        }
        found
    }

    /// How far behind the type `input` the steps of the stream `name` that
    /// read it through other streams stay. A step, or a `.not()`, that names
    /// a stream that only filters reads that stream's source in its place
    /// ([`Way`]), and its `.watermark()` holds the type back as it holds back
    /// what the stream gives: with those of the streams above it on the way,
    /// and the longest way for the type.
    fn steps_behind(&self, name: &str, input: &str) -> Duration {
        let ways = self.streams.get(name).map_or(&[][..], |s| &s.ways);
        let held = |way: &Way| {
            let streams = self.through.way(way.through);
            let holds = streams.filter_map(|stream| self.out_of_order.get(&*stream.name));
            holds.fold(Duration::zero(), |behind, hold| {
                behind.checked_add(hold).unwrap_or(Duration::MAX)
            })
        };
        let ways = ways.iter().filter(|way| way.source == input);
        ways.map(held).max().unwrap_or_else(Duration::zero)
    }

    /// What the clock of the pattern of the stream `name` waits for
    /// ([`PatternClock`]), when time completes matches of it: the input
    /// types feeding those that can cancel or extend a wait, each with how
    /// far behind its clock, the stream's own `.watermark()` included.
    fn pattern_input(&mut self, name: &str) -> Option<Vec<(String, Duration)>> {
        let sase = completed_by_time(self.streams.get(name)?)?;
        let holding = sase.holding_types();
        let holds = |ty: &str| holding.iter().any(|held| **held == *ty);
        Some(self.reaching_steps(name, holds).types)
    }

    /// The clocks of the events that the stream `name` gives alone, when it is
    /// an outer join: what reaches each of its sources. The join's own
    /// `.watermark()` is in its delay.
    fn join_clocks(&mut self, name: &str) -> Option<Box<JoinClocks>> {
        let stream = self.streams.get(name)?;
        let join = outer_join(stream)?;
        let of = |s: usize| {
            let source = join.sources().get(s);
            move |ty: &str| source.is_some_and(|source| stream.join_source(ty) == source)
        };
        let mut newest = Vec::new();
        let mut reaching = |s| {
            let reaching = self.input_through(name, of(s));
            for (ty, behind) in &reaching.newest {
                Upstream::note_newest(&mut newest, ty, *behind);
            }
            PatternClock {
                types: reaching.types.into_boxed_slice(),
            }
        };
        let sources = [reaching(0), reaching(1)];
        let (_, lag, delay) = join.spans();
        Some(Box::new(JoinClocks {
            sources,
            newest: newest.into_boxed_slice(),
            lag,
            delay,
            keeps: [join.keeps(0), join.keeps(1)],
        }))
    }

    /// The clock of a step of the stream `name` that takes the type `ty`,
    /// held back by the stream's own `.watermark()`.
    fn step_clock(&mut self, name: &str, ty: &str) -> StepClock {
        let input = self.reaching_steps(name, |input| input == ty);
        if input.undated {
            return StepClock::Own(ty.to_string(), input.tolerance);
        }
        StepClock::Fed(PatternClock {
            types: input.types.into_boxed_slice(),
        })
    }

    /// The types that the pattern of the stream `name` reads and that have a
    /// clock of their own ([`StepClock::Own`]).
    fn undated_input(&mut self, name: &str) -> Vec<String> {
        let mut read = self.inputs.get(name).cloned().unwrap_or_default();
        read.retain(|ty| self.input_through(name, |input| input == *ty).undated);
        read.into_iter().map(str::to_string).collect()
    }

    /// What reaches the pattern of the stream `name` through the types that
    /// are `among` those it reads, held back by the stream's `.watermark()`.
    fn reaching_steps(&mut self, name: &str, among: impl Fn(&str) -> bool) -> Upstream {
        let input = self.input_through(name, among);
        let mut held = Upstream::default();
        let tolerance = self.out_of_order.get(name).copied().unwrap_or_default();
        held.add(&input, tolerance, Duration::zero());
        held
    }

    /// What the output of the stream `name` waits for: what reaches its
    /// input, held back by its `.watermark()` and by the span of its time
    /// window when the window's events go on without an `.aggregate()`
    /// ([`Engine::window_span`]), and the stream itself when time completes
    /// its pattern, held back by that span: its matches go into the window. An
    /// outer join holds it back by its `.allowed_lateness()` too, and stands
    /// there itself: it gives an event alone once the clocks have passed the
    /// last instant it could match at by both, and dates it at that instant.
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
            let lateness = outer_join(stream).map_or_else(Duration::zero, JoinBuffer::lateness);
            let tolerance = out_of_order.checked_add(&lateness);
            let input = self.input_of(name);
            output.add(&input, tolerance.unwrap_or(Duration::MAX), span);
            if Engine::completes_on_time(stream) {
                Upstream::note(&mut output.held_by, name, span);
            }
            output.undated |= gives_undated(stream);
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
    /// [`Self::judge_then_move_clock`]): windows and the watermark go by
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

    /// Mark such an event as one with no usable time.
    #[cold]
    fn mark_outside_the_clocks(event: &mut Event) {
        varpulis_core::event_time::stamp(event, varpulis_core::event_time::EventTime::Unreadable);
    }

    /// Hold an owned input event to its `arrival`, when it has one
    /// ([`Self::hold_to`]), and [`Self::place`] it, no later than that.
    /// Returns whether its time was usable.
    #[inline]
    fn note_time(&mut self, event: &mut Event, arrival: Option<Arrival>) -> bool {
        if let Some(arrival) = arrival {
            self.hold_to(event, arrival);
        } else if Self::outside_the_clocks(event) {
            Self::mark_outside_the_clocks(event);
            event.timestamp = Utc::now();
        }
        match self.place(event) {
            Placed::AtItsTime => true,
            Placed::Unreadable(at) => {
                if let Some(at) = at {
                    event.timestamp = arrival.map_or(at, |arrival| arrival.hold(at));
                }
                false
            }
        }
    }

    /// Judge how late an input event, `id` of a batch, comes to the streams
    /// of its type, then move the clock of its type, before any stream reads
    /// the event: a batch drops what its events drop one by one.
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
    /// drops it, and the idle grace counts the type's silence from its
    /// `arrival`.
    fn judge_then_move_clock(
        &mut self,
        event: &SharedEvent,
        (readable, arrival): (bool, Option<Arrival>),
        inputs: &mut Inputs,
        id: InputId,
    ) -> Lateness {
        let lateness = self.judge_lateness(event, inputs, id);
        if readable && !self.observe_source_clock(event, arrival) {
            return Lateness::Unread;
        }
        lateness
    }

    /// The lateness of [`Self::judge_then_move_clock`], and the watermark.
    fn judge_lateness(
        &mut self,
        event: &SharedEvent,
        inputs: &mut Inputs,
        id: InputId,
    ) -> Lateness {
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
            // The copy a side output takes comes off the event's bytes.
            let _input = inputs.lend(id);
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

    /// Drop an input event for each stream of its type that it comes too
    /// late for: send it to that stream's side output, or count it.
    fn drop_late(&mut self, event: &SharedEvent) -> Lateness {
        let Some(routes) = self.router.get_routes(&event.event_type).cloned() else {
            return Lateness::Read(None);
        };
        let sources = self.lateness_sources();
        let mut late: Vec<usize> = Vec::new();
        for (at, stream) in routes.iter().enumerate() {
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
                            let side_stream: Arc<str> = side_stream.into();
                            late_event.event_type = Arc::clone(&side_stream);
                            let output = Output::without_to(side_stream, late_event);
                            self.collected_outputs.push(output);
                        }
                        None => self.events_cut += 1,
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
            late.push(at);
        }
        // A pattern takes such an event at none of the steps that read it
        // through a stream that drops it (`evaluator::through`), and reads
        // nothing of one that each of its steps of the type reads so. That
        // stream counted it.
        if !late.is_empty() {
            let dropping = late.iter().filter_map(|&at| self.streams.get(&routes[at]));
            let dropping: FxHashSet<usize> = dropping.map(|stream| stream.declared).collect();
            let drops = |way: &Way| {
                let first = self.through.first(way.through);
                first.is_some_and(|first| dropping.contains(&first))
            };
            for (at, name) in routes.iter().enumerate() {
                let ways = self.streams.get(name).map_or(&[][..], |s| &s.ways);
                let mut ways = ways.iter().filter(|way| *way.source == *event.event_type);
                if ways.next().is_some_and(drops) && ways.all(drops) {
                    late.push(at);
                }
            }
            late.sort_unstable();
            late.dedup();
        }
        if late.is_empty() {
            Lateness::Read(None)
        } else if late.len() == routes.len() {
            Lateness::Dropped
        } else {
            Lateness::Read(Some(late.into_boxed_slice()))
        }
    }

    /// The clock a stream's `.allowed_lateness()` is measured from, whether
    /// it holds a window or not: the slowest clock of the types feeding it,
    /// each held back by what the streams in between may still give, and by
    /// the patterns above it that time completes ([`Self::slowest_clock`]
    /// over what reaches it, `upstream`), less its
    /// `.watermark(out_of_order: ...)`. Its windows close on it, but where
    /// they wait for its own pattern ([`behind_its_pattern`]). A type not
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

    /// Whether the runs of a pattern wait for a step, or it is not known yet
    /// ([`Self::work_out_step_inputs`]).
    #[inline]
    fn may_wait_for_steps(&self) -> bool {
        self.step_inputs
            .as_ref()
            .is_none_or(|steps| !steps.by_stream.is_empty())
    }

    /// Tell each pattern which of the types that it reads can come behind
    /// their own events ([`StepClock::can_lag`]): what an absence forbids of
    /// those waits for their clock too
    /// ([`crate::sase::SaseEngine::follow_types_that_lag`]).
    pub(super) fn follow_types_that_lag(&mut self) {
        let mut graph = self.graph();
        let mut lagging = Vec::new();
        for (name, stream) in &self.streams {
            if stream.sase_engine.is_none() {
                continue;
            }
            let mut types = graph.inputs.get(name.as_str()).cloned().unwrap_or_default();
            types.retain(|ty| graph.step_clock(name, ty).can_lag());
            if !types.is_empty() {
                let types: Vec<String> = types.into_iter().map(str::to_string).collect();
                lagging.push((name.clone(), types));
            }
        }
        for (name, types) in lagging {
            let sase = self.streams.get_mut(&name);
            if let Some(sase) = sase.and_then(|stream| stream.sase_engine.as_mut()) {
                sase.follow_types_that_lag(&self.held_ahead, &|ty| {
                    types.iter().any(|lagging| lagging == ty)
                });
            }
        }
    }

    /// What the runs of each pattern wait for at a step ([`StepInputs`]).
    /// Worked out once per set of streams, and again when a type that
    /// streams make first comes from outside ([`Self::start_clock`]).
    fn work_out_step_inputs(&mut self) {
        let mut graph = self.graph();
        let mut inputs = StepInputs::default();
        for (name, stream) in &self.streams {
            let Some(sase) = &stream.sase_engine else {
                continue;
            };
            let asked = sase.asked_types().iter();
            let of: Box<[_]> = asked.map(|ty| graph.step_clock(name, ty)).collect();
            inputs.own.extend(graph.undated_input(name));
            let waits = graph.pattern_input(name).unwrap_or_default();
            let steps = &of[..sase.step_types().len()];
            let steps = steps.iter().flat_map(StepClock::held_back);
            let held = steps.chain(waits.iter().map(|(_, behind)| *behind)).min();
            let held = held.and_then(|held| held.to_std().ok());
            if let Some(held) = held.filter(|held| !held.is_zero()) {
                inputs.held_back.insert(name.clone(), held);
            }
            if !of.is_empty() {
                inputs.by_stream.insert(name.clone(), of);
            }
        }
        let unclocked: Vec<String> = graph.unclocked.iter().map(|t| t.to_string()).collect();
        self.made_unclocked.extend(unclocked);
        self.step_inputs = Some(inputs);
    }

    /// The streams and what each reads, as loaded, with the clocks read so
    /// far, for [`Self::window_close_order`], [`Self::lateness_sources`] and
    /// [`Self::work_out_step_inputs`] to work out what reaches each stream.
    fn graph(&self) -> Graph<'_> {
        Graph {
            inputs: stream_inputs(self.router.all_routes()),
            makers: makers(&self.streams),
            streams: &self.streams,
            through: &self.through,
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
        self.turns_close_order = None;
        self.lateness_sources = None;
        self.step_inputs = None;
        self.batch_gate_shape = None;
        self.made_unclocked.clear();
    }

    /// The types the program's streams read, in the order each was first given
    /// a stream: those that its streams and timers make too. For a host.
    #[doc(hidden)]
    pub fn types_read(&self) -> &[String] {
        self.router.types()
    }

    /// The types the program reads and does not make, in the same order:
    /// neither its streams, nor an `.emit as` of one, nor its timers. For a
    /// host.
    #[doc(hidden)]
    pub fn types_from_outside(&self) -> Vec<String> {
        let made: FxHashSet<&str> = (self.streams.iter())
            .flat_map(|(name, stream)| {
                let carried = stream.carries.iter().map(|ty| &**ty);
                carried.chain([name.as_str()])
            })
            .collect();
        let is_a_timer = |ty: &str| {
            let of = ty
                .strip_prefix("Timer_")
                .and_then(|of| self.streams.get(of));
            of.is_some_and(|stream| matches!(stream.source, RuntimeSource::Timer(_)))
        };
        (self.router.types().iter())
            .filter(|ty| !made.contains(ty.as_str()) && !is_a_timer(ty))
            .cloned()
            .collect()
    }

    /// Whether a stream reads events of this type. For a host.
    #[doc(hidden)]
    pub fn reads_type(&self, event_type: &str) -> bool {
        self.router.get_routes(event_type).is_some()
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
    /// is enabled, for hosts and tests that observe event-time progress.
    pub fn effective_watermark(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        self.watermark_tracker
            .as_ref()
            .and_then(|t| t.effective_watermark())
    }

    /// Process a batch of events. What it emits is collected
    /// ([`Self::take_collected_outputs`]): the engine sends nothing to what a
    /// `.to()` names, its host does ([`Self::sink_bindings`]).
    ///
    /// A batch gives what its events give one at a time. Each event runs in
    /// turn. Its lateness is judged on the clocks as they are, and the clock
    /// of its type moves. Then a pass closes what the clocks have passed, in
    /// time order: all of it ended before the event, which is in none of it.
    /// Then the streams that read the event run, and the streams below. Then
    /// what the event itself made due closes, if it made any
    /// (`GateShape`): a wait it started behind the clocks. What they emitted
    /// goes out in that order, and the next event runs. A pass that can
    /// close nothing is left out (`CloseGate`).
    ///
    /// The streams that have something to wait for, and those joined to them,
    /// take turns instead (`Turns`): the event goes to the inboxes of those
    /// that read it, and those below its type have their turn. What they give
    /// goes out among what the others gave (`Rank`).
    pub fn process_batch_sync(
        &mut self,
        events: Vec<Event>,
    ) -> Result<(), super::error::EngineError> {
        let _running = self.enter();
        let _outside = super::budget::begin_input(None);
        self.process(events, None)
    }

    /// [`Self::process_batch_sync`], for events that came at the time `given`,
    /// when their host says it.
    fn process(
        &mut self,
        events: Vec<Event>,
        given: Option<DateTime<Utc>>,
    ) -> Result<(), super::error::EngineError> {
        if events.is_empty() {
            return Ok(());
        }
        let batch_size = events.len();
        self.events_processed += batch_size as u64;
        self.with_inputs(batch_size, |engine, inputs| {
            engine.run_batch(events, given, inputs)
        })
    }

    /// `call`, a call of `events` input events, each with a budget of its own
    /// in the list `call` is given. What waits to be read keeps there, from
    /// one call to the next, what its input event has left.
    fn with_inputs(
        &mut self,
        events: usize,
        call: impl FnOnce(&mut Self, &mut Inputs) -> Result<(), super::error::EngineError>,
    ) -> Result<(), super::error::EngineError> {
        let mut inputs = match &mut self.turns {
            Some(turns) => turns.take_inputs(self.event_budget),
            None => Inputs::new(self.event_budget, events),
        };
        let done = call(self, &mut inputs);
        if done.is_err() {
            self.moved.clear();
        }
        if let Some(turns) = &mut self.turns {
            turns.keep_inputs(inputs);
            if done.is_err() {
                turns.stop_short();
            }
        }
        done
    }

    /// The events of [`Self::process`], one after another.
    #[allow(clippy::inline_always)] // a call of one event costs it no other
    #[inline(always)]
    fn run_batch(
        &mut self,
        events: Vec<Event>,
        given: Option<DateTime<Utc>>,
        inputs: &mut Inputs,
    ) -> Result<(), super::error::EngineError> {
        let batch_size = events.len();
        // What the streams make of an input event, in FIFO order (critical
        // for sequence patterns!). The input event runs at once, so the list
        // takes no room until a stream reads what another makes.
        let mut pending: VecDeque<Queued> = VecDeque::new();
        // What an input event and the closes around it emitted, each with
        // its input event.
        let mut emitted: Vec<Emitted> = Vec::new();
        let mut gate = self.batch_gate(batch_size);
        // Whether anything can follow an event, worked out once: a type
        // first read in the batch only lets go the waits it held.
        let follows = self.gate_shape().follows() || self.idle_grace.is_some();
        let last = batch_size - 1;

        for (i, mut event) in events.into_iter().enumerate() {
            // What its type declares `float` is a float, for every stream
            // that reads the event and all that holds it.
            self.floats.hold_event(&mut event);
            // Placed first: an event with no usable time moves no type's
            // clock (see `place`).
            let arrival = self.arrival(given);
            let readable = self.note_time(&mut event, arrival);
            let event = Arc::new(event);
            let at = event.timestamp;
            // A pass left out goes before an event behind the clocks, which
            // the clocks it moves judge, and before an event that starts the
            // clock of a type feeding a stream's (see `CloseGate`).
            if gate
                .as_mut()
                .is_some_and(|gate| gate.owed_before(at, &event.event_type, readable))
            {
                self.close_passed(inputs, &mut emitted, gate.as_mut())?;
            }
            // A late event is dropped, or goes to a side output, and the
            // clock of its type moves (see `judge_then_move_clock`).
            let input = inputs.add();
            let clock = (readable, arrival);
            let lateness = self.judge_then_move_clock(&event, clock, inputs, input);
            let clocked = readable && !matches!(lateness, Lateness::Unread);
            let late = if clocked {
                self.late_by(&event)
            } else {
                std::time::Duration::ZERO
            };
            // Then every window and wait the clocks have passed closes, in
            // time order, whichever stream or partition it belongs to:
            // before the last event of the batch, due or not.
            let due = gate
                .as_mut()
                .is_none_or(|gate| gate.due_before(at, clocked));
            if due || i == last {
                if clocked && self.may_wait_for_steps() {
                    self.note_moved(&event);
                }
                self.close_passed(inputs, &mut emitted, gate.as_mut())?;
            }
            // Then the event runs: in the streams that read it at once, then
            // in turns.
            let turns = self.turns.as_deref();
            let readers = turns.and_then(|turns| turns.readers(&event.event_type));
            let mut read = false;
            if let Lateness::Read(late_for) = &lateness {
                read = readers.as_ref().is_none_or(|readers| !readers.alone);
                if read {
                    let _input = inputs.lend(input);
                    let cause = Cause {
                        input,
                        due: at,
                        from: (0, turns.map_or(0, Turns::next_number)),
                        late,
                    };
                    self.dispatch_sync_event(
                        &event,
                        Passed::default(),
                        late_for.as_deref(),
                        &cause,
                        &mut pending,
                        &mut emitted,
                    )?;
                    self.run_sync_chain(&mut pending, &cause, &mut emitted)?;
                    if let Some(gate) = &mut gate {
                        gate.opened(at);
                    }
                }
            }
            if let Some(readers) = readers {
                if clocked {
                    self.note_moved(&event);
                }
                self.event_in_turns(&event, &lateness, late, &readers, input, inputs)?;
            }
            // The last output that gives the event gives it whole.
            drop(event);
            // What the host's clock moves comes after all the event gave.
            if self.idle_grace.is_some() {
                self.send_emitted(&mut emitted, inputs);
            }
            // And what the event made due itself closes.
            if follows {
                let fed = arrival.is_some_and(|arrival| !arrival.given);
                self.after_event((at, read, fed), inputs, &mut emitted, gate.as_mut())?;
            }
            debug_assert!(self.nothing_due(), "a pass left something due");
            if !emitted.is_empty() || self.turns.is_some() {
                self.send_emitted(&mut emitted, inputs);
            }
        }

        Ok(())
    }

    /// How far the clock of the type of `event`, an input event, was past its
    /// time as it was read ([`crate::sase::StepClocks::late_by`]), once
    /// [`Self::judge_then_move_clock`] has moved that clock. An event in time
    /// order costs no more than these comparisons.
    #[inline]
    fn late_by(&mut self, event: &SharedEvent) -> std::time::Duration {
        let first = self.clock_was == DateTime::<Utc>::MIN_UTC;
        let silence = !self.first_behind.is_empty() || (first && self.unread_clock.is_some());
        if self.clock_was <= event.timestamp && !silence {
            return std::time::Duration::ZERO;
        }
        self.behind_by(event)
    }

    /// [`Self::late_by`] for an event behind its type, or one that a silence
    /// may have left behind. An event no stream reads is behind nothing, nor is
    /// one with no usable time; and a `timer()` fire is not read from a source.
    /// A type read for the first time had the clock that an idle grace gives
    /// those not read yet, if any, and what follows of it is late by that one
    /// too, until its own has passed it (`Engine::first_behind`).
    #[inline(never)]
    fn behind_by(&mut self, event: &SharedEvent) -> std::time::Duration {
        if self.is_timer_event(&event.event_type) {
            return std::time::Duration::ZERO;
        }
        let mut was = self.clock_was;
        if was == DateTime::<Utc>::MIN_UTC {
            if let Some(unread) = self.unread_clock.filter(|at| *at > event.timestamp) {
                self.first_behind
                    .insert(event.event_type.to_string(), unread);
                was = unread;
            }
        } else if let Some(unread) = self.first_behind.get(&*event.event_type) {
            if *unread > was {
                was = *unread;
            } else {
                self.first_behind.remove(&*event.event_type);
            }
        }
        (was - event.timestamp).to_std().unwrap_or_default()
    }

    /// The clock of the type of `event`, an input event, moved from where it
    /// was, for what follows it ([`Moved`]).
    fn note_moved(&mut self, event: &SharedEvent) {
        let moved = (Arc::clone(&event.event_type), self.clock_was);
        self.moved.types.push(moved);
    }

    /// Run `pending`, what the streams made of `cause`, an input event or a
    /// close, through the streams that read them, and what these make in
    /// turn, in FIFO order (critical for sequence patterns!), until none is
    /// left. All of it runs under the meter in force.
    fn run_sync_chain(
        &mut self,
        pending: &mut VecDeque<Queued>,
        cause: &Cause,
        emitted: &mut Vec<Emitted>,
    ) -> Result<(), super::error::EngineError> {
        let max_chain_depth = self.max_chain_depth();
        while let Some((event, passed)) = pending.pop_front() {
            if passed.streams >= max_chain_depth {
                warn!(
                    "an event of type {} went round a circle of streams the load could not see; \
                     stopped after {max_chain_depth} streams",
                    event.event_type
                );
                self.events_cut = self.events_cut.saturating_add(1);
                continue;
            }
            self.dispatch_sync_event(&event, passed, None, cause, pending, emitted)?;
        }
        Ok(())
    }

    /// What follows an input event stamped `at`, `read` at once by a stream or
    /// not, where something can ([`gate::GateShape::follows`]). With an idle
    /// grace, and events whose arrival is when they are `fed`, a type gone quiet
    /// moves on with the host's clock then: before the event, what moved so
    /// would make late an event that was only fed late. (An arrival that the
    /// host gives says how late it came: the quiet types move on before it,
    /// [`Self::process_batch_sync_at`].) The streams that take turns all have
    /// one then. What the event made due itself closes ([`Self::made_due`]),
    /// and the clock of each session window per key moves.
    fn after_event(
        &mut self,
        (at, read, fed): (DateTime<Utc>, bool, bool),
        inputs: &mut Inputs,
        emitted: &mut Vec<Emitted>,
        gate: Option<&mut CloseGate>,
    ) -> Result<(), super::error::EngineError> {
        let made = read && self.made_due(at, gate.as_deref());
        let quiet = fed && {
            let now = self.host_now();
            self.advance_quiet_sources(now)
        };
        if quiet {
            self.take_turns(None, inputs)?;
        }
        let due = made || quiet;
        // The pass before the event was left out, and none follows.
        let owed = !due && gate.as_ref().is_some_and(|gate| gate.owed);
        if due {
            self.close_passed(inputs, emitted, gate)?;
        } else {
            // No pass follows what the host's clock moved.
            self.moved.clear();
        }
        if self.gate_shape().sessions {
            self.move_session_clocks(owed);
        }
        Ok(())
    }

    /// A pass: what the clocks have passed closes, collected into
    /// `emitted`. Then what `gate` waits for. The clocks it follows (`moved`)
    /// are forgotten.
    fn close_passed(
        &mut self,
        inputs: &mut Inputs,
        emitted: &mut Vec<Emitted>,
        gate: Option<&mut CloseGate>,
    ) -> Result<(), super::error::EngineError> {
        let closes = self.pass_closes;
        let closed = self.close_windows_into(inputs, emitted);
        self.moved.clear();
        closed?;
        if let Some(gate) = gate {
            self.note_pass(gate, self.pass_closes != closes);
        }
        Ok(())
    }

    /// Collect what was emitted, with what the turns gave in its place among
    /// it ([`Turns::put_among`]).
    fn send_emitted(&mut self, emitted: &mut Vec<Emitted>, inputs: &mut Inputs) {
        if let Some(turns) = &mut self.turns {
            turns.put_among(emitted);
        }
        if !emitted.is_empty() {
            let emitted = emitted.drain(..);
            self.send(emitted.map(|(event, input, _)| (event, input)), inputs);
        }
    }

    /// Collect `given`, each event moved out under its input event's meter: a
    /// copy the output takes comes off that input event's bytes. Past them
    /// the event is not collected, and counts in `calls_cut`.
    fn send(&mut self, given: impl Iterator<Item = (Outgoing, InputId)>, inputs: &mut Inputs) {
        for (event, input) in given {
            let _input = inputs.lend(input);
            match event.into_output() {
                Some(output) => self.collected_outputs.push(output),
                None => self.events_cut += 1,
            }
        }
    }

    /// Move the clock of an input event's type to its timestamp when later,
    /// or start it there, whether a stream reads the event or every stream
    /// of its type drops it ([`Self::judge_then_move_clock`]). With an idle
    /// grace set, the type's silence counts from its `arrival`. A type that no
    /// stream reads has neither (`false`): what is kept is bounded by the
    /// program, not by its input. The clock as it stood is left in `clock_was`,
    /// for the pass that follows.
    fn observe_source_clock(&mut self, event: &SharedEvent, arrival: Option<Arrival>) -> bool {
        let has_clock = match self.source_clocks.get_mut(&*event.event_type) {
            Some(clock) => {
                self.clock_was = *clock;
                if event.timestamp > *clock {
                    *clock = event.timestamp;
                }
                true
            }
            None => {
                self.clock_was = DateTime::<Utc>::MIN_UTC;
                let read = self.router.get_routes(&event.event_type).is_some();
                if read {
                    self.start_clock(&event.event_type, event.timestamp);
                }
                read
            }
        };
        if let (Some(arrival), true) = (arrival, self.idle_grace.is_some()) {
            self.hear(event, arrival, has_clock);
        }
        has_clock
    }

    /// Start the clock of `event_type` at `at`: at its first input event
    /// with a usable time, even one that every stream of its type drops for
    /// coming too late ([`Self::judge_then_move_clock`]). Until then the
    /// clocks leave out a type that streams make ([`Graph::input_of`]): they
    /// are worked out again, with it. So is what an event can make due
    /// ([`gate::GateShape`]): a wait that no longer waits for a type not
    /// read yet holds no window back.
    ///
    /// The clock of a step can go back then, this once: that of a type
    /// streams make went by the types feeding them, and that of a type not
    /// read yet by its silence, past the idle grace. The runs it had passed
    /// end first ([`Self::end_runs_over`]).
    pub(super) fn start_clock(&mut self, event_type: &str, at: DateTime<Utc>) {
        if self.step_inputs.is_none() {
            self.work_out_step_inputs();
        }
        let made = self.made_unclocked.contains(event_type);
        if made || self.unread_clock.is_some() {
            self.end_runs_over();
        }
        self.source_clocks.insert(event_type.to_string(), at);
        self.batch_gate_shape = None;
        if made {
            self.forget_what_clocks_wait_for();
        }
    }

    /// End, in every pattern, the runs that no event they wait for can
    /// complete any more, by the clocks as they stand
    /// ([`crate::sase::SaseEngine::end_runs_over`]).
    fn end_runs_over(&mut self) {
        self.each_pattern(SaseEngine::end_runs_over);
        if let Some(turns) = &mut self.turns {
            turns.let_clocks_go_back();
        }
    }

    /// Have each pattern let go of what it has read ahead of the sources whose
    /// clocks have come to it, as they stand once time alone has moved one.
    pub(super) fn let_go_of_the_passed(&mut self) {
        if self.step_inputs.is_none() {
            self.work_out_step_inputs();
        }
        self.each_pattern(SaseEngine::let_go_of_the_passed);
    }

    /// Call `follow` for each pattern, with the clocks of the types that it asks
    /// for, as they stand between two calls.
    fn each_pattern(&mut self, follow: impl Fn(&mut SaseEngine, &StepClocks<'_>)) {
        let seen_by = self
            .turns
            .as_deref()
            .map_or_else(FxHashMap::default, Turns::seen);
        for (name, stream) in &mut self.streams {
            if let Some(sase) = &mut stream.sase_engine {
                let seen = seen_by.get(name.as_str()).copied();
                let times = StepTimes {
                    upto: seen.map_or(DateTime::<Utc>::MAX_UTC, turns::Seen::through),
                    seen,
                    ..step_times!(self)
                };
                let clock_of = |step| times.of(name, step);
                follow(sase, &StepClocks::new(&clock_of));
            }
        }
    }

    /// The clock of each type that the pattern of a stream asks for, by the name
    /// of the stream and the place of the type
    /// ([`crate::sase::SaseEngine::asked_types`]), as they stand between two
    /// calls.
    pub(super) fn step_clocks(&self) -> impl Fn(&str, usize) -> Option<DateTime<Utc>> + '_ {
        let turns = self.turns.as_deref();
        let seen_by = turns.map_or_else(FxHashMap::default, Turns::seen);
        move |name, step| {
            let seen = seen_by.get(name).copied();
            let times = StepTimes {
                upto: seen.map_or(DateTime::<Utc>::MAX_UTC, turns::Seen::through),
                seen,
                ..step_times!(self)
            };
            times.of(name, step)
        }
    }

    /// Every stream, upstream first: a stream comes after those that give
    /// what it reads, the types their results carry
    /// ([`StreamDefinition::carries`]), then in the order the program
    /// declares them, as an input event runs those that read it: each time,
    /// the first declared of those with every stream above them placed.
    fn upstream_first(&self) -> Vec<&str> {
        fn place(stream: &StreamDefinition) -> (usize, &str) {
            (stream.declared, &stream.name)
        }
        // How many of the types each stream reads come from a stream not
        // placed yet, each counted once per stream it comes from.
        let mut awaits: FxHashMap<&str, usize> = FxHashMap::default();
        for reader in self.streams.values().flat_map(|s| self.readers_of(s)) {
            *awaits.entry(&reader.name).or_default() += 1;
        }
        let mut left: BTreeSet<_> = self.streams.values().map(place).collect();
        let mut ready = left.clone();
        ready.retain(|(_, name)| !awaits.contains_key(name));
        let mut order = Vec::with_capacity(left.len());
        // On a circle, which the load refuses (E042), the first one left.
        while let Some(next) = ready.pop_first().or_else(|| left.first().copied()) {
            if !left.remove(&next) {
                continue;
            }
            order.push(next.1);
            for reader in self.readers_of(&self.streams[next.1]) {
                if let Some(awaits) = awaits.get_mut(reader.name.as_str()) {
                    *awaits -= 1;
                    if *awaits == 0 {
                        ready.insert(place(reader));
                    }
                }
            }
        }
        order
    }

    /// The streams that read what `stream` gives, each once per type of it
    /// that it reads.
    fn readers_of<'a>(
        &'a self,
        stream: &'a StreamDefinition,
    ) -> impl Iterator<Item = &'a StreamDefinition> {
        let types = stream.carries.iter();
        types
            .filter_map(|ty| self.router.get_routes(ty))
            .flat_map(|names| names.iter())
            .filter_map(|name| self.streams.get(name))
    }

    /// The streams that a pass closes, those that close on the clock
    /// ([`closes_on_time`]) but for the streams that take turns, upstream first
    /// ([`Self::upstream_first`]), so that at one instant a pass closes a
    /// stream before the streams below it (`pass`), each with what its clock
    /// waits for and the streams above and below it (see [`WindowCloser`]).
    /// Worked out once per set of streams, and again when a type that streams
    /// make first comes from outside ([`Self::start_clock`]).
    pub(super) fn window_close_order(&mut self) -> Arc<[WindowCloser]> {
        if let Some(order) = &self.window_close_order {
            return Arc::clone(order);
        }
        let mut closers = self.closers(false);
        // Each type feeding a stream, once: a pass reads its clock there.
        let pass_sources = &mut self.pass_sources;
        pass_sources.clear();
        for closer in &mut closers {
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
        let place: FxHashMap<&str, usize> = closers
            .iter()
            .enumerate()
            .map(|(idx, closer)| (closer.stream.as_str(), idx))
            .collect();
        let reached: Vec<Reached> = closers
            .iter()
            .map(|closer| self.closers_reached(&closer.stream, &place))
            .collect();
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
        for ((closer, reached), above) in closers.iter_mut().zip(reached).zip(above) {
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
        self.window_close_order = Some(Arc::clone(&order));
        order
    }

    /// [`Self::window_close_order`] of the streams that take turns: each
    /// closes at its turn what its clock has passed, and what is above it is
    /// in [`turns`].
    pub(super) fn turns_close_order(&mut self) -> Arc<[WindowCloser]> {
        if let Some(order) = &self.turns_close_order {
            return Arc::clone(order);
        }
        if self.turns.is_none() {
            return Arc::default();
        }
        let order: Arc<[WindowCloser]> = self.closers(true).into();
        self.turns_close_order = Some(Arc::clone(&order));
        order
    }

    /// The streams that close on the clock ([`closes_on_time`]), of those that
    /// take turns or of the others, upstream first, each with what its clock
    /// waits for.
    fn closers(&mut self, in_turns: bool) -> Vec<WindowCloser> {
        let mut graph = self.graph();
        let streams = self.upstream_first().into_iter().enumerate();
        let closers = streams
            .filter_map(|(place, name)| {
                let stream = self.streams.get(name)?;
                (stream.in_turns == in_turns && closes_on_time(stream))
                    .then_some((place, name, stream))
            })
            .map(|(place, name, stream)| {
                let upstream = graph.input_of(name);
                let out_of_order = self.window_out_of_order.get(name).copied();
                let windows_lag = least_behind(&upstream.types)
                    .checked_add(&out_of_order.unwrap_or_default())
                    .unwrap_or(Duration::MAX);
                let pattern = graph.pattern_input(name);
                let pattern_lag = pattern.as_deref().map(least_behind);
                let unmatched = graph.join_clocks(name);
                let lag = pattern_lag.map_or(windows_lag, |lag| lag.min(windows_lag));
                let sources = match unmatched {
                    Some(_) => Box::default(),
                    None => upstream.types.into_boxed_slice(),
                };
                WindowCloser {
                    stream: name.to_string(),
                    place,
                    lag: unmatched.as_ref().map_or(lag, |clocks| clocks.behind()),
                    sources,
                    clocks: Box::default(),
                    held_by: upstream.held_by.into_boxed_slice(),
                    absences: Self::completes_on_time(stream),
                    pattern_clock: pattern.map(|types| PatternClock {
                        types: types.into_boxed_slice(),
                    }),
                    windows: unmatched.is_none() && gate::first_time_window(stream).is_some(),
                    unmatched,
                    keyed_sessions: gate::keyed_sessions(stream),
                    out_of_order,
                    below: Box::default(),
                    above: Box::default(),
                    due_below_after: None,
                    goes_on: Self::window_span(stream),
                }
            })
            .collect();
        let unclocked: Vec<String> = graph.unclocked.iter().map(|t| t.to_string()).collect();
        self.made_unclocked.extend(unclocked);
        closers
    }

    /// The streams below `name` that close on the clock ([`closes_on_time`]), by
    /// their place in close order (`place`): its readers
    /// ([`Self::readers_of`]), and so on through any chain of streams. Each
    /// comes with how far before the last instant of a close of `name` what
    /// that close gives can reach it ([`WindowCloser::above`]), the most of
    /// its ways there.
    fn closers_reached(&self, name: &str, place: &FxHashMap<&str, usize>) -> Reached {
        // How far back what reaches each stream can be. A way that reaches a
        // stream again only matters further back, and a stream reached
        // further back more times than there are streams ends in `None`: a
        // cycle, which the load does not let a program make, does that, and
        // so can the ways down a ladder of merges, which double at each step.
        // Below a count window of more than one event whose events go on,
        // the load lets no stream close on the clock (E017).
        let mut reach: FxHashMap<&str, Option<Duration>> = FxHashMap::default();
        let mut visits: FxHashMap<&str, usize> = FxHashMap::default();
        let gives = |stream: &StreamDefinition, behind: Option<Duration>| {
            let behind = behind?;
            let span = Self::window_span(stream).unwrap_or_else(Duration::zero);
            Some(behind.checked_add(&span).unwrap_or(Duration::MAX))
        };
        let mut stack: Vec<(&StreamDefinition, Option<Duration>)> = Vec::new();
        let first = self.streams.get(name);
        stack.extend(first.map(|stream| (stream, gives(stream, Some(Duration::zero())))));
        while let Some((above, behind)) = stack.pop() {
            for reader in self.readers_of(above) {
                let further = match reach.get(&*reader.name) {
                    None => true,
                    Some(None) => false,
                    Some(Some(was)) => behind.is_none_or(|behind| behind > *was),
                };
                if !further || reader.name == name {
                    continue;
                }
                let visit = visits.entry(&reader.name).or_default();
                *visit += 1;
                let behind = behind.filter(|_| *visit <= self.streams.len());
                reach.insert(&reader.name, behind);
                stack.push((reader, gives(reader, behind)));
            }
        }
        let mut below: Reached = reach
            .into_iter()
            .filter_map(|(stream, behind)| Some((*place.get(stream)?, behind)))
            .collect();
        below.sort_unstable_by_key(|&(idx, _)| idx);
        below
    }

    /// The input event types the clock of `stream` waits for, when it closes
    /// on the clock (see [`WindowCloser`]).
    #[cfg(test)]
    pub(super) fn close_sources(&mut self, stream: &str) -> Option<Vec<String>> {
        let (one, other) = (self.window_close_order(), self.turns_close_order());
        let mut closers = one.iter().chain(&*other);
        closers
            .find(|closer| closer.stream == stream)
            .map(|closer| {
                let joined = closer.unmatched.iter().flat_map(|clocks| &clocks.sources);
                let types = closer.sources.iter();
                let types = types.chain(joined.flat_map(|source| &*source.types));
                types.map(|(ty, _)| ty.clone()).collect()
            })
    }

    /// Whether time completes some of a stream's matches: an absence, or a
    /// closure that ends its pattern under `.longest()` or `.subsets()`; or
    /// what an outer join gives alone. The validator gives the same answer on
    /// the syntax tree (E017, `session_reads_agreement_tests`).
    pub(super) fn completes_on_time(stream: &StreamDefinition) -> bool {
        outer_join(stream).is_some()
            || stream.sase_engine.as_ref().is_some_and(|sase| {
                sase.time_semantics() == crate::sase::TimeSemantics::EventTime
                    && sase.completes_on_time()
            })
    }

    /// How far before its stream's clock a stream may still date what it
    /// gives, past its `.watermark()`: the span of its time window when the
    /// window's events go on without an `.aggregate()`, and nothing
    /// otherwise.
    ///
    /// - A tumbling or sliding window whose events go on without an
    ///   `.aggregate()` gives each event at its own time, up to the window's
    ///   size before the clock that closes it ([`WindowType::span`]).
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
    ///   window it gives, those of a sequence aside
    ///   ([`pipeline::SkipFlags::for_post_window`]), so every event it
    ///   passes on comes out of the `.aggregate()` or after it, at the
    ///   time the `.aggregate()` gave.
    /// - A join's `.window()` is how far apart the events of a match can
    ///   be, and it dates each result at the latest of its events, which
    ///   its sources' clocks have reached: a time window below the join
    ///   waits for those clocks and no longer, but for what an outer join is
    ///   to give alone ([`Graph::out_of`]).
    ///
    /// A pass takes the closes of all the streams in time order, upstream
    /// first at one instant, and a close that what a stream above gave
    /// makes due right after the close that made it due (`pass`): what a
    /// close gives reaches the streams below before their next close, and a
    /// stream below closes no further than what the streams above still
    /// have due can reach it, this span before the last instant of each
    /// ([`WindowCloser::above`]).
    fn window_span(stream: &StreamDefinition) -> Option<Duration> {
        if stream.join_buffer.is_some() {
            return None;
        }
        let (idx, window) = gate::first_time_window(stream)?;
        let aggregated = stream.operations[idx + 1..].iter().any(|op| {
            matches!(
                op,
                RuntimeOp::Aggregate(_) | RuntimeOp::PartitionedAggregate(_)
            )
        });
        window.span().filter(|_| !aggregated)
    }

    /// What the clocks have passed, with no input event: a turn for every
    /// stream that takes turns, a pass for the others
    /// ([`Self::close_passed`]), and what they gave collected.
    pub(super) fn close_windows_sync(&mut self) -> Result<(), super::error::EngineError> {
        self.with_inputs(0, |engine, inputs| {
            let mut emitted = Vec::new();
            engine.take_turns(None, inputs)?;
            engine.close_passed(inputs, &mut emitted, None)?;
            if engine.gate_shape().sessions {
                engine.move_session_clocks(false);
            }
            engine.send_emitted(&mut emitted, inputs);
            Ok(())
        })
    }

    /// The closes of a pass, what they emit collected into `emitted_batch` so
    /// it goes out in order with what the input events emit. Each close is an
    /// input event of `inputs`, whose meter holds until what it emitted is
    /// sent.
    fn close_windows_into(
        &mut self,
        inputs: &mut Inputs,
        emitted_batch: &mut Vec<Emitted>,
    ) -> Result<(), super::error::EngineError> {
        if self.late_waits {
            self.end_lateness();
        }
        // Nothing closes on the clock.
        if (self.window_close_order.as_ref()).is_some_and(|order| order.is_empty()) {
            return Ok(());
        }
        let order = self.window_close_order();
        let below = &mut Below::AtOnce(emitted_batch);
        if let [closer] = &order[..] {
            if let Some(times) = self.close_times::<false>(closer) {
                self.close_stream(closer, times, inputs, below)?;
            }
            return Ok(());
        }
        self.read_pass_clocks();
        self.close_several_into(&order, inputs, below)
    }

    /// The waits that events behind their type left over later than their
    /// deadline says, and that the clocks have passed: they are due from now
    /// on ([`crate::sase::SaseEngine::end_lateness`]). It goes before the
    /// closes are put in order, each wait at its deadline. `late_waits` says
    /// whether some are left, in the streams that take turns too, each of which
    /// asks it as its turn comes.
    #[cold]
    fn end_lateness(&mut self) {
        let orders = [self.window_close_order(), self.turns_close_order()];
        self.late_waits = false;
        for closer in orders.iter().flat_map(|order| order.iter()) {
            self.late_waits |= self.end_lateness_in(closer, false);
        }
    }

    /// [`Self::end_lateness`] in the stream of `closer`, whichever it is by
    /// at the `end` of the input. Whether some are left there.
    fn end_lateness_in(&mut self, closer: &WindowCloser, end: bool) -> bool {
        let Some(clock) = &closer.pattern_clock else {
            return false;
        };
        let clock = if end {
            Some(DateTime::<Utc>::MAX_UTC)
        } else {
            clock.slowest(&self.source_clocks, self.unread_clock)
        };
        let stream = self.streams.get_mut(&closer.stream);
        let Some(sase) = stream.and_then(|stream| stream.sase_engine.as_mut()) else {
            return false;
        };
        if let Some(clock) = clock {
            sase.end_lateness(clock);
        }
        sase.has_late_waits()
    }

    /// Read the clock of each type feeding the streams of a pass of several
    /// streams as it starts (`pass_clocks`): no clock moves in a pass, and
    /// its streams read them there ([`Self::close_times`]).
    fn read_pass_clocks(&mut self) {
        for (clock, source) in self.pass_clocks.iter_mut().zip(&*self.pass_sources) {
            *clock = self.source_clocks.get(source.as_str()).copied();
        }
    }

    /// [`Self::close_windows_into`] when it has several streams to close.
    fn close_several_into(
        &mut self,
        order: &[WindowCloser],
        inputs: &mut Inputs,
        below: &mut Below<'_>,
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
                None => self.close_times::<true>(closer),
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
                    self.close_collected(closer, wm, collected, inputs, below)?;
                    continue;
                }
                Settle::Due(due) => due,
            };
            if waiting.is_some() {
                return self.close_in_order(order, inputs, below);
            }
            if closer.below.is_empty() {
                waiting = Some((idx, (wm, absences_at)));
                continue;
            }
            let limit = absences_at.map_or(wm, |at| at.max(wm));
            let through = self.alone_through(order, idx, due, limit, &mut ahead_of);
            if through < due {
                return self.close_in_order(order, inputs, below);
            }
            let times = (wm.min(through), absences_at.map(|at| at.min(through)));
            self.close_stream(closer, times, inputs, below)?;
            if through < limit {
                match self.settle(closer, (wm, absences_at)) {
                    Settle::Quiet => {}
                    Settle::Close(collected) => {
                        self.close_collected(closer, wm, collected, inputs, below)?;
                    }
                    Settle::Due(_) => return self.close_in_order(order, inputs, below),
                }
            }
        }
        if let Some((idx, times)) = waiting {
            self.close_stream(&order[idx], times, inputs, below)?;
        }
        Ok(())
    }

    /// The closes of a pass that need putting in order, in the order of the
    /// pass (see `pass`), then each stream in close order on the close times
    /// it has at its turn: what is due closes, which is nothing after the
    /// steps, and its windows and pattern take its close times as the clock
    /// they were last closed at.
    fn close_in_order(
        &mut self,
        order: &[WindowCloser],
        inputs: &mut Inputs,
        below: &mut Below<'_>,
    ) -> Result<(), super::error::EngineError> {
        let mut pass = self.pass_order(order);
        while let Some(step) = pass.next_step(order) {
            let closer = &order[step.idx];
            let times = (step.windows_at, step.absences_at);
            self.close_stream(closer, times, inputs, below)?;
            if !self.after_pass_step(order, &mut pass, step) {
                break;
            }
        }
        for closer in order {
            if let Some(times) = self.close_times::<true>(closer) {
                self.close_stream(closer, times, inputs, below)?;
            }
        }
        Ok(())
    }

    /// Close in the stream of `closer` what is due by `times`
    /// ([`Self::close_times`]): its absences, then its windows. What each
    /// gives runs through the rest of the stream, and goes to the streams
    /// `below`.
    fn close_stream(
        &mut self,
        closer: &WindowCloser,
        times: CloseTimes,
        inputs: &mut Inputs,
        below: &mut Below<'_>,
    ) -> Result<(), super::error::EngineError> {
        let collected = if closer.absences {
            let Some(stream) = self.streams.get_mut(&closer.stream) else {
                return Ok(());
            };
            Self::collect_absences(stream, times)
        } else {
            None
        };
        self.close_collected(closer, times.0, collected, inputs, below)
    }

    /// The rest of a close of the stream of `closer` ([`Self::close_stream`])
    /// once its pattern has completed what is due, `collected`
    /// ([`Self::collect_absences`]): the matches of each deadline, then its
    /// windows by `wm`, each an input event of `inputs`. What one gives runs
    /// through the streams below before the next.
    fn close_collected(
        &mut self,
        closer: &WindowCloser,
        wm: DateTime<Utc>,
        collected: Option<Completed>,
        inputs: &mut Inputs,
        below: &mut Below<'_>,
    ) -> Result<(), super::error::EngineError> {
        self.pass_closes += u64::from(collected.is_some());
        match collected {
            Some(Completed::Matches(sequence_idx, mut due)) => {
                while let Some(matches) = due.of_next_deadline() {
                    let input = inputs.add();
                    let _input = inputs.lend(input);
                    self.run_completed(closer, matches, sequence_idx, wm, input, below)?;
                }
            }
            Some(Completed::Alone(events)) => {
                return self.close_alone(closer, events, inputs, below);
            }
            None => {}
        }
        if !closer.windows {
            return Ok(());
        }
        // The windows close a few at a time, and what each gives is dated at
        // its last instant.
        let pass = below.on_the_clock();
        let mut closed = false;
        while let Some(stream) = self.streams.get_mut(&closer.stream) {
            let Some(window_idx) = Self::collect_clock_closes(stream, wm, pass, &mut self.closes)
            else {
                break;
            };
            closed = true;
            let mut closes = std::mem::take(&mut self.closes);
            let more = closes.len() == CLOSES_AT_ONCE;
            // `drain` keeps the list's room for the next close.
            #[allow(clippy::iter_with_drain)]
            for (ended, expired) in closes.drain(..) {
                let input = inputs.add_window(expired.len());
                let _input = inputs.lend(input);
                let start = (window_idx + 1, pipeline::SkipFlags::for_post_window());
                self.run_closed(closer, expired, start, Some(ended), input, below)?;
            }
            self.closes = closes;
            if !more {
                break;
            }
        }
        self.pass_closes += u64::from(closed);
        Ok(())
    }

    /// The close of each of `events`, which the outer join of `closer` gives
    /// alone, in time order: an input event of its own, as the window of one
    /// key is, and as one that its event brings its steps to. It pays for the
    /// result as for those of a pair ([`matches::hold_joined`]).
    #[inline(never)]
    fn close_alone(
        &mut self,
        closer: &WindowCloser,
        events: Vec<(usize, SharedEvent)>,
        inputs: &mut Inputs,
        below: &mut Below<'_>,
    ) -> Result<(), super::error::EngineError> {
        for (source, event) in events {
            let Some(stream) = self.streams.get_mut(&closer.stream) else {
                break;
            };
            let Some(join) = &stream.join_buffer else {
                break;
            };
            let alone = join.alone(source, &event);
            drop(event);
            let input = inputs.add_window(1);
            let _input = inputs.lend(input);
            let Some(mut alone) = matches::hold_joined(alone) else {
                stream.calls_cut += 1;
                continue;
            };
            alone.event_type = Arc::clone(&stream.name_arc);
            let alone = vec![pipeline::made(alone)];
            // The pipeline of a join starts with what the join gives.
            let start = (0, pipeline::SkipFlags::for_join());
            self.run_closed(closer, alone, start, None, input, below)?;
        }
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
        Some(self.held_back(slowest, held_by))
    }

    /// `clock`, no later than the earliest deadline of each pattern of
    /// `held_by`, held back as far as it says ([`WindowCloser::held_by`]).
    #[inline]
    fn held_back(&self, clock: DateTime<Utc>, held_by: &[(String, Duration)]) -> DateTime<Utc> {
        if held_by.is_empty() {
            return clock;
        }
        let held = held_by.iter().filter_map(|(pattern, behind)| {
            let deadline = earliest_deadline(self.streams.get(pattern)?)?;
            Some(before(deadline, *behind))
        });
        held.fold(clock, DateTime::min)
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
        Some(self.held_back(slowest?, &closer.held_by))
    }

    /// When the clocks close a stream: the event time its windows close at,
    /// and the time its absences complete at, if it holds any and any is due.
    /// `None` when none of the types feeding it has been read. In a pass of
    /// several streams (`PASS`), on the clocks the pass read as it started
    /// ([`Self::read_pass_clocks`]).
    #[inline]
    fn close_times<const PASS: bool>(&self, closer: &WindowCloser) -> Option<CloseTimes> {
        let given = match &closer.pattern_clock {
            Some(clock) => clock.slowest(&self.source_clocks, self.unread_clock),
            None => None,
        };
        if closer.pattern_clock.is_some() && !closer.windows {
            // Its pattern is all it closes.
            return given.map(|at| (at, given));
        }
        let slowest = if PASS {
            self.pass_slowest_clock(closer)
        } else {
            self.slowest_clock(&closer.sources, &closer.held_by)
        };
        let Some(slowest) = slowest else {
            let clocks = closer.unmatched.as_ref()?;
            return clocks.times(&self.source_clocks, self.unread_clock);
        };
        let wm = tolerated(closer, slowest);
        if closer.pattern_clock.is_none() {
            // A pattern that time completes no match of ends its runs on the
            // clock the windows close on.
            return Some((wm, closer.absences.then_some(wm)));
        }
        let stream = self.streams.get(&closer.stream)?;
        Some((behind_its_pattern(stream, given, wm), given))
    }

    /// Run `matches`, which the pattern of the stream of `closer`, its operator
    /// at `idx`, completed at one deadline, through the rest of the stream, one
    /// after the other, and give what they give to the streams `below`, under
    /// the meter in force of their input event, `input`. `wm`: the time that
    /// completed them, for matches that carry no deadline.
    fn run_completed(
        &mut self,
        closer: &WindowCloser,
        matches: Matches,
        idx: usize,
        wm: DateTime<Utc>,
        input: InputId,
        below: &mut Below<'_>,
    ) -> Result<(), super::error::EngineError> {
        let Some(stream) = self.streams.get_mut(&closer.stream) else {
            return Ok(());
        };
        let deadline = matches.first().and_then(|next| next.completed_at);
        let closed = Closed {
            op: Some(idx),
            ended: None,
            first: Some(deadline.unwrap_or(wm)),
            input,
        };
        let unread = !output_routed(&self.router, stream);
        let result =
            pipeline::run_matches(stream, idx, matches, (wm, false), &self.functions, unread)?;
        self.give_closed(closer, closed, result, below)
    }

    /// Run `events`, what a close took from the stream of `closer`, through
    /// the rest of its pipeline, from the op at `start_idx` on but for those of
    /// `skip_flags`, and give what they give to the streams `below`, under the
    /// meter in force of their input event, `input`. `ended`: where the time
    /// window that closed ends, which gives the last instant an `.aggregate()`
    /// dates its result at; `None` for an event that an outer join gives alone.
    fn run_closed(
        &mut self,
        closer: &WindowCloser,
        events: Vec<SharedEvent>,
        (start_idx, skip_flags): (usize, pipeline::SkipFlags),
        ended: Option<WindowEnd>,
        input: InputId,
        below: &mut Below<'_>,
    ) -> Result<(), super::error::EngineError> {
        let Some(stream) = self.streams.get_mut(&closer.stream) else {
            return Ok(());
        };
        let dated = date_aggregates(stream, start_idx, ended);
        let closed = Closed {
            op: start_idx.checked_sub(1),
            ended,
            first: events.first().map(|event| event.timestamp),
            input,
        };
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
        self.give_closed(closer, closed, result?, below)
    }

    /// Give `result`, what the stream of `closer` made of what it `closed`, to
    /// the streams `below`.
    fn give_closed(
        &mut self,
        closer: &WindowCloser,
        closed: Closed,
        result: StreamProcessResult,
        below: &mut Below<'_>,
    ) -> Result<(), super::error::EngineError> {
        let Some(stream) = self.streams.get(&closer.stream) else {
            return Ok(());
        };
        let Closed {
            op,
            ended,
            first,
            input,
        } = closed;
        let routed = output_routed(&self.router, stream);
        if self.trace_collector.is_enabled() {
            let times = StepTimes {
                from: first.filter(|_| !below.on_the_clock()),
                ..step_times!(self)
            };
            let trace = &mut self.trace_collector;
            Self::record_trace_for_result(trace, stream, &result, op, Some(&times));
        }
        let emitted_batch = match below {
            Below::AtOnce(emitted_batch) => emitted_batch,
            Below::InTurn(turns) => {
                let source = turns.close(ended, input);
                self.give_result(result, routed, &source, turns);
                return Ok(());
            }
        };
        // What goes out does as when an event runs. A stream with no
        // `.emit()`, no `.process()` and no `.to()` gives the host nothing,
        // whatever closes its window.
        self.output_events_emitted += result.given.len() as u64;
        let closed = ended.map(WindowEnd::last_instant).or(first);
        let cause = Cause {
            input,
            due: closed.unwrap_or(DateTime::<Utc>::MAX_UTC),
            from: (closer.place + 1, 0),
            late: std::time::Duration::ZERO,
        };
        let passed = Passed {
            streams: 1,
            first: 0,
        };
        let rank = (cause.due, cause.from, passed);
        emitted_batch.extend(result.given.into_iter().map(|e| (e, input, rank)));
        if routed {
            let made = result.output_events.into_iter();
            let mut pending = made.map(|e| (e, passed)).collect();
            self.run_sync_chain(&mut pending, &cause, emitted_batch)?;
        }
        Ok(())
    }

    /// What event time `wm` has completed in a stream's pattern, in the order
    /// of the deadlines, and the index of the pattern's op: each run whose
    /// negated step saw no forbidden event before its deadline, and each
    /// closure that ends the pattern whose `within` has passed (under
    /// `.longest()` or `.subsets()`). Of an outer join, what it gives alone by
    /// then. `None` when there is nothing.
    fn collect_absences(
        stream: &mut StreamDefinition,
        (wm, absences_at): CloseTimes,
    ) -> Option<Completed> {
        let at = absences_at?;
        let Some(sase) = stream.sase_engine.as_mut() else {
            return Self::collect_unmatched(stream, wm, at);
        };
        // Where the clock has already taken it there is nothing new to
        // confirm but a wait that an event behind it started, and its
        // watermark does not move back.
        if !sase.may_end_runs_by(at) {
            return None;
        }
        // What the deadline evaluates counts in the stream, as on an event.
        let before = evaluator::values_left_out();
        let statements = evaluator::statements_without_value();
        let completed = sase.complete_through(at);
        stream.values_left_out += evaluator::values_left_out() - before;
        stream.statements_without_value += evaluator::statements_without_value() - statements;
        if completed.is_empty() {
            return None;
        }
        let is_pattern = |op: &RuntimeOp| matches!(op, RuntimeOp::Sequence(_));
        let idx = stream.operations.iter().position(is_pattern)?;
        Some(Completed::Matches(idx, completed))
    }

    /// The events that the outer join of `stream` gives alone by its close
    /// times ([`JoinClocks::times`]): `kept`, that of the side it keeps, and
    /// `other`. Its whole pipeline runs on them, as on a match.
    #[inline(never)]
    fn collect_unmatched(
        stream: &mut StreamDefinition,
        other: DateTime<Utc>,
        kept: DateTime<Utc>,
    ) -> Option<Completed> {
        let join = stream.join_buffer.as_mut()?;
        let passed = if join.keeps(0) {
            [kept, other]
        } else {
            [other, kept]
        };
        let alone = join.take_unmatched(&passed);
        (!alone.is_empty()).then_some(Completed::Alone(alone))
    }

    /// Take from a stream's first time window the earliest of what event
    /// time `wm` has closed, [`CLOSES_AT_ONCE`] at most, onto `closes`, which
    /// is empty ([`WindowType::close_onto`]). The index of the window op, when
    /// it closed one.
    fn collect_clock_closes(
        stream: &mut StreamDefinition,
        wm: DateTime<Utc>,
        pass: bool,
        closes: &mut Vec<DatedEvents>,
    ) -> Option<usize> {
        let (idx, window) = gate::first_time_window_mut(stream)?;
        window.close_onto(wm, pass, closes, CLOSES_AT_ONCE);
        (!closes.is_empty()).then_some(idx)
    }

    /// Route one event to the streams that read its type at once, not in
    /// turns, except those it came too late for, run each of them, and queue
    /// what they output for the streams below. It comes from `cause`, whose
    /// meter is in force, through the streams it `passed`. It completes no
    /// wait by its time: a pass does ([`pass`]). What a close of a pass gives
    /// finds the clocks the pass follows where that close is due
    /// ([`StepTimes`]).
    fn dispatch_sync_event(
        &mut self,
        event: &SharedEvent,
        passed: Passed,
        late_for: Option<&[usize]>,
        cause: &Cause,
        pending_events: &mut VecDeque<Queued>,
        emitted_batch: &mut Vec<Emitted>,
    ) -> Result<(), super::error::EngineError> {
        if self.step_inputs.is_none() {
            self.work_out_step_inputs();
        }
        let own = self.step_inputs.as_ref().map(|steps| &steps.own);
        let lag = if own.is_some_and(|own| own.contains(&*event.event_type)) {
            self.move_made_clock(event)
        } else {
            cause.late
        };
        let times = if self.may_wait_for_steps() || !lag.is_zero() {
            let upto = match cause.from {
                (0, _) => DateTime::<Utc>::MAX_UTC,
                _ => cause.due,
            };
            Some(StepTimes {
                upto,
                late: lag,
                ..step_times!(self)
            })
        } else {
            None
        };
        // Get stream names (Arc clone is O(1))
        let stream_names: Arc<[String]> = self
            .router
            .get_routes(&event.event_type)
            .cloned()
            .unwrap_or_else(|| Arc::from([]));

        // The steps ask the streams that only filter for this event.
        self.through.at_hand(event);
        let mut late = late_for.unwrap_or_default().iter().copied().peekable();
        for &at in late_for.unwrap_or_default() {
            if let Some(stream) = self.streams.get(&stream_names[at]) {
                self.through.refuse(stream.declared);
            }
        }
        for (reader, stream_name) in stream_names.iter().enumerate() {
            if late.next_if_eq(&reader).is_some() {
                continue;
            }
            let stream = self.streams.get_mut(stream_name);
            let Some(stream) = stream.filter(|stream| !stream.in_turns) else {
                continue;
            };
            let routed = output_routed(&self.router, stream);
            let result = Self::read_event(
                stream,
                Arc::clone(event),
                &self.functions,
                routed,
                &mut self.trace_collector,
                times.as_ref(),
            )?;
            self.late_waits |= has_late_waits(stream);
            let passed = Passed {
                streams: passed.streams + 1,
                first: match passed.streams {
                    0 => reader,
                    _ => passed.first,
                },
            };
            // Collect what goes out for batch sending
            if !result.given.is_empty() {
                self.output_events_emitted += result.given.len() as u64;
                let rank = (cause.due, cause.from, passed);
                emitted_batch.extend(result.given.into_iter().map(|e| (e, cause.input, rank)));
            }
            // Queue output events for downstream routing, when a stream
            // reads them.
            if routed {
                pending_events.extend(result.output_events.into_iter().map(|e| (e, passed)));
            }
        }
        Ok(())
    }

    /// One stream reads one event ([`Self::process_stream_sync`]), with what
    /// the trace says of it. `routed`: streams read its results
    /// ([`output_routed`]). A result that a stream or the output can see takes
    /// the stream's name (see `execute_pipeline_sync`). One that no stream
    /// reads may keep the type it came in with, and goes to no stream below:
    /// it would loop back to the same streams.
    #[allow(clippy::inline_always)] // each stream an event goes to costs it no call
    #[inline(always)]
    fn read_event(
        stream: &mut StreamDefinition,
        event: SharedEvent,
        functions: &FxHashMap<String, UserFunction>,
        routed: bool,
        trace: &mut super::trace::TraceCollector,
        times: Option<&StepTimes<'_>>,
    ) -> Result<StreamProcessResult, super::error::EngineError> {
        if trace.is_enabled() {
            trace.record(TraceEntry::StreamMatched {
                stream_name: stream.name.clone(),
                event_type: event.event_type.to_string(),
            });
        }
        let result = Self::process_stream_sync(stream, event, functions, !routed, times);
        if let (true, Ok(result)) = (trace.is_enabled(), &result) {
            Self::record_trace_for_result(trace, stream, result, None, times);
        }
        result
    }

    /// Take in the time of `event`, of a type whose clock is its own
    /// ([`StepClock::Own`]): one a stream made, or an input event. How late it
    /// comes by that clock, as an input event does by that of its type
    /// ([`Self::late_by`]).
    #[cold]
    fn move_made_clock(&mut self, event: &Event) -> std::time::Duration {
        if event.time_unreadable() {
            return std::time::Duration::ZERO;
        }
        let at = event.timestamp;
        let Some(clock) = self.made_type_clocks.get_mut(&*event.event_type) else {
            self.made_type_clocks
                .insert(event.event_type.to_string(), at);
            return std::time::Duration::ZERO;
        };
        let was = std::mem::replace(clock, at.max(*clock));
        (was - at).to_std().unwrap_or_default()
    }

    /// Run one event through a stream: past the filter of its source in a
    /// merge, matched with what the other sources gave in a join, then
    /// through its pipeline. `unread`: no stream reads the stream's results
    /// ([`pipeline::execute_pipeline_sync`]). `times`: the clocks its
    /// pattern's steps go by.
    fn process_stream_sync(
        stream: &mut StreamDefinition,
        event: SharedEvent,
        functions: &FxHashMap<String, UserFunction>,
        unread: bool,
        times: Option<&StepTimes<'_>>,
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
                return Ok(StreamProcessResult::default());
            }
        }

        // A join holds the event for its window, and its pipeline runs on the
        // result the event gives, if any: `JoinBuffer` is the join's window. A
        // match that the input event cannot pay for whole is not offered to it,
        // and a result that it cannot pay for goes no further: each is a cut.
        if matches!(stream.source, RuntimeSource::Join(_)) {
            let source = stream
                .event_type_to_source
                .get(&*event.event_type)
                .map_or(&*event.event_type, String::as_str);
            let Some(buffer) = stream.join_buffer.as_mut() else {
                return Ok(StreamProcessResult::default());
            };
            let read = |event| buffer.add_shared(source, event);
            let joined = match matches::offer(Arc::clone(&event), read) {
                Some(None) => return Ok(StreamProcessResult::default()),
                Some(Some(joined)) => matches::hold_joined(joined),
                None => None,
            };
            let Some(mut joined) = joined else {
                stream.calls_cut += 1;
                return Ok(StreamProcessResult::default());
            };
            // Its type inside the stream too, as any result's.
            joined.event_type = Arc::clone(&stream.name_arc);
            return pipeline::execute_pipeline_sync(
                stream,
                vec![pipeline::made(joined)],
                0,
                pipeline::SkipFlags::for_join(),
                functions,
                unread,
            );
        }

        if let Some(RuntimeOp::Sequence(_)) = stream.operations.first() {
            return pipeline::run_pattern(stream, event, functions, unread, times);
        }
        pipeline::execute_pipeline_sync(
            stream,
            vec![event],
            0,
            pipeline::SkipFlags::none(),
            functions,
            unread,
        )
    }

    // =========================================================================
    // Trace
    // =========================================================================

    /// Record trace entries for a pipeline result.
    ///
    /// Inspects the stream's operations and the result to produce per-operator
    /// trace entries and, for SASE streams, pattern-state entries. `closed`:
    /// the op a close of the clocks took it from, a window or a pattern. The
    /// ops before that one did not run, and it gave what it held. `times`: the
    /// clocks that say which runs of the pattern are open.
    fn record_trace_for_result(
        trace: &mut super::trace::TraceCollector,
        stream: &StreamDefinition,
        result: &StreamProcessResult,
        closed: Option<usize>,
        times: Option<&StepTimes<'_>>,
    ) {
        let stream_name = stream.name.as_str();
        // Record per-operator summary based on the stream's operations
        for (idx, op) in stream.operations.iter().enumerate() {
            if closed.is_some_and(|closed| idx < closed) {
                continue;
            }
            let op_name = op.summary_name();
            match op {
                RuntimeOp::WhereExpr(_) | RuntimeOp::WhereClosure(_) | RuntimeOp::Having(_) => {
                    // For filter-type ops, report whether events survived
                    let passed = result.results() > 0;
                    trace.record(TraceEntry::OperatorResult {
                        stream_name: stream_name.to_string(),
                        op_name: op_name.to_string(),
                        passed,
                        detail: None,
                    });
                }
                RuntimeOp::Aggregate(_) | RuntimeOp::PartitionedAggregate(_) => {
                    let passed = result.results() > 0;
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
                    let passed = closed == Some(idx) || result.results() > 0;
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
            let clock_of = |step| times?.of(stream_name, step);
            let completed = result.results();
            trace.record(TraceEntry::PatternState {
                stream_name: stream_name.to_string(),
                active_runs: sase.open_run_count(&StepClocks::new(&clock_of)),
                completed,
            });
        }

        // Record the events its `.emit()` made
        let emits = |op: &RuntimeOp| matches!(op, RuntimeOp::Emit(_) | RuntimeOp::EmitExpr(_));
        if !stream.operations.iter().any(emits) {
            return;
        }
        for emitted in &result.output_events {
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

/// Whether `stream` holds a time window or an absence, or is an outer join:
/// what a clock closes.
fn closes_on_time(stream: &StreamDefinition) -> bool {
    Engine::completes_on_time(stream) || gate::first_time_window(stream).is_some()
}

/// Whether the pattern of `stream` has a wait that is over later than its
/// deadline says, which an event behind its type leaves: a pass looks at those
/// first ([`Engine::end_lateness`]).
#[inline]
fn has_late_waits(stream: &StreamDefinition) -> bool {
    let sase = stream.sase_engine.as_ref();
    sase.is_some_and(crate::sase::SaseEngine::has_late_waits)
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
    #[test]
    fn a_close_leaves_no_last_instant_on_the_aggregates_once_it_ran() {
        let program = varpulis_parser::parse(FILTERED).unwrap();
        let mut engine = Engine::new_sync();
        engine.load(&program).unwrap();
        // The clock: the event at 70 s closes the first window of each stream.
        engine
            .process_batch_sync(vec![reading(0), reading(70)])
            .unwrap();
        for stream in ["S", "P", "Q"] {
            assert_eq!(held(&engine, stream), [None], "{stream} after its close");
        }
        // The end of the input closes the windows the event at 70 s opened.
        engine.flush_end_of_input_sync().unwrap();
        for stream in ["S", "P", "Q"] {
            assert_eq!(held(&engine, stream), [None], "{stream} after the end");
        }
    }

    /// The load refuses a circle of streams (E042). An event sent round one all
    /// the same stops after as many streams as the program allows, and counts.
    #[test]
    fn an_event_that_goes_round_a_circle_is_stopped_and_counted() {
        let program = "event A:\n    n: int\n\
            stream S = A\n    .emit(n: n)\nstream T = S\n    .emit(n: n)\n";
        let program = varpulis_parser::parse(program).unwrap();
        let mut engine = Engine::new_sync();
        engine.load(&program).unwrap();
        engine.router.add_route("T", "S");
        for turn in 1..=2 {
            let event = Event::new("A").with_field("n", 1i64);
            engine.process_batch_sync(vec![event]).unwrap();
            assert_eq!(engine.loss_counters().calls_cut, turn);
            let given = engine.take_outputs().len();
            assert_eq!(given, engine.max_chain_depth());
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

    /// One event at a time, the windows a clock closes go through the list a
    /// few at a time, all of them in its pass, and the window below takes
    /// their results together, none late.
    #[test]
    fn a_clock_closes_all_its_windows_in_its_pass() {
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

        let mut engine = Engine::new_sync();
        engine.load(&program).unwrap();
        let passes: Vec<Vec<String>> = input
            .iter()
            .map(|event| {
                let out = engine
                    .process_batch_sync_collect(vec![event.clone()])
                    .unwrap();
                out.iter().map(shown).collect()
            })
            .collect();
        assert_eq!(engine.loss_counters().late_events, 0);
        assert!(engine.closes.is_empty());
        assert!(
            (1..=CLOSES_AT_ONCE).contains(&engine.closes.capacity()),
            "the list is kept, with room for {} closes",
            engine.closes.capacity()
        );
        assert_eq!(passes[keys].len(), keys + 1, "{:#?}", passes[keys]);
        assert!(
            passes[keys].contains(&format!("W 12:29:59.999999998 m={keys}")),
            "{:#?}",
            passes[keys]
        );
    }

    /// The streams come upstream first, then as the program declares them,
    /// whatever their names, those declared before a stream they read too.
    #[test]
    fn the_streams_come_upstream_first_then_as_declared() {
        for [a, b, c, d, e] in [["A", "B", "C", "D", "E"], ["E", "C", "D", "A", "B"]] {
            let program = varpulis_parser::parse(&format!(
                "event R:\n    v: int\n
stream {a} = merge({c}, {e}).emit(v: v)

stream {b} = R.emit(v: v)

stream {c} = {e}.emit(v: v)

stream {d} = R.emit(v: v)

stream {e} = R.emit(v: v)
"
            ))
            .unwrap();
            let mut engine = Engine::new_sync();
            engine.load(&program).unwrap();
            assert_eq!(engine.upstream_first(), [b, d, e, c, a]);
        }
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
