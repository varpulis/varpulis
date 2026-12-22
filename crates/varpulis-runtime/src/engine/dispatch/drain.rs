//! The end of a bounded input, stream by stream.
//!
//! At the end of the input nothing more comes, so a stream can read all it
//! will ever read at the end before it gives anything. The end takes the
//! streams upstream first ([`Engine::upstream_first`]), as a pass closes
//! them: the streams that read the types a stream's results carry come after
//! it ([`StreamDefinition::carries`]), and the load refuses a circle among
//! them (E042). Each stream in turn:
//!
//! - reads what the streams above it gave at the end, in time order, and at
//!   one instant in the order the clock would give it ([`Turn`]); before
//!   each result, it closes what it has due before that result's time: the
//!   waits of its pattern whose deadline that time has passed, then its
//!   windows that end by it, as the clock at that time would. A wait that
//!   a result completes past that result's time, since the pattern's own
//!   clock has passed its deadline already, is held to its deadline, as in
//!   a pass (`pass`);
//! - then closes everything the end of the input closes in it
//!   ([`Engine::close_times`]): every window, and every wait whose deadline
//!   the latest time its stream read has passed, the results it read at the
//!   end included;
//! - and what it gives goes to the streams that read it, and to the output.
//!
//! So each stream reads its inputs in time order: it reads a result only once
//! every stream it reads, directly or through others, has given everything
//! it will give before that result's time, whatever path the result takes. A
//! wait that stays open holds nothing back. The output takes what the end
//! gives in the same order. What a stream sends through `.to()` or a `.process()`
//! makes of what it reads happens as it reads, stream by stream, each in time
//! order. Nothing outlives the call: what the streams hold for one another
//! lives only while the end runs, and no snapshot takes it.

use std::cmp::Ordering;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use rustc_hash::FxHashMap;
use smallvec::SmallVec;
#[cfg(feature = "async-runtime")]
use tracing::warn;

use super::super::budget::{InputId, Inputs};
use super::super::pipeline;
use super::super::trace::TraceEntry;
use super::super::types::StreamProcessResult;
#[cfg(feature = "async-runtime")]
use super::super::{OutputChannel, ToOutput};
use super::{
    date_aggregates, output_routed, undate_aggregates, CloseAt, CloseTimes, Emitted, Engine,
    WindowCloser, CLOSES_AT_ONCE,
};
use crate::event::SharedEvent;
use crate::window::WindowEnd;

/// Where a result comes among those of its instant, as the clock gives them:
/// one close after another, the earliest due first, upstream first among
/// those due together, and what a close gives breadth first through the
/// streams below. A close comes no earlier than what its stream read for
/// it: what a window passes on, and what the streams below make of it,
/// comes once the window closes.
#[derive(Clone, PartialEq, Eq)]
struct Turn {
    /// When the close it comes from is due: the last instant of the window,
    /// or the deadline of the wait, or the latest due of what the stream
    /// had read by then ([`Drain::read_due`]). The result itself can be
    /// dated later (a batch completes a match with an event read before it)
    /// or earlier (a window's events that go on).
    due: DateTime<Utc>,
    /// That close: the place of its stream, and its number in what the end
    /// does.
    close: (usize, u64),
    /// The way it took from there: its place in what the close gave, then
    /// for each stream it passed through, the stream's place among those
    /// that read the same type and its own in what that stream gave.
    way: SmallVec<[(usize, usize); 2]>,
}

impl Ord for Turn {
    fn cmp(&self, other: &Self) -> Ordering {
        (self.due, self.close, self.way.len(), &self.way).cmp(&(
            other.due,
            other.close,
            other.way.len(),
            &other.way,
        ))
    }
}

impl PartialOrd for Turn {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// A result the end of the input gives, on its way to a stream that reads
/// it or to the output.
struct Given {
    event: SharedEvent,
    turn: Turn,
    /// The place of the stream it goes to among those that read its type.
    reader: usize,
    /// How many streams it has passed through ([`Engine::max_chain_depth`]).
    depth: usize,
    /// The input event it comes from: the close that gave it, or what gave
    /// the result a stream read to give it.
    input: InputId,
}

impl Given {
    /// The order a stream reads what it was given in, and the output takes
    /// it.
    #[inline]
    fn order(&self, other: &Self) -> Ordering {
        (self.event.timestamp.cmp(&other.event.timestamp)).then_with(|| self.turn.cmp(&other.turn))
    }
}

/// What a stream gives results from: a close, or a result it reads.
struct Source {
    what: What,
    /// Its number in what the end does.
    number: u64,
    depth: usize,
    input: InputId,
}

/// What a [`Source`] is.
enum What {
    /// The close of the window whose last instant this is.
    Window(DateTime<Utc>),
    /// The waits a close ends, each due at the time of its match.
    Waits,
    /// A result read: its turn, and the place of the stream among those that
    /// read it.
    Read(Turn, usize),
}

/// The streams in the order the end of the input takes them, and what they
/// give one another while it runs.
pub(super) struct Drain {
    /// Each stream by its place, upstream first.
    names: Box<[String]>,
    /// The place of each stream's close in close order
    /// ([`Engine::window_close_order`]), for a stream that holds a time
    /// window or an absence.
    closers: Box<[Option<usize>]>,
    /// The places of the streams that read each type, in route order.
    readers: FxHashMap<String, Box<[usize]>>,
    /// What each stream has to read, by its place.
    inboxes: Vec<Vec<Given>>,
    /// What goes out.
    out: Vec<Given>,
    /// How many closes and reads the end has counted ([`Source::number`]).
    count: u64,
    /// The place of the stream reading now.
    now: usize,
    /// The latest due ([`Turn::due`]) of what the stream reading now has
    /// read in its turn: later than its own next close only below a window
    /// whose events go on.
    read_due: Option<DateTime<Utc>>,
    /// The place of the earliest stream given something once its turn has
    /// come: by a type the load did not see a stream's results carry, or by
    /// a circle it did not see. Its turn comes again.
    behind: Option<usize>,
}

impl Drain {
    fn source(&mut self, what: What, depth: usize, input: InputId) -> Source {
        self.count += 1;
        Source {
            what,
            number: self.count,
            depth,
            input,
        }
    }

    /// The next close of the stream whose turn it is, of the window that
    /// `ended` or of waits, as an input event of its own, `input`.
    fn close(&mut self, ended: Option<WindowEnd>, input: InputId) -> Source {
        let what = ended.map_or(What::Waits, |ended| What::Window(ended.last_instant()));
        self.source(what, 0, input)
    }

    /// The event of `given`, which the stream whose turn it is reads, and
    /// the source of what the stream gives as it does.
    fn read(&mut self, given: Given) -> (SharedEvent, Source) {
        self.read_due = self.read_due.max(Some(given.turn.due));
        let what = What::Read(given.turn, given.reader);
        (given.event, self.source(what, given.depth, given.input))
    }

    /// The turn of `event`, the result at `index` of those `source` gave.
    fn turn_of(&self, event: &SharedEvent, index: usize, source: &Source) -> Turn {
        let due = match &source.what {
            What::Read(turn, reader) => {
                let mut turn = turn.clone();
                turn.way.push((*reader, index));
                return turn;
            }
            What::Window(ended) => *ended,
            What::Waits => event.timestamp,
        };
        Turn {
            due: self.read_due.map_or(due, |read| read.max(due)),
            close: (self.now, source.number),
            way: smallvec::smallvec![(0, index)],
        }
    }

    /// `event`, the result at `index` of those `source` gave, to every
    /// stream that reads its type.
    fn give(&mut self, event: SharedEvent, index: usize, source: &Source) {
        if !self.readers.contains_key(&*event.event_type) {
            return;
        }
        let turn = self.turn_of(&event, index, source);
        let readers = &self.readers[&*event.event_type];
        for (reader, &place) in readers.iter().enumerate() {
            if place <= self.now {
                self.behind = Some(self.behind.map_or(place, |was| was.min(place)));
            }
            self.inboxes[place].push(Given {
                event: Arc::clone(&event),
                turn: turn.clone(),
                reader,
                depth: source.depth + 1,
                input: source.input,
            });
        }
    }

    /// `event`, the result at `index` of those `source` gave, to the output.
    fn emit(&mut self, event: SharedEvent, index: usize, source: &Source) {
        let turn = self.turn_of(&event, index, source);
        self.out.push(Given {
            event,
            turn,
            reader: 0,
            depth: 0,
            input: source.input,
        });
    }

    /// What goes out, in order.
    fn output(&mut self) -> impl Iterator<Item = Emitted> + '_ {
        self.out.sort_by(Given::order);
        self.out.drain(..).map(|given| (given.event, given.input))
    }

    /// What the stream at `place` has to read, in order, as its turn starts.
    fn take_inbox(&mut self, place: usize) -> Vec<Given> {
        self.read_due = None;
        let mut items = std::mem::take(&mut self.inboxes[place]);
        items.sort_by(Given::order);
        items
    }
}

/// What the end of the input does in a stream before it reads a result at
/// `at`, or once it has read them all.
#[derive(Clone, Copy)]
enum Due {
    /// What the clock at `at` closes.
    Before(DateTime<Utc>),
    /// Everything the end of the input closes.
    End,
}

impl Engine {
    /// The streams in the order the end of the input takes them
    /// ([`Self::upstream_first`]), with what each stream's close is in
    /// `closers`, and the readers of each type.
    fn drain_order(&self, closers: &[WindowCloser]) -> Drain {
        let routes = self.router.all_routes();
        let order = self.upstream_first();
        let place: FxHashMap<&str, usize> = order
            .iter()
            .enumerate()
            .map(|(place, name)| (*name, place))
            .collect();
        let closer_at: FxHashMap<&str, usize> = closers
            .iter()
            .enumerate()
            .map(|(idx, closer)| (closer.stream.as_str(), idx))
            .collect();
        let readers = routes
            .iter()
            .map(|(key, streams)| {
                let places = streams
                    .iter()
                    .filter_map(|name| place.get(name.as_str()).copied())
                    .collect();
                (key.clone(), places)
            })
            .collect();
        Drain {
            names: order.iter().map(|name| (*name).to_string()).collect(),
            closers: order
                .iter()
                .map(|name| closer_at.get(name).copied())
                .collect(),
            readers,
            inboxes: order.iter().map(|_| Vec::new()).collect(),
            out: Vec::new(),
            count: 0,
            now: 0,
            read_due: None,
            behind: None,
        }
    }

    /// The place of the stream whose turn comes after the one at `place`:
    /// the earliest given something once its turn has come, which then takes
    /// its turn again, while a result can still pass through more streams;
    /// else the next in order. `rounds` counts the turns taken again.
    fn next_turn(&self, drain: &mut Drain, place: usize, rounds: &mut usize) -> usize {
        let Some(back) = drain.behind.take() else {
            return place + 1;
        };
        *rounds += 1;
        if *rounds > self.max_chain_depth() {
            // A circle the load could not see: what is left stays unread,
            // as a chain stops after `max_chain_depth` streams.
            for inbox in &mut drain.inboxes {
                inbox.clear();
            }
            return drain.names.len();
        }
        back
    }

    /// The end of the input on the synchronous path: drain the streams in
    /// order (see the module's comment), and collect what goes out into
    /// `emitted`, in order. Each close is an input event of `inputs`.
    pub(super) fn drain_end_of_input(
        &mut self,
        inputs: &mut Inputs,
        emitted: &mut Vec<Emitted>,
    ) -> Result<(), super::super::error::EngineError> {
        let closers = self.window_close_order();
        let mut drain = self.drain_order(&closers);
        // What a call dropped in a pass left the patterns holding comes at
        // its time too.
        self.start_holding();
        let ran = self.drain_streams(&closers, &mut drain, inputs);
        emitted.extend(drain.output());
        self.end_hold(&closers, ran, inputs, emitted)
    }

    /// Every stream's turn at the end of the input, in order.
    fn drain_streams(
        &mut self,
        closers: &[WindowCloser],
        drain: &mut Drain,
        inputs: &mut Inputs,
    ) -> Result<(), super::super::error::EngineError> {
        let count = drain.names.len();
        let mut taken = vec![false; count];
        let mut rounds = 0;
        let mut place = 0;
        while place < count {
            if !taken[place] || !drain.inboxes[place].is_empty() {
                taken[place] = true;
                drain.now = place;
                self.drain_stream(closers, drain, place, inputs)?;
            }
            place = self.next_turn(drain, place, &mut rounds);
        }
        Ok(())
    }

    /// The turn of the stream at `place`: what it reads, in order, with what
    /// it has due before each, then what the end of the input closes in it.
    fn drain_stream(
        &mut self,
        closers: &[WindowCloser],
        drain: &mut Drain,
        place: usize,
        inputs: &mut Inputs,
    ) -> Result<(), super::super::error::EngineError> {
        let max_chain_depth = self.max_chain_depth();
        let closer = drain.closers[place].map(|idx| &closers[idx]);
        let mut closed_before: Option<DateTime<Utc>> = None;
        for given in drain.take_inbox(place) {
            if given.depth >= max_chain_depth {
                continue;
            }
            if let Some(closer) = closer {
                let at = given.event.timestamp;
                if !given.event.time_unreadable() && closed_before.is_none_or(|last| last < at) {
                    closed_before = Some(at);
                    self.drain_close(closer, Due::Before(at), drain, inputs)?;
                }
            }
            self.drain_read(given, drain, inputs)?;
        }
        if let Some(closer) = closer {
            self.drain_close(closer, Due::End, drain, inputs)?;
        }
        Ok(())
    }

    /// The close times of the stream of `closer` that `due` calls for, and
    /// how far the matches its pattern holds go.
    fn due_times(
        &mut self,
        closer: &WindowCloser,
        due: Due,
    ) -> Option<(CloseTimes, DateTime<Utc>)> {
        match due {
            Due::Before(at) => Some(((at, closer.absences.then_some(at)), at)),
            Due::End => {
                let times = self.close_times::<false>(closer, CloseAt::EndOfInput)?;
                Some((times, DateTime::<Utc>::MAX_UTC))
            }
        }
    }

    /// Close in the stream of `closer`, whose turn it is, what `due` calls
    /// for: its pattern's matches, then its windows, each an input event of
    /// `inputs`.
    fn drain_close(
        &mut self,
        closer: &WindowCloser,
        due: Due,
        drain: &mut Drain,
        inputs: &mut Inputs,
    ) -> Result<(), super::super::error::EngineError> {
        let Some(((wm, absences_at), held_at)) = self.due_times(closer, due) else {
            return Ok(());
        };
        let name = closer.stream.as_str();
        if closer.absences {
            let collected = self
                .streams
                .get_mut(name)
                .and_then(|stream| Self::collect_absences(stream, absences_at, held_at));
            if let Some((sequence_idx, matches)) = collected {
                self.pass_closes += 1;
                let input = inputs.add();
                let _input = inputs.lend(input);
                let skip = pipeline::SkipFlags::none();
                let run = (matches, sequence_idx + 1, skip, None);
                self.drain_closed(name, run, input, drain)?;
            }
        }
        if !closer.windows {
            return Ok(());
        }
        let mut closed = false;
        while let Some(stream) = self.streams.get_mut(name) {
            let Some(window_idx) = Self::collect_clock_closes(stream, wm, &mut self.closes) else {
                break;
            };
            closed = true;
            let mut closes = std::mem::take(&mut self.closes);
            let more = closes.len() == CLOSES_AT_ONCE;
            // `drain` keeps the list's room for the next close.
            #[allow(clippy::iter_with_drain)]
            for (ended, expired) in closes.drain(..) {
                let input = inputs.add();
                let _input = inputs.lend(input);
                let skip = pipeline::SkipFlags::for_post_window();
                let run = (expired, window_idx + 1, skip, Some(ended));
                self.drain_closed(name, run, input, drain)?;
            }
            self.closes = closes;
            if !more {
                break;
            }
        }
        self.pass_closes += u64::from(closed);
        Ok(())
    }

    /// Run what a close took from the stream `name`, whose turn it is,
    /// through the rest of its pipeline, under the meter of its input event,
    /// `input`.
    fn drain_closed(
        &mut self,
        name: &str,
        (events, start_idx, skip_flags, ended): Closed,
        input: InputId,
        drain: &mut Drain,
    ) -> Result<(), super::super::error::EngineError> {
        let Some(stream) = self.streams.get_mut(name) else {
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
        let source = drain.close(ended, input);
        self.give_result(result, routed, forwards, &source, drain);
        Ok(())
    }

    /// The stream whose turn it is reads `given`, under the meter of its
    /// input event, as it reads an input event.
    fn drain_read(
        &mut self,
        given: Given,
        drain: &mut Drain,
        inputs: &mut Inputs,
    ) -> Result<(), super::super::error::EngineError> {
        let _input = inputs.lend(given.input);
        let (event, source) = drain.read(given);
        let name = drain.names[drain.now].as_str();
        let Some(stream) = self.streams.get_mut(name) else {
            return Ok(());
        };
        if self.trace_collector.is_enabled() {
            self.trace_collector.record(TraceEntry::StreamMatched {
                stream_name: name.to_string(),
                event_type: event.event_type.to_string(),
            });
        }
        let routed = output_routed(&self.router, stream);
        let result = Self::process_stream_sync(stream, event, &self.functions, !routed)?;
        if self.trace_collector.is_enabled() {
            Self::record_trace_for_result(&mut self.trace_collector, name, stream, &result);
        }
        let forwards = stream.forwards_outputs;
        self.give_result(result, routed, forwards, &source, drain);
        Ok(())
    }

    /// What a stream gave from `source` on the synchronous path: what it
    /// emits to the output, with what a `.process()` or `.to()` stream that
    /// emits nothing outputs; and when a stream reads them (`routed`), its
    /// results to the streams that read them.
    fn give_result(
        &mut self,
        result: StreamProcessResult,
        routed: bool,
        forwards: bool,
        source: &Source,
        drain: &mut Drain,
    ) {
        self.output_events_emitted += result.emitted_events.len() as u64;
        let has_emitted = !result.emitted_events.is_empty();
        for (i, event) in result.emitted_events.into_iter().enumerate() {
            drain.emit(event, i, source);
        }
        if !has_emitted && forwards {
            self.output_events_emitted += result.output_events.len() as u64;
            for (i, event) in result.output_events.iter().enumerate() {
                drain.emit(Arc::clone(event), i, source);
            }
        } else {
            self.output_events_emitted += result.sink_events_sent;
        }
        if routed {
            for (i, event) in result.output_events.into_iter().enumerate() {
                drain.give(event, i, source);
            }
        }
    }
}

/// What a close took from a stream, to run through the rest of its
/// pipeline: the events, the op they start at, what to skip, and where the
/// time window that closed ends.
type Closed = (
    Vec<SharedEvent>,
    usize,
    pipeline::SkipFlags,
    Option<WindowEnd>,
);

#[cfg(feature = "async-runtime")]
impl Engine {
    /// [`Self::drain_end_of_input`] on the async runtime: what a stream
    /// reads and closes runs with its `.to()` and `.enrich()`, and what
    /// goes out is sent once every stream has had its turn, in order, each
    /// event under its input event's meter; also when a stream fails, as
    /// far as the end went (async-runtime only).
    pub(super) async fn drain_end_of_input_async(
        &mut self,
    ) -> Result<(), super::super::error::EngineError> {
        let closers = self.window_close_order();
        let mut drain = self.drain_order(&closers);
        self.start_holding();
        let mut inputs = Inputs::new(self.event_budget, 0);
        let ran = self
            .drain_streams_async(&closers, &mut drain, &mut inputs)
            .await;
        for (event, input) in drain.output() {
            let send = std::pin::pin!(self.send_output_shared_async(event));
            super::super::budget::lending(inputs.meter(input), send).await;
        }
        self.end_hold_async(&closers, ran).await
    }

    /// [`Self::drain_streams`] on the async runtime (async-runtime only).
    async fn drain_streams_async(
        &mut self,
        closers: &[WindowCloser],
        drain: &mut Drain,
        inputs: &mut Inputs,
    ) -> Result<(), super::super::error::EngineError> {
        let count = drain.names.len();
        let mut taken = vec![false; count];
        let mut rounds = 0;
        let mut place = 0;
        while place < count {
            if !taken[place] || !drain.inboxes[place].is_empty() {
                taken[place] = true;
                drain.now = place;
                self.drain_stream_async(closers, drain, place, inputs)
                    .await?;
            }
            place = self.next_turn(drain, place, &mut rounds);
        }
        Ok(())
    }

    /// [`Self::drain_stream`] on the async runtime (async-runtime only).
    async fn drain_stream_async(
        &mut self,
        closers: &[WindowCloser],
        drain: &mut Drain,
        place: usize,
        inputs: &mut Inputs,
    ) -> Result<(), super::super::error::EngineError> {
        let max_chain_depth = self.max_chain_depth();
        let closer = drain.closers[place].map(|idx| &closers[idx]);
        let mut closed_before: Option<DateTime<Utc>> = None;
        for given in drain.take_inbox(place) {
            if given.depth >= max_chain_depth {
                warn!(
                    "an event of type {} went round a circle of streams the load could not see; \
                     stopped after {max_chain_depth} streams",
                    given.event.event_type
                );
                continue;
            }
            if let Some(closer) = closer {
                let at = given.event.timestamp;
                if !given.event.time_unreadable() && closed_before.is_none_or(|last| last < at) {
                    closed_before = Some(at);
                    self.drain_close_async(closer, Due::Before(at), drain, inputs)
                        .await?;
                }
            }
            let input = given.input;
            let read = std::pin::pin!(self.drain_read_async(given, drain));
            super::super::budget::lending(inputs.meter(input), read).await?;
        }
        if let Some(closer) = closer {
            self.drain_close_async(closer, Due::End, drain, inputs)
                .await?;
        }
        Ok(())
    }

    /// [`Self::drain_close`] on the async runtime: each close an input event
    /// of `inputs`, whose meter is lent on each poll (async-runtime only).
    async fn drain_close_async(
        &mut self,
        closer: &WindowCloser,
        due: Due,
        drain: &mut Drain,
        inputs: &mut Inputs,
    ) -> Result<(), super::super::error::EngineError> {
        let Some(((wm, absences_at), held_at)) = self.due_times(closer, due) else {
            return Ok(());
        };
        let name = closer.stream.as_str();
        if closer.absences {
            let collected = self
                .streams
                .get_mut(name)
                .and_then(|stream| Self::collect_absences(stream, absences_at, held_at));
            if let Some((sequence_idx, matches)) = collected {
                self.pass_closes += 1;
                let input = inputs.add();
                let skip = pipeline::SkipFlags::none();
                let run = (matches, sequence_idx + 1, skip, None);
                let closed = std::pin::pin!(self.drain_closed_async(name, run, input, drain));
                super::super::budget::lending(inputs.meter(input), closed).await?;
            }
        }
        if !closer.windows {
            return Ok(());
        }
        let mut closed = false;
        while let Some(stream) = self.streams.get_mut(name) {
            let Some(window_idx) = Self::collect_clock_closes(stream, wm, &mut self.closes) else {
                break;
            };
            closed = true;
            let mut closes = std::mem::take(&mut self.closes);
            let more = closes.len() == CLOSES_AT_ONCE;
            // `drain` keeps the list's room for the next close.
            #[allow(clippy::iter_with_drain)]
            for (ended, expired) in closes.drain(..) {
                let input = inputs.add();
                let skip = pipeline::SkipFlags::for_post_window();
                let run = (expired, window_idx + 1, skip, Some(ended));
                let ran = std::pin::pin!(self.drain_closed_async(name, run, input, drain));
                super::super::budget::lending(inputs.meter(input), ran).await?;
            }
            self.closes = closes;
            if !more {
                break;
            }
        }
        self.pass_closes += u64::from(closed);
        Ok(())
    }

    /// [`Self::drain_closed`] on the async runtime, with the stream's `.to()`
    /// and `.enrich()` (async-runtime only).
    async fn drain_closed_async(
        &mut self,
        name: &str,
        (events, start_idx, skip_flags, ended): Closed,
        input: InputId,
        drain: &mut Drain,
    ) -> Result<(), super::super::error::EngineError> {
        let Some(stream) = self.streams.get_mut(name) else {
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
        let source = drain.close(ended, input);
        let forward_outputs = result.emitted_events.is_empty() && forwards;
        // What a close emits takes its output form at once, under the
        // close's meter, as a close on the clock sends it: the copy it
        // needs while the streams below hold the event is paid now.
        for (i, event) in result.emitted_events.iter().enumerate() {
            self.output_events_emitted += 1;
            if let Some(output) = self.output_form(event) {
                drain.emit(output, i, &source);
            }
        }
        if forward_outputs {
            for (i, output) in result.output_events.iter().enumerate() {
                self.output_events_emitted += 1;
                if let Some(output) = self.output_form(output) {
                    drain.emit(output, i, &source);
                }
            }
        } else {
            self.output_events_emitted += result.sink_events_sent;
        }
        for (i, event) in result.output_events.into_iter().enumerate() {
            drain.give(event, i, &source);
        }
        Ok(())
    }

    /// `event` in the form the output channel takes, under the meter in
    /// force: a copy when the channel takes events of its own, which counts
    /// in `calls_cut` and is `None` past the bytes the input event has left
    /// (async-runtime only).
    fn output_form(&mut self, event: &SharedEvent) -> Option<SharedEvent> {
        let output = match &self.output_channel {
            Some(OutputChannel::Discard) => return Some(Arc::clone(event)),
            Some(OutputChannel::Shared(_)) => event.shared(),
            Some(OutputChannel::Owned(_)) | None => event.owned().map(Arc::new),
        };
        if output.is_none() {
            self.copies_cut += 1;
        }
        output
    }

    /// [`Self::drain_read`] on the async runtime, as the chain of an input
    /// event runs a stream, under the meter in force (async-runtime only).
    async fn drain_read_async(
        &mut self,
        given: Given,
        drain: &mut Drain,
    ) -> Result<(), super::super::error::EngineError> {
        let (event, source) = drain.read(given);
        let name = drain.names[drain.now].as_str();
        let Some(stream) = self.streams.get_mut(name) else {
            return Ok(());
        };
        if self.trace_collector.is_enabled() {
            self.trace_collector.record(TraceEntry::StreamMatched {
                stream_name: name.to_string(),
                event_type: event.event_type.to_string(),
            });
        }
        let start = std::time::Instant::now();
        let result =
            Self::process_stream_with_functions(stream, event, &self.functions, self.sinks.cache())
                .await?;
        if self.trace_collector.is_enabled() {
            Self::record_trace_for_result(&mut self.trace_collector, name, stream, &result);
        }
        if let Some(ref m) = self.metrics {
            m.record_processing(name, start.elapsed().as_secs_f64());
        }
        let send_outputs = result.emitted_events.is_empty() && stream.forwards_outputs;
        if self.output_channel.is_some() {
            for (i, event) in result.emitted_events.into_iter().enumerate() {
                self.output_events_emitted += 1;
                if let Some(ref m) = self.metrics {
                    m.record_output_event("pipeline", &event.event_type);
                }
                drain.emit(event, i, &source);
            }
            if send_outputs {
                for (i, output) in result.output_events.iter().enumerate() {
                    self.output_events_emitted += 1;
                    if let Some(ref m) = self.metrics {
                        m.record_output_event("pipeline", &output.event_type);
                    }
                    drain.emit(Arc::clone(output), i, &source);
                }
            }
        } else {
            // No output channel: counted, not sent.
            self.output_events_emitted += result.emitted_events.len() as u64;
            if send_outputs {
                self.output_events_emitted += result.output_events.len() as u64;
            }
        }
        if !send_outputs {
            self.output_events_emitted += result.sink_events_sent;
        }
        for (i, event) in result.output_events.into_iter().enumerate() {
            drain.give(event, i, &source);
        }
        Ok(())
    }
}
