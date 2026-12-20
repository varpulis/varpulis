//! The end of a bounded input, stream by stream.
//!
//! At the end of the input nothing more comes, so a stream can read all it
//! will ever read at the end before it gives anything. The end takes the
//! streams upstream first ([`Engine::drain_order`]): the streams that read
//! the types a stream's results carry come after it
//! ([`StreamDefinition::carries`]), and the load refuses a circle among them
//! (E042). The streams that read no other stream come in the order the pass
//! closes them, and the streams below them breadth first ([`breadth_first`]),
//! as the results of a close reach them on the clock. Each stream in turn:
//!
//! - reads what the streams above it gave at the end, in time order, upstream
//!   first at one instant, then in the order they gave it; before each
//!   result, it closes what it has due before that result's time: the waits
//!   of its pattern whose deadline that time has passed, then its windows
//!   that end by it, as the clock at that time would;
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
//! gives in time order, upstream first at one instant, then in the order the
//! streams gave it. What a stream sends through `.to()` or a `.process()`
//! makes of what it reads happens as it reads, stream by stream, each in time
//! order. Nothing outlives the call: what the streams hold for one another
//! lives only while the end runs, and no snapshot takes it.
//!
//! The streams that share one trend aggregator read as one: each result in
//! turn, by every one of them that reads its type, one after another.

use std::collections::VecDeque;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use rustc_hash::{FxHashMap, FxHashSet};
#[cfg(feature = "async-runtime")]
use tracing::warn;

use super::super::budget::{InputId, Inputs};
use super::super::pipeline;
use super::super::trace::TraceEntry;
use super::super::types::{StreamDefinition, StreamProcessResult};
#[cfg(feature = "async-runtime")]
use super::super::{OutputChannel, ToOutput};
use super::{
    date_aggregates, output_routed, undate_aggregates, CloseAt, Emitted, Engine, PassHold,
    WindowCloser, CLOSES_AT_ONCE,
};
use crate::event::SharedEvent;
use crate::window::WindowEnd;

/// A result the end of the input gives, on its way to a stream that reads
/// it or to the output.
struct Given {
    event: SharedEvent,
    /// The place in drain order of the stream that gave it.
    from: usize,
    /// When the end gave it: the end counts what it gives, and a result its
    /// readers each take keeps one count.
    seq: u64,
    /// Its reader's place among the readers of its type, in route order.
    rank: u32,
    /// The place of the stream that reads it.
    to: usize,
    /// How many streams it has passed through ([`Engine::max_chain_depth`]).
    depth: usize,
    /// The input event it comes from: the close that gave it, or what gave
    /// the result a stream read to give it.
    input: InputId,
}

impl Given {
    /// The order a stream reads what it was given in, and the output takes
    /// it: by time, upstream first at one instant, then as given; a result
    /// several streams read as one, by its readers in route order.
    #[inline]
    fn key(&self) -> (DateTime<Utc>, usize, u64, u32) {
        (self.event.timestamp, self.from, self.seq, self.rank)
    }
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
    /// The first place of the streams each stream reads as one with
    /// ([`Self::unit_end`]): its own, unless it shares a trend aggregator.
    unit_start: Box<[usize]>,
    /// Where those streams end, at the first place of each.
    unit_end: Box<[usize]>,
    /// The places of the streams that read each type, in route order.
    readers: FxHashMap<String, Box<[usize]>>,
    /// What each stream has to read, by its place.
    inboxes: Vec<Vec<Given>>,
    /// What goes out.
    out: Vec<Given>,
    /// How many results the end has given.
    seq: u64,
    /// The first place after the streams reading now.
    next: usize,
    /// The first place of the earliest streams that were given something
    /// after their turn: a type their results carry that the load did not
    /// see, a circle it did not see, or a shared trend aggregator above
    /// another of its streams. Their turn comes again.
    behind: Option<usize>,
}

impl Drain {
    /// `event`, which the stream at `from` gave, to every stream that reads
    /// its type.
    fn give(&mut self, event: SharedEvent, from: usize, depth: usize, input: InputId) {
        let Some(readers) = self.readers.get(&*event.event_type) else {
            return;
        };
        let seq = self.seq;
        self.seq += 1;
        for (rank, &place) in readers.iter().enumerate() {
            if place < self.next {
                let start = self.unit_start[place];
                self.behind = Some(self.behind.map_or(start, |was| was.min(start)));
            }
            self.inboxes[place].push(Given {
                event: Arc::clone(&event),
                from,
                seq,
                rank: u32::try_from(rank).unwrap_or(u32::MAX),
                to: place,
                depth,
                input,
            });
        }
    }

    /// `event`, which the stream at `from` gave, to the output.
    fn emit(&mut self, event: SharedEvent, from: usize, input: InputId) {
        let seq = self.seq;
        self.seq += 1;
        self.out.push(Given {
            event,
            from,
            seq,
            rank: 0,
            to: from,
            depth: 0,
            input,
        });
    }

    /// What goes out, in order.
    fn output(&mut self) -> impl Iterator<Item = Emitted> + '_ {
        self.out.sort_by_key(Given::key);
        self.out.drain(..).map(|given| (given.event, given.input))
    }

    /// What the streams from `start` to `end` have to read, in order.
    fn take_inboxes(&mut self, start: usize, end: usize) -> Vec<Given> {
        let mut items = std::mem::take(&mut self.inboxes[start]);
        for place in start + 1..end {
            let mut more = std::mem::take(&mut self.inboxes[place]);
            items.append(&mut more);
        }
        items.sort_by_key(Given::key);
        items
    }

    /// Whether the streams from `start` to `end` have anything to read.
    fn has_items(&self, start: usize, end: usize) -> bool {
        self.inboxes[start..end]
            .iter()
            .any(|inbox| !inbox.is_empty())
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

/// Each stream below `name` (the streams that read the types its results
/// carry), then `name`, with the streams it reads as one with (`units`),
/// in reverse.
fn downstream_first<'a>(
    name: &'a str,
    streams: &'a FxHashMap<String, StreamDefinition>,
    routes: &'a FxHashMap<String, Arc<[String]>>,
    units: &FxHashMap<&'a str, Vec<&'a str>>,
    seen: &mut FxHashSet<&'a str>,
    post: &mut Vec<&'a str>,
) {
    if !seen.insert(name) {
        return;
    }
    let alone = [name];
    let unit: &[&'a str] = units.get(name).map_or(&alone[..], Vec::as_slice);
    for member in unit {
        seen.insert(*member);
    }
    for member in unit {
        let carried = streams
            .get(*member)
            .map_or(&[][..], |stream| &stream.carries[..]);
        for ty in carried {
            for child in routes.get(&**ty).into_iter().flat_map(|c| c.iter()) {
                downstream_first(child, streams, routes, units, seen, post);
            }
        }
    }
    post.extend(unit.iter().rev());
}

/// The streams of `close_order` (upstream first, the order the pass closes
/// them in) as the results of a close reach the streams below it: each
/// stream that reads no other stream, in that order, then the streams below
/// it breadth first, the readers of each type in the order the program
/// loads them, each once every stream it reads comes before it. A circle
/// the load could not see keeps the order of `close_order`, after the rest.
fn breadth_first<'a>(
    close_order: &[&'a str],
    streams: &'a FxHashMap<String, StreamDefinition>,
    routes: &'a FxHashMap<String, Arc<[String]>>,
    units: &FxHashMap<&'a str, Vec<&'a str>>,
) -> Vec<&'a str> {
    let unit_of = |name: &'a str| -> Vec<&'a str> {
        units.get(name).map_or_else(|| vec![name], Clone::clone)
    };
    let lead = |name: &'a str| -> &'a str { units.get(name).map_or(name, |unit| unit[0]) };
    // The units that read what each unit gives, by their first stream.
    let below = |name: &'a str| -> Vec<&'a str> {
        let mut below = Vec::new();
        for member in unit_of(name) {
            let carried = streams
                .get(member)
                .map_or(&[][..], |stream| &stream.carries[..]);
            for ty in carried {
                for child in routes.get(&**ty).into_iter().flat_map(|c| c.iter()) {
                    let child = lead(child.as_str());
                    if child != name {
                        below.push(child);
                    }
                }
            }
        }
        below
    };
    let mut above: FxHashMap<&'a str, usize> = FxHashMap::default();
    for &name in close_order {
        if lead(name) == name {
            for child in below(name) {
                *above.entry(child).or_default() += 1;
            }
        }
    }
    let mut laid: FxHashSet<&'a str> = FxHashSet::default();
    let mut order = Vec::with_capacity(close_order.len());
    let mut queue = VecDeque::new();
    for &name in close_order {
        let name = lead(name);
        if above.get(name).is_some_and(|&left| left > 0) || !laid.insert(name) {
            continue;
        }
        queue.push_back(name);
        while let Some(next) = queue.pop_front() {
            order.extend(unit_of(next));
            for child in below(next) {
                if let Some(left) = above.get_mut(child) {
                    *left -= 1;
                    if *left == 0 && laid.insert(child) {
                        queue.push_back(child);
                    }
                }
            }
        }
    }
    for &name in close_order {
        let name = lead(name);
        if laid.insert(name) {
            order.extend(unit_of(name));
        }
    }
    order
}

impl Engine {
    /// The streams in the order the end of the input takes them: upstream
    /// first, the streams that read the types a stream's results carry after
    /// it, as the results of a close reach them ([`breadth_first`]), and the
    /// streams that share a trend aggregator side by side, read as one. With
    /// what each stream's close is in `closers`, and the readers of each
    /// type.
    fn drain_order(&self, closers: &[WindowCloser]) -> Drain {
        let routes = self.router.all_routes();
        // The streams that share each trend aggregator, by name.
        let mut shared: FxHashMap<usize, Vec<&str>> = FxHashMap::default();
        for (name, stream) in &self.streams {
            if let Some(aggregator) = &stream.shared_hamlet_ref {
                let at = Arc::as_ptr(aggregator) as *const () as usize;
                shared.entry(at).or_default().push(name.as_str());
            }
        }
        let mut units: FxHashMap<&str, Vec<&str>> = FxHashMap::default();
        for mut unit in shared.into_values().filter(|unit| unit.len() > 1) {
            unit.sort_unstable();
            for name in &unit {
                units.insert(*name, unit.clone());
            }
        }
        let mut names: Vec<&str> = self.streams.keys().map(String::as_str).collect();
        names.sort_unstable();
        let mut seen = FxHashSet::default();
        let mut post = Vec::with_capacity(names.len());
        for name in names {
            downstream_first(name, &self.streams, routes, &units, &mut seen, &mut post);
        }
        post.reverse();
        let order = breadth_first(&post, &self.streams, routes, &units);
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
        let count = order.len();
        let mut unit_start: Vec<usize> = (0..count).collect();
        let mut unit_end: Vec<usize> = (1..=count).collect();
        let mut start = 0;
        while start < count {
            let size = units.get(order[start]).map_or(1, Vec::len);
            let end = (start + size).min(count);
            unit_end[start] = end;
            for at in &mut unit_start[start..end] {
                *at = start;
            }
            start = end;
        }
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
            unit_start: unit_start.into_boxed_slice(),
            unit_end: unit_end.into_boxed_slice(),
            readers,
            inboxes: (0..count).map(|_| Vec::new()).collect(),
            out: Vec::new(),
            seq: 0,
            next: 0,
            behind: None,
        }
    }

    /// The first place of the next streams the end of the input takes,
    /// after those from `start`: the earliest given something after their
    /// turn, which then take their turn again, while a result can still
    /// pass through more streams; else the next in order. `rounds` counts
    /// the turns taken again.
    fn next_turn(&self, drain: &mut Drain, end: usize, rounds: &mut usize) -> usize {
        let Some(back) = drain.behind.take() else {
            return end;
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
        // A call dropped in a pass leaves the patterns holding: what they
        // hold comes at its time, and the hold ends with the end.
        let held = self.pass_hold == PassHold::On;
        let ran = self.drain_streams(&closers, &mut drain, inputs);
        emitted.extend(drain.output());
        if held && ran.is_ok() {
            self.set_in_pass(&closers, false);
            self.pass_hold = PassHold::Off;
        }
        ran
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
        let mut start = 0;
        while start < count {
            let end = drain.unit_end[start];
            if !taken[start] || drain.has_items(start, end) {
                taken[start] = true;
                drain.next = end;
                self.drain_unit(closers, drain, start, end, inputs)?;
            }
            start = self.next_turn(drain, end, &mut rounds);
        }
        Ok(())
    }

    /// The turn of the streams from `start` to `end`, which read as one:
    /// what each reads, in order, with what it has due before each, then
    /// what the end of the input closes in each.
    fn drain_unit(
        &mut self,
        closers: &[WindowCloser],
        drain: &mut Drain,
        start: usize,
        end: usize,
        inputs: &mut Inputs,
    ) -> Result<(), super::super::error::EngineError> {
        let max_chain_depth = self.max_chain_depth();
        let mut closed_before: Vec<Option<DateTime<Utc>>> = vec![None; end - start];
        for given in drain.take_inboxes(start, end) {
            let place = given.to;
            if given.depth >= max_chain_depth {
                continue;
            }
            if let Some(idx) = drain.closers[place] {
                let at = given.event.timestamp;
                let last = &mut closed_before[place - start];
                if !given.event.time_unreadable() && last.is_none_or(|last| last < at) {
                    *last = Some(at);
                    self.drain_close(&closers[idx], place, Due::Before(at), drain, inputs)?;
                }
            }
            self.drain_read(place, given, drain, inputs)?;
        }
        for place in start..end {
            if let Some(idx) = drain.closers[place] {
                self.drain_close(&closers[idx], place, Due::End, drain, inputs)?;
            }
        }
        Ok(())
    }

    /// The close times of the stream of `closer` that `due` calls for: the
    /// time its windows close at, the time its pattern completes at, and how
    /// far the matches a dropped call left held go.
    fn due_times(
        &mut self,
        closer: &WindowCloser,
        due: Due,
    ) -> Option<(DateTime<Utc>, Option<DateTime<Utc>>, DateTime<Utc>)> {
        match due {
            Due::Before(at) => Some((at, closer.absences.then_some(at), at)),
            Due::End => {
                let (wm, absences_at) = self.close_times::<false>(closer, CloseAt::EndOfInput)?;
                Some((wm, absences_at, DateTime::<Utc>::MAX_UTC))
            }
        }
    }

    /// Close in the stream of `closer`, at `place`, what `due` calls for:
    /// its pattern's matches, then its windows, each an input event of
    /// `inputs`.
    fn drain_close(
        &mut self,
        closer: &WindowCloser,
        place: usize,
        due: Due,
        drain: &mut Drain,
        inputs: &mut Inputs,
    ) -> Result<(), super::super::error::EngineError> {
        let Some((wm, absences_at, held_at)) = self.due_times(closer, due) else {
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
                self.drain_closed(place, name, run, input, drain)?;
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
                self.drain_closed(place, name, run, input, drain)?;
            }
            self.closes = closes;
            if !more {
                break;
            }
        }
        self.pass_closes += u64::from(closed);
        Ok(())
    }

    /// Run what a close took from the stream `name`, at `place`, through the
    /// rest of its pipeline, under the meter of its input event, `input`.
    fn drain_closed(
        &mut self,
        place: usize,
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
        self.give_result(result, routed, forwards, place, 1, input, drain);
        Ok(())
    }

    /// The stream at `place` reads `given`, under the meter of its input
    /// event, as it reads an input event.
    fn drain_read(
        &mut self,
        place: usize,
        given: Given,
        drain: &mut Drain,
        inputs: &mut Inputs,
    ) -> Result<(), super::super::error::EngineError> {
        let _input = inputs.lend(given.input);
        let name = drain.names[place].as_str();
        let Some(stream) = self.streams.get_mut(name) else {
            return Ok(());
        };
        if self.trace_collector.is_enabled() {
            self.trace_collector.record(TraceEntry::StreamMatched {
                stream_name: name.to_string(),
                event_type: given.event.event_type.to_string(),
            });
        }
        let routed = output_routed(&self.router, stream);
        let result = Self::process_stream_sync(stream, given.event, &self.functions, !routed)?;
        if self.trace_collector.is_enabled() {
            Self::record_trace_for_result(&mut self.trace_collector, name, stream, &result);
        }
        let forwards = stream.forwards_outputs;
        let depth = given.depth + 1;
        self.give_result(result, routed, forwards, place, depth, given.input, drain);
        Ok(())
    }

    /// What a stream at `place` gave on the synchronous path: what it emits
    /// to the output, with what a `.process()` or `.to()` stream that emits
    /// nothing outputs; and when a stream reads them (`routed`), its results
    /// to the streams that read them.
    #[allow(clippy::too_many_arguments)]
    fn give_result(
        &mut self,
        result: StreamProcessResult,
        routed: bool,
        forwards: bool,
        place: usize,
        depth: usize,
        input: InputId,
        drain: &mut Drain,
    ) {
        self.output_events_emitted += result.emitted_events.len() as u64;
        let has_emitted = !result.emitted_events.is_empty();
        for event in result.emitted_events {
            drain.emit(event, place, input);
        }
        if !has_emitted && forwards {
            self.output_events_emitted += result.output_events.len() as u64;
            for event in &result.output_events {
                drain.emit(Arc::clone(event), place, input);
            }
        } else {
            self.output_events_emitted += result.sink_events_sent;
        }
        if routed {
            for event in result.output_events {
                drain.give(event, place, depth, input);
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
        let held = self.pass_hold == PassHold::On;
        let mut inputs = Inputs::new(self.event_budget, 0);
        let ran = self
            .drain_streams_async(&closers, &mut drain, &mut inputs)
            .await;
        for (event, input) in drain.output() {
            let send = std::pin::pin!(self.send_output_shared_async(event));
            super::super::budget::lending(inputs.meter(input), send).await;
        }
        if held && ran.is_ok() {
            self.set_in_pass(&closers, false);
            self.pass_hold = PassHold::Off;
        }
        ran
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
        let mut start = 0;
        while start < count {
            let end = drain.unit_end[start];
            if !taken[start] || drain.has_items(start, end) {
                taken[start] = true;
                drain.next = end;
                self.drain_unit_async(closers, drain, start, end, inputs)
                    .await?;
            }
            start = self.next_turn(drain, end, &mut rounds);
        }
        Ok(())
    }

    /// [`Self::drain_unit`] on the async runtime (async-runtime only).
    async fn drain_unit_async(
        &mut self,
        closers: &[WindowCloser],
        drain: &mut Drain,
        start: usize,
        end: usize,
        inputs: &mut Inputs,
    ) -> Result<(), super::super::error::EngineError> {
        let max_chain_depth = self.max_chain_depth();
        let mut closed_before: Vec<Option<DateTime<Utc>>> = vec![None; end - start];
        for given in drain.take_inboxes(start, end) {
            let place = given.to;
            if given.depth >= max_chain_depth {
                warn!(
                    "an event of type {} went round a circle of streams the load could not see; \
                     stopped after {max_chain_depth} streams",
                    given.event.event_type
                );
                continue;
            }
            if let Some(idx) = drain.closers[place] {
                let at = given.event.timestamp;
                let last = &mut closed_before[place - start];
                if !given.event.time_unreadable() && last.is_none_or(|last| last < at) {
                    *last = Some(at);
                    self.drain_close_async(&closers[idx], place, Due::Before(at), drain, inputs)
                        .await?;
                }
            }
            let input = given.input;
            let read = std::pin::pin!(self.drain_read_async(place, given, drain));
            super::super::budget::lending(inputs.meter(input), read).await?;
        }
        for place in start..end {
            if let Some(idx) = drain.closers[place] {
                self.drain_close_async(&closers[idx], place, Due::End, drain, inputs)
                    .await?;
            }
        }
        Ok(())
    }

    /// [`Self::drain_close`] on the async runtime: each close an input event
    /// of `inputs`, whose meter is lent on each poll (async-runtime only).
    async fn drain_close_async(
        &mut self,
        closer: &WindowCloser,
        place: usize,
        due: Due,
        drain: &mut Drain,
        inputs: &mut Inputs,
    ) -> Result<(), super::super::error::EngineError> {
        let Some((wm, absences_at, held_at)) = self.due_times(closer, due) else {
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
                let closed =
                    std::pin::pin!(self.drain_closed_async(place, name, run, input, drain));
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
                let ran = std::pin::pin!(self.drain_closed_async(place, name, run, input, drain));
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
        place: usize,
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
        let forward_outputs = result.emitted_events.is_empty() && forwards;
        // What a close emits takes its output form at once, under the
        // close's meter, as a close on the clock sends it: the copy it
        // needs while the streams below hold the event is paid now.
        for event in &result.emitted_events {
            self.output_events_emitted += 1;
            if let Some(output) = self.output_form(event) {
                drain.emit(output, place, input);
            }
        }
        if forward_outputs {
            for output in &result.output_events {
                self.output_events_emitted += 1;
                if let Some(output) = self.output_form(output) {
                    drain.emit(output, place, input);
                }
            }
        } else {
            self.output_events_emitted += result.sink_events_sent;
        }
        for event in result.output_events {
            drain.give(event, place, 1, input);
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
        place: usize,
        given: Given,
        drain: &mut Drain,
    ) -> Result<(), super::super::error::EngineError> {
        let name = drain.names[place].as_str();
        let Some(stream) = self.streams.get_mut(name) else {
            return Ok(());
        };
        if self.trace_collector.is_enabled() {
            self.trace_collector.record(TraceEntry::StreamMatched {
                stream_name: name.to_string(),
                event_type: given.event.event_type.to_string(),
            });
        }
        let start = std::time::Instant::now();
        let result = Self::process_stream_with_functions(
            stream,
            given.event,
            &self.functions,
            self.sinks.cache(),
        )
        .await?;
        if self.trace_collector.is_enabled() {
            Self::record_trace_for_result(&mut self.trace_collector, name, stream, &result);
        }
        if let Some(ref m) = self.metrics {
            m.record_processing(name, start.elapsed().as_secs_f64());
        }
        let send_outputs = result.emitted_events.is_empty() && stream.forwards_outputs;
        if self.output_channel.is_some() {
            for event in result.emitted_events {
                self.output_events_emitted += 1;
                if let Some(ref m) = self.metrics {
                    m.record_output_event("pipeline", &event.event_type);
                }
                drain.emit(event, place, given.input);
            }
            if send_outputs {
                for output in &result.output_events {
                    self.output_events_emitted += 1;
                    if let Some(ref m) = self.metrics {
                        m.record_output_event("pipeline", &output.event_type);
                    }
                    drain.emit(Arc::clone(output), place, given.input);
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
        for event in result.output_events {
            drain.give(event, place, given.depth + 1, given.input);
        }
        Ok(())
    }
}
