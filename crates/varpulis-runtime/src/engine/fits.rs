//! Whether a program has the place of all that a snapshot holds.
//!
//! [`Engine::restore_checkpoint`] asks before it puts anything back, and
//! nothing refuses after it: a snapshot is put back whole, or the program is
//! as it was.
//!
//! What the program has no place for is refused, with what differs: the state
//! of a stream it does not have, a window of another length, a join by another
//! key, a match whose events do not lead where it says it is. So a rule that
//! holds something keeps its shape from the snapshot to the restore. One that
//! holds nothing can be removed or changed: the snapshot of the others is put
//! back, and it starts as a rule that is added does.
//!
//! What a snapshot does not name starts afresh, and one that says less, as
//! those of earlier versions do, is judged by what it says. A condition, a
//! `within` or a mode that changed refuses nothing: what was begun goes on
//! under those of the program, with what the former ones let in. A match that
//! holds an event which a condition after its pattern refuses is dropped once
//! it is back (`SaseEngine::judge_restored_runs`).
//!
//! Each part of the snapshot is taken apart by the names of its fields: a
//! field added to one does not compile until it says here what it needs of
//! the program.

use std::collections::{BTreeSet, HashMap, HashSet};

use chrono::Duration;
use varpulis_core::ast::JoinType;
use varpulis_core::validate::args::format_duration;

use super::types::{RuntimeOp, RuntimeSource, StreamDefinition, WindowType};
use super::Engine;
use crate::join::JoinBuffer;
use crate::persistence::{
    in_order, ClosureCheckpoint, EngineCheckpoint, HeldEvent, JoinCheckpoint, OrFamilyCheckpoint,
    PartitionedWindowCheckpoint, ReadAheadCheckpoint, RunCheckpoint, SaseCheckpoint,
    SerializableEvent, StackEntryCheckpoint, StepAheadCheckpoint, StoreError,
    StreamWaitingCheckpoint, UnmatchedCheckpoint, WaitingCheckpoint, WaitingItem, WaitingStart,
    WaitingTurn, WindowCheckpoint,
};
use crate::sase::{Held, HeldAhead, Paths, SaseEngine, Stands};

type Fits = Result<(), StoreError>;

/// Of the streams that a match comes through, how many the program may not
/// have: rules that held nothing when the snapshot was taken can be gone since.
const STREAMS_GONE: usize = 100;

fn unfit<T>(why: String) -> Result<T, StoreError> {
    Err(StoreError::Unfit(why))
}

/// `span` as VPL writes it. Snapshots hold it: the text of a length stays the
/// same from one version to the next.
fn duration_text(span: Duration) -> String {
    let ns = span.num_nanoseconds();
    format_duration(ns.map_or(u64::MAX, |ns| ns.unsigned_abs()))
}

/// Refuses the first of `parts`, by name, that does not fit and holds
/// something. Those that do not fit and hold nothing are taken out: the names
/// of their streams.
fn keep_what_fits<P>(
    parts: &mut HashMap<String, P>,
    holds_nothing: impl Fn(&str, &P) -> bool,
    fits: impl Fn(&str, &P) -> Fits,
) -> Result<BTreeSet<String>, StoreError> {
    let mut gone = BTreeSet::new();
    for (name, part) in in_order(parts) {
        if let Err(differs) = fits(name, part) {
            if !holds_nothing(name, part) {
                return Err(differs);
            }
            gone.insert(name.to_string());
        }
    }
    parts.retain(|name, _| !gone.contains(name));
    Ok(gone)
}

impl Engine {
    /// Refuses `cp`, which a restore is to put back whole, when it holds what
    /// the program has no place for. The part of a stream that differs and
    /// holds nothing is taken out of `cp`: the stream, if the program has it,
    /// starts as one that is added does. `written` is the version `cp` says it
    /// is of.
    pub(super) fn fit(&self, cp: &mut EngineCheckpoint, written: u32) -> Fits {
        if written > cp.version_needed() {
            return unfit(format!(
                "it is not whole: it is of version {written}, and holds nothing that version is \
                 for"
            ));
        }
        let EngineCheckpoint {
            version: _,
            window_states,
            sase_states,
            join_states,
            // The host's: a program changes none.
            variables: _,
            events_processed,
            output_events_emitted,
            // Times by type: those of a type nobody reads are left out.
            watermark_state: _,
            source_clocks: _,
            latest_event_time: _,
            latest_event_time_by_type: _,
            made_type_clocks: _,
            // No engine reads them.
            distinct_states: _,
            limit_states: _,
            source_offsets: _,
            // Schedules alone, which the host keeps: that of a timer the
            // program does not have, or has with another period, is left out.
            timers: _,
            events,
            waiting,
        } = cp;
        counted(&[*events_processed, *output_events_emitted])?;
        self.chains_fit(events)?;
        self.drop_runs_that_are_over(sase_states, events);
        for (name, pattern) in in_order(sase_states) {
            if let Some(ahead) = &pattern.read_ahead {
                let here = self.streams.get(name);
                let here = here.and_then(|stream| stream.sase_engine.as_ref());
                if !ahead_fits(ahead, pattern, here, events) {
                    return not_as_written(name, "had read ahead");
                }
            }
        }
        let pattern = |name: &str, pattern: &SaseCheckpoint| {
            let Some(here) = &self.stream_of(name)?.sase_engine else {
                return unfit(format!(
                    "it holds matches of the pattern of `{name}`, and `{name}` has no pattern in \
                     this program"
                ));
            };
            pattern_fits(name, here, pattern, events)
        };
        let join = |name: &str, join: &JoinCheckpoint| {
            let Some(here) = &self.stream_of(name)?.join_buffer else {
                return unfit(format!(
                    "it holds the events that the join `{name}` kept, and `{name}` joins nothing \
                     in this program"
                ));
            };
            join_fits(name, here, self.join_written(here), join, events)
        };
        let window = |name: &str, window: &WindowCheckpoint| {
            let stream = self.stream_of(name)?;
            window_fits(name, stream, Window::of(stream, self), window)
        };
        // The window behind a pattern holds the matches of that pattern, and
        // starts anew with it.
        let no_window_holds = |name: &str| {
            let window = window_states.get(name);
            window.is_none_or(WindowCheckpoint::holds_nothing)
        };
        let mut anew = keep_what_fits(
            sase_states,
            |name, pattern| pattern.holds_nothing() && no_window_holds(name),
            pattern,
        )?;
        anew.extend(keep_what_fits(
            join_states,
            |name, join| join.holds_nothing() && no_window_holds(name),
            join,
        )?);
        window_states.retain(|name, _| !anew.contains(name));
        let mut windows = keep_what_fits(window_states, |_, w| w.holds_nothing(), window)?;
        // What waits for the stream is for its pattern, or for its join.
        windows.retain(|name| !sase_states.contains_key(name) && !join_states.contains_key(name));
        anew.extend(windows);
        match waiting {
            Some(waiting) => self.waiting_fits(waiting, &anew, events),
            None => Ok(()),
        }
    }

    /// The window of `stream` as its program writes it, for a snapshot
    /// ([`WindowCheckpoint::shape`]): the text stays the same from one version
    /// to the next.
    pub(super) fn window_written(&self, stream: &StreamDefinition) -> Option<String> {
        Window::of(stream, self).map(|window| window.written())
    }

    /// `join` as its program writes it, for a snapshot
    /// ([`JoinCheckpoint::shape`]), a source that only filters with the type it
    /// reads: `join(Order, stream Paid = Payment)`. The text stays the same
    /// from one version to the next.
    pub(super) fn join_written(&self, join: &JoinBuffer) -> String {
        let kind = match join.join_type() {
            JoinType::Inner => "join",
            JoinType::Left => "left_join",
            JoinType::Right => "right_join",
            JoinType::Full => "full_join",
        };
        let sources = join.sources().iter();
        let sources = sources.map(|source| match self.type_behind(source) {
            Some(read) => format!("stream {source} = {read}"),
            None => source.clone(),
        });
        let window = join.window();
        let mut text = format!(
            "{kind}({}){}.window({}",
            sources.collect::<Vec<_>>().join(", "),
            on_written(join.sources(), |source| join.join_keys().get(source)),
            duration_text(window)
        );
        if join.lag() != window {
            text = format!("{text}, lag: {}", duration_text(join.lag()));
        }
        text.push(')');
        let late = join.reach() - window;
        if !late.is_zero() {
            text = format!("{text} with {} of lateness", duration_text(late));
        }
        text
    }

    /// Take out the runs of an earlier version that are over
    /// ([`Paths::is_over`]): like one that was cancelled, such a run needs no
    /// place. Those of a snapshot that says its layout are of this version.
    fn drop_runs_that_are_over(
        &self,
        patterns: &mut HashMap<String, SaseCheckpoint>,
        events: &[SerializableEvent],
    ) {
        for (name, pattern) in patterns {
            let here = self.streams.get(name);
            let Some(here) = here.and_then(|stream| stream.sase_engine.as_ref()) else {
                continue;
            };
            if pattern.layout.is_none() {
                let paths = here.paths();
                let goes_on = |run: &RunCheckpoint| {
                    let (held, stands) = stacked(run, events);
                    !paths.is_over(&held, stands)
                };
                pattern.active_runs.retain(goes_on);
                let partitions = pattern.partitioned_runs.values_mut();
                partitions.for_each(|runs| runs.retain(goes_on));
            }
        }
    }

    /// Refuses a match that comes through more streams than the program has, and
    /// [`STREAMS_GONE`] more. A match is of another stream than each match it is
    /// made of, and than those in them: the load lets no stream read itself
    /// through others. A program lets go of a match and of those in it one call
    /// inside another, and a snapshot changed by hand can chain any number.
    fn chains_fit(&self, events: &[SerializableEvent]) -> Fits {
        let here = self.streams.len();
        // An event comes after those it is made of.
        let mut through: Vec<usize> = Vec::with_capacity(events.len());
        for event in events {
            let made_of = event.steps.iter().flat_map(|step| &step.events);
            let most = made_of.map(|place| through[*place]).max().unwrap_or(0);
            let streams = most + usize::from(!event.steps.is_empty());
            if streams > here + STREAMS_GONE {
                return unfit(format!(
                    "a match of `{}` in it comes through {streams} streams, each reading the one \
                     before it, and this program has {here}",
                    event.event_type
                ));
            }
            through.push(streams);
        }
        Ok(())
    }

    fn stream_of(&self, name: &str) -> Result<&StreamDefinition, StoreError> {
        self.streams.get(name).map_or_else(
            || {
                unfit(format!(
                    "it holds the state of a stream `{name}`, which this program does not have"
                ))
            },
            Ok,
        )
    }

    /// What waits is given to the streams it waits for, each item in its
    /// turn, and nothing of it is left out. Where nothing waits for a stream,
    /// how far it had read is left out when nothing can wait for it, or when
    /// it starts `anew`.
    fn waiting_fits(
        &self,
        waiting: &mut WaitingCheckpoint,
        anew: &BTreeSet<String>,
        events: &[SerializableEvent],
    ) -> Fits {
        let WaitingCheckpoint {
            budgets,
            streams,
            // It stays at the last number there is, once there.
            numbers,
            // Clocks by type: those of a type nobody reads are left out.
            first_behind_ns: _,
            held,
            silence: _,
        } = waiting;
        let items = streams.values().map(|stream| stream.items.len());
        let held_here = (streams.len(), items.sum());
        let reads = self.turns.as_ref().map(|turns| turns.reads());
        let reads = reads.unwrap_or_default();
        let nothing_can_wait =
            |name: &String| anew.contains(name) || !reads.contains_key(name.as_str());
        streams.retain(|name, stream| !stream.items.is_empty() || !nothing_can_wait(name));
        // The numbers of a turn order the items of one instant. The stream
        // whose close gave one can be gone.
        let turns = |turn: &WaitingTurn| {
            let WaitingTurn {
                start,
                index: _,
                way: _,
                after,
                // Its lag is its own.
                late_ns: _,
            } = turn;
            let numbered = |start: &WaitingStart| {
                let WaitingStart {
                    due_ns: _,
                    closed_by: _,
                    number,
                } = start;
                *number <= *numbers
            };
            numbered(start) && after.as_ref().is_none_or(numbered)
        };
        let mut unspent = vec![true; budgets.len()];
        for (name, stream) in in_order(streams) {
            self.stream_of(name)?;
            let Some(types) = reads.get(name) else {
                return unfit(format!(
                    "it holds what `{name}` had yet to read, and nothing waits for `{name}` in \
                     this program"
                ));
            };
            let StreamWaitingCheckpoint {
                items,
                read_through_ns,
                // Those of the types its pattern waits for are put back.
                step_clocks_ns: _,
                stopped: _,
                read_last,
            } = stream;
            for item in items {
                let WaitingItem {
                    event,
                    budget,
                    turn,
                    refused_by,
                } = item;
                // `EngineCheckpoint::validate_and_migrate` refuses a place past
                // the end.
                unspent[*budget] = false;
                let event = &events[*event];
                if !types.contains(&event.event_type.as_str()) {
                    return unfit(format!(
                        "an event of type `{}` waits for `{name}` in it, and `{name}` reads none \
                         in this program",
                        event.event_type
                    ));
                }
                // Under another name, the filter would let the event through.
                let gone = |by: &&String| !self.streams.contains_key(by.as_str());
                if let Some(by) = refused_by.iter().find(gone) {
                    return unfit(format!(
                        "an event that waits for `{name}` in it came too late for `{by}`, which \
                         this program does not have"
                    ));
                }
                let already_read = event
                    .time()
                    .zip(*read_through_ns)
                    .is_some_and(|(at, ns)| at < chrono::DateTime::from_timestamp_nanos(ns));
                if already_read || !turns(turn) {
                    return not_as_written(name, "has yet to read");
                }
            }
            if !read_last.as_ref().is_none_or(turns) {
                return not_as_written(name, "has yet to read");
            }
        }
        let left_out = held.is_some_and(|held| held != held_here) || unspent.contains(&true);
        if left_out {
            return unfit(
                "it is not whole: some of the events that wait to be read in it wait for no \
                 stream"
                    .to_string(),
            );
        }
        // The clock of the type ends the stop, and that of one nobody reads
        // never moves.
        for stream in streams.values_mut() {
            (stream.stopped).take_if(|(ty, _)| self.router.get_routes(ty).is_none());
        }
        Ok(())
    }
}

/// `what` the stream `name` holds in the snapshot is as no engine writes it.
fn not_as_written(name: &str, what: &str) -> Fits {
    unfit(format!(
        "it was changed since it was taken: what `{name}` {what} is not as it was written"
    ))
}

/// Refuses a count that no engine reaches: one more would not hold in 64
/// bits.
fn counted(counts: &[u64]) -> Fits {
    match counts.iter().find(|count| **count > i64::MAX as u64) {
        Some(count) => unfit(format!(
            "it was changed since it was taken: it counts {count}, which no program reaches"
        )),
        None => Ok(()),
    }
}

/// The window of a stream.
struct Window<'a> {
    /// What it reads: the source of the stream, by its type where it only
    /// filters, as a step of a pattern reads it, or the matches of its
    /// pattern.
    of: String,
    key: Option<&'a str>,
    /// Between the parentheses of `.window()`.
    args: String,
    /// For a window of so many events: how many it holds at the most, and how
    /// many came since its last result, at the most.
    most: Option<(usize, usize)>,
}

impl<'a> Window<'a> {
    /// That of `stream`, if it holds one: the `.window()` of a join does not.
    fn of(stream: &'a StreamDefinition, engine: &Engine) -> Option<Self> {
        if stream.join_buffer.is_some() {
            return None;
        }
        let read = |name: &str| engine.type_behind(name).unwrap_or(name).to_string();
        let of = match &stream.source {
            _ if stream.sase_engine.is_some() => String::new(),
            RuntimeSource::EventType(name) | RuntimeSource::Stream(name) => read(name),
            RuntimeSource::Join(sources) => format!("join({})", sources.join(", ")),
            RuntimeSource::Merge(sources) => {
                let types = sources.iter().map(|source| read(&source.event_type));
                let mut types: Vec<String> = types.collect();
                types.sort_unstable();
                format!("merge({})", types.join(", "))
            }
            RuntimeSource::Timer(_) => "timer()".to_string(),
        };
        let time = |key, args| (key, args, None);
        let events = |key, size: usize| {
            let most = (size.saturating_sub(1), 0);
            (key, size.to_string(), Some(most))
        };
        let sliding_events = |key, size: usize, slide: usize| {
            let most = (size, size.max(slide).saturating_sub(1));
            (key, format!("{size}, sliding: {slide}"), Some(most))
        };
        let sliding = |size, slide| {
            let (size, slide) = (duration_text(size), duration_text(slide));
            format!("{size}, sliding: {slide}")
        };
        let session = |gap| format!("session: {}", duration_text(gap));
        let (key, args, most) = stream.operations.iter().find_map(|op| {
            Some(match op {
                RuntimeOp::Window(window) => match window {
                    WindowType::Tumbling(w) => time(None, duration_text(w.duration())),
                    WindowType::Sliding(w) => {
                        time(None, sliding(w.window_size(), w.slide_interval()))
                    }
                    WindowType::Session(w) => time(None, session(w.gap())),
                    WindowType::PartitionedTumbling(w) => {
                        time(Some(w.partition_key()), duration_text(w.duration()))
                    }
                    WindowType::PartitionedSliding(w) => time(
                        Some(w.partition_key()),
                        sliding(w.window_size(), w.slide_interval()),
                    ),
                    WindowType::PartitionedSession(w) => {
                        time(Some(w.partition_key()), session(w.gap()))
                    }
                    WindowType::Count(w) => events(None, w.size()),
                    WindowType::SlidingCount(w) => {
                        let (size, slide) = w.sizes();
                        sliding_events(None, size, slide)
                    }
                },
                RuntimeOp::PartitionedWindow(w) => events(Some(&*w.partition_key), w.window_size),
                RuntimeOp::PartitionedSlidingCountWindow(w) => {
                    sliding_events(Some(&*w.partition_key), w.window_size, w.slide_size)
                }
                _ => return None,
            })
        })?;
        Some(Self {
            of,
            key,
            args,
            most,
        })
    }

    /// As its program writes it: `Failed.partition_by(user).window(5m)`.
    fn written(&self) -> String {
        let key = self.key.map(|key| format!(".partition_by({key})"));
        let key = key.unwrap_or_default();
        format!("{}{key}.window({})", self.of, self.args)
    }
}

/// The `.on()` of a join of `sources`, each keyed by the `field` it has, in
/// the order of the sources: `.on(A.k == B.j and B.j == C.k)`, however the
/// program links them. A source without a field is left out, and nothing is
/// written for fewer than two.
fn on_written<'a>(sources: &[String], field: impl Fn(&str) -> Option<&'a String>) -> String {
    let keys = sources
        .iter()
        .filter_map(|source| Some(format!("{source}.{}", field(source)?)));
    let keys: Vec<String> = keys.collect();
    let links: Vec<String> = keys.windows(2).map(|link| link.join(" == ")).collect();
    if links.is_empty() {
        return String::new();
    }
    format!(".on({})", links.join(" and "))
}

/// `here`: the window of `stream`.
fn window_fits(
    name: &str,
    stream: &StreamDefinition,
    here: Option<Window<'_>>,
    window: &WindowCheckpoint,
) -> Fits {
    let WindowCheckpoint {
        events,
        partitions,
        since_emit,
        shape,
        window_start_ms: _,
        last_emit_ms: _,
        closed_through_ms: _,
        clock_ms: _,
        closed_through_ns: _,
        clock_ns: _,
        window_start_ns: _,
    } = window;
    let Some(here) = here else {
        // The `.window()` of a join has a clock alone, and says nothing.
        if shape.is_none() && window.holds_nothing() {
            return Ok(());
        }
        let here = match stream.join_buffer {
            Some(_) => "is a join",
            None => "has none",
        };
        return unfit(format!(
            "it holds the window of `{name}`, and `{name}` {here} in this program"
        ));
    };
    let written = here.written();
    if let Some(was) = shape.as_ref().filter(|was| **was != written) {
        return unfit(format!(
            "the window of `{name}` was `{was}` when it was taken, and is `{written}` in this \
             program"
        ));
    }
    // A window without a key takes the events of a snapshot that has none, and
    // so does one with a key, which counts them (`Partitioned::restore`).
    if here.key.is_none() && !partitions.is_empty() {
        return unfit(format!(
            "the window of `{name}` was one for each key when it was taken, and is `{written}` in \
             this program"
        ));
    }
    let Some((most, most_since)) = here.most else {
        return Ok(());
    };
    // That of a key which an older snapshot held as two can hold more, until
    // its next events ([`WindowCheckpoint::by_key`]).
    let by_key = here.key.is_some() && shape.is_some();
    let most = if by_key { usize::MAX } else { most };
    let each = partitions.values().map(|partition| {
        let PartitionedWindowCheckpoint {
            events,
            since_emit,
            key: _,
            window_start_ms: _,
            closed_through_ms: _,
            closed_through_ns: _,
            window_start_ns: _,
        } = partition;
        (events.len(), *since_emit)
    });
    let mut each = each.chain([(events.len(), *since_emit)]);
    match each.find(|(held, since)| *held > most || since.is_some_and(|s| s > most_since)) {
        Some((held, _)) if held > most => unfit(format!(
            "the window of `{name}` held {held} events when it was taken, and is `{written}` in \
             this program"
        )),
        Some(_) => not_as_written(name, "had counted in its window"),
        None => Ok(()),
    }
}

/// `written`: the join `here` as its program writes it. `events`: those of the
/// snapshot's list.
fn join_fits(
    name: &str,
    here: &JoinBuffer,
    written: String,
    join: &JoinCheckpoint,
    events: &[SerializableEvent],
) -> Fits {
    let JoinCheckpoint {
        buffers,
        sources,
        join_keys,
        window_duration_ms,
        // A source that it does not name takes the latest time of its events.
        source_latest_ns: _,
        shape,
        unmatched,
    } = join;
    // A join keeps no event without the key it reads: one by another key can
    // lack some that this program needs. A snapshot of v0.11.0 can leave the
    // key of a source out: the others say.
    let mut keys = here.join_keys().iter();
    let same_keys = keys.all(|(source, key)| join_keys.get(source).is_none_or(|was| was == key));
    let differs = match shape {
        Some(was) => (*was != written).then(|| was.clone()),
        None => {
            let window = Duration::try_milliseconds(*window_duration_ms).unwrap_or(Duration::MAX);
            let same = same_keys
                && sources[..] == *here.sources()
                && *window_duration_ms == here.window().num_milliseconds();
            (!same).then(|| {
                let on = on_written(sources, |source| join_keys.get(source));
                let sources = sources.join(", ");
                format!("join({sources}){on}.window({})", duration_text(window))
            })
        }
    };
    if let Some(was) = differs {
        return unfit(format!(
            "the join `{name}` was `{was}` when it was taken, and is `{written}` in this program"
        ));
    }
    let read = |source: &String| here.sources().contains(source);
    let held = buffers.values().flat_map(HashMap::values).flatten();
    let held = held.map(|(_, event)| event.place());
    let alone = unmatched.iter().map(|waiting| {
        let UnmatchedCheckpoint { source, event } = waiting;
        (source, *event)
    });
    // One that no date holds would be left out, and one of a source that waits
    // twice would come out once.
    let mut once = HashSet::new();
    let dated = |place: usize| events[place].time().is_some();
    let whole = held.into_iter().all(dated)
        && alone.clone().all(|(_, place)| dated(place))
        && alone.into_iter().all(|waiting| once.insert(waiting));
    if !same_keys || !whole || !buffers.keys().all(read) {
        return not_as_written(name, "had to join");
    }
    // An older snapshot does not say which kind of join it was.
    let gives_alone = |source: &String| {
        let at = here.sources().iter().position(|name| name == source);
        at.is_some_and(|at| here.keeps(at))
    };
    match unmatched
        .iter()
        .find(|waiting| !gives_alone(&waiting.source))
    {
        Some(waiting) => unfit(format!(
            "an event of `{}` waits in it to come out of the join `{name}` alone, and `{name}` \
             is `{written}` in this program",
            waiting.source
        )),
        None => Ok(()),
    }
}

/// `events`: those of the snapshot's list.
fn pattern_fits(
    name: &str,
    here: &SaseEngine,
    pattern: &SaseCheckpoint,
    events: &[SerializableEvent],
) -> Fits {
    let SaseCheckpoint {
        active_runs,
        partitioned_runs,
        layout,
        total_runs_created,
        total_runs_completed,
        total_runs_dropped,
        total_runs_evicted,
        total_steps_out_of_order,
        total_and_events_evicted,
        // Judged before, whether a match had begun or not (`ahead_fits`).
        read_ahead: _,
        // Where the runs are looked for, not what they are.
        run_index_on: _,
        indexed_partitions: _,
        watermark_ms: _,
        max_timestamp_ms: _,
        watermark_ns: _,
        max_timestamp_ns: _,
        // Always `None`.
        type_clocks_ms: _,
        type_clocks_ns: _,
    } = pattern;
    counted(&[
        *total_runs_created,
        *total_runs_completed,
        *total_runs_dropped,
        *total_runs_evicted,
        *total_steps_out_of_order,
        *total_and_events_evicted,
    ])?;
    if layout.is_some_and(|layout| layout != here.layout()) {
        return unfit(format!(
            "the pattern of `{name}` is built another way than when it was taken: a step, its \
             type, its alias or the key changed in the program, or the engine is another version"
        ));
    }
    let (runs_elsewhere, key) = match here.partition_by() {
        Some(key) => (!active_runs.is_empty(), format!("`{key}`")),
        None => (!partitioned_runs.is_empty(), "none".to_string()),
    };
    if runs_elsewhere {
        return unfit(format!(
            "the pattern of `{name}` had another key when it was taken, and has {key} in this \
             program"
        ));
    }
    let paths = here.paths();
    let partitions = in_order(partitioned_runs).into_values().flatten();
    if active_runs
        .iter()
        .chain(partitions)
        .all(|run| run_fits(&paths, run, events))
    {
        return Ok(());
    }
    unfit(format!(
        "the pattern of `{name}` is not the one that it was taken with: a match that had begun \
         has no place in it"
    ))
}

/// Whether the `pattern` of a snapshot can hold `ahead`, the events of the
/// snapshot's list being `events`: its own are in time order, each held for a step
/// or one that a match begun has in its `and`, and a step holds no more of them than
/// it has room for, in that order.
/// Where the pattern `here` is built so and holds events for its later steps,
/// each is of the type of its step. A pattern that holds none, or that is built
/// another way and has no match begun, leaves them out. Those that have completed a
/// match are among them, each said once.
fn ahead_fits(
    ahead: &ReadAheadCheckpoint,
    pattern: &SaseCheckpoint,
    here: Option<&SaseEngine>,
    events: &[SerializableEvent],
) -> bool {
    let ReadAheadCheckpoint {
        events: held,
        steps,
        given,
    } = ahead;
    let event_at = |at: usize| Some(&events[held.get(at)?.place()]);
    let times = (0..held.len()).map(|at| event_at(at)?.time());
    let times: Option<Vec<_>> = times.collect();
    let of_a_step = |step: &StepAheadCheckpoint, ty: Option<&str>| {
        let StepAheadCheckpoint { holds, cut_ns: _ } = step;
        let mut types = holds.iter().map(|at| Some(&*event_at(*at)?.event_type));
        holds.len() <= HeldAhead::A_STEP
            && holds.is_sorted_by(|one, next| one < next)
            && types.all(|of| of.is_some_and(|of| ty.is_none_or(|ty| of == ty)))
    };
    let here = here.filter(|here| pattern.layout == Some(here.layout()));
    let types = here.and_then(SaseEngine::read_ahead_types);
    let types = types.map_or_else(
        || vec![None; steps.len()],
        |types| types.into_iter().map(Some).collect(),
    );
    let places: BTreeSet<usize> = steps.iter().flat_map(|step| &step.holds).copied().collect();
    times.is_some_and(|times| times.is_sorted())
        && steps.len() == types.len()
        && steps
            .iter()
            .zip(types)
            .all(|(step, ty)| of_a_step(step, ty))
        && (places.len() == held.len() || the_others_are_of_ands(pattern, held, &places))
        && given.is_sorted_by(|one, next| one < next)
        && given.iter().all(|&at| at < held.len())
}

/// Whether each event of `held` that is at none of `places` is one that a match begun
/// in `pattern` has in its `and`.
fn the_others_are_of_ands(
    pattern: &SaseCheckpoint,
    held: &[HeldEvent],
    places: &BTreeSet<usize>,
) -> bool {
    let partitions = pattern.partitioned_runs.values().flatten();
    let runs = pattern.active_runs.iter().chain(partitions);
    let in_an_and = runs.filter(|run| run.and_completed.is_some());
    let of_ands: BTreeSet<usize> = in_an_and
        .flat_map(|run| {
            let taken = run.stack.iter().map(|entry| &entry.event);
            taken.chain(&run.and_waiting).map(HeldEvent::place)
        })
        .collect();
    let mut others = (0..).zip(held).filter(|(at, _)| !places.contains(at));
    others.all(|(_, event)| of_ands.contains(&event.place()))
}

/// The events that `run` took, those of the snapshot's list being `events`, and
/// where it says it is.
fn stacked<'a>(
    run: &'a RunCheckpoint,
    events: &'a [SerializableEvent],
) -> (Vec<Held<'a>>, Stands<'a>) {
    let held = run
        .stack
        .iter()
        .map(|StackEntryCheckpoint { event, alias }| Held {
            event_type: &events[event.place()].event_type,
            alias: alias.as_deref(),
            by_a_closure: None,
        });
    // One in which an event waits alone has none of its operands.
    let waits = (!run.and_waiting.is_empty()).then_some(&[][..]);
    let stands = Stands {
        state: run.current_state,
        operands: run.and_completed.as_deref().or(waits),
    };
    (held.collect(), stands)
}

/// Whether the pattern of `paths` can go on with `run`: what it says by number
/// is there, and its events, those of the snapshot's list being `events`, lead
/// where it is.
fn run_fits(paths: &Paths<'_>, run: &RunCheckpoint, events: &[SerializableEvent]) -> bool {
    let RunCheckpoint {
        current_state,
        stack,
        captured,
        kleene_events,
        closures,
        and_waiting,
        and_anchored,
        and_waits_for,
        and_before_forbidden,
        and_had_taken,
        and_closure_is_over,
        or_families,
        // Says where it is (`stacked`).
        and_completed: _,
        // The key of its partition; what it watches is its step's, and so is what it holds
        // of its trend.
        partition_key: _,
        invalidated: _,
        pending_negation_count: _,
        in_a_trend: _,
        // Its times are its own.
        event_time_started_at_ms: _,
        event_time_deadline_ms: _,
        deadline_ms: _,
        started_at_ms: _,
        started_at_ns: _,
        latest_event_ns: _,
        and_after_ns: _,
        earliest_event_ns: _,
        forbidden_let_pass_ns: _,
        absences_from_ns: _,
        event_time_within_ns: _,
        event_time_started_at_ns: _,
        event_time_deadline_ns: _,
        late_ns: _,
    } = run;
    let type_of = |event: &HeldEvent| &*events[event.place()].event_type;
    let (held, stands) = stacked(run, events);
    if !paths.lead(&held, stands) {
        return false;
    }

    let under = |alias: &str| held.iter().rfind(|held| held.alias == Some(alias));
    let captured_fits = captured
        .iter()
        .all(|(alias, event)| under(alias).is_some_and(|held| held.event_type == type_of(event)))
        // An alias of two steps can have lost its first event.
        && (held.iter().filter_map(|held| held.alias))
            .all(|alias| captured.contains_key(alias) || paths.steps_under(alias) > 1);

    // Each lists its first event at the least, of those that the stack has
    // under its alias, in their order.
    let closures_fit = closures.iter().all(|closure| {
        let ClosureCheckpoint {
            alias,
            events,
            truncated: _,
            gone,
        } = closure;
        let of_it = stack.iter().filter(|entry| entry.alias == *alias);
        let mut of_it = of_it.map(|entry| entry.event.place());
        // In order, and of the events listed.
        let gone_fit = gone.is_sorted_by(|one, next| one < next)
            && gone
                .last()
                .is_none_or(|&last| (last as usize) < events.len());
        gone_fit
            && alias
                .as_deref()
                .is_some_and(|alias| paths.is_closure(alias))
            && !events.is_empty()
            && events
                .iter()
                .all(|event| of_it.any(|place| place == event.place()))
    });
    // Each is there once, whatever its alias.
    let once = (1..closures.len()).all(|at| {
        let before = &closures[..at];
        before.iter().all(|one| one.alias != closures[at].alias)
    });
    // An older snapshot does not say whose its events are, and has them alone.
    let closures_fit = closures_fit && once && (closures.is_empty() || kleene_events.is_none());

    let waiting_fits = and_waits_for.len() <= and_waiting.len()
        && (!*and_anchored || !and_waiting.is_empty())
        && and_before_forbidden.is_none_or(|before| (1..=and_waiting.len()).contains(&before))
        && and_waiting.iter().enumerate().all(|(at, event)| {
            let operands = and_waits_for.get(at).map_or(&[][..], Vec::as_slice);
            paths.wait(*current_state, type_of(event), operands)
        });
    // Of the first events that wait, in their order: how many a closure had taken by then, not
    // all for the last of these, and one of its events.
    let and_had_taken = and_had_taken.as_deref().unwrap_or_default();
    let of_a_closure = |closure: &ClosureCheckpoint| {
        let all = closure
            .truncated
            .saturating_add(closure.events.len() as u32);
        let mut past = and_had_taken.iter().filter_map(|had| had.past.as_ref());
        and_had_taken
            .iter()
            .all(|had| (1..=all).contains(&had.count))
            && and_had_taken.last().is_some_and(|had| had.count < all)
            && closure
                .events
                .first()
                .is_some_and(|first| past.all(|event| type_of(event) == type_of(first)))
    };
    let had_fits = and_had_taken.len() <= and_waiting.len()
        && (and_had_taken.is_empty() || closures.iter().any(of_a_closure));
    // The closure is the last that it took an event in: no operand has one.
    let is_the_last = |closure: &ClosureCheckpoint| {
        let last = stack.last().map(|entry| &entry.alias);
        last == Some(&closure.alias)
    };
    let over_fits =
        !and_closure_is_over || (!and_waiting.is_empty() && closures.iter().any(is_the_last));

    let families_fit = or_families.iter().all(|membership| {
        let OrFamilyCheckpoint {
            group,
            family,
            forked,
            rank,
            way,
        } = membership;
        let numbered = |number: u64| i64::try_from(number).is_ok();
        numbered(*family)
            && way.is_none_or(numbered)
            && paths.has_alternatives(*group, forked, *rank)
    });
    captured_fits && closures_fit && waiting_fits && had_fits && over_fits && families_fit
}
