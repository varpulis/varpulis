//! The streams in turns, each reading what it is given in time order.
//!
//! What a stream reads is an input event, or a result of a stream above it.
//! Both have a place in time, and the order a stream reads them in can change
//! what it gives. The streams take their turns upstream first
//! ([`Engine::upstream_first`]): the streams that read the types a stream's
//! results carry come after it ([`StreamDefinition::carries`]), and the load
//! refuses a circle among them (E042). Each stream in turn:
//!
//! - reads what waits in its inbox, in time order, and at one instant in the
//!   order of [`Turn`]. Before each item, it closes what it has due before
//!   that item's time: the waits of its pattern whose deadline that time has
//!   passed, then its windows that end by it. An item completes no wait
//!   itself, as in a pass (`pass`);
//! - then closes what else is due in it;
//! - and what it gives goes to the inboxes of the streams that read it, and
//!   to the output, in the order it gives it ([`Turns::output`]).
//!
//! # At the end of the input
//!
//! Nothing more comes, so a stream can read all it will ever read before it
//! gives anything, and closes everything the end closes in it: every window,
//! and every wait whose deadline the latest time its stream read has passed,
//! the results it read at the end included ([`Engine::end_of_waits`]). A
//! program that never waits (below) has its turns made for that call.
//!
//! # While events come
//!
//! A stream *holds* an open window, or a wait that time completes: it can
//! give a result without reading anything more, and *owes* it from the
//! earliest time that result can have ([`owed`]). The *horizon* of a stream is
//! the least of what the streams above it owe, directly or through others,
//! each later by what the streams on the way add ([`Seat::lift`]). A stream
//! reads an item once its horizon is not before it, for nothing that comes
//! before the item can still be given; until then the item waits. It closes
//! no further than its horizon, nor than what it has not read: an event is
//! not late for having waited.
//!
//! What only an event can turn into a result holds nothing: a run that waits
//! for a step, a count window, a join. Nor does what nothing bounds, a
//! session window whose events go on: the streams below take those events as
//! they come. The input events keep their order among themselves, and an
//! event that comes behind its time is read as it comes.
//!
//! A program has turns while events come when the order can change what one
//! of its streams gives ([`order_matters`]), and what this stream reads can
//! come out of order ([`Comes::mixed`]): what a stream above holds, and
//! events or other results by another way; or the events that a window per
//! key passes on, one key after another. The load makes them
//! ([`Engine::turns`]): each input event goes to the inboxes of the streams
//! that read it, and every stream takes its turn. The other programs, a
//! chain of aggregated windows for one, have nothing to wait for, and run
//! each event at once, after a pass.
//!
//! A stream keeps at most [`Engine::set_max_waiting`] items waiting. Past
//! them it stops waiting: it reads all it has and each item as it comes,
//! until the clock of the type it waited for moves.
//!
//! What waits is in a snapshot, with what is left of the budget of the input
//! event it comes from: that event is not done while something of it waits.

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use rustc_hash::FxHashMap;
use tracing::warn;
use varpulis_core::time_range;

use super::super::budget::{EvalBudget, InputId, Inputs, Meter};
use super::super::error::EngineError;
use super::super::output::Outgoing;
use super::super::types::{RuntimeOp, StreamDefinition, StreamProcessResult, Waiting, WindowType};
use super::{
    before, came_late_for, gate, output_routed, pass, step_times, Below, Emitted, Engine, Lateness,
    StepTimes, WindowCloser,
};
use crate::event::{Event, SharedEvent};
use crate::persistence::{
    SerializableEvent, StreamWaitingCheckpoint, WaitingCheckpoint, WaitingItem, WaitingStart,
    WaitingTurn,
};
use crate::window::WindowEnd;

/// Where an item comes among those of its instant: what an input event is or
/// gives, then one close after another, and what each gives breadth first
/// through the streams below.
///
/// The close due first comes first, as the clock gives them, and at one
/// instant those of a stream come after those of the streams above it, then
/// as the program declares the streams. What a window passes on comes once
/// the window closes, and so do the waits of a stream that has read it.
#[derive(Clone)]
struct Turn {
    /// When the close it comes from is due (the last instant of the window,
    /// the deadline of the wait), or the input event's place in time. The
    /// item itself can be dated later (a batch completes a match with an
    /// event read before it) or earlier (a window's events that go on).
    due: DateTime<Utc>,
    /// The input event or the close it comes from: 0, or one more than the
    /// place of the stream that closed; and its number in all that the turns
    /// took in and closed.
    from: (usize, u64),
    /// The place, in what the close gave, of the result this one is or comes
    /// from.
    index: usize,
    /// How many streams it passed through from there.
    passed: usize,
    /// Its passage through each of them, the last first.
    way: Option<Arc<Step>>,
    /// What it comes out with where that is not `due` and `from`: a stream it
    /// passed through had read something that comes out later, and what a
    /// stream gives comes out in the order it gives it.
    after: Option<(DateTime<Utc>, (usize, u64))>,
}

/// The passage of an item through a stream, on its way from a close.
struct Step {
    /// The place of the stream among those that read the same type, and that
    /// of the result in what the stream gave.
    at: (usize, usize),
    /// The step before this one, if any: all that a stream gives from one
    /// item shares the way of that item.
    before: Option<Arc<Self>>,
}

impl Drop for Step {
    /// One step after another: a way is as long as a chain of streams.
    fn drop(&mut self) {
        let mut before = self.before.take();
        while let Some(mut step) = before.and_then(Arc::into_inner) {
            before = step.before.take();
        }
    }
}

impl Turn {
    /// When it comes out of a live run, and with which close or input event.
    fn out(&self) -> (DateTime<Utc>, (usize, u64)) {
        self.after.unwrap_or((self.due, self.from))
    }

    /// Which of two results comes out of a live run first.
    fn out_order(&self, other: &Self) -> Ordering {
        (self.out().cmp(&other.out())).then_with(|| self.order(other))
    }

    /// Which of two turns comes first.
    fn order(&self, other: &Self) -> Ordering {
        let start = |turn: &Self| (turn.due, turn.from, turn.passed, turn.index);
        let mut order = start(self).cmp(&start(other));
        if order.is_ne() {
            return order;
        }
        // As many steps each: the first where they part decides. Read back
        // from the last, up to the one they share.
        let (mut way, mut other) = (&self.way, &other.way);
        while let (Some(one), Some(two)) = (way, other) {
            if Arc::ptr_eq(one, two) {
                break;
            }
            order = one.at.cmp(&two.at).then(order);
            (way, other) = (&one.before, &two.before);
        }
        order
    }

    /// That of the close numbered `number` of the stream at `place`.
    const fn of_close(due: DateTime<Utc>, place: usize, number: u64) -> Self {
        Self {
            due,
            from: (place + 1, number),
            index: 0,
            passed: 0,
            way: None,
            after: None,
        }
    }

    /// For a snapshot, the streams in the places of `seats`.
    fn saved(&self, seats: &[Seat]) -> WaitingTurn {
        let start = |(due, (from, number)): (DateTime<Utc>, (usize, u64))| WaitingStart {
            due_ns: time_range::nanos(due),
            closed_by: from.checked_sub(1).map(|at| seats[at].name.clone()),
            number,
        };
        let way = std::iter::successors(self.way.as_ref(), |step| step.before.as_ref());
        WaitingTurn {
            start: start((self.due, self.from)),
            index: self.index,
            way: way.map(|step| step.at).collect(),
            after: self.after.map(start),
        }
    }

    /// From a snapshot, each stream in its place of `places`.
    fn restored(saved: &WaitingTurn, places: &FxHashMap<String, usize>) -> Self {
        let start = |start: &WaitingStart| {
            let place = start.closed_by.as_ref().and_then(|by| places.get(by));
            let from = place.map_or(0, |place| place + 1);
            let due = DateTime::from_timestamp_nanos(start.due_ns);
            (due, (from, start.number))
        };
        let step = |before, at: &(usize, usize)| Some(Arc::new(Step { at: *at, before }));
        let (due, from) = start(&saved.start);
        Self {
            due,
            from,
            index: saved.index,
            passed: saved.way.len(),
            way: saved.way.iter().rev().fold(None, step),
            after: saved.after.as_ref().map(start),
        }
    }
}

/// What a stream has to read: an input event, or a result.
struct Given {
    event: SharedEvent,
    /// Its place in time: its own, but for an input event dated before one
    /// that came before it and still waits, which it stays behind.
    at: DateTime<Utc>,
    turn: Turn,
    /// The place of the stream it goes to among those that read its type.
    reader: usize,
    /// The input event it comes from: itself, the close that gave it, or what
    /// gave the item a stream read to give it.
    input: InputId,
}

impl Given {
    /// The order a stream reads its items in.
    fn order(&self, other: &Self) -> Ordering {
        (self.at.cmp(&other.at)).then_with(|| self.turn.order(&other.turn))
    }

    /// Whether nothing owed from `horizon` on can come before it.
    fn is_read_by(&self, horizon: Option<Owed>) -> bool {
        horizon.is_none_or(|owed| {
            (self.at, self.turn.due, self.turn.from.0) <= (owed.at, owed.due, owed.from)
        })
    }
}

/// The items a stream has not read.
#[derive(Default)]
struct Inbox {
    /// The input events, in the order they came.
    events: VecDeque<Given>,
    /// The results of streams, in order.
    results: VecDeque<Given>,
    /// Those given since the stream's last turn.
    given: Vec<Given>,
    /// The times of `events`, but for those that a later one is before.
    oldest: VecDeque<DateTime<Utc>>,
}

impl Inbox {
    fn len(&self) -> usize {
        self.events.len() + self.results.len() + self.given.len()
    }

    /// The input event of `given` comes last, and no earlier than the one
    /// before it.
    fn take_event(&mut self, mut given: Given) {
        if let Some(last) = self.events.back() {
            given.at = given.at.max(last.at);
            given.turn.due = given.at;
        }
        let own = given.event.timestamp;
        while self.oldest.back().is_some_and(|last| *last > own) {
            self.oldest.pop_back();
        }
        self.oldest.push_back(own);
        self.events.push_back(given);
    }

    /// Put what was given since the last turn in its place among the results.
    fn sort(&mut self) {
        if self.given.is_empty() {
            return;
        }
        let given = std::mem::take(&mut self.given);
        if self.results.is_empty() {
            self.results = given.into();
            self.results.make_contiguous().sort_by(Given::order);
        } else if given.len() > self.results.len() / 8 {
            self.results.extend(given);
            self.results.make_contiguous().sort_by(Given::order);
        } else {
            for given in given {
                let at = self
                    .results
                    .partition_point(|other| other.order(&given).is_lt());
                self.results.insert(at, given);
            }
        }
    }

    /// Whether an input event is what the stream reads next.
    fn event_is_next(&self) -> bool {
        match (self.events.front(), self.results.front()) {
            (Some(event), Some(result)) => event.order(result).is_lt(),
            (event, _) => event.is_some(),
        }
    }

    /// What the stream reads next.
    fn next(&self) -> Option<&Given> {
        if self.event_is_next() {
            self.events.front()
        } else {
            self.results.front()
        }
    }

    fn take_next(&mut self) -> Option<Given> {
        if !self.event_is_next() {
            return self.results.pop_front();
        }
        let given = self.events.pop_front()?;
        if self.oldest.front() == Some(&given.event.timestamp) {
            self.oldest.pop_front();
        }
        Some(given)
    }

    /// The earliest time of an item in it.
    fn oldest(&self) -> Option<DateTime<Utc>> {
        let result = self.results.front().map(|given| given.at);
        self.oldest.front().copied().into_iter().chain(result).min()
    }
}

/// What a stream gives results from, and the input event it is part of.
pub(super) struct Source {
    what: What,
    input: InputId,
}

/// What a [`Source`] is.
enum What {
    /// A close, by its number: of the window whose last instant this is or,
    /// without one, of waits, each due at the time of its match.
    Close(u64, Option<DateTime<Utc>>),
    /// An item read: its turn, and the place of the stream among those that
    /// read it.
    Read(Turn, usize),
}

/// The earliest that something not given yet can come, in the order of
/// [`Given`]: no item before it is still to be given.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Owed {
    at: DateTime<Utc>,
    /// [`Turn::due`].
    due: DateTime<Utc>,
    /// As in [`Turn::from`].
    from: usize,
    /// The place of the stream that holds it.
    by: usize,
}

/// How far the clocks of a pattern's steps had come for it when something it
/// had yet to read began to wait, in its inbox or in one above it: they stay
/// no further than what it has read, and go back for nothing
/// ([`crate::sase::StepClocks`]).
pub(super) struct Seen {
    steps: Box<[Option<DateTime<Utc>>]>,
    /// It has read all that came in dated before this time.
    through: DateTime<Utc>,
}

impl Seen {
    /// The clock of the `step`th type the pattern waits for, at the least.
    pub(super) fn of(&self, step: usize) -> Option<DateTime<Utc>> {
        self.steps.get(step).copied().flatten()
    }

    pub(super) const fn through(&self) -> DateTime<Utc> {
        self.through
    }
}

/// The type a stream waited for as it stopped waiting, with its clock then.
type Stopped = (String, Option<DateTime<Utc>>);

/// A stream among those that take turns.
struct Seat {
    name: String,
    /// The place of its close in close order
    /// ([`Engine::window_close_order`]), for a stream that holds a time
    /// window or an absence.
    closer: Option<usize>,
    /// The places of the streams whose results it reads.
    above: Vec<usize>,
    /// How much later than what it reads it dates what it gives, at the
    /// least: the size of a tumbling window, the gap of a session window,
    /// whose events feed an `.aggregate()`; nothing otherwise
    /// ([`pass::opens_after`]).
    lift: Duration,
    /// Whether an item can wait for it: the order can change what it gives,
    /// and a stream above it holds something.
    waits: bool,
    /// Below a stream that gives events any distance behind its clock
    /// ([`super::gives_undated`]).
    undated: bool,
    inbox: Inbox,
    /// The earliest it can still give something from what it holds and what
    /// can still reach it, as its last turn left it.
    gives_from: Option<Owed>,
    /// Something it has yet to read waits, in its inbox or in one above.
    behind: bool,
    /// While it is behind, when it waits.
    seen: Option<Seen>,
    /// Once as many items as may waited: it waits no more.
    stopped: Option<Stopped>,
    /// The latest place in time of an item it read.
    read_through: DateTime<Utc>,
    /// The turn of what it has read or closed last, while that comes out
    /// after its own time, below a window whose events go on. `None` once
    /// nothing it gives can come out before.
    read_last: Option<Turn>,
}

/// The streams in the order they take their turns in, and what they give one
/// another.
pub(crate) struct Turns {
    /// Each stream by its place, upstream first.
    seats: Vec<Seat>,
    /// The places of the streams that read each type, in route order.
    readers: FxHashMap<String, Box<[usize]>>,
    /// What goes out, with its turn and its input event.
    out: Vec<(Outgoing, Turn, InputId)>,
    /// How many input events the turns took in and closes they did.
    count: u64,
    /// The place of the stream whose turn it is.
    now: usize,
    /// Whether the streams take turns while events come: one of them has
    /// something to wait for.
    pub(super) lasting: bool,
    /// No more input comes: these are the turns of its end.
    pub(super) end: bool,
    /// What each input event that something waiting comes from has left.
    inputs: Inputs,
    /// The items read before what was due before them
    /// ([`super::super::LossCounters::events_read_early`]).
    pub(in super::super) read_early: u64,
    /// The latest time of an input event, while each came at the time of the
    /// one before it or later.
    in_order: Option<DateTime<Utc>>,
}

impl Turns {
    /// The next close of the stream whose turn it is, of the window that
    /// `ended` or of waits, as an input event of its own, `input`.
    pub(super) fn close(&mut self, ended: Option<WindowEnd>, input: InputId) -> Source {
        self.count += 1;
        if let Some(last) = &mut self.seats[self.now].read_last {
            *last = Turn::of_close(last.out().0, self.now, self.count);
        }
        let what = What::Close(self.count, ended.map(WindowEnd::last_instant));
        Source { what, input }
    }

    /// The turn of `event`, the one at `index` of those `source` gave.
    fn turn_of(&self, event: &Event, index: usize, source: &Source) -> Turn {
        match &source.what {
            What::Close(number, ended) => {
                let due = ended.unwrap_or(event.timestamp);
                let last = self.seats[self.now].read_last.as_ref();
                let due = last.map_or(due, |last| last.out().0.max(due));
                Turn {
                    index,
                    ..Turn::of_close(due, self.now, *number)
                }
            }
            What::Read(turn, reader) => Turn {
                passed: turn.passed + 1,
                way: Some(Arc::new(Step {
                    at: (*reader, index),
                    before: turn.way.clone(),
                })),
                ..turn.clone()
            },
        }
    }

    /// An input event, `input`, to the inboxes of the streams that read it,
    /// but those it came too late for.
    pub(super) fn take_event(
        &mut self,
        event: &SharedEvent,
        late_for: Option<&[String]>,
        input: InputId,
    ) {
        self.count += 1;
        let at = event.timestamp;
        self.in_order = self.in_order.filter(|last| *last <= at).map(|_| at);
        let Some(readers) = self.readers.get(&*event.event_type) else {
            return;
        };
        for (reader, &place) in readers.iter().enumerate() {
            let seat = &mut self.seats[place];
            if came_late_for(late_for, &seat.name) {
                continue;
            }
            seat.inbox.take_event(Given {
                event: Arc::clone(event),
                at,
                turn: Turn {
                    due: at,
                    from: (0, self.count),
                    index: 0,
                    passed: 0,
                    way: None,
                    after: None,
                },
                reader,
                input,
            });
        }
    }

    /// The event of `given`, which the stream whose turn it is reads, and
    /// the source of what the stream gives as it does.
    fn read(&mut self, given: Given) -> (SharedEvent, Source) {
        let seat = &mut self.seats[self.now];
        let mut turn = given.turn;
        let last = seat.read_last.take();
        let later = last.filter(|last| last.out().0 > given.at && turn.out_order(last).is_lt());
        if let Some(last) = later {
            self.count += 1;
            turn.after = Some((last.out().0, (self.now + 1, self.count)));
        }
        if seat.waits && turn.out().0 > given.at {
            seat.read_last = Some(turn.clone());
        }
        let any_order = !seat.waits || seat.undated || self.in_order.is_none();
        debug_assert!(
            any_order || given.at >= seat.read_through,
            "'{}' reads an item of {} once it has read one of {}",
            seat.name,
            given.at,
            seat.read_through
        );
        seat.read_through = seat.read_through.max(given.at);
        let what = What::Read(turn, given.reader);
        let input = given.input;
        (given.event, Source { what, input })
    }

    /// `event`, the result at `index` of those `source` gave, to every
    /// stream that reads its type: each comes after the stream that gave it,
    /// whose results carry no type but those the load saw
    /// ([`StreamDefinition::carries`]).
    fn give(&mut self, event: &SharedEvent, index: usize, source: &Source) {
        if !self.readers.contains_key(&*event.event_type) {
            return;
        }
        let turn = self.turn_of(event, index, source);
        for (reader, &place) in self.readers[&*event.event_type].iter().enumerate() {
            debug_assert!(place > self.now, "a stream reads what comes after it");
            self.seats[place].inbox.given.push(Given {
                event: Arc::clone(event),
                at: event.timestamp,
                turn: turn.clone(),
                reader,
                input: source.input,
            });
        }
    }

    /// `given`, the event at `index` of those `source` gave the host, to the
    /// output.
    fn emit(&mut self, given: Outgoing, index: usize, source: &Source) {
        let turn = self.turn_of(given.event(), index, source);
        self.out.push((given, turn, source.input));
    }

    /// What goes out: in a live run in the order of the clock, as a pass
    /// gives it ([`Turn::out_order`]), at the end of the input in time order.
    fn output(&mut self) -> Vec<Emitted> {
        if self.end {
            let at = |given: &Outgoing| given.event().timestamp;
            self.out.sort_by(|(a, a_turn, _), (b, b_turn, _)| {
                at(a).cmp(&at(b)).then_with(|| a_turn.order(b_turn))
            });
        } else {
            self.out.sort_by(|(_, a, _), (_, b, _)| a.out_order(b));
        }
        let out = self.out.drain(..);
        out.map(|(given, _, input)| (given, input)).collect()
    }

    /// The horizon of the stream at `place`, once those above it have taken
    /// their turns: none at the end of the input.
    fn horizon(&self, place: usize) -> Option<Owed> {
        let above = self.seats[place].above.iter().filter(|_| !self.end);
        above
            .filter_map(|&above| self.seats[above].gives_from)
            .min()
    }

    /// How far the clocks of the steps of the stream `name` have come for it
    /// when something it has yet to read waits.
    pub(super) fn seen_by(&self, name: &str) -> Option<&Seen> {
        let seat = self.seats.iter().find(|seat| seat.name == name)?;
        seat.seen.as_ref()
    }

    /// Let the clocks of the steps go back, as the clock of a type does once
    /// ([`Engine::start_clock`]): the runs they had passed have ended.
    pub(super) fn let_clocks_go_back(&mut self) {
        for seen in self.seats.iter_mut().filter_map(|seat| seat.seen.as_mut()) {
            seen.steps.fill(None);
        }
    }

    /// The clocks move by themselves from here on: they pass what an event
    /// in order has yet to bring.
    pub(super) fn forget_the_order(&mut self) {
        self.in_order = None;
    }

    /// What waits, for a snapshot, and what a stream keeps of the order it
    /// reads in: `None` while there is neither.
    pub(in super::super) fn checkpoint(
        &self,
        streams: &FxHashMap<String, StreamDefinition>,
    ) -> Option<WaitingCheckpoint> {
        let mut saved = WaitingCheckpoint {
            numbers: self.count,
            ..WaitingCheckpoint::default()
        };
        // The place of each event and of each input event in the snapshot.
        let mut events: FxHashMap<*const Event, usize> = FxHashMap::default();
        let mut inputs: FxHashMap<InputId, usize> = FxHashMap::default();
        for seat in &self.seats {
            let inbox = &seat.inbox;
            if inbox.len() == 0
                && seat.seen.is_none()
                && seat.stopped.is_none()
                && seat.read_last.is_none()
            {
                continue;
            }
            let items = (inbox.events.iter())
                .chain(&inbox.results)
                .chain(&inbox.given);
            let items = items.map(|given| {
                let event = Arc::as_ptr(&given.event);
                let event = *events.entry(event).or_insert_with(|| {
                    saved.events.push(SerializableEvent::from(&*given.event));
                    saved.events.len() - 1
                });
                let budget = *inputs.entry(given.input).or_insert_with(|| {
                    saved.budgets.push(self.inputs.left(given.input).left());
                    saved.budgets.len() - 1
                });
                WaitingItem {
                    event,
                    budget,
                    at_ns: time_range::nanos(given.at),
                    turn: given.turn.saved(&self.seats),
                }
            });
            let sase = streams.get(&seat.name).and_then(|s| s.sase_engine.as_ref());
            let types = sase.map_or(&[][..], crate::sase::SaseEngine::step_types);
            let steps = seat
                .seen
                .iter()
                .flat_map(|seen| types.iter().zip(&*seen.steps));
            let steps = steps.filter_map(|(ty, at)| Some((ty.to_string(), (*at)?)));
            let stopped = seat.stopped.as_ref();
            let stream = StreamWaitingCheckpoint {
                items: items.collect(),
                read_through_ns: (seat.seen.as_ref()).map(|seen| time_range::nanos(seen.through)),
                step_clocks_ns: steps.map(|(ty, at)| (ty, time_range::nanos(at))).collect(),
                stopped: stopped.map(|(ty, at)| (ty.clone(), at.map(time_range::nanos))),
                read_last: seat.read_last.as_ref().map(|turn| turn.saved(&self.seats)),
            };
            saved.streams.insert(seat.name.clone(), stream);
        }
        (!saved.streams.is_empty()).then_some(saved)
    }

    /// Nothing waits but what `saved` holds: each of its input events has
    /// what it had left of its `budget`.
    pub(in super::super) fn restore(
        &mut self,
        saved: Option<&WaitingCheckpoint>,
        streams: &FxHashMap<String, StreamDefinition>,
        budget: EvalBudget,
    ) {
        self.count = saved.map_or(0, |saved| saved.numbers);
        self.in_order = None;
        self.inputs.clear();
        for seat in &mut self.seats {
            seat.inbox = Inbox::default();
            seat.gives_from = None;
            seat.behind = false;
            seat.seen = None;
            seat.stopped = None;
            seat.read_last = None;
        }
        let Some(saved) = saved else {
            return;
        };
        for left in &saved.budgets {
            self.inputs.add_meter(Meter::of(budget, *left));
        }
        let events = saved
            .events
            .iter()
            .map(|event| Arc::new(event.clone().into()));
        let events: Vec<SharedEvent> = events.collect();
        let time = DateTime::from_timestamp_nanos;
        let places = self.seats.iter().enumerate();
        let places: FxHashMap<String, usize> = places
            .map(|(place, seat)| (seat.name.clone(), place))
            .collect();
        for (place, seat) in self.seats.iter_mut().enumerate() {
            let Some(saved) = saved.streams.get(&seat.name) else {
                continue;
            };
            let sase = streams.get(&seat.name).and_then(|s| s.sase_engine.as_ref());
            let types = sase.map_or(&[][..], crate::sase::SaseEngine::step_types);
            let clock_of = |ty: &Arc<str>| saved.step_clocks_ns.get(&**ty).copied().map(time);
            seat.seen = saved.read_through_ns.map(|through| Seen {
                steps: types.iter().map(clock_of).collect(),
                through: time(through),
            });
            let stopped = saved.stopped.as_ref();
            seat.stopped = stopped.map(|(ty, at)| (ty.clone(), at.map(time)));
            seat.read_last = (saved.read_last.as_ref()).map(|turn| Turn::restored(turn, &places));
            for item in &saved.items {
                let event = &events[item.event];
                let readers = self.readers.get(&*event.event_type);
                let reader = readers.and_then(|readers| readers.iter().position(|&r| r == place));
                let Some(reader) = reader else {
                    continue;
                };
                let given = Given {
                    event: Arc::clone(event),
                    at: time(item.at_ns),
                    turn: Turn::restored(&item.turn, &places),
                    reader,
                    input: item.budget,
                };
                if item.turn.start.closed_by.is_none() && item.turn.way.is_empty() {
                    seat.inbox.take_event(given);
                } else {
                    seat.inbox.given.push(given);
                }
            }
        }
    }

    /// What the input events of a call start with, those of what waits
    /// among them; [`Self::keep_inputs`] takes them back.
    fn take_inputs(&mut self, budget: EvalBudget) -> Inputs {
        let mut inputs = std::mem::take(&mut self.inputs);
        inputs.set_budget(budget);
        inputs
    }

    /// Keep what the input events that something waiting comes from have
    /// left: it is read under it.
    fn keep_inputs(&mut self, mut inputs: Inputs) {
        let waiting: usize = self.seats.iter().map(|seat| seat.inbox.len()).sum();
        if waiting == 0 {
            inputs.clear();
        } else if inputs.len() > 2 * waiting + 64 {
            let mut kept = Inputs::default();
            let mut places = FxHashMap::default();
            for seat in &mut self.seats {
                let Inbox {
                    events,
                    results,
                    given,
                    ..
                } = &mut seat.inbox;
                for given in events.iter_mut().chain(results).chain(given) {
                    let of = given.input;
                    given.input = *places
                        .entry(of)
                        .or_insert_with(|| kept.add_meter(inputs.left(of)));
                }
            }
            inputs = kept;
        }
        self.inputs = inputs;
    }
}

/// How what a stream reads, or what it gives, comes.
#[derive(Clone, Copy, Default)]
struct Comes {
    /// Some of it once time passes, and not as an event is read.
    held: bool,
    /// Some of it any distance behind the clocks ([`super::gives_undated`]).
    undated: bool,
    /// Out of time order, unless it waits: some of it is held, and other
    /// events come another way, or the closes that give it go back in time
    /// ([`goes_back`]).
    mixed: bool,
}

/// Whether the order it reads in can change what `stream` gives: a pattern, a
/// join, a window, a trend aggregate. The others give of each event what it
/// is alone.
fn order_matters(stream: &StreamDefinition) -> bool {
    stream.sase_engine.is_some()
        || stream.join_buffer.is_some()
        || stream.operations.iter().any(|op| {
            matches!(op, RuntimeOp::Window(_) | RuntimeOp::TrendAggregate(_))
                || op.is_count_window()
        })
}

/// Whether `stream`, that of `closer`, has a time window that bounds when it
/// gives what it holds: not a session window whose events go on, nor the
/// `.window()` of a join, which holds nothing.
fn window_bounds(stream: &StreamDefinition, closer: &WindowCloser) -> bool {
    let unbounded = closer.goes_on.is_some() && gate::is_session(stream);
    closer.windows && stream.join_buffer.is_none() && !unbounded
}

/// Whether `stream`, that of `closer`, can give a result that no event
/// brings: what [`owed`] can find something for.
fn holds(stream: &StreamDefinition, closer: &WindowCloser) -> bool {
    closer.pattern_clock.is_some() || window_bounds(stream, closer)
}

/// Whether a close of `stream` gives events dated before those of the one
/// before it: its events go on from a sliding window, or from one per key.
fn goes_back(stream: &StreamDefinition, closer: Option<&WindowCloser>) -> bool {
    closer.is_some_and(|closer| closer.goes_on.is_some())
        && gate::first_time_window(stream).is_some_and(|(_, window)| {
            !matches!(window, WindowType::Tumbling(_) | WindowType::Session(_))
        })
}

/// The earliest of what `stream`, that of `closer`, gives of what it holds
/// without reading anything more, and when that is due: the last instant of
/// the next window it has open, or the start of that window when its events
/// go on, for it gives them at their times; and the first deadline of its
/// waits, which date their matches.
fn owed(
    stream: &StreamDefinition,
    closer: &WindowCloser,
) -> Option<(DateTime<Utc>, DateTime<Utc>)> {
    let window = window_bounds(stream, closer)
        .then(|| gate::window_due(stream))
        .flatten()
        .map(|end| {
            let last = time_range::just_before(end);
            (closer.goes_on.map_or(last, |span| before(end, span)), last)
        });
    let pattern = stream.sase_engine.as_ref();
    let wait = pattern
        .filter(|_| closer.pattern_clock.is_some())
        .and_then(crate::sase::SaseEngine::earliest_deadline)
        .map(|deadline| (deadline, deadline));
    window.into_iter().chain(wait).min()
}

/// [`Seat::lift`] of `stream`, that of `closer`.
fn lift(stream: &StreamDefinition, closer: &WindowCloser) -> Duration {
    if closer.goes_on.is_some() || !window_bounds(stream, closer) {
        return Duration::zero();
    }
    let opens = pass::opens_after(stream, closer.absences);
    (opens - Duration::nanoseconds(1)).max(Duration::zero())
}

impl Engine {
    /// The streams in the order they take their turns in, with what each
    /// stream's close is in `closers`, what each can wait for, and the
    /// readers of each type.
    fn turns_of(&self, closers: &[WindowCloser]) -> Turns {
        let order = self.upstream_first();
        let place: FxHashMap<&str, usize> = order
            .iter()
            .enumerate()
            .map(|(place, name)| (*name, place))
            .collect();
        let mut above: Vec<Vec<usize>> = vec![Vec::new(); order.len()];
        for (at, name) in order.iter().enumerate() {
            for reader in self.readers_of(&self.streams[*name]) {
                let above = &mut above[place[reader.name.as_str()]];
                if above.last() != Some(&at) {
                    above.push(at);
                }
            }
        }
        let mut closes: Vec<Option<usize>> = vec![None; order.len()];
        for (idx, closer) in closers.iter().enumerate() {
            closes[place[closer.stream.as_str()]] = Some(idx);
        }
        // How many types each stream reads that can come from outside: all
        // but the names of streams.
        let mut inputs: Vec<usize> = vec![0; order.len()];
        let routes = self.router.all_routes().iter();
        for (_, readers) in routes.filter(|(ty, _)| !self.streams.contains_key(ty.as_str())) {
            for reader in readers.iter().filter_map(|name| place.get(name.as_str())) {
                inputs[*reader] += 1;
            }
        }
        let mut lasting = false;
        let mut seats: Vec<Seat> = Vec::with_capacity(order.len());
        let mut gives: Vec<Comes> = Vec::with_capacity(order.len());
        for (at, (name, closer)) in order.iter().zip(closes).enumerate() {
            let stream = &self.streams[*name];
            let closes = closer.map(|idx| &closers[idx]);
            let above = std::mem::take(&mut above[at]);
            let ways = above.len() + inputs[at];
            let mut reads = Comes::default();
            for given in above.iter().map(|&above| gives[above]) {
                reads.held |= given.held;
                reads.undated |= given.undated;
                reads.mixed |= given.mixed || (given.held && ways > 1);
            }
            let waits = reads.held && order_matters(stream);
            lasting |= waits && reads.mixed;
            let holds = closes.is_some_and(|closer| holds(stream, closer));
            gives.push(Comes {
                held: reads.held || holds,
                undated: reads.undated || super::gives_undated(stream),
                mixed: reads.mixed || (holds && goes_back(stream, closes)),
            });
            seats.push(Seat {
                name: (*name).to_string(),
                closer,
                above,
                lift: closes.map_or(Duration::zero(), |closer| lift(stream, closer)),
                waits,
                undated: reads.undated,
                inbox: Inbox::default(),
                gives_from: None,
                behind: false,
                seen: None,
                stopped: None,
                read_through: DateTime::<Utc>::MIN_UTC,
                read_last: None,
            });
        }
        let readers = self.router.all_routes().iter().map(|(key, streams)| {
            let places = streams.iter().filter_map(|name| place.get(name.as_str()));
            (key.clone(), places.copied().collect())
        });
        Turns {
            lasting,
            seats,
            readers: readers.collect(),
            out: Vec::new(),
            count: 0,
            now: 0,
            end: false,
            inputs: Inputs::default(),
            read_early: 0,
            in_order: Some(DateTime::<Utc>::MIN_UTC),
        }
    }

    /// At the end of a load: the streams take turns while events come when
    /// one of them has something to wait for.
    pub(in super::super) fn give_turns(&mut self) {
        let closers = self.window_close_order();
        let turns = self.turns_of(&closers);
        self.turns = turns.lasting.then(|| Box::new(turns));
        // Worked out anew once the clocks start.
        self.forget_what_clocks_wait_for();
    }

    /// [`Self::process_batch_sync`] in turns; the clocks alone, without an
    /// event (`Self::close_windows_sync`).
    pub(super) fn process_in_turns(&mut self, events: Vec<Event>) -> Result<(), EngineError> {
        let Some(turns) = &mut self.turns else {
            return Ok(());
        };
        let mut inputs = turns.take_inputs(self.event_budget);
        let done = if events.is_empty() {
            self.round(false, &mut inputs)
        } else {
            let mut events = events.into_iter();
            events.try_for_each(|event| self.event_in_turns(event, &mut inputs))
        };
        if let Some(turns) = &mut self.turns {
            turns.keep_inputs(inputs);
        }
        done
    }

    /// One input event in turns, as a batch runs it
    /// ([`Self::process_batch_sync`]): judged late or not on the clocks as
    /// they are, it moves that of its type, goes to its readers' inboxes, and
    /// each stream takes its turn. With an idle grace, what the wall clock
    /// moves then has a turn too.
    fn event_in_turns(&mut self, event: Event, inputs: &mut Inputs) -> Result<(), EngineError> {
        self.file_event(event, inputs);
        self.round(false, inputs)?;
        if self.idle_grace.is_some() {
            if let Some(turns) = &mut self.turns {
                turns.forget_the_order();
            }
            if self.advance_quiet_sources(std::time::Instant::now()) {
                self.round(false, inputs)?;
            }
        }
        self.moved.clear();
        Ok(())
    }

    /// An input event moves the clock of its type, and goes to the inboxes of
    /// the streams that read it.
    fn file_event(&mut self, mut event: Event, inputs: &mut Inputs) {
        self.floats.hold_event(&mut event);
        let readable = self.note_time(&mut event);
        let event = Arc::new(event);
        let input = inputs.add();
        let lateness = self.judge_then_move_clock(&event, readable, inputs, input);
        if readable && !matches!(lateness, Lateness::Unread) {
            let moved = (Arc::clone(&event.event_type), self.clock_was);
            self.moved.types.push(moved);
        }
        if let Lateness::Read(late_for) = &lateness {
            if self.step_inputs.is_none() {
                self.work_out_step_inputs();
            }
            self.note_made(&event);
            if let Some(turns) = &mut self.turns {
                turns.take_event(&event, late_for.as_deref(), input);
            }
        }
    }

    /// `events`, which the streams read at the end of the input alone, once
    /// all are in their inboxes.
    #[cfg(test)]
    pub(in super::super) fn read_all_at_the_end(
        &mut self,
        events: Vec<Event>,
    ) -> Result<(), EngineError> {
        let closers = self.window_close_order();
        let mut turns = self.turns_of(&closers);
        turns.lasting = true;
        self.turns = Some(Box::new(turns));
        let mut inputs = Inputs::new(self.event_budget, events.len());
        for event in events {
            self.file_event(event, &mut inputs);
        }
        if let Some(turns) = &mut self.turns {
            turns.keep_inputs(inputs);
        }
        self.end_in_turns()
    }

    /// Move the clock of the type of `event`, when it has one of its own that
    /// a step goes by ([`super::StepClock::Own`]).
    fn note_made(&mut self, event: &SharedEvent) {
        let own = self.step_inputs.as_ref().map(|steps| &steps.own);
        if own.is_some_and(|own| own.contains(&*event.event_type)) {
            let was = self.made_type_clocks.get(&*event.event_type).copied();
            self.moved.note_made(&event.event_type, was);
            self.move_made_clock(event);
        }
    }

    /// The end of the input: a turn for each stream, in which it reads all it
    /// has to and closes all it holds.
    pub(in super::super) fn end_in_turns(&mut self) -> Result<(), EngineError> {
        let mut inputs = match &mut self.turns {
            Some(turns) => turns.take_inputs(self.event_budget),
            None => Inputs::new(self.event_budget, 0),
        };
        let done = self.round(true, &mut inputs);
        if let Some(turns) = &mut self.turns {
            turns.keep_inputs(inputs);
        }
        done
    }

    /// A turn for each stream, upstream first, and what goes out, in order,
    /// collected. Each close is an input event.
    fn round(&mut self, end: bool, inputs: &mut Inputs) -> Result<(), EngineError> {
        if self.step_inputs.is_none() {
            self.work_out_step_inputs();
        }
        let closers = self.window_close_order();
        let mut turns = match self.turns.take() {
            Some(turns) => turns,
            None => Box::new(self.turns_of(&closers)),
        };
        turns.end = end;
        let mut places = 0..turns.seats.len();
        let done = places.try_for_each(|place| self.take_turn(&closers, &mut turns, place, inputs));
        let mut emitted = turns.output();
        if turns.lasting {
            self.turns = Some(turns);
        }
        self.moved.clear();
        done?;
        self.send_emitted(&mut emitted, inputs);
        Ok(())
    }

    /// The turn of the stream at `place`: what it reads, in order, with what
    /// it has due before each, then what else is due in it.
    fn take_turn(
        &mut self,
        closers: &[WindowCloser],
        turns: &mut Turns,
        place: usize,
        inputs: &mut Inputs,
    ) -> Result<(), EngineError> {
        turns.now = place;
        let horizon = turns.horizon(place);
        let seat = &mut turns.seats[place];
        seat.inbox.sort();
        let clock_of = |ty: &String| self.source_clocks.get(ty).copied();
        if (seat.stopped.as_ref()).is_some_and(|(ty, clock)| clock_of(ty) != *clock) {
            seat.stopped = None;
        }
        let mut waits = seat.waits && seat.stopped.is_none() && self.max_waiting > 0;
        let closer = seat.closer.map(|idx| &closers[idx]);
        let mut closed_to: Option<DateTime<Utc>> = None;
        while self.reads_next(closers, turns, horizon, &mut waits) {
            let inbox = &mut turns.seats[place].inbox;
            let Some(given) = inbox.take_next() else {
                break;
            };
            // Nothing it has still to read is dated before this.
            let own = given.event.timestamp;
            let from = inbox.oldest().map_or(own, |rest| rest.min(own));
            if let Some(closer) = closer {
                if closed_to.is_none_or(|last| last < from)
                    && !(turns.end && given.event.time_unreadable())
                {
                    closed_to = Some(from);
                    self.close_in_turn(closer, Some(from), turns, inputs)?;
                }
            }
            self.read_in_turn(given, from, turns, inputs)?;
        }
        let bound = horizon.filter(|_| waits).map(|owed| owed.at);
        let unread = turns.seats[place].inbox.oldest();
        let limit = bound.into_iter().chain(unread).min();
        if let Some(closer) = closer {
            self.close_in_turn(closer, limit, turns, inputs)?;
        }
        if turns.lasting {
            self.end_turn(closer, turns, horizon, limit);
        }
        Ok(())
    }

    /// Whether the stream whose turn it is reads the next item in its inbox:
    /// nothing dated before it can still come by its `horizon`, or no more
    /// items may wait. `waits`: whether it waits for its horizon.
    fn reads_next(
        &self,
        closers: &[WindowCloser],
        turns: &mut Turns,
        horizon: Option<Owed>,
        waits: &mut bool,
    ) -> bool {
        let seat = &mut turns.seats[turns.now];
        let Some(next) = seat.inbox.next() else {
            return false;
        };
        if turns.end || !seat.waits || next.is_read_by(horizon) {
            return true;
        }
        let waiting = seat.inbox.len();
        if *waits && waiting <= self.max_waiting {
            return false;
        }
        if *waits {
            *waits = false;
            let holder = horizon.and_then(|owed| turns.seats[owed.by].closer);
            let ty = holder.and_then(|idx| self.lags_behind(&closers[idx]));
            let seat = &mut turns.seats[turns.now];
            warn!(
                "stream '{}' has {waiting} events waiting for one of type {}: it reads them, and \
                 each that comes, without waiting until that type sends again",
                seat.name,
                ty.as_deref().unwrap_or("?")
            );
            let clock = ty.as_ref().and_then(|ty| self.source_clocks.get(ty));
            seat.stopped = ty.as_ref().map(|ty| (ty.clone(), clock.copied()));
        }
        turns.read_early += 1;
        turns.in_order = None;
        true
    }

    /// The streams of `turns` that have something to read, and how much.
    pub(in super::super) fn waiting_in<'a>(
        &'a self,
        turns: &'a Turns,
    ) -> impl Iterator<Item = Waiting> + 'a {
        turns.seats.iter().enumerate().filter_map(|(place, seat)| {
            let closers = self.window_close_order.as_deref();
            let holder = turns.horizon(place).map(|owed| owed.by);
            let holder = holder.and_then(|by| closers?.get(turns.seats[by].closer?));
            Some(Waiting {
                stream: seat.name.clone(),
                events: seat.inbox.len(),
                since: seat.inbox.oldest()?,
                awaits: holder.and_then(|closer| self.lags_behind(closer)),
            })
        })
    }

    /// The type that the next close of the stream of `closer` waits for: the
    /// one furthest behind of those it goes by, one not read yet that holds
    /// back a wait before the others.
    fn lags_behind(&self, closer: &WindowCloser) -> Option<String> {
        let clocks = &self.source_clocks;
        let waits = closer.pattern_clock.iter().flat_map(|clock| &*clock.types);
        let mut unread = waits.clone().filter(|(ty, _)| !clocks.contains_key(ty));
        if let Some((ty, _)) = unread.next() {
            return Some(ty.clone());
        }
        let types = closer.sources.iter().chain(waits);
        // A window goes by the types read; where none is, any names it.
        let reached = types.map(|(ty, behind)| (clocks.get(ty).map(|at| before(*at, *behind)), ty));
        let read = reached.clone().filter(|(at, _)| at.is_some()).min();
        read.or_else(|| reached.min()).map(|(_, ty)| ty.clone())
    }

    /// Close in the stream of `closer`, whose turn it is, what is due by its
    /// clocks and before `limit`; at the end of the input, all that is due
    /// before `limit`, or everything the end closes.
    fn close_in_turn(
        &mut self,
        closer: &WindowCloser,
        limit: Option<DateTime<Utc>>,
        turns: &mut Turns,
        inputs: &mut Inputs,
    ) -> Result<(), EngineError> {
        let times = match limit {
            Some(at) if turns.end => (at, closer.absences.then_some(at)),
            None if turns.end => {
                let absences_at = closer.absences.then(|| self.end_of_waits(closer)).flatten();
                (DateTime::<Utc>::MAX_UTC, absences_at)
            }
            _ => {
                let Some((wm, absences_at)) = self.close_times::<false>(closer) else {
                    return Ok(());
                };
                let within = |at: DateTime<Utc>| limit.map_or(at, |limit| at.min(limit));
                (within(wm), absences_at.map(within))
            }
        };
        self.close_stream(closer, times, inputs, &mut Below::InTurn(turns))
    }

    /// The time the waits of the stream of `closer` complete at at the end
    /// of the input, which releases the quiet types to the latest time read
    /// of the types feeding the stream or of the events and results its
    /// pattern has read, those the end of the input gives included, and no
    /// earlier than the latest time read of the events the runs a restore
    /// brought back hold: a snapshot written before the engine kept its
    /// clocks holds no other. Nothing comes after the end of the input, so
    /// no `.watermark()` holds that release back.
    fn end_of_waits(&self, closer: &WindowCloser) -> Option<DateTime<Utc>> {
        let latest = closer
            .sources
            .iter()
            .filter_map(|(source, _)| self.source_clocks.get(source.as_str()).copied())
            .max();
        let sase = self.streams.get(&closer.stream)?.sase_engine.as_ref()?;
        latest.max(sase.held_at_restore()).max(sase.max_timestamp)
    }

    /// The stream whose turn it is reads `given`, under the meter of its
    /// input event. It has read all that is dated before `from`.
    fn read_in_turn(
        &mut self,
        given: Given,
        from: DateTime<Utc>,
        turns: &mut Turns,
        inputs: &mut Inputs,
    ) -> Result<(), EngineError> {
        let _input = inputs.lend(given.input);
        // An input event finds the clocks as they stand, and a result no
        // further than its time, or where they stood before the call.
        let result = given.turn.from.0 > 0 || given.turn.passed > 0;
        let (event, source) = turns.read(given);
        let seat = &mut turns.seats[turns.now];
        let Some(stream) = self.streams.get_mut(&seat.name) else {
            return Ok(());
        };
        if let Some(seen) = &mut seat.seen {
            seen.through = seen.through.max(from);
        }
        let seen = seat.seen.as_ref();
        let times = StepTimes {
            upto: match seen {
                Some(seen) => seen.through,
                None if result && !turns.end => from,
                None => DateTime::<Utc>::MAX_UTC,
            },
            from: turns.end.then_some(from),
            seen,
            ..step_times!(self)
        };
        let routed = output_routed(&self.router, stream);
        let result = Self::read_event(
            stream,
            event,
            &self.functions,
            routed,
            &mut self.trace_collector,
            Some(&times),
        )?;
        self.give_result(result, routed, &source, turns);
        Ok(())
    }

    /// What a stream gave from `source`: what goes out to the output, and
    /// when a stream reads them (`routed`), its results to the streams that
    /// read them.
    pub(super) fn give_result(
        &mut self,
        result: StreamProcessResult,
        routed: bool,
        source: &Source,
        turns: &mut Turns,
    ) {
        self.output_events_emitted += result.given.len() as u64;
        for (i, given) in result.given.into_iter().enumerate() {
            turns.emit(given, i, source);
        }
        if routed {
            for (i, event) in result.output_events.iter().enumerate() {
                if !turns.end {
                    self.note_made(event);
                }
                turns.give(event, i, source);
            }
        }
    }

    /// What the turn of a stream leaves for those below, and for its next
    /// one. It closed what it had due before `limit`.
    fn end_turn(
        &mut self,
        closer: Option<&WindowCloser>,
        turns: &mut Turns,
        horizon: Option<Owed>,
        limit: Option<DateTime<Utc>>,
    ) {
        let place = turns.now;
        let seat = &turns.seats[place];
        let behind = seat.inbox.len() > 0 || seat.above.iter().any(|&at| turns.seats[at].behind);
        let Some(stream) = self.streams.get_mut(&seat.name) else {
            return;
        };
        if let Some((_, WindowType::PartitionedSession(window))) =
            gate::first_time_window_mut(stream)
        {
            window.catch_up();
        }
        let own = closer.filter(|_| !turns.end).and_then(|closer| {
            let (at, due) = owed(stream, closer)?;
            let (from, by) = (place + 1, place);
            Some(Owed { at, due, from, by })
        });
        // What it makes of an event out of order comes at that event's time.
        let unread = seat.inbox.oldest.front().zip(horizon);
        let unread = unread.map(|(at, horizon)| {
            let at = time_range::just_before(*at);
            Owed {
                at,
                due: at,
                ..horizon
            }
        });
        let given = horizon.into_iter().chain(unread).min().map(|owed| {
            let at = time_range::add(owed.at, seat.lift);
            Owed {
                at,
                due: owed.due.max(at),
                ..owed
            }
        });
        let gives_from = own.into_iter().chain(given).min();
        let seen = (behind && seat.waits && seat.seen.is_none()).then(|| {
            let times = StepTimes {
                upto: limit.unwrap_or(DateTime::<Utc>::MAX_UTC),
                ..step_times!(self)
            };
            let steps = stream
                .sase_engine
                .as_ref()
                .map_or(0, |s| s.step_types().len());
            Seen {
                steps: (0..steps).map(|step| times.of(&seat.name, step)).collect(),
                through: limit.unwrap_or(DateTime::<Utc>::MIN_UTC),
            }
        });
        let seat = &mut turns.seats[place];
        let last = seat.read_last.take();
        seat.read_last =
            last.filter(|last| gives_from.is_some_and(|gives| gives.at <= last.out().0));
        seat.gives_from = gives_from;
        seat.behind = behind;
        seat.seen = seen.or_else(|| seat.seen.take().filter(|_| behind));
    }
}
