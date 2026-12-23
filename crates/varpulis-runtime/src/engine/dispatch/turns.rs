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
//!   to the output, in the order it gives it ([`Turns::read`]).
//!
//! # At the end of the input
//!
//! Nothing more comes, so a stream can read all it will ever read before it
//! gives anything, and closes everything the end closes in it: every window,
//! and every wait whose deadline the latest time its stream read has passed,
//! the results it read at the end included ([`Engine::end_of_waits`]). The
//! streams that take no turns while events come (below) take them in that
//! call.
//!
//! # While events come
//!
//! A stream *holds* an open window, or a wait that time completes: it can
//! give a result without reading anything more, and *owes* it from the
//! earliest time that result can have ([`owed`]). The *horizon* of a stream is
//! the least of what the streams above it owe, directly or through others,
//! each later by what the streams on the way add ([`Above::lift`]). A stream
//! reads an item once its horizon is not before it, for nothing that comes
//! before the item can still be given; until then the item waits. It closes
//! no further than its horizon, nor than what it has not read: an event is
//! not late for having waited. Its waits have a horizon of their own, that of
//! the streams above whose results can cancel or extend one
//! ([`Above::holds`]): the others can only start another, which ends later.
//!
//! What only an event can turn into a result holds nothing: a run that waits
//! for a step, a count window, a join. Nor does what nothing bounds, a
//! session window whose events go on: the streams below take those events as
//! they come. The input events keep their order among themselves, and an
//! event that comes behind its time is read as it comes.
//!
//! A stream has something to wait for when the order can change what it
//! gives ([`order_matters`]), and what it reads can come out of order
//! ([`Comes::mixed`]): what a stream above holds, and events or other
//! results by another way; or the events that a window per key passes on,
//! one key after another. The load finds these streams
//! ([`Engine::give_turns`]). They take turns, and so does each stream joined
//! to one of them, which reads what it gives or gives what it reads, through
//! any chain. Reading the same input events joins nothing.
//!
//! An input event goes to the inboxes of the streams that read it and take
//! turns, then those below its type have their turn ([`Readers::below`]):
//! the clocks of the others, those of the types above them, have not moved,
//! and they keep what their last turn left. Every one has its turn when the
//! clocks move by themselves, and at the first event after a restore.
//!
//! The other streams of the program, a chain of aggregated windows for one,
//! run each event at once, after a pass (`pass`). No stream of one kind reads
//! what one of the other gives. What they all give goes out in one order
//! ([`Turns::put_among`]).
//!
//! A stream keeps at most [`Engine::set_max_waiting`] items waiting. Past
//! them it stops waiting: it reads all it has and each item as it comes,
//! until the clock of the type it waited for moves.
//!
//! What waits is in a snapshot, with what is left of the budget of the input
//! event it comes from: that event is not done while something of it waits.

use std::cmp::Ordering;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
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
    before, came_late_for, closes_on_time, gate, output_routed, pass, step_times, Below, Emitted,
    Engine, Lateness, Passed, Rank, StepTimes, WindowCloser,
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
    /// place of the stream that closed ([`Seat::place`]); and its number in
    /// all that the turns took in and closed.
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

    /// Where it comes out among the results of the streams that take no turns.
    fn rank(&self) -> Rank {
        let (due, from) = self.out();
        let way = std::iter::successors(self.way.as_deref(), |step| step.before.as_deref());
        let passed = Passed {
            streams: self.passed,
            first: way.last().map_or(0, |step| step.at.0),
        };
        (due, from, passed)
    }

    /// Which of two results comes out of a live run first.
    fn out_order(&self, other: &Self) -> Ordering {
        (self.out().cmp(&other.out())).then_with(|| self.order(other, self.due))
    }

    /// Which of two items of one time, `at`, comes first: the one due first,
    /// and none is due sooner than its own time, for it comes after what it is
    /// made of; of those due together, the input events and what they give, as
    /// they came, then one close after another.
    fn order(&self, other: &Self, at: DateTime<Utc>) -> Ordering {
        let start = |turn: &Self| {
            let closed = (turn.from.0 > 0).then_some(turn.due);
            let due = turn.due.max(at);
            (due, closed, turn.from, turn.passed, turn.index)
        };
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
        let name = |place: usize| {
            let seat = seats.binary_search_by_key(&place, |seat| seat.place).ok()?;
            Some(seats[seat].name.clone())
        };
        let start = |(due, (from, number)): (DateTime<Utc>, (usize, u64))| WaitingStart {
            due_ns: time_range::nanos(due),
            closed_by: from.checked_sub(1).and_then(name),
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
    /// Whether it starts a wait there ([`Reader::starts`]).
    starts: bool,
}

impl Given {
    /// The order a stream reads its items in.
    fn order(&self, other: &Self) -> Ordering {
        (self.at.cmp(&other.at)).then_with(|| self.turn.order(&other.turn, self.at))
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
    /// The times of the items that start a wait ([`Reader::starts`]), but for
    /// those of `given`, and how many are of each.
    starts: BTreeMap<DateTime<Utc>, usize>,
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
        self.note_start(&given);
        self.events.push_back(given);
    }

    fn note_start(&mut self, given: &Given) {
        if given.starts {
            *self.starts.entry(given.event.timestamp).or_default() += 1;
        }
    }

    /// Put what was given since the last turn in its place among the results.
    fn sort(&mut self) {
        if self.given.is_empty() {
            return;
        }
        let given = std::mem::take(&mut self.given);
        for given in &given {
            self.note_start(given);
        }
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
        let given = if self.event_is_next() {
            let given = self.events.pop_front()?;
            if self.oldest.front() == Some(&given.event.timestamp) {
                self.oldest.pop_front();
            }
            given
        } else {
            self.results.pop_front()?
        };
        if given.starts {
            let of_its_time = self.starts.entry(given.event.timestamp);
            if let Entry::Occupied(mut of_its_time) = of_its_time {
                *of_its_time.get_mut() -= 1;
                if *of_its_time.get() == 0 {
                    of_its_time.remove();
                }
            }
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
    /// The seat of the stream that holds it.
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

/// A stream above another, which reads its results.
struct Above {
    seat: usize,
    /// What it gives can cancel or extend a wait of the stream below
    /// ([`super::PatternClock`]), or the stream has no such wait.
    holds: bool,
    /// How much later than what it gives the stream below dates what it
    /// makes of it, at the least; `None` when it makes nothing of it
    /// ([`lift_from`]).
    lift: Option<Duration>,
}

/// A stream among those that take turns.
struct Seat {
    name: String,
    /// Its place among all the streams of the program, upstream first
    /// ([`Engine::upstream_first`]).
    place: usize,
    /// The place of its close among those of the streams that take turns
    /// ([`Engine::turns_close_order`]), for a stream that holds a time window
    /// or an absence.
    closer: Option<usize>,
    /// The streams whose results it reads.
    above: Vec<Above>,
    /// How much later than what it reads it dates what it gives, at the
    /// least: the size of a tumbling window, the gap of a session window,
    /// whose events feed an `.aggregate()`; nothing otherwise
    /// ([`pass::opens_after`]).
    lift: Duration,
    /// The `within` of its pattern when that ends on an absence
    /// ([`ends_on_absence`]).
    within: Option<Duration>,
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

/// A stream that reads a type, among those that take turns.
#[derive(Clone, Copy)]
struct Reader {
    seat: usize,
    /// Its place among all the streams that read the type, in route order.
    place: usize,
    /// Its pattern ends on an absence, and an item of the type opens a run.
    starts: bool,
}

/// Who reads a type, among the streams that take turns.
pub(super) struct Readers {
    seats: Box<[Reader]>,
    /// The seats that an event of the type gives a turn to: these, and those
    /// that read what they give, through any chain of streams; upstream
    /// first.
    below: Box<[usize]>,
    /// Whether all the streams that read the type take turns.
    pub(super) alone: bool,
}

/// The streams in the order they take their turns in, and what they give one
/// another.
pub(crate) struct Turns {
    /// Each stream, upstream first.
    seats: Vec<Seat>,
    /// Those that read each type, if any does.
    readers: FxHashMap<String, Arc<Readers>>,
    /// What goes out, with its turn and its input event.
    out: Vec<(Outgoing, Turn, InputId)>,
    /// How many input events the turns took in and closes they did.
    count: u64,
    /// The seat of the stream whose turn it is.
    now: usize,
    /// Where what it gives of the item it read last in this turn comes out
    /// ([`Turn::out`]).
    reached: Option<(DateTime<Utc>, (usize, u64))>,
    /// No more input comes: these are the turns of its end.
    pub(super) end: bool,
    /// At the next event every stream has a turn, whatever its type: one of
    /// them may have something to do that no event brings it.
    pub(in super::super) anew: bool,
    /// What each input event that something waiting comes from has left.
    inputs: Inputs,
    /// How many of `inputs` something waited for when they were last sorted
    /// out ([`Self::keep_inputs`]).
    inputs_waiting: usize,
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
        let seat = &mut self.seats[self.now];
        if let Some(last) = &mut seat.read_last {
            *last = Turn::of_close(last.out().0, seat.place, self.count);
        }
        let what = What::Close(self.count, ended.map(WindowEnd::last_instant));
        Source { what, input }
    }

    /// The turn of `event`, the one at `index` of those `source` gave.
    fn turn_of(&self, event: &Event, index: usize, source: &Source) -> Turn {
        match &source.what {
            What::Close(number, ended) => {
                let seat = &self.seats[self.now];
                let due = ended.unwrap_or(event.timestamp);
                let last = seat.read_last.as_ref();
                let due = last.map_or(due, |last| last.out().0.max(due));
                Turn {
                    index,
                    ..Turn::of_close(due, seat.place, *number)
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

    /// Who reads the type `ty`, when a stream that takes turns does.
    pub(super) fn readers(&self, ty: &str) -> Option<Arc<Readers>> {
        self.readers.get(ty).cloned()
    }

    /// The number of the next input event they take in ([`Turn::from`]).
    pub(super) const fn next_number(&self) -> u64 {
        self.count + 1
    }

    /// An input event, `input`, to the inboxes of its `readers`, but those it
    /// came too late for.
    fn take_event(
        &mut self,
        event: &SharedEvent,
        readers: &Readers,
        late_for: Option<&[String]>,
        input: InputId,
    ) {
        self.count += 1;
        let at = event.timestamp;
        self.in_order = self.in_order.filter(|last| *last <= at).map(|_| at);
        for reader in &readers.seats {
            let seat = &mut self.seats[reader.seat];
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
                reader: reader.place,
                input,
                starts: reader.starts,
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
        // Nor before what it gave in this turn: an event that lags behind
        // comes out sooner than what it makes is dated.
        let reached = self.reached.filter(|last| seat.waits && turn.out() < *last);
        if let Some((due, _)) = later.map(|last| last.out()).or(reached) {
            self.count += 1;
            turn.after = Some((due, (seat.place + 1, self.count)));
        }
        self.reached = Some(turn.out());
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
        let Some(readers) = self.readers(&event.event_type) else {
            return;
        };
        let turn = self.turn_of(event, index, source);
        for reader in &readers.seats {
            let seat = reader.seat;
            debug_assert!(seat > self.now, "a stream reads what comes after it");
            self.seats[seat].inbox.given.push(Given {
                event: Arc::clone(event),
                at: event.timestamp,
                turn: turn.clone(),
                reader: reader.place,
                input: source.input,
                starts: reader.starts,
            });
        }
    }

    /// `given`, the event at `index` of those `source` gave the host, to the
    /// output.
    fn emit(&mut self, given: Outgoing, index: usize, source: &Source) {
        let turn = self.turn_of(given.event(), index, source);
        self.out.push((given, turn, source.input));
    }

    /// What goes out, in the order of the clock ([`Turn::out_order`]), among
    /// what the streams that take no turns gave around the same input event,
    /// `emitted`. That list keeps its order: a result that comes in it after
    /// one of a later rank goes with that one.
    pub(super) fn put_among(&mut self, emitted: &mut Vec<Emitted>) {
        if self.out.is_empty() {
            return;
        }
        self.out.sort_by(|(_, a, _), (_, b, _)| a.out_order(b));
        let mut out = self.out.drain(..).peekable();
        let mut reached: Option<Rank> = None;
        for given in std::mem::take(emitted) {
            let rank = reached.map_or(given.2, |reached| reached.max(given.2));
            reached = Some(rank);
            while let Some((given, _, input)) = out.next_if(|(_, turn, _)| turn.rank() < rank) {
                emitted.push((given, input, rank));
            }
            emitted.push(given);
        }
        emitted.extend(out.map(|(given, turn, input)| {
            let (due, from) = turn.out();
            (given, input, (due, from, Passed::default()))
        }));
    }

    /// The horizon of the stream in `seat`, once those above it have taken
    /// their turns: none at the end of the input.
    fn horizon(&self, seat: usize) -> Option<Owed> {
        self.horizon_of(seat, |_| true)
    }

    /// The horizon of the waits of the stream in `seat`: what else is above
    /// it can only start another, which ends no sooner.
    fn horizon_of_waits(&self, seat: usize) -> Option<Owed> {
        self.horizon_of(seat, |above| above.holds)
    }

    fn horizon_of(&self, seat: usize, among: impl Fn(&Above) -> bool) -> Option<Owed> {
        let above = self.seats[seat].above.iter();
        above
            .filter(|above| !self.end && among(above))
            .filter_map(|above| self.seats[above.seat].gives_from)
            .min()
    }

    /// How far the clocks of the steps of each stream that has something to
    /// read have come for it.
    pub(super) fn seen(&self) -> FxHashMap<&str, &Seen> {
        let seats = self.seats.iter();
        let seen = seats.filter_map(|seat| Some((seat.name.as_str(), seat.seen.as_ref()?)));
        seen.collect()
    }

    /// Let the clocks of the steps go back, as the clock of a type does once
    /// ([`Engine::start_clock`]): the runs they had passed have ended.
    pub(super) fn let_clocks_go_back(&mut self) {
        for seen in self.seats.iter_mut().filter_map(|seat| seat.seen.as_mut()) {
            seen.steps.fill(None);
        }
    }

    /// The call ends on an error: what it gave does not go out, and a stream
    /// may not have had its turn.
    pub(super) fn stop_short(&mut self) {
        self.out.clear();
        self.anew = true;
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
        self.anew = true;
        self.in_order = None;
        self.inputs.clear();
        self.inputs_waiting = 0;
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
        self.inputs_waiting = self.inputs.len();
        let events = saved
            .events
            .iter()
            .map(|event| Arc::new(event.clone().into()));
        let events: Vec<SharedEvent> = events.collect();
        let time = DateTime::from_timestamp_nanos;
        let places = self.seats.iter();
        let places: FxHashMap<String, usize> =
            places.map(|seat| (seat.name.clone(), seat.place)).collect();
        for (at, seat) in self.seats.iter_mut().enumerate() {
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
                let mut readers = readers.iter().flat_map(|readers| &readers.seats);
                let Some(reader) = readers.find(|reader| reader.seat == at) else {
                    continue;
                };
                let given = Given {
                    event: Arc::clone(event),
                    at: time(item.at_ns),
                    turn: Turn::restored(&item.turn, &places),
                    reader: reader.place,
                    input: item.budget,
                    starts: reader.starts,
                };
                if item.turn.start.closed_by.is_none() && item.turn.way.is_empty() {
                    seat.inbox.take_event(given);
                } else {
                    seat.inbox.given.push(given);
                }
            }
        }
    }

    /// The list of the input events of a call, those of what waits among
    /// them, each new one with a `budget`; [`Self::keep_inputs`] takes it
    /// back.
    pub(super) fn take_inputs(&mut self, budget: EvalBudget) -> Inputs {
        let mut inputs = std::mem::take(&mut self.inputs);
        inputs.set_budget(budget);
        inputs
    }

    /// Keep what the input events that something waiting comes from have
    /// left: it is read under it. The others go once the list has grown
    /// longer than what waited the last time and the streams together.
    pub(super) fn keep_inputs(&mut self, mut inputs: Inputs) {
        if inputs.len() > 2 * self.inputs_waiting + self.seats.len() + 64 {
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
            self.inputs_waiting = kept.len();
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

/// Whether `stream` has a time window that bounds when it gives what it
/// holds: not a session window whose events go on, nor the `.window()` of a
/// join, which holds nothing.
fn window_bounds(stream: &StreamDefinition) -> bool {
    let Some((_, window)) = gate::first_time_window(stream) else {
        return false;
    };
    let session = matches!(
        window,
        WindowType::Session(_) | WindowType::PartitionedSession(_)
    );
    stream.join_buffer.is_none() && !(session && Engine::window_span(stream).is_some())
}

/// Whether `stream` can give a result that no event brings: what [`owed`] can
/// find something for.
fn holds(stream: &StreamDefinition) -> bool {
    super::completed_by_time(stream).is_some() || window_bounds(stream)
}

/// Whether a close of `stream` gives events dated before those of the one
/// before it: its events go on from a sliding window, or from one per key.
fn goes_back(stream: &StreamDefinition) -> bool {
    Engine::window_span(stream).is_some()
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
    let window = window_bounds(stream)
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

/// [`Seat::lift`] of `stream`.
fn lift(stream: &StreamDefinition) -> Duration {
    if Engine::window_span(stream).is_some() || !window_bounds(stream) {
        return Duration::zero();
    }
    let opens = pass::opens_after(stream, Engine::completes_on_time(stream));
    (opens - Duration::nanoseconds(1)).max(Duration::zero())
}

/// Whether what `above` gives can cancel or extend a wait of `stream`, or
/// `stream` has no wait that completes on what can alone.
fn holds_waits_of(above: &StreamDefinition, stream: &StreamDefinition) -> bool {
    super::completed_by_time(stream).is_none_or(|sase| {
        let holding = sase.holding_types();
        above.carries.iter().any(|ty| holding.contains(ty))
    })
}

/// The pattern of `stream` when it ends on an absence, and its `within`. It
/// dates its matches at their deadline, that much after what opens their run.
/// So all it can still give comes of the runs it has open, whose deadlines it
/// knows ([`owed`]), or of what opens another: what it reads besides cancels a
/// run or lets it go on.
fn ends_on_absence(stream: &StreamDefinition) -> Option<(&crate::sase::Nfa, Duration)> {
    let nfa = super::completed_by_time(stream)?.nfa();
    let within = gate::shortest_within(stream).unwrap_or_else(Duration::zero);
    nfa.ends_on_absences().then_some((nfa, within))
}

/// How much later than what `above` gives `stream` dates what it makes of it,
/// at the least, and `None` when it makes nothing of it: [`Seat::lift`], but
/// for a pattern that ends on an absence ([`ends_on_absence`]).
fn lift_from(above: &StreamDefinition, stream: &StreamDefinition) -> Option<Duration> {
    let Some((nfa, within)) = ends_on_absence(stream) else {
        return Some(lift(stream));
    };
    let opens = above.carries.iter().any(|ty| nfa.opens_on(ty));
    opens.then_some(within)
}

/// The seats below those of `first`, and these, upstream first: `readers`
/// has those that read what each gives.
fn below(first: impl Iterator<Item = usize>, readers: &[Vec<usize>]) -> Box<[usize]> {
    let mut below: BTreeSet<usize> = first.collect();
    let mut found: Vec<usize> = below.iter().copied().collect();
    while let Some(seat) = found.pop() {
        let next = readers[seat].iter().copied();
        found.extend(next.filter(|&reader| below.insert(reader)));
    }
    below.into_iter().collect()
}

impl Engine {
    /// What each stream reads, those of `order` upstream first: the places
    /// of the streams above it whose results it reads, and how it all comes.
    fn reads(&self, order: &[&str]) -> Vec<(Vec<usize>, Comes)> {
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
        // How many types each stream reads that can come from outside: all
        // but the names of streams.
        let mut inputs: Vec<usize> = vec![0; order.len()];
        let routes = self.router.all_routes().iter();
        for (_, readers) in routes.filter(|(ty, _)| !self.streams.contains_key(ty.as_str())) {
            for reader in readers.iter().filter_map(|name| place.get(name.as_str())) {
                inputs[*reader] += 1;
            }
        }
        let mut gives: Vec<Comes> = Vec::with_capacity(order.len());
        let reads = order.iter().zip(above).zip(inputs);
        let reads = reads.map(|((name, above), inputs)| {
            let stream = &self.streams[*name];
            let ways = above.len() + inputs;
            let mut reads = Comes::default();
            for given in above.iter().map(|&above| gives[above]) {
                reads.held |= given.held;
                reads.undated |= given.undated;
                reads.mixed |= given.mixed || (given.held && ways > 1);
            }
            let holds = holds(stream);
            gives.push(Comes {
                held: reads.held || holds,
                undated: reads.undated || super::gives_undated(stream),
                mixed: reads.mixed || (holds && goes_back(stream)),
            });
            (above, reads)
        });
        reads.collect()
    }

    /// At the end of a load: the streams that have something to wait for take
    /// turns while events come, and so do all those joined to them.
    pub(in super::super) fn give_turns(&mut self) {
        let order = self.upstream_first();
        let reads = self.reads(&order);
        let mut joined: Vec<Vec<usize>> = vec![Vec::new(); order.len()];
        let mut join = |one: usize, other: usize| {
            joined[one].push(other);
            joined[other].push(one);
        };
        let mut sharing = FxHashMap::default();
        let mut found: Vec<usize> = Vec::new();
        for (place, (name, (above, comes))) in order.iter().zip(&reads).enumerate() {
            for &above in above {
                join(above, place);
            }
            // Trend aggregates that streams share are one state.
            let stream = &self.streams[*name];
            let shared = stream.shared_hamlet_ref.as_ref().map(Arc::as_ptr);
            if let Some(other) = shared.and_then(|shared| sharing.insert(shared, place)) {
                join(other, place);
            }
            if comes.mixed && order_matters(stream) {
                found.push(place);
            }
        }
        let mut in_turns = vec![false; order.len()];
        while let Some(place) = found.pop() {
            if !std::mem::replace(&mut in_turns[place], true) {
                found.extend(&joined[place]);
            }
        }
        let named = order.iter().zip(in_turns).filter(|(_, in_turns)| *in_turns);
        let named: Vec<String> = named.map(|(name, _)| (*name).to_string()).collect();
        for name in &named {
            if let Some(stream) = self.streams.get_mut(name) {
                stream.in_turns = true;
            }
        }
        self.forget_what_clocks_wait_for();
        self.turns = (!named.is_empty()).then(|| Box::new(self.turns_of(true)));
    }

    /// The streams that take turns while events come, or the others, in the
    /// order they take them in, with nothing to read yet.
    fn turns_of(&self, in_turns: bool) -> Turns {
        let order = self.upstream_first();
        let mut seats: Vec<Seat> = Vec::new();
        // The seat of each stream by its place, and by its name; and the
        // seats that read what each gives.
        let mut at: Vec<usize> = vec![usize::MAX; order.len()];
        let mut named: FxHashMap<&str, usize> = FxHashMap::default();
        let mut gives_to: Vec<Vec<usize>> = Vec::new();
        let mut closers = 0..;
        for (place, (name, (above, reads))) in order.iter().zip(self.reads(&order)).enumerate() {
            let stream = &self.streams[*name];
            if stream.in_turns != in_turns {
                continue;
            }
            let seat = seats.len();
            at[place] = seat;
            named.insert(name, seat);
            gives_to.push(Vec::new());
            // What is above it takes turns as it does, and has its seat.
            let above = above.into_iter().map(|above| {
                let stream_above = &self.streams[order[above]];
                Above {
                    seat: at[above],
                    holds: holds_waits_of(stream_above, stream),
                    lift: lift_from(stream_above, stream),
                }
            });
            let above: Vec<Above> = above.collect();
            for above in &above {
                gives_to[above.seat].push(seat);
            }
            seats.push(Seat {
                name: (*name).to_string(),
                place,
                closer: closes_on_time(stream).then(|| closers.next()).flatten(),
                above,
                lift: lift(stream),
                within: ends_on_absence(stream).map(|(_, within)| within),
                waits: reads.held && order_matters(stream),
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
        let readers = self.router.all_routes().iter().filter_map(|(ty, streams)| {
            let read = streams.iter().enumerate();
            let read = read.filter_map(|(place, name)| {
                let seat = *named.get(name.as_str())?;
                let absence = self.streams.get(name).and_then(ends_on_absence);
                let starts = absence.is_some_and(|(nfa, _)| nfa.opens_on(ty));
                Some(Reader {
                    seat,
                    place,
                    starts,
                })
            });
            let read: Box<[Reader]> = read.collect();
            (!read.is_empty()).then(|| {
                let readers = Readers {
                    below: below(read.iter().map(|reader| reader.seat), &gives_to),
                    alone: read.len() == streams.len(),
                    seats: read,
                };
                (ty.clone(), Arc::new(readers))
            })
        });
        Turns {
            readers: readers.collect(),
            seats,
            out: Vec::new(),
            count: 0,
            now: 0,
            reached: None,
            end: false,
            anew: false,
            inputs: Inputs::default(),
            inputs_waiting: 0,
            read_early: 0,
            in_order: Some(DateTime::<Utc>::MIN_UTC),
        }
    }

    /// `event`, an input event, goes to the inboxes of the streams that read
    /// it and take turns, `readers`, and those below its type have their
    /// turn. Its `lateness` is judged, and the clock of its type has moved.
    pub(super) fn event_in_turns(
        &mut self,
        event: &SharedEvent,
        lateness: &Lateness,
        readers: &Readers,
        input: InputId,
        inputs: &mut Inputs,
    ) -> Result<(), EngineError> {
        self.file_event(event, lateness, readers, input);
        self.take_turns(Some(&readers.below), inputs)?;
        self.moved.clear();
        Ok(())
    }

    /// `event` goes to the inboxes of its `readers`, those it is not late
    /// for.
    fn file_event(
        &mut self,
        event: &SharedEvent,
        lateness: &Lateness,
        readers: &Readers,
        input: InputId,
    ) {
        let Lateness::Read(late_for) = lateness else {
            return;
        };
        if self.step_inputs.is_none() {
            self.work_out_step_inputs();
        }
        self.note_made(event);
        if let Some(turns) = &mut self.turns {
            turns.take_event(event, readers, late_for.as_deref(), input);
        }
    }

    /// A turn for the streams in the seats `below`, or, when the clocks move
    /// by themselves, for every one that takes turns.
    pub(super) fn take_turns(
        &mut self,
        below: Option<&[usize]>,
        inputs: &mut Inputs,
    ) -> Result<(), EngineError> {
        let order = self.turns_close_order();
        let Some(mut turns) = self.turns.take() else {
            return Ok(());
        };
        if below.is_none() {
            // The clocks pass what an event in order has yet to bring.
            turns.in_order = None;
        }
        let done = self.round(&order, &mut turns, below, inputs);
        self.turns = Some(turns);
        done
    }

    /// `events`, which the streams, each in turn, read at the end of the
    /// input alone, once all are in their inboxes.
    #[cfg(test)]
    pub(in super::super) fn read_all_at_the_end(
        &mut self,
        events: Vec<Event>,
    ) -> Result<(), EngineError> {
        self.put_all_in_turns();
        self.with_inputs(events.len(), |engine, inputs| {
            for mut event in events {
                engine.floats.hold_event(&mut event);
                let readable = engine.note_time(&mut event);
                let event = Arc::new(event);
                let input = inputs.add();
                let lateness = engine.judge_then_move_clock(&event, readable, inputs, input);
                let turns = engine.turns.as_deref();
                if let Some(readers) = turns.and_then(|turns| turns.readers(&event.event_type)) {
                    engine.file_event(&event, &lateness, &readers, input);
                }
            }
            Ok(())
        })?;
        self.end_in_turns()
    }

    /// Every stream takes turns, whether something waits for it or not.
    #[cfg(test)]
    pub(in super::super) fn put_all_in_turns(&mut self) {
        for stream in self.streams.values_mut() {
            stream.in_turns = true;
        }
        self.forget_what_clocks_wait_for();
        self.turns = Some(Box::new(self.turns_of(true)));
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
    /// has to and closes all it holds, those that take no turns while events
    /// come among them. What goes out is in time order, then turn.
    pub(in super::super) fn end_in_turns(&mut self) -> Result<(), EngineError> {
        self.with_inputs(0, |engine, inputs| {
            let (at_once, in_turns) = (engine.window_close_order(), engine.turns_close_order());
            let mut others = engine.turns_of(false);
            let mut turns = engine.turns.take();
            let ends = [
                (&at_once, Some(&mut others)),
                (&in_turns, turns.as_deref_mut()),
            ];
            let ends = ends
                .into_iter()
                .filter_map(|(order, turns)| Some((order, turns?)));
            let mut out = Vec::new();
            let done = ends.into_iter().try_for_each(|(order, turns)| {
                turns.end = true;
                let done = engine.round(order, turns, None, inputs);
                turns.end = false;
                out.append(&mut turns.out);
                done
            });
            engine.turns = turns;
            engine.moved.clear();
            done?;
            let at = |given: &Outgoing| given.event().timestamp;
            out.sort_by(|(a, a_turn, _), (b, b_turn, _)| {
                at(a).cmp(&at(b)).then_with(|| a_turn.order(b_turn, at(a)))
            });
            let out = out.into_iter();
            engine.send(out.map(|(given, _, input)| (given, input)), inputs);
            Ok(())
        })
    }

    /// A turn for each stream of `turns` in the seats `below`, or for all of
    /// them, upstream first. `order` has their closes, and each close is an
    /// input event.
    fn round(
        &mut self,
        order: &[WindowCloser],
        turns: &mut Turns,
        below: Option<&[usize]>,
        inputs: &mut Inputs,
    ) -> Result<(), EngineError> {
        if self.step_inputs.is_none() {
            self.work_out_step_inputs();
        }
        let anew = std::mem::take(&mut turns.anew);
        let seats = turns.seats.len();
        let turn = |seat| self.take_turn(order, turns, seat, inputs);
        match below.filter(|_| !anew) {
            Some(below) => below.iter().copied().try_for_each(turn),
            None => (0..seats).try_for_each(turn),
        }
    }

    /// The turn of the stream in the seat `now`: what it reads, in order, with
    /// what it has due before each, then what else is due in it.
    fn take_turn(
        &mut self,
        closers: &[WindowCloser],
        turns: &mut Turns,
        now: usize,
        inputs: &mut Inputs,
    ) -> Result<(), EngineError> {
        turns.now = now;
        turns.reached = None;
        let horizon = turns.horizon(now);
        let seat = &mut turns.seats[now];
        seat.inbox.sort();
        let clock_of = |ty: &String| self.source_clocks.get(ty).copied();
        if (seat.stopped.as_ref()).is_some_and(|(ty, clock)| clock_of(ty) != *clock) {
            seat.stopped = None;
        }
        let mut waits = seat.waits && seat.stopped.is_none() && self.max_waiting > 0;
        let closer = seat.closer.map(|idx| &closers[idx]);
        let mut closed_to: Option<DateTime<Utc>> = None;
        while self.reads_next(closers, turns, horizon, &mut waits) {
            let inbox = &mut turns.seats[now].inbox;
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
                    self.close_in_turn(closer, (closed_to, closed_to), turns, inputs)?;
                }
            }
            self.read_in_turn(given, from, turns, inputs)?;
        }
        let unread = turns.seats[now].inbox.oldest();
        let before = |horizon: Option<Owed>| {
            let bound = horizon.filter(|_| waits).map(|owed| owed.at);
            bound.into_iter().chain(unread).min()
        };
        let limit = before(horizon);
        if let Some(closer) = closer {
            let limits = (limit, before(turns.horizon_of_waits(now)));
            self.close_in_turn(closer, limits, turns, inputs)?;
        }
        self.end_turn(closer, turns, horizon, limit);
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
        turns.seats.iter().enumerate().filter_map(|(at, seat)| {
            let closers = self.turns_close_order.as_deref();
            let holder = turns.horizon(at).map(|owed| owed.by);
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
    /// clocks and before the limit of its windows, then that of its waits; at
    /// the end of the input, all that is due before them, or everything the
    /// end closes.
    fn close_in_turn(
        &mut self,
        closer: &WindowCloser,
        (limit, waits_limit): (Option<DateTime<Utc>>, Option<DateTime<Utc>>),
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
                let within = |limit: Option<DateTime<Utc>>| {
                    move |at: DateTime<Utc>| limit.map_or(at, |limit| at.min(limit))
                };
                (within(limit)(wm), absences_at.map(within(waits_limit)))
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

    /// What the turn of a stream that takes turns while events come leaves
    /// for those below, and for its next one. It closed what it had due before
    /// `limit`.
    fn end_turn(
        &mut self,
        closer: Option<&WindowCloser>,
        turns: &mut Turns,
        horizon: Option<Owed>,
        limit: Option<DateTime<Utc>>,
    ) {
        let now = turns.now;
        let seat = &turns.seats[now];
        let mut above = seat.above.iter().map(|above| &turns.seats[above.seat]);
        let behind = seat.inbox.len() > 0 || above.any(|above| above.behind);
        let stream = self.streams.get_mut(&seat.name);
        let Some(stream) = stream.filter(|stream| stream.in_turns) else {
            return;
        };
        if closer.is_some_and(|closer| closer.keyed_sessions) {
            let window = gate::first_time_window_mut(stream);
            if let Some((_, WindowType::PartitionedSession(window))) = window {
                window.catch_up();
            }
        }
        let own = closer.filter(|_| !turns.end).and_then(|closer| {
            let (at, due) = owed(stream, closer)?;
            let (from, by) = (seat.place + 1, now);
            Some(Owed { at, due, from, by })
        });
        // What it makes of an event out of order comes at that event's time,
        // and what a pattern that ends on an absence makes of what opens a
        // run, a `within` later.
        let unread = match seat.within {
            None => seat.inbox.oldest.front().map(|at| (at, seat.lift)),
            Some(within) => seat.inbox.starts.keys().next().map(|at| (at, within)),
        };
        let unread = unread.zip(horizon).map(|((at, lift), horizon)| {
            let at = time_range::add(time_range::just_before(*at), lift);
            Owed {
                at,
                due: at,
                ..horizon
            }
        });
        let lifted = |owed: Owed, lift: Duration| {
            let at = time_range::add(owed.at, lift);
            Owed {
                at,
                due: owed.due.max(at),
                ..owed
            }
        };
        let above = seat.above.iter().filter(|_| !turns.end);
        let above = above
            .filter_map(|above| Some(lifted(turns.seats[above.seat].gives_from?, above.lift?)));
        let gives_from = own.into_iter().chain(above).chain(unread).min();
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
        let seat = &mut turns.seats[now];
        let last = seat.read_last.take();
        seat.read_last =
            last.filter(|last| gives_from.is_some_and(|gives| gives.at <= last.out().0));
        seat.gives_from = gives_from;
        seat.behind = behind;
        seat.seen = seen.or_else(|| seat.seen.take().filter(|_| behind));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The streams that have something to wait for take turns, with all that
    /// is joined to them and nothing else, and an event gives one to those
    /// below its type alone.
    #[test]
    fn who_takes_turns_and_when() {
        let rule = |n: u32| {
            format!(
                "stream Burst{n} = Failed{n}
    .window(1m)
    .aggregate(n: count())

stream Breach{n} = Burst{n} as b
    -> Success as s
    .within(10m)
    .emit(n: b.n)

stream Shown{n} = Burst{n}
    .emit(n: n)

"
            )
        };
        let others = "stream Count = Success
    .window(1m)
    .aggregate(n: count())

stream Counts = Count
    .window(5m)
    .aggregate(n: sum(n))
    .emit(n: n)
";
        let vpl = rule(1) + &rule(2) + others;
        let program = varpulis_parser::parse(&vpl).unwrap();
        let mut engine = Engine::new_sync();
        engine.load(&program).unwrap();
        let mut alone: Vec<_> = engine.streams.values().filter(|s| !s.in_turns).collect();
        alone.sort_by_key(|stream| stream.declared);
        let alone: Vec<_> = alone.iter().map(|stream| &*stream.name).collect();
        assert_eq!(alone, ["Count", "Counts"]);
        let turns = engine.turns.as_ref().unwrap();
        let below = |ty| {
            let readers = turns.readers(ty)?;
            let mut below: Vec<_> = readers
                .below
                .iter()
                .map(|at| &*turns.seats[*at].name)
                .collect();
            below.sort_unstable();
            Some((below.join(" "), readers.alone))
        };
        let one = |streams: &str, alone| Some((streams.to_string(), alone));
        assert_eq!(below("Failed1"), one("Breach1 Burst1 Shown1", true));
        assert_eq!(below("Failed2"), one("Breach2 Burst2 Shown2", true));
        assert_eq!(below("Success"), one("Breach1 Breach2", false));
        assert_eq!(below("Count"), None);
        let closed = |order: Arc<[WindowCloser]>| {
            let streams = order.iter().map(|closer| closer.stream.clone());
            streams.collect::<Vec<_>>()
        };
        assert_eq!(closed(engine.window_close_order()), ["Count", "Counts"]);
        assert_eq!(closed(engine.turns_close_order()), ["Burst1", "Burst2"]);
    }
}
