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
//! gives anything, and reads it in time order, whatever gives it. It closes
//! everything the end closes in it: every window, and every wait whose deadline
//! the latest time its stream read has passed, the results it read at the end
//! included ([`Engine::end_of_waits`]). The streams that take no turns while
//! events come (below) take them in that call.
//!
//! # While events come
//!
//! A stream *holds* an open window, or a wait that time completes, that of an
//! absence or of an event that an outer join is to give alone: it can give a
//! result without reading anything more, and *owes* it from the earliest time
//! that result can have ([`owed`]). The *horizon* of a stream is
//! the least of what the streams above it owe, directly or through others,
//! each later by what the streams on the way add ([`Above::lift`]). A stream
//! reads an item once its horizon is not before it, for nothing that comes
//! before the item can still be given; until then the item waits. It closes
//! no further than its horizon, nor than what it has not read: an event is
//! not late for having waited. Its waits have a horizon of their own, that of
//! the streams above whose results can cancel or extend one
//! ([`Above::holds`]): the others can only start another, which ends later.
//! In an outer join, each side it keeps has its own: that of what can match its
//! events ([`Turns::limits_of_join`]).
//!
//! A pattern holds back what is below it by what it can still give, and by
//! nothing else: by the deadline of each run that time completes, at the
//! absence that ends the pattern or in a last closure that has taken an
//! event; and by what it has not read, or what can still come from above, as
//! much later as it dates what it makes of it ([`lift`]).
//!
//! What only an event can turn into a result holds nothing: a run that waits
//! for a step, a count window, an inner join. Nor does what nothing bounds, a
//! session window whose events go on: the streams below take those events as
//! they come. What waits is read in time order, the input events too,
//! whatever order they came in; an event that comes behind what the stream
//! has read is read as it comes. A stream that has nothing to wait for gives
//! in its turn what it gives in a pass (`pass`), whatever the streams below it
//! wait for: it reads all that an event brings it as it comes, with no close in
//! between.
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
use super::super::evaluator::through::Through;
use super::super::output::Outgoing;
use super::super::types::{RuntimeOp, StreamDefinition, StreamProcessResult, Waiting, WindowType};
use super::{
    before, closes_on_time, gate, has_late_waits, output_routed, pass, step_times, Below, Emitted,
    Engine, Lateness, Passed, Rank, StepTimes, WindowCloser,
};
use crate::event::{Event, SharedEvent};
use crate::persistence::{
    span_ns, SerializableEvent, StreamWaitingCheckpoint, WaitingCheckpoint, WaitingItem,
    WaitingStart, WaitingTurn,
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
    /// How late the input event it is or comes from came
    /// ([`super::Cause::late`]). Zero for what a close gave.
    late: std::time::Duration,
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

    /// That of the input event numbered `number`, of the time `at`, which came
    /// `late`.
    fn of_event(at: DateTime<Utc>, number: u64, late: std::time::Duration) -> Self {
        Self {
            late,
            ..Self::of(at, (0, number))
        }
    }

    /// That of the close numbered `number` of the stream at `place`.
    const fn of_close(due: DateTime<Utc>, place: usize, number: u64) -> Self {
        Self::of(due, (place + 1, number))
    }

    const fn of(due: DateTime<Utc>, from: (usize, u64)) -> Self {
        Self {
            due,
            from,
            index: 0,
            passed: 0,
            way: None,
            after: None,
            late: std::time::Duration::ZERO,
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
            late_ns: (!self.late.is_zero()).then(|| span_ns(self.late)),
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
            late: std::time::Duration::from_nanos(saved.late_ns.unwrap_or(0)),
        }
    }
}

/// The streams that only filter which an input event came too late for, by
/// their places in the program ([`StreamDefinition::declared`]): no step that
/// names one of them takes it ([`Through::refuse`]). `None` for none.
type Refused = Option<Arc<[usize]>>;

/// What a stream has to read: an input event, or a result.
struct Given {
    event: SharedEvent,
    turn: Turn,
    /// The place of the stream it goes to among those that read its type.
    reader: usize,
    /// The input event it comes from: itself, the close that gave it, or what
    /// gave the item a stream read to give it.
    input: InputId,
    refused: Refused,
    /// The time that what the stream makes of it has at the soonest, where
    /// that depends on its type ([`Reader::lift`]).
    makes: Option<DateTime<Utc>>,
    /// Which of the stream's close times that holds back ([`Reader::holds`]).
    holds: u8,
}

impl Given {
    fn at(&self) -> DateTime<Utc> {
        self.event.timestamp
    }

    /// The order a stream reads its items in: `by_time` at the end of the
    /// input, and where it waits for what others hold ([`Seat::waits`]); else
    /// as they come.
    fn order(&self, other: &Self, by_time: bool) -> Ordering {
        if !by_time {
            return self.turn.order(&other.turn, DateTime::<Utc>::MIN_UTC);
        }
        let at = self.at();
        (at.cmp(&other.at())).then_with(|| self.turn.order(&other.turn, at))
    }

    /// Whether nothing owed from `horizon` on can come before it.
    fn is_read_by(&self, horizon: Option<Owed>) -> bool {
        horizon.is_none_or(|owed| {
            (self.at(), self.turn.due, self.turn.from.0) <= (owed.at, owed.due, owed.from)
        })
    }
}

/// The items a stream has not read.
#[derive(Default)]
struct Inbox {
    /// In the order it reads them, whatever order they came in.
    items: VecDeque<Given>,
    /// The results given since the stream's last turn.
    given: Vec<Given>,
    /// The times of [`Given::makes`] in `items`, and how many are of each, by
    /// the close time they hold back.
    makes: [BTreeMap<DateTime<Utc>, usize>; 2],
}

impl Inbox {
    fn len(&self) -> usize {
        self.items.len() + self.given.len()
    }

    /// Put `given` in its place among the items ([`Given::order`]): the last,
    /// for an input event that does not lag.
    fn put(&mut self, given: Given, by_time: bool) {
        note(&mut self.makes, &given);
        let last = self.items.back();
        if last.is_none_or(|last| last.order(&given, by_time).is_lt()) {
            self.items.push_back(given);
        } else {
            let before = |other: &Given| other.order(&given, by_time).is_lt();
            let at = self.items.partition_point(before);
            self.items.insert(at, given);
        }
    }

    /// Put what was given since the last turn in its place.
    fn sort(&mut self, by_time: bool) {
        if self.given.len() > 1 + self.items.len() / 8 {
            for given in &self.given {
                note(&mut self.makes, given);
            }
            self.items.extend(self.given.drain(..));
            let items = self.items.make_contiguous();
            items.sort_by(|one, other| one.order(other, by_time));
        } else {
            while let Some(given) = self.given.pop() {
                self.put(given, by_time);
            }
        }
    }

    fn take_next(&mut self) -> Option<Given> {
        let given = self.items.pop_front()?;
        let of_its_side = &mut self.makes[usize::from(given.holds)];
        let makes = given.makes.map(|makes| of_its_side.entry(makes));
        if let Some(Entry::Occupied(mut of_its_time)) = makes {
            *of_its_time.get_mut() -= 1;
            if *of_its_time.get() == 0 {
                of_its_time.remove();
            }
        }
        Some(given)
    }

    /// The earliest time of an item in it.
    fn oldest(&self) -> Option<DateTime<Utc>> {
        self.items.front().map(Given::at)
    }

    /// The earliest time of what its items make that hold back the close time
    /// `holds` ([`Given::makes`]).
    fn makes_from(&self, holds: usize) -> Option<DateTime<Utc>> {
        self.makes[holds].keys().next().copied()
    }
}

/// Count in `makes` ([`Inbox::makes`]) what the stream makes of `given`.
fn note(makes: &mut [BTreeMap<DateTime<Utc>, usize>; 2], given: &Given) {
    if let Some(at) = given.makes {
        *makes[usize::from(given.holds)].entry(at).or_default() += 1;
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
/// ([`crate::sase::StepClocks`]). What a stream above owes counts for none of
/// it: an event that comes late can make a result come sooner.
pub(super) struct Seen {
    steps: Box<[Option<DateTime<Utc>>]>,
    /// The latest time it has read since.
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

/// What a stream waited for as it stopped waiting, a type or an outer join, with
/// how far that had come ([`Engine::come_so_far`]).
type Stopped = (String, Option<DateTime<Utc>>);

/// A stream above another, which reads its results.
struct Above {
    seat: usize,
    /// Which close times of the stream below what it gives holds back
    /// ([`held_back`]).
    holds: [bool; 2],
    /// How much later than what it gives the stream below dates what it
    /// makes of it, at the least, by the types that gives ([`lift`]); `None`
    /// when it makes nothing of it.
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
    /// Whether an item can wait for it: the order can change what it gives,
    /// and a stream above it holds something.
    waits: bool,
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
    /// The turn of what it has read or closed last, while that comes out
    /// after its own time: an event a window passes on, or the match of a run
    /// that a later event ends. `None` once nothing it gives can come out
    /// before.
    read_last: Option<Turn>,
}

/// A stream that reads a type, among those that take turns.
#[derive(Clone, Copy)]
struct Reader {
    seat: usize,
    /// Its place among all the streams that read the type, in route order.
    place: usize,
    /// In a pattern that ends on an absence, how much later than an item of
    /// the type it dates what it makes of it, at the least ([`lift`]), `None`
    /// when that is nothing. In an outer join, nothing later for an item that
    /// can match an event it is to give alone. `None` in every other stream:
    /// what it has yet to read makes nothing sooner than what it waits for.
    lift: Option<Duration>,
    /// Which close time of the stream it holds back: that of its waits, but in
    /// a full join ([`held_back`]).
    holds: u8,
}

impl Reader {
    /// `event`, for the stream to read at its `turn`.
    fn given(&self, event: &SharedEvent, turn: Turn, input: InputId) -> Given {
        let makes = |lift| time_range::add(event.timestamp, lift);
        Given {
            event: Arc::clone(event),
            turn,
            reader: self.place,
            input,
            refused: None,
            makes: self.lift.map(makes),
            holds: self.holds,
        }
    }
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
    /// What it has read in this turn of the types with a clock of their own
    /// ([`StepTimes::read_of_own`]).
    read_of_own: Vec<(Arc<str>, DateTime<Utc>)>,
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
}

impl Turns {
    /// The next close of the stream whose turn it is, of the window that
    /// `ended` or of waits, as an input event of its own, `input`.
    pub(super) fn close(&mut self, ended: Option<WindowEnd>, input: InputId) -> Source {
        self.count = self.next_number();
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

    /// The number of the next input event they take in, or of the next close
    /// ([`Turn::from`]). It stays at the last one there is, which only a
    /// snapshot changed by hand can hold.
    pub(super) const fn next_number(&self) -> u64 {
        self.count.saturating_add(1)
    }

    /// An input event, `input`, which came `late`, to the inboxes of its
    /// `readers`, but those it came too late for, by their places among the
    /// readers of its type.
    fn take_event(
        &mut self,
        event: &SharedEvent,
        readers: &Readers,
        late_for: Option<&[usize]>,
        refused: &Refused,
        late: std::time::Duration,
        input: InputId,
    ) {
        self.count = self.next_number();
        let at = event.timestamp;
        for reader in &readers.seats {
            if late_for.is_some_and(|late| late.binary_search(&reader.place).is_ok()) {
                continue;
            }
            let turn = Turn::of_event(at, self.count, late);
            let given = Given {
                refused: refused.clone(),
                ..reader.given(event, turn, input)
            };
            let seat = &mut self.seats[reader.seat];
            seat.inbox.put(given, seat.waits);
        }
    }

    /// The event of `given`, which the stream whose turn it is reads, and
    /// the source of what the stream gives as it does.
    fn read(&mut self, given: Given) -> (SharedEvent, Source) {
        let number = self.next_number();
        let seat = &mut self.seats[self.now];
        let at = given.at();
        let mut turn = given.turn;
        let last = seat.read_last.take();
        let later = last.filter(|last| last.out().0 >= at && turn.out_order(last).is_lt());
        // Nor before what it gave in this turn: an event that lags behind
        // comes out sooner than what it makes is dated.
        let reached = self.reached.filter(|last| seat.waits && turn.out() < *last);
        if let Some((due, _)) = later.map(|last| last.out()).or(reached) {
            self.count = number;
            turn.after = Some((due, (seat.place + 1, number)));
        }
        self.reached = Some(turn.out());
        if seat.waits && turn.out().0 > at {
            seat.read_last = Some(turn.clone());
        }
        let what = What::Read(turn, given.reader);
        let input = given.input;
        (given.event, Source { what, input })
    }

    /// `event`, the result at `index` of those `source` gave, to every
    /// stream that reads its type: each comes after the stream that gave it,
    /// whose results carry no type but those the load saw
    /// ([`StreamDefinition::carries`]).
    fn give(
        &mut self,
        event: &SharedEvent,
        index: usize,
        source: &Source,
        late: Option<std::time::Duration>,
    ) {
        let Some(readers) = self.readers(&event.event_type) else {
            return;
        };
        let mut turn = self.turn_of(event, index, source);
        turn.late = late.unwrap_or(turn.late);
        for reader in &readers.seats {
            let seat = reader.seat;
            debug_assert!(seat > self.now, "a stream reads what comes after it");
            let given = reader.given(event, turn.clone(), source.input);
            self.seats[seat].inbox.given.push(given);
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

    /// The stream whose turn it is reads an event of the type `ty`, of the time
    /// `at` ([`Self::read_of_own`]).
    fn note_read(&mut self, ty: &Arc<str>, at: DateTime<Utc>) {
        match self.read_of_own.iter_mut().find(|(read, _)| read == ty) {
            Some((_, last)) => *last = at.max(*last),
            None => self.read_of_own.push((Arc::clone(ty), at)),
        }
    }

    /// The horizon of the stream in `seat`, once those above it have taken
    /// their turns: none at the end of the input.
    fn horizon(&self, seat: usize) -> Option<Owed> {
        self.horizon_of(seat, |_| true)
    }

    /// The horizon of the waits of the stream in `seat`: what else is above
    /// it can only start another, which ends no sooner.
    fn horizon_of_waits(&self, seat: usize) -> Option<Owed> {
        self.horizon_of(seat, |above| above.holds[1])
    }

    /// The limits of the close times of the outer join whose turn it is: the
    /// earliest time of what can still match an event that goes by each, in its
    /// inbox, and from the streams above when it waits for them (`waits`). An
    /// event that waits there to be kept in its turn holds back none.
    fn limits_of_join(&self, waits: bool) -> [Option<DateTime<Utc>>; 2] {
        [0, 1].map(|holds| {
            let horizon = waits.then(|| self.horizon_of(self.now, |above| above.holds[holds]));
            let horizon = horizon.flatten().map(|owed| owed.at);
            let unread = self.seats[self.now].inbox.makes_from(holds);
            horizon.into_iter().chain(unread).min()
        })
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

    /// Each stream that takes turns, with the types it reads: what can wait
    /// for it.
    pub(in super::super) fn reads(&self) -> FxHashMap<&str, Vec<&str>> {
        let seats = self.seats.iter();
        let mut reads: FxHashMap<&str, Vec<&str>> =
            seats.map(|seat| (&*seat.name, Vec::new())).collect();
        for (ty, readers) in &self.readers {
            for reader in &readers.seats {
                let types = reads.entry(&self.seats[reader.seat].name);
                types.or_default().push(ty);
            }
        }
        reads
    }

    /// What waits, for a snapshot, and what a stream keeps of the order it
    /// reads in: `None` while there is neither.
    pub(in super::super) fn checkpoint(
        &self,
        streams: &FxHashMap<String, StreamDefinition>,
        through: &Through,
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
            let items = inbox.items.iter().chain(&inbox.given);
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
                let refused = given.refused.iter().flat_map(|places| &**places);
                WaitingItem {
                    event,
                    budget,
                    turn: given.turn.saved(&self.seats),
                    refused_by: refused.filter_map(|&place| through.name(place)).collect(),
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
        let items = saved.streams.values().map(|stream| stream.items.len());
        saved.held = Some((saved.streams.len(), items.sum()));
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
                let turn = Turn::restored(&item.turn, &places);
                let by = item.refused_by.iter().filter_map(|name| streams.get(name));
                let by: Arc<[usize]> = by.map(|stream| stream.declared).collect();
                let given = Given {
                    refused: (!by.is_empty()).then_some(by),
                    ..reader.given(event, turn, item.budget)
                };
                seat.inbox.put(given, seat.waits);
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
                let Inbox { items, given, .. } = &mut seat.inbox;
                for given in items.iter_mut().chain(given) {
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
/// join, which says how far apart its events can be.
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
    super::completed_by_time(stream).is_some()
        || super::outer_join(stream).is_some()
        || window_bounds(stream)
}

/// Whether `stream` gives events dated before others it has given: a close of
/// it does, when its events go on from a sliding window, or from one per key;
/// and an outer join gives a match while an event it is to give alone at an
/// earlier time still waits.
fn goes_back(stream: &StreamDefinition) -> bool {
    if super::outer_join(stream).is_some() {
        return true;
    }
    Engine::window_span(stream).is_some()
        && gate::first_time_window(stream).is_some_and(|(_, window)| {
            !matches!(window, WindowType::Tumbling(_) | WindowType::Session(_))
        })
}

/// The earliest of what `stream`, that of `closer`, gives of what it holds
/// without reading anything more, and when that is due: the last instant of
/// the next window it has open, or the start of that window when its events
/// go on, for it gives them at their times; and the first deadline of its
/// waits, which date their matches, or of the events that an outer join gives
/// alone.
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
    let wait = match &stream.sase_engine {
        Some(sase) if closer.pattern_clock.is_some() => sase.earliest_wait(),
        None if closer.unmatched.is_some() => super::earliest_deadline(stream),
        _ => None,
    };
    let wait = wait.map(|deadline| (deadline, deadline));
    window.into_iter().chain(wait).min()
}

/// Whether an absence ends the pattern of `stream`, whichever way a run takes
/// through it.
fn ends_on_absence(stream: &StreamDefinition) -> bool {
    super::completed_by_time(stream).is_some_and(|sase| sase.nfa().ends_on_absences())
}

/// How much later than an item of type `ty` that it reads `stream` dates what
/// it makes of it, at the least; `None` when it makes nothing of it.
///
/// A tumbling window that feeds an `.aggregate()` dates it its size later, a
/// session window its gap ([`pass::opens_after`]). A pattern that ends on an
/// absence dates its matches at the deadline of their run, a `within` after
/// what opens it; what a later step takes comes before that deadline, and
/// what can only cancel a run makes nothing. Any other stream can date it at
/// its own time.
fn lift(stream: &StreamDefinition, ty: &str) -> Option<Duration> {
    if let Some(sase) = stream
        .sase_engine
        .as_ref()
        .filter(|_| ends_on_absence(stream))
    {
        if sase.step_types().iter().any(|step| **step == *ty) {
            return Some(Duration::zero());
        }
        let within = || gate::shortest_within(stream).unwrap_or_else(Duration::zero);
        return sase.nfa().opens_on(ty).then(within);
    }
    if Engine::window_span(stream).is_some() || !window_bounds(stream) {
        return Some(Duration::zero());
    }
    let opens = pass::opens_after(stream, Engine::completes_on_time(stream));
    Some((opens - Duration::nanoseconds(1)).max(Duration::zero()))
}

/// Which close times of `stream` ([`super::CloseTimes`]) what `above` gives
/// holds back: that of its windows, always; and that of its waits when it can
/// cancel or extend one, or when `stream` has no wait that completes on what
/// can alone. Those of an outer join, when it can match an event that goes by
/// them.
fn held_back(above: &StreamDefinition, stream: &StreamDefinition) -> [bool; 2] {
    let carries = above.carries.iter();
    if super::outer_join(stream).is_some() {
        let mut held = [false; 2];
        for holds in carries.filter_map(|ty| matches_alone(stream, ty)) {
            held[usize::from(holds)] = true;
        }
        return held;
    }
    let waits = super::completed_by_time(stream).is_none_or(|sase| {
        let holding = sase.holding_types();
        above.carries.iter().any(|ty| holding.contains(ty))
    });
    [true, waits]
}

/// Which close time of the outer join `stream` the events go by that one of
/// type `ty` can match and that would come out alone without it: 1 for those
/// of the first side it keeps, 0 for those of the other
/// ([`super::JoinClocks::times`]).
fn matches_alone(stream: &StreamDefinition, ty: &str) -> Option<u8> {
    let join = super::outer_join(stream)?;
    let source = stream.join_source(ty);
    let from = join.sources().iter().position(|name| name == source)?;
    let side = 1 - from;
    join.keeps(side)
        .then(|| u8::from(side == 0 || !join.keeps(0)))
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
        // but the names of streams that no `event` declares.
        let outside = |ty: &String| !self.streams.contains_key(ty) || self.declared.contains(ty);
        let mut inputs: Vec<usize> = vec![0; order.len()];
        let routes = self.router.all_routes().iter();
        for (_, readers) in routes.filter(|(ty, _)| outside(ty)) {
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
                reads.mixed |= given.mixed || (given.held && ways > 1);
            }
            let holds = holds(stream);
            gives.push(Comes {
                held: reads.held || holds,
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
                if let Some(sase) = &mut stream.sase_engine {
                    sase.follow_waits();
                }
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
                let gives = &self.streams[order[above]];
                let lifts = gives.carries.iter().filter_map(|ty| lift(stream, ty));
                Above {
                    seat: at[above],
                    holds: held_back(gives, stream),
                    lift: lifts.min(),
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
                waits: reads.held && order_matters(stream),
                inbox: Inbox::default(),
                gives_from: None,
                behind: false,
                seen: None,
                stopped: None,
                read_last: None,
            });
        }
        let readers = self.router.all_routes().iter().filter_map(|(ty, streams)| {
            let read = streams.iter().enumerate();
            let read = read.filter_map(|(place, name)| {
                let seat = *named.get(name.as_str())?;
                let stream = self.streams.get(name)?;
                let alone = matches_alone(stream, ty);
                let makes = alone.is_some() || ends_on_absence(stream);
                Some(Reader {
                    seat,
                    place,
                    lift: makes.then(|| lift(stream, ty)).flatten(),
                    holds: alone.unwrap_or(1),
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
            read_of_own: Vec::new(),
            end: false,
            anew: false,
            inputs: Inputs::default(),
            inputs_waiting: 0,
            read_early: 0,
        }
    }

    /// `event`, an input event, goes to the inboxes of the streams that read
    /// it and take turns, `readers`, and those below its type have their
    /// turn. Its `lateness` is judged, and the clock of its type has moved.
    pub(super) fn event_in_turns(
        &mut self,
        event: &SharedEvent,
        lateness: &Lateness,
        late: std::time::Duration,
        readers: &Readers,
        input: InputId,
        inputs: &mut Inputs,
    ) -> Result<(), EngineError> {
        self.file_event(event, lateness, late, readers, input);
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
        late: std::time::Duration,
        readers: &Readers,
        input: InputId,
    ) {
        let Lateness::Read(late_for) = lateness else {
            return;
        };
        if self.step_inputs.is_none() {
            self.work_out_step_inputs();
        }
        let late = self.note_made(event).unwrap_or(late);
        let late_for = late_for.as_deref();
        let refused = late_for.and_then(|late| self.refused(event, late));
        if let Some(turns) = &mut self.turns {
            turns.take_event(event, readers, late_for, &refused, late, input);
        }
    }

    /// The streams that only filter among those of the type of `event` that it
    /// came too `late` for.
    fn refused(&self, event: &Event, late: &[usize]) -> Refused {
        let routes = self.router.get_routes(&event.event_type)?;
        let streams = late.iter().filter_map(|&at| self.streams.get(&routes[at]));
        let places = streams.map(|stream| stream.declared);
        let filters = places.filter(|&place| self.through.first(Some(place)).is_some());
        let refused: Arc<[usize]> = filters.collect();
        (!refused.is_empty()).then_some(refused)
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
                let readable = engine.note_time(&mut event, None);
                let event = Arc::new(event);
                let input = inputs.add();
                let clock = (readable, None);
                let lateness = engine.judge_then_move_clock(&event, clock, inputs, input);
                let clocked = readable && !matches!(lateness, Lateness::Unread);
                let late = if clocked {
                    engine.late_by(&event)
                } else {
                    std::time::Duration::ZERO
                };
                let turns = engine.turns.as_deref();
                if let Some(readers) = turns.and_then(|turns| turns.readers(&event.event_type)) {
                    engine.file_event(&event, &lateness, late, &readers, input);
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
            if let Some(sase) = &mut stream.sase_engine {
                sase.follow_waits();
            }
        }
        self.forget_what_clocks_wait_for();
        self.turns = Some(Box::new(self.turns_of(true)));
    }

    /// Move the clock of the type of `event`, when it has one of its own that
    /// a pattern goes by ([`super::StepClock::Own`]). How late the event comes
    /// by it.
    fn note_made(&mut self, event: &SharedEvent) -> Option<std::time::Duration> {
        let own = self.step_inputs.as_ref().map(|steps| &steps.own)?;
        if !own.contains(&*event.event_type) {
            return None;
        }
        let was = self.made_type_clocks.get(&*event.event_type).copied();
        self.moved.note_made(&event.event_type, was);
        Some(self.move_made_clock(event))
    }

    /// The end of the input: a turn for each stream, in which it reads all it
    /// has to and closes all it holds, those that take no turns while events
    /// come among them. What goes out is in time order, then turn.
    pub(in super::super) fn end_in_turns(&mut self) -> Result<(), EngineError> {
        self.with_inputs(0, |engine, inputs| {
            let (at_once, in_turns) = (engine.window_close_order(), engine.turns_close_order());
            // Where the others hold nothing, there is nothing to close.
            let mut others = (!at_once.is_empty()).then(|| engine.turns_of(false));
            let mut turns = engine.turns.take();
            let ends = [
                (&at_once, others.as_mut()),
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
        turns.read_of_own.clear();
        let horizon = turns.horizon(now);
        let seat = &mut turns.seats[now];
        let by_time = seat.waits || turns.end;
        seat.inbox.sort(by_time);
        let moved = |(awaited, stood): &Stopped| self.come_so_far(awaited) != *stood;
        if seat.stopped.as_ref().is_some_and(moved) {
            seat.stopped = None;
        }
        let mut waits = seat.waits && seat.stopped.is_none() && self.max_waiting > 0;
        let closer = seat.closer.map(|idx| &closers[idx]);
        // What is read as it comes is all of one event: what is due closes
        // before it, no further than the earliest, and nothing in between.
        let as_it_comes = closer.is_some() && !by_time;
        let earliest = as_it_comes.then(|| seat.inbox.items.iter().map(Given::at).min());
        let earliest = earliest.flatten();
        let mut closed_to: Option<DateTime<Utc>> = None;
        while self.reads_next(closers, turns, horizon, &mut waits) {
            let Some(given) = turns.seats[now].inbox.take_next() else {
                break;
            };
            if let Some(closer) = closer {
                let at = earliest.unwrap_or(given.at());
                if closed_to.is_none_or(|last| last < at)
                    && !(turns.end && given.event.time_unreadable())
                {
                    closed_to = Some(at);
                    if closer.unmatched.is_some() {
                        let waits = waits || horizon.is_none();
                        self.close_join(closer, closed_to, waits, turns, inputs)?;
                    } else {
                        self.close_in_turn(closer, (closed_to, closed_to), turns, inputs)?;
                    }
                }
            }
            self.read_in_turn(given, turns, inputs)?;
        }
        let unread = turns.seats[now].inbox.oldest();
        let before = |horizon: Option<Owed>| {
            let bound = horizon.filter(|_| waits).map(|owed| owed.at);
            bound.into_iter().chain(unread).min()
        };
        let limit = before(horizon);
        if let Some(closer) = closer {
            if closer.unmatched.is_some() {
                self.close_join(closer, None, waits || horizon.is_none(), turns, inputs)?;
            } else {
                let waits_limit = closer.absences.then(|| turns.horizon_of_waits(now));
                let limits = (limit, waits_limit.and_then(before));
                self.close_in_turn(closer, limits, turns, inputs)?;
            }
        }
        self.end_turn(closer, turns, horizon, limit);
        Ok(())
    }

    /// Close in the outer join of `closer`, whose turn it is, what is due by its
    /// clocks and that nothing which has come can match
    /// ([`Turns::limits_of_join`]), and `before` the item it reads next, if any.
    /// Where it does not wait for what the streams above can still give
    /// (`waits`), what is due by its clocks closes all the same, and each event
    /// it gives alone so counts as one read early.
    #[inline(never)]
    fn close_join(
        &mut self,
        closer: &WindowCloser,
        before: Option<DateTime<Utc>>,
        waits: bool,
        turns: &mut Turns,
        inputs: &mut Inputs,
    ) -> Result<(), EngineError> {
        let limits = |turns: &Turns, waits| {
            let limits = turns.limits_of_join(waits);
            limits
                .map(|limit| limit.into_iter().chain(before).min())
                .into()
        };
        self.close_in_turn(closer, limits(turns, true), turns, inputs)?;
        if waits {
            return Ok(());
        }
        let left = self.left_unmatched(closer);
        self.close_in_turn(closer, limits(turns, false), turns, inputs)?;
        turns.read_early += left - self.left_unmatched(closer);
        Ok(())
    }

    /// How many events the outer join of `closer` has still to give alone.
    fn left_unmatched(&self, closer: &WindowCloser) -> u64 {
        let stream = self.streams.get(&closer.stream);
        let join = stream.and_then(|stream| stream.join_buffer.as_ref());
        join.map_or(0, crate::join::JoinBuffer::unmatched_len)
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
        let Some(next) = seat.inbox.items.front() else {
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
            let holder = holder.map(|idx| &closers[idx]);
            let join = holder.filter(|closer| closer.unmatched.is_some());
            let join = join.map(|join| join.stream.clone());
            let awaited = join.or_else(|| self.lags_behind(holder?));
            let seat = &mut turns.seats[turns.now];
            warn!(
                "stream '{}' has {waiting} events waiting for one of {1}: it reads them, and each \
                 that comes, without waiting until {1} moves on",
                seat.name,
                awaited.as_deref().unwrap_or("?")
            );
            seat.stopped = awaited.map(|awaited| {
                let stood = self.come_so_far(&awaited);
                (awaited, stood)
            });
        }
        turns.read_early += 1;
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

    /// How far what a stream waits for has come: the clock of a type, or the
    /// first instant of an outer join, by the name of its stream.
    fn come_so_far(&self, awaited: &str) -> Option<DateTime<Utc>> {
        match self.streams.get(awaited).and_then(super::outer_join) {
            Some(join) => join.earliest_unmatched(),
            None => self.source_clocks.get(awaited).copied(),
        }
    }

    /// The type that the next close of the stream of `closer` waits for: the
    /// one furthest behind of those that can cancel or extend its waits, while
    /// it has one, and of those feeding its windows otherwise. None for an outer
    /// join: any later event can let go of what it holds.
    fn lags_behind(&self, closer: &WindowCloser) -> Option<String> {
        let pattern = self.streams.get(&closer.stream)?.sase_engine.as_ref();
        let wait = pattern.and_then(crate::sase::SaseEngine::earliest_wait);
        let types = match &closer.pattern_clock {
            Some(clock) if wait.is_some() => &clock.types,
            _ => &closer.sources,
        };
        let types = types.iter().map(|(ty, behind)| {
            let clock = self.source_clocks.get(ty).map(|at| before(*at, *behind));
            // One not read yet holds a wait back, and no window: it comes
            // before the others there, and here after.
            (clock.is_none() != wait.is_some(), clock, ty)
        });
        types.min().map(|(.., ty)| ty.clone())
    }

    /// Close in the stream of `closer`, whose turn it is, what is due by its
    /// clocks and before the limit of its windows, then that of its waits, or
    /// before those of an outer join ([`Turns::limits_of_join`]); at the end of
    /// the input, all that is due before them, or everything the end closes.
    fn close_in_turn(
        &mut self,
        closer: &WindowCloser,
        (limit, waits_limit): (Option<DateTime<Utc>>, Option<DateTime<Utc>>),
        turns: &mut Turns,
        inputs: &mut Inputs,
    ) -> Result<(), EngineError> {
        if self.late_waits {
            self.end_lateness_in(closer, turns.end);
        }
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
    /// no `.watermark()` holds that release back. All that an outer join has to
    /// give alone comes out: nothing can match it any more.
    fn end_of_waits(&self, closer: &WindowCloser) -> Option<DateTime<Utc>> {
        if closer.unmatched.is_some() {
            return Some(DateTime::<Utc>::MAX_UTC);
        }
        let latest = closer
            .sources
            .iter()
            .filter_map(|(source, _)| self.source_clocks.get(source.as_str()).copied())
            .max();
        let sase = self.streams.get(&closer.stream)?.sase_engine.as_ref()?;
        latest.max(sase.held_at_restore()).max(sase.max_timestamp)
    }

    /// The stream whose turn it is reads `given`, under the meter of its
    /// input event. It has read all that came in dated before it.
    fn read_in_turn(
        &mut self,
        given: Given,
        turns: &mut Turns,
        inputs: &mut Inputs,
    ) -> Result<(), EngineError> {
        let _input = inputs.lend(given.input);
        // An input event finds the clocks as they stand where nothing waits.
        // A result, and what has waited, finds them no further than its time,
        // or where they stood before the call.
        let result = given.turn.from.0 > 0 || given.turn.passed > 0;
        let at = given.at();
        // As in a pass, where nothing waits: a close's result finds them no
        // further than the close, and what an event brings, where they stand.
        let as_in_a_pass = !turns.end && !turns.seats[turns.now].waits;
        let closed = (given.turn.from.0 > 0).then_some(given.turn.due);
        let own = self.step_inputs.as_ref().map(|steps| &steps.own);
        if as_in_a_pass
            && own.is_some_and(|own| own.contains(&*given.event.event_type))
            && !given.event.time_unreadable()
        {
            turns.note_read(&given.event.event_type, at);
        }
        self.through.at_hand(&given.event);
        for &place in given.refused.iter().flat_map(|places| &**places) {
            self.through.refuse(place);
        }
        let late = given.turn.late;
        let (event, source) = turns.read(given);
        let seat = &mut turns.seats[turns.now];
        let Some(stream) = self.streams.get_mut(&seat.name) else {
            return Ok(());
        };
        if let Some(seen) = &mut seat.seen {
            seen.through = seen.through.max(at);
        }
        let seen = seat.seen.as_ref();
        let upto = if as_in_a_pass {
            closed
        } else {
            (seen.is_some() || (result && !turns.end)).then_some(at)
        };
        let times = StepTimes {
            upto: upto.unwrap_or(DateTime::<Utc>::MAX_UTC),
            from: turns.end.then_some(at),
            seen,
            late,
            read_of_own: as_in_a_pass.then_some(&*turns.read_of_own),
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
        self.late_waits |= has_late_waits(stream);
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
                let late = if turns.end {
                    None
                } else {
                    self.note_made(event)
                };
                turns.give(event, i, source, late);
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
        // A pattern that ends on an absence gives what it makes of what it has
        // yet to read at the deadline of the run, as it gives the others.
        let unread = seat.inbox.makes_from(1).zip(horizon);
        let unread = unread.map(|(at, horizon)| Owed {
            at,
            due: at,
            from: seat.place + 1,
            by: horizon.by,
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
        // Once as something begins to wait, and again where something is to be
        // read before what the stream has read since.
        let anew = seat.seen.as_ref().is_none_or(|seen| {
            // `None` is after any time.
            limit.is_some_and(|limit| limit < seen.through)
        });
        let seen = (behind && seat.waits && anew).then(|| {
            let times = StepTimes {
                upto: limit.unwrap_or(DateTime::<Utc>::MAX_UTC),
                seen: seat.seen.as_ref(),
                ..step_times!(self)
            };
            let steps = stream
                .sase_engine
                .as_ref()
                .map_or(0, |s| s.step_types().len());
            Seen {
                steps: (0..steps).map(|step| times.of(&seat.name, step)).collect(),
                through: DateTime::<Utc>::MIN_UTC,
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
