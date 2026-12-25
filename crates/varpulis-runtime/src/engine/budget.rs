//! What one evaluation of VPL may spend, and what one input event may
//! spend across the evaluations it causes (ADR-009).
//!
//! An outermost evaluation is one expression or one call the engine
//! evaluates: a `.where()` on an event, the fields of an `.emit()` or of a
//! `.select()` on an event, the call of a `.process()` function, a sequence
//! step's condition, a top-level variable's initial value, an alert's
//! message, the line `.print()` writes for an event, the text `.log()`
//! writes, the topic a `.to()` computes for an event. Each one starts with a
//! full [`EvalBudget`]:
//!
//! - **steps**: a step is a unit of work bounded by a constant, whatever
//!   the size of the program and of its input: a node of an expression
//!   evaluated, a statement run, a condition of an `if` or of an `elif`
//!   evaluated, a loop pass, a user-function call, an element a built-in
//!   function or the nesting check works through (an element of a list or a
//!   map, a part `split` makes, a match `replace` replaces, a comparison
//!   `unique` makes), or 256 bytes read, hashed, compared or copied (the
//!   pattern of a search each time it is searched for). What a regular
//!   expression pays is in `evaluator/regex.rs`;
//! - **bytes**: what every value the evaluation builds allocates, paid
//!   before it is allocated: a string's bytes, a list's own allocation and
//!   its slots, a map's own allocation, its table and its entries, an
//!   emitted event at the size it takes once emitted, each allocation a
//!   list, a map or a text grows into, the scratch space of `unique`,
//!   `sort`, the functions that read a list's numbers and the aggregates
//!   over a Kleene closure's events. A string, a list and a map are shared:
//!   one that is read and kept, put in a list, passed or returned is none
//!   built. A function that changes one in place (`push`, `set`, `sort`)
//!   builds its own first when something else holds it: the slots or the
//!   entries, whose values are shared. A text made of pieces is written in a
//!   buffer of the thread, then takes the allocation it paid for: the
//!   buffer is no longer than the text, and a thread keeps 64 KiB of it.
//!   What the evaluator allocates for its own work on a node, whose size
//!   follows the program and not its input, is freed when the node ends and
//!   paid for by the node's steps.
//!
//! A list or a map that an evaluation gives to a top-level variable, or to an
//! aggregate as its argument, is in no event that the input event pays for:
//! it takes at most the evaluation's bytes, written out in full, and at least
//! a step for each element in it and for each 256 bytes of its strings and of
//! its names.
//!
//! The lists and maps an evaluation builds nest at most
//! [`MAX_VALUE_DEPTH`] levels. An evaluation that runs out of either budget,
//! or would build a value nested deeper, is cut, as one whose user-function
//! calls nest past `MAX_CALL_DEPTH` is: it has no value, and it counts in
//! `LossCounters::calls_cut`.
//!
//! # The input event's budget
//!
//! One input event may cause any number of evaluations: in each stream that
//! reads it and in each stream below, in each run of a pattern it is offered
//! to. Each of them spends from the input event's budget too (an
//! [`EvalBudget`], [`EvalBudget::EVENT_DEFAULT`] unless the engine sets its
//! own):
//!
//! - **steps**: the steps each evaluation takes come off the input event's;
//! - **bytes**: an event emitted while the input event is handled (by an
//!   `emit` statement, an `.emit()` or a `.select()`) is held until the input
//!   event is done, in the lists between the stages and in the output. It
//!   comes off the input event's bytes at its size written out in full: the
//!   event and its table of fields, and the names and the values in it as if
//!   it shared none of them, for each goes whole into every output and every
//!   snapshot that has it. A name counts at its length wherever it is written:
//!   that of a field, and that of an entry of a map at any depth. Each copy of
//!   an event that the engine makes and holds until the input event is done
//!   comes off them too, at the same size: an event a stream passes on under
//!   its own name, the output's copy of an event that something else still
//!   holds, the copy a `.score()` adds its fields to, the copy of a late
//!   event a side output takes. Every event emitted counts once until the
//!   input event is done, even if a later operator drops it; the events of
//!   an evaluation that is cut are not emitted and do not count. What an
//!   evaluation builds and frees along the way is bounded by its own bytes,
//!   and so are the events that it emits, all together, at that same size.
//!
//! A match, of a pattern or of a join, takes a step for each of its fields and
//! for each event it is made of, and its bytes for as long as something holds
//! it: they come back then ([`lend`]), since the matches of an event are made
//! one at a time. The names that these give to their fields are made once an
//! input event, and stay paid ([`number`]). What an `.aggregate()` makes pays
//! the bytes that the result of a join does, and no step: there is one at most
//! for each event of a window, which brought its steps (below), or is a match
//! that paid for its own. All of it is in `evaluator/matches.rs`.
//!
//! To compare two values, or to hash one, is to walk through a list, a map or
//! a long text. A walk that the engine makes outside an expression, for a
//! sequence's step, for a key or for `count_distinct`, is an evaluation of its
//! own (`evaluator/walks.rs`), and takes the steps that it takes in one.
//!
//! An evaluation starts with the lesser of its own budget and what the
//! input event has left. One that goes past what the input event has left is
//! cut, for the input event's budget. An `.emit()` that computes no field,
//! whose event would go past the bytes the input event has left, emits
//! nothing, and counts as a cut too. A match or a copy past the bytes the
//! input event has left is not made: it goes no further, and counts as a cut.
//!
//! An input event is an event given to the engine, each event of a batch
//! included, or a result that time gives: what a time window or a session
//! holds when time closes it, or the matches a pattern's absences complete
//! at once. Each starts with a whole budget.
//!
//! One that closes a window has [`WINDOW_EVENT`] steps more for each event
//! the window gives, whatever reads them: what follows the window in its
//! stream, and the streams below. It has [`WINDOW_EVENT_BYTES`] more for each
//! too, for what comes of it. For a count window it is the event that fills
//! it, each time it fills one, and those that it put there itself bring none:
//! its matches would bring the steps that bound them. A window that slides
//! gives the same events again, which bring their steps each time, and their
//! bytes once an input event. The matcher of a `.pattern()` reads all of a
//! window's events in one evaluation, which has as many steps more than its
//! own budget ([`enter_with`]). When the input
//! event's budget runs out before every event has been read, what an
//! `.aggregate()` computes of those that were has no value ([`ran_out`]).

use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering};

pub use varpulis_core::limits::MAX_VALUE_DEPTH;
use varpulis_core::parts::Held;

/// What one outermost evaluation may spend, or one input event across the
/// evaluations it causes: steps, and bytes.
///
/// An outermost evaluation is a `.where()` on one event, the fields of an
/// `.emit()` or of a `.select()` on one event, the call of a `.process()`
/// function, a sequence step's condition, a top-level variable's initial
/// value, an alert's message, the line `.print()` writes for one event, the
/// text `.log()` writes, the topic a `.to()` computes for one event, or a
/// walk through a list, a map or a long text that the engine makes for a key,
/// for `count_distinct` or for a comparison of a step. The calls it makes share
/// its budget. A step is a unit of work bounded by a constant: a node of an
/// expression, a statement run, a condition of an `if` or of an `elif`, a loop
/// pass, a user-function call, an element a built-in function or the nesting
/// check works through, 256 bytes read, hashed, compared or copied, or a byte
/// that `regex_match` searches. The bytes are what each value it builds
/// allocates, paid before the value is allocated; what it gives, the events it
/// emits all together or a value it keeps in a variable, takes no more than
/// them either, written out in full. An evaluation that goes past any of these
/// is cut: it has no value, and it counts in
/// [`LossCounters::calls_cut`](crate::LossCounters::calls_cut).
///
/// An input event's budget bounds the steps of all the evaluations it causes
/// and of the matches it completes, and the bytes of the events they emit,
/// their values included, written out in full, which are held until it is done,
/// with those of the matches held at once.
///
/// [`EvalBudget::DEFAULT`] sits above what the rules of the repository's
/// tests, examples and documentation take on the inputs the tests give them:
/// one million steps where the most any of them takes is 247 911, for a
/// pattern that an event brings, and 64 MiB where the most any of them builds
/// is about 520 KB.
/// An engine evaluates under its own budget
/// ([`Engine::set_eval_budget`](crate::Engine::set_eval_budget)), and
/// handles each input event under its own
/// ([`Engine::set_event_budget`](crate::Engine::set_event_budget)).
///
/// No value takes more than `isize::MAX` bytes, the most one allocation
/// may take: bytes past it are taken as `isize::MAX`. A budget past the
/// memory the host has bounds nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct EvalBudget {
    steps: u64,
    bytes: u64,
}

impl EvalBudget {
    /// One million steps and 64 MiB: what one evaluation may spend.
    pub const DEFAULT: Self = Self {
        steps: 1_000_000,
        bytes: 64 << 20,
    };

    /// 128 million steps and 256 MiB: what one input event may spend
    /// across the evaluations it causes.
    pub const EVENT_DEFAULT: Self = Self {
        steps: 128_000_000,
        bytes: 256 << 20,
    };

    /// A budget of `steps` steps and `bytes` bytes.
    pub const fn new(steps: u64, bytes: u64) -> Self {
        Self { steps, bytes }
    }

    /// The steps it allows.
    pub const fn steps(self) -> u64 {
        self.steps
    }

    /// The bytes it allows.
    pub const fn bytes(self) -> u64 {
        self.bytes
    }

    /// The budget, with bytes past what one allocation may take
    /// (`isize::MAX`) taken as that.
    const fn allocatable(self) -> Self {
        Self {
            steps: self.steps,
            bytes: if self.bytes > isize::MAX as u64 {
                isize::MAX as u64
            } else {
                self.bytes
            },
        }
    }
}

impl Default for EvalBudget {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// The steps an input event has beside its budget for each event of a window
/// it closes: a few searches of a regular expression in a line of a log, or
/// a few hundred nodes of expressions. A window holds as many events as come
/// before it closes, which no budget of its own size covers.
const WINDOW_EVENT: u64 = 5_000;

/// The bytes it has beside them: a result of a few fields, and what it is made
/// of. A window whose events each have a key of their own gives one for each.
const WINDOW_EVENT_BYTES: u64 = 2 << 10;

/// The steps beside a budget for `events` events of a window.
const fn window_steps(events: usize) -> u64 {
    WINDOW_EVENT.saturating_mul(events as u64)
}

/// Why an evaluation was cut.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Cut {
    /// User-function calls nested past `MAX_CALL_DEPTH`.
    Calls,
    /// The evaluation took all its steps.
    Steps,
    /// The values it built took all its bytes.
    Bytes,
    /// A value nested past [`MAX_VALUE_DEPTH`].
    Nesting,
    /// It went past what the input event that caused it had left: the steps
    /// of its evaluations and of its matches, or the bytes of the events it
    /// holds.
    Input,
}

/// What an input event has left of its budget: the steps its evaluations and
/// its matches may still take, and the bytes that the events made for it may
/// still hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Meter {
    steps: u64,
    bytes: u64,
    /// The budget it started with.
    budget: EvalBudget,
    /// Its number among all, by which what it paid for knows it ([`number`]): 0
    /// until something asks for it.
    number: u64,
}

impl Meter {
    /// No input event: an evaluation has its own budget alone (a program's
    /// load, a host that calls the evaluator itself).
    pub(crate) const NONE: Self = Self {
        steps: u64::MAX,
        bytes: u64::MAX,
        budget: EvalBudget::new(u64::MAX, u64::MAX),
        number: 0,
    };

    /// A whole `budget`, for an input event.
    pub(crate) const fn full(budget: EvalBudget) -> Self {
        let budget = budget.allocatable();
        Self {
            steps: budget.steps,
            bytes: budget.bytes,
            budget,
            number: 0,
        }
    }

    /// What is left of it: steps, then bytes.
    pub(crate) const fn left(self) -> (u64, u64) {
        (self.steps, self.bytes)
    }

    /// Its number, a new one when it has none.
    #[inline]
    fn number(&mut self) -> u64 {
        if self.number == 0 {
            self.number = NUMBER.fetch_add(1, Ordering::Relaxed) + 1;
        }
        self.number
    }

    /// Of `budget`, `steps` and `bytes` are left.
    pub(crate) const fn of(budget: EvalBudget, (steps, bytes): (u64, u64)) -> Self {
        Self {
            steps,
            bytes,
            budget,
            number: 0,
        }
    }

    /// With the steps that `events` events of a window it closes add, and the
    /// bytes of the `anew` among them that it had not been given yet.
    const fn with_window(mut self, events: usize, anew: usize) -> Self {
        let steps = window_steps(events);
        let bytes = WINDOW_EVENT_BYTES.saturating_mul(anew as u64);
        self.steps = self.steps.saturating_add(steps);
        self.bytes = self.bytes.saturating_add(bytes);
        self.budget.steps = self.budget.steps.saturating_add(steps);
        self.budget.bytes = self.budget.bytes.saturating_add(bytes);
        self
    }
}

/// The steps an outermost evaluation started with, and whether its steps,
/// and its bytes, were what the input event had left rather than its own
/// budget.
#[derive(Clone, Copy)]
struct Start {
    steps: u64,
    /// The bytes that the input event had left.
    input_bytes: u64,
    steps_by_input: bool,
    bytes_by_input: bool,
    /// Which evaluation of the thread it is.
    number: u64,
}

thread_local! {
    /// The budget each outermost evaluation on this thread starts with: the
    /// budget of the engine that runs on it.
    static LIMIT: Cell<EvalBudget> = const { Cell::new(EvalBudget::DEFAULT) };
    /// Steps left to the evaluation under way.
    static STEPS: Cell<u64> = const { Cell::new(EvalBudget::DEFAULT.steps) };
    /// Bytes left to the evaluation under way.
    static BYTES: Cell<u64> = const { Cell::new(EvalBudget::DEFAULT.bytes) };
    /// Why the evaluation under way was cut, the first reason only.
    static REASON: Cell<Option<Cut>> = const { Cell::new(None) };
    /// What the evaluation under way started with.
    static START: Cell<Start> = const {
        Cell::new(Start {
            steps: EvalBudget::DEFAULT.steps,
            input_bytes: u64::MAX,
            steps_by_input: false,
            bytes_by_input: false,
            number: 0,
        })
    };
    /// The steps it had left when it was cut: those before were taken.
    static LEFT_AT_CUT: Cell<u64> = const { Cell::new(0) };
    /// What the input event handled on this thread has left.
    static INPUT: Cell<Meter> = const { Cell::new(Meter::NONE) };
}

/// The last [`Meter::number`] given: an engine may go from one thread to
/// another while its runs hold matches.
static NUMBER: AtomicU64 = AtomicU64::new(0);

/// Make `budget` the one each outermost evaluation on this thread starts
/// with, until the guard returned is dropped, which puts back the one
/// before. An engine enters its own at each of its entry points, so two
/// engines on one thread each evaluate under theirs.
#[inline]
pub(crate) fn enter(budget: EvalBudget) -> Entered {
    Entered {
        before: LIMIT.with(|l| l.replace(budget.allocatable())),
    }
}

/// Give the one evaluation that reads `events` events of a window, made
/// while the guard returned lives, the steps they add beside its own budget.
pub(crate) fn enter_with(events: usize) -> Entered {
    let budget = limit();
    enter(EvalBudget {
        steps: budget.steps.saturating_add(window_steps(events)),
        ..budget
    })
}

/// The budget of an engine's entry point, in force on its thread while it
/// lives (see [`enter`]).
#[must_use]
pub(crate) struct Entered {
    before: EvalBudget,
}

impl Drop for Entered {
    #[inline]
    fn drop(&mut self) {
        LIMIT.with(|l| l.set(self.before));
    }
}

/// While it lives, the meter it lends is the input event's on this thread:
/// the evaluations made meanwhile spend from it. Dropped, it gives the
/// meter back with what was spent, and puts back the one before.
#[must_use]
pub(crate) struct Lent<'m> {
    meter: &'m mut Meter,
    before: Meter,
}

impl<'m> Lent<'m> {
    /// Lend `meter` to the evaluations on this thread.
    #[inline]
    pub(crate) fn new(meter: &'m mut Meter) -> Self {
        let before = INPUT.with(|i| i.replace(*meter));
        Self { meter, before }
    }
}

impl Drop for Lent<'_> {
    #[inline]
    fn drop(&mut self) {
        *self.meter = INPUT.with(|i| i.replace(self.before));
    }
}

/// The input events of a batch, each with what it has left. The events
/// they cause carry the index of their input event, and are handled under
/// its meter.
#[derive(Default)]
pub(crate) struct Inputs {
    budget: EvalBudget,
    meters: Vec<Meter>,
    /// The last number given when the last of them came: a meter whose number
    /// is no greater takes another ([`number`]).
    numbered: u64,
}

/// The index of an input event in its batch's [`Inputs`].
pub(crate) type InputId = usize;

impl Inputs {
    /// No input event yet; each one added starts with a whole `budget`.
    pub(crate) fn new(budget: EvalBudget, capacity: usize) -> Self {
        Self {
            budget,
            meters: Vec::with_capacity(capacity),
            numbered: 0,
        }
    }

    /// One more input event, with a whole budget.
    pub(crate) fn add(&mut self) -> InputId {
        self.add_window(0)
    }

    /// One more input event, a time window or a session that time closes, or
    /// the one event that an outer join gives alone: a whole budget, and what
    /// its `events` events add.
    pub(crate) fn add_window(&mut self, events: usize) -> InputId {
        self.number_anew();
        self.meters
            .push(Meter::full(self.budget).with_window(events, events));
        self.meters.len() - 1
    }

    /// Those that come before this have another number from here on.
    fn number_anew(&mut self) {
        self.numbered = NUMBER.load(Ordering::Relaxed);
    }

    /// One more input event, which has `meter` left.
    pub(crate) fn add_meter(&mut self, meter: Meter) -> InputId {
        self.meters.push(meter);
        self.meters.len() - 1
    }

    /// What input `id` has left.
    pub(crate) fn left(&self, id: InputId) -> Meter {
        self.meters[id]
    }

    /// Another call begins: each input event added from here on starts with a
    /// whole `budget`.
    pub(crate) fn next_call(&mut self, budget: EvalBudget) {
        self.budget = budget;
        self.number_anew();
    }

    pub(crate) const fn len(&self) -> usize {
        self.meters.len()
    }

    /// Forget them all.
    pub(crate) fn clear(&mut self) {
        self.meters.clear();
    }

    /// Handle the events of input `id` under its meter while the guard
    /// returned lives.
    #[inline]
    pub(crate) fn lend(&mut self, id: InputId) -> Option<Lent<'_>> {
        let meter = self.meters.get_mut(id)?;
        if meter.number <= self.numbered {
            meter.number = 0;
        }
        Some(Lent::new(meter))
    }
}

/// Handle what follows, while the guard lives, as an input event with a
/// whole `budget` of its own, or, with `None`, outside any input event,
/// where each evaluation has its own budget alone. Dropped, it puts back
/// the input event before.
pub(crate) fn begin_input(budget: Option<EvalBudget>) -> Begun {
    let meter = budget.map_or(Meter::NONE, Meter::full);
    Begun {
        before: INPUT.with(|i| i.replace(meter)),
    }
}

/// The input event handled on this thread filled a count window, which gives
/// `events` events that came with others before it, `anew` of them for the first
/// time: it has the steps, and the bytes, that they add. Those that it put there
/// itself, it pays for as it does without a window.
pub(crate) fn fill_window(events: usize, anew: usize) {
    INPUT.with(|i| i.set(i.get().with_window(events, anew)));
}

/// An input event begun by [`begin_input`], handled while it lives.
#[must_use]
pub(crate) struct Begun {
    before: Meter,
}

impl Drop for Begun {
    #[inline]
    fn drop(&mut self) {
        INPUT.with(|i| i.set(self.before));
    }
}

/// What follows, while the guard lives, reads events that a pattern has kept
/// since others came, and not the input event handled on this thread: each
/// evaluation has its own budget alone, and takes nothing from what that one has
/// left. Dropped, that one goes on from where it was, with the bytes that its
/// matches have given back meanwhile ([`lend`]).
pub(super) fn apart() -> Apart {
    INPUT.with(|i| {
        let before = i.get();
        i.set(Meter {
            steps: u64::MAX,
            bytes: UNSPENT,
            ..before
        });
        Apart { before }
    })
}

/// The bytes of an input event that pays for nothing ([`apart`]): no evaluation
/// has more of its own, and there is room for those that come back.
const UNSPENT: u64 = isize::MAX as u64;

/// What the input event had left as [`apart`] began.
#[must_use]
pub(super) struct Apart {
    before: Meter,
}

impl Drop for Apart {
    #[inline]
    fn drop(&mut self) {
        INPUT.with(|i| {
            let now = i.get();
            let back = now.bytes.saturating_sub(UNSPENT);
            i.set(Meter {
                steps: self.before.steps,
                bytes: self.before.bytes.saturating_add(back),
                ..now
            });
        });
    }
}

/// Forget the input event this thread was handling: for an entry point of
/// a wasm instance after a trap, which unwinds without running a
/// destructor.
pub(crate) fn reset_input() {
    INPUT.with(|i| i.set(Meter::NONE));
}

/// The number of the input event handled on this thread, that no other has.
///
/// What it has paid for once, it knows by this number. One whose events wait to
/// be read is handled again after others came, maybe in another call, and a
/// snapshot taken in between keeps what it has left, and not what it paid for:
/// it has another number each time that another input event has come, or that a
/// call begins, and pays again for what it finds.
#[inline]
pub(crate) fn number() -> u64 {
    INPUT.with(|i| {
        let mut input = i.get();
        let number = input.number();
        i.set(input);
        number
    })
}

/// The budget the next outermost evaluation on this thread starts with.
pub(crate) fn limit() -> EvalBudget {
    LIMIT.with(Cell::get)
}

/// Start an outermost evaluation: its whole budget, or what the input event
/// has left when that is less; no reason to cut.
#[inline]
pub(super) fn refill() {
    let budget = LIMIT.with(Cell::get);
    let input = INPUT.with(Cell::get);
    let start = Start {
        steps: budget.steps.min(input.steps),
        input_bytes: input.bytes,
        steps_by_input: input.steps < budget.steps,
        bytes_by_input: input.bytes < budget.bytes,
        number: evaluation() + 1,
    };
    STEPS.with(|s| s.set(start.steps));
    BYTES.with(|b| b.set(budget.bytes.min(input.bytes)));
    START.with(|s| s.set(start));
    REASON.with(|r| r.set(None));
}

/// End an outermost evaluation: the steps it took come off the input
/// event's. A cut one took those it had taken when it was cut.
#[inline]
pub(super) fn settle() {
    let left = if REASON.with(Cell::get).is_some() {
        LEFT_AT_CUT.with(Cell::get)
    } else {
        STEPS.with(Cell::get)
    };
    let taken = START.with(Cell::get).steps.saturating_sub(left);
    INPUT.with(|i| {
        let mut input = i.get();
        input.steps = input.steps.saturating_sub(taken);
        i.set(input);
    });
}

/// Which evaluation of the thread is under way: each outermost one has its
/// own number.
#[inline]
pub(super) fn evaluation() -> u64 {
    START.with(Cell::get).number
}

/// The steps the evaluation under way has left.
#[inline]
pub(super) fn steps_left() -> u64 {
    STEPS.with(Cell::get)
}

/// Take `n` steps, or none and `false` when fewer are left.
#[inline]
pub(super) fn take_steps(n: u64) -> bool {
    STEPS.with(|left| {
        let l = left.get();
        if n <= l {
            left.set(l - n);
            true
        } else {
            false
        }
    })
}

/// Take `n` bytes, or none and `false` when fewer are left.
#[inline]
pub(super) fn take_bytes(n: u64) -> bool {
    BYTES.with(|left| {
        let l = left.get();
        if n <= l {
            left.set(l - n);
            true
        } else {
            false
        }
    })
}

/// Take `n` bytes for an event the evaluation emits, from its own bytes and
/// from the input event's, or none and `false` when fewer are left. The
/// evaluation never has more bytes than the input event, so one check
/// does for both.
#[inline]
pub(super) fn take_kept(n: u64) -> bool {
    if !take_bytes(n) {
        return false;
    }
    INPUT.with(|i| {
        let mut input = i.get();
        input.bytes = input.bytes.saturating_sub(n);
        i.set(input);
    });
    true
}

/// Take `n` bytes from the input event's alone, for the names and the values
/// of an event the evaluation emits, which it paid for as it built them, or
/// shares; or none and `false` when fewer are left. The evaluation then has
/// no more bytes than the input event has left, so that one check still does
/// for both in [`take_kept`].
#[inline]
pub(super) fn take_held(n: u64) -> bool {
    let left = INPUT.with(|i| {
        let mut input = i.get();
        if n > input.bytes {
            return None;
        }
        input.bytes -= n;
        i.set(input);
        Some(input.bytes)
    });
    let Some(left) = left else {
        return false;
    };
    BYTES.with(|b| {
        if b.get() > left {
            b.set(left);
            START.with(|s| {
                let mut start = s.get();
                start.bytes_by_input = true;
                s.set(start);
            });
        }
    });
    true
}

/// The bytes the input event handled on this thread has left.
#[inline]
pub(crate) fn input_bytes() -> u64 {
    INPUT.with(|i| i.get().bytes)
}

/// The bytes that the events of the evaluation under way may still take,
/// written out in full: what the input event has left, or what those it
/// emitted already leave of an evaluation's bytes, when that is less.
#[inline]
pub(super) fn bytes_to_emit() -> u64 {
    let left = input_bytes();
    let emitted = START.with(Cell::get).input_bytes.saturating_sub(left);
    left.min(limit().bytes.saturating_sub(emitted))
}

/// Give back to the input event `n` bytes taken for events which are not
/// emitted after all: by [`keep`], or by [`take_kept`] and [`take_held`]
/// in an evaluation that was cut.
#[cold]
pub(crate) fn give_back(n: u64) {
    INPUT.with(|i| {
        let mut input = i.get();
        input.bytes = input.bytes.saturating_add(n);
        i.set(input);
    });
}

/// Take `n` bytes from the input event's for an event emitted outside any
/// evaluation, or none and `false` when fewer are left.
#[inline]
pub(crate) fn keep(n: u64) -> bool {
    INPUT.with(|i| {
        let mut input = i.get();
        if n <= input.bytes {
            input.bytes -= n;
            i.set(input);
            true
        } else {
            false
        }
    })
}

/// Take `n` steps from the input event's, for what the engine does for it
/// outside any evaluation, or none and `false` when fewer are left.
#[inline]
pub(crate) fn spend(n: u64) -> bool {
    INPUT.with(|i| {
        let mut input = i.get();
        if n > input.steps {
            return false;
        }
        input.steps -= n;
        i.set(input);
        true
    })
}

/// Take `steps` steps from the input event's for a match, and `bytes` bytes,
/// which it has for as long as something holds it: they come back as what this
/// gives is dropped, unless it is [kept](Held::keep), and to no other input
/// event. [`Cut::Steps`] when fewer steps are left, and none is taken;
/// [`Cut::Bytes`] when fewer bytes are, and the steps are taken.
pub(crate) fn lend(steps: u64, bytes: u64) -> Result<Held, Cut> {
    INPUT.with(|i| {
        let mut input = i.get();
        if steps > input.steps {
            return Err(Cut::Steps);
        }
        input.steps -= steps;
        let lent = if bytes > input.bytes {
            Err(Cut::Bytes)
        } else {
            input.bytes -= bytes;
            Ok(Held::new(bytes, input.number(), take_back))
        };
        i.set(input);
        lent
    })
}

/// Take `n` bytes more for the match that has `held`, or none and `false` when
/// fewer are left.
pub(crate) fn lend_more(held: &Held, n: u64) -> bool {
    let taken = keep(n);
    if taken {
        held.add(n);
    }
    taken
}

/// The input event `number` has back `bytes` bytes that it [lent](lend),
/// when it is the one handled on this thread.
fn take_back(number: u64, bytes: u64) {
    INPUT.with(|i| {
        let mut input = i.get();
        if input.number == number {
            input.bytes = input.bytes.saturating_add(bytes);
            i.set(input);
        }
    });
}

/// The evaluation under way is cut, for `reason` unless it was already:
/// nothing more of it may be paid for, so every loop and built-in stops at
/// its next step. Out of steps, or of bytes, that were what the input event
/// had left, it is cut for the input event's budget.
pub(super) fn exhaust(reason: Cut) {
    REASON.with(|r| {
        if r.get().is_none() {
            let start = START.with(Cell::get);
            let reason = match reason {
                Cut::Steps if start.steps_by_input => Cut::Input,
                Cut::Bytes if start.bytes_by_input => Cut::Input,
                other => other,
            };
            LEFT_AT_CUT.with(|l| l.set(STEPS.with(Cell::get)));
            r.set(Some(reason));
        }
    });
    STEPS.with(|s| s.set(0));
    BYTES.with(|b| b.set(0));
}

/// What [`report`] logs once in a while: the evaluations cut on this thread
/// since its last line.
#[derive(Clone, Copy)]
struct Unreported {
    cuts: u64,
    #[cfg(not(target_arch = "wasm32"))]
    last: Option<std::time::Instant>,
    #[cfg(target_arch = "wasm32")]
    total: u64,
}

thread_local! {
    static UNREPORTED: Cell<Unreported> = const {
        Cell::new(Unreported {
            cuts: 0,
            #[cfg(not(target_arch = "wasm32"))]
            last: None,
            #[cfg(target_arch = "wasm32")]
            total: 0,
        })
    };
    /// See [`ran_out`].
    static RAN_OUT: Cell<u64> = const { Cell::new(0) };
}

/// The cuts of this thread that were for the input event's budget: of the
/// evaluations, and of the events held outside them. Monotonic. Another
/// number after than before means that an event was not read, or was dropped,
/// for want of budget and not for what it holds: what is computed of the
/// events left would be a number of some of them.
#[inline]
pub(crate) fn ran_out() -> u64 {
    RAN_OUT.with(Cell::get)
}

/// How often a thread logs the evaluations it cut, at most.
#[cfg(not(target_arch = "wasm32"))]
const REPORT_EVERY: std::time::Duration = std::time::Duration::from_secs(10);

/// An outermost evaluation was cut: log why, at most once every ten seconds
/// per thread, with the number cut since the last line. WebAssembly has no
/// clock to read here: it logs the 1st, 2nd, 4th, 8th... cut.
pub(super) fn report() {
    report_cuts(REASON.with(Cell::get).unwrap_or(Cut::Calls), 1);
}

/// [`report`], for `cuts` cuts for `reason`. Those for the input event's
/// budget count in [`ran_out`].
pub(super) fn report_cuts(reason: Cut, cuts: u64) {
    if reason == Cut::Input {
        RAN_OUT.with(|r| r.set(r.get() + cuts));
    }
    UNREPORTED.with(|u| {
        let mut state = u.get();
        state.cuts += cuts;
        #[cfg(not(target_arch = "wasm32"))]
        let due = {
            let now = std::time::Instant::now();
            let due = state
                .last
                .is_none_or(|last| now.duration_since(last) >= REPORT_EVERY);
            if due {
                state.last = Some(now);
            }
            due
        };
        #[cfg(target_arch = "wasm32")]
        let due = {
            state.total += 1;
            state.total.is_power_of_two()
        };
        if due {
            tracing::warn!(
                "an evaluation or a match was cut ({} on this thread since the last such line): {}",
                state.cuts,
                why(reason)
            );
            state.cuts = 0;
        }
        u.set(state);
    });
}

/// What `reason` means, in words, under the budgets in force.
fn why(reason: Cut) -> String {
    match reason {
        Cut::Calls => format!(
            "user-function calls nested deeper than {}",
            super::evaluator::MAX_CALL_DEPTH
        ),
        Cut::Steps => format!(
            "it took more than its {} steps (a node of an expression, a statement, a condition of \
             an if or an elif, a loop pass, a call, an element a built-in function or the nesting \
             check works through, or 256 bytes read, hashed, compared or copied, each take one; \
             regex_match takes those of its search, and those of compiling a pattern that the \
             program does not write)",
            limit().steps
        ),
        Cut::Bytes => format!(
            "the values it built, or what it gives written out in full, took more than its {} bytes",
            limit().bytes
        ),
        Cut::Nesting => format!("a list or map in it nested deeper than {MAX_VALUE_DEPTH} levels"),
        Cut::Input => {
            let budget = INPUT.with(Cell::get).budget;
            format!(
                "the input event's budget ran out: {} steps across the evaluations it causes and \
                 the matches it completes, {} bytes of the events made for it",
                budget.steps, budget.bytes
            )
        }
    }
}

/// Whether the latest outermost evaluation on this thread was cut.
pub(super) fn was_cut() -> bool {
    REASON.with(Cell::get).is_some()
}

/// Why the latest outermost evaluation on this thread was cut, in words,
/// for an error that names it: `None` when it was not cut.
pub(crate) fn reason_text() -> Option<String> {
    REASON.with(Cell::get).map(why)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_budget_spent_is_refilled_for_the_next_evaluation() {
        let _budget = enter(EvalBudget::new(10, 100));
        refill();
        assert!(take_steps(10));
        assert!(!take_steps(1));
        assert!(take_bytes(60));
        assert!(!take_bytes(41));
        refill();
        assert!(take_steps(10));
        assert!(take_bytes(100));
    }

    #[test]
    fn an_entered_budget_holds_until_its_guard_is_dropped() {
        let outer = enter(EvalBudget::new(10, 100));
        {
            let _inner = enter(EvalBudget::new(20, 200));
            assert_eq!(limit(), EvalBudget::new(20, 200));
        }
        assert_eq!(limit(), EvalBudget::new(10, 100));
        drop(outer);
        assert_eq!(limit(), EvalBudget::DEFAULT);
    }

    #[test]
    fn a_cut_leaves_nothing_to_spend_and_keeps_its_first_reason() {
        refill();
        exhaust(Cut::Bytes);
        exhaust(Cut::Steps);
        assert!(!take_steps(1));
        assert!(!take_bytes(1));
        assert!(reason_text().unwrap().contains("bytes"));
        refill();
        assert!(reason_text().is_none());
    }

    #[test]
    fn bytes_past_one_allocation_are_taken_as_the_most_it_may_take() {
        let _budget = enter(EvalBudget::new(u64::MAX, u64::MAX));
        refill();
        assert!(!take_bytes(u64::MAX));
        refill();
        assert!(take_bytes(isize::MAX as u64));
        let mut meter = Meter::full(EvalBudget::new(u64::MAX, u64::MAX));
        let _input = Lent::new(&mut meter);
        refill();
        assert!(!take_kept(u64::MAX));
        refill();
        assert!(take_kept(isize::MAX as u64));
    }

    #[test]
    fn an_evaluation_starts_with_what_the_input_event_has_left_when_less() {
        let _budget = enter(EvalBudget::new(10, 100));
        let mut meter = Meter::full(EvalBudget::new(25, 150));
        {
            let _input = Lent::new(&mut meter);
            for _ in 0..2 {
                refill();
                assert!(take_steps(10));
                assert!(take_kept(60));
                settle();
            }
            // 5 steps and 30 bytes left: the third evaluation has those.
            refill();
            assert!(take_steps(5));
            assert!(!take_steps(1));
            assert!(reason_text().is_none());
            exhaust(Cut::Steps);
            assert!(reason_text().unwrap().contains("input event's budget"));
            settle();
            refill();
            assert!(!take_steps(1));
            settle();
        }
        assert_eq!(meter.steps, 0);
        assert_eq!(meter.bytes, 30);
        // Without an input event, an evaluation has its own budget.
        refill();
        assert!(take_steps(10));
        assert!(take_bytes(100));
    }

    #[test]
    fn an_evaluation_cut_takes_from_the_input_event_only_the_steps_it_took() {
        let _budget = enter(EvalBudget::new(10, 100));
        let mut meter = Meter::full(EvalBudget::new(100, 1000));
        {
            let _input = Lent::new(&mut meter);
            refill();
            assert!(take_steps(4));
            // Cut on its own bytes: 4 steps taken.
            assert!(!take_bytes(101));
            exhaust(Cut::Bytes);
            assert!(reason_text().unwrap().contains("bytes"));
            assert!(!reason_text().unwrap().contains("input"));
            settle();
            // Cut on its own steps: all 10.
            refill();
            assert!(take_steps(10));
            assert!(!take_steps(1));
            exhaust(Cut::Steps);
            assert!(!reason_text().unwrap().contains("input"));
            settle();
        }
        assert_eq!(meter.steps, 86);
    }

    #[test]
    fn an_event_emitted_outside_an_evaluation_takes_from_the_input_events_bytes() {
        let mut meter = Meter::full(EvalBudget::new(10, 100));
        {
            let _input = Lent::new(&mut meter);
            assert!(keep(60));
            assert!(!keep(41));
            // An event not emitted after all gives back what it took.
            give_back(60);
            assert!(keep(100));
        }
        assert_eq!(meter.bytes, 0);
        // Without an input event, nothing bounds it.
        assert!(keep(u64::MAX / 2));
    }

    #[test]
    fn the_values_an_evaluation_holds_come_off_the_input_events_bytes_alone() {
        let _budget = enter(EvalBudget::new(10, 100));
        let mut meter = Meter::full(EvalBudget::new(10, 1000));
        {
            let _input = Lent::new(&mut meter);
            refill();
            // 60 bytes built, then held: the evaluation has 40 left, the
            // input event 940.
            assert!(take_bytes(60));
            assert!(take_held(60));
            assert!(!take_held(941));
            assert!(take_bytes(40));
            assert!(!take_bytes(1));
            settle();
            // Held past what it built, the evaluation keeps no more than
            // the input event has left: 10 built, 900 held, 40 left.
            refill();
            assert!(take_bytes(10));
            assert!(take_held(900));
            assert!(!take_bytes(41));
            exhaust(Cut::Bytes);
            assert!(reason_text().unwrap().contains("input event's budget"));
            settle();
        }
        assert_eq!(meter.bytes, 40);
        // Without an input event, nothing bounds it.
        refill();
        assert!(take_held(u64::MAX / 2));
    }

    #[test]
    fn a_window_adds_steps_and_bytes_for_each_event_it_gives() {
        let mut inputs = Inputs::new(EvalBudget::new(10, 100), 2);
        let (event, close) = (inputs.add(), inputs.add_window(3));
        assert_eq!(inputs.meters[event], Meter::full(EvalBudget::new(10, 100)));
        let of_three = (10 + 3 * WINDOW_EVENT, 100 + 3 * WINDOW_EVENT_BYTES);
        assert_eq!(inputs.meters[close].left(), of_three);
        {
            // An event fills a window of two others, which slides then: it gives
            // one of the two again.
            let _input = inputs.lend(event);
            fill_window(2, 2);
            fill_window(1, 0);
            refill();
            assert!(take_steps(10 + 3 * WINDOW_EVENT));
            assert!(keep(100 + 2 * WINDOW_EVENT_BYTES) && !keep(1));
            exhaust(Cut::Steps);
            // The line says what it had in all.
            let reason = reason_text().unwrap();
            let had = [" 15010 steps", " 4196 bytes"];
            assert!(had.iter().all(|had| reason.contains(had)), "{reason}");
            settle();
        }
        assert_eq!(inputs.meters[event].left(), (0, 0));
        // Outside an input event, there is nothing to add to.
        fill_window(usize::MAX, usize::MAX);
        assert_eq!(INPUT.with(Cell::get), Meter::NONE);
    }

    /// What an input event paid for once, it finds again by its number while it
    /// is handled: not once another has come, nor in another call.
    #[test]
    fn an_input_event_has_another_number_after_the_next_one() {
        let budget = EvalBudget::new(10, 100);
        let mut inputs = Inputs::new(budget, 2);
        let numbered = |inputs: &mut Inputs, id| {
            let _input = inputs.lend(id);
            assert_eq!(number(), number());
            number()
        };
        let first = inputs.add();
        let mut seen = vec![numbered(&mut inputs, first)];
        assert_eq!(numbered(&mut inputs, first), seen[0]);
        let second = inputs.add();
        seen.push(numbered(&mut inputs, second));
        seen.push(numbered(&mut inputs, first));
        assert_eq!(numbered(&mut inputs, second), seen[1]);
        inputs.next_call(budget);
        seen.push(numbered(&mut inputs, second));
        seen.dedup();
        assert!(seen.len() == 4 && seen.is_sorted(), "{seen:?}");
        // What it took of its budget stays so.
        assert_eq!(inputs.left(first).left(), (10, 100));
    }

    #[test]
    fn an_evaluation_that_reads_a_window_has_the_steps_of_its_events() {
        let _budget = enter(EvalBudget::new(10, 100));
        {
            let _with = enter_with(4);
            assert_eq!(limit(), EvalBudget::new(10 + 4 * WINDOW_EVENT, 100));
            refill();
            assert!(take_steps(10 + 4 * WINDOW_EVENT));
            exhaust(Cut::Steps);
            assert!(reason_text().unwrap().contains(" 20010 steps"));
        }
        assert_eq!(limit(), EvalBudget::new(10, 100));
        let _with = enter_with(usize::MAX);
        assert_eq!(limit().steps, u64::MAX);
    }

    #[test]
    fn the_cuts_for_an_input_events_budget_are_counted_apart() {
        let before = ran_out();
        for reason in [Cut::Calls, Cut::Steps, Cut::Bytes, Cut::Nesting] {
            report_cuts(reason, 1);
        }
        assert_eq!(ran_out(), before);
        report_cuts(Cut::Input, 1);
        assert_eq!(ran_out(), before + 1);
        report_cuts(Cut::Input, 40);
        assert_eq!(ran_out(), before + 41);
    }

    #[test]
    fn what_is_asked_apart_takes_nothing_from_the_input_event() {
        let left = || INPUT.with(Cell::get).left();
        let ask = |steps: u64| {
            refill();
            let has = take_steps(steps);
            if !has {
                exhaust(Cut::Steps);
            }
            settle();
            (has, REASON.with(Cell::get))
        };
        let mut meter = Meter::full(EvalBudget::new(100, 1_000));
        let _input = Lent::new(&mut meter);
        let [dropped, held] = [600, 100].map(|bytes| lend(10, bytes).unwrap());
        assert_eq!(left(), (80, 300));
        {
            let _apart = apart();
            let _own = enter(EvalBudget::new(500, 500));
            // Each has its own budget, past what the input event has left.
            assert_eq!([ask(500), ask(500)], [(true, None); 2]);
            assert_eq!(ask(501), (false, Some(Cut::Steps)));
            drop(dropped);
        }
        // It has the bytes that a match gave back meanwhile.
        assert_eq!(left(), (80, 900));
        drop(held);
        assert_eq!(left(), (80, 1_000));
        assert_eq!(ask(81), (false, Some(Cut::Input)));

        let _outside = begin_input(None);
        drop(apart());
        assert_eq!(left(), Meter::NONE.left());
    }

    #[test]
    fn an_input_begun_holds_until_its_guard_is_dropped() {
        let mut meter = Meter::full(EvalBudget::new(10, 100));
        let _outer = Lent::new(&mut meter);
        {
            let _begun = begin_input(Some(EvalBudget::new(1, 1)));
            assert!(!keep(2));
            let _outside = begin_input(None);
            assert!(keep(1 << 40));
        }
        assert!(keep(100));
    }
}
