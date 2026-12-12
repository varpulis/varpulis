//! What one evaluation of VPL may spend (ADR-009).
//!
//! An outermost evaluation is one expression or one call the engine
//! evaluates: a `.where()` on an event, a field of an `.emit()` or of a
//! `.select()`, the call of a `.process()` function, a sequence step's
//! condition, a top-level variable's initial value, an alert's message.
//! Each one starts with a full [`EvalBudget`]:
//!
//! - **steps**: a step is a unit of work bounded by a constant, whatever
//!   the size of the program and of its input: a node of an expression
//!   evaluated, a statement run, a condition of an `if` or of an `elif`
//!   evaluated, a loop pass, a user-function call, an element a built-in
//!   function or the nesting check works through (an element of a list or a
//!   map, a part `split` makes, a match `replace` replaces, a comparison
//!   `unique` makes), or 256 bytes read, hashed, compared or copied (the
//!   pattern of a search each time it is searched for). Matching a regular
//!   expression is the one exception;
//! - **bytes**: what every value the evaluation builds allocates, paid
//!   before it is allocated: a string's bytes, a list's own allocation and
//!   its slots, a map's own allocation, its table and its entries, an
//!   emitted event at the size it takes once emitted, each allocation a
//!   list, a map or a text grows into, the scratch space of `unique`,
//!   `sort`, the functions that read a list's numbers and the aggregates
//!   over a Kleene closure's events. The evaluator copies a value when it
//!   reads one it keeps, and pays for the copy. What it allocates for its
//!   own work on a node, whose size follows the program and not its input,
//!   is freed when the node ends and paid for by the node's steps.
//!
//! The lists and maps an evaluation builds nest at most
//! [`MAX_VALUE_DEPTH`] levels. An evaluation that runs out of either budget,
//! or would build a value nested deeper, is cut, as one whose user-function
//! calls nest past `MAX_CALL_DEPTH` is: it has no value, and it counts in
//! `LossCounters::calls_cut`.

use std::cell::Cell;

/// What one outermost evaluation may spend: its steps and the bytes of the
/// values it builds.
///
/// An outermost evaluation is a `.where()` on one event, one field of an
/// `.emit()` or of a `.select()`, the call of a `.process()` function, a
/// sequence step's condition, a top-level variable's initial value or an
/// alert's message; the calls it makes share its budget. A step is a unit
/// of work bounded by a constant: a node of an expression, a statement run,
/// a condition of an `if` or of an `elif`, a loop pass, a user-function
/// call, an element a built-in function or the nesting check works through,
/// or 256 bytes read, hashed, compared or copied (matching a regular
/// expression is the one exception). The bytes are what each value it
/// builds allocates, paid before the value is allocated. An evaluation that
/// goes past either is cut: it has no value, and it counts in
/// [`LossCounters::calls_cut`](crate::LossCounters::calls_cut).
///
/// [`EvalBudget::DEFAULT`] sits far above what the rules of the
/// repository's tests, examples and documentation take on the inputs the
/// tests give them: one million steps where the most any of them takes is
/// 10 045, and 64 MiB where the most any of them builds is about 470 KB.
/// An engine evaluates under its own budget
/// ([`Engine::set_eval_budget`](crate::Engine::set_eval_budget)).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct EvalBudget {
    steps: u64,
    bytes: u64,
}

impl EvalBudget {
    /// One million steps and 64 MiB.
    pub const DEFAULT: Self = Self {
        steps: 1_000_000,
        bytes: 64 << 20,
    };

    /// A budget of `steps` steps and `bytes` bytes per evaluation.
    pub const fn new(steps: u64, bytes: u64) -> Self {
        Self { steps, bytes }
    }

    /// The steps one evaluation may take.
    pub const fn steps(self) -> u64 {
        self.steps
    }

    /// The bytes of values one evaluation may build.
    pub const fn bytes(self) -> u64 {
        self.bytes
    }
}

impl Default for EvalBudget {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// How deep the lists and maps an evaluation builds or reads may nest: a
/// list of numbers is one level, a list of such lists two. A message's
/// values nest 32 levels at most when they are decoded.
pub const MAX_VALUE_DEPTH: usize = 64;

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
}

/// Make `budget` the one each outermost evaluation on this thread starts
/// with, until the guard returned is dropped, which puts back the one
/// before. An engine enters its own at each of its entry points, so two
/// engines on one thread each evaluate under theirs.
#[inline]
pub(crate) fn enter(budget: EvalBudget) -> Entered {
    Entered {
        before: LIMIT.with(|l| l.replace(budget)),
    }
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

/// `future`, run with `budget` in force on whichever thread polls it: an
/// asynchronous entry point may resume on another thread at each `.await`.
/// The future stays where its caller pinned it: an entry point's future is
/// large, and is not copied.
#[cfg(feature = "async-runtime")]
pub(crate) const fn scoped<F: std::future::Future>(
    budget: EvalBudget,
    future: std::pin::Pin<&mut F>,
) -> Scoped<'_, F> {
    Scoped { budget, future }
}

/// A future that enters its budget each time it is polled.
#[cfg(feature = "async-runtime")]
pub(crate) struct Scoped<'f, F> {
    budget: EvalBudget,
    future: std::pin::Pin<&'f mut F>,
}

#[cfg(feature = "async-runtime")]
impl<F: std::future::Future> std::future::Future for Scoped<'_, F> {
    type Output = F::Output;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<F::Output> {
        let _budget = enter(self.budget);
        self.future.as_mut().poll(cx)
    }
}

/// The budget the next outermost evaluation on this thread starts with.
pub(crate) fn limit() -> EvalBudget {
    LIMIT.with(Cell::get)
}

/// Start an outermost evaluation: a full budget, no reason to cut.
#[inline]
pub(super) fn refill() {
    let budget = LIMIT.with(Cell::get);
    STEPS.with(|s| s.set(budget.steps));
    BYTES.with(|b| b.set(budget.bytes));
    REASON.with(|r| r.set(None));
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

/// The evaluation under way is cut, for `reason` unless it was already:
/// nothing more of it may be paid for, so every loop and built-in stops at
/// its next step.
pub(super) fn exhaust(reason: Cut) {
    STEPS.with(|s| s.set(0));
    BYTES.with(|b| b.set(0));
    REASON.with(|r| {
        if r.get().is_none() {
            r.set(Some(reason));
        }
    });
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
}

/// How often a thread logs the evaluations it cut, at most.
#[cfg(not(target_arch = "wasm32"))]
const REPORT_EVERY: std::time::Duration = std::time::Duration::from_secs(10);

/// An outermost evaluation was cut: log why, at most once every ten seconds
/// per thread, with the number cut since the last line. WebAssembly has no
/// clock to read here: it logs the 1st, 2nd, 4th, 8th... cut.
pub(super) fn report() {
    let reason = REASON.with(Cell::get).unwrap_or(Cut::Calls);
    let budget = limit();
    UNREPORTED.with(|u| {
        let mut state = u.get();
        state.cuts += 1;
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
                "an evaluation was cut ({} on this thread since the last such line): {}",
                state.cuts,
                why(reason, budget)
            );
            state.cuts = 0;
        }
        u.set(state);
    });
}

/// What `reason` means, in words, under `budget`.
fn why(reason: Cut, budget: EvalBudget) -> String {
    match reason {
        Cut::Calls => format!(
            "user-function calls nested deeper than {}",
            super::evaluator::MAX_CALL_DEPTH
        ),
        Cut::Steps => format!(
            "it took more than its {} steps (a node of an expression, a statement, a condition of \
             an if or an elif, a loop pass, a call, an element a built-in function or the nesting \
             check works through, or 256 bytes read, hashed, compared or copied, each take one)",
            budget.steps
        ),
        Cut::Bytes => format!(
            "the values it built took more than its {} bytes",
            budget.bytes
        ),
        Cut::Nesting => format!("a list or map in it nested deeper than {MAX_VALUE_DEPTH} levels"),
    }
}

/// Why the latest outermost evaluation on this thread was cut, in words,
/// for an error that names it: `None` when it was not cut.
pub(crate) fn reason_text() -> Option<String> {
    REASON.with(Cell::get).map(|reason| why(reason, limit()))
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
}
