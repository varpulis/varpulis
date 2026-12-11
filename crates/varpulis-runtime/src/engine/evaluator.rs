//! Expression evaluation functions for the Varpulis engine
//!
//! This module contains all the expression evaluation logic used at runtime
//! to evaluate filter expressions, pattern expressions, and user-defined functions.
//!
//! ## Imperative Programming Support
//!
//! This module supports full imperative programming including:
//! - For loops: `for x in items { ... }`
//! - While loops: `while condition { ... }`
//! - If/elif/else statements
//! - Break/Continue for loop control
//! - Return statements for early exit
//! - Variable declarations and assignments
//!
//! Every outermost evaluation runs under a budget of steps and bytes
//! ([`EvalBudget`](crate::EvalBudget)), and builds no value nested deeper
//! than [`MAX_VALUE_DEPTH`].

use std::borrow::Cow;
use std::cell::RefCell;
use std::sync::Arc;

use indexmap::IndexMap;
use rustc_hash::{FxBuildHasher, FxHashMap};
use tracing::debug;
use varpulis_core::ast::Expr;
use varpulis_core::span::Spanned;
use varpulis_core::value::FxIndexMap;
use varpulis_core::{Stmt, Value};

use super::budget::{self, Cut, MAX_VALUE_DEPTH};
use super::UserFunction;
use crate::event::SharedEvent;
use crate::sequence::SequenceContext;
use crate::Event;

// =============================================================================
// Evaluation Context
// =============================================================================

/// Context for expression evaluation - bundles immutable references
/// to reduce parameter passing overhead in recursive evaluation.
///
/// This struct is provided for callers who want to avoid repeatedly
/// passing the same references. Use `eval_expr_ctx()` with this context
/// for optimized recursive evaluation.
#[derive(Debug, Clone, Copy)]
#[allow(dead_code)] // Public API for external use
pub struct EvalContext<'a> {
    pub event: &'a Event,
    pub seq_ctx: &'a SequenceContext,
    pub functions: &'a FxHashMap<String, UserFunction>,
    pub bindings: &'a FxHashMap<String, Value>,
}

#[allow(dead_code)] // Public API for external use
impl<'a> EvalContext<'a> {
    #[inline]
    pub const fn new(
        event: &'a Event,
        seq_ctx: &'a SequenceContext,
        functions: &'a FxHashMap<String, UserFunction>,
        bindings: &'a FxHashMap<String, Value>,
    ) -> Self {
        Self {
            event,
            seq_ctx,
            functions,
            bindings,
        }
    }
}

// =============================================================================
// Thread-local emit collector
// =============================================================================

thread_local! {
    static EMIT_COLLECTOR: RefCell<Option<Vec<Event>>> = const { RefCell::new(None) };
}

/// Install an emit collector, run `f`, return (result, emitted_events).
/// Supports nested calls (saves/restores previous collector).
///
/// When an evaluation in `f` was cut (see [`calls_cut`]), it failed and
/// nothing it emitted is returned.
pub fn with_emit_collector<F, R>(f: F) -> (R, Vec<Event>)
where
    F: FnOnce() -> R,
{
    EMIT_COLLECTOR.with(|c| {
        let prev = c.borrow_mut().take();
        *c.borrow_mut() = Some(Vec::new());
        let cuts = calls_cut();
        let result = f();
        let mut events = c.borrow_mut().take().unwrap_or_default();
        *c.borrow_mut() = prev;
        if calls_cut() != cuts {
            events.clear();
        }
        (result, events)
    })
}

/// Push an event to the active emit collector (no-op if none installed).
fn collect_emitted_event(event: Event) {
    EMIT_COLLECTOR.with(|c| {
        if let Some(ref mut v) = *c.borrow_mut() {
            v.push(event);
        }
    });
}

// =============================================================================
// Control Flow
// =============================================================================

/// Result of statement execution, supporting control flow
#[derive(Debug, Clone)]
pub enum StmtResult {
    /// Continue to next statement
    Continue,
    /// Break out of loop
    Break,
    /// Continue to next iteration
    ContinueLoop,
    /// Return from function with optional value
    Return(Option<Value>),
}

// =============================================================================
// Statement Evaluation
// =============================================================================

/// Evaluate a sequence of statements, returning the final value or control
/// flow result. Statements whose evaluation was cut give `(Continue, None)`
/// and count in [`calls_cut`].
pub fn eval_stmts(
    stmts: &[Spanned<Stmt>],
    event: &Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
    bindings: &mut FxHashMap<String, Value>,
) -> (StmtResult, Option<Value>) {
    evaluation((StmtResult::Continue, None), || {
        eval_stmts_inner(stmts, event, ctx, functions, bindings)
    })
}

/// Evaluate a single statement; see [`eval_stmts`] for a cut call.
pub fn eval_stmt(
    stmt: &Stmt,
    event: &Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
    bindings: &mut FxHashMap<String, Value>,
) -> (StmtResult, Option<Value>) {
    evaluation((StmtResult::Continue, None), || {
        eval_stmt_inner(stmt, event, ctx, functions, bindings)
    })
}

/// Evaluate a sequence of statements, returning the final value or control flow result
fn eval_stmts_inner(
    stmts: &[Spanned<Stmt>],
    event: &Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
    bindings: &mut FxHashMap<String, Value>,
) -> (StmtResult, Option<Value>) {
    let mut last_value = None;

    for stmt in stmts {
        // Each statement run is a step.
        if pay_steps(1).is_none() {
            return (StmtResult::Return(None), None);
        }
        let (result, value) = eval_stmt_inner(&stmt.node, event, ctx, functions, bindings);
        // A cut fails the evaluation: run nothing more of it, and leave
        // every loop and function on the way out.
        if CUT.with(std::cell::Cell::get) {
            return (StmtResult::Return(None), None);
        }
        last_value = value;

        match result {
            StmtResult::Continue => {}
            StmtResult::Break | StmtResult::ContinueLoop | StmtResult::Return(_) => {
                return (result, last_value);
            }
        }
    }

    (StmtResult::Continue, last_value)
}

/// Evaluate a single statement
fn eval_stmt_inner(
    stmt: &Stmt,
    event: &Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
    bindings: &mut FxHashMap<String, Value>,
) -> (StmtResult, Option<Value>) {
    match stmt {
        // Expression statement - evaluate and return value
        Stmt::Expr(expr) => {
            let value = eval_inner(expr, event, ctx, functions, bindings);
            (StmtResult::Continue, value)
        }

        // Variable declaration
        Stmt::VarDecl {
            mutable: _,
            name,
            ty: _,
            value,
        } => {
            let val = eval_inner(value, event, ctx, functions, bindings);
            if let Some(v) = val {
                bindings.insert(name.clone(), v);
            }
            (StmtResult::Continue, None)
        }

        // Constant declaration (treated as immutable variable)
        Stmt::ConstDecl { name, ty: _, value } => {
            let val = eval_inner(value, event, ctx, functions, bindings);
            if let Some(v) = val {
                bindings.insert(name.clone(), v);
            }
            (StmtResult::Continue, None)
        }

        // Variable assignment
        Stmt::Assignment { name, value } => {
            let val = eval_inner(value, event, ctx, functions, bindings);
            if let Some(v) = val {
                if let Some(existing) = bindings.get_mut(name) {
                    *existing = v;
                } else {
                    bindings.insert(name.clone(), v);
                }
            }
            (StmtResult::Continue, None)
        }

        // For loop. Each pass is a step; a range, `range(...)` and an
        // integer are counted through, never built as a list.
        Stmt::For { var, iter, body } => {
            if let Some(range) = lazy_range(iter, event, ctx, functions, bindings) {
                if let Some((start, end, inclusive)) = range {
                    let last = if inclusive {
                        Some(end)
                    } else {
                        end.checked_sub(1)
                    };
                    if let Some(last) = last.filter(|last| *last >= start) {
                        for i in start..=last {
                            if let Some(out) =
                                for_pass(var, Value::Int(i), body, event, ctx, functions, bindings)
                            {
                                return out;
                            }
                        }
                    }
                }
                return (StmtResult::Continue, None);
            }

            match eval_inner(iter, event, ctx, functions, bindings) {
                Some(Value::Array(items)) => {
                    for item in *items {
                        if let Some(out) =
                            for_pass(var, item, body, event, ctx, functions, bindings)
                        {
                            return out;
                        }
                    }
                }
                // Iterate over map entries as [key, value] pairs
                Some(Value::Map(map)) => {
                    for (key, value) in *map {
                        if pay_bytes(2 * SLOT + key.len() as u64).is_none() {
                            break;
                        }
                        let pair = Value::array(vec![Value::Str((&*key).into()), value]);
                        if let Some(out) =
                            for_pass(var, pair, body, event, ctx, functions, bindings)
                        {
                            return out;
                        }
                    }
                }
                // An integer `n` counts from 0 to `n - 1`.
                Some(Value::Int(n)) => {
                    for i in 0..n {
                        if let Some(out) =
                            for_pass(var, Value::Int(i), body, event, ctx, functions, bindings)
                        {
                            return out;
                        }
                    }
                }
                _ => {}
            }

            (StmtResult::Continue, None)
        }

        // While loop: each pass is a step, and the step budget is its only
        // bound.
        Stmt::While { cond, body } => {
            loop {
                if pay_steps(1).is_none() {
                    break;
                }
                let cond_val = eval_ref(cond, event, ctx, functions, bindings);
                if !cond_val.and_then(|v| v.as_bool()).unwrap_or(false) {
                    break;
                }

                let (result, _) = eval_stmts_inner(body, event, ctx, functions, bindings);

                match result {
                    StmtResult::Break => break,
                    StmtResult::ContinueLoop => continue,
                    StmtResult::Return(v) => return (StmtResult::Return(v), None),
                    StmtResult::Continue => {}
                }
            }

            (StmtResult::Continue, None)
        }

        // If statement
        Stmt::If {
            cond,
            then_branch,
            elif_branches,
            else_branch,
        } => {
            let holds = |cond: &Expr, bindings: &FxHashMap<String, Value>| {
                eval_ref(cond, event, ctx, functions, bindings)
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false)
            };

            if holds(cond, bindings) {
                return eval_stmts_inner(then_branch, event, ctx, functions, bindings);
            }

            // Check elif branches
            for (elif_cond, elif_body) in elif_branches {
                if holds(elif_cond, bindings) {
                    return eval_stmts_inner(elif_body, event, ctx, functions, bindings);
                }
            }

            // Else branch
            if let Some(else_body) = else_branch {
                return eval_stmts_inner(else_body, event, ctx, functions, bindings);
            }

            (StmtResult::Continue, None)
        }

        // Break statement
        Stmt::Break => (StmtResult::Break, None),

        // Continue statement
        Stmt::Continue => (StmtResult::ContinueLoop, None),

        // Return statement
        Stmt::Return(expr) => {
            let value = expr
                .as_ref()
                .and_then(|e| eval_inner(e, event, ctx, functions, bindings));
            let returned = value.as_ref().and_then(copy);
            (StmtResult::Return(returned), value)
        }

        // Emit event statement
        Stmt::Emit { event_type, fields } => {
            // The event and its fields are paid for, as any value built.
            let names: u64 = fields.iter().map(|f| f.name.len() as u64).sum();
            let size = (std::mem::size_of::<Event>() as u64)
                .saturating_add((fields.len() as u64).saturating_mul(ENTRY))
                .saturating_add(names);
            if pay_bytes(size).is_none() {
                return (StmtResult::Continue, None);
            }
            let mut new_event = Event::new(event_type.clone());
            new_event.timestamp = event.timestamp;
            varpulis_core::event_time::inherit(&mut new_event, event);
            for arg in fields {
                if let Some(value) = eval_inner(&arg.value, event, ctx, functions, bindings) {
                    new_event.data.insert(arg.name.clone().into(), value);
                } else if !CUT.with(std::cell::Cell::get) {
                    // A cut call fails the whole evaluation, which emits
                    // nothing and counts in `calls_cut`.
                    count_left_out(1);
                }
            }
            collect_emitted_event(new_event);
            (StmtResult::Continue, None)
        }

        // Other statements (StreamDecl, EventDecl, etc.) are not executed at runtime
        _ => (StmtResult::Continue, None),
    }
}

/// One pass of a `for` loop: `var` bound to `item`, the body run. Each
/// pass is a step. `Some`, with what the loop statement gives, when the
/// loop ends here: a `break`, a `return`, a cut.
#[allow(clippy::too_many_arguments)]
fn for_pass(
    var: &str,
    item: Value,
    body: &[Spanned<Stmt>],
    event: &Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
    bindings: &mut FxHashMap<String, Value>,
) -> Option<(StmtResult, Option<Value>)> {
    if pay_steps(1).is_none() {
        return Some((StmtResult::Continue, None));
    }
    match bindings.get_mut(var) {
        Some(existing) => *existing = item,
        None => {
            bindings.insert(var.to_string(), item);
        }
    }
    let (result, _) = eval_stmts_inner(body, event, ctx, functions, bindings);
    match result {
        StmtResult::Break => Some((StmtResult::Continue, None)),
        StmtResult::ContinueLoop | StmtResult::Continue => None,
        StmtResult::Return(v) => Some((StmtResult::Return(v), None)),
    }
}

/// What a `for` loop counts through without building it as a list:
/// `a..b`, `a..=b`, and a call of the built-in `range` (when no function of
/// the program is named `range`). The bounds and whether the end is in it;
/// `Some(None)` when they are not integers, which runs no pass. `None` for
/// any other expression.
#[allow(clippy::option_option)] // a range or not, and its bounds if any
fn lazy_range(
    iter: &Expr,
    event: &Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
    bindings: &FxHashMap<String, Value>,
) -> Option<Option<(i64, i64, bool)>> {
    match iter {
        Expr::Range {
            start,
            end,
            inclusive,
        } => {
            let s = eval_ref(start, event, ctx, functions, bindings).and_then(|v| v.as_int());
            let e = eval_ref(end, event, ctx, functions, bindings).and_then(|v| v.as_int());
            Some(s.zip(e).map(|(s, e)| (s, e, *inclusive)))
        }
        Expr::Call { func, args } => match func.as_ref() {
            Expr::Ident(name)
                if name == "range" && !args.is_empty() && !functions.contains_key(name) =>
            {
                let values = eval_args(args, event, ctx, functions, bindings);
                Some(range_bounds(&values).map(|(s, e)| (s, e, false)))
            }
            _ => None,
        },
        _ => None,
    }
}

/// The bounds `range(n)` and `range(a, b)` count between: from 0 to `n`,
/// or from `a` to `b`, the end left out.
fn range_bounds(args: &[Cow<'_, Value>]) -> Option<(i64, i64)> {
    match args {
        [] => None,
        [n] => match &**n {
            Value::Int(n) => Some((0, *n)),
            _ => None,
        },
        [a, b, ..] => match (&**a, &**b) {
            (Value::Int(a), Value::Int(b)) => Some((*a, *b)),
            _ => None,
        },
    }
}

/// `start..end` (`..=end` when `inclusive`) as a list: a step and a slot
/// per element, paid before the list is allocated.
fn range_list(start: i64, end: i64, inclusive: bool) -> Option<Value> {
    let span = i128::from(end) - i128::from(start) + i128::from(inclusive);
    let len = u64::try_from(span.max(0)).unwrap_or(u64::MAX);
    pay_steps(len)?;
    pay_bytes(len.saturating_mul(SLOT))?;
    let values: Vec<Value> = if inclusive {
        (start..=end).map(Value::Int).collect()
    } else {
        (start..end).map(Value::Int).collect()
    };
    Some(Value::array(values))
}

/// The most user-function calls that may be open at once on a thread.
///
/// Recursion is part of the language (`fn fib(n)` calls itself), and each
/// call nests the evaluator once more: `return f(n)`, or `f(1000)` on a
/// recursive `f`, overflowed the stack, which aborts the process.
///
/// A call past the limit is cut, and a cut is an evaluation error of the
/// whole expression that made the call, not a value of that call: no
/// `coalesce`, `is_null` or `??` sees it, and no `:=` keeps an old value in
/// its place. The expression has no value, the `.where()` drops its event,
/// the `.emit()` emits nothing, and each cut expression counts in
/// `LossCounters::calls_cut` (see [`calls_cut`]).
///
/// The limit is the same in debug and release builds: the calls run on a
/// stack grown on demand, so it is not the stack that decides. WebAssembly
/// (the browser playground, any wasm embedder) gets 64: its frames also run
/// on the JavaScript engine's own stack, which no wasm code can grow, and
/// 256 levels of a body that holds its call some 20 operators deep exhaust
/// it, a `RangeError` that leaves the instance unusable.
pub const MAX_CALL_DEPTH: usize = if cfg!(target_arch = "wasm32") {
    64
} else {
    256
};

/// Stack a call must find free before it runs on the current one. A level
/// costs about 3.5 KB in a release build and ten times that in a debug one;
/// a body that holds its recursive call 200 operators deep, the deepest the
/// parser accepts, about 170 KB in release.
const RED_ZONE: usize = if cfg!(debug_assertions) {
    4 << 20
} else {
    1 << 20
};

/// Size of each stack segment grown for the calls.
const SEGMENT: usize = if cfg!(debug_assertions) {
    32 << 20
} else {
    8 << 20
};

/// Without a known stack limit (wasm32), how much of the stack the calls
/// may use from the outermost one before growing a segment.
const UNKNOWN_STACK_BUDGET: usize = 256 << 10;

thread_local! {
    /// User-function calls open on this thread.
    static CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// The evaluation under way had a call cut.
    static CUT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Evaluations open on this thread, one inside another.
    static EVALUATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Evaluations cut on this thread, ever.
    static CUTS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Values left out on this thread, ever (see [`values_left_out`]).
    static LEFT_OUT: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Without a known stack limit: where the current segment starts and
    /// how much of it the calls may use; 0 when no call is open.
    static SEGMENT_LEFT: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
}

/// Forget the calls this thread had open.
///
/// For an entry point of a wasm instance after a trap (a `RangeError` on
/// the JavaScript engine's stack, a panic), which unwinds without running
/// a destructor and would leave the levels it held counted. Never call it
/// while an evaluation runs.
pub fn reset_open_calls() {
    CALLS.with(|c| c.set(0));
    CUT.with(|c| c.set(false));
    EVALUATIONS.with(|e| e.set(0));
    SEGMENT_LEFT.with(|s| s.set((0, 0)));
    EMIT_COLLECTOR.with(|c| {
        if let Ok(mut collector) = c.try_borrow_mut() {
            *collector = None;
        }
    });
}

/// Evaluations cut on this thread since it started.
///
/// An evaluation (an expression, a filter, a call) is cut when a
/// user-function call in it went past [`MAX_CALL_DEPTH`], when it went past
/// its budget of steps or bytes ([`EvalBudget`](crate::EvalBudget)), or
/// when a list or map in
/// it nested past [`MAX_VALUE_DEPTH`]. Monotonic; a caller counts the
/// difference across the work it attributes.
pub fn calls_cut() -> u64 {
    CUTS.with(std::cell::Cell::get)
}

/// Values left out on this thread since it started.
///
/// Each field an `.emit()`, a `.select()` or an `emit` statement left out
/// because its expression had no value, and each event an aggregate
/// skipped because its input expression had none. Monotonic; a caller
/// counts the difference across the work it attributes, as with
/// [`calls_cut`].
pub fn values_left_out() -> u64 {
    LEFT_OUT.with(std::cell::Cell::get)
}

/// Count `n` values left out (see [`values_left_out`]).
#[inline]
pub fn count_left_out(n: u64) {
    if n > 0 {
        LEFT_OUT.with(|c| c.set(c.get() + n));
    }
}

/// Count the evaluations cut since `since` as `n`, when any was.
///
/// A site counts each event it judges once, however many evaluations it
/// made for it: one per run a sequence offered the event to, one per field
/// of an `.emit()`. `n` is the events the cuts failed.
pub(crate) fn count_cuts_as(since: u64, n: u64) {
    CUTS.with(|c| {
        if c.get() > since {
            c.set(since + n);
        }
    });
}

/// An evaluation that failed because it was cut (see [`calls_cut`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CallCut;

/// [`eval_expr_with_functions`], or [`CallCut`] when the evaluation was cut.
///
/// A caller that must not take "no value" for a value (a topic, a lookup
/// key) tells the two apart, and counts the cut.
pub fn eval_unless_cut(
    expr: &varpulis_core::ast::Expr,
    event: &Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
    bindings: &FxHashMap<String, Value>,
) -> Result<Option<Value>, CallCut> {
    let cuts = calls_cut();
    let value = eval_expr_with_functions(expr, event, ctx, functions, bindings);
    if calls_cut() == cuts {
        Ok(value)
    } else {
        Err(CallCut)
    }
}

/// Run `f` and forget the cuts in it: for an evaluation that another
/// operator makes and counts too (a stream's `.where()` that a sequence
/// step re-reads).
fn uncounted<R>(f: impl FnOnce() -> R) -> R {
    let cuts = calls_cut();
    let result = f();
    CUTS.with(|c| c.set(cuts));
    result
}

/// Run one evaluation, `cut` in place of its result if it was cut.
///
/// The outermost evaluation starts with a full budget, which the
/// evaluations nested in it share. Nested evaluations pass a cut outwards;
/// only the outermost counts it, and logs why (at most every few seconds).
fn evaluation<R>(cut: R, run: impl FnOnce() -> R) -> R {
    let outer = EVALUATIONS.with(|e| e.replace(e.get() + 1));
    if outer == 0 {
        budget::refill();
    }
    let earlier = CUT.with(|c| c.replace(false));
    let result = run();
    EVALUATIONS.with(|e| e.set(outer));
    // Inside another evaluation, the cut fails that one too; outermost, it
    // is counted here and goes no further.
    let was_cut = CUT.with(|c| c.replace(outer > 0 && (earlier || c.get())));
    if !was_cut {
        return result;
    }
    if outer == 0 {
        CUTS.with(|c| c.set(c.get() + 1));
        budget::report();
    }
    cut
}

/// Whether the evaluation under way was cut.
#[inline]
fn is_cut() -> bool {
    CUT.with(std::cell::Cell::get)
}

/// Cut the evaluation under way, for `reason`: it has no value, and nothing
/// more of it is paid for, so every loop and built-in function in it stops
/// at its next step.
#[cold]
fn cut(reason: Cut) {
    CUT.with(|c| c.set(true));
    budget::exhaust(reason);
}

/// Take `n` steps of the evaluation's budget, or cut it.
#[inline]
fn pay_steps(n: u64) -> Option<()> {
    if budget::take_steps(n) {
        Some(())
    } else {
        cut(Cut::Steps);
        None
    }
}

/// Take `n` bytes of the evaluation's budget, before allocating them, or
/// cut it.
#[inline]
fn pay_bytes(n: u64) -> Option<()> {
    if budget::take_bytes(n) {
        Some(())
    } else {
        cut(Cut::Bytes);
        None
    }
}

/// The bytes of a string a built-in function walks through per step.
const WALK: usize = 256;

/// Pay for walking through `bytes` bytes of a string: a step per 256.
#[inline]
fn pay_walk(bytes: usize) -> Option<()> {
    if bytes < WALK {
        Some(())
    } else {
        pay_steps((bytes / WALK) as u64)
    }
}

/// The bytes of one slot of a list.
const SLOT: u64 = std::mem::size_of::<Value>() as u64;

/// The bytes of one entry of a map: its value's slot, its key, its hash
/// and its place in the index.
const ENTRY: u64 = (std::mem::size_of::<Value>()
    + std::mem::size_of::<Arc<str>>()
    + 2 * std::mem::size_of::<usize>()) as u64;

/// Pay for `n` slots of a list.
#[inline]
fn pay_slots(n: usize) -> Option<()> {
    pay_bytes((n as u64).saturating_mul(SLOT))
}

/// `value`, copied for an evaluation that keeps it, and paid for: each
/// string's bytes, each list's slots and each map's entries, before each is
/// allocated. `None`, and the evaluation cut, when its bytes run out or the
/// value nests deeper than [`MAX_VALUE_DEPTH`].
#[inline]
fn copy(value: &Value) -> Option<Value> {
    copy_within(value, MAX_VALUE_DEPTH)
}

/// [`copy`] of a value that nests at most `levels` lists and maps deep: one
/// that a list or map is about to hold nests one level less than the most.
fn copy_within(value: &Value, levels: usize) -> Option<Value> {
    match value {
        Value::Str(s) => {
            pay_bytes(s.len() as u64)?;
            Some(Value::Str(s.clone()))
        }
        Value::Array(items) => {
            if levels == 0 {
                cut(Cut::Nesting);
                return None;
            }
            pay_slots(items.len())?;
            let mut copied = Vec::with_capacity(items.len());
            for item in items.iter() {
                copied.push(copy_within(item, levels - 1)?);
            }
            Some(Value::array(copied))
        }
        Value::Map(entries) => {
            if levels == 0 {
                cut(Cut::Nesting);
                return None;
            }
            pay_bytes((entries.len() as u64).saturating_mul(ENTRY))?;
            let mut copied = IndexMap::with_capacity_and_hasher(entries.len(), FxBuildHasher);
            for (key, item) in entries.iter() {
                copied.insert(Arc::clone(key), copy_within(item, levels - 1)?);
            }
            Some(Value::map(copied))
        }
        scalar => Some(scalar.clone()),
    }
}

/// Whether `value` nests at most `levels` lists and maps deep. Walks no
/// deeper than that.
fn nests_within(value: &Value, levels: usize) -> bool {
    match value {
        Value::Array(items) => levels > 0 && items.iter().all(|i| nests_within(i, levels - 1)),
        Value::Map(entries) => levels > 0 && entries.values().all(|i| nests_within(i, levels - 1)),
        _ => true,
    }
}

/// Check that `value` may go `wrapping` levels inside a new list or map:
/// that the new one nests at most [`MAX_VALUE_DEPTH`] levels. Cut the
/// evaluation otherwise.
#[inline]
fn fits_inside(value: &Value, wrapping: usize) -> Option<()> {
    match value {
        Value::Array(_) | Value::Map(_) => {
            if nests_within(value, MAX_VALUE_DEPTH.saturating_sub(wrapping)) {
                Some(())
            } else {
                cut(Cut::Nesting);
                None
            }
        }
        _ => Some(()),
    }
}

/// A name, as an expression reads it: a binding, else the event's time
/// (`timestamp`), else a field of the event. Borrowed where it is held.
#[inline]
fn lookup<'a>(
    name: &str,
    event: &'a Event,
    bindings: &'a FxHashMap<String, Value>,
) -> Option<Cow<'a, Value>> {
    match bindings.get(name) {
        Some(value) => Some(Cow::Borrowed(value)),
        None => match event_time_field(event, name) {
            Some(time) => time.map(Cow::Owned),
            None => event.get(name).map(Cow::Borrowed),
        },
    }
}

/// The value of `expr` for a reader that keeps none of it: a name the
/// bindings or the event hold is borrowed, with no copy to pay for.
#[inline]
fn eval_ref<'a>(
    expr: &Expr,
    event: &'a Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
    bindings: &'a FxHashMap<String, Value>,
) -> Option<Cow<'a, Value>> {
    match expr {
        Expr::Ident(name) => lookup(name, event, bindings),
        _ => eval_inner(expr, event, ctx, functions, bindings).map(Cow::Owned),
    }
}

/// `value` owned: a borrowed one is copied and paid for.
#[inline]
fn own(value: Cow<'_, Value>) -> Option<Value> {
    match value {
        Cow::Borrowed(v) => copy(v),
        Cow::Owned(v) => Some(v),
    }
}

/// The bindings `expr` may read, copied and paid for: what a lambda or a
/// block evaluates with, beside its own names. A binding it does not name
/// is not read, and not copied.
fn mentioned_bindings(
    expr: &Expr,
    bindings: &FxHashMap<String, Value>,
) -> Option<FxHashMap<String, Value>> {
    let mut local = FxHashMap::default();
    for (name, value) in bindings {
        if expr.mentions_name(name) {
            local.insert(name.clone(), copy(value)?);
        }
    }
    Some(local)
}

/// `a == b` as [`Value::vpl_eq`] decides it, paying a step for each element
/// of a list or map and each 256 bytes of a string it compares.
fn equal(a: &Value, b: &Value) -> Option<bool> {
    match (a, b) {
        (Value::Int(_), Value::Float(_)) | (Value::Float(_), Value::Int(_)) => Some(a.vpl_eq(b)),
        _ => same(a, b, MAX_VALUE_DEPTH + 2),
    }
}

/// `a == b` as [`PartialEq`] decides it, paid for as [`equal`] is. A value
/// nested deeper than `levels` cuts the evaluation.
#[allow(clippy::many_single_char_names)] // two values, element by element
fn same(a: &Value, b: &Value, levels: usize) -> Option<bool> {
    match (a, b) {
        (Value::Str(x), Value::Str(y)) => {
            if x.len() == y.len() {
                pay_walk(x.len())?;
            }
            Some(x == y)
        }
        (Value::Array(x), Value::Array(y)) => {
            if x.len() != y.len() {
                return Some(false);
            }
            if levels == 0 {
                cut(Cut::Nesting);
                return None;
            }
            for (p, q) in x.iter().zip(y.iter()) {
                pay_steps(1)?;
                if !same(p, q, levels - 1)? {
                    return Some(false);
                }
            }
            Some(true)
        }
        (Value::Map(x), Value::Map(y)) => {
            if x.len() != y.len() {
                return Some(false);
            }
            if levels == 0 {
                cut(Cut::Nesting);
                return None;
            }
            for (key, p) in x.iter() {
                pay_steps(1)?;
                pay_walk(key.len())?;
                match y.get(key) {
                    Some(q) if same(p, q, levels - 1)? => {}
                    _ => return Some(false),
                }
            }
            Some(true)
        }
        _ => Some(a == b),
    }
}

/// Whether `items` holds `value`, as `==` compares: a step per element.
fn contains_value(items: &[Value], value: &Value) -> Option<bool> {
    for item in items {
        pay_steps(1)?;
        if equal(item, value)? {
            return Some(true);
        }
    }
    Some(false)
}

/// The address of a local near the top of the stack, as a number: a
/// measure of how deep the stack is, to a frame.
#[inline(never)]
fn frame_address() -> usize {
    let marker = 0u8;
    std::ptr::addr_of!(marker) as usize
}

/// Run `f` where at least [`RED_ZONE`] of stack is free, on a new segment
/// of [`SEGMENT`] when the current stack has less.
fn on_enough_stack<R>(f: impl FnOnce() -> R) -> R {
    match stacker::remaining_stack() {
        Some(remaining) if remaining >= RED_ZONE => f(),
        Some(_) => stacker::grow(SEGMENT, f),
        // No limit known: measure from where the segment's calls started.
        None => {
            let frame = frame_address();
            let (start, budget) = SEGMENT_LEFT.with(|s| {
                let (start, budget) = s.get();
                if start == 0 {
                    s.set((frame, UNKNOWN_STACK_BUDGET));
                    (frame, UNKNOWN_STACK_BUDGET)
                } else {
                    (start, budget)
                }
            });
            if start.abs_diff(frame) < budget {
                return f();
            }
            stacker::grow(SEGMENT, || {
                let outer = SEGMENT_LEFT.with(|s| s.replace((frame_address(), SEGMENT - RED_ZONE)));
                let result = f();
                SEGMENT_LEFT.with(|s| s.set(outer));
                result
            })
        }
    }
}

/// One open user-function call; closing it, even by unwinding, frees its
/// level.
struct CallLevel;

impl CallLevel {
    /// Open a level, or `None` past [`MAX_CALL_DEPTH`].
    fn enter() -> Option<Self> {
        CALLS.with(|calls| {
            let open = calls.get();
            (open < MAX_CALL_DEPTH).then(|| {
                calls.set(open + 1);
                Self
            })
        })
    }
}

impl Drop for CallLevel {
    fn drop(&mut self) {
        let open = CALLS.with(|calls| {
            calls.set(calls.get() - 1);
            calls.get()
        });
        if open == 0 {
            SEGMENT_LEFT.with(|s| s.set((0, 0)));
        }
    }
}

/// Execute a user-defined function with proper statement evaluation.
///
/// A call nested deeper than [`MAX_CALL_DEPTH`] is cut, and with it this
/// whole call: it returns `None` and counts in [`calls_cut`], as does a call
/// that goes past its budget ([`EvalBudget`](crate::EvalBudget)).
pub fn call_user_function(
    func: &UserFunction,
    args: &[Value],
    event: &Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
) -> Option<Value> {
    evaluation(None, || {
        call_user_function_inner(func, args.iter().map(Cow::Borrowed), event, ctx, functions)
    })
}

/// A call of `func`: a step, a level, then its body. Each argument the
/// evaluation reads is copied, and paid for, as its parameter takes it.
fn call_user_function_inner<'v>(
    func: &UserFunction,
    args: impl IntoIterator<Item = Cow<'v, Value>>,
    event: &Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
) -> Option<Value> {
    // Once a call is cut, the evaluation has failed: make no other.
    if CUT.with(std::cell::Cell::get) {
        return None;
    }
    // Each call is a step.
    pay_steps(1)?;
    let Some(_level) = CallLevel::enter() else {
        debug!(
            "call to {} cut: more than {MAX_CALL_DEPTH} calls open",
            func.name
        );
        cut(Cut::Calls);
        return None;
    };
    on_enough_stack(|| call_body(func, args, event, ctx, functions))
}

fn call_body<'v>(
    func: &UserFunction,
    args: impl IntoIterator<Item = Cow<'v, Value>>,
    event: &Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
) -> Option<Value> {
    // Bind parameters to argument values (pre-allocate for params + local vars)
    let mut bindings =
        FxHashMap::with_capacity_and_hasher(func.params.len() + 8, Default::default());
    for ((param_name, _), val) in func.params.iter().zip(args) {
        bindings.insert(param_name.clone(), own(val)?);
    }

    // Execute function body
    let (result, last_value) = eval_stmts_inner(&func.body, event, ctx, functions, &mut bindings);

    // Return value from explicit return or last expression
    match result {
        StmtResult::Return(v) => v,
        _ => last_value,
    }
}

/// Evaluate a filter expression at runtime.
///
/// This is a convenience wrapper around `eval_expr_with_functions` that passes
/// empty function and binding maps. It provides access to all built-in functions
/// without requiring user-defined function context.
///
/// For sequence filters and SASE+ pattern matching where no user-defined functions
/// are needed, this provides a simpler API.
#[inline]
pub fn eval_filter_expr(
    expr: &varpulis_core::ast::Expr,
    event: &Event,
    ctx: &SequenceContext,
) -> Option<Value> {
    // Use thread-local empty maps to avoid allocation on every call
    thread_local! {
        static EMPTY_FUNCTIONS: FxHashMap<String, UserFunction> = FxHashMap::default();
        static EMPTY_BINDINGS: FxHashMap<String, Value> = FxHashMap::default();
    }

    evaluation(None, || {
        EMPTY_FUNCTIONS.with(|functions| {
            EMPTY_BINDINGS.with(|bindings| eval_inner(expr, event, ctx, functions, bindings))
        })
    })
}

// =============================================================================
// Built-in Functions
// =============================================================================

/// `timestamp` read on an event: the event's time, in epoch milliseconds,
/// the clock `.within()`, windows and timers use. One clock: a field of that
/// name the event carries is shadowed. The decoder takes such a field as the
/// event's time when no `@timestamp` or `ts` comes before it, and a timer's
/// event carries its deadline in it, so the two agree but where an event
/// carries a second time of its own.
///
/// An event the engine makes up to evaluate an expression that has no event
/// of its own (a `.pattern()` matcher, a variable's value) has the wall
/// clock's time, no event's, and gives none.
///
/// `Some` when `name` reads the event's time, holding its value: `None`
/// where the event's time fields gave no usable time. `None` for any other
/// name, which reads a field.
#[inline]
#[allow(clippy::option_option)] // the time, if any, or a field: two questions
pub(crate) fn event_time_field(event: &Event, name: &str) -> Option<Option<Value>> {
    (name == "timestamp" && !matches!(&*event.event_type, "" | "__init__" | "__assign__"))
        .then(|| event.time_millis().map(Value::Int))
}

/// The numbers an array holds, as floats: `None` for anything but an
/// array, and for an array that holds anything but numbers, or a NaN.
///
/// A list built-in computes from the whole list or has no value. Skipping
/// what is not a number gave `min([1, "a"])` a value computed from part of
/// its input, with nothing to say so.
fn array_numbers(value: &Value) -> Option<Vec<f64>> {
    let Value::Array(arr) = value else {
        return None;
    };
    pay_steps(arr.len() as u64)?;
    let mut nums = Vec::with_capacity(arr.len());
    for v in arr.iter() {
        nums.push(match v {
            Value::Int(n) => *n as f64,
            Value::Float(f) if !f.is_nan() => *f,
            _ => return None,
        });
    }
    Some(nums)
}

/// [`array_numbers`] of a list that must hold at least one: the least, the
/// greatest, the mean and the variance of nothing are no number.
fn some_array_numbers(value: &Value) -> Option<Vec<f64>> {
    array_numbers(value).filter(|nums| !nums.is_empty())
}

/// A number with an order: `None` for a NaN and for anything but a number.
fn finite_order(value: &Value) -> Option<f64> {
    match value {
        Value::Int(n) => Some(*n as f64),
        Value::Float(f) if !f.is_nan() => Some(*f),
        _ => None,
    }
}

/// A value as text, as `to_string` and `join` write it: a string as it is,
/// not quoted; a duration in the largest unit that divides it (`90s`, not
/// `1m`); a time with its fraction of a second when it has one.
fn text(value: &Value) -> String {
    match value {
        Value::Str(s) => s.to_string(),
        Value::Duration(ns) => varpulis_core::validate::args::format_duration(*ns),
        Value::Timestamp(ns) => chrono::DateTime::<chrono::Utc>::from_timestamp_nanos(*ns)
            .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
        other => other.to_string(),
    }
}

/// [`text`], paid for: a string's bytes, and the text of a list or a map as
/// it is written. `None`, and the evaluation cut, when the bytes run out.
fn text_paid(value: &Value) -> Option<String> {
    match value {
        Value::Str(s) => {
            pay_bytes(s.len() as u64)?;
            Some(s.to_string())
        }
        Value::Array(_) | Value::Map(_) => {
            // Written by a walk that recurses once per level.
            if !nests_within(value, MAX_VALUE_DEPTH + 2) {
                cut(Cut::Nesting);
                return None;
            }
            let mut out = PaidText(String::new());
            std::fmt::Write::write_fmt(&mut out, format_args!("{value}")).ok()?;
            Some(out.0)
        }
        // A number, a boolean, a time: a few bytes.
        other => Some(text(other)),
    }
}

/// A string that pays for each piece written to it before taking it.
struct PaidText(String);

impl std::fmt::Write for PaidText {
    fn write_str(&mut self, piece: &str) -> std::fmt::Result {
        pay_bytes(piece.len() as u64).ok_or(std::fmt::Error)?;
        self.0.push_str(piece);
        Ok(())
    }
}

/// The characters of `s` from the `start`-th up to the `end`-th, `end` left
/// out: `start <= end <= ` its number of characters.
fn char_slice(s: &str, start: usize, end: usize) -> &str {
    let mut offsets = s
        .char_indices()
        .map(|(at, _)| at)
        .chain(std::iter::once(s.len()));
    let from = offsets.nth(start).unwrap_or(s.len());
    let to = if end > start {
        offsets.nth(end - start - 1).unwrap_or(s.len())
    } else {
        from
    };
    &s[from..to]
}

/// A hash that two values have whenever `==` holds between them: an
/// integer hashes as the float it compares equal to.
fn eq_hash(value: &Value) -> u64 {
    use std::hash::{Hash, Hasher};
    // As `Value`'s own hash reads a float: every NaN alike, -0.0 as 0.0.
    let float_key = |f: f64| {
        if f.is_nan() {
            f64::NAN.to_bits()
        } else if f == 0.0 {
            0
        } else {
            f.to_bits()
        }
    };
    let mut hasher = rustc_hash::FxHasher::default();
    match value {
        Value::Int(n) => float_key(*n as f64).hash(&mut hasher),
        Value::Float(f) => float_key(*f).hash(&mut hasher),
        other => other.hash(&mut hasher),
    }
    hasher.finish()
}

/// The steps hashing or comparing `value` takes: one per element of a list
/// or map, one per 256 bytes of a string.
fn walk_steps(value: &Value) -> u64 {
    match value {
        Value::Str(s) => (s.len() / WALK) as u64,
        Value::Array(items) => items.iter().map(|i| 1 + walk_steps(i)).sum(),
        Value::Map(entries) => entries
            .iter()
            .map(|(k, v)| 1 + (k.len() / WALK) as u64 + walk_steps(v))
            .sum(),
        _ => 0,
    }
}

/// The first of each group of elements `==` holds between, in their order:
/// an element is kept when no element kept before it is equal to it. A
/// step per element, with what hashing and comparing it takes.
fn unique(items: Vec<Value>) -> Option<Vec<Value>> {
    let mut kept: Vec<Value> = Vec::with_capacity(items.len());
    let mut by_hash: FxHashMap<u64, Vec<usize>> = FxHashMap::default();
    for item in items {
        pay_steps(1 + walk_steps(&item))?;
        let same_hash = by_hash.entry(eq_hash(&item)).or_default();
        let mut seen = false;
        for &at in same_hash.iter() {
            if equal(&kept[at], &item)? {
                seen = true;
                break;
            }
        }
        if !seen {
            same_hash.push(kept.len());
            kept.push(item);
        }
    }
    Some(kept)
}

/// The window aggregates a match does not carry for a closure's alias,
/// which [`closure_aggregate`] computes over the events the alias took.
pub(crate) const CLOSURE_AGGREGATES: &[&str] = &[
    "count_distinct",
    "stddev",
    "median",
    "p50",
    "p95",
    "p99",
    "percentile",
    "ema",
];

/// `stddev(b.x)`, and the other [`CLOSURE_AGGREGATES`], over the events the
/// closure's alias `b` took (`_events_b`), as a window computes `stddev(x)`
/// over its events. They had no value after a sequence, and the `.emit()`
/// field was left out (M24). `None` when the call does not read
/// `alias.field`, or the match carries no events for the alias.
fn closure_aggregate(
    func_name: &str,
    args: &[varpulis_core::ast::Arg],
    event: &Event,
) -> Option<Value> {
    use varpulis_core::ast::Arg;
    let (Arg::Positional(Expr::Member { expr, member }), rest) = args.split_first()? else {
        return None;
    };
    let Expr::Ident(alias) = expr.as_ref() else {
        return None;
    };
    // A window reads `timestamp` as the event's time, which the maps of
    // `_events_b` hold as a field.
    if member == "timestamp" {
        return None;
    }
    let Some(Value::Array(taken)) = event.get(format!("_events_{alias}").as_str()) else {
        return None;
    };
    pay_steps(taken.len() as u64)?;
    let call = Expr::Call {
        func: Box::new(Expr::Ident(func_name.to_string())),
        args: std::iter::once(Arg::Positional(Expr::Ident(member.clone())))
            .chain(rest.iter().cloned())
            .collect(),
    };
    let (aggregate, field) = super::compiler::compile_agg_expr(&call)?;
    // The events, as a window holds them: copied, and paid for.
    pay_bytes((taken.len() as u64).saturating_mul(std::mem::size_of::<Event>() as u64))?;
    let mut events: Vec<Event> = Vec::with_capacity(taken.len());
    for v in taken.iter() {
        if let Value::Map(_) = v {
            let Value::Map(fields) = copy(v)? else {
                return None;
            };
            let mut e = Event::with_capacity_at(Arc::clone(&event.event_type), 0, event.timestamp);
            e.data = *fields;
            events.push(e);
        }
    }
    Some(aggregate.apply(&events, field.as_deref()))
}

/// Evaluate a built-in function call.
///
/// This centralizes all built-in function implementations including:
/// - Math: abs, sqrt, floor, ceil, round, pow, log, log10, exp, sin, cos, tan, min, max
/// - Array/Collection: len, first, last, push, pop, reverse, sort, contains, keys, values, get, set, range, sum, avg,
///   count, variance, flatten, sliding_pairs, min, max
/// - String: to_string, to_int, to_float, trim, lower, upper, split, join, replace, starts_with, ends_with, substring
/// - Type checking: type_of, is_null, is_int, is_float, is_string, is_bool, is_array, is_map
///
/// Each takes a step for each element it works through (an element of a
/// list or a map, 256 bytes of a string), and pays for the value it builds
/// before building it. An argument the evaluation built for the call is
/// taken as it is; one it reads (a name) is borrowed, and copied only into
/// a result that keeps it.
#[allow(clippy::many_single_char_names)] // `a`, `b` and `c` are the arguments
fn eval_builtin_function(func_name: &str, args: Vec<Cow<'_, Value>>) -> Option<Value> {
    let a = arg(&args, 0);
    let b = arg(&args, 1);
    let c = arg(&args, 2);
    match func_name {
        // Math functions
        "abs" => a.and_then(varpulis_core::arith::abs),
        "sqrt" => a.and_then(|v| match v {
            Value::Int(n) => Some(Value::Float((*n as f64).sqrt())),
            Value::Float(f) => Some(Value::Float(f.sqrt())),
            _ => None,
        }),
        // To a whole number, an integer: none for a NaN, an infinity or a
        // float past the integers, which the cast made 0 or the nearest end.
        "floor" => a.and_then(|v| match v {
            Value::Float(f) => varpulis_core::arith::whole(f.floor()).map(Value::Int),
            Value::Int(n) => Some(Value::Int(*n)),
            _ => None,
        }),
        "ceil" => a.and_then(|v| match v {
            Value::Float(f) => varpulis_core::arith::whole(f.ceil()).map(Value::Int),
            Value::Int(n) => Some(Value::Int(*n)),
            _ => None,
        }),
        // `round(x)`: the nearest integer, a half away from zero.
        // `round(x, n)`: a float, to `n` decimals from 0 to 15, a half away
        // from zero as `x * 10^n` is computed. The second argument used to
        // be ignored.
        "round" if args.len() == 2 => {
            let decimals = match b? {
                Value::Int(n) if (0..=15).contains(n) => *n as i32,
                _ => return None,
            };
            let x = match a? {
                Value::Int(n) => *n as f64,
                Value::Float(f) => *f,
                _ => return None,
            };
            let scale = 10f64.powi(decimals);
            let rounded = (x * scale).round() / scale;
            rounded.is_finite().then_some(Value::Float(rounded))
        }
        "round" => a.and_then(|v| match v {
            Value::Float(f) => varpulis_core::arith::whole(f.round()).map(Value::Int),
            Value::Int(n) => Some(Value::Int(*n)),
            _ => None,
        }),
        "pow" if args.len() == 2 => {
            varpulis_core::arith::binary(varpulis_core::ast::BinOp::Pow, a?, b?)
        }
        "log" => a.and_then(|v| match v {
            Value::Int(n) => Some(Value::Float((*n as f64).ln())),
            Value::Float(f) => Some(Value::Float(f.ln())),
            _ => None,
        }),
        "log10" => a.and_then(|v| match v {
            Value::Int(n) => Some(Value::Float((*n as f64).log10())),
            Value::Float(f) => Some(Value::Float(f.log10())),
            _ => None,
        }),
        "exp" => a.and_then(|v| match v {
            Value::Int(n) => Some(Value::Float((*n as f64).exp())),
            Value::Float(f) => Some(Value::Float(f.exp())),
            _ => None,
        }),
        "sin" => a.and_then(|v| match v {
            Value::Int(n) => Some(Value::Float((*n as f64).sin())),
            Value::Float(f) => Some(Value::Float(f.sin())),
            _ => None,
        }),
        "cos" => a.and_then(|v| match v {
            Value::Int(n) => Some(Value::Float((*n as f64).cos())),
            Value::Float(f) => Some(Value::Float(f.cos())),
            _ => None,
        }),
        "tan" => a.and_then(|v| match v {
            Value::Int(n) => Some(Value::Float((*n as f64).tan())),
            Value::Float(f) => Some(Value::Float(f.tan())),
            _ => None,
        }),
        // Of two numbers. A NaN has no order, so neither has a least or a
        // greatest with it: `f64::min` answered the other number.
        "min" if args.len() == 2 => match (a?, b?) {
            (Value::Int(x), Value::Int(y)) => Some(Value::Int(*x.min(y))),
            (x, y) => {
                let (x, y) = (finite_order(x)?, finite_order(y)?);
                Some(Value::Float(x.min(y)))
            }
        },
        "max" if args.len() == 2 => match (a?, b?) {
            (Value::Int(x), Value::Int(y)) => Some(Value::Int(*x.max(y))),
            (x, y) => {
                let (x, y) = (finite_order(x)?, finite_order(y)?);
                Some(Value::Float(x.max(y)))
            }
        },

        // Of an array of numbers: its least and greatest, as a float; no
        // value for an empty list or one that holds anything else.
        "min" if args.len() == 1 => {
            let min = some_array_numbers(a?)?
                .into_iter()
                .fold(f64::INFINITY, f64::min);
            Some(Value::Float(min))
        }
        "max" if args.len() == 1 => {
            let max = some_array_numbers(a?)?
                .into_iter()
                .fold(f64::NEG_INFINITY, f64::max);
            Some(Value::Float(max))
        }
        // The population variance of an array of numbers.
        "variance" => {
            let nums = some_array_numbers(a?)?;
            let n = nums.len() as f64;
            let mean = nums.iter().sum::<f64>() / n;
            Some(Value::Float(
                nums.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / n,
            ))
        }

        // Array/Collection functions
        "count" => a.and_then(|v| match v {
            Value::Array(items) => Some(Value::Int(items.len() as i64)),
            _ => None,
        }),
        // One level: `[1, [2, 3]]` is `[1, 2, 3]`.
        "flatten" => flatten(args.into_iter().next()?),
        // Each element with the next: `[a, b, c]` is `[[a, b], [b, c]]`.
        "sliding_pairs" => match a? {
            Value::Array(items) => {
                let pairs = items.len().saturating_sub(1);
                pay_steps(items.len() as u64)?;
                // A slot for each pair, and two in each.
                pay_slots(pairs.saturating_mul(3))?;
                let mut out = Vec::with_capacity(pairs);
                for pair in items.windows(2) {
                    out.push(Value::array(vec![
                        copy_within(&pair[0], MAX_VALUE_DEPTH - 2)?,
                        copy_within(&pair[1], MAX_VALUE_DEPTH - 2)?,
                    ]));
                }
                Some(Value::array(out))
            }
            _ => None,
        },
        // A string's length in characters, not bytes: `len("hé")` is 2.
        "len" => a.and_then(|v| match v {
            Value::Str(s) => {
                pay_walk(s.len())?;
                Some(Value::Int(s.chars().count() as i64))
            }
            Value::Array(items) => Some(Value::Int(items.len() as i64)),
            Value::Map(m) => Some(Value::Int(m.len() as i64)),
            _ => None,
        }),
        "first" => {
            let list = args.into_iter().next()?;
            take_item(list, |items| (!items.is_empty()).then_some(0))
        }
        "last" => {
            let list = args.into_iter().next()?;
            take_item(list, |items| items.len().checked_sub(1))
        }
        "push" if args.len() == 2 => {
            let mut args = args.into_iter();
            let (list, item) = (args.next()?, args.next()?);
            if !matches!(&*list, Value::Array(_)) {
                return None;
            }
            let item = held(item)?;
            let mut items = own_items(list)?;
            pay_slots(1)?;
            items.push(item);
            Some(Value::array(items))
        }
        "pop" => match args.into_iter().next()? {
            Cow::Owned(Value::Array(items)) => {
                let mut items = *items;
                items.pop().map(|_| Value::array(items))
            }
            Cow::Borrowed(Value::Array(items)) => {
                let (_, rest) = items.split_last()?;
                Some(Value::array(copy_items(rest)?))
            }
            _ => None,
        },
        "reverse" => {
            let value = args.into_iter().next()?;
            if let Value::Str(s) = &*value {
                pay_walk(s.len())?;
                pay_bytes(s.len() as u64)?;
                return Some(Value::Str(s.chars().rev().collect::<String>().into()));
            }
            if !matches!(&*value, Value::Array(_)) {
                return None;
            }
            let mut items = own_items(value)?;
            pay_steps(items.len() as u64)?;
            items.reverse();
            Some(Value::array(items))
        }
        // Strings in their order, numbers by value (an integer against a
        // float as `<` compares them). A list that holds anything else,
        // mixes strings and numbers, or holds a NaN has no order, and no
        // value: an order made up for it would pass for a sorted list.
        "sort" => {
            let list = args.into_iter().next()?;
            let Value::Array(items) = &*list else {
                return None;
            };
            let number = |x: &Value| match x {
                Value::Int(n) => Some(*n as f64),
                Value::Float(f) if !f.is_nan() => Some(*f),
                _ => None,
            };
            let strings = items.iter().all(|x| matches!(x, Value::Str(_)));
            let ints = !strings && items.iter().all(|x| matches!(x, Value::Int(_)));
            if !strings && !ints && !items.iter().all(|x| number(x).is_some()) {
                return None;
            }
            // A step per element on each of the log2(n) levels a sort goes
            // through, and the bytes of the strings it compares.
            let n = items.len() as u64;
            let levels = 1 + u64::from(n.max(1).ilog2());
            let compared: u64 = n + items
                .iter()
                .map(|x| match x {
                    Value::Str(s) => (s.len() / WALK) as u64,
                    _ => 0,
                })
                .sum::<u64>();
            pay_steps(compared.saturating_mul(levels))?;
            let mut items = own_items(list)?;
            if strings {
                items.sort_by(|a, b| match (a, b) {
                    (Value::Str(x), Value::Str(y)) => x.cmp(y),
                    _ => std::cmp::Ordering::Equal,
                });
            } else if ints {
                items.sort_by_key(|x| match x {
                    Value::Int(n) => *n,
                    _ => 0,
                });
            } else {
                items.sort_by(|a, b| {
                    number(a)
                        .unwrap_or_default()
                        .total_cmp(&number(b).unwrap_or_default())
                });
            }
            Some(Value::array(items))
        }
        "contains" if args.len() == 2 => match (a?, b?) {
            // Widens as `==` does: `contains([3.0], 3)` holds.
            (Value::Array(items), val) => Some(Value::Bool(contains_value(items, val)?)),
            (Value::Str(s), Value::Str(sub)) => {
                pay_walk(s.len() + sub.len())?;
                Some(Value::Bool(s.contains(&**sub)))
            }
            (Value::Map(m), Value::Str(key)) => {
                pay_walk(key.len())?;
                Some(Value::Bool(m.contains_key(&**key)))
            }
            _ => None,
        },
        "keys" => match a? {
            Value::Map(m) => {
                let key_bytes: u64 = m.keys().map(|k| k.len() as u64).sum();
                pay_steps(m.len() as u64)?;
                pay_slots(m.len())?;
                pay_bytes(key_bytes)?;
                Some(Value::array(
                    m.keys().map(|k| Value::Str((&**k).into())).collect(),
                ))
            }
            _ => None,
        },
        "values" => match args.into_iter().next()? {
            Cow::Owned(Value::Map(m)) => {
                pay_slots(m.len())?;
                Some(Value::array(m.into_values().collect()))
            }
            Cow::Borrowed(Value::Map(m)) => {
                pay_slots(m.len())?;
                let mut out = Vec::with_capacity(m.len());
                for value in m.values() {
                    out.push(copy_within(value, MAX_VALUE_DEPTH - 1)?);
                }
                Some(Value::array(out))
            }
            _ => None,
        },
        "get" if args.len() == 2 => {
            let mut args = args.into_iter();
            let (container, key) = (args.next()?, args.next()?);
            match &*key {
                Value::Int(idx) if matches!(&*container, Value::Array(_)) => {
                    let idx = *idx as usize;
                    take_item(container, |items| (idx < items.len()).then_some(idx))
                }
                Value::Str(key) if matches!(&*container, Value::Map(_)) => {
                    take_entry(container, key)
                }
                _ => None,
            }
        }
        "set" if args.len() == 3 => {
            let mut args = args.into_iter();
            let (container, key, val) = (args.next()?, args.next()?, args.next()?);
            match &*key {
                Value::Int(idx) if matches!(&*container, Value::Array(_)) => {
                    let idx = *idx as usize;
                    let mut items = own_items(container)?;
                    if idx < items.len() {
                        items[idx] = held(val)?;
                    }
                    Some(Value::array(items))
                }
                Value::Str(key) if matches!(&*container, Value::Map(_)) => {
                    let mut entries = own_entries(container)?;
                    let val = held(val)?;
                    pay_bytes(ENTRY + key.len() as u64)?;
                    entries.insert((&**key).into(), val);
                    Some(Value::map(entries))
                }
                _ => None,
            }
        }
        "range" if !args.is_empty() => {
            let (start, end) = range_bounds(&args)?;
            range_list(start, end, false)
        }
        // The sum of an array of numbers; 0 for an empty list.
        "sum" => {
            // `fold` from 0.0: `Iterator::sum` of no float is -0.0.
            let nums = array_numbers(a?)?;
            Some(Value::Float(nums.iter().fold(0.0, |total, n| total + n)))
        }
        "avg" => {
            let nums = some_array_numbers(a?)?;
            Some(Value::Float(nums.iter().sum::<f64>() / nums.len() as f64))
        }

        // String functions
        "to_string" => Some(Value::Str(text_paid(a?)?.into())),
        "to_int" => a.and_then(|v| match v {
            Value::Int(n) => Some(Value::Int(*n)),
            Value::Float(f) => varpulis_core::arith::whole(f.trunc()).map(Value::Int),
            Value::Str(s) => {
                pay_walk(s.len())?;
                s.parse::<i64>().ok().map(Value::Int)
            }
            Value::Bool(b) => Some(Value::Int(i64::from(*b))),
            _ => None,
        }),
        "to_float" => a.and_then(|v| match v {
            Value::Int(n) => Some(Value::Float(*n as f64)),
            Value::Float(f) => Some(Value::Float(*f)),
            Value::Str(s) => {
                pay_walk(s.len())?;
                s.parse::<f64>().ok().map(Value::Float)
            }
            _ => None,
        }),
        "trim" => match a? {
            Value::Str(s) => {
                pay_walk(s.len())?;
                let trimmed = s.trim();
                pay_bytes(trimmed.len() as u64)?;
                Some(Value::Str(trimmed.into()))
            }
            _ => None,
        },
        "lower" | "lowercase" | "upper" | "uppercase" => match a? {
            Value::Str(s) => {
                pay_walk(s.len())?;
                // A character's other case takes at most three times its
                // bytes.
                let most = if s.is_ascii() { s.len() } else { 3 * s.len() };
                pay_bytes(most as u64)?;
                Some(Value::Str(
                    if func_name.starts_with("lower") {
                        s.to_lowercase()
                    } else {
                        s.to_uppercase()
                    }
                    .into(),
                ))
            }
            _ => None,
        },
        "split" if args.len() == 2 => match (a?, b?) {
            (Value::Str(s), Value::Str(sep)) => {
                pay_walk(s.len())?;
                let parts = s.split(&**sep).count();
                pay_slots(parts)?;
                pay_bytes(s.len() as u64)?;
                Some(Value::array(
                    s.split(&**sep).map(|p| Value::Str(p.into())).collect(),
                ))
            }
            _ => None,
        },
        "join" if args.len() == 2 => match (a?, b?) {
            (Value::Array(items), Value::Str(sep)) => {
                pay_steps(items.len() as u64)?;
                let mut joined = PaidText(String::new());
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        std::fmt::Write::write_str(&mut joined, sep).ok()?;
                    }
                    match item {
                        Value::Str(s) => std::fmt::Write::write_str(&mut joined, s).ok()?,
                        Value::Array(_) | Value::Map(_) => {
                            std::fmt::Write::write_str(&mut joined, &text_paid(item)?).ok()?;
                        }
                        other => std::fmt::Write::write_str(&mut joined, &text(other)).ok()?,
                    }
                }
                Some(Value::Str(joined.0.into()))
            }
            _ => None,
        },
        "replace" if args.len() == 3 => match (a?, b?, c?) {
            (Value::Str(s), Value::Str(from), Value::Str(to)) => {
                pay_walk(s.len())?;
                let found = s.matches(&**from).count() as u64;
                let len = (s.len() as u64)
                    .saturating_sub(found.saturating_mul(from.len() as u64))
                    .saturating_add(found.saturating_mul(to.len() as u64));
                pay_bytes(len)?;
                Some(Value::Str(s.replace(&**from, to).into()))
            }
            _ => None,
        },
        "starts_with" if args.len() == 2 => match (a?, b?) {
            (Value::Str(s), Value::Str(prefix)) => {
                pay_walk(prefix.len())?;
                Some(Value::Bool(s.starts_with(&**prefix)))
            }
            _ => None,
        },
        "ends_with" if args.len() == 2 => match (a?, b?) {
            (Value::Str(s), Value::Str(suffix)) => {
                pay_walk(suffix.len())?;
                Some(Value::Bool(s.ends_with(&**suffix)))
            }
            _ => None,
        },
        "regex_match" if args.len() == 2 => match (a?, b?) {
            (Value::Str(s), Value::Str(pattern)) => {
                pay_walk(s.len() + pattern.len())?;
                regex_is_match(pattern, s).map(Value::Bool)
            }
            _ => None,
        },
        "substring" if args.len() >= 2 => match a? {
            Value::Str(s) => {
                let start = match b? {
                    Value::Int(n) => *n as usize,
                    _ => return None,
                };
                pay_walk(s.len())?;
                let chars = s.chars().count();
                // In characters, as `start`: the default end was the byte
                // length, past the last character of a non-ASCII string.
                let end = if args.len() >= 3 {
                    match c? {
                        Value::Int(n) => *n as usize,
                        _ => return None,
                    }
                } else {
                    chars
                };
                if start > end || end > chars {
                    return None;
                }
                let piece = char_slice(s, start, end);
                pay_bytes(piece.len() as u64)?;
                Some(Value::Str(piece.into()))
            }
            _ => None,
        },

        // Type checking
        "type_of" => a.map(|v| {
            Value::Str(
                match v {
                    Value::Int(_) => "int",
                    Value::Float(_) => "float",
                    Value::Str(_) => "string",
                    Value::Bool(_) => "bool",
                    Value::Array(_) => "array",
                    Value::Map(_) => "map",
                    Value::Null => "null",
                    Value::Duration(_) => "duration",
                    Value::Timestamp(_) => "timestamp",
                }
                .into(),
            )
        }),
        "is_null" => a.map(|v| Value::Bool(matches!(v, Value::Null))),
        "is_int" => a.map(|v| Value::Bool(matches!(v, Value::Int(_)))),
        "is_float" => a.map(|v| Value::Bool(matches!(v, Value::Float(_)))),
        "is_string" => a.map(|v| Value::Bool(matches!(v, Value::Str(_)))),
        "is_bool" => a.map(|v| Value::Bool(matches!(v, Value::Bool(_)))),
        "is_array" => a.map(|v| Value::Bool(matches!(v, Value::Array(_)))),
        "is_map" => a.map(|v| Value::Bool(matches!(v, Value::Map(_)))),
        "coalesce" => args
            .into_iter()
            .find(|v| !matches!(&**v, Value::Null))
            .and_then(own),
        "unique" => {
            let list = args.into_iter().next()?;
            if !matches!(&*list, Value::Array(_)) {
                return None;
            }
            Some(Value::array(unique(own_items(list)?)?))
        }
        "clamp" if args.len() == 3 => match (a?, b?, c?) {
            (Value::Int(x), Value::Int(lo), Value::Int(hi)) if lo <= hi => {
                Some(Value::Int(*x.clamp(lo, hi)))
            }
            (x, lo, hi) => {
                let number = |v: &Value| match v {
                    Value::Int(n) => Some(*n as f64),
                    Value::Float(f) => Some(*f),
                    _ => None,
                };
                let (x, lo, hi) = (number(x)?, number(lo)?, number(hi)?);
                (lo <= hi).then(|| Value::Float(x.clamp(lo, hi)))
            }
        },

        _ => None,
    }
}

/// Argument `i` of a call, borrowed.
#[inline]
fn arg<'v>(args: &'v [Cow<'_, Value>], i: usize) -> Option<&'v Value> {
    args.get(i).map(|v| &**v)
}

/// A value a list or map being built is to hold: copied and paid for when
/// it is read, taken as it is when the evaluation built it, and in either
/// case nested one level less than the most.
fn held(value: Cow<'_, Value>) -> Option<Value> {
    match value {
        Cow::Borrowed(v) => copy_within(v, MAX_VALUE_DEPTH - 1),
        Cow::Owned(v) => {
            fits_inside(&v, 1)?;
            Some(v)
        }
    }
}

/// Copies of `items`, for a new list to hold: its slots and each copy paid
/// for.
fn copy_items(items: &[Value]) -> Option<Vec<Value>> {
    pay_slots(items.len())?;
    let mut copied = Vec::with_capacity(items.len());
    for item in items {
        copied.push(copy_within(item, MAX_VALUE_DEPTH - 1)?);
    }
    Some(copied)
}

/// The elements of a list, to build another from: moved out of one the
/// evaluation built, copied from one it reads.
fn own_items(list: Cow<'_, Value>) -> Option<Vec<Value>> {
    match list {
        Cow::Owned(Value::Array(items)) => Some(*items),
        Cow::Borrowed(Value::Array(items)) => copy_items(items),
        _ => None,
    }
}

/// The entries of a map, to build another from: moved out of one the
/// evaluation built, copied from one it reads.
fn own_entries(map: Cow<'_, Value>) -> Option<FxIndexMap<Arc<str>, Value>> {
    match map {
        Cow::Owned(Value::Map(entries)) => Some(*entries),
        Cow::Borrowed(Value::Map(entries)) => {
            pay_bytes((entries.len() as u64).saturating_mul(ENTRY))?;
            let mut copied = IndexMap::with_capacity_and_hasher(entries.len(), FxBuildHasher);
            for (key, value) in entries.iter() {
                copied.insert(Arc::clone(key), copy_within(value, MAX_VALUE_DEPTH - 1)?);
            }
            Some(copied)
        }
        _ => None,
    }
}

/// The element of a list `at` picks: moved out of a list the evaluation
/// built, copied from one it reads.
fn take_item(list: Cow<'_, Value>, at: impl FnOnce(&[Value]) -> Option<usize>) -> Option<Value> {
    match list {
        Cow::Owned(Value::Array(items)) => {
            let mut items = *items;
            let i = at(&items)?;
            Some(items.swap_remove(i))
        }
        Cow::Borrowed(Value::Array(items)) => copy(&items[at(items)?]),
        _ => None,
    }
}

/// The value a map holds under `key`: moved out of a map the evaluation
/// built, copied from one it reads.
fn take_entry(map: Cow<'_, Value>, key: &str) -> Option<Value> {
    match map {
        Cow::Owned(Value::Map(entries)) => {
            let mut entries = *entries;
            entries.swap_remove(key)
        }
        Cow::Borrowed(Value::Map(entries)) => copy(entries.get(key)?),
        _ => None,
    }
}

/// `flatten(list)`: one level, `[1, [2, 3]]` is `[1, 2, 3]`. A step for each
/// element and each element of a list in it.
fn flatten(list: Cow<'_, Value>) -> Option<Value> {
    let Value::Array(items) = &*list else {
        return None;
    };
    let len: usize = items
        .iter()
        .map(|item| match item {
            Value::Array(inner) => inner.len(),
            _ => 1,
        })
        .sum();
    pay_steps((items.len() + len) as u64)?;
    pay_slots(len)?;
    let mut flat = Vec::with_capacity(len);
    match list {
        Cow::Owned(Value::Array(items)) => {
            for item in *items {
                match item {
                    Value::Array(inner) => flat.extend(*inner),
                    other => flat.push(other),
                }
            }
        }
        Cow::Borrowed(Value::Array(items)) => {
            for item in items.iter() {
                match item {
                    Value::Array(inner) => {
                        for x in inner.iter() {
                            flat.push(copy(x)?);
                        }
                    }
                    other => flat.push(copy(other)?),
                }
            }
        }
        _ => return None,
    }
    Some(Value::array(flat))
}

/// Compiled `regex_match` patterns, per thread. A rule's patterns are
/// literals, so the working set is small and each compiles once; the bound is
/// for a pattern built from event data, which would otherwise grow the cache
/// with every distinct value.
const REGEX_CACHE_CAPACITY: usize = 256;

thread_local! {
    static REGEX_CACHE: std::cell::RefCell<hashlink::LruCache<Box<str>, Option<regex::Regex>>> =
        std::cell::RefCell::new(hashlink::LruCache::new(REGEX_CACHE_CAPACITY));
}

/// Whether `pattern` matches anywhere in `haystack`, with Rust's `regex`
/// syntax (linear time, no look-around, no back-references). A pattern that
/// does not compile answers nothing, which a `.where()` reads as false;
/// `varpulis check` reports a literal one as E052 before it ever runs.
fn regex_is_match(pattern: &str, haystack: &str) -> Option<bool> {
    REGEX_CACHE.with(|cache| {
        let mut cache = cache.borrow_mut();
        if let Some(compiled) = cache.get(pattern) {
            return compiled.as_ref().map(|re| re.is_match(haystack));
        }
        let compiled = regex::Regex::new(pattern).ok();
        let answer = compiled.as_ref().map(|re| re.is_match(haystack));
        cache.insert(pattern.into(), compiled);
        answer
    })
}

/// Evaluate a call's arguments in order. An argument that yields no value, a
/// field the event does not carry, is `null` in its own position: dropping it
/// made `is_null(b)` see no argument at all and shifted every later argument
/// of a user function one place to the left.
///
/// A name is borrowed where the bindings or the event hold it: a function
/// that only reads an argument copies nothing.
fn eval_args<'a>(
    args: &[varpulis_core::ast::Arg],
    event: &'a Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
    bindings: &'a FxHashMap<String, Value>,
) -> Vec<Cow<'a, Value>> {
    args.iter()
        .map(|arg| match arg {
            // A lambda is read by the method that takes it, from the raw
            // arguments; as a value it is nothing.
            varpulis_core::ast::Arg::Positional(Expr::Lambda { .. }) => Cow::Owned(Value::Null),
            varpulis_core::ast::Arg::Positional(e) | varpulis_core::ast::Arg::Named(_, e) => {
                eval_ref(e, event, ctx, functions, bindings).unwrap_or(Cow::Owned(Value::Null))
            }
        })
        .collect()
}

/// Evaluate a method call on a value: `receiver.method(args)`.
///
/// For simple methods (no lambdas), prepends the receiver to the argument list
/// and delegates to `eval_builtin_function`. For `filter` and `map` with
/// lambda arguments, evaluates the lambda body with bound variables.
#[allow(clippy::too_many_arguments)]
fn eval_method_call<'a>(
    method: &str,
    receiver: Cow<'a, Value>,
    raw_args: &[varpulis_core::ast::Arg],
    arg_values: Vec<Cow<'a, Value>>,
    event: &Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
    bindings: &FxHashMap<String, Value>,
) -> Option<Value> {
    match method {
        // Lambda methods on arrays — need special handling
        "filter" | "map" => {
            let Some(varpulis_core::ast::Arg::Positional(Expr::Lambda { params, body })) =
                raw_args.first()
            else {
                return None;
            };
            if !matches!(&*receiver, Value::Array(_)) {
                return None;
            }
            let lambda = Lambda {
                params,
                body,
                event,
                ctx,
                functions,
            };
            if method == "filter" {
                lambda.filter(receiver, bindings)
            } else {
                lambda.map(receiver, bindings)
            }
        }
        // All other methods — delegate to eval_builtin_function with receiver as first arg
        _ => {
            let mut full_args = Vec::with_capacity(1 + arg_values.len());
            full_args.push(receiver);
            full_args.extend(arg_values);
            eval_builtin_function(method, full_args)
        }
    }
}

/// The lambda of a `filter` or a `map`, and what its body is evaluated
/// against.
struct Lambda<'e> {
    params: &'e [String],
    body: &'e Expr,
    event: &'e Event,
    ctx: &'e SequenceContext,
    functions: &'e FxHashMap<String, UserFunction>,
}

impl Lambda<'_> {
    /// The parameter an element is bound to: `x` when the lambda names none.
    fn param(&self) -> &str {
        self.params.first().map_or("x", String::as_str)
    }

    /// What the body reads beside its parameters: the bindings it names,
    /// copied once for the whole list.
    fn scope(&self, bindings: &FxHashMap<String, Value>) -> Option<FxHashMap<String, Value>> {
        let mut local =
            FxHashMap::with_capacity_and_hasher(self.params.len() + 1, Default::default());
        for (name, value) in bindings {
            let param = name == self.param() || self.params.iter().any(|p| p == name);
            if !param && self.body.mentions_name(name) {
                local.insert(name.clone(), copy(value)?);
            }
        }
        Some(local)
    }

    /// Run `each` on every element of `list`: moved out of a list the
    /// evaluation built, copied from one it reads. A step per element.
    fn each(list: Cow<'_, Value>, mut each: impl FnMut(Value) -> Option<()>) -> Option<()> {
        match list {
            Cow::Owned(Value::Array(items)) => {
                for item in *items {
                    pay_steps(1)?;
                    each(item)?;
                }
            }
            Cow::Borrowed(Value::Array(items)) => {
                for item in items.iter() {
                    pay_steps(1)?;
                    each(copy(item)?)?;
                }
            }
            _ => return None,
        }
        Some(())
    }

    /// `list.filter(x => condition)`: the elements the condition holds for,
    /// in their order.
    fn filter(&self, list: Cow<'_, Value>, bindings: &FxHashMap<String, Value>) -> Option<Value> {
        let len = match &*list {
            Value::Array(items) => items.len(),
            _ => return None,
        };
        let param = self.param();
        let mut local = self.scope(bindings)?;
        pay_slots(len)?;
        let mut kept = Vec::with_capacity(len);
        // An element the condition cannot judge leaves the whole list
        // without a value, as an event a `.where()` cannot judge is
        // counted: dropping it in silence gave a list computed from part of
        // the input.
        Self::each(list, |item| {
            bind(&mut local, param, item);
            let holds =
                eval_ref(self.body, self.event, self.ctx, self.functions, &local)?.as_bool()?;
            if holds {
                kept.push(unbind(&mut local, param));
            }
            Some(())
        })?;
        Some(Value::array(kept))
    }

    /// `list.map(x => value)`: the value for each element, in their order.
    fn map(&self, list: Cow<'_, Value>, bindings: &FxHashMap<String, Value>) -> Option<Value> {
        let len = match &*list {
            Value::Array(items) => items.len(),
            _ => return None,
        };
        let param = self.param();
        let mut local = self.scope(bindings)?;
        pay_slots(len)?;
        let mut mapped = Vec::with_capacity(len);
        // An element whose result has no value, or that is no pair for
        // `(a, b) => ...`, leaves the whole list without a value: a list
        // with that element left out would be computed from part of the
        // input.
        Self::each(list, |item| {
            // `(a, b) => ...` takes a pair apart (`sliding_pairs()`).
            if let [first, second, ..] = self.params {
                let Value::Array(pair) = item else {
                    return None;
                };
                let [a, b]: [Value; 2] = (*pair).try_into().ok()?;
                bind(&mut local, first, a);
                bind(&mut local, second, b);
            } else {
                bind(&mut local, param, item);
            }
            let value = eval_inner(self.body, self.event, self.ctx, self.functions, &local)?;
            mapped.push(held(Cow::Owned(value))?);
            Some(())
        })?;
        Some(Value::array(mapped))
    }
}

/// Bind `name` to `value` in `local`.
fn bind(local: &mut FxHashMap<String, Value>, name: &str, value: Value) {
    match local.get_mut(name) {
        Some(slot) => *slot = value,
        None => {
            local.insert(name.to_string(), value);
        }
    }
}

/// The value `name` is bound to in `local`, taken out of it.
fn unbind(local: &mut FxHashMap<String, Value>, name: &str) -> Value {
    local
        .get_mut(name)
        .map_or(Value::Null, |slot| std::mem::replace(slot, Value::Null))
}

// =============================================================================
// Expression Evaluation
// =============================================================================

/// Evaluate expression with access to user-defined functions and optional UDF registry.
///
/// When `udf_registry` contains a matching scalar UDF, it is called directly
/// (bypassing the VPL interpreter) for maximum performance.
pub fn eval_expr_with_udfs(
    expr: &varpulis_core::ast::Expr,
    event: &Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
    bindings: &FxHashMap<String, Value>,
    udf_registry: &crate::udf::UdfRegistry,
) -> Option<Value> {
    evaluation(None, || {
        eval_with_udfs_inner(expr, event, ctx, functions, bindings, udf_registry)
    })
}

fn eval_with_udfs_inner(
    expr: &varpulis_core::ast::Expr,
    event: &Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
    bindings: &FxHashMap<String, Value>,
    udf_registry: &crate::udf::UdfRegistry,
) -> Option<Value> {
    use varpulis_core::ast::Expr as E;

    // For Call expressions, check UDF registry first
    if let E::Call { func, args } = expr {
        if let E::Ident(func_name) = func.as_ref() {
            if let Some(udf) = udf_registry.get_scalar(func_name) {
                let arg_values = eval_args(args, event, ctx, functions, bindings)
                    .into_iter()
                    .map(own)
                    .collect::<Option<Vec<_>>>()?;
                return udf.evaluate(&arg_values);
            }
        }
    }

    // Fall through to standard evaluation
    eval_inner(expr, event, ctx, functions, bindings)
}

/// A filter's verdict on `event`, and whether a condition with no value
/// decided it.
///
/// The verdict is exactly the one [`eval_expr_with_functions`] gives (no
/// boolean counts as false, `and`/`or` stop at the operand that decides). The
/// second value is true when the verdict is `false` and a condition that had
/// no true/false value (a missing field, a type mismatch, a failed call) could
/// have changed it: the event was dropped for want of a value, not because a
/// condition was false. `total > 250.0 and id != "x"` on an event without
/// `total` is such a drop. No allocation beyond the evaluation itself.
///
/// A filter in which a user-function call was cut is `(false, false)`: the
/// event is dropped and counts in [`calls_cut`], not as wanting a value.
pub fn filter_verdict(
    expr: &varpulis_core::ast::Expr,
    event: &Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
    bindings: &FxHashMap<String, Value>,
) -> (bool, bool) {
    evaluation((false, false), || {
        filter_verdict_inner(expr, event, ctx, functions, bindings)
    })
}

fn filter_verdict_inner(
    expr: &varpulis_core::ast::Expr,
    event: &Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
    bindings: &FxHashMap<String, Value>,
) -> (bool, bool) {
    use varpulis_core::ast::{BinOp, Expr};

    match expr {
        Expr::Binary {
            op: BinOp::And,
            left,
            right,
        } => {
            let (l, l_no_value) = filter_verdict_inner(left, event, ctx, functions, bindings);
            if !l {
                return (false, l_no_value);
            }
            filter_verdict_inner(right, event, ctx, functions, bindings)
        }
        Expr::Binary {
            op: BinOp::Or,
            left,
            right,
        } => {
            let (l, l_no_value) = filter_verdict_inner(left, event, ctx, functions, bindings);
            if l {
                return (true, false);
            }
            let (r, r_no_value) = filter_verdict_inner(right, event, ctx, functions, bindings);
            (r, !r && (l_no_value || r_no_value))
        }
        Expr::Binary {
            op: BinOp::Xor,
            left,
            right,
        } => {
            let (l, l_no_value) = filter_verdict_inner(left, event, ctx, functions, bindings);
            let (r, r_no_value) = filter_verdict_inner(right, event, ctx, functions, bindings);
            let v = l ^ r;
            (v, !v && (l_no_value || r_no_value))
        }
        _ => match eval_ref(expr, event, ctx, functions, bindings).and_then(|v| v.as_bool()) {
            Some(v) => (v, false),
            None => (false, true),
        },
    }
}

/// Evaluate expression with access to user-defined functions.
///
/// An expression in which a user-function call was cut has no value, and
/// counts in [`calls_cut`].
pub fn eval_expr_with_functions(
    expr: &varpulis_core::ast::Expr,
    event: &Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
    bindings: &FxHashMap<String, Value>,
) -> Option<Value> {
    evaluation(None, || eval_inner(expr, event, ctx, functions, bindings))
}

fn eval_inner(
    expr: &varpulis_core::ast::Expr,
    event: &Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
    bindings: &FxHashMap<String, Value>,
) -> Option<Value> {
    use varpulis_core::ast::{BinOp, Expr};

    match expr {
        // Check bindings first, then event, then context
        Expr::Ident(name) => own(lookup(name, event, bindings)?),
        Expr::Null => Some(Value::Null),
        Expr::Int(n) => Some(Value::Int(*n)),
        Expr::Float(f) => Some(Value::Float(*f)),
        Expr::Str(s) => {
            pay_bytes(s.len() as u64)?;
            Some(Value::Str(s.as_str().into()))
        }
        Expr::Bool(b) => Some(Value::Bool(*b)),
        Expr::Duration(ns) => Some(Value::Duration(*ns)),

        // Array literal: [1, 2, 3]. An element with no value leaves the
        // list without one: dropping it moved every element after it.
        Expr::Array(items) => {
            pay_slots(items.len())?;
            let mut values = Vec::with_capacity(items.len());
            for item in items {
                values.push(held(eval_ref(item, event, ctx, functions, bindings)?)?);
            }
            Some(Value::array(values))
        }

        // Map literal: { "key": value, ... }
        Expr::Map(entries) => {
            let keys: u64 = entries.iter().map(|(key, _)| key.len() as u64).sum();
            pay_bytes(
                (entries.len() as u64)
                    .saturating_mul(ENTRY)
                    .saturating_add(keys),
            )?;
            let mut map: IndexMap<std::sync::Arc<str>, Value, FxBuildHasher> =
                IndexMap::with_capacity_and_hasher(entries.len(), FxBuildHasher);
            for (key, value_expr) in entries {
                if let Some(value) = eval_ref(value_expr, event, ctx, functions, bindings) {
                    map.insert(key.as_str().into(), held(value)?);
                } else if is_cut() {
                    return None;
                }
            }
            Some(Value::map(map))
        }

        // Index access: arr[0] or map["key"] or b[i] for Kleene aliases
        Expr::Index {
            expr: container,
            index,
        } => {
            // Special: if container is a bare Ident matching a Kleene alias,
            // resolve it to the captured events array (_events_alias).
            let container_val = match container.as_ref() {
                Expr::Ident(alias) => match event.get(format!("_events_{alias}").as_str()) {
                    Some(taken) => Cow::Borrowed(taken),
                    None => eval_ref(container, event, ctx, functions, bindings)?,
                },
                _ => eval_ref(container, event, ctx, functions, bindings)?,
            };
            let index_val = eval_ref(index, event, ctx, functions, bindings)?;

            match (&*container_val, &*index_val) {
                (Value::Array(arr), Value::Int(idx)) => {
                    let idx = if *idx < 0 {
                        (arr.len() as i64 + idx) as usize
                    } else {
                        *idx as usize
                    };
                    copy(arr.get(idx)?)
                }
                (Value::Map(m), Value::Str(key)) => copy(m.get(&**key)?),
                (Value::Str(s), Value::Int(idx)) => {
                    pay_walk(s.len())?;
                    let idx = if *idx < 0 {
                        (s.chars().count() as i64 + idx) as usize
                    } else {
                        *idx as usize
                    };
                    let c = s.chars().nth(idx)?;
                    pay_bytes(c.len_utf8() as u64)?;
                    Some(Value::Str(c.to_string().into()))
                }
                _ => None,
            }
        }

        // Slice: arr[1:3] or str[0:5]
        Expr::Slice {
            expr: container,
            start,
            end,
        } => {
            let container_val = eval_ref(container, event, ctx, functions, bindings)?;
            let bound = |e: &Option<Box<Expr>>| {
                e.as_ref()
                    .and_then(|e| eval_ref(e, event, ctx, functions, bindings))
                    .and_then(|v| v.as_int())
            };
            let start_val = bound(start).unwrap_or(0) as usize;

            match &*container_val {
                Value::Array(arr) => {
                    let end_val = bound(end).unwrap_or(arr.len() as i64) as usize;
                    let end_val = end_val.min(arr.len());
                    if start_val <= end_val {
                        Some(Value::array(copy_items(&arr[start_val..end_val])?))
                    } else {
                        Some(Value::array(vec![]))
                    }
                }
                Value::Str(s) => {
                    pay_walk(s.len())?;
                    let chars = s.chars().count();
                    let end_val = bound(end).unwrap_or(chars as i64) as usize;
                    let end_val = end_val.min(chars);
                    if start_val <= end_val {
                        let piece = char_slice(s, start_val, end_val);
                        pay_bytes(piece.len() as u64)?;
                        Some(Value::Str(piece.into()))
                    } else {
                        Some(Value::Str("".into()))
                    }
                }
                _ => None,
            }
        }

        // Range: 0..10 or 0..=10
        Expr::Range {
            start,
            end,
            inclusive,
        } => {
            let start_val =
                eval_ref(start, event, ctx, functions, bindings).and_then(|v| v.as_int())?;
            let end_val =
                eval_ref(end, event, ctx, functions, bindings).and_then(|v| v.as_int())?;
            range_list(start_val, end_val, *inclusive)
        }

        // Null coalescing: expr ?? default
        Expr::Coalesce { expr: e, default } => {
            let val = eval_inner(e, event, ctx, functions, bindings);
            match val {
                Some(Value::Null) | None if !is_cut() => {
                    eval_inner(default, event, ctx, functions, bindings)
                }
                Some(Value::Null) | None => None,
                v => v,
            }
        }

        Expr::Member {
            expr: object,
            member,
        } => {
            // Handle alias.field access (e.g., order.id, MarketA.price)
            if let Expr::Ident(alias) = object.as_ref() {
                // Special: alias.LEN → Kleene capture count
                // (mirrors SASE+ paper notation a.LEN for sequence length)
                if member == "LEN" {
                    if let Some(v) = event.get(format!("_count_{alias}").as_str()) {
                        return copy(v);
                    }
                }

                // First check sequence context for captured events
                if let Some(captured) = ctx.get(alias.as_str()) {
                    return match event_time_field(captured, member) {
                        Some(time) => time,
                        None => copy(captured.get(member)?),
                    };
                }
                // Check bindings for captured event
                if let Some(Value::Map(m)) = bindings.get(alias) {
                    if let Some(v) = m.get(member.as_str()) {
                        return copy(v);
                    }
                }
                // Then check event data with prefixed field name (for join results)
                // Try dot notation (alias.field) - this is how JoinBuffer stores fields
                let prefixed_dot = format!("{alias}.{member}");
                if let Some(value) = event.get(&prefixed_dot) {
                    return copy(value);
                }
                // Try underscore notation (alias_field)
                let prefixed_underscore = format!("{alias}_{member}");
                if let Some(value) = event.get(&prefixed_underscore) {
                    return copy(value);
                }
                // Also try the member directly if alias matches event type
                if alias == &*event.event_type {
                    return match event_time_field(event, member) {
                        Some(time) => time,
                        None => copy(event.get(member)?),
                    };
                }
            }
            // General case: evaluate object, extract member from Map
            // Enables first(f).ip, last(f).field, b[0].field patterns
            let obj_val = eval_ref(object, event, ctx, functions, bindings)?;
            if let Value::Map(map) = &*obj_val {
                return copy(map.get(member.as_str())?);
            }
            None
        }
        Expr::Call { func, args } => {
            if let Expr::Ident(func_name) = func.as_ref() {
                if CLOSURE_AGGREGATES.contains(&func_name.as_str()) {
                    if let Some(value) = closure_aggregate(func_name, args, event) {
                        return Some(value);
                    }
                    if is_cut() {
                        return None;
                    }
                }
                // Kleene aggregate functions: sum(f.field), avg(f.field), etc.
                // These are pre-computed in pipeline.rs and stored as _agg_{func}_{alias}_{field}.
                // One argument only: `min(a.x, b.x)` and `max(a.x, 100)` are
                // the minimum and maximum of two values, not an aggregate of
                // their first argument.
                if let [first_arg] = args.as_slice() {
                    let arg_expr = match first_arg {
                        varpulis_core::ast::Arg::Positional(e) => e,
                        varpulis_core::ast::Arg::Named(_, e) => e,
                    };
                    match func_name.as_str() {
                        "sum" | "avg" | "min" | "max" => {
                            if let Expr::Member {
                                expr: obj,
                                member: field,
                            } = arg_expr
                            {
                                if let Expr::Ident(alias) = obj.as_ref() {
                                    let key = format!("_agg_{}_{alias}_{field}", func_name);
                                    if let Some(val) = event.get(&key) {
                                        // The events whose field held no
                                        // number, skipped: counted, as a
                                        // window's aggregate counts them.
                                        let skipped = format!("_agg_skipped_{alias}_{field}");
                                        if let Some(Value::Int(n)) = event.get(&skipped) {
                                            count_left_out(u64::try_from(*n).unwrap_or(0));
                                        }
                                        return copy(val);
                                    }
                                }
                            }
                        }
                        "count" => {
                            if let Expr::Ident(alias) = arg_expr {
                                let key = format!("_count_{alias}");
                                if let Some(val) = event.get(&key) {
                                    return copy(val);
                                }
                            }
                        }
                        "distinct_count" => {
                            if let Expr::Member {
                                expr: obj,
                                member: field,
                            } = arg_expr
                            {
                                if let Expr::Ident(alias) = obj.as_ref() {
                                    let key = format!("_agg_distinct_{alias}_{field}");
                                    if let Some(val) = event.get(&key) {
                                        return copy(val);
                                    }
                                }
                            }
                        }
                        "first" | "last" => {
                            if let Expr::Ident(alias) = arg_expr {
                                let key = format!("_{}_{alias}", func_name);
                                if let Some(val) = event.get(&key) {
                                    return copy(val);
                                }
                            }
                        }
                        // collect(alias.field) → Value::Array of field values
                        // across all captured Kleene events for `alias`.
                        "collect" => {
                            if let Expr::Member {
                                expr: obj,
                                member: field,
                            } = arg_expr
                            {
                                if let Expr::Ident(alias) = obj.as_ref() {
                                    if let Some(Value::Array(events_arr)) =
                                        event.get(format!("_events_{alias}").as_str())
                                    {
                                        pay_steps(events_arr.len() as u64)?;
                                        pay_slots(events_arr.len())?;
                                        let mut collected = Vec::with_capacity(events_arr.len());
                                        for ev in events_arr.iter() {
                                            if let Value::Map(m) = ev {
                                                if let Some(v) = m.get(field.as_str()) {
                                                    collected
                                                        .push(copy_within(v, MAX_VALUE_DEPTH - 1)?);
                                                }
                                            }
                                        }
                                        // An event the alias took without the
                                        // field is left out of the list: counted,
                                        // where it was skipped without a word.
                                        count_left_out((events_arr.len() - collected.len()) as u64);
                                        return Some(Value::array(collected));
                                    }
                                }
                            }
                            // collect(alias) without member → return the whole array
                            if let Expr::Ident(alias) = arg_expr {
                                if let Some(val) = event.get(format!("_events_{alias}").as_str()) {
                                    return copy(val);
                                }
                            }
                        }
                        _ => {}
                    }
                }

                // Evaluate arguments
                let arg_values = eval_args(args, event, ctx, functions, bindings);
                if is_cut() {
                    return None;
                }

                // Check user-defined functions first - use full statement evaluation
                if let Some(user_fn) = functions.get(func_name) {
                    return call_user_function_inner(user_fn, arg_values, event, ctx, functions);
                }

                // Delegate to centralized built-in function evaluator
                eval_builtin_function(func_name, arg_values)
            } else if let Expr::Member {
                expr: receiver,
                member,
            } = func.as_ref()
            {
                // Method call: receiver.method(args)
                // A receiver the event does not carry is `null`, as a missing
                // argument is: `b.is_null()` holds for an event without `b`.
                let receiver_val = eval_ref(receiver, event, ctx, functions, bindings)
                    .unwrap_or(Cow::Owned(Value::Null));
                let arg_values = eval_args(args, event, ctx, functions, bindings);
                if is_cut() {
                    return None;
                }
                eval_method_call(
                    member,
                    receiver_val,
                    args,
                    arg_values,
                    event,
                    ctx,
                    functions,
                    bindings,
                )
            } else {
                None
            }
        }
        // Logic is two-valued, as in a `->` sequence step (varpulis-sase's
        // `eval_predicate`): an operand that yields no boolean, typically a
        // condition on a field the event does not carry, counts as false, and
        // `and`/`or` stop at the first operand that decides. Propagating "no
        // value" instead made `a == "x" or ends_with(b, "y")` miss every event
        // without a `b`, and the same predicate answer differently in
        // `.where()` and in a sequence step.
        Expr::Binary {
            op: op @ (BinOp::And | BinOp::Or | BinOp::Xor),
            left,
            right,
        } => {
            let holds = |e: &Expr| {
                eval_ref(e, event, ctx, functions, bindings)
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false)
            };
            Some(Value::Bool(match op {
                BinOp::And => holds(left) && holds(right),
                BinOp::Or => holds(left) || holds(right),
                _ => holds(left) ^ holds(right),
            }))
        }
        // `x is null`: the value is null, or there is none (a field the
        // event does not carry). The validator refuses `is` with anything but
        // `null` on its right.
        Expr::Binary {
            op: BinOp::Is,
            left,
            right,
        } => match right.as_ref() {
            Expr::Null => Some(Value::Bool(matches!(
                eval_ref(left, event, ctx, functions, bindings).as_deref(),
                None | Some(Value::Null)
            ))),
            _ => None,
        },
        Expr::Binary { op, left, right } => {
            let left_val = eval_ref(left, event, ctx, functions, bindings)?;
            let right_val = eval_ref(right, event, ctx, functions, bindings)?;
            binary(*op, &left_val, &right_val)
        }

        // `not` of a condition that yields no value (a field the event does
        // not carry) holds, as `Predicate::Not` does in a sequence step: the
        // filter of `selection and not filter` must not exclude every event
        // that lacks the filter's field.
        Expr::Unary {
            op: varpulis_core::ast::UnaryOp::Not,
            expr: inner,
        } => match eval_ref(inner, event, ctx, functions, bindings).as_deref() {
            Some(Value::Bool(b)) => Some(Value::Bool(!b)),
            None | Some(Value::Null) => Some(Value::Bool(true)),
            Some(_) => None,
        },

        // Unary operations
        Expr::Unary { op, expr: inner } => {
            let val = eval_ref(inner, event, ctx, functions, bindings)?;
            match op {
                varpulis_core::ast::UnaryOp::Neg => varpulis_core::arith::negate(&val),
                varpulis_core::ast::UnaryOp::BitNot => varpulis_core::arith::bit_not(&val),
                varpulis_core::ast::UnaryOp::Not => None,
            }
        }

        Expr::If {
            cond,
            then_branch,
            else_branch,
        } => {
            // A condition that is not `true` or `false` (a field the event
            // does not carry, a division by zero, null) decides neither
            // branch: the `if` has no value, as a `.where()` has none for
            // it. Taking `else` made `if errors / total > 0.05 then "alert"
            // else "ok"` say "ok" for a total of 0.
            let holds = eval_ref(cond, event, ctx, functions, bindings)?.as_bool()?;
            if holds {
                eval_inner(then_branch, event, ctx, functions, bindings)
            } else {
                eval_inner(else_branch, event, ctx, functions, bindings)
            }
        }
        Expr::Timestamp(ns) => Some(Value::Timestamp(*ns)),
        // `a?.b` is `a.b`: member access here already answers nothing, rather
        // than failing, when `a` is missing or null.
        Expr::OptionalMember {
            expr: object,
            member,
        } => eval_inner(
            &Expr::Member {
                expr: object.clone(),
                member: member.clone(),
            },
            event,
            ctx,
            functions,
            bindings,
        ),
        // The block reads the bindings it names, copied once.
        Expr::Block { stmts, result } => {
            let mut local = mentioned_bindings(expr, bindings)?;
            for (name, _ty, value, _mutable) in stmts {
                if let Some(v) = eval_inner(value, event, ctx, functions, &local) {
                    local.insert(name.clone(), v);
                } else if is_cut() {
                    return None;
                }
            }
            eval_inner(result, event, ctx, functions, &local)
        }
        // A lambda is not a value: `filter` and `map` read it from their raw
        // arguments. This match lists every kind of expression and has no
        // fallback on purpose; the one it had called the evaluator again with
        // the same expression, so any kind not listed recursed until the
        // stack overflowed and the process aborted (`arr.filter(x => ...)`,
        // `a?.b` and timestamp literals all did).
        Expr::Lambda { .. } => None,
    }
}

/// `left op right`, for every operator but `and`, `or`, `xor` and `is`. A
/// string compared or searched takes a step per 256 bytes, a list searched
/// a step per element; a string built is paid for.
fn binary(op: varpulis_core::ast::BinOp, left_val: &Value, right_val: &Value) -> Option<Value> {
    use varpulis_core::ast::BinOp;

    // Two strings ordered compare at most the shorter's bytes.
    let ordered = |a: &str, b: &str| pay_walk(a.len().min(b.len()));
    match op {
        // One arithmetic for the evaluator, the constant folder and
        // the checks at load: exact on integers, no value where the
        // result is none (`varpulis_core::arith`). Only two strings
        // added build a value: it is paid for first.
        BinOp::Add
        | BinOp::Sub
        | BinOp::Mul
        | BinOp::Div
        | BinOp::Mod
        | BinOp::Pow
        | BinOp::BitAnd
        | BinOp::BitOr
        | BinOp::BitXor
        | BinOp::Shl
        | BinOp::Shr => {
            if let (BinOp::Add, Value::Str(a), Value::Str(b)) = (op, left_val, right_val) {
                pay_bytes(a.len() as u64 + b.len() as u64)?;
            }
            varpulis_core::arith::binary(op, left_val, right_val)
        }
        // `vpl_eq`, not `==`: VPL's equality widens int/float exactly
        // as `<`/`>`/`<=`/`>=` below already do, and exactly as the
        // SASE+ predicate evaluator does, so the same predicate means
        // the same thing in `.where()` and in a `->` sequence step.
        BinOp::Eq => Some(Value::Bool(equal(left_val, right_val)?)),
        BinOp::NotEq => Some(Value::Bool(!equal(left_val, right_val)?)),
        BinOp::Lt => match (left_val, right_val) {
            (Value::Int(a), Value::Int(b)) => Some(Value::Bool(a < b)),
            (Value::Float(a), Value::Float(b)) => Some(Value::Bool(a < b)),
            (Value::Int(a), Value::Float(b)) => Some(Value::Bool((*a as f64) < *b)),
            (Value::Float(a), Value::Int(b)) => Some(Value::Bool(*a < *b as f64)),
            (Value::Timestamp(a), Value::Timestamp(b)) => Some(Value::Bool(a < b)),
            (Value::Duration(a), Value::Duration(b)) => Some(Value::Bool(a < b)),
            (Value::Str(a), Value::Str(b)) => {
                ordered(a, b)?;
                Some(Value::Bool(a < b))
            }
            _ => None,
        },
        BinOp::Le => match (left_val, right_val) {
            (Value::Int(a), Value::Int(b)) => Some(Value::Bool(a <= b)),
            (Value::Float(a), Value::Float(b)) => Some(Value::Bool(a <= b)),
            (Value::Int(a), Value::Float(b)) => Some(Value::Bool((*a as f64) <= *b)),
            (Value::Float(a), Value::Int(b)) => Some(Value::Bool(*a <= *b as f64)),
            (Value::Timestamp(a), Value::Timestamp(b)) => Some(Value::Bool(a <= b)),
            (Value::Duration(a), Value::Duration(b)) => Some(Value::Bool(a <= b)),
            (Value::Str(a), Value::Str(b)) => {
                ordered(a, b)?;
                Some(Value::Bool(a <= b))
            }
            _ => None,
        },
        BinOp::Gt => match (left_val, right_val) {
            (Value::Int(a), Value::Int(b)) => Some(Value::Bool(a > b)),
            (Value::Float(a), Value::Float(b)) => Some(Value::Bool(a > b)),
            (Value::Int(a), Value::Float(b)) => Some(Value::Bool((*a as f64) > *b)),
            (Value::Float(a), Value::Int(b)) => Some(Value::Bool(*a > *b as f64)),
            (Value::Timestamp(a), Value::Timestamp(b)) => Some(Value::Bool(a > b)),
            (Value::Duration(a), Value::Duration(b)) => Some(Value::Bool(a > b)),
            (Value::Str(a), Value::Str(b)) => {
                ordered(a, b)?;
                Some(Value::Bool(a > b))
            }
            _ => None,
        },
        BinOp::Ge => match (left_val, right_val) {
            (Value::Int(a), Value::Int(b)) => Some(Value::Bool(a >= b)),
            (Value::Float(a), Value::Float(b)) => Some(Value::Bool(a >= b)),
            (Value::Int(a), Value::Float(b)) => Some(Value::Bool((*a as f64) >= *b)),
            (Value::Float(a), Value::Int(b)) => Some(Value::Bool(*a >= *b as f64)),
            (Value::Timestamp(a), Value::Timestamp(b)) => Some(Value::Bool(a >= b)),
            (Value::Duration(a), Value::Duration(b)) => Some(Value::Bool(a >= b)),
            (Value::Str(a), Value::Str(b)) => {
                ordered(a, b)?;
                Some(Value::Bool(a >= b))
            }
            _ => None,
        },
        // Membership widens as `==` does: `3 in [3.0]` holds.
        BinOp::In | BinOp::NotIn => {
            let found = match (left_val, right_val) {
                (val, Value::Array(arr)) => contains_value(arr, val)?,
                (Value::Str(key), Value::Map(m)) => {
                    pay_walk(key.len())?;
                    m.contains_key(&**key)
                }
                (Value::Str(sub), Value::Str(s)) => {
                    pay_walk(s.len() + sub.len())?;
                    s.contains(&**sub)
                }
                _ => return None,
            };
            Some(Value::Bool(found == (op == BinOp::In)))
        }
        _ => None,
    }
}

/// Evaluate expression using EvalContext.
/// This is a convenience wrapper for callers who have already constructed an EvalContext.
/// Internally delegates to eval_expr_with_functions.
#[inline]
#[allow(dead_code)] // Public API for external use
pub fn eval_expr_ctx(expr: &varpulis_core::ast::Expr, ctx: &EvalContext) -> Option<Value> {
    eval_expr_with_functions(expr, ctx.event, ctx.seq_ctx, ctx.functions, ctx.bindings)
}

/// The events a `.pattern()` matcher sees, as the value its parameter is
/// bound to: one map per event, its fields and its `event_type`.
pub fn pattern_events(events: &[SharedEvent]) -> Value {
    Value::array(
        events
            .iter()
            .map(|e| {
                let mut map: IndexMap<std::sync::Arc<str>, Value, FxBuildHasher> =
                    IndexMap::with_capacity_and_hasher(e.data.len() + 2, FxBuildHasher);
                map.insert(
                    "event_type".into(),
                    Value::Str(e.event_type.to_string().into()),
                );
                for (k, v) in &e.data {
                    if !varpulis_core::event_time::is_reserved(k) {
                        map.insert(k.clone(), v.clone());
                    }
                }
                // The event's time (one clock), whatever field of that name
                // it carries.
                match e.time_millis() {
                    Some(ms) => {
                        map.insert("timestamp".into(), Value::Int(ms));
                    }
                    None => {
                        map.shift_remove("timestamp");
                    }
                }
                Value::map(map)
            })
            .collect(),
    )
}

/// What a `.pattern()` matcher reads: `pattern_vars` and the events, under
/// the name `events` and under the lambda's parameter; and what it
/// evaluates, the lambda's body (any other expression as it is).
fn pattern_scope<'m>(
    matcher: &'m varpulis_core::ast::Expr,
    events: Value,
    pattern_vars: &FxHashMap<String, Value>,
) -> (&'m varpulis_core::ast::Expr, FxHashMap<String, Value>) {
    let mut bindings = pattern_vars.clone();
    let body = match matcher {
        Expr::Lambda { params, body } => {
            if let Some(param) = params.first() {
                bindings.insert(param.clone(), events.clone());
            }
            body.as_ref()
        }
        other => other,
    };
    bindings.entry("events".to_string()).or_insert(events);
    (body, bindings)
}

/// Evaluate a `.pattern()` matcher on `events`.
///
/// The body of `name: events => body` is evaluated as any expression is (a
/// `.where()`, an `.emit()`), with `events` and the lambda's parameter bound
/// to the events ([`pattern_events`]) and nothing else: a bare name the
/// matcher does not bind has no value. One in which a user-function call was
/// cut has no value and counts in [`calls_cut`].
pub fn eval_pattern_expr(
    expr: &varpulis_core::ast::Expr,
    events: &[SharedEvent],
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
    pattern_vars: &FxHashMap<String, Value>,
) -> Option<Value> {
    let events = pattern_vars
        .get("events")
        .cloned()
        .unwrap_or_else(|| pattern_events(events));
    let (body, bindings) = pattern_scope(expr, events, pattern_vars);
    eval_expr_with_functions(body, &Event::new(""), ctx, functions, &bindings)
}

/// The verdict of a `.pattern()` matcher on `events`.
///
/// Whether it lets them through, and whether a condition without a value
/// decided that it does not: the verdict a `.where()` gives
/// ([`filter_verdict`]), on the matcher's body with its parameter bound to
/// the events (see [`eval_pattern_expr`]).
pub fn pattern_verdict(
    matcher: &varpulis_core::ast::Expr,
    events: &[SharedEvent],
    functions: &FxHashMap<String, UserFunction>,
) -> (bool, bool) {
    let (body, bindings) = pattern_scope(matcher, pattern_events(events), &FxHashMap::default());
    filter_verdict(
        body,
        &Event::new(""),
        SequenceContext::empty(),
        functions,
        &bindings,
    )
}

/// Evaluate a binary operation
pub fn eval_binary_op(
    op: &varpulis_core::ast::BinOp,
    left: &Value,
    right: &Value,
) -> Option<Value> {
    use varpulis_core::ast::BinOp;

    match op {
        BinOp::Gt => match (left, right) {
            (Value::Int(l), Value::Int(r)) => Some(Value::Bool(l > r)),
            (Value::Float(l), Value::Float(r)) => Some(Value::Bool(l > r)),
            (Value::Int(l), Value::Float(r)) => Some(Value::Bool((*l as f64) > *r)),
            (Value::Float(l), Value::Int(r)) => Some(Value::Bool(*l > (*r as f64))),
            (Value::Timestamp(l), Value::Timestamp(r)) => Some(Value::Bool(l > r)),
            (Value::Duration(l), Value::Duration(r)) => Some(Value::Bool(l > r)),
            (Value::Str(l), Value::Str(r)) => Some(Value::Bool(l > r)),
            _ => None,
        },
        BinOp::Lt => match (left, right) {
            (Value::Int(l), Value::Int(r)) => Some(Value::Bool(l < r)),
            (Value::Float(l), Value::Float(r)) => Some(Value::Bool(l < r)),
            (Value::Int(l), Value::Float(r)) => Some(Value::Bool((*l as f64) < *r)),
            (Value::Float(l), Value::Int(r)) => Some(Value::Bool(*l < (*r as f64))),
            (Value::Timestamp(l), Value::Timestamp(r)) => Some(Value::Bool(l < r)),
            (Value::Duration(l), Value::Duration(r)) => Some(Value::Bool(l < r)),
            (Value::Str(l), Value::Str(r)) => Some(Value::Bool(l < r)),
            _ => None,
        },
        BinOp::Ge => match (left, right) {
            (Value::Int(l), Value::Int(r)) => Some(Value::Bool(l >= r)),
            (Value::Float(l), Value::Float(r)) => Some(Value::Bool(l >= r)),
            (Value::Int(l), Value::Float(r)) => Some(Value::Bool((*l as f64) >= *r)),
            (Value::Float(l), Value::Int(r)) => Some(Value::Bool(*l >= (*r as f64))),
            (Value::Timestamp(l), Value::Timestamp(r)) => Some(Value::Bool(l >= r)),
            (Value::Duration(l), Value::Duration(r)) => Some(Value::Bool(l >= r)),
            (Value::Str(l), Value::Str(r)) => Some(Value::Bool(l >= r)),
            _ => None,
        },
        BinOp::Le => match (left, right) {
            (Value::Int(l), Value::Int(r)) => Some(Value::Bool(l <= r)),
            (Value::Float(l), Value::Float(r)) => Some(Value::Bool(l <= r)),
            (Value::Int(l), Value::Float(r)) => Some(Value::Bool((*l as f64) <= *r)),
            (Value::Float(l), Value::Int(r)) => Some(Value::Bool(*l <= (*r as f64))),
            (Value::Timestamp(l), Value::Timestamp(r)) => Some(Value::Bool(l <= r)),
            (Value::Duration(l), Value::Duration(r)) => Some(Value::Bool(l <= r)),
            (Value::Str(l), Value::Str(r)) => Some(Value::Bool(l <= r)),
            _ => None,
        },
        // See the note on `Value::vpl_eq`: int/float widen, as they do for
        // every other comparison in this same match.
        BinOp::Eq => Some(Value::Bool(left.vpl_eq(right))),
        BinOp::NotEq => Some(Value::Bool(!left.vpl_eq(right))),
        BinOp::And => {
            let l = left.as_bool().unwrap_or(false);
            let r = right.as_bool().unwrap_or(false);
            Some(Value::Bool(l && r))
        }
        BinOp::Or => {
            let l = left.as_bool().unwrap_or(false);
            let r = right.as_bool().unwrap_or(false);
            Some(Value::Bool(l || r))
        }
        _ => None,
    }
}

// ============================================================================
// ExprEvaluator bridge for varpulis-sase
// ============================================================================

/// Bridge implementation that connects the SASE engine's ExprEvaluator trait
/// to the runtime's eval_filter_expr function.
///
/// It knows no user function: a program's patterns use the evaluator the
/// engine installs once the program is loaded, which does.
#[derive(Debug)]
pub struct RuntimeExprEvaluator;

impl varpulis_sase::ExprEvaluator for RuntimeExprEvaluator {
    fn eval(
        &self,
        expr: &varpulis_core::ast::Expr,
        event: &Event,
        captured: &rustc_hash::FxHashMap<String, varpulis_sase::SharedEvent>,
    ) -> Option<Value> {
        // Build SequenceContext from captured events
        let captured_events: rustc_hash::FxHashMap<String, Event> = captured
            .iter()
            .map(|(k, v)| (k.clone(), (**v).clone()))
            .collect();
        let ctx = SequenceContext {
            captured: captured_events,
            previous: None,
        };
        eval_filter_expr(expr, event, &ctx)
    }

    fn eval_uncounted(
        &self,
        expr: &varpulis_core::ast::Expr,
        event: &Event,
        captured: &rustc_hash::FxHashMap<String, varpulis_sase::SharedEvent>,
    ) -> Option<Value> {
        uncounted(|| self.eval(expr, event, captured))
    }

    /// The semantics `ExprEvaluator::indexable_comparisons` describes are
    /// this evaluator's: `eval_filter_expr` with no bindings and no
    /// functions. A change to how it reads names, members, arithmetic or
    /// comparisons must be checked against the predicate index
    /// (`varpulis-sase` `run_index.rs`, `CapturedRef::value`).
    fn indexable_comparisons(&self) -> bool {
        true
    }
}

/// The evaluator of a program's sequence steps: an expression in a step's
/// condition is read as a `.where()` reads it, with the program's functions
/// and the events the run captured.
///
/// A call cut past [`MAX_CALL_DEPTH`] fails the condition and counts in
/// [`calls_cut`], as in a `.where()`. A condition the step took from the
/// stream it names is read on the event alone and counts nothing: the
/// stream counts it.
pub(crate) struct ProgramExprEvaluator {
    functions: std::sync::Arc<FxHashMap<String, UserFunction>>,
}

impl ProgramExprEvaluator {
    pub(crate) const fn new(functions: std::sync::Arc<FxHashMap<String, UserFunction>>) -> Self {
        Self { functions }
    }

    /// The captured events as the evaluator reads them.
    fn context(
        captured: &rustc_hash::FxHashMap<String, varpulis_sase::SharedEvent>,
    ) -> std::borrow::Cow<'static, SequenceContext> {
        if captured.is_empty() {
            return std::borrow::Cow::Borrowed(SequenceContext::empty());
        }
        std::borrow::Cow::Owned(SequenceContext {
            captured: captured
                .iter()
                .map(|(k, v)| (k.clone(), (**v).clone()))
                .collect(),
            previous: None,
        })
    }
}

impl std::fmt::Debug for ProgramExprEvaluator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProgramExprEvaluator")
            .field("functions", &self.functions.len())
            .finish()
    }
}

thread_local! {
    static NO_BINDINGS: FxHashMap<String, Value> = FxHashMap::default();
}

impl varpulis_sase::ExprEvaluator for ProgramExprEvaluator {
    fn eval(
        &self,
        expr: &varpulis_core::ast::Expr,
        event: &Event,
        captured: &rustc_hash::FxHashMap<String, varpulis_sase::SharedEvent>,
    ) -> Option<Value> {
        let ctx = Self::context(captured);
        NO_BINDINGS
            .with(|bindings| eval_expr_with_functions(expr, event, &ctx, &self.functions, bindings))
    }

    fn verdict(
        &self,
        expr: &varpulis_core::ast::Expr,
        event: &Event,
        captured: &rustc_hash::FxHashMap<String, varpulis_sase::SharedEvent>,
    ) -> (bool, bool) {
        let ctx = Self::context(captured);
        NO_BINDINGS.with(|bindings| filter_verdict(expr, event, &ctx, &self.functions, bindings))
    }

    fn eval_uncounted(
        &self,
        expr: &varpulis_core::ast::Expr,
        event: &Event,
        captured: &rustc_hash::FxHashMap<String, varpulis_sase::SharedEvent>,
    ) -> Option<Value> {
        uncounted(|| self.eval(expr, event, captured))
    }

    /// As for [`RuntimeExprEvaluator`]: names, members, arithmetic and
    /// comparisons are `eval_inner`'s, and the index plans no call.
    fn indexable_comparisons(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Values of every kind, numbers that compare across kinds, and lists
    /// and maps that hold them.
    fn samples() -> Vec<Value> {
        let map = |pairs: &[(&str, Value)]| {
            Value::map(
                pairs
                    .iter()
                    .map(|(k, v)| (Arc::from(*k), v.clone()))
                    .collect(),
            )
        };
        let scalars = vec![
            Value::Null,
            Value::Bool(true),
            Value::Bool(false),
            Value::Int(0),
            Value::Int(1),
            Value::Int(-1),
            Value::Int(1 << 53),
            Value::Int((1 << 53) + 1),
            Value::Float(0.0),
            Value::Float(-0.0),
            Value::Float(1.0),
            Value::Float(f64::NAN),
            Value::Float(9_007_199_254_740_992.0),
            Value::Str("a".into()),
            Value::Str("".into()),
            Value::Str("a".repeat(600).into()),
            Value::Duration(1),
            Value::Timestamp(1),
        ];
        let mut values = scalars;
        values.push(Value::array(vec![Value::Int(1)]));
        values.push(Value::array(vec![Value::Float(1.0)]));
        values.push(Value::array(vec![Value::Int(1), Value::Str("a".into())]));
        values.push(Value::array(vec![]));
        values.push(map(&[("a", Value::Int(1)), ("b", Value::Null)]));
        values.push(map(&[("b", Value::Null), ("a", Value::Int(1))]));
        values.push(map(&[("a", Value::Float(1.0))]));
        values.push(map(&[]));
        values.push(Value::array(vec![map(&[("a", Value::Float(f64::NAN))])]));
        values
    }

    #[test]
    fn equal_answers_as_vpl_eq_does() {
        budget::refill();
        for a in &samples() {
            for b in &samples() {
                assert_eq!(equal(a, b), Some(a.vpl_eq(b)), "{a:?} == {b:?}");
            }
        }
    }

    #[test]
    fn values_equal_by_vpl_eq_hash_alike() {
        for a in &samples() {
            for b in &samples() {
                if a.vpl_eq(b) {
                    assert_eq!(eq_hash(a), eq_hash(b), "{a:?} == {b:?}");
                }
            }
        }
    }

    #[test]
    fn unique_keeps_the_first_of_each_group_vpl_eq_makes() {
        budget::refill();
        let mut items = samples();
        items.extend(samples());
        items.push(Value::Int(1 << 53));
        let mut expected: Vec<Value> = Vec::new();
        for item in &items {
            if !expected.iter().any(|kept| kept.vpl_eq(item)) {
                expected.push(item.clone());
            }
        }
        let kept = unique(items).expect("within the budget");
        assert_eq!(kept.len(), expected.len());
        for (k, e) in kept.iter().zip(&expected) {
            assert!(k.vpl_eq(e) && k == e, "{k:?} != {e:?}");
        }
    }

    #[test]
    fn char_slice_counts_characters() {
        let s = "héllo wörld";
        assert_eq!(char_slice(s, 0, 2), "hé");
        assert_eq!(char_slice(s, 1, 1), "");
        assert_eq!(char_slice(s, 6, 11), "wörld");
        assert_eq!(char_slice(s, 11, 11), "");
        assert_eq!(char_slice(s, 0, 11), s);
    }

    #[test]
    fn a_copy_pays_for_each_string_slot_and_entry() {
        let _budget = budget::enter(budget::EvalBudget::new(1000, 1000));
        budget::refill();
        let list = Value::array(vec![Value::Str("abc".into()), Value::Int(1)]);
        assert_eq!(copy(&list), Some(list.clone()));
        // Two slots and three bytes.
        assert!(budget::take_bytes(1000 - 2 * SLOT - 3));
        assert!(!budget::take_bytes(1));
    }

    #[test]
    fn a_copy_past_64_levels_is_cut() {
        budget::refill();
        let mut deep = Value::array(vec![]);
        for _ in 1..MAX_VALUE_DEPTH {
            deep = Value::array(vec![deep]);
        }
        assert!(copy(&deep).is_some());
        assert!(copy(&Value::array(vec![deep])).is_none());
        CUT.with(|c| c.set(false));
    }
}
