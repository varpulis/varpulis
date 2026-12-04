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

use std::cell::RefCell;

use indexmap::IndexMap;
use rustc_hash::{FxBuildHasher, FxHashMap};
use tracing::debug;
use varpulis_core::ast::Expr;
use varpulis_core::span::Spanned;
use varpulis_core::{Stmt, Value};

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
/// When a user-function call in `f` was cut (see [`calls_cut`]), the
/// evaluation failed and nothing it emitted is returned.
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
/// flow result. Statements in which a user-function call was cut give
/// `(Continue, None)` and count in [`calls_cut`].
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
        let (result, value) = eval_stmt_inner(&stmt.node, event, ctx, functions, bindings);
        // A cut call fails the evaluation: run nothing more of it, and
        // leave every loop and function on the way out.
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

        // For loop
        Stmt::For { var, iter, body } => {
            // Phase 3: Lazy range evaluation — detect Expr::Range before materializing
            if let Expr::Range {
                start,
                end,
                inclusive,
            } = iter
            {
                let s = eval_inner(start, event, ctx, functions, bindings).and_then(|v| v.as_int());
                let e = eval_inner(end, event, ctx, functions, bindings).and_then(|v| v.as_int());
                if let (Some(s), Some(e)) = (s, e) {
                    if *inclusive {
                        for i in s..=e {
                            match bindings.get_mut(var) {
                                Some(existing) => *existing = Value::Int(i),
                                None => {
                                    bindings.insert(var.clone(), Value::Int(i));
                                }
                            }
                            let (result, _) =
                                eval_stmts_inner(body, event, ctx, functions, bindings);
                            match result {
                                StmtResult::Break => break,
                                StmtResult::ContinueLoop => continue,
                                StmtResult::Return(v) => return (StmtResult::Return(v), None),
                                StmtResult::Continue => {}
                            }
                        }
                    } else {
                        for i in s..e {
                            match bindings.get_mut(var) {
                                Some(existing) => *existing = Value::Int(i),
                                None => {
                                    bindings.insert(var.clone(), Value::Int(i));
                                }
                            }
                            let (result, _) =
                                eval_stmts_inner(body, event, ctx, functions, bindings);
                            match result {
                                StmtResult::Break => break,
                                StmtResult::ContinueLoop => continue,
                                StmtResult::Return(v) => return (StmtResult::Return(v), None),
                                StmtResult::Continue => {}
                            }
                        }
                    }
                }
                return (StmtResult::Continue, None);
            }

            let iter_val = eval_inner(iter, event, ctx, functions, bindings);

            if let Some(Value::Array(items)) = iter_val {
                for item in items.iter().cloned() {
                    match bindings.get_mut(var) {
                        Some(existing) => *existing = item,
                        None => {
                            bindings.insert(var.clone(), item);
                        }
                    }
                    let (result, _) = eval_stmts_inner(body, event, ctx, functions, bindings);

                    match result {
                        StmtResult::Break => break,
                        StmtResult::ContinueLoop => continue,
                        StmtResult::Return(v) => return (StmtResult::Return(v), None),
                        StmtResult::Continue => {}
                    }
                }
            } else if let Some(Value::Map(map)) = iter_val {
                // Iterate over map entries as [key, value] pairs
                for (key, value) in map.iter() {
                    let pair = Value::array(vec![Value::Str((&**key).into()), value.clone()]);
                    match bindings.get_mut(var) {
                        Some(existing) => *existing = pair,
                        None => {
                            bindings.insert(var.clone(), pair);
                        }
                    }
                    let (result, _) = eval_stmts_inner(body, event, ctx, functions, bindings);

                    match result {
                        StmtResult::Break => break,
                        StmtResult::ContinueLoop => continue,
                        StmtResult::Return(v) => return (StmtResult::Return(v), None),
                        StmtResult::Continue => {}
                    }
                }
            }
            // Also support iterating over ranges (0..n)
            else if let Some(Value::Int(n)) = iter_val {
                for i in 0..n {
                    match bindings.get_mut(var) {
                        Some(existing) => *existing = Value::Int(i),
                        None => {
                            bindings.insert(var.clone(), Value::Int(i));
                        }
                    }
                    let (result, _) = eval_stmts_inner(body, event, ctx, functions, bindings);

                    match result {
                        StmtResult::Break => break,
                        StmtResult::ContinueLoop => continue,
                        StmtResult::Return(v) => return (StmtResult::Return(v), None),
                        StmtResult::Continue => {}
                    }
                }
            }

            (StmtResult::Continue, None)
        }

        // While loop
        Stmt::While { cond, body } => {
            let max_iterations = 10_000; // Safety limit
            let mut iterations = 0;

            loop {
                iterations += 1;
                if iterations > max_iterations {
                    debug!("While loop exceeded max iterations ({})", max_iterations);
                    break;
                }

                let cond_val = eval_inner(cond, event, ctx, functions, bindings);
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
            let cond_val = eval_inner(cond, event, ctx, functions, bindings);

            if cond_val.and_then(|v| v.as_bool()).unwrap_or(false) {
                return eval_stmts_inner(then_branch, event, ctx, functions, bindings);
            }

            // Check elif branches
            for (elif_cond, elif_body) in elif_branches {
                let elif_val = eval_inner(elif_cond, event, ctx, functions, bindings);
                if elif_val.and_then(|v| v.as_bool()).unwrap_or(false) {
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
            (StmtResult::Return(value.clone()), value)
        }

        // Emit event statement
        Stmt::Emit { event_type, fields } => {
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
/// An evaluation is cut when a user-function call in it went past
/// [`MAX_CALL_DEPTH`]: an expression, a filter, a call. Monotonic; a
/// caller counts the difference across the work it attributes.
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

/// An evaluation that failed because a user-function call in it was cut.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CallCut;

/// [`eval_expr_with_functions`], or [`CallCut`] when a call in it was cut.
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

/// Run one evaluation, `cut` in place of its result if a call in it was cut.
///
/// Nested evaluations pass a cut outwards; only the outermost counts it.
fn evaluation<R>(cut: R, run: impl FnOnce() -> R) -> R {
    let outer = EVALUATIONS.with(|e| e.replace(e.get() + 1));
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
    }
    cut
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
/// whole call: it returns `None` and counts in [`calls_cut`].
pub fn call_user_function(
    func: &UserFunction,
    args: &[Value],
    event: &Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
) -> Option<Value> {
    evaluation(None, || {
        call_user_function_inner(func, args, event, ctx, functions)
    })
}

fn call_user_function_inner(
    func: &UserFunction,
    args: &[Value],
    event: &Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
) -> Option<Value> {
    // Once a call is cut, the evaluation has failed: make no other.
    if CUT.with(std::cell::Cell::get) {
        return None;
    }
    let Some(_level) = CallLevel::enter() else {
        debug!(
            "call to {} cut: more than {MAX_CALL_DEPTH} calls open",
            func.name
        );
        CUT.with(|c| c.set(true));
        return None;
    };
    on_enough_stack(|| call_body(func, args, event, ctx, functions))
}

fn call_body(
    func: &UserFunction,
    args: &[Value],
    event: &Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
) -> Option<Value> {
    // Bind parameters to argument values (pre-allocate for params + local vars)
    let mut bindings =
        FxHashMap::with_capacity_and_hasher(func.params.len() + 8, Default::default());
    for (i, (param_name, _)) in func.params.iter().enumerate() {
        if let Some(val) = args.get(i) {
            bindings.insert(param_name.clone(), val.clone());
        }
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

    EMPTY_FUNCTIONS.with(|functions| {
        EMPTY_BINDINGS.with(|bindings| eval_inner(expr, event, ctx, functions, bindings))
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
    let call = Expr::Call {
        func: Box::new(Expr::Ident(func_name.to_string())),
        args: std::iter::once(Arg::Positional(Expr::Ident(member.clone())))
            .chain(rest.iter().cloned())
            .collect(),
    };
    let (aggregate, field) = super::compiler::compile_agg_expr(&call)?;
    let events: Vec<Event> = taken
        .iter()
        .filter_map(|v| match v {
            Value::Map(fields) => {
                let mut e = Event::with_capacity_at(
                    std::sync::Arc::clone(&event.event_type),
                    fields.len(),
                    event.timestamp,
                );
                e.data.clone_from(fields);
                Some(e)
            }
            _ => None,
        })
        .collect();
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
#[inline]
fn eval_builtin_function(func_name: &str, args: &[Value]) -> Option<Value> {
    match func_name {
        // Math functions
        "abs" => args.first().and_then(varpulis_core::arith::abs),
        "sqrt" => args.first().and_then(|v| match v {
            Value::Int(n) => Some(Value::Float((*n as f64).sqrt())),
            Value::Float(f) => Some(Value::Float(f.sqrt())),
            _ => None,
        }),
        // To a whole number, an integer: none for a NaN, an infinity or a
        // float past the integers, which the cast made 0 or the nearest end.
        "floor" => args.first().and_then(|v| match v {
            Value::Float(f) => varpulis_core::arith::whole(f.floor()).map(Value::Int),
            Value::Int(n) => Some(Value::Int(*n)),
            _ => None,
        }),
        "ceil" => args.first().and_then(|v| match v {
            Value::Float(f) => varpulis_core::arith::whole(f.ceil()).map(Value::Int),
            Value::Int(n) => Some(Value::Int(*n)),
            _ => None,
        }),
        // `round(x)`: the nearest integer, a half away from zero.
        // `round(x, n)`: a float, to `n` decimals from 0 to 15, a half away
        // from zero as `x * 10^n` is computed. The second argument used to
        // be ignored.
        "round" if args.len() == 2 => {
            let decimals = match &args[1] {
                Value::Int(n) if (0..=15).contains(n) => *n as i32,
                _ => return None,
            };
            let x = match &args[0] {
                Value::Int(n) => *n as f64,
                Value::Float(f) => *f,
                _ => return None,
            };
            let scale = 10f64.powi(decimals);
            let rounded = (x * scale).round() / scale;
            rounded.is_finite().then_some(Value::Float(rounded))
        }
        "round" => args.first().and_then(|v| match v {
            Value::Float(f) => varpulis_core::arith::whole(f.round()).map(Value::Int),
            Value::Int(n) => Some(Value::Int(*n)),
            _ => None,
        }),
        "pow" if args.len() == 2 => {
            varpulis_core::arith::binary(varpulis_core::ast::BinOp::Pow, &args[0], &args[1])
        }
        "log" => args.first().and_then(|v| match v {
            Value::Int(n) => Some(Value::Float((*n as f64).ln())),
            Value::Float(f) => Some(Value::Float(f.ln())),
            _ => None,
        }),
        "log10" => args.first().and_then(|v| match v {
            Value::Int(n) => Some(Value::Float((*n as f64).log10())),
            Value::Float(f) => Some(Value::Float(f.log10())),
            _ => None,
        }),
        "exp" => args.first().and_then(|v| match v {
            Value::Int(n) => Some(Value::Float((*n as f64).exp())),
            Value::Float(f) => Some(Value::Float(f.exp())),
            _ => None,
        }),
        "sin" => args.first().and_then(|v| match v {
            Value::Int(n) => Some(Value::Float((*n as f64).sin())),
            Value::Float(f) => Some(Value::Float(f.sin())),
            _ => None,
        }),
        "cos" => args.first().and_then(|v| match v {
            Value::Int(n) => Some(Value::Float((*n as f64).cos())),
            Value::Float(f) => Some(Value::Float(f.cos())),
            _ => None,
        }),
        "tan" => args.first().and_then(|v| match v {
            Value::Int(n) => Some(Value::Float((*n as f64).tan())),
            Value::Float(f) => Some(Value::Float(f.tan())),
            _ => None,
        }),
        // Of two numbers. A NaN has no order, so neither has a least or a
        // greatest with it: `f64::min` answered the other number.
        "min" if args.len() == 2 => match (&args[0], &args[1]) {
            (Value::Int(a), Value::Int(b)) => Some(Value::Int(*a.min(b))),
            (a, b) => {
                let (a, b) = (finite_order(a)?, finite_order(b)?);
                Some(Value::Float(a.min(b)))
            }
        },
        "max" if args.len() == 2 => match (&args[0], &args[1]) {
            (Value::Int(a), Value::Int(b)) => Some(Value::Int(*a.max(b))),
            (a, b) => {
                let (a, b) = (finite_order(a)?, finite_order(b)?);
                Some(Value::Float(a.max(b)))
            }
        },

        // Of an array of numbers: its least and greatest, as a float; no
        // value for an empty list or one that holds anything else.
        "min" if args.len() == 1 => {
            let min = some_array_numbers(&args[0])?
                .into_iter()
                .fold(f64::INFINITY, f64::min);
            Some(Value::Float(min))
        }
        "max" if args.len() == 1 => {
            let max = some_array_numbers(&args[0])?
                .into_iter()
                .fold(f64::NEG_INFINITY, f64::max);
            Some(Value::Float(max))
        }
        // The population variance of an array of numbers.
        "variance" => {
            let nums = some_array_numbers(args.first()?)?;
            let n = nums.len() as f64;
            let mean = nums.iter().sum::<f64>() / n;
            Some(Value::Float(
                nums.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / n,
            ))
        }

        // Array/Collection functions
        "count" => args.first().and_then(|v| match v {
            Value::Array(a) => Some(Value::Int(a.len() as i64)),
            _ => None,
        }),
        // One level: `[1, [2, 3]]` is `[1, 2, 3]`.
        "flatten" => args.first().and_then(|v| match v {
            Value::Array(arr) => Some(Value::array(
                arr.iter()
                    .flat_map(|item| match item {
                        Value::Array(inner) => inner.as_ref().clone(),
                        other => vec![other.clone()],
                    })
                    .collect(),
            )),
            _ => None,
        }),
        // Each element with the next: `[a, b, c]` is `[[a, b], [b, c]]`.
        "sliding_pairs" => args.first().and_then(|v| match v {
            Value::Array(arr) => Some(Value::array(
                arr.windows(2)
                    .map(|pair| Value::array(pair.to_vec()))
                    .collect(),
            )),
            _ => None,
        }),
        // A string's length in characters, not bytes: `len("hé")` is 2.
        "len" => args.first().and_then(|v| match v {
            Value::Str(s) => Some(Value::Int(s.chars().count() as i64)),
            Value::Array(a) => Some(Value::Int(a.len() as i64)),
            Value::Map(m) => Some(Value::Int(m.len() as i64)),
            _ => None,
        }),
        "first" => args.first().and_then(|v| match v {
            Value::Array(a) => a.first().cloned(),
            _ => None,
        }),
        "last" => args.first().and_then(|v| match v {
            Value::Array(a) => a.last().cloned(),
            _ => None,
        }),
        "push" if args.len() == 2 => {
            if let Value::Array(mut arr) = args[0].clone() {
                arr.push(args[1].clone());
                Some(Value::Array(arr))
            } else {
                None
            }
        }
        "pop" => args.first().and_then(|v| match v {
            Value::Array(arr) => {
                let mut arr = arr.clone();
                arr.pop().map(|_| Value::Array(arr))
            }
            _ => None,
        }),
        "reverse" => args.first().and_then(|v| match v {
            Value::Array(arr) => {
                let mut arr = arr.clone();
                arr.reverse();
                Some(Value::Array(arr))
            }
            Value::Str(s) => Some(Value::Str(s.chars().rev().collect::<String>().into())),
            _ => None,
        }),
        // Strings in their order, numbers by value (an integer against a
        // float as `<` compares them). A list that holds anything else,
        // mixes strings and numbers, or holds a NaN has no order, and no
        // value: an order made up for it would pass for a sorted list.
        "sort" => args.first().and_then(|v| match v {
            Value::Array(arr) => {
                let mut arr = arr.clone();
                if arr.iter().all(|x| matches!(x, Value::Str(_))) {
                    arr.sort_by(|a, b| match (a, b) {
                        (Value::Str(x), Value::Str(y)) => x.cmp(y),
                        _ => std::cmp::Ordering::Equal,
                    });
                } else if arr.iter().all(|x| matches!(x, Value::Int(_))) {
                    arr.sort_by_key(|x| match x {
                        Value::Int(n) => *n,
                        _ => 0,
                    });
                } else {
                    let number = |x: &Value| match x {
                        Value::Int(n) => Some(*n as f64),
                        Value::Float(f) if !f.is_nan() => Some(*f),
                        _ => None,
                    };
                    if !arr.iter().all(|x| number(x).is_some()) {
                        return None;
                    }
                    arr.sort_by(|a, b| {
                        number(a)
                            .unwrap_or_default()
                            .total_cmp(&number(b).unwrap_or_default())
                    });
                }
                Some(Value::Array(arr))
            }
            _ => None,
        }),
        "contains" if args.len() == 2 => match (&args[0], &args[1]) {
            // Widens as `==` does: `contains([3.0], 3)` holds.
            (Value::Array(arr), val) => Some(Value::Bool(arr.iter().any(|item| item.vpl_eq(val)))),
            (Value::Str(s), Value::Str(sub)) => Some(Value::Bool(s.contains(&**sub))),
            (Value::Map(m), Value::Str(key)) => Some(Value::Bool(m.contains_key(&**key))),
            _ => None,
        },
        "keys" => args.first().and_then(|v| match v {
            Value::Map(m) => Some(Value::array(
                m.keys().map(|k| Value::Str((&**k).into())).collect(),
            )),
            _ => None,
        }),
        "values" => args.first().and_then(|v| match v {
            Value::Map(m) => Some(Value::array(m.values().cloned().collect())),
            _ => None,
        }),
        "get" if args.len() == 2 => match (&args[0], &args[1]) {
            (Value::Array(arr), Value::Int(idx)) => arr.get(*idx as usize).cloned(),
            (Value::Map(m), Value::Str(key)) => m.get(&**key).cloned(),
            _ => None,
        },
        "set" if args.len() == 3 => match (&args[0], &args[1], &args[2]) {
            (Value::Array(arr), Value::Int(idx), val) => {
                let mut arr = arr.clone();
                let idx = *idx as usize;
                if idx < arr.len() {
                    arr[idx] = val.clone();
                }
                Some(Value::Array(arr))
            }
            (Value::Map(m), Value::Str(key), val) => {
                let mut m = m.clone();
                m.insert((&**key).into(), val.clone());
                Some(Value::Map(m))
            }
            _ => None,
        },
        "range" if !args.is_empty() => {
            let (start, end) = if args.len() >= 2 {
                match (&args[0], &args[1]) {
                    (Value::Int(s), Value::Int(e)) => (*s, *e),
                    _ => return None,
                }
            } else if let Value::Int(n) = &args[0] {
                (0, *n)
            } else {
                return None;
            };
            Some(Value::array((start..end).map(Value::Int).collect()))
        }
        // The sum of an array of numbers; 0 for an empty list.
        "sum" => {
            // `fold` from 0.0: `Iterator::sum` of no float is -0.0.
            let nums = array_numbers(args.first()?)?;
            Some(Value::Float(nums.iter().fold(0.0, |total, n| total + n)))
        }
        "avg" => {
            let nums = some_array_numbers(args.first()?)?;
            Some(Value::Float(nums.iter().sum::<f64>() / nums.len() as f64))
        }

        // String functions
        "to_string" => args.first().map(|v| Value::Str(text(v).into())),
        "to_int" => args.first().and_then(|v| match v {
            Value::Int(n) => Some(Value::Int(*n)),
            Value::Float(f) => varpulis_core::arith::whole(f.trunc()).map(Value::Int),
            Value::Str(s) => s.parse::<i64>().ok().map(Value::Int),
            Value::Bool(b) => Some(Value::Int(i64::from(*b))),
            _ => None,
        }),
        "to_float" => args.first().and_then(|v| match v {
            Value::Int(n) => Some(Value::Float(*n as f64)),
            Value::Float(f) => Some(Value::Float(*f)),
            Value::Str(s) => s.parse::<f64>().ok().map(Value::Float),
            _ => None,
        }),
        "trim" => args.first().and_then(|v| match v {
            Value::Str(s) => Some(Value::Str(s.trim().to_string().into())),
            _ => None,
        }),
        "lower" | "lowercase" => args.first().and_then(|v| match v {
            Value::Str(s) => Some(Value::Str(s.to_lowercase().into())),
            _ => None,
        }),
        "upper" | "uppercase" => args.first().and_then(|v| match v {
            Value::Str(s) => Some(Value::Str(s.to_uppercase().into())),
            _ => None,
        }),
        "split" if args.len() == 2 => match (&args[0], &args[1]) {
            (Value::Str(s), Value::Str(sep)) => Some(Value::array(
                s.split(&**sep).map(|p| Value::Str(p.into())).collect(),
            )),
            _ => None,
        },
        "join" if args.len() == 2 => match (&args[0], &args[1]) {
            (Value::Array(arr), Value::Str(sep)) => {
                let strs: Vec<String> = arr.iter().map(text).collect();
                Some(Value::Str(strs.join(&**sep).into()))
            }
            _ => None,
        },
        "replace" if args.len() == 3 => match (&args[0], &args[1], &args[2]) {
            (Value::Str(s), Value::Str(from), Value::Str(to)) => {
                Some(Value::Str(s.replace(&**from, to).into()))
            }
            _ => None,
        },
        "starts_with" if args.len() == 2 => match (&args[0], &args[1]) {
            (Value::Str(s), Value::Str(prefix)) => Some(Value::Bool(s.starts_with(&**prefix))),
            _ => None,
        },
        "ends_with" if args.len() == 2 => match (&args[0], &args[1]) {
            (Value::Str(s), Value::Str(suffix)) => Some(Value::Bool(s.ends_with(&**suffix))),
            _ => None,
        },
        "regex_match" if args.len() == 2 => match (&args[0], &args[1]) {
            (Value::Str(s), Value::Str(pattern)) => regex_is_match(pattern, s).map(Value::Bool),
            _ => None,
        },
        "substring" if args.len() >= 2 => match &args[0] {
            Value::Str(s) => {
                let start = match &args[1] {
                    Value::Int(n) => *n as usize,
                    _ => return None,
                };
                let chars: Vec<char> = s.chars().collect();
                // In characters, as `start`: the default end was the byte
                // length, past the last character of a non-ASCII string.
                let end = if args.len() >= 3 {
                    match &args[2] {
                        Value::Int(n) => *n as usize,
                        _ => return None,
                    }
                } else {
                    chars.len()
                };
                (start <= end && end <= chars.len())
                    .then(|| Value::Str(chars[start..end].iter().collect::<String>().into()))
            }
            _ => None,
        },

        // Type checking
        "type_of" => args.first().map(|v| {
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
        "is_null" => args.first().map(|v| Value::Bool(matches!(v, Value::Null))),
        "is_int" => args
            .first()
            .map(|v| Value::Bool(matches!(v, Value::Int(_)))),
        "is_float" => args
            .first()
            .map(|v| Value::Bool(matches!(v, Value::Float(_)))),
        "is_string" => args
            .first()
            .map(|v| Value::Bool(matches!(v, Value::Str(_)))),
        "is_bool" => args
            .first()
            .map(|v| Value::Bool(matches!(v, Value::Bool(_)))),
        "is_array" => args
            .first()
            .map(|v| Value::Bool(matches!(v, Value::Array(_)))),
        "is_map" => args
            .first()
            .map(|v| Value::Bool(matches!(v, Value::Map(_)))),
        "coalesce" => args.iter().find(|v| !matches!(v, Value::Null)).cloned(),
        "unique" => args.first().and_then(|v| match v {
            Value::Array(arr) => {
                let mut kept: Vec<Value> = Vec::with_capacity(arr.len());
                for item in arr.iter() {
                    if !kept.iter().any(|seen| seen.vpl_eq(item)) {
                        kept.push(item.clone());
                    }
                }
                Some(Value::array(kept))
            }
            _ => None,
        }),
        "clamp" if args.len() == 3 => match (&args[0], &args[1], &args[2]) {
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
fn eval_args(
    args: &[varpulis_core::ast::Arg],
    event: &Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
    bindings: &FxHashMap<String, Value>,
) -> Vec<Value> {
    args.iter()
        .map(|arg| match arg {
            // A lambda is read by the method that takes it, from the raw
            // arguments; as a value it is nothing.
            varpulis_core::ast::Arg::Positional(Expr::Lambda { .. }) => Value::Null,
            varpulis_core::ast::Arg::Positional(e) | varpulis_core::ast::Arg::Named(_, e) => {
                eval_inner(e, event, ctx, functions, bindings).unwrap_or(Value::Null)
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
fn eval_method_call(
    method: &str,
    receiver: Value,
    raw_args: &[varpulis_core::ast::Arg],
    arg_values: &[Value],
    event: &Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
    bindings: &FxHashMap<String, Value>,
) -> Option<Value> {
    match method {
        // Lambda methods on arrays — need special handling
        "filter" => {
            if let Value::Array(arr) = receiver {
                if let Some(varpulis_core::ast::Arg::Positional(Expr::Lambda { params, body })) =
                    raw_args.first()
                {
                    let param_name = params.first().cloned().unwrap_or_else(|| "x".to_string());
                    // An element the condition cannot judge leaves the
                    // whole list without a value, as an event a `.where()`
                    // cannot judge is counted: dropping it in silence gave
                    // a list computed from part of the input.
                    let mut filtered = Vec::with_capacity(arr.len());
                    for item in arr.into_iter() {
                        let mut local = bindings.clone();
                        local.insert(param_name.clone(), item.clone());
                        if eval_inner(body, event, ctx, functions, &local)?.as_bool()? {
                            filtered.push(item);
                        }
                    }
                    return Some(Value::array(filtered));
                }
            }
            None
        }
        "map" => {
            if let Value::Array(arr) = receiver {
                if let Some(varpulis_core::ast::Arg::Positional(Expr::Lambda { params, body })) =
                    raw_args.first()
                {
                    let param_name = params.first().cloned().unwrap_or_else(|| "x".to_string());
                    // An element whose result has no value, or that is no
                    // pair for `(a, b) => ...`, leaves the whole list
                    // without a value: a list with that element left out
                    // would be computed from part of the input.
                    let mut mapped = Vec::with_capacity(arr.len());
                    for item in arr.into_iter() {
                        let mut local = bindings.clone();
                        // `(a, b) => ...` takes a pair apart
                        // (`sliding_pairs()`).
                        if let [first, second, ..] = params.as_slice() {
                            let Value::Array(pair) = item else {
                                return None;
                            };
                            let [a, b] = pair.as_slice() else {
                                return None;
                            };
                            local.insert(first.clone(), a.clone());
                            local.insert(second.clone(), b.clone());
                        } else {
                            local.insert(param_name.clone(), item);
                        }
                        mapped.push(eval_inner(body, event, ctx, functions, &local)?);
                    }
                    return Some(Value::array(mapped));
                }
            }
            None
        }
        // All other methods — delegate to eval_builtin_function with receiver as first arg
        _ => {
            let mut full_args = vec![receiver];
            full_args.extend_from_slice(arg_values);
            eval_builtin_function(method, &full_args)
        }
    }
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
                let arg_values = eval_args(args, event, ctx, functions, bindings);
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
        _ => match eval_inner(expr, event, ctx, functions, bindings).and_then(|v| v.as_bool()) {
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
        Expr::Ident(name) => {
            // Check bindings first, then event, then context
            bindings.get(name).cloned().or_else(|| {
                event_time_field(event, name).unwrap_or_else(|| event.get(name).cloned())
            })
        }
        Expr::Null => Some(Value::Null),
        Expr::Int(n) => Some(Value::Int(*n)),
        Expr::Float(f) => Some(Value::Float(*f)),
        Expr::Str(s) => Some(Value::Str(s.clone().into())),
        Expr::Bool(b) => Some(Value::Bool(*b)),
        Expr::Duration(ns) => Some(Value::Duration(*ns)),

        // Array literal: [1, 2, 3]. An element with no value leaves the
        // list without one: dropping it moved every element after it.
        Expr::Array(items) => {
            let values = items
                .iter()
                .map(|e| eval_inner(e, event, ctx, functions, bindings))
                .collect::<Option<Vec<Value>>>()?;
            Some(Value::array(values))
        }

        // Map literal: { "key": value, ... }
        Expr::Map(entries) => {
            let mut map: IndexMap<std::sync::Arc<str>, Value, FxBuildHasher> =
                IndexMap::with_hasher(FxBuildHasher);
            for (key, value_expr) in entries {
                if let Some(value) = eval_inner(value_expr, event, ctx, functions, bindings) {
                    map.insert(key.clone().into(), value);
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
            let container_val = if let Expr::Ident(alias) = container.as_ref() {
                event
                    .get(format!("_events_{alias}").as_str())
                    .cloned()
                    .or_else(|| eval_inner(container, event, ctx, functions, bindings))?
            } else {
                eval_inner(container, event, ctx, functions, bindings)?
            };
            let index_val = eval_inner(index, event, ctx, functions, bindings)?;

            match (&container_val, &index_val) {
                (Value::Array(arr), Value::Int(idx)) => {
                    let idx = if *idx < 0 {
                        (arr.len() as i64 + idx) as usize
                    } else {
                        *idx as usize
                    };
                    arr.get(idx).cloned()
                }
                (Value::Map(m), Value::Str(key)) => m.get(&**key).cloned(),
                (Value::Str(s), Value::Int(idx)) => {
                    let chars: Vec<char> = s.chars().collect();
                    let idx = if *idx < 0 {
                        (chars.len() as i64 + idx) as usize
                    } else {
                        *idx as usize
                    };
                    chars.get(idx).map(|c| Value::Str(c.to_string().into()))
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
            let container_val = eval_inner(container, event, ctx, functions, bindings)?;
            let start_val = start
                .as_ref()
                .and_then(|e| eval_inner(e, event, ctx, functions, bindings))
                .and_then(|v| v.as_int())
                .unwrap_or(0) as usize;

            match container_val {
                Value::Array(arr) => {
                    let end_val = end
                        .as_ref()
                        .and_then(|e| eval_inner(e, event, ctx, functions, bindings))
                        .and_then(|v| v.as_int())
                        .unwrap_or(arr.len() as i64) as usize;
                    let end_val = end_val.min(arr.len());
                    if start_val <= end_val {
                        Some(Value::array(arr[start_val..end_val].to_vec()))
                    } else {
                        Some(Value::array(vec![]))
                    }
                }
                Value::Str(s) => {
                    let chars: Vec<char> = s.chars().collect();
                    let end_val = end
                        .as_ref()
                        .and_then(|e| eval_inner(e, event, ctx, functions, bindings))
                        .and_then(|v| v.as_int())
                        .unwrap_or(chars.len() as i64) as usize;
                    let end_val = end_val.min(chars.len());
                    if start_val <= end_val {
                        Some(Value::Str(
                            chars[start_val..end_val].iter().collect::<String>().into(),
                        ))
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
                eval_inner(start, event, ctx, functions, bindings).and_then(|v| v.as_int())?;
            let end_val =
                eval_inner(end, event, ctx, functions, bindings).and_then(|v| v.as_int())?;

            let range: Vec<Value> = if *inclusive {
                (start_val..=end_val).map(Value::Int).collect()
            } else {
                (start_val..end_val).map(Value::Int).collect()
            };
            Some(Value::array(range))
        }

        // Null coalescing: expr ?? default
        Expr::Coalesce { expr: e, default } => {
            let val = eval_inner(e, event, ctx, functions, bindings);
            match val {
                Some(Value::Null) | None => eval_inner(default, event, ctx, functions, bindings),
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
                        return Some(v.clone());
                    }
                }

                // First check sequence context for captured events
                if let Some(captured) = ctx.get(alias.as_str()) {
                    return event_time_field(captured, member)
                        .unwrap_or_else(|| captured.get(member).cloned());
                }
                // Check bindings for captured event
                if let Some(Value::Map(m)) = bindings.get(alias) {
                    if let Some(v) = m.get(member.as_str()) {
                        return Some(v.clone());
                    }
                }
                // Then check event data with prefixed field name (for join results)
                // Try dot notation (alias.field) - this is how JoinBuffer stores fields
                let prefixed_dot = format!("{alias}.{member}");
                if let Some(value) = event.get(&prefixed_dot) {
                    return Some(value.clone());
                }
                // Try underscore notation (alias_field)
                let prefixed_underscore = format!("{alias}_{member}");
                if let Some(value) = event.get(&prefixed_underscore) {
                    return Some(value.clone());
                }
                // Also try the member directly if alias matches event type
                if alias == &*event.event_type {
                    return event_time_field(event, member)
                        .unwrap_or_else(|| event.get(member).cloned());
                }
            }
            // General case: evaluate object, extract member from Map
            // Enables first(f).ip, last(f).field, b[0].field patterns
            let obj_val = eval_inner(object, event, ctx, functions, bindings)?;
            if let Value::Map(map) = obj_val {
                return map.get(member.as_str()).cloned();
            }
            None
        }
        Expr::Call { func, args } => {
            if let Expr::Ident(func_name) = func.as_ref() {
                if CLOSURE_AGGREGATES.contains(&func_name.as_str()) {
                    if let Some(value) = closure_aggregate(func_name, args, event) {
                        return Some(value);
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
                                        return Some(val.clone());
                                    }
                                }
                            }
                        }
                        "count" => {
                            if let Expr::Ident(alias) = arg_expr {
                                let key = format!("_count_{alias}");
                                if let Some(val) = event.get(&key) {
                                    return Some(val.clone());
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
                                        return Some(val.clone());
                                    }
                                }
                            }
                        }
                        "first" | "last" => {
                            if let Expr::Ident(alias) = arg_expr {
                                let key = format!("_{}_{alias}", func_name);
                                if let Some(val) = event.get(&key) {
                                    return Some(val.clone());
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
                                        let collected: Vec<Value> = events_arr
                                            .iter()
                                            .filter_map(|ev| match ev {
                                                Value::Map(m) => m.get(field.as_str()).cloned(),
                                                _ => None,
                                            })
                                            .collect();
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
                                    return Some(val.clone());
                                }
                            }
                        }
                        _ => {}
                    }
                }

                // Evaluate arguments
                let arg_values = eval_args(args, event, ctx, functions, bindings);

                // Check user-defined functions first - use full statement evaluation
                if let Some(user_fn) = functions.get(func_name) {
                    return call_user_function_inner(user_fn, &arg_values, event, ctx, functions);
                }

                // Delegate to centralized built-in function evaluator
                eval_builtin_function(func_name, &arg_values)
            } else if let Expr::Member {
                expr: receiver,
                member,
            } = func.as_ref()
            {
                // Method call: receiver.method(args)
                // A receiver the event does not carry is `null`, as a missing
                // argument is: `b.is_null()` holds for an event without `b`.
                let receiver_val =
                    eval_inner(receiver, event, ctx, functions, bindings).unwrap_or(Value::Null);
                let arg_values = eval_args(args, event, ctx, functions, bindings);
                eval_method_call(
                    member,
                    receiver_val,
                    args,
                    &arg_values,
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
                eval_inner(e, event, ctx, functions, bindings)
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
                eval_inner(left, event, ctx, functions, bindings),
                None | Some(Value::Null)
            ))),
            _ => None,
        },
        Expr::Binary { op, left, right } => {
            let left_val = eval_inner(left, event, ctx, functions, bindings)?;
            let right_val = eval_inner(right, event, ctx, functions, bindings)?;

            match op {
                // One arithmetic for the evaluator, the constant folder and
                // the checks at load: exact on integers, no value where the
                // result is none (`varpulis_core::arith`).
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
                | BinOp::Shr => varpulis_core::arith::binary(*op, &left_val, &right_val),
                // `vpl_eq`, not `==`: VPL's equality widens int/float exactly
                // as `<`/`>`/`<=`/`>=` below already do, and exactly as the
                // SASE+ predicate evaluator does, so the same predicate means
                // the same thing in `.where()` and in a `->` sequence step.
                BinOp::Eq => Some(Value::Bool(left_val.vpl_eq(&right_val))),
                BinOp::NotEq => Some(Value::Bool(!left_val.vpl_eq(&right_val))),
                BinOp::Lt => match (&left_val, &right_val) {
                    (Value::Int(a), Value::Int(b)) => Some(Value::Bool(a < b)),
                    (Value::Float(a), Value::Float(b)) => Some(Value::Bool(a < b)),
                    (Value::Int(a), Value::Float(b)) => Some(Value::Bool((*a as f64) < *b)),
                    (Value::Float(a), Value::Int(b)) => Some(Value::Bool(*a < *b as f64)),
                    (Value::Timestamp(a), Value::Timestamp(b)) => Some(Value::Bool(a < b)),
                    (Value::Duration(a), Value::Duration(b)) => Some(Value::Bool(a < b)),
                    (Value::Str(a), Value::Str(b)) => Some(Value::Bool(a < b)),
                    _ => None,
                },
                BinOp::Le => match (&left_val, &right_val) {
                    (Value::Int(a), Value::Int(b)) => Some(Value::Bool(a <= b)),
                    (Value::Float(a), Value::Float(b)) => Some(Value::Bool(a <= b)),
                    (Value::Int(a), Value::Float(b)) => Some(Value::Bool((*a as f64) <= *b)),
                    (Value::Float(a), Value::Int(b)) => Some(Value::Bool(*a <= *b as f64)),
                    (Value::Timestamp(a), Value::Timestamp(b)) => Some(Value::Bool(a <= b)),
                    (Value::Duration(a), Value::Duration(b)) => Some(Value::Bool(a <= b)),
                    (Value::Str(a), Value::Str(b)) => Some(Value::Bool(a <= b)),
                    _ => None,
                },
                BinOp::Gt => match (&left_val, &right_val) {
                    (Value::Int(a), Value::Int(b)) => Some(Value::Bool(a > b)),
                    (Value::Float(a), Value::Float(b)) => Some(Value::Bool(a > b)),
                    (Value::Int(a), Value::Float(b)) => Some(Value::Bool((*a as f64) > *b)),
                    (Value::Float(a), Value::Int(b)) => Some(Value::Bool(*a > *b as f64)),
                    (Value::Timestamp(a), Value::Timestamp(b)) => Some(Value::Bool(a > b)),
                    (Value::Duration(a), Value::Duration(b)) => Some(Value::Bool(a > b)),
                    (Value::Str(a), Value::Str(b)) => Some(Value::Bool(a > b)),
                    _ => None,
                },
                BinOp::Ge => match (&left_val, &right_val) {
                    (Value::Int(a), Value::Int(b)) => Some(Value::Bool(a >= b)),
                    (Value::Float(a), Value::Float(b)) => Some(Value::Bool(a >= b)),
                    (Value::Int(a), Value::Float(b)) => Some(Value::Bool((*a as f64) >= *b)),
                    (Value::Float(a), Value::Int(b)) => Some(Value::Bool(*a >= *b as f64)),
                    (Value::Timestamp(a), Value::Timestamp(b)) => Some(Value::Bool(a >= b)),
                    (Value::Duration(a), Value::Duration(b)) => Some(Value::Bool(a >= b)),
                    (Value::Str(a), Value::Str(b)) => Some(Value::Bool(a >= b)),
                    _ => None,
                },
                // Membership widens as `==` does: `3 in [3.0]` holds.
                BinOp::In => match (&left_val, &right_val) {
                    (val, Value::Array(arr)) => {
                        Some(Value::Bool(arr.iter().any(|item| item.vpl_eq(val))))
                    }
                    (Value::Str(key), Value::Map(m)) => Some(Value::Bool(m.contains_key(&**key))),
                    (Value::Str(sub), Value::Str(s)) => Some(Value::Bool(s.contains(&**sub))),
                    _ => None,
                },
                BinOp::NotIn => match (&left_val, &right_val) {
                    (val, Value::Array(arr)) => {
                        Some(Value::Bool(!arr.iter().any(|item| item.vpl_eq(val))))
                    }
                    (Value::Str(key), Value::Map(m)) => Some(Value::Bool(!m.contains_key(&**key))),
                    (Value::Str(sub), Value::Str(s)) => Some(Value::Bool(!s.contains(&**sub))),
                    _ => None,
                },
                _ => None,
            }
        }

        // `not` of a condition that yields no value (a field the event does
        // not carry) holds, as `Predicate::Not` does in a sequence step: the
        // filter of `selection and not filter` must not exclude every event
        // that lacks the filter's field.
        Expr::Unary {
            op: varpulis_core::ast::UnaryOp::Not,
            expr: inner,
        } => match eval_inner(inner, event, ctx, functions, bindings) {
            Some(Value::Bool(b)) => Some(Value::Bool(!b)),
            None | Some(Value::Null) => Some(Value::Bool(true)),
            Some(_) => None,
        },

        // Unary operations
        Expr::Unary { op, expr: inner } => {
            let val = eval_inner(inner, event, ctx, functions, bindings)?;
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
            let holds = eval_inner(cond, event, ctx, functions, bindings)?.as_bool()?;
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
        Expr::Block { stmts, result } => {
            let mut local = bindings.clone();
            for (name, _ty, value, _mutable) in stmts {
                if let Some(v) = eval_inner(value, event, ctx, functions, &local) {
                    local.insert(name.clone(), v);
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
