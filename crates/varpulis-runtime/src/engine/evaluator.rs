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
            for arg in fields {
                if let Some(value) = eval_inner(&arg.value, event, ctx, functions, bindings) {
                    new_event.data.insert(arg.name.clone().into(), value);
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

/// Evaluate a built-in function call.
///
/// This centralizes all built-in function implementations including:
/// - Math: abs, sqrt, floor, ceil, round, pow, log, log10, exp, sin, cos, tan, min, max
/// - Array/Collection: len, first, last, push, pop, reverse, sort, contains, keys, values, get, set, range, sum, avg
/// - String: to_string, to_int, to_float, trim, lower, upper, split, join, replace, starts_with, ends_with, substring
/// - Type checking: type_of, is_null, is_int, is_float, is_string, is_bool, is_array, is_map
#[inline]
fn eval_builtin_function(func_name: &str, args: &[Value]) -> Option<Value> {
    match func_name {
        // Math functions
        "abs" => args.first().and_then(|v| match v {
            Value::Int(n) => Some(Value::Int(n.abs())),
            Value::Float(f) => Some(Value::Float(f.abs())),
            _ => None,
        }),
        "sqrt" => args.first().and_then(|v| match v {
            Value::Int(n) => Some(Value::Float((*n as f64).sqrt())),
            Value::Float(f) => Some(Value::Float(f.sqrt())),
            _ => None,
        }),
        "floor" => args.first().and_then(|v| match v {
            Value::Float(f) => Some(Value::Int(f.floor() as i64)),
            Value::Int(n) => Some(Value::Int(*n)),
            _ => None,
        }),
        "ceil" => args.first().and_then(|v| match v {
            Value::Float(f) => Some(Value::Int(f.ceil() as i64)),
            Value::Int(n) => Some(Value::Int(*n)),
            _ => None,
        }),
        "round" => args.first().and_then(|v| match v {
            Value::Float(f) => Some(Value::Int(f.round() as i64)),
            Value::Int(n) => Some(Value::Int(*n)),
            _ => None,
        }),
        "pow" if args.len() == 2 => match (&args[0], &args[1]) {
            (Value::Int(a), Value::Int(b)) => Some(Value::Int((*a as f64).powi(*b as i32) as i64)),
            (Value::Float(a), Value::Int(b)) => Some(Value::Float(a.powi(*b as i32))),
            (Value::Float(a), Value::Float(b)) => Some(Value::Float(a.powf(*b))),
            (Value::Int(a), Value::Float(b)) => Some(Value::Float((*a as f64).powf(*b))),
            _ => None,
        },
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
        "min" if args.len() == 2 => match (&args[0], &args[1]) {
            (Value::Int(a), Value::Int(b)) => Some(Value::Int(*a.min(b))),
            (Value::Float(a), Value::Float(b)) => Some(Value::Float(a.min(*b))),
            (Value::Int(a), Value::Float(b)) => Some(Value::Float((*a as f64).min(*b))),
            (Value::Float(a), Value::Int(b)) => Some(Value::Float(a.min(*b as f64))),
            _ => None,
        },
        "max" if args.len() == 2 => match (&args[0], &args[1]) {
            (Value::Int(a), Value::Int(b)) => Some(Value::Int(*a.max(b))),
            (Value::Float(a), Value::Float(b)) => Some(Value::Float(a.max(*b))),
            (Value::Int(a), Value::Float(b)) => Some(Value::Float((*a as f64).max(*b))),
            (Value::Float(a), Value::Int(b)) => Some(Value::Float(a.max(*b as f64))),
            _ => None,
        },

        // Array/Collection functions
        "len" => args.first().and_then(|v| match v {
            Value::Str(s) => Some(Value::Int(s.len() as i64)),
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
        "sort" => args.first().and_then(|v| match v {
            Value::Array(arr) => {
                let mut arr = arr.clone();
                arr.sort_by(|a, b| match (a, b) {
                    (Value::Int(x), Value::Int(y)) => x.cmp(y),
                    (Value::Float(x), Value::Float(y)) => {
                        x.partial_cmp(y).unwrap_or(std::cmp::Ordering::Equal)
                    }
                    (Value::Str(x), Value::Str(y)) => x.cmp(y),
                    _ => std::cmp::Ordering::Equal,
                });
                Some(Value::Array(arr))
            }
            _ => None,
        }),
        "contains" if args.len() == 2 => match (&args[0], &args[1]) {
            (Value::Array(arr), val) => Some(Value::Bool(arr.contains(val))),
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
        "sum" => args.first().and_then(|v| match v {
            Value::Array(arr) => {
                let sum: f64 = arr
                    .iter()
                    .filter_map(|v| match v {
                        Value::Int(n) => Some(*n as f64),
                        Value::Float(f) => Some(*f),
                        _ => None,
                    })
                    .sum();
                Some(Value::Float(sum))
            }
            _ => None,
        }),
        "avg" => args.first().and_then(|v| match v {
            Value::Array(arr) => {
                let nums: Vec<f64> = arr
                    .iter()
                    .filter_map(|v| match v {
                        Value::Int(n) => Some(*n as f64),
                        Value::Float(f) => Some(*f),
                        _ => None,
                    })
                    .collect();
                if nums.is_empty() {
                    Some(Value::Float(0.0))
                } else {
                    Some(Value::Float(nums.iter().sum::<f64>() / nums.len() as f64))
                }
            }
            _ => None,
        }),

        // String functions
        "to_string" => args.first().map(|v| Value::Str(format!("{v}").into())),
        "to_int" => args.first().and_then(|v| match v {
            Value::Int(n) => Some(Value::Int(*n)),
            Value::Float(f) => Some(Value::Int(*f as i64)),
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
                let strs: Vec<String> = arr.iter().map(|v| format!("{v}")).collect();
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
                let end = if args.len() >= 3 {
                    match &args[2] {
                        Value::Int(n) => *n as usize,
                        _ => return None,
                    }
                } else {
                    s.len()
                };
                let chars: Vec<char> = s.chars().collect();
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
                    let filtered: Vec<Value> = arr
                        .into_iter()
                        .filter(|item| {
                            let mut local = bindings.clone();
                            local.insert(param_name.clone(), item.clone());
                            eval_inner(body, event, ctx, functions, &local)
                                .and_then(|v| v.as_bool())
                                .unwrap_or(false)
                        })
                        .collect();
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
                    let mapped: Vec<Value> = arr
                        .iter()
                        .cloned()
                        .filter_map(|item| {
                            let mut local = bindings.clone();
                            local.insert(param_name.clone(), item);
                            eval_inner(body, event, ctx, functions, &local)
                        })
                        .collect();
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
            bindings
                .get(name)
                .cloned()
                .or_else(|| event.get(name).cloned())
        }
        Expr::Null => Some(Value::Null),
        Expr::Int(n) => Some(Value::Int(*n)),
        Expr::Float(f) => Some(Value::Float(*f)),
        Expr::Str(s) => Some(Value::Str(s.clone().into())),
        Expr::Bool(b) => Some(Value::Bool(*b)),
        Expr::Duration(ns) => Some(Value::Duration(*ns)),

        // Array literal: [1, 2, 3]
        Expr::Array(items) => {
            let values: Vec<Value> = items
                .iter()
                .filter_map(|e| eval_inner(e, event, ctx, functions, bindings))
                .collect();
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
                    return captured.get(member).cloned();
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
                    return event.get(member).cloned();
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
                // Kleene aggregate functions: sum(f.field), avg(f.field), etc.
                // These are pre-computed in pipeline.rs and stored as _agg_{func}_{alias}_{field}
                if let Some(first_arg) = args.first() {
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
        Expr::Binary { op, left, right } => {
            let left_val = eval_inner(left, event, ctx, functions, bindings)?;
            let right_val = eval_inner(right, event, ctx, functions, bindings)?;

            match op {
                BinOp::Add => match (&left_val, &right_val) {
                    // Checked: overflow yields None (dropped) rather than
                    // panicking the worker in overflow-checked builds.
                    (Value::Int(a), Value::Int(b)) => a.checked_add(*b).map(Value::Int),
                    (Value::Float(a), Value::Float(b)) => Some(Value::Float(a + b)),
                    (Value::Int(a), Value::Float(b)) => Some(Value::Float(*a as f64 + b)),
                    (Value::Float(a), Value::Int(b)) => Some(Value::Float(a + *b as f64)),
                    (Value::Str(_), Value::Str(_)) => match (left_val, right_val) {
                        (Value::Str(a), Value::Str(b)) => {
                            let mut result = a.into_string();
                            result.push_str(&b);
                            Some(Value::Str(result.into()))
                        }
                        _ => unreachable!(),
                    },
                    _ => None,
                },
                BinOp::Sub => match (&left_val, &right_val) {
                    (Value::Int(a), Value::Int(b)) => a.checked_sub(*b).map(Value::Int),
                    (Value::Float(a), Value::Float(b)) => Some(Value::Float(a - b)),
                    (Value::Int(a), Value::Float(b)) => Some(Value::Float(*a as f64 - b)),
                    (Value::Float(a), Value::Int(b)) => Some(Value::Float(a - *b as f64)),
                    _ => None,
                },
                BinOp::Mul => match (&left_val, &right_val) {
                    (Value::Int(a), Value::Int(b)) => a.checked_mul(*b).map(Value::Int),
                    (Value::Float(a), Value::Float(b)) => Some(Value::Float(a * b)),
                    (Value::Int(a), Value::Float(b)) => Some(Value::Float(*a as f64 * b)),
                    (Value::Float(a), Value::Int(b)) => Some(Value::Float(a * *b as f64)),
                    _ => None,
                },
                BinOp::Div => match (&left_val, &right_val) {
                    // checked_div covers both divide-by-zero and i64::MIN / -1.
                    (Value::Int(a), Value::Int(b)) => a.checked_div(*b).map(Value::Int),
                    (Value::Float(a), Value::Float(b)) if *b != 0.0 => Some(Value::Float(a / b)),
                    (Value::Int(a), Value::Float(b)) if *b != 0.0 => {
                        Some(Value::Float(*a as f64 / b))
                    }
                    (Value::Float(a), Value::Int(b)) if *b != 0 => {
                        Some(Value::Float(a / *b as f64))
                    }
                    _ => None,
                },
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
                BinOp::Mod => match (&left_val, &right_val) {
                    // checked_rem covers both modulo-by-zero and i64::MIN % -1.
                    (Value::Int(a), Value::Int(b)) => a.checked_rem(*b).map(Value::Int),
                    (Value::Float(a), Value::Float(b)) if *b != 0.0 => Some(Value::Float(a % b)),
                    (Value::Int(a), Value::Float(b)) if *b != 0.0 => {
                        Some(Value::Float(*a as f64 % b))
                    }
                    (Value::Float(a), Value::Int(b)) if *b != 0 => {
                        Some(Value::Float(a % *b as f64))
                    }
                    _ => None,
                },
                BinOp::Pow => match (&left_val, &right_val) {
                    (Value::Int(a), Value::Int(b)) => {
                        Some(Value::Int((*a as f64).powi(*b as i32) as i64))
                    }
                    (Value::Float(a), Value::Int(b)) => Some(Value::Float(a.powi(*b as i32))),
                    (Value::Float(a), Value::Float(b)) => Some(Value::Float(a.powf(*b))),
                    (Value::Int(a), Value::Float(b)) => Some(Value::Float((*a as f64).powf(*b))),
                    _ => None,
                },
                BinOp::In => match (&left_val, &right_val) {
                    (val, Value::Array(arr)) => Some(Value::Bool(arr.contains(val))),
                    (Value::Str(key), Value::Map(m)) => Some(Value::Bool(m.contains_key(&**key))),
                    (Value::Str(sub), Value::Str(s)) => Some(Value::Bool(s.contains(&**sub))),
                    _ => None,
                },
                BinOp::NotIn => match (&left_val, &right_val) {
                    (val, Value::Array(arr)) => Some(Value::Bool(!arr.contains(val))),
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
                varpulis_core::ast::UnaryOp::Neg => match val {
                    Value::Int(n) => Some(Value::Int(-n)),
                    Value::Float(f) => Some(Value::Float(-f)),
                    _ => None,
                },
                _ => None,
            }
        }

        Expr::If {
            cond,
            then_branch,
            else_branch,
        } => {
            // Evaluate condition
            let cond_val = eval_inner(cond, event, ctx, functions, bindings)?;
            if cond_val.as_bool().unwrap_or(false) {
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

/// Evaluate a pattern expression; one in which a user-function call was cut
/// has no value and counts in [`calls_cut`].
pub fn eval_pattern_expr(
    expr: &varpulis_core::ast::Expr,
    events: &[SharedEvent],
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
    pattern_vars: &FxHashMap<String, Value>,
) -> Option<Value> {
    evaluation(None, || {
        eval_pattern_inner(expr, events, ctx, functions, pattern_vars)
    })
}

#[allow(clippy::only_used_in_recursion)]
fn eval_pattern_inner(
    expr: &varpulis_core::ast::Expr,
    events: &[SharedEvent],
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
    pattern_vars: &FxHashMap<String, Value>,
) -> Option<Value> {
    use varpulis_core::ast::{Arg, Expr};

    match expr {
        // Lambda: params => body - evaluate body with params bound
        Expr::Lambda { params: _, body } => {
            // For pattern lambdas, the first param is typically "events"
            eval_pattern_inner(body, events, ctx, functions, pattern_vars)
        }

        // Block with let bindings
        Expr::Block { stmts, result } => {
            let mut local_vars = pattern_vars.clone();
            for (name, _ty, value_expr, _mutable) in stmts {
                if let Some(val) =
                    eval_pattern_inner(value_expr, events, ctx, functions, &local_vars)
                {
                    local_vars.insert(name.clone(), val);
                }
            }
            eval_pattern_inner(result, events, ctx, functions, &local_vars)
        }

        // Function call - check for builtins
        Expr::Call { func, args } => {
            if let Expr::Ident(func_name) = func.as_ref() {
                // len() on arrays
                if func_name == "len" {
                    if let Some(Arg::Positional(arr_expr)) = args.first() {
                        if let Some(Value::Array(arr)) =
                            eval_pattern_inner(arr_expr, events, ctx, functions, pattern_vars)
                        {
                            return Some(Value::Int(arr.len() as i64));
                        }
                    }
                }

                // first() - get first element of array
                if func_name == "first" {
                    if let Some(Arg::Positional(arr_expr)) = args.first() {
                        if let Some(Value::Array(arr)) =
                            eval_pattern_inner(arr_expr, events, ctx, functions, pattern_vars)
                        {
                            return arr.first().cloned();
                        }
                    }
                }

                // last() - get last element of array
                if func_name == "last" {
                    if let Some(Arg::Positional(arr_expr)) = args.first() {
                        if let Some(Value::Array(arr)) =
                            eval_pattern_inner(arr_expr, events, ctx, functions, pattern_vars)
                        {
                            return arr.last().cloned();
                        }
                    }
                }

                // avg() - average of array
                if func_name == "avg" {
                    if let Some(Arg::Positional(arr_expr)) = args.first() {
                        if let Some(Value::Array(arr)) =
                            eval_pattern_inner(arr_expr, events, ctx, functions, pattern_vars)
                        {
                            let nums: Vec<f64> = arr
                                .iter()
                                .filter_map(|v| match v {
                                    Value::Int(n) => Some(*n as f64),
                                    Value::Float(f) => Some(*f),
                                    _ => None,
                                })
                                .collect();
                            if nums.is_empty() {
                                return Some(Value::Float(0.0));
                            }
                            let avg = nums.iter().sum::<f64>() / nums.len() as f64;
                            return Some(Value::Float(avg));
                        }
                    }
                }

                // variance() - variance of array
                if func_name == "variance" {
                    if let Some(Arg::Positional(arr_expr)) = args.first() {
                        if let Some(Value::Array(arr)) =
                            eval_pattern_inner(arr_expr, events, ctx, functions, pattern_vars)
                        {
                            let nums: Vec<f64> = arr
                                .iter()
                                .filter_map(|v| match v {
                                    Value::Int(n) => Some(*n as f64),
                                    Value::Float(f) => Some(*f),
                                    _ => None,
                                })
                                .collect();
                            if nums.is_empty() {
                                return Some(Value::Float(0.0));
                            }
                            let mean = nums.iter().sum::<f64>() / nums.len() as f64;
                            let variance = nums.iter().map(|x| (x - mean).powi(2)).sum::<f64>()
                                / nums.len() as f64;
                            return Some(Value::Float(variance));
                        }
                    }
                }

                // sum() - sum of array
                if func_name == "sum" {
                    if let Some(Arg::Positional(arr_expr)) = args.first() {
                        if let Some(Value::Array(arr)) =
                            eval_pattern_inner(arr_expr, events, ctx, functions, pattern_vars)
                        {
                            let sum: f64 = arr
                                .iter()
                                .filter_map(|v| match v {
                                    Value::Int(n) => Some(*n as f64),
                                    Value::Float(f) => Some(*f),
                                    _ => None,
                                })
                                .sum();
                            return Some(Value::Float(sum));
                        }
                    }
                }

                // min() - minimum of array
                if func_name == "min" {
                    if let Some(Arg::Positional(arr_expr)) = args.first() {
                        if let Some(Value::Array(arr)) =
                            eval_pattern_inner(arr_expr, events, ctx, functions, pattern_vars)
                        {
                            let min = arr
                                .iter()
                                .filter_map(|v| match v {
                                    Value::Int(n) => Some(*n as f64),
                                    Value::Float(f) => Some(*f),
                                    _ => None,
                                })
                                .fold(f64::INFINITY, f64::min);
                            if min.is_infinite() {
                                return None;
                            }
                            return Some(Value::Float(min));
                        }
                    }
                }

                // max() - maximum of array
                if func_name == "max" {
                    if let Some(Arg::Positional(arr_expr)) = args.first() {
                        if let Some(Value::Array(arr)) =
                            eval_pattern_inner(arr_expr, events, ctx, functions, pattern_vars)
                        {
                            let max = arr
                                .iter()
                                .filter_map(|v| match v {
                                    Value::Int(n) => Some(*n as f64),
                                    Value::Float(f) => Some(*f),
                                    _ => None,
                                })
                                .fold(f64::NEG_INFINITY, f64::max);
                            if max.is_infinite() {
                                return None;
                            }
                            return Some(Value::Float(max));
                        }
                    }
                }
            }

            // Method calls on arrays: .filter(), .map(), .flatten()
            if let Expr::Member {
                expr: receiver,
                member,
            } = func.as_ref()
            {
                let receiver_val =
                    eval_pattern_inner(receiver, events, ctx, functions, pattern_vars)?;

                match member.as_str() {
                    "filter" => {
                        if let Value::Array(arr) = receiver_val {
                            if let Some(Arg::Positional(Expr::Lambda { params, body })) =
                                args.first()
                            {
                                let param_name =
                                    params.first().cloned().unwrap_or_else(|| "x".to_string());
                                let filtered: Vec<Value> = arr
                                    .into_iter()
                                    .filter(|item| {
                                        let mut local = pattern_vars.clone();
                                        local.insert(param_name.clone(), item.clone());
                                        eval_pattern_inner(body, events, ctx, functions, &local)
                                            .and_then(|v| v.as_bool())
                                            .unwrap_or(false)
                                    })
                                    .collect();
                                return Some(Value::array(filtered));
                            }
                        }
                    }
                    "map" => {
                        if let Value::Array(arr) = receiver_val {
                            if let Some(Arg::Positional(Expr::Lambda { params, body })) =
                                args.first()
                            {
                                let mapped: Vec<Value> = arr
                                    .iter()
                                    .cloned()
                                    .filter_map(|item| {
                                        let mut local = pattern_vars.clone();

                                        // Handle multi-param lambdas for sliding_pairs: (e1, e2) => ...
                                        if params.len() >= 2 {
                                            if let Value::Array(pair) = &item {
                                                if pair.len() >= 2 {
                                                    local
                                                        .insert(params[0].clone(), pair[0].clone());
                                                    local
                                                        .insert(params[1].clone(), pair[1].clone());
                                                } else {
                                                    return None;
                                                }
                                            } else {
                                                return None;
                                            }
                                        } else {
                                            // Single param lambda
                                            let param_name = params
                                                .first()
                                                .cloned()
                                                .unwrap_or_else(|| "x".to_string());
                                            local.insert(param_name, item);
                                        }

                                        eval_pattern_inner(body, events, ctx, functions, &local)
                                    })
                                    .collect();
                                return Some(Value::array(mapped));
                            }
                        }
                    }
                    "flatten" => {
                        if let Value::Array(arr) = receiver_val {
                            let flattened: Vec<Value> = arr
                                .iter()
                                .cloned()
                                .flat_map(|item| {
                                    if let Value::Array(inner) = item {
                                        (*inner).into_iter()
                                    } else {
                                        vec![item].into_iter()
                                    }
                                })
                                .collect();
                            return Some(Value::array(flattened));
                        }
                    }
                    "len" | "count" => {
                        if let Value::Array(arr) = receiver_val {
                            return Some(Value::Int(arr.len() as i64));
                        }
                    }
                    "sliding_pairs" => {
                        // Generate pairs of consecutive elements: [a, b, c] -> [[a, b], [b, c]]
                        if let Value::Array(arr) = receiver_val {
                            if arr.len() < 2 {
                                return Some(Value::array(vec![]));
                            }
                            let pairs: Vec<Value> = arr
                                .windows(2)
                                .map(|pair| Value::array(pair.to_vec()))
                                .collect();
                            return Some(Value::array(pairs));
                        }
                    }
                    "first" => {
                        if let Value::Array(arr) = receiver_val {
                            return arr.first().cloned();
                        }
                    }
                    "last" => {
                        if let Value::Array(arr) = receiver_val {
                            return arr.last().cloned();
                        }
                    }
                    "sum" => {
                        if let Value::Array(arr) = receiver_val {
                            let sum: f64 = arr
                                .iter()
                                .filter_map(|v| match v {
                                    Value::Int(n) => Some(*n as f64),
                                    Value::Float(f) => Some(*f),
                                    _ => None,
                                })
                                .sum();
                            return Some(Value::Float(sum));
                        }
                    }
                    "avg" => {
                        if let Value::Array(arr) = receiver_val {
                            let nums: Vec<f64> = arr
                                .iter()
                                .filter_map(|v| match v {
                                    Value::Int(n) => Some(*n as f64),
                                    Value::Float(f) => Some(*f),
                                    _ => None,
                                })
                                .collect();
                            if nums.is_empty() {
                                return Some(Value::Float(0.0));
                            }
                            let avg = nums.iter().sum::<f64>() / nums.len() as f64;
                            return Some(Value::Float(avg));
                        }
                    }
                    "min" => {
                        if let Value::Array(arr) = receiver_val {
                            let min = arr
                                .iter()
                                .filter_map(|v| match v {
                                    Value::Int(n) => Some(*n as f64),
                                    Value::Float(f) => Some(*f),
                                    _ => None,
                                })
                                .fold(f64::INFINITY, f64::min);
                            if min.is_infinite() {
                                return None;
                            }
                            return Some(Value::Float(min));
                        }
                    }
                    "max" => {
                        if let Value::Array(arr) = receiver_val {
                            let max = arr
                                .iter()
                                .filter_map(|v| match v {
                                    Value::Int(n) => Some(*n as f64),
                                    Value::Float(f) => Some(*f),
                                    _ => None,
                                })
                                .fold(f64::NEG_INFINITY, f64::max);
                            if max.is_infinite() {
                                return None;
                            }
                            return Some(Value::Float(max));
                        }
                    }
                    _ => {}
                }
            }

            None
        }

        // Member access
        Expr::Member {
            expr: receiver,
            member,
        } => {
            let recv_val = eval_pattern_inner(receiver, events, ctx, functions, pattern_vars)?;
            match recv_val {
                Value::Map(m) => m.get(member.as_str()).cloned(),
                _ => None,
            }
        }

        // Identifier lookup
        Expr::Ident(name) => pattern_vars.get(name).cloned(),

        // Literals
        Expr::Int(n) => Some(Value::Int(*n)),
        Expr::Float(f) => Some(Value::Float(*f)),
        Expr::Bool(b) => Some(Value::Bool(*b)),
        Expr::Str(s) => Some(Value::Str(s.clone().into())),

        // Binary comparison
        Expr::Binary { op, left, right } => {
            let l = eval_pattern_inner(left, events, ctx, functions, pattern_vars)?;
            let r = eval_pattern_inner(right, events, ctx, functions, pattern_vars)?;
            eval_binary_op(op, &l, &r)
        }

        _ => None,
    }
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
