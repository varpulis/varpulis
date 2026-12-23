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
use varpulis_core::arith::finite;
use varpulis_core::ast::Expr;
use varpulis_core::floats::Floats;
use varpulis_core::span::Spanned;
use varpulis_core::validate::args::TopicPart;
use varpulis_core::value::FxIndexMap;
use varpulis_core::{Stmt, Type, Value};

use super::budget::{self, Cut, MAX_VALUE_DEPTH};
use super::UserFunction;
use crate::event::SharedEvent;
use crate::sequence::SequenceContext;
use crate::Event;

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
/// nothing it emitted is returned: the bytes its events took from the
/// input event's are given back. When `f` unwinds, the collector before it
/// is put back.
pub fn with_emit_collector<F, R>(f: F) -> (R, Vec<Event>)
where
    F: FnOnce() -> R,
{
    /// The collector `f` runs inside of, put back when it is dropped.
    struct Before(Option<Vec<Event>>);
    impl Drop for Before {
        fn drop(&mut self) {
            let before = self.0.take();
            EMIT_COLLECTOR.with(|c| *c.borrow_mut() = before);
        }
    }

    let before = Before(EMIT_COLLECTOR.with(|c| c.replace(Some(Vec::new()))));
    let cuts = calls_cut();
    let held = budget::input_bytes();
    let result = f();
    let mut events = EMIT_COLLECTOR
        .with(|c| c.borrow_mut().take())
        .unwrap_or_default();
    drop(before);
    if calls_cut() != cuts {
        events.clear();
        give_back_since(held);
    }
    (result, events)
}

/// Give back to the input event the bytes taken from it since it had
/// `held` left: those of the events an evaluation emitted, and of their
/// values, when the evaluation was cut and they are not emitted. Only an
/// emitted event takes bytes from the input event's.
#[cold]
fn give_back_since(held: u64) {
    budget::give_back(held.saturating_sub(budget::input_bytes()));
}

/// Whether an emit collector is installed: a `.process()` call is under
/// way, which emits the events an `emit` statement builds.
#[inline]
fn collecting() -> bool {
    EMIT_COLLECTOR.with(|c| c.borrow().is_some())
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
// What the program declares `float`
// =============================================================================

thread_local! {
    /// The types that hold a `float`, among those the program of the engine
    /// that runs on this thread names.
    static FLOATS: RefCell<Arc<Floats>> = RefCell::default();
}

/// Make `floats` the types the evaluations on this thread read, until the
/// guard returned is dropped, which puts back those before. One empty table
/// in the place of another costs their test.
pub(super) fn enter_types(floats: &Arc<Floats>) -> EnteredTypes {
    let none = floats.is_empty() && FLOATS.with_borrow(|before| before.is_empty());
    EnteredTypes((!none).then(|| FLOATS.replace(Arc::clone(floats))))
}

/// The types of an engine's entry point (see [`enter_types`]).
#[must_use]
pub(super) struct EnteredTypes(Option<Arc<Floats>>);

impl Drop for EnteredTypes {
    fn drop(&mut self) {
        if let Some(before) = self.0.take() {
            FLOATS.set(before);
        }
    }
}

/// `value`, bound to what is declared with `ty` or given by it: a float for
/// an integer where `ty` says `float` (see [`varpulis_core::floats`]).
#[inline]
fn as_declared(mut value: Value, ty: Option<&Type>) -> Option<Value> {
    use Type::{Array, Float, Map, Named, Optional, Tuple};
    if let Some(ty @ (Float | Optional(_) | Array(_) | Map(..) | Tuple(_) | Named(_))) = ty {
        pay_steps(FLOATS.with_borrow(|floats| floats.hold(&mut value, ty)))?;
    }
    Some(value)
}

/// Hold the fields of `event`, which a stream or a function has just given
/// its type, to what that type declares.
#[inline]
pub(super) fn as_its_type(event: &mut Event) {
    FLOATS.with_borrow(|floats| floats.hold_event(event));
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

        // A variable or a constant declared, and an assignment, which the
        // load makes a declaration when its variable's type holds a `float`
        // (`Floats::name_body`). A value it lacks binds nothing: the
        // name keeps what it held (a parameter, an earlier value), or reads
        // the event's field of that name. Counted.
        Stmt::VarDecl { name, value, .. }
        | Stmt::ConstDecl { name, value, .. }
        | Stmt::Assignment { name, value } => {
            if pay_walk(name.len()).is_none() {
                return (StmtResult::Continue, None);
            }
            let ty = match stmt {
                Stmt::VarDecl { ty, .. } | Stmt::ConstDecl { ty, .. } => ty.as_ref(),
                _ => None,
            };
            match eval_inner(value, event, ctx, functions, bindings) {
                Some(v) => {
                    let Some(v) = as_declared(v, ty) else {
                        return (StmtResult::Continue, None);
                    };
                    if let Some(existing) = bindings.get_mut(name) {
                        *existing = v;
                    } else {
                        bindings.insert(name.clone(), v);
                    }
                }
                None => count_statement_without_value(),
            }
            (StmtResult::Continue, None)
        }

        // For loop. Each pass is a step; a range, `range(...)` and an
        // integer are counted through, never built as a list. A range whose
        // bounds are not integers, and a value that is not a list, a map or
        // an integer (none, null, a string), run no pass. Counted.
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
                } else {
                    count_statement_without_value();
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
                        let paid = pay_walk(key.len())
                            .and_then(|()| pay_list(2))
                            .and_then(|()| pay_string(key.len()));
                        if paid.is_none() {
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
                value => match value.and_then(|v| v.as_exact_int()) {
                    Some(n) => {
                        for i in 0..n {
                            if let Some(out) =
                                for_pass(var, Value::Int(i), body, event, ctx, functions, bindings)
                            {
                                return out;
                            }
                        }
                    }
                    None => count_statement_without_value(),
                },
            }

            (StmtResult::Continue, None)
        }

        // While loop: each pass is a step, and the step budget is its only
        // bound. A condition that does not hold for want of a value, as a
        // `.where()` reads it, stops the loop. Counted.
        Stmt::While { cond, body } => {
            loop {
                if pay_steps(1).is_none() {
                    break;
                }
                let (holds, without_value) =
                    condition_verdict(cond, event, ctx, functions, bindings);
                if !holds {
                    if without_value {
                        count_statement_without_value();
                    }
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

        // If statement: a step for each condition evaluated, `if` and
        // `elif` alike, beside the statement's own. A condition that does
        // not hold for want of a value, as a `.where()` reads it, goes on to
        // the next. Counted, once per condition.
        Stmt::If {
            cond,
            then_branch,
            elif_branches,
            else_branch,
        } => {
            let branches = std::iter::once((cond, then_branch))
                .chain(elif_branches.iter().map(|(cond, body)| (cond, body)));
            for (cond, body) in branches {
                if pay_steps(1).is_none() {
                    return (StmtResult::Continue, None);
                }
                let (holds, without_value) =
                    condition_verdict(cond, event, ctx, functions, bindings);
                if holds {
                    return eval_stmts_inner(body, event, ctx, functions, bindings);
                }
                // A condition cut ends the statement: no other is
                // evaluated.
                if CUT.with(std::cell::Cell::get) {
                    return (StmtResult::Continue, None);
                }
                if without_value {
                    count_statement_without_value();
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
            // The event is paid for, as any value built, at the size it
            // takes once emitted; its fields' values as they are built.
            // Only a `.process()` call collects it, and holds it until the
            // input event is done: there, its bytes come off the input
            // event's too, and so do its values'. Elsewhere it is dropped.
            let collected = collecting();
            if pay_emitted(event_type, fields, collected).is_none() {
                return (StmtResult::Continue, None);
            }
            let mut new_event =
                Event::with_capacity_at(event_type.as_str(), fields.len(), event.timestamp);
            varpulis_core::event_time::inherit(&mut new_event, event);
            let mut takes = false;
            for arg in fields {
                if let Some(value) = eval_inner(&arg.value, event, ctx, functions, bindings) {
                    takes |= takes_bytes(&value);
                    new_event.data.insert(Arc::from(arg.name.as_str()), value);
                } else if !CUT.with(std::cell::Cell::get) {
                    // A cut call fails the whole evaluation, which emits
                    // nothing and counts in `calls_cut`.
                    count_left_out(1);
                }
            }
            if is_cut() || (collected && takes && hold_values(new_event.data.values()).is_none()) {
                return (StmtResult::Continue, None);
            }
            if collected {
                as_its_type(&mut new_event);
                collect_emitted_event(new_event);
            }
            (StmtResult::Continue, None)
        }

        // Other statements (StreamDecl, EventDecl, etc.) are not executed at runtime
        _ => (StmtResult::Continue, None),
    }
}

/// Pay for an event an `emit` statement builds (see [`pay_event`]). When no
/// `.process()` call collects it, nothing holds it once the statement is
/// done: it is paid for the same, under the evaluation's budget alone.
fn pay_emitted(
    event_type: &str,
    fields: &[varpulis_core::ast::NamedArg],
    collected: bool,
) -> Option<()> {
    let names = fields.iter().map(|f| f.name.as_str());
    if collected {
        return pay_event(event_type, names);
    }
    let fields = names.len();
    let names = names
        .map(str::len)
        .fold(event_type.len(), usize::saturating_add);
    pay_steps(fields as u64)?;
    pay_walk(names)?;
    pay_bytes(emitted_size(fields, names))
}

/// Pay for an event emitted with fields named `names`, at the size it takes
/// as the engine holds it (see [`emitted_size`]), beside its fields'
/// values. A step for each field, and for each 256 bytes of the names it
/// copies. The event is held until the input event that caused it is done:
/// its bytes come off the input event's too, and so do its values' once
/// they are built (see [`hold_values`]).
fn pay_event<'n>(event_type: &str, names: impl ExactSizeIterator<Item = &'n str>) -> Option<()> {
    let fields = names.len();
    let names = names
        .map(str::len)
        .fold(event_type.len(), usize::saturating_add);
    pay_steps(fields as u64)?;
    pay_walk(names)?;
    if budget::take_kept(emitted_size(fields, names)) {
        Some(())
    } else {
        cut(Cut::Bytes);
        None
    }
}

/// The bytes an emitted event with `fields` fields takes as the engine
/// holds it, beside its fields' values, when its type's name and its
/// fields' names take `names` bytes: the event in the list that collects
/// it, which takes up to three times its events as it grows, and in the
/// `Arc` that shares it; its type's name; its table of fields, and each
/// field's entry and name.
pub(crate) const fn emitted_size(fields: usize, names: usize) -> u64 {
    const EVENT: u64 = std::mem::size_of::<Event>() as u64;
    let table = if fields == 0 {
        0
    } else {
        TABLE.saturating_add((fields as u64).saturating_mul(ENTRY + KEY))
    };
    (4 * EVENT + 3 * ALLOC + KEY)
        .saturating_add(names as u64)
        .saturating_add(table)
}

/// Hold the values of an event the evaluation emits, some of which take bytes
/// (see [`takes_bytes`]), until the input event that caused it is done: their
/// bytes, as a copy of them is paid (see [`held_bytes_of`]), come off the input
/// event's. The evaluation paid for them as it built them, and started with no
/// more bytes than the input event had left. A step for each element and entry
/// of the lists and maps among them. `None`, and the evaluation cut, when its
/// steps run out, or for the input event's budget when fewer bytes are left.
fn hold_values<'v>(values: impl Iterator<Item = &'v Value>) -> Option<()> {
    let values = values.filter(|v| takes_bytes(v));
    let left = budget::input_bytes();
    let held = held_bytes_of(values, 0, MAX_VALUE_DEPTH, left, &mut |n| {
        pay_steps(n).is_some()
    });
    match held {
        Ok(0) => Some(()),
        Ok(bytes) if budget::take_held(bytes) => Some(()),
        // `pay_steps` cut the evaluation already.
        Err(Cut::Steps) => None,
        Ok(_) => {
            cut(Cut::Input);
            None
        }
        Err(reason) => {
            cut(reason);
            None
        }
    }
}

/// Whether a copy of `value` allocates: a string, a list or a map.
#[inline]
fn takes_bytes(value: &Value) -> bool {
    matches!(value, Value::Str(_) | Value::Array(_) | Value::Map(_))
}

/// An event emitted outside any evaluation, held until the input event that
/// caused it is done: its size as an emitted event (see [`emitted_size`])
/// and the bytes of the values it copies, as a copy of them is paid (see
/// [`held_bytes_of`]), come off the input event's, the event's before it is
/// built and each value's before it is copied. Sizing a value pays no
/// step: it visits no more elements and entries than the bytes it charges
/// allow, and stops past the bytes the input event has left. Past them,
/// the event is not emitted, what it took is given back, and it counts in
/// [`calls_cut`] as an evaluation cut for the input event's budget does.
pub(crate) struct Held {
    /// The bytes taken so far.
    bytes: u64,
}

impl Held {
    /// Hold an event of `shell` bytes, its size as an emitted event and its
    /// literals': `None`, and counted as cut, when the input event has
    /// fewer left.
    #[inline]
    pub(crate) fn start(shell: u64) -> Option<Self> {
        if budget::keep(shell) {
            Some(Self { bytes: shell })
        } else {
            refuse_emitted();
            None
        }
    }

    /// Hold `value`, which the event copies, before it is copied: `false`,
    /// with what the event took given back and counted as cut, past the
    /// bytes the input event has left.
    #[inline]
    pub(crate) fn add(&mut self, value: &Value) -> bool {
        !takes_bytes(value) || self.add_bytes(value)
    }

    fn add_bytes(&mut self, value: &Value) -> bool {
        let left = budget::input_bytes();
        // As deep as the copy that follows goes.
        match held_bytes_of(std::iter::once(value), 0, usize::MAX, left, &mut |_| true) {
            Ok(bytes) if budget::keep(bytes) => {
                self.bytes = self.bytes.saturating_add(bytes);
                true
            }
            _ => {
                budget::give_back(self.bytes);
                refuse_emitted();
                false
            }
        }
    }
}

/// Hold a copy of `event` that the engine makes as it handles an input
/// event and keeps until that input event is done: an event a stream
/// passes on under its own name, the output's copy of an event that
/// something else still holds. Its size, as [`Held`] sizes an emitted
/// event of its type, fields and values, comes off the input event's bytes
/// before the copy is made; sizing it pays no step. `false` past the bytes
/// the input event has left: the copy is not made, the event goes no
/// further, and it counts in [`calls_cut`] as an evaluation cut for the
/// input event's budget does.
pub(crate) fn hold_copy(event: &Event) -> bool {
    hold_copy_of(&event.event_type, event.data.iter())
}

/// [`hold_copy`] of an event of type `event_type` with `fields`: some of
/// those of the event it copies, or all of them and more.
pub(crate) fn hold_copy_of<'e>(
    event_type: &str,
    fields: impl Iterator<Item = (&'e Arc<str>, &'e Value)> + Clone,
) -> bool {
    let (count, names) = fields
        .clone()
        .fold((0, event_type.len()), |(count, names), (name, _)| {
            (count + 1, names.saturating_add(name.len()))
        });
    let shell = emitted_size(count, names);
    let values = fields
        .map(|(_, value)| value)
        .filter(|value| takes_bytes(value));
    let left = budget::input_bytes();
    match held_bytes_of(values, shell, usize::MAX, left, &mut |_| true) {
        Ok(bytes) if budget::keep(bytes) => true,
        _ => {
            refuse_emitted();
            false
        }
    }
}

/// Count an event emitted outside any evaluation, or a copy of an event,
/// that the bytes its input event has left could not hold.
#[cold]
fn refuse_emitted() {
    CUTS.with(|c| c.set(c.get() + 1));
    budget::report_cut(Cut::Input);
}

/// One pass of a `for` loop: `var` bound to `item`, the body run. Each
/// pass is a step, and one more for each 256 bytes of `var`. `Some`, with
/// what the loop statement gives, when the loop ends here: a `break`, a
/// `return`, a cut.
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
    if pay_steps(1u64.saturating_add((var.len() / WALK) as u64)).is_none() {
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

/// What a `for` loop counts through and an `in` looks an integer up in,
/// without building it as a list: `a..b`, `a..=b`, and a call of the built-in
/// `range` (when no function of the program is named `range`). The bounds and
/// whether the end is in it; `Some(None)` when they are not integers, which
/// runs no pass. `None` for any other expression.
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
                if pay_steps(1u64.saturating_add(args.len() as u64)).is_none() {
                    return Some(None);
                }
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
        [n] => Some((0, n.as_exact_int()?)),
        [a, b, ..] => Some((a.as_exact_int()?, b.as_exact_int()?)),
    }
}

/// `start..end` (`..=end` when `inclusive`) as a list: a step and a slot
/// per element, paid before the list is allocated.
fn range_list(start: i64, end: i64, inclusive: bool) -> Option<Value> {
    let span = i128::from(end) - i128::from(start) + i128::from(inclusive);
    let len = u64::try_from(span.max(0)).unwrap_or(u64::MAX);
    pay_steps(len)?;
    pay_bytes(LIST.saturating_add(len.saturating_mul(SLOT)))?;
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
/// call nests the evaluator once more: the limit bounds how deep that goes.
///
/// A call past the limit is cut, and a cut is an evaluation error of the
/// whole expression that made the call, not a value of that call: no
/// `coalesce`, `is_null` or `??` sees it, and no `:=` keeps an old value in
/// its place. The expression has no value, the `.where()` and the
/// `.select()` drop their event, the `.emit()` emits nothing, and each cut
/// expression counts in `LossCounters::calls_cut` (see [`calls_cut`]).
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
    /// Statements that decided on a value they lacked, on this thread, ever
    /// (see [`statements_without_value`]).
    static STATEMENTS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Without a known stack limit: where the current segment starts and
    /// how much of it the calls may use; 0 when no call is open.
    static SEGMENT_LEFT: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
}

/// Forget the calls this thread had open, and the input event it was
/// handling.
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
    budget::reset_input();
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
/// its budget of steps or bytes ([`EvalBudget`](crate::EvalBudget)) or past
/// what the budget of the input event that caused it had left, or when a
/// list or map in it nested past [`MAX_VALUE_DEPTH`]. Monotonic; a caller
/// counts the difference across the work it attributes.
pub fn calls_cut() -> u64 {
    CUTS.with(std::cell::Cell::get)
}

/// Values left out on this thread since it started.
///
/// Each field an `.emit()`, a `.select()` or an `emit` statement left out
/// because its expression had no value, each event an aggregate skipped
/// because its input expression had none, each aggregate a window's or a
/// trend's result left out, and each key a map literal left out, whatever
/// evaluated it. Monotonic; a caller counts the difference across the work
/// it attributes, as with [`calls_cut`]: a stream counts it around each of
/// its operators.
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

/// Statements that decided on a value they lacked, on this thread since it
/// started.
///
/// Each time one of these statements of a function body went on without a
/// value it needed:
///
/// - an `if` or `elif` condition that does not hold for want of a value, as
///   a `.where()` reads it (not `true` or `false`, or `false` because a
///   part of an `and` or an `or` has none): the next branch runs;
/// - a `while` condition the same way: the loop stops;
/// - a `for` over a range whose bound has no value as an integer, or over a
///   value that is not a list, a map or an integer (none, `null`, a
///   string): it runs no pass;
/// - a `:=` whose value has none: the variable keeps its value;
/// - a `var`, a `let` or a `const` whose value has none in a function body,
///   or a `var` or a `let` in a lambda's block: the name keeps what it held,
///   or reads the event's field of that name.
///
/// Each condition counts each time it is read, each pass of a loop
/// included. A statement whose evaluation was cut counts in [`calls_cut`]
/// alone. Monotonic; a caller counts the difference across the work it
/// attributes, as with [`values_left_out`].
pub fn statements_without_value() -> u64 {
    STATEMENTS.with(std::cell::Cell::get)
}

/// Count a statement that decided on a value it lacked (see
/// [`statements_without_value`]), unless the evaluation was cut.
#[cold]
fn count_statement_without_value() {
    if !is_cut() {
        STATEMENTS.with(|c| c.set(c.get() + 1));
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

/// Run `f` and forget the cuts in it, the values it left out and the
/// statements without a value it ran: for an evaluation that another
/// operator makes and counts too (a stream's `.where()` that a sequence step
/// re-reads), or one that counts nothing (whether a sequence's run could
/// have taken an event it hides).
fn uncounted<R>(f: impl FnOnce() -> R) -> R {
    let cuts = calls_cut();
    let left_out = values_left_out();
    let statements = statements_without_value();
    let result = f();
    CUTS.with(|c| c.set(cuts));
    LEFT_OUT.with(|c| c.set(left_out));
    STATEMENTS.with(|c| c.set(statements));
    result
}

/// Run one evaluation, `cut` in place of its result if it was cut.
///
/// The outermost evaluation starts with a full budget, or what the input
/// event has left when that is less, which the evaluations nested in it
/// share. Nested evaluations pass a cut outwards; only the outermost counts
/// it, and logs why (at most every few seconds).
fn evaluation<R>(cut: R, run: impl FnOnce() -> R) -> R {
    let open = Open::enter();
    let result = run();
    let (outer, earlier) = open.close();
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

/// An evaluation open on this thread: the evaluations it is nested in, and
/// whether the one it is nested in was cut before it opened.
///
/// Dropped without [`Open::close`], when the evaluation unwinds (a host
/// function that fails inside it), it puts the thread back as it found it:
/// the evaluations open and the cut, so that the next outermost evaluation
/// starts with a whole budget and counts its own cuts.
struct Open {
    outer: usize,
    earlier: bool,
}

impl Open {
    /// Open an evaluation: a whole budget for an outermost one, or what the
    /// input event has left when that is less.
    #[inline]
    fn enter() -> Self {
        let outer = EVALUATIONS.with(|e| e.replace(e.get() + 1));
        if outer == 0 {
            budget::refill();
        }
        let earlier = CUT.with(|c| c.replace(false));
        Self { outer, earlier }
    }

    /// Close the evaluation, which ran to its end: the evaluations it was
    /// nested in, and whether the one it was nested in was cut before it.
    /// An outermost one gives the steps it took to the input event's
    /// account.
    #[inline]
    fn close(self) -> (usize, bool) {
        let (outer, earlier) = (self.outer, self.earlier);
        std::mem::forget(self);
        EVALUATIONS.with(|e| e.set(outer));
        if outer == 0 {
            budget::settle();
        }
        (outer, earlier)
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        EVALUATIONS.with(|e| e.set(self.outer));
        CUT.with(|c| c.set(self.outer > 0 && self.earlier));
    }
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

/// What one allocation takes beside the bytes asked for, about: the
/// allocator's header, and its rounding up to a size it serves.
const ALLOC: u64 = 16;

/// The bytes of one slot of a list.
const SLOT: u64 = std::mem::size_of::<Value>() as u64;

/// The bytes of a list beside its slots: the box that holds it, and the
/// allocations of the box and of the slots.
const LIST: u64 = std::mem::size_of::<Vec<Value>>() as u64 + 2 * ALLOC;

/// The bytes of one entry of a map: its value's slot, its key, its hash,
/// and its places in the map's index, of which there are up to 2.3 for
/// each entry.
const ENTRY: u64 = (std::mem::size_of::<Value>()
    + std::mem::size_of::<Arc<str>>()
    + 4 * std::mem::size_of::<usize>()) as u64;

/// The bytes of a map's table beside its entries: the allocations of the
/// entries and of the index, and the index's control bytes beyond its
/// places.
const TABLE: u64 = 2 * ALLOC + 16;

/// The bytes of a map beside its entries: the box that holds it, its
/// allocation, and its table.
const MAP: u64 = std::mem::size_of::<FxIndexMap<Arc<str>, Value>>() as u64 + ALLOC + TABLE;

/// The bytes of a new key of a map or name of an event beside its text:
/// the counts its `Arc` holds, and its allocation.
const KEY: u64 = 2 * std::mem::size_of::<usize>() as u64 + ALLOC;

/// Pay for a new list of `n` slots.
#[inline]
fn pay_list(n: usize) -> Option<()> {
    pay_bytes(LIST.saturating_add((n as u64).saturating_mul(SLOT)))
}

/// Pay for a new map of `n` entries, beside the keys it does not share.
#[inline]
fn pay_map(n: usize) -> Option<()> {
    pay_bytes(MAP.saturating_add((n as u64).saturating_mul(ENTRY)))
}

/// `bytes` as the size of one allocation, or the evaluation cut on bytes
/// when it is past what one allocation can take.
fn allocatable(bytes: u64) -> Option<usize> {
    let size = usize::try_from(bytes)
        .ok()
        .filter(|&size| isize::try_from(size).is_ok());
    if size.is_none() {
        cut(Cut::Bytes);
    }
    size
}

/// Pay for a new string of `len` bytes.
#[inline]
fn pay_string(len: usize) -> Option<()> {
    pay_bytes((len as u64).saturating_add(ALLOC))
}

/// The bytes a string that starts with room for `start` bytes allocates
/// to hold `len`: each allocation as its room doubles (8 bytes at least),
/// as a string grows.
fn grown_bytes(start: usize, len: usize) -> u64 {
    let mut room = start;
    let mut total = (room as u64).saturating_add(ALLOC);
    while room < len {
        room = room.saturating_mul(2).max(8);
        total = total.saturating_add((room as u64).saturating_add(ALLOC));
    }
    total
}

/// Pay for a copy of a map's `entries`: a step for each, and for each 256
/// bytes of the keys it hashes, and the new map's bytes (its keys shared).
fn pay_entries(entries: &FxIndexMap<Arc<str>, Value>) -> Option<()> {
    pay_entries_with_room(entries, 0)
}

/// [`pay_entries`] for a map with room for `room` more entries.
fn pay_entries_with_room(entries: &FxIndexMap<Arc<str>, Value>, room: usize) -> Option<()> {
    pay_steps(entries.len() as u64)?;
    let key_bytes = entries
        .keys()
        .map(|key| key.len())
        .fold(0, usize::saturating_add);
    pay_walk(key_bytes)?;
    pay_map(entries.len().saturating_add(room))
}

/// `value`, copied for an evaluation that keeps it, and paid for: a step
/// for each element of a list or a map and each 256 bytes of a string, and
/// the bytes of each string, list and map, before each is allocated.
/// `None`, and the evaluation cut, when its budget runs out or the value
/// nests deeper than [`MAX_VALUE_DEPTH`].
#[inline]
fn copy(value: &Value) -> Option<Value> {
    copy_within(value, MAX_VALUE_DEPTH)
}

/// [`copy`] of a value that nests at most `levels` lists and maps deep: one
/// that a list or map is about to hold nests one level less than the most.
fn copy_within(value: &Value, levels: usize) -> Option<Value> {
    match value {
        Value::Str(s) => {
            pay_walk(s.len())?;
            pay_string(s.len())?;
            Some(Value::Str(s.clone()))
        }
        Value::Array(items) => {
            if levels == 0 {
                cut(Cut::Nesting);
                return None;
            }
            pay_steps(items.len() as u64)?;
            pay_list(items.len())?;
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
            pay_entries(entries)?;
            let mut copied = IndexMap::with_capacity_and_hasher(entries.len(), FxBuildHasher);
            for (key, item) in entries.iter() {
                copied.insert(Arc::clone(key), copy_within(item, levels - 1)?);
            }
            Some(Value::map(copied))
        }
        scalar => Some(scalar.clone()),
    }
}

/// `bytes`, and the bytes each of `values` takes as a copy of it is paid
/// (see [`copy`]): a string its bytes and their allocation, a list its own
/// allocation and a slot for each element, a map its own allocation and an
/// entry for each key, and what each of them holds; any other value
/// nothing beside its slot. Each value nests at most `levels` lists and
/// maps deep. `pay` takes a step for each element and entry of a list or a
/// map visited, as the nesting check does, or refuses. `Err` as soon as the
/// sum passes `limit` ([`Cut::Input`]), when `pay` refuses
/// ([`Cut::Steps`]), or when a value nests deeper ([`Cut::Nesting`]).
fn held_bytes_of<'v>(
    values: impl Iterator<Item = &'v Value>,
    mut bytes: u64,
    levels: usize,
    limit: u64,
    pay: &mut impl FnMut(u64) -> bool,
) -> Result<u64, Cut> {
    for value in values {
        if bytes > limit {
            return Err(Cut::Input);
        }
        let room = limit - bytes;
        bytes = bytes.saturating_add(match value {
            Value::Str(s) => (s.len() as u64).saturating_add(ALLOC),
            Value::Array(items) => held_bytes_in(items.iter(), LIST, SLOT, levels, room, pay)?,
            Value::Map(entries) => held_bytes_in(entries.values(), MAP, ENTRY, levels, room, pay)?,
            _ => 0,
        });
    }
    if bytes > limit {
        Err(Cut::Input)
    } else {
        Ok(bytes)
    }
}

/// [`held_bytes_of`] for a list or a map that holds `items`: its own
/// allocation, `own` bytes, a slot or an entry of `each` bytes for each
/// item, and the items, nested at most `levels - 1` deep.
fn held_bytes_in<'v>(
    items: impl ExactSizeIterator<Item = &'v Value>,
    own: u64,
    each: u64,
    levels: usize,
    limit: u64,
    pay: &mut impl FnMut(u64) -> bool,
) -> Result<u64, Cut> {
    if levels == 0 {
        return Err(Cut::Nesting);
    }
    let len = items.len() as u64;
    let bytes = own.saturating_add(len.saturating_mul(each));
    if bytes > limit {
        return Err(Cut::Input);
    }
    if !pay(len) {
        return Err(Cut::Steps);
    }
    held_bytes_of(items, bytes, levels - 1, limit, pay)
}

/// The bytes a literal an `.emit()` copies into each event takes, as a
/// copy of it is paid (see [`held_bytes_of`]): a string's bytes and their
/// allocation, nothing for a number or a boolean.
pub(crate) fn literal_bytes(literal: &Value) -> u64 {
    held_bytes_of(
        std::iter::once(literal),
        0,
        usize::MAX,
        u64::MAX,
        &mut |_| true,
    )
    .unwrap_or(u64::MAX)
}

/// Check that `value` nests at most `levels` lists and maps deep, walking
/// it no deeper than that: a step for each element of a list and each
/// entry of a map, paid before they are visited. `None`, and the
/// evaluation cut, when the steps run out or the value nests deeper.
fn nests_within(value: &Value, levels: usize) -> Option<()> {
    let len = match value {
        Value::Array(items) => items.len(),
        Value::Map(entries) => entries.len(),
        _ => return Some(()),
    };
    if levels == 0 {
        cut(Cut::Nesting);
        return None;
    }
    pay_steps(len as u64)?;
    // A scalar nests nothing: only the lists and maps in it are visited.
    let nests = |item: &&Value| matches!(item, Value::Array(_) | Value::Map(_));
    match value {
        Value::Array(items) => items
            .iter()
            .filter(nests)
            .try_for_each(|item| nests_within(item, levels - 1)),
        Value::Map(entries) => entries
            .values()
            .filter(nests)
            .try_for_each(|item| nests_within(item, levels - 1)),
        _ => Some(()),
    }
}

/// Check that `value` may go `wrapping` levels inside a new list or map:
/// that the new one nests at most [`MAX_VALUE_DEPTH`] levels. A scalar
/// answers at once; a list or a map is walked by [`nests_within`], a step
/// for each element and entry. Cut the evaluation otherwise.
#[inline]
fn fits_inside(value: &Value, wrapping: usize) -> Option<()> {
    match value {
        Value::Array(_) | Value::Map(_) => {
            nests_within(value, MAX_VALUE_DEPTH.saturating_sub(wrapping))
        }
        _ => Some(()),
    }
}

/// A name, as an expression reads it: a binding, else the event's time
/// (`timestamp`), else a field of the event. Borrowed where it is held. A
/// step for each 256 bytes of the name it hashes.
#[inline]
fn lookup<'a>(
    name: &str,
    event: &'a Event,
    bindings: &'a FxHashMap<String, Value>,
) -> Option<Cow<'a, Value>> {
    pay_walk(name.len())?;
    match bindings.get(name) {
        Some(value) => Some(Cow::Borrowed(value)),
        None => field(name, event),
    }
}

/// What a name that nothing binds reads of `event`: its time under
/// `timestamp`, its field of that name otherwise.
#[inline]
fn field<'a>(name: &str, event: &'a Event) -> Option<Cow<'a, Value>> {
    match event_time_field(event, name) {
        Some(time) => time.map(Cow::Owned),
        None => event.get(name).map(Cow::Borrowed),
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
/// block evaluates with, beside its own names (`own`). The names it reads
/// are found in one walk of it: a step for each node walked, for each of
/// its own names and for each 256 bytes of the names looked up. A binding
/// it does not name is not read, and not copied.
fn mentioned_bindings(
    expr: &Expr,
    bindings: &FxHashMap<String, Value>,
    own: &[&str],
) -> Option<FxHashMap<String, Value>> {
    let mut names = Vec::new();
    let nodes = expr.read_names(&mut names);
    let name_bytes = names
        .iter()
        .map(|name| name.len())
        .fold(0, usize::saturating_add);
    pay_steps(
        (nodes as u64)
            .saturating_add(own.len() as u64)
            .saturating_add((name_bytes / WALK) as u64),
    )?;
    let mut local = FxHashMap::with_capacity_and_hasher(own.len() + 1, Default::default());
    // Each name once: its own names are not looked up.
    let mut seen: rustc_hash::FxHashSet<&str> = own.iter().copied().collect();
    for name in names {
        if !seen.insert(name) {
            continue;
        }
        if let Some(value) = bindings.get(name) {
            local.insert(name.to_string(), copy(value)?);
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

/// A call of `func`: a step, and one for each parameter and each 256 bytes
/// of their names; a level; then its body. Each argument the evaluation
/// reads is copied, and paid for, as its parameter takes it.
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
    let names = func
        .params
        .iter()
        .map(|(name, _)| name.len())
        .fold(0, usize::saturating_add);
    pay_steps(
        1u64.saturating_add(func.params.len() as u64)
            .saturating_add((names / WALK) as u64),
    )?;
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
    for ((param_name, ty), val) in func.params.iter().zip(args) {
        bindings.insert(param_name.clone(), as_declared(own(val)?, Some(ty))?);
    }

    // Execute function body
    let (result, last_value) = eval_stmts_inner(&func.body, event, ctx, functions, &mut bindings);

    // Return value from explicit return or last expression
    let value = match result {
        StmtResult::Return(v) => v,
        _ => last_value,
    };
    as_declared(value?, func.return_type.as_ref())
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
/// event's time when no `@timestamp` comes before it, and a timer's event
/// carries its deadline in it, so the two agree but where an event carries a
/// second time of its own.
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
    // A step for each element, and the bytes of the numbers taken out.
    pay_steps(arr.len() as u64)?;
    pay_bytes(
        (arr.len() as u64)
            .saturating_mul(std::mem::size_of::<f64>() as u64)
            .saturating_add(ALLOC),
    )?;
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

/// `f` of a number, as a float: `None` for anything but a number, and when
/// the result is not finite (`sqrt(-1.0)`, `log(0)`, `exp(1000)`).
#[inline]
fn number_to_float(value: &Value, f: impl Fn(f64) -> f64) -> Option<Value> {
    match value {
        Value::Int(n) => finite(f(*n as f64)),
        Value::Float(x) => finite(f(*x)),
        _ => None,
    }
}

/// The element `i` names in a list of `len`: from the start for 0 and up,
/// from the end below 0 (`-1` is the last). `None` outside the list, for
/// `i >= len` and `i < -len`. An index, `get` and `set` read it.
#[inline]
fn position(i: i64, len: usize) -> Option<usize> {
    let len = i64::try_from(len).ok()?;
    let at = if i < 0 { i.checked_add(len)? } else { i };
    if (0..len).contains(&at) {
        usize::try_from(at).ok()
    } else {
        None
    }
}

/// The elements a slice `[start:end]` of a list or a string of `len` takes,
/// by the rule of Python slices: a bound below 0 counts from the end, as an
/// index does, and one past either end stops there; a bound not written is
/// the start or the end. A start at or past the end takes none (`start ==
/// end`).
fn slice_bounds(start: Option<i64>, end: Option<i64>, len: usize) -> (usize, usize) {
    let n = i64::try_from(len).unwrap_or(i64::MAX);
    let at = |bound: i64| {
        let from_start = if bound < 0 {
            bound.saturating_add(n)
        } else {
            bound
        };
        usize::try_from(from_start.clamp(0, n)).unwrap_or(len)
    };
    let start = start.map_or(0, at);
    let end = end.map_or(len, at);
    (start, end.max(start))
}

/// The bytes chrono writes a time into, as RFC 3339: one allocation of
/// that size, whatever the time.
const TIME_TEXT: usize = 38;

/// The least room a [`PaidText`] takes when it first grows.
const TEXT_ROOM: usize = 16;

/// A value as text, as `to_string` and `join` write it: a string as it is,
/// not quoted; a duration in the largest unit that divides it (`90s`, not
/// `1m`); a time with its fraction of a second when it has one; a list or a
/// map as `Display` writes it. Paid for before it is built: a string's
/// bytes, the text of a list or a map as it is written, the text of
/// anything else at its length, measured first (a time at the 38 bytes it
/// is written into). `None`, and the evaluation cut, when the budget runs
/// out.
fn text_paid(value: &Value) -> Option<String> {
    match value {
        Value::Str(s) => {
            pay_walk(s.len())?;
            pay_string(s.len())?;
            Some(s.to_string())
        }
        Value::Array(_) | Value::Map(_) => {
            writable(value)?;
            let mut out = PaidText::default();
            std::fmt::Write::write_fmt(&mut out, format_args!("{value}")).ok()?;
            Some(out.0)
        }
        Value::Duration(ns) => written(format_args!(
            "{}",
            varpulis_core::validate::args::DurationText(*ns)
        )),
        Value::Timestamp(ns) => {
            pay_string(TIME_TEXT)?;
            Some(
                chrono::DateTime::<chrono::Utc>::from_timestamp_nanos(*ns)
                    .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
            )
        }
        // A number, a boolean, null: as `Display` writes them.
        other => written(format_args!("{other}")),
    }
}

/// The text `text` writes: measured, paid for, and written into a string
/// of that length.
fn written(text: std::fmt::Arguments<'_>) -> Option<String> {
    let len = written_len(text)?;
    pay_string(len)?;
    let mut out = String::with_capacity(len);
    std::fmt::Write::write_fmt(&mut out, text).ok()?;
    Some(out)
}

/// A string that pays for what it takes before taking it: a step for each
/// 256 bytes written to it, and each allocation it makes as it grows, to
/// twice its room or to what it needs.
#[derive(Default)]
struct PaidText(String);

impl std::fmt::Write for PaidText {
    fn write_str(&mut self, piece: &str) -> std::fmt::Result {
        pay_steps(walked(self.0.len(), piece.len())).ok_or(std::fmt::Error)?;
        grow_paid(&mut self.0, piece.len(), 0).ok_or(std::fmt::Error)?;
        self.0.push_str(piece);
        Ok(())
    }
}

/// Make room in `text` for `more` bytes after it and `keep` after those,
/// paid for before it is taken: each allocation it makes as it grows, to
/// twice its room or to what it needs. `None`, and the evaluation cut,
/// when the bytes run out.
#[inline]
fn grow_paid(text: &mut String, more: usize, keep: usize) -> Option<()> {
    let needed = text.len().saturating_add(more).saturating_add(keep);
    if needed > text.capacity() {
        let room = needed.max(text.capacity().saturating_mul(2)).max(TEXT_ROOM);
        pay_string(room)?;
        text.reserve_exact(room - text.len());
    }
    Some(())
}

/// The steps that writing `more` bytes after `written` takes: one each time
/// the text reaches another 256 bytes.
#[inline]
const fn walked(written: usize, more: usize) -> u64 {
    ((written.saturating_add(more)) / WALK - written / WALK) as u64
}

/// The length of the text `text` writes, measured without building it: a
/// step for each 256 bytes of it. `None`, and the evaluation cut, when the
/// steps run out.
fn written_len(text: std::fmt::Arguments<'_>) -> Option<usize> {
    /// Counts the bytes written to it.
    struct Counted(usize);
    impl std::fmt::Write for Counted {
        fn write_str(&mut self, piece: &str) -> std::fmt::Result {
            pay_steps(walked(self.0, piece.len())).ok_or(std::fmt::Error)?;
            self.0 = self.0.saturating_add(piece.len());
            Ok(())
        }
    }
    let mut counted = Counted(0);
    std::fmt::Write::write_fmt(&mut counted, text).ok()?;
    Some(counted.0)
}

/// Check that `value` may be written as text, paying for walking it: a
/// step for each element of a list and each entry of a map in it. Written
/// by a walk that recurses once per level, it nests at most two levels past
/// [`MAX_VALUE_DEPTH`]: the evaluation is cut otherwise.
fn writable(value: &Value) -> Option<()> {
    nests_within(value, MAX_VALUE_DEPTH + 2)
}

/// An event's fields as `{:?}` writes a map of them, in their output form:
/// the reserved time field left out when it does not say `true`, as
/// [`varpulis_core::event_time::as_output`] leaves it out, and the times of
/// a join's sources, which are no field. Nothing is copied.
struct OutputFields<'e>(&'e Event);

impl std::fmt::Debug for OutputFields<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use varpulis_core::event_time::{is_reserved, TIME_UNREADABLE_FIELD};
        f.debug_map()
            .entries(self.0.data.iter().filter(|(key, value)| {
                !is_reserved(key)
                    || (&***key == TIME_UNREADABLE_FIELD && matches!(value, Value::Bool(true)))
            }))
            .finish()
    }
}

/// A text on one line: a control character in it, a line break included, and
/// a line or paragraph separator are written as their escapes, `\n` or
/// `\u{1b}`. So what a program prints or logs of an event is one line,
/// whatever text the event holds.
pub(crate) struct OneLine<T>(pub(crate) T);

impl<T: std::fmt::Display> std::fmt::Display for OneLine<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use std::fmt::Write as _;
        /// Passes on what is written to it, those characters escaped.
        struct Escaped<'f, 'b>(&'f mut std::fmt::Formatter<'b>);
        impl std::fmt::Write for Escaped<'_, '_> {
            fn write_str(&mut self, mut piece: &str) -> std::fmt::Result {
                let escaped = |c: char| c.is_control() || matches!(c, '\u{2028}' | '\u{2029}');
                while let Some((at, c)) = piece.char_indices().find(|&(_, c)| escaped(c)) {
                    write!(self.0, "{}{}", &piece[..at], c.escape_default())?;
                    piece = &piece[at + c.len_utf8()..];
                }
                self.0.write_str(piece)
            }
        }
        write!(Escaped(f), "{}", self.0)
    }
}

/// A piece of an alert's template: its own text, or a field `{field}` names.
enum Piece<'t, 'e> {
    Text(&'t str),
    Field(&'e Value),
}

/// Run `each` on the pieces of `template`, in order: each `{field}` the
/// event carries is the field, everything else the template's text. The
/// template is read once: a `}` found is not looked for again. With
/// `paid`, a step for each `{` and each 256 bytes of the names looked up.
fn template_pieces<'t, 'e>(
    template: &'t str,
    event: &'e Event,
    paid: bool,
    mut each: impl FnMut(Piece<'t, 'e>) -> Option<()>,
) -> Option<()> {
    let mut at = 0;
    // The first `}` after the latest `{`, once looked for.
    let mut close: Option<usize> = None;
    while let Some(open) = template[at..].find('{').map(|found| at + found) {
        each(Piece::Text(&template[at..open]))?;
        close = match close {
            Some(close) if close > open => Some(close),
            _ => template[open + 1..].find('}').map(|found| open + 1 + found),
        };
        let Some(end) = close else {
            // No `}` after it: no field is named.
            at = open;
            break;
        };
        let name = &template[open + 1..end];
        if paid {
            pay_steps(1u64.saturating_add((name.len() / WALK) as u64))?;
        }
        match event.data.get(name) {
            Some(value) => {
                each(Piece::Field(value))?;
                at = end + 1;
            }
            None => {
                each(Piece::Text("{"))?;
                at = open + 1;
            }
        }
    }
    each(Piece::Text(&template[at..]))
}

/// Evaluate the fields of the event an `.emit()` or a `.select()` builds
/// from `event` into `into`, in one evaluation: the fields share its
/// budget, and the event is paid for as an `emit` statement pays for its
/// own, its bytes and its values' held against the input event's. A field
/// with no value is left out, and counts in [`values_left_out`]. `None`
/// when the evaluation was cut: the event is not to be emitted, the bytes
/// it took from the input event's are given back, and the cut counts once
/// in [`calls_cut`].
pub(crate) fn eval_fields(
    fields: &[(Arc<str>, Expr)],
    event: &Event,
    functions: &FxHashMap<String, UserFunction>,
    bindings: &FxHashMap<String, Value>,
    into: &mut Event,
) -> Option<()> {
    let held = budget::input_bytes();
    let evaluated = evaluation(None, || {
        pay_event(&into.event_type, fields.iter().map(|(name, _)| &**name))?;
        let mut left_out = 0;
        let mut takes = false;
        for (name, expr) in fields {
            match eval_inner(expr, event, SequenceContext::empty(), functions, bindings) {
                Some(value) => {
                    takes |= takes_bytes(&value);
                    into.data.insert(Arc::clone(name), value);
                }
                None if is_cut() => return None,
                None => left_out += 1,
            }
        }
        if takes {
            hold_values(into.data.values())?;
        }
        count_left_out(left_out);
        Some(())
    });
    if evaluated.is_none() {
        give_back_since(held);
    }
    evaluated
}

/// What a value, or a text, cut short is written as: what a value it does
/// not have is written as.
pub(crate) const CUT_TEXT: &str = "null";

/// The line `.print()` writes for `event`, in one evaluation: the text of
/// each of `exprs` as `Display` writes it, but for [`OneLine`], `null` for
/// one with no value, a space between two; or, when it names none, the
/// stream's name, the event's type and its fields as `{:?}` writes them.
/// User functions are not called there.
///
/// The line is one text, paid for as it grows, as `to_string` pays for its
/// own: each value's text is measured, then written into it. It keeps room,
/// paid with it, for `null` in place of each value still to write. When
/// the evaluation is cut, the value it was on reads `null`, and so does
/// each value after it, written in that room, and the cut counts once in
/// [`calls_cut`]. The line takes no more than the evaluation's bytes,
/// unless they cannot hold the line with a `null` for each value: that line
/// is written all the same.
pub(crate) fn print_line(exprs: &[Expr], stream_name: &str, event: &Event) -> String {
    use std::fmt::Write as _;
    thread_local! {
        static EMPTY_FUNCTIONS: FxHashMap<String, UserFunction> = FxHashMap::default();
        static EMPTY_BINDINGS: FxHashMap<String, Value> = FxHashMap::default();
    }
    /// What a `null` after the first takes in the line, with its space.
    const NULL: usize = CUT_TEXT.len() + 1;
    /// With no value named, the line starts with the stream's name and the
    /// event's type: its one value is the event's fields.
    fn write_head(line: &mut String, stream_name: &str, event: &Event) {
        line.push('[');
        line.push_str(stream_name);
        line.push_str("] ");
        line.push_str(&event.event_type);
        line.push_str(": ");
    }
    let head = if exprs.is_empty() {
        stream_name.len() + event.event_type.len() + "[] : ".len()
    } else {
        0
    };
    let values = exprs.len().max(1);
    let mut line = String::new();
    // The values written whole, and where the line ends after them.
    let (mut whole, mut end) = (0, 0);
    evaluation(None, || {
        // Room for the line with a `null` for each value.
        let least = head + values * NULL - 1;
        pay_string(least)?;
        line.reserve_exact(least);
        if exprs.is_empty() {
            pay_walk(head)?;
            write_head(&mut line, stream_name, event);
            end = line.len();
            event.data.values().try_for_each(writable)?;
            let fields = OutputFields(event);
            let len = written_len(format_args!("{fields:?}"))?;
            grow_paid(&mut line, len, 0)?;
            write!(line, "{fields:?}").ok()?;
            (whole, end) = (1, line.len());
            return Some(());
        }
        for (i, expr) in exprs.iter().enumerate() {
            let value = EMPTY_FUNCTIONS.with(|functions| {
                EMPTY_BINDINGS.with(|bindings| {
                    eval_inner(expr, event, SequenceContext::empty(), functions, bindings)
                })
            });
            if is_cut() {
                return None;
            }
            let value = value.unwrap_or(Value::Null);
            if matches!(value, Value::Array(_) | Value::Map(_)) {
                writable(&value)?;
            }
            let space = usize::from(i > 0);
            let text = OneLine(&value);
            let len = written_len(format_args!("{text}"))?;
            grow_paid(&mut line, space + len, (values - 1 - i) * NULL)?;
            if i > 0 {
                line.push(' ');
            }
            write!(line, "{text}").ok()?;
            (whole, end) = (i + 1, line.len());
        }
        Some(())
    });
    if whole < values {
        // Cut: the value it was on, and each after it, read `null`.
        line.truncate(end);
        if end == 0 && exprs.is_empty() {
            write_head(&mut line, stream_name, event);
        }
        for i in whole..values {
            if i > 0 {
                line.push(' ');
            }
            line.push_str(CUT_TEXT);
        }
    }
    line
}

/// The text `.log()` writes for `event`: the value of its field `field` as
/// `Display` writes it, but for [`OneLine`], nothing when it has no such
/// field, or its fields in their output form as `{:?}` writes them when no
/// field is named. One evaluation pays for the text, as `to_string` pays for
/// its own. `None` when it was cut, which counts in [`calls_cut`].
pub(crate) fn log_text(event: &Event, field: Option<&str>) -> Option<String> {
    evaluation(None, || match field {
        Some(field) => event.get(field).map_or(Some(String::new()), display_paid),
        None => debug_paid(event.data.values(), OutputFields(event)),
    })
}

/// `value` as `Display` writes it, but for [`OneLine`], paid for as
/// [`text_paid`] pays for a text: a list or a map walked first, a step for
/// each element and entry, then each allocation of its text as it grows;
/// anything else measured, then paid at its length.
fn display_paid(value: &Value) -> Option<String> {
    let text = OneLine(value);
    match value {
        Value::Array(_) | Value::Map(_) => {
            writable(value)?;
            let mut out = PaidText::default();
            std::fmt::Write::write_fmt(&mut out, format_args!("{text}")).ok()?;
            Some(out.0)
        }
        _ => written(format_args!("{text}")),
    }
}

/// `fields` as `{:?}` writes them, `values` being their values: each value
/// walked first, a step for each element and entry, then the text
/// measured, a step for each 256 bytes, and paid at its length.
fn debug_paid<'v>(
    mut values: impl Iterator<Item = &'v Value>,
    fields: impl std::fmt::Debug,
) -> Option<String> {
    use std::fmt::Write as _;
    values.try_for_each(writable)?;
    let len = written_len(format_args!("{fields:?}"))?;
    pay_steps(walked(0, len))?;
    pay_string(len)?;
    let mut text = String::with_capacity(len);
    write!(text, "{fields:?}").ok()?;
    Some(text)
}

/// An alert's message, built as an evaluation is, under its budget:
/// `template` with each `{field}` in it replaced by the text of the event's
/// field of that name, in one pass, or the event's fields when there is no
/// template. A name the event does not carry is left as written, and the
/// text put in is not read again.
///
/// The message is paid for before it is built: the template, and the text
/// of a field for each `{field}` that names it. A step for each 256 bytes
/// of the template and of the text put in, and for each `{`. `None` when it
/// was cut, which counts in [`calls_cut`].
pub(crate) fn alert_message(template: Option<&str>, event: &Event) -> Option<String> {
    use std::fmt::Write as _;
    evaluation(None, || {
        let Some(template) = template else {
            event.data.values().try_for_each(writable)?;
            let fields = OutputFields(event);
            let len = written_len(format_args!("{fields:?}"))?;
            pay_steps(walked(0, len))?;
            pay_string(len)?;
            let mut message = String::with_capacity(len);
            write!(message, "{fields:?}").ok()?;
            return Some(message);
        };
        pay_walk(template.len())?;
        let mut len = template.len();
        template_pieces(template, event, true, |piece| {
            if let Piece::Field(value) = piece {
                let text = match value {
                    // Written quoted.
                    Value::Str(s) => s.len().saturating_add(2),
                    other => {
                        writable(other)?;
                        written_len(format_args!("{other}"))?
                    }
                };
                pay_steps(walked(0, text))?;
                len = len.saturating_add(text);
            }
            Some(())
        })?;
        pay_string(len)?;
        let mut message = String::with_capacity(len);
        template_pieces(template, event, false, |piece| {
            match piece {
                Piece::Text(text) => message.push_str(text),
                Piece::Field(value) => write!(message, "{value}").ok()?,
            }
            Some(())
        })?;
        Some(message)
    })
}

/// The topic a `.to()` computes for `event`: the text of a field
/// ([`Value::key_text`]), or its parts joined, each of them a string. `None`
/// when a part has no such text, which `without_topic` counts, and when the
/// evaluation was cut, which counts in [`calls_cut`].
///
/// A step for each part, and for each 256 bytes of the text. The text is
/// held until the input event is done, so its bytes come off that event's
/// too.
pub(crate) fn topic(
    parts: &[TopicPart],
    event: &Event,
    without_topic: &mut u64,
) -> Option<Box<str>> {
    evaluation(None, || {
        let topic = topic_text(parts, event);
        if topic.is_none() && !is_cut() {
            *without_topic += 1;
        }
        topic
    })
}

fn topic_text(parts: &[TopicPart], event: &Event) -> Option<Box<str>> {
    pay_steps(parts.len() as u64)?;
    if let [TopicPart::Name(name)] = parts {
        pay_walk(name.len())?;
        let value = field(name, event)?;
        let text = value.key_text()?;
        hold_text(text.len())?;
        return Some(text.into());
    }
    let mut texts: Vec<&str> = Vec::with_capacity(parts.len());
    for part in parts {
        texts.push(match part {
            TopicPart::Text(text) => text,
            TopicPart::Name(name) => {
                pay_walk(name.len())?;
                match field(name, event)? {
                    Cow::Borrowed(Value::Str(text)) => text,
                    _ => return None,
                }
            }
        });
    }
    hold_text(texts.iter().map(|text| text.len()).sum())?;
    Some(texts.concat().into())
}

/// Pay for a text of `len` bytes that is held until the input event is done.
fn hold_text(len: usize) -> Option<()> {
    pay_walk(len)?;
    if budget::take_kept((len as u64).saturating_add(ALLOC)) {
        Some(())
    } else {
        cut(Cut::Bytes);
        None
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

/// Pay for hashing `value`, as it is walked: a step for each element of a
/// list or map in it, and for each 256 bytes of a string or a key.
fn pay_hashed(value: &Value) -> Option<()> {
    match value {
        Value::Str(s) => pay_walk(s.len()),
        Value::Array(items) => items.iter().try_for_each(|item| {
            pay_steps(1)?;
            pay_hashed(item)
        }),
        Value::Map(entries) => entries.iter().try_for_each(|(key, item)| {
            pay_steps(1)?;
            pay_walk(key.len())?;
            pay_hashed(item)
        }),
        _ => Some(()),
    }
}

/// The bytes [`unique`] takes for each element beside it, at most: a link
/// to the element kept before it with the same hash, whether it is kept,
/// and its share of a table of hashes, which holds up to 2.29 places per
/// element (a hash, an index and a control byte each).
const UNIQUE_PER_ITEM: u64 =
    (std::mem::size_of::<usize>() + 1 + 5 * (std::mem::size_of::<(u64, usize)>() + 1) / 2) as u64;

/// The first of each group of elements `==` holds between, in their order:
/// an element is kept when no element kept before it is equal to it. A
/// step per element, with what hashing it takes, and a step per element
/// kept before it with the same hash that it is compared with. Its tables
/// are paid for before they are allocated.
fn unique(mut items: Vec<Value>) -> Option<Vec<Value>> {
    /// No element kept before with the same hash.
    const NONE: usize = usize::MAX;
    let n = items.len();
    pay_bytes(
        (n as u64)
            .saturating_mul(UNIQUE_PER_ITEM)
            .saturating_add(TABLE + 2 * ALLOC),
    )?;
    // For each hash, the latest element kept with it; for each element
    // kept, the one kept before it with the same hash.
    let mut latest: FxHashMap<u64, usize> =
        FxHashMap::with_capacity_and_hasher(n, Default::default());
    let mut before = vec![NONE; n];
    let mut keep = vec![false; n];
    for (i, item) in items.iter().enumerate() {
        pay_steps(1)?;
        pay_hashed(item)?;
        let hash = eq_hash(item);
        let mut at = latest.get(&hash).copied().unwrap_or(NONE);
        let mut seen = false;
        while at != NONE {
            pay_steps(1)?;
            if equal(&items[at], item)? {
                seen = true;
                break;
            }
            at = before[at];
        }
        if !seen {
            before[i] = latest.insert(hash, i).unwrap_or(NONE);
            keep[i] = true;
        }
    }
    let mut kept = keep.into_iter();
    items.retain(|_| kept.next().unwrap_or(false));
    Some(items)
}

/// The scratch a closure's aggregate takes for each event, at most: a
/// reference to it (8 bytes), and its number in a list that doubles as it
/// grows (16), or its hash in a table of up to 2.3 places of 9 bytes each,
/// which holds the old table while it grows (31).
const AGGREGATE_SCRATCH: u64 = 48;

/// Whether a match computed `sum`, `avg`, `min` and `max` of
/// `alias.field`: it carries one of them. It computes the four together,
/// when a number of the field is among the events the alias took, and
/// carries those that are finite.
fn carries_number_aggregates(event: &Event, alias: &str, field: &str) -> bool {
    ["sum", "avg", "min", "max"].iter().any(|name| {
        event
            .get(format!("_agg_{name}_{alias}_{field}").as_str())
            .is_some()
    })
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
    pay_walk(alias.len().saturating_add(member.len()))?;
    let Some(Value::Array(taken)) = event.get(format!("_events_{alias}").as_str()) else {
        return None;
    };
    // A step for each event, and for each 256 bytes of the field's name
    // the aggregate looks up in each; a step for each node of the other
    // arguments, which the aggregate is built from.
    let mut names = Vec::new();
    let nodes = rest
        .iter()
        .map(|arg| match arg {
            Arg::Positional(e) | Arg::Named(_, e) => e.read_names(&mut names),
        })
        .fold(0, usize::saturating_add);
    pay_steps(
        (taken.len() as u64)
            .saturating_mul(1u64.saturating_add((member.len() / WALK) as u64))
            .saturating_add(nodes as u64),
    )?;
    // A percentile sorts the numbers: a step for each on each of the
    // log2(n) levels a sort goes through.
    let n = taken.len() as u64;
    if matches!(func_name, "median" | "p50" | "p95" | "p99" | "percentile") {
        pay_steps(n.saturating_mul(u64::from(n.max(1).ilog2())))?;
    }
    // The aggregate's scratch, at most: a list of the events, and their
    // numbers or a table of their hashes.
    pay_bytes(
        n.saturating_mul(AGGREGATE_SCRATCH)
            .saturating_add(3 * ALLOC),
    )?;
    let call = Expr::Call {
        func: Box::new(Expr::Ident(func_name.to_string())),
        args: std::iter::once(Arg::Positional(Expr::Ident(member.clone())))
            .chain(rest.iter().cloned())
            .collect(),
    };
    let (aggregate, field) = super::compiler::compile_agg_expr(&call)?;
    // The events, as a window holds them: copied, and paid for.
    pay_bytes(
        (taken.len() as u64)
            .saturating_mul(std::mem::size_of::<Event>() as u64)
            .saturating_add(ALLOC),
    )?;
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
    // No value ([`crate::aggregation::NO_VALUE`]) and a result past the
    // floats are not finite: the call has none, as a window leaves them out.
    match aggregate.apply(&events, field.as_deref()) {
        Value::Float(f) if !f.is_finite() => None,
        value => Some(value),
    }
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
        "sqrt" => a.and_then(|v| number_to_float(v, f64::sqrt)),
        // To a whole number, an integer: none for a NaN, an infinity or a
        // float past the integers.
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
            let decimals = b?.as_exact_int().filter(|n| (0..=15).contains(n))? as i32;
            let x = match a? {
                Value::Int(n) => *n as f64,
                Value::Float(f) => *f,
                _ => return None,
            };
            let scale = 10f64.powi(decimals);
            finite((x * scale).round() / scale)
        }
        "round" => a.and_then(|v| match v {
            Value::Float(f) => varpulis_core::arith::whole(f.round()).map(Value::Int),
            Value::Int(n) => Some(Value::Int(*n)),
            _ => None,
        }),
        "pow" if args.len() == 2 => {
            varpulis_core::arith::binary(varpulis_core::ast::BinOp::Pow, a?, b?)
        }
        "log" => a.and_then(|v| number_to_float(v, f64::ln)),
        "log10" => a.and_then(|v| number_to_float(v, f64::log10)),
        "exp" => a.and_then(|v| number_to_float(v, f64::exp)),
        "sin" => a.and_then(|v| number_to_float(v, f64::sin)),
        "cos" => a.and_then(|v| number_to_float(v, f64::cos)),
        "tan" => a.and_then(|v| number_to_float(v, f64::tan)),
        // Of two numbers. A NaN has no order, so neither has a least or a
        // greatest with it: `f64::min` answered the other number.
        "min" if args.len() == 2 => match (a?, b?) {
            (Value::Int(x), Value::Int(y)) => Some(Value::Int(*x.min(y))),
            (x, y) => {
                let (x, y) = (finite_order(x)?, finite_order(y)?);
                finite(x.min(y))
            }
        },
        "max" if args.len() == 2 => match (a?, b?) {
            (Value::Int(x), Value::Int(y)) => Some(Value::Int(*x.max(y))),
            (x, y) => {
                let (x, y) = (finite_order(x)?, finite_order(y)?);
                finite(x.max(y))
            }
        },

        // Of an array of numbers: its least and greatest, as a float; no
        // value for an empty list or one that holds anything else.
        "min" if args.len() == 1 => {
            let min = some_array_numbers(a?)?
                .into_iter()
                .fold(f64::INFINITY, f64::min);
            finite(min)
        }
        "max" if args.len() == 1 => {
            let max = some_array_numbers(a?)?
                .into_iter()
                .fold(f64::NEG_INFINITY, f64::max);
            finite(max)
        }
        // The population variance of an array of numbers: none when a sum
        // it takes is past the floats.
        "variance" => {
            let nums = some_array_numbers(a?)?;
            let n = nums.len() as f64;
            let mean = nums.iter().sum::<f64>() / n;
            finite(nums.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / n)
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
                // A slot for each pair, and each pair a list of two.
                pay_bytes(LIST.saturating_add((pairs as u64).saturating_mul(LIST + 3 * SLOT)))?;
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
        // A list read is copied with room for the new element; one the
        // evaluation built that has no room left grows to twice its length,
        // and pays for the new allocation.
        "push" if args.len() == 2 => {
            let mut args = args.into_iter();
            let (list, item) = (args.next()?, args.next()?);
            if !matches!(&*list, Value::Array(_)) {
                return None;
            }
            let item = held(item)?;
            let mut items = match list {
                Cow::Borrowed(Value::Array(items)) => copy_items_with_room(items, 1)?,
                Cow::Owned(Value::Array(items)) => *items,
                _ => return None,
            };
            if items.len() == items.capacity() {
                let room = items.len().saturating_mul(2).max(4);
                pay_list(room)?;
                items.reserve_exact(room - items.len());
            }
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
                pay_string(s.len())?;
                let mut reversed = String::with_capacity(s.len());
                reversed.extend(s.chars().rev());
                return Some(Value::Str(reversed.into()));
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
            // A step for each element, paid before the elements are checked.
            let n = items.len() as u64;
            pay_steps(n)?;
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
            let levels = 1u64.saturating_add(u64::from(n.max(1).ilog2()));
            let compared = items
                .iter()
                .map(|x| match x {
                    Value::Str(s) => (s.len() / WALK) as u64,
                    _ => 0,
                })
                .fold(n, u64::saturating_add);
            pay_steps(compared.saturating_mul(levels))?;
            // The scratch a stable sort takes: up to a slot per element.
            pay_bytes(n.saturating_mul(SLOT).saturating_add(ALLOC))?;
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
                pay_walk(s.len().saturating_add(sub.len()))?;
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
                pay_steps(m.len() as u64)?;
                let key_bytes = m.keys().map(|k| k.len()).fold(0, usize::saturating_add);
                pay_walk(key_bytes)?;
                pay_list(m.len())?;
                pay_bytes(
                    (key_bytes as u64).saturating_add((m.len() as u64).saturating_mul(ALLOC)),
                )?;
                Some(Value::array(
                    m.keys().map(|k| Value::Str((&**k).into())).collect(),
                ))
            }
            _ => None,
        },
        "values" => match args.into_iter().next()? {
            Cow::Owned(Value::Map(m)) => {
                pay_steps(m.len() as u64)?;
                pay_list(m.len())?;
                Some(Value::array(m.into_values().collect()))
            }
            Cow::Borrowed(Value::Map(m)) => {
                pay_steps(m.len() as u64)?;
                pay_list(m.len())?;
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
            match (&*container, &*key) {
                // As an index: below 0 from the end, none outside the list.
                (Value::Array(_), key) => {
                    let idx = key.as_exact_int()?;
                    take_item(container, |items| position(idx, items.len()))
                }
                (Value::Map(_), Value::Str(key)) => {
                    pay_walk(key.len())?;
                    take_entry(container, key)
                }
                _ => None,
            }
        }
        "set" if args.len() == 3 => {
            let mut args = args.into_iter();
            let (container, key, val) = (args.next()?, args.next()?, args.next()?);
            match (&*container, &*key) {
                // As an index: below 0 from the end. A position outside the
                // list has no value.
                (Value::Array(items), key) => {
                    let at = position(key.as_exact_int()?, items.len())?;
                    let mut items = own_items(container)?;
                    items[at] = held(val)?;
                    Some(Value::array(items))
                }
                // A key the map holds takes the new value in place; a new
                // one needs room for its entry, and its own text.
                (Value::Map(entries), Value::Str(key)) => {
                    pay_walk(key.len())?;
                    let held_key = entries.contains_key(&**key);
                    let val = held(val)?;
                    if held_key {
                        let mut entries = own_entries(container)?;
                        if let Some(slot) = entries.get_mut(&**key) {
                            *slot = val;
                        }
                        return Some(Value::map(entries));
                    }
                    let mut entries = own_entries_with_room(container, 1)?;
                    pay_bytes(KEY.saturating_add(key.len() as u64))?;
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
        // The sum of an array of numbers; 0 for an empty list. A sum past
        // the floats has no value, nor has an average that takes one.
        "sum" => {
            // `fold` from 0.0: `Iterator::sum` of no float is -0.0.
            let nums = array_numbers(a?)?;
            finite(nums.iter().fold(0.0, |total, n| total + n))
        }
        "avg" => {
            let nums = some_array_numbers(a?)?;
            finite(nums.iter().sum::<f64>() / nums.len() as f64)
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
        // Text that reads as a float past the floats or not a number
        // (`"inf"`, `"NaN"`, `"1e400"`) has none.
        "to_float" => a.and_then(|v| match v {
            Value::Int(n) => finite(*n as f64),
            Value::Float(f) => finite(*f),
            Value::Str(s) => {
                pay_walk(s.len())?;
                finite(s.parse::<f64>().ok()?)
            }
            _ => None,
        }),
        "trim" => match a? {
            Value::Str(s) => {
                pay_walk(s.len())?;
                let trimmed = s.trim();
                pay_string(trimmed.len())?;
                Some(Value::Str(trimmed.into()))
            }
            _ => None,
        },
        // The other case of an ASCII string is its length. Another is
        // measured first, character by character, then built by a string
        // that starts at the length of `s` and doubles as it grows: each of
        // its allocations is paid for.
        "lower" | "lowercase" | "upper" | "uppercase" => match a? {
            Value::Str(s) => {
                let lower = func_name.starts_with("lower");
                pay_walk(s.len())?;
                if s.is_ascii() {
                    pay_string(s.len())?;
                } else {
                    pay_walk(s.len())?;
                    let len = if lower {
                        s.chars()
                            .map(|c| {
                                c.to_lowercase()
                                    .map(char::len_utf8)
                                    .fold(0, usize::saturating_add)
                            })
                            .fold(0, usize::saturating_add)
                    } else {
                        s.chars()
                            .map(|c| {
                                c.to_uppercase()
                                    .map(char::len_utf8)
                                    .fold(0, usize::saturating_add)
                            })
                            .fold(0, usize::saturating_add)
                    };
                    pay_bytes(grown_bytes(s.len(), len))?;
                }
                Some(Value::Str(
                    if lower {
                        s.to_lowercase()
                    } else {
                        s.to_uppercase()
                    }
                    .into(),
                ))
            }
            _ => None,
        },
        // Each search walks the separator, then the string: both are paid
        // for each of the two searches, and a step for each part.
        "split" if args.len() == 2 => match (a?, b?) {
            (Value::Str(s), Value::Str(sep)) => {
                // A separator longer than the string is not in it.
                if sep.len() > s.len() {
                    pay_walk(s.len())?;
                    pay_list(1)?;
                    pay_string(s.len())?;
                    return Some(Value::array(vec![Value::Str(s.clone())]));
                }
                let walk = s.len().saturating_add(sep.len());
                pay_walk(walk)?;
                let parts = s.split(&**sep).count();
                pay_steps(parts as u64)?;
                pay_list(parts)?;
                pay_bytes((s.len() as u64).saturating_add((parts as u64).saturating_mul(ALLOC)))?;
                pay_walk(walk)?;
                let mut out = Vec::with_capacity(parts);
                out.extend(s.split(&**sep).map(|p| Value::Str(p.into())));
                Some(Value::array(out))
            }
            _ => None,
        },
        "join" if args.len() == 2 => match (a?, b?) {
            (Value::Array(items), Value::Str(sep)) => {
                pay_steps(items.len() as u64)?;
                let mut joined = PaidText::default();
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        std::fmt::Write::write_str(&mut joined, sep).ok()?;
                    }
                    match item {
                        Value::Str(s) => std::fmt::Write::write_str(&mut joined, s).ok()?,
                        other => {
                            std::fmt::Write::write_str(&mut joined, &text_paid(other)?).ok()?;
                        }
                    }
                }
                Some(Value::Str(joined.0.into()))
            }
            _ => None,
        },
        // As `split`: each of the two searches pays for the pattern and the
        // string it walks, and a step for each match.
        "replace" if args.len() == 3 => match (a?, b?, c?) {
            (Value::Str(s), Value::Str(from), Value::Str(to)) => {
                // A pattern longer than the string is not in it.
                if from.len() > s.len() {
                    pay_walk(s.len())?;
                    pay_string(s.len())?;
                    return Some(Value::Str(s.clone()));
                }
                let walk = s.len().saturating_add(from.len());
                pay_walk(walk)?;
                let found = s.matches(&**from).count() as u64;
                pay_steps(found)?;
                let len = (s.len() as u64)
                    .saturating_sub(found.saturating_mul(from.len() as u64))
                    .saturating_add(found.saturating_mul(to.len() as u64));
                pay_bytes(len.saturating_add(ALLOC))?;
                let len = allocatable(len)?;
                // Built in place, at its length: a step for each 256 bytes
                // put in.
                pay_walk(len)?;
                pay_walk(walk)?;
                let mut replaced = String::with_capacity(len);
                let mut last = 0;
                for (at, piece) in s.match_indices(&**from) {
                    replaced.push_str(&s[last..at]);
                    replaced.push_str(to);
                    last = at + piece.len();
                }
                replaced.push_str(&s[last..]);
                Some(Value::Str(replaced.into()))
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
                pay_walk(s.len().saturating_add(pattern.len()))?;
                regex_is_match(pattern, s).map(Value::Bool)
            }
            _ => None,
        },
        "substring" if args.len() >= 2 => match a? {
            Value::Str(s) => {
                let start = b?.as_exact_int()? as usize;
                pay_walk(s.len())?;
                let chars = s.chars().count();
                // In characters, as `start`: the default end was the byte
                // length, past the last character of a non-ASCII string.
                let end = if args.len() >= 3 {
                    c?.as_exact_int()? as usize
                } else {
                    chars
                };
                if start > end || end > chars {
                    return None;
                }
                let piece = char_slice(s, start, end);
                pay_string(piece.len())?;
                Some(Value::Str(piece.into()))
            }
            _ => None,
        },

        // Type checking
        "type_of" => {
            let name = match a? {
                Value::Int(_) => "int",
                Value::Float(_) => "float",
                Value::Str(_) => "string",
                Value::Bool(_) => "bool",
                Value::Array(_) => "array",
                Value::Map(_) => "map",
                Value::Null => "null",
                Value::Duration(_) => "duration",
                Value::Timestamp(_) => "timestamp",
            };
            pay_string(name.len())?;
            Some(Value::Str(name.into()))
        }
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
                if lo <= hi {
                    finite(x.clamp(lo, hi))
                } else {
                    None
                }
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

/// A value a list or map being built is to hold, nested one level less
/// than the most: copied and paid for when it is read; taken as it is when
/// the evaluation built it, once [`fits_inside`] has checked its depth, a
/// step for each element and entry of the lists and maps in it.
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
    copy_items_with_room(items, 0)
}

/// [`copy_items`] in a list with room for `room` more elements, paid for.
fn copy_items_with_room(items: &[Value], room: usize) -> Option<Vec<Value>> {
    pay_steps(items.len() as u64)?;
    pay_list(items.len().saturating_add(room))?;
    let mut copied = Vec::with_capacity(items.len().saturating_add(room));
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
    own_entries_with_room(map, 0)
}

/// [`own_entries`] in a map with room for `room` more entries, paid for: a
/// map the evaluation built that has less room is moved into a new one,
/// each key hashed again, a step for each entry and for each 256 bytes of
/// the keys.
fn own_entries_with_room(map: Cow<'_, Value>, room: usize) -> Option<FxIndexMap<Arc<str>, Value>> {
    match map {
        Cow::Owned(Value::Map(entries)) => {
            let entries = *entries;
            if entries.len().saturating_add(room) <= entries.capacity() {
                return Some(entries);
            }
            pay_entries_with_room(&entries, room)?;
            let mut grown = IndexMap::with_capacity_and_hasher(
                entries.len().saturating_add(room),
                FxBuildHasher,
            );
            grown.extend(entries);
            Some(grown)
        }
        Cow::Borrowed(Value::Map(entries)) => {
            pay_entries_with_room(entries, room)?;
            let mut copied = IndexMap::with_capacity_and_hasher(
                entries.len().saturating_add(room),
                FxBuildHasher,
            );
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
    pay_steps(items.len() as u64)?;
    let len = items
        .iter()
        .map(|item| match item {
            Value::Array(inner) => inner.len(),
            _ => 1,
        })
        .fold(0, usize::saturating_add);
    pay_steps(len as u64)?;
    pay_list(len)?;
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
        let mut own: Vec<&str> = self.params.iter().map(String::as_str).collect();
        own.push(self.param());
        mentioned_bindings(self.body, bindings, &own)
    }

    /// Run `each` on every element of `list`: moved out of a list the
    /// evaluation built, copied from one it reads. A step per element, and
    /// one more for each 256 bytes of the parameters' names it binds.
    fn each(&self, list: Cow<'_, Value>, mut each: impl FnMut(Value) -> Option<()>) -> Option<()> {
        let names = self
            .params
            .iter()
            .map(String::len)
            .fold(0, usize::saturating_add);
        let per_element = 1u64.saturating_add((names / WALK) as u64);
        match list {
            Cow::Owned(Value::Array(items)) => {
                for item in *items {
                    pay_steps(per_element)?;
                    each(item)?;
                }
            }
            Cow::Borrowed(Value::Array(items)) => {
                for item in items.iter() {
                    pay_steps(per_element)?;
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
        pay_list(len)?;
        let mut kept = Vec::with_capacity(len);
        // An element the condition cannot judge leaves the whole list
        // without a value: the list is computed from all of its input, or
        // has none.
        self.each(list, |item| {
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
        pay_list(len)?;
        let mut mapped = Vec::with_capacity(len);
        // An element whose result has no value, or that is no pair for
        // `(a, b) => ...`, leaves the whole list without a value: a list
        // with that element left out would be computed from part of the
        // input.
        self.each(list, |item| {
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
            pay_walk(func_name.len())?;
            if let Some(udf) = udf_registry.get_scalar(func_name) {
                pay_steps(1u64.saturating_add(args.len() as u64))?;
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
        condition_verdict(expr, event, ctx, functions, bindings)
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

    // `and`, `or` and `xor` are a step each, as in `eval_inner`.
    if matches!(
        expr,
        Expr::Binary {
            op: BinOp::And | BinOp::Or | BinOp::Xor,
            ..
        }
    ) && pay_steps(1).is_none()
    {
        return (false, false);
    }
    match expr {
        Expr::Binary {
            op: BinOp::And,
            left,
            right,
        } => {
            let (l, l_no_value) = condition_verdict(left, event, ctx, functions, bindings);
            if !l {
                return (false, l_no_value);
            }
            condition_verdict(right, event, ctx, functions, bindings)
        }
        Expr::Binary {
            op: BinOp::Or,
            left,
            right,
        } => {
            let (l, l_no_value) = condition_verdict(left, event, ctx, functions, bindings);
            if l {
                return (true, false);
            }
            let (r, r_no_value) = condition_verdict(right, event, ctx, functions, bindings);
            (r, !r && (l_no_value || r_no_value))
        }
        Expr::Binary {
            op: BinOp::Xor,
            left,
            right,
        } => {
            let (l, l_no_value) = condition_verdict(left, event, ctx, functions, bindings);
            let (r, r_no_value) = condition_verdict(right, event, ctx, functions, bindings);
            let v = l ^ r;
            (v, !v && (l_no_value || r_no_value))
        }
        _ => leaf_verdict(expr, event, ctx, functions, bindings),
    }
}

/// A condition read as a `.where()` reads it: whether it holds, and whether
/// it does not for want of a value. An `and`, an `or` or an `xor` is read by
/// [`filter_verdict_inner`]; any other condition is read here, in place, with
/// no call beside its evaluation's. [`filter_verdict`], an `if`, a `while`
/// and each operand of an `and`, an `or` or an `xor` read their condition
/// through it.
#[allow(clippy::inline_always)] // a condition costs no call of its own
#[inline(always)]
fn condition_verdict(
    expr: &varpulis_core::ast::Expr,
    event: &Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
    bindings: &FxHashMap<String, Value>,
) -> (bool, bool) {
    use varpulis_core::ast::{BinOp, Expr};

    if matches!(
        expr,
        Expr::Binary {
            op: BinOp::And | BinOp::Or | BinOp::Xor,
            ..
        }
    ) {
        filter_verdict_inner(expr, event, ctx, functions, bindings)
    } else {
        leaf_verdict(expr, event, ctx, functions, bindings)
    }
}

/// A condition that is not an `and`, an `or` or an `xor`: whether it is
/// `true`, and whether it has no `true` or `false` value.
#[allow(clippy::inline_always)] // as `condition_verdict`
#[inline(always)]
fn leaf_verdict(
    expr: &varpulis_core::ast::Expr,
    event: &Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
    bindings: &FxHashMap<String, Value>,
) -> (bool, bool) {
    match eval_ref(expr, event, ctx, functions, bindings).and_then(|v| v.as_bool()) {
        Some(v) => (v, false),
        None => (false, true),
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

    // Each node evaluated is a step, and a list, a map or a call one more
    // for each element, entry or argument. A name or a literal is paid with
    // the node that reads it, beside the bytes it copies.
    match expr {
        // Check bindings first, then event, then context
        Expr::Ident(name) => own(lookup(name, event, bindings)?),
        Expr::Null => Some(Value::Null),
        Expr::Int(n) => Some(Value::Int(*n)),
        Expr::Float(f) => Some(Value::Float(*f)),
        Expr::Str(s) => {
            pay_walk(s.len())?;
            pay_string(s.len())?;
            Some(Value::Str(s.as_str().into()))
        }
        Expr::Bool(b) => Some(Value::Bool(*b)),
        Expr::Duration(ns) => Some(Value::Duration(*ns)),

        // Array literal: [1, 2, 3]. An element with no value leaves the
        // list without one: dropping it moved every element after it.
        Expr::Array(items) => {
            pay_steps(1u64.saturating_add(items.len() as u64))?;
            pay_list(items.len())?;
            let mut values = Vec::with_capacity(items.len());
            for item in items {
                values.push(match item {
                    // A name may be borrowed: `held` copies it.
                    Expr::Ident(_) => held(eval_ref(item, event, ctx, functions, bindings)?)?,
                    // Anything else the evaluation builds, and the list
                    // takes it as it is, once its depth is checked.
                    _ => {
                        let value = eval_inner(item, event, ctx, functions, bindings)?;
                        fits_inside(&value, 1)?;
                        value
                    }
                });
            }
            Some(Value::array(values))
        }

        // Map literal: { "key": value, ... }. Each key is copied and hashed.
        Expr::Map(entries) => {
            let keys = entries
                .iter()
                .map(|(key, _)| key.len())
                .fold(0, usize::saturating_add);
            pay_steps(
                1u64.saturating_add(entries.len() as u64)
                    .saturating_add((keys / WALK) as u64),
            )?;
            pay_map(entries.len())?;
            pay_bytes((keys as u64).saturating_add((entries.len() as u64).saturating_mul(KEY)))?;
            let mut map: IndexMap<std::sync::Arc<str>, Value, FxBuildHasher> =
                IndexMap::with_capacity_and_hasher(entries.len(), FxBuildHasher);
            for (key, value_expr) in entries {
                if let Some(value) = eval_ref(value_expr, event, ctx, functions, bindings) {
                    map.insert(key.as_str().into(), held(value)?);
                } else if is_cut() {
                    return None;
                } else {
                    // A key whose value has none is left out, and counted
                    // as an `.emit()` field is.
                    count_left_out(1);
                }
            }
            Some(Value::map(map))
        }

        // Index access: arr[0] or map["key"] or b[i] for Kleene aliases
        Expr::Index {
            expr: container,
            index,
        } => {
            pay_steps(1)?;
            // Special: if container is a bare Ident matching a Kleene alias,
            // resolve it to the captured events array (_events_alias).
            let container_val = match container.as_ref() {
                Expr::Ident(alias) => {
                    pay_walk(alias.len())?;
                    match event.get(format!("_events_{alias}").as_str()) {
                        Some(taken) => Cow::Borrowed(taken),
                        None => eval_ref(container, event, ctx, functions, bindings)?,
                    }
                }
                _ => eval_ref(container, event, ctx, functions, bindings)?,
            };
            let index_val = eval_ref(index, event, ctx, functions, bindings)?;

            match (&*container_val, &*index_val) {
                (Value::Array(arr), index) => {
                    copy(&arr[position(index.as_exact_int()?, arr.len())?])
                }
                (Value::Map(m), Value::Str(key)) => {
                    pay_walk(key.len())?;
                    copy(m.get(&**key)?)
                }
                (Value::Str(s), index) => {
                    let idx = index.as_exact_int()?;
                    pay_walk(s.len())?;
                    let at = match usize::try_from(idx) {
                        Ok(at) => at,
                        Err(_) => position(idx, s.chars().count())?,
                    };
                    let c = s.chars().nth(at)?;
                    pay_string(c.len_utf8())?;
                    Some(Value::Str(c.to_string().into()))
                }
                _ => None,
            }
        }

        // Slice: arr[1:3] or str[0:5], by the rule of Python slices
        // (`slice_bounds`). A bound written has a value that is an integer,
        // or a float `as_int` reads, or the slice has none.
        Expr::Slice {
            expr: container,
            start,
            end,
        } => {
            pay_steps(1)?;
            let container_val = eval_ref(container, event, ctx, functions, bindings)?;
            let bound = |e: &Option<Box<Expr>>| -> Option<Option<i64>> {
                match e {
                    Some(e) => eval_ref(e, event, ctx, functions, bindings)?
                        .as_int()
                        .map(Some),
                    None => Some(None),
                }
            };
            let start_at = bound(start)?;
            let end_at = bound(end)?;

            match &*container_val {
                Value::Array(arr) => {
                    let (from, to) = slice_bounds(start_at, end_at, arr.len());
                    if from < to {
                        Some(Value::array(copy_items(&arr[from..to])?))
                    } else {
                        pay_list(0)?;
                        Some(Value::array(vec![]))
                    }
                }
                Value::Str(s) => {
                    pay_walk(s.len())?;
                    let (from, to) = slice_bounds(start_at, end_at, s.chars().count());
                    let piece = char_slice(s, from, to);
                    pay_string(piece.len())?;
                    Some(Value::Str(piece.into()))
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
            pay_steps(1)?;
            let start_val =
                eval_ref(start, event, ctx, functions, bindings).and_then(|v| v.as_int())?;
            let end_val =
                eval_ref(end, event, ctx, functions, bindings).and_then(|v| v.as_int())?;
            range_list(start_val, end_val, *inclusive)
        }

        // Null coalescing: expr ?? default
        Expr::Coalesce { expr: e, default } => {
            pay_steps(1)?;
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
        } => member_of(object, member, event, ctx, functions, bindings),
        Expr::Call { func, args } => {
            pay_steps(1u64.saturating_add(args.len() as u64))?;
            if let Expr::Ident(func_name) = func.as_ref() {
                pay_walk(func_name.len())?;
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
                    // The names of the fields looked up below.
                    let names = match arg_expr {
                        Expr::Ident(alias) => alias.len(),
                        Expr::Member { expr: obj, member } => match obj.as_ref() {
                            Expr::Ident(alias) => alias.len().saturating_add(member.len()),
                            _ => 0,
                        },
                        _ => 0,
                    };
                    pay_walk(names)?;
                    match func_name.as_str() {
                        "sum" | "avg" | "min" | "max" => {
                            if let Expr::Member {
                                expr: obj,
                                member: field,
                            } = arg_expr
                            {
                                if let Expr::Ident(alias) = obj.as_ref() {
                                    let key = format!("_agg_{}_{alias}_{field}", func_name);
                                    let val = event.get(&key);
                                    // The match computes the four together,
                                    // and carries those that are finite: one
                                    // it does not carry, when it carries
                                    // another, is past the floats. It has no
                                    // value, and no call of that name on
                                    // `alias.field` stands in for it.
                                    let computed = match val {
                                        Some(_) => true,
                                        None => {
                                            pay_walk(names)?;
                                            carries_number_aggregates(event, alias, field)
                                        }
                                    };
                                    if computed {
                                        // The events whose field held no
                                        // number, skipped: counted, as a
                                        // window's aggregate counts them.
                                        let skipped = format!("_agg_skipped_{alias}_{field}");
                                        if let Some(Value::Int(n)) = event.get(&skipped) {
                                            count_left_out(u64::try_from(*n).unwrap_or(0));
                                        }
                                        let val = val?;
                                        if matches!(val, Value::Float(f) if !f.is_finite()) {
                                            return None;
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
                                        // A step for each event, and for
                                        // each 256 bytes of the name looked
                                        // up in it.
                                        pay_steps((events_arr.len() as u64).saturating_mul(
                                            1u64.saturating_add((field.len() / WALK) as u64),
                                        ))?;
                                        pay_list(events_arr.len())?;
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
            pay_steps(1)?;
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
        } => {
            pay_steps(1)?;
            match right.as_ref() {
                Expr::Null => Some(Value::Bool(matches!(
                    eval_ref(left, event, ctx, functions, bindings).as_deref(),
                    None | Some(Value::Null)
                ))),
                _ => None,
            }
        }
        Expr::Binary { op, left, right } => {
            pay_steps(1)?;
            let left_val = eval_ref(left, event, ctx, functions, bindings)?;
            // `port in 1..1024` compares an integer with the two ends: it
            // answers as the list of the range does, and builds none.
            if let (BinOp::In | BinOp::NotIn, Value::Int(n), Expr::Range { .. }) =
                (op, &*left_val, right.as_ref())
            {
                let (start, end, inclusive) = lazy_range(right, event, ctx, functions, bindings)??;
                let found = start <= *n && (*n < end || (inclusive && *n == end));
                return Some(Value::Bool(found == (*op == BinOp::In)));
            }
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
        } => {
            pay_steps(1)?;
            match eval_ref(inner, event, ctx, functions, bindings).as_deref() {
                Some(Value::Bool(b)) => Some(Value::Bool(!b)),
                None | Some(Value::Null) => Some(Value::Bool(true)),
                Some(_) => None,
            }
        }

        // Unary operations
        Expr::Unary { op, expr: inner } => {
            pay_steps(1)?;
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
            pay_steps(1)?;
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
        } => member_of(object, member, event, ctx, functions, bindings),
        // The block reads the bindings it names, copied once. A `var` or a
        // `let` whose value has none binds nothing, as in a function body,
        // and counts.
        Expr::Block { stmts, result } => {
            pay_steps(1u64.saturating_add(stmts.len() as u64))?;
            let mut local = mentioned_bindings(expr, bindings, &[])?;
            for (name, ty, value, _mutable) in stmts {
                pay_walk(name.len())?;
                if let Some(v) = eval_inner(value, event, ctx, functions, &local) {
                    local.insert(name.clone(), as_declared(v, ty.as_ref())?);
                } else if is_cut() {
                    return None;
                } else {
                    count_statement_without_value();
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

/// `object.member`: a field of an event a sequence captured under the alias
/// `object`, of a map bound to it, of the event a join's source `object`
/// gave its match, of the step `object` of a sequence's match, or of the
/// event itself when `object` names its type; else the entry `member` of the
/// map `object` evaluates to. In a step's condition, an alias of the pattern
/// under which nothing is captured has no value
/// ([`SequenceContext::aliases`]). A step, and one for each 256 bytes of the
/// names it looks up.
fn member_of(
    object: &Expr,
    member: &str,
    event: &Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
    bindings: &FxHashMap<String, Value>,
) -> Option<Value> {
    pay_steps(1)?;
    pay_walk(member.len())?;
    // Handle alias.field access (e.g., order.id, MarketA.price)
    if let Expr::Ident(alias) = object {
        pay_walk(alias.len())?;
        // First check sequence context for captured events
        if let Some(captured) = ctx.get(alias.as_str()) {
            return match event_time_field(captured, member) {
                Some(time) => time,
                None => copy(captured.get(member)?),
            };
        }
        // Check bindings for captured event
        if let Some(Value::Map(m)) = bindings.get(alias) {
            if let Some(v) = m.get(member) {
                return copy(v);
            }
        }
        if ctx.is_alias(alias) {
            return None;
        }
        // Special: alias.LEN → Kleene capture count
        // (mirrors SASE+ paper notation a.LEN for sequence length)
        if member == "LEN" {
            if let Some(v) = event.get(format!("_count_{alias}").as_str()) {
                return copy(v);
            }
        }
        // The time of the event a join's source gave the match, before any
        // field that has the name.
        if member == "timestamp" {
            if let Some(ms) = varpulis_core::event_time::source_time(event, alias) {
                return Some(Value::Int(ms));
            }
        }
        if let Some(value) = event.field_of(alias, member) {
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
        return copy(map.get(member)?);
    }
    None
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
                pay_walk(a.len().saturating_add(b.len()))?;
                pay_string(a.len().saturating_add(b.len()))?;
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
                    pay_walk(s.len().saturating_add(sub.len()))?;
                    s.contains(&**sub)
                }
                _ => return None,
            };
            Some(Value::Bool(found == (op == BinOp::In)))
        }
        _ => None,
    }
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
            ..SequenceContext::default()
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
    /// (`varpulis-sase` `run_index.rs`: `CapturedRef::value`, and
    /// `Filed::orders` for the kinds an ordering has a value between).
    fn indexable_comparisons(&self) -> bool {
        true
    }

    /// With no bindings, a bare name is a field of the event, and
    /// `name.f` reads a captured event only under a name a run captured one
    /// under; every call is a builtin (`calls_only_builtins`).
    fn reads_only_events(&self, expr: &varpulis_core::ast::Expr) -> bool {
        calls_only_builtins(expr, &FxHashMap::default())
    }
}

/// Whether every function `expr` calls is a builtin that computes its
/// value from its arguments alone, and none a function of `functions`,
/// which the evaluator calls first under its name.
///
/// The builtins are those `eval_builtin_function` evaluates and the
/// functions over a sequence's captured events
/// (`varpulis_core::validate::builtins::BUILTIN_FUNCTIONS`), and the
/// [`CLOSURE_AGGREGATES`]: none reads a clock, a random source or any
/// state, so two calls with the same arguments give the same value. A
/// method calls a builtin with its receiver first, or `filter` and `map`
/// with a lambda, whose body is walked like the rest. Any other call, a
/// function a host registers included, is not one of them.
fn calls_only_builtins(expr: &Expr, functions: &FxHashMap<String, UserFunction>) -> bool {
    use varpulis_core::ast::Arg;
    use varpulis_core::validate::builtins::BUILTIN_FUNCTIONS;
    let walk = |e: &Expr| calls_only_builtins(e, functions);
    let builtin = |name: &str| {
        (BUILTIN_FUNCTIONS.contains(&name) || CLOSURE_AGGREGATES.contains(&name))
            && !functions.contains_key(name)
    };
    match expr {
        Expr::Call { func, args } => {
            let callee = match func.as_ref() {
                Expr::Ident(name) => builtin(name),
                Expr::Member {
                    expr: receiver,
                    member,
                } => {
                    (member == "filter"
                        || member == "map"
                        || BUILTIN_FUNCTIONS.contains(&member.as_str()))
                        && walk(receiver)
                }
                _ => false,
            };
            callee
                && args.iter().all(|arg| match arg {
                    Arg::Positional(e) | Arg::Named(_, e) => walk(e),
                })
        }
        Expr::Ident(_)
        | Expr::Null
        | Expr::Bool(_)
        | Expr::Int(_)
        | Expr::Float(_)
        | Expr::Str(_)
        | Expr::Duration(_)
        | Expr::Timestamp(_) => true,
        Expr::Array(items) => items.iter().all(walk),
        Expr::Map(entries) => entries.iter().all(|(_, e)| walk(e)),
        Expr::Binary { left, right, .. } => walk(left) && walk(right),
        Expr::Unary { expr: inner, .. }
        | Expr::Member { expr: inner, .. }
        | Expr::OptionalMember { expr: inner, .. }
        | Expr::Lambda { body: inner, .. } => walk(inner),
        Expr::Index { expr: inner, index } => walk(inner) && walk(index),
        Expr::Slice {
            expr: inner,
            start,
            end,
        } => walk(inner) && start.as_deref().is_none_or(walk) && end.as_deref().is_none_or(walk),
        Expr::If {
            cond,
            then_branch,
            else_branch,
        } => walk(cond) && walk(then_branch) && walk(else_branch),
        Expr::Coalesce {
            expr: inner,
            default,
        } => walk(inner) && walk(default),
        Expr::Range { start, end, .. } => walk(start) && walk(end),
        Expr::Block { stmts, result } => {
            stmts.iter().all(|(_, _, value, _)| walk(value)) && walk(result)
        }
    }
}

/// The evaluator of a program's sequence steps: an expression in a step's
/// condition is read as a `.where()` reads it, with the program's functions
/// and the events the run captured.
///
/// An alias of the pattern reads the event captured under it, and has no
/// value while there is none ([`SequenceContext::aliases`]).
///
/// A call cut past [`MAX_CALL_DEPTH`] fails the condition and counts in
/// [`calls_cut`], as in a `.where()`. A condition the step took from the
/// stream it names is read on the event alone, no alias in it, and counts
/// nothing: the stream counts it.
pub(crate) struct ProgramExprEvaluator {
    functions: std::sync::Arc<FxHashMap<String, UserFunction>>,
    /// What a condition reads while nothing is captured: the pattern's
    /// aliases, and no event.
    before: SequenceContext,
}

impl ProgramExprEvaluator {
    /// The evaluator of a pattern whose steps bind `aliases`.
    pub(crate) fn new(
        functions: std::sync::Arc<FxHashMap<String, UserFunction>>,
        aliases: std::sync::Arc<[String]>,
    ) -> Self {
        Self {
            functions,
            before: SequenceContext {
                aliases: Some(aliases).filter(|aliases| !aliases.is_empty()),
                ..SequenceContext::default()
            },
        }
    }

    /// The captured events as the evaluator reads them.
    fn context(
        &self,
        captured: &rustc_hash::FxHashMap<String, varpulis_sase::SharedEvent>,
    ) -> std::borrow::Cow<'_, SequenceContext> {
        if captured.is_empty() {
            return std::borrow::Cow::Borrowed(&self.before);
        }
        std::borrow::Cow::Owned(SequenceContext {
            captured: captured
                .iter()
                .map(|(k, v)| (k.clone(), (**v).clone()))
                .collect(),
            previous: None,
            aliases: self.before.aliases.clone(),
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
        let ctx = self.context(captured);
        NO_BINDINGS
            .with(|bindings| eval_expr_with_functions(expr, event, &ctx, &self.functions, bindings))
    }

    fn verdict(
        &self,
        expr: &varpulis_core::ast::Expr,
        event: &Event,
        captured: &rustc_hash::FxHashMap<String, varpulis_sase::SharedEvent>,
    ) -> (bool, bool) {
        let ctx = self.context(captured);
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

    fn eval_inherited(&self, expr: &varpulis_core::ast::Expr, event: &Event) -> Option<Value> {
        let ctx = SequenceContext::empty();
        uncounted(|| {
            NO_BINDINGS.with(|bindings| {
                eval_expr_with_functions(expr, event, ctx, &self.functions, bindings)
            })
        })
    }

    /// As for [`RuntimeExprEvaluator`]: names, members, arithmetic and
    /// comparisons are `eval_inner`'s, and the index plans no call.
    fn indexable_comparisons(&self) -> bool {
        true
    }

    /// As for [`RuntimeExprEvaluator`], and no call names a function of
    /// the program: its body reads the events the run captured, under any
    /// alias.
    fn reads_only_events(&self, expr: &varpulis_core::ast::Expr) -> bool {
        calls_only_builtins(expr, &self.functions)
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
        let _budget = budget::enter(budget::EvalBudget::new(1000, 4000));
        budget::refill();
        let list = Value::array(vec![Value::Str("abc".into()), Value::Int(1)]);
        assert_eq!(copy(&list), Some(list.clone()));
        let mut entries = FxIndexMap::default();
        entries.insert(Arc::from("k"), Value::Int(1));
        let map = Value::map(entries);
        assert_eq!(copy(&map), Some(map.clone()));
        // A step for each element and entry.
        assert!(budget::take_steps(1000 - 3));
        assert!(!budget::take_steps(1));
        // The list and its two slots, the string and its three bytes; the
        // map and its entry, its key shared.
        let list_bytes = LIST + 2 * SLOT + ALLOC + 3;
        assert!(budget::take_bytes(4000 - list_bytes - MAP - ENTRY));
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

    #[test]
    fn unique_pays_a_step_for_each_element_it_compares_with() {
        let _budget = budget::enter(budget::EvalBudget::new(5000, 1 << 20));
        // Integers past 2^53 that compare equal to one float hash alike:
        // each is compared with every one kept before it, 20 000 times
        // for 200 of them.
        let alike: Vec<Value> = (0..200).map(|k| Value::Int((1 << 62) + k)).collect();
        budget::refill();
        assert!(unique(alike).is_none());
        CUT.with(|c| c.set(false));
        let apart: Vec<Value> = (0..200).map(Value::Int).collect();
        budget::refill();
        assert_eq!(unique(apart).map(|kept| kept.len()), Some(200));
    }

    #[test]
    fn filter_and_map_copy_what_their_lambda_reads_once_per_list() {
        use varpulis_core::ast::{Arg, BinOp};
        let ident = |name: &str| Expr::Ident(name.to_string());
        let call = |name: &str, args: Vec<Expr>| Expr::Call {
            func: Box::new(ident(name)),
            args: args.into_iter().map(Arg::Positional).collect(),
        };
        let binary = |op, left, right| Expr::Binary {
            op,
            left: Box::new(left),
            right: Box::new(right),
        };
        // `xs.<method>(x => body)`
        let method = |name: &str, body| Expr::Call {
            func: Box::new(Expr::Member {
                expr: Box::new(ident("xs")),
                member: name.to_string(),
            }),
            args: vec![Arg::Positional(Expr::Lambda {
                params: vec!["x".to_string()],
                body: Box::new(body),
            })],
        };
        let first = Expr::Index {
            expr: Box::new(ident("xs")),
            index: Box::new(Expr::Int(0)),
        };
        // `xs.filter(x => len(x) == len(xs[0]))` and
        // `xs.map(x => len(xs) - len(x))`: each lambda reads the list it
        // goes through.
        let lambdas = [
            method(
                "filter",
                binary(
                    BinOp::Eq,
                    call("len", vec![ident("x")]),
                    call("len", vec![first]),
                ),
            ),
            method(
                "map",
                binary(
                    BinOp::Sub,
                    call("len", vec![ident("xs")]),
                    call("len", vec![ident("x")]),
                ),
            ),
        ];
        let mut bindings = FxHashMap::default();
        bindings.insert(
            "xs".to_string(),
            Value::array(vec![Value::Str("y".into()); 1000]),
        );
        let event = Event::new("T");
        let functions = FxHashMap::default();
        // The list, about 40 KB, is copied once for the call: 256 KiB holds
        // that copy, and would not hold one for each element.
        let _budget = budget::enter(budget::EvalBudget::new(1_000_000, 256 << 10));
        for lambda in lambdas {
            let kept = eval_expr_with_functions(
                &call("len", vec![lambda]),
                &event,
                SequenceContext::empty(),
                &functions,
                &bindings,
            );
            assert_eq!(kept, Some(Value::Int(1000)));
            assert!(!CUT.with(std::cell::Cell::get));
        }
    }

    #[test]
    fn an_alert_message_puts_each_field_in_once() {
        let event = Event::new("T")
            .with_field("a", "{b}")
            .with_field("b", "x")
            .with_field("n", 2i64);
        // The text of `a` holds `{b}`: put in as written, not read again. A
        // name the event does not carry, and a `{` closed by nothing, are
        // left as written.
        assert_eq!(
            alert_message(Some("seen {a} then {b}, {n} {c} {"), &event).as_deref(),
            Some("seen \"{b}\" then \"x\", 2 {c} {")
        );
        assert_eq!(
            alert_message(Some("plain"), &event).as_deref(),
            Some("plain")
        );
        // Without a template, the fields as `{:?}` writes them, in their
        // output form: the reserved time field only when it says `true`.
        use varpulis_core::event_time::{as_output, TIME_UNREADABLE_FIELD};
        for said in [false, true] {
            let stamped = event.clone().with_field(TIME_UNREADABLE_FIELD, said);
            let mut shown = stamped.clone();
            as_output(&mut shown);
            assert_eq!(shown.data.len(), 3 + usize::from(said));
            let expected = format!("{:?}", shown.data);
            assert_eq!(alert_message(None, &stamped), Some(expected));
        }
    }

    /// A print, a log and an alert of a whole event write the fields an
    /// output carries. The match of a join carries the times of its sources'
    /// events too, which are no fields of it.
    #[test]
    fn a_whole_match_is_written_without_the_times_of_its_sources() {
        use varpulis_core::event_time::{as_output, stamp_sources, SOURCE_TIMES_FIELD};
        let times = [("Order".into(), Value::Timestamp(1))];
        let mut matched = Event::new("Paid").with_field("Order.id", 1i64);
        stamp_sources(&mut matched, times.into_iter().collect());
        assert!(matched.get(SOURCE_TIMES_FIELD).is_some());
        let mut shown = matched.clone();
        as_output(&mut shown);
        let fields = format!("{:?}", shown.data);
        assert_eq!(fields, r#"{"Order.id": Int(1)}"#);
        assert_eq!(alert_message(None, &matched), Some(fields.clone()));
        assert_eq!(log_text(&matched, None), Some(fields.clone()));
        assert_eq!(
            print_line(&[], "S", &matched),
            format!("[S] Paid: {fields}")
        );
    }

    #[test]
    fn a_select_whose_field_is_cut_on_its_calls_drops_its_event() {
        std::thread::spawn(|| {
            let program = varpulis_parser::parse(
                "event T:\n    n: int\n\nfn f(n: int) -> int:\n    return n\n\nstream S = T\n    .select(a: f(n), b: 7)\n    .where(a is null)\n    .emit(v: b)\n",
            )
            .unwrap();
            let mut engine = crate::engine::Engine::new_sync();
            engine.load(&program).unwrap();
            let event = || vec![Event::new("T").with_field("n", 3i64)];
            // With every call level taken, the call in the field is past
            // the limit, and cut: the event goes no further, and the
            // `.where()` after the `.select()` does not see it.
            CALLS.with(|c| c.set(MAX_CALL_DEPTH));
            let cut = engine.process_batch_sync_collect(event());
            CALLS.with(|c| c.set(0));
            assert!(cut.unwrap().is_empty());
            assert_eq!(engine.loss_counters().calls_cut, 1);
            // With the levels free, `a` has its value, and `.where()` holds
            // for none.
            assert!(engine.process_batch_sync_collect(event()).unwrap().is_empty());
            assert_eq!(engine.loss_counters().calls_cut, 1);
        })
        .join()
        .unwrap();
    }

    /// A host function that fails: it unwinds out of the evaluation that
    /// calls it.
    struct Fails;

    impl crate::udf::ScalarUDF for Fails {
        fn name(&self) -> &str {
            "fails"
        }

        fn signature(&self) -> crate::udf::Signature {
            crate::udf::Signature {
                input_types: vec![],
                return_type: varpulis_core::Type::Int,
                variadic: None,
            }
        }

        fn evaluate(&self, _: &[Value]) -> Option<Value> {
            panic!("a host function failed")
        }
    }

    #[test]
    fn an_evaluation_that_unwinds_leaves_the_thread_as_it_found_it() {
        std::thread::spawn(|| {
            let _budget = budget::enter(budget::EvalBudget::new(1000, 1 << 20));
            let mut udfs = crate::udf::UdfRegistry::new();
            udfs.register_scalar(Arc::new(Fails));
            let call = |name: &str, args: Vec<Expr>| Expr::Call {
                func: Box::new(Expr::Ident(name.to_string())),
                args: args
                    .into_iter()
                    .map(varpulis_core::ast::Arg::Positional)
                    .collect(),
            };
            let event = Event::new("T");
            let functions = FxHashMap::default();
            let bindings = FxHashMap::default();
            let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                with_emit_collector(|| {
                    eval_expr_with_udfs(
                        &call("fails", vec![]),
                        &event,
                        SequenceContext::empty(),
                        &functions,
                        &bindings,
                        &udfs,
                    )
                })
            }));
            assert!(unwound.is_err());
            assert!(EMIT_COLLECTOR.with(|c| c.borrow().is_none()));
            // `len(range(0, n))`: `n` steps and a few.
            let counted = |n: i64| {
                eval_expr_with_functions(
                    &call("len", vec![call("range", vec![Expr::Int(0), Expr::Int(n)])]),
                    &event,
                    SequenceContext::empty(),
                    &functions,
                    &bindings,
                )
            };
            // The next evaluation counts its cut, and the one after has its
            // whole budget.
            let cuts = calls_cut();
            assert_eq!(counted(2000), None);
            assert_eq!(calls_cut(), cuts + 1);
            assert_eq!(counted(900), Some(Value::Int(900)));
            assert_eq!(calls_cut(), cuts + 1);
        })
        .join()
        .unwrap();
    }

    /// The steps and the bytes left of the budget: all taken, to count them.
    fn left() -> (u64, u64) {
        let take_all = |take: fn(u64) -> bool| {
            (0..64)
                .rev()
                .map(|bit| 1u64 << bit)
                .filter(|&n| take(n))
                .sum::<u64>()
        };
        (take_all(budget::take_steps), take_all(budget::take_bytes))
    }

    /// What `run` gives, and the steps and the bytes it took of a full
    /// budget.
    fn spent<R>(run: impl FnOnce() -> R) -> (R, u64, u64) {
        let limit = budget::limit();
        budget::refill();
        let out = run();
        let (steps, bytes) = left();
        (out, limit.steps() - steps, limit.bytes() - bytes)
    }

    /// A built-in function called on values a name holds.
    fn call_on(name: &str, args: &[&Value]) -> Option<Value> {
        eval_builtin_function(name, args.iter().map(|v| Cow::Borrowed(*v)).collect())
    }

    #[test]
    fn split_and_replace_pay_for_their_pattern_on_each_search() {
        let _budget = budget::enter(budget::EvalBudget::new(10_000, 1 << 20));
        let a = Value::Str("a".into());
        let long = Value::Str("b".repeat(100_000).into());
        // A pattern longer than the string is not in it: no search is made.
        let (parts, steps, _) = spent(|| call_on("split", &[&a, &long]));
        assert_eq!(parts, Some(Value::array(vec![a.clone()])));
        assert_eq!(steps, 0);
        let (replaced, steps, _) = spent(|| call_on("replace", &[&a, &long, &a]));
        assert_eq!(replaced, Some(a.clone()));
        assert_eq!(steps, 0);
        // Otherwise each of the two searches walks the pattern and the
        // string, 200 001 bytes or 781 steps, and each part or match is a
        // step.
        let hay = Value::Str(format!("{}c", "b".repeat(100_000)).into());
        let (parts, steps, _) = spent(|| call_on("split", &[&hay, &long]));
        assert_eq!(
            parts,
            Some(Value::array(vec![
                Value::Str("".into()),
                Value::Str("c".into())
            ]))
        );
        assert_eq!(steps, 2 * 781 + 2);
        let (replaced, steps, _) = spent(|| call_on("replace", &[&hay, &long, &a]));
        assert_eq!(replaced, Some(Value::Str("ac".into())));
        assert_eq!(steps, 2 * 781 + 1);
        // A part or a match for each byte: a step for each.
        let commas = Value::Str(",".repeat(1000).into());
        let comma = Value::Str(",".into());
        let (parts, steps, _) = spent(|| call_on("split", &[&commas, &comma]));
        assert_eq!(
            parts.map(|p| matches!(p, Value::Array(items) if items.len() == 1001)),
            Some(true)
        );
        assert_eq!(steps, 2 * 3 + 1001);
        let (replaced, steps, _) = spent(|| call_on("replace", &[&commas, &comma, &a]));
        assert_eq!(replaced, Some(Value::Str("a".repeat(1000).into())));
        assert_eq!(steps, 2 * 3 + 1000 + 3);
    }

    #[test]
    fn an_if_pays_a_step_for_each_condition_it_evaluates() {
        let _budget = budget::enter(budget::EvalBudget::new(1000, 1 << 20));
        let a = || Expr::Ident("a".to_string());
        // `if a:` and 99 `elif a:`, none of them true.
        let chain = Stmt::If {
            cond: a(),
            then_branch: vec![],
            elif_branches: (0..99).map(|_| (a(), vec![])).collect(),
            else_branch: None,
        };
        let event = Event::new("T");
        let functions = FxHashMap::default();
        let mut bindings = FxHashMap::default();
        bindings.insert("a".to_string(), Value::Bool(false));
        let ((), steps, _) = spent(|| {
            eval_stmt_inner(
                &chain,
                &event,
                SequenceContext::empty(),
                &functions,
                &mut bindings,
            );
        });
        assert_eq!(steps, 100);
        // Under fewer steps than it has conditions, it is cut.
        let _small = budget::enter(budget::EvalBudget::new(50, 1 << 20));
        budget::refill();
        eval_stmt_inner(
            &chain,
            &event,
            SequenceContext::empty(),
            &functions,
            &mut bindings,
        );
        assert!(CUT.with(std::cell::Cell::get));
        CUT.with(|c| c.set(false));
    }

    #[test]
    fn the_text_of_a_scalar_and_the_name_of_a_type_are_paid_for() {
        let _budget = budget::enter(budget::EvalBudget::new(1000, 1 << 20));
        let bytes_of = |name: &str, value: Value| {
            let (text, _, bytes) = spent(|| eval_builtin_function(name, vec![Cow::Owned(value)]));
            (text, bytes)
        };
        let text = |s: &str| Some(Value::Str(s.into()));
        assert_eq!(
            bytes_of("to_string", Value::Int(-42)),
            (text("-42"), 3 + ALLOC)
        );
        assert_eq!(
            bytes_of("to_string", Value::Bool(true)),
            (text("true"), 4 + ALLOC)
        );
        assert_eq!(
            bytes_of("to_string", Value::Duration(90_000_000_000)),
            (text("90s"), 3 + ALLOC)
        );
        assert_eq!(
            bytes_of("to_string", Value::Timestamp(1_500_000_000)),
            (text("1970-01-01T00:00:01.500Z"), TIME_TEXT as u64 + ALLOC)
        );
        // A float is written in full: 309 digits for 1e308.
        let digits = format!("{}", 1e308_f64);
        assert_eq!(digits.len(), 309);
        assert_eq!(
            bytes_of("to_string", Value::Float(1e308)),
            (text(&digits), 309 + ALLOC)
        );
        assert_eq!(
            bytes_of("type_of", Value::Map(Box::default())),
            (text("map"), 3 + ALLOC)
        );
        assert_eq!(
            bytes_of("type_of", Value::Timestamp(0)),
            (text("timestamp"), 9 + ALLOC)
        );
        // Past the bytes, it is cut.
        let _small = budget::enter(budget::EvalBudget::new(1000, 300));
        budget::refill();
        assert_eq!(
            eval_builtin_function("to_string", vec![Cow::Owned(Value::Float(1e308))]),
            None
        );
        assert!(CUT.with(std::cell::Cell::get));
        CUT.with(|c| c.set(false));
    }

    #[test]
    fn writing_a_list_pays_a_step_for_each_element_and_each_room_it_takes() {
        let _budget = budget::enter(budget::EvalBudget::new(10_000, 1 << 20));
        let zeros = Value::array(vec![Value::Int(0); 300]);
        let (text, steps, bytes) = spent(|| call_on("to_string", &[&zeros]));
        // `[0, 0, ..., 0]`, 900 bytes: three steps, and one for each
        // element.
        assert_eq!(
            text,
            Some(Value::Str(
                format!("[{}]", vec!["0"; 300].join(", ")).into()
            ))
        );
        assert_eq!(steps, 3 + 300);
        // Its room as it grew, from 16 bytes doubled up to 1 024: each
        // allocation paid.
        let rooms: u64 = [16, 32, 64, 128, 256, 512, 1024]
            .iter()
            .map(|room| room + ALLOC)
            .sum();
        assert_eq!(bytes, rooms);
        // So are the lists in a list, and the entries of a map.
        let nested = Value::array(vec![zeros.clone(), zeros]);
        let (_, steps, _) = spent(|| call_on("to_string", &[&nested]));
        assert_eq!(steps, 2 + 600 + walked(0, 2 + 2 * 900 + 2));
    }

    #[test]
    fn the_numbers_of_a_list_are_paid_for() {
        let _budget = budget::enter(budget::EvalBudget::new(1000, 1 << 20));
        let numbers = Value::array((0..100).map(Value::Int).collect());
        for (name, value) in [
            ("sum", Value::Float(4950.0)),
            ("min", Value::Float(0.0)),
            ("max", Value::Float(99.0)),
        ] {
            let (out, steps, bytes) = spent(|| call_on(name, &[&numbers]));
            assert_eq!(out, Some(value));
            assert_eq!((steps, bytes), (100, 100 * 8 + ALLOC));
        }
    }

    #[test]
    fn a_value_is_held_at_the_bytes_a_copy_of_it_pays() {
        let _budget = budget::enter(budget::EvalBudget::new(1 << 20, 1 << 30));
        let text = Value::str("x".repeat(1000).as_str());
        let list = Value::array(vec![
            text.clone(),
            Value::Int(1),
            Value::array(vec![text.clone(), Value::Null]),
        ]);
        let mut entries = IndexMap::with_capacity_and_hasher(2, FxBuildHasher);
        entries.insert(Arc::from("a"), list.clone());
        entries.insert(Arc::from("b"), Value::Float(1.0));
        let map = Value::map(entries);
        for value in [Value::Int(1), text, list, map] {
            let (copied, _, bytes) = spent(|| copy(&value));
            assert!(copied.is_some());
            let mut steps = 0;
            let held = held_bytes_of(
                std::iter::once(&value),
                0,
                MAX_VALUE_DEPTH,
                u64::MAX,
                &mut |n| {
                    steps += n;
                    true
                },
            );
            assert_eq!(held, Ok(bytes), "{value:?}");
            // A step for each element and entry of a list or a map.
            let elements = match &value {
                Value::Array(_) => 3 + 2,
                Value::Map(_) => 2 + 3 + 2,
                _ => 0,
            };
            assert_eq!(steps, elements, "{value:?}");
        }
        // Sizing stops past the limit, and past the depth it is given.
        let nested = Value::array(vec![Value::array(vec![])]);
        let size = |levels, limit| {
            held_bytes_of(std::iter::once(&nested), 0, levels, limit, &mut |_| true)
        };
        assert_eq!(size(2, u64::MAX), Ok(2 * LIST + SLOT));
        assert_eq!(size(2, 2 * LIST + SLOT - 1), Err(Cut::Input));
        assert_eq!(size(1, u64::MAX), Err(Cut::Nesting));
    }

    #[test]
    fn a_list_or_a_map_that_grows_pays_for_its_room() {
        let _budget = budget::enter(budget::EvalBudget::new(1000, 1 << 20));
        let four = Value::array(vec![Value::Int(1); 4]);
        let two = Value::Int(2);
        // A list a name holds is copied with room for the new element.
        let (pushed, steps, bytes) = spent(|| call_on("push", &[&four, &two]));
        assert_eq!(
            pushed
                .as_ref()
                .map(|v| matches!(v, Value::Array(items) if items.capacity() == 5)),
            Some(true)
        );
        assert_eq!((steps, bytes), (4, LIST + 5 * SLOT));
        // One the evaluation built, with no room left, grows to twice its
        // length, and that room is paid.
        let (pushed, steps, bytes) = spent(|| {
            eval_builtin_function(
                "push",
                vec![Cow::Owned(four.clone()), Cow::Owned(two.clone())],
            )
        });
        assert_eq!(
            pushed
                .as_ref()
                .map(|v| matches!(v, Value::Array(items) if items.capacity() == 8)),
            Some(true)
        );
        assert_eq!((steps, bytes), (0, LIST + 8 * SLOT));
        // A map with no room for a new key is moved into one with room for
        // it; a key it holds takes its new value in place.
        let four_keys = || {
            let mut entries = IndexMap::with_capacity_and_hasher(4, FxBuildHasher);
            for key in ["a", "b", "c", "d"] {
                entries.insert(Arc::from(key), Value::Int(1));
            }
            assert_eq!(entries.capacity(), 4);
            Value::map(entries)
        };
        let e = Value::Str("e".into());
        let set = |map: Cow<'_, Value>, key: &Value| {
            eval_builtin_function("set", vec![map, Cow::Borrowed(key), Cow::Borrowed(&two)])
        };
        let new_key = MAP + 5 * ENTRY + KEY + 1;
        let (grown, steps, bytes) = spent(|| set(Cow::Owned(four_keys()), &e));
        assert_eq!(
            grown
                .as_ref()
                .map(|v| matches!(v, Value::Map(m) if m.len() == 5)),
            Some(true)
        );
        assert_eq!((steps, bytes), (4, new_key));
        let map = four_keys();
        let (_, steps, bytes) = spent(|| set(Cow::Borrowed(&map), &e));
        assert_eq!((steps, bytes), (4, new_key));
        let a = Value::Str("a".into());
        let (_, steps, bytes) = spent(|| set(Cow::Owned(four_keys()), &a));
        assert_eq!((steps, bytes), (0, 0));
    }

    #[test]
    fn a_list_the_evaluation_built_pays_for_its_elements_each_time_a_list_takes_it() {
        let _budget = budget::enter(budget::EvalBudget::new(1_000_000, 1 << 30));
        let call = |name: &str, args: Vec<Expr>| Expr::Call {
            func: Box::new(Expr::Ident(name.to_string())),
            args: args
                .into_iter()
                .map(varpulis_core::ast::Arg::Positional)
                .collect(),
        };
        // `first([first([... range(0, n) ...])])`: the list `range` builds,
        // put in a new list and taken out of it `k` times.
        let wrapped = |n: i64, k: usize| {
            (0..k).fold(
                call("range", vec![Expr::Int(0), Expr::Int(n)]),
                |list, _| call("first", vec![Expr::Array(vec![list])]),
            )
        };
        let event = Event::new("T");
        let functions = FxHashMap::default();
        let bindings = FxHashMap::default();
        let run = |n: i64, k: usize| {
            let expr = wrapped(n, k);
            eval_inner(
                &expr,
                &event,
                SequenceContext::empty(),
                &functions,
                &bindings,
            )
        };
        let steps = |n: i64, k: usize| {
            let (list, steps, _) = spent(|| run(n, k));
            assert!(matches!(list, Some(Value::Array(items)) if items.len() == n as usize));
            steps
        };
        // Each list that takes it walks it, a step for each element, beside
        // the steps of the nodes that put it in and take it out.
        let nodes = steps(0, 1) - steps(0, 0);
        for (n, k) in [(10, 1), (10, 8), (100, 8), (100, 32)] {
            assert_eq!(steps(n, k) - steps(n, 0), k as u64 * (n as u64 + nodes));
        }
        // A map is walked the same way, a step for each entry: three maps
        // of four entries in a list take 3 + 12 steps.
        let four_keys = || {
            let mut entries = IndexMap::with_capacity_and_hasher(4, FxBuildHasher);
            for key in ["a", "b", "c", "d"] {
                entries.insert(Arc::from(key), Value::Int(1));
            }
            Value::map(entries)
        };
        let maps = Value::array(vec![four_keys(), four_keys(), four_keys()]);
        let (held_maps, steps, bytes) = spent(|| held(Cow::Owned(maps.clone())));
        assert_eq!(held_maps, Some(maps));
        assert_eq!((steps, bytes), (15, 0));
        // Under a small budget, it is cut.
        let _small = budget::enter(budget::EvalBudget::new(2_000, 1 << 30));
        budget::refill();
        assert_eq!(run(100, 32), None);
        assert!(CUT.with(std::cell::Cell::get));
        CUT.with(|c| c.set(false));
    }

    #[test]
    fn a_size_no_allocation_can_take_is_cut_on_bytes() {
        let _budget = budget::enter(budget::EvalBudget::new(1000, u64::MAX));
        budget::refill();
        assert_eq!(allocatable(1 << 20), Some(1 << 20));
        assert!(!CUT.with(std::cell::Cell::get));
        assert_eq!(allocatable(u64::MAX), None);
        assert!(CUT.with(std::cell::Cell::get));
        // Bytes past what one allocation may take are taken as that.
        assert_eq!(
            budget::reason_text(),
            Some(format!(
                "the values it built took more than its {} bytes",
                isize::MAX
            ))
        );
        CUT.with(|c| c.set(false));
    }

    #[test]
    fn the_other_case_of_a_string_pays_for_each_allocation() {
        let _budget = budget::enter(budget::EvalBudget::new(1000, 1 << 20));
        // Each `ΐ`, two bytes, is three characters of two bytes in upper
        // case: 6 000 bytes, built in a string that starts at 2 000 and
        // doubles.
        let greek = "ΐ".repeat(1000);
        let s = Value::Str(greek.as_str().into());
        let (upper, steps, bytes) = spent(|| call_on("upper", &[&s]));
        assert_eq!(upper, Some(Value::Str(greek.to_uppercase().into())));
        assert_eq!(steps, 2 * 7);
        assert_eq!(bytes, 2000 + 4000 + 8000 + 3 * ALLOC);
        // ASCII is its own length.
        let ascii = Value::Str("abc".repeat(100).into());
        let (_, steps, bytes) = spent(|| call_on("lower", &[&ascii]));
        assert_eq!((steps, bytes), (1, 300 + ALLOC));
    }
    #[test]
    fn sort_pays_for_the_elements_it_checks() {
        let _budget = budget::enter(budget::EvalBudget::new(1000, 1 << 20));
        // A list it cannot order: a step for each element checked.
        let mut mixed = vec![Value::Int(1); 99];
        mixed.push(Value::Null);
        let mixed = Value::array(mixed);
        let (sorted, steps, _) = spent(|| call_on("sort", &[&mixed]));
        assert_eq!((sorted, steps), (None, 100));
        // One it orders: as many again for each of the 7 levels a sort of
        // 100 goes through.
        let numbers = Value::array((0..100).rev().map(Value::Int).collect());
        let (sorted, steps, _) = spent(|| call_on("sort", &[&numbers]));
        assert_eq!(
            sorted,
            Some(Value::array((0..100).map(Value::Int).collect()))
        );
        assert_eq!(steps, 100 + 100 * 7 + 100);
    }

    #[test]
    fn an_aggregate_of_a_closure_pays_for_each_event_it_reads() {
        let _budget = budget::enter(budget::EvalBudget::new(100_000, 1 << 20));
        let functions: FxHashMap<String, UserFunction> = FxHashMap::default();
        let bindings: FxHashMap<String, Value> = FxHashMap::default();
        // The 100 events `b` took, each a map of one field.
        let taken = |field: &str| {
            let events = (0..100)
                .map(|i| {
                    let mut fields = IndexMap::with_capacity_and_hasher(1, FxBuildHasher);
                    fields.insert(Arc::from(field), Value::Int(i));
                    Value::map(fields)
                })
                .collect::<Vec<_>>();
            Event::new("T").with_field("_events_b", Value::array(events))
        };
        let of_b = |name: &str, field: &str| Expr::Call {
            func: Box::new(Expr::Ident(name.to_string())),
            args: vec![varpulis_core::ast::Arg::Positional(Expr::Member {
                expr: Box::new(Expr::Ident("b".to_string())),
                member: field.to_string(),
            })],
        };
        let steps = |expr: &Expr, event: &Event| {
            let (value, steps, _) =
                spent(|| eval_inner(expr, event, SequenceContext::empty(), &functions, &bindings));
            assert!(value.is_some());
            steps
        };
        let long = "f".repeat(512);
        let (short_events, long_events) = (taken("f"), taken(&long));
        // A name of 512 bytes takes two steps more for each event it is
        // looked up in, and two more where the names are read.
        assert_eq!(
            steps(&of_b("collect", &long), &long_events)
                - steps(&of_b("collect", "f"), &short_events),
            2 + 100 * 2
        );
        // `stddev` copies each event too, and hashes the name again in
        // each copy.
        assert_eq!(
            steps(&of_b("stddev", &long), &long_events)
                - steps(&of_b("stddev", "f"), &short_events),
            2 + 100 * 2 + 100 * 2
        );
        // `median` sorts the numbers: a step for each on each of the 6
        // levels a sort of 100 goes through.
        assert_eq!(
            steps(&of_b("median", "f"), &short_events) - steps(&of_b("stddev", "f"), &short_events),
            100 * 6
        );
    }
}
