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

pub(super) mod regex;

use std::borrow::Cow;
use std::cell::RefCell;
use std::fmt::Write as _;
use std::sync::Arc;

use indexmap::IndexMap;
use rustc_hash::{FxBuildHasher, FxHashMap};
use tracing::debug;
use varpulis_core::arith::finite;
use varpulis_core::ast::Expr;
use varpulis_core::event::every_event_has;
use varpulis_core::floats::{Asks, Floats};
use varpulis_core::span::Spanned;
use varpulis_core::validate::args::TopicPart;
use varpulis_core::value::FxIndexMap;
use varpulis_core::{math, Stmt, Type, Value};
use varpulis_sase::CompareOp;

pub(crate) use super::budget::ran_out;
use super::budget::{self, Cut, MAX_VALUE_DEPTH};
use super::UserFunction;
use crate::event::SharedEvent;
use crate::sequence::SequenceContext;
use crate::{simd, Event};

pub(super) mod matches;
pub(crate) mod steps;
pub(super) mod through;
pub(crate) mod walks;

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
/// an integer where `ty` says `float` (see [`varpulis_core::floats`]). A step
/// for every four values gone through; a list or a map that something else
/// holds, in which one changes, is copied, and paid for.
#[inline]
fn as_declared(mut value: Value, ty: Option<&Type>) -> Option<Value> {
    use Type::{Array, Float, Map, Named, Optional, Tuple};
    if let Some(ty @ (Float | Optional(_) | Array(_) | Map(..) | Tuple(_) | Named(_))) = ty {
        let mut values = 0;
        let mut ask = |asks| pay_for(asks, &mut values);
        FLOATS.with_borrow(|floats| floats.hold(&mut value, ty, &mut ask))?;
    }
    Some(value)
}

/// [`as_declared`], of the field `name` of the events of type `event_type`.
fn as_in_the_field(mut value: Value, event_type: &str, name: &str) -> Option<Value> {
    let mut values = 0;
    let mut ask = |asks| pay_for(asks, &mut values);
    FLOATS.with_borrow(|floats| floats.hold_field(&mut value, event_type, name, &mut ask))?;
    Some(value)
}

/// Pays for what a walk through a value is about to do, `values` gone through.
fn pay_for(asks: Asks, values: &mut u64) -> Option<()> {
    match asks {
        Asks::Values(more) => {
            let paid = *values / 4;
            *values = values.saturating_add(more);
            pay_steps(*values / 4 - paid)
        }
        Asks::List(len) => pay_items(len, 0),
        Asks::Map(len) => {
            pay_steps(len as u64)?;
            pay_map(len)
        }
    }
}

/// Hold the fields of `event`, which a stream or a function has just given
/// its type, to what that type declares. A list or a map in which a value
/// changes becomes the event's own: the event counted it as if it was.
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
                    for item in items.iter() {
                        let item = item.clone();
                        if let Some(out) =
                            for_pass(var, item, body, event, ctx, functions, bindings)
                        {
                            return out;
                        }
                    }
                }
                // Iterate over map entries as [key, value] pairs
                Some(Value::Map(map)) => {
                    for (key, value) in map.iter() {
                        if pay_list(2).is_none() {
                            break;
                        }
                        let pair = Value::array(vec![Value::from(key.clone()), value.clone()]);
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
            (StmtResult::Return(value.clone()), value)
        }

        // Emit event statement
        Stmt::Emit { event_type, fields } => {
            // The event is paid for, as any value built, at the size it
            // takes once emitted; its fields' values as they are built.
            // Only a `.process()` call collects it, and holds it until the
            // input event is done: there, its bytes come off the input
            // event's too, and so do its names' and its values'. Elsewhere it
            // is dropped.
            let collected = collecting();
            if pay_emitted(event_type, fields, collected).is_none() {
                return (StmtResult::Continue, None);
            }
            let mut new_event =
                Event::with_capacity_at(event_type.as_str(), fields.len(), event.timestamp);
            varpulis_core::event_time::inherit(&mut new_event, event);
            let inherited = new_event.data.len();
            for arg in fields {
                if let Some(value) = eval_inner(&arg.value, event, ctx, functions, bindings) {
                    new_event.data.insert(Arc::from(arg.name.as_str()), value);
                } else if !CUT.with(std::cell::Cell::get) {
                    // A cut call fails the whole evaluation, which emits
                    // nothing and counts in `calls_cut`.
                    count_left_out(1);
                }
            }
            if collected && !is_cut() && hold_made(&new_event, inherited).is_some() {
                as_its_type(&mut new_event);
                collect_emitted_event(new_event);
            }
            (StmtResult::Continue, None)
        }

        // Other statements (StreamDecl, EventDecl, etc.) are not executed at runtime
        _ => (StmtResult::Continue, None),
    }
}

/// Pay for an event an `emit` statement builds, the names of its type and of
/// its fields included, which it makes, each a string of its own (see
/// [`pay_event`]). When no `.process()` call collects it, nothing holds it once
/// the statement is done: it is paid for the same, under the evaluation's
/// budget alone.
fn pay_emitted(
    event_type: &str,
    fields: &[varpulis_core::ast::NamedArg],
    collected: bool,
) -> Option<()> {
    let names = fields.iter().map(|field| &*field.name);
    let walked = pay_names(event_type, names)?;
    pay_bytes(names_counts(fields.len()).saturating_add(walked as u64))?;
    let bytes = emitted_size(fields.len());
    if collected {
        pay_kept(bytes)
    } else {
        pay_bytes(bytes)
    }
}

/// Pay for an event of type `event_type`, emitted with fields named `names`,
/// which it shares with the program: its own size (see [`emitted_size`]),
/// beside its names and its fields' values. The event is held until the input
/// event that caused it is done, and comes off the input event's bytes too, as
/// what it holds does once it is there (see [`hold_made`]).
fn pay_event<'n>(event_type: &'n str, names: impl ExactSizeIterator<Item = &'n str>) -> Option<()> {
    let fields = names.len();
    pay_names(event_type, names)?;
    pay_kept(emitted_size(fields))
}

/// Pay for the names an event is emitted with, of its type and of its fields:
/// a step for each field, and for each 256 bytes of them all. Gives their
/// bytes.
fn pay_names<'n>(
    event_type: &'n str,
    names: impl ExactSizeIterator<Item = &'n str>,
) -> Option<usize> {
    pay_steps(names.len() as u64)?;
    let walked = names.fold(event_type.len(), |walked, name| {
        walked.saturating_add(name.len())
    });
    pay_walk(walked)?;
    Some(walked)
}

/// The bytes of the names of an event of `fields` fields beside their length,
/// that of its type included: each is a string, which the event may be alone to
/// hold.
const fn names_counts(fields: usize) -> u64 {
    (fields as u64).saturating_add(1).saturating_mul(COUNTS)
}

/// The bytes that an emitted event of `fields` fields takes as the engine
/// holds it, beside the name of its type, those of its fields and their
/// values: the event in the list that collects it, which takes up to three
/// times its events as it grows, and in the `Arc` that shares it; its table
/// of fields, and each field's entry.
const fn emitted_size(fields: usize) -> u64 {
    let table = if fields == 0 {
        0
    } else {
        TABLE.saturating_add((fields as u64).saturating_mul(ENTRY))
    };
    (4 * EVENT + 3 * ALLOC).saturating_add(table)
}

/// Hold what is in `event`, which the evaluation emits, until the input event
/// that caused it is done: the size of its names and of its values, written out
/// in full (see [`full_size`]), comes off the input event's bytes, a step for
/// each element and entry of the lists and maps among them. Its first
/// `inherited` fields are the engine's own, and are not counted.
/// The evaluation paid for what it built of them as it built it; what the
/// event shares goes whole all the same wherever the event does. So the events
/// of an evaluation take at most its bytes too, written out in full. `None`,
/// and the evaluation cut, when its steps run out, or as soon as they take
/// more than it may still emit ([`budget::bytes_to_emit`]).
fn hold_made(event: &Event, inherited: usize) -> Option<()> {
    let left = budget::bytes_to_emit();
    let own = names_counts(event.data.len() - inherited) + event.event_type.len() as u64;
    let fields = event.data.iter().skip(inherited).map(named);
    let pay = &mut |items: usize, _| items == 0 || pay_steps(items as u64).is_some();
    match full_size(fields, own, MAX_VALUE_DEPTH, left, pay) {
        Ok(bytes) if budget::take_held(bytes) => Some(()),
        // `pay_steps` cut the evaluation already.
        Err(Cut::Steps) => None,
        Ok(_) | Err(Cut::Input) => {
            cut(if left < budget::input_bytes() {
                Cut::Bytes
            } else {
                Cut::Input
            });
            None
        }
        Err(reason) => {
            cut(reason);
            None
        }
    }
}

/// Hold `event` until the input event that the engine handles is done: an
/// event it makes outside any evaluation, by an `.emit()` that computes
/// nothing, or one it is about to copy, to pass it on under a stream's own
/// name, for an output while something else still holds it. Its size
/// written out in full comes off the input event's bytes, as that of an event
/// an evaluation emits does; sizing it pays no step, and stops as soon as it
/// passes the bytes left. `false` past them: it goes no further, and counts in
/// [`calls_cut`] as an evaluation cut for the input event's budget does.
pub(crate) fn hold_event(event: &Event) -> bool {
    hold_fields(&event.event_type, event.data.iter())
}

/// [`hold_event`] for an event of type `event_type` with `fields`: those of
/// one that is there, or all of them and more.
pub(crate) fn hold_fields<'e>(
    event_type: &str,
    fields: impl Iterator<Item = (&'e Arc<str>, &'e Value)> + Clone,
) -> bool {
    let count = fields.clone().count();
    let own = emitted_size(count)
        .saturating_add(names_counts(count))
        .saturating_add(event_type.len() as u64);
    let left = budget::input_bytes();
    match full_size(fields.map(named), own, usize::MAX, left, &mut |_, _| true) {
        Ok(bytes) if budget::keep(bytes) => true,
        _ => {
            cut_for_input(1);
            false
        }
    }
}

/// The input event has too little left for `n` events that the engine makes or
/// holds outside any evaluation: each counts in [`calls_cut`], as an
/// evaluation cut for the input event's budget does.
pub(crate) fn cut_for_input(n: u64) {
    CUTS.with(|c| c.set(c.get() + n));
    budget::report_cuts(Cut::Input, n);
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

/// What a `for` loop counts through without building it as a list:
/// `a..b`, `a..=b`, and a call of the built-in `range` (when no function of
/// the program is named `range`). An `in` reads the ends of the first two from
/// it. The bounds and whether the end is in it; `Some(None)` when they are not
/// integers, which runs no pass. `None` for any other expression.
#[allow(clippy::option_option)] // a range or not, and its bounds if any
fn lazy_range(
    iter: &Expr,
    event: &Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
    bindings: &FxHashMap<String, Value>,
) -> Option<Option<(i64, i64, bool)>> {
    match iter.literal() {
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
/// list or map in it nested past [`MAX_VALUE_DEPTH`]. A match, or a copy of an
/// event, that the input event has too little left for counts too. Monotonic; a
/// caller counts the difference across the work it attributes.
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
/// operator makes and counts too (a stream's `.where()`, read for the steps
/// that name the stream), or one that counts nothing (whether a sequence's run could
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

/// [`pay_bytes`], for an event the evaluation emits, held until the input
/// event is done: they come off that event's bytes too.
#[inline]
fn pay_kept(n: u64) -> Option<()> {
    if budget::take_kept(n) {
        Some(())
    } else {
        cut(Cut::Bytes);
        None
    }
}

/// The bytes of a string a built-in function walks through per step.
const WALK: usize = varpulis_core::value::LONG_TEXT;

/// Pay for walking through `bytes` bytes of a string: a step per 256.
#[inline]
fn pay_walk(bytes: usize) -> Option<()> {
    if bytes < WALK {
        Some(())
    } else {
        pay_steps((bytes / WALK) as u64)
    }
}

/// The bytes of a pointer or a length. The sizes the budget counts are those
/// of a 64-bit machine, on any machine: an evaluation is cut at the same
/// place in the browser's build, whose pointers take 4.
const WORD: u64 = 8;

/// What an allocation takes beside the bytes asked for, about: the
/// allocator's header, and its rounding up to a size it serves. Counted
/// for the slots of a list and the table of a map, and for what an
/// evaluation works in. A text, and what holds a list or a map, are counted
/// at the bytes asked for.
const ALLOC: u64 = 16;

/// The bytes of a text beside its own, and those a list or a map keeps
/// beside it, as each is shared: the counts of its `Arc`.
const COUNTS: u64 = 2 * WORD;

/// The bytes of one slot of a list.
const SLOT: u64 = 3 * WORD;

/// The bytes of an event beside its type's name and its fields.
const EVENT: u64 = 12 * WORD;

/// The bytes of a list beside its slots: what is shared of it, and the
/// allocation of the slots.
const LIST: u64 = COUNTS + 3 * WORD + ALLOC;

/// The bytes of one entry of a map: its value's slot, its key, its hash,
/// and its places in the map's index, of which there are up to 2.3 for
/// each entry.
const ENTRY: u64 = SLOT + 2 * WORD + 4 * WORD;

/// The bytes of a map's table beside its entries: the allocations of the
/// entries and of the index, and the index's control bytes beyond its
/// places.
const TABLE: u64 = 2 * ALLOC + 16;

/// The bytes of a map beside its entries: what is shared of it, and its
/// table.
const MAP: u64 = COUNTS + 7 * WORD + TABLE;

#[cfg(target_pointer_width = "64")]
const _: () = assert!(
    size_of::<Value>() as u64 == SLOT
        && size_of::<Event>() as u64 == EVENT
        && size_of::<Vec<Value>>() as u64 == 3 * WORD
        && size_of::<Arc<str>>() as u64 == 2 * WORD
        && size_of::<FxIndexMap<Arc<str>, Value>>() as u64 == 7 * WORD,
    "a value, a list, a map, a name or an event takes other than what is counted"
);

/// The bytes of a list of `n` slots.
const fn list_bytes(n: usize) -> u64 {
    LIST.saturating_add((n as u64).saturating_mul(SLOT))
}

/// The bytes of a map of `n` entries, beside the keys it does not share.
const fn map_bytes(n: usize) -> u64 {
    MAP.saturating_add((n as u64).saturating_mul(ENTRY))
}

/// Pay for a new list of `n` slots.
#[inline]
fn pay_list(n: usize) -> Option<()> {
    pay_bytes(list_bytes(n))
}

/// Pay for a new map of `n` entries, beside the keys it does not share.
#[inline]
fn pay_map(n: usize) -> Option<()> {
    pay_bytes(map_bytes(n))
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

/// The bytes of `text` as a string of its own.
const fn text_bytes(text: &str) -> u64 {
    (text.len() as u64).saturating_add(COUNTS)
}

/// Pay for a new string of `len` bytes.
#[inline]
fn pay_string(len: usize) -> Option<()> {
    pay_bytes((len as u64).saturating_add(COUNTS))
}

/// The size of `entries` written out in full, beside `bytes`: the bytes of each
/// name, and what each value would take if it shared nothing, a string its bytes,
/// a list its slots, a map its entries, and what each of them holds; any other
/// value takes nothing beside its slot. A name counts at its length wherever it
/// is written: that of a field, and that of an entry of a map at any depth. An
/// element of a list has none ([`unnamed`]). Each value nests at most `levels`
/// lists and maps deep. `pay` hears of the elements and entries of a list or a
/// map, before they are visited, and of the bytes of a name and of a string, and
/// may refuse. `Err` as soon as the sum passes `limit` ([`Cut::Input`]), when
/// `pay` refuses ([`Cut::Steps`]), or when a value nests deeper
/// ([`Cut::Nesting`]).
///
/// What two slots share is counted, and visited, for each: `[x, x]`, forty
/// times over, is forty lists of two slots and 2^40 elements. Each one visited
/// adds to the sum, so the walk ends at `limit` whatever the value shares.
fn full_size<'v>(
    entries: impl Iterator<Item = (&'v str, &'v Value)>,
    mut bytes: u64,
    levels: usize,
    limit: u64,
    pay: &mut impl FnMut(usize, usize) -> bool,
) -> Result<u64, Cut> {
    for (name, value) in entries {
        bytes = bytes.saturating_add(name.len() as u64);
        if bytes > limit {
            return Err(Cut::Input);
        }
        if !name.is_empty() && !pay(0, name.len()) {
            return Err(Cut::Steps);
        }
        let room = limit - bytes;
        bytes = bytes.saturating_add(match value {
            Value::Str(s) if !pay(0, s.len()) => return Err(Cut::Steps),
            Value::Str(s) => text_bytes(s),
            Value::Array(items) => {
                let own = list_bytes(items.len());
                full_size_in(items.iter().map(unnamed), own, levels, room, pay)?
            }
            Value::Map(entries) => {
                let own = map_bytes(entries.len());
                full_size_in(entries.iter().map(named), own, levels, room, pay)?
            }
            _ => 0,
        });
    }
    if bytes > limit {
        Err(Cut::Input)
    } else {
        Ok(bytes)
    }
}

/// [`full_size`] for a list or a map of `own` bytes, and the `entries` it
/// holds, nested at most `levels - 1` deep.
fn full_size_in<'v>(
    entries: impl ExactSizeIterator<Item = (&'v str, &'v Value)>,
    own: u64,
    levels: usize,
    limit: u64,
    pay: &mut impl FnMut(usize, usize) -> bool,
) -> Result<u64, Cut> {
    if levels == 0 {
        return Err(Cut::Nesting);
    }
    if own > limit {
        return Err(Cut::Input);
    }
    if !pay(entries.len(), 0) {
        return Err(Cut::Steps);
    }
    full_size(entries, own, levels - 1, limit, pay)
}

/// An entry of a map, or a field of an event, as [`full_size`] reads it.
fn named<'v>((name, value): (&'v Arc<str>, &'v Value)) -> (&'v str, &'v Value) {
    (name, value)
}

/// An element of a list, as [`full_size`] reads it.
const fn unnamed(value: &Value) -> (&str, &Value) {
    ("", value)
}

/// The value `run` computes, which the evaluation gives: to a variable, to an
/// aggregate, or to the host that calls it. A list or a map shares what it
/// holds, and what takes it goes through it whole: a snapshot, a line of
/// output, a count of distinct values. So it is at most the bytes of an
/// evaluation, written out in full (see [`full_size`]), and the evaluation
/// takes at least a step for each element in it and for each 256 bytes of a
/// string or of a name, those it took to compute it among them. Cut otherwise.
fn given(run: impl FnOnce() -> Option<Value>) -> Option<Value> {
    let before = budget::steps_left();
    let value = run()?;
    if !matches!(value, Value::Array(_) | Value::Map(_)) {
        return Some(value);
    }
    let mut taken = before.saturating_sub(budget::steps_left());
    let pay = &mut |items: usize, text: usize| {
        let steps = (items as u64).saturating_add((text / WALK) as u64);
        let more = steps.saturating_sub(taken);
        taken = taken.saturating_sub(steps);
        more == 0 || pay_steps(more).is_some()
    };
    let limit = budget::limit().bytes().min(budget::input_bytes());
    match full_size(
        std::iter::once(unnamed(&value)),
        0,
        MAX_VALUE_DEPTH,
        limit,
        pay,
    ) {
        Ok(_) => return Some(value),
        // `pay_steps` cut the evaluation already.
        Err(Cut::Steps) => {}
        Err(Cut::Input) => cut(Cut::Bytes),
        Err(reason) => cut(reason),
    }
    None
}

/// Whether `value` nests at most `levels` lists and maps deep, walking it
/// no deeper than that: a step for each element of a list and each entry
/// of a map, paid before they are visited. `None`, and the evaluation cut,
/// when the steps run out.
fn nests_at_most(value: &Value, levels: usize) -> Option<bool> {
    fn all<'v>(items: impl Iterator<Item = &'v Value>, levels: usize) -> Option<bool> {
        // A scalar nests nothing: only the lists and maps are visited.
        for item in items.filter(|item| matches!(item, Value::Array(_) | Value::Map(_))) {
            if !nests_at_most(item, levels)? {
                return Some(false);
            }
        }
        Some(true)
    }
    let len = match value {
        Value::Array(items) => items.len(),
        Value::Map(entries) => entries.len(),
        _ => return Some(true),
    };
    if levels == 0 {
        return Some(false);
    }
    pay_steps(len as u64)?;
    match value {
        Value::Array(items) => all(items.iter(), levels - 1),
        Value::Map(entries) => all(entries.values(), levels - 1),
        _ => Some(true),
    }
}

/// Check that `value` nests at most `levels` lists and maps deep
/// ([`nests_at_most`]): the evaluation is cut otherwise.
fn nests_within(value: &Value, levels: usize) -> Option<()> {
    if nests_at_most(value, levels)? {
        Some(())
    } else {
        cut(Cut::Nesting);
        None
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

/// A name, as an expression reads it: a binding, else what the event
/// answers for it ([`read`]). Borrowed where it is held. A step for each
/// 256 bytes of the name it hashes.
#[inline]
fn lookup<'a>(
    name: &str,
    event: &'a Event,
    bindings: &'a FxHashMap<String, Value>,
) -> Option<Cow<'a, Value>> {
    pay_walk(name.len())?;
    match bindings.get(name) {
        Some(value) => Some(Cow::Borrowed(value)),
        None => read(event, name),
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

/// The bindings `expr` may read: what a lambda or a block evaluates with,
/// beside its own names (`own`). The names it reads are found in one walk
/// of it: a step for each node walked, for each of its own names and for
/// each 256 bytes of the names looked up.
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
            local.insert(name.to_string(), value.clone());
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
        let args = args.iter().map(Cow::Borrowed);
        given(|| call_user_function_inner(func, args, event, ctx, functions))
    })
}

/// A call of `func`: a step, and one for each parameter and each 256 bytes
/// of their names; a level; then its body, which reads the program as it is
/// written ([`SequenceContext::as_written`]).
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
    on_enough_stack(|| call_body(func, args, event, ctx.written(), functions))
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
        let value = as_declared(val.into_owned(), Some(ty))?;
        bindings.insert(param_name.clone(), value);
    }

    // Execute function body
    let (result, last_value) = eval_stmts_inner(&func.body, event, ctx, functions, &mut bindings);

    // Return value from explicit return or last expression, held here alone:
    // what its type changes in it changes in place.
    let value = match result {
        StmtResult::Return(v) => {
            drop(last_value);
            v
        }
        _ => last_value,
    };
    drop(bindings);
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

/// What `event` answers for `name` ([`Event::read`]), but for an event the
/// engine makes up, which answers neither for its type nor for its time.
///
/// `timestamp` is the clock `.within()`, windows and timers use. One clock: a
/// field of that name the event carries is shadowed. The decoder takes such a
/// field as the event's time when no `@timestamp` comes before it, and a
/// timer's event carries its deadline in it, so the two agree but where an
/// event carries a second time of its own.
#[inline]
fn read<'a>(event: &'a Event, name: &str) -> Option<Cow<'a, Value>> {
    if every_event_has(name) && made_up(&event.event_type) {
        return event.get(name).map(Cow::Borrowed);
    }
    event.read(name)
}

/// Whether `ty` is the type of an event the engine makes up to evaluate an
/// expression that has no event of its own (a `.pattern()` matcher, a
/// variable's value): no program names it, and its time is the wall clock's,
/// so the event answers for neither.
fn made_up(ty: &str) -> bool {
    matches!(ty, "" | "__init__" | "__assign__")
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

/// A value as text, as `to_string` gives it: a string as it is, itself; any
/// other as [`write_text`] writes it, paid for before it is allocated. The
/// text of a list or a map is paid for as it is written ([`PaidText`]), that
/// of anything else at its length, a few hundred bytes at most (a time at the
/// 38 bytes it is written into). `None`, and the evaluation cut, when the
/// budget runs out.
fn text_of(value: &Value) -> Option<Value> {
    match value {
        Value::Str(_) => Some(value.clone()),
        Value::Array(_) | Value::Map(_) => {
            Value::written(|text| write_text(value, &mut PaidText::new(text)))
        }
        scalar => Value::written(|text| {
            write_text(scalar, text)?;
            pay_walk(text.len())?;
            pay_string(match scalar {
                Value::Timestamp(_) => TIME_TEXT,
                _ => text.len(),
            })
        }),
    }
}

/// Write `value` as `to_string` and `join` do: a string as it is, not quoted;
/// a duration in the largest unit that divides it (`90s`, not `1m`); a time
/// with its fraction of a second when it has one; a number, a boolean, null,
/// a list and a map as `Display` writes them.
fn write_text(value: &Value, out: &mut impl std::fmt::Write) -> Option<()> {
    match value {
        Value::Str(s) => out.write_str(s),
        Value::Duration(ns) => {
            let text = varpulis_core::validate::args::DurationText(*ns);
            write!(out, "{text}")
        }
        Value::Timestamp(ns) => {
            let time = chrono::DateTime::<chrono::Utc>::from_timestamp_nanos(*ns);
            out.write_str(&time.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true))
        }
        other => {
            writable(other)?;
            write!(out, "{other}")
        }
    }
    .ok()
}

/// A text that pays for what it takes before taking it: a step for each
/// 256 bytes written to it, and each allocation it makes as it grows, to
/// twice its room or to what it needs. The room it starts with is not
/// counted, whatever it is: it pays as one that starts with none.
struct PaidText<'t> {
    text: &'t mut String,
    /// The room it has paid for.
    room: usize,
}

impl<'t> PaidText<'t> {
    fn new(text: &'t mut String) -> Self {
        Self { text, room: 0 }
    }

    /// Make room for `more` bytes after the text and `keep` after those, paid
    /// for before it is taken. `None`, and the evaluation cut, when the bytes
    /// run out.
    #[inline]
    fn grow(&mut self, more: usize, keep: usize) -> Option<()> {
        let needed = self.text.len().saturating_add(more).saturating_add(keep);
        if needed > self.room {
            self.room = needed.max(self.room.saturating_mul(2)).max(TEXT_ROOM);
            pay_bytes((self.room as u64).saturating_add(ALLOC))?;
            self.text.reserve_exact(self.room - self.text.len());
        }
        Some(())
    }
}

impl std::fmt::Write for PaidText<'_> {
    fn write_str(&mut self, piece: &str) -> std::fmt::Result {
        pay_steps(walked(self.text.len(), piece.len())).ok_or(std::fmt::Error)?;
        self.grow(piece.len(), 0).ok_or(std::fmt::Error)?;
        self.text.push_str(piece);
        Ok(())
    }
}

/// `piece` of `text`, as a value: `text` itself when it is the whole of it,
/// else a new one, paid for.
fn piece_of(text: &Arc<str>, piece: &str) -> Option<Value> {
    if piece.len() == text.len() {
        return Some(Value::Str(Arc::clone(text)));
    }
    pay_string(piece.len())?;
    Some(Value::str(piece))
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
/// [`varpulis_core::event_time::as_output`] leaves it out. Nothing is
/// copied.
struct OutputFields<'e>(&'e Event);

impl std::fmt::Debug for OutputFields<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use varpulis_core::event_time::TIME_UNREADABLE_FIELD;
        f.debug_map()
            .entries(self.0.data.iter().filter(|(key, value)| {
                &***key != TIME_UNREADABLE_FIELD || matches!(value, Value::Bool(true))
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

/// A piece of an alert's template: its own text, or what a name in braces
/// reads.
enum Piece<'t, 'e> {
    Text(&'t str),
    Read(Cow<'e, Value>),
}

/// Run `each` on the pieces of `template`, in order: what each `{name}` with
/// a value on the event reads, everything else as the template's text. A name
/// reads what it reads in an expression, `a.x` included ([`Event::path`]), or
/// the field that has all of it for a name, `J.Order.id`. The template is
/// read once: a `}` found is not looked for again. With `paid`, a step for
/// each `{` and each 256 bytes of the names looked up.
fn template_pieces<'t, 'e>(
    template: &'t str,
    event: &'e Event,
    ctx: &SequenceContext,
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
        let mut names = name.split('.').peekable();
        if name.contains('.') {
            names.next_if(|first| ctx.names_the_event(first));
        }
        let read = event.path(names);
        match read.or_else(|| event.get(name).map(Cow::Borrowed)) {
            Some(value) => {
                each(Piece::Read(value))?;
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
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
    bindings: &FxHashMap<String, Value>,
    into: &mut Event,
) -> Option<()> {
    let held = budget::input_bytes();
    let inherited = into.data.len();
    let evaluated = evaluation(None, || {
        pay_event(&into.event_type, fields.iter().map(|(name, _)| &**name))?;
        let mut left_out = 0;
        for (name, expr) in fields {
            match eval_inner(expr, event, ctx, functions, bindings) {
                Some(value) => {
                    into.data.insert(Arc::clone(name), value);
                }
                None if is_cut() => return None,
                None => left_out += 1,
            }
        }
        hold_made(into, inherited)?;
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
/// stream's name, the event's type and its fields in their output form
/// ([`OutputFields`]) as `{:?}` writes them.
///
/// The line is one text, paid for as it grows, as `to_string` pays for its
/// own: each value's text is measured, then written into it. It keeps room,
/// paid with it, for `null` in place of each value still to write. When
/// the evaluation is cut, the value it was on reads `null`, and so does
/// each value after it, written in that room, and the cut counts once in
/// [`calls_cut`]. The line takes no more than the evaluation's bytes,
/// unless they cannot hold the line with a `null` for each value: that line
/// is written all the same.
pub(crate) fn print_line(
    exprs: &[Expr],
    stream_name: &str,
    event: &Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
) -> String {
    let names = FxHashMap::default();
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
        let mut line = PaidText {
            text: &mut line,
            room: least,
        };
        if exprs.is_empty() {
            pay_walk(head)?;
            write_head(line.text, stream_name, event);
            end = line.text.len();
            event.data.values().try_for_each(writable)?;
            let fields = OutputFields(event);
            let len = written_len(format_args!("{fields:?}"))?;
            line.grow(len, 0)?;
            write!(line.text, "{fields:?}").ok()?;
            (whole, end) = (1, line.text.len());
            return Some(());
        }
        for (i, expr) in exprs.iter().enumerate() {
            let value = eval_inner(expr, event, ctx, functions, &names);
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
            line.grow(space + len, (values - 1 - i) * NULL)?;
            if i > 0 {
                line.text.push(' ');
            }
            write!(line.text, "{text}").ok()?;
            (whole, end) = (i + 1, line.text.len());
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

/// The text `.log()` writes for `event`: the value of `data` as `Display`
/// writes it, but for [`OneLine`], nothing when it has none, or the event's
/// fields in their output form ([`OutputFields`]) as `{:?}` writes them when
/// no data is named. One evaluation pays for the text, as `to_string` pays
/// for its own. `None` when it was cut, which counts in [`calls_cut`].
pub(crate) fn log_text(
    event: &Event,
    data: Option<&Expr>,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
) -> Option<String> {
    let names = FxHashMap::default();
    evaluation(None, || {
        let Some(data) = data else {
            return debug_paid(event.data.values(), OutputFields(event));
        };
        match eval_ref(data, event, ctx, functions, &names) {
            Some(value) => display_paid(&value),
            None if is_cut() => None,
            None => Some(String::new()),
        }
    })
}

/// `value` as `Display` writes it, but for [`OneLine`], paid for as
/// [`text_of`] pays for a text: a list or a map walked first, a step for
/// each element and entry, then each allocation of its text as it grows;
/// anything else measured, then paid at its length.
fn display_paid(value: &Value) -> Option<String> {
    let text = OneLine(value);
    match value {
        Value::Array(_) | Value::Map(_) => {
            writable(value)?;
            let mut out = String::new();
            write!(PaidText::new(&mut out), "{text}").ok()?;
            Some(out)
        }
        _ => {
            let len = written_len(format_args!("{text}"))?;
            pay_string(len)?;
            let mut out = String::with_capacity(len);
            write!(out, "{text}").ok()?;
            Some(out)
        }
    }
}

/// `fields` as `{:?}` writes them, `values` being their values: each value
/// walked first, a step for each element and entry, then the text
/// measured, a step for each 256 bytes, and paid at its length.
fn debug_paid<'v>(
    mut values: impl Iterator<Item = &'v Value>,
    fields: impl std::fmt::Debug,
) -> Option<String> {
    values.try_for_each(writable)?;
    let len = written_len(format_args!("{fields:?}"))?;
    pay_steps(walked(0, len))?;
    pay_string(len)?;
    let mut text = String::with_capacity(len);
    write!(text, "{fields:?}").ok()?;
    Some(text)
}

/// An alert's message, built as an evaluation is, under its budget:
/// `template` with each `{name}` in it replaced by the text of what the name
/// reads ([`template_pieces`]), in one pass, or the event's fields in their
/// output form ([`OutputFields`]) when there is no template. A name with no
/// value on the event is left as written, and the text put in is not read
/// again.
///
/// The message is paid for before it is built: the template, and the text
/// put in for each `{name}`. A step for each 256 bytes of the template and
/// of the text put in, and for each `{`. `None` when it was cut, which
/// counts in [`calls_cut`].
pub(crate) fn alert_message(
    template: Option<&str>,
    event: &Event,
    ctx: &SequenceContext,
) -> Option<String> {
    let ctx = ctx.written();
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
        template_pieces(template, event, ctx, true, |piece| {
            if let Piece::Read(value) = piece {
                let text = match &*value {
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
        template_pieces(template, event, ctx, false, |piece| {
            match piece {
                Piece::Text(text) => message.push_str(text),
                Piece::Read(value) => write!(message, "{value}").ok()?,
            }
            Some(())
        })?;
        Some(message)
    })
}

/// The topic a `.to()` computes for `event`: the text of what a name reads
/// of it ([`Value::key_text`]), or its parts joined, each of them a string.
/// `None` when a part has no such text, which `without_topic` counts, and
/// when the evaluation was cut, which counts in [`calls_cut`].
///
/// A step for each part, each name of a path, and each 256 bytes of the names
/// and of the text. The text is held until the input event is done, so its
/// bytes come off that event's too.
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
    if let [part @ (TopicPart::Name(_) | TopicPart::Path(_))] = parts {
        let value = topic_part(part, event)?;
        let text = value.key_text()?;
        hold_text(text.len())?;
        return Some(text.into());
    }
    let mut texts: Vec<Cow<'_, str>> = Vec::with_capacity(parts.len());
    for part in parts {
        texts.push(match part {
            TopicPart::Text(text) => Cow::Borrowed(&**text),
            part => match topic_part(part, event)? {
                Cow::Borrowed(Value::Str(text)) => Cow::Borrowed(&**text),
                Cow::Owned(Value::Str(text)) => {
                    pay_string(text.len())?;
                    Cow::Owned(text.to_string())
                }
                _ => return None,
            },
        });
    }
    hold_text(texts.iter().map(|text| text.len()).sum())?;
    Some(texts.concat().into())
}

/// What a name or a path of a topic reads of `event`, as an expression reads
/// it once the alias of the source is resolved (`at_load`).
fn topic_part<'e>(part: &TopicPart, event: &'e Event) -> Option<Cow<'e, Value>> {
    match part {
        TopicPart::Text(_) => None,
        TopicPart::Name(name) => {
            pay_walk(name.len())?;
            read(event, name)
        }
        TopicPart::Path(names) => {
            for name in names {
                pay_steps(1)?;
                pay_walk(name.len())?;
            }
            let each = names.iter().map(|name| &**name);
            match &**names {
                // `m.o.x`, written `m.o..x` where `m.o` is an event.
                [of, name, alone, ..] if alone.is_empty() => {
                    event.path_in([of, name], each.skip(3))
                }
                _ => event.path(each),
            }
        }
    }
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
const UNIQUE_PER_ITEM: u64 = WORD + 1 + 5 * (2 * WORD + 1) / 2;

/// The first of each group of elements of `list` that `==` holds between, in
/// their order: an element is kept when no element kept before it is equal
/// to it. A step per element, with what hashing it takes, and a step per
/// element kept before it with the same hash that it is compared with. Its
/// tables are paid for before they are allocated.
fn unique(mut list: Value) -> Option<Value> {
    /// No element kept before with the same hash.
    const NONE: usize = usize::MAX;
    let Value::Array(items) = &list else {
        return None;
    };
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
    if keep.contains(&false) {
        let mut kept = keep.into_iter();
        own_items(&mut list, 0)?.retain(|_| kept.next().unwrap_or(false));
    }
    Some(list)
}

/// 10 to the `n`, for the `n` decimals `round(x, n)` keeps: exact, each.
const POWERS_OF_TEN: [f64; 16] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15,
];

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
/// before building it. What it gives of an argument is shared with it; a list
/// or a map it changes is changed in place when nothing else holds it, and
/// copied first otherwise.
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
            let decimals = usize::try_from(b?.as_exact_int()?).ok()?;
            let scale = POWERS_OF_TEN.get(decimals)?;
            let x = match a? {
                Value::Int(n) => *n as f64,
                Value::Float(f) => *f,
                _ => return None,
            };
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
        "log" => a.and_then(|v| number_to_float(v, math::log)),
        "log10" => a.and_then(|v| number_to_float(v, math::log10)),
        "exp" => a.and_then(|v| number_to_float(v, math::exp)),
        "sin" => a.and_then(|v| number_to_float(v, math::sin)),
        "cos" => a.and_then(|v| number_to_float(v, math::cos)),
        "tan" => a.and_then(|v| number_to_float(v, math::tan)),
        // Of two numbers, -0.0 below 0.0. A NaN has no order, so neither has
        // a least or a greatest with it: `f64::min` answered the other
        // number.
        "min" if args.len() == 2 => match (a?, b?) {
            (Value::Int(x), Value::Int(y)) => Some(Value::Int(*x.min(y))),
            (x, y) => {
                let (x, y) = (finite_order(x)?, finite_order(y)?);
                finite(simd::least(x, y))
            }
        },
        "max" if args.len() == 2 => match (a?, b?) {
            (Value::Int(x), Value::Int(y)) => Some(Value::Int(*x.max(y))),
            (x, y) => {
                let (x, y) = (finite_order(x)?, finite_order(y)?);
                finite(simd::greatest(x, y))
            }
        },

        // Of an array of numbers: its least and greatest, as a float; no
        // value for an empty list or one that holds anything else.
        "min" if args.len() == 1 => finite(simd::min_f64(&some_array_numbers(a?)?)?),
        "max" if args.len() == 1 => finite(simd::max_f64(&some_array_numbers(a?)?)?),
        // The population variance of an array of numbers: none when a sum
        // it takes is past the floats.
        "variance" => {
            let nums = some_array_numbers(a?)?;
            let n = nums.len() as f64;
            let mean = nums.iter().sum::<f64>() / n;
            let square = |x: &f64| (x - mean) * (x - mean);
            finite(nums.iter().map(square).sum::<f64>() / n)
        }

        // Array/Collection functions
        "count" => a.and_then(|v| match v {
            Value::Array(items) => Some(Value::Int(items.len() as i64)),
            _ => None,
        }),
        // One level: `[1, [2, 3]]` is `[1, 2, 3]`.
        "flatten" => flatten(a?),
        // Each element with the next: `[a, b, c]` is `[[a, b], [b, c]]`.
        "sliding_pairs" => match a? {
            Value::Array(items) => {
                let pairs = items.len().saturating_sub(1);
                pay_steps(items.len() as u64)?;
                // A slot for each pair, and each pair a list of two.
                pay_list(pairs)?;
                pay_bytes((pairs as u64).saturating_mul(list_bytes(2)))?;
                let mut out = Vec::with_capacity(pairs);
                for pair in items.windows(2) {
                    for item in pair {
                        fits_inside(item, 2)?;
                    }
                    out.push(Value::array(pair.to_vec()));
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
        "first" => match a? {
            Value::Array(items) => items.first().cloned(),
            _ => None,
        },
        "last" => match a? {
            Value::Array(items) => items.last().cloned(),
            _ => None,
        },
        // A list that something else holds is copied with room for the new
        // element; one held by nothing else that has no room left grows to
        // twice its length, and pays for the new allocation.
        "push" if args.len() == 2 => {
            let mut args = args.into_iter();
            let (list, item) = (args.next()?, args.next()?);
            if !matches!(&*list, Value::Array(_)) {
                return None;
            }
            let item = held(item)?;
            let mut list = list.into_owned();
            let items = own_items(&mut list, 1)?;
            if items.len() == items.capacity() {
                let room = items.len().saturating_mul(2).max(4);
                pay_list(room)?;
                items.reserve_exact(room - items.len());
            }
            items.push(item);
            Some(list)
        }
        "pop" => {
            let mut list = args.into_iter().next()?.into_owned();
            let Value::Array(items) = &mut list else {
                return None;
            };
            if let Some(items) = Arc::get_mut(items) {
                items.pop()?;
                return Some(list);
            }
            let (_, rest) = items.split_last()?;
            Some(Value::array(copy_items(rest, 0)?))
        }
        "reverse" => {
            let value = args.into_iter().next()?;
            if let Value::Str(s) = &*value {
                pay_walk(s.len())?;
                pay_string(s.len())?;
                return Value::written(|text| {
                    text.reserve(s.len());
                    text.extend(s.chars().rev());
                    Some(())
                });
            }
            let mut list = value.into_owned();
            let items = own_items(&mut list, 0)?;
            pay_steps(items.len() as u64)?;
            items.reverse();
            Some(list)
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
            let mut list = list.into_owned();
            let items = own_items(&mut list, 0)?;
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
            Some(list)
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
                pay_items(m.len(), 0)?;
                Some(Value::array(m.keys().cloned().map(Value::Str).collect()))
            }
            _ => None,
        },
        "values" => match a? {
            Value::Map(m) => {
                pay_items(m.len(), 0)?;
                Some(Value::array(m.values().cloned().collect()))
            }
            _ => None,
        },
        "get" if args.len() == 2 => match (a?, b?) {
            // As an index: below 0 from the end, none outside the list.
            (Value::Array(items), key) => {
                Some(items[position(key.as_exact_int()?, items.len())?].clone())
            }
            (Value::Map(entries), Value::Str(key)) => {
                pay_walk(key.len())?;
                entries.get(&**key).cloned()
            }
            _ => None,
        },
        "set" if args.len() == 3 => {
            let mut args = args.into_iter();
            let (container, key, val) = (args.next()?, args.next()?, args.next()?);
            match (&*container, &*key) {
                // As an index: below 0 from the end. A position outside the
                // list has no value.
                (Value::Array(items), key) => {
                    let at = position(key.as_exact_int()?, items.len())?;
                    let mut list = container.into_owned();
                    own_items(&mut list, 0)?[at] = held(val)?;
                    Some(list)
                }
                // A key the map holds takes the new value in place; a new
                // one needs room for its entry.
                (Value::Map(entries), Value::Str(key)) => {
                    pay_walk(key.len())?;
                    let room = usize::from(!entries.contains_key(&**key));
                    let val = held(val)?;
                    let mut map = container.into_owned();
                    own_entries(&mut map, room)?.insert(Arc::clone(key), val);
                    Some(map)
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
        "to_string" => text_of(a?),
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
                piece_of(s, s.trim())
            }
            _ => None,
        },
        // The other case of an ASCII string is its length, and is written
        // where it stays. Another is measured first, character by character.
        "lower" | "lowercase" | "upper" | "uppercase" => match a? {
            Value::Str(s) => {
                let lower = func_name.starts_with("lower");
                pay_walk(s.len())?;
                if s.is_ascii() {
                    pay_string(s.len())?;
                    let mut text = Arc::clone(s);
                    if lower {
                        Arc::make_mut(&mut text).make_ascii_lowercase();
                    } else {
                        Arc::make_mut(&mut text).make_ascii_uppercase();
                    }
                    return Some(Value::Str(text));
                }
                pay_walk(s.len())?;
                let bytes = |c: char| {
                    if lower {
                        c.to_lowercase().map(char::len_utf8).sum::<usize>()
                    } else {
                        c.to_uppercase().map(char::len_utf8).sum::<usize>()
                    }
                };
                let len = s.chars().map(bytes).fold(0, usize::saturating_add);
                // It is written in a string that starts at the length of `s`
                // and doubles.
                let mut room = s.len();
                pay_string(room)?;
                while room < len {
                    room = room.saturating_mul(2);
                    pay_string(room)?;
                }
                Some(Value::from(if lower {
                    s.to_lowercase()
                } else {
                    s.to_uppercase()
                }))
            }
            _ => None,
        },
        // Each search walks the separator, then the string: both are paid
        // for each of the two searches, and a step for each part.
        "split" if args.len() == 2 => match (a?, b?) {
            (Value::Str(s), Value::Str(sep)) => {
                let whole = || Value::array(vec![Value::Str(s.clone())]);
                // A separator longer than the string is not in it.
                if sep.len() > s.len() {
                    pay_list(1)?;
                    return Some(whole());
                }
                let walk = s.len().saturating_add(sep.len());
                pay_walk(walk)?;
                let parts = s.split(&**sep).count();
                pay_items(parts, 0)?;
                if parts == 1 {
                    return Some(whole());
                }
                let counts = (parts as u64).saturating_mul(COUNTS);
                pay_bytes((s.len() as u64).saturating_add(counts))?;
                pay_walk(walk)?;
                let mut out = Vec::with_capacity(parts);
                out.extend(s.split(&**sep).map(Value::str));
                Some(Value::array(out))
            }
            _ => None,
        },
        "join" if args.len() == 2 => match (a?, b?) {
            (Value::Array(items), Value::Str(sep)) => {
                pay_steps(items.len() as u64)?;
                Value::written(|text| {
                    let mut joined = PaidText::new(text);
                    for (i, item) in items.iter().enumerate() {
                        if i > 0 {
                            joined.write_str(sep).ok()?;
                        }
                        write_text(item, &mut joined)?;
                    }
                    Some(())
                })
            }
            _ => None,
        },
        // As `split`: each of the two searches pays for the pattern and the
        // string it walks, and a step for each match.
        "replace" if args.len() == 3 => match (a?, b?, c?) {
            (Value::Str(s), Value::Str(from), Value::Str(to)) => {
                // A pattern longer than the string is not in it.
                if from.len() > s.len() {
                    return Some(Value::Str(s.clone()));
                }
                let walk = s.len().saturating_add(from.len());
                pay_walk(walk)?;
                let found = s.matches(&**from).count() as u64;
                if found == 0 {
                    return Some(Value::Str(s.clone()));
                }
                pay_steps(found)?;
                let len = (s.len() as u64)
                    .saturating_sub(found.saturating_mul(from.len() as u64))
                    .saturating_add(found.saturating_mul(to.len() as u64));
                pay_bytes(len.saturating_add(COUNTS))?;
                let len = allocatable(len)?;
                // A step for each 256 bytes put in.
                pay_walk(len)?;
                pay_walk(walk)?;
                Value::written(|text| {
                    text.reserve(len);
                    let mut last = 0;
                    for (at, piece) in s.match_indices(&**from) {
                        text.push_str(&s[last..at]);
                        text.push_str(to);
                        last = at + piece.len();
                    }
                    text.push_str(&s[last..]);
                    Some(())
                })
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
            (Value::Str(s), Value::Str(pattern)) => regex::is_match(s, pattern).map(Value::Bool),
            _ => None,
        },
        "substring" if args.len() >= 2 => match a? {
            Value::Str(s) => {
                // Below 0, past every string.
                let at = |i: i64| usize::try_from(i).unwrap_or(usize::MAX);
                let start = at(b?.as_exact_int()?);
                pay_walk(s.len())?;
                let chars = s.chars().count();
                // In characters, as `start`: the default end was the byte
                // length, past the last character of a non-ASCII string.
                let end = if args.len() >= 3 {
                    at(c?.as_exact_int()?)
                } else {
                    chars
                };
                if start > end || end > chars {
                    return None;
                }
                piece_of(s, char_slice(s, start, end))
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
            Some(Value::str(name))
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
            .map(Cow::into_owned),
        "unique" => unique(args.into_iter().next()?.into_owned()),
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

/// A value that a list or a map being built is to hold, once [`fits_inside`]
/// has checked its depth: a step for each element and entry of the lists and
/// maps in it.
fn held(value: Cow<'_, Value>) -> Option<Value> {
    fits_inside(&value, 1)?;
    Some(value.into_owned())
}

/// Pay for a new list that takes `n` elements of another, with room for
/// `room` more: a step for each, and its slots.
fn pay_items(n: usize, room: usize) -> Option<()> {
    pay_steps(n as u64)?;
    pay_list(n.saturating_add(room))
}

/// `items` in a new list with room for `room` more elements, paid for.
fn copy_items(items: &[Value], room: usize) -> Option<Vec<Value>> {
    pay_items(items.len(), room)?;
    let mut copied = Vec::with_capacity(items.len().saturating_add(room));
    copied.extend_from_slice(items);
    Some(copied)
}

/// The elements of `list`, to change in place: those of a new list, with
/// room for `room` more, when something else holds them. `None` for
/// anything but a list, and when the budget runs out.
fn own_items(list: &mut Value, room: usize) -> Option<&mut Vec<Value>> {
    let Value::Array(items) = list else {
        return None;
    };
    if Arc::get_mut(items).is_none() {
        *items = Arc::new(copy_items(items, room)?);
    }
    Some(Arc::make_mut(items))
}

/// Pay for a new map that takes the `entries` of another, with room for
/// `room` more: a step for each, and for each 256 bytes of the keys, each
/// hashed again, and its bytes (its keys shared).
fn pay_entries(entries: &FxIndexMap<Arc<str>, Value>, room: usize) -> Option<()> {
    pay_steps(entries.len() as u64)?;
    let keys = entries.keys().map(|key| key.len());
    pay_walk(keys.fold(0, usize::saturating_add))?;
    pay_map(entries.len().saturating_add(room))
}

/// The entries of `map`, to change in place: those of a new map, paid for,
/// when something else holds them, or when it has no room for `room` more.
/// `None` for anything but a map, and when the budget runs out.
fn own_entries(map: &mut Value, room: usize) -> Option<&mut FxIndexMap<Arc<str>, Value>> {
    let Value::Map(entries) = map else {
        return None;
    };
    let len = entries.len().saturating_add(room);
    if Arc::get_mut(entries).is_none() || len > entries.capacity() {
        pay_entries(entries, room)?;
        let mut copied = IndexMap::with_capacity_and_hasher(len, FxBuildHasher);
        copied.extend(
            entries
                .iter()
                .map(|(key, value)| (key.clone(), value.clone())),
        );
        *entries = Arc::new(copied);
    }
    Some(Arc::make_mut(entries))
}

/// `flatten(list)`: one level, `[1, [2, 3]]` is `[1, 2, 3]`. A step for each
/// element and each element of a list in it.
fn flatten(list: &Value) -> Option<Value> {
    let Value::Array(items) = list else {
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
    pay_items(len, 0)?;
    let mut flat = Vec::with_capacity(len);
    for item in items.iter() {
        match item {
            Value::Array(inner) => flat.extend_from_slice(inner),
            other => flat.push(other.clone()),
        }
    }
    Some(Value::array(flat))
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
            let Value::Array(items) = &*receiver else {
                return None;
            };
            let lambda = Lambda {
                params,
                body,
                event,
                ctx,
                functions,
            };
            if method == "filter" {
                lambda.filter(items, bindings)
            } else {
                lambda.map(items, bindings)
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
    ctx: &'e SequenceContext<'e>,
    functions: &'e FxHashMap<String, UserFunction>,
}

impl Lambda<'_> {
    /// The parameter an element is bound to: `x` when the lambda names none.
    fn param(&self) -> &str {
        self.params.first().map_or("x", String::as_str)
    }

    /// What the body reads beside its parameters: the bindings it names.
    fn scope(&self, bindings: &FxHashMap<String, Value>) -> Option<FxHashMap<String, Value>> {
        let mut own: Vec<&str> = self.params.iter().map(String::as_str).collect();
        own.push(self.param());
        mentioned_bindings(self.body, bindings, &own)
    }

    /// Run `each` on every element of `items`. A step per element, and one
    /// more for each 256 bytes of the parameters' names it binds.
    fn each(&self, items: &[Value], mut each: impl FnMut(&Value) -> Option<()>) -> Option<()> {
        let names = self
            .params
            .iter()
            .map(String::len)
            .fold(0, usize::saturating_add);
        let per_element = 1u64.saturating_add((names / WALK) as u64);
        for item in items {
            pay_steps(per_element)?;
            each(item)?;
        }
        Some(())
    }

    /// `list.filter(x => condition)`: the elements the condition holds for,
    /// in their order.
    fn filter(&self, items: &[Value], bindings: &FxHashMap<String, Value>) -> Option<Value> {
        let param = self.param();
        let mut local = self.scope(bindings)?;
        pay_list(items.len())?;
        let mut kept = Vec::with_capacity(items.len());
        // An element the condition cannot judge leaves the whole list
        // without a value: the list is computed from all of its input, or
        // has none.
        self.each(items, |item| {
            bind(&mut local, param, item);
            let holds =
                eval_ref(self.body, self.event, self.ctx, self.functions, &local)?.as_bool()?;
            if holds {
                kept.push(item.clone());
            }
            Some(())
        })?;
        Some(Value::array(kept))
    }

    /// `list.map(x => value)`: the value for each element, in their order.
    fn map(&self, items: &[Value], bindings: &FxHashMap<String, Value>) -> Option<Value> {
        let param = self.param();
        let mut local = self.scope(bindings)?;
        pay_list(items.len())?;
        let mut mapped = Vec::with_capacity(items.len());
        // An element whose result has no value, or that is no pair for
        // `(a, b) => ...`, leaves the whole list without a value: a list
        // with that element left out would be computed from part of the
        // input.
        self.each(items, |item| {
            // `(a, b) => ...` takes a pair apart (`sliding_pairs()`).
            if let [first, second, ..] = self.params {
                let Value::Array(pair) = item else {
                    return None;
                };
                let [a, b] = &pair[..] else {
                    return None;
                };
                bind(&mut local, first, a);
                bind(&mut local, second, b);
            } else {
                bind(&mut local, param, item);
            }
            let value = eval_inner(self.body, self.event, self.ctx, self.functions, &local)?;
            fits_inside(&value, 1)?;
            mapped.push(value);
            Some(())
        })?;
        Some(Value::array(mapped))
    }
}

/// Bind `name` to `value` in `local`.
fn bind(local: &mut FxHashMap<String, Value>, name: &str, value: &Value) {
    match local.get_mut(name) {
        Some(slot) => slot.clone_from(value),
        None => {
            local.insert(name.to_string(), value.clone());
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
        given(|| eval_with_udfs_inner(expr, event, ctx, functions, bindings, udf_registry))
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
                    .map(Cow::into_owned)
                    .collect::<Vec<_>>();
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
    evaluation(None, || {
        given(|| eval_inner(expr, event, ctx, functions, bindings))
    })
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
    // the node that reads it: its value is shared.
    match expr {
        // Check bindings first, then event, then context
        Expr::Ident(name) => lookup(name, event, bindings).map(Cow::into_owned),
        Expr::Null => Some(Value::Null),
        Expr::Int(n) => Some(Value::Int(*n)),
        Expr::Float(f) => Some(Value::Float(*f)),
        Expr::Str(s) => Some(Value::Str(s.clone())),
        Expr::Bool(b) => Some(Value::Bool(*b)),
        Expr::Duration(ns) => Some(Value::Duration(*ns)),
        Expr::Constant(constant) => match constant.value() {
            Some(value) => Some(value.clone()),
            // One that holds a range is made each time.
            None => eval_inner(constant.literal(), event, ctx, functions, bindings),
        },

        // Array literal: [1, 2, 3]. An element with no value leaves the
        // list without one: dropping it moved every element after it.
        Expr::Array(items) => {
            pay_steps(1u64.saturating_add(items.len() as u64))?;
            pay_list(items.len())?;
            let mut values = Vec::with_capacity(items.len());
            for item in items {
                let value = eval_inner(item, event, ctx, functions, bindings)?;
                fits_inside(&value, 1)?;
                values.push(value);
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
            let counts = (entries.len() as u64).saturating_mul(COUNTS);
            pay_bytes((keys as u64).saturating_add(counts))?;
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

        // Index access: arr[0] or map["key"], or b[i] of a step
        Expr::Index {
            expr: container,
            index,
        } => {
            pay_steps(1)?;
            if let Some(taken) = steps::event_of(expr, event, ctx, functions, bindings) {
                return steps::map(taken?, MAX_VALUE_DEPTH - 1);
            }
            if is_made_by_entry(container) {
                let key = eval_ref(index, event, ctx, functions, bindings)?;
                return entry_alone(container, &key, event, ctx, functions, bindings);
            }
            let container_val = eval_ref(container, event, ctx, functions, bindings)?;
            let index_val = eval_ref(index, event, ctx, functions, bindings)?;

            match (&*container_val, &*index_val) {
                (Value::Array(arr), index) => {
                    Some(arr[position(index.as_exact_int()?, arr.len())?].clone())
                }
                (Value::Map(m), Value::Str(key)) => {
                    pay_walk(key.len())?;
                    m.get(&**key).cloned()
                }
                (Value::Str(s), index) => {
                    let idx = index.as_exact_int()?;
                    pay_walk(s.len())?;
                    let at = match usize::try_from(idx) {
                        Ok(at) => at,
                        Err(_) => position(idx, s.chars().count())?,
                    };
                    let c = s.chars().nth(at)?;
                    piece_of(s, c.encode_utf8(&mut [0; 4]))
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
                    if to - from == arr.len() {
                        return Some(Value::Array(Arc::clone(arr)));
                    }
                    Some(Value::array(copy_items(&arr[from..to], 0)?))
                }
                Value::Str(s) => {
                    pay_walk(s.len())?;
                    let (from, to) = slice_bounds(start_at, end_at, s.chars().count());
                    piece_of(s, char_slice(s, from, to))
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

        // An event, by its name alone, as the load writes it.
        Expr::Member { expr, member } if member.is_empty() => steps::whole(expr, event, ctx),
        Expr::Member {
            expr: object,
            member,
        } => member_of(object, member, event, ctx, functions, bindings),
        Expr::Call { func, args } => {
            pay_steps(1u64.saturating_add(args.len() as u64))?;
            if let Expr::Ident(func_name) = func.as_ref() {
                pay_walk(func_name.len())?;
                if let Some(taken) = steps::event_of(expr, event, ctx, functions, bindings) {
                    return steps::map(taken?, MAX_VALUE_DEPTH - 1);
                }
                if let Some(value) = steps::call(func_name, args, event, ctx, functions, bindings) {
                    return value;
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
            match right.literal() {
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
            // `port in 1..1024` compares with the two ends: it answers as
            // the list of the range does, and builds none.
            if matches!(op, BinOp::In | BinOp::NotIn)
                && matches!(right.literal(), Expr::Range { .. })
            {
                let ends = lazy_range(right, event, ctx, functions, bindings)??;
                let found = varpulis_core::arith::in_range(&left_val, ends);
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
        // The block reads the bindings it names. A `var` or a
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

/// The name of the event at hand that `expr` reads by the alias of its
/// source: `b` for `s.b`. `None` for anything else, for the event itself,
/// `s.` as the load writes `s` alone, and when the program binds `s`.
fn read_by_the_alias<'e>(
    expr: &'e Expr,
    ctx: &SequenceContext,
    bindings: &FxHashMap<String, Value>,
) -> Option<&'e str> {
    let alias = ctx.source.as_deref()?;
    match expr {
        Expr::Member { expr, member } | Expr::OptionalMember { expr, member } => {
            matches!(&**expr, Expr::Ident(name) if name == alias && !bindings.contains_key(alias))
                .then_some(member.as_str())
                .filter(|member| !member.is_empty())
        }
        _ => None,
    }
}

/// `object.member`. A name `object` is, in this order: one the program binds
/// (a parameter, a variable), an entry of whose map is read; the alias of the
/// stream's source, which names the event at hand; in the condition of a
/// step, an alias of the pattern, which reads the event a run holds under it,
/// and has no value before it holds one ([`SequenceContext::aliases`]); and
/// what the event at hand has under it, in the order of [`Event::member`]. A
/// binding, the source's alias or an alias of the pattern decides, whether it
/// has a `member` or not.
///
/// `s.b.x`, by the alias `s` of the source, is `b.x` of the event at hand.
/// `first(b).x`, `last(b).x` and `b[0].x` read that event of the step `b`, and
/// `m.b.x`, where `m.b` is an event, the event it names ([`steps::alone`]);
/// `m.b.LEN` is how many the step `b` of the match `m` took. In the condition of a
/// step, `B.x` by the name of the stream `B` that it reads its source through is read
/// of the event at hand as of one of the type `B` ([`steps::at_hand_by`]).
/// Any other object is evaluated, and an entry of its map is read. A step,
/// and one for each 256 bytes of the names looked up.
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
    let entry = |of: &Value| of.get(member).cloned();
    let name = if let Expr::Ident(name) = object {
        pay_walk(name.len())?;
        if let Some(value) = bindings.get(name) {
            return entry(value);
        }
        let at_hand = ctx.names_the_event(name).then_some(event);
        if let Some(whole) = at_hand.or_else(|| ctx.get(name)) {
            return read(whole, member).map(Cow::into_owned);
        }
        if ctx.is_alias(name) {
            return None;
        }
        name
    } else if let Some(name) = read_by_the_alias(object, ctx, bindings) {
        pay_walk(name.len())?;
        name
    } else if let Some(named) = steps::is_alone(object) {
        if let Some(name) = steps::at_hand_by(named) {
            pay_walk(name.len())?;
            return event.member_by::<true>(name, member).map(Cow::into_owned);
        }
        if member == "LEN" {
            if let Some(count) = steps::count_by_two_names(object, event, ctx, bindings) {
                return count;
            }
        }
        return read(steps::alone(named, event, ctx)?, member).map(Cow::into_owned);
    } else if let Some(taken) = steps::event_of(object, event, ctx, functions, bindings) {
        pay_steps(1)?;
        return read(taken?, member).map(Cow::into_owned);
    } else if is_made_by_entry(object) {
        return entry_alone(object, &Value::str(member), event, ctx, functions, bindings);
    } else {
        return entry(&eval_inner(object, event, ctx, functions, bindings)?);
    };
    event.member(name, member).map(Cow::into_owned)
}

/// Whether `of` is a list or a map of the program that holds a range: it is made
/// each time it is read, and an entry of it alone, by [`entry_alone`].
fn is_made_by_entry(of: &Expr) -> bool {
    match of {
        Expr::Constant(constant) => {
            constant.value().is_none() && !matches!(constant.literal(), Expr::Range { .. })
        }
        _ => false,
    }
}

/// `of[key]`, where `of` [`is_made_by_entry`]. A step for each key of a map.
fn entry_alone(
    of: &Expr,
    key: &Value,
    event: &Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
    bindings: &FxHashMap<String, Value>,
) -> Option<Value> {
    if let Expr::Map(entries) = of.literal() {
        pay_steps(entries.len() as u64)?;
    }
    let entry = varpulis_core::constant::at(of, key)?;
    eval_inner(entry, event, ctx, functions, bindings)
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
                map.insert("event_type".into(), Value::from(e.event_type.clone()));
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

/// [`pattern_events`], for an evaluation: it takes a step for each event and
/// for each of its fields. The maps are as large as the events, which the
/// window holds already.
fn paid_events(events: &[SharedEvent]) -> Option<Value> {
    let fields = events.iter().map(|event| event.data.len() as u64);
    pay_steps(fields.sum::<u64>().saturating_add(events.len() as u64))?;
    Some(pattern_events(events))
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
    evaluation(None, || {
        let events = match pattern_vars.get("events") {
            Some(events) => events.clone(),
            None => paid_events(events)?,
        };
        let (body, bindings) = pattern_scope(expr, events, pattern_vars);
        eval_expr_with_functions(body, &Event::new(""), ctx, functions, &bindings)
    })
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
    evaluation((false, false), || {
        let Some(events) = paid_events(events) else {
            return (false, false);
        };
        let (body, bindings) = pattern_scope(matcher, events, &FxHashMap::default());
        filter_verdict(
            body,
            &Event::new(""),
            SequenceContext::empty(),
            functions,
            &bindings,
        )
    })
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
        let ctx = SequenceContext {
            captured: Cow::Borrowed(captured),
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

    fn was_cut(&self) -> bool {
        budget::was_cut()
    }

    fn compare(&self, left: &Value, right: &Value, op: CompareOp, counted: bool) -> Option<bool> {
        walks::compare(left, right, op, counted)
    }

    fn hashes(&self, key: &Value) -> bool {
        walks::hashes(key)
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
/// The builtins are those `eval_builtin_function` evaluates
/// (`varpulis_core::validate::builtins::BUILTIN_FUNCTIONS`) and the
/// functions over the events a step took (`OVER_A_STEP`): none reads a
/// clock, a random source or any state, so two calls with the same
/// arguments give the same value. A method calls a builtin with its
/// receiver first, or `filter` and `map` with a lambda, whose body is walked
/// like the rest. Any other call, a function a host registers included, is
/// not one of them.
pub(super) fn calls_only_builtins(
    expr: &Expr,
    functions: &FxHashMap<String, UserFunction>,
) -> bool {
    use varpulis_core::ast::Arg;
    use varpulis_core::validate::builtins::{BUILTIN_FUNCTIONS, OVER_A_STEP};
    use varpulis_core::validate::match_conditions::{AS_IN_THE_FIELD, FIRST_READ};
    let walk = |e: &Expr| calls_only_builtins(e, functions);
    let builtin = |name: &str| {
        (BUILTIN_FUNCTIONS.contains(&name)
            || OVER_A_STEP.contains(&name)
            || [AS_IN_THE_FIELD, FIRST_READ].contains(&name))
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
        | Expr::Timestamp(_)
        | Expr::Constant(_) => true,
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
/// [`calls_cut`], as in a `.where()`.
pub(crate) struct ProgramExprEvaluator {
    functions: std::sync::Arc<FxHashMap<String, UserFunction>>,
    /// Those the pattern's steps bind.
    aliases: std::sync::Arc<[String]>,
    /// The streams that only filter, which a step asks for their answer.
    through: std::sync::Arc<through::Through>,
}

impl ProgramExprEvaluator {
    /// The evaluator of a pattern whose steps bind `aliases`, and read their
    /// sources `through` the streams they name.
    pub(super) const fn new(
        functions: std::sync::Arc<FxHashMap<String, UserFunction>>,
        aliases: std::sync::Arc<[String]>,
        through: std::sync::Arc<through::Through>,
    ) -> Self {
        Self {
            functions,
            aliases,
            through,
        }
    }

    /// The captured events as the evaluator reads them, where the run holds
    /// them.
    fn context<'a>(
        &'a self,
        captured: &'a rustc_hash::FxHashMap<String, varpulis_sase::SharedEvent>,
    ) -> SequenceContext<'a> {
        SequenceContext {
            captured: Cow::Borrowed(captured),
            aliases: &self.aliases,
            ..SequenceContext::default()
        }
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

    fn lets_through(&self, stream: usize, event: &Event) -> bool {
        self.through.lets_through(stream, event)
    }

    fn was_cut(&self) -> bool {
        budget::was_cut()
    }

    fn compare(&self, left: &Value, right: &Value, op: CompareOp, counted: bool) -> Option<bool> {
        walks::compare(left, right, op, counted)
    }

    fn hashes(&self, key: &Value) -> bool {
        walks::hashes(key)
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
    use std::iter::once;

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

    /// The elements [`unique`] keeps of `items`.
    fn kept_of(items: Vec<Value>) -> Option<Arc<Vec<Value>>> {
        match unique(Value::array(items))? {
            Value::Array(kept) => Some(kept),
            other => panic!("{other:?}"),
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
        let kept = kept_of(items).expect("within the budget");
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
    fn a_list_takes_a_value_nested_63_levels_and_no_deeper() {
        budget::refill();
        let mut deep = Value::array(vec![]);
        for _ in 2..MAX_VALUE_DEPTH {
            deep = Value::array(vec![deep]);
        }
        assert!(held(Cow::Borrowed(&deep)).is_some());
        assert!(held(Cow::Owned(Value::array(vec![deep]))).is_none());
        assert!(CUT.with(std::cell::Cell::get));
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
        assert!(kept_of(alike).is_none());
        CUT.with(|c| c.set(false));
        let apart: Vec<Value> = (0..200).map(Value::Int).collect();
        budget::refill();
        assert_eq!(kept_of(apart).map(|kept| kept.len()), Some(200));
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
        let alert =
            |template, event: &Event| alert_message(template, event, SequenceContext::empty());
        // The text of `a` holds `{b}`: put in as written, not read again. A
        // name the event does not carry, and a `{` closed by nothing, are
        // left as written.
        assert_eq!(
            alert(Some("seen {a} then {b}, {n} {c} {"), &event).as_deref(),
            Some("seen \"{b}\" then \"x\", 2 {c} {")
        );
        assert_eq!(alert(Some("plain"), &event).as_deref(), Some("plain"));
        // Without a template, the fields as `{:?}` writes them, in their
        // output form: the reserved time field only when it says `true`.
        use varpulis_core::event_time::{as_output, TIME_UNREADABLE_FIELD};
        for said in [false, true] {
            let stamped = event.clone().with_field(TIME_UNREADABLE_FIELD, said);
            let mut shown = stamped.clone();
            as_output(&mut shown);
            assert_eq!(shown.data.len(), 3 + usize::from(said));
            let expected = format!("{:?}", shown.data);
            assert_eq!(alert(None, &stamped), Some(expected));
        }
    }

    /// A name in braces reads what an expression reads by it: the time and
    /// the type of the event, a step's, what is inside a map, and the event
    /// itself by the alias `s` of its source.
    #[test]
    fn an_alert_message_reads_a_name_as_an_expression_does() {
        let at = |ms| chrono::DateTime::from_timestamp_millis(ms).unwrap();
        let mut taken = varpulis_core::parts::Part::step("b".into());
        for v in [7i64, 8] {
            let event = Event::new_at("B", at(v * 1000)).with_field("v", v);
            taken.take(Arc::new(event), false);
        }
        let mut inside = varpulis_core::value::FxIndexMap::default();
        inside.insert("city".into(), Value::str("Lyon"));
        let mut meta = varpulis_core::value::FxIndexMap::default();
        meta.insert("site".into(), Value::map(inside));
        let event = Event::new_at("S", at(9000))
            .with_field("meta", Value::map(meta))
            .with_field("J.Order.id", 3i64)
            .made_of(vec![taken]);
        let ctx = SequenceContext {
            source: Some("s".into()),
            ..SequenceContext::default()
        };
        for (template, message) in [
            ("{event_type} at {timestamp}", "\"S\" at 9000"),
            ("{b.v} of {b.LEN}", "8 of 2"),
            ("{b.event_type} at {b.timestamp}", "\"B\" at 8000"),
            ("{meta.site.city} {J.Order.id}", "\"Lyon\" 3"),
            ("{s.meta.site.city} {s.timestamp} {s}", "\"Lyon\" 9000 {s}"),
            ("{s.b.v} of {s.b.LEN}", "8 of 2"),
            (
                "{b} {b.w} {meta.site.x} {b.v.x}",
                "{b} {b.w} {meta.site.x} {b.v.x}",
            ),
        ] {
            assert_eq!(
                alert_message(Some(template), &event, &ctx).as_deref(),
                Some(message)
            );
        }
    }

    /// What `.print()` and `.log()` write of a value is what an expression
    /// gives, a function of the program called.
    #[test]
    fn a_line_and_a_log_write_what_an_expression_gives() {
        let program = varpulis_parser::parse(
            "fn double(n: int) -> int:\n    return n * 2\n\n\
             stream S = A\n    .print(double(v), event_type, timestamp, w)\n",
        )
        .unwrap();
        let mut engine = crate::engine::Engine::new_sync();
        engine.load(&program).unwrap();
        let functions = &engine.functions;
        let Stmt::StreamDecl { ops, .. } = &program.statements[1].node else {
            panic!("{:?}", program.statements[1]);
        };
        let values: Vec<Expr> = ops[0].expressions().into_iter().cloned().collect();
        let at = chrono::DateTime::from_timestamp_millis(5000).unwrap();
        let event = Event::new_at("A", at).with_field("v", 4i64);
        let ctx = SequenceContext::empty();
        let line = print_line(&values, "S", &event, ctx, functions);
        assert_eq!(line, "8 \"A\" 5000 null");
        let logged = |data| log_text(&event, Some(data), ctx, functions).unwrap();
        let logged: Vec<String> = values.iter().map(logged).collect();
        assert_eq!(logged, ["8", "\"A\"", "5000", ""]);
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
            bytes_of("type_of", Value::map(FxIndexMap::default())),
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
    fn the_full_size_of_a_value_counts_each_text_and_name_where_it_is_held() {
        let _budget = budget::enter(budget::EvalBudget::new(1 << 20, 1 << 30));
        let text = Value::from("x".repeat(1000));
        let list = Value::array(vec![
            text.clone(),
            Value::Int(1),
            Value::array(vec![text.clone(), Value::Null]),
        ]);
        let mut entries = IndexMap::with_capacity_and_hasher(2, FxBuildHasher);
        entries.insert(Arc::from("a".repeat(600)), list.clone());
        entries.insert(Arc::from("b"), Value::Float(1.0));
        let map = Value::map(entries);
        let twice = Value::array(vec![map.clone(), map.clone()]);
        let of_text = 1000 + COUNTS;
        let of_list = 2 * LIST + 5 * SLOT + 2 * of_text;
        // A name counts at its length.
        let of_map = MAP + 2 * ENTRY + 600 + 1 + of_list;
        // What it hears of: the elements and entries of a list or a map, and
        // 256 bytes of a string or of a name.
        let (in_list, in_map) = ((3 + 2, 2 * 3), (2 + 3 + 2, 2 + 2 * 3));
        for (value, size, visited, walked) in [
            (Value::Int(1), 0, 0, 0),
            (text, of_text, 0, 3),
            (list, of_list, in_list.0, in_list.1),
            (map, of_map, in_map.0, in_map.1),
            (
                twice,
                LIST + 2 * SLOT + 2 * of_map,
                2 + 2 * in_map.0,
                2 * in_map.1,
            ),
        ] {
            let mut heard = (0, 0);
            let pay = &mut |items: usize, text: usize| {
                heard = (heard.0 + items, heard.1 + text / WALK);
                true
            };
            let sized = full_size(once(unnamed(&value)), 0, MAX_VALUE_DEPTH, u64::MAX, pay);
            assert_eq!((sized, heard), (Ok(size), (visited, walked)), "{value:?}");
        }
        // A field's name counts as that of an entry does.
        let field: Arc<str> = "f".repeat(100).into();
        let sized = full_size(
            once(named((&field, &Value::Null))),
            7,
            MAX_VALUE_DEPTH,
            u64::MAX,
            &mut |_, _| true,
        );
        assert_eq!(sized, Ok(107));
        // Sizing stops past the limit, and past the depth it is given.
        let nested = Value::array(vec![Value::array(vec![])]);
        let size = |levels, limit| {
            let nested = once(unnamed(&nested));
            full_size(nested, 0, levels, limit, &mut |_, _| true)
        };
        assert_eq!(size(2, u64::MAX), Ok(2 * LIST + SLOT));
        assert_eq!(size(2, 2 * LIST + SLOT - 1), Err(Cut::Input));
        assert_eq!(size(1, u64::MAX), Err(Cut::Nesting));
    }

    /// What is read and kept is shared, and costs nothing.
    #[test]
    fn a_name_or_a_literal_read_pays_nothing_for_its_value() {
        let _budget = budget::enter(budget::EvalBudget::new(1000, 1 << 20));
        let list = Value::array(vec![Value::from("x".repeat(1000)); 100]);
        let event = Event::new("T").with_field("of_the_event", list.clone());
        let bindings = FxHashMap::from_iter([("bound".to_string(), list.clone())]);
        let read = |expr: &Expr| {
            spent(|| {
                let ctx = SequenceContext::empty();
                eval_inner(expr, &event, ctx, &FxHashMap::default(), &bindings)
            })
        };
        for name in ["bound", "of_the_event"] {
            let (value, steps, bytes) = read(&Expr::Ident(name.to_string()));
            assert!(
                matches!((&value, &list), (Some(Value::Array(a)), Value::Array(b))
                if Arc::ptr_eq(a, b))
            );
            assert_eq!((steps, bytes), (0, 0), "{name}");
        }
        let text: Arc<str> = "x".repeat(1000).into();
        let (value, steps, bytes) = read(&Expr::Str(text.clone()));
        assert!(matches!(value, Some(Value::Str(read)) if Arc::ptr_eq(&read, &text)));
        assert_eq!((steps, bytes), (0, 0));
    }

    /// A value that something else holds never changes there: each function
    /// that changes a list, a map or a text in place changes one of its own.
    #[test]
    fn a_value_changed_under_one_name_stays_what_it_was_under_another() {
        budget::refill();
        let ints = |list: &[i64]| Value::array(list.iter().copied().map(Value::Int).collect());
        let map = |entries: &[(&str, i64)]| {
            Value::map(
                entries
                    .iter()
                    .map(|&(key, n)| (key.into(), Value::Int(n)))
                    .collect(),
            )
        };
        let text = |s: &str| Value::Str(s.into());
        let (one, two) = (Value::Int(0), Value::Int(2));
        let (a, z) = (text("a"), text("z"));
        for (name, of, rest, gives) in [
            ("push", ints(&[3, 1]), vec![&two], ints(&[3, 1, 2])),
            ("pop", ints(&[3, 1]), vec![], ints(&[3])),
            ("reverse", ints(&[3, 1]), vec![], ints(&[1, 3])),
            ("sort", ints(&[3, 1]), vec![], ints(&[1, 3])),
            ("unique", ints(&[3, 3]), vec![], ints(&[3])),
            ("set", ints(&[3, 1]), vec![&one, &two], ints(&[2, 1])),
            ("set", map(&[("a", 1)]), vec![&a, &two], map(&[("a", 2)])),
            (
                "set",
                map(&[("a", 1)]),
                vec![&z, &two],
                map(&[("a", 1), ("z", 2)]),
            ),
            ("lower", text("Ab"), vec![], text("ab")),
            ("upper", text("Ab"), vec![], text("AB")),
        ] {
            let was = of.to_string();
            // Read by its name, or given by a call and held by a name too.
            for first in [Cow::Borrowed(&of), Cow::Owned(of.clone())] {
                let args = std::iter::once(first)
                    .chain(rest.iter().map(|value| Cow::Borrowed(*value)))
                    .collect();
                let changed = eval_builtin_function(name, args);
                assert_eq!(changed.as_ref(), Some(&gives), "{name}");
                assert_eq!(of.to_string(), was, "{name}");
            }
        }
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
        let built = Value::array(vec![Value::Int(1); 4]);
        let (pushed, steps, bytes) = spent(|| {
            eval_builtin_function("push", vec![Cow::Owned(built), Cow::Owned(two.clone())])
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
        let new_key = MAP + 5 * ENTRY;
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
                "the values it built, or what it gives written out in full, took more than its {} bytes",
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
    fn an_aggregate_of_a_step_pays_for_each_event_it_reads() {
        let _budget = budget::enter(budget::EvalBudget::new(100_000, 1 << 20));
        let functions: FxHashMap<String, UserFunction> = FxHashMap::default();
        let bindings: FxHashMap<String, Value> = FxHashMap::default();
        // The match whose step `b` took 100 events, each of one field.
        let taken = |field: &str| {
            let mut b = varpulis_core::parts::Part::step("b".into());
            for i in 0..100i64 {
                b.take(Arc::new(Event::new("B").with_field(field, i)), true);
            }
            Event::new("T").made_of(vec![b])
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
        // looked up in.
        for name in ["collect", "sum", "stddev"] {
            assert_eq!(
                steps(&of_b(name, &long), &long_events) - steps(&of_b(name, "f"), &short_events),
                100 * 2,
                "{name}"
            );
        }
        // `median` sorts the numbers: a step for each on each of the 6
        // levels a sort of 100 goes through.
        assert_eq!(
            steps(&of_b("median", "f"), &short_events) - steps(&of_b("stddev", "f"), &short_events),
            100 * 6
        );
    }
}
