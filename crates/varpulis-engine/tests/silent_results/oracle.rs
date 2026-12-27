//! A reference evaluator written from the documentation alone, not from the
//! engine: `docs/language/*.md`, `docs/reference/windows-aggregations.md`,
//! `docs/guides/sase-patterns.md` and ADR-004/006. Each rule below cites
//! the sentence it implements.
//!
//! Where the documentation does not say what a program means, the oracle
//! answers [`Ambiguous`] and the case is skipped: it never guesses.

use std::collections::BTreeMap;

use crate::model::{Agg, Emission, Ev, Ex, KEmit, Prog, Rec, Step, Trace, Val, Win};

/// The documentation does not decide this case.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ambiguous(pub &'static str);

type R<T> = Result<T, Ambiguous>;

/// The events a run has bound, by alias.
pub type Bound = BTreeMap<String, Ev>;

/// docs/language/operators.md, "The Kleene event cap".
const KLEENE_CAP: usize = 20;

struct Scope<'a> {
    /// The event being judged: what a bare field reads.
    cur: Option<&'a Ev>,
    bound: &'a Bound,
}

/// A value, and whether an ordering between mismatched types took part in
/// it. operators.md: `<`, `<=`, `>` and `>=` have no value for a pair of
/// different types, "the predicate is neither true nor false, does not
/// match". That decides a predicate that fails on it; it does not say what
/// `not` makes of it, so a `not` over one is ambiguous.
struct Out {
    val: Option<Val>,
    tainted: bool,
}

fn clean(val: Option<Val>) -> R<Out> {
    Ok(Out {
        val,
        tainted: false,
    })
}

fn as_bool(out: &Out, what: &'static str) -> R<bool> {
    match &out.val {
        Some(Val::Bool(b)) => Ok(*b),
        // builtins.md, "Fields the event does not carry": a condition on a
        // missing field is false.
        None => Ok(false),
        Some(_) => Err(Ambiguous(what)),
    }
}

#[allow(clippy::many_single_char_names)]
fn eval(ex: &Ex, scope: &Scope<'_>) -> R<Out> {
    match ex {
        Ex::Field(f) => {
            let ev = scope.cur.ok_or(Ambiguous("a bare field with no event"))?;
            clean(ev.fields.get(f).cloned())
        }
        Ex::Alias(a, f) => clean(scope.bound.get(a).and_then(|ev| ev.fields.get(f).cloned())),
        Ex::Lit(v) => clean(Some(v.clone())),
        Ex::Cmp(op, l, r) => {
            let (l, r) = (eval(l, scope)?, eval(r, scope)?);
            let tainted = l.tainted || r.tainted;
            let (Some(a), Some(b)) = (&l.val, &r.val) else {
                // builtins.md: `b == "y"`, `b != "y"`, `b > 3` are all false
                // on an event without `b`.
                return Ok(Out {
                    val: Some(Val::Bool(false)),
                    tainted,
                });
            };
            let verdict = match (a, b) {
                // operators.md: "An `int` and a `float` are compared as the
                // numbers they are".
                (Val::Int(x), Val::Int(y)) => Some(cmp_ord(op, x.cmp(y))),
                (Val::Float(x), Val::Float(y)) => x.partial_cmp(y).map(|o| cmp_ord(op, o)),
                (Val::Int(x), Val::Float(y)) => exact(*x, *y).map(|o| cmp_ord(op, o)),
                (Val::Float(x), Val::Int(y)) => exact(*y, *x).map(|o| cmp_ord(op, o.reverse())),
                (Val::Str(x), Val::Str(y)) => match *op {
                    "==" => Some(x == y),
                    "!=" => Some(x != y),
                    _ => return Err(Ambiguous("ordering two strings")),
                },
                (Val::Bool(x), Val::Bool(y)) => match *op {
                    "==" => Some(x == y),
                    "!=" => Some(x != y),
                    _ => return Err(Ambiguous("ordering two booleans")),
                },
                (Val::Null, _) | (_, Val::Null) => return Err(Ambiguous("comparing with null")),
                // operators.md: "`==` and `!=` have a value for any two
                // values: values of different types are unequal, so `"5" ==
                // 5` is false and `"5" != 5` is true".
                _ if *op == "==" => Some(false),
                _ if *op == "!=" => Some(true),
                // operators.md: "Only `<`, `<=`, `>` and `>=` have no value
                // for a pair of different types (a string and an int, say):
                // the predicate is neither true nor false, does not match".
                _ => {
                    return Ok(Out {
                        val: Some(Val::Bool(false)),
                        tainted: true,
                    })
                }
            };
            Ok(Out {
                val: Some(Val::Bool(verdict.unwrap_or(false))),
                tainted,
            })
        }
        Ex::Arith(op, l, r) => {
            let (l, r) = (eval(l, scope)?, eval(r, scope)?);
            let tainted = l.tainted || r.tainted;
            let (Some(a), Some(b)) = (&l.val, &r.val) else {
                return Ok(Out { val: None, tainted });
            };
            let val = match (a, b) {
                (Val::Int(x), Val::Int(y)) => {
                    let v = match *op {
                        "+" => x.checked_add(*y),
                        "-" => x.checked_sub(*y),
                        "*" => x.checked_mul(*y),
                        _ => return Err(Ambiguous("integer division")),
                    };
                    Val::Int(v.ok_or(Ambiguous("integer overflow"))?)
                }
                (Val::Int(_) | Val::Float(_), Val::Int(_) | Val::Float(_)) => {
                    let (x, y) = (a.num().unwrap_or(0.0), b.num().unwrap_or(0.0));
                    Val::Float(match *op {
                        "+" => x + y,
                        "-" => x - y,
                        "*" => x * y,
                        "/" if y != 0.0 => x / y,
                        _ => return Err(Ambiguous("division by zero")),
                    })
                }
                _ => return Err(Ambiguous("arithmetic on a value that is not a number")),
            };
            Ok(Out {
                val: Some(val),
                tainted,
            })
        }
        // CHANGELOG: "`and` and `or` now stop at the first operand that
        // decides."
        Ex::And(l, r) => {
            let l = eval(l, scope)?;
            if !as_bool(&l, "`and` on a value that is not a boolean")? {
                return Ok(Out {
                    val: Some(Val::Bool(false)),
                    tainted: l.tainted,
                });
            }
            let r = eval(r, scope)?;
            let b = as_bool(&r, "`and` on a value that is not a boolean")?;
            Ok(Out {
                val: Some(Val::Bool(b)),
                tainted: l.tainted || r.tainted,
            })
        }
        Ex::Or(l, r) => {
            let l = eval(l, scope)?;
            if as_bool(&l, "`or` on a value that is not a boolean")? {
                return Ok(Out {
                    val: Some(Val::Bool(true)),
                    tainted: l.tainted,
                });
            }
            let r = eval(r, scope)?;
            let b = as_bool(&r, "`or` on a value that is not a boolean")?;
            Ok(Out {
                val: Some(Val::Bool(b)),
                tainted: l.tainted || r.tainted,
            })
        }
        // builtins.md: `not (b == "y")` and `not ends_with(b, "y")` are
        // true on an event without `b`.
        Ex::Not(e) => {
            let inner = eval(e, scope)?;
            if inner.tainted {
                return Err(Ambiguous("`not` over a comparison of mismatched types"));
            }
            let b = as_bool(&inner, "`not` on a value that is not a boolean")?;
            clean(Some(Val::Bool(!b)))
        }
        Ex::Call(name, args) => call(name, args, scope),
        Ex::In(e, list, negated) => {
            let inner = eval(e, scope)?;
            let Some(v) = &inner.val else {
                // A condition on a missing field is false, `not in` included,
                // as `b != "y"` is.
                return Ok(Out {
                    val: Some(Val::Bool(false)),
                    tainted: inner.tainted,
                });
            };
            let mut found = false;
            for item in list {
                match (v, item) {
                    (Val::Int(a), Val::Int(b)) => found |= a == b,
                    (Val::Float(a), Val::Float(b)) => found |= a == b,
                    (Val::Str(a), Val::Str(b)) => found |= a == b,
                    _ => return Err(Ambiguous("`in` across types")),
                }
            }
            clean(Some(Val::Bool(found != *negated)))
        }
    }
}

/// How `n` and `f` are ordered, by the whole part of `f`, which an `i128` holds
/// or which is past every `i64`, then by what is left of it. None for a NaN.
fn exact(n: i64, f: f64) -> Option<std::cmp::Ordering> {
    let whole = f.trunc();
    let by_whole = i128::from(n).cmp(&(whole as i128));
    (!f.is_nan()).then(|| by_whole.then(whole.total_cmp(&f)))
}

fn cmp_ord(op: &str, o: std::cmp::Ordering) -> bool {
    use std::cmp::Ordering::{Equal, Greater, Less};
    match op {
        "==" => o == Equal,
        "!=" => o != Equal,
        "<" => o == Less,
        "<=" => o != Greater,
        ">" => o == Greater,
        _ => o != Less,
    }
}

/// The built-ins of docs/language/builtins.md the generator uses.
fn call(name: &str, args: &[Ex], scope: &Scope<'_>) -> R<Out> {
    let mut vals = Vec::with_capacity(args.len());
    let mut tainted = false;
    for a in args {
        let out = eval(a, scope)?;
        tainted |= out.tainted;
        vals.push(out.val);
    }
    let out = |val| Ok(Out { val, tainted });
    match (name, vals.as_slice()) {
        // "`is_null(b)` ... true" on an event without `b`.
        ("is_null", [v]) => out(Some(Val::Bool(matches!(v, None | Some(Val::Null))))),
        // "First argument that is not null (a field the event lacks is null)".
        ("coalesce", vs) => out(vs
            .iter()
            .find(|v| !matches!(v, None | Some(Val::Null)))
            .cloned()
            .flatten()),
        ("contains" | "starts_with" | "ends_with", [s, sub]) => match (s, sub) {
            (Some(Val::Str(s)), Some(Val::Str(sub))) => out(Some(Val::Bool(match name {
                "contains" => s.contains(sub.as_str()),
                "starts_with" => s.starts_with(sub.as_str()),
                _ => s.ends_with(sub.as_str()),
            }))),
            // "`ends_with(b, "y")` ... false" on an event without `b`.
            (None, _) | (_, None) => out(Some(Val::Bool(false))),
            _ => Err(Ambiguous(
                "a string function on a value that is not a string",
            )),
        },
        ("lower" | "upper", [s]) => match s {
            Some(Val::Str(s)) => out(Some(Val::Str(if name == "lower" {
                s.to_lowercase()
            } else {
                s.to_uppercase()
            }))),
            None => out(None),
            _ => Err(Ambiguous(
                "a string function on a value that is not a string",
            )),
        },
        ("len", [s]) => match s {
            Some(Val::Str(s)) => out(Some(Val::Int(s.chars().count() as i64))),
            None => out(None),
            _ => Err(Ambiguous("len of a value that is not a string")),
        },
        ("abs", [n]) => match n {
            Some(Val::Int(i)) => out(Some(Val::Int(i.abs()))),
            Some(Val::Float(f)) => out(Some(Val::Float(f.abs()))),
            None => out(None),
            _ => Err(Ambiguous("abs of a value that is not a number")),
        },
        ("min" | "max", [a, b]) => match (a, b) {
            (Some(a), Some(b)) => {
                let (Some(x), Some(y)) = (a.num(), b.num()) else {
                    return Err(Ambiguous("min/max of a value that is not a number"));
                };
                let first = if name == "min" { x <= y } else { x >= y };
                out(Some(if first { a.clone() } else { b.clone() }))
            }
            _ => out(None),
        },
        _ => Err(Ambiguous("a function the oracle does not model")),
    }
}

/// Whether a predicate holds: only `true` matches.
fn holds(pred: Option<&Ex>, cur: Option<&Ev>, bound: &Bound) -> R<bool> {
    let Some(pred) = pred else { return Ok(true) };
    let out = eval(pred, &Scope { cur, bound })?;
    as_bool(&out, "a predicate that is not a boolean")
}

/// builtins.md: "`.emit(b: b)`: the emitted event has no `b`" when the
/// event has none.
fn emit_fields(emit: &[(String, Ex)], cur: Option<&Ev>, bound: &Bound) -> R<BTreeMap<String, Val>> {
    let mut fields = BTreeMap::new();
    for (name, ex) in emit {
        if let Some(v) = eval(ex, &Scope { cur, bound })?.val {
            fields.insert(name.clone(), v);
        }
    }
    Ok(fields)
}

fn partition_key(ev: &Ev, partition: Option<&String>) -> R<Option<Val>> {
    match partition {
        None => Ok(None),
        Some(f) => match ev.fields.get(f) {
            Some(v) => Ok(Some(v.clone())),
            None => Err(Ambiguous("an event without its partition key")),
        },
    }
}

/// What `prog` emits over `events`, per event fed and then at the end of
/// the input, in a stream named `name`.
pub fn run(prog: &Prog, name: &str, events: &[Ev]) -> R<Trace> {
    let mut trace: Vec<Vec<BTreeMap<String, Val>>> = match prog {
        Prog::Filter { src, preds, emit } => filter(src, preds, emit, events)?,
        Prog::Seq {
            steps,
            within,
            partition,
            cancel,
            emit,
        } => {
            let steps: Vec<Vec<&Step>> = steps.iter().map(|s| vec![s]).collect();
            sequence(
                &steps,
                *within,
                partition.as_ref(),
                cancel.as_ref(),
                emit,
                events,
            )?
        }
        Prog::Either {
            first,
            alts,
            then,
            within,
            emit,
        } => {
            let mut steps: Vec<Vec<&Step>> = vec![vec![first], alts.iter().collect()];
            if let Some(t) = then {
                steps.push(vec![t]);
            }
            sequence(&steps, *within, None, None, emit, events)?
        }
        Prog::Kleene {
            first,
            all,
            last,
            mode,
            within,
            partition,
            emit,
        } => kleene(
            first,
            all,
            last.as_ref(),
            *mode,
            *within,
            partition.as_ref(),
            emit,
            events,
        )?,
        Prog::Window {
            src,
            pred,
            partition,
            win,
            aggs,
            having,
            emit,
        } => window(
            src,
            pred.as_ref(),
            partition.as_ref(),
            *win,
            aggs,
            having.as_ref(),
            emit,
            events,
        )?,
        Prog::Absence {
            first,
            not,
            then,
            within,
            partition,
            emit,
        } => absence(
            first,
            not,
            then.as_ref(),
            *within,
            partition.as_ref(),
            emit,
            events,
        )?,
    };
    if trace.len() == events.len() {
        trace.push(Vec::new());
    }
    Ok(trace
        .into_iter()
        .map(|step| {
            step.into_iter()
                .map(|fields| Rec {
                    stream: name.to_string(),
                    fields,
                })
                .collect()
        })
        .collect())
}

type Fields = BTreeMap<String, Val>;

/// syntax.md, "Stream with Filtering": an event of the source type that
/// passes every `.where()` is emitted.
fn filter(src: &str, preds: &[Ex], emit: &[(String, Ex)], events: &[Ev]) -> R<Vec<Vec<Fields>>> {
    let none = Bound::new();
    let mut trace = Vec::new();
    for ev in events {
        let mut out = Vec::new();
        if ev.ty == src {
            let mut pass = true;
            for p in preds {
                if !holds(Some(p), Some(ev), &none)? {
                    pass = false;
                    break;
                }
            }
            if pass {
                out.push(emit_fields(emit, Some(ev), &none)?);
            }
        }
        trace.push(out);
    }
    Ok(trace)
}

struct SeqRun {
    start: i64,
    next: usize,
    bound: Bound,
    key: Option<Val>,
}

/// sase-patterns.md, "Skip-Till-Next-Match (Default)": "Every event that can
/// start the pattern opens a run, including one that an open run also
/// takes. A run that has completed is closed." A1, B1, A2, B2 on `A -> B`
/// gives (A1, B1) and (A2, B2); A1, A2, B1 gives (A1, B1) and (A2, B1).
/// A run takes the first event that satisfies its next step ("A, B1, B2
/// gives one, (A, B1), as `A -> B` does").
///
/// Each step is a list of alternatives, one for a plain step: "`A or B`
/// matches either event. It is a step like any other", "the leftmost when
/// several complete on one event".
///
/// "Per-Transition Constraints": the `within` "bounds the whole sequence,
/// counted from its first event". Partition: "Runs in different partitions
/// are completely independent" (ADR-004). `.not(T)`: "invalidates active
/// pattern runs if the forbidden event arrives" (builtins.md), "with
/// `partition by`, an event cancels the runs of its own partition only"
/// (operators.md).
fn sequence(
    steps: &[Vec<&Step>],
    within: Option<i64>,
    partition: Option<&String>,
    cancel: Option<&String>,
    emit: &[(String, Ex)],
    events: &[Ev],
) -> R<Vec<Vec<Fields>>> {
    let mut runs: Vec<SeqRun> = Vec::new();
    let mut trace = Vec::new();
    for ev in events {
        let mut out = Vec::new();
        let concerned =
            cancel.is_some_and(|c| *c == ev.ty) || steps.iter().flatten().any(|s| s.ty == ev.ty);
        if !concerned {
            trace.push(out);
            continue;
        }
        let key = partition_key(ev, partition)?;
        if cancel.is_some_and(|c| *c == ev.ty) {
            runs.retain(|r| r.key != key);
        }
        let mut kept = Vec::new();
        for mut run in std::mem::take(&mut runs) {
            if run.key != key {
                kept.push(run);
                continue;
            }
            if within.is_some_and(|w| ev.ts - run.start > w) {
                continue;
            }
            let mut taken = false;
            for alt in &steps[run.next] {
                if alt.ty == ev.ty && holds(alt.pred.as_ref(), Some(ev), &run.bound)? {
                    run.bound.insert(alt.alias.clone(), ev.clone());
                    run.next += 1;
                    taken = true;
                    break;
                }
            }
            if taken && run.next == steps.len() {
                out.push(emit_fields(emit, None, &run.bound)?);
            } else {
                kept.push(run);
            }
        }
        runs = kept;
        for alt in &steps[0] {
            if alt.ty == ev.ty && holds(alt.pred.as_ref(), Some(ev), &Bound::new())? {
                let mut bound = Bound::new();
                bound.insert(alt.alias.clone(), ev.clone());
                if steps.len() == 1 {
                    out.push(emit_fields(emit, None, &bound)?);
                } else {
                    runs.push(SeqRun {
                        start: ev.ts,
                        next: 1,
                        bound,
                        key: key.clone(),
                    });
                }
                break;
            }
        }
        trace.push(out);
    }
    Ok(trace)
}

struct KleeneRun {
    start: i64,
    first: Ev,
    taken: Vec<Ev>,
    /// The places in `taken` of the events that wait for theirs, under `.each()`.
    waiting: Vec<usize>,
    /// Whether the step after the closure took an event for one of them.
    over: bool,
    key: Option<Val>,
}

fn kleene_fields(
    emit: &[(String, KEmit)],
    bound: &Bound,
    alias: &str,
    closure: &[Ev],
) -> R<Fields> {
    let nums = |a: &String, f: &String| -> R<Vec<f64>> {
        if a != alias {
            return Err(Ambiguous(
                "an aggregate over an alias that is not the closure",
            ));
        }
        closure
            .iter()
            .map(|e| {
                e.fields
                    .get(f)
                    .and_then(Val::num)
                    .ok_or(Ambiguous("a closure aggregate over a missing field"))
            })
            .collect()
    };
    let mut fields = Fields::new();
    for (name, item) in emit {
        let val = match item {
            KEmit::Expr(ex) => eval(ex, &Scope { cur: None, bound })?.val,
            // sase-patterns.md, "Kleene-bound Variables as Arrays".
            KEmit::Count(_) => Some(Val::Int(closure.len() as i64)),
            KEmit::Sum(a, f) => Some(Val::Float(nums(a, f)?.iter().sum())),
            KEmit::Min(a, f) => nums(a, f)?
                .into_iter()
                .min_by(f64::total_cmp)
                .map(Val::Float),
            KEmit::Max(a, f) => nums(a, f)?
                .into_iter()
                .max_by(f64::total_cmp)
                .map(Val::Float),
            KEmit::First(_, f) => closure.first().and_then(|e| e.fields.get(f).cloned()),
            KEmit::Last(_, f) => closure.last().and_then(|e| e.fields.get(f).cloned()),
        };
        if let Some(v) = val {
            fields.insert(name.clone(), v);
        }
    }
    Ok(fields)
}

/// sase-patterns.md, "Emission Modes". For `Start -> all B as b -> End`:
/// `.each()` (the default) emits, when `End` arrives, one match per B,
/// "each binds `b` to its own B and holds the closure as it stood at that
/// B. If `End` never arrives, there is no match"; `.longest()` emits one
/// match, `b` bound to the last. "A closure that ends the pattern ... emits
/// as it grows: one match each time it takes a B."
///
/// "Each event waits for its own": under `.each()`, the condition of `End` reads
/// `b` as each B that waits, in turn. "The closure ends at the first event that
/// the step takes for one of them, and the others wait on for theirs". Under
/// `.longest()` it reads the last.
///
/// Under `.longest()`, a closure that ends the pattern gives "its match ...
/// when the `within` passes, holding every transfer the run took", "on the
/// clock of the closure's type": B's latest time; before any B, nothing
/// passes it. "The end of the input releases the quiet types to the latest
/// time read of the pattern's types": a run whose deadline that time has
/// passed completes.
///
/// The three steps are of three different types here, so no event can both
/// extend a run and open one.
#[allow(clippy::too_many_arguments)]
fn kleene(
    first: &Step,
    all: &Step,
    last: Option<&Step>,
    mode: Emission,
    within: Option<i64>,
    partition: Option<&String>,
    emit: &[(String, KEmit)],
    events: &[Ev],
) -> R<Vec<Vec<Fields>>> {
    // A closure that ends the pattern under `.longest()`: time completes it.
    let on_time = last.is_none() && mode == Emission::Longest;
    let on_time_within = match (on_time, within) {
        (false, _) => None,
        (true, Some(w)) => Some(w),
        (true, None) => return Err(Ambiguous("a closure that nothing ends")),
    };
    let mut clocks: BTreeMap<String, i64> = BTreeMap::new();
    let mut runs: Vec<KleeneRun> = Vec::new();
    let mut trace = Vec::new();
    for ev in events {
        let mut out = Vec::new();
        let concerned = ev.ty == first.ty || ev.ty == all.ty || last.is_some_and(|l| l.ty == ev.ty);
        if !concerned {
            trace.push(out);
            continue;
        }
        let key = partition_key(ev, partition)?;
        let mut kept = Vec::new();
        for mut run in std::mem::take(&mut runs) {
            if run.key != key {
                kept.push(run);
                continue;
            }
            if within.is_some_and(|w| ev.ts - run.start > w) {
                // Past its deadline the run does not see the event; time
                // completes a closure that ends the pattern, below.
                if on_time {
                    kept.push(run);
                }
                continue;
            }
            let mut bound = Bound::new();
            bound.insert(first.alias.clone(), run.first.clone());
            if let Some(b) = run.taken.last() {
                bound.insert(all.alias.clone(), b.clone());
            }
            if let Some(l) = last.filter(|l| l.ty == ev.ty && !run.taken.is_empty()) {
                if matches!(mode, Emission::Longest | Emission::Subsets) {
                    if holds(l.pred.as_ref(), Some(ev), &bound)? {
                        bound.insert(l.alias.clone(), ev.clone());
                        if mode == Emission::Longest {
                            out.push(kleene_fields(emit, &bound, &all.alias, &run.taken)?);
                        } else {
                            out.extend(subsets(emit, &bound, &all.alias, &run.taken)?);
                        }
                        continue;
                    }
                } else {
                    for at in std::mem::take(&mut run.waiting) {
                        let mut bound = bound.clone();
                        bound.insert(all.alias.clone(), run.taken[at].clone());
                        if !holds(l.pred.as_ref(), Some(ev), &bound)? {
                            run.waiting.push(at);
                            continue;
                        }
                        bound.insert(l.alias.clone(), ev.clone());
                        out.push(kleene_fields(emit, &bound, &all.alias, &run.taken[..=at])?);
                        run.over = true;
                    }
                    if run.waiting.is_empty() {
                        continue;
                    }
                }
            }
            if all.ty == ev.ty && !run.over {
                // The closure's own alias is not read by its filter here.
                let mut before = Bound::new();
                before.insert(first.alias.clone(), run.first.clone());
                if holds(all.pred.as_ref(), Some(ev), &before)? {
                    if run.taken.len() == KLEENE_CAP {
                        return Err(Ambiguous("a closure past the 20-event cap"));
                    }
                    run.waiting.push(run.taken.len());
                    run.taken.push(ev.clone());
                    if last.is_none() && !on_time {
                        bound.insert(all.alias.clone(), ev.clone());
                        out.push(kleene_fields(emit, &bound, &all.alias, &run.taken)?);
                    }
                }
            }
            kept.push(run);
        }
        runs = kept;
        if ev.ty == first.ty && holds(first.pred.as_ref(), Some(ev), &Bound::new())? {
            runs.push(KleeneRun {
                start: ev.ts,
                first: ev.clone(),
                taken: Vec::new(),
                waiting: Vec::new(),
                over: false,
                key,
            });
        }
        if let Some(w) = on_time_within {
            let clock = clocks.entry(ev.ty.clone()).or_insert(ev.ts);
            *clock = (*clock).max(ev.ts);
            if let Some(&held) = clocks.get(&all.ty) {
                out.extend(closures_ended(&mut runs, held, w, first, all, emit)?);
            }
        }
        trace.push(out);
    }
    // The end of the input: the quiet types go to the latest time read.
    let end = match (on_time_within, clocks.values().max()) {
        (Some(w), Some(&latest)) => closures_ended(&mut runs, latest, w, first, all, emit)?,
        _ => Vec::new(),
    };
    trace.push(end);
    Ok(trace)
}

/// sase-patterns.md, "`.subsets()`": "one match per non-empty subset of the
/// Kleene capture ... 2^N − 1 matches"; "Each match holds its own subset:
/// `count(b)` is 1 in the match of `{B2}` and 3 in the match of `{B1, B2,
/// B3}`, and `sum(b.x)` adds the subset's values." Which B the bare alias
/// names in a subset's match is not said, nor which matches the cap of
/// 10 000 keeps.
fn subsets(emit: &[(String, KEmit)], bound: &Bound, alias: &str, taken: &[Ev]) -> R<Vec<Fields>> {
    if emit
        .iter()
        .any(|(_, item)| matches!(item, KEmit::Expr(ex) if ex.reads(alias)))
    {
        return Err(Ambiguous("the closure's alias read bare under .subsets()"));
    }
    if taken.len() > 13 {
        return Err(Ambiguous("more subsets than the cap of 10 000"));
    }
    let mut out = Vec::new();
    for mask in 1u32..(1 << taken.len()) {
        let subset: Vec<Ev> = taken
            .iter()
            .enumerate()
            .filter(|(i, _)| mask & (1 << i) != 0)
            .map(|(_, e)| e.clone())
            .collect();
        out.push(kleene_fields(emit, bound, alias, &subset)?);
    }
    Ok(out)
}

/// The matches of the runs whose `within` the clock `held` has passed,
/// taken out of `runs`: one per run that took a B, holding them all.
fn closures_ended(
    runs: &mut Vec<KleeneRun>,
    held: i64,
    within: i64,
    first: &Step,
    all: &Step,
    emit: &[(String, KEmit)],
) -> R<Vec<Fields>> {
    let mut out = Vec::new();
    let mut kept = Vec::new();
    for run in std::mem::take(runs) {
        if held <= run.start + within {
            kept.push(run);
            continue;
        }
        if let Some(b) = run.taken.last() {
            let mut bound = Bound::new();
            bound.insert(first.alias.clone(), run.first.clone());
            bound.insert(all.alias.clone(), b.clone());
            out.push(kleene_fields(emit, &bound, &all.alias, &run.taken)?);
        }
    }
    *runs = kept;
    Ok(out)
}

/// windows-aggregations.md, `percentile(field, q)`: "Sort-based with linear
/// interpolation. Collects all f64 values, sorts, then interpolates at the
/// quantile position."
fn percentile(mut values: Vec<f64>, q: f64) -> f64 {
    values.sort_by(f64::total_cmp);
    let pos = q * (values.len() - 1) as f64;
    let (lo, hi) = (pos.floor() as usize, pos.ceil() as usize);
    values[lo] + (values[hi] - values[lo]) * (pos - lo as f64)
}

struct OpenWindow {
    key: Option<Val>,
    start: i64,
    events: Vec<Ev>,
}

fn aggregate(aggs: &[(String, Agg)], events: &[Ev]) -> R<Ev> {
    let nums = |f: &String| -> R<Vec<f64>> {
        events
            .iter()
            .map(|e| {
                e.fields
                    .get(f)
                    .and_then(Val::num)
                    .ok_or(Ambiguous("an aggregate over a missing field"))
            })
            .collect()
    };
    let mut fields = BTreeMap::new();
    for (name, agg) in aggs {
        // windows-aggregations.md, "Aggregation Functions": `count() -> int`,
        // `sum`, `avg`, `min`, `max` `-> float`, `first`/`last` "by event
        // order".
        let val = match agg {
            Agg::Count => Val::Int(events.len() as i64),
            Agg::Sum(f) => Val::Float(nums(f)?.iter().sum()),
            Agg::Avg(f) => {
                let v = nums(f)?;
                Val::Float(v.iter().sum::<f64>() / v.len() as f64)
            }
            Agg::Min(f) => {
                let least = nums(f)?.into_iter().min_by(f64::total_cmp);
                Val::Float(least.unwrap_or(f64::INFINITY))
            }
            Agg::Max(f) => {
                let greatest = nums(f)?.into_iter().max_by(f64::total_cmp);
                Val::Float(greatest.unwrap_or(f64::NEG_INFINITY))
            }
            Agg::First(f) => events
                .first()
                .and_then(|e| e.fields.get(f).cloned())
                .ok_or(Ambiguous("first() of a missing field"))?,
            Agg::Last(f) => events
                .last()
                .and_then(|e| e.fields.get(f).cloned())
                .ok_or(Ambiguous("last() of a missing field"))?,
            Agg::CountDistinct(f) => {
                let mut seen: Vec<String> = Vec::new();
                for e in events {
                    let v = e
                        .fields
                        .get(f)
                        .ok_or(Ambiguous("count_distinct over a missing field"))?
                        .canon();
                    if !seen.contains(&v) {
                        seen.push(v);
                    }
                }
                Val::Int(seen.len() as i64)
            }
            // "Compute the sample standard deviation"; "null if fewer than 2
            // values", and whether an emit then carries a null or nothing is
            // not said.
            Agg::Stddev(f) => {
                let v = nums(f)?;
                if v.len() < 2 {
                    return Err(Ambiguous("stddev of fewer than two values"));
                }
                let mean = v.iter().sum::<f64>() / v.len() as f64;
                let ss: f64 = v.iter().map(|x| (x - mean) * (x - mean)).sum();
                Val::Float((ss / (v.len() - 1) as f64).sqrt())
            }
            Agg::Median(f) => Val::Float(percentile(nums(f)?, 0.5)),
            Agg::Percentile(f, q) => Val::Float(percentile(nums(f)?, f64::from(*q) / 100.0)),
        };
        fields.insert(name.clone(), val);
    }
    Ok(Ev {
        ty: String::new(),
        ts: 0,
        fields,
    })
}

/// windows-aggregations.md. Tumbling: "The window opens with its first
/// event and lasts `<duration>` of event time. It closes once event time
/// reaches `window_start + duration`: when any later event of the types
/// feeding it arrives, from any stream or partition, not only one of its
/// own. The next event of the stream opens the next window." "A program
/// keeps a clock per input event type, the latest timestamp read of that
/// type", so an event the `.where()` drops still moves it. "At the end of a
/// bounded input, every time window closes." Partitioned: "independent windows
/// per unique partition key. Each partition emits separately."
///
/// Count: "Collects exactly N events. Emits when count is reached. Resets
/// to empty after emission." At the end of the input, "a count window that
/// has not filled gives nothing."
#[allow(clippy::too_many_arguments)]
fn window(
    src: &str,
    pred: Option<&Ex>,
    partition: Option<&String>,
    win: Win,
    aggs: &[(String, Agg)],
    having: Option<&Ex>,
    emit: &[String],
    events: &[Ev],
) -> R<Vec<Vec<Fields>>> {
    if matches!(win, Win::SlidingTime(..) | Win::SlidingCount(..)) {
        // "Emits current window contents at each slide interval": where the
        // slides start, and what the first and last ones hold, is not said.
        return Err(Ambiguous("a sliding window"));
    }
    let none = Bound::new();
    let close = |w: &OpenWindow, out: &mut Vec<Fields>| -> R<()> {
        let row = aggregate(aggs, &w.events)?;
        if holds(having, Some(&row), &none)? {
            out.push(
                emit.iter()
                    .filter_map(|n| row.fields.get(n).map(|v| (n.clone(), v.clone())))
                    .collect(),
            );
        }
        Ok(())
    };
    let mut open: Vec<OpenWindow> = Vec::new();
    let mut trace = Vec::new();
    for ev in events {
        let mut out = Vec::new();
        if ev.ty != src {
            trace.push(out);
            continue;
        }
        if let Win::Time(d) = win {
            let mut still = Vec::new();
            for w in std::mem::take(&mut open) {
                if ev.ts >= w.start + d {
                    close(&w, &mut out)?;
                } else {
                    still.push(w);
                }
            }
            open = still;
        }
        if holds(pred, Some(ev), &none)? {
            let key = partition_key(ev, partition)?;
            let at = match open.iter().position(|w| w.key == key) {
                Some(at) => at,
                None => {
                    open.push(OpenWindow {
                        key,
                        start: ev.ts,
                        events: Vec::new(),
                    });
                    open.len() - 1
                }
            };
            open[at].events.push(ev.clone());
            if win == Win::Count(open[at].events.len()) {
                let w = open.remove(at);
                close(&w, &mut out)?;
            }
        }
        trace.push(out);
    }
    let mut end = Vec::new();
    if matches!(win, Win::Time(_)) {
        for w in &open {
            close(w, &mut end)?;
        }
    }
    trace.push(end);
    Ok(trace)
}

struct AbsenceRun {
    deadline: i64,
    bound: Bound,
    key: Option<Val>,
}

/// operators.md, "Absence: `NOT B`". Trailing: "A negated step matches
/// when its event does **not** arrive before the pattern's `within`
/// deadline." "It waits for the clock of the type that can cancel it ...
/// the alert comes with the first event that takes that type's event time
/// past the deadline." "A type that has not been read yet holds it back
/// too ... a replay, at the end of the input." "The end of a replayed file
/// releases the quiet types to the latest time read of the types feeding
/// the pattern: an absence whose deadline that time has passed is raised,
/// one whose deadline is later is not."
///
/// Between two steps: "A B that matches its `where` and arrives after A and
/// before the run takes C invalidates the run; C completes it at once,
/// without waiting for the `within`, which still bounds the whole run."
/// "The event that takes the step after the absence closes the gap and is
/// not inside it, even when it fits the forbidden filter too." A B whose
/// "stamp is past the run's deadline" is one "the run does not see".
/// sase-patterns.md, "Timeout Handling": such a run "ends, and emits
/// nothing, once ... the clock of a type it waits for has passed its
/// deadline".
fn absence(
    first: &Step,
    not: &Step,
    then: Option<&Step>,
    within: i64,
    partition: Option<&String>,
    emit: &[(String, Ex)],
    events: &[Ev],
) -> R<Vec<Vec<Fields>>> {
    let mut clocks: BTreeMap<String, i64> = BTreeMap::new();
    let mut runs: Vec<AbsenceRun> = Vec::new();
    let mut trace = Vec::new();
    for ev in events {
        let mut out = Vec::new();
        let feeds = ev.ty == first.ty || ev.ty == not.ty || then.is_some_and(|t| t.ty == ev.ty);
        if !feeds {
            trace.push(out);
            continue;
        }
        let key = partition_key(ev, partition)?;
        let mut kept = Vec::new();
        for mut run in std::mem::take(&mut runs) {
            if run.key != key || ev.ts > run.deadline {
                // Not its partition, or past its deadline: the run does not
                // see the event. The clocks, below, decide what a deadline
                // that has passed means.
                kept.push(run);
                continue;
            }
            if let Some(t) = then {
                if t.ty == ev.ty && holds(t.pred.as_ref(), Some(ev), &run.bound)? {
                    run.bound.insert(t.alias.clone(), ev.clone());
                    out.push(emit_fields(emit, None, &run.bound)?);
                    continue;
                }
            }
            if not.ty == ev.ty && holds(not.pred.as_ref(), Some(ev), &run.bound)? {
                continue;
            }
            kept.push(run);
        }
        runs = kept;
        if ev.ty == first.ty && holds(first.pred.as_ref(), Some(ev), &Bound::new())? {
            let mut bound = Bound::new();
            bound.insert(first.alias.clone(), ev.clone());
            runs.push(AbsenceRun {
                deadline: ev.ts + within,
                bound,
                key,
            });
        }
        let clock = clocks.entry(ev.ty.clone()).or_insert(ev.ts);
        *clock = (*clock).max(ev.ts);
        // A trailing absence waits for B's clock, B not read yet included;
        // with a step after the absence, a run waits for that step's, C's.
        let waited_for = then.unwrap_or(not);
        let mut kept = Vec::new();
        for run in std::mem::take(&mut runs) {
            if clocks
                .get(&waited_for.ty)
                .is_some_and(|clock| *clock > run.deadline)
            {
                if then.is_none() {
                    out.push(emit_fields(emit, None, &run.bound)?);
                }
                // With a step after the absence, a run past its deadline
                // has failed: "Partial matches are discarded".
            } else {
                kept.push(run);
            }
        }
        runs = kept;
        trace.push(out);
    }
    // The end of the input: the quiet types go to the latest time read.
    let mut end = Vec::new();
    if let (None, Some(&present)) = (then, clocks.values().max()) {
        for run in &runs {
            if present > run.deadline {
                end.push(emit_fields(emit, None, &run.bound)?);
            }
        }
    }
    trace.push(end);
    Ok(trace)
}
