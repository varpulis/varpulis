//! Top-level constants, visible to the expressions streams evaluate.
//!
//! `let threshold = 100` then `.where(x > threshold)` used to read a field
//! named `threshold` from the event: the engine evaluated stream expressions
//! with no program variables in scope, and `const` values were not loaded at
//! all. So the rule compared `x` with nothing (no alert), or with whatever an
//! event carried under that name. A detection written with named thresholds
//! checked "ok" and never did what it said.
//!
//! A top-level `let` or `const` whose value folds to a literal now replaces
//! the name wherever a stream evaluates an expression. Arithmetic on
//! durations and numbers folds too (`const W = 2 * 5s` is `10s`), so a
//! constant reads the same in `.within(W)` as in `.within(2 * 5s)`. Constants are gathered
//! first, in order (one may use an earlier one), so a stream can use a
//! constant declared below it. The name is left alone where something closer
//! binds it: a sequence alias, a lambda parameter, a block's own `let`, and
//! the function position of a call; and in a key, `.partition_by(user)`, which
//! is the name of a field. A `var` is never substituted, since its value can
//! change.
//!
//! The same holds in a function's body, in the branches of a merge, in a
//! join's `on`, and in every operator (`.select()`, `.pattern()`, `.fork()`
//! paths, ...), and in the parameters of a `connector`, of a `.from()` and of
//! a `.to()`. A function's parameters and the names its body assigns are its
//! own; a merge branch's and a join source's name are the stream's. These read
//! the constant's name as a field before, so
//! `fn f(v) return v + T` had no value, and a merge branch `.where(x > T)`
//! dropped every event.
//!
//! A result is closer than a constant too: after `.aggregate(total: sum(x))`,
//! `total` is the sum, for the operators below and for what reads the stream by
//! its name ([`Results`]). The name is left alone there, since a reader may take
//! it for either. The checker refuses each name of a constant that is left and
//! that nothing closer binds (E018): what this module leaves is refused, whoever
//! gives the result.

use std::borrow::Cow;
use std::cell::Cell;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::rc::Rc;

use varpulis_core::ast::*;
use varpulis_core::floats::Floats;
use varpulis_core::span::Spanned;
use varpulis_core::validate::args::TOPIC;
use varpulis_core::validate::names::{of_the_events, of_the_steps};

use crate::error::{ParseError, ParseResult};
use crate::pest_parser::MAX_EXPRESSION_DEPTH;

/// The most nodes the program's constants may hold together.
///
/// One constant may hold two copies of another: `const k1 = [k0, k0]`,
/// `const k2 = [k1, k1]` doubles at each line, so the values are bounded as
/// they are built. A use in a stream is not counted: it copies a value the
/// program already holds, so a list of 10 000 indicators read by 100
/// streams is fine.
const MAX_CONSTANT_NODES: usize = 1_000_000;

/// Substitute top-level constants into stream expressions.
///
/// Refused, at the declaration or the statement that would hold it: a
/// constant deeper than [`MAX_EXPRESSION_DEPTH`] (`const k1 = [k0]`,
/// `const k2 = [k1]`, ... nests one level per line, and the passes after the
/// parse recurse once per level: a deep enough one overflowed the stack), an
/// expression that a substituted constant makes deeper than that, and
/// constants that hold more than [`MAX_CONSTANT_NODES`] together.
pub(crate) fn propagate(mut program: Program) -> ParseResult<Program> {
    let mut substitution = Substitution {
        known: HashMap::new(),
        nodes: Cell::new(0),
        counting: Cell::new(true),
        overflow: Cell::new(None),
    };
    let mut floats = Floats::default();
    floats.add(&program);
    gather(&mut program.statements, &floats, &mut substitution)?;
    substitution.counting.set(false);
    if substitution.known.is_empty() {
        return Ok(program);
    }
    let results = Results::of(&program.statements, &substitution);
    let mut statements = Vec::with_capacity(program.statements.len());
    for s in program.statements {
        let node = stmt(s.node, &substitution, &results);
        substitution.check(s.span.start)?;
        statements.push(Spanned::new(node, s.span));
    }
    Ok(Program { statements })
}

/// A constant's literal value, measured once.
struct Constant {
    value: Expr,
    /// Levels of nesting, the value itself included.
    depth: usize,
    /// Nodes it holds.
    nodes: usize,
}

/// What a substitution would have exceeded.
#[derive(Clone)]
enum Overflow {
    /// The named constant, substituted where it is used, nests too deep.
    Deep(String),
    /// The constants would hold more than [`MAX_CONSTANT_NODES`].
    Large,
}

/// The constants known so far, and what substituting them has cost.
struct Substitution {
    known: HashMap<String, Constant>,
    /// Nodes the constants built so far hold.
    nodes: Cell<usize>,
    /// Building constants, whose copies count in `nodes`.
    counting: Cell<bool>,
    /// The first limit a substitution would have exceeded; it was not made.
    overflow: Cell<Option<Overflow>>,
}

impl Substitution {
    /// The value of the constant `name` for a use `depth` levels deep, or
    /// `None` when it is not a constant or the copy would exceed a limit
    /// (recorded in `overflow`).
    fn value(&self, name: &str, depth: usize) -> Option<Expr> {
        let constant = self.known.get(name)?;
        // The value takes the place of the name, at its level.
        let overflow = if depth - 1 + constant.depth > MAX_EXPRESSION_DEPTH {
            Some(Overflow::Deep(name.to_string()))
        } else if self.counting.get() && self.nodes.get() + constant.nodes > MAX_CONSTANT_NODES {
            Some(Overflow::Large)
        } else {
            None
        };
        if let Some(overflow) = overflow {
            let first = self.overflow.take().unwrap_or(overflow);
            self.overflow.set(Some(first));
            return None;
        }
        if self.counting.get() {
            self.nodes.set(self.nodes.get() + constant.nodes);
        }
        Some(constant.value.clone())
    }

    /// The error for a limit exceeded by the statement at `position`.
    fn check(&self, position: usize) -> ParseResult<()> {
        let message = match self.overflow.take() {
            None => return Ok(()),
            Some(Overflow::Deep(name)) => format!(
                "Expression nesting exceeds maximum of {MAX_EXPRESSION_DEPTH} levels \
                 once constant `{name}` is substituted"
            ),
            Some(Overflow::Large) => format!(
                "The constants declared up to here hold more than {MAX_CONSTANT_NODES} nodes"
            ),
        };
        Err(ParseError::InvalidToken { position, message })
    }
}

/// The top-level `let` and `const` values that are literals once the earlier
/// constants are in, each as its declared type holds it: 5.0 for
/// `const N: float = 5` ([`Floats`]). Each declaration holds its value so. A
/// name declared `var` anywhere is left out.
fn gather(
    statements: &mut [Spanned<Stmt>],
    floats: &Floats,
    substitution: &mut Substitution,
) -> ParseResult<()> {
    let mutable: HashSet<String> = statements
        .iter()
        .filter_map(|s| match &s.node {
            Stmt::VarDecl {
                mutable: true,
                name,
                ..
            } => Some(name.clone()),
            _ => None,
        })
        .collect();
    let nothing = Bound::default();
    for s in statements {
        let (name, ty, declared) = match &mut s.node {
            Stmt::VarDecl {
                mutable: false,
                name,
                ty,
                value,
            }
            | Stmt::ConstDecl { name, ty, value } => (name, ty, value),
            _ => continue,
        };
        if mutable.contains(name.as_str()) {
            continue;
        }
        let written = std::mem::replace(declared, Expr::Null);
        let value = expr(written, substitution, &nothing, 1);
        substitution.check(s.span.start)?;
        let value = crate::optimize::fold_expr(value);
        // Arithmetic on a duration, or on an integer and a float, which the
        // optimizer leaves as written, is evaluated by the rule a duration
        // argument is read with: `const W = 2 * 5s` holds `10s`.
        let mut value = match measure(&value) {
            Some(_) => value,
            None => varpulis_core::validate::args::literal(&value).unwrap_or(value),
        };
        if let Some(ty) = ty {
            floats.hold_literal(&mut value, ty);
        }
        declared.clone_from(&value);
        match measure(&value) {
            Some((depth, nodes)) => {
                if depth > MAX_EXPRESSION_DEPTH {
                    substitution
                        .overflow
                        .set(Some(Overflow::Deep(name.clone())));
                    substitution.check(s.span.start)?;
                }
                substitution.known.insert(
                    name.clone(),
                    Constant {
                        value,
                        depth,
                        nodes,
                    },
                );
            }
            None => {
                substitution.known.remove(name);
            }
        }
    }
    Ok(())
}

/// The depth and node count of a literal, or `None` for anything else.
fn measure(e: &Expr) -> Option<(usize, usize)> {
    let all = |items: &mut dyn Iterator<Item = &Expr>| {
        let (mut depth, mut nodes) = (0, 1);
        for item in items {
            let (d, n) = measure(item)?;
            depth = depth.max(d);
            nodes += n;
        }
        Some((depth + 1, nodes))
    };
    match e {
        Expr::Null
        | Expr::Bool(_)
        | Expr::Int(_)
        | Expr::Float(_)
        | Expr::Str(_)
        | Expr::Duration(_)
        | Expr::Timestamp(_) => Some((1, 1)),
        Expr::Unary {
            op: UnaryOp::Neg,
            expr,
        } if matches!(**expr, Expr::Int(_) | Expr::Float(_)) => Some((2, 2)),
        Expr::Array(items) => all(&mut items.iter()),
        Expr::Map(entries) => all(&mut entries.iter().map(|(_, v)| v)),
        _ => None,
    }
}

/// The names that are not the constants' where an expression is written.
#[derive(Clone, Default)]
struct Bound<'a> {
    /// Aliases, sources, parameters and variables.
    names: Cow<'a, HashSet<String>>,
    /// What the event read there holds of a result.
    held: Held,
}

impl Bound<'_> {
    fn contains(&self, name: &str) -> bool {
        self.names.contains(name) || holds(&self.held, name)
    }

    /// The same names, where the event read holds `held`.
    fn over(&self, held: Held) -> Bound<'_> {
        Bound {
            names: Cow::Borrowed(&self.names),
            held,
        }
    }
}

impl From<HashSet<String>> for Bound<'_> {
    fn from(names: HashSet<String>) -> Self {
        Self {
            names: Cow::Owned(names),
            held: Held::default(),
        }
    }
}

impl From<BTreeSet<&str>> for Bound<'_> {
    fn from(names: BTreeSet<&str>) -> Self {
        let names: HashSet<String> = names.into_iter().map(String::from).collect();
        names.into()
    }
}

/// The names of constants that an event holds as results: a set for each
/// operator that may have given it, several after a `merge()`.
type Held = Rc<[Rc<HashSet<String>>]>;

fn holds(held: &Held, name: &str) -> bool {
    held.iter().any(|names| names.contains(name))
}

/// What the results of each stream hold under the names of constants.
#[derive(Default)]
struct Results(HashMap<String, Held>);

impl Results {
    fn of(statements: &[Spanned<Stmt>], sub: &Substitution) -> Self {
        let mut results = Self::default();
        let mut events = HashSet::new();
        let mut streams = HashMap::new();
        let mut collides = false;
        let nothing = Held::default();
        for s in statements {
            match &s.node {
                Stmt::EventDecl { name, .. } => {
                    events.insert(name.as_str());
                }
                Stmt::StreamDecl {
                    name, source, ops, ..
                } => {
                    let named = |op| given(op, &nothing, sub).is_some_and(|held| !held.is_empty());
                    collides = collides || ops.iter().any(named);
                    streams.insert(name.as_str(), (source, ops));
                }
                _ => {}
            }
        }
        if !collides {
            return results;
        }
        // An event of a declared type may come from outside, with the name of
        // a stream: what it holds is not known.
        streams.retain(|name, _| !events.contains(name));
        // Each stream after those it reads. One of a circle, which the
        // checker refuses (E042), is read before it is known.
        let mut seen = HashSet::new();
        let mut path: Vec<&str> = streams.keys().copied().collect();
        while let Some(&name) = path.last() {
            let (source, ops) = streams[name];
            if seen.insert(name) {
                let reads = sources(source).into_iter();
                path.extend(
                    reads.filter(|read| streams.contains_key(read) && !seen.contains(read)),
                );
                continue;
            }
            path.pop();
            if !results.0.contains_key(name) {
                let read = results.read_by(source);
                let next = |held: Held, op| given(op, &held, sub).unwrap_or(held);
                let held = ops.iter().fold(read, next);
                results.0.insert(name.to_string(), held);
            }
        }
        results
    }

    /// What an event read as `name` holds.
    fn read_as(&self, name: &str) -> Held {
        self.0.get(name).cloned().unwrap_or_default()
    }

    /// What the events of `source` hold. A match holds the fields of its steps
    /// under their aliases, and a join those of its sources under their names.
    fn read_by(&self, source: &StreamSource) -> Held {
        match source {
            StreamSource::Ident(name)
            | StreamSource::IdentWithAlias { name, .. }
            | StreamSource::IdentWithFilterAndAlias { name, .. } => self.read_as(name),
            StreamSource::Merge(branches) => {
                let mut seen = HashSet::new();
                let mut all = Vec::new();
                for branch in branches {
                    let held = self.read_as(&branch.source);
                    let new = held.iter().filter(|names| seen.insert(Rc::as_ptr(names)));
                    all.extend(new.cloned());
                }
                all.into()
            }
            StreamSource::AllWithAlias { .. }
            | StreamSource::FromConnector { .. }
            | StreamSource::Join(_)
            | StreamSource::Sequence(_)
            | StreamSource::Timer(_) => Held::default(),
        }
    }
}

/// The streams whose events `source` passes on.
fn sources(source: &StreamSource) -> Vec<&str> {
    match source {
        StreamSource::Ident(name)
        | StreamSource::IdentWithAlias { name, .. }
        | StreamSource::IdentWithFilterAndAlias { name, .. } => vec![name],
        StreamSource::Merge(branches) => branches.iter().map(|b| b.source.as_str()).collect(),
        _ => Vec::new(),
    }
}

/// What `op` gives of an event that holds `held`; `None` when it passes the
/// event on. A constant given under its own name (`limit: limit`, and
/// `limit: last(limit)` in an `.aggregate()`) is the constant still.
fn given(op: &StreamOp, held: &Held, sub: &Substitution) -> Option<Held> {
    let is_the_constant = |name: &String, value: &Expr| {
        matches!(value, Expr::Ident(read) if read == name && !holds(held, name))
            || sub.known.get(name).is_some_and(|c| c.value == *value)
    };
    let names: Vec<&String> = match op {
        StreamOp::Aggregate(items) => items
            .iter()
            .filter(|item| !is_the_constant(&item.alias, one_of_its_values(&item.expr)))
            .map(|item| &item.alias)
            .collect(),
        StreamOp::Select(items) => items
            .iter()
            .filter_map(|item| match item {
                SelectItem::Field(name) => holds(held, name).then_some(name),
                SelectItem::Alias(name, value) => (!is_the_constant(name, value)).then_some(name),
            })
            .collect(),
        StreamOp::Emit { fields, .. } if !fields.is_empty() => fields
            .iter()
            .filter(|field| !is_the_constant(&field.name, &field.value))
            .map(|field| &field.name)
            .collect(),
        StreamOp::Emit { .. }
        | StreamOp::Where(_)
        | StreamOp::Having(_)
        | StreamOp::Window(_)
        | StreamOp::PartitionBy(_)
        | StreamOp::Limit(_)
        | StreamOp::Distinct(_)
        | StreamOp::Pattern(_)
        | StreamOp::Print(_)
        | StreamOp::Log(_)
        | StreamOp::Tap(_)
        | StreamOp::Alert(_)
        | StreamOp::To { .. }
        | StreamOp::Not(_)
        | StreamOp::Within(_)
        | StreamOp::Watermark(_)
        | StreamOp::AllowedLateness(_)
        | StreamOp::SelectionMode(_)
        | StreamOp::EmissionMode(_) => return None,
        // A match, or an event whose names are not known.
        _ => Vec::new(),
    };
    let names: HashSet<String> = names
        .into_iter()
        .filter(|name| sub.known.contains_key(*name))
        .cloned()
        .collect();
    Some(if names.is_empty() {
        Held::default()
    } else {
        Rc::from([Rc::new(names)])
    })
}

/// `x` where `item`, of an `.aggregate()`, gives one of the values that `x` has
/// on the events of the window; `item` itself where it gives another.
fn one_of_its_values(item: &Expr) -> &Expr {
    let Expr::Call { func, args } = item else {
        return item;
    };
    match (&**func, args.as_slice()) {
        (Expr::Ident(name), [Arg::Positional(value)])
            if matches!(name.as_str(), "last" | "first" | "min" | "max") =>
        {
            value
        }
        _ => item,
    }
}

/// Whether the expressions of `op`, and the topic of a `.to()`, are read on
/// the event it gets.
fn reads_the_event(op: &StreamOp) -> bool {
    matches!(
        op,
        StreamOp::Where(_)
            | StreamOp::Having(_)
            | StreamOp::Select(_)
            | StreamOp::Emit { .. }
            | StreamOp::Aggregate(_)
            | StreamOp::Process(_)
            | StreamOp::Print(_)
            | StreamOp::Log(_)
            | StreamOp::Tap(_)
            | StreamOp::Alert(_)
            | StreamOp::To { .. }
    )
}

fn stmt(node: Stmt, sub: &Substitution, results: &Results) -> Stmt {
    match node {
        Stmt::StreamDecl {
            name,
            type_annotation,
            source,
            ops,
            op_spans,
        } => {
            let bound = Bound::from(of_the_events(&source, &ops));
            // The operators before the last `->` read the event of a step,
            // those after it the match.
            let last_arrow = ops
                .iter()
                .rposition(|op| matches!(op, StreamOp::FollowedBy(_)));
            let mut held = results.read_by(&source);
            let source = stream_source(source, sub, &bound, results);
            let ops = ops
                .into_iter()
                .enumerate()
                .map(|(i, op)| {
                    let (read, after) = match &op {
                        StreamOp::FollowedBy(clause) => {
                            let step = results.read_as(&clause.event_type);
                            let after = if last_arrow == Some(i) {
                                Held::default()
                            } else {
                                step.clone()
                            };
                            (step, Some(after))
                        }
                        StreamOp::Not(clause) => (results.read_as(&clause.event_type), None),
                        op if reads_the_event(op) => (held.clone(), given(op, &held, sub)),
                        op => (Held::default(), given(op, &held, sub)),
                    };
                    if let Some(after) = after {
                        held = after;
                    }
                    stream_op(op, sub, &bound.over(read))
                })
                .collect();
            Stmt::StreamDecl {
                name,
                type_annotation,
                source,
                ops,
                op_spans,
            }
        }
        Stmt::PatternDecl {
            name,
            expr: pattern,
            within,
            partition_by,
        } => {
            let bound = Bound::from(of_the_steps(&pattern));
            Stmt::PatternDecl {
                name,
                expr: pattern_expr(pattern, sub, &bound, results),
                within: within.map(|w| expr(w, sub, &bound, 1)),
                // The name of a field.
                partition_by,
            }
        }
        // A function a stream calls reads the constants too. Its parameters
        // and its own variables win over a constant of the same name, in
        // the whole body: they share one scope at run time.
        Stmt::FnDecl {
            name,
            params,
            ret,
            body,
        } => {
            let mut bound: HashSet<String> = params.iter().map(|p| p.name.clone()).collect();
            locals(&body, &mut bound);
            Stmt::FnDecl {
                name,
                params,
                ret,
                body: block(body, sub, &bound.into(), 1),
            }
        }
        Stmt::ConnectorDecl {
            name,
            connector_type,
            params,
        } => Stmt::ConnectorDecl {
            name,
            connector_type,
            params: connector_params(params, sub, &Bound::default()),
        },
        other => other,
    }
}

/// The parameters of a connector, a `.from()` or a `.to()`, each constant
/// they name replaced by its value. The topic of a `.to()` is read on an event,
/// where `bound` are other names; the others when the program loads.
fn connector_params(
    params: Vec<ConnectorParam>,
    sub: &Substitution,
    bound: &Bound<'_>,
) -> Vec<ConnectorParam> {
    let at_load = Bound::default();
    params
        .into_iter()
        .map(|param| {
            let bound = if param.name == TOPIC { bound } else { &at_load };
            ConnectorParam {
                value: config_value(param.value, sub, bound, 1),
                name: param.name,
            }
        })
        .collect()
}

/// [`expr`] for the value of a parameter.
fn config_value(
    value: ConfigValue,
    sub: &Substitution,
    bound: &Bound<'_>,
    depth: usize,
) -> ConfigValue {
    let go = |value: ConfigValue| config_value(value, sub, bound, depth + 1);
    match value {
        ConfigValue::Ident(name) if !bound.contains(&name) => {
            let constant = sub.value(&name, depth).and_then(without_expression);
            constant.unwrap_or(ConfigValue::Ident(name))
        }
        ConfigValue::Array(items) => ConfigValue::Array(items.into_iter().map(go).collect()),
        ConfigValue::Map(entries) => {
            let entries = entries.into_iter();
            ConfigValue::Map(entries.map(|(key, value)| (key, go(value))).collect())
        }
        ConfigValue::Concat(parts) => ConfigValue::Concat(parts.into_iter().map(go).collect()),
        ConfigValue::Expr(e) => parameter(read_at_load(*e, sub, bound, depth)),
        // Each by its name: a new form is to say here what it holds.
        ConfigValue::Ident(_)
        | ConfigValue::Str(_)
        | ConfigValue::Bool(_)
        | ConfigValue::Int(_)
        | ConfigValue::Float(_)
        | ConfigValue::Duration(_) => value,
    }
}

/// `e`, the expression of a parameter, with the value of a constant in the
/// place of its name, and that of an entry of one in the place of the path to
/// it, `SITES.eu`: alone, in a list or a map, and in what `+` joins.
///
/// The rest stays as the program writes it, and the validator refuses it
/// (E061): what computes something, and the path to an entry that the constant
/// does not hold, or holds as a null.
fn read_at_load(e: Expr, sub: &Substitution, bound: &Bound<'_>, depth: usize) -> Expr {
    let go = |e: Expr| read_at_load(e, sub, bound, depth + 1);
    match e {
        Expr::Binary {
            op: BinOp::Add,
            left,
            right,
        } => Expr::Binary {
            op: BinOp::Add,
            left: Box::new(go(*left)),
            right: Box::new(go(*right)),
        },
        Expr::Unary {
            op: UnaryOp::Neg,
            expr,
        } => Expr::Unary {
            op: UnaryOp::Neg,
            expr: Box::new(go(*expr)),
        },
        Expr::Array(items) => Expr::Array(items.into_iter().map(go).collect()),
        Expr::Map(entries) => {
            let entries = entries.into_iter();
            Expr::Map(entries.map(|(key, value)| (key, go(value))).collect())
        }
        e => match held(&e, sub, bound, depth) {
            None | Some(Expr::Null) => e,
            Some(value) => value,
        },
    }
}

/// The value of the constant that `e` names, or of the entry it is the path to.
fn held(e: &Expr, sub: &Substitution, bound: &Bound<'_>, depth: usize) -> Option<Expr> {
    match e {
        Expr::Ident(name) if !bound.contains(name) => sub.value(name, depth),
        Expr::Member { expr, member } | Expr::OptionalMember { expr, member } => {
            let Expr::Map(entries) = held(expr, sub, bound, depth + 1)? else {
                return None;
            };
            let mut entries = entries.into_iter();
            entries.find_map(|(key, value)| (key == *member).then_some(value))
        }
        _ => None,
    }
}

/// The value of the parameter that `e` is written for: `e` itself when it is no
/// value [`without_expression`].
pub(crate) fn parameter(e: Expr) -> ConfigValue {
    match e {
        Expr::Null => ConfigValue::Ident("null".to_string()),
        e => without_expression(e.clone()).unwrap_or_else(|| ConfigValue::Expr(Box::new(e))),
    }
}

/// `e` as the value of a parameter that holds no expression: a literal, a name,
/// strings and names joined by `+`, or a list or a map of them. `None` for
/// another expression, and for `null` and a timestamp, which a parameter cannot
/// hold: the name of a constant that is one stays, and the validator refuses it
/// (E061), as the name of a constant that is no literal.
fn without_expression(e: Expr) -> Option<ConfigValue> {
    Some(match e {
        Expr::Bool(b) => ConfigValue::Bool(b),
        Expr::Int(n) => ConfigValue::Int(n),
        Expr::Float(f) => ConfigValue::Float(f),
        Expr::Str(s) => ConfigValue::Str(s),
        Expr::Duration(ns) => ConfigValue::Duration(ns),
        Expr::Unary {
            op: UnaryOp::Neg,
            expr,
        } => match *expr {
            Expr::Int(n) => ConfigValue::Int(n.checked_neg()?),
            Expr::Float(f) => ConfigValue::Float(-f),
            _ => return None,
        },
        // A field named `null`, between backticks, is no null.
        Expr::Ident(name) if name != "null" => ConfigValue::Ident(name),
        Expr::Binary {
            op: BinOp::Add,
            left,
            right,
        } => {
            let mut parts = Vec::new();
            for side in [*left, *right] {
                match without_expression(side)? {
                    ConfigValue::Concat(joined) => parts.extend(joined),
                    part @ (ConfigValue::Str(_) | ConfigValue::Ident(_)) => parts.push(part),
                    _ => return None,
                }
            }
            ConfigValue::Concat(parts)
        }
        Expr::Array(items) => {
            let items = items.into_iter().map(without_expression);
            ConfigValue::Array(items.collect::<Option<_>>()?)
        }
        Expr::Map(entries) => {
            let entries = entries.into_iter();
            let entries = entries.map(|(key, value)| Some((key, without_expression(value)?)));
            ConfigValue::Map(entries.collect::<Option<_>>()?)
        }
        _ => return None,
    })
}

/// The names a function body binds: its variables, its loop variables, and
/// what it assigns to.
fn locals(body: &[Spanned<Stmt>], bound: &mut HashSet<String>) {
    for s in body {
        match &s.node {
            Stmt::VarDecl { name, .. }
            | Stmt::ConstDecl { name, .. }
            | Stmt::Assignment { name, .. } => {
                bound.insert(name.clone());
            }
            Stmt::For { var, body, .. } => {
                bound.insert(var.clone());
                locals(body, bound);
            }
            Stmt::While { body, .. } => locals(body, bound),
            Stmt::If {
                then_branch,
                elif_branches,
                else_branch,
                ..
            } => {
                locals(then_branch, bound);
                for (_, branch) in elif_branches {
                    locals(branch, bound);
                }
                if let Some(branch) = else_branch {
                    locals(branch, bound);
                }
            }
            _ => {}
        }
    }
}

/// The statements of a function body, constants substituted. `depth` is
/// how deep the block sits in its declaration.
fn block(
    body: Vec<Spanned<Stmt>>,
    sub: &Substitution,
    bound: &Bound<'_>,
    depth: usize,
) -> Vec<Spanned<Stmt>> {
    body.into_iter()
        .map(|s| Spanned::new(body_stmt(s.node, sub, bound, depth), s.span))
        .collect()
}

fn body_stmt(node: Stmt, sub: &Substitution, bound: &Bound<'_>, depth: usize) -> Stmt {
    let e = |x: Expr| expr(x, sub, bound, depth);
    let inner = |b: Vec<Spanned<Stmt>>| block(b, sub, bound, depth + 1);
    match node {
        Stmt::Expr(x) => Stmt::Expr(e(x)),
        Stmt::VarDecl {
            mutable,
            name,
            ty,
            value,
        } => Stmt::VarDecl {
            mutable,
            name,
            ty,
            value: e(value),
        },
        Stmt::ConstDecl { name, ty, value } => Stmt::ConstDecl {
            name,
            ty,
            value: e(value),
        },
        Stmt::Assignment { name, value } => Stmt::Assignment {
            name,
            value: e(value),
        },
        Stmt::Return(value) => Stmt::Return(value.map(e)),
        Stmt::Emit { event_type, fields } => Stmt::Emit {
            event_type,
            fields: fields
                .into_iter()
                .map(|f| NamedArg {
                    name: f.name,
                    value: e(f.value),
                })
                .collect(),
        },
        Stmt::If {
            cond,
            then_branch,
            elif_branches,
            else_branch,
        } => Stmt::If {
            cond: e(cond),
            then_branch: inner(then_branch),
            elif_branches: elif_branches
                .into_iter()
                .map(|(c, b)| (e(c), inner(b)))
                .collect(),
            else_branch: else_branch.map(inner),
        },
        Stmt::For { var, iter, body } => Stmt::For {
            var,
            iter: e(iter),
            body: inner(body),
        },
        Stmt::While { cond, body } => Stmt::While {
            cond: e(cond),
            body: inner(body),
        },
        other => other,
    }
}

/// The steps' filters of a pattern, constants substituted, at every depth.
fn pattern_expr(
    pattern: SasePatternExpr,
    sub: &Substitution,
    bound: &Bound<'_>,
    results: &Results,
) -> SasePatternExpr {
    let all = |parts: Vec<SasePatternExpr>| -> Vec<SasePatternExpr> {
        parts
            .into_iter()
            .map(|p| pattern_expr(p, sub, bound, results))
            .collect()
    };
    match pattern {
        SasePatternExpr::Seq(items) => SasePatternExpr::Seq(
            items
                .into_iter()
                .map(|mut item| {
                    let event_type = item.event_type.trim_start_matches('!');
                    let bound = bound.over(results.read_as(event_type));
                    item.filter = item.filter.take().map(|f| expr(f, sub, &bound, 1));
                    item
                })
                .collect(),
        ),
        SasePatternExpr::FollowedBy(parts) => SasePatternExpr::FollowedBy(all(parts)),
        SasePatternExpr::And(parts) => SasePatternExpr::And(all(parts)),
        SasePatternExpr::Or(parts) => SasePatternExpr::Or(all(parts)),
    }
}

fn stream_source(
    source: StreamSource,
    sub: &Substitution,
    bound: &Bound<'_>,
    results: &Results,
) -> StreamSource {
    match source {
        StreamSource::IdentWithFilterAndAlias {
            name,
            filter,
            alias,
        } => StreamSource::IdentWithFilterAndAlias {
            filter: expr(filter, sub, &bound.over(results.read_as(&name)), 1),
            name,
            alias,
        },
        StreamSource::Sequence(mut decl) => {
            for step in &mut decl.steps {
                let bound = bound.over(results.read_as(&step.event_type));
                step.filter = step.filter.take().map(|f| expr(f, sub, &bound, 1));
            }
            StreamSource::Sequence(decl)
        }
        StreamSource::Timer(decl) => StreamSource::Timer(TimerDecl {
            interval: expr(decl.interval, sub, bound, 1),
            initial_delay: decl
                .initial_delay
                .map(|d| Box::new(expr(*d, sub, bound, 1))),
        }),
        StreamSource::Merge(decls) => StreamSource::Merge(
            decls
                .into_iter()
                .map(|mut decl| {
                    let bound = bound.over(results.read_as(&decl.source));
                    decl.filter = decl.filter.take().map(|f| expr(f, sub, &bound, 1));
                    decl
                })
                .collect(),
        ),
        StreamSource::Join(clauses) => StreamSource::Join(
            clauses
                .into_iter()
                .map(|mut clause| {
                    clause.on = clause.on.take().map(|on| expr(on, sub, bound, 1));
                    clause
                })
                .collect(),
        ),
        StreamSource::FromConnector {
            event_type,
            connector_name,
            params,
        } => StreamSource::FromConnector {
            event_type,
            connector_name,
            params: connector_params(params, sub, &Bound::default()),
        },
        other => other,
    }
}

fn stream_op(op: StreamOp, sub: &Substitution, bound: &Bound<'_>) -> StreamOp {
    let e = |x: Expr| expr(x, sub, bound, 1);
    let args = |a: Vec<NamedArg>| {
        a.into_iter()
            .map(|arg| NamedArg {
                name: arg.name,
                value: expr(arg.value, sub, bound, 1),
            })
            .collect()
    };
    match op {
        StreamOp::Where(x) => StreamOp::Where(e(x)),
        StreamOp::Filter(x) => StreamOp::Filter(e(x)),
        StreamOp::Having(x) => StreamOp::Having(e(x)),
        StreamOp::Within(x) => StreamOp::Within(e(x)),
        StreamOp::Limit(x) => StreamOp::Limit(e(x)),
        StreamOp::AllowedLateness(x) => StreamOp::AllowedLateness(e(x)),
        StreamOp::Emit {
            output_type,
            fields,
            target_context,
        } => StreamOp::Emit {
            output_type,
            fields: args(fields),
            target_context,
        },
        StreamOp::Tap(a) => StreamOp::Tap(args(a)),
        StreamOp::Watermark(a) => StreamOp::Watermark(args(a)),
        StreamOp::Log(a) => StreamOp::Log(args(a)),
        StreamOp::Print(xs) => StreamOp::Print(xs.into_iter().map(e).collect()),
        StreamOp::Select(items) => StreamOp::Select(
            items
                .into_iter()
                .map(|item| match item {
                    SelectItem::Alias(name, x) => SelectItem::Alias(name, e(x)),
                    field => field,
                })
                .collect(),
        ),
        StreamOp::Aggregate(items) => StreamOp::Aggregate(
            items
                .into_iter()
                .map(|item| AggItem {
                    alias: item.alias,
                    expr: e(item.expr),
                })
                .collect(),
        ),
        StreamOp::Window(w) => StreamOp::Window(WindowArgs {
            duration: e(w.duration),
            sliding: w.sliding.map(e),
            policy: w.policy,
            session_gap: w.session_gap.map(e),
            lag: w.lag.map(e),
        }),
        StreamOp::FollowedBy(mut clause) => {
            clause.filter = clause.filter.take().map(e);
            StreamOp::FollowedBy(clause)
        }
        StreamOp::Not(mut clause) => {
            clause.filter = clause.filter.take().map(e);
            StreamOp::Not(clause)
        }
        StreamOp::Process(x) => StreamOp::Process(e(x)),
        StreamOp::On(x) => StreamOp::On(e(x)),
        StreamOp::Map(x) => StreamOp::Map(e(x)),
        StreamOp::OnError(x) => StreamOp::OnError(e(x)),
        StreamOp::ToExpr(x) => StreamOp::ToExpr(e(x)),
        StreamOp::Distinct(x) => StreamOp::Distinct(x.map(e)),
        StreamOp::OrderBy(items) => StreamOp::OrderBy(
            items
                .into_iter()
                .map(|item| OrderItem {
                    expr: e(item.expr),
                    descending: item.descending,
                })
                .collect(),
        ),
        StreamOp::Pattern(def) => StreamOp::Pattern(PatternDef {
            name: def.name,
            matcher: e(def.matcher),
        }),
        StreamOp::Concurrent(a) => StreamOp::Concurrent(args(a)),
        StreamOp::Alert(a) => StreamOp::Alert(args(a)),
        StreamOp::Fork(paths) => StreamOp::Fork(
            paths
                .into_iter()
                .map(|path| ForkPath {
                    name: path.name,
                    ops: path
                        .ops
                        .into_iter()
                        .map(|op| stream_op(op, sub, bound))
                        .collect(),
                })
                .collect(),
        ),
        StreamOp::TrendAggregate(items) => StreamOp::TrendAggregate(
            items
                .into_iter()
                .map(|item| TrendAggItem {
                    alias: item.alias,
                    func: item.func,
                    arg: item.arg.map(e),
                })
                .collect(),
        ),
        StreamOp::Enrich(spec) => StreamOp::Enrich(EnrichSpec {
            connector_name: spec.connector_name,
            key_expr: Box::new(e(*spec.key_expr)),
            fields: spec.fields,
            cache_ttl: spec.cache_ttl.map(e),
            timeout: spec.timeout.map(e),
            fallback: spec.fallback.map(e),
        }),
        StreamOp::To {
            connector_name,
            params,
        } => StreamOp::To {
            connector_name,
            params: connector_params(params, sub, bound),
        },
        // No value: the name of a field, and settings.
        other @ (StreamOp::PartitionBy(_)
        | StreamOp::Collect
        | StreamOp::Any(_)
        | StreamOp::All
        | StreamOp::First
        | StreamOp::Context(_)
        | StreamOp::Score(_)
        | StreamOp::Forecast
        | StreamOp::SelectionMode(_)
        | StreamOp::EmissionMode(_)) => other,
    }
}

/// Substitute the constants of `sub` into `e`, except the names in `bound`.
/// `e` is `depth` levels deep in its statement.
fn expr(e: Expr, sub: &Substitution, bound: &Bound<'_>, depth: usize) -> Expr {
    let go = |x: Expr| expr(x, sub, bound, depth + 1);
    let boxed = |x: Box<Expr>| Box::new(expr(*x, sub, bound, depth + 1));
    match e {
        Expr::Ident(name) if !bound.contains(&name) => {
            sub.value(&name, depth).unwrap_or(Expr::Ident(name))
        }
        Expr::Binary { op, left, right } => Expr::Binary {
            op,
            left: boxed(left),
            right: boxed(right),
        },
        Expr::Unary { op, expr: inner } => Expr::Unary {
            op,
            expr: boxed(inner),
        },
        // The function position names a function, not a value: `lower(x)`
        // stays a call even if the program also has a constant `lower`.
        Expr::Call { func, args } => Expr::Call {
            func: match *func {
                Expr::Ident(name) => Box::new(Expr::Ident(name)),
                other => Box::new(go(other)),
            },
            args: args
                .into_iter()
                .map(|a| match a {
                    Arg::Positional(x) => Arg::Positional(go(x)),
                    Arg::Named(n, x) => Arg::Named(n, go(x)),
                })
                .collect(),
        },
        Expr::Member {
            expr: object,
            member,
        } => Expr::Member {
            expr: boxed(object),
            member,
        },
        Expr::OptionalMember {
            expr: object,
            member,
        } => Expr::OptionalMember {
            expr: boxed(object),
            member,
        },
        Expr::Index {
            expr: object,
            index,
        } => Expr::Index {
            expr: boxed(object),
            index: boxed(index),
        },
        Expr::Slice {
            expr: object,
            start,
            end,
        } => Expr::Slice {
            expr: boxed(object),
            start: start.map(boxed),
            end: end.map(boxed),
        },
        Expr::Array(items) => Expr::Array(items.into_iter().map(go).collect()),
        Expr::Map(entries) => Expr::Map(entries.into_iter().map(|(k, v)| (k, go(v))).collect()),
        Expr::If {
            cond,
            then_branch,
            else_branch,
        } => Expr::If {
            cond: boxed(cond),
            then_branch: boxed(then_branch),
            else_branch: boxed(else_branch),
        },
        Expr::Coalesce { expr: x, default } => Expr::Coalesce {
            expr: boxed(x),
            default: boxed(default),
        },
        Expr::Range {
            start,
            end,
            inclusive,
        } => Expr::Range {
            start: boxed(start),
            end: boxed(end),
            inclusive,
        },
        // A lambda's parameters shadow constants of the same name in its body.
        Expr::Lambda { params, body } => {
            let mut inner = bound.clone();
            inner.names.to_mut().extend(params.iter().cloned());
            let body = Box::new(expr(*body, sub, &inner, depth + 1));
            Expr::Lambda { params, body }
        }
        // So does a block's own `let`, from where it is bound on.
        Expr::Block { stmts, result } => {
            let mut inner = bound.clone();
            let stmts = stmts
                .into_iter()
                .map(|(name, ty, value, mutable)| {
                    let value = expr(value, sub, &inner, depth + 1);
                    inner.names.to_mut().insert(name.clone());
                    (name, ty, value, mutable)
                })
                .collect();
            let result = Box::new(expr(*result, sub, &inner, depth + 1));
            Expr::Block { stmts, result }
        }
        literal => literal,
    }
}
