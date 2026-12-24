//! Top-level constants: what each holds, in the place of its name.
//!
//! A `let` or a `const` declared at the top level holds a value that is known
//! when the program is read ([`varpulis_core::constant`]): a literal, or an
//! expression of literals, of other constants and of operators, wherever in
//! the program those are declared. A name means that value wherever the program
//! writes it: in what a stream evaluates (its source, its operators, a
//! `.select(user, LIMIT)`, the text of an `.alert()` that names it in braces,
//! the branches of a merge, the `on` of a join), in a named pattern, in the body
//! of a function, in the parameters of a `connector`, of a `.from()` and of a
//! `.to()`, and in the value of another `let` or of a `var`. So a constant reads
//! the same in `.within(W)` as its value in `.within(2 * 5s)`.
//!
//! An [`Expr::Constant`] takes the place of the name, or of the path from it to an
//! entry, `LIMITS.high`: it says what is written there, and shares what the
//! constant holds with every other place that reads it. A program holds a constant
//! once, however many read it. The topic of a `connector`, of a `.from()` and of a
//! `.to()` says so too. Another parameter holds the value alone.
//!
//! The name is left alone where something closer binds it: a sequence alias, a
//! lambda parameter, a block's own `let`, the parameters of a function and the
//! names its body assigns, a merge branch's and a join source's name; in the
//! function position of a call; and where it is the name of a field, in a key,
//! `.partition_by(user)`, and in a `.select(user)` when an event declares
//! `user`, or when the event read there holds a result of that name. A `var` is
//! never substituted, since its value can change, nor is a constant whose value
//! is a call, which the checker refuses where something reads it.
//!
//! A result may have the name of a constant too: after
//! `.aggregate(total: sum(x))`, `total` is the sum. The checker knows what each
//! event holds, and refuses the name there (E018).

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use varpulis_core::ast::*;
use varpulis_core::constant::{self, Constant, NoLiteral, MOST_VALUES};
use varpulis_core::floats::Floats;
use varpulis_core::limits::MAX_VALUE_DEPTH;
use varpulis_core::span::Spanned;
use varpulis_core::types::Type;
use varpulis_core::validate::args::{named_in, read_by, MESSAGE, TOPIC};
use varpulis_core::validate::names::{of_the_events, of_the_steps};
use varpulis_core::validate::put_by_place;

use crate::error::{ParseError, ParseResult};
use crate::optimize::{fold, fold_path, is_of_a_constant, named, values_read};

/// Puts each top-level constant wherever the program reads it.
///
/// Refused, at the declaration or the statement that would hold it: a constant
/// that nests deeper than a value of the engine does ([`MAX_VALUE_DEPTH`]), for
/// `const k1 = [k0]`, `const k2 = [k1]`, ... nests one level per line; and
/// constants that take more than [`MOST_VALUES`] from each other and for the
/// texts that name them. A use in an expression of a stream is not counted: a
/// list of 10 000 indicators read by 100 streams is held once.
pub(crate) fn propagate(mut program: Program) -> ParseResult<Program> {
    let mut floats = Floats::default();
    floats.add(&program);
    let mut constants = Constants {
        known: HashMap::new(),
        room: MOST_VALUES,
        by_place: false,
    };
    constants.gather(&mut program.statements, &floats)?;
    for s in &mut program.statements {
        let read = constants.statement(&mut s.node);
        read.map_err(|TooLarge| too_large(s.span.start))?;
    }
    if constants.by_place {
        put_by_place(&mut program);
    }
    Ok(program)
}

/// The constants would take more than [`MOST_VALUES`] from each other, and for
/// the texts that name them.
struct TooLarge;

/// The error for the statement at `position` where they do.
fn too_large(position: usize) -> ParseError {
    let message = format!(
        "The constants of the program, read in each other and in its texts, hold more than \
         {MOST_VALUES} values"
    );
    ParseError::InvalidToken { position, message }
}

/// The name, the declared type and the value of `stmt`, when it is a `let` or
/// a `const`.
fn declared(stmt: &mut Stmt) -> Option<(&str, Option<&Type>, &mut Expr)> {
    match stmt {
        Stmt::VarDecl {
            mutable: false,
            name,
            ty,
            value,
        }
        | Stmt::ConstDecl { name, ty, value } => Some((name, ty.as_ref(), value)),
        _ => None,
    }
}

/// The names of constants that something closer binds where an expression is
/// written: aliases, sources, parameters and variables.
type Bound = HashSet<String>;

/// The constants known so far.
struct Constants {
    /// Each as its name alone reads it.
    known: HashMap<String, Arc<Constant>>,
    /// How many more values they may take ([`MOST_VALUES`]).
    room: usize,
    /// A `.select(LIMIT)` names one by its place.
    by_place: bool,
}

impl Constants {
    /// Takes in the top-level `let` and `const` values that are known when the
    /// program is read. Each declaration then holds its constant, or, where that
    /// takes more than arithmetic, its expression with the constants it reads. A
    /// name declared `var` anywhere is left out.
    fn gather(&mut self, statements: &mut [Spanned<Stmt>], floats: &Floats) -> ParseResult<()> {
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
        // Of two of one name, which the checker refuses unless they say the same
        // (E018), the first.
        let mut places: HashMap<String, usize> = HashMap::new();
        let mut path = Vec::new();
        for (at, s) in statements.iter_mut().enumerate() {
            if let Some((name, ..)) = declared(&mut s.node) {
                if !mutable.contains(name) {
                    places.entry(name.to_string()).or_insert(at);
                    path.push(at);
                }
            }
        }
        // Each constant after those it reads. One of a circle is read before it is
        // known: its name stays there.
        path.reverse();
        let mut seen = HashSet::new();
        let mut known = HashSet::new();
        while let Some(&at) = path.last() {
            let Spanned { node, span } = &mut statements[at];
            let Some((name, ty, value)) = declared(node) else {
                break;
            };
            if seen.insert(at) {
                let reads = constant::names(value).into_iter();
                let reads = reads.filter_map(|name| places.get(name).copied());
                path.extend(reads.filter(|at| !seen.contains(at)));
                continue;
            }
            path.pop();
            if !known.insert(at) {
                continue;
            }
            let ty = ty.filter(|ty| floats.holds(ty));
            let held = self.hold(value, ty, floats);
            let held = held.map_err(|TooLarge| too_large(span.start))?;
            let Some(held) = held.filter(|_| places.get(name) == Some(&at)) else {
                continue;
            };
            if held.size().depth - 1 > MAX_VALUE_DEPTH {
                let message = format!(
                    "The constant `{name}` nests lists or maps deeper than {MAX_VALUE_DEPTH} \
                     levels, the most that a value has"
                );
                let position = span.start;
                return Err(ParseError::InvalidToken { position, message });
            }
            let read = held.written_as(Expr::Ident(name.to_string()));
            self.known.insert(name.to_string(), Arc::new(read));
        }
        Ok(())
    }

    /// The constant whose declaration gives it the value `declared`, which then
    /// holds it: as a type `of_floats` has it, 5.0 for `const N: float = 5`
    /// ([`Floats`]). `None` for an expression that is no literal, which the
    /// checker judges and the engine evaluates.
    fn hold(
        &mut self,
        declared: &mut Expr,
        of_floats: Option<&Type>,
        floats: &Floats,
    ) -> Result<Option<Arc<Constant>>, TooLarge> {
        self.put(declared, &Bound::new());
        // The name of another alone, or the path to an entry: it holds what that one
        // does, once more.
        if let (Expr::Constant(other), None) = (&*declared, of_floats) {
            return Ok(Some(Arc::clone(other)));
        }
        let left = self.room.checked_sub(values_read(declared));
        self.room = left.ok_or(TooLarge)?;
        let is_literal =
            std::ptr::eq(declared.literal(), declared) && constant::size(declared).is_some();
        let mut literal = constant::work_out(declared, &mut self.room);
        // `const LEVELS: [float] = 1..4` holds floats: its range is a list.
        if of_floats.is_some() && literal.as_deref().is_ok_and(constant::has_a_range) {
            let list = constant::value(declared, &mut self.room);
            literal = list.map(|list| Cow::Owned(constant::literal_of(&list)));
        }
        let mut literal = match literal {
            Ok(literal) => literal.into_owned(),
            Err(NoLiteral::TooLarge) => return Err(TooLarge),
            Err(NoLiteral::WithoutValue(_) | NoLiteral::Computed(_)) => return Ok(None),
        };
        if let Some(ty) = of_floats {
            floats.hold_literal(&mut literal, ty);
        }
        fold(&mut literal);
        let Some(mut constant) = Constant::new(literal) else {
            return Ok(None);
        };
        if of_floats.is_none() && !is_literal {
            constant = constant.written_as(declared.clone());
        }
        let constant = Arc::new(constant);
        *declared = Expr::Constant(Arc::clone(&constant));
        Ok(Some(constant))
    }

    /// Those of `names` that are constants.
    fn bound<'n>(&self, names: impl IntoIterator<Item = &'n str>) -> Bound {
        let names = names.into_iter();
        let constants = names.filter(|name| self.known.contains_key(*name));
        constants.map(str::to_string).collect()
    }

    /// The constant that `name` stands for, but where it is one of `bound`.
    fn of(&self, name: &str, bound: &Bound) -> Option<Expr> {
        let constant = self.known.get(name).filter(|_| !bound.contains(name))?;
        Some(Expr::Constant(Arc::clone(constant)))
    }

    /// Puts each constant that `e` reads in the place of its name, or of the path
    /// from it to an entry, but for those of `bound`.
    fn put(&self, e: &mut Expr, bound: &Bound) {
        match e {
            Expr::Ident(name) => {
                if let Some(constant) = self.of(name, bound) {
                    *e = constant;
                }
            }
            Expr::Call { func, args } => {
                match &mut **func {
                    // The function position names a function, not a value: `lower(x)`
                    // stays a call even if the program also has a constant `lower`.
                    Expr::Ident(_) => {}
                    // A method, and no entry of that name.
                    Expr::Member { expr, .. } | Expr::OptionalMember { expr, .. } => {
                        self.put(expr, bound);
                    }
                    func => self.put(func, bound),
                }
                for Arg::Positional(arg) | Arg::Named(_, arg) in args {
                    self.put(arg, bound);
                }
            }
            // A lambda's parameters shadow constants of the same name in its body.
            Expr::Lambda { params, body } => {
                let mut inner = self.bound(params.iter().map(String::as_str));
                inner.extend(bound.iter().cloned());
                self.put(body, &inner);
            }
            // So does a block's own `let`, from where it is bound on.
            Expr::Block { stmts, result } => {
                let mut inner = bound.clone();
                for (name, _, value, _) in stmts {
                    self.put(value, &inner);
                    inner.insert(name.clone());
                }
                self.put(result, &inner);
            }
            e => {
                e.each_child_mut(&mut |child| self.put(child, bound));
                if is_of_a_constant(e) {
                    fold_path(e);
                }
            }
        }
    }

    /// [`Self::put`], in what `stmt` holds, but for the declaration of a constant.
    fn statement(&mut self, stmt: &mut Stmt) -> Result<(), TooLarge> {
        match stmt {
            Stmt::StreamDecl { source, ops, .. } => {
                let bound = self.bound(of_the_events(source, ops));
                for e in source.expressions_mut() {
                    self.put(e, &bound);
                }
                if let StreamSource::FromConnector { params, .. } = source {
                    self.put_in_parameters(params, None);
                }
                for op in ops {
                    self.operator(op, &bound)?;
                }
            }
            Stmt::PatternDecl { expr, within, .. } => {
                let bound = self.bound(of_the_steps(expr));
                let steps = expr.items_mut().into_iter();
                let filters = steps.filter_map(|step| step.filter.as_mut());
                for e in filters.chain(within) {
                    self.put(e, &bound);
                }
            }
            // A function a stream calls reads the constants too. Its parameters
            // and its own variables win over a constant of the same name, in
            // the whole body: they share one scope at run time.
            Stmt::FnDecl { params, body, .. } => {
                let mut names: Vec<&str> = params.iter().map(|p| p.name.as_str()).collect();
                locals(body, &mut names);
                let bound = self.bound(names);
                for s in body {
                    s.node.each_expr_mut(&mut |e| self.put(e, &bound));
                }
            }
            Stmt::ConnectorDecl { params, .. } => self.put_in_parameters(params, None),
            // What a `var` starts with, and what the program gives it next.
            Stmt::VarDecl {
                mutable: true,
                value,
                ..
            }
            | Stmt::Assignment { value, .. } => self.put(value, &Bound::new()),
            _ => {}
        }
        Ok(())
    }

    /// [`Self::put`], in what `op` holds.
    fn operator(&mut self, op: &mut StreamOp, bound: &Bound) -> Result<(), TooLarge> {
        match &mut *op {
            // The name of a field.
            StreamOp::PartitionBy(_) => {}
            StreamOp::To { params, .. } => self.put_in_parameters(params, Some(bound)),
            StreamOp::Fork(paths) => {
                for op in paths.iter_mut().flat_map(|path| &mut path.ops) {
                    self.operator(op, bound)?;
                }
            }
            op => {
                for e in op.expressions_mut() {
                    self.put(e, bound);
                }
            }
        }
        match op {
            StreamOp::Select(items) => {
                let mut fields = items.iter().filter_map(|item| match item {
                    SelectItem::Field(name) => Some(name),
                    SelectItem::Alias(..) => None,
                });
                self.by_place |= fields.any(|name| self.known.contains_key(name));
            }
            StreamOp::Alert(args) => {
                for arg in args.iter_mut().filter(|arg| arg.name == MESSAGE) {
                    fold(&mut arg.value);
                    self.put_in_a_text(&mut arg.value, bound)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Puts the value of each constant that the text of `message`, that of an
    /// `.alert()`, names in braces, `{LIMIT}` or `{LIMITS.high}`, in the place of
    /// the name, as the engine writes the value of a field there. A name stays
    /// where the text that would take its place has one in braces, which the
    /// engine would read.
    fn put_in_a_text(&mut self, message: &mut Expr, bound: &Bound) -> Result<(), TooLarge> {
        let Expr::Str(text) = message.literal() else {
            return Ok(());
        };
        let mut put = String::new();
        let mut from = 0;
        for (open, name) in named_in(text) {
            let mut read = read_by(name, |first| {
                let constant = self.of(first, bound);
                constant.unwrap_or_else(|| Expr::Ident(first.to_string()))
            });
            fold(&mut read);
            match constant::text(&read, &mut self.room) {
                Ok(value) if named_in(&value).next().is_none() => {
                    put.push_str(&text[from..open]);
                    put.push_str(&value);
                    from = open + name.len() + "{}".len();
                }
                Err(NoLiteral::TooLarge) => return Err(TooLarge),
                Ok(_) | Err(NoLiteral::WithoutValue(_) | NoLiteral::Computed(_)) => {}
            }
        }
        if from > 0 {
            put.push_str(&text[from..]);
            if let Some(whole) = Constant::new(Expr::Str(put.into())) {
                *message = Expr::Constant(Arc::new(whole.written_as(message.clone())));
            }
        }
        Ok(())
    }

    /// Puts what each constant that `params` name holds in the place of its name:
    /// those of a `connector`, of a `.from()` or of a `.to()`, read when the program
    /// loads. The topic of a `.to()` is read on an event, where `of_an_event` are
    /// other names.
    fn put_in_parameters(&self, params: &mut [ConnectorParam], of_an_event: Option<&Bound>) {
        let at_load = Bound::new();
        for param in params {
            let is_a_topic = param.name == TOPIC;
            let read = Parameter {
                constants: self,
                bound: of_an_event.filter(|_| is_a_topic).unwrap_or(&at_load),
                is_a_topic,
            };
            let value = std::mem::replace(&mut param.value, ConfigValue::Bool(false));
            param.value = read.value(value);
        }
    }
}

/// How the value of a parameter is read.
struct Parameter<'a> {
    constants: &'a Constants,
    bound: &'a Bound,
    /// It is a topic, which says which of its parts are constants. Any other
    /// parameter holds their values.
    is_a_topic: bool,
}

impl Parameter<'_> {
    /// `value`, with what each constant holds in the place of its name.
    fn value(&self, value: ConfigValue) -> ConfigValue {
        let go = |value: ConfigValue| self.value(value);
        match value {
            ConfigValue::Ident(name) => {
                let constant = self.constants.of(&name, self.bound);
                let held = constant.and_then(|constant| self.without_expression(&constant));
                held.unwrap_or(ConfigValue::Ident(name))
            }
            ConfigValue::Array(items) => ConfigValue::Array(items.into_iter().map(go).collect()),
            ConfigValue::Map(entries) => {
                let entries = entries.into_iter();
                ConfigValue::Map(entries.map(|(key, value)| (key, go(value))).collect())
            }
            ConfigValue::Concat(parts) => self
                .joined(parts.into_iter().map(go))
                .unwrap_or_else(|sum| ConfigValue::Expr(Box::new(sum))),
            ConfigValue::Expr(e) => match self.known(*e) {
                Expr::Null => ConfigValue::Ident("null".to_string()),
                mut e => self.without_expression(&e).unwrap_or_else(|| {
                    if !self.is_a_topic {
                        write_out(&mut e);
                    }
                    ConfigValue::Expr(Box::new(e))
                }),
            },
            // Each by its name: a new form is to say here what it holds.
            ConfigValue::Str(_)
            | ConfigValue::Bool(_)
            | ConfigValue::Int(_)
            | ConfigValue::Float(_)
            | ConfigValue::Duration(_) => value,
        }
    }

    /// `e` with the literal that each part stands for when the program loads, in
    /// the place of that part: the whole, an item of a list or of a map, or a
    /// side of a `+`.
    ///
    /// The rest stays, and the validator refuses it (E061): as the program writes
    /// it, what calls a function or reads an event, the path to an entry that a
    /// constant does not hold, and what no parameter holds; with its constants, an
    /// operation that has no value on them.
    fn known(&self, mut e: Expr) -> Expr {
        let is_a_sum = matches!(e, Expr::Binary { op: BinOp::Add, .. });
        if is_a_sum || matches!(e, Expr::Array(_) | Expr::Map(_)) {
            e.each_child_mut(&mut |part| {
                *part = self.known(std::mem::replace(part, Expr::Null));
            });
            return e;
        }
        let mut read = e.clone();
        self.constants.put(&mut read, self.bound);
        let is_a_path = matches!(
            e,
            Expr::Member { .. } | Expr::OptionalMember { .. } | Expr::Index { .. }
        );
        let literal = match constant::work_out(&read, &mut { MOST_VALUES }) {
            Ok(literal) => literal.into_owned(),
            Err(NoLiteral::WithoutValue(_)) if !is_a_path => return read,
            Err(_) => return e,
        };
        match (ConfigValue::of_literal(&literal), &read) {
            (Some(_), Expr::Constant(_)) => read,
            (Some(_), _) => named(read, literal),
            (None, _) => e,
        }
    }

    /// `e` as the value of a parameter that holds no expression: a literal, a
    /// name, what `+` joins to a text, or a list or a map of them. `None` for
    /// another expression, and for `null`, a timestamp and a range, which a
    /// parameter cannot hold: the name of a constant that is one stays, and the
    /// validator refuses it (E061), as the name of a constant that is no literal.
    fn without_expression(&self, e: &Expr) -> Option<ConfigValue> {
        let go = |e: &Expr| self.without_expression(e);
        Some(match e {
            // A field named `null`, between backticks, is no null.
            Expr::Ident(name) if name != "null" => ConfigValue::Ident(name.clone()),
            Expr::Binary {
                op: BinOp::Add,
                left,
                right,
            } => self.joined([go(left)?, go(right)?]).ok()?,
            Expr::Array(items) => ConfigValue::Array(items.iter().map(go).collect::<Option<_>>()?),
            Expr::Map(entries) => {
                let entries = entries.iter();
                let entries = entries.map(|(key, value)| Some((key.clone(), go(value)?)));
                ConfigValue::Map(entries.collect::<Option<_>>()?)
            }
            Expr::Constant(_) if self.is_a_topic => {
                ConfigValue::of_literal(e)?;
                ConfigValue::Expr(Box::new(e.clone()))
            }
            e => ConfigValue::of_literal(e)?,
        })
    }

    /// What `+` makes of `parts`, from the first on: two numbers and two
    /// durations add, and a text takes what is beside it. The sum, where it has
    /// no value: `5s + 3`.
    fn joined(&self, parts: impl IntoIterator<Item = ConfigValue>) -> Result<ConfigValue, Expr> {
        let quantity = |part: &ConfigValue| match part {
            ConfigValue::Int(n) => Some(Box::new(Expr::Int(*n))),
            ConfigValue::Float(f) => Some(Box::new(Expr::Float(*f))),
            ConfigValue::Duration(ns) => Some(Box::new(Expr::Duration(*ns))),
            ConfigValue::Expr(e) => match e.literal() {
                Expr::Int(_) | Expr::Float(_) | Expr::Duration(_) => Some(e.clone()),
                _ => None,
            },
            _ => None,
        };
        let mut all: Vec<ConfigValue> = Vec::new();
        for part in parts {
            let two = match &all[..] {
                [only] => quantity(only).zip(quantity(&part)),
                _ => None,
            };
            match (two, part) {
                (Some((left, right)), _) => {
                    let op = BinOp::Add;
                    let sum = Expr::Binary { op, left, right };
                    let value =
                        constant::value(&sum, &mut 0).map(|value| constant::literal_of(&value));
                    let value = value.ok().map(|value| named(sum.clone(), value));
                    let value = value.and_then(|value| self.without_expression(&value));
                    all = vec![value.ok_or(sum)?];
                }
                (None, ConfigValue::Concat(joined)) => all.extend(joined),
                (None, part) => all.push(part),
            }
        }
        Ok(match <[ConfigValue; 1]>::try_from(all) {
            Ok([only]) => only,
            Err(all) => ConfigValue::Concat(all),
        })
    }
}

/// Writes what each constant that `e` names holds in the place of its name.
fn write_out(e: &mut Expr) {
    if let Expr::Constant(constant) = e {
        *e = constant.literal().clone();
    }
    e.each_child_mut(&mut write_out);
}

/// Adds to `names` those that a function body binds: its variables, its loop
/// variables, and what it assigns to.
fn locals<'b>(body: &'b [Spanned<Stmt>], names: &mut Vec<&'b str>) {
    for s in body {
        match &s.node {
            Stmt::VarDecl { name, .. }
            | Stmt::ConstDecl { name, .. }
            | Stmt::Assignment { name, .. } => names.push(name),
            Stmt::For { var, body, .. } => {
                names.push(var);
                locals(body, names);
            }
            Stmt::While { body, .. } => locals(body, names),
            Stmt::If {
                then_branch,
                elif_branches,
                else_branch,
                ..
            } => {
                locals(then_branch, names);
                for (_, branch) in elif_branches {
                    locals(branch, names);
                }
                locals(else_branch.as_deref().unwrap_or_default(), names);
            }
            _ => {}
        }
    }
}
