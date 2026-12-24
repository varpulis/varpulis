//! The names that a constant and a result of the program both have.
//!
//! The parser puts a constant in the place of its name wherever nothing closer
//! binds that name: a step's alias, a parameter. What an event holds is known
//! here alone, by its [`Shape`]. Where the event that an expression reads holds
//! a result under the name of a constant, a reader may take the name for either,
//! and it is refused (E018): once for each expression, or at the declaration of
//! the constant where every event, or every match, holds something under that
//! name.
//!
//! What the shapes do not know keeps the value of the constant. So does a field
//! that the type of the event declares, which a warning says (W018).

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::rc::Rc;
use std::sync::Arc;

use super::args::{named_in, TOPIC};
use super::bodies::ONE_NAME;
use super::calls::{At, Mode};
use super::checks::{self, one_name};
use super::declared::Declared;
use super::results::{self, Body};
use super::shapes::{By, Emitted, Given, Shape, Shapes, Taken, OF_A_MATCH};
use super::{constants, Diagnostic, HostFunctions, RelatedSpan, Severity, Validator};
use crate::ast::{
    Arg, ConfigValue, ConnectorParam, Expr, NamedArg, Program, SelectItem, Stmt, StreamOp,
};
use crate::constant;
use crate::event::{every_event_has, TIME_KEY};
use crate::span::Span;

/// What gives an event something under the name of a constant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Giver<'p> {
    /// Every event has it, or every match: what that is.
    Every(&'static str),
    /// An operator of the stream that reads it.
    Operator(&'static str),
    /// The last operator of a stream that gives names.
    Stream(&'p str),
    /// An `emit T(...)` of a function.
    Function,
    /// The `.emit as T(...)` of a stream.
    EmitAs(&'p str, &'p str),
    /// A match, of the key of its steps.
    Match,
    /// A step, for whose event the name stands.
    Step,
    /// A source of a join, for whose events the name stands.
    Source,
    /// The type of the event, which declares it: in a topic, where the constant has
    /// nothing to give.
    Field,
}

impl Giver<'_> {
    /// What the name is there, beside the constant.
    fn gives(&self) -> String {
        match self {
            Self::Every(what) => (*what).to_string(),
            Self::Operator(op) => format!("what the `{op}` before gives"),
            Self::Stream(stream) => format!("a result of `{stream}`"),
            Self::Function => "a field that a function emits".to_string(),
            Self::EmitAs(ty, stream) => {
                format!("a field that the `.emit as {ty}(...)` of `{stream}` gives")
            }
            Self::Match => "the key of the match".to_string(),
            Self::Step => "the event of a step".to_string(),
            Self::Source => "the events of a source of the join".to_string(),
            Self::Field => "a field of the event".to_string(),
        }
    }
}

/// What every event has under `name`.
fn of_every_event(name: &str) -> Option<Giver<'static>> {
    every_event_has(name).then_some(Giver::Every(match name {
        TIME_KEY => "the time of every event",
        _ => "the type of every event",
    }))
}

/// Whether `name` stands for the event of one of `steps`: its alias, or its type
/// where it has none.
fn names_a_step(steps: &[Taken<'_>], name: &str) -> bool {
    let mut steps = steps.iter().filter(|step| !step.negated);
    steps.any(|step| step.alias.unwrap_or(step.event_type) == name)
}

/// Whether `e`, which `op` gives under the name of a constant, is what the
/// constant holds, `held`: `limit: limit`, or `limit: 50`. A window has it on each
/// of its events: `limit: last(limit)` is one of these.
fn is_itself(op: &str, e: &Expr, held: &Expr) -> bool {
    let e = match e {
        Expr::Call { func, args } if op == ".aggregate()" => match (&**func, &**args) {
            (Expr::Ident(name), [Arg::Positional(value)])
                if matches!(name.as_str(), "last" | "first" | "min" | "max") =>
            {
                value
            }
            _ => e,
        },
        e => e,
    };
    constant::is_same(e, held)
}

/// Whether one of `fields` is `name`, and not the constant of that name itself.
fn is_another(fields: &[NamedArg], name: &str, held: &Expr) -> bool {
    let mut fields = fields.iter().filter(|field| field.name == name);
    fields.any(|field| !is_itself("", &field.value, held))
}

/// Calls `f` with each constant that `e` names, at any depth: a name, a path from
/// one or an operation on some.
fn each_constant(e: &Expr, f: &mut dyn FnMut(&str)) {
    match e {
        // What is written there names constants alone. That of a text with names in
        // braces keeps the constant whose text it is.
        Expr::Constant(constant) => {
            let written = constant.written();
            constant::names(written).into_iter().for_each(&mut *f);
            each_constant(written, f);
        }
        e => e.each_child(&mut |child| each_constant(child, f)),
    }
}

/// The most types that are gone through, each given on by an `.emit as T()` from the
/// one before: a chain of them is as long as the program, and any may be read.
const MOST_GIVEN_ON: usize = 32;

/// The fields of an `emit T(...)` of a function, or of the `.emit as T(...)` of the
/// stream of this name.
type Emit<'p> = (Option<&'p str>, &'p [NamedArg]);

/// What a program gives by the type of an event, or through a function, which the
/// shape of the event does not say.
#[derive(Default)]
pub(super) struct Clashes<'p> {
    by_type: HashMap<&'p str, Vec<Emit<'p>>>,
    /// The events that the `.emit as T()` of a stream, which names no field, gives as
    /// they are, by that type.
    whole: HashMap<&'p str, Vec<(&'p str, Rc<Shape<'p>>)>>,
    functions: BTreeMap<&'p str, Body<'p>>,
    /// The names of the fields that the events of the program declare.
    declared: HashSet<&'p str>,
    /// The constants refused at their declarations.
    said: HashSet<String>,
    /// What [`Self::is_a_field`] found, by the name of the constant.
    fields: RefCell<HashMap<String, Fields<'p>>>,
}

/// Whether a name is a field of each event: held, so that no other event takes its
/// address.
type Fields<'p> = HashMap<*const Shape<'p>, (Rc<Shape<'p>>, bool)>;

impl<'p> Clashes<'p> {
    pub(super) fn of(v: &Validator, program: &'p Program, shapes: &Shapes<'p>) -> Self {
        let mut clashes = Self::default();
        if v.constants.is_empty() {
            return clashes;
        }
        clashes.functions = results::function_bodies(program);
        for (event_type, fields) in clashes.functions.values().flat_map(|body| &body.emits) {
            let of_the_type = clashes.by_type.entry(event_type).or_default();
            of_the_type.push((None, fields));
        }
        for stmt in &program.statements {
            match &stmt.node {
                Stmt::EventDecl { fields, .. } => {
                    let names = fields.iter().map(|field| field.name.as_str());
                    clashes.declared.extend(names);
                }
                Stmt::StreamDecl {
                    name, source, ops, ..
                } => {
                    let mut gets = None;
                    for (i, op) in ops.iter().enumerate() {
                        let StreamOp::Emit {
                            output_type: Some(event_type),
                            fields,
                            ..
                        } = op
                        else {
                            continue;
                        };
                        if fields.is_empty() {
                            let gets = gets
                                .get_or_insert_with(|| shapes.stream(v, name, source, ops).gets);
                            let of_the_type = clashes.whole.entry(event_type).or_default();
                            of_the_type.push((name, Rc::clone(&gets[i])));
                        } else {
                            let of_the_type = clashes.by_type.entry(event_type).or_default();
                            of_the_type.push((Some(name), fields));
                        }
                    }
                }
                _ => {}
            }
        }
        clashes
    }

    /// Calls `f` with each thing that gives `event` something under `name`, but
    /// for what gives it the constant of that name itself, which holds `held`; and
    /// for a `.select(name)`, with the event whose field it keeps.
    fn each_giver(
        &self,
        v: &Validator,
        event: &Shape<'p>,
        name: &str,
        held: &Expr,
        f: &mut dyn FnMut(Giver<'p>, Option<Rc<Shape<'p>>>),
    ) {
        if let Some(giver) = of_every_event(name).filter(|_| event.matcher().is_none()) {
            f(giver, None);
        }
        let mut seen = HashSet::new();
        // The events to look at, each with the `.emit as T()` that gives it whole, and
        // how many do, from one type to the next.
        let mut todo = vec![(event, None, 0)];
        while let Some((one, given_as, passed)) = todo.pop() {
            let mut f = |giver: Giver<'p>, kept| f(given_as.unwrap_or(giver), kept);
            // An `event` of the program has the name of the stream too: it comes
            // from outside with the field that is declared, and the constant is
            // read.
            let of = one.read_by_name();
            let is_declared = of.is_some_and(|of| v.declared.field(of, name).is_some());
            if is_declared || !seen.insert(std::ptr::from_ref(one)) {
                continue;
            }
            let is_read = std::ptr::eq(one, event) || given_as.is_some();
            if is_read && one.is_of_a_join() && one.under(name).is_some() {
                f(Giver::Source, None);
            }
            if names_a_step(&one.matched, name) {
                f(Giver::Step, None);
            }
            for given in one.origins().iter().filter(|given| given.gives(name)) {
                Self::each_item(given, name, held, &mut f);
            }
            for emitted in one.emitted.iter() {
                match *emitted {
                    // What its `event` declares comes from outside too.
                    Emitted::As(event_type) if v.declared.field(event_type, name).is_some() => {}
                    Emitted::As(event_type) => {
                        let all = self.by_type.get(event_type).into_iter().flatten();
                        for (stream, _) in all.filter(|(_, all)| is_another(all, name, held)) {
                            let giver = stream.map(|stream| Giver::EmitAs(event_type, stream));
                            f(giver.unwrap_or(Giver::Function), None);
                        }
                        // The type that is read says it, whatever gives its events.
                        let whole = self.whole.get(event_type).into_iter().flatten();
                        let whole = whole.filter(|_| passed < MOST_GIVEN_ON);
                        todo.extend(whole.map(|(stream, event)| {
                            let by = given_as.unwrap_or(Giver::EmitAs(event_type, stream));
                            (&**event, Some(by), passed + 1)
                        }));
                    }
                    Emitted::By(e) if self.is_emitted(e, name, held) => f(Giver::Function, None),
                    Emitted::By(_) => {}
                }
            }
            todo.extend(one.made_of().map(|event| (event, given_as, passed)));
        }
    }

    /// [`Self::each_giver`], of what `given` gives under `name`.
    fn each_item(
        given: &Given<'p>,
        name: &str,
        held: &Expr,
        f: &mut dyn FnMut(Giver<'p>, Option<Rc<Shape<'p>>>),
    ) {
        let (giver, op) = match given.by {
            By::Operator(op) => (Giver::Operator(op), op),
            By::Stream(stream, op) => (Giver::Stream(stream), op),
            By::Match | By::MatchOf(_) if OF_A_MATCH.contains(&name) => {
                (Giver::Every("what every match holds under that name"), "")
            }
            By::Match => (Giver::Match, ""),
            By::MatchOf(stream) => (Giver::Stream(stream), ""),
            // Those of a function are looked at by its type.
            By::Functions(_) | By::Timer | By::Pattern(_) => return,
        };
        let items = given.items.iter().filter(|(item, _)| *item == name);
        let mut items = items.map(|(_, e)| *e).peekable();
        // A key has no item.
        if items.peek().is_none() {
            return f(giver, None);
        }
        for e in items {
            match e {
                Some(e) if is_itself(op, e, held) => continue,
                Some(_) => return f(giver, None),
                None => return f(giver, given.got()),
            }
        }
    }

    /// Whether a function that `e` reaches, through any chain of calls, emits a
    /// field `name` that is not the constant `held`.
    fn is_emitted(&self, e: &Expr, name: &str, held: &Expr) -> bool {
        let mut todo = Vec::new();
        results::calls(e, &mut todo);
        let mut seen = HashSet::new();
        while let Some(function) = todo.pop() {
            let Some((function, body)) = self.functions.get_key_value(function) else {
                continue;
            };
            if seen.insert(function) {
                let mut emits = body.emits.iter();
                if emits.any(|(_, fields)| is_another(fields, name, held)) {
                    return true;
                }
                todo.extend(&body.calls);
            }
        }
        false
    }

    /// Whether the field `name` of `event`, that a `.select(name)` keeps, is
    /// another thing than the constant of that name, which holds `held`.
    fn is_a_field(&self, v: &Validator, event: Rc<Shape<'p>>, name: &str, held: &Expr) -> bool {
        let mut fields = self.fields.borrow_mut();
        let known = fields.entry(name.to_string()).or_default();
        // The events looked at, each with the place of the one that keeps its field.
        let mut seen: Vec<(*const Shape<'p>, Option<usize>)> = Vec::new();
        let mut todo = vec![(event, None)];
        while let Some((event, mut keeper)) = todo.pop() {
            let at = Rc::as_ptr(&event);
            let is_one = if let Some((_, found)) = known.get(&at) {
                *found
            } else {
                // Not so, unless one that it comes from says otherwise.
                known.insert(at, (Rc::clone(&event), false));
                seen.push((at, keeper));
                keeper = Some(seen.len() - 1);
                let is_given = event.origins().iter().any(|given| given.gives(name));
                // The parser keeps the name of a field that an event declares.
                let mut is_one = !is_given && self.declared.contains(name);
                self.each_giver(v, &event, name, held, &mut |_, kept| match kept {
                    Some(event) => todo.push((event, keeper)),
                    None => is_one = true,
                });
                is_one
            };
            if is_one {
                // So is it of each that keeps it. All the others looked at are done.
                while let Some((at, by)) = keeper.map(|place| seen[place]) {
                    known.entry(at).and_modify(|(_, found)| *found = true);
                    keeper = by;
                }
                return true;
            }
        }
        false
    }

    /// What gives something under `name` where `at` reads it, but for what gives
    /// it the constant of that name itself, which holds `held`.
    fn givers(
        &self,
        v: &Validator,
        name: &str,
        held: &Expr,
        at: At<'_, 'p>,
    ) -> BTreeSet<Giver<'p>> {
        let mut givers = BTreeSet::new();
        let Some(event) = at.event() else {
            return givers;
        };
        self.each_giver(v, event, name, held, &mut |giver, kept| {
            if kept.is_none_or(|event| self.is_a_field(v, event, name, held)) {
                givers.insert(giver);
            }
        });
        // Beside its own event, a `.not()` reads the match of a named pattern.
        if matches!(at.mode, Mode::Step(reads) if names_a_step(&reads.steps, name)) {
            givers.insert(Giver::Step);
        }
        givers
    }

    /// E018 on the constant `name`, read at `span` where `givers` give something
    /// under that name. Whether there is one.
    fn say(
        &mut self,
        v: &mut Validator,
        name: &str,
        givers: &BTreeSet<Giver<'p>>,
        span: Span,
    ) -> bool {
        let (Some(first), Some(declared)) = (givers.first(), v.constants.get(name)) else {
            return false;
        };
        let declared = declared.span;
        if !matches!(first, Giver::Every(_)) {
            let gives = match givers.len() {
                1 => first.gives(),
                _ => "a result that the stream reads".to_string(),
            };
            let message = format!("`{name}` says two things here: a constant, and {gives}");
            one_name(v, message, "rename one of them".to_string(), span, declared);
        } else if self.said.insert(name.to_string()) {
            v.diagnostics.push(Diagnostic {
                severity: Severity::Error,
                span: declared,
                message: format!(
                    "`{name}` says two things where a stream reads it: a constant, and {}",
                    first.gives()
                ),
                code: Some(ONE_NAME),
                hint: Some("give the constant another name".to_string()),
                related: vec![RelatedSpan {
                    span,
                    message: format!("`{name}` is read here"),
                }],
            });
        }
        true
    }

    /// E018 on `name`, read where `at` says, where it is a result there and a
    /// constant. Whether it is.
    fn refuse_name(&mut self, v: &mut Validator, name: &str, at: At<'_, 'p>, span: Span) -> bool {
        let Some(constant) = v.constants.get(name) else {
            return false;
        };
        let givers = self.givers(v, name, constant.held.literal(), at);
        self.say(v, name, &givers, span)
    }

    /// [`Self::refuse_name`], of a constant that has nothing to give a topic: a field
    /// that the type of the event declares may be meant.
    fn refuse_left(&mut self, v: &mut Validator, name: &str, at: At<'_, 'p>, span: Span) -> bool {
        let is_a_field = at.event().is_some_and(|event| event.fields.declares(name));
        self.refuse_name(v, name, at, span)
            || is_a_field && self.say(v, name, &BTreeSet::from([Giver::Field]), span)
    }

    /// E018 on each constant that `e` names, read where `at` says, that is a
    /// result there too, and W018 on each that is a declared field. Whether one is
    /// refused: what `e` says is not known then.
    pub(super) fn refuse(
        &mut self,
        v: &mut Validator,
        e: &Expr,
        at: At<'_, 'p>,
        span: Span,
    ) -> bool {
        let (false, Some(event)) = (v.constants.is_empty(), at.event()) else {
            return false;
        };
        let mut refused = false;
        each_constant(e, &mut |name| {
            if self.refuse_name(v, name, at, span) {
                refused = true;
            } else {
                constants::instead_of_a_field(v, event, false, name, span);
                for given in self.given_on(event) {
                    constants::instead_of_a_field(v, given, true, name, span);
                }
            }
        });
        refused
    }

    /// The events that an `.emit as T()` gives on as `event`, or as one that it is made
    /// of, from one such type to the next.
    fn given_on<'s>(&'s self, event: &'s Shape<'p>) -> Vec<&'s Shape<'p>> {
        let mut given = Vec::new();
        let mut seen = HashSet::new();
        let mut todo = vec![(event, 0)];
        while let Some((event, passed)) = todo.pop() {
            if passed == MOST_GIVEN_ON || !seen.insert(std::ptr::from_ref(event)) {
                continue;
            }
            for emitted in event.emitted.iter() {
                let whole = match emitted {
                    Emitted::As(event_type) => self.whole.get(event_type),
                    Emitted::By(_) => None,
                };
                for (_, event) in whole.into_iter().flatten() {
                    given.push(&**event);
                    todo.push((event, passed + 1));
                }
            }
            todo.extend(event.made_of().map(|event| (event, passed)));
        }
        given
    }

    /// [`Self::refuse`], of the topic of a `.to()`, which keeps the name of a
    /// constant that has no text, and that in the path to an entry that it has not.
    pub(super) fn refuse_in_a_topic(
        &mut self,
        v: &mut Validator,
        params: &[ConnectorParam],
        at: At<'_, 'p>,
        span: Span,
    ) -> bool {
        let topic = params.iter().find(|param| param.name == TOPIC);
        let parts = topic.map(|topic| match &topic.value {
            ConfigValue::Concat(parts) => parts.as_slice(),
            whole => std::slice::from_ref(whole),
        });
        let mut refused = false;
        for part in parts.unwrap_or_default() {
            refused |= match part {
                ConfigValue::Expr(e) => {
                    let mut names = constant::names(e).into_iter();
                    names.any(|name| {
                        at.leaves_a_constant(name) && self.refuse_left(v, name, at, span)
                    }) || self.refuse(v, e, at, span)
                }
                ConfigValue::Ident(name) if at.leaves_a_constant(name) => {
                    self.refuse_left(v, name, at, span)
                }
                _ => false,
            };
        }
        refused
    }

    /// E018 on each constant that the text of an `.alert()` names in braces and
    /// that is a result there too. Whether there is one.
    pub(super) fn refuse_in_a_text(
        &mut self,
        v: &mut Validator,
        text: &str,
        at: At<'_, 'p>,
        span: Span,
    ) -> bool {
        let mut refused = false;
        for (_, name) in named_in(text) {
            let name = name.split('.').next().unwrap_or(name);
            refused |= at.leaves_a_constant(name) && self.refuse_name(v, name, at, span);
        }
        refused
    }

    /// E018 on the field `name` that a `.select(name)` names by its place, where a
    /// constant has that name. It is the field where an event of the program
    /// declares it, and where an operator, a stream or a function gives it: not so
    /// of the match of a join, nor of a type that an `.emit as T(...)` alone gives.
    pub(super) fn refuse_field(
        &mut self,
        v: &mut Validator,
        name: &str,
        at: At<'_, 'p>,
        span: Span,
    ) -> bool {
        let (Some(constant), Some(event)) = (v.constants.get(name), at.event()) else {
            return false;
        };
        if self.declared.contains(name) || !at.leaves_a_constant(name) {
            return false;
        }
        let givers = self.givers(v, name, constant.held.literal(), at);
        let is_unsure = |giver: &Giver<'_>| matches!(giver, Giver::Every(_) | Giver::EmitAs(..));
        (event.is_of_a_join() || givers.iter().any(is_unsure)) && self.say(v, name, &givers, span)
    }
}

/// Gives each `.select(LIMIT)` of `program` that names a constant by its place the
/// value of that constant under its name, as `.select(LIMIT: LIMIT)` does, but
/// where an event of the program declares a field of that name, and where the event
/// it reads holds one: that field is named then.
#[doc(hidden)]
pub fn put_by_place(program: &mut Program) {
    let mut v = Validator::new("", &HostFunctions::default());
    v.declared = Rc::new(Declared::of(program));
    checks::pass1_declarations(&mut v, program);
    let shapes = Shapes::of(program, &v);
    let clashes = Clashes::of(&v, program, &shapes);
    let mut constants = Vec::new();
    for (place, stmt) in program.statements.iter().enumerate() {
        let Stmt::StreamDecl {
            name, source, ops, ..
        } = &stmt.node
        else {
            continue;
        };
        let reads = shapes.stream(&v, name, source, ops);
        for (i, (op, event)) in ops.iter().zip(reads.gets).enumerate() {
            let StreamOp::Select(items) = op else {
                continue;
            };
            for (j, item) in items.iter().enumerate() {
                let SelectItem::Field(name) = item else {
                    continue;
                };
                let Some(held) = v.constants.get(name).map(|constant| &constant.held) else {
                    continue;
                };
                if !clashes.is_a_field(&v, Rc::clone(&event), name, held.literal()) {
                    let read = held.written_as(Expr::Ident(name.clone()));
                    constants.push(((place, i, j), Arc::new(read)));
                }
            }
        }
    }
    drop((shapes, clashes));
    for ((place, i, j), read) in constants {
        let Stmt::StreamDecl { ops, .. } = &mut program.statements[place].node else {
            continue;
        };
        if let StreamOp::Select(items) = &mut ops[i] {
            if let SelectItem::Field(name) = &mut items[j] {
                items[j] = SelectItem::Alias(std::mem::take(name), Expr::Constant(read));
            }
        }
    }
}
