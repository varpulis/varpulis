//! The calls of an expression, wherever it is written: each names a function
//! the engine runs, with the arguments it reads, and has a value on some
//! event.
//!
//! A call without a value makes a `.where()` drop every event and leaves its
//! field out of every `.emit()`: the rule loads and never fires. Refused
//! here:
//! - a function or a method the engine does not know (E050), and one called
//!   with more or fewer arguments than it reads, or with a name that is not
//!   that of the parameter at its place (E051);
//! - an aggregate where nothing gives it several values (E053): `count()`,
//!   `stddev(v)` or `sum(v)` of a number outside an `.aggregate()`,
//!   `sum(b.x * 2)` of a closure's alias, which reads its last event;
//! - the events of a step, read in the condition of a step (E054):
//!   `count(f)`, `f.LEN`, `first(f)`, `f[0]`, `sum(f.x)` are known once the
//!   match is whole.
//!
//! So is the call of a function that reaches an `emit`, anywhere but in a
//! `.process()`, which alone gives the event (E019).
//!
//! The walk is the one of [`super::values`], which visits every expression
//! of a program; [`super::shapes`] says what an expression can read where it
//! is written. A field that no declaration types may hold a list, and
//! `sum(x)` of it is not refused, but for a field of an event a closure
//! took: `sum(b.x)` is over the events, and is that of a list the last one
//! holds once the event declares it. An alias that no call here looks at is
//! left to [`super::given`].

use std::collections::{BTreeMap, BTreeSet, HashSet};

use super::args::render;
use super::bodies::DOES_NOTHING;
use super::builtins::{
    self, Gives, Signature, AGGREGATE_FUNCTIONS, BUILTIN_FUNCTIONS, OVER_A_STEP,
};
use super::called::{Aliases, Called, CalledFor};
use super::kinds::Kinds;
use super::shapes::{Held, Reads, Shape, StepReads, Taken, MATCH_NUMBERS};
use super::suggest::{suggest, usual_name};
use super::values::{is_no_integer, is_past_the_integers, NO_VALUE, WRITE_AN_INTEGER};
use super::{backslashes, given, Diagnostic, RelatedSpan, Severity, Validator};
use crate::ast::{Arg, BinOp, Expr, UnaryOp};
use crate::beside::Time;
use crate::span::Span;
use crate::types::Type;

/// A function or a method the engine does not know.
const UNKNOWN_FUNCTION: &str = "E050";
/// A call with other arguments than the function reads.
const WRONG_ARGUMENTS: &str = "E051";
/// An aggregate where nothing gives it several values.
const NOT_AGGREGATED: &str = "E053";
/// The events of a step, read in the condition of a step.
const READ_ON_A_STEP: &str = "E054";
/// `first(b.x)` where an operator reads the match ([`super::names`]).
const FIRST_OF_A_FIELD: &str = "E046";

/// The functions that compute from a list, which an event is not.
const OF_A_LIST: &[&str] = &[
    "count",
    "sum",
    "avg",
    "min",
    "max",
    "first",
    "last",
    "variance",
    "sort",
    "unique",
    "reverse",
    "pop",
    "push",
    "flatten",
    "sliding_pairs",
    "join",
];

/// The functions of numbers: an argument that is a list leaves them without
/// a value.
const OF_NUMBERS: &[&str] = &[
    "abs", "sqrt", "floor", "ceil", "round", "log", "log10", "exp", "pow", "sin", "cos", "tan",
    "clamp",
];

/// Where an expression is read, in the walk over it.
#[derive(Clone, Copy)]
pub(super) struct At<'a, 'p> {
    pub(super) mode: Mode<'a, 'p>,
    /// In the body of a function, the events it is called for, whose fields
    /// it reads ([`super::called`]): `mode` tells nothing of them.
    pub(super) called: Option<CalledFor<'a, 'p>>,
    /// The expression that holds it, and whether the checks of its calls
    /// refused it.
    pub(super) held: Option<(&'a Expr, bool)>,
    pub(super) used: Use<'a>,
    /// The names bound around it, by a lambda or a block.
    bound: Option<&'a Bound<'a, 'p>>,
    /// In the body of a function, the names its statements bind so far.
    locals: Option<&'a HashSet<&'a str>>,
    /// Those that the loops around bind, before this place or after it.
    again: Option<&'a HashSet<&'a str>>,
    /// In the body of a function, the aliases of the matches it is called for.
    aliases: Option<&'a Aliases<'a>>,
    /// In the body of a function, its calls.
    pub(super) calls: Option<&'a Called<'p>>,
    /// In a stream or a pattern, the names that stand for its events
    /// ([`super::names::of_the_events`]).
    events: Option<&'a BTreeSet<&'a str>>,
    /// The call of an `.aggregate()` that has it in its argument.
    aggregated: Option<&'a Expr>,
    /// The argument of a `count(...)`, where `distinct(x)` is read.
    counted: bool,
    /// An operand of an operation already looked at whole
    /// ([`Check::read_two_ways`]).
    operand: bool,
    /// It is in a `.where()`, which may be the condition of the last step.
    filters: bool,
    /// The constants of the program decide it, or leave it out
    /// ([`super::kinds::leaves_out`]).
    left_out: bool,
    /// Something around it has a value when it has none: a `??`, an `is null`,
    /// an `or`, a branch ([`answers`]).
    answered: bool,
    /// The functions that reach an `emit`, each with the one whose `emit` it
    /// is, where no `.process()` gives its event.
    unheard: Option<&'a BTreeMap<&'a str, &'a str>>,
}

/// What is done with the value of an expression.
#[derive(Clone, Copy)]
pub(super) enum Use<'a> {
    /// It is tested, compared, computed with, or taken as a key.
    Read,
    /// It is given as it is, under this name in `.emit(k: v)`, or shown.
    Given(Option<&'a str>),
    /// A function takes it, or a list: a branch of an argument, `f(if a then x
    /// else y)`, and what a lambda gives, `.map(n => x)`.
    Taken,
    /// It is a topic, which writes a field.
    Field,
    /// It is a name in the text of an alert, which writes one: the engine reads
    /// it in the text, where no name is written as an event
    /// ([`super::alone`]).
    Text,
}

/// [`Reads`], borrowed.
#[derive(Clone, Copy)]
pub(super) enum Mode<'a, 'p> {
    Step(&'a StepReads<'p>),
    Event(&'a Shape<'p>),
    Item(&'a Shape<'p>),
    AtLoad,
}

/// The parameters of a lambda, or the names a block declares.
pub(super) struct Bound<'a, 'p> {
    names: Vec<(&'a str, Bind<'a, 'p>)>,
    outer: Option<&'a Self>,
}

impl<'a> Bound<'a, '_> {
    /// Binds `name`, of which nothing is known, in what is walked next.
    pub(super) fn bind(&mut self, name: &'a str) {
        self.names.push((name, Bind::Value));
    }
}

/// Whether `e` reads a name that `is` one looked for.
fn reads_any(e: &Expr, is: &dyn Fn(&str) -> bool) -> bool {
    let mut found = matches!(e, Expr::Ident(name) if is(name));
    e.each_child(&mut |child| found |= reads_any(child, is));
    found
}

/// What a name bound by a lambda or a block stands for.
#[derive(Clone, Copy)]
pub(super) enum Bind<'a, 'p> {
    /// A value, of which nothing is known.
    Value,
    /// An event.
    Event(&'a Shape<'p>),
    /// A list of events, each what this one is.
    Events(&'a Shape<'p>),
}

impl<'a, 'p> At<'a, 'p> {
    pub(super) fn of(reads: &'a Reads<'p>) -> Self {
        At {
            mode: match reads {
                Reads::Step(step) => Mode::Step(step),
                Reads::Event(shape) => Mode::Event(shape),
                Reads::Item(shape) => Mode::Item(shape),
                Reads::AtLoad => Mode::AtLoad,
            },
            called: None,
            held: None,
            used: Use::Read,
            bound: None,
            locals: None,
            again: None,
            aliases: None,
            calls: None,
            events: None,
            aggregated: None,
            counted: false,
            operand: false,
            filters: false,
            left_out: false,
            answered: false,
            unheard: None,
        }
    }

    /// The same place, in a `.where()`.
    pub(super) fn filtering(self) -> Self {
        Self {
            filters: true,
            ..self
        }
    }

    /// Whether `` `b.x` ``, one name, may be the field `x` of the event that
    /// `b`, the last step, is judged on.
    pub(super) fn may_judge(self, alias: &str) -> bool {
        self.filters && self.event().is_some_and(|event| event.ends_with(alias))
    }

    /// The same place, which the constants of the program decide or leave out
    /// when `left_out`.
    pub(super) fn left_out_when(self, left_out: bool) -> Self {
        Self {
            left_out: self.left_out || left_out,
            ..self
        }
    }

    /// The same place, where nothing gives the event of an `emit` that the
    /// functions of `emitting` reach.
    pub(super) fn unheard(self, emitting: &'a BTreeMap<&'a str, &'a str>) -> Self {
        Self {
            unheard: Some(emitting),
            ..self
        }
    }

    /// The same place, in a stream or a pattern where the names of `events`
    /// stand for its events.
    pub(super) fn over(self, events: &'a BTreeSet<&'a str>) -> Self {
        Self {
            events: Some(events),
            ..self
        }
    }

    /// The same place, in the body of a function that binds `locals` so far, and
    /// in the loops around, `again`.
    pub(super) fn in_a_body(
        self,
        locals: &'a HashSet<&'a str>,
        again: &'a HashSet<&'a str>,
    ) -> Self {
        Self {
            locals: Some(locals),
            again: Some(again),
            ..self
        }
    }

    /// The same place, in the body of a function called for matches that are
    /// read by these `aliases`.
    pub(super) fn with_aliases(self, aliases: Option<&'a Aliases<'a>>) -> Self {
        Self { aliases, ..self }
    }

    /// The same place, in the body of a function that is called so.
    pub(super) fn where_called(self, calls: Option<&'a Called<'p>>) -> Self {
        Self { calls, ..self }
    }

    /// Whether `name`, in the body of a function that does not bind it, is the
    /// alias of a step of a match that the function is called for.
    pub(super) fn is_a_step_where_called(self, name: &str) -> bool {
        self.aliases
            .is_some_and(|read_by| read_by.steps.contains(name))
    }

    /// Whether `name`, before a dot in the body of a function that does not bind
    /// it, stands for an event that the function is called for: a step, or the
    /// event itself.
    pub(super) fn is_an_event_where_called(self, name: &str) -> bool {
        self.aliases
            .is_some_and(|read_by| read_by.steps.contains(name) || read_by.events.contains(name))
    }

    /// Whether what is read there may be judged by its kind
    /// ([`super::kinds`]): not where a constant may leave it out, nor in an
    /// argument read at load or an item of an `.aggregate()`, of which other
    /// checks say what they hold.
    pub(super) fn judged(self) -> bool {
        !self.left_out && matches!(self.mode, Mode::Step(_) | Mode::Event(_))
    }

    /// Whether nothing around it has a value when it has none, in a stream or a
    /// pattern: the event it is read on is dropped, or loses a field. A flag
    /// that an `and` takes alone counts as false.
    pub(super) fn needs_a_value(self) -> bool {
        let is_a_flag = matches!(self.held, Some((Expr::Binary { op: BinOp::And, .. }, _)));
        self.events.is_some()
            && !matches!(self.mode, Mode::AtLoad)
            && !(self.left_out || self.answered || is_a_flag)
    }

    /// The same place, where what is around it answers for it as in `at`.
    pub(super) fn answered_as(self, at: Self) -> Self {
        Self {
            answered: at.answered,
            ..self
        }
    }

    /// Where the expressions that `e` holds are read. `refused`: a check of
    /// calls refused `e`.
    pub(super) fn within(self, v: &Validator, e: &'a Expr, refused: bool) -> Self {
        let mut at = Self {
            held: Some((e, refused)),
            used: match e {
                Expr::Array(_) | Expr::Map(_) => Use::Given(None),
                // A branch is what the whole is, and so is what a block gives.
                Expr::If { .. } | Expr::Block { .. } => self.used,
                Expr::Member { .. } | Expr::OptionalMember { .. }
                    if matches!(self.used, Use::Text) =>
                {
                    Use::Text
                }
                Expr::Call { func, args } if self.takes_an_event(v, func, args) => Use::Taken,
                Expr::Lambda { .. } if self.condition_of_a_lambda().is_none() => Use::Taken,
                _ => Use::Read,
            },
            counted: matches!(
                e,
                Expr::Call { func, args }
                    if args.len() == 1 && matches!(&**func, Expr::Ident(f) if f == "count")
            ),
            operand: takes_one_value(v, e),
            answered: self.answered || answers(v, e),
            ..self
        };
        if let Mode::Item(shape) = self.mode {
            // An item is aggregate calls, and arithmetic on them; any other
            // expression there is refused at load.
            at.mode = match e {
                Expr::Binary { .. } | Expr::Unary { .. } => Mode::Item(shape),
                Expr::Call { func, .. } => match func.as_ref() {
                    Expr::Ident(name)
                        if builtins::is_aggregate_function(name)
                            || v.host.knows_aggregate(name) =>
                    {
                        at.aggregated = Some(e);
                        Mode::Event(shape)
                    }
                    _ => Mode::AtLoad,
                },
                _ => Mode::AtLoad,
            };
        }
        at
    }

    /// Whether the function that is called here takes an event whole: one of the
    /// program, one that reads a map, one of the window over values of any kind.
    fn takes_an_event(self, v: &Validator, func: &Expr, args: &[Arg]) -> bool {
        let (Expr::Ident(name) | Expr::Member { member: name, .. }) = func else {
            return false;
        };
        let of_the_window = matches!(self.mode, Mode::Item(_)) && builtins::is_of_any_value(name);
        let mut places = 0..values_given(func, args).count();
        v.symbols.functions.contains_key(name)
            || of_the_window
            || places.any(|at| builtins::takes_a_map(name, at))
    }

    /// Whether it is an argument of a call of the window's, `x` in
    /// `.aggregate(n: sum(x))`, and not of a call written in one.
    pub(super) fn of_the_window(self) -> bool {
        let held = self.held.map(|(held, _)| held);
        matches!((self.aggregated, held), (Some(call), Some(held)) if std::ptr::eq(call, held))
    }

    /// The same place, for a value used so.
    pub(super) fn using(self, used: Use<'a>) -> Self {
        Self { used, ..self }
    }

    /// The same place, in the body of a function called for the events of
    /// `called`.
    pub(super) fn called_for(self, called: Option<CalledFor<'a, 'p>>) -> Self {
        Self { called, ..self }
    }

    /// The same place, read on `event`.
    pub(super) fn on(self, event: &'a Shape<'p>) -> Self {
        self.reading(Mode::Event(event))
    }

    /// The same place, for one of the calls of the function it is in.
    pub(super) fn reading(self, mode: Mode<'a, 'p>) -> Self {
        Self {
            mode,
            called: None,
            calls: None,
            ..self
        }
    }

    /// The names of `names`, bound in what is walked next.
    pub(super) fn names(self, names: impl Iterator<Item = &'a str>) -> Bound<'a, 'p> {
        Bound {
            names: names.map(|name| (name, Bind::Value)).collect(),
            outer: self.bound,
        }
    }

    /// The parameters of a lambda written here: that of the `.filter()` or
    /// the `.map()` of a list of events is one of them, and that of the
    /// matcher of a `.pattern()` the list of the window's, which it reads
    /// under the name `events` too.
    pub(super) fn parameters(self, v: &Validator, params: &'a [String]) -> Bound<'a, 'p> {
        let mut bound = self.names(params.iter().map(String::as_str));
        match (self.held, self.mode) {
            (Some((Expr::Call { func, .. }, _)), _) => {
                if let (Expr::Member { expr, .. }, Some((_, first))) =
                    (func.as_ref(), bound.names.first_mut())
                {
                    if let Some(event) = self.events(v, expr) {
                        *first = Bind::Event(event);
                    }
                }
            }
            (None, Mode::Event(shape)) => {
                if let Some(events) = shape.matcher() {
                    if let Some((_, first)) = bound.names.first_mut() {
                        *first = Bind::Events(events);
                    }
                    bound.names.push(("events", Bind::Events(events)));
                }
            }
            _ => {}
        }
        bound
    }

    /// The condition that a lambda written here is, for a message: that of a
    /// `.filter()`, or the matcher of a `.pattern()`.
    pub(super) fn condition_of_a_lambda(self) -> Option<&'static str> {
        match (self.held, self.mode) {
            (Some((Expr::Call { func, .. }, _)), _) => {
                matches!(&**func, Expr::Member { member, .. } if member == "filter")
                    .then_some("the `.filter()`")
            }
            (None, Mode::Event(shape)) => shape.matcher().map(|_| "the `.pattern()`"),
            _ => None,
        }
    }

    pub(super) fn binding(self, bound: &'a Bound<'a, 'p>) -> Self {
        Self {
            bound: Some(bound),
            ..self
        }
    }

    /// What `name` stands for, bound around it.
    pub(super) fn bind(self, name: &str) -> Option<Bind<'a, 'p>> {
        std::iter::successors(self.bound, |bound| bound.outer)
            .flat_map(|bound| &bound.names)
            .find_map(|&(bound, bind)| (bound == name).then_some(bind))
            .or_else(|| self.locals?.contains(name).then_some(Bind::Value))
    }

    pub(super) fn binds(self, name: &str) -> bool {
        self.bind(name).is_some()
    }

    /// Whether `name` is bound here, or by a loop around: above its `let`, a pass
    /// reads what the one before gave it.
    pub(super) fn owns(self, name: &str) -> bool {
        self.binds(name) || self.again.is_some_and(|again| again.contains(name))
    }

    /// Whether it is read in the body of a function.
    pub(super) fn is_in_a_body(self) -> bool {
        self.locals.is_some()
    }

    /// Whether `name` stands for an event of the stream, or of the pattern.
    pub(super) fn names_an_event(self, name: &str) -> bool {
        self.events.is_some_and(|events| events.contains(name))
    }

    /// Whether nothing of the stream or of the pattern that reads `name` there
    /// binds it: where a constant of the program has it, it is that constant, or
    /// the field that a key or a `.select(name)` names.
    pub(super) fn leaves_a_constant(self, name: &str) -> bool {
        self.events.is_some() && !self.names_an_event(name) && !self.binds(name)
    }

    /// What each element of the list `e` is, when it is a list of events:
    /// `collect(b)`, the parameter of a matcher, and those a `.filter()` or
    /// a slice keeps of them.
    fn events(self, v: &Validator, e: &Expr) -> Option<&'a Shape<'p>> {
        match e {
            Expr::Ident(name) => match self.bind(name)? {
                Bind::Events(event) => Some(event),
                Bind::Event(_) | Bind::Value => None,
            },
            Expr::Call { func, args } => match (func.as_ref(), args.as_slice()) {
                (Expr::Ident(name), [Arg::Positional(step)])
                    if name == "collect" && !v.symbols.functions.contains_key(name) =>
                {
                    self.taken(v, step, false)
                }
                (Expr::Member { expr, member }, _) if member == "filter" => self.events(v, expr),
                _ => None,
            },
            Expr::Slice { expr, .. } => self.events(v, expr),
            _ => None,
        }
    }

    /// The event that `e` is: one of a list of events, or of those a step
    /// took, `first(b)` and `b[0]`.
    pub(super) fn event_of(self, v: &Validator, e: &Expr) -> Option<&'a Shape<'p>> {
        if let Expr::Ident(name) = e {
            return match self.bind(name)? {
                Bind::Event(event) => Some(event),
                Bind::Events(_) | Bind::Value => None,
            };
        }
        let list = match e {
            Expr::Call { func, args } => match (func.as_ref(), args.as_slice()) {
                (Expr::Member { expr, member }, [])
                    if matches!(member.as_str(), "first" | "last") =>
                {
                    expr
                }
                _ => element_of(v, e)?,
            },
            _ => element_of(v, e)?,
        };
        let is_the_first = match e {
            Expr::Index { index, .. } => matches!(index.literal(), Expr::Int(0)),
            Expr::Call { func, .. } => matches!(&**func, Expr::Ident(name) if name == "first"),
            _ => false,
        };
        let of_a_step = self.taken(v, list, is_the_first);
        of_a_step.or_else(|| self.events(v, list))
    }

    /// An event of the step that `e` names, of the match read here or of one that
    /// it holds, `m.b`: the first it took, or any.
    fn taken(self, v: &Validator, e: &Expr, the_first: bool) -> Option<&'a Shape<'p>> {
        let first_or_any = |of: &'a Shape<'p>, alias: &str| {
            let step = if the_first {
                of.first_step(alias)
            } else {
                of.step(alias)
            };
            Some(&*step?.event)
        };
        if let Some((alias, of, _)) = super::given::step_by_two_names(v, e, self) {
            return first_or_any(of, alias);
        }
        let Mode::Event(event) = self.mode else {
            return None;
        };
        let alias = match e {
            Expr::Ident(alias) => Some(&**alias).filter(|alias| !self.binds(alias))?,
            e => self.through_the_source(v, e)?.0,
        };
        first_or_any(event, alias)
    }

    /// The step `b` that `e` names as `m.b`, where the matches read have the
    /// alias `m`, or `m` is a match by another name of it
    /// ([`step_by_two_names`](super::given::step_by_two_names)), and what that
    /// is. The checker cannot tell of a match that is one of the events of a
    /// `merge()`, that a join gives, or that a function is called for.
    fn through_the_source<'e>(
        self,
        v: &Validator,
        e: &'e Expr,
    ) -> Option<(&'e str, Names<'a, 'p>)> {
        let (Expr::Member { expr, member } | Expr::OptionalMember { expr, member }) = e else {
            return None;
        };
        if let Some((step, _, taken)) = super::given::step_by_two_names(v, e, self) {
            return Some((step, Names::Match(taken)));
        }
        let (Expr::Ident(source), Mode::Event(event)) = (&**expr, self.mode) else {
            return None;
        };
        if self.binds(source) {
            return None;
        }
        if event.alias == Some(source) {
            let step = event.step(member).map(Names::Match);
            let is_one = || event.has_a_step(member).then_some(Names::Unknown);
            return Some((member, step.or_else(is_one)?));
        }
        let read_by = self.aliases?;
        let is_one = read_by.sources.contains(&**source) && read_by.steps.contains(&**member);
        is_one.then_some((member, Names::Unknown))
    }

    /// The event the expression is read on.
    pub(super) fn event(self) -> Option<&'a Shape<'p>> {
        match self.mode {
            Mode::Step(reads) => Some(&reads.event),
            Mode::Event(shape) | Mode::Item(shape) => Some(shape),
            Mode::AtLoad => None,
        }
    }

    /// What `name` stands for: `field` when one of its fields is read.
    fn stands_for(self, name: &str, field: bool) -> Names<'a, 'p> {
        let Some(event) = self.event() else {
            return Names::Unknown;
        };
        let bound = self.binds(name);
        if let (Mode::Step(reads), false) = (self.mode, event.holds(name)) {
            if let Some((_, step)) = reads.alias(name) {
                return if bound {
                    Names::Unknown
                } else if reads.refused_elsewhere(name, field) {
                    Names::RefusedElsewhere
                } else {
                    Names::Step(step)
                };
            }
        }
        // The alias of the source is before a `.` the event, also when a step
        // of the match has that alias.
        let of_the_source = field && event.alias == Some(name);
        if let Some(step) = event.step(name).filter(|_| !of_the_source) {
            return if bound {
                Names::Unknown
            } else {
                Names::Match(step)
            };
        }
        // Alone, it is a field that the event may have, declared or not.
        let is_no_field = field || (event.listed() && !event.holds(name));
        let is_judged =
            is_no_field && matches!(self.mode, Mode::Step(reads) if reads.judges(name, field));
        if !event.known {
            Names::Unknown
        } else if !bound && (is_judged || event.is_itself(name, field)) {
            Names::Event
        } else {
            Names::None
        }
    }

    /// The step whose event `e` is, by its alias: `b`, the last it took,
    /// and `b[0]`, `first(b)` or `last(b)`.
    fn event_of_a_step<'e>(self, v: &Validator, e: &'e Expr) -> Option<(&'e str, &'a Taken<'p>)> {
        let (alias, names) = match element_of(v, e).unwrap_or(e) {
            Expr::Ident(alias) => (&**alias, self.stands_for(alias, true)),
            e => self.through_the_source(v, e)?,
        };
        match names {
            Names::Match(step) | Names::Step(step) => Some((alias, step)),
            Names::RefusedElsewhere | Names::Event | Names::None | Names::Unknown => None,
        }
    }

    /// The field that `e` reads and the event it reads it of: `x`, `a.x`,
    /// `b[0].x`, `m.b.x`.
    pub(super) fn field<'e>(self, v: &Validator, e: &'e Expr) -> Option<(&'a Shape<'p>, &'e str)> {
        match e {
            Expr::Ident(name) if !self.binds(name) => match self.stands_for(name, false) {
                Names::None | Names::Unknown => Some((self.event()?, name)),
                _ => None,
            },
            Expr::Member { expr, member } | Expr::OptionalMember { expr, member } => {
                if let Some((_, step)) = self.event_of_a_step(v, expr) {
                    // `first(b)` and `b[0]` are refused in a step (E054).
                    let of_the_pattern =
                        element_of(v, expr).is_some_and(|step| matches!(step, Expr::Ident(_)));
                    let refused = of_the_pattern && matches!(self.mode, Mode::Step(_));
                    return (!refused).then_some((&*step.event, member));
                }
                match expr.as_ref() {
                    Expr::Ident(name) if matches!(self.stands_for(name, true), Names::Event) => {
                        Some((self.event()?, member))
                    }
                    _ => super::given::field_by_two_names(v, e, self),
                }
            }
            _ => None,
        }
    }

    /// Whether `e` reads a number the engine gives, whatever the event holds:
    /// its time, the number of the events a closure took, those of a match.
    pub(super) fn a_number(self, v: &Validator, e: &Expr) -> bool {
        if let Expr::Member { expr, member } | Expr::OptionalMember { expr, member } = e {
            match (expr.as_ref(), member.as_str()) {
                (Expr::Ident(_), "LEN") => {
                    return self.event_of_a_step(v, expr).is_some_and(|(_, step)| {
                        step.closure && !step.event.fields.declares(member)
                    });
                }
                (e, "LEN") if super::given::step_by_two_names(v, e, self).is_some() => {
                    return true;
                }
                // The time of the event a source of a join gave.
                (Expr::Ident(name), "timestamp")
                    if !self.binds(name)
                        && self.event().is_some_and(|e| e.names_a_source(name)) =>
                {
                    return true;
                }
                _ => {}
            }
        }
        self.field(v, e).is_some_and(|(event, field)| {
            // The key of the pattern, or a field of a step `match`, may have
            // the name of a number of the match.
            let of_the_match = MATCH_NUMBERS.contains(&field) && !event.matched.is_empty();
            field == "timestamp" || (of_the_match && event.kinds(field) == Kinds::NUMBER)
        })
    }

    /// What the name `e`, `x` or `a.x`, can be.
    pub(super) fn kinds_of(self, v: &Validator, e: &Expr) -> Kinds {
        if self.a_number(v, e) {
            return Kinds::NUMBER;
        }
        if super::given::event_alone(v, e, self).is_some() {
            return Kinds::MAP;
        }
        // `a.LEN` can be how many events the step took, whatever its event
        // holds under that name.
        self.field(v, e)
            .filter(|(_, field)| *field != "LEN")
            .map_or(Kinds::ANY, |(event, field)| event.kinds(field))
    }

    /// The type of the field that `e` reads, when each type of its event
    /// declares it with one that `is` one looked for, or, of a join's match,
    /// each source that declares it.
    pub(super) fn declared_as(
        self,
        v: &Validator,
        e: &Expr,
        is: impl Fn(&Type) -> bool + Copy,
    ) -> Option<&'a Type> {
        let of_a_source = match e {
            Expr::Ident(name) if !self.binds(name) => Some((None, name)),
            Expr::Member { expr, member } => match expr.as_ref() {
                Expr::Ident(source) if !self.binds(source) => Some((Some(&**source), member)),
                _ => None,
            },
            _ => None,
        };
        if let (Some(event), Some((source, field))) = (self.event(), of_a_source) {
            if let Some(ty) = event.joined_as(source, field, is) {
                return Some(ty);
            }
        }
        let (event, field) = self.field(v, e)?;
        event.fields.declared_as(field, is)
    }

    /// [`Shape::held`] for the field that `e` reads, by each of the names that it may have:
    /// `x`, `a.x`, `Order?.x` for a source of a join, `Big.x` for a branch of a `merge()`.
    pub(super) fn held(
        self,
        v: &Validator,
        e: &Expr,
        time: impl Fn(&Type) -> Option<Time>,
    ) -> Option<Held> {
        if let Expr::Member { expr, member } | Expr::OptionalMember { expr, member } = e {
            if let Expr::Ident(source) = expr.as_ref() {
                let event = self.event().filter(|_| !self.binds(source));
                let held = event.and_then(|event| event.held(Some(source), member, &time));
                if held.is_some() {
                    return held;
                }
            }
        }
        let (event, field) = self.field(v, e)?;
        event.held(None, field, time)
    }
}

/// Whether `e` has a value when one that it holds has none. A function of the
/// program may, and so may a branch, which is not read on every event.
fn answers(v: &Validator, e: &Expr) -> bool {
    match e {
        Expr::Coalesce { .. } | Expr::If { .. } => true,
        Expr::Unary { op, .. } => *op == UnaryOp::Not,
        Expr::Binary { op, .. } => matches!(op, BinOp::Or | BinOp::Xor | BinOp::Is),
        Expr::Call { func, .. } => matches!(&**func, Expr::Ident(name)
            if matches!(name.as_str(), "coalesce" | "is_null")
                || v.symbols.functions.contains_key(name)),
        _ => false,
    }
}

/// The list that `e` takes one element of: `b` for `b[0]`, `first(b)` and
/// `last(b)`.
fn element_of<'e>(v: &Validator, e: &'e Expr) -> Option<&'e Expr> {
    match e {
        // `b["x"]` reads a key.
        Expr::Index { expr, index } if !matches!(index.literal(), Expr::Str(_)) => Some(expr),
        Expr::Call { func, args } => match (func.as_ref(), args.as_slice()) {
            (Expr::Ident(name), [Arg::Positional(list)])
                if matches!(name.as_str(), "first" | "last")
                    && !v.symbols.functions.contains_key(name) =>
            {
                Some(list)
            }
            _ => None,
        },
        _ => None,
    }
}

/// Whether an operand or an argument of `e` that is a list leaves it
/// without a value: arithmetic, an ordering, a function of numbers.
fn takes_one_value(v: &Validator, e: &Expr) -> bool {
    match e {
        Expr::Binary { op, .. } => matches!(
            op,
            BinOp::Add
                | BinOp::Sub
                | BinOp::Mul
                | BinOp::Div
                | BinOp::Mod
                | BinOp::Pow
                | BinOp::Lt
                | BinOp::Le
                | BinOp::Gt
                | BinOp::Ge
                | BinOp::BitAnd
                | BinOp::BitOr
                | BinOp::BitXor
                | BinOp::Shl
                | BinOp::Shr
        ),
        Expr::Unary { op, .. } => matches!(op, UnaryOp::Neg | UnaryOp::BitNot),
        Expr::Call { func, .. } => matches!(
            &**func,
            Expr::Ident(name)
                if OF_NUMBERS.contains(&name.as_str()) && !v.symbols.functions.contains_key(name)
        ),
        _ => false,
    }
}

/// What a name stands for, before a `.` or alone, where it is read.
enum Names<'s, 'p> {
    /// The events a step took, on the match.
    Match(&'s Taken<'p>),
    /// Those of a step, in the condition of a step.
    Step(&'s Taken<'p>),
    /// An alias the condition cannot read, which another check refuses.
    RefusedElsewhere,
    /// The one event the expression is read on.
    Event,
    /// No event: a field, or nothing.
    None,
    /// The checker cannot tell.
    Unknown,
}

/// The checks of `e`, where `at` says it is read. The expressions it holds
/// are the walk's to visit.
pub(super) fn check(v: &mut Validator, e: &Expr, at: At<'_, '_>, span: Span) {
    if matches!(at.mode, Mode::Item(_) | Mode::AtLoad) {
        return;
    }
    backslashes::check(v, e, span);
    let mut check = Check { v, at, span };
    match e {
        Expr::Call { func, args } => match func.as_ref() {
            Expr::Ident(name) => check.by_name(e, name, args),
            Expr::Member {
                expr: receiver,
                member,
            } => check.method(e, receiver, member, args),
            _ => check.no_function(e, func),
        },
        // The number of events a closure took; of a step that takes one,
        // a field named so.
        Expr::Member { expr, member } if member == "LEN" => {
            if let Expr::Ident(alias) = expr.as_ref() {
                if let Names::Step(step) = check.names(alias, true) {
                    if step.closure && !step.event.fields.declares(member) {
                        let read = render(e);
                        check.on_a_step(&read, alias, &read, Some("LEN: int"));
                    }
                }
            }
        }
        // `f["x"]` reads a key; a position is one of the step's events.
        Expr::Index { expr, index } if !matches!(index.literal(), Expr::Str(_)) => {
            if let Expr::Ident(alias) = expr.as_ref() {
                if let Names::Step(_) = check.names(alias, false) {
                    let read = render(e);
                    check.on_a_step(&read, alias, &read, None);
                }
            }
        }
        _ => {}
    }
    check.no_integer(e);
    if !at.operand && takes_one_value(check.v, e) {
        check.read_two_ways(e);
    }
}

struct Check<'v, 'a, 'p> {
    v: &'v mut Validator,
    at: At<'a, 'p>,
    span: Span,
}

impl<'a, 'p> Check<'_, 'a, 'p> {
    fn refuse(&mut self, code: &'static str, message: String, hint: String) {
        self.refuse_with(code, message, hint, Vec::new());
    }

    fn refuse_with(
        &mut self,
        code: &'static str,
        message: String,
        hint: String,
        related: Vec<RelatedSpan>,
    ) {
        // The same call twice in one expression is one mistake.
        let said = self.v.diagnostics.last().is_some_and(|last| {
            last.code == Some(code) && last.span == self.span && last.message == message
        });
        if !said {
            self.v.diagnostics.push(Diagnostic {
                severity: Severity::Error,
                span: self.span,
                message,
                code: Some(code),
                hint: Some(hint),
                related,
            });
        }
    }

    /// Whether another check refused something where the expression is
    /// written, under `code`.
    fn refused_as(&self, code: &str) -> bool {
        let mut said = self.v.diagnostics.iter();
        said.any(|d| d.span == self.span && d.code == Some(code))
    }

    fn event(&self) -> Option<&'a Shape<'p>> {
        self.at.event()
    }

    fn names(&self, name: &str, field: bool) -> Names<'a, 'p> {
        self.at.stands_for(name, field)
    }

    fn event_of_a_step<'e>(&self, e: &'e Expr) -> Option<(&'e str, &'a Taken<'p>)> {
        self.at.event_of_a_step(self.v, e)
    }

    /// The step that `e` names, by its alias or after that of the source, `b`
    /// or `m.b`, and what the name stands for: `field` when one of its fields
    /// is read.
    fn step_named<'e>(&self, e: &'e Expr, field: bool) -> Option<(&'e str, Names<'a, 'p>)> {
        match e {
            Expr::Ident(alias) => Some((alias, self.names(alias, field))),
            e => self.at.through_the_source(self.v, e),
        }
    }

    /// Why `e` is never a list, or `None` when it may be one.
    ///
    /// A field that nothing types may hold a list. For a function `over` the
    /// events of a step, that of an event a closure took is none: `sum(b.x)`
    /// is the sum of a list the last `b` holds once the event declares it.
    fn never_a_list(&self, e: &Expr, over: bool) -> Option<String> {
        let no_list = || Some(format!("`{}` is no list", render(e)));
        let declared = |ty: &crate::types::Type| format!("`{}` is declared `{ty}`", render(e));
        match e.literal() {
            Expr::Null
            | Expr::Bool(_)
            | Expr::Int(_)
            | Expr::Float(_)
            | Expr::Str(_)
            | Expr::Duration(_)
            | Expr::Timestamp(_)
            | Expr::Map(_)
            | Expr::Binary { .. }
            | Expr::OfTimes { .. }
            | Expr::Unary { .. }
            | Expr::Lambda { .. } => no_list(),
            Expr::Ident(name) => {
                if self.at.binds(name) {
                    return None;
                }
                let event = self.event()?;
                if self.at.a_number(self.v, e) {
                    return no_list();
                }
                if let Some(ty) = event.fields.never_a_list(name) {
                    return Some(declared(ty));
                }
                match self.names(name, false) {
                    Names::Match(_) | Names::Step(_) | Names::Event => {
                        Some(format!("`{name}` stands for an event"))
                    }
                    Names::RefusedElsewhere | Names::None | Names::Unknown => None,
                }
            }
            Expr::Member { expr, member } | Expr::OptionalMember { expr, member } => {
                if self.at.a_number(self.v, e) {
                    return no_list();
                }
                let (event, _) = self.at.field(self.v, e)?;
                if let Some(ty) = event.fields.never_a_list(member) {
                    return Some(declared(ty));
                }
                // `m.b.x` is of the last event of `b`, and may be a list there.
                self.at
                    .through_the_source(self.v, expr)
                    .is_none()
                    .then_some(())?;
                let (alias, step) = self.event_of_a_step(expr)?;
                (over && step.closure && !step.event.fields.declares_a_list(member)).then(|| {
                    format!(
                        "`{}` is a field of one of the events `{alias}` took",
                        render(e)
                    )
                })
            }
            Expr::If {
                then_branch: one,
                else_branch: other,
                ..
            }
            | Expr::Coalesce {
                expr: one,
                default: other,
            } => {
                self.never_a_list(one, over)?;
                self.never_a_list(other, over)?;
                no_list()
            }
            Expr::Call { func, args } => {
                let name = match func.as_ref() {
                    Expr::Ident(name) if self.v.symbols.functions.contains_key(name) => {
                        return None;
                    }
                    Expr::Ident(name) | Expr::Member { member: name, .. } => name,
                    _ => return None,
                };
                // The first of its arguments that has a value.
                if name == "coalesce" {
                    for value in values_given(func, args) {
                        self.never_a_list(value, over)?;
                    }
                    return no_list();
                }
                (builtins::signature(name)?.gives == Gives::One)
                    .then(no_list)
                    .flatten()
            }
            Expr::Array(_)
            | Expr::Constant(_)
            | Expr::Range { .. }
            | Expr::Slice { .. }
            | Expr::Index { .. }
            | Expr::Block { .. } => None,
        }
    }

    /// `f(args)`.
    fn by_name(&mut self, call: &Expr, name: &str, args: &[Arg]) {
        if self.v.symbols.functions.contains_key(name) {
            self.emits_unheard(call, name);
            return self.of_the_program(call, name, args);
        }
        if name == "distinct" {
            if !self.at.counted {
                self.refuse(
                    UNKNOWN_FUNCTION,
                    "unknown function 'distinct': it is read in `count(distinct(x))` only"
                        .to_string(),
                    "in an `.aggregate()`, `count(distinct(x))` and `count_distinct(x)` count \
                     the distinct values of `x`"
                        .to_string(),
                );
            }
            return;
        }
        let Some(signature) = builtins::signature(name) else {
            return self.unknown_function(name, args);
        };
        let aggregate = builtins::is_aggregate_function(name);
        if args.is_empty() && aggregate {
            return self.no_argument(call, name);
        }
        if !self.arguments(call, signature, args, false) {
            return;
        }
        let Some(Arg::Positional(first)) = args.first() else {
            return;
        };
        let said = self.v.diagnostics.len();
        if OVER_A_STEP.contains(&name) {
            self.over_a_step(call, name, first);
        } else if args.len() == 1 && (aggregate || name == "variance") {
            self.over_a_list(call, name, first);
        } else {
            self.alias_as_a_list(call, name, first);
        }
        if let ([_, Arg::Positional(second)], true) = (args, said == self.v.diagnostics.len()) {
            super::at_load::second_argument(self.v, name, second, &render(call), self.span);
        }
    }

    /// E019 on `call`, of a function that reaches an `emit`, where no
    /// `.process()` gives its event.
    fn emits_unheard(&mut self, call: &Expr, name: &str) {
        let Some(&by) = self.at.unheard.and_then(|emitting| emitting.get(name)) else {
            return;
        };
        let reached = if by == name {
            String::new()
        } else {
            format!(", reached by `{name}`,")
        };
        // What a lambda binds is read in the lambda alone.
        let process = if reads_any(call, &|read| self.at.binds(read)) {
            format!("call `{name}` in a `.process(...)`")
        } else {
            format!("write `.process({})`", render(call))
        };
        self.refuse(
            DOES_NOTHING,
            format!(
                "the `emit` of `{by}`{reached} does nothing here: a `.process()` alone gives what \
                 a function emits"
            ),
            format!("{process}, or take the `emit` out of `{by}` to call it for its value"),
        );
    }

    /// `name(args)`, `name` a function of the program: an argument for each
    /// of its parameters. The engine reads them in the order written, so one
    /// that is named has the name of the parameter at its place (E051).
    fn of_the_program(&mut self, call: &Expr, name: &str, args: &[Arg]) {
        let (Some(function), Some(parameters)) = (
            self.v.symbols.functions.get(name),
            self.v.parameters.get(name),
        ) else {
            return;
        };
        let (takes, given) = (parameters.len(), args.len());
        let (message, hint) = if given == takes {
            let misplaced = args.iter().zip(parameters).find_map(|pair| match pair {
                (Arg::Named(given, _), parameter) if given != parameter => Some((given, parameter)),
                _ => None,
            });
            let Some((given, parameter)) = misplaced else {
                return;
            };
            let written = render(call);
            let message = if parameters.contains(given) {
                format!(
                    "`{written}`: function '{name}' reads its arguments in order, and `{given}:` \
                     stands at the place of `{parameter}`"
                )
            } else {
                format!("`{written}`: function '{name}' has no parameter `{given}`")
            };
            let ordered = in_order(name, args, parameters);
            (message, format!("write `{ordered}`"))
        } else {
            (
                format!("function '{name}' expects {takes} argument(s), but {given} provided"),
                format!("write `{name}({})`", parameters.join(", ")),
            )
        };
        let declared = RelatedSpan {
            span: function.span,
            message: "function declared here".to_string(),
        };
        self.refuse_with(WRONG_ARGUMENTS, message, hint, vec![declared]);
    }

    /// `receiver.name(args)`: a built-in with the receiver as its first
    /// argument, or `filter` and `map` with a lambda.
    fn method(&mut self, call: &Expr, receiver: &Expr, name: &str, args: &[Arg]) {
        if matches!(name, "filter" | "map") {
            // The constant that holds the lambda is refused.
            if let [Arg::Positional(Expr::Ident(held))] = args {
                if super::constants::is_a_lambda(self.v, held) {
                    return;
                }
            }
            if !matches!(args, [Arg::Positional(Expr::Lambda { .. })]) {
                let (example, reads) = if name == "filter" {
                    ("xs.filter(x => x > 2)", "a condition")
                } else {
                    ("xs.map(x => x * 2)", "a value")
                };
                return self.refuse(
                    WRONG_ARGUMENTS,
                    format!(
                        "`{}`: `.{name}()` takes one lambda, {reads} for each element of the list",
                        render(call)
                    ),
                    format!("write `{example}`"),
                );
            }
            if let Some(alias) = self.the_source(receiver) {
                return self.of_the_source(call, name, alias, args);
            }
            return self.alias_as_a_list(call, name, receiver);
        }
        if let (Some(signature), false) = (builtins::signature(name), OVER_A_STEP.contains(&name)) {
            if !self.arguments(call, signature, args, true) {
                return;
            }
            if let Some(alias) = self.the_source(receiver) {
                // The event is a map, which `len` and `keys` read.
                let within = self.at.within(self.v, call, false);
                if super::given::event_alone(self.v, receiver, within).is_none() {
                    self.of_the_source(call, name, alias, args);
                }
                return;
            }
            let aggregate = builtins::is_aggregate_function(name) || name == "variance";
            match receiver {
                Expr::Ident(_) => self.alias_as_a_list(call, name, receiver),
                _ if aggregate && args.is_empty() => {}
                _ => return,
            }
            if aggregate && args.is_empty() && !self.is_an_alias(receiver) {
                if let Some(why) = self.never_a_list(receiver, false) {
                    self.no_list(call, name, receiver, &why);
                }
            }
            return;
        }
        if OVER_A_STEP.contains(&name) {
            let (written, takes) = match receiver {
                Expr::Member { .. } => (render(receiver), "a field of a step's alias"),
                Expr::Ident(_) if name == "collect" => (render(receiver), "a step's alias"),
                _ => ("b.x".to_string(), "a field of a step's alias"),
            };
            let second = match args {
                [Arg::Positional(second)] => format!(", {}", render(second)),
                _ => String::new(),
            };
            return self.refuse(
                NOT_AGGREGATED,
                format!(
                    "`{}` has no value: `{name}` is no method, it takes {takes}",
                    render(call)
                ),
                format!("write `{name}({written}{second})`"),
            );
        }
        let (message, hint) = if self.v.symbols.functions.contains_key(name) {
            let written: Vec<_> = std::iter::once(receiver)
                .chain(args.iter().map(|(Arg::Positional(e) | Arg::Named(_, e))| e))
                .map(render)
                .collect();
            (
                format!("unknown method '.{name}()': `{name}` is a function of the program"),
                format!("call it by its name: `{name}({})`", written.join(", ")),
            )
        } else {
            let mut known: Vec<&str> = BUILTIN_FUNCTIONS
                .iter()
                .copied()
                .filter(|f| !OVER_A_STEP.contains(f))
                .collect();
            known.extend(["filter", "map"]);
            (
                format!("unknown method '.{name}()'"),
                match near_function(name, &[], &known) {
                    Some(near) => format!("did you mean '.{near}()'?"),
                    // `sequence(a: A, b: B where v > 1 .within(1m))`.
                    None if name == "within" => {
                        "a sequence takes one bound, counted from its first event: write \
                         `.within(...)` after the last step"
                            .to_string()
                    }
                    None => "a method is a built-in function with the value before the dot as its \
                             first argument, `x.trim()` for `trim(x)`, or `.filter()` and \
                             `.map()` of a list"
                        .to_string(),
                },
            )
        };
        self.refuse(UNKNOWN_FUNCTION, message, hint);
    }

    /// A call of something that is neither a name nor a method: in a chain
    /// `f(x)()()`, the first.
    fn no_function(&mut self, call: &Expr, func: &Expr) {
        if let Expr::Call { func: called, .. } = func {
            if !matches!(**called, Expr::Ident(_) | Expr::Member { .. }) {
                return;
            }
        }
        let hint = match func {
            Expr::OptionalMember { expr, member } => format!(
                "write `{}.{member}(...)`: a method of a field the event does not carry has no \
                 value",
                render(expr)
            ),
            _ => "a call is `f(x)`, of a function by its name, or `x.f()`, of a method".to_string(),
        };
        self.refuse(
            UNKNOWN_FUNCTION,
            format!("`{}` calls no function", render(call)),
            hint,
        );
    }

    fn unknown_function(&mut self, name: &str, args: &[Arg]) {
        let hint = if name == "now" {
            "the time of the event is `timestamp`, and no function reads another clock".to_string()
        } else if matches!(name, "filter" | "map") {
            let list = match args.first() {
                Some(Arg::Positional(e @ (Expr::Ident(_) | Expr::Member { .. }))) => render(e),
                _ => "xs".to_string(),
            };
            format!("it is a method of a list: `{list}.{name}(x => ...)`")
        } else if super::constants::is_a_lambda(self.v, name) {
            format!(
                "`{name}` is a constant, and a call takes a function: `fn {name}(x: int) -> int:`"
            )
        } else {
            let mut known = BUILTIN_FUNCTIONS.to_vec();
            known.extend(AGGREGATE_FUNCTIONS);
            match near_function(name, &self.v.symbols.function_names(), &known) {
                Some(near) => format!("did you mean '{near}'?"),
                None if name == "print" => {
                    "a function prints nothing: a stream does, with its operator `.print(x)`"
                        .to_string()
                }
                None => "check the function name or declare it with fn".to_string(),
            }
        };
        self.refuse(UNKNOWN_FUNCTION, format!("unknown function '{name}'"), hint);
    }

    /// Whether the call gives the function the arguments it reads (E051):
    /// no named one, and as many as its signature says, the value a method
    /// is called on among them.
    fn arguments(
        &mut self,
        call: &Expr,
        signature: &Signature,
        args: &[Arg],
        method: bool,
    ) -> bool {
        let name = signature.name;
        let usage = format!("write {}", quoted_usage(signature));
        if let Some(arg) = args.iter().find_map(|a| match a {
            Arg::Named(arg, _) => Some(arg),
            Arg::Positional(_) => None,
        }) {
            self.refuse(
                WRONG_ARGUMENTS,
                format!(
                    "`{}`: function '{name}' takes its arguments in order, and does not read the \
                     name `{arg}:`",
                    render(call)
                ),
                usage,
            );
            return false;
        }
        let given = args.len() + usize::from(method);
        let (least, most) = (signature.least, signature.most);
        if given >= least && most.is_none_or(|most| given <= most) {
            return true;
        }
        let takes = match most {
            Some(most) if most == least => format!("{least}"),
            Some(most) => format!("{least} or {most}"),
            None => format!("{least} or more"),
        };
        self.refuse(
            WRONG_ARGUMENTS,
            format!(
                "`{}`: function '{name}' expects {takes} argument(s){}, but {given} provided",
                render(call),
                if method {
                    ", the value before the dot among them"
                } else {
                    ""
                }
            ),
            usage,
        );
        false
    }

    /// What `name` takes where the call is written, for a message.
    fn takes(&self, name: &str, what: &str) -> String {
        if self.at.aggregated.is_some() {
            format!(
                "the argument of an aggregate is computed on each event, where `{name}` takes \
                 {what}"
            )
        } else if builtins::is_aggregate_function(name) {
            format!("outside an `.aggregate()`, `{name}` takes {what}")
        } else {
            format!("`{name}` takes {what}")
        }
    }

    /// `count()` outside an `.aggregate()`.
    fn no_argument(&mut self, call: &Expr, name: &str) {
        let takes = if OVER_A_STEP.contains(&name) {
            "a field of a step's alias, after a sequence"
        } else if matches!(name, "count" | "first" | "last") {
            "a list, or a step's alias after a sequence"
        } else {
            "a list, or a field of a step's alias after a sequence"
        };
        let message = format!(
            "`{}` has no value here: {}",
            render(call),
            self.takes(name, takes)
        );
        let hint = self.name_it(call, name);
        self.refuse(NOT_AGGREGATED, message, hint);
    }

    /// The way to write an aggregate `call`, for a hint: over the events of
    /// a step, or in an `.aggregate()`.
    fn name_it(&self, call: &Expr, name: &str) -> String {
        if self.at.aggregated.is_some() {
            return "combine aggregates outside their arguments, as in `max(x) - avg(x)`; to \
                    aggregate what another gives, name it in a first stream's `.aggregate()` and \
                    read the name in a second stream"
                .to_string();
        }
        if let Some((alias, step)) = self.several() {
            let of = match name {
                "count" => format!("count({alias})"),
                "first" | "last" => format!("{name}({alias}).x"),
                "percentile" => format!("percentile({alias}.x, 0.95)"),
                "ema" => format!("ema({alias}.x, 12)"),
                "variance" => format!("variance(collect({alias}.x))"),
                "stddev" if !step.closure => {
                    return format!(
                        "a deviation is that of two or more events: `all {} as {alias}` takes \
                         several, and `stddev({alias}.x)` reads them",
                        step.event_type
                    );
                }
                _ => format!("{name}({alias}.x)"),
            };
            return format!("`{of}` reads the events the step `{alias}` took");
        }
        // An `.aggregate()` takes no method.
        let args: Vec<String> = match call {
            Expr::Call { func, args } => values_given(func, args).map(render).collect(),
            _ => Vec::new(),
        };
        let args = match name {
            _ if !args.is_empty() => args.join(", "),
            "count" => String::new(),
            "percentile" => "v, 0.95".to_string(),
            "ema" => "v, 12".to_string(),
            _ => "v".to_string(),
        };
        if name == "variance" {
            return format!(
                "an `.aggregate()` gives the deviation, whose square is the variance of a \
                 sample: `.aggregate(x: stddev({args})).having(x * x > 2)`"
            );
        }
        let read = if name.starts_with("count") { "n" } else { "x" };
        format!(
            "name it in the `.aggregate()` of a window and read the name: \
             `.aggregate({read}: {name}({args})).having({read} > 2)`"
        )
    }

    /// A step of the match read, by its alias, one that takes several
    /// events when there is one.
    fn several(&self) -> Option<(&'p str, &'a Taken<'p>)> {
        let Mode::Event(shape) = self.at.mode else {
            return None;
        };
        let aliased = || shape.matched.iter().filter(|s| s.alias.is_some());
        let step = aliased()
            .find(|s| s.closure)
            .or_else(|| aliased().next_back())?;
        Some((step.alias?, step))
    }

    /// `stddev(b.x)`, `collect(b)`: functions of the events a step took and
    /// of nothing else.
    fn over_a_step(&mut self, call: &Expr, name: &str, of: &Expr) {
        let written = render(call);
        // `b`, then `b.x`.
        let whole = || self.step_named(of, false).filter(|_| name == "collect");
        let of_a_field = || match of {
            Expr::Member { expr, .. } | Expr::OptionalMember { expr, .. } => {
                self.step_named(expr, true)
            }
            _ => None,
        };
        if let Some((alias, names)) = whole().or_else(of_a_field) {
            let is_a_step = || self.event().is_some_and(|event| event.has_a_step(alias));
            match names {
                Names::Unknown if !is_a_step() => return,
                Names::Match(_) | Names::Unknown => {
                    let step = match of {
                        Expr::Member { expr, .. } | Expr::OptionalMember { expr, .. } => expr,
                        step => step,
                    };
                    let of_another = given::step_by_two_names(self.v, step, self.at);
                    let its_match = of_another.map(|(_, its_match, _)| its_match);
                    let several = its_match
                        .or_else(|| self.event())
                        .is_some_and(|event| event.takes_several(alias));
                    if name == "stddev" && !several {
                        self.refuse(
                            NOT_AGGREGATED,
                            format!(
                                "`{written}` has no value: the step `{alias}` takes one event, \
                                 and a deviation is that of two or more"
                            ),
                            format!("`{}` reads the field of its event", render(of)),
                        );
                    }
                    return;
                }
                Names::Step(_) => return self.on_a_step(&written, alias, &written, None),
                Names::RefusedElsewhere => return,
                Names::Event | Names::None => {}
            }
        }
        let takes = if name == "collect" {
            "a step's alias or one of its fields, after a sequence"
        } else {
            "a field of a step's alias, after a sequence"
        };
        let message = format!("`{written}` has no value here: {}", self.takes(name, takes));
        let hint = match self.of_each_event(call, name, of) {
            Some(hint) => hint,
            None if matches!(name, "collect" | "distinct_count") && self.several().is_none() => {
                format!(
                    "`A as a -> all B as b` takes the events of a step under `b`, and \
                     `{name}(b.x)` reads them"
                )
            }
            None => self.name_it(call, name),
        };
        self.refuse(NOT_AGGREGATED, message, hint);
    }

    /// `sum(x)`, `count(x)`, `first(x)`: of a step's alias, or of a list.
    fn over_a_list(&mut self, call: &Expr, name: &str, of: &Expr) {
        let written = render(call);
        match of {
            // The events of the step `b`, `m.b`.
            _ if matches!(name, "count" | "first" | "last")
                && self.at.through_the_source(self.v, of).is_some() =>
            {
                return;
            }
            // The field of each of them, `b.x`, `m.b.x`.
            Expr::Member { expr, .. } | Expr::OptionalMember { expr, .. }
                if matches!(name, "sum" | "avg" | "min" | "max")
                    && matches!(
                        self.step_named(expr, true),
                        Some((_, Names::Match(_) | Names::Unknown))
                    ) =>
            {
                return;
            }
            Expr::Ident(alias) if matches!(name, "count" | "first" | "last") => {
                match self.names(alias, false) {
                    Names::Match(_) | Names::RefusedElsewhere | Names::Unknown => return,
                    Names::Step(step) => {
                        let list = format!("{alias}: [float]");
                        let field = (!step.closure).then_some(list.as_str());
                        return self.on_a_step(&written, alias, &written, field);
                    }
                    Names::Event | Names::None => {}
                }
            }
            Expr::Member { expr, member } => {
                // `b.x`, and `m.b.x` by the name of the match that has the step.
                let named = match &**expr {
                    Expr::Ident(alias) => Some((alias.clone(), self.names(alias, true))),
                    of => {
                        let step = given::step_by_two_names(self.v, of, self.at);
                        step.map(|(_, _, step)| (render(of), Names::Match(step)))
                    }
                };
                if let Some((alias, names)) = named {
                    let alias = alias.as_str();
                    match names {
                        Names::Match(step) => {
                            let one = !step.closure || step.event.fields.declares_a_list(member);
                            match name {
                                "first" | "last" if self.refused_as(FIRST_OF_A_FIELD) => return,
                                "first" | "last" => {
                                    return match self.never_a_list(of, false) {
                                        Some(why) => self.no_list(call, name, of, &why),
                                        None => self.first_of_a_field(name, alias, member, step),
                                    };
                                }
                                "count" if !one => {
                                    return self.count_of_a_field(&written, alias, member);
                                }
                                _ => {}
                            }
                        }
                        Names::Step(step)
                            if step.closure && !step.event.fields.declares_a_list(member) =>
                        {
                            let after = match name {
                                "count" => format!("count({alias})"),
                                "first" | "last" => format!("{name}({alias}).{member}"),
                                "variance" => format!("variance(collect({alias}.{member}))"),
                                _ => written.clone(),
                            };
                            let list = format!("{member}: [float]");
                            return self.on_a_step(&written, alias, &after, Some(&list));
                        }
                        Names::RefusedElsewhere => return,
                        Names::Step(_) | Names::Event | Names::None | Names::Unknown => {}
                    }
                }
            }
            _ => {}
        }
        if self.is_an_alias(of) {
            return self.alias_as_a_list(call, name, of);
        }
        // `count(distinct(x))`, as in an `.aggregate()`.
        let distinct = matches!(
            of,
            Expr::Call { func, .. } if matches!(&**func, Expr::Ident(f) if f == "distinct")
        );
        if name == "count" && distinct && !self.v.symbols.functions.contains_key("distinct") {
            let message = format!(
                "`{written}` has no value here: it counts the distinct values of the events of a \
                 window, in an `.aggregate()`"
            );
            let hint = match self.several() {
                Some((alias, _)) => format!(
                    "`count_distinct({alias}.x)` counts the distinct values of a field of the \
                     events the step `{alias}` took"
                ),
                None => self.name_it(call, name),
            };
            return self.refuse(NOT_AGGREGATED, message, hint);
        }
        // The event of a source of a join is one, as that of a step may be: `Order.x`.
        if matches!(name, "sum" | "avg" | "min" | "max")
            && given::a_number_of_a_source(self.v, of, self.at)
        {
            return;
        }
        if let Some(why) = self.never_a_list(of, true) {
            self.no_list(call, name, of, &why);
        }
    }

    /// Whether `e` is an alias, or the type read, alone.
    fn is_an_alias(&self, e: &Expr) -> bool {
        matches!(
            e,
            Expr::Ident(name) if !self.at.binds(name) && matches!(
                self.names(name, false),
                Names::Match(_) | Names::Step(_) | Names::Event
            )
        )
    }

    /// The alias of the source of the stream, when `e` is that name alone.
    fn the_source<'e>(&self, e: &'e Expr) -> Option<&'e str> {
        let Expr::Ident(name) = e else {
            return None;
        };
        let event = self.event()?;
        (event.alias == Some(name.as_str()) && !self.at.binds(name)).then_some(name.as_str())
    }

    /// A method of the alias of the source that reads no map, `a.sum()`, or one
    /// where the event may have a field of that name. Before a `.`, the name is
    /// the event and never that field: the method is called on nothing.
    fn of_the_source(&mut self, call: &Expr, name: &str, alias: &str, args: &[Arg]) {
        let written = render(call);
        let of_a_list = matches!(name, "len" | "filter" | "map") || OF_A_LIST.contains(&name);
        let (code, takes) = if of_a_list {
            (NOT_AGGREGATED, "a list")
        } else {
            (WRONG_ARGUMENTS, "a value")
        };
        let method = written.strip_prefix(alias).unwrap_or_default();
        let key = match args {
            [Arg::Positional(key)] => key.literal(),
            _ => &Expr::Null,
        };
        let hint = match (name, key) {
            ("get", Expr::Str(field)) => format!("write `{alias}.{field}`"),
            _ => in_a_window(name, alias)
                .unwrap_or_else(|| format!("call it on a field of the event, `{alias}.x{method}`")),
        };
        self.refuse(
            code,
            format!(
                "`{written}` has no value: `{alias}` stands for an event, and `{name}` takes {takes}"
            ),
            format!("{hint}; for a field named `{alias}`, write `{alias}.{written}`"),
        );
    }

    /// A function of lists given the alias of a step alone: `len(b)`,
    /// `sort(b)`, `b.count()`. The alias stands for an event.
    fn alias_as_a_list(&mut self, call: &Expr, name: &str, of: &Expr) {
        let Expr::Ident(alias) = of else {
            return;
        };
        // In the condition of a step, whether the step is a closure.
        let step = match self.names(alias, false) {
            // Of one event, `len` may be the number of its fields.
            Names::Match(step) | Names::Step(step) if name == "len" && !step.closure => return,
            Names::Match(_) => None,
            Names::Step(step) => Some(step.closure),
            Names::Event if name != "len" => None,
            _ => return,
        };
        if name != "len" && !matches!(name, "filter" | "map") && !OF_A_LIST.contains(&name) {
            return;
        }
        let written = render(call);
        let after = match name {
            "count" | "len" => format!("count({alias})"),
            "first" | "last" => format!("{name}({alias}).x"),
            "sum" | "avg" | "min" | "max" => format!("{name}({alias}.x)"),
            "filter" | "map" => format!("collect({alias}).{name}(...)"),
            _ => format!("collect({alias}.x)"),
        };
        let list = format!("{alias}: [float]");
        if let Some(closure) = step {
            let field = (!closure).then_some(list.as_str());
            return self.on_a_step(&written, alias, &after, field);
        }
        let message = format!(
            "`{written}` has no value: `{alias}` stands for an event, and `{name}` takes a list"
        );
        if self.event().is_some_and(|e| e.step(alias).is_some()) {
            let hint = format!("`{after}` reads the events the step `{alias}` took");
            return self.refuse(NOT_AGGREGATED, message, hint);
        }
        let hint = in_a_window(name, alias)
            .unwrap_or_else(|| format!("read a list the event carries, `{alias}.xs`"));
        self.refuse(
            NOT_AGGREGATED,
            message,
            format!(
                "{hint}; a field the event holds under the name `{alias}` is read once declared, \
                 `{list}`"
            ),
        );
    }

    /// `sum(of)` where `of` is known to be no list.
    fn no_list(&mut self, call: &Expr, name: &str, of: &Expr, why: &str) {
        let message = format!(
            "`{}` has no value here: {}, and {why}",
            render(call),
            self.takes(name, "a list")
        );
        let hint = self
            .of_each_event(call, name, of)
            .unwrap_or_else(|| self.name_it(call, name));
        self.refuse(NOT_AGGREGATED, message, hint);
    }

    /// The way to compute `of`, which reads an event that a closure took,
    /// for each of them.
    fn of_each_event(&self, call: &Expr, name: &str, of: &Expr) -> Option<String> {
        let steps = match self.at.mode {
            Mode::Event(shape) if self.at.aggregated.is_none() => &shape.matched,
            Mode::Step(reads) => &reads.steps,
            Mode::Event(_) | Mode::Item(_) | Mode::AtLoad => return None,
        };
        // A field of one of them: `b?.x`, `b[0].x`, `first(b).x`.
        let field = match of {
            // The number of the events.
            Expr::Member { member, .. } if member == "LEN" => return None,
            Expr::Member { expr, member } | Expr::OptionalMember { expr, member } => self
                .event_of_a_step(expr)
                .filter(|(_, step)| step.closure)
                .map(|(alias, _)| (alias, member)),
            _ => None,
        };
        if let Some((alias, field)) = field {
            let of = render(of);
            // The field, and what the call takes after it.
            let mut takes = vec![format!("{alias}.{field}")];
            if let Expr::Call { func, args } = call {
                takes.extend(values_given(func, args).skip(1).map(render));
            }
            let each = match name {
                "count" => {
                    return Some(format!(
                        "`count({alias})` counts the events `{alias}` took, and `len({of})` is \
                         the length of a list the event holds"
                    ))
                }
                "first" | "last" => {
                    return Some(format!(
                        "`{name}({alias}).{field}` reads the field of the {name} event `{alias}` \
                         took, and `{of}.{name}()` the {name} element of a list the event holds"
                    ))
                }
                "variance" => format!("variance(collect({alias}.{field}))"),
                _ => format!("{name}({})", takes.join(", ")),
            };
            let mut hint = self.write(&each);
            if matches!(name, "sum" | "avg" | "min" | "max" | "variance") {
                hint.push_str(&format!(
                    "; `{of}.{name}()` is that of a list the event holds"
                ));
            }
            return Some(hint);
        }
        let alias = steps
            .iter()
            .filter(|step| step.closure)
            .find_map(|step| step.alias.filter(|a| of.reads_alias(a)))?;
        let each = with_field_of(of, alias, "e").filter(|_| !of.mentions_name("e"));
        let list = match &each {
            Some(each) => format!("collect({alias}).map(e => {})", render(each)),
            None => format!("collect({alias}).map(e => ...)"),
        };
        Some(match name {
            "count" => format!("`count({alias})` counts the events `{alias}` took"),
            "first" | "last" => format!(
                "`{name}({alias})` is an event `{alias}` took: read its fields, \
                 `{name}({alias}).x`"
            ),
            "sum" | "avg" | "min" | "max" | "variance" => format!(
                "`{}` reads one of the events `{alias}` took; for each of them, {}",
                render(of),
                self.write(&format!("{name}({list})"))
            ),
            _ => format!(
                "`{}` takes a field of the alias, `{name}({alias}.x)`; `{list}` is the list of \
                 a value computed for each event",
                call_name(call)
            ),
        })
    }

    /// How to write `read`, which is over the events of a step: on a match,
    /// and not while a step is judged.
    fn write(&self, read: &str) -> String {
        match self.at.mode {
            Mode::Step(_) => format!("write `{read}`, in a `.where()` after the last step"),
            Mode::Event(_) | Mode::Item(_) | Mode::AtLoad => format!("write `{read}`"),
        }
    }

    /// `count(b.x)` of a closure's alias, where `x` is not declared a list.
    fn count_of_a_field(&mut self, written: &str, alias: &str, field: &str) {
        self.refuse(
            NOT_AGGREGATED,
            format!(
                "`{written}` counts no event: `{alias}.{field}` is a field of one event that \
                 `{alias}` took"
            ),
            format!(
                "`count({alias})` counts the events `{alias}` took, and \
                 `count_distinct({alias}.{field})` the values of the field; `len({alias}.{field})` \
                 is the length of a list that this event holds"
            ),
        );
    }

    /// `first(b.x)`, an element of `x` where that is a list. Where nothing says
    /// what `x` holds, it may be meant for that field of an event of `b`: so of
    /// a closure, and in the stream that makes the match.
    fn first_of_a_field(&mut self, name: &str, alias: &str, member: &str, step: &Taken<'p>) {
        let is_meant = step.closure || self.event().is_some_and(Shape::is_made_here);
        let mut is_a_list = |event: &Shape<'p>, field: &str| {
            let is_one = event.kinds(field) == Kinds::LIST || event.fields.declares_a_list(field);
            is_one.then_some(true)
        };
        let known = step.event.answers(member, &mut is_a_list);
        if !is_meant || known || !step.event.gives(member) {
            return;
        }
        let element = if name == "first" { "0" } else { "-1" };
        given::say(
            self.v,
            Severity::Warning,
            given::MAY_BE_CARRIED,
            format!(
                "`{name}({alias}.{member})` has no value here unless `{member}` is a list: \
                 `{name}()` takes an event of `{alias}`, or an element of a list"
            ),
            format!(
                "read the field of that event: `{name}({alias}).{member}`; of a list, write \
                 `{alias}.{member}[{element}]`"
            ),
            self.span,
        );
    }

    /// `read`, of the events of the step `alias`, in the condition of a
    /// step (E054). `after` is how an operator after the last step reads
    /// it, and `field` declares the field of the event that would make it
    /// one's own.
    fn on_a_step(&mut self, read: &str, alias: &str, after: &str, field: Option<&str>) {
        let Mode::Step(reads) = self.at.mode else {
            return;
        };
        let Some((_, step)) = reads.alias(alias) else {
            return;
        };
        let place = reads.place();
        let (why, mut hint) = if step.closure {
            (
                format!(
                    "a step is judged while the pattern still takes events, and reads `{alias}.x` \
                     of one event that `{alias}` took"
                ),
                format!("read `{after}` in a `.where()` after the last step, on the whole match"),
            )
        } else {
            (
                format!("`{alias}` takes one event, whose fields a step reads as `{alias}.x`"),
                format!(
                    "`all {} as {alias}` takes several, and a `.where()` after the last step \
                     reads `{after}`",
                    step.event_type
                ),
            )
        };
        if let Some(field) = field {
            hint.push_str(&format!(
                "; a field the event holds is read there once declared, `{field}`"
            ));
        }
        self.refuse(
            READ_ON_A_STEP,
            format!("{place} reads `{read}`, which has no value there: {why}"),
            hint,
        );
    }

    /// An operation that reads a field as one value beside a function that
    /// reads it as a list, `amount > avg(amount)`: one of them has none.
    fn read_two_ways(&mut self, operation: &Expr) {
        let Some(event) = self.event() else {
            return;
        };
        let mut values = BTreeSet::new();
        let mut lists = Vec::new();
        self.operands(operation, event, &mut values, &mut lists);
        for (field, call, of) in lists {
            // One the fields' types refuse is refused as the walk comes to
            // it.
            if values.contains(field) && self.never_a_list(of, false).is_none() {
                let why = format!("`{}` is read as one value beside it", render(of));
                self.no_list(call, call_name(call), of, &why);
            }
        }
    }

    /// The fields the operation `e` reads as one value, and the calls in it
    /// that read a field as a list.
    fn operands<'e>(
        &self,
        e: &'e Expr,
        event: &Shape<'_>,
        values: &mut BTreeSet<&'e str>,
        lists: &mut Vec<(&'e str, &'e Expr, &'e Expr)>,
    ) {
        let mut each = |operand: &'e Expr| {
            if let Some(field) = event.field(operand) {
                values.insert(field);
            } else if takes_one_value(self.v, operand) {
                self.operands(operand, event, values, lists);
            } else if let Expr::Call { func, args } = operand {
                let (name, of) = match (func.as_ref(), args.as_slice()) {
                    (Expr::Ident(name), [Arg::Positional(of)])
                        if !self.v.symbols.functions.contains_key(name) =>
                    {
                        (name, of)
                    }
                    (Expr::Member { expr, member }, []) => (member, expr.as_ref()),
                    _ => return,
                };
                let of_a_list = matches!(
                    name.as_str(),
                    "count" | "sum" | "avg" | "min" | "max" | "variance"
                );
                if let (true, Some(field)) = (of_a_list, event.field(of)) {
                    lists.push((field, operand, of));
                }
            }
        };
        match e {
            Expr::Call { args, .. } => args
                .iter()
                .for_each(|(Arg::Positional(arg) | Arg::Named(_, arg))| each(arg)),
            _ => e.each_child(&mut each),
        }
    }

    /// Report a number that is read as an integer and equals none, for which
    /// there is no value on any event: `xs[2.5]`, `round(x, 0.5)`,
    /// `n & 1.5`. A bound that is truncated, as a slice's, is one but past the
    /// integers: `range(1.0e300)`.
    fn no_integer(&mut self, e: &Expr) {
        use BinOp::{BitAnd, BitOr, BitXor, Shl, Shr};
        let literal = |e: &Expr| matches!(e.literal(), Expr::Int(_) | Expr::Float(_));
        let mut is_none: fn(&Expr) -> bool = is_no_integer;
        let (read, takes): (Vec<&Expr>, _) = match e {
            Expr::Index { index, .. } => {
                let takes = "an index is an integer, or in a map a text".to_string();
                (vec![index], takes)
            }
            // Literals alone are said in [`super::values`].
            Expr::Binary {
                op: op @ (BitAnd | BitOr | BitXor | Shl | Shr),
                left,
                right,
            } if !literal(left) || !literal(right) => {
                let takes = format!("`{}` takes two integers", op.as_str());
                (vec![left, right], takes)
            }
            Expr::Unary {
                op: UnaryOp::BitNot,
                expr,
            } if !literal(expr) => (vec![expr], "`~` takes an integer".to_string()),
            // An argument with a name is refused for its name.
            Expr::Call { args, .. } if args.iter().any(|a| matches!(a, Arg::Named(..))) => return,
            Expr::Call { func, args } => {
                let name = call_name(e);
                let (first, count) = match name {
                    _ if self.v.symbols.functions.contains_key(name) => return,
                    "range" => (0, 2),
                    "round" | "get" | "set" => (1, 1),
                    "substring" => (1, 2),
                    _ => return,
                };
                if matches!(name, "range" | "substring") {
                    is_none = is_past_the_integers;
                }
                let read = values_given(func, args).skip(first).take(count);
                (read.collect(), format!("`{name}` takes an integer"))
            }
            _ => return,
        };
        if let Some(number) = read.into_iter().find(|e| is_none(e)) {
            let (written, number) = (render(e), render(number));
            self.refuse(
                NO_VALUE,
                format!("`{written}` has no value: `{number}` is no 64-bit integer, and {takes}"),
                WRITE_AN_INTEGER.to_string(),
            );
        }
    }
}

/// The values a call gives its function, in order: the one before the dot
/// of a method, then the arguments.
pub(super) fn values_given<'e>(func: &'e Expr, args: &'e [Arg]) -> impl Iterator<Item = &'e Expr> {
    let receiver = match func {
        Expr::Member { expr, .. } => Some(&**expr),
        _ => None,
    };
    receiver
        .into_iter()
        .chain(args.iter().map(|(Arg::Positional(e) | Arg::Named(_, e))| e))
}

/// The call `name(args)` with the arguments in the order of `parameters`:
/// each that is named at the place of its parameter, the others in the
/// places left.
fn in_order(name: &str, args: &[Arg], parameters: &[String]) -> String {
    let mut places: Vec<Option<String>> = vec![None; parameters.len()];
    let mut others = Vec::new();
    for arg in args {
        let place = match arg {
            Arg::Named(given, _) => parameters.iter().position(|p| p == given),
            Arg::Positional(_) => None,
        };
        match (arg, place) {
            (Arg::Named(given, e), Some(at)) if places[at].is_none() => {
                places[at] = Some(format!("{given}: {}", render(e)));
            }
            _ => others.push(arg),
        }
    }
    let mut others = others.into_iter();
    for (place, parameter) in places.iter_mut().zip(parameters) {
        if place.is_none() {
            *place = others.next().map(|arg| match arg {
                Arg::Named(_, e) => format!("{parameter}: {}", render(e)),
                Arg::Positional(e) => render(e),
            });
        }
    }
    let args: Vec<String> = places.into_iter().flatten().collect();
    format!("{name}({})", args.join(", "))
}

/// The function a call of `name`, which none has, means: a near one of the
/// program (`own`), the one that does what `name` does in other languages,
/// or a near one of the engine (`known`).
fn near_function(name: &str, own: &[&str], known: &[&str]) -> Option<String> {
    suggest(name, own)
        .or_else(|| usual_name(name).map(str::to_string))
        .or_else(|| suggest(name, known))
}

/// What to write for the aggregate `name` of `alias`, an event read alone.
fn in_a_window(name: &str, alias: &str) -> Option<String> {
    if name == "count" {
        Some(
            "count the events of a window in its `.aggregate()` and read the name: \
             `.aggregate(n: count()).having(n > 2)`"
                .to_string(),
        )
    } else if builtins::is_aggregate_function(name) {
        Some(format!(
            "in the `.aggregate()` of a window, `{name}({alias}.x)` is computed from a field of \
             its events"
        ))
    } else {
        None
    }
}

/// The name of the function `call` calls.
fn call_name(call: &Expr) -> &str {
    match call {
        Expr::Call { func, .. } => match func.as_ref() {
            Expr::Ident(name) | Expr::Member { member: name, .. } => name,
            _ => "",
        },
        _ => "",
    }
}

/// The calls of a signature, quoted for a hint.
fn quoted_usage(signature: &Signature) -> String {
    let usage = signature.usage;
    // The call ends at its last `)`; what follows says what it is.
    let end = usage.rfind(')').map_or(usage.len(), |at| at + 1);
    let (calls, says) = usage.split_at(end);
    let calls = ["), or ", ") or "]
        .iter()
        .find_map(|or| {
            calls
                .split_once(or)
                .map(|(a, b)| format!("`{a})` or `{b}`"))
        })
        .unwrap_or_else(|| format!("`{calls}`"));
    format!("{calls}{says}")
}

/// `e` with the field `x` of an event of `alias`, `alias.x`, `alias[0].x` or
/// `first(alias).x`, read as `to.x`; `None` when it reads the alias another
/// way, or holds what the copy does not cover.
fn with_field_of(e: &Expr, alias: &str, to: &str) -> Option<Expr> {
    let is_the_alias = |e: &Expr| matches!(e, Expr::Ident(name) if name == alias);
    let is_an_event = |e: &Expr| match e {
        Expr::Index { expr, index } => {
            is_the_alias(expr) && !matches!(index.literal(), Expr::Str(_))
        }
        Expr::Call { func, args } => {
            matches!(&**func, Expr::Ident(name) if matches!(name.as_str(), "first" | "last"))
                && matches!(args.as_slice(), [Arg::Positional(of)] if is_the_alias(of))
        }
        _ => is_the_alias(e),
    };
    Some(match e {
        Expr::Null
        | Expr::Bool(_)
        | Expr::Int(_)
        | Expr::Float(_)
        | Expr::Str(_)
        | Expr::Duration(_)
        | Expr::Timestamp(_)
        | Expr::Constant(_) => e.clone(),
        Expr::Ident(name) => {
            if name == alias {
                return None;
            }
            e.clone()
        }
        // The number of the events.
        Expr::Member { expr, member } if member == "LEN" && is_the_alias(expr) => return None,
        Expr::Member { expr, member } | Expr::OptionalMember { expr, member }
            if is_an_event(expr) =>
        {
            Expr::Member {
                expr: Box::new(Expr::Ident(to.to_string())),
                member: member.clone(),
            }
        }
        Expr::Member { expr, member } => Expr::Member {
            expr: Box::new(with_field_of(expr, alias, to)?),
            member: member.clone(),
        },
        Expr::If {
            cond,
            then_branch,
            else_branch,
        } => Expr::If {
            cond: Box::new(with_field_of(cond, alias, to)?),
            then_branch: Box::new(with_field_of(then_branch, alias, to)?),
            else_branch: Box::new(with_field_of(else_branch, alias, to)?),
        },
        Expr::Binary { op, left, right } => Expr::Binary {
            op: *op,
            left: Box::new(with_field_of(left, alias, to)?),
            right: Box::new(with_field_of(right, alias, to)?),
        },
        Expr::Unary { op, expr } => Expr::Unary {
            op: *op,
            expr: Box::new(with_field_of(expr, alias, to)?),
        },
        Expr::Call { func, args } => Expr::Call {
            func: match func.as_ref() {
                name @ Expr::Ident(_) => Box::new(name.clone()),
                other => Box::new(with_field_of(other, alias, to)?),
            },
            args: args
                .iter()
                .map(|arg| match arg {
                    Arg::Positional(e) => with_field_of(e, alias, to).map(Arg::Positional),
                    Arg::Named(name, e) => {
                        with_field_of(e, alias, to).map(|e| Arg::Named(name.clone(), e))
                    }
                })
                .collect::<Option<_>>()?,
        },
        _ => return None,
    })
}
