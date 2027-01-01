//! What an expression of a stream can read, by where it is written.
//!
//! The condition of a step is judged on one event, beside the last event of
//! each step before it; an operator after the last step reads the match,
//! which answers for all the events of a step (`count(b)`, `sum(b.x)`); an
//! operator after an `.aggregate()`, a `.select()` or an `.emit()` reads
//! what that operator gave; and a stream that reads another reads what the
//! other's last operator gave. [`Shapes`] follows the operators as the
//! engine runs them, for the checks of calls ([`super::calls`]).
//!
//! The match of a join gives the fields of each source under the source's
//! name, `Order.id`, and those of the first source that carries it under
//! their own, `id` ([`Side`]).
//!
//! Where the checker cannot tell what an event holds (what a `.process()`
//! gives), a shape says so ([`Shape::unknown`]), and nothing is refused for
//! want of it.

use std::cell::RefCell;
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ops::Deref;
use std::rc::{Rc, Weak};

use super::calls::At;
use super::declared::{Declared, Types};
use super::filters::Filters;
use super::kinds::{self, Kinds};
use super::{join, names, Validator};
use crate::ast::{
    Expr, JoinClause, KleeneOp, Program, SasePatternExpr, SelectItem, Stmt, StreamOp, StreamSource,
    UntilClause,
};
use crate::beside::Time;
use crate::event::{every_event_has, TIME_KEY, TYPE_KEY};
use crate::span::Spanned;
use crate::types::Type;

/// The types the bare fields of an event are declared with.
#[derive(Debug, Clone)]
pub(super) enum Fields {
    /// Nothing says: the event is not declared, or an operator made it.
    Unknown,
    /// An event of one of these types.
    Of(Rc<Declared>, Types),
}

/// What the events that have a field are declared to hold in it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Held {
    /// Each a duration, or each a date.
    Time(Time),
    /// Each the time of an event or the one that a match took, which the engine gives.
    Milliseconds,
    /// Something else, or not all the same.
    Another,
}

impl Fields {
    /// The type `field` is declared with, when the event holds no list in
    /// it whichever of its types it has.
    pub(super) fn never_a_list(&self, field: &str) -> Option<&Type> {
        self.declared_as(field, |ty| !may_be_a_list(ty))
    }

    /// The type `field` is declared with, when each of the event's types
    /// declares it with one that `is` looked for.
    pub(super) fn declared_as(
        &self,
        field: &str,
        is: impl Fn(&Type) -> bool + Copy,
    ) -> Option<&Type> {
        let mut first = None;
        for ty in self.declared(field) {
            let ty = ty.filter(|ty| is(ty))?;
            first.get_or_insert(ty);
        }
        first
    }

    /// Whether `field` is declared, for one of the event's types, with a
    /// type a list may have.
    pub(super) fn declares_a_list(&self, field: &str) -> bool {
        self.declared(field).flatten().any(may_be_a_list)
    }

    /// Whether `field` is an object, for each of the event's types that declares
    /// it ([`Declared::is_an_object`]).
    fn are_objects<'s, 'f>(
        &'s self,
        field: &'f str,
    ) -> impl Iterator<Item = Option<bool>> + use<'s, 'f> {
        let declared = match self {
            Self::Unknown => None,
            Self::Of(declared, _) => Some(declared),
        };
        let types = self.declared(field).flatten();
        types.filter_map(move |ty| Some(declared?.is_an_object(ty)))
    }

    /// Whether one of the event's types is declared with `field`.
    pub(super) fn declares(&self, field: &str) -> bool {
        self.declared(field).flatten().next().is_some()
    }

    /// The type of the event, when it has one and is declared.
    pub(super) fn only_type(&self) -> Option<&str> {
        match self {
            Self::Unknown => None,
            Self::Of(declared, types) => declared.only(types),
        }
    }

    /// What each of the event's types declares `field` with.
    fn declared<'s, 'f>(
        &'s self,
        field: &'f str,
    ) -> impl Iterator<Item = Option<&'s Type>> + use<'s, 'f> {
        let types = match self {
            Self::Unknown => None,
            Self::Of(declared, types) => Some(declared.fields(types, field)),
        };
        types.into_iter().flatten()
    }

    /// The fields of an event that comes from any of `sources`. A type that
    /// several of them have counts once: a merge of merges holds no more
    /// than the types it reads.
    fn of_any(sources: impl IntoIterator<Item = Self>) -> Self {
        let with = |all: Self, source: Self| match (all, source) {
            (Self::Of(declared, types), Self::Of(_, more)) => Self::Of(declared, types.with(&more)),
            _ => Self::Unknown,
        };
        sources.into_iter().reduce(with).unwrap_or(Self::Unknown)
    }
}

/// Whether each value of the type is a number for the engine: a time and a duration
/// are.
pub(super) fn is_a_number(ty: &Type) -> bool {
    match ty {
        Type::Timestamp | Type::Duration => true,
        Type::Optional(ty) => is_a_number(ty),
        ty => ty.is_numeric(),
    }
}

/// Whether a value of type `ty` may be a list. A named type may be an alias
/// of one.
pub(super) fn may_be_a_list(ty: &Type) -> bool {
    match ty {
        Type::Array(_)
        | Type::Tuple(_)
        | Type::Stream(_)
        | Type::Named(_)
        | Type::Any
        | Type::Unknown => true,
        Type::Optional(inner) => may_be_a_list(inner),
        Type::Int
        | Type::Float
        | Type::Bool
        | Type::Str
        | Type::Timestamp
        | Type::Duration
        | Type::Null
        | Type::Map(..)
        | Type::Record(_) => false,
    }
}

/// Whether no value of type `ty` is a string. JSON writes a timestamp and a
/// duration as one, and a named type may be an alias of one.
pub(super) fn is_no_string(ty: &Type) -> bool {
    use Type::{Array, Bool, Float, Int, Map, Optional, Tuple};
    match ty {
        Optional(inner) => is_no_string(inner),
        ty => matches!(ty, Int | Float | Bool | Array(_) | Tuple(_) | Map(..)),
    }
}

/// The names an event holds, whatever their values.
#[derive(Debug, Clone)]
pub(super) enum Names<'p> {
    /// The checker cannot tell: an event of the outside carries fields that
    /// its declaration does not list, and so may what a function emits.
    Open,
    /// Those that one of these gave, and no other: several for an event of
    /// a `merge()`. Its `timestamp` and its `event_type` are read on every
    /// event.
    Given(Rc<Origins<'p>>),
}

/// What gave an event its names: several for an event of a `merge()`, each
/// here once.
#[derive(Debug, Clone, Default)]
pub(super) struct Origins<'p> {
    all: Vec<Rc<Given<'p>>>,
    /// The names that they give, all together.
    names: BTreeSet<&'p str>,
    /// One is a function's `emit`: such an event may come from outside too.
    of_a_function: bool,
}

impl<'p> Origins<'p> {
    fn of(given: Given<'p>) -> Rc<Self> {
        Rc::new(Self {
            names: given.names.iter().copied().collect(),
            of_a_function: matches!(given.by, By::Functions(_)),
            all: vec![Rc::new(given)],
        })
    }

    /// Those of another event too, each once.
    fn add(&mut self, more: &Self) {
        match &*more.all {
            all if self.all.is_empty() => self.all.extend_from_slice(all),
            [given] => {
                if !self.all.iter().any(|one| Rc::ptr_eq(one, given)) {
                    self.all.push(Rc::clone(given));
                }
            }
            all => {
                let seen: HashSet<_> = self.all.iter().map(Rc::as_ptr).collect();
                let new = all
                    .iter()
                    .filter(|given| !seen.contains(&Rc::as_ptr(given)));
                self.all.extend(new.cloned());
            }
        }
        self.names.extend(&more.names);
        self.of_a_function |= more.of_a_function;
    }
}

impl<'p> Deref for Origins<'p> {
    type Target = [Rc<Given<'p>>];

    fn deref(&self) -> &Self::Target {
        &self.all
    }
}

impl<'p> By<'p> {
    /// The stream whose last operator gives the names, and that operator.
    pub(super) fn stream(&self) -> Option<(&'p str, &'static str)> {
        match self {
            Self::Stream(name, op) => Some((name, op)),
            _ => None,
        }
    }
}

impl<'p> Names<'p> {
    fn given(names: Vec<(&'p str, Kinds)>, by: By<'p>) -> Self {
        Self::Given(Origins::of(Given::new(names, by)))
    }

    /// The names of the results of `stream`, for what reads them.
    fn of_stream(&self, stream: &'p str) -> Self {
        let Self::Given(all) = self else {
            return Self::Open;
        };
        let [given] = &***all else {
            return self.clone();
        };
        let by = match given.by {
            By::Operator(op) => By::Stream(stream, op),
            By::Match => By::MatchOf(stream),
            // A stream that passes events on gives no name of its own.
            _ => return self.clone(),
        };
        Self::Given(Origins::of(Given {
            by,
            ..(**given).clone()
        }))
    }

    /// The names of an event of any of `sources`. What several of them read
    /// counts once: a merge of merges holds no more than what gave the names
    /// it reads.
    fn of_any(sources: &[Rc<Shape<'p>>]) -> Self {
        let mut any = Origins::default();
        for source in sources {
            let Self::Given(given) = &source.names else {
                return Self::Open;
            };
            any.add(given);
        }
        Self::Given(Rc::new(any))
    }
}

/// The names given to an event.
#[derive(Debug, Clone)]
pub(super) struct Given<'p> {
    /// In the order written, each once.
    pub(super) names: Vec<&'p str>,
    /// The same, each with what its value can be.
    holds: BTreeMap<&'p str, Kinds>,
    /// Of those that are a field of a declared type, whether it is an object:
    /// `None` where it may be one, and may not.
    objects: BTreeMap<&'p str, Option<bool>>,
    pub(super) by: By<'p>,
    /// The items of an operator: the name of each, and what it computes, but
    /// for a field it keeps under its name.
    pub(super) items: Rc<[Item<'p>]>,
    /// The operator got a match, whose events each have their own `id`.
    of_a_match: bool,
    /// The event that the operator got, which [`Shapes::got`] keeps.
    got: Weak<Shape<'p>>,
}

/// An item of an operator that gives names: `total: Order.amount`.
pub(super) type Item<'p> = (&'p str, Option<&'p Expr>);

impl<'p> Given<'p> {
    fn new(given: Vec<(&'p str, Kinds)>, by: By<'p>) -> Self {
        let mut names = Vec::with_capacity(given.len());
        let mut holds = BTreeMap::new();
        for (name, kinds) in given {
            let held = holds.entry(name).or_insert_with(|| {
                names.push(name);
                Kinds::NEVER
            });
            *held = held.or(kinds);
        }
        Self {
            names,
            holds,
            objects: BTreeMap::new(),
            by,
            items: Rc::from([]),
            of_a_match: false,
            got: Weak::new(),
        }
    }

    /// Whether the value under `name`, which it gives, is an object: `None`
    /// where its type says that it may be one, and may not. A value of which
    /// nothing is known is what the program names so.
    fn is_an_object(&self, name: &str) -> Option<bool> {
        let kinds = self.holds.get(name).copied().unwrap_or(Kinds::ANY);
        if kinds == Kinds::MAP || !kinds.meets(Kinds::MAP) {
            return Some(kinds == Kinds::MAP);
        }
        self.objects.get(name).copied().unwrap_or(Some(false))
    }

    /// The event that the operator got, which it reads its items on.
    pub(super) fn got(&self) -> Option<Rc<Shape<'p>>> {
        self.got.upgrade()
    }

    /// Whether it gives the field `name`.
    pub(super) fn gives(&self, name: &str) -> bool {
        self.holds.contains_key(name)
    }

    /// The name that gives the field `member` of `object`, an event the
    /// operator got: that of its item, or `member` where it got one event.
    pub(super) fn name_of(&self, object: &str, member: &str) -> Option<&'p str> {
        let given = || self.holds.get_key_value(member).map(|(name, _)| *name);
        let item = self.item_of(object, member);
        item.or_else(|| given().filter(|_| !self.of_a_match))
    }

    /// The name of the item that is `object.member`, or `member` where the
    /// item of that name is computed from it.
    pub(super) fn item_of(&self, object: &str, member: &str) -> Option<&'p str> {
        let read = format!("{object}.{member}");
        let is_read = |e: &Expr| is_written(e, &read);
        let item = |is: &dyn Fn(&Item<'p>) -> bool| {
            let found = self.items.iter().find(|item| is(item));
            found.map(|(name, _)| *name)
        };
        item(&|(_, e)| e.is_some_and(is_read))
            .or_else(|| item(&|(name, e)| *name == member && e.is_some_and(|e| reads(e, &is_read))))
    }
}

/// Whether `e` is `path`, a name or several joined by dots: `who.at.k`.
fn is_written(e: &Expr, path: &str) -> bool {
    match e {
        Expr::Ident(name) => name == path,
        Expr::Member { expr, member } | Expr::OptionalMember { expr, member } => {
            let before = path.strip_suffix(&**member);
            let before = before.and_then(|before| before.strip_suffix('.'));
            before.is_some_and(|before| is_written(expr, before))
        }
        _ => false,
    }
}

/// Whether `e`, or an expression it holds, `is` one looked for.
fn reads(e: &Expr, is: &dyn Fn(&Expr) -> bool) -> bool {
    let mut found = is(e);
    e.each_child(&mut |child| found = found || reads(child, is));
    found
}

/// Names of which nothing is known but that they are there.
fn of_any_kind<'p>(names: impl IntoIterator<Item = &'p str>) -> Vec<(&'p str, Kinds)> {
    names.into_iter().map(|name| (name, Kinds::ANY)).collect()
}

/// What gave an event its names.
#[derive(Debug, Clone)]
pub(super) enum By<'p> {
    /// An operator of the stream that reads it, `.select()`.
    Operator(&'static str),
    /// The last operator of a stream that gives names.
    Stream(&'p str, &'static str),
    /// A match, whose steps' fields are read through their aliases.
    Match,
    /// A match a stream passes on.
    MatchOf(&'p str),
    /// The `emit T(...)` of the program's functions, for a type that no
    /// `event` declares: an event of that type may also come from outside,
    /// with other fields.
    Functions(&'p str),
    /// `timer(...)`.
    Timer,
    /// The matcher of a `.pattern()`, which reads its parameter: a list of
    /// events, each what this one is.
    Pattern(Rc<Shape<'p>>),
}

/// What gives an event fields that its names do not say.
#[derive(Debug, Clone, Copy)]
pub(super) enum Emitted<'p> {
    /// Each `emit T(...)` of a function, and each `.emit as T(...)`, of its
    /// type `T`.
    As(&'p str),
    /// The functions that this expression calls, that of a `.process()`.
    By(&'p Expr),
}

impl<'p> Emitted<'p> {
    /// The type; none for the functions of a `.process()`, whose stream alone has
    /// them.
    const fn by(&self) -> Option<&'p str> {
        match *self {
            Self::As(event_type) => Some(event_type),
            Self::By(_) => None,
        }
    }
}

/// The key of `.partition_by()`, or of a source of a join, read by `reader`
/// on each event it gets.
#[derive(Debug, Clone)]
pub(super) struct Key<'p> {
    pub(super) field: String,
    /// `Payment` where the key is written `Payment.region` over a match that
    /// gives fields under that name: a key is one name.
    pub(super) of: Option<&'p str>,
    /// The source that `.on()` joins by it.
    pub(super) on: Option<&'p str>,
    /// "the `.window()`", "the step 'A'".
    pub(super) reader: String,
    pub(super) event: Rc<Shape<'p>>,
    /// The operator to point at; `None` for the key of a named pattern.
    pub(super) at: Option<usize>,
}

/// The fields a match holds under names of its own.
pub(super) const OF_A_MATCH: [&str; 6] = [
    "match_count",
    "match_duration_ms",
    "match_rate",
    "stream",
    "_kleene_truncated",
    "_enumeration_truncated",
];
/// Those of them that are numbers.
pub(super) const MATCH_NUMBERS: [&str; 3] = ["match_count", "match_duration_ms", "match_rate"];

/// A step of a pattern, as the operators after it and the conditions of the
/// other steps read it by its alias.
#[derive(Debug, Clone)]
pub(super) struct Taken<'p> {
    pub(super) event_type: &'p str,
    /// The type of its event as its condition judges it: `event_type`, or that at
    /// the source of a stream which only filters ([`Filters::source`]).
    pub(super) source: &'p str,
    /// `None` for a step without one, and for a `.not()` clause.
    pub(super) alias: Option<&'p str>,
    /// `all B as b`: it takes several events, and `b.x` is the last one's.
    pub(super) closure: bool,
    /// A `.not()` clause or a negated item: it takes no event. So does the event that ends a
    /// closure.
    pub(super) negated: bool,
    /// The event that ends the closure before it, `until C`.
    pub(super) until: bool,
    /// The step whose event ends the match.
    pub(super) ends_run: bool,
    beside: names::Beside,
    /// Another step has taken its event under this alias, before this one:
    /// not so of the alternatives of an `or`, of which a match has one.
    again: bool,
    /// No step after it has its alias: it answers for all those that do.
    answers: bool,
    /// The stream whose match it is a step of, or the first of those of which
    /// it is one, among the steps of several matches.
    of: Option<&'p str>,
    /// The event that the alias reads once the step has taken its own: that
    /// one, or where other steps before have the alias, that of any of them
    /// ([`Shapes::read_by_alias`]).
    pub(super) event: Rc<Shape<'p>>,
}

impl<'s> From<&'s Taken<'_>> for names::Written<'s> {
    fn from(step: &'s Taken<'_>) -> Self {
        Self {
            event_type: step.event_type,
            alias: step.alias,
            closure: step.closure,
            negated: step.negated,
            until: step.until,
            ends_run: step.ends_run,
            beside: &step.beside,
        }
    }
}

/// A source of a join, whose fields a match gives under the source's name:
/// `Order.id`.
#[derive(Debug)]
pub(super) struct Side<'p> {
    /// Its name in `join(...)`.
    pub(super) source: &'p str,
    /// The type or the stream whose events its stream reads one at a time,
    /// `Payment` for `stream Paid = Payment.where(...)`. It names the source
    /// too, where no other source has that name or reads it.
    reads: Option<String>,
    /// The field `.on()` joins it by.
    pub(super) key: Option<String>,
    /// What its events hold.
    pub(super) event: Rc<Shape<'p>>,
}

/// The sources of a join, in the order written.
type Sides<'p> = Rc<[Side<'p>]>;

/// What a match of a join gives fields under one name, `Order` in
/// `Order.id`.
#[derive(Debug, Default)]
pub(super) struct Under<'a, 'p> {
    /// The event of one source, or those that the matches it joins give under
    /// that name, in the order the engine looks for them.
    pub(super) events: Vec<Found<'a, 'p>>,
    /// The sources that read the name, two or more, where nothing answers to
    /// it: each gives its fields under its own name alone.
    pub(super) either: Vec<&'a Side<'p>>,
    /// Two of the matches that one match joins have the name: each is asked in
    /// turn for a field, and the name is no one event.
    pub(super) two: bool,
}

/// An event that a match gives fields of, under the name of its source or of
/// the step that took it.
#[derive(Debug, Clone, Copy)]
pub(super) struct Found<'a, 'p> {
    pub(super) event: &'a Shape<'p>,
    /// The field its source is joined by, which a step has not.
    pub(super) key: Option<&'a str>,
    /// It is that of a step `o`, of a sequence whose matches are joined: the
    /// match has its field `id` as `o_id`, and that of a source as `Order.id`.
    pub(super) of_a_step: bool,
    /// That step is a closure, which takes several events.
    pub(super) several: bool,
}

impl Under<'_, '_> {
    /// Whether the name is that of a closure, `all B as b`, in a sequence
    /// whose matches are joined.
    pub(super) fn takes_several(&self) -> bool {
        self.events.first().is_some_and(|found| found.several)
    }

    /// Whether the name is one event, and not several, nor that of one of two.
    pub(super) fn is_one(&self) -> bool {
        self.either.is_empty() && !self.two && !self.takes_several()
    }

    /// The name, or the first of the sources it could be, and a field of it:
    /// the key it is joined by, which tells whether the match has an event of
    /// it.
    pub(super) fn a_field_of<'n>(&'n self, name: &'n str) -> (&'n str, String) {
        match (&*self.events, &*self.either) {
            ([first, ..], _) => {
                let key = first.key.map(str::to_string);
                (name, key.unwrap_or_else(|| first.event.a_field()))
            }
            ([], [side, ..]) => {
                let key = side.key.clone();
                (side.source, key.unwrap_or_else(|| side.event.a_field()))
            }
            ([], []) => (name, "x".to_string()),
        }
    }

    /// Whether one of these events may hold the field `name`: the first that
    /// does gives `Order.id` its value.
    pub(super) fn gives(&self, name: &str) -> bool {
        let sides = self.either.iter().map(|side| &*side.event);
        let mut events = self.events.iter().map(|found| found.event).chain(sides);
        events.any(|event| event.gives(name))
    }

    /// Whether one of these events may have a field `name`, which the match
    /// then has in one name: their time and their type are none.
    pub(super) fn has_a_field(&self, name: &str) -> bool {
        let mut events = self.events.iter();
        events.any(|found| found.event.has_a_field(name))
    }

    /// Whether the first of these events is that of a step.
    pub(super) fn is_a_step(&self) -> bool {
        self.events.first().is_some_and(|found| found.of_a_step)
    }

    /// Whether the field `name` is that of a step, `o_id` in the match: the
    /// first of these events that may hold it is.
    pub(super) fn gives_as_a_step(&self, name: &str) -> bool {
        let mut events = self.events.iter();
        let giving = events.find(|found| found.event.gives(name));
        giving.map_or_else(|| self.is_a_step(), |found| found.of_a_step)
    }
}

/// The sources of a join that `name` may be: the one of that name, or those
/// that read it, two or more where it names none.
fn named<'s, 'p>(sides: &'s [Side<'p>], name: &str) -> Vec<&'s Side<'p>> {
    match sides.iter().find(|side| side.source == name) {
        Some(side) => vec![side],
        None => {
            let reading = |side: &&Side<'_>| side.reads.as_deref() == Some(name);
            sides.iter().filter(reading).collect()
        }
    }
}

/// What an event holds.
#[derive(Debug, Clone)]
pub(super) struct Shape<'p> {
    /// The names that stand for the event: its type, or the stream it is a
    /// result of. `A.x` is its field `x`.
    itself: Vec<&'p str>,
    /// The stream whose operators read it, where it is a match that this
    /// stream makes.
    own: Option<&'p str>,
    /// The alias of the source. The engine reads `a.x` as the field `x`,
    /// whatever the event holds under other names.
    pub(super) alias: Option<&'p str>,
    /// The event as each branch of the `merge()` it comes from gives it: the
    /// name of a branch stands for the events that come from that branch.
    branches: Rc<[Rc<Self>]>,
    /// The branches the `merge()` declares, `stream Big = A .where(...)`:
    /// the name of each, and what it reads, whose name its events keep.
    declared_there: Rc<[(&'p str, &'p str)]>,
    /// The sources of the join whose match it is, or that a stream passed
    /// on: of one join, or of several for an event of a `merge()` of joins.
    /// Empty when it is none.
    joins: Rc<[Sides<'p>]>,
    /// What the `merge()` it comes from reads, where its own names and its
    /// type do not say what that holds: it is one of these events, a match, a
    /// result or what comes from outside. Each is here once, and none is that
    /// of another such `merge()`. The matches that join nothing are one, with
    /// the steps of all, each once: those of a thousand streams that take the
    /// same types say no more than those of one. A stream that passes it on
    /// keeps them, and not the names of the branches.
    one_of: Rc<[Rc<Self>]>,
    /// An operator added fields to it, or to one of those it may be, whose
    /// names are not looked at.
    more: bool,
    /// It comes from a `merge()` that reads something else than joins too.
    or_no_match: bool,
    /// The fields its type declares and an `.emit as T(...)` of the program
    /// leaves out, each with the stream of the first that does.
    left_out: Rc<BTreeMap<String, &'p str>>,
    /// The program gives events of its type too, by an `.emit as T(...)` or
    /// a function: a field may hold what its type does not say.
    pub(super) made_here: bool,
    /// The steps of the match it is, or that a stream passed on: empty when
    /// it is none.
    pub(super) matched: Rc<[Taken<'p>]>,
    /// The aliases of its `.not()` clauses, which take no event.
    nots: Rc<[&'p str]>,
    /// The checker follows what the event holds of a match: no name but an
    /// alias of `matched` answers for a step's events.
    pub(super) known: bool,
    /// After a `.process()`, the names that the `emit`s of the program's
    /// functions give: it holds no other.
    given: Option<Rc<BTreeSet<&'p str>>>,
    /// What gives it fields that its names do not say: of an event of a `merge()`,
    /// what gives them to each that it may be.
    pub(super) emitted: Rc<[Emitted<'p>]>,
    pub(super) fields: Fields,
    pub(super) names: Names<'p>,
}

impl<'p> Shape<'p> {
    /// An event the checker says nothing of.
    pub(super) fn unknown() -> Rc<Self> {
        Rc::new(Self {
            known: false,
            ..(*Self::made()).clone()
        })
    }

    /// An event that is no match and whose fields the checker does not
    /// know.
    fn made() -> Rc<Self> {
        Rc::new(Self {
            itself: Vec::new(),
            own: None,
            alias: None,
            branches: Rc::from([]),
            declared_there: Rc::from([]),
            joins: Rc::from([]),
            one_of: Rc::from([]),
            more: false,
            or_no_match: false,
            left_out: Rc::default(),
            made_here: false,
            matched: Rc::from([]),
            nots: Rc::from([]),
            known: true,
            given: None,
            emitted: Rc::from([]),
            fields: Fields::Unknown,
            names: Names::Open,
        })
    }

    /// An event that holds `names` and nothing else.
    fn given(names: Vec<(&'p str, Kinds)>, by: By<'p>) -> Self {
        Self {
            names: Names::given(names, by),
            ..(*Self::made()).clone()
        }
    }

    /// Whether `name` may have a value read on the event: a field it may
    /// carry, or its time or type. The matcher of a `.pattern()` reads no
    /// event by its names.
    pub(super) fn gives(&self, name: &str) -> bool {
        self.answers(name, &mut Self::gives_itself)
    }

    /// Whether `name` may be an object there, whose entry `x` is `name.x`. An
    /// event of the outside may hold any. The match of a join has none under
    /// the name of a source ([`Self::may_hold`]), and `Order.meta` where the
    /// event of `Order` has an object `meta`.
    pub(super) fn gives_an_object(&self, name: &str) -> bool {
        self.answers(name, &mut |event, name| {
            if !event.is_of_a_join() {
                let given = || event.holds(name) && event.kinds(name).meets(Kinds::MAP);
                return (matches!(event.names, Names::Open) || given()).then_some(true);
            }
            let of_a_source = event.of_a_source(name).is_some_and(|(under, field)| {
                let mut events = under.events.iter();
                events.any(|found| found.event.gives_an_object(field))
            });
            Some(of_a_source || event.may_hold(&[name]))
        })
    }

    /// Whether the event `is` what is looked for under the name `name`, or one
    /// that it may be, or that of a step, whose field `x` the match has as
    /// `a_x`: `is` tells nothing where these are to say.
    pub(super) fn answers<'s, 'n>(
        &'s self,
        name: &'n str,
        is: &mut dyn FnMut(&'s Self, &'n str) -> Option<bool>,
    ) -> bool {
        let mut seen = BTreeSet::new();
        let mut todo = vec![(self, name)];
        while let Some((event, name)) = todo.pop() {
            if !seen.insert((std::ptr::from_ref(event), name.len())) {
                continue;
            }
            match is(event, name) {
                Some(true) => return true,
                Some(false) => {}
                None if event.one_of.is_empty() => todo.extend(event.of_its_steps(name)),
                None => todo.extend(event.one_of.iter().map(|event| (&**event, name))),
            }
        }
        false
    }

    /// [`Self::gives`], or `None` where that is what one of its steps, or of
    /// the events of a `merge()` it may be, gives.
    fn gives_itself(&self, name: &str) -> Option<bool> {
        if every_event_has(name) && self.matcher().is_none() {
            return Some(true);
        }
        // A field of a source in one name.
        if let Some((under, field)) = self.of_a_source(name) {
            if under.has_a_field(field) {
                return Some(true);
            }
            if !self.may_hold(&[name]) {
                return Some(false);
            }
        }
        // What the events of a step of a match it joins hold is not looked at.
        let of_a_step = |event: &Self| event.of_its_steps(name).next().is_some();
        let gives = matches!(self.names, Names::Open)
            || self.holds(name)
            || (self.one_of.is_empty() && self.events_behind().any(of_a_step));
        gives.then_some(true)
    }

    /// The events of the steps of which `name` may be a field, as the match
    /// has it, `a_x`: each with that field, `x`.
    fn of_its_steps<'s, 'n>(
        &'s self,
        name: &'n str,
    ) -> impl Iterator<Item = (&'s Self, &'n str)> + use<'s, 'n, 'p> {
        self.matched.iter().filter_map(move |step| {
            let field = name.strip_prefix(step.alias?)?.strip_prefix('_')?;
            Some((&*step.event, field))
        })
    }

    /// The step that a field `name` of the match is of, `a_x`, and that field, `x`,
    /// where the event of the step is known to have it: `a_timestamp` too.
    pub(super) fn held_of_a_step<'n>(&self, name: &'n str) -> Option<(&'n str, &'n str)> {
        let matches = std::iter::once(self).chain(self.events_behind());
        let mut held = matches.flat_map(|event| event.of_its_steps(name));
        let (_, field) =
            held.find(|(event, field)| event.is_given(field) || every_event_has(field))?;
        Some((&name[..name.len() - field.len() - 1], field))
    }

    /// The event of a step of which `name` is a field, `a_x`, and that field,
    /// `x`, where the event has the names it was given: of a match, or of one
    /// that this may be. Of several, one that the program's functions emit: it
    /// may come from outside with others.
    pub(super) fn given_to_a_step<'s, 'n>(&'s self, name: &'n str) -> Option<(&'s Self, &'n str)> {
        let mut closed: Option<(&Self, &str)> = None;
        let mut seen = BTreeSet::new();
        let mut todo = vec![(self, name)];
        while let Some((event, name)) = todo.pop() {
            if !seen.insert((std::ptr::from_ref(event), name.len())) {
                continue;
            }
            for (event, field) in event.each().into_iter().flat_map(|e| e.of_its_steps(name)) {
                if matches!(event.names, Names::Given(_)) {
                    if !event.closed() {
                        return Some((event, field));
                    }
                    // `a_b_x` is of the step `a_b` before `a`, and of the step
                    // `b` of the match that `a` takes.
                    if closed.is_none_or(|(_, of)| field.len() < of.len()) {
                        closed = Some((event, field));
                    }
                }
                todo.push((event, field));
            }
        }
        closed
    }

    /// The stream whose match it is, where another reads it.
    pub(super) fn match_of(&self) -> Option<&'p str> {
        let Names::Given(given) = &self.names else {
            return None;
        };
        given.iter().find_map(|given| match given.by {
            By::MatchOf(stream) => Some(stream),
            _ => None,
        })
    }

    /// Whether an operator of the stream that reads it gave it other fields: it
    /// is no longer the event that the stream reads.
    pub(super) fn is_of_an_operator(&self) -> bool {
        let Names::Given(given) = &self.names else {
            return false;
        };
        matches!(&***given, [given] if matches!(given.by, By::Operator(_)))
    }

    /// Whether it comes from outside, whatever its type declares: neither a stream nor a
    /// function of the program gives it a field.
    pub(super) fn is_of_the_outside(&self) -> bool {
        let is_one = self.one_of.is_empty() && self.branches.is_empty() && self.joins.is_empty();
        let is_open = matches!(self.names, Names::Open) && self.emitted.is_empty();
        self.known && is_one && is_open
    }

    /// Whether it is the match that the stream reading it makes.
    pub(super) fn is_made_here(&self) -> bool {
        let Names::Given(given) = &self.names else {
            return false;
        };
        matches!(&***given, [given] if matches!(given.by, By::Match))
    }

    /// Whether a step that has an alias takes an event that is known to hold
    /// the field `name`.
    pub(super) fn has_a_step_with(&self, name: &str) -> bool {
        let mut steps = self.matched.iter();
        steps.any(|step| step.alias.is_some() && step.event.holds(name))
    }

    /// Whether a step of the match, or of one that this may be, takes the
    /// events of type `event_type`.
    pub(super) fn takes(&self, event_type: &str) -> bool {
        let mut steps = self.each().into_iter().flat_map(|e| e.matched.iter());
        steps.any(|step| step.event_type == event_type)
    }

    /// The events that it may be, of those that a `merge()` reads; itself
    /// where its own names and its type say what it holds.
    pub(super) fn each(&self) -> Vec<&Self> {
        if self.one_of.is_empty() {
            return vec![self];
        }
        self.one_of.iter().map(|event| &**event).collect()
    }

    /// Of the matches it may be, that of which a step is known to hold the field
    /// `name`, or else the first: the stream that makes it, for a hint, and the
    /// steps it has.
    pub(super) fn a_match_with(&self, name: &str) -> Option<(&'p str, Vec<Taken<'p>>)> {
        let steps = || {
            self.each()
                .into_iter()
                .flat_map(|event| event.matched.iter())
        };
        let known = steps().find(|step| step.alias.is_some() && step.event.holds(name));
        let stream = known.and_then(|step| step.of).or_else(|| self.match_of())?;
        let of_it = steps().filter(|step| step.of.is_none_or(|of| of == stream));
        Some((stream, of_it.cloned().collect()))
    }

    /// Whether each event read here is without the field `name`, for what is
    /// known of it: its type is declared without it, operators gave it other
    /// names, or it is a match of such events. An event that nothing declares
    /// may hold any. What the match of a join gives of a source in one name,
    /// `Order.id`, is looked at by [`super::given`].
    pub(super) fn lacks(&self, name: &str) -> bool {
        let mut seen = BTreeSet::new();
        let mut todo = vec![(self, name)];
        while let Some((event, name)) = todo.pop() {
            if !seen.insert((std::ptr::from_ref(event), name.len())) {
                continue;
            }
            let may_have_any = every_event_has(name) || !event.listed();
            if may_have_any || event.of_a_source(name).is_some() || event.holds(name) {
                return false;
            }
            for event in std::iter::once(event).chain(event.events_behind()) {
                todo.extend(event.of_its_steps(name));
            }
        }
        true
    }

    /// The names that the event is given, or that the types it may be of
    /// declare.
    fn names_said(&self) -> Vec<&str> {
        match (&self.names, &self.fields) {
            (Names::Given(all), _) => {
                let names = all.iter().flat_map(|given| &given.names);
                names.copied().collect()
            }
            (Names::Open, Fields::Of(declared, types)) => declared.names_of(types).collect(),
            (Names::Open, Fields::Unknown) => Vec::new(),
        }
    }

    /// The names that the events read here are known to have, those of the
    /// steps of a match included, for a hint.
    pub(super) fn names_known(&self) -> Vec<String> {
        let mut names = Vec::new();
        for event in std::iter::once(self).chain(self.events_behind()) {
            names.extend(event.names_said().into_iter().map(str::to_string));
            for step in event.matched.iter() {
                let fields = step.event.names_said().into_iter();
                names.extend(fields.filter_map(|field| Some(format!("{}_{field}", step.alias?))));
            }
        }
        let mut seen = BTreeSet::new();
        names.retain(|name| !name.starts_with('_') && seen.insert(name.clone()));
        names
    }

    /// Whether the event may have a field `name`: its time and its type are
    /// none.
    fn has_a_field(&self, name: &str) -> bool {
        match name {
            TIME_KEY => false,
            TYPE_KEY => !self.closed() || self.holds(name),
            name => self.gives(name),
        }
    }

    /// Whether the event is known to hold the field `name`: an operator gave
    /// it, or its type declares it.
    pub(super) fn holds(&self, name: &str) -> bool {
        // An event that is given all its names has those of what it is made of.
        let behind = || self.events_behind().any(|event| event.is_given(name));
        let of_a_join = || behind() && self.leaves_out(name) != Some(true);
        self.is_given(name) || (matches!(self.names, Names::Open) && of_a_join())
    }

    /// Whether an operator gave the event the field `name`, or its type
    /// declares it: not so of a field that a join reads of its sources.
    pub(super) fn is_given(&self, name: &str) -> bool {
        match &self.names {
            Names::Given(all) => all.names.contains(name) && self.leaves_out(name) != Some(true),
            Names::Open => {
                self.fields.declares(name) || self.branches.iter().any(|e| e.is_given(name))
            }
        }
    }

    /// Whether the match of a join is without the field `name` that events it
    /// is made of have: it has no object under the name of a source
    /// ([`Self::joined`]). `None` where the field may be one, and may not.
    fn leaves_out(&self, name: &str) -> Option<bool> {
        if !self.is_of_a_join() || name.contains('.') {
            return Some(false);
        }
        let mut left_out = Some(true);
        for (event, its_objects) in self.joined(name) {
            if !event.holds(name) {
                continue;
            }
            match event.is_an_object(name) {
                Some(true) if !its_objects => {}
                None if !its_objects => left_out = None,
                _ => return Some(false),
            }
        }
        left_out
    }

    /// Whether the field `name` of the match of a join may be an object, which
    /// the match does not have under that name, and may be another value.
    pub(super) fn may_leave_out(&self, name: &str) -> bool {
        self.leaves_out(name).is_none()
    }

    /// Whether an event that the match of a join is made of has a field `name`
    /// that is an object, or may be one: the match has no such object under that
    /// name.
    pub(super) fn has_an_object_left_out(&self, name: &str) -> bool {
        let is_a_field = || self.joined(name).any(|(event, _)| event.holds(name));
        self.leaves_out(name) != Some(false) && is_a_field()
    }

    /// Whether `name` is the alias of a `.not()` clause of the match, and of no
    /// field.
    pub(super) fn has_a_not(&self, name: &str) -> bool {
        self.nots.contains(&name) && !self.holds(name)
    }

    /// Whether the field `name`, which the event is known to hold, is an object:
    /// `None` where it may be one, and may not.
    fn is_an_object(&self, name: &str) -> Option<bool> {
        let mut is = BTreeSet::new();
        for event in std::iter::once(self).chain(self.events_behind()) {
            match &event.names {
                Names::Given(all) => {
                    let giving = all.iter().filter(|given| given.holds.contains_key(name));
                    is.extend(giving.map(|given| given.is_an_object(name)));
                }
                Names::Open => is.extend(event.fields.are_objects(name)),
            }
        }
        let first = is.pop_first()?;
        first.filter(|_| is.is_empty())
    }

    /// Whether the event, of which the checker says nothing, may hold the field
    /// `name`.
    pub(super) fn may_be_given(&self, name: &str) -> bool {
        !self.known && self.given.as_ref().is_none_or(|names| names.contains(name))
    }

    /// Whether what operators compute under the name `name` `is` what is looked
    /// for, whichever of them gave the event.
    pub(super) fn is_computed_as(&self, name: &str, is: &dyn Fn(&Expr) -> bool) -> bool {
        let Names::Given(all) = &self.names else {
            return false;
        };
        let mut giving = all.iter().filter(|given| given.holds.contains_key(name));
        let computed = |given: &Rc<Given<'_>>| {
            let mut items = given.items.iter();
            items.any(|(item, e)| *item == name && e.is_some_and(is))
        };
        giving.clone().next().is_some() && giving.all(computed)
    }

    /// Whether the event holds the field `name`, for what is known of it: one
    /// of the outside may carry any.
    pub(super) fn is_held(&self, name: &str) -> bool {
        match &self.names {
            Names::Given(_) => self.gives(name),
            Names::Open => self.holds(name),
        }
    }

    /// Whether the event read here may be the match of a join.
    pub(super) fn is_of_a_join(&self) -> bool {
        !self.joins.is_empty()
    }

    /// Whether every event read here is the match of a join.
    pub(super) fn is_joined(&self) -> bool {
        self.is_of_a_join() && !self.or_no_match
    }

    /// Whether it is the match of one join, whose sources are known: not one
    /// of the events a `merge()` gives.
    pub(super) fn is_of_one_join(&self) -> bool {
        self.is_of_a_join() && self.one_of.is_empty()
    }

    /// The sources of the join whose match it is, or of the joins whose
    /// matches a `merge()` gives.
    pub(super) fn sides(&self) -> impl Iterator<Item = &Side<'p>> {
        self.joins.iter().flat_map(|sides| sides.iter())
    }

    /// The events it is one of, or those whose match it is.
    pub(super) fn made_of(&self) -> impl Iterator<Item = &Self> {
        let of_the_match = self.sides().filter(|_| self.one_of.is_empty());
        let one_of = self.one_of.iter().map(|event| &**event);
        one_of.chain(of_the_match.map(|side| &*side.event))
    }

    /// Whether an event read here may hold one of `fields` of its own, for
    /// what is known of it: an object `user`, whose entry `name` is then read
    /// as `user.name`, or a field `user.name`, whose name has a dot. They
    /// begin with one name. An event of the outside may hold any. A value that
    /// is no object the match of a join gives all the same: that is not looked
    /// at.
    pub(super) fn may_hold(&self, fields: &[&str]) -> bool {
        let may = |event: &Self| {
            let gives = || fields.iter().any(|field| event.gives(field));
            !event.closed() || gives()
        };
        if !self.is_of_a_join() {
            return may(self);
        }
        let name = fields[0];
        let name = name.split_once('.').map_or(name, |(name, _)| name);
        let mut events = self.joined(name);
        events.any(|(event, its_objects)| its_objects && may(event))
    }

    /// The events that the match of a join is made of, at any depth and itself
    /// no match of one: each with whether the match has an object `name` of that
    /// event, or a field `name.x`, under its own name. It has it under the name
    /// of its source alone where `name` is that of a source, or one that the
    /// events of another source give fields under (`JoinBuffer::gives_bare` in
    /// varpulis-runtime).
    fn joined<'s>(&'s self, name: &'s str) -> impl Iterator<Item = (&'s Self, bool)> {
        let under = self.giving_under(name);
        let mut seen = BTreeSet::new();
        let mut todo = vec![(self, true)];
        std::iter::from_fn(move || {
            while let Some((event, has)) = todo.pop() {
                if !seen.insert((std::ptr::from_ref(event), has)) {
                    continue;
                }
                if !event.is_of_a_join() {
                    return Some((event, has));
                }
                let gives_under = |event: &Self| under.contains(&std::ptr::from_ref(event));
                let has = has && !event.names_a_source(name);
                let another = event.is_of_one_join() && event.made_of().any(gives_under);
                let made_of = event.made_of();
                todo.extend(made_of.map(|of| (of, has && (!another || gives_under(of)))));
            }
            None
        })
    }

    /// Those of the events it is made of, at any depth and with itself, that
    /// give fields under `name`, or are the match of one that does.
    fn giving_under(&self, name: &str) -> BTreeSet<*const Self> {
        let mut giving = BTreeSet::new();
        let mut seen = BTreeSet::new();
        // Each comes again once those it is made of are known.
        let mut todo = vec![(self, false)];
        while let Some((event, again)) = todo.pop() {
            let at = std::ptr::from_ref(event);
            if again {
                let mut made_of = event.made_of().map(std::ptr::from_ref);
                if made_of.any(|event| giving.contains(&event)) {
                    giving.insert(at);
                }
            } else if seen.insert(at) {
                if event.step(name).is_some() || event.names_a_source(name) {
                    giving.insert(at);
                }
                todo.push((event, true));
                todo.extend(event.made_of().map(|event| (event, false)));
            }
        }
        giving
    }

    /// Whether `name` is that of one source of the join whose match it is.
    pub(super) fn names_a_source(&self, name: &str) -> bool {
        let mut joins = self.joins.iter();
        self.is_of_one_join() && joins.any(|sides| named(sides, name).len() == 1)
    }

    /// The events it is made of, those that these are made of, and so on: none
    /// for an event that is no match of a join. What one is made of is looked
    /// at once.
    pub(super) fn events_behind(&self) -> impl Iterator<Item = &Self> {
        let mut seen = BTreeSet::new();
        let mut todo: Vec<&Self> = self.made_of().collect();
        std::iter::from_fn(move || {
            while let Some(event) = todo.pop() {
                let mut made_of = event.made_of().peekable();
                if made_of.peek().is_none() || seen.insert(std::ptr::from_ref(event)) {
                    todo.extend(made_of);
                    return Some(event);
                }
            }
            None
        })
    }

    /// Whether the match has a step `name`, or one that it joins, at any
    /// depth: of an event of a `merge()`, each match it may be.
    pub(super) fn has_a_step(&self, name: &str) -> bool {
        let mut events = std::iter::once(self).chain(self.events_behind());
        events.any(|event| event.step(name).is_some())
    }

    /// The aliases of the steps of the match, and of those of the matches that
    /// it joins, or may be.
    pub(super) fn aliases(&self) -> Vec<&'p str> {
        let events = std::iter::once(self).chain(self.events_behind());
        let steps = events.flat_map(|event| event.matched.iter());
        steps.filter_map(|step| step.alias).collect()
    }

    /// What the match of a join gives fields under `name`: the source of
    /// that name, or the one source that reads `name`; else, of the matches
    /// it joins, what they give under it, a source or the step of a
    /// sequence. So for an event of a `merge()`, of each match it may be.
    /// `None` where it gives no field under that name.
    pub(super) fn under(&self, name: &str) -> Option<Under<'_, 'p>> {
        let mut under = Under::default();
        let mut seen = BTreeMap::new();
        // A match, then the match that each source gave it, as the engine looks
        // for the name: with each, which of the matches that a `merge()` may
        // give it is of, and those of them that have the name.
        let mut todo = vec![(self, 0)];
        let mut have = BTreeSet::new();
        while let Some((event, one)) = todo.pop() {
            if let Some(before) = seen.insert(std::ptr::from_ref(event), one) {
                // A match that is joined twice.
                let is_a_match = !event.matched.is_empty() || event.is_of_a_join();
                under.two |= before == one && is_a_match;
                continue;
            }
            // The steps of the match read are read by their aliases.
            let of_one_match = event.one_of.is_empty();
            let steps = if of_one_match && std::ptr::eq(event, self) {
                Vec::new()
            } else {
                event.steps(name)
            };
            under.events.extend(steps.iter().map(|step| Found {
                event: &step.event,
                key: None,
                of_a_step: true,
                several: step.closure,
            }));
            under.two |= !steps.is_empty() && !have.insert(one);
            if of_one_match && !steps.is_empty() {
                continue;
            }
            for (at, sides) in event.joins.iter().enumerate() {
                let one = if std::ptr::eq(event, self) {
                    at + 1
                } else {
                    one
                };
                let found = named(sides, name);
                if let [side] = *found {
                    under.two |= !have.insert(one);
                    under.events.push(Found {
                        event: &side.event,
                        key: side.key.as_deref(),
                        of_a_step: false,
                        several: false,
                    });
                    continue;
                }
                if !found.is_empty() {
                    under.either = found;
                }
                todo.extend(sides.iter().rev().map(|side| (&*side.event, one)));
            }
        }
        if !under.events.is_empty() {
            under.either.clear();
        }
        (!under.events.is_empty() || !under.either.is_empty()).then_some(under)
    }

    /// `Order.id`, the name a match of a join gives a source's field: the
    /// sources that `Order` is there, and `id`.
    pub(super) fn of_a_source<'n>(&self, name: &'n str) -> Option<(Under<'_, 'p>, &'n str)> {
        if self.joins.is_empty() {
            return None;
        }
        let (source, field) = name.split_once('.')?;
        let mut under = self.under(source)?;
        under.events.retain(|found| !found.of_a_step);
        let answers = !under.events.is_empty() || !under.either.is_empty();
        answers.then_some((under, field))
    }

    /// The event and the field that `e` reads of a source of the join,
    /// `Order.id`.
    fn of_one_source<'e>(&self, e: &'e Expr) -> Option<(&Self, &'e str)> {
        let (Expr::Member { expr, member } | Expr::OptionalMember { expr, member }) = e else {
            return None;
        };
        let Expr::Ident(source) = &**expr else {
            return None;
        };
        let event = self.under(source)?.events.first()?.event;
        Some((event, member))
    }

    /// The names under which the match of a join gives fields.
    pub(super) fn names_of_sources(&self) -> Vec<&str> {
        let mut names = Vec::new();
        let events = self.events_behind();
        for shape in std::iter::once(self).chain(events) {
            for side in shape.sides() {
                names.push(side.source);
                names.extend(side.reads.as_deref());
            }
            if !std::ptr::eq(shape, self) {
                names.extend(shape.matched.iter().filter_map(|step| step.alias));
            }
        }
        let mut seen = BTreeSet::new();
        names.retain(|name| seen.insert(*name));
        names
    }

    /// What gave the event its names: nothing where the checker cannot tell them.
    pub(super) fn origins(&self) -> &[Rc<Given<'p>>] {
        match &self.names {
            Names::Given(all) => all,
            Names::Open => &[],
        }
    }

    /// The type or the stream by whose name it is read; `None` where an operator
    /// of the stream that reads it gave it its names.
    pub(super) fn read_by_name(&self) -> Option<&'p str> {
        let is_made = |given: &Rc<Given<'_>>| matches!(given.by, By::Operator(_));
        let name = self.itself.first().copied();
        name.filter(|_| !self.origins().iter().any(is_made))
    }

    /// What the field `name` can be: what an operator computes under that
    /// name, or anything, as on the match of a join.
    pub(super) fn kinds(&self, name: &str) -> Kinds {
        let all = match &self.names {
            Names::Given(all) if !self.is_of_a_join() && all.names.contains(name) => all,
            Names::Given(_) | Names::Open => return Kinds::ANY,
        };
        // Of the events of a `merge()`, one is given the name, and another has
        // it of a step.
        if !self.one_of.is_empty() && self.is_of_a_step(name) {
            return Kinds::ANY;
        }
        let given = all.iter().filter_map(|given| given.holds.get(name));
        given.copied().reduce(Kinds::or).unwrap_or(Kinds::ANY)
    }

    /// The stream whose `.emit as T(...)` leaves out the field `name`, which
    /// the event's type declares.
    pub(super) fn left_out(&self, name: &str) -> Option<&'p str> {
        self.left_out.get(name).copied()
    }

    /// The type that the sources of the join declare `field` with, or `source`
    /// alone, when that of each which declares it `is` one looked for.
    pub(super) fn joined_as(
        &self,
        source: Option<&str>,
        field: &str,
        is: impl Fn(&Type) -> bool + Copy,
    ) -> Option<&Type> {
        if !self.is_of_one_join() || (source.is_none() && self.leaves_out(field) == Some(true)) {
            return None;
        }
        let read: Vec<&Side<'p>> = match source {
            Some(source) => self.joins.iter().flat_map(|s| named(s, source)).collect(),
            None => self.sides().collect(),
        };
        let fields = read.into_iter().map(|side| &side.event.fields);
        let declared = fields.filter(|fields| fields.declares(field));
        let mut types = declared.map(|fields| fields.declared_as(field, is));
        let first = types.next()??;
        types.all(|ty| ty.is_some()).then_some(first)
    }

    /// Whether `name` is the time of the event, or the one that the match took.
    fn is_a_time(&self, name: &str) -> bool {
        // The key of the pattern may have the name of a number of the match.
        let of_the_match = || !self.matched.is_empty() && self.kinds(name) == Kinds::NUMBER;
        name == TIME_KEY || (name == "match_duration_ms" && of_the_match())
    }

    /// What the events that have the field `name`, read alone or as `source.name`, are
    /// declared to hold in it: the event read here, one that `source` names, of a join or
    /// of a `merge()`, and one of a step of a match, whose field `x` it has as `a_x`.
    /// `time` is what a type is. `None` where no event is known to have it. The time of an
    /// event and the one that a match took are given by the engine.
    pub(super) fn held(
        &self,
        source: Option<&str>,
        name: &str,
        time: impl Fn(&Type) -> Option<Time>,
    ) -> Option<Held> {
        let under = source.and_then(|source| self.under(source));
        let found = under.iter().flat_map(|under| &under.events);
        let events = match source {
            None => Some(self),
            Some(source) => self.branch(source),
        };
        let events = events.into_iter().chain(found.map(|found| found.event));
        let mut todo: Vec<_> = events.map(|event| (event, name)).collect();
        let mut seen = BTreeSet::new();
        let mut held = None;
        while let Some((event, name)) = todo.pop() {
            if !seen.insert((std::ptr::from_ref(event), name.len())) {
                continue;
            }
            let types = event.fields.declared(name).flatten();
            let mut types = types.map(|ty| time(ty).map_or(Held::Another, Held::Time));
            let first = event.is_a_time(name).then_some(Held::Milliseconds);
            if let Some(one) = first.or_else(|| types.next()) {
                if *held.get_or_insert(one) != one || types.any(|other| other != one) {
                    return Some(Held::Another);
                }
                continue;
            }
            let others = todo.len();
            if event.made_of().next().is_some() {
                todo.extend(event.made_of().map(|event| (event, name)));
            } else if !event.is_given(name) {
                todo.extend(event.of_its_steps(name));
            }
            if todo.len() == others && !event.lacks(name) {
                return Some(Held::Another);
            }
        }
        held
    }

    /// Whether the event holds the names it was given and no other. One of a
    /// type that a function emits may come from outside with more.
    pub(super) fn closed(&self) -> bool {
        match &self.names {
            Names::Given(all) => !all.of_a_function,
            Names::Open => false,
        }
    }

    /// Whether an operator gave it all its names, or its type is declared.
    fn says(&self) -> bool {
        self.closed() || matches!(self.fields, Fields::Of(..))
    }

    /// Whether something says what the event holds: its names or its type,
    /// or, of the match of a join and of what a `merge()` gives, those of each
    /// event it is made of.
    pub(super) fn listed(&self) -> bool {
        let of_each = |event: &Self| {
            let of_others = event.is_of_a_join() || !event.one_of.is_empty();
            !event.more && (event.says() || of_others)
        };
        of_each(self) && self.events_behind().all(of_each)
    }

    /// Whether `name` is what a match holds of one of its steps, `a_x`, for
    /// the match that the event is, or one that it joins.
    pub(super) fn is_of_a_step(&self, name: &str) -> bool {
        let matches = std::iter::once(self).chain(self.events_behind());
        let mut read = matches.flat_map(|event| event.of_its_steps(name));
        read.any(|(event, field)| event.gives(field))
    }

    /// The stream that gives the match of a join to what reads it: none
    /// where the operators of the join read it.
    pub(super) fn stream(&self) -> Option<&'p str> {
        self.itself.first().copied().filter(|_| self.is_of_a_join())
    }

    /// Whether `name` is the event's own: that of its type or of the stream
    /// it is a result of, or the alias of the source.
    pub(super) fn is_named(&self, name: &str) -> bool {
        self.alias == Some(name) || self.is_of_type(name)
    }

    /// The names that stand for the event before a dot.
    pub(super) fn names_of_itself(&self) -> impl Iterator<Item = &'p str> + '_ {
        let names = self.itself.iter().copied();
        names.chain(self.alias).chain(self.own)
    }

    /// Whether `name` is that of the event's type, or of the stream it is a
    /// result of.
    pub(super) fn is_of_type(&self, name: &str) -> bool {
        self.itself.contains(&name) || self.is_made_by(name)
    }

    /// Whether it is a match that the stream `name` makes, where the operators
    /// of that stream read it: `name.x` is its field `x`, and neither `name`
    /// nor `` `name.x` `` is anything.
    pub(super) fn is_made_by(&self, name: &str) -> bool {
        self.own == Some(name)
    }

    /// Whether it is a match that the stream which reads it makes, and `alias`
    /// that of its last step. A `.where()` there may be the condition of that
    /// step, which reads `` `b.x` ``, one name, as the field `x` of its event.
    pub(super) fn ends_with(&self, alias: &str) -> bool {
        let made_here = self.own.is_some();
        made_here
            && self
                .matched
                .last()
                .is_some_and(|step| step.alias == Some(alias))
    }

    /// The events of the window, for the matcher of a `.pattern()`, which
    /// reads nothing else.
    pub(super) fn matcher(&self) -> Option<&Self> {
        let Names::Given(all) = &self.names else {
            return None;
        };
        all.iter().find_map(|given| match &given.by {
            By::Pattern(events) => Some(&**events),
            _ => None,
        })
    }

    /// The type of the event, when it is one the program declares.
    pub(super) fn declared_type(&self) -> Option<&'p str> {
        match &self.fields {
            Fields::Of(declared, _) => {
                let mut names = self.itself.iter().copied();
                names.find(|name| declared.contains(name))
            }
            Fields::Unknown => None,
        }
    }

    /// A name the event is read by, for a hint: one it was given, or the
    /// first of those its type declares.
    pub(super) fn a_field(&self) -> String {
        let mut steps = self.matched.iter().rev();
        if let Some(field) = steps.find_map(|step| {
            let field = step.event.a_field();
            Some(format!("{}_{field}", step.alias?))
        }) {
            return field;
        }
        let given = match &self.names {
            Names::Given(all) => {
                let mut names = all.iter().flat_map(|given| &given.names).copied();
                names.find(|name| !name.starts_with('_'))
            }
            Names::Open => None,
        };
        let declared = || match &self.fields {
            Fields::Of(declared, _) => {
                let mut branches = self.branches.iter();
                let of_a_branch = || branches.find_map(|event| event.declared_type());
                let names = declared.names(self.declared_type().or_else(of_a_branch)?);
                names.first().map(|name| (*name).to_string())
            }
            Fields::Unknown => None,
        };
        // The key of a join, which each of its matches has.
        let key = || self.sides().find_map(|side| side.key.clone());
        let name = given.map(str::to_string).or_else(declared).or_else(key);
        name.unwrap_or_else(|| "x".to_string())
    }

    /// What the branch `name` reads, when the `merge()` declares it.
    pub(super) fn declared_in_the_merge(&self, name: &str) -> Option<&'p str> {
        let mut branches = self.declared_there.iter();
        branches.find_map(|(branch, source)| (*branch == name).then_some(*source))
    }

    /// The event as the branch `name` of the `merge()` it comes from gives
    /// it.
    pub(super) fn branch(&self, name: &str) -> Option<&Self> {
        let mut branches = self.branches.iter();
        branches.find(|event| event.is_named(name)).map(|e| &**e)
    }

    /// The step of the match that took its events under `alias`: the last,
    /// where several did, which answers for them all.
    pub(super) fn step(&self, alias: &str) -> Option<&Taken<'p>> {
        self.matched.iter().rfind(|step| step.alias == Some(alias))
    }

    /// The step that takes the first of the events of `alias`: that of the first
    /// step of that alias, or of any of the alternatives of an `or`.
    pub(super) fn first_step(&self, alias: &str) -> Option<&Taken<'p>> {
        let mut steps = self.matched.iter();
        steps.rfind(|step| step.alias == Some(alias) && !step.again)
    }

    /// The step `alias` of the match that it is, or of each of those that a
    /// `merge()` gives where it is one of them.
    pub(super) fn steps<'s>(&'s self, alias: &str) -> Vec<&'s Taken<'p>> {
        let steps = self
            .each()
            .into_iter()
            .flat_map(|event| event.matched.iter());
        let named = steps.filter(|step| step.alias == Some(alias) && step.answers);
        named.collect()
    }

    /// Whether a match, or one that it joins or may be, may hold several events
    /// under `alias`: a closure takes them, or several steps.
    pub(super) fn takes_several(&self, alias: &str) -> bool {
        let events = std::iter::once(self).chain(self.events_behind());
        let mut steps = events.flat_map(|event| event.matched.iter());
        steps.any(|step| step.alias == Some(alias) && (step.closure || step.again))
    }

    /// Whether `name` stands for the event itself, before a `.` (`field`) or
    /// alone, and is no field it is given or declared with: before a `.`, the
    /// alias of the source is the event whatever it holds. An event nothing
    /// declares may hold a field of the name of its type.
    pub(super) fn is_itself(&self, name: &str, field: bool) -> bool {
        let of_the_source = self.alias == Some(name);
        if field && of_the_source {
            return true;
        }
        let alone = || of_the_source || (self.listed() && !self.is_made_by(name));
        self.is_named(name) && !self.holds(name) && (field || alone())
    }

    /// The field of the event `e` reads: `x`, or `a.x` where `a` is the
    /// event's own name.
    pub(super) fn field<'e>(&self, e: &'e Expr) -> Option<&'e str> {
        match e {
            Expr::Ident(name) => Some(name),
            Expr::Member { expr, member } => match expr.as_ref() {
                Expr::Ident(name) if self.is_itself(name, true) => Some(member),
                _ => None,
            },
            _ => None,
        }
    }
}

/// The condition of a step, or of a `.not()` clause.
#[derive(Debug, Clone)]
pub(super) struct StepReads<'p> {
    /// The event it is judged on.
    pub(super) event: Rc<Shape<'p>>,
    /// The steps of the pattern, `.not()` clauses included, in the order
    /// written.
    pub(super) steps: Rc<[Taken<'p>]>,
    /// The step it is the condition of.
    pub(super) at: usize,
    /// It is a `.where()` written after the step, before the next `->`:
    /// one that reads its own alias or a later one is refused (E022).
    pub(super) moved: bool,
    /// The steps come in the order written, and a condition that reads a
    /// field of an alias not bound yet is refused (E039). Not so between
    /// the operands of an `and` or an `or`.
    pub(super) in_order: bool,
    /// The key written with the pattern, a field of the event of each step.
    pub(super) key: Option<&'p str>,
}

impl<'p> StepReads<'p> {
    /// The condition, for a message.
    pub(super) fn place(&self) -> String {
        let judged = &self.steps[self.at];
        if judged.until {
            format!("the `where` of `until {}`", judged.event_type)
        } else if judged.negated {
            format!("the `where` of `.not({})`", judged.event_type)
        } else if self.moved {
            format!("the `.where()` after step '{}'", judged.event_type)
        } else {
            format!("the `where` of step '{}'", judged.event_type)
        }
    }

    /// The step that binds `alias`, and its place: of those that have taken
    /// an event by then, the last, which answers for them all; else the first.
    /// A `.not()` clause binds none for the others.
    pub(super) fn alias(&self, alias: &str) -> Option<(usize, &Taken<'p>)> {
        let steps = || {
            self.steps
                .iter()
                .enumerate()
                .filter(|(i, step)| step.alias == Some(alias) && (!step.negated || *i == self.at))
        };
        let bound = steps().rfind(|(i, step)| self.is_bound(*i, step));
        bound.or_else(|| steps().next())
    }

    /// Whether `step`, at the place `i`, has taken an event when the condition
    /// is judged.
    pub(super) fn is_bound(&self, i: usize, step: &Taken<'p>) -> bool {
        let judged = &self.steps[self.at];
        (i < self.at && !(judged.negated && step.ends_run)) || (i == self.at && step.closure)
    }

    /// The aliases that may read an event in the condition: between the
    /// operands of an `and` or an `or`, any.
    pub(super) fn aliases(&self) -> impl Iterator<Item = &'p str> + '_ {
        let steps = self.steps.iter().enumerate();
        let bound = steps.filter(|(i, step)| !self.in_order || self.is_bound(*i, step));
        bound.filter_map(|(_, step)| step.alias)
    }

    /// Which events `name` is, before a dot, in the condition
    /// ([`names::events_named`]). In a pattern that is an `and` or an `or`, whose
    /// steps are in no order, it is the event judged and no other.
    pub(super) fn named(&self, name: &str) -> names::Named {
        let source = self.steps[self.at].source;
        let declares = |field: &str| self.event.fields.declares(field);
        let named = names::events_named(&self.steps, self.at, source, declares, name);
        if self.in_order {
            return named;
        }
        names::Named {
            judged: named.judged,
            ..names::Named::default()
        }
    }

    /// Whether `name` is the event that the condition judges, by the name of its
    /// type or of its stream: before a dot (`field`), or alone. Alone, what the step
    /// is written with is that event, whatever other steps are written with.
    pub(super) fn judges(&self, name: &str, field: bool) -> bool {
        let named = self.named(name);
        let is_written = || self.steps[self.at].event_type == name;
        named.judged && (field || is_written() || !named.is_of_several())
    }

    /// Whether `name`, before a dot, is the event judged where the engine finds none
    /// or another under it: a stream which only filters gives the event under the
    /// type at its source, and between the operands of an `and` or an `or` the alias
    /// of a step is the event that it has taken.
    pub(super) fn judges_through(&self, name: &str) -> bool {
        let judged = &self.steps[self.at];
        let by_another = judged.source != name;
        let by_its_alias = !self.in_order && judged.alias == Some(name);
        (by_another || by_its_alias) && self.judges(name, true)
    }

    /// Whether another check refuses the read of `alias` in the condition:
    /// of one of its fields (`field`), or of the alias alone.
    pub(super) fn refused_elsewhere(&self, alias: &str, field: bool) -> bool {
        let taken = self.alias(alias).filter(|_| !self.judges(alias, field));
        let Some((i, step)) = taken else {
            return false;
        };
        if self.moved {
            return i >= self.at;
        }
        self.in_order && field && !self.is_bound(i, step)
    }
}

/// How the calls of an expression are read where it is written.
#[derive(Debug, Clone)]
pub(super) enum Reads<'p> {
    /// The condition of a step.
    Step(StepReads<'p>),
    /// On each event an operator gets.
    Event(Rc<Shape<'p>>),
    /// An item of an `.aggregate()`: its calls, through its arithmetic, are
    /// aggregate functions, and their arguments are read on each event.
    Item(Rc<Shape<'p>>),
    /// Once, when the program loads: a call there is refused by the check
    /// of the operator (E061, E081, E090, E092, E016, E102).
    AtLoad,
}

impl Reads<'_> {
    /// An expression of a function's body, or of a statement of the
    /// program: it may be called for any event.
    pub(super) fn anywhere() -> Self {
        Self::Event(Shape::unknown())
    }
}

/// How each expression of a stream is read.
pub(super) struct StreamReads<'p> {
    /// Each expression of the source.
    pub(super) source: Vec<(&'p Expr, Reads<'p>)>,
    /// The expressions of each operator, but for those of `ends`.
    ops: Vec<Reads<'p>>,
    /// The condition of each event that ends the closure of a `->`.
    ends: Vec<(&'p Expr, Reads<'p>)>,
    /// The event that each operator gets: the match, for those of a sequence.
    pub(super) gets: Vec<Rc<Shape<'p>>>,
    /// The keys its events are found by.
    pub(super) keys: Vec<Key<'p>>,
    /// What the stream's results hold.
    result: Rc<Shape<'p>>,
}

impl<'p> StreamReads<'p> {
    /// How the expressions of the operator at `at` are read.
    pub(super) fn of(&self, at: usize) -> &Reads<'p> {
        &self.ops[at]
    }

    /// How `e` is read, an expression of the operator at `at`.
    pub(super) fn of_the(&self, e: &Expr, at: usize) -> &Reads<'p> {
        let of_an_end = self.ends.iter().find(|(of, _)| std::ptr::eq(*of, e));
        of_an_end.map_or(&self.ops[at], |(_, reads)| reads)
    }
}

/// What the events of a program hold.
pub(super) struct Shapes<'p> {
    declared: Rc<Declared>,
    /// The streams that only filter, which a step reads its source through.
    pub(super) filters: Filters<'p>,
    /// The source and the operators of each stream, by its name.
    streams: HashMap<&'p str, (&'p StreamSource, &'p [StreamOp])>,
    /// What each stream reads, as a join takes it.
    pub(super) reads: join::Reads,
    /// The named patterns, each with the key it partitions by.
    patterns: HashMap<&'p str, (&'p SasePatternExpr, Option<&'p str>)>,
    /// What the results of each stream hold, by its name.
    results: HashMap<&'p str, Rc<Shape<'p>>>,
    /// The names the program's functions give the events of each type they
    /// emit.
    emitted: HashMap<&'p str, Names<'p>>,
    /// Those names, whatever the type.
    given: Rc<BTreeSet<&'p str>>,
    /// [`Shape::left_out`] of each type.
    left_out: HashMap<&'p str, Rc<BTreeMap<String, &'p str>>>,
    /// What [`Self::event`] has given by each name: the same one again.
    read: RefCell<HashMap<&'p str, Rc<Shape<'p>>>>,
    /// The events that the operators got which give names: each is known to
    /// what they gave ([`Given::got`]) and kept here, for a chain of streams
    /// is as long as the program.
    got: RefCell<Vec<Rc<Shape<'p>>>>,
}

impl<'p> Shapes<'p> {
    pub(super) fn of(program: &'p Program, v: &Validator) -> Self {
        let mut shapes = Self {
            declared: Rc::clone(&v.declared),
            filters: Filters::of(program, &v.declared.floats),
            streams: HashMap::new(),
            reads: join::Reads::of(program),
            patterns: HashMap::new(),
            results: HashMap::new(),
            emitted: HashMap::new(),
            given: Rc::default(),
            left_out: HashMap::new(),
            read: RefCell::default(),
            got: RefCell::default(),
        };
        let mut by_functions = HashMap::new();
        for stmt in &program.statements {
            match &stmt.node {
                Stmt::PatternDecl {
                    name,
                    expr,
                    partition_by,
                    ..
                } => {
                    let key = partition_by.as_ref().and_then(key_field);
                    shapes.patterns.insert(name, (expr, key));
                }
                Stmt::StreamDecl {
                    name, source, ops, ..
                } => {
                    let stream = (source, ops.as_slice());
                    shapes.streams.insert(name, stream);
                    shapes.leave_out(name, ops);
                    // Until its operators are followed; a circle of
                    // streams, which is refused (E042), stays there.
                    shapes.results.insert(name, Shape::unknown());
                }
                Stmt::FnDecl { body, .. } => emitted(body, &mut by_functions),
                _ => {}
            }
        }
        shapes.given = Rc::new(by_functions.values().flatten().copied().collect());
        shapes.emitted = by_functions
            .into_iter()
            .map(|(name, names)| (name, Names::given(of_any_kind(names), By::Functions(name))))
            .collect();
        for name in in_reading_order(program) {
            let (source, ops) = shapes.streams[name];
            let result = shapes.stream(v, name, source, ops).result;
            let result = Shape {
                itself: vec![name],
                own: None,
                alias: None,
                branches: Rc::from([]),
                declared_there: Rc::from([]),
                left_out: Rc::default(),
                names: result.names.of_stream(name),
                ..(*result).clone()
            };
            shapes.results.insert(name, Rc::new(result));
            shapes.read.get_mut().remove(name);
        }
        shapes
    }

    /// What the `.emit as T(...)` of the stream `name` leaves out of the
    /// fields that `event T` declares.
    fn leave_out(&mut self, name: &'p str, ops: &'p [StreamOp]) {
        for op in ops {
            let StreamOp::Emit {
                output_type: Some(event_type),
                fields,
                ..
            } = op
            else {
                continue;
            };
            let left_out = self.left_out.entry(event_type).or_default();
            // With no field, the event before it.
            if fields.is_empty() {
                continue;
            }
            // Its time and its type are the event's own.
            let own = ["timestamp", "event_type"];
            let given = fields.iter().map(|field| &*field.name).chain(own);
            let given: BTreeSet<&str> = given.collect();
            let left_out = Rc::make_mut(left_out);
            for field in self.declared.required(event_type) {
                if !given.contains(field) {
                    left_out.entry(field.to_string()).or_insert(name);
                }
            }
        }
    }

    /// An event read by the name of its type or of the stream that gives
    /// it.
    pub(super) fn event(&self, name: &'p str) -> Rc<Shape<'p>> {
        let read = self.read.borrow().get(name).cloned();
        read.unwrap_or_else(|| {
            let event = self.event_of(name);
            self.read.borrow_mut().insert(name, Rc::clone(&event));
            event
        })
    }

    fn event_of(&self, name: &'p str) -> Rc<Shape<'p>> {
        let made_here = self.left_out.contains_key(name) || self.emitted.contains_key(name);
        let emitted: Rc<[_]> = made_here.then_some(Emitted::As(name)).into_iter().collect();
        let of_the_type = |types| {
            Rc::new(Shape {
                itself: vec![name],
                fields: Fields::Of(Rc::clone(&self.declared), types),
                left_out: self.left_out.get(name).cloned().unwrap_or_default(),
                emitted: Rc::clone(&emitted),
                made_here,
                ..(*Shape::made()).clone()
            })
        };
        match (self.results.get(name), self.declared.one(name)) {
            (Some(result), None) => Rc::clone(result),
            // A result of the stream, or an event of the outside.
            (Some(result), Some(types)) => Rc::new(Shape {
                branches: Rc::from([]),
                known: false,
                ..self.any(vec![Rc::clone(result), of_the_type(types)])
            }),
            (None, Some(types)) => of_the_type(types),
            (None, None) => Rc::new(Shape {
                itself: vec![name],
                emitted: Rc::clone(&emitted),
                names: self.emitted.get(name).cloned().unwrap_or(Names::Open),
                ..(*Shape::made()).clone()
            }),
        }
    }

    /// Whether the results of `stream` may have the field `name`, for what is
    /// known of them.
    pub(super) fn may_give(&self, stream: &str, name: &str) -> bool {
        let result = self.results.get(stream);
        result.is_some_and(|result| !result.lacks(name))
    }

    /// An event read as `name as alias`.
    fn aliased(&self, name: &'p str, alias: Option<&'p str>) -> Rc<Shape<'p>> {
        let mut event = self.event(name);
        if let Some(alias) = alias {
            Rc::make_mut(&mut event).alias = Some(alias);
        }
        event
    }

    /// The match of a join of `clauses`, keyed by the `.on()` of `ops`. A
    /// field has the name of its source before it, and is read alone of the
    /// first source that carries it.
    fn match_of(
        &self,
        name: &'p str,
        clauses: &'p [JoinClause],
        ops: &'p [StreamOp],
    ) -> Rc<Shape<'p>> {
        let read_of = |name: &str| self.reads.get(name);
        // None where the `.on()` is refused (E016).
        let keys = join::keys(clauses, ops, &read_of).unwrap_or_default();
        let sides: Vec<Side<'p>> = clauses
            .iter()
            .enumerate()
            .map(|(i, clause)| Side {
                source: &clause.source,
                reads: read_of(&clause.source).map(|read| read.reads),
                key: keys.get(i).map(|(_, field)| field.clone()),
                event: self.event(&clause.source),
            })
            .collect();
        let events: Vec<_> = sides.iter().map(|side| Rc::clone(&side.event)).collect();
        Rc::new(Shape {
            own: Some(name),
            joins: Rc::from([Rc::from(sides)]),
            // The checks of calls do not follow the steps of a match it joins.
            known: events.iter().all(|e| e.known && e.matched.is_empty()),
            names: Names::of_any(&events),
            ..(*Shape::made()).clone()
        })
    }

    /// An event of any of `names`.
    fn any_of(&self, names: impl Iterator<Item = &'p str>) -> Rc<Shape<'p>> {
        Rc::new(self.any(names.map(|name| self.event(name)).collect()))
    }

    /// One of `events`.
    fn any(&self, events: Vec<Rc<Shape<'p>>>) -> Shape<'p> {
        // The checks of calls do not follow the steps of a match among them.
        let known = events.iter().all(|e| e.known && e.matched.is_empty());
        let fields = if known {
            Fields::of_any(events.iter().map(|e| e.fields.clone()))
        } else {
            Fields::Unknown
        };
        let names = Names::of_any(&events);
        let made_here = events.iter().any(|event| event.made_here);
        let mut seen = BTreeSet::new();
        let joins = events.iter().flat_map(|event| event.joins.iter());
        let joins = joins.filter(|sides| seen.insert(Rc::as_ptr(sides).cast::<Side<'p>>()));
        let joins: Rc<[Sides<'p>]> = joins.cloned().collect();
        let mut seen = HashSet::new();
        let emitted = events.iter().flat_map(|event| event.emitted.iter());
        let emitted = emitted.filter(|emitted| seen.insert(emitted.by())).copied();
        let or_no_match = events.iter().any(|event| !event.is_joined());
        let a_match = |event: &Rc<Shape<'p>>| {
            event.is_of_a_join() || !event.matched.is_empty() || !event.one_of.is_empty()
        };
        let merged = Shape {
            joins,
            emitted: emitted.collect(),
            more: events.iter().any(|event| event.more),
            or_no_match,
            made_here,
            known,
            fields,
            names,
            ..(*Shape::made()).clone()
        };
        let one_of: Rc<[_]> = if events.iter().any(a_match) || !merged.says() {
            // Of a merge that it reads, the events that one gives.
            let each = events.iter().flat_map(|event| match &*event.one_of {
                [] => std::slice::from_ref(event),
                several => several,
            });
            let mut seen = HashSet::new();
            let once = each.filter(|event| seen.insert(Rc::as_ptr(event)));
            matches_as_one(once.cloned()).into()
        } else {
            Rc::from([])
        };
        Shape {
            branches: events.into(),
            one_of,
            ..merged
        }
    }

    fn step(&self, event_type: &'p str, alias: Option<&'p str>) -> Taken<'p> {
        Taken {
            event_type,
            source: self.filters.source(event_type),
            alias,
            closure: false,
            negated: false,
            until: false,
            ends_run: false,
            beside: Rc::from([]),
            again: false,
            answers: true,
            of: None,
            event: self.event(event_type),
        }
    }

    /// The event that ends the closure of a step, right after it.
    fn end(&self, end: &'p UntilClause, beside: names::Beside) -> Taken<'p> {
        Taken {
            negated: true,
            until: true,
            beside,
            ..self.step(&end.event_type, None)
        }
    }

    /// `steps`, each alias read as the engine reads it: `s.x` is a field of the
    /// last event taken under `s`, of whichever step. So the event of a step is
    /// that of any up to it that has its alias.
    fn read_by_alias(&self, mut steps: Vec<Taken<'p>>) -> Rc<[Taken<'p>]> {
        let mut read: HashMap<&'p str, (Vec<&'p str>, Rc<Shape<'p>>)> = HashMap::new();
        for step in steps.iter_mut().filter(|step| !step.negated) {
            let Some(alias) = step.alias else {
                continue;
            };
            match read.entry(alias) {
                Entry::Vacant(first) => {
                    first.insert((vec![step.event_type], Rc::clone(&step.event)));
                }
                Entry::Occupied(mut before) => {
                    let (types, event) = before.get_mut();
                    if !types.contains(&step.event_type) {
                        types.push(step.event_type);
                        *event = self.any_of(types.iter().copied());
                    }
                    step.event = Rc::clone(event);
                }
            }
        }
        let mut after = HashSet::new();
        for step in steps.iter_mut().rev() {
            step.answers = step.alias.is_none_or(|alias| after.insert(alias));
        }
        steps.into()
    }

    /// The steps of a named pattern.
    pub(super) fn pattern_steps(&self, pattern: &'p SasePatternExpr) -> Vec<Taken<'p>> {
        let ending = names::ending_items(pattern);
        let mut again = Vec::new();
        taken_again(pattern, &mut Vec::new(), &mut again);
        let items = pattern.items().into_iter().zip(again);
        items
            .zip(names::beside_each(pattern, names::steps_of))
            .flat_map(|((item, again), beside)| {
                let end = item.until.as_deref();
                let end = end.map(|end| self.end(end, Rc::clone(&beside)));
                let step = Taken {
                    closure: matches!(item.kleene, Some(KleeneOp::Plus | KleeneOp::Star)),
                    negated: item.event_type.starts_with('!'),
                    ends_run: ending.iter().any(|e| std::ptr::eq(*e, item)),
                    beside,
                    again,
                    ..self.step(
                        item.event_type.trim_start_matches('!'),
                        item.alias.as_deref(),
                    )
                };
                std::iter::once(step).chain(end)
            })
            .collect()
    }

    /// The condition of each step of a named pattern that has one, by its
    /// `partition by`. The key that a stream gives the pattern is not read here:
    /// another may give none.
    pub(super) fn pattern(
        &self,
        pattern: &'p SasePatternExpr,
        key: Option<&'p Expr>,
    ) -> Vec<(&'p Expr, Reads<'p>)> {
        let steps = self.read_by_alias(self.pattern_steps(pattern));
        let in_order = matches!(
            pattern,
            SasePatternExpr::FollowedBy(_) | SasePatternExpr::Seq(_)
        );
        // The condition of each step, `None` for one without.
        let conditions = pattern.items().into_iter().flat_map(|item| {
            let end = item.until.as_deref().map(|end| end.filter.as_ref());
            std::iter::once(item.filter.as_ref()).chain(end)
        });
        conditions
            .enumerate()
            .filter_map(|(at, condition)| {
                let reads = Reads::Step(StepReads {
                    event: self.event(steps[at].source),
                    steps: Rc::clone(&steps),
                    at,
                    moved: false,
                    in_order,
                    key: key.and_then(key_field),
                });
                Some((condition?, reads))
            })
            .collect()
    }

    /// How each expression of the stream `source` with `ops` is read, and
    /// what its results hold.
    pub(super) fn stream(
        &self,
        v: &Validator,
        name: &'p str,
        source: &'p StreamSource,
        ops: &'p [StreamOp],
    ) -> StreamReads<'p> {
        let last_arrow = ops
            .iter()
            .rposition(|op| matches!(op, StreamOp::FollowedBy(_)));
        let steps = self.read_by_alias(self.steps(source, ops, last_arrow));
        let written = ops.iter().enumerate().find_map(|(at, op)| match op {
            StreamOp::PartitionBy(e) => Some((key_field(e)?, key_of(e), Some(at))),
            _ => None,
        });
        let judged = |at: usize, moved: bool| {
            Reads::Step(StepReads {
                event: self.event(steps[at].source),
                steps: Rc::clone(&steps),
                at,
                moved,
                in_order: true,
                key: written.map(|(field, ..)| field),
            })
        };
        // The key of a pattern is the stream's.
        let mut key = match source {
            StreamSource::Ident(name) if last_arrow.is_none() => {
                self.patterns.get(name.as_str()).and_then(|(_, key)| *key)
            }
            _ => None,
        };
        let mut keys = Vec::new();
        let mut shape = if steps.is_empty() {
            let shape = self.source(name, source, ops);
            if matches!(source, StreamSource::Join(_)) {
                let at = ops.iter().position(|op| matches!(op, StreamOp::On(_)));
                keys.extend(shape.sides().filter_map(|side| {
                    let field = side.key.as_ref().filter(|key| !side.event.gives(key))?;
                    Some(Key {
                        field: field.clone(),
                        of: None,
                        on: Some(side.source),
                        reader: "the `.on()`".to_string(),
                        event: Rc::clone(&side.event),
                        at,
                    })
                }));
            }
            shape
        } else {
            // The numbers of the match, but where a step `match` may have a
            // field `count`.
            let a_step = steps.iter().any(|step| step.alias == Some("match"));
            let mut names = of_any_kind(OF_A_MATCH);
            for (name, kinds) in &mut names {
                if MATCH_NUMBERS.contains(name) && !a_step {
                    *kinds = Kinds::NUMBER;
                }
            }
            if let Some((field, of, at)) = written.or_else(|| Some((key?, None, None))) {
                // Each step is found by the key of its event, and the match
                // holds the one they share, under its name before any other.
                names.push((field, Kinds::ANY));
                let key = |step: &Taken<'p>, of| Key {
                    field: field.to_string(),
                    of,
                    on: None,
                    reader: format!("the step '{}'", step.event_type),
                    event: self.event(step.event_type),
                    at,
                };
                // `Payment.region`, where a step takes the match of a join
                // and none is `Payment` (E039).
                let of = of.filter(|of| {
                    let mut steps = steps.iter();
                    steps.all(|step| step.alias != Some(of) && step.event_type != *of)
                });
                let of_a_source = of.and_then(|of| {
                    let mut steps = steps.iter();
                    let step = steps.find(|step| step.event.is_joined())?;
                    Some(key(step, Some(of)))
                });
                match of_a_source {
                    Some(of_a_source) => keys.push(of_a_source),
                    None => keys.extend(steps.iter().map(|step| key(step, None))),
                }
            }
            let nots = steps.iter().filter(|step| step.negated);
            Rc::new(Shape {
                own: Some(name),
                matched: steps.iter().filter(|s| !s.negated).cloned().collect(),
                nots: nots.filter_map(|step| step.alias).collect(),
                ..Shape::given(names, By::Match)
            })
        };
        let source_reads = match source {
            StreamSource::IdentWithFilterAndAlias { filter, .. } if steps.is_empty() => {
                vec![(filter, Reads::Event(Rc::clone(&shape)))]
            }
            StreamSource::IdentWithFilterAndAlias { filter, .. } => {
                vec![(filter, judged(0, false))]
            }
            StreamSource::Sequence(decl) => {
                let mut reads: Vec<(&'p Expr, Reads<'p>)> = Vec::new();
                reads.extend(decl.timeout.iter().map(|t| (&**t, Reads::AtLoad)));
                for (at, step) in decl.steps.iter().enumerate() {
                    reads.extend(step.filter.iter().map(|f| (f, judged(at, false))));
                    reads.extend(step.timeout.iter().map(|t| (&**t, Reads::AtLoad)));
                }
                reads
            }
            // The name of a branch is no alias: its filter reads the event
            // by its type.
            StreamSource::Merge(branches) => branches
                .iter()
                .filter_map(|branch| {
                    let event = self.event(&branch.source);
                    Some((branch.filter.as_ref()?, Reads::Event(event)))
                })
                .collect(),
            StreamSource::Timer(_) | StreamSource::Join(_) => source
                .expressions()
                .into_iter()
                .map(|e| (e, Reads::AtLoad))
                .collect(),
            // The condition of the event that ends it, the second step.
            StreamSource::AllWithAlias { until, .. } => {
                let condition = until.as_ref().and_then(|end| end.filter.as_ref());
                Vec::from_iter(condition.map(|e| (e, judged(1, false))))
            }
            StreamSource::Ident(_)
            | StreamSource::IdentWithAlias { .. }
            | StreamSource::FromConnector { .. } => Vec::new(),
        };
        // The number of steps and `.not()` clauses written so far, those of
        // the source or of the named pattern first, and the step a
        // `.where()` before the last `->` belongs to.
        let in_ops = ops.iter().map(|op| match op {
            StreamOp::FollowedBy(clause) => 1 + usize::from(clause.until.is_some()),
            StreamOp::Not(_) => 1,
            _ => 0,
        });
        let mut written = steps.len().saturating_sub(in_ops.sum());
        let mut step = steps[..written].iter().rposition(|step| !step.until);
        let mut reads = Vec::with_capacity(ops.len());
        let mut ends = Vec::new();
        let mut gets = Vec::with_capacity(ops.len());
        // The operator to point at for the key: its `.partition_by()`, or a
        // `.select()` after it.
        let mut key_at = None;
        // The key names a source, which is said once: what reads it is not
        // looked at.
        let mut of_a_source = false;
        for (i, op) in ops.iter().enumerate() {
            gets.push(Rc::clone(&shape));
            let on_event = || Reads::Event(Rc::clone(&shape));
            reads.push(match op {
                StreamOp::FollowedBy(clause) => {
                    let at = written;
                    step = Some(at);
                    written += 1;
                    if let Some(end) = &clause.until {
                        let condition = end.filter.as_ref();
                        ends.extend(condition.map(|e| (e, judged(written, false))));
                        written += 1;
                    }
                    judged(at, false)
                }
                StreamOp::Not(_) if !steps.is_empty() => {
                    written += 1;
                    judged(written - 1, false)
                }
                StreamOp::Where(_) if last_arrow.is_some_and(|last| i < last) => match step {
                    Some(at) => judged(at, true),
                    None => Reads::anywhere(),
                },
                StreamOp::Where(_)
                | StreamOp::Having(_)
                | StreamOp::Select(_)
                | StreamOp::Emit { .. }
                | StreamOp::Print(_)
                | StreamOp::Log(_)
                | StreamOp::Tap(_)
                | StreamOp::Alert(_)
                | StreamOp::Process(_)
                // The key; what else it takes is a literal.
                | StreamOp::Enrich(_)
                // The names of its topic.
                | StreamOp::To { .. } => on_event(),
                // The matcher reads the events of the window through its
                // parameter, and nothing of the event the window gives. One
                // that is no lambda is refused as such (E014).
                StreamOp::Pattern(def) => Reads::Event(match def.matcher {
                    Expr::Lambda { .. } => {
                        let events = Rc::clone(&shape);
                        Rc::new(Shape::given(Vec::new(), By::Pattern(events)))
                    }
                    _ => Shape::unknown(),
                }),
                StreamOp::Aggregate(_) => Reads::Item(Rc::clone(&shape)),
                StreamOp::Not(_)
                | StreamOp::Window(_)
                | StreamOp::PartitionBy(_)
                | StreamOp::OrderBy(_)
                | StreamOp::Limit(_)
                | StreamOp::Distinct(_)
                | StreamOp::Map(_)
                | StreamOp::Filter(_)
                | StreamOp::ToExpr(_)
                | StreamOp::Concurrent(_)
                | StreamOp::OnError(_)
                | StreamOp::Collect
                | StreamOp::On(_)
                | StreamOp::Within(_)
                | StreamOp::Fork(_)
                | StreamOp::Any(_)
                | StreamOp::All
                | StreamOp::First
                | StreamOp::Context(_)
                | StreamOp::Watermark(_)
                | StreamOp::AllowedLateness(_)
                | StreamOp::TrendAggregate(_)
                | StreamOp::Score(_)
                | StreamOp::Forecast
                | StreamOp::SelectionMode(_)
                | StreamOp::EmissionMode(_)
                | StreamOp::Latest => Reads::AtLoad,
            });
            // A window and an aggregate by a key find each event by it.
            let reader = match op {
                StreamOp::PartitionBy(e) => {
                    key = key_field(e);
                    key_at = Some(i);
                    let of = key_of(e).filter(|of| shape.is_joined() && !shape.is_named(of));
                    of_a_source = of.is_some();
                    let of = of.filter(|_| of_a_source);
                    // The name of a constant that is computed, too.
                    let named = |field: &&str| of.is_some() || v.computed.contains_key(*field);
                    if let Some(field) = key.filter(named) {
                        keys.push(Key {
                            field: field.to_string(),
                            of,
                            on: None,
                            reader: String::new(),
                            event: Rc::clone(&shape),
                            at: Some(i),
                        });
                    }
                    None
                }
                StreamOp::Select(_) => {
                    key_at = Some(i);
                    None
                }
                StreamOp::Window(_) => Some("the `.window()`"),
                StreamOp::Aggregate(_) => Some("the `.aggregate()`"),
                _ => None,
            };
            let read = key.filter(|_| !of_a_source);
            if let (Some(field), Some(reader), Some(at)) = (read, reader, key_at) {
                let given = shape.gives(field);
                // `` `Order.id` ``, a name that the match of a join gives.
                let in_one_name = field.contains('.') && shape.is_joined();
                of_a_source = shape.under(field).is_some();
                if !given || of_a_source || in_one_name {
                    keys.push(Key {
                        field: field.to_string(),
                        of: None,
                        on: None,
                        reader: reader.to_string(),
                        event: Rc::clone(&shape),
                        at: Some(at),
                    });
                }
                if !given {
                    // Said once: what comes after gets no event.
                    shape = Shape::unknown();
                }
            }
            if matches!(naming(op), Naming::Gives) {
                self.got.borrow_mut().push(Rc::clone(&shape));
            }
            shape = after(v, name, op, shape, key);
            if let StreamOp::Process(e) = op {
                let made = Rc::make_mut(&mut shape);
                made.given = Some(Rc::clone(&self.given));
                made.emitted = Rc::from([Emitted::By(e)]);
            }
        }
        StreamReads {
            source: source_reads,
            ops: reads,
            ends,
            gets,
            keys,
            result: shape,
        }
    }

    /// What the stream `stream` with no sequence, of these operators, reads.
    fn source(
        &self,
        stream: &'p str,
        source: &'p StreamSource,
        ops: &'p [StreamOp],
    ) -> Rc<Shape<'p>> {
        match source {
            StreamSource::Ident(name) => self.event(name),
            StreamSource::IdentWithAlias { name, alias } => self.aliased(name, Some(alias)),
            StreamSource::IdentWithFilterAndAlias { name, alias, .. }
            | StreamSource::AllWithAlias { name, alias, .. } => {
                self.aliased(name, alias.as_deref())
            }
            // The events of the outside: a stream may have their name.
            StreamSource::FromConnector { event_type, .. } => {
                if self.results.contains_key(event_type.as_str()) {
                    Shape::unknown()
                } else {
                    self.event(event_type)
                }
            }
            StreamSource::Merge(branches) => {
                let mut merged = self.any_of(branches.iter().map(|b| &*b.source));
                let named = branches.iter().filter(|b| b.name != b.source);
                Rc::make_mut(&mut merged).declared_there =
                    named.map(|b| (&*b.name, &*b.source)).collect();
                merged
            }
            StreamSource::Join(clauses) => self.match_of(stream, clauses, ops),
            StreamSource::Timer(_) => Rc::new(Shape::given(Vec::new(), By::Timer)),
            StreamSource::Sequence(_) => Shape::made(),
        }
    }

    /// The steps of a stream with a sequence, `.not()` clauses included, in
    /// the order written; empty for a stream with none.
    fn steps(
        &self,
        source: &'p StreamSource,
        ops: &'p [StreamOp],
        last_arrow: Option<usize>,
    ) -> Vec<Taken<'p>> {
        let mut steps = match source {
            StreamSource::Ident(name) => match self.patterns.get(name.as_str()) {
                Some((pattern, _)) if last_arrow.is_none() => self.pattern_steps(pattern),
                _ if last_arrow.is_some() => vec![self.step(name, None)],
                _ => Vec::new(),
            },
            StreamSource::IdentWithAlias { name, alias } if last_arrow.is_some() => {
                vec![self.step(name, Some(alias))]
            }
            StreamSource::IdentWithFilterAndAlias { name, alias, .. } if last_arrow.is_some() => {
                vec![self.step(name, alias.as_deref())]
            }
            StreamSource::AllWithAlias {
                name, alias, until, ..
            } => {
                let closure = Taken {
                    closure: true,
                    ..self.step(name, alias.as_deref())
                };
                let end = until.as_deref().map(|end| self.end(end, Rc::from([])));
                std::iter::once(closure).chain(end).collect()
            }
            StreamSource::Sequence(decl) => decl
                .steps
                .iter()
                .map(|s| self.step(&s.event_type, Some(&s.alias)))
                .collect(),
            _ => Vec::new(),
        };
        let from_pattern = last_arrow.is_none() && matches!(source, StreamSource::Ident(_));
        if steps.is_empty() && last_arrow.is_none() {
            return steps;
        }
        for op in ops {
            match op {
                StreamOp::FollowedBy(clause) => {
                    steps.push(Taken {
                        closure: clause.match_all || clause.monotonic.is_some(),
                        ..self.step(&clause.event_type, clause.alias.as_deref())
                    });
                    let end = clause.until.as_deref();
                    steps.extend(end.map(|end| self.end(end, Rc::from([]))));
                }
                StreamOp::Not(clause) => steps.push(Taken {
                    negated: true,
                    ..self.step(&clause.event_type, clause.alias.as_deref())
                }),
                _ => {}
            }
        }
        if !from_pattern {
            if let Some(last) = steps.iter_mut().rev().find(|s| !s.negated) {
                last.ends_run = !last.closure;
            }
            let mut taken = BTreeSet::new();
            for step in steps.iter_mut().filter(|step| !step.negated) {
                step.again = step.alias.is_some_and(|alias| !taken.insert(alias));
            }
        }
        steps
    }
}

/// For each item of `pattern`, in order, whether one before it in the same
/// match has its alias: a match has one of the alternatives of an `or`.
/// `before` has the aliases of the items read so far.
fn taken_again<'p>(pattern: &'p SasePatternExpr, before: &mut Vec<&'p str>, again: &mut Vec<bool>) {
    match pattern {
        SasePatternExpr::Seq(items) => {
            for item in items {
                let negated = item.event_type.starts_with('!');
                let alias = item.alias.as_deref().filter(|_| !negated);
                again.push(alias.is_some_and(|alias| before.contains(&alias)));
                before.extend(alias);
            }
        }
        SasePatternExpr::FollowedBy(parts) | SasePatternExpr::And(parts) => {
            for part in parts {
                taken_again(part, before, again);
            }
        }
        SasePatternExpr::Or(parts) => {
            let start = before.len();
            let mut taken = Vec::new();
            for part in parts {
                taken_again(part, before, again);
                taken.extend(before.drain(start..));
            }
            before.extend(taken);
        }
    }
}

/// The names that `statements`, of a function, give the events of each type
/// they emit.
fn emitted<'p>(statements: &'p [Spanned<Stmt>], names: &mut HashMap<&'p str, Vec<&'p str>>) {
    for statement in statements {
        match &statement.node {
            Stmt::Emit { event_type, fields } => names
                .entry(event_type)
                .or_default()
                .extend(fields.iter().map(|field| field.name.as_str())),
            Stmt::If {
                then_branch,
                elif_branches,
                else_branch,
                ..
            } => {
                emitted(then_branch, names);
                for (_, branch) in elif_branches {
                    emitted(branch, names);
                }
                if let Some(branch) = else_branch {
                    emitted(branch, names);
                }
            }
            Stmt::For { body, .. } | Stmt::While { body, .. } => emitted(body, names),
            _ => {}
        }
    }
}

/// The field a key reads: `k`, or `a.k` whose alias names a step to think
/// of. A longer path is no key (E092).
fn key_field(key: &Expr) -> Option<&str> {
    match key {
        Expr::Ident(field) => Some(field),
        Expr::Member { expr, member } if matches!(**expr, Expr::Ident(_)) => Some(member),
        _ => None,
    }
}

/// What a key names before the field: `a` for `a.k`.
fn key_of(key: &Expr) -> Option<&str> {
    match key {
        Expr::Member { expr, .. } => match expr.as_ref() {
            Expr::Ident(of) => Some(of),
            _ => None,
        },
        _ => None,
    }
}

/// What an operator does to the names of the event it gets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Naming {
    /// The event it gives holds the names it lists, and no other.
    Gives,
    /// It adds fields to the event, whose names are not looked at.
    Adds,
    /// The event it gives holds names the checker does not know.
    Unknown,
    /// It passes the event on, or drops it.
    Keeps,
}

/// What `op` does to the names of the event it gets.
pub(super) fn naming(op: &StreamOp) -> Naming {
    match op {
        // With no field, the event before it.
        StreamOp::Emit { fields, .. } if fields.is_empty() => Naming::Keeps,
        StreamOp::Emit { .. } | StreamOp::Select(_) | StreamOp::Aggregate(_) => Naming::Gives,
        StreamOp::Enrich(_) | StreamOp::Score(_) => Naming::Adds,
        StreamOp::Process(_)
        | StreamOp::Forecast
        | StreamOp::TrendAggregate(_)
        | StreamOp::Map(_)
        | StreamOp::Fork(_)
        | StreamOp::Collect
        | StreamOp::Any(_)
        | StreamOp::All
        | StreamOp::First => Naming::Unknown,
        StreamOp::Where(_)
        | StreamOp::Having(_)
        | StreamOp::Window(_)
        | StreamOp::PartitionBy(_)
        | StreamOp::OrderBy(_)
        | StreamOp::Limit(_)
        | StreamOp::Distinct(_)
        | StreamOp::Filter(_)
        | StreamOp::Tap(_)
        | StreamOp::Print(_)
        | StreamOp::Log(_)
        | StreamOp::To { .. }
        | StreamOp::ToExpr(_)
        | StreamOp::Pattern(_)
        | StreamOp::Concurrent(_)
        | StreamOp::OnError(_)
        | StreamOp::On(_)
        | StreamOp::FollowedBy(_)
        | StreamOp::Within(_)
        | StreamOp::Not(_)
        | StreamOp::Context(_)
        | StreamOp::Watermark(_)
        | StreamOp::AllowedLateness(_)
        | StreamOp::Alert(_)
        | StreamOp::SelectionMode(_)
        | StreamOp::EmissionMode(_)
        | StreamOp::Latest => Naming::Keeps,
    }
}

/// What an operator of the stream `name` gives of the event it gets, by the
/// `key` of its `.partition_by()`.
fn after<'p>(
    v: &Validator,
    name: &'p str,
    op: &'p StreamOp,
    shape: Rc<Shape<'p>>,
    key: Option<&'p str>,
) -> Rc<Shape<'p>> {
    // The alias of the source is read as the event it has become. An
    // operator that got a match says which event each of its fields is of.
    let of_a_match = !shape.joins.is_empty() || !shape.matched.is_empty() || !shape.known;
    let made = |event_type: Option<&'p str>, names: Vec<(&'p str, Kinds)>, by: &'static str| {
        let mut given = Given::new(names, By::Operator(by));
        given.items = items(op);
        given.objects = objects(v, &given.items, &shape);
        given.of_a_match = of_a_match;
        given.got = Rc::downgrade(&shape);
        Rc::new(Shape {
            itself: event_type.into_iter().collect(),
            alias: shape.alias,
            names: Names::Given(Origins::of(given)),
            ..(*Shape::made()).clone()
        })
    };
    match op {
        // With no field, the event before it, under the stream's name.
        StreamOp::Emit { fields, .. } if fields.is_empty() => {
            let mut shape = shape;
            Rc::make_mut(&mut shape).itself.push(name);
            shape
        }
        // The names of its list, and nothing else.
        StreamOp::Emit {
            output_type,
            fields,
            ..
        } => {
            let reads = Reads::Event(Rc::clone(&shape));
            let names = fields.iter().map(|field| {
                let kinds = kinds::of(v, &field.value, At::of(&reads));
                (field.name.as_str(), kinds)
            });
            made(
                Some(output_type.as_deref().unwrap_or(name)),
                names.collect(),
                ".emit()",
            )
        }
        StreamOp::Select(items) => {
            let reads = Reads::Event(Rc::clone(&shape));
            let names = items.iter().map(|item| match item {
                SelectItem::Field(name) => {
                    let read = Expr::Ident(name.clone());
                    (name.as_str(), kinds::of(v, &read, At::of(&reads)))
                }
                SelectItem::Alias(name, e) => (name.as_str(), kinds::of(v, e, At::of(&reads))),
            });
            let mut selected = made(None, names.collect(), ".select()");
            // The event keeps its type: the one of its branch, on a merge.
            let types = shape.branches.iter().flat_map(|event| &event.itself);
            let changed = Rc::make_mut(&mut selected);
            changed.itself = shape.itself.iter().chain(types).copied().collect();
            changed.own = shape.own;
            selected
        }
        StreamOp::Aggregate(items) => {
            let reads = Reads::Item(Rc::clone(&shape));
            let names = items.iter().map(|item| {
                let kinds = kinds::of(v, &item.expr, At::of(&reads));
                (item.alias.as_str(), kinds)
            });
            let keys = of_any_kind(key.into_iter().flat_map(|key| [key, "_partition"]));
            made(Some(name), names.chain(keys).collect(), ".aggregate()")
        }
        op => match naming(op) {
            Naming::Unknown => Shape::unknown(),
            Naming::Adds => Rc::new(Shape {
                fields: Fields::Unknown,
                names: Names::Open,
                branches: Rc::from([]),
                more: true,
                ..(*shape).clone()
            }),
            Naming::Gives | Naming::Keeps => shape,
        },
    }
}

/// `events`, the matches among them that join nothing as one: it has the names
/// and the steps of all, each step of an alias and an event once.
fn matches_as_one<'p>(events: impl Iterator<Item = Rc<Shape<'p>>>) -> Vec<Rc<Shape<'p>>> {
    let is_a_match = |event: &Rc<Shape<'_>>| {
        !event.matched.is_empty() && !event.is_of_a_join() && event.closed() && event.known
    };
    let (matches, mut each): (Vec<_>, Vec<_>) = events.partition(is_a_match);
    let Some(first) = matches.first() else {
        return each;
    };
    let mut seen = HashSet::new();
    let steps = matches.iter().flat_map(|event| {
        let of = event.match_of();
        event.matched.iter().map(move |step| (step, step.of.or(of)))
    });
    let steps = steps.filter(|(step, _)| {
        let how = (step.closure, step.again, step.answers);
        seen.insert((step.event_type, step.alias, how, Rc::as_ptr(&step.event)))
    });
    let steps = steps.map(|(step, of)| Taken { of, ..step.clone() });
    let names = matches.iter().filter_map(|event| match &event.names {
        Names::Given(given) => Some(given.names.iter().copied()),
        Names::Open => None,
    });
    let names: BTreeSet<_> = names.flatten().collect();
    let all = Shape {
        matched: steps.collect(),
        more: matches.iter().any(|event| event.more),
        names: Names::given(of_any_kind(names), By::Match),
        ..(**first).clone()
    };
    each.push(Rc::new(all));
    each
}

/// Of the `items` of an operator that got the event `shape`, those that are a
/// field of a declared type: whether each is an object.
fn objects<'p>(
    v: &Validator,
    items: &[Item<'p>],
    shape: &Rc<Shape<'p>>,
) -> BTreeMap<&'p str, Option<bool>> {
    let reads = Reads::Event(Rc::clone(shape));
    let at = At::of(&reads);
    let is_one = |(name, e): &Item<'p>| {
        let read = |e| at.field(v, e).or_else(|| shape.of_one_source(e));
        let (event, field) = e.map_or(Some((&**shape, *name)), read)?;
        let is_known = event.holds(field);
        is_known.then(|| (*name, event.is_an_object(field)))
    };
    items.iter().filter_map(is_one).collect()
}

/// The items of an operator that gives names.
pub(super) fn items(op: &StreamOp) -> Rc<[Item<'_>]> {
    match op {
        StreamOp::Emit { fields, .. } => {
            let items = fields
                .iter()
                .map(|field| (&*field.name, Some(&field.value)));
            items.collect()
        }
        StreamOp::Select(items) => {
            let items = items.iter().map(|item| match item {
                SelectItem::Field(name) => (name.as_str(), None),
                SelectItem::Alias(name, e) => (name.as_str(), Some(e)),
            });
            items.collect()
        }
        StreamOp::Aggregate(items) => {
            let items = items.iter().map(|item| (&*item.alias, Some(&item.expr)));
            items.collect()
        }
        _ => Rc::from([]),
    }
}

/// The streams of a program, each after the streams it reads. Those of a
/// circle come in some order.
fn in_reading_order(program: &Program) -> Vec<&str> {
    let (reads, _) = names::stream_reads(program);
    let mut order = Vec::with_capacity(reads.len());
    let mut seen: BTreeSet<&str> = BTreeSet::new();
    for &start in reads.keys() {
        if !seen.insert(start) {
            continue;
        }
        // A path of streams, each with the names it has still to look at:
        // a chain of streams is as long as the program makes it.
        let mut path = vec![(start, reads[start].iter())];
        while let Some((stream, names)) = path.last_mut() {
            match names.next() {
                Some(name) => {
                    if let Some((&name, theirs)) = reads.get_key_value(name) {
                        if seen.insert(name) {
                            path.push((name, theirs.iter()));
                        }
                    }
                }
                None => {
                    order.push(*stream);
                    path.pop();
                }
            }
        }
    }
    order
}
