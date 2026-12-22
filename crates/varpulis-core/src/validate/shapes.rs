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
//! Where the checker cannot tell what an event holds (the body of a
//! function, what a `.process()` gives, a join of matches), a shape says so
//! ([`Shape::unknown`]), and nothing is refused for want of it.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::rc::Rc;

use super::builtins::OVER_A_STEP;
use super::calls::At;
use super::declared::{Declared, Types};
use super::kinds::{self, Kinds};
use super::{names, Validator};
use crate::ast::{
    Arg, Expr, KleeneOp, Program, SasePatternExpr, SelectItem, Stmt, StreamOp, StreamSource,
};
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

impl Fields {
    /// The type `field` is declared with, when the event holds no list in
    /// it whichever of its types it has.
    pub(super) fn never_a_list(&self, field: &str) -> Option<&Type> {
        self.declared_as(field, |ty| !may_be_a_list(ty))
    }

    /// The type `field` is declared with, when each of the event's types
    /// declares it with one that `is` looked for.
    pub(super) fn declared_as(&self, field: &str, is: fn(&Type) -> bool) -> Option<&Type> {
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

    /// Whether one of the event's types is declared with `field`.
    pub(super) fn declares(&self, field: &str) -> bool {
        self.declared(field).flatten().next().is_some()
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

/// Whether a value of type `ty` may be a list. A named type may be an alias
/// of one.
fn may_be_a_list(ty: &Type) -> bool {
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
    /// a `merge()`. An event's `timestamp` is read on every event, and
    /// nothing is said of its `event_type`.
    Given(Rc<[Rc<Given<'p>>]>),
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
        Self::Given(Rc::from([Rc::new(Given::new(names, by))]))
    }

    /// The names of the results of `stream`, for what reads them.
    fn of_stream(&self, stream: &'p str) -> Self {
        let Self::Given(all) = self else {
            return Self::Open;
        };
        let [given] = &**all else {
            return self.clone();
        };
        let by = match given.by {
            By::Operator(op) => By::Stream(stream, op),
            By::Match => By::MatchOf(stream),
            // A stream that passes events on gives no name of its own.
            _ => return self.clone(),
        };
        Self::Given(Rc::from([Rc::new(Given {
            by,
            ..(**given).clone()
        })]))
    }

    /// The names of an event of any of `sources`. What several of them read
    /// counts once: a merge of merges holds no more than what gave the names
    /// it reads.
    fn of_any(sources: &[Rc<Shape<'p>>]) -> Self {
        let mut seen = BTreeSet::new();
        let mut all = Vec::new();
        for source in sources {
            let Self::Given(given) = &source.names else {
                return Self::Open;
            };
            let new = given.iter().filter(|given| seen.insert(Rc::as_ptr(given)));
            all.extend(new.cloned());
        }
        Self::Given(all.into())
    }
}

/// The names given to an event.
#[derive(Debug, Clone)]
pub(super) struct Given<'p> {
    /// In the order written, each once.
    pub(super) names: Vec<&'p str>,
    /// The same, each with what its value can be.
    holds: BTreeMap<&'p str, Kinds>,
    pub(super) by: By<'p>,
}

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
        Self { names, holds, by }
    }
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

/// The key of `.partition_by()`, read by `reader` on each event it gets.
#[derive(Debug, Clone)]
pub(super) struct Key<'p> {
    pub(super) field: &'p str,
    /// "the `.window()`", "the step 'A'".
    pub(super) reader: String,
    pub(super) event: Rc<Shape<'p>>,
    /// The operator to point at; `None` for the key of a named pattern.
    pub(super) at: Option<usize>,
}

/// The fields a match holds under names of its own, and the prefixes of
/// those it holds for a step.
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
const PREFIXES_OF_A_MATCH: [&str; 5] = ["_count_", "_events_", "_first_", "_last_", "_agg_"];

/// A step of a pattern, as the operators after it and the conditions of the
/// other steps read it by its alias.
#[derive(Debug, Clone)]
pub(super) struct Taken<'p> {
    pub(super) event_type: &'p str,
    /// `None` for a step without one, and for a `.not()` clause.
    pub(super) alias: Option<&'p str>,
    /// `all B as b`: it takes several events, and `b.x` is the last one's.
    pub(super) closure: bool,
    /// A `.not()` clause or a negated item: it takes no event.
    pub(super) negated: bool,
    /// The step whose event ends the match.
    pub(super) ends_run: bool,
    /// The event it takes.
    pub(super) event: Rc<Shape<'p>>,
    /// The match carries the step's events, which `b[0]`, `collect(b.x)`
    /// and `stddev(b.x)` read.
    pub(super) events: bool,
    /// The match carries the `sum(b.x)`, `avg(b.x)`, `min(b.x)`, `max(b.x)`
    /// and `distinct_count(b.x)` of the step's events.
    pub(super) numbers: bool,
}

/// What an event holds.
#[derive(Debug, Clone)]
pub(super) struct Shape<'p> {
    /// The names that stand for the event: its type, or the stream it is a
    /// result of. `A.x` is its field `x`.
    itself: Vec<&'p str>,
    /// The alias of the source. The engine reads `a.x` as the field `x`,
    /// whatever the event holds under other names.
    pub(super) alias: Option<&'p str>,
    /// The event as each branch of the `merge()` it comes from gives it: the
    /// name of a branch stands for the events that come from that branch.
    branches: Rc<[Rc<Self>]>,
    /// The branches the `merge()` declares, `stream Big = A .where(...)`:
    /// the name of each, and what it reads, whose name its events keep.
    declared_there: Rc<[(&'p str, &'p str)]>,
    /// The sources of the `join()` whose match it is, each with its event:
    /// `A.timestamp` is the time of the event of `A`, in the streams that
    /// read the match too.
    joined: Rc<[(&'p str, Rc<Self>)]>,
    /// The fields its type declares and an `.emit as T(...)` of the program
    /// leaves out, each with the stream of the first that does.
    left_out: Rc<BTreeMap<String, &'p str>>,
    /// The program gives events of its type too, by an `.emit as T(...)` or
    /// a function: a field may hold what its type does not say.
    pub(super) made_here: bool,
    /// The steps of the match it is, or that a stream passed on: empty when
    /// it is none.
    pub(super) matched: Rc<[Taken<'p>]>,
    /// The checker follows what the event holds of a match: no name but an
    /// alias of `matched` answers for a step's events.
    pub(super) known: bool,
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
            alias: None,
            branches: Rc::from([]),
            declared_there: Rc::from([]),
            joined: Rc::from([]),
            left_out: Rc::default(),
            made_here: false,
            matched: Rc::from([]),
            known: true,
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

    /// Whether the event may hold the field `name`, or have the time that
    /// `timestamp` reads.
    pub(super) fn gives(&self, name: &str) -> bool {
        name == "timestamp" || self.carries(name)
    }

    /// Whether the event may carry the field `name`: a key and the text of
    /// an `.alert()` read no other `timestamp` than a field of that name.
    pub(super) fn carries(&self, name: &str) -> bool {
        matches!(self.names, Names::Open)
            || name == "event_type"
            || self.holds(name)
            || self.gives_of_a_step(name)
    }

    /// Whether the event is known to hold the field `name`: an operator gave
    /// it, or its type declares it.
    pub(super) fn holds(&self, name: &str) -> bool {
        match &self.names {
            Names::Given(all) => all.iter().any(|given| given.holds.contains_key(name)),
            Names::Open => {
                self.fields.declares(name) || self.branches.iter().any(|event| event.holds(name))
            }
        }
    }

    /// What gave the event the field `name`, when one thing alone does. Of the
    /// branches of a merge, one may give the constant of that name itself.
    pub(super) fn giver(&self, name: &str) -> Option<&By<'p>> {
        let givers: Vec<_> = match &self.names {
            Names::Given(all) => {
                let gives = all.iter().filter(|given| given.holds.contains_key(name));
                gives.map(|given| &given.by).collect()
            }
            Names::Open => {
                let branches = self.branches.iter();
                branches.filter_map(|event| event.giver(name)).collect()
            }
        };
        match *givers {
            [giver] => Some(giver),
            _ => None,
        }
    }

    /// What the field `name` can be: what an operator computes under that
    /// name, or anything.
    pub(super) fn kinds(&self, name: &str) -> Kinds {
        let Names::Given(all) = &self.names else {
            return Kinds::ANY;
        };
        let given = all.iter().filter_map(|given| given.holds.get(name));
        given.copied().reduce(Kinds::or).unwrap_or(Kinds::ANY)
    }

    /// The stream whose `.emit as T(...)` leaves out the field `name`, which
    /// the event's type declares.
    pub(super) fn left_out(&self, name: &str) -> Option<&'p str> {
        self.left_out.get(name).copied()
    }

    /// Whether `name` is a source of the join whose match it is.
    pub(super) fn joins(&self, name: &str) -> bool {
        self.joined.iter().any(|(source, _)| *source == name)
    }

    /// Whether the sources of the join that declare `field`, or `source`
    /// alone, do so with a type that `is` one looked for.
    pub(super) fn joined_as(
        &self,
        source: Option<&str>,
        field: &str,
        is: fn(&Type) -> bool,
    ) -> bool {
        let read = |(name, _): &&(&str, _)| source.is_none_or(|source| source == *name);
        let declares = |event: &&Rc<Self>| event.fields.declares(field);
        let read = self.joined.iter().filter(read).map(|(_, event)| event);
        let mut read = read.filter(declares).peekable();
        read.peek().is_some() && read.all(|event| event.fields.declared_as(field, is).is_some())
    }

    /// Whether the event holds the names it was given and no other. One of a
    /// type that a function emits may come from outside with more.
    pub(super) fn closed(&self) -> bool {
        match &self.names {
            Names::Given(all) => !all.iter().any(|g| matches!(g.by, By::Functions(_))),
            Names::Open => false,
        }
    }

    /// Whether something says what the event holds: an operator gave it its
    /// names, or its type is declared.
    pub(super) fn listed(&self) -> bool {
        self.closed()
            || matches!(self.fields, Fields::Of(..))
            || (!self.branches.is_empty() && self.branches.iter().all(|event| event.listed()))
    }

    /// Whether `name` is what a match holds of a step: `a_x` for the field
    /// `x` of the step `a`, or one of the names the engine reads its events
    /// by.
    fn gives_of_a_step(&self, name: &str) -> bool {
        let field = |alias| name.strip_prefix(alias)?.strip_prefix('_');
        !self.matched.is_empty()
            && (PREFIXES_OF_A_MATCH.iter().any(|p| name.starts_with(p))
                || self.matched.iter().any(|step| {
                    step.alias
                        .and_then(field)
                        .is_some_and(|f| step.event.gives(f))
                }))
    }

    /// Whether `name` is the event's own: that of its type or of the stream
    /// it is a result of, or the alias of the source.
    pub(super) fn is_named(&self, name: &str) -> bool {
        self.alias == Some(name) || self.is_of_type(name)
    }

    /// Whether `name` is that of the event's type, or of the stream it is a
    /// result of.
    pub(super) fn is_of_type(&self, name: &str) -> bool {
        self.itself.contains(&name)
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
        if let Some(alias) = self.matched.iter().rev().find_map(|step| step.alias) {
            return format!("{alias}_x");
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
                let names = declared.names(self.declared_type()?);
                names.first().map(|name| (*name).to_string())
            }
            Fields::Unknown => None,
        };
        let name = given.map(str::to_string).or_else(declared);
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

    /// Whether it is a match read in the stream whose sequence found it,
    /// and not in one that reads that stream by its name.
    pub(super) fn is_the_match(&self) -> bool {
        !self.matched.is_empty() && self.itself.is_empty()
    }

    /// The step of the match that took its events under `alias`.
    pub(super) fn step(&self, alias: &str) -> Option<&Taken<'p>> {
        self.matched.iter().find(|step| step.alias == Some(alias))
    }

    /// Whether `name` stands for the event itself, before a `.` (`field`) or
    /// alone, and is no field it is given or declared with: before a `.`, the
    /// alias of the source is the event whatever it holds. An event nothing
    /// declares may hold a field of the name of its type.
    pub(super) fn is_itself(&self, name: &str, field: bool) -> bool {
        let of_the_source = self.alias == Some(name);
        (field && of_the_source)
            || (self.is_named(name)
                && !self.holds(name)
                && (field || of_the_source || self.listed()))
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
}

impl<'p> StepReads<'p> {
    /// The condition, for a message.
    pub(super) fn place(&self) -> String {
        let judged = &self.steps[self.at];
        if judged.negated {
            format!("the `where` of `.not({})`", judged.event_type)
        } else if self.moved {
            format!("the `.where()` after step '{}'", judged.event_type)
        } else {
            format!("the `where` of step '{}'", judged.event_type)
        }
    }

    /// The step that binds `alias`, and its place. A `.not()` clause binds
    /// none for the others.
    pub(super) fn alias(&self, alias: &str) -> Option<(usize, &Taken<'p>)> {
        self.steps
            .iter()
            .enumerate()
            .find(|(i, step)| step.alias == Some(alias) && (!step.negated || *i == self.at))
    }

    /// Whether another check refuses the read of `alias` in the condition:
    /// of one of its fields (`field`), or of the alias alone.
    pub(super) fn refused_elsewhere(&self, alias: &str, field: bool) -> bool {
        let judged = &self.steps[self.at];
        let Some((i, step)) = self.alias(alias) else {
            return false;
        };
        if self.moved {
            return i >= self.at;
        }
        let bound =
            (i < self.at && !(judged.negated && step.ends_run)) || (i == self.at && step.closure);
        self.in_order && field && !bound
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
    /// The expressions of each operator.
    pub(super) ops: Vec<Reads<'p>>,
    /// The keys its events are found by.
    pub(super) keys: Vec<Key<'p>>,
    /// What the stream's results hold.
    result: Rc<Shape<'p>>,
}

/// What the events of a program hold.
pub(super) struct Shapes<'p> {
    declared: Rc<Declared>,
    /// The named patterns, each with the key it partitions by.
    patterns: HashMap<&'p str, (&'p SasePatternExpr, Option<&'p str>)>,
    /// What the results of each stream hold, by its name.
    results: HashMap<&'p str, Rc<Shape<'p>>>,
    /// The names the program's functions give the events of each type they
    /// emit.
    emitted: HashMap<&'p str, Names<'p>>,
    /// [`Shape::left_out`] of each type.
    left_out: HashMap<&'p str, Rc<BTreeMap<String, &'p str>>>,
}

impl<'p> Shapes<'p> {
    pub(super) fn of(program: &'p Program, v: &Validator) -> Self {
        let mut shapes = Self {
            declared: Rc::clone(&v.declared),
            patterns: HashMap::new(),
            results: HashMap::new(),
            emitted: HashMap::new(),
            left_out: HashMap::new(),
        };
        let mut streams = HashMap::new();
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
                    streams.insert(name.as_str(), (source, ops.as_slice()));
                    shapes.leave_out(name, ops);
                    // Until its operators are followed; a circle of
                    // streams, which is refused (E042), stays there.
                    shapes.results.insert(name, Shape::unknown());
                }
                Stmt::FnDecl { body, .. } => emitted(body, &mut by_functions),
                _ => {}
            }
        }
        shapes.emitted = by_functions
            .into_iter()
            .map(|(name, names)| (name, Names::given(of_any_kind(names), By::Functions(name))))
            .collect();
        for name in in_reading_order(program, &streams) {
            let (source, ops) = streams[name];
            let result = shapes.stream(v, name, source, ops).result;
            let result = Shape {
                itself: vec![name],
                alias: None,
                branches: Rc::from([]),
                declared_there: Rc::from([]),
                left_out: Rc::default(),
                names: result.names.of_stream(name),
                ..(*result).clone()
            };
            shapes.results.insert(name, Rc::new(result));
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
        match (self.results.get(name), self.declared.one(name)) {
            (Some(result), None) => Rc::clone(result),
            // A stream's results, and events of the outside.
            (Some(_), Some(_)) => Shape::unknown(),
            (None, Some(types)) => Rc::new(Shape {
                itself: vec![name],
                fields: Fields::Of(Rc::clone(&self.declared), types),
                left_out: self.left_out.get(name).cloned().unwrap_or_default(),
                made_here: self.left_out.contains_key(name) || self.emitted.contains_key(name),
                ..(*Shape::made()).clone()
            }),
            (None, None) => Rc::new(Shape {
                itself: vec![name],
                names: self.emitted.get(name).cloned().unwrap_or(Names::Open),
                ..(*Shape::made()).clone()
            }),
        }
    }

    /// An event read as `name as alias`.
    fn aliased(&self, name: &'p str, alias: Option<&'p str>) -> Rc<Shape<'p>> {
        let mut event = self.event(name);
        if let Some(alias) = alias {
            Rc::make_mut(&mut event).alias = Some(alias);
        }
        event
    }

    /// An event of any of `names`.
    fn any_of(&self, names: impl Iterator<Item = &'p str>) -> Rc<Shape<'p>> {
        let events: Vec<_> = names.map(|name| self.event(name)).collect();
        let shape = if events.iter().any(|e| !e.known || !e.matched.is_empty()) {
            (*Shape::unknown()).clone()
        } else {
            Shape {
                fields: Fields::of_any(events.iter().map(|e| e.fields.clone())),
                names: Names::of_any(&events),
                made_here: events.iter().any(|event| event.made_here),
                ..(*Shape::made()).clone()
            }
        };
        Rc::new(Shape {
            branches: events.into(),
            ..shape
        })
    }

    fn step(&self, event_type: &'p str, alias: Option<&'p str>) -> Taken<'p> {
        Taken {
            event_type,
            alias,
            closure: false,
            negated: false,
            ends_run: false,
            event: self.event(event_type),
            events: false,
            numbers: false,
        }
    }

    /// The steps of a named pattern.
    pub(super) fn pattern_steps(&self, pattern: &'p SasePatternExpr) -> Vec<Taken<'p>> {
        let ending = names::ending_items(pattern);
        pattern
            .items()
            .into_iter()
            .map(|item| Taken {
                closure: matches!(item.kleene, Some(KleeneOp::Plus | KleeneOp::Star)),
                negated: item.event_type.starts_with('!'),
                ends_run: ending.iter().any(|e| std::ptr::eq(*e, item)),
                ..self.step(
                    item.event_type.trim_start_matches('!'),
                    item.alias.as_deref(),
                )
            })
            .collect()
    }

    /// The condition of each step of a named pattern that has one.
    pub(super) fn pattern(&self, pattern: &'p SasePatternExpr) -> Vec<(&'p Expr, Reads<'p>)> {
        let steps: Rc<[Taken<'p>]> = self.pattern_steps(pattern).into();
        let in_order = matches!(
            pattern,
            SasePatternExpr::FollowedBy(_) | SasePatternExpr::Seq(_)
        );
        pattern
            .items()
            .into_iter()
            .enumerate()
            .filter_map(|(at, item)| {
                let reads = Reads::Step(StepReads {
                    event: self.event(steps[at].event_type),
                    steps: Rc::clone(&steps),
                    at,
                    moved: false,
                    in_order,
                });
                Some((item.filter.as_ref()?, reads))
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
        let steps: Rc<[Taken<'p>]> = self.steps(source, ops, last_arrow).into();
        let judged = |at: usize, moved: bool| {
            Reads::Step(StepReads {
                event: self.event(steps[at].event_type),
                steps: Rc::clone(&steps),
                at,
                moved,
                in_order: true,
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
            self.source(source)
        } else {
            let written = ops.iter().enumerate().find_map(|(at, op)| match op {
                StreamOp::PartitionBy(e) => Some((key_field(e)?, Some(at))),
                _ => None,
            });
            let mut names = OF_A_MATCH.to_vec();
            if let Some((field, at)) = written.or_else(|| Some((key?, None))) {
                // Each step is found by the key of its event. Nothing is said
                // of a read of the key on the match.
                names.push(field);
                keys.extend(steps.iter().map(|step| Key {
                    field,
                    reader: format!("the step '{}'", step.event_type),
                    event: Rc::clone(&step.event),
                    at,
                }));
            }
            Rc::new(Shape {
                matched: matched(&steps, ops, last_arrow),
                ..Shape::given(of_any_kind(names), By::Match)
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
            StreamSource::Ident(_)
            | StreamSource::IdentWithAlias { .. }
            | StreamSource::AllWithAlias { .. }
            | StreamSource::FromConnector { .. } => Vec::new(),
        };
        // The number of steps and `.not()` clauses written so far, those of
        // the source or of the named pattern first, and the step a
        // `.where()` before the last `->` belongs to.
        let in_ops = ops
            .iter()
            .filter(|op| matches!(op, StreamOp::FollowedBy(_) | StreamOp::Not(_)))
            .count();
        let mut written = steps.len().saturating_sub(in_ops);
        let mut step = written.checked_sub(1);
        let mut reads = Vec::with_capacity(ops.len());
        // The operator to point at for the key: its `.partition_by()`, or a
        // `.select()` after it.
        let mut key_at = None;
        for (i, op) in ops.iter().enumerate() {
            let on_event = || Reads::Event(Rc::clone(&shape));
            reads.push(match op {
                StreamOp::FollowedBy(_) => {
                    step = Some(written);
                    written += 1;
                    judged(written - 1, false)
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
                | StreamOp::EmissionMode(_) => Reads::AtLoad,
            });
            // A window and an aggregate by a key find each event by it.
            let reader = match op {
                StreamOp::PartitionBy(e) => {
                    key = key_field(e);
                    key_at = Some(i);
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
            if let (Some(field), Some(reader), Some(at)) = (key, reader, key_at) {
                if !shape.carries(field) {
                    keys.push(Key {
                        field,
                        reader: reader.to_string(),
                        event: Rc::clone(&shape),
                        at: Some(at),
                    });
                    // Said once: what comes after gets no event.
                    shape = Shape::unknown();
                }
            }
            shape = after(v, name, op, shape, key);
        }
        StreamReads {
            source: source_reads,
            ops: reads,
            keys,
            result: shape,
        }
    }

    /// What a stream with no sequence reads.
    fn source(&self, source: &'p StreamSource) -> Rc<Shape<'p>> {
        match source {
            StreamSource::Ident(name) => self.event(name),
            StreamSource::IdentWithAlias { name, alias } => self.aliased(name, Some(alias)),
            StreamSource::IdentWithFilterAndAlias { name, alias, .. }
            | StreamSource::AllWithAlias { name, alias } => self.aliased(name, alias.as_deref()),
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
            // The fields of a join are its sources'.
            StreamSource::Join(clauses) => {
                let mut joined = self.any_of(clauses.iter().map(|c| &*c.source));
                let event = Rc::make_mut(&mut joined);
                event.fields = Fields::Unknown;
                event.names = Names::Open;
                event.branches = Rc::from([]);
                event.joined = clauses
                    .iter()
                    .flat_map(|c| [&*c.name, &*c.source].map(|name| (name, self.event(&c.source))))
                    .collect();
                joined
            }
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
            StreamSource::AllWithAlias { name, alias } => vec![Taken {
                closure: true,
                ..self.step(name, alias.as_deref())
            }],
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
                StreamOp::FollowedBy(clause) => steps.push(Taken {
                    closure: clause.match_all || clause.monotonic.is_some(),
                    ..self.step(&clause.event_type, clause.alias.as_deref())
                }),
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
        }
        steps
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
/// of.
fn key_field(key: &Expr) -> Option<&str> {
    match key {
        Expr::Ident(field) | Expr::Member { member: field, .. } => Some(field),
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
        | StreamOp::EmissionMode(_) => Naming::Keeps,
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
    // The alias of the source is read as the event it has become.
    let made = |event_type: Option<&'p str>, names: Vec<(&'p str, Kinds)>, by: &'static str| {
        Rc::new(Shape {
            itself: event_type.into_iter().collect(),
            alias: shape.alias,
            ..Shape::given(names, By::Operator(by))
        })
    };
    match op {
        // With no field, nothing is said of a name the event before it holds.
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
            Rc::make_mut(&mut selected).itself =
                shape.itself.iter().chain(types).copied().collect();
            selected
        }
        StreamOp::Aggregate(items) => {
            let reads = Reads::Item(Rc::clone(&shape));
            let names = items.iter().map(|item| {
                let kinds = kinds::of(v, &item.expr, At::of(&reads));
                (item.alias.as_str(), kinds)
            });
            let keys = of_any_kind(key.into_iter().flat_map(|key| [key, "_partition"]));
            made(
                Some("AggregationResult"),
                names.chain(keys).collect(),
                ".aggregate()",
            )
        }
        op => match naming(op) {
            Naming::Unknown => Shape::unknown(),
            Naming::Adds => Rc::new(Shape {
                fields: Fields::Unknown,
                names: Names::Open,
                branches: Rc::from([]),
                ..(*shape).clone()
            }),
            Naming::Gives | Naming::Keeps => shape,
        },
    }
}

/// The steps of a match that take an event, each with what the match
/// carries of its events for the operators of the stream.
fn matched<'p>(
    steps: &[Taken<'p>],
    ops: &'p [StreamOp],
    last_arrow: Option<usize>,
) -> Rc<[Taken<'p>]> {
    let mut carried = Carried::default();
    for op in &ops[last_arrow.map_or(0, |last| last + 1)..] {
        // The operators the engine reads for it: not the arguments of an
        // `.aggregate()`.
        if matches!(
            op,
            StreamOp::Where(_)
                | StreamOp::Having(_)
                | StreamOp::Process(_)
                | StreamOp::Select(_)
                | StreamOp::Emit { .. }
                | StreamOp::Print(_)
                | StreamOp::Pattern(_)
                | StreamOp::Enrich(_)
        ) {
            for e in op.expressions() {
                carried.read(e);
            }
        }
    }
    steps
        .iter()
        .filter(|step| !step.negated)
        .map(|step| Taken {
            events: step.alias.is_some_and(|a| carried.events.contains(a)),
            numbers: step.alias.is_some_and(|a| carried.numbers.contains(a)),
            ..step.clone()
        })
        .collect()
}

/// The aliases whose events, or their numbers, an expression reads, as the
/// engine finds them when it loads the stream (`sequence_analysis.rs` in
/// varpulis-runtime), but for those that only a function it calls reads.
#[derive(Default)]
struct Carried<'p> {
    events: BTreeSet<&'p str>,
    numbers: BTreeSet<&'p str>,
}

impl<'p> Carried<'p> {
    fn read(&mut self, e: &'p Expr) {
        match e {
            Expr::Index { expr, .. } => {
                if let Expr::Ident(name) = expr.as_ref() {
                    self.events.insert(name);
                }
            }
            Expr::Call { func, args } => {
                if let (
                    Expr::Ident(function),
                    Some(Arg::Positional(first) | Arg::Named(_, first)),
                ) = (func.as_ref(), args.first())
                {
                    let (alias, field) = match first {
                        Expr::Ident(name) => (Some(name), false),
                        Expr::Member { expr, .. } => match expr.as_ref() {
                            Expr::Ident(name) => (Some(name), true),
                            _ => (None, true),
                        },
                        _ => (None, false),
                    };
                    match (function.as_str(), alias) {
                        ("sum" | "avg" | "min" | "max" | "distinct_count", Some(alias))
                            if field =>
                        {
                            self.numbers.insert(alias);
                        }
                        ("collect", Some(alias)) => {
                            self.events.insert(alias);
                        }
                        (function, Some(alias)) if field && OVER_A_STEP.contains(&function) => {
                            self.events.insert(alias);
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
        e.each_child(&mut |child| self.read(child));
    }
}

/// The streams of a program, each after the streams it reads. Those of a
/// circle come in some order.
fn in_reading_order<'p>(
    program: &'p Program,
    streams: &HashMap<&'p str, (&'p StreamSource, &'p [StreamOp])>,
) -> Vec<&'p str> {
    let (reads, _) = names::stream_reads(program);
    let mut order = Vec::with_capacity(streams.len());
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
