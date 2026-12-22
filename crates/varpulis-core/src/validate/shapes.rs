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

use std::collections::{BTreeSet, HashMap};
use std::rc::Rc;

use super::builtins::OVER_A_STEP;
use super::names;
use crate::ast::{Arg, Expr, KleeneOp, Program, SasePatternExpr, Stmt, StreamOp, StreamSource};
use crate::types::Type;

/// The declared fields of an event type, by name.
type Declared<'p> = Rc<HashMap<&'p str, &'p Type>>;

/// The types the bare fields of an event are declared with.
#[derive(Debug, Clone)]
pub(super) enum Fields<'p> {
    /// Nothing says: the event is not declared, or an operator made it.
    Unknown,
    /// An event of one of these declarations.
    Of(Rc<[Declared<'p>]>),
}

impl<'p> Fields<'p> {
    /// The type `field` is declared with, when the event holds no list in
    /// it whichever of its declarations it has.
    pub(super) fn never_a_list(&self, field: &str) -> Option<&'p Type> {
        let Self::Of(events) = self else {
            return None;
        };
        let mut declared = None;
        for event in events.iter() {
            let ty = *event.get(field)?;
            if may_be_a_list(ty) {
                return None;
            }
            declared.get_or_insert(ty);
        }
        declared
    }

    /// Whether `field` is declared with a type a list may have.
    pub(super) fn declares_a_list(&self, field: &str) -> bool {
        self.declared(field).is_some_and(may_be_a_list)
    }

    /// Whether an event is declared with `field`.
    pub(super) fn declares(&self, field: &str) -> bool {
        self.declared(field).is_some()
    }

    fn declared(&self, field: &str) -> Option<&'p Type> {
        match self {
            Self::Unknown => None,
            Self::Of(events) => events.iter().find_map(|event| event.get(field).copied()),
        }
    }

    /// The fields of an event that comes from any of `sources`.
    fn of_any(sources: impl IntoIterator<Item = Self>) -> Self {
        let mut events = Vec::new();
        for source in sources {
            match source {
                Self::Unknown => return Self::Unknown,
                Self::Of(more) => events.extend(more.iter().cloned()),
            }
        }
        if events.is_empty() {
            Self::Unknown
        } else {
            Self::Of(events.into())
        }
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
    pub(super) fields: Fields<'p>,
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
    /// result of, and the alias of the source. `a.x` is its field `x`.
    itself: Vec<&'p str>,
    /// The alias of the source.
    alias: Option<&'p str>,
    /// The steps of the match it is, or that a stream passed on: empty when
    /// it is none.
    pub(super) matched: Rc<[Taken<'p>]>,
    /// The checker follows what the event holds of a match: no name but an
    /// alias of `matched` answers for a step's events.
    pub(super) known: bool,
    pub(super) fields: Fields<'p>,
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
            matched: Rc::from([]),
            known: true,
            fields: Fields::Unknown,
        })
    }

    /// The step of the match that took its events under `alias`.
    pub(super) fn step(&self, alias: &str) -> Option<&Taken<'p>> {
        self.matched.iter().find(|step| step.alias == Some(alias))
    }

    /// Whether `name` stands for the event itself, before a `.` or alone
    /// (`field`), and is no field it is declared with. An event nothing
    /// declares may hold a field of the name of its type.
    pub(super) fn is_itself(&self, name: &str, field: bool) -> bool {
        self.itself.contains(&name)
            && !self.fields.declares(name)
            && (field || self.alias == Some(name) || matches!(self.fields, Fields::Of(_)))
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
    /// What the stream's results hold.
    result: Rc<Shape<'p>>,
}

/// What the events of a program hold.
pub(super) struct Shapes<'p> {
    declared: HashMap<&'p str, Declared<'p>>,
    patterns: HashMap<&'p str, &'p SasePatternExpr>,
    /// What the results of each stream hold, by its name.
    results: HashMap<&'p str, Rc<Shape<'p>>>,
}

impl<'p> Shapes<'p> {
    pub(super) fn of(program: &'p Program) -> Self {
        let mut shapes = Self {
            declared: HashMap::new(),
            patterns: HashMap::new(),
            results: HashMap::new(),
        };
        let mut streams = HashMap::new();
        for stmt in &program.statements {
            match &stmt.node {
                // An event that extends another has its fields too, whose
                // types it does not say.
                Stmt::EventDecl { name, fields, .. } => {
                    let fields = fields.iter().map(|f| (f.name.as_str(), &f.ty));
                    shapes.declared.insert(name, Rc::new(fields.collect()));
                }
                Stmt::PatternDecl { name, expr, .. } => {
                    shapes.patterns.insert(name, expr);
                }
                Stmt::StreamDecl {
                    name, source, ops, ..
                } => {
                    streams.insert(name.as_str(), (source, ops.as_slice()));
                    // Until its operators are followed; a circle of
                    // streams, which is refused (E042), stays there.
                    shapes.results.insert(name, Shape::unknown());
                }
                _ => {}
            }
        }
        for name in in_reading_order(program, &streams) {
            let (source, ops) = streams[name];
            let result = shapes.stream(source, ops).result;
            let result = Shape {
                itself: vec![name],
                alias: None,
                ..(*result).clone()
            };
            shapes.results.insert(name, Rc::new(result));
        }
        shapes
    }

    /// An event read by the name of its type or of the stream that gives
    /// it.
    fn event(&self, name: &'p str) -> Rc<Shape<'p>> {
        match (self.results.get(name), self.declared.get(name)) {
            (Some(result), None) => Rc::clone(result),
            // A stream's results, and events of the outside.
            (Some(_), Some(_)) => Shape::unknown(),
            (None, declared) => Rc::new(Shape {
                itself: vec![name],
                fields: declared.map_or(Fields::Unknown, |fields| {
                    Fields::Of(Rc::from([Rc::clone(fields)]))
                }),
                ..(*Shape::made()).clone()
            }),
        }
    }

    /// An event read as `name as alias`.
    fn aliased(&self, name: &'p str, alias: Option<&'p str>) -> Rc<Shape<'p>> {
        let mut event = self.event(name);
        if let Some(alias) = alias {
            let event = Rc::make_mut(&mut event);
            event.itself.push(alias);
            event.alias = Some(alias);
        }
        event
    }

    /// An event of any of `names`.
    fn any_of(&self, names: impl Iterator<Item = &'p str>) -> Rc<Shape<'p>> {
        let events: Vec<_> = names.map(|name| self.event(name)).collect();
        if events.iter().any(|e| !e.known || !e.matched.is_empty()) {
            return Shape::unknown();
        }
        Rc::new(Shape {
            fields: Fields::of_any(events.iter().map(|e| e.fields.clone())),
            ..(*Shape::made()).clone()
        })
    }

    fn step(&self, event_type: &'p str, alias: Option<&'p str>) -> Taken<'p> {
        Taken {
            event_type,
            alias,
            closure: false,
            negated: false,
            ends_run: false,
            fields: self.event(event_type).fields.clone(),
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
    pub(super) fn stream(&self, source: &'p StreamSource, ops: &'p [StreamOp]) -> StreamReads<'p> {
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
        let mut shape = if steps.is_empty() {
            self.source(source)
        } else {
            Rc::new(Shape {
                matched: matched(&steps, ops, last_arrow),
                ..(*Shape::made()).clone()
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
                | StreamOp::Enrich(_) => on_event(),
                // The matcher reads the events of the window through its
                // parameter, and nothing of the event the window gives.
                StreamOp::Pattern(_) => Reads::Event(Shape::made()),
                StreamOp::Aggregate(_) => Reads::Item(Rc::clone(&shape)),
                StreamOp::Not(_)
                | StreamOp::Window(_)
                | StreamOp::PartitionBy(_)
                | StreamOp::OrderBy(_)
                | StreamOp::Limit(_)
                | StreamOp::Distinct(_)
                | StreamOp::Map(_)
                | StreamOp::Filter(_)
                | StreamOp::To { .. }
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
                | StreamOp::Forecast(_)
                | StreamOp::SelectionMode(_)
                | StreamOp::EmissionMode(_) => Reads::AtLoad,
            });
            shape = after(op, shape);
        }
        StreamReads {
            source: source_reads,
            ops: reads,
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
            StreamSource::Merge(branches) => self.any_of(branches.iter().map(|b| &*b.source)),
            // The fields of a join are its sources'.
            StreamSource::Join(clauses) => {
                let mut joined = self.any_of(clauses.iter().map(|c| &*c.source));
                Rc::make_mut(&mut joined).fields = Fields::Unknown;
                joined
            }
            StreamSource::Sequence(_) | StreamSource::Timer(_) => Shape::made(),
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
                Some(pattern) if last_arrow.is_none() => self.pattern_steps(pattern),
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

/// What an operator gives of the event it gets.
fn after<'p>(op: &StreamOp, shape: Rc<Shape<'p>>) -> Rc<Shape<'p>> {
    match op {
        // With no field, the event as it is.
        StreamOp::Emit { fields, .. } if fields.is_empty() => shape,
        // The names of its list, and nothing else.
        StreamOp::Select(_) | StreamOp::Aggregate(_) | StreamOp::Emit { .. } => Shape::made(),
        // The event, with fields added to it.
        StreamOp::Enrich(_) | StreamOp::Score(_) => Rc::new(Shape {
            fields: Fields::Unknown,
            ..(*shape).clone()
        }),
        StreamOp::Process(_)
        | StreamOp::Forecast(_)
        | StreamOp::TrendAggregate(_)
        | StreamOp::Map(_)
        | StreamOp::Fork(_)
        | StreamOp::Collect
        | StreamOp::Any(_)
        | StreamOp::All
        | StreamOp::First => Shape::unknown(),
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
        | StreamOp::EmissionMode(_) => shape,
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
/// varpulis-runtime).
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
