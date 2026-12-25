//! A join's sources and its `.on()`, as the engine reads them.
//!
//! The engine keys each source of a join by one field, and matches an event
//! with the event of each other source that has the same key. So it reads an
//! `.on()` as equalities between a field of one source and a field of
//! another, `L.f == R.g`, joined by `and`, in which each source appears with
//! one field and every source is linked to the others: `A.k == B.k and
//! B.k == C.k` keys three sources by `k`.
//!
//! A join that says something else is refused at load (E016), by `check` and
//! by the engine, which share [`keys`]:
//!
//! - an `or`, a comparison, a constant or a path inside a field, which are no
//!   equality between a field of two sources;
//! - no `.on()`, or a source without a key in it: nothing says which events
//!   go together;
//! - a second field of a source, which has one key;
//! - sources that no equality links to the others: a join matches all its
//!   sources on one value;
//! - the name of an inline clause, `stream Left = LeftEvent` inside
//!   `join(...)`: a source has the name it has outside the join;
//! - two sources that read one event type with no operator, each itself or
//!   through others that have none: each event goes to one source of a join, so
//!   one of them would have none;
//! - an outer join of more than two sources: it keeps the events of a side
//!   the other has none for.
//!
//! A match gives the fields of its events under the names of its sources
//! ([`second_names`], [`carried_names`]).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use super::shapes::{naming, Naming};
use crate::ast::{BinOp, Expr, JoinClause, JoinType, Program, Stmt, StreamOp, StreamSource};
use crate::beside::Time;

/// A join whose sources or `.on()` the engine does not read as written.
pub const JOIN_ON: &str = "E016";

/// What a join takes, for the hint of a refusal.
pub const FORM: &str = "a join reads `join(A, B)` with the streams or event types it joins, then \
                        `.on(A.f == B.g)`: equalities between a field of two sources, joined by \
                        `and`, each source with one field and every source linked, as in \
                        `.on(A.k == B.k and B.k == C.k)`";

/// Why a join is refused, and what to write instead.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refused {
    /// What is refused, and why.
    pub message: String,
    /// What to write.
    pub hint: String,
}

impl Refused {
    fn new(message: String) -> Self {
        Self {
            message,
            hint: FORM.to_string(),
        }
    }
}

/// A source of a join that is a stream which reads one event type or
/// stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Read {
    /// The event type or stream it reads, which an `.on()` may name it by:
    /// `LeftEvent.key` for `stream L = LeftEvent`.
    pub reads: String,
    /// Whether it has no operator: the join then takes the events it reads
    /// as they come, by their type. A stream with operators gives the join
    /// its own results, by its name.
    pub plain: bool,
    /// Whose events the join takes for it, by their name: its own when it has
    /// operators, and otherwise those of the event type, or of the stream with
    /// operators, that it reads itself or through others with none. The way
    /// ends at a stream whose name an `event` declares: events of that name can
    /// come from outside too.
    pub takes: String,
    /// The first stream on that way, itself included, that has an event-time
    /// setting, which would not reach the join.
    pub(super) sets: Option<String>,
}

/// What the streams of a program read, by name ([`Read`]).
///
/// Those that read several events or types, a sequence, a join or a merge, a
/// timer or a named pattern, which an `.on()` names by the stream alone, are
/// not among them.
#[derive(Debug)]
pub struct Reads(BTreeMap<String, Read>);

impl Reads {
    /// What each stream of `program` reads, where it has a join: nothing else
    /// asks.
    pub fn of(program: &Program) -> Self {
        let is_a_join = |stmt: &Stmt| {
            let Stmt::StreamDecl { source, .. } = stmt else {
                return false;
            };
            matches!(source, StreamSource::Join(_))
        };
        if !program.statements.iter().any(|stmt| is_a_join(&stmt.node)) {
            return Self(BTreeMap::new());
        }
        let (mut patterns, mut events) = (BTreeSet::new(), BTreeSet::new());
        for stmt in &program.statements {
            match &stmt.node {
                Stmt::PatternDecl { name, .. } => patterns.insert(name.as_str()),
                Stmt::EventDecl { name, .. } => events.insert(name.as_str()),
                _ => continue,
            };
        }
        let mut streams = BTreeMap::new();
        // What each stream with no operator reads, and the stream of its
        // `sets`, as far as they are followed.
        let mut plain: BTreeMap<&str, (&str, Option<&str>)> = BTreeMap::new();
        for stmt in &program.statements {
            let Stmt::StreamDecl {
                name, source, ops, ..
            } = &stmt.node
            else {
                continue;
            };
            let Some(reads) = one_read(source, ops).filter(|read| !patterns.contains(read)) else {
                continue;
            };
            let has_none = has_no_operator(source, ops);
            if has_none {
                let sets = ops.iter().any(|op| set_on_time(op).is_some());
                plain.insert(name, (reads, sets.then_some(name.as_str())));
            }
            let read = Read {
                reads: reads.to_string(),
                plain: has_none,
                takes: name.clone(),
                sets: None,
            };
            streams.insert(name.clone(), read);
        }
        let names: Vec<&str> = plain.keys().copied().collect();
        for name in names {
            // Each stream on the way then reads the end of the chain. One read
            // twice is in a circle, which is refused (E042).
            let (mut from, mut chain) = (name, Vec::new());
            while let Some((read, sets)) = plain.remove(from) {
                chain.push((from, sets));
                from = read;
                if events.contains(from) {
                    break;
                }
            }
            let mut first = None;
            for (stream, sets) in chain.into_iter().rev() {
                first = sets.or(first);
                plain.insert(stream, (from, first));
            }
        }
        for (name, (takes, sets)) in plain {
            if let Some(read) = streams.get_mut(name) {
                read.takes = takes.to_string();
                read.sets = sets.map(str::to_string);
            }
        }
        Self(streams)
    }

    /// What the stream `name` reads; `None` when it is not among them.
    pub fn get(&self, name: &str) -> Option<Read> {
        self.0.get(name).cloned()
    }
}

/// The event-time setting `op` is, as a program writes it: it says how far
/// behind the events of the stream can come.
pub(super) fn set_on_time(op: &StreamOp) -> Option<&'static str> {
    match op {
        StreamOp::Watermark(_) => Some(".watermark()"),
        StreamOp::AllowedLateness(_) => Some(".allowed_lateness()"),
        _ => None,
    }
}

/// Whether the join `stream` has the sources its type takes.
///
/// An inner join takes any number, and an outer one two: it keeps the events
/// of a side the other has none for. A third source is joined to the result
/// of the first two, so that each part comes out when it arrives.
///
/// `taken` says which names the program has already: the hint gives the
/// streams it writes others.
///
/// # Errors
///
/// [`Refused`] for an outer join of more, with the streams to write.
pub(super) fn sides(
    stream: &str,
    clauses: &[JoinClause],
    ops: &[StreamOp],
    source_of: &dyn Fn(&str) -> Option<Read>,
    taken: &dyn Fn(&str) -> bool,
) -> Result<(), Refused> {
    let kind = match clauses.first().map(|c| c.join_type) {
        Some(JoinType::Left) => "left_join",
        Some(JoinType::Right) => "right_join",
        Some(JoinType::Full) => "full_join",
        Some(JoinType::Inner) | None => return Ok(()),
    };
    let sources: Vec<&str> = clauses.iter().map(|c| c.source.as_str()).collect();
    let [a, b, c, more @ ..] = &sources[..] else {
        return Ok(());
    };
    let first = free_name(&format!("{a}{b}"), taken);
    let (second, mut rest) = if more.is_empty() {
        (stream.to_string(), String::new())
    } else {
        let more = more.join("`, `");
        (
            free_name(&format!("{first}{c}"), taken),
            format!(", then join `{more}` to that result in turn"),
        )
    };
    // A `full_join` keeps the events of both sides: the key of its result is
    // on one of them or on the other.
    if let (JoinType::Full, Ok([left, right, ..])) = (
        clauses[0].join_type,
        keys(clauses, ops, source_of).as_deref(),
    ) {
        if left.1 != right.1 {
            let _ = write!(
                rest,
                "; the key of the first is on one side or on the other: end it with \
                 `.emit(id: coalesce({}, {}), ...)`",
                key_field(left),
                key_field(right)
            );
        }
    }
    Err(Refused {
        message: "an outer join has two sources: join the third to the result".to_string(),
        hint: format!(
            "write `stream {first} = {kind}({a}, {b})...`, then `stream {second} = \
             {kind}({first}, {c})...`{rest}"
        ),
    })
}

/// `name`, or `name` with the first number that makes it a name the program
/// does not have.
pub(super) fn free_name(name: &str, taken: &dyn Fn(&str) -> bool) -> String {
    let mut free = name.to_string();
    let mut n = 1_usize;
    while taken(&free) {
        n += 1;
        free = format!("{name}{n}");
    }
    free
}

/// `source.field`, as a program writes it.
fn key_field((source, field): &(String, String)) -> String {
    super::args::render(&Expr::Member {
        expr: Box::new(Expr::Ident(source.clone())),
        member: field.clone(),
    })
}

/// The field each source of a join is keyed by, in the order of `clauses`:
/// `(source, field)`, a source named as `join(...)` names it.
///
/// `source_of` says what a source reads, when it is a stream that reads one
/// event type or stream ([`Reads::get`]), and `None` for any other name.
///
/// # Errors
///
/// [`Refused`] when the engine would not read the join as written: see the
/// module's documentation.
pub fn keys(
    clauses: &[JoinClause],
    ops: &[StreamOp],
    source_of: &dyn Fn(&str) -> Option<Read>,
) -> Result<Vec<(String, String)>, Refused> {
    keys_or_hint(clauses, ops, source_of, &|_| false)
}

/// [`keys`], whose hints give the streams they write names that `taken` says
/// the program does not have.
pub(super) fn keys_or_hint(
    clauses: &[JoinClause],
    ops: &[StreamOp],
    source_of: &dyn Fn(&str) -> Option<Read>,
    taken: &dyn Fn(&str) -> bool,
) -> Result<Vec<(String, String)>, Refused> {
    let reads: Vec<Option<Read>> = clauses.iter().map(|c| source_of(&c.source)).collect();
    // Whose events the engine routes to each source.
    let routed = |i: usize| match &reads[i] {
        Some(read) => read.takes.as_str(),
        None => clauses[i].source.as_str(),
    };
    for i in 0..clauses.len() {
        if let Some(j) = (0..i).find(|&j| routed(j) == routed(i)) {
            let read = routed(i);
            let message = if clauses[j].source == clauses[i].source {
                format!(
                    "`{read}` is joined with itself: each event goes to one source of a join, so \
                     one of the two would have none"
                )
            } else {
                format!(
                    "`{}` and `{}` both read `{read}` events with no operator: each event goes \
                     to one source of a join, so one of the two would have none",
                    clauses[j].source, clauses[i].source
                )
            };
            return Err(Refused {
                message,
                hint: format!(
                    "to correlate two `{read}` events, write a sequence: `{read} as a -> {read} \
                     as b .where(a.k == b.k).within(10m)`; to join two readings of `{read}`, read \
                     it through streams whose operators tell them apart, such as `.where()`"
                ),
            });
        }
    }
    for clause in clauses {
        if clause.name != clause.source {
            return Err(Refused {
                message: format!(
                    "`stream {} = {}` inside a join: a source has the name it has outside the \
                     join, so `{}.field` would have no value",
                    clause.name, clause.source, clause.name
                ),
                hint: format!(
                    "declare `stream {} = {}` above the join and write `join({}, ...)`, or name \
                     the event type: `join({}, ...)` and `{}.field`",
                    clause.name, clause.source, clause.name, clause.source, clause.source
                ),
            });
        }
        if let Some(on) = &clause.on {
            return Err(Refused {
                message: format!(
                    "`{}.on({})` inside a join: one `.on()`, after the join, keys all its sources",
                    clause.source,
                    super::args::render(on)
                ),
                hint: format!(
                    "write the condition once, after the join: `join(...).on({})`",
                    super::args::render(on)
                ),
            });
        }
    }
    let ons: Vec<&Expr> = ops
        .iter()
        .filter_map(|op| match op {
            StreamOp::On(e) => Some(e),
            _ => None,
        })
        .collect();
    if ons.is_empty() {
        return Err(Refused::new(
            "a join with no `.on()`: nothing says which events of its sources go together"
                .to_string(),
        ));
    }
    let mut terms = Vec::new();
    for on in &ons {
        conjuncts(on, &mut terms);
    }

    let mut key: Vec<Option<&str>> = vec![None; clauses.len()];
    // Each source's group, as a union-find over the clauses.
    let mut group: Vec<usize> = (0..clauses.len()).collect();
    for term in terms {
        // A key is compared as the value it is: of an equality that the checks
        // wrote as one on times, the engine reads the equality.
        let term = term.as_written();
        let (left, right) = match term {
            Expr::Binary {
                op: BinOp::Eq,
                left,
                right,
            } => match (field_of(left), field_of(right)) {
                (Some(l), Some(r)) => (l, r),
                _ => return Err(not_an_equality(term, clauses, &reads, taken)),
            },
            _ => return Err(not_an_equality(term, clauses, &reads, taken)),
        };
        let a = source(clauses, &reads, left.0)?;
        let b = source(clauses, &reads, right.0)?;
        if a == b {
            return Err(Refused::new(format!(
                "`{}`: both sides are fields of `{}`, and an equality of `.on()` links two sources",
                super::args::render(term),
                clauses[a].source
            )));
        }
        for (i, field) in [(a, left.1), (b, right.1)] {
            match key[i] {
                Some(other) if other != field => {
                    return Err(Refused {
                        message: format!(
                            "`{}` is keyed by two fields, `{other}` and `{field}`: a source has \
                             one key",
                            clauses[i].source
                        ),
                        hint: "a key of several fields is not read yet: join on one field, or \
                               emit one field that holds both from the stream that feeds the \
                               join"
                            .to_string(),
                    });
                }
                _ => key[i] = Some(field),
            }
        }
        let (ra, rb) = (root(&mut group, a), root(&mut group, b));
        group[ra] = rb;
    }

    if let Some(i) = key.iter().position(Option::is_none) {
        return Err(Refused::new(format!(
            "`{}` has no key in `.on()`: nothing says which of its events go with the others",
            clauses[i].source
        )));
    }
    let first = root(&mut group, 0);
    if let Some(apart) = (1..clauses.len()).find(|&i| root(&mut group, i) != first) {
        let mut together = String::new();
        let mut separate = String::new();
        for (i, clause) in clauses.iter().enumerate() {
            let list = if root(&mut group, i) == first {
                &mut together
            } else if root(&mut group, i) == root(&mut group, apart) {
                &mut separate
            } else {
                continue;
            };
            if !list.is_empty() {
                list.push_str(", ");
            }
            let _ = write!(list, "`{}`", clause.source);
        }
        return Err(Refused::new(format!(
            "`.on()` links {together} on one side and {separate} on the other, with no equality \
             between them, and a join matches all its sources on one value"
        )));
    }
    Ok(clauses
        .iter()
        .zip(key)
        .map(|(clause, field)| (clause.source.clone(), field.unwrap_or_default().to_string()))
        .collect())
}

/// The kind of time that the keys of a join are read by.
///
/// It is the one that the equalities of its `.on()` among `ops` declare, as the
/// checks marked them ([`Expr::OfTimes`]). A join has one key for all its
/// sources. `None` where nothing declares a time, and where one equality
/// declares a duration and another a date: each key is then the value that came.
pub fn key_time(ops: &[StreamOp]) -> Option<Time> {
    let mut terms = Vec::new();
    for op in ops {
        if let StreamOp::On(on) = op {
            conjuncts(on, &mut terms);
        }
    }
    let mut declared = terms
        .into_iter()
        .filter_map(|term| match term {
            Expr::OfTimes { declared, .. } => Some(declared),
            _ => None,
        })
        .flatten()
        .flatten();
    let first = *declared.next()?;
    declared.all(|time| *time == first).then_some(first)
}

/// The second name of each source of a join, in the order of `clauses`.
///
/// It is the event type or stream the source's stream reads, where `.on()`
/// takes that name for this source alone: `Payment` for `Payments` in
/// `stream Payments = Payment.where(...)`, unless a source is named
/// `Payment` or another source reads `Payment` too. A join's result gives
/// each source's fields under this name as under the source's own.
pub fn second_names(
    clauses: &[JoinClause],
    source_of: &dyn Fn(&str) -> Option<Read>,
) -> Vec<Option<String>> {
    let reads: Vec<Option<Read>> = clauses.iter().map(|c| source_of(&c.source)).collect();
    (0..clauses.len())
        .map(|i| {
            let read = reads[i].as_ref()?;
            source(clauses, &reads, &read.reads)
                .is_ok_and(|found| found == i)
                .then(|| read.reads.clone())
        })
        .collect()
}

/// Why `name`, read as `name.field` after the join, names no source:
/// several sources read `name` and none is named so, the case `.on()`
/// refuses as ambiguous. `None` when it names one source or none.
///
/// The result gives each source's fields under its own name and under its
/// [`second_names`] alone.
pub fn ambiguous(
    clauses: &[JoinClause],
    source_of: &dyn Fn(&str) -> Option<Read>,
    name: &str,
) -> Option<Refused> {
    if clauses.iter().any(|c| c.source == name) {
        return None;
    }
    let reading: Vec<&str> = clauses
        .iter()
        .filter(|c| source_of(&c.source).is_some_and(|read| read.reads == name))
        .map(|c| c.source.as_str())
        .collect();
    if reading.len() < 2 {
        return None;
    }
    let names = reading
        .iter()
        .map(|source| format!("`{source}`"))
        .collect::<Vec<_>>()
        .join(" or ");
    Some(Refused {
        message: format!(
            "`{name}` could be {names}: the join's result gives their fields under their own \
             names, as `.on()` reads them"
        ),
        hint: format!(
            "name the source as `join(...)` does: {}",
            reading
                .iter()
                .map(|source| format!("`{source}.field`"))
                .collect::<Vec<_>>()
                .join(" or ")
        ),
    })
}

/// Whether the stream of this source and these operators passes on the events
/// it reads as they come. The engine compiles these to no operator of the
/// stream: a context, event-time settings, `.on()`, which only a join reads,
/// and `.partition_by()`, which only a window, an aggregate or a sequence after
/// it reads. A filter in the source, `Order where x > 1`, is an operator.
fn has_no_operator(source: &StreamSource, ops: &[StreamOp]) -> bool {
    !matches!(source, StreamSource::IdentWithFilterAndAlias { .. })
        && ops.iter().all(|op| {
            set_on_time(op).is_some()
                || matches!(
                    op,
                    StreamOp::Context(_) | StreamOp::On(_) | StreamOp::PartitionBy(_)
                )
        })
}

/// The event type or stream whose events a stream reads one at a time.
/// `None` for a sequence, a join or a merge, which read several, and for a
/// timer.
fn one_read<'a>(source: &'a StreamSource, ops: &[StreamOp]) -> Option<&'a str> {
    match source {
        _ if ops.iter().any(|op| matches!(op, StreamOp::FollowedBy(_))) => None,
        StreamSource::Ident(read)
        | StreamSource::IdentWithAlias { name: read, .. }
        | StreamSource::IdentWithFilterAndAlias { name: read, .. }
        | StreamSource::FromConnector {
            event_type: read, ..
        } => Some(read),
        StreamSource::AllWithAlias { .. }
        | StreamSource::Sequence(_)
        | StreamSource::Merge(_)
        | StreamSource::Join(_)
        | StreamSource::Timer(_) => None,
    }
}

/// For each source of a join of `program`, the names its events give fields
/// under, `A` in `A.v`: none unless it is a stream that gives matches as they
/// are.
///
/// They are the names of a join's sources, [`second_names`] included, and the
/// aliases of a sequence; and those of the matches a join reads. A filter, a
/// window, a merge or an `.emit()` with no field passes on the matches it
/// reads. A stream that makes events of its own, with the fields of an
/// `.emit()` or a `.select()`, an `.aggregate()` or a `.process()`, gives
/// none.
#[doc(hidden)]
pub fn carried_names(program: &Program) -> impl Fn(&str) -> BTreeSet<String> + '_ {
    let passing_on = std::cell::OnceCell::new();
    move |source| {
        let streams = passing_on.get_or_init(|| passing_on_their_events(program));
        let mut names = BTreeSet::new();
        let mut seen = BTreeSet::new();
        let mut todo = vec![source];
        while let Some(stream) = todo.pop() {
            if let Some(PassedOn { own, reads }) = streams.get(stream) {
                if seen.insert(stream) {
                    names.extend(own.iter().cloned());
                    todo.extend(reads.iter().copied());
                }
            }
        }
        names
    }
}

/// What a stream that makes no event of its own gives.
struct PassedOn<'a> {
    /// The names its own matches give fields under: a join's sources, a
    /// sequence's steps.
    own: Vec<String>,
    /// What it reads, whose events have their own names in what it gives.
    reads: Vec<&'a str>,
}

/// The streams of `program` that make no event of their own, by name.
fn passing_on_their_events(program: &Program) -> BTreeMap<&str, PassedOn<'_>> {
    let reads = Reads::of(program);
    let source_of = |name: &str| reads.get(name);
    let makes_events = |op: &StreamOp| matches!(naming(op), Naming::Gives | Naming::Unknown);
    let mut streams = BTreeMap::new();
    for stmt in &program.statements {
        let Stmt::StreamDecl {
            name, source, ops, ..
        } = &stmt.node
        else {
            continue;
        };
        if ops.iter().any(makes_events) {
            continue;
        }
        let steps = super::names::step_names(program, source, ops);
        let mut own: Vec<String> = steps.into_iter().map(str::to_string).collect();
        let reads = match source {
            StreamSource::Join(clauses) => {
                own.extend(clauses.iter().map(|c| c.source.clone()));
                own.extend(second_names(clauses, &source_of).into_iter().flatten());
                clauses.iter().map(|c| c.source.as_str()).collect()
            }
            StreamSource::Merge(branches) => branches.iter().map(|b| b.source.as_str()).collect(),
            _ => one_read(source, ops).into_iter().collect(),
        };
        streams.insert(name.as_str(), PassedOn { own, reads });
    }
    streams
}

/// The terms of `e` joined by `and`.
fn conjuncts<'a>(e: &'a Expr, out: &mut Vec<&'a Expr>) {
    match e {
        Expr::Binary {
            op: BinOp::And,
            left,
            right,
        } => {
            conjuncts(left, out);
            conjuncts(right, out);
        }
        _ => out.push(e),
    }
}

/// `Source.field`, as `(source, field)`.
fn field_of(e: &Expr) -> Option<(&str, &str)> {
    match e {
        Expr::Member { expr, member } => match expr.as_ref() {
            Expr::Ident(source) => Some((source.as_str(), member.as_str())),
            _ => None,
        },
        _ => None,
    }
}

/// Why `term` keys nothing. For an equality with a path inside a field,
/// `Auth.source.ip == Flow.source.ip`, the hint writes the stream that gives
/// what the path reads a name of its own.
fn not_an_equality(
    term: &Expr,
    clauses: &[JoinClause],
    reads: &[Option<Read>],
    taken: &dyn Fn(&str) -> bool,
) -> Refused {
    let refused = Refused::new(format!(
        "`{}` in `.on()` is not an equality between a field of two sources",
        super::args::render(term)
    ));
    let Expr::Binary {
        op: BinOp::Eq,
        left,
        right,
    } = term
    else {
        return refused;
    };
    let (mut streams, mut sources, mut named) = (Vec::new(), Vec::new(), Vec::new());
    let mut key = |side: &Expr| -> Option<String> {
        if field_of(side).is_some() {
            return Some(super::args::render(side));
        }
        let (root, path) = path_of(side)?;
        let source = &clauses[source(clauses, reads, root).ok()?].source;
        let Expr::Member { member: field, .. } = side else {
            return None;
        };
        let mut capital = field.chars();
        let capital: String = capital
            .next()
            .into_iter()
            .flat_map(char::to_uppercase)
            .chain(capital)
            .filter(|c| c.is_alphanumeric())
            .collect();
        let stream = free_name(&format!("{source}{capital}"), taken);
        let field = super::args::render(&Expr::Ident(field.clone()));
        streams.push(format!(
            "`stream {stream} = {source}.emit({field}: {}, ...)`",
            super::args::render(&path)
        ));
        sources.push(format!("`{source}`"));
        named.push(format!("`{stream}`"));
        Some(format!("{stream}.{field}"))
    };
    let (Some(left), Some(right)) = (key(left), key(right)) else {
        return refused;
    };
    if streams.is_empty() {
        return refused;
    }
    Refused {
        message: refused.message,
        hint: format!(
            "a key is a field of its event, not a path inside one. Above the join, write {}, with \
             the other fields the join reads, and join {} in place of {}: `.on({left} == {right})`",
            streams.join(" and "),
            named.join(" and "),
            sources.join(" and ")
        ),
    }
}

/// A path inside a field of a source, `Auth.source.ip`: the source, and the
/// path as the source's own event reads it, `source.ip`.
fn path_of(e: &Expr) -> Option<(&str, Expr)> {
    let Expr::Member { expr, member } = e else {
        return None;
    };
    if let Some((root, field)) = field_of(expr) {
        let inside = Expr::Member {
            expr: Box::new(Expr::Ident(field.to_string())),
            member: member.clone(),
        };
        return Some((root, inside));
    }
    let (root, path) = path_of(expr)?;
    let inside = Expr::Member {
        expr: Box::new(path),
        member: member.clone(),
    };
    Some((root, inside))
}

/// The clause `name` refers to: the source `join(...)` names, or the one
/// source that reads `name`.
fn source(clauses: &[JoinClause], reads: &[Option<Read>], name: &str) -> Result<usize, Refused> {
    if let Some(i) = clauses.iter().position(|c| c.source == name) {
        return Ok(i);
    }
    let reading: Vec<usize> = (0..clauses.len())
        .filter(|&i| reads[i].as_ref().is_some_and(|read| read.reads == name))
        .collect();
    match reading.as_slice() {
        [i] => Ok(*i),
        [] => Err(Refused::new(format!(
            "`{name}` in `.on()` is not a source of this join"
        ))),
        _ => Err(Refused::new(format!(
            "`{name}` in `.on()` could be {}: name the source as `join(...)` does",
            reading
                .iter()
                .map(|&i| format!("`{}`", clauses[i].source))
                .collect::<Vec<_>>()
                .join(" or ")
        ))),
    }
}

fn root(group: &mut [usize], mut i: usize) -> usize {
    while group[i] != i {
        group[i] = group[group[i]];
        i = group[i];
    }
    i
}
