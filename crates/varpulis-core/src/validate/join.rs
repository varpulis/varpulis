//! A join's sources and its `.on()`, as the engine reads them.
//!
//! The engine keys each source of a join by one field, and matches an event
//! with the latest event of each other source whose key is equal. So it reads
//! an `.on()` as equalities between a field of one source and a field of
//! another, `L.f == R.g`, joined by `and`, in which each source appears with
//! one field and every source is linked to the others: `A.k == B.k and
//! B.k == C.k` keys three sources by `k`.
//!
//! Anything else was dropped without a word (H33, H34): a second field of a
//! source replaced the first, an `or`, a comparison or a constant were not
//! read, a join with no `.on()` was keyed by a field named `symbol`, and a
//! source left with no key was keyed by the first of `symbol`, `key`, `id`,
//! `user_id` and `order_id` its event carried. The name of an inline clause,
//! `stream Left = LeftEvent` inside `join(...)`, was never read, so `Left.key`
//! keyed nothing and `Left.n` had no value. Two sources that read the same
//! event type with no operator were given its events by the engine one way
//! only, to the last of them, so the join never matched. Each is refused at
//! load (E016), by `check` and by the engine, which share [`keys`]. So is an
//! outer join of more than two sources ([`sides`]).

use std::fmt::Write as _;

use crate::ast::{BinOp, Expr, JoinClause, JoinType, Stmt, StreamOp, StreamSource};
use crate::span::Spanned;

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
    /// What the engine would not read.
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

/// A source of a join that is a stream declared above the join, as the
/// engine sees it when it loads the join.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Read {
    /// The event type or stream it reads, which an `.on()` may name it by:
    /// `LeftEvent.key` for `stream L = LeftEvent`.
    pub reads: String,
    /// Whether it has no operator. The engine then gives the join the
    /// events it reads directly, by their type; a stream with operators
    /// gives the join its own results, by its name.
    pub plain: bool,
}

/// Whether the join `stream` has the sources its type takes.
///
/// An inner join takes any number, and an outer one two: it keeps the events
/// of a side the other has none for. A third source is joined to the result
/// of the first two, so that each part comes out when it arrives.
///
/// # Errors
///
/// [`Refused`] for an outer join of more, with the streams to write.
pub fn sides(stream: &str, clauses: &[JoinClause]) -> Result<(), Refused> {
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
    let first = format!("{a}{b}");
    let (second, rest) = if more.is_empty() {
        (stream.to_string(), String::new())
    } else {
        let more = more.join("`, `");
        (
            format!("{first}{c}"),
            format!(", then join `{more}` to that result in turn"),
        )
    };
    Err(Refused {
        message: "an outer join has two sources: join the third to the result".to_string(),
        hint: format!(
            "write `stream {first} = {kind}({a}, {b})...`, then `stream {second} = \
             {kind}({first}, {c})...`{rest}"
        ),
    })
}

/// The field each source of a join is keyed by, in the order of `clauses`:
/// `(source, field)`, a source named as `join(...)` names it.
///
/// `source_of` says what a source is, when it is a stream declared above
/// the join, and `None` for any other name: an event type, or a stream
/// declared below, whose results reach the join by its name.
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
    let reads: Vec<Option<Read>> = clauses.iter().map(|c| source_of(&c.source)).collect();
    // What the engine routes to each source: the events of the type a plain
    // stream reads, or else those named as the source is.
    let routed = |i: usize| match &reads[i] {
        Some(Read { reads, plain: true }) => reads.as_str(),
        _ => clauses[i].source.as_str(),
    };
    for i in 0..clauses.len() {
        if let Some(j) = (0..i).find(|&j| routed(j) == routed(i)) {
            let read = routed(i);
            let message = if clauses[j].source == clauses[i].source {
                format!(
                    "`{read}` is joined with itself: the engine gives each of its events to one \
                     side only, so the join never matched"
                )
            } else {
                format!(
                    "`{}` and `{}` both read `{read}` events with no operator: the engine gives \
                     each of these events to one of them only, so the join never matched",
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
                    "`stream {} = {}` inside a join: the engine does not read the name `{}`, so \
                     `{}.field` has no value",
                    clause.name, clause.source, clause.name, clause.name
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
                    "`{}.on({})`: the engine does not read a join clause's own `.on()`",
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
            "a join with no `.on()`: the engine keyed it by a field named `symbol`".to_string(),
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
        let (left, right) = match term {
            Expr::Binary {
                op: BinOp::Eq,
                left,
                right,
            } => match (field_of(left), field_of(right)) {
                (Some(l), Some(r)) => (l, r),
                _ => return Err(not_an_equality(term)),
            },
            _ => return Err(not_an_equality(term)),
        };
        let a = source(clauses, &reads, left.0)?;
        let b = source(clauses, &reads, right.0)?;
        if a == b {
            return Err(Refused::new(format!(
                "`{}`: both sides are fields of `{}`; the engine matches one source with another",
                super::args::render(term),
                clauses[a].source
            )));
        }
        for (i, field) in [(a, left.1), (b, right.1)] {
            match key[i] {
                Some(other) if other != field => {
                    return Err(Refused {
                        message: format!(
                            "`{}` is keyed by two fields, `{other}` and `{field}`: the engine \
                             keeps one key for each source, and the last one written replaced \
                             the other",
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
            "`{}` has no key in `.on()`: the engine guessed one from the fields its event carries",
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
             between them: the engine would match them all on one value, which is stricter than \
             written"
        )));
    }
    Ok(clauses
        .iter()
        .zip(key)
        .map(|(clause, field)| (clause.source.clone(), field.unwrap_or_default().to_string()))
        .collect())
}

/// The second name of each source of a join, in the order of `clauses`.
///
/// It is the event type or stream the source's stream reads, where `.on()`
/// takes that name for this source alone: `Payment` for `Payments` in
/// `stream Payments = Payment.where(...)`, unless a source is named
/// `Payment` or another source reads `Payment` too.
///
/// A join's result gives each source's fields under this name as under
/// the source's own: `.on(Order.id == Payment.order_id)` keyed `Payments`,
/// and `Payment.amount` gave nothing in the result when the stream had an
/// operator (J1).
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
/// [`second_names`] alone. A source with no operator also gave them under
/// the event type it reads, a name `.on()` refused when another source
/// read that type (R1 of the recheck of #334).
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

/// The stream `name` among `declared`, the statements above a join, as
/// [`keys`] takes it.
///
/// `None` when none of them declares a stream `name`, or when it reads a
/// join, a merge or a timer, which an `.on()` names by the stream alone and
/// which the engine routes by its name; and when `is_pattern` says that
/// what it reads is a named pattern, which the engine names by its first
/// event type.
pub fn declared_read(
    declared: &[Spanned<Stmt>],
    name: &str,
    is_pattern: &dyn Fn(&str) -> bool,
) -> Option<Read> {
    let (source, ops) = declared.iter().find_map(|stmt| match &stmt.node {
        Stmt::StreamDecl {
            name: declared,
            source,
            ops,
            ..
        } if declared == name => Some((source, ops)),
        _ => None,
    })?;
    let reads = match source {
        StreamSource::Ident(read) if is_pattern(read) => return None,
        StreamSource::Ident(read)
        | StreamSource::IdentWithAlias { name: read, .. }
        | StreamSource::IdentWithFilterAndAlias { name: read, .. }
        | StreamSource::AllWithAlias { name: read, .. }
        | StreamSource::FromConnector {
            event_type: read, ..
        } => read.as_str(),
        StreamSource::Sequence(decl) => decl.steps.first()?.event_type.as_str(),
        StreamSource::Merge(_) | StreamSource::Join(_) | StreamSource::Timer(_) => return None,
    };
    // The engine compiles these to no operator of the stream: a context,
    // event-time settings, `.on()`, which only a join reads, and
    // `.partition_by()`, which only a window, an aggregate or a sequence
    // after it reads. A filter in the source, `Order where x > 1`, and a
    // closure are operators.
    let plain = !matches!(
        source,
        StreamSource::IdentWithFilterAndAlias { .. }
            | StreamSource::AllWithAlias { .. }
            | StreamSource::Sequence(_)
    ) && ops.iter().all(|op| {
        matches!(
            op,
            StreamOp::Context(_)
                | StreamOp::Watermark(_)
                | StreamOp::AllowedLateness(_)
                | StreamOp::On(_)
                | StreamOp::PartitionBy(_)
        )
    });
    Some(Read {
        reads: reads.to_string(),
        plain,
    })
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

fn not_an_equality(term: &Expr) -> Refused {
    Refused::new(format!(
        "`{}` in `.on()` is not an equality between a field of two sources: the engine did not \
         read it",
        super::args::render(term)
    ))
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
