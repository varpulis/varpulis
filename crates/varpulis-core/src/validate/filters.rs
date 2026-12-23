//! The streams that only filter, and what a step that names one reads.
//!
//! A stream that does nothing but filter gives the events of its source that
//! its conditions let through, as they come. A step that names it reads the
//! events of that source, through those conditions: the source of a
//! sequence, a `->` step, a step of a `sequence()` or of a named pattern, and
//! a `.not()`, wherever the stream is declared. An event is then one event of
//! the pattern, whichever of its steps name the type and whichever a stream
//! that filters it, and no two steps of a match take the same one.
//!
//! A stream that makes the results it gives, with a `float` of its own
//! `event` that its source does not hold, does more: a step that names it
//! reads those results.
//!
//! The engine compiles its steps from it and the validator reads them here,
//! so the two follow one rule. A program is read once ([`Filters::of`]).

use std::collections::{HashMap, HashSet};

use crate::ast::{Expr, Program, Stmt, StreamOp, StreamSource};
use crate::floats::Floats;

/// A stream that only filters.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Filter<'p> {
    /// Its name.
    pub stream: &'p str,
    /// Its place among the streams of the program, in the order they are
    /// declared: the number a step asks it by.
    pub place: usize,
    /// What its source names: an event type, or a stream.
    pub source: &'p str,
    /// The alias of its source, which its conditions may read the event by.
    pub alias: Option<&'p str>,
    /// Its conditions, in order: the `where` of its source, then each
    /// `.where()`.
    pub conditions: Vec<&'p Expr>,
    /// Its `.watermark()` and its `.allowed_lateness()`: how late its events
    /// may come.
    pub settings: Vec<&'p StreamOp>,
    /// Its `.print()`, `.log()`, `.alert()` and `.to()`: each does its work
    /// on the events that reach it, which go on as they came.
    pub passes_on: Vec<&'p StreamOp>,
}

impl<'p> Filter<'p> {
    /// The stream `stream`, by its source and its operators, if it only
    /// filters. A stream that reads one of the program's `patterns` runs it.
    fn read(
        (place, stream): (usize, &'p str),
        source: &'p StreamSource,
        ops: &'p [StreamOp],
        patterns: &HashSet<&str>,
    ) -> Option<Self> {
        let (source, alias, condition) = match source {
            StreamSource::Ident(name) if patterns.contains(name.as_str()) => return None,
            StreamSource::Ident(name)
            | StreamSource::FromConnector {
                event_type: name, ..
            } => (name, None, None),
            StreamSource::IdentWithAlias { name, alias } => (name, Some(alias.as_str()), None),
            StreamSource::IdentWithFilterAndAlias {
                name,
                filter,
                alias,
            } => (name, alias.as_deref(), Some(filter)),
            StreamSource::AllWithAlias { .. }
            | StreamSource::Merge(_)
            | StreamSource::Join(_)
            | StreamSource::Sequence(_)
            | StreamSource::Timer(_) => return None,
        };
        let mut filter = Self {
            stream,
            place,
            source,
            alias,
            conditions: condition.into_iter().collect(),
            settings: Vec::new(),
            passes_on: Vec::new(),
        };
        for op in ops {
            match op {
                StreamOp::Where(condition) => filter.conditions.push(condition),
                StreamOp::Watermark(_) | StreamOp::AllowedLateness(_) => filter.settings.push(op),
                StreamOp::Print(_)
                | StreamOp::Log(_)
                | StreamOp::Alert(_)
                | StreamOp::To { .. } => filter.passes_on.push(op),
                // A key is read by a window, an aggregate or a sequence
                // after it, and each of those does more than filter.
                StreamOp::PartitionBy(_) | StreamOp::Context(_) => {}
                _ => return None,
            }
        }
        Some(filter)
    }

    /// Its `.allowed_lateness()`, if it has one.
    pub fn allows_lateness(&self) -> bool {
        let mut settings = self.settings.iter();
        settings.any(|op| matches!(op, StreamOp::AllowedLateness(_)))
    }

    /// Whether it makes the results it gives other streams, with the `float`s
    /// that its `event` declares. One with a condition at most passes on the
    /// events of its source.
    fn makes_results(&self) -> bool {
        self.conditions.len() > 1 || !self.passes_on.is_empty()
    }
}

/// The streams of a program that only filter.
#[derive(Debug, Clone, Default)]
pub struct Filters<'p> {
    filters: HashMap<&'p str, Filter<'p>>,
    /// What each of them reads at the end of the chain of such streams
    /// above it.
    ends: HashMap<&'p str, &'p str>,
}

impl<'p> Filters<'p> {
    /// Those of `program`, whose events hold `floats`.
    pub fn of(program: &'p Program, floats: &Floats) -> Self {
        let statements = || program.statements.iter().map(|stmt| &stmt.node);
        let patterns: HashSet<&str> = statements()
            .filter_map(|stmt| match stmt {
                Stmt::PatternDecl { name, .. } => Some(name.as_str()),
                _ => None,
            })
            .collect();
        let streams = statements().filter_map(|stmt| match stmt {
            Stmt::StreamDecl {
                name, source, ops, ..
            } => Some((name.as_str(), source, ops)),
            _ => None,
        });
        let mut filters = HashMap::new();
        for (place, (name, source, ops)) in streams.enumerate() {
            if let Some(filter) = Filter::read((place, name), source, ops, &patterns) {
                // A name is declared once (E002).
                filters.entry(name).or_insert(filter);
            }
        }
        // Each stream on the way up reads the end of the way too, or that of
        // the first above it that does more.
        let mut ends: HashMap<&str, &str> = HashMap::with_capacity(filters.len());
        let mut do_more: HashSet<&str> = HashSet::new();
        for &start in filters.keys() {
            let (mut at, mut met) = (start, HashSet::new());
            let mut way: Vec<&str> = Vec::new();
            let mut end = loop {
                match (ends.get(at), filters.get(at)) {
                    (Some(&end), _) => break end,
                    (None, None) => break at,
                    (None, Some(filter)) if met.insert(at) => {
                        way.push(at);
                        at = filter.source;
                    }
                    // A circle, which no program loads with (E042): it has no
                    // end, and each of its streams stands for itself.
                    (None, Some(_)) => {
                        let first = way.iter().position(|stream| *stream == at);
                        let circle = way.split_off(first.unwrap_or_default());
                        ends.extend(circle.into_iter().map(|stream| (stream, stream)));
                        break at;
                    }
                }
            };
            for stream in way.into_iter().rev() {
                if filters[stream].makes_results() && !floats.are_held(stream, end) {
                    do_more.insert(stream);
                    end = stream;
                }
                ends.insert(stream, end);
            }
        }
        filters.retain(|stream, _| !do_more.contains(stream));
        Self { filters, ends }
    }

    /// The stream `name`, if it only filters.
    pub fn get(&self, name: &str) -> Option<&Filter<'p>> {
        self.filters.get(name)
    }

    /// Each of them, in no order.
    pub fn iter(&self) -> impl Iterator<Item = &Filter<'p>> {
        self.filters.values()
    }

    /// Whether the streams that a step naming `name` reads its source through
    /// may keep an event of it from the step: one has a condition, or the
    /// first, which alone reads what comes in, an `.allowed_lateness()`.
    pub fn may_refuse(&self, name: &str) -> bool {
        let way = self.way(name);
        way.first().is_some_and(|first| first.allows_lateness())
            || way.iter().any(|filter| !filter.conditions.is_empty())
    }

    /// What a step that names `name` reads: the event type at the end of the
    /// chain of streams that only filter, or the first stream up that chain
    /// that does more. `name` itself when it is no such stream.
    pub fn source<'n>(&self, name: &'n str) -> &'n str
    where
        'p: 'n,
    {
        self.ends.get(name).copied().unwrap_or(name)
    }

    /// The streams a step that names `name` reads its source through, from
    /// the one that reads that source to `name`: an event goes through their
    /// conditions in this order. None when `name` is no stream that only
    /// filters.
    pub fn way(&self, name: &str) -> Vec<&Filter<'p>> {
        let mut way: Vec<&Filter<'p>> = Vec::new();
        let mut at = self.filters.get(name);
        while let Some(filter) = at.filter(|_| way.len() < self.filters.len()) {
            way.push(filter);
            at = self.filters.get(filter.source);
        }
        way.reverse();
        way
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::{BinOp, Field, NamedArg};
    use crate::span::Spanned;
    use crate::types::Type;

    fn ident(name: &str) -> StreamSource {
        StreamSource::Ident(name.to_string())
    }

    fn above(v: i64) -> StreamOp {
        StreamOp::Where(Expr::Binary {
            op: BinOp::Gt,
            left: Box::new(Expr::Ident("v".to_string())),
            right: Box::new(Expr::Int(v)),
        })
    }

    fn program(streams: Vec<(&str, StreamSource, Vec<StreamOp>)>) -> Program {
        let statements = streams.into_iter().map(|(name, source, ops)| {
            Spanned::dummy(Stmt::StreamDecl {
                name: name.to_string(),
                type_annotation: None,
                source,
                ops,
                op_spans: Vec::new(),
            })
        });
        Program {
            statements: statements.collect(),
        }
    }

    fn shown(filters: &Filters<'_>, name: &str) -> (String, Vec<String>) {
        let way = filters.way(name);
        let conditions = way.iter().flat_map(|filter| &filter.conditions);
        (
            filters.source(name).to_string(),
            conditions
                .map(|c| crate::validate::args::render(c))
                .collect(),
        )
    }

    /// A chain gives its source and every condition on the way, in the order
    /// an event meets them, wherever each stream is declared.
    #[test]
    fn a_chain_reads_its_source_through_each_condition_in_order() {
        let hold = StreamOp::Watermark(vec![NamedArg {
            name: "out_of_order".to_string(),
            value: Expr::Duration(1),
        }]);
        let program = program(vec![
            (
                "Top",
                ident("Mid"),
                vec![above(7), StreamOp::Print(vec![]), above(8)],
            ),
            ("Mid", ident("Low"), vec![hold]),
            ("Low", ident("B"), vec![above(1), above(2)]),
        ]);
        let filters = Filters::of(&program, &Floats::default());
        let conditions = ["v > 1", "v > 2", "v > 7", "v > 8"].map(String::from);
        assert_eq!(shown(&filters, "Top"), ("B".into(), conditions.to_vec()));
        assert_eq!(filters.source("Mid"), "B");
        assert_eq!(filters.source("B"), "B");
        assert!(filters.way("B").is_empty());
        assert_eq!(filters.get("Mid").map(|f| f.settings.len()), Some(1));
        assert_eq!(filters.get("Top").map(|f| f.passes_on.len()), Some(1));
    }

    /// A chain ends at the first stream that does more than filter.
    #[test]
    fn a_stream_that_does_more_ends_the_chain() {
        let program = program(vec![
            (
                "Totals",
                ident("B"),
                vec![above(1), StreamOp::Limit(Expr::Int(1))],
            ),
            ("High", ident("Totals"), vec![above(3)]),
        ]);
        let filters = Filters::of(&program, &Floats::default());
        assert!(filters.get("Totals").is_none());
        assert_eq!(
            shown(&filters, "High"),
            ("Totals".into(), vec!["v > 3".into()])
        );
    }

    /// A stream that makes its results with a `float` that its source does not
    /// hold does more than filter, whichever stream of the chain it is. One
    /// that passes the events of its source on filters, whatever its `event`
    /// declares: a check refuses it (E024).
    #[test]
    fn a_stream_that_gives_a_float_of_its_own_ends_the_chain() {
        let twice = || vec![above(1), above(2)];
        let mut program = program(vec![
            ("Top", ident("Mid"), vec![above(9)]),
            ("Mid", ident("Low"), twice()),
            ("Low", ident("B"), twice()),
            ("Plain", ident("B"), vec![above(1)]),
        ]);
        let source = |program: &Program| {
            let mut floats = Floats::default();
            floats.add(program);
            let filters = Filters::of(program, &floats);
            ["Top", "Mid", "Low", "Plain"].map(|name| filters.source(name).to_string())
        };
        let declare = |program: &mut Program, name: &str, ty: Type| {
            program.statements.push(Spanned::dummy(Stmt::EventDecl {
                name: name.to_string(),
                extends: None,
                fields: vec![Field {
                    name: "v".to_string(),
                    ty,
                    optional: false,
                }],
            }));
        };
        assert_eq!(source(&program), ["B"; 4]);
        declare(&mut program, "Mid", Type::Int);
        declare(&mut program, "Plain", Type::Float);
        assert_eq!(source(&program), ["B"; 4]);
        declare(&mut program, "Low", Type::Float);
        assert_eq!(source(&program), ["Low", "Low", "Low", "B"]);
        declare(&mut program, "B", Type::Float);
        assert_eq!(source(&program), ["B"; 4]);
    }

    /// Streams in a circle, which the load refuses, are read once each.
    #[test]
    fn a_circle_ends() {
        let program = program(vec![
            ("P", ident("Q"), vec![]),
            ("Q", ident("P"), vec![]),
            ("R", ident("P"), vec![above(1)]),
        ]);
        let filters = Filters::of(&program, &Floats::default());
        assert!(filters.way("R").len() <= 3);
        assert!(["P", "Q"].contains(&filters.source("R")));
    }
}
