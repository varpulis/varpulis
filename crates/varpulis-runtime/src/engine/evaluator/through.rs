//! What the streams that only filter answer to the steps that read their
//! source through them (`varpulis_core::validate::filters`).
//!
//! Such a step takes the events of that source, and asks the stream it names
//! whether it lets each of them through
//! ([`varpulis_sase::Predicate::LetThrough`]). The answer is what the stream
//! does with the event: it lets one through that the stream above it on the
//! way lets through, that is not too late for its `.allowed_lateness()`, and
//! for which each of its conditions holds. They are the conditions the stream
//! runs, and it reads them here as there: in its own names, on the event as
//! the stream above gives it, whose type is that stream's name.
//!
//! An event is at hand while the streams of its type read it
//! ([`Through::at_hand`]). The first step to ask has the answer worked out,
//! and each step of every rule after it finds it there. The stream runs too,
//! and counts what its conditions leave out.

use std::sync::atomic::Ordering::Relaxed;
use std::sync::atomic::{AtomicU64, AtomicUsize};
use std::sync::Arc;

use rustc_hash::FxHashMap;
use smallvec::SmallVec;
use varpulis_core::ast::Expr;
use varpulis_core::event::TYPE_KEY;
use varpulis_core::validate::filters::{Filter, Filters};
use varpulis_core::Event;

use super::{calls_only_builtins, filter_verdict, ran_out, uncounted, CUTS, NO_BINDINGS};
use crate::engine::types::{RuntimeOp, StreamDefinition, UserFunction};
use crate::sequence::SequenceContext;

type Functions = Arc<FxHashMap<String, UserFunction>>;

/// The streams of a program that only filter, each at its place among its
/// streams ([`StreamDefinition::declared`]).
#[derive(Default)]
pub(in crate::engine) struct Through {
    streams: Vec<Option<Stream>>,
    functions: Functions,
    /// Where the event at hand is held. One held elsewhere, by a run that a
    /// snapshot brings back, is none that came: no answer is kept for it, and
    /// it is late for no stream.
    event: AtomicUsize,
    /// How many events have been at hand.
    count: AtomicU64,
}

/// A stream that only filters.
pub(in crate::engine) struct Stream {
    /// Its name.
    pub name: Arc<str>,
    /// The place of the stream it reads, if that one only filters too.
    above: Option<usize>,
    /// The place of the first stream on its way, which reads the source of
    /// the steps that name it.
    first: usize,
    /// The type of the events it reads: the name of its source.
    reads: Arc<str>,
    /// Whether that is not the type of the event at the source, and its
    /// conditions may read it.
    reads_type: bool,
    conditions: Vec<Expr>,
    context: SequenceContext<'static>,
    /// The last event at hand it answered for, by its number, times two, plus
    /// one when it let it through.
    answer: AtomicU64,
}

impl Stream {
    /// Whether each of its conditions holds for `event`, as at its source.
    fn holds(&self, event: &Event, functions: &FxHashMap<String, UserFunction>) -> bool {
        let given = self.reads_type.then(|| {
            let mut given = event.clone();
            given.event_type = Arc::clone(&self.reads);
            given
        });
        let event = given.as_ref().unwrap_or(event);
        NO_BINDINGS.with(|none| {
            let mut conditions = self.conditions.iter();
            conditions.all(|expr| filter_verdict(expr, event, &self.context, functions, none).0)
        })
    }
}

impl Through {
    /// The `filters` of a program, whose `streams` are compiled.
    pub(in crate::engine) fn new(
        filters: &Filters<'_>,
        streams: &FxHashMap<String, StreamDefinition>,
        functions: Functions,
    ) -> Self {
        let mut through = Self {
            functions,
            ..Self::default()
        };
        through.streams.resize_with(streams.len(), || None);
        for filter in filters.iter() {
            // Each after the one above it.
            let is_new = |filter: &&Filter<'_>| through.stream(filter.place).is_none();
            let above = |filter: &&Filter<'_>| filters.get(filter.source).filter(is_new);
            let way = std::iter::successors(Some(filter).filter(is_new), above);
            let way: Vec<_> = way.take(streams.len()).collect();
            for filter in way.into_iter().rev() {
                through.streams[filter.place] = through.answering(filter, filters, streams);
            }
        }
        through
    }

    /// The stream `filter`, by its conditions as the engine runs them. The
    /// one above it is here already.
    fn answering(
        &self,
        filter: &Filter<'_>,
        filters: &Filters<'_>,
        streams: &FxHashMap<String, StreamDefinition>,
    ) -> Option<Stream> {
        let stream = streams.get(filter.stream)?;
        let conditions = stream.operations.iter().filter_map(|op| match op {
            RuntimeOp::WhereExpr(condition) => Some(condition.clone()),
            _ => None,
        });
        let conditions: Vec<Expr> = conditions.collect();
        let above = filters.get(filter.source).map(|above| above.place);
        // By the name of either type, by `event_type`, or in a function.
        let names = [filter.source, filters.source(filter.stream), TYPE_KEY];
        let may_read_type = |condition: &Expr| {
            let named = names.iter().any(|name| condition.mentions_name(name));
            named || !calls_only_builtins(condition, &self.functions)
        };
        Some(Stream {
            name: filter.stream.into(),
            above,
            first: self.first(above).unwrap_or(filter.place),
            reads: filter.source.into(),
            reads_type: above.is_some() && conditions.iter().any(may_read_type),
            conditions,
            context: stream.context.clone(),
            answer: AtomicU64::new(0),
        })
    }

    /// `event` is at hand from now on, and late for no stream yet.
    pub(in crate::engine) fn at_hand(&self, event: &Event) {
        self.event.store(address(event), Relaxed);
        // One thread at a time runs the engine.
        self.count.store(self.count.load(Relaxed) + 1, Relaxed);
    }

    /// No event is at hand.
    pub(in crate::engine) fn none_at_hand(&self) {
        self.event.store(0, Relaxed);
    }

    /// The event at hand comes too late for the stream at `place`.
    pub(in crate::engine) fn refuse(&self, place: usize) {
        if let Some(stream) = self.stream(place) {
            self.keep(stream, false);
        }
    }

    /// Whether the stream at `place` lets `event` through.
    ///
    /// It counts nothing, but an evaluation cut for want of what the input
    /// event has left: the stream may read the same condition with more.
    pub(super) fn lets_through(&self, place: usize, event: &Event) -> bool {
        let at_hand = self.event.load(Relaxed) == address(event);
        let answered = |stream: &Stream| {
            let answer = stream.answer.load(Relaxed);
            (at_hand && answer >> 1 == self.count.load(Relaxed)).then_some(answer & 1 == 1)
        };
        let mut lets = self.stream(place).is_some();
        let mut asked: SmallVec<[&Stream; 4]> = SmallVec::new();
        for stream in self.way(Some(place)) {
            if let Some(answer) = answered(stream) {
                lets = answer;
                break;
            }
            asked.push(stream);
        }
        for stream in asked.into_iter().rev() {
            if lets {
                let before = ran_out();
                lets = uncounted(|| stream.holds(event, &self.functions));
                if ran_out() != before {
                    CUTS.with(|cuts| cuts.set(cuts.get() + 1));
                }
            }
            if at_hand {
                self.keep(stream, lets);
            }
        }
        lets
    }

    /// The streams an event goes through to a step that names the one at
    /// `place`, from that one up to the first, which reads its source.
    pub(in crate::engine) fn way(&self, place: Option<usize>) -> impl Iterator<Item = &Stream> {
        let at = move |place: Option<usize>| place.and_then(|place| self.stream(place));
        std::iter::successors(at(place), move |stream| at(stream.above))
    }

    /// The name of the stream at `place`, which only filters.
    pub(in crate::engine) fn name(&self, place: usize) -> Option<String> {
        Some(self.stream(place)?.name.to_string())
    }

    /// The place of the first stream on the way to the one at `place`.
    pub(in crate::engine) fn first(&self, place: Option<usize>) -> Option<usize> {
        Some(self.stream(place?)?.first)
    }

    /// The type of the events that the stream at `place` lets through, which
    /// only filters, at their source.
    pub(in crate::engine) fn source(&self, place: usize) -> Option<&str> {
        let first = self.first(Some(place))?;
        Some(&self.stream(first)?.reads)
    }

    fn stream(&self, place: usize) -> Option<&Stream> {
        self.streams.get(place)?.as_ref()
    }

    fn keep(&self, stream: &Stream, lets: bool) {
        let count = self.count.load(Relaxed);
        stream.answer.store((count << 1) | u64::from(lets), Relaxed);
    }
}

/// Where `event` is held.
fn address(event: &Event) -> usize {
    std::ptr::from_ref(event) as usize
}
