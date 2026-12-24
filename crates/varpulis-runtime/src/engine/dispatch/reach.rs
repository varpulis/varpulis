//! How far back the events go that a program can still need.

use chrono::Duration;
use rustc_hash::FxHashMap;

use super::super::types::{RuntimeOp, RuntimeSource, StreamDefinition};
use super::super::Engine;

impl Engine {
    /// How far before the clock of the type furthest behind the events can be
    /// that what the program gives next depends on: fed those again, in the
    /// order they came, an engine that holds nothing goes on as this one.
    ///
    /// A pattern needs them for its `within`, a join for its window and an
    /// outer join for twice that, each with what its `.watermark()` holds it
    /// back, and a stream that reads others for its own on top of theirs.
    /// `None` when no length is enough: a window opens where the one before it
    /// ended, and a `timer()` fires so long after its last fire, back to the
    /// first of all; a pattern has reasons of its own
    /// ([`SaseEngine::reach`](crate::sase::SaseEngine::reach)).
    pub fn reach(&self) -> Option<Duration> {
        let graph = self.graph();
        let mut reaches: FxHashMap<&str, Duration> = FxHashMap::default();
        for name in self.upstream_first() {
            let inputs = graph.inputs.get(name).into_iter().flatten();
            let above = inputs.map(|input| {
                let makers = graph.makers.get(input).into_iter().flatten();
                let made = makers.filter_map(|maker| reaches.get(maker)).max();
                made.copied().unwrap_or_default() + graph.steps_behind(name, input)
            });
            let above = above.max().unwrap_or_default();
            reaches.insert(name, above + self.own_reach(&self.streams[name])?);
        }
        Some(reaches.into_values().max().unwrap_or_default())
    }

    /// [`Self::reach`] for what `stream` keeps itself.
    fn own_reach(&self, stream: &StreamDefinition) -> Option<Duration> {
        // It holds its sources back by itself, and its `.window()` op keeps
        // nothing.
        if let Some(join) = &stream.join_buffer {
            // An outer join gives alone an event that nothing matched: the
            // one that did can be a window before it.
            let matched = if join.is_outer() {
                join.window()
            } else {
                Duration::zero()
            };
            return Some(join.reach() + matched);
        }
        let timer = matches!(stream.source, RuntimeSource::Timer(_));
        if timer || stream.operations.iter().any(RuntimeOp::keeps) {
            return None;
        }
        let behind = self.window_out_of_order.get(&stream.name);
        let within = match &stream.sase_engine {
            Some(pattern) => Duration::from_std(pattern.reach()?).ok()?,
            None => Duration::zero(),
        };
        Some(within + behind.copied().unwrap_or_default())
    }
}
