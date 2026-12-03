//! ZDD-Kleene: Compact Kleene capture using ZDD

use std::sync::Arc;

use rustc_hash::FxHashMap;
use varpulis_zdd::{ZddArena, ZddHandle};

use super::types::{
    Predicate, SharedEvent, StackEntry, MAX_ENUMERATION_RESULTS, MAX_KLEENE_EVENTS,
};
use crate::clock::Timestamp;

/// Compact representation of Kleene captures using Zero-suppressed Decision Diagrams.
///
/// Instead of creating O(2^n) runs for n Kleene events, we use a single ZDD that
/// compactly represents all valid combinations. This reduces memory from O(2^n)
/// to O(n) nodes while preserving the ability to enumerate all combinations.
///
/// Uses ZddArena for efficient operations:
/// - No table cloning during product_with_optional
/// - Persistent operation caches
/// - Cached counts
#[derive(Debug, Clone)]
pub struct KleeneCapture {
    /// Arena for ZDD operations (provides shared table + caches)
    arena: ZddArena,
    /// Handle to the current ZDD representing all valid event combinations
    handle: ZddHandle,
    /// Events captured during Kleene matching, indexed by ZDD variable
    pub events: Vec<SharedEvent>,
    /// Aliases for captured events (parallel to events vector)
    aliases: Vec<Option<String>>,
    /// Next variable index to assign
    pub(crate) next_var: u32,
    /// SIGMOD 2014: Deferred predicate for postponed evaluation during enumeration
    pub deferred_predicate: Option<Predicate>,
    /// PERF: When true, ZDD operations are needed (inconsistent predicate).
    /// When false, we skip expensive `product_with_optional` calls.
    pub(crate) needs_zdd: bool,
    /// How many events matched this closure but were dropped because the
    /// capture had already reached [`KleeneLimits::max_events`].
    ///
    /// The cap itself is a defensible engineering bound — with n events the ZDD
    /// enumerates up to 2^n - 1 combinations, so 20 is ~1 M and 30 is ~1 B. What
    /// was not defensible was dropping the 21st event and every one after it
    /// with no push, no log, no metric and no mark on the emitted match: a rule
    /// that says "3, 15, or 1000 failures, identically" quietly plateaued at 21
    /// and the alert never said so.
    pub(crate) truncated: u32,
}

impl KleeneCapture {
    /// Create a new empty Kleene capture.
    /// Starts with {∅} - the empty combination is always valid initially.
    pub fn new() -> Self {
        let arena = ZddArena::new();
        let handle = arena.base(); // {∅}
        Self {
            arena,
            handle,
            events: Vec::new(),
            aliases: Vec::new(),
            next_var: 0,
            deferred_predicate: None,
            needs_zdd: false,
            truncated: 0,
        }
    }

    /// How many events the closure dropped past its cap, which the match
    /// carries as `_kleene_truncated`.
    pub fn truncated(&self) -> u32 {
        self.truncated
    }

    /// The capture with `n` events dropped past its cap, as a checkpoint kept
    /// it.
    pub fn with_truncated(mut self, n: u32) -> Self {
        self.truncated = n;
        self
    }

    /// Extend with a new optional event.
    /// Each existing combination can now include or exclude this event.
    /// Complexity: O(|ZDD nodes|) instead of O(2^n) for naive approach.
    pub fn extend(&mut self, event: SharedEvent, alias: Option<String>) {
        let var = self.next_var;
        self.next_var += 1;

        self.events.push(event);
        self.aliases.push(alias);

        // S × {∅, {var}} = S ∪ {s ∪ {var} | s ∈ S}
        self.handle = self.arena.product_with_optional(self.handle, var);
    }

    /// PERF: Lightweight extend that only appends to vectors — no ZDD operation.
    /// Used when `needs_zdd` is false (no deferred/postponed predicate),
    /// because `complete_run()` returns a single MatchResult without enumerating.
    #[inline]
    pub fn extend_simple(&mut self, event: SharedEvent, alias: Option<String>) {
        self.next_var += 1;
        self.events.push(event);
        self.aliases.push(alias);
    }

    /// Number of valid combinations (computed in O(|nodes|), not O(2^n))
    pub fn combination_count(&mut self) -> usize {
        self.arena.count(self.handle)
    }

    /// The alias of each captured event, in the order of [`Self::events`]:
    /// the closure that took it. Every closure has one, its own or the one
    /// the engine gives a closure written without.
    pub(crate) fn aliases(&self) -> &[Option<String>] {
        &self.aliases
    }

    /// Number of events captured
    pub fn event_count(&self) -> usize {
        self.events.len()
    }

    /// Number of ZDD nodes (for metrics)
    pub fn node_count(&self) -> usize {
        self.arena.node_count()
    }

    /// Check if this capture is empty (no events yet, only {∅})
    pub fn is_empty(&self) -> bool {
        self.events.is_empty()
    }

    /// Iterate over all valid combinations, producing StackEntry vectors.
    /// Each combination represents one valid Kleene match sequence.
    pub fn iter_combinations(&self) -> impl Iterator<Item = Vec<StackEntry>> + '_ {
        self.arena.iter(self.handle).map(move |indices| {
            indices
                .into_iter()
                .map(|idx| {
                    let idx = idx as usize;
                    StackEntry {
                        event: Arc::clone(&self.events[idx]),
                        alias: self.aliases[idx].clone(),
                        timestamp: Timestamp::now(),
                    }
                })
                .collect()
        })
    }

    /// Get captured events for a single combination (by index set)
    pub fn get_combination_captured(&self, indices: &[u32]) -> FxHashMap<String, SharedEvent> {
        let mut captured = FxHashMap::default();
        for &idx in indices {
            let idx = idx as usize;
            if let Some(ref alias) = self.aliases[idx] {
                captured.insert(alias.clone(), Arc::clone(&self.events[idx]));
            }
        }
        captured
    }
}

impl Default for KleeneCapture {
    fn default() -> Self {
        Self::new()
    }
}

/// Configurable limits for Kleene closure accumulation and enumeration.
#[derive(Debug, Clone, Copy)]
pub(crate) struct KleeneLimits {
    pub(crate) max_events: u32,
    pub(crate) max_results: usize,
}

impl Default for KleeneLimits {
    fn default() -> Self {
        Self {
            max_events: MAX_KLEENE_EVENTS,
            max_results: MAX_ENUMERATION_RESULTS,
        }
    }
}
