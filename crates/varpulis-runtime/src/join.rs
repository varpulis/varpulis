//! Join buffer for correlating events from multiple streams
//!
//! The JoinBuffer maintains events from multiple source streams and correlates
//! them when events with matching join keys arrive within a specified time window.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};

use chrono::{DateTime, Duration, Utc};
use rustc_hash::FxHashMap;
use tracing::{debug, trace};
use varpulis_core::ast::JoinType;
use varpulis_core::{time_range, PartitionKey, Value};

use crate::event::Event;

/// Type alias for timestamped events stored by key value. Two events share
/// a key when `==` calls their key values equal ([`PartitionKey`]).
type KeyedEventBuffer = FxHashMap<PartitionKey, Vec<(DateTime<Utc>, Event)>>;

/// Buffer for join operations - stores events from each source and correlates them
#[derive(Debug)]
pub struct JoinBuffer {
    /// Events by source name, keyed by join key value
    /// Structure: source_name -> (join_key_value -> Vec<(timestamp, event)>)
    buffers: FxHashMap<String, KeyedEventBuffer>,
    /// Names of the source streams being joined
    sources: Vec<String>,
    /// Join key field name for each source (extracted from .on() clause)
    /// Structure: source_name -> field_name
    join_keys: FxHashMap<String, String>,
    /// Window duration for correlation
    window_duration: Duration,
    /// Maximum events to keep per source/key (prevents unbounded growth)
    max_events_per_key: usize,
    /// Expiry queue for O(log n) garbage collection
    /// Contains (expiry_time, source, key) tuples ordered by expiry_time
    expiry_queue: BinaryHeap<Reverse<(DateTime<Utc>, String, PartitionKey)>>,
    /// Last GC time to avoid running on every event
    last_gc: Option<DateTime<Utc>>,
    /// Minimum interval between GC runs (default: 100ms of window duration)
    gc_interval: Duration,
    /// Join type (Inner, Left, Right, Full)
    join_type: JoinType,
    /// Events dropped for want of their join key field, and those a
    /// restore dropped as their field gave no key, nor the text a snapshot
    /// filed them under.
    without_key: u64,
    /// The second name of a source, the event type its stream reads, which
    /// `.on()` also takes for it: the result gives the source's fields under
    /// both ([`varpulis_core::validate::join::second_names`]).
    second_names: FxHashMap<String, String>,
}

impl JoinBuffer {
    /// Create a new JoinBuffer for correlating events from multiple sources
    ///
    /// # Arguments
    /// * `sources` - Names of the source streams to join
    /// * `join_keys` - Map of source name to the field used as join key for that source
    /// * `window_duration` - How long to keep events for potential correlation
    pub fn new(
        sources: Vec<String>,
        join_keys: FxHashMap<String, String>,
        window_duration: Duration,
    ) -> Self {
        let mut buffers = FxHashMap::default();
        for source in &sources {
            buffers.insert(source.clone(), FxHashMap::default());
        }

        // GC interval is 10% of window duration, minimum 10ms, maximum 1 second
        let gc_interval_ms = (window_duration.num_milliseconds() / 10).clamp(10, 1000);
        let gc_interval = Duration::milliseconds(gc_interval_ms);

        Self {
            buffers,
            sources,
            join_keys,
            window_duration,
            max_events_per_key: 1000, // Default limit
            expiry_queue: BinaryHeap::new(),
            last_gc: None,
            gc_interval,
            join_type: JoinType::Inner,
            without_key: 0,
            second_names: FxHashMap::default(),
        }
    }

    /// Set the join type (Inner, Left, Right, Full)
    pub const fn with_join_type(mut self, join_type: JoinType) -> Self {
        self.join_type = join_type;
        self
    }

    /// Name each source's fields in the result under its second name too:
    /// `source -> name`, `Payments -> Payment` for
    /// `stream Payments = Payment.where(...)`.
    pub fn with_second_names(mut self, second_names: FxHashMap<String, String>) -> Self {
        self.second_names = second_names;
        self
    }

    /// Set the maximum number of events to keep per source/key combination
    pub const fn with_max_events(mut self, max_events: usize) -> Self {
        self.max_events_per_key = max_events;
        self
    }

    /// Add an event from a source stream and attempt to correlate
    ///
    /// # Arguments
    /// * `source_name` - Which source stream this event came from
    /// * `event` - The event to add
    ///
    /// # Returns
    /// If events from all sources with matching keys exist within the window,
    /// returns a correlated event containing fields from all sources.
    pub fn add_event(&mut self, source_name: &str, event: Event) -> Option<Event> {
        // The field `.on()` keys this source by. The engine resolves one for
        // every source when it loads the join, or refuses it (E016); a
        // source with none is never keyed by a field guessed from the event,
        // as it was by the first of `symbol`, `key`, `id`, `user_id` and
        // `order_id` it carried.
        let Some(join_key_field) = self.join_keys.get(source_name).cloned() else {
            debug!("No join key for source '{}', skipping", source_name);
            self.without_key += 1;
            return None;
        };

        // Extract the join key value from the event. Without it, the
        // event joins nothing: `.on()` has no value for it.
        let key_value = match event.get(&join_key_field) {
            Some(v) => PartitionKey::of(v),
            None => {
                debug!(
                    "Event missing join key field '{}', skipping",
                    join_key_field
                );
                self.without_key += 1;
                return None;
            }
        };

        trace!(
            "JoinBuffer: Adding event from '{}' with key '{}' = '{}'",
            source_name,
            join_key_field,
            key_value
        );

        // Clean up expired events (uses expiry queue for O(log n) instead of O(n))
        self.cleanup_expired(event.timestamp);

        // Add event to the appropriate buffer
        if let Some(source_buffer) = self.buffers.get_mut(source_name) {
            let key_events = source_buffer.entry(key_value.clone()).or_default();

            // Enforce max events limit
            while key_events.len() >= self.max_events_per_key {
                key_events.remove(0);
            }

            key_events.push((event.timestamp, event.clone()));

            // Add to expiry queue for efficient GC
            let expiry_time = time_range::add(event.timestamp, self.window_duration);
            self.expiry_queue.push(Reverse((
                expiry_time,
                source_name.to_string(),
                key_value.clone(),
            )));
        }

        // Try to correlate events
        let source = source_name.to_string();
        self.try_correlate(&key_value, event.timestamp, Some(&source))
    }

    /// Try to find a matching event set for the given key.
    ///
    /// For inner joins: requires events from all sources.
    /// For outer joins: emits with `Value::Null` for missing source fields.
    fn try_correlate(
        &mut self,
        key_value: &PartitionKey,
        current_time: DateTime<Utc>,
        triggering_source: Option<&str>,
    ) -> Option<Event> {
        let cutoff = time_range::sub(current_time, self.window_duration);

        // Collect events per source (Some = found, None = missing)
        let mut source_events: Vec<(&str, Option<&Event>)> = Vec::new();
        let mut missing_count = 0;

        for source in &self.sources {
            if let Some(source_buffer) = self.buffers.get(source) {
                if let Some(key_events) = source_buffer.get(key_value) {
                    let valid_event = key_events
                        .iter()
                        .rev()
                        .find(|(ts, _)| *ts >= cutoff)
                        .map(|(_, e)| e);

                    match valid_event {
                        Some(event) => {
                            source_events.push((source.as_str(), Some(event)));
                        }
                        None => {
                            trace!(
                                "JoinBuffer: No valid event from '{}' for key '{}'",
                                source,
                                key_value
                            );
                            source_events.push((source.as_str(), None));
                            missing_count += 1;
                        }
                    }
                } else {
                    trace!(
                        "JoinBuffer: No events from '{}' for key '{}'",
                        source,
                        key_value
                    );
                    source_events.push((source.as_str(), None));
                    missing_count += 1;
                }
            } else {
                source_events.push((source.as_str(), None));
                missing_count += 1;
            }
        }

        // For inner join: all sources must be present
        if missing_count == 0 {
            debug!(
                "JoinBuffer: Correlating {} events for key '{}'",
                source_events.len(),
                key_value
            );
            return Some(self.create_correlated_event_outer(&source_events));
        }

        // For inner join, any missing source means no emit
        if self.join_type == JoinType::Inner {
            return None;
        }

        // All sources missing — nothing to emit
        if missing_count == self.sources.len() {
            return None;
        }

        let triggering_source = triggering_source?;

        // Determine if we should emit based on join type and which source triggered
        let first_source = self.sources.first().map_or("", |s| s.as_str());
        let is_left_trigger = triggering_source == first_source;

        let should_emit = match self.join_type {
            JoinType::Left => is_left_trigger,
            JoinType::Right => !is_left_trigger,
            JoinType::Full => true,
            JoinType::Inner => false, // already handled above
        };

        if should_emit {
            debug!(
                "JoinBuffer: Outer join ({:?}) emitting for key '{}' from source '{}'",
                self.join_type, key_value, triggering_source
            );
            Some(self.create_correlated_event_outer(&source_events))
        } else {
            None
        }
    }

    /// Create a correlated event, filling `Value::Null` for missing sources (outer joins).
    fn create_correlated_event_outer(&self, source_events: &[(&str, Option<&Event>)]) -> Event {
        let mut correlated = Event::new("JoinedEvent");

        // Use the most recent timestamp from available events
        let max_ts = source_events
            .iter()
            .filter_map(|(_, e)| e.map(|ev| ev.timestamp))
            .max()
            .unwrap_or_else(Utc::now);
        correlated.timestamp = max_ts;

        // Merge fields from all events, prefixed by source name
        for (source, maybe_event) in source_events {
            let second = self.second_names.get(*source);
            match maybe_event {
                Some(event) => {
                    for (field, value) in &event.data {
                        if varpulis_core::event_time::is_reserved(field) {
                            continue;
                        }
                        let prefixed_key = format!("{source}.{field}");
                        correlated.data.insert(prefixed_key.into(), value.clone());
                        // The source's second name is the only other:
                        // a source with no operator, whose events reach the
                        // join under the type it reads, gave them under
                        // that type too, a name `.on()` refuses when
                        // another source reads the type (R1 of the recheck
                        // of #334).
                        if let Some(second) = second {
                            correlated
                                .data
                                .insert(format!("{second}.{field}").into(), value.clone());
                        }

                        if !correlated.data.contains_key(field) {
                            correlated.data.insert(field.clone(), value.clone());
                        }
                    }
                }
                None => {
                    // Outer join: source has no matching event — add null-prefixed marker
                    // so downstream can detect missing sources via Source.field = null
                    // The join key field gets a null value for the missing source
                    if let Some(key_field) = self.join_keys.get(*source) {
                        let prefixed_key = format!("{source}.{key_field}");
                        correlated.data.insert(prefixed_key.into(), Value::Null);
                        if let Some(second) = second {
                            correlated
                                .data
                                .insert(format!("{second}.{key_field}").into(), Value::Null);
                        }
                    }
                }
            }
        }

        correlated
    }

    /// Remove events that have expired (outside the window)
    ///
    /// Uses an expiry queue for O(log n) cleanup instead of O(n) iteration over all keys.
    /// Only runs periodically based on gc_interval to avoid overhead on every event.
    fn cleanup_expired(&mut self, current_time: DateTime<Utc>) {
        // Check if enough time has passed since last GC
        if let Some(last_gc) = self.last_gc {
            if current_time - last_gc < self.gc_interval {
                return;
            }
        }
        self.last_gc = Some(current_time);

        let cutoff = time_range::sub(current_time, self.window_duration);

        // Process only expired entries from the queue - O(k log n) where k is expired entries
        while let Some(Reverse((expiry_time, _, _))) = self.expiry_queue.peek() {
            if *expiry_time > current_time {
                // No more expired entries
                break;
            }

            // Pop the expired entry (safe: we just peeked it above)
            let Some(Reverse((_, source, key))) = self.expiry_queue.pop() else {
                break;
            };

            // Clean up the specific key in the specific source buffer
            if let Some(source_buffer) = self.buffers.get_mut(&source) {
                if let Some(key_events) = source_buffer.get_mut(&key) {
                    // Use binary search to find expired events
                    let cutoff_idx = key_events.partition_point(|(ts, _)| *ts < cutoff);
                    if cutoff_idx > 0 {
                        key_events.drain(..cutoff_idx);
                    }
                    // Remove the key entry if empty
                    if key_events.is_empty() {
                        source_buffer.remove(&key);
                    }
                }
            }
        }
    }

    /// The field each source is keyed by.
    #[cfg(test)]
    pub(crate) const fn join_keys(&self) -> &FxHashMap<String, String> {
        &self.join_keys
    }

    /// Events dropped for want of their join key field, and those
    /// [`Self::restore`] dropped as their field gave no key, nor the text a
    /// snapshot filed them under.
    pub const fn events_without_key(&self) -> u64 {
        self.without_key
    }

    /// Get statistics about the buffer state (for debugging)
    pub fn stats(&self) -> JoinBufferStats {
        let mut total_events = 0;
        let mut events_per_source = FxHashMap::default();

        for (source, buffer) in &self.buffers {
            let source_count: usize = buffer.values().map(|v| v.len()).sum();
            events_per_source.insert(source.clone(), source_count);
            total_events += source_count;
        }

        JoinBufferStats {
            total_events,
            events_per_source,
            sources: self.sources.clone(),
        }
    }
}

impl JoinBuffer {
    /// Create a checkpoint of the join buffer state.
    pub fn checkpoint(&self) -> crate::persistence::JoinCheckpoint {
        use crate::persistence::SerializableEvent;
        let mut buffers = HashMap::new();
        for (source, keyed_buffer) in &self.buffers {
            let mut keyed = HashMap::new();
            for (key, events) in keyed_buffer {
                let serialized: Vec<(i64, SerializableEvent)> = events
                    .iter()
                    .map(|(ts, e)| (ts.timestamp_millis(), SerializableEvent::from(e)))
                    .collect();
                keyed.insert(key.snapshot_text(), serialized);
            }
            buffers.insert(source.clone(), keyed);
        }

        crate::persistence::JoinCheckpoint {
            buffers,
            sources: self.sources.clone(),
            join_keys: self
                .join_keys
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
            window_duration_ms: self.window_duration.num_milliseconds(),
        }
    }

    /// Restore join buffer state from a checkpoint.
    pub fn restore(&mut self, cp: &crate::persistence::JoinCheckpoint) {
        use std::cmp::Reverse;

        use crate::event::Event;

        self.buffers.clear();
        self.expiry_queue = BinaryHeap::new();

        // Each event is filed under the key its own join field gives: a
        // snapshot written before keys had a kind filed `7` and `"7"` under
        // one text.
        for (source, keyed) in &cp.buffers {
            let field = self.join_keys.get(source).cloned();
            let mut keyed_buffer: KeyedEventBuffer = FxHashMap::default();
            for (text, events) in keyed {
                for (ts_ms, se) in events {
                    let Some(ts) = DateTime::from_timestamp_millis(*ts_ms) else {
                        continue;
                    };
                    let event = Event::from(se.clone());
                    // `EngineCheckpoint::check_partition_texts` refuses a
                    // text naming a key nested too deep before a restore.
                    let Some(key) = field
                        .as_deref()
                        .and_then(|field| event.get(field))
                        .map(PartitionKey::of)
                        .or_else(|| crate::persistence::partition_key_from_text(text).ok())
                    else {
                        // Counted as a live event without the key is.
                        self.without_key += 1;
                        continue;
                    };
                    let expiry_time = time_range::add(ts, self.window_duration);
                    self.expiry_queue
                        .push(Reverse((expiry_time, source.clone(), key.clone())));
                    keyed_buffer.entry(key).or_default().push((ts, event));
                }
            }
            for events in keyed_buffer.values_mut() {
                events.sort_by_key(|(ts, _)| *ts);
            }
            self.buffers.insert(source.clone(), keyed_buffer);
        }
    }
}

/// Statistics about the JoinBuffer state
#[derive(Debug)]
pub struct JoinBufferStats {
    pub total_events: usize,
    pub events_per_source: FxHashMap<String, usize>,
    pub sources: Vec<String>,
}

#[cfg(test)]
mod tests {
    use varpulis_core::Value;

    use super::*;

    fn create_event(event_type: &str, symbol: &str, value: f64) -> Event {
        Event::new(event_type)
            .with_field("symbol", symbol)
            .with_field("value", value)
    }

    #[test]
    fn test_join_buffer_correlates_matching_events() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1));

        // Add event from source A
        let event_a = create_event("A", "BTC", 100.0);
        let result = buffer.add_event("A", event_a);
        assert!(result.is_none(), "Should not correlate with just one event");

        // Add event from source B with same symbol
        let event_b = create_event("B", "BTC", 200.0);
        let result = buffer.add_event("B", event_b);
        assert!(
            result.is_some(),
            "Should correlate when both sources present"
        );

        let correlated = result.unwrap();
        assert_eq!(correlated.get("symbol"), Some(&Value::Str("BTC".into())));
        assert_eq!(correlated.get("A.value"), Some(&Value::Float(100.0)));
        assert_eq!(correlated.get("B.value"), Some(&Value::Float(200.0)));
    }

    #[test]
    fn test_join_buffer_no_correlation_different_keys() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1));

        // Add event from source A with symbol "BTC"
        let event_a = create_event("A", "BTC", 100.0);
        buffer.add_event("A", event_a);

        // Add event from source B with different symbol "ETH"
        let event_b = create_event("B", "ETH", 200.0);
        let result = buffer.add_event("B", event_b);
        assert!(result.is_none(), "Should not correlate with different keys");
    }

    #[test]
    fn test_join_buffer_window_expiration() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::seconds(1));

        let base_time = Utc::now();

        // Add event from source A
        let event_a = Event::new("A")
            .with_timestamp(base_time)
            .with_field("symbol", "BTC")
            .with_field("value", 100.0f64);
        buffer.add_event("A", event_a);

        // Add event from source B much later (outside window)
        let event_b = Event::new("B")
            .with_timestamp(base_time + Duration::seconds(5))
            .with_field("symbol", "BTC")
            .with_field("value", 200.0f64);
        let result = buffer.add_event("B", event_b);

        assert!(result.is_none(), "Should not correlate - event A expired");
    }

    #[test]
    fn test_join_buffer_stats() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1));

        // Add events
        buffer.add_event("A", create_event("A", "BTC", 100.0));
        buffer.add_event("A", create_event("A", "ETH", 150.0));
        buffer.add_event("B", create_event("B", "BTC", 200.0));

        let stats = buffer.stats();
        assert_eq!(stats.total_events, 3);
        assert_eq!(stats.events_per_source.get("A"), Some(&2));
        assert_eq!(stats.events_per_source.get("B"), Some(&1));
    }

    #[test]
    fn test_join_buffer_multiple_matches() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1));

        // Add multiple events from A for BTC
        buffer.add_event("A", create_event("A", "BTC", 100.0));
        buffer.add_event("A", create_event("A", "BTC", 110.0));

        // Add event from B - should correlate with most recent A event
        let event_b = create_event("B", "BTC", 200.0);
        let result = buffer.add_event("B", event_b);

        assert!(result.is_some());
        let correlated = result.unwrap();
        // Should use the most recent event from A (value=110)
        assert_eq!(correlated.get("A.value"), Some(&Value::Float(110.0)));
    }

    #[test]
    fn test_join_buffer_three_way_join() {
        let sources = vec!["A".to_string(), "B".to_string(), "C".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());
        join_keys.insert("C".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1));

        // Add events from A and B
        buffer.add_event("A", create_event("A", "BTC", 100.0));
        let result = buffer.add_event("B", create_event("B", "BTC", 200.0));
        assert!(
            result.is_none(),
            "Should not correlate with just 2 of 3 sources"
        );

        // Add event from C - should now correlate
        let result = buffer.add_event("C", create_event("C", "BTC", 300.0));
        assert!(result.is_some(), "Should correlate with all 3 sources");

        let correlated = result.unwrap();
        assert_eq!(correlated.get("A.value"), Some(&Value::Float(100.0)));
        assert_eq!(correlated.get("B.value"), Some(&Value::Float(200.0)));
        assert_eq!(correlated.get("C.value"), Some(&Value::Float(300.0)));
    }

    #[test]
    fn test_join_buffer_max_events_limit() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer =
            JoinBuffer::new(sources, join_keys, Duration::minutes(1)).with_max_events(3);

        // Add 5 events from A for same symbol
        for i in 0..5 {
            buffer.add_event("A", create_event("A", "BTC", i as f64));
        }

        // Should only keep 3 events (most recent)
        let stats = buffer.stats();
        assert_eq!(stats.events_per_source.get("A"), Some(&3));
    }

    #[test]
    fn test_join_buffer_missing_key_field() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1));

        // Add event from A
        buffer.add_event("A", create_event("A", "BTC", 100.0));

        // Add event from B without symbol field
        let event_b = Event::new("B").with_field("value", 200.0f64);
        let result = buffer.add_event("B", event_b);

        assert!(result.is_none(), "Should not correlate - missing key field");
    }

    /// Join keys were compared as text: `7` joined `"7"`. Two keys are one
    /// when `==` calls them equal, `7` and `7.0` included. An event without
    /// its key joins nothing and is counted.
    #[test]
    fn a_number_and_a_string_are_two_join_keys() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "k".to_string());
        join_keys.insert("B".to_string(), "k".to_string());
        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1));
        let keyed = |ty: &str, k: Value| Event::new(ty).with_field("k", k);

        assert!(buffer.add_event("A", keyed("A", Value::Int(7))).is_none());
        assert!(buffer.add_event("B", keyed("B", Value::str("7"))).is_none());
        assert!(buffer
            .add_event("B", keyed("B", Value::Float(7.0)))
            .is_some());
        assert!(buffer.add_event("B", Event::new("B")).is_none());
        assert_eq!(buffer.events_without_key(), 1);
    }

    /// A snapshot written before keys had a kind filed `7` and `"7"` under
    /// one text: a restore files each event under its own key.
    #[test]
    fn a_snapshot_with_text_keys_is_restored_under_each_events_key() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "k".to_string());
        join_keys.insert("B".to_string(), "k".to_string());
        let mut buffer = JoinBuffer::new(sources.clone(), join_keys.clone(), Duration::minutes(1));
        let keyed = |ty: &str, k: Value| Event::new(ty).with_field("k", k);
        buffer.add_event("A", keyed("A", Value::Int(7)));
        buffer.add_event("A", keyed("A", Value::str("7")));
        let mut cp = buffer.checkpoint();
        // As an older build wrote it: both events under "7".
        let side = cp.buffers.get_mut("A").unwrap();
        let mut merged: Vec<_> = side.drain().flat_map(|(_, events)| events).collect();
        merged.sort_by_key(|(ts, _)| *ts);
        side.insert("7".to_string(), merged);

        let mut restored = JoinBuffer::new(sources, join_keys, Duration::minutes(1));
        restored.restore(&cp);
        let joined = restored
            .add_event("B", keyed("B", Value::str("7")))
            .expect("the string key joins");
        assert_eq!(joined.get("A.k"), Some(&Value::str("7")));
        let joined = restored
            .add_event("B", keyed("B", Value::Int(7)))
            .expect("the int key joins");
        assert_eq!(joined.get("A.k"), Some(&Value::Int(7)));
    }

    /// `[7]` and `[7.0]` are two keys that print alike. A snapshot filed
    /// each under the printed key, so a restore kept one of them (R3).
    #[test]
    fn a_snapshot_keeps_two_keys_that_print_alike() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "k".to_string());
        join_keys.insert("B".to_string(), "k".to_string());
        let mut buffer = JoinBuffer::new(sources.clone(), join_keys.clone(), Duration::minutes(1));
        let keyed = |ty: &str, seven: Value, x: i64| {
            Event::new(ty)
                .with_field("k", Value::array(vec![seven]))
                .with_field("x", x)
        };
        buffer.add_event("A", keyed("A", Value::Int(7), 1));
        buffer.add_event("A", keyed("A", Value::Float(7.0), 2));
        let cp = buffer.checkpoint();
        assert_eq!(cp.buffers["A"].len(), 2, "two keys, two entries");

        let mut restored = JoinBuffer::new(sources, join_keys, Duration::minutes(1));
        restored.restore(&cp);
        for (seven, x) in [(Value::Int(7), 1), (Value::Float(7.0), 2)] {
            let joined = restored
                .add_event("B", keyed("B", seven.clone(), 0))
                .unwrap_or_else(|| panic!("{seven:?} joins"));
            assert_eq!(joined.get("A.x"), Some(&Value::Int(x)), "{seven:?}");
        }
    }

    /// An event a snapshot filed under a text that names a key nested past
    /// 64 levels: a restore files it under the key its own field gives,
    /// and drops one whose field gives none, counted with the events that
    /// came without their key field.
    #[test]
    fn a_restored_event_whose_key_nothing_gives_is_counted_without_its_key() {
        let typed = char::from(1u8);
        let text = format!("{typed}v{}i7;", "a1:".repeat(65));
        let without = Event::new("A").with_field("x", 1_i64);
        let with = Event::new("A")
            .with_field("x", 2_i64)
            .with_field("k", 7_i64);
        let ts = 1_795_946_401_000_i64;
        let cp = crate::persistence::JoinCheckpoint {
            buffers: std::iter::once((
                "A".to_string(),
                std::iter::once((
                    text,
                    vec![
                        (ts, crate::persistence::SerializableEvent::from(&without)),
                        (ts, crate::persistence::SerializableEvent::from(&with)),
                    ],
                ))
                .collect(),
            ))
            .collect(),
            sources: vec!["A".to_string()],
            join_keys: std::iter::once(("A".to_string(), "k".to_string())).collect(),
            window_duration_ms: 3_600_000,
        };
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "k".to_string());
        let mut buffer = JoinBuffer::new(vec!["A".to_string()], join_keys, Duration::hours(1));
        buffer.restore(&cp);
        assert_eq!(buffer.stats().total_events, 1);
        assert_eq!(buffer.events_without_key(), 1);
    }

    /// A source the join has no key for is never keyed by a field guessed
    /// from its events: they used to join on the first of `symbol`, `key`,
    /// `id`, `user_id` and `order_id` they carried (H34).
    #[test]
    fn a_source_with_no_key_is_not_keyed_by_a_guessed_field() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        let mut buffer = JoinBuffer::new(sources.clone(), join_keys, Duration::minutes(1));

        assert!(buffer
            .add_event("A", create_event("A", "BTC", 100.0))
            .is_none());
        // B carries `symbol` with A's value, and has no key: nothing joins.
        assert!(buffer
            .add_event("B", create_event("B", "BTC", 200.0))
            .is_none());
        assert_eq!(buffer.events_without_key(), 1);

        let mut unkeyed = JoinBuffer::new(sources, FxHashMap::default(), Duration::minutes(1));
        for (source, field) in [("A", "key"), ("B", "key"), ("A", "id"), ("B", "id")] {
            let event = Event::new(source).with_field(field, "k1");
            assert!(
                unkeyed.add_event(source, event).is_none(),
                "{source}.{field}"
            );
        }
        assert_eq!(unkeyed.events_without_key(), 4);
    }

    #[test]
    fn test_join_buffer_continuous_correlation() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1));

        // First correlation
        buffer.add_event("A", create_event("A", "BTC", 100.0));
        let result1 = buffer.add_event("B", create_event("B", "BTC", 200.0));
        assert!(result1.is_some());

        // New events should also correlate
        let result2 = buffer.add_event("A", create_event("A", "BTC", 150.0));
        assert!(
            result2.is_some(),
            "Should correlate again with existing B event"
        );

        let result3 = buffer.add_event("B", create_event("B", "BTC", 250.0));
        assert!(result3.is_some(), "Should correlate with recent A event");
    }

    #[test]
    fn test_join_buffer_multiple_symbols() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1));

        // Add events for different symbols
        buffer.add_event("A", create_event("A", "BTC", 100.0));
        buffer.add_event("A", create_event("A", "ETH", 50.0));
        buffer.add_event("B", create_event("B", "ETH", 60.0)); // Should correlate with ETH

        let stats = buffer.stats();
        // After correlation, events are still in buffer
        assert!(stats.total_events >= 2);
    }

    #[test]
    fn test_join_buffer_checkpoint_restore() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources.clone(), join_keys.clone(), Duration::minutes(1));

        // Add event from source A
        let event_a = create_event("A", "BTC", 100.0);
        let result = buffer.add_event("A", event_a);
        assert!(
            result.is_none(),
            "Should not correlate with just one source"
        );

        // Checkpoint the buffer state
        let cp = buffer.checkpoint();

        // Create a new buffer with the same configuration
        let mut buffer2 = JoinBuffer::new(sources, join_keys, Duration::minutes(1));

        // Restore from the checkpoint
        buffer2.restore(&cp);

        // Add event from source B with matching symbol to the restored buffer
        let event_b = create_event("B", "BTC", 200.0);
        let result = buffer2.add_event("B", event_b);
        assert!(
            result.is_some(),
            "Should correlate after restoring source A event from checkpoint"
        );

        let correlated = result.unwrap();
        assert_eq!(correlated.get("symbol"), Some(&Value::Str("BTC".into())));
        assert_eq!(correlated.get("A.value"), Some(&Value::Float(100.0)));
        assert_eq!(correlated.get("B.value"), Some(&Value::Float(200.0)));
    }

    #[test]
    fn test_join_buffer_checkpoint_empty() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let buffer = JoinBuffer::new(sources.clone(), join_keys.clone(), Duration::minutes(1));

        // Checkpoint with no events added
        let cp = buffer.checkpoint();

        // Verify the checkpoint has empty buffers
        for keyed in cp.buffers.values() {
            assert!(keyed.is_empty(), "Checkpoint buffers should be empty");
        }

        // Restore into a new buffer
        let mut buffer2 = JoinBuffer::new(sources, join_keys, Duration::minutes(1));
        buffer2.restore(&cp);

        // Verify the restored buffer works normally
        let event_a = create_event("A", "BTC", 100.0);
        let result = buffer2.add_event("A", event_a);
        assert!(
            result.is_none(),
            "Should not correlate with just one source"
        );

        let event_b = create_event("B", "BTC", 200.0);
        let result = buffer2.add_event("B", event_b);
        assert!(
            result.is_some(),
            "Should correlate normally after restoring from empty checkpoint"
        );

        let correlated = result.unwrap();
        assert_eq!(correlated.get("symbol"), Some(&Value::Str("BTC".into())));
    }

    // ==========================================================================
    // Outer Join Tests
    // ==========================================================================

    #[test]
    fn test_left_join_emits_on_left_without_right() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1))
            .with_join_type(JoinType::Left);

        // Add event from left source A — should emit even without B
        let event_a = create_event("A", "BTC", 100.0);
        let result = buffer.add_event("A", event_a);
        assert!(result.is_some(), "Left join should emit on left event");

        let correlated = result.unwrap();
        assert_eq!(correlated.get("A.value"), Some(&Value::Float(100.0)));
        // B fields should be null
        assert_eq!(correlated.get("B.symbol"), Some(&Value::Null));
    }

    #[test]
    fn test_left_join_does_not_emit_on_right_alone() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1))
            .with_join_type(JoinType::Left);

        // Add event from right source B only — should NOT emit
        let event_b = create_event("B", "BTC", 200.0);
        let result = buffer.add_event("B", event_b);
        assert!(
            result.is_none(),
            "Left join should not emit on right-only event"
        );
    }

    #[test]
    fn test_left_join_full_match_emits() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1))
            .with_join_type(JoinType::Left);

        buffer.add_event("A", create_event("A", "BTC", 100.0));
        let result = buffer.add_event("B", create_event("B", "BTC", 200.0));
        assert!(result.is_some(), "Left join should emit on full match");

        let correlated = result.unwrap();
        assert_eq!(correlated.get("A.value"), Some(&Value::Float(100.0)));
        assert_eq!(correlated.get("B.value"), Some(&Value::Float(200.0)));
    }

    #[test]
    fn test_right_join_emits_on_right_without_left() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1))
            .with_join_type(JoinType::Right);

        // Add event from right source B — should emit even without A
        let event_b = create_event("B", "BTC", 200.0);
        let result = buffer.add_event("B", event_b);
        assert!(result.is_some(), "Right join should emit on right event");

        let correlated = result.unwrap();
        assert_eq!(correlated.get("B.value"), Some(&Value::Float(200.0)));
        assert_eq!(correlated.get("A.symbol"), Some(&Value::Null));
    }

    #[test]
    fn test_right_join_does_not_emit_on_left_alone() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1))
            .with_join_type(JoinType::Right);

        let event_a = create_event("A", "BTC", 100.0);
        let result = buffer.add_event("A", event_a);
        assert!(
            result.is_none(),
            "Right join should not emit on left-only event"
        );
    }

    #[test]
    fn test_full_join_emits_on_either_side() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1))
            .with_join_type(JoinType::Full);

        // Left source arrives — should emit
        let result = buffer.add_event("A", create_event("A", "BTC", 100.0));
        assert!(result.is_some(), "Full join should emit on left event");
        let correlated = result.unwrap();
        assert_eq!(correlated.get("A.value"), Some(&Value::Float(100.0)));
        assert_eq!(correlated.get("B.symbol"), Some(&Value::Null));

        // Right source arrives — should emit with both
        let result = buffer.add_event("B", create_event("B", "BTC", 200.0));
        assert!(result.is_some(), "Full join should emit on right event");
        let correlated = result.unwrap();
        assert_eq!(correlated.get("A.value"), Some(&Value::Float(100.0)));
        assert_eq!(correlated.get("B.value"), Some(&Value::Float(200.0)));
    }

    #[test]
    fn test_inner_join_unchanged_behavior() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1))
            .with_join_type(JoinType::Inner);

        // Left alone should NOT emit
        let result = buffer.add_event("A", create_event("A", "BTC", 100.0));
        assert!(result.is_none(), "Inner join should not emit with one side");

        // Both sides should emit
        let result = buffer.add_event("B", create_event("B", "BTC", 200.0));
        assert!(result.is_some(), "Inner join should emit with both sides");
    }

    /// R1 of the recheck of #334: a source with no operator, `Pp = Payment`,
    /// gets its events under their type, and the result gave its fields
    /// under `Payment.` too, a name `.on()` refuses when `Pd` reads
    /// `Payment` as well. Its fields are under its own name, and under its
    /// second name when it has one.
    #[test]
    fn a_source_gives_its_fields_under_its_names_alone() {
        let sources = vec!["Pp".to_string(), "Pd".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("Pp".to_string(), "symbol".to_string());
        join_keys.insert("Pd".to_string(), "symbol".to_string());
        let joined = |second_names: FxHashMap<String, String>| {
            let mut buffer =
                JoinBuffer::new(sources.clone(), join_keys.clone(), Duration::minutes(1))
                    .with_second_names(second_names);
            assert!(buffer
                .add_event("Pp", create_event("Payment", "BTC", 1.0))
                .is_none());
            buffer
                .add_event("Pd", create_event("Pd", "BTC", 2.0))
                .expect("a match")
        };
        let ambiguous = joined(FxHashMap::default());
        assert_eq!(ambiguous.get("Pp.value"), Some(&Value::Float(1.0)));
        assert_eq!(ambiguous.get("Pd.value"), Some(&Value::Float(2.0)));
        assert_eq!(ambiguous.get("Payment.value"), None, "{ambiguous:?}");
        let mut second = FxHashMap::default();
        second.insert("Pp".to_string(), "Payment".to_string());
        let named = joined(second);
        assert_eq!(named.get("Payment.value"), Some(&Value::Float(1.0)));
    }
}
