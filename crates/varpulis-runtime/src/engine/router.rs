//! Event routing: maps event types to stream names
//!
//! This module provides the EventRouter which manages the mapping from
//! event types to the streams that should receive those events.

use std::sync::Arc;

use rustc_hash::FxHashMap;

/// Event router that maps event types to stream names.
///
/// Uses `Arc<[String]>` internally for zero-cost sharing in the hot path,
/// avoiding Vec cloning when accessing routes during event processing.
pub struct EventRouter {
    /// event_type -> stream names (Arc<[String]> for O(1) clone in hot path)
    routes: FxHashMap<String, Arc<[String]>>,
    /// The event types, in the order each was first given a route.
    types: Vec<String>,
}

impl EventRouter {
    /// Create a new empty router
    pub fn new() -> Self {
        Self {
            routes: FxHashMap::default(),
            types: Vec::new(),
        }
    }

    /// Register a stream to receive events of a given type.
    /// Uses Arc internally to avoid Vec cloning in the hot path.
    pub fn add_route(&mut self, event_type: &str, stream_name: &str) {
        let existing = self.routes.remove(event_type);
        if existing.is_none() {
            self.types.push(event_type.to_string());
        }
        let mut streams: Vec<String> = existing
            .map(|arc| arc.iter().cloned().collect())
            .unwrap_or_default();
        if !streams.contains(&stream_name.to_string()) {
            streams.push(stream_name.to_string());
        }
        self.routes.insert(event_type.to_string(), streams.into());
    }

    /// Get stream names registered for an event type.
    /// Returns `Option<&Arc<[String]>>` for zero-cost access in the hot path.
    #[inline]
    pub fn get_routes(&self, event_type: &str) -> Option<&Arc<[String]>> {
        self.routes.get(event_type)
    }

    /// The event types that have a route, in the order each was first given
    /// one.
    pub fn types(&self) -> &[String] {
        &self.types
    }

    /// Get all routes for topology building and introspection.
    pub const fn all_routes(&self) -> &FxHashMap<String, Arc<[String]>> {
        &self.routes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_add_single_route() {
        let mut router = EventRouter::new();
        router.add_route("OrderCreated", "OrderStream");

        let routes = router.get_routes("OrderCreated").unwrap();
        assert_eq!(routes.len(), 1);
        assert_eq!(routes[0], "OrderStream");
    }

    #[test]
    fn test_add_multiple_streams_for_same_event() {
        let mut router = EventRouter::new();
        router.add_route("OrderCreated", "OrderStream");
        router.add_route("OrderCreated", "AuditStream");

        let routes = router.get_routes("OrderCreated").unwrap();
        assert_eq!(routes.len(), 2);
        assert!(routes.iter().any(|s| s == "OrderStream"));
        assert!(routes.iter().any(|s| s == "AuditStream"));
    }

    #[test]
    fn test_no_duplicate_routes() {
        let mut router = EventRouter::new();
        router.add_route("OrderCreated", "OrderStream");
        router.add_route("OrderCreated", "OrderStream"); // duplicate

        let routes = router.get_routes("OrderCreated").unwrap();
        assert_eq!(routes.len(), 1);
    }

    #[test]
    fn test_nonexistent_route() {
        let router = EventRouter::new();
        assert!(router.get_routes("Unknown").is_none());
    }
}
