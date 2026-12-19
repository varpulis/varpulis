//! Checkpointing and restore for SASE engine state.
//!
//! Extension traits that add checkpoint/restore to varpulis-sase types
//! using runtime persistence types.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use varpulis_core::{time_range, PartitionKey};
use varpulis_sase::{
    AndState, KleeneCapture, OrFamily, Run, SaseEngine, SharedEvent, StackEntry, Timestamp,
};

use crate::persistence;

/// Extension trait for checkpointing/restoring a SASE Run.
pub trait RunCheckpointExt {
    fn checkpoint(&self) -> persistence::RunCheckpoint;

    /// Restore a run from a checkpoint, an event it holds stamped outside
    /// the clocks' range placed at the latest time read of the run's other
    /// events, else at the restore's time ([`Self::from_checkpoint_at`]).
    fn from_checkpoint(rc: &persistence::RunCheckpoint) -> Self
    where
        Self: Sized,
    {
        let placed_at = latest_held(std::iter::once(rc)).unwrap_or_else(Utc::now);
        Self::from_checkpoint_at(rc, placed_at)
    }

    /// Restore a run from a checkpoint. An event it holds stamped outside
    /// the clocks' range, which a snapshot written before the engine read
    /// times only inside that range can hold, comes back as the engine
    /// takes such an event in live: with no usable time
    /// (`@time_unreadable`), at `placed_at`, a time already read.
    fn from_checkpoint_at(rc: &persistence::RunCheckpoint, placed_at: DateTime<Utc>) -> Self;
}

/// The latest time read of the events `runs` hold: taken, captured, taken
/// by a closure or waiting in an `and`
/// ([`persistence::SerializableEvent::time_read`]).
fn latest_held<'a>(
    runs: impl IntoIterator<Item = &'a persistence::RunCheckpoint>,
) -> Option<DateTime<Utc>> {
    runs.into_iter()
        .flat_map(|rc| {
            rc.stack
                .iter()
                .map(|entry| &entry.event)
                .chain(rc.captured.values())
                .chain(rc.kleene_events.iter().flatten())
                .chain(&rc.and_waiting)
        })
        .filter_map(persistence::SerializableEvent::time_read)
        .max()
}

/// An event a run's checkpoint holds, as [`RunCheckpointExt::from_checkpoint_at`]
/// brings it back.
fn restored_event(
    se: &persistence::SerializableEvent,
    placed_at: DateTime<Utc>,
) -> crate::event::Event {
    let mut event = crate::event::Event::from(se.clone());
    if !se.time_in_range() {
        varpulis_core::event_time::stamp(
            &mut event,
            varpulis_core::event_time::EventTime::Unreadable,
        );
        event.timestamp = placed_at;
    }
    event
}

impl RunCheckpointExt for Run {
    /// Create a checkpoint of this run's state.
    fn checkpoint(&self) -> persistence::RunCheckpoint {
        use crate::persistence::{SerializableEvent, StackEntryCheckpoint};

        let stack = self
            .stack
            .iter()
            .map(|se| StackEntryCheckpoint {
                event: SerializableEvent::from(se.event.as_ref()),
                alias: se.alias.clone(),
            })
            .collect();

        let captured = self
            .captured
            .iter()
            .map(|(k, v)| (k.clone(), SerializableEvent::from(v.as_ref())))
            .collect();

        let kleene_events = self.kleene_capture.as_ref().map(|kc| {
            kc.events
                .iter()
                .map(|e| SerializableEvent::from(e.as_ref()))
                .collect()
        });

        persistence::RunCheckpoint {
            current_state: self.current_state,
            stack,
            captured,
            event_time_started_at_ms: self.event_time_started_at.map(|t| t.timestamp_millis()),
            event_time_deadline_ms: self.event_time_deadline.map(|t| t.timestamp_millis()),
            deadline_ms: self.deadline.map(|t| t.as_datetime().timestamp_millis()),
            started_at_ms: Some(self.started_at.as_datetime().timestamp_millis()),
            started_at_ns: self.started_at.as_datetime().timestamp_nanos_opt(),
            partition_key: self.partition_key.as_ref().map(persistence::value_to_ser),
            invalidated: self.invalidated,
            pending_negation_count: self.pending_negations.len(),
            kleene_events,
            and_completed: self.and_state.as_ref().map(|a| a.completed.clone()),
            and_waiting: self
                .and_state
                .as_ref()
                .map(|a| {
                    a.waiting
                        .iter()
                        .map(|e| SerializableEvent::from(e.as_ref()))
                        .collect()
                })
                .unwrap_or_default(),
            and_anchored: self.and_state.as_ref().is_some_and(|a| a.anchor.is_some()),
            or_families: self
                .or_families
                .iter()
                .map(|m| persistence::OrFamilyCheckpoint {
                    group: m.group,
                    family: m.family,
                    forked: m.forked.clone(),
                    rank: m.rank,
                })
                .collect(),
            kleene_truncated: self
                .kleene_capture
                .as_ref()
                .map_or(0, KleeneCapture::truncated),
            // Held to what nanoseconds in an `i64` hold, so that none is
            // dropped: every time read is inside that range.
            latest_event_ns: self.latest_event_time.map(time_range::nanos),
            and_after_ns: self
                .and_state
                .as_ref()
                .and_then(|a| a.after)
                .map(time_range::nanos),
            earliest_event_ns: self.earliest_event_time.map(time_range::nanos),
            forbidden_let_pass_ns: self.forbidden_let_pass.map(time_range::nanos),
            absences_from_ns: Some(
                self.absences_from
                    .map_or(persistence::ABSENCES_FROM_NO_TIME, time_range::nanos),
            ),
            event_time_within_ns: self
                .event_time_within
                .map(|within| u64::try_from(within.as_nanos()).unwrap_or(u64::MAX)),
            event_time_started_at_ns: self.event_time_started_at.map(time_range::nanos),
            event_time_deadline_ns: self.event_time_deadline.map(time_range::nanos),
        }
    }

    fn from_checkpoint_at(rc: &persistence::RunCheckpoint, placed_at: DateTime<Utc>) -> Self {
        let stack: Vec<StackEntry> = rc
            .stack
            .iter()
            .map(|se| StackEntry {
                event: Arc::new(restored_event(&se.event, placed_at)),
                alias: se.alias.clone(),
                timestamp: Timestamp::now(),
            })
            .collect();

        let captured = rc
            .captured
            .iter()
            .map(|(k, se)| {
                (
                    k.clone(),
                    Arc::new(restored_event(se, placed_at)) as SharedEvent,
                )
            })
            .collect();

        let kleene_capture = rc.kleene_events.as_ref().map(|events| {
            let mut kc = KleeneCapture::new();
            for se in events {
                let event = Arc::new(restored_event(se, placed_at));
                kc.extend(event, None);
            }
            kc.with_truncated(rc.kleene_truncated)
        });

        // A checkpoint written before the fields: the latest and the
        // earliest of its events whose time was read, to the millisecond.
        let read_times = || {
            stack
                .iter()
                .filter(|e| !e.event.time_unreadable())
                .map(|e| e.event.timestamp)
        };
        let latest_event_time = rc
            .latest_event_ns
            .map(DateTime::from_timestamp_nanos)
            .or_else(|| read_times().max());
        let earliest_event_time = rc
            .earliest_event_ns
            .map(DateTime::from_timestamp_nanos)
            .or_else(|| read_times().min());
        // An older checkpoint does not say from when its run watches an
        // absence. The restore reads it only for an absence after a closure,
        // which then watches from the run's earliest event: it sees more,
        // never less. A run on a negated step watches from its latest event
        // (`SaseEngine::restore_pending_negations`).
        let absences_from = match rc.absences_from_ns {
            Some(persistence::ABSENCES_FROM_NO_TIME) => None,
            Some(ns) => Some(DateTime::from_timestamp_nanos(ns)),
            None => earliest_event_time,
        };

        Self {
            current_state: rc.current_state,
            stack,
            captured,
            // Both wall-clock fields are absolute instants, not monotonic
            // offsets, so they come back as written. A run whose checkpoint
            // has no deadline for the engine's time semantics gets one from
            // `SaseEngine::resume_after_restore`, once every run is back.
            //
            // A time kept in milliseconds comes back held to the clocks'
            // range: a deadline held at their last instant comes back there
            // and still does not expire (`time_range::from_millis`).
            started_at: rc
                .started_at_ns
                .map(DateTime::from_timestamp_nanos)
                .or_else(|| rc.started_at_ms.map(time_range::from_millis))
                .map_or_else(Timestamp::now, Timestamp::from_datetime),
            deadline: rc
                .deadline_ms
                .map(time_range::from_millis)
                .map(Timestamp::from_datetime),
            event_time_started_at: rc
                .event_time_started_at_ns
                .map(DateTime::from_timestamp_nanos)
                .or_else(|| rc.event_time_started_at_ms.map(time_range::from_millis)),
            event_time_deadline: rc
                .event_time_deadline_ns
                .map(DateTime::from_timestamp_nanos)
                .or_else(|| rc.event_time_deadline_ms.map(time_range::from_millis)),
            event_time_within: rc.event_time_within_ns.map(std::time::Duration::from_nanos),
            partition_key: rc
                .partition_key
                .as_ref()
                .map(|sv| persistence::ser_to_value(sv.clone())),
            invalidated: rc.invalidated,
            pending_negations: Vec::new(),
            and_state: restore_and_state(rc, placed_at),
            kleene_capture,
            // A fresh number, taken in checkpoint order: the checkpoint lists
            // runs in creation order, so the restored runs keep theirs.
            seq: Run::next_seq(),
            or_families: rc
                .or_families
                .iter()
                .map(|m| {
                    // Families formed after the restore must not take an id
                    // a restored run carries.
                    OrFamily::reserve_past(m.family);
                    OrFamily {
                        group: m.group,
                        family: m.family,
                        forked: m.forked.clone(),
                        rank: m.rank,
                    }
                })
                .collect(),
            latest_event_time,
            earliest_event_time,
            forbidden_let_pass: rc.forbidden_let_pass_ns.map(DateTime::from_timestamp_nanos),
            absences_from,
        }
    }
}

/// The `and` a checkpointed run was inside, if any: its matched operands and
/// its waiting events.
fn restore_and_state(
    rc: &persistence::RunCheckpoint,
    placed_at: DateTime<Utc>,
) -> Option<AndState> {
    if rc.and_completed.is_none() && rc.and_waiting.is_empty() {
        return None;
    }
    let mut and_state = AndState::from_completed(rc.and_completed.clone().unwrap_or_default());
    and_state.waiting = rc
        .and_waiting
        .iter()
        .map(|se| Arc::new(restored_event(se, placed_at)) as SharedEvent)
        .collect();
    if rc.and_anchored {
        and_state.anchor = and_state.waiting.first().cloned();
    }
    and_state.after = rc.and_after_ns.map(DateTime::from_timestamp_nanos);
    Some(and_state)
}

/// Extension trait for checkpointing/restoring a SASE Engine.
pub trait SaseCheckpointExt {
    fn checkpoint(&self) -> persistence::SaseCheckpoint;
    fn restore(&mut self, cp: &persistence::SaseCheckpoint);
}

impl SaseCheckpointExt for SaseEngine {
    /// Create a checkpoint of the entire SASE engine state.
    fn checkpoint(&self) -> persistence::SaseCheckpoint {
        // A pass gives every match it holds before it ends, and no snapshot
        // is taken in a pass.
        debug_assert!(!self.holds_matches(), "a snapshot of a pattern in a pass");
        // Runs parked in the predicate index are active runs too. They are
        // written in creation order, which a restore keeps (`Run::seq`).
        let mut runs: Vec<&Run> = self.runs.iter().chain(self.parked_runs()).collect();
        runs.sort_by_key(|r| r.seq);
        let active_runs = runs.into_iter().map(|r| r.checkpoint()).collect();

        let partitioned_runs = self
            .partitioned_runs
            .iter()
            .map(|(k, partition)| {
                // In creation order too, the partition's parked runs among
                // them: a restore numbers the runs in the order written.
                let mut runs: Vec<&Run> = partition.all_runs().collect();
                runs.sort_by_key(|r| r.seq);
                let run_cps = runs.into_iter().map(|r| r.checkpoint()).collect();
                (k.snapshot_text(), run_cps)
            })
            .collect();

        persistence::SaseCheckpoint {
            active_runs,
            partitioned_runs,
            watermark_ms: self.watermark.map(|w| w.timestamp_millis()),
            max_timestamp_ms: self.max_timestamp.map(|t| t.timestamp_millis()),
            total_runs_created: self.total_runs_created,
            total_runs_completed: self.total_runs_completed,
            total_runs_dropped: self.total_runs_dropped,
            total_runs_evicted: self.total_runs_evicted,
            type_clocks_ms: Some(
                self.type_clocks
                    .iter()
                    .map(|(ty, clock)| (ty.to_string(), clock.timestamp_millis()))
                    .collect(),
            ),
            total_steps_out_of_order: self.total_steps_out_of_order,
            run_index_on: Some(self.is_indexed()),
            indexed_partitions: Some({
                let mut indexed: Vec<String> = self
                    .partitioned_runs
                    .iter()
                    .filter(|(_, partition)| partition.is_indexed())
                    .map(|(k, _)| k.snapshot_text())
                    .collect();
                indexed.sort_unstable();
                indexed
            }),
            watermark_ns: self.watermark.map(time_range::nanos),
            max_timestamp_ns: self.max_timestamp.map(time_range::nanos),
            type_clocks_ns: Some(
                self.type_clocks
                    .iter()
                    .map(|(ty, clock)| (ty.to_string(), time_range::nanos(*clock)))
                    .collect(),
            ),
        }
    }

    /// Restore engine state from a checkpoint.
    fn restore(&mut self, cp: &persistence::SaseCheckpoint) {
        // Every run is replaced. The predicate indexes are put back as the
        // checkpoint had them, once the runs are.
        self.discard_parked_runs();
        // The latest time read of the events the runs hold: an event they
        // hold stamped outside the clocks' range comes back there, else at
        // the restore's time, as the engine places such an event live at
        // the latest time read, else at its arrival. A snapshot written
        // before the engine kept its clocks holds no other time the pattern
        // read: the end of the input releases its absences no earlier.
        let held = latest_held(
            cp.active_runs
                .iter()
                .chain(cp.partitioned_runs.values().flatten()),
        );
        let placed_at = held.unwrap_or_else(Utc::now);
        self.held_at_restore = held;
        self.runs = cp
            .active_runs
            .iter()
            .map(|rc| Run::from_checkpoint_at(rc, placed_at))
            .collect();

        // Each run goes back to the partition of the key on the event that
        // opened it. A snapshot taken before keys had a type gave a number
        // and a string of the same text one partition, and an event without
        // the key the partition "": the first two part, and a run an event
        // without the key opened is in no partition now, so it is dropped.
        let field = self.partition_by().map(str::to_string);
        let mut partitions: rustc_hash::FxHashMap<PartitionKey, Vec<Run>> =
            rustc_hash::FxHashMap::default();
        let mut dropped: u64 = 0;
        for (k, runs) in &cp.partitioned_runs {
            for run in runs.iter().map(|rc| Run::from_checkpoint_at(rc, placed_at)) {
                let opened_by = run.stack.first().map(|entry| Arc::clone(&entry.event));
                // `EngineCheckpoint::check_partition_texts` refuses a text
                // naming a key nested too deep before a restore.
                let key = match (&field, opened_by) {
                    (Some(field), Some(event)) => match event.get(field) {
                        Some(value) => PartitionKey::of(value),
                        None => {
                            dropped += 1;
                            continue;
                        }
                    },
                    _ => match persistence::partition_key_from_text(k) {
                        Ok(key) => key,
                        Err(_) => {
                            dropped += 1;
                            continue;
                        }
                    },
                };
                partitions.entry(key).or_default().push(run);
            }
        }
        self.partitioned_runs = partitions
            .into_iter()
            .map(|(k, mut runs)| {
                runs.sort_by_key(|r| r.seq);
                (k, runs.into())
            })
            .collect();

        self.watermark = cp
            .watermark_ns
            .map(DateTime::from_timestamp_nanos)
            .or_else(|| cp.watermark_ms.map(time_range::from_millis));
        self.max_timestamp = cp
            .max_timestamp_ns
            .map(DateTime::from_timestamp_nanos)
            .or_else(|| cp.max_timestamp_ms.map(time_range::from_millis));
        self.total_runs_created = cp.total_runs_created;
        self.total_runs_completed = cp.total_runs_completed;
        // The runs dropped before the snapshot, and those this restore
        // dropped.
        self.total_runs_dropped = cp.total_runs_dropped.saturating_add(dropped);
        self.total_runs_evicted = cp.total_runs_evicted;
        self.total_steps_out_of_order = cp.total_steps_out_of_order;
        // `None` from a snapshot written before: the program seeds them.
        self.type_clocks = match &cp.type_clocks_ns {
            Some(clocks) => clocks
                .iter()
                .map(|(ty, ns)| (Arc::from(ty.as_str()), DateTime::from_timestamp_nanos(*ns)))
                .collect(),
            None => cp
                .type_clocks_ms
                .iter()
                .flatten()
                .map(|(ty, ms)| (Arc::from(ty.as_str()), time_range::from_millis(*ms)))
                .collect(),
        };
        // Not in the checkpoint: rebuilt from the runs.
        self.resume_after_restore();
        // Each index on or off as it was, whatever the number of runs now.
        let indexed: Option<rustc_hash::FxHashSet<&str>> = cp
            .indexed_partitions
            .as_ref()
            .map(|texts| texts.iter().map(String::as_str).collect());
        self.restore_predicate_indexes(cp.run_index_on, |key| {
            indexed
                .as_ref()
                .map(|texts| texts.contains(key.snapshot_text().as_str()))
        });
    }
}
