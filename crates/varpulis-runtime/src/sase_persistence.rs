//! Checkpointing and restore for SASE engine state.
//!
//! Extension traits that add checkpoint/restore to varpulis-sase types
//! using runtime persistence types.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use varpulis_core::{time_range, PartitionKey};
use varpulis_sase::{
    AndState, Fingerprint, KleeneCapture, OrFamily, Run, SaseEngine, StackEntry, Timestamp,
    WaitingEvent,
};

use crate::persistence;

/// Extension trait for checkpointing/restoring a SASE Run.
pub trait RunCheckpointExt {
    fn checkpoint(&self) -> persistence::RunCheckpoint;

    /// Restore a run from a checkpoint. An event it holds stamped outside
    /// the clocks' range, which a snapshot written before the engine read
    /// times only inside that range can hold, comes back with no usable
    /// time (`@time_unreadable`), at the latest time read of its type that
    /// the run's events hold, else of any type they hold, else at the
    /// restore's time. Live, the engine places such an event at the latest
    /// time it read of the type, else of any type, else at its arrival: the
    /// run holds that time only when it holds the event read then.
    fn from_checkpoint(rc: &persistence::RunCheckpoint) -> Self;
}

/// Where a restore places an event a run's checkpoint holds stamped outside
/// the clocks' range, which a snapshot written before the engine read times
/// only inside that range can hold: at the latest time read of its type
/// that the restored runs hold, else of any type they hold, else at the
/// restore's time. Live, the engine places such an event at the latest time
/// it read of the type, else of any type, else at its arrival. A snapshot
/// of v0.11.0 keeps none of those times, and the restore knows only the
/// times its runs hold: where the time reading the event live uses is in no
/// run, or a run holds a later one read after the event, the restore places
/// the event elsewhere.
pub(crate) struct Placement {
    /// The latest time read of each type.
    by_type: rustc_hash::FxHashMap<String, DateTime<Utc>>,
    /// The latest of them.
    latest: Option<DateTime<Utc>>,
    /// The restore's time.
    restored_at: DateTime<Utc>,
}

impl Placement {
    /// From the times read of the events `runs` hold, of the types `reads`
    /// keeps ([`persistence::SerializableEvent::time_read`]).
    pub(crate) fn of<'a>(
        runs: impl IntoIterator<Item = &'a persistence::RunCheckpoint>,
        reads: impl Fn(&str) -> bool,
    ) -> Self {
        let mut by_type = rustc_hash::FxHashMap::<String, DateTime<Utc>>::default();
        for event in runs.into_iter().flat_map(held_events) {
            let Some(at) = event.time_read() else {
                continue;
            };
            if !reads(&event.event_type) {
                continue;
            }
            let latest = by_type.entry(event.event_type.clone()).or_insert(at);
            *latest = (*latest).max(at);
        }
        let latest = by_type.values().copied().max();
        Self {
            by_type,
            latest,
            restored_at: Utc::now(),
        }
    }

    /// Where an event of `event_type` stamped outside the clocks' range
    /// goes.
    fn at(&self, event_type: &str) -> DateTime<Utc> {
        self.by_type
            .get(event_type)
            .copied()
            .or(self.latest)
            .unwrap_or(self.restored_at)
    }
}

/// The events a run's checkpoint holds: taken, captured, taken by a closure
/// or waiting in an `and`.
fn held_events(
    rc: &persistence::RunCheckpoint,
) -> impl Iterator<Item = &persistence::SerializableEvent> {
    rc.stack
        .iter()
        .map(|entry| &entry.event)
        .chain(rc.captured.values())
        .chain(rc.kleene_events.iter().flatten())
        .chain(&rc.and_waiting)
}

/// [`held_events`] of each run of a pattern's checkpoint.
pub(crate) fn held_events_mut(
    cp: &mut persistence::SaseCheckpoint,
) -> impl Iterator<Item = &mut persistence::SerializableEvent> {
    let partitioned = cp.partitioned_runs.values_mut().flatten();
    cp.active_runs.iter_mut().chain(partitioned).flat_map(|rc| {
        rc.stack
            .iter_mut()
            .map(|entry| &mut entry.event)
            .chain(rc.captured.values_mut())
            .chain(rc.kleene_events.iter_mut().flatten())
            .chain(&mut rc.and_waiting)
    })
}

/// How many events `runs` hold stamped outside the clocks' range, each of
/// which a restore gives no usable time: once however many runs, or places
/// in a run, hold it. Two events alike in type, time and fields count once.
pub(crate) fn outside_the_clocks<'a>(
    runs: impl IntoIterator<Item = &'a persistence::RunCheckpoint>,
) -> u64 {
    let mut seen = rustc_hash::FxHashSet::default();
    for event in runs.into_iter().flat_map(held_events) {
        if !event.time_in_range() {
            seen.insert(event_key(event));
        }
    }
    seen.len() as u64
}

/// What tells an event a checkpoint holds from another: its type, its time
/// and its fields, in no order. A checkpoint can write the fields of one
/// event in one order in a run's stack and in another in what the run
/// captured.
fn event_key(event: &persistence::SerializableEvent) -> String {
    let mut fields: Vec<_> = event
        .fields
        .iter()
        .map(|(name, value)| (name, in_key_order(value)))
        .collect();
    fields.sort_by(|a, b| a.0.cmp(b.0));
    format!(
        "{:?}",
        (
            &event.event_type,
            event.timestamp_ms,
            event.timestamp_ns,
            fields
        )
    )
}

/// `value` with the entries of its maps, at every level, in the order of
/// their keys. A restore reads no value nested deeper than
/// `EngineCheckpoint::check_contents` allows.
fn in_key_order(value: &persistence::SerializableValue) -> persistence::SerializableValue {
    use persistence::SerializableValue as V;
    match value {
        V::Array(items) => V::Array(items.iter().map(in_key_order).collect()),
        V::Map(entries) => {
            let mut entries: Vec<_> = entries
                .iter()
                .map(|(key, value)| (key.clone(), in_key_order(value)))
                .collect();
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            V::Map(entries)
        }
        other => other.clone(),
    }
}

/// An event a run's checkpoint holds, as [`restored_run`] brings it back.
fn restored_event(
    se: &persistence::SerializableEvent,
    placement: &Placement,
) -> crate::event::Event {
    let mut event = crate::event::Event::from(se.clone());
    if !se.time_in_range() {
        varpulis_core::event_time::stamp(
            &mut event,
            varpulis_core::event_time::EventTime::Unreadable,
        );
        event.timestamp = placement.at(&se.event_type);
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
                alias: se.alias.as_deref().map(str::to_string),
            })
            .collect();

        let captured = self
            .captured
            .iter()
            .map(|(k, v)| (k.clone(), SerializableEvent::from(v.as_ref())))
            .collect();

        let kleene_events = self.kleene_capture.as_ref().map(|kc| {
            kc.events()
                .map(|e| SerializableEvent::from(e.as_ref()))
                .collect()
        });
        let closure_checkpoints = |taken: &KleeneCapture| {
            let closures = taken.by_closure().map(|(alias, events, truncated)| {
                persistence::ClosureCheckpoint {
                    alias: alias.map(str::to_string),
                    listed: events.len(),
                    truncated,
                    gone: taken.gone(alias).to_vec(),
                }
            });
            closures.collect()
        };
        let closures = self.kleene_capture.as_deref();
        let closures = closures.map_or_else(Vec::new, closure_checkpoints);

        let waiting = self.and_state.as_ref().map_or(&[][..], |and| &and.waiting);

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
            and_waiting: waiting
                .iter()
                .map(|w| SerializableEvent::from(w.event.as_ref()))
                .collect(),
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
            event_time_within_ns: self.event_time_within.map(persistence::span_ns),
            event_time_started_at_ns: self.event_time_started_at.map(time_range::nanos),
            event_time_deadline_ns: self.event_time_deadline.map(time_range::nanos),
            closures,
            and_waits_for: waiting.iter().map(|w| w.options.clone()).collect(),
            and_before_forbidden: self.and_state.as_ref().and_then(|and| and.before_forbidden),
            late_ns: (!self.late.is_zero()).then(|| persistence::span_ns(self.late)),
        }
    }

    fn from_checkpoint(rc: &persistence::RunCheckpoint) -> Self {
        restored_run(rc, &Placement::of(std::iter::once(rc), |_| true))
    }
}

/// A run restored from its checkpoint. An event it holds stamped outside
/// the clocks' range comes back with no usable time (`@time_unreadable`),
/// where `placement` places it.
fn restored_run(rc: &persistence::RunCheckpoint, placement: &Placement) -> Run {
    let stack: Vec<StackEntry> = rc
        .stack
        .iter()
        .map(|se| StackEntry {
            event: Arc::new(restored_event(&se.event, placement)),
            alias: se.alias.as_deref().map(Arc::from),
            timestamp: Timestamp::now(),
        })
        .collect();

    // The last event a step took is one its stack holds, unless a closure
    // took more than it lists: the run holds it once.
    let captured = rc
        .captured
        .iter()
        .map(|(alias, se)| {
            let is = |named: Option<&str>| named == Some(alias);
            let past_its_list =
                |c: &persistence::ClosureCheckpoint| is(c.alias.as_deref()) && c.truncated > 0;
            let held = if rc.closures.iter().any(past_its_list) {
                None
            } else {
                stack.iter().rfind(|entry| is(entry.alias.as_deref()))
            };
            let event = held.map_or_else(
                || Arc::new(restored_event(se, placement)),
                |entry| Arc::clone(&entry.event),
            );
            (alias.clone(), event)
        })
        .collect();

    // What its closures took: how many past those they list, and the events
    // of a closure whose stack has others under its alias, those of a step
    // beside it, or none. Those of the others are on the stack, where
    // `SaseEngine::resume_after_restore` finds them: read here too, each would
    // be built twice.
    let kleene_capture = rc.kleene_events.as_ref().map(|events| {
        let mut taken = KleeneCapture::new();
        let mut events = events.as_slice();
        for closure in &rc.closures {
            let (listed, rest) = events.split_at(closure.listed.min(events.len()));
            events = rest;
            let alias = closure.alias.as_deref();
            let named = stack.iter().filter(|entry| entry.alias.as_deref() == alias);
            let alone = named.count() == listed.len();
            let listed = if alone { &[] } else { listed };
            let listed = listed.iter();
            let listed = listed.map(|se| Arc::new(restored_event(se, placement)));
            taken.put_back(alias, listed, closure.truncated);
            taken.put_back_gone(alias, &closure.gone);
        }
        // Those left are of an older checkpoint, which does not say whose they
        // are. With none left, no closure opens.
        if !events.is_empty() {
            let events = events.iter();
            let events = events.map(|se| Arc::new(restored_event(se, placement)));
            taken.put_back(None, events, 0);
        }
        Box::new(taken)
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

    Run {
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
        and_state: restore_and_state(rc, placement),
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
        // Taken again at the first event that asks for it.
        fingerprint: Fingerprint::default(),
        late: std::time::Duration::from_nanos(rc.late_ns.unwrap_or(0)),
    }
}

/// The `and` a checkpointed run was inside, if any: its matched operands and
/// its waiting events.
fn restore_and_state(
    rc: &persistence::RunCheckpoint,
    placement: &Placement,
) -> Option<Box<AndState>> {
    if rc.and_completed.is_none() && rc.and_waiting.is_empty() {
        return None;
    }
    let mut and_state = AndState::from_completed(rc.and_completed.clone().unwrap_or_default());
    let waits_for = |at: usize| rc.and_waits_for.get(at).cloned().unwrap_or_default();
    let waiting = rc.and_waiting.iter().enumerate();
    and_state.waiting = waiting
        .map(|(at, held)| WaitingEvent {
            event: Arc::new(restored_event(held, placement)),
            options: waits_for(at),
        })
        .collect();
    if rc.and_anchored {
        and_state.anchor = and_state.waiting.first().map(|w| Arc::clone(&w.event));
    }
    and_state.after = rc.and_after_ns.map(DateTime::from_timestamp_nanos);
    and_state.before_forbidden = rc.and_before_forbidden;
    Some(Box::new(and_state))
}

/// Extension trait for checkpointing/restoring a SASE Engine.
pub trait SaseCheckpointExt {
    fn checkpoint(&self) -> persistence::SaseCheckpoint;
    fn restore(&mut self, cp: &persistence::SaseCheckpoint);
}

impl SaseCheckpointExt for SaseEngine {
    /// Create a checkpoint of the entire SASE engine state.
    fn checkpoint(&self) -> persistence::SaseCheckpoint {
        // Runs parked in the predicate index are active runs too, and so
        // are those kept past their end. They are written in creation order,
        // which a restore keeps (`Run::seq`): it numbers the runs in the
        // order written, and the clock sorts out those past their end again.
        let in_creation_order = |mut runs: Vec<&Run>| {
            runs.sort_by_key(|r| r.seq);
            runs.into_iter().map(|r| r.checkpoint()).collect()
        };
        let mut runs: Vec<&Run> = self.runs.iter().chain(self.parked_runs()).collect();
        let mut partitions: rustc_hash::FxHashMap<String, Vec<&Run>> = self
            .partitioned_runs
            .iter()
            .map(|(k, partition)| (k.snapshot_text(), partition.all_runs().collect()))
            .collect();
        for (key, run) in self.kept_runs() {
            match key {
                Some(key) => partitions.entry(key.snapshot_text()).or_default().push(run),
                None => runs.push(run),
            }
        }
        let active_runs = in_creation_order(runs);
        let partitioned_runs = partitions
            .into_iter()
            .map(|(k, runs)| (k, in_creation_order(runs)))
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
            type_clocks_ms: None,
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
            type_clocks_ns: None,
            total_and_events_evicted: self.total_and_events_evicted,
            layout: Some(self.layout()),
        }
    }

    /// Restore engine state from a checkpoint. An event a run holds stamped
    /// outside the clocks' range, which a snapshot written before the
    /// engine read times only inside that range can hold, comes back with
    /// no usable time (`@time_unreadable`), at the latest time read of its
    /// type that the pattern's runs hold, else of any type they hold, else
    /// at the restore's time. A program's restore places it by the runs of
    /// every pattern it restores (`Engine::restore_checkpoint`).
    fn restore(&mut self, cp: &persistence::SaseCheckpoint) {
        let runs = cp
            .active_runs
            .iter()
            .chain(cp.partitioned_runs.values().flatten());
        restore_placing(self, cp, &Placement::of(runs, |_| true));
    }
}

/// [`SaseCheckpointExt::restore`], an event a run holds stamped outside the
/// clocks' range placed by `placement`: a program's restore places it by
/// the runs of every pattern it restores.
pub(crate) fn restore_placing(
    engine: &mut SaseEngine,
    cp: &persistence::SaseCheckpoint,
    placement: &Placement,
) {
    // Every run is replaced. The predicate indexes are put back as the
    // checkpoint had them, once the runs are.
    engine.discard_parked_runs();
    // One that was cancelled is over.
    let goes_on = |rc: &&persistence::RunCheckpoint| !rc.invalidated;
    let runs = cp.active_runs.iter().filter(goes_on);
    engine.runs = runs.map(|rc| restored_run(rc, placement)).collect();

    // Each run goes back to the partition of the key on the event that
    // opened it. A snapshot taken before keys had a type gave a number
    // and a string of the same text one partition, and an event without
    // the key the partition "": the first two part, and a run an event
    // without the key opened is in no partition now, so it is dropped.
    let field = engine.partition_by().map(str::to_string);
    let mut texts: Vec<_> = cp.partitioned_runs.iter().collect();
    texts.sort_unstable_by_key(|(text, _)| *text);
    // The runs of each key, with a text it was under, and whether of another too.
    let mut partitions: rustc_hash::FxHashMap<PartitionKey, (&str, bool, Vec<Run>)> =
        rustc_hash::FxHashMap::default();
    let mut dropped: u64 = 0;
    for (text, runs) in texts {
        let runs = runs.iter().filter(goes_on);
        for run in runs.map(|rc| restored_run(rc, placement)) {
            let opened_by = run.stack.first().map(|entry| Arc::clone(&entry.event));
            // `EngineCheckpoint::check_partition_texts` refuses a text
            // naming a key nested too deep before a restore.
            let key = match (&field, opened_by) {
                (Some(field), Some(event)) => match PartitionKey::read(&event, field) {
                    Some(key) => key,
                    None => {
                        dropped += 1;
                        continue;
                    }
                },
                _ => match persistence::partition_key_from_text(text) {
                    Ok(key) => key,
                    Err(_) => {
                        dropped += 1;
                        continue;
                    }
                },
            };
            let of_the_key = partitions.entry(key);
            let (one, two_texts, runs) = of_the_key.or_insert((text, false, Vec::new()));
            *two_texts |= *one != text;
            runs.push(run);
        }
    }
    let partitions = partitions
        .into_iter()
        .map(|(key, (_, two_texts, mut runs))| {
            // `[7]` and `[7.0]`, of one key, were two: its runs go on in the order
            // that they began in, and those that began together in that of the texts.
            if two_texts {
                runs.sort_by_key(|run| run.event_time_started_at);
                for run in &mut runs {
                    run.seq = Run::next_seq();
                }
            }
            (key, runs.into())
        });
    engine.partitioned_runs = partitions.collect();

    engine.watermark = cp
        .watermark_ns
        .map(DateTime::from_timestamp_nanos)
        .or_else(|| cp.watermark_ms.map(time_range::from_millis));
    engine.max_timestamp = cp
        .max_timestamp_ns
        .map(DateTime::from_timestamp_nanos)
        .or_else(|| cp.max_timestamp_ms.map(time_range::from_millis));
    engine.total_runs_created = cp.total_runs_created;
    engine.total_runs_completed = cp.total_runs_completed;
    // The runs dropped before the snapshot, and those this restore
    // dropped.
    engine.total_runs_dropped = cp.total_runs_dropped.saturating_add(dropped);
    engine.total_runs_evicted = cp.total_runs_evicted;
    engine.total_steps_out_of_order = cp.total_steps_out_of_order;
    engine.total_and_events_evicted = cp.total_and_events_evicted;
    // Not in the checkpoint: rebuilt from the runs.
    engine.resume_after_restore();
    // Each index on or off as it was, whatever the number of runs now.
    let indexed: Option<rustc_hash::FxHashSet<_>> = cp.indexed_partitions.as_ref().map(|texts| {
        let keys = texts
            .iter()
            .map(|text| persistence::partition_key_from_text(text));
        keys.filter_map(Result::ok).collect()
    });
    engine.restore_predicate_indexes(cp.run_index_on, |key| {
        indexed.as_ref().map(|keys| keys.contains(key))
    });
}
