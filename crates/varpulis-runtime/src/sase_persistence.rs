//! Checkpointing and restore for SASE engine state.
//!
//! Extension traits that add checkpoint/restore to varpulis-sase types
//! using runtime persistence types.

use std::collections::BTreeMap;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use rustc_hash::{FxHashMap, FxHashSet};
use varpulis_core::event_time::TIME_UNREADABLE_FIELD;
use varpulis_core::{time_range, PartitionKey};
use varpulis_sase::{
    AndState, Fingerprint, HadTaken, KleeneCapture, OrFamily, ReadAhead, Run, SaseEngine,
    StackEntry, StepClocks, Timestamp, WaitingEvent,
};

use crate::event::SharedEvent;
use crate::persistence::{self, EventList, HeldEvent, SerializableEvent, SerializableValue};

/// Extension trait for checkpointing/restoring a SASE Run.
pub trait RunCheckpointExt {
    /// What the run holds, its events in `list`.
    fn checkpoint<'a>(&'a self, list: &mut EventList<'a>) -> persistence::RunCheckpoint;

    /// Restore a run from a checkpoint, `events` being those of the
    /// checkpoint's list ([`persistence::shared_events`]).
    fn from_checkpoint(rc: &persistence::RunCheckpoint, events: &[SharedEvent]) -> Self;
}

/// Give the runs of `patterns` the events they hold as they read them. Such an
/// event is a copy at the end of the list, `events`, which the runs that held
/// it hold in its place: a window, a join or a match that holds it too keeps it
/// as it was written.
///
/// One of a stream that only filters takes the type it has at the source of
/// that stream, which `source` gives: a step that names the stream is compiled
/// with it.
///
/// One stamped outside the clocks' range, which a snapshot written before the
/// engine read times only inside that range can hold, has no usable time
/// (`@time_unreadable`). It goes to the latest time read of its type that the
/// runs hold, `reads` saying of which types the engine keeps a time, else of
/// any type they hold, else to the restore's time. Live, the engine places such
/// an event at the latest time it read of the type, else of any type, else at
/// its arrival. A snapshot of v0.11.0 keeps none of those times, and the
/// restore knows only the times its runs hold: where the time reading the event
/// live uses is in no run, or a run holds a later one read after the event, the
/// restore places the event elsewhere.
///
/// Returns how many of the second kind there are, once however many runs hold
/// it. Two events alike in type, time and fields count once.
pub(crate) fn as_the_runs_read<'a, 's>(
    events: &mut Vec<SerializableEvent>,
    patterns: impl Iterator<Item = &'a mut persistence::SaseCheckpoint>,
    source: impl Fn(&str) -> Option<&'s str>,
    reads: impl Fn(&str) -> bool,
) -> u64 {
    let as_written =
        |event: &SerializableEvent| event.time_in_range() && source(&event.event_type).is_none();
    if events.iter().all(as_written) {
        return 0;
    }
    let mut copies: FxHashMap<usize, usize> = FxHashMap::default();
    let mut held: Vec<&mut HeldEvent> = patterns
        .flat_map(persistence::SaseCheckpoint::held_mut)
        .collect();
    for held in &mut held {
        let place = held.place();
        if as_written(&events[place]) {
            continue;
        }
        let copy = copies.entry(place).or_insert_with(|| {
            let mut copy = events[place].clone();
            if let Some(source) = source(&copy.event_type) {
                copy.event_type = source.to_string();
            }
            events.push(copy);
            events.len() - 1
        });
        **held = HeldEvent::At(*copy);
    }

    let mut latest: FxHashMap<String, DateTime<Utc>> = FxHashMap::default();
    for event in held.iter().map(|held| &events[held.place()]) {
        if let Some(at) = event.time_read().filter(|_| reads(&event.event_type)) {
            let latest = latest.entry(event.event_type.clone()).or_insert(at);
            *latest = (*latest).max(at);
        }
    }
    let of_any = latest.values().copied().max();
    let of_any = of_any.unwrap_or_else(Utc::now);
    let mut outside = FxHashSet::default();
    for copy in copies.into_values() {
        let event = &mut events[copy];
        if event.time_in_range() {
            continue;
        }
        outside.insert(event.key());
        let at = latest.get(&event.event_type).copied().unwrap_or(of_any);
        event.timestamp_ms = at.timestamp_millis();
        event.timestamp_ns = at.timestamp_nanos_opt();
        let unreadable = SerializableValue::Bool(true);
        (event.fields).insert(TIME_UNREADABLE_FIELD.to_string(), unreadable);
    }
    outside.len() as u64
}

impl RunCheckpointExt for Run {
    fn checkpoint<'a>(&'a self, list: &mut EventList<'a>) -> persistence::RunCheckpoint {
        let in_an_and = self.and_state.is_some();
        let mut held = |event: &'a SharedEvent| {
            HeldEvent::At(if in_an_and {
                list.place_named_twice(event)
            } else {
                list.place(event)
            })
        };
        let stack = self.stack.iter();
        let stack = stack.map(|se| persistence::StackEntryCheckpoint {
            event: held(&se.event),
            alias: se.alias.as_deref().map(str::to_string),
        });
        let stack = stack.collect();

        let closures = self.kleene_capture.as_deref().into_iter();
        let closures =
            closures.flat_map(|taken| taken.by_closure().map(move |closure| (taken, closure)));
        let closures =
            closures.map(
                |(taken, (alias, events, truncated))| persistence::ClosureCheckpoint {
                    alias: alias.map(str::to_string),
                    events: events.iter().map(&mut held).collect(),
                    truncated,
                    gone: taken.gone(alias).to_vec(),
                },
            );
        let closures = closures.collect();

        // By alias, so that what a closure took past its list has the same
        // place each time.
        let captured: BTreeMap<_, _> = self.captured.iter().collect();
        let captured = captured.into_iter();
        let captured = captured.map(|(alias, event)| (alias.clone(), held(event)));
        let captured = captured.collect();

        let waiting = self.and_state.as_ref().map_or(&[][..], |and| &and.waiting);
        let had_taken = self.had_taken();
        let had_taken = had_taken.map(|had| persistence::HadTakenCheckpoint {
            count: had.count,
            past: had.past.as_ref().map(&mut held),
        });
        let and_had_taken: Vec<_> = had_taken.collect();
        let and_closure_is_over = self.closure_is_over();
        let and_had_taken =
            (and_closure_is_over || !and_had_taken.is_empty()).then_some(and_had_taken);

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
            kleene_events: None,
            and_completed: self.and_state.as_ref().map(|a| a.completed.clone()),
            and_waiting: waiting.iter().map(|w| held(&w.event)).collect(),
            and_anchored: self.and_state.as_ref().is_some_and(|a| a.anchor.is_some()),
            or_families: self
                .or_families
                .iter()
                .map(|m| persistence::OrFamilyCheckpoint {
                    group: m.group,
                    family: m.family,
                    forked: m.forked.clone(),
                    rank: m.rank,
                    way: (m.way != 0).then_some(m.way),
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
            in_a_trend: persistence::TrendCheckpoint::of(self, and_had_taken.is_some()),
            and_had_taken,
            and_closure_is_over,
        }
    }

    fn from_checkpoint(rc: &persistence::RunCheckpoint, events: &[SharedEvent]) -> Self {
        let stack = rc.stack.iter().map(|se| StackEntry {
            event: se.event.of(events),
            alias: se.alias.as_deref().map(Arc::from),
            timestamp: Timestamp::now(),
        });
        let stack: Vec<StackEntry> = stack.collect();
        let captured = rc.captured.iter();
        let captured = captured.map(|(alias, event)| (alias.clone(), event.of(events)));

        let closures = rc.closures.iter().map(|closure| {
            let alias = closure.alias.as_deref();
            (alias, &closure.events, closure.truncated, &closure.gone[..])
        });
        // Whose these are, `SaseEngine::resume_after_restore` finds.
        let of_any = rc
            .kleene_events
            .iter()
            .map(|events| (None, events, 0, &[][..]));
        let mut taken = KleeneCapture::new();
        for (alias, listed, truncated, gone) in closures.chain(of_any) {
            taken.put_back(
                alias,
                listed.iter().map(|event| event.of(events)),
                truncated,
            );
            taken.put_back_gone(alias, gone);
        }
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
            captured: captured.collect(),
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
            base_stays: rc.in_a_trend.is_some_and(|trend| trend.base_stays),
            aside: rc.in_a_trend.is_some_and(|trend| trend.aside),
            pending_negations: Vec::new(),
            and_state: restore_and_state(rc, events),
            kleene_capture: (!taken.is_empty()).then(|| Box::new(taken)),
            // A fresh number, taken in checkpoint order: the checkpoint lists
            // runs in creation order, so the restored runs keep theirs.
            seq: Self::next_seq(),
            or_families: rc
                .or_families
                .iter()
                .map(|m| {
                    // Families and ways made after the restore must not take a
                    // number a restored run carries.
                    let way = m.way.unwrap_or(0);
                    OrFamily::reserve_past(m.family.max(way));
                    OrFamily {
                        group: m.group,
                        family: m.family,
                        forked: m.forked.clone(),
                        rank: m.rank,
                        way,
                    }
                })
                .collect(),
            latest_event_time,
            // `SaseEngine::restore_read_ahead` says it, as it does for those that wait.
            latest_event_place: 0,
            earliest_event_time,
            forbidden_let_pass: rc.forbidden_let_pass_ns.map(DateTime::from_timestamp_nanos),
            absences_from,
            // Taken again at the first event that asks for it.
            fingerprint: Fingerprint::default(),
            late: std::time::Duration::from_nanos(rc.late_ns.unwrap_or(0)),
        }
    }
}

/// The `and` a checkpointed run was inside, if any: its matched operands and
/// its waiting events.
fn restore_and_state(
    rc: &persistence::RunCheckpoint,
    events: &[SharedEvent],
) -> Option<Box<AndState>> {
    if rc.and_completed.is_none() && rc.and_waiting.is_empty() {
        return None;
    }
    let mut and_state = AndState::from_completed(rc.and_completed.clone().unwrap_or_default());
    let waits_for = |at: usize| rc.and_waits_for.get(at).cloned().unwrap_or_default();
    let had_taken = rc.and_had_taken.as_deref().unwrap_or_default();
    let waiting = rc.and_waiting.iter().enumerate();
    and_state.waiting = waiting
        .map(|(at, held)| WaitingEvent {
            event: held.of(events),
            options: waits_for(at),
            // `SaseEngine::restore_read_ahead` says it, once every run is back.
            place: 0,
            // Or `SaseEngine::resume_after_restore`, where the run does not.
            had_taken: had_taken.get(at).map(|had| HadTaken {
                count: had.count,
                past: had.past.as_ref().map(|event| event.of(events)),
            }),
        })
        .collect();
    if rc.and_anchored {
        and_state.anchor = and_state.waiting.first().map(|w| Arc::clone(&w.event));
    }
    and_state.after = rc.and_after_ns.map(DateTime::from_timestamp_nanos);
    and_state.before_forbidden = rc.and_before_forbidden;
    and_state.closure_is_over = rc.and_closure_is_over;
    Some(Box::new(and_state))
}

/// Extension trait for checkpointing/restoring a SASE Engine.
pub trait SaseCheckpointExt {
    /// Create a checkpoint of the entire SASE engine state, its events in
    /// `list`. What the pattern has read ahead of a source that lags is in it, but
    /// for what `clocks` have passed.
    fn checkpoint<'a>(
        &'a self,
        list: &mut EventList<'a>,
        clocks: &StepClocks<'_>,
    ) -> persistence::SaseCheckpoint;

    /// Restore engine state from a checkpoint, `events` being those of the
    /// checkpoint's list ([`persistence::shared_events`]).
    fn restore(&mut self, cp: &persistence::SaseCheckpoint, events: &[SharedEvent]);
}

impl SaseCheckpointExt for SaseEngine {
    fn checkpoint<'a>(
        &'a self,
        list: &mut EventList<'a>,
        clocks: &StepClocks<'_>,
    ) -> persistence::SaseCheckpoint {
        // Not here: how far behind each type comes, which the pattern sees near its
        // maximum of runs within a few events, and which runs have made room there.
        // At its maximum, a restored one can let go of other runs, and it does not
        // count those that left before if their events come.
        //
        // Runs parked in the predicate index are active runs too, and so
        // are those kept past their end. They are written in creation order,
        // which a restore keeps (`Run::seq`): it numbers the runs in the
        // order written, and the clock sorts out those past their end again.
        // One that its trend's group set aside says it (`Run::aside`).
        let mut in_creation_order = |mut runs: Vec<&'a Run>| {
            runs.sort_by_key(|r| r.seq);
            runs.into_iter().map(|r| r.checkpoint(list)).collect()
        };
        let mut runs: Vec<&Run> = self.runs.iter().chain(self.parked_runs()).collect();
        let mut partitions: BTreeMap<String, Vec<&Run>> = self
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
                let indexed = self.indexed_keys();
                let mut indexed: Vec<String> = indexed.map(PartitionKey::snapshot_text).collect();
                indexed.sort_unstable();
                indexed
            }),
            watermark_ns: self.watermark.map(time_range::nanos),
            max_timestamp_ns: self.max_timestamp.map(time_range::nanos),
            type_clocks_ns: None,
            total_and_events_evicted: self.total_and_events_evicted,
            layout: Some(self.layout()),
            read_ahead: self.read_ahead(clocks).map(|ahead| {
                let events = ahead.events.into_iter();
                let steps = ahead.steps.into_iter();
                let steps = steps.map(|(holds, cut)| persistence::StepAheadCheckpoint {
                    holds,
                    cut_ns: cut.map(time_range::nanos),
                });
                persistence::ReadAheadCheckpoint {
                    events: events
                        .map(|e| HeldEvent::At(list.place_named_twice(e)))
                        .collect(),
                    steps: steps.collect(),
                    given: ahead.given,
                }
            }),
        }
    }

    fn restore(&mut self, cp: &persistence::SaseCheckpoint, events: &[SharedEvent]) {
        // Every run is replaced. The predicate indexes are put back as the
        // checkpoint had them, once the runs are.
        self.discard_parked_runs();
        // One that was cancelled is over.
        let goes_on = |rc: &&persistence::RunCheckpoint| !rc.invalidated;
        let runs = cp.active_runs.iter().filter(goes_on);
        self.runs = runs.map(|rc| Run::from_checkpoint(rc, events)).collect();

        // Each run goes back to the partition of the key on the event that
        // opened it. A snapshot taken before keys had a type gave a number
        // and a string of the same text one partition, and an event without
        // the key the partition "": the first two part, and a run an event
        // without the key opened is in no partition now, so it is dropped.
        let field = self.partition_by().map(str::to_string);
        // The runs of each key, with a text it was under, and whether of another too.
        let mut partitions: FxHashMap<PartitionKey, (&str, bool, Vec<Run>)> = FxHashMap::default();
        let mut dropped: u64 = 0;
        for (text, runs) in persistence::in_order(&cp.partitioned_runs) {
            let runs = runs.iter().filter(goes_on);
            for run in runs.map(|rc| Run::from_checkpoint(rc, events)) {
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
        self.partitioned_runs = partitions.collect();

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
        self.total_and_events_evicted = cp.total_and_events_evicted;
        let ahead = cp.read_ahead.as_ref();
        self.restore_read_ahead(ahead.map(|ahead| {
            let steps = ahead.steps.iter();
            let steps = steps.map(|step| {
                let cut = step.cut_ns.map(DateTime::from_timestamp_nanos);
                (step.holds.clone(), cut)
            });
            ReadAhead {
                events: ahead.events.iter().map(|held| held.of(events)).collect(),
                steps: steps.collect(),
                given: ahead.given.clone(),
            }
        }));
        // Not in the checkpoint: rebuilt from the runs.
        self.resume_after_restore();
        // Each index on or off as it was, whatever the number of runs now.
        let indexed: Option<FxHashSet<_>> = cp.indexed_partitions.as_ref().map(|texts| {
            let keys = texts
                .iter()
                .map(|text| persistence::partition_key_from_text(text));
            keys.filter_map(Result::ok).collect()
        });
        self.restore_predicate_indexes(cp.run_index_on, |key| {
            indexed.as_ref().map(|keys| keys.contains(key))
        });
    }
}
