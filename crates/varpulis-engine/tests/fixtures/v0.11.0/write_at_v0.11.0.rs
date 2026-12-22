//! Writes the snapshots in this directory, with Varpulis v0.11.0 (adc18f90).
//!
//! Each program `<name>.vpl` is fed the first `<cut>` events of
//! `events.txt`, or of `<name>.events.txt` when it has events of its own,
//! one at a time, and its engine's checkpoint is written as
//! `<name>.<cut>.json` and as `<name>.<cut>.msgpack`. `layout.json` and
//! `layout.msgpack` hold the checkpoint of `layout.vpl` after 8 events,
//! each part a checkpoint of v0.11.0 has in it, and each field of its
//! pattern's state and runs that the events leave at its default given a
//! value of its own: read at another field's place, such a field reads a
//! value that differs. v0.11.0 has no `varpulis-engine` crate: the
//! checkpoint is the runtime's, written by its codec, as a host built on it
//! writes it. The events go through the runtime's async path, the one that
//! feeds a join.
//!
//! To write them again, check out v0.11.0, put this file at `src/main.rs`
//! of a package next to its `crates` directory, with this `Cargo.toml` and
//! v0.11.0's `Cargo.lock`, and run `cargo run -- <this directory>`:
//!
//! ```toml
//! [package]
//! name = "v011-writer"
//! version = "0.0.0"
//! edition = "2021"
//! publish = false
//!
//! [workspace]
//!
//! [dependencies]
//! varpulis-core = { path = "../crates/varpulis-core" }
//! varpulis-parser = { path = "../crates/varpulis-parser" }
//! varpulis-runtime = { path = "../crates/varpulis-runtime", default-features = false, features = ["async-runtime", "binary-codec"] }
//! chrono = "0.4"
//! tokio = { version = "1", features = ["macros", "rt", "sync"] }
//! ```

use std::path::Path;

use chrono::DateTime;
use varpulis_core::Value;
use varpulis_runtime::codec::{serialize, CheckpointFormat};
use varpulis_runtime::engine::Engine;
use varpulis_runtime::event::Event;
use varpulis_runtime::persistence::{EngineCheckpoint, SerializableEvent, SerializableValue};

/// The programs, and after how many events each is snapshotted.
const PROGRAMS: [&str; 4] = ["sequence", "keyed", "absence", "closure"];
const CUTS: [usize; 2] = [4, 8];

/// The program `layout.*` is written from, and after how many events.
const LAYOUT: (&str, usize) = ("layout", 8);

/// The programs fed events of their own, `<name>.events.txt`, and after how
/// many of them each is snapshotted.
const OWN_EVENTS: [(&str, usize); 6] = [
    ("outside", 3),
    ("refused", 3),
    ("absent", 2),
    ("unbounded", 1),
    ("placed", 4),
    ("unrefunded", 2),
];

/// `checkpoint` written as `<stem>.json` and as `<stem>.msgpack`.
fn write(dir: &Path, stem: &str, checkpoint: &EngineCheckpoint) {
    for (extension, format) in [
        ("json", CheckpointFormat::Json),
        ("msgpack", CheckpointFormat::MessagePack),
    ] {
        let bytes = serialize(checkpoint, format).expect("serialize");
        std::fs::write(dir.join(format!("{stem}.{extension}")), bytes).expect("write");
    }
}

/// Each field of a pattern's state that the runs of [`LAYOUT`] leave at
/// its default, given a value no field next to it holds.
fn every_field_set(checkpoint: &mut EngineCheckpoint, event: &Event) {
    for sase in checkpoint.sase_states.values_mut() {
        sase.watermark_ms = Some(1);
        sase.max_timestamp_ms = Some(2);
        sase.total_runs_dropped = 3;
        sase.total_runs_evicted = 4;
        for run in &mut sase.active_runs {
            run.event_time_started_at_ms = Some(5);
            run.event_time_deadline_ms = Some(6);
            run.partition_key = Some(SerializableValue::String("p".to_string()));
            run.invalidated = true;
            run.pending_negation_count = 7;
            run.kleene_events = Some(vec![SerializableEvent::from(event)]);
        }
        let runs = sase.active_runs.clone();
        sase.partitioned_runs.insert("p".to_string(), runs);
    }
}

/// `events.txt`: a type, a time and `name=value` fields on each line; a
/// value that reads as an integer is one, any other a string.
fn events(text: &str) -> Vec<Event> {
    text.lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .map(|line| {
            let mut words = line.split_whitespace();
            let event_type = words.next().expect("a type");
            let at = DateTime::parse_from_rfc3339(words.next().expect("a time"))
                .expect("an RFC 3339 time")
                .to_utc();
            words.fold(Event::new_at(event_type, at), |event, field| {
                let (name, value) = field.split_once('=').expect("name=value");
                let value = value
                    .parse::<i64>()
                    .map_or_else(|_| Value::Str(value.into()), Value::Int);
                event.with_field(name, value)
            })
        })
        .collect()
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let dir = std::env::args()
        .nth(1)
        .expect("the directory of the fixtures");
    let dir = Path::new(&dir);
    let shared = events(&std::fs::read_to_string(dir.join("events.txt")).unwrap());
    let snapshots = PROGRAMS
        .iter()
        .flat_map(|&name| CUTS.map(|cut| (name, cut)));
    for (name, cut) in snapshots.chain([LAYOUT]).chain(OWN_EVENTS) {
        let fed = if OWN_EVENTS.contains(&(name, cut)) {
            let own = dir.join(format!("{name}.events.txt"));
            events(&std::fs::read_to_string(own).unwrap())
        } else {
            shared.clone()
        };
        let source = std::fs::read_to_string(dir.join(format!("{name}.vpl"))).unwrap();
        let program = varpulis_parser::parse(&source).expect("parse");
        let (results, mut taken) = tokio::sync::mpsc::channel(64);
        let mut engine = Engine::new(results);
        engine.load(&program).expect("load");
        for event in &fed[..cut] {
            engine.process(event.clone()).await.expect("process");
            while taken.try_recv().is_ok() {}
        }
        // The offset of the last event a source gave the engine, as a
        // source that keeps offsets records it.
        engine
            .source_offsets_handle()
            .lock()
            .unwrap()
            .insert("feed".to_string(), [(0, cut as i64 - 1)].into());
        let mut checkpoint = engine.create_checkpoint();
        if (name, cut) == LAYOUT {
            every_field_set(&mut checkpoint, &fed[0]);
            write(dir, name, &checkpoint);
        } else {
            write(dir, &format!("{name}.{cut}"), &checkpoint);
        }
    }
}
