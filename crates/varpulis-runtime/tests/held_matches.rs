//! What a match that waits keeps of the events its steps took.
//!
//! A closure gives a match for each event it takes, and a window can hold
//! thousands of them. Each keeps, of a step, the first event, the last and
//! how many there were; and all of them for a step that an expression of the
//! program reads more of. A snapshot shows what a match keeps.

mod common;

use std::sync::mpsc;

use chrono::DateTime;
use common::Engine;
use varpulis_runtime::event::Event;
use varpulis_runtime::persistence::SerializableEvent;

fn event(ty: &str, second: i64) -> Event {
    let at = DateTime::from_timestamp(second, 0).unwrap();
    Event::new_at(ty, at).with_field("price", second)
}

/// The matches of `S` that a window holds, after a `News` and five `Tick`s,
/// in a program whose other streams are `others`.
fn held(window: &str, others: &str) -> Vec<SerializableEvent> {
    let vpl = format!(
        "stream S = News as news -> all Tick as tick\n    .within(1m)\n\n\
         stream Held = {window}\n\n{others}"
    );
    let program = varpulis_parser::parse(&vpl).unwrap();
    let (tx, _results) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();
    for second in 0..6 {
        let ty = if second == 0 { "News" } else { "Tick" };
        engine.process(event(ty, second)).unwrap();
    }
    let mut checkpoint = engine.create_checkpoint();
    checkpoint.window_states.remove("Held").unwrap().events
}

/// How many events each match says that its step `tick` took, and how many
/// it holds.
fn of_tick(matches: &[SerializableEvent]) -> Vec<(usize, usize)> {
    let step = |held: &SerializableEvent| {
        let step = held.steps.iter().find(|step| step.name == "tick").unwrap();
        (step.count.unwrap(), step.events.len())
    };
    matches.iter().map(step).collect()
}

const WINDOW: &str = "S\n    .window(100)\n    .aggregate(x: last(@))\n    .emit(x: x)";

#[test]
fn a_match_that_waits_keeps_the_ends_of_a_step_unless_the_program_reads_more() {
    let ends = [(1, 1), (2, 2), (3, 2), (4, 2), (5, 2)];
    let all = [(1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];
    for (read, kept) in [
        ("news.price", ends),
        ("tick.price + tick.LEN", ends),
        ("count(tick) + first(tick).price + last(tick).price", ends),
        ("tick[0].price", all),
        ("sum(tick.price)", all),
        ("len(collect(tick))", all),
    ] {
        let matches = held(&WINDOW.replace('@', read), "");
        assert_eq!(of_tick(&matches), kept, "{read}");
    }
    // The match is the same wherever the program reads more of it.
    let window = WINDOW.replace('@', "news.price");
    for others in [
        "stream Other = S\n    .emit(x: sum(tick.price))\n",
        "fn total() -> any:\n    return sum(tick.price)\n",
    ] {
        assert_eq!(of_tick(&held(&window, others)), all, "{others}");
    }
}

/// A match names the events it took, and the snapshot writes each of them
/// once in it, for all the steps and the matches that took it.
#[test]
fn a_snapshot_writes_each_event_of_a_match_once() {
    let twice = "stream Twice = S as s -> S as t\n    .within(1m)\n";
    let window = "Twice\n    .window(100)\n    .aggregate(n: count())";
    let matches = held(window, twice);
    assert_eq!(matches.len(), 4);
    for held in &matches {
        // `s` and `t`, the `News` of both, and the ticks each keeps.
        let [s, t] = held.steps.as_slice() else {
            panic!("{:?}", held.steps);
        };
        assert_eq!((s.count, t.count), (Some(1), Some(1)));
        let types = held.taken.iter().map(|event| event.event_type.as_str());
        let mut written: Vec<_> = types
            .zip(held.taken.iter().map(|e| e.timestamp_ms))
            .collect();
        let events = written.len();
        written.sort_unstable();
        written.dedup();
        assert_eq!(written.len(), events, "{written:?}");
        // Each after those it is made of, and without a list of its own.
        for (place, event) in held.taken.iter().enumerate() {
            let mut of = event.steps.iter().flat_map(|step| &step.events);
            assert!(event.taken.is_empty() && of.all(|at| *at < place));
        }
    }
}
