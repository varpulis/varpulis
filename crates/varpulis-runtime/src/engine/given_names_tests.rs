//! A program that loads can give a value to each name it reads (E055).
//!
//! The validator answers on the syntax tree, from what each operator gives
//! the event after it. Over a family of programs, each a name read after no
//! operator, one or two, on a source that is an event of the outside, a
//! stream, a `merge()` of streams or the match of a pattern by key, it gives
//! the engine's answer: a program it accepts gives the name a value in some
//! output, and a program that E055 alone refuses, loaded without the
//! validator, gives it one in none.
//!
//! The events of the outside carry every name of the family, so that a name
//! without a value is one that an operator left out.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};

use varpulis_core::validate::{validate, Diagnostic, Severity};
use varpulis_core::Value;

use super::Engine;
use crate::event::Event;
use crate::event_file::EventFileParser;

/// The connector of the `.to()`s.
const BUS: &str = "connector Bus = nats(url: \"nats://h\")\n";

/// The streams the sources read.
const STREAMS: &str = "\
stream Chosen = A
    .select(v: 7, n: 8)
stream Told = A
    .emit(k: \"told\", v: 9)
stream Counted = A
    .partition_by(k)
    .window(2)
    .aggregate(n: count())
stream Passed = Told
    .where(v > 0)
stream Whole = A
    .where(v > 0)
    .emit()
stream Picked = A
    .select(v: 7, n: 8)
    .emit()
stream Both = merge(Chosen, Told)
    .emit()
";

/// What a stream reads, and the names its events are read under: that of
/// their type or of the stream they come from, of each branch of a merge,
/// and the alias.
const SOURCES: [(&str, &[&str]); 12] = [
    ("A", &["A"]),
    ("A as a", &["a", "A"]),
    ("Chosen", &["Chosen"]),
    ("Told", &["Told"]),
    ("Told as t", &["t", "Told"]),
    ("Counted", &["Counted"]),
    ("Passed", &["Passed"]),
    ("Whole", &["Whole"]),
    ("Picked", &["Picked"]),
    ("Both", &["Both"]),
    ("merge(Chosen, Told)", &["Chosen", "Told"]),
    ("merge(Chosen, A)", &["Chosen", "A"]),
];

/// The operators between the source and the read. Only the last one reads a
/// field, the key.
const OPERATORS: [&str; 5] = [
    ".select(v: 1, zz: 2)",
    ".select(k: \"k\")",
    ".window(2)\n    .aggregate(n: count())",
    ".where(1 < 2)",
    ".partition_by(k)\n    .window(2)\n    .aggregate(n: count())",
];

/// The names, all on each event of the outside, and the time and the type of
/// an event.
const NAMES: [&str; 7] = ["k", "v", "w", "n", "zz", "timestamp", "event_type"];

/// How a name is read. `@` is the name, bare or as `alias.name`; the output
/// that holds `out` tells that it had a value. The topic of a `.to()` is a bare
/// name, and an output of the `.to()` tells that it had one.
const READS: [&str; 6] = [
    ".to(Bus, topic: @)",
    ".emit(out: @)",
    ".select(out: @)\n    .emit(out: out)",
    ".where(@ != \"no\")\n    .emit(out: 1)",
    ".where(coalesce(@, \"none\") != \"none\")\n    .emit(out: 1)",
    ".where(@ is not null)\n    .emit(out: 1)",
];

/// A read of a step's event: in the condition of the step after it, and
/// after the match, which holds the field `x` of the step `s` as `s_x`. `@` is
/// the name.
const STEP_READS: [&str; 4] = [
    "-> B as b\n    .to(Bus, topic: s_@)",
    "-> B as b\n    .emit(out: s.@)",
    "-> B where s.@ != \"no\" as b\n    .emit(out: 1)",
    "-> B where coalesce(s.@, \"none\") != \"none\" as b\n    .emit(out: 1)",
];

/// The match of a pattern by the key `k`: read in its own stream, inline or
/// named, and by a stream below, past an `.emit()` with no field or not.
const MATCHES: [&str; 4] = [
    "stream R = A as a -> A as b\n    .partition_by(k)",
    "pattern P = A as a -> A as b partition by k\nstream R = P",
    "stream M = A as a -> A as b\n    .partition_by(k)\nstream R = M",
    "stream M = A as a -> A as b\n    .partition_by(k)\n    .emit()\nstream R = M",
];

/// A read of a match once more, by an aggregate over it.
const AGGREGATED: &str = ".window(1)\n    .aggregate(out: last(@))\n    .emit(out: out)";

/// The names read of a match: its key, fields of its steps under their
/// aliases or not, how many events one took, its own, and its time and type.
/// No field of it holds the events of a step.
const OF_A_MATCH: [&str; 17] = [
    "k",
    "v",
    "zz",
    "n",
    "a.k",
    "b.v",
    "a_v",
    "a.event_type",
    "b.timestamp",
    "a.LEN",
    "b.zz",
    "_count_a",
    "_first_a.v",
    "match_count",
    "stream",
    "timestamp",
    "event_type",
];

const EVENTS: &str = "\
@1s A { k: \"a\", v: 1, w: 2, n: 3, zz: 4 }
@2s A { k: \"a\", v: 2, w: 2, n: 3, zz: 4 }
@3s A { k: \"a\", v: 3, w: 2, n: 3, zz: 4 }
@4s A { k: \"a\", v: 4, w: 2, n: 3, zz: 4 }
@5s B { b: 1 }
";

/// Each program with the name it reads, as it is written.
fn programs() -> Vec<(String, String)> {
    let mut chains = vec![String::new()];
    for first in OPERATORS {
        chains.push(format!("\n    {first}"));
        for second in OPERATORS {
            chains.push(format!("\n    {first}\n    {second}"));
        }
    }
    let mut out = Vec::new();
    for name in NAMES {
        for (source, events) in SOURCES {
            for chain in &chains {
                for read in READS {
                    let of_the_event = events
                        .iter()
                        .filter(|_| !read.starts_with(".to("))
                        .map(|event| format!("{event}.{name}"));
                    for name in std::iter::once(name.to_string()).chain(of_the_event) {
                        out.push((
                            format!(
                                "{BUS}{STREAMS}stream R = {source}{chain}\n    {}\n",
                                read.replace('@', &name)
                            ),
                            name,
                        ));
                    }
                }
            }
        }
        for step in [
            "A", "Chosen", "Told", "Counted", "Passed", "Whole", "Picked", "Both",
        ] {
            for read in STEP_READS {
                let of_the_step = if read.contains("s_@") { "s_" } else { "s." };
                out.push((
                    format!(
                        "{BUS}{STREAMS}stream R = {step} as s\n    {}\n",
                        read.replace('@', name)
                    ),
                    format!("{of_the_step}{name}"),
                ));
            }
        }
    }
    for source in MATCHES {
        for chain in std::iter::once("").chain(OPERATORS) {
            let chain = match chain {
                "" => String::new(),
                chain => format!("\n    {chain}"),
            };
            for name in OF_A_MATCH {
                // A topic holds no `alias.name`.
                let reads = READS.iter().chain([&AGGREGATED]);
                for read in reads.filter(|read| !(read.starts_with(".to(") && name.contains('.'))) {
                    out.push((
                        format!("{BUS}{source}{chain}\n    {}\n", read.replace('@', name)),
                        name.to_string(),
                    ));
                }
            }
        }
    }
    out
}

/// What the validator and the engine say of a program.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Outcome {
    /// Accepted, and the name has a value.
    Read,
    /// Refused for the name, which has no value.
    Refused,
    /// Refused for the name, and the engine does not load the program.
    RefusedByBoth,
    /// Refused with other codes, or for the key too: nothing to compare.
    Other(String),
    /// Accepted, and the name has no value.
    Silent,
    /// Refused for the name, which has a value.
    WronglyRefused,
}

fn judge(vpl: &str, name: &str) -> Outcome {
    let program = varpulis_parser::parse(vpl).unwrap_or_else(|e| panic!("{vpl}\n{e}"));
    let checked = validate(vpl, &program);
    let errors: Vec<_> = checked
        .diagnostics
        .iter()
        .filter(|d| d.severity == Severity::Error)
        .collect();
    let codes: BTreeSet<&str> = errors.iter().filter_map(|d| d.code).collect();
    if codes.iter().any(|code| *code != "E055") {
        return Outcome::Other(codes.into_iter().collect::<Vec<_>>().join(" "));
    }
    let of_the_name = |d: &Diagnostic| d.message.starts_with(&format!("`{name}` "));
    if !errors.iter().all(|d| of_the_name(d)) {
        return Outcome::Other("E055, the key".to_string());
    }
    let refused = !errors.is_empty();

    let mut engine = Engine::new_sync();
    if engine.load_unchecked(&program).is_err() {
        return if refused {
            Outcome::RefusedByBoth
        } else {
            Outcome::Silent
        };
    }
    let events: Vec<Event> = EventFileParser::parse(EVENTS)
        .unwrap()
        .into_iter()
        .map(|timed| timed.event)
        .collect();
    let mut outputs = engine.process_batch_sync_collect(events).unwrap();
    engine.flush_end_of_input_sync().unwrap();
    outputs.extend(engine.take_collected_outputs());
    let by_its_topic = vpl.contains(".to(");
    let read = outputs
        .iter()
        .filter(|event| &*event.event_type == "R")
        .any(|event| by_its_topic || !matches!(event.get("out"), None | Some(Value::Null)));
    match (refused, read) {
        (false, true) => Outcome::Read,
        (true, false) => Outcome::Refused,
        (false, false) => Outcome::Silent,
        (true, true) => Outcome::WronglyRefused,
    }
}

#[test]
fn a_name_is_refused_exactly_when_no_output_can_give_it_a_value() {
    let programs = programs();
    // On threads: the parser waits for its own in steps of a few
    // milliseconds.
    let next = AtomicUsize::new(0);
    let judged: Vec<Vec<(Outcome, &(String, String))>> = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..16)
            .map(|_| {
                scope.spawn(|| {
                    let mut judged = Vec::new();
                    while let Some(program) = programs.get(next.fetch_add(1, Ordering::Relaxed)) {
                        judged.push((judge(&program.0, &program.1), program));
                    }
                    judged
                })
            })
            .collect();
        workers.into_iter().map(|w| w.join().unwrap()).collect()
    });
    let mut classes: BTreeMap<Outcome, usize> = BTreeMap::new();
    let mut against = Vec::new();
    for (outcome, (vpl, name)) in judged.into_iter().flatten() {
        if matches!(outcome, Outcome::Silent | Outcome::WronglyRefused) {
            against.push(format!("{outcome:?}, `{name}`\n{vpl}"));
        }
        *classes.entry(outcome).or_default() += 1;
    }
    eprintln!("{} programs", programs.len());
    for (outcome, count) in &classes {
        eprintln!("{count:>7}  {outcome:?}");
    }
    assert!(
        against.is_empty(),
        "{} programs:\n{}",
        against.len(),
        against
            .iter()
            .take(10)
            .map(String::as_str)
            .collect::<Vec<_>>()
            .join("\n")
    );
    // Each answer is given often.
    for outcome in [Outcome::Read, Outcome::Refused] {
        assert!(
            classes.get(&outcome).copied().unwrap_or(0) > 500,
            "{classes:?}"
        );
    }
}
