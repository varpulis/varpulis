//! A program gives, while its events come, what it gives when each of its
//! streams has all it will ever read before it gives anything
//! (`dispatch::Turns`).
//!
//! Random programs of two to six streams, each reading input events, results
//! of the streams before it, or both: filters, windows of every kind,
//! sequences, waits, closures, joins. Random events of three types, in time
//! order, many at one instant. Each program reads them all at the end of its
//! input, then as they come: one at a time, in batches, and with a snapshot
//! and a restore between two of them.

use super::Engine;
use crate::event::Event;
use crate::persistence::EngineCheckpoint;

/// A generator of numbers, the same for a seed everywhere.
struct Random(u64);

impl Random {
    /// A number below `n`.
    fn below(&mut self, n: u64) -> u64 {
        // SplitMix64.
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % n
    }

    fn of<T: Copy>(&mut self, items: &[T]) -> T {
        items[self.below(items.len() as u64) as usize]
    }

    /// `text`, or nothing, one time in `n`.
    fn sometimes(&mut self, n: u64, text: &'static str) -> &'static str {
        if self.below(n) == 0 {
            text
        } else {
            ""
        }
    }
}

/// The stream `nth` of a program whose streams are named from `s{first}` on,
/// which gives a key `k` and a value `v` made of those of what it reads and of
/// their order.
fn stream(random: &mut Random, first: u64, nth: u64) -> String {
    // A stream before it as often as an input.
    let read = |random: &mut Random| match random.below(2 * nth.max(1)) {
        before if before < nth => format!("s{}", first + before),
        _ => random.of(&["A", "B", "C"]).to_string(),
    };
    let (one, two, three) = (read(random), read(random), read(random));
    let nth = first + nth;
    let key = random.sometimes(3, "    .partition_by(k)\n");
    let same = |step: &str, random: &mut Random| match random.below(2) {
        0 => format!(" where k == {step}.k"),
        _ => String::new(),
    };
    let span = random.of(&[2, 3, 5, 8]);
    let late = random.sometimes(5, "    .watermark(out_of_order: 2s)\n");
    let folded =
        "    .aggregate(k: last(k), v: first(v) * 5 + last(v) * 3 + sum(v) + count())\n    \
                  .emit(k: k, v: v % 100003)\n";
    let source = match random.below(3) {
        0 => format!("merge(stream s{nth}a = {one}, stream s{nth}b = {two})"),
        _ => one.clone(),
    };
    let same_two = same("a", random);
    let same_three = same("a", random);
    let after = format!("{one} as a\n    -> {two}{same_two} as b\n");
    let ended = "    .emit(k: a.k, v: (a.v * 7 + b.v) % 100003)\n";
    match random.below(16) {
        0 => format!("stream s{nth} = {source}\n    .where(v % 3 != 0)\n    .emit(k: k, v: v + 1)\n"),
        1 => format!("stream s{nth} = {source}\n    .emit(k: k, v: v * 2)\n"),
        2 | 3 => format!("stream s{nth} = {source}\n{late}{key}    .window({span}s)\n{folded}"),
        4 => format!("stream s{nth} = {source}\n{late}{key}    .window({span}s, sliding: 1s)\n{folded}"),
        5 => format!("stream s{nth} = {source}\n{late}{key}    .window(session: {span}s)\n{folded}"),
        6 => format!("stream s{nth} = {source}\n{late}{key}    .window({span}s)\n    .emit(k: k, v: v + 2)\n"),
        7 => format!("stream s{nth} = {source}\n{key}    .window({span})\n{folded}"),
        8 | 9 => format!("stream s{nth} = {after}    .within({span}s)\n{ended}"),
        10 | 11 => format!(
            "pattern p{nth} = {one} as a\n    -> NOT {two}{same_two}\n    within {span}s\n\
             stream s{nth} = p{nth}\n{late}    .emit(k: a.k, v: a.v + 3)\n"
        ),
        12 => format!(
            "stream s{nth} = {one} as a\n    -> all {two}{same_two} as b\n    .within({span}s)\n    \
             .longest()\n    .emit(k: a.k, v: (a.v * 7 + b.v * 3 + count(b)) % 100003)\n"
        ),
        13 => format!(
            "pattern p{nth} = {one} as a\n    -> NOT {two}{same_two}\n    -> {three}{same_three} as b\n    \
             within {span}s\nstream s{nth} = p{nth}\n{ended}"
        ),
        14 => format!(
            "pattern p{nth} = {after}    -> NOT {three}{same_three}\n    within {span}s\n\
             stream s{nth} = p{nth}\n{ended}"
        ),
        _ => format!(
            "stream s{nth} = {}({one}, {two})\n    .on({one}.k == {two}.k)\n    .window({span}s)\n    \
             .emit(k: coalesce({one}.k, {two}.k), v: (coalesce({one}.v, 1) * 7 + coalesce({two}.v, 2)) % 100003)\n",
            random.of(&["join", "join", "left_join", "full_join"]),
        ),
    }
}

/// A program of the seed, its streams named from `s{first}` on.
fn program(random: &mut Random, first: u64) -> String {
    let streams = 2 + random.below(5);
    (0..streams)
        .map(|nth| stream(random, first, nth) + "\n")
        .collect()
}

/// Events in time order, many at one instant.
fn events(random: &mut Random) -> Vec<Event> {
    let mut at = chrono::DateTime::from_timestamp(1_600_000_000, 0).unwrap();
    let count = 20 + random.below(30);
    let event = |v| {
        at += chrono::Duration::milliseconds(random.of(&[0, 0, 500, 1000, 1000, 2000, 7000]));
        Event::new_at(random.of(&["A", "B", "C"]), at)
            .with_field("k", random.below(2) as i64)
            .with_field("v", v as i64)
    };
    (0..count).map(event).collect()
}

/// `program` loaded, or `None` when the checks refuse it.
fn loaded(vpl: &str) -> Option<Engine> {
    let program = varpulis_parser::parse(vpl).unwrap_or_else(|e| panic!("{vpl}\n{e}"));
    let mut engine = Engine::new_sync();
    engine.load_with_source(vpl, &program).ok()?;
    Some(engine)
}

/// `event` as its type, its time in seconds from the first of the inputs,
/// its key and its value.
fn line(event: &Event) -> String {
    let nanos = event.timestamp.timestamp_nanos_opt().unwrap() - 1_600_000_000_000_000_000;
    let field = |name| event.data.get(name).map_or("-".into(), ToString::to_string);
    let (k, v) = (field("k"), field("v"));
    format!("{}@{} k={k} v={v}", event.event_type, nanos as f64 / 1e9)
}

/// What `engine` gave since the last time, a line each.
fn given(engine: &mut Engine) -> Vec<String> {
    engine.take_collected_outputs().iter().map(line).collect()
}

/// What `vpl` gives for `events`, `batch` at a time, and at the end of the
/// input; from a snapshot of it from the event `cut` on.
fn live(vpl: &str, events: &[Event], batch: usize, cut: Option<usize>) -> Vec<String> {
    calls(vpl, events, batch, cut).concat()
}

/// What each call of [`live`] gives, the end of the input last.
fn calls(vpl: &str, events: &[Event], batch: usize, cut: Option<usize>) -> Vec<Vec<String>> {
    let mut engine = loaded(vpl).unwrap();
    let mut calls = Vec::new();
    for (nth, events) in events.chunks(batch).enumerate() {
        if cut == Some(nth) {
            let bytes = serde_json::to_vec(&engine.create_checkpoint()).unwrap();
            let checkpoint: EngineCheckpoint = serde_json::from_slice(&bytes).unwrap();
            engine = loaded(vpl).unwrap();
            engine.restore_checkpoint(&checkpoint).unwrap();
        }
        engine.process_batch_sync(events.to_vec()).unwrap();
        calls.push(given(&mut engine));
    }
    engine.flush_end_of_input_sync().unwrap();
    calls.push(given(&mut engine));
    calls
}

/// What `vpl` gives for `events` when each stream has all it reads before it
/// gives anything.
fn at_the_end(vpl: &str, events: &[Event]) -> Vec<String> {
    let mut engine = loaded(vpl).unwrap();
    engine.read_all_at_the_end(events.to_vec()).unwrap();
    given(&mut engine)
}

/// The program that runs and its events, shown when the test fails on them.
struct Case {
    seed: u64,
    vpl: String,
    events: Vec<Event>,
}

impl Drop for Case {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let events: Vec<_> = self.events.iter().map(line).collect();
            eprintln!("seed {}\n{}\n{}", self.seed, self.vpl, events.join("\n"));
        }
    }
}

/// `events` in the order they come when some of them come late.
fn late(random: &mut Random, events: &[Event]) -> Vec<Event> {
    let delay = |event: &Event| {
        let delay = random.of(&[0, 0, 0, 0, 1500, 4000, 11_000]);
        event.timestamp + chrono::Duration::milliseconds(delay)
    };
    let mut events: Vec<_> = events.iter().map(delay).zip(events).collect();
    events.sort_by_key(|(at, _)| *at);
    events.into_iter().map(|(_, event)| event.clone()).collect()
}

fn sorted(lines: &[String]) -> Vec<&String> {
    let mut lines: Vec<_> = lines.iter().collect();
    lines.sort();
    lines
}

/// Each program gives as its events come what it gives when it has them all,
/// whatever the batches they come in and wherever a restore cuts them. A
/// program in which nothing waits runs without turns: it is compared too.
#[test]
fn live_gives_what_the_end_of_the_input_gives() {
    let number = |name, or| std::env::var(name).map_or(or, |n| n.parse().unwrap());
    let (first, seeds) = (
        number("LIVE_ORDER_FIRST", 0),
        number("LIVE_ORDER_SEEDS", 200),
    );
    let (mut ran, mut in_turns, mut some) = (0, 0, 0);
    for seed in first..first + seeds {
        let mut random = Random(seed);
        let vpl = program(&mut random, 0);
        let events = events(&mut random);
        let Some(engine) = loaded(&vpl) else {
            continue;
        };
        let case = Case { seed, vpl, events };
        let (vpl, events) = (&case.vpl, &case.events);
        let right = at_the_end(vpl, events);
        ran += 1;
        in_turns += u64::from(engine.turns.is_some());
        some += u64::from(!right.is_empty());
        let one = live(vpl, events, 1, None);
        let missing: Vec<_> = right.iter().filter(|line| !one.contains(line)).collect();
        let more: Vec<_> = one.iter().filter(|line| !right.contains(line)).collect();
        assert_eq!(
            sorted(&one),
            sorted(&right),
            "missing {missing:?}, more {more:?}"
        );
        let batch = 2 + random.below(events.len() as u64 - 1) as usize;
        assert_eq!(live(vpl, events, batch, None), one, "{batch} at a time");
        let cut = random.below(events.len() as u64) as usize;
        let restored = live(vpl, events, 1, Some(cut));
        assert_eq!(restored, one, "restored before event {cut}");
        let events = late(&mut random, events);
        let events_as_they_come = events.iter().map(line).collect::<Vec<_>>().join("\n");
        let one = live(vpl, &events, 1, None);
        let batches = live(vpl, &events, batch, None);
        assert_eq!(
            batches, one,
            "{batch} at a time, some late:\n{events_as_they_come}"
        );
        let restored = live(vpl, &events, 1, Some(cut));
        assert_eq!(
            restored, one,
            "restored before event {cut}, some late:\n{events_as_they_come}"
        );
    }
    println!("{ran} programs, {in_turns} in turns, {some} give something");
    assert!(ran > seeds / 2 && in_turns > ran / 4 && some > ran / 2);
}

/// With fewer events waiting than a program needs, down to none, a stream
/// reads some of them before what was due before them, and each counts: a
/// program that counts none gives what it gives with no cap.
#[test]
fn what_a_stream_reads_before_its_time_is_counted() {
    let (mut early, mut changed) = (0, 0);
    for seed in 0..200 {
        let mut random = Random(seed);
        let vpl = program(&mut random, 0);
        let events = events(&mut random);
        let Some(mut engine) = loaded(&vpl) else {
            continue;
        };
        let case = Case { seed, vpl, events };
        let max = random.of(&[0, 0, 1, 3, 8]);
        engine.set_max_waiting(max);
        let mut lines = Vec::new();
        for event in &case.events {
            engine.process_batch_sync(vec![event.clone()]).unwrap();
            lines.extend(given(&mut engine));
            let most = engine.waiting().iter().map(|stream| stream.events).max();
            assert!(most.unwrap_or(0) <= max, "{most:?} wait, of {max} at most");
        }
        engine.flush_end_of_input_sync().unwrap();
        lines.extend(given(&mut engine));
        let read_early = engine.loss_counters().events_read_early;
        let differs = sorted(&lines) != sorted(&live(&case.vpl, &case.events, 1, None));
        assert!(read_early > 0 || !differs, "{max} at most");
        early += u32::from(read_early > 0);
        changed += u32::from(differs);
    }
    println!("{early} programs read early, {changed} give something else");
    assert!(early > 30 && changed > 10);
}

/// A snapshot changed by hand can hold the last number there is
/// ([`crate::persistence::WaitingCheckpoint`]): what comes after it is read and
/// given in the same order.
#[test]
fn a_count_at_its_end_stays_there() {
    let vpl = "\
stream s0 = A
    .window(10s)
    .aggregate(k: last(k), v: count())
    .emit(k: k, v: v)

stream s1 = s0 as a
    -> B as b
    .within(1m)
    .emit(k: b.k, v: a.v)
";
    let event = |of: &str, secs: i64| {
        let at = chrono::DateTime::from_timestamp(1_600_000_000 + secs, 0).unwrap();
        Event::new_at(of, at).with_field("k", secs)
    };
    let events = [("A", 1), ("B", 12), ("B", 13), ("A", 14), ("A", 25)];
    let events: Vec<Event> = events.map(|(of, secs)| event(of, secs)).into();
    let mut engine = loaded(vpl).unwrap();
    engine.process_batch_sync(events[..2].to_vec()).unwrap();
    let mut checkpoint = engine.create_checkpoint();
    checkpoint.waiting.as_mut().unwrap().numbers = u64::MAX;
    engine.restore_checkpoint(&checkpoint).unwrap();
    engine.process_batch_sync(events[2..].to_vec()).unwrap();
    engine.flush_end_of_input_sync().unwrap();
    let given = given(&mut engine);
    assert_eq!(given, live(vpl, &events, 1, None));
    assert_eq!(given[1..3], ["s1@12 k=12 v=1", "s1@13 k=13 v=1"]);
}

/// Programs side by side in one: each gives at each call what it gives alone,
/// in the same order, whether its streams take turns or not. And the call
/// gives it all in the order of the clock, as when every stream takes turns.
#[test]
fn programs_side_by_side_give_what_each_gives_alone() {
    let (mut ran, mut both, mut merged) = (0, 0, 0);
    for seed in 0..60 {
        let mut random = Random(seed + 1_000_000);
        let programs = 2 + random.below(3);
        let programs: Vec<_> = (0..programs)
            .map(|nth| (nth, program(&mut random, 10 * nth)))
            .filter(|(_, vpl)| loaded(vpl).is_some())
            .collect();
        let whole: String = programs.iter().map(|(_, vpl)| vpl.as_str()).collect();
        let Some(engine) = loaded(&whole).filter(|_| programs.len() > 1) else {
            continue;
        };
        let mut events = events(&mut random);
        if random.below(2) == 0 {
            events = late(&mut random, &events);
        }
        let case = Case {
            seed,
            vpl: whole,
            events,
        };
        let (whole, events) = (&case.vpl, &case.events);
        let batch = 1 + random.below(3) as usize;
        let cut = random.below(events.len() as u64) as usize;
        for (batch, cut) in [(1, None), (batch, None), (1, Some(cut))] {
            let given = calls(whole, events, batch, cut);
            for (nth, vpl) in &programs {
                let alone = calls(vpl, events, batch, None);
                let its = |line: &&String| {
                    let (stream, _) = line[1..].split_once('@').unwrap();
                    stream.parse::<u64>().unwrap() / 10 == *nth
                };
                for (call, (given, alone)) in given.iter().zip(&alone).enumerate() {
                    let given: Vec<_> = given.iter().filter(its).collect();
                    let alone: Vec<_> = alone.iter().collect();
                    assert_eq!(given, alone, "s{nth}0 on, call {call}, {batch} at a time");
                }
            }
        }
        ran += 1;
        let streams = engine.streams.values();
        let in_turns = streams.filter(|stream| stream.in_turns).count();
        if (1..engine.streams.len()).contains(&in_turns) {
            both += 1;
            merged += u32::from(all_in_turns(whole, events) == calls(whole, events, 1, None));
        }
    }
    println!("{ran} ran, {both} with streams of both kinds, {merged} in the order of turns");
    assert!(ran > 40 && both > 30 && merged > both * 9 / 10);
}

/// [`calls`] of `vpl` one event at a time, each of its streams in turns.
fn all_in_turns(vpl: &str, events: &[Event]) -> Vec<Vec<String>> {
    let mut engine = loaded(vpl).unwrap();
    engine.put_all_in_turns();
    let mut calls = Vec::new();
    for event in events {
        engine.process_batch_sync(vec![event.clone()]).unwrap();
        calls.push(given(&mut engine));
    }
    engine.flush_end_of_input_sync().unwrap();
    calls.push(given(&mut engine));
    calls
}
