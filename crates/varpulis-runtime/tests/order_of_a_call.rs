//! The order of one call, on generated programs.
//!
//! An input event moves the clock of its type. What the clocks have passed
//! then closes, in time order, before any stream reads the event; and last
//! closes what the event itself made due, a wait it started behind the
//! clocks. Two things follow, for any program:
//!
//! - a stream that nothing reads changes nothing of what the others give:
//!   neither the results, nor their order, nor the call they come in;
//! - where one type feeds everything and comes in time order, a run gives as
//!   it reads its input what it gives at the end of it, when each stream has
//!   all it will ever read before it gives anything.

use chrono::{DateTime, Utc};
use varpulis_runtime::{Engine, Event};

fn at_ms(ms: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(1_600_010_000_000 + ms).unwrap()
}

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15))
    }

    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 16
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn pick<T: Copy>(&mut self, of: &[T]) -> T {
        of[self.below(of.len())]
    }
}

/// Lengths of windows and of `within`s: a few, so that streams often have
/// something due at one instant.
const LENGTHS: [&str; 6] = ["2s", "3s", "5s", "10s", "15s", "30s"];

/// The name of a stream, and its declaration with the pattern it reads if
/// any.
type Stream = (String, String);

/// Three to seven streams, over the input types `raw` and the streams before
/// them. `behind`: some hold their clock back with a `.watermark()`, or pass
/// on the events of a window at their own times.
fn streams(rng: &mut Rng, raw: &[&str], behind: bool) -> Vec<Stream> {
    let mut types: Vec<String> = raw.iter().map(|ty| (*ty).to_string()).collect();
    let mut made = Vec::new();
    for i in 0..3 + rng.below(5) {
        // Lean towards what the streams above give.
        let read = |rng: &mut Rng| {
            if types.len() > raw.len() && rng.below(3) > 0 {
                types[raw.len() + rng.below(types.len() - raw.len())].clone()
            } else {
                rng.pick(raw).to_string()
            }
        };
        let (from, other, third) = (read(rng), read(rng), read(rng));
        // The names come in another order than the streams.
        let name = format!("{}{i}", rng.pick(&["Sd", "Sm", "Sx"]));
        let (long, short) = (rng.pick(&LENGTHS), rng.pick(&["1s", "2s"]));
        let key = rng.pick(&["", ".partition_by(g)"]);
        let by_key = rng.pick(&["", "", " partition by g"]);
        let hold = if behind {
            rng.pick(&["", "", ".watermark(out_of_order: 6s)"])
        } else {
            ""
        };
        let aggregated = "\n    .aggregate(g: last(g), n: sum(n), c: count())\n    \
                          .emit(g: g, n: (n * 3 + c) % 10007)";
        let pattern = |steps: String, clauses: &str, n: &str| {
            format!(
                "pattern P{i} = {from} as x\n    {steps}\n    within {long}{by_key}\n\n\
                 stream {name} = P{i}{hold}{clauses}\n    .emit(g: x.g, n: {n})\n"
            )
        };
        let same = "where g == x.g";
        let declared = match rng.below(if behind { 16 } else { 15 }) {
            0 => format!("stream {name} = {from}{hold}.where(n % 3 != 0)\n"),
            1 => format!("stream {name} = {from}{hold}.where(n % 5 != 0).emit(g: g, n: n)\n"),
            2 | 3 => format!("stream {name} = {from}{hold}{key}.window({long}){aggregated}\n"),
            4 => format!(
                "stream {name} = {from}{hold}{key}.window({long}, sliding: {short}){aggregated}\n"
            ),
            5 => format!("stream {name} = {from}{hold}{key}.window(session: {long}){aggregated}\n"),
            6 => format!("stream {name} = {from}{key}.window(3){aggregated}\n"),
            7 | 8 => pattern(format!("-> NOT {other} {same}"), "", "x.n"),
            9 => pattern(
                format!("-> all {other} {same} as y"),
                ".longest()",
                "x.n * 7 + count(y)",
            ),
            10 | 11 => pattern(format!("-> {other} {same} as y"), "", "x.n * 7 + y.n"),
            12 => pattern(
                format!("-> {other} {same} as y -> NOT {third} {same}"),
                "",
                "x.n * 7 + y.n",
            ),
            13 => format!(
                "stream {name} = merge(stream {name}a = {from}, stream {name}b = {other})\
                 {hold}.window({long}){aggregated}\n"
            ),
            14 if from != other => format!(
                "stream {name} = join({from}, {other})\n    .on({from}.g == {other}.g)\n    \
                 .window({long})\n    .emit(g: {from}.g, n: ({from}.n * 31 + {other}.n) % 10007)\n"
            ),
            14 => pattern(format!("-> all {other} as y -> NOT {third}"), "", "x.n"),
            _ => format!("stream {name} = {from}{hold}.window({long}).emit(g: g, n: n)\n"),
        };
        types.push(name.clone());
        made.push((name, declared));
    }
    made
}

fn program(raw: &[&str], streams: &[Stream]) -> String {
    let events = raw
        .iter()
        .map(|ty| format!("event {ty}:\n    g: str\n    n: int\n"));
    let declared = streams.iter().map(|(_, declared)| declared.clone());
    events.chain(declared).collect::<Vec<_>>().join("\n")
}

/// Input events of the types `raw`, no two at one time, each type read as
/// far behind the others as `behind` picks for it, with some out of order.
fn input(rng: &mut Rng, raw: &[&str], behind: bool) -> Vec<Event> {
    let lags: Vec<i64> = raw
        .iter()
        .map(|_| {
            if behind {
                rng.pick(&[0, 0, 0, 7000])
            } else {
                0
            }
        })
        .collect();
    let mut at = 0;
    let mut events: Vec<(i64, Event)> = (0..45_i64)
        .map(|n| {
            at += rng.pick(&[100, 400, 1000, 2000, 2000, 5000, 12_000]) + 1;
            let ty = rng.below(raw.len());
            let late = if behind {
                rng.pick(&[0, 0, 0, 0, 9000])
            } else {
                0
            };
            let event = Event::new(raw[ty])
                .with_timestamp(at_ms(at))
                .with_field("g", rng.pick(&["j", "k"]))
                .with_field("n", n);
            (at + lags[ty] + late, event)
        })
        .collect();
    events.sort_by_key(|(read, _)| *read);
    events.into_iter().map(|(_, event)| event).collect()
}

fn shown(e: &Event) -> String {
    let mut fields: Vec<String> = e.data.iter().map(|(k, v)| format!("{k}={v}")).collect();
    fields.sort();
    let nanos = (e.timestamp - at_ms(0)).num_nanoseconds().unwrap();
    let (secs, nanos) = (nanos / 1_000_000_000, nanos % 1_000_000_000);
    format!("{} @{secs}.{nanos:09} {}", e.event_type, fields.join(" "))
}

/// What each call gives for `events`, one event a call, then `size` a call,
/// each with the end of the input; `None` when the load refuses the program.
fn calls(src: &str, events: &[Event], size: usize) -> Option<[Vec<Vec<String>>; 2]> {
    Some([run(src, 1, events, 1)?, run(src, 1, events, size)?])
}

/// What each call of `size` events gives, then the end of the input, on an
/// engine that has loaded the program `loads` times.
fn run(src: &str, loads: usize, events: &[Event], size: usize) -> Option<Vec<Vec<String>>> {
    let program = varpulis_parser::parse(src).unwrap_or_else(|e| panic!("{e:?}\n{src}"));
    let mut engine = Engine::new_sync();
    for _ in 0..loads {
        if let Err(e) = engine.load(&program) {
            assert!(e.to_string().contains("E017"), "{e}\n{src}");
            return None;
        }
    }
    let mut calls = Vec::new();
    for batch in events.chunks(size) {
        let out = engine.process_batch_sync_collect(batch.to_vec()).unwrap();
        calls.push(out.iter().map(shown).collect());
    }
    engine.flush_end_of_input_sync().unwrap();
    let out = engine.take_collected_outputs();
    calls.push(out.iter().map(shown).collect());
    Some(calls)
}

/// The calls that differ, for a failure.
fn unlike(got: &[Vec<String>], wanted: &[Vec<String>]) -> String {
    let calls = got.iter().zip(wanted).enumerate();
    let unlike: Vec<String> = calls
        .filter(|(_, (got, wanted))| got != wanted)
        .map(|(i, (got, wanted))| format!("call {i}: {got:#?}\nin place of {wanted:#?}"))
        .collect();
    unlike.join("\n")
}

/// A window, an absence or a session that nothing reads, over any type of
/// the program, first or last in it: the others give the same results, in the
/// same order and the same calls, one event at a time and in batches.
#[test]
fn a_stream_that_nothing_reads_changes_nothing() {
    const RAW: [&str; 3] = ["A", "B", "C"];
    let (mut programs, mut results) = (0, 0);
    for seed in 1..=150 {
        let mut rng = Rng::new(seed);
        let streams = streams(&mut rng, &RAW, true);
        let events = input(&mut rng, &RAW, true);
        let size = 2 + rng.below(8);
        let src = program(&RAW, &streams);
        let Some([alone, batches]) = calls(&src, &events, size) else {
            continue;
        };
        assert_eq!(
            batches.concat(),
            alone.concat(),
            "seed {seed}, by {size}\n{src}"
        );
        programs += 1;
        results += alone.concat().len();
        for kind in 0..3 {
            // Declared first, it reads an input type.
            let last = rng.below(2) == 0;
            let names: Vec<&str> = streams
                .iter()
                .filter(|_| last)
                .map(|(name, _)| name.as_str())
                .chain(RAW)
                .collect();
            let (from, other, long) = (rng.pick(&names), rng.pick(&names), rng.pick(&LENGTHS));
            let unread = match kind {
                0 => format!("stream Unread = {from}.window({long}).aggregate(c: count())\n"),
                1 => format!(
                    "pattern None = {from} as x -> NOT {other} within {long}\n\n\
                     stream Unread = None\n"
                ),
                _ => format!(
                    "stream Unread = {from}.partition_by(g).window(session: {long})\
                     .aggregate(c: count())\n"
                ),
            };
            let mut with = streams.clone();
            let place = if last { with.len() } else { 0 };
            with.insert(place, ("Unread".to_string(), unread));
            let src = program(&RAW, &with);
            let Some(got) = calls(&src, &events, size) else {
                continue;
            };
            for (got, wanted) in got.iter().zip([&alone, &batches]) {
                assert!(
                    got == wanted,
                    "seed {seed}, one or {size} a call\n{src}\n{}",
                    unlike(got, wanted)
                );
            }
        }
    }
    assert!(
        programs > 100 && results > 5000,
        "{programs} programs, {results} results"
    );
}

/// One type feeds every stream, in time order: the program gives as it reads
/// what it gives at the end when `A` is a window that holds the whole input
/// until then, and passes each event on at its own time.
#[test]
fn a_run_gives_as_it_reads_what_it_gives_at_the_end() {
    let (mut programs, mut results, mut live) = (0, 0, 0);
    for seed in 1..=300 {
        let mut rng = Rng::new(seed ^ 0x5EED);
        let streams = streams(&mut rng, &["A"], false);
        let events = input(&mut rng, &["A"], false);
        let src = program(&["A"], &streams);
        let size = 2 + rng.below(8);
        let refused = || panic!("seed {seed}\n{src}");
        let [as_read, batches] = calls(&src, &events, size).unwrap_or_else(refused);
        assert_eq!(
            batches.concat(),
            as_read.concat(),
            "seed {seed}, in batches\n{src}"
        );

        let mut held = streams.clone();
        let whole = "stream A = Raw.window(1000h)\n".to_string();
        held.insert(0, ("A".to_string(), whole));
        let src = program(&["Raw"], &held);
        let raw: Vec<Event> = events
            .iter()
            .cloned()
            .map(|mut event| {
                event.event_type = "Raw".into();
                event
            })
            .collect();
        let refused = || panic!("seed {seed}\n{src}");
        let [at_the_end, whole] = calls(&src, &raw, raw.len()).unwrap_or_else(refused);
        assert!(at_the_end[..raw.len()].concat().is_empty(), "{src}");
        assert_eq!(whole.concat(), at_the_end.concat(), "seed {seed}\n{src}");
        assert!(
            as_read.concat() == at_the_end.concat(),
            "seed {seed}\n{src}\n{}",
            unlike(&[as_read.concat()], &[at_the_end.concat()])
        );
        programs += 1;
        results += as_read.concat().len();
        live += as_read[..events.len()].concat().len();
    }
    assert!(
        programs == 300 && results > 15_000 && live * 10 > results * 9,
        "{programs} programs, {results} results, {live} before the end"
    );
}

/// At one instant, streams that do not read each other come in the order the
/// program declares them, whatever their names: when a pass closes them, when
/// an input event runs them, and at the end of the input. So a rule that
/// reads both gives the same.
#[test]
fn at_one_instant_the_streams_come_as_they_are_declared() {
    for (first, second) in [("Early", "Late"), ("Late", "Early")] {
        let mut src = "event A:\n    g: str\n    n: int\n\n".to_string();
        for name in [first, second] {
            src += &format!("stream {name} = A.window(10s).aggregate(n: sum(n)).emit(n: n)\n\n");
        }
        for name in [first, second] {
            src += &format!("stream Of{name} = A.where(n > 10).emit(n: n)\n\n");
        }
        src += &format!(
            "stream Both = {first} as x -> {second} as y\n    .within(1m)\n    .emit(n: x.n + y.n)\n"
        );
        let event = |n: i64, secs: i64| {
            Event::new("A")
                .with_timestamp(at_ms(secs * 1000))
                .with_field("n", n)
        };
        let input = [event(1, 0), event(2, 5), event(11, 12)];
        let [got, batch] = calls(&src, &input, input.len()).unwrap();
        assert_eq!(batch.concat(), got.concat(), "{src}");
        let got: Vec<Vec<String>> = got
            .into_iter()
            .map(|call| {
                let stream = |result: &String| result.split(' ').next().unwrap().to_string();
                call.iter().map(stream).collect()
            })
            .collect();
        let of = |name: &str| format!("Of{name}");
        let closed = [first.to_string(), second.to_string(), "Both".to_string()];
        let mut third = closed.to_vec();
        third.extend([of(first), of(second)]);
        assert_eq!(got, [vec![], vec![], third, closed.to_vec()], "{src}");
    }
}

/// A program loaded again on one engine gives what it gives loaded once, in
/// the same order: each stream takes the place of the one it replaces, at one
/// instant and among the timers.
#[test]
fn a_program_loaded_again_keeps_its_order() {
    const RAW: [&str; 2] = ["A", "B"];
    let mut results = 0;
    for seed in 1..=100 {
        let mut rng = Rng::new(seed ^ 0xA6A1);
        let streams = streams(&mut rng, &RAW, true);
        let events = input(&mut rng, &RAW, true);
        let src = program(&RAW, &streams);
        let Some(once) = run(&src, 1, &events, 1) else {
            continue;
        };
        let again = run(&src, 2, &events, 1).unwrap();
        assert!(
            again == once,
            "seed {seed}\n{src}\n{}",
            unlike(&again, &once)
        );
        results += once.concat().len();
    }
    assert!(results > 3000, "{results} results");

    let names: Vec<String> = (0..20).rev().map(|i| format!("Beat{i:02}")).collect();
    let timer = |name: &String| format!("stream {name} = timer(1s).emit(n: 1)\n\n");
    let timers = varpulis_parser::parse(&names.iter().map(timer).collect::<String>()).unwrap();
    let mut engine = Engine::new_sync();
    for load in ["first", "second"] {
        engine.load(&timers).unwrap();
        let order: Vec<String> = engine.get_timers().into_iter().map(|t| t.2).collect();
        let declared: Vec<String> = names.iter().map(|name| format!("Timer_{name}")).collect();
        assert_eq!(order, declared, "{load} load");
    }
}
