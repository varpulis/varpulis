//! Which alerts an absence gives, and in which call, against a model written
//! from the docs (When windows close, Absence), on generated programs: an
//! absence over what a chain of filters, merges, windows and patterns gives,
//! from three sources read at different paces, each in time order.
//!
//! The model takes what each absence read from the results of the streams
//! above it, in the order of the docs: what the clocks have ended comes
//! before the event that moved them. A forbidden event of the key, stamped
//! after the start and inside the `within`, cancels the wait, read before the
//! start or after; after it alone where [`Model::looks_back`] says so. What
//! only filters is read at its source, so an event that both starts a wait and
//! is forbidden starts it, and cancels those before it. A wait
//! left completes in the first call after which nothing that would cancel it
//! can still come before its deadline: [`Model::floor`] is the docs' clock, a
//! few lines with no engine in it.
//!
//! An absence below a window or another absence reads in time order: an event
//! waits for the results due before it. So over sources in step, or over any where
//! it looks back, it gives in all the alerts of one reading of the whole in time
//! order; and over any sources, none before the docs' clock has passed its deadline.

use std::collections::BTreeMap;

use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use varpulis_engine::{event_from_json, Emit, Event, Program};

const SECOND: i64 = 1_000_000_000;

fn midnight() -> DateTime<Utc> {
    "2026-01-01T00:00:00Z".parse().unwrap()
}

struct Rng(u64);

impl Rng {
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

/// The input event types; the streams are numbered after them.
const RAW: [&str; 3] = ["A", "B", "C"];

fn name(i: usize) -> String {
    RAW.get(i)
        .map_or_else(|| format!("S{i}"), |raw| (*raw).to_string())
}

/// What a stream does with what it reads. Lengths in seconds.
#[derive(Clone, Copy, Debug)]
enum Op {
    /// It only filters.
    Filter,
    Emit,
    /// With another stream.
    Merge(usize),
    /// Its events go on.
    Window(i64),
    Aggregate(i64),
    /// `x -> NOT` another `->` a third, by key, within so long.
    Between(usize, usize, i64),
    /// `x -> NOT` another, by key, within so long, with a `.not()` clause.
    Absence(usize, i64, Option<usize>),
}

#[derive(Clone, Copy, Debug)]
struct Stream {
    from: usize,
    op: Op,
    /// Its `.watermark()`, 0 for none.
    tolerance: i64,
    by_key: bool,
}

/// Two to six streams, each reading what comes before it, the last one an
/// absence.
fn streams(rng: &mut Rng) -> Vec<Stream> {
    let mut streams: Vec<Stream> = Vec::new();
    let count = 2 + rng.below(5);
    while streams.len() < count {
        let last = streams.len() + 1 == count;
        // Lean towards what the streams above give.
        let read = |rng: &mut Rng| {
            if !streams.is_empty() && rng.below(3) > 0 {
                RAW.len() + rng.below(streams.len())
            } else {
                rng.below(RAW.len())
            }
        };
        let (from, other) = (read(rng), read(rng));
        let clause = (rng.below(3) == 0).then(|| read(rng));
        let op = match if last { 9 } else { rng.below(11) } {
            0 | 1 => Op::Filter,
            3 | 4 if other != from => Op::Merge(other),
            2..=4 => Op::Emit,
            5 | 6 => Op::Window(rng.pick(&[3, 7, 20])),
            7 => Op::Aggregate(rng.pick(&[4, 9, 30])),
            8 => Op::Between(other, read(rng), rng.pick(&[5, 11, 26])),
            _ => Op::Absence(other, rng.pick(&[2, 5, 11, 26]), clause),
        };
        streams.push(Stream {
            from,
            op,
            tolerance: rng.pick(&[0, 0, 0, 6, 15]),
            by_key: rng.below(2) == 0,
        });
    }
    streams
}

fn only_filters(stream: &Stream) -> bool {
    matches!(stream.op, Op::Filter)
}

/// Each stream `S` has another, `T`, that shows what it gives: what a stream
/// that only filters lets through, and all of it in the order the streams
/// below read it.
fn program(streams: &[Stream]) -> String {
    let mut src = String::new();
    for raw in RAW {
        src += &format!("event {raw}:\n    k: str\n    n: int\n\n");
    }
    for (i, stream) in streams.iter().enumerate() {
        let (me, from) = (name(RAW.len() + i), name(stream.from));
        let tolerance = match stream.tolerance {
            0 => String::new(),
            secs => format!(".watermark(out_of_order: {secs}s)"),
        };
        let (by_key, by) = if stream.by_key {
            (".partition_by(k)", " partition by k")
        } else {
            ("", "")
        };
        src += &match stream.op {
            Op::Filter => format!("stream {me} = {from}{tolerance}.where(n % 3 != 0)\n\n"),
            Op::Emit => {
                format!("stream {me} = {from}{tolerance}.where(n % 5 != 0).emit(k: k, n: n)\n\n")
            }
            Op::Merge(other) => format!(
                "stream {me} = merge({from}, {}){tolerance}.emit(k: k, n: n)\n\n",
                name(other)
            ),
            Op::Window(secs) => format!(
                "stream {me} = {from}{tolerance}{by_key}.window({secs}s).emit(k: k, n: n)\n\n"
            ),
            Op::Aggregate(secs) => format!(
                "stream {me} = {from}{tolerance}{by_key}.window({secs}s)\n    \
                 .aggregate(k: last(k), n: max(n)).emit(k: k, n: n)\n\n"
            ),
            Op::Between(other, third, secs) => format!(
                "pattern P{i} = {from} as x -> NOT {} where k == x.k\n    \
                 -> {} where k == x.k as y within {secs}s{by}\n\n\
                 stream {me} = P{i}{tolerance}.emit(k: x.k, n: x.n)\n\n",
                name(other),
                name(third)
            ),
            Op::Absence(other, secs, clause) => format!(
                "pattern P{i} = {from} as x -> NOT {} where k == x.k within {secs}s{by}\n\n\
                 stream {me} = P{i}{tolerance}{}.emit(k: x.k, n: x.n)\n\n",
                name(other),
                clause.map_or(String::new(), |i| format!(
                    ".not({} where k == x.k)",
                    name(i)
                ))
            ),
        };
        src += &format!("stream T{} = {me}.emit(k: k, n: n)\n\n", RAW.len() + i);
    }
    src
}

/// An event a stream reads: an input event, or a result.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Item {
    /// Its type, or its stream.
    of: usize,
    k: String,
    n: i64,
    /// Nanoseconds from midnight.
    at: i64,
}

/// Input events, each type in time order, read as far behind the others as
/// `lags` says, in seconds. No two carry one time.
fn input(rng: &mut Rng, lags: [i64; 3]) -> Vec<Item> {
    let mut at = 0;
    let mut items: Vec<Item> = (0..30 + rng.below(30) as i64)
        .map(|n| {
            at += rng.pick(&[0, 1, 1, 2, 3, 5, 12]) * SECOND;
            Item {
                of: rng.below(RAW.len()),
                k: rng.pick(&["j", "k", "k"]).to_string(),
                n,
                at: at + n * 7_000_000,
            }
        })
        .collect();
    items.sort_by_key(|item| item.at + lags[item.of] * SECOND);
    items
}

fn event(item: &Item) -> Event {
    let at = midnight() + TimeDelta::nanoseconds(item.at);
    let json = serde_json::json!({
        "@timestamp": at.to_rfc3339_opts(SecondsFormat::Nanos, true),
        "k": item.k,
        "n": item.n,
    });
    event_from_json(RAW[item.of], json.to_string().as_bytes()).unwrap()
}

fn items(out: &[Emit]) -> Vec<Item> {
    out.iter()
        .filter(|emit| emit.stream.starts_with('T'))
        .map(|emit| Item {
            of: emit.stream[1..].parse().unwrap(),
            k: emit.event.get_str("k").unwrap().to_string(),
            n: emit.event.get_int("n").unwrap(),
            at: (emit.event.timestamp - midnight())
                .num_nanoseconds()
                .unwrap(),
        })
        .collect()
}

/// A wait of an absence.
#[derive(Debug)]
struct Wait {
    k: String,
    n: i64,
    since: i64,
    deadline: i64,
}

/// Where the sources stand, and the waits still open.
struct Model<'a> {
    streams: &'a [Stream],
    /// The latest time read of each input type.
    clocks: [Option<i64>; 3],
    /// The latest time each absence read.
    read: Vec<Option<i64>>,
    open: Vec<Vec<Wait>>,
    /// What came in and what the streams gave, in the order it came.
    came: Vec<Item>,
    /// The alerts of the absences that read in time order.
    given: Vec<Item>,
}

impl<'a> Model<'a> {
    fn new(streams: &'a [Stream]) -> Self {
        Self {
            streams,
            clocks: [None; 3],
            read: vec![None; streams.len()],
            open: streams.iter().map(|_| Vec::new()).collect(),
            came: Vec::new(),
            given: Vec::new(),
        }
    }

    /// Whether a window or an absence, which hold what time gives, is above
    /// `stream`.
    fn waits(&self, stream: &Stream) -> bool {
        let reads = self.reads(stream).into_iter();
        reads.filter_map(|i| self.stream(i)).any(|above| {
            matches!(above.op, Op::Window(_) | Op::Aggregate(_) | Op::Absence(..))
                || self.waits(above)
        })
    }

    /// What `stream` reads, a pattern step by step, its `.not()` last.
    fn reads(&self, stream: &Stream) -> Vec<usize> {
        match stream.op {
            Op::Filter | Op::Emit | Op::Window(_) | Op::Aggregate(_) => vec![stream.from],
            Op::Merge(other) => vec![stream.from, other],
            Op::Between(other, third, _) => vec![stream.from, other, third],
            Op::Absence(other, _, clause) => {
                [stream.from, other].into_iter().chain(clause).collect()
            }
        }
    }

    /// What a step that names `i` reads, and whether it filters it: a stream
    /// that only filters is read at its source, up the chain of those above it.
    fn read_as(&self, i: usize) -> (usize, bool) {
        match self.stream(i) {
            Some(stream) if only_filters(stream) => (self.read_as(stream.from).0, true),
            _ => (i, false),
        }
    }

    /// How far behind that source the filters on the way to it hold it.
    fn behind(&self, i: usize) -> i64 {
        match self.stream(i) {
            Some(stream) if only_filters(stream) => {
                stream.tolerance * SECOND + self.behind(stream.from)
            }
            _ => 0,
        }
    }

    /// The time the deadlines of a pattern have passed, of its `steps` the
    /// first one and those that can cancel a wait: the slowest of the sources
    /// of the latter, each held back by the step furthest behind it.
    fn deadlines(&self, steps: &[usize]) -> Option<i64> {
        let source = |i: usize| self.read_as(i).0;
        let floors = steps[1..].iter().map(|&i| {
            let of = steps.iter().filter(|&&step| source(step) == source(i));
            let behind = of.map(|&step| self.behind(step)).max()?;
            Some(self.floor(source(i))? - behind)
        });
        floors.collect::<Option<Vec<i64>>>()?.into_iter().min()
    }

    fn stream(&self, i: usize) -> Option<&Stream> {
        self.streams.get(i.checked_sub(RAW.len())?)
    }

    /// The time that nothing `i` still gives is dated before: the slowest
    /// clock of the input types feeding it, held back by each stream on the
    /// way by its tolerance, and by the length of its window when the
    /// window's events go on. `None` while one of the types has not been
    /// read.
    fn floor(&self, i: usize) -> Option<i64> {
        let Some(stream) = self.stream(i) else {
            return self.clocks[i];
        };
        let span = match stream.op {
            Op::Window(secs) => secs,
            _ => 0,
        };
        let held = (stream.tolerance + span) * SECOND;
        Some(self.slowest(&self.reads(stream))? - held)
    }

    /// The slowest [`Self::floor`] of `reads`.
    fn slowest(&self, reads: &[usize]) -> Option<i64> {
        let floors = reads.iter().map(|&i| self.floor(i));
        floors.collect::<Option<Vec<i64>>>()?.into_iter().min()
    }

    /// The input types feeding `i`.
    fn sources(&self, i: usize) -> Vec<usize> {
        let Some(stream) = self.stream(i) else {
            return vec![i];
        };
        let reads = self.reads(stream).into_iter();
        reads.flat_map(|i| self.sources(i)).collect()
    }

    /// Whether what the absence `stream` read before a start can cancel it. Not
    /// with a `.not()` clause. Where it forbids the type that starts it, only if
    /// that type can come behind its own events.
    fn looks_back(&self, stream: &Stream) -> bool {
        match stream.op {
            Op::Absence(other, _, None) => {
                self.read_as(other).0 != self.read_as(stream.from).0
                    || stream.tolerance > 0
                    || self.can_lag(other)
                    || self.can_lag(stream.from)
            }
            _ => false,
        }
    }

    /// Whether what `i` gives goes by several raw types, or is held back.
    fn can_lag(&self, i: usize) -> bool {
        let Some(stream) = self.stream(i) else {
            return false;
        };
        let mut sources = self.sources(i);
        sources.sort_unstable();
        sources.dedup();
        sources.len() > 1
            || stream.tolerance > 0
            || matches!(stream.op, Op::Window(_) | Op::Aggregate(_))
            || self
                .reads(stream)
                .into_iter()
                .any(|read| self.can_lag(read))
    }

    /// What an absence of `stream` makes of `item`, the waits `open` as it
    /// reads it, after those of `before`.
    fn read(&self, stream: &Stream, open: &mut Vec<Wait>, item: &Item, before: &[&Item]) {
        let Op::Absence(other, secs, clause) = stream.op else {
            return;
        };
        let takes = |i: usize, item: &Item| {
            let (of, filters) = self.read_as(i);
            item.of == of && !(filters && item.n % 3 == 0)
        };
        // An event that starts a wait does not cancel it.
        if takes(other, item) || clause.is_some_and(|i| takes(i, item)) {
            open.retain(|wait| wait.k != item.k || item.at < wait.since || item.at > wait.deadline);
        }
        if takes(stream.from, item) {
            let (since, deadline) = (item.at, item.at + secs * SECOND);
            let cancels = |read: &&Item| {
                takes(other, read) && read.k == item.k && since < read.at && read.at <= deadline
            };
            if self.looks_back(stream) && before.iter().any(cancels) {
                return;
            }
            open.push(Wait {
                k: item.k.clone(),
                n: item.n,
                since,
                deadline,
            });
        }
    }

    /// Whether the absence `stream` reads `item`, as [`Self::read`] takes it.
    fn is_read(&self, stream: &Stream, item: &Item) -> bool {
        let mut reads = self.reads(stream).into_iter();
        matches!(stream.op, Op::Absence(..)) && reads.any(|i| self.read_as(i).0 == item.of)
    }

    /// The clock that ends the waits of the absence `i`; at the end of the
    /// input, `ended`, the latest time of what it reads and of its sources.
    fn clock(&self, i: usize, ended: bool) -> Option<i64> {
        let stream = &self.streams[i];
        if ended {
            let sources = self.sources(RAW.len() + i);
            let latest = sources.iter().filter_map(|&raw| self.clocks[raw]).max();
            return latest.max(self.read[i]);
        }
        self.deadlines(&self.reads(stream))
            .map(|floor| floor - stream.tolerance * SECOND)
    }

    /// The alerts of the absence `i` for the waits of `open` that `clock` has
    /// passed, which are done.
    fn done(i: usize, open: &mut Vec<Wait>, clock: Option<i64>) -> Vec<Item> {
        let done = |wait: &Wait| clock.is_some_and(|clock| wait.deadline < clock);
        let alerts = open.iter().filter(|wait| done(wait)).map(|wait| Item {
            of: RAW.len() + i,
            k: wait.k.clone(),
            n: wait.n,
            at: wait.deadline,
        });
        let alerts = alerts.collect();
        open.retain(|wait| !done(wait));
        alerts
    }

    /// The results of the absences in a call that read `event`, none for the
    /// end of the input, and gave `results`: of those that read as events
    /// come. The others give none before its time.
    fn call(&mut self, event: Option<&Item>, results: &[Item]) -> Vec<Item> {
        if let Some(event) = event {
            self.clocks[event.of] = self.clocks[event.of].max(Some(event.at));
        }
        let ended = |item: &&Item| event.is_none_or(|event| item.at < event.at);
        let before = results.iter().filter(ended);
        let after = results.iter().filter(|item| !ended(item));
        let came: Vec<Item> = before.chain(event).chain(after).cloned().collect();
        let mut wanted = Vec::new();
        for (i, stream) in self.streams.iter().enumerate() {
            if !matches!(stream.op, Op::Absence(..)) {
                continue;
            }
            let mut open = std::mem::take(&mut self.open[i]);
            let waits = self.waits(stream);
            let is_read = |item: &&Item| self.is_read(stream, item);
            let mut read: Vec<&Item> = self.came.iter().filter(is_read).collect();
            let already = read.len();
            read.extend(came.iter().filter(is_read));
            for (nth, item) in read.iter().enumerate().skip(already) {
                self.read[i] = self.read[i].max(Some(item.at));
                if !waits {
                    self.read(stream, &mut open, item, &read[..nth]);
                }
            }
            let clock = self.clock(i, event.is_none());
            wanted.extend(Self::done(i, &mut open, clock));
            self.open[i] = open;
            if waits {
                let given = results.iter().filter(|item| item.of == RAW.len() + i);
                self.given.extend(given.cloned());
                let early = |item: &&Item| clock.is_none_or(|clock| item.at >= clock);
                let early: Vec<_> = results
                    .iter()
                    .filter(|item| item.of == RAW.len() + i)
                    .filter(early)
                    .collect();
                assert!(early.is_empty(), "before the clock, {clock:?}: {early:?}");
            }
        }
        self.came.extend(came);
        wanted.sort();
        wanted
    }

    /// Once the input has ended: the alerts of each absence that reads in
    /// time order, and those of one reading of all that came to it in that
    /// order. An absence that a tie decides, two events of one key at one
    /// instant, is left out, and one that does not look back unless the sources
    /// are `in_step`.
    fn in_time_order(&self, in_step: bool) -> Vec<(Vec<Item>, Vec<Item>)> {
        let absences = self.streams.iter().enumerate();
        let absences = absences.filter(|(_, stream)| matches!(stream.op, Op::Absence(..)));
        let absences = absences.filter(|(_, stream)| in_step || self.looks_back(stream));
        let waits = absences.filter(|(_, stream)| self.waits(stream));
        let alerts = waits.filter_map(|(i, stream)| {
            let mut read: Vec<&Item> = self.came.iter().collect();
            read.retain(|item| self.is_read(stream, item));
            read.sort_by_key(|item| (item.at, item.k.clone()));
            let tie = |two: &[&Item]| (two[0].at, &two[0].k) == (two[1].at, &two[1].k);
            if read.windows(2).any(tie) {
                return None;
            }
            let mut open = Vec::new();
            for (nth, item) in read.iter().enumerate() {
                self.read(stream, &mut open, item, &read[..nth]);
            }
            let mut wanted = Self::done(i, &mut open, self.clock(i, true));
            let given = self.given.iter().filter(|item| item.of == RAW.len() + i);
            let mut given: Vec<Item> = given.cloned().collect();
            given.sort();
            wanted.sort();
            Some((given, wanted))
        });
        alerts.collect()
    }
}

/// The results of each call for `events`, `size` a call, then the end of the
/// input, with a restart from a snapshot before the call `restart`.
fn calls(src: &str, events: &[Item], size: usize, restart: Option<usize>) -> Vec<Vec<Item>> {
    let mut program = Program::compile(src).unwrap_or_else(|e| panic!("{e}\n{src}"));
    let mut calls = Vec::new();
    for (call, batch) in events.chunks(size).enumerate() {
        if restart == Some(call) {
            let snapshot = program.snapshot().unwrap();
            program = Program::compile(src).unwrap();
            program.restore(&snapshot).unwrap();
        }
        let batch = batch.iter().map(event).collect();
        calls.push(items(&program.feed_batch(batch).unwrap()));
    }
    calls.push(items(&program.end_of_input().unwrap()));
    calls
}

/// Each absence of a generated program gives the alerts of the model, each
/// in the call of the model where nothing waits; the same in batches and
/// after a restart.
#[test]
fn an_absence_gives_an_alert_once_nothing_can_still_cancel_it() {
    let (mut live, mut at_the_end, mut on_an_absence) = (0, 0, 0);
    let mut in_order = 0;
    for seed in 1..=350_u64 {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let streams = streams(&mut rng);
        let src = program(&streams);
        let lags = [0; 3].map(|_| rng.pick(&[0, 0, 0, 8, 40]));
        let events = input(&mut rng, lags);
        let one_by_one = calls(&src, &events, 1, None);
        let absence = |of: usize| {
            of.checked_sub(RAW.len())
                .is_some_and(|i| matches!(streams[i].op, Op::Absence(..)))
        };
        // Nothing keeps a stream behind the others, nor gives events late.
        let in_step = streams
            .iter()
            .all(|stream| stream.tolerance == 0 && !matches!(stream.op, Op::Window(_)));
        let mut model = Model::new(&streams);
        for (call, results) in one_by_one.iter().enumerate() {
            let wanted = model.call(events.get(call), results);
            let mut given: Vec<Item> = results
                .iter()
                .filter(|result| absence(result.of))
                .filter(|result| !model.waits(&streams[result.of - RAW.len()]))
                .cloned()
                .collect();
            given.sort();
            assert_eq!(
                given,
                wanted,
                "seed {seed}, call {call} of {}, lags {lags:?}, still open {:?}\n{src}{}",
                events.len(),
                model.open,
                log(&events, &one_by_one)
            );
            if in_step {
                // All the streams together: what the clocks have ended, then
                // what the event itself gives.
                assert!(
                    results.is_sorted_by_key(|r| r.at),
                    "seed {seed}, call {call}: out of time order\n{src}{}",
                    log(&events, &one_by_one)
                );
            }
            if call < events.len() {
                live += wanted.len();
            } else {
                at_the_end += wanted.len();
            }
        }
        for (given, wanted) in model.in_time_order(lags == [0; 3]) {
            in_order += wanted.len();
            assert_eq!(
                given,
                wanted,
                "seed {seed}, lags {lags:?}, in time order\n{src}{}",
                log(&events, &one_by_one)
            );
        }
        on_an_absence += streams
            .iter()
            .filter(|stream| matches!(stream.op, Op::Absence(other, ..) if absence(other)))
            .count();

        let restart = Some(rng.below(events.len()));
        assert_eq!(
            calls(&src, &events, 1, restart),
            one_by_one,
            "seed {seed}, restarted\n{src}"
        );
        let size = 2 + rng.below(9);
        assert_eq!(
            calls(&src, &events, size, None).concat(),
            one_by_one.concat(),
            "seed {seed}, {size} at a time\n{src}"
        );
    }
    assert!(
        live > 1000 && at_the_end > 150 && on_an_absence > 15 && in_order > 150,
        "{live} alerts live, {at_the_end} at the end, {in_order} in time order, \
         {on_an_absence} absences of an absence"
    );
}

/// The input and what each call gave, for a failure.
fn log(events: &[Item], calls: &[Vec<Item>]) -> String {
    let shown = |item: &Item| {
        let at = item.at as f64 / SECOND as f64;
        format!("{} {} {} @{at}", name(item.of), item.k, item.n)
    };
    let mut log = String::new();
    for (call, results) in calls.iter().enumerate() {
        log += &format!("{call}: {}\n", events.get(call).map_or("end".into(), shown));
        for result in results {
            log += &format!("        {}\n", shown(result));
        }
    }
    log
}

/// What an absence gives, and a closure that ends its pattern, and in which
/// order, do not depend on how far the source of what cancels or extends it
/// is read behind the others.
#[test]
fn a_wait_gives_the_same_results_however_far_behind_its_source_is_read() {
    let forms = [
        ("an input type", "", "Card"),
        ("a filter", "stream Paid = Card.where(n % 3 != 0)", "Paid"),
        ("a merge", "stream Paid = merge(Cash, Card)", "Paid"),
        (
            "a window whose events go on",
            "stream Paid = Card.window(1m).emit(id: id)",
            "Paid",
        ),
        (
            "a window's count",
            "stream Paid = Card.partition_by(id).window(1m)\n    \
             .aggregate(id: last(id), n: count()).emit(id: id)",
            "Paid",
        ),
        (
            "an absence",
            "pattern Kept = Cash as c -> NOT Card where id == c.id within 1m\n\n\
             stream Paid = Kept.emit(id: c.id)",
            "Paid",
        ),
    ];
    const TYPES: [&str; 3] = ["Order", "Cash", "Card"];
    let mut rng = Rng(0x5EED_0007);
    let mut at = 0;
    let events: Vec<(usize, i64, i64)> = (0..600)
        .map(|n| {
            at += rng.pick(&[1, 4, 9, 20]) * SECOND;
            (rng.below(TYPES.len()), at + n * 1_000_000, n)
        })
        .collect();
    for (form, streams, paid) in forms {
        let mut src = String::new();
        for event_type in TYPES {
            src += &format!("event {event_type}:\n    id: str\n    n: int\n\n");
        }
        src += &format!(
            "{streams}

pattern Unpaid = Order as o -> NOT {paid} where id == o.id within 5m

stream Alert = Unpaid.emit(n: o.n, payments: 0)

stream Receipt = Order as o -> all {paid} where id == o.id as p
    .within(5m)
    .longest()
    .emit(n: o.n, payments: count(p))
"
        );
        let mut by_lag = BTreeMap::new();
        for lag in [0, 60, 300, 900] {
            let mut read = events.clone();
            read.sort_by_key(|&(ty, at, _)| {
                if TYPES[ty] == "Card" {
                    at + lag * SECOND
                } else {
                    at
                }
            });
            let mut program = Program::compile(&src).unwrap_or_else(|e| panic!("{e}\n{src}"));
            let mut out = Vec::new();
            for (ty, at, n) in read {
                let time = midnight() + TimeDelta::nanoseconds(at);
                let json = serde_json::json!({
                    "@timestamp": time.to_rfc3339_opts(SecondsFormat::Millis, true),
                    "id": format!("o{}", n * 7 % 12),
                    "n": n,
                });
                let json = json.to_string();
                out.extend(program.feed_json(TYPES[ty], json.as_bytes()).unwrap());
            }
            out.extend(program.end_of_input().unwrap());
            for stream in ["Alert", "Receipt"] {
                let results: Vec<(DateTime<Utc>, Option<i64>, Option<i64>)> = out
                    .iter()
                    .filter(|emit| emit.stream == stream)
                    .map(|Emit { event, .. }| {
                        let int = |field| event.get_int(field);
                        (event.timestamp, int("n"), int("payments"))
                    })
                    .collect();
                by_lag.insert((stream, lag), results);
            }
        }
        for (&(stream, lag), results) in &by_lag {
            // A closure takes its events in time order: what it takes of two
            // sources depends on how one comes behind the other.
            if (form, stream) == ("a merge", "Receipt") {
                continue;
            }
            let in_step = &by_lag[&(stream, 0)];
            assert_eq!(results, in_step, "{form}, {stream}, read {lag} s behind");
            assert!(
                (10..190).contains(&results.len()),
                "{form}, {stream}: {} results",
                results.len()
            );
            assert!(results.is_sorted(), "{form}, {stream}: out of time order");
        }
    }
}
