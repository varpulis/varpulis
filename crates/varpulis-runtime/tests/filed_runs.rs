//! What a pattern gives does not depend on how its open runs are filed.
//!
//! Drawn patterns read drawn streams, whose types can lag, twice: once where
//! every event visits every open run, once where the runs are filed by what
//! they wait for (`SaseEngine::with_predicate_index`). After each event both
//! have given the same matches, in the same order, and count and hold the same.
//! At times both are saved: the snapshots are the same, and each goes on in the
//! other's place.
//!
//! `VARPULIS_CASES=<how many>` draws more patterns (`VARPULIS_FLOODS`, more of those
//! that are flooded), `VARPULIS_SEED=<from>` others.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::Value as Json;
use varpulis_core::{Event, Value};
use varpulis_runtime::engine::evaluator::RuntimeExprEvaluator;
use varpulis_runtime::persistence::{shared_events, EventList};
use varpulis_runtime::sase_persistence::SaseCheckpointExt;
use varpulis_sase::{
    BackpressureStrategy, CompareOp, HeldAhead, MatchResult, Predicate, SaseEngine, SasePattern,
    SelectionStrategy, StepClocks, INDEX_BY_TYPE_OFF_RUNS, INDEX_BY_TYPE_ON_RUNS,
};

/// xorshift64*: deterministic, no dependency.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: u64) -> u64 {
        (self.next() >> 32) % n
    }

    /// Once in `n` times.
    fn once_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }

    fn of<T: Copy>(&mut self, all: &[T]) -> T {
        all[self.below(all.len() as u64) as usize]
    }
}

/// The types of the steps; `N` is that of the absences, and nothing reads `X`.
const TYPES: [&str; 4] = ["A", "B", "C", "D"];
const ALL: [&str; 6] = ["A", "B", "C", "D", "N", "X"];

/// A pattern being drawn: the names that its steps have so far.
struct Drawing<'r> {
    rng: &'r mut Rng,
    /// Those that a later step can read.
    names: Vec<String>,
    /// How many names it has given.
    given: usize,
}

impl Drawing<'_> {
    fn name(&mut self) -> String {
        self.given += 1;
        format!("s{}", self.given)
    }

    /// A condition, one time in four none: on the event alone, or on that of a
    /// step in `of`.
    fn condition(&mut self, of: &[String]) -> Option<Predicate> {
        let one = |rng: &mut Rng| {
            if of.is_empty() || rng.once_in(3) {
                return Predicate::Compare {
                    field: "v".into(),
                    op: CompareOp::Ge,
                    value: Value::Int(rng.below(4) as i64),
                };
            }
            let (field, op) = rng.of(&[
                ("k", CompareOp::Eq),
                ("k", CompareOp::Eq),
                ("v", CompareOp::Gt),
                ("v", CompareOp::Le),
                ("v", CompareOp::NotEq),
            ]);
            Predicate::CompareRef {
                field: field.into(),
                op,
                ref_alias: of[rng.below(of.len() as u64) as usize].clone(),
                ref_field: field.into(),
            }
        };
        match self.rng.below(4) {
            0 | 1 => None,
            2 => Some(one(self.rng)),
            _ => {
                let (left, right) = (one(self.rng), one(self.rng));
                Some(Predicate::And(Box::new(left), Box::new(right)))
            }
        }
    }

    /// A step on an event of a drawn type, its condition reading `of`.
    fn event(&mut self, name: String, of: &[String]) -> SasePattern {
        SasePattern::Event {
            event_type: self.rng.of(&TYPES).into(),
            predicate: self.condition(of),
            alias: Some(name),
        }
    }

    /// A plain step.
    fn step(&mut self) -> SasePattern {
        let (name, of) = (self.name(), self.names.clone());
        let step = self.event(name.clone(), &of);
        self.names.push(name);
        step
    }

    /// An `and` of two to four operands. One can read the steps before, and the
    /// siblings on one side of it; one can be an `or`.
    fn and(&mut self) -> SasePattern {
        let names: Vec<String> = (0..2 + self.rng.below(3)).map(|_| self.name()).collect();
        let (backwards, reads_siblings) = (self.rng.once_in(2), self.rng.once_in(2));
        let operands: Vec<SasePattern> = (0..names.len())
            .map(|at| {
                let mut of = self.names.clone();
                if reads_siblings {
                    of.extend_from_slice(if backwards {
                        &names[at + 1..]
                    } else {
                        &names[..at]
                    });
                }
                let one = self.event(names[at].clone(), &of);
                if !self.rng.once_in(5) {
                    return one;
                }
                let other = self.event(names[at].clone(), &of);
                SasePattern::Or(Box::new(one), Box::new(other))
            })
            .collect();
        self.names.extend(names);
        let both = |left, right| SasePattern::And(Box::new(left), Box::new(right));
        operands.into_iter().reduce(both).unwrap()
    }

    /// Either of two steps, which no later step reads.
    fn or(&mut self) -> SasePattern {
        let of = self.names.clone();
        let [left, right] = [(); 2].map(|()| {
            let name = self.name();
            Box::new(self.event(name, &of))
        });
        SasePattern::Or(left, right)
    }

    fn absence(&mut self) -> SasePattern {
        let of = self.names.clone();
        SasePattern::Not(Box::new(SasePattern::Event {
            event_type: "N".into(),
            predicate: self.condition(&of),
            alias: None,
        }))
    }

    /// One to three parts, with an absence between two or at the end, and the
    /// time they have.
    fn pattern(&mut self) -> SasePattern {
        let parts = 1 + self.rng.below(3);
        let mut steps = Vec::new();
        let mut closure = false;
        for part in 0..parts {
            if part > 0 && self.rng.once_in(8) {
                steps.push(self.absence());
            }
            steps.push(match self.rng.below(12) {
                0..=5 => self.and(),
                6 => self.or(),
                7 if part > 0 && !closure => {
                    closure = true;
                    SasePattern::KleenePlus(Box::new(self.step()))
                }
                _ => self.step(),
            });
        }
        if steps.len() == 1 && !matches!(steps[0], SasePattern::And(..)) {
            steps.push(self.step());
        }
        if self.rng.once_in(6) {
            steps.push(self.absence());
        }
        let within = Duration::from_secs(4 + self.rng.below(30));
        SasePattern::Within(Box::new(SasePattern::Seq(steps)), within)
    }
}

/// A drawn pattern, and how its engine reads.
struct Program {
    pattern: SasePattern,
    strategy: SelectionStrategy,
    partitioned: bool,
    latest: bool,
    most: usize,
    at_the_most: BackpressureStrategy,
    watermark: Option<Duration>,
    /// It goes by the clocks of its steps.
    clocks: bool,
    /// The types that can come behind their own events.
    lags: Vec<&'static str>,
}

impl Program {
    fn draw(rng: &mut Rng) -> Self {
        let pattern = Drawing {
            rng: &mut *rng,
            names: Vec::new(),
            given: 0,
        }
        .pattern();
        Self {
            pattern,
            strategy: rng.of(&[
                SelectionStrategy::SkipTillAnyMatch,
                SelectionStrategy::SkipTillAnyMatch,
                SelectionStrategy::SkipTillNextMatch,
            ]),
            partitioned: rng.once_in(3),
            latest: rng.once_in(3),
            most: if rng.once_in(2) {
                3 + rng.below(12) as usize
            } else {
                10_000
            },
            at_the_most: match rng.below(3) {
                0 => BackpressureStrategy::Drop,
                1 => BackpressureStrategy::EvictOldest,
                _ => BackpressureStrategy::EvictLeastProgress,
            },
            watermark: (rng.once_in(4)).then(|| Duration::from_secs(1 + rng.below(8))),
            clocks: !rng.once_in(4),
            lags: ALL.into_iter().filter(|_| rng.once_in(4)).collect(),
        }
    }

    /// `filed`: the runs are, none are, or as many runs as there are say it.
    fn engine(&self, filed: Option<bool>) -> SaseEngine {
        let mut engine = SaseEngine::new(self.pattern.clone())
            .with_event_time()
            .with_strategy(self.strategy)
            .with_max_runs(self.most)
            .with_backpressure(self.at_the_most.clone());
        if let Some(filed) = filed {
            engine = engine.with_predicate_index(filed);
        }
        if let Some(behind) = self.watermark {
            engine = engine.with_max_out_of_orderness(behind);
        }
        if self.partitioned {
            engine = engine.with_partition_by("p".into());
        }
        if self.latest {
            engine = engine.with_latest();
        }
        engine.set_evaluator(Arc::new(RuntimeExprEvaluator));
        engine.follow_host_clock();
        if self.clocks {
            let room = HeldAhead::default();
            engine.follow_step_clocks(&room);
            engine.follow_types_that_lag(&room, &|ty| self.lags.contains(&ty));
        }
        engine
    }
}

/// An engine, and the clock of each type, the latest time read of it.
struct Host {
    engine: SaseEngine,
    clocks: HashMap<String, DateTime<Utc>>,
}

impl Host {
    fn by_clocks<T>(&mut self, give: impl FnOnce(&mut SaseEngine, &StepClocks<'_>) -> T) -> T {
        let types: Vec<Arc<str>> = self.engine.asked_types().to_vec();
        let of = |step: usize| self.clocks.get(&*types[step]).copied();
        give(&mut self.engine, &StepClocks::new(&of))
    }

    /// What time completes, by the slowest of the types that hold a wait.
    fn complete(&mut self) -> Vec<MatchResult> {
        if !self.engine.follows_host_clock() {
            return Vec::new();
        }
        let holding = self.engine.holding_types();
        let clocks = holding.iter().map(|ty| self.clocks.get(&**ty).copied());
        match clocks.min().flatten() {
            Some(slowest) => self.engine.complete_through(slowest).collect(),
            None => Vec::new(),
        }
    }

    fn feed(&mut self, event: &Arc<Event>) -> Vec<String> {
        let clock = self.clocks.entry(event.event_type.to_string());
        let clock = clock.or_insert(event.timestamp);
        *clock = (*clock).max(event.timestamp);
        let mut given = self.complete();
        given.extend(self.by_clocks(|engine, clocks| {
            let read = Arc::clone(event);
            engine.process_shared_by(read, clocks).collect::<Vec<_>>()
        }));
        given.extend(self.complete());
        given.iter().map(describe).collect()
    }

    /// What it has counted, and what it holds.
    fn counts(&mut self) -> String {
        let open = self.by_clocks(|engine, clocks| engine.open_run_count(clocks));
        let engine = &self.engine;
        format!(
            "{:?}, {open} open, first ends {:?} {:?} {:?}, without a value {}, unasked {}, \
             out of order {}, evicted in an `and` {}, cut {}",
            engine.extended_stats(),
            engine.earliest_deadline(),
            engine.earliest_end(),
            engine.earliest_wait(),
            engine.total_events_without_value,
            engine.total_closure_events_unasked,
            engine.total_steps_out_of_order,
            engine.total_and_events_evicted,
            engine.late_runs_cut(),
        )
    }

    /// Its snapshot, but for how it files its runs and what the machine's clock
    /// and its counts gave, and the same engine again, from it, as `program` has
    /// it.
    fn restored(&mut self, program: &Program, filed: Option<bool>) -> (String, Self) {
        let types: Vec<Arc<str>> = self.engine.asked_types().to_vec();
        let of = |step: usize| self.clocks.get(&*types[step]).copied();
        let mut list = EventList::default();
        let mut checkpoint = self.engine.checkpoint(&mut list, &StepClocks::new(&of));
        let events = list.into_events();
        let mut engine = program.engine(filed);
        let written = serde_json::to_string(&events).unwrap();
        engine.restore(&checkpoint, &shared_events(events));
        checkpoint.run_index_on = None;
        checkpoint.indexed_partitions = None;
        let mut json = serde_json::to_value(&checkpoint).unwrap();
        plain(&mut json, &mut Vec::new());
        let text = json.to_string() + &written;
        let clocks = self.clocks.clone();
        (text, Self { engine, clocks })
    }
}

/// Take the machine's times out of `json`, and number the `or` families from the
/// first.
fn plain(json: &mut Json, families: &mut Vec<Json>) {
    match json {
        Json::Object(fields) => {
            fields.retain(|name, _| !name.starts_with("started_at"));
            for (name, value) in fields {
                if name == "family" {
                    let at = families.iter().position(|known| known == value);
                    *value = Json::from(at.unwrap_or_else(|| {
                        families.push(value.clone());
                        families.len() - 1
                    }));
                } else {
                    plain(value, families);
                }
            }
        }
        Json::Array(values) => values.iter_mut().for_each(|value| plain(value, families)),
        _ => {}
    }
}

fn describe(given: &MatchResult) -> String {
    let id = |event: &Event| match event.get("id") {
        Some(Value::Int(id)) => *id,
        other => panic!("an event without its number: {other:?}"),
    };
    let captured = given.captured.iter();
    let mut captured: Vec<_> = captured.map(|(name, event)| (name, id(event))).collect();
    captured.sort_unstable();
    let stack: Vec<_> = given.stack.iter().map(|entry| id(&entry.event)).collect();
    format!("{captured:?} {stack:?}")
}

/// `n` events of the types of a pattern: a flood of one of them, others now and
/// then, each type behind by its own lag, some out of their own order.
fn stream(rng: &mut Rng, n: i64) -> Vec<Arc<Event>> {
    let flood = rng.of(&TYPES);
    let share = 1 + rng.below(4);
    let behind = ALL.map(|_| if rng.once_in(3) { rng.below(20) } else { 0 });
    let steps = rng.of(&[300, 1_000, 2_500]);
    let disorder = rng.once_in(3);
    let mut now = 1_700_000_000_000;
    let events = (0..n).map(|id| {
        now += rng.below(steps) as i64;
        let ty = if rng.below(5) < share {
            flood
        } else {
            rng.of(&ALL)
        };
        let place = ALL.iter().position(|of| *of == ty).unwrap();
        let mut at = now - 1_000 * behind[place] as i64;
        if disorder && rng.once_in(6) {
            at -= rng.below(8_000) as i64;
        }
        let mut event = Event::new(ty)
            .with_field("id", Value::Int(id))
            .with_field("p", Value::Int(rng.below(2) as i64));
        // A field can be missing.
        for (field, values) in [("k", 2), ("v", 6)] {
            if !rng.once_in(25) {
                event = event.with_field(field, Value::Int(rng.below(values) as i64));
            }
        }
        event.timestamp = DateTime::from_timestamp_millis(at).unwrap();
        Arc::new(event)
    });
    events.collect()
}

fn number(name: &str, or: u64) -> u64 {
    std::env::var(name).map_or(or, |text| text.parse().expect("a number"))
}

/// What the comparisons of a test have seen.
#[derive(Default)]
struct Seen {
    matches: usize,
    filed_in_an_and: usize,
    filed_at_a_step: usize,
    snapshots: usize,
    /// Times that as many runs as the mark, then fewer than the one to go back
    /// under, were filed or listed.
    many_then_few: usize,
    out_of_order: u64,
    made_room: u64,
}

impl Seen {
    /// Read `events` with an engine that files no run and one that files as `filed`
    /// says, and hold each to the other after each event, saving both once in
    /// `saves` events.
    fn compare(
        &mut self,
        seed: u64,
        rng: &mut Rng,
        program: &Program,
        events: &[Arc<Event>],
        filed: Option<bool>,
        saves: u64,
    ) {
        let mut one = Host {
            engine: program.engine(Some(false)),
            clocks: HashMap::new(),
        };
        let mut other = Host {
            engine: program.engine(filed),
            clocks: HashMap::new(),
        };
        let mut many = false;
        let said = |at: i64| format!("seed {seed}, event {at}, {:?}", program.pattern);
        for (at, event) in (0..).zip(events) {
            let (expected, given) = (one.feed(event), other.feed(event));
            assert_eq!(given, expected, "{}", said(at));
            assert_eq!(other.counts(), one.counts(), "{}", said(at));
            self.matches += expected.len();
            for run in other.engine.parked_runs() {
                match run.and_state {
                    Some(_) => self.filed_in_an_and += 1,
                    None => self.filed_at_a_step += 1,
                }
            }
            let open = other.engine.extended_stats().active_runs;
            if open >= INDEX_BY_TYPE_ON_RUNS && other.engine.parked_run_count() > 0 {
                many = true;
            } else if many && open < INDEX_BY_TYPE_OFF_RUNS {
                many = false;
                self.many_then_few += 1;
            }
            if rng.once_in(saves) {
                let (saved, again) = one.restored(program, filed);
                let (as_saved, others) = other.restored(program, Some(false));
                assert_eq!(as_saved, saved, "{}", said(at));
                (one, other) = (others, again);
                self.snapshots += 1;
            }
        }
        self.out_of_order += one.engine.total_steps_out_of_order;
        let stats = one.engine.extended_stats();
        self.made_room += stats.total_runs_evicted + stats.total_runs_dropped;
    }

    fn print(&self) {
        println!(
            "{} matches, {} snapshots, runs filed after the events: {} in an `and`, {} at a \
             step; {} times many runs then few; {} events out of order, {} runs made room",
            self.matches,
            self.snapshots,
            self.filed_in_an_and,
            self.filed_at_a_step,
            self.many_then_few,
            self.out_of_order,
            self.made_room
        );
        let seen = [self.matches, self.filed_in_an_and, self.filed_at_a_step];
        assert!(seen.iter().all(|&seen| seen > 0), "{seen:?}");
        assert!(self.snapshots > 0 && self.out_of_order > 0 && self.made_room > 0);
    }
}

#[test]
fn a_pattern_gives_the_same_however_its_runs_are_filed() {
    let from = number("VARPULIS_SEED", 1);
    let mut seen = Seen::default();
    for seed in from..from + number("VARPULIS_CASES", 1_500) {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let program = Program::draw(&mut rng);
        let events = stream(&mut rng, 70);
        let filed = (!rng.once_in(5)).then_some(true);
        seen.compare(seed, &mut rng, &program, &events, filed, 40);
    }
    seen.print();
}

/// Four floods of one type each, which open many runs, each followed by a few
/// events of all types and then, one time in four excepted, by a silence longer
/// than any `within`.
fn floods(rng: &mut Rng) -> Vec<Arc<Event>> {
    let mut events = Vec::new();
    let mut now = 1_700_000_000_000;
    let mut id = 0;
    for _ in 0..4 {
        let flood = rng.of(&TYPES);
        let (many, few) = (100 + rng.below(120), 5 + rng.below(20));
        for nth in 0..many + few {
            now += rng.below(30) as i64;
            let ty = if nth < many && !rng.once_in(40) {
                flood
            } else {
                rng.of(&ALL)
            };
            let mut at = now;
            if rng.once_in(30) {
                at -= rng.below(3_000) as i64;
            }
            let mut event = Event::new(ty)
                .with_field("id", Value::Int(id))
                .with_field("p", Value::Int(rng.below(2) as i64));
            for (field, values) in [("k", 40), ("v", 6)] {
                if !rng.once_in(50) {
                    event = event.with_field(field, Value::Int(rng.below(values) as i64));
                }
            }
            event.timestamp = DateTime::from_timestamp_millis(at).unwrap();
            events.push(Arc::new(event));
            id += 1;
        }
        if !rng.once_in(4) {
            now += 60_000;
        }
    }
    events
}

/// The same where the engine decides by itself, from the runs it holds, whether
/// to file them: they are many, then few, several times in one stream.
#[test]
fn a_pattern_gives_the_same_as_its_runs_grow_many_and_few() {
    let from = number("VARPULIS_SEED", 1);
    let mut seen = Seen::default();
    for seed in from..from + number("VARPULIS_FLOODS", 50) {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let mut program = Program::draw(&mut rng);
        program.most = rng.of(&[150, 300]);
        let events = floods(&mut rng);
        seen.compare(seed, &mut rng, &program, &events, None, 100);
    }
    seen.print();
    assert!(seen.many_then_few > 0);
}

/// A snapshot says of no run that it still hides events in its `and` once it does
/// not, whether an event has visited it since or not.
#[test]
fn a_snapshot_has_no_time_for_a_run_that_hides_nothing_any_more() {
    let step = |ty: &str, name: &str| SasePattern::Event {
        event_type: ty.into(),
        predicate: None,
        alias: Some(name.into()),
    };
    let both = |one, other| SasePattern::And(Box::new(one), Box::new(other));
    let operands = [("C", "e1"), ("A", "e2"), ("D", "e3"), ("B", "e4")];
    let and = operands.into_iter().map(|(ty, name)| step(ty, name));
    let steps = SasePattern::Seq(vec![and.reduce(both).unwrap(), step("C", "e5")]);
    let program = Program {
        pattern: SasePattern::Within(Box::new(steps), Duration::from_secs(60)),
        strategy: SelectionStrategy::SkipTillAnyMatch,
        partitioned: false,
        latest: false,
        most: 10_000,
        at_the_most: BackpressureStrategy::Drop,
        watermark: None,
        clocks: true,
        lags: ALL.to_vec(),
    };
    const START: i64 = 1_764_583_200_000;
    let events = [
        ("B", 53_650),
        ("C", 53_650),
        ("A", 53_850),
        ("D", 55_450),
        ("C", 44_100),
    ];
    for filed in [Some(false), None, Some(true)] {
        let mut host = Host {
            engine: program.engine(filed),
            clocks: HashMap::new(),
        };
        for (id, (ty, at)) in (0..).zip(events) {
            let mut event = Event::new(ty).with_field("id", Value::Int(id));
            event.timestamp = DateTime::from_timestamp_millis(START + at).unwrap();
            host.feed(&Arc::new(event));
        }
        let mut list = EventList::default();
        let of = |step: usize| {
            let types = host.engine.asked_types();
            host.clocks.get(&*types[step]).copied()
        };
        let checkpoint = host.engine.checkpoint(&mut list, &StepClocks::new(&of));
        let after = checkpoint.active_runs.iter().map(|run| {
            let after = run.and_after_ns;
            after.map(|nanos| nanos / 1_000_000 - START)
        });
        assert_eq!(
            after.collect::<Vec<_>>(),
            [None, None, Some(53_850), Some(55_450), None],
            "filed: {filed:?}"
        );
    }
}
