//! A run waits for the type it needs.
//!
//! A host that knows what feeds each type a pattern reads gives the pattern
//! the clock of each type its runs wait for at a step
//! (`follow_step_clocks`). A run ends then once the clock of a type it needs
//! has passed its deadline, so an event of a source that lags finds the runs
//! an event of a source on time finds. An input in time order gives what the
//! pattern's own clock gives; one out of order gives nothing less.
//!
//! The run cap bounds the runs held past the pattern's clock. Those whose next
//! event is on its way keep their places; the others make room for a new run, an
//! eighth of them at a time, the earliest deadlines first. A start that finds no
//! room counts, and so does a run that left and whose event comes.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use rustc_hash::FxHashMap;
use varpulis_core::ast::{BinOp, Expr};
use varpulis_core::{Event, Value};
use varpulis_sase::{
    BackpressureStrategy, CompareOp, EmissionMode, ExprEvaluator, HeldAhead, MatchResult,
    Predicate, SaseEngine, SasePattern, SharedEvent, StepClocks,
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
        self.next() % n
    }
}

fn at(ms: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(1_700_000_000_000 + ms).unwrap()
}

/// An event of `event_type` with the key `k`, `ms` after the start; `id`
/// tells it in the matches, and `v` is a number a trend compares.
fn ev(event_type: &str, id: i64, k: i64, ms: i64) -> Event {
    let mut event = Event::new(event_type)
        .with_field("id", Value::Int(id))
        .with_field("k", Value::Int(k))
        .with_field("v", Value::Int(id * id % 7));
    event.timestamp = at(ms);
    event
}

fn secs(s: i64) -> i64 {
    s * 1000
}

/// A host that knows the clock of each type, the latest time read of it.
struct Host {
    engine: SaseEngine,
    /// It gives the pattern the clocks of its steps.
    clocks: HashMap<String, DateTime<Utc>>,
    /// The types whose clock stays behind their latest event, and by how much.
    held_back: Vec<(&'static str, TimeDelta)>,
}

impl Host {
    /// `steps`: the pattern goes by the clocks of its steps.
    fn new(mut engine: SaseEngine, steps: bool) -> Self {
        engine.follow_host_clock();
        if steps {
            engine.follow_step_clocks(&HeldAhead::default());
        }
        Self {
            engine,
            clocks: HashMap::new(),
            held_back: Vec::new(),
        }
    }

    /// What time completes, by the slowest of the types that hold a wait.
    /// One not read yet holds every wait.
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

    /// The clock of the event's type moves, what it has passed completes,
    /// the pattern reads the event, and what the event made due completes.
    fn feed(&mut self, event: &Event) -> Vec<MatchResult> {
        let mut held_back = self.held_back.iter();
        let by = held_back.find(|(ty, _)| **ty == *event.event_type);
        let come_to = event.timestamp - by.map_or(TimeDelta::zero(), |(_, by)| *by);
        let clock = self.clocks.entry(event.event_type.to_string());
        let clock = clock.or_insert(come_to);
        *clock = (*clock).max(come_to);
        let mut given = self.complete();
        let steps: Vec<Arc<str>> = self.engine.asked_types().to_vec();
        let of = |step: usize| self.clocks.get(&*steps[step]).copied();
        let read = Arc::new(event.clone());
        given.extend(self.engine.process_shared_by(read, &StepClocks::new(&of)));
        given.extend(self.complete());
        given
    }

    /// The runs its clock has passed are kept, none left where it was.
    fn keep(&mut self) {
        let steps: Vec<Arc<str>> = self.engine.asked_types().to_vec();
        let of = |step: usize| self.clocks.get(&*steps[step]).copied();
        self.engine.end_runs_over(&StepClocks::new(&of));
    }

    /// The open runs, but for those that are over.
    fn open(&self) -> usize {
        let steps: Vec<Arc<str>> = self.engine.asked_types().to_vec();
        let of = |step: usize| self.clocks.get(&*steps[step]).copied();
        self.engine.open_run_count(&StepClocks::new(&of))
    }

    /// The end of the input: nothing comes any more.
    fn end(&mut self) -> Vec<MatchResult> {
        let latest = self.clocks.values().max().copied();
        match latest.filter(|_| self.engine.follows_host_clock()) {
            Some(latest) => self.engine.complete_through(latest).collect(),
            None => Vec::new(),
        }
    }

    fn held(&self) -> usize {
        self.engine.stats().active_runs
    }
}

fn step(event_type: &str) -> SasePattern {
    SasePattern::Event {
        event_type: event_type.into(),
        predicate: None,
        alias: Some(event_type.to_lowercase()),
    }
}

/// A step on `event_type` as `alias`, of the key of the step `of`.
fn keyed(event_type: &str, alias: &str, of: &str) -> SasePattern {
    SasePattern::Event {
        event_type: event_type.into(),
        predicate: Some(Predicate::CompareRef {
            field: "k".into(),
            op: CompareOp::Eq,
            ref_alias: of.into(),
            ref_field: "k".into(),
        }),
        alias: Some(alias.into()),
    }
}

fn all(step: SasePattern) -> SasePattern {
    SasePattern::KleenePlus(Box::new(step))
}

fn not(step: SasePattern) -> SasePattern {
    SasePattern::Not(Box::new(step))
}

fn or(left: SasePattern, right: SasePattern) -> SasePattern {
    SasePattern::Or(Box::new(left), Box::new(right))
}

fn and(left: SasePattern, right: SasePattern) -> SasePattern {
    SasePattern::And(Box::new(left), Box::new(right))
}

fn engine(steps: Vec<SasePattern>, within: Duration) -> SaseEngine {
    SaseEngine::new(SasePattern::Within(
        Box::new(SasePattern::Seq(steps)),
        within,
    ))
    .with_event_time()
}

/// The ids of the events of a match, in the order taken, and the time that
/// completed it.
fn shown(m: &MatchResult) -> String {
    let ids: Vec<String> = m
        .stack
        .iter()
        .map(|entry| entry.event.get("id").unwrap().to_string())
        .collect();
    match m.completed_at {
        Some(by) => format!("{} by {}", ids.join(","), (by - at(0)).num_milliseconds()),
        None => ids.join(","),
    }
}

/// The ids of the events of a match by the alias that took them, in the order
/// of the ids, and the time that completed it: the same whichever operand of
/// an `and` came first.
fn by_alias(m: &MatchResult) -> String {
    let mut taken: Vec<(&str, i64)> = m
        .stack
        .iter()
        .map(|entry| {
            let Some(Value::Int(id)) = entry.event.get("id") else {
                panic!("no id: {m:?}");
            };
            (entry.alias.as_deref().unwrap_or_default(), *id)
        })
        .collect();
    taken.sort_unstable();
    format!("{taken:?} {:?}", m.completed_at)
}

fn all_shown(matches: &[MatchResult]) -> Vec<String> {
    matches.iter().map(shown).collect()
}

// ---------------------------------------------------------------------------
// What ends a run
// ---------------------------------------------------------------------------

/// The latest time read of another type ends no run: the event that comes
/// behind it finds the run it is in time for.
#[test]
fn a_run_waits_for_the_clock_of_the_type_it_needs() {
    let pattern = || engine(vec![step("A"), step("B")], Duration::from_secs(10));
    let mut host = Host::new(pattern(), true);
    assert!(host.feed(&ev("A", 1, 0, secs(0))).is_empty());
    assert!(host.feed(&ev("A", 2, 0, secs(1000))).is_empty());
    assert_eq!(all_shown(&host.feed(&ev("B", 3, 0, secs(10)))), ["1,3"]);
    // Past the deadline an event is too late for the run, whatever the clocks.
    let mut host = Host::new(pattern(), true);
    assert!(host.feed(&ev("A", 1, 0, secs(0))).is_empty());
    assert!(host.feed(&ev("A", 2, 0, secs(1000))).is_empty());
    assert!(host.feed(&ev("B", 3, 0, secs(11))).is_empty());
    // On the pattern's own clock, the run is gone.
    let mut host = Host::new(pattern(), false);
    assert!(host.feed(&ev("A", 1, 0, secs(0))).is_empty());
    assert!(host.feed(&ev("A", 2, 0, secs(1000))).is_empty());
    assert!(host.feed(&ev("B", 3, 0, secs(10))).is_empty());
}

/// Once the clock of the type it needs has passed its deadline, the run is
/// over: an event of that type that comes behind its own type finds it gone.
#[test]
fn a_run_ends_once_the_type_it_needs_has_passed_its_deadline() {
    for (clock, found) in [(10, &["1,4"][..]), (11, &[][..])] {
        let pattern = engine(vec![step("A"), step("B")], Duration::from_secs(10));
        let mut host = Host::new(pattern, true);
        let _ = host.feed(&ev("A", 1, 0, secs(0)));
        let _ = host.feed(&ev("A", 2, 0, secs(1000)));
        // By a `B` the pattern does not read.
        host.clocks.insert("B".into(), at(secs(clock)));
        let given = all_shown(&host.feed(&ev("B", 4, 0, secs(5))));
        assert_eq!(given, found, "B's clock at {clock} s");
    }
}

/// A run needs every step that is left: the one that has passed ends it,
/// though the next one lags.
#[test]
fn a_run_needs_every_step_that_is_left() {
    let given = |b: i64, c: i64| {
        let steps = vec![step("A"), step("B"), step("C")];
        let mut host = Host::new(engine(steps, Duration::from_secs(10)), true);
        let _ = host.feed(&ev("A", 1, 0, secs(0)));
        let _ = host.feed(&ev("A", 2, 0, secs(1000)));
        let _ = host.feed(&ev("B", 3, 1, secs(b)));
        let _ = host.feed(&ev("C", 4, 1, secs(c)));
        let _ = host.feed(&ev("B", 5, 0, secs(4)));
        all_shown(&host.feed(&ev("C", 6, 0, secs(5))))
    };
    assert_eq!(given(-1, -1), ["1,5,6"]);
    assert_eq!(given(11, -1), [""; 0]);
    assert_eq!(given(-1, 11), [""; 0]);
}

/// The event that ends a closure finds the runs that a step behind the pattern's clock keeps
/// open: they take no more after it.
#[test]
fn a_run_past_the_clock_is_offered_the_end_of_its_closure() {
    let closure = SasePattern::Until(Box::new(all(step("B"))), Box::new(step("C")));
    let steps = [step("A"), closure, step("D")];
    for (first, expected) in [
        (0, &["1,2,7", "1,2,3,7"][..]),
        (1, &["2,7", "2,3,7", "3,7", "6,7"]),
    ] {
        for keeps in [false, true] {
            let pattern = engine(steps[first..].to_vec(), Duration::from_secs(10));
            let mut host = Host::new(pattern, true);
            for (event_type, id, s) in [("A", 1, 0), ("B", 2, 1), ("B", 3, 5), ("B", 4, 100)] {
                assert!(host.feed(&ev(event_type, id, 0, secs(s))).is_empty());
            }
            if keeps {
                host.keep();
            }
            for (event_type, id, s) in [("C", 5, 7), ("B", 6, 8)] {
                assert!(host.feed(&ev(event_type, id, 0, secs(s))).is_empty());
            }
            let given = all_shown(&host.feed(&ev("D", 7, 0, secs(9))));
            assert_eq!(given, expected, "from step {first}, kept: {keeps}");
        }
    }
}

/// The clock of a final absence only decides when a run that waits for it
/// completes: a run before it waits for its step.
#[test]
fn a_run_before_a_final_absence_waits_for_its_step() {
    let steps = || vec![step("A"), step("B"), not(step("C"))];
    let mut host = Host::new(engine(steps(), Duration::from_secs(10)), true);
    let _ = host.feed(&ev("A", 1, 0, secs(0)));
    assert!(host.feed(&ev("C", 2, 0, secs(1000))).is_empty());
    // B lags: the run starts its wait past its deadline, and completes at once.
    let given = host.feed(&ev("B", 3, 0, secs(4)));
    assert_eq!(all_shown(&given), ["1,3 by 10000"]);
    // C lags too: the wait holds until C's clock has passed the deadline.
    let mut host = Host::new(engine(steps(), Duration::from_secs(10)), true);
    let _ = host.feed(&ev("A", 1, 0, secs(0)));
    let _ = host.feed(&ev("A", 2, 0, secs(1000)));
    let _ = host.feed(&ev("C", 3, 0, secs(-5)));
    assert!(host.feed(&ev("B", 4, 0, secs(4))).is_empty());
    assert!(host.feed(&ev("C", 5, 0, secs(9))).is_empty());
    assert_eq!(all_shown(&host.end()), [""; 0]);
}

/// `A -> B -> NOT C`: the clock of the `B`s has passed the end of a run that
/// waits for one, that of the `C`s has not. Nothing comes for the run any
/// more: it is not open, though the engine holds it until its host ends it.
#[test]
fn a_run_whose_step_is_over_is_not_open() {
    let steps = vec![step("A"), keyed("B", "b", "a"), not(step("C"))];
    let mut host = Host::new(engine(steps, Duration::from_secs(10)), true);
    let _ = host.feed(&ev("A", 1, 1, secs(0)));
    let _ = host.feed(&ev("C", 2, 9, secs(1)));
    let _ = host.feed(&ev("B", 3, 9, secs(10)));
    assert_eq!((host.open(), host.held()), (1, 1));
    let _ = host.feed(&ev("B", 4, 9, secs(11)));
    assert_eq!((host.open(), host.held()), (0, 1));
    let _ = host.feed(&ev("C", 5, 9, secs(11)));
    assert_eq!(host.open(), 0);
}

/// An alternative that can still come keeps the run; in the middle of an
/// `and`, the operand that is left does.
#[test]
fn a_run_waits_for_an_alternative_and_for_an_operand() {
    let either = vec![step("A"), or(step("B"), step("C"))];
    let mut host = Host::new(engine(either, Duration::from_secs(10)), true);
    let _ = host.feed(&ev("A", 1, 0, secs(0)));
    let _ = host.feed(&ev("B", 2, 0, secs(1000)));
    assert_eq!(all_shown(&host.feed(&ev("C", 3, 0, secs(9)))), ["1,3"]);

    let both = || vec![step("A"), and(step("B"), step("C"))];
    let mut host = Host::new(engine(both(), Duration::from_secs(10)), true);
    let _ = host.feed(&ev("A", 1, 0, secs(0)));
    let _ = host.feed(&ev("B", 2, 0, secs(3)));
    let _ = host.feed(&ev("B", 3, 0, secs(1000)));
    let given = all_shown(&host.feed(&ev("C", 4, 0, secs(9))));
    assert!(given.contains(&"1,2,4".to_string()), "{given:?}");
    // Before it, the run needs both.
    let mut host = Host::new(engine(both(), Duration::from_secs(10)), true);
    let _ = host.feed(&ev("A", 1, 0, secs(0)));
    let _ = host.feed(&ev("B", 2, 0, secs(1000)));
    let _ = host.feed(&ev("B", 3, 0, secs(4)));
    assert!(host.feed(&ev("C", 4, 0, secs(9))).is_empty());
}

/// An alternative that ends with an absence is completed by time. It ends the others for the
/// events of the closure that it holds: one that it had let go goes on in the run that is
/// kept for a late step of another.
#[test]
fn an_alternative_that_time_completes_ends_the_others_for_the_events_that_it_holds() {
    let not = |of: SasePattern| SasePattern::Not(Box::new(of));
    let forbidden = SasePattern::Event {
        event_type: "X".into(),
        predicate: Some(Predicate::CompareRef {
            field: "v".into(),
            op: CompareOp::Eq,
            ref_alias: "b".into(),
            ref_field: "v".into(),
        }),
        alias: None,
    };
    let steps = vec![
        step("A"),
        SasePattern::KleenePlus(Box::new(step("B"))),
        not(forbidden),
        or(
            SasePattern::Seq(vec![step("F"), step("E")]),
            SasePattern::Seq(vec![step("D"), not(step("G"))]),
        ),
    ];
    // X6 has the `v` of B1, which starts the first alternative before it. D5 is for B2 alone.
    let of = |ty: &str, id: i64| ev(ty, id, 0, secs(if ty == "X" { 4 } else { id }));
    for (log, given, late) in [
        (
            ["B1", "B2", "F3", "X6", "D5"],
            "0,1,2,5 by 10000",
            &["0,1,3,7"][..],
        ),
        (["B1", "F3", "X6", "D5", "A5"], "", &["0,1,3,7"]),
        (["B2", "F3", "X6", "D5", "A5"], "0,2,5 by 10000", &[]),
    ] {
        let mut host = Host::new(engine(steps.clone(), Duration::from_secs(10)), true);
        assert!(host.feed(&of("A", 0)).is_empty());
        for event in &log {
            let (ty, id) = event.split_at(1);
            assert!(host.feed(&of(ty, id.parse().unwrap())).is_empty());
        }
        let passed = all_shown(&host.feed(&of("G", 30)));
        assert_eq!(passed.concat(), given, "{log:?}");
        assert_eq!(all_shown(&host.feed(&of("E", 7))), late, "{log:?}");
    }
}

// ---------------------------------------------------------------------------
// The run cap
// ---------------------------------------------------------------------------

/// How many runs past the clock are left where they are at most, for one run
/// an event: those of the last few events.
const LEFT: usize = 40;

/// `A` once a second, `B` every half hour, its source a minute behind,
/// within ten minutes: three hours of it, over ten times what the cap holds.
/// Each `B` finds every `A` it is in time for, and no start is refused.
/// Under `partition by`, the runs past the clock have a cap apart from the
/// key's.
#[test]
fn a_rare_second_type_finds_all_its_runs_under_the_cap() {
    let within = Duration::from_mins(10);
    for partitioned in [false, true] {
        let mut pattern = engine(vec![step("A"), step("B")], within).with_max_runs(1_000);
        if partitioned {
            pattern = pattern.with_partition_by("k".into());
        }
        let mut host = Host::new(pattern, true);
        let (mut most, mut read) = (0, 0);
        for now in 0..10_800 {
            let _ = host.feed(&ev("A", now, 0, secs(now)));
            most = most.max(host.held());
            // The `B` of each half hour, read a minute after its time.
            let of = now - 60;
            if of > 0 && of % 1_800 == 0 {
                read += 1;
                let found = host.feed(&ev("B", -1, 0, secs(of)));
                // The `A`s of the ten minutes before it, both ends included.
                assert_eq!(found.len(), 601, "partitioned: {partitioned}, at {of} s");
            }
        }
        assert_eq!(read, 5);
        assert_eq!(host.engine.total_runs_dropped, 0);
        let bound = if partitioned {
            1_000 + 601 + LEFT
        } else {
            1_000
        };
        assert!(most <= bound, "{most} runs held");
    }
}

/// Room is made of the runs past the pattern's clock that end first, an
/// eighth of them: an event still finds the others. Those that left count once,
/// at the first event that one of them could have taken.
#[test]
fn the_runs_past_the_clock_that_end_first_make_room() {
    let pattern = engine(vec![step("A"), step("B")], Duration::from_secs(10)).with_max_runs(100);
    let mut host = Host::new(pattern, true);
    // A hundred runs, a second apart: the clock has passed 89 of them.
    for id in 0..100 {
        let _ = host.feed(&ev("A", id, 0, secs(id)));
    }
    assert_eq!(host.held(), 100);
    // One more, and 11 leave: those that end first.
    let _ = host.feed(&ev("A", 100, 0, secs(100)));
    assert_eq!(host.held(), 90);
    let _ = host.feed(&ev("A", 101, 0, secs(15)));
    assert_eq!(
        host.engine.total_runs_dropped, 0,
        "none has missed anything"
    );
    assert_eq!(host.feed(&ev("B", -1, 0, secs(20))).len(), 11);
    assert_eq!(host.engine.total_runs_dropped, 11);
    assert_eq!(host.feed(&ev("B", -1, 0, secs(40))).len(), 11);
    assert_eq!(host.engine.total_runs_dropped, 11);
    assert_eq!(host.engine.total_runs_evicted, 0);
}

/// The runs that end at one instant go by eighths too, in the order they
/// were created.
#[test]
fn runs_of_one_instant_make_room_by_eighths() {
    let pattern = engine(vec![step("A"), step("B")], Duration::from_secs(10)).with_max_runs(100);
    let mut host = Host::new(pattern, true);
    for id in 0..100 {
        let _ = host.feed(&ev("A", id, 0, 0));
    }
    let _ = host.feed(&ev("A", 100, 0, secs(1000)));
    assert_eq!(host.held(), 89);
    let given = all_shown(&host.feed(&ev("B", -1, 0, secs(5))));
    let left: Vec<String> = (12..100).map(|id| format!("{id},-1")).collect();
    assert_eq!(given, left);
}

/// `A -> B` with one `k` within ten seconds, at most 640 runs: visited, filed by
/// `k`, and in a partition for each `k`.
fn by_key() -> [(&'static str, SaseEngine); 3] {
    let build = || {
        let steps = vec![step("A"), keyed("B", "b", "a")];
        engine(steps, Duration::from_secs(10)).with_max_runs(640)
    };
    [
        ("listed", build().with_predicate_index(false)),
        ("filed", build().with_predicate_index(true)),
        ("partitioned", build().with_partition_by("k".into())),
    ]
}

/// One pass over the runs makes room for many starts, where nothing says that
/// their events are on their way: those that end first go, an eighth of them.
#[test]
fn a_pass_at_the_cap_makes_room_for_many_starts() {
    for (form, pattern) in by_key() {
        let mut host = Host::new(pattern, true);
        let mut passes = 0;
        for now in 0..4_000 {
            let held = host.held();
            let _ = host.feed(&ev("A", now, now, secs(now)));
            passes += usize::from(host.held() <= held);
        }
        assert!((20..60).contains(&passes), "{form}: {passes} passes");
        // The latest are there, and none of those that left waited for this.
        let found = host.feed(&ev("B", -1, 3_900, secs(3_905)));
        assert_eq!(found.len(), 1, "{form}");
        assert_eq!(host.engine.total_runs_dropped, 0, "{form}");
    }
}

/// The runs that wait for a type that lags keep their places at the cap. Where
/// all of them fit, each start finds the place of one that is over; where they do
/// not, some starts find none. Each start gives its match, or counts. It is so
/// too where one event stamped a day later has the pattern's clock far ahead of
/// all that comes.
#[test]
fn the_awaited_runs_stay_at_the_cap() {
    // An `A` each second, its `B` five seconds later, read `lag` seconds behind.
    let cases = [600, 900, 2_000].map(|lag| [(lag, false), (lag, true)]);
    for (lag, far) in cases.into_iter().flatten() {
        for (form, pattern) in by_key() {
            let mut host = Host::new(pattern, true);
            if far {
                let _ = host.feed(&ev("A", -1, -1, secs(86_400)));
            }
            let (mut read, mut found) = (0, 0);
            for now in 0..5_000 {
                let _ = host.feed(&ev("A", now, now, secs(now)));
                // Those of before the first `A` are for none.
                let of = now - lag;
                found += host.feed(&ev("B", -1, of - 5, secs(of))).len();
                read += usize::from(of >= 5);
            }
            let dropped = host.engine.total_runs_dropped as usize;
            let told = format!(
                "{form}, {lag} s behind, far ahead: {far}: {found} of {read}, {dropped} dropped"
            );
            assert!(found + dropped >= read, "{told}");
            if lag == 600 {
                assert_eq!((found, dropped), (read, 0), "{told}");
            } else {
                // As many as fit wait at one time, and the cap holds 640.
                let fit = read * 640 / (lag as usize + 5);
                assert!(found * 10 >= fit * 8, "{told}: {fit} fit");
            }
        }
    }
}

/// A strategy that evicts has the awaited runs to choose from at the cap too: no
/// more are held than it allows.
#[test]
fn the_awaited_runs_are_evicted_where_the_strategy_evicts() {
    for strategy in [
        BackpressureStrategy::EvictOldest,
        BackpressureStrategy::EvictLeastProgress,
        BackpressureStrategy::Sample { rate: 1.0 },
    ] {
        let forms = by_key()
            .into_iter()
            .filter(|(form, _)| *form != "partitioned");
        for (form, pattern) in forms {
            let mut host = Host::new(pattern.with_backpressure(strategy.clone()), true);
            for now in 0..3_000 {
                let _ = host.feed(&ev("A", now, now, secs(now)));
                let _ = host.feed(&ev("B", -1, -1, secs(now - 900)));
                assert!(host.held() <= 640, "{strategy:?}, {form}");
            }
            let evicted = host.engine.total_runs_evicted;
            assert!(evicted > 2_000, "{strategy:?}, {form}: {evicted}");
            // The first to start left first, and the last are there.
            for (id, times) in [(2_300, 0), (2_400, 1)] {
                let found = host.feed(&ev("B", -1, id, secs(id + 5)));
                assert_eq!(found.len(), times, "{strategy:?}, {form}");
            }
        }
    }
}

/// The cap refuses what it refuses on the pattern's own clock: a start with
/// as many runs in time as it holds.
#[test]
fn the_cap_refuses_no_start_it_would_not_refuse_otherwise() {
    for steps in [false, true] {
        let pattern = engine(vec![step("A"), step("B")], Duration::from_secs(10));
        let mut host = Host::new(pattern.with_max_runs(5), steps);
        // Two starts a second, twenty in time: the cap holds five.
        for id in 0..200 {
            let _ = host.feed(&ev("A", id, 0, id * 500));
        }
        assert_eq!(host.engine.total_runs_dropped, 150, "steps: {steps}");
        assert_eq!(host.held(), 5, "steps: {steps}");
    }
}

/// Under `partition by`, whose keys each have a cap of their own, the runs
/// past the clock are no more than one cap in all.
#[test]
fn the_runs_past_the_clock_of_all_keys_are_no_more_than_one_cap() {
    let pattern = engine(vec![step("A"), step("B")], Duration::from_secs(10));
    let pattern = pattern.with_partition_by("k".into()).with_max_runs(50);
    let mut host = Host::new(pattern, true);
    let (mut most, mut least) = (0, usize::MAX);
    for id in 0..5_000 {
        let _ = host.feed(&ev("A", id, id, secs(id)));
        most = most.max(host.held());
        if id > 100 {
            least = least.min(host.held());
        }
        // A key leaves soon after its last run in time.
        assert!(host.engine.stats().partitions <= 11 + LEFT);
    }
    // Eleven in time, and one cap past the clock, seven eighths of it at least.
    assert!(most <= 50 + 11, "{most} runs held");
    assert!(least >= 45 + 11, "{least} runs held");
    // The latest are there.
    assert_eq!(host.feed(&ev("B", -1, 4_980, secs(4_990))).len(), 1);
}

/// The runs of as many keys, past the clock at one event, make room for the
/// next at that event: as many stay as the cap holds, those created last.
#[test]
fn the_runs_of_all_keys_past_the_clock_at_once_make_room_at_once() {
    let pattern = engine(vec![step("A"), step("B")], Duration::from_secs(10));
    let pattern = pattern.with_partition_by("k".into()).with_max_runs(60);
    let mut host = Host::new(pattern, true);
    for id in 0..100 {
        let _ = host.feed(&ev("A", id, id, 0));
    }
    assert_eq!(host.held(), 100);
    let _ = host.feed(&ev("A", 100, 100, secs(1000)));
    assert_eq!(host.held(), 61);
    assert!(host.feed(&ev("B", -1, 39, secs(5))).is_empty());
    assert_eq!(host.feed(&ev("B", -1, 40, secs(5))).len(), 1);
}

/// Once the type they wait for has passed their deadline, the runs leave:
/// what a source in time leaves behind is a handful.
#[test]
fn runs_that_are_over_do_not_pile_up() {
    for partitioned in [false, true] {
        let mut pattern = engine(vec![step("A"), step("B")], Duration::from_secs(10));
        if partitioned {
            pattern = pattern.with_partition_by("k".into());
        }
        let mut host = Host::new(pattern, true);
        for id in 0..5_000 {
            let _ = host.feed(&ev("A", id, id, secs(id)));
            let _ = host.feed(&ev("B", id, -1, secs(id)));
            assert!(host.held() <= 11 + 8, "{} runs at {id} s", host.held());
        }
    }
}

/// A source that falls silent has the runs that wait for it kept, up to the
/// cap. They leave once it is back and in step with the other: what is held
/// then is what it was before.
#[test]
fn what_a_silence_kept_leaves_once_the_source_is_back() {
    for partitioned in [false, true] {
        let steps = vec![step("A"), keyed("B", "b", "a")];
        let mut pattern = engine(steps, Duration::from_secs(10)).with_max_runs(1_000);
        if partitioned {
            pattern = pattern.with_partition_by("k".into());
        }
        let mut host = Host::new(pattern, true);
        let _ = host.feed(&ev("B", -1, -1, 0));
        for id in 0..3_000 {
            let _ = host.feed(&ev("A", id, id % 7, secs(id)));
        }
        assert!(host.held() > 500, "{} runs kept", host.held());
        for id in 3_000..5_000 {
            let _ = host.feed(&ev("A", id, id % 7, secs(id)));
            let _ = host.feed(&ev("B", id, -1, secs(id)));
        }
        assert!(host.held() <= 11 + 8, "{} runs held", host.held());
        assert_eq!(host.engine.total_runs_dropped, 0);
    }
}

// ---------------------------------------------------------------------------
// Against the pattern's own clock, and against an input in time order
// ---------------------------------------------------------------------------

/// A pattern of the comparison: its engine, and the types its steps take.
struct Case {
    name: &'static str,
    build: fn() -> SaseEngine,
    /// Each type, with its place among the sources: one lags no more than
    /// those after it, so each match's events are read in the order of its
    /// steps. Where the first read of two types decides what a run takes or
    /// what cancels it, a closure or an absence that a step ends, an `or`, a
    /// `.not()`, an `and` that starts the pattern, or the step a trend starts
    /// from, the two are of one source.
    types: &'static [(&'static str, usize)],
    /// For a match that nothing late changes, no closure and nothing that
    /// cancels it: the pairs of aliases whose events come one after the
    /// other.
    order: Option<&'static [(&'static str, &'static str)]>,
}

const WITHIN: Duration = Duration::from_secs(10);

fn cases() -> Vec<Case> {
    fn case(
        name: &'static str,
        types: &'static [(&'static str, usize)],
        order: Option<&'static [(&'static str, &'static str)]>,
        build: fn() -> SaseEngine,
    ) -> Case {
        Case {
            name,
            build,
            types,
            order,
        }
    }
    const AB: &[(&str, usize)] = &[("A", 0), ("B", 1)];
    const ABC: &[(&str, usize)] = &[("A", 0), ("B", 1), ("C", 2)];
    const A_THEN_BC: &[(&str, usize)] = &[("A", 0), ("B", 1), ("C", 1)];
    const ONE_SOURCE: &[(&str, usize)] = &[("A", 0), ("B", 0), ("C", 0)];
    vec![
        case("two steps", AB, Some(&[("a", "b")]), || {
            engine(vec![step("A"), keyed("B", "b", "a")], WITHIN)
        }),
        case("three steps", ABC, Some(&[("a", "b"), ("b", "c")]), || {
            let steps = vec![step("A"), keyed("B", "b", "a"), keyed("C", "c", "b")];
            engine(steps, WITHIN)
        }),
        case(
            "one type twice",
            AB,
            Some(&[("a", "b"), ("b", "b2")]),
            || {
                let steps = vec![step("A"), keyed("B", "b", "a"), keyed("B", "b2", "a")];
                engine(steps, WITHIN)
            },
        ),
        case("a closure in the middle", A_THEN_BC, None, || {
            let steps = vec![step("A"), all(keyed("B", "b", "a")), keyed("C", "c", "a")];
            engine(steps, WITHIN)
        }),
        case("a trend, then a step", ONE_SOURCE, None, || {
            let rises = Predicate::CompareRef {
                field: "v".into(),
                op: CompareOp::Gt,
                ref_alias: "b".into(),
                ref_field: "v".into(),
            };
            let rising = SasePattern::Event {
                event_type: "B".into(),
                predicate: Some(rises),
                alias: Some("b".into()),
            };
            let steps = vec![step("A"), all(rising), keyed("C", "c", "a")];
            engine(steps, WITHIN)
        }),
        case("a closure at the end", AB, None, || {
            engine(vec![step("A"), all(keyed("B", "b", "a"))], WITHIN)
        }),
        case("the longest closure", AB, None, || {
            engine(vec![step("A"), all(keyed("B", "b", "a"))], WITHIN)
                .with_emission_mode(EmissionMode::Longest)
        }),
        case("an absence at the end", ABC, None, || {
            let steps = vec![step("A"), keyed("B", "b", "a"), not(keyed("C", "c", "a"))];
            engine(steps, WITHIN)
        }),
        case("an absence after the first step", AB, None, || {
            engine(vec![step("A"), not(keyed("B", "b", "a"))], WITHIN)
        }),
        case("two absences at the end", ABC, None, || {
            let absences = [not(keyed("B", "b", "a")), not(keyed("C", "c", "a"))];
            engine([vec![step("A")], absences.to_vec()].concat(), WITHIN)
        }),
        case("an absence in the middle", A_THEN_BC, None, || {
            let steps = vec![step("A"), not(keyed("B", "b", "a")), keyed("C", "c", "a")];
            engine(steps, WITHIN)
        }),
        case("a closure, then an absence", ABC, None, || {
            let closure = all(keyed("B", "b", "a"));
            engine(vec![step("A"), closure, not(keyed("C", "c", "a"))], WITHIN)
        }),
        case("an or", A_THEN_BC, Some(&[("a", "b"), ("a", "c")]), || {
            let either = or(keyed("B", "b", "a"), keyed("C", "c", "a"));
            engine(vec![step("A"), either], WITHIN)
        }),
        case(
            "an or of sequences",
            &[("A", 0), ("B", 1), ("C", 1), ("D", 1)],
            Some(&[("a", "b"), ("a", "c"), ("c", "d")]),
            || {
                let longer = SasePattern::Seq(vec![keyed("C", "c", "a"), keyed("D", "d", "a")]);
                engine(vec![step("A"), or(keyed("B", "b", "a"), longer)], WITHIN)
            },
        ),
        case(
            "an and at the end",
            ABC,
            Some(&[("a", "b"), ("a", "c")]),
            || {
                let both = and(keyed("B", "b", "a"), keyed("C", "c", "a"));
                engine(vec![step("A"), both], WITHIN)
            },
        ),
        case(
            "an and, then a step",
            &[("A", 0), ("B", 0), ("C", 1)],
            Some(&[("a", "c"), ("b", "c")]),
            || {
                let both = and(step("A"), keyed("B", "b", "a"));
                engine(vec![both, keyed("C", "c", "a")], WITHIN)
            },
        ),
        case("a .not()", A_THEN_BC, None, || {
            let mut engine = engine(vec![step("A"), keyed("B", "b", "a")], WITHIN);
            engine.add_negation(
                "C".into(),
                Some(Predicate::CompareRef {
                    field: "k".into(),
                    op: CompareOp::Eq,
                    ref_alias: "a".into(),
                    ref_field: "k".into(),
                }),
            );
            engine
        }),
    ]
}

impl Case {
    /// Whether it is a sequence of plain steps, or of `and`s, or one that absences end,
    /// which reads again what it has read before the event that a step follows.
    fn reads_again(&self) -> bool {
        let mut engine = (self.build)();
        engine.follow_step_clocks(&HeldAhead::default());
        engine.read_ahead_types().is_some()
    }

    /// The aliases of what opens a match.
    fn opening(&self) -> &'static [&'static str] {
        match self.name {
            "an and, then a step" => &["a", "b"],
            _ => &["a"],
        }
    }

    /// Whether what has been `read` breaks an absence at the end of the pattern
    /// for the run that the first event of `m` opens: by the times and the keys,
    /// an event of a type after those that `m` holds, once each step has taken the
    /// first of its own.
    fn is_broken(&self, m: &MatchResult, read: &[&Event]) -> bool {
        let first = &m.captured["a"];
        let inside = |event: &&&Event| {
            let of_its_key = event.get("k") == first.get("k");
            of_its_key
                && event.timestamp > first.timestamp
                && m.completed_at >= Some(event.timestamp)
        };
        let mut inside: Vec<_> = read.iter().filter(inside).collect();
        inside.sort_by_key(|event| event.timestamp);
        let mut inside = inside.into_iter();
        let types = self.types.iter().map(|(ty, _)| *ty);
        let (steps, forbidden): (Vec<_>, Vec<_>) = types
            .enumerate()
            .skip(1)
            .partition(|(n, _)| *n < m.captured.len());
        steps
            .iter()
            .all(|(_, ty)| inside.any(|event| *event.event_type == **ty))
            && inside.any(|event| forbidden.iter().any(|(_, ty)| *event.event_type == **ty))
    }

    /// Whether the events of `m` are a match by their own times and keys.
    fn right(&self, m: &MatchResult) -> bool {
        let Some(order) = self.order else {
            return true;
        };
        let time = |alias: &str| m.captured.get(alias).map(|event| event.timestamp);
        let key = |event: &Arc<Event>| event.get("k").cloned();
        let times = m.captured.values().map(|event| event.timestamp);
        let first = times.clone().min().unwrap();
        let mut keys = m.captured.values().map(key);
        let of_all = keys.next().unwrap();
        times.max().unwrap() - first <= chrono::Duration::from_std(WITHIN).unwrap()
            && keys.all(|key| key == of_all)
            && order.iter().all(|(earlier, later)| {
                let (earlier, later) = (time(earlier), time(later));
                earlier.is_none() || later.is_none() || earlier <= later
            })
    }
}

/// `n` events of `types`, each at an instant of its own, at most `gap` ms
/// after the one before it, with two keys.
fn in_time_order(rng: &mut Rng, types: &[(&str, usize)], n: i64, gap: u64) -> Vec<Event> {
    let mut ms = 0;
    (0..n)
        .map(|id| {
            ms += 1 + rng.below(gap) as i64;
            let (event_type, _) = types[rng.below(types.len() as u64) as usize];
            ev(event_type, id, rng.below(2) as i64, ms)
        })
        .collect()
}

/// How an engine of a case is set, by the number of the round.
fn set(engine: SaseEngine, round: u64) -> SaseEngine {
    let engine = match round % 3 {
        0 => engine,
        1 => engine.with_predicate_index(true),
        _ => engine.with_predicate_index(false),
    };
    let engine = if round.is_multiple_of(2) {
        engine
    } else {
        engine.with_partition_by("k".into())
    };
    let engine = match round % 5 {
        3 => engine.with_max_out_of_orderness(Duration::from_secs(3)),
        _ => engine,
    };
    // Every other time a cap that bites.
    match round % 8 {
        1 => engine.with_max_runs(4),
        3 => engine
            .with_max_runs(5)
            .with_backpressure(BackpressureStrategy::EvictOldest),
        5 => engine
            .with_max_runs(5)
            .with_backpressure(BackpressureStrategy::EvictLeastProgress),
        _ => engine,
    }
}

/// What an engine has let go of or made, ever.
fn counts(engine: &SaseEngine) -> [u64; 5] {
    let stats = engine.extended_stats();
    [
        stats.total_runs_created,
        stats.total_runs_completed,
        stats.total_runs_dropped,
        stats.total_runs_evicted,
        engine.total_events_without_value,
    ]
}

/// On an input in time order, the pattern gives what it gives on its own
/// clock, at the same events and in the same order, and drops, evicts and
/// counts the same: up to where a pattern that time completes comes to its
/// cap, and makes room where it would refuse a start.
#[test]
fn an_input_in_time_order_gives_the_same() {
    for case in cases() {
        let mut found = 0;
        for round in 0..48 {
            let mut rng = Rng(round * 0x9E37_79B9 + 7);
            let gap = [400, 3_000][round as usize % 2];
            let input = in_time_order(&mut rng, case.types, 400, gap);
            let mut own = Host::new(set((case.build)(), round), false);
            let mut by_step = Host::new(set((case.build)(), round), true);
            let mut parted = false;
            for event in &input {
                let expected = all_shown(&own.feed(event));
                let given = all_shown(&by_step.feed(event));
                parted = part_at_the_cap(&own.engine, &by_step.engine);
                if parted {
                    break;
                }
                assert_eq!(given, expected, "{}, round {round}: {event:?}", case.name);
                found += given.len();
            }
            if parted {
                continue;
            }
            assert_eq!(all_shown(&by_step.end()), all_shown(&own.end()));
            assert_eq!(
                counts(&by_step.engine),
                counts(&own.engine),
                "{}, round {round}",
                case.name
            );
        }
        assert!(found > 0, "{}: nothing matched", case.name);
    }
}

/// Whether a pattern that time completes has let a run go at its cap on its
/// own clock, `own`. The one that goes by the clocks of its steps makes room
/// there: they hold other runs from then on.
fn part_at_the_cap(own: &SaseEngine, by_step: &SaseEngine) -> bool {
    let lost = lost(own);
    assert!(self::lost(by_step) <= lost);
    lost > 0 && !own.holding_types().is_empty()
}

/// The runs that an engine has not opened, or has let go of, at its cap.
fn lost(engine: &SaseEngine) -> u64 {
    engine.total_runs_dropped + engine.total_runs_evicted
}

/// `given` has each of `expected`, as many times.
fn assert_has(given: &[String], expected: &[String], case: &Case, round: u64, event: &Event) {
    let has = counted(given.to_vec());
    for (m, times) in counted(expected.to_vec()) {
        assert!(
            has.get(&m).copied().unwrap_or(0) >= times,
            "{}, round {round}, at {event:?}: {m} {times} times, given {given:?}",
            case.name
        );
    }
}

/// How often each of `matches` comes.
fn counted(matches: Vec<String>) -> BTreeMap<String, usize> {
    let mut counted = BTreeMap::new();
    for m in matches {
        *counted.entry(m).or_insert(0) += 1;
    }
    counted
}

/// Whatever the order events come in, inside a type too, the pattern gives
/// at each event all it gives on its own clock, and what it gives beyond
/// that is right by the events' times. A sequence of plain steps, or of `and`s of
/// them, takes the earliest event it has read for a step, which can be another one:
/// each event that has opened a match on the pattern's own clock has begun one here by
/// then, or another event of the same `and` has. So does one that absences end, but for the
/// matches that what it has read by then breaks. All that is up to where the cap refuses a start here, or lets a
/// run go: the runs that are awaited keep their places, and what is lost counts. A
/// trend aside: its groups hold one run each, and an event that comes late can go
/// on with the one kept for it, where it would open another.
#[test]
fn an_input_out_of_order_gives_nothing_less() {
    for case in cases() {
        if case.name == "a trend, then a step" {
            continue;
        }
        let (mut apart, reads_again) = (0, case.reads_again());
        for round in 0..64 {
            let mut rng = Rng(round * 0x51_7CC1 + 3);
            let input = in_time_order(&mut rng, case.types, 300, 1_500);
            let mut arriving: Vec<(i64, &Event)> = input
                .iter()
                .map(|event| {
                    let late = match rng.below(4) {
                        0 => rng.below(40_000) as i64,
                        1 => rng.below(4_000) as i64,
                        _ => 0,
                    };
                    (event.timestamp.timestamp_millis() + late, event)
                })
                .collect();
            arriving.sort_by_key(|(arrival, event)| (*arrival, event.timestamp));
            let mut own = Host::new(set((case.build)(), round), false);
            let mut by_step = Host::new(set((case.build)(), round), true);
            let (mut all_given, mut all_expected) = (Vec::new(), Vec::new());
            let mut begun = HashSet::new();
            let mut read: Vec<&Event> = Vec::new();
            for (_, event) in &arriving {
                read.push(event);
                let expected = own.feed(event);
                let given = by_step.feed(event);
                for m in &given {
                    assert!(case.right(m), "{}, round {round}: {}", case.name, shown(m));
                }
                let waits = !own.engine.holding_types().is_empty();
                if lost(&by_step.engine) > 0 || (waits && lost(&own.engine) > 0) {
                    break;
                }
                if reads_again {
                    begun.extend(given.iter().map(first));
                    let begins = |m: &&MatchResult| {
                        let mut opening = case.opening().iter().map(|of| &m.captured[*of]);
                        opening.any(|event| begun.contains(&event.timestamp))
                    };
                    let mut left_out = expected.iter().filter(|m| !begins(m));
                    let left_out = left_out.find(|m| !case.is_broken(m, &read));
                    let left_out = left_out.map(shown);
                    assert_eq!(left_out, None, "{}, round {round}", case.name);
                }
                let (given, expected) = (all_shown(&given), all_shown(&expected));
                if !reads_again {
                    assert_has(&given, &expected, &case, round, event);
                }
                all_given.extend(given);
                all_expected.extend(expected);
            }
            all_given.extend(all_shown(&by_step.end()));
            all_expected.extend(all_shown(&own.end()));
            apart += usize::from(counted(all_given) != counted(all_expected));
        }
        // A pattern whose waits hold its clock back to the types of all its
        // steps has nothing more to wait for, and gives the same if it does not
        // read again.
        let mut engine = (case.build)();
        engine.follow_step_clocks(&HeldAhead::default());
        let holding = engine.holding_types();
        let held_back = engine.step_types().iter().all(|ty| holding.contains(ty));
        let same = held_back && !reads_again;
        assert_eq!(apart == 0, same, "{}: {apart} rounds apart", case.name);
    }
}

/// When the earliest event of `m` happened.
fn first(m: &MatchResult) -> DateTime<Utc> {
    let times = m.captured.values().map(|event| event.timestamp);
    times.min().unwrap()
}

/// The patterns that an `and` opens and that read again what they have read.
fn opened_by_an_and() -> Vec<Case> {
    fn case(
        name: &'static str,
        types: &'static [(&'static str, usize)],
        build: fn() -> SaseEngine,
    ) -> Case {
        let order = Some(&[][..]);
        Case {
            name,
            build,
            types,
            order,
        }
    }
    const AB: &[(&str, usize)] = &[("A", 0), ("B", 1)];
    const ABC: &[(&str, usize)] = &[("A", 0), ("B", 1), ("C", 2)];
    vec![
        case("two operands", AB, || {
            engine(vec![and(step("A"), keyed("B", "b", "a"))], WITHIN)
        }),
        case("three operands", ABC, || {
            let two = and(step("A"), keyed("B", "b", "a"));
            engine(vec![and(two, keyed("C", "c", "a"))], WITHIN)
        }),
        case("two operands of one type", AB, || {
            let two = and(keyed("A", "a2", "b"), keyed("A", "a", "b"));
            engine(vec![and(two, step("B"))], WITHIN)
        }),
        case("two operands, then a step", ABC, || {
            let two = and(step("A"), keyed("B", "b", "a"));
            engine(vec![two, keyed("C", "c", "a")], WITHIN)
        }),
    ]
}

/// Whatever the order of the events of a source, and whether its clock allows for it or
/// not, an `and` that opens a pattern gives no match twice, and nothing less than on the
/// pattern's own clock, where nothing is held. For each match of time order that comes
/// there, one of its events has begun one here by then: its earliest, but for one match
/// in a hundred, whose other event found its own in what was read before.
#[test]
fn an_and_that_opens_gives_nothing_less_and_nothing_twice() {
    for case in opened_by_an_and() {
        assert!(case.reads_again(), "{}", case.name);
        let (mut right, mut short, mut more) = (0, 0, 0);
        for round in 0..64 {
            let mut rng = Rng(round * 0x9E_37_79 + 7);
            let input = in_time_order(&mut rng, case.types, 120, 1_500);
            // Each source lags, and is out of its own order or not.
            let sources: Vec<(u64, u64)> = (case.types.iter())
                .map(|_| (rng.below(20_000), [1, 4_000, 40_000][rng.below(3) as usize]))
                .collect();
            let mut arriving: Vec<(i64, &Event)> = input
                .iter()
                .map(|event| {
                    let mut types = case.types.iter();
                    let of = types.position(|(ty, _)| *ty == &*event.event_type);
                    let (lag, apart) = sources[of.unwrap()];
                    let late = lag + rng.below(apart);
                    (event.timestamp.timestamp_millis() + late as i64, event)
                })
                .collect();
            arriving.sort_by_key(|(arrival, event)| (*arrival, event.timestamp));
            let set = |engine: SaseEngine| match round % 4 {
                0 | 1 => engine,
                _ => engine.with_partition_by("k".into()),
            };
            let mut in_order = Host::new(set((case.build)()), false);
            let of_time_order: HashSet<String> = (input.iter())
                .flat_map(|event| in_order.feed(event))
                .map(|m| by_alias(&m))
                .collect();
            let mut own = Host::new(set((case.build)()), false);
            let mut by_step = Host::new(set((case.build)()), true);
            // Every other time the clocks of some allow for their own order.
            if !round.is_multiple_of(2) {
                for (ty, _) in case.types {
                    let by = [0, 0, 3_000, 40_000][rng.below(4) as usize];
                    let by = TimeDelta::milliseconds(by);
                    own.held_back.push((*ty, by));
                    by_step.held_back.push((*ty, by));
                }
            }
            let (mut begun, mut given_once) = (HashSet::new(), HashSet::new());
            for (_, event) in &arriving {
                let expected = own.feed(event);
                for m in by_step.feed(event) {
                    let of = format!("{}, round {round}: {}", case.name, by_alias(&m));
                    assert!(case.right(&m), "{of}");
                    begun.insert(first(&m));
                    more += usize::from(of_time_order.contains(&by_alias(&m)));
                    assert!(given_once.insert(by_alias(&m)), "{of}, twice");
                }
                let is_right = |m: &&MatchResult| of_time_order.contains(&by_alias(m));
                for m in expected.iter().filter(is_right) {
                    let of = format!("{}, round {round}: {}", case.name, by_alias(m));
                    let mut its = m.captured.values();
                    assert!(its.any(|e| begun.contains(&e.timestamp)), "{of}, not begun");
                    right += 1;
                    short += usize::from(!begun.contains(&first(m)));
                }
            }
        }
        let counts = format!("{}: {right}, {short} short, {more}", case.name);
        assert!(
            right > 100 && short * 100 <= right && more > 2 * right,
            "{counts}"
        );
    }
}

/// A run in the `and` that opened it takes what is stamped before its first event once
/// the pattern holds that one no more, and the match comes once: whether the clocks have
/// passed it, one of them has and has gone back since, or it has left for want of room.
/// While it is held, the run of what comes before finds it.
#[test]
fn a_run_of_an_and_takes_what_is_before_an_event_that_is_held_no_more() {
    let two = || engine(vec![and(step("A"), keyed("B", "b", "a"))], WITHIN);
    let given = |host: &mut Host, event: &Event| -> Vec<String> {
        host.feed(event).iter().map(by_alias).collect()
    };
    let once = |a: i64, b: i64| [format!("[(\"a\", {a}), (\"b\", {b})] None")];
    for steps in [false, true] {
        // Held: `B` has not come to it.
        let mut host = Host::new(two(), steps);
        given(&mut host, &ev("A", 1, 0, secs(20)));
        assert_eq!(given(&mut host, &ev("B", 2, 0, secs(15))), once(1, 2));
        // `B`, of another key, has passed it.
        let mut host = Host::new(two(), steps);
        given(&mut host, &ev("A", 1, 0, secs(20)));
        given(&mut host, &ev("B", 2, 1, secs(25)));
        assert_eq!(given(&mut host, &ev("B", 3, 0, secs(15))), once(1, 3));
        // Time alone had moved the clock of `B`, which is read for the first time.
        let mut host = Host::new(two(), steps);
        given(&mut host, &ev("A", 1, 0, secs(20)));
        host.clocks.insert("B".into(), at(secs(25)));
        host.keep();
        host.clocks.remove("B");
        assert_eq!(given(&mut host, &ev("B", 2, 0, secs(15))), once(1, 2));
        // More of them than the pattern has room for, each of its own key: the first
        // has left, the last is held.
        let mut host = Host::new(two().with_partition_by("k".into()), steps);
        for n in 0..10_050 {
            given(&mut host, &ev("A", n, n, secs(20) + n / 2));
        }
        assert_eq!(given(&mut host, &ev("B", -1, 0, secs(15))), once(0, -1));
        let last = given(&mut host, &ev("B", -2, 10_049, secs(16)));
        assert_eq!(last, once(10_049, -2));
    }
}

/// A run that made room at the cap in the `and` that opened it is lost to an event
/// stamped before its first one, once that one is held no more: `B` has passed it, or
/// time alone had moved its clock there. While it is held, the run of that event finds
/// it, and nothing is lost.
#[test]
fn a_run_of_an_and_that_made_room_is_lost_once_its_event_is_held_no_more() {
    for (passed, by_time) in [(false, false), (true, false), (true, true)] {
        let two = engine(vec![and(step("A"), keyed("B", "b", "a"))], WITHIN);
        let two = two.with_partition_by("k".into()).with_max_runs(2);
        let mut host = Host::new(two, true);
        host.feed(&ev("A", 1, 0, secs(20)));
        host.feed(&ev("A", 2, 0, secs(21)));
        if by_time {
            host.clocks.insert("B".into(), at(secs(22)));
            host.keep();
            host.clocks.remove("B");
            // The clock of `B` is asked again where it has gone back to.
            host.feed(&ev("A", 3, 1, secs(23)));
            host.feed(&ev("B", 4, 1, secs(16)));
        } else if passed {
            host.feed(&ev("B", 4, 1, secs(22)));
        }
        host.feed(&ev("A", 5, 0, secs(40)));
        let before = lost(&host.engine);
        let given = host.feed(&ev("B", 6, 0, secs(15)));
        let counted = lost(&host.engine) - before;
        // The first run has left, and the second is there.
        let (a, runs) = if passed { (2, 1) } else { (1, 0) };
        let given: Vec<String> = given.iter().map(by_alias).collect();
        let expected = [format!("[(\"a\", {a}), (\"b\", 6)] None")];
        assert_eq!((&given[..], counted), (&expected[..], runs));
    }
}

/// What was read before the event that a step follows is read again by a sequence
/// of steps that each take one event, or of `and`s of them, and by one that absences
/// end.
#[test]
fn a_sequence_reads_again_with_absences_at_its_end_or_without() {
    let cases = cases();
    let again = cases.iter().filter(|case| case.reads_again());
    let again: Vec<_> = again.map(|case| case.name).collect();
    let expected = [
        "two steps",
        "three steps",
        "one type twice",
        "an absence at the end",
        "an absence after the first step",
        "two absences at the end",
        "an and at the end",
        "an and, then a step",
    ];
    assert_eq!(again, expected);
}

/// A source that lags behind the others, its own events in order, is found
/// as they are: the same matches, whatever each type lags, from nothing to a
/// hundred times the `within`, as long as the events of a match come in the
/// order of its steps. In a sequence of plain steps, and in one that absences end,
/// they come in any order.
#[test]
fn sources_that_lag_give_what_they_give_in_time_order() {
    for case in cases() {
        let mut found = 0;
        for round in 0..48 {
            let mut rng = Rng(round * 0x2545_F491 + 11);
            let input = in_time_order(&mut rng, case.types, 300, 1_500);
            let most = [1_000, 10_000, 100_000, 1_000_000][round as usize % 4];
            let mut lags: Vec<u64> = case.types.iter().map(|_| rng.below(most)).collect();
            if !case.reads_again() {
                // Each source lags at least as much as the one before it.
                lags.sort_unstable();
            }
            let lag = |event: &Event| {
                let (_, source) = case
                    .types
                    .iter()
                    .find(|(ty, _)| *ty == &*event.event_type)
                    .unwrap();
                lags[*source] as i64
            };
            let mut arriving: Vec<&Event> = input.iter().collect();
            arriving.sort_by_key(|event| {
                (
                    event.timestamp.timestamp_millis() + lag(event),
                    event.timestamp,
                )
            });
            // No cap here: what it lets go depends on the order of arrival.
            let uncapped = [0, 8, 16, 7, 15, 23][round as usize % 6];
            let run = |input: &[&Event], steps: bool| {
                let mut host = Host::new(set((case.build)(), uncapped), steps);
                let mut given: Vec<String> = Vec::new();
                for event in input {
                    given.extend(host.feed(event).iter().map(by_alias));
                }
                given.extend(host.end().iter().map(by_alias));
                assert_eq!(host.engine.total_runs_dropped, 0);
                counted(given)
            };
            let expected = run(&input.iter().collect::<Vec<_>>(), false);
            let given = run(&arriving, true);
            assert_eq!(given, expected, "{}, lags {lags:?} ms", case.name);
            found += given.len();
        }
        assert!(found > 0, "{}: nothing matched", case.name);
    }
}

// ---------------------------------------------------------------------------
// Where a run past its end waits
// ---------------------------------------------------------------------------

/// Where a type lags by less than an eighth of the `within`, or by fewer than
/// thirty-two events, no run is kept for it. Where it lags by more, a run is
/// kept that long after its end, eight events later at most.
#[test]
fn a_run_past_its_end_stays_where_it_was_for_a_while() {
    let pattern = || engine(vec![step("A"), keyed("B", "b", "a")], WITHIN);
    for (between, lag, keeps) in [
        (10, 1_200, false),
        (10, 1_400, true),
        (1_000, 31_000, false),
        (1_000, 42_000, true),
    ] {
        for (form, pattern) in [
            ("listed", pattern().with_predicate_index(false)),
            ("filed", pattern().with_predicate_index(true)),
            ("partitioned", pattern().with_partition_by("k".into())),
        ] {
            let mut host = Host::new(pattern, true);
            let (mut kept, mut longest) = (false, 0);
            for n in 0..2_000 {
                // `A` and `B` in turn, no two of one key.
                let now = n * between;
                let _ = host.feed(&match n % 2 {
                    0 => ev("A", n, n / 2 % 3, now),
                    _ => ev("B", n, -1, now - lag),
                });
                let engine = &host.engine;
                kept |= engine.kept_runs().next().is_some();
                let partitions = engine.partitioned_runs.values();
                let held = engine.runs.iter().chain(engine.parked_runs());
                let held = held.chain(partitions.flat_map(|partition| partition.all_runs()));
                let first = held.filter_map(|run| run.event_time_deadline).min();
                let past = at(now) - first.unwrap();
                longest = longest.max(past.num_milliseconds() / between);
            }
            let context = format!("{form}, {lag} ms behind");
            assert_eq!(kept, keeps, "{context}");
            let most = (1_250 / between).max(32) + 8;
            assert!(longest <= most, "{context}: {longest} events past its end");
        }
    }
}

/// Reads `field > alias.field`, and counts the readings.
#[derive(Default)]
struct Readings(AtomicUsize);

impl ExprEvaluator for Readings {
    fn eval(
        &self,
        expr: &Expr,
        event: &Event,
        captured: &FxHashMap<String, SharedEvent>,
    ) -> Option<Value> {
        let Expr::Binary { left, right, .. } = expr else {
            panic!("{expr:?}");
        };
        let (Expr::Ident(field), Expr::Member { expr: alias, .. }) = (&**left, &**right) else {
            panic!("{expr:?}");
        };
        let Expr::Ident(alias) = &**alias else {
            panic!("{expr:?}");
        };
        self.0.fetch_add(1, Ordering::Relaxed);
        match (event.get(field)?, captured[alias].get(field)?) {
            (Value::Int(a), Value::Int(b)) => Some(Value::Bool(a > b)),
            _ => None,
        }
    }

    fn indexable_comparisons(&self) -> bool {
        true
    }
}

/// `v > <of>.v`, read by the evaluator.
fn rises(of: &str) -> Predicate {
    let name = |name: &str| Box::new(Expr::Ident(name.into()));
    Predicate::Expr(Box::new(Expr::Binary {
        op: BinOp::Gt,
        left: name("v"),
        right: Box::new(Expr::Member {
            expr: name(of),
            member: "v".into(),
        }),
    }))
}

fn same(field: &str, of: &str) -> Predicate {
    Predicate::CompareRef {
        field: field.into(),
        op: CompareOp::Eq,
        ref_alias: of.into(),
        ref_field: field.into(),
    }
}

/// A part of a condition that reads the event alone.
fn is_ok() -> Predicate {
    Predicate::Compare {
        field: "ok".into(),
        op: CompareOp::Eq,
        value: Value::Int(1),
    }
}

/// A step on `event_type` where each of `parts` holds.
fn where_all(event_type: &str, parts: Vec<Predicate>) -> SasePattern {
    let both = |a, b| Predicate::And(Box::new(a), Box::new(b));
    SasePattern::Event {
        event_type: event_type.into(),
        predicate: parts.into_iter().reduce(both),
        alias: Some(event_type.to_lowercase()),
    }
}

/// An event of the type and the time of `event`, of `id`: in most of them each
/// field has a number of the few there are, in some another kind of value or
/// none.
fn with_gaps(rng: &mut Rng, event: &Event) -> Event {
    let mut gaps =
        Event::new(event.event_type.clone()).with_field("id", event.get("id").cloned().unwrap());
    gaps.timestamp = event.timestamp;
    for (field, values) in [("k", 2), ("v", 7), ("w", 3), ("ok", 3)] {
        let value = Value::Int(rng.below(values) as i64);
        gaps = match rng.below(24) {
            0 => gaps,
            1 => gaps.with_field(field, Value::Null),
            2 => gaps.with_field(field, Value::str("x")),
            _ => gaps.with_field(field, value),
        };
    }
    gaps
}

/// Whether its pattern has kept a run past its end or left it where it was,
/// an event does the same to it: the same matches in the same order, and the
/// same counts. One engine leaves the runs where they are for a while, the
/// other keeps them at once.
#[test]
fn an_event_does_the_same_to_a_run_past_its_end_wherever_it_waits() {
    fn conditions(name: &'static str, build: fn() -> SaseEngine) -> Case {
        Case {
            name,
            types: &[("A", 0), ("B", 1), ("C", 2)],
            order: None,
            build,
        }
    }
    let mut cases = cases();
    cases.extend([
        conditions("a part of the event alone", || {
            let b = where_all("B", vec![is_ok(), same("k", "a")]);
            engine(vec![step("A"), b], WITHIN)
        }),
        conditions("nothing but a part of the event alone", || {
            let c = where_all("C", vec![is_ok()]);
            engine(vec![step("A"), step("B"), c], WITHIN)
        }),
        conditions("a closure alone", || engine(vec![all(step("A"))], WITHIN)),
        conditions("an ordering", || {
            engine(vec![step("A"), where_all("B", vec![rises("a")])], WITHIN)
        }),
        conditions("an equality and an ordering", || {
            let b = where_all("B", vec![rises("a"), same("k", "a")]);
            let c = where_all("C", vec![is_ok(), same("w", "a"), rises("b")]);
            engine(vec![step("A"), b, c], WITHIN)
        }),
        conditions("a closure with an ordering", || {
            let b = all(where_all("B", vec![rises("a"), is_ok()]));
            engine(vec![step("A"), b, keyed("C", "c", "a")], WITHIN)
        }),
    ]);
    // The host ends the runs of the others in a pass of its own.
    cases.retain(|case| !Host::new((case.build)(), true).engine.follows_host_clock());
    let mut leave_none = Vec::new();
    for case in &cases {
        let (mut found, mut read, mut left) = (0, 0, 0);
        for round in 0..24 {
            let mut rng = Rng(round * 0x6A09_E667 + 13);
            // The `within` in dozens of events or in a few, and a lag of
            // less or of a few times as long. An index that comes and goes by
            // the number of runs has dozens, and silences: after one, its runs
            // are past their end all at once.
            let (inputs, silence) = if round % 3 == 0 { (2, 15_000) } else { (3, 0) };
            let input = rng.below(inputs) as usize;
            let (gap, most) = [(300, 3_000), (300, 40_000), (2_000, 40_000)][input];
            let mut arriving: Vec<(i64, Event)> = Vec::new();
            for (n, mut event) in (0..).zip(in_time_order(&mut rng, case.types, 200, gap)) {
                event.timestamp += TimeDelta::milliseconds(n / 50 * silence);
                let late = if rng.below(3) == 0 {
                    rng.below(most)
                } else {
                    0
                };
                let arrival = event.timestamp.timestamp_millis() + late as i64;
                arriving.push((arrival, with_gaps(&mut rng, &event)));
            }
            arriving.sort_by_key(|(arrival, event)| (*arrival, event.timestamp));
            let host = || {
                let readings = Arc::new(Readings::default());
                let mut engine = set((case.build)(), round);
                engine.set_evaluator(readings.clone());
                (Host::new(engine, true), readings)
            };
            let ((mut leaves, reads), (mut keeps, _)) = (host(), host());
            for (_, event) in &arriving {
                keeps.keep();
                let at = || format!("{}, round {round}: {event:?}", case.name);
                let given = all_shown(&leaves.feed(event));
                assert_eq!(given, all_shown(&keeps.feed(event)), "{}", at());
                let seen = |host: &Host| {
                    let hidden = host.engine.total_steps_out_of_order;
                    (counts(&host.engine), hidden, host.open())
                };
                assert_eq!(seen(&leaves), seen(&keeps), "{}", at());
                found += given.len();
                let in_place = |host: &Host| host.held() - host.engine.kept_runs().count();
                left += usize::from(in_place(&leaves) > in_place(&keeps));
            }
            read += reads.0.load(Ordering::Relaxed);
        }
        assert!(found > 0, "{}: nothing matched", case.name);
        let reads = case.name.contains("ordering");
        assert_eq!(read > 0, reads, "{}: {read} readings", case.name);
        if left == 0 {
            leave_none.push(case.name);
        }
    }
    // Each event ends or keeps the runs of these.
    let none = [
        "a trend, then a step",
        "an absence in the middle",
        "a .not()",
    ];
    assert_eq!(leave_none, none);
}

/// A run past its end that stays where it was waits for no event that would
/// not find it among the kept runs: none stamped past that end too, and none
/// once the run is over. Nothing of such an event is read, not even what its
/// step reads of it alone.
#[test]
fn nothing_is_read_of_an_event_for_a_run_past_its_end_that_it_does_not_find() {
    let b = |part| where_all("B", vec![is_ok(), part]);
    let no_less = Predicate::CompareRef {
        field: "v".into(),
        op: CompareOp::Ge,
        ref_alias: "a".into(),
        ref_field: "v".into(),
    };
    // The run ends at 10 s. The last `B` of each has no `ok`: read, it counts.
    let past_the_end = || vec![ev("B", 2, 2, secs(11))];
    let over = || {
        let refused = ev("B", 2, 1, secs(12)).with_field("ok", Value::Int(0));
        vec![refused, ev("B", 3, 1, secs(9))]
    };
    for (case, second, events) in [
        (
            "past the end of a run before an `or`",
            or(b(same("k", "a")), keyed("C", "c", "a")),
            past_the_end(),
        ),
        ("over, found by an ordering", b(no_less), over()),
        ("over, found by an equality", b(same("k", "a")), over()),
    ] {
        let (last, others) = events.split_last().unwrap();
        let mut stayed = 0;
        // A pattern ends its runs every eight events, by a count of its own.
        for before in 0..8 {
            let pattern = engine(vec![step("A"), second.clone()], WITHIN);
            let mut host = Host::new(pattern.with_predicate_index(true), true);
            for id in 0..before {
                let _ = host.feed(&ev("B", id, 0, 0));
            }
            let _ = host.feed(&ev("A", 1, 1, 0));
            for event in others {
                assert!(host.feed(event).is_empty(), "{case}");
            }
            stayed += host.held();
            assert!(host.feed(last).is_empty(), "{case}");
            let read = host.engine.total_events_without_value;
            assert_eq!(read, 0, "{case}, after {before} events");
        }
        assert!(stayed > 4, "{case}: {stayed}");
    }
}
