//! A run of a sequence waits for the types it needs: it ends once the clock
//! of one of them has passed its deadline, and what is read of another type
//! alone does not end it. So the events of a source that lags behind those of
//! the steps before find the runs that wait for them, each source in its own
//! order, as windows and absences do.
//!
//! An event can also come behind the others of its own type: one site sends
//! later than another. What starts then waits as much longer as that event came
//! late, so the rest of that site's events find it.
//!
//! Each program here is fed one event at a time, in batches, and restarted
//! from its snapshot after every event: the results and the losses are the
//! same. At its cap, a restarted one counts fewer runs: it does not know which
//! have made room before.

use std::collections::BTreeSet;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use serde_json::json;
use varpulis_engine::{Emit, LossCounters, Program};
use varpulis_runtime::persistence::EngineCheckpoint;
use varpulis_runtime::{codec, Event, StreamingEventReader};

/// The events of an event file's lines, `@60s Order { id: 1 }`.
fn events(lines: &str) -> Vec<Event> {
    StreamingEventReader::new(lines.as_bytes())
        .collect::<Result<_, _>>()
        .unwrap_or_else(|e| panic!("{e}\n{lines}"))
}

fn compile(vpl: &str) -> Program {
    Program::compile(vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"))
}

/// Each result as `Stream field=value ... @second`, the fields by name.
fn shown(emits: &[Emit]) -> Vec<String> {
    let line = |emit: &Emit| {
        let at = emit.event.timestamp.timestamp_micros() as f64 / 1e6;
        let json = emit.to_json();
        let fields = json.as_object().unwrap().iter();
        let fields =
            fields.filter(|(name, _)| !matches!(name.as_str(), "event_type" | "timestamp"));
        let fields: Vec<String> = fields.map(|(name, v)| format!(" {name}={v}")).collect();
        format!("{}{} @{at}", emit.stream, fields.concat())
    };
    emits.iter().map(line).collect()
}

/// What each event of `input` gives, then the end of the input.
fn calls(vpl: &str, input: &[Event]) -> Vec<Vec<String>> {
    calls_at_most(None, vpl, input).0
}

/// As [`calls`], with at most `max_runs` open runs, and what was lost.
fn calls_at_most(
    max_runs: Option<usize>,
    vpl: &str,
    input: &[Event],
) -> (Vec<Vec<String>>, LossCounters) {
    let load = || {
        let mut program = compile(vpl);
        if let Some(max_runs) = max_runs {
            program.set_max_runs(max_runs);
        }
        program
    };
    let mut program = load();
    let mut restarted = load();
    // What the programs before each restart lost.
    let mut carried = LossCounters::default();
    let mut given: Vec<Vec<String>> = Vec::new();
    for event in input {
        given.push(shown(&program.feed(event.clone()).unwrap()));
        let snapshot = restarted.snapshot().unwrap();
        carried = carried.zip_with(restarted.losses(), u64::saturating_add);
        restarted = load();
        restarted.restore(&snapshot).unwrap();
        let after_a_restore = shown(&restarted.feed(event.clone()).unwrap());
        assert_eq!(Some(&after_a_restore), given.last(), "restarted\n{vpl}");
        let mut losses = carried.zip_with(restarted.losses(), u64::saturating_add);
        if max_runs.is_some() {
            let dropped = program.losses().runs_dropped;
            let told = format!("restarted, at {event:?}: {losses:?}\n{vpl}");
            assert!(losses.runs_dropped <= dropped, "{told}");
            losses.runs_dropped = dropped;
        }
        assert_eq!(losses, program.losses(), "restarted, at {event:?}\n{vpl}");
    }
    given.push(shown(&program.end_of_input().unwrap()));
    let after_a_restore = shown(&restarted.end_of_input().unwrap());
    assert_eq!(Some(&after_a_restore), given.last(), "restarted\n{vpl}");
    for size in [2, 3, input.len()] {
        let mut batches = load();
        let mut out = Vec::new();
        for batch in input.chunks(size) {
            out.extend(shown(&batches.feed_batch(batch.to_vec()).unwrap()));
        }
        out.extend(shown(&batches.end_of_input().unwrap()));
        assert_eq!(out, given.concat(), "{size} events at a time\n{vpl}");
        let losses = batches.losses();
        assert_eq!(losses, program.losses(), "{size} events at a time\n{vpl}");
    }
    (given, program.losses())
}

/// The results of the stream `of`, each with the second of the event whose
/// call gives it, or `end`.
fn given(vpl: &str, lines: &str, of: &str) -> Vec<String> {
    given_at_most(None, vpl, lines, of).0
}

/// As [`given`], with at most `max_runs` open runs, and what was lost.
fn given_at_most(
    max_runs: Option<usize>,
    vpl: &str,
    lines: &str,
    of: &str,
) -> (Vec<String>, LossCounters) {
    let input = events(lines);
    let mut given = Vec::new();
    let (calls, losses) = calls_at_most(max_runs, vpl, &input);
    for (i, results) in calls.into_iter().enumerate() {
        let call = input.get(i).map_or("end".to_string(), |event| {
            (event.timestamp.timestamp_millis() as f64 / 1e3).to_string()
        });
        let results = results
            .into_iter()
            .filter(|result| result.split(' ').next() == Some(of));
        given.extend(results.map(|result| format!("{call}: {result}")));
    }
    (given, losses)
}

/// What `input` gives of the stream `of`, in no particular order.
fn found(vpl: &str, input: &[Event], of: &str) -> Vec<String> {
    let mut found = calls(vpl, input).concat();
    found.retain(|result| result.split(' ').next() == Some(of));
    found.sort();
    found
}

/// The events of `input` as they come when each type of `lags` is read that
/// many seconds behind the others, in its own order.
fn lagging(input: &[Event], lags: &[(&str, i64)]) -> Vec<Event> {
    let comes = |event: &Event| {
        let lag = lags.iter().find(|(ty, _)| **ty == *event.event_type);
        event.timestamp + TimeDelta::seconds(lag.map_or(0, |(_, lag)| *lag))
    };
    let mut input = input.to_vec();
    input.sort_by_key(comes);
    input
}

/// Thirty users who log in a minute or so apart, each with a transfer inside
/// the five minutes that follow: every pair is found, whatever the log of
/// the transfers lags behind that of the logins.
#[test]
fn a_log_that_lags_gives_every_pair() {
    let mut lines = Vec::new();
    let mut pairs = Vec::new();
    for user in 0..30 {
        let login = 67 * user;
        let transfer = login + 10 + 53 * user % 290;
        lines.push((login, format!("Login {{ user: {user} }}")));
        lines.push((transfer, format!("Transfer {{ user: {user}, amount: 5 }}")));
        pairs.push(format!("Fast amount=5 user={user} @{transfer}"));
    }
    lines.sort();
    pairs.sort();
    let lines: Vec<String> = lines
        .iter()
        .map(|(at, e)| format!("@{at}s {e}\n"))
        .collect();
    let input = events(&lines.concat());
    for by_key in ["", "\n    .partition_by(user)"] {
        let vpl = format!(
            "stream Fast = Login as l -> Transfer where user == l.user as t
    .within(5m){by_key}
    .emit(user: l.user, amount: t.amount)
"
        );
        for lag in [0, 60, 240, 300, 420, 900, 86_400] {
            let input = lagging(&input, &[("Transfer", lag)]);
            assert_eq!(found(&vpl, &input, "Fast"), pairs, "{lag} s behind{by_key}");
        }
    }
}

/// Draws the same numbers from a seed on every run (xorshift64*).
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) % n
    }

    fn one_of<T: Copy>(&mut self, all: &[T]) -> T {
        all[self.below(all.len() as u64) as usize]
    }
}

/// `n` events of three types with a key and a number, 3 to 40 seconds apart,
/// drawn from `seed`.
fn three_logs(seed: u64, n: i64) -> Vec<Event> {
    let mut rng = Rng(seed);
    let mut at = 0;
    let lines: Vec<String> = (0..n)
        .map(|n| {
            at += 3 + rng.below(38);
            let ty = rng.one_of(&["A", "B", "C"]);
            let (k, ok) = (rng.below(3), rng.below(2) == 0);
            format!("@{at}s {ty} {{ k: {k}, n: {n}, ok: {ok} }}\n")
        })
        .collect();
    events(&lines.concat())
}

const THREE_LOGS: &str = "
event A:
    k: int
    n: int
    ok: bool

event B:
    k: int
    n: int
    ok: bool

event C:
    k: int
    n: int
    ok: bool
";

/// A rule over three logs, by the forms it can take: whatever `B` lags
/// behind `A`, and `C` behind `B`, it gives what it gives with the logs read
/// in step. Where a closure takes `B` until `C` comes, a `B` before the `C`
/// cancels, or either of the two will do, which of them is read first
/// decides, so those two lag alike.
#[test]
fn each_form_of_a_rule_gives_the_same_whatever_its_later_logs_lag() {
    let pattern = |steps: &str, emit: &str| {
        format!("pattern P = {steps} within 5m\n\nstream Out = P\n    .emit({emit})\n")
    };
    let absence = |good: &str, forbidden: &str| {
        let steps = format!("A as a -> B where k == a.k as b -> NOT {forbidden}");
        format!("{good}{}", pattern(&steps, "a: a.n, b: b.n"))
    };
    // Its name, whether `B` and `C` lag alike, and the program.
    let forms = [
        (
            "three steps",
            false,
            pattern(
                "A as a -> B where k == a.k as b -> C where k == a.k as c",
                "a: a.n, b: b.n, c: c.n",
            ),
        ),
        (
            "three steps by key",
            false,
            "stream Out = A as a -> B as b -> C as c
    .within(5m)
    .partition_by(k)
    .emit(a: a.n, b: b.n, c: c.n)
"
            .to_string(),
        ),
        (
            "each event of a step, then each of the next",
            false,
            pattern(
                "A as a -> each B where k == a.k as b -> each C where k == a.k as c",
                "a: a.n, b: b.n, c: c.n",
            ),
        ),
        (
            "each event of a step by key",
            false,
            "stream Out = A as a -> each B as b -> C as c
    .within(5m)
    .partition_by(k)
    .emit(a: a.n, b: b.n, c: c.n)
"
            .to_string(),
        ),
        (
            "each event of a step, then an absence",
            false,
            pattern(
                "A as a -> each B where k == a.k as b -> NOT C where k == a.k and ok == true",
                "a: a.n, b: b.n",
            ),
        ),
        (
            "both, in either order",
            false,
            pattern(
                "A as a -> (B where k == a.k as b and C where k == a.k as c)",
                "a: a.n, b: b.n, c: c.n, ms: match_duration_ms, rate: match_rate",
            ),
        ),
        (
            "an absence between two steps",
            true,
            pattern(
                "A as a -> NOT B where k == a.k -> C where k == a.k as c",
                "a: a.n, c: c.n",
            ),
        ),
        (
            "an absence, its filter in the step",
            false,
            absence("", "C where k == a.k and ok == true"),
        ),
        (
            "an absence, its filter in a stream",
            false,
            absence(
                "stream Good = C.where(ok == true)\n\n",
                "Good where k == a.k",
            ),
        ),
        (
            "an absence, its filter in a stream that emits",
            false,
            absence(
                "stream Good = C.where(ok == true).emit(k: k)\n\n",
                "Good where k == a.k",
            ),
        ),
        (
            "a closure at the end",
            false,
            "stream Out = A as a -> B where k == a.k as b -> all C where k == a.k as c
    .within(5m)
    .longest()
    .emit(a: a.n, b: b.n, cs: count(c))
"
            .to_string(),
        ),
        (
            "a .not() clause",
            true,
            "stream Out = A as a -> C where k == a.k as c
    .within(5m)
    .not(B where k == a.k)
    .emit(a: a.n, c: c.n)
"
            .to_string(),
        ),
        (
            "a closure in the middle",
            true,
            pattern(
                "A as a -> all B where k == a.k as b -> C where k == a.k as c",
                "a: a.n, bs: count(b), c: c.n",
            ),
        ),
        (
            "either of two",
            true,
            pattern(
                "A as a -> (B where k == a.k as b or C where k == a.k as c)",
                "a: a.n",
            ),
        ),
    ];
    let input = three_logs(0x5EED, 120);
    for (form, alike, program) in &forms {
        let vpl = format!("{THREE_LOGS}\n{program}");
        let in_step = found(&vpl, &input, "Out");
        assert!(in_step.len() > 5, "{form}: {in_step:?}");
        for (b, c) in [(60, 60), (400, 400), (0, 400), (400, 900), (50, 90_000)] {
            if *alike && b != c {
                continue;
            }
            let input = lagging(&input, &[("B", b), ("C", c)]);
            assert_eq!(
                found(&vpl, &input, "Out"),
                in_step,
                "{form}: B {b} s behind, C {c} s"
            );
        }
    }
}

/// What `input` gives of the stream `of`, in no particular order, by a program that is
/// restarted from its snapshot after every `each` events, and what it lost.
fn found_restarted(each: usize, vpl: &str, input: &[Event], of: &str) -> (Vec<String>, u64) {
    let mut program = compile(vpl);
    let (mut found, mut cut) = (Vec::new(), 0);
    for events in input.chunks(each) {
        let snapshot = program.snapshot().unwrap();
        program = compile(vpl);
        program.restore(&snapshot).unwrap();
        for event in events {
            found.extend(shown(&program.feed(event.clone()).unwrap()));
        }
        cut += program.losses().late_runs_cut;
    }
    found.extend(shown(&program.end_of_input().unwrap()));
    found.retain(|result| result.split(' ').next() == Some(of));
    found.sort();
    (found, cut)
}

/// An `and` finds what it finds in time order whichever of its logs lag, and whatever
/// they do behind one another: alone, after a step or before one, before an absence, with
/// an operand that reads another, two of one type, the second of which can take what the
/// first refuses, or one that takes either of two events of a type.
#[test]
fn an_and_gives_the_matches_of_time_order_whatever_its_logs_lag() {
    let forms = [
        ("(A as a and B as b)", "a: a.n, b: b.n"),
        (
            "(A as a and B where ok == a.ok as b and C where ok == b.ok as c)",
            "a: a.n, b: b.n, c: c.n, ms: match_duration_ms",
        ),
        (
            "(A as p and A where n > p.n + 4 as q and B where ok as b)",
            "p: p.n, q: q.n, b: b.n",
        ),
        (
            "C as c -> (A where n > c.n + 2 as a and B where ok == a.ok as b)",
            "a: a.n, b: b.n, c: c.n",
        ),
        (
            "(A as a and B where ok != a.ok as b) -> C where n > b.n + 3 as c",
            "a: a.n, b: b.n, c: c.n",
        ),
        (
            "(A as a and B where ok as b) -> NOT C where ok == a.ok",
            "a: a.n, b: b.n",
        ),
        (
            "(A as a and C as c) -> (A where ok as z and B where n > a.n as b)",
            "a: a.n, c: c.n, z: z.n, b: b.n",
        ),
        (
            "((A where ok == b.ok as a or A where k == b.k as a) and B as b and C as c)",
            "a: a.n, b: b.n, c: c.n",
        ),
        (
            "(A where n > 2 and n > b.n + 4 as p and A where n > 3 and n <= b.n + 4 as q and B as b)",
            "p: p.n, q: q.n, b: b.n",
        ),
        (
            "C as c -> (A as a and B as b) -> C as d",
            "a: a.n, b: b.n, c: c.n, d: d.n",
        ),
        (
            "C as c -> (A where ok as a and B as b) -> NOT C where ok",
            "a: a.n, b: b.n, c: c.n",
        ),
    ];
    for (at, (steps, emit)) in (0..).zip(forms) {
        for key in ["", " partition by k"] {
            let vpl = format!(
                "{THREE_LOGS}\npattern P = {steps} within 4m{key}\n\nstream Out = P\n    \
                 .emit({emit})\n"
            );
            let short = three_logs(90_000 + at, 24);
            let long = three_logs(90_100 + at, 240);
            let of_short = found(&vpl, &short, "Out");
            let (of_long, _) = found_restarted(240, &vpl, &long, "Out");
            assert!(of_long.len() > 10, "{vpl}\n{of_long:?}");
            for (a, b, c) in [
                (0, 70, 0),
                (90, 0, 0),
                (200, 9, 110),
                (0, 30, 700),
                (900, 4000, 0),
            ] {
                let lags = [("A", a), ("B", b), ("C", c)];
                let told = format!("{lags:?} s behind\n{vpl}");
                assert_eq!(
                    found(&vpl, &lagging(&short, &lags), "Out"),
                    of_short,
                    "{told}"
                );
                let late = lagging(&long, &lags);
                assert_eq!(
                    found_restarted(37, &vpl, &late, "Out"),
                    (of_long.clone(), 0),
                    "{told}"
                );
                // Several at one time: they follow each other as they are read.
                let late = lagging(&every(45, &long), &lags);
                let mut in_order = late.clone();
                in_order.sort_by_key(|event| event.timestamp);
                assert_eq!(
                    found_restarted(37, &vpl, &late, "Out"),
                    found_restarted(240, &vpl, &in_order, "Out"),
                    "at one time, {told}"
                );
            }
        }
    }
}

/// The events of `input`, each at the last multiple of so many `seconds` before its time.
fn every(seconds: i64, input: &[Event]) -> Vec<Event> {
    let mut input = input.to_vec();
    for event in &mut input {
        let past = event.timestamp.timestamp() % seconds;
        event.timestamp -= TimeDelta::seconds(past);
    }
    input
}

/// A run that a late event moves on from an `and` goes on after the last event that it
/// has taken there: of those of that time, the ones that were read after it. It does so
/// wherever the program is restarted.
#[test]
fn a_run_goes_on_from_an_and_after_the_last_event_that_it_took() {
    let to_c = |and: &str| {
        let steps = format!("C as c -> ({and}) -> C as d");
        pattern(&steps, "a: a.n, b: b.n, c: c.n, d: d.n")
    };
    let to_none = pattern(
        "C as c -> (A as a and B as b) -> NOT C",
        "a: a.n, b: b.n, c: c.n",
    );
    let the_next: Found = &["Out a=5 b=6 c=1 d=6 @6"];
    let rows: [(String, Read, Found); 9] = [
        (
            to_c("A as a and B as b"),
            &[
                ("C", 1, 1),
                ("B", 6, 1),
                ("C", 6, 1),
                ("A", 5, 1),
                ("C", 8, 1),
            ],
            the_next,
        ),
        // What was read before the `B` comes before it.
        (
            to_c("A as a and B as b"),
            &[
                ("C", 1, 1),
                ("C", 6, 1),
                ("B", 6, 1),
                ("A", 5, 1),
                ("C", 8, 1),
            ],
            &["Out a=5 b=6 c=1 d=8 @8"],
        ),
        // The `B` has waited for `a` since it was read.
        (
            to_c("A as a and B where k == a.k as b"),
            &[
                ("C", 1, 1),
                ("B", 6, 1),
                ("C", 6, 1),
                ("A", 5, 1),
                ("C", 8, 1),
            ],
            the_next,
        ),
        // One that waited and that the `and` did not take changes nothing.
        (
            to_c("A as a and B where k == a.k as b"),
            &[
                ("C", 1, 1),
                ("B", 6, 1),
                ("C", 6, 1),
                ("B", 7, 2),
                ("A", 5, 1),
                ("C", 8, 1),
            ],
            the_next,
        ),
        // The last is the one at hand, at the time of the `B`.
        (
            to_c("A as a and B as b"),
            &[
                ("C", 1, 1),
                ("B", 6, 1),
                ("C", 6, 1),
                ("C", 8, 1),
                ("A", 6, 1),
            ],
            &["Out a=6 b=6 c=1 d=8 @8"],
        ),
        // So it is where the `C` of that time is held: the clock of the first step has
        // not come to it.
        (
            format!(
                "event X:\n    k: int\n    n: int\n\n{}",
                pattern(
                    "X as c -> (A where k == c.k as a and B as b) -> C as d",
                    "a: a.n, b: b.n, c: c.n, d: d.n",
                ),
            ),
            &[
                ("X", 1, 1),
                ("B", 6, 1),
                ("C", 6, 1),
                ("C", 8, 1),
                ("A", 5, 2),
                ("A", 6, 1),
            ],
            &["Out a=6 b=6 c=1 d=8 @8"],
        ),
        // The last of an `and` that the run went through as it read on.
        (
            pattern(
                "C as c -> A as a -> (A as e and B as b) -> C as d",
                "a: a.n, b: b.n, c: c.n, d: d.n, e: e.n",
            ),
            &[
                ("C", 1, 1),
                ("B", 6, 1),
                ("C", 6, 1),
                ("C", 9, 1),
                ("A", 4, 1),
                ("A", 5, 1),
            ],
            &["Out a=4 b=6 c=1 d=6 e=5 @6"],
        ),
        (
            to_none.clone(),
            &[
                ("C", 1, 1),
                ("B", 6, 1),
                ("C", 6, 1),
                ("A", 5, 1),
                ("C", 90, 1),
            ],
            &[],
        ),
        (
            to_none,
            &[
                ("C", 1, 1),
                ("C", 6, 1),
                ("B", 6, 1),
                ("A", 5, 1),
                ("C", 90, 1),
            ],
            &["Out a=5 b=6 c=1 @61"],
        ),
    ];
    for (program, read, in_time_order) in rows {
        let vpl = format!("{THREE_LOGS}\n{program}");
        let line = |(ty, at, k): &(&str, i64, i64)| format!("@{at}s {ty} {{ k: {k}, n: {at} }}\n");
        let lines: Vec<String> = read.iter().map(line).collect();
        let mut input = events(&lines.concat());
        assert_eq!(found(&vpl, &input, "Out"), in_time_order, "as read\n{vpl}");
        for each in 1..read.len() {
            let (restarted, _) = found_restarted(each, &vpl, &input, "Out");
            assert_eq!(restarted, in_time_order, "restarted after {each}\n{vpl}");
        }
        input.sort_by_key(|event| event.timestamp);
        assert_eq!(found(&vpl, &input, "Out"), in_time_order, "in order\n{vpl}");
    }
}

/// An operand of a later `and` that takes the type of a step before holds what is
/// read ahead of the event that opens its run: it waits for the other operand.
#[test]
fn an_operand_of_a_later_and_holds_what_is_read_before_the_opener_of_its_type() {
    let vpl = "pattern P = A as a -> (A as b and B as c) within 10s\n\n\
               stream Out = P\n    .watermark(out_of_order: 8s)\n    \
               .emit(a: a.n, b: b.n, c: c.n)\n";
    let input = events("@13s B { n: 3 }\n@11s A { n: 2 }\n@9s A { n: 1 }");
    assert_eq!(found(vpl, &input, "Out"), ["Out a=1 b=2 c=3 @13"]);
}

/// An event that comes behind the first of a run is not that run's: it opens one of its
/// own, which goes on to what was read before it. A run that was there takes it once,
/// and what it has been offered already is not offered to it again.
#[test]
fn a_run_of_an_and_takes_what_comes_after_its_first_event() {
    let both = |after: &str| pattern(&format!("{after} "), "a: a.n, b: b.n");
    let three = |steps: &str| pattern(steps, "a: a.n, b: b.n, c: c.n");
    let same: [(String, Read, Found); 10] = [
        (
            both("A as a and B where k == a.k as b"),
            &[("A", 10, 1), ("B", 6, 1), ("B", 12, 1)],
            &["Out a=10 b=12 @12", "Out a=10 b=6 @10"],
        ),
        // The run of the `B` finds the first `A` of its key, among those read.
        (
            both("A as a and B where k == a.k as b"),
            &[("A", 10, 2), ("A", 11, 1), ("A", 12, 1), ("B", 6, 1)],
            &["Out a=11 b=6 @11"],
        ),
        // What waits for `a` is judged with it, whichever of the two is read first.
        (
            three("A as a and B where k == a.k as b and C where n > b.n as c"),
            &[
                ("B", 8, 2),
                ("B", 14, 1),
                ("C", 12, 1),
                ("C", 16, 1),
                ("A", 6, 1),
            ],
            &["Out a=6 b=14 c=16 @16"],
        ),
        (
            three("A as a and B where k == a.k as b and C where n > b.n as c"),
            &[
                ("A", 6, 1),
                ("A", 9, 2),
                ("C", 12, 1),
                ("C", 16, 1),
                ("B", 14, 1),
            ],
            &["Out a=6 b=14 c=16 @16"],
        ),
        // The run of the first `A` has had the second as it came.
        (
            pattern(
                "A as p and A as q and A as r and B as b",
                "p: p.n, q: q.n, r: r.n, b: b.n",
            ),
            &[("A", 10, 1), ("A", 15, 1), ("B", 12, 1), ("A", 20, 1)],
            &["Out b=12 p=10 q=15 r=20 @20"],
        ),
        // It holds it once, where the second waits for `b` and `c` comes behind it.
        (
            pattern(
                "A where k == b.k as p and A where k == b.k as q \
                 and A where k == b.k as r and B as b and C as c",
                "p: p.n, q: q.n, r: r.n, b: b.n, c: c.n",
            ),
            &[
                ("A", 10, 1),
                ("A", 15, 1),
                ("C", 12, 1),
                ("B", 20, 1),
                ("A", 25, 1),
            ],
            &["Out b=20 c=12 p=10 q=15 r=25 @25"],
        ),
        // The first to come after the `and`, once its last event has come.
        (
            three("(A as a and B as b) -> C as c"),
            &[("A", 10, 1), ("C", 11, 1), ("C", 14, 1), ("B", 12, 1)],
            &["Out a=10 b=12 c=14 @14"],
        ),
        (
            three("C as c -> (A as a and B as b)"),
            &[
                ("A", 10, 1),
                ("B", 12, 1),
                ("B", 20, 1),
                ("C", 11, 1),
                ("A", 25, 1),
            ],
            &["Out a=25 b=12 c=11 @25"],
        ),
        // What an absence after the `and` forbids ends the run, though it was read first.
        (
            pattern("(A as a and B as b) -> NOT C", "a: a.n, b: b.n"),
            &[
                ("A", 10, 1),
                ("C", 15, 1),
                ("B", 12, 1),
                ("A", 90, 1),
                ("B", 91, 1),
                ("C", 200, 1),
            ],
            &["Out a=90 b=91 @150"],
        ),
        (
            pattern("(A as a and B as b) -> NOT C", "a: a.n, b: b.n"),
            &[("A", 10, 1), ("C", 11, 1), ("B", 12, 1), ("C", 80, 1)],
            &["Out a=10 b=12 @70"],
        ),
    ];
    give(same.map(|(program, read, found)| (program, read, found, found)));
}

/// The type, the second and the key of each event, as they are read.
type Read = &'static [(&'static str, i64, i64)];
type Found = &'static [&'static str];

/// The stream `Out` of the pattern `steps`, within a minute.
fn pattern(steps: &str, emit: &str) -> String {
    format!("pattern P = {steps} within 60s\n\nstream Out = P\n    .emit({emit})\n")
}

/// Each program, its events, what they give as they are read, and what they give
/// in time order.
fn give(rows: impl IntoIterator<Item = (String, Read, Found, Found)>) {
    for (program, read, as_read, in_time_order) in rows {
        let vpl = format!("{THREE_LOGS}\n{program}");
        let line = |(ty, at, k): &(&str, i64, i64)| format!("@{at}s {ty} {{ k: {k}, n: {at} }}\n");
        let lines: Vec<String> = read.iter().map(line).collect();
        let mut input = events(&lines.concat());
        assert_eq!(found(&vpl, &input, "Out"), as_read, "as read\n{vpl}");
        input.sort_by_key(|event| event.timestamp);
        assert_eq!(found(&vpl, &input, "Out"), in_time_order, "in order\n{vpl}");
    }
}

/// A sequence of steps that each take one event, or that are an `and` of such steps,
/// with absences at its end or none, finds what it finds in time order when the log of
/// its first step is read behind the others. Every other form, one with `each` among
/// them, takes what is read after the event that opens its run, and no more.
#[test]
fn what_is_read_before_the_first_event_is_for_steps_of_one_event() {
    let of_two = |after: &str| {
        pattern("A as a -> B as b", "a: a.n, b: b.n").replace(" P\n", &format!(" P\n{after}"))
    };
    let then = |steps: &str| pattern(&format!("A as a -> {steps}"), "a: a.n");
    let of_two_found: Found = &["Out a=10 b=20 @20"];
    let rows: [(String, Read, Found, Found); 16] = [
        (
            of_two(""),
            &[("B", 20, 1), ("A", 10, 1)],
            of_two_found,
            of_two_found,
        ),
        (
            of_two("    .stnm()\n"),
            &[("B", 20, 1), ("A", 10, 1)],
            of_two_found,
            of_two_found,
        ),
        // Whether an `A` opens a run or moves one on is what was read before it.
        (
            then("B as b -> A as c").replace(" P\n", " P\n    .stnm()\n"),
            &[("B", 20, 1), ("A", 10, 1), ("A", 30, 1)],
            &[],
            &["Out a=10 @30"],
        ),
        (
            of_two("    .strict()\n"),
            &[("B", 20, 1), ("A", 10, 1)],
            &[],
            of_two_found,
        ),
        (
            of_two("    .not(C)\n"),
            &[("B", 20, 1), ("A", 10, 1)],
            &[],
            of_two_found,
        ),
        // The `C` cancels, whenever it is read.
        (
            of_two("    .not(C)\n"),
            &[("C", 15, 1), ("B", 20, 1), ("A", 10, 1)],
            &[],
            &[],
        ),
        (
            then("B as b -> NOT C"),
            &[("B", 20, 1), ("A", 10, 1), ("C", 90, 1)],
            &["Out a=10 @70"],
            &["Out a=10 @70"],
        ),
        (
            then("NOT B"),
            &[("B", 20, 1), ("A", 10, 1), ("B", 90, 1)],
            &[],
            &[],
        ),
        // Under `.strict()`, the first event read after the run's last ends it.
        (
            then("NOT B").replace(" P\n", " P\n    .strict()\n"),
            &[("B", 20, 1), ("A", 10, 1), ("B", 90, 1)],
            &["Out a=10 @70"],
            &[],
        ),
        (
            then("NOT C -> B as b"),
            &[("B", 20, 1), ("A", 10, 1)],
            &[],
            &["Out a=10 @20"],
        ),
        (
            then("(B as b and C as c)"),
            &[("B", 20, 1), ("C", 25, 1), ("A", 10, 1)],
            &["Out a=10 @25"],
            &["Out a=10 @25"],
        ),
        (
            then("(B as b or C as c)"),
            &[("B", 20, 1), ("A", 10, 1)],
            &[],
            &["Out a=10 @20"],
        ),
        (
            then("all B as b -> C as c"),
            &[("B", 20, 1), ("C", 25, 1), ("A", 10, 1)],
            &[],
            &["Out a=10 @25"],
        ),
        (
            pattern("A as a -> each B as b", "a: a.n, b: b.n"),
            &[("B", 20, 1), ("A", 10, 1), ("B", 30, 1)],
            &["Out a=10 b=30 @30"],
            &["Out a=10 b=20 @20", "Out a=10 b=30 @30"],
        ),
        // The late `B` opens no way to the `C` read before it.
        (
            pattern("A as a -> each B as b -> C as c", "b: b.n, c: c.n"),
            &[
                ("A", 10, 1),
                ("B", 15, 1),
                ("C", 25, 1),
                ("B", 20, 1),
                ("C", 30, 1),
            ],
            &["Out b=15 c=25 @25", "Out b=20 c=30 @30"],
            &["Out b=15 c=25 @25", "Out b=20 c=25 @25"],
        ),
        (
            pattern("all A as a -> B as b", "a: count(a)"),
            &[("B", 20, 1), ("A", 10, 1)],
            &[],
            &["Out a=1 @20"],
        ),
    ];
    give(rows);
}

/// What the condition of a step reads of an event alone is asked once the answer
/// is needed: when many events wait for it, when a run reads on, or for a
/// snapshot. It says then what it says to a stream that reads it at each event,
/// of a declared field, a constant or a function as well.
#[test]
fn a_condition_asked_later_says_what_it_says_at_each_event() {
    const DECLARED: &str = "
const LIMIT = 3
const TOWNS = ['Paris', 'Lyon']

event A:
    k: int
    n: int

event B:
    k: int
    n: int
    v: int
    load: float
    day: timestamp
    ring: duration
    city: str
    geo: {str: str}
    gone: int

fn heavy(v: int) -> bool:
    return v > LIMIT
";
    let b = |n: i64| {
        let i = n as usize;
        let city = ["Paris", "paris", "Lyon", "Rome"][i % 4];
        let ring = [json!(1500), json!("2500ms"), json!("3s")][i % 3].clone();
        let mut fields = json!({
            "k": 1, "n": n, "v": n % 7, "load": n % 5, "ring": ring, "city": city,
            "day": format!("2026-01-01T0{}:00:00+0{}:00", n % 6, n % 4),
            "geo": { "city": city },
        });
        if n % 4 == 1 {
            fields["gone"] = json!(n % 3);
        }
        fields
    };
    let event = |ty: &str, millis: i64, fields: serde_json::Value| {
        let mut line = json!({ "event_type": ty, "timestamp": millis });
        let fields = fields.as_object().unwrap().clone();
        line.as_object_mut().unwrap().extend(fields);
        events(&line.to_string()).remove(0)
    };
    // Past the number that makes a step ask, and few enough to restart after each.
    for many in [300, 8] {
        let later = (0..many).map(|n| event("B", 1_000 * n + 1_000, b(n)));
        let late = (0..many).step_by(3);
        let late = late.map(|n| event("A", 1_000 * n + 500, json!({ "k": 1, "n": n })));
        let input: Vec<Event> = later.chain(late).collect();
        for condition in [
            "v > 2",
            "v * 2 + 1 == 7",
            "not (v > 2)",
            "v > 5 or city == 'Lyon'",
            "v in [1, 2, 5]",
            "v > LIMIT",
            "city in TOWNS",
            "load / 2 > 1",
            "city == 'Paris'",
            "lower(city) == 'paris'",
            "len(city) > 4",
            "regex_match(city, '(?i)^p.*s$')",
            "geo.city == 'Rome'",
            "ring > 2s",
            "day >= '2026-01-01T02:00:00Z'",
            "gone > 1",
            "gone is null",
            "coalesce(gone, 9) > 1",
            "heavy(v)",
        ] {
            let rule = format!(
                "{DECLARED}
stream Out = A as a -> B where {condition} and k == a.k as b
    .within(1h)
    .emit(a: a.n, b: b.n)
"
            );
            let at_each_event = format!(
                "{DECLARED}
stream Kept = B
    .where({condition})

stream Seen = Kept
    .emit(n: n)

stream Out = A as a -> Kept where k == a.k as b
    .within(1h)
    .emit(a: a.n, b: b.n)
"
            );
            let given = compile(&at_each_event).feed_batch(input.clone()).unwrap();
            let (expected, kept): (Vec<_>, Vec<_>) = shown(&given)
                .into_iter()
                .partition(|result| result.starts_with("Out "));
            assert!((1..many as usize).contains(&kept.len()), "{condition}");
            let given = if many < 10 {
                calls(&rule, &input).concat()
            } else {
                shown(&compile(&rule).feed_batch(input.clone()).unwrap())
            };
            assert_eq!(given, expected, "{condition}");
        }
    }
}

/// An event that a condition cannot judge counts where a run waits for it, and
/// nowhere else: not where the step is asked of it later, nor at a snapshot.
#[test]
fn an_event_judged_later_counts_nothing() {
    let vpl = "
stream Out = A as a -> B where gone > 1 and k == a.k as b
    .within(1h)
    .emit(a: a.n, b: b.n)
";
    let line = |ty: &str, at: i64| format!("@{at}s {ty} {{ k: 1, n: {at} }}\n");
    let without: Vec<String> = (10..310).map(|at| line("B", at)).collect();
    let without = without.concat();
    let (first, after) = (line("A", 1), line("B", 310));
    for (input, counted) in [
        (format!("{first}{without}"), 300),
        (without.clone(), 0),
        (format!("{without}{first}"), 0),
        (format!("{without}{first}{after}"), 1),
    ] {
        let mut alone = compile(vpl);
        let mut beside_snapshots = compile(vpl);
        for event in events(&input) {
            for program in [&mut alone, &mut beside_snapshots] {
                assert!(program.feed(event.clone()).unwrap().is_empty());
            }
            beside_snapshots.snapshot().unwrap();
            assert_eq!(alone.losses(), beside_snapshots.losses(), "{event:?}");
        }
        let mut expected = LossCounters::default();
        expected.filters_without_value = counted;
        assert_eq!(alone.losses(), expected);
    }
}

/// A sequence keeps 10,000 events for a step. A run that starts before the last
/// of those that left counts in `late_runs_cut`: it takes the first of the rest.
/// Once the source of the step before has come to that time, none does.
#[test]
fn a_run_further_behind_than_what_its_sequence_keeps_is_counted() {
    let vpl = format!(
        "{THREE_LOGS}\n{}",
        pattern("A as a -> B as b", "a: a.n, b: b.n").replace("60s", "1h")
    );
    let event = |ty: &str, n: i64| {
        let mut event = Event::new(ty).with_field("n", n);
        event.timestamp = DateTime::from_timestamp(n, 0).unwrap();
        event
    };
    let mut program = compile(&vpl);
    let read_ahead = (0..10_050).map(|n| event("B", n)).collect();
    assert!(program.feed_batch(read_ahead).unwrap().is_empty());
    assert_eq!(program.losses(), LossCounters::default());
    // The second of an `A`, that of the `B` it takes, and whether the run counts.
    for (a, b, counts) in [(20, 50, 1), (48, 50, 1), (49, 50, 0), (20, 50, 0)] {
        let mut restarted = compile(&vpl);
        restarted.restore(&program.snapshot().unwrap()).unwrap();
        let before = program.losses().late_runs_cut;
        for (program, before) in [(&mut program, before), (&mut restarted, 0)] {
            let given = shown(&program.feed(event("A", a)).unwrap());
            assert_eq!(given, [format!("Out a={a} b={b} @{b}")]);
            assert_eq!(program.losses().late_runs_cut - before, counts, "A @{a}");
        }
    }
}

/// The rules of a program make room for one another once they hold 100,000 events
/// between them, and not before. So one that holds as many as a step can finds what
/// it read first, beside ten that hold a few hundred each, restarted or not.
#[test]
fn what_other_rules_hold_takes_no_room_from_one_while_there_is_some() {
    let rule = |i: usize| {
        format!("stream S{i} = A{i} as a -> B{i} where k == a.k as b\n    .within(10h)\n    .emit(b: b.k)\n\n")
    };
    let vpl: String = (0..11).map(rule).collect();
    let event = |ty: &str, at: i64, k: i64| {
        let mut event = Event::new(ty).with_field("k", k);
        event.timestamp = DateTime::from_timestamp(at, 0).unwrap();
        event
    };
    // For the others, so many that they have asked what they are for, or have not.
    for of_the_others in [400, 100] {
        let mut program = compile(&vpl);
        let read_ahead = (0..10_240).map(|k| event("B0", k, k)).collect();
        assert!(program.feed_batch(read_ahead).unwrap().is_empty());
        for i in 1..11 {
            let others = (0..of_the_others).map(|k| event(&format!("B{i}"), 20_000 + k, k));
            assert!(program.feed_batch(others.collect()).unwrap().is_empty());
        }
        let mut restarted = compile(&vpl);
        restarted.restore(&program.snapshot().unwrap()).unwrap();
        for program in [&mut program, &mut restarted] {
            assert!(program.feed(event("B0", 30_000, -1)).unwrap().is_empty());
            for (k, found) in [(100, None), (300, Some(300)), (900, Some(900))] {
                let given = shown(&program.feed(event("A0", 0, k)).unwrap());
                let found = found.map(|k| format!("S0 b={k} @{k}"));
                assert_eq!(
                    given,
                    Vec::from_iter(found),
                    "{of_the_others} of the others"
                );
            }
            assert_eq!(program.losses().late_runs_cut, 3);
        }
    }
}

/// What one step of a pattern refuses, another of the same type can take: the
/// event is kept for that one.
#[test]
fn an_event_that_one_step_refuses_is_kept_for_another_of_its_type() {
    let vpl = "
stream Out = A as a -> B where v < 2 as b -> C as c -> B where v > 2 as d
    .within(10s)
    .emit(a: a.v, d: d.v)
";
    let lines = "
@1000 A { v: 1 }
@2000 B { v: 0 }
@3000 C { v: 0 }
@4000 B { v: 0 }
@20000 A { v: 2 }
@21000 B { v: 0 }
@22000 A { v: 3 }
@25000 B { v: 9 }
@23000 C { v: 0 }
";
    assert_eq!(found(vpl, &events(lines), "Out"), ["Out a=2 d=9 @25"]);
}

/// A run that compares a key reads first the earliest of the events held that
/// have it, before one with no such field.
#[test]
fn a_run_reads_the_earliest_of_the_events_of_its_key() {
    let vpl = "
stream Out = A as a -> B where k == a.k as b
    .within(10m)
    .emit(a: a.v, b: b.v)
";
    let lines = "
@9000 B { k: 1, v: 1 }
@9500 B { v: 2 }
@9600 B { k: 2, v: 0 }
@1000 A { k: 1, v: 3 }
";
    assert_eq!(found(vpl, &events(lines), "Out"), ["Out a=3 b=1 @9"]);
}

/// Under `partition_by`, a run whose key is null takes no event of another key.
#[test]
fn a_run_reads_the_events_of_its_partition_alone() {
    let vpl = "
stream Out = A as a -> B as b
    .within(10m)
    .partition_by(k)
    .emit(a: a.v, b: b.v)
";
    let lines = "
@9000 B { k: 0, v: 1 }
@9500 B { k: null, v: 2 }
@1000 A { k: null, v: 3 }
";
    assert_eq!(found(vpl, &events(lines), "Out"), ["Out a=3 b=2 @9.5"]);
}

/// An event stamped at the time of one that a run takes, and read before it,
/// is not after it: the run takes the next.
#[test]
fn a_run_takes_nothing_that_was_read_before_at_the_time_of_the_event_it_took() {
    let vpl = "
stream Out = A as a -> B where k == a.k as b -> C as c
    .within(10m)
    .emit(a: a.v, c: c.v)
";
    let lines = "
@5000 A { k: 1, v: 1 }
@5001 A { k: 2, v: 2 }
@10000 C { k: 1, v: 1 }
@12000 C { k: 1, v: 3 }
@9000 B { k: 1, v: 0 }
@10000 B { k: 2, v: 0 }
";
    assert_eq!(
        found(vpl, &events(lines), "Out"),
        ["Out a=1 c=1 @10", "Out a=2 c=3 @12"]
    );
}

/// An event whose time could not be read is kept for no later step: what comes
/// before it is not known.
#[test]
fn an_event_with_no_usable_time_is_kept_for_no_step() {
    let vpl = "
stream Out = A as a -> B where v > 5 as b
    .within(10m)
    .emit(a: a.v, b: b.v)
";
    let lines = r#"
@4000 B { v: 1 }
{"event_type": "B", "timestamp": "not a time", "v": 7}
@3000 A { v: 2 }
@20000 B { v: 9 }
"#;
    assert_eq!(found(vpl, &events(lines), "Out"), ["Out a=2 b=9 @20"]);
}

/// `count` events of type `ty`, a millisecond apart from `from`, numbered from 0.
fn numbered(ty: &str, from: i64, count: i64) -> Vec<Event> {
    let event = |n: i64| {
        let mut event = Event::new(ty).with_field("v", n);
        event.timestamp = DateTime::from_timestamp_millis(from + n).unwrap();
        event
    };
    (0..count).map(event).collect()
}

/// An event of type `ty` at `millis`, with `v` of -1.
fn below_each(ty: &str, millis: i64) -> Event {
    let mut event = numbered(ty, millis, 1).remove(0);
    event.data.insert("v".into(), (-1).into());
    event
}

/// A run that reads on from before what two steps have let go of counts once.
#[test]
fn a_run_behind_what_two_steps_let_go_of_counts_once() {
    let vpl = "
stream Out = A as a -> B as b -> C where v < b.v as c
    .within(10h)
    .emit(a: a.v, b: b.v, c: c.v)
";
    let mut program = compile(vpl);
    for read_ahead in [numbered("B", 1_000, 15_000), numbered("C", 51_000, 15_000)] {
        assert!(program.feed_batch(read_ahead).unwrap().is_empty());
    }
    assert_eq!(program.losses(), LossCounters::default());
    assert!(program.feed(below_each("A", 0)).unwrap().is_empty());
    assert_eq!(program.losses().late_runs_cut, 1);
}

/// A run that moves on at the time of the last event that a step let go of has
/// lost none: the step takes what is after it.
#[test]
fn a_run_at_the_time_of_the_last_that_went_is_not_counted() {
    let vpl = "
stream Out = A as a -> B as b -> C where v < b.v as c
    .within(10m)
    .emit(a: a.v, b: b.v, c: c.v)
";
    let mut program = compile(vpl);
    let read_ahead = numbered("C", 1_000, 15_000);
    assert!(program.feed_batch(read_ahead).unwrap().is_empty());
    // The `C`s of the first 5 s have gone, the last of them at 5999.
    for event in [below_each("A", 500), below_each("B", 5_999)] {
        assert!(program.feed(event).unwrap().is_empty());
    }
    assert_eq!(program.losses(), LossCounters::default());
}

/// Once a source has been silent for the idle grace, an event of its own can
/// come before none of what was read since: what a sequence held for it goes.
/// The source then starts behind, and finds what was read after that alone,
/// restarted or not. So does an absence, reported where what it forbids has gone.
#[test]
fn a_silence_past_the_idle_grace_lets_go_of_what_waits_for_its_source() {
    let sequence = pattern("A as a -> B as b", "a: a.n, b: b.n");
    let absence = pattern("A as a -> NOT B where n == a.n + 5", "a: a.n");
    let found: [&[_]; 2] = [&["Out a=5 b=22 @22", "Out a=22 b=23 @23"], &["Out a=5 @65"]];
    for (steps, found) in [sequence, absence].iter().zip(found) {
        a_silence_gives(&format!("{THREE_LOGS}\n{steps}"), found);
    }
}

fn a_silence_gives(vpl: &str, found: &[&str]) {
    let load = || {
        let mut program = compile(vpl);
        program.set_idle_grace(Some(Duration::from_secs(10)));
        program
    };
    let at = |secs: i64| DateTime::from_timestamp(secs, 0).unwrap();
    let event = |ty: &str, n: i64| {
        let mut event = Event::new(ty).with_field("n", n);
        event.timestamp = at(n);
        event
    };
    let mut program = load();
    let mut restarted = load();
    let mut given = Vec::new();
    // What comes, by its time and that of its arrival. The last `B` that the
    // silence of the `A`s has passed is that of 21 s.
    let seconds = (0..=30).map(|n| ("B", n, n));
    let late = [("A", 5, 31), ("A", 22, 31), ("B", 90, 90)];
    for (ty, n, arrival) in seconds.chain(late) {
        let results = shown(&program.feed_at(event(ty, n), at(arrival)).unwrap());
        let snapshot = restarted.snapshot().unwrap();
        restarted = load();
        restarted.restore(&snapshot).unwrap();
        let after_a_restore = restarted.feed_at(event(ty, n), at(arrival)).unwrap();
        assert_eq!(shown(&after_a_restore), results, "{ty} @{n}");
        given.extend(results);
    }
    assert_eq!(given, found, "{vpl}");
    assert_eq!(program.losses(), LossCounters::default());
}

/// The first field of each result, sorted.
fn of_each(found: &[String]) -> Vec<&str> {
    let mut of_each: Vec<_> = found.iter().filter_map(|r| r.split(' ').nth(1)).collect();
    of_each.sort_unstable();
    of_each
}

/// An absence at the end of a sequence is reported for each run that a step with the
/// same condition would find no event for, and for no other, however far behind one
/// another the logs are read: what it forbids counts by its time, read before what
/// it follows or after.
#[test]
fn an_absence_at_the_end_is_reported_where_a_step_would_find_nothing() {
    let mut input = three_logs(0xAB5E, 60);
    let firsts = input.iter().filter(|event| *event.event_type == *"A");
    let firsts: Vec<_> = firsts
        .map(|a| format!("Out a={}", a.get("n").unwrap()))
        .collect();
    // The last deadline passes before its end.
    let end = ["B", "C", "A"].map(|ty| format!("@9000s {ty} {{ k: 0, n: 0, ok: true }}\n"));
    input.extend(events(&end.concat()));
    let rows: [(&str, &[&str]); 7] = [
        ("A as a", &["B"]),
        ("A as a", &["B where k == a.k"]),
        ("A as a", &["C where ok == true and n > a.n + 1"]),
        (
            "A as a",
            &["B where k == a.k", "C where k != a.k and ok == a.ok"],
        ),
        ("A as a -> B as b", &["C where k == a.k"]),
        (
            "A as a -> B where k == a.k as b",
            &["C where n > b.n + 1", "A where k == b.k"],
        ),
        ("A as a -> B as b -> A as c", &["A where ok == b.ok"]),
    ];
    for (steps, forbidden) in rows {
        let program = |steps: &str| format!("{THREE_LOGS}\n{}", pattern(steps, "a: a.n"));
        let found_by = |steps: &str| {
            let mut sequence = compile(&program(steps));
            shown(&sequence.feed_batch(input.clone()).unwrap())
        };
        let absences = forbidden.iter().map(|of| format!(" -> NOT {of}"));
        let alert = program(&format!("{steps}{}", absences.collect::<String>()));
        let in_step = found(&alert, &input, "Out");

        // Of the runs that come to the absences, those that no such step takes on.
        let begun = match steps {
            "A as a" => firsts.clone(),
            _ => found_by(steps),
        };
        let next = |step: &&str| found_by(&format!("{steps} -> {step} as z"));
        let with_a_step: Vec<_> = forbidden.iter().flat_map(next).collect();
        let mut without = of_each(&begun);
        without.retain(|run| !of_each(&with_a_step).contains(run));
        assert_eq!(of_each(&in_step), without, "{alert}");
        assert!(in_step.len() > 1 && !with_a_step.is_empty(), "{alert}");

        for [a, b, c] in [
            [60, 0, 0],
            [400, 30, 0],
            [30, 400, 90_000],
            [90_000, 0, 400],
        ] {
            let input = lagging(&input, &[("A", a), ("B", b), ("C", c)]);
            let found = found(&alert, &input, "Out");
            assert_eq!(found, in_step, "{a} {b} {c}\n{alert}");
        }
    }
}

/// What an absence at the end forbids, read before what it follows, by hand: each
/// result with the second of the event whose call gives it.
#[test]
fn what_an_absence_forbids_is_found_though_it_was_read_first() {
    let of_its_key = "A as a -> NOT B where k == a.k";
    let by_key =
        |steps: &str| pattern(steps, "a: a.n").replace(" P\n", " P\n    .partition_by(k)\n");
    let rows: [(String, Read, Found); 11] = [
        // A condition on the event of the run.
        (
            pattern(of_its_key, "a: a.n"),
            &[
                ("B", 20, 1),
                ("B", 25, 2),
                ("A", 10, 1),
                ("A", 12, 3),
                ("B", 90, 9),
            ],
            &["90: Out a=12 @72"],
        ),
        // And one on the event it forbids alone.
        (
            pattern(&format!("{of_its_key} and n > 15"), "a: a.n"),
            &[
                ("B", 12, 1),
                ("B", 20, 2),
                ("A", 10, 1),
                ("A", 11, 2),
                ("B", 90, 9),
            ],
            &["90: Out a=10 @70"],
        ),
        // The deadline has passed as the run opens: the alert comes at that call.
        (
            pattern(of_its_key, "a: a.n"),
            &[("B", 20, 1), ("B", 100, 9), ("A", 10, 1), ("A", 12, 3)],
            &["12: Out a=12 @72"],
        ),
        // At the time of what it follows, what was read before that is before it.
        (
            pattern(of_its_key, "a: a.n"),
            &[
                ("B", 10, 1),
                ("A", 10, 1),
                ("A", 30, 2),
                ("B", 30, 2),
                ("B", 100, 9),
            ],
            &["100: Out a=10 @70"],
        ),
        // At the deadline, it is inside.
        (
            pattern(of_its_key, "a: a.n"),
            &[
                ("B", 70, 1),
                ("B", 72, 2),
                ("A", 10, 1),
                ("A", 11, 2),
                ("B", 100, 9),
            ],
            &["11: Out a=11 @71"],
        ),
        // A key.
        (
            by_key("A as a -> NOT B"),
            &[("B", 20, 1), ("A", 10, 1), ("A", 12, 3), ("B", 90, 3)],
            &["90: Out a=12 @72"],
        ),
        // Two absences: either one, and the clocks of both. The `B` of 25 s, which is
        // let pass, comes after the `C` that breaks the second.
        (
            pattern(
                &format!("{of_its_key} and n < a.n + 10 -> NOT C where k == a.k"),
                "a: a.n",
            ),
            &[
                ("B", 15, 2),
                ("C", 20, 1),
                ("B", 25, 1),
                ("A", 10, 1),
                ("A", 11, 2),
                ("A", 12, 3),
                ("B", 90, 9),
                ("C", 90, 9),
            ],
            &["90: Out a=12 @72"],
        ),
        // After two steps, from the event of the second: a `C` before it breaks
        // nothing.
        (
            pattern(
                "A as a -> B where k == a.k as b -> NOT C where k == b.k",
                "a: a.n",
            ),
            &[
                ("C", 22, 2),
                ("C", 30, 1),
                ("C", 100, 9),
                ("B", 20, 1),
                ("B", 25, 2),
                ("A", 10, 1),
                ("A", 11, 2),
            ],
            &["11: Out a=11 @71"],
        ),
        // What it forbids is of the type of the first step.
        (
            pattern("A as a -> B as b -> NOT A where k == a.k", "a: a.n"),
            &[
                ("A", 10, 1),
                ("A", 12, 2),
                ("A", 30, 1),
                ("B", 20, 1),
                ("A", 100, 9),
            ],
            &["100: Out a=12 @72"],
        ),
        // The same where an event opens a run only if none takes it.
        (
            pattern("A as a -> B as b -> NOT A where k == a.k", "a: a.n")
                .replace(" P\n", " P\n    .stnm()\n"),
            &[
                ("A", 10, 1),
                ("A", 12, 2),
                ("A", 30, 1),
                ("B", 20, 1),
                ("A", 100, 9),
            ],
            &["100: Out a=12 @72"],
        ),
        // Two runs that the events held do not break, in the order of their deadlines.
        (
            pattern(of_its_key, "a: a.n"),
            &[("B", 20, 1), ("A", 10, 2), ("A", 12, 3), ("B", 90, 9)],
            &["90: Out a=10 @70", "90: Out a=12 @72"],
        ),
    ];
    for (program, read, expected) in rows {
        let vpl = format!("{THREE_LOGS}\n{program}");
        let line = |(ty, at, k): &(&str, i64, i64)| format!("@{at}s {ty} {{ k: {k}, n: {at} }}\n");
        let lines = |read: &[_]| read.iter().map(line).collect::<String>();
        assert_eq!(given(&vpl, &lines(read), "Out"), expected, "{vpl}");
        let mut in_time_order = read.to_vec();
        in_time_order.sort_by_key(|(_, at, _)| *at);
        let results = |given: &[String]| -> Vec<String> {
            let result = |given: &String| given.split_once(' ').unwrap().1.to_string();
            given.iter().map(result).collect()
        };
        let in_order = given(&vpl, &lines(&in_time_order), "Out");
        let as_read: Vec<String> = expected.iter().map(ToString::to_string).collect();
        assert_eq!(results(&in_order), results(&as_read), "in order\n{vpl}");
    }
}

/// Where an absence has let events go for want of room, a run from before them is
/// reported, if none of the rest breaks it, though one of those could have: it
/// counts in `late_runs_cut`.
#[test]
fn an_absence_from_before_what_had_to_go_is_counted() {
    let absence = pattern("A as a -> NOT B where k == a.k", "a: a.n");
    let vpl = format!("{THREE_LOGS}\n{absence}");
    let event = |ty: &str, at: i64, k: i64| {
        let mut event = Event::new(ty).with_field("k", k).with_field("n", at);
        event.timestamp = DateTime::from_timestamp(at, 0).unwrap();
        event
    };
    let mut program = compile(&vpl);
    // The first fifty go.
    let read_ahead = (0..10_050).map(|n| event("B", n, n)).collect();
    assert!(program.feed_batch(read_ahead).unwrap().is_empty());
    assert_eq!(program.losses(), LossCounters::default());
    // The second of an `A`, its key, that of the `B` which would break it, whether
    // it is reported, and whether the run counts.
    for (a, k, reported, counts) in [
        (20, 45, true, 1),
        (20, 50, false, 1),
        (20, 90, true, 1),
        (49, 60, false, 0),
        (20, 45, true, 0),
    ] {
        let mut restarted = compile(&vpl);
        restarted.restore(&program.snapshot().unwrap()).unwrap();
        let before = program.losses().late_runs_cut;
        for (program, before) in [(&mut program, before), (&mut restarted, 0)] {
            let given = shown(&program.feed(event("A", a, k)).unwrap());
            let alert = reported.then(|| format!("Out a={a} @{}", a + 60));
            assert_eq!(given, Vec::from_iter(alert), "A @{a}, key {k}");
            assert_eq!(program.losses().late_runs_cut - before, counts, "A @{a}");
        }
    }
}

/// A machine seen by either of two probes: what `merge()` gives comes behind its
/// own clock, which is that of the slower probe.
const PROBES: &str = "stream Seen = merge(ProbeA, ProbeB)\n\n";

/// Each event as `(type, second, host)`, numbered by its second unless `n` says.
fn seen(read: &[(&str, i64, &str)]) -> String {
    let line = |(ty, at, host): &(&str, i64, &str)| {
        format!("@{at}s {ty} {{ host: \"{host}\", n: {at} }}\n")
    };
    read.iter().map(line).collect()
}

/// What `vpl` alerts on, without the call that gives each, in no particular
/// order: the same as its events are read and in time order.
fn alerts_in_either_order(vpl: &str, read: &[(&str, i64, &str)]) -> Vec<String> {
    let alerts = |read: &[(&str, i64, &str)]| {
        let mut alerts: Vec<String> = given(vpl, &seen(read), "Alerts")
            .iter()
            .map(|alert| alert.split_once(": Alerts ").unwrap().1.to_string())
            .collect();
        alerts.sort();
        alerts
    };
    let mut in_time_order = read.to_vec();
    in_time_order.sort_by_key(|(_, at, _)| *at);
    let as_read = alerts(read);
    assert_eq!(alerts(&in_time_order), as_read, "in order\n{vpl}");
    as_read
}

/// An absence that forbids what a `merge()` gives finds it, whichever source it
/// came from and however far behind the other is read: after a step of another
/// type, and after one of its own.
#[test]
fn an_absence_of_what_a_merge_gives_is_found_though_it_was_read_first() {
    let never_back = |mode: &str| {
        format!(
            "{PROBES}pattern NeverBack = Seen as s\n    -> Restart where host == s.host as r\n    \
             -> NOT Seen where host == s.host\n    within 60s\n\n\
             stream Alerts = NeverBack{mode}\n    .emit(host: s.host, seen: s.n, restart: r.n)\n"
        )
    };
    // The second probe is read behind. `h1` is seen again after its restart, `h2`
    // is restarted before it is seen, `h3` is not seen again.
    let restarts = [
        ("Restart", 10, "h1"),
        ("ProbeA", 20, "h1"),
        ("Restart", 25, "h2"),
        ("ProbeB", 0, "h1"),
        ("ProbeB", 30, "h2"),
        ("ProbeA", 35, "h3"),
        ("Restart", 36, "h3"),
        ("ProbeA", 200, "h9"),
        ("ProbeB", 200, "h9"),
        ("Restart", 200, "h9"),
    ];
    for mode in ["", "\n    .stnm()"] {
        assert_eq!(
            alerts_in_either_order(&never_back(mode), &restarts),
            ["host=\"h3\" restart=36 seen=35 @95"],
            "{mode}"
        );
    }
    let silent = |mode: &str| {
        format!(
            "{PROBES}pattern Silent = Seen as s\n    -> NOT Seen where host == s.host\n    \
             within 60s\n\nstream Alerts = Silent{mode}\n    .emit(host: s.host, seen: s.n)\n"
        )
    };
    // Both probes see `h1`, until 80 s. `h2` is seen once.
    let beats = [
        ("ProbeA", 30, "h1"),
        ("ProbeA", 31, "h2"),
        ("ProbeB", 0, "h1"),
        ("ProbeA", 80, "h1"),
        ("ProbeB", 50, "h1"),
        ("ProbeA", 200, "h9"),
        ("ProbeB", 200, "h8"),
    ];
    for mode in ["", "\n    .stnm()"] {
        assert_eq!(
            alerts_in_either_order(&silent(mode), &beats),
            ["host=\"h1\" seen=80 @140", "host=\"h2\" seen=31 @91"],
            "{mode}"
        );
    }
    // Two sightings of one instant: the one read first is answered by the other.
    for (first, second) in [("ProbeA", "ProbeB"), ("ProbeB", "ProbeA")] {
        let lines = format!(
            "@10s {first} {{ host: \"h1\", n: 1 }}\n@10s {second} {{ host: \"h1\", n: 2 }}\n\
             @200s {first} {{ host: \"h9\", n: 9 }}\n@200s {second} {{ host: \"h8\", n: 8 }}\n"
        );
        assert_eq!(
            given(&silent(""), &lines, "Alerts"),
            ["200: Alerts host=\"h1\" seen=2 @70"],
            "{first} first"
        );
    }
}

/// Under `.latest()` an event gives one match: that of the run that began last, of
/// those that it completes as it comes, or the first that comes behind and goes on to
/// it. Each row is what is read, in that order, and what gives a match.
#[test]
fn an_event_gives_one_match_whatever_comes_behind_it() {
    let two = "stream Alerts = A as a\n    -> B where host == a.host as b\n    .within(60s)";
    let three = "stream Alerts = A as a\n    -> B where host == a.host as b\n    \
                 -> C where host == a.host as c\n    .within(60s)";
    let both = "pattern P = (A as a and B where host == a.host as b and C where host == a.host \
                as c)\n    within 60s KEY\n\nstream Alerts = P";
    type Row<'a> = (&'a str, &'a [(&'a str, i64, &'a str)], &'a [&'a str]);
    let rows: &[Row<'_>] = &[
        // Read in step.
        (
            two,
            &[("A", 1, "h"), ("A", 2, "h"), ("B", 3, "h"), ("B", 4, "h")],
            &["3: a=2 b=3"],
        ),
        // The later start comes behind, then the earlier one, then both.
        (
            two,
            &[("A", 1, "h"), ("B", 3, "h"), ("A", 2, "h")],
            &["3: a=1 b=3"],
        ),
        (
            two,
            &[("A", 2, "h"), ("B", 3, "h"), ("A", 1, "h")],
            &["3: a=2 b=3"],
        ),
        (
            two,
            &[("B", 3, "h"), ("A", 1, "h"), ("A", 2, "h")],
            &["1: a=1 b=3"],
        ),
        // Each of two ends has a match of its own, and each host.
        (
            two,
            &[
                ("B", 3, "h"),
                ("B", 5, "h"),
                ("B", 6, "i"),
                ("A", 1, "h"),
                ("A", 4, "h"),
                ("A", 2, "h"),
                ("A", 0, "i"),
            ],
            &["1: a=1 b=3", "4: a=4 b=5", "0: a=0 b=6"],
        ),
        // One event moves both runs on, and both read on to the `C` read before it.
        (
            three,
            &[
                ("C", 6, "h"),
                ("A", 1, "h"),
                ("A", 2, "h"),
                ("B", 4, "h"),
                ("B", 5, "h"),
                ("A", 3, "h"),
            ],
            &["4: a=2 b=4 c=6"],
        ),
        (
            three,
            &[
                ("C", 6, "h"),
                ("B", 4, "h"),
                ("C", 9, "h"),
                ("A", 1, "h"),
                ("B", 8, "h"),
                ("A", 7, "h"),
                ("A", 2, "h"),
            ],
            &["1: a=1 b=4 c=6", "7: a=7 b=8 c=9"],
        ),
        // The `C` that a run holds in its `and` ends the match of the `B` that comes
        // behind it, then that of a later start, which gives none.
        (
            both,
            &[
                ("A", 0, "h"),
                ("A", 3, "h"),
                ("C", 5, "h"),
                ("B", 2, "h"),
                ("B", 4, "h"),
            ],
            &["2: a=3 b=2 c=5"],
        ),
        // Once each type has come to its time, no run comes behind it.
        (
            both,
            &[
                ("A", 0, "h"),
                ("C", 5, "h"),
                ("B", 2, "h"),
                ("B", 6, "h"),
                ("A", 7, "h"),
                ("C", 8, "h"),
            ],
            &["2: a=0 b=2 c=5", "7: a=7 b=6 c=5", "8: a=7 b=6 c=8"],
        ),
    ];
    for (pattern, read, matches) in rows {
        let last = if pattern.contains("C where") {
            ", c: c.n"
        } else {
            ""
        };
        let found = |by_key: bool, mode: &str| {
            let (in_pattern, in_stream) = match by_key {
                true if pattern.contains("KEY") => (" partition by host", ""),
                true => ("", "\n    .partition_by(host)"),
                false => ("", ""),
            };
            let pattern = pattern.replace(" KEY", in_pattern);
            let emit = format!(".emit(a: a.n, b: b.n{last})");
            let vpl = format!("{pattern}{in_stream}{mode}\n    {emit}\n");
            let found = given(&vpl, &seen(read), "Alerts");
            let without = |found: String| {
                let (told, _) = found.rsplit_once(" @").unwrap();
                told.replace("Alerts ", "")
            };
            found.into_iter().map(without).collect::<Vec<_>>()
        };
        for by_key in [false, true] {
            let given = found(by_key, "\n    .latest()");
            assert_eq!(given, *matches, "{pattern}\n{read:?}");
        }
        // Without it, the match of each run is there too.
        let all = found(false, "");
        assert!(all.len() > matches.len(), "{read:?}: {all:?}");
        assert!(matches.iter().all(|one| all.contains(&one.to_string())));
    }
}

/// So it does once the clock of the source before it has gone back: a stream that makes
/// its events too, or the host's own clock, had moved it on.
#[test]
fn an_event_gives_one_match_once_a_clock_has_gone_back() {
    let alerts = "stream Alerts = A as a\n    -> B as b\n    .within(200s)\n    .latest()\n    \
                  .emit(a: a.n, b: b.n)\n";
    let made = format!("stream A = X\n    .emit(n: n)\n\n{alerts}");
    let read = [("B", 50), ("X", 100), ("A", 60), ("B", 70), ("A", 65)];
    let lines = read.map(|(ty, at)| format!("@{at}s {ty} {{ n: {at} }}\n"));
    assert_eq!(
        given(&made, &lines.concat(), "Alerts"),
        ["70: Alerts a=60 b=70 @70"]
    );

    // The clock that silence gives, whether or not the host still counts it.
    for counted in [true, false] {
        let mut program = compile(alerts);
        program.set_idle_grace(Some(Duration::from_secs(10)));
        let at = |secs: i64| DateTime::from_timestamp(secs, 0).unwrap();
        let event = |ty: &str, n: i64| {
            let mut event = Event::new(ty).with_field("n", n);
            event.timestamp = at(n);
            event
        };
        let mut given = shown(&program.feed_at(event("B", 50), at(50)).unwrap());
        given.extend(shown(&program.tick_at(at(110)).unwrap()));
        if !counted {
            program.set_idle_grace(None);
        }
        for (ty, n, arrival) in [("A", 60, 111), ("B", 70, 112), ("A", 65, 113)] {
            given.extend(shown(&program.feed_at(event(ty, n), at(arrival)).unwrap()));
        }
        assert_eq!(given, ["Alerts a=60 b=70 @70"], "counted: {counted}");
    }
}

/// Under `.latest()`, a start with no usable time gives way to the others, and ends no
/// match: the event that completes several gives one, whatever time stands on a start.
#[test]
fn a_start_with_no_usable_time_gives_way_to_the_others() {
    let vpl = "stream Alerts = A as a\n    -> B as b\n    .within(60s)\n    .latest()\n    \
               .emit(a: a.n, b: b.n)\n\nstream Other = C\n    .emit(n: n)\n";
    type Row<'a> = (&'a [(&'a str, Option<i64>)], &'a str);
    // The `n` of an event is its place in the row.
    let rows: &[Row<'_>] = &[
        (
            &[("A", Some(1)), ("A", None), ("A", Some(2)), ("B", Some(6))],
            "a=2 b=3",
        ),
        (
            &[("A", Some(1)), ("A", Some(2)), ("A", None), ("B", Some(6))],
            "a=1 b=3",
        ),
        // Alone, it gives the match, and what comes behind none.
        (
            &[("C", Some(9)), ("A", None), ("B", Some(6)), ("A", Some(3))],
            "a=1 b=2",
        ),
        (&[("A", None), ("A", None), ("B", Some(6))], "a=1 b=2"),
        // What completes a match ends it, whatever its time.
        (&[("A", Some(1)), ("A", Some(2)), ("B", None)], "a=1 b=2"),
    ];
    for (read, found) in rows {
        let mut program = compile(vpl);
        let mut given = Vec::new();
        for (n, (ty, at)) in read.iter().enumerate() {
            let at = at.map_or("\"not a time\"".to_string(), |at| (at * 1000).to_string());
            let payload = format!("{{\"timestamp\": {at}, \"n\": {n}}}");
            given.extend(shown(&program.feed_json(ty, payload.as_bytes()).unwrap()));
        }
        given.retain(|one| one.starts_with("Alerts"));
        assert_eq!(given.len(), 1, "{read:?}: {given:?}");
        assert!(given[0].contains(&format!(" {found} @")), "{given:?}");
    }
}

/// Of the events of one time, the one at hand ends the match, and not one that waited
/// for it in an `and`: two that did give one match with it.
#[test]
fn the_event_at_hand_ends_the_matches_of_its_time() {
    let vpl = "pattern Both = A where host == b.host as a and B as b within 60s\n\
               stream Alerts = Both\n    .latest()\n    .emit(a: a.n, b: b.n)\n";
    let read = "@5s A { host: 1, n: 1 }\n@5s A { host: 1, n: 2 }\n@5s B { host: 1, n: 3 }\n";
    assert_eq!(given(vpl, read, "Alerts"), ["5: Alerts a=2 b=3 @5"]);
}

/// Whatever each log lags, the events that end a match under `.latest()` are those of
/// time order, each once, and with a match that the rule gives without it.
#[test]
fn the_events_that_end_a_match_are_the_same_whatever_the_logs_lag() {
    let by_key = " partition by k";
    for (steps, key, seed) in [
        ("A as a -> B where k == a.k as z", "", 1),
        (
            "A as a -> B where n > a.n as b -> C where ok as z",
            by_key,
            2,
        ),
        (
            "A as a -> B where n > a.n + 3 as b -> A where k == b.k as z",
            "",
            3,
        ),
        (
            "A as a -> A where k == a.k as b -> C where k == a.k as z",
            by_key,
            4,
        ),
        ("(A as a and B as b)", by_key, 90_200),
        ("(A as a and B where k == a.k as b and C as c)", "", 90_201),
        (
            "(A as a and A where n > a.n + 2 as p and B where ok as b)",
            "",
            90_202,
        ),
        (
            "C as a -> (A as b and B where n > a.n + 3 as c)",
            "",
            90_203,
        ),
    ] {
        let vpl = |modes: &str| {
            format!(
                "{THREE_LOGS}\npattern P = {steps} within 5m{key}\n\nstream Out = P{modes}\n    \
                 .emit(from: a.n)\n"
            )
        };
        let latest = vpl("\n    .latest()");
        // Each match is at the time of the event that ends it.
        let ends = |found: &[String]| -> Vec<String> {
            let end = |one: &String| one.split_once('@').unwrap().1.to_string();
            let mut ends: Vec<String> = found.iter().map(end).collect();
            ends.sort();
            ends
        };
        let input = three_logs(seed, 100);
        let in_step = ends(&found(&latest, &input, "Out"));
        assert!(in_step.len() > 5, "{steps}: {in_step:?}");
        assert!(in_step.windows(2).all(|two| two[0] != two[1]), "{steps}");
        for (a, b, c) in [(0, 60, 0), (40, 0, 0), (300, 7, 90), (900, 400, 5000)] {
            let input = lagging(&input, &[("A", a), ("B", b), ("C", c)]);
            let told = format!("{steps}: {a}, {b}, {c} s behind");
            let given = found(&latest, &input, "Out");
            assert_eq!(ends(&given), in_step, "{told}");
            let mut each_run = compile(&vpl(""));
            let all: BTreeSet<String> = input
                .iter()
                .flat_map(|event| shown(&each_run.feed(event.clone()).unwrap()))
                .collect();
            assert!(given.iter().all(|one| all.contains(one)), "{told}");
            assert!(all.len() > given.len(), "{told}");
        }
    }
}

/// At the bound of open runs, those that `.latest()` lets go of are the first to have
/// begun of those that have come as far: one that began last, or that is alone in how
/// far it has come, is still there for the event that ends its match.
#[test]
fn at_the_bound_the_first_to_have_begun_make_room() {
    let read = |events: &[(&str, i64)]| -> Vec<Event> {
        let line = |(ty, at): &(&str, i64)| format!("@{at}s {ty} {{ k: 1, n: {at}, ok: true }}\n");
        self::events(&events.iter().map(line).collect::<String>())
    };
    let burst: Vec<(&str, i64)> = (3..=10).map(|at| ("A", at)).collect();
    let after = |first: &[(&'static str, i64)], end: i64| [first, &burst, &[("C", end)]].concat();
    let late = [10, 3, 4, 5, 6, 7].map(|at| ("A", at));
    // The steps, how many runs there is room for, the events, the match, how many runs
    // make room, and how many are not opened.
    for (steps, room, events, matches, lost) in [
        (
            "A as a -> C as z",
            4,
            after(&[], 11),
            "from=10 to=11 @11",
            (4, 0),
        ),
        // Over five minutes after all but the last two of the burst.
        (
            "A as a -> C as z",
            4,
            after(&[], 309),
            "from=10 to=309 @309",
            (4, 0),
        ),
        // The one that began last is not the last that was opened.
        (
            "A as a -> C as z",
            4,
            [&late[..], &[("C", 11)]].concat(),
            "from=10 to=11 @11",
            (2, 0),
        ),
        // One run waits for C, the others for B.
        (
            "A as a -> B as b -> C as z",
            4,
            after(&[("A", 1), ("B", 2)], 11),
            "from=1 to=11 @11",
            (5, 0),
        ),
        // Two do, and with room for two alone each is as far as no other.
        (
            "A as a -> B as b -> C as z",
            2,
            after(&[("A", 1), ("B", 2)], 11),
            "from=1 to=11 @11",
            (0, 7),
        ),
        // The run that B opens has the A after it, and waits for C alone.
        (
            "A as a and B as b and C as z",
            4,
            after(&[("A", 1), ("B", 2)], 11),
            "from=3 to=11 @11",
            (6, 0),
        ),
    ] {
        for key in ["", " partition by k"] {
            let vpl = format!(
                "{THREE_LOGS}\npattern P = {steps} within 5m{key}\n\nstream Out = P\n    \
                 .latest()\n    .watermark(out_of_order: 10s)\n    .emit(from: a.n, to: z.n)\n"
            );
            let (calls, losses) = calls_at_most(Some(room), &vpl, &read(&events));
            assert_eq!(calls.concat(), [format!("Out {matches}")], "{vpl}");
            assert_eq!((losses.runs_evicted, losses.runs_dropped), lost, "{vpl}");
        }
    }
}

/// Runs that an index finds by what their step compares are looked at as the others are:
/// a flood of 400 `A`s in as many seconds with room for 200, and a `C` that the last
/// fifty of them alone still wait for.
#[test]
fn at_the_bound_runs_that_an_index_holds_make_room() {
    let flood = (1..=400).map(|at| format!("@{at}s A {{ k: 1, n: {at}, ok: true }}\n"));
    let input = format!(
        "{}@650s C {{ k: 1, n: 650, ok: true }}\n",
        flood.collect::<String>()
    );
    for key in ["", "\n    .partition_by(k)"] {
        let vpl = format!(
            "{THREE_LOGS}\nstream Out = A as a -> C where k == a.k as z\n    .within(5m){key}\n    \
             .latest()\n    .emit(from: a.n, to: z.n)\n"
        );
        let mut program = compile(&vpl);
        program.set_max_runs(200);
        let given = program.feed_batch(events(&input)).unwrap();
        assert_eq!(shown(&given), ["Out from=400 to=650 @650"], "{vpl}");
        let lost = program.losses();
        // An eighth of them at a time.
        assert_eq!((lost.runs_evicted, lost.runs_dropped), (200, 0), "{vpl}");
    }
}

/// In time order, where a step asks no more of what its run has than its key, a rule
/// gives under `.latest()` the same with room for eight runs as with room for all.
#[test]
fn eight_runs_give_under_latest_what_all_of_them_give() {
    let one = "from: a.n, to: z.n";
    for (steps, emit) in [
        ("A as a -> C where RARE as z", one),
        (
            "A as a -> B as b -> C where RARE as z",
            "from: a.n, by: b.n, to: z.n",
        ),
        (
            "A as a -> all B as b -> C where RARE as z",
            "from: a.n, by: count(b), last: last(b).n, to: z.n",
        ),
        (
            "A as a -> NOT B where n % 40 == 2 -> C where RARE as z",
            one,
        ),
        (
            "(A as a and B as b) -> C where RARE as z",
            "from: a.n, by: b.n, to: z.n",
        ),
        (
            "A as a and B as b and C where RARE as z",
            "from: a.n, by: b.n, to: z.n",
        ),
        (
            "A as a -> (B where ok as b or C where ok as c) -> C where RARE as z",
            one,
        ),
        (
            "A as a -> all C where RARE as z",
            "from: a.n, to: z.n, on: count(z)",
        ),
    ] {
        for (key, seed) in [("", 5), (" partition by k", 6)] {
            // One event in ninety ends a match.
            let steps = steps.replace("RARE", "n % 30 == 1");
            let vpl = format!(
                "{THREE_LOGS}\npattern P = {steps} within 2h{key}\n\n\
                 stream Out = P\n    .latest()\n    .emit({emit})\n"
            );
            // Restarted from its snapshot now and then.
            let input = three_logs(seed, 900);
            let give = |room: usize| {
                let (mut given, mut lost, mut snapshot) = (Vec::new(), (0, 0), Vec::new());
                for part in input.chunks(70) {
                    let mut program = compile(&vpl);
                    program.set_max_runs(room);
                    if !snapshot.is_empty() {
                        program.restore(&snapshot).unwrap();
                    }
                    for event in part {
                        given.extend(shown(&program.feed(event.clone()).unwrap()));
                    }
                    let losses = program.losses();
                    lost = (lost.0 + losses.runs_evicted, lost.1 + losses.runs_dropped);
                    snapshot = program.snapshot().unwrap();
                }
                (given, lost)
            };
            let (all, free) = give(10_000);
            let (at_the_bound, lost) = give(8);
            assert_eq!(at_the_bound, all, "{vpl}");
            assert!(all.len() > 4 && free == (0, 0), "{vpl}{all:?} {free:?}");
            assert!(lost.0 > 0 && lost.1 == 0, "{vpl}{lost:?}");
        }
    }
}

/// Under the `.watermark()` of the rule's stream, a source comes out of its own
/// order: what an absence forbids can be read before what it follows.
#[test]
fn an_absence_finds_what_its_watermark_lets_come_out_of_order() {
    let silent = |of: &str| {
        format!(
            "{PROBES}pattern Silent = {of} as s\n    -> NOT {of} where host == s.host\n    \
             within 60s\n\nstream Alerts = Silent\n    .watermark(out_of_order: 30s)\n    \
             .emit(host: s.host, seen: s.n)\n"
        )
    };
    let beats = [
        ("ProbeA", 50, "h1"),
        ("ProbeA", 30, "h1"),
        ("ProbeA", 300, "h9"),
        ("ProbeB", 300, "h8"),
    ];
    for of in ["ProbeA", "Seen"] {
        assert_eq!(
            alerts_in_either_order(&silent(of), &beats),
            ["host=\"h1\" seen=50 @110"],
            "{of}"
        );
    }
}

/// A run takes its events in the order they are read. So a lag changes what
/// these forms find, as the guide to sequences lists them under "Timeout
/// Handling": the second log is read behind the first.
#[test]
fn the_forms_where_a_lag_changes_what_is_found() {
    let trend = pattern(
        "A as a -> all B.increasing(n) as b -> C as c",
        "a: a.n, b: count(b), c: c.n",
    );
    let rows: [(String, Read, Found, Found); 15] = [
        (
            pattern(
                "A as a -> NOT B where k == a.k -> C where k == a.k as c",
                "c: c.n",
            ),
            &[("A", 10, 1), ("B", 25, 1), ("C", 20, 1)],
            &[],
            &["Out c=20 @20"],
        ),
        // The step after a closure ends it at its own time: the `B` of 30 leaves.
        (
            pattern(
                "A as a -> all B where k == a.k as b -> C where k == a.k as c",
                "b: count(b), c: c.n",
            ),
            &[("A", 10, 1), ("B", 20, 1), ("B", 30, 1), ("C", 25, 1)],
            &["Out b=1 c=25 @25"],
            &["Out b=1 c=25 @25"],
        ),
        // It stays hidden where it is to take the next event, where the pattern reads the `B`s
        // again past it, and under `.stnm()` where the pattern begins with one.
        (
            pattern(
                "A as a -> all B as b -> strict C as c",
                "b: count(b), c: c.n",
            ),
            &[("A", 10, 1), ("B", 20, 1), ("B", 30, 1), ("C", 25, 1)],
            &[],
            &["Out b=1 c=25 @25"],
        ),
        (
            pattern(
                "A as a -> all B as b -> C as c -> B as d",
                "b: count(b), d: d.n",
            ),
            &[
                ("A", 10, 1),
                ("B", 20, 1),
                ("B", 30, 1),
                ("C", 25, 1),
                ("B", 40, 1),
            ],
            &[],
            &["Out b=1 d=30 @30"],
        ),
        (
            pattern("all B as b -> C as c", "b: count(b), c: c.n")
                .replace(" P\n", " P\n    .stnm()\n"),
            &[("B", 20, 1), ("B", 30, 1), ("C", 25, 1)],
            &[],
            &["Out b=1 c=25 @25"],
        ),
        // A `B` read after the `C` that it precedes is not taken, and an event read before the
        // `C` that it follows is passed over.
        (
            pattern("A as a -> all B as b -> C as c", "b: count(b), c: c.n"),
            &[("A", 10, 1), ("B", 20, 1), ("C", 25, 1), ("B", 22, 1)],
            &["Out b=1 c=25 @25"],
            &["Out b=1 c=25 @25", "Out b=2 c=25 @25"],
        ),
        (
            pattern(
                "A as a -> all B as b -> C as c -> A as d",
                "b: count(b), d: d.n",
            ),
            &[("A", 10, 1), ("B", 20, 1), ("A", 26, 1), ("C", 25, 1)],
            &[],
            &["Out b=1 d=26 @26"],
        ),
        // What leaves a closure for its `until`, read late, is not read again by a later step.
        (
            pattern(
                "A as a -> all B as b until C -> A as d -> B as e",
                "b: count(b), e: e.n",
            ),
            &[
                ("A", 10, 1),
                ("B", 20, 1),
                ("B", 30, 1),
                ("C", 25, 1),
                ("A", 26, 1),
                ("B", 40, 1),
            ],
            &["Out b=1 e=40 @40"],
            &["Out b=1 e=30 @30"],
        ),
        (
            trend.clone(),
            &[("A", 10, 1), ("B", 20, 1), ("B", 30, 1), ("C", 25, 1)],
            &[],
            &["Out a=10 b=1 c=25 @25"],
        ),
        (
            trend,
            &[
                ("A", 10, 1),
                ("A", 30, 1),
                ("B", 20, 1),
                ("B", 25, 1),
                ("B", 40, 1),
                ("C", 50, 1),
            ],
            &["Out a=30 b=1 c=50 @50"],
            &["Out a=10 b=3 c=50 @50"],
        ),
        // The first to come of the two types that an operand takes is not the first in time.
        (
            pattern(
                "A as a and (B where k == a.k as z or C where k == a.k as z)",
                "a: a.n, z: z.n",
            ),
            &[("A", 10, 1), ("C", 20, 1), ("B", 15, 1)],
            &["Out a=10 z=20 @20"],
            &["Out a=10 z=15 @15"],
        ),
        // `q` takes the `A` of 20 before `p` is judged, which waits for `b`.
        (
            pattern(
                "C as c and B as b and A where k == b.k as p and A as q",
                "b: b.n, p: p.n, q: q.n",
            ),
            &[
                ("C", 10, 1),
                ("A", 20, 1),
                ("A", 30, 1),
                ("B", 15, 1),
                ("A", 40, 1),
            ],
            &["Out b=15 p=30 q=20 @30"],
            &["Out b=15 p=20 q=30 @30"],
        ),
        // Whether an event opens a run is what was read before it.
        (
            pattern("A as a and B as b", "a: a.n, b: b.n").replace(" P\n", " P\n    .stnm()\n"),
            &[("A", 10, 1), ("B", 6, 1), ("B", 12, 1)],
            &["Out a=10 b=6 @10"],
            &["Out a=10 b=6 @10"],
        ),
        (
            pattern("A as a and B as b", "a: a.n, b: b.n").replace(" P\n", " P\n    .not(C)\n"),
            &[("A", 10, 1), ("B", 6, 1), ("B", 12, 1)],
            &["Out a=10 b=6 @10"],
            &["Out a=10 b=12 @12", "Out a=10 b=6 @10"],
        ),
        (
            "stream Out = all A as a -> C as c
    .within(10s)
    .partition_by(k)
    .stnm()
    .emit(a: count(a), c: c.n)
"
            .to_string(),
            &[
                ("A", 0, 1),
                ("C", 11, 2),
                ("A", 11, 2),
                ("A", 8, 1),
                ("A", 12, 1),
                ("C", 20, 1),
            ],
            &[],
            &["Out a=1 c=20 @20"],
        ),
    ];
    give(rows);
}

/// The clock of an absence does not end a run that still waits for the step
/// before it: a payment read after acks stamped past the deadline starts the
/// wait, which completes at once, wherever the filter of the acks is
/// written. In step, or read late, one alert; and none for an order whose ack was
/// read before its payment.
#[test]
fn a_run_before_an_absence_waits_for_its_step_wherever_the_filter_is() {
    let late = "\
@0s Order { id: 1 }
@5s Ack { id: 8, ok: true }
@70s Ack { id: 9, ok: false }
@10s Paid { id: 1 }
@80s Paid { id: 7 }
@100s Order { id: 2 }
@200s Ack { id: 9, ok: true }
@200s Paid { id: 7 }
";
    let in_step = "\
@0s Order { id: 1 }
@5s Ack { id: 8, ok: true }
@10s Paid { id: 1 }
@70s Ack { id: 9, ok: false }
@80s Paid { id: 7 }
@100s Order { id: 2 }
@200s Ack { id: 9, ok: true }
@200s Paid { id: 7 }
";
    let acks_first = "\
@0s Order { id: 1 }
@1s Order { id: 2 }
@40s Ack { id: 1, ok: true }
@45s Ack { id: 2, ok: false }
@70s Ack { id: 9, ok: true }
@10s Paid { id: 1 }
@11s Paid { id: 2 }
";
    for (good, forbidden) in [
        ("", "Ack where id == o.id and ok == true"),
        (
            "stream Good = Ack.where(ok == true)\n\n",
            "Good where id == o.id",
        ),
        (
            "stream Good = Ack.where(ok == true).emit(id: id)\n\n",
            "Good where id == o.id",
        ),
        (
            "stream Fine = Ack.where(ok == true)\n\nstream Good = merge(Fine)\n\n",
            "Good where id == o.id",
        ),
    ] {
        let vpl = format!(
            "{good}pattern Unacked = Order as o
    -> Paid where id == o.id as p
    -> NOT {forbidden}
    within 60s

stream Alert = Unacked
    .emit(id: o.id)
"
        );
        assert_eq!(given(&vpl, late, "Alert"), ["10: Alert id=1 @60"], "{vpl}");
        let of_acks_first = given(&vpl, acks_first, "Alert");
        assert_eq!(of_acks_first, ["11: Alert id=2 @61"], "{vpl}");
        assert_eq!(
            given(&vpl, in_step, "Alert"),
            ["70: Alert id=1 @60"],
            "{vpl}"
        );
    }
}

/// Which clock ends a run, by hand: at an operand of an `and` that two types
/// can take, the slower of the two; past a trend, that of the step that
/// follows it, though the group of the run goes on, with a tolerance too.
#[test]
fn a_run_waits_for_the_slower_of_the_types_that_can_take_its_step() {
    let trend = |tolerance: &str| {
        format!(
            "stream Out = A as a -> all A.increasing(v) as b -> C as c
    .within(10s)
    .partition_by(k){tolerance}
    .longest()
    .emit(a: a.v, n: count(b), c: c.v)
"
        )
    };
    let rows = [
        (
            "pattern P = A as a
    -> ((B where k == a.k as b or C where k == a.k as c) and D where k == a.k as d)
    within 10s

stream Out = P
    .emit(a: a.v, d: d.v)
"
            .to_string(),
            "\
@10s A { k: 1, v: 0 }
@5s D { k: 8, v: 1 }
@5s C { k: 8, v: 2 }
@110s B { k: 9, v: 3 }
@110s A { k: 9, v: 4 }
@15s C { k: 1, v: 5 }
@16s D { k: 1, v: 6 }
",
            "16: Out a=0 d=6 @16",
        ),
        (
            trend(""),
            "\
@10s C { k: 1, v: 0 }
@60s A { k: 1, v: 1 }
@61s A { k: 1, v: 2 }
@160s A { k: 1, v: 1 }
@161s A { k: 1, v: 5 }
@68s C { k: 1, v: 8 }
",
            "68: Out a=1 c=8 n=1 @68",
        ),
        // The later rise comes before the deadline and its tolerance.
        (
            trend("\n    .watermark(out_of_order: 30s)"),
            "\
@10s C { k: 1, v: 0 }
@60s A { k: 1, v: 1 }
@61s A { k: 1, v: 2 }
@75s A { k: 1, v: 1 }
@76s A { k: 1, v: 5 }
@68s C { k: 1, v: 8 }
",
            "68: Out a=1 c=8 n=1 @68",
        ),
    ];
    for (vpl, lines, expected) in rows {
        assert_eq!(given(&vpl, lines, "Out"), [expected], "{vpl}");
    }
}

/// A run stays until its pattern reads an event past its deadline: one that
/// is behind a later one of its own type finds it, where a stream on the way
/// kept that later one from the pattern.
#[test]
fn a_run_is_given_up_at_an_event_its_pattern_reads() {
    let vpl = "stream Big = C
    .where(v > 10)
    .select(v: v)

stream Pair = A as a -> Big as b
    .within(10s)
    .emit(a: a.v, b: b.v)
";
    let (first, last) = ("@0s A { v: 0 }\n@20s C { v: 1 }\n", "@5s C { v: 20 }\n");
    assert_eq!(
        given(vpl, &format!("{first}{last}"), "Pair"),
        ["5: Pair a=0 b=20 @5"]
    );
    let read = format!("{first}@30s A {{ v: 2 }}\n{last}");
    assert_eq!(given(vpl, &read, "Pair"), [""; 0]);
}

/// What a stream makes of the event that opens a run can be read by the run's
/// next step. Read an hour after its time, behind a later one of its type, it
/// moves the run on all the same, though the clocks have passed the deadline
/// of the run already. A stream that only filters makes nothing of it: the next
/// step waits for another event of the source.
#[test]
fn a_run_opened_late_takes_what_comes_with_its_first_event() {
    let activity = "stream Activity = merge(Login, Upload)\n\n";
    let known = "stream Known = Login\n    .where(user != \"root\")\n\n";
    let two = "stream Two = Login
    .partition_by(user)
    .window(2)
    .aggregate(user: last(user), n: count())
    .emit(user: user, n: n)

";
    // What the two logins give, each at its deadline: they come an hour late,
    // so their runs wait an hour longer, to the end of the input here.
    let both = ["end: Out user=\"ann\" @670", "end: Out user=\"ann\" @700"];
    // Either half of an `and` opens a run: the upload does, and the activity
    // that the first login makes, which the second one completes.
    let each_pair = [
        "end: Out user=\"ann\" @640",
        "end: Out user=\"ann\" @670",
        "end: Out user=\"ann\" @670",
        "end: Out user=\"ann\" @700",
    ];
    for (above, steps, tail, expected) in [
        (
            activity,
            "Login as l -> all Activity as a",
            "\n    .longest()",
            &both[..],
        ),
        (
            activity,
            "Login as l -> Activity as a -> NOT Logout",
            "",
            &both,
        ),
        (
            known,
            "Login as l -> Known as k -> NOT Logout",
            "",
            &both[..1],
        ),
        (two, "Login as l -> Two as t -> NOT Logout", "", &both),
        (
            activity,
            "(Login as l and Activity as a) -> NOT Logout",
            "",
            &each_pair,
        ),
        (
            activity,
            "Login as l -> (Activity as a or Upload as a) -> NOT Logout",
            "",
            &both,
        ),
    ] {
        let vpl = format!(
            "{above}pattern P = {steps}
    within 10m
    partition by user

stream Out = P{tail}
    .emit(user: l.user)
"
        );
        let input = "\
@3700s Logout { user: \"bob\" }
@3700s Upload { user: \"bob\" }
@3700s Login { user: \"bob\" }
@3730s Logout { user: \"bob\" }
@40s Upload { user: \"ann\" }
@70s Login { user: \"ann\" }
@100s Login { user: \"ann\" }
";
        assert_eq!(given(&vpl, input, "Out"), expected, "{vpl}");
    }
}

/// An event counts as out of order when a run that is open hides it. One
/// that is over hides none, whether it has left yet or not: a restart does
/// not change the count.
#[test]
fn a_run_that_is_over_hides_no_event() {
    let hidden =
        "@0s A { k: 1 }\n@0s D { k: 8 }\n@9s B { k: 1 }\n@100s A { k: 9 }\n@100s D { k: 8 }\n";
    for wait in ["", " -> NOT D where k == a.k"] {
        let vpl = format!(
            "pattern P = A as a -> B where k == a.k as b -> C where k == a.k as c{wait}
    within 10s

stream Out = P
    .emit(k: a.k)
"
        );
        for (between, count) in [("", 1), ("@50s C { k: 9 }\n", 0)] {
            let lines = format!("{hidden}{between}@5s C {{ k: 1 }}\n");
            let (given, losses) = given_at_most(None, &vpl, &lines, "Out");
            assert_eq!(given, [""; 0], "{vpl}");
            assert_eq!(
                losses.sequence_steps_out_of_order, count,
                "after {between:?}\n{vpl}"
            );
        }
    }
}

/// A step's condition counts an event it cannot judge when a run waits for
/// it. Past its end, a run does as long as an event finds it: one that is not
/// past that end too, and that has the values it waits for, or none to
/// compare.
#[test]
fn an_event_counts_for_the_runs_past_their_end_that_it_finds() {
    let vpl = |by_key: &str| {
        format!(
            "stream Out = A where open == 1 as a -> B where ok == 1 and k == a.k as b
    .within(10s){by_key}
    .emit(k: a.k)
"
        )
    };
    let a = |at: i64, k: i64, open: i64| format!("@{at}s A {{ k: {k}, open: {open} }}\n");
    for by_key in ["", "\n    .partition_by(k)"] {
        for others in [0, 20] {
            // Of the key 1 a run, and of as many keys more, end at 10 s.
            let opened: String = (1..=others + 1).map(|k| a(0, k, 1)).collect();
            for (b, count, pairs) in [
                ("@5s B { k: 1 }", 1, 0),
                ("@10s B { k: 1 }", 1, 0),
                ("@11s B { k: 1 }", 0, 0),
                ("@5s B { k: 99 }", 0, 0),
                ("@5s B { k: null }", 0, 0),
                ("@5s B { ok: 1 }", 1, 0),
                ("@5s B { k: 1, ok: 1 }", 0, 1),
            ] {
                // Read after an `A` stamped 12 s, which opens no run.
                let lines = format!("@0s B {{ k: 99, ok: 1 }}\n{opened}{}{b}\n", a(12, 1, 0));
                let (given, losses) = given_at_most(None, &vpl(by_key), &lines, "Out");
                assert_eq!(given.len(), pairs, "{b}, {others} others{by_key}");
                assert_eq!(
                    losses.filters_without_value, count,
                    "{b}, {others} others{by_key}"
                );
            }
        }
    }
}

/// What a pass closes finds the clocks no earlier than they stood before it:
/// a run they had passed takes nothing the pass gives, however many others
/// wait beside it. One that they have not passed, as late as what the pass
/// gives, takes it.
#[test]
fn a_pass_brings_no_run_back() {
    let below = "pattern Q = B as b -> NOT C where k == b.k
    within 3s

stream Quiet = Q
    .emit(k: b.k)

";
    for (key, by_key) in [(" where k == a.k", ""), ("", "\n    .partition_by(k)")] {
        let vpl = format!(
            "{below}stream Out = A as a -> Quiet{key} as q
    .within(10s){by_key}
    .emit(k: a.k)
"
        );
        for others in [0, 1, 20] {
            let others: Vec<String> = (0..others)
                .map(|n| format!("@{}s A {{ k: {} }}\n", 41 + n, 100 + n))
                .collect();
            // The `A` comes 3 s late, and its run is over past 22 s; the `B`
            // comes 14 s late, and what its wait gives comes at once.
            let lines = format!(
                "@12s A {{ k: 9 }}\n@9s A {{ k: 1 }}\n@24s B {{ k: 9 }}\n@40s C {{ k: 9 }}\n{}@10s B {{ k: 1 }}\n",
                others.concat()
            );
            assert_eq!(given(&vpl, &lines, "Out"), [""; 0], "{lines}{vpl}");
            assert_eq!(
                given(&vpl, &lines, "Quiet").last().unwrap(),
                "10: Quiet k=1 @13"
            );
            // Every clock is at 40 s, then a source comes 30 s behind.
            let lines = format!(
                "@40s A {{ k: 9 }}\n@40s B {{ k: 9 }}\n@40s C {{ k: 9 }}\n@9s A {{ k: 1 }}\n{}@10s B {{ k: 1 }}\n",
                others.concat()
            );
            let late = given(&vpl, &lines, "Out");
            assert_eq!(late, ["end: Out k=1 @13"], "{lines}{vpl}");
        }
    }
}

/// A type that streams make goes by the clocks of the types feeding them,
/// until it comes from outside too: from then on its own clock counts with
/// theirs, and can be behind them. The runs they had passed end first,
/// however many others wait.
#[test]
fn a_type_that_first_comes_from_outside_brings_no_run_back() {
    let vpl = "stream T = A
    .where(v > 5)
    .select(k: k)

stream Out = Z as z -> T where k == z.k as t
    .within(10s)
    .emit(k: z.k)
";
    for others in [0, 20] {
        let others: Vec<String> = (0..others)
            .map(|n| format!("@{}s Z {{ k: {} }}\n", 200 + n, 100 + n))
            .collect();
        for (before, expected) in [("", &[][..]), ("@1s T { k: 8 }\n", &["5: Out k=1 @5"])] {
            let lines = format!(
                "@0s Z {{ k: 1 }}\n{before}@5s A {{ k: 9, v: 1 }}\n{}@400s Z {{ k: 2 }}\n@300s A {{ k: 9, v: 1 }}\n@5s T {{ k: 1 }}\n",
                others.concat()
            );
            assert_eq!(given(vpl, &lines, "Out"), expected, "{lines}");
        }
    }
}

/// The result of a window comes after its last instant: the logins read
/// before it comes out do not end the runs that wait for it, though they are
/// stamped past the deadlines.
#[test]
fn a_run_waits_for_the_result_of_a_window() {
    let burst = "stream Burst = Fail
    .window(1m)
    .aggregate(n: count())
    .having(n >= 3)
    .emit(n: n)

stream Alert = Login as l -> Burst as b
    .within(2m)
    .emit(user: l.user, n: b.n)
";
    let input = "\
@0s Login { user: 0 }
@5s Login { user: 1 }
@60s Fail { user: 9 }
@70s Fail { user: 9 }
@80s Fail { user: 9 }
@130s Login { user: 2 }
@140s Fail { user: 9 }
@400s Fail { user: 9 }
@500s Login { user: 3 }
";
    assert_eq!(
        given(burst, input, "Alert"),
        [
            "140: Alert n=3 user=0 @119.999999",
            "140: Alert n=3 user=1 @119.999999",
        ]
    );
    // One source: the event that closes the window is stamped past the
    // deadline of the run that waits for its result.
    let one_source = "stream W = A
    .window(10s)
    .aggregate(n: count())
    .emit(n: n)

stream Pair = A as a -> W as w
    .within(3s)
    .emit(v: a.v, n: w.n)
";
    let input = "\
@1s A { v: 1 }
@9s A { v: 2 }
@12500ms A { v: 3 }
@30s A { v: 4 }
@60s A { v: 5 }
";
    assert_eq!(
        given(one_source, input, "Pair"),
        ["12.5: Pair n=2 v=2 @10.999999"]
    );
}

/// An absence and a window over the same orders close on the clocks of two
/// logs: the alert of an order, then the count of the orders of the ten
/// seconds in which it is due, wherever the filter of the absence is.
#[test]
fn an_alert_then_a_window_that_closes_on_another_clock_are_paired() {
    let input = "\
@0s Order { id: 1 }
@1s Confirm { id: 9, ok: true }
@10s Order { id: 2 }
@11s Order { id: 3 }
@13s Confirm { id: 9, ok: false }
@19s Order { id: 4 }
@22s Confirm { id: 9, ok: false }
@23s Order { id: 5 }
";
    for (confirmed, forbidden) in [
        ("", "Confirm where id == o.id and ok"),
        (
            "stream Confirmed = Confirm\n    .where(ok)\n\n",
            "Confirmed where id == o.id",
        ),
    ] {
        let vpl = format!(
            "event Order:
    id: int

event Confirm:
    id: int
    ok: bool

{confirmed}pattern Missing = Order as o
    -> NOT {forbidden}
    within 10s

stream Unconfirmed = Missing
    .emit(id: o.id)

stream Load = Order
    .window(10s)
    .aggregate(n: count())
    .emit(n: n)

stream Both = Unconfirmed as u
    -> Load as l
    .within(10s)
    .emit(id: u.id, n: l.n)
"
        );
        assert_eq!(
            given(&vpl, input, "Both"),
            ["23: Both id=1 n=3 @19.999999"],
            "{vpl}"
        );
    }
}

/// A window over two logs, one of them silent, closes when that log speaks
/// again: its result, dated at its last instant, finds the runs that wait
/// for it, for a step and for an operand of an `and`.
#[test]
fn a_run_waits_for_a_window_over_a_log_that_is_silent() {
    let seen = "stream Seen = merge(A, B)
    .window(90s)
    .aggregate(kinds: count_distinct(kind), first_seen: first(timestamp), last_seen: last(timestamp))
    .where(kinds >= 2)
    .emit(kinds: kinds, first_seen: first_seen, last_seen: last_seen)
";
    let input = "\
@0s A { kind: \"a\", n: 1 }
@30s B { kind: \"b\", n: 2 }
@200s A { kind: \"a\", n: 3 }
@300s A { kind: \"a\", n: 4 }
@400s B { kind: \"b\", n: 5 }
";
    for steps in [
        "A as a -> Seen as s",
        "A as a and Seen where first_seen <= a.timestamp and a.timestamp <= last_seen as s",
    ] {
        let vpl = format!(
            "{seen}
pattern Both = {steps}
    within 3m

stream Out = Both
    .emit(n: a.n, kinds: s.kinds)
"
        );
        assert_eq!(
            given(&vpl, input, "Out"),
            ["400: Out kinds=2 n=1 @89.999999"],
            "{steps}"
        );
    }
}

/// A step on the results of a join goes by the slower of its sources: the
/// logins wait for a payment that is read behind the orders it joins.
#[test]
fn a_run_waits_for_a_join_one_source_of_which_lags() {
    let vpl = "stream Paid = join(Order, Payment)
    .on(Order.id == Payment.id)
    .window(1h)
    .emit(user: Order.user, id: Order.id)

stream Alert = Login as l -> Paid where user == l.user as p
    .within(5m)
    .emit(user: l.user, id: p.id)
";
    let mut lines = Vec::new();
    for user in 0..12 {
        let login = 100 * user;
        lines.push((login, format!("Login {{ user: {user} }}")));
        lines.push((
            login + 10 + 7 * user,
            format!("Order {{ id: {user}, user: {user} }}"),
        ));
        // The last three are paid past the five minutes.
        lines.push((login + 100 + 25 * user, format!("Payment {{ id: {user} }}")));
    }
    lines.sort();
    let lines: Vec<String> = lines
        .iter()
        .map(|(at, e)| format!("@{at}s {e}\n"))
        .collect();
    let input = events(&lines.concat());
    let in_step = found(vpl, &input, "Alert");
    assert_eq!(in_step.len(), 9, "{in_step:?}");
    for (order, payment) in [(0, 60), (0, 400), (0, 5_000), (500, 0), (700, 900)] {
        let input = lagging(&input, &[("Order", order), ("Payment", payment)]);
        assert_eq!(
            found(vpl, &input, "Alert"),
            in_step,
            "orders {order} s behind, payments {payment} s"
        );
    }
}

/// A `.watermark()` holds the clock of its type back, on the stream of the
/// sequence or on the one its steps read: within the bound, a site whose
/// events come behind another's finds its pairs.
#[test]
fn a_tolerance_holds_a_run_wherever_it_is_declared() {
    let input = "\
@0s Login { site: \"a\", ok: false }
@1s Login { site: \"a\", ok: true }
@20s Login { site: \"a\", ok: false }
@21s Login { site: \"a\", ok: true }
@12s Login { site: \"b\", ok: false }
@13s Login { site: \"b\", ok: true }
@40s Login { site: \"a\", ok: false }
@41s Login { site: \"a\", ok: true }
@32s Login { site: \"b\", ok: false }
@33s Login { site: \"b\", ok: true }
@60s Login { site: \"a\", ok: false }
";
    const LATE: &str = "\n    .watermark(out_of_order: 10s)";
    for (below, own) in [("", LATE), (LATE, "")] {
        let vpl = format!(
            "event Login:
    site: str
    ok: bool

stream Logins = Login{below}

stream Rule = Logins as f .where(ok == false) -> Logins as g .where(g.ok == true)
    .within(5s){own}
    .partition_by(site)
    .emit(site: f.site)
"
        );
        assert_eq!(
            given(&vpl, input, "Rule"),
            [
                "1: Rule site=\"a\" @1",
                "21: Rule site=\"a\" @21",
                "13: Rule site=\"b\" @13",
                "41: Rule site=\"a\" @41",
                "33: Rule site=\"b\" @33",
            ],
            "{vpl}"
        );
    }
}

/// A step fed through a count window or a session window whose events go on
/// goes by the events that reach it, since nothing bounds how far behind
/// their source those are dated. What is read of another type ends no run
/// that waits for one: the `B` of 5 s comes out with a later one, and finds
/// the `A` of 0 s, though an `A` of 1000 s has been read. Once a `B` stamped
/// past the deadline has come out, the run is over, unless a tolerance holds
/// it, declared for the pattern or on the way to it: the `B` of 20 s then
/// finds the `A` of 10 s.
#[test]
fn a_step_through_a_count_or_session_window_goes_by_the_events_it_gives() {
    let input = "\
@0s A { k: 1 }
@10s A { k: 4 }
@1000s A { k: 2 }
@5s B { k: 1 }
@6s B { k: 3 }
@400s B { k: 3 }
@401s B { k: 3 }
@20s B { k: 4 }
@21s B { k: 3 }
";
    let tolerance = "\n    .watermark(out_of_order: 20m)";
    // A time window and a session window close at the `B` of 400 s, and that
    // of 20 s comes too late for them; held back, they close at the end.
    let in_time = ["400: Pair k=1 @5"];
    let at_the_end = ["end: Pair k=1 @5", "end: Pair k=4 @20"];
    let both = ["6: Pair k=1 @5", "21: Pair k=4 @20"];
    for (window, of_window, of_pattern, expected) in [
        ("2", "", "", &both[..1]),
        ("2", "", tolerance, &both),
        ("2", tolerance, "", &both),
        ("session: 10s", "", "", &in_time),
        ("session: 10s", "", tolerance, &in_time),
        ("session: 10s", tolerance, "", &at_the_end),
        ("10s", "", "", &in_time),
        ("10s", "", tolerance, &in_time),
        ("10s", tolerance, "", &at_the_end),
    ] {
        let vpl = format!(
            "stream Some = B{of_window}
    .window({window})

stream Pair = A as a -> Some where k == a.k as b
    .within(5m){of_pattern}
    .emit(k: b.k)
"
        );
        assert_eq!(given(&vpl, input, "Pair"), expected, "{vpl}");
    }
}

/// A snapshot keeps the clock of a type that a count window makes. One that
/// does not hold it restores: the type has no clock until its next event,
/// and ends no run until then.
#[test]
fn a_snapshot_without_the_clock_of_a_made_type_ends_no_run_by_it() {
    let vpl = "stream Two = B
    .window(2)

stream Pair = A as a -> Two where k == a.k as b
    .within(5m)
    .emit(k: b.k)
";
    let others: Vec<String> = (1000..1008)
        .map(|at| format!("@{at}s A {{ k: 2 }}\n"))
        .collect();
    let others = others.concat();
    let input = events(&format!(
        "@10s A {{ k: 4 }}\n{others}@400s B {{ k: 3 }}\n@401s B {{ k: 3 }}\n@20s B {{ k: 4 }}\n@21s B {{ k: 3 }}\n"
    ));
    let (before, [first, second]) = input.split_last_chunk().unwrap();
    for (kept, pairs) in [(true, &[][..]), (false, &["Pair k=4 @20"])] {
        let mut program = compile(vpl);
        for event in before {
            assert!(program.feed(event.clone()).unwrap().is_empty());
        }
        let mut snapshot: EngineCheckpoint =
            codec::deserialize(&program.snapshot().unwrap()).unwrap();
        assert_eq!(snapshot.made_type_clocks.len(), 1);
        if !kept {
            snapshot.made_type_clocks.clear();
        }
        let snapshot = codec::serialize(&snapshot, codec::CheckpointFormat::active()).unwrap();
        let mut program = compile(vpl);
        program.restore(&snapshot).unwrap();
        assert!(program.feed(first.clone()).unwrap().is_empty());
        let given = shown(&program.feed(second.clone()).unwrap());
        assert_eq!(given, pairs, "the clock kept: {kept}");
    }
}

/// Live, a type gone quiet past the idle grace moves on with the wall clock,
/// and ends the runs that wait for it; without a grace they wait. The
/// grace does not move the clock of a step fed through a count window: the
/// `B` that the window holds has still to come out.
#[test]
fn a_quiet_type_ends_the_runs_that_wait_for_it_once_the_grace_has_passed() {
    let input = events("@0s A { k: 1 }\n@1s B { k: 9 }\n@1000s A { k: 2 }\n@5s B { k: 1 }\n");
    for (step, grace, pairs) in [
        ("B", None, &["Pair k=1 @5"][..]),
        ("B", Some(Duration::from_mins(1)), &[]),
        ("Two", Some(Duration::from_mins(1)), &["Pair k=1 @5"]),
    ] {
        let mut program = compile(&format!(
            "stream Two = B
    .window(2)

stream Pair = A as a -> {step} where k == a.k as b
    .within(5m)
    .emit(k: b.k)
"
        ));
        program.set_idle_grace(grace);
        for event in &input[..3] {
            assert!(program.feed(event.clone()).unwrap().is_empty());
        }
        // `B` has been quiet for ten minutes: nine past its grace.
        let later = Utc::now() + Duration::from_mins(10);
        assert!(program.tick_at(later).unwrap().is_empty());
        let given = shown(&program.feed(input[3].clone()).unwrap());
        assert_eq!(given, pairs, "{step}, {grace:?}");
    }
}

/// Live, a type not read yet moves on with the wall clock too, and its first
/// event takes its clock back. The runs that clock had passed end first,
/// however many others wait; without a grace they wait for that event.
#[test]
fn the_first_event_of_a_type_brings_no_run_back() {
    let vpl = "stream Pair = A as a -> B where k == a.k as b
    .within(5m)
    .emit(k: b.k)
";
    for others in [0, 20] {
        for (grace, pairs) in [
            (None, &["Pair k=1 @5"][..]),
            (Some(Duration::from_mins(1)), &[]),
        ] {
            let mut program = compile(vpl);
            program.set_idle_grace(grace);
            let mut lines = "@0s A { k: 1 }\n".to_string();
            for n in 0..others {
                lines += &format!("@{n}s A {{ k: {} }}\n", 100 + n);
            }
            lines += "@1000s A { k: 2 }\n";
            for event in events(&lines) {
                assert!(program.feed(event).unwrap().is_empty());
            }
            let later = Utc::now() + Duration::from_mins(20);
            assert!(program.tick_at(later).unwrap().is_empty());
            let first = events("@5s B { k: 1 }\n").remove(0);
            let given = shown(&program.feed(first).unwrap());
            assert_eq!(given, pairs, "{others} others, {grace:?}");
        }
    }
}

/// Live, after a silence that the wall clock went through, the events of the
/// time before come at once, the first of the type that cancels among them: it
/// takes the clock of the waits back. Each wait completes by the events of that
/// type, once they are past its deadline by as much as its own came behind the
/// clock that the silence had moved.
#[test]
fn the_waits_of_a_silence_complete_by_its_events() {
    for by_key in ["", "\n    partition by user"] {
        let vpl = format!(
            "pattern P = Login as l
    -> Upload where user == l.user as u
    -> NOT Logout where user == l.user
    within 10s{by_key}

stream Alert = P
    .emit(user: l.user)
"
        );
        let input = events(
            "\
@0s Upload { user: \"eve\" }
@4s Logout { user: \"eve\" }
@5s Login { user: \"ann\" }
@6s Upload { user: \"ann\" }
@7s Logout { user: \"bob\" }
@8s Login { user: \"bob\" }
@9s Upload { user: \"bob\" }
@20s Logout { user: \"eve\" }
",
        );
        for silent in [false, true] {
            let mut program = compile(&vpl);
            program.set_idle_grace(Some(Duration::from_mins(1)));
            assert!(program.feed(input[0].clone()).unwrap().is_empty());
            if silent {
                let later = Utc::now() + Duration::from_mins(20);
                assert!(program.tick_at(later).unwrap().is_empty());
            }
            for event in &input[1..7] {
                let given = shown(&program.feed(event.clone()).unwrap());
                assert_eq!(given, [""; 0], "at {event:?}, silent: {silent}");
            }
            let mut given = shown(&program.feed(input[7].clone()).unwrap());
            if silent {
                assert_eq!(given, [""; 0], "{by_key}");
                let last =
                    events("@1149s Logout { user: \"eve\" }\n@1160s Logout { user: \"eve\" }\n");
                assert!(program.feed(last[0].clone()).unwrap().is_empty());
                given = shown(&program.feed(last[1].clone()).unwrap());
            }
            assert_eq!(
                given,
                ["Alert user=\"ann\" @15", "Alert user=\"bob\" @18"],
                "silent: {silent}{by_key}"
            );
        }
    }
}

/// Live, what happened in a silence comes at its end, behind the clocks that the
/// wall clock took through it, whether a type was read before or not. A run opens
/// as late, so its next step finds it, and so does what cancels it, though the
/// clock is past its deadline. Its alert comes later than its deadline by as much,
/// whether the `within` is shorter than the silence or longer, and all the same
/// where the program restarts at each of these events.
#[test]
fn the_runs_of_a_silence_find_the_rest_of_its_events() {
    let before = "@0s Logout { user: \"eve\" }
@0s Login { user: \"eve\" }
@0s Upload { user: \"eve\" }
@1s Logout { user: \"eve\" }
";
    let after = "@60s Login { user: \"ann\" }
@61s Upload { user: \"ann\" }
@62s Login { user: \"bob\" }
@63s Upload { user: \"bob\" }
@65s Login { user: \"cat\" }
@66s Upload { user: \"cat\" }
@80s Logout { user: \"eve\" }
@64s Logout { user: \"bob\" }
";
    for (within, still, past, [ann, cat]) in [
        ("10s", 1149, 1160, [70, 75]),
        ("30m", 2939, 2950, [1860, 1865]),
    ] {
        let alerts = [("ann", ann), ("cat", cat)]
            .map(|(user, due)| format!("{past}: Alert user=\"{user}\" @{due}"));
        let last =
            format!("@{still}s Logout {{ user: \"eve\" }}\n@{past}s Logout {{ user: \"eve\" }}\n");
        let upload = "\n    -> Upload where user == l.user as u";
        let by_user = "\n    partition by user";
        for (step, by_key) in [(upload, ""), (upload, by_user), ("", ""), ("", by_user)] {
            let vpl = format!(
                "pattern P = Login as l{step}
    -> NOT Logout where user == l.user
    within {within}{by_key}

stream Alert = P
    .emit(user: l.user)
"
            );
            let started = || {
                let mut program = compile(&vpl);
                program.set_idle_grace(Some(Duration::from_mins(1)));
                program
            };
            for (login, restarts) in [(true, false), (false, false), (true, true), (false, true)] {
                let mut program = started();
                for event in events(before) {
                    if login || *event.event_type != *"Login" {
                        assert!(program.feed(event).unwrap().is_empty());
                    }
                }
                let later = Utc::now() + Duration::from_mins(20);
                assert!(program.tick_at(later).unwrap().is_empty());
                let mut given = Vec::new();
                for event in events(&format!("{after}{last}")) {
                    let call = event.timestamp.timestamp();
                    let results = shown(&program.feed(event).unwrap());
                    given.extend(results.iter().map(|result| format!("{call}: {result}")));
                    if restarts {
                        let snapshot = program.snapshot().unwrap();
                        program = started();
                        program.restore(&snapshot).unwrap();
                    }
                }
                assert_eq!(given, alerts, "a login before: {login}, {restarts}, {vpl}");
            }
        }
    }
}

/// A rare second type, in time or its source behind, under a cap that holds the
/// runs in time and as many again: the runs that wait past the latest time read
/// make room, those that end first before the others, so each `B` finds every `A`
/// it is in time for, and no run is dropped.
#[test]
fn a_rare_type_finds_its_runs_under_the_cap() {
    let cases = ["", "\n    .partition_by(k)"].map(|by_key| [(by_key, 0), (by_key, 10)]);
    for (by_key, behind) in cases.into_iter().flatten() {
        let mut program = compile(&format!(
            "stream Pair = A as a -> B where k == a.k as b
    .within(1m){by_key}
    .emit(n: a.n)
"
        ));
        program.set_max_runs(120);
        let feed = |program: &mut Program, line: String| {
            let mut input = events(&line);
            program.feed(input.remove(0)).unwrap().len()
        };
        for now in 0..1_800 {
            assert_eq!(
                feed(&mut program, format!("@{now}s A {{ k: 1, n: {now} }}")),
                0
            );
            // The `B` of every five minutes, read as many seconds later.
            let of = now - behind;
            if of > 0 && of % 300 == 0 {
                let pairs = feed(&mut program, format!("@{of}s B {{ k: 1 }}"));
                assert_eq!(pairs, 61, "at {of} s, {behind} s behind{by_key}");
            }
        }
        let dropped = program.losses().runs_dropped;
        assert_eq!(dropped, 0, "{behind} s behind{by_key}");
    }
}

/// A run that made room at the cap, and whose event comes after all, is lost: it
/// counts then. The fourth start finds the first past its end; and over all the
/// keys, those past their end are one more than the cap.
#[test]
fn a_run_that_made_room_counts_once_its_event_comes() {
    let first = "@0s A { k: 1 }\n@10s A { k: 2 }\n@20s A { k: 3 }\n";
    for (by_key, more) in [
        ("", "@31s A { k: 4 }\n"),
        (
            "\n    .partition_by(k)",
            "@21s A { k: 4 }\n@60s A { k: 5 }\n",
        ),
    ] {
        let vpl = format!(
            "stream Pair = A as a -> B where k == a.k as b
    .within(30s){by_key}
    .emit(k: a.k)
"
        );
        let counted = |late: &str| {
            let lines = format!("{first}{more}{late}");
            let (given, losses) = given_at_most(Some(3), &vpl, &lines, "Pair");
            (given.len(), losses.runs_dropped)
        };
        assert_eq!(counted(""), (0, 0), "{vpl}");
        assert_eq!(counted("@9s B { k: 1 }\n"), (0, 1), "{vpl}");
        // It has another partner, or none: this is not known of it.
        assert_eq!(
            counted("@9s B { k: 1 }\n@11s B { k: 1 }\n"),
            (0, 1),
            "{vpl}"
        );
        assert_eq!(counted("@25s B { k: 3 }\n"), (1, 1), "{vpl}");
        // Stamped past its end, an event is not for it.
        assert_eq!(counted("@35s B { k: 2 }\n"), (1, 0), "{vpl}");
        assert_eq!(counted("@9s C { k: 1 }\n"), (0, 0), "{vpl}");
    }
}

/// An `and` that opens a pattern takes its events in any order. What is stamped before
/// the start of a run opens one of its own, which finds what was read since: that the
/// first made room costs nothing. Where the `and` holds nothing, that event is for the
/// first run, inside its `within`, and counts where it has made room.
#[test]
fn an_and_that_opens_a_pattern_counts_what_comes_before_its_start() {
    let vpl = |b: &str| {
        format!(
            "pattern P = (A as a and {b}) within 10s

stream Out = P
    .emit(k: a.k)
"
        )
    };
    let of_b = "B where k == a.k as b";
    let of_two = format!("({of_b} or C where k == a.k as b)");
    let starts = "@100s A { k: 1 }\n@101s A { k: 2 }\n@102s A { k: 3 }\n@111s A { k: 4 }\n";
    let lines = format!("{starts}@95s B {{ k: 1 }}\n");
    // Past the cap, the run that gave its place, and the start that the `B` itself opens.
    for (b, at_the_cap) in [(of_b, (1, 0)), (&of_two, (0, 2))] {
        let given = |max| {
            let (given, losses) = given_at_most(Some(max), &vpl(b), &lines, "Out");
            (given.len(), losses.runs_dropped)
        };
        assert_eq!((given(100), given(3)), ((1, 0), at_the_cap), "{b}");
    }
}

/// `A -> B` on the key, within `within` seconds.
fn a_then_b(within: i64) -> String {
    format!(
        "stream Pair = A as a -> B where k == a.k as b
    .within({within}s)
    .emit(k: a.k)
"
    )
}

/// An `A` each so many milliseconds from `from` to `to`, its key its time, each
/// read when it happens.
fn starts_each(every: i64, from: i64, to: i64) -> impl Iterator<Item = (i64, String)> {
    (from..to)
        .step_by(every as usize)
        .map(|at| (at, format!("@{at}ms A {{ k: {at} }}\n")))
}

/// What the program of [`a_then_b`] finds of `lines`, each with when it is read,
/// under a bound of `max_runs`: the keys, and the runs that count as dropped.
fn keys_found(within: i64, max_runs: usize, mut lines: Vec<(i64, String)>) -> (Vec<i64>, u64) {
    lines.sort_by_key(|(read, _)| *read);
    let input = events(&lines.into_iter().map(|(_, line)| line).collect::<String>());
    let mut program = compile(&a_then_b(within));
    program.set_max_runs(max_runs);
    let mut found = Vec::new();
    for event in input {
        for emit in program.feed(event).unwrap() {
            found.push(emit.to_json()["k"].as_i64().unwrap());
        }
    }
    (found, program.losses().runs_dropped)
}

/// A second type that is rare and in time, on a live host whose idle grace moves
/// its clock while it is quiet: that is no lag of it. The runs past their end make
/// room, and each of its events finds its start.
#[test]
fn a_rare_type_in_time_under_a_grace_finds_its_runs_at_the_cap() {
    // The grace, shorter and longer than the `within` of ten seconds, the time
    // between two starts, and the cap.
    for (grace, every, max_runs) in [(8, 100, 120), (30, 200, 100)] {
        let mut program = compile(&a_then_b(10));
        program.set_max_runs(max_runs);
        program.set_idle_grace(Some(Duration::from_secs(grace)));
        let mut found = 0;
        let mut feed = |program: &mut Program, line: String, at: i64| {
            let at = DateTime::from_timestamp_millis(at).unwrap();
            found += program.feed_at(events(&line).remove(0), at).unwrap().len();
        };
        for second in 0..321 {
            for (at, line) in starts_each(every, second * 1_000, second * 1_000 + 1_000) {
                feed(&mut program, line, at);
                // A `B` each 40 seconds, a second after its `A`.
                if at % 40_000 == 39_000 {
                    let b = at + 1_000;
                    feed(&mut program, format!("@{b}ms B {{ k: {at} }}\n"), b);
                }
            }
            let now = DateTime::from_timestamp_millis(second * 1_000 + 999).unwrap();
            assert!(program.tick_at(now).unwrap().is_empty());
        }
        let dropped = program.losses().runs_dropped;
        assert_eq!((found, dropped), (8, 0), "a grace of {grace} s");
    }
}

/// A rare second type, one delivery in four late: each of those that come in time
/// finds its start, the next one after a late one too.
#[test]
fn a_late_delivery_of_a_rare_type_holds_no_place_for_the_next() {
    let mut lines: Vec<(i64, String)> = starts_each(500, 0, 920_000).collect();
    let mut in_time = Vec::new();
    for n in 0..12 {
        let a = 59_000 + 60_000 * n;
        let b = a + 1_000;
        let late = if n % 4 == 1 { 45_000 } else { 0 };
        lines.push((b + late, format!("@{b}ms B {{ k: {a} }}\n")));
        if late == 0 {
            in_time.push(a);
        }
    }
    let (mut found, _) = keys_found(20, 50, lines);
    found.retain(|k| in_time.contains(k));
    assert_eq!(found, in_time);
}

/// A rare producer in time beside a chatty one of the same type that is an hour
/// behind: what the second sends says nothing of the lag of the type, and each
/// event of the first finds its start. Nothing is dropped: the events of the
/// second are stamped before every start.
#[test]
fn a_producer_far_behind_holds_no_place_for_one_in_time() {
    let start = 10_000_000;
    let mut lines: Vec<(i64, String)> = starts_each(500, start, start + 1_010_000).collect();
    let mut expected = Vec::new();
    for n in 0..20 {
        let a = start + 49_000 + 50_000 * n;
        let b = a + 1_000;
        lines.push((b, format!("@{b}ms B {{ k: {a} }}\n")));
        expected.push(a);
    }
    for read in (start + 500..start + 1_010_000).step_by(10_000) {
        let at = read - 3_600_000;
        lines.push((read, format!("@{at}ms B {{ k: -1 }}\n")));
    }
    let (found, dropped) = keys_found(60, 150, lines);
    assert_eq!((found, dropped), (expected, 0));
}

/// An event stamped before every start of the runs that made room is for none of
/// them.
#[test]
fn what_is_stamped_before_every_start_counts_nothing() {
    let vpl = a_then_b(30);
    let starts = "@10s A { k: 1 }\n@20s A { k: 2 }\n@30s A { k: 3 }\n@41s A { k: 4 }\n";
    for (at, dropped) in [(9, 0), (10, 1)] {
        let lines = format!("{starts}@{at}s B {{ k: 9 }}\n");
        let (given, losses) = given_at_most(Some(3), &vpl, &lines, "Pair");
        assert_eq!(
            (given.len(), losses.runs_dropped),
            (0, dropped),
            "at {at} s"
        );
    }
}

/// The runs that wait for a source that lags keep their places at the cap, and its
/// events find as many as fit. A start without a place counts, and so does a run
/// that gives its own over all the keys: each login gives its alert, or counts. A
/// program put back from its snapshot lets some go before it knows how far behind
/// the source is; they count too.
#[test]
fn a_source_that_lags_finds_its_runs_at_the_cap() {
    // A login each so many milliseconds, how many there are, and at least how many
    // alerts in a hundred: at most a hundred runs, 905 seconds each.
    for (every, by_key, logins, at_least) in [
        (8_333, "", 800, 90),
        (1_000, "", 3_000, 10),
        (1_000, "\n    .partition_by(user)", 3_000, 30),
    ] {
        let vpl = format!(
            "stream Alert = Login as l -> Upload where user == l.user as u
    .within(10m){by_key}
    .emit(user: l.user)
"
        );
        let mut lines: Vec<(i64, String)> = Vec::new();
        for user in 0..logins {
            let at = user * every;
            lines.push((at, format!("@{at}ms Login {{ user: {user} }}\n")));
            // Its upload comes five seconds later, and is read 15 minutes behind.
            let (of, read) = (at + 5_000, at + 905_000);
            lines.push((read, format!("@{of}ms Upload {{ user: {user} }}\n")));
        }
        lines.sort_by_key(|(read, _)| *read);
        let input = events(&lines.into_iter().map(|(_, line)| line).collect::<String>());
        // In batches of `size`, put back from a snapshot after the batch `put_back`.
        let play = |size: usize, put_back: Option<usize>| {
            let started = || {
                let mut program = compile(&vpl);
                program.set_max_runs(100);
                program
            };
            let mut program = started();
            let (mut alerts, mut dropped) = (0, 0);
            for (n, batch) in input.chunks(size).enumerate() {
                alerts += program.feed_batch(batch.to_vec()).unwrap().len() as i64;
                if Some(n) == put_back {
                    let snapshot = program.snapshot().unwrap();
                    dropped = program.losses().runs_dropped;
                    program = started();
                    program.restore(&snapshot).unwrap();
                }
            }
            (alerts, (dropped + program.losses().runs_dropped) as i64)
        };
        let (alerts, dropped) = play(1, None);
        let told = format!("{alerts} of {logins}, {dropped} dropped\n{vpl}");
        assert!(alerts * 100 >= logins * at_least, "{told}");
        assert!(alerts + dropped >= logins, "{told}");
        assert_eq!(play(7, None), (alerts, dropped), "in batches\n{vpl}");
        assert_eq!(play(input.len(), None), (alerts, dropped), "at once\n{vpl}");
        let (alerts, dropped) = play(1, Some(input.len() / 2));
        assert!(
            alerts + dropped >= logins,
            "put back: {alerts} and {dropped}\n{vpl}"
        );
    }
}

/// A run past its end makes room at the cap once the source of its next step has been
/// read over half of its `within`, though that source lags. Where few logins have an
/// upload, soon after them, those that wait for none leave: each upload finds its login
/// while the source lags by no more than that half. Behind by more, a login can find no
/// place. What leaves counts, since uploads of its time are still to come.
#[test]
fn the_runs_read_over_half_of_their_within_make_room() {
    let vpl = "stream Alert = Login as l -> Upload where user == l.user as u
    .within(10m)
    .emit(user: l.user)
";
    // How far behind the uploads are read, and at least how many alerts in a hundred: a
    // login each 6.25 s, 96 in time, and at most a hundred runs.
    for (lag, at_least) in [(60, 100), (300, 100), (540, 65)] {
        let mut lines: Vec<(i64, String)> = Vec::new();
        for user in 0..3_000 {
            let at = user * 6_250;
            lines.push((at, format!("@{at}ms Login {{ user: {user} }}\n")));
            if user % 50 == 0 {
                let of = at + 5_000;
                let line = format!("@{of}ms Upload {{ user: {user} }}\n");
                lines.push((of + lag * 1_000, line));
            }
        }
        lines.sort_by_key(|(read, _)| *read);
        let input = events(&lines.into_iter().map(|(_, line)| line).collect::<String>());
        let mut program = compile(vpl);
        program.set_max_runs(100);
        let mut alerts = 0;
        for event in input {
            alerts += program.feed(event).unwrap().len();
        }
        let dropped = program.losses().runs_dropped;
        let told = format!("{lag} s behind: {alerts} of 60, {dropped} dropped");
        assert!(alerts * 100 >= 60 * at_least, "{told}");
        assert!(dropped > 0, "{told}");
    }
}

/// At its cap, a pattern that time completes makes room as another does,
/// among its runs that wait for a step and that the latest time read of any
/// type has passed: whether what completes it is read or not, the latest
/// starts are there when their step comes, and none is refused. The others
/// count, as their steps come too.
#[test]
fn a_pattern_that_time_completes_makes_room_at_the_cap() {
    let forms = [
        ("A as a -> C where id == a.id as c", ""),
        (
            "A as a -> C where id == a.id as c -> NOT Ack where id == a.id",
            "",
        ),
        ("A as a -> all C where id == a.id as c", "\n    .longest()"),
        (
            "A as a -> C where id == a.id as c",
            "\n    .not(Ack where id == a.id)",
        ),
    ];
    let c = |at: i64, id: i64| format!("@{at}s C {{ id: {id} }}\n");
    let a = |at: i64, id: i64| format!("@{at}s A {{ id: {id} }}\n");
    let ack = |at: i64| format!("@{at}s Ack {{ id: 99 }}\n");
    for (steps, tail) in forms {
        let vpl = format!(
            "pattern P = {steps}
    within 10s

stream Out = P{tail}
    .emit(id: a.id)
"
        );
        for acks in ["never read", "as late as the Cs", "in step with the As"] {
            let mut lines = c(0, 99);
            let mut late = String::new();
            for id in 0..20 {
                let at = 20 * id;
                lines += &a(at, id);
                late += &c(at + 5, id);
                match acks {
                    "as late as the Cs" => late += &ack(at + 6),
                    "in step with the As" => lines += &ack(at),
                    _ => {}
                }
            }
            late += &c(1_000, 99);
            if acks != "never read" {
                late += &ack(1_000);
            }
            let (mut given, losses) = given_at_most(Some(4), &vpl, &(lines + &late), "Out");
            for result in &mut given {
                let from = result.find("id=").unwrap();
                result.replace_range(..from, "");
                let to = result.find(' ').unwrap();
                result.truncate(to);
            }
            assert_eq!(
                given,
                ["id=16", "id=17", "id=18", "id=19"],
                "Acks {acks}\n{vpl}"
            );
            assert_eq!(losses.runs_dropped, 16, "Acks {acks}\n{vpl}");
        }
    }
}

/// An alternative of an `or` that goes on past its first step is a run of its
/// own, which the cap counts: it makes room as a start does.
#[test]
fn an_alternative_makes_room_at_the_cap() {
    let vpl = "pattern P = A as a
    -> (B where k == a.k as b or (D where k == a.k as d -> E where k == a.k as e))
    within 10s

stream Out = P
    .emit(k: a.k)
";
    let mut lines = "@0s B { k: 99 }\n@0s D { k: 99 }\n@0s E { k: 99 }\n".to_string();
    for k in 0..4 {
        lines += &format!("@{}s A {{ k: {k} }}\n", 50 + k);
    }
    lines += "@150s A { k: 100 }\n@151s A { k: 101 }\n@152s D { k: 100 }\n@153s B { k: 100 }\n";
    let (given, losses) = given_at_most(Some(4), vpl, &lines, "Out");
    assert_eq!(given, ["153: Out k=100 @153"]);
    assert_eq!(losses.runs_dropped, 0);
}

/// At the cap, an alternative that takes the place of its run can be past its
/// end there: its run waits for a `C`, which comes behind, and itself for a
/// `D`, whose clock is ahead. The next one of the same event has its place,
/// and the run of that one stays, for the `C`.
#[test]
fn an_alternative_past_its_end_gives_its_place_to_the_next() {
    // By key, the runs past their end are counted apart, and all keep theirs.
    for (by_key, first, dropped) in [("", 2, 2), ("\n    .partition_by(v)", 1, 1)] {
        let vpl = format!(
            "pattern P =
    A where v == 1 as a
    -> ((B where v == 1 as b -> D where v == 1 as d) or C where v == 1 as c)
    within 100s

stream Out = P{by_key}
    .emit(a: a.id)
"
        );
        for most in [3, 5] {
            // One `A` more than there are places.
            let a = |id: usize| format!("@{id}s A {{ id: {id}, v: 1 }}\n");
            let mut lines: String = (1..=most + 1).map(a).collect();
            lines += "@1000s D { v: 0 }\n@8s C { v: 0 }\n@9s C { v: 0 }\n";
            lines += "@10s B { v: 1 }\n@30s C { v: 1 }\n";
            let (given, losses) = given_at_most(Some(most), &vpl, &lines, "Out");
            let of = |id| format!("30: Out a={id} @30");
            let expected: Vec<String> = (first..=most).map(of).collect();
            assert_eq!(given, expected, "at most {most}\n{vpl}");
            assert_eq!(losses.runs_dropped, dropped, "at most {most}\n{vpl}");
        }
    }
}

/// At the cap, the runs that make room are past their end and wait for a step:
/// not one that waits for time alone, which leaves with its match, nor one the
/// pattern's `.watermark()` still leaves time to. Those that end last stay.
/// One whose step can no longer come takes the place of none that waits.
#[test]
fn the_runs_that_make_room_wait_for_a_step_past_their_end() {
    // The name, the pattern and what follows it, the cap, the input, the ids
    // of the matches, and the runs that count as dropped.
    type Case<'a> = (&'a str, String, usize, String, &'a [i64], u64);
    let a = |at: i64, id: i64| format!("@{at}s A {{ id: {id} }}\n");
    let b = |at: i64, id: i64| format!("@{at}s B {{ id: {id} }}\n");
    let starts =
        |ats: &[i64]| -> String { ats.iter().zip(0..).map(|(&at, id)| a(at, id)).collect() };
    let by_id = "B where id == a.id as b";
    let first_eight = [1, 2, 3, 4, 5, 6, 7, 8];
    let cases: [Case<'_>; 8] = [
        // A step can still come to the first two: the third start has no room.
        (
            "its .watermark()",
            format!("A as a -> {by_id} -> NOT C within 5s|.watermark(out_of_order: 20s)"),
            2,
            starts(&[4, 5, 14]) + &b(6, 0) + &b(7, 1),
            &[0, 1],
            1,
        ),
        // The first two have their step, and wait for time.
        (
            "a wait",
            format!("A as a -> all {by_id} within 5s|.longest()"),
            2,
            starts(&[4, 5]) + &b(6, 0) + &b(7, 1) + "@20s A { id: 2 }\n",
            &[0, 1],
            1,
        ),
        // Filed in the index by the value they compare.
        (
            "the index",
            format!("A as a -> {by_id} -> NOT C within 5s|"),
            8,
            starts(&first_eight) + "@20s A { id: 8 }\n" + &b(21, 8) + &b(60, 99),
            &[8],
            0,
        ),
        // One of the first three leaves: the late `B` was for it too. The two
        // others are still there.
        (
            "those that end last",
            "A as a -> B where id > a.id as b -> NOT C within 5s|".to_string(),
            3,
            starts(&[4, 5, 6, 20]) + &b(7, 99),
            &[1, 2],
            1,
        ),
        // The late `B` opens a run past its end, beside two that are not. It has
        // the next `A` in its place; and once two have said how far behind `B`
        // comes, the next finds that what comes as far behind is awaited there.
        (
            "an event behind",
            "((A as a or D as a) and B as b) -> C as c within 5s|".to_string(),
            2,
            starts(&[17, 18]) + &b(12, 9) + &a(18, 2),
            &[],
            0,
        ),
        (
            "three events behind",
            "((A as a or D as a) and B as b) -> C as c within 5s|".to_string(),
            2,
            starts(&[17, 18]) + &b(12, 9) + &b(13, 9) + &b(14, 9),
            &[],
            2,
        ),
        // An `and` that holds the first two: the run of the late `B` takes the first and
        // waits for a `C` beside their own. It has no room, nor has the next `A`.
        (
            "an event behind what is held",
            "(A as a and B as b) -> C as c within 5s|".to_string(),
            2,
            starts(&[17, 18]) + &b(12, 9) + &a(18, 2),
            &[],
            2,
        ),
        // The first is over. The eight others are as many as may stay, over all
        // the keys: a restart keeps them too.
        (
            "a run that is over",
            "A as a -> B as b within 10s partition by id|".to_string(),
            8,
            starts(&[0, 1, 2, 3, 4, 5, 6, 7, 8])
                + "@10500ms B { id: 99 }\n"
                + &(100..106).map(|at| a(at, 50)).collect::<String>()
                + &(1..9).map(|id| b(9 + id, id)).collect::<String>(),
            &[1, 2, 3, 4, 5, 6, 7, 8],
            0,
        ),
    ];
    for (what, pattern, cap, lines, ids, dropped) in cases {
        let (pattern, tail) = pattern.split_once('|').unwrap();
        let vpl =
            format!("pattern P = {pattern}\n\nstream Out = P\n    {tail}\n    .emit(id: a.id)\n");
        let (given, losses) = given_at_most(Some(cap), &vpl, &lines, "Out");
        let found: Vec<i64> = given
            .iter()
            .map(|result| {
                let id = result.split("id=").nth(1).unwrap();
                id.split(' ').next().unwrap().parse().unwrap()
            })
            .collect();
        assert_eq!(found, ids, "{what}\n{vpl}");
        assert_eq!(losses.runs_dropped, dropped, "{what}\n{vpl}");
    }
}

/// Live, what a silence completes finds the clocks as they stood before it,
/// up to the instant it completes at: the window it closes, or the absence of
/// a type never read, goes to the run that waits for it, though the pattern
/// has read past that run's end.
#[test]
fn what_a_silence_completes_finds_the_runs_that_wait_for_it() {
    for (gives, lines, pairs) in [
        (
            "stream W = B
    .window(10s)
    .aggregate(id: last(id))
",
            "@5s A { id: 0 }\n@6s B { id: 1 }\n@40s A { id: 2 }\n",
            &["Out id=0 w=1 @15.999999"][..],
        ),
        (
            "pattern Quiet = B as b -> NOT C within 5s

stream W = Quiet
    .select(id: b.id)
",
            "@5s A { id: 0 }\n@6s B { id: 1 }\n@40s A { id: 2 }\n@50s B { id: 3 }\n",
            &["Out id=0 w=1 @11", "Out id=2 w=3 @55"],
        ),
    ] {
        let mut program = compile(&format!(
            "{gives}
stream Out = A as a -> W as w
    .within(30s)
    .emit(id: a.id, w: w.id)
"
        ));
        program.set_idle_grace(Some(Duration::from_mins(1)));
        for event in events(lines) {
            assert!(program.feed(event).unwrap().is_empty());
        }
        let later = Utc::now() + Duration::from_mins(20);
        assert_eq!(shown(&program.tick_at(later).unwrap()), pairs, "{gives}");
    }
}

/// An event with no usable time is placed at the latest one read. It says
/// nothing of how far its type has come: a run that waits for that type stays
/// for what comes at its own time.
#[test]
fn an_event_with_no_usable_time_ends_no_run() {
    let mut program = compile(
        "stream W = B
    .window(2)
    .select(id: id)

stream Out = A as a -> W as w
    .within(30s)
    .emit(id: a.id, w: w.id)
",
    );
    let mut given = Vec::new();
    for (ty, at, id) in [
        ("A", "5", 0),
        ("A", "90", 1),
        ("B", "\"not a time\"", 2),
        ("B", "\"not a time\"", 3),
        ("B", "7", 4),
        ("B", "8", 5),
    ] {
        let at = at
            .parse()
            .map_or(at.to_string(), |at: i64| (at * 1000).to_string());
        let payload = format!("{{\"timestamp\": {at}, \"id\": {id}}}");
        given.extend(shown(&program.feed_json(ty, payload.as_bytes()).unwrap()));
    }
    assert_eq!(given.len(), 2, "{given:?}");
    assert!(given[0].contains("id=1 w=2 @90"), "{given:?}");
    assert_eq!(given[1], "Out id=0 w=4 @7");
}

/// A pattern made of one closure starts a run at an event no other run is
/// for. One that is past its end, kept for the log that lags, holds back no
/// start before what it has taken.
#[test]
fn a_closure_kept_past_its_end_holds_back_no_earlier_start() {
    let vpl = "stream Both = merge(A, B)
    .select(id: id)

pattern P = all Both as x within 12s

stream Out = P
    .emit(id: x.id, n: count(x))
";
    let lines = "@65s A { id: 0 }\n@75s A { id: 1 }\n@79s A { id: 2 }\n@65s B { id: 3 }\n";
    assert_eq!(
        given(vpl, lines, "Out"),
        [
            "65: Out id=0 n=1 @65",
            "75: Out id=1 n=2 @75",
            "79: Out id=2 n=1 @79",
            "65: Out id=3 n=1 @65"
        ]
    );
}

/// A run kept past its end for its step is due at no time: a pass of the
/// streams below its pattern finds nothing to complete there.
#[test]
fn a_run_kept_for_its_step_is_due_at_no_time() {
    let vpl = "stream W = A as a -> all B as b
    .within(3s)
    .longest()
    .select(id: a.id)

pattern P = D as d -> NOT W within 12s

stream Out = P
    .emit(id: d.id)
";
    let lines = "@20s D { id: 9 }\n@36s B { id: 0 }\n@26s A { id: 1 }\n@28s B { id: 2 }\n\
        @60s A { id: 3 }\n@61s B { id: 4 }\n@62s D { id: 5 }\n";
    let found = given(vpl, lines, "Out");
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found[0].ends_with(": Out id=9 @32"), "{found:?}");
}

/// Times on both sides of 1970, where their count of seconds changes sign.
#[test]
fn a_run_across_1970_waits_for_its_step() {
    let vpl = "stream Out = A as a -> B as b
    .within(10s)
    .emit(id: a.id, b: b.id)
";
    let mut input = events("@55s A { id: 0 }\n@80s A { id: 1 }\n@58s B { id: 2 }\n");
    for event in &mut input {
        event.timestamp -= TimeDelta::seconds(60);
    }
    assert_eq!(found(vpl, &input, "Out"), ["Out b=2 id=0 @-2"]);
}

/// Two runs that one late event completes, one kept past its end and the
/// other not: their matches come in the order the runs began, after one
/// restart or several.
#[test]
fn a_kept_run_gives_its_match_in_its_place_after_a_restart() {
    let vpl = "stream Out = A as a -> B as b
    .within(10s)
    .emit(id: a.id, b: b.id)
";
    let lines = "@4s A { id: 0 }\n@5s A { id: 1 }\n@14500ms A { id: 2 }\n@14600ms A { id: 3 }\n\
        @6s B { id: 4 }\n";
    assert_eq!(
        given(vpl, lines, "Out"),
        ["6: Out b=4 id=0 @6", "6: Out b=4 id=1 @6"]
    );
}

/// An event in time order comes after the end of the run before it, and is not
/// for it: a condition it cannot judge counts nothing there.
#[test]
fn an_event_in_time_order_counts_for_no_run_past_its_end() {
    let vpl = "stream Out = A as a -> B where v > 2 as b
    .within(10s)
    .emit(id: a.id)
";
    let lines = "@0s A { id: 0 }\n@100s B { id: 1 }\n@101s B { id: 2 }\n@102s B { id: 3 }\n";
    let (given, losses) = given_at_most(None, vpl, lines, "Out");
    assert!(given.is_empty(), "{given:?}");
    assert_eq!(losses.filters_without_value, 0);
}

/// Two sites send the same types, and what `b` sends comes seven to nine
/// seconds behind what `a` does, more than the `within`.
const LAGGING_SITE: &str = "\
@0s Login { site: \"a\", ok: false }
@1s Login { site: \"a\", ok: true }
@20s Login { site: \"a\", ok: false }
@21s Login { site: \"a\", ok: true }
@12s Login { site: \"b\", ok: false }
@13s Login { site: \"b\", ok: true }
@40s Login { site: \"a\", ok: false }
@41s Login { site: \"a\", ok: true }
@32s Login { site: \"b\", ok: false }
@33s Login { site: \"b\", ok: true }
@60s Login { site: \"a\", ok: false }
";

/// A sequence finds each pair of a site that lags behind the other, whether
/// its steps read the type or a stream of it, and with a `.watermark()` or
/// none.
#[test]
fn a_sequence_waits_longer_for_a_site_that_lags() {
    let rule = |above: &str, ty: &str, held: &str| {
        format!(
            "{above}stream Rule = {ty} as f .where(ok == false) -> {ty} as g .where(g.ok == true)
    .within(5s){held}
    .partition_by(site)
    .emit(site: f.site)
"
        )
    };
    let held = "\n    .watermark(out_of_order: 10s)";
    let programs = [
        rule("", "Login", ""),
        rule("stream Logins = Login\n\n", "Logins", ""),
        rule("stream Logins = Login\n\n", "Logins", held),
        rule(&format!("stream Logins = Login{held}\n\n"), "Logins", ""),
    ];
    for vpl in &programs {
        assert_eq!(
            given(vpl, LAGGING_SITE, "Rule"),
            [
                "1: Rule site=\"a\" @1",
                "21: Rule site=\"a\" @21",
                "13: Rule site=\"b\" @13",
                "41: Rule site=\"a\" @41",
                "33: Rule site=\"b\" @33",
            ],
            "{vpl}"
        );
    }
}

/// The orders of site `b` come eight and six seconds behind those of site
/// `a`. Its first is acknowledged in time; the wait of the other ends once an
/// ack is read past its deadline and those six seconds, and its alert is dated
/// at the deadline.
#[test]
fn an_absence_waits_longer_for_a_site_that_lags() {
    let lines = "@0s Order { site: \"a\", id: 1 }
@1s Ack { site: \"a\", id: 1 }
@20s Order { site: \"a\", id: 2 }
@21s Ack { site: \"a\", id: 2 }
@12s Order { site: \"b\", id: 3 }
@13s Ack { site: \"b\", id: 3 }
@14s Order { site: \"b\", id: 4 }
@24s Order { site: \"a\", id: 5 }
@25s Ack { site: \"a\", id: 5 }
";
    let program = |ty: &str, above: &str| {
        format!(
            "{above}pattern Unacked = {ty} as o -> NOT Ack where id == o.id
    within 5s partition by site

stream Late = Unacked
    .emit(site: o.site, id: o.id)
"
        )
    };
    let more =
        format!("{lines}@40s Order {{ site: \"a\", id: 6 }}\n@41s Ack {{ site: \"a\", id: 6 }}\n");
    for vpl in [
        program("Order", ""),
        program("Placed", "stream Placed = Order.where(id > 0)\n\n"),
    ] {
        assert_eq!(
            given(&vpl, &more, "Late"),
            ["41: Late id=4 site=\"b\" @19"],
            "{vpl}"
        );
        // The end of the input goes by the deadline.
        assert_eq!(
            given(&vpl, lines, "Late"),
            ["end: Late id=4 site=\"b\" @19"],
            "{vpl}"
        );
    }
}

/// A run waits for as long as the latest of its events came late, not its
/// first alone: `x` starts five seconds late, and goes on thirteen late.
#[test]
fn a_run_waits_as_long_as_the_latest_of_its_events_came_late() {
    let vpl = "pattern Quiet = A as a -> B where k == a.k as b -> NOT C where k == a.k within 10s

stream Out = Quiet
    .emit(k: a.k)
";
    let lines = "@100s A { k: \"y\" }
@95s A { k: \"x\" }
@109s B { k: \"y\" }
@96s B { k: \"x\" }
@117s C { k: \"z\" }
";
    let alert = format!("{lines}@119s C {{ k: \"z\" }}\n");
    assert_eq!(
        given(vpl, &alert, "Out"),
        ["117: Out k=\"y\" @110", "119: Out k=\"x\" @105"]
    );
    let cancelled = format!("{lines}@97s C {{ k: \"x\" }}\n@119s C {{ k: \"z\" }}\n");
    assert_eq!(given(vpl, &cancelled, "Out"), ["117: Out k=\"y\" @110"]);
}

/// One host's clock is a day ahead: what the others send finds its runs still.
#[test]
fn an_event_a_day_ahead_ends_no_run_of_the_others() {
    let vpl = "stream Rule = Login as f .where(ok == false) -> Login as g .where(g.ok == true)
    .within(5s)
    .partition_by(host)
    .emit(host: f.host)
";
    let lines = "@0s Login { host: \"h1\", ok: false }
@1s Login { host: \"h1\", ok: true }
@86400s Login { host: \"skewed\", ok: true }
@20s Login { host: \"h1\", ok: false }
@21s Login { host: \"h1\", ok: true }
@30s Login { host: \"h2\", ok: false }
@31s Login { host: \"h2\", ok: true }
";
    assert_eq!(
        given(vpl, lines, "Rule"),
        [
            "1: Rule host=\"h1\" @1",
            "21: Rule host=\"h1\" @21",
            "31: Rule host=\"h2\" @31",
        ]
    );
}

/// A run that a late event starts, and that waits for a step first, comes to
/// its absence by an event in time order: its alert is over as much later, and
/// comes in its place, before what is dated after its deadline.
#[test]
fn an_alert_of_a_run_late_at_a_step_comes_in_its_place() {
    let vpl = "pattern P = A as a -> B where k == a.k as b -> NOT C where k == a.k within 10s

stream Late = P.emit(k: a.k)

stream Win = C.window(5s).aggregate(n: count()).emit(n: n)
";
    let lines = "@20s A { k: 9 }
@12s A { k: 1 }
@14s B { k: 1 }
@21s B { k: 9 }
@21s C { k: 5 }
@30s C { k: 5 }
@31s C { k: 5 }
";
    let late = ["31: Late k=1 @22", "31: Late k=9 @30"];
    assert_eq!(given(vpl, lines, "Late"), late);
    // One event passes the ends of both waits and of the window between them.
    let calls = calls(vpl, &events(&lines.replace("@30s C { k: 5 }\n", "")));
    let of = |result: &String| result.split(' ').next().unwrap().to_string();
    let last: Vec<String> = calls[5].iter().map(of).collect();
    assert_eq!(last, ["Late", "Win", "Late"], "{calls:?}");
}

/// Under `.stnm()`, a failed login that comes late goes on with the attempts it
/// belongs to, though the login of another user has passed their end: it starts
/// no others, so the next ones are found as in time order.
#[test]
fn a_run_of_a_first_closure_takes_what_comes_late_inside_it() {
    let input = events(
        "@0s Failed { user: \"ann\" }
@480s Failed { user: \"ann\" }
@630s Success { user: \"bob\" }
@720s Failed { user: \"ann\" }
@1200s Success { user: \"ann\" }
",
    );
    for by_key in ["", "\n    partition by user"] {
        let vpl = format!(
            "pattern Guess = all Failed as f
    -> Success where user == f.user as s
    within 10m{by_key}

stream Alert = Guess
    .stnm()
    .longest()
    .emit(user: s.user, failures: count(f))
"
        );
        for lag in [0, 156, 400] {
            let input = lagging(&input, &[("Failed", lag)]);
            let alert = ["Alert failures=1 user=\"ann\" @1200"];
            assert_eq!(
                found(&vpl, &input, "Alert"),
                alert,
                "{lag} s behind{by_key}"
            );
        }
    }
}

/// What a `.watermark()` holds back, wherever it is declared, covers as much of
/// the lag of a run's events: the run waits longer only for the rest.
#[test]
fn a_tolerance_covers_as_much_of_the_lag() {
    let lines = "@20s Order { id: 1, ok: true }
@21s Ack { id: 1, ok: true }
@12s Order { id: 2, ok: true }
";
    for (tolerance, still) in [("", 25), ("5s", 25), ("8s", 25), ("30s", 47)] {
        let holds = match tolerance {
            "" => String::new(),
            tolerance => format!(".watermark(out_of_order: {tolerance})"),
        };
        for (above, own) in [(holds.as_str(), ""), ("", holds.as_str())] {
            let vpl = format!(
                "stream Good = Ack{above}.where(ok == true)

pattern Late = Order as o -> NOT Good where id == o.id within 5s

stream Alert = Late{own}.emit(id: o.id)
"
            );
            let past = still + 1;
            let acks = format!(
                "@{still}s Ack {{ id: 9, ok: true }}\n@{past}s Ack {{ id: 9, ok: true }}\n"
            );
            let alert = format!("{past}: Alert id=2 @17");
            assert_eq!(
                given(&vpl, &format!("{lines}{acks}"), "Alert"),
                [alert],
                "{vpl}"
            );
        }
    }
}

/// The lag of an event is counted from the latest event of its type that has been
/// read. Site b is ten minutes behind here, and the others' orders come less often
/// than that: its order shows no lag, and its wait ends before its `Ack` is read.
/// A tolerance of ten minutes covers it.
#[test]
fn a_lag_is_counted_from_the_latest_event_read_of_its_type() {
    let lines = "@0s Order { site: \"a\" }
@240s Ack { site: \"a\" }
@300s Order { site: \"b\" }
@1260s Ack { site: \"a\" }
@900s Ack { site: \"b\" }
";
    let rule = |clause: &str| {
        format!(
            "pattern Unacked = Order as o -> NOT Ack within 15m partition by site

stream Late = Unacked{clause}.emit(site: o.site)
"
        )
    };
    assert_eq!(
        given(&rule(""), lines, "Late"),
        ["1260: Late site=\"b\" @1200"]
    );
    let covered = rule(".watermark(out_of_order: 10m)");
    assert!(given(&covered, lines, "Late").is_empty());
    // One that another site sends as it is read shows its lag whole.
    let shown = "@900s Order { site: \"c\" }\n@900s Ack { site: \"c\" }\n@300s Order";
    let often = lines.replace("@300s Order", shown);
    assert!(given(&rule(""), &often, "Late").is_empty());
}

/// The lines of events written `b.B@102s=5`: a `B` of site `b` stamped 102 s,
/// whose `n` is 5, or 0 where none is given.
fn of_sites(script: &str) -> String {
    let line = |word: &str| {
        let (site, rest) = word.split_once('.').unwrap();
        let (ty, rest) = rest.split_once('@').unwrap();
        let (at, n) = rest.split_once('=').unwrap_or((rest, "0"));
        format!("@{at} {ty} {{ site: \"{site}\", n: {n} }}\n")
    };
    script.split_whitespace().map(line).collect()
}

/// What `script` ([`of_sites`]) gives of site `b` in the stream `Out`.
fn of_site_b(vpl: &str, script: &str) -> Vec<String> {
    let mut found = given(vpl, &of_sites(script), "Out");
    found.retain(|result| result.contains(" site=\"b\" "));
    found
}

/// Of the events that a run holds, the one furthest behind decides, wherever the
/// run took it. One event of site `b` comes 8 s behind another of its type here;
/// the others come in time. Its match comes once the clocks it waits for have
/// passed the deadline by those 8 s.
#[test]
fn an_event_that_comes_late_counts_wherever_a_run_takes_it() {
    let longest = ".longest()";
    let twenty_four = (0..24).map(|i| format!("b.B@{}ms ", 101_000 + 10 * i));
    let past_the_listed = format!(
        "b.A@100s {}z.B@110s b.B@102s",
        twenty_four.collect::<String>()
    );
    // The steps, the clause after them, the `within`, the events, the types
    // whose clocks complete the match, and its deadline.
    let rows = [
        (
            "A as a -> NOT C",
            "",
            10,
            "z.C@100s z.A@108s b.A@100s",
            "C",
            110,
        ),
        (
            "A as a -> B as b -> NOT C",
            "",
            10,
            "z.C@100s b.A@100s z.B@110s b.B@102s",
            "C",
            110,
        ),
        // A closure: its second event, and one past the twenty it lists.
        (
            "A as a -> all B as b -> NOT C",
            longest,
            10,
            "z.C@100s b.A@100s b.B@101s z.B@110s b.B@102s",
            "B C",
            110,
        ),
        (
            "A as a -> all B as b",
            longest,
            10,
            "b.A@100s b.B@101s z.B@110s b.B@102s",
            "B",
            110,
        ),
        (
            "A as a -> all B as b",
            longest,
            10,
            &past_the_listed,
            "B",
            110,
        ),
        (
            "all A as x -> B as a -> NOT C",
            longest,
            10,
            "z.C@100s b.A@100s z.A@110s b.A@102s b.B@103s",
            "C",
            110,
        ),
        // A trend: its second point, then its base, which moves to a late event.
        (
            "A as a -> all B.increasing(n) as b",
            "",
            10,
            "b.A@100s b.B@101s=1 z.B@110s b.B@102s=2",
            "B",
            110,
        ),
        (
            "A as a -> all B.increasing(n) as b",
            "",
            10,
            "b.A@100s z.A@117s b.A@109s b.B@110s=1 b.B@111s=2",
            "B",
            119,
        ),
        (
            "E as e -> A as a -> all B.increasing(n) as b",
            "",
            20,
            "b.E@100s b.A@101s z.A@117s b.A@109s b.B@110s=1 b.B@111s=2",
            "B",
            120,
        ),
        // An `and`: the operand that waits for the other, the one that completes
        // it, one that waits to be read against `b`, and the first event.
        (
            "A as a -> (B as b and C as c) -> NOT D",
            "",
            10,
            "z.D@100s b.A@100s z.B@110s b.B@102s z.C@103s b.C@103s",
            "D",
            110,
        ),
        (
            "A as a -> (B as b and C as c) -> NOT D",
            "",
            10,
            "z.D@100s b.A@100s b.C@101s z.B@110s b.B@102s",
            "D",
            110,
        ),
        (
            "A as a -> (B as b and C where n > b.n as c) -> NOT D",
            "",
            10,
            "z.D@100s b.A@100s z.C@110s b.C@102s=5 b.B@103s=1",
            "D",
            110,
        ),
        (
            "(A as a and B as b) -> NOT C",
            "",
            10,
            "z.C@100s z.A@108s b.A@100s b.B@101s",
            "C",
            110,
        ),
        (
            "A as a -> (B as b or C as b) -> NOT D",
            "",
            10,
            "z.D@100s b.A@100s z.B@110s b.B@102s",
            "D",
            110,
        ),
    ];
    for (steps, clause, within, read, clocks, deadline) in rows {
        let vpl = format!(
            "pattern P = {steps} within {within}s partition by site

stream Out = P{clause}.emit(site: a.site)
"
        );
        let end = deadline + 8;
        let mut read = read.to_string();
        for at in [deadline + 1, end, end + 1] {
            for ty in clocks.split(' ') {
                read += &format!(" z.{ty}@{at}s");
            }
        }
        let mut found = of_site_b(&vpl, &read);
        // A closure that starts the pattern starts a run at each of its events.
        found.retain(|result| result.ends_with(&format!(" @{deadline}")));
        let wanted = format!("{}: Out site=\"b\" @{deadline}", end + 1);
        assert_eq!(found, [wanted], "{vpl}{read}");
    }
}

/// A run that started 8 s late waits for its step until the clock of that step
/// has passed its deadline by as much, that instant included, in a pattern that
/// ends with an absence as in another. An event that a stream on the way keeps
/// from the pattern ends no run: the pattern has read nothing past the deadline.
#[test]
fn a_run_late_at_a_step_is_over_once_its_pattern_has_read_past_its_end() {
    let hot = "stream Hot = B.where(n > 5).emit(site: site, n: n)\n\n";
    for absence in ["", " -> NOT C where site == a.site"] {
        for (above, ty) in [("", "B"), (hot, "Hot")] {
            let vpl = format!(
                "{above}pattern P = A as a -> {ty} where site == a.site as b{absence} within 10s

stream Out = P.emit(site: a.site)
"
            );
            for clock in [111, 118, 119] {
                let read = format!(
                    "z.B@100s=9 z.C@100s z.A@108s b.A@100s z.B@{clock}s b.B@109s=9 z.C@200s"
                );
                let taken = clock <= 118 || !above.is_empty();
                let found = of_site_b(&vpl, &read);
                assert_eq!(found.len(), usize::from(taken), "{vpl}{read}\n{found:?}");
            }
        }
    }
}

/// Of the tolerances on the types that a run waits for, the least covers its lag,
/// so a `.watermark()` on one of two covers none of it. The `A` of site `b` comes
/// 20 s late here: what lags less than that is still for its run.
#[test]
fn the_least_of_the_tolerances_covers_a_lag() {
    let held = ".watermark(out_of_order: 30s)";
    let start = "z.B@100s z.C@100s z.A@120s b.A@100s";
    let rows = [
        (held, "", "b.B@101s z.C@118s b.C@105s z.C@200s", None),
        (held, "", "b.B@101s z.C@118s z.C@130s z.C@131s", Some(131)),
        ("", held, "z.B@118s b.B@105s z.C@160s z.C@161s", Some(161)),
        (held, held, "z.B@118s b.B@105s z.C@140s z.C@141s", Some(141)),
    ];
    for (on_b, on_c, read, alert) in rows {
        let vpl = format!(
            "stream Bs = B{on_b}

stream Cs = C{on_c}

pattern P = A as a -> Bs where site == a.site as b -> NOT Cs where site == a.site within 10s

stream Out = P.emit(site: a.site)
"
        );
        let alert = alert.map(|at| format!("{at}: Out site=\"b\" @110"));
        let found = of_site_b(&vpl, &format!("{start} {read}"));
        assert_eq!(found, Vec::from_iter(alert), "{vpl}{read}");
    }
}

/// An event that a count window lets go on comes late by the latest time among
/// those that it let go on, whichever event it is that lets this one go; so it
/// does in a stream that takes turns.
#[test]
fn what_a_count_window_lets_go_on_comes_late_by_what_it_gave() {
    let threes = "stream Threes = A.window(3)\n\n";
    let at_once = format!(
        "{threes}stream Out = Threes as a -> C where site == a.site as c
    .within(10s)
    .emit(site: a.site)
"
    );
    let in_turn = format!(
        "{threes}stream Seen = Door.window(5s).aggregate(k: count()).emit(k: k)

stream Out = Seen as s -> Threes where n > 0 as a -> C where site == a.site as c
    .within(10s)
    .emit(site: a.site)
"
    );
    // The events, when the `C` of site `b` is stamped, and the last time to
    // which the clock of the `C`s leaves its run open.
    let rows = [
        // 14 s behind the last of the window before.
        (
            &at_once,
            "z.A@100s z.A@105s z.A@120s b.A@106s z.A@130s z.A@131s",
            116,
            130,
        ),
        // In time, though the event that lets it go comes late.
        (
            &at_once,
            "z.A@100s z.A@105s z.A@120s b.A@121s z.A@125s z.A@117s",
            131,
            131,
        ),
        // 10 s behind another of its own window.
        (&at_once, "z.A@100s z.A@120s b.A@110s", 120, 130),
        // 7 s behind, in a run that a window of the doors started at 105 s.
        (
            &in_turn,
            "z.Door@100s z.A@100s z.A@105s z.A@113s z.Door@101s z.Door@108s b.A@106s=1
             z.A@114s z.A@114s z.Door@125s",
            110,
            121,
        ),
    ];
    for (vpl, read, at, last) in rows {
        for clock in [last, last + 1] {
            let read =
                format!("z.C@100s {read} z.C@{clock}s b.C@{at}s z.Door@200s z.C@200s z.A@200s");
            let found = of_site_b(vpl, &read);
            assert_eq!(
                found.len(),
                usize::from(clock == last),
                "{vpl}{read}\n{found:?}"
            );
        }
    }
}

/// An event that waits for its turn in a stream keeps how late it came, in a
/// snapshot too: the `Door` of site `b` waits there for what the window over the
/// badges can still give before it.
#[test]
fn an_event_in_its_turn_keeps_how_late_it_came() {
    let vpl = "stream Seen = Badge.window(5s).aggregate(site: last(site)).emit(site: site)

pattern Alone = Door as d -> NOT Seen where site == d.site within 10s partition by site

stream Out = Alone.emit(site: d.site)
";
    let start = "z.Badge@100s a.Door@120s b.Door@112s";
    let mut program = compile(vpl);
    program.feed_batch(events(&of_sites(start))).unwrap();
    let saved: EngineCheckpoint = codec::deserialize(&program.snapshot().unwrap()).unwrap();
    let saved = serde_json::to_value(&saved).unwrap();
    assert_eq!(saved["waiting"].to_string().matches("late_ns").count(), 1);

    let badges = (104..140).step_by(2).map(|at| format!(" z.Badge@{at}s"));
    let lines = of_sites(&format!("{start}{}", badges.collect::<String>()));
    assert_eq!(
        given(vpl, &lines, "Out"),
        ["132: Out site=\"b\" @122", "132: Out site=\"a\" @130"]
    );
}

/// Three keys send half a `within`, three and a hundred behind a fourth, whose
/// own acks come one `within` behind its orders. What time completes is what it
/// is with every event in time.
#[test]
fn a_key_that_lags_alike_loses_nothing_to_a_clock_that_lags_too() {
    let absence = |by: &str| {
        format!(
            "pattern P = A as a -> NOT B where k == a.k within 60s{by}

stream Out = P.emit(k: a.k, a: a.n)
"
        )
    };
    let closure = |by: &str| {
        format!(
            "stream Out = A as a -> all B where k == a.k as b
    .within(60s)
    .longest(){by}
    .emit(k: a.k, a: a.n, bs: count(b))
"
        )
    };
    let forms = [
        absence(""),
        absence(" partition by k"),
        closure(""),
        closure("\n    .partition_by(k)"),
    ];
    let of_the_keys = three_logs(3374, 40);
    let last = of_the_keys.last().unwrap().timestamp.timestamp() + 100;
    // The clocks go on while a key sends, on time or 6000 s behind.
    let beats = |ty: &str| {
        let beats = (0..last).step_by(30).chain((5970..6000 + last).step_by(30));
        let beats = beats.map(|at| format!("@{at}s {ty} {{ k: 9, n: 0, ok: false }}\n"));
        events(&beats.collect::<String>())
    };
    let beats = [beats("A"), beats("B")].concat();
    // How late each key comes, and the acks of the one that beats.
    let coming = |lags: [i64; 3], acks: i64| {
        let comes = |event: &Event| {
            let lag = match event.get_int("k").unwrap() {
                9 if *event.event_type == *"B" => acks,
                key => lags.get(key as usize).copied().unwrap_or(0),
            };
            event.timestamp + TimeDelta::seconds(lag)
        };
        let mut input: Vec<Event> = beats.iter().chain(&of_the_keys).cloned().collect();
        input.retain(|event| *event.event_type != *"C");
        input.sort_by_key(comes);
        input
    };
    for form in &forms {
        let vpl = format!("{THREE_LOGS}\n{form}");
        let found = |input: &[Event]| {
            let mut found = calls(&vpl, input).concat();
            found.retain(|result| result.starts_with("Out ") && !result.contains(" k=9 "));
            found.sort();
            found
        };
        let in_time = found(&coming([0; 3], 0));
        assert!(in_time.len() > 5, "{form}: {in_time:?}");
        for lags in [[30, 180, 6000], [6000, 30, 180]] {
            assert_eq!(found(&coming(lags, 60)), in_time, "{lags:?}\n{form}");
        }
    }
}

/// What cancels a wait can come from the input event that starts it, by
/// another way: it does so for one that comes late too. And what a window
/// gives comes behind nothing: a wait it starts behind the clock of what can
/// cancel it is over in the same call.
#[test]
fn what_an_event_starts_late_and_what_a_window_starts() {
    let vpl = "event B:
    k: str

event C:
    k: str

stream BC = merge(C, B).emit(k: k)

pattern P = B as x -> NOT BC where k == x.k within 2s

stream Out = P.emit(k: x.k)
";
    let lines = "@100s C { k: \"c\" }
@100s B { k: \"j\" }
@50s B { k: \"k\" }
@200s C { k: \"c\" }
@200s B { k: \"z\" }
";
    assert!(given(vpl, lines, "Out").is_empty());

    let vpl = "stream Busy = Door
    .window(10s)
    .aggregate(site: last(site), n: count())
    .having(n >= 2)
    .emit(site: site, n: n)

pattern Alone = Busy as b -> NOT Guard where site == b.site within 5s

stream Alert = Alone.emit(site: b.site, n: b.n)
";
    let lines = "@1s Door { site: \"a\" }
@2s Guard { site: \"z\" }
@4s Door { site: \"a\" }
@3600s Guard { site: \"z\" }
@3601s Door { site: \"a\" }
@3603s Guard { site: \"z\" }
";
    assert_eq!(
        given(vpl, lines, "Alert"),
        ["3601: Alert n=2 site=\"a\" @15.999999"]
    );
}

/// At the cap, a wait whose deadline the clock has passed gives its alert
/// then, the earliest deadline first, and counts; no run is lost.
#[test]
fn at_the_cap_a_wait_past_its_deadline_gives_its_alert() {
    let vpl = "pattern Unacked = Order as o -> NOT Ack where id == o.id within 5s

stream Late = Unacked.emit(id: o.id)
";
    let counted = |losses: &LossCounters| {
        (
            losses.late_runs_cut,
            losses.runs_dropped + losses.runs_evicted,
        )
    };
    let lines = "@1000s Ack { id: 99 }
@2000s Order { id: 0 }
@10s Order { id: 1 }
@20s Order { id: 2 }
@30s Order { id: 3 }
@31s Ack { id: 3 }
@40s Order { id: 4 }
@2006s Ack { id: 0 }
";
    let (alerts, losses) = given_at_most(None, vpl, lines, "Late");
    let later = ["1: Late id=1 @15", "1: Late id=2 @25", "1: Late id=4 @45"];
    let later = later.map(|alert| alert.replacen("1:", "2006:", 1));
    assert_eq!(alerts[..3], later);
    assert_eq!(alerts[3..], ["2006: Late id=0 @2005"]);
    assert_eq!(counted(&losses), (0, 0));

    let (alerts, losses) = given_at_most(Some(2), vpl, lines, "Late");
    assert_eq!(
        alerts,
        [
            "20: Late id=1 @15",
            "30: Late id=2 @25",
            "2006: Late id=4 @45",
            "2006: Late id=0 @2005",
        ]
    );
    assert_eq!(counted(&losses), (2, 0));

    // Here an `Ack` passes the deadline of the one that waits on.
    let lines = "@0s Ack { id: 99 }
@10s Order { id: 1 }
@3s Order { id: 2 }
@9s Ack { id: 99 }
@11s Order { id: 3 }
@30s Ack { id: 99 }
";
    let (alerts, losses) = given_at_most(Some(2), vpl, lines, "Late");
    let wanted = ["11: Late id=2 @8", "30: Late id=1 @15", "30: Late id=3 @16"];
    assert_eq!(alerts, wanted);
    assert_eq!(counted(&losses), (1, 0));
    // None passes one here: the waits stay, and the order finds no room.
    let none_passed = lines.replace("@9s Ack { id: 99 }\n", "");
    let (alerts, losses) = given_at_most(Some(2), vpl, &none_passed, "Late");
    assert_eq!(alerts, ["30: Late id=2 @8", "30: Late id=1 @15"]);
    assert_eq!(counted(&losses), (0, 1));

    // An eighth of the maximum leaves at a time, in the order of the deadlines.
    let latest_first = (25..41).rev();
    let orders = latest_first.map(|id| format!("@{id}s Order {{ id: {id} }}\n"));
    let lines = format!(
        "@100s Order {{ id: 99 }}\n@100s Ack {{ id: 99 }}\n{}@100s Order {{ id: 98 }}\n",
        orders.collect::<String>()
    );
    let (alerts, losses) = given_at_most(Some(16), vpl, &lines, "Late");
    let at_the_end = (27..41).map(|id| format!("end: Late id={id} @{}", id + 5));
    let mut wanted = vec!["100: Late id=25 @30".into(), "100: Late id=26 @31".into()];
    wanted.extend(at_the_end);
    assert_eq!(alerts, wanted);
    assert_eq!(counted(&losses), (2, 0));

    // A wait goes before the runs that wait for a step: order 3 is still paid.
    let vpl =
        "pattern Unacked = Order as o -> Pay where id == o.id as p -> NOT Ack where id == o.id
    within 10s

stream Late = Unacked.emit(id: o.id)
";
    let lines = "@50s Ack { id: 99 }
@100s Order { id: 1 }
@30s Order { id: 2 }
@31s Pay { id: 2 }
@60s Order { id: 3 }
@101s Order { id: 4 }
@61s Pay { id: 3 }
@200s Ack { id: 99 }
";
    let (alerts, losses) = given_at_most(Some(3), vpl, lines, "Late");
    assert_eq!(alerts, ["101: Late id=2 @40", "200: Late id=3 @70"]);
    assert_eq!(counted(&losses), (1, 0));
}

/// The matches that the clock has passed the deadline of, and that wait on for a source
/// that lags, are among the open runs: at the maximum, the first by its deadline ends
/// before what could still forbid it has come. It counts.
#[test]
fn a_wait_that_ends_for_its_place_counts() {
    let rule = |steps: &str, clause: &str| {
        format!("pattern P = {steps} within 10s\n\nstream Late = P{clause}\n    .emit(id: a.id)\n")
    };
    // The third start needs the place of the first, whose `C` comes next.
    let absence = rule("A as a -> NOT C", "");
    let lines = "@100s C { id: 99 }
@100s A { id: 99 }
@4500ms A { id: 1 }
@4600ms A { id: 2 }
@5s C { id: 0 }
";
    let (alerts, losses) = given_at_most(Some(2), &absence, lines, "Late");
    assert_eq!(alerts, ["4.6: Late id=1 @14.5"]);
    assert_eq!((losses.late_runs_cut, losses.runs_dropped), (1, 0));
    let (alerts, losses) = given_at_most(Some(3), &absence, lines, "Late");
    assert!(alerts.is_empty(), "{alerts:?}");
    assert_eq!(losses, LossCounters::default());

    // A closure ends without what it had still to take.
    for clause in [".longest()", ".subsets()"] {
        let closure = rule("A as a -> all B as b", &format!("\n    {clause}"));
        let lines = "@100s B { id: 99 }
@100s A { id: 99 }
@4500ms A { id: 1 }
@4550ms B { id: 1 }
@4600ms A { id: 2 }
@5s B { id: 2 }
";
        let (matches, losses) = given_at_most(Some(2), &closure, lines, "Late");
        assert_eq!(matches[0], "4.6: Late id=1 @14.5", "{clause}");
        assert_eq!(
            (losses.late_runs_cut, losses.runs_dropped),
            (1, 0),
            "{clause}"
        );
        let (_, losses) = given_at_most(Some(3), &closure, lines, "Late");
        assert_eq!(
            (losses.late_runs_cut, losses.runs_dropped),
            (0, 0),
            "{clause}"
        );
    }
}

/// At the cap, a run that waits for a step past its deadline gives its place. One
/// that only the lag of its events kept open could still have given its match, and
/// is counted; one whose step has no more to come is not. So it is over the runs
/// of one pattern as over those of all its keys.
#[test]
fn a_late_run_that_gives_its_place_for_want_of_room_is_counted() {
    let rule = |steps: &str, by: &str| {
        format!(
            "pattern P = Order as o -> Pay where id == o.id as p{steps} within 10s{by}

stream Paid = P.emit(id: o.id)
"
        )
    };
    let rules = [
        rule("", ""),
        rule("", " partition by id"),
        rule(" -> NOT Ack where id == o.id", ""),
    ];
    let mut before = "@1000s Order { id: 99 }
@1000s Pay { id: 99 }
@1000s Ack { id: 99 }
"
    .to_string();
    for id in 1..=4 {
        before += &format!("@{id}0s Order {{ id: {id} }}\n");
    }
    let fifth = "@50s Order { id: 5 }\n";
    let mut paid_and_silent = String::new();
    for id in 1..=5 {
        paid_and_silent += &format!("@{id}5s Pay {{ id: {id} }}\n");
    }
    paid_and_silent += "@2000s Ack { id: 98 }\n";
    for vpl in &rules {
        let of_the_five = |lines: &str| {
            let (found, losses) = given_at_most(Some(4), vpl, lines, "Paid");
            let ids = found.iter().map(|result| result.split(' ').nth(2).unwrap());
            let ids: Vec<String> = ids.map(str::to_string).collect();
            let ids: Vec<String> = ids.into_iter().filter(|id| id != "id=99").collect();
            (ids, losses.runs_dropped)
        };
        // The first to end leaves its place to the fifth order.
        let four_left = ["id=2", "id=3", "id=4", "id=5"].map(str::to_string);
        let lines = format!("{before}{fifth}{paid_and_silent}");
        assert_eq!(of_the_five(&lines), (four_left.to_vec(), 1), "{vpl}");
        // Here payments past the end of the four have been read before it.
        let over = format!("{before}@1500s Pay {{ id: 98 }}\n{fifth}{paid_and_silent}");
        assert_eq!(of_the_five(&over), (Vec::new(), 0), "{vpl}");
    }
}

/// With a key of its own for each order, as many waits stay past their deadline
/// over all the keys as the maximum of open runs: the others give their match, the
/// earliest deadline first, and count. A run that waits for a step gives none.
#[test]
fn over_all_the_keys_as_many_waits_stay_past_their_deadline_as_the_maximum() {
    let rule = |steps: &str, clause: &str| {
        format!(
            "pattern P = {steps} within 10s partition by id

stream Late = P{clause}
    .emit(id: o.id)
"
        )
    };
    let absence = rule("Order as o -> NOT Ack", "");
    let (day, hour) = ("@86400s Order { id: 99 }\n", "@3600s Order { id: 99 }\n");
    // The orders of an hour are behind one stamped a day ahead: one in four is
    // acknowledged, and each `Ack` passes the deadlines of those before it.
    let mut ahead = day.to_string();
    for id in 0..16 {
        ahead += &format!("@{}s Order {{ id: {id} }}\n", 5 * id);
        if id % 4 == 0 {
            ahead += &format!("@{}s Ack {{ id: {id} }}\n", 5 * id + 3);
        }
    }
    ahead += "@200s Ack { id: 98 }\n";
    let past_an_order_ahead = vec![
        "43: Late id=1 @15",
        "63: Late id=2 @20",
        "63: Late id=3 @25",
        "63: Late id=5 @35",
        "200: Late id=6 @40",
        "200: Late id=7 @45",
        "200: Late id=9 @55",
        "200: Late id=10 @60",
        "end: Late id=11 @65",
        "end: Late id=13 @75",
        "end: Late id=14 @80",
        "end: Late id=15 @85",
    ];

    // The orders of a site an hour behind another, one in two acknowledged: none
    // of these gives an alert.
    let mut behind = format!("{hour}@3601s Ack {{ id: 99 }}\n");
    for id in 0..12 {
        behind += &format!("@{}s Order {{ id: {id} }}\n", 10 * id);
        if id % 2 == 1 {
            behind += &format!("@{}s Ack {{ id: {id} }}\n", 10 * id + 3);
        }
    }
    let of_a_site_behind = vec![
        "70: Late id=0 @10",
        "90: Late id=2 @30",
        "110: Late id=4 @50",
        "end: Late id=6 @70",
        "end: Late id=8 @90",
        "end: Late id=10 @110",
    ];

    // One order in two is paid: four of the eight others give up their place,
    // where a `Pay` could still have come.
    let mut paid = day.to_string();
    for id in 0..16 {
        paid += &format!("@{}s Order {{ id: {id} }}\n", 5 * id);
        if id % 2 == 1 {
            paid += &format!("@{}s Pay {{ id: {id} }}\n", 5 * id + 1);
        }
    }
    paid += "@200s Ack { id: 98 }\n";
    let of_those_paid = vec![
        "200: Late id=1 @15",
        "200: Late id=3 @25",
        "200: Late id=5 @35",
        "200: Late id=7 @45",
        "end: Late id=9 @55",
        "end: Late id=11 @65",
        "end: Late id=13 @75",
        "end: Late id=15 @85",
    ];

    let mut read = format!("{hour}@3601s Reading {{ id: 99 }}\n");
    for id in 0..6 {
        read += &format!(
            "@{0}0s Order {{ id: {id} }}\n@{0}1s Reading {{ id: {id} }}\n",
            id
        );
    }
    let of_a_closure = vec![
        "41: Late id=0 @10",
        "51: Late id=1 @20",
        "end: Late id=2 @30",
        "end: Late id=3 @40",
        "end: Late id=4 @50",
        "end: Late id=5 @60",
    ];

    // The alerts that come before the end, and the runs that wait for a step.
    let rows = [
        (absence.clone(), ahead, past_an_order_ahead, (8, 0)),
        (absence, behind, of_a_site_behind, (3, 0)),
        (
            rule("Order as o -> Pay as p -> NOT Ack", ""),
            paid,
            of_those_paid,
            (4, 4),
        ),
        (
            rule("Order as o -> all Reading as r", "\n    .longest()"),
            read,
            of_a_closure,
            (2, 0),
        ),
    ];
    for (vpl, lines, wanted, lost) in rows {
        let (given, losses) = given_at_most(Some(4), &vpl, &lines, "Late");
        assert_eq!(given, wanted, "{vpl}");
        let counted = (losses.late_runs_cut, losses.runs_dropped);
        assert_eq!((counted, losses.runs_evicted), (lost, 0), "{vpl}");
    }
}

/// A rule that time ends, by an absence or a closure, events for it of which some come
/// far behind others of their type, and a small maximum of open runs.
fn a_rule_that_time_ends(rng: &mut Rng) -> (String, Vec<Event>, usize) {
    let by_step = [
        ("", ""),
        (" -> B as b", ", b: b.id"),
        (" -> B where k == a.k as b", ", b: b.id"),
        (" -> each B as b", ", b: b.id"),
        (" -> (B as b and C as c)", ", b: b.id, c: c.id"),
        (" -> (B as b or C as c)", ""),
        (" -> (B as b or (C as c -> A as d))", ""),
    ];
    let of_a_closure = ", n: count(z), from: first(z).id, to: last(z).id";
    let ends = [
        (" -> NOT C", "", ""),
        (" -> NOT A where k == a.k", "", ""),
        (" -> NOT C where k == a.k", "", ""),
        (" -> all B as z", "\n    .longest()", of_a_closure),
        (
            " -> all A where k == a.k as z",
            "\n    .longest()",
            of_a_closure,
        ),
        (
            " -> all A where k == a.k as z",
            "\n    .subsets()",
            of_a_closure,
        ),
    ];
    let (step, of_the_step) = rng.one_of(&by_step);
    let (end, clause, of_the_end) = rng.one_of(&ends);
    let by = rng.one_of(&["", "", "", " partition by k"]);
    let takes = match rng.below(4) {
        0 if !step.contains("each") => "\n    .stnm()",
        _ => "",
    };
    let waits = rng.one_of(&["", "", "", "\n    .watermark(out_of_order: 3s)"]);
    let vpl = format!(
        "pattern P = A as a{step}{end} within 10s{by}

stream Out = P{takes}{clause}{waits}
    .emit(a: a.id{of_the_step}{of_the_end})
"
    );
    // Each key sends as far behind as it does, each event of it in its turn.
    let lags = [0, rng.below(60), rng.below(20)];
    let mut at = 0;
    let mut coming: Vec<(u64, String)> = (0..10 + rng.below(14))
        .map(|id| {
            at += rng.below(5);
            let (ty, k) = (rng.one_of(&["A", "A", "B", "C"]), rng.below(3));
            let line = format!("@{at}s {ty} {{ id: {id}, k: {k} }}\n");
            (at + lags[k as usize], line)
        })
        .collect();
    coming.sort_by_key(|(comes, _)| *comes);
    let lines: String = coming.into_iter().map(|(_, line)| line).collect();
    (vpl, events(&lines), 2 + rng.below(5) as usize)
}

/// At the maximum of open runs, whatever a pattern that time ends gives at another event
/// than without one counts, and so does what it does not give. One that is restarted at
/// each event does not know which runs have made room before, and counts what it gives.
#[test]
fn at_the_maximum_a_pattern_that_time_ends_counts_what_it_changes() {
    let mut rng = Rng(0xB0_0D);
    let cases = 300;
    let (mut counted, mut wrong) = ([0; 2], Vec::new());
    for case in 0..cases {
        let (vpl, input, most) = a_rule_that_time_ends(&mut rng);
        let load = |most: usize| {
            let mut program = compile(&vpl);
            program.set_max_runs(most);
            program
        };
        let call = |program: &mut Program, at: usize| {
            let given = match input.get(at) {
                Some(event) => program.feed(event.clone()),
                None => program.end_of_input(),
            };
            shown(&given.unwrap())
        };
        let mut free = load(10_000);
        let wanted: Vec<_> = (0..=input.len()).map(|at| call(&mut free, at)).collect();
        for (restarted, counted) in [false, true].into_iter().zip(&mut counted) {
            // Two that take turns, each from the snapshot of the other.
            let mut programs = [load(most), load(most)];
            for (at, wanted) in wanted.iter().enumerate() {
                if restarted && at > 0 {
                    let snapshot = programs[0].snapshot().unwrap();
                    programs.swap(0, 1);
                    programs[0].restore(&snapshot).unwrap();
                }
                let given = call(&mut programs[0], at);
                let [one, other] = programs.each_ref().map(Program::losses);
                let losses = one.zip_with(other, u64::saturating_add);
                if losses.late_runs_cut + losses.runs_dropped > 0 {
                    *counted += 1;
                    break;
                }
                if &given == wanted {
                    continue;
                }
                let is_missing = given.iter().all(|result| wanted.contains(result));
                if !(restarted && is_missing) {
                    let read = input.iter().map(|event| format!("{event:?}\n"));
                    wrong.push(format!(
                        "case {case}, {most} runs at the most, restarted: {restarted}, call {at}: \
                         {given:?} for {wanted:?}\n{vpl}\n{}",
                        read.collect::<String>()
                    ));
                }
                break;
            }
        }
    }
    let first = wrong.first();
    assert!(
        first.is_none(),
        "{} of {}: {}",
        wrong.len(),
        2 * cases,
        first.unwrap()
    );
    // The maximum was met often enough, and as often not.
    let often = cases / 5..cases * 4 / 5;
    assert!(counted.iter().all(|n| often.contains(n)), "{counted:?}");
}

/// A window waits for an alert that comes late, in the stream of the pattern as
/// in one below: it gives what it gives of the same events in time order, and
/// none is late for it.
#[test]
fn a_window_waits_for_an_alert_that_comes_late() {
    let absence = "Order as o -> NOT Ack where site == o.site";
    let closure = "Order as o -> all Ack where site == o.site as a";
    let rows = [
        (absence, "", ""),
        (absence, " partition by site", ""),
        (closure, "", "\n    .longest()"),
        (closure, " partition by site", "\n    .longest()"),
        (
            "Order as o -> all Ack.increasing(n) as a",
            " partition by site",
            "",
        ),
    ];
    let windows = [
        ".window(1s)",
        ".window(2s, sliding: 1s)",
        ".window(session: 1s)",
        ".watermark(out_of_order: 1s)\n    .window(1s)",
        ".partition_by(site)\n    .window(1s)",
        ".partition_by(site)\n    .window(2s, sliding: 1s)",
        ".partition_by(site)\n    .window(session: 1s)",
    ];
    // Site b's events come 3 s behind those of the others. Its match is due at
    // 22 s, and its `Ack` is for a closure.
    let read = |acked: bool| {
        let acked = if acked {
            "@18s Ack { site: \"b\", n: 1 }"
        } else {
            ""
        };
        events(&format!(
            "@20s Order {{ site: \"a\" }}
@20s Ack {{ site: \"a\", n: 1 }}
@17s Order {{ site: \"b\" }}
{acked}
@24s Order {{ site: \"a\" }}
@24s Ack {{ site: \"a\", n: 1 }}
@40s Order {{ site: \"a\" }}
@40s Ack {{ site: \"a\", n: 1 }}
"
        ))
    };
    for (steps, by, clause) in rows {
        let input = read(steps != absence);
        let mut in_time = input.clone();
        in_time.sort_by_key(|event| event.timestamp);
        for window in windows {
            let pattern = format!("pattern P = {steps} within 5s{by}\n");
            let count = format!("    {window}\n    .aggregate(n: count())\n    .emit(n: n)\n");
            let own = format!("stream Seen = P{clause}\n    .select(site: o.site)\n{count}");
            let below = format!(
                "stream Late = P{clause}\n    .emit(site: o.site)\n\nstream Seen = Late\n{count}"
            );
            for streams in [own, below] {
                let vpl = format!("{pattern}\n{streams}");
                let wanted = found(&vpl, &in_time, "Seen");
                assert!(!wanted.is_empty(), "{vpl}");
                assert_eq!(found(&vpl, &input, "Seen"), wanted, "{vpl}");
                let (_, losses) = calls_at_most(None, &vpl, &input);
                assert_eq!(losses.late_events, 0, "{vpl}");
            }
        }
    }
}

/// The window that a late wait holds back closes with the event that ends the
/// wait, however it ends it, in the stream of the pattern as in one below.
#[test]
fn a_window_goes_on_with_the_event_that_ends_a_late_wait() {
    // Site c's alert opens the window of 21.5 s, which ends at 31.5 s. Site b's
    // order comes 9.5 s behind: it is due at 28.5 s, once `Ack` is past 38 s.
    let before = "@16s Cancel { site: \"z\" }
@16500ms Order { site: \"c\" }
@23s Order { site: \"a\" }
@23s Ack { site: \"a\" }
@33s Order { site: \"a\" }
@23500ms Order { site: \"b\" }
@33s Ack { site: \"a\" }
@33s Cancel { site: \"z\" }
";
    let rows = [
        // Cancelled by its own `Ack`, then by the `.not()`.
        (
            "@28200ms Ack { site: \"b\" }",
            None,
            "28.2: Seen n=1 @31.499999",
        ),
        (
            "@28300ms Cancel { site: \"b\" }",
            None,
            "28.3: Seen n=1 @31.499999",
        ),
        // It gives its alert at the maximum of open runs, and by the clock.
        (
            "@34s Order { site: \"d\" }\n@35s Order { site: \"e\" }\n@36s Order { site: \"f\" }",
            Some(3),
            "36: Seen n=2 @31.499999",
        ),
        (
            "@38500ms Cancel { site: \"z\" }\n@39s Ack { site: \"a\" }",
            None,
            "39: Seen n=2 @31.499999",
        ),
    ];
    let pattern = "pattern P = Order as o -> NOT Ack where site == o.site within 5s\n";
    let not = "\n    .not(Cancel where site == o.site)";
    let count = "    .window(10s)\n    .aggregate(n: count())\n    .emit(n: n)\n";
    let own = format!("stream Seen = P{not}\n{count}");
    let below =
        format!("stream Late = P{not}\n    .emit(site: o.site)\n\nstream Seen = Late\n{count}");
    for streams in [own, below] {
        let vpl = format!("{pattern}\n{streams}");
        for (last, max_runs, wanted) in rows {
            let lines = format!("{before}{last}\n");
            let (given, losses) = given_at_most(max_runs, &vpl, &lines, "Seen");
            assert_eq!(given[0], wanted, "{last}\n{vpl}");
            assert_eq!(losses.late_events, 0, "{last}\n{vpl}");
            // The event leaves nothing due: a tick after it gives nothing.
            let mut program = compile(&vpl);
            if let Some(max_runs) = max_runs {
                program.set_max_runs(max_runs);
            }
            for event in events(&lines) {
                program.feed(event).unwrap();
            }
            assert!(program.tick().unwrap().is_empty(), "{last}\n{vpl}");
        }
    }
}

/// A rule over three logs, by key, where each key sends its events a constant
/// time behind, up to twenty-five times the `within`, and one sends every five
/// seconds in time: each form finds what it finds of the same events in time.
#[test]
fn each_form_of_a_rule_finds_the_same_whatever_its_keys_lag() {
    let pattern = |steps: &str, emit: &str| {
        format!("pattern P = {steps} within 60s\n\nstream Out = P\n    .emit({emit})\n")
    };
    let by_steps = |steps: &str, clauses: &str, emit: &str| {
        format!("stream Out = {steps}\n    .within(60s)\n    {clauses}\n    .emit({emit})\n")
    };
    let good = "stream Good = B.where(ok == true).emit(k: k)\n\n";
    let forms = [
        pattern(
            "A as a -> B where k == a.k as b -> C where k == a.k as c",
            "k: a.k, a: a.n, b: b.n, c: c.n",
        ),
        by_steps(
            "A as a -> B as b -> C as c",
            ".partition_by(k)",
            "k: a.k, a: a.n, b: b.n, c: c.n",
        ),
        pattern(
            "A as a -> (B where k == a.k as b and C where k == a.k as c)",
            "k: a.k, a: a.n, b: b.n, c: c.n",
        ),
        pattern(
            "A as a -> (B where k == a.k as b or C where k == a.k as c)",
            "k: a.k, a: a.n",
        ),
        pattern("A as a -> NOT B where k == a.k", "k: a.k, a: a.n"),
        // A run is late by an operand it has taken, and by one it waits past.
        pattern(
            "A as a -> (B where k == a.k as b and C where k == a.k as c) -> NOT A where k == a.k",
            "k: a.k, a: a.n, b: b.n, c: c.n",
        ),
        pattern(
            "A as a -> (B where k == a.k as b or C where k == a.k as c) -> NOT A where k == a.k",
            "k: a.k, a: a.n",
        ),
        pattern(
            "A as a -> (B where k == a.k as b or C where k == a.k as c) -> all C where k == a.k as d",
            "k: a.k, a: a.n, ds: count(d)",
        )
        .replace(".emit(", ".longest()\n    .emit("),
        pattern(
            "A as a -> NOT B where k == a.k -> C where k == a.k as c",
            "k: a.k, a: a.n, c: c.n",
        ),
        format!(
            "{good}{}",
            pattern(
                "A as a -> C where k == a.k as c -> NOT Good where k == a.k",
                "k: a.k, a: a.n, c: c.n",
            )
        ),
        by_steps(
            "A as a -> all B where k == a.k as b",
            ".longest()",
            "k: a.k, a: a.n, bs: count(b)",
        ),
        by_steps(
            "A as a -> C where k == a.k as c",
            ".not(B where k == a.k)",
            "k: a.k, a: a.n, c: c.n",
        ),
    ];
    let of_the_keys = three_logs(0x1A7E, 90);
    let end = of_the_keys.last().unwrap().timestamp.timestamp() + 1600;
    let beats = (0..end).step_by(5).flat_map(|at| {
        ["A", "B", "C"].map(|ty| format!("@{at}s {ty} {{ k: 9, n: 0, ok: false }}\n"))
    });
    let beats = events(&beats.collect::<String>());
    let coming = |lags: [i64; 3]| {
        let comes = |event: &Event| {
            let key = event.get_int("k").unwrap() as usize;
            event.timestamp + TimeDelta::seconds(lags.get(key).copied().unwrap_or(0))
        };
        let mut input: Vec<Event> = beats.iter().chain(&of_the_keys).cloned().collect();
        input.sort_by_key(comes);
        input
    };
    for form in &forms {
        let vpl = format!("{THREE_LOGS}\n{form}");
        let found = |input: Vec<Event>| {
            let mut program = compile(&vpl);
            let mut out = Vec::new();
            for batch in input.chunks(64) {
                out.extend(shown(&program.feed_batch(batch.to_vec()).unwrap()));
            }
            out.extend(shown(&program.end_of_input().unwrap()));
            out.retain(|result| result.starts_with("Out ") && !result.contains(" k=9 "));
            out.sort();
            out
        };
        let in_time = found(coming([0, 0, 0]));
        assert!(in_time.len() > 3, "{form}: {in_time:?}");
        for lags in [[0, 45, 90], [700, 0, 61], [1500, 600, 60]] {
            assert_eq!(found(coming(lags)), in_time, "{lags:?}\n{form}");
        }
    }
}

/// A pattern that time completes gives up a run that waits for a step once the
/// clock of that step's type has passed its deadline, as any other: a `C`
/// stamped inside it and read after is not for the run.
#[test]
fn a_run_before_an_absence_is_given_up_at_its_step() {
    let vpl = "pattern P = B as a -> C as b -> NOT X within 4s

stream Out = P.emit(a: a.v, b: b.v)
";
    let lines = "@11s B { v: 1 }
@16s C { v: 1 }
@14500ms C { v: 2 }
@30s X { v: 0 }
";
    assert!(given(vpl, lines, "Out").is_empty());

    let vpl = "pattern P = D as a -> A where k == a.k as b -> NOT C where k == a.k within 10s

stream Out = P.emit(k: a.k)
";
    let lines = "@44500ms D { k: \"y\" }
@55s A { k: \"x\" }
@53500ms A { k: \"y\" }
@56500ms C { k: \"y\" }
@70s C { k: \"y\" }
";
    assert!(given(vpl, lines, "Out").is_empty());
}

/// A trend past its `within` ends by the readings of its own group, or by the
/// clocks of all that can cancel its match: an event of another type ends none.
#[test]
fn a_trend_past_its_within_ends_by_its_own_readings() {
    let after_a_step = "stream Rise = Q as p -> all T.increasing(v) as t
    .within(5s)
    .emit(q: p.n, n: count(t))
";
    // The second `Q` is past the `within` of the first: the readings are not.
    let lines = "@0s Q { n: 1 }
@1s T { v: 1 }
@2s T { v: 2 }
@10s Q { n: 2 }
@4s T { v: 3 }
@11s T { v: 0 }
@30s T { v: 0 }
";
    let rises = ["11: Rise n=3 q=1 @5", "30: Rise n=1 q=2 @15"];
    assert_eq!(given(after_a_step, lines, "Rise"), rises);

    let before_its_base = "stream Rise = Q as p -> T as a -> all T.increasing(v) as t
    .within(5s)
    .stnm()
    .emit(a: a.v, n: count(t))
";
    let lines = "@3s Q { n: 1 }
@5s T { v: 6 }
@6500ms T { v: 7 }
@13s Q { n: 2 }
@7500ms T { v: 9 }
@20s T { v: 1 }
@20s Q { n: 3 }
";
    let rises = given(before_its_base, lines, "Rise");
    assert_eq!(rises, ["20: Rise a=6 n=2 @8"]);

    // Nor does one that brings another run to the rise.
    let either = "pattern P = Q as p -> (X as a or T as a) -> all T.increasing(v) as t within 10s

stream Rise = P.emit(q: p.n, n: count(t))
";
    let lines = "@0s Q { n: 1 }
@0s T { v: 1 }
@1s T { v: 2 }
@5s Q { n: 2 }
@12s X { v: 1 }
@8s T { v: 3 }
@13s T { v: 4 }
@40s T { v: 0 }
";
    let rises = ["13: Rise n=2 q=1 @10", "40: Rise n=1 q=2 @15"];
    assert_eq!(given(either, lines, "Rise"), rises);
    let both = "pattern P = (Q as p and X as x) -> all T.increasing(v) as t within 10s

stream Rise = P.emit(q: p.n, n: count(t))
";
    let lines = "@0s Q { n: 1 }
@0s X { v: 0 }
@1s T { v: 1 }
@2s T { v: 2 }
@5s Q { n: 2 }
@12s X { v: 0 }
@8s T { v: 3 }
@13s T { v: 4 }
@40s T { v: 0 }
";
    let rises = ["13: Rise n=3 q=1 @10", "40: Rise n=1 q=2 @15"];
    assert_eq!(given(both, lines, "Rise"), rises);

    // Under `.strict()` a `Q` that comes late, inside the `within`, ends the
    // rise where it is stamped, unless a reading past the `within` has.
    let strict = after_a_step.replace(".within(5s)", ".within(5s)\n    .strict()");
    let rise = "@0s Q { n: 1 }\n@1s T { v: 1 }\n@2s T { v: 2 }\n";
    let next = "@30s Q { n: 3 }\n@30s T { v: 0 }\n";
    let inside = format!("{rise}@4s Q {{ n: 2 }}\n@11s T {{ v: 5 }}\n{next}");
    assert_eq!(given(&strict, &inside, "Rise"), ["4: Rise n=2 q=1 @4"]);
    let after = format!("{rise}@11s T {{ v: 5 }}\n@4s Q {{ n: 2 }}\n{next}");
    assert_eq!(given(&strict, &after, "Rise"), ["11: Rise n=2 q=1 @5"]);

    // A `D` cancels a rise it is inside of while that is open: a reading past
    // the `within` ends it at once, and what the clock ends waits for the `D`s.
    let with_a_not = "stream Rise = T as a -> all T.increasing(v) as t
    .within(10s)
    .partition_by(k)
    .not(D where k == a.k)
    .emit(k: a.k, n: count(t))
";
    let rise = "@0s D { k: 9 }\n@1s T { k: 1, v: 1 }\n@2s T { k: 1, v: 2 }\n";
    let beats = "@30s D { k: 9 }\n@40s T { k: 9, v: 0 }\n";
    for late in ["@5s D { k: 1 }", "@15s D { k: 1 }"] {
        let ended = format!("{rise}@20s T {{ k: 1, v: 5 }}\n{late}\n{beats}");
        assert_eq!(given(with_a_not, &ended, "Rise"), ["20: Rise k=1 n=1 @11"]);
    }
    let silent = format!("{rise}@20s T {{ k: 9, v: 0 }}\n@5s D {{ k: 1 }}\n{beats}");
    assert!(given(with_a_not, &silent, "Rise").is_empty());
    let silent = format!("{rise}@20s T {{ k: 9, v: 0 }}\n@15s D {{ k: 1 }}\n{beats}");
    assert_eq!(given(with_a_not, &silent, "Rise"), ["15: Rise k=1 n=1 @11"]);
    let ahead =
        format!("{rise}@60s D {{ k: 1 }}\n@3s T {{ k: 1, v: 3 }}\n@40s T {{ k: 9, v: 0 }}\n");
    assert_eq!(given(with_a_not, &ahead, "Rise"), ["40: Rise k=1 n=2 @11"]);

    let then_silence = "pattern P = T as a -> all T.increasing(v) as t -> NOT X within 8s

stream Rise = P.emit(n: count(t))
";
    let rise = "@1s T { v: 1 }\n@2s T { v: 2 }\n@3s T { v: 3 }\n@12s T { v: 9 }\n";
    let cancelled = format!("{rise}@5s X {{ v: 0 }}\n@30s X {{ v: 0 }}\n@30s T {{ v: 0 }}\n");
    assert!(given(then_silence, &cancelled, "Rise").is_empty());
    let not = format!("{rise}@10s X {{ v: 0 }}\n@30s T {{ v: 0 }}\n");
    assert_eq!(given(then_silence, &not, "Rise"), ["10: Rise n=2 @9"]);
}

/// A reading past the `within` ends the rise of its group whatever could still
/// cancel it: of twelve rises one after the other, each comes with the first
/// reading of the next, none waits for a `D` that never comes, and few runs are
/// open.
#[test]
fn a_rise_gives_its_place_to_the_next() {
    let forms = [
        "stream Rise = T as a -> all T.increasing(v) as t
    .within(10s)
    .not(D)
    .emit(n: count(t))
",
        "pattern P = (Q as a or T as a) -> all T.increasing(v) as t within 10s

stream Rise = P
    .strict()
    .emit(n: count(t))
",
    ];
    let mut input = "@0s Q { n: 1 }\n".to_string();
    let mut rises = Vec::new();
    for start in (100..340).step_by(20) {
        if start > 100 {
            rises.push(format!("{start}: Rise n=2 @{}", start - 10));
        }
        for v in 0..3 {
            input += &format!("@{}s T {{ v: {v} }}\n", start + v);
        }
    }
    for form in forms {
        let (given, losses) = given_at_most(Some(5), form, &input, "Rise");
        assert_eq!(given, rises, "{form}");
        assert_eq!(losses.runs_dropped, 0, "{form}");
    }
}
