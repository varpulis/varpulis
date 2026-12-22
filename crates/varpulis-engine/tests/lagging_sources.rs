//! A run of a sequence waits for the types it needs: it ends once the clock
//! of one of them has passed its deadline, and what is read of another type
//! does not end it. So a rule over several sources gives the same matches
//! whatever the source of a later step lags behind those of the steps before
//! it, each source in its own order, as windows and absences do.
//!
//! Each program here is fed one event at a time, in batches, and restarted
//! from its snapshot after every event: the results are the same.

use std::time::{Duration, Instant};

use chrono::TimeDelta;
use varpulis_engine::{Emit, Program};
use varpulis_runtime::{Event, StreamingEventReader};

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
    let mut program = compile(vpl);
    let mut restarted = compile(vpl);
    let mut given: Vec<Vec<String>> = Vec::new();
    for event in input {
        given.push(shown(&program.feed(event.clone()).unwrap()));
        let snapshot = restarted.snapshot().unwrap();
        restarted = compile(vpl);
        restarted.restore(&snapshot).unwrap();
        let after_a_restore = shown(&restarted.feed(event.clone()).unwrap());
        assert_eq!(Some(&after_a_restore), given.last(), "restarted\n{vpl}");
    }
    given.push(shown(&program.end_of_input().unwrap()));
    let after_a_restore = shown(&restarted.end_of_input().unwrap());
    assert_eq!(Some(&after_a_restore), given.last(), "restarted\n{vpl}");
    for size in [2, 3, input.len()] {
        let mut batches = compile(vpl);
        let mut out = Vec::new();
        for batch in input.chunks(size) {
            out.extend(shown(&batches.feed_batch(batch.to_vec()).unwrap()));
        }
        out.extend(shown(&batches.end_of_input().unwrap()));
        assert_eq!(out, given.concat(), "{size} events at a time\n{vpl}");
    }
    given
}

/// The results of the stream `of`, each with the second of the event whose
/// call gives it, or `end`.
fn given(vpl: &str, lines: &str, of: &str) -> Vec<String> {
    let input = events(lines);
    let mut given = Vec::new();
    for (i, results) in calls(vpl, &input).into_iter().enumerate() {
        let call = input.get(i).map_or("end".to_string(), |event| {
            (event.timestamp.timestamp_millis() as f64 / 1e3).to_string()
        });
        let results = results
            .into_iter()
            .filter(|result| result.split(' ').next() == Some(of));
        given.extend(results.map(|result| format!("{call}: {result}")));
    }
    given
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

/// `n` events of three types with a key and a number, 3 to 40 seconds apart,
/// drawn from `seed`.
fn three_logs(mut seed: u64, n: i64) -> Vec<Event> {
    let mut below = |n: u64| {
        // xorshift64*
        seed ^= seed >> 12;
        seed ^= seed << 25;
        seed ^= seed >> 27;
        seed.wrapping_mul(0x2545_F491_4F6C_DD1D) % n
    };
    let mut at = 0;
    let lines: Vec<String> = (0..n)
        .map(|n| {
            at += 3 + below(38);
            let ty = ["A", "B", "C"][below(3) as usize];
            let (k, ok) = (below(3), below(2) == 0);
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

/// The clock of an absence does not end a run that still waits for the step
/// before it: a payment read after acks stamped past the deadline starts the
/// wait, which completes at once, wherever the filter of the acks is
/// written. In step, or read late, one alert.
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
        assert_eq!(
            given(&vpl, in_step, "Alert"),
            ["70: Alert id=1 @60"],
            "{vpl}"
        );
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
        let later = Instant::now() + Duration::from_mins(10);
        assert!(program.tick_at(later).unwrap().is_empty());
        let given = shown(&program.feed(input[3].clone()).unwrap());
        assert_eq!(given, pairs, "{step}, {grace:?}");
    }
}

/// A rare second type, its source behind, under a cap that holds the runs in
/// time and as many again: the runs that wait past the latest time read make
/// room, those that end first before the others, so each `B` finds every `A`
/// it is in time for, and no run is dropped.
#[test]
fn a_rare_type_that_lags_finds_its_runs_under_the_cap() {
    for by_key in ["", "\n    .partition_by(k)"] {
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
            // The `B` of every five minutes, read ten seconds later.
            let of = now - 10;
            if of > 0 && of % 300 == 0 {
                let pairs = feed(&mut program, format!("@{of}s B {{ k: 1 }}"));
                assert_eq!(pairs, 61, "at {of} s{by_key}");
            }
        }
        assert_eq!(program.losses().runs_dropped, 0);
    }
}
