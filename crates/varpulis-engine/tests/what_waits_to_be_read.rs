//! An event that comes before its turn waits, and its stream reads it in its
//! place in time (`windows-aggregations.md`, "What a stream reads first"):
//! what it keeps while it waits, which runs still find it, what the streams
//! below wait for, and the order of what one call gives.

use chrono::{DateTime, Duration, Utc};
use varpulis_engine::{Emit, EvalBudget, Event, Program, Value};

/// The time `secs` seconds into each test.
fn at(secs: f64) -> DateTime<Utc> {
    let start = DateTime::from_timestamp(1_600_010_000, 0).unwrap();
    start + Duration::microseconds((secs * 1e6) as i64)
}

/// `events`, one a line: its time in seconds, its type and its fields.
fn read(events: &str) -> Vec<Event> {
    let field = |field: &str| {
        let (name, value) = field.split_once('=').unwrap();
        let value = value.parse().map_or_else(|_| value.into(), Value::Int);
        (name.to_string(), value)
    };
    let lines = events.lines().filter(|line| !line.trim().is_empty());
    lines
        .map(|line| {
            let mut words = line.split_whitespace();
            let secs = words.next().unwrap().parse().unwrap();
            let mut event = Event::new(words.next().unwrap()).with_timestamp(at(secs));
            for (name, value) in words.map(field) {
                event = event.with_field(name.as_str(), value);
            }
            event
        })
        .collect()
}

/// A result as `Stream@seconds field=value ...`, the last instant before a
/// second as `seconds-`.
fn shown(emit: &Emit) -> String {
    let nanos = (emit.event.timestamp - at(0.0)).num_nanoseconds().unwrap();
    let time = match nanos % 1_000_000_000 {
        999_999_999 => format!("{}-", nanos / 1_000_000_000 + 1),
        _ => format!("{}", nanos as f64 / 1e9),
    };
    let mut shown = format!("{}@{time}", emit.stream);
    for (name, value) in &emit.event.data {
        let value = value.to_string();
        shown.push_str(&format!(" {name}={}", value.trim_matches('"')));
    }
    shown
}

/// What the streams `of` give for `events`: the same read one at a time, in
/// batches, and from a snapshot taken before any of them.
fn given(program: &str, events: &str, of: &[&str]) -> Vec<String> {
    let events = read(events);
    let run = |batch: usize, cut: usize| {
        let mut program = Program::compile(program).unwrap();
        let mut emits = Vec::new();
        for (nth, events) in events.chunks(batch).enumerate() {
            if nth == cut {
                let snapshot = program.snapshot().unwrap();
                let source = program.source_text().to_string();
                program = Program::compile(&source).unwrap();
                program.restore(&snapshot).unwrap();
            }
            emits.extend(program.feed_batch(events.to_vec()).unwrap());
        }
        emits.extend(program.end_of_input().unwrap());
        emits.retain(|emit| of.contains(&&*emit.stream));
        emits.iter().map(shown).collect::<Vec<_>>()
    };
    let one_at_a_time = run(1, usize::MAX);
    for batch in 2..=events.len() {
        assert_eq!(
            run(batch, usize::MAX),
            one_at_a_time,
            "in batches of {batch}"
        );
    }
    for cut in 0..events.len() {
        assert_eq!(run(1, cut), one_at_a_time, "restored before event {cut}");
    }
    one_at_a_time
}

/// What `program` gives for `events`, in one call.
fn fed(program: &mut Program, events: &str) -> Vec<String> {
    let emits = program.feed_batch(read(events)).unwrap();
    emits.iter().map(shown).collect()
}

/// The failures of each minute, counted: a stream that reads the count beside
/// other events reads them in time order.
const BURST: &str = "
stream Burst = Failed
    .window(1m)
    .aggregate(v: count())
    .emit(v: v)
";

/// A stream that drops an event for its `.allowed_lateness()` drops it for
/// itself alone: the others read it, each in its place.
#[test]
fn an_event_late_for_one_stream_is_read_by_the_others() {
    let program = "
stream Count = Login
    .allowed_lateness(5s)
    .window(1m)
    .aggregate(n: count())
    .emit(n: n)

stream Seen = Login where v == 3 as l
    -> Count as c
    .within(5m)
    .emit(v: l.v, n: c.n)
";
    let events = "
        10 Login v=1
        30 Login v=2
        20 Login v=3";
    assert_eq!(given(program, events, &["Seen"]), ["Seen@70- v=3 n=2"]);
}

/// At one instant, each event that a window passes on goes through the streams
/// below before the next, in the order the program declares them: what waits
/// keeps that order, after a restore too.
#[test]
fn what_waits_keeps_its_order_at_one_instant_across_a_restore() {
    // The ledger passes on five lines, as it has read them.
    let program = "
stream Refunds = Refund
    .window(1m)
    .emit(v: v)

stream Sales = Sale
    .window(1m)
    .emit(v: v)

stream Net = Sales
    .emit(v: v + 10)

stream Tax = Sales
    .emit(v: v + 20)

stream Ledger = merge(Refunds, Net, Tax)
    .window(5)
    .emit(v: v)
";
    let events = "
        1 Refund v=0
        5 Sale v=1
        5 Sale v=2
        70 Sale v=3
        100 Refund v=4";
    assert_eq!(
        given(program, events, &["Ledger"]),
        [
            "Ledger@1 v=0",
            "Ledger@5 v=11",
            "Ledger@5 v=21",
            "Ledger@5 v=12",
            "Ledger@5 v=22"
        ]
    );
}

/// What waits is read under what is left of the budget of its own input event,
/// however many events have come since.
#[test]
fn what_waits_is_read_under_what_is_left_of_its_own_budget() {
    let after = |name: &str, of: &str| {
        format!(
            "
stream {name} = {of}
    .window(1m)
    .aggregate(count: count())

stream After{name} = {name} as c
    -> Login where spend(n) == n as l
    .within(5m)
    .emit(user: l.user)
"
        )
    };
    let spend = "
fn spend(n: int) -> int:
    var i = 0
    while i < n:
        i := i + 1
    return i
";
    let failures = after("Failures", "Failed");
    let scans = after("Scans", "Scan");
    let mut program = Program::compile(&format!("{spend}{failures}{scans}")).unwrap();
    // A login goes round the loop a thousand times for each of the two
    // streams, and its budget is enough for once: `x` has spent it when the
    // scans come, `y` has not.
    program.set_event_budget(EvalBudget::new(6_000, 1 << 28));
    let events = "
        1 Failed
        2 Scan
        64 Login user=x n=1000
        65 Login user=y n=1000
        70 Failed";
    assert_eq!(fed(&mut program, events), ["AfterFailures@64 user=x"]);
    let failed = (0..100).map(|n| format!("71.{n:02} Failed\n"));
    assert!(fed(&mut program, &failed.collect::<String>()).is_empty());
    assert_eq!(fed(&mut program, "80 Scan"), ["AfterScans@65 user=y"]);
    assert_eq!(program.losses().calls_cut, 1);
}

/// A host reads which type a stream waits for: the one furthest behind of those
/// that feed the window, less the `.watermark()` on the way, among those that
/// have been read.
#[test]
fn a_host_reads_which_type_of_a_window_is_furthest_behind() {
    let program = "
stream Late = Refused
    .watermark(out_of_order: 30s)
    .emit()

stream Burst = merge(Failed, Late, Denied)
    .window(1m)
    .aggregate(n: count())
    .emit(n: n)

stream Takeover = Burst as b
    -> Login as l
    .within(5m)
    .emit(n: b.n)
";
    let mut program = Program::compile(program).unwrap();
    let events = "
        50 Failed
        60 Refused
        120 Login";
    fed(&mut program, events);
    let waiting = program.waiting();
    assert_eq!((&*waiting[0].stream, waiting[0].events), ("Takeover", 1));
    assert_eq!(waiting[0].awaits.as_deref(), Some("Refused"));
    fed(&mut program, "100 Refused");
    assert_eq!(program.waiting()[0].awaits.as_deref(), Some("Failed"));
}

/// An event that comes behind what its stream has read is read as it comes, and
/// finds no run that the clock of its type has passed, after a restore either.
#[test]
fn an_event_behind_what_its_stream_has_read_finds_no_run_that_is_over() {
    let answered = "
pattern Answered = (Call as c or Burst as c)
    -> Reply where k == c.k as r
    within 5s

stream Hit = Answered
    .emit(k: r.k)
";
    // The replies come to 120 s, past the end of the run of `x`, and not of
    // that of `y`.
    let events = "
        5 Failed
        110 Call k=x
        116 Call k=y
        120 Reply k=z
        150 Call k=z
        70 Failed
        112 Reply k=x
        118 Reply k=y";
    assert_eq!(
        given(&format!("{BURST}{answered}"), events, &["Hit"]),
        ["Hit@118 k=y"]
    );
}

/// An alarm within half a minute of a login or of a burst: `raised` makes some
/// alarms, and others come from outside.
fn alarms(raised: &str) -> String {
    let events = ["Alarm", "Failed", "Fault", "Login"];
    let events = events.map(|name| format!("event {name}:\n    v: int\n\n"));
    let first = "
pattern First = (Login as l or Burst as l) -> Alarm as a
    within 30s

stream Hit = First
    .emit(l: l.v, a: a.v)
";
    format!("{}{raised}{BURST}{first}", events.concat())
}

/// A type that a stream makes goes by the clocks of the types feeding it, until
/// it comes from outside too: from then on its own clock counts with theirs,
/// and can be behind them.
#[test]
fn a_type_that_first_comes_from_outside_can_be_behind_what_feeds_it() {
    let raised = "
stream Raised = Fault
    .emit as Alarm(v: v)
";
    let events = "
        145 Fault v=1
        5 Failed v=2
        100 Login v=3
        5 Alarm v=4
        10 Login v=5
        30 Alarm v=6";
    assert_eq!(given(&alarms(raised), events, &["Hit"]), ["Hit@30 l=5 a=6"]);
}

/// A step fed through a count window goes by the latest time among the events
/// that reach it, those that come from outside and those the window passes on:
/// it ends the runs that this time has passed.
#[test]
fn a_step_below_a_count_window_goes_by_the_latest_event_that_reaches_it() {
    let raised = "
stream Raised = Fault
    .window(2)
    .emit as Alarm(v: v)
";
    let events = "
        10 Login v=2
        80 Login v=3
        30 Alarm v=4
        105 Alarm v=5";
    for latest in ["100 Alarm v=1", "99 Fault v=1\n100 Fault v=1"] {
        assert_eq!(
            given(&alarms(raised), &format!("{latest}{events}"), &["Hit"]),
            ["Hit@105 l=3 a=5"],
            "{latest}"
        );
    }
}

/// A run waits for what the window above can still give it, though the clock of
/// what would cancel the match has passed the end of the run.
#[test]
fn a_run_waits_for_what_a_window_has_yet_to_give_it() {
    let program = "
stream Batch = Shipment
    .window(1m)
    .emit(v: v)

pattern Lost = Order as o -> Batch as s -> NOT Arrival
    within 10m

stream Alert = Lost
    .emit(o: o.v, s: s.v)
";
    let events = "
        2 Order v=1
        5 Shipment v=2
        710 Arrival
        900 Shipment v=3";
    assert_eq!(given(program, events, &["Alert"]), ["Alert@602 o=1 s=2"]);
}

/// Past the number of events that may wait, a stream reads each as it comes:
/// the run that waits for a window still finds its result, which comes out in
/// its time.
#[test]
fn what_is_read_early_ends_no_run_that_waits_for_a_window() {
    let rules = "
pattern Unhandled = Burst as b -> NOT Ack within 5s

stream Page = Unhandled
    .emit(v: b.v)

stream Hit = Call as c
    -> Burst as b
    .within(10s)
    .emit(c: c.v, v: b.v)
";
    let mut program = Program::compile(&format!("{BURST}{rules}")).unwrap();
    program.set_max_waiting(1);
    let events = "
        5 Failed
        60 Call v=1
        71 Call v=2
        72 Call v=3
        80 Ack";
    assert!(fed(&mut program, events).is_empty());
    assert_eq!(program.losses().events_read_early, 2);
    assert_eq!(
        fed(&mut program, "90 Failed"),
        ["Burst@65- v=1", "Hit@65- c=1 v=1", "Page@70- v=1"]
    );
}

/// An event waits for what can come before it, and not for what a window that
/// closes later can give at its own instant.
#[test]
fn an_event_does_not_wait_for_what_can_come_at_its_own_instant() {
    let program = "
stream Slow = Failed
    .window(60s)
    .emit(v: v)

stream Fast = Scan
    .window(30s)
    .emit(v: v)

pattern First = Open as o -> (Fast as f or Slow as f)
    within 1m

stream Hit = First
    .emit(v: f.v)
";
    let mut program = Program::compile(program).unwrap();
    let events = "
        1 Open
        5 Failed v=1
        5 Scan v=2
        40 Scan v=3";
    assert_eq!(fed(&mut program, events), ["Fast@5 v=2", "Hit@5 v=2"]);
}

/// A login that comes before the page it answers has come out waits for it, and
/// keeps it from escalating.
#[test]
fn what_answers_a_page_waits_for_it_to_come_out() {
    let rules = "
pattern Unhandled = Burst as b -> NOT Ack within 10m

stream Page = Unhandled
    .emit(v: b.v)

pattern Ignored = Page as p -> NOT Login within 5m

stream Escalated = Ignored
    .emit(v: p.v)
";
    let events = "
        0 Failed
        700 Login
        800 Failed
        2000 Failed";
    assert_eq!(
        given(&format!("{BURST}{rules}"), events, &["Page", "Escalated"]),
        ["Page@660- v=1", "Page@1460- v=1", "Escalated@1760- v=1"]
    );
}

/// What a stream above can still give holds the streams below a pattern from its
/// own time on where a later step can take it, though it can start a run as
/// well.
#[test]
fn what_can_be_a_first_step_or_a_later_one_holds_from_its_own_time_on() {
    let program = "
fn level(n: int):
    if n > 1:
        emit Critical(n: n)
    else:
        emit Warning(n: n)

stream Burst = Failed
    .window(1m)
    .aggregate(n: count())
    .process(level(n))

pattern Unhandled = Warning as w -> Critical as c -> NOT Ack
    within 5m

stream Page = Unhandled
    .emit(n: c.n)

stream Seen = Page as p
    -> Login as l
    .within(1h)
    .emit(n: p.n, v: l.v)
";
    let events = "
        0 Failed
        60 Failed
        61 Failed
        400 Login v=1
        410 Ack";
    assert_eq!(
        given(program, events, &["Page", "Seen"]),
        ["Page@360- n=2", "Seen@400 n=2 v=1"]
    );
}

/// What each close gives reaches the streams below, and the output, before the
/// next close, through a stream that only emits too.
#[test]
fn what_a_close_gives_comes_out_before_the_next_close() {
    let program = "
stream Held = Reading
    .window(1m)
    .emit(v: v)

pattern Silence = Start as s -> NOT Reading within 30s

stream Silent = Silence
    .emit(v: s.v)

stream All = merge(Held, Silent)
    .emit(v: v)

stream Next = All as a
    -> Login as l
    .within(10m)
    .emit(a: a.v, l: l.v)
";
    let events = "
        1 Reading v=1
        2 Start v=2
        3 Login v=3
        100 Reading v=4";
    assert_eq!(
        given(program, events, &["Held", "Silent", "All", "Next"]),
        [
            "Silent@32 v=2",
            "All@32 v=2",
            "Held@1 v=1",
            "All@1 v=1",
            "Next@3 a=1 l=3",
            "Held@100 v=4",
            "All@100 v=4"
        ]
    );
}

/// A window whose events go on gives them at their own times when it closes, and
/// what they start comes then, after all of them.
#[test]
fn what_a_window_passes_on_comes_before_what_it_starts() {
    let program = "
stream Batch = Order
    .window(1m)
    .emit(v: v)

pattern Unpaid = Batch as o -> NOT Payment within 5s

stream Alert = Unpaid
    .emit(v: o.v)
";
    let events = "
        2 Order v=1
        50 Order v=2
        65 Payment
        70 Order v=3";
    assert_eq!(
        given(program, events, &["Batch", "Alert"]),
        [
            "Batch@2 v=1",
            "Batch@50 v=2",
            "Alert@7 v=1",
            "Alert@55 v=2",
            "Batch@70 v=3"
        ]
    );
}

/// A window that a `.watermark()` keeps behind an absence closes in its place in
/// time where events can wait: in its stream, or in one that reads the same
/// matches beside other events.
#[test]
fn a_window_kept_behind_an_absence_closes_in_its_place_in_time() {
    let missed = |of: &str, beside: &str| {
        let program = format!(
            "
pattern Unanswered = Call as c -> NOT Reply within 5s

stream Missed = Unanswered
    .emit(v: c.v)

stream PerMinute = {of}
    .watermark(out_of_order: 10s)
    .window(1m)
    .aggregate(n: count())
    .emit(n: n)
{beside}"
        );
        let events = "
            1 Call v=0
            65 Call v=1
            68 Call v=2
            90 Call v=3
            100 Reply";
        given(&program, events, &["Missed", "PerMinute"])
    };
    assert_eq!(
        missed("merge(Missed, Call)", ""),
        [
            "Missed@6 v=0",
            "PerMinute@61- n=2",
            "Missed@70 v=1",
            "Missed@73 v=2",
            "Missed@95 v=3",
            "PerMinute@125- n=6"
        ]
    );
    let next = "
stream Next = Missed as m
    -> Login as l
    .within(5m)
    .emit(v: m.v)
";
    assert_eq!(
        missed("Missed", next),
        [
            "Missed@6 v=0",
            "PerMinute@66- n=1",
            "Missed@70 v=1",
            "Missed@73 v=2",
            "Missed@95 v=3",
            "PerMinute@130- n=3"
        ]
    );
}
