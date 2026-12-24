//! A stream reads what it is given in time order: a result of a window or of
//! a wait above it, the input events, and the results of other streams, each
//! at its time, whichever comes out first. An event later than what a stream
//! above still has to give waits for it (`windows-aggregations.md`, "What a
//! stream reads first").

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

const TAKEOVER: &str = "\
stream Burst = Failed
    .partition_by(ip)
    .window(1m)
    .aggregate(ip: last(ip), n: count())
    .where(n >= 3)
    .emit(ip: ip, n: n)

stream Takeover = Burst as b
    -> Login where ip == b.ip as l
    .within(5m)
    .emit(ip: b.ip, n: b.n)
";

/// Three failed logins of an address within a minute, then a success: the
/// login that succeeds comes four seconds after the minute, and the next
/// failure, which closes the minute, half a minute later.
#[test]
fn a_success_after_a_burst_of_failures_follows_the_burst() {
    let events = "
        1 Failed ip=x
        20 Failed ip=x
        50 Failed ip=x
        64 Login ip=x
        90 Failed ip=y
        95 Login ip=y
        200 Failed ip=y";
    assert_eq!(
        given(TAKEOVER, events, &["Takeover"]),
        ["Takeover@64 ip=x n=3"]
    );
}

/// Two waits end at one instant, and the clock lets the second go before the
/// first: a stream below takes them as the program declares them all the same.
#[test]
fn results_of_one_instant_are_read_as_the_program_declares_them() {
    let program = "\
pattern Silence = Start as s -> NOT Beat within 10s

stream Silent = Silence.emit(n: s.n)

pattern Open = Start as s -> NOT Close within 10s

stream Left = Open.emit(n: s.n)

stream Both = Silent as s
    -> Left where n == s.n as l
    .within(1m)
    .emit(n: l.n)
";
    let events = "
        1 Start n=1
        12 Close
        13 Beat
        21 Start n=2
        32 Beat
        33 Close";
    assert_eq!(
        given(program, events, &["Both"]),
        ["Both@11 n=1", "Both@31 n=2"]
    );
}

/// A window per key gives the events of one key, then those of the next: the
/// stream below reads them all in time order, and what it makes of them comes
/// out in that order, each before what is made of it.
#[test]
fn the_events_of_windows_per_key_are_read_in_time_order() {
    let program = "\
stream Passed = Reading
    .partition_by(k)
    .window(10s)
    .emit(k: k, v: v)

stream Next = Passed as a
    -> Passed as b
    .within(1m)
    .emit(from: a.v, to: b.v)

stream Told = Next.where(from > 1).emit(from: from)
";
    let events = "
        1 Reading k=x v=1
        3 Reading k=y v=3
        9 Reading k=x v=9
        12 Reading k=y v=12
        14 Reading k=z v=14
        40 Reading k=z v=40";
    let wanted = [
        "Next@3 from=1 to=3",
        "Next@9 from=3 to=9",
        "Told@9 from=3",
        "Next@12 from=9 to=12",
        "Told@12 from=9",
        "Next@14 from=12 to=14",
        "Told@14 from=12",
        "Next@40 from=14 to=40",
        "Told@40 from=14",
    ];
    assert_eq!(given(program, events, &["Next", "Told"]), wanted);
}

/// A wait that starts on an event a window passes on ends after what the
/// clock gives before that window closes, at one instant too, in whichever
/// call each comes.
#[test]
fn what_a_window_passes_on_comes_after_what_the_clock_gives_before_it() {
    let program = "\
stream Passed = Reading.window(20s).emit(v: v)

pattern Unread = Passed as p -> NOT Beat within 3s

stream Late = Unread.emit(v: p.v)

pattern Alone = Start as s -> NOT Beat within 3s

stream Soon = Alone.emit(v: 0)

stream LateThenSoon = Late as l
    -> Soon as s
    .within(1m)
    .emit(v: l.v)

stream SoonThenLate = Soon as s
    -> Late as l
    .within(1m)
    .emit(v: l.v)
";
    let events = "
        1 Reading v=1
        2 Beat
        5 Reading v=5
        5 Start
        22 Reading v=22
        30 Beat";
    let given = given(program, events, &["LateThenSoon", "SoonThenLate"]);
    assert_eq!(given, ["SoonThenLate@8 v=5"]);
}

/// Of the events of one instant that two windows pass on, a stream reads first
/// that of the window which closes first, whichever comes out first.
#[test]
fn of_one_instant_the_window_that_closes_first_gives_first() {
    let program = "
stream Slow = F
    .window(60s)
    .emit(v: v)

stream Fast = G
    .window(30s)
    .emit(v: v)

stream S = Slow as a -> Fast as b
    .within(10m)
    .emit(a: a.v, b: b.v)

stream T = Fast as a -> Slow as b
    .within(10m)
    .emit(a: a.v, b: b.v)
";
    // The windows close at 65 and at 35. The F of 70 closes `Slow`, whose
    // event of 5 waits for that of `Fast`.
    let events = "
        5 F v=1
        5 G v=2
        70 F v=3
        70 G v=4";
    assert_eq!(
        given(program, events, &["S", "T"]),
        ["T@5 a=2 b=1", "S@70 a=1 b=4", "T@70 a=4 b=3"]
    );
}

/// What `program` gives for `events`, in one call.
fn fed(program: &mut Program, events: &str) -> Vec<String> {
    let emits = program.feed_batch(read(events)).unwrap();
    emits.iter().map(shown).collect()
}

const BURST: &str = "
    1 Failed ip=x
    20 Failed ip=x
    50 Failed ip=x";

/// A host reads what waits: the stream, how many events, since when, and the
/// type whose next event lets it read on.
#[test]
fn a_host_reads_what_waits_and_for_which_type() {
    let mut program = Program::compile(TAKEOVER).unwrap();
    assert!(fed(&mut program, BURST).is_empty());
    assert!(program.waiting().is_empty());
    assert!(fed(&mut program, "64 Login ip=x\n 65 Login ip=y").is_empty());
    let waiting = program.waiting();
    assert_eq!(waiting.len(), 1);
    assert_eq!((&*waiting[0].stream, waiting[0].events), ("Takeover", 2));
    assert_eq!(waiting[0].since, at(64.0));
    assert_eq!(waiting[0].awaits.as_deref(), Some("Failed"));
    // After a restore, the type is known again at the next event.
    let snapshot = program.snapshot().unwrap();
    program.restore(&snapshot).unwrap();
    let restored = program.waiting();
    assert_eq!((restored[0].events, restored[0].since), (2, at(64.0)));
    assert_eq!(restored[0].awaits, None);
    assert!(fed(&mut program, "66 Login ip=z").is_empty());
    assert_eq!(program.waiting()[0].awaits.as_deref(), Some("Failed"));
    assert_eq!(
        fed(&mut program, "90 Failed ip=y"),
        ["Burst@61- ip=x n=3", "Takeover@64 ip=x n=3"]
    );
    assert!(program.waiting().is_empty());
    assert_eq!(program.losses().events_read_early, 0);
}

/// What waits for an absence waits for the type that can cancel it, however far
/// behind the others are.
#[test]
fn a_host_reads_which_type_an_absence_waits_for() {
    let vpl = "
pattern Unacked = Order as o -> NOT Ack where k == o.k
    within 600s

stream Late = Unacked
    .emit(v: o.v)

stream Seen = Late as l
    -> Login as i
    .within(1h)
    .emit(v: l.v)
";
    let mut program = Program::compile(vpl).unwrap();
    let events = "
        60 Order k=x v=1
        300 Ack k=y
        1200 Login";
    assert!(fed(&mut program, events).is_empty());
    let waiting = program.waiting();
    assert_eq!((&*waiting[0].stream, waiting[0].events), ("Seen", 1));
    assert_eq!(waiting[0].awaits.as_deref(), Some("Ack"));
    assert!(fed(&mut program, "1201 Order k=y v=2").is_empty());
    assert_eq!(
        fed(&mut program, "1202 Ack k=z"),
        ["Late@660 v=1", "Seen@1200 v=1"]
    );
}

/// Up to when the streams below read on, and from when they wait, by what is
/// above them: a window until its last instant, or until its start when its
/// events go on; an absence, and a closure that ends its pattern, until
/// their deadline; and nothing waits for what only an event completes. What
/// is on the way adds its own span.
#[test]
fn an_event_waits_from_the_time_that_what_is_above_can_give() {
    // A stream, the events that reach it, and the times, one after the
    // other, of an event that the stream below it reads as it comes and of
    // one that waits. `Quiet` gives its first result at 11 s.
    let forms = "
        A.window(20s).aggregate(n: count())                     | 1 A k=1            | 20.9 | 21
        A.partition_by(k).window(20s).aggregate(n: count())     | 1 A k=1, 3 A k=2   | 20.9 | 21
        A.window(20s, sliding: 5s).aggregate(n: count())        | 1 A k=1            | 20.9 | 21
        A.window(session: 20s).aggregate(n: count())            | 1 A k=1, 3 A k=1   | 23   | 23.1
        A.partition_by(k).window(session: 20s).aggregate(n: count()) | 1 A k=1, 3 A k=2 | 21 | 21.1
        A.window(20s)                                           | 1 A k=1, 3 A k=1   | 1    | 3
        A.partition_by(k).window(20s)                           | 1 A k=1, 3 A k=2   | 1    | 3
        A.window(20s, sliding: 5s)                              | 1 A k=1, 3 A k=1   | 1    | 3
        A as a -> all B as b .within(10s) .longest()            | 1 A k=1, 3 B k=1   | 11   | 11.1
        A as a -> all B as b .within(10s) .subsets()            | 1 A k=1, 3 B k=1   | 11   | 11.1
        Quiet.where(k > 0)                                      | 1 A k=1            | 11   | 11.1
        Quiet.window(20s).aggregate(n: count())                 | 1 A k=1            | 30.9 | 31
        Quiet.window(session: 20s).aggregate(n: count())        | 1 A k=1            | 31   | 31.1
        Quiet.window(20s)                                       | 1 A k=1            | 11   | 11.1
        Quiet.window(3).aggregate(n: count())                   | 1 A k=1            | 11   | 11.1
        Quiet as a -> C as c .within(10s)                       | 1 A k=1            | 11   | 11.1
        join(Quiet, C).on(Quiet.k == C.k).window(20s)           | 1 A k=1            | 11   | 11.1
        A as a -> C as c .within(10s)                           | 1 A k=1            | 300  |
        A as a -> all C as c -> B as b .within(10s) .longest()  | 1 A k=1, 3 C k=1   | 300  |
        A.window(3).aggregate(n: count())                       | 1 A k=1, 3 A k=1   | 300  |
        A.window(session: 20s)                                  | 1 A k=1, 3 A k=1   | 300  |
        join(A, C).on(A.k == C.k).window(20s)                   | 1 A k=1            | 300  |";
    for form in forms.lines().skip(1) {
        let columns: Vec<_> = form.split('|').map(str::trim).collect();
        let [above, reach, read, waits] = columns[..] else {
            panic!("{form}")
        };
        // `Other` gives nothing, and holds nothing.
        let source = format!(
            "\
pattern Alone = A as a -> NOT B within 10s

stream Quiet = Alone.emit(k: a.k)

stream Above = {above}.emit(n: 1)

stream Other = Never.window(20s).aggregate(n: count()).emit(n: n)

stream Below = Above as a
    -> Other as o
    -> X as x
    .within(1h)
    .emit(n: a.n)
"
        );
        let mut program = Program::compile(&source).unwrap_or_else(|e| panic!("{e}\n{source}"));
        fed(&mut program, &reach.replace(',', "\n"));
        fed(&mut program, &format!("{read} X"));
        assert!(program.waiting().is_empty(), "{read} s: {form}");
        if waits.is_empty() {
            continue;
        }
        fed(&mut program, &format!("{waits} X"));
        let waiting = program.waiting();
        assert_eq!(waiting.len(), 1, "{waits} s: {form}");
        assert_eq!((&*waiting[0].stream, waiting[0].events), ("Below", 1));
        assert_eq!(waiting[0].since, at(waits.parse().unwrap()));
    }
}

/// At the end of the input a stream reads in time order what the windows above
/// it pass on, one session after another, where nothing bounds how far back
/// those events lie.
#[test]
fn at_the_end_the_events_of_sessions_are_read_in_time_order() {
    let sessions = |logins: u32, moves: u32, below: &str| {
        format!(
            "stream Logins = Login\n    .partition_by(user)\n    .window(session: {logins}s)\n\
             stream Moves = Move\n    .partition_by(user)\n    .window(session: {moves}s)\n{below}"
        )
    };
    let follows = "stream Read = Logins as l -> Moves as m\n    .where(l.user == m.user)\n    \
                   .within(1m)\n    .emit(l: l.n, m: m.n)\n";
    let joined = "stream Read = join(Logins, Moves)\n    .on(Logins.user == Moves.user)\n    \
                  .window(1m)\n    .emit(l: Logins.n, m: Moves.n)\n";
    let by_two =
        "\n    .window(2)\n    .aggregate(l: first(n), m: last(n))\n    .emit(l: l, m: m)\n";
    let of_both = format!("stream All = merge(Logins, Moves)\nstream Read = All{by_two}");
    let of_logins = format!("stream Read = Logins{by_two}");
    let one_user = "1 Login user=u n=1\n2 Move user=u n=2\n3 Login user=u n=3\n4 Move user=u n=4";
    let two_users =
        "1 Login user=u n=1\n2 Login user=v n=2\n3 Login user=u n=3\n4 Login user=v n=4";
    let pairs = ["Read@2 l=1 m=2", "Read@4 l=3 m=4"];
    let of_the_join = ["Read@2 l=1 m=2", "Read@3 l=3 m=2", "Read@4 l=3 m=4"];
    for (program, events, gives) in [
        (sessions(20, 10, follows), one_user, &pairs[..]),
        (sessions(10, 20, follows), one_user, &pairs),
        (sessions(20, 10, joined), one_user, &of_the_join),
        (sessions(20, 10, &of_both), one_user, &pairs),
        (sessions(20, 10, &of_logins), two_users, &pairs),
    ] {
        assert_eq!(given(&program, events, &["Read"]), gives, "{program}");
    }
}

/// A sequence finds the same runs with a stream beside it that waits and
/// without one. The clock of what a count window or a session passes on moves
/// with each event that the sequence reads of it: three runs find their event in
/// one call, and a run is over once an event past its end has come, as here the
/// run of 73 s, whose session closes after that of 75 and 77 s. That of 22 s,
/// which comes 24 s behind, waits as much longer and finds its event.
#[test]
fn a_sequence_finds_the_same_runs_whatever_stands_beside_it() {
    let follows = |first: &str| {
        format!(
            "stream J = {first} as l -> Q as m\n    .where(l.k == m.k)\n    .within(2s)\n    \
             .emit(l: l.n, m: m.n)\n"
        )
    };
    let by_three = "stream P = B\n    .window(3)\nstream Q = B\n    .window(3)\n";
    let by_two = "stream Q = B\n    .window(2)\n";
    let session = "stream Q = B\n    .partition_by(k)\n    .window(session: 10s)\n";
    let streams = [
        (
            by_three.to_string() + &follows("P"),
            "1 B k=1 n=1\n25 B k=2 n=2\n70 B k=3 n=3",
            vec!["J@1 l=1 m=1", "J@25 l=2 m=2", "J@70 l=3 m=3"],
        ),
        (
            by_two.to_string() + &follows("B"),
            "46 B k=3 n=1\n22 B k=1 n=2",
            vec!["J@46 l=1 m=1", "J@22 l=2 m=2"],
        ),
        (
            session.to_string() + &follows("B"),
            "73 B k=2 n=1\n75 B k=1 n=2\n77 B k=1 n=3\n82 B k=2 n=4\n107 B k=3 n=5",
            vec![
                "J@75 l=2 m=2",
                "J@77 l=3 m=3",
                "J@82 l=4 m=4",
                "J@107 l=5 m=5",
            ],
        ),
    ];
    let quiet = "pattern Quiet = C as c -> NOT D where k == c.k within 3s\n\
                 stream Alert = Quiet\n    .emit(k: c.k)\n";
    let others = |of: &str| {
        format!(
            "{quiet}stream Low = {of} as a -> Alert as b\n    .within(20s)\n    .emit(b: b.k)\n"
        )
    };
    for (stream, events, gives) in &streams {
        for others in ["", &others("J"), &others("Q")] {
            let program = format!("{stream}{others}");
            assert_eq!(given(&program, events, &["J"]), *gives, "{program}");
        }
    }
}

/// Past the number of events that may wait, a stream reads them all, then
/// each as it comes, until the clock of the type it waits for moves. Each event
/// read before what was due before it counts; a sequence of plain steps finds it
/// again then.
#[test]
fn past_the_number_that_may_wait_a_stream_reads_on_and_counts() {
    let mut program = Program::compile(TAKEOVER).unwrap();
    assert_eq!(program.max_waiting(), 10_000);
    program.set_max_waiting(2);
    let mut feed = |events: &str| {
        let given = fed(&mut program, events);
        let waiting = program.waiting().iter().map(|stream| stream.events).sum();
        (given, waiting, program.losses().events_read_early)
    };
    let nothing = Vec::<String>::new;
    assert_eq!(feed(BURST), (nothing(), 0, 0));
    assert_eq!(feed("64 Login ip=x\n 65 Login ip=x"), (nothing(), 2, 0));
    assert_eq!(feed("66 Login ip=x"), (nothing(), 0, 3));
    assert_eq!(feed("67 Login ip=x"), (nothing(), 0, 4));
    // The minute is over: the burst comes before the logins above, read early.
    let burst = ["Burst@61- ip=x n=3", "Takeover@64 ip=x n=3"];
    assert_eq!(
        feed("90 Failed ip=y"),
        (burst.map(String::from).to_vec(), 0, 4)
    );
    assert_eq!(feed("91 Login ip=x"), (nothing(), 0, 4));
    assert_eq!(feed("151 Login ip=x"), (nothing(), 1, 4));
}

/// With 0, no event waits.
#[test]
fn a_host_can_have_no_event_wait() {
    let mut program = Program::compile(TAKEOVER).unwrap();
    program.set_max_waiting(0);
    fed(&mut program, BURST);
    fed(&mut program, "55 Login ip=x\n 64 Login ip=x");
    assert!(program.waiting().is_empty());
    assert_eq!(program.losses().events_read_early, 1);
}

/// With an idle grace, what waits for a type that has gone quiet is read
/// once the wall clock has moved that type past what is due before it.
#[test]
fn with_an_idle_grace_what_waits_for_a_quiet_type_is_read() {
    let mut program = Program::compile(TAKEOVER).unwrap();
    program.set_idle_grace(Some(std::time::Duration::from_mins(1)));
    let fed_at = Utc::now();
    fed(&mut program, BURST);
    assert!(fed(&mut program, "64 Login ip=x").is_empty());
    let mut tick = |secs| {
        let emits = program.tick_at(fed_at + std::time::Duration::from_secs(secs));
        emits.unwrap().iter().map(shown).collect::<Vec<_>>()
    };
    assert!(tick(50).is_empty());
    assert_eq!(tick(90), ["Burst@61- ip=x n=3", "Takeover@64 ip=x n=3"]);
}

/// What an input event leaves waiting is read under what that event had left
/// of its budget: two streams that read one login in two calls spend what
/// they would in one, after a restore too.
#[test]
fn what_waits_is_read_under_what_its_input_event_had_left() {
    let after = |name: &str, of: &str| {
        format!(
            "stream {name}s = {of}
    .window(1m)
    .aggregate(n: count())
    .emit(n: n)

stream After{name}s = {name}s as n
    -> Login as l
    .within(5m)
    .emit(spent: spend(l.n))

"
        )
    };
    let spend = "\
fn spend(n: int) -> int:
    var i = 0
    while i < n:
        i := i + 1
    return i

";
    let events = [
        "1 Failed",
        "2 Scan",
        "64 Login n=1000",
        "70 Failed",
        "80 Scan",
    ];
    // What the program gives below the counts, and what it counts as cut.
    let run = |source: &str, steps: u64, restored: bool| {
        let mut program = Program::compile(source).unwrap();
        program.set_event_budget(EvalBudget::new(steps, 1 << 20));
        let (mut given, mut cut) = (Vec::new(), 0);
        for events in events {
            given.extend(fed(&mut program, events));
            if restored {
                cut += program.losses().calls_cut;
                let snapshot = program.snapshot().unwrap();
                program = Program::compile(source).unwrap();
                program.set_event_budget(EvalBudget::new(steps, 1 << 20));
                program.restore(&snapshot).unwrap();
            }
        }
        given.retain(|given| given.starts_with("After"));
        (given, cut + program.losses().calls_cut)
    };
    let one = spend.to_string() + &after("Failure", "Failed");
    let two = one.clone() + &after("Scan", "Scan");
    let mut steps = (1..).map(|thousands| thousands * 1_000);
    let enough = steps
        .find(|steps| run(&one, *steps, false).1 == 0)
        .expect("a budget that one stream does not spend");
    let first = "AfterFailures@64 spent=1000".to_string();
    let second = "AfterScans@64 spent=1000".to_string();
    for restored in [false, true] {
        let given = run(&two, enough * 3 / 2, restored);
        assert_eq!(given, (vec![first.clone()], 1), "restored: {restored}");
        let given = run(&two, enough * 2, restored);
        assert_eq!(given, (vec![first.clone(), second.clone()], 0));
    }
}

const TOTALS: &str = "\
stream Total = Sale
    .window(20s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)
";

const SALES: &str = "
    1 Sale g=n v=1
    2 Visit g=n v=2
    22 Visit g=n v=22
    24 Sale g=n v=24
    25 Visit g=n v=25
    30 Sale g=n v=30
    31 Visit g=n v=31";

/// The step after a window's result is the first event after the window,
/// of the type that closes it or of another.
#[test]
fn a_sequence_takes_the_first_event_after_a_result() {
    let steps = "
stream Visited = Total as t
    -> Visit as v
    .within(30s)
    .emit(n: t.n, v: v.v)

stream Sold = Total as t
    -> Sale as s
    .within(30s)
    .emit(n: t.n, v: s.v)
";
    let program = format!("{TOTALS}{steps}");
    let given_by = |program: &str| given(program, SALES, &["Visited", "Sold"]);
    assert_eq!(
        given_by(&program),
        ["Visited@22 n=1 v=22", "Sold@24 n=1 v=24"]
    );
    // The window closes 5 s later on the clock, and what follows waits as
    // much longer.
    let later = program.replace(
        "Sale\n    .window",
        "Sale\n    .watermark(out_of_order: 5s)\n    .window",
    );
    assert_eq!(
        given_by(&later),
        ["Visited@22 n=1 v=22", "Sold@24 n=1 v=24"]
    );
}

/// A window over a result and events of another type takes the result
/// first: a window by time and one by number.
#[test]
fn a_window_over_results_and_events_takes_them_in_order() {
    let program = "\
stream Total = Sale
    .window(20s)
    .aggregate(v: count())
    .emit(v: v)

stream Tens = merge(stream T = Total, stream V = Visit)
    .window(10s)
    .aggregate(n: count(), first: first(v), last: last(v))
    .emit(n: n, first: first, last: last)

stream Threes = merge(stream T3 = Total, stream V3 = Visit)
    .window(3)
    .aggregate(n: count(), first: first(v), last: last(v))
    .emit(n: n, first: first, last: last)
";
    let events = "
        1 Sale
        22 Visit v=22
        23 Sale
        24 Visit v=24
        27 Visit v=27
        45 Sale
        47 Visit v=47";
    assert_eq!(
        given(program, events, &["Threes"]),
        [
            "Threes@24 n=3 first=1 last=24",
            "Threes@47 n=3 first=27 last=47"
        ]
    );
    let tens = given(program, events, &["Tens"]);
    assert_eq!(tens[0], "Tens@30.999999998 n=4 first=1 last=27");
}

/// A result joins the first event after it, which its key names.
#[test]
fn a_join_of_a_result_and_an_event_after_it() {
    let program = format!(
        "{TOTALS}
stream Joined = join(Total, Visit)
    .on(Total.g == Visit.g)
    .window(5s)
    .emit(n: Total.n, v: Visit.v)
"
    );
    let events = "
        1 Sale g=n
        22 Visit g=n v=22
        40 Visit g=n v=40
        41 Sale g=n
        60 Visit g=n v=60";
    assert_eq!(
        given(&program, events, &["Joined"]),
        ["Joined@22 n=1 v=22", "Joined@61- n=1 v=60"]
    );
}

const BATCHES: &str = "\
stream Batch = Sale
    .partition_by(g)
    .window(20s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

pattern Unbatched =
    Ship as s
    -> NOT Batch where g == s.g
    within 25s
";

/// An alert that a batch did not come in time, and a second one that none
/// came in the 10 s after it: a batch that comes after the first alert
/// stops the second, whatever makes the clock pass it.
#[test]
fn a_result_after_an_alert_answers_it() {
    let below = "
stream Alert = Unbatched
    .emit(g: s.g)

pattern Unanswered =
    Alert as a
    -> NOT Batch where g == a.g
    within 10s

stream Stale = Unanswered
    .emit(g: a.g)
";
    let program = format!("{BATCHES}{below}");
    let of = &["Alert", "Stale"];
    let events = "
        3 Ship g=n
        10 Sale g=n
        35 Ship g=z
        45 Sale g=z
        46 Ship g=z
        47 Sale g=z";
    assert_eq!(
        given(&program, events, of),
        ["Alert@28 g=n", "Alert@60 g=z"]
    );
    // `Ship` comes 10 s and more behind `Sale`.
    let behind = "
        1 Sale g=q
        22 Sale g=q
        23 Ship g=n
        30 Sale g=n
        51 Sale g=z
        61 Ship g=z
        62 Sale g=z
        63 Ship g=z";
    assert_eq!(given(&program, behind, of), ["Alert@48 g=n"]);
    // The alert comes 15 s later on the clock, after the batch that answers
    // it.
    let held = program.replace(
        "Unbatched\n    .emit",
        "Unbatched\n    .watermark(out_of_order: 15s)\n    .emit",
    );
    let events = "
        1 Sale g=q
        2 Ship g=q
        22 Sale g=q
        23 Ship g=n
        30 Sale g=n
        49 Ship g=z
        51 Sale g=z
        75 Ship g=z
        76 Sale g=z";
    assert_eq!(given(&held, events, of), ["Alert@48 g=n"]);
}

/// The same where the second alert waits for the first of another stream.
#[test]
fn an_alert_answers_the_alert_of_another_stream() {
    let below = "
stream Alert = Unbatched
    .emit(g: s.g)

pattern Unpaid =
    Order as o
    -> NOT Batch where g == o.g
    within 10s

stream Overdue = Unpaid
    .emit(g: o.g)

pattern Unanswered =
    Overdue as x
    -> NOT Alert where g == x.g
    within 5s

stream Stale = Unanswered
    .emit(g: x.g)
";
    let events = "
        3 Ship g=n
        15 Order g=n
        16 Sale g=m
        40 Ship g=z
        41 Sale g=z
        42 Order g=z
        43 Sale g=z";
    assert_eq!(
        given(
            &format!("{BATCHES}{below}"),
            events,
            &["Alert", "Overdue", "Stale"]
        ),
        ["Overdue@25 g=n", "Alert@28 g=n", "Overdue@52 g=z"]
    );
}

/// Events out of order are taken at their time though they wait: a window
/// stays open for one that is before its end, a stream below waits for what
/// comes of it, a run waits for the event that completes it, unless the clock
/// of its type had ended it before. Streams that nothing makes wait read as
/// they do alone.
#[test]
fn what_waits_out_of_order_is_read_at_its_time() {
    let program = "\
pattern NoReply = Call as c -> NOT Reply where k == c.k
    within 5s
stream Missed = NoReply
    .emit(k: c.k, v: 0)

stream Twos = merge(stream A = Alarm, stream M = Missed)
    .window(2s)
    .aggregate(n: count())
    .emit(n: n)

pattern Pair = (Open as o or Missed as o) -> Shut where k == o.k as s
    within 10s
stream Pairs = Pair
    .emit(k: o.k, v: s.v)

pattern After = Pairs as p -> Visit as v
    within 5s
stream Seen = After
    .emit(p: p.v, v: v.v)

stream Sessions = Visit
    .partition_by(k)
    .window(session: 2s)
    .aggregate(k: last(k), n: count())
    .emit(k: k, n: n)
";
    let alarms = "
        10 Call k=9
        11 Alarm
        11 Open k=1
        20 Alarm
        20 Shut k=3 v=20
        12 Alarm
        12 Shut k=1 v=12
        13 Visit k=1 v=13
        14 Call k=8
        14 Reply k=8
        30 Call k=7
        30 Reply k=7
        31 Alarm";
    let shut = "
        0 Open k=1
        3 Call k=9
        9 Shut k=1 v=9
        30 Shut k=2 v=30
        31 Call k=7
        31 Reply k=7";
    let shut_before = "
        30 Shut k=2 v=30
        0 Open k=1
        3 Call k=9
        9 Shut k=1 v=9
        31 Call k=7
        31 Reply k=7";
    // Eight results, after which a pattern looks for the runs that are over.
    let shut_behind = "
        0 Open k=1
        1 Shut k=9 v=1
        30 Open k=2
        3 Call k=11
        3 Call k=12
        3 Call k=13
        3 Call k=14
        3 Call k=15
        3 Call k=16
        3 Call k=17
        3 Call k=18
        9 Shut k=1 v=9
        31 Shut k=3 v=31
        32 Call k=7
        32 Reply k=7";
    let visits = "
        0 Visit k=1
        20 Visit k=1
        5 Visit k=2
        22 Visit k=2";
    let cases: [(&str, &str, &[&str]); 6] = [
        (
            "Twos",
            alarms,
            &[
                "Twos@13- n=2",
                "Twos@17- n=1",
                "Twos@22- n=1",
                "Twos@33- n=1",
            ],
        ),
        ("Seen", alarms, &["Seen@13 p=12 v=13"]),
        ("Pairs", shut, &["Pairs@9 k=1 v=9"]),
        ("Pairs", shut_before, &[]),
        ("Pairs", shut_behind, &["Pairs@9 k=1 v=9"]),
        (
            "Sessions",
            visits,
            &[
                "Sessions@2 k=1 n=1",
                "Sessions@22 k=1 n=1",
                "Sessions@24 k=2 n=1",
            ],
        ),
    ];
    for (stream, events, expected) in cases {
        assert_eq!(given(program, events, &[stream]), expected, "{stream}");
    }
}

/// What waits is read in time order, the input events too: one that comes
/// behind others that wait is read before them, and before what a stream makes
/// of it.
#[test]
fn an_event_that_lags_is_read_at_its_time_among_those_that_wait() {
    // The count of failures is dated 65-, and holds what comes after it.
    let events = "
        5 Failed k=a v=1
        62 Call k=x v=0
        66 Payment k=y v=7
        60 Login k=x v=1
        64 Payment k=x v=2000
        130 Failed k=a v=1";
    let cases: [(&str, &[&str]); 6] = [
        // The login of 60 comes after the payment of 66, which waits.
        (
            "
stream Hit = Login as l
    -> Burst as b
    -> Payment as p
    .within(10m)
    .emit(k: l.k, v: p.v)
",
            &["Hit@66 k=x v=7"],
        ),
        (
            "
stream Hit = Payment as p
    -> Burst as b
    .within(10m)
    .emit(k: p.k, v: p.v)
",
            &["Hit@65- k=x v=2000", "Hit@190- k=y v=7"],
        ),
        (
            "
pattern First = (Payment as p or Login as p) -> Burst as b within 10m

stream Hit = First
    .where(p.k == \"x\")
    .emit(k: p.k, v: p.v)
",
            &["Hit@65- k=x v=1", "Hit@65- k=x v=2000"],
        ),
        (
            "
stream Hit = Login as l
    -> Payment as p
    -> Burst as b
    .within(10m)
    .emit(k: l.k, v: p.v)
",
            &["Hit@65- k=x v=2000"],
        ),
        // A payment never follows what is made of it.
        (
            "
stream Big = Payment
    .where(v > 1000)

stream Hit = Big as a
    -> Payment where k == a.k as b
    .within(10s)
    .not(Burst where v > 100)
    .emit(k: a.k, v: b.v)
",
            &[],
        ),
        // And what it completes follows it.
        (
            "
stream Alert = Call as c
    -> Payment where k == c.k as p
    .within(10s)
    .emit(k: c.k, v: p.v)

stream Hit = Payment as a
    -> Alert where k == a.k as b
    .within(10s)
    .not(Burst where v > 100)
    .emit(k: a.k, v: b.v)
",
            &["Hit@64 k=x v=2000"],
        ),
    ];
    for (rule, expected) in cases {
        let program = beside_a_burst(rule);
        assert_eq!(given(&program, events, &["Hit"]), expected, "{rule}");
    }
}

/// A result that comes sooner than what is above had to give, since an event
/// came late or its type lags behind, completes the run that waits for it,
/// whatever has begun to wait meanwhile.
#[test]
fn a_result_sooner_than_was_due_completes_its_run() {
    let count = "
    .aggregate(n: count())
    .emit(n: n)
";
    let of_a = |window: &str| {
        format!(
            "
stream W = A{window}{count}
pattern P = C as c -> W as w -> NOT B
    within 11s

stream S = P
    .emit(c: c.v, n: w.n)
"
        )
    };
    // What A opened at 31.5 is due at 41.5. B at 48 waits for it. An A of 29
    // that comes behind makes it due at 39, where the wait for B ends.
    let late = "
        28 C v=1
        31.5 A k=x
        48 B
        29 A k=y
        60 A k=x";
    let cases = [
        (of_a("\n    .window(10s)"), "S@39 c=1 n=2"),
        (of_a("\n    .window(10s, sliding: 5s)"), "S@39 c=1 n=2"),
        (
            of_a("\n    .partition_by(k)\n    .window(10s)"),
            "S@39 c=1 n=1",
        ),
        (
            of_a("\n    .partition_by(k)\n    .window(session: 10s)"),
            "S@39 c=1 n=1",
        ),
    ];
    for (program, expected) in cases {
        assert_eq!(given(&program, late, &["S"]), [expected], "{program}");
    }

    // The deadline of an absence.
    let program = "
pattern Alone = A as a -> NOT K
    within 10s

stream W = Alone
    .emit(n: a.v)

pattern P = C as c -> W as w -> NOT B
    within 11s

stream S = P
    .emit(c: c.v, n: w.n)
";
    let events = "
        20 K
        28 C v=1
        31.5 A v=1
        48 B
        29 A v=2
        60 A v=3
        60 K";
    assert_eq!(given(program, events, &["S"]), ["S@39 c=1 n=2"]);

    // Of one user among others.
    let program = "
stream Burst = Failure
    .partition_by(user)
    .window(10s)
    .aggregate(user: last(user), n: count())
    .where(n >= 3)
    .emit(user: user, n: n)

pattern Broken = Login as l
    -> Burst where user == l.user as b
    -> NOT Logout where user == l.user
    within 11s

stream S = Broken
    .emit(user: l.user, n: b.n)
";
    let events = "
        28 Login user=bob
        31.5 Failure user=bob
        32 Failure user=bob
        48 Logout user=bob
        29 Failure user=bob
        60 Failure user=eve";
    assert_eq!(given(program, events, &["S"]), ["S@39 user=bob n=3"]);

    // The first D comes behind B: no event is behind another of its type.
    let program = format!(
        "
stream W = A
    .window(10s){count}
stream X = D
    .window(5s){count}
pattern P = W as w -> X as x -> NOT B
    within 11s

stream S = P
    .emit(w: w.n, x: x.n)
"
    );
    let events = "
        18 A
        36 A
        48 B
        33 D
        50 D";
    assert_eq!(given(&program, events, &["S"]), ["S@39- w=1 x=1"]);
}

/// A result that comes sooner than was due waits in its turn for another
/// stream: what is read before it, and a restore, leave the run it completes.
#[test]
fn a_result_sooner_than_was_due_can_wait_in_its_turn() {
    let program = "
stream W = A
    .window(10s)
    .aggregate(n: count())
    .emit(n: n)

stream X = D
    .window(3s)
    .aggregate(n: count())
    .emit(n: n)

pattern P = X as x -> W as w -> NOT B
    within 11s

stream S = P
    .emit(x: x.n, n: w.n)
";
    // X at 33.5 opens a run until 44.5. B at 48 waits for X, due at 45, and for
    // W, due at 46. Late events take X back to 43.5 and W to 44, which waits
    // for X at the second A, behind the B of 43.2.
    let events = "
        30.5 D
        34 D
        36 A
        42 D
        48 B
        34 A
        40.5 D
        60 A
        43.2 B
        60 D
        70 B";
    assert_eq!(
        given(program, events, &["S"]),
        ["S@44.499999999 x=1 n=2", "S@48- x=1 n=2"]
    );
}

/// The clock of a step never goes back for what waits: a pattern gives up the
/// runs it has passed at its own pace, and at once after a restore.
#[test]
fn a_restore_changes_nothing_for_a_run_that_is_over() {
    let program = "
stream W = D
    .window(10s)
    .aggregate(n: count())
    .having(n > 5)
    .emit(v: n)

stream M = A
    .where(v > 0)
    .emit(v: v)

pattern P = (C as c or W as w) -> M as m
    within 11s

stream S = P
    .emit(c: c.v, m: m.v)
";
    // C at 35 waits for M until 46, and M is at 60 as the seven others are
    // read.
    let events = "
        35 C v=1
        31 D
        48 C v=2
        48.1 C v=2
        48.2 C v=2
        48.3 C v=2
        48.4 C v=2
        48.5 C v=2
        48.6 C v=2
        70 C v=3
        60 A v=4
        45 D
        45 A v=5
        90 D
        95 A v=6";
    assert!(given(program, events, &["S"]).is_empty());
}

/// Under `.strict()` a closure that ends its pattern ends at the first event it
/// refuses, of any type the pattern reads: it is complete at its deadline once
/// none of them can come before.
#[test]
fn a_strict_closure_waits_for_every_type_that_can_end_it() {
    let program = |first: &str, mode: &str| {
        format!(
            "
stream W = B
    .window(10s)
    .aggregate(n: count())
    .emit(n: n)

pattern P = {first} as a -> all C as c
    within 20s

stream S = P
    {mode}
    .strict()
    .emit(n: a.n, c: c.v)
"
        )
    };
    // The count at 10- opens a run until 30-. The next, at 22-, ends it, and
    // comes out after the C of 35, which has passed the deadline.
    let events = "
        0 B
        12 B
        13 C v=3
        35 C v=4
        40 B";
    for mode in [".longest()", ".subsets()"] {
        let given = given(&program("W", mode), events, &["S"]);
        assert_eq!(given[0], "S@22- n=1 c=3", "{mode}: {given:?}");
    }
    // As it comes, each C has given its match.
    let each = given(&program("W", ".each()"), events, &["S"]);
    assert_eq!(each[0], "S@13 n=1 c=3", "{each:?}");

    // An event of the type that opens it, which lags behind the closure's.
    let events = "
        0 A n=1
        1 C v=3
        21 C v=4
        5 A n=2
        40 A n=3
        61 C v=5";
    let given = given(&program("A", ".longest()"), events, &["S"]);
    assert_eq!(given[0], "S@5 n=1 c=3", "{given:?}");
}

/// An event that comes too late for a stream which only filters is one that no
/// step takes through that stream, whenever the pattern reads it. A step that
/// reads its type directly takes it.
#[test]
fn an_event_too_late_for_a_filter_stays_so_while_it_waits() {
    let rule = |step: &str| {
        format!(
            "
stream Recent = Payment
    .allowed_lateness(5s)
    .where(v > 0)

stream Hit = Burst as b
    -> {step} as p
    -> Payment as q
    .within(10m)
    .emit(p: p.v, q: q.v)
"
        )
    };
    // The count of failures comes out at the failure of 130. Until then the
    // payments wait: that of 70 came ten seconds behind that of 80.
    let events = "
        5 Failed k=a
        80 Payment v=2
        70 Payment v=1
        90 Payment v=3
        130 Failed k=a";
    for (step, expected) in [("Recent", "Hit@90 p=2 q=3"), ("Payment", "Hit@80 p=1 q=2")] {
        let given = given(&beside_a_burst(&rule(step)), events, &["Hit"]);
        assert_eq!(given[0], expected, "{step}: {given:?}");
    }
}

/// Of two results that one event gives an absence, the one that waits to be
/// read holds the streams below by what it can start.
#[test]
fn of_two_results_given_at_once_the_one_that_waits_holds_what_is_below() {
    let program = "
stream First = F
    .window(1m)
    .aggregate(v: count())
    .emit(v: v)

stream Cancel = G
    .window(1m)
    .aggregate(v: count())
    .emit(v: v)

stream Second = F
    .window(1m)
    .aggregate(v: count())
    .emit(v: v)

pattern Alone = (First where v > 100 as a or Second as a) -> NOT Cancel
    within 3s

stream N = Alone
    .emit(v: a.v)

stream S = N as n -> X as x
    .within(10m)
    .emit(n: n.v, x: x.v)
";
    // The three counts are dated 65-, and read in the order the program
    // declares them. The F of 70 gives the first, which is refused, and the
    // last, which waits for the count of G and can start a wait until 68-. So
    // the X of 100 waits too.
    let events = "
        5 F
        5 G
        70 F
        100 X v=7
        200 G";
    assert_eq!(given(program, events, &["S"]), ["S@100 n=1 x=7"]);
}

/// Two waits that one event ends, and what the first makes one stream
/// further down: the wait it starts there reads the second.
#[test]
fn what_one_result_makes_is_read_before_the_next() {
    let program = "\
pattern Unseen = Sent as s
    -> NOT Seen where k == s.k
    within 5s

stream Missed = Unseen
    .emit(k: s.k, v: s.v)

stream Copied = Missed
    .emit(k: k, v: v)

pattern Alone = Copied as c
    -> NOT Missed where k == c.k
    within 20s

stream Lost = Alone
    .emit(k: c.k, v: c.v)
";
    let events = |second: &str| {
        format!(
            "
        0 Seen k=9
        10 Sent k=1 v=1
        11 Sent k=1 v=2
        {second} Seen k=9
        18 Seen k=9
        60 Sent k=9
        60 Seen k=9"
        )
    };
    for second in ["15.5", "17"] {
        assert_eq!(
            given(program, &events(second), &["Lost"]),
            ["Lost@36 k=1 v=2"],
            "{second}"
        );
    }
}

/// The event that ends a wait comes after it: the stream below reads the
/// match, then the event.
#[test]
fn the_event_that_ends_a_wait_is_the_next_step_below() {
    let program = "\
pattern NoAck = Order as o
    -> NOT Ack where id == o.id
    within 10s

stream Unacked = NoAck
    .emit(id: o.id)

stream LateAck = Unacked as u
    -> Ack where id == u.id as k
    .within(1h)
    .emit(id: u.id)

pattern Unanswered = Unacked as w
    -> NOT Ack where id == w.id
    within 30s

stream Page = Unanswered
    .emit(id: w.id)
";
    let events = "
        0 Ack id=99
        1 Order id=1
        30 Ack id=1
        60 Ack id=97";
    assert_eq!(
        given(program, events, &["LateAck", "Page"]),
        ["LateAck@30 id=1"]
    );
    let between = events.replace("        30 ", "        29 Ack id=97\n        30 ");
    assert_eq!(
        given(program, &between, &["LateAck", "Page"]),
        ["LateAck@30 id=1"]
    );
}

/// Rules in which nothing waits, over the types `TAKEOVER` reads and another.
const OTHERS: &str = "
stream Seen = Access
    .where(n > 1)
    .emit(ip: ip, n: n)

stream Rate = Access
    .partition_by(ip)
    .window(1m)
    .aggregate(ip: last(ip), n: count())
    .emit(ip: ip, n: n)

stream Rates = Rate
    .window(3m)
    .aggregate(n: sum(n))
    .emit(n: n)

stream Visit = Access
    .partition_by(ip)
    .window(session: 30s)
    .aggregate(ip: last(ip), n: count())
    .emit(ip: ip, n: n)

pattern Unanswered = Failed as f -> NOT Login where ip == f.ip within 40s

stream Locked = Unanswered.emit(ip: f.ip)

stream Entry = Failed as f
    -> Login where ip == f.ip as l
    .within(1m)
    .emit(ip: f.ip)
";

/// `events` in calls of `batch`, from a snapshot taken before the call `cut`,
/// and, with `ticks`, a tick after each call a minute and some seconds later
/// than the calls so far, each type held quiet past a minute: what the
/// streams of `OTHERS` give at each call. The engine reads the clock of the
/// machine as it takes an event. So the events, and what is due, are ten
/// seconds apart, and a tick comes just before one of these times: no pause of
/// the machine under ten seconds moves it past the one before.
fn others_give(text: &str, batch: usize, cut: usize, ticks: bool) -> Vec<Vec<String>> {
    let events = read(
        "
        0 Failed ip=x
        0 Access ip=x n=1
        20 Failed ip=x
        20 Access ip=y n=2
        40 Access ip=x n=3
        50 Failed ip=x
        70 Login ip=x
        80 Access ip=y n=1
        60 Access ip=x n=2
        90 Failed ip=y
        90 Login ip=y
        130 Access ip=x n=4
        140 Failed ip=x
        200 Failed ip=y
        240 Access ip=y n=2
        250 Login ip=z
        600 Access ip=z n=5
        610 Failed ip=z",
    );
    let compile = || {
        let mut program = Program::compile(text).unwrap();
        program.set_idle_grace(ticks.then_some(std::time::Duration::from_mins(1)));
        program
    };
    let fed_at = Utc::now();
    let mut program = compile();
    let mut calls = Vec::new();
    for (nth, events) in events.chunks(batch).enumerate() {
        if nth == cut {
            let snapshot = program.snapshot().unwrap();
            program = compile();
            program.restore(&snapshot).unwrap();
        }
        calls.push(program.feed_batch(events.to_vec()).unwrap());
        if ticks {
            let quiet = std::time::Duration::from_millis(69_999 + 10_000 * nth as u64);
            calls.push(program.tick_at(fed_at + quiet).unwrap());
        }
    }
    calls.push(program.end_of_input().unwrap());
    let others = |emit: &&Emit| !["Burst", "Takeover"].contains(&&*emit.stream);
    let calls = calls.iter().map(|call| call.iter().filter(others));
    calls.map(|call| call.map(shown).collect()).collect()
}

/// A rule in which events wait changes nothing of those beside it, though
/// they read the same types: they give the same results at the same calls, in
/// the same order, whatever the batches and wherever a snapshot cuts them,
/// with the ticks of an idle grace too.
#[test]
fn a_rule_that_waits_changes_nothing_of_the_others() {
    let beside = format!("{TAKEOVER}{OTHERS}");
    for ticks in [false, true] {
        for batch in 1..=18 {
            let alone = others_give(OTHERS, batch, usize::MAX, ticks);
            let given = others_give(&beside, batch, usize::MAX, ticks);
            assert_eq!(given, alone, "{batch} at a time, ticks: {ticks}");
            assert!(alone.concat().len() > 8, "{alone:?}");
        }
        for cut in 0..18 {
            let alone = others_give(OTHERS, 1, cut, ticks);
            let given = others_give(&beside, 1, cut, ticks);
            assert_eq!(given, alone, "restored before event {cut}, ticks: {ticks}");
        }
    }
}

/// One call gives in the order of the clock what the streams that wait and
/// the others give: one close after another, those of one instant as the
/// program declares the streams, and what an event gives level by level.
#[test]
fn a_call_gives_in_one_order_what_all_the_streams_give() {
    let text = "
stream Early = Failed
    .window(1m)
    .aggregate(n: count())
    .emit(n: n)
"
    .to_string()
        + TAKEOVER
        + "
stream Late = Failed
    .window(1m)
    .aggregate(n: count())
    .emit(n: n)

stream Half = Failed
    .window(30s)
    .aggregate(n: count())
    .emit(n: n)

stream Raw = Login.emit(ip: ip)

stream Again = Raw.emit(ip: ip)
";
    let mut program = Program::compile(&text).unwrap();
    assert!(fed(&mut program, BURST)
        .iter()
        .all(|line| line.starts_with("Half@")));
    assert_eq!(
        fed(&mut program, "61 Login ip=x"),
        ["Raw@61 ip=x", "Again@61 ip=x"]
    );
    assert_eq!(
        fed(&mut program, "200 Failed ip=y"),
        [
            "Early@61- n=3",
            "Burst@61- ip=x n=3",
            "Late@61- n=3",
            "Takeover@61 ip=x n=3",
            "Half@80- n=1"
        ]
    );
}

/// A burst of failures that nobody acknowledges, and the first login after it.
const PAGE: &str = "
stream Burst = Failed
    .window(1m)
    .aggregate(n: count())

pattern Unhandled = Burst as b -> NOT Ack within 10m

stream Page = Unhandled.emit(n: b.n)

stream Escalated = Page as p
    -> Login as l
    .within(1h)
    .emit(n: p.n)
";

/// An absence below a window is complete once what can cancel it has come past
/// its deadline: what the window still holds can only start another. What can
/// cancel it and waits to be read holds it back.
#[test]
fn an_absence_waits_for_what_can_cancel_it_alone() {
    let failures = "
        0 Failed
        12 Failed
        72 Failed";
    let mut program = Program::compile(PAGE).unwrap();
    assert!(fed(&mut program, failures).is_empty());
    assert_eq!(fed(&mut program, "690 Ack"), ["Page@660- n=2"]);

    let mut program = Program::compile(PAGE).unwrap();
    fed(&mut program, failures);
    let acks = "
        300 Ack
        690 Ack";
    assert!(fed(&mut program, acks).is_empty());
    assert_eq!(program.waiting().len(), 1);
    assert!(fed(&mut program, "900 Failed").is_empty());

    let events = format!("{failures}\n690 Ack\n900 Failed\n1000 Ack\n1700 Ack\n1800 Login");
    assert_eq!(
        given(PAGE, &events, &["Page", "Escalated"]),
        ["Page@660- n=2", "Escalated@1800 n=2"]
    );
}

/// What a window gives can start an absence, which gives something its
/// `within` later at the soonest: a stream below reads what comes before that
/// as it comes.
#[test]
fn what_starts_an_absence_holds_the_streams_below_no_sooner_than_its_end() {
    let mut program = Program::compile(PAGE).unwrap();
    let events = "
        0 Failed
        680 Failed
        690 Ack";
    assert_eq!(fed(&mut program, events), ["Page@660- n=1"]);
    assert_eq!(fed(&mut program, "800 Login"), ["Escalated@800 n=1"]);

    // Nor does what can only cancel an absence, though it has yet to be read:
    // the window open since 1800 can give something before it.
    let mut program = Program::compile(PAGE).unwrap();
    let events = "
        0 Failed
        1800 Failed
        1860 Ack";
    assert_eq!(fed(&mut program, events), ["Page@660- n=1"]);
    assert_eq!(program.waiting().len(), 1);
    assert_eq!(fed(&mut program, "2400 Login"), ["Escalated@2400 n=1"]);
}

/// A run that has come to the absence that ends it holds the streams below by
/// its deadline, a `within` after what opens it, whatever steps come between.
#[test]
fn a_run_that_an_absence_ends_holds_the_streams_below_by_its_deadline() {
    let vpl = "
stream Burst = Failed
    .window(1m)
    .aggregate(n: count())

stream Seen = Ping
    .window(1m)
    .aggregate(n: count())

pattern Unhandled = Burst as b -> Seen as s -> NOT Ack within 10m

stream Page = Unhandled.emit(n: b.n)

stream Escalated = Page as p
    -> Login as l
    .within(1h)
    .emit(n: p.n)
";
    let events = "
        0 Failed
        120 Failed
        150 Ping
        690 Ping
        720 Login
        1200 Failed
        1260 Ack";
    assert_eq!(
        given(vpl, events, &["Page", "Escalated"]),
        ["Page@660- n=1", "Escalated@720 n=1", "Page@780- n=1"]
    );
}

/// What a later step of a pattern takes can make a match from its own time on:
/// a stream below waits for it, though the clock of what would cancel the
/// match has passed the end of the run.
#[test]
fn what_a_later_step_takes_holds_the_streams_below_from_its_time_on() {
    let vpl = "
stream Seen = Login
    .window(8s)
    .emit(k: k, v: v)

pattern Left = Login as a -> Seen as b -> NOT Logout
    within 5s

stream Alert = Left
    .emit(k: a.k, v: b.v)

stream Near = join(Alert, Door)
    .on(Alert.k == Door.k)
    .window(14s, lag: 0s)
    .emit(k: Alert.k, v: Door.v)
";
    // The login is given on once its window has closed, at the end.
    let events = "
        38 Door k=x v=1
        39 Login k=x v=7
        45 Logout k=x v=0
        54 Door k=x v=2";
    assert_eq!(
        given(vpl, events, &["Alert", "Near"]),
        ["Alert@44 k=x v=7", "Near@44 k=x v=1", "Near@54 k=x v=2"]
    );
}

/// A run that waits for a step gives nothing by itself, and nothing waits for
/// it. Once it has come to the absence that ends it, or has an event of its
/// last closure, it holds the streams below by its deadline.
#[test]
fn a_run_that_waits_for_a_step_holds_nothing() {
    let absence = "Login as a -> Read as b -> NOT Logout within 10m";
    let closure = "Login as a -> all Read as b -> NOT Logout within 10m";
    let last = "Login as a -> all Read as b within 10m";
    for (steps, key, ops) in [
        (absence, "", ""),
        (absence, " partition by k", ""),
        (closure, "", ".longest()"),
        (closure, " partition by k", ".longest()"),
        (last, "", ".longest()"),
        (last, " partition by k", ".subsets()"),
    ] {
        let vpl = format!(
            "
pattern P = {steps}{key}

stream Alert = P
    {ops}
    .emit(v: a.v)

stream Next = merge(Alert, Door)
    .window(1)
    .aggregate(v: last(v))
    .emit(v: v)
"
        );
        let mut program = Program::compile(&vpl).unwrap();
        let events = "
            0 Read k=x v=0
            1 Logout k=x v=0
            60 Login k=x v=1
            720 Door k=x v=2";
        assert_eq!(fed(&mut program, events), ["Next@720 v=2"], "{vpl}");
        let events = "
            800 Login k=x v=3
            810 Read k=x v=0
            1500 Door k=x v=4";
        assert!(fed(&mut program, events).is_empty(), "{vpl}");
        let events = "
            1510 Logout k=x v=0
            1520 Read k=x v=0";
        assert_eq!(
            fed(&mut program, events),
            ["Alert@1400 v=3", "Next@1400 v=3", "Next@1500 v=4"],
            "{vpl}"
        );
    }
}

/// The results of a stream come out of a call in the order it gives them: here
/// a match for a trend that ends, dated at the end of its run, then one for
/// the mean that ends it, a reading past the `within`, which comes through fewer
/// streams.
#[test]
fn a_stream_s_results_come_out_as_it_gives_them() {
    let vpl = "
stream Mean = Raw
    .window(5s)
    .aggregate(k: last(k), v: last(v))
    .emit(k: k, v: v)

pattern Falling = C as a -> all Mean.decreasing(v) as b
    within 20s

stream Fall = Falling
    .watermark(out_of_order: 20s)
    .emit(k: a.k, v: count(b))

stream Both = join(Mean, Fall)
    .on(Mean.k == Fall.k)
    .window(60s)
    .emit(v: Mean.v)
";
    let mut program = Program::compile(vpl).unwrap();
    let events = "
        50 C k=y v=999
        50 Raw k=y v=950
        58 Raw k=y v=910
        78 Raw k=y v=960";
    fed(&mut program, events);
    let given = fed(&mut program, "85 Raw k=y v=970");
    let both: Vec<_> = given.iter().filter(|of| of.starts_with("Both")).collect();
    assert_eq!(both, ["Both@70 v=910", "Both@83- v=960"], "{given:?}");
}

/// Events that come from outside under the name of a stream are read in time
/// order among what the stream gives, where an `event` declares that name, and
/// as they come where none does.
#[test]
fn a_stream_s_name_that_an_event_declares_comes_from_outside_too() {
    let vpl = "
stream Quiet = Login
    .partition_by(k)
    .window(session: 5s)
    .aggregate(k: last(k), v: count())
    .emit(k: k, v: v)

stream Next = Quiet as a
    -> Quiet as b
    .within(10s)
    .emit(k: a.k, v: b.v)
";
    let events = "
        3 Login k=x
        9 Quiet k=x v=7
        39 Login k=x";
    let event = |name| format!("event {name}:\n    k: str\n    v: int\n\n");
    let declared = event("Login") + &event("Quiet") + vpl;
    assert_eq!(given(&declared, events, &["Next"]), ["Next@9 k=x v=7"]);
    assert!(given(vpl, events, &["Next"]).is_empty());
}

/// What a window gives finds the clocks no further than its own time, however
/// far the event that closes it has moved them: the run that waits for it is
/// not over.
#[test]
fn what_a_window_gives_finds_the_run_that_waits_for_it() {
    let vpl = "
stream Burst = Failed
    .window(1m)
    .aggregate(n: count())

stream Followed = Login as l
    -> Burst as b
    .within(1m)
    .emit(n: b.n)
";
    let events = "
        0 Failed
        30 Login
        600 Failed
        601 Login";
    assert_eq!(
        given(vpl, events, &["Followed"]),
        ["Followed@60- n=1", "Followed@660- n=1"]
    );
}

/// So does what the windows of many keys give at once, of a source that lags,
/// though the stream has read past the end of the runs: they are over once the
/// clock of that source has passed them, and it moves after what it closes.
#[test]
fn what_many_windows_give_finds_the_runs_that_wait_for_it() {
    let vpl = "
stream Burst = Failed
    .partition_by(k)
    .window(1m)
    .aggregate(k: last(k), n: count())
    .emit(k: k, n: n)

stream Followed = Login as l
    -> Burst where k == l.k as b
    .within(1m)
    .emit(k: l.k, n: b.n)
";
    let of_each_key = |at: u32, ty: &str| {
        let events = (0..20).map(|k| format!("{at} {ty} k={k}\n"));
        events.collect::<String>()
    };
    let logins = of_each_key(30, "Login") + "200 Login k=0\n";
    let mut program = Program::compile(vpl).unwrap();
    assert!(fed(&mut program, &(logins + &of_each_key(5, "Failed"))).is_empty());
    let given = fed(&mut program, "600 Failed k=0");
    let followed = given
        .iter()
        .filter(|given| given.starts_with("Followed@65- "));
    assert_eq!(followed.count(), 20, "{given:?}");
}

/// A count of failures a minute, which holds what reads `Both` back, and what
/// `others` give beside it.
fn beside_a_burst(others: &str) -> String {
    format!(
        "
stream Burst = Failed
    .window(1m)
    .aggregate(n: count())
    .emit(k: \"all\", v: n)
{others}"
    )
}

/// At one instant a result comes after what it is made of, whenever the event
/// that completes it is dated: here a payment that comes six seconds behind.
#[test]
fn at_one_instant_a_result_comes_after_what_it_is_made_of() {
    let events = "
        0 Failed k=a v=1
        600 Order k=x v=1
        594 Payment k=x v=7
        660 Failed k=a v=1
        666 Payment k=x v=9";
    let settled = "
stream Both = merge(Burst, Paid)
    .emit(k: k, v: v)

stream Settled = Order as o
    -> Both where k == o.k as p
    .within(1h)
    .emit(k: p.k, v: p.v)
";
    // A join, and a pattern that takes its events in any order.
    for paid in [
        "
stream Paid = join(Order, Payment)
    .on(Order.k == Payment.k)
    .window(5m)
    .emit(k: Order.k, v: Payment.v)
",
        "
pattern Pair = (Order as o and Payment as p) within 5m

stream Paid = Pair
    .emit(k: o.k, v: p.v)
",
    ] {
        let vpl = beside_a_burst(&format!("{paid}{settled}"));
        assert_eq!(given(&vpl, events, &["Settled"]), ["Settled@600 k=x v=7"]);
    }

    // An outer join gives the order in its pair, dated as the order, and not
    // alone.
    let orders = "
stream Orders = left_join(Order, Payment)
    .on(Order.k == Payment.k)
    .window(5m)
    .emit(k: Order.k, v: coalesce(Payment.v, 0))

stream Seen = Burst as b
    -> Orders as o
    .within(1h)
    .emit(k: o.k, v: o.v)
";
    let vpl = beside_a_burst(orders);
    assert_eq!(given(&vpl, events, &["Seen"]), ["Seen@600 k=x v=7"]);
}

/// What a window gives late is no other: joined to an order that came before
/// it, it comes after that order.
#[test]
fn what_a_late_close_completes_comes_after_what_it_is_made_of() {
    let others = "
stream Alert = Refused
    .partition_by(k)
    .window(1m)
    .aggregate(k: last(k), n: count())

stream Hit = join(Alert, Order)
    .on(Alert.k == Order.k)
    .window(5m)
    .emit(k: Order.k, v: Alert.n)

stream Both = merge(Burst, Hit)
    .emit(k: k, v: v)

stream Stopped = Order as o
    -> Both where k == o.k as h
    .within(1h)
    .emit(k: h.k, v: h.v)
";
    let events = "
        0 Failed k=a v=1
        600 Order k=x v=1
        530 Refused k=x v=1
        660 Refused k=y v=1
        661 Failed k=a v=1";
    assert_eq!(
        given(&beside_a_burst(others), events, &["Stopped"]),
        ["Stopped@600 k=x v=1"]
    );
}

/// What a stream gives comes out in the order it gives it, though the event
/// that makes the later result is dated before the one that makes the first.
#[test]
fn results_of_events_that_lag_come_out_in_time_order() {
    let others = "
stream Paid = join(Order, Payment)
    .on(Order.k == Payment.k)
    .window(5m)
    .emit(k: Order.k, v: Payment.v)

stream Both = merge(Burst, Paid)
    .emit(k: k, v: v)

stream Known = left_join(Both, Name)
    .on(Both.k == Name.k)
    .window(5m)
    .emit(k: Both.k, v: Both.v)
";
    let events = "
        0 Failed k=a v=1
        0 Name k=all v=1
        596 Name k=x v=1
        597 Name k=y v=1
        597 Order k=x v=1
        598 Payment k=x v=3
        600 Order k=y v=1
        594 Payment k=y v=7
        660 Failed k=a v=1";
    let mut program = Program::compile(&beside_a_burst(others)).unwrap();
    let mut known = fed(&mut program, events);
    known.retain(|emit| emit.starts_with("Known"));
    assert_eq!(
        known,
        [
            "Known@60- k=all v=1",
            "Known@598 k=x v=3",
            "Known@600 k=y v=7"
        ]
    );
}

/// Of what two closes give at one instant, a stream reads first what the one
/// due first gives, whichever closed first and however the program declares
/// them.
#[test]
fn at_one_instant_what_the_close_due_first_gives_comes_first() {
    let others = "
pattern Silence = Start as s -> NOT Stop within 5m

stream Quiet = Silence.emit(k: \"x\", v: 1)

stream Alert = Refused
    .partition_by(k)
    .window(1m)
    .aggregate(k: last(k), n: count())

stream Hit = join(Alert, Order)
    .on(Alert.k == Order.k)
    .window(5m)
    .emit(k: Order.k, v: 2)

stream Other = merge(Quiet, Hit)
    .emit(k: k, v: v)

stream First = Burst as b
    -> Other as o
    .within(1h)
    .emit(k: o.k, v: o.v)
";
    let events = "
        0 Failed k=a v=1
        300 Start
        600 Order k=x v=1
        530 Refused k=x v=1
        610 Stop
        660 Refused k=y v=1
        661 Failed k=a v=1";
    assert_eq!(
        given(&beside_a_burst(others), events, &["First"]),
        ["First@600 k=x v=2"]
    );
}
