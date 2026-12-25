//! When events came, as their host says it (`Program::feed_at`,
//! `Program::feed_json_at`). An event is never read at a time later than its
//! arrival, and silence is counted on the arrivals: a backlog read at once,
//! whatever the ticks in it, and a program stopped and restored anywhere, give
//! what the live run gives.

use std::collections::BTreeMap;
use std::time::Duration;

use chrono::{SecondsFormat, TimeDelta};
use serde_json::{json, Value};
use varpulis_engine::{
    CompileOptions, DateTime, Emit, Error, Event, LossCounters, Program, TimeHint, TimerClock, Utc,
};
use varpulis_runtime::codec;
use varpulis_runtime::persistence::EngineCheckpoint;

/// 2026-12-01T10:00:00Z, when the first event comes in most of these tests.
fn t0() -> DateTime<Utc> {
    at("2026-12-01T10:00:00Z")
}

fn at(rfc3339: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(rfc3339).unwrap().to_utc()
}

fn ms(n: i64) -> TimeDelta {
    TimeDelta::milliseconds(n)
}

/// `vpl`, whose timers, when it has some, `clock` moves.
fn compile_by(clock: TimerClock, vpl: &str) -> Program {
    let options = CompileOptions::new().timer_clock(clock);
    Program::compile_with(vpl, &options).unwrap_or_else(|e| panic!("{vpl}\n{e}"))
}

fn compile(vpl: &str) -> Program {
    compile_by(TimerClock::Host, vpl)
}

/// The counters that are not at 0.
fn counted(losses: &LossCounters) -> BTreeMap<&'static str, u64> {
    losses.iter().filter(|(_, n)| *n > 0).collect()
}

/// `S @2500 k=1 n=3`: each result, its time in milliseconds after `from`, and
/// its fields.
fn shown(emits: &[Emit], from: DateTime<Utc>) -> Vec<String> {
    let line = |emit: &Emit| {
        let after = (emit.event.timestamp - from).num_milliseconds();
        let fields = emit.event.data.iter();
        let fields = fields.map(|(name, value)| format!(" {name}={value}"));
        format!("{} @{after}{}", emit.stream, fields.collect::<String>())
    };
    emits.iter().map(line).collect()
}

// ---------------------------------------------------------------------------
// The time of an event
// ---------------------------------------------------------------------------

/// Where an event is read, from the time its payload is written against.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Read {
    /// So many milliseconds after it.
    At(i64),
    /// When it came.
    Arrival,
}

/// A payload, a time that its host knows of it, and where it is read: with its
/// arrival, without one, and without one under an idle grace. Then what is
/// counted, in the same order.
struct Row {
    says: &'static str,
    /// What `@timestamp` holds: milliseconds after the arrival, or a text.
    field: Option<Result<i64, &'static str>>,
    hint: Hint,
    read: [Read; 3],
    counted: [&'static [&'static str]; 3],
}

#[derive(Clone, Copy)]
enum Hint {
    None,
    Fallback(i64),
    Override(i64),
}

const DAY: i64 = 86_400_000;

/// Every way an event gets its time. The clock of the machine stands for the
/// arrival where the host gives none: an event ahead of it keeps its time
/// without an idle grace, and is read at that clock with one.
const ROWS: &[Row] = &{
    use Read::{Arrival, At};
    const AHEAD: &[&str] = &["times_ahead"];
    const UNREADABLE: &[&str] = &["times_unreadable"];
    const REPLACED: &[&str] = &["times_unreadable_replaced"];
    const REPLACED_AHEAD: &[&str] = &["times_ahead", "times_unreadable_replaced"];
    const NONE: [&[&str]; 3] = [&[], &[], &[]];
    [
        Row {
            says: "a field, a minute before",
            field: Some(Ok(-60_000)),
            hint: Hint::None,
            read: [At(-60_000); 3],
            counted: NONE,
        },
        Row {
            says: "a field, ten days before",
            field: Some(Ok(-10 * DAY)),
            hint: Hint::None,
            read: [At(-10 * DAY); 3],
            counted: NONE,
        },
        Row {
            says: "a field, half a minute ahead",
            field: Some(Ok(30_000)),
            hint: Hint::None,
            read: [Arrival, At(30_000), Arrival],
            counted: NONE,
        },
        Row {
            says: "a field, a day ahead",
            field: Some(Ok(DAY)),
            hint: Hint::None,
            read: [Arrival, At(DAY), Arrival],
            counted: [AHEAD, &[], AHEAD],
        },
        Row {
            says: "nothing",
            field: None,
            hint: Hint::None,
            read: [Arrival; 3],
            counted: NONE,
        },
        Row {
            says: "a field that is no time",
            field: Some(Err("yesterday")),
            hint: Hint::None,
            read: [Arrival; 3],
            counted: [UNREADABLE; 3],
        },
        Row {
            says: "a hint for want of a field",
            field: None,
            hint: Hint::Fallback(-60_000),
            read: [At(-60_000); 3],
            counted: NONE,
        },
        Row {
            says: "a hint a day ahead, for want of a field",
            field: None,
            hint: Hint::Fallback(DAY),
            read: [Arrival, At(DAY), Arrival],
            counted: [AHEAD, &[], AHEAD],
        },
        Row {
            says: "a hint, for a field that is no time",
            field: Some(Err("yesterday")),
            hint: Hint::Fallback(-60_000),
            read: [At(-60_000); 3],
            counted: [REPLACED; 3],
        },
        Row {
            says: "a hint a day ahead, for a field that is no time",
            field: Some(Err("yesterday")),
            hint: Hint::Fallback(DAY),
            read: [Arrival, At(DAY), Arrival],
            counted: [REPLACED_AHEAD, REPLACED, REPLACED_AHEAD],
        },
        Row {
            says: "a hint that the field goes before",
            field: Some(Ok(-60_000)),
            hint: Hint::Fallback(DAY),
            read: [At(-60_000); 3],
            counted: NONE,
        },
        Row {
            says: "a hint in place of a field a day ahead",
            field: Some(Ok(DAY)),
            hint: Hint::Override(-60_000),
            read: [At(-60_000); 3],
            counted: NONE,
        },
        Row {
            says: "a hint a day ahead in place of a field",
            field: Some(Ok(-60_000)),
            hint: Hint::Override(DAY),
            read: [Arrival, At(DAY), Arrival],
            counted: [AHEAD, &[], AHEAD],
        },
    ]
};

const READ: &str = "stream Read = E\n    .emit(n: n)\n";

impl Row {
    fn payload(&self, from: DateTime<Utc>) -> Value {
        let mut payload = json!({ "n": 1 });
        match self.field {
            None => {}
            Some(Ok(after)) => {
                let time = (from + ms(after)).to_rfc3339_opts(SecondsFormat::Nanos, true);
                payload["@timestamp"] = time.into();
            }
            Some(Err(text)) => payload["@timestamp"] = text.into(),
        }
        payload
    }

    fn hint(&self, from: DateTime<Utc>) -> TimeHint {
        match self.hint {
            Hint::None => TimeHint::None,
            Hint::Fallback(after) => TimeHint::Fallback(from + ms(after)),
            Hint::Override(after) => TimeHint::Override(from + ms(after)),
        }
    }

    /// `event` is read where the row says for the `way` it came, between the
    /// two readings of the clock `came` when it is read at its arrival, and
    /// counts what the row says.
    fn check(&self, way: usize, emits: &[Emit], came: [DateTime<Utc>; 2], program: &Program) {
        let says = format!("{}, way {way}, from {}", self.says, came[0]);
        assert_eq!(emits.len(), 1, "{says}");
        let read = emits[0].event.timestamp;
        match self.read[way] {
            Read::At(after) => assert_eq!(read, came[0] + ms(after), "{says}"),
            Read::Arrival => assert!(came[0] <= read && read <= came[1], "{says}: {read}"),
        }
        let marked = emits[0].event.data.contains_key("@time_unreadable");
        let unreadable = self.counted[way].contains(&"times_unreadable");
        assert_eq!(marked, unreadable, "{says}");
        let losses = program.losses();
        let counted: Vec<&str> = counted(&losses).into_keys().collect();
        assert_eq!(counted, self.counted[way], "{says}");
    }
}

/// The time of an event is that of its hint or of its fields, as without an
/// arrival, but never later than its arrival, and its arrival when it has none.
/// An event more than a minute ahead counts.
#[test]
fn an_event_is_read_no_later_than_it_came() {
    for row in ROWS {
        for came in [
            "1931-05-06T07:08:09.123456789Z",
            "1969-12-31T23:59:59.999Z",
            "2026-12-01T10:00:00Z",
            "2241-01-01T00:00:00Z",
        ] {
            let came = at(came);
            let json = row.payload(came).to_string();
            for grace in [None, Some(Duration::from_secs(5))] {
                let mut program = compile(READ);
                program.set_idle_grace(grace);
                let hint = row.hint(came);
                let emits = program.feed_json_at("E", json.as_bytes(), hint, came);
                row.check(0, &emits.unwrap(), [came; 2], &program);
            }
        }
        for (way, grace) in [(1, None), (2, Some(Duration::from_secs(5)))] {
            let mut program = compile(READ);
            program.set_idle_grace(grace);
            let now = Utc::now();
            let (json, hint) = (row.payload(now).to_string(), row.hint(now));
            let emits = program.feed_json_with_time("E", json.as_bytes(), hint);
            row.check(way, &emits.unwrap(), [now, Utc::now()], &program);
        }
    }
}

/// `feed_at` holds the time of an event that the host built the same way.
#[test]
fn an_event_the_host_built_is_held_to_its_arrival() {
    let cases = [
        (-60_000, -60_000, 0),
        (30_000, 0, 0),
        (60_000, 0, 0),
        (60_001, 0, 1),
    ];
    for (stamped, read, ahead) in cases {
        let mut program = compile(READ);
        let event = Event::new("E").with_field("n", 1i64);
        let event = event.with_timestamp(t0() + ms(stamped));
        let emits = program.feed_at(event, t0()).unwrap();
        assert_eq!(shown(&emits, t0()), [format!("Read @{read} n=1")]);
        assert_eq!(program.losses().times_ahead, ahead, "{stamped}");
    }
}

/// An event that its host stamps outside the range of the clocks has no usable
/// time, nor has one that it marks so: it is read when it came, also where the
/// timers of the program read its time first.
#[test]
fn an_event_that_the_host_stamps_outside_the_clocks_has_no_usable_time() {
    let beside_a_timer = format!("{READ}\nstream Beat = timer(1h)\n    .emit(beat: true)\n");
    let stamped = |time| Event::new("E").with_field("n", 1i64).with_timestamp(time);
    let year_1000 = stamped(at("1000-01-01T00:00:00Z"));
    let year_3000 = stamped(at("3000-01-01T00:00:00Z"));
    let marked = stamped(t0() - ms(DAY)).with_field("@time_unreadable", true);
    for vpl in [READ, &beside_a_timer] {
        for grace in [None, Some(Duration::from_secs(5))] {
            for (event, told) in [
                (&year_1000, true),
                (&year_3000, true),
                (&marked, true),
                (&year_1000, false),
                (&year_3000, false),
            ] {
                let mut program = compile_by(TimerClock::EventTime, vpl);
                program.set_idle_grace(grace);
                let now = Utc::now();
                let (emits, came) = if told {
                    (program.feed_at(event.clone(), t0()), [t0(); 2])
                } else {
                    (program.feed(event.clone()), [now, Utc::now()])
                };
                let read = &emits.unwrap()[0].event;
                let says = format!("{grace:?}, {told}, {event:?}: {read:?}");
                assert!(
                    came[0] <= read.timestamp && read.timestamp <= came[1],
                    "{says}"
                );
                assert!(read.data.contains_key("@time_unreadable"), "{says}");
                let losses = counted(&program.losses());
                assert_eq!(losses, BTreeMap::from([("times_unreadable", 1)]), "{says}");
            }
        }
    }
}

/// An event with no usable time is placed at the latest time read of its type,
/// else of any type, as without an arrival, and never after it came.
#[test]
fn an_unreadable_time_is_placed_no_later_than_the_arrival() {
    let bad = br#"{"n": 2, "@timestamp": "yesterday"}"#;
    // (type read before, when it came, when the unreadable one comes) => place.
    for (before, came, comes, place) in [
        ("E", 1_000, 5_000, 1_000),
        ("Other", 1_000, 5_000, 1_000),
        ("E", 9_000, 5_000, 5_000),
        ("Other", 9_000, 5_000, 5_000),
    ] {
        let mut program =
            compile("stream Read = E\n    .emit(n: n)\nstream Others = Other\n    .emit(n: n)\n");
        let good = Event::new(before).with_field("n", 1i64);
        let came = t0() + ms(came);
        program.feed_at(good.with_timestamp(came), came).unwrap();
        let emits = program.feed_json_at("E", bad, TimeHint::None, t0() + ms(comes));
        let emits = emits.unwrap();
        assert_eq!(
            emits[0].event.timestamp,
            t0() + ms(place),
            "{before} {came}"
        );
        assert_eq!(program.losses().times_unreadable, 1);
        assert_eq!(program.losses().times_ahead, 0);
    }
}

/// What a rule reads of the time of an event, by its name, by its key or in the
/// map of the event, is the time it was held to. The arrival is no field of it.
#[test]
fn a_rule_reads_the_time_that_an_event_was_held_to() {
    let mut program = compile(
        "stream Paid = Order as o -> Payment where timestamp - o.timestamp < 2000 as p\n    \
         .within(1h)\n    .emit(at: o.timestamp, by_key: o[\"timestamp\"], whole: o, paid: \
         p.timestamp)\n",
    );
    let ahead = (t0() + ms(DAY)).timestamp_millis();
    let mut feed = |ty: &str, stamped: i64, came: i64| {
        let payload = json!({ "id": 7, "timestamp": stamped }).to_string();
        let came = t0() + ms(came);
        let emits = program.feed_json_at(ty, payload.as_bytes(), TimeHint::None, came);
        emits.unwrap()
    };
    assert!(feed("Order", ahead, 0).is_empty());
    let emits = feed("Payment", ahead + 500, 1_000);
    let came = t0().timestamp_millis();
    let paid = emits[0].to_json();
    let order = json!({ "id": 7, "timestamp": came, "event_type": "Order" });
    assert_eq!(paid["at"], came);
    assert_eq!(paid["by_key"], came);
    assert_eq!(paid["whole"], order);
    assert_eq!(paid["paid"], came + 1_000);
}

// ---------------------------------------------------------------------------
// Inputs, and the ways to give them
// ---------------------------------------------------------------------------

/// What a host does, at a time it knows.
#[derive(Clone, Debug)]
enum Step {
    /// An event of a type comes: its payload.
    Feed(&'static str, Value),
    /// One comes, and the host does not say when.
    Untold(&'static str, Value),
    /// Nothing came until then.
    Tick,
    /// The host fires its timers.
    Fire,
    /// The program stops, and a new one goes on from its snapshot.
    Stop,
}

type Input = Vec<(DateTime<Utc>, Step)>;

/// An event of type `ty` that comes `came` milliseconds after [`t0`], stamped
/// `stamped` after it.
fn event(ty: &'static str, came: i64, stamped: i64, fields: Value) -> (DateTime<Utc>, Step) {
    let mut payload = fields;
    let time = (t0() + ms(stamped)).to_rfc3339_opts(SecondsFormat::Millis, true);
    payload["@timestamp"] = time.into();
    (t0() + ms(came), Step::Feed(ty, payload))
}

fn tick(at: i64) -> (DateTime<Utc>, Step) {
    (t0() + ms(at), Step::Tick)
}

fn give(program: &mut Program, (at, step): &(DateTime<Utc>, Step)) -> Vec<Emit> {
    match step {
        Step::Feed(ty, payload) => {
            let json = payload.to_string();
            let given = program.feed_json_at(ty, json.as_bytes(), TimeHint::None, *at);
            given.unwrap()
        }
        Step::Untold(ty, payload) => {
            let json = payload.to_string();
            program.feed_json(ty, json.as_bytes()).unwrap()
        }
        Step::Tick => program.tick_at(*at).unwrap(),
        Step::Fire => program.fire_due(*at).unwrap(),
        Step::Stop => unreachable!("done by `go_on`"),
    }
}

/// What each step gives.
fn by_step(program: &mut Program, input: &Input) -> Vec<Vec<String>> {
    let steps = input.iter();
    steps
        .map(|step| shown(&give(program, step), t0()))
        .collect()
}

/// `input` one step after another, stopped after each: a new program, or the one
/// stopped the time before, goes on from the snapshot, its idle grace set
/// before the restore or after it.
fn stopped_at_every_cut(
    (clock, vpl): (TimerClock, &str),
    grace: Duration,
    input: &Input,
) -> Vec<Vec<String>> {
    let fresh = || {
        let mut program = compile_by(clock, vpl);
        program.set_idle_grace(Some(grace));
        program
    };
    let (mut program, mut other) = (fresh(), fresh());
    let mut out = Vec::new();
    for (i, step) in input.iter().enumerate() {
        out.push(shown(&give(&mut program, step), t0()));
        let snapshot = program.snapshot().unwrap();
        if i % 2 == 0 {
            other.set_idle_grace(None);
        }
        other.restore(&snapshot).unwrap();
        other.set_idle_grace(Some(grace));
        std::mem::swap(&mut program, &mut other);
    }
    out
}

// ---------------------------------------------------------------------------
// One clock ahead
// ---------------------------------------------------------------------------

/// Logins counted by minute and by host, and orders that wait for a payment.
const BY_HOST: &str = "\
stream PerMinute = Login
    .partition_by(host)
    .window(1m)
    .aggregate(host: last(host), logins: count())
    .emit(host: host, logins: logins)

pattern Open = Order as o -> NOT Payment where id == o.id
    within 10s

stream Unpaid = Open
    .emit(id: o.id)
";

/// Three hosts log in every 20 seconds, and an order comes every 20 seconds,
/// paid 3 seconds later but for one in five. The clocks of the third host, and
/// of what stamps one payment, are `ahead` by so much.
fn logins_and_orders(ahead: i64) -> Input {
    let mut input = Vec::new();
    for i in 0..30 {
        let came = i * 20_000;
        for host in 0..3 {
            let came = came + host * 1_000;
            let stamped = if host == 2 { came + ahead } else { came };
            input.push(event("Login", came, stamped, json!({ "host": host })));
        }
        input.push(event(
            "Order",
            came + 4_000,
            came + 4_000,
            json!({ "id": i }),
        ));
        if i % 5 != 4 {
            let came = came + 7_000;
            let stamped = if i == 6 { came + ahead } else { came };
            input.push(event("Payment", came, stamped, json!({ "id": i })));
        }
    }
    input
}

/// A machine whose clock is a day ahead changes no result of the others, nor the
/// call that gives it, with an idle grace or without: what it sends is read when
/// it comes, as if its clock were right.
#[test]
fn a_clock_a_day_ahead_changes_no_result() {
    for grace in [None, Some(Duration::from_mins(1))] {
        let mut runs = [0, DAY].map(|ahead| {
            let mut program = compile(BY_HOST);
            program.set_idle_grace(grace);
            let given = by_step(&mut program, &logins_and_orders(ahead));
            (given, program.losses())
        });
        let [(right, lost_right), (ahead, lost_ahead)] = &mut runs;
        assert_eq!(ahead, right);
        let given = right.concat();
        let of = |stream: &str| given.iter().filter(|line| line.starts_with(stream)).count();
        assert_eq!((of("PerMinute"), of("Unpaid")), (27, 5), "{given:?}");
        assert!(given
            .iter()
            .all(|line| !line.starts_with("PerMinute") || line.ends_with("=3")));
        assert_eq!(counted(lost_right), BTreeMap::new());
        assert_eq!(counted(lost_ahead), BTreeMap::from([("times_ahead", 31)]));
    }
}

/// An event ahead fires no timer before its time, where the events move the
/// clock of the timers.
#[test]
fn a_clock_ahead_fires_no_timer_early() {
    let vpl =
        "stream Beat = timer(1h)\n    .emit(at: timestamp)\nstream Read = E\n    .emit(n: n)\n";
    for grace in [None, Some(Duration::from_secs(10))] {
        let mut program = compile_by(TimerClock::EventTime, vpl);
        program.set_idle_grace(grace);
        let input = vec![
            event("E", 0, 0, json!({ "n": 1 })),
            event("E", 10_000, 10_000 + DAY, json!({ "n": 2 })),
            event("E", 3_599_000, 3_599_000, json!({ "n": 3 })),
            event("E", 3_601_000, 3_601_000 + DAY, json!({ "n": 4 })),
        ];
        let given = by_step(&mut program, &input);
        let counts: Vec<usize> = given.iter().map(Vec::len).collect();
        assert_eq!(counts, [1, 1, 1, 2], "{given:?}");
        assert!(given[3][0].starts_with("Beat @3600000 "), "{given:?}");
        assert_eq!(
            counted(&program.losses()),
            BTreeMap::from([("times_ahead", 2)])
        );
    }
}

// ---------------------------------------------------------------------------
// Silence
// ---------------------------------------------------------------------------

/// An order that no payment follows is given once the clock of the payments is
/// past its delay, as the arrivals and the ticks say it: 10 s after the order,
/// and a grace of 2 s more.
#[test]
fn an_absence_comes_a_grace_after_its_deadline() {
    let order = event("Order", 0, 0, json!({ "id": 7 }));
    let late = vec!["Unpaid @10000 id=7".to_string()];
    let grace = Duration::from_secs(2);
    let login = |came| event("Login", came, came, json!({ "host": 1 }));
    let cases: [(Input, usize); 4] = [
        // Nothing comes: a tick says it.
        (
            vec![order.clone(), tick(12_000), tick(12_001), tick(60_000)],
            2,
        ),
        // An event of a type that has nothing to do with it says it.
        (vec![order.clone(), login(12_000), login(12_001)], 2),
        // An event that came before does not.
        (vec![order.clone(), login(11_000), tick(12_500)], 2),
        // Its payment came long after: what the silence closed goes first.
        (
            vec![
                order,
                event("Payment", 40_000, 9_000, json!({ "id": 7 })),
                tick(90_000),
            ],
            1,
        ),
    ];
    for (input, step) in cases {
        let mut program = compile(BY_HOST);
        program.set_idle_grace(Some(grace));
        let mut given = by_step(&mut program, &input);
        for given in &mut given {
            given.retain(|line| line.starts_with("Unpaid"));
        }
        let mut expected = vec![Vec::new(); input.len()];
        expected[step] = late.clone();
        assert_eq!(given, expected, "{input:?}");
        // Stopped after each step, whatever comes first of the restore and the
        // grace, it goes on.
        let mut stopped = stopped_at_every_cut((TimerClock::Host, BY_HOST), grace, &input);
        for given in &mut stopped {
            given.retain(|line| line.starts_with("Unpaid"));
        }
        assert_eq!(stopped, expected, "{input:?}");
    }
}

/// The payment that comes a grace late is in time for what a silence closes:
/// an arrival tells nothing of the types that spoke since less than the grace.
#[test]
fn an_event_less_than_a_grace_late_is_in_time() {
    let input = vec![
        event("Order", 0, 0, json!({ "id": 7 })),
        event("Login", 11_900, 11_900, json!({ "host": 1 })),
        event("Payment", 11_950, 9_950, json!({ "id": 7 })),
        tick(60_000),
    ];
    let mut program = compile(BY_HOST);
    program.set_idle_grace(Some(Duration::from_secs(2)));
    let given = by_step(&mut program, &input).concat();
    assert!(
        !given.iter().any(|line| line.starts_with("Unpaid")),
        "{given:?}"
    );
}

/// Events that came before the last one, as those of a second partition, or
/// those a bus delivers again, move nothing back, and neither does a tick before
/// the last. What a silence closed stays closed.
#[test]
fn an_arrival_before_the_last_moves_nothing_back() {
    let vpl = "stream PerMinute = Login\n    .window(1m)\n    .aggregate(logins: count())\n    \
               .emit(logins: logins)\n";
    let mut program = compile(vpl);
    program.set_idle_grace(Some(Duration::from_secs(10)));
    let login = |came| event("Login", came, came, json!({}));
    let input = vec![
        login(0),
        login(30_000),
        // It came first and is given last: the silence starts at the other.
        login(1_000),
        tick(69_999),
        tick(70_000),
        tick(50_000),
        // Its minute is over.
        login(31_000),
        login(100_500),
        tick(170_499),
        tick(170_500),
    ];
    let given = by_step(&mut program, &input);
    let mut expected = vec![Vec::new(); input.len()];
    expected[4] = vec!["PerMinute @59999 logins=3".to_string()];
    expected[9] = vec!["PerMinute @160499 logins=1".to_string()];
    assert_eq!(given, expected);
    let losses = counted(&program.losses());
    assert_eq!(losses, BTreeMap::from([("late_events", 1)]));
}

/// A tick or an arrival outside the range of the clocks is refused: nothing
/// moves, and nothing of the event is read.
#[test]
fn a_time_outside_the_range_of_the_clocks_is_refused() {
    let mut program = compile(BY_HOST);
    program.set_idle_grace(Some(Duration::from_secs(2)));
    give(&mut program, &event("Order", 0, 0, json!({ "id": 7 })));
    let payment = Event::new("Payment").with_field("id", 7i64);
    let payment = payment.with_timestamp(t0());
    let too_long = json!({ "id": 7, "note": "x".repeat(300_000) }).to_string();
    for out in [
        DateTime::<Utc>::MAX_UTC,
        DateTime::<Utc>::MIN_UTC,
        at("1677-01-01T00:00:00Z"),
        at("2263-01-01T00:00:00Z"),
    ] {
        for refused in [
            program.tick_at(out),
            program.feed_at(payment.clone(), out),
            program.feed_json_at("Payment", too_long.as_bytes(), TimeHint::None, out),
        ] {
            let refused = refused.unwrap_err();
            assert!(matches!(refused, Error::Time(_)), "{refused}");
        }
    }
    assert_eq!(counted(&program.losses()), BTreeMap::new());
    let given = by_step(&mut program, &vec![tick(12_000), tick(12_001)]);
    assert_eq!(given, [vec![], vec!["Unpaid @10000 id=7".to_string()]]);
}

/// An order that no payment follows within 10 s, and the visits and the beats of
/// a minute.
const WATCHED: &str = "\
pattern Open = Order as o -> NOT Payment where id == o.id
    within 10s

stream Unpaid = Open
    .emit(id: o.id)

stream Logins = Login
    .where(id < 0)
    .emit(id: id)

stream Visits = Visit
    .window(1m)
    .aggregate(n: count())
    .emit(n: n)

stream Beat = timer(5s)

stream Beats = Beat
    .window(1m)
    .aggregate(n: count())
    .emit(n: n)
";

/// A script, a step a line: a type, when its event came, and the time that is
/// stamped on it where that is another; then, after a colon, what the step
/// gives. Times are in seconds after [`t0`], and `?` is an arrival that the
/// host does not say.
fn script(text: &'static str) -> (Input, Vec<Vec<String>>) {
    let secs = |word: &str| {
        let secs: f64 = word.parse().unwrap_or_else(|e| panic!("{word}: {e}"));
        TimeDelta::microseconds((secs * 1e6).round() as i64).num_milliseconds()
    };
    let step = |line: &'static str| {
        let words: Vec<&str> = line.split_whitespace().collect();
        let of = |ty, came, stamped| event(ty, came, stamped, json!({ "id": 7 }));
        match words[..] {
            ["stop"] => (t0(), Step::Stop),
            ["tick", at] => tick(secs(at)),
            ["fire", at] => (t0() + ms(secs(at)), Step::Fire),
            [ty, "?", stamped] => match of(ty, 0, secs(stamped)) {
                (at, Step::Feed(ty, payload)) => (at, Step::Untold(ty, payload)),
                _ => unreachable!(),
            },
            [ty, came] => of(ty, secs(came), secs(came)),
            [ty, came, stamped] => of(ty, secs(came), secs(stamped)),
            _ => panic!("{line}"),
        }
    };
    let gives = |line: &str| {
        let words = line.split(' ').map(|word| match word.strip_prefix('@') {
            Some(at) => format!("@{}", secs(at)),
            None => word.to_string(),
        });
        words.collect::<Vec<_>>().join(" ")
    };
    let lines = text.lines().map(str::trim).filter(|line| !line.is_empty());
    let lines = lines.map(|line| match line.split_once(": ") {
        Some((line, given)) => (step(line), given.split(", ").map(gives).collect()),
        None => (step(line), Vec::new()),
    });
    lines.unzip()
}

/// Each script gives what it says, under a grace of 2 s, and no event of it is
/// late. Where the host says when each event came, so does the program that is
/// stopped after each step.
fn play(scripts: &[(&str, &'static str)]) {
    let grace = Duration::from_secs(2);
    for (says, text) in scripts {
        let (input, expected) = script(text);
        let fresh = || {
            let mut program = compile(WATCHED);
            program.set_idle_grace(Some(grace));
            program
        };
        let mut program = fresh();
        let mut given = Vec::new();
        for step in &input {
            given.push(match step.1 {
                Step::Stop => {
                    let snapshot = program.snapshot().unwrap();
                    program = fresh();
                    program.restore(&snapshot).unwrap();
                    Vec::new()
                }
                _ => shown(&give(&mut program, step), t0()),
            });
        }
        assert_eq!(given, expected, "{says}");
        assert_eq!(program.losses().late_events, 0, "{says}");
        let all_told = |(_, step): &(_, Step)| matches!(step, Step::Feed(..) | Step::Tick);
        if input.iter().all(all_told) {
            let stopped = stopped_at_every_cut((TimerClock::Host, WATCHED), grace, &input);
            assert_eq!(stopped, expected, "{says}, stopped");
        }
    }
}

/// Where the host does not say when an event came, or a snapshot does not, the
/// silence of its type begins with the first time told after it, and takes no
/// clock past the time told, less the grace: what comes in time is not late.
#[test]
fn what_came_without_its_arrival_takes_no_clock_ahead() {
    play(&[
        (
            "a timer fires before the first event of a backlog",
            "fire 10800
             fire 10805
             Login 0
             Login 7200
             fire 10810
             fire 10860
             tick 10870: Beats @10864.999 n=3",
        ),
        (
            "an event comes without its arrival, then a backlog with them",
            "Payment ? 1800
             Login 0
             Login 2100
             Order 2101
             Payment 2103
             tick 2200",
        ),
        (
            "what came before a snapshot without arrivals comes again with them",
            "Payment ? 0
             Payment ? 600
             stop
             Payment 0
             Login 540
             Payment 600
             Order 605
             Payment 608
             tick 700",
        ),
        (
            "a timer fires at a time before the arrivals",
            "fire 0
             fire 5
             Login 100
             fire 10
             tick 72: Beats @64.999 n=2",
        ),
        (
            "one event of a type comes without its arrival, after another",
            "Visit 0
             Visit ? 5
             Login 90
             tick 146
             tick 147: Visits @59.999 n=2",
        ),
    ]);
}

/// A type not read yet is silent since the first event of all came, whether a
/// stream reads its type or not, and a silence of less than the grace moves no
/// clock.
#[test]
fn a_type_not_read_yet_is_silent_since_the_first_event() {
    play(&[
        (
            "the first event is of a type that no stream reads, and came late",
            "Noise 5 0
             Order 6
             tick 23
             tick 24: Unpaid @16 id=7",
        ),
        (
            "an order comes later than its payment was to come",
            "Payment 60 58
             Order 60 10: Unpaid @20 id=7",
        ),
    ]);
}

/// A time told before the last one moves nothing back, neither the silence of a
/// type, nor its clock, nor that of the types not read yet. An order that comes
/// behind it waits as much longer.
#[test]
fn a_time_told_before_the_last_moves_no_clock_back() {
    play(&[
        (
            "a visit that came before the last one, which came late",
            "Visit 30 10
             Visit 0
             tick 81
             tick 82: Visits @59.999 n=2",
        ),
        (
            "an order that came before the last payment",
            "Order 0
             Payment 20: Unpaid @10 id=7
             Order 10 0
             tick 25
             tick 40: Unpaid @10 id=7",
        ),
        (
            "an order that came before the last tick, and no payment ever",
            "Login 0
             tick 40
             Order 20
             tick 50
             tick 51: Unpaid @30 id=7",
        ),
    ]);
}

/// A silence is that of the arrivals that the program holds: one that it holds
/// no more, for a snapshot put back since, an event read or a grace taken away,
/// does not come back with the grace.
#[test]
fn a_silence_that_a_program_holds_no_more_does_not_come_back() {
    let grace = Some(Duration::from_secs(2));
    let paid = |told: bool| {
        let mut program = compile(WATCHED);
        program.set_idle_grace(grace);
        let (mut input, _) = script("Payment 0\nPayment ? 0");
        give(&mut program, &input.swap_remove(usize::from(!told)));
        program
    };
    let [told, untold] = [true, false].map(|told| paid(told).snapshot().unwrap());
    // Two snapshots, or one, put back before the grace is set.
    let restored = |snapshots: &[&Vec<u8>]| {
        let mut program = compile(WATCHED);
        for snapshot in snapshots {
            program.restore(snapshot).unwrap();
        }
        program
    };
    let mut again = paid(true);
    again.restore(&untold).unwrap();
    let mut read_since = restored(&[&told]);
    give(&mut read_since, &script("Login 1").0[0]);
    let mut without = paid(true);
    without.set_idle_grace(None);
    for (says, mut program, kept) in [
        ("the program that was told", paid(true), true),
        ("its snapshot", restored(&[&told]), true),
        ("another snapshot in its place", again, false),
        ("a second snapshot", restored(&[&told, &untold]), false),
        ("an event read since", read_since, false),
        ("a grace taken away", without, false),
    ] {
        program.set_idle_grace(grace);
        let (input, _) = script("Order 100\ntick 113\ntick 212\ntick 213");
        let given = by_step(&mut program, &input);
        let at = given.iter().position(|given| !given.is_empty());
        assert_eq!(at, Some(if kept { 1 } else { 3 }), "{says}: {given:?}");
    }
}

/// What a `timer()` fires is stamped when it is due, however far from the clock
/// of the machine, and where the host says of no event when it came, its type is
/// silent by that clock from when it fired.
#[test]
fn a_timer_of_the_host_is_held_to_no_other_clock() {
    let vpl = format!("{WATCHED}\nstream Seen = Beat\n    .emit(beat: true)\n");
    for from in [t0(), at("2100-01-01T00:00:00Z")] {
        let mut program = compile(&vpl);
        program.set_idle_grace(Some(Duration::from_mins(1)));
        program.fire_due(from).unwrap();
        let beat = program.fire_due(from + ms(5_000)).unwrap();
        assert_eq!(shown(&beat, from), ["Seen @5000 beat=true"]);
        assert_eq!(program.tick().unwrap().len(), 0, "{from}");
        assert_eq!(counted(&program.losses()), BTreeMap::new());
    }
}

/// The type of a timer that the events fire is never silent: its next event
/// comes with one of theirs, and none is late, whatever the ticks and the stops
/// in between.
#[test]
fn a_timer_that_the_events_fire_is_never_silent() {
    let vpl = "stream Beat = timer(1m)\n\nstream Beats = Beat\n    .window(5s)\n    \
               .aggregate(n: count())\n    .emit(n: n)\n\nstream Logins = Login\n    \
               .where(id < 0)\n    .emit(id: id)\n";
    let grace = Duration::from_secs(10);
    let logins = (0..10).map(|i| event("Login", i * 75_000, i * 75_000, json!({ "id": 7 })));
    let ticked = logins
        .clone()
        .zip((0..10).map(|i| tick(i * 75_000 + 60_000)));
    let ticked = ticked.flat_map(<[_; 2]>::from).collect();
    for input in [logins.collect(), ticked] {
        let mut program = compile_by(TimerClock::EventTime, vpl);
        program.set_idle_grace(Some(grace));
        let given = by_step(&mut program, &input);
        let stopped = stopped_at_every_cut((TimerClock::EventTime, vpl), grace, &input);
        assert_eq!(stopped, given);
        let last = shown(&program.end_of_input().unwrap(), t0());
        let beats = [given.concat(), last].concat();
        assert_eq!(beats.len(), 9, "{beats:?}");
        assert!(beats.iter().all(|beat| beat.ends_with(" n=1")), "{beats:?}");
        assert_eq!(program.losses().late_events, 0);
    }
}

/// The events that a timer of the host's clock gives tell nothing of the
/// silence of the other types: a host fires its timers while it has a backlog
/// to read.
#[test]
fn a_timer_of_the_host_tells_no_silence() {
    let vpl = format!("{BY_HOST}\nstream Beat = timer(1h)\n    .emit(beat: true)\n");
    let mut program = compile(&vpl);
    program.set_idle_grace(Some(Duration::from_secs(2)));
    program.fire_due(t0()).unwrap();
    give(&mut program, &event("Order", 0, 0, json!({ "id": 7 })));
    let beat = program.fire_due(t0() + ms(3_600_000)).unwrap();
    assert_eq!(shown(&beat, t0()), ["Beat @3600000 beat=true"]);
    let paid = give(
        &mut program,
        &event("Payment", 5_000, 5_000, json!({ "id": 7 })),
    );
    assert_eq!(shown(&paid, t0()), Vec::<String>::new());
    let unpaid = give(&mut program, &tick(3_700_000));
    assert_eq!(
        shown(&unpaid, t0()),
        Vec::<String>::new(),
        "the payment was in time"
    );
}

/// A snapshot keeps the arrivals under an idle grace alone, where something goes
/// by them. They ask for no later version: an engine that has no place for them
/// counts silence from its restore. An order that waits for its payment is an
/// event to hold, as a payment read before its order, and a snapshot that has one
/// is of version 3.
#[test]
fn a_snapshot_keeps_the_arrivals_under_an_idle_grace() {
    for grace in [None, Some(Duration::from_secs(2))] {
        let paid: &[&str] = &["Order", "Payment"];
        for (types, version) in [(paid, 2), (&paid[..1], 3), (&paid[1..], 3)] {
            let mut program = compile(BY_HOST);
            program.set_idle_grace(grace);
            for ty in types {
                give(&mut program, &event(ty, 0, 0, json!({ "id": 7 })));
            }
            let snapshot = program.snapshot().unwrap();
            let read: EngineCheckpoint = codec::deserialize(&snapshot).unwrap();
            let of = format!("{types:?}, {grace:?}");
            assert_eq!(read.version, version, "{of}");
            assert_eq!(read.waiting.is_some(), grace.is_some(), "{of}");
            let mut restored = compile(BY_HOST);
            restored.set_idle_grace(grace);
            restored.restore(&snapshot).unwrap();
        }
    }
}

/// A host that gives no arrival has its silence counted from the restore: the
/// snapshot says nothing of it, and the clock of the machine tells it. Nothing
/// of the snapshot names arrivals then.
#[test]
fn without_an_arrival_the_silence_starts_with_the_restore() {
    let grace = Some(Duration::from_secs(2));
    let mut program = compile(BY_HOST);
    program.set_idle_grace(grace);
    let order = json!({ "id": 7, "@timestamp": t0().to_rfc3339() }).to_string();
    assert!(program
        .feed_json("Order", order.as_bytes())
        .unwrap()
        .is_empty());
    let snapshot = program.snapshot().unwrap();
    assert!(!String::from_utf8_lossy(&snapshot).contains("silence"));
    let mut restored = compile(BY_HOST);
    restored.restore(&snapshot).unwrap();
    restored.set_idle_grace(grace);
    let from = Utc::now();
    let after = |secs| from + Duration::from_secs(secs);
    assert!(restored.tick_at(after(11)).unwrap().is_empty());
    let unpaid = restored.tick_at(after(13)).unwrap();
    assert_eq!(shown(&unpaid, t0()), ["Unpaid @10000 id=7"]);
}

/// A host that starts to give arrivals in the middle of what it has to read, on
/// a snapshot that has none: silence counts from the first arrival it gives. A
/// type read before goes on from its clock, and one not read yet from the first
/// event that comes with its arrival.
#[test]
fn the_first_arrival_told_starts_a_silence_that_a_snapshot_does_not_say() {
    let grace = Some(Duration::from_secs(2));
    for (paid_before, past) in [(false, 12_000), (true, 17_000)] {
        let mut program = compile(BY_HOST);
        program.set_idle_grace(grace);
        let time = t0().to_rfc3339();
        if paid_before {
            let payment = json!({ "id": 3, "@timestamp": time }).to_string();
            program.feed_json("Payment", payment.as_bytes()).unwrap();
        }
        let order = json!({ "id": 7, "@timestamp": time }).to_string();
        program.feed_json("Order", order.as_bytes()).unwrap();
        let snapshot = program.snapshot().unwrap();
        let mut restored = compile(BY_HOST);
        restored.restore(&snapshot).unwrap();
        restored.set_idle_grace(grace);
        let login = |came| event("Login", came, came, json!({ "host": 1 }));
        let input = vec![login(5_000), login(past), login(past + 1)];
        let given = by_step(&mut restored, &input);
        let unpaid = |given: &Vec<String>| given.iter().any(|line| line == "Unpaid @10000 id=7");
        let unpaid: Vec<bool> = given.iter().map(unpaid).collect();
        assert_eq!(unpaid, [false, false, true], "{paid_before}: {given:?}");
    }
}

// ---------------------------------------------------------------------------
// The law of silence
// ---------------------------------------------------------------------------

/// What waits for time to go by, on two to four types.
const WAITING: &[(&str, &str)] = &[
    (
        "an absence",
        "pattern P = A as a -> NOT B where k == a.k\n    within 20s\n\nstream S = P\n    .emit(k: a.k, v: a.v)\n",
    ),
    (
        "an absence after two steps",
        "pattern P = A as a -> B where k == a.k as b -> NOT C where k == a.k\n    within 30s\n\n\
         stream S = P\n    .emit(a: a.v, b: b.v)\nstream Seen = D\n    .emit(v: v)\n",
    ),
    (
        "a window per key",
        "stream S = A\n    .partition_by(k)\n    .window(20s)\n    .aggregate(k: last(k), n: count(), v: sum(v))\n    \
         .emit(k: k, n: n, v: v)\n",
    ),
    (
        "sliding windows of two streams",
        "stream S = A\n    .window(20s, sliding: 5s)\n    .aggregate(n: count(), v: max(v))\n    .emit(n: n, v: v)\n\n\
         stream T = B\n    .window(15s, sliding: 10s)\n    .aggregate(n: count())\n    .emit(n: n)\n",
    ),
    (
        "sessions",
        "stream S = A\n    .partition_by(k)\n    .window(session: 10s)\n    .aggregate(k: last(k), n: count())\n    \
         .emit(k: k, n: n)\n",
    ),
    (
        "an outer join",
        "stream S = full_join(A, B)\n    .on(A.k == B.k)\n    .window(15s)\n    .emit(a: A.v, b: B.v)\n",
    ),
    (
        "an outer join with a lag, on what a window gives",
        "stream W = A\n    .partition_by(k)\n    .window(10s)\n    .aggregate(k: last(k), n: count())\n    .emit(k: k, n: n)\n\n\
         stream S = left_join(W, B)\n    .on(W.k == B.k)\n    .window(20s, lag: 5s)\n    .emit(n: W.n, b: B.v)\n",
    ),
    (
        "a closure that ends the pattern",
        "stream S = A as a -> all B where k == a.k as b\n    .within(20s)\n    .longest()\n    \
         .emit(k: a.k, n: count(b), v: last(b).v)\n",
    ),
    (
        "a trend",
        "stream S = A as first -> all A.increasing(v) as rising\n    .within(25s)\n    \
         .emit(n: count(rising), v: last(rising).v)\n",
    ),
    (
        "a sequence of a window's results and an absence below it",
        "stream W = A\n    .window(10s)\n    .aggregate(n: count())\n    .emit(n: n)\n\n\
         pattern P = W as w -> NOT B\n    within 15s\n\nstream S = P\n    .emit(n: w.n)\n\n\
         stream Q = W as w -> C as c\n    .within(20s)\n    .emit(n: w.n, v: c.v)\n",
    ),
];

/// A generator of its own, so that a run is always the same (Marsaglia's
/// xorshift).
struct Dice(u64);

impl Dice {
    fn roll(&mut self, below: i64) -> i64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        i64::try_from(self.0 % below.unsigned_abs()).unwrap()
    }

    fn pick<T: Copy>(&mut self, of: &[T]) -> T {
        of[usize::try_from(self.roll(i64::try_from(of.len()).unwrap())).unwrap()]
    }
}

/// Events of four types, some a silence after the last, some late, some ahead,
/// with no time or an unreadable one, and some that came before the last.
fn made_up(dice: &mut Dice) -> Input {
    let mut now = 0;
    let mut input = Vec::new();
    for v in 0..25 {
        now += dice.pick(&[0, 0, 200, 1_000, 1_000, 3_000, 5_000, 9_000, 15_000, 40_000]);
        let came = if dice.roll(12) == 0 {
            now - dice.roll(8_000)
        } else {
            now
        };
        let ty = dice.pick(&["A", "A", "A", "B", "B", "C", "D"]);
        let fields = json!({ "k": dice.roll(3), "v": dice.roll(50) * 100 + v });
        let mut step = event(ty, came, came, fields);
        let time = dice.pick(&[
            "right",
            "right",
            "right",
            "late",
            "very late",
            "ahead",
            "a day ahead",
            "none",
            "no time",
        ]);
        let Step::Feed(_, payload) = &mut step.1 else {
            unreachable!()
        };
        let stamp = |after: i64| {
            let time = t0() + ms(came + after);
            Value::from(time.to_rfc3339_opts(SecondsFormat::Millis, true))
        };
        match time {
            "late" => payload["@timestamp"] = stamp(-dice.roll(3_000)),
            "very late" => payload["@timestamp"] = stamp(-dice.roll(30_000)),
            "ahead" => payload["@timestamp"] = stamp(dice.roll(20_000)),
            "a day ahead" => payload["@timestamp"] = stamp(DAY),
            "none" => {
                payload.as_object_mut().unwrap().remove("@timestamp");
            }
            "no time" => payload["@timestamp"] = "yesterday".into(),
            _ => {}
        }
        input.push(step);
    }
    input.push(tick(now + 3_600_000));
    input
}

/// `input` with ticks added at any time between two arrivals.
fn with_ticks(dice: &mut Dice, input: &Input) -> Input {
    let mut ticked = Vec::new();
    let mut last: Option<DateTime<Utc>> = None;
    for step in input {
        if let Some(last) = last.filter(|last| *last < step.0) {
            let between = (step.0 - last).num_milliseconds();
            let mut ticks: Vec<i64> = (0..dice.roll(4)).map(|_| dice.roll(between + 1)).collect();
            ticks.sort_unstable();
            ticked.extend(
                ticks
                    .into_iter()
                    .map(|after| (last + ms(after), Step::Tick)),
            );
        }
        last = Some(last.map_or(step.0, |last| last.max(step.0)));
        ticked.push(step.clone());
    }
    ticked
}

/// The results given, whatever the call. One call gives them by date, two as
/// they fall due, and an absence that a late event started falls due as much
/// after its deadline as that event came late.
fn results(given: &[Vec<String>]) -> Vec<String> {
    let mut results = given.concat();
    results.sort_unstable();
    results
}

/// The same events, with the same arrivals, give the same results at the same
/// dates, and lose the same, read as a backlog or with ticks between them: only
/// the call that gives a result differs. Stopped and restored after every event
/// and every tick, a program gives what the one that never stopped gives, call
/// for call.
#[test]
fn a_backlog_a_live_run_and_a_restarted_one_give_the_same() {
    let grace = Duration::from_secs(5);
    let mut given_in_all = BTreeMap::new();
    for (what, vpl) in WAITING {
        for seed in 1..=40_u64 {
            let mut dice = Dice(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
            let input = made_up(&mut dice);
            let live = with_ticks(&mut dice, &input);
            let run = |input: &Input| {
                let mut program = compile(vpl);
                program.set_idle_grace(Some(grace));
                let given = by_step(&mut program, input);
                (given, counted(&program.losses()))
            };
            let (backlog, lost) = run(&input);
            let (as_it_came, lost_live) = run(&live);
            let says = || format!("{what}, seed {seed}:\n{vpl}\n{live:#?}");
            assert_eq!(results(&as_it_came), results(&backlog), "{}", says());
            assert_eq!(lost_live, lost, "{}", says());
            let stopped = stopped_at_every_cut((TimerClock::Host, vpl), grace, &live);
            assert_eq!(stopped, as_it_came, "{}", says());
            *given_in_all.entry(what).or_insert(0) += results(&backlog).len();
        }
    }
    // Each program has something to give.
    assert!(given_in_all.values().all(|n| *n > 50), "{given_in_all:?}");
}

/// The clock of the machine counts for nothing where events come with their
/// arrival: moved by a century, before the machine's present or after it, they
/// give the same results, a century away.
#[test]
fn the_same_events_a_century_away_give_the_same() {
    for (what, vpl) in WAITING {
        let mut results = 0;
        for seed in 1..=6 {
            let input = made_up(&mut Dice(seed));
            let given = [-36_525, 0, 36_525].map(|days| {
                let away = TimeDelta::days(days);
                let mut program = compile(vpl);
                program.set_idle_grace(Some(Duration::from_secs(5)));
                let mut given = Vec::new();
                for (came, step) in &input {
                    let mut step = step.clone();
                    if let Step::Feed(_, payload) = &mut step {
                        let time = payload.get("@timestamp").and_then(Value::as_str);
                        let time = time.and_then(|time| DateTime::parse_from_rfc3339(time).ok());
                        if let Some(time) = time {
                            payload["@timestamp"] = (time + away).to_rfc3339().into();
                        }
                    }
                    let step = (*came + away, step);
                    given.push(shown(&give(&mut program, &step), t0() + away));
                }
                (given, counted(&program.losses()))
            });
            assert_eq!(given[0], given[1], "{what}, {seed}");
            assert_eq!(given[2], given[1], "{what}, {seed}");
            results += given[1].0.concat().len();
        }
        assert!(results > 0, "{what}");
    }
}
