//! When an absence completes. A wait (`-> NOT B`), or a closure that ends
//! its pattern under `.longest()`, completes once every input type that can
//! still bring what would cancel or extend it has passed its deadline: for
//! each type the pattern waits on, the slowest clock of the input types
//! feeding it, through any chain of streams, each held back by what the
//! streams on the way hold back. The type that starts the pattern does not
//! decide it, a faster type neither, and a type made by streams counts as
//! read once the input types feeding it are.
//!
//! Each program here is fed one event at a time, in batches, and restarted
//! from its snapshot after every event: the results are the same.

use std::time::Duration;

use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use varpulis_engine::{event_from_json, Emit, Event, Program};

/// An input event: its type, the second it carries, and its fields as
/// `name:value`.
type Input<'a> = (&'a str, f64, &'a str);

fn midnight() -> DateTime<Utc> {
    "2026-01-01T00:00:00Z".parse().unwrap()
}

fn event(&(event_type, secs, fields): &Input) -> Event {
    let at = midnight() + TimeDelta::milliseconds((secs * 1000.0).round() as i64);
    let mut json = serde_json::json!({
        "@timestamp": at.to_rfc3339_opts(SecondsFormat::Millis, true),
    });
    for field in fields.split_whitespace() {
        let (name, value) = field.split_once(':').unwrap();
        json[name] = serde_json::from_str(value).unwrap_or_else(|_| value.into());
    }
    event_from_json(event_type, json.to_string().as_bytes()).unwrap()
}

/// Each result: its stream, the values of its fields in the order of their
/// names, and the second it carries.
fn shown(out: &[Emit]) -> Vec<String> {
    out.iter()
        .map(|emit| {
            let mut said = emit.stream.clone();
            for (name, value) in emit.to_json().as_object().unwrap() {
                if name != "event_type" && name != "timestamp" {
                    let value = value.as_str().map_or(value.to_string(), str::to_string);
                    said = format!("{said} {value}");
                }
            }
            let at = emit.event.timestamp - midnight();
            let at = format!("{}.{:09}", at.num_seconds(), at.subsec_nanos());
            let at = at.trim_end_matches('0').trim_end_matches('.');
            format!("{said} @{at}")
        })
        .collect()
}

fn compile(src: &str) -> Program {
    Program::compile(src).unwrap_or_else(|e| panic!("{e}\n{src}"))
}

/// What each event of `input` gives, then the end of the input.
fn calls(src: &str, input: &[Input]) -> Vec<Vec<String>> {
    let events: Vec<Event> = input.iter().map(event).collect();
    let mut program = compile(src);
    let mut given: Vec<Vec<String>> = Vec::new();
    let mut restarted = compile(src);
    for event in &events {
        given.push(shown(&program.feed(event.clone()).unwrap()));
        let snapshot = restarted.snapshot().unwrap();
        restarted = compile(src);
        restarted.restore(&snapshot).unwrap();
        let after_a_restore = shown(&restarted.feed(event.clone()).unwrap());
        assert_eq!(Some(&after_a_restore), given.last(), "restarted\n{src}");
    }
    given.push(shown(&program.end_of_input().unwrap()));
    let after_a_restore = shown(&restarted.end_of_input().unwrap());
    assert_eq!(Some(&after_a_restore), given.last(), "restarted\n{src}");

    for size in [2, 3, events.len()] {
        let mut batches = compile(src);
        let mut out = Vec::new();
        for batch in events.chunks(size) {
            out.extend(shown(&batches.feed_batch(batch.to_vec()).unwrap()));
        }
        out.extend(shown(&batches.end_of_input().unwrap()));
        assert_eq!(out, given.concat(), "{size} events at a time\n{src}");
    }
    given
}

/// [`calls`], the results of the streams `of` alone, each with the second of
/// the event of its call (`end` for the end of the input). The calls that
/// give none are left out.
fn given(src: &str, input: &[Input], of: &[&str]) -> Vec<String> {
    let mut given = Vec::new();
    for (i, results) in calls(src, input).into_iter().enumerate() {
        let call = input
            .get(i)
            .map_or("end".to_string(), |(_, secs, _)| secs.to_string());
        let results = results.into_iter().filter(|result| {
            let stream = result.split(' ').next().unwrap();
            of.contains(&stream)
        });
        given.extend(results.map(|result| format!("{call}: {result}")));
    }
    given
}

const ORDERS: &str = "
event Order:
    id: str

event Ack:
    id: str
    ok: bool

event Page:
    id: str

event Cancel:
    id: str
    ok: bool
";

/// The filter of a rule in its step, in a stream of its own that filters or
/// emits, or behind a merge: the same alerts at the same calls, and the
/// same pages below them. An ack that the filter drops moves the clock of
/// the acks as any other; an order moves it nowhere. The page at 60 s waits
/// for the alert due at 25 s, which the ack at 62 s gives.
#[test]
fn a_rule_gives_the_same_alerts_at_the_same_calls_wherever_its_filter_is() {
    let input = [
        ("Order", 1.0, "id:o1"),
        ("Order", 15.0, "id:o2"),
        ("Ack", 20.0, "id:zz ok:false"),
        ("Page", 60.0, "id:o1"),
        ("Ack", 62.0, "id:zz ok:false"),
        ("Order", 100.0, "id:o3"),
        ("Ack", 105.0, "id:o3 ok:true"),
        ("Order", 110.0, "id:o4"),
        ("Ack", 115.0, "id:o4 ok:false"),
        ("Ack", 130.0, "id:zz ok:true"),
    ];
    for (good, forbidden) in [
        ("", "Ack where id == o.id and ok == true"),
        (
            "stream Good = Ack.where(ok == true)",
            "Good where id == o.id",
        ),
        (
            "stream Good = Ack.where(ok == true).emit(id: id)",
            "Good where id == o.id",
        ),
        (
            "stream Fine = Ack.where(ok == true)\n\nstream Good = merge(Fine)",
            "Good where id == o.id",
        ),
        (
            "stream Good = merge(Ack).where(ok == true).emit(id: id)",
            "Good where id == o.id",
        ),
    ] {
        let src = format!(
            "{ORDERS}
{good}

pattern NoAck = Order as o -> NOT {forbidden} within 10s

stream Alert = NoAck.emit(id: o.id)

stream Escalated = Alert as a -> Page where id == a.id as p
    .within(1h)
    .emit(id: a.id)
"
        );
        assert_eq!(
            given(&src, &input, &["Alert", "Escalated"]),
            [
                "20: Alert o1 @11",
                "62: Alert o2 @25",
                "62: Escalated o1 @60",
                "130: Alert o4 @120",
            ],
            "{src}"
        );
    }
}

/// A filter that lets nothing through: its source has been read past the
/// deadlines, and that is what counts, not whether the stream it filters has
/// ever given an event. Written in the step, in a stream, in a stream that
/// emits, as a filter of a filter and behind a merge, the rule gives its
/// alerts at the same reads.
#[test]
fn a_filter_that_lets_nothing_through_holds_no_alert() {
    let input = [
        ("A", 0.0, "v:1"),
        ("C", 1.0, "v:1"),
        ("A", 10.0, "v:2"),
        ("C", 20.0, "v:1"),
        ("A", 30.0, "v:3"),
        ("C", 40.0, "v:1"),
    ];
    for (streams, forbidden) in [
        ("", "C where v > 100"),
        ("stream Big = C.where(v > 100)", "Big"),
        ("stream Big = C.where(v > 100).emit(v: v)", "Big"),
        (
            "stream Some = C.where(v > 100)\n\nstream Big = Some.where(v > 200)",
            "Big",
        ),
        (
            "stream Some = C.where(v > 100)\n\nstream Big = merge(Some)",
            "Big",
        ),
    ] {
        let src = format!(
            "event A:\n    v: int\n\nevent C:\n    v: int\n\n{streams}\n
pattern Alone = A as a -> NOT {forbidden} within 6s

stream Alert = Alone.emit(v: a.v)
"
        );
        assert_eq!(
            given(&src, &input, &["Alert"]),
            ["20: Alert 1 @6", "20: Alert 2 @16", "40: Alert 3 @36"],
            "{src}"
        );
    }
}

/// A tolerance of 30 seconds on the stream of the acks holds the deadlines
/// as the same tolerance on the stream of the alerts: the ack of o1, read
/// after one stamped later, still cancels, and the alert of o9 comes once the
/// acks are 30 seconds past its deadline.
#[test]
fn a_tolerance_holds_a_deadline_wherever_it_is_declared() {
    let input = [
        ("Ack", 0.0, "id:zz ok:true"),
        ("Order", 1.0, "id:o1"),
        ("Ack", 15.0, "id:zz ok:true"),
        ("Ack", 9.0, "id:o1 ok:true"),
        ("Order", 100.0, "id:o9"),
        ("Ack", 125.0, "id:zz ok:true"),
        ("Ack", 140.0, "id:zz ok:true"),
        ("Ack", 141.0, "id:zz ok:false"),
    ];
    const LATE: &str = ".watermark(out_of_order: 30s)";
    for (good, own) in [
        ("stream Good = Ack.where(ok == true)".to_string(), LATE),
        (format!("stream Good = Ack{LATE}.where(ok == true)"), ""),
        (
            format!("stream Good = Ack{LATE}.where(ok == true).emit(id: id)"),
            "",
        ),
        (
            format!("stream Fine = Ack{LATE}.where(ok == true)\n\nstream Good = merge(Fine)"),
            "",
        ),
    ] {
        let src = format!(
            "{ORDERS}
{good}

pattern NoAck = Order as o -> NOT Good where id == o.id within 10s

stream Alert = NoAck{own}.emit(id: o.id)
"
        );
        assert_eq!(
            given(&src, &input, &["Alert"]),
            ["141: Alert o9 @110"],
            "{src}"
        );
    }
}

/// The tolerance of a stream that only filters holds a closure that ends its
/// pattern, whose late events still extend it, and a `.not()`, whose late
/// event still cancels.
#[test]
fn a_tolerance_above_holds_a_closure_and_a_not_clause() {
    let closure = format!(
        "{ORDERS}
stream Good = Ack.watermark(out_of_order: 30s).where(ok == true)

stream Acked = Order as o -> all Good where id == o.id as g
    .within(10s)
    .longest()
    .emit(id: o.id, n: count(g))
"
    );
    let input = [
        ("Order", 1.0, "id:o1"),
        ("Ack", 5.0, "id:o1 ok:true"),
        ("Ack", 20.0, "id:zz ok:true"),
        ("Ack", 9.0, "id:o1 ok:true"),
        ("Ack", 41.0, "id:zz ok:true"),
        ("Ack", 42.0, "id:zz ok:true"),
    ];
    assert_eq!(given(&closure, &input, &["Acked"]), ["42: Acked o1 2 @11"]);

    let not_clause = format!(
        "{ORDERS}
stream Stop = Cancel.watermark(out_of_order: 30s).where(ok == true)

pattern NoAck = Order as o -> NOT Ack where id == o.id within 10s

stream Alert = NoAck
    .not(Stop where id == o.id)
    .emit(id: o.id)
"
    );
    let input = [
        ("Order", 1.0, "id:o1"),
        ("Order", 2.0, "id:o2"),
        ("Ack", 60.0, "id:zz ok:true"),
        ("Cancel", 20.0, "id:zz ok:true"),
        ("Cancel", 9.0, "id:o1 ok:true"),
        ("Cancel", 42.0, "id:zz ok:true"),
        ("Cancel", 43.0, "id:zz ok:true"),
    ];
    assert_eq!(given(&not_clause, &input, &["Alert"]), ["43: Alert o2 @12"]);
}

/// Two steps that read one type through streams that hold it back
/// differently: the longer tolerance is the type's, for both steps, in a
/// named pattern as in steps written in a stream, where the first one, which
/// starts the runs, has it.
#[test]
fn two_tolerances_on_one_type_hold_a_deadline_by_the_longer() {
    let filters = "
stream Good = Ack.watermark(out_of_order: 30s).where(ok == true)

stream Bad = Ack.watermark(out_of_order: 5s).where(ok == false)
";
    let named = format!(
        "{ORDERS}{filters}
pattern Silent = Order as o
    -> NOT Good where id == o.id
    -> NOT Bad where id == o.id
    within 10s

stream Alert = Silent.emit(id: o.id)
"
    );
    let input = [
        ("Order", 1.0, "id:o1"),
        ("Order", 2.0, "id:o2"),
        ("Ack", 20.0, "id:zz ok:true"),
        ("Ack", 9.0, "id:o1 ok:false"),
        ("Ack", 42.0, "id:zz ok:true"),
        ("Ack", 43.0, "id:zz ok:false"),
    ];
    assert_eq!(given(&named, &input, &["Alert"]), ["43: Alert o2 @12"]);

    let written = format!(
        "{ORDERS}{filters}
stream Broken = Good as g -> all Bad where id == g.id as b
    .within(10s)
    .longest()
    .emit(id: g.id, n: count(b))
"
    );
    let input = [
        ("Ack", 1.0, "id:o1 ok:true"),
        ("Ack", 5.0, "id:o1 ok:false"),
        ("Ack", 20.0, "id:zz ok:false"),
        ("Ack", 9.0, "id:o1 ok:false"),
        ("Ack", 41.0, "id:zz ok:false"),
        ("Ack", 42.0, "id:zz ok:false"),
    ];
    assert_eq!(
        given(&written, &input, &["Broken"]),
        ["42: Broken o1 2 @11"]
    );
}

/// A window whose events go on gives them at their own times, up to its
/// length before the clock: a wait below it stands that much longer, with no
/// `.watermark()` declared. The beat of `b` at 18.5 s is followed within its
/// three seconds by one that the next window holds until 41 s.
#[test]
fn a_wait_below_a_window_whose_events_go_on_waits_for_what_it_holds() {
    let src = "
event Beat:
    k: str
    v: int

stream Held = Beat.window(20s).where(v > 0).emit(k: k, v: v)

pattern Alone = Held as a -> NOT Held where k == a.k within 3s partition by k

stream Alert = Alone.emit(k: a.k, v: a.v)
";
    let input = [
        ("Beat", 1.0, "k:b v:1"),
        ("Beat", 15.0, "k:a v:2"),
        ("Beat", 17.0, "k:a v:3"),
        ("Beat", 18.5, "k:b v:4"),
        ("Beat", 21.0, "k:b v:5"),
        ("Beat", 30.0, "k:c v:6"),
        ("Beat", 41.0, "k:c v:7"),
        ("Beat", 43.0, "k:c v:8"),
        ("Beat", 44.5, "k:c v:9"),
    ];
    assert_eq!(
        given(src, &input, &["Alert"]),
        [
            "30: Alert b 1 @4",
            "41: Alert a 3 @20",
            "44.5: Alert b 5 @24",
            "end: Alert c 6 @33",
        ]
    );
}

/// The type a wait forbids also starts the pattern through a window whose
/// events go on, which would hold a window below: the wait goes by the type
/// itself, once the window has given the beats it holds. A batch gives each
/// alert where its events one at a time do, between two of them.
#[test]
fn a_wait_on_a_type_read_raw_and_through_a_window_goes_by_the_raw_type() {
    let src = "
event Beat:
    k: str

stream Held = Beat.window(10s).where(k == \"none\").emit(k: k)

pattern Alone = (Beat as a or Held as a) -> NOT Beat where k == a.k within 3s

stream Alert = Alone.emit(k: a.k)

stream Seen = Beat.emit(k: k)
";
    let input = [
        ("Beat", 0.0, "k:a"),
        ("Beat", 2.0, "k:b"),
        ("Beat", 4.0, "k:c"),
        ("Beat", 5.5, "k:d"),
        ("Beat", 6.0, "k:e"),
        ("Beat", 8.0, "k:f"),
        ("Beat", 10.5, "k:g"),
    ];
    assert_eq!(
        given(src, &input, &["Alert", "Seen"]),
        [
            "0: Seen a @0",
            "2: Seen b @2",
            "4: Seen c @4",
            "5.5: Seen d @5.5",
            "6: Seen e @6",
            "8: Seen f @8",
            "10.5: Alert a @3",
            "10.5: Alert b @5",
            "10.5: Alert c @7",
            "10.5: Alert d @8.5",
            "10.5: Alert e @9",
            "10.5: Seen g @10.5",
        ]
    );
}

const LOGINS: &str = "
event Vpn:
    user: str
    ok: bool

event Web:
    user: str
    ok: bool
";

/// The logins of two sources in one stream, and a failure with no success
/// of the same user within five seconds.
fn failures_alone(login: &str) -> String {
    format!(
        "{LOGINS}
{login}

pattern Alone = Login as f -> NOT Login where user == f.user and ok == true within 5s

stream Alert = Alone.where(f.ok == false).emit(user: f.user)
"
    )
}

/// The web logins are read up to 100 s before the VPN's of 50 s and 52 s:
/// the success of u1 still cancels its failure, and no alert comes before
/// both sources have passed its deadline.
#[test]
fn below_a_merge_a_wait_goes_by_the_slower_source() {
    let input = [
        ("Vpn", 0.0, "user:u0 ok:false"),
        ("Web", 1.0, "user:u0 ok:false"),
        ("Web", 100.0, "user:u9 ok:false"),
        ("Vpn", 50.0, "user:u1 ok:false"),
        ("Vpn", 52.0, "user:u1 ok:true"),
        ("Vpn", 101.0, "user:u8 ok:false"),
        ("Web", 200.0, "user:u7 ok:false"),
        ("Vpn", 201.0, "user:u7 ok:false"),
    ];
    for login in [
        "stream Login = merge(Vpn, Web)",
        "stream Login = merge(Vpn, Web).emit(user: user, ok: ok)",
        "stream Remote = Vpn.emit(user: user, ok: ok)\n\nstream Login = merge(Remote, Web)",
    ] {
        assert_eq!(
            given(&failures_alone(login), &input, &["Alert"]),
            [
                "50: Alert u0 @5",
                "50: Alert u0 @6",
                "201: Alert u9 @105",
                "201: Alert u8 @106",
            ],
            "{login}"
        );
    }
}

/// A source of the merge that has sent nothing holds the waits, as a type
/// not read yet does: until the end of the input in a replay, and live until
/// the idle grace has passed.
#[test]
fn below_a_merge_a_wait_goes_by_a_source_not_read_yet() {
    let src = failures_alone("stream Login = merge(Vpn, Web)");
    let input = [
        ("Vpn", 0.0, "user:u0 ok:false"),
        ("Vpn", 100.0, "user:u9 ok:false"),
    ];
    assert_eq!(given(&src, &input, &["Alert"]), ["end: Alert u0 @5"]);

    let mut live = compile(&src);
    live.set_idle_grace(Some(Duration::from_mins(1)));
    assert!(live.feed(event(&input[0])).unwrap().is_empty());
    let read = std::time::Instant::now();
    let quiet = |secs| read + Duration::from_secs(secs);
    assert!(live.tick_at(quiet(60)).unwrap().is_empty());
    assert_eq!(
        shown(&live.tick_at(quiet(70)).unwrap()),
        ["Alert u0 @5"],
        "a grace after the deadline"
    );
}

/// The stream that `NOT` reads, `above`, as it is (`{above}`), behind a
/// filter, behind a merge, and as `through_a_window` gives it.
fn behind_each(above: &str, through_a_window: &str) -> [(&'static str, String); 4] {
    [
        ("as it is", format!("stream Last = {above}")),
        (
            "behind a filter",
            format!("stream First = {above}\n\nstream Last = First.where(n > 0)"),
        ),
        (
            "behind a merge",
            format!("stream First = {above}\n\nstream Last = merge(First)"),
        ),
        (
            "behind a window",
            format!("stream First = {above}\n\nstream Last = First{through_a_window}"),
        ),
    ]
}

/// A window of the requests forbids what the requests start: the request
/// that closes the window takes the clock past the deadlines too, and the
/// result of the window, dated before them, cancels the waits first.
#[test]
fn a_window_of_the_type_that_closes_it_cancels_a_wait_before_its_deadline() {
    let input = [
        ("Req", 10.0, "id:r1"),
        ("Req", 20.0, "id:r2"),
        ("Req", 30.0, "id:r3"),
        ("Req", 130.0, "id:r4"),
        ("Req", 131.0, "id:r5"),
        ("Req", 240.0, "id:r6"),
        ("Req", 400.0, "id:r7"),
    ];
    for (form, last) in behind_each(
        "Req.window(1m).aggregate(n: count()).having(n >= 3).emit(n: n)",
        ".window(5s).aggregate(n: max(n)).emit(n: n)",
    ) {
        let src = format!(
            "event Req:\n    id: str\n\n{last}\n
pattern Calm = Req as d -> NOT Last within 100s

stream Alert = Calm.emit(id: d.id)
"
        );
        assert_eq!(
            given(&src, &input, &["Alert"]),
            [
                "240: Alert r4 @230",
                "240: Alert r5 @231",
                "400: Alert r6 @340"
            ],
            "{form}"
        );
    }
}

/// The match of an absence cancels a wait below it before that wait's
/// deadline, though one ack takes the clock past both: o1 and o2, unacked,
/// cancel the waits of their key, and o3, acked, leaves its own.
#[test]
fn an_absence_cancels_the_wait_of_an_absence_below_it() {
    let input = [
        ("A", 5.0, "id:o1 k:k"),
        ("A", 15.0, "id:o2 k:k"),
        ("A", 50.0, "id:o3 k:j"),
        ("B", 35.0, "id:zz"),
        ("B", 52.0, "id:o3"),
        ("B", 70.0, "id:zz"),
        ("A", 80.0, "id:o4 k:x"),
    ];
    for (form, last) in behind_each(
        "Unacked.emit(k: a.k, n: 1)",
        ".window(2s).aggregate(k: last(k)).emit(k: k)",
    ) {
        let src = format!(
            "event A:\n    id: str\n    k: str\n\nevent B:\n    id: str\n
pattern Unacked = A as a -> NOT B where id == a.id within 5s

{last}

pattern Alone = A as x -> NOT Last where k == x.k within 15s

stream Alert = Alone.emit(id: x.id)
"
        );
        // B at 70 s passes o3's deadline, and not the clock of A, which can
        // still bring an unacked order of its key.
        assert_eq!(
            given(&src, &input, &["Alert"]),
            ["80: Alert o3 @65"],
            "{form}"
        );
    }
}

/// An ack that a stream drops takes the clock past the deadline of an
/// absence of what that stream gives, and past the one of a wait below it on
/// a stream that tolerates ten seconds. The pass that completes the two gives
/// the earlier first, though its stream is the one below.
#[test]
fn a_wait_held_back_below_an_absence_comes_at_its_deadline() {
    let src = "
event A:
    id: str
    k: str

event B:
    id: str
    ok: bool

stream Good = B.where(ok == true).emit(id: id)

pattern Unacked = A as a -> NOT Good where id == a.id within 5s

stream Last = Unacked.emit(k: a.k)

pattern Alone = A as x -> NOT Last where k == x.k within 3s

stream Alert = Alone.watermark(out_of_order: 10s).emit(id: x.id)
";
    let input = [
        ("A", 10.0, "id:o1 k:k"),
        ("A", 40.0, "id:o2 k:k"),
        ("B", 41.0, "id:zz ok:false"),
    ];
    assert_eq!(
        given(src, &input, &["Last", "Alert"]),
        ["41: Alert o1 @13", "41: Last k @15"]
    );
}

/// Two absences feed one stream. One ack completes both, the later first in
/// close order: the earlier still cancels the wait below, whose deadline
/// lies between the two.
#[test]
fn two_absences_reach_the_wait_below_them_in_time_order() {
    let input = [
        ("Open", 2.0, "k:k"),
        ("C", 10.0, "id:o1 k:k"),
        ("A", 15.0, "id:o2 k:j"),
        ("A", 50.0, "id:o3 k:z"),
        ("C", 51.0, "id:o4 k:z"),
        ("B", 30.0, "id:zz"),
        ("Open", 60.0, "k:m"),
        ("B", 100.0, "id:zz"),
        ("A", 101.0, "id:o5 k:z"),
        ("C", 102.0, "id:o6 k:z"),
    ];
    for (form, last) in behind_each(
        "merge(One, Two).emit(k: k, n: 1)",
        ".window(1s).aggregate(k: last(k)).emit(k: k)",
    ) {
        let src = format!(
            "event A:\n    id: str\n    k: str\n\nevent C:\n    id: str\n    k: str\n
event B:\n    id: str\n\nevent Open:\n    k: str\n
pattern NoB = A as a -> NOT B where id == a.id within 5s

stream One = NoB.emit(k: a.k)

pattern NoB2 = C as c -> NOT B where id == c.id within 5s

stream Two = NoB2.emit(k: c.k)

{last}

pattern Alone = Open as x -> NOT Last where k == x.k within 15s

stream Alert = Alone.emit(k: x.k)
"
        );
        assert_eq!(
            given(&src, &input, &["Alert"]),
            ["102: Alert m @75"],
            "{form}"
        );
    }
}

/// A window of the forbidden type starts a wait, behind that type's clock,
/// that ends before one an event started: one event that closes the window
/// and passes both deadlines gives the two in time order.
#[test]
fn the_wait_a_window_starts_takes_its_place_before_a_later_deadline() {
    let input = [
        ("Y", 88.0, "id:y1"),
        ("X", 99.0, "id:x1"),
        ("Y", 110.0, "id:y2"),
        ("Y", 111.0, "id:y3"),
    ];
    for (form, last) in behind_each(
        "Y.window(10s).aggregate(n: count()).emit(n: n)",
        ".window(1s).aggregate(n: count()).emit(n: n)",
    ) {
        let src = format!(
            "event X:\n    id: str\n\nevent Y:\n    id: str\n\n{last}\n
pattern Quiet = (X as a or Last as a) -> NOT Y within 5s

stream Alert = Quiet.emit(quiet: true)
"
        );
        let first = if form == "behind a window" {
            "110: Alert true @103.999999998"
        } else {
            "110: Alert true @102.999999999"
        };
        assert_eq!(
            given(&src, &input, &["Alert"]),
            [first, "110: Alert true @104"],
            "{form}"
        );
    }
}

/// One ack passes the deadlines of two orders of one key, read out of order:
/// their alerts come in the order of the deadlines, and a sequence below
/// pairs them. An ack in between passes the first deadline alone, and that
/// order came behind the other: it waits as much longer, as long as the other.
#[test]
fn two_waits_one_event_completes_come_in_the_order_of_their_deadlines() {
    let src = "
event B:
    k: str
    v: int

event C:
    k: str

pattern Quiet = B as a -> NOT C where k == a.k within 2s partition by k

stream Silent = Quiet.watermark(out_of_order: 1s).emit(k: a.k, v: a.v)

stream Twice = Silent as x -> Silent where k == x.k as y
    .within(10s)
    .emit(k: x.k, one: x.v, two: y.v)
";
    let both = [
        ("C", 1.0, "k:z"),
        ("B", 32.7, "k:a v:2"),
        ("B", 32.4, "k:a v:1"),
        ("C", 46.0, "k:z"),
    ];
    assert_eq!(
        given(src, &both, &["Silent", "Twice"]),
        [
            "46: Silent a 1 @34.4",
            "46: Silent a 2 @34.7",
            "46: Twice a 1 2 @34.7",
        ]
    );
    let mut one_then_the_other = both.to_vec();
    one_then_the_other.insert(3, ("C", 35.5, "k:z"));
    assert_eq!(
        given(src, &one_then_the_other, &["Silent", "Twice"]),
        [
            "46: Silent a 1 @34.4",
            "46: Silent a 2 @34.7",
            "46: Twice a 1 2 @34.7",
        ]
    );
}

/// Orders of the same second have one deadline: their alerts come by key
/// under `partition by`, those of one key in the order they were read, and
/// with no key in the order they were read, whatever steps the clock takes
/// and where it stops.
#[test]
fn the_alerts_of_one_deadline_come_by_key_then_as_the_waits_started() {
    let orders = [
        ("Order", 0.0, "id:b n:1"),
        ("Order", 1.0, "id:c n:2"),
        ("Order", 1.0, "id:b n:3"),
        ("Order", 1.0, "id:a n:4"),
        ("Order", 1.0, "id:b n:5"),
        ("Order", 40.0, "id:z n:6"),
    ];
    for (by_id, order) in [
        (
            " partition by id",
            ["b 1 @10", "a 4 @11", "b 3 @11", "b 5 @11", "c 2 @11"],
        ),
        ("", ["b 1 @10", "c 2 @11", "b 3 @11", "a 4 @11", "b 5 @11"]),
    ] {
        let src = format!(
            "event Order:\n    id: str\n    n: int\n\nevent Ack:\n    id: str\n
pattern NoAck = Order as o -> NOT Ack where id == o.id within 10s{by_id}

stream Alert = NoAck.emit(id: o.id, n: o.n)
"
        );
        for acks in [&[][..], &[30.0], &[10.5, 30.0], &[11.0, 11.5]] {
            let mut input = orders.to_vec();
            input.extend(acks.iter().map(|at| ("Ack", *at, "id:zz")));
            let alerts: Vec<String> = given(&src, &input, &["Alert"])
                .iter()
                .map(|alert| alert.split_once("Alert ").unwrap().1.to_string())
                .collect();
            assert_eq!(alerts, order, "acks at {acks:?}{by_id}");
        }
    }
}

/// An event can free a window with no clock moving. The wait of the first
/// `A` stands while no `B` has been read, and holds the window below it back,
/// whose own clock has passed its end; the `C` that ends the wait, behind the
/// others of its type, lets the window go, and its result comes in that
/// call.
#[test]
fn an_event_that_ends_a_wait_frees_the_window_below_in_its_call() {
    let src = "
pattern P = A as a -> NOT B where k == a.k within 1m

stream S = P
    .not(C where k == a.k)
    .emit(k: a.k)

stream M = merge(S, D).emit(k: k)

stream W = M
    .window(20s)
    .aggregate(n: count())
    .emit(n: n)
";
    let input = [
        ("A", 0.0, "k:1"),
        ("D", 50.0, "k:5"),
        ("A", 80.0, "k:2"),
        ("C", 80.0, "k:9"),
        ("D", 80.0, "k:6"),
        ("C", 55.0, "k:1"),
        ("D", 81.0, "k:7"),
    ];
    assert_eq!(
        given(src, &input, &["W"]),
        ["55: W 1 @69.999999999", "end: W 2 @99.999999999"]
    );
}

/// A beat with no other within five seconds, ten beats long, with room for
/// one open wait: each beat past the deadline completes the wait before it
/// takes its room. A window over the beats, or an absence, changes nothing.
#[test]
fn a_beat_completes_the_wait_it_passes_before_it_starts_its_own() {
    for beside in [
        "",
        "stream Load = Beat.window(7s).aggregate(n: count()).emit(n: n)",
        "pattern Still = Beat as b -> NOT Beat within 3s\n\nstream Load = Still.emit(n: b.n)",
    ] {
        let mut program = compile(&format!(
            "event Beat:\n    n: int\n
{beside}

pattern Alone = Beat as b -> NOT Beat within 5s

stream Alert = Alone.emit(n: b.n)
"
        ));
        program.set_max_runs(1);
        for n in 0..10 {
            let beat = event(&("Beat", f64::from(n * 10), &format!("n:{n}")));
            let mut given = shown(&program.feed(beat).unwrap());
            given.retain(|result| result.starts_with("Alert"));
            let alert = (n > 0).then(|| format!("Alert {} @{}", n - 1, n * 10 - 5));
            assert_eq!(given, Vec::from_iter(alert), "{beside}");
        }
        assert_eq!(program.losses().runs_dropped, 0, "{beside}");
    }
}

/// A wait of no length is over once the acks are past its start: an ack of
/// the same instant still cancels it, and one behind an ack already read is
/// over as it starts, in the call of its order. Where the order comes a second
/// behind another, the wait lasts a second.
#[test]
fn a_wait_of_no_length_ends_once_the_acks_are_past_its_start() {
    let rule = format!(
        "{ORDERS}
pattern Unacked = Order as o -> NOT Ack where id == o.id within 0s

stream Alert = Unacked.emit(id: o.id)
"
    );
    let input = [
        ("Order", 1.0, "id:o1"),
        ("Ack", 1.0, "id:o1 ok:true"),
        ("Order", 2.0, "id:o2"),
        ("Ack", 5.0, "id:o9 ok:true"),
        ("Order", 4.0, "id:o4"),
        ("Order", 5.0, "id:o3"),
        ("Order", 4.0, "id:o5"),
        ("Ack", 6.0, "id:o9 ok:true"),
    ];
    assert_eq!(
        given(&rule, &input, &["Alert"]),
        [
            "5: Alert o2 @2",
            "4: Alert o4 @4",
            "6: Alert o5 @4",
            "6: Alert o3 @5"
        ]
    );
}

/// One type feeds a stream that closes on the clock and a wait, and rules
/// below read both. The login at 90 s ends the two: the rules read what
/// `Load` gives first, dated before the deadline of the wait, wherever the
/// filter of the wait is written, and whichever of the two streams the
/// program declares first. `Both` finds its pair, and `Fine` has its first
/// wait cancelled.
#[test]
fn one_event_ends_what_it_passes_in_the_order_of_its_times() {
    let input = [
        ("Order", 60.0, "k:1"),
        ("Login", 65.0, "k:7 ok:true"),
        ("Login", 90.0, "k:8 ok:false"),
        ("Login", 200.0, "k:9 ok:false"),
        ("Login", 201.0, "k:9 ok:true"),
    ];
    let window = "stream Load = Login.window(3s).aggregate(n: count()).emit(n: n)";
    let absence = "pattern Quiet = Login as l -> NOT Login within 3s\n\n\
                   stream Load = Quiet.emit(n: 1)";
    let good = "stream Good = Login.where(ok == true)";
    let bad = "stream Bad = Login.where(ok == false)";
    for (load, at) in [
        (window, ["67.999999999", "102.999999999"]),
        (absence, ["68", "103"]),
    ] {
        for (filters, forbidden, clause) in [
            (good.to_string(), "Good where k == o.k", ""),
            (format!("{good}.emit(k: k)"), "Good where k == o.k", ""),
            (String::new(), "Login where k == o.k and ok == true", ""),
            (String::new(), "Login where k == o.k", ""),
            (
                format!("{good}\n\n{bad}"),
                "Good where k == o.k",
                ".not(Bad where k == o.k)",
            ),
        ] {
            let missed = format!(
                "pattern Unseen = Order as o -> NOT {forbidden} within 10s\n\n\
                 stream Missed = Unseen{clause}.emit(k: o.k)"
            );
            for [first, second] in [[load, missed.as_str()], [missed.as_str(), load]] {
                let src = format!(
                    "event Order:\n    k: int\n\nevent Login:\n    k: int\n    ok: bool\n
{filters}

{first}

{second}

stream Both = Load as l -> Missed as m
    .within(1m)
    .emit(k: m.k, n: l.n)

pattern Calm = Load as l -> NOT Missed within 10s

stream Fine = Calm.emit(n: l.n)
"
                );
                assert_eq!(
                    given(&src, &input, &["Load", "Missed", "Both", "Fine"])[..5],
                    [
                        format!("90: Load 1 @{}", at[0]),
                        "90: Missed 1 @70".to_string(),
                        "90: Both 1 1 @70".to_string(),
                        format!(
                            "200: Load 1 @{}",
                            if at[0] == "68" { "93" } else { "92.999999999" }
                        ),
                        format!("end: Fine 1 @{}", at[1]),
                    ],
                    "{src}"
                );
            }
        }
    }
}

/// An event is read once what its clock has passed has closed: what that
/// gives comes before it, for a rule below. An order with no ack within five
/// seconds warns, and the ack that ends that wait cancels the page the
/// warning would bring; one that comes later pairs with the alert it ended;
/// and the login that ends a window is after the window's result.
#[test]
fn an_event_comes_after_what_its_clock_ends() {
    let orders = "event Order:\n    id: int\n\nevent Ack:\n    id: int\n
pattern Late = Order as o -> NOT Ack where id == o.id within 5s

stream Warn = Late.emit(id: o.id)
";
    let page = format!(
        "{orders}
pattern Later = Warn as w -> NOT Ack where id == w.id within 10s

stream Page = Later.emit(id: w.id)
"
    );
    let input = [
        ("Order", 0.0, "id:1"),
        ("Ack", 7.0, "id:1"),
        ("Ack", 20.0, "id:9"),
        ("Order", 30.0, "id:8"),
        ("Ack", 60.0, "id:9"),
    ];
    assert_eq!(
        given(&page, &input, &["Warn", "Page"]),
        ["7: Warn 1 @5", "60: Warn 8 @35", "60: Page 8 @45"]
    );

    let late = format!(
        "{orders}
stream LateAck = Warn as w -> Ack where id == w.id as a
    .within(1h)
    .emit(id: a.id)
"
    );
    let input = [
        ("Ack", 0.0, "id:9"),
        ("Order", 1.0, "id:1"),
        ("Ack", 30.0, "id:1"),
    ];
    assert_eq!(
        given(&late, &input, &["Warn", "LateAck"]),
        ["30: Warn 1 @6", "30: LateAck 1 @30"]
    );

    let window = "event Login:\n    k: int\n
stream Load = Login.window(10s).aggregate(n: count()).emit(n: n)

stream After = Load as l -> Login as x
    .within(1m)
    .emit(k: x.k, n: l.n)

pattern Last = Load as l -> NOT Login within 5s

stream Over = Last.emit(n: l.n)
";
    let input = [
        ("Login", 0.0, "k:1"),
        ("Login", 5.0, "k:2"),
        ("Login", 12.0, "k:3"),
        ("Login", 40.0, "k:4"),
    ];
    assert_eq!(
        given(window, &input, &["Load", "After", "Over"]),
        [
            "12: Load 2 @9.999999999",
            "12: After 3 2 @12",
            "40: Load 1 @21.999999999",
            "40: Over 1 @26.999999999",
            "40: After 4 1 @40",
            "end: Load 1 @49.999999999",
        ]
    );
}

/// A closure that an absence follows takes its events while the run waits:
/// one read after the forbidden type has passed the deadline still joins the
/// match, as when the two types come in time order.
#[test]
fn a_closure_an_absence_follows_takes_what_comes_before_the_deadline() {
    let in_order = [
        ("A", 0.0, "k:1"),
        ("C", 2.0, "k:1 v:2"),
        ("C", 5.0, "k:1 v:3"),
        ("B", 30.0, "k:1"),
        ("C", 31.0, "k:9 v:0"),
        ("B", 60.0, "k:9"),
    ];
    let mut behind = in_order;
    behind.swap(2, 3);
    for (mode, wanted) in [
        ("", vec!["31: R 1 1 2 @10", "31: R 1 2 3 @10"]),
        (".longest()", vec!["31: R 1 2 3 @10"]),
    ] {
        let src = format!(
            "event A:\n    k: int\n\nevent B:\n    k: int\n\nevent C:\n    k: int\n    v: int\n
pattern Run = A as a -> all C where k == a.k as c -> NOT B where k == a.k within 10s

stream R = Run{mode}.emit(k: a.k, n: count(c), v: c.v)
"
        );
        for input in [in_order, behind] {
            assert_eq!(given(&src, &input, &["R"]), wanted, "{mode}, {input:?}");
        }
    }
}

/// A step reads a stream that only filters at its source, and the
/// `.watermark()` of that stream holds back what the pattern's matches go
/// into too: a window of the pattern's own stream, and one of a stream below.
/// The match at 11 s, read four seconds after an event stamped later, is
/// counted with the one at 10 s.
#[test]
fn the_tolerance_of_a_filter_in_a_step_holds_the_windows_its_matches_reach() {
    let window = ".window(2s).aggregate(n: count()).emit(n: n)";
    let pair = "stream Pair = A as a -> Good where k == a.k as g\n    .within(60s)\n    ";
    for streams in [
        format!("{pair}.emit(k: a.k)\n\nstream W = Pair{window}\n"),
        format!("{pair}{window}\n").replace("stream Pair", "stream W"),
    ] {
        let src = format!(
            "event A:\n    k: int\n\nevent B:\n    k: int\n    v: int\n
stream Good = B.where(v > 2).watermark(out_of_order: 5s)

{streams}"
        );
        let input = [
            ("A", 0.0, "k:1"),
            ("A", 0.5, "k:2"),
            ("B", 10.0, "k:1 v:9"),
            ("A", 30.0, "k:7"),
            ("B", 14.0, "k:9 v:9"),
            ("B", 11.0, "k:2 v:9"),
            ("B", 40.0, "k:8 v:9"),
        ];
        assert_eq!(
            given(&src, &input, &["W"]),
            ["40: W 2 @11.999999999"],
            "{src}"
        );
    }
}

/// The end of the input after a restore of a snapshot that holds no clock,
/// one written before the engine kept them: the pattern has read past the
/// deadline an event that its step filters, and that says the wait is over.
#[test]
fn the_end_of_the_input_goes_by_what_a_pattern_has_read() {
    use varpulis_runtime::Engine;
    let program = varpulis_parser::parse(&format!(
        "{ORDERS}
pattern NoAck = Order where id != \"no\" as o -> NOT Ack where id == o.id within 10s

stream Alert = NoAck.emit(id: o.id)
"
    ))
    .unwrap();
    let mut engine = Engine::new_sync();
    engine.load(&program).unwrap();
    let input = [
        ("Order", 0.0, "id:o1"),
        ("Ack", 5.0, "id:zz ok:true"),
        ("Order", 20.0, "id:no"),
    ];
    engine
        .process_batch_sync(input.iter().map(event).collect())
        .unwrap();
    let mut checkpoint = engine.create_checkpoint();
    checkpoint.source_clocks.clear();
    for clocks in ["kept", "none"] {
        if clocks == "none" {
            engine = Engine::new_sync();
            engine.load(&program).unwrap();
            engine.restore_checkpoint(&checkpoint).unwrap();
        }
        engine.flush_end_of_input_sync().unwrap();
        let times: Vec<DateTime<Utc>> = engine
            .take_collected_outputs()
            .iter()
            .map(|alert| alert.timestamp)
            .collect();
        assert_eq!(
            times,
            [midnight() + TimeDelta::seconds(10)],
            "clocks {clocks}"
        );
    }
}

/// Only the types that a stream reads have a clock: ten thousand others take
/// no room in the snapshot, with an idle grace set or not, and a restore
/// leaves out the clock a snapshot holds of one.
#[test]
fn a_type_no_stream_reads_has_no_clock() {
    use varpulis_runtime::Engine;
    let program = varpulis_parser::parse(&format!(
        "{ORDERS}
pattern NoAck = Order as o -> NOT Ack where id == o.id within 10s

stream Alert = NoAck.emit(id: o.id)
"
    ))
    .unwrap();
    let mut engine = Engine::new_sync();
    engine.load(&program).unwrap();
    engine
        .process_batch_sync(vec![
            event(&("Order", 1.0, "id:o1")),
            event(&("Ack", 2.0, "id:zz ok:true")),
        ])
        .unwrap();
    for i in 0..10_000 {
        let unread = event(&(&format!("Unread{i}"), 3.0, "id:u"));
        engine.process_batch_sync(vec![unread]).unwrap();
        if i == 5_000 {
            engine.set_idle_grace(Some(Duration::from_secs(5)));
        }
    }
    let later = std::time::Instant::now() + Duration::from_mins(1);
    engine.tick_sync_at(later).unwrap();
    let clocks = |engine: &Engine| {
        let mut types: Vec<String> = engine
            .create_checkpoint()
            .source_clocks
            .into_keys()
            .collect();
        types.sort();
        types
    };
    assert_eq!(clocks(&engine), ["Ack", "Order"]);

    let mut checkpoint = engine.create_checkpoint();
    let clock = checkpoint.source_clocks["Ack"];
    checkpoint.source_clocks.insert("Unread1".into(), clock);
    let mut restored = Engine::new_sync();
    restored.load(&program).unwrap();
    restored.restore_checkpoint(&checkpoint).unwrap();
    assert_eq!(clocks(&restored), ["Ack", "Order"]);
}
