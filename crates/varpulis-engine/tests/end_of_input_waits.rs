//! At the end of the input, `Program::end_of_input` completes every wait
//! whose deadline the latest event or result its pattern reads has passed,
//! the results that call gives included, whatever `.watermark()` the stream
//! that reads the pattern holds. A result before the deadline that the wait
//! forbids cancels it. Each stream reads its inputs in time order: a pattern
//! below reads the match before any result dated after it, whatever path
//! that result takes. The same fed one event at a time or in one batch, and
//! after a snapshot and a restore.

use varpulis_engine::{event_from_json, Emit, Program};

/// A deploy with no health report of its service within two minutes. The
/// reports come from a one-minute window over the probes, by service; the
/// stream that reads the pattern holds a watermark of a minute.
const UNCHECKED: &str = "
event Deploy:
    service: str

event Probe:
    service: str

stream Health = Probe
    .partition_by(service)
    .window(1m)
    .aggregate(service: last(service), probes: count())
    .emit(service: service, probes: probes)

pattern Unchecked =
    Deploy as d
    -> NOT Health where service == d.service
    within 2m

stream Alert = Unchecked
    .watermark(out_of_order: 1m)
    .emit(service: d.service)
";

/// The payload of an event for `service` at `time` on 2026-12-20.
fn payload(time: &str, service: &str) -> String {
    format!(r#"{{"@timestamp": "2026-12-20T{time}Z", "service": "{service}"}}"#)
}

/// Each result: its stream, its service and its time.
fn shown(out: &[Emit]) -> Vec<String> {
    out.iter()
        .map(|emit| {
            let service = emit.to_json()["service"].clone();
            format!("{} {service} {}", emit.stream, emit.event.timestamp)
        })
        .collect()
}

/// What the end of the input gives after `input`, fed one event at a time,
/// which gives nothing; fed in one batch, and after a snapshot and a
/// restore, the end of the input gives the same.
fn at_the_end(input: &[(&str, &str, &str)]) -> Vec<String> {
    at_the_end_of(UNCHECKED, input)
}

/// [`at_the_end`] of the program `src`.
fn at_the_end_of(src: &str, input: &[(&str, &str, &str)]) -> Vec<String> {
    let mut program = Program::compile(src).unwrap();
    for (event_type, time, service) in input {
        let out = program
            .feed_json(event_type, payload(time, service).as_bytes())
            .unwrap();
        assert!(out.is_empty(), "{:?}", shown(&out));
    }
    let snapshot = program.snapshot().unwrap();
    let end = shown(&program.end_of_input().unwrap());

    let mut batch = Program::compile(src).unwrap();
    let events = input
        .iter()
        .map(|(event_type, time, service)| {
            event_from_json(event_type, payload(time, service).as_bytes()).unwrap()
        })
        .collect();
    assert!(batch.feed_batch(events).unwrap().is_empty());
    assert_eq!(shown(&batch.end_of_input().unwrap()), end, "in one batch");

    let mut restored = Program::compile(src).unwrap();
    restored.restore(&snapshot).unwrap();
    assert_eq!(shown(&restored.end_of_input().unwrap()), end, "restored");
    end
}

/// The deploy of `api` at 10:00 waits until 10:02. The last probe, of `db`
/// at 10:01:30, opens a window the end of the input closes: its report, at
/// the window's last instant, passes the deadline, and the alert comes right
/// before it, dated at the deadline. A probe of `api` there gives a report
/// past the deadline too, which cancels nothing.
#[test]
fn a_report_the_end_gives_past_the_deadline_completes_the_wait() {
    for service in ["db", "api"] {
        let end = at_the_end(&[
            ("Deploy", "10:00:00", "api"),
            ("Probe", "10:01:30", service),
        ]);
        assert_eq!(
            end,
            [
                "Alert \"api\" 2026-12-20 10:02:00 UTC".to_string(),
                format!("Health \"{service}\" 2026-12-20 10:02:29.999999999 UTC"),
            ]
        );
    }
}

/// A probe of `api` at 10:00:40 as well: its window is still open when
/// the input ends, and the end of the input closes it first. Its report,
/// before the deadline, cancels the wait.
#[test]
fn a_report_the_end_gives_before_the_deadline_cancels_the_wait() {
    let end = at_the_end(&[
        ("Deploy", "10:00:00", "api"),
        ("Probe", "10:00:40", "api"),
        ("Probe", "10:01:30", "db"),
    ]);
    assert_eq!(
        end,
        [
            "Health \"api\" 2026-12-20 10:01:39.999999999 UTC",
            "Health \"db\" 2026-12-20 10:02:29.999999999 UTC",
        ]
    );
}

/// The last probe at 10:01:50: its report passes the deadline of the
/// deploy at 10:00:00, whose alert comes before it, and not that of the
/// deploy at 10:01:00, which stays open.
#[test]
fn a_wait_whose_deadline_nothing_passes_stays_open() {
    let end = at_the_end(&[
        ("Deploy", "10:00:00", "api"),
        ("Deploy", "10:01:00", "web"),
        ("Probe", "10:01:50", "db"),
    ]);
    assert_eq!(
        end,
        [
            "Alert \"api\" 2026-12-20 10:02:00 UTC",
            "Health \"db\" 2026-12-20 10:02:49.999999999 UTC",
        ]
    );
}

/// [`UNCHECKED`] with a pattern below the alerts that reads them and the
/// reports: an alert with no report of its service within 30 seconds, or,
/// `answered`, the first report of its service within 30 seconds. `alert`
/// sits in the stream of the alerts, `below` in the stream that reads the
/// pattern below.
fn below_unchecked(alert: &str, below: &str, answered: bool) -> String {
    let (pattern, stream) = if answered {
        (
            "pattern Answered =
    Alert as a
    -> Health where service == a.service as h
    within 30s",
            format!("stream Followed = Answered{below}\n    .emit(service: a.service)\n"),
        )
    } else {
        (
            "pattern Unanswered =
    Alert as a
    -> NOT Health where service == a.service
    within 30s",
            format!("stream Stale = Unanswered{below}\n    .emit(service: a.service)\n"),
        )
    };
    format!(
        "
event Deploy:
    service: str

event Probe:
    service: str

stream Health = Probe
    .partition_by(service)
    .window(1m)
    .aggregate(service: last(service), probes: count())
    .emit(service: service, probes: probes)

pattern Unchecked =
    Deploy as d
    -> NOT Health where service == d.service
    within 2m

stream Alert = Unchecked{alert}
    .emit(service: d.service)

{pattern}

{stream}"
    )
}

/// The deploy of `api` at 10:00 waits until 10:02. The probes of `api` at
/// 10:01:05 and of `db` at 10:01:40 open windows the end of the input
/// closes. The report of `api`, at 10:02:04.999999999, passes the deadline:
/// the alert comes before it, to the pattern below as to the output. Inside
/// the 30 seconds after the alert, that report cancels the wait below,
/// which the report of `db`, at 10:02:39.999999999, would pass; or the
/// pattern below takes it as the first report of `api` after the alert.
/// With or without a watermark of a minute on each of the two streams.
#[test]
fn a_pattern_below_takes_the_alert_before_the_report_that_passes_its_deadline() {
    let input = [
        ("Deploy", "10:00:00", "api"),
        ("Probe", "10:01:05", "api"),
        ("Probe", "10:01:40", "db"),
    ];
    let alert = "Alert \"api\" 2026-12-20 10:02:00 UTC";
    let api = "Health \"api\" 2026-12-20 10:02:04.999999999 UTC";
    let db = "Health \"db\" 2026-12-20 10:02:39.999999999 UTC";
    let followed = "Followed \"api\" 2026-12-20 10:02:04.999999999 UTC";
    let held = "\n    .watermark(out_of_order: 1m)";
    for (answered, wanted) in [
        (false, vec![alert, api, db]),
        (true, vec![alert, api, followed, db]),
    ] {
        for (above, below) in [("", ""), (held, ""), ("", held), (held, held)] {
            let src = below_unchecked(above, below, answered);
            assert_eq!(at_the_end_of(&src, &input), wanted, "{src}");
        }
    }
}

/// Batches of sales by group over 20 seconds; `between`, which reads them;
/// an alert when a shipment sees no result of `above` of its group within
/// 25 seconds; and below it, a wait for no batch of its group within 10
/// seconds.
fn alert_between(between: &str, above: &str) -> String {
    format!(
        "
event Sale:
    g: str

event Ship:
    g: str

stream Batch = Sale
    .partition_by(g)
    .window(20s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

{between}
pattern Unbatched =
    Ship as s
    -> NOT {above} where g == s.g
    within 25s

stream Alert = Unbatched
    .emit(g: s.g)

pattern Unanswered =
    Alert as a
    -> NOT Batch where g == a.g
    within 10s

stream Stale = Unanswered
    .emit(g: a.g)
"
    )
}

/// The alerts and the stale alerts `src` gives at the end of `input`, each
/// event a type, seconds after 10:00 on 2026-12-20, and a group: fed one
/// event at a time, which gives none; fed in one batch, and after a
/// snapshot and a restore, the end of the input gives the same.
fn alerts_at_the_end(src: &str, input: &[(&str, i64, &str)]) -> Vec<String> {
    let payload = |secs: i64, g: &str| {
        format!(
            r#"{{"@timestamp": "2026-12-20T10:{:02}:{:02}Z", "g": "{g}"}}"#,
            secs / 60,
            secs % 60
        )
    };
    let alerts = |out: Vec<Emit>| -> Vec<String> {
        out.iter()
            .filter(|emit| emit.stream == "Alert" || emit.stream == "Stale")
            .map(|emit| {
                let g = emit.to_json()["g"].clone();
                format!("{} {g} {}", emit.stream, emit.event.timestamp)
            })
            .collect()
    };
    let mut program = Program::compile(src).unwrap();
    for (event_type, secs, g) in input {
        let out = program
            .feed_json(event_type, payload(*secs, g).as_bytes())
            .unwrap();
        assert!(alerts(out).is_empty());
    }
    let snapshot = program.snapshot().unwrap();
    let end = alerts(program.end_of_input().unwrap());

    let mut batch = Program::compile(src).unwrap();
    let events = input
        .iter()
        .map(|(event_type, secs, g)| {
            event_from_json(event_type, payload(*secs, g).as_bytes()).unwrap()
        })
        .collect();
    assert!(alerts(batch.feed_batch(events).unwrap()).is_empty());
    assert_eq!(alerts(batch.end_of_input().unwrap()), end, "in one batch");

    let mut restored = Program::compile(src).unwrap();
    restored.restore(&snapshot).unwrap();
    assert_eq!(alerts(restored.end_of_input().unwrap()), end, "restored");
    end
}

/// The pattern above forbids the big batches, a filter of the batches; the
/// pattern below reads the batches. The shipment of `east` at 10:00:10
/// waits until 10:00:35, which the big batch of `east` the end of the input
/// gives at 10:00:37.999 passes. The alert reaches the pattern below before
/// the batch of `east` at 10:00:37.999, which cancels its wait.
#[test]
fn a_pattern_below_reads_the_match_before_a_result_a_stream_between_gives_the_pattern_above() {
    let big = "stream Big = Batch\n    .where(n > 0)\n    .emit(g: g, n: n)\n";
    let input = [
        ("Sale", 0, "north"),
        ("Ship", 10, "east"),
        ("Sale", 18, "east"),
        ("Sale", 27, "west"),
    ];
    assert_eq!(
        alerts_at_the_end(&alert_between(big, "Big"), &input),
        ["Alert \"east\" 2026-12-20 10:00:35 UTC"]
    );
}

/// The pattern above forbids the results of a window over the batches, of
/// 40 seconds by group; the pattern below reads the batches. The shipment
/// of `east` at 10:01:10 waits until 10:01:35, which the window of `x` the
/// end of the input closes passes. The alert reaches the pattern below
/// before the batch of `east` at 10:01:39.999, which cancels its wait.
#[test]
fn a_pattern_below_reads_the_match_before_a_result_of_a_window_over_the_window_above() {
    let daily = "stream Daily = Batch
    .partition_by(g)
    .window(40s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)
";
    let input = [
        ("Sale", 0, "north"),
        ("Sale", 25, "north"),
        ("Sale", 62, "x"),
        ("Ship", 70, "east"),
        ("Sale", 80, "east"),
        ("Sale", 90, "west"),
    ];
    assert_eq!(
        alerts_at_the_end(&alert_between(daily, "Daily"), &input),
        ["Alert \"east\" 2026-12-20 10:01:35 UTC"]
    );
}
