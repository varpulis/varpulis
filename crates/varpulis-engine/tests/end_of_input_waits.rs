//! At the end of the input, `Program::end_of_input` completes every wait
//! whose deadline the latest event or result its pattern reads has passed,
//! the results that call gives included, whatever `.watermark()` the stream
//! that reads the pattern holds. A result before the deadline that the wait
//! forbids cancels it. The same fed one event at a time or in one batch,
//! and after a snapshot and a restore.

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
    let mut program = Program::compile(UNCHECKED).unwrap();
    for (event_type, time, service) in input {
        let out = program
            .feed_json(event_type, payload(time, service).as_bytes())
            .unwrap();
        assert!(out.is_empty(), "{:?}", shown(&out));
    }
    let snapshot = program.snapshot().unwrap();
    let end = shown(&program.end_of_input().unwrap());

    let mut batch = Program::compile(UNCHECKED).unwrap();
    let events = input
        .iter()
        .map(|(event_type, time, service)| {
            event_from_json(event_type, payload(time, service).as_bytes()).unwrap()
        })
        .collect();
    assert!(batch.feed_batch(events).unwrap().is_empty());
    assert_eq!(shown(&batch.end_of_input().unwrap()), end, "in one batch");

    let mut restored = Program::compile(UNCHECKED).unwrap();
    restored.restore(&snapshot).unwrap();
    assert_eq!(shown(&restored.end_of_input().unwrap()), end, "restored");
    end
}

/// The deploy of `api` at 10:00 waits until 10:02. The last probe, of `db`
/// at 10:01:30, opens a window the end of the input closes: its report, at
/// the window's last instant, passes the deadline, and the alert comes right
/// after it, dated at the deadline. A probe of `api` there gives a report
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
                format!("Health \"{service}\" 2026-12-20 10:02:29.999999999 UTC"),
                "Alert \"api\" 2026-12-20 10:02:00 UTC".to_string(),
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
/// deploy at 10:00:00, and not that of the deploy at 10:01:00, which stays
/// open.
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
            "Health \"db\" 2026-12-20 10:02:49.999999999 UTC",
            "Alert \"api\" 2026-12-20 10:02:00 UTC",
        ]
    );
}
