//! A pattern that is one closure (`all A within 5s`) has one run at a time:
//! the run takes every event its `within` covers, and the first event past
//! it opens the next. So does the first event past it while the run stays
//! open behind the clock, for events that come late: under a `.watermark()`,
//! or while a type the pattern waits for lags. What the clock holds back
//! comes out later, and the matches are the same. A late event that no open
//! run covers opens its own.

use varpulis_engine::{Event, Program};

const START: i64 = 1_760_000_000;

fn event(event_type: &str, g: &str, secs: i64) -> Event {
    let at = chrono::DateTime::from_timestamp(START + secs, 0).unwrap();
    Event::new(event_type)
        .with_timestamp(at)
        .with_field("g", g)
        .with_field("at", secs)
}

/// What the program gives over `events` then the end of the input, each
/// result shown by its fields, in the order of its text.
fn matches(src: &str, events: &[Event]) -> Vec<String> {
    let mut program = Program::compile(src).unwrap_or_else(|e| panic!("{e}\n{src}"));
    let mut out = Vec::new();
    for event in events {
        out.extend(program.feed(event.clone()).unwrap());
    }
    out.extend(program.end_of_input().unwrap());
    assert_eq!(program.losses().runs_dropped, 0, "{src}");
    let mut shown: Vec<String> = out
        .iter()
        .map(|emit| {
            let json = emit.to_json();
            format!("{} from {} count {}", json["g"], json["from"], json["n"])
        })
        .collect();
    shown.sort();
    shown
}

/// `all A` within 5 seconds, with `clause` in the pattern and `below` in the
/// stream that reads it.
fn closure(clause: &str, below: &str) -> String {
    format!(
        "event A:
    g: str
    at: int

event B:
    g: str
    at: int

pattern Burst =
    all A as a
    within 5s{clause}

stream Bursts = Burst{below}
    .emit(g: first(a).g, from: first(a).at, n: count(a))
"
    )
}

const HELD: &str = "\n    .watermark(out_of_order: 1000s)";

#[test]
fn each_event_past_the_within_opens_the_next_run() {
    let events: Vec<Event> = [0, 1, 10, 11, 20, 30, 60]
        .map(|secs| event("A", "k", secs))
        .to_vec();
    let bursts = [
        r#""k" from 0 count 2"#,
        r#""k" from 10 count 2"#,
        r#""k" from 20 count 1"#,
        r#""k" from 30 count 1"#,
        r#""k" from 60 count 1"#,
    ];
    let one_each = [
        r#""k" from 0 count 1"#,
        r#""k" from 0 count 2"#,
        r#""k" from 10 count 1"#,
        r#""k" from 10 count 2"#,
        r#""k" from 20 count 1"#,
        r#""k" from 30 count 1"#,
        r#""k" from 60 count 1"#,
    ];
    for held in ["", HELD] {
        let each = closure("", held);
        assert_eq!(matches(&each, &events), one_each, "{each}");
        // The last burst is still open when the input ends.
        let longest = closure("", &format!("{held}\n    .longest()"));
        assert_eq!(matches(&longest, &events), bursts[..4], "{longest}");
    }
}

/// `.not(B)` makes the pattern wait for the clock of `B`, which has said
/// nothing yet: the bursts stay open until the input ends, and are the same
/// as when `B` keeps up.
#[test]
fn a_type_that_lags_holds_the_matches_and_loses_none() {
    let src = closure("", "\n    .not(B where g == a.g)\n    .longest()");
    let events: Vec<Event> = [0, 1, 10, 11, 20, 30, 60]
        .map(|secs| event("A", "k", secs))
        .to_vec();
    let mut with_b = Vec::new();
    for a in &events {
        with_b.push(a.clone());
        // Of a group no burst has.
        with_b.push(
            Event::new("B")
                .with_timestamp(a.timestamp)
                .with_field("g", "other"),
        );
    }
    let bursts = [
        r#""k" from 0 count 2"#,
        r#""k" from 10 count 2"#,
        r#""k" from 20 count 1"#,
        r#""k" from 30 count 1"#,
    ];
    assert_eq!(matches(&src, &with_b), bursts, "B keeps up");
    assert_eq!(matches(&src, &events), bursts, "B says nothing");
}

/// A xorshift generator: the cases are the same on every run.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// A burst worked out from the rule: the group of its first event, its first
/// and latest times, and how many events it takes.
struct Burst {
    g: String,
    from: i64,
    latest: i64,
    n: usize,
}

impl Burst {
    fn shown(&self) -> String {
        format!("\"{}\" from {} count {}", self.g, self.from, self.n)
    }
}

/// The bursts of `events`, in the order they arrive, worked out from the
/// rule: an event that no burst of its group covers, 5 seconds from its
/// first event, opens one; else each burst that covers it takes it, unless
/// it holds a later one. Under `each`, one match per event a burst takes;
/// else one per burst that ends before `last`, the latest time read.
fn by_the_rule(events: &[(String, i64)], keyed: bool, each: bool, last: i64) -> Vec<String> {
    let mut open: std::collections::BTreeMap<String, Vec<Burst>> = Default::default();
    let mut out = Vec::new();
    for (g, secs) in events {
        let key = if keyed { g.clone() } else { String::new() };
        let bursts = open.entry(key).or_default();
        let mut covered = false;
        for burst in &mut *bursts {
            if !(burst.from..=burst.from + 5).contains(secs) {
                continue;
            }
            covered = true;
            if burst.latest <= *secs {
                burst.latest = *secs;
                burst.n += 1;
                if each {
                    out.push(burst.shown());
                }
            }
        }
        if !covered {
            let burst = Burst {
                g: g.clone(),
                from: *secs,
                latest: *secs,
                n: 1,
            };
            if each {
                out.push(burst.shown());
            }
            bursts.push(burst);
        }
    }
    if !each {
        let ended = open
            .values()
            .flatten()
            .filter(|burst| burst.from + 5 < last);
        out.extend(ended.map(Burst::shown));
    }
    out.sort();
    out
}

/// The stream's operators for a case: per key or not, one match per event
/// or one per burst, the clock `held` back.
fn below(keyed: bool, each: bool, held: &str) -> String {
    let mut below = String::new();
    if keyed {
        below += "\n    .partition_by(g)";
    }
    if !held.is_empty() {
        below += &format!("\n    .watermark(out_of_order: {held})");
    }
    if !each {
        below += "\n    .longest()";
    }
    below
}

/// Over generated inputs in time order, with and without groups, each match
/// or one per burst: the pattern gives what the rule says, whether or not a
/// watermark holds its clock back, and by how much.
#[test]
fn a_watermark_changes_no_burst() {
    let mut rng = Rng(0x2026_1222);
    let mut bursts = 0;
    for _ in 0..150 {
        let mut secs = 0;
        let input: Vec<(String, i64)> = (0..5 + rng.below(30))
            .map(|_| {
                secs += [0, 1, 2, 3, 5, 6, 9][rng.below(7) as usize];
                (["k", "m"][rng.below(2) as usize].to_string(), secs)
            })
            .collect();
        let events: Vec<Event> = input.iter().map(|(g, at)| event("A", g, *at)).collect();
        let keyed = rng.below(2) == 0;
        let each = rng.below(2) == 0;
        let wanted = by_the_rule(&input, keyed, each, secs);
        bursts += wanted.len();
        for held in ["", "5s", "12s", "1000s"] {
            let src = closure("", &below(keyed, each, held));
            assert_eq!(matches(&src, &events), wanted, "{src}\n{input:?}");
        }
    }
    assert!(bursts > 500, "{bursts} bursts");
}

/// The same with events that come late, up to 25 seconds, inside the
/// watermark: one stamped before a burst that is open, and past the one
/// before it, opens its own.
#[test]
fn a_late_event_that_no_burst_covers_opens_its_own() {
    let src = closure("", &below(false, false, "1000s"));
    let events = [0, 20, 10, 11, 21, 60].map(|secs| event("A", "k", secs));
    let bursts = [
        r#""k" from 0 count 1"#,
        r#""k" from 10 count 2"#,
        r#""k" from 20 count 2"#,
    ];
    assert_eq!(matches(&src, &events), bursts);

    let mut rng = Rng(0x2026_1222);
    let (mut bursts, mut late) = (0, 0);
    for _ in 0..150 {
        let (mut secs, mut last) = (0, 0);
        let input: Vec<(String, i64)> = (0..5 + rng.below(30))
            .map(|_| {
                secs += [0, 1, 2, 3, 5, 6, 9][rng.below(7) as usize];
                let behind = [0, 0, 0, 4, 11, 25][rng.below(6) as usize];
                let at = (secs - behind).max(0);
                late += usize::from(at < last);
                last = last.max(at);
                (["k", "m"][rng.below(2) as usize].to_string(), at)
            })
            .collect();
        let events: Vec<Event> = input.iter().map(|(g, at)| event("A", g, *at)).collect();
        let keyed = rng.below(2) == 0;
        let each = rng.below(2) == 0;
        let wanted = by_the_rule(&input, keyed, each, last);
        bursts += wanted.len();
        let src = closure("", &below(keyed, each, "1000s"));
        assert_eq!(matches(&src, &events), wanted, "{src}\n{input:?}");
    }
    assert!(bursts > 500 && late > 500, "{bursts} bursts, {late} late");
}

/// An event whose time cannot be read is placed at the latest time read of
/// its type. Past the last burst, it opens the next one, under a watermark
/// as without.
#[test]
fn an_event_without_a_usable_time_opens_the_next_burst() {
    let condition = "event A:
    g: str
    at: int
    ok: bool

pattern Burst =
    all A where ok as a
    within 5s

stream Bursts = Burst";
    let lines =
        [(0, true), (10, false)].map(|(secs, ok)| event("A", "k", secs).with_field("ok", ok));
    let unread = r#"{"event_type":"A","@timestamp":"at noon","g":"k","at":11,"ok":true}"#;
    for held in ["", HELD] {
        let src = format!(
            "{condition}{held}\n    .emit(g: first(a).g, from: first(a).at, n: count(a))\n"
        );
        let mut program = Program::compile(&src).unwrap_or_else(|e| panic!("{e}\n{src}"));
        let mut out = Vec::new();
        for event in &lines {
            out.extend(program.feed(event.clone()).unwrap());
        }
        out.extend(program.feed_json("A", unread.as_bytes()).unwrap());
        out.extend(program.end_of_input().unwrap());
        assert_eq!(program.losses().times_unreadable, 1, "{src}");
        let from: Vec<String> = out
            .iter()
            .map(|e| e.to_json()["from"].to_string())
            .collect();
        assert_eq!(from, ["0", "11"], "{src}");
    }
}
