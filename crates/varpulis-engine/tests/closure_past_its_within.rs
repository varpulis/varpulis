//! A pattern that is one closure (`all A within 5s`) has one run at a time:
//! the run takes every event its `within` covers, and the first event past
//! it opens the next. So does the first event past it while the run stays
//! open behind the clock, for events that come late: under a `.watermark()`,
//! or while a type the pattern waits for lags. What the clock holds back
//! comes out later, and the matches are the same.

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

/// The bursts of `events`, in time order, worked out from the rule: the
/// first event of a group opens one, which takes every event of the group
/// no more than 5 seconds after it; the next event opens another. Under
/// `each`, one match per event a burst takes; else one per burst that ends
/// before the last event read, at `last`.
fn by_the_rule(events: &[(String, i64)], keyed: bool, each: bool, last: i64) -> Vec<String> {
    let mut open: std::collections::BTreeMap<String, (String, i64, usize)> = Default::default();
    let mut out = Vec::new();
    let end = |(g, from, n): (String, i64, usize), out: &mut Vec<String>| {
        if !each && from + 5 < last {
            out.push(format!("\"{g}\" from {from} count {n}"));
        }
    };
    for (g, secs) in events {
        let key = if keyed { g.clone() } else { String::new() };
        match open.get_mut(&key) {
            Some((_, from, n)) if *secs <= *from + 5 => *n += 1,
            _ => {
                if let Some(was) = open.insert(key.clone(), (g.clone(), *secs, 1)) {
                    end(was, &mut out);
                }
            }
        }
        if each {
            let (g, from, n) = &open[&key];
            out.push(format!("\"{g}\" from {from} count {n}"));
        }
    }
    for was in open.into_values() {
        end(was, &mut out);
    }
    out.sort();
    out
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
            let src = closure("", &below);
            assert_eq!(matches(&src, &events), wanted, "{src}\n{input:?}");
        }
    }
    assert!(bursts > 500, "{bursts} bursts");
}
