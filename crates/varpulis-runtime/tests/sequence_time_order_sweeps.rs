//! H45 on random inputs: events of a few types, stamped at random in 30
//! seconds, arrive in random order. Every match holds its steps in time
//! order and inside its window, and was cancelled when an absence or a
//! `.not()` saw a forbidden event arrive while the run was open, stamped
//! inside the run. A sequence of plain steps has the matches of time order
//! where each type comes in its own; under `.strict()`, each step takes the
//! first event it could.
//!
//! Each sweep runs a tenth of its inputs by default, in a few seconds. All
//! of them:
//!
//! ```text
//! VARPULIS_FULL_SWEEPS=1 cargo test --release -p varpulis-runtime \
//!     --test sequence_time_order_sweeps
//! ```

mod common;

use std::sync::mpsc;

use chrono::{DateTime, TimeZone, Utc};
use common::Engine;
use varpulis_core::Value;
use varpulis_parser::parse;
use varpulis_runtime::event::Event;

const T0: i64 = 1_790_000_000;

fn at(secs: i64) -> DateTime<Utc> {
    Utc.timestamp_opt(T0 + secs, 0).unwrap()
}

#[derive(Clone, Debug)]
struct In {
    kind: &'static str,
    ts: i64,
    key: &'static str,
}

fn to_event(i: usize, e: &In) -> Event {
    Event::new(e.kind)
        .with_timestamp(at(e.ts))
        .with_field("n", Value::Int(e.ts))
        .with_field("id", Value::Int(i as i64))
        .with_field("k", Value::Str(e.key.into()))
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn gen(rng: &mut Rng, kinds: &[&'static str], len: usize, keyed: bool) -> Vec<In> {
    (0..len)
        .map(|_| In {
            kind: kinds[rng.below(kinds.len() as u64) as usize],
            ts: rng.below(30) as i64,
            key: if keyed && rng.below(2) == 0 { "y" } else { "x" },
        })
        .collect()
}

fn run(code: &str, events: &[In]) -> Vec<Event> {
    let program = parse(code).expect("parse");
    let (tx, rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");
    let mut out = Vec::new();
    for (i, e) in events.iter().enumerate() {
        engine.process(to_event(i, e)).expect("process");
        while let Ok(mut e) = rx.try_recv() {
            e.data.insert("__at".into(), Value::Int(i as i64));
            out.push(e);
        }
    }
    out
}

fn emitted_at(e: &Event) -> usize {
    ids(e, "__at")[0]
}

/// Each step after the first is the first event of its kind that arrived
/// after the step before, stamped at or after it and inside the window:
/// an earlier such event would have been taken instead.
fn check_next(events: &[In], out: &Event, fields: &[&str], keyed: bool) -> Result<(), String> {
    let seq = check_order(events, out, fields)?;
    let first = seq[0];
    for (j, w) in seq.windows(2).enumerate() {
        let (p, q) = (w[0], w[1]);
        let kind = events[q].kind;
        for (i, e) in events.iter().enumerate().take(q).skip(p + 1) {
            if e.kind == kind
                && e.ts >= events[p].ts
                && e.ts <= events[first].ts + W
                && (!keyed || e.key == events[first].key)
            {
                return Err(format!(
                    "step {} is #{q}, but #{i} {}@{} came first",
                    j + 1,
                    e.kind,
                    e.ts
                ));
            }
        }
    }
    Ok(())
}

fn ids(e: &Event, field: &str) -> Vec<usize> {
    match e.get(field) {
        Some(Value::Int(n)) => vec![*n as usize],
        Some(Value::Array(a)) => a
            .iter()
            .map(|v| match v {
                Value::Int(n) => *n as usize,
                other => panic!("{field}: {other:?}"),
            })
            .collect(),
        Some(Value::Null) | None => vec![],
        other => panic!("{field}: {other:?} in {e:?}"),
    }
}

fn show(events: &[In]) -> String {
    events
        .iter()
        .enumerate()
        .map(|(i, e)| {
            format!(
                "#{i} {}@{}{}",
                e.kind,
                e.ts,
                if e.key == "y" { "(y)" } else { "" }
            )
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// Steps in order: each field's ids (a list for a closure), in pattern
/// order. Their stamps must not go down, and their arrivals must go up.
fn check_order(events: &[In], out: &Event, fields: &[&str]) -> Result<Vec<usize>, String> {
    let mut seq = Vec::new();
    for f in fields {
        seq.extend(ids(out, f));
    }
    for w in seq.windows(2) {
        let (p, q) = (&events[w[0]], &events[w[1]]);
        if q.ts < p.ts {
            return Err(format!(
                "step #{} @{} after #{} @{}",
                w[1], q.ts, w[0], p.ts
            ));
        }
    }
    Ok(seq)
}

/// No forbidden event of `kind` arrived strictly between arrivals `from`
/// and `to`, stamped in [lo, hi].
fn check_absent(
    events: &[In],
    kind: &str,
    from: usize,
    to: usize,
    lo: i64,
    hi: i64,
    key: Option<&str>,
) -> Result<(), String> {
    for (i, e) in events.iter().enumerate().take(to).skip(from + 1) {
        if e.kind == kind && e.ts >= lo && e.ts <= hi && key.is_none_or(|k| k == e.key) {
            return Err(format!(
                "{kind} #{i} @{} inside [{lo}, {hi}] arrived between #{from} and #{to}",
                e.ts
            ));
        }
    }
    Ok(())
}

const W: i64 = 20;

/// How many of a sweep's `all` inputs to run: a tenth, unless
/// `VARPULIS_FULL_SWEEPS` is set.
fn inputs(all: usize) -> usize {
    if std::env::var_os("VARPULIS_FULL_SWEEPS").is_some() {
        all
    } else {
        all / 10
    }
}

fn sweep(
    name: &str,
    code: &str,
    kinds: &[&'static str],
    keyed: bool,
    iters: usize,
    check: impl Fn(&[In], &Event) -> Result<(), String>,
) {
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15 ^ (name.len() as u64 * 7919));
    let mut failures = Vec::new();
    let mut total = 0usize;
    for _ in 0..inputs(iters) {
        let len = 6 + rng.below(8) as usize;
        let events = gen(&mut rng, kinds, len, keyed);
        let out = run(code, &events);
        total += out.len();
        for o in &out {
            if let Err(why) = check(&events, o) {
                failures.push(format!(
                    "{why}\n    input: {}\n    output: {:?}",
                    show(&events),
                    o.data
                ));
                break;
            }
        }
        if failures.len() >= 3 {
            break;
        }
    }
    eprintln!("{name}: {total} matches checked");
    assert!(failures.is_empty(), "{name}:\n  {}", failures.join("\n  "));
}

fn seq_check(fields: &'static [&'static str]) -> impl Fn(&[In], &Event) -> Result<(), String> {
    move |events, out| {
        let seq = check_order(events, out, fields)?;
        let (first, last) = (seq[0], *seq.last().unwrap());
        if events[last].ts - events[first].ts > W {
            return Err("past the window".into());
        }
        Ok(())
    }
}

#[test]
fn plain_sequence() {
    let code =
        "stream S = A as a -> B as b -> C as c .within(20s) .emit(a: a.id, b: b.id, c: c.id)";
    sweep(
        "plain",
        code,
        &["A", "B", "C"],
        false,
        3000,
        seq_check(&["a", "b", "c"]),
    );
}

#[test]
fn plain_sequence_partitioned() {
    let code = "stream S = A as a -> B as b -> C as c .within(20s) .partition_by(k) .emit(a: a.id, b: b.id, c: c.id)";
    sweep(
        "plain-part",
        code,
        &["A", "B", "C"],
        true,
        3000,
        seq_check(&["a", "b", "c"]),
    );
}

#[test]
fn strict_and_stnm() {
    for mode in [".strict()", ".stnm()"] {
        let code = format!(
            "stream S = A as a -> B as b -> C as c .within(20s) {mode} .emit(a: a.id, b: b.id, c: c.id)"
        );
        sweep(
            mode,
            &code,
            &["A", "B", "C"],
            false,
            2000,
            seq_check(&["a", "b", "c"]),
        );
    }
}

#[test]
fn closures_in_each_mode() {
    for mode in [".each()", ".longest()", ".subsets()"] {
        for part in ["", ".partition_by(k)"] {
            let code = format!(
                "stream S = A as a -> all B as b -> C as c .within(20s) {part} {mode} .emit(a: a.id, bs: collect(b.id), c: c.id)"
            );
            sweep(
                &format!("closure{mode}{part}"),
                &code,
                &["A", "B", "B", "C"],
                !part.is_empty(),
                1500,
                seq_check(&["a", "bs", "c"]),
            );
        }
    }
}

#[test]
fn closure_at_the_end() {
    for mode in [".each()", ".longest()"] {
        let code = format!(
            "stream S = A as a -> all B as b .within(20s) {mode} .emit(a: a.id, bs: collect(b.id))"
        );
        sweep(
            &format!("closure-end{mode}"),
            &code,
            &["A", "B", "B"],
            false,
            1500,
            seq_check(&["a", "bs"]),
        );
    }
}

#[test]
fn absence_in_the_middle() {
    for part in ["", " partition by k"] {
        let code = format!(
            "pattern P = A as a -> NOT X -> B as b within 20s{part}\n\nstream S = P\n    .emit(a: a.id, b: b.id)"
        );
        let keyed = !part.is_empty();
        sweep(
            &format!("absence{part}"),
            &code,
            &["A", "B", "X"],
            keyed,
            3000,
            move |events, out| {
                let seq = check_order(events, out, &["a", "b"])?;
                let (a, b) = (seq[0], seq[1]);
                let key = keyed.then_some(events[a].key);
                check_absent(events, "X", a, b, events[a].ts, events[a].ts + W, key)
            },
        );
    }
}

#[test]
fn absence_after_a_closure() {
    let code = "pattern P = A as a -> all Y as y -> NOT X -> C as c within 20s\n\nstream S = P\n    .longest()\n    .emit(a: a.id, ys: collect(y.id), c: c.id)";
    sweep(
        "closure-absence",
        code,
        &["A", "Y", "Y", "X", "C"],
        false,
        3000,
        |events, out| {
            let seq = check_order(events, out, &["a", "ys", "c"])?;
            let a = seq[0];
            let y1 = seq[1];
            let c = *seq.last().unwrap();
            check_absent(events, "X", y1, c, events[y1].ts, events[a].ts + W, None)
        },
    );
}

#[test]
fn not_clause() {
    for part in ["", ".partition_by(k)"] {
        let code = format!(
            "stream S = A as a -> B as b -> C as c .within(20s) {part} .not(X) .emit(a: a.id, b: b.id, c: c.id)"
        );
        let keyed = !part.is_empty();
        sweep(
            &format!("not{part}"),
            &code,
            &["A", "B", "C", "X"],
            keyed,
            3000,
            move |events, out| {
                let seq = check_order(events, out, &["a", "b", "c"])?;
                let (a, c) = (seq[0], seq[2]);
                // A keyed X cancels the runs of its own partition only.
                let key = keyed.then_some(events[a].key);
                check_absent(events, "X", a, c, events[a].ts, events[a].ts + W, key)
            },
        );
    }
}

#[test]
fn and_after_a_step() {
    let code = "pattern P = A as a -> (B as b and C as c) within 20s\n\nstream S = P\n    .emit(a: a.id, b: b.id, c: c.id)";
    sweep(
        "and-mid",
        code,
        &["A", "B", "C"],
        false,
        3000,
        |events, out| {
            check_order(events, out, &["a", "b"])?;
            check_order(events, out, &["a", "c"])?;
            Ok(())
        },
    );
}

#[test]
fn leading_and_with_not() {
    let code = "pattern P = (A as a and B as b) -> C as c within 20s\n\nstream S = P\n    .not(X)\n    .emit(a: a.id, b: b.id, c: c.id)";
    sweep(
        "and-lead-not",
        code,
        &["A", "B", "C", "X"],
        false,
        3000,
        |events, out| {
            check_order(events, out, &["a", "c"])?;
            check_order(events, out, &["b", "c"])?;
            let (a, b, c) = (ids(out, "a")[0], ids(out, "b")[0], ids(out, "c")[0]);
            let opener = a.min(b);
            let lo = events[a].ts.min(events[b].ts);
            let hi = events[c].ts;
            check_absent(events, "X", opener, c, lo, hi, None)
        },
    );
}

#[test]
fn or_in_the_middle() {
    let code = "pattern P = A as a -> (B as b or C as c) -> D as d within 20s\n\nstream S = P\n    .emit(a: a.id, b: b.id, c: c.id, d: d.id)";
    sweep(
        "or",
        code,
        &["A", "B", "C", "D"],
        false,
        3000,
        |events, out| {
            check_order(events, out, &["a", "b", "d"])?;
            check_order(events, out, &["a", "c", "d"])?;
            Ok(())
        },
    );
}

#[test]
fn not_clause_over_closures() {
    for mode in [".each()", ".longest()", ".subsets()"] {
        let code = format!(
            "stream S = A as a -> all B as b -> C as c .within(20s) {mode} .not(X) .emit(a: a.id, bs: collect(b.id), c: c.id)"
        );
        sweep(
            &format!("not-closure{mode}"),
            &code,
            &["A", "B", "B", "C", "X"],
            false,
            2000,
            move |events, out| {
                let seq = check_order(events, out, &["a", "bs", "c"])?;
                let (a, c) = (seq[0], *seq.last().unwrap());
                check_absent(events, "X", a, c, events[a].ts, events[a].ts + W, None)
            },
        );
    }
}

#[test]
fn and_partitioned() {
    let code = "pattern P = A as a -> (B as b and C as c) within 20s partition by k\n\nstream S = P\n    .emit(a: a.id, b: b.id, c: c.id)";
    sweep(
        "and-mid-part",
        code,
        &["A", "B", "C"],
        true,
        3000,
        |events, out| {
            check_order(events, out, &["a", "b"])?;
            check_order(events, out, &["a", "c"])?;
            let (a, b, c) = (ids(out, "a")[0], ids(out, "b")[0], ids(out, "c")[0]);
            if events[a].key != events[b].key || events[a].key != events[c].key {
                return Err("keys differ".into());
            }
            Ok(())
        },
    );
}

/// Under `.strict()`, which keeps nothing of what it has read, a step takes the
/// first event to come. The other sequences of plain steps read again what came
/// before the step it follows. Each type in its own order, however far behind
/// the others, they give the matches of time order. An event that comes behind
/// others of its type can have a later partner than in time order: each match
/// is right by its times, its window and its key.
#[test]
fn next_match() {
    const KINDS: [&str; 3] = ["A", "B", "C"];
    const STEPS: &[&str] = &["a", "b", "c"];
    for mode in ["", ".stnm()", ".strict()"] {
        for part in ["", ".partition_by(k)"] {
            let code = format!(
                "stream S = A as a -> B as b -> C as c .within(20s) {part} {mode} .emit(a: a.id, b: b.id, c: c.id)"
            );
            let keyed = !part.is_empty();
            let name = format!("next{mode}{part}");
            if mode == ".strict()" {
                sweep(&name, &code, &KINDS, keyed, 2000, move |events, out| {
                    check_next(events, out, STEPS, keyed)
                });
                continue;
            }
            sweep(&name, &code, &KINDS, keyed, 2000, move |events, out| {
                seq_check(STEPS)(events, out)?;
                let key = |field: &&str| events[ids(out, field)[0]].key;
                if keyed && STEPS.iter().any(|step| key(step) != key(&"a")) {
                    return Err("keys differ".into());
                }
                Ok(())
            });
            each_type_in_its_own_order(&name, &code, KINDS, keyed, 2000);
        }
    }
}

/// The outputs of `code` that have an `a`, matches of `a`, `b` and `c`, are those
/// of time order where each of `kinds` comes in its own order, from nothing to
/// three windows late.
fn each_type_in_its_own_order(
    name: &str,
    code: &str,
    kinds: [&'static str; 3],
    keyed: bool,
    iters: usize,
) {
    let mut rng = Rng(0x2545_F491_4F6C_DD1D ^ (name.len() as u64 * 7919));
    let mut total = 0;
    for _ in 0..inputs(iters) {
        let len = 6 + rng.below(20) as usize;
        let mut in_time = gen(&mut rng, &kinds, len, keyed);
        let mut ts = 0;
        for event in &mut in_time {
            // No two at one instant.
            ts += 1 + rng.below(4) as i64;
            event.ts = ts;
        }
        let late = kinds.map(|kind| (kind, rng.below(3 * W as u64) as i64));
        let comes = |event: &In| {
            let (_, late) = late.iter().find(|(kind, _)| *kind == event.kind).unwrap();
            (event.ts + late, event.ts)
        };
        let mut arriving = in_time.clone();
        arriving.sort_by_key(comes);
        let matches = |events: &[In]| {
            let of = |out: &Event| ["a", "b", "c"].map(|step| events[ids(out, step)[0]].ts);
            let mut out = run(code, events);
            out.retain(|out| out.get("a").is_some());
            let mut matches: Vec<_> = out.iter().map(of).collect();
            matches.sort_unstable();
            matches
        };
        let expected = matches(&in_time);
        total += expected.len();
        assert_eq!(
            matches(&arriving),
            expected,
            "{name}, late {late:?}: {}",
            show(&arriving)
        );
    }
    eprintln!("{name}: {total} matches of time order");
    assert!(total > 0, "{name}: nothing matched");
}

/// Under `.strict()`, every event that arrives between the run's first and
/// last steps is a step, or was hidden (stamped before the run's latest
/// step then), or is stamped past the run's window.
#[test]
fn strict_contiguity() {
    let code = "stream S = A as a -> B as b -> C as c .within(20s) .strict() .emit(a: a.id, b: b.id, c: c.id)";
    sweep(
        "strict-contig",
        code,
        &["A", "B", "C"],
        false,
        3000,
        |events, out| {
            let seq = check_order(events, out, &["a", "b", "c"])?;
            let (a, c) = (seq[0], seq[2]);
            for i in a + 1..c {
                if seq.contains(&i) {
                    continue;
                }
                let latest = seq
                    .iter()
                    .filter(|&&s| s < i)
                    .map(|&s| events[s].ts)
                    .max()
                    .unwrap();
                let e = &events[i];
                if e.ts >= latest && e.ts <= events[a].ts + W {
                    return Err(format!(
                        "#{i} {}@{} broke contiguity (latest {latest})",
                        e.kind, e.ts
                    ));
                }
            }
            Ok(())
        },
    );
}

/// `A -> NOT X within 20s`: completed by the deadline; no X arrived while
/// the run was open, stamped inside [a, a + 20s].
#[test]
fn trailing_absence() {
    for part in ["", " partition by k"] {
        let code = format!(
            "pattern P = A as a -> NOT X within 20s{part}\n\nstream S = P\n    .emit(a: a.id)"
        );
        let keyed = !part.is_empty();
        sweep(
            &format!("trailing{part}"),
            &code,
            &["A", "A", "X", "B"],
            keyed,
            3000,
            move |events, out| {
                let a = ids(out, "a")[0];
                let key = keyed.then_some(events[a].key);
                let until = emitted_at(out);
                check_absent(events, "X", a, until, events[a].ts, events[a].ts + W, key)
            },
        );
    }
}

#[test]
fn strict_closures() {
    for mode in [".each()", ".longest()"] {
        let code = format!(
            "stream S = A as a -> all B as b -> C as c .within(20s) .strict() {mode} .emit(a: a.id, bs: collect(b.id), c: c.id)"
        );
        sweep(
            &format!("strict-closure{mode}"),
            &code,
            &["A", "B", "B", "C"],
            false,
            1500,
            seq_check(&["a", "bs", "c"]),
        );
    }
}

/// Steps that name derived streams (filters over the raw types, as a detect
/// unit's `.from()` streams are): the same checks as on the raw types.
#[test]
fn derived_streams_as_steps() {
    let code = "
stream SA = A.where(n >= 0)
stream SB = B.where(n >= 0)
stream SC = C.where(n >= 0)
stream S = SA as a -> SB as b -> SC as c .within(20s) .emit(a: a.id, b: b.id, c: c.id)
";
    sweep(
        "derived",
        code,
        &["A", "B", "C"],
        false,
        2000,
        |events, out| {
            if out.get("a").is_none() {
                return Ok(()); // an output of SA, SB or SC
            }
            seq_check(&["a", "b", "c"])(events, out)
        },
    );
    each_type_in_its_own_order("derived", code, ["A", "B", "C"], false, 2000);
}
