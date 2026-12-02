//! The engine against itself: two runs the documentation says give the same
//! result. No oracle is needed, so these reach what the oracle does not
//! model (sliding windows, count windows at the end of the input).

use std::collections::BTreeMap;
use std::fmt::Write as _;

use crate::differential::{evt_text, reduce, STREAM};
use crate::engine::{self, Feeding, Outcome};
use crate::gen::{self, Case, Knobs};
use crate::model::{canon_bag, canon_trace, Ev, Ex, Prog, Step, Style, Val, Win};
use crate::rng::Rng;

/// What a relation showed on one case.
pub enum Rel {
    Same,
    /// The relation does not apply to this case.
    Skip(&'static str),
    /// The engine refused a program or failed a run: not silent.
    Refused(String),
    /// Different, with a loss counter raised in one of the runs: not silent.
    Counted,
    /// Different, and nothing said so: the two runs, described.
    Differ(String),
}

fn run(vpl: &str, events: &[Ev], feeding: Feeding) -> Result<Outcome, Rel> {
    engine::run(vpl, events, feeding).map_err(Rel::Refused)
}

fn stamps(o: &Outcome, by: i64) -> Vec<Vec<i64>> {
    o.times
        .iter()
        .map(|step| {
            let mut t: Vec<i64> = step.iter().map(|t| t + by).collect();
            t.sort_unstable();
            t
        })
        .collect()
}

/// Compare two runs step by step: what was emitted after each event, and
/// the event time each emit carries (the left one's moved by `shift`).
fn same_steps(what: &str, left: (&str, &Outcome), right: (&str, &Outcome), shift: i64) -> Rel {
    let (a, b) = (canon_trace(&left.1.trace), canon_trace(&right.1.trace));
    let (ta, tb) = (stamps(left.1, shift), stamps(right.1, 0));
    if a == b && ta == tb {
        return Rel::Same;
    }
    if left.1.losses + right.1.losses > 0 {
        return Rel::Counted;
    }
    let mut out = format!("{what}\n");
    for (i, (x, y)) in a.iter().zip(&b).enumerate() {
        if x != y {
            let _ = writeln!(
                out,
                "after feed {}:\n  {}: {x:?}\n  {}: {y:?}",
                i + 1,
                left.0,
                right.0
            );
        }
    }
    if a == b {
        let _ = writeln!(
            out,
            "same emits, different event times:\n  {}: {ta:?}\n  {}: {tb:?}",
            left.0, right.0
        );
    }
    Rel::Differ(out)
}

/// Compare everything two runs emitted, whenever it came.
fn same_bag(what: &str, left: (&str, &Outcome), right: (&str, &Outcome)) -> Rel {
    let (a, b) = (canon_bag(&left.1.trace), canon_bag(&right.1.trace));
    if a == b {
        Rel::Same
    } else if left.1.losses + right.1.losses > 0 {
        Rel::Counted
    } else {
        Rel::Differ(format!(
            "{what}\n  {}: {a:?}\n  {}: {b:?}\n",
            left.0, right.0
        ))
    }
}

macro_rules! attempt {
    ($e:expr) => {
        match $e {
            Ok(v) => v,
            Err(rel) => return rel,
        }
    };
}

/// Fed one by one or in batches, a program emits the same things.
/// windows-aggregations.md: "Windows close after each batch of input ...
/// as an event of their own arriving at that time would close them."
fn batching(prog: &Prog, events: &[Ev], _salt: u64) -> Rel {
    let vpl = prog.vpl(STREAM);
    let single = attempt!(run(&vpl, events, Feeding::OneByOne));
    for size in [2, 3, events.len().max(1)] {
        let batched = attempt!(run(&vpl, events, Feeding::Batches(size)));
        let rel = same_bag(
            &format!("{vpl}\nfed one by one, then in batches of {size}:"),
            ("one by one", &single),
            ("batched", &batched),
        );
        if !matches!(rel, Rel::Same) {
            return rel;
        }
    }
    Rel::Same
}

/// A program restored from its snapshot after every event emits what the
/// uninterrupted one does, at the same events, with the same event times.
/// `Program::snapshot`: "open sequences with their event-time deadlines,
/// windows, ... and the watermark".
fn restore(prog: &Prog, events: &[Ev], _salt: u64) -> Rel {
    let vpl = prog.vpl(STREAM);
    let straight = attempt!(run(&vpl, events, Feeding::OneByOne));
    let restored = attempt!(run(&vpl, events, Feeding::RestoreEachEvent));
    same_steps(
        &format!("{vpl}\nuninterrupted, then restored from a snapshot after every event:"),
        ("uninterrupted", &straight),
        ("restored", &restored),
        0,
    )
}

/// Every timestamp moved by the same amount: the same emits, their times
/// moved by that amount. cli-reference.md: "Time is the events' own"; a
/// tumbling window "opens with its first event". A sliding window's slides
/// may be aligned on the clock, so it is moved by whole days only.
fn shift(prog: &Prog, events: &[Ev], _salt: u64) -> Rel {
    let sliding = matches!(
        prog,
        Prog::Window {
            win: Win::SlidingTime(..),
            ..
        }
    );
    let by: i64 = 3 * 86_400_000 + if sliding { 0 } else { 7_654_321 };
    let moved: Vec<Ev> = events
        .iter()
        .map(|e| Ev {
            ts: e.ts + by,
            ..e.clone()
        })
        .collect();
    let vpl = prog.vpl(STREAM);
    let base = attempt!(run(&vpl, events, Feeding::OneByOne));
    let later = attempt!(run(&vpl, &moved, Feeding::OneByOne));
    same_steps(
        &format!("{vpl}\nas given, then with every timestamp {by} ms later:"),
        ("as given", &base),
        ("moved", &later),
        by,
    )
}

/// Events of a type the program does not name change nothing.
/// windows-aggregations.md: "a quiet type only holds back the windows it
/// feeds"; sase-patterns.md: "A pattern receives only the event types it
/// names".
fn noise(prog: &Prog, events: &[Ev], salt: u64) -> Rel {
    let mut rng = Rng::new(salt);
    let mut with: Vec<Ev> = Vec::new();
    let mut is_noise: Vec<bool> = Vec::new();
    for ev in events {
        if rng.chance(40) {
            let mut extra = ev.clone();
            extra.ty = "Zzz".to_string();
            with.push(extra);
            is_noise.push(true);
        }
        with.push(ev.clone());
        is_noise.push(false);
    }
    let vpl = prog.vpl(STREAM);
    let base = attempt!(run(&vpl, events, Feeding::OneByOne));
    let mut noisy = attempt!(run(&vpl, &with, Feeding::OneByOne));
    // What a foreign event causes is counted with the event after it: none
    // is expected, and folding it forward shows it as a difference.
    let mut trace = Vec::new();
    let mut times = Vec::new();
    let (mut carry, mut carry_t) = (Vec::new(), Vec::new());
    for (i, (step, at)) in noisy.trace.drain(..).zip(noisy.times.drain(..)).enumerate() {
        carry.extend(step);
        carry_t.extend(at);
        if !is_noise.get(i).copied().unwrap_or(false) {
            trace.push(std::mem::take(&mut carry));
            times.push(std::mem::take(&mut carry_t));
        }
    }
    noisy.trace = trace;
    noisy.times = times;
    same_steps(
        &format!(
            "{vpl}\nas given, then with events of a type the program does not name added:\n{}",
            evt_text(&with)
        ),
        ("as given", &base),
        ("with noise", &noisy),
        0,
    )
}

const PLAIN: Style = Style {
    single_quotes: false,
    methods: false,
    commuted: false,
    explicit_modes: false,
    named_pattern: false,
    merged_where: false,
    alias_partition: false,
    renamed: false,
    constants: false,
};

/// The rewritings of [`Style`], one at a time. `known` ones are left to
/// the test that is ignored for them.
fn styles(knobs: &Knobs) -> Vec<(&'static str, Style)> {
    let mut all = vec![
        (
            "strings in single quotes",
            Style {
                single_quotes: true,
                ..PLAIN
            },
        ),
        (
            "built-ins called as methods, aggregates under their other name",
            Style {
                methods: true,
                ..PLAIN
            },
        ),
        (
            "comparisons, `and` and `or` written the other way round",
            Style {
                commuted: true,
                ..PLAIN
            },
        ),
        (
            "`.stam()` and `.each()` written out",
            Style {
                explicit_modes: true,
                ..PLAIN
            },
        ),
        (
            "the sequence as a named pattern",
            Style {
                named_pattern: true,
                ..PLAIN
            },
        ),
        (
            "the `.where()`s joined with `and`",
            Style {
                merged_where: true,
                ..PLAIN
            },
        ),
        (
            "the partition key written with its alias",
            Style {
                alias_partition: true,
                ..PLAIN
            },
        ),
        (
            "every alias renamed",
            Style {
                renamed: true,
                ..PLAIN
            },
        ),
        (
            "every number read from a `const`",
            Style {
                constants: true,
                ..PLAIN
            },
        ),
    ];
    all.retain(|(what, _)| !knobs.skip_styles.contains(what));
    all
}

/// The same program written another way the documentation says is the same
/// (see [`Style`]), and under another stream name.
fn rewriting(prog: &Prog, events: &[Ev], knobs: &Knobs) -> Rel {
    let plain = prog.vpl(STREAM);
    let base = attempt!(run(&plain, events, Feeding::OneByOne));
    for (what, style) in styles(knobs) {
        let other = prog.text(STREAM, &style);
        if other == plain {
            continue;
        }
        let rewritten = match engine::run(&other, events, Feeding::OneByOne) {
            Ok(o) => o,
            Err(e) => return Rel::Refused(format!("with {what}: {e}\n{other}")),
        };
        let rel = same_steps(
            &format!("{plain}\nthen with {what}:\n{other}"),
            ("as given", &base),
            ("rewritten", &rewritten),
            0,
        );
        if !matches!(rel, Rel::Same) {
            return rel;
        }
    }
    let other = prog.vpl("Renamed_stream_7");
    let mut renamed = attempt!(run(&other, events, Feeding::OneByOne));
    for rec in renamed.trace.iter_mut().flatten() {
        rec.stream = STREAM.to_string();
    }
    same_steps(
        &format!("{plain}\nthen with its stream renamed:\n{other}"),
        ("as given", &base),
        ("renamed", &renamed),
        0,
    )
}

/// With one key in the whole input, partitioning changes nothing.
/// ADR-004: "Patterns are tracked independently per key value";
/// windows-aggregations.md: "independent windows per unique partition key".
fn single_key(prog: &Prog, events: &[Ev], _salt: u64) -> Rel {
    let mut with = prog.clone();
    let mut without = prog.clone();
    match (&mut with, &mut without) {
        (Prog::Seq { partition: a, .. }, Prog::Seq { partition: b, .. })
        | (Prog::Kleene { partition: a, .. }, Prog::Kleene { partition: b, .. })
        | (Prog::Window { partition: a, .. }, Prog::Window { partition: b, .. })
        | (Prog::Absence { partition: a, .. }, Prog::Absence { partition: b, .. }) => {
            *a = Some("k".to_string());
            *b = None;
        }
        _ => return Rel::Skip("no partition to add"),
    }
    let one_key: Vec<Ev> = events
        .iter()
        .map(|e| {
            let mut e = e.clone();
            e.fields.insert("k".to_string(), Val::Str("u".to_string()));
            e
        })
        .collect();
    let (pv, uv) = (with.vpl(STREAM), without.vpl(STREAM));
    let partitioned = attempt!(run(&pv, &one_key, Feeding::OneByOne));
    let whole = attempt!(run(&uv, &one_key, Feeding::OneByOne));
    same_steps(
        &format!("every event has k = \"u\"\n{uv}\nthen partitioned by k:\n{pv}"),
        ("unpartitioned", &whole),
        ("partitioned", &partitioned),
        0,
    )
}

fn own_event_only(ex: &Ex) -> bool {
    match ex {
        Ex::Alias(..) => false,
        Ex::Field(_) | Ex::Lit(_) => true,
        Ex::Cmp(_, l, r) | Ex::Arith(_, l, r) | Ex::And(l, r) | Ex::Or(l, r) => {
            own_event_only(l) && own_event_only(r)
        }
        Ex::Not(e) | Ex::In(e, ..) => own_event_only(e),
        Ex::Call(_, args) => args.iter().all(own_event_only),
    }
}

/// `stream F = T.where(p)` read by a step, a window or a filter, against
/// `p` written where it is read. CHANGELOG: "Only a stream that does
/// nothing but filter, once, is still read at its source"; "A first step's
/// own filter ... now applies on top of the stream's filter".
fn through_a_filter_stream(prog: &Prog, events: &[Ev], _salt: u64) -> Rel {
    let mut decls = String::new();
    let mut lift = |step: &mut Step, n: usize| {
        if step.pred.as_ref().is_some_and(own_event_only) {
            if let Some(p) = step.pred.take() {
                let _ = writeln!(
                    decls,
                    "stream F{n} = {}\n    .where({})\n",
                    step.ty,
                    p.vpl()
                );
                step.ty = format!("F{n}");
            }
        }
    };
    let mut other = prog.clone();
    match &mut other {
        Prog::Seq { steps, .. } => {
            for (n, step) in steps.iter_mut().enumerate() {
                lift(step, n);
            }
        }
        Prog::Kleene {
            first, all, last, ..
        } => {
            lift(first, 0);
            lift(all, 1);
            if let Some(l) = last {
                lift(l, 2);
            }
        }
        Prog::Window { src, pred, .. } => {
            if let Some(p) = pred.take() {
                let _ = writeln!(decls, "stream F0 = {src}\n    .where({})\n", p.vpl());
                *src = "F0".to_string();
            }
        }
        Prog::Filter { src, preds, .. } => {
            if preds.len() > 1 {
                let p = preds.remove(0);
                let _ = writeln!(decls, "stream F0 = {src}\n    .where({})\n", p.vpl());
                *src = "F0".to_string();
            }
        }
        Prog::Absence { .. } | Prog::Either { .. } => return Rel::Skip("not rewritten"),
    }
    if decls.is_empty() {
        return Rel::Skip("no filter to lift");
    }
    let plain = prog.vpl(STREAM);
    let lifted = format!("{decls}{}", other.vpl(STREAM));
    let base = attempt!(run(&plain, events, Feeding::OneByOne));
    let through = attempt!(run(&lifted, events, Feeding::OneByOne));
    same_steps(
        &format!("{plain}\nthen with each filter in a stream of its own:\n{lifted}"),
        ("as given", &base),
        ("through streams", &through),
        0,
    )
}

/// A second, unrelated program in the same file, before or after, changes
/// nothing to what the first emits; nor do a constant and a function
/// nothing reads.
fn company(prog: &Prog, events: &[Ev], salt: u64) -> Rel {
    let mut rng = Rng::new(salt ^ 0x00C0_FFEE);
    let (other, other_events) = any_case(&mut rng, &Knobs::default());
    let mut all: Vec<Ev> = events.iter().chain(&other_events).cloned().collect();
    all.sort_by_key(|e| e.ts);
    let (mine, theirs) = (prog.vpl(STREAM), other.vpl("Other"));
    let extras =
        "const UNUSED_LIMIT = 42\n\nfn unused_double(v: int) -> int:\n    return v * 2\n\n";
    let alone = attempt!(run(&mine, &all, Feeding::OneByOne));
    for (what, text) in [
        ("after it", format!("{mine}\n{theirs}")),
        ("before it", format!("{theirs}\n{mine}")),
        (
            "and declarations nothing reads",
            format!("{extras}{mine}\n{theirs}"),
        ),
    ] {
        let mut together = attempt!(run(&text, &all, Feeding::OneByOne));
        for (step, at) in together.trace.iter_mut().zip(together.times.iter_mut()) {
            let keep: Vec<bool> = step.iter().map(|r| r.stream == STREAM).collect();
            let mut k = keep.iter();
            step.retain(|_| *k.next().unwrap_or(&false));
            let mut k = keep.iter();
            at.retain(|_| *k.next().unwrap_or(&false));
        }
        let rel = same_steps(
            &format!(
                "{}\n{mine}\nalone, then with another program {what}:\n{text}",
                evt_text(&all)
            ),
            ("alone", &alone),
            ("in company", &together),
            0,
        );
        if !matches!(rel, Rel::Same) {
            return rel;
        }
    }
    Rel::Same
}

/// A case of any area, the ones the oracle does not model included.
pub fn any_case(rng: &mut Rng, knobs: &Knobs) -> Case {
    match rng.below(8) {
        0 => gen::filter_case(rng, knobs),
        1 | 2 => gen::seq_case(rng, knobs),
        3 => gen::kleene_case(rng, knobs),
        4 => gen::window_case(rng, knobs),
        5 if knobs.sliding => gen::sliding_case(rng, knobs),
        5 => gen::window_case(rng, knobs),
        6 => gen::absence_case(rng, knobs),
        _ => gen::either_case(rng, knobs),
    }
}

/// Run `cases()` cases through `relation` and fail on a silent difference.
pub fn check_with(test: u64, knobs: &Knobs, relation: impl Fn(&Prog, &[Ev], u64) -> Rel) {
    check_cases(test, knobs, any_case, relation);
}

fn check_cases(
    test: u64,
    knobs: &Knobs,
    make: fn(&mut Rng, &Knobs) -> Case,
    relation: impl Fn(&Prog, &[Ev], u64) -> Rel,
) {
    let first = crate::first_seed(test);
    let total = crate::cases();
    let (mut same, mut counted, mut differ_count) = (0u64, 0u64, 0u64);
    let mut skipped: BTreeMap<&'static str, u64> = BTreeMap::new();
    let mut refused: BTreeMap<String, (u64, String)> = BTreeMap::new();
    let mut differ: Vec<String> = Vec::new();
    for seed in first..first + total {
        let mut rng = Rng::new(seed);
        let (prog, events) = make(&mut rng, knobs);
        match relation(&prog, &events, seed) {
            Rel::Same => same += 1,
            Rel::Skip(why) => *skipped.entry(why).or_default() += 1,
            Rel::Refused(e) => {
                let key: String = e.chars().take(48).collect();
                refused
                    .entry(key)
                    .or_insert_with(|| (0, format!("{e}\n{}", prog.vpl(STREAM))))
                    .0 += 1;
            }
            Rel::Counted => counted += 1,
            Rel::Differ(_) => {
                differ_count += 1;
                if differ.len() < 5 {
                    let small = reduce(&events, |evs| {
                        matches!(relation(&prog, evs, seed), Rel::Differ(_))
                    });
                    if let Rel::Differ(text) = relation(&prog, &small, seed) {
                        differ.push(format!("--- seed {seed} ---\n{}{text}", evt_text(&small)));
                    }
                }
            }
        }
    }
    let skips: u64 = skipped.values().sum();
    let refusals: u64 = refused.values().map(|(n, _)| n).sum();
    println!(
        "{total} cases from seed {first}: {same} agree, {skips} not applicable, \
         {refusals} refused at load, {counted} differ with a loss counted, {differ_count} differ in silence"
    );
    for (why, n) in &skipped {
        println!("  not applicable: {n} x {why}");
    }
    for (n, sample) in refused.values() {
        println!("  refused: {n} x {sample}");
    }
    assert!(
        (same + skips) * 2 >= total && same > 0,
        "only {same} of {total} cases were compared: the generator has drifted"
    );
    assert!(
        differ.is_empty(),
        "{differ_count} of {total} cases give two different results where the documentation says one:\n{}",
        differ.join("\n")
    );
}

/// Sliding windows are left to the two ignored tests below.
fn without_sliding() -> Knobs {
    Knobs {
        sliding: false,
        ..Knobs::default()
    }
}

#[test]
fn batches_emit_what_single_events_emit() {
    check_with(11, &without_sliding(), batching);
}

#[test]
#[ignore = "a sliding time window emits other slides, with other contents, when its events arrive in one batch"]
fn sliding_windows_emit_in_batches_what_they_emit_event_by_event() {
    check_cases(11, &Knobs::default(), gen::sliding_case, batching);
}

#[test]
fn a_restored_program_emits_what_an_uninterrupted_one_emits() {
    check_with(12, &without_sliding(), restore);
}

#[test]
#[ignore = "a snapshot does not keep a sliding window: restored, a sliding count window never emits again and a partitioned sliding time window loses what it held"]
fn a_restored_sliding_window_emits_what_an_uninterrupted_one_emits() {
    check_cases(12, &Knobs::default(), gen::sliding_case, restore);
}

#[test]
#[ignore = "with varpulis-runtime's `arrow` feature (any build of the whole workspace) a snapshot does not keep a tumbling time window, and moving every timestamp changes its results; passes in a build of varpulis-engine alone"]
fn tumbling_time_windows_restore_and_move_in_every_build() {
    let knobs = Knobs {
        tumbling_time_windows: true,
        sliding: false,
        ..Knobs::default()
    };
    check_cases(12, &knobs, gen::window_case, restore);
    check_cases(13, &knobs, gen::window_case, shift);
}

#[test]
fn moving_every_timestamp_moves_only_the_times() {
    check_with(13, &Knobs::default(), shift);
}

#[test]
fn events_of_an_unnamed_type_change_nothing() {
    check_with(14, &Knobs::default(), noise);
}

#[test]
fn the_same_program_written_another_way_emits_the_same() {
    let knobs = Knobs::default();
    check_with(15, &knobs, |prog, events, _| {
        rewriting(prog, events, &knobs)
    });
}

#[test]
fn one_key_partitioned_is_unpartitioned() {
    check_with(16, &Knobs::default(), single_key);
}

#[test]
fn a_filter_in_a_stream_of_its_own_filters_the_same() {
    check_with(17, &Knobs::default(), through_a_filter_stream);
}

#[test]
fn another_program_in_the_file_changes_nothing() {
    check_with(18, &Knobs::default(), company);
}
