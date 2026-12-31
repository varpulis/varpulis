//! One rule, every way to write its filters.
//!
//! sase-patterns.md, "Steps That Name Streams": a step takes the events of
//! the source of a stream that only filters, "as if they were written in the
//! step", for each step, "inline, in a named pattern or in a `sequence()`,
//! for a `NOT` and for a `.not()`, and whether the stream is declared above or
//! below". So each rule here is written with its conditions in its steps, the
//! reference, then with each condition in a stream, and every writing gives
//! what the reference gives: the same alerts, at the same calls, with the
//! same events and the same types, under each strategy.
//!
//! And a stream that only filters answers for an event as it comes, as it
//! answers for itself: by the names it gives the event, its lateness and its
//! conditions. So a step takes what a plain stream that reads it gets.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use serde_json::{json, Value};
use varpulis_engine::{Emit, LossCounters, Program, TraceEntry};

use crate::engine::{self, Feeding};
use crate::model::{Ev, Trace, Val, T0};
use crate::rng::Rng;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    One,
    All,
    /// A trend: `all A.increasing(v)`.
    Rising,
    Absent,
}

/// A step, or a `.not()`: its type, the condition on its event alone that a
/// stream can hold, the one that stays in the step, and its alias.
#[derive(Clone, Copy)]
struct Step(Kind, &'static str, &'static str, &'static str, &'static str);

struct Rule {
    steps: &'static [Step],
    /// How a named pattern combines them, `{0}` the first; empty where each
    /// follows the one before it, which every form of a pattern can write.
    combined: &'static str,
    not: Option<Step>,
    /// The emission mode, and what partitions the pattern.
    mode: &'static str,
    by_key: bool,
}

const fn rule(steps: &'static [Step]) -> Rule {
    Rule {
        steps,
        combined: "",
        not: None,
        mode: "",
        by_key: false,
    }
}

use Kind::{Absent, All, One, Rising};

const A: Step = Step(One, "A", "", "", "a");
const B: Step = Step(One, "B", "", "", "b");
const C: Step = Step(One, "C", "", "", "c");

/// The rules whose steps, and absences, read one type more than once are
/// those where one event could take two places.
const RULES: &[Rule] = &[
    rule(&[Step(One, "A", "v > 4", "", "a"), B]),
    rule(&[A, Step(One, "B", "v > 4", "", "b")]),
    rule(&[
        Step(One, "A", "v > 4", "", "a"),
        Step(One, "A", "", "", "b"),
    ]),
    rule(&[A, Step(One, "A", "v > 4", "", "b")]),
    rule(&[
        Step(One, "A", "v > 2", "", "a"),
        Step(One, "A", "v > 5", "k == a.k", "b"),
    ]),
    Rule {
        by_key: true,
        ..rule(&[
            Step(One, "A", "v > 3", "", "a"),
            Step(One, "B", "v > 3", "", "b"),
        ])
    },
    Rule {
        not: Some(Step(Absent, "B", "v > 6", "", "")),
        ..rule(&[A, B])
    },
    Rule {
        not: Some(Step(Absent, "A", "v > 5", "k == a.k", "")),
        ..rule(&[Step(One, "A", "v > 2", "", "a"), B])
    },
    Rule {
        mode: "\n    .longest()",
        ..rule(&[A, Step(All, "A", "v > 3", "", "b"), C])
    },
    rule(&[A, Step(All, "B", "v > 3", "v > b.v", "b")]),
    rule(&[
        Step(One, "A", "v > 3", "", "a"),
        Step(Absent, "A", "v > 6", "k == a.k", ""),
    ]),
    rule(&[A, Step(Absent, "A", "v > 5", "", ""), B]),
    rule(&[A, Step(Rising, "A", "v > 2", "", "b")]),
    rule(&[A, Step(Rising, "B", "v > 3", "k == a.k", "b"), C]),
    // The second operand reads the first: it waits for it.
    Rule {
        combined: "({0} and {1}) -> {2}",
        ..rule(&[A, Step(One, "B", "v > 4", "k == a.k", "b"), C])
    },
    Rule {
        combined: "{0} -> ({1} and {2})",
        ..rule(&[
            C,
            Step(One, "A", "v > 2", "", "a"),
            Step(One, "A", "v > 5", "v > a.v", "b"),
        ])
    },
    Rule {
        combined: "({0} and ({1} or {2})) -> {3}",
        ..rule(&[
            Step(One, "A", "v < 5", "", "a"),
            Step(One, "A", "v > 7", "k == a.k", "b"),
            Step(One, "B", "v > 5", "", "b"),
            C,
        ])
    },
    Rule {
        combined: "({0} or {1}) -> {2}",
        ..rule(&[
            Step(One, "A", "v > 6", "", "a"),
            Step(One, "B", "v > 6", "", "a"),
            Step(One, "A", "v > 3", "", "b"),
        ])
    },
];

/// The form of the pattern.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Form {
    Inline,
    Named,
    Sequence,
}

/// Where the streams that filter are declared.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Place {
    Above,
    /// Below the pattern and above the stream that reads it.
    Between,
    Below,
}

const FORMS: [Form; 3] = [Form::Inline, Form::Named, Form::Sequence];
const PLACES: [Place; 3] = [Place::Above, Place::Between, Place::Below];

/// The streams that give the events of `{type}` that `{cond}` lets through,
/// the last one named `{name}`.
const FILTERS: &[&str] = &[
    "stream {name} = {type}\n    .where({cond})\n",
    "stream {name} = {type} where {cond}\n",
    "stream {name} = {type} as one\n    .where(one.{cond})\n",
    "stream {name} = {type}\n    .where(v > 0)\n    .where({cond})\n",
    "stream {name}0 = {type}\n    .where(v > 0)\nstream {name} = {name}0\n    .where({cond})\n",
    "stream {name} = {name}0\n    .where({cond})\nstream {name}0 = {type}\n",
    "stream {name} = {type}\n    .where({cond})\n    .log(level: \"debug\", message: \"hot\")\n",
    "stream {name} = {type}\n    .log(level: \"debug\")\n    .where({cond})\n    .alert(message: \"hot\")\n",
    "stream {name} = {type}\n    .where({cond})\n    .to(Bus)\n",
    "stream {name} = {type} as one\n    .where(over(one.v) and {cond})\n",
    "stream {name} = {type} as one\n    .where({cond} and positive())\n",
    "stream {name}0 = {type}\nstream {name} = {name}0\n    .where({cond} and event_type == \"{name}0\")\n",
    // The one nearest the source refuses, and those after it nothing.
    "stream {name}0 = {type}\n    .where({cond})\nstream {name}1 = {name}0\nstream {name} = {name}1\n    .where(v > 0)\n",
    // Each reads its event by the name of the stream above it.
    "stream {name}0 = {type}\nstream {name}1 = {name}0\n    .where({name}0.{cond})\nstream {name} = {name}1\n    .where(over({name}1.v))\n",
];

const DECLARED: &str = "connector Bus = nats(url: \"nats://127.0.0.1:1\", topic: \"hot\")\n\
    fn over(v: int) -> bool:\n    return v > 0\n\
    fn positive() -> bool:\n    return one.v > 0\n";

/// A rule, with its conditions in its steps when `filter` is `None`.
/// `None` for a form it cannot take.
fn program(
    rule: &Rule,
    strategy: &str,
    form: Form,
    filter: Option<(&str, Place)>,
) -> Option<String> {
    // The streams that filter: each condition of a type once, and its name.
    let mut streams: Vec<((&str, &str), String)> = Vec::new();
    let mut named = |step: &Step| -> (String, String) {
        let Step(_, ty, own, cross, _) = *step;
        if filter.is_none() || own.is_empty() {
            let filtered = match (own, cross) {
                ("", "") => String::new(),
                (one, "") | ("", one) => format!(" where {one}"),
                (own, cross) => format!(" where {own} and {cross}"),
            };
            return (ty.to_string(), filtered);
        }
        let known = streams.iter().position(|(of, _)| *of == (ty, own));
        let at = known.unwrap_or_else(|| {
            streams.push(((ty, own), format!("F{}{ty}", streams.len())));
            streams.len() - 1
        });
        let filtered = match cross {
            "" => String::new(),
            cross => format!(" where {cross}"),
        };
        (streams[at].1.clone(), filtered)
    };
    let mut steps = Vec::new();
    for step in rule.steps {
        let (name, filtered) = named(step);
        let Step(kind, .., alias) = *step;
        steps.push(match (form, kind) {
            (Form::Sequence, One) => format!("{alias}: {name}{filtered}"),
            (Form::Sequence, _) | (Form::Inline, Absent) => return None,
            (_, One) => format!("{name}{filtered} as {alias}"),
            (_, All) => format!("all {name}{filtered} as {alias}"),
            (_, Rising) => format!("all {name}.increasing(v){filtered} as {alias}"),
            (Form::Named, Absent) => format!("NOT {name}{filtered}"),
        });
    }
    if !rule.combined.is_empty() {
        if form != Form::Named {
            return None;
        }
        let place =
            |text: String, (i, step): (usize, &String)| text.replace(&format!("{{{i}}}"), step);
        let combined = steps
            .iter()
            .enumerate()
            .fold(rule.combined.to_string(), place);
        steps = vec![combined];
    }
    let not = rule.not.as_ref().map_or_else(String::new, |not| {
        let (name, filtered) = named(not);
        format!("\n    .not({name}{filtered})")
    });
    let mut fields: Vec<String> = rule
        .steps
        .iter()
        .filter(|step| step.0 != Absent)
        .map(|Step(kind, .., x)| match kind {
            All | Rising => format!("{x}: {x}.i, {x}_n: count({x})"),
            _ => format!("{x}: {x}.i, {x}_type: {x}.event_type"),
        })
        .collect();
    // The alternatives of an `or` may share an alias.
    fields.dedup();
    let rest = format!(
        "{not}{strategy}{}\n    .emit({})\n",
        rule.mode,
        fields.join(", ")
    );
    let (key, by) = if rule.by_key {
        ("\n    .partition_by(k)", " partition by k")
    } else {
        ("", "")
    };
    let (pattern, reader) = match form {
        Form::Inline => (
            String::new(),
            format!(
                "stream S = {}\n    .within(10s){key}{rest}",
                steps.join("\n    -> ")
            ),
        ),
        Form::Sequence => (
            String::new(),
            format!(
                "stream S = sequence({})\n    .within(10s){key}{rest}",
                steps.join(", ")
            ),
        ),
        Form::Named => (
            format!(
                "pattern P = {}\n    within 10s{by}\n",
                steps.join("\n    -> ")
            ),
            format!("stream S = P{rest}"),
        ),
    };
    let filters: String = streams
        .iter()
        .filter_map(|((ty, own), name)| {
            let text = filter?.0.replace("{name}", name).replace("{type}", ty);
            Some(text.replace("{cond}", own))
        })
        .collect();
    Some(match filter.map(|(_, place)| place) {
        Some(Place::Between) if form != Form::Named => return None,
        None | Some(Place::Above) => format!("{DECLARED}{filters}{pattern}{reader}"),
        Some(Place::Between) => format!("{DECLARED}{pattern}{filters}{reader}"),
        Some(Place::Below) => format!("{DECLARED}{pattern}{reader}{filters}"),
    })
}

/// `n` events, a few seconds apart, and now and then further than a run
/// lasts.
fn events(rng: &mut Rng, n: i64) -> Vec<Ev> {
    let mut at = T0;
    (1..=n)
        .map(|i| {
            at += 1000 * if rng.chance(10) { 15 } else { rng.range(0, 3) };
            let field = |name: &str, value: i64| (name.to_string(), Val::Int(value));
            Ev {
                ty: (*rng.pick(&["A", "A", "A", "B", "B", "C"])).to_string(),
                ts: at,
                fields: [
                    field("i", i),
                    field("v", rng.range(1, 9)),
                    field("k", rng.range(0, 1)),
                ]
                .into_iter()
                .collect(),
            }
        })
        .collect()
}

/// What the rule gives, call by call: the streams that filter give the host
/// nothing but by their `.to()`, which is left out.
fn gives(vpl: &str, events: &[Ev], feeding: Feeding) -> Trace {
    let outcome = engine::run(vpl, events, feeding).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
    assert_eq!(outcome.losses, 0, "{vpl}");
    let mut trace = outcome.trace;
    for call in &mut trace {
        call.retain(|emit| emit.stream == "S");
    }
    trace
}

fn shown(events: &[Ev]) -> String {
    events.iter().fold(String::new(), |mut out, ev| {
        let _ = writeln!(out, "{}", ev.json());
        out
    })
}

/// Each rule under `strategy`, with its conditions in its steps, then in each
/// kind of stream, in each form of the pattern, and at one place or another.
fn same_wherever_the_filters_are(strategy: &str) {
    let count = crate::cases().div_ceil(5) as i64;
    let mut rng = Rng::new(crate::first_seed(41));
    let (mut written, mut matches) = (0, 0);
    for (at, rule) in RULES.iter().enumerate() {
        let events = events(&mut rng, count);
        let of = |form, filter| program(rule, strategy, form, filter);
        // An absence, an `and` and an `or` have no inline form.
        let reference = of(Form::Inline, None).or_else(|| of(Form::Named, None));
        let reference = reference.expect("each rule has a named pattern");
        let expected = gives(&reference, &events, Feeding::OneByOne);
        matches += expected.iter().map(Vec::len).sum::<usize>();
        let places = PLACES.iter().cycle().skip(at);
        let filters = FILTERS.iter().zip(places);
        let filters = filters.map(|(filter, place)| (*filter, *place));
        for filter in std::iter::once(None).chain(filters.map(Some)) {
            for vpl in FORMS.into_iter().filter_map(|form| of(form, filter)) {
                written += 1;
                assert_eq!(
                    gives(&vpl, &events, Feeding::OneByOne),
                    expected,
                    "\n{vpl}\ndoes not give what this gives:\n{reference}\non\n{}",
                    shown(&events)
                );
            }
        }
    }
    assert!(
        written > 400 && matches > 20,
        "{written} writings, {matches} matches"
    );
}

#[test]
fn a_rule_gives_the_same_wherever_its_filters_are_written() {
    same_wherever_the_filters_are("");
}

#[test]
fn a_rule_gives_the_same_wherever_its_filters_are_written_under_stam() {
    same_wherever_the_filters_are("\n    .stam()");
}

#[test]
fn a_rule_gives_the_same_wherever_its_filters_are_written_under_stnm() {
    same_wherever_the_filters_are("\n    .stnm()");
}

#[test]
fn a_rule_gives_the_same_wherever_its_filters_are_written_under_strict() {
    same_wherever_the_filters_are("\n    .strict()");
}

/// Seconds after the start, of a type, with its `v`: the events of the tests
/// below, each with its rank for `i`.
type Fed<'a> = &'a [(i64, &'a str, i64)];

/// What the streams of `vpl` give at each event, then at the end of the
/// input, and what the program counts.
fn calls(vpl: &str, fed: Fed<'_>) -> (Vec<Vec<Emit>>, LossCounters) {
    let mut program = Program::compile(vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
    let mut given: Vec<Vec<Emit>> = Vec::new();
    for (i, (at, ty, v)) in fed.iter().enumerate() {
        let event = json!({"ts": T0 + 1000 * at, "i": i + 1, "v": v}).to_string();
        given.push(program.feed_json(ty, event.as_bytes()).unwrap());
    }
    given.push(program.end_of_input().unwrap());
    (given, program.losses())
}

/// The `field` of what `S` gives, call by call.
fn of_s(given: &[Vec<Emit>], field: &str) -> Vec<Vec<Value>> {
    let of_a_call = |call: &Vec<Emit>| {
        let emits = call.iter().filter(|emit| emit.stream == "S");
        emits.map(|emit| emit.to_json()[field].clone()).collect()
    };
    given.iter().map(of_a_call).collect()
}

/// The stream `Hot`, the `A`s whose `v` is above 4, by one of [`FILTERS`], with
/// `more` after its last operator.
fn hot(filter: &str, more: &str) -> String {
    let text = filter
        .replace("{name}", "Hot")
        .replace("{type}", "A")
        .replace("{cond}", "v > 4");
    // It is the last stream the filter declares, or the one before `Hot0`.
    let end = text.find("\nstream Hot0").unwrap_or(text.len() - 1);
    format!("{}{more}{}", &text[..end], &text[end..])
}

/// The writings of a rule that takes a `B`, then a hot `A`: `{settings}`
/// stands where the operators of `S` do.
const THEN_HOT: [&str; 3] = [
    "stream S = B as b\n    -> {hot} as h\n    .within(10s){settings}\n    .emit(h: h.i)\n",
    "pattern P = B as b -> {hot} as h within 10s\nstream S = P{settings}\n    .emit(h: h.i)\n",
    "stream S = sequence(b: B, h: {hot})\n    .within(10s){settings}\n    .emit(h: h.i)\n",
];

/// syntax.md, When windows close: `.allowed_lateness()` "drops a late event
/// of it, and so does that of the stream it names, for the steps that name
/// it".
#[test]
fn an_event_too_late_is_not_the_steps_wherever_the_lateness_is() {
    const LATENESS: &str = "\n    .allowed_lateness(1s)";
    // The `A` of 2 is hot, and six seconds behind the one of 8.
    let fed: Fed = &[
        (0, "B", 0),
        (8, "A", 1),
        (8, "B", 0),
        (2, "A", 9),
        (9, "A", 9),
    ];
    // Read, it is the step of the `B` of 0. The `A` of 9 is that of a `B`
    // left without one.
    let took = |at_2: &[i64], at_9: &[i64]| -> Vec<Vec<Value>> {
        let calls: [&[i64]; 6] = [&[], &[], &[], at_2, at_9, &[]];
        let values = |call: &[i64]| call.iter().map(|&i| json!(i)).collect();
        calls.into_iter().map(values).collect()
    };
    let (in_time, too_late) = (took(&[4], &[5]), took(&[], &[5, 5]));
    for rule in THEN_HOT {
        let of = |hot: &str, on_s: &str| rule.replace("{hot}", hot).replace("{settings}", on_s);
        let mut programs = vec![
            (of("A where v > 4", ""), &in_time, 0),
            (of("A where v > 4", LATENESS), &too_late, 1),
        ];
        for filter in FILTERS {
            let mut both = |filters: String, rule: String, wanted, late| {
                programs.push((format!("{filters}{rule}"), wanted, late));
                programs.push((format!("{rule}{filters}"), wanted, late));
            };
            both(hot(filter, ""), of("Hot", ""), &in_time, 0);
            both(hot(filter, ""), of("Hot", LATENESS), &too_late, 1);
            // It drops input events, and is refused on a stream that reads the
            // results of another (E024).
            if !filter.contains("= {name}") {
                both(hot(filter, LATENESS), of("Hot", ""), &too_late, 1);
            }
        }
        for (vpl, wanted, late) in programs {
            let vpl = format!("{DECLARED}{vpl}");
            let (given, losses) = calls(&vpl, fed);
            assert_eq!(&of_s(&given, "h"), wanted, "{vpl}");
            assert_eq!(losses.late_events, late, "{vpl}");
        }
    }
}

/// One step reads the type through a stream that drops its late events, the
/// next the type itself: a late event is the next's alone.
#[test]
fn a_lateness_is_that_of_the_steps_that_name_its_stream() {
    let hot = [
        "stream Hot = A\n    .where(v > 4)\n    .allowed_lateness(1s)\n",
        "stream Hot0 = A\n    .allowed_lateness(1s)\nstream Hot = Hot0\n    .where(v > 4)\n",
    ];
    let rules = [
        "stream S = B as b\n    -> Hot as h\n    -> A where v != 1 as a\n    .within(20s)\n",
        "pattern P = B as b -> Hot as h -> A where v != 1 as a within 20s\nstream S = P\n",
        "stream S = sequence(b: B, h: Hot, a: A where v != 1)\n    .within(20s)\n",
    ];
    // The `A` of 8 makes those of 2 and 3 too late for `Hot`. In the first,
    // they come before the hot one of 9; in the second, the one of 2 comes
    // after the hot one of 1, and is the next step's.
    let cases: [(Fed, usize, i64, u64); 2] = [
        (
            &[
                (0, "B", 0),
                (8, "A", 1),
                (2, "A", 9),
                (3, "A", 9),
                (9, "A", 9),
                (10, "A", 0),
            ],
            5,
            5,
            2,
        ),
        (
            &[(0, "B", 0), (1, "A", 9), (8, "A", 1), (2, "A", 9)],
            3,
            2,
            1,
        ),
    ];
    for (hot, rule) in hot.iter().flat_map(|hot| rules.map(|rule| (hot, rule))) {
        for (fed, call, h, late) in cases {
            let vpl = format!("{hot}{rule}    .emit(h: h.i)\n");
            let (given, losses) = calls(&vpl, fed);
            let mut wanted = vec![vec![]; fed.len() + 1];
            wanted[call].push(json!(h));
            assert_eq!(of_s(&given, "h"), wanted, "{vpl}");
            assert_eq!(losses.late_events, late, "{vpl}");
        }
    }
}

/// syntax.md: "The `.watermark()` of such a stream holds that type back in
/// the clock of the stream that has the step, the deadlines of its pattern
/// included. Those of a filter and of the filter it reads add up".
#[test]
fn the_watermarks_of_a_chain_hold_the_deadline_of_an_absence() {
    let chain = "stream Slow = Ack\n    .watermark(out_of_order: 3s)\n\
        stream Good = Slow\n    .where(v > 4)\n    .watermark(out_of_order: 5s)\n";
    // Nothing before 8 s behind `Ack`: the absence ends past 18, and the `Ack`
    // of 9 that comes at 16 is in time for it.
    let refused: Fed = &[(0, "A", 0), (14, "Ack", 0), (16, "Ack", 0), (19, "Ack", 0)];
    let cancelled: Fed = &[(0, "A", 0), (16, "Ack", 0), (9, "Ack", 5), (19, "Ack", 0)];
    for rule in [
        "pattern P = A as a -> NOT Good within 10s\nstream S = P\n    .emit(a: a.i)\n",
        "pattern P = A as a -> NOT Good where v > 2 within 10s\nstream S = P\n    .emit(a: a.i)\n",
    ] {
        for vpl in [format!("{chain}{rule}"), format!("{rule}{chain}")] {
            let (given, losses) = calls(&vpl, refused);
            let wanted = [vec![vec![]; 3], vec![vec![json!(1)], vec![]]].concat();
            assert_eq!(of_s(&given, "a"), wanted, "{vpl}");
            assert_eq!(losses.late_events, 0, "{vpl}");
            let (given, _) = calls(&vpl, cancelled);
            assert_eq!(of_s(&given, "a"), vec![Vec::<Value>::new(); 5], "{vpl}");
        }
    }
}

/// An event is offered to the pattern once, so one without the key of its
/// `.partition_by()` counts once, whether its filter is in the step or not.
#[test]
fn an_event_without_the_key_counts_once() {
    let fed: Fed = &[(0, "A", 9), (1, "B", 0)];
    for rule in [
        "stream S = {hot} as h\n    -> B as b\n",
        "stream S = sequence(h: {hot}, b: B)\n",
    ] {
        let of = |hot: &str| {
            rule.replace("{hot}", hot)
                + "    .within(10s)\n    .partition_by(k)\n    .emit(h: h.i)\n"
        };
        let mut programs = vec![of("A")];
        for filter in FILTERS {
            programs.push(hot(filter, "") + &of("Hot"));
            programs.push(of("Hot") + &hot(filter, ""));
        }
        for vpl in programs {
            let vpl = format!("{DECLARED}{vpl}");
            let (_, losses) = calls(&vpl, fed);
            assert_eq!(losses.filters_without_value, 2, "{vpl}");
        }
    }
}

/// "`.print()`, `.log()`, `.alert()` and `.to()`, which do their work once for
/// each event": the stream reads each event once, whatever the steps that name
/// it, and what its `.to()` sends is what it gives.
#[test]
fn a_stream_that_passes_an_event_on_does_it_once() {
    let hot = "stream Hot = A\n    .where(v > 4)\n    .print(\"hot\", v)\n    \
        .log(level: \"debug\")\n    .alert(message: \"hot\")\n    .to(Bus)\n";
    let rule = "stream S = Hot as a\n    -> Hot as b\n    .not(Hot where v > 8)\n    \
        .within(10s)\n    .emit(b: b.i)\n";
    for vpl in [
        format!("{DECLARED}{hot}{rule}"),
        format!("{DECLARED}{rule}{hot}"),
    ] {
        let mut program = Program::compile(&vpl).unwrap();
        program.set_trace(true);
        let wanted = [
            (5, vec!["Hot"]),
            (2, vec![]),
            (7, vec!["Hot", "S"]),
            (9, vec!["Hot"]),
        ];
        for (i, (v, streams)) in wanted.into_iter().enumerate() {
            let event = json!({"ts": T0 + 1000 * i as i64, "i": i + 1, "v": v}).to_string();
            let given = program.feed_json("A", event.as_bytes()).unwrap();
            let mut from: Vec<&str> = given.iter().map(|emit| emit.stream.as_str()).collect();
            from.sort_unstable();
            assert_eq!(from, streams, "{i}: {vpl}");
            assert!(given
                .iter()
                .all(|emit| emit.sink.is_some() == (emit.stream == "Hot")));
            let trace = program.take_trace().into_iter();
            let mut read: Vec<(String, String)> = trace
                .filter_map(|entry| match entry {
                    TraceEntry::StreamMatched {
                        stream_name,
                        event_type,
                    } => Some((stream_name, event_type)),
                    _ => None,
                })
                .collect();
            read.sort();
            let once = ["Hot", "S"].map(|stream| (stream.to_string(), "A".to_string()));
            assert_eq!(read, once, "{i}: {vpl}");
        }
    }
}

/// What the program `vpl` gives for each of `fed`, by the `h` of what `S`
/// emits, then at the end of the input; restored from its own snapshot into a
/// program compiled afresh before each call when `restarts`.
fn taken(vpl: &str, fed: Fed<'_>, restarts: bool) -> Vec<Vec<Value>> {
    let compile = || Program::compile(vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
    let mut program = compile();
    let mut given = Vec::new();
    for (i, (at, ty, v)) in fed.iter().enumerate() {
        if restarts {
            let snapshot = program.snapshot().unwrap();
            program = compile();
            program.restore(&snapshot).unwrap();
        }
        let event = json!({"ts": T0 + 1000 * at, "i": i + 1, "v": v}).to_string();
        given.push(program.feed_json(ty, event.as_bytes()).unwrap());
    }
    given.push(program.end_of_input().unwrap());
    of_s(&given, "h")
}

/// A pattern, what it is fed, and the call that gives its match with the event
/// that the step `Hot` took, if any.
type Case = (&'static str, Fed<'static>, Option<(usize, i64)>);

/// An operand of an `and` that reads a sibling's alias waits for it. Its event
/// is too late for the stream it names, or in time, as it comes, whatever
/// comes after it, a restart included.
#[test]
fn an_event_that_waits_in_an_and_is_late_or_in_time_as_it_came() {
    const LATENESS: &str = "\n    .allowed_lateness(1s)";
    let with_a_c = "pattern P = C as c and Hot where v > c.v as h within 20s\n";
    let with_an_a = "pattern P = A where v == 1 as c and Hot where v > c.v as h within 20s\n";
    let then_an_a =
        "pattern P = B as b -> (A where v == 1 as c and Hot where v > c.v as h) within 20s\n";
    // The clock of `A` is at 8: a hot one of 2 is too late for `Hot`, though
    // not for the pattern; the one of 8 is in time, though the `A` that ends
    // its wait is late.
    let cases: [Case; 6] = [
        (with_a_c, &[(8, "A", 1), (2, "A", 9), (9, "C", 0)], None),
        (
            with_a_c,
            &[(8, "A", 1), (8, "A", 9), (9, "C", 0)],
            Some((2, 2)),
        ),
        (
            with_a_c,
            &[(2, "A", 9), (8, "A", 1), (9, "C", 0)],
            Some((2, 1)),
        ),
        (with_an_a, &[(8, "A", 9), (2, "A", 1)], Some((1, 1))),
        (with_an_a, &[(8, "A", 0), (2, "A", 9), (8, "A", 1)], None),
        (
            then_an_a,
            &[(0, "B", 0), (8, "A", 9), (2, "A", 1)],
            Some((2, 2)),
        ),
    ];
    let filters = FILTERS.iter().filter(|filter| !filter.contains("= {name}"));
    let mut read = 0;
    for (filter, (pattern, fed, taken_at)) in filters.flat_map(|f| cases.map(|case| (f, case))) {
        let mut wanted = vec![vec![]; fed.len() + 1];
        if let Some((call, h)) = taken_at {
            wanted[call].push(json!(h));
        }
        let rule = format!("{pattern}stream S = P\n    .emit(h: h.i)\n");
        let hot = hot(filter, LATENESS);
        for vpl in [format!("{hot}{rule}"), format!("{rule}{hot}")] {
            let vpl = format!("{DECLARED}{vpl}");
            for restarts in [false, true] {
                assert_eq!(
                    taken(&vpl, fed, restarts),
                    wanted,
                    "{restarts} {fed:?}\n{vpl}"
                );
                read += 1;
            }
        }
    }
    assert!(read > 100, "{read} runs");
}

/// An event too late for the stream that each step of its type names is none
/// of the pattern's: under `.strict()`, it breaks no contiguity.
#[test]
fn an_event_too_late_for_its_filter_breaks_no_contiguity() {
    const LATENESS: &str = "\n    .allowed_lateness(1s)";
    let fed: Fed = &[(8, "A", 1), (8, "B", 0), (2, "A", 9), (9, "A", 9)];
    let wanted = [&[][..], &[], &[], &[json!(4)], &[]].map(<[Value]>::to_vec);
    for rule in THEN_HOT {
        let of = |hot: &str, more: &str| {
            let settings = format!("\n    .strict(){more}");
            rule.replace("{hot}", hot).replace("{settings}", &settings)
        };
        let mut programs = vec![of("A where v > 4", LATENESS)];
        for filter in FILTERS.iter().filter(|filter| !filter.contains("= {name}")) {
            programs.push(hot(filter, LATENESS) + &of("Hot", ""));
            programs.push(of("Hot", "") + &hot(filter, LATENESS));
        }
        for vpl in programs {
            let vpl = format!("{DECLARED}{vpl}");
            assert_eq!(taken(&vpl, fed, false), wanted, "{vpl}");
        }
    }
}

/// An event too late for a stream costs each rule that reads through it the
/// same, however many they are.
#[test]
fn a_late_event_costs_what_the_rules_that_read_it_cost() {
    let program = |rules: usize| {
        let filters = "stream All = B\n    .where(v == -1)\n    .emit(v: v)\n\
            stream F = B\n    .where(v > 0)\n    .allowed_lateness(1s)\n";
        let rule = |i| {
            format!(
                "stream S{i} = A as a\n    -> F where i == a.i as b\n    .within(1h)\n    .emit(v: b.v)\n"
            )
        };
        let vpl = filters.to_string() + &(0..rules).map(rule).collect::<String>();
        let mut program = Program::compile(&vpl).unwrap();
        let first = json!({"ts": T0 + 100_000, "i": 0, "v": 5}).to_string();
        program.feed_json("B", first.as_bytes()).unwrap();
        RefCell::new(program)
    };
    // as many rules in both, so that they take as much of a processor's cache
    let (apart, together) = ([(); 4].map(|()| program(250)), [program(1000)]);
    let late = json!({"ts": T0, "i": 1, "v": 5}).to_string();
    let feed = |programs: &[RefCell<Program>]| {
        for program in (0..20).flat_map(|_| programs) {
            let mut program = program.borrow_mut();
            assert!(program.feed_json("B", late.as_bytes()).unwrap().is_empty());
        }
    };
    let took = crate::common::fastest(5, [&|| feed(&apart), &|| feed(&together)]);
    let ratio = took[1].as_secs_f64() / took[0].as_secs_f64();
    let said = format!("250 rules four times and 1000 at once: {took:?}, ratio {ratio:.2}");
    eprintln!("{said}");
    // what each rule adds to the cost of the others would make it 4
    assert!(ratio < 2.0, "{said}");
    for program in apart.into_iter().chain(together) {
        assert_eq!(program.into_inner().losses().late_events, 100);
    }
}

/// Names that may stand for an event, each with whether it does: a field read
/// by one that does not has no value.
type Names = &'static [(&'static str, bool)];

/// The streams a step reads through, the last one `F`; the type its event has
/// there; and the names its condition may read it by.
const READ_THROUGH: &[(&str, &str, Names)] = &[
    ("stream F = B\n    .where({cond})\n", "B", &[("B", true)]),
    (
        "stream F = B as x\n    .where({cond})\n",
        "B",
        &[("x", true), ("B", true)],
    ),
    (
        "stream G = B\n    .where(v > 1)\nstream F = G\n    .where({cond})\n",
        "G",
        &[("G", true), ("B", false)],
    ),
    (
        "stream G = B as y\n    .where(y.v > 1)\nstream F = G as x\n    .where({cond})\n",
        "G",
        &[("x", true), ("G", true), ("B", false), ("y", false)],
    ),
    (
        "stream G0 = B\nstream G = G0\nstream F = G where {cond}\n",
        "G",
        &[("G", true), ("G0", false), ("B", false)],
    ),
];

/// Whether a condition holds for an event whose `w` is this, by a name that
/// stands for the event or does not.
type Holds = fn(bool, Option<i64>) -> bool;

/// What a condition may read of its event by a name `{x}`, and whether it then
/// holds: `None` where only a plain stream says it.
const BY_A_NAME: &[(&str, Option<Holds>)] = &[
    ("{x}.w > 3", Some(|_, w| w > Some(3))),
    ("{x}.`w.x` > 3", Some(|_, w| w > Some(3))),
    ("not ({x}.w <= 3)", Some(|_, w| w.is_none_or(|w| w > 3))),
    ("over({x}.w, 3)", Some(|_, w| w > Some(3))),
    (
        "sum([1, 2].map(n => {x}.w * n)) > 9",
        Some(|_, w| w > Some(3)),
    ),
    ("{x}.w > 3 and w > 3", Some(|_, w| w > Some(3))),
    (
        "(if {x}.w > 3 then 1 else 0) == 1",
        Some(|_, w| w > Some(3)),
    ),
    ("{x}.w is null", Some(|_, w| w.is_none())),
    ("{x}.event_type == \"{type}\"", Some(|stands, _| stands)),
    ("{x}.timestamp > 0", Some(|stands, _| stands)),
    ("{x}[\"w\"] > 3", None),
    ("`{x}.w` > 3", None),
    ("{x}_w > 3", None),
    ("{x} is null", None),
    ("get({x}, \"event_type\") == \"{type}\"", None),
    ("len(to_string({x})) > 8", None),
    ("whole({x})", None),
];

/// The conditions that read the event by no name.
const BY_NO_NAME: &[(&str, Option<Holds>)] = &[
    ("w > 3", Some(|_, w| w > Some(3))),
    ("in_a_body(3)", Some(|_, w| w > Some(3))),
    ("event_type == \"{type}\"", Some(|_, _| true)),
    ("typed(\"{type}\")", Some(|_, _| true)),
    ("event_type in [\"{type}\"]", Some(|_, _| true)),
];

/// A stream that only filters reads its event by the same names for a step as
/// for itself: the type it has there, which is the name of the stream above
/// it, and the alias of its source. So every step that names it, wherever it
/// is written, takes the events that a plain stream gets.
#[test]
fn a_filter_reads_its_event_by_the_same_names_for_a_step() {
    const FNS: &str = "fn over(x: int, n: int) -> bool:\n    return x > n\n\
        fn whole(e: map) -> bool:\n    return e.w > 3\n\
        fn in_a_body(n: int) -> bool:\n    return w > n\n\
        fn typed(t: str) -> bool:\n    return event_type == t\n";
    // Each gives the events that `F` lets through, or for the last two those
    // that it refuses.
    const RULES: &str = "stream Last = C as c -> F as b\n    .within(1s)\n    .emit(i: b.i)\n\
        stream First = F as b -> D as d\n    .within(1s)\n    .emit(i: b.i)\n\
        stream Sequence = sequence(c: C, b: F)\n    .within(1s)\n    .emit(i: b.i)\n\
        pattern P = C as c -> F as b within 1s\nstream Named = P\n    .emit(i: b.i)\n\
        pattern Q = C as c and F as b within 1s\nstream Both = Q\n    .emit(i: b.i)\n\
        pattern N = C as c -> NOT F within 1s\nstream Absent = N\n    .emit(i: c.i + 1)\n\
        stream Without = C as c -> D as d\n    .not(F)\n    .within(1s)\n    .emit(i: c.i + 1)\n";
    let reader = "stream Plain = F\n    .emit(i: i)\n";
    // A `C`, a `B` and a `D` for each `v` and `w`, then a `B` that ends the
    // last absence.
    let values: Vec<(i64, Option<i64>)> = [0, 5]
        .iter()
        .flat_map(|v| [None, Some(0), Some(5)].map(|w| (*v, w)))
        .collect();
    let mut fed = Vec::new();
    for (k, (v, w)) in values.iter().chain([&(0, Some(0))]).enumerate() {
        for (at, ty) in ["C", "B", "D"].iter().enumerate() {
            let mut event =
                json!({"ts": T0 + 10_000 * k as i64 + 100 * at as i64, "i": 3 * k + at});
            if *ty == "B" {
                event["v"] = json!(v);
                if let Some(w) = w {
                    event["w"] = json!(w);
                    event["w.x"] = json!(w);
                }
            }
            fed.push((*ty, event.to_string()));
        }
    }
    let (mut read, mut refused) = (0, 0);
    for (streams, ty, names) in READ_THROUGH {
        let named = names.iter().flat_map(|(name, stands)| {
            let of = move |(cond, read): &(&str, _)| (cond.replace("{x}", name), *read, *stands);
            BY_A_NAME.iter().map(of)
        });
        let unnamed = BY_NO_NAME
            .iter()
            .map(|(cond, read)| (cond.to_string(), *read, true));
        for (cond, by_hand, stands) in named.chain(unnamed) {
            let filters = streams.replace("{cond}", &cond.replace("{type}", ty));
            let programs = [
                format!("{FNS}{filters}{RULES}{reader}"),
                format!("{FNS}{RULES}{reader}{filters}"),
            ];
            for vpl in programs {
                let mut program = match Program::compile(&vpl) {
                    Ok(program) => program,
                    // The alias alone is no value.
                    Err(refusal) => {
                        assert!(cond.starts_with("whole("), "{refusal}\n{vpl}");
                        refused += 1;
                        continue;
                    }
                };
                let mut given: BTreeMap<String, BTreeSet<i64>> = BTreeMap::new();
                for (ty, event) in &fed {
                    for emit in program.feed_json(ty, event.as_bytes()).unwrap() {
                        let i = emit.to_json()["i"].as_i64().unwrap();
                        if i < 3 * values.len() as i64 {
                            given.entry(emit.stream).or_default().insert(i);
                        }
                    }
                }
                let of = |stream: &str| given.get(stream).cloned().unwrap_or_default();
                let plain = of("Plain");
                let all: BTreeSet<i64> = (0..values.len() as i64).map(|k| 3 * k + 1).collect();
                if let Some(holds) = by_hand {
                    let above_lets = |v: i64| v > 1 || !streams.contains("v > 1");
                    let lets = |((v, w), _): &(&(i64, Option<i64>), _)| {
                        above_lets(*v) && holds(stands, w.filter(|_| stands))
                    };
                    let let_by = values.iter().zip(&all).filter(lets);
                    let wanted: BTreeSet<i64> = let_by.map(|(_, i)| *i).collect();
                    assert_eq!(plain, wanted, "a plain stream\n{vpl}");
                }
                for stream in ["Last", "First", "Sequence", "Named", "Both"] {
                    assert_eq!(of(stream), plain, "{stream}\n{vpl}");
                }
                let refused: BTreeSet<i64> = all.difference(&plain).copied().collect();
                for stream in ["Absent", "Without"] {
                    assert_eq!(of(stream), refused, "{stream}\n{vpl}");
                }
                read += 1;
            }
        }
    }
    assert!(
        read > 400 && refused < 20,
        "{read} programs read, {refused} refused"
    );
}
