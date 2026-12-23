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
    Absent,
}

/// A step, or a `.not()`: its type, the condition on its event alone that a
/// stream can hold, the one that stays in the step, and its alias.
#[derive(Clone, Copy)]
struct Step(Kind, &'static str, &'static str, &'static str, &'static str);

struct Rule {
    steps: &'static [Step],
    not: Option<Step>,
    /// The emission mode, and what partitions the pattern.
    mode: &'static str,
    by_key: bool,
}

const fn rule(steps: &'static [Step]) -> Rule {
    Rule {
        steps,
        not: None,
        mode: "",
        by_key: false,
    }
}

use Kind::{Absent, All, One};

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
            (Form::Named, Absent) => format!("NOT {name}{filtered}"),
        });
    }
    let not = rule.not.as_ref().map_or_else(String::new, |not| {
        let (name, filtered) = named(not);
        format!("\n    .not({name}{filtered})")
    });
    let fields: Vec<String> = rule
        .steps
        .iter()
        .filter(|step| step.0 != Absent)
        .map(|Step(kind, .., x)| match kind {
            All => format!("{x}: {x}.i, {x}_n: count({x})"),
            _ => format!("{x}: {x}.i, {x}_type: {x}.event_type"),
        })
        .collect();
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
/// kind of stream, in each form of the pattern and at each place.
fn same_wherever_the_filters_are(strategy: &str) {
    let count = crate::cases().div_ceil(5) as i64;
    let mut rng = Rng::new(crate::first_seed(41));
    let (mut written, mut matches) = (0, 0);
    for rule in RULES {
        let events = events(&mut rng, count);
        let of = |form, filter| program(rule, strategy, form, filter);
        // An absence has no inline form.
        let reference = of(Form::Inline, None).or_else(|| of(Form::Named, None));
        let reference = reference.expect("each rule has a named pattern");
        let expected = gives(&reference, &events, Feeding::OneByOne);
        matches += expected.iter().map(Vec::len).sum::<usize>();
        let filters = FILTERS
            .iter()
            .flat_map(|filter| PLACES.map(|place| (*filter, place)));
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
        written > 800 && matches > 20,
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
            if !filter.contains("= {name}0") {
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
