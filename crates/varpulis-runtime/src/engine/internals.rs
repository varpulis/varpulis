//! What a match carries for the streams that read it alone.
//!
//! Beside the fields of its steps, a sequence's match holds what `count(b)`,
//! `first(b).x`, `b[0].x` and `sum(b.x)` read of it: `_count_b`, `_first_b`,
//! `_last_b`, `_events_b`, `_agg_sum_b_x` and its kin. A stream below reads
//! them off the match, so the event keeps them. What leaves the engine whole
//! does not have them: an output, by a `.to()` or by none, and the line of a
//! `.print()`, a `.log()` or an `.alert()` that names nothing.
//!
//! Which names they are is known when the program loads. [`Internals`] tells
//! them where the events that reach an operator may hold some; any other
//! operator has none, and its events are not looked through.

use std::sync::Arc;

use rustc_hash::FxHashMap;

use super::sequence_analysis::analyze_downstream_alias_needs;
use super::types::{
    RuntimeOp, RuntimeSource, SequenceMatchConfig, StreamDefinition, TimesAndTypes,
};
use super::Engine;

/// The fields a stream's events hold for the engine alone, told by their
/// names: those of any of these.
///
/// Each is told once and shared by the streams whose events hold it, so a
/// match of matches of matches takes no more room than its text does.
#[derive(Debug)]
pub struct Internals(Vec<Arc<Held>>);

/// What gives an event such fields.
#[derive(Debug)]
enum Held {
    /// A match, of the stream of that name: its own for each step that has a
    /// name, and those of the event the step took, under the step's name.
    Match { stream: Arc<str>, steps: Vec<Step> },
    /// The event of one side of a join, whose result has what the event
    /// holds under each name of the side.
    Side {
        names: Vec<Box<str>>,
        of: Arc<Internals>,
    },
}

/// The name of a step, with what the events it takes hold.
type Step = (Box<str>, Option<Arc<Internals>>);

impl Held {
    /// Whether the field `name` is one of them.
    fn hold(&self, name: &str) -> bool {
        match self {
            Self::Match { steps, .. } => {
                let own = name.strip_prefix('_').is_some_and(|own| {
                    // The aggregates of a step are named after the fields of
                    // the events it took.
                    own.starts_with("agg_")
                        || ["count_", "events_", "first_", "last_"]
                            .iter()
                            .filter_map(|kind| own.strip_prefix(kind))
                            .any(|of| steps.iter().any(|(alias, _)| **alias == *of))
                });
                own || steps
                    .iter()
                    .any(|(alias, of)| of.as_ref().is_some_and(|of| of.under(alias, '_', name)))
            }
            Self::Side { names, of } => names.iter().any(|side| of.under(side, '.', name)),
        }
    }
}

impl Internals {
    fn one(held: Held) -> Arc<Self> {
        Arc::new(Self(vec![Arc::new(held)]))
    }

    /// Those that one of `each` tells: the same, shared, where they are one.
    fn any_of<'a>(mut each: impl Iterator<Item = &'a Arc<Self>>) -> Option<Arc<Self>> {
        let first = each.next()?;
        let mut all: Vec<Arc<Held>> = Vec::new();
        for other in each.filter(|other| !Arc::ptr_eq(other, first)) {
            all.extend(other.0.iter().cloned());
        }
        if all.is_empty() {
            return Some(Arc::clone(first));
        }
        all.extend(first.0.iter().cloned());
        all.sort_unstable_by_key(Arc::as_ptr);
        all.dedup_by(|a, b| Arc::ptr_eq(a, b));
        Some(Arc::new(Self(all)))
    }

    /// Whether the field `name` is one of them.
    pub(super) fn hold(&self, name: &str) -> bool {
        self.0.iter().any(|held| held.hold(name))
    }

    /// Whether the field `name` is one of them, under `before` and `mark`.
    fn under(&self, before: &str, mark: char, name: &str) -> bool {
        let own = name.strip_prefix(before);
        own.and_then(|own| own.strip_prefix(mark))
            .is_some_and(|own| self.hold(own))
    }

    /// The matches whose own fields the events hold under their own names,
    /// as `first(b)` reads them: the stream of each, and its steps.
    fn matches(&self) -> impl Iterator<Item = (&Arc<str>, &[Step])> {
        self.0.iter().filter_map(|held| match &**held {
            Held::Match { stream, steps } => Some((stream, steps.as_slice())),
            Held::Side { .. } => None,
        })
    }
}

/// What the events of each type that a stream makes hold, by type.
type ByType = FxHashMap<Arc<str>, Arc<Internals>>;

/// What the match of `config`, in the stream `name`, holds, the streams
/// above it known.
fn of_match(name: &str, config: &SequenceMatchConfig, above: &ByType) -> Option<Arc<Internals>> {
    let steps: Vec<Step> = config
        .steps
        .iter()
        .map(|(alias, ty)| (alias.clone(), above.get(ty.as_str()).cloned()))
        .collect();
    let stream = name.into();
    (!steps.is_empty()).then(|| Internals::one(Held::Match { stream, steps }))
}

/// What the events that `stream` reads hold, the streams above it known.
fn read_by(stream: &StreamDefinition, above: &ByType) -> Option<Arc<Internals>> {
    match &stream.source {
        RuntimeSource::EventType(ty) | RuntimeSource::Stream(ty) => above.get(ty.as_str()).cloned(),
        RuntimeSource::Merge(sources) => Internals::any_of(
            sources
                .iter()
                .filter_map(|source| above.get(source.event_type.as_str())),
        ),
        RuntimeSource::Join(_) => {
            let join = stream.join_buffer.as_ref();
            // The result holds the fields of each side, bare and under each
            // name of the side.
            let mut held = Vec::new();
            for (ty, source) in &stream.event_type_to_source {
                if let Some(of) = above.get(ty.as_str()) {
                    let second = join.and_then(|join| join.second_name(source));
                    let names = [Some(source.as_str()), second].into_iter().flatten();
                    let names = names.map(Box::from).collect();
                    let of = Arc::clone(of);
                    held.push(Arc::clone(&of));
                    held.push(Internals::one(Held::Side { names, of }));
                }
            }
            Internals::any_of(held.iter())
        }
        RuntimeSource::Timer(_) => None,
    }
}

impl Engine {
    /// Tell each stream which fields its events hold for the engine alone:
    /// each operator that writes an event whole or gives it to the host, and
    /// the way its results go. A stream learns them from those above it, so
    /// this comes once every stream is loaded.
    pub(super) fn find_internals(&mut self) {
        let upstream_first: Vec<String> = self
            .upstream_first()
            .into_iter()
            .map(str::to_string)
            .collect();
        let mut above = ByType::default();
        let mut readers = Vec::new();
        for name in upstream_first {
            let Some(stream) = self.streams.get_mut(&name) else {
                continue;
            };
            let read = read_by(stream, &above);
            let mut held = read.clone();
            for op in &mut stream.operations {
                if let RuntimeOp::Sequence(config) = op {
                    held = of_match(&name, config, &above);
                } else if op.makes_events() {
                    held = None;
                }
                if let Some(internals) = op.internals_mut() {
                    internals.clone_from(&held);
                }
            }
            if let Some(held) = &held {
                for ty in &*stream.carries {
                    let known = above.get(ty).into_iter();
                    if let Some(all) = Internals::any_of(known.chain([held])) {
                        above.insert(Arc::clone(ty), all);
                    }
                }
            }
            if let Some(way) = &mut stream.gives {
                Arc::make_mut(way).internals = held;
            }
            readers.extend(read.map(|read| (name, read)));
        }
        self.find_reads_below(&readers);
    }

    /// The map of an event that a step took has its time or its type where
    /// something reads that name off one ([`SequenceMatchConfig`]): in the
    /// stream that finds the match, which is asked when it is compiled, or
    /// in one of `readers`, which reads the match below:
    /// `first(b).timestamp`. Each comes with what the events it reads hold.
    fn find_reads_below(&mut self, readers: &[(String, Arc<Internals>)]) {
        let mut found: FxHashMap<&Arc<str>, TimesAndTypes> = FxHashMap::default();
        // The names of the steps of all the matches a reader reads: many
        // streams may read the same.
        let mut named: FxHashMap<*const Internals, Vec<&str>> = FxHashMap::default();
        for (name, held) in readers {
            let aliases = named.entry(Arc::as_ptr(held)).or_insert_with(|| {
                let steps = held.matches().flat_map(|(_, steps)| steps);
                let mut aliases: Vec<&str> = steps.map(|(alias, _)| &**alias).collect();
                aliases.sort_unstable();
                aliases.dedup();
                aliases
            });
            // Past an operator that makes events of its own, none reads one.
            let ops = &self.streams[name].operations;
            let own = ops.iter().position(RuntimeOp::makes_events);
            let ops = &ops[..own.map_or(ops.len(), |at| at + 1)];
            let read = analyze_downstream_alias_needs(ops, aliases, &self.functions).in_the_maps;
            if read.is_empty() {
                continue;
            }
            for (stream, steps) in held.matches() {
                let of_it = found.entry(stream).or_default();
                for (alias, _) in steps {
                    of_it.add(&read, alias);
                }
            }
        }
        for (name, read) in found {
            let of = self.streams.get_mut(&**name);
            if let Some([RuntimeOp::Sequence(config), ..]) = of.map(|of| &mut of.operations[..]) {
                config.in_the_maps.extend(read);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use varpulis_core::Value;

    use super::super::evaluator;
    use super::*;
    use crate::event::Event;

    const MATCH: &str = "connector Out = console()\n\n\
                         stream M = A as a -> all B as b\n    .within(1m)\n    .partition_by(k)\n";

    fn engine(vpl: &str) -> Engine {
        let program = varpulis_parser::parse(vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
        let mut engine = Engine::new_sync();
        engine
            .load(&program)
            .unwrap_or_else(|e| panic!("{e}\n{vpl}"));
        engine
    }

    /// The way out of each stream knows which fields its results hold for the
    /// engine alone: those of a match as the stream passes it on, under the
    /// names they have there, and none past what makes an event of its own.
    #[test]
    fn a_way_out_knows_what_the_results_hold_for_the_engine_alone() {
        const OWN: [&str; 6] = [
            "_count_a",
            "_events_b",
            "_first_b",
            "_last_b",
            "_agg_sum_b_v",
            "_agg_skipped_b_v",
        ];
        const GIVEN: [&str; 8] = [
            "k",
            "a_k",
            "b_v",
            "stream",
            "match_count",
            "_count_c",
            "_partition",
            "_countess",
        ];
        for (s, before) in [
            ("stream S = M", Some("")),
            (
                "stream S = M\n    .where(match_count > 1)\n    .print()",
                Some(""),
            ),
            ("stream S = M\n    .emit()", Some("")),
            ("stream S = merge(M, D)", Some("")),
            ("stream T = M\n\nstream S = merge(D, T)", Some("")),
            ("stream S = M as m -> C as o\n    .within(1m)", Some("m_")),
            (
                "stream T = M as m -> C as o\n    .within(1m)\n\n\
                 stream S = C as p -> T as t\n    .within(1m)",
                Some("t_m_"),
            ),
            (
                "stream S = join(M, D)\n    .on(M.k == D.k)\n    .window(1m)",
                Some("M."),
            ),
            (
                "stream T = join(M, D)\n    .on(M.k == D.k)\n    .window(1m)\n\n\
                 stream S = join(T, C)\n    .on(T.k == C.k)\n    .window(1m)",
                Some("T.M."),
            ),
            ("stream S = M\n    .select(k, n: count(b))", None),
            ("stream S = M\n    .emit(n: count(b))", None),
            (
                "stream S = M\n    .window(2)\n    .aggregate(n: count())",
                None,
            ),
            ("stream S = D", None),
        ] {
            let vpl = format!("{MATCH}\n{s}\n    .to(Out)\n");
            let engine = engine(&vpl);
            let way = engine.streams["S"].gives.as_ref().unwrap();
            let internals = way.internals.as_deref();
            let hold = |name: &str| internals.is_some_and(|internals| internals.hold(name));
            for name in OWN {
                assert_eq!(
                    before.is_some_and(|before| hold(&format!("{before}{name}"))),
                    before.is_some(),
                    "{name}:\n{vpl}"
                );
            }
            for name in GIVEN {
                assert!(!hold(name), "{name}:\n{vpl}");
                assert!(!hold(&format!("m_{name}")), "m_{name}:\n{vpl}");
            }
            assert_eq!(internals.is_some(), before.is_some(), "{vpl}");
        }
    }

    /// What a match or a join's result holds is told once, however many of
    /// its steps or sides hold it: a ladder of them loads at once.
    #[test]
    fn a_ladder_of_matches_and_of_joins_loads_at_once() {
        const LEVELS: usize = 30;
        let mut vpl = "stream S0 = A as x -> B as y\n    .within(1m)\n".to_string();
        for level in 1..=LEVELS {
            let below = level - 1;
            vpl +=
                &format!("\nstream S{level} = S{below} as x -> S{below} as y\n    .within(1m)\n");
        }
        vpl += &format!("\nstream J0 = S{LEVELS}\n");
        for level in 1..=LEVELS {
            let below = level - 1;
            vpl += &format!(
                "\nstream L{level} = J{below}\n    .where(match_count > 1)\n\n\
                 stream R{level} = J{below}\n    .where(match_count < 9)\n\n\
                 stream J{level} = join(L{level}, R{level})\n    \
                 .on(L{level}.match_count == R{level}.match_count)\n    .window(1m)\n"
            );
        }
        vpl +=
            &format!("\nstream Out = J{LEVELS}\n    .where(first(x).timestamp > 0)\n    .emit()\n");
        let (sent, loaded) = std::sync::mpsc::channel();
        std::thread::spawn(move || drop(sent.send(Box::new(engine(&vpl)))));
        let engine = loaded
            .recv_timeout(std::time::Duration::from_secs(20))
            .expect("the ladder took more than twenty seconds to load");
        let way = engine.streams["Out"].gives.as_ref().unwrap();
        let internals = way.internals.as_deref().unwrap();
        let deep = "x_y_".repeat(LEVELS / 2);
        for (name, held) in [
            ("_count_x".to_string(), true),
            (format!("{deep}_count_y"), true),
            (format!("L{LEVELS}.R{}.{deep}_first_x", LEVELS - 1), true),
            (format!("{deep}v"), false),
            (format!("{deep}_count_z"), false),
            (format!("L{LEVELS}.match_count"), false),
        ] {
            assert_eq!(internals.hold(&name), held, "{name}");
        }
        // Read on the last of the ladder, off an event of its first match.
        let maps = |name: &str| match engine.streams[name].operations.first() {
            Some(RuntimeOp::Sequence(config)) => config.in_the_maps.times.len(),
            _ => panic!("no sequence first"),
        };
        assert_eq!((maps(&format!("S{LEVELS}")), maps("S0")), (1, 0));
    }

    /// The maps of a match's events have the time and the type that a stream
    /// below reads off one, through each stream that passes the match on.
    #[test]
    fn a_match_has_what_the_streams_below_read_off_its_events() {
        for (below, times, types) in [
            ("stream S = M\n    .emit(at: first(b).timestamp)", 1, 0),
            ("stream S = M\n    .select(of: last(b).event_type)", 0, 1),
            ("stream S = M\n    .where(kind(first(b)) == \"B\")", 0, 1),
            (
                "stream T = M\n    .where(match_count > 1)\n\n\
                 stream S = merge(T, D)\n    .emit(at: first(b).timestamp)",
                1,
                0,
            ),
            (
                "stream S = M\n    .window(2)\n    .aggregate(at: last(first(b).timestamp))",
                1,
                0,
            ),
            // The match itself has these, and nothing is read off an event.
            (
                "stream S = M\n    .emit(at: b.timestamp, of: a_event_type)",
                0,
                0,
            ),
            ("stream S = M\n    .emit(b: first(b))", 0, 0),
            // `b` is a step of this stream's own match.
            (
                "stream S = M as m -> all D as b\n    .within(1m)\n    \
                 .emit(at: first(b).timestamp)",
                0,
                0,
            ),
        ] {
            let functions = "fn kind(e: any) -> any:\n    return e.event_type\n\n";
            let engine = engine(&format!("{functions}{MATCH}\n{below}\n"));
            let Some(RuntimeOp::Sequence(config)) = engine.streams["M"].operations.first() else {
                panic!("no sequence first");
            };
            let held = &config.in_the_maps;
            assert_eq!(
                (held.times.len(), held.types.len()),
                (times, types),
                "{below}"
            );
            assert!(held
                .times
                .iter()
                .chain(&held.types)
                .all(|alias| alias == "b"));
        }
    }

    /// Each `.to()` leaves out what the events that reach it hold there: one
    /// before an `.emit()` that names fields has a match, the results past it
    /// are its own.
    #[test]
    fn each_to_leaves_out_what_reaches_it() {
        let engine = engine(&format!(
            "{MATCH}    .to(Out)\n    .where(match_count > 1)\n    .to(Out)\n    \
             .emit(n: count(b))\n    .to(Out)\n"
        ));
        let stream = &engine.streams["M"];
        let of_the_tos = stream.operations.iter().filter_map(|op| match op {
            RuntimeOp::To(to) => Some(to.route.internals.is_some()),
            _ => None,
        });
        assert_eq!(of_the_tos.collect::<Vec<_>>(), [true, true, false]);
        assert!(stream.gives.as_ref().unwrap().internals.is_none());
    }

    /// The line of an operator that names nothing has the fields the host
    /// would get of the event.
    #[test]
    fn a_line_that_names_nothing_leaves_them_out() {
        let engine = engine(&format!(
            "{MATCH}    .print()\n    .log()\n    .alert(message: 1)\n    .emit(n: count(b))\n"
        ));
        let event = Event::new("M")
            .with_field("_count_b", 1i64)
            .with_field("b_v", 2i64);
        let lines: Vec<String> = engine.streams["M"]
            .operations
            .iter()
            .filter_map(|op| match op {
                RuntimeOp::Print(config) => {
                    let internals = config.internals.as_deref();
                    Some(evaluator::print_line(&config.exprs, "M", &event, internals))
                }
                RuntimeOp::Log(config) => {
                    let field = config.data_field.as_deref();
                    evaluator::log_text(&event, field, config.internals.as_deref())
                }
                RuntimeOp::Alert(config) => {
                    let template = config.message_template.as_deref();
                    evaluator::alert_message(template, &event, config.internals.as_deref())
                }
                _ => None,
            })
            .collect();
        let fields = r#"{"b_v": Int(2)}"#;
        assert_eq!(
            lines,
            [format!("[M] M: {fields}"), fields.into(), fields.into()]
        );
    }

    /// A join's result holds the fields of a match under its source's name
    /// and bare, and goes out with those its steps gave.
    #[test]
    fn a_join_of_a_match_goes_out_without_them() {
        let mut engine = engine(&format!(
            "{MATCH}\nstream S = join(M, D)\n    .on(M.k == D.k)\n    .window(1m)\n    .to(Out)\n"
        ));
        let events = ["A", "B", "D"].map(|ty| Event::new(ty).with_field("k", "x"));
        let outputs = engine.process_batch_sync_collect(events.into()).unwrap();
        let [output] = &outputs[..] else {
            panic!("{outputs:?}");
        };
        assert_eq!(&*output.event_type, "S");
        for name in ["k", "M.k", "D.k", "a_k", "M.a_k", "b_k", "M.match_count"] {
            assert!(output.get(name).is_some(), "{name}: {output:?}");
        }
        assert_eq!(output.get("k"), Some(&Value::str("x")));
        let kept = |name: &&Arc<str>| name.contains("_count_") || name.contains("_first_");
        let held: Vec<_> = output.data.keys().filter(kept).collect();
        assert!(held.is_empty(), "{held:?}");
    }
}
