//! `strict` around a closure, and `until` after it, over a restore: the table of cases of the engine
//! (`varpulis-sase/tests/closures`), each pattern compiled from the text of a program, with a
//! snapshot taken and put back after each event; then each case as a program of its own.

#[allow(dead_code)] // the engine's own test builds the patterns by hand
#[path = "../../varpulis-sase/tests/closures/mod.rs"]
mod closures;
#[allow(dead_code)] // the tables of the engine use the rest
#[path = "../../varpulis-sase/tests/common/mod.rs"]
mod common;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use closures::{listed, set, steps, vpl, within, Case, CASES};
use common::{engine, events, name, KINDS};
use varpulis_core::ast::Stmt;
use varpulis_core::{Event, Value};
use varpulis_parser::parse;
use varpulis_runtime::engine::compiler::compile_sase_pattern_expr;
use varpulis_runtime::persistence::{
    shared_events, EngineCheckpoint, EventList, SaseCheckpoint, SerializableEvent,
};
use varpulis_runtime::sase::{SaseEngine, SasePattern, StepClocks};
use varpulis_runtime::sase_persistence::SaseCheckpointExt;
use varpulis_runtime::Engine;

/// The pattern of `case`, as a program that writes it compiles it.
fn compiled(case: &Case) -> SasePattern {
    let text = vpl(case.pattern);
    let program = parse(&format!("pattern P = {text}\n")).expect(&text);
    let mut statements = program.statements.into_iter();
    let declared = statements.find_map(|statement| match statement.node {
        Stmt::PatternDecl { expr, .. } => Some(expr),
        _ => None,
    });
    let within = within(case.how).map(Duration::from_secs);
    compile_sase_pattern_expr(&declared.expect("a pattern"), within).expect(&text)
}

/// Put what `engine` holds into `fresh`, through the JSON of a snapshot.
fn restored(engine: &SaseEngine, mut fresh: SaseEngine) -> SaseEngine {
    let mut list = EventList::default();
    let checkpoint = engine.checkpoint(&mut list, &StepClocks::own());
    let saved = serde_json::to_string(&(checkpoint, list.into_events())).expect("is written");
    let (checkpoint, events): (SaseCheckpoint, Vec<SerializableEvent>) =
        serde_json::from_str(&saved).expect("is read");
    fresh.restore(&checkpoint, &shared_events(events));
    fresh
}

/// Each case gives what the table says whole, with a restore after any one of its events, and
/// with one after each.
#[test]
fn a_restore_after_any_event_changes_no_case() {
    let mut wrong = Vec::new();
    for case in CASES.iter().flat_map(|(_, cases)| *cases) {
        let pattern = compiled(case);
        let read = events(case.events);
        for kind in KINDS {
            let fresh = || set(engine(&pattern, kind), case.how);
            let mut given = |cut: &str, cut_after: &dyn Fn(usize) -> bool| {
                let mut engine = fresh();
                let mut lines = Vec::new();
                for (at, event) in read.iter().enumerate() {
                    let found = engine.process_shared(Arc::new(event.clone()));
                    if !found.is_empty() {
                        let found: Vec<String> = found.iter().map(listed).collect();
                        lines.push(format!("{}: {}", name(event), found.join(" ")));
                    }
                    if cut_after(at) {
                        engine = restored(&engine, fresh());
                    }
                }
                if lines != case.gives {
                    let Case {
                        pattern,
                        how,
                        events,
                        gives,
                    } = case;
                    wrong.push(format!(
                        "{pattern} [{how}], {kind:?}, {cut}\n  {events}\n  gives {lines:?}\n  asked {gives:?}"
                    ));
                }
            };
            given("whole", &|_| false);
            for (at, event) in read.iter().enumerate() {
                given(&format!("cut after {}", name(event)), &|after| after == at);
            }
            given("cut after each", &|_| true);
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The program that writes `case`. A match gives the names of its events, by the place of
/// their step. The pattern reads X where the case has one: what a pattern does not name passes
/// unseen. Where the case has no `within`, it has one that is longer than the events: without
/// one, a closure that nothing ends is refused.
fn program_of(case: &Case) -> String {
    let mut pattern = vpl(case.pattern);
    let within = within(case.how).unwrap_or(3600);
    pattern.push_str(&format!(" within {within}s"));
    let mut ops = String::new();
    for word in case.how.split_whitespace() {
        let (word, said) = word.split_once('=').unwrap_or((word, ""));
        match word {
            // The most open runs are told to the engine ([`loaded`]).
            "within" | "most" => {}
            "by" => pattern.push_str(&format!(" partition by {said}")),
            "late" => ops.push_str(&format!("\n    .watermark(out_of_order: {said}s)")),
            "not" => {
                let forbidden = vpl(&format!("NOT {said}"));
                let forbidden = forbidden.trim_start_matches("NOT ");
                ops.push_str(&format!("\n    .not({forbidden})"));
            }
            word => ops.push_str(&format!("\n    .{word}()")),
        }
    }
    if case.events.contains('X') {
        ops.push_str("\n    .not(X where k > 1000)");
    }
    let names = steps(case.pattern).into_iter().enumerate();
    let names = names.map(|(at, (alias, is_closure))| {
        let named = format!("{alias}.name");
        let named = if is_closure {
            format!("collect({named})")
        } else {
            named
        };
        format!("s{at}: {named}")
    });
    let names: Vec<String> = names.collect();
    let names = names.join(", ");
    format!("pattern P = {pattern}\nstream S = P{ops}\n    .emit({names})\n")
}

/// An engine that runs `program`, with the most open runs that `how` says.
fn loaded(program: &str, how: &str) -> Engine {
    let mut engine = Engine::new_sync();
    let parsed = parse(program).unwrap_or_else(|e| panic!("{e}\n{program}"));
    let load = engine.load(&parsed);
    load.unwrap_or_else(|e| panic!("{e}\n{program}"));
    let mut words = how.split_whitespace();
    if let Some(most) = words.find_map(|word| word.strip_prefix("most=")) {
        engine.set_max_runs(most.parse().expect("a number"));
    }
    engine
}

/// The snapshot of `engine`, as a host keeps it.
fn saved(engine: &Engine) -> EngineCheckpoint {
    let saved = serde_json::to_string(&engine.create_checkpoint()).expect("is written");
    serde_json::from_str(&saved).expect("is read")
}

/// A match as the names of its events, from what a program of [`program_of`] gives for it.
fn events_of(found: &Event) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    for (_, named) in &found.data {
        let listed = match named {
            Value::Array(listed) => listed.as_slice(),
            one => std::slice::from_ref(one),
        };
        names.extend(listed.iter().filter_map(Value::as_str).map(String::from));
    }
    names
}

/// The matches that the table asks of `case`, each as the names of the events that it lists.
fn asked(case: &Case) -> Vec<BTreeSet<String>> {
    let matches = case.gives.iter().flat_map(|line| line.split(' ').skip(1));
    let named = |found: &str| {
        let mut names: Vec<String> = Vec::new();
        for read in found.chars().take_while(|read| *read != '+') {
            if read.is_ascii_alphabetic() {
                names.push(String::new());
            }
            names.last_mut().expect("a name").push(read);
        }
        names.into_iter().collect()
    };
    matches.map(named).collect()
}

/// Each case is a program that gives what the table says, whole, and put back from its
/// snapshot in another engine after each event. That engine asks first whether what the
/// snapshot holds has its place in the program.
#[test]
fn each_case_is_a_program_that_goes_on_from_its_snapshots() {
    let mut wrong = Vec::new();
    for case in CASES.iter().flat_map(|(_, cases)| *cases) {
        let program = program_of(case);
        let asked = asked(case);
        for cut in [false, true] {
            let mut engine = loaded(&program, case.how);
            let mut given = Vec::new();
            let mut refused = None;
            for event in events(case.events) {
                let at = name(&event).to_string();
                engine.process_batch_sync(vec![event]).expect("is read");
                given.extend(engine.take_collected_outputs());
                if cut {
                    let mut fresh = loaded(&program, case.how);
                    let back = fresh.restore_checkpoint(&saved(&engine));
                    refused = refused.or(back.err().map(|why| format!("after {at}: {why}")));
                    engine = fresh;
                }
            }
            engine.flush_end_of_input_sync().expect("ends");
            given.extend(engine.take_collected_outputs());
            let given: Vec<_> = given.iter().map(events_of).collect();
            if given != asked || refused.is_some() {
                wrong.push(format!(
                    "{program}{}\n  cut: {cut}, refused {refused:?}\n  gives {given:?}\n  asked {asked:?}",
                    case.events
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A run goes on in the pattern that it began in. A snapshot that holds one is refused where
/// `strict` came after the `all` of its closure, or went. Before `all`, the word is said of the
/// event that the run waits for, and it waits at the same step.
#[test]
fn a_snapshot_is_refused_where_strict_after_all_came_or_went() {
    let program = |closure: &str| {
        format!(
            "pattern P = A as a -> {closure} B as b -> C as c within 1m\n\
             stream S = P\n    .not(X where k > 1000)\n    .emit(n: count(b))\n"
        )
    };
    let refusal = "the pattern of `S` is built another way than when it was taken";
    for (taken, back, fits) in [
        ("all", "all strict", false),
        ("all strict", "all", false),
        ("strict all", "strict all strict", false),
        ("strict all strict", "strict all", false),
        ("all", "strict all", true),
        ("strict all strict", "all strict", true),
    ] {
        // Where nothing has begun, there is nothing to put back.
        for (read, begun) in [
            ("X1", false),
            ("A1", true),
            ("A1 B1", true),
            ("A1 B1 X1", true),
        ] {
            let mut engine = loaded(&program(taken), "");
            engine.process_batch_sync(events(read)).expect("is read");
            let mut other = loaded(&program(back), "");
            let answer = other.restore_checkpoint(&saved(&engine));
            let answer = answer.map_err(|why| why.to_string());
            match &answer {
                Ok(()) => assert!(fits || !begun, "{taken}, {back}, {read}"),
                Err(why) => assert!(
                    !fits && begun && why.contains(refusal),
                    "{taken}, {back}, {read}: {why}"
                ),
            }
        }
    }
}

/// A run goes on by the event that ends its closure too: a snapshot that holds one is refused
/// where `until` came, went, or names another type, whether the closure follows a step or
/// starts the pattern. Its condition says which of those events end the closure from there
/// on, and may be another.
#[test]
fn a_snapshot_is_refused_where_the_end_of_a_closure_is_another() {
    let program = |before: &str, closure: &str| {
        format!(
            "pattern P = {before}all B as b{closure} -> D as d within 1m\n\
             stream S = P\n    .not(X where k > 1000)\n    .emit(n: count(b))\n"
        )
    };
    let refusal = "the pattern of `S` is built another way than when it was taken";
    let begun_after = [
        ("A as a -> ", &["A1", "A1 B1", "A1 B1 C1"][..]),
        ("", &["B1", "B1 B2", "B1 C1"][..]),
    ];
    for (taken, back, fits) in [
        ("", " until C", false),
        (" until C", "", false),
        (" until C", " until E", false),
        (" until C where k > 1", " until E where k > 1", false),
        (" until C", " until C where k > b.k", true),
        (" until C where k > 1", " until C", true),
        (" until C", " until C", true),
    ] {
        for (before, begun) in begun_after {
            // Where nothing has begun, there is nothing to put back.
            for read in begun.iter().copied().chain(["X1"]) {
                let mut engine = loaded(&program(before, taken), "");
                engine.process_batch_sync(events(read)).expect("is read");
                let mut other = loaded(&program(before, back), "");
                let answer = other.restore_checkpoint(&saved(&engine));
                let answer = answer.map_err(|why| why.to_string());
                let at = format!("{before}all B{taken}, then{back}, after {read}");
                match &answer {
                    Ok(()) => assert!(fits || read == "X1", "{at}"),
                    Err(why) => assert!(
                        !fits && read != "X1" && why.contains(refusal),
                        "{at}: {why}"
                    ),
                }
            }
        }
    }
}
