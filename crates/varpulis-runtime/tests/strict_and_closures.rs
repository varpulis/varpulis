//! `strict` around a closure, over a restore: the table of cases of the engine
//! (`varpulis-sase/tests/closures`), each pattern compiled from the text of a program, with a
//! snapshot taken and put back after each event.

#[allow(dead_code)] // the engine's own test builds the patterns by hand
#[path = "../../varpulis-sase/tests/closures/mod.rs"]
mod closures;
#[allow(dead_code)] // the tables of the engine use the rest
#[path = "../../varpulis-sase/tests/common/mod.rs"]
mod common;

use std::sync::Arc;
use std::time::Duration;

use closures::{listed, set, vpl, within, Case, CASES};
use common::{engine, events, name, KINDS};
use varpulis_core::ast::Stmt;
use varpulis_parser::parse;
use varpulis_runtime::engine::compiler::compile_sase_pattern_expr;
use varpulis_runtime::persistence::{shared_events, EventList, SaseCheckpoint, SerializableEvent};
use varpulis_runtime::sase::{SaseEngine, SasePattern, StepClocks};
use varpulis_runtime::sase_persistence::SaseCheckpointExt;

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
