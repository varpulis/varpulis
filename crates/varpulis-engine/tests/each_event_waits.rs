//! Under `.each()`, each event of a closure waits for its own.
//!
//! What comes after a closure and reads its event is asked of each event that the
//! closure lists: a step takes an event for those that it fits, and the others
//! wait on; an absence, or a `.not()`, ends the wait of those that it fits. A
//! condition whose answer is the same for all the events of a closure is asked
//! once, and leaves the run whole.
//!
//! Each program here is fed one event at a time, restarted from its snapshot after
//! every event, and in batches: the results are the same.

use varpulis_engine::{Emit, Program};
use varpulis_runtime::persistence::EngineCheckpoint;
use varpulis_runtime::{codec, Event, StreamingEventReader};

/// The events of an event file's lines, `@60s Order { id: 1 }`, or of several on
/// one line, `@1s A { k: 1 }; @2s B { k: 2 }`.
fn events(lines: &str) -> Vec<Event> {
    let lines = lines.replace("; ", "\n");
    StreamingEventReader::new(lines.as_bytes())
        .collect::<Result<_, _>>()
        .unwrap_or_else(|e| panic!("{e}\n{lines}"))
}

fn compile(vpl: &str) -> Program {
    Program::compile(vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"))
}

/// Each result as `field=value ... @second`, the fields by name.
fn shown(emits: &[Emit]) -> Vec<String> {
    let line = |emit: &Emit| {
        let at = emit.event.timestamp.timestamp_millis() as f64 / 1e3;
        let json = emit.to_json();
        let fields = json.as_object().unwrap().iter();
        let fields =
            fields.filter(|(name, _)| !matches!(name.as_str(), "event_type" | "timestamp"));
        let fields: Vec<String> = fields.map(|(name, v)| format!("{name}={v} ")).collect();
        format!("{}@{at}", fields.concat())
    };
    emits.iter().map(line).collect()
}

/// `program` as its snapshot brings it back.
fn restarted(program: &Program, vpl: &str) -> Program {
    let mut again = compile(vpl);
    let restored = again.restore(&program.snapshot().unwrap());
    restored.unwrap_or_else(|e| panic!("{e}\n{vpl}"));
    again
}

/// What `vpl` gives for the events of `lines`, then at the end of the input.
fn given(vpl: &str, lines: &str) -> Vec<String> {
    let input = events(lines);
    let (mut whole, mut again) = (compile(vpl), compile(vpl));
    let mut given = Vec::new();
    for event in &input {
        let results = shown(&whole.feed(event.clone()).unwrap());
        again = restarted(&again, vpl);
        let after = shown(&again.feed(event.clone()).unwrap());
        assert_eq!(after, results, "restarted, at {event:?}\n{vpl}");
        given.extend(results);
    }
    let last = shown(&whole.end_of_input().unwrap());
    let after = shown(&restarted(&again, vpl).end_of_input().unwrap());
    assert_eq!(after, last, "restarted, at the end\n{vpl}");
    given.extend(last);
    for size in [2, 3, input.len()] {
        let mut batches = compile(vpl);
        let mut out = Vec::new();
        for batch in input.chunks(size) {
            out.extend(shown(&batches.feed_batch(batch.to_vec()).unwrap()));
        }
        out.extend(shown(&batches.end_of_input().unwrap()));
        assert_eq!(out, given, "{size} events at a time\n{vpl}");
    }
    given
}

fn checkpoint(program: &Program) -> EngineCheckpoint {
    codec::deserialize(&program.snapshot().unwrap()).unwrap()
}

/// How many runs `vpl` holds after each event of `lines`.
fn open_runs(vpl: &str, lines: &str) -> Vec<usize> {
    let mut program = compile(vpl);
    let after = |event| {
        program.feed(event).unwrap();
        let checkpoint = checkpoint(&program);
        let patterns = checkpoint.sase_states.values();
        let runs = patterns.map(|sase| {
            let partitioned = sase.partitioned_runs.values().map(Vec::len);
            sase.active_runs.len() + partitioned.sum::<usize>()
        });
        runs.sum()
    };
    events(lines).into_iter().map(after).collect()
}

/// The programs whose later parts ask each event of the closure, or say what the
/// matches of a closure hold.
#[test]
fn each_event_of_a_closure_waits_for_its_own() {
    let failures = "stream S = LoginFailed as first
            -> all LoginFailed as fails
            -> LoginOk as ok
            .within(10m)
            .where(ok.user == fails.user)";
    let logins = "@1s LoginFailed { user: \"root\" }; @2s LoginFailed { user: \"root\" }; \
         @3s LoginFailed { user: \"root\" }; @4s LoginOk { user: \"bob\" }; \
         @5s LoginOk { user: \"root\" }";
    let bought = "@1s Login { user: \"u\" }; @2s Purchase { order: \"o1\", amount: 10 }; \
         @3s Purchase { order: \"o2\", amount: 90 }; @4s Purchase { order: \"o3\", amount: 30 }; ";
    let two_orders = "@1s Login { user: \"ann\" }; @2s Purchase { order: \"o1\" }; \
         @3s Purchase { order: \"o2\" }; ";
    let ends = "@7200s Login { user: \"x\" }";
    for (what, vpl, lines, matches) in [
        (
            "a step in a `.where()`",
            format!("{failures}\n.emit(failures: count(fails) + 1, user: ok.user)"),
            logins.to_string(),
            vec![
                "failures=2 user=\"root\" @5",
                "failures=3 user=\"root\" @5",
                "failures=2 user=\"root\" @5",
            ],
        ),
        (
            "with a filter of the matches after it",
            format!(
                "{failures}\n.where(count(fails) >= 2)
                .emit(failures: count(fails) + 1, user: ok.user)"
            ),
            logins.to_string(),
            vec!["failures=3 user=\"root\" @5"],
        ),
        (
            "in one `.where()` with it",
            format!(
                "{}\n.emit(failures: count(fails) + 1, user: ok.user)",
                failures.replace("fails.user)", "fails.user and count(fails) >= 2)")
            ),
            logins.to_string(),
            vec!["failures=3 user=\"root\" @5"],
        ),
        (
            "which events of the closure give a match",
            "stream S = Login as l -> all Transfer as t -> Logout as o
                .within(1h)
                .where(t.amount > 1000)
                .emit(amount: t.amount, n: count(t), out: o.n)"
                .to_string(),
            format!(
                "@1s Login {{ user: \"root\" }}; @2s Transfer {{ amount: 50 }}; \
                 @3s Logout {{ n: 1 }}; @4s Transfer {{ amount: 5000 }}; @5s Logout {{ n: 2 }}; \
                 {ends}"
            ),
            vec!["amount=5000 n=2 out=2 @5"],
        ),
        (
            "which of them, by what came before, and each with its own step",
            "stream S = Login as l -> all Purchase as p -> Refund as r
                .within(1h)
                .where(p.amount > l.least and r.order == p.order)
                .emit(bought: p.amount, n: count(p), order: r.order)"
                .to_string(),
            format!(
                "@1s Login {{ least: 20 }}; @2s Purchase {{ order: \"o1\", amount: 10 }}; \
                 @3s Purchase {{ order: \"o2\", amount: 90 }}; @4s Refund {{ order: \"o1\" }}; \
                 @5s Purchase {{ order: \"o3\", amount: 30 }}; @6s Refund {{ order: \"o3\" }}; \
                 @7s Refund {{ order: \"o2\" }}; {ends}"
            ),
            vec![
                "bought=30 n=3 order=\"o3\" @6",
                "bought=90 n=2 order=\"o2\" @7",
            ],
        ),
        (
            "which of them give a match when no event has come",
            "pattern Unanswered = Login as l -> all Purchase as p
                -> NOT Refund where order == p.order within 1h
             stream S = Unanswered.where(p.amount > 20).emit(n: count(p), order: p.order)"
                .to_string(),
            format!("{bought}@5s Refund {{ order: \"o2\" }}; {ends}"),
            vec!["n=3 order=\"o3\" @3601"],
        ),
        (
            "a step with its condition",
            "stream S = Login as l -> all Purchase as p -> Refund where order == p.order as r
                .within(1h)
                .emit(bought: p.amount, n: count(p), order: r.order)"
                .to_string(),
            format!(
                "{bought}@5s Refund {{ order: \"o1\" }}; @6s Refund {{ order: \"o3\" }}; \
                 @7s Refund {{ order: \"o1\" }}; {ends}"
            ),
            vec![
                "bought=10 n=1 order=\"o1\" @5",
                "bought=30 n=3 order=\"o3\" @6",
            ],
        ),
        (
            "two starts, and an event that waits past the second",
            "stream S = Start as s -> all Fail as f -> Success as ok
                .where(ok.user == f.user)
                .emit(from: s.x, n: count(f), ok_user: ok.user)"
                .to_string(),
            "@1s Start { x: 1 }; @2s Fail { user: \"ann\" }; @3s Fail { user: \"bob\" }; \
             @4s Success { user: \"bob\" }; @11s Start { x: 2 }; @12s Fail { user: \"ann\" }; \
             @13s Fail { user: \"bob\" }; @14s Success { user: \"ann\" }"
                .to_string(),
            vec![
                "from=1 n=2 ok_user=\"bob\" @4",
                "from=1 n=1 ok_user=\"ann\" @14",
                "from=2 n=1 ok_user=\"ann\" @14",
            ],
        ),
        (
            "an absence that ends the pattern",
            "pattern Unanswered = Login as l -> all Purchase as p
                -> NOT Refund where order == p.order within 1h
             stream S = Unanswered.emit(n: count(p), order: p.order)"
                .to_string(),
            format!(
                "{two_orders}@4s Refund {{ order: \"o1\" }}; @5s Purchase {{ order: \"o3\" }}; \
                 @7200s Refund {{ order: \"o9\" }}"
            ),
            vec!["n=2 order=\"o2\" @3601", "n=3 order=\"o3\" @3601"],
        ),
        (
            "an absence that no event outlasts",
            "pattern Unanswered = Login as l -> all Purchase as p
                -> NOT Refund where order == p.order within 1h
             stream S = Unanswered.emit(n: count(p), order: p.order)"
                .to_string(),
            format!(
                "{two_orders}@4s Refund {{ order: \"o2\" }}; @5s Refund {{ order: \"o1\" }}; {ends}"
            ),
            vec![],
        ),
        (
            "a `.not()`",
            "stream S = Login as l -> all Purchase as p -> Payment where order == p.order as y
                .not(Refund where order == p.order)
                .within(1h)
                .emit(n: count(p), order: p.order)"
                .to_string(),
            format!(
                "{two_orders}@4s Refund {{ order: \"o2\" }}; @5s Payment {{ order: \"o1\" }}; \
                 @6s Payment {{ order: \"o2\" }}; {ends}"
            ),
            vec!["n=1 order=\"o1\" @5"],
        ),
        (
            "a `.not()` that fits whatever the closure takes",
            "stream S = Login as l -> all Purchase as p -> Payment where order == p.order as y
                .not(Refund where scope == \"all\" or order == p.order)
                .within(1h)
                .emit(n: count(p), order: p.order)"
                .to_string(),
            format!(
                "{two_orders}@4s Refund {{ scope: \"one\", order: \"o3\" }}; \
                 @5s Purchase {{ order: \"o3\" }}; @6s Payment {{ order: \"o3\" }}; \
                 @7s Login {{ user: \"bob\" }}; @8s Purchase {{ order: \"o1\" }}; \
                 @9s Refund {{ scope: \"all\", order: \"\" }}; @10s Purchase {{ order: \"o4\" }}; \
                 @11s Payment {{ order: \"o4\" }}; @12s Payment {{ order: \"o1\" }}; {ends}"
            ),
            vec!["n=3 order=\"o3\" @6"],
        ),
        (
            "an absence in the middle",
            "pattern Sent = Login as l -> all Purchase as p
                -> NOT Cancel where order == p.order
                -> Ship where order == p.order as s within 1h
             stream S = Sent.emit(n: count(p), order: s.order)"
                .to_string(),
            format!(
                "{two_orders}@4s Cancel {{ order: \"o1\" }}; @5s Ship {{ order: \"o1\" }}; \
                 @6s Purchase {{ order: \"o1\" }}; @7s Ship {{ order: \"o1\" }}; \
                 @8s Ship {{ order: \"o2\" }}; {ends}"
            ),
            vec!["n=3 order=\"o1\" @7", "n=2 order=\"o2\" @8"],
        ),
        (
            "two steps, each with its own condition",
            "stream S = Login as l -> all Purchase as p -> Pay where order == p.order as y
                -> Ship where order == p.order as s
                .within(1h)
                .emit(n: count(p), order: p.order, paid: y.order, sent: s.order)"
                .to_string(),
            format!(
                "{two_orders}@4s Pay {{ order: \"o1\" }}; @5s Ship {{ order: \"o2\" }}; \
                 @6s Pay {{ order: \"o2\" }}; @7s Ship {{ order: \"o1\" }}; \
                 @8s Ship {{ order: \"o2\" }}; {ends}"
            ),
            vec![
                "n=1 order=\"o1\" paid=\"o1\" sent=\"o1\" @7",
                "n=2 order=\"o2\" paid=\"o2\" sent=\"o2\" @8",
            ],
        ),
        (
            "one after the other, with nothing between them",
            "stream S = Login as l -> all Purchase as p -> Refund where order == p.order as r
                .strict()
                .emit(n: count(p), order: r.order)"
                .to_string(),
            format!("{two_orders}@4s Refund {{ order: \"o1\" }}; @5s Refund {{ order: \"o2\" }}"),
            vec!["n=1 order=\"o1\" @4"],
        ),
    ] {
        assert_eq!(given(&vpl, &lines), matches, "{what}\n{vpl}");
    }
}

/// `where user == first.user` in the closure gives all its events one user: what
/// comes after it has one answer for them all, and one run stands for them. So it
/// is for the key that a pattern is partitioned by.
#[test]
fn a_run_is_asked_once_where_all_the_events_give_the_same_answer() {
    let lines = "@1s Fail { user: \"a\" }; @2s Fail { user: \"b\" }; @3s Fail { user: \"a\" }; \
         @4s Fail { user: \"a\" }; @5s Ok { user: \"c\" }; @6s Fail { user: \"b\" }; \
         @7s Ok { user: \"b\" }; @8s Ok { user: \"a\" }";
    let usual = "stream S = Fail as first -> all Fail where user == first.user as f
        -> Ok where user == f.user as ok .within(1h) .emit(n: count(f), user: ok.user)";
    let keyed = "stream S = Fail as first -> all Fail as f
        -> Ok where user == f.user as ok
        .partition_by(user) .within(1h) .emit(n: count(f), user: ok.user)";
    for vpl in [usual, keyed] {
        assert_eq!(
            given(vpl, lines),
            [
                "n=1 user=\"b\" @7",
                "n=1 user=\"a\" @8",
                "n=2 user=\"a\" @8",
                "n=1 user=\"a\" @8",
            ],
            "{vpl}"
        );
        assert_eq!(open_runs(vpl, lines), [1, 2, 3, 4, 4, 5, 4, 2], "{vpl}");
    }
    // Two events that wait for theirs are two runs from the first answer on.
    let own = "stream S = Login as l -> all Fail as f -> Ok where user == f.user as ok
        .within(1h) .emit(user: ok.user)";
    let lines = "@1s Login { user: \"x\" }; @2s Fail { user: \"a\" }; @3s Fail { user: \"b\" }; \
         @4s Ok { user: \"c\" }; @5s Ok { user: \"b\" }; @6s Ok { user: \"a\" }";
    assert_eq!(open_runs(own, lines), [1, 1, 1, 1, 1, 0]);
}

/// A snapshot says which events of a closure wait no more, and is of version 3
/// then: a reader of version 2 would give their matches.
#[test]
fn a_snapshot_with_an_event_that_waits_no_more_is_of_version_3() {
    let vpl = "stream S = Login as l -> all Purchase as p -> Refund where order == p.order as r
        .within(1h) .emit(order: r.order)";
    let lines = "@1s Login { user: \"u\" }; @2s Purchase { order: 1 }; @3s Purchase { order: 2 }; \
         @4s Refund { order: 1 }; @5s Refund { order: 2 }";
    let mut program = compile(vpl);
    let said = events(lines).into_iter().map(|event| {
        program.feed(event).unwrap();
        let checkpoint = checkpoint(&program);
        let runs = (checkpoint.sase_states.values()).flat_map(|sase| &sase.active_runs);
        let gone = runs
            .flat_map(|run| &run.closures)
            .map(|closure| closure.gone.clone());
        (checkpoint.version, gone.collect::<Vec<_>>())
    });
    assert_eq!(
        said.collect::<Vec<_>>(),
        [
            (2, vec![]),
            (2, vec![vec![]]),
            (2, vec![vec![]]),
            (3, vec![vec![0]]),
            (2, vec![]),
        ]
    );
}
