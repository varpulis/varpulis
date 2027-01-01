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
            "an absence of the closure's type is asked before the closure takes the event",
            "pattern Alone = Login as l -> all Transfer as t
                -> NOT Transfer where user == t.user within 1h
             stream S = Alone.emit(n: count(t), user: t.user, id: t.id)"
                .to_string(),
            "@1s Login { user: \"x\" }; @2s Transfer { id: 1, user: \"ann\" }; \
             @3s Transfer { id: 2, user: \"bob\" }; @4s Transfer { id: 3, user: \"ann\" }; \
             @7200s Transfer { id: 4, user: \"cid\" }"
                .to_string(),
            vec!["id=2 n=2 user=\"bob\" @3601", "id=3 n=3 user=\"ann\" @3601"],
        ),
        (
            "one that reads no event of the closure ends the run",
            "pattern Small = Login as l -> all Transfer as t
                -> NOT Transfer where amount > 100 within 1h
             stream S = Small.emit(n: count(t), amount: t.amount)"
                .to_string(),
            "@1s Login { user: \"x\" }; @2s Transfer { amount: 10 }; \
             @3s Transfer { amount: 500 }; @4s Transfer { amount: 20 }; \
             @10s Login { user: \"y\" }; @11s Transfer { amount: 30 }; \
             @7200s Transfer { amount: 1 }"
                .to_string(),
            vec!["amount=30 n=1 @3610"],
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
        (
            "past a step that takes the closure's alias again, it is that step's event",
            "pattern Again = A as a -> all B as x -> NOT N where k == x.k -> C as x
                -> D where k == x.k as d within 1h
             stream S = Again.emit(k: x.k, d: d.v)"
                .to_string(),
            "@1s A { v: 0 }; @2s B { k: 1 }; @3s C { k: 2 }; @4s D { k: 1, v: 1 }; \
             @5s D { k: 2, v: 2 }"
                .to_string(),
            vec!["d=2 k=2 @5"],
        ),
        (
            "and for a `.not()`",
            "pattern Again = A as a -> all B as x -> NOT N where k == x.k -> C as x -> D as d
                within 1h
             stream S = Again.not(M where k == x.k).emit(k: x.k, d: d.v)"
                .to_string(),
            "@1s A { v: 0 }; @2s B { k: 1 }; @3s B { k: 3 }; @4s N { k: 3 }; @5s C { k: 2 }; \
             @6s M { k: 1 }; @7s D { k: 9, v: 2 }"
                .to_string(),
            vec!["d=2 k=2 @7"],
        ),
        (
            "either alternative of an `or` is for an event that waits",
            "pattern Either = A as a -> all B as x -> NOT N where k == x.k -> (C as x or D as d)
                within 1h
             stream S = Either.emit(k: x.k)"
                .to_string(),
            "@1s A { v: 0 }; @2s B { k: 1 }; @3s N { k: 1 }; @4s D { k: 8 }; @5s B { k: 2 }; \
             @6s D { k: 9 }"
                .to_string(),
            vec!["k=2 @6"],
        ),
        (
            "the matches of one deadline come in the order their runs started",
            "pattern Kept = Login as l -> all Purchase as p -> Refund where order == p.order
                -> NOT Dispute within 10s
             stream S = Kept.emit(user: l.user, order: p.order)"
                .to_string(),
            format!(
                "@1s Login {{ user: \"bob\" }}; {two_orders}@4s Refund {{ order: \"o2\" }}; \
                 @5s Refund {{ order: \"o1\" }}; {ends}"
            ),
            vec![
                "order=\"o2\" user=\"bob\" @11",
                "order=\"o1\" user=\"bob\" @11",
                "order=\"o2\" user=\"ann\" @11",
                "order=\"o1\" user=\"ann\" @11",
            ],
        ),
        (
            "and so do those of one event",
            "stream S = Login as l -> all Purchase as p -> Refund where order == p.order
                -> Logout
                .within(1h)
                .emit(user: l.user, order: p.order)"
                .to_string(),
            format!(
                "{two_orders}@4s Login {{ user: \"bob\" }}; @5s Refund {{ order: \"o2\" }}; \
                 @6s Purchase {{ order: \"o1\" }}; @7s Refund {{ order: \"o1\" }}; \
                 @8s Logout {{ n: 1 }}"
            ),
            vec![
                "order=\"o2\" user=\"ann\" @8",
                "order=\"o1\" user=\"ann\" @8",
                "order=\"o1\" user=\"bob\" @8",
            ],
        ),
    ] {
        assert_eq!(given(&vpl, &lines), matches, "{what}\n{vpl}");
    }
}

/// Each waits by its time too: that of a field declared `timestamp` or `duration`, a
/// number of milliseconds or a text that writes it, and a duration that a program makes.
#[test]
fn each_event_waits_by_its_time() {
    // Purchases at 8:00 and 9:00 UTC, for 2 s and 1.5 s, and refunds at 8:30 and 9:15.
    let events = "@1s Login { n: 0 }; \
         @2s Purchase { id: 1, at: \"2026-01-01T10:00:00+02:00\", wait: \"2s\", ms: 2000 }; \
         @3s Purchase { id: 2, at: \"2026-01-01T09:00:00Z\", wait: 1500, ms: 1500 }; \
         @4s Refund { id: 8, at: \"2026-01-01T08:30:00Z\", ms: 1500 }; \
         @5s Purchase { id: 3, at: \"2026-01-01T08:00:00Z\", wait: \"2000ms\", ms: 2000 }; \
         @6s Refund { id: 9, at: \"2026-01-01T10:15:00+01:00\", ms: 2000 }; \
         @7s Logout { n: 0 }; @7200s Login { n: 1 }";
    let declared = "event Login:\n    n: int\nevent Logout:\n    n: int\n\
         event Purchase:\n    id: int\n    at: timestamp\n    wait: duration\n    ms: int\n\
         event Refund:\n    id: int\n    at: timestamp\n    ms: float\n";
    // A step gives the refund that each gets, by its date or by what it waits for. The
    // first one ends the closure, and an absence or a `.not()` does not.
    let by_date = ["p=1 r=8 @4", "p=2 r=9 @6"];
    let by_wait = ["p=2 r=8 @4", "p=1 r=9 @6"];
    for (what, asked, matches) in [
        ("a date after another", "at > p.at", by_date),
        ("a number beside a duration", "ms == p.wait", by_wait),
        ("read by the evaluator", "ms + 0 == p.wait", by_wait),
        ("beside a sum", "ms + 1s == p.wait + 1s", by_wait),
        ("a sum of the purchase", "ms == p.wait - 0", by_wait),
    ] {
        let vpl = format!(
            "{declared}stream S = Login as l -> all Purchase as p -> Refund where {asked} as r
                .within(1h).emit(p: p.id, r: r.id)"
        );
        assert_eq!(given(&vpl, events), matches, "{what}\n{vpl}");
    }
    for (what, vpl, matches) in [
        (
            "in a `.where()`",
            "stream S = Login as l -> all Purchase as p -> Refund as r
                .within(1h).where(r.at > p.at).emit(p: p.id, r: r.id)",
            &by_date[..],
        ),
        (
            "which purchases give a match",
            "stream S = Login as l -> all Purchase as p -> Logout
                .within(1h).where(p.wait >= 2s and p.at < @2026-01-01T08:30:00Z).emit(p: p.id)",
            &["p=1 @7", "p=3 @7"],
        ),
        (
            "a duration that the program makes",
            "stream Made = Purchase.select(id: id, wait: 1ms * ms)
             stream S = Login as l -> all Made as p -> Refund where ms == p.wait as r
                .within(1h).emit(p: p.id, r: r.id)",
            &by_wait,
        ),
        (
            "an absence",
            "pattern Unanswered = Login as l -> all Purchase as p
                -> NOT Refund where at < p.at within 1h
             stream S = Unanswered.emit(p: p.id)",
            &["p=1 @3601", "p=3 @3601"],
        ),
        (
            "an absence by a number",
            "pattern Unanswered = Login as l -> all Purchase as p
                -> NOT Refund where ms == p.wait - 500 within 1h
             stream S = Unanswered.emit(p: p.id)",
            &["p=2 @3601", "p=3 @3601"],
        ),
        (
            "a `.not()`",
            "stream S = Login as l -> all Purchase as p -> Logout
                .within(1h).not(Refund where ms < p.wait).emit(p: p.id)",
            &["p=2 @7", "p=3 @7"],
        ),
    ] {
        let vpl = format!("{declared}{vpl}");
        assert_eq!(given(&vpl, events), matches, "{what}\n{vpl}");
    }
}

/// A field that an `==` holds to one time says one thing of all the events of a closure,
/// however each writes it, to a comparison that reads it as that time: an absence, or a
/// `.not()`, ends the run with it.
#[test]
fn a_time_that_an_equality_holds_is_one_for_all_the_events() {
    let events = "@1s Login { limit: \"2s\", wait: \"2000ms\", at: \"2026-01-01\" }; \
         @2s Purchase { id: 1, wait: \"2s\", at: \"2026-01-01T01:00:00+01:00\" }; \
         @3s Purchase { id: 2, wait: 2000, at: \"2026-01-01T00:00:00Z\" }; \
         @4s Refund { ms: 2000, at: 1767225600000 }; \
         @5s Purchase { id: 3, wait: \"2000ms\", at: \"2026-01-01\" }; @6s Logout { n: 0 }";
    for (closure, asked, one) in [
        ("wait == 2s", "ms == p.wait", true),
        ("wait == l.limit", "ms == p.wait", true),
        ("wait == l.limit + 0s", "ms == p.wait", true),
        ("wait == p.wait", "ms == p.wait", true),
        ("at == @2026-01-01", "at == p.at", true),
        ("at == l.at and id < 9", "at <= p.at", true),
        ("at == p.at", "at - p.at == 0", false),
        ("at == p.at", "not (at != p.at or ms == 7)", true),
        ("at == p.at", "@2026-01-01 == p.at", true),
        ("wait >= 2s", "ms == p.wait", false),
        ("wait in [2s]", "ms == p.wait", false),
        ("at >= l.at", "at == p.at", false),
    ] {
        let declared = "event Login:\n    limit: duration\n    wait: duration\n    at: timestamp\n\
             event Purchase:\n    id: int\n    wait: duration\n    at: timestamp\n\
             event Refund:\n    ms: int\n    at: timestamp\nevent Logout:\n    n: int\n";
        let taken = format!("Login as l -> all Purchase where {closure} as p");
        let not = format!(
            "{declared}stream S = {taken} -> Logout
                .within(1h).each().not(Refund where {asked}).emit(p: p.id)"
        );
        let absence = format!(
            "{declared}pattern P = {taken} -> NOT Refund where {asked} -> Logout within 1h
             stream S = P.each().emit(p: p.id)"
        );
        // The run is over, or the purchase that comes after the refund waits on.
        let matches: &[&str] = if one { &[] } else { &["p=3 @6"] };
        for vpl in [not, absence] {
            assert_eq!(given(&vpl, events), matches, "{vpl}");
        }
        // A step takes the refund for the two purchases before it.
        let step = format!(
            "{declared}stream S = {taken} -> Refund where {asked}
                .within(1h).each().emit(p: p.id)"
        );
        assert_eq!(given(&step, events), ["p=1 @4", "p=2 @4"], "{step}");
    }
}

/// What reads such a field as each event wrote it is asked of each: a side that no type
/// declares, a function, an element of a list.
#[test]
fn a_time_read_as_it_was_written_is_each_events_own() {
    let job = "event Job:\n    limit: duration\nevent Step:\n    id: int\n    wait: ";
    let declared = format!("{job}duration\nevent Done:\n    text: str\n    wait: duration\n");
    let by_the_job = format!("{job}any\nevent Done:\n    wait: any\n");
    let undeclared = String::new();
    let events = "@1s Job { limit: \"5s\" }; @2s Step { id: 1, wait: \"5s\" }; \
         @3s Step { id: 2, wait: 5000 }; @4s Done { text: \"5s\", wait: \"5s\" }; \
         @5s Done { text: \"5000\", wait: 5000 }; @7200s Job { limit: 0 }";
    let five = "stream Five = Step.where(wait == 5s)\n";
    for (types, streams, taken, asked) in [
        (
            &by_the_job,
            "",
            "Step where wait == j.limit",
            "wait == s.wait",
        ),
        (&undeclared, "", "Step where wait == 5s", "wait == s.wait"),
        (&undeclared, five, "Five", "wait == s.wait"),
        (&undeclared, five, "Five", "not (wait != s.wait)"),
        (
            &declared,
            "",
            "Step where wait == j.limit",
            "text == to_string(s.wait)",
        ),
        (
            &declared,
            "",
            "Step where wait == 5s",
            "text in [to_string(s.wait)]",
        ),
        (
            &declared,
            five,
            "Five",
            "to_string(wait) in [to_string(s.wait)]",
        ),
    ] {
        let of = |last: &str, ops: &str| {
            format!(
                "{types}{streams}pattern P = Job as j -> all {taken} as s -> {last} within 1h
                 stream S = P.each(){ops}.emit(id: s.id)"
            )
        };
        let step = of(&format!("Done where {asked}"), "");
        assert_eq!(given(&step, events), ["id=1 @4", "id=2 @5"], "{step}");
        // The first `Done` is for the first of the two alone, and so is the second.
        for (last, ops) in [
            (format!("NOT Done where {asked}"), String::new()),
            ("NOT Job".to_string(), format!(".not(Done where {asked})")),
        ] {
            let vpl = of(&last, &ops);
            assert_eq!(given(&vpl, events), Vec::<String>::new(), "{vpl}");
            let first = events.replace("@5s Done { text: \"5000\", wait: 5000 }; ", "");
            assert_eq!(given(&vpl, &first), ["id=2 @3601"], "{vpl}");
        }
    }
}

/// The same beside a time that the program makes, by each name that a match has for it.
#[test]
fn a_time_of_a_match_holds_a_field_by_each_of_its_names() {
    let made = "stream Timed = Job.select(wait: 1s * n)
stream Pair = Timed as t -> Go as g .within(1h)
stream Trio = Pair as q -> Go as h .within(1h)
stream Named = Pair.select(w: t_wait)\n";
    let events = "@1s Job { n: 5 }; @2s Go { n: 1 }; @3s Go { n: 1 }; \
         @4s Step { id: 1, wait: \"5s\" }; @5s Step { id: 2, wait: 5000 }; \
         @6s Done { wait: \"5s\" }; @7s Done { wait: 5000 }";
    for (stream, name) in [
        ("Pair", "t_wait"),
        ("Pair", "t.wait"),
        ("Trio", "q_t_wait"),
        ("Named", "w"),
    ] {
        let vpl = format!(
            "{made}stream S = {stream} as p -> all Step where wait == p.{name} as s
            -> Done where wait == s.wait as d .within(1h) .emit(id: s.id)"
        );
        let mut of_the_steps = given(&vpl, events);
        of_the_steps.retain(|result| result.starts_with("id="));
        assert_eq!(of_the_steps, ["id=1 @6", "id=2 @7"], "{vpl}");
    }
}

/// A field whose events write numbers alone holds one value, whatever its type says: the
/// same matches come where it is declared a date, a number or nothing.
#[test]
fn the_type_of_a_number_moves_no_match() {
    let events = "@1s Start { pid: 7, at: 1000 }; @2s Open { pid: 7, at: 1000, id: 1 }; \
         @3s Open { pid: 7, at: 1000, id: 2 }; @4s End { pid: 7, at: 1000 }; \
         @5s Open { pid: 7, at: 1000, id: 3 }; @6s Close { pid: 7, at: 1000 }";
    let held = "Start as s -> all Open where pid == s.pid and at == s.at as o";
    let theirs = "pid == o.pid and at == o.at";
    for (vpl, matches) in [
        (
            format!("{held} -> End where {theirs}"),
            &["id=1 @4", "id=2 @4"][..],
        ),
        (format!("{held} -> NOT End where {theirs} -> Close"), &[]),
        (
            format!("{held} -> NOT End where pid == o.pid -> Close where {theirs}"),
            &[],
        ),
        (
            format!("{held} -> Close"),
            &["id=1 @6", "id=2 @6", "id=3 @6"],
        ),
    ] {
        for ty in ["", "int", "duration", "timestamp"] {
            let types = ["Start", "Open", "End", "Close"]
                .map(|name| format!("event {name}:\n    pid: int\n    at: {ty}\n"));
            let types = if ty.is_empty() {
                String::new()
            } else {
                types.concat()
            };
            let vpl =
                format!("{types}pattern P = {vpl} within 1h\nstream S = P.each().emit(id: o.id)");
            assert_eq!(given(&vpl, events), matches, "{vpl}");
        }
    }
}

/// What the program makes no time of holds one value, through a function, an `.emit as`
/// and a `.process()` too: an absence ends the run. A field that may hold one is asked of
/// each event.
#[test]
fn a_field_that_no_time_comes_into_holds_one_value() {
    let given_by = "
event Login:
    user: str
event Fail:
    user: str
    n: int
event Ok:
    user: str
event Named:
    user: str
    n: int
fn plain(user: str):
    return lower(trim(user))
fn named(user: str, n: int):
    emit Told(user: plain(user), n: n)
fn later(at: timestamp):
    return at + 5m
fn slow(wait: duration, user: str, n: int):
    var given = user
    if n > 9:
        given := wait
    emit Slowed(user: given, n: n)
stream Plain = Fail.emit(user: plain(user), n: n, due: later(@2026-01-01))
stream Typed = Fail.emit as Named(user: plain(user), n: n)
stream Telling = Fail.process(named(user, n))
stream Rich = Plain.where(n > 0).emit(user: user, n: n + 0)
";
    let due = "stream Due = Fail.emit(user: if n > 9 then later(@2026-01-01) else user, n: n)\n";
    let slowing = "stream Slowing = Fail.process(slow(5s, user, n))\n";
    let lines = "@1s Login { user: \"a\", n: 1 }; @2s Fail { user: \"a\", n: 2 }; \
         @3s Ok { user: \"a\", n: 2 }; @4s Fail { user: \"a\", n: 3 }; @7200s Fail { user: \"z\" }";
    for (stream, closure, one) in [
        ("", "Fail", true),
        ("", "Plain", true),
        ("", "Named", true),
        ("", "Told", true),
        ("", "Rich", true),
        (due, "Fail", true),
        (due, "Due", false),
        (slowing, "Slowed", false),
    ] {
        let vpl = format!(
            "{given_by}{stream}pattern P = Login as l -> all {closure} where user == l.user as f
    -> NOT Ok where user == f.user within 1h
stream S = P.each().emit(of: f.n)"
        );
        let mut of_the_pattern = given(&vpl, lines);
        of_the_pattern.retain(|result| result.starts_with("of="));
        let matches: &[&str] = if one { &[] } else { &["of=3 @3601"] };
        assert_eq!(of_the_pattern, matches, "{vpl}");
    }
}

/// What a step, an absence or a `.not()` leaves to the events that wait on, and which of
/// the closure's events a part that reads one alone reads then.
#[test]
fn those_that_wait_on_are_asked_as_the_run_was() {
    let two = "@1s A { n: 0 }; @2s B { n: 1, k: 1 }; @3s B { n: 2, k: 2 }; ";
    let four = "@1s A { n: 0 }; @2s B { n: 1, k: 1 }; @3s B { n: 2, k: 2 }; \
         @4s B { n: 3, k: 3 }; @5s B { n: 4, k: 4 }; ";
    let either = "all B as b -> (C where k == b.k as c or D as d)";
    let not_theirs = ".not(M where k == b.k)";
    let apart = "all B as b -> NOT X where k == b.k -> C where k == b.k as c";
    let held = "all B as b -> NOT D where k == b.k -> (C as c and D where v == c.v as d)";
    let rising = "all B where v > b.v as b -> D where v > 0 as d";
    let each_not_theirs = ".each().not(M where k == b.k)";
    let late = "@1s A { n: 0 }; @2s B { n: 1, k: 1 }; @4s B { n: 2, k: 1 }; @3s X { k: 1 }; \
         @5s C { k: 1 }";
    for (what, pattern, operators, lines, matches) in [
        (
            "an operand of an `or` reads the last event",
            either,
            "",
            format!("{two}@4s C {{ k: 1 }}; @5s C {{ k: 2 }}"),
            &["b=1 n=1 @5", "b=2 n=2 @5"][..],
        ),
        (
            "the last of those that wait",
            either,
            not_theirs,
            format!("{two}@4s M {{ k: 2 }}; @5s C {{ k: 2 }}; @6s C {{ k: 1 }}"),
            &["b=1 n=1 @6"],
        ),
        (
            "of those that a step took",
            "all B as b -> C where k == b.k as c -> (D where k == b.k as d or E as e)",
            "",
            format!(
                "{two}@4s C {{ k: 1 }}; @5s D {{ k: 2 }}; @6s D {{ k: 1 }}; @7s C {{ k: 2 }}; \
                 @8s D {{ k: 2 }}"
            ),
            &["b=1 n=1 @6", "b=2 n=2 @8"],
        ),
        (
            "of those that a `.not()` leaves past a step",
            "all B as b -> C as c -> (D where k == b.k as d or E as e)",
            not_theirs,
            format!("{two}@4s C {{ k: 0 }}; @5s M {{ k: 2 }}; @6s D {{ k: 2 }}; @7s D {{ k: 1 }}"),
            &["b=1 n=1 @7"],
        ),
        (
            "a late event forbids those before it, of those that wait on past a step",
            apart,
            "",
            format!(
                "{two}@6s B {{ n: 3, k: 3 }}; @7s C {{ k: 1 }}; @4s X {{ k: 2 }}; \
                 @8s C {{ k: 2 }}; @9s C {{ k: 3 }}"
            ),
            &["b=1 n=1 @7", "b=3 n=3 @9"],
        ),
        (
            "an event that the step takes for one, and that an absence forbids to all, ends the run",
            "all B as b -> NOT X where k == b.k -> NOT X where v > 5 -> X where n == b.n as x",
            "",
            format!(
                "{two}@4s B {{ n: 3, k: 3 }}; @5s X {{ n: 2, k: 1, v: 9 }}; \
                 @6s X {{ n: 3, k: 0, v: 1 }}"
            ),
            &["b=2 n=2 @5"],
        ),
        (
            "no step takes an event while none waits",
            "all B as b -> C as c",
            not_theirs,
            "@1s A { n: 0 }; @2s B { n: 1, k: 1 }; @3s M { k: 1 }; @4s C { k: 0 }; \
             @5s B { n: 2, k: 2 }; @6s C { k: 0 }"
                .to_string(),
            &["b=2 n=2 @6"],
        ),
        (
            "those that wait no more are in the matches of the others",
            "all B as b -> C as c",
            not_theirs,
            format!("{four}@6s M {{ k: 1 }}; @7s M {{ k: 3 }}; @8s C {{ k: 0 }}"),
            &["b=2 n=2 @8", "b=4 n=4 @8"],
        ),
        (
            "the closure compares its events with the last that it took, whichever wait",
            rising,
            each_not_theirs,
            "@1s A { n: 0 }; @2s B { n: 1, k: 1, v: 1 }; @3s B { n: 2, k: 2, v: 5 }; \
             @4s M { k: 2 }; @5s D { v: 0 }; @6s B { n: 3, k: 3, v: 3 }; \
             @7s B { n: 4, k: 4, v: 6 }; @8s D { v: 1 }"
                .to_string(),
            &["b=1 n=1 @8", "b=4 n=3 @8"],
        ),
        (
            "and when those that wait are asked again",
            rising,
            ".each().not(M where k + 0 == b.k)",
            "@1s A { n: 0 }; @2s B { n: 1, k: 1, v: 1 }; @3s B { n: 2, k: 2, v: 5 }; \
             @4s M { k: 2 }; @5s M { k: 9 }; @6s B { n: 3, k: 3, v: 3 }; \
             @7s B { n: 4, k: 4, v: 6 }; @8s D { v: 1 }"
                .to_string(),
            &["b=1 n=1 @8", "b=4 n=3 @8"],
        ),
        (
            "an absence is asked of those that wait on",
            apart,
            "",
            format!("{four}@6s C {{ k: 1 }}; @7s X {{ k: 2 }}; @8s C {{ k: 2 }}; @9s C {{ k: 3 }}"),
            &["b=1 n=1 @6", "b=3 n=3 @9"],
        ),
        (
            "one that reads none of the events ends the wait of them all",
            "all B as b -> NOT C where v > 100 -> C where k == b.k as c",
            "",
            format!("{two}@4s C {{ k: 1, v: 200 }}; @5s C {{ k: 2, v: 0 }}"),
            &["b=1 n=1 @4"],
        ),
        (
            "an event that both name is the step's, then the absence's for the others",
            "all B as b -> NOT C where v < b.v -> C where k == b.k as c",
            "",
            "@1s A { n: 0 }; @2s B { n: 1, k: 1, v: 5 }; @3s B { n: 2, k: 2, v: 0 }; \
             @4s B { n: 3, k: 3, v: 5 }; @5s C { k: 1, v: 3 }; @6s C { k: 3, v: 9 }; \
             @7s C { k: 2, v: 9 }"
                .to_string(),
            &["b=1 n=1 @5", "b=2 n=2 @7"],
        ),
        (
            "an absence ends with the first event of an `and`, one that waits for the other",
            "all B as b -> NOT N where k == b.k -> (C as c and D where v == c.v as d)",
            "",
            format!("{two}@4s D {{ v: 1 }}; @5s N {{ k: 2 }}; @6s C {{ v: 1 }}"),
            &["b=1 n=1 @6", "b=2 n=2 @6"],
        ),
        (
            "and not with one that came after what it forbids",
            "all B as b -> NOT N where k == b.k -> (C as c and D where v == c.v as d)",
            "",
            format!("{two}@4s D {{ v: 1 }}; @5s N {{ k: 1 }}; @6s D {{ v: 2 }}; @7s C {{ v: 2 }}"),
            &["b=2 n=2 @7"],
        ),
        (
            "with the very event that it forbids",
            held,
            "",
            format!("{two}@4s D {{ k: 2, v: 1 }}; @5s D {{ k: 9, v: 2 }}; @6s C {{ v: 1 }}"),
            &["b=1 n=1 @6", "b=2 n=2 @6"],
        ),
        (
            "and not with a later one",
            held,
            "",
            format!("{two}@4s D {{ k: 2, v: 1 }}; @5s D {{ k: 9, v: 2 }}; @6s C {{ v: 2 }}"),
            &["b=1 n=1 @6"],
        ),
        (
            "an absence that comes late is for the events before it",
            apart,
            "",
            late.to_string(),
            &["b=2 n=2 @5"],
        ),
        (
            "and so is a `.not()`",
            "all B as b -> C where k == b.k as c",
            ".not(X where k == b.k)",
            late.to_string(),
            &["b=2 n=2 @5"],
        ),
    ] {
        let vpl = format!(
            "pattern P = A as a -> {pattern} within 1h
             stream S = P{operators}.emit(b: b.n, n: count(b))"
        );
        let lines = format!("{lines}; @7200s A {{ n: 9 }}");
        assert_eq!(given(&vpl, &lines), matches, "{what}\n{vpl}");
    }
}

/// The parts of a `.where()` go where they are judged one by one, whatever form each
/// is written in, whatever stands beside it, and in whatever order.
#[test]
fn a_condition_is_judged_alike_in_every_form_and_order() {
    let lines = "@1s Login { user: \"ann\" }; @2s Transfer { user: \"ann\", amount: 5000 }; \
         @3s Transfer { user: \"bob\", amount: 50 }; @4s Logout { user: \"bob\" }; \
         @5s Transfer { user: \"bob\", amount: 7000 }; @6s Logout { user: \"ann\" }; \
         @7s Logout { user: \"bob\" }";
    for (large, own) in [
        ("t.amount > 1000", "o.user == t.user"),
        ("1000 < t_amount", "t_user == o_user"),
        ("large(t.amount)", "same(o.user, t.user)"),
        ("[t.amount][0] > 1000", "{u: o.user}.u == {u: t.user}.u"),
        (
            "(if t.amount > 1000 then true else false)",
            "not (o.user != t.user)",
        ),
    ] {
        for wheres in [
            format!(".where({large} and {own})"),
            format!(".where({own} and {large})"),
            format!(".where({large}).where({own})"),
            format!(".where({own}).where({large})"),
            format!(".where(count(t) > 0 and {own}).where({large} and count(l) == 1)"),
        ] {
            let vpl = format!(
                "fn large(x: int) -> bool:
                    x > 1000
                fn same(a: str, b: str) -> bool:
                    a == b
                stream S = Login as l -> all Transfer as t -> Logout as o
                    .within(1h)
                    {wheres}
                    .emit(user: o.user, amount: t.amount, n: count(t))"
            );
            let vpl = vpl.replace("\n                ", "\n");
            assert_eq!(
                given(&vpl, lines),
                [
                    "amount=5000 n=1 user=\"ann\" @6",
                    "amount=7000 n=3 user=\"bob\" @7",
                ],
                "{vpl}"
            );
        }
    }
}

/// Under `.subsets()` a field that an `==` holds to one time is one in all the subsets for a
/// comparison that reads the time. One that reads what each event wrote takes that of the last,
/// and `check` says so (W039).
#[test]
fn a_subset_whose_events_write_one_time() {
    let program =
        "stream S = Go as g -> all Step where wait == 5s as s -> Done where wait == s.wait as d
            .within(1h) .subsets() .emit(n: count(s))";
    let declared = "event Step:\n    wait: duration\nevent Done:\n    wait: duration\n\
                    event Go:\n    n: int\n";
    let lines = "@1s Go { n: 1 }; @2s Step { wait: 5000 }; @3s Step { wait: \"5s\" }; \
         @4s Done { wait: 5000 }";
    for (declared, subsets, warned) in [(declared, 3, false), ("", 0, true)] {
        let vpl = format!("{declared}{program}");
        assert_eq!(given(&vpl, lines).len(), subsets, "{vpl}");
        let warnings = compile(&vpl).warnings().join("\n");
        let says = "reads `s.wait` as the last event of the closure `s` writes it";
        assert_eq!(
            warnings.contains("W039") && warnings.contains(says),
            warned,
            "{warnings}"
        );
    }
}

/// Under `.subsets()` a match has any of the events of a closure: what follows the
/// closure and reads its event is refused, and each writing that the hint names loads.
/// So are two closures under one alias.
#[test]
fn what_has_two_meanings_is_refused() {
    let start = "Login as l -> all Transfer as t ->";
    let end = "within 1h stream S = P";
    let subset = "under `.subsets()` a match has any of the events of the closure `t`";
    for (vpl, code, says) in [
        (
            format!("pattern P = {start} Logout where user == t.user as o {end}.subsets()"),
            "E056",
            format!("the `where` of `Logout` reads `t.user`, and {subset}"),
        ),
        (
            format!("pattern P = {start} NOT Logout where user == t.user {end}.subsets()"),
            "E056",
            format!("the `where` of `NOT Logout` reads `t.user`, and {subset}"),
        ),
        (
            format!(
                "pattern P = {start} Logout as o {end}.subsets()
                    .not(Refund where l.user == user or not (t.user != user))"
            ),
            "E056",
            format!("the `where` of `.not(Refund)` reads `t.user`, and {subset}"),
        ),
        (
            "pattern P = all A as a -> all B where k == a.k as a -> C as c within 1h
             stream S = P"
                .to_string(),
            "E057",
            "`a` names two closures, 'all A' and 'all B'".to_string(),
        ),
    ] {
        let refused = Program::compile(&vpl).err().map(|e| e.to_string());
        let refused = refused.unwrap_or_else(|| panic!("loads\n{vpl}"));
        for says in [code, &says] {
            assert!(refused.contains(says), "{says}\n{vpl}\n{refused}");
        }
        for mode in [".each()", ".longest()"] {
            if code == "E056" {
                compile(&vpl.replace(".subsets()", mode));
            }
        }
    }
    // A field that has one value in all the events of the closure has one in a subset, by
    // the type of the event too.
    for (closure, ops) in [
        ("Transfer where user == l.user", ""),
        ("Transfer", ".partition_by(user)"),
        ("Some where Transfer.user == l.user", ""),
        ("Some where l.user == Transfer.user and k > 0", ""),
    ] {
        let vpl = format!(
            "stream Some = Transfer.where(k > 0)
            stream S = Login as l -> all {closure} as t -> Logout where user == t.user as o
                .within(1h) {ops} .subsets() .emit(n: count(t), last: t.k)"
        );
        let lines = "@1s Login { user: \"x\" }; @2s Transfer { user: \"x\", k: 1 }; \
             @3s Transfer { user: \"x\", k: 2 }; @4s Logout { user: \"x\" }";
        let mut subsets = given(&vpl, lines);
        subsets.sort();
        assert_eq!(
            subsets,
            ["last=1 n=1 @4", "last=2 n=1 @4", "last=2 n=2 @4"],
            "{vpl}"
        );
    }
    // The first transfer, the second, and both.
    let vpl = "stream S = Login as l -> all Transfer as t -> Logout as o
        .within(1h).subsets().where(o.user == t.user).emit(n: count(t))";
    let lines = "@1s Login { user: \"x\" }; @2s Transfer { user: \"ann\" }; \
         @3s Transfer { user: \"bob\" }; @4s Logout { user: \"bob\" }";
    assert_eq!(given(vpl, lines), ["n=1 @4", "n=2 @4"]);
}

/// A `.not()` is each event's own in whatever form its condition holds. One that fits
/// whatever the closure takes ends the run, with the purchases to come: it comes
/// between their start and their end.
#[test]
fn a_not_ends_a_run_when_it_fits_whatever_the_closure_takes() {
    let shipped = |condition: &str, lines: &str| {
        let vpl = format!(
            "stream Paid = Login as l -> all Purchase as p -> Shipped
                .within(1h)
                .not(Cancel where {condition})
                .emit(order: p.order)"
        );
        given(&vpl, lines)
    };
    let bought = "@1s Login { user: \"u\" }; @2s Purchase { order: 1, amount: 5, vip: false }; \
         @3s Purchase { order: 2, amount: 6, vip: true }; ";
    let vips = bought.replace("false", "true");
    let ends = "@5s Purchase { order: 3, amount: 7, vip: true }; @6s Shipped { n: 1 }";
    for condition in [
        "not p.vip",
        "p.order is null or order == p.order",
        "order == p.order ?? order",
        "not (amount < p.amount)",
        "not (order != p.order)",
    ] {
        let of_none = format!("{vips}@4s Cancel {{ order: 9, amount: 1 }}; {ends}");
        let orders = ["order=1 @6", "order=2 @6", "order=3 @6"];
        assert_eq!(shipped(condition, &of_none), orders, "{condition}");
        let of_the_first = format!("{bought}@4s Cancel {{ order: 1, amount: 5 }}; {ends}");
        assert_eq!(
            shipped(condition, &of_the_first),
            orders[1..],
            "{condition}"
        );
    }
    for (condition, cancel) in [
        ("kind == \"all\" or order == p.order", "kind: \"all\""),
        ("not (amount < p.amount)", "order: 1"),
    ] {
        let lines = format!("{bought}@4s Cancel {{ {cancel} }}; {ends}");
        assert_eq!(
            shipped(condition, &lines),
            Vec::<String>::new(),
            "{condition}"
        );
    }
}

/// Under `.each()` a closure that ends the pattern gives a match as each of its events
/// comes. None waits, so a `.not()` that reads the event ends the run only where it fits
/// whatever the closure takes, or where the events have one value in the field it reads.
#[test]
fn a_not_on_a_closure_that_ends_the_pattern_leaves_the_events_to_come() {
    let bought = |own: &str, ops: &str, refund: &str| {
        let vpl = format!(
            "stream Paid = Login as l -> all Purchase {own} as p
                .within(1h) {ops} .emit(order: p.order)"
        );
        let lines = format!(
            "@1s Login {{ user: \"u\" }}; @2s Purchase {{ user: \"u\", order: 1 }}; \
             @3s Purchase {{ user: \"u\", order: 2 }}; @4s Refund {{ {refund} }}; \
             @5s Purchase {{ user: \"u\", order: 3 }}; @7200s Login {{ user: \"z\" }}"
        );
        given(&vpl, &lines)
    };
    let (first, all) = (
        ["order=1 @2", "order=2 @3"],
        ["order=1 @2", "order=2 @3", "order=3 @5"],
    );
    let by_order = ".not(Refund where order == p.order)";
    for order in 1..=3 {
        assert_eq!(bought("", by_order, &format!("order: {order}")), all);
    }
    let not_the_same = ".not(Refund where not (order != p.order))";
    assert_eq!(bought("", not_the_same, "order: 2"), all);
    let by_key = &format!(".partition_by(user) {by_order}");
    assert_eq!(bought("", by_key, "user: \"u\", order: 2"), all);
    // What reads nothing of the event, or fits whatever it is, ends the run.
    let kind = ".not(Refund where kind == \"all\" or order == p.order)";
    for (own, ops, refund) in [
        ("", ".not(Refund)", "order: 2"),
        ("", ".not(Refund where user == l.user)", "user: \"u\""),
        ("", kind, "kind: \"all\", order: 9"),
        (
            "where user == l.user",
            ".not(Refund where user == p.user)",
            "user: \"u\"",
        ),
    ] {
        assert_eq!(bought(own, ops, refund), first, "{ops}");
    }
    assert_eq!(bought("", kind, "kind: \"one\", order: 2"), all);
    // One without an order says nothing, and counts once.
    let vpl = "stream Paid = Login as l -> all Purchase as p
        .within(1h).not(Refund where order == p.order).emit(order: p.order)";
    let mut program = compile(vpl);
    let lines = "@1s Login { n: 1 }; @1s Login { n: 2 }; @2s Purchase { order: 1 }; \
         @3s Refund { n: 1 }; @4s Purchase { order: 2 }";
    let fed = |event| program.feed(event).unwrap().len();
    assert_eq!(events(lines).into_iter().map(fed).sum::<usize>(), 4);
    assert_eq!(program.losses().filters_without_value, 1);
    // The events of one match are given together: the last says for them all.
    let together = &format!(".longest() {by_order}");
    assert_eq!(bought("", together, "order: 2"), Vec::<String>::new());
    assert_eq!(bought("", together, "order: 1"), ["order=3 @3601"]);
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
    // An absence that says one thing of all the events ends the run, the closure with it,
    // in whatever form it is written. One that does not is each event's own.
    let lines = "@1s Login { user: \"a\" }; @2s Fail { user: \"a\" }; @3s Ok { user: \"a\" }; \
         @4s Fail { user: \"a\" }; @7200s Fail { user: \"z\" }";
    let alone = |own: &str, condition: &str| {
        format!(
            "pattern P = Login as l -> all Fail {own} as f -> NOT Ok where {condition} within 1h
            stream S = P.emit(n: count(f))"
        )
    };
    let one_user = "where user == l.user";
    for condition in ["user == l.user", "user == f.user", "not (user != f.user)"] {
        let vpl = alone(one_user, condition);
        assert_eq!(given(&vpl, lines), Vec::<String>::new(), "{vpl}");
        assert_eq!(open_runs(&vpl, lines), [1, 1, 0, 0, 0], "{vpl}");
    }
    let vpl = alone("", "user == f.user");
    assert_eq!(given(&vpl, lines), ["n=2 @3601"]);
    // `7` and `7.0` are one value, and one key.
    let lines = "@1s Login { code: 7 }; @2s Fail { code: 7.0 }; @3s Ok { code: 7 }; \
         @4s Fail { code: 7 }; @7200s Fail { code: 8 }";
    for (own, key) in [("where code == l.code", ""), ("", "partition by code")] {
        let vpl = format!(
            "pattern P = Login as l -> all Fail {own} as f -> NOT Ok where code == f.code
                within 1h {key}
             stream S = P.emit(n: count(f))"
        );
        assert_eq!(given(&vpl, lines), Vec::<String>::new(), "{vpl}");
        assert_eq!(open_runs(&vpl, lines), [1, 1, 0, 0, 0], "{vpl}");
    }
    // What gives a field one value is an `==`, joined to the rest by `and`, with a
    // constant, with a value of an earlier step or with itself in the event before: in
    // the closure's own `where`, or in the filter of a stream that it reads through.
    let lines = "@1s Login { user: \"a\", n: 1 }; @2s Fail { user: \"a\", n: 2 }; \
         @3s Ok { user: \"a\", n: 2 }; @4s Fail { user: \"a\", n: 2 }; @7200s Fail { user: \"z\" }";
    let streams = "stream Admin = Fail.where(user == \"a\")
        stream Named = Fail as x .where(\"a\" == x.user)
        stream Some = Fail.where(n > 0)
        stream Again = Admin.where(n > 0)";
    let watched = |closure: &str, absence: &str| {
        let vpl = format!(
            "{streams}
            pattern P = Login as l -> all {closure} as f -> NOT Ok where {absence} within 1h
            stream S = P.each().emit(n: count(f))"
        );
        given(&vpl, lines)
    };
    let user = "user == f.user";
    for (closure, absence) in [
        ("Fail where user == \"a\"", user),
        ("Fail where \"a\" == user", user),
        ("Fail where l.user == user and n > 0", user),
        ("Fail where user == f.user", user),
        ("Fail where n == l.n + 1", "n == f.n"),
        ("Admin", user),
        ("Named", user),
        ("Again", user),
        ("Admin where n > 0", "not (user != f.user)"),
        // By the type of the event, which another step may take under another name.
        ("Some where Fail.user == \"a\"", user),
        ("Some where l.user == Fail.user and n > 0", user),
        ("Some where Fail.user == f.user", user),
        ("Some where Fail.n == l.n + 1", "Ok.n == f.n"),
    ] {
        assert!(watched(closure, absence).is_empty(), "{closure}, {absence}");
    }
    // A `.not()` too: the closure goes on after the `Ok` only where each is asked.
    let done = lines.replace("@7200s Fail { user: \"z\" }", "@5s Done { n: 1 }");
    for (closure, wanted) in [("Admin", &[][..]), ("Again", &[]), ("Fail", &["n=2 @5"])] {
        let vpl = format!(
            "{streams}
            stream S = Login as l -> all {closure} as f -> Done
                .within(1h).not(Ok where {user}) .emit(n: count(f))"
        );
        assert_eq!(given(&vpl, &done), wanted, "{closure}");
    }
    // Another form asks each: the second is after the `Ok` of the first.
    for closure in [
        "Fail",
        "Again where n > 1 or user == \"a\"",
        "Fail where user in [\"a\"]",
        "Fail where not (user != l.user)",
        "Fail where n > 0 or user == l.user",
        "Fail where l.user == \"a\"",
        "Some where Fail.user in [\"a\"]",
        "Some where n > 0 or Fail.user == l.user",
    ] {
        let tied = closure.starts_with("Again");
        let wanted: &[&str] = if tied { &[] } else { &["n=2 @3601"] };
        assert_eq!(watched(closure, user), wanted, "{closure}");
    }
    // So does an `==` with a value that the event before gives anew.
    let next =
        "pattern P = A as a -> all B where k == b.k + 1 as b -> NOT X where k == b.k -> C as c
            within 1h
        stream S = P.each().emit(k: b.k)";
    let one_by_one = "@1s A { k: 0 }; @2s B { k: 1 }; @3s B { k: 2 }; @4s B { k: 3 }; \
         @5s X { k: 2 }; @6s C { k: 0 }";
    assert_eq!(given(next, one_by_one), ["k=1 @6", "k=3 @6"]);
    // Two events that wait for theirs are two runs from the first answer on.
    let own = "stream S = Login as l -> all Fail as f -> Ok where user == f.user as ok
        .within(1h) .emit(user: ok.user)";
    let lines = "@1s Login { user: \"x\" }; @2s Fail { user: \"a\" }; @3s Fail { user: \"b\" }; \
         @4s Ok { user: \"c\" }; @5s Ok { user: \"b\" }; @6s Ok { user: \"a\" }";
    assert_eq!(open_runs(own, lines), [1, 1, 1, 1, 1, 0]);
    // A run is over once none of its events waits and the closure takes no more.
    for (after, operators, lines, runs) in [
        (
            "NOT X where k == b.k -> C where k == b.k as c",
            "",
            "@4s X { k: 9 }; @5s C { k: 1 }; @6s X { k: 2 }",
            [1, 1, 1, 1, 1, 0],
        ),
        (
            "NOT X where k == b.k -> C where k == b.k as c",
            "",
            "@4s X { k: 9 }; @5s C { k: 2 }; @2s X { k: 1 }",
            [1, 1, 1, 1, 1, 0],
        ),
        (
            "C where k == b.k as c",
            ".not(X where k == b.k)",
            "@4s X { k: 9 }; @5s C { k: 1 }; @6s X { k: 2 }",
            [1, 1, 1, 1, 1, 0],
        ),
        (
            "NOT C where v < b.k -> C where k == b.k as c",
            "",
            "@4s C { k: 9, v: 9 }; @5s C { k: 1, v: 1 }; @6s C { k: 2, v: 9 }",
            [1, 1, 1, 1, 0, 0],
        ),
    ] {
        let vpl = format!(
            "pattern P = A as a -> all B as b -> {after} within 1h
             stream S = P{operators}.emit(k: b.k)"
        );
        let lines = format!("@1s A {{ k: 0 }}; @2s B {{ k: 1 }}; @3s B {{ k: 2 }}; {lines}");
        assert_eq!(open_runs(&vpl, &lines), runs, "{lines}\n{vpl}");
    }
    // An event that comes late for the step after the closure is taken when it fits one that
    // waits. Where that step stays hidden, for the pattern reads another `B` past it, it counts.
    for (fits, then, hidden) in [
        ("k == b.k", "", false),
        ("k + 0 == b.k", "", false),
        ("k == b.k", " -> B as d", true),
        ("k + 0 == b.k", " -> B as d", true),
    ] {
        let vpl = format!(
            "stream S = A as a -> all B as b -> C where {fits} as c{then}
                .within(1h).not(M where k == b.k).emit(k: b.k)"
        );
        for (k, waits) in [(1, true), (2, false), (9, false)] {
            let lines = format!(
                "@1s A {{ k: 0 }}; @2s B {{ k: 1 }}; @3s B {{ k: 2 }}; @5s B {{ k: 3 }}; \
                 @6s M {{ k: 2 }}; @4s C {{ k: {k} }}"
            );
            let wanted: &[&str] = if waits && !hidden { &["k=1 @4"] } else { &[] };
            assert_eq!(given(&vpl, &lines), wanted, "{fits}{then}, {k}");
            let mut program = compile(&vpl);
            for event in events(&lines) {
                program.feed(event).unwrap();
            }
            let late = program.losses().sequence_steps_out_of_order;
            assert_eq!(late, u64::from(waits && hidden), "{fits}{then}, {k}");
        }
    }
}

/// A closure goes on past the twenty events that it lists. While each of those waits,
/// an operand reads the last that it took.
#[test]
fn a_closure_goes_on_past_the_events_that_it_lists() {
    let taken: Vec<String> = (1..=25)
        .map(|k| format!("@{}s B {{ k: {k}, u: 7 }}", k + 1))
        .collect();
    let taken = format!("@1s A {{ k: 0, u: 7 }}; {}", taken.join("; "));
    let both = "pattern Both = A as a -> all B as b -> (C where k == b.k as c and D as d) within 1h
        stream S = Both.not(M where k == b.k).emit(k: b.k, c: c.k)";
    let lines = format!("{taken}; @30s C {{ k: 20 }}; @31s C {{ k: 25 }}; @32s D {{ k: 0 }}");
    let of_each: Vec<String> = (1..=20).map(|k| format!("c=25 k={k} @32")).collect();
    assert_eq!(given(both, &lines), of_each);
    // Past them an event waits for nothing: the program counts it where each is asked.
    let lines = format!("{taken}; @30s C {{ k: 25, u: 7 }}; @31s C {{ k: 3, u: 7 }}");
    let one = |own: &str, step: &str, ops: &str| {
        format!(
            "stream S = A as a -> all B {own} as b -> C {step} as c
                .within(1h) {ops} .emit(k: b.k, c: c.k)"
        )
    };
    let by_k = "where k == b.k";
    for (vpl, of_the_25th, of_the_3rd, unasked) in [
        (one("", by_k, ""), 0, 1, 5),
        (one("", "", ".where(b.k > 0)"), 20, 0, 5),
        (one("", "", ".not(M where k == b.k)"), 20, 0, 5),
        (one("", "", ""), 20, 0, 0),
        (one("", "where k == a.k + 25", ""), 20, 0, 0),
        // A field that an `==` holds to one value is asked once.
        (one("where u == a.u", "where u == b.u", ""), 20, 0, 0),
        (one("", "where u == b.u", ""), 20, 0, 5),
        (one("", by_k, ".longest()"), 1, 0, 0),
    ] {
        let mut program = compile(&vpl);
        let mut of = [0, 0];
        for event in events(&lines) {
            let of_the_third = event.data.get("k").is_some_and(|k| k.as_int() == Some(3));
            of[usize::from(of_the_third)] += program.feed(event).unwrap().len();
        }
        assert_eq!(of, [of_the_25th, of_the_3rd], "{vpl}");
        assert_eq!(program.losses().closure_events_unasked, unasked, "{vpl}");
    }
    // Put back under `.longest()`, a closure that goes on has its last event asked, past
    // its list too.
    let forbidden = ".not(M where k == b.k)";
    let mut before = compile(&one("", by_k, forbidden));
    for event in events(&format!("{taken}; @30s M {{ k: 3 }}")) {
        before.feed(event).unwrap();
    }
    let longest = one("", by_k, &format!(".longest(){forbidden}"));
    let mut after = restarted(&before, &longest);
    let later = "@31s B { k: 26 }; @32s C { k: 20 }; @33s C { k: 26 }";
    let given = events(later).into_iter().map(|event| after.feed(event));
    let given: Vec<String> = given.flat_map(|results| shown(&results.unwrap())).collect();
    assert_eq!(given, ["c=26 k=26 @33"]);
}

/// Past its list a closure knows the last event that it took, and after a restart too, where
/// some of those listed wait no more: a step read late that comes before it finds the closure
/// as it was then.
#[test]
fn a_step_read_late_finds_a_closure_put_back_past_its_list() {
    let taken = |k: u32| format!("@{}s B {{ k: {k} }}", 2 * k);
    let taken: Vec<String> = (1..=21).map(taken).collect();
    let lines = format!("@1s A {{ k: 0 }}; {}", taken.join("; "));
    let given = |step: &str, ops: &str, late: &str| {
        let vpl = format!(
            "stream S = A as a -> all B as b -> C {step} as c
                .within(1h) {ops} .emit(k: b.k)"
        );
        given(&vpl, &format!("{lines}; {late}"))
    };
    let all_but = |gone: u32| -> Vec<String> {
        let wait = (1..=20).filter(|k| *k != gone);
        wait.map(|k| format!("k={k} @41")).collect()
    };
    let late = "@41s C { k: 5 }";
    assert_eq!(given("", ".where(b.k != 3)", late), all_but(3));
    let forbidden = ".not(M where k == b.k)";
    let after_an_m = format!("@42s M {{ k: 2 }}; {late}");
    assert_eq!(given("", forbidden, &after_an_m), all_but(2));
    assert_eq!(
        given("where k == b.k", ".where(b.k != 3)", late),
        ["k=5 @41"]
    );
}

/// A program can change between a snapshot and its restore ([`Program::restore`]). An
/// event that waits no more gives no match under the new one, whatever it asks and
/// whatever its mode. The others go on by its rules.
#[test]
fn a_program_that_changed_goes_on_for_the_events_that_wait() {
    #[derive(Clone, Copy, PartialEq)]
    enum Gives {
        Each,
        /// The next event is for those that it fits, and for no other.
        EachStrict,
        Longest,
        Subsets,
    }
    let input = events(
        "@1s Login { user: \"u\" }; @2s Purchase { order: 1, user: \"u\" }; \
         @3s Purchase { order: 2, user: \"u\" }; @4s Purchase { order: 3, user: \"w\" }; \
         @5s Purchase { order: 4, user: \"u\" }; @6s Cancel { order: 4 }; \
         @7s Refund { order: 2, user: \"u\" }; @8s Refund { order: 2, user: \"u\" }; \
         @9s Refund { order: 4, user: \"u\" }; @10s Refund { order: 3, user: \"w\" }; \
         @11s Refund { order: 1, user: \"u\" }",
    );
    // The second and the order of each refund.
    let refunds = [(7, 2), (8, 2), (9, 4), (10, 3), (11, 1)];
    let program = |own: &str, refund: &str, ops: &str| {
        format!(
            "stream S = Login as l -> all Purchase {own} as p -> Refund {refund} as r
                .within(1h) {ops} .emit(p: p.order, n: count(p))"
        )
    };
    let (by_order, cancelled) = (
        "where order == p.order",
        ".not(Cancel where order == p.order)",
    );
    let was = program("", by_order, cancelled);
    // Whether a refund fits a purchase, each by its order: only the third has another user.
    type Fits = fn(usize, usize) -> bool;
    let (order, any): (Fits, Fits) = (|p, r| p == r, |_, _| true);
    let user: Fits = |p, r| (p == 3) == (r == 3);
    for (what, vpl, fits, gives) in [
        ("nothing", was.clone(), order, Gives::Each),
        ("the `within`", was.replace("1h", "2h"), order, Gives::Each),
        ("no `.not()`", program("", by_order, ""), order, Gives::Each),
        (
            "a `.not()`",
            program("", by_order, ".not(Cancel)"),
            order,
            Gives::Each,
        ),
        ("no condition", program("", "", cancelled), any, Gives::Each),
        (
            "a condition on the first step",
            program("", "where l.user == \"u\"", ""),
            any,
            Gives::Each,
        ),
        (
            "a closure of one user, whose events were not",
            program("where user == l.user", "where user == p.user", ""),
            user,
            Gives::Each,
        ),
        (
            "a `.where()` on the purchase",
            program("", by_order, ".where(p.order > 1)"),
            |p, r| p == r && p > 1,
            Gives::Each,
        ),
        (
            "`.strict()`",
            program("", by_order, ".strict()"),
            order,
            Gives::EachStrict,
        ),
        (
            "`.stnm()`",
            program("", by_order, ".stnm()"),
            order,
            Gives::Each,
        ),
        (
            "`.longest()`",
            program("", by_order, ".longest()"),
            order,
            Gives::Longest,
        ),
        (
            "`.longest()` alone",
            program("", "", ".longest()"),
            any,
            Gives::Longest,
        ),
        (
            "`.subsets()`",
            program("", "", ".subsets()"),
            any,
            Gives::Subsets,
        ),
    ] {
        // From the first cancellation on, an event waits no more.
        for cut in 6..11 {
            let mut before = compile(&was);
            for event in &input[..cut] {
                before.feed(event.clone()).unwrap();
            }
            let mut after = compile(&vpl);
            after.restore(&before.snapshot().unwrap()).unwrap();
            let rest = input[cut..].iter();
            let given: Vec<String> = rest
                .flat_map(|event| shown(&after.feed(event.clone()).unwrap()))
                .collect();

            let mut waits = match cut {
                6 => vec![1, 2, 3],
                7..=9 => vec![1, 3],
                _ => vec![1],
            };
            let mut wanted = Vec::new();
            for (at, refund) in refunds.into_iter().filter(|(at, _)| *at > cut) {
                let last = waits.last().copied();
                let of_one = |p: &usize| fits(*p, refund);
                match gives {
                    Gives::Each | Gives::EachStrict => {
                        let its = waits.iter().filter(|p| of_one(p));
                        wanted.extend(its.map(|p| format!("n={p} p={p} @{at}")));
                        waits.retain(|p| gives == Gives::Each && !of_one(p));
                    }
                    Gives::Longest if last.as_ref().is_some_and(of_one) => {
                        wanted.extend(last.map(|p| format!("n={p} p={p} @{at}")));
                        waits.clear();
                    }
                    Gives::Longest => {}
                    Gives::Subsets => {
                        // As one counts in binary, the last event being the first digit.
                        for subset in 1..1 << waits.len() {
                            let digit = |i: &usize| subset >> (waits.len() - 1 - i) & 1;
                            let of: Vec<_> = (0..waits.len()).filter(|i| digit(i) == 1).collect();
                            let p = waits[*of.last().unwrap()];
                            wanted.push(format!("n={} p={p} @{at}", of.len()));
                        }
                        waits.clear();
                    }
                }
            }
            assert_eq!(given, wanted, "{what} changed after {cut} events\n{vpl}");
        }
    }
}

/// An event that a closure took before its `where` changed waits by itself. The run goes on
/// with those that the closure would take now, and the runs that begin after the restore are
/// those of the program just compiled.
#[test]
fn an_event_taken_under_another_condition_waits_by_itself() {
    let vpl = |own: &str| {
        format!(
            "pattern P = Login as l -> all Fail {own} as f -> NOT Ok where user == f.user within 1h
            stream S = P.emit(n: f.n)"
        )
    };
    let taken = "@1s Login { user: \"a\" }; @2s Fail { user: \"x\", n: 2 }; \
         @3s Fail { user: \"a\", n: 3 }";
    let ok = |user: &str| format!("@4s Ok {{ user: \"{user}\" }}");
    let next = "@5s Fail { user: \"a\", n: 5 }";
    let later = "@7200s Ok { user: \"z\" }; @7201s Fail { user: \"z\" }";
    let of_a_later_run = "@6s Login { user: \"a\" }; @7s Fail { user: \"a\", n: 7 }; \
         @8s Ok { user: \"a\" }; @9s Fail { user: \"a\", n: 9 }";
    for (rest, wanted) in [
        // The closure takes the events of one user: an `Ok` of that user ends the run.
        (format!("{}; {next}", ok("a")), &["n=2 @3601"][..]),
        (format!("{}; {next}", ok("x")), &["n=3 @3601", "n=5 @3601"]),
        (format!("{}; {of_a_later_run}", ok("a")), &["n=2 @3601"]),
    ] {
        let mut before = compile(&vpl(""));
        for event in events(taken) {
            before.feed(event).unwrap();
        }
        let mut after = restarted(&before, &vpl("where user == l.user"));
        let mut given = Vec::new();
        for event in events(&format!("{rest}; {later}")) {
            given.extend(shown(&after.feed(event).unwrap()));
        }
        assert_eq!(given, wanted, "{rest}");
    }
}

/// A program put back with another condition on its closure. The key of the partition is one
/// in all the events of a run, whatever the condition was: they stay together. Where the
/// condition holds a field equal in them, those that it would not take wait for their own
/// matches, and a run that began with one of them takes no more events in the closure: the
/// next one opens a run. A run that a step before the closure opened goes on.
#[test]
fn a_run_taken_up_by_another_condition_goes_on_for_what_fits() {
    let program = |first: &str, own: &str| {
        format!(
            "pattern P = {first}all Fail {own} as f -> NOT Stop where risk == f.risk -> Ok as o
                within 1h partition by user
            stream S = P.each().emit(f: f.n, fails: count(f))"
        )
    };
    // `F1x9`: at 1 s, a Fail on the host `x`, of risk 9. `S2x0`: a Stop. `O3`: an Ok.
    let event = |word: &str| {
        let [what, n, rest @ ..] = word.as_bytes() else {
            panic!("{word}");
        };
        let what = match what {
            b'L' => "Login",
            b'F' => "Fail",
            b'S' => "Stop",
            _ => "Ok",
        };
        let n = char::from(*n);
        let host = rest.first().map_or('-', |host| char::from(*host));
        let risk = rest.get(1).map_or('0', |risk| char::from(*risk));
        format!("@{n}s {what} {{ user: \"a\", n: {n}, host: \"{host}\", risk: {risk} }}\n")
    };
    let given = |first: &str, before: &str, after: &str, words: &str| {
        let (taken, rest) = words.split_once(" | ").unwrap();
        let read = |words: &str| events(&words.split(' ').map(event).collect::<String>());
        let mut former = compile(&program(first, before));
        for event in read(taken) {
            former.feed(event).unwrap();
        }
        let mut program = restarted(&former, &program(first, after));
        let results = read(rest).into_iter();
        let results = results.flat_map(|event| program.feed(event).unwrap());
        shown(&results.collect::<Vec<_>>()).join(", ")
    };

    let login = "Login as l -> ";
    let (any, risky) = ("", "where risk > 5");
    let (on_x, on_y) = ("where host == \"x\"", "where host == \"y\"");
    let (rises, rises_by_two) = (
        "where host == \"x\" and risk > f.risk",
        "where host == \"x\" and risk >= f.risk + 2",
    );
    for (first, before, after, words, wanted) in [
        (
            "",
            any,
            risky,
            "F1x0 | O2 F3x9 O4",
            "f=1 fails=1 @2, f=3 fails=1 @4",
        ),
        (
            "",
            any,
            risky,
            "F1x0 | F3x9 O4",
            "f=1 fails=1 @4, f=3 fails=2 @4, f=3 fails=1 @4",
        ),
        (
            "",
            on_x,
            on_y,
            "F1x0 | O2 F3y0 O4",
            "f=1 fails=1 @2, f=3 fails=1 @4",
        ),
        (
            "",
            on_x,
            on_y,
            "F1x0 | F3y0 O4",
            "f=1 fails=1 @4, f=3 fails=1 @4",
        ),
        // The event that the run began with waits no more.
        ("", on_x, on_y, "F1x0 S2x0 | F3y0 O4", "f=3 fails=1 @4"),
        // One that it took next fits: it waits on in the run, and in its own.
        (
            "",
            any,
            on_y,
            "F1x0 F2y0 | F3y0 O4",
            "f=2 fails=2 @4, f=1 fails=1 @4, f=2 fails=1 @4, f=3 fails=2 @4, f=3 fails=1 @4",
        ),
        // The first of them would open a run still: it waits on in it, and what comes next is
        // compared with it.
        (
            "",
            rises,
            rises_by_two,
            "F1x1 F2x2 | F3x5 O4",
            "f=1 fails=1 @4, f=3 fails=3 @4, f=2 fails=2 @4",
        ),
        (
            login,
            on_x,
            on_y,
            "L0 F1x0 | F3y0 O4",
            "f=3 fails=2 @4, f=1 fails=1 @4",
        ),
        (
            login,
            on_x,
            on_y,
            "L0 F1x0 S2x0 | F3y0 O4",
            "f=3 fails=2 @4",
        ),
    ] {
        let given = given(first, before, after, words);
        assert_eq!(given, wanted, "{before} > {after}, {words}");
    }
}

/// X4 takes B1 out of the alternative that has not begun, F, which ends the other for B2 alone.
/// So it does where the program is put back after the X with an absence that asks the run, and
/// not each of its Bs: B1 goes on for its E.
#[test]
fn an_event_let_go_before_a_restart_goes_on_in_its_alternative() {
    let program = |of: &str| {
        format!(
            "pattern P = A as a -> all B as b -> NOT X where v == {of}.v
                -> ((D as d -> E as e) or F as f) within 1h
            stream S = P.each().emit(b: b.n, e: e.n ?? 0, f: f.n ?? 0)"
        )
    };
    let before =
        "@0s A { v: 9 }; @1s B { n: 1, v: 7 }; @2s B { n: 2, v: 8 }; @3s D { }; @4s X { v: 7 }";
    let mut former = compile(&program("b"));
    for event in events(before) {
        assert!(former.feed(event).unwrap().is_empty());
    }
    for of in ["a", "b"] {
        let mut program = restarted(&former, &program(of));
        let results = events("@5s F { n: 5 }; @6s E { n: 6 }").into_iter();
        let results = results.flat_map(|event| program.feed(event).unwrap());
        let results = shown(&results.collect::<Vec<_>>());
        assert_eq!(results, ["b=2 e=0 f=5 @5", "b=1 e=6 f=0 @6"], "{of}.v");
    }
}

/// A snapshot says which events of a closure wait no more, by their places in the
/// list of the closure.
#[test]
fn a_snapshot_says_which_events_of_a_closure_wait_no_more() {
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
        gone.collect::<Vec<_>>()
    });
    let gone = [vec![], vec![vec![]], vec![vec![]], vec![vec![0]], vec![]];
    assert_eq!(said.collect::<Vec<_>>(), gone);
    // Each is in it once, in order, and is one that the closure lists.
    let mut program = compile(vpl);
    for event in events(lines).into_iter().take(4) {
        program.feed(event).unwrap();
    }
    for (gone, fits) in [
        (&[0][..], true),
        (&[1], true),
        (&[0, 1], true),
        (&[2], false),
        (&[0, 2], false),
        (&[1, 0], false),
        (&[1, 1], false),
    ] {
        let mut edited = checkpoint(&program);
        let sase = edited.sase_states.values_mut().next().unwrap();
        sase.active_runs[0].closures[0].gone = gone.to_vec();
        let edited = codec::serialize(&edited, codec::CheckpointFormat::active()).unwrap();
        assert_eq!(compile(vpl).restore(&edited).is_ok(), fits, "{gone:?}");
    }
}
