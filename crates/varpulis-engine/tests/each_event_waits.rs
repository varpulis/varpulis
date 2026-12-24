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
