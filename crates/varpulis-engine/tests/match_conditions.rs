//! A condition after a pattern says which event the run takes, in whatever form
//! it is written and wherever the pattern is. One that only the match can answer
//! filters it, and `check` warns where it may lose the event that passes (W039).

use serde_json::{json, Value};
use varpulis_engine::Program;
use varpulis_runtime::codec;
use varpulis_runtime::persistence::EngineCheckpoint;
use varpulis_runtime::sase::INDEX_ON_RUNS;

const HEAD: &str = "\
const LIMIT = 500
const FLOORS = {FR: 100, BE: 600}
fn same(x: str, y: str) -> bool:
    return x == y
fn are_of_one(x: any, y: any) -> bool:
    return x.user == y.user
fn is_theirs() -> bool:
    return t.user == l.user
fn is_long_enough() -> bool:
    return match_count >= 2
";

fn compile(vpl: &str) -> Program {
    Program::compile(vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"))
}

/// 2026-01-01T12:00:00Z, in milliseconds.
const NOON: u64 = 1_767_268_800_000;

/// An event of `kind`, `ms` milliseconds after noon.
fn feed(program: &mut Program, kind: &str, ms: u64, fields: &str) -> Vec<Value> {
    let json = format!(r#"{{"timestamp": {}, {fields}}}"#, NOON + ms);
    let emits = program.feed_json(kind, json.as_bytes());
    emits
        .unwrap()
        .iter()
        .map(|emit| emit.to_json()["a"].clone())
        .collect()
}

/// The `a` of each result, for `events` a second apart, then one of each type that
/// an absence or a last closure waits for, two hours later: it has ended.
fn run(vpl: &str, events: &[(&str, &str)]) -> Vec<Value> {
    go_on(&mut compile(vpl), events, 0)
}

/// As [`run`], for a program that has read the first `from` of `events`.
fn go_on(program: &mut Program, events: &[(&str, &str)], from: usize) -> Vec<Value> {
    let at = (0..).step_by(1000).zip(events.iter().copied()).skip(from);
    let later = ["Alarm", "Transfer", "C", "D"].map(|kind| (7_200_000, (kind, "\"n\": 0")));
    at.chain(later)
        .flat_map(|(ms, (kind, fields))| feed(program, kind, ms, fields))
        .collect()
}

/// How many runs a snapshot of `program` holds.
fn open_runs(program: &Program) -> usize {
    let snapshot: EngineCheckpoint = codec::deserialize(&program.snapshot().unwrap()).unwrap();
    let states = snapshot.sase_states.values();
    states.map(|state| state.active_runs.len()).sum()
}

/// Whether `check` warns of a condition that filters the match.
fn is_warned_about(vpl: &str) -> bool {
    compile(vpl).warnings().iter().any(|w| w.contains("W039"))
}

const ANN: (&str, &str) = (
    "Login",
    r#""user": "ann", "who": {"id": "ann"}, "tags": ["x"], "n": 7, "country": "FR", "lim": 100"#,
);
const BOBS: (&str, &str) = (
    "Transfer",
    r#""user": "bob", "who": {"id": "bob"}, "tags": ["y"], "n": 9, "country": "BE", "amount": 550"#,
);
const ANNS: (&str, &str) = (
    "Transfer",
    r#""user": "ann", "who": {"id": "ann"}, "tags": ["x"], "n": 7, "country": "FR", "amount": 700"#,
);
const LOGOUT: (&str, &str) = ("Logout", r#""user": "ann""#);

/// Conditions that the second transfer passes, and not the first.
const OF_THE_EVENT: &[&str] = &[
    "t.user == l.user",
    "t.amount > 600",
    "t.user == l.user and t.amount > LIMIT",
    "t.amount > FLOORS[t.country]",
    "same(t.user, l.user)",
    "same(t.who.id, l.who.id) and t.amount > 500",
    "t.who.id == l.who.id",
    "t.who[\"id\"] == l.who[\"id\"]",
    "t.who?.id == l.who?.id",
    "t?.user == l?.user",
    "t.tags[0] == l.tags[0]",
    "t.tags[0:1] == l.tags[0:1]",
    "t.tags.filter(x => x == l.tags[0]).len() == 1",
    "t.tags.filter(user => user == \"x\" and t.user == l.user).len() == 1",
    "t.tags.filter(t => t == \"x\").len() == 1",
    "count(t.tags) == 1 and t.user == l.user",
    "t.user.lower() == l.user.lower()",
    "t.user.starts_with(l.user)",
    "split(t.user, \"n\")[0] == split(l.user, \"n\")[0]",
    "get(t.who, \"id\") == get(l.who, \"id\")",
    "sort(t.tags) == sort(l.tags)",
    "{a: t.user}.a == l.user",
    "t.user in [l.user]",
    "t.n in 7..8",
    "t.user ?? \"\" == l.user",
    "t.user + \"\" == l.user",
    "not (t.user != l.user)",
    "t.user == l.user or t.amount > 800",
    "if t.amount > 0 then t.user == l.user else false",
    "t.tags.map(x => { let user = t.user user == l.user })[0]",
    "t.user == l.user and t.nope is null",
    "t.timestamp - l.timestamp > 1000",
    "match_duration_ms > 1000",
    "match_duration_ms > 1000 and match_duration_ms < 3000",
    "t_user == l_user",
    "t_who.id == l.who.id",
    // A step by its name alone is its event.
    "are_of_one(t, l)",
    "are_of_one(t, l) and match_count >= 2",
    "not are_of_one(l, {user: \"bob\"}) and are_of_one(l, t)",
    "t[\"user\"] == l[\"user\"]",
    "get(t, \"user\") == get(l, \"user\")",
    "[t, l].map(e => e.user == \"ann\")[0]",
    "[l].map(e => are_of_one(e, t))[0]",
    "{e: t}.e.user == l.user",
    "if t is null then false else t.user == l.user",
    "coalesce(t, l).user == l.user",
    // What the match alone has stays there, and holds back no other part.
    "t.user == l.user and match_count >= 2",
    "count(l) == 1 and t.user == l.user",
    "is_long_enough() and t.who.id == l.who.id",
    "l.lim == 100 and t.user == l.user",
];

/// As [`OF_THE_EVENT`], but that only the match can answer.
const OF_THE_MATCH: &[&str] = &[
    "is_theirs()",
    "first(t).user == l.user",
    "t[0].user == l.user",
    "last(t).who.id == l.who.id",
    "are_of_one(last(t), l)",
    "sum(t.amount) > 600",
    "t.user == l.user or match_count > 9",
    "if count(t) == 1 then t.user == l.user else false",
];

/// `condition` after the pattern, written in each way that a run can be judged
/// by it.
fn after_a_pattern(condition: &str) -> [String; 6] {
    [
        format!("stream S = Login as l -> Transfer as t\n    .within(1h)\n    .where({condition})"),
        format!("stream S = Login as l -> Transfer as t\n    .where({condition})\n    .within(1h)"),
        format!(
            "stream S = Login as l -> Transfer as t -> Logout as o\n    .within(1h)\n    \
             .where({})",
            // The time of the match is then that of the logout.
            condition.replace("match_duration_ms", "(t.timestamp - l.timestamp)")
        ),
        format!("stream S = sequence(l: Login, t: Transfer)\n    .within(1h)\n    .where({condition})"),
        format!("pattern P = Login as l -> Transfer as t within 1h\nstream S = P\n    .where({condition})"),
        format!(
            "pattern P = Login as l -> Transfer as t -> NOT Alarm within 1h\nstream S = P\n    \
             .where({condition})"
        ),
    ]
}

/// `condition` where it filters the matches, whatever it reads.
fn after_the_matches(condition: &str) -> [String; 4] {
    let pattern = "Login as l -> Transfer as t\n    .within(1h)";
    [
        format!("stream S = {pattern}\n    .print(\"seen\")\n    .where({condition})"),
        format!("stream S = {pattern}\n    .log(level: \"info\")\n    .where({condition})"),
        format!("stream M = {pattern}\nstream S = M\n    .where({condition})"),
        format!("stream M = {pattern}\nstream F = M\n    .where(l.lim > 0)\nstream S = F\n    .where({condition})"),
    ]
}

#[test]
fn a_condition_picks_the_event_or_check_warns_that_it_does_not() {
    let gives = |program: &str, events: &[(&str, &str)]| {
        run(
            &format!("{HEAD}{program}\n    .emit(a: t.amount)\n"),
            events,
        )
    };
    let warns =
        |program: &str| is_warned_about(&format!("{HEAD}{program}\n    .emit(a: t.amount)\n"));
    let mut wrong = Vec::new();
    let conditions = OF_THE_EVENT.iter().map(|condition| (condition, true));
    let conditions = conditions.chain(OF_THE_MATCH.iter().map(|condition| (condition, false)));
    for (condition, picks) in conditions {
        let after_a_pattern = after_a_pattern(condition).map(|program| (program, picks));
        let after_the_matches = after_the_matches(condition).map(|program| (program, false));
        for (program, picks) in after_a_pattern.into_iter().chain(after_the_matches) {
            // Each passes for the transfer that is alone.
            assert_eq!(
                gives(&program, &[ANN, LOGOUT, ANNS, LOGOUT]),
                [json!(700)],
                "{program}"
            );
            let given = gives(&program, &[ANN, BOBS, ANNS, LOGOUT]);
            let meant = if picks { vec![json!(700)] } else { Vec::new() };
            if given != meant || warns(&program) == picks {
                wrong.push(format!(
                    "{program}\n    gives {given:?}, warned: {}",
                    warns(&program)
                ));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// Each event of the first step, and of a closure that ends the pattern, has its
/// run or its match; what counts the events, or says nothing of them, picks none.
#[test]
fn check_says_nothing_of_a_filter_that_loses_no_event() {
    for program in [
        "stream S = Login as l -> Transfer as t\n    .where(l.lim > 200)",
        "stream S = Login as l -> Transfer as t\n    .where(match_count == 2)",
        "stream S = Login as l -> Transfer as t\n    .where(is_long_enough())",
        "stream S = Login as l -> Transfer as t\n    .partition_by(user)\n    .where(user == \"ann\")",
        "stream S = Login as l -> all Transfer as t\n    .within(1h)\n    .where(t.user == l.user)",
        "stream S = Login as l -> all Transfer as t\n    .within(1h)\n    .where(sum(t.amount) > 1000)",
        "stream S = Login as l -> all Transfer as t\n    .within(1h)\n    .where(match_rate > 2.0)",
        "stream S = Login as l -> all Transfer as f -> Transfer as t\n    .where(count(f) > 2)",
        // All the events of a closure, or the one that a call names.
        "stream S = Login as l -> all Transfer as t -> Logout as o\n    \
         .where(count(t) > 2 and first(t).amount > 600 and t[0].amount > 600 and sum(t.amount) > 9)",
        "stream S = Login as l -> all Transfer as t -> Logout as o\n    .longest()\n    \
         .where(count(t) > 2 and last(t).amount > 600)",
        // The last event of a closure is the farthest, the first that fits a step the nearest.
        "stream S = Login as l -> all Transfer as t\n    .within(1h)\n    .longest()\n    \
         .where(match_duration_ms > 1000)",
        "pattern P = Login as l -> (Transfer as t or Logout as o) within 1h\nstream S = P\n    \
         .where(match_duration_ms < 1000)",
        // The last event of a trend that rises has the greatest value.
        "stream S = Login as l -> all Transfer.increasing(amount) as t\n    .within(1h)\n    \
         .where(t.amount > l.lim * 6)",
        "stream S = Login as l -> all Transfer where amount < t.amount as t\n    .within(1h)\n    \
         .where(600 >= t_amount)",
        "pattern P = Login as l or Logout as t within 1h\nstream S = P\n    .where(l.lim == 1)",
        // Under `.strict()`, and at a step after `strict`, a run takes the next event, or ends.
        "stream S = Login as l -> Transfer as t\n    .strict()\n    .where(first(t).user == l.user)",
        "stream S = Login as l -> strict Transfer as t\n    .where(first(t).user == l.user)",
        "pattern P = Login as l -> Logout -> strict Transfer as t within 1h\nstream S = P\n    \
         .where(first(t).user == l.user)",
        "stream S = Login as l -> Transfer as t\n    .stnm()\n    .where(l.lim > 200)",
        "stream S = Transfer as f -> Transfer as t\n    .stnm()\n    \
         .where(f.amount > 600 and t.user == \"ann\")",
        // Under `.stnm()`, one that no run takes starts its own.
        "stream S = Login as l -> Transfer as t\n    .stnm()\n    .print(\"seen\")\n    \
         .where(l.lim > 200)",
        "stream S = all Transfer as t -> Logout as o\n    .stnm()\n    .print(\"seen\")\n    \
         .where(t.amount > 600)",
        // The step after a closure waits for a last event that passes.
        "stream S = Login as l -> all Transfer as t -> Logout as o\n    .longest()\n    \
         .where(t.amount > 600)",
        // Two streams that sort the matches of a third, or of a pattern by the side of
        // its `or`.
        "stream M = Login as l -> Transfer as t\n    .within(1h)\nstream T = M\n    \
         .where(t.amount <= 600)\nstream S = M\n    .where(t.amount > 600)",
        "pattern P = Login as l -> (Transfer as t or Card as t) within 1h\nstream T = P\n    \
         .where(t.event_type == \"Card\")\nstream S = P\n    .where(t.event_type == \"Transfer\")",
    ] {
        let program = format!("{HEAD}{program}\n    .emit(a: t.amount)\n");
        assert!(!is_warned_about(&program), "{program}");
    }
}

/// A condition on the event of the first step alone is judged on it: another starts
/// no run, takes no room, and under `.stnm()` takes no event from the runs of others.
#[test]
fn a_condition_on_the_first_event_starts_no_run_for_another() {
    let events = [
        ("Failed", r#""n": 1, "ip": "ours""#),
        ("Failed", r#""n": 2, "ip": "theirs""#),
        ("Failed", r#""n": 3, "ip": "theirs""#),
        ("Success", "\"n\": 4"),
    ];
    let rest = "all Failed as more -> Success as s";
    for (first, conditions) in [
        ("Failed as f", "    .where(f.ip == \"theirs\")\n"),
        ("Failed as f", "    .where(f_ip == \"theirs\")\n"),
        (
            "Failed as f",
            "    .where(f.ip.lower() == \"theirs\" and s.n > 3)\n",
        ),
        (
            "Failed as f",
            "    .where(s.n > 3 and f.ip == \"theirs\")\n",
        ),
        (
            "Failed as f",
            "    .where(s.n > 3)\n    .where(f.ip == \"theirs\")\n",
        ),
        (
            "Failed where n > 0 as f",
            "    .where(f.ip == \"theirs\")\n",
        ),
        ("Failed where ip == \"theirs\" as f", ""),
    ] {
        for pattern in [
            format!("stream S = {first} -> {rest}\n    .within(1h)"),
            format!("pattern P = {first} -> {rest} within 1h\nstream S = P"),
        ] {
            for mode in ["", "    .stnm()\n"] {
                let vpl = format!(
                    "{pattern}\n    .longest()\n{mode}{conditions}    .emit(a: [f.n, count(more)])\n"
                );
                assert_eq!(run(&vpl, &events), [json!([2, 1])], "{vpl}");
                assert!(!is_warned_about(&vpl), "{vpl}");
                let mut program = compile(&vpl);
                feed(&mut program, "Failed", 0, events[0].1);
                assert_eq!(open_runs(&program), 0, "{vpl}");
                feed(&mut program, "Failed", 1000, events[1].1);
                assert_eq!(open_runs(&program), 1, "{vpl}");
            }
        }
    }
    // After a `.print()` each failure starts its run, but for one that a run takes
    // under `.stnm()`.
    for (mode, given) in [("", vec![json!([2, 1])]), ("    .stnm()\n", Vec::new())] {
        let vpl = format!(
            "stream S = Failed as f -> {rest}\n    .within(1h)\n    .longest()\n{mode}    \
             .print(\"seen\")\n    .where(f.ip == \"theirs\")\n    .emit(a: [f.n, count(more)])\n"
        );
        assert_eq!(run(&vpl, &events), given, "{vpl}");
        assert_eq!(is_warned_about(&vpl), given.is_empty(), "{vpl}");
    }
}

/// A condition on an operand of an `or` filters the match, alone or beside one of a
/// later step: the run is over with its match, and `check` warns.
#[test]
fn a_condition_on_an_operand_filters_the_match_whatever_it_is_joined_to() {
    let events = [
        ("Login", r#""user": "ann""#),
        ("Transfer", "\"amount\": 50"),
        ("Logout", r#""user": "ann""#),
        ("Transfer", "\"amount\": 5000"),
        ("Logout", r#""user": "ann""#),
    ];
    for conditions in [
        ".where(t.amount > 1000)",
        ".where(t.amount > 1000 and o.user == l.user)",
        ".where(o.user == l.user)\n    .where(t.amount > 1000)",
    ] {
        let vpl = format!(
            "pattern P = Login as l -> (Transfer as t or Card as c) -> Logout as o within 1h\n\
             stream S = P\n    {conditions}\n    .emit(a: t.amount)\n"
        );
        assert_eq!(run(&vpl, &events), Vec::<Value>::new(), "{vpl}");
        assert!(is_warned_about(&vpl), "{vpl}");
        let mut program = compile(&vpl);
        for (ms, held) in [(0, 1), (1000, 1), (2000, 0)] {
            let (kind, fields) = events[ms as usize / 1000];
            feed(&mut program, kind, ms, fields);
            assert_eq!(open_runs(&program), held, "{kind}, {vpl}");
        }
    }
}

/// The parts of a `.where()` are judged each on the step it reads last, and hold
/// each other back no more than those of the `.where()`s around it.
#[test]
fn each_part_is_judged_on_the_step_it_reads_last() {
    let events = [
        ("A", r#""k": 1"#),
        ("B", r#""k": 2, "x": 1"#),
        ("B", r#""k": 1, "x": 2"#),
        ("C", r#""k": 1, "x": 3"#),
        ("C", r#""k": 2, "x": 4"#),
        ("C", r#""k": 1, "x": 5"#),
    ];
    for conditions in [
        ".where(b.k == a.k and c.k == b.k and c.x > 4)",
        ".where(c.x > 4 and c.k == b.k and b.k == a.k)",
        ".where(b.k == a.k)\n    .where(c.k == b.k and c.x > 4)",
        ".where(match_count == 3 and b.k == a.k and c.k == a.k and c.x > b.x + 2)",
        ".where(match_count == 3)\n    .where(b.k == a.k)\n    .where(c.k == a.k)\n    .where(c.x > 4)",
        ".where(first(b).x == 2)\n    .where(b.k == a.k)\n    .where(c.k == a.k)\n    .where(c.x > 4)",
    ] {
        for pattern in [
            "stream S = A as a -> B as b -> C as c",
            "stream S = sequence(a: A, b: B, c: C)",
            "pattern P = A as a -> B as b -> C as c\nstream S = P",
        ] {
            let program = format!("{pattern}\n    {conditions}\n    .emit(a: [b.x, c.x])\n");
            assert_eq!(run(&program, &events), [json!([2, 5])], "{program}");
        }
    }
}

/// `match_duration_ms` is that of the match that the event at hand completes, to
/// the millisecond, for a run read back from a snapshot as for another.
#[test]
fn the_duration_picks_the_event_that_ends_the_match() {
    for pattern in [
        "stream S = A as a -> B as b\n    .within(1h)",
        "stream S = A as a -> B\n    .within(1h)",
        "stream S = A as a -> C -> B as b\n    .within(1h)",
        "stream S = A as a -> all C as c -> B as b\n    .within(1h)\n    .longest()",
        "pattern P = A as a -> (C as c and D as d) -> B as b within 1h\nstream S = P",
    ] {
        for (least, meant) in [(1000, 1000), (1001, 2500), (2500, 2500), (2501, 4000)] {
            let vpl = format!(
                "{pattern}\n    .where(match_duration_ms >= {least})\n    \
                 .emit(a: match_duration_ms)\n"
            );
            assert!(!is_warned_about(&vpl), "{vpl}");
            for restored in [false, true] {
                let mut program = compile(&vpl);
                feed(&mut program, "A", 10, "\"n\": 1");
                feed(&mut program, "C", 20, "\"n\": 1");
                feed(&mut program, "D", 30, "\"n\": 1");
                if restored {
                    let snapshot = program.snapshot().unwrap();
                    program = compile(&vpl);
                    program.restore(&snapshot).unwrap();
                }
                let times = [1010, 2510, 4010].into_iter();
                let given: Vec<Value> = times
                    .flat_map(|ms| feed(&mut program, "B", ms, "\"n\": 1"))
                    .collect();
                assert_eq!(given, [json!(meant)], "restored: {restored}, {vpl}");
            }
        }
    }
}

/// With many runs waiting, each takes the event that meets its conditions.
#[test]
fn each_of_many_runs_waits_for_its_own_event() {
    let vpl = format!(
        "{HEAD}stream S = Login as l -> Transfer as t\n    .within(1h)\n    \
         .where(count(t) == 1 and t.user == l.user and t.who.id == l.who.id)\n    \
         .where(same(t.who.id, l.user))\n    .emit(a: [l.n, t.n])\n"
    );
    for runs in [3, INDEX_ON_RUNS, 3 * INDEX_ON_RUNS] {
        let fields =
            |i: usize, id: usize| format!(r#""user": "u{i}", "who": {{"id": "u{id}"}}, "n": {i}"#);
        let logins: Vec<String> = (0..runs).map(|i| fields(i, i)).collect();
        // Each user's first transfer has the id of another.
        let others = (0..runs).map(|i| fields(i, i + 1));
        let transfers: Vec<String> = others
            .chain((0..runs).rev().map(|i| fields(i, i)))
            .collect();
        let events: Vec<(&str, &str)> = logins
            .iter()
            .map(|fields| ("Login", fields.as_str()))
            .chain(transfers.iter().map(|fields| ("Transfer", fields.as_str())))
            .collect();
        let meant: Vec<Value> = (0..runs).rev().map(|i| json!([i, i])).collect();
        assert_eq!(run(&vpl, &events), meant, "{runs} runs");
    }
}

/// Under `.longest()`, as in a trend, a later step is compared with the last event of
/// the closure, which the match has. Under `.each()`, it is with each event of it, and
/// each has its match at the first event that fits it.
#[test]
fn a_later_step_is_compared_with_the_events_of_a_closure_that_have_a_match() {
    let events = [
        ("A", r#""k": {"id": 0}, "v": 0"#),
        ("B", r#""k": {"id": 1}, "v": 1"#),
        ("B", r#""k": {"id": 2}, "v": 2"#),
        ("C", r#""k": {"id": 1}, "v": 1"#),
        ("C", r#""k": {"id": 2}, "v": 2"#),
    ];
    let with = |closure: &str, mode: &str, condition: &str| {
        let program = format!(
            "stream S = A as a -> {closure} -> C as c\n    .within(1h)\n    {mode}\n    \
             .where({condition})\n    .emit(a: [b.v, c.v])\n"
        );
        (run(&program, &events), is_warned_about(&program))
    };
    for condition in [
        "c.v == b.v",
        "c.k.id == b.k.id",
        "c.k.id == b.k.id and count(b) == 2",
    ] {
        let given = with("all B as b", ".longest()", condition);
        assert_eq!(given, (vec![json!([2, 2])], false), "{condition}");
        let given = with("B.increasing(v) as b", ".longest()", condition);
        assert_eq!(given, (vec![json!([2, 2])], false), "{condition}");
        let mut each = vec![json!([1, 1]), json!([2, 2])];
        if condition.contains("count") {
            each.remove(0);
        }
        for closure in ["all B as b", "B.increasing(v) as b"] {
            let given = with(closure, ".each()", condition);
            assert_eq!(given, (each.clone(), false), "{closure}, {condition}");
        }
    }
}

/// A condition that reads a constant, whole, by an entry or by the key that a field
/// names, is judged where one that reads the value of the constant is: on the step,
/// and on the closure. The first `C` is taken by no `B`.
#[test]
fn a_constant_counts_as_its_value_beside_a_closure() {
    let events = [
        ("A", "\"v\": 0"),
        ("B", "\"v\": 7"),
        ("C", r#""v": 1, "k": "a", "n": 1"#),
        ("B", "\"v\": 9"),
        ("C", r#""v": 1, "k": "a", "n": 2"#),
    ];
    let constants = "const LIMIT = 5\nconst LEAST = 8\nconst LIMITS = {high: LIMIT, all: [1, 2], \
                     by: {a: 5}, least: LEAST, nine: [9], nine_by: {a: 9}}\n";
    for (of_the_step, of_the_closure) in [
        ("c.v < 5", "b.v > 8"),
        ("c.v < LIMIT", "b.v > LEAST"),
        ("c.v < LIMITS.high", "b.v > LIMITS.least"),
        ("c.v in [1, 2]", "b.v in [9]"),
        ("c.v in LIMITS.all", "b.v in LIMITS.nine"),
        ("c.v < {a: 5}[c.k]", "b.v == {a: 9}[c.k]"),
        ("c.v < LIMITS.by[c.k]", "b.v == LIMITS.nine_by[c.k]"),
    ] {
        let program = format!(
            "{constants}stream S = A as a -> all B as b -> C as c\n    .within(1h)\n    \
             .where({of_the_step} and {of_the_closure})\n    .emit(a: [b.v, c.n])\n"
        );
        assert_eq!(run(&program, &events), [json!([9, 2])], "{of_the_closure}");
        assert!(!is_warned_about(&program), "{program}");
    }
}

/// The match of a run under `.longest()` has the last event of each closure. The step
/// after it closes the closure when that event passes, and else the run goes on.
#[test]
fn the_step_after_a_closure_waits_for_a_last_event_that_passes() {
    let events = [
        ("Login", r#""user": "ann""#),
        ("Transfer", r#""user": "ann", "amount": 50"#),
        ("Logout", r#""user": "ann", "n": 1"#),
        ("Transfer", r#""user": "ann", "amount": 5000"#),
        ("Logout", r#""user": "bob", "n": 2"#),
        ("Logout", r#""user": "ann", "n": 3"#),
        ("Alert", "\"n\": 4"),
    ];
    for (logout, conditions, n) in [
        ("Logout as o", ".where(t.amount > 1000)", 2),
        ("Logout as o", ".where(a.n == 4 and t.amount > 1000)", 2),
        ("Logout where t.amount > 1000 as o", ".where(a.n == 4)", 2),
        (
            "Logout as o",
            ".where(l.user == t.user and t_amount + 0 > 1000 and o.user == t.user)",
            3,
        ),
        (
            "Logout as o",
            ".where(o.user == l.user)\n    .where(count(t) == 2)\n    .where(t.amount > 1000)",
            3,
        ),
        (
            "Logout where user == l.user and t.amount > 1000 as o",
            ".where(count(t) == 2)",
            3,
        ),
    ] {
        for pattern in [
            format!(
                "stream S = Login as l -> all Transfer as t -> {logout} -> Alert as a\n    .within(1h)"
            ),
            format!(
                "pattern P = Login as l -> all Transfer as t -> {logout} -> Alert as a within 1h\n\
                 stream S = P"
            ),
        ] {
            let vpl = format!(
                "{pattern}\n    .longest()\n    {conditions}\n    \
                 .emit(a: [count(t), t.amount, o.n])\n"
            );
            assert_eq!(run(&vpl, &events), [json!([2, 5000, n])], "{vpl}");
            assert!(!is_warned_about(&vpl), "{vpl}");
        }
    }
}

/// A trend goes from the last event of the step before it. A condition on that
/// event filters the match: on the step, it would start the trend elsewhere.
#[test]
fn a_condition_on_the_step_before_a_trend_filters_the_match() {
    let program = |step: &str, condition: &str| {
        format!(
            "stream S = {step} -> all Tick.increasing(p) as t -> Close as c\n    .within(1h)\n    \
             .where({condition})\n    .emit(a: [b.p, t.p, c.p])\n"
        )
    };
    let events = [
        ("Open", "\"p\": 1"),
        ("Tick", "\"p\": 1"),
        ("Tick", "\"p\": 2"),
        ("Tick", "\"p\": 3"),
        ("Tick", "\"p\": 4"),
        ("Close", "\"p\": 0"),
        ("Close", "\"p\": 5"),
    ];
    let given = |program: String| (run(&program, &events), is_warned_about(&program));
    for (step, condition, on_the_step) in [
        (
            "Open as o -> Tick as b",
            "b.p > o.p",
            "Open as o -> Tick where p > o.p as b",
        ),
        // Of a trend that starts the pattern too, there is one run.
        ("Tick as b", "b.p > 1", "Tick where p > 1 as b"),
    ] {
        assert_eq!(
            given(program(step, condition)),
            (Vec::new(), true),
            "{step}"
        );
        let found = (vec![json!([2, 4, 5])], false);
        assert_eq!(given(program(on_the_step, "c.p > t.p")), found, "{step}");
    }
}

/// What each hint of W039 says to write, written: the condition picks the event,
/// and `check` has nothing more to say.
#[test]
fn a_hint_followed_picks_the_event() {
    let after = "stream S = Login as l -> Transfer as t\n    .within(1h)\n    .where";
    let pattern =
        "pattern P = Login as l -> (Transfer as t or Logout as o) within 1h\nstream S = P";
    for (written, hint, followed) in [
        (
            format!("{after}(is_theirs())"),
            "give `is_theirs()` what it reads as an argument, such as `t.x`",
            format!("{after}(same(t.user, l.user))"),
        ),
        (
            format!("{after}(first(t).user == l.user)"),
            "`t` takes one event: read a field of it, `t.x`",
            format!("{after}(t.user == l.user)"),
        ),
        (
            format!("{after}(max(t.scores) > 5)"),
            "`t` takes one event: read `t.scores`, or `t.scores.max()` where it is a list",
            format!("{after}(t.scores.max() > 5)"),
        ),
        (
            format!("{after}(timestamp > l.timestamp + 1000)"),
            "write `t.timestamp`",
            format!("{after}(t.timestamp > l.timestamp + 1000)"),
        ),
        (
            format!("{after}(match_rate < 1.5)"),
            "compare `match_duration_ms`",
            format!("{after}(match_duration_ms > 1500)"),
        ),
        (
            "stream S = Login -> Transfer as t\n    .where(match_duration_ms > 1000)".to_string(),
            "name the first step: `Login as x`",
            "stream S = Login as x -> Transfer as t\n    .where(match_duration_ms > 1000)".to_string(),
        ),
        (
            "stream S = Login as l -> Transfer as t\n    .partition_by(lim)\n    \
             .where(lim == t.amount - 600)"
                .to_string(),
            "write `t.lim`: each event of the match has the key",
            "stream S = Login as l -> Transfer as t\n    .partition_by(lim)\n    \
             .where(t.lim == t.amount - 600)"
                .to_string(),
        ),
        (
            "stream S = Login as l -> Transfer as t\n    .print(\"seen\")\n    \
             .where(t.who.id == l.who.id and match_duration_ms > 1000)"
                .to_string(),
            "write this `.where()` before the `.print()`",
            "stream S = Login as l -> Transfer as t\n    \
             .where(t.who.id == l.who.id and match_duration_ms > 1000)\n    .print(\"seen\")"
                .to_string(),
        ),
        (
            "stream M = Login as l -> Transfer as t\nstream S = M as m\n    \
             .where(m.t.user == m.l.user)"
                .to_string(),
            "write it in `M`, after its last step: `.where(t.user == l.user)`",
            "stream M = Login as l -> Transfer as t\n    .where(t.user == l.user)\nstream S = M as m"
                .to_string(),
        ),
        (
            "stream M = Login as l -> Transfer as t\nstream S = M\n    \
             .where(M.t_user == M.l_user)"
                .to_string(),
            "write it in `M`, after its last step: `.where(t_user == l_user)`",
            "stream M = Login as l -> Transfer as t\n    .where(t_user == l_user)\nstream S = M"
                .to_string(),
        ),
        (
            format!("{pattern}\n    .where(t.user == l.user)"),
            "write it in that step, `Transfer where user == l.user as t`, in the pattern",
            "pattern P = Login as l -> (Transfer where user == l.user as t or Logout as o) \
             within 1h\nstream S = P"
                .to_string(),
        ),
        // In the step's `where`, `who.id` is that of the login.
        (
            format!("{}\n    .where(t.who.id == \"ann\")", pattern.replace("as l", "as who")),
            "give the step `who`, which hides the field `who`, another name, and write it in the \
             `where` of `Transfer`, in the pattern",
            "pattern P = Login as l -> (Transfer where who.id == \"ann\" as t or Logout as o) \
             within 1h\nstream S = P"
                .to_string(),
        ),
    ] {
        let of = |program: &str| {
            let t = if program.contains("as m") { "m.t" } else { "t" };
            format!("{HEAD}{program}\n    .emit(a: {t}.amount)\n")
        };
        let events = [
            ("Login", r#""user": "ann", "who": {"id": "ann"}, "lim": 100"#),
            (
                "Transfer",
                r#""user": "bob", "who": {"id": "bob"}, "lim": 100, "amount": 550, "scores": [1]"#,
            ),
            (
                "Transfer",
                r#""user": "ann", "who": {"id": "ann"}, "lim": 100, "amount": 700, "scores": [9]"#,
            ),
        ];
        let (written, followed) = (of(&written), of(&followed));
        let warnings = compile(&written).warnings().join("\n");
        assert!(warnings.contains("W039") && warnings.contains(hint), "{written}{warnings}");
        assert_eq!(run(&written, &events), Vec::<Value>::new(), "{written}");
        assert!(!is_warned_about(&followed), "{followed}");
        assert_eq!(run(&followed, &events), [json!(700)], "{followed}");
    }
}

/// `examples/iot/anomaly_detection.vpl`: the temperature of a device is compared
/// with its own, whichever devices speak in between, and with each of its
/// readings of the last five minutes.
#[test]
fn a_spike_is_found_among_the_readings_of_other_devices() {
    let vpl = include_str!("../../../examples/iot/anomaly_detection.vpl");
    let reading = |device: &str, temperature: f64| {
        format!(
            r#""tenant_id": "t", "device_id": "{device}", "protocol": "mqtt", "connector_id": "c",
               "values": {{"temperature": {temperature:?}}}"#
        )
    };
    let mut program = compile(vpl);
    let mut spikes = Vec::new();
    for (ms, device, temperature) in [
        (0, "d1", 20.0),
        (1000, "d2", 21.0),
        (2000, "d1", 30.0),
        (3000, "d2", 22.0),
        (4000, "d1", 45.0),
    ] {
        let fields = reading(device, temperature);
        let json = format!(r#"{{"timestamp": {}, {fields}}}"#, NOON + ms);
        for emit in program
            .feed_json("DeviceTelemetry", json.as_bytes())
            .unwrap()
        {
            let emit = emit.to_json();
            spikes.push((ms, emit["type"].clone(), emit["device_id"].clone()));
        }
    }
    let spike = (4000, json!("rapid_temp_spike"), json!("d1"));
    assert!(
        !spikes.is_empty() && spikes.iter().all(|found| *found == spike),
        "{spikes:?}"
    );
}

/// A match holds the fields of a step's event under `alias_field`, with the dots
/// they have. A name with a dot reads there the field of the whole name, else the
/// entry of the map before the dot, and it reads the same on the step.
#[test]
fn a_name_with_dots_reads_on_the_step_what_it_reads_on_the_match() {
    let events = [
        r#""x.y": 1, "x.y.z": 1"#,
        r#""x": {"y": 2}"#,
        r#""x.y": 1, "x": {"y": 2, "y.z": 2}, "x.y.z": 3"#,
        r#""x.y": null, "x": {"y": 2}"#,
        r#""x.y": {"z": 3}"#,
        r#""x": {"y": {"z": 4}}"#,
        r#""z": 1"#,
    ];
    // What each name gives for each event of the step `s`. 0: no value. 9: a map.
    let names = [
        ("s_x.y", [1, 2, 1, 0, 9, 9, 0]),
        ("`s_x.y`", [1, 0, 1, 0, 9, 0, 0]),
        ("s.`x.y`", [1, 0, 1, 0, 9, 0, 0]),
        ("s.x.y", [0, 2, 2, 2, 0, 9, 0]),
        ("s_x[\"y\"]", [0, 2, 2, 2, 0, 9, 0]),
        ("s_x?.y", [1, 2, 1, 0, 9, 9, 0]),
        ("s_x.y.z", [0, 0, 0, 0, 3, 4, 0]),
        ("`s_x.y`.z", [1, 0, 3, 0, 3, 0, 0]),
        ("`s_x.y.z`", [1, 0, 3, 0, 0, 0, 0]),
        ("s.x.y.z", [0, 0, 0, 0, 0, 4, 0]),
    ];
    let mut wrong = Vec::new();
    for (name, meant) in names {
        for (step, pattern) in ["a", "b"].into_iter().flat_map(|step| {
            [
                "A as a -> B as b\n    .within(1h)\n    .partition_by(k)",
                "sequence(a: A, b: B)\n    .within(1h)\n    .partition_by(k)",
                "P",
            ]
            .map(|pattern| (step, pattern))
        }) {
            let name = name.replace('s', step);
            let says = |n: i32, holds: bool| {
                let gives = match n {
                    0 => format!("{name} is null"),
                    n => format!("{name} == {n}"),
                };
                if holds {
                    gives
                } else {
                    format!("not ({gives})")
                }
            };
            let mut vpl = format!(
                "pattern P = A as a -> B as b within 1h partition by k\nstream M = {pattern}\n"
            );
            for (at, said) in (0..=4)
                .flat_map(|n| [says(n, true), says(n, false)])
                .enumerate()
            {
                for (place, written) in [
                    ("after", format!("{pattern}\n    .where({said})")),
                    // On the last step, whichever the name is of.
                    (
                        "last",
                        format!("{pattern}\n    .where(if b.k > 0 then {said} else false)"),
                    ),
                    ("below", format!("M\n    .where({said})")),
                ] {
                    let emit = format!("[b.k, '{place}', '{said}']");
                    vpl += &format!("stream S{at}{place} = {written}\n    .emit(a: {emit})\n");
                }
            }
            let mut program = compile(&vpl);
            for (k, (fields, value)) in (1..).zip(events.into_iter().zip(meant)) {
                let of = |kind: &str| if kind == step { fields } else { "\"z\": 1" };
                feed(&mut program, "A", k, &format!("\"k\": {k}, {}", of("a")));
                let given = feed(&mut program, "B", k, &format!("\"k\": {k}, {}", of("b")));
                for place in ["after", "last", "below"] {
                    let given = given.iter().filter(|a| a[1] == place);
                    let given: Vec<&str> = given.map(|a| a[2].as_str().unwrap()).collect();
                    let meant: Vec<String> = (0..=4).map(|n| says(n, n == value)).collect();
                    if given != meant {
                        wrong.push(format!("{pattern}, {place}, {{{fields}}}: {given:?}"));
                    }
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// A step that takes the match of a join holds its fields, which have the names of
/// the sources before a dot.
#[test]
fn a_field_of_a_join_picks_the_event() {
    for name in ["j_Order.amount", "`j_Order.amount`", "j.`Order.amount`"] {
        let vpl = format!(
            "stream J = join(Order, Payment)\n    .on(Order.id == Payment.id)\n    .window(1m)\n\
             stream S = Login as l -> J as j\n    .within(1h)\n    .where({name} > l.least)\n    \
             .emit(a: {name})\n"
        );
        let events = [
            ("Login", "\"least\": 5"),
            ("Order", "\"id\": 1, \"amount\": 3"),
            ("Payment", "\"id\": 1"),
            ("Order", "\"id\": 2, \"amount\": 9"),
            ("Payment", "\"id\": 2"),
        ];
        assert_eq!(run(&vpl, &events), [json!(9)], "{vpl}");
    }
}

/// A lambda or a block may bind the alias of a step: `t_user` is still the field of
/// that step, and the name alone what they bind.
#[test]
fn a_name_that_a_condition_binds_is_not_that_of_a_step() {
    for condition in [
        "t.tags.filter(t => t == \"x\" and t_user == l_user).len() == 1",
        "t.tags.map(t => { let l = t t_user == l_user })[0]",
        "[0].map(x => { let t = l.user t == \"ann\" and t_user == t })[0]",
    ] {
        let program = |place: &str| {
            format!(
                "stream M = Login as l -> Transfer as t\n    .within(1h)\nstream S = {place}\n    \
                 .where({condition})\n    .emit(a: t.amount)\n"
            )
        };
        let after = program("Login as l -> Transfer as t\n    .within(1h)");
        for vpl in [after, program("M")] {
            assert_eq!(run(&vpl, &[ANN, ANNS]), [json!(700)], "{vpl}");
            assert_eq!(run(&vpl, &[ANN, BOBS]), Vec::<Value>::new(), "{vpl}");
        }
    }
}

/// What `check` says of a condition on an event of a closure, where the match of one
/// that passes is lost, and what each writing that it names gives. Under `.each()`,
/// none is: such a condition says which events of the closure have a match.
#[test]
fn check_warns_of_a_condition_on_an_event_of_a_closure() {
    const LARGE: (&str, &str) = ("Transfer", r#""user": "ann", "amount": 5000"#);
    const SMALL: (&str, &str) = ("Transfer", r#""user": "bob", "amount": 50"#);
    let login = "stream S = Login as l";
    let end = "\n    .within(1h)";
    let subsets = format!("{end}\n    .subsets()");
    let warnings = |program: &str| compile(program).warnings().join("\n");
    // Where the condition comes after an operator that acts on each match, and in a
    // stream that reads the matches.
    let elsewhere = |written: &str, emit: &str| {
        let (pattern, condition) = written.rsplit_once("\n    .where").unwrap();
        let below = pattern.replace("stream S", "stream M");
        [
            format!("{pattern}\n    .print(\"seen\")\n    .where{condition}{emit}"),
            format!("{below}\nstream S = M\n    .where{condition}{emit}"),
        ]
    };
    let emit = "\n    .emit(a: [t.amount, count(t)])\n";
    let closure = format!("{login} -> all Transfer as t -> Logout as o{end}");
    for (condition, events, meant) in [
        (
            "t.amount > 1000",
            vec![ANN, SMALL, LOGOUT, LARGE, LOGOUT],
            json!([5000, 2]),
        ),
        (
            "t.user == l.user and o.user == l.user",
            vec![ANN, LARGE, SMALL, LOGOUT],
            json!([5000, 1]),
        ),
        (
            "o.user == t.user and count(t) > 0",
            vec![ANN, LARGE, ("Logout", r#""user": "bob""#), LOGOUT],
            json!([5000, 1]),
        ),
    ] {
        let written = format!("{closure}\n    .where({condition})");
        let program = format!("{written}{emit}");
        assert_eq!(run(&program, &events), [meant], "{program}");
        assert!(!is_warned_about(&program), "{program}");
        for program in elsewhere(&written, emit) {
            assert!(is_warned_about(&program), "{program}");
        }
    }
    for (written, events, says, followed) in [
        // The first logout ends the closure.
        (
            format!(
                "{login} -> all Transfer as t -> Logout as o{subsets}\n    \
                 .where(t.amount > 1000)"
            ),
            vec![ANN, SMALL, LOGOUT, LARGE, LOGOUT],
            vec![
                "the first `Logout` that fits its step ends the closure",
                "`all Transfer where amount > 1000 as t`",
                "`count(t)` is of those alone",
            ],
            vec![format!(
                "{login} -> all Transfer where amount > 1000 as t -> Logout as o{subsets}"
            )],
        ),
        (
            format!(
                "{login} -> all Transfer as t{end}\n    .longest()\n    .where(t.amount > 1000)"
            ),
            vec![ANN, LARGE, SMALL],
            vec![
                "the last event of the closure `t`",
                "`all Transfer where amount > 1000 as t`",
                "for the last of all, write `last(t).amount > 1000`",
            ],
            vec![format!(
                "{login} -> all Transfer where amount > 1000 as t{end}\n    .longest()"
            )],
        ),
        (
            format!(
                "{login} -> all Transfer as t{end}\n    .longest()\n    \
                 .where(match_duration_ms < 1500)"
            ),
            vec![ANN, LARGE, SMALL],
            vec!["`timestamp - l.timestamp`", "`last(t).timestamp`"],
            vec![format!(
                "{login} -> all Transfer where timestamp - l.timestamp < 1500 as t{end}\n    \
                 .longest()"
            )],
        ),
        // Of two closures, the match has the last event of the first, and each of the
        // last one.
        (
            format!(
                "stream S = all Transfer as t -> all Logout as o{end}\n    \
                 .where(t.amount > 1000)"
            ),
            vec![LARGE, SMALL, LOGOUT],
            vec![
                "the last event of the closure `t`",
                "gives no match where one that fails it comes last",
                "`all Transfer where amount > 1000 as t`, of a named pattern",
            ],
            vec![
                "pattern P = all Transfer where amount > 1000 as t -> all Logout as o within 1h\n\
                 stream S = P"
                    .to_string(),
            ],
        ),
        // Which logout is that of a subset's last transfer.
        (
            format!(
                "{login} -> all Transfer as t -> Logout as o{subsets}\n    \
                 .where(o.user == t.user and count(t) > 0)"
            ),
            vec![ANN, LARGE, ("Logout", r#""user": "bob""#), LOGOUT],
            vec![
                "each subset of the events of `t` has a match",
                "write `.each()`, where each event of `t` waits for its own, or `.longest()`",
            ],
            [".each()", ".longest()"]
                .map(|mode| {
                    format!(
                        "{login} -> all Transfer as t -> Logout as o{end}\n    {mode}\n    \
                         .where(o.user == t.user and count(t) > 0)"
                    )
                })
                .to_vec(),
        ),
    ] {
        let program = format!("{written}{emit}");
        assert_eq!(run(&program, &events), Vec::<Value>::new(), "{program}");
        let warned = warnings(&program);
        for says in says.into_iter().chain(["W039"]) {
            assert!(warned.contains(says), "{says}\n{program}{warned}");
        }
        for followed in followed {
            let followed = format!("{followed}{emit}");
            assert_eq!(run(&followed, &events), [json!([5000, 1])], "{followed}");
            assert!(!is_warned_about(&followed), "{followed}");
        }
        // Wherever it filters the match.
        for program in elsewhere(&written, emit) {
            assert!(is_warned_about(&program), "{program}");
        }
    }
}

/// An operand of an `and` or an `or` reads the last event of the closure before it, so
/// `check` warns of one that would have another answer for another event, with a writing
/// where none has.
#[test]
fn check_warns_of_an_operand_that_reads_the_event_of_a_closure() {
    let events = [
        ("Login", r#""user": "ann""#),
        ("Order", r#""user": "ann""#),
        ("Order", r#""user": "bob""#),
        ("Paid", r#""user": "ann""#),
        ("Sent", r#""user": "ann""#),
    ];
    let pattern = |order: &str, user: &str, word: &str| {
        format!(
            "stream Some = Order\n    .where(true)\n\
             pattern P = Login as l -> all Order {order} as o\n    \
             -> (Paid where user == {user} as p {word} Sent where user == {user} as s)\n    \
             within 1h\nstream S = P\n    .emit(a: o.user)\n"
        )
    };
    for word in ["and", "or"] {
        let last = pattern("", "o.user", word);
        assert_eq!(run(&last, &events), Vec::<Value>::new(), "{last}");
        let warned = compile(&last).warnings().join("\n");
        let of = |step: &str| {
            format!(
                "warning[W039] `{step}` is in an `{word}`, and its `where` reads `o.user` of the \
                 last event of the closure `o`: a `Order` before it gives no match where it \
                 alone fits"
            )
        };
        let hint = "compare with an event before the closure: `l.user` there, and `where user \
                    == l.user` in the closure, whose events then all fit";
        for says in [&of("Paid"), &of("Sent"), hint] {
            assert!(warned.contains(says), "{says}\n{last}{warned}");
        }
        for (order, user) in [
            ("where user == l.user", "l.user"),
            ("where user == l.user", "o.user"),
        ] {
            let vpl = pattern(order, user, word);
            assert_eq!(run(&vpl, &events), [json!("ann")], "{vpl}");
            assert!(!is_warned_about(&vpl), "{vpl}");
            // By the type of the event, over a stream that filters it.
            let by_type = vpl.replace("all Order where user", "all Some where Order.user");
            assert_eq!(run(&by_type, &events), [json!("ann")], "{by_type}");
            assert!(!is_warned_about(&by_type), "{by_type}");
        }
        for longest in [
            last.replace("stream S = P", "stream S = P\n    .longest()"),
            pattern("", "o.user", word).replace("within 1h", "within 1h partition by user"),
        ] {
            assert!(!is_warned_about(&longest), "{longest}");
        }
        // `geo.user` is a field of the order, in which two orders can differ. An event
        // before the closure can stand for its events in an equality alone.
        let equal = "`l.user` there, and `where user == l.user` in the closure".to_string();
        let without = format!("write the step without the `{word}`, or `.longest()`");
        let by_type = |paid: &str, sent: &str| {
            let paid = last.replace("Paid where user == o.user", &format!("Paid where {paid}"));
            paid.replace("Sent where user == o.user", &format!("Sent where {sent}"))
        };
        for (vpl, hint) in [
            (pattern("where user == geo.user", "o.user", word), &equal),
            (
                by_type("Paid.user == o.user", "o.user == Sent.user"),
                &equal,
            ),
            (
                by_type("Paid.user != o.user", "o.user != Sent.user"),
                &without,
            ),
            (
                by_type("user == l.user", "o.user == Paid.user").replace("Sent", "Paid"),
                &equal,
            ),
            (last.replace("user == o.user", "user != o.user"), &without),
            (last.replace("user == o.user", "at > o.at"), &without),
            (last.replace("user == o.user", "at > o.at + 5"), &without),
        ] {
            let warned = compile(&vpl).warnings().join("\n");
            assert!(warned.contains("W039"), "{vpl}{warned}");
            assert!(warned.contains(hint.as_str()), "{hint}\n{vpl}{warned}");
        }
    }
}

/// A snapshot of the pattern alone holds runs that took events which a condition
/// after it refuses: restored with the condition, those give no match, and the
/// others go on. A snapshot of the program itself goes on as if it had not stopped.
#[test]
fn a_restored_run_whose_event_the_condition_refuses_goes() {
    let events = [
        ("A", r#""k": 1, "n": 0, "p": 1"#),
        ("B", r#""k": 2, "n": 1, "p": 1"#),
        ("A", r#""k": 2, "n": 2, "p": 2"#),
        ("B", r#""k": 1, "n": 3, "p": 1"#),
        ("C", r#""k": 1, "n": 4, "p": 1"#),
        ("B", r#""k": 2, "n": 5, "p": 2"#),
        ("A", r#""k": 3, "n": 6, "p": 1"#),
        ("C", r#""k": 2, "n": 7, "p": 2"#),
        ("B", r#""k": 3, "n": 8, "p": 1"#),
        ("C", r#""k": 2, "n": 9, "p": 1"#),
        ("C", r#""k": 3, "n": 10, "p": 1"#),
    ];
    for (pattern, conditions) in [
        (
            "stream S = A as a -> B as b -> C as c\n    .within(1h)",
            ".where(b.k == a.k)",
        ),
        (
            "stream S = A as a -> B as b -> C as c\n    .within(1h)\n    .partition_by(p)",
            ".where(b.k == a.k and c.k == a.k)",
        ),
        (
            "stream S = A as a -> B as b -> C as c\n    .within(1h)",
            ".where(b.k == a.k)\n    .where(count(b) == 1)\n    .where(b.n > 3)",
        ),
        (
            "stream S = sequence(a: A, b: B, c: C)\n    .within(1h)",
            ".where(b.k == a.k)",
        ),
        (
            "stream S = A as a -> B as b -> all C as c\n    .within(1h)\n    .longest()",
            ".where(b.k == a.k)",
        ),
        (
            "stream S = A as a -> B as b -> C as c\n    .within(1h)",
            ".where(a.k > 1)",
        ),
        // The step after a closure judges its last event.
        (
            "stream S = A as a -> all B as b -> C -> C as c\n    .within(1h)\n    .longest()",
            ".where(b.k == a.k)",
        ),
        (
            "pattern P = A as a -> B as b -> C as c -> NOT D within 1h\nstream S = P",
            ".where(b.k == a.k and c.k == a.k)",
        ),
        (
            "pattern P = A as a -> C as c -> B as b -> NOT D within 1h\nstream S = P",
            ".where(match_duration_ms > 4500)",
        ),
        (
            "pattern P = A as a -> B -> NOT D within 1h\nstream S = P",
            ".where(match_duration_ms > 1500)",
        ),
    ] {
        let condition = conditions.replace(".where", " and ").replace("\n    ", "");
        let condition = condition.trim_start_matches(" and ");
        let emit = "\n    .emit(a: [a.n, timestamp, ".to_string() + condition + "])\n";
        let without = format!("{pattern}{emit}");
        let with = format!("{pattern}\n    {conditions}{emit}");
        let mut let_go = 0;
        for stop in 0..=events.len() {
            let restored = |writes: &str| {
                let mut program = compile(writes);
                for (ms, (kind, fields)) in (0..).step_by(1000).zip(&events[..stop]) {
                    feed(&mut program, kind, ms, fields);
                }
                let snapshot = program.snapshot().unwrap();
                let mut with = compile(&with);
                with.restore(&snapshot).unwrap();
                (
                    go_on(&mut with, &events, stop),
                    go_on(&mut program, &events, stop),
                )
            };
            let (own, meant) = restored(&with);
            assert_eq!(own, meant, "after {stop} events, {with}");
            let (given, pattern_alone) = restored(&without);
            let refused = |a: &Value| a[2] != true;
            assert!(
                !given.iter().any(refused),
                "after {stop} events, {with}: {given:?}"
            );
            let let_through = pattern_alone.iter().filter(|a| !refused(a));
            assert!(
                let_through.clone().all(|a| given.contains(a)),
                "after {stop} events, {with}: {given:?}, not {pattern_alone:?}"
            );
            let_go += pattern_alone.len() - let_through.count();
        }
        assert!(let_go > 0, "{with}");
    }
}
