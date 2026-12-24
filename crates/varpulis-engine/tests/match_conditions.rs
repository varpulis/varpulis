//! A condition after a pattern says which event the run takes, in whatever form
//! it is written and wherever the pattern is. One that only the match can answer
//! filters it, and `check` warns where it may lose the event that passes (W039).

use serde_json::{json, Value};
use varpulis_engine::Program;
use varpulis_runtime::sase::INDEX_ON_RUNS;

const HEAD: &str = "\
const LIMIT = 500
const FLOORS = {FR: 100, BE: 600}
fn same(x: str, y: str) -> bool:
    return x == y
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

/// The `a` of each result, for `events` a second apart, and an alarm two hours
/// later: what waits for the end of an hour has come.
fn run(vpl: &str, events: &[(&str, &str)]) -> Vec<Value> {
    let mut program = compile(vpl);
    let at = (0..).step_by(1000).zip(events.iter().copied());
    at.chain([(7_200_000, ("Alarm", "\"n\": 0"))])
        .flat_map(|(ms, (kind, fields))| feed(&mut program, kind, ms, fields))
        .collect()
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
        "pattern P = Login as l or Logout as t within 1h\nstream S = P\n    .where(l.lim == 1)",
        // Under `.strict()` a run takes the next event, or ends.
        "stream S = Login as l -> Transfer as t\n    .strict()\n    .where(first(t).user == l.user)",
        "stream S = Login as l -> Transfer as t\n    .stnm()\n    .where(l.lim > 200)",
        // Two streams that sort the matches of a third.
        "stream M = Login as l -> Transfer as t\n    .within(1h)\nstream T = M\n    \
         .where(t.amount <= 600)\nstream S = M\n    .where(t.amount > 600)",
    ] {
        let program = format!("{HEAD}{program}\n    .emit(a: t.amount)\n");
        assert!(!is_warned_about(&program), "{program}");
    }
}

/// Each event that starts a run has its own, and a condition on it loses none. Not
/// under `.stnm()`, where an event that a run takes starts none: there `check` warns.
#[test]
fn a_condition_on_the_first_event_loses_none_but_under_stnm() {
    let events = [
        ("Failed", r#""n": 1, "ip": "ours""#),
        ("Failed", r#""n": 2, "ip": "theirs""#),
        ("Failed", r#""n": 3, "ip": "theirs""#),
        ("Success", "\"n\": 4"),
    ];
    let with = |first: &str, operators: &str| {
        let program = format!(
            "stream S = {first} as f -> all Failed as more -> Success as s\n    .within(1h)\n    \
             .longest(){operators}\n    .emit(a: [f.n, count(more)])\n"
        );
        (run(&program, &events), is_warned_about(&program))
    };
    let after = "\n    .where(f.ip == \"theirs\")";
    let found = vec![json!([2, 1])];
    assert_eq!(with("Failed", after), (found.clone(), false));
    let under_stnm = format!("\n    .stnm(){after}");
    assert_eq!(with("Failed", &under_stnm), (Vec::new(), true));
    let on_the_step = with("Failed where ip == \"theirs\"", "\n    .stnm()");
    assert_eq!(on_the_step, (found, false));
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

/// A closure's event is the last of its match, which a run holds when a later
/// step takes its own: under `.longest()`, as in a trend. Where each event of the
/// closure has a match, what a field of it holds is read on that match.
#[test]
fn a_later_step_is_compared_with_the_last_event_of_a_closure() {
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
    }
    let given = with("all B as b", ".each()", "c.k.id == b.k.id");
    assert_eq!(given, (vec![json!([1, 1])], true));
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
            "write the condition in that step's `where`: `who.id == l.who.id`",
            "stream S = Login as l -> Transfer where who.id == l.who.id \
             and timestamp - l.timestamp > 1000 as t\n    .print(\"seen\")"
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
            format!("{pattern}\n    .where(t.user == l.user)"),
            "write the condition in that step's `where`, in the pattern",
            "pattern P = Login as l -> (Transfer where user == l.user as t or Logout as o) \
             within 1h\nstream S = P"
                .to_string(),
        ),
    ] {
        let of = |program: &str| format!("{HEAD}{program}\n    .emit(a: {})\n", if program.contains("as m") { "m.t.amount" } else { "t.amount" });
        let events = [
            ("Login", r#""user": "ann", "who": {"id": "ann"}, "lim": 100"#),
            ("Transfer", r#""user": "bob", "who": {"id": "bob"}, "lim": 100, "amount": 550"#),
            ("Transfer", r#""user": "ann", "who": {"id": "ann"}, "lim": 100, "amount": 700"#),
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
