//! `regex_match` answers as the `regex` crate does, and the evaluation that
//! calls it pays for its search: the same steps on the first event and on
//! any other, on another thread, after a restore. A pattern the program
//! writes costs no evaluation its compile, wherever it is written; one that
//! comes from an event, or is built, costs it to each evaluation that takes
//! it (ADR-009).

use regex::Regex;
use serde_json::json;
use varpulis_engine::{CompileOptions, EvalBudget, Program, Value};

fn compile(source: &str) -> Program {
    Program::check(source).unwrap_or_else(|e| panic!("{e}"));
    Program::compile(source).unwrap_or_else(|e| panic!("{e}"))
}

/// A budget of `steps` steps, and the default bytes.
fn steps(steps: u64) -> EvalBudget {
    EvalBudget::new(steps, EvalBudget::DEFAULT.bytes())
}

/// The `v` the program emits for an event `T` with these fields, or `None`
/// when it emits nothing.
fn emitted(program: &mut Program, fields: &serde_json::Value) -> Option<Value> {
    let emits = program.feed_json("T", fields.to_string().as_bytes());
    let emits = emits.unwrap();
    assert!(emits.len() <= 1, "{fields}");
    emits
        .first()
        .map(|e| e.event.data.get("v").cloned().expect("v"))
}

/// Why `source` is refused, by `check` and by `compile` alike.
fn refused(source: &str) -> String {
    let check = Program::check(source).expect_err("refused").to_string();
    let compile = Program::compile(source).expect_err("refused").to_string();
    assert_eq!(check, compile);
    check
}

/// The least steps with which one evaluation of an event runs to its end:
/// those it takes.
fn taken(program: &mut Program, fields: &serde_json::Value) -> u64 {
    let (mut cut, mut enough) = (0, EvalBudget::DEFAULT.steps());
    while enough - cut > 1 {
        let budget = u64::midpoint(cut, enough);
        program.set_eval_budget(steps(budget));
        match emitted(program, fields) {
            Some(_) => enough = budget,
            None => cut = budget,
        }
    }
    program.set_eval_budget(EvalBudget::DEFAULT);
    enough
}

/// A text of `a` and `b` in no order.
fn a_and_b(length: usize) -> String {
    let mut x = 7_u32;
    let mut next = || {
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        if x & 1 == 0 {
            'a'
        } else {
            'b'
        }
    };
    (0..length).map(|_| next()).collect()
}

/// At each byte of a text of `a` and `b`, this one follows 200 threads.
const DEAR: &str = "(?:a|b)*a(?:a|b){200}$";

#[test]
fn a_search_past_the_budget_is_cut_and_counted() {
    let long = a_and_b(2_000);
    let want = Regex::new(DEAR).unwrap().is_match(&long);
    for (source, compiling) in [
        (
            format!("stream S = T\n    .emit(v: regex_match(s, '{DEAR}'))\n"),
            0,
        ),
        (
            "stream S = T\n    .emit(v: regex_match(s, p))\n".to_string(),
            100_000,
        ),
    ] {
        let options = CompileOptions::new().eval_budget(steps(compiling + 20_000));
        let mut program = Program::compile_with(&source, &options).unwrap();
        let on = |s: &str| json!({"s": s, "p": DEAR});
        assert_eq!(
            emitted(&mut program, &on(&a_and_b(20))),
            Some(Value::Bool(false))
        );
        assert_eq!(program.losses().calls_cut, 0);
        assert_eq!(emitted(&mut program, &on(&long)), None);
        assert_eq!(program.losses().calls_cut, 1);
        // The next one starts with its whole budget.
        assert_eq!(
            emitted(&mut program, &on(&a_and_b(20))),
            Some(Value::Bool(false))
        );
        assert_eq!(program.losses().calls_cut, 1);

        // With enough of it, the search ends.
        program.set_eval_budget(EvalBudget::DEFAULT);
        assert_eq!(emitted(&mut program, &on(&long)), Some(Value::Bool(want)));
    }
}

/// The load evaluates a variable's search. Cut there, it refuses the
/// program, and the error says what a search takes.
#[test]
fn a_search_past_the_budget_at_the_load_refuses_the_program() {
    let long = a_and_b(2_000);
    let source =
        format!("var v = regex_match('{long}', '{DEAR}')\n\nstream S = T\n    .emit(v: 1)\n");
    let options = CompileOptions::new().eval_budget(steps(20_000));
    let why = Program::compile_with(&source, &options).expect_err("cut");
    let why = why.to_string();
    assert!(
        why.contains("regex_match takes those of its search"),
        "{why}"
    );
    compile(&source);
}

/// 200 patterns, in shapes that detection rules use.
fn patterns() -> Vec<String> {
    const NAMES: [&str; 20] = [
        "login", "backup", "update", "report", "invoice", "session", "service", "archive",
        "monitor", "gateway", "printer", "scanner", "balance", "journal", "account", "payment",
        "support", "library", "network", "storage",
    ];
    let shapes = |name: &str| {
        [
            name.to_string(),
            format!(r"(?i)^.*\\{name}\.exe$"),
            format!(r"(?i)\b{name}\b"),
            format!(r"(?i){name}(\.exe)?\s+[-/]\w+"),
            format!(r"(?is)^.*{name}.*http.*$"),
            format!(r"^{name}[0-9]{{1,3}}$"),
            format!(r"(?i)\s-(e|enc|encoded)\s+.*{name}"),
            format!(r"[^\\]{{1,64}}\\{name}"),
            format!(r"(?i){name}\s.*\\(temp|tmp)\\[a-z0-9]{{8}}\.(dll|exe)"),
            format!(r"\w+={name}"),
        ]
    };
    NAMES.iter().flat_map(|name| shapes(name)).collect()
}

/// Lists of patterns the program writes: the engine compiles each once, so
/// an evaluation that takes 200 of them pays for 200 searches.
#[test]
fn a_list_of_patterns_costs_its_searches_from_the_first_event() {
    let patterns = patterns();
    let list = patterns.iter().map(|p| format!("'{p}'"));
    let list = format!(
        "const PATTERNS = [{}]\n",
        list.collect::<Vec<_>>().join(", ")
    );
    let hits = "    var hits = []\n    for p in LIST:\n        if regex_match(s, p):\n            \
                hits := push(hits, p)\n    return hits\n";
    let programs = [
        "stream S = T\n    .emit(v: PATTERNS.filter(p => regex_match(s, p)))\n".to_string(),
        format!(
            "fn hits(s: str) -> [str]:\n{}stream S = T\n    .emit(v: hits(s))\n",
            hits.replace("LIST", "PATTERNS")
        ),
        format!(
            "fn hits(s: str, ps: [str]) -> [str]:\n{}stream S = T\n    \
             .emit(v: hits(s, PATTERNS))\n",
            hits.replace("LIST", "ps")
        ),
    ];
    let texts = [
        r"C:\Tools\Backup.exe -enc c2VydmljZQ== library",
        r#"account=payment for "réseau" and Network\storage http://example.com/"#,
        r"report.exe /quiet C:\Users\Public\Temp\0a1b2c3d.dll",
        "journal42",
        "nothing of note",
    ]
    .map(|s| json!({ "s": s }));
    let regexes: Vec<_> = patterns.iter().map(|p| Regex::new(p).unwrap()).collect();
    for source in programs {
        let source = list.clone() + &source;
        let mut program = compile(&source);
        for text in &texts {
            let s = text["s"].as_str().unwrap();
            let hit = patterns.iter().zip(&regexes).filter(|(_, r)| r.is_match(s));
            let hit: Vec<_> = hit.map(|(p, _)| Value::str(p)).collect();
            assert_eq!(emitted(&mut program, text), Some(Value::array(hit)), "{s}");
        }
        assert_eq!(
            program.losses(),
            Default::default(),
            "nothing cut nor left out"
        );

        // What an event takes, once the program has read others: as much as
        // on a program that has read none.
        let taken = taken(&mut program, &texts[0]);
        assert!(taken < EvalBudget::DEFAULT.steps() / 2, "{taken} steps");
        for (budget, passes) in [(taken, true), (taken - 1, false)] {
            let options = CompileOptions::new().eval_budget(steps(budget));
            let mut program = Program::compile_with(&source, &options).unwrap();
            for turn in ["first", "second"] {
                let passed = emitted(&mut program, &texts[0]).is_some();
                assert_eq!(passed, passes, "the {turn}, with {budget} steps");
            }
        }
    }
}

/// A pattern whose compile costs more than an evaluation has costs none to
/// the program that writes it, wherever that is: each program here writes it
/// in one place. Built, it cuts the evaluation.
#[test]
fn a_pattern_is_the_programs_wherever_the_program_writes_it() {
    let emit = |v: &str| format!("stream S = T\n    .emit(v: {v})\n");
    let function = |argument: &str, body: &str| {
        let call = emit(&format!("f(s, {argument})"));
        format!("fn f(s: str, p: str) -> bool:\n{body}\n{call}")
    };
    let programs = [
        format!("const P = 'LARGE'\n{}", emit("regex_match(s, P)")),
        format!(
            "const P = 'LARGE'\nconst ALL = {{deep: [['b'], [P]]}}\n{}",
            emit("ALL.deep[1].map(p => regex_match(s, p))[0]")
        ),
        emit("regex_match(s, ['b', 'LARGE'][1])"),
        emit("['LARGE'].map(p => regex_match(s, p))[0]"),
        emit("regex_match(s, {'a': 'LARGE'}['a'])"),
        emit("regex_match(s, {'LARGE': 1}.keys()[0])"),
        emit("s.regex_match(if len(s) > 0 then 'LARGE' else 'b')"),
        function("'LARGE'", "    return regex_match(s, p)\n"),
        function(
            "'b'",
            "    var q = p\n    q := 'LARGE'\n    return regex_match(s, q)\n",
        ),
        function(
            "'b'",
            "    for q in ['LARGE']:\n        return regex_match(s, q)\n    return false\n",
        ),
        "stream R = T\n    .select(s: s, p: 'LARGE')\n\nstream S = R\n    \
         .emit(v: regex_match(s, p))\n"
            .to_string(),
        // The load evaluates it, as any other evaluation.
        format!(
            "var v = regex_match('abcdefgh', 'LARGE')\n{}",
            emit("s.len() == 8")
        ),
    ];
    let event = json!({"s": "abcdefgh"});
    for source in programs {
        let source = source.replace("LARGE", r"\w{8}");
        let v = emitted(&mut compile(&source), &event);
        assert_eq!(v, Some(Value::Bool(true)), "{source}");
    }
    // The same pattern, built of what the event holds.
    let built = r"stream S = T
    .where(regex_match(s, '\w{' + to_string(len(s)) + '}'))
    .emit(v: 1)
";
    let mut built = compile(built);
    assert_eq!(emitted(&mut built, &event), None);
    assert_eq!(built.losses().calls_cut, 1);
}

/// The same evaluation takes the same steps wherever and whenever it runs,
/// for a pattern of the program and for one of the event.
#[test]
fn an_evaluation_takes_the_same_steps_after_others_on_another_thread_and_after_a_restore() {
    let source =
        "stream S = T\n    .where(regex_match(s, '(?i)\\bend(ing)?\\b.*[0-9]{2,}$'))\n    \
                  .emit(v: regex_match(s, p))\n";
    let event = json!({"s": "at the End of day 27", "p": r"(?i)\bDAY\s+\d+"});
    let mut program = compile(source);
    let first = taken(&mut program, &event);
    for i in 0..300 {
        let other = json!({"s": format!("à la fin, the end {i}{i}"), "p": format!("[a-e]+{i}")});
        emitted(&mut program, &other);
    }
    assert_eq!(taken(&mut program, &event), first, "after others");

    let snapshot = program.snapshot().unwrap();
    let again = event.clone();
    let restored = std::thread::spawn(move || {
        let mut program = compile(source);
        let new = taken(&mut program, &again);
        program.restore(&snapshot).unwrap();
        (new, taken(&mut program, &again))
    });
    assert_eq!(restored.join().unwrap(), (first, first));
}

/// Fields that hold patterns: each evaluation pays the compile of its own.
#[test]
fn a_pattern_of_an_event_costs_its_compile_at_each_evaluation() {
    let mut program = compile("stream S = T\n    .emit(v: regex_match(s, p))\n");
    let event = json!({"s": "user-17", "p": "^user-[0-9]+$"});
    let of_the_event = taken(&mut program, &event);
    let written = "stream S = T\n    .emit(v: regex_match(s, '^user-[0-9]+$'))\n";
    let of_the_program = taken(&mut compile(written), &event);
    let bytes = "^user-[0-9]+$".len() as u64;
    assert!(
        of_the_event > of_the_program + 256 * bytes,
        "{of_the_event}, {of_the_program}"
    );
    assert!(of_the_event < 20_000, "{of_the_event} steps");

    // The other cases of its letters, and the classes in its classes, cost
    // what they hold.
    let before = program.losses();
    for p in [
        r"(?i)[\pL0-9]+",
        "(?i)[[a-z]_]+$",
        r"(?i:error)\s+[\pL_]+",
        r"(?i)^[^\s,]+\s[\W_NAME]+$",
    ] {
        let event = json!({"s": "ERROR name_", "p": p});
        let v = emitted(&mut program, &event);
        assert_eq!(v, Some(Value::Bool(true)), "{p}");
    }
    assert_eq!(program.losses(), before);

    // The text of the event that the program writes too is the program's.
    let both = "stream S = T\n    .where(regex_match(s, '^user-[0-9]+$'))\n    \
                .emit(v: regex_match(s, p))\n";
    assert_eq!(taken(&mut compile(both), &event), of_the_program);
}

/// A pattern of an event that costs more than the evaluation has is cut; one
/// past what such a pattern may compile to has no value, whatever is left.
/// Each is counted.
#[test]
fn a_pattern_of_an_event_past_a_limit_has_no_value_and_is_counted() {
    let mut program = compile("stream S = T\n    .where(regex_match(s, p))\n    .emit(v: 1)\n");
    let event = json!({"s": "abc", "p": r"\w{12}"});
    assert_eq!(emitted(&mut program, &event), None);
    assert_eq!(program.losses().calls_cut, 1);

    program.set_eval_budget(steps(10_000_000));
    assert_eq!(emitted(&mut program, &event), None);
    let losses = program.losses();
    assert_eq!((losses.calls_cut, losses.filters_without_value), (1, 1));

    // The program may write it.
    let mut program = compile("stream S = T\n    .emit(v: regex_match(s, '\\w{12}'))\n");
    assert_eq!(emitted(&mut program, &event), Some(Value::Bool(false)));
    assert_eq!(program.losses(), Default::default());
}

/// A text of a list that does not compile has no value, at each call of it,
/// and the others answer.
#[test]
fn a_text_of_a_list_that_does_not_compile_has_no_value() {
    let source = "fn hits(s: str) -> [str]:\n    var hits = []\n    \
                  for p in ['(open', 'a+', 'b+', 'c$']:\n        if regex_match(s, p):\n            \
                  hits := push(hits, p)\n    return hits\n\nstream S = T\n    \
                  .emit(v: hits(s), none: regex_match(s, '(' + s))\n";
    let mut program = compile(source);
    for turn in 1..=2 {
        let v = emitted(&mut program, &json!({"s": "caab"}));
        assert_eq!(
            v,
            Some(Value::array(vec![Value::str("a+"), Value::str("b+")]))
        );
        assert_eq!(program.losses().values_left_out, turn, "`none`");
    }
}

/// Patterns whose compile costs as much as it may, for the time it takes: a
/// class by name and value is priced as the dearest of them.
fn dear(n: usize) -> impl Iterator<Item = String> {
    let classes = r"\p{sc=Ogham}".repeat(5_000);
    (0..n).map(move |i| format!("(?:{classes}){{0}}{i}"))
}

#[test]
fn the_patterns_of_a_program_have_a_limit_together() {
    let calls = |n, times| {
        let patterns = (0..times).flat_map(|_| dear(n)).enumerate();
        let calls =
            patterns.map(|(i, p)| format!("stream S{i} = T\n    .where(regex_match(s, '{p}'))\n"));
        calls.collect::<String>()
    };
    // Each counts once, however many calls take it.
    compile(&calls(6, 2));
    let why = refused(&calls(7, 1));
    assert!(why.contains("E052"), "{why}");
    assert!(
        why.contains("more than 2147483648 steps to compile together"),
        "{why}"
    );
    assert!(why.contains("number 7 of 7"), "{why}");
}

/// Where a call takes its pattern from a value, each text the program writes
/// may be one, and all of them count. The first of those calls is named.
#[test]
fn the_texts_of_a_program_count_where_a_call_takes_its_pattern_from_a_value() {
    let list = dear(7).map(|p| format!("'{p}'")).collect::<Vec<_>>();
    let source = |first: &str, second: &str| {
        format!(
            "stream S = T\n    .where(s in [{}])\n    .where(regex_match(s, {first}))\n    \
             .emit(v: s.regex_match({second}))\n",
            list.join(", ")
        )
    };
    compile(&source("'a+'", "'b+'"));
    let why = refused(&source("p", "q"));
    // The line of the call, why every text counts, and how many there are.
    let said =
        "3:5: error[E052] this regex_match takes its pattern from a value, so each of the 7 \
                texts";
    assert!(why.starts_with(said), "{why}");
}
