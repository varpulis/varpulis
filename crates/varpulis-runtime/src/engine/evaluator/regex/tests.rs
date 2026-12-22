//! The search against the `regex` crate, which says what each one answers,
//! and what it pays; then where the patterns live.

use varpulis_parser::parse;

use super::*;
use crate::engine::EvalBudget;

/// More steps than any search here takes.
const PLENTY: u64 = 1 << 40;

fn compiled(pattern: &str, prefix: bool) -> Regex {
    let compiler = Compiler::new(regexes::MAX_WRITTEN_BYTES);
    let mut left = PLENTY;
    Regex::new(&compiler, pattern, prefix, &mut left)
        .unwrap_or_else(|why| panic!("{pattern:?}: {why}"))
}

/// What a search answers with `budget` steps, and those it takes.
fn run(regex: &Regex, table: &mut Table, text: &str, budget: u64, own: u64) -> (Option<bool>, u64) {
    let mut left = budget;
    let found = regex.search(table, text, &mut left, own).ok();
    (found, budget - left)
}

/// Checks that a search answers as the `regex` crate does, and takes the
/// same steps whatever the table holds: nothing, the steps of this text, or
/// those of others (`warm`). With fewer steps it stops at the same place.
fn check(regex: &Regex, oracle: &::regex::Regex, warm: &mut Table, text: &str, own: u64) {
    let said = format!("{oracle:?} on {text:?}, own {own}");
    let mut cold = Table::default();
    let first = run(regex, &mut cold, text, PLENTY, own);
    assert_eq!(first.0, Some(oracle.is_match(text)), "{said}");
    assert_eq!(
        run(regex, &mut cold, text, PLENTY, own),
        first,
        "again: {said}"
    );
    assert_eq!(run(regex, warm, text, PLENTY, own), first, "warm: {said}");
    assert_eq!(run(regex, warm, text, first.1, own), first, "just: {said}");
    for budget in [first.1 - 1, first.1 / 2, first.1 / 3] {
        let short = run(regex, &mut Table::default(), text, budget, own);
        assert_eq!(short.0, None, "{said}, {budget} steps");
        assert_eq!(run(regex, warm, text, budget, own), short, "cut: {said}");
    }
}

/// Numbers in a fixed order that looks random.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) as usize % n
    }

    fn of(&mut self, from: &[&'static str]) -> &'static str {
        from[self.below(from.len())]
    }
}

const ATOMS: &[&str] = &[
    "a", "b", "ab", "é", "日", ".", r"\w", r"\W", r"\s", r"\d", "[^a]", "[a-c]", "[é-ü]", r"\\",
    "A", "_", "k", r"\pL", "=", r"\n", "(?s:.)", "x",
];
const LOOKS: &[&str] = &[
    "^",
    "$",
    r"\b",
    r"\B",
    "(?m:^)",
    "(?m:$)",
    r"(?-u:\b)",
    r"(?-u:\B)",
    "(?R:$)",
    "(?Rm:^)",
    "(?Rm:$)",
    r"\b{start}",
    r"\b{end}",
    r"\b{start-half}",
    r"\b{end-half}",
    r"(?-u:\b{start-half})",
    r"(?-u:\b{end-half})",
    r"\A",
    r"\z",
];
const REPEATS: &[&str] = &["*", "+", "?", "*?", "+?", "{2}", "{0,3}", "{1,8}", "{3,}"];
const CHARACTERS: &[&str] = &[
    "a",
    "b",
    "a",
    "b",
    "c",
    "x",
    "é",
    "É",
    "日",
    " ",
    "\n",
    "\r",
    "\r\n",
    "_",
    "\\",
    "1",
    "=",
    "A",
    "K",
    "\u{212A}",
    "\u{1F600}",
    "ab",
    "{",
    "~",
    "\u{7f}",
];

fn pattern(rng: &mut Rng, depth: usize) -> String {
    let parts = |rng: &mut Rng, between: &str| {
        let parts = 2 + rng.below(3);
        let parts: Vec<_> = (0..parts).map(|_| pattern(rng, depth - 1)).collect();
        parts.join(between)
    };
    match rng.below(if depth == 0 { 6 } else { 12 }) {
        0..=3 => rng.of(ATOMS).into(),
        4 => rng.of(LOOKS).into(),
        5 => String::new(),
        6..=8 => parts(rng, ""),
        9 => format!("(?:{})", parts(rng, "|")),
        10 => format!("(?:{}){}", pattern(rng, depth - 1), rng.of(REPEATS)),
        _ => format!("(?i:{})", pattern(rng, depth - 1)),
    }
}

fn text(rng: &mut Rng) -> String {
    let ascii = rng.below(2) == 0;
    let characters = [0, 1, 2, 3, 5, 9, 20, 60][rng.below(8)];
    let mut one = || loop {
        let c = rng.of(CHARACTERS);
        if !ascii || c.is_ascii() {
            return c;
        }
    };
    (0..characters).map(|_| one()).collect()
}

/// Every look-around, class and repetition, over texts with every kind of
/// byte they tell apart. A search that keeps nothing (`own` 0) walks alone;
/// one that keeps little leaves its table on the way.
#[test]
fn a_search_answers_as_the_library_and_pays_the_same_on_any_table() {
    let mut rng = Rng(42);
    let (mut searches, mut matches) = (0, 0);
    for i in 0..3_000 {
        let pattern = pattern(&mut rng, 1 + i % 4);
        let Ok(oracle) = ::regex::Regex::new(&pattern) else {
            let compiler = Compiler::new(regexes::MAX_WRITTEN_BYTES);
            let refused = compiler.compile(&pattern, &mut u64::MAX.clone());
            assert!(refused.is_err(), "{pattern:?} compiles here alone");
            continue;
        };
        let regex = compiled(&pattern, i % 5 > 0);
        let own = [OWN, 3_000, 300, 0][i % 4];
        let mut warm = Table::default();
        for _ in 0..8 {
            let text = text(&mut rng);
            check(&regex, &oracle, &mut warm, &text, own);
            searches += 1;
            matches += usize::from(oracle.is_match(&text));
        }
    }
    // Both answers, and often.
    assert!(searches > 20_000, "{searches}");
    assert!((searches / 3..searches).contains(&matches), "{matches}");
}

/// The patterns of the documentation, and the kinds a detection rule uses.
const USUAL: &[&str] = &[
    "^admin.*",
    "^node-[0-9]+$",
    r"^\d{1,3}(\.\d{1,3}){3}$",
    r"(?i)^[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}$",
    r"(?is)^.*\\temp\\.*\.(exe|dll|ps1)$",
    r"(?i)\s-(e|enc|encodedcommand)\s+[a-z0-9+/=]{16,}",
    r"\\[0-9a-f]{8}\.tmp$",
    r"^(?:https?|ftp)://[^/\s]+/",
    r"\b(?:failed|refused|denied)\b",
    r"(?i)\bpassword\s*[:=]",
    r"\w{1,64}\s*=\s*\w{1,64}",
    r"[^\\]{1,256}$",
    r"(\d+)-(\d+)-(\d+)T(\d+):(\d+)",
    "error|warning|critical",
    "(?m)^#.*$",
    "",
];

#[test]
fn usual_patterns_answer_as_the_library() {
    let texts = [
        "",
        "admin",
        "administrator on node-17",
        "node-17",
        "192.168.10.254",
        "first.last@example.com",
        "C:\\Users\\é\\Temp\\setup.EXE",
        "shell.exe -nop -enc SQBFAFgAIAAoAE4AZQB3AC0ATwBiAGoAZQBjAHQA",
        "C:\\Windows\\0a1b2c3d.tmp",
        "https://example.com/a?b=c",
        "login refused: Password = \"été\"",
        "2026-12-22T10:00:00Z warning\n# comment\nend",
        "naïve denied",
        "a denied\u{301}",
    ];
    for pattern in USUAL {
        let oracle = ::regex::Regex::new(pattern).unwrap();
        for prefix in [true, false] {
            let regex = compiled(pattern, prefix);
            for own in [OWN, 0] {
                let mut warm = Table::default();
                for text in texts {
                    check(&regex, &oracle, &mut warm, text, own);
                }
            }
        }
    }
}

/// What some searches take, to the step, on any machine. The first: 8 for
/// the search, 7 for the six bytes and the end of the text, and for three
/// steps of the walk, 8 each for the position, 35 each for what the table
/// keeps, and 2, 3 and 4 for the NFA states they look at.
#[test]
fn a_search_takes_these_steps() {
    let searches = [
        ("^[a-f]+$", "abcdef", 153),
        (
            r"(?i)\\temp\\.*\.exe$",
            r"C:\Users\Public\Temp\setup.exe",
            1_414,
        ),
        ("error|warning|critical", "2026-12-23 no error", 383),
        (r"\w{1,8}\s*=\s*[0-9]+", "session opened, user = 17", 2_410),
        // Beside the letters that are not ASCII, it walks.
        (r"\b\w+ied\b", "accès refusé à l'hôte: denied", 2_842),
        // The empty match inside `é` is none.
        (r"(?-u:\B)", "aéa", 264),
    ];
    let took = searches.map(|(pattern, text, _)| {
        let regex = compiled(pattern, true);
        let (_, steps) = run(&regex, &mut Table::default(), text, PLENTY, OWN);
        (pattern, text, steps)
    });
    assert_eq!(took, searches);
}

/// A match between two bytes of one character is none. The search goes on
/// after it: it reads the text once, however many there are.
#[test]
fn an_empty_match_inside_a_character_is_none() {
    let pattern = r"(?-u:\B)";
    let (regex, oracle) = (
        compiled(pattern, true),
        ::regex::Regex::new(pattern).unwrap(),
    );
    let (many, last) = (
        format!("{}a", "aé".repeat(500)),
        format!("{}aéa", "a ".repeat(500)),
    );
    let mut warm = Table::default();
    for (text, matches) in [
        ("aéa", false),
        ("aéé", true),
        (&many, false),
        (&last, false),
    ] {
        check(&regex, &oracle, &mut warm, text, OWN);
        let (found, steps) = run(&regex, &mut warm, text, PLENTY, OWN);
        assert_eq!(found, Some(matches), "{text}");
        if text.len() > 1_000 {
            assert!(steps < 4 * text.len() as u64, "{steps} steps");
        }
    }
}

/// The literals a pattern starts with decide whether a search skips to them
/// and what it takes, not what this processor finds them with.
#[test]
fn a_search_skips_to_literals_that_are_easy_to_find() {
    let text = "nothing here. ".repeat(160);
    let steps = |pattern: &str| {
        let regex = compiled(pattern, true);
        let (found, steps) = run(&regex, &mut Table::default(), &text, PLENTY, OWN);
        assert_eq!(found, Some(false), "{pattern}");
        steps
    };
    let skipped = SEARCH + SKIP + (text.len() / SKIPPED) as u64;
    for pattern in ["x+", "[xyz]", "denied", "failed|refused|denied"] {
        assert_eq!(steps(pattern), skipped, "{pattern}");
    }
    // Too short, or too many: it reads each byte.
    for pattern in ["x|yz", "[0-9]{3}", "[u-z]{3}"] {
        assert!(steps(pattern) > text.len() as u64, "{pattern}");
    }
}

/// One letter that is not ASCII leaves the rest of the text to the table:
/// the search takes about the steps of the text's length, not of its length
/// times the pattern's size.
#[test]
fn a_word_boundary_beside_a_letter_that_is_not_ascii_walks_there_alone() {
    let pattern = r"\b(?:failed|refused|denied)\b";
    let (regex, oracle) = (
        compiled(pattern, false),
        ::regex::Regex::new(pattern).unwrap(),
    );
    let plain = "nothing to say. ".repeat(256);
    let accent = plain.replacen("say", "saÿ", 1);
    let end = format!("{accent}é denied");
    let mut warm = Table::default();
    for text in [&plain, &accent, &end] {
        check(&regex, &oracle, &mut warm, text, OWN);
        let steps = run(&regex, &mut Table::default(), text, PLENTY, OWN).1;
        assert!(steps < 2 * text.len() as u64, "{steps} steps");
        let alone = run(&regex, &mut Table::default(), text, PLENTY, 0).1;
        assert!(alone > 8 * steps, "{alone} steps alone, {steps} not");
    }
}

/// A text of `a` and `b` in an order that looks random.
fn a_and_b(length: usize) -> String {
    let mut rng = Rng(7);
    (0..length).map(|_| rng.of(&["a", "b"])).collect()
}

/// The states of this pattern double with each repetition: a search meets
/// new ones at each byte.
#[test]
fn a_search_keeps_a_megabyte_at_most_and_gives_it_back() {
    let pattern = "(?:a|b)*a(?:a|b){14}$";
    let (regex, oracle) = (
        compiled(pattern, true),
        ::regex::Regex::new(pattern).unwrap(),
    );
    let long = a_and_b(6_000);
    let mut table = Table::default();
    check(&regex, &oracle, &mut table, &long, OWN);
    assert_eq!(table.bytes(), 0, "past {TABLE_BYTES} bytes, all of it");
    check(&regex, &oracle, &mut table, &long[..60], OWN);
    assert!(
        (1..=TABLE_BYTES).contains(&table.bytes()),
        "{} bytes, for the next search",
        table.bytes()
    );

    // As `Regex::search` runs it, before it gives the table back.
    table.begin();
    let mut walk = Walk::default();
    walk.fit(regex.nfa.states().len());
    let mut left = PLENTY;
    let mut search = Search {
        regex: &regex,
        table: &mut table,
        walk: &mut walk,
        text: long.as_bytes(),
        left: &mut left,
        own: OWN,
    };
    search.run(&long).unwrap();
    assert_eq!(search.own, 0, "it walked");
    let held = table.bytes();
    assert!((TABLE_BYTES..3 << 20).contains(&held), "{held} bytes");
}

/// The steps `is_match` takes as one evaluation, and its answer.
fn evaluate(text: &str, pattern: &str) -> (Option<bool>, u64) {
    budget::refill();
    let before = budget::steps_left();
    let found = is_match(text, pattern);
    (found, before - budget::steps_left())
}

/// What the thread keeps of the patterns built from values, checked: its
/// count of bytes is theirs.
fn kept() -> (usize, Vec<String>) {
    let built = BUILT.take().unwrap_or_default();
    let patterns = built.patterns.iter();
    let bytes = patterns.map(|(pattern, kept)| kept.bytes(pattern)).sum();
    assert_eq!(built.bytes, bytes);
    let patterns = built.patterns.iter().map(|(p, _)| p.to_string()).collect();
    BUILT.set(Some(built));
    (bytes, patterns)
}

#[test]
fn a_pattern_from_a_value_pays_its_compile_once_an_evaluation() {
    let (text, pattern) = ("the end of the day", r"(?i)\bEND\b");
    let cold = evaluate(text, pattern);
    assert_eq!(cold.0, Some(true));
    assert_eq!(kept().1, [pattern]);
    assert_eq!(evaluate(text, pattern), cold, "the thread had it");
    let elsewhere = std::thread::spawn(move || evaluate(text, pattern));
    assert_eq!(elsewhere.join().unwrap(), cold, "on another thread");

    // A second time in the evaluation, the search alone.
    budget::refill();
    let start = budget::steps_left();
    is_match(text, pattern);
    let first = start - budget::steps_left();
    is_match(text, pattern);
    let second = start - first - budget::steps_left();
    assert_eq!(first, cold.1);
    assert!(second * 10 < first, "{second} steps after {first}");
    let price = first - second;
    assert!(
        price > 256 * pattern.len() as u64,
        "{price} steps to compile"
    );
}

/// A pattern that does not compile has no value, and pays as much as often.
#[test]
fn a_pattern_from_a_value_that_does_not_compile_pays_the_same_each_time() {
    for pattern in ["(open", "(?=a)", r"(\w)\1", "*"] {
        let cold = evaluate("a", pattern);
        assert_eq!(cold.0, None);
        assert!(cold.1 >= 256 * pattern.len() as u64, "{cold:?}");
        assert_eq!(evaluate("a", pattern), cold, "{pattern}");
    }
}

/// Out of steps, at any place, a call takes all that were left: its input
/// event is charged as much by a thread that has the pattern as by one that
/// compiles it.
#[test]
fn a_call_past_its_steps_takes_them_all() {
    let (text, pattern) = ("the end of the day", r"(?i)\bEND\b");
    let all = evaluate(text, pattern).1;
    for steps in [0, 1, 700, all / 2, all - 40, all - 1, all] {
        // The answer, and what the input event is charged.
        let call = move || {
            let _event = budget::begin_input(Some(EvalBudget::new(PLENTY, 1 << 20)));
            let found = {
                let _budget = budget::enter(EvalBudget::new(steps, 1 << 20));
                evaluate(text, pattern).0
            };
            budget::settle();
            // The next evaluation may take what the event has left.
            let _budget = budget::enter(EvalBudget::new(u64::MAX, 1 << 20));
            budget::refill();
            (found, PLENTY - budget::steps_left())
        };
        let want = ((steps == all).then_some(true), steps);
        assert_eq!(call(), want, "the thread has the pattern");
        let cold = std::thread::spawn(call).join().unwrap();
        assert_eq!(cold, want, "it compiles it");
    }
}

/// `n` patterns of about 60 KiB of compiled form each.
fn large(n: usize) -> impl Iterator<Item = String> {
    (0..n).map(|i| format!(r"\w\w\w{i}"))
}

#[test]
fn a_thread_forgets_the_oldest_patterns_past_its_bytes() {
    let mut most = 0;
    for pattern in large(120) {
        assert_eq!(evaluate("abc", &pattern).0, Some(false));
        let (bytes, patterns) = kept();
        assert!(bytes <= BUILT_BYTES, "{bytes} bytes");
        assert_eq!(patterns.last(), Some(&pattern));
        most = most.max(bytes);
    }
    assert!(most > BUILT_BYTES / 2, "{most} bytes at most");
    let (_, patterns) = kept();
    let last: Vec<_> = large(120).skip(120 - patterns.len()).collect();
    assert_eq!(patterns, last);

    // One used again is not the oldest.
    evaluate("abc", &patterns[0]);
    evaluate("abc", r"\w\w\wa");
    let now = kept().1;
    assert!(now.contains(&patterns[0]) && !now.contains(&patterns[1]));
}

/// An evaluation with a large budget may take more patterns than a thread
/// keeps: it pays for each once all the same, so none goes before its end.
#[test]
fn a_pattern_paid_for_stays_until_the_evaluation_ends() {
    let _budget = budget::enter(EvalBudget::new(PLENTY, 1 << 20));
    budget::refill();
    let steps = || {
        let before = budget::steps_left();
        for pattern in large(120) {
            is_match("abc", &pattern);
        }
        before - budget::steps_left()
    };
    let (first, second) = (steps(), steps());
    assert!(second * 100 < first, "{second} steps after {first}");
    assert!(kept().0 > BUILT_BYTES);
    evaluate("abc", "a");
    assert!(kept().0 <= BUILT_BYTES);
}

/// A pattern the thread's patterns do not take.
#[test]
fn a_pattern_from_a_value_past_a_limit_has_no_value() {
    let _budget = budget::enter(EvalBudget::new(PLENTY, 1 << 20));
    let long = "a".repeat(regexes::MAX_PATTERN_BYTES + 1);
    let deep = format!("{}a{}", "(".repeat(300), ")".repeat(300));
    for pattern in [r"\w{10}", &long, &deep] {
        assert_eq!(evaluate("a", pattern).0, None);
    }
    for pattern in [r"\w{6}", "[a-z0-9]{100}", &deep[60..541]] {
        assert_eq!(evaluate("a", pattern).0, Some(pattern.contains("(a)")));
    }
}

fn written(program: &str) -> Arc<Written> {
    let mut written = Written::default();
    written.add(&parse(program).unwrap()).unwrap();
    Arc::new(written)
}

/// The patterns a program writes cost an evaluation their search alone, from
/// the first: an argument of a call, and a text of a list.
#[test]
fn a_pattern_the_program_writes_costs_its_search() {
    let program = written(
        "stream S = E\n    .where(regex_match(s, '^[a-f]+$'))\n    \
         .where(['[0-9]{8}', '(open'].filter(p => regex_match(s, p)).len() > 0)\n",
    );
    let _program = enter(&program);
    let table = |pattern: &str| {
        let form = program.0.get(pattern)?.get()?;
        Some(form.table.lock().unwrap().bytes())
    };
    assert_eq!(table("^[a-f]+$"), Some(0), "compiled by the load");
    assert!(program.0["[0-9]{8}"].get().is_none(), "not used yet");
    for (pattern, text) in [("^[a-f]+$", "abcdef"), ("[0-9]{8}", "on 20261222")] {
        let first = evaluate(text, pattern);
        let alone = run(
            &compiled(pattern, true),
            &mut Table::default(),
            text,
            PLENTY,
            OWN,
        );
        assert_eq!(first, alone, "{pattern}");
        assert_eq!(evaluate(text, pattern), first);
        assert!(table(pattern) > Some(0), "{pattern}");
        // With its table out of reach.
        let form = program.0[pattern].get().unwrap();
        let _held = form.table.lock().unwrap();
        assert_eq!(evaluate(text, pattern), first);
    }
    // It has no compiled form, and says so for nothing.
    assert_eq!(evaluate("a", "(open"), (None, 0));
    // Any other is built.
    assert!(evaluate("a", "^[a-e]+$").1 > 2_000);
    assert_eq!(kept().1, ["^[a-e]+$"]);
}

/// The load refuses a pattern that does not compile, used before or not.
#[test]
fn the_load_refuses_a_literal_that_does_not_compile() {
    let of_a_list =
        "stream S = E\n    .where(['(open'].filter(p => regex_match(s, p)).len() > 0)\n";
    let literal = parse("stream T = E\n    .where(regex_match(s, '(open'))\n").unwrap();
    let mut program = written(of_a_list);
    {
        let _program = enter(&program);
        assert_eq!(evaluate("a", "(open"), (None, 0));
    }
    let why = Arc::make_mut(&mut program).add(&literal).unwrap_err();
    assert!(why.contains("does not compile: unclosed group"), "{why}");
    assert_eq!(Written::default().add(&literal), Err(why));
}

/// Each engine of a thread has its own patterns.
#[test]
fn the_patterns_of_a_program_are_its_engines() {
    let (outer, inner) = (
        written("stream S = E\n    .where(regex_match(s, 'a+'))\n"),
        written("stream S = E\n    .where(regex_match(s, 'b+'))\n"),
    );
    let free = |pattern| evaluate("ab", pattern).1 < 200;
    let _outer = enter(&outer);
    assert!(free("a+") && !free("b+"));
    {
        let _inner = enter(&inner);
        assert!(free("b+") && !free("a+"));
    }
    assert!(free("a+") && !free("b+"));
}
