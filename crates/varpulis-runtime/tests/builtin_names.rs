//! The checker's list of built-in functions is the evaluator's, both ways.
//!
//! They drifted apart once: the checker listed `to_lower`, `concat`, `now`,
//! which the engine never evaluated, and did not know `lower`, `is_null` or
//! `substring`, which it does. With E050 checking every expression a stream
//! evaluates, a name missing from the list refuses a working rule, and a name
//! listed but not evaluated checks "ok" and answers nothing at run time.
//!
//! So are the numbers of arguments a call takes (E051): with fewer than the
//! checker's least a function has no value, and one past its most gives none
//! that fewer arguments do not give.

use std::collections::BTreeSet;

use rustc_hash::FxHashMap;
use varpulis_core::ast::Stmt;
use varpulis_core::validate::builtins::{BUILTIN_FUNCTIONS, SIGNATURES};
use varpulis_core::Value;
use varpulis_runtime::engine::evaluator::eval_expr_with_functions;
use varpulis_runtime::event::Event;
use varpulis_runtime::sequence::SequenceContext;

/// The names `eval_builtin_function` matches, read from its source.
fn evaluated() -> BTreeSet<String> {
    // A Windows checkout may hand include_str! a CRLF file; the searches
    // below are written for LF.
    let src = include_str!("../src/engine/evaluator.rs").replace("\r\n", "\n");
    let start = src
        .find("fn eval_builtin_function")
        .expect("eval_builtin_function is in evaluator.rs");
    let body = &src[start..];
    let body = &body[..body.find("\n}\n").expect("the function ends")];
    let arm = regex::Regex::new(
        r#"(?m)^\s*((?:"[a-z_0-9]+"\s*\|\s*)*"[a-z_0-9]+")\s*(?:if\b[^\n]*?)?=>"#,
    )
    .unwrap();
    let name = regex::Regex::new(r#""([a-z_0-9]+)""#).unwrap();
    let names: BTreeSet<String> = arm
        .captures_iter(body)
        .flat_map(|c| {
            name.captures_iter(&c[1])
                .map(|n| n[1].to_string())
                .collect::<Vec<_>>()
        })
        .collect();
    assert!(names.len() > 40, "the arms were not read: {names:?}");
    names
}

/// Evaluated in `eval_expr_with_functions` itself, over the events a sequence
/// captured (`count(alias)`, `distinct_count(a.f)`, `collect(a.f)`).
const OVER_CAPTURED_EVENTS: &[&str] = &["count", "distinct_count", "collect"];

#[test]
fn every_function_the_engine_evaluates_is_known_to_the_checker() {
    let listed: BTreeSet<&str> = BUILTIN_FUNCTIONS.iter().copied().collect();
    let unknown: Vec<String> = evaluated()
        .into_iter()
        .filter(|n| !listed.contains(n.as_str()))
        .collect();
    assert!(
        unknown.is_empty(),
        "evaluated, but E050 would refuse them: {unknown:?}"
    );
}

#[test]
fn every_function_the_checker_accepts_is_evaluated() {
    let evaluated = evaluated();
    let phantom: Vec<&&str> = BUILTIN_FUNCTIONS
        .iter()
        .filter(|n| !evaluated.contains(**n) && !OVER_CAPTURED_EVENTS.contains(n))
        .collect();
    assert!(
        phantom.is_empty(),
        "accepted by varpulis check, never evaluated: {phantom:?}"
    );
}

/// Arguments each function has a value with: one list for each number of
/// them the checker accepts, from the least.
const ARGUMENTS: &[(&str, &[&str])] = &[
    ("abs", &["-3"]),
    ("sqrt", &["4"]),
    ("floor", &["2.5"]),
    ("ceil", &["2.5"]),
    ("round", &["2.345", "2.345, 2"]),
    ("log", &["4"]),
    ("log10", &["4"]),
    ("exp", &["2"]),
    ("pow", &["2, 3"]),
    ("sin", &["1"]),
    ("cos", &["1"]),
    ("tan", &["1"]),
    ("min", &["[4, 5]", "4, 5"]),
    ("max", &["[4, 5]", "4, 5"]),
    ("clamp", &["7, 1, 5"]),
    ("len", &["\"abc\""]),
    ("trim", &["\" a \""]),
    ("lower", &["\"AB\""]),
    ("lowercase", &["\"AB\""]),
    ("upper", &["\"ab\""]),
    ("uppercase", &["\"ab\""]),
    ("contains", &["\"abc\", \"b\""]),
    ("starts_with", &["\"abc\", \"a\""]),
    ("ends_with", &["\"abc\", \"c\""]),
    ("regex_match", &["\"abc\", \"b\""]),
    ("replace", &["\"abc\", \"b\", \"x\""]),
    ("split", &["\"a,b\", \",\""]),
    ("join", &["[\"a\", \"b\"], \"-\""]),
    ("substring", &["\"abc\", 1", "\"abc\", 1, 2"]),
    ("reverse", &["[1, 2]"]),
    ("first", &["[1, 2]"]),
    ("last", &["[1, 2]"]),
    ("push", &["[1, 2], 3"]),
    ("pop", &["[1, 2]"]),
    ("sort", &["[2, 1]"]),
    ("unique", &["[1, 1]"]),
    ("range", &["3", "1, 3"]),
    ("keys", &["{\"a\": 1}"]),
    ("values", &["{\"a\": 1}"]),
    ("get", &["{\"a\": 1}, \"a\""]),
    ("set", &["{\"a\": 1}, \"b\", 2"]),
    ("sum", &["[1, 2]"]),
    ("avg", &["[1, 2]"]),
    ("variance", &["[1, 2]"]),
    ("flatten", &["[[1], [2]]"]),
    ("sliding_pairs", &["[1, 2]"]),
    ("to_string", &["1"]),
    ("to_int", &["2.5"]),
    ("to_float", &["1"]),
    ("type_of", &["1"]),
    ("is_null", &["1"]),
    ("is_int", &["1"]),
    ("is_float", &["1"]),
    ("is_string", &["1"]),
    ("is_bool", &["1"]),
    ("is_array", &["1"]),
    ("is_map", &["1"]),
    ("coalesce", &["1", "null, 2", "null, null, 3"]),
    ("count", &["[1, 2]"]),
];

/// `call`, evaluated on an event with no field.
fn value_of(call: &str) -> Option<Value> {
    let program = varpulis_parser::parse(&format!("let x = {call}\n")).unwrap();
    let Stmt::VarDecl { value, .. } = &program.statements[0].node else {
        panic!("{call}");
    };
    eval_expr_with_functions(
        value,
        &Event::new("T"),
        &SequenceContext::new(),
        &FxHashMap::default(),
        &FxHashMap::default(),
    )
}

#[test]
fn a_function_reads_the_arguments_the_checker_lets_it_take() {
    let known: Vec<&str> = ARGUMENTS.iter().map(|(name, _)| *name).collect();
    // These two take the events a step captured, and no value of their own.
    let listed: Vec<&str> = BUILTIN_FUNCTIONS
        .iter()
        .copied()
        .filter(|n| !matches!(*n, "distinct_count" | "collect"))
        .collect();
    assert_eq!(known, listed);
    for (name, lists) in ARGUMENTS {
        let signature = SIGNATURES.iter().find(|s| s.name == *name).unwrap();
        let most = signature.most.unwrap_or(signature.least + 2);
        assert_eq!(lists.len(), most - signature.least + 1, "{signature:?}");
        for list in *lists {
            let call = format!("{name}({list})");
            assert!(value_of(&call).is_some(), "{call}");
        }
        // One argument short of the least: no value.
        let least = lists[0];
        let short = match least.rfind(", ") {
            Some(at) if signature.least > 1 => &least[..at],
            _ => "",
        };
        let call = format!("{name}({short})");
        assert_eq!(value_of(&call), None, "{call}");
        // One past the most: no value, or one that fewer give.
        if signature.most.is_some() {
            let past = format!("{name}({}, 99)", lists[lists.len() - 1]);
            let value = value_of(&past);
            let fewer = |list: &&str| value_of(&format!("{name}({list})")) == value;
            assert!(value.is_none() || lists.iter().any(fewer), "{past}");
        }
    }
}
