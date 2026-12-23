//! The patterns a program writes, compiled as a load compiles them (E052).
//!
//! A pattern that does not compile answers "no value" at every call: the
//! rule would load, run and never fire. The engine takes the syntax of
//! Rust's `regex` crate (linear time, no backtracking): look-around and
//! back-references, common in PCRE rules, are the usual reason.

use rustc_hash::FxHashMap;

use super::{Diagnostic, Severity, Validator};
use crate::ast::Program;
use crate::regexes::{Compiler, Literals, Refused, MAX_PROGRAM_STEPS, MAX_WRITTEN_BYTES};
use crate::span::Span;

/// A pattern of the program that has no compiled form.
const BAD_REGEX: &str = "E052";

pub(super) fn check_program<'p>(v: &mut Validator, program: &'p Program) {
    let written = Literals::of(program);
    let compiler = Compiler::new(MAX_WRITTEN_BYTES);
    let mut left = MAX_PROGRAM_STEPS;
    // Each text once, however many calls take it.
    let mut known = FxHashMap::default();
    let mut refused = |text: &'p str| {
        let compile = || compiler.compile(text, &mut left).err();
        known.entry(text).or_insert_with(compile).clone()
    };
    for (i, &(pattern, span)) in written.patterns.iter().enumerate() {
        match refused(pattern) {
            None => {}
            Some(Refused::Syntax(why)) => refuse(
                v,
                span,
                format!("regex_match pattern does not compile: {why}"),
                "the syntax is that of Rust's regex crate: no look-around, no back-references",
            ),
            Some(Refused::Size(why)) => refuse(
                v,
                span,
                format!("regex_match pattern does not compile: {why}"),
                "cut it in several patterns, or count less: a counted repetition multiplies what \
                 it repeats, and `\\w` holds hundreds of ranges",
            ),
            Some(Refused::Unpaid) => {
                return refuse(
                    v,
                    span,
                    format!(
                        "the patterns of the program take more than {MAX_PROGRAM_STEPS} steps to \
                         compile together: this one, number {} of {}, goes past them",
                        i + 1,
                        written.patterns.len()
                    ),
                    "shorten the largest patterns, or split the program: a counted repetition \
                     multiplies what it repeats, and `\\w` holds hundreds of ranges",
                );
            }
        }
    }
    let Some(span) = written.from_a_value else {
        return;
    };
    let mut texts = written.texts.iter();
    if texts.any(|text| refused(text) == Some(Refused::Unpaid)) {
        refuse(
            v,
            span,
            format!(
                "this regex_match takes its pattern from a value, so each of the {} texts the \
                 program writes may be one: they take more than {MAX_PROGRAM_STEPS} steps to \
                 compile together",
                written.texts.len()
            ),
            "write the pattern of every regex_match as a literal: the patterns alone count then",
        );
    }
}

fn refuse(v: &mut Validator, span: Span, message: String, hint: &str) {
    let found = &mut v.diagnostics;
    // The same call twice in one expression is one mistake.
    let said = |d: &Diagnostic| d.code == Some(BAD_REGEX) && d.span == span && d.message == message;
    if found.iter().any(said) {
        return;
    }
    // Before those of the other checks that the program has further on.
    let after = found.iter().position(|d| d.span.start > span.start);
    found.insert(
        after.unwrap_or(found.len()),
        Diagnostic {
            severity: Severity::Error,
            span,
            message,
            code: Some(BAD_REGEX),
            hint: Some(hint.to_string()),
            related: Vec::new(),
        },
    );
}
