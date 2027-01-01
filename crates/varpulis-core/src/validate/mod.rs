//! Semantic validation for VPL programs.
//!
//! Two-pass validation:
//! - **Pass 1**: Build symbol table from declarations, detect duplicates.
//! - **Pass 2**: Validate references, operation ordering, parameters, expressions, aggregates.

mod alone;
pub mod args;
mod at_load;
mod backslashes;
mod bodies;
pub mod builtins;
mod called;
mod calls;
mod checks;
mod clashes;
mod constants;
mod declared;
pub mod filters;
mod given;
pub mod join;
mod kinds;
mod made_times;
#[doc(hidden)]
pub mod match_conditions;
pub mod names;
mod of_times;
mod outputs;
mod patterns;
pub mod results;
pub mod scope;
pub mod session_reads;
mod shapes;
#[doc(hidden)]
pub mod step_words;
mod suggest;
pub mod support;
#[doc(hidden)]
pub mod until;
mod values;

use std::collections::HashMap;
use std::rc::Rc;

#[doc(hidden)]
pub use clashes::put_by_place;
use constants::{Computed, Constant};
use declared::Declared;
pub(crate) use declared::MOST_EXTENDED;
use kinds::Kinds;
use scope::SymbolTable;
use shapes::Shapes;

use crate::ast::Program;
use crate::span::Span;
use crate::types::Type;

/// Safety cap on the events a single Kleene closure lists.
///
/// The closure goes on past its list, and any count derived from the list
/// plateaus. A match of it holds the list, or a part of it: `.subsets()` gives
/// one for each of the 2^n - 1 subsets of n events, up to a cap of its own.
///
/// Declared here, next to the validator that warns about it, and consumed by
/// `varpulis-sase`, so the number a rule author is told and the number the
/// engine enforces cannot drift apart.
pub const MAX_KLEENE_EVENTS: u32 = 20;

/// Severity of a diagnostic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Severity {
    /// A fatal error that prevents compilation.
    Error,
    /// A non-fatal warning.
    Warning,
}

/// A related source location (e.g. "previously declared here").
#[derive(Debug, Clone)]
pub struct RelatedSpan {
    /// Source location of the related item.
    pub span: Span,
    /// Description of the relationship (e.g., "previously declared here").
    pub message: String,
}

/// A single diagnostic produced by semantic validation.
#[derive(Debug, Clone)]
pub struct Diagnostic {
    /// Error or warning severity.
    pub severity: Severity,
    /// Source location of the diagnostic.
    pub span: Span,
    /// Human-readable diagnostic message.
    pub message: String,
    /// Optional error code (e.g., "E001").
    pub code: Option<&'static str>,
    /// Optional hint for fixing the issue.
    pub hint: Option<String>,
    /// Related source locations for context.
    pub related: Vec<RelatedSpan>,
}

/// Result of semantic validation.
#[derive(Debug)]
pub struct ValidationResult {
    /// All diagnostics produced during validation.
    pub diagnostics: Vec<Diagnostic>,
}

impl ValidationResult {
    /// Returns true if there are no errors (warnings are OK).
    pub fn has_errors(&self) -> bool {
        self.diagnostics
            .iter()
            .any(|d| d.severity == Severity::Error)
    }

    /// [`ValidationResult::format`], for a program whose source text is
    /// not at hand: each diagnostic without its line and column.
    pub fn format_unplaced(&self) -> String {
        let mut out = String::new();
        for d in &self.diagnostics {
            let prefix = match d.severity {
                Severity::Error => "error",
                Severity::Warning => "warning",
            };
            let code_str = d.code.map(|c| format!("[{c}] ")).unwrap_or_default();
            out.push_str(&format!("{prefix}{code_str}{}\n", d.message));
            if let Some(ref hint) = d.hint {
                out.push_str(&format!("  hint: {hint}\n"));
            }
        }
        out
    }

    /// Format all diagnostics into a human-readable string.
    pub fn format(&self, source: &str) -> String {
        let mut out = String::new();
        let mut places = Places::of(source);
        for d in &self.diagnostics {
            let (line, col) = places.place(d.span.start);
            let prefix = match d.severity {
                Severity::Error => "error",
                Severity::Warning => "warning",
            };
            let code_str = d.code.map(|c| format!("[{c}] ")).unwrap_or_default();
            out.push_str(&format!(
                "{}:{}: {}{}{}\n",
                line, col, prefix, code_str, d.message
            ));
            if let Some(ref hint) = d.hint {
                out.push_str(&format!("  hint: {hint}\n"));
            }
            for rel in &d.related {
                let (rl, rc) = places.place(rel.span.start);
                out.push_str(&format!("  {}:{}: {}\n", rl, rc, rel.message));
            }
        }
        out
    }
}

/// Convert byte offset to 1-indexed line:column. A byte order mark at the start
/// of the source takes no column.
pub fn diagnostic_position(source: &str, position: usize) -> (usize, usize) {
    Places::of(source).place(position)
}

/// Where the byte offsets of a source are, one after the other: each is counted from
/// the one before, or from the start of the source when it is behind it.
struct Places<'s> {
    source: &'s str,
    at: usize,
    line: usize,
    col: usize,
}

impl<'s> Places<'s> {
    fn of(source: &'s str) -> Self {
        let (at, line, col) = (0, 1, 1);
        Self {
            source,
            at,
            line,
            col,
        }
    }

    fn place(&mut self, position: usize) -> (usize, usize) {
        if position < self.at {
            *self = Self::of(self.source);
        }
        for ch in self.source[self.at..].chars() {
            if self.at >= position {
                break;
            }
            if ch == '\n' {
                self.line += 1;
                self.col = 1;
            } else if (self.at, ch) != (0, '\u{feff}') {
                self.col += 1;
            }
            self.at += ch.len_utf8();
        }
        (self.line, self.col)
    }
}

/// Functions the host that runs a program registered from Rust, and
/// computes. The validator takes calls to them as known.
#[derive(Debug, Clone, Default)]
pub struct HostFunctions {
    /// Aggregate functions, computed in `.aggregate()`.
    pub aggregates: Vec<String>,
}

impl HostFunctions {
    fn knows_aggregate(&self, name: &str) -> bool {
        self.aggregates.iter().any(|f| f == name)
    }
}

/// Internal validator state.
struct Validator {
    source: String,
    symbols: SymbolTable,
    diagnostics: Vec<Diagnostic>,
    host: HostFunctions,
    /// The types an `emit` names in the functions a stream's `.process()`
    /// calls, when those events are the stream's results: a stream reads
    /// them as it reads a declared event type
    /// ([`results::stream_results`]).
    made_types: std::collections::BTreeSet<String>,
    /// The fields of the event types the program declares.
    declared: Rc<Declared>,
    /// The names of the parameters of each function of the program, in
    /// order.
    parameters: HashMap<String, Vec<String>>,
    /// The `let`s and the `const`s of the program that hold a literal.
    constants: HashMap<String, Constant>,
    /// What the items of a list are, for each list of a constant that an `in`
    /// looks a value up in.
    listed: HashMap<*const crate::ast::Expr, Kinds>,
    /// The others, whose value is computed.
    computed: HashMap<String, Computed>,
    /// What each `type A = B` stands for.
    aliases: HashMap<String, Type>,
    /// The names that are read alone, and are an event.
    alone: alone::Alone,
    /// The operations on fields declared `timestamp` or `duration`.
    of_times: of_times::Found,
    /// The names that may stand for a duration or a date that the program makes.
    made_times: made_times::MadeTimes,
}

impl Validator {
    fn new(source: &str, host: &HostFunctions) -> Self {
        Self {
            source: source.to_string(),
            symbols: SymbolTable::new(),
            diagnostics: Vec::new(),
            host: host.clone(),
            made_types: std::collections::BTreeSet::new(),
            declared: Rc::default(),
            parameters: HashMap::new(),
            constants: HashMap::new(),
            listed: HashMap::new(),
            computed: HashMap::new(),
            aliases: HashMap::new(),
            alone: alone::Alone::default(),
            of_times: of_times::Found::default(),
            made_times: made_times::MadeTimes::default(),
        }
    }

    /// Extract a source snippet for a span (for diagnostic context).
    fn snippet(&self, span: Span) -> Option<&str> {
        self.source.get(span.start..span.end)
    }

    fn emit(&mut self, severity: Severity, span: Span, code: &'static str, message: String) {
        self.diagnostics.push(Diagnostic {
            severity,
            span,
            message,
            code: Some(code),
            hint: None,
            related: Vec::new(),
        });
    }

    fn emit_with_hint(
        &mut self,
        severity: Severity,
        span: Span,
        code: &'static str,
        message: String,
        hint: String,
    ) {
        self.diagnostics.push(Diagnostic {
            severity,
            span,
            message,
            code: Some(code),
            hint: Some(hint),
            related: Vec::new(),
        });
    }

    fn emit_with_related(
        &mut self,
        severity: Severity,
        span: Span,
        code: &'static str,
        message: String,
        related: Vec<RelatedSpan>,
    ) {
        self.diagnostics.push(Diagnostic {
            severity,
            span,
            message,
            code: Some(code),
            hint: None,
            related,
        });
    }
}

/// Validate a parsed VPL program.
///
/// `source` is the original source text (used for formatting diagnostics).
/// `program` is the parsed AST.
pub fn validate(source: &str, program: &Program) -> ValidationResult {
    validate_hosted(source, program, &HostFunctions::default())
}

/// [`validate`], for a host that registered functions of its own.
pub fn validate_hosted(source: &str, program: &Program, host: &HostFunctions) -> ValidationResult {
    validate_to_load(source, program, host).0
}

/// [`validate_hosted`], and `program` as the engine runs it: each name that is
/// read alone and is an event is written as one, so that the engine reads by
/// the rule of the checks.
#[doc(hidden)]
pub fn validate_to_load(
    source: &str,
    program: &Program,
    host: &HostFunctions,
) -> (ValidationResult, Program) {
    let mut program = program.clone();
    let diagnostics = validate_inner(source, &mut program, host).diagnostics;
    (ValidationResult { diagnostics }, program)
}

/// Validate a parsed VPL program and return both diagnostics and the symbol table.
///
/// This is used by the LSP for go-to-definition and find-references.
pub fn validate_with_symbols(
    source: &str,
    program: &Program,
) -> (ValidationResult, scope::SymbolTable) {
    let validator = validate_inner(source, &mut program.clone(), &HostFunctions::default());
    let diagnostics = validator.diagnostics;
    (ValidationResult { diagnostics }, validator.symbols)
}

/// The checks of `program`, which is left as the engine runs it.
fn validate_inner(source: &str, program: &mut Program, host: &HostFunctions) -> Validator {
    let mut v = Validator::new(source, host);
    v.made_types = results::stream_results(program)
        .into_values()
        .filter_map(|given| match given {
            results::Results::Made(made) => Some(made.into_keys().map(str::to_string)),
            _ => None,
        })
        .flatten()
        .collect();
    v.declared = Rc::new(Declared::of(program));
    v.made_times = made_times::MadeTimes::of(program);

    // Pass 1: collect declarations and detect duplicates
    checks::pass1_declarations(&mut v, program);
    constants::check_order(&mut v, program);
    let emitting = results::functions_that_emit(program);
    values::check_declarations(&mut v, program, &emitting);

    // Pass 2: semantic checks
    let shapes = Shapes::of(program, &v);
    checks::pass2_semantic(&mut v, program, &shapes);
    values::check_program(&mut v, program, &shapes, &emitting);
    outputs::check_program(&mut v, program);
    patterns::check_program(&mut v, program);

    // As the engine reads it: which step judges a condition, and which does not.
    v.alone.write(program);
    v.of_times.write(program);
    match_conditions::check_program(&mut v, program);

    cut_what_is_quoted(&mut v.diagnostics);
    v
}

/// Cuts what each message and each hint quotes: a value may be long.
fn cut_what_is_quoted(diagnostics: &mut [Diagnostic]) {
    for d in diagnostics {
        kinds::cut_what_is_quoted(&mut d.message);
        d.hint.iter_mut().for_each(kinds::cut_what_is_quoted);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::*;
    use crate::span::{Span, Spanned};

    fn make_program(stmts: Vec<Stmt>) -> Program {
        Program {
            statements: stmts
                .into_iter()
                .map(|s| Spanned::new(s, Span::new(0, 10)))
                .collect(),
        }
    }

    fn event_decl(name: &str) -> Stmt {
        Stmt::EventDecl {
            name: name.to_string(),
            extends: None,
            fields: vec![],
        }
    }

    #[test]
    fn test_empty_program_no_diagnostics() {
        let prog = make_program(vec![]);
        let result = validate("", &prog);
        assert!(!result.has_errors());
        assert!(result.diagnostics.is_empty());
    }

    #[test]
    fn test_duplicate_event_declarations() {
        let prog = make_program(vec![
            Stmt::EventDecl {
                name: "Foo".to_string(),
                extends: None,
                fields: vec![],
            },
            Stmt::EventDecl {
                name: "Foo".to_string(),
                extends: None,
                fields: vec![],
            },
        ]);
        let result = validate("event Foo {}\nevent Foo {}", &prog);
        assert!(result.has_errors());
        assert!(result.diagnostics.iter().any(|d| d.code == Some("E001")));
    }

    #[test]
    fn test_duplicate_stream_declarations() {
        let prog = make_program(vec![
            event_decl("X"),
            event_decl("Y"),
            Stmt::StreamDecl {
                name: "S".to_string(),
                type_annotation: None,
                source: StreamSource::Ident("X".to_string()),
                ops: vec![],
                op_spans: vec![],
            },
            Stmt::StreamDecl {
                name: "S".to_string(),
                type_annotation: None,
                source: StreamSource::Ident("Y".to_string()),
                ops: vec![],
                op_spans: vec![],
            },
        ]);
        let result = validate("stream S = X\nstream S = Y", &prog);
        assert!(result.has_errors());
        assert!(result.diagnostics.iter().any(|d| d.code == Some("E002")));
    }

    #[test]
    fn test_unimplemented_map_op() {
        let prog = make_program(vec![
            event_decl("X"),
            Stmt::StreamDecl {
                name: "S".to_string(),
                type_annotation: None,
                source: StreamSource::Ident("X".to_string()),
                ops: vec![StreamOp::Map(Expr::Ident("x".to_string()))],
                op_spans: vec![],
            },
        ]);
        let result = validate("stream S = X.map(x)", &prog);
        assert!(result.has_errors());
        assert!(result.diagnostics.iter().any(|d| d.code == Some("E090")));
    }

    #[test]
    fn test_having_without_aggregate() {
        let prog = make_program(vec![
            event_decl("X"),
            Stmt::StreamDecl {
                name: "S".to_string(),
                type_annotation: None,
                source: StreamSource::Ident("X".to_string()),
                ops: vec![StreamOp::Having(Expr::Bool(true))],
                op_spans: vec![],
            },
        ]);
        let result = validate("stream S = X.having(true)", &prog);
        assert!(result.has_errors());
        assert!(result.diagnostics.iter().any(|d| d.code == Some("E010")));
    }

    #[test]
    fn test_aggregate_without_window_warns() {
        let prog = make_program(vec![
            event_decl("X"),
            Stmt::StreamDecl {
                name: "S".to_string(),
                type_annotation: None,
                source: StreamSource::Ident("X".to_string()),
                ops: vec![StreamOp::Aggregate(vec![AggItem {
                    alias: "c".to_string(),
                    expr: Expr::Call {
                        func: Box::new(Expr::Ident("count".to_string())),
                        args: vec![],
                    },
                }])],
                op_spans: vec![],
            },
        ]);
        let result = validate("stream S = X.aggregate(c: count())", &prog);
        assert!(result.has_errors());
        assert!(result.diagnostics.iter().any(|d| d.code == Some("E093")));
    }

    #[test]
    fn test_unknown_log_param() {
        let prog = make_program(vec![
            event_decl("X"),
            Stmt::StreamDecl {
                name: "S".to_string(),
                type_annotation: None,
                source: StreamSource::Ident("X".to_string()),
                ops: vec![StreamOp::Log(vec![crate::ast::NamedArg {
                    name: "lvl".to_string(),
                    value: Expr::Str("info".into()),
                }])],
                op_spans: vec![],
            },
        ]);
        let result = validate("stream S = X.log(lvl: \"info\")", &prog);
        assert!(result.has_errors());
        assert!(result.diagnostics.iter().any(|d| d.code == Some("E080")));
    }

    #[test]
    fn test_unknown_aggregate_function() {
        let prog = make_program(vec![
            event_decl("X"),
            Stmt::StreamDecl {
                name: "S".to_string(),
                type_annotation: None,
                source: StreamSource::Ident("X".to_string()),
                ops: vec![
                    StreamOp::Window(WindowArgs {
                        duration: Expr::Duration(60_000_000_000),
                        sliding: None,
                        policy: None,
                        session_gap: None,
                        lag: None,
                    }),
                    StreamOp::Aggregate(vec![AggItem {
                        alias: "x".to_string(),
                        expr: Expr::Call {
                            func: Box::new(Expr::Ident("unknown_agg_fn".to_string())),
                            args: vec![Arg::Positional(Expr::Ident("val".to_string()))],
                        },
                    }]),
                ],
                op_spans: vec![],
            },
        ]);
        let result = validate(
            "stream S = X.window(1m).aggregate(x: unknown_agg_fn(val))",
            &prog,
        );
        assert!(result.has_errors());
        assert!(result.diagnostics.iter().any(|d| d.code == Some("E070")));
    }

    #[test]
    fn test_where_with_non_bool_literal() {
        let prog = make_program(vec![
            event_decl("X"),
            Stmt::StreamDecl {
                name: "S".to_string(),
                type_annotation: None,
                source: StreamSource::Ident("X".to_string()),
                ops: vec![StreamOp::Where(Expr::Int(42))],
                op_spans: vec![],
            },
        ]);
        let result = validate("stream S = X.where(42)", &prog);
        assert!(result.has_errors());
        assert!(result.diagnostics.iter().any(|d| d.code == Some("E060")));
    }

    #[test]
    fn test_within_non_duration_literal() {
        let prog = make_program(vec![
            event_decl("X"),
            event_decl("A"),
            Stmt::StreamDecl {
                name: "S".to_string(),
                type_annotation: None,
                source: StreamSource::Ident("X".to_string()),
                ops: vec![
                    StreamOp::FollowedBy(FollowedByClause {
                        event_type: "A".to_string(),
                        filter: None,
                        alias: None,
                        match_all: false,
                        monotonic: None,
                        each: false,
                        strict: false,
                        all_strict: false,
                        until: None,
                    }),
                    StreamOp::Within(Expr::Str("bad".into())),
                ],
                op_spans: vec![],
            },
        ]);
        let result = validate("stream S = X -> A .within(\"bad\")", &prog);
        assert!(result.has_errors());
        assert!(result.diagnostics.iter().any(|d| d.code == Some("E061")));
    }

    #[test]
    fn test_valid_program_no_errors() {
        let prog = make_program(vec![
            Stmt::EventDecl {
                name: "Sensor".to_string(),
                extends: None,
                fields: vec![],
            },
            Stmt::ConnectorDecl {
                name: "MyMqtt".to_string(),
                connector_type: "mqtt".to_string(),
                params: vec![],
            },
            Stmt::StreamDecl {
                name: "S".to_string(),
                type_annotation: None,
                source: StreamSource::Ident("Sensor".to_string()),
                ops: vec![
                    StreamOp::Where(Expr::Binary {
                        op: crate::ast::BinOp::Gt,
                        left: Box::new(Expr::Ident("temp".to_string())),
                        right: Box::new(Expr::Int(25)),
                    }),
                    StreamOp::Window(WindowArgs {
                        duration: Expr::Duration(60_000_000_000),
                        sliding: None,
                        policy: None,
                        session_gap: None,
                        lag: None,
                    }),
                    StreamOp::Aggregate(vec![AggItem {
                        alias: "avg_temp".to_string(),
                        expr: Expr::Call {
                            func: Box::new(Expr::Ident("avg".to_string())),
                            args: vec![Arg::Positional(Expr::Ident("temp".to_string()))],
                        },
                    }]),
                    StreamOp::Having(Expr::Binary {
                        op: crate::ast::BinOp::Gt,
                        left: Box::new(Expr::Ident("avg_temp".to_string())),
                        right: Box::new(Expr::Int(30)),
                    }),
                    StreamOp::To {
                        connector_name: "MyMqtt".to_string(),
                        params: vec![],
                    },
                ],
                op_spans: vec![],
            },
        ]);
        let result = validate("", &prog);
        assert!(!result.has_errors());
    }

    #[test]
    fn test_sum_without_field_arg() {
        let prog = make_program(vec![
            event_decl("X"),
            Stmt::StreamDecl {
                name: "S".to_string(),
                type_annotation: None,
                source: StreamSource::Ident("X".to_string()),
                ops: vec![
                    StreamOp::Window(WindowArgs {
                        duration: Expr::Duration(60_000_000_000),
                        sliding: None,
                        policy: None,
                        session_gap: None,
                        lag: None,
                    }),
                    StreamOp::Aggregate(vec![AggItem {
                        alias: "s".to_string(),
                        expr: Expr::Call {
                            func: Box::new(Expr::Ident("sum".to_string())),
                            args: vec![],
                        },
                    }]),
                ],
                op_spans: vec![],
            },
        ]);
        let result = validate("stream S = X.window(1m).aggregate(s: sum())", &prog);
        assert!(result.has_errors());
        assert!(result.diagnostics.iter().any(|d| d.code == Some("E071")));
    }

    #[test]
    fn test_connector_reference_unknown() {
        let prog = make_program(vec![
            event_decl("X"),
            Stmt::StreamDecl {
                name: "S".to_string(),
                type_annotation: None,
                source: StreamSource::Ident("X".to_string()),
                ops: vec![StreamOp::To {
                    connector_name: "UnknownConn".to_string(),
                    params: vec![],
                }],
                op_spans: vec![],
            },
        ]);
        let result = validate("stream S = X.to(UnknownConn)", &prog);
        assert!(result.has_errors());
        assert!(result.diagnostics.iter().any(|d| d.code == Some("E030")));
    }

    #[test]
    fn test_within_outside_sequence() {
        let prog = make_program(vec![
            event_decl("X"),
            Stmt::StreamDecl {
                name: "S".to_string(),
                type_annotation: None,
                source: StreamSource::Ident("X".to_string()),
                ops: vec![
                    StreamOp::Where(Expr::Bool(true)),
                    StreamOp::Within(Expr::Duration(60_000_000_000)),
                ],
                op_spans: vec![],
            },
        ]);
        let result = validate("stream S = X.where(true).within(1m)", &prog);
        assert!(result.has_errors());
        assert!(result.diagnostics.iter().any(|d| d.code == Some("E020")));
    }

    #[test]
    fn test_immutable_assignment() {
        let prog = make_program(vec![
            Stmt::VarDecl {
                mutable: false,
                name: "x".to_string(),
                ty: None,
                value: Expr::Int(1),
            },
            Stmt::Assignment {
                name: "x".to_string(),
                value: Expr::Int(2),
            },
        ]);
        let result = validate("let x = 1\nx := 2", &prog);
        assert!(result.has_errors());
        assert!(result.diagnostics.iter().any(|d| d.code == Some("E040")));
    }

    #[test]
    fn test_mutable_assignment_ok() {
        let prog = make_program(vec![
            Stmt::VarDecl {
                mutable: true,
                name: "x".to_string(),
                ty: None,
                value: Expr::Int(1),
            },
            Stmt::Assignment {
                name: "x".to_string(),
                value: Expr::Int(2),
            },
        ]);
        let result = validate("var x = 1\nx := 2", &prog);
        assert!(!result.has_errors());
    }

    #[test]
    fn test_unknown_function_in_expr() {
        let prog = make_program(vec![Stmt::VarDecl {
            mutable: false,
            name: "x".to_string(),
            ty: None,
            value: Expr::Call {
                func: Box::new(Expr::Ident("nonexistent_fn".to_string())),
                args: vec![],
            },
        }]);
        let result = validate("let x = nonexistent_fn()", &prog);
        assert!(result.has_errors());
        assert!(result.diagnostics.iter().any(|d| d.code == Some("E050")));
    }

    #[test]
    fn test_user_function_arity_mismatch() {
        let prog = make_program(vec![
            Stmt::FnDecl {
                name: "add".to_string(),
                params: vec![
                    Param {
                        name: "a".to_string(),
                        ty: crate::types::Type::Int,
                    },
                    Param {
                        name: "b".to_string(),
                        ty: crate::types::Type::Int,
                    },
                ],
                ret: None,
                body: vec![],
            },
            Stmt::VarDecl {
                mutable: false,
                name: "x".to_string(),
                ty: None,
                value: Expr::Call {
                    func: Box::new(Expr::Ident("add".to_string())),
                    args: vec![Arg::Positional(Expr::Int(1))],
                },
            },
        ]);
        let result = validate(
            "fn add(a: int, b: int):\n  return a + b\nlet x = add(1)",
            &prog,
        );
        assert!(result.has_errors());
        assert!(result.diagnostics.iter().any(|d| d.code == Some("E051")));
    }

    #[test]
    fn test_duplicate_type_alias() {
        let prog = make_program(vec![
            Stmt::TypeDecl {
                name: "MyType".to_string(),
                ty: Some(crate::types::Type::Int),
                fields: vec![],
            },
            Stmt::TypeDecl {
                name: "MyType".to_string(),
                ty: Some(crate::types::Type::Float),
                fields: vec![],
            },
        ]);
        let result = validate("type MyType = int\ntype MyType = float", &prog);
        assert!(result.has_errors());
        assert!(result.diagnostics.iter().any(|d| d.code == Some("E007")));
    }

    #[test]
    fn test_emit_as_undeclared_type() {
        let prog = make_program(vec![
            event_decl("X"),
            Stmt::StreamDecl {
                name: "S".to_string(),
                type_annotation: None,
                source: StreamSource::Ident("X".to_string()),
                ops: vec![StreamOp::Emit {
                    output_type: Some("UnknownAlert".to_string()),
                    fields: vec![],
                    target_context: None,
                }],
                op_spans: vec![],
            },
        ]);
        let result = validate("stream S = X.emit as UnknownAlert ()", &prog);
        // E034 error — undeclared type in emit
        assert!(result.has_errors());
        assert!(result.diagnostics.iter().any(|d| d.code == Some("E034")));
    }
}
