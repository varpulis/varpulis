//! The regular expressions of a program: what a pattern compiles under and
//! costs, and the patterns a program writes.
//!
//! The validator (E052), the load and the evaluator compile a pattern here,
//! so what one refuses, all refuse.
//!
//! The load compiles the patterns written as an argument of `regex_match`.
//! Once a call takes its pattern from a value (a list the program writes, a
//! parameter), any text of the program may be one: each compiles at its
//! first use, and no evaluation pays for it. So the validator prices all
//! the texts of such a program: nothing else bounds that time and memory.

use indexmap::IndexSet;
use regex_automata::nfa::thompson::{self, State, WhichCaptures, NFA};
use regex_syntax::ast::parse::ParserBuilder;
use regex_syntax::ast::{
    self, Ast, ClassSetBinaryOp, ClassSetItem, ClassUnicode, ClassUnicodeKind, Flag, Visitor,
};
use regex_syntax::hir::translate::Translator;
use regex_syntax::hir::{Class, Hir, HirKind};
use rustc_hash::FxBuildHasher;

use crate::ast::{Arg, Expr, Program, Stmt};
use crate::span::{Span, Spanned};

/// The longest pattern, in bytes.
pub const MAX_PATTERN_BYTES: usize = 64 << 10;
/// How deep the groups and the classes of a pattern may nest.
const MAX_NESTING: u32 = 250;
/// The largest compiled form of a pattern the program writes, in bytes.
pub const MAX_WRITTEN_BYTES: usize = 10 << 20;
/// The largest compiled form of a pattern built from values, in bytes: about
/// what the default budget of an evaluation pays for.
pub const MAX_BUILT_BYTES: usize = 128 << 10;
/// What the patterns a program writes may take to compile together, in
/// steps.
pub const MAX_PROGRAM_STEPS: u64 = 1 << 31;

/// Steps of a compile, whatever the pattern.
const COMPILE: u64 = 4096;
/// Steps of reading a pattern, for each of its bytes.
const PATTERN_BYTE: u64 = 256;
/// Steps of a class by name, `\w` or `\pL`: hundreds of ranges.
const NAMED_CLASS: u64 = 4096;
/// Steps of a class by name and value: `\p{age=12.0}` merges a table for
/// each version up to it.
const VALUED_CLASS: u64 = 1 << 16;
/// Steps of a range of a class that `(?i)` folds, beside its characters.
const FOLDED_RANGE: u64 = 32;
/// Steps of a byte of the compiled form.
const COMPILED_BYTE: u64 = 8;

/// Why a pattern has no compiled form.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refused {
    /// It is not in the syntax.
    Syntax(String),
    /// It is past a limit.
    Size(String),
    /// It costs more than the steps that were left.
    Unpaid,
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Syntax(why) | Self::Size(why) => f.write_str(why),
            Self::Unpaid => f.write_str("it takes more steps than are left"),
        }
    }
}

/// Compiles patterns, and keeps its buffers from one to the next.
#[derive(Debug)]
pub struct Compiler {
    nfa: thompson::Compiler,
    most: usize,
}

impl Compiler {
    /// A compiler that holds at most `most` bytes of a form as it builds it.
    pub fn new(most: usize) -> Self {
        let mut nfa = thompson::Compiler::new();
        nfa.configure(
            thompson::Config::new()
                .nfa_size_limit(Some(most))
                .which_captures(WhichCaptures::None),
        );
        Self { nfa, most }
    }

    /// Compiles `pattern`, in the syntax of the `regex` crate, and takes
    /// what it costs from `left` as it goes.
    ///
    /// The cost is a function of the pattern alone: its length, its classes,
    /// the characters `(?i)` folds and the size of its compiled form.
    pub fn compile(&self, pattern: &str, left: &mut u64) -> Result<(Hir, NFA), Refused> {
        if pattern.len() > MAX_PATTERN_BYTES {
            return Err(Refused::Size(format!(
                "it is {} bytes long, more than {MAX_PATTERN_BYTES}",
                pattern.len()
            )));
        }
        pay(left, COMPILE + PATTERN_BYTE * pattern.len() as u64)?;
        let mut parser = ParserBuilder::new().nest_limit(MAX_NESTING).build();
        let tree = parser
            .parse(pattern)
            .map_err(|e| Refused::Syntax(e.kind().to_string()))?;
        let classes = Classes {
            pattern,
            folds: false,
            left,
        };
        ast::visit(&tree, classes)?;
        let hir = Translator::new()
            .translate(pattern, &tree)
            .map_err(|e| Refused::Syntax(e.kind().to_string()))?;
        let nfa = self.nfa.build_from_hir(&hir);
        let bytes = nfa.as_ref().map_or(self.most, size);
        pay(left, COMPILED_BYTE * bytes as u64)?;
        match nfa {
            Ok(nfa) => Ok((hir, nfa)),
            Err(e) if e.size_limit().is_none() => Err(Refused::Size(e.to_string())),
            Err(_) => Err(Refused::Size(format!(
                "its compiled form takes more than {} bytes",
                self.most
            ))),
        }
    }
}

/// The bytes a compiled form takes on a 64-bit machine, counted on any: a
/// pattern costs as much in the browser.
fn size(nfa: &NFA) -> usize {
    let edges = |state: &State| match state {
        State::Sparse(ranges) => 8 * ranges.transitions.len(),
        State::Dense(table) => 4 * table.transitions.len(),
        State::Union { alternates } => 4 * alternates.len(),
        _ => 0,
    };
    nfa.states().iter().map(|state| 24 + edges(state)).sum()
}

fn pay(left: &mut u64, steps: u64) -> Result<(), Refused> {
    *left = left.checked_sub(steps).ok_or(Refused::Unpaid)?;
    Ok(())
}

/// Pays for the classes of a pattern: each class by name, and under `(?i)`
/// each character of a class, which the parser folds one by one.
struct Classes<'a> {
    pattern: &'a str,
    /// Whether an `(?i)` came before.
    folds: bool,
    left: &'a mut u64,
}

/// Every character there is.
const ALL: u64 = 0x11_0000;

impl Classes<'_> {
    fn named(&mut self, class: &ClassUnicode) -> Result<(), Refused> {
        let steps = match class.kind {
            ClassUnicodeKind::NamedValue { .. } => VALUED_CLASS,
            _ => NAMED_CLASS,
        };
        pay(self.left, steps)
    }

    /// Pays for the characters of a class, folded before it is negated.
    fn fold(&mut self, class: &Ast, negated: bool) -> Result<(), Refused> {
        if !self.folds {
            return Ok(());
        }
        // The class alone, its case as written.
        let hir = Translator::new().translate(self.pattern, class);
        let Ok(HirKind::Class(Class::Unicode(set))) = hir.map(Hir::into_kind) else {
            return Ok(());
        };
        let characters: u64 = set.iter().map(|range| range.len() as u64).sum();
        let folded = if negated {
            ALL - characters
        } else {
            characters
        };
        pay(self.left, folded + FOLDED_RANGE * set.ranges().len() as u64)
    }
}

impl Visitor for Classes<'_> {
    type Output = ();
    type Err = Refused;

    fn finish(self) -> Result<(), Refused> {
        Ok(())
    }

    fn visit_pre(&mut self, node: &Ast) -> Result<(), Refused> {
        let flags = match node {
            Ast::Flags(set) => Some(&set.flags),
            Ast::Group(group) => group.flags(),
            _ => None,
        };
        self.folds |= flags.is_some_and(|f| f.flag_state(Flag::CaseInsensitive) == Some(true));
        Ok(())
    }

    fn visit_post(&mut self, node: &Ast) -> Result<(), Refused> {
        match node {
            // The parser has it folded.
            Ast::ClassPerl(_) => pay(self.left, NAMED_CLASS),
            Ast::ClassUnicode(class) => {
                self.named(class)?;
                self.fold(node, class.is_negated())
            }
            Ast::ClassBracketed(class) => self.fold(node, class.negated),
            _ => Ok(()),
        }
    }

    fn visit_class_set_item_pre(&mut self, item: &ClassSetItem) -> Result<(), Refused> {
        match item {
            ClassSetItem::Perl(_) => return pay(self.left, NAMED_CLASS),
            ClassSetItem::Unicode(class) => self.named(class)?,
            ClassSetItem::Bracketed(_) => {}
            _ => return Ok(()),
        }
        // Folded on its own, then with the set around it.
        pay(self.left, if self.folds { ALL } else { 0 })
    }

    fn visit_class_set_binary_op_pre(&mut self, _: &ClassSetBinaryOp) -> Result<(), Refused> {
        pay(self.left, if self.folds { 2 * ALL } else { 0 })
    }
}

/// The built-in function that takes a pattern, its second value.
const REGEX_MATCH: &str = "regex_match";

/// The texts a program writes that may be a pattern.
#[derive(Debug, Default)]
pub struct Written<'p> {
    /// The patterns written as an argument of `regex_match`, and where.
    pub patterns: Vec<(&'p str, Span)>,
    /// Where the first `regex_match` that takes its pattern from a value is.
    pub from_a_value: Option<Span>,
    /// Every text the program writes, once each, when there is such a call,
    /// and none otherwise.
    pub texts: IndexSet<&'p str, FxBuildHasher>,
}

impl<'p> Written<'p> {
    /// What `program` writes.
    pub fn of(program: &'p Program) -> Self {
        // A function of the program under this name takes the calls by name.
        let own = program
            .statements
            .iter()
            .any(|s| matches!(&s.node, Stmt::FnDecl { name, .. } if name == REGEX_MATCH));
        let mut written = Self::default();
        each_expr(&program.statements, &mut |e, span| match e {
            Expr::Str(text) => {
                written.texts.insert(text);
            }
            // `keys()` gives them as values.
            Expr::Map(entries) => written.texts.extend(entries.iter().map(|(key, _)| &**key)),
            Expr::Call { func, args } => {
                let pattern = match (func.as_ref(), args.as_slice()) {
                    (Expr::Ident(name), [_, pattern]) if name == REGEX_MATCH && !own => pattern,
                    (Expr::Member { member, .. }, [pattern]) if member == REGEX_MATCH => pattern,
                    _ => return,
                };
                match pattern {
                    Arg::Positional(Expr::Str(text)) | Arg::Named(_, Expr::Str(text)) => {
                        written.patterns.push((text, span));
                    }
                    _ => written.from_a_value = written.from_a_value.or(Some(span)),
                }
            }
            _ => {}
        });
        if written.from_a_value.is_none() {
            written.texts.clear();
        }
        written
    }
}

/// Calls `f` with each expression of `stmts`, at any depth, and where it is
/// written: the place of its operator, or of its statement.
fn each_expr<'p>(stmts: &'p [Spanned<Stmt>], f: &mut dyn FnMut(&'p Expr, Span)) {
    fn inside<'p>(e: &'p Expr, span: Span, f: &mut dyn FnMut(&'p Expr, Span)) {
        f(e, span);
        e.each_child(&mut |child| inside(child, span, f));
    }
    for Spanned { node, span } in stmts {
        match node {
            Stmt::VarDecl { value, .. }
            | Stmt::ConstDecl { value, .. }
            | Stmt::Assignment { value, .. }
            | Stmt::Expr(value)
            | Stmt::Return(Some(value)) => inside(value, *span, f),
            Stmt::FnDecl { body, .. } => each_expr(body, f),
            Stmt::While { cond, body } => {
                inside(cond, *span, f);
                each_expr(body, f);
            }
            Stmt::For { iter, body, .. } => {
                inside(iter, *span, f);
                each_expr(body, f);
            }
            Stmt::If {
                cond,
                then_branch,
                elif_branches,
                else_branch,
            } => {
                inside(cond, *span, f);
                each_expr(then_branch, f);
                for (cond, branch) in elif_branches {
                    inside(cond, *span, f);
                    each_expr(branch, f);
                }
                each_expr(else_branch.as_deref().unwrap_or_default(), f);
            }
            Stmt::Emit { fields, .. } => {
                for field in fields {
                    inside(&field.value, *span, f);
                }
            }
            Stmt::StreamDecl {
                source,
                ops,
                op_spans,
                ..
            } => {
                for e in source.expressions() {
                    inside(e, *span, f);
                }
                for (i, op) in ops.iter().enumerate() {
                    for e in op.expressions() {
                        inside(e, op_spans.get(i).copied().unwrap_or(*span), f);
                    }
                }
            }
            Stmt::PatternDecl {
                expr,
                within,
                partition_by,
                ..
            } => {
                let filters = expr.items().into_iter().filter_map(|i| i.filter.as_ref());
                for e in filters.chain(within).chain(partition_by) {
                    inside(e, *span, f);
                }
            }
            Stmt::ConnectorDecl { .. }
            | Stmt::ContextDecl { .. }
            | Stmt::EventDecl { .. }
            | Stmt::TypeDecl { .. }
            | Stmt::Config { .. }
            | Stmt::Import { .. }
            | Stmt::ImportWasmFn { .. }
            | Stmt::Return(None)
            | Stmt::Break
            | Stmt::Continue => {}
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    /// The size in the price is what the library says a form holds on this
    /// machine, but for what all of them hold.
    #[test]
    #[cfg(target_pointer_width = "64")]
    fn a_form_is_priced_for_what_it_holds() {
        let compiler = Compiler::new(MAX_WRITTEN_BYTES);
        let rest = |pattern: &str| {
            let mut left = u64::MAX;
            let (_, nfa) = compiler.compile(pattern, &mut left).unwrap();
            nfa.memory_usage() - size(&nfa)
        };
        for pattern in [
            "a",
            "[a-f0-9]{8}",
            "ab|cd|ef",
            r"\w+@(?:\w|-)+",
            r"(?i)^.*\bend$",
        ] {
            assert_eq!(rest(pattern), rest(""), "{pattern}");
        }
        assert!(rest("") < 1_024, "{}", rest(""));
    }
}
