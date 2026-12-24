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

use std::collections::HashSet;

use indexmap::IndexSet;
use regex_automata::nfa::thompson::{self, State, WhichCaptures, NFA};
use regex_syntax::ast::parse::ParserBuilder;
use regex_syntax::ast::{
    self, Ast, ClassBracketed, ClassSet, ClassSetBinaryOp, ClassSetBinaryOpKind, ClassSetItem,
    ClassUnicodeKind, Flag, Visitor,
};
use regex_syntax::hir::translate::Translator;
use regex_syntax::hir::{Class, ClassUnicode, ClassUnicodeRange, Hir, HirKind};
use rustc_hash::FxBuildHasher;

use crate::ast::{Arg, Expr, Program, Stmt};
use crate::span::Span;

/// How deep the groups and the classes of a pattern may nest.
const MAX_NESTING: u32 = 250;
/// The largest compiled form of a pattern the program writes, in bytes.
pub const MAX_WRITTEN_BYTES: usize = 10 << 20;
/// The largest compiled form of a pattern built from values, in bytes: about
/// what the default budget of an evaluation pays for.
pub const MAX_BUILT_BYTES: usize = 128 << 10;
/// What the patterns a program writes may take to compile together, in
/// steps.
pub(crate) const MAX_PROGRAM_STEPS: u64 = 1 << 31;

/// Steps of a compile, whatever the pattern.
const COMPILE: u64 = 4096;
/// Steps of reading a pattern, for each of its bytes.
const PATTERN_BYTE: u64 = 256;
/// Steps of a class by name, `\w` or `\pL`: hundreds of ranges.
const NAMED_CLASS: u64 = 4096;
/// Steps of a class by name and value: `\p{age=12.0}` merges a table for
/// each version up to it.
const VALUED_CLASS: u64 = 1 << 16;
/// Steps of a range that a class holds when an item is added to it at its
/// end, or when it is negated.
const READ_RANGE: u64 = 4;
/// Steps of a range that a class holds when an item is added elsewhere, or
/// of two classes one of which is taken from the other.
const SORTED_RANGE: u64 = 16;
/// Steps of a range of a class that `(?i)` folds.
const FOLDED_RANGE: u64 = 16;
/// Steps of each character of a range that holds one with another case.
const FOLDED_CHARACTER: u64 = 4;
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
        pay(left, COMPILE + PATTERN_BYTE * pattern.len() as u64)?;
        let mut parser = ParserBuilder::new().nest_limit(MAX_NESTING).build();
        let tree = parser
            .parse(pattern)
            .map_err(|e| Refused::Syntax(e.kind().to_string()))?;
        ast::visit(&tree, Classes::new(pattern, left))?;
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
        State::Union { alternates } => 4 * alternates.len(),
        _ => 0,
    };
    nfa.states().iter().map(|state| 24 + edges(state)).sum()
}

fn pay(left: &mut u64, steps: u64) -> Result<(), Refused> {
    *left = left.checked_sub(steps).ok_or(Refused::Unpaid)?;
    Ok(())
}

/// Pays for the classes of a pattern. The parser builds a class an item at a
/// time, and has its ranges in order after each: what an item costs depends
/// on the ranges the class holds by then. So this builds each class as the
/// parser does, and pays for each item before it adds it.
struct Classes<'a> {
    pattern: &'a str,
    /// Whether `(?i)` holds where the walk is.
    folds: bool,
    /// Whether it did before each group the walk is in.
    groups: Vec<bool>,
    /// The classes the walk is in, the innermost last.
    open: Vec<Held>,
    left: &'a mut u64,
}

/// The characters of a class, as far as it is built.
struct Held {
    set: ClassUnicode,
    /// Whether it is known to hold them in every case.
    folded: bool,
}

impl Held {
    fn new(ranges: impl IntoIterator<Item = ClassUnicodeRange>) -> Self {
        let set = ClassUnicode::new(ranges);
        Self {
            folded: set.ranges().is_empty(),
            set,
        }
    }

    fn len(&self) -> u64 {
        self.set.ranges().len() as u64
    }
}

/// Where the characters that have another case are, with few others among
/// them.
const CASED: [(char, char); 19] = [
    ('\u{41}', '\u{29e}'),
    ('\u{345}', '\u{586}'),
    ('\u{10a0}', '\u{10ff}'),
    ('\u{13a0}', '\u{13fd}'),
    ('\u{1c80}', '\u{1cbf}'),
    ('\u{1d79}', '\u{1ffc}'),
    ('\u{2126}', '\u{2184}'),
    ('\u{24b6}', '\u{24e9}'),
    ('\u{2c00}', '\u{2d2d}'),
    ('\u{a640}', '\u{a69b}'),
    ('\u{a722}', '\u{a7f6}'),
    ('\u{ab53}', '\u{abbf}'),
    ('\u{fb05}', '\u{fb06}'),
    ('\u{ff21}', '\u{ff5a}'),
    ('\u{10400}', '\u{105bc}'),
    ('\u{10c80}', '\u{10d85}'),
    ('\u{118a0}', '\u{118df}'),
    ('\u{16e40}', '\u{16e7f}'),
    ('\u{1e900}', '\u{1e943}'),
];

/// Whether a range holds one of them, about.
fn cased(range: &ClassUnicodeRange) -> bool {
    let place = CASED.partition_point(|&(_, end)| end < range.start());
    CASED
        .get(place)
        .is_some_and(|&(start, _)| start <= range.end())
}

impl<'a> Classes<'a> {
    fn new(pattern: &'a str, left: &'a mut u64) -> Self {
        Self {
            pattern,
            folds: false,
            groups: Vec::new(),
            open: Vec::new(),
            left,
        }
    }

    /// Adds `other` to the class the walk is in. Its ranges are in order
    /// again after: a look at each when they come after those it holds, and
    /// a sort otherwise.
    fn add(&mut self, other: &Held) -> Result<(), Refused> {
        let Some(held) = self.open.last_mut() else {
            return Ok(());
        };
        let after = match (held.set.ranges().last(), other.set.ranges().first()) {
            (Some(last), Some(first)) => u32::from(last.end()) + 1 < u32::from(first.start()),
            _ => true,
        };
        let range = if after { READ_RANGE } else { SORTED_RANGE };
        pay(self.left, range * (held.len() + other.len()))?;
        if other.len() > 0 && held.set != other.set {
            held.set.union(&other.set);
            held.folded &= other.folded;
        }
        Ok(())
    }

    /// Adds the characters from `start` to `end`.
    fn push(&mut self, start: char, end: char) -> Result<(), Refused> {
        self.add(&Held::new([ClassUnicodeRange::new(start, end)]))?;
        if let Some(held) = self.open.last_mut() {
            held.folded = false;
        }
        Ok(())
    }

    /// Under `(?i)`, adds the other cases of the characters of `held`. The
    /// parser reads one by one the characters of each range that holds one
    /// with another case, and passes over the other ranges.
    fn fold(&mut self, held: &mut Held) -> Result<(), Refused> {
        if !self.folds || held.folded {
            return Ok(());
        }
        let read = held.set.iter().filter(|range| cased(range));
        let characters: u64 = read.map(|range| range.len() as u64).sum();
        pay(
            self.left,
            FOLDED_RANGE * held.len() + FOLDED_CHARACTER * characters,
        )?;
        let cased = CASED.map(|(start, end)| ClassUnicodeRange::new(start, end));
        let mut cased = ClassUnicode::new(cased);
        cased.intersect(&held.set);
        cased.case_fold_simple();
        held.set.union(&cased);
        held.folded = true;
        Ok(())
    }

    /// Ends the innermost class.
    fn close(&mut self, negated: bool) -> Result<Held, Refused> {
        let mut held = self.open.pop().unwrap_or_else(|| Held::new([]));
        self.fold(&mut held)?;
        if negated {
            pay(self.left, READ_RANGE * held.len())?;
            held.set.negate();
        }
        Ok(held)
    }

    /// The class that an item by name is.
    fn named(&mut self, item: &ClassSetItem) -> Result<Held, Refused> {
        let (steps, folds, negated) = match item {
            ClassSetItem::Unicode(class) => {
                (looked_up(&class.kind), self.folds, class.is_negated())
            }
            ClassSetItem::Ascii(class) => (0, self.folds, class.negated),
            // `\w`, `\d` or `\s`, that hold every case.
            _ => (NAMED_CLASS, false, false),
        };
        pay(self.left, steps)?;
        let mut held = characters(self.pattern, item);
        if folds && negated {
            // It is folded, then negated: what is read is what it leaves
            // out, every character for a class that holds none.
            held.set.negate();
            held.folded = false;
            self.fold(&mut held)?;
            held.set.negate();
        } else if folds {
            self.fold(&mut held)?;
        }
        Ok(held)
    }
}

/// Steps of finding a class by name.
fn looked_up(kind: &ClassUnicodeKind) -> u64 {
    match kind {
        ClassUnicodeKind::NamedValue { .. } => VALUED_CLASS,
        _ => NAMED_CLASS,
    }
}

/// The characters of an item of a class, its case as written.
fn characters(pattern: &str, item: &ClassSetItem) -> Held {
    let class = Ast::class_bracketed(ClassBracketed {
        span: *item.span(),
        negated: false,
        kind: ClassSet::Item(item.clone()),
    });
    let hir = Translator::new().translate(pattern, &class);
    match hir.map(Hir::into_kind) {
        Ok(HirKind::Class(Class::Unicode(set))) => Held { set, folded: false },
        // One character.
        Ok(HirKind::Literal(literal)) => {
            let one = std::str::from_utf8(&literal.0).unwrap_or_default().chars();
            Held::new(one.map(|c| ClassUnicodeRange::new(c, c)))
        }
        // None, or an error, which the parser gives for the whole pattern.
        _ => Held::new([]),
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
            Ast::Group(group) => {
                self.groups.push(self.folds);
                group.flags()
            }
            Ast::ClassBracketed(_) => {
                self.open.push(Held::new([]));
                None
            }
            _ => None,
        };
        if let Some(folds) = flags.and_then(|f| f.flag_state(Flag::CaseInsensitive)) {
            self.folds = folds;
        }
        Ok(())
    }

    fn visit_post(&mut self, node: &Ast) -> Result<(), Refused> {
        match node {
            // What it set ends with it.
            Ast::Group(_) => self.folds = self.groups.pop().unwrap_or_default(),
            Ast::ClassPerl(_) => pay(self.left, NAMED_CLASS)?,
            Ast::ClassUnicode(class) if self.folds => {
                self.named(&ClassSetItem::Unicode((**class).clone()))?;
            }
            Ast::ClassUnicode(class) => pay(self.left, looked_up(&class.kind))?,
            Ast::ClassBracketed(class) => {
                self.close(class.negated)?;
            }
            _ => {}
        }
        Ok(())
    }

    fn visit_class_set_item_pre(&mut self, item: &ClassSetItem) -> Result<(), Refused> {
        if matches!(item, ClassSetItem::Bracketed(_)) {
            self.open.push(Held::new([]));
        }
        Ok(())
    }

    fn visit_class_set_item_post(&mut self, item: &ClassSetItem) -> Result<(), Refused> {
        let held = match item {
            // Its items came before it.
            ClassSetItem::Empty(_) | ClassSetItem::Union(_) => return Ok(()),
            ClassSetItem::Literal(one) => return self.push(one.c, one.c),
            ClassSetItem::Range(ends) => return self.push(ends.start.c, ends.end.c),
            ClassSetItem::Bracketed(class) => self.close(class.negated)?,
            _ => self.named(item)?,
        };
        self.add(&held)
    }

    fn visit_class_set_binary_op_pre(&mut self, _: &ClassSetBinaryOp) -> Result<(), Refused> {
        self.open.push(Held::new([]));
        Ok(())
    }

    fn visit_class_set_binary_op_in(&mut self, _: &ClassSetBinaryOp) -> Result<(), Refused> {
        self.open.push(Held::new([]));
        Ok(())
    }

    fn visit_class_set_binary_op_post(&mut self, op: &ClassSetBinaryOp) -> Result<(), Refused> {
        let (right, mut left) = (self.close(false)?, self.close(false)?);
        pay(self.left, SORTED_RANGE * (left.len() + right.len()))?;
        match op.kind {
            ClassSetBinaryOpKind::Intersection => left.set.intersect(&right.set),
            ClassSetBinaryOpKind::Difference => left.set.difference(&right.set),
            ClassSetBinaryOpKind::SymmetricDifference => left.set.symmetric_difference(&right.set),
        }
        self.add(&left)
    }
}

/// The built-in function that takes a pattern, its second value.
const REGEX_MATCH: &str = "regex_match";

/// The texts a program writes that may be a pattern.
#[derive(Debug, Default)]
pub struct Literals<'p> {
    /// The patterns written as an argument of `regex_match`, and where.
    pub patterns: Vec<(&'p str, Span)>,
    /// Where the first `regex_match` that takes its pattern from a value is.
    pub(crate) from_a_value: Option<Span>,
    /// Every text the program writes, once each, when there is such a call,
    /// and none otherwise.
    pub texts: IndexSet<&'p str, FxBuildHasher>,
}

impl<'p> Literals<'p> {
    /// What `program` writes.
    pub fn of(program: &'p Program) -> Self {
        // A function of the program under this name takes the calls by name.
        let own = program
            .statements
            .iter()
            .any(|s| matches!(&s.node, Stmt::FnDecl { name, .. } if name == REGEX_MATCH));
        let mut written = Self::default();
        let mut constants = HashSet::new();
        program.each_expr(&mut |e, span| match e {
            Expr::Constant(_) => written.add(e, &mut constants),
            Expr::Call { func, args } => {
                let pattern = match (func.as_ref(), args.as_slice()) {
                    (Expr::Ident(name), [_, pattern]) if name == REGEX_MATCH && !own => pattern,
                    (Expr::Member { member, .. }, [pattern]) if member == REGEX_MATCH => pattern,
                    _ => return,
                };
                let (Arg::Positional(pattern) | Arg::Named(_, pattern)) = pattern;
                match pattern.literal() {
                    Expr::Str(text) => written.patterns.push((text, span)),
                    _ => written.from_a_value = written.from_a_value.or(Some(span)),
                }
            }
            e => written.add_text(e),
        });
        if written.from_a_value.is_none() {
            written.texts.clear();
        }
        written
    }

    /// Adds the texts of the literal `e`, at any depth: those of a constant once,
    /// for all that read it or hold it.
    fn add(&mut self, e: &'p Expr, constants: &mut HashSet<*const Expr>) {
        let literal = e.literal();
        if !std::ptr::eq(literal, e) && !constants.insert(literal) {
            return;
        }
        self.add_text(literal);
        literal.each_child(&mut |child| self.add(child, constants));
    }

    /// Adds the text that `e` writes itself.
    fn add_text(&mut self, e: &'p Expr) {
        match e {
            Expr::Str(text) => {
                self.texts.insert(text);
            }
            // `keys()` gives them as values.
            Expr::Map(entries) => self.texts.extend(entries.iter().map(|(key, _)| &**key)),
            _ => {}
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    /// The steps `pattern` takes to compile, and those of its form in them.
    fn taken(pattern: &str) -> (u64, u64) {
        let mut left = u64::MAX;
        let compiled = Compiler::new(MAX_WRITTEN_BYTES).compile(pattern, &mut left);
        let (_, nfa) = compiled.unwrap_or_else(|why| panic!("{pattern}: {why}"));
        (u64::MAX - left, 8 * size(&nfa) as u64)
    }

    /// What the classes of a pattern take, to the step, beside its bytes and
    /// its form. The Ogham letters are one range, and have one case.
    #[test]
    fn the_classes_of_a_pattern_take_these_steps() {
        for (pattern, classes) in [
            ("", 0),
            ("(?i)abc|def", 0),
            (r"\w", 4_096),
            (r"\p{Ogham}", 4_096),
            (r"\p{sc=Ogham}", 65_536),
            // In brackets, 4 for each range the class holds with the new one,
            // 16 when it has to be put in order.
            ("[a-f]", 4),
            ("[a-fx]", 4 + 2 * 4),
            ("[xa-f]", 4 + 2 * 16),
            ("[^xa-f]", 4 + 2 * 16 + 2 * 4),
            (r"[\p{Ogham}x]", 4_096 + 4 + 2 * 16),
            (r"[\p{sc=Ogham}]", 65_536 + 4),
            ("[[a-f]x]", 4 + 4 + 2 * 4),
            ("[a-f&&c-z]", 4 + 4 + 2 * 16 + 4),
            // Under `(?i)`, 16 for each range, and 4 for each character of
            // one that holds some with another case.
            (r"(?i)\d", 4_096),
            (r"(?i)\p{Ogham}", 4_096 + 16),
            (r"(?i)\P{Ogham}", 4_096 + 16),
            // It leaves every character out.
            (r"(?i)\P{any}", 4_096 + 16 + 0x11_0000 * 4),
            ("(?i)[a-f]", 4 + 16 + 6 * 4),
            ("(?i:[a-f])", 4 + 16 + 6 * 4),
            ("(?i)(?:a)[a-f]", 4 + 16 + 6 * 4),
            ("(?i)[^a-f]", 4 + 16 + 6 * 4 + 2 * 4),
            (r"(?i)[\p{Ogham}x]", 4_096 + 16 + 4 + 2 * 16 + 2 * 16 + 4),
            ("(?i)[[a-f]]", 4 + 16 + 6 * 4 + 2 * 4),
            // What `(?i)` folds once, it folds again with what comes after.
            ("(?i)[[0-9]0-9]", 4 + 16 + 4 + 2 * 16 + 16),
            // Ten ranges, two of them between letters.
            (r"(?i)[\s]", 4_096 + 10 * 4 + 10 * 16 + 2 * 4),
            // `c-z` becomes four ranges, with those of `k` and of `s`.
            (
                "(?i)[a-f&&c-z]",
                4 + 4 + (16 + 6 * 4) + (16 + 24 * 4) + 6 * 16 + 2 * 4,
            ),
        ] {
            let (steps, form) = taken(pattern);
            let bytes = 4_096 + 256 * pattern.len() as u64;
            assert_eq!(steps - bytes - form, classes, "{pattern}");
        }
    }

    /// What `(?i)` says ends with its group, and at a `(?-i)`.
    #[test]
    fn a_class_pays_for_its_cases_where_they_are_folded() {
        for (one, other) in [
            ("(?i:a)[b-f]", "[b-f](?i:a)"),
            ("(?:(?i)a)[b-f]", "[b-f](?:(?i)a)"),
            ("(?i)a(?-i)[b-f]", "[b-f](?i)a(?-i)"),
            ("(?i)(?-i:[b-f])a", "(?i)a(?-i:[b-f])"),
        ] {
            assert_eq!(taken(one), taken(other), "{one}");
        }
    }

    /// A pattern that an event may carry is far from the default budget of an
    /// evaluation, whatever its flags and the classes in its classes.
    #[test]
    fn a_usual_pattern_costs_little_to_compile() {
        for pattern in [
            r"(?i)[\pL0-9]+",
            "(?i)[[a-z]_]+",
            r"(?i:error)\s+[\pL_]+",
            r"(?i)[^\s,]+@[\w.-]+",
            r"(?i)[\W_]+",
            r"(?i)[a-z0-9--[aeiou]]{4,}",
        ] {
            let (steps, _) = taken(pattern);
            assert!(steps < 400_000, "{pattern}: {steps} steps");
        }
        // A class pays for what it holds when each item comes.
        let marks = "!#$%*+,./:;<=>?@".repeat(50);
        let (after, before) = (format!(r"[\w{marks}]"), format!(r"[{marks}\w]"));
        let (after, before) = (taken(&after).0, taken(&before).0);
        assert!(after > 10 * before, "{after} steps, {before}");
    }

    /// `(?i)` reads no character out of these spans.
    #[test]
    fn the_characters_with_another_case_are_in_their_spans() {
        let mut others = ClassUnicode::new(CASED.map(|(a, b)| ClassUnicodeRange::new(a, b)));
        others.negate();
        let mut folded = others.clone();
        folded.case_fold_simple();
        assert_eq!(folded, others);
    }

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
            "(?:a+|b+|c+)d",
            r"\w+@(?:\w|-)+",
            r"(?i)^.*\bend$",
        ] {
            assert_eq!(rest(pattern), rest(""), "{pattern}");
        }
        assert!(rest("") < 1_024, "{}", rest(""));
    }
}
