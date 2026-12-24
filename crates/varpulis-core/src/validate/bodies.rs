//! The statements of a function, and those of them that do nothing.
//!
//! A call of a function gives a value, that of its `return` or of its last
//! statement, and may `emit` events. It changes nothing else: `push(out, a)`
//! gives a new list and leaves `out` as it is. So a statement before the last
//! whose value nothing reads does nothing, unless it calls a function that
//! emits. A declaration there declares nothing, a `break` outside a loop ends
//! the call with no value, and nothing runs after a `return`. Each is refused
//! (E019).
//!
//! A body is one scope: a name holds what a statement before gave it, a
//! parameter, a constant of the program, or else the field of the event the
//! function is called for. A `var` of the program is none of these
//! ([`super::given`]). A `:=` gives any name a value: one that a `let` or a
//! `const` of the body declares, or that nothing there does, is warned about
//! (W040).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use super::args::render;
use super::called::{bound, Called, CalledFor};
use super::calls::{values_given, At, Use};
use super::kinds::quoted;
use super::shapes::Reads;
use super::suggest::did_you_mean;
use super::values::expr;
use super::{kinds, results, Severity, Validator};
use crate::ast::{Arg, BinOp, Expr, Param, Stmt};
use crate::constant;
use crate::span::{Span, Spanned};

/// A statement of a function that does nothing, or the `emit` of one that
/// nothing gives.
pub(super) const DOES_NOTHING: &str = "E019";
/// One name for two things, where the second takes the place of the first.
pub(super) const ONE_NAME: &str = "E018";
/// A `:=` on a name that is declared not to change, or that is not declared.
const ASSIGNED: &str = "W040";

/// The built-ins that give a changed copy of their first argument.
const CHANGED_COPY: &[&str] = &[
    "push",
    "pop",
    "sort",
    "reverse",
    "unique",
    "flatten",
    "set",
    "filter",
    "map",
    "trim",
    "lower",
    "lowercase",
    "upper",
    "uppercase",
    "replace",
];

/// The checks of the body of a function: its `statements`, where the
/// functions of `emitting` reach an `emit`. `called` is where it is called.
pub(super) fn check(
    v: &mut Validator,
    params: &[Param],
    statements: &[Spanned<Stmt>],
    emitting: &BTreeMap<&str, &str>,
    called: Option<&Called<'_>>,
) {
    let declared: Vec<_> = params.iter().map(|p| p.name.as_str()).collect();
    let mut body = Body {
        names: declared.iter().copied().collect(),
        declared,
        fixed: HashMap::new(),
        again: HashSet::new(),
        called,
        emitting,
        left_out: false,
        in_a_loop: false,
        of_a_for: HashSet::new(),
    };
    body.statements(v, statements, true);
}

/// E018 on a name that two of the parameters of `whose` have. One that
/// starts with `_` is not read.
pub(super) fn parameters<'n>(
    v: &mut Validator,
    whose: &str,
    names: impl Iterator<Item = &'n str>,
    span: Span,
) {
    let mut seen = BTreeSet::new();
    for name in names.filter(|name| !name.starts_with('_')) {
        if !seen.insert(name) {
            v.emit_with_hint(
                Severity::Error,
                span,
                ONE_NAME,
                format!("{whose} has two parameters `{name}`, and reads the last under that name"),
                "rename one of them".to_string(),
            );
        }
    }
}

/// The body of a function, up to the statement read.
struct Body<'p> {
    /// The names bound so far.
    names: HashSet<&'p str>,
    /// Those of them that are declared, and not only given a value by a `:=`.
    declared: Vec<&'p str>,
    /// Those that a `let` or a `const` declares, each with the word.
    fixed: HashMap<&'p str, &'static str>,
    /// Those that the loops around bind: a pass reads what the one before gave
    /// them.
    again: HashSet<&'p str>,
    called: Option<&'p Called<'p>>,
    emitting: &'p BTreeMap<&'p str, &'p str>,
    /// The constants of the program leave out the statement read
    /// ([`kinds::leaves_out`]).
    left_out: bool,
    in_a_loop: bool,
    /// The variables of the `for`s read so far: each pass gives them a value.
    of_a_for: HashSet<&'p str>,
}

impl<'p> Body<'p> {
    /// `last`: the value of the last of them is that of the call.
    fn statements(&mut self, v: &mut Validator, statements: &'p [Spanned<Stmt>], last: bool) {
        let around = self.left_out;
        for (i, stmt) in statements.iter().enumerate() {
            let last = last && i + 1 == statements.len();
            self.statement(v, &stmt.node, stmt.span, last);
            if let (Some(word), Some(next)) = (self.ends_by(&stmt.node), statements.get(i + 1)) {
                let message = format!("nothing runs after a `{word}`");
                let hint = format!("write it before the `{word}`, or take it out");
                does_nothing(v, message, hint, next.span);
                break;
            }
            self.left_out |= self.is_ended_by(v, &stmt.node);
        }
        self.left_out = around;
    }

    /// The statements of a branch, which the constants leave out when `left_out`.
    fn branch(
        &mut self,
        v: &mut Validator,
        statements: &'p [Spanned<Stmt>],
        last: bool,
        left_out: bool,
    ) {
        let around = self.left_out;
        self.left_out |= left_out;
        self.statements(v, statements, last);
        self.left_out = around;
    }

    /// Whether the constants may end the run of a block at `stmt`: an `if` that
    /// they decide, whose branch ends by a `return`.
    fn is_ended_by(&self, v: &Validator, stmt: &Stmt) -> bool {
        let Stmt::If {
            cond,
            then_branch,
            elif_branches,
            else_branch,
        } = stmt
        else {
            return self.ends_by(stmt).is_some();
        };
        let ends = |body: &[Spanned<Stmt>]| {
            let last = body.last();
            last.is_some_and(|stmt| self.is_ended_by(v, &stmt.node))
        };
        let elifs = elif_branches.iter().map(|(cond, body)| (cond, body));
        for (cond, body) in std::iter::once((cond, then_branch)).chain(elifs) {
            if kinds::leaves_out(v, cond, false) && ends(body) {
                return true;
            }
            // On an event, or always, it goes no further.
            if !kinds::leaves_out(v, cond, true) {
                return false;
            }
        }
        else_branch.as_deref().is_some_and(ends)
    }

    /// The word by which `stmt` ends the run of its block. A `break` outside a
    /// loop is refused as such.
    const fn ends_by(&self, stmt: &Stmt) -> Option<&'static str> {
        match stmt {
            Stmt::Return(_) => Some("return"),
            Stmt::Break if self.in_a_loop => Some("break"),
            Stmt::Continue if self.in_a_loop => Some("continue"),
            _ => None,
        }
    }

    fn statement(&mut self, v: &mut Validator, stmt: &'p Stmt, span: Span, last: bool) {
        match stmt {
            Stmt::VarDecl {
                mutable,
                name,
                value,
                ..
            } => {
                self.value(v, value, Use::Given(None), span);
                self.declares(name, (!mutable).then_some("let"));
            }
            Stmt::ConstDecl { name, value, .. } => {
                self.value(v, value, Use::Given(None), span);
                self.declares(name, Some("const"));
            }
            Stmt::Assignment { name, value } => {
                self.value(v, value, Use::Given(None), span);
                self.assigned(v, name, value, span);
            }
            Stmt::Return(Some(value)) => self.value(v, value, Use::Given(None), span),
            Stmt::Expr(e) => {
                let said = v.diagnostics.len();
                self.value(v, e, Use::Given(None), span);
                if !last && v.diagnostics.len() == said {
                    self.read_by_nothing(v, e, span);
                }
            }
            Stmt::Emit { fields, .. } => {
                for field in fields {
                    self.value(v, &field.value, Use::Given(Some(&field.name)), span);
                }
            }
            Stmt::If {
                cond,
                then_branch,
                elif_branches,
                else_branch,
            } => {
                let around = self.left_out;
                self.condition(v, cond, "the `if`", span);
                self.branch(v, then_branch, last, kinds::leaves_out(v, cond, true));
                self.left_out |= kinds::leaves_out(v, cond, false);
                for (cond, branch) in elif_branches {
                    self.condition(v, cond, "the `elif`", span);
                    self.branch(v, branch, last, kinds::leaves_out(v, cond, true));
                    self.left_out |= kinds::leaves_out(v, cond, false);
                }
                if let Some(branch) = else_branch {
                    self.statements(v, branch, last);
                }
                self.left_out = around;
            }
            Stmt::For { var, iter, body } => {
                let said = v.diagnostics.len();
                self.value(v, iter, Use::Read, span);
                if v.diagnostics.len() == said {
                    let anywhere = Reads::anywhere();
                    kinds::gone_through(v, var, iter, self.at(&anywhere), span);
                }
                self.declares(var, None);
                self.of_a_for.insert(var);
                self.repeated(v, body);
            }
            Stmt::While { cond, body } => {
                // Read again after each pass, which binds the names of the body.
                self.again.extend(bound(body));
                self.condition(v, cond, "the `while`", span);
                let left_out = self.left_out || kinds::leaves_out(v, cond, true);
                let around = std::mem::replace(&mut self.left_out, left_out);
                self.repeated(v, body);
                self.left_out = around;
            }
            Stmt::Return(None) => {}
            Stmt::Break => self.leaves_a_loop(v, "break", span),
            Stmt::Continue => self.leaves_a_loop(v, "continue", span),
            Stmt::StreamDecl { .. } => declares_nothing(v, "stream", span),
            Stmt::PatternDecl { .. } => declares_nothing(v, "pattern", span),
            Stmt::EventDecl { .. } => declares_nothing(v, "event", span),
            Stmt::TypeDecl { .. } => declares_nothing(v, "type", span),
            Stmt::ConnectorDecl { .. } => declares_nothing(v, "connector", span),
            Stmt::ContextDecl { .. } => declares_nothing(v, "context", span),
            Stmt::FnDecl { .. } => declares_nothing(v, "fn", span),
            Stmt::Config { .. } => declares_nothing(v, "config", span),
            Stmt::Import { .. } | Stmt::ImportWasmFn { .. } => {
                declares_nothing(v, "import", span);
            }
        }
    }

    /// Binds `name`, which does not change when it is declared with the word
    /// `fixed`.
    fn declares(&mut self, name: &'p str, fixed: Option<&'static str>) {
        self.names.insert(name);
        self.declared.push(name);
        match fixed {
            Some(word) => self.fixed.insert(name, word),
            None => self.fixed.remove(name),
        };
    }

    /// W040 on the `:=` that gives `value` to `name`, once for each name.
    fn assigned(&mut self, v: &mut Validator, name: &'p str, value: &Expr, span: Span) {
        let written = render(&Expr::Ident(name.to_string()));
        let (message, hint) = if let Some(word) = self.fixed.remove(name) {
            (
                format!("`{written}` is declared with `{word}`, which says it does not change"),
                format!("declare it with `var`: `var {written} = ...`"),
            )
        } else if self.names.contains(name) {
            return;
        } else {
            let or = if v.symbols.variables.contains_key(name) {
                format!("; the `{written}` of the program keeps its value")
            } else {
                did_you_mean(name, &self.declared)
            };
            // `n := n + x`, which adds to what it has none of.
            let first = match value {
                _ if !constant::names(value).contains(&name) => "...",
                Expr::Call { .. } => "[]",
                Expr::Binary { op: BinOp::Mul, .. } => "1",
                _ => "0",
            };
            let above = match first {
                "..." => "",
                _ if self.in_a_loop => ", its first value, above the loop",
                _ => ", its first value, above it",
            };
            (
                format!("nothing in the function declares `{written}`"),
                format!("write `var {written} = {first}`{above}{or}"),
            )
        };
        self.names.insert(name);
        // `seen := seen + 1`: that `seen` has no value is said already.
        let of_it = format!("`{written}` has no value");
        let mut said = v.diagnostics.iter();
        if !said.any(|d| d.span == span && d.message.starts_with(&of_it)) {
            v.emit_with_hint(Severity::Warning, span, ASSIGNED, message, hint);
        }
    }

    /// How to give `value` to `name`, for a hint.
    fn how_to_assign(&self, name: &str, value: &str) -> String {
        let assign = format!("write `{name} := {value}`");
        match self.fixed.get(name) {
            Some(_) => format!("declare `{name}` with `var`, and {assign}"),
            None => assign,
        }
    }

    /// The body of a loop: the value of its last statement is not that of
    /// the call.
    fn repeated(&mut self, v: &mut Validator, body: &'p [Spanned<Stmt>]) {
        self.again.extend(bound(body));
        let around = std::mem::replace(&mut self.in_a_loop, true);
        self.statements(v, body, false);
        self.in_a_loop = around;
    }

    fn value(&self, v: &mut Validator, e: &Expr, used: Use<'_>, span: Span) {
        let anywhere = Reads::anywhere();
        expr(v, e, self.at(&anywhere).using(used), span);
    }

    fn condition(&self, v: &mut Validator, e: &Expr, place: &str, span: Span) {
        let anywhere = Reads::anywhere();
        let at = self.at(&anywhere);
        kinds::test(v, e, at, place, span);
        expr(v, e, at, span);
    }

    /// A function is called for any event: what a name that no statement
    /// binds holds is not known, but where it is called for the match of a
    /// join.
    fn at<'a>(&'a self, anywhere: &'a Reads<'p>) -> At<'a, 'p> {
        let at = At::of(anywhere).in_a_body(&self.names, &self.again);
        let at = at.with_aliases(self.called.map(|called| &called.aliases));
        let at = at.where_called(self.called);
        let events = self.called.and_then(Called::events_of_joins);
        let called = events.map(|events| CalledFor {
            events,
            again: &self.again,
        });
        at.called_for(called).left_out_when(self.left_out)
    }

    /// E019 on the statement `e`, which is not the last. A name or a literal
    /// alone says nothing to compute: `pass`, or a string that says what the
    /// function is for.
    fn read_by_nothing(&self, v: &mut Validator, e: &Expr, span: Span) {
        let mut called = Vec::new();
        results::calls(e, &mut called);
        let computes = !matches!(
            e.literal(),
            Expr::Null
                | Expr::Bool(_)
                | Expr::Int(_)
                | Expr::Float(_)
                | Expr::Str(_)
                | Expr::Duration(_)
                | Expr::Timestamp(_)
                | Expr::Ident(_)
                | Expr::Member { .. }
                | Expr::OptionalMember { .. }
        );
        if !computes || called.iter().any(|name| self.emitting.contains_key(name)) {
            return;
        }
        let written = quoted(e);
        let (why, hint) = match (changed(v, e), e) {
            (Some((name, call)), _) => (
                format!("it gives a changed copy of `{name}`, which nothing reads"),
                if self.of_a_for.contains(name.as_str()) {
                    format!(
                        "name the copy, `let y = {call}`, and read `y`: each pass gives \
                         `{name}` a value"
                    )
                } else {
                    self.how_to_assign(&name, &call)
                },
            ),
            (None, Expr::Binary { op, left, right })
                if *op == BinOp::Eq && matches!(**left, Expr::Ident(_)) =>
            {
                let (name, value) = (render(left), render(right));
                (
                    "nothing reads whether the two are equal".to_string(),
                    format!(
                        "to give `{name}` a value, {}",
                        self.how_to_assign(&name, &value)
                    ),
                )
            }
            _ => (
                "nothing reads its value".to_string(),
                "name it, `let y = ...`, and read the name, or take the line out".to_string(),
            ),
        };
        does_nothing(v, format!("{written} does nothing: {why}"), hint, span);
    }

    /// E019 on a `break` or a `continue` that no loop holds.
    fn leaves_a_loop(&self, v: &mut Validator, word: &str, span: Span) {
        if !self.in_a_loop {
            let message = format!(
                "`{word}` is in no loop: it ends the call, and the function gives no value"
            );
            let hint = format!(
                "`return x` ends the call and gives `x`; a `for` or a `while` reads a `{word}`"
            );
            does_nothing(v, message, hint, span);
        }
    }
}

/// The name that a built-in called in `e` gives a changed copy of, and the
/// call to assign to it: `out` and `push(out, a)` for `out.push(a)`.
fn changed(v: &Validator, e: &Expr) -> Option<(String, String)> {
    let Expr::Call { func, args } = e else {
        return None;
    };
    let function = match func.as_ref() {
        Expr::Ident(name) if !v.symbols.functions.contains_key(name) => name,
        Expr::Member { member, .. } => member,
        _ => return None,
    };
    let given: Vec<&Expr> = values_given(func, args).collect();
    let name = match given.first() {
        Some(Expr::Ident(name)) if CHANGED_COPY.contains(&function.as_str()) => name,
        _ => return None,
    };
    // `.filter()` and `.map()` are methods alone.
    let call = if matches!(function.as_str(), "filter" | "map") {
        render(e)
    } else {
        let args = given.into_iter().cloned().map(Arg::Positional);
        render(&Expr::Call {
            func: Box::new(Expr::Ident(function.clone())),
            args: args.collect(),
        })
    };
    Some((render(&Expr::Ident(name.clone())), call))
}

fn declares_nothing(v: &mut Validator, what: &str, span: Span) {
    let a = if what.starts_with(['e', 'i']) {
        "an"
    } else {
        "a"
    };
    does_nothing(
        v,
        format!("{a} `{what}` in the body of a function declares nothing"),
        format!("write the `{what}` outside the function, from the start of its line"),
        span,
    );
}

fn does_nothing(v: &mut Validator, message: String, hint: String, span: Span) {
    v.emit_with_hint(Severity::Error, span, DOES_NOTHING, message, hint);
}
