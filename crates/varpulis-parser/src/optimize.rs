//! AST-level constant folding optimization pass.
//!
//! Evaluates constant arithmetic expressions at compile time, reducing
//! runtime computation. Applied after parsing, before the AST reaches
//! the runtime engine.

use std::borrow::Cow;
use std::sync::Arc;

use varpulis_core::ast::*;
use varpulis_core::constant::{self, Constant};
use varpulis_core::{arith, Value};

/// Fold constants in an entire program. What a constant is declared with stays
/// as it is written: it is read when the program loads, once.
pub fn fold_program(mut program: Program) -> Program {
    for s in &mut program.statements {
        match &mut s.node {
            Stmt::ConstDecl { .. } | Stmt::VarDecl { mutable: false, .. } => {}
            stmt => fold_stmt(stmt),
        }
    }
    program
}

fn fold_stmt(stmt: &mut Stmt) {
    match stmt {
        Stmt::FnDecl { body, .. } => {
            for s in body {
                s.node.each_expr_mut(&mut fold);
            }
        }
        Stmt::StreamDecl { source, ops, .. } => {
            let at_load = matches!(source, StreamSource::Timer(_));
            let of_the_source = source.expressions_mut().into_iter();
            of_the_source.for_each(folding(at_load));
            for op in ops {
                let at_load = matches!(
                    op,
                    StreamOp::Window(_)
                        | StreamOp::Within(_)
                        | StreamOp::Watermark(_)
                        | StreamOp::AllowedLateness(_)
                );
                op.expressions_mut().into_iter().for_each(folding(at_load));
            }
        }
        Stmt::PatternDecl { expr, within, .. } => {
            let steps = expr.items_mut().into_iter();
            steps.filter_map(|step| step.filter.as_mut()).for_each(fold);
            within.iter_mut().for_each(fold_at_load);
        }
        stmt => stmt.each_expr_mut(&mut fold),
    }
}

fn folding(at_load: bool) -> fn(&mut Expr) {
    if at_load {
        fold_at_load
    } else {
        fold
    }
}

/// Fold a duration or a count that is read once, when the program loads. A
/// division that leaves a fraction out stays there as it is written: the checker
/// says what it is.
fn fold_at_load(expr: &mut Expr) {
    let whole: &Expr = expr;
    let is_cut = constant::cut_division(whole).map(|cut| std::ptr::eq(cut, whole));
    match (is_cut, expr) {
        (None, expr) => fold(expr),
        (Some(is_cut), Expr::Binary { left, right, .. }) => {
            for side in [left, right] {
                if !is_cut || !matches!(**side, Expr::Binary { .. }) {
                    fold_at_load(side);
                }
            }
        }
        _ => {}
    }
}

/// Recursively fold constant expressions.
pub(crate) fn fold(expr: &mut Expr) {
    match &mut *expr {
        Expr::Call { func, args } => {
            // The quantile, read when the program loads: the checker says of
            // `95 / 100` that it is 0.
            let folded = match (&**func, args.len()) {
                (Expr::Ident(name), 2) if name == "percentile" => 1,
                (_, all) => all,
            };
            for Arg::Positional(arg) | Arg::Named(_, arg) in &mut args[..folded] {
                fold(arg);
            }
            match &mut **func {
                // A method, and no entry of that name.
                Expr::Member { expr, .. } | Expr::OptionalMember { expr, .. } => fold(expr),
                func => fold(func),
            }
        }
        expr => expr.each_child_mut(&mut fold),
    }
    let literal = match &*expr {
        Expr::Binary { op, left, right } => fold_binary(*op, left.literal(), right.literal()),
        Expr::Unary { op, expr } => fold_unary(*op, expr.literal()),
        _ => return fold_path(expr),
    };
    if let Some(literal) = literal {
        *expr = named(std::mem::replace(expr, Expr::Null), literal);
    }
}

/// Puts the entry that the path `e` gives in the place of the path: what the
/// constant holds there, for `LIMITS.high`, or what is written there, for
/// `[80, 443][0]`. A path that gives none stays.
pub(crate) fn fold_path(e: &mut Expr) {
    let Some(entry) = constant::entry(e).map(Cow::into_owned) else {
        return;
    };
    let path = std::mem::replace(e, Expr::Null);
    *e = if is_of_a_constant(&path) || matches!(entry, Expr::Constant(_)) {
        named(path, entry)
    } else {
        entry
    };
}

/// Whether `e` is a path from a constant.
pub(crate) fn is_of_a_constant(e: &Expr) -> bool {
    match e {
        Expr::Member { expr, .. }
        | Expr::OptionalMember { expr, .. }
        | Expr::Index { expr, .. } => matches!(**expr, Expr::Constant(_)),
        _ => false,
    }
}

/// How many values the constants that `e` reads hold, together: none where it
/// reads none.
pub(crate) fn values_read(e: &Expr) -> usize {
    match e {
        Expr::Constant(constant) => constant.size().values,
        e => {
            let mut all = 0_usize;
            e.each_child(&mut |child| all = all.saturating_add(values_read(child)));
            all
        }
    }
}

/// `literal`, which the expression `written` stands for: with what is written,
/// where that names a constant.
pub(crate) fn named(mut written: Expr, literal: Expr) -> Expr {
    if values_read(&written) == 0 {
        return literal;
    }
    match Constant::new(literal) {
        Some(constant) => {
            by_name(&mut written);
            Expr::Constant(Arc::new(constant.written_as(written)))
        }
        None => written,
    }
}

/// Puts what the program writes for each constant that `e` names in its place: what
/// is kept for a message holds no value.
fn by_name(e: &mut Expr) {
    match std::mem::replace(e, Expr::Null) {
        Expr::Constant(constant) => *e = Arc::unwrap_or_clone(constant).into_written(),
        other => {
            *e = other;
            e.each_child_mut(&mut by_name);
        }
    }
}

/// The longest text, in bytes, that two written side by side make. A longer one
/// is joined on each event.
const LONGEST_TEXT: usize = 64 * 1024;

/// What a binary operation on two literals gives, as at run time
/// ([`varpulis_core::arith`]).
///
/// `None` when that has no value: an integer past 64 bits, a float that is not
/// finite, a division by zero, a shift by 64 or more. The operation is left as
/// written, and the validator refuses it at load (E062).
///
/// Nor is an identity folded when one side is not a literal: `x * 0` is not 0
/// when `x` is missing or is not a number, it has no value, and `x * 1`,
/// `x + 0`, `x - 0` and `x / 1` are not `x` then either (H4). Nor is `x * 0` the
/// int 0 when `x` is a float.
fn fold_binary(op: BinOp, left: &Expr, right: &Expr) -> Option<Expr> {
    use BinOp::{Add, BitAnd, BitOr, BitXor, Div, Mod, Mul, Pow, Shl, Shr, Sub};
    let (left, right) = match (op, left, right) {
        // Two texts that the program writes are one: `P + "[0-9]+"` is a pattern,
        // checked as one when the program loads.
        (Add, Expr::Str(a), Expr::Str(b)) => {
            let is_short = a.len() + b.len() <= LONGEST_TEXT;
            return is_short.then(|| Expr::Str([&**a, b].concat().into()));
        }
        (
            Add | Sub | Mul | Div | Mod | Pow | BitAnd | BitOr | BitXor | Shl | Shr,
            Expr::Int(a),
            Expr::Int(b),
        ) => (Value::Int(*a), Value::Int(*b)),
        (Add | Sub | Mul | Div, Expr::Float(a), Expr::Float(b)) => {
            (Value::Float(*a), Value::Float(*b))
        }
        _ => return None,
    };
    // `2 ** -1` is 0.5.
    arith::binary(op, &left, &right).map(|value| constant::literal_of(&value))
}

/// What a unary operation on a literal gives.
///
/// The least integer has no negation: `-(-9223372036854775807 - 1)` is left
/// as written, for the validator to refuse.
fn fold_unary(op: UnaryOp, inner: &Expr) -> Option<Expr> {
    match (op, inner) {
        (UnaryOp::Neg, Expr::Int(a)) => a.checked_neg().map(Expr::Int),
        (UnaryOp::Neg, Expr::Float(a)) => Some(Expr::Float(-a)),
        (UnaryOp::BitNot, Expr::Int(a)) => Some(Expr::Int(!a)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fold_expr(mut expr: Expr) -> Expr {
        fold(&mut expr);
        expr
    }

    // Helper to build a binary expression
    fn bin(op: BinOp, left: Expr, right: Expr) -> Expr {
        Expr::Binary {
            op,
            left: Box::new(left),
            right: Box::new(right),
        }
    }

    fn unary(op: UnaryOp, expr: Expr) -> Expr {
        Expr::Unary {
            op,
            expr: Box::new(expr),
        }
    }

    /// Two texts side by side are one, wherever they stand, up to a length.
    #[test]
    fn texts_are_joined() {
        let text = |text: &str| Expr::Str(text.into());
        let join = |left: Expr, right: Expr| fold_expr(bin(BinOp::Add, left, right));
        assert_eq!(join(text("a"), text("b")), text("ab"));
        assert_eq!(join(text(""), text("")), text(""));
        let chain = bin(BinOp::Add, bin(BinOp::Add, text("a"), text("b")), text("c"));
        assert_eq!(fold_expr(chain), text("abc"));
        let s = || Expr::Ident("s".to_string());
        assert_eq!(join(s(), text("b")), bin(BinOp::Add, s(), text("b")));
        let of_a_number = bin(BinOp::Add, text("1"), Expr::Int(1));
        assert_eq!(join(text("1"), Expr::Int(1)), of_a_number);
        let almost = "x".repeat(LONGEST_TEXT - 1);
        assert_eq!(join(text(&almost), text("y")), text(&format!("{almost}y")));
        let longer = bin(BinOp::Add, text(&almost), text("yz"));
        assert_eq!(join(text(&almost), text("yz")), longer);
    }

    #[test]
    fn fold_int_addition() {
        let expr = bin(BinOp::Add, Expr::Int(1), Expr::Int(2));
        assert_eq!(fold_expr(expr), Expr::Int(3));
    }

    #[test]
    fn fold_int_subtraction() {
        let expr = bin(BinOp::Sub, Expr::Int(5), Expr::Int(3));
        assert_eq!(fold_expr(expr), Expr::Int(2));
    }

    #[test]
    fn fold_int_multiplication() {
        let expr = bin(BinOp::Mul, Expr::Int(2), Expr::Int(3));
        assert_eq!(fold_expr(expr), Expr::Int(6));
    }

    #[test]
    fn fold_int_division() {
        let expr = bin(BinOp::Div, Expr::Int(10), Expr::Int(3));
        assert_eq!(fold_expr(expr), Expr::Int(3));
    }

    #[test]
    fn fold_int_pow() {
        let expr = bin(BinOp::Pow, Expr::Int(2), Expr::Int(10));
        assert_eq!(fold_expr(expr), Expr::Int(1024));
    }

    #[test]
    fn fold_float_arithmetic() {
        let expr = bin(BinOp::Mul, Expr::Float(2.0), Expr::Float(3.0));
        assert_eq!(fold_expr(expr), Expr::Float(6.0));
    }

    /// A float that is not finite has no value: the operation stays as
    /// written, for the validator to refuse at load.
    #[test]
    fn a_float_past_the_floats_is_not_folded() {
        for (op, a, b) in [
            (BinOp::Mul, 1e200, 1e200),
            (BinOp::Add, f64::MAX, f64::MAX),
            (BinOp::Div, 1e300, 1e-300),
            (BinOp::Div, 1.0, 0.0),
        ] {
            let expr = bin(op, Expr::Float(a), Expr::Float(b));
            assert_eq!(fold_expr(expr.clone()), expr, "{op:?} {a} {b}");
        }
    }

    #[test]
    fn fold_nested_expression() {
        // (2 + 3) * 4 → 20
        let inner = bin(BinOp::Add, Expr::Int(2), Expr::Int(3));
        let expr = bin(BinOp::Mul, inner, Expr::Int(4));
        assert_eq!(fold_expr(expr), Expr::Int(20));
    }

    #[test]
    fn fold_unary_neg_int() {
        let expr = unary(UnaryOp::Neg, Expr::Int(5));
        assert_eq!(fold_expr(expr), Expr::Int(-5));
    }

    #[test]
    fn fold_unary_neg_float() {
        let expr = unary(UnaryOp::Neg, Expr::Float(2.75));
        assert_eq!(fold_expr(expr), Expr::Float(-2.75));
    }

    #[test]
    fn preserves_non_constant() {
        // x + 1 stays as Binary
        let expr = bin(BinOp::Add, Expr::Ident("x".into()), Expr::Int(1));
        let folded = fold_expr(expr.clone());
        assert_eq!(folded, expr);
    }

    #[test]
    fn fold_in_call_args() {
        // f(2 * 3) → f(6)
        let call = Expr::Call {
            func: Box::new(Expr::Ident("f".into())),
            args: vec![Arg::Positional(bin(BinOp::Mul, Expr::Int(2), Expr::Int(3)))],
        };
        let folded = fold_expr(call);
        assert_eq!(
            folded,
            Expr::Call {
                func: Box::new(Expr::Ident("f".into())),
                args: vec![Arg::Positional(Expr::Int(6))],
            }
        );
    }

    #[test]
    fn div_by_zero_not_folded() {
        // 1 / 0 stays as Binary
        let expr = bin(BinOp::Div, Expr::Int(1), Expr::Int(0));
        let folded = fold_expr(expr);
        assert!(matches!(folded, Expr::Binary { .. }));
    }

    /// R7: `check` panicked on `(-9223372036854775807 - 1) / -1`, a quotient
    /// no int holds, and on the same `% -1`. Both are left as written, as
    /// the evaluator gives them no value at run time.
    #[test]
    fn a_quotient_past_the_ints_is_not_folded() {
        for op in [BinOp::Div, BinOp::Mod] {
            let expr = bin(op, Expr::Int(i64::MIN), Expr::Int(-1));
            assert!(matches!(fold_expr(expr), Expr::Binary { .. }), "{op:?}");
        }
        let expr = bin(BinOp::Mod, Expr::Int(i64::MIN), Expr::Int(2));
        assert_eq!(fold_expr(expr), Expr::Int(0));
    }

    /// H4: `x * 0` was folded to 0, and `x * 1`, `x + 0`, `x - 0` and `x / 1`
    /// to `x`, whatever `x` is. A missing field, a string or a bool has no
    /// value there, and a float times 0 is a float.
    #[test]
    fn an_identity_with_a_field_is_not_folded() {
        for (op, left, right) in [
            (BinOp::Mul, Expr::Ident("x".into()), Expr::Int(0)),
            (BinOp::Mul, Expr::Int(0), Expr::Ident("x".into())),
            (BinOp::Mul, Expr::Ident("x".into()), Expr::Int(1)),
            (BinOp::Mul, Expr::Int(1), Expr::Ident("x".into())),
            (BinOp::Add, Expr::Ident("x".into()), Expr::Int(0)),
            (BinOp::Add, Expr::Int(0), Expr::Ident("x".into())),
            (BinOp::Sub, Expr::Ident("x".into()), Expr::Int(0)),
            (BinOp::Div, Expr::Ident("x".into()), Expr::Int(1)),
        ] {
            let expr = bin(op, left, right);
            assert_eq!(fold_expr(expr.clone()), expr);
        }
    }

    /// Arithmetic on integer literals whose result is past 64 bits
    /// (`9223372036854775807 + 1`, `2 ** 70`, the negation of the least
    /// integer) has no value: it is left as written, for the validator to
    /// refuse at load.
    #[test]
    fn integer_literals_past_64_bits_are_not_folded() {
        for (op, a, b) in [
            (BinOp::Add, i64::MAX, 1),
            (BinOp::Sub, i64::MIN, 1),
            (BinOp::Mul, i64::MAX, 2),
            (BinOp::Pow, 2, 70),
            (BinOp::Pow, 2, 4_294_967_297),
            (BinOp::Shl, 1, 64),
        ] {
            let expr = bin(op, Expr::Int(a), Expr::Int(b));
            assert_eq!(fold_expr(expr.clone()), expr, "{op:?}");
        }
        let least = bin(
            BinOp::Sub,
            unary(UnaryOp::Neg, Expr::Int(i64::MAX)),
            Expr::Int(1),
        );
        assert_eq!(fold_expr(least.clone()), Expr::Int(i64::MIN));
        let negated = unary(UnaryOp::Neg, least);
        assert_eq!(fold_expr(negated), unary(UnaryOp::Neg, Expr::Int(i64::MIN)));
    }

    /// H20: the bit operators fold on integers, so a constant that holds
    /// one is a constant (`const MASK = 1 << 4`).
    #[test]
    fn bits_and_powers_fold_as_at_run_time() {
        let shifted = bin(BinOp::Shl, Expr::Int(1), Expr::Int(4));
        assert_eq!(fold_expr(shifted), Expr::Int(16));
        let shifted = bin(BinOp::Shr, Expr::Int(-8), Expr::Int(1));
        assert_eq!(fold_expr(shifted), Expr::Int(-4));
        assert_eq!(
            fold_expr(bin(BinOp::BitAnd, Expr::Int(6), Expr::Int(3))),
            Expr::Int(2)
        );
        assert_eq!(
            fold_expr(bin(BinOp::BitOr, Expr::Int(6), Expr::Int(3))),
            Expr::Int(7)
        );
        assert_eq!(
            fold_expr(bin(BinOp::BitXor, Expr::Int(6), Expr::Int(3))),
            Expr::Int(5)
        );
        assert_eq!(
            fold_expr(unary(UnaryOp::BitNot, Expr::Int(0))),
            Expr::Int(-1)
        );
        assert_eq!(
            fold_expr(bin(BinOp::Pow, Expr::Int(2), Expr::Int(-1))),
            Expr::Float(0.5)
        );
    }
}
