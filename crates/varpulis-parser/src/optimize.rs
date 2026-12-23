//! AST-level constant folding optimization pass.
//!
//! Evaluates constant arithmetic expressions at compile time, reducing
//! runtime computation. Applied after parsing, before the AST reaches
//! the runtime engine.

use std::borrow::Cow;

use varpulis_core::ast::*;
use varpulis_core::span::Spanned;
use varpulis_core::{constant, Value};

/// Fold constants in an entire program. What a constant is declared with stays
/// as it is written: it is read when the program loads, once.
pub fn fold_program(program: Program) -> Program {
    Program {
        statements: program
            .statements
            .into_iter()
            .map(|s| match s.node {
                Stmt::ConstDecl { .. } | Stmt::VarDecl { mutable: false, .. } => s,
                _ => fold_spanned_stmt(s),
            })
            .collect(),
    }
}

fn fold_spanned_stmt(s: Spanned<Stmt>) -> Spanned<Stmt> {
    Spanned::new(fold_stmt(s.node), s.span)
}

fn fold_stmt(stmt: Stmt) -> Stmt {
    match stmt {
        Stmt::VarDecl {
            mutable,
            name,
            ty,
            value,
        } => Stmt::VarDecl {
            mutable,
            name,
            ty,
            value: fold_expr(value),
        },
        Stmt::ConstDecl { name, ty, value } => Stmt::ConstDecl {
            name,
            ty,
            value: fold_expr(value),
        },
        Stmt::FnDecl {
            name,
            params,
            ret,
            body,
        } => Stmt::FnDecl {
            name,
            params,
            ret,
            body: body.into_iter().map(fold_spanned_stmt).collect(),
        },
        Stmt::StreamDecl {
            name,
            type_annotation,
            mut source,
            mut ops,
            op_spans,
        } => {
            let at_load = matches!(source, StreamSource::Timer(_));
            let of_the_source = source.expressions_mut().into_iter();
            of_the_source.for_each(folding(at_load));
            for op in &mut ops {
                let at_load = matches!(
                    op,
                    StreamOp::Window(_)
                        | StreamOp::Within(_)
                        | StreamOp::Watermark(_)
                        | StreamOp::AllowedLateness(_)
                );
                op.expressions_mut().into_iter().for_each(folding(at_load));
            }
            Stmt::StreamDecl {
                name,
                type_annotation,
                source,
                ops,
                op_spans,
            }
        }
        Stmt::PatternDecl {
            name,
            mut expr,
            mut within,
            partition_by,
        } => {
            fold_pattern(&mut expr);
            within.iter_mut().for_each(fold_at_load);
            Stmt::PatternDecl {
                name,
                expr,
                within,
                partition_by,
            }
        }
        Stmt::If {
            cond,
            then_branch,
            elif_branches,
            else_branch,
        } => Stmt::If {
            cond: fold_expr(cond),
            then_branch: then_branch.into_iter().map(fold_spanned_stmt).collect(),
            elif_branches: elif_branches
                .into_iter()
                .map(|(c, b)| (fold_expr(c), b.into_iter().map(fold_spanned_stmt).collect()))
                .collect(),
            else_branch: else_branch.map(|b| b.into_iter().map(fold_spanned_stmt).collect()),
        },
        Stmt::For { var, iter, body } => Stmt::For {
            var,
            iter: fold_expr(iter),
            body: body.into_iter().map(fold_spanned_stmt).collect(),
        },
        Stmt::While { cond, body } => Stmt::While {
            cond: fold_expr(cond),
            body: body.into_iter().map(fold_spanned_stmt).collect(),
        },
        Stmt::Return(Some(expr)) => Stmt::Return(Some(fold_expr(expr))),
        Stmt::Expr(expr) => Stmt::Expr(fold_expr(expr)),
        Stmt::Assignment { name, value } => Stmt::Assignment {
            name,
            value: fold_expr(value),
        },
        Stmt::Emit { event_type, fields } => Stmt::Emit {
            event_type,
            fields: fields.into_iter().map(fold_named_arg).collect(),
        },
        // Pass through unchanged
        other => other,
    }
}

fn fold_named_arg(arg: NamedArg) -> NamedArg {
    NamedArg {
        name: arg.name,
        value: fold_expr(arg.value),
    }
}

fn fold(expr: &mut Expr) {
    *expr = fold_expr(std::mem::replace(expr, Expr::Null));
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

/// Fold the conditions of a pattern's steps.
fn fold_pattern(pattern: &mut SasePatternExpr) {
    match pattern {
        SasePatternExpr::Seq(items) => {
            let filters = items.iter_mut().filter_map(|item| item.filter.as_mut());
            filters.for_each(fold);
        }
        SasePatternExpr::FollowedBy(parts)
        | SasePatternExpr::And(parts)
        | SasePatternExpr::Or(parts) => parts.iter_mut().for_each(fold_pattern),
    }
}

/// Recursively fold constant expressions.
pub(crate) fn fold_expr(expr: Expr) -> Expr {
    match expr {
        // Recurse into binary expressions
        Expr::Binary { op, left, right } => {
            let left = fold_expr(*left);
            let right = fold_expr(*right);
            fold_binary(op, left, right)
        }
        // Recurse into unary expressions
        Expr::Unary { op, expr } => {
            let inner = fold_expr(*expr);
            fold_unary(op, inner)
        }
        // Recurse into function call arguments
        Expr::Call { func, args } => Expr::Call {
            args: match (&*func, args.len()) {
                // The quantile, read when the program loads: the checker says
                // of `95 / 100` that it is 0.
                (Expr::Ident(name), 2) if name == "percentile" => {
                    let mut args = args.into_iter();
                    args.next().map(fold_arg).into_iter().chain(args).collect()
                }
                _ => args.into_iter().map(fold_arg).collect(),
            },
            func: Box::new(match *func {
                // A method, and no entry of that name.
                Expr::Member { expr, member } => Expr::Member {
                    expr: Box::new(fold_expr(*expr)),
                    member,
                },
                Expr::OptionalMember { expr, member } => Expr::OptionalMember {
                    expr: Box::new(fold_expr(*expr)),
                    member,
                },
                func => fold_expr(func),
            }),
        },
        // Recurse into array elements
        Expr::Array(elems) => Expr::Array(elems.into_iter().map(fold_expr).collect()),
        // Recurse into map values
        Expr::Map(entries) => Expr::Map(
            entries
                .into_iter()
                .map(|(k, v)| (k, fold_expr(v)))
                .collect(),
        ),
        // Recurse into lambda body
        Expr::Lambda { params, body } => Expr::Lambda {
            params,
            body: Box::new(fold_expr(*body)),
        },
        // Recurse into if expression
        Expr::If {
            cond,
            then_branch,
            else_branch,
        } => Expr::If {
            cond: Box::new(fold_expr(*cond)),
            then_branch: Box::new(fold_expr(*then_branch)),
            else_branch: Box::new(fold_expr(*else_branch)),
        },
        // Recurse into coalesce
        Expr::Coalesce { expr, default } => Expr::Coalesce {
            expr: Box::new(fold_expr(*expr)),
            default: Box::new(fold_expr(*default)),
        },
        // Recurse into range
        Expr::Range {
            start,
            end,
            inclusive,
        } => Expr::Range {
            start: Box::new(fold_expr(*start)),
            end: Box::new(fold_expr(*end)),
            inclusive,
        },
        // Recurse into member access
        Expr::Member { expr, member } => entry(Expr::Member {
            expr: Box::new(fold_expr(*expr)),
            member,
        }),
        // Recurse into optional member access
        Expr::OptionalMember { expr, member } => entry(Expr::OptionalMember {
            expr: Box::new(fold_expr(*expr)),
            member,
        }),
        // Recurse into index access
        Expr::Index { expr, index } => entry(Expr::Index {
            expr: Box::new(fold_expr(*expr)),
            index: Box::new(fold_expr(*index)),
        }),
        // Recurse into slice
        Expr::Slice { expr, start, end } => Expr::Slice {
            expr: Box::new(fold_expr(*expr)),
            start: start.map(|s| Box::new(fold_expr(*s))),
            end: end.map(|e| Box::new(fold_expr(*e))),
        },
        // Recurse into block expression
        Expr::Block { stmts, result } => Expr::Block {
            stmts: stmts
                .into_iter()
                .map(|(name, ty, val, mutable)| (name, ty, fold_expr(val), mutable))
                .collect(),
            result: Box::new(fold_expr(*result)),
        },
        // Literals and identifiers are already folded
        other => other,
    }
}

/// The entry that the path `e` reads in a literal, `LIMITS.high` in the map that
/// `LIMITS` is. `e` itself where the literal has none there, or a null, which is
/// no value: the checker refuses it (E062) where nothing answers for it.
fn entry(e: Expr) -> Expr {
    let entry = constant::entry(&e).filter(|entry| !matches!(**entry, Expr::Null));
    entry.map(Cow::into_owned).unwrap_or(e)
}

fn fold_arg(arg: Arg) -> Arg {
    match arg {
        Arg::Positional(expr) => Arg::Positional(fold_expr(expr)),
        Arg::Named(name, expr) => Arg::Named(name, fold_expr(expr)),
    }
}

/// The longest text, in bytes, that two written side by side make. A longer one
/// is joined on each event.
const LONGEST_TEXT: usize = 64 * 1024;

/// Try to fold a binary operation on two (possibly constant) operands.
fn fold_binary(op: BinOp, mut left: Expr, right: Expr) -> Expr {
    // Two texts that the program writes are one: `P + "[0-9]+"` is a pattern,
    // checked as one when the program loads.
    if let (BinOp::Add, Expr::Str(a), Expr::Str(b)) = (op, &mut left, &right) {
        if a.len() + b.len() <= LONGEST_TEXT {
            a.push_str(b);
            return left;
        }
    }
    // First: try full constant folding (both operands are literals)
    match (&op, &left, &right) {
        // Two literals, as at run time (`varpulis_core::arith`). Left as
        // written when the result has no value: an integer past 64 bits, a
        // float that is not finite, a division by zero, a shift by 64 or
        // more. The validator refuses it at load (E062).
        (
            BinOp::Add
            | BinOp::Sub
            | BinOp::Mul
            | BinOp::Div
            | BinOp::Mod
            | BinOp::Pow
            | BinOp::BitAnd
            | BinOp::BitOr
            | BinOp::BitXor
            | BinOp::Shl
            | BinOp::Shr,
            Expr::Int(a),
            Expr::Int(b),
        ) => match varpulis_core::arith::binary(op, &Value::Int(*a), &Value::Int(*b)) {
            Some(Value::Int(n)) => return Expr::Int(n),
            // `2 ** -1` is 0.5.
            Some(Value::Float(f)) => return Expr::Float(f),
            _ => {}
        },

        (BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div, Expr::Float(a), Expr::Float(b)) => {
            if let Some(Value::Float(f)) =
                varpulis_core::arith::binary(op, &Value::Float(*a), &Value::Float(*b))
            {
                return Expr::Float(f);
            }
        }

        _ => {}
    }

    // No identity is folded when one side is not a literal: `x * 0` is not 0
    // when `x` is missing or is not a number, it has no value, and `x * 1`,
    // `x + 0`, `x - 0` and `x / 1` are not `x` then either (H4). Nor is
    // `x * 0` the int 0 when `x` is a float.

    // Not foldable — reconstruct
    Expr::Binary {
        op,
        left: Box::new(left),
        right: Box::new(right),
    }
}

/// Try to fold a unary operation on a constant operand.
///
/// The least integer has no negation: `-(-9223372036854775807 - 1)` is left
/// as written, for the validator to refuse, where it used to panic the
/// folder in a debug build.
fn fold_unary(op: UnaryOp, inner: Expr) -> Expr {
    match (&op, &inner) {
        (UnaryOp::Neg, Expr::Int(a)) if a.checked_neg().is_some() => Expr::Int(-a),
        (UnaryOp::Neg, Expr::Float(a)) => Expr::Float(-a),
        (UnaryOp::BitNot, Expr::Int(a)) => Expr::Int(!a),
        _ => Expr::Unary {
            op,
            expr: Box::new(inner),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let text = |text: &str| Expr::Str(text.to_string());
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
