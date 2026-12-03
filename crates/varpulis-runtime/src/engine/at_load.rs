//! What a stream declaration says, read once, at load.
//!
//! The validator (`varpulis_core::validate`) refuses, with a line and what is
//! accepted, every argument the engine cannot read; `Program::compile` runs
//! it before loading. This is the engine's own guard for a host that loads a
//! program without validating it: a duration argument is evaluated with the
//! validator's rule ([`duration_ns`]) or the load is refused. None falls back
//! to a default, as five minutes, one minute or zero used to.

use varpulis_core::ast::{BinOp, Expr, NamedArg, StreamOp, StreamSource, WindowArgs};
use varpulis_core::validate::args::{duration_ns, render};

use super::error::EngineError;

/// `source` and `ops` with every duration argument evaluated, and the
/// `.where()`s written before the first `->` made the first step's
/// condition.
pub(super) fn resolve(
    stream: &str,
    source: &StreamSource,
    ops: &[StreamOp],
) -> Result<(StreamSource, Vec<StreamOp>), EngineError> {
    // `written` is the operator as written, `{}` standing for the argument.
    let at = |written: &str, expr: &Expr| -> Result<Expr, EngineError> {
        duration_ns(expr).map(Expr::Duration).map_err(|why| {
            EngineError::Compilation(format!(
                "stream '{stream}': `{}`: {why}",
                written.replace("{}", &render(expr))
            ))
        })
    };
    let mut source = source.clone();
    if let StreamSource::Timer(decl) = &mut source {
        decl.interval = at("timer({})", &decl.interval)?;
        if let Some(delay) = decl.initial_delay.as_mut() {
            **delay = at("timer(..., initial_delay: {})", delay)?;
        }
    }
    let mut out = Vec::with_capacity(ops.len());
    for op in ops {
        out.push(match op {
            StreamOp::Within(e) => StreamOp::Within(at(".within({})", e)?),
            StreamOp::AllowedLateness(e) => {
                StreamOp::AllowedLateness(at(".allowed_lateness({})", e)?)
            }
            StreamOp::Watermark(args) => StreamOp::Watermark(
                args.iter()
                    .map(|arg| {
                        Ok(NamedArg {
                            name: arg.name.clone(),
                            value: if arg.name == "out_of_order" {
                                at(".watermark(out_of_order: {})", &arg.value)?
                            } else {
                                arg.value.clone()
                            },
                        })
                    })
                    .collect::<Result<_, EngineError>>()?,
            ),
            StreamOp::Window(w) => StreamOp::Window(window(stream, w, &at)?),
            other => other.clone(),
        });
    }
    first_step_where(&mut source, &mut out);
    Ok((source, out))
}

fn window(
    stream: &str,
    w: &WindowArgs,
    at: &impl Fn(&str, &Expr) -> Result<Expr, EngineError>,
) -> Result<WindowArgs, EngineError> {
    let refuse =
        |message: String| EngineError::Compilation(format!("stream '{stream}': {message}"));
    if let Some(policy) = &w.policy {
        return Err(refuse(format!(
            ".window() does not read `policy: {}`",
            render(policy)
        )));
    }
    // A duration above zero, or the load is refused.
    let above_zero = |written: &str, what: &str, expr: &Expr| match at(written, expr)? {
        Expr::Duration(0) => Err(refuse(format!(
            "`{}`: {what} of zero length",
            written.replace("{}", &render(expr))
        ))),
        e => Ok(e),
    };
    if let Some(gap) = &w.session_gap {
        let gap = above_zero(".window(session: {})", "a session gap", gap)?;
        return Ok(WindowArgs {
            duration: gap.clone(),
            sliding: None,
            policy: None,
            session_gap: Some(gap),
        });
    }
    if let Expr::Int(_) = w.duration {
        // A count window, which slides by a count of events.
        return match &w.sliding {
            None => Ok(w.clone()),
            Some(Expr::Int(n)) if *n > 0 => Ok(w.clone()),
            Some(slide) => Err(refuse(format!(
                ".window(N, sliding: {}): a count window slides by a whole number of events \
                 above zero",
                render(slide)
            ))),
        };
    }
    Ok(WindowArgs {
        duration: above_zero(".window({})", "a window", &w.duration)?,
        sliding: w
            .sliding
            .as_ref()
            .map(|s| above_zero(".window(N, sliding: {})", "a slide", s))
            .transpose()?,
        policy: None,
        session_gap: None,
    })
}

/// `A.where(x > 5) -> B`: the `.where()` reads A's events, so it is the
/// first step's condition, as in `A where x > 5 -> B`. Applied after the
/// match, as it was, it read fields the match does not have and never
/// passed.
fn first_step_where(source: &mut StreamSource, ops: &mut Vec<StreamOp>) {
    let Some(first_arrow) = ops
        .iter()
        .position(|op| matches!(op, StreamOp::FollowedBy(_)))
    else {
        return;
    };
    if !ops[..first_arrow]
        .iter()
        .any(|op| matches!(op, StreamOp::Where(_)))
    {
        return;
    }
    let (name, mut filter, alias) = match source {
        StreamSource::Ident(name) => (name.clone(), None, None),
        StreamSource::IdentWithAlias { name, alias } => (name.clone(), None, Some(alias.clone())),
        StreamSource::IdentWithFilterAndAlias {
            name,
            filter,
            alias,
        } => (name.clone(), Some(filter.clone()), alias.clone()),
        _ => return,
    };
    let mut kept = Vec::with_capacity(ops.len());
    for (i, op) in ops.drain(..).enumerate() {
        match op {
            StreamOp::Where(condition) if i < first_arrow => {
                filter = Some(match filter {
                    None => condition,
                    Some(earlier) => Expr::Binary {
                        op: BinOp::And,
                        left: Box::new(earlier),
                        right: Box::new(condition),
                    },
                });
            }
            other => kept.push(other),
        }
    }
    *ops = kept;
    if let Some(filter) = filter {
        *source = StreamSource::IdentWithFilterAndAlias {
            name,
            filter,
            alias,
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(vpl: &str) -> (StreamSource, Vec<StreamOp>) {
        let program = varpulis_parser::parse(vpl).unwrap();
        match &program.statements[0].node {
            varpulis_core::ast::Stmt::StreamDecl { source, ops, .. } => {
                (source.clone(), ops.clone())
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_constant_duration_is_evaluated() {
        let (source, ops) =
            parse("stream S = A as a -> B as b\n    .within(2 * 5s)\n    .emit(x: 1)\n");
        let (_, ops) = resolve("S", &source, &ops).unwrap();
        assert!(ops.contains(&StreamOp::Within(Expr::Duration(10_000_000_000))));
    }

    #[test]
    fn a_number_is_not_a_duration() {
        let (source, ops) = parse("stream S = A as a -> B as b\n    .within(5)\n    .emit(x: 1)\n");
        let err = resolve("S", &source, &ops).unwrap_err().to_string();
        assert!(err.contains("`.within(5)`"), "{err}");
    }

    #[test]
    fn a_where_before_the_arrow_becomes_the_first_step_condition() {
        let (source, ops) = parse("stream S = A.where(x > 5) -> B as b\n    .emit(x: b.x)\n");
        let (source, ops) = resolve("S", &source, &ops).unwrap();
        assert!(
            matches!(&source, StreamSource::IdentWithFilterAndAlias { name, .. } if name == "A"),
            "{source:?}"
        );
        assert!(!ops.iter().any(|op| matches!(op, StreamOp::Where(_))));
    }
}
