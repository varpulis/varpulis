//! What a stream declaration says, read once, at load.
//!
//! The validator (`varpulis_core::validate`) refuses, with a line and what is
//! accepted, every argument the engine cannot read; `Program::compile` runs
//! it before loading. This is the engine's own guard for a host that loads a
//! program without validating it: a duration argument is evaluated with the
//! validator's rule ([`duration_ns`]) or the load is refused. None falls back
//! to a default, as five minutes, one minute or zero used to.

use varpulis_core::ast::{BinOp, Expr, NamedArg, StreamOp, StreamSource, WindowArgs};
use varpulis_core::validate::args::{duration_ns, literal, render, source_text};

use super::error::EngineError;

/// `source` and `ops` with every duration argument evaluated, and each
/// `.where()` written before a `->` made the condition of the step it
/// follows.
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
    step_conditions(stream, &mut source, &mut out)?;
    // A sequence starts with an event type or a stream: the sequence
    // compiler takes no other first step, and dropped the `->`.
    if varpulis_core::validate::names::takes_no_step(&source)
        && out.iter().any(|op| matches!(op, StreamOp::FollowedBy(_)))
    {
        return Err(EngineError::Compilation(format!(
            "stream '{stream}': `{}` is read as the first step of a sequence: a sequence starts \
             with an event type or a stream",
            source_text(&source)
        )));
    }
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
    if let Some(size @ Expr::Int(_)) = literal(&w.duration) {
        // A count window (`100`, `5 * 2`), which slides by a count of
        // events.
        let sliding = match &w.sliding {
            None => None,
            Some(slide) => match literal(slide) {
                Some(n @ Expr::Int(1..)) => Some(n),
                _ => {
                    return Err(refuse(format!(
                        ".window(N, sliding: {}): a count window slides by a whole number of \
                         events above zero",
                        render(slide)
                    )))
                }
            },
        };
        return Ok(WindowArgs {
            duration: size,
            sliding,
            policy: None,
            session_gap: None,
        });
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

/// A `.where()` written before a `->` reads the events of the step it
/// follows, so it is that step's condition: `A.where(x > 5) -> B` is
/// `A where x > 5 -> B`, and `-> B as b .where(x > 5) -> C` is
/// `-> B where x > 5 as b -> C`. Applied after the match, as it was, it read
/// fields the match does not have and never passed.
///
/// One that reads an alias of the sequence is refused, as the validator
/// refuses it (E022): the step is judged before a later step's event is
/// bound, and an earlier alias is read in the step's own `where`. So is one
/// after a source that takes no condition (`merge(...)`). An `all` first
/// step has no place for a condition in the syntax tree: its `.where()`
/// stays before the first `->`, and the sequence compiler gives it to the
/// step.
fn step_conditions(
    stream: &str,
    source: &mut StreamSource,
    ops: &mut Vec<StreamOp>,
) -> Result<(), EngineError> {
    let Some(last_arrow) = ops
        .iter()
        .rposition(|op| matches!(op, StreamOp::FollowedBy(_)))
    else {
        return Ok(());
    };
    let mut aliases: Vec<String> = match &*source {
        StreamSource::IdentWithAlias { alias, .. } => vec![alias.clone()],
        StreamSource::IdentWithFilterAndAlias { alias, .. }
        | StreamSource::AllWithAlias { alias, .. } => alias.iter().cloned().collect(),
        StreamSource::Sequence(decl) => decl.steps.iter().map(|s| s.alias.clone()).collect(),
        _ => Vec::new(),
    };
    for op in ops.iter() {
        if let StreamOp::FollowedBy(clause) = op {
            aliases.extend(clause.alias.iter().cloned());
        }
    }
    let refuse = |why: String| {
        EngineError::Compilation(format!("stream '{stream}': `.where()` before `->` {why}"))
    };
    let mut kept: Vec<StreamOp> = Vec::with_capacity(ops.len());
    // The index in `kept` of the `->` step the next operator follows, if
    // it follows one.
    let mut step: Option<usize> = None;
    for (i, op) in std::mem::take(ops).into_iter().enumerate() {
        let condition = match op {
            StreamOp::Where(condition) if i < last_arrow => condition,
            StreamOp::FollowedBy(_) => {
                kept.push(op);
                step = Some(kept.len() - 1);
                continue;
            }
            other => {
                kept.push(other);
                continue;
            }
        };
        if let Some(alias) = aliases.iter().find(|a| condition.mentions_name(a)) {
            return Err(refuse(format!(
                "filters the step it follows and reads `{alias}`, an alias of the sequence: \
                 write the condition in a step's `where`, or after the last step"
            )));
        }
        if let Some(StreamOp::FollowedBy(clause)) = step.and_then(|k| kept.get_mut(k)) {
            clause.filter = Some(and(clause.filter.take(), condition));
            continue;
        }
        match source {
            StreamSource::Ident(name) => {
                *source = StreamSource::IdentWithFilterAndAlias {
                    name: std::mem::take(name),
                    filter: condition,
                    alias: None,
                };
            }
            StreamSource::IdentWithAlias { name, alias } => {
                *source = StreamSource::IdentWithFilterAndAlias {
                    name: std::mem::take(name),
                    filter: condition,
                    alias: Some(std::mem::take(alias)),
                };
            }
            StreamSource::IdentWithFilterAndAlias { filter, .. } => {
                *filter = and(Some(std::mem::replace(filter, Expr::Null)), condition);
            }
            StreamSource::AllWithAlias { .. } => kept.push(StreamOp::Where(condition)),
            _ => {
                return Err(refuse(
                    "filters the step it follows, and the stream's source is not a step that \
                     takes a condition: write the condition in a step's `where`, or after the \
                     last step"
                        .to_string(),
                ))
            }
        }
    }
    *ops = kept;
    Ok(())
}

/// `earlier and condition`, or `condition` alone.
pub(super) fn and(earlier: Option<Expr>, condition: Expr) -> Expr {
    match earlier {
        None => condition,
        Some(earlier) => Expr::Binary {
            op: BinOp::And,
            left: Box::new(earlier),
            right: Box::new(condition),
        },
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

    /// A circle among the streams is refused by the engine itself, for a
    /// host that loads an AST without validating it: with no depth cap, an
    /// event would go round it for ever.
    #[test]
    fn a_circle_of_streams_is_refused_at_load() {
        let program = varpulis_parser::parse(
            "stream S1 = S2\n    .where(x > 0)\nstream S2 = S1\n    .where(x > 0)\n",
        )
        .unwrap();
        let err = crate::engine::Engine::new_sync()
            .load(&program)
            .unwrap_err()
            .to_string();
        assert!(err.contains("circle: S1 -> S2 -> S1"), "{err}");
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

    #[test]
    fn a_where_before_a_later_arrow_becomes_that_step_condition() {
        let (source, ops) = parse(
            "stream S = A as a -> B as b\n    .where(x > 5)\n    -> C as c\n    .emit(x: c.x)\n",
        );
        let (_, ops) = resolve("S", &source, &ops).unwrap();
        let steps: Vec<_> = ops
            .iter()
            .filter_map(|op| match op {
                StreamOp::FollowedBy(clause) => Some((clause.event_type.as_str(), &clause.filter)),
                _ => None,
            })
            .collect();
        assert!(
            matches!(steps.as_slice(), [("B", Some(_)), ("C", None)]),
            "{steps:?}"
        );
        assert!(!ops.iter().any(|op| matches!(op, StreamOp::Where(_))));
    }

    #[test]
    fn an_all_first_step_keeps_its_where_for_the_sequence_compiler() {
        let (source, ops) =
            parse("stream S = all A as a\n    .where(x > 5)\n    -> C as c\n    .emit(x: c.x)\n");
        let (source, ops) = resolve("S", &source, &ops).unwrap();
        assert!(
            matches!(source, StreamSource::AllWithAlias { .. }),
            "{source:?}"
        );
        assert!(matches!(ops.first(), Some(StreamOp::Where(_))), "{ops:?}");
    }

    #[test]
    fn a_pattern_stream_with_another_key_is_refused_at_load() {
        // The engine's own guard, for a host that loads without validating:
        // the pattern's key replaced the stream's.
        let program = varpulis_parser::parse(
            "pattern P = A as a -> B as b within 10s partition by user\nstream S = P\n    \
             .partition_by(account)\n    .emit(x: b.x)\n",
        )
        .unwrap();
        let err = crate::Engine::new_sync()
            .load(&program)
            .unwrap_err()
            .to_string();
        assert!(err.contains("`.partition_by(account)`"), "{err}");
    }

    #[test]
    fn a_where_before_an_arrow_that_reads_an_alias_is_refused() {
        for vpl in [
            "stream S = A as a\n    .where(b.x > 5)\n    -> B as b\n    .emit(x: b.x)\n",
            "stream S = A as a\n    .where(a.x > 5)\n    -> B as b\n    .emit(x: b.x)\n",
            "stream S = merge(A, B)\n    .where(x > 5)\n    -> C as c\n    .emit(x: c.x)\n",
        ] {
            let (source, ops) = parse(vpl);
            let err = resolve("S", &source, &ops).unwrap_err().to_string();
            assert!(err.contains("`.where()` before `->`"), "{err}");
        }
    }
}
