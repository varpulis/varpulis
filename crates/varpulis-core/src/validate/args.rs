//! What an argument the engine reads once, at load, evaluates to.
//!
//! A duration argument (`.within()`, a `.window()` size, slide or session
//! gap, `.watermark(out_of_order: ...)`, `.allowed_lateness()`, the period
//! and `initial_delay` of a `timer()`, the `within` of a named pattern) is
//! read when the program loads and never again. The validator and the engine
//! both call [`duration_ns`], so what `varpulis check` accepts is what the
//! engine runs, and what it refuses the engine refuses.
//!
//! Accepted: a duration literal (`5s`), a `let` or `const` that holds one
//! ([`Expr::literal`]), and an expression of literals and operators, worked out as
//! the value of a constant is ([`crate::constant`]): `2 * 5s`, `2s + 3s`,
//! `1h / 4`. Refused: a number with no unit (there is no implicit one), a name
//! that is no constant (a `var`, whose value can change at run time, or an event
//! field), a value below zero or past what the engine holds, and anything else.
//!
//! A topic is read there too, by [`topic_parts`], for the validator and for
//! the engine.

use super::given::quoted;
use crate::arith::integral;
use crate::ast::{Arg, BinOp, ConfigValue, Expr, NamedArg, StreamSource, UnaryOp};
use crate::constant::{self, NoLiteral, MOST_VALUES};
use crate::Value;

/// The longest duration the engine holds, in nanoseconds: an `i64`, about
/// 292 years. Several places compute with signed nanoseconds.
pub const MAX_DURATION_NS: u64 = i64::MAX as u64;

/// Why an expression is not a duration load can evaluate.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum NotADuration {
    /// A number with no unit: `5`, `2.5`, `2 * 5`, or a duration and a
    /// number added together (`5s + 1`).
    NoUnit,
    /// A name: a `var`, an event field, or a `let` / `const` whose value is
    /// not a literal.
    Name(String),
    /// A value below zero.
    Negative,
    /// More than [`MAX_DURATION_NS`].
    TooLarge,
    /// Anything else: a string, a call, a comparison, a duration times a
    /// duration.
    NotConstant,
}

impl std::fmt::Display for NotADuration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoUnit => write!(f, "a number with no unit is not a duration"),
            Self::Name(name) => write!(
                f,
                "`{name}` has no value at load: a `var` can change, a field has a value \
                 per event, and a constant read here holds a duration or arithmetic on one"
            ),
            Self::Negative => write!(f, "a duration cannot be below zero"),
            Self::TooLarge => write!(
                f,
                "the duration is longer than the engine holds (292 years)"
            ),
            Self::NotConstant => write!(
                f,
                "it is no duration when the program loads: a duration is one written there, or \
                 arithmetic on durations and numbers"
            ),
        }
    }
}

/// What a duration argument holds, in nanoseconds.
///
/// See the module documentation for what is accepted.
pub fn duration_ns(expr: &Expr) -> Result<u64, NotADuration> {
    match value(expr) {
        Ok(Value::Duration(ns)) if ns <= MAX_DURATION_NS => Ok(ns),
        Ok(Value::Duration(_)) => Err(NotADuration::TooLarge),
        Ok(Value::Int(_) | Value::Float(_)) => Err(NotADuration::NoUnit),
        Err(NoLiteral::Computed(Expr::Ident(name))) => Err(NotADuration::Name(name.clone())),
        Err(NoLiteral::WithoutValue(part)) => Err(no_duration(part)),
        Ok(_) | Err(NoLiteral::Computed(_) | NoLiteral::TooLarge) => Err(NotADuration::NotConstant),
    }
}

/// The value of `expr` as that of a constant is worked out.
fn value(expr: &Expr) -> Result<Value, NoLiteral<'_>> {
    let mut room = MOST_VALUES;
    constant::value(expr, &mut room)
}

/// Why `part`, an operation on literals that has no value, is no duration.
fn no_duration(part: &Expr) -> NotADuration {
    use Value::{Duration, Float, Int};
    let (op, left, right) = match part {
        Expr::Unary {
            op: UnaryOp::Neg,
            expr,
        } => (BinOp::Mul, value(expr), Ok(Int(-1))),
        Expr::Binary { op, left, right } => (*op, value(left), value(right)),
        _ => return NotADuration::NotConstant,
    };
    let (Ok(left), Ok(right)) = (left, right) else {
        return NotADuration::NotConstant;
    };
    match (op, left, right) {
        (BinOp::Add | BinOp::Sub, Duration(_), Int(_) | Float(_))
        | (BinOp::Add | BinOp::Sub, Int(_) | Float(_), Duration(_)) => NotADuration::NoUnit,
        (BinOp::Sub, Duration(_), Duration(_)) => NotADuration::Negative,
        (BinOp::Add, Duration(_), Duration(_)) => NotADuration::TooLarge,
        (BinOp::Mul | BinOp::Div, Duration(_), by) | (BinOp::Mul, by, Duration(_)) => {
            let sign = match by {
                Int(n) => n.signum() as f64,
                Float(f) => f,
                _ => 0.0,
            };
            match sign.partial_cmp(&0.0) {
                Some(std::cmp::Ordering::Less) => NotADuration::Negative,
                Some(std::cmp::Ordering::Greater) => NotADuration::TooLarge,
                _ => NotADuration::NotConstant,
            }
        }
        _ => NotADuration::NotConstant,
    }
}

/// The number or the duration that `expr` evaluates to when the program loads.
///
/// It is worked out as the value of a constant is: `10s` for `2 * 5s`, `0.95`
/// for `95 / 100.0`, and 0 for `95 / 100`, since two integers divide as
/// integers.
///
/// `None` for what is neither, and for a duration past what the engine holds:
/// the argument is then refused, with why.
pub fn literal(expr: &Expr) -> Option<Expr> {
    match value(expr).ok()? {
        Value::Duration(ns) if ns > MAX_DURATION_NS => None,
        value @ (Value::Duration(_) | Value::Int(_) | Value::Float(_)) => {
            Some(constant::literal_of(&value))
        }
        _ => None,
    }
}

/// How many events a window counts, or slides by: `100`, `5 * 2`, `2.0`.
/// `None` for a fraction, and for what is no number.
pub fn count(expr: &Expr) -> Option<i64> {
    match literal(expr)? {
        Expr::Int(n) => Some(n),
        Expr::Float(f) => integral(f),
        _ => None,
    }
}

/// The number that the second argument of `percentile` or of `ema` is.
pub fn number(expr: &Expr) -> Option<f64> {
    match literal(expr)? {
        Expr::Int(n) => Some(n as f64),
        Expr::Float(f) => Some(f),
        _ => None,
    }
}

/// The parameter of a `connector`, a `.from()` or a `.to()` that names a
/// topic.
pub const TOPIC: &str = "topic";

/// A part of the topic a program writes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TopicPart {
    /// A text of the program: a string, or a number or a boolean that is the
    /// whole topic.
    Text(Box<str>),
    /// A name: what an expression reads by it on the event of a `.to()`, and
    /// its own text in a `connector` and a `.from()`, which have no event.
    Name(Box<str>),
    /// The names of a path, `Order` and `region` for `Order.region`: what an
    /// expression reads by it on the event of a `.to()`.
    Path(Box<[Box<str>]>),
}

impl TopicPart {
    /// The expression that reads the part; none for a text.
    pub(super) fn read(&self) -> Option<Expr> {
        let names = match self {
            Self::Text(_) => return None,
            Self::Name(name) => std::slice::from_ref(name),
            Self::Path(names) => names,
        };
        let (first, members) = names.split_first()?;
        let first = Expr::Ident(first.to_string());
        Some(members.iter().fold(first, |expr, member| Expr::Member {
            expr: Box::new(expr),
            member: member.to_string(),
        }))
    }
}

/// The topic `value` writes, as the parts it joins: a string, a number or a
/// boolean, a name or a path, or strings, names and paths joined by `+`.
///
/// `Err`, with what is wrong, for a value that is the topic of no event:
/// `null`, a duration, a list, a map or an expression that computes
/// something, and in a concatenation anything but a string or a name.
pub fn topic_parts(value: &ConfigValue) -> Result<Vec<TopicPart>, String> {
    let part = |value: &ConfigValue| match value {
        ConfigValue::Str(text) => Ok(TopicPart::Text(text.as_str().into())),
        ConfigValue::Ident(name) if name != NULL => Ok(TopicPart::Name(name.as_str().into())),
        other => match held(other) {
            Some(ConfigValue::Str(text)) => Ok(TopicPart::Text(text.into())),
            _ => Err(no_string(&render_config(other))),
        },
    };
    let not = |what: &str| Err(format!("{what} is not a topic"));
    let held = held(value);
    let read = match held.as_ref().unwrap_or(value) {
        ConfigValue::Concat(parts) => parts.iter().map(part).collect(),
        ConfigValue::Expr(e) => match &**e {
            Expr::Timestamp(_) => not("a timestamp"),
            Expr::Array(_) => not("a list"),
            Expr::Map(_) => not("a map"),
            e => {
                let mut parts = Vec::new();
                joined(e, &mut parts).map(|()| parts)
            }
        },
        ConfigValue::Int(_) | ConfigValue::Float(_) | ConfigValue::Bool(_) => {
            Ok(vec![TopicPart::Text(value.to_text().into())])
        }
        ConfigValue::Duration(_) => not("a duration"),
        ConfigValue::Array(_) => not("a list"),
        ConfigValue::Map(_) => not("a map"),
        ConfigValue::Ident(name) if name == NULL => not(NULL),
        ConfigValue::Str(_) | ConfigValue::Ident(_) => part(value).map(|part| vec![part]),
    };
    read.map_err(|why| format!("{}: {why}", quoted_topic(value)))
}

/// The parameter whose value is `value`, as a message quotes it.
pub(super) fn quoted_topic(value: &ConfigValue) -> String {
    quoted(&format!("{TOPIC}: {}", render_config(value)))
}

/// What a topic holds where `value` is a constant.
fn held(value: &ConfigValue) -> Option<ConfigValue> {
    match value {
        ConfigValue::Expr(e) => ConfigValue::of_literal(e),
        _ => None,
    }
}

/// Why `written`, a literal, is no part of a concatenation.
fn no_string(written: &str) -> String {
    format!("`+` joins strings, and {} is not one", quoted(written))
}

/// Add to `parts` what `e` is made of: strings, names and paths, joined by
/// `+`.
fn joined(e: &Expr, parts: &mut Vec<TopicPart>) -> Result<(), String> {
    parts.push(match e.literal() {
        Expr::Binary {
            op: BinOp::Add,
            left,
            right,
        } => {
            joined(left, parts)?;
            return joined(right, parts);
        }
        Expr::Str(text) => TopicPart::Text((**text).into()),
        Expr::Ident(name) => TopicPart::Name(name.as_str().into()),
        _ if constant::size(e).is_some() => return Err(no_string(&render(e))),
        e => {
            let names = path(e).ok_or_else(|| {
                format!("a topic reads names, and does not compute `{}`", render(e))
            })?;
            TopicPart::Path(names.into())
        }
    });
    Ok(())
}

/// The names and the paths that `topic` joins, where the program holds each as
/// an expression, in the order of [`topic_parts`].
pub(super) fn names_in(topic: &ConfigValue) -> Vec<&Expr> {
    fn each<'e>(e: &'e Expr, names: &mut Vec<&'e Expr>) {
        match e {
            Expr::Binary { left, right, .. } => {
                each(left, names);
                each(right, names);
            }
            e if constant::size(e).is_some() => {}
            name => names.push(name),
        }
    }
    let mut names = Vec::new();
    if let ConfigValue::Expr(e) = topic {
        each(e, &mut names);
    }
    names
}

/// The names of the path `e`: `Order` and `region` for `Order.region`.
pub(super) fn path(e: &Expr) -> Option<Vec<Box<str>>> {
    match e {
        Expr::Ident(name) => Some(vec![name.as_str().into()]),
        Expr::Member { expr, member } | Expr::OptionalMember { expr, member } => {
            let mut names = path(expr)?;
            names.push(member.as_str().into());
            Some(names)
        }
        _ => None,
    }
}

/// The topic that `value` is in a `connector` or a `.from()`, where a name is
/// its own text. `Err` as [`topic_parts`] gives it, and for a path.
pub fn declared_topic(value: &ConfigValue) -> Result<String, String> {
    let text = |part: TopicPart| match part {
        TopicPart::Text(text) | TopicPart::Name(text) => Ok(text),
        TopicPart::Path(names) => Err(format!(
            "{}: `{}` is read on an event, and there is none here",
            quoted_topic(value),
            names.join(".")
        )),
    };
    topic_parts(value)?.into_iter().map(text).collect()
}

/// The word for a null, which the value of a parameter holds as a name.
pub(super) const NULL: &str = "null";

/// The topic `value` as a program writes it. Another parameter may hold a
/// credential: its value goes in no message.
pub(super) fn render_config(value: &ConfigValue) -> String {
    let all = |values: &[ConfigValue], between: &str| {
        let written: Vec<String> = values.iter().map(render_config).collect();
        written.join(between)
    };
    match value {
        ConfigValue::Str(s) => string_literal(s),
        ConfigValue::Ident(name) if name != NULL => name_literal(name),
        ConfigValue::Array(items) => format!("[{}]", all(items, ", ")),
        ConfigValue::Map(entries) => {
            let entries: Vec<String> = entries
                .iter()
                .map(|(key, value)| format!("{}: {}", string_literal(key), render_config(value)))
                .collect();
            format!("{{{}}}", entries.join(", "))
        }
        ConfigValue::Concat(parts) => all(parts, " + "),
        ConfigValue::Expr(e) => render(e),
        ConfigValue::Ident(_)
        | ConfigValue::Bool(_)
        | ConfigValue::Int(_)
        | ConfigValue::Float(_)
        | ConfigValue::Duration(_) => value.to_text(),
    }
}

/// The parameter of `.alert()` whose text reads names in braces.
#[doc(hidden)]
pub const MESSAGE: &str = "message";

/// The text of the `message:` of an `.alert()`, with the names in braces that the
/// program writes: the parser keeps it beside the one where the value of each
/// constant stands in the place of its name.
pub(super) fn message(arg: &NamedArg) -> Option<&str> {
    let written = match &arg.value {
        Expr::Constant(message) => match message.written() {
            text @ (Expr::Str(_) | Expr::Constant(_)) => text,
            _ => &arg.value,
        },
        text => text,
    };
    match written.literal() {
        Expr::Str(text) if arg.name == MESSAGE => Some(&**text),
        _ => None,
    }
}

/// The names in braces in `text`, `{limit}` or `{a.x}`, as an `.alert()` looks
/// for them, each with the place of its brace. Braces around anything else are
/// text.
#[doc(hidden)]
pub fn named_in(text: &str) -> impl Iterator<Item = (usize, &str)> {
    let is_a_name = |(_, name): &(usize, &str)| {
        name.split('.').all(|part| {
            let starts = |c: char| c.is_alphabetic() || c == '_';
            part.starts_with(starts) && part.chars().all(|c| c.is_alphanumeric() || c == '_')
        })
    };
    text.match_indices('{')
        .filter_map(move |(open, _)| Some((open, text[open + 1..].split_once('}')?.0)))
        .filter(is_a_name)
}

/// What an expression reads by a name of a text, `a.x`: the field `x` of `a`,
/// for which `first` stands.
#[doc(hidden)]
pub fn read_by(name: &str, first: impl FnOnce(&str) -> Expr) -> Expr {
    let mut names = name.split('.');
    let first = first(names.next().unwrap_or_default());
    names.fold(first, |object, member| Expr::Member {
        expr: Box::new(object),
        member: member.to_string(),
    })
}

/// `ns` written with the largest unit that divides it: `5s`, `1500ms`.
pub fn format_duration(ns: u64) -> String {
    DurationText(ns).to_string()
}

/// A duration in nanoseconds, written as [`format_duration`] writes it,
/// without building a string: what writes it can measure it first.
#[derive(Debug, Clone, Copy)]
pub struct DurationText(pub u64);

/// The units of a duration, in nanoseconds, with the name that a program gives
/// each.
pub(crate) const UNITS: [(u64, &str); 7] = [
    (86_400_000_000_000, "d"),
    (3_600_000_000_000, "h"),
    (60_000_000_000, "m"),
    (1_000_000_000, "s"),
    (1_000_000, "ms"),
    (1_000, "us"),
    (1, "ns"),
];

impl std::fmt::Display for DurationText {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let ns = self.0;
        if ns == 0 {
            return f.write_str("0s");
        }
        for (size, unit) in UNITS {
            if ns.is_multiple_of(size) {
                return write!(f, "{}{unit}", ns / size);
            }
        }
        write!(f, "{ns}ns")
    }
}

/// A stream source, shortened for a message: `merge(...)`, `T.from(...)`,
/// or the names it reads.
pub fn source_text(source: &StreamSource) -> String {
    match source {
        StreamSource::Merge(_) => "merge(...)".to_string(),
        StreamSource::Join(_) => "join(...)".to_string(),
        StreamSource::Sequence(_) => "sequence(...)".to_string(),
        StreamSource::Timer(_) => "timer(...)".to_string(),
        StreamSource::FromConnector { event_type, .. } => format!("{event_type}.from(...)"),
        StreamSource::Ident(name)
        | StreamSource::IdentWithAlias { name, .. }
        | StreamSource::IdentWithFilterAndAlias { name, .. }
        | StreamSource::AllWithAlias { name, .. } => name.clone(),
    }
}

/// `expr` as VPL reads it back, for a message.
///
/// A float is a float literal (`1.0e200`), and an operand is in
/// parentheses where the grammar would read it otherwise
/// (`(-8.0) ** 0.5`, `(a + b) * c`). A name is between backticks where the
/// grammar reads it only that way (`` `cs-uri` ``, `` x.`if` ``), and the
/// least integer, which has no literal, is `(-9223372036854775807 - 1)`. A
/// block is `...`, and a constant what is written there: its name.
pub fn render(expr: &Expr) -> String {
    match expr {
        Expr::Constant(constant) => render(constant.written()),
        Expr::OfTimes { operation, .. } => render(operation),
        Expr::Int(i64::MIN) => "(-9223372036854775807 - 1)".to_string(),
        Expr::Int(n) => n.to_string(),
        Expr::Float(f) => float_literal(*f),
        Expr::Duration(ns) => format_duration(*ns),
        Expr::Str(s) => string_literal(s),
        Expr::Bool(b) => b.to_string(),
        Expr::Null => "null".to_string(),
        Expr::Ident(name) => name_literal(name),
        // An event, read by its name alone ([`super::alone`]).
        Expr::Member { expr, member } if member.is_empty() => render(expr),
        // `B`, by which the event at hand is read (`validate/alone.rs`).
        Expr::Member { expr, member } if matches!(&**expr, Expr::Ident(e) if e.is_empty()) => {
            member.clone()
        }
        Expr::Member { expr, member } => {
            format!("{}.{}", operand(expr, ATOM), name_literal(member))
        }
        Expr::OptionalMember { expr, member } => {
            format!("{}?.{}", operand(expr, ATOM), name_literal(member))
        }
        Expr::Index { expr, index } => format!("{}[{}]", operand(expr, ATOM), render(index)),
        Expr::Slice { expr, start, end } => {
            let bound = |b: &Option<Box<Expr>>| {
                b.as_deref().map_or(String::new(), |b| operand(b, ADDITIVE))
            };
            format!("{}[{}:{}]", operand(expr, ATOM), bound(start), bound(end))
        }
        Expr::Call { func, args } => {
            let args: Vec<String> = args
                .iter()
                .map(|arg| match arg {
                    Arg::Positional(e) => render(e),
                    Arg::Named(name, e) => format!("{name}: {}", render(e)),
                })
                .collect();
            format!("{}({})", operand(func, ATOM), args.join(", "))
        }
        Expr::Array(items) => {
            let items: Vec<String> = items.iter().map(render).collect();
            format!("[{}]", items.join(", "))
        }
        Expr::Map(entries) => {
            let entries: Vec<String> = entries
                .iter()
                .map(|(key, value)| format!("{}: {}", string_literal(key), render(value)))
                .collect();
            format!("{{{}}}", entries.join(", "))
        }
        Expr::If {
            cond,
            then_branch,
            else_branch,
        } => format!(
            "if {} then {} else {}",
            render(cond),
            render(then_branch),
            render(else_branch)
        ),
        // `is not` is `not (... is ...)`.
        Expr::Unary {
            op: UnaryOp::Not,
            expr,
        } => match &**expr {
            Expr::Binary {
                op: BinOp::Is,
                left,
                right,
            } => format!(
                "{} is not {}",
                operand(left, COMPARISON + 1),
                operand(right, COMPARISON + 1)
            ),
            inner => format!("not {}", operand(inner, COMPARISON)),
        },
        // `-(-1)`, `-(a + b)`: as the operator reads them.
        Expr::Unary { op, expr } => {
            let inner = render(expr);
            if inner.starts_with('-') || tightness(expr) < ATOM {
                format!("{}({inner})", op.as_str())
            } else {
                format!("{}{inner}", op.as_str())
            }
        }
        Expr::Timestamp(ns) => crate::Value::Timestamp(*ns).to_string(),
        Expr::Binary { op, left, right } => {
            // How tightly each side must hold: `**` takes a postfix
            // expression on its left and a unary one on its right, a
            // comparison takes no comparison on either side, and the other
            // operators read from left to right.
            let at = op_tightness(*op);
            let (on_left, on_right) = match at {
                POWER => (ATOM, UNARY),
                COMPARISON => (COMPARISON + 1, COMPARISON + 1),
                _ => (at, at + 1),
            };
            format!(
                "{} {} {}",
                operand(left, on_left),
                op.as_str(),
                operand(right, on_right)
            )
        }
        Expr::Range {
            start,
            end,
            inclusive,
        } => {
            let to = if *inclusive { "..=" } else { ".." };
            format!("{}{to}{}", operand(start, COALESCE), operand(end, COALESCE))
        }
        Expr::Coalesce { expr, default } => {
            format!(
                "{} ?? {}",
                beside_coalesce(expr, true),
                beside_coalesce(default, false)
            )
        }
        Expr::Lambda { params, body } => {
            let params: Vec<String> = params.iter().map(|p| name_literal(p)).collect();
            match params.as_slice() {
                [one] => format!("{one} => {}", render(body)),
                all => format!("({}) => {}", all.join(", "), render(body)),
            }
        }
        Expr::Block { .. } => "...".to_string(),
    }
}

// How tightly an expression holds together as the grammar reads it, from
// the loosest to an operand that needs nothing around it.
const LOOSEST: u8 = 0;
const OR: u8 = 1;
const AND: u8 = 2;
const NOT: u8 = 3;
const COMPARISON: u8 = 4;
const RANGE: u8 = 5;
const COALESCE: u8 = 6;
const BIT_OR: u8 = 7;
const BIT_XOR: u8 = 8;
const BIT_AND: u8 = 9;
const SHIFT: u8 = 10;
const ADDITIVE: u8 = 11;
const MULTIPLICATIVE: u8 = 12;
const UNARY: u8 = 13;
const POWER: u8 = 14;
const ATOM: u8 = 15;

const fn op_tightness(op: BinOp) -> u8 {
    match op {
        BinOp::Or | BinOp::Xor => OR,
        BinOp::And => AND,
        BinOp::Eq
        | BinOp::NotEq
        | BinOp::Lt
        | BinOp::Le
        | BinOp::Gt
        | BinOp::Ge
        | BinOp::In
        | BinOp::NotIn
        | BinOp::Is => COMPARISON,
        BinOp::BitOr => BIT_OR,
        BinOp::BitXor => BIT_XOR,
        BinOp::BitAnd => BIT_AND,
        BinOp::Shl | BinOp::Shr => SHIFT,
        BinOp::Add | BinOp::Sub => ADDITIVE,
        BinOp::Mul | BinOp::Div | BinOp::Mod => MULTIPLICATIVE,
        BinOp::Pow => POWER,
        BinOp::FollowedBy => LOOSEST,
    }
}

/// How tightly `e` holds together: a number below zero is written with its
/// sign, so it holds as a `-` before a number does.
fn tightness(e: &Expr) -> u8 {
    match e {
        Expr::Constant(constant) => tightness(constant.written()),
        Expr::OfTimes { operation, .. } => tightness(operation),
        Expr::Binary { op, .. } => op_tightness(*op),
        Expr::Unary {
            op: UnaryOp::Not, ..
        } => NOT,
        Expr::Unary { .. } => UNARY,
        // In parentheses of its own.
        Expr::Int(i64::MIN) => ATOM,
        Expr::Int(n) if *n < 0 => UNARY,
        Expr::Float(f) if f.is_sign_negative() => UNARY,
        Expr::Range { .. } => RANGE,
        Expr::Coalesce { .. } => COALESCE,
        Expr::If { .. } | Expr::Lambda { .. } | Expr::Block { .. } => LOOSEST,
        _ => ATOM,
    }
}

/// `e` rendered, in parentheses when it holds less tightly than `at`.
fn operand(e: &Expr, at: u8) -> String {
    let text = render(e);
    if tightness(e) < at {
        format!("({text})")
    } else {
        text
    }
}

/// `e` rendered as an operand of `??`, `before` it or after it. The grammar
/// takes there what holds together, and after it a number with its sign:
/// what computes or compares is in parentheses, and a literal before a `??`
/// too, whose default nothing would read.
fn beside_coalesce(e: &Expr, before: bool) -> String {
    let e = match e {
        Expr::Constant(constant) => constant.written(),
        e => e,
    };
    let is_a_literal = |e: &Expr| match e {
        Expr::Int(n) => *n != i64::MIN,
        Expr::Bool(_) | Expr::Float(_) | Expr::Str(_) | Expr::Duration(_) | Expr::Timestamp(_) => {
            true
        }
        // `-5`, and not `-(-5)`.
        Expr::Unary {
            op: UnaryOp::Neg,
            expr,
        } => match **expr {
            Expr::Int(n) => n >= 0,
            Expr::Float(f) => f.is_sign_positive(),
            _ => false,
        },
        _ => false,
    };
    let bare = match e {
        // It groups from left to right.
        Expr::Coalesce { default, .. } => before && !is_a_literal(default),
        e if is_a_literal(e) => !before,
        e => tightness(e) == ATOM,
    };
    if bare {
        render(e)
    } else {
        format!("({})", render(e))
    }
}

/// `f` as a float literal: the shortest digits that give `f` back, with a
/// point before an exponent (`1.0e200`; `1e200` does not parse).
fn float_literal(f: f64) -> String {
    let text = format!("{f:?}");
    match text.split_once('e') {
        Some((mantissa, exponent)) if !mantissa.contains('.') => {
            format!("{mantissa}.0e{exponent}")
        }
        _ => text,
    }
}

/// `name` as an expression reads it: as it is when it is an identifier,
/// and between backticks when it is not one (`` `cs-uri` ``), or when the
/// grammar reads the word as something else: `if`, `then` and `else`, the
/// literals `true`, `false` and `null`, and the operators `not`, `and`,
/// `or`, `in` and `is`.
fn name_literal(name: &str) -> String {
    let mut chars = name.chars();
    let identifier = chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_');
    let word = matches!(
        name,
        "if" | "then" | "else" | "true" | "false" | "null" | "not" | "and" | "or" | "in" | "is"
    );
    if identifier && !word {
        name.to_string()
    } else {
        format!("`{name}`")
    }
}

/// `s` as a string literal: in double quotes, which keep a backslash and
/// the character after it as written; in single quotes, with `''` for a
/// quote, when double quotes would not give `s` back (a `"` alone, a
/// backslash at the end).
fn string_literal(s: &str) -> String {
    let mut chars = s.chars();
    let mut double = true;
    while let Some(c) = chars.next() {
        match c {
            '\\' if chars.next().is_none() => double = false,
            '"' => double = false,
            _ => {}
        }
    }
    if double {
        format!("\"{s}\"")
    } else {
        format!("'{}'", s.replace('\'', "''"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bin(op: BinOp, left: Expr, right: Expr) -> Expr {
        Expr::Binary {
            op,
            left: Box::new(left),
            right: Box::new(right),
        }
    }

    const S: u64 = 1_000_000_000;

    /// A topic is the parts it joins: the texts of the program, a number and a
    /// boolean among them when alone, and names. A value that is the topic of
    /// no event says why.
    #[test]
    fn a_topic_is_read_as_the_parts_it_joins() {
        use ConfigValue::{Array, Bool, Concat, Duration, Float, Ident, Int, Map, Str};
        let (text, name) = (|s: &str| Str(s.into()), |s: &str| Ident(s.into()));
        let of_text = |s: &str| TopicPart::Text(s.into());
        let of_name = |s: &str| TopicPart::Name(s.into());
        for (value, parts) in [
            (text("a.b"), vec![of_text("a.b")]),
            (text(""), vec![of_text("")]),
            (Int(-7), vec![of_text("-7")]),
            (Float(2.5), vec![of_text("2.5")]),
            (Bool(true), vec![of_text("true")]),
            (name("region"), vec![of_name("region")]),
            (
                Concat(vec![text("a."), name("region"), text(".b")]),
                vec![of_text("a."), of_name("region"), of_text(".b")],
            ),
        ] {
            assert_eq!(topic_parts(&value), Ok(parts), "{value:?}");
        }
        for (value, why) in [
            (name("null"), "`topic: null`: null is not a topic"),
            (Duration(5 * S), "`topic: 5s`: a duration is not a topic"),
            (
                Array(vec![text("a"), Int(1)]),
                "`topic: [\"a\", 1]`: a list is not a topic",
            ),
            (
                Map(vec![("a".into(), Int(1))]),
                "`topic: {\"a\": 1}`: a map is not a topic",
            ),
            (
                Array(vec![Map(vec![
                    ("a".into(), name("region")),
                    ("b".into(), Concat(vec![text("x-"), name("region")])),
                ])]),
                "`topic: [{\"a\": region, \"b\": \"x-\" + region}]`: a list is not a topic",
            ),
            (
                Concat(vec![text("x-"), Int(5)]),
                "`topic: \"x-\" + 5`: `+` joins strings, and `5` is not one",
            ),
            (
                Concat(vec![name("null"), text("-x")]),
                "`topic: null + \"-x\"`: `+` joins strings, and `null` is not one",
            ),
        ] {
            assert_eq!(topic_parts(&value), Err(why.to_string()));
        }
    }

    /// An expression is a topic when it is a path, or strings, names and
    /// paths joined, whatever its parentheses. A `connector` and a `.from()`
    /// have no event to read a path on, and a name there is its own text.
    #[test]
    fn a_topic_reads_the_names_an_expression_does() {
        let text = |s: &str| Expr::Str(s.into());
        let name = |s: &str| Expr::Ident(s.into());
        let member = |of: Expr, member: &str| Expr::Member {
            expr: Box::new(of),
            member: member.into(),
        };
        let optional = |of: Expr, member: &str| Expr::OptionalMember {
            expr: Box::new(of),
            member: member.into(),
        };
        let add = |left, right| bin(BinOp::Add, left, right);
        let call = Expr::Call {
            func: Box::new(name("upper")),
            args: vec![crate::ast::Arg::Positional(name("region"))],
        };
        let of_text = |s: &str| TopicPart::Text(s.into());
        let of_name = |s: &str| TopicPart::Name(s.into());
        let of_path =
            |names: &[&str]| TopicPart::Path(names.iter().map(|name| Box::from(*name)).collect());
        let region = member(name("Order"), "region");
        let deep = member(optional(name("meta"), "site"), "code");
        let read_here = |path: &str| {
            Err(format!(
                "`{path}` is read on an event, and there is none here"
            ))
        };
        for (value, parts, declared) in [
            (
                region.clone(),
                Ok(vec![of_path(&["Order", "region"])]),
                read_here("Order.region"),
            ),
            (
                add(text("in."), add(name("region"), deep)),
                Ok(vec![
                    of_text("in."),
                    of_name("region"),
                    of_path(&["meta", "site", "code"]),
                ]),
                read_here("meta.site.code"),
            ),
            (
                add(add(name("in"), text(".")), name("region")),
                Ok(vec![of_name("in"), of_text("."), of_name("region")]),
                Ok("in.region".to_string()),
            ),
            (
                add(region.clone(), Expr::Int(5)),
                Err("`+` joins strings, and `5` is not one".to_string()),
                Err("`+` joins strings, and `5` is not one".to_string()),
            ),
            (
                add(text("in."), call),
                Err("a topic reads names, and does not compute `upper(region)`".to_string()),
                Err("a topic reads names, and does not compute `upper(region)`".to_string()),
            ),
            (
                bin(BinOp::Mul, region, Expr::Int(2)),
                Err("a topic reads names, and does not compute `Order.region * 2`".to_string()),
                Err("a topic reads names, and does not compute `Order.region * 2`".to_string()),
            ),
        ] {
            let value = ConfigValue::Expr(Box::new(value));
            let at = format!("`topic: {}`: ", render_config(&value));
            let why = |why: String| format!("{at}{why}");
            assert_eq!(topic_parts(&value), parts.map_err(why), "{value:?}");
            assert_eq!(declared_topic(&value), declared.map_err(why), "{value:?}");
        }
        for (part, read) in [
            (of_text("in."), None),
            (of_name("region"), Some(name("region"))),
            (
                of_path(&["meta", "site", "code"]),
                Some(member(member(name("meta"), "site"), "code")),
            ),
        ] {
            assert_eq!(part.read(), read, "{part:?}");
        }
    }

    #[test]
    fn literals_constants_and_their_arithmetic_are_durations() {
        assert_eq!(duration_ns(&Expr::Duration(5 * S)), Ok(5 * S));
        let ten = bin(BinOp::Mul, Expr::Int(2), Expr::Duration(5 * S));
        assert_eq!(duration_ns(&ten), Ok(10 * S));
        let five = bin(BinOp::Add, Expr::Duration(2 * S), Expr::Duration(3 * S));
        assert_eq!(duration_ns(&five), Ok(5 * S));
        let quarter = bin(BinOp::Div, Expr::Duration(3600 * S), Expr::Int(4));
        assert_eq!(duration_ns(&quarter), Ok(900 * S));
        let half = bin(BinOp::Mul, Expr::Float(0.5), Expr::Duration(S));
        assert_eq!(duration_ns(&half), Ok(S / 2));
        // By an integer, exact: 2^53 + 1 ns, which no float holds, and the
        // largest duration, which a float rounds past.
        for ns in [(1 << 53) + 1, MAX_DURATION_NS] {
            let by_one = bin(BinOp::Div, Expr::Duration(ns), Expr::Int(1));
            assert_eq!(duration_ns(&by_one), Ok(ns));
        }
        let rounded = bin(BinOp::Div, Expr::Duration(3), Expr::Int(2));
        assert_eq!(duration_ns(&rounded), Ok(2));
    }

    #[test]
    fn a_number_a_name_or_a_negative_is_not() {
        assert_eq!(duration_ns(&Expr::Int(5)), Err(NotADuration::NoUnit));
        assert_eq!(duration_ns(&Expr::Float(2.5)), Err(NotADuration::NoUnit));
        let ten = bin(BinOp::Mul, Expr::Int(2), Expr::Int(5));
        assert_eq!(duration_ns(&ten), Err(NotADuration::NoUnit));
        let mixed = bin(BinOp::Add, Expr::Duration(S), Expr::Int(1));
        assert_eq!(duration_ns(&mixed), Err(NotADuration::NoUnit));
        assert_eq!(
            duration_ns(&Expr::Ident("w".into())),
            Err(NotADuration::Name("w".into()))
        );
        let below = bin(BinOp::Sub, Expr::Duration(S), Expr::Duration(5 * S));
        assert_eq!(duration_ns(&below), Err(NotADuration::Negative));
        let square = bin(BinOp::Mul, Expr::Duration(S), Expr::Duration(S));
        assert_eq!(duration_ns(&square), Err(NotADuration::NotConstant));
        assert_eq!(
            duration_ns(&Expr::Str("5s".into())),
            Err(NotADuration::NotConstant)
        );
        let huge = bin(BinOp::Mul, Expr::Duration(MAX_DURATION_NS), Expr::Int(2));
        assert_eq!(duration_ns(&huge), Err(NotADuration::TooLarge));
        let by_negative = bin(BinOp::Div, Expr::Duration(S), Expr::Int(-2));
        assert_eq!(duration_ns(&by_negative), Err(NotADuration::Negative));
        let by_zero = bin(BinOp::Div, Expr::Duration(S), Expr::Int(0));
        assert_eq!(duration_ns(&by_zero), Err(NotADuration::NotConstant));
    }

    #[test]
    fn a_constant_expression_is_a_literal() {
        let ten = bin(BinOp::Mul, Expr::Int(2), Expr::Duration(5 * S));
        assert_eq!(literal(&ten), Some(Expr::Duration(10 * S)));
        let quantile = bin(BinOp::Div, Expr::Int(95), Expr::Float(100.0));
        assert_eq!(literal(&quantile), Some(Expr::Float(0.95)));
        let below = bin(BinOp::Sub, Expr::Duration(S), Expr::Duration(5 * S));
        assert_eq!(literal(&below), None);
        assert_eq!(literal(&Expr::Ident("w".into())), None);
        let call = Expr::Call {
            func: Box::new(Expr::Ident("now".into())),
            args: Vec::new(),
        };
        assert_eq!(literal(&bin(BinOp::Mul, Expr::Int(2), call)), None);
    }

    #[test]
    fn a_duration_is_written_with_its_largest_unit() {
        assert_eq!(format_duration(5 * S), "5s");
        assert_eq!(format_duration(1_500_000_000), "1500ms");
        assert_eq!(format_duration(120 * S), "2m");
    }

    fn name(n: &str) -> Expr {
        Expr::Ident(n.to_string())
    }

    fn call(f: &str, args: Vec<Arg>) -> Expr {
        Expr::Call {
            func: Box::new(name(f)),
            args,
        }
    }

    /// An expression is written as VPL reads it back: a float as a float
    /// literal, and an operand in parentheses where the grammar would
    /// otherwise read it differently.
    #[test]
    fn an_expression_is_written_as_it_reads_back() {
        let neg = |e: Expr| Expr::Unary {
            op: UnaryOp::Neg,
            expr: Box::new(e),
        };
        let not = |e: Expr| Expr::Unary {
            op: UnaryOp::Not,
            expr: Box::new(e),
        };
        let range = |start: Expr, end: Expr, inclusive: bool| Expr::Range {
            start: Box::new(start),
            end: Box::new(end),
            inclusive,
        };
        let coalesce = |e: Expr, default: Expr| Expr::Coalesce {
            expr: Box::new(e),
            default: Box::new(default),
        };
        let lambda = |params: &[&str], body: Expr| Expr::Lambda {
            params: params.iter().map(ToString::to_string).collect(),
            body: Box::new(body),
        };
        let cases = [
            (Expr::Float(1e200), "1.0e200"),
            (Expr::Float(-1e200), "-1.0e200"),
            (Expr::Float(1.5e-7), "1.5e-7"),
            (Expr::Float(0.1), "0.1"),
            (Expr::Float(100.0), "100.0"),
            (
                range(
                    Expr::Int(1),
                    bin(BinOp::Add, name("n"), Expr::Int(1)),
                    false,
                ),
                "1..n + 1",
            ),
            (
                bin(
                    BinOp::In,
                    name("x"),
                    range(Expr::Int(1), Expr::Int(5), true),
                ),
                "x in 1..=5",
            ),
            (
                bin(
                    BinOp::Add,
                    range(Expr::Int(1), Expr::Int(5), false),
                    name("y"),
                ),
                "(1..5) + y",
            ),
            (
                range(
                    bin(BinOp::In, name("x"), name("y")),
                    bin(BinOp::BitOr, name("a"), name("b")),
                    false,
                ),
                "(x in y)..a | b",
            ),
            (
                coalesce(coalesce(name("a"), name("b")), Expr::Int(0)),
                "a ?? b ?? 0",
            ),
            (
                coalesce(name("a"), coalesce(name("b"), Expr::Int(0))),
                "a ?? (b ?? 0)",
            ),
            (
                coalesce(bin(BinOp::Or, name("a"), name("b")), Expr::Bool(true)),
                "(a or b) ?? true",
            ),
            (
                bin(BinOp::Gt, coalesce(name("a"), Expr::Int(0)), Expr::Int(1)),
                "a ?? 0 > 1",
            ),
            (
                bin(
                    BinOp::In,
                    name("x"),
                    range(Expr::Int(1), coalesce(name("n"), Expr::Int(9)), false),
                ),
                "x in 1..n ?? 9",
            ),
            (not(coalesce(name("a"), Expr::Bool(true))), "not a ?? true"),
            (
                bin(
                    BinOp::Add,
                    name("a"),
                    coalesce(bin(BinOp::Mul, name("b"), name("c")), Expr::Int(-1)),
                ),
                "a + ((b * c) ?? -1)",
            ),
            (coalesce(name("a"), neg(name("b"))), "a ?? (-b)"),
            (coalesce(neg(Expr::Int(5)), name("a")), "(-5) ?? a"),
            (
                coalesce(coalesce(name("a"), Expr::Int(5)), name("b")),
                "(a ?? 5) ?? b",
            ),
            (coalesce(Expr::Null, name("a")), "null ?? a"),
            (
                lambda(&["e"], bin(BinOp::Gt, name("e"), Expr::Int(5))),
                "e => e > 5",
            ),
            (lambda(&["a", "b"], name("a")), "(a, b) => a"),
            (not(lambda(&["e"], name("e"))), "not (e => e)"),
            (
                bin(BinOp::Mul, Expr::Float(1e200), Expr::Float(1e200)),
                "1.0e200 * 1.0e200",
            ),
            // `-8.0 ** 0.5` is `-(8.0 ** 0.5)`.
            (
                bin(BinOp::Pow, Expr::Float(-8.0), Expr::Float(0.5)),
                "(-8.0) ** 0.5",
            ),
            (bin(BinOp::Pow, Expr::Int(2), Expr::Int(-1)), "2 ** -1"),
            (
                bin(
                    BinOp::Pow,
                    bin(BinOp::Pow, Expr::Int(2), Expr::Int(3)),
                    Expr::Int(2),
                ),
                "(2 ** 3) ** 2",
            ),
            (
                bin(
                    BinOp::Pow,
                    Expr::Int(2),
                    bin(BinOp::Pow, Expr::Int(3), Expr::Int(2)),
                ),
                "2 ** 3 ** 2",
            ),
            (bin(BinOp::Pow, neg(name("x")), Expr::Int(2)), "(-x) ** 2"),
            (neg(bin(BinOp::Pow, name("x"), Expr::Int(2))), "-(x ** 2)"),
            (
                bin(BinOp::Mul, bin(BinOp::Add, name("a"), name("b")), name("c")),
                "(a + b) * c",
            ),
            (
                bin(BinOp::Sub, bin(BinOp::Sub, name("a"), name("b")), name("c")),
                "a - b - c",
            ),
            (
                bin(BinOp::Sub, name("a"), bin(BinOp::Sub, name("b"), name("c"))),
                "a - (b - c)",
            ),
            (
                bin(BinOp::Lt, bin(BinOp::Lt, name("a"), name("b")), name("c")),
                "(a < b) < c",
            ),
            (
                bin(BinOp::And, bin(BinOp::Or, name("a"), name("b")), name("c")),
                "(a or b) and c",
            ),
            (not(bin(BinOp::And, name("a"), name("b"))), "not (a and b)"),
            (
                bin(BinOp::Div, call("count", Vec::new()), Expr::Int(0)),
                "count() / 0",
            ),
            (
                call(
                    "round",
                    vec![
                        Arg::Positional(name("x")),
                        Arg::Named("n".to_string(), Expr::Int(2)),
                    ],
                ),
                "round(x, n: 2)",
            ),
            (
                Expr::Member {
                    expr: Box::new(bin(BinOp::Add, name("a"), name("b"))),
                    member: "x".to_string(),
                },
                "(a + b).x",
            ),
            (
                Expr::Index {
                    expr: Box::new(name("xs")),
                    index: Box::new(Expr::Int(-1)),
                },
                "xs[-1]",
            ),
            (
                Expr::Slice {
                    expr: Box::new(name("s")),
                    start: None,
                    end: Some(Box::new(Expr::Int(-1))),
                },
                "s[:-1]",
            ),
            (
                Expr::Map(vec![("a".to_string(), Expr::Int(1))]),
                "{\"a\": 1}",
            ),
            (
                Expr::Array(vec![Expr::Int(1), Expr::Float(2.5)]),
                "[1, 2.5]",
            ),
            (Expr::Str("ab".into()), "\"ab\""),
            // A quote alone, or a backslash at the end, needs single quotes.
            (Expr::Str("a\"b".into()), "'a\"b'"),
            (Expr::Str("it's\\".into()), "'it''s\\'"),
            // A name that is not an identifier, or that the grammar reads
            // as something else, is between backticks; one that is an
            // identifier is as it is.
            (name("cs-uri"), "`cs-uri`"),
            (name("if"), "`if`"),
            (name("true"), "`true`"),
            (name("not"), "`not`"),
            (name("éte"), "`éte`"),
            (name("input"), "input"),
            (name("_x2"), "_x2"),
            (
                call("sum", vec![Arg::Positional(name("cs-uri"))]),
                "sum(`cs-uri`)",
            ),
            (
                Expr::Member {
                    expr: Box::new(name("r")),
                    member: "sc-status".to_string(),
                },
                "r.`sc-status`",
            ),
            (
                Expr::Member {
                    expr: Box::new(name("r")),
                    member: "else".to_string(),
                },
                "r.`else`",
            ),
            (
                Expr::OptionalMember {
                    expr: Box::new(name("r")),
                    member: "cs-uri".to_string(),
                },
                "r?.`cs-uri`",
            ),
            // The least integer has no literal: 9223372036854775808 is past
            // the integers.
            (Expr::Int(i64::MIN), "(-9223372036854775807 - 1)"),
            (
                bin(BinOp::Sub, Expr::Int(i64::MIN), Expr::Int(1)),
                "(-9223372036854775807 - 1) - 1",
            ),
            (neg(Expr::Int(i64::MIN)), "-(-9223372036854775807 - 1)"),
        ];
        for (expr, written) in cases {
            assert_eq!(render(&expr), written, "{expr:?}");
        }
    }
}
