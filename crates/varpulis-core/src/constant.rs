//! What a constant holds.
//!
//! The value of a top-level `let` or `const` is known when the program is read
//! if its expression is made of literals, of other constants and of operators:
//! `2 * 5s`, `PORTS[0]`, `if STRICT then 5 else 50`. The parser puts a
//! [`Constant`] in the place of each name, and of each path from one to an entry,
//! `LIMITS.high`, which holds what is written there and what the constant holds:
//! a program holds a constant once, however many places read it, or a part of it.
//! What reads an expression asks [`Expr::literal`] for the literal that it is,
//! and answers the same for a value that the program writes out and for the name
//! of a constant.
//!
//! The checker tells such a constant from one whose value is computed
//! (`let SITE = upper("eu")`), which nothing reads. The parser and the checker
//! both ask [`work_out`], once the other constants are in the expression.
//!
//! The value is the one that the evaluator gives the expression on an event:
//! the arithmetic is [`crate::arith`], an equality is [`Value::vpl_eq`], and
//! the comparisons, the tests, the indexes, the slices and the ranges follow
//! its rules. A test of `varpulis-engine` gives each operator the same operands
//! in a constant and in the body of a function, which the evaluator computes.

use std::borrow::Cow;
use std::sync::Arc;

use crate::ast::{Arg, BinOp, Expr, UnaryOp};
use crate::value::FxIndexMap;
use crate::{arith, Value};

/// The most values that the constants of a program may take from each other,
/// and that the ranges and the texts computed for them may count, together.
///
/// One constant may hold two copies of another: `let b = [a, a]`,
/// `let c = [b, b]` doubles at each line.
pub const MOST_VALUES: usize = 1_000_000;

/// The bytes of a text that count as one value.
const BYTES: usize = 64;

/// A constant of a program, at a place that reads it or declares it: what is
/// written there, and what it holds, which a copy shares.
///
/// A list or a map that it holds is a constant too, at any depth: a path to it
/// shares it.
#[derive(Clone)]
pub struct Constant {
    /// `None` where the literal itself is written: `const LIMIT = 50`.
    written: Option<Expr>,
    literal: Arc<Expr>,
    size: Size,
    value: Option<Value>,
}

impl Constant {
    /// The constant that holds `literal`, where the program writes it out.
    /// `None` when that is no literal.
    pub fn new(mut literal: Expr) -> Option<Self> {
        // An entry that a constant gives, `LIMITS.high` in `{high: HIGH}`: it is what
        // that one holds, and [`Self::literal`] gives no other constant.
        if let Expr::Constant(held) = literal {
            let written = None;
            return Some(Self {
                written,
                ..Arc::unwrap_or_clone(held)
            });
        }
        let mut is_one = true;
        literal.each_child_mut(&mut |part| {
            if matches!(part, Expr::Array(_) | Expr::Map(_)) {
                match Self::new(std::mem::replace(part, Expr::Null)) {
                    Some(held) => *part = Expr::Constant(Arc::new(held)),
                    None => is_one = false,
                }
            }
        });
        let size = size(&literal).filter(|_| is_one)?;
        // Of a range, which counts its bounds alone, no list is made here.
        let value = (!has_a_range(&literal)).then(|| value(&literal, &mut 0).ok());
        Some(Self {
            written: None,
            literal: Arc::new(literal),
            size,
            value: value.flatten(),
        })
    }

    /// The same constant, where the program writes `written`: its name, a path
    /// from it to a value, `LIMITS.high`, or an operation, `LIMIT * 2`.
    pub fn written_as(&self, written: Expr) -> Self {
        Self {
            written: Some(written),
            ..self.clone()
        }
    }

    /// What the program writes there, for a message and for a rule on names.
    pub fn written(&self) -> &Expr {
        self.written.as_ref().unwrap_or(&self.literal)
    }

    /// [`Self::written`], without a copy where nothing else has it.
    pub fn into_written(self) -> Expr {
        let literal = self.literal;
        self.written
            .unwrap_or_else(|| Arc::unwrap_or_clone(literal))
    }

    /// The literal it stands for.
    pub fn literal(&self) -> &Expr {
        &self.literal
    }

    /// How large the literal is.
    pub const fn size(&self) -> Size {
        self.size
    }

    /// Its value, for the price of a count. `None` when the literal holds a
    /// range, of which the evaluator makes a list where it needs one.
    pub const fn value(&self) -> Option<&Value> {
        self.value.as_ref()
    }
}

impl PartialEq for Constant {
    fn eq(&self, other: &Self) -> bool {
        self.written == other.written
            && (Arc::ptr_eq(&self.literal, &other.literal) || self.literal == other.literal)
    }
}

/// The literal, which is printed once.
impl std::fmt::Debug for Constant {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.literal.fmt(f)
    }
}

/// The literal, as a program that writes it out has it in its tree.
impl serde::Serialize for Constant {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.literal.serialize(serializer)
    }
}

/// How large a literal is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Size {
    /// How deep it nests: 1 for `5`, 2 for `[5]`.
    pub depth: usize,
    /// How many values it holds, itself included. A text counts one more for
    /// each 64 bytes.
    pub values: usize,
}

/// The size of `e` when it is a literal as it is written: a number, a text, a
/// range of numbers, a list or a map of literals, or a constant. `None` for
/// anything else.
///
/// These are the forms that count as a constant, for the parser and for the
/// checker.
pub fn size(e: &Expr) -> Option<Size> {
    let one = |values| Size { depth: 1, values };
    let all = |items: &mut dyn Iterator<Item = &Expr>| {
        let mut whole = Size {
            depth: 0,
            values: 1,
        };
        for item in items {
            let item = size(item)?;
            whole.depth = whole.depth.max(item.depth);
            whole.values = whole.values.saturating_add(item.values);
        }
        whole.depth += 1;
        Some(whole)
    };
    match e {
        Expr::Null
        | Expr::Bool(_)
        | Expr::Int(_)
        | Expr::Float(_)
        | Expr::Duration(_)
        | Expr::Timestamp(_) => Some(one(1)),
        Expr::Str(text) => Some(one(1 + text.len() / BYTES)),
        Expr::Unary {
            op: UnaryOp::Neg,
            expr,
        } if matches!(**expr, Expr::Int(_) | Expr::Float(_)) => Some(one(1)),
        Expr::Constant(constant) => Some(constant.size),
        // Its bounds alone, however long the list is.
        Expr::Range { start, end, .. } if is_number(start) && is_number(end) => {
            all(&mut [&**start, &**end].into_iter())
        }
        Expr::Array(items) => all(&mut items.iter()),
        Expr::Map(entries) => all(&mut entries.iter().map(|(_, value)| value)),
        _ => None,
    }
}

/// Whether `e` is a number: `5`, `-5`.
fn is_number(e: &Expr) -> bool {
    match e.literal() {
        Expr::Int(_) | Expr::Float(_) => true,
        Expr::Unary {
            op: UnaryOp::Neg,
            expr,
        } => matches!(**expr, Expr::Int(_) | Expr::Float(_)),
        _ => false,
    }
}

/// The integer that the literal `e` is, if it is one: `5`, `-5`.
pub(crate) fn integer(e: &Expr) -> Option<i64> {
    match e.literal() {
        Expr::Int(n) => Some(*n),
        Expr::Unary {
            op: UnaryOp::Neg,
            expr,
        } => match **expr {
            Expr::Int(n) => n.checked_neg(),
            _ => None,
        },
        _ => None,
    }
}

/// Why an expression stands for no literal.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum NoLiteral<'e> {
    /// This part of it, or the whole, has no value on any event:
    /// `[1, 2][5]`, `{a: 1}.b`, `1 < "a"`.
    WithoutValue(&'e Expr),
    /// This part of it is a name, a call or a lambda.
    Computed(&'e Expr),
    /// Its ranges and its texts count more values than there is room for.
    TooLarge,
}

/// The literal that `e` stands for: [`Expr::literal`], or the value of an
/// expression of literals.
///
/// The values of the ranges and of the texts computed on the way are taken from
/// `room`, [`MOST_VALUES`] for a program.
pub fn work_out<'e>(e: &'e Expr, room: &mut usize) -> Result<Cow<'e, Expr>, NoLiteral<'e>> {
    let read = e.literal();
    // What a constant holds is one.
    if !std::ptr::eq(read, e) || size(read).is_some() {
        return Ok(Cow::Borrowed(read));
    }
    value(e, room).map(|value| Cow::Owned(literal_of(&value)))
}

/// The value of `e`, an expression of literals: `[1, 2]` for `1..3`.
pub fn value<'e>(e: &'e Expr, room: &mut usize) -> Result<Value, NoLiteral<'e>> {
    let mut reading = Reading { room, lost: None };
    let value = reading.value(e)?;
    match reading.lost {
        Some(entry) => Err(NoLiteral::WithoutValue(entry)),
        None => Ok(value),
    }
}

/// The value of `e` as an `.alert()` writes it in its text, where the value of
/// a field is written so. A text takes from `room` what a literal that holds it
/// counts.
pub fn text<'e>(e: &'e Expr, room: &mut usize) -> Result<String, NoLiteral<'e>> {
    let text = value(e, room)?.to_string();
    let left = room.checked_sub(1 + text.len() / BYTES);
    *room = left.ok_or(NoLiteral::TooLarge)?;
    Ok(text)
}

/// Whether the literal `e` holds a range, of which [`value`] makes a list.
pub fn has_a_range(e: &Expr) -> bool {
    let mut found = match e {
        Expr::Constant(constant) => constant.value.is_none(),
        e => matches!(e, Expr::Range { .. }),
    };
    e.each_child(&mut |child| found |= has_a_range(child));
    found
}

/// The first division of two integers in `e` that leaves a fraction out, for two
/// integers divide as integers: `95 / 100` is 0.
pub fn cut_division(e: &Expr) -> Option<&Expr> {
    let integer = |e| match value(e, &mut { MOST_VALUES }) {
        Ok(Value::Int(n)) => Some(n),
        _ => None,
    };
    if let Expr::Binary {
        op: BinOp::Div,
        left,
        right,
    } = e
    {
        if let (Some(a), Some(b)) = (integer(left), integer(right)) {
            if a.checked_rem(b).is_some_and(|left_out| left_out != 0) {
                return Some(e);
            }
        }
    }
    let mut found = None;
    e.each_child(&mut |child| found = found.or_else(|| cut_division(child)));
    found
}

/// The names that `e` reads, but for the parameters of its lambdas, the names
/// that its blocks declare and the functions it calls.
pub fn names(e: &Expr) -> Vec<&str> {
    fn read<'e>(e: &'e Expr, bound: &mut Vec<&'e str>, names: &mut Vec<&'e str>) {
        let outer = bound.len();
        match e {
            Expr::Ident(name) => {
                if !bound.contains(&name.as_str()) {
                    names.push(name);
                }
            }
            Expr::Lambda { params, body } => {
                bound.extend(params.iter().map(String::as_str));
                read(body, bound, names);
            }
            // Each name from its `let` on.
            Expr::Block { stmts, result } => {
                for (name, _, value, _) in stmts {
                    read(value, bound, names);
                    bound.push(name);
                }
                read(result, bound, names);
            }
            Expr::Call { func, args } => {
                if !matches!(**func, Expr::Ident(_)) {
                    read(func, bound, names);
                }
                for Arg::Positional(arg) | Arg::Named(_, arg) in args {
                    read(arg, bound, names);
                }
            }
            e => e.each_child(&mut |child| read(child, bound, names)),
        }
        bound.truncate(outer);
    }
    let mut names = Vec::new();
    read(e, &mut Vec::new(), &mut names);
    names
}

/// The literal that a program writes for `value`.
pub fn literal_of(value: &Value) -> Expr {
    match value {
        Value::Null => Expr::Null,
        Value::Bool(b) => Expr::Bool(*b),
        Value::Int(n) => Expr::Int(*n),
        Value::Float(f) => Expr::Float(*f),
        Value::Str(text) => Expr::Str(text.clone()),
        Value::Duration(ns) => Expr::Duration(*ns),
        Value::Timestamp(ns) => Expr::Timestamp(*ns),
        Value::Array(items) => Expr::Array(items.iter().map(literal_of).collect()),
        Value::Map(entries) => {
            let entry = |(key, value): (&Arc<str>, _)| (key.to_string(), literal_of(value));
            Expr::Map(entries.iter().map(entry).collect())
        }
    }
}

/// An expression being computed.
struct Reading<'r, 'e> {
    /// How many more values its ranges and its texts may count.
    room: &'r mut usize,
    /// The value of a key that has none: the map is without the key.
    lost: Option<&'e Expr>,
}

impl<'e> Reading<'_, 'e> {
    /// The value of `e`.
    fn value(&mut self, e: &'e Expr) -> Result<Value, NoLiteral<'e>> {
        let without = NoLiteral::WithoutValue(e);
        match e {
            Expr::Null => Ok(Value::Null),
            Expr::Bool(b) => Ok(Value::Bool(*b)),
            Expr::Int(n) => Ok(Value::Int(*n)),
            Expr::Float(f) => Ok(Value::Float(*f)),
            Expr::Str(text) => Ok(Value::Str(text.clone())),
            Expr::Duration(ns) => Ok(Value::Duration(*ns)),
            Expr::Timestamp(ns) => Ok(Value::Timestamp(*ns)),
            Expr::Constant(constant) => match &constant.value {
                Some(value) => Ok(value.clone()),
                None => self.value(&constant.literal),
            },
            Expr::Array(items) => {
                let items = items.iter().map(|item| self.value(item));
                Ok(Value::array(items.collect::<Result<_, _>>()?))
            }
            Expr::Map(entries) => {
                let mut map = FxIndexMap::default();
                for (key, value) in entries {
                    match self.perhaps(value)? {
                        Some(value) => {
                            map.insert(key.as_str().into(), value);
                        }
                        None => self.lost = Some(value),
                    }
                }
                Ok(Value::map(map))
            }
            Expr::Binary { op, left, right } => match op {
                // A side that is neither true nor false counts as false, and
                // the first that decides is the last read.
                BinOp::And => Ok(Value::Bool(self.holds(left)? && self.holds(right)?)),
                BinOp::Or => Ok(Value::Bool(self.holds(left)? || self.holds(right)?)),
                BinOp::Xor => Ok(Value::Bool(self.holds(left)? ^ self.holds(right)?)),
                BinOp::Is => match right.literal() {
                    Expr::Null => {
                        let left = self.perhaps(left)?;
                        Ok(Value::Bool(matches!(left, None | Some(Value::Null))))
                    }
                    _ => Err(without),
                },
                op => {
                    let left = self.value(left)?;
                    // Looked up by the two ends of a range, of which no list
                    // is made.
                    if let (BinOp::In | BinOp::NotIn, Expr::Range { .. }) = (op, right.literal()) {
                        let found = arith::in_range(&left, self.ends(right)?);
                        return Ok(Value::Bool(found == (*op == BinOp::In)));
                    }
                    let right = self.value(right)?;
                    let value = binary(*op, &left, &right).ok_or(without)?;
                    self.counted(value)
                }
            },
            Expr::Unary { op, expr } => match op {
                UnaryOp::Not => match self.perhaps(expr)? {
                    Some(Value::Bool(b)) => Ok(Value::Bool(!b)),
                    None | Some(Value::Null) => Ok(Value::Bool(true)),
                    Some(_) => Err(without),
                },
                UnaryOp::Neg => arith::negate(&self.value(expr)?).ok_or(without),
                UnaryOp::BitNot => arith::bit_not(&self.value(expr)?).ok_or(without),
            },
            Expr::If {
                cond,
                then_branch,
                else_branch,
            } => match self.value(cond)?.as_bool() {
                Some(true) => self.value(then_branch),
                Some(false) => self.value(else_branch),
                None => Err(without),
            },
            Expr::Coalesce { expr, default } => match self.perhaps(expr)? {
                None | Some(Value::Null) => self.value(default),
                Some(value) => Ok(value),
            },
            Expr::Member { expr, member } | Expr::OptionalMember { expr, member } => {
                self.value(expr)?.get(member).cloned().ok_or(without)
            }
            Expr::Index { expr, index } => {
                let (of, index) = (self.value(expr)?, self.value(index)?);
                element(&of, &index).ok_or(without)
            }
            Expr::Slice { expr, start, end } => {
                let of = self.value(expr)?;
                let mut bound = |bound: &'e Option<Box<Expr>>| match bound {
                    Some(bound) => self.value(bound)?.as_int().map(Some).ok_or(without),
                    None => Ok(None),
                };
                let (start, end) = (bound(start)?, bound(end)?);
                let value = slice(&of, start, end).ok_or(without)?;
                self.counted(value)
            }
            Expr::Range { .. } => {
                let (start, end, inclusive) = self.ends(e)?;
                let count = i128::from(end) - i128::from(start) + i128::from(inclusive);
                let count = usize::try_from(count.max(0)).ok();
                let count = count.filter(|count| count <= self.room);
                let count = count.ok_or(NoLiteral::TooLarge)?;
                *self.room -= count;
                let items = (start..=end).take(count);
                Ok(Value::array(items.map(Value::Int).collect()))
            }
            Expr::Ident(_) | Expr::Call { .. } | Expr::Lambda { .. } | Expr::Block { .. } => {
                Err(NoLiteral::Computed(e))
            }
        }
    }

    /// The two ends of the range `e`, and whether it holds the second.
    fn ends(&mut self, e: &'e Expr) -> Result<(i64, i64, bool), NoLiteral<'e>> {
        let without = NoLiteral::WithoutValue(e);
        let Expr::Range {
            start,
            end,
            inclusive,
        } = e.literal()
        else {
            return Err(without);
        };
        let (start, end) = (self.value(start)?.as_int(), self.value(end)?.as_int());
        let (Some(start), Some(end)) = (start, end) else {
            return Err(without);
        };
        Ok((start, end, *inclusive))
    }

    /// `value`, once the bytes of a text are taken from the room.
    fn counted(&mut self, value: Value) -> Result<Value, NoLiteral<'e>> {
        if let Value::Str(text) = &value {
            let left = self.room.checked_sub(text.len() / BYTES);
            *self.room = left.ok_or(NoLiteral::TooLarge)?;
        }
        Ok(value)
    }

    /// The value of `e`, or `None` where it has none and what reads it goes on
    /// without.
    fn perhaps(&mut self, e: &'e Expr) -> Result<Option<Value>, NoLiteral<'e>> {
        match self.value(e) {
            Ok(value) => Ok(Some(value)),
            Err(NoLiteral::WithoutValue(_)) => Ok(None),
            Err(other) => Err(other),
        }
    }

    /// Whether `e`, a side of an `and`, an `or` or a `xor`, holds.
    fn holds(&mut self, e: &'e Expr) -> Result<bool, NoLiteral<'e>> {
        let value = self.perhaps(e)?;
        Ok(value.and_then(|value| value.as_bool()).unwrap_or(false))
    }
}

/// `left op right`, for an operator that takes two values.
fn binary(op: BinOp, left: &Value, right: &Value) -> Option<Value> {
    let holds = match op {
        BinOp::Eq => left.vpl_eq(right),
        BinOp::NotEq => !left.vpl_eq(right),
        BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => {
            let order = order(left, right)?;
            match op {
                BinOp::Lt => order.is_lt(),
                BinOp::Le => order.is_le(),
                BinOp::Gt => order.is_gt(),
                _ => order.is_ge(),
            }
        }
        BinOp::In => is_in(left, right)?,
        BinOp::NotIn => !is_in(left, right)?,
        _ => return arith::binary(op, left, right),
    };
    Some(Value::Bool(holds))
}

/// How two values of one kind are ordered: two numbers, two texts, two
/// durations or two times.
fn order(left: &Value, right: &Value) -> Option<std::cmp::Ordering> {
    match (left, right) {
        (Value::Int(a), Value::Int(b)) => Some(a.cmp(b)),
        (Value::Int(_) | Value::Float(_), Value::Int(_) | Value::Float(_)) => {
            left.as_float()?.partial_cmp(&right.as_float()?)
        }
        (Value::Str(a), Value::Str(b)) => Some(a.cmp(b)),
        (Value::Duration(a), Value::Duration(b)) => Some(a.cmp(b)),
        (Value::Timestamp(a), Value::Timestamp(b)) => Some(a.cmp(b)),
        _ => None,
    }
}

/// Whether `value` is in `whole`: an element of a list, a key of a map, a part
/// of a text.
fn is_in(value: &Value, whole: &Value) -> Option<bool> {
    match (value, whole) {
        (value, Value::Array(items)) => Some(items.iter().any(|item| item.vpl_eq(value))),
        (Value::Str(key), Value::Map(entries)) => Some(entries.contains_key(&**key)),
        (Value::Str(part), Value::Str(text)) => Some(text.contains(&**part)),
        _ => None,
    }
}

/// `of[index]`: an element of a list, a character of a text, the value of a
/// key.
fn element(of: &Value, index: &Value) -> Option<Value> {
    match of {
        Value::Array(items) => items.get(position(index, items.len())?).cloned(),
        Value::Map(entries) => entries.get(index.as_str()?).cloned(),
        Value::Str(text) => character(text, index).map(Value::Str),
        _ => None,
    }
}

/// The character of `text` at `index`.
fn character(text: &str, index: &Value) -> Option<Arc<str>> {
    let at = position(index, text.chars().count())?;
    let character = text.chars().nth(at)?;
    Some((*character.encode_utf8(&mut [0; 4])).into())
}

/// The place of `index` among `len`: from the start for 0 and up, from the end
/// below 0.
fn position(index: &Value, len: usize) -> Option<usize> {
    let at = index.as_exact_int()?;
    let from_start = if at < 0 {
        at.checked_add(i64::try_from(len).ok()?)?
    } else {
        at
    };
    usize::try_from(from_start).ok().filter(|at| *at < len)
}

/// The entry of a literal that the path `e` reads, as it stands there:
/// `[80, 443][0]`, `LIMITS.high` in the map that the constant `LIMITS` holds,
/// `"abc"[0]`.
///
/// `None` where nothing is there, or a null, which is no value (the checker
/// refuses the path, E062), and for any other expression.
pub fn entry(e: &Expr) -> Option<Cow<'_, Expr>> {
    let (of, key) = match e {
        Expr::Member { expr, member } | Expr::OptionalMember { expr, member } => {
            (expr, Value::str(member))
        }
        // No range is made a list for a key.
        Expr::Index { expr, index } => (expr, value(index, &mut 0).ok()?),
        _ => return None,
    };
    size(of)?;
    let entry = match of.literal() {
        Expr::Str(text) => Cow::Owned(Expr::Str(character(text, &key)?)),
        _ => Cow::Borrowed(at(of, &key)?),
    };
    (!matches!(entry.literal(), Expr::Null)).then_some(entry)
}

/// What the literal `of`, a list or a map, holds at `key`, as it stands there: of
/// a key given twice, the last.
pub fn at<'e>(of: &'e Expr, key: &Value) -> Option<&'e Expr> {
    match of.literal() {
        Expr::Array(items) => items.get(position(key, items.len())?),
        Expr::Map(entries) => {
            let key = key.as_str()?;
            let place = match of {
                // A constant knows the place of each of its keys.
                Expr::Constant(constant) => match &constant.value {
                    Some(Value::Map(map)) if map.len() == entries.len() => map.get_index_of(key),
                    _ => entries.iter().rposition(|(name, _)| name == key),
                },
                _ => entries.iter().rposition(|(name, _)| name == key),
            };
            Some(&entries[place?].1)
        }
        _ => None,
    }
}

/// Whether the literals `a` and `b` are the same, each written out or named. What
/// one constant holds is not gone through.
pub fn is_same(a: &Expr, b: &Expr) -> bool {
    let (a, b) = (a.literal(), b.literal());
    let same = |(a, b): (&Expr, &Expr)| is_same(a, b);
    std::ptr::eq(a, b)
        || match (a, b) {
            (Expr::Array(a), Expr::Array(b)) => a.len() == b.len() && a.iter().zip(b).all(same),
            (Expr::Map(a), Expr::Map(b)) => {
                let mut entries = a.iter().zip(b);
                a.len() == b.len() && entries.all(|(a, b)| a.0 == b.0 && is_same(&a.1, &b.1))
            }
            (
                Expr::Range {
                    start,
                    end,
                    inclusive,
                },
                Expr::Range {
                    start: from,
                    end: to,
                    inclusive: with_the_last,
                },
            ) => inclusive == with_the_last && is_same(start, from) && is_same(end, to),
            (a, b) => a == b,
        }
}

/// `of[start:end]`: elements of a list, characters of a text. A bound below 0
/// counts from the end, and one past either end stops there.
fn slice(of: &Value, start: Option<i64>, end: Option<i64>) -> Option<Value> {
    let bounds = |len: usize| {
        let last = i64::try_from(len).unwrap_or(i64::MAX);
        let at = |bound: i64| {
            let from_start = if bound < 0 {
                bound.saturating_add(last)
            } else {
                bound
            };
            usize::try_from(from_start.clamp(0, last)).unwrap_or(len)
        };
        let start = start.map_or(0, at);
        (start, end.map_or(len, at).max(start))
    };
    match of {
        Value::Array(items) => {
            let (start, end) = bounds(items.len());
            Some(Value::array(items[start..end].to_vec()))
        }
        Value::Str(text) => {
            let (start, end) = bounds(text.chars().count());
            let piece: String = text.chars().skip(start).take(end - start).collect();
            Some(Value::Str(piece.into()))
        }
        _ => None,
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    /// What a constant holds is itself, whatever it is, and is not gone through. Two
    /// lists, two maps or two ranges are the same where all that they hold is.
    #[test]
    fn a_constant_is_itself() {
        let constant = |e| Expr::Constant(Arc::new(Constant::new(e).unwrap()));
        let map = |last: Expr, inclusive| {
            let range = Expr::Range {
                start: Box::new(Expr::Int(8)),
                end: Box::new(last),
                inclusive,
            };
            Expr::Map(vec![("hours".into(), Expr::Array(vec![range]))])
        };
        // No number is equal to this one.
        let list = || Expr::Array(vec![Expr::Float(f64::NAN)]);
        let named = constant(list());
        assert!(is_same(&named, &named.clone()));
        assert!(!is_same(&named, &list()) && !is_same(&named, &constant(list())));

        let hours = map(Expr::Int(18), false);
        let named = constant(hours.clone());
        assert!(is_same(&named, &hours) && is_same(&hours, &constant(hours.clone())));
        for other in [
            map(Expr::Int(18), true),
            map(Expr::Int(17), false),
            Expr::Map(Vec::new()),
            Expr::Int(18),
        ] {
            assert!(!is_same(&named, &other), "{other:?}");
        }
    }
}
