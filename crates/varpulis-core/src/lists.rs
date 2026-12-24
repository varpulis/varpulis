//! What an index, a slice, `in` and `contains` find in a list, a map or a
//! text: one rule, for the evaluator and for the value of a constant.
//!
//! Each of them asks `pay` for the bytes of the texts it goes through before it
//! reads them, and stops where that gives `None`. The evaluator pays there; a
//! constant has nothing to pay ([`free`]).

use crate::Value;

/// For a caller that pays for nothing.
#[inline]
pub const fn free(_bytes: usize) -> Option<()> {
    Some(())
}

/// The place that `at` names among `len`: from the start for 0 and up, from the
/// end below 0 (`-1` is the last). `None` outside, for `at >= len` and
/// `at < -len`.
#[inline]
pub fn position(at: i64, len: usize) -> Option<usize> {
    let len = i64::try_from(len).ok()?;
    let at = if at < 0 { at.checked_add(len)? } else { at };
    if (0..len).contains(&at) {
        usize::try_from(at).ok()
    } else {
        None
    }
}

/// The places that a slice `[start:end]` takes among `len`, from the first up to
/// the second, which is left out.
///
/// A bound below 0 counts from the end, as an index does, and one past either
/// end stops there; a bound not written is the start or the end. A start at or
/// past the end takes none.
#[inline]
pub fn slice_bounds(start: Option<i64>, end: Option<i64>, len: usize) -> (usize, usize) {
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
    let end = end.map_or(len, at);
    (start, end.max(start))
}

/// The characters of `text` from the `start`-th up to the `end`-th, which is
/// left out: `start <= end <= ` how many it has.
pub fn characters(text: &str, start: usize, end: usize) -> &str {
    let mut offsets = text
        .char_indices()
        .map(|(at, _)| at)
        .chain(std::iter::once(text.len()));
    let from = offsets.nth(start).unwrap_or(text.len());
    let to = if end > start {
        offsets.nth(end - start - 1).unwrap_or(text.len())
    } else {
        from
    };
    &text[from..to]
}

/// The character of `text` at `at`, by the rule of [`position`]. The characters
/// are counted for a place from the end alone.
#[inline]
pub fn character(text: &str, at: i64) -> Option<char> {
    let at = match usize::try_from(at) {
        Ok(at) => at,
        Err(_) => position(at, text.chars().count())?,
    };
    text.chars().nth(at)
}

/// What an index finds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Element<'v> {
    /// An element of a list, or what a map holds under the key.
    Held(&'v Value),
    /// A character of a text.
    Character(char),
}

/// `of[index]`.
#[inline]
pub fn element<'v>(
    of: &'v Value,
    index: &Value,
    pay: impl Fn(usize) -> Option<()>,
) -> Option<Element<'v>> {
    match (of, index) {
        (Value::Array(items), index) => {
            let at = position(index.as_exact_int()?, items.len())?;
            Some(Element::Held(&items[at]))
        }
        (Value::Map(entries), Value::Str(key)) => {
            pay(key.len())?;
            entries.get(&**key).map(Element::Held)
        }
        (Value::Str(text), index) => {
            let at = index.as_exact_int()?;
            pay(text.len())?;
            character(text, at).map(Element::Character)
        }
        _ => None,
    }
}

/// What a slice takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Slice<'v> {
    Items(&'v [Value]),
    Text(&'v str),
}

/// `of[start:end]`, by the rule of [`slice_bounds`]: elements of a list, or
/// characters of a text.
#[inline]
pub fn slice(
    of: &Value,
    start: Option<i64>,
    end: Option<i64>,
    pay: impl Fn(usize) -> Option<()>,
) -> Option<Slice<'_>> {
    match of {
        Value::Array(items) => {
            let (from, to) = slice_bounds(start, end, items.len());
            Some(Slice::Items(&items[from..to]))
        }
        Value::Str(text) => {
            pay(text.len())?;
            let (from, to) = slice_bounds(start, end, text.chars().count());
            Some(Slice::Text(characters(text, from, to)))
        }
        _ => None,
    }
}

/// `value in whole`, `contains(whole, value)`: whether it is an element of a
/// list, a key of a map or a part of a text. `None` for any other two.
///
/// `equal` compares an element of the list with `value`, and ends the search
/// where it gives `None`.
#[inline]
pub fn is_in(
    value: &Value,
    whole: &Value,
    equal: impl Fn(&Value, &Value) -> Option<bool>,
    pay: impl Fn(usize) -> Option<()>,
) -> Option<bool> {
    match (value, whole) {
        (value, Value::Array(items)) => {
            for item in items.iter() {
                if equal(item, value)? {
                    return Some(true);
                }
            }
            Some(false)
        }
        (Value::Str(key), Value::Map(entries)) => {
            pay(key.len())?;
            Some(entries.contains_key(&**key))
        }
        (Value::Str(part), Value::Str(text)) => {
            pay(text.len().saturating_add(part.len()))?;
            Some(text.contains(&**part))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_place_is_within_the_list() {
        for (at, place) in [
            (0, Some(0)),
            (2, Some(2)),
            (3, None),
            (-1, Some(2)),
            (-3, Some(0)),
            (-4, None),
            (i64::MAX, None),
            (i64::MIN, None),
        ] {
            assert_eq!(position(at, 3), place, "{at}");
        }
        assert_eq!(position(0, 0), None);
        assert_eq!(position(-1, 0), None);
    }

    #[test]
    fn a_slice_stops_at_the_ends() {
        let bounds = |start, end| slice_bounds(start, end, 5);
        assert_eq!(bounds(None, None), (0, 5));
        assert_eq!(bounds(Some(1), Some(3)), (1, 3));
        assert_eq!(bounds(Some(-2), None), (3, 5));
        assert_eq!(bounds(None, Some(-2)), (0, 3));
        assert_eq!(bounds(Some(2), Some(99)), (2, 5));
        assert_eq!(bounds(Some(-99), Some(2)), (0, 2));
        // None is taken, and the first is not past the second.
        assert_eq!(bounds(Some(4), Some(2)), (4, 4));
        assert_eq!(bounds(Some(i64::MIN), Some(i64::MAX)), (0, 5));
    }

    #[test]
    fn a_text_is_read_by_its_characters() {
        let text = "héllo wörld";
        assert_eq!(characters(text, 0, 2), "hé");
        assert_eq!(characters(text, 1, 1), "");
        assert_eq!(characters(text, 6, 11), "wörld");
        assert_eq!(characters(text, 11, 11), "");
        assert_eq!(characters(text, 0, 11), text);
        assert_eq!(character(text, 1), Some('é'));
        assert_eq!(character(text, -4), Some('ö'));
        assert_eq!(character(text, 11), None);
        assert_eq!(character(text, -12), None);
    }

    /// What is paid for is paid before it is read: nothing is found without.
    #[test]
    fn a_text_is_paid_for_before_it_is_read() {
        let (text, key) = (Value::str("abc"), Value::str("b"));
        let map = Value::map(std::iter::once(("b".into(), Value::Int(1))).collect());
        let equal = |a: &Value, b: &Value| Some(a.vpl_eq(b));
        let at_most = |most| move |bytes| (bytes <= most).then_some(());
        assert_eq!(is_in(&key, &text, equal, at_most(4)), Some(true));
        assert_eq!(is_in(&key, &text, equal, at_most(3)), None);
        assert_eq!(is_in(&key, &map, equal, at_most(1)), Some(true));
        assert_eq!(is_in(&key, &map, equal, at_most(0)), None);
        assert_eq!(slice(&text, Some(1), None, at_most(2)), None);
        assert_eq!(slice(&text, Some(1), None, free), Some(Slice::Text("bc")));
        assert_eq!(element(&text, &Value::Int(1), at_most(2)), None);
        let first = element(&text, &Value::Int(1), free);
        assert_eq!(first, Some(Element::Character('b')));
        assert_eq!(element(&map, &key, at_most(0)), None);
        assert_eq!(
            element(&map, &key, free),
            Some(Element::Held(&Value::Int(1)))
        );
    }
}
