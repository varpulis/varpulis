//! A step of a match, as an expression reads it.
//!
//! The match of a sequence holds the events its steps took
//! ([`varpulis_core::parts`]), and every form that reads them is here but
//! `b.x`, the last event's field ([`Event::member`]): one event as a map, all
//! of them as a list, and the aggregates over them. Each is computed when it
//! is read, and paid for as any value an evaluation builds; a match costs
//! nothing for what the program does not read of it.

use std::sync::LazyLock;

use varpulis_core::ast::Arg;
use varpulis_core::event::TYPE_KEY;
use varpulis_core::parts::Part;
use varpulis_core::validate::builtins::OVER_A_STEP;
use varpulis_core::validate::match_conditions::{AS_IN_THE_FIELD, DURATION_SINCE, FIRST_READ};

use super::*;

/// The names every map of an event has ([`map`]), shared by all of them.
static TIME_AND_TYPE: LazyLock<[Arc<str>; 2]> =
    LazyLock::new(|| ["timestamp".into(), TYPE_KEY.into()]);

/// The step of the match `event` that `expr` names ([`in_a_match`]), and how
/// many events it took. A source of a join is no step.
fn step<'e>(
    expr: &Expr,
    event: &'e Event,
    ctx: &'e SequenceContext,
    bindings: &FxHashMap<String, Value>,
) -> Option<(&'e Part, usize)> {
    let (of, name) = in_a_match(expr, event, ctx, bindings)?;
    of.step(name)
}

/// The match in which `expr` names a step or a source, and the name: `b`, or
/// `s.b` by the alias of the stream's source, of the match `event`. `None` when
/// it is no name, when the program binds the name (a parameter, a variable),
/// which comes first, and when the name is an alias of the pattern whose
/// condition is read: `event` is then judged for it, not yet a match of it.
///
/// `m.b`, which the load writes as an event ([`is_alone`]), is the `b` of the
/// match that `m` is ([`alone`]).
fn in_a_match<'e, 'n>(
    expr: &'n Expr,
    event: &'e Event,
    ctx: &'e SequenceContext,
    bindings: &FxHashMap<String, Value>,
) -> Option<(&'e Event, &'n str)> {
    let named = is_alone(expr);
    if let Some((of, name)) = named.and_then(two_names) {
        pay_walk(name.len())?;
        return Some((alone(of, event, ctx)?, name));
    }
    // `m.b["x"]` is written so, by the alias `m` of the source.
    let expr = named.unwrap_or(expr);
    if event.parts().is_empty() {
        return None;
    }
    let by_the_alias = read_by_the_alias(expr, ctx, bindings);
    let name = match (by_the_alias, expr) {
        (Some(name), _) => name,
        (None, Expr::Ident(name)) => name,
        _ => return None,
    };
    pay_walk(name.len())?;
    let is_another =
        || bindings.contains_key(name) || ctx.get(name).is_some() || ctx.is_alias(name);
    if by_the_alias.is_none() && is_another() {
        return None;
    }
    Some((event, name))
}

/// The two names of `m.b`: what is before the dot, and what is after it.
fn two_names(e: &Expr) -> Option<(&Expr, &str)> {
    match e {
        Expr::Member { expr, member } | Expr::OptionalMember { expr, member } => {
            Some((expr, member))
        }
        _ => None,
    }
}

/// How many events the step took that `object` names by two names, `m.b.LEN`.
/// `None` for a name alone, `o`, whose `LEN` is a field of its event.
#[allow(clippy::option_option)] // two names or not, and the count if any
pub(super) fn count_by_two_names(
    object: &Expr,
    event: &Event,
    ctx: &SequenceContext,
    bindings: &FxHashMap<String, Value>,
) -> Option<Option<Value>> {
    two_names(is_alone(object)?)?;
    let step = step(object, event, ctx, bindings);
    Some(step.map(|(_, count)| Value::Int(count as i64)))
}

/// The event that `named`, a name alone, is ([`alone`]), as a map ([`map`]).
pub(super) fn whole(named: &Expr, event: &Event, ctx: &SequenceContext) -> Option<Value> {
    pay_steps(1)?;
    map(alone(named, event, ctx)?, MAX_VALUE_DEPTH - 1)
}

/// The name in `e`, where `e` is the event of a name alone: `o` in `o.`, as the
/// load writes it.
pub(super) fn is_alone(e: &Expr) -> Option<&Expr> {
    match e {
        Expr::Member { expr, member } if member.is_empty() => Some(expr),
        _ => None,
    }
}

/// The name `B` by which `named`, a name alone, is the event at hand, which has
/// another type: `.B`, as the load writes it.
pub(super) fn at_hand_by(named: &Expr) -> Option<&str> {
    match named {
        Expr::Member { expr, member } if matches!(&**expr, Expr::Ident(of) if of.is_empty()) => {
            Some(member)
        }
        _ => None,
    }
}

/// The event that `named`, a name alone, is: in this order, the event at hand by
/// the alias of the stream's source, the one a run holds under an alias of the
/// pattern, and what the event at hand has under the name ([`Event::named`]).
/// `m.b` is what the match that `m` is has under the name `b`.
pub(super) fn alone<'e>(
    named: &Expr,
    event: &'e Event,
    ctx: &'e SequenceContext,
) -> Option<&'e Event> {
    match named {
        Expr::Ident(name) => {
            pay_walk(name.len())?;
            if ctx.names_the_event(name) {
                return Some(event);
            }
            let held = ctx.get(name);
            if held.is_some() || ctx.is_alias(name) {
                return held;
            }
            event.named(name)
        }
        Expr::Member { expr, member } | Expr::OptionalMember { expr, member } => {
            pay_walk(member.len())?;
            alone(expr, event, ctx)?.named(member)
        }
        _ => None,
    }
}

/// The event that `expr` names whole: `first(b)`, `last(b)` or `b[i]`.
/// `None` when it names none of a step; `Some(None)` when the step took no
/// such event.
#[allow(clippy::option_option)] // an event of a step or not, and which if any
pub(super) fn event_of<'e>(
    expr: &Expr,
    event: &'e Event,
    ctx: &'e SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
    bindings: &FxHashMap<String, Value>,
) -> Option<Option<&'e Event>> {
    let taken = match expr {
        Expr::Index { expr, index } => {
            let (part, count) = step(expr, event, ctx, bindings)?;
            let index = eval_ref(index, event, ctx, functions, bindings);
            // `m.o[key]` reads a field of the event `m.o`.
            if is_alone(expr).is_some() && matches!(index.as_deref(), Some(Value::Str(_))) {
                return None;
            }
            index.and_then(|index| part.all()?.get(position(index.as_exact_int()?, count)?))
        }
        Expr::Call { func, args } => {
            let (Expr::Ident(name), [Arg::Positional(arg) | Arg::Named(_, arg)]) =
                (func.as_ref(), args.as_slice())
            else {
                return None;
            };
            match name.as_str() {
                "first" => step(arg, event, ctx, bindings)?.0.first(),
                "last" => step(arg, event, ctx, bindings)?.0.last(),
                _ => return None,
            }
        }
        _ => return None,
    };
    Some(taken.map(|event| &**event))
}

/// Whether the call `name(b.x)` reads every event of the step `b`.
pub(crate) fn reads_every_event(name: &str) -> bool {
    matches!(name, "sum" | "avg" | "min" | "max") || OVER_A_STEP.contains(&name)
}

/// What a call gives over a step: `count(b)`, `collect(b)`, or an aggregate
/// over a field of its events, `sum(b.x)` ([`event_of`] has `first(b)` and
/// `last(b)`). `None` for a call over no step, which is that of the
/// function on the values of its arguments.
///
/// With a second argument, `min(b.x, 100)` is the least of two values.
#[allow(clippy::option_option)] // a call over a step or not, and its value if any
pub(super) fn call(
    name: &str,
    args: &[Arg],
    event: &Event,
    ctx: &SequenceContext,
    functions: &FxHashMap<String, UserFunction>,
    bindings: &FxHashMap<String, Value>,
) -> Option<Option<Value>> {
    if name == DURATION_SINCE {
        return Some(since(args, event, ctx));
    }
    if name == FIRST_READ {
        let read = |(Arg::Positional(arg) | Arg::Named(_, arg)): &Arg| {
            eval_inner(arg, event, ctx, functions, bindings)
        };
        return Some(args.iter().find_map(read));
    }
    if name == AS_IN_THE_FIELD {
        let [Arg::Positional(Expr::Str(of)), Arg::Positional(Expr::Str(field)), Arg::Positional(read)] =
            args
        else {
            return Some(None);
        };
        let value = eval_inner(read, event, ctx, functions, bindings);
        return Some(value.and_then(|value| as_in_the_field(value, of, field)));
    }
    let (Arg::Positional(of) | Arg::Named(_, of), rest) = args.split_first()?;
    if !rest.is_empty() && !matches!(name, "percentile" | "ema") {
        return None;
    }
    let (of, field) = match of {
        Expr::Member { expr, member } | Expr::OptionalMember { expr, member }
            if !member.is_empty() && read_by_the_alias(of, ctx, bindings).is_none() =>
        {
            (expr.as_ref(), Some(member.as_str()))
        }
        _ => (of, None),
    };
    let Some((part, count)) = step(of, event, ctx, bindings) else {
        // The event of a source of a join is one, as that of a step may be.
        let field = field.filter(|_| matches!(name, "sum" | "avg" | "min" | "max"))?;
        let (of, source) = in_a_match(of, event, ctx, bindings)?;
        let one = of.part(source)?.last()?;
        return over_events(name, std::slice::from_ref(one), field, rest);
    };
    let Some(field) = field else {
        return match name {
            "count" => Some(Some(Value::Int(count as i64))),
            "collect" => Some(part.all().and_then(maps)),
            _ => None,
        };
    };
    if !reads_every_event(name) {
        return None;
    }
    match part.all() {
        Some(events) => over_events(name, events, field, rest),
        None => Some(None),
    }
}

/// What the function `name` gives over the `field` of `events`, with the
/// arguments `rest` after it. `None` when it is the function's on the value of
/// the field ([`of_numbers`]).
#[allow(clippy::option_option)] // as `call`
fn over_events(
    name: &str,
    events: &[SharedEvent],
    field: &str,
    rest: &[Arg],
) -> Option<Option<Value>> {
    // A step for each event, and for each 256 bytes of the name looked up
    // in it.
    if pay_steps(
        (events.len() as u64).saturating_mul(1u64.saturating_add((field.len() / WALK) as u64)),
    )
    .is_none()
    {
        return Some(None);
    }
    match name {
        "collect" => Some(collect(events, field)),
        "sum" | "avg" | "min" | "max" | "distinct_count"
            if field == "timestamp" && events.iter().any(|event| event.time_unreadable()) =>
        {
            Some(None)
        }
        "sum" | "avg" | "min" | "max" => of_numbers(name, events, field),
        "distinct_count" => Some(
            over_a_window("count_distinct", events, field, rest)
                // No event has the field.
                .filter(|count| !matches!(count, Value::Int(0))),
        ),
        _ => Some(over_a_window(name, events, field, rest)),
    }
}

/// How long after the event that starts the run, whose time is the argument, the
/// event at hand comes, in milliseconds: the `match_duration_ms` of the match
/// that it would complete ([`DURATION_SINCE`]).
fn since(args: &[Arg], event: &Event, ctx: &SequenceContext) -> Option<Value> {
    let start = match args {
        [Arg::Positional(Expr::Member { expr, .. })] => match &**expr {
            Expr::Ident(alias) => ctx.get(alias)?,
            _ => return None,
        },
        _ => event,
    };
    let readable = !start.time_unreadable() && !event.time_unreadable();
    readable.then(|| Value::Int((event.timestamp - start.timestamp).num_milliseconds()))
}

/// `event` as a value: a map of its fields, its time under `timestamp`, in
/// epoch milliseconds, and its type under `event_type`, as the two names
/// read on the event itself. It has no `timestamp` when it has no usable
/// time, and a field named `event_type` comes before the type.
///
/// A field holds at most `levels` lists and maps, one in another, so that
/// the value nests no deeper than any other of the engine
/// ([`MAX_VALUE_DEPTH`]). One that holds more is left out, and counted in
/// [`values_left_out`].
pub(super) fn map(event: &Event, levels: usize) -> Option<Value> {
    let [time, ty] = &*TIME_AND_TYPE;
    pay_entries(&event.data, 2)?;
    let mut map = IndexMap::with_capacity_and_hasher(event.data.len() + 2, FxBuildHasher);
    let at = event.time_millis().map(Value::Int);
    for (name, value) in &event.data {
        let value = if name == time {
            at.clone()
        } else if varpulis_core::event_time::is_reserved(name) {
            None
        } else if nests_at_most(value, levels)? {
            Some(value.clone())
        } else {
            count_left_out(1);
            None
        };
        if let Some(value) = value {
            map.insert(Arc::clone(name), value);
        }
    }
    if let Some(at) = at {
        map.insert(Arc::clone(time), at);
    }
    if event.get(ty).is_none() {
        map.insert(Arc::clone(ty), super::read(event, ty)?.into_owned());
    }
    Some(Value::map(map))
}

/// `collect(b)`: a map of each event ([`map`]).
fn maps(events: &[SharedEvent]) -> Option<Value> {
    pay_steps(events.len() as u64)?;
    pay_list(events.len())?;
    let maps = events
        .iter()
        .map(|event| map(event, MAX_VALUE_DEPTH - 2))
        .collect::<Option<Vec<Value>>>()?;
    Some(Value::array(maps))
}

/// `collect(b.x)`: what each event answers for `field`. One without a value
/// is left out, as is one whose value nests too deep for the list, and
/// counted in [`values_left_out`].
fn collect(events: &[SharedEvent], field: &str) -> Option<Value> {
    pay_list(events.len())?;
    let mut values = Vec::with_capacity(events.len());
    for event in events {
        if let Some(value) = read(event, field) {
            if nests_at_most(&value, MAX_VALUE_DEPTH - 1)? {
                values.push(value.into_owned());
            }
        }
    }
    count_left_out((events.len() - values.len()) as u64);
    Some(Value::array(values))
}

/// `sum`, `avg`, `min` or `max` of the numbers of `field` over `events`. As
/// a window reads them, an event without the field, or with `null` there, is
/// passed over, and one where it holds anything else than a number is
/// skipped, and counted in [`values_left_out`].
///
/// `None` when no event has a number there: the call is then the function's
/// on the last event's value, a list of numbers maybe.
#[allow(clippy::option_option)] // numbers or not, and their aggregate if any
fn of_numbers(name: &str, events: &[SharedEvent], field: &str) -> Option<Option<Value>> {
    let bytes = (events.len() as u64).saturating_mul(std::mem::size_of::<f64>() as u64);
    if pay_bytes(bytes.saturating_add(ALLOC)).is_none() {
        return Some(None);
    }
    let mut skipped = 0;
    let mut numbers = Vec::with_capacity(events.len());
    for event in events {
        match read(event, field).as_deref() {
            None | Some(Value::Null) => {}
            Some(value) => match value.as_float().filter(|number| !number.is_nan()) {
                Some(number) => numbers.push(number),
                None => skipped += 1,
            },
        }
    }
    if numbers.is_empty() {
        return None;
    }
    count_left_out(skipped);
    let count = numbers.len() as f64;
    Some(finite(match name {
        "sum" => numbers.iter().sum(),
        "avg" => numbers.iter().sum::<f64>() / count,
        "min" => numbers.into_iter().fold(f64::INFINITY, simd::least),
        _ => numbers.into_iter().fold(f64::NEG_INFINITY, simd::greatest),
    }))
}

/// The scratch a window's aggregate takes for each event, at most: a
/// reference to it (8 bytes), and its number in a list that doubles as it
/// grows (16), or its hash in a table of up to 2.3 places of 9 bytes each,
/// which holds the old table while it grows (31).
const AGGREGATE_SCRATCH: u64 = 48;

/// `stddev(b.x)`, `percentile(b.x, 0.9)` and the others that take no list:
/// over `events`, what a window computes for `stddev(x)` over its own.
fn over_a_window(name: &str, events: &[SharedEvent], field: &str, rest: &[Arg]) -> Option<Value> {
    let n = events.len() as u64;
    // A step for each node of the other arguments, which the aggregate is
    // built from.
    let mut names = Vec::new();
    let nodes = rest
        .iter()
        .map(|(Arg::Positional(e) | Arg::Named(_, e))| e.read_names(&mut names))
        .fold(0, usize::saturating_add);
    pay_steps(nodes as u64)?;
    // A percentile sorts the numbers: a step for each on each of the
    // log2(n) levels a sort goes through.
    if matches!(name, "median" | "p50" | "p95" | "p99" | "percentile") {
        pay_steps(n.saturating_mul(u64::from(n.max(1).ilog2())))?;
    }
    // The aggregate's scratch, at most: a list of the events, and their
    // numbers or a table of their hashes.
    pay_bytes(
        n.saturating_mul(AGGREGATE_SCRATCH)
            .saturating_add(3 * ALLOC),
    )?;
    let call = Expr::Call {
        func: Box::new(Expr::Ident(name.to_string())),
        args: std::iter::once(Arg::Positional(Expr::Ident(field.to_string())))
            .chain(rest.iter().cloned())
            .collect(),
    };
    let (aggregate, field) = crate::engine::compiler::compile_agg_expr(&call)?;
    // No value ([`crate::aggregation::NO_VALUE`]) and a result past the
    // floats are not finite: the call has none, as a window leaves them out.
    match aggregate.apply_shared(events, field.as_deref()) {
        Value::Float(f) if !f.is_finite() => None,
        value => Some(value),
    }
}

#[cfg(test)]
mod tests {
    use varpulis_core::ast::{Stmt, StreamOp};
    use varpulis_core::event_time::{stamp, EventTime};

    use super::*;

    /// What `expr` gives on `event`, and how many values it left out.
    fn read(expr: &str, event: &Event) -> (Option<Value>, u64) {
        let program = format!("stream S = X\n    .where({expr})\n");
        let program = varpulis_parser::parse(&program).expect("parses");
        let Stmt::StreamDecl { ops, .. } = &program.statements[0].node else {
            panic!("a stream");
        };
        let [StreamOp::Where(expr)] = ops.as_slice() else {
            panic!("one operator");
        };
        let before = values_left_out();
        let value = eval_expr_with_functions(
            expr,
            event,
            SequenceContext::empty(),
            &FxHashMap::default(),
            &FxHashMap::default(),
        );
        (value, values_left_out() - before)
    }

    /// The match whose step `b` took `events`, all of them held.
    fn of_b(events: impl IntoIterator<Item = Event>) -> Event {
        let mut b = Part::step("b".into());
        for event in events {
            b.take(Arc::new(event), true);
        }
        Event::new("M").made_of(vec![b])
    }

    fn nested(levels: usize) -> Value {
        (0..levels).fold(Value::Int(7), |inner, _| Value::array(vec![inner]))
    }

    /// A value nests at most [`MAX_VALUE_DEPTH`] levels, a map of an event
    /// and the list it is in among them. A field with no room there is left
    /// out, and counted; read of the event itself, it is there whole.
    #[test]
    fn a_field_is_given_as_deep_as_its_place_has_room() {
        let matched = |levels: usize| of_b([Event::new("B").with_field("x", nested(levels))]);
        let entry = |value: Option<Value>| match value {
            Some(Value::Map(map)) => map.get("x").cloned(),
            other => panic!("{other:?}"),
        };
        for (expr, room) in [("first(b)", 63), ("last(b)", 63), ("b[0]", 63)] {
            let (value, left) = read(expr, &matched(room));
            assert_eq!((entry(value), left), (Some(nested(room)), 0), "{expr}");
            let (value, left) = read(expr, &matched(room + 1));
            assert_eq!((entry(value), left), (None, 1), "{expr}");
        }
        let (value, left) = read("collect(b)[0]", &matched(62));
        assert_eq!((entry(value), left), (Some(nested(62)), 0));
        let (value, left) = read("collect(b)[0]", &matched(63));
        assert_eq!((entry(value), left), (None, 1));
        let list = |value| Some(Value::array(vec![value]));
        assert_eq!(read("collect(b.x)", &matched(63)), (list(nested(63)), 0));
        assert_eq!(
            read("collect(b.x)", &matched(64)),
            (Some(Value::array(vec![])), 1)
        );
        for expr in ["b.x", "first(b).x", "last(b).x", "b[0].x"] {
            assert_eq!(read(expr, &matched(64)), (Some(nested(64)), 0), "{expr}");
        }
    }

    /// An event given whole has its time and its type, as the names
    /// `timestamp` and `event_type` read on it: a field of the first name
    /// gives way to the time, one of the second comes before the type.
    #[test]
    fn an_event_given_whole_has_its_time_and_its_type() {
        let at = |ms| chrono::DateTime::from_timestamp_millis(ms).expect("a time");
        let entries = |event: Event| match read("first(b)", &of_b([event])) {
            (Some(Value::Map(map)), 0) => map
                .iter()
                .map(|(name, value)| format!("{name}={value}"))
                .collect::<Vec<_>>()
                .join(" "),
            other => panic!("{other:?}"),
        };
        let event = || Event::new_at("B", at(5)).with_field("v", 1i64);
        assert_eq!(entries(event()), r#"v=1 timestamp=5 event_type="B""#);
        assert_eq!(
            entries(
                Event::new_at("B", at(5))
                    .with_field("timestamp", nested(70))
                    .with_field("event_type", 7i64)
                    .with_field("v", 1i64)
            ),
            "timestamp=5 event_type=7 v=1"
        );
        let mut unread = event().with_field("timestamp", "soon");
        stamp(&mut unread, EventTime::Unreadable);
        assert_eq!(entries(unread), r#"v=1 event_type="B""#);
    }

    /// A step that took nothing has a count, and nothing else to give; one
    /// of which the match holds the ends has no list.
    #[test]
    fn what_a_step_does_not_hold_has_no_value() {
        let none = of_b([]);
        let v = |v: i64| Event::new("B").with_field("v", v);
        let mut ends = Part::step("b".into());
        for event in (0..5).map(v) {
            ends.take(Arc::new(event), false);
        }
        let ends = Event::new("M").made_of(vec![ends]);
        for (expr, empty, held) in [
            ("count(b)", Some(0), Some(5)),
            ("b.LEN", Some(0), Some(5)),
            ("b.v", None, Some(4)),
            ("first(b).v", None, Some(0)),
            ("last(b).v", None, Some(4)),
            ("b[0].v", None, None),
            ("sum(b.v)", None, None),
        ] {
            assert_eq!(read(expr, &none), (empty.map(Value::Int), 0), "{expr}");
            assert_eq!(read(expr, &ends), (held.map(Value::Int), 0), "{expr}");
        }
        for (expr, given) in [
            ("collect(b)", Some(Value::array(vec![]))),
            ("collect(b.v)", Some(Value::array(vec![]))),
            ("first(b)", None),
            ("last(b)", None),
        ] {
            assert_eq!(read(expr, &none), (given, 0), "{expr}");
        }
    }
}
