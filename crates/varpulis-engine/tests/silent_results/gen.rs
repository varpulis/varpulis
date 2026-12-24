//! Seeded random programs and events, inside what the documentation
//! defines.

use std::collections::BTreeMap;

use crate::model::{Agg, Emission, Ev, Ex, KEmit, Prog, Step, Val, Win, T0};
use crate::rng::Rng;

/// What the generator may write. Each `false` keeps the default run away
/// from a defect that is already reported, so the run stays green and a new
/// defect stands out; the test that sets it to `true` is `#[ignore]`d with
/// the reason, for the fix to un-ignore.
#[derive(Clone, Copy, Debug)]
pub struct Knobs {
    /// `s != 3`, an inequality between a string and a number, in place of
    /// the `k == "..."` the filters write otherwise.
    pub mismatched_inequality: bool,
    /// A `->` step whose filter reads a field of the event with `in [...]`.
    pub in_list_in_step: bool,
    /// Events that lack a field an expression reads.
    pub missing_fields: bool,
    /// A numeric field that arrives as an int in one event and as a float
    /// in the next.
    pub mixed_numbers: bool,
    /// Two events with the same timestamp.
    pub ties: bool,
    /// Rewritings (by their description in `metamorphic::styles`) left out.
    pub skip_styles: &'static [&'static str],
    /// `min(a, b)` / `max(a, b)` in the emit of a sequence.
    pub min_max_in_sequence_emit: bool,
    /// `e * 0`, with a literal zero.
    pub times_zero: bool,
    /// `A -> all B` with nothing after the closure.
    pub trailing_closure: bool,
    /// `A -> NOT B` at the end of a pattern, A and B of two types: the
    /// absence then waits for two clocks.
    pub absence_over_two_types: bool,
    /// `.window(size, sliding: slide)`, by time or by count.
    pub sliding: bool,
    /// `.window(duration)`, besides count windows.
    pub tumbling_time_windows: bool,
    /// `.subsets()` on a closure followed by a step.
    pub subsets: bool,
}

impl Default for Knobs {
    fn default() -> Self {
        Self {
            mismatched_inequality: false,
            in_list_in_step: false,
            missing_fields: true,
            mixed_numbers: true,
            ties: true,
            skip_styles: &[],
            min_max_in_sequence_emit: false,
            times_zero: true,
            trailing_closure: false,
            absence_over_two_types: false,
            sliding: true,
            tumbling_time_windows: true,
            subsets: true,
        }
    }
}

const KEYS: &[&str] = &["u", "v", "w"];
const WORDS: &[&str] = &["p", "q", "Pq", "r", "pp"];
const PARTS: &[&str] = &["p", "q", "P", "pp", "r"];
/// Never a multiple of a second, which every gap between events is: no
/// event falls exactly on a deadline, where the documentation does not say
/// which side it is on.
const SPANS: &[i64] = &[1500, 2500, 4500, 7500];

/// What an expression may read.
#[derive(Clone, Debug)]
pub struct Scope {
    /// Bare fields of the event being judged.
    pub bare: bool,
    /// Aliases bound before it.
    pub aliases: Vec<String>,
    /// Whether `in [...]` may be written here.
    pub in_list: bool,
    /// The emit of a sequence, which reads its aliases.
    pub named: bool,
}

fn num_lit(rng: &mut Rng) -> Ex {
    if rng.chance(60) {
        Ex::Lit(Val::Int(rng.range(-2, 8)))
    } else {
        Ex::Lit(Val::Float(rng.range(-2, 12) as f64 * 0.5))
    }
}

fn read(rng: &mut Rng, scope: &Scope, field: &str) -> Ex {
    let bare = scope.bare && (scope.aliases.is_empty() || rng.chance(60));
    if bare {
        Ex::Field(field.to_string())
    } else if scope.aliases.is_empty() {
        num_lit(rng)
    } else {
        Ex::Alias(rng.pick(&scope.aliases).clone(), field.to_string())
    }
}

fn readable(scope: &Scope) -> bool {
    scope.bare || !scope.aliases.is_empty()
}

pub fn gen_num(rng: &mut Rng, scope: &Scope, depth: u32, knobs: &Knobs) -> Ex {
    let roll = rng.below(100);
    if depth > 0 && roll < 30 {
        let op = *rng.pick(&["+", "-", "*"]);
        let mut sides = [
            gen_num(rng, scope, depth - 1, knobs),
            gen_num(rng, scope, depth - 1, knobs),
        ];
        if op == "*" && !knobs.times_zero {
            for side in &mut sides {
                if matches!(side, Ex::Lit(Val::Int(0))) {
                    *side = Ex::Lit(Val::Int(2));
                }
            }
        }
        let [l, r] = sides;
        return Ex::Arith(op, Box::new(l), Box::new(r));
    }
    if depth > 0 && roll < 36 {
        return Ex::Call("abs", vec![gen_num(rng, scope, depth - 1, knobs)]);
    }
    if depth > 0 && roll < 42 && (knobs.min_max_in_sequence_emit || !scope.named) {
        let f = *rng.pick(&["min", "max"]);
        return Ex::Call(
            f,
            vec![
                gen_num(rng, scope, depth - 1, knobs),
                gen_num(rng, scope, depth - 1, knobs),
            ],
        );
    }
    if !readable(scope) || roll < 60 {
        return num_lit(rng);
    }
    if roll < 66 {
        return Ex::Call("len", vec![read(rng, scope, "s")]);
    }
    if roll < 72 {
        let field = *rng.pick(&["x", "y"]);
        return Ex::Call("coalesce", vec![read(rng, scope, field), num_lit(rng)]);
    }
    let field = *rng.pick(&["x", "x", "y"]);
    read(rng, scope, field)
}

fn gen_str(rng: &mut Rng, scope: &Scope, depth: u32) -> Ex {
    let roll = rng.below(100);
    if !readable(scope) || roll < 15 {
        return Ex::Lit(Val::Str((*rng.pick(WORDS)).to_string()));
    }
    if depth > 0 && roll < 30 {
        let f = *rng.pick(&["lower", "upper"]);
        return Ex::Call(f, vec![gen_str(rng, scope, depth - 1)]);
    }
    if roll < 38 {
        return Ex::Call(
            "coalesce",
            vec![
                read(rng, scope, "s"),
                Ex::Lit(Val::Str((*rng.pick(WORDS)).to_string())),
            ],
        );
    }
    let field = *rng.pick(&["s", "s", "k"]);
    read(rng, scope, field)
}

pub fn gen_bool(rng: &mut Rng, scope: &Scope, depth: u32, knobs: &Knobs) -> Ex {
    let roll = rng.below(100);
    if depth > 0 && roll < 12 {
        return Ex::And(
            Box::new(gen_bool(rng, scope, depth - 1, knobs)),
            Box::new(gen_bool(rng, scope, depth - 1, knobs)),
        );
    }
    if depth > 0 && roll < 24 {
        return Ex::Or(
            Box::new(gen_bool(rng, scope, depth - 1, knobs)),
            Box::new(gen_bool(rng, scope, depth - 1, knobs)),
        );
    }
    if depth > 0 && roll < 34 {
        return Ex::Not(Box::new(gen_bool(rng, scope, depth - 1, knobs)));
    }
    if roll < 62 {
        let op = *rng.pick(&["==", "!=", "<", "<=", ">", ">="]);
        return Ex::Cmp(
            op,
            Box::new(gen_num(rng, scope, 1, knobs)),
            Box::new(gen_num(rng, scope, 1, knobs)),
        );
    }
    if roll < 78 {
        let op = *rng.pick(&["==", "!="]);
        return Ex::Cmp(
            op,
            Box::new(gen_str(rng, scope, 1)),
            Box::new(gen_str(rng, scope, 1)),
        );
    }
    if !readable(scope) {
        return Ex::Lit(Val::Bool(rng.chance(50)));
    }
    if roll < 82 {
        let op = *rng.pick(&["==", "!="]);
        return Ex::Cmp(
            op,
            Box::new(read(rng, scope, "b")),
            Box::new(Ex::Lit(Val::Bool(rng.chance(50)))),
        );
    }
    if roll < 90 {
        let f = *rng.pick(&["contains", "starts_with", "ends_with"]);
        return Ex::Call(
            f,
            vec![
                gen_str(rng, scope, 1),
                Ex::Lit(Val::Str((*rng.pick(PARTS)).to_string())),
            ],
        );
    }
    if roll < 94 {
        let field = *rng.pick(&["x", "y", "s", "b"]);
        return Ex::Call("is_null", vec![read(rng, scope, field)]);
    }
    if roll < 98 && scope.in_list {
        return if rng.chance(50) {
            let list = (0..rng.range(1, 3))
                .map(|_| Val::Int(rng.range(-2, 8)))
                .collect();
            Ex::In(Box::new(read(rng, scope, "x")), list, rng.chance(30))
        } else {
            let list = (0..rng.range(1, 3))
                .map(|_| Val::Str((*rng.pick(WORDS)).to_string()))
                .collect();
            Ex::In(Box::new(read(rng, scope, "s")), list, rng.chance(30))
        };
    }
    if knobs.mismatched_inequality {
        return Ex::Cmp(
            "!=",
            Box::new(read(rng, scope, "s")),
            Box::new(Ex::Lit(Val::Int(rng.range(0, 3)))),
        );
    }
    Ex::Cmp(
        "==",
        Box::new(read(rng, scope, "k")),
        Box::new(Ex::Lit(Val::Str((*rng.pick(KEYS)).to_string()))),
    )
}

/// What the events of a case carry.
#[derive(Clone, Debug, Default)]
pub struct Shape {
    /// Fields every event has.
    pub always: Vec<&'static str>,
    /// Fields whose numbers are always ints.
    pub ints_only: bool,
}

#[allow(clippy::many_single_char_names)]
pub fn gen_events(rng: &mut Rng, types: &[String], shape: &Shape, knobs: &Knobs) -> Vec<Ev> {
    let n = rng.range(4, 14) as usize;
    let missing = if knobs.missing_fields { 15 } else { 0 };
    let mut ts = T0;
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        if i > 0 {
            let gap = *rng.pick(&[0, 1000, 1000, 1000, 2000, 3000, 5000]);
            ts += if gap == 0 && !knobs.ties { 1000 } else { gap };
        }
        let ty = if rng.chance(8) {
            "Noise".to_string()
        } else {
            rng.pick(types).clone()
        };
        let mut fields = BTreeMap::new();
        let mut put = |rng: &mut Rng, name: &'static str, v: Val| {
            if shape.always.contains(&name) || !rng.chance(missing) {
                fields.insert(name.to_string(), v);
            }
        };
        let k = Val::Str((*rng.pick(KEYS)).to_string());
        put(rng, "k", k);
        let x = Val::Int(rng.range(-3, 9));
        put(rng, "x", x);
        let half = rng.range(0, 10);
        let y = if knobs.mixed_numbers && !shape.ints_only && half % 2 == 0 && rng.chance(40) {
            Val::Int(half / 2)
        } else {
            Val::Float(half as f64 * 0.5)
        };
        put(rng, "y", y);
        let s = Val::Str((*rng.pick(WORDS)).to_string());
        put(rng, "s", s);
        let b = Val::Bool(rng.chance(50));
        put(rng, "b", b);
        out.push(Ev { ty, ts, fields });
    }
    out
}

fn emit_over(rng: &mut Rng, scope: &Scope, knobs: &Knobs) -> Vec<(String, Ex)> {
    let n = rng.range(1, 3);
    (0..n)
        .map(|i| {
            let ex = match rng.below(10) {
                0..=4 => {
                    let field = *rng.pick(&["k", "x", "y", "s", "b"]);
                    read(rng, scope, field)
                }
                5..=7 => gen_num(rng, scope, 1, knobs),
                8 => gen_str(rng, scope, 1),
                _ => Ex::Lit(Val::Str("lit".to_string())),
            };
            (format!("f{i}"), ex)
        })
        .collect()
}

fn span(rng: &mut Rng) -> i64 {
    *rng.pick(SPANS)
}

fn ty(rng: &mut Rng) -> String {
    (*rng.pick(&["A", "B", "C"])).to_string()
}

pub type Case = (Prog, Vec<Ev>);

pub fn filter_case(rng: &mut Rng, knobs: &Knobs) -> Case {
    let scope = Scope {
        bare: true,
        aliases: Vec::new(),
        in_list: true,
        named: false,
    };
    let preds = (0..rng.range(1, 2))
        .map(|_| gen_bool(rng, &scope, 2, knobs))
        .collect();
    let prog = Prog::Filter {
        src: "A".to_string(),
        preds,
        emit: emit_over(rng, &scope, knobs),
    };
    let events = gen_events(
        rng,
        &["A".to_string(), "A".to_string(), "B".to_string()],
        &Shape::default(),
        knobs,
    );
    (prog, events)
}

fn step_pred(rng: &mut Rng, earlier: &[String], knobs: &Knobs) -> Option<Ex> {
    if rng.chance(35) {
        return None;
    }
    if !earlier.is_empty() && rng.chance(35) {
        // The correlation every rule writes: `k == a.k`.
        return Some(Ex::Cmp(
            "==",
            Box::new(Ex::Field("k".to_string())),
            Box::new(Ex::Alias(rng.pick(earlier).clone(), "k".to_string())),
        ));
    }
    let scope = Scope {
        bare: true,
        aliases: earlier.to_vec(),
        in_list: knobs.in_list_in_step,
        named: false,
    };
    Some(gen_bool(rng, &scope, 1, knobs))
}

fn steps(rng: &mut Rng, n: usize, knobs: &Knobs) -> Vec<Step> {
    let mut out: Vec<Step> = Vec::new();
    for i in 0..n {
        let earlier: Vec<String> = out.iter().map(|s| s.alias.clone()).collect();
        out.push(Step {
            ty: ty(rng),
            pred: step_pred(rng, &earlier, knobs),
            alias: format!("e{i}"),
        });
    }
    out
}

fn pattern_events(rng: &mut Rng, prog: &Prog, partitioned: bool, knobs: &Knobs) -> Vec<Ev> {
    let shape = Shape {
        always: if partitioned { vec!["k"] } else { Vec::new() },
        ints_only: false,
    };
    gen_events(rng, &prog.types(), &shape, knobs)
}

pub fn seq_case(rng: &mut Rng, knobs: &Knobs) -> Case {
    let n = rng.range(2, 3) as usize;
    let steps = steps(rng, n, knobs);
    let aliases = steps.iter().map(|s| s.alias.clone()).collect();
    let partition = rng.chance(25).then(|| "k".to_string());
    let prog = Prog::Seq {
        within: rng.chance(45).then(|| span(rng)),
        partition: partition.clone(),
        cancel: rng.chance(15).then(|| "X".to_string()),
        emit: emit_over(
            rng,
            &Scope {
                bare: false,
                aliases,
                in_list: false,
                named: true,
            },
            knobs,
        ),
        steps,
    };
    let events = pattern_events(rng, &prog, partition.is_some(), knobs);
    (prog, events)
}

pub fn kleene_case(rng: &mut Rng, knobs: &Knobs) -> Case {
    // Three different types: no event both extends a run and opens one.
    let mut types = ["A", "B", "C"];
    for i in (1..3).rev() {
        types.swap(i, rng.below(i + 1));
    }
    let first = Step {
        ty: types[0].to_string(),
        pred: step_pred(rng, &[], knobs),
        alias: "a".to_string(),
    };
    let all = Step {
        ty: types[1].to_string(),
        pred: step_pred(rng, &["a".to_string()], knobs),
        alias: "b".to_string(),
    };
    let last = (rng.chance(75) || !knobs.trailing_closure).then(|| Step {
        ty: types[2].to_string(),
        pred: step_pred(rng, &["a".to_string(), "b".to_string()], knobs),
        alias: "c".to_string(),
    });
    let mode = match rng.below(4) {
        0 => Emission::Longest,
        1 => Emission::Each,
        // A closure that ends the pattern under `.subsets()` is not
        // described: it completes on no event.
        2 if last.is_some() && knobs.subsets => Emission::Subsets,
        _ => Emission::Default,
    };
    let mut aliases = vec!["a".to_string(), "b".to_string()];
    if last.is_some() {
        aliases.push("c".to_string());
    }
    let scope = Scope {
        bare: false,
        aliases,
        in_list: false,
        named: true,
    };
    let b = || "b".to_string();
    let x = || "x".to_string();
    let emit = (0..rng.range(1, 3))
        .map(|i| {
            let item = match rng.below(9) {
                0 | 1 => KEmit::Count(b()),
                2 => KEmit::Sum(b(), x()),
                3 => KEmit::Min(b(), x()),
                4 => KEmit::Max(b(), x()),
                5 => KEmit::First(b(), x()),
                6 => KEmit::Last(b(), x()),
                _ => {
                    let field = *rng.pick(&["k", "x", "y", "s"]);
                    KEmit::Expr(read(rng, &scope, field))
                }
            };
            (format!("f{i}"), item)
        })
        .collect();
    let partition = rng.chance(25).then(|| "k".to_string());
    // A closure that ends the pattern always gets a `within`: with none,
    // nothing ends it, and the program is refused (E045).
    let within = (rng.chance(40) || last.is_none()).then(|| span(rng));
    // Three filters that each hold now and then seldom hold together: one
    // case in twenty matched before the steps went bare half the time.
    let (mut first, mut all, mut last) = (first, all, last);
    for pred in [&mut first.pred, &mut all.pred] {
        if rng.chance(50) {
            *pred = None;
        }
    }
    if let Some(l) = last.as_mut() {
        if rng.chance(50) {
            l.pred = None;
        }
        if mode == Emission::Subsets {
            read_no_subset(l);
        }
    }
    let prog = Prog::Kleene {
        first,
        all,
        last,
        mode,
        within,
        partition: partition.clone(),
        emit,
    };
    let mut always = vec!["x"];
    if partition.is_some() {
        always.push("k");
    }
    let shape = Shape {
        always,
        ints_only: false,
    };
    // Two stretches of events, so that runs have room to complete.
    let mut events = gen_events(rng, &prog.types(), &shape, knobs);
    let after = events.last().map_or(T0, |e| e.ts) + 1000;
    events.extend(
        gen_events(rng, &prog.types(), &shape, knobs)
            .into_iter()
            .map(|e| Ev {
                ts: e.ts - T0 + after,
                ..e
            }),
    );
    (prog, events)
}

/// Under `.subsets()`, the step after a closure does not read its event: `check`
/// refuses one that does (E056).
fn read_no_subset(last: &mut Step) {
    if last.pred.as_ref().is_some_and(|pred| pred.reads("b")) {
        last.pred = None;
    }
}

/// A closure followed by a step, under `.subsets()`.
pub fn subsets_case(rng: &mut Rng, knobs: &Knobs) -> Case {
    loop {
        let (mut prog, events) = kleene_case(rng, knobs);
        if let Prog::Kleene {
            last: Some(last),
            mode,
            ..
        } = &mut prog
        {
            *mode = Emission::Subsets;
            read_no_subset(last);
            return (prog, events);
        }
    }
}

pub fn window_case(rng: &mut Rng, knobs: &Knobs) -> Case {
    let scope = Scope {
        bare: true,
        aliases: Vec::new(),
        in_list: true,
        named: false,
    };
    let pool: Vec<(&str, Agg)> = vec![
        ("n", Agg::Count),
        ("sx", Agg::Sum("x".to_string())),
        ("sy", Agg::Sum("y".to_string())),
        ("ax", Agg::Avg("x".to_string())),
        ("ay", Agg::Avg("y".to_string())),
        ("mn", Agg::Min("x".to_string())),
        ("mx", Agg::Max("y".to_string())),
        ("fx", Agg::First("x".to_string())),
        ("ls", Agg::Last("s".to_string())),
        ("lk", Agg::Last("k".to_string())),
        ("dk", Agg::CountDistinct("k".to_string())),
        ("ds", Agg::CountDistinct("s".to_string())),
        ("sd", Agg::Stddev("y".to_string())),
        ("md", Agg::Median("x".to_string())),
        ("p50", Agg::Percentile("y".to_string(), 50)),
        ("p95", Agg::Percentile("x".to_string(), 95)),
        ("p25", Agg::Percentile("y".to_string(), 25)),
    ];
    let mut aggs: Vec<(String, Agg)> = Vec::new();
    for _ in 0..rng.range(1, 4) {
        let (name, agg) = rng.pick(&pool).clone();
        if !aggs.iter().any(|(n, _)| n == name) {
            aggs.push((name.to_string(), agg));
        }
    }
    let having = rng.chance(40).then(|| {
        let numeric: Vec<&String> = aggs
            .iter()
            .filter(|(_, a)| !matches!(a, Agg::Last(_)))
            .map(|(n, _)| n)
            .collect();
        if numeric.is_empty() {
            Ex::Lit(Val::Bool(true))
        } else {
            let ops: [&'static str; 6] = [">=", ">", "<", "<=", "==", "!="];
            let op = ops[rng.below(ops.len())];
            Ex::Cmp(
                op,
                Box::new(Ex::Field((*rng.pick(&numeric)).clone())),
                Box::new(num_lit(rng)),
            )
        }
    });
    let emit: Vec<String> = aggs
        .iter()
        .filter(|_| rng.chance(80))
        .map(|(n, _)| n.clone())
        .collect();
    let emit = if emit.is_empty() {
        vec![aggs[0].0.clone()]
    } else {
        emit
    };
    let prog = Prog::Window {
        src: "A".to_string(),
        pred: rng.chance(40).then(|| gen_bool(rng, &scope, 1, knobs)),
        partition: rng.chance(40).then(|| "k".to_string()),
        win: if rng.chance(65) && knobs.tumbling_time_windows {
            Win::Time(span(rng))
        } else {
            Win::Count(rng.range(2, 4) as usize)
        },
        aggs,
        having,
        emit,
    };
    // The aggregated fields are always there: what an aggregate makes of an
    // event without its field is not documented for every function.
    let shape = Shape {
        always: vec!["k", "x", "y", "s"],
        ints_only: false,
    };
    let events = gen_events(
        rng,
        &[
            "A".to_string(),
            "A".to_string(),
            "A".to_string(),
            "B".to_string(),
        ],
        &shape,
        knobs,
    );
    (prog, events)
}

/// A window the oracle does not model: sliding, by time or by count.
pub fn sliding_case(rng: &mut Rng, knobs: &Knobs) -> Case {
    let (mut prog, events) = window_case(rng, knobs);
    if let Prog::Window { win, .. } = &mut prog {
        *win = if rng.chance(60) {
            // A slide longer than the window is refused (E013).
            let size = span(rng);
            Win::SlidingTime(size, (*rng.pick(&[1000, 2000])).min(size))
        } else {
            let size = rng.range(2, 4) as usize;
            Win::SlidingCount(size, rng.range(1, size as i64) as usize)
        };
    }
    (prog, events)
}

pub fn absence_case(rng: &mut Rng, knobs: &Knobs) -> Case {
    let first = Step {
        ty: ty(rng),
        pred: step_pred(rng, &[], knobs),
        alias: "a".to_string(),
    };
    let not = Step {
        ty: ty(rng),
        pred: step_pred(rng, &["a".to_string()], knobs),
        alias: "unused".to_string(),
    };
    let then = rng.chance(50).then(|| Step {
        ty: ty(rng),
        pred: step_pred(rng, &["a".to_string()], knobs),
        alias: "c".to_string(),
    });
    let mut aliases = vec!["a".to_string()];
    if then.is_some() {
        aliases.push("c".to_string());
    }
    let mut not = not;
    if then.is_none() && !knobs.absence_over_two_types {
        not.ty.clone_from(&first.ty);
    }
    let partition = rng.chance(30).then(|| "k".to_string());
    let prog = Prog::Absence {
        first,
        not,
        then,
        within: span(rng),
        partition: partition.clone(),
        emit: emit_over(
            rng,
            &Scope {
                bare: false,
                aliases,
                in_list: false,
                named: true,
            },
            knobs,
        ),
    };
    let events = pattern_events(rng, &prog, partition.is_some(), knobs);
    (prog, events)
}

pub fn either_case(rng: &mut Rng, knobs: &Knobs) -> Case {
    let first = Step {
        ty: ty(rng),
        pred: step_pred(rng, &[], knobs),
        alias: "a".to_string(),
    };
    let alts = (0..2)
        .map(|_| Step {
            ty: ty(rng),
            pred: step_pred(rng, &["a".to_string()], knobs),
            alias: "e".to_string(),
        })
        .collect();
    let then = rng.chance(50).then(|| Step {
        ty: ty(rng),
        pred: step_pred(rng, &["a".to_string(), "e".to_string()], knobs),
        alias: "d".to_string(),
    });
    let mut aliases = vec!["a".to_string(), "e".to_string()];
    if then.is_some() {
        aliases.push("d".to_string());
    }
    let prog = Prog::Either {
        first,
        alts,
        then,
        within: rng.chance(45).then(|| span(rng)),
        emit: emit_over(
            rng,
            &Scope {
                bare: false,
                aliases,
                in_list: false,
                named: true,
            },
            knobs,
        ),
    };
    let events = pattern_events(rng, &prog, false, knobs);
    (prog, events)
}
