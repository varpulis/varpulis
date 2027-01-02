//! One run per trend, the rule written apart from the engine ([`Model`]),
//! against the engine, over patterns drawn from every shape of anchor step
//! the rule names ([`Shape`]).

use std::collections::BTreeSet;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use varpulis_core::ast::Stmt;
use varpulis_core::value::FxIndexMap;
use varpulis_core::Value;
use varpulis_runtime::engine::compiler::compile_sase_pattern_expr;
use varpulis_runtime::sase::SaseEngine;
use varpulis_runtime::{Engine, Event};

const BASE: i64 = 1_600_002_000;

fn at(secs: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(BASE + secs, 0).unwrap()
}

/// A generator with a fixed seed (xorshift64*): the same shapes and inputs
/// on every run.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn range(&mut self, low: i64, high: i64) -> i64 {
        low + (self.next() % (high - low + 1) as u64) as i64
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.next() % 100 < percent
    }

    fn pick<T: Copy>(&mut self, items: &[T]) -> T {
        items[self.range(0, items.len() as i64 - 1) as usize]
    }
}

// ------------------------------------------------------------- the shapes

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Trend {
    Increasing,
    Decreasing,
    /// `all T1 where v > t.v`.
    Written,
    /// `all T1 where (v > t.v or ok == 2)`.
    WrittenOr,
}

/// The step right before the trend, the anchor step. `S` is its step
/// `<s_kind> as s`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Anchor {
    /// None: the trend is the pattern's first step.
    None,
    /// `S`.
    Single,
    /// `(S or S2 as r)`.
    OrSingles,
    /// `(S or (U2 as u -> X2 as y))`, or with `T1 as u` first.
    OrSeq,
    /// `(S and U2 as u)`.
    And,
}

/// The condition of the anchor step's T1.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AnchorIf {
    None,
    /// `where ok == 1`.
    Ok,
    /// `where v > 3`.
    Above3,
}

/// A part of the trend's condition beside its comparison and its key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Part {
    None,
    /// `ok == 1`, which reads the event alone.
    Ok,
    /// `v < s.v + 10`.
    BelowAnchorPlus10,
    /// `v > s.v`, or `v < s.v` under a falling trend.
    PastAnchor,
    /// `same(g, s.g)`: a key inside a function, a condition like any other.
    KeyInFunction,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum After {
    /// The trend ends the pattern.
    Nothing,
    /// `-> U1 as x`.
    Step,
    /// `-> T1 where v < s.v as x`, past the anchor the other way: past the trend's last point
    /// (`t.v`) without an anchor step.
    Drop,
    /// `-> each U1 as x`.
    EachStep,
    /// `-> each` and the step of [`After::Drop`].
    EachDrop,
    /// `-> ((T1 where v < s.v as x -> U1 as w) or Z1 as z)`, its T1 as [`After::Drop`]'s.
    OrDrop,
    /// `-> ((U1 as w -> T1 as x) or Z1 as z)`.
    OrThenT,
}

impl After {
    /// The step that the trend is followed by is after `each`.
    const fn is_each(self) -> bool {
        matches!(self, Self::EachStep | Self::EachDrop)
    }

    /// The trend is followed by an `or`.
    const fn is_or(self) -> bool {
        matches!(self, Self::OrDrop | Self::OrThenT)
    }

    /// An U1 is an event of it.
    const fn has_u1(self) -> bool {
        matches!(self, Self::Step | Self::EachStep) || self.is_or()
    }
}

/// The alias a key compares with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum KeyOf {
    /// `s`.
    Anchor,
    /// The closure's own alias, `t`.
    Own,
    /// The step before the anchor step, `p`.
    Before,
    /// `u`: the other half of the `and`, or the first step of the
    /// sequence alternative.
    Half,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Keys {
    None,
    /// `partition by g`.
    Partition,
    /// A key at the top of the trend's condition, and of the drop's; of
    /// the step after the trend too when `keyed_step`. On the field path
    /// `meta.g` when `path`, else on `g`.
    Condition {
        of: KeyOf,
        path: bool,
        keyed_step: bool,
    },
}

/// A pattern with a trend:
/// `[S1 as p ->] [<anchor step> ->] [NOT X1 ->] <trend> [-> <after>]`.
#[derive(Clone, Copy, Debug)]
struct Shape {
    before: bool,
    anchor: Anchor,
    /// The type of the anchor step's `s`: T1, the trend's, or S3.
    s_kind: Kind,
    anchor_if: AnchorIf,
    /// The sequence alternative of [`Anchor::OrSeq`] starts with a T1.
    seq_from_t: bool,
    negation: bool,
    trend: Trend,
    part: Part,
    after: After,
    keys: Keys,
    within: Option<i64>,
    /// `.watermark(out_of_order: <lag>s)`.
    lag: Option<i64>,
    stnm: bool,
}

impl Shape {
    fn drawn(rng: &mut Rng) -> Self {
        let anchor = rng.pick(&[
            Anchor::None,
            Anchor::Single,
            Anchor::Single,
            Anchor::OrSingles,
            Anchor::OrSeq,
            Anchor::OrSeq,
            Anchor::And,
            Anchor::And,
        ]);
        let before = anchor != Anchor::None && rng.chance(30);
        let s_kind = if anchor != Anchor::None && rng.chance(30) {
            Kind::S3
        } else {
            Kind::T1
        };
        let seq_from_t = anchor == Anchor::OrSeq && rng.chance(35);
        let anchor_if = if anchor == Anchor::None || s_kind != Kind::T1 {
            AnchorIf::None
        } else if seq_from_t {
            // A T1 the first alternative refuses starts the sequence.
            rng.pick(&[AnchorIf::Ok, AnchorIf::Above3])
        } else {
            rng.pick(&[
                AnchorIf::None,
                AnchorIf::None,
                AnchorIf::Ok,
                AnchorIf::Above3,
            ])
        };
        let negation = matches!(anchor, Anchor::Single | Anchor::OrSingles) && rng.chance(20);
        let trend = rng.pick(&[
            Trend::Increasing,
            Trend::Decreasing,
            Trend::Written,
            Trend::WrittenOr,
        ]);
        let part = if anchor == Anchor::Single {
            rng.pick(&[
                Part::None,
                Part::Ok,
                Part::BelowAnchorPlus10,
                Part::PastAnchor,
                Part::KeyInFunction,
            ])
        } else {
            rng.pick(&[Part::None, Part::None, Part::Ok])
        };
        let after = rng.pick(&[
            After::Nothing,
            After::Nothing,
            After::Step,
            After::Step,
            After::Drop,
            After::Drop,
            After::EachStep,
            After::EachDrop,
            After::OrDrop,
            After::OrThenT,
        ]);
        let mut aliases = vec![KeyOf::Own];
        if anchor != Anchor::None {
            aliases.push(KeyOf::Anchor);
            aliases.push(KeyOf::Anchor);
        }
        if before {
            aliases.push(KeyOf::Before);
        }
        if matches!(anchor, Anchor::OrSeq | Anchor::And) {
            aliases.push(KeyOf::Half);
        }
        let keys = match rng.range(0, 3) {
            0 => Keys::None,
            1 => Keys::Partition,
            _ => {
                let of = rng.pick(&aliases);
                Keys::Condition {
                    of,
                    path: of != KeyOf::Own && rng.chance(40),
                    keyed_step: rng.chance(50),
                }
            }
        };
        Self {
            before,
            anchor,
            s_kind,
            anchor_if,
            seq_from_t,
            negation,
            trend,
            part,
            after,
            keys,
            within: rng.chance(40).then_some(4),
            lag: rng.chance(35).then_some(3),
            stnm: !after.is_each() && rng.chance(30),
        }
    }

    fn rising(&self) -> bool {
        self.trend != Trend::Decreasing
    }

    fn path(&self) -> bool {
        matches!(self.keys, Keys::Condition { path: true, .. })
    }

    /// Events may be stamped before others: without `within`, or under a
    /// watermark that lets them arrive as late as they are.
    fn late(&self) -> bool {
        self.within.is_none() || self.lag.is_some()
    }

    fn key_text(&self) -> Option<String> {
        let Keys::Condition { of, path, .. } = self.keys else {
            return None;
        };
        let alias = match of {
            KeyOf::Anchor => "s",
            KeyOf::Own => "t",
            KeyOf::Before => "p",
            KeyOf::Half => "u",
        };
        Some(if path {
            format!("meta.g == {alias}.meta.g")
        } else {
            format!("g == {alias}.g")
        })
    }

    /// The anchor step's `s`.
    fn anchor_s(&self) -> String {
        match (self.s_kind, self.anchor_if) {
            (Kind::T1, AnchorIf::Ok) => "T1 where ok == 1 as s".to_string(),
            (Kind::T1, AnchorIf::Above3) => "T1 where v > 3 as s".to_string(),
            (kind, _) => format!("{kind:?} as s"),
        }
    }

    /// The program: a pattern `P`, read by the stream `R`.
    fn source(&self) -> String {
        let key = self.key_text();
        let (above, below) = if self.rising() {
            (">", "<")
        } else {
            ("<", ">")
        };
        let part = match self.part {
            Part::None => None,
            Part::Ok => Some("ok == 1".to_string()),
            Part::BelowAnchorPlus10 => Some("v < s.v + 10".to_string()),
            Part::PastAnchor => Some(format!("v {above} s.v")),
            Part::KeyInFunction => Some("same(g, s.g)".to_string()),
        };
        let mut steps = Vec::new();
        if self.before {
            steps.push("S1 as p".to_string());
        }
        let s = self.anchor_s();
        match self.anchor {
            Anchor::None => {}
            Anchor::Single => steps.push(s),
            Anchor::OrSingles => steps.push(format!("({s} or S2 as r)")),
            Anchor::OrSeq => {
                let first = if self.seq_from_t { "T1" } else { "U2" };
                steps.push(format!("({s} or ({first} as u -> X2 as y))"));
            }
            Anchor::And => steps.push(format!("({s} and U2 as u)")),
        }
        if self.negation {
            steps.push("NOT X1".to_string());
        }
        let mut condition: Vec<String> = key.iter().cloned().collect();
        steps.push(match self.trend {
            Trend::Written | Trend::WrittenOr => {
                condition.push(if self.trend == Trend::Written {
                    "v > t.v".to_string()
                } else {
                    "(v > t.v or ok == 2)".to_string()
                });
                condition.extend(part);
                format!("all T1 where {} as t", condition.join(" and "))
            }
            Trend::Increasing | Trend::Decreasing => {
                condition.extend(part);
                let name = if self.rising() {
                    "increasing"
                } else {
                    "decreasing"
                };
                let filter = if condition.is_empty() {
                    String::new()
                } else {
                    format!(" where {}", condition.join(" and "))
                };
                format!("all T1.{name}(v){filter} as t")
            }
        });
        let each = if self.after.is_each() { "each " } else { "" };
        match self.after {
            After::Nothing => {}
            After::OrThenT => steps.push("((U1 as w -> T1 as x) or Z1 as z)".to_string()),
            After::Step | After::EachStep => {
                let filter = match (self.keys, &key) {
                    (
                        Keys::Condition {
                            keyed_step: true, ..
                        },
                        Some(key),
                    ) => format!(" where {key}"),
                    _ => String::new(),
                };
                steps.push(format!("{each}U1{filter} as x"));
            }
            After::Drop | After::EachDrop | After::OrDrop => {
                let key = key.map(|key| format!("{key} and ")).unwrap_or_default();
                let of = if self.anchor == Anchor::None {
                    "t"
                } else {
                    "s"
                };
                let drop = format!("{each}T1 where {key}v {below} {of}.v as x");
                steps.push(if self.after == After::OrDrop {
                    format!("(({drop} -> U1 as w) or Z1 as z)")
                } else {
                    drop
                });
            }
        }
        let mut src =
            String::from("fn same(a: str, b: str) -> bool:\n    return a == b\n\npattern P = ");
        src.push_str(&steps.join(" -> "));
        if let Some(w) = self.within {
            src.push_str(&format!(" within {w}s"));
        }
        if self.keys == Keys::Partition {
            src.push_str(" partition by g");
        }
        src.push_str("\nstream R = P");
        if self.stnm {
            src.push_str("\n    .stnm()");
        }
        if let Some(lag) = self.lag {
            src.push_str(&format!("\n    .watermark(out_of_order: {lag}s)"));
        }
        let mut emit = Vec::new();
        if self.before {
            emit.push("p: p.i");
        }
        if self.anchor != Anchor::None {
            emit.push("s: s.i");
        }
        if self.anchor == Anchor::OrSingles {
            emit.push("r: r.i");
        }
        if matches!(self.anchor, Anchor::OrSeq | Anchor::And) {
            emit.push("u: u.i");
        }
        if self.anchor == Anchor::OrSeq {
            emit.push("y: y.i");
        }
        emit.extend(["ts: collect(t.i)", "last: t.i"]);
        if self.after != After::Nothing {
            emit.push("x: x.i");
        }
        if self.after.is_or() {
            emit.extend(["w: w.i", "z: z.i"]);
        }
        src.push_str(&format!("\n    .emit({})\n", emit.join(", ")));
        src
    }
}

// ------------------------------------------------------------- the events

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    T1,
    S1,
    S2,
    S3,
    U1,
    U2,
    X1,
    X2,
    Z1,
}

/// A `v`: a number, no field, or `null`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Val {
    Int(i64),
    Missing,
    Null,
}

impl Val {
    fn int(self) -> Option<i64> {
        match self {
            Self::Int(n) => Some(n),
            Self::Missing | Self::Null => None,
        }
    }
}

/// An event of the generated inputs: its type, its place, its group `g`
/// (in `meta.g` too when `meta`), a `v` (T1, S2, S3, U2, X2), an `ok`
/// (T1), its second.
#[derive(Clone, Copy, Debug)]
struct Point {
    kind: Kind,
    i: i64,
    g: &'static str,
    meta: bool,
    v: Val,
    ok: i64,
    secs: i64,
}

impl Point {
    fn event(&self) -> Event {
        let event_type = format!("{:?}", self.kind);
        let mut e = Event::new(event_type.as_str())
            .with_timestamp(at(self.secs))
            .with_field("i", self.i)
            .with_field("g", self.g);
        if self.meta {
            let mut m = FxIndexMap::default();
            m.insert(Arc::<str>::from("g"), Value::Str(self.g.into()));
            e = e.with_field("meta", Value::map(m));
        }
        if self.kind == Kind::T1 {
            e = e.with_field("ok", self.ok);
        }
        if matches!(
            self.kind,
            Kind::T1 | Kind::S2 | Kind::S3 | Kind::U2 | Kind::X2
        ) {
            e = match self.v {
                Val::Int(v) => e.with_field("v", v),
                Val::Null => e.with_field("v", Value::Null),
                Val::Missing => e,
            };
        }
        e
    }
}

/// The events a trend lists, of those it takes.
const LISTED: usize = 20;

/// Up to 17 events of two groups: T1s with values that repeat, without
/// `v` or with a `null` one, the types the shape reads besides, gaps that
/// `within` reaches and, where the shape allows it, events stamped before
/// others, by no more than its watermark's lag. When `long`, a run of 18 to
/// 26 T1s of one group among them, a second apart, that all continue a
/// trend.
fn generated(rng: &mut Rng, shape: &Shape, long: bool) -> Vec<Point> {
    let n = rng.range(4, 17);
    let mut input: Vec<Point> = Vec::new();
    let mut secs = 0;
    let rise = long.then(|| rng.range(1, n - 1));
    let s2 = shape.anchor == Anchor::OrSingles;
    let s3 = shape.s_kind == Kind::S3;
    let u2 = (shape.anchor == Anchor::OrSeq && !shape.seq_from_t) || shape.anchor == Anchor::And;
    let x2 = shape.anchor == Anchor::OrSeq;
    for k in 0..n {
        if rise == Some(k) {
            for step in 1..=rng.range(18, 26) {
                secs += 1;
                input.push(Point {
                    meta: shape.path(),
                    secs,
                    ..t1(
                        input.len() as i64,
                        if shape.rising() { 6 + step } else { -step },
                    )
                });
            }
        }
        secs += rng.range(1, 3);
        let late = shape.late() && rng.chance(12);
        let kind = if shape.before && k == 0 {
            Kind::S1
        } else {
            match rng.range(0, 99) {
                0..=9 if shape.after.has_u1() => Kind::U1,
                10..=15 if shape.negation => Kind::X1,
                16..=24 if shape.before => Kind::S1,
                25..=35 if s2 => Kind::S2,
                36..=46 if s3 => Kind::S3,
                47..=57 if u2 => Kind::U2,
                58..=67 if x2 => Kind::X2,
                68..=72 if shape.after.is_or() => Kind::Z1,
                _ => Kind::T1,
            }
        };
        let v = match (kind, rng.range(0, 99)) {
            (Kind::T1, 0..=7) | (_, 0..=14) => Val::Missing,
            (Kind::T1, 15..=21) => Val::Null,
            _ => Val::Int(rng.range(0, 6)),
        };
        input.push(Point {
            kind,
            i: input.len() as i64,
            g: if rng.chance(50) { "a" } else { "b" },
            meta: shape.path() && rng.chance(88),
            v,
            ok: rng.pick(&[0, 1, 1, 1, 1, 1, 2, 2]),
            secs: if late { secs - rng.range(1, 3) } else { secs },
        });
    }
    input
}

// -------------------------------------------------------------- the model

/// A match: the places of `p`, `s`, `r`, `u`, `y`, of the trend's points as
/// it lists them and of its last, and of the steps after it.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
struct Found {
    p: Option<i64>,
    s: Option<i64>,
    r: Option<i64>,
    u: Option<i64>,
    y: Option<i64>,
    ts: Vec<i64>,
    last: Option<i64>,
    x: Option<i64>,
    w: Option<i64>,
    z: Option<i64>,
}

/// Where a run stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Pos {
    /// Past the step before the anchor step, at the anchor step.
    Before,
    /// Inside the anchor step: past the first step of the sequence
    /// alternative, or one half of the `and`.
    Inside,
    /// Past the anchor step, waiting for the trend's first point.
    Waiting,
    /// Following the trend.
    InTrend,
    /// A copy past the trend, inside the first alternative of the `or` after it.
    Past,
}

#[derive(Clone, Debug)]
struct Held {
    seq: u64,
    partition: &'static str,
    pos: Pos,
    p: Option<Point>,
    s: Option<Point>,
    r: Option<Point>,
    u: Option<Point>,
    y: Option<Point>,
    /// The last event before the trend's first point.
    base: Option<Point>,
    points: Vec<Point>,
    start: i64,
    deadline: Option<i64>,
    latest: i64,
    /// Inside an `and` past the first step, the run's latest second before
    /// it: what is stamped before is hidden from the `and`.
    and_after: Option<i64>,
    /// The first step of the alternative that it is in, past the trend.
    after: Option<Point>,
    /// The run at an `or`, of the anchor step past the pattern's first step or after the
    /// trend, and its copy in the sequence alternative: the first to leave the `or` ends
    /// the other.
    family: Option<u64>,
    forked: bool,
    /// Set while the event is offered: the run hid it.
    hid: bool,
    /// Set while the event is offered: the run completed its anchor step
    /// at the pattern's first step.
    completed_now: bool,
}

/// One run per group, written apart from the engine, on the events' time:
///
/// A. a trend's group is its partition, its run of the steps before the
///    anchor step, and its key (`g == s.g`, `meta.g == s.meta.g`), read
///    from the run's events, a missing or `null` value one more group. At
///    the pattern's first step, every run that completes the anchor step
///    takes the place of its group's run waiting for the trend; several at
///    one event, the one opened last stays. They leave while the group's
///    trend lasts, and when the event is hidden from the group's waiting
///    run or lacks the value the trend compares. Past the first step, an
///    event the anchor step takes (a single step, or one alternative of an
///    `or` of single steps) moves the waiting run's anchor in place; an
///    `and`, or an `or` that holds a sequence, keeps its first completion;
/// B. an event of a run's group stamped past its `within`, or one so
///    stamped that completes the anchor step for a run of the group, counts
///    as if the group had no run, and ends the run: a waiting run or a trend
///    followed by a step is dropped. A trend that ends the pattern ends at a
///    T1 so stamped, or as the clock ends it, and gives its match: an event
///    of another type leaves it open for a T1 that comes late;
/// D. a T1 that the trend's condition does not take and that lacks `v`
///    says nothing about the trend; one it takes is in the trend;
/// E. so a group holds at most one run past its anchor step and inside its
///    `within`. Runs inside the anchor step and before it follow the
///    selection.
///
/// A trend takes what it can before the step after it does. A T1 of the
/// group that does not continue a trend ends a trend that ends the pattern
/// (the event opens the next run), and is a dip of a trend followed by a
/// step. An event stamped before a run's latest event is
/// hidden from it (inside an `and`, before its latest event before the
/// `and`). The end of the input ends the runs whose `within` the latest
/// time read has passed. Under `.stnm()`, an event a run takes opens no
/// run. An absence (`NOT X1`) ends a run waiting for its trend.
///
/// An event that the step after the trend takes moves the run there, out of its trend. After
/// `each`, and at the first step of an alternative of an `or`, it moves a copy: the run is
/// where it was, and the event is for its trend one that the trend does not take. The first
/// to leave the `or` ends the other, at the event that completes its alternative: the group
/// then has no run, and the event opens the next.
struct Model<'a> {
    shape: &'a Shape,
    runs: Vec<Held>,
    next_seq: u64,
    latest_read: i64,
    found: Vec<Found>,
}

impl<'a> Model<'a> {
    fn new(shape: &'a Shape) -> Self {
        Self {
            shape,
            runs: Vec::new(),
            next_seq: 0,
            latest_read: i64::MIN,
            found: Vec::new(),
        }
    }

    fn seq(&mut self) -> u64 {
        self.next_seq += 1;
        self.next_seq
    }

    fn above(&self, a: i64, b: i64) -> bool {
        if self.shape.rising() {
            a > b
        } else {
            a < b
        }
    }

    fn found(&mut self, r: &Held, x: Option<&Point>) {
        let found = self.of_the_trend(r, x);
        self.found.push(found);
    }

    /// The match of `r` whose trend is over, with `x` after it.
    fn of_the_trend(&self, r: &Held, x: Option<&Point>) -> Found {
        Found {
            p: r.p.map(|e| e.i),
            s: r.s.map(|e| e.i),
            r: r.r.map(|e| e.i),
            u: r.u.map(|e| e.i),
            y: r.y.map(|e| e.i),
            ts: r.points.iter().take(LISTED).map(|e| e.i).collect(),
            last: r.points.last().map(|e| e.i),
            x: x.map(|e| e.i),
            w: None,
            z: None,
        }
    }

    /// The value of the key in `e`: `g`, or `meta.g`, none without `meta`.
    fn key_in(&self, e: &Point) -> Option<&'static str> {
        (!self.shape.path() || e.meta).then_some(e.g)
    }

    /// The event the run holds under the key's alias: under the closure's
    /// own, its latest point, or its base before the first.
    fn holder(r: &Held, of: KeyOf) -> Option<Point> {
        match of {
            KeyOf::Anchor => r.s,
            KeyOf::Own => r.points.last().copied().or(r.base),
            KeyOf::Before => r.p,
            KeyOf::Half => r.u,
        }
    }

    /// The run's group by its key: one more group for no value.
    fn sig(&self, r: &Held) -> Option<&'static str> {
        match self.shape.keys {
            Keys::Condition { of, .. } => Self::holder(r, of).and_then(|h| self.key_in(&h)),
            Keys::None | Keys::Partition => None,
        }
    }

    /// `e` is of the run's group: both hold the same value under the key,
    /// or neither holds one.
    fn of_group(&self, r: &Held, e: &Point) -> bool {
        match self.shape.keys {
            Keys::Condition { .. } => self.sig(r) == self.key_in(e),
            Keys::None | Keys::Partition => true,
        }
    }

    /// The key, written in a condition, holds for `e` after the run: both
    /// values there and equal.
    fn key_holds(&self, r: &Held, e: &Point) -> bool {
        match self.shape.keys {
            Keys::Condition { of, .. } => matches!(
                (self.key_in(e), Self::holder(r, of).and_then(|h| self.key_in(&h))),
                (Some(a), Some(b)) if a == b
            ),
            Keys::None | Keys::Partition => true,
        }
    }

    fn part_holds(&self, r: &Held, e: &Point) -> bool {
        let v = e.v.int();
        let anchor = r.s.and_then(|a| a.v.int());
        match self.shape.part {
            Part::None => true,
            Part::Ok => e.ok == 1,
            Part::BelowAnchorPlus10 => matches!((v, anchor), (Some(v), Some(a)) if v < a + 10),
            Part::PastAnchor => matches!((v, anchor), (Some(v), Some(a)) if self.above(v, a)),
            Part::KeyInFunction => r.s.is_some_and(|a| a.g == e.g),
        }
    }

    /// The trend takes `e` after what the run holds. Before the first
    /// point, a base without `v` gives the comparison no value, and it
    /// refuses nothing; a `null` one refuses every value. After a point,
    /// the comparison needs both values.
    fn trend_takes(&self, r: &Held, e: &Point) -> bool {
        if e.kind != Kind::T1 || !self.key_holds(r, e) || !self.part_holds(r, e) {
            return false;
        }
        let compared = match (e.v.int(), r.points.last()) {
            (None, _) => false,
            (Some(v), Some(last)) => last.v.int().is_some_and(|l| self.above(v, l)),
            (Some(v), None) => match r.base.map_or(Val::Missing, |b| b.v) {
                Val::Int(b) => self.above(v, b),
                Val::Missing => true,
                Val::Null => false,
            },
        };
        compared || (self.shape.trend == Trend::WrittenOr && e.ok == 2)
    }

    /// The trend's first point, at the pattern's first step: what the
    /// condition reads of the event alone.
    fn starts_trend(&self, e: &Point) -> bool {
        e.kind == Kind::T1
            && (self.shape.part != Part::Ok || e.ok == 1)
            && (e.v.int().is_some() || (self.shape.trend == Trend::WrittenOr && e.ok == 2))
    }

    fn says_nothing(e: &Point) -> bool {
        e.kind == Kind::T1 && e.v.int().is_none()
    }

    fn drop_takes(&self, r: &Held, e: &Point) -> bool {
        if e.kind != Kind::T1 || !self.key_holds(r, e) {
            return false;
        }
        let of = match self.shape.anchor {
            Anchor::None => r.points.last().copied(),
            _ => r.s,
        };
        match (e.v.int(), of.and_then(|a| a.v.int())) {
            (Some(v), Some(a)) => self.above(a, v),
            _ => false,
        }
    }

    /// The step after the trend takes `e`, the first step of the sequence alternative where it
    /// is an `or`.
    fn after_takes(&self, r: &Held, e: &Point) -> bool {
        match self.shape.after {
            After::Nothing => false,
            After::Step | After::EachStep => self.step_takes(r, e),
            After::Drop | After::EachDrop | After::OrDrop => self.drop_takes(r, e),
            After::OrThenT => e.kind == Kind::U1,
        }
    }

    fn step_takes(&self, r: &Held, e: &Point) -> bool {
        e.kind == Kind::U1
            && match self.shape.keys {
                Keys::Condition {
                    keyed_step: true, ..
                } => self.key_holds(r, e),
                _ => true,
            }
    }

    /// The anchor step's `s` takes `e`.
    fn s_takes(&self, e: &Point) -> bool {
        e.kind == self.shape.s_kind
            && match self.shape.anchor_if {
                AnchorIf::None => true,
                AnchorIf::Ok => e.ok == 1,
                AnchorIf::Above3 => e.v.int().is_some_and(|v| v > 3),
            }
    }

    /// The alias a step of the anchor step that needs no other event binds
    /// `e` to, if one takes it: `s`, or `r`.
    fn single_takes(&self, e: &Point) -> Option<char> {
        if self.s_takes(e) {
            Some('s')
        } else if self.shape.anchor == Anchor::OrSingles && e.kind == Kind::S2 {
            Some('r')
        } else {
            None
        }
    }

    /// `e` starts the sequence alternative.
    fn seq_first(&self, e: &Point) -> bool {
        if self.shape.seq_from_t {
            e.kind == Kind::T1 && !self.s_takes(e)
        } else {
            e.kind == Kind::U2
        }
    }

    /// The run holds only its trend's base: it waits for the trend's first
    /// point or, in a pattern that starts with the trend and has a step
    /// after it, holds one point of it.
    fn waiting_like(&self, r: &Held) -> bool {
        r.pos == Pos::Waiting
            || (self.shape.anchor == Anchor::None
                && self.shape.after != After::Nothing
                && r.pos == Pos::InTrend
                && r.points.len() == 1)
    }

    /// The run is a trend that ends the pattern: time completes it.
    fn is_due(&self, r: &Held) -> bool {
        r.pos == Pos::InTrend && !self.waiting_like(r) && self.shape.after == After::Nothing
    }

    fn new_run(&mut self, e: &Point, partition: &'static str) -> Held {
        Held {
            seq: self.seq(),
            partition,
            pos: Pos::Before,
            p: None,
            s: None,
            r: None,
            u: None,
            y: None,
            base: None,
            points: Vec::new(),
            after: None,
            start: e.secs,
            deadline: self.shape.within.map(|w| e.secs + w),
            latest: e.secs,
            and_after: None,
            family: None,
            forked: false,
            hid: false,
            completed_now: false,
        }
    }

    /// Bind `e` under `alias` (`s` or `r`) as the anchor step's single
    /// step: the trend's base.
    fn anchor_at(r: &mut Held, e: &Point, alias: char) {
        if alias == 'r' {
            r.r = Some(*e);
            r.s = None;
        } else {
            r.s = Some(*e);
            r.r = None;
        }
        r.base = Some(*e);
        r.pos = Pos::Waiting;
        r.forked = false;
        r.latest = r.latest.max(e.secs);
    }

    /// The `and` takes `e` for a half it has not taken yet.
    fn and_takes(&self, r: &mut Held, e: &Point) -> bool {
        let half_s = r.s.is_none() && self.s_takes(e);
        let half_u = !half_s && r.u.is_none() && e.kind == Kind::U2;
        if !half_s && !half_u {
            return false;
        }
        if let Some(w) = self.shape.within {
            if e.secs < r.start {
                let latest = [r.s, r.u, r.p]
                    .iter()
                    .flatten()
                    .map(|h| h.secs)
                    .max()
                    .unwrap_or(r.start);
                if latest - e.secs > w {
                    return false;
                }
                r.start = e.secs;
                r.deadline = Some(e.secs + w);
            }
        }
        if half_s {
            r.s = Some(*e);
        } else {
            r.u = Some(*e);
        }
        r.latest = r.latest.max(e.secs);
        if r.s.is_some() && r.u.is_some() {
            r.base = Some(*e);
            r.pos = Pos::Waiting;
        } else {
            r.pos = Pos::Inside;
        }
        true
    }

    fn offer(&mut self, e: &Point) {
        self.latest_read = self.latest_read.max(e.secs);
        let partition = if self.shape.keys == Keys::Partition {
            e.g
        } else {
            ""
        };
        let at_first_step = !self.shape.before;
        let rebinds =
            self.shape.before && matches!(self.shape.anchor, Anchor::Single | Anchor::OrSingles);
        let mut consumed = false;
        let mut gone: BTreeSet<u64> = BTreeSet::new();
        let mut forks: Vec<Held> = Vec::new();
        let mut settled: Vec<u64> = Vec::new();
        for at in 0..self.runs.len() {
            let mut r = self.runs[at].clone();
            r.hid = false;
            r.completed_now = false;
            if r.partition != partition {
                self.runs[at] = r;
                continue;
            }
            // B: past its `within`, a run ends at an event of its group, at a
            // T1 when time completes it.
            if r.deadline.is_some_and(|d| e.secs > d) {
                let due = self.is_due(&r);
                let of_group = matches!(r.pos, Pos::Waiting | Pos::InTrend) && self.of_group(&r, e);
                if of_group && (!due || e.kind == Kind::T1) {
                    if due {
                        self.found(&r, None);
                    }
                    gone.insert(r.seq);
                }
                self.runs[at] = r;
                continue;
            }
            let bound = if r.pos == Pos::Inside && self.shape.anchor == Anchor::And {
                r.and_after
            } else {
                Some(r.latest)
            };
            if bound.is_some_and(|b| e.secs < b) {
                r.hid = true;
                self.runs[at] = r;
                continue;
            }
            match r.pos {
                Pos::Before => match self.shape.anchor {
                    Anchor::Single | Anchor::OrSingles => {
                        if let Some(alias) = self.single_takes(e) {
                            Self::anchor_at(&mut r, e, alias);
                            consumed = true;
                        }
                    }
                    Anchor::OrSeq => {
                        if self.s_takes(e) {
                            Self::anchor_at(&mut r, e, 's');
                            consumed = true;
                            if let Some(f) = r.family.take() {
                                settled.push(f);
                            }
                        } else if self.seq_first(e) && !r.forked {
                            let family = *r.family.get_or_insert(r.seq);
                            r.forked = true;
                            let mut copy = r.clone();
                            copy.pos = Pos::Inside;
                            copy.u = Some(*e);
                            copy.latest = copy.latest.max(e.secs);
                            copy.forked = false;
                            copy.family = Some(family);
                            forks.push(copy);
                        }
                    }
                    Anchor::And => {
                        if r.and_after.is_none() {
                            r.and_after = Some(r.latest);
                        }
                        if self.and_takes(&mut r, e) {
                            consumed = true;
                        }
                    }
                    Anchor::None => unreachable!("a run before the anchor step has one"),
                },
                Pos::Inside => match self.shape.anchor {
                    Anchor::OrSeq => {
                        if e.kind == Kind::X2 {
                            r.y = Some(*e);
                            r.base = Some(*e);
                            r.pos = Pos::Waiting;
                            r.latest = r.latest.max(e.secs);
                            consumed = true;
                            if at_first_step {
                                r.completed_now = true;
                            } else if let Some(f) = r.family.take() {
                                settled.push(f);
                            }
                        }
                    }
                    Anchor::And => {
                        if self.and_takes(&mut r, e) {
                            consumed = true;
                            r.completed_now = at_first_step && r.pos == Pos::Waiting;
                        }
                    }
                    _ => unreachable!("only a sequence or an `and` has an inside"),
                },
                Pos::Waiting => {
                    if self.shape.negation && e.kind == Kind::X1 {
                        gone.insert(r.seq);
                    } else if self.trend_takes(&r, e) {
                        r.pos = Pos::InTrend;
                        r.points.push(*e);
                        r.latest = r.latest.max(e.secs);
                        consumed = true;
                    } else if rebinds && self.of_group(&r, e) && !Self::says_nothing(e) {
                        if let Some(alias) = self.single_takes(e) {
                            Self::anchor_at(&mut r, e, alias);
                            consumed = true;
                        }
                    }
                }
                Pos::InTrend => {
                    // The trend takes what it can first: it is greedy.
                    if self.trend_takes(&r, e) {
                        r.points.push(*e);
                        r.latest = r.latest.max(e.secs);
                        consumed = true;
                    } else if self.shape.after.is_or() && e.kind == Kind::Z1 {
                        let mut found = self.of_the_trend(&r, None);
                        found.z = Some(e.i);
                        self.found.push(found);
                        gone.insert(r.seq);
                        settled.extend(r.family.take());
                        consumed = true;
                    } else if !r.forked && self.after_takes(&r, e) {
                        consumed = true;
                        if self.shape.after.is_or() {
                            let family = *r.family.get_or_insert(r.seq);
                            r.forked = true;
                            forks.push(Held {
                                pos: Pos::Past,
                                after: Some(*e),
                                latest: r.latest.max(e.secs),
                                family: Some(family),
                                forked: false,
                                ..r.clone()
                            });
                        } else {
                            self.found(&r, Some(e));
                            if !self.shape.after.is_each() {
                                gone.insert(r.seq);
                            }
                        }
                    } else if e.kind == Kind::T1
                        && self.of_group(&r, e)
                        && !Self::says_nothing(e)
                        && self.shape.after == After::Nothing
                    {
                        self.found(&r, None);
                        gone.insert(r.seq);
                    }
                }
                Pos::Past => {
                    let ends = self.shape.after == After::OrDrop;
                    if e.kind == if ends { Kind::U1 } else { Kind::T1 } {
                        let (x, w) = if ends {
                            (r.after, Some(*e))
                        } else {
                            (Some(*e), r.after)
                        };
                        let mut found = self.of_the_trend(&r, x.as_ref());
                        found.w = w.map(|e| e.i);
                        self.found.push(found);
                        gone.insert(r.seq);
                        settled.extend(r.family.take());
                        consumed = true;
                    }
                }
            }
            self.runs[at] = r;
        }
        // The first of an `or`'s family to leave it ends the other.
        for family in settled {
            for r in &self.runs {
                if r.family == Some(family) {
                    gone.insert(r.seq);
                }
            }
            forks.retain(|f| f.family != Some(family));
        }
        for mut fork in forks {
            fork.seq = self.seq();
            self.runs.push(fork);
        }

        // The run the event opens at the pattern's first step.
        let mut opened: Option<Held> = None;
        if !(self.shape.stnm && consumed) {
            let mut run = self.new_run(e, partition);
            let opens = if self.shape.before {
                run.p = Some(*e);
                e.kind == Kind::S1
            } else {
                match self.shape.anchor {
                    Anchor::None => {
                        run.pos = Pos::InTrend;
                        run.points.push(*e);
                        self.starts_trend(e)
                    }
                    Anchor::Single | Anchor::OrSingles => match self.single_takes(e) {
                        Some(alias) => {
                            Self::anchor_at(&mut run, e, alias);
                            true
                        }
                        None => false,
                    },
                    Anchor::OrSeq => {
                        if self.s_takes(e) {
                            Self::anchor_at(&mut run, e, 's');
                            true
                        } else if self.seq_first(e) {
                            run.pos = Pos::Inside;
                            run.u = Some(*e);
                            true
                        } else {
                            false
                        }
                    }
                    Anchor::And => self.and_takes(&mut run, e),
                }
            };
            if opens {
                opened = Some(run);
            }
        }

        // A: at the pattern's first step, the runs that complete the
        // anchor step take the place of their group's waiting run.
        if at_first_step {
            let mut completers: Vec<(u64, Option<&'static str>)> = self
                .runs
                .iter()
                .filter(|r| r.completed_now && !gone.contains(&r.seq))
                .map(|r| (r.seq, self.sig(r)))
                .collect();
            if let Some(run) = opened
                .as_ref()
                .filter(|r| matches!(r.pos, Pos::Waiting | Pos::InTrend))
            {
                completers.push((run.seq, self.sig(run)));
            }
            let groups: BTreeSet<Option<&'static str>> =
                completers.iter().map(|(_, sig)| *sig).collect();
            let mut leaving: Vec<u64> = Vec::new();
            for group in groups {
                let mine: Vec<u64> = completers
                    .iter()
                    .filter(|(_, sig)| *sig == group)
                    .map(|(seq, _)| *seq)
                    .collect();
                let mut others: Vec<&Held> = self
                    .runs
                    .iter()
                    .filter(|r| {
                        r.partition == partition
                            && !gone.contains(&r.seq)
                            && !mine.contains(&r.seq)
                            && matches!(r.pos, Pos::Waiting | Pos::InTrend)
                            && self.sig(r) == group
                    })
                    .collect();
                // B: the event is of the group; its run past its `within`
                // counts no more, and ends first.
                let mut expired = Vec::new();
                others.retain(|r| {
                    let past = r.deadline.is_some_and(|d| e.secs > d);
                    if past && (!self.is_due(r) || e.kind == Kind::T1) {
                        expired.push((*r).clone());
                    }
                    !past
                });
                let lasting = others.iter().any(|r| !self.waiting_like(r));
                let refuses = others
                    .iter()
                    .any(|r| self.waiting_like(r) && (r.hid || Self::says_nothing(e)));
                let others: Vec<u64> = others.iter().map(|r| r.seq).collect();
                if lasting || refuses {
                    leaving.extend(&mine);
                } else {
                    let last = mine.iter().max().copied();
                    leaving.extend(others);
                    leaving.extend(mine.iter().filter(|seq| Some(**seq) != last));
                }
                for r in expired {
                    if self.is_due(&r) {
                        self.found(&r, None);
                    }
                    leaving.push(r.seq);
                }
            }
            if opened.as_ref().is_some_and(|r| leaving.contains(&r.seq)) {
                opened = None;
            }
            gone.extend(leaving);
        }
        self.runs.retain(|r| !gone.contains(&r.seq));
        self.runs.extend(opened);
    }

    /// The end of the input: the runs whose `within` the latest time read
    /// has passed end, a trend that ends the pattern with its match.
    fn end(&mut self) {
        let runs = std::mem::take(&mut self.runs);
        for r in &runs {
            if r.deadline.is_some_and(|d| self.latest_read > d) && self.is_due(r) {
                self.found(r, None);
            }
        }
        self.runs = runs;
    }

    /// The runs past their anchor step and inside their `within`.
    fn past_anchor(&self) -> usize {
        self.runs
            .iter()
            .filter(|r| matches!(r.pos, Pos::Waiting | Pos::InTrend))
            .filter(|r| r.deadline.is_none_or(|d| d >= self.latest_read))
            .count()
    }
}

/// The matches of `shape` over `input`, by the model, and the runs past
/// the anchor step and inside their `within` that it holds after each event.
fn model(shape: &Shape, input: &[Point]) -> (Vec<Found>, Vec<usize>) {
    let mut model = Model::new(shape);
    let mut past = Vec::new();
    for e in input {
        model.offer(e);
        past.push(model.past_anchor());
    }
    model.end();
    let mut found = model.found;
    found.sort();
    (found, past)
}

// ------------------------------------------- the model on the cases named

/// A shape with an anchor step and nothing else: no step before it, a T1
/// `s`, `.increasing(v)`, ending the pattern, no key.
fn plain(anchor: Anchor) -> Shape {
    Shape {
        before: false,
        anchor,
        s_kind: Kind::T1,
        anchor_if: AnchorIf::None,
        seq_from_t: false,
        negation: false,
        trend: Trend::Increasing,
        part: Part::None,
        after: After::Nothing,
        keys: Keys::None,
        within: None,
        lag: None,
        stnm: false,
    }
}

/// An event of `kind` numbered `i` at second `secs`, of group `a`, with
/// `v` (none when `None`) and `ok` 1.
fn pt(kind: Kind, i: i64, secs: i64, v: Option<i64>) -> Point {
    Point {
        kind,
        i,
        g: "a",
        meta: false,
        v: v.map_or(Val::Missing, Val::Int),
        ok: 1,
        secs,
    }
}

/// A T1 numbered and stamped `i`, with `v`.
fn t1(i: i64, v: i64) -> Point {
    pt(Kind::T1, i, i, Some(v))
}

fn found(f: impl FnOnce(&mut Found)) -> Found {
    let mut found = Found::default();
    f(&mut found);
    found.last = found.ts.last().copied();
    found
}

/// The cases of a review of the rule (F1 to F6) and the rule's own
/// examples, through the model, in its types: each gives the answer the
/// rule gives.
#[test]
fn the_model_gives_the_rule_s_answers() {
    // F1: an event another alternative takes, or one the anchor's
    // condition refuses, moves no base.
    let (got, _) = model(
        &plain(Anchor::OrSeq),
        &[t1(1, 5), pt(Kind::U2, 2, 2, None), t1(3, 7), t1(4, 0)],
    );
    assert_eq!(
        got,
        [found(|f| {
            f.s = Some(1);
            f.ts = vec![3];
        })]
    );
    let shape = Shape {
        anchor_if: AnchorIf::Above3,
        seq_from_t: true,
        ..plain(Anchor::OrSeq)
    };
    let (got, _) = model(&shape, &[t1(1, 5), t1(2, 1), t1(3, 6), t1(4, 0)]);
    assert_eq!(
        got,
        [found(|f| {
            f.s = Some(1);
            f.ts = vec![3];
        })]
    );
    // At the first step, the sequence completes the anchor step and
    // takes the waiting run's place.
    let (got, _) = model(
        &plain(Anchor::OrSeq),
        &[
            t1(1, 5),
            pt(Kind::U2, 2, 2, None),
            pt(Kind::X2, 3, 3, Some(6)),
            t1(4, 7),
            t1(5, 0),
        ],
    );
    assert_eq!(
        got,
        [found(|f| {
            f.u = Some(2);
            f.y = Some(3);
            f.ts = vec![4];
        })]
    );
    // F2: a key on a field path keeps the groups apart.
    let keyed = |path| Shape {
        trend: Trend::Written,
        after: After::Step,
        keys: Keys::Condition {
            of: KeyOf::Anchor,
            path,
            keyed_step: false,
        },
        ..plain(Anchor::Single)
    };
    let mut two_groups: Vec<Point> = [("a", 1), ("b", 1), ("a", 2), ("b", 2), ("a", 3), ("b", 3)]
        .iter()
        .enumerate()
        .map(|(k, (g, v))| Point {
            g,
            meta: true,
            ..t1(k as i64 + 1, *v)
        })
        .collect();
    two_groups.push(pt(Kind::U1, 7, 7, None));
    let both = vec![
        found(|f| {
            f.s = Some(1);
            f.ts = vec![3, 5];
            f.x = Some(7);
        }),
        found(|f| {
            f.s = Some(2);
            f.ts = vec![4, 6];
            f.x = Some(7);
        }),
    ];
    assert_eq!(model(&keyed(false), &two_groups).0, both);
    assert_eq!(model(&keyed(true), &two_groups).0, both);
    // F3: past the first step, either alternative of an `or` of single
    // steps moves the base; at the first step, the same.
    let or_of_others = |before| Shape {
        before,
        s_kind: Kind::S3,
        ..plain(Anchor::OrSingles)
    };
    let (got, _) = model(
        &or_of_others(true),
        &[
            pt(Kind::S1, 0, 0, None),
            pt(Kind::S3, 1, 1, Some(10)),
            pt(Kind::S2, 2, 2, Some(5)),
            t1(3, 7),
            t1(4, 0),
        ],
    );
    assert_eq!(
        got,
        [found(|f| {
            f.p = Some(0);
            f.r = Some(2);
            f.ts = vec![3];
        })]
    );
    let (got, _) = model(
        &or_of_others(false),
        &[
            pt(Kind::S3, 1, 1, Some(10)),
            pt(Kind::S2, 2, 2, Some(5)),
            t1(3, 7),
            t1(4, 0),
        ],
    );
    assert_eq!(
        got,
        [found(|f| {
            f.r = Some(2);
            f.ts = vec![3];
        })]
    );
    // F4: a run past its `within` ends at its group's next event.
    let other_anchor = Shape {
        s_kind: Kind::S3,
        within: Some(3),
        ..plain(Anchor::Single)
    };
    let mut input = vec![t1(0, 0)];
    input.extend((1..=80).map(|k| pt(Kind::S3, k, k * 5, Some(0))));
    let (got, past) = model(&other_anchor, &input);
    assert_eq!(got, []);
    assert!(past.iter().all(|&n| n <= 1), "{past:?}");
    let lagging = Shape {
        within: Some(3),
        lag: Some(10),
        ..plain(Anchor::Single)
    };
    let stamped = |i, secs, v| pt(Kind::T1, i, secs, Some(v));
    let (got, past) = model(
        &lagging,
        &[
            stamped(1, 0, 1),
            stamped(2, 1, 2),
            stamped(3, 5, 3),
            stamped(4, 2, 4),
            stamped(5, 6, 5),
            stamped(6, 7, 0),
        ],
    );
    assert_eq!(
        got,
        [
            found(|f| {
                f.s = Some(1);
                f.ts = vec![2];
            }),
            found(|f| {
                f.s = Some(3);
                f.ts = vec![5];
            }),
        ]
    );
    assert!(past.iter().all(|&n| n <= 1), "{past:?}");
    // F5: a reading without `v` that `ok == 2` takes is in the trend.
    let either = Shape {
        trend: Trend::WrittenOr,
        after: After::Step,
        ..plain(Anchor::Single)
    };
    let (got, _) = model(
        &either,
        &[
            t1(1, 5),
            t1(2, 6),
            Point {
                v: Val::Missing,
                ok: 2,
                ..t1(3, 0)
            },
            t1(4, 7),
            pt(Kind::U1, 5, 5, None),
        ],
    );
    assert_eq!(
        got,
        [found(|f| {
            f.s = Some(1);
            f.ts = vec![2, 3];
            f.x = Some(5);
        })]
    );
    // F6: an `and` before the trend, one match for one rise; a second rise
    // without a new U2 gives none.
    let mut input: Vec<Point> = (0..6).map(|i| t1(i, 20 - i)).collect();
    input.push(pt(Kind::U2, 6, 6, None));
    input.extend([t1(7, 30), t1(8, 31), t1(9, 0)]);
    let one = vec![found(|f| {
        f.s = Some(5);
        f.u = Some(6);
        f.ts = vec![7, 8];
    })];
    assert_eq!(model(&plain(Anchor::And), &input).0, one);
    input.extend([t1(10, 1), t1(11, 2), t1(12, 0)]);
    assert_eq!(model(&plain(Anchor::And), &input).0, one);
    // Past the first step, an `or` that holds a sequence, and an `and`,
    // keep their first completion as the base: the limit's examples.
    let past_first = |anchor| Shape {
        before: true,
        s_kind: Kind::S3,
        ..plain(anchor)
    };
    let (got, _) = model(
        &past_first(Anchor::OrSeq),
        &[
            pt(Kind::S1, 0, 0, None),
            pt(Kind::S3, 1, 1, Some(10)),
            pt(Kind::U2, 2, 2, None),
            pt(Kind::X2, 3, 3, Some(5)),
            t1(4, 7),
            t1(5, 0),
        ],
    );
    assert_eq!(got, []);
    let (got, _) = model(
        &past_first(Anchor::And),
        &[
            pt(Kind::S1, 0, 0, None),
            pt(Kind::S3, 1, 1, Some(10)),
            pt(Kind::U2, 2, 2, Some(1)),
            pt(Kind::S3, 3, 3, Some(4)),
            pt(Kind::U2, 4, 4, Some(5)),
            t1(5, 6),
            t1(6, 0),
        ],
    );
    assert_eq!(
        got,
        [found(|f| {
            f.p = Some(0);
            f.s = Some(1);
            f.u = Some(2);
            f.ts = vec![5];
        })]
    );
}

// --------------------------------------------------- against the engine

fn int(v: Option<&Value>) -> Option<i64> {
    match v {
        Some(Value::Int(n)) => Some(*n),
        _ => None,
    }
}

/// The matches the engine gave, as the model writes them.
fn engine_found(out: &[Event]) -> Vec<Found> {
    let mut found: Vec<Found> = out
        .iter()
        .filter(|e| &*e.event_type == "R")
        .map(|e| {
            let ts = match e.get("ts") {
                Some(Value::Array(items)) => items.iter().filter_map(|v| int(Some(v))).collect(),
                other => panic!("ts: {other:?}"),
            };
            Found {
                p: int(e.get("p")),
                s: int(e.get("s")),
                r: int(e.get("r")),
                u: int(e.get("u")),
                y: int(e.get("y")),
                ts,
                last: int(e.get("last")),
                x: int(e.get("x")),
                w: int(e.get("w")),
                z: int(e.get("z")),
            }
        })
        .collect();
    found.sort();
    found
}

/// By state of the pattern's automaton, whether a run there is past its
/// anchor step: at the trend, or at a state the trend follows (the end of
/// the anchor step, an absence before the trend).
fn past_anchor_states(src: &str) -> Vec<bool> {
    let program = varpulis_parser::parse(src).unwrap_or_else(|e| panic!("{src}: {e}"));
    let expr = program
        .statements
        .into_iter()
        .find_map(|s| match s.node {
            Stmt::PatternDecl { expr, .. } => Some(expr),
            _ => None,
        })
        .expect("a pattern declaration");
    let engine = SaseEngine::new(compile_sase_pattern_expr(&expr, None).expect("compiles"));
    let nfa = engine.nfa();
    let to_trend = |state: usize| {
        nfa.states[state]
            .transitions
            .iter()
            .any(|&next| nfa.states[next].is_greedy)
    };
    nfa.states
        .iter()
        .enumerate()
        .map(|(id, state)| {
            state.is_greedy
                || to_trend(id)
                || state
                    .negation_info
                    .as_ref()
                    .is_some_and(|info| to_trend(info.continue_state))
        })
        .collect()
}

/// The runs the program's pattern holds past its anchor step and inside
/// their `within`: one whose deadline the latest time read has passed waits
/// only for events stamped before that time.
fn past_anchor_held(engine: &Engine, states: &[bool]) -> usize {
    engine
        .create_checkpoint()
        .sase_states
        .values()
        .map(|s| {
            s.active_runs
                .iter()
                .chain(s.partitioned_runs.values().flatten())
                .filter(|r| states.get(r.current_state).copied().unwrap_or(false))
                .filter(|r| {
                    let deadline = r.event_time_deadline_ms.zip(s.max_timestamp_ms);
                    deadline.is_none_or(|(deadline, latest)| deadline >= latest)
                })
                .count()
        })
        .sum()
}

/// The rule, written apart from the engine ([`Model`]), against the engine,
/// over patterns drawn from every shape the rule names ([`Shape`]): a step
/// before the anchor step or not; an anchor step of one step, an `or` of
/// single steps, an `or` that holds a sequence (starting with the trend's
/// type or another), an `and`, of the trend's type or another, with a
/// condition or not, or no anchor; an absence before the trend or not;
/// `.increasing()`, `.decreasing()` or a `where` that reads the closure's
/// alias, alone or under `or`, with a part beside the comparison or not;
/// ending the pattern, or followed by a step or by a drop past the anchor, after
/// `each` or not, or by an `or` that one of them begins or ends;
/// without keys, by `partition by`, or by a key on a field or a field path
/// of the anchor, of the closure's own alias, of the step before the anchor
/// step or of the anchor step's other part; with `within` or not, under a
/// watermark that lets events arrive late or not; under the default or
/// `.stnm()`. Inputs of up to 17 events of two groups, with values that
/// repeat, readings without `v` or with a `null` one, events without the
/// key's path, gaps that `within` reaches and events stamped before others
/// (with `within`, by no more than the watermark's lag), one input in six
/// with a rise longer than what a trend lists, fed one event at
/// a time or in one batch. One event at a time, the runs past their anchor
/// step and inside their `within` are those of the model, fewer once the
/// clock has ended some.
/// `VARPULIS_TREND_MODEL_INPUTS` sets the number of inputs.
#[test]
fn the_engine_gives_what_the_rule_gives() {
    let inputs: usize = std::env::var("VARPULIS_TREND_MODEL_INPUTS")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(3000);
    let mut rng = Rng(0x005e_ed0f_2a3b_4c5d);
    let mut programs = BTreeSet::new();
    let (mut events, mut matches, mut late, mut silent, mut long) = (0, 0, 0, 0, 0);
    let (mut each, mut or) = (0, 0);
    let mut failures = Vec::new();
    for n in 0..inputs {
        let shape = Shape::drawn(&mut rng);
        let src = shape.source();
        let input = generated(&mut rng, &shape, n % 12 < 2);
        let program = varpulis_parser::parse(&src).unwrap_or_else(|e| panic!("{e:?}\n{src}"));
        let mut engine = Engine::new_sync();
        engine
            .load(&program)
            .unwrap_or_else(|e| panic!("{e}\n{src}"));
        let (wanted, past) = model(&shape, &input);
        let events_in: Vec<Event> = input.iter().map(Point::event).collect();
        let mut out = Vec::new();
        if n % 2 == 0 {
            let states = past_anchor_states(&src);
            for (k, e) in events_in.into_iter().enumerate() {
                out.extend(engine.process_batch_sync_collect(vec![e]).unwrap());
                let held = past_anchor_held(&engine, &states);
                let fits = if shape.within.is_none() {
                    held == past[k]
                } else {
                    held <= past[k]
                };
                if !fits && failures.len() < 5 {
                    failures.push(format!(
                        "{src}input {input:?}\n{held} runs past the anchor step after \
                         event {k}, the model {}\n",
                        past[k]
                    ));
                }
            }
        } else {
            out.extend(engine.process_batch_sync_collect(events_in).unwrap());
        }
        engine.flush_end_of_input_sync().unwrap();
        out.extend(engine.take_collected_outputs());
        let got = engine_found(&out);
        events += input.len();
        matches += wanted.len();
        each += usize::from(shape.after.is_each()) * wanted.len();
        or += usize::from(shape.after.is_or()) * wanted.len();
        let past_the_list = |found: &&Found| found.last != found.ts.last().copied();
        long += wanted.iter().filter(past_the_list).count();
        let mut latest = i64::MIN;
        for p in &input {
            late += usize::from(p.secs < latest);
            latest = latest.max(p.secs);
            silent += usize::from(Model::says_nothing(p));
        }
        if got != wanted && failures.len() < 5 {
            failures.push(format!(
                "{src}input {input:?}\nengine {got:?}\nmodel  {wanted:?}\n"
            ));
        }
        programs.insert(src);
    }
    eprintln!(
        "{} programs, {inputs} inputs, {events} events ({late} stamped before an earlier \
         one, {silent} readings without a value), {matches} matches, {long} of a trend \
         longer than it lists, {each} of a step after `each` and {or} of an `or`",
        programs.len()
    );
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
