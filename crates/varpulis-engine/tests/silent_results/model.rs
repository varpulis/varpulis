//! The subset of VPL the harness generates: values, events, expressions and
//! one stream per program, each rendered to the text the engine compiles.

use std::collections::BTreeMap;
use std::fmt::Write as _;

/// The first event's time, in epoch milliseconds. Not a round number, so no
/// window boundary falls on one by accident.
pub const T0: i64 = 1_700_000_000_123;

#[derive(Clone, Debug, PartialEq)]
pub enum Val {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
    /// What the oracle never produces: an array or object in an emit.
    Other(String),
}

impl Val {
    pub fn num(&self) -> Option<f64> {
        match self {
            Self::Int(i) => Some(*i as f64),
            Self::Float(f) => Some(*f),
            _ => None,
        }
    }

    /// The literal as VPL text.
    pub fn vpl(&self) -> String {
        match self {
            Self::Null => "null".to_string(),
            Self::Bool(b) => b.to_string(),
            Self::Int(i) if *i < 0 => format!("({i})"),
            Self::Int(i) => i.to_string(),
            Self::Float(f) if *f < 0.0 => format!("({f:?})"),
            Self::Float(f) => format!("{f:?}"),
            Self::Str(s) => format!("\"{s}\""),
            Self::Other(s) => s.clone(),
        }
    }

    pub fn json(&self) -> String {
        match self {
            Self::Null => "null".to_string(),
            Self::Bool(b) => b.to_string(),
            Self::Int(i) => i.to_string(),
            Self::Float(f) => format!("{f:?}"),
            Self::Str(s) => format!("\"{s}\""),
            Self::Other(s) => s.clone(),
        }
    }

    /// A text two equal values share: numbers by value, so `3` and `3.0`
    /// compare equal (the docs say that numeric aggregates are floats, and that
    /// the two are one number; whether an emit prints `3` or `3.0` is not a
    /// result).
    pub fn canon(&self) -> String {
        match self {
            Self::Int(_) | Self::Float(_) => {
                let f = self.num().unwrap_or(0.0);
                if f == 0.0 {
                    "n:0".to_string()
                } else {
                    format!("n:{f:.9e}")
                }
            }
            other => other.json(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Ev {
    pub ty: String,
    /// Event time, epoch milliseconds.
    pub ts: i64,
    pub fields: BTreeMap<String, Val>,
}

impl Ev {
    pub fn json(&self) -> String {
        let mut out = format!("{{\"event_type\":\"{}\",\"ts\":{}", self.ty, self.ts);
        for (k, v) in &self.fields {
            let _ = write!(out, ",\"{k}\":{}", v.json());
        }
        out.push('}');
        out
    }

    /// The event as a line of an `.evt` file, timed from [`T0`].
    pub fn evt(&self) -> String {
        let mut out = format!("@{}ms {} {{ ", self.ts - T0, self.ty);
        let mut first = true;
        for (k, v) in &self.fields {
            if !first {
                out.push_str(", ");
            }
            first = false;
            let _ = write!(out, "{k}: {}", v.json());
        }
        out.push_str(" }");
        out
    }
}

/// Ways of writing the same program. Every field left at its default
/// gives the plain text; each one set gives a text the documentation says
/// means the same.
#[derive(Clone, Copy, Debug, Default)]
pub struct Style {
    /// `'p'` for `"p"` (types.md: both are strings; no escapes in either).
    pub single_quotes: bool,
    /// `s.contains("p")` for `contains(s, "p")` (builtins.md: "Available as
    /// both functions and methods").
    pub methods: bool,
    /// `b > a` for `a < b`, `b == a` for `a == b`, `q and p` for `p and q`.
    pub commuted: bool,
    /// `.stam()` and `.each()` written out (sase-patterns.md: the defaults).
    pub explicit_modes: bool,
    /// A sequence as a `pattern` declaration and a stream that reads it
    /// ("Both compile to the same NFA engine").
    pub named_pattern: bool,
    /// The `.where()`s of a filter joined with `and` in one.
    pub merged_where: bool,
    /// `.partition_by(e0.k)` for `.partition_by(k)`
    /// (windows-aggregations.md: "means the same thing").
    pub alias_partition: bool,
    /// Every alias renamed.
    pub renamed: bool,
    /// Every literal number of a filter read from a `const`.
    pub constants: bool,
}

fn alias_text(alias: &str, st: &Style) -> String {
    if st.renamed {
        format!("zq_{alias}")
    } else {
        alias.to_string()
    }
}

fn lit_text(v: &Val, st: &Style) -> String {
    match v {
        Val::Str(s) if st.single_quotes => format!("'{s}'"),
        Val::Int(_) | Val::Float(_) if st.constants => const_name(v),
        other => other.vpl(),
    }
}

fn flipped(op: &'static str) -> &'static str {
    match op {
        "<" => ">",
        "<=" => ">=",
        ">" => "<",
        ">=" => "<=",
        other => other,
    }
}

#[derive(Clone, Debug)]
pub enum Ex {
    /// A field of the event being judged.
    Field(String),
    /// `alias.field`.
    Alias(String, String),
    Lit(Val),
    Cmp(&'static str, Box<Ex>, Box<Ex>),
    Arith(&'static str, Box<Ex>, Box<Ex>),
    And(Box<Ex>, Box<Ex>),
    Or(Box<Ex>, Box<Ex>),
    Not(Box<Ex>),
    Call(&'static str, Vec<Ex>),
    /// `e in [..]`, or `e not in [..]` when the flag is set.
    In(Box<Ex>, Vec<Val>, bool),
}

impl Ex {
    /// Whether the expression reads `alias.field` for this alias.
    pub fn reads(&self, alias: &str) -> bool {
        match self {
            Self::Field(_) | Self::Lit(_) => false,
            Self::Alias(a, _) => a == alias,
            Self::Cmp(_, l, r) | Self::Arith(_, l, r) | Self::And(l, r) | Self::Or(l, r) => {
                l.reads(alias) || r.reads(alias)
            }
            Self::Not(e) | Self::In(e, _, _) => e.reads(alias),
            Self::Call(_, args) => args.iter().any(|a| a.reads(alias)),
        }
    }

    pub fn vpl(&self) -> String {
        self.text(&Style::default())
    }

    /// Fully parenthesised, so the text says the tree whatever the
    /// precedence rules are.
    pub fn text(&self, st: &Style) -> String {
        match self {
            Self::Field(f) => f.clone(),
            Self::Alias(a, f) => format!("{}.{f}", alias_text(a, st)),
            Self::Lit(v) => lit_text(v, st),
            Self::Cmp(op, l, r) if st.commuted => {
                format!("{} {} {}", r.atom(st), flipped(op), l.atom(st))
            }
            Self::Cmp(op, l, r) | Self::Arith(op, l, r) => {
                format!("{} {op} {}", l.atom(st), r.atom(st))
            }
            Self::And(l, r) if st.commuted => format!("{} and {}", r.atom(st), l.atom(st)),
            Self::Or(l, r) if st.commuted => format!("{} or {}", r.atom(st), l.atom(st)),
            Self::And(l, r) => format!("{} and {}", l.atom(st), r.atom(st)),
            Self::Or(l, r) => format!("{} or {}", l.atom(st), r.atom(st)),
            Self::Not(e) => format!("not ({})", e.text(st)),
            Self::Call(name, args) => {
                let method = st.methods
                    && matches!(
                        *name,
                        "contains" | "starts_with" | "ends_with" | "lower" | "upper" | "len"
                    );
                let texts: Vec<String> = args.iter().map(|a| a.text(st)).collect();
                if method {
                    format!("{}.{name}({})", args[0].atom(st), texts[1..].join(", "))
                } else {
                    format!("{name}({})", texts.join(", "))
                }
            }
            Self::In(e, list, negated) => {
                let list: Vec<String> = list.iter().map(|v| lit_text(v, st)).collect();
                let op = if *negated { "not in" } else { "in" };
                format!("{} {op} [{}]", e.atom(st), list.join(", "))
            }
        }
    }

    fn atom(&self, st: &Style) -> String {
        match self {
            Self::Field(_) | Self::Alias(..) | Self::Call(..) => self.text(st),
            Self::Lit(_) => self.text(st),
            _ => format!("({})", self.text(st)),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Step {
    pub ty: String,
    pub pred: Option<Ex>,
    pub alias: String,
}

impl Step {
    fn text(&self, st: &Style) -> String {
        let mut out = self.ty.clone();
        if let Some(p) = &self.pred {
            // A step's `where` has its own grammar, which refuses a method
            // call: loud, so not this harness's business.
            let st = Style {
                methods: false,
                ..*st
            };
            let _ = write!(out, " where {}", p.text(&st));
        }
        let _ = write!(out, " as {}", alias_text(&self.alias, st));
        out
    }
}

#[derive(Clone, Debug)]
pub enum Agg {
    Count,
    Sum(String),
    Avg(String),
    Min(String),
    Max(String),
    First(String),
    Last(String),
    CountDistinct(String),
    Stddev(String),
    Median(String),
    /// `percentile(field, q)`, `q` in hundredths.
    Percentile(String, u32),
}

impl Agg {
    fn text(&self, st: &Style) -> String {
        match self {
            Self::Count => "count()".to_string(),
            Self::Sum(f) => format!("sum({f})"),
            Self::Avg(f) => format!("avg({f})"),
            Self::Min(f) => format!("min({f})"),
            Self::Max(f) => format!("max({f})"),
            Self::First(f) => format!("first({f})"),
            Self::Last(f) => format!("last({f})"),
            // windows-aggregations.md: "`distinct(field)` /
            // `count_distinct(field)`".
            Self::CountDistinct(f) if st.methods => format!("count(distinct({f}))"),
            Self::CountDistinct(f) => format!("count_distinct({f})"),
            Self::Stddev(f) => format!("stddev({f})"),
            // "`median(field)`: Shorthand for the 50th percentile";
            // "`p50(field)` (equivalent to `percentile(field, 0.5)`)".
            Self::Median(f) if st.methods => format!("p50({f})"),
            Self::Median(f) => format!("median({f})"),
            Self::Percentile(f, 50) if st.methods => format!("median({f})"),
            Self::Percentile(f, 95) if st.methods => format!("p95({f})"),
            Self::Percentile(f, 99) if st.methods => format!("p99({f})"),
            Self::Percentile(f, q) => format!("percentile({f}, 0.{q:02})"),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Win {
    /// Tumbling, milliseconds.
    Time(i64),
    /// Tumbling, events.
    Count(usize),
    /// Sliding: size and slide, milliseconds.
    SlidingTime(i64, i64),
    /// Sliding: size and slide, events.
    SlidingCount(usize, usize),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Emission {
    Default,
    Each,
    Longest,
    /// `.subsets()`: one match per non-empty subset of the closure.
    Subsets,
}

/// What an emit reads from a closure `all B as b`.
#[derive(Clone, Debug)]
pub enum KEmit {
    Expr(Ex),
    Count(String),
    Sum(String, String),
    Min(String, String),
    Max(String, String),
    First(String, String),
    Last(String, String),
}

impl KEmit {
    fn text(&self, st: &Style) -> String {
        let a = |a: &String| alias_text(a, st);
        match self {
            Self::Expr(e) => e.text(st),
            // sase-patterns.md: "`b.LEN` or `count(b)`".
            Self::Count(al) if st.methods => format!("{}.LEN", a(al)),
            Self::Count(al) => format!("count({})", a(al)),
            Self::Sum(al, f) => format!("sum({}.{f})", a(al)),
            Self::Min(al, f) => format!("min({}.{f})", a(al)),
            Self::Max(al, f) => format!("max({}.{f})", a(al)),
            // "`b[0].field` / `first(b).field`".
            Self::First(al, f) if st.methods => format!("{}[0].{f}", a(al)),
            Self::First(al, f) => format!("first({}).{f}", a(al)),
            // "`b.id`: Field of the B of the match", the last that it holds.
            Self::Last(al, f) if st.methods => format!("{}.{f}", a(al)),
            Self::Last(al, f) => format!("last({}).{f}", a(al)),
        }
    }
}

#[derive(Clone, Debug)]
pub enum Prog {
    /// `stream S = T.where(..).where(..).emit(..)`
    Filter {
        src: String,
        preds: Vec<Ex>,
        emit: Vec<(String, Ex)>,
    },
    /// `stream S = A as a -> B where .. as b .within(..)`
    Seq {
        steps: Vec<Step>,
        within: Option<i64>,
        partition: Option<String>,
        /// `.not(T)`: an event of this type cancels the runs in flight.
        cancel: Option<String>,
        emit: Vec<(String, Ex)>,
    },
    /// `stream S = A as a -> all B as b [-> C as c]`
    Kleene {
        first: Step,
        all: Step,
        last: Option<Step>,
        mode: Emission,
        within: Option<i64>,
        partition: Option<String>,
        emit: Vec<(String, KEmit)>,
    },
    /// `stream S = T.where(..).partition_by(..).window(..).aggregate(..).where(..).emit(..)`
    Window {
        src: String,
        pred: Option<Ex>,
        partition: Option<String>,
        win: Win,
        aggs: Vec<(String, Agg)>,
        having: Option<Ex>,
        emit: Vec<String>,
    },
    /// `pattern P = A as a -> NOT B where .. [-> C as c] within ..`
    Absence {
        first: Step,
        /// The forbidden event: its alias is unused.
        not: Step,
        then: Option<Step>,
        within: i64,
        partition: Option<String>,
        emit: Vec<(String, Ex)>,
    },
    /// `pattern P = A as a -> (B as e or C as e) [-> D as d] within ..`
    Either {
        first: Step,
        alts: Vec<Step>,
        then: Option<Step>,
        within: Option<i64>,
        emit: Vec<(String, Ex)>,
    },
}

fn emit_text(emit: &[(String, Ex)], st: &Style) -> String {
    let items: Vec<String> = emit
        .iter()
        .map(|(n, e)| format!("{n}: {}", e.text(st)))
        .collect();
    format!("    .emit({})\n", items.join(", "))
}

pub fn ms(d: i64) -> String {
    format!("{d}ms")
}

/// The name a number is read under with [`Style::constants`].
fn const_name(v: &Val) -> String {
    format!("K_{}", v.json().replace('-', "m").replace('.', "p"))
}

/// The declarations of the constants `text` reads.
fn const_decls(text: &str) -> String {
    let mut names: Vec<&str> = text
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .filter(|w| w.starts_with("K_"))
        .collect();
    names.sort_unstable();
    names.dedup();
    let mut out = String::new();
    for name in names {
        let value = name[2..].replace('m', "-").replace('p', ".");
        let _ = writeln!(out, "const {name} = {value}");
    }
    out
}

impl Prog {
    /// The types whose events can reach the stream.
    pub fn types(&self) -> Vec<String> {
        let mut out: Vec<String> = match self {
            Self::Filter { src, .. } | Self::Window { src, .. } => vec![src.clone()],
            Self::Seq { steps, cancel, .. } => steps
                .iter()
                .map(|s| s.ty.clone())
                .chain(cancel.clone())
                .collect(),
            Self::Kleene {
                first, all, last, ..
            } => [Some(first), Some(all), last.as_ref()]
                .into_iter()
                .flatten()
                .map(|s| s.ty.clone())
                .collect(),
            Self::Absence {
                first, not, then, ..
            } => [Some(first), Some(not), then.as_ref()]
                .into_iter()
                .flatten()
                .map(|s| s.ty.clone())
                .collect(),
            Self::Either {
                first, alts, then, ..
            } => std::iter::once(first)
                .chain(alts)
                .chain(then)
                .map(|s| s.ty.clone())
                .collect(),
        };
        out.sort();
        out.dedup();
        out
    }

    /// The program text, its one stream named `name`.
    pub fn vpl(&self, name: &str) -> String {
        self.text(name, &Style::default())
    }

    /// The program text written the `st` way.
    pub fn text(&self, name: &str, st: &Style) -> String {
        let body = self.body(name, st);
        if st.constants {
            format!("{}\n{body}", const_decls(&body))
        } else {
            body
        }
    }

    fn body(&self, name: &str, st: &Style) -> String {
        let mut out = String::new();
        // A sequence's head: inline in the stream, or a pattern the stream
        // reads. `ops` are the `.within()`/`.partition_by()` of the inline
        // form, `clauses` the same as a pattern's `within`/`partition by`.
        let head =
            |out: &mut String, chain: &str, within: Option<i64>, partition: Option<&String>| {
                if st.named_pattern {
                    let _ = write!(out, "pattern P_{name} =\n    {chain}");
                    if let Some(w) = within {
                        let _ = write!(out, "\n    within {}", ms(w));
                    }
                    if let Some(p) = partition {
                        let _ = write!(out, "\n    partition by {p}");
                    }
                    let _ = writeln!(out, "\n\nstream {name} = P_{name}");
                } else {
                    let _ = writeln!(out, "stream {name} = {chain}");
                    if let Some(w) = within {
                        let _ = writeln!(out, "    .within({})", ms(w));
                    }
                    if let Some(p) = partition {
                        let _ = writeln!(out, "    .partition_by({p})");
                    }
                }
            };
        match self {
            Self::Filter { src, preds, emit } => {
                let _ = writeln!(out, "stream {name} = {src}");
                if st.merged_where && preds.len() > 1 {
                    let all: Vec<String> =
                        preds.iter().map(|p| format!("({})", p.text(st))).collect();
                    let _ = writeln!(out, "    .where({})", all.join(" and "));
                } else {
                    for p in preds {
                        let _ = writeln!(out, "    .where({})", p.text(st));
                    }
                }
                out.push_str(&emit_text(emit, st));
            }
            Self::Seq {
                steps,
                within,
                partition,
                cancel,
                emit,
            } => {
                let chain: Vec<String> = steps.iter().map(|s| s.text(st)).collect();
                let key = partition.as_ref().map(|p| {
                    if st.alias_partition && !st.named_pattern {
                        format!("{}.{p}", alias_text(&steps[0].alias, st))
                    } else {
                        p.clone()
                    }
                });
                head(&mut out, &chain.join("\n    -> "), *within, key.as_ref());
                if let Some(c) = cancel {
                    let _ = writeln!(out, "    .not({c})");
                }
                if st.explicit_modes {
                    out.push_str("    .stam()\n");
                }
                out.push_str(&emit_text(emit, st));
            }
            Self::Kleene {
                first,
                all,
                last,
                mode,
                within,
                partition,
                emit,
            } => {
                let mut chain = format!("{}\n    -> all {}", first.text(st), all.text(st));
                if let Some(l) = last {
                    let _ = write!(chain, "\n    -> {}", l.text(st));
                }
                head(&mut out, &chain, *within, partition.as_ref());
                if st.explicit_modes {
                    out.push_str("    .stam()\n");
                }
                match mode {
                    Emission::Default if st.explicit_modes => out.push_str("    .each()\n"),
                    Emission::Default => {}
                    Emission::Each => out.push_str("    .each()\n"),
                    Emission::Longest => out.push_str("    .longest()\n"),
                    Emission::Subsets => out.push_str("    .subsets()\n"),
                }
                let items: Vec<String> = emit
                    .iter()
                    .map(|(n, e)| format!("{n}: {}", e.text(st)))
                    .collect();
                let _ = writeln!(out, "    .emit({})", items.join(", "));
            }
            Self::Window {
                src,
                pred,
                partition,
                win,
                aggs,
                having,
                emit,
            } => {
                let _ = writeln!(out, "stream {name} = {src}");
                if let Some(p) = pred {
                    let _ = writeln!(out, "    .where({})", p.text(st));
                }
                if let Some(p) = partition {
                    let _ = writeln!(out, "    .partition_by({p})");
                }
                let _ = match win {
                    Win::Time(d) => writeln!(out, "    .window({})", ms(*d)),
                    Win::Count(n) => writeln!(out, "    .window({n})"),
                    Win::SlidingTime(d, s) => {
                        writeln!(out, "    .window({}, sliding: {})", ms(*d), ms(*s))
                    }
                    Win::SlidingCount(n, s) => writeln!(out, "    .window({n}, sliding: {s})"),
                };
                let items: Vec<String> = aggs
                    .iter()
                    .map(|(n, a)| format!("{n}: {}", a.text(st)))
                    .collect();
                let _ = writeln!(out, "    .aggregate({})", items.join(", "));
                if let Some(h) = having {
                    let _ = writeln!(out, "    .where({})", h.text(st));
                }
                let items: Vec<String> = emit.iter().map(|n| format!("{n}: {n}")).collect();
                let _ = writeln!(out, "    .emit({})", items.join(", "));
            }
            Self::Absence {
                first,
                not,
                then,
                within,
                partition,
                emit,
            } => {
                let _ = write!(
                    out,
                    "pattern P_{name} =\n    {}\n    -> NOT {}",
                    first.text(st),
                    not.ty
                );
                if let Some(p) = &not.pred {
                    let _ = write!(out, " where {}", p.text(st));
                }
                if let Some(t) = then {
                    let _ = write!(out, "\n    -> {}", t.text(st));
                }
                let _ = write!(out, "\n    within {}", ms(*within));
                if let Some(p) = partition {
                    let _ = write!(out, "\n    partition by {p}");
                }
                let _ = writeln!(out, "\n\nstream {name} = P_{name}");
                out.push_str(&emit_text(emit, st));
            }
            Self::Either {
                first,
                alts,
                then,
                within,
                emit,
            } => {
                let alts: Vec<String> = alts.iter().map(|s| s.text(st)).collect();
                let _ = write!(
                    out,
                    "pattern P_{name} =\n    {}\n    -> ({})",
                    first.text(st),
                    alts.join("\n        or ")
                );
                if let Some(t) = then {
                    let _ = write!(out, "\n    -> {}", t.text(st));
                }
                if let Some(w) = within {
                    let _ = write!(out, "\n    within {}", ms(*w));
                }
                let _ = writeln!(out, "\n\nstream {name} = P_{name}");
                out.push_str(&emit_text(emit, st));
            }
        }
        out
    }
}

/// One emitted record: the stream and its fields, without the time.
#[derive(Clone, Debug, PartialEq)]
pub struct Rec {
    pub stream: String,
    pub fields: BTreeMap<String, Val>,
}

impl Rec {
    pub fn canon(&self) -> String {
        let mut out = format!("{} {{", self.stream);
        for (k, v) in &self.fields {
            let _ = write!(out, " {k}={}", v.canon());
        }
        out.push_str(" }");
        out
    }
}

/// What a run emitted: one list per event fed, in order, then one for the
/// end of the input.
pub type Trace = Vec<Vec<Rec>>;

/// The records of each step as sorted texts: the order of the emits one
/// event causes is not a documented result, their set is.
pub fn canon_trace(trace: &Trace) -> Vec<Vec<String>> {
    trace
        .iter()
        .map(|step| {
            let mut texts: Vec<String> = step.iter().map(Rec::canon).collect();
            texts.sort();
            texts
        })
        .collect()
}

/// Every record of the run, whenever it came, sorted.
pub fn canon_bag(trace: &Trace) -> Vec<String> {
    let mut texts: Vec<String> = trace.iter().flatten().map(Rec::canon).collect();
    texts.sort();
    texts
}
