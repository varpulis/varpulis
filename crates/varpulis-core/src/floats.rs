//! What a program declares `float` holds a float.
//!
//! An integer that comes where the program declares a `float` is the nearest
//! float from there on: in a field of an event, in a parameter or the result
//! of a function, in a `let`, a `const` or a `var`. `/` between two integers
//! gives an integer, so what `price / 2` gives depends on it. The digits of
//! an integer past the 64-bit ones, which an event holds as a text
//! ([`crate::decode`]), are the nearest float too. Any other value stays as
//! it comes.
//!
//! The type may hold the `float` further in: `float?`, `[float]`,
//! `{str: float}`, `(str, float)`, an alias, a struct or an event with such a
//! field. [`Floats`] reads the types of the program once, as it loads, and
//! leaves out those that hold none. A value is then gone through once,
//! whatever the size of its type: each list, map, tuple, struct or event of
//! the type is one level down the value, so the walk ends with it even where
//! a type names itself (`type Node: price: float, next: Node`).

use std::collections::HashMap;
use std::iter::successors;
use std::ops::{IndexMut, RangeInclusive};
use std::sync::Arc;

use rustc_hash::FxHashMap;

use crate::ast::{Expr, Program, Stmt};
use crate::constant;
use crate::decode::is_long_integer;
use crate::event::Event;
use crate::span::Spanned;
use crate::types::Type;
use crate::validate::MOST_EXTENDED;
use crate::value::{FxIndexMap, Value};

/// The length of an integer past the 64-bit ones, up to the greatest float.
const LONG: RangeInclusive<usize> = 19..=310;

/// The most fields that the events of a program have from those above them,
/// counted in each event: each has a table of its own.
pub(crate) const MOST_INHERITED: usize = 1_000_000;

/// What [`Floats::hold`] is about to do.
#[derive(Debug, Clone, Copy)]
pub enum Asks {
    /// To go through so many values.
    Values(u64),
    /// To copy a list of so many values.
    List(usize),
    /// To copy a map of so many entries.
    Map(usize),
}

/// Whether [`Floats::hold`] does what it is about to: `None` ends it there.
pub type Ask<'a> = &'a mut dyn FnMut(Asks) -> Option<()>;

/// Where a value of a type holds a `float`.
#[derive(Debug, Clone, PartialEq)]
enum Held {
    Float,
    List(Box<Self>),
    Map(Box<Self>),
    /// `None` for an item that holds none.
    Tuple(Vec<Option<Self>>),
    /// Where the type at this place of [`Floats::types`] says.
    Named(usize),
}

#[derive(Debug, Clone)]
enum Named {
    /// What an alias stands for, when it is no other name of a type.
    Alias(Arc<Held>),
    /// An event or a struct.
    Fields(Arc<Fields>),
}

/// The fields of an event or of a struct that hold a `float`. An event has
/// those of the events above it, but for a field that a nearer one declares.
type Fields = FxIndexMap<Arc<str>, Arc<Held>>;

/// The types a program names that hold a `float`: events, structs, aliases.
#[derive(Debug, Clone, Default)]
pub struct Floats {
    types: Vec<Named>,
    /// The fields of each event, by the type an event comes with.
    events: FxHashMap<String, Arc<Fields>>,
    /// The place in `types` of what a name stands for in a type: an event
    /// too, unless a `type` has its name.
    names: FxHashMap<String, usize>,
}

/// Where a value of type `ty` holds a `float`: `named` gives the place of a
/// name that holds one.
fn held(ty: &Type, named: &mut dyn FnMut(&str) -> Option<usize>) -> Option<Held> {
    Some(match ty {
        Type::Float => Held::Float,
        Type::Optional(ty) => held(ty, named)?,
        Type::Array(ty) => Held::List(Box::new(held(ty, named)?)),
        Type::Map(_, ty) => Held::Map(Box::new(held(ty, named)?)),
        Type::Tuple(types) => {
            let items: Vec<_> = types.iter().map(|ty| held(ty, named)).collect();
            items.iter().flatten().next()?;
            Held::Tuple(items)
        }
        Type::Named(name) => Held::Named(named(name)?),
        _ => return None,
    })
}

/// The types written in `ty`, at any depth: one in `[float]`, none in `float`
/// or in a name.
fn written_in(ty: &Type) -> u64 {
    match ty {
        Type::Optional(ty) | Type::Array(ty) => 1 + written_in(ty),
        Type::Map(key, ty) => 2 + written_in(key) + written_in(ty),
        Type::Tuple(types) => types.iter().map(|ty| 1 + written_in(ty)).sum(),
        _ => 0,
    }
}

impl Floats {
    /// Add the types `program` declares, each in the place of the one that
    /// had its name. One that holds a `float` by nothing but itself holds
    /// none: `type T = [T]`.
    pub fn add(&mut self, program: &Program) {
        let mut declared: Vec<(_, _, Vec<_>, _)> = Vec::new();
        // The event of a type, and what a name stands for, in `declared`.
        let (mut events, mut names) = (HashMap::new(), HashMap::new());
        for stmt in &program.statements {
            let (name, alias, fields, extends) = match &stmt.node {
                Stmt::EventDecl {
                    name,
                    extends,
                    fields,
                } => {
                    self.events.remove(name);
                    events.insert(name.as_str(), declared.len());
                    names.entry(name.as_str()).or_insert(declared.len());
                    // The time of an event is an integer whatever its type
                    // says.
                    let fields = fields.iter().filter(|f| f.name != "timestamp");
                    (name, None, fields.collect(), extends.as_deref())
                }
                Stmt::TypeDecl { name, ty, fields } => {
                    names.insert(name.as_str(), declared.len());
                    (name, ty.as_ref(), fields.iter().collect(), None)
                }
                _ => continue,
            };
            self.names.remove(name);
            declared.push((name, alias, fields, extends));
        }

        // For each, those that hold a value of it. Those that hold a `float`
        // are found from one to the next.
        let mut holders = vec![Vec::new(); declared.len()];
        let mut found = Vec::new();
        for (i, (_, alias, fields, extends)) in declared.iter().enumerate() {
            let mut hold = |place: Option<&usize>| {
                if let Some(place) = place {
                    holders[*place].push(i);
                }
            };
            // The types of this program are in `self` once they are found.
            let above = extends.is_some_and(|event| {
                hold(events.get(event));
                self.events.contains_key(event)
            });
            let mut named = |name: &str| {
                hold(names.get(name));
                self.names.get(name).copied()
            };
            let mut types = alias.iter().copied().chain(fields.iter().map(|f| &f.ty));
            if above || types.any(|ty| held(ty, &mut named).is_some()) {
                found.push(i);
            }
        }
        let mut added = Vec::new();
        let mut seen = vec![false; declared.len()];
        while let Some(i) = found.pop() {
            if std::mem::replace(&mut seen[i], true) {
                continue;
            }
            found.append(&mut holders[i]);
            let (name, alias, ..) = declared[i];
            // Another name of a type comes after it, and is at its place.
            let place = match alias.and_then(|ty| self.held(ty)) {
                Some(Held::Named(place)) => place,
                _ => {
                    self.types.push(Named::Fields(Arc::default()));
                    added.push((i, self.types.len() - 1));
                    self.types.len() - 1
                }
            };
            if names.get(name.as_str()) == Some(&i) {
                self.names.insert(name.clone(), place);
            }
        }

        // The event above comes first.
        let above = |i: &usize| events.get(declared[*i].3?).copied();
        added.sort_by_cached_key(|(i, _)| {
            let lineage = successors(Some(*i), above);
            (lineage.take(MOST_EXTENDED + 2).count(), *i)
        });
        let mut inherited = 0;
        for (i, place) in added {
            let (name, alias, ref fields, extends) = declared[i];
            if let Some(held) = alias.and_then(|ty| self.held(ty)) {
                self.types[place] = Named::Alias(Arc::new(held));
                continue;
            }
            let above = extends.and_then(|event| self.events.get(event));
            inherited += above.map_or(0, |fields| fields.len());
            // Past it, the program is refused (E021).
            let above = above.filter(|_| inherited <= MOST_INHERITED);
            let mut all = above.cloned().unwrap_or_default();
            for f in fields {
                if let Some(held) = self.held(&f.ty) {
                    Arc::make_mut(&mut all).insert(f.name.as_str().into(), Arc::new(held));
                } else if all.contains_key(f.name.as_str()) {
                    Arc::make_mut(&mut all).swap_remove(f.name.as_str());
                }
            }
            if events.get(name.as_str()) == Some(&i) {
                self.events.insert(name.clone(), Arc::clone(&all));
            }
            self.types[place] = Named::Fields(all);
        }
    }

    fn held(&self, ty: &Type) -> Option<Held> {
        held(ty, &mut |name| self.names.get(name).copied())
    }

    /// Name the types that a function declares, `Any` for a parameter whose
    /// type holds no `float` ([`Self::name`]).
    pub fn name_function(
        &mut self,
        params: &mut [(String, Type)],
        result: &mut Option<Type>,
        body: &mut [Spanned<Stmt>],
    ) {
        let mut declared = HashMap::new();
        for (name, ty) in params {
            *ty = self.name(ty).unwrap_or(Type::Any);
            declared.insert(name.clone(), ty.clone());
        }
        *result = result.as_ref().and_then(|ty| self.name(ty));
        self.name_body(body, &mut declared);
    }

    /// Name the type of each declaration, and give it to each `:=` of its
    /// variable, which is that declaration again, with another value:
    /// `declared` holds those above, a parameter's to begin with.
    fn name_body(&mut self, body: &mut [Spanned<Stmt>], declared: &mut HashMap<String, Type>) {
        for stmt in body {
            match &mut stmt.node {
                Stmt::VarDecl { name, ty, .. } | Stmt::ConstDecl { name, ty, .. } => {
                    *ty = ty.as_ref().and_then(|ty| self.name(ty));
                    declared.insert(name.clone(), ty.clone().unwrap_or(Type::Any));
                }
                Stmt::Assignment { name, value } => {
                    if let Some(ty) = declared.get(name).filter(|ty| **ty != Type::Any) {
                        stmt.node = Stmt::VarDecl {
                            mutable: true,
                            name: std::mem::take(name),
                            ty: Some(ty.clone()),
                            value: std::mem::replace(value, Expr::Null),
                        };
                    }
                }
                Stmt::If {
                    then_branch,
                    elif_branches,
                    else_branch,
                    ..
                } => {
                    let elifs = elif_branches.iter_mut().map(|(_, body)| body);
                    let branches = std::iter::once(then_branch).chain(elifs);
                    for body in branches.chain(else_branch) {
                        self.name_body(body, declared);
                    }
                }
                Stmt::For { var, body, .. } => {
                    declared.remove(var);
                    self.name_body(body, declared);
                }
                Stmt::While { body, .. } => self.name_body(body, declared),
                _ => {}
            }
        }
    }

    /// `ty`, when it holds a `float`, as a type of a few bytes whatever its
    /// size: [`Self::hold`] then reads it by one look in the table.
    fn name(&mut self, ty: &Type) -> Option<Type> {
        let held = self.held(ty)?;
        if matches!(held, Held::Float) {
            return Some(Type::Float);
        }
        // No type of a program has a number for a name.
        let place = self.types.len();
        self.types.push(Named::Alias(Arc::new(held)));
        self.names.insert(place.to_string(), place);
        Some(Type::Named(place.to_string()))
    }

    /// Whether no type the program names holds a `float`.
    pub fn is_empty(&self) -> bool {
        self.types.is_empty()
    }

    /// [`Self::hold`], for the fields of an event of its type.
    #[inline]
    pub fn hold_event(&self, event: &mut Event) {
        if let Some(fields) = self.events.get(&*event.event_type) {
            let mut looks = 0;
            let next = declared(&event.data, fields, &mut looks);
            self.walk_each(&mut event.data, next, &mut |_| Some(()));
        }
    }

    /// Whether an event of type `event_type` holds a float in its field `name`.
    pub fn is_in(&self, event_type: &str, name: &str) -> bool {
        self.in_field(event_type, name).is_some()
    }

    /// [`Self::hold`], for the `value` that an event of type `event_type` has in
    /// its field `name`.
    pub fn hold_field(
        &self,
        value: &mut Value,
        event_type: &str,
        name: &str,
        ask: Ask<'_>,
    ) -> Option<()> {
        let held = self.in_field(event_type, name);
        held.map_or(Some(()), |held| self.walk(value, held, ask))
    }

    fn in_field(&self, event_type: &str, name: &str) -> Option<&Held> {
        self.events.get(event_type)?.get(name).map(|held| &**held)
    }

    /// Make a float of what `value` holds where `ty`, the type it is declared
    /// with, says `float`. A list or a map that something else holds is
    /// copied for the first of its values that changes, and stays shared
    /// when none does.
    ///
    /// `ask` hears what the walk is about to do, and ends it with `None`. A
    /// type written in `ty`, none once it is named, goes for four values, and
    /// 64 bytes of a field's name for one.
    pub fn hold(&self, value: &mut Value, ty: &Type, ask: Ask<'_>) -> Option<()> {
        ask(Asks::Values(4 * written_in(ty)))?;
        self.held(ty)
            .map_or(Some(()), |held| self.walk(value, &held, ask))
    }

    #[inline]
    fn walk(&self, value: &mut Value, held: &Held, ask: Ask<'_>) -> Option<()> {
        if !matches!(held, Held::Float) {
            return self.walk_in(value, held, ask);
        }
        let float = match value {
            Value::Int(n) => Some(*n as f64),
            Value::Str(text) => long_integer(text),
            _ => None,
        };
        if let Some(float) = float {
            *value = Value::Float(float);
        }
        Some(())
    }

    fn walk_in(&self, value: &mut Value, held: &Held, ask: Ask<'_>) -> Option<()> {
        match (held, value) {
            (Held::List(held), Value::Array(items)) => {
                let len = items.len();
                ask(Asks::Values(len as u64))?;
                let mut places = 0..len;
                let next = |_: &_| places.next().map(|at| (at, &**held));
                self.walk_shared(items, next, Asks::List(len), ask)
            }
            (Held::Tuple(types), Value::Array(items)) => {
                let len = items.len();
                ask(Asks::Values(len.min(types.len()) as u64))?;
                let types = types.iter().take(len).enumerate();
                let mut places = types.filter_map(|(at, held)| Some((at, held.as_ref()?)));
                self.walk_shared(items, |_| places.next(), Asks::List(len), ask)
            }
            (Held::Map(held), Value::Map(entries)) => {
                let len = entries.len();
                ask(Asks::Values(len as u64))?;
                let mut places = 0..len;
                let next = |_: &_| places.next().map(|at| (at, &**held));
                self.walk_shared(entries, next, Asks::Map(len), ask)
            }
            (Held::Named(place), value) => match (&self.types[*place], value) {
                (Named::Alias(held), value) => self.walk(value, held, ask),
                (Named::Fields(fields), Value::Map(entries)) => {
                    let (len, mut looks) = (entries.len(), 0);
                    let next = declared(entries, fields, &mut looks);
                    self.walk_shared(entries, next, Asks::Map(len), ask)?;
                    ask(Asks::Values(looks))
                }
                _ => Some(()),
            },
            _ => Some(()),
        }
    }

    /// [`Self::walk`], for the values of `items` that `next` gives the places
    /// of. What something else holds is copied, as `copy` asks, for the first
    /// that changes.
    fn walk_shared<'h, I: Clone + IndexMut<usize, Output = Value>>(
        &self,
        items: &mut Arc<I>,
        mut next: impl FnMut(&I) -> Option<(usize, &'h Held)>,
        copy: Asks,
        ask: Ask<'_>,
    ) -> Option<()> {
        if Arc::get_mut(items).is_none() {
            loop {
                let Some((at, held)) = next(items) else {
                    return Some(());
                };
                let mut item = items[at].clone();
                self.walk(&mut item, held, ask)?;
                if !is_still(&item, &items[at]) {
                    ask(copy)?;
                    Arc::make_mut(items)[at] = item;
                    break;
                }
            }
        }
        self.walk_each(Arc::make_mut(items), next, ask)
    }

    /// [`Self::walk_shared`], for `items` that nothing else holds.
    #[inline]
    fn walk_each<'h, I: IndexMut<usize, Output = Value>>(
        &self,
        items: &mut I,
        mut next: impl FnMut(&I) -> Option<(usize, &'h Held)>,
        ask: Ask<'_>,
    ) -> Option<()> {
        while let Some((at, held)) = next(items) {
            self.walk(&mut items[at], held, ask)?;
        }
        Some(())
    }

    /// Whether the events of type `by` hold a float wherever `event` declares
    /// one in its field `name`. `float?` and an alias of `float` are `float`;
    /// further in, an alias is itself alone.
    pub(crate) fn is_held(&self, name: &str, event: &str, by: &str) -> bool {
        let field = |event: &str| match &**self.events.get(event)?.get(name)? {
            named @ Held::Named(place) => match &self.types[*place] {
                Named::Alias(held) => Some(&**held),
                Named::Fields(_) => Some(named),
            },
            held => Some(held),
        };
        let declared = field(event);
        declared.is_none() || declared == field(by)
    }

    /// Whether the events of type `by` hold a float wherever `event` declares
    /// one ([`Self::is_held`]).
    pub(crate) fn are_held(&self, event: &str, by: &str) -> bool {
        let mut fields = self.events.get(event).into_iter().flat_map(|f| f.keys());
        fields.all(|name| self.is_held(name, event, by))
    }

    /// Whether a value of type `ty` holds a `float`.
    pub fn holds(&self, ty: &Type) -> bool {
        self.held(ty).is_some()
    }

    /// [`Self::hold`], for the literal that a constant declared with `ty`
    /// stands for.
    pub fn hold_literal(&self, literal: &mut Expr, ty: &Type) {
        if let Some(held) = self.held(ty) {
            self.walk_literal(literal, &held);
        }
    }

    fn walk_literal(&self, literal: &mut Expr, held: &Held) {
        // What another constant holds, as this type has it.
        let read = literal.literal();
        if !std::ptr::eq(read, literal) {
            *literal = read.clone();
        }
        match (held, literal) {
            (Held::Float, literal) => {
                if let Some(n) = constant::integer(literal) {
                    *literal = Expr::Float(n as f64);
                }
            }
            (Held::List(held), Expr::Array(items)) => {
                let items = items.iter_mut();
                items.for_each(|item| self.walk_literal(item, held));
            }
            (Held::Tuple(types), Expr::Array(items)) => {
                for (item, held) in items.iter_mut().zip(types) {
                    if let Some(held) = held {
                        self.walk_literal(item, held);
                    }
                }
            }
            (Held::Map(held), Expr::Map(entries)) => {
                let entries = entries.iter_mut();
                entries.for_each(|(_, item)| self.walk_literal(item, held));
            }
            (Held::Named(place), literal) => match (&self.types[*place], literal) {
                (Named::Alias(held), literal) => self.walk_literal(literal, held),
                (Named::Fields(fields), Expr::Map(entries)) => {
                    for (name, value) in entries {
                        if let Some(held) = fields.get(name.as_str()) {
                            self.walk_literal(value, held);
                        }
                    }
                }
                _ => {}
            },
            _ => {}
        }
    }
}

/// The places in `values`, the fields of an event or of a struct, of those
/// that its type declares with a `float`, each with where it holds one. A look
/// for a name is what costs, so the fewer are made: for the names that the
/// type declares `float`, among the values, or for those of the values that
/// can change, in the type. `looks` counts them, and one more for each 64
/// bytes of a name.
fn declared<'h>(
    values: &FxIndexMap<Arc<str>, Value>,
    fields: &'h Fields,
    looks: &'h mut u64,
) -> impl FnMut(&FxIndexMap<Arc<str>, Value>) -> Option<(usize, &'h Held)> {
    let look = |name: &str| 1 + name.len() as u64 / 64;
    // The values are counted where a few of them go with each name of the
    // type: a look costs more than that.
    let few = values.len() / 4 < fields.len()
        && values.values().filter(|v| may_change(v)).count() < fields.len();
    let (mut places, mut names) = (0..values.len(), fields.iter());
    // The names often come in the order that the type has them.
    let mut next = 0;
    move |values| loop {
        if few {
            let at = places.next()?;
            let (name, value) = values.get_index(at)?;
            if !may_change(value) {
                *looks += 1;
                continue;
            }
            *looks += look(name);
            if let Some(held) = fields.get(name) {
                return Some((at, held));
            }
        } else {
            let (name, held) = names.next()?;
            *looks += look(name);
            let is_next = values.get_index(next).is_some_and(|(at, _)| at == name);
            let place = if is_next {
                Some(next)
            } else {
                values.get_index_of(name)
            };
            if let Some(place) = place {
                next = place + 1;
                return Some((place, held));
            }
        }
    }
}

/// Whether `value` is what [`Floats::walk`] was given, `before`, which
/// something else holds: a walk makes a float of a number or of a text, and
/// changes a copy of a list or of a map.
fn is_still(value: &Value, before: &Value) -> bool {
    match (value, before) {
        (Value::Array(value), Value::Array(before)) => Arc::ptr_eq(value, before),
        (Value::Map(value), Value::Map(before)) => Arc::ptr_eq(value, before),
        (Value::Float(_), before) => matches!(before, Value::Float(_)),
        _ => true,
    }
}

/// Whether [`Floats::walk`] can change `value`. A float stays as it is.
fn may_change(value: &Value) -> bool {
    match value {
        Value::Int(_) | Value::Array(_) | Value::Map(_) => true,
        Value::Str(text) => LONG.contains(&text.len()),
        Value::Null | Value::Bool(_) | Value::Float(_) => false,
        Value::Timestamp(_) | Value::Duration(_) => false,
    }
}

/// The nearest float to an integer past the 64-bit ones, from its digits:
/// `None` for any other text, and past the floats.
fn long_integer(text: &str) -> Option<f64> {
    if !LONG.contains(&text.len()) || !is_long_integer(text.as_bytes()) {
        return None;
    }
    text.parse().ok().filter(|float: &f64| float.is_finite())
}
