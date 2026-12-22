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

use std::collections::{HashMap, HashSet};
use std::ops::RangeInclusive;
use std::sync::Arc;

use rustc_hash::FxHashMap;

use crate::ast::{Expr, Program, Stmt};
use crate::decode::is_long_integer;
use crate::event::Event;
use crate::span::Spanned;
use crate::types::Type;
use crate::validate::MOST_EXTENDED;
use crate::value::{FxIndexMap, Value};

/// The length of an integer past the 64-bit ones, up to the greatest float.
const LONG: RangeInclusive<usize> = 19..=310;

/// The most places that [`Floats::is_held`] compares of two types.
const MOST_COMPARED: usize = 1_000;

/// Where a value of a type holds a `float`.
#[derive(Debug, Clone)]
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
    /// An alias of a type that has no name.
    Alias(Arc<Held>),
    /// An event or a struct.
    Fields(Arc<Fields>),
}

#[derive(Debug)]
struct Fields {
    own: FxHashMap<String, Option<Held>>,
    /// The event it extends, whose other fields it has.
    extends: Option<usize>,
}

/// The types a program names that hold a `float`: events, structs, aliases.
#[derive(Debug, Clone, Default)]
pub struct Floats {
    types: Vec<Named>,
    /// The place of each event, by the type an event comes with.
    events: FxHashMap<String, usize>,
    /// The place of what a name stands for in a type: an event too, unless a
    /// `type` has its name.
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
            let mut place = |here: Option<&usize>, before: Option<&usize>| match here {
                Some(&here) => {
                    holders[here].push(i);
                    None
                }
                None => before.copied(),
            };
            let above = extends.and_then(|event| place(events.get(event), self.events.get(event)));
            let mut named = |name: &str| place(names.get(name), self.names.get(name));
            let mut types = alias.iter().copied().chain(fields.iter().map(|f| &f.ty));
            if above.is_some() || types.any(|ty| held(ty, &mut named).is_some()) {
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
            let place = self.types.len() + added.len();
            added.push(i);
            let (name, ..) = declared[i];
            if events.get(name.as_str()) == Some(&i) {
                self.events.insert(name.clone(), place);
            }
            if names.get(name.as_str()) == Some(&i) {
                self.names.insert(name.clone(), place);
            }
        }
        for i in added {
            let (_, alias, fields, extends) = &declared[i];
            let named = match alias.and_then(|ty| self.held(ty)) {
                // An alias comes after what it names, and is the same.
                Some(Held::Named(place)) => self.types[place].clone(),
                Some(held) => Named::Alias(Arc::new(held)),
                None => {
                    let own = fields.iter().map(|f| (f.name.clone(), self.held(&f.ty)));
                    Named::Fields(Arc::new(Fields {
                        own: own.collect(),
                        extends: extends.and_then(|event| self.events.get(event)).copied(),
                    }))
                }
            };
            self.types.push(named);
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
    pub fn name(&mut self, ty: &Type) -> Option<Type> {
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
        if let Some(place) = self.events.get(&*event.event_type) {
            if let Named::Fields(fields) = &self.types[*place] {
                self.hold_fields(&mut event.data, fields);
            }
        }
    }

    /// Make a float of what `value` holds where `ty`, the type it is declared
    /// with, says `float`. Gives the steps the evaluation pays for: one for
    /// each value it holds, for 256 bytes of a name, and for each type
    /// written in `ty`, none once it is named.
    pub fn hold(&self, value: &mut Value, ty: &Type) -> u64 {
        let held = self.held(ty);
        written_in(ty) + held.map_or(0, |held| self.walk(value, &held))
    }

    fn walk(&self, value: &mut Value, held: &Held) -> u64 {
        match (held, value) {
            (Held::Float, value) => {
                let float = match value {
                    Value::Int(n) => Some(*n as f64),
                    Value::Str(text) => long_integer(text),
                    _ => None,
                };
                if let Some(float) = float {
                    *value = Value::Float(float);
                }
                0
            }
            (Held::List(held), Value::Array(items)) => {
                let items = items.iter_mut();
                items.map(|item| 1 + self.walk(item, held)).sum()
            }
            (Held::Tuple(types), Value::Array(items)) => {
                let items = items.iter_mut().zip(types);
                let walk = |(item, held): (_, &Option<_>)| {
                    1 + held.as_ref().map_or(0, |held| self.walk(item, held))
                };
                items.map(walk).sum()
            }
            (Held::Map(held), Value::Map(entries)) => {
                let items = entries.values_mut();
                items.map(|item| 1 + self.walk(item, held)).sum()
            }
            (Held::Named(place), value) => match (&self.types[*place], value) {
                (Named::Alias(held), value) => self.walk(value, held),
                (Named::Fields(fields), Value::Map(entries)) => self.hold_fields(entries, fields),
                _ => 0,
            },
            _ => 0,
        }
    }

    fn hold_fields(&self, values: &mut FxIndexMap<Arc<str>, Value>, fields: &Fields) -> u64 {
        let hold = |(name, value): (&Arc<str>, &mut Value)| {
            let may_change = match value {
                Value::Int(_) | Value::Array(_) | Value::Map(_) => true,
                Value::Str(text) => LONG.contains(&text.len()),
                _ => false,
            };
            let declared = may_change.then(|| self.declared(name, fields)).flatten();
            1 + name.len() as u64 / 256 + declared.map_or(0, |held| self.walk(value, held))
        };
        values.iter_mut().map(hold).sum()
    }

    /// Where the field `name` holds a `float`, by its own declaration or that
    /// of the nearest event above.
    fn declared<'s>(&'s self, name: &str, fields: &'s Fields) -> Option<&'s Held> {
        self.lineage(fields)
            .find_map(|fields| fields.own.get(name))?
            .as_ref()
    }

    /// `fields` and those of the events it extends, the nearest first.
    fn lineage<'s>(&'s self, fields: &'s Fields) -> impl Iterator<Item = &'s Fields> {
        let above = |fields: &&'s Fields| self.fields(fields.extends?);
        std::iter::successors(Some(fields), above).take(MOST_EXTENDED + 1)
    }

    /// The fields of the event or of the struct at `place`.
    fn fields(&self, place: usize) -> Option<&Fields> {
        match &self.types[place] {
            Named::Fields(fields) => Some(fields),
            Named::Alias(_) => None,
        }
    }

    /// Whether the field `name` of an event of type `by` holds a float
    /// wherever `event` declares one in it. The two may write its type
    /// another way: `float?` and an alias of `float` hold what `float` does.
    ///
    /// The types are compared in [`MOST_COMPARED`] places at most: past them,
    /// the answer is no.
    pub(crate) fn is_held(&self, name: &str, event: &str, by: &str) -> bool {
        let field = |event: &str| self.declared(name, self.fields(*self.events.get(event)?)?);
        let Some(declared) = field(event) else {
            return true;
        };
        // A type may name itself: two places are compared once.
        let mut seen = HashSet::new();
        let mut places = vec![(field(by), declared)];
        while let Some((by, declared)) = places.pop() {
            let Some(by) = by.map(|by| self.opened(by)) else {
                return false;
            };
            let declared = self.opened(declared);
            if !seen.insert((std::ptr::from_ref(by), std::ptr::from_ref(declared))) {
                continue;
            }
            if seen.len() > MOST_COMPARED {
                return false;
            }
            match (by, declared) {
                (Held::Float, Held::Float) => {}
                (Held::Named(by), Held::Named(declared)) if by == declared => {}
                (Held::List(by), Held::List(declared)) | (Held::Map(by), Held::Map(declared)) => {
                    places.push((Some(by), declared));
                }
                (by, Held::Tuple(items)) => {
                    let item = |i: usize| match by {
                        Held::List(by) => Some(&**by),
                        Held::Tuple(items) => items.get(i)?.as_ref(),
                        _ => None,
                    };
                    let items = items.iter().enumerate();
                    places.extend(items.filter_map(|(i, held)| Some((item(i), held.as_ref()?))));
                }
                (by, Held::Named(place)) => {
                    let Some(fields) = self.fields(*place) else {
                        return false;
                    };
                    let value = |name: &str| match by {
                        Held::Map(by) => Some(&**by),
                        Held::Named(place) => self.declared(name, self.fields(*place)?),
                        _ => None,
                    };
                    let names = self.lineage(fields).flat_map(|fields| fields.own.keys());
                    places.extend(
                        names.filter_map(|name| Some((value(name), self.declared(name, fields)?))),
                    );
                }
                _ => return false,
            }
        }
        true
    }

    /// `held`, or what it is an alias of.
    fn opened<'s>(&'s self, held: &'s Held) -> &'s Held {
        match held {
            Held::Named(place) => match &self.types[*place] {
                Named::Alias(held) => held,
                Named::Fields(_) => held,
            },
            _ => held,
        }
    }

    /// [`Self::hold`], for the literal that a constant declared with `ty`
    /// stands for.
    pub fn hold_literal(&self, literal: &mut Expr, ty: &Type) {
        if let Some(held) = self.held(ty) {
            self.walk_literal(literal, &held);
        }
    }

    fn walk_literal(&self, literal: &mut Expr, held: &Held) {
        match (held, literal) {
            (Held::Float, literal) => {
                if let Expr::Int(n) = *literal {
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
                        if let Some(held) = self.declared(name, fields) {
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

/// The nearest float to an integer past the 64-bit ones, from its digits:
/// `None` for any other text, and past the floats.
fn long_integer(text: &str) -> Option<f64> {
    if !LONG.contains(&text.len()) || !is_long_integer(text.as_bytes()) {
        return None;
    }
    text.parse().ok().filter(|float: &f64| float.is_finite())
}
