//! The fields an event type is declared with: its own, and those of the
//! event it extends, that one's parent, and so on.

use std::collections::{BTreeSet, HashMap};
use std::rc::Rc;

use super::constants::MOST_ALIASES;
use super::suggest::did_you_mean;
use super::{Severity, Validator};
use crate::ast::{Program, Stmt};
use crate::floats::{Floats, MOST_INHERITED};
use crate::span::Span;
use crate::types::Type;

/// The most events that one extends, one above the other: a field is looked
/// for in each.
pub(crate) const MOST_EXTENDED: usize = 32;

/// An event that extends no event, or more than [`MOST_EXTENDED`], or itself,
/// or events that have too many fields from others.
const EXTENDS: &str = "E021";

/// The event types a program declares.
#[derive(Debug, Default)]
pub(super) struct Declared {
    /// In the order written.
    events: Vec<Event>,
    /// The place of each in `events`, by its name.
    places: HashMap<String, usize>,
    /// What each `type` stands for: `None` for one that has fields.
    types: HashMap<String, Option<Type>>,
    /// The types of the fields of each `type` that has fields.
    structs: HashMap<String, HashMap<String, Type>>,
    /// The types that hold a `float`.
    pub(super) floats: Floats,
}

#[derive(Debug)]
struct Event {
    name: String,
    /// The names of its own fields, in the order written.
    names: Vec<String>,
    types: HashMap<String, Type>,
    extends: Option<String>,
}

impl Declared {
    pub(super) fn of(program: &Program) -> Self {
        let mut declared = Self::default();
        declared.floats.add(program);
        for stmt in &program.statements {
            if let Stmt::TypeDecl { name, ty, fields } = &stmt.node {
                let types = &mut declared.types;
                types.entry(name.clone()).or_insert_with(|| ty.clone());
                if ty.is_none() {
                    let fields = fields.iter().map(|f| (f.name.clone(), f.ty.clone()));
                    let structs = &mut declared.structs;
                    structs
                        .entry(name.clone())
                        .or_insert_with(|| fields.collect());
                }
            }
            let Stmt::EventDecl {
                name,
                extends,
                fields,
            } = &stmt.node
            else {
                continue;
            };
            // A second one of the name is refused (E001).
            if declared.contains(name) {
                continue;
            }
            let place = declared.events.len();
            declared.places.insert(name.clone(), place);
            declared.events.push(Event {
                name: name.clone(),
                names: fields.iter().map(|f| f.name.clone()).collect(),
                types: fields
                    .iter()
                    .map(|f| (f.name.clone(), f.ty.clone()))
                    .collect(),
                extends: extends.clone(),
            });
        }
        declared
    }

    pub(super) fn contains(&self, event: &str) -> bool {
        self.places.contains_key(event)
    }

    fn get(&self, event: &str) -> Option<&Event> {
        self.places.get(event).map(|place| &self.events[*place])
    }

    /// `event` and the events it extends, the nearest first, as far up as
    /// the engine looks. Events that extend each other in a circle come
    /// again.
    fn lineage<'a>(&'a self, event: Option<&'a Event>) -> impl Iterator<Item = &'a Event> {
        let parent = move |e: &&'a Event| self.get(e.extends.as_deref()?);
        std::iter::successors(event, parent).take(MOST_EXTENDED + 1)
    }

    /// The type `event` is declared with for `field`.
    pub(super) fn field(&self, event: &str, field: &str) -> Option<&Type> {
        self.lineage(self.get(event))
            .find_map(|e| e.types.get(field))
    }

    /// The type that the field `name` of a value of type `ty`, a struct or an
    /// event, is declared with.
    pub(super) fn field_in<'t>(&'t self, ty: &'t Type, name: &str) -> Option<&'t Type> {
        match self.followed(ty) {
            Type::Named(of) => match self.structs.get(of) {
                Some(fields) => fields.get(name),
                None => self.field(of, name),
            },
            Type::Record(fields) => fields.iter().find(|(f, _)| f == name).map(|(_, ty)| ty),
            _ => None,
        }
    }

    /// The type that `ty` stands for: what `type A = B` names, and the type of
    /// a value that may be missing.
    pub(super) fn followed<'t>(&'t self, ty: &'t Type) -> &'t Type {
        let mut ty = ty;
        // `type T = T` leads to itself.
        for _ in 0..MOST_ALIASES {
            ty = match ty {
                Type::Optional(inner) => inner,
                Type::Named(name) => match self.types.get(name) {
                    Some(Some(named)) => named,
                    _ => return ty,
                },
                _ => return ty,
            };
        }
        ty
    }

    /// Whether a value of type `ty` is an object. `None` where it may be one,
    /// and may not.
    pub(super) fn is_an_object(&self, ty: &Type) -> Option<bool> {
        match self.followed(ty) {
            Type::Map(..) | Type::Record(_) => Some(true),
            // Nothing is known of a name that nothing declares, but for `map`.
            Type::Named(name) => {
                let has_fields = matches!(self.types.get(name), Some(None));
                (has_fields || self.contains(name) || name == "map").then_some(true)
            }
            Type::Any | Type::Unknown | Type::Optional(_) | Type::Stream(_) => None,
            Type::Int
            | Type::Float
            | Type::Bool
            | Type::Str
            | Type::Timestamp
            | Type::Duration
            | Type::Null
            | Type::Array(_)
            | Type::Tuple(_) => Some(false),
        }
    }

    /// The names of the fields of `event`, its own first; none when it is
    /// not declared.
    pub(super) fn names(&self, event: &str) -> Vec<&str> {
        let mut seen = BTreeSet::new();
        self.lineage(self.get(event))
            .flat_map(|e| &e.names)
            .map(String::as_str)
            .filter(|name| seen.insert(*name))
            .collect()
    }

    /// The names of the fields of the types in `types`, in the order declared.
    pub(super) fn names_of<'a>(&'a self, types: &'a Types) -> impl Iterator<Item = &'a str> {
        let events = types.places().filter_map(|place| self.events.get(place));
        events.flat_map(|event| self.names(&event.name))
    }

    /// The names of the fields of `event` that its declaration does not let
    /// be missing: `x: int`, and not `x: int?`.
    pub(super) fn required(&self, event: &str) -> Vec<&str> {
        let mut names = self.names(event);
        names.retain(|name| !matches!(self.field(event, name), Some(Type::Optional(_))));
        names
    }

    /// The set of `event` alone; `None` when it is not declared.
    pub(super) fn one(&self, event: &str) -> Option<Types> {
        let place = *self.places.get(event)?;
        let mut bits = vec![0_u64; place / 64 + 1];
        bits[place / 64] = 1 << (place % 64);
        Some(Types(bits.into()))
    }

    /// The type in `types`, when there is one and no other.
    pub(super) fn only(&self, types: &Types) -> Option<&str> {
        let mut places = types.places();
        let first = self.events.get(places.next()?)?;
        places.next().is_none().then_some(&*first.name)
    }

    /// For each type of `types`, in the order declared, the type it is
    /// declared with for `field`, when it is.
    pub(super) fn fields<'a, 'f>(
        &'a self,
        types: &'a Types,
        field: &'f str,
    ) -> impl Iterator<Item = Option<&'a Type>> + use<'a, 'f> {
        types.places().map(move |place| {
            self.lineage(self.events.get(place))
                .find_map(|e| e.types.get(field))
        })
    }
}

/// E021 on an event that extends a name that no `event` declares, that of a
/// `type` included: it has no field of it. And on one that extends more events
/// than the engine looks through: one that extends itself, by way of others or
/// not, extends them again without end. And on the event with which those of
/// the program have more than [`MOST_INHERITED`] fields from the ones above
/// them.
pub(super) fn check_extends(v: &mut Validator, program: &Program) {
    let declared = Rc::clone(&v.declared);
    let above = |e: &&Event| declared.get(e.extends.as_deref()?);
    let mut inherited = 0;
    for stmt in &program.statements {
        let Stmt::EventDecl { name, extends, .. } = &stmt.node else {
            continue;
        };
        if let Some(parent) = extends.as_deref().filter(|name| !declared.contains(name)) {
            extends_no_event(v, name, parent, stmt.span);
            continue;
        }
        let lineage = std::iter::successors(declared.get(name), above).skip(1);
        let fields: Vec<_> = lineage
            .take(MOST_EXTENDED + 1)
            .map(|e| e.names.len())
            .collect();
        let before = inherited;
        inherited += fields.iter().sum::<usize>();
        let (what, instead) = if fields.len() > MOST_EXTENDED {
            (
                format!(
                    "event '{name}' extends more than {MOST_EXTENDED} events, one above the other"
                ),
                format!(
                    "an event extends {MOST_EXTENDED} at most, and never itself: declare the \
                     fields it needs in the event"
                ),
            )
        } else if before <= MOST_INHERITED && inherited > MOST_INHERITED {
            (
                format!(
                    "the events declared up to '{name}' have more than {MOST_INHERITED} fields \
                     from those they extend"
                ),
                "an event has each field of those above it: extend one with fewer fields"
                    .to_string(),
            )
        } else {
            continue;
        };
        v.emit_with_hint(Severity::Error, stmt.span, EXTENDS, what, instead);
    }
}

/// E021 on the event `name`, which extends `parent`, the name of no event.
fn extends_no_event(v: &mut Validator, name: &str, parent: &str, span: Span) {
    let (what, instead) = if v.symbols.types.contains_key(parent) {
        (
            format!("event '{name}' extends `{parent}`, a `type`, and has no field of it"),
            format!("declare it `event {parent}:`, or write its fields in '{name}'"),
        )
    } else {
        let mut events: Vec<&str> = v.symbols.events.keys().map(String::as_str).collect();
        events.sort_unstable();
        let near = did_you_mean(parent, &events);
        (
            format!("event '{name}' extends `{parent}`, which no `event` declares"),
            format!("declare `event {parent}:`, or take the `extends` out{near}"),
        )
    };
    v.emit_with_hint(Severity::Error, span, EXTENDS, what, instead);
}

/// A set of declared event types, a bit for each by its place. The merges
/// of a chain that adds a type at each hold a set each.
#[derive(Debug, Clone)]
pub(super) struct Types(Rc<[u64]>);

impl Types {
    pub(super) fn with(&self, other: &Self) -> Self {
        let mut bits = vec![0_u64; self.0.len().max(other.0.len())];
        for (i, word) in bits.iter_mut().enumerate() {
            let of = |types: &Self| types.0.get(i).copied().unwrap_or(0);
            *word = of(self) | of(other);
        }
        Self(bits.into())
    }

    fn places(&self) -> impl Iterator<Item = usize> + '_ {
        let some = |word: u64| (word != 0).then_some(word);
        self.0.iter().enumerate().flat_map(move |(i, &word)| {
            // The word, then what is left of it without its lowest bit, and so on.
            let left = std::iter::successors(some(word), move |left| some(left & (left - 1)));
            left.map(move |left| i * 64 + left.trailing_zeros() as usize)
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::ast::Field;
    use crate::span::Spanned;

    fn event(name: &str, extends: Option<&str>, fields: &[(&str, Type)]) -> Spanned<Stmt> {
        Spanned::dummy(Stmt::EventDecl {
            name: name.to_string(),
            extends: extends.map(str::to_string),
            fields: fields
                .iter()
                .map(|(name, ty)| Field {
                    name: (*name).to_string(),
                    ty: ty.clone(),
                    optional: false,
                })
                .collect(),
        })
    }

    #[test]
    fn an_event_has_the_fields_of_those_it_extends() {
        let list = Type::Array(Box::new(Type::Int));
        let declared = Declared::of(&Program {
            statements: vec![
                event("Child", Some("Parent"), &[("x", Type::Int)]),
                event(
                    "Parent",
                    Some("Root"),
                    &[("x", Type::Str), ("y", list.clone())],
                ),
                event("Root", None, &[("z", Type::Bool)]),
                event("Lone", Some("Nothing"), &[("x", Type::Float)]),
                event("Left", Some("Right"), &[("l", Type::Int)]),
                event("Right", Some("Left"), &[("r", Type::Int)]),
            ],
        });
        // Its own first, and each once.
        assert_eq!(declared.names("Child"), ["x", "y", "z"]);
        assert_eq!(declared.field("Child", "x"), Some(&Type::Int));
        assert_eq!(declared.field("Child", "y"), Some(&list));
        assert_eq!(declared.field("Child", "z"), Some(&Type::Bool));
        assert_eq!(declared.field("Child", "w"), None);
        // A parent has none of its child's.
        assert_eq!(declared.names("Root"), ["z"]);
        assert_eq!(declared.names("Lone"), ["x"]);
        assert_eq!(declared.names("Nothing"), Vec::<&str>::new());
        // Two that extend each other.
        assert_eq!(declared.names("Left"), ["l", "r"]);
        assert_eq!(declared.field("Left", "r"), Some(&Type::Int));
        assert_eq!(declared.field("Left", "x"), None);
    }

    #[test]
    fn a_set_holds_each_type_once() {
        let events = (0..130).map(|i| event(&format!("E{i}"), None, &[("x", Type::Int)]));
        let declared = Declared::of(&Program {
            statements: events.collect(),
        });
        let one = |name: &str| declared.one(name).unwrap();
        assert!(declared.one("E130").is_none());
        let some = one("E129")
            .with(&one("E3"))
            .with(&one("E64"))
            .with(&one("E3"))
            .with(&one("E63"))
            .with(&one("E0"));
        assert_eq!(some.places().collect::<Vec<_>>(), [0, 3, 63, 64, 129]);
        assert_eq!(declared.fields(&some, "x").flatten().count(), 5);
        assert_eq!(declared.fields(&some, "y").collect::<Vec<_>>(), [None; 5]);
        assert_eq!(some.with(&some).0.len(), 3);
        // The one of a set of one.
        assert_eq!(declared.only(&one("E129")), Some("E129"));
        assert_eq!(declared.only(&some), None);
    }
}
