//! A `?` after a type says that its value may be null. It is read after every
//! type, wherever a type is written, and once.

use varpulis_core::ast::Stmt;
use varpulis_core::types::Type;
use varpulis_parser::{parse, ParseError};

/// Where a type is written, `~` standing for it.
const PLACES: [&str; 10] = [
    "let v: ~ = null\n",
    "const V: ~ = null\n",
    "stream S: ~ = E\n",
    "fn f(v: ~):\n    return v\n",
    "fn f(v: int, w: ~, x: int):\n    return w\n",
    "fn f() -> ~:\n    return null\n",
    "type T = ~\n",
    "type T:\n    a: ~\n    b: int\n",
    "event E:\n    a: ~\n    b: int\n",
    "import fn f(v: int) -> ~ from \"f.wasm\"\n",
];

/// The type written in a place, past the `int` ones around it.
fn read(source: &str) -> Type {
    let program = parse(source).unwrap_or_else(|e| panic!("{e:?}\n{source}"));
    let types: Vec<Type> = match program.statements.into_iter().next().map(|s| s.node) {
        Some(Stmt::VarDecl { ty, .. } | Stmt::ConstDecl { ty, .. }) => ty.into_iter().collect(),
        Some(Stmt::StreamDecl {
            type_annotation, ..
        }) => type_annotation.into_iter().collect(),
        Some(Stmt::TypeDecl { ty, fields, .. }) => {
            let fields = fields.into_iter().map(|field| field.ty);
            ty.into_iter().chain(fields).collect()
        }
        Some(Stmt::EventDecl { fields, .. }) => fields.into_iter().map(|field| field.ty).collect(),
        Some(Stmt::FnDecl { params, ret, .. } | Stmt::ImportWasmFn { params, ret, .. }) => {
            let params = params.into_iter().map(|param| param.ty);
            params.chain(ret).collect()
        }
        other => panic!("{other:?}\n{source}"),
    };
    let mut written = types.into_iter().filter(|ty| *ty != Type::Int);
    let ty = written.next().unwrap_or(Type::Int);
    assert_eq!(written.next(), None, "{source}");
    ty
}

fn optional(ty: Type) -> Type {
    Type::Optional(Box::new(ty))
}

#[test]
fn any_type_may_be_optional_wherever_it_is_written() {
    let array = |ty| Type::Array(Box::new(ty));
    let map = |ty| Type::Map(Box::new(Type::Str), Box::new(ty));
    let stream = |ty| Type::Stream(Box::new(ty));
    let named = || Type::Named("Reading".to_string());
    for (text, ty) in [
        ("int", Type::Int),
        ("str", Type::Str),
        ("duration", Type::Duration),
        ("Reading", named()),
        ("integer", Type::Named("integer".to_string())),
        ("[str]", array(Type::Str)),
        ("{str: float}", map(Type::Float)),
        ("(str, bool)", Type::Tuple(vec![Type::Str, Type::Bool])),
        ("Stream<Reading>", stream(named())),
        // In another type.
        ("[str?]", array(optional(Type::Str))),
        ("[[str]?]", array(optional(array(Type::Str)))),
        (
            "{str: [Reading?]?}",
            map(optional(array(optional(named())))),
        ),
        (
            "(str?, [str]?)",
            Type::Tuple(vec![optional(Type::Str), optional(array(Type::Str))]),
        ),
        ("Stream<{str: str}?>", stream(optional(map(Type::Str)))),
    ] {
        for place in PLACES {
            assert_eq!(read(&place.replace('~', text)), ty, "{place} {text}");
            for mark in ["?", " ?", " /* may be null */ ?"] {
                let source = place.replace('~', &format!("{text}{mark}"));
                assert_eq!(read(&source), optional(ty.clone()), "{source}");
            }
        }
    }
}

/// A second `?` would say nothing more: it is refused where it is.
#[test]
fn a_type_takes_one_mark() {
    for text in [
        "int??",
        "[int]??",
        "Reading? ?",
        "{str: int?}??",
        "[int??]",
        "(str, bool? ?)",
    ] {
        for place in PLACES {
            let source = place.replace('~', text);
            let second = place.find('~').unwrap() + text.rfind('?').unwrap();
            match parse(&source) {
                Err(ParseError::Located {
                    position,
                    line,
                    message,
                    hint,
                    ..
                }) => {
                    assert_eq!(position, second, "{source}");
                    assert_eq!(
                        line,
                        1 + source[..position].matches('\n').count(),
                        "{source}"
                    );
                    assert_eq!(message, "a type takes one `?`");
                    let said = "`?` says that the value may be null: write it once";
                    assert_eq!(hint.as_deref(), Some(said));
                }
                other => panic!("{other:?}\n{source}"),
            }
        }
    }
}

/// A declared type ends with its last character, its `?` when it has one: the
/// blanks and the comments after it are not of its statement.
#[test]
fn a_declared_type_ends_where_it_is_written() {
    for text in ["int", "int?", "[str]", "{str: int} ?", "Reading"] {
        let source = format!("type T = {text}   # note\n\nstream S = E\n");
        let program = parse(&source).unwrap_or_else(|e| panic!("{e:?}\n{source}"));
        let span = program.statements[0].span;
        let written = format!("type T = {text}");
        assert_eq!(&source[span.start..span.end], written, "{source}");
    }
}
