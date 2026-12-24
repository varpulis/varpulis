//! What a constant holds stands in the place of its name: a statement that names
//! one is, once read, the statement that has the value written there.

use std::cell::Cell;
use std::sync::Arc;

use varpulis_core::ast::{
    ConfigValue, ConnectorParam, Expr, NamedArg, SelectItem, Stmt, StreamOp, StreamSource, UnaryOp,
};
use varpulis_core::constant::Constant;
use varpulis_core::span::Spanned;
use varpulis_core::validate::args::render;
use varpulis_parser::parse;

/// The statements of `source`, with the name of each constant.
fn named(source: &str) -> Vec<Spanned<Stmt>> {
    let program = parse(source).unwrap_or_else(|e| panic!("{e}\n{source}"));
    program.statements
}

/// The statements of `source`, with what each constant holds, and each entry of
/// one, written out in its place. A constant holds the number `-5`, which the
/// quantile of a `percentile()` has as it is written.
fn statements(source: &str) -> Vec<Spanned<Stmt>> {
    fn write_out(e: &mut Expr) {
        if !std::ptr::eq(e.literal(), e) {
            *e = e.literal().clone();
        }
        e.each_child_mut(&mut write_out);
        if let Expr::Unary { op, expr } = &*e {
            if let (UnaryOp::Neg, Expr::Int(n)) = (op, &**expr) {
                *e = Expr::Int(-n);
            }
        }
    }
    let held = |params: &mut Vec<ConnectorParam>| {
        for param in params {
            param.value = param.value.held().into_owned();
        }
    };
    let mut statements = named(source);
    for stmt in &mut statements {
        match &mut stmt.node {
            Stmt::ConnectorDecl { params, .. } => held(params),
            Stmt::StreamDecl { source, ops, .. } => {
                if let StreamSource::FromConnector { params, .. } = source {
                    held(params);
                }
                source.expressions_mut().into_iter().for_each(write_out);
                for op in ops {
                    if let StreamOp::To { params, .. } = op {
                        held(params);
                    } else {
                        op.expressions_mut().into_iter().for_each(write_out);
                    }
                }
            }
            Stmt::PatternDecl { expr, within, .. } => {
                let steps = expr.items_mut().into_iter();
                let filters = steps.filter_map(|step| step.filter.as_mut());
                filters.chain(within).for_each(write_out);
            }
            Stmt::FnDecl { body, .. } => {
                for stmt in body {
                    stmt.node.each_expr_mut(&mut write_out);
                }
            }
            stmt => stmt.each_expr_mut(&mut write_out),
        }
    }
    statements
}

/// A value of each kind.
const VALUES: &[&str] = &[
    "5",
    "-5",
    "2.5",
    "true",
    "null",
    "\"k\"",
    "\"\"",
    "90s",
    "@2026-12-01",
    "[1, \"a\", [2]]",
    "{a: 5, b: {c: \"d\"}}",
    "1..4",
];

/// The ways to declare a constant `C` of the value `@`.
const DECLARATIONS: &[&str] = &[
    "const C = @\n",
    "let C = @\n",
    "const C = D\nconst D = @\n",
    // Computed, each to the value.
    "const C = [null, @][1]\n",
    "let C = {a: @}.a\n",
    "const C = null ?? @\n",
    "const C = if 2 * 2 > 3 and \"a\" in \"abc\" then @ else D\nlet D = 1\n",
    "let C = [[0], [1, D]][-1][1:][0]\nlet D = @\n",
];

/// The operators of a stream over the events of `A`, `@` standing for a value.
const OPERATORS: &[&str] = &[
    ".where(@)",
    ".where(v > @ and k == @)",
    ".where(k in @)",
    ".where(f(v, @))",
    ".where(k.starts_with(@))",
    ".where(@.contains(k))",
    ".filter(v > @)",
    ".select(x: @)",
    ".select(v, x: v + @)",
    ".emit(x: @)",
    ".emit as Out(x: @, y: v ** @)",
    ".emit(x: [@, 1], y: {a: @})",
    ".emit(x: xs[@], y: xs[@:@], z: xs[:@])",
    ".emit(x: @[0], y: @[1:], z: @.a, w: @?.a)",
    ".emit(x: if @ then @ else @)",
    ".emit(x: not @, y: -@, z: ~@)",
    ".emit(x: @ ?? v, y: v ?? @, z: coalesce(v, @))",
    ".emit(x: v in @..9, y: @..=9)",
    ".emit(x: @ is null, y: @ is not null)",
    ".emit(x: xs.map(e => e + @))",
    ".emit(x: xs.map(e => { let y = @\n y + @ }))",
    ".window(@)",
    ".window(@, sliding: @)",
    ".window(session: @)",
    ".window(5m, policy: @)",
    ".window(2).aggregate(m: sum(v * @), n: percentile(v, @), o: sum(v) + @, p: @)",
    ".window(2).aggregate(m: sum(v)).having(m > @)",
    ".within(@)",
    ".limit(@)",
    ".distinct(@)",
    ".order_by(@)",
    ".watermark(out_of_order: @)",
    ".allowed_lateness(@)",
    ".pattern(p: events => events.len() > @)",
    ".process(f(@))",
    ".print(@, \"a\", @)",
    ".log(level: @, message: @, data: @)",
    ".alert(message: @)",
    ".tap(log: @)",
    ".map(e => @)",
    ".concurrent(workers: @)",
    ".enrich(M, key: @, fields: [z], cache_ttl: @, timeout: @)",
    "-> B where v > @ as b",
    "-> B as b\n    .where(b.v > @)",
    "-> B as b\n    .not(N where v > @)",
    "-> all B as b\n    .trend_aggregate(n: sum_trends(b.v * @))",
];

/// Other statements.
const STATEMENTS: &[&str] = &[
    "stream S = A where v > @ as a\n    .emit(x: 1)\n",
    "stream S = A where v > @\n    .emit(x: 1)\n",
    "stream S = sequence(a: A where v < @, b: B where v > a.v + @)\n    .within(1m)\n",
    "stream S = sequence(a: A .within(@), b: B)\n    .within(@)\n",
    "stream S = merge(stream X = A.where(v > @), B)\n    .emit(x: 1)\n",
    "stream S = join(A, B)\n    .on(A.k == B.k and A.v > @)\n    .window(@)\n",
    "stream S = timer(@)\n    .emit(x: 1)\n",
    "stream S = timer(1m, initial_delay: @)\n    .emit(x: 1)\n",
    "pattern P = A where v > @ as a -> B where v < @ within @\n",
    "pattern P = (A where v > @ as a) and (B where v < @ as b) within 1m\n",
    "pattern P = (A where v > @ as a) or (B where v < @ as b) within 1m\n",
    "fn f(x: int) -> any:\n    return x + @\n",
    "fn f(x: int) -> any:\n    let y = @\n    var z = @\n    z := z + @\n    return y\n",
    "fn f(x: int) -> any:\n    if x > @:\n        return @\n    elif x == @:\n        return 1\n    \
     else:\n        return [@]\n",
    "fn f(x: int) -> any:\n    for i in @:\n        if i == @:\n            break\n    @\n",
    "fn f(x: int) -> any:\n    while x > @:\n        return @\n    return 0\n",
    "fn f(x: int):\n    emit Note(v: @)\n",
    "var q = @\n",
    "var q = 1\nq := q + @\n",
];

/// `@` of `program` stands for `value`, and `declaration` declares a constant
/// of that value below it: the statements of the program are the same with the
/// name of the constant there. The name is as long as the value, which leaves
/// each statement where it is.
fn check(program: &str, value: &str, declaration: &str) {
    let meant = statements(&program.replace('@', value));
    let name = format!("{:_<1$}", "C", value.len());
    let declaration = declaration.replace("C ", &format!("{name} "));
    let source = format!(
        "{}{}",
        program.replace('@', &name),
        declaration.replace('@', value)
    );
    assert_eq!(statements(&source)[..meant.len()], meant[..], "{source}");
}

/// The next of the ways to declare a constant that holds `value`. A range
/// stays one as it is written, and is the list of its integers once computed.
fn declaration(value: &str) -> &'static str {
    thread_local!(static NEXT: Cell<usize> = const { Cell::new(0) });
    loop {
        let next = NEXT.replace(NEXT.get() + 1);
        let declaration = DECLARATIONS[next % DECLARATIONS.len()];
        if !value.contains("..") || declaration.starts_with("const C = @") {
            return declaration;
        }
    }
}

#[test]
fn a_constant_is_its_value_wherever_an_expression_reads_it() {
    let operators = OPERATORS
        .iter()
        .map(|op| format!("stream S = A as a\n    {op}\n    .emit(z: 0)\n"));
    for program in operators.chain(STATEMENTS.iter().map(ToString::to_string)) {
        let program = program.replace('@', "(@)");
        for value in VALUES {
            check(&program, value, declaration(value));
        }
    }
    // Each way to declare each value, in one place.
    for value in VALUES.iter().filter(|value| !value.contains("..")) {
        for declaration in DECLARATIONS {
            check("var q = @\n", value, declaration);
        }
    }
}

/// An entry of a constant is its value, wherever an expression reads it: the
/// tree has neither the map nor the list. An entry that the constant does not
/// hold, or that is null, has no value: it stays as it is written, for the
/// checker to say.
#[test]
fn an_entry_of_a_constant_is_its_value() {
    const DECLARED: &str = "const C = {here: @, there: [0, @]}\n";
    const PATHS: [&str; 5] = [
        "C.here",
        "C[\"here\"]",
        "C?.here",
        "C.there[1]",
        "C[\"there\"][-1]",
    ];
    let operators = OPERATORS
        .iter()
        .map(|op| format!("stream S = A as a\n    {op}\n    .emit(z: 0)\n"));
    let programs = operators.chain(STATEMENTS.iter().map(ToString::to_string));
    for (i, program) in programs.enumerate() {
        // The checker reads a quantile as it is written.
        let program = program.replace("percentile(v, @)", "percentile(v, 1)");
        for value in VALUES {
            if value.contains("..") || *value == "null" {
                continue;
            }
            let path = PATHS[i % PATHS.len()];
            let width = path.len().max(value.len());
            let of = |written: &str| program.replace('@', &format!("({written:width$})"));
            let meant = statements(&of(value));
            let source = format!("{}{}", of(path), DECLARED.replace('@', value));
            assert_eq!(statements(&source)[..meant.len()], meant[..], "{source}");
        }
    }
    let read = |path: &str| {
        let source = format!("const C = {{here: 5, there: [0, 1], none: null}}\nvar q = {path}\n");
        match statements(&source).swap_remove(1).node {
            Stmt::VarDecl { value, .. } => value,
            other => panic!("{other:?}"),
        }
    };
    for (path, whole) in [
        ("C.nowhere", "{here: 5, there: [0, 1], none: null}.nowhere"),
        ("C.none", "{here: 5, there: [0, 1], none: null}.none"),
        ("C.there[7]", "[0, 1][7]"),
        ("C.here.x", "5.x"),
    ] {
        let whole = whole.replace("5.x", "(5).x");
        assert_eq!(read(path), read(&whole), "{path}");
        assert!(!matches!(read(path), Expr::Int(_) | Expr::Null), "{path}");
    }
}

/// A parameter is worked out as the value of a constant is: an operation on
/// numbers gives its number, and a `+` joins a text to what is beside it, part
/// by part.
#[test]
fn a_parameter_holds_what_its_expression_gives() {
    use ConfigValue::{Array, Bool, Concat, Duration, Float, Ident, Int, Map, Str};
    let text = |text: &str| Str(text.to_string());
    let declared = "const BASE = 4221\nconst PORTS = [22, 443]\nconst HALF = 0.5\n\
                    const HOSTS = {eu: \"nats\", by: {us: \"mqtt\"}}\nconst WAIT = 5s\n";
    for (written, held) in [
        ("BASE + 1", Int(4222)),
        ("4221 + 1", Int(4222)),
        ("BASE + BASE", Int(8442)),
        ("BASE * 2 - 1", Int(8441)),
        ("-BASE", Int(-4221)),
        ("BASE / 2", Int(2110)),
        ("BASE * HALF", Float(2110.5)),
        ("2 * WAIT", Duration(10_000_000_000)),
        ("WAIT + WAIT", Duration(10_000_000_000)),
        ("BASE > 1", Bool(true)),
        ("PORTS[0]", Int(22)),
        ("PORTS[-1] + 1", Int(444)),
        ("HOSTS.eu", text("nats")),
        ("HOSTS[\"eu\"]", text("nats")),
        ("HOSTS.by.us", text("mqtt")),
        ("HOSTS.fr ?? \"none\"", text("none")),
        ("if BASE > 1 then \"a\" else \"b\"", text("a")),
        (
            "\"nats://\" + HOSTS.eu + \":\" + BASE",
            Concat(vec![text("nats://"), text("nats"), text(":"), Int(4221)]),
        ),
        ("\"a\" + 1 + 2", Concat(vec![text("a"), Int(1), Int(2)])),
        ("PORTS", Array(vec![Int(22), Int(443)])),
        ("[BASE, PORTS[0] + 1]", Array(vec![Int(4221), Int(23)])),
        (
            "{base: BASE, half: HALF}",
            Map(vec![
                ("base".to_string(), Int(4221)),
                ("half".to_string(), Float(0.5)),
            ]),
        ),
        ("localhost", Ident("localhost".to_string())),
    ] {
        for program in [
            "connector M = mqtt(one: @, other: 1)\n",
            "stream S = E.from(M, one: @)\n",
            "stream S = E\n    .to(M, one: @)\n",
        ] {
            let source = format!("{}{declared}", program.replace('@', written));
            let first = statements(&source).swap_remove(0).node;
            let params = match first {
                Stmt::ConnectorDecl { params, .. } => params,
                Stmt::StreamDecl {
                    source: StreamSource::FromConnector { params, .. },
                    ..
                } => params,
                Stmt::StreamDecl { mut ops, .. } => match ops.remove(0) {
                    StreamOp::To { params, .. } => params,
                    other => panic!("{other:?}"),
                },
                other => panic!("{other:?}"),
            };
            assert_eq!(params[0].value, held, "{source}");
        }
    }
}

/// A constant is held once, however many places read it, in a stream, in a
/// function or in another constant; and each place says what is written there.
#[test]
fn all_that_reads_a_constant_shares_what_it_holds() {
    let source = "const SITES = {eu: [\"a\", \"b\"], us: []}\nlet KNOWN = SITES\n\
                  const LIMIT = 4\nconst ALL = [KNOWN, SITES]\n\
                  stream S = A as a\n    .where(k in SITES.eu or v > LIMIT * 2)\n    \
                  .emit(x: SITES[k], y: xs.map(e => KNOWN), z: LIMIT)\n\
                  fn f(k: str) -> any:\n    for e in SITES:\n        return {all: ALL}\n";
    fn constants<'e>(e: &'e Expr, all: &mut Vec<&'e Arc<Constant>>) {
        if let Expr::Constant(constant) = e {
            all.push(constant);
            constants(constant.written(), all);
        }
        e.each_child(&mut |child| constants(child, all));
    }
    let statements = named(source);
    let mut all = Vec::new();
    for stmt in &statements {
        match &stmt.node {
            Stmt::StreamDecl { ops, .. } => {
                let read = ops.iter().flat_map(StreamOp::expressions);
                read.for_each(|e| constants(e, &mut all));
            }
            Stmt::FnDecl { body, .. } => {
                for stmt in body {
                    let mut read = |e, _| constants(e, &mut all);
                    stmt.node.each_expr(stmt.span, &mut read);
                }
            }
            other => other.each_expr(stmt.span, &mut |e, _| constants(e, &mut all)),
        }
    }
    for (name, places) in [("SITES", 4), ("KNOWN", 2), ("LIMIT", 1), ("ALL", 1)] {
        let is_named = |e: &Expr| matches!(e, Expr::Ident(written) if written == name);
        let named: Vec<_> = all.iter().filter(|c| is_named(c.written())).collect();
        assert_eq!(named.len(), places, "{name}");
        let held = named[0].literal();
        assert!(
            named.iter().all(|c| std::ptr::eq(c.literal(), held)),
            "{name}"
        );
    }
    let of = |name: &str| {
        let is_named = |e: &Expr| matches!(e, Expr::Ident(written) if written == name);
        all.iter()
            .find(|c| is_named(c.written()))
            .unwrap()
            .literal()
    };
    assert!(std::ptr::eq(of("SITES"), of("KNOWN")));
}

/// The path to an entry of a constant is what the constant holds there, itself,
/// however long the path is and however many constants hold one another on the way:
/// there is nothing left to walk, for the checker, on an event or at the next
/// constant. A message has the path as the program writes it.
#[test]
fn a_path_to_an_entry_is_the_entry_that_the_constant_holds() {
    let is_the_list = |declared: &str, read: &str| {
        let looks_up = |list: &str| format!("stream S = A\n    .where(v in {list})\n");
        let source = format!(
            "const L = [1, 2, 3]\n{declared}{}{}",
            looks_up("L"),
            looks_up(read)
        );
        let mut lists = Vec::new();
        for stmt in named(&source) {
            if let Stmt::StreamDecl { ops, .. } = stmt.node {
                match ops.into_iter().next() {
                    Some(StreamOp::Where(Expr::Binary { right, .. })) => lists.push(*right),
                    other => panic!("{other:?}\n{source}"),
                }
            }
        }
        for (list, read) in lists.iter().zip(["L", read]) {
            assert!(matches!(list, Expr::Constant(_)), "{list:?}\n{source}");
            assert_eq!(render(list), read);
            let held = lists[0].literal();
            assert!(std::ptr::eq(list.literal(), held), "{read}\n{source}");
        }
    };
    for depth in [3, 6, 9] {
        let nested = (0..depth).fold("L".to_string(), |read, _| format!("[{read}, {read}][0]"));
        is_the_list("", &nested);
    }
    // Each constant holds the entry of the one before it, or that one whole.
    for (first, next, read) in [
        ("[L]", "[C@[0]]", "C30[0]"),
        ("{a: L}", "{a: C@.a, b: 1}", "C30.a"),
        ("{a: L}", "{a: C@?.a}", "C30[\"a\"]"),
        ("[[L]]", "[[C@[0][-1]], 1]", "C30[0][0]"),
        ("{a: L}", "{a: C@}", &format!("C30{}", ".a".repeat(31))),
    ] {
        let mut declared = format!("const C0 = {first}\n");
        for i in 0..30 {
            let next = next.replace('@', &i.to_string());
            declared.push_str(&format!("const C{} = {next}\n", i + 1));
        }
        is_the_list(&declared, read);
    }
}

/// A message quotes an operation, or a path, by the names of the constants it
/// reads. What each part of it gives is not kept.
#[test]
fn an_operation_keeps_no_text_of_its_parts() {
    fn texts(e: &Expr, all: &mut Vec<Arc<str>>) {
        match e {
            Expr::Str(text) => all.push(Arc::clone(text)),
            Expr::Constant(constant) => {
                texts(constant.literal(), all);
                if !std::ptr::eq(constant.written(), constant.literal()) {
                    texts(constant.written(), all);
                }
            }
            e => e.each_child(&mut |child| texts(child, all)),
        }
    }
    let joined = " + \"a\"".repeat(200);
    for read in ["T", "H.t", "[T + \"a\", \"b\"][0]"] {
        let source = format!(
            "const T = \"{}\"\nconst H = {{t: T}}\nstream S = A\n    .where(k == {read}{joined})\n",
            "x".repeat(60_000)
        );
        let mut held = Vec::new();
        for stmt in named(&source) {
            if let Stmt::StreamDecl { ops, .. } = &stmt.node {
                let read = ops.iter().flat_map(StreamOp::expressions);
                read.for_each(|e| texts(e, &mut held));
            }
            let mut declared = |e, _| texts(e, &mut held);
            stmt.node.each_expr(stmt.span, &mut declared);
        }
        held.sort_by_key(|text| text.as_ptr());
        held.dedup_by_key(|text| text.as_ptr());
        let bytes: usize = held.iter().map(|text| text.len()).sum();
        assert!(bytes < 2 * source.len(), "{read}: {bytes} bytes");
    }
}

/// The serialized tree, and the printed one, have what a constant holds, once, as
/// that of a program that writes it in the place of the name.
#[test]
fn a_constant_is_serialized_as_what_it_holds() {
    let declared =
        "connector K = console()\nconst LIMIT = 12345\nconst TOP = \"t\"\nconst LIST = [12]\n\
                    const ENTRY = {a: 1}\nconst SITES = {eu: [7, [8, 9]], us: {b: 6}}\n";
    let named = "stream S = E as e\n    .where(v > LIMIT * 2 or v in LIST)\n    \
                 .emit(x: [LIMIT, k], y: ENTRY)\n    .to(K, topic: TOP + k)\n    .to(K, topic: TOP)\n\
                 stream R = E\n    .where(v in SITES.eu[1] or v in SITES[\"eu\"])\n    \
                 .emit(x: SITES.us, y: [SITES.us.b])\n\
                 fn f(k: int) -> any:\n    return if k == LIMIT then LIST else TOP\n";
    // As long as the names, for the places in the tree.
    let values = [
        ("SITES.eu[1]", "[8, 9]     "),
        ("SITES[\"eu\"]", "[7, [8, 9]]"),
        ("SITES.us.b", "6         "),
        ("SITES.us", "{b: 6}  "),
        ("LIMIT", "12345"),
        ("TOP", "\"t\""),
        ("LIST", "[12]"),
        ("ENTRY", "{a:1}"),
    ];
    let written = values
        .iter()
        .fold(named.to_string(), |program, (name, value)| {
            program.replace(name, value)
        });
    let statements = |streams: &str| {
        let program = parse(&format!("{declared}{streams}")).unwrap_or_else(|e| panic!("{e}"));
        program.statements
    };
    let (named, written) = (statements(named), statements(&written));
    let json = |statements| serde_json::to_value(statements).unwrap();
    // Printed, it has the name of the node around it, and in a topic of an
    // expression.
    let printed = |statements| {
        let text = format!("{statements:?}").replace("Constant(", "");
        text.replace("Expr(", "").replace(')', "")
    };
    assert_eq!(printed(&named), printed(&written));
    assert_eq!(json(named), json(written));
}

/// The parameters of a `connector`, of a `.from()` and of a `.to()` hold a
/// value, or what `+` joins.
#[test]
fn a_constant_is_its_value_in_the_parameters_of_a_connector() {
    for program in [
        "connector M = mqtt(host: @, port: @)\n",
        "connector M = kafka(brokers: [@, @])\n",
        "stream S = E.from(M, topic: @, qos: @)\n",
        "stream S = E\n    .to(M, topic: @, partitions: @)\n",
    ] {
        for value in ["5", "2.5", "true", "\"k\"", "90s", "[1, \"a\"]"] {
            check(program, value, declaration(value));
        }
    }
    let joined =
        "connector M = mqtt(host: \"in.\" + @)\nstream S = E.from(M, topic: @ + \"/x\")\n    \
                  .to(M, topic: \"a\" + @ + \"/x\")\n";
    check(joined, "\"eu\"", declaration("\"eu\""));
}

/// `.select(LIMIT)` gives the constant under its name, unless an event of the
/// program declares a field of that name, which it gives then.
#[test]
fn a_name_alone_in_a_select_is_the_constant() {
    let select = |event: &str, items: &str| {
        let source = format!("const LIMIT = 5\nstream S = E\n    .select({items})\n{event}");
        match statements(&source).swap_remove(1).node {
            Stmt::StreamDecl { mut ops, .. } => ops.remove(0),
            other => panic!("{other:?}"),
        }
    };
    let gives = |items: Vec<SelectItem>| StreamOp::Select(items);
    let v = || SelectItem::Field("v".to_string());
    let constant = || SelectItem::Alias("LIMIT".to_string(), Expr::Int(5));
    assert_eq!(select("", "LIMIT"), gives(vec![constant()]));
    for event in ["", "event F:\n    other: int\n"] {
        for items in ["v, LIMIT", "v, LIMIT: LIMIT", "v, LIMIT: 5"] {
            assert_eq!(
                select(event, items),
                gives(vec![v(), constant()]),
                "{items}"
            );
        }
    }
    let declared = "event F:\n    LIMIT: int\n";
    let field = SelectItem::Field("LIMIT".to_string());
    assert_eq!(select(declared, "v, LIMIT"), gives(vec![v(), field]));
    assert_eq!(
        select(declared, "v, LIMIT: LIMIT"),
        gives(vec![v(), constant()])
    );
}

/// What a constant names stays a name where the program says so: the key of a
/// value, a parameter, a function, a type, the field to partition by.
#[test]
fn a_name_that_is_not_read_as_a_value_stays() {
    for line in [
        "stream S = E\n    .partition_by(k)\n    .emit(k: 1)\n",
        "stream S = E\n    .select(k: 1)\n    .emit(x: {k: 2}, y: e.k)\n",
        "stream S = k\n    .emit(x: k(1), y: xs.k())\n",
        "stream S = E\n    .emit as k(x: 1)\n",
        "stream S = E as a -> F as b\n    .partition_by(k)\n    .within(1m)\n",
        "stream S = E as k\n    .emit(x: k.v)\n",
        "stream S = E\n    .emit(x: xs.map(k => k + 1))\n",
        "fn f(k: int) -> int:\n    return k + 1\n",
        "fn f(x: int) -> int:\n    var k = 0\n    for k in 0..x:\n        k := k + 1\n    return k\n",
        "stream S = join(k, F)\n    .on(k.v == F.v)\n    .window(1m)\n    .emit(x: k.v)\n",
        "event k:\n    k: int\n",
        "connector k = mqtt(k: 1)\n",
    ] {
        let alone = statements(line);
        let source = format!("{line}const k = 5\n");
        assert_eq!(statements(&source)[..alone.len()], alone[..], "{source}");
    }
}

/// The message of the `.alert()` of a stream over `A`, beside a few constants.
fn message(written: &str) -> String {
    let source = format!(
        "const LIMIT = 5\nconst LIMITS = {{high: 7.5, by_site: {{eu: \"low\"}}}}\n\
         const WAIT = 90s\nconst NOTE = \"see {{v}}\"\nconst NOTES = [\"a\", NOTE]\n\
         const NONE = null\nconst SITES = [\"eu\", \"us\"]\nconst AT = @2026-12-01\n\
         const NEAR = {{all: 1..5000000, n: 7}}\nlet SITE = upper(\"eu\")\nvar last = 3\n\
         stream S = A as a\n    .alert(message: {written})\n"
    );
    let Some(Stmt::StreamDecl { ops, .. }) = statements(&source).pop().map(|stmt| stmt.node) else {
        panic!("no stream\n{source}");
    };
    let [StreamOp::Alert(args)] = &ops[..] else {
        panic!("{ops:?}");
    };
    let [NamedArg {
        value: Expr::Str(text),
        ..
    }] = &args[..]
    else {
        panic!("{args:?}");
    };
    text.to_string()
}

/// A constant named in braces is its value, written as that of a field is.
#[test]
fn the_text_of_an_alert_has_the_value_of_a_constant() {
    for (written, meant) in [
        ("over {LIMIT}", "over 5"),
        ("{LIMIT}{LIMIT} {v}, {a.v}: {LIMIT}.", "55 {v}, {a.v}: 5."),
        ("{LIMITS.high} {LIMITS.by_site.eu}", "7.5 \\\"low\\\""),
        ("{WAIT} {NONE} {AT}", "90s null @2026-12-01T00:00:00Z"),
        ("{NEAR.n}", "7"),
        ("{SITES}", "[\\\"eu\\\", \\\"us\\\"]"),
        ("{LIMITS}", "{high: 7.5, by_site: {eu: \\\"low\\\"}}"),
        ("{{LIMIT}} é{LIMIT}é", "{5} é5é"),
        // Braces around anything else are text.
        ("{ LIMIT } {LIMIT", "{ LIMIT } {LIMIT"),
        ("{LIMIT + 1} {} {5}", "{LIMIT + 1} {} {5}"),
        // What the event has, and what has no value the checker judges.
        ("{a} {A} {last} {limit}", "{a} {A} {last} {limit}"),
        (
            "{LIMITS.low} {LIMIT.x} {SITE}",
            "{LIMITS.low} {LIMIT.x} {SITE}",
        ),
        // A text that names a field is not read again.
        ("{NOTE} {NOTES}", "{NOTE} {NOTES}"),
    ] {
        let meant = meant.replace("\\\"", "\"");
        assert_eq!(message(&format!("\"{written}\"")), meant);
    }
    assert_eq!(message("\"over \" + \"{LIMIT}\""), "over 5");
    assert_eq!(message("NOTE + \" over {LIMIT}\""), "see {v} over 5");
    assert_eq!(message("NOTE"), "see {v}");
}

/// A constant read by many texts is written in each, up to a bound.
#[test]
fn the_texts_of_a_program_are_bounded() {
    let source = |times: usize| {
        let written = "0123456789".repeat(6_400);
        let text = "{IOC} ".repeat(times);
        format!("const IOC = \"{written}\"\nstream S = A\n    .alert(message: \"{text}\")\n")
    };
    assert_eq!(statements(&source(10)).len(), 2);
    let error = parse(&source(2_000)).unwrap_err().to_string();
    assert!(error.contains("hold more than 1000000 values"), "{error}");
}
