//! Programs that nest one construct as deep as asked, for the test binaries
//! that check how a deep one is refused.

pub const HEAD: &str = "event Order:\n    x: float\n    c: bool\n\n";

pub fn emit(expr: &str) -> String {
    format!("{HEAD}stream S = Order\n    .where(x > 0.0)\n    .emit(v: {expr})\n")
}

/// Nested blocks, one space of indentation each, so the source stays
/// quadratic only in small depths.
fn blocks(header: &str, n: usize) -> String {
    let mut out = format!("{HEAD}fn f() -> int:\n");
    for depth in 1..=n {
        out.push_str(&" ".repeat(depth));
        out.push_str(header);
        out.push('\n');
    }
    out.push_str(&" ".repeat(n + 1));
    out.push_str("return 1\n return 1\n");
    out
}

/// Every construct, its source at depth `n`, and the text the error must
/// point at when it is refused (alternatives split by `|`).
pub fn constructs(n: usize) -> Vec<(&'static str, String, &'static str)> {
    let mut all = vec![
        ("else if", emit(&format!("{}1", "if c then 1 else ".repeat(n))), "if"),
        ("**", emit(&format!("{}2", "2 ** ".repeat(n))), "**"),
        ("=>", emit(&format!("{}1", "a => ".repeat(n))), "=>"),
        ("+", emit(&format!("{}x", "x + ".repeat(n))), "+"),
        ("or", emit(&format!("{}x", "x or ".repeat(n))), "or"),
        (
            "== or",
            emit(&format!("{}c", "x == 1.0 or ".repeat(n))),
            "or|==",
        ),
        (".member", emit(&format!("x{}", ".a".repeat(n))), "."),
        ("call", emit(&format!("x{}", "()".repeat(n))), "("),
        ("index", emit(&format!("x{}", "[0]".repeat(n))), "["),
        (
            "where",
            format!("{HEAD}stream S = Order as a\n    -> Order where {}x > 0.0 as b\n    .within(10s)\n    .emit(v: a.x)\n", "x + ".repeat(n)),
            "+",
        ),
        (
            "->",
            format!("{HEAD}pattern P = {}Order within 10s\n", "Order -> ".repeat(n)),
            "->",
        ),
        // A newline does not end an expression.
        (
            "multiline +",
            format!("{HEAD}const k = 1\n{}", "+ 1\n".repeat(n)),
            "+",
        ),
        // A timestamp's `-` belongs to it; the ones after it do not.
        (
            "timestamp -",
            emit(&format!("@2026-01-01{}", "-x".repeat(n))),
            "-",
        ),
    ];
    // Blocks are quadratic in source size.
    if n <= 3000 {
        all.push(("for", blocks("for i in [1]:", n), "for|in|["));
        all.push(("while", blocks("while false:", n), "while"));
        all.push(("fn", blocks("fn g() -> int:", n), "fn|(|->|int"));
    }
    all
}
