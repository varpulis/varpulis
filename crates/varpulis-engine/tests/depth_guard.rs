//! The whole path, parse to evaluation, on deep input: a clean error or a
//! result, never an abort.
//!
//! The parser refuses a tree deeper than its limit, and everything after it
//! (validation, loading into the engine, evaluating an event, dropping the
//! program) recurses on the caller's thread. So the deepest program the
//! parser accepts runs here on the stack of a tokio worker, 2 MB; a debug
//! build, whose frames are several times larger, gets 8 MB.

use varpulis_engine::Program;

const HEAD: &str = "event Order:\n    x: float\n    c: bool\n\n";

fn emit(expr: &str) -> String {
    format!("{HEAD}stream S = Order\n    .where(x > 0.0)\n    .emit(v: {expr})\n")
}

fn constructs(n: usize) -> Vec<(&'static str, String)> {
    let mut all = vec![
        (
            "else if",
            emit(&format!("{}1", "if c then 1 else ".repeat(n / 8))),
        ),
        // `1 ** 1 ** ... ** 2` has a value at every depth; with 2s, the
        // tower is past the 64-bit integers and refused (E062).
        ("**", emit(&format!("{}2", "1 ** ".repeat(n)))),
        ("=>", emit(&format!("{}1", "a => ".repeat(n)))),
        ("+", emit(&format!("{}x", "x + ".repeat(n)))),
        ("== or", emit(&format!("{}c", "x == 1.0 or ".repeat(n)))),
        ("string +", emit(&format!("\"a\"{}", " + \"a\"".repeat(n)))),
        (".member", emit(&format!("x{}", ".a".repeat(n)))),
        // A method is an access and a call.
        ("call", emit(&format!("x{}", ".abs()".repeat(n / 2)))),
        ("index", emit(&format!("x{}", "[0]".repeat(n)))),
        // Past the lists that the constant holds, there is no value.
        (
            "index of a constant",
            format!(
                "const K = [[1]]\n{}",
                emit(&format!("K{} ?? 1", "[0]".repeat(n)))
            ),
        ),
        (
            "where",
            format!(
                "{HEAD}stream S = Order\n    .where({}x > 0.0)\n    .emit(v: x)\n",
                "x + ".repeat(n)
            ),
        ),
    ];
    if n <= 3000 {
        let mut f = format!("{HEAD}fn f() -> int:\n");
        for depth in 1..=n {
            f.push_str(&" ".repeat(depth));
            f.push_str("for i in [1]:\n");
        }
        f.push_str(&" ".repeat(n + 1));
        f.push_str("return 1\n return 1\nstream S = Order\n    .emit(v: f())\n");
        all.push(("for", f));
    }
    all
}

fn on_worker_stack(run: impl FnOnce() + Send + 'static) {
    let stack = if cfg!(debug_assertions) { 8 } else { 2 } << 20;
    std::thread::Builder::new()
        .stack_size(stack)
        .spawn(run)
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn deep_programs_compile_evaluate_or_are_refused() {
    on_worker_stack(|| {
        // 240 is just under the limit, once the prelude's levels are added.
        for n in [10, 100, 240, 300, 10_000, 1_000_000] {
            for (name, source) in constructs(n) {
                let checked = Program::check(&source);
                match Program::compile(&source) {
                    Ok(mut program) => {
                        assert!(n <= 240, "{name} at {n} was accepted");
                        assert!(checked.is_ok(), "{name} at {n}: {checked:?}");
                        program
                            .feed_json("Order", br#"{"x": 1.0, "c": true}"#)
                            .unwrap_or_else(|e| panic!("{name} at {n}: {e}"));
                    }
                    Err(error) => {
                        assert!(n > 240, "{name} at {n}: {error}");
                        assert!(
                            error.to_string().contains("nesting exceeds"),
                            "{name} at {n}: {error}"
                        );
                        assert!(checked.is_err());
                    }
                }
            }
        }
    });
}
