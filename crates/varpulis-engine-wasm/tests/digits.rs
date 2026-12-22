//! A program computes the same number in every build, to the last bit: here
//! in the native one, over the rows of `tests/playground/digits.tsv`, which
//! `tests/playground/test_playground.py` runs in the browser.

use std::collections::HashMap;
use std::path::Path;

use serde_json::{json, Value};
use varpulis_engine_wasm::simulate::run;

/// The most literals one `.emit()` computes.
const LITERALS: usize = 100;

/// What an expression gives for the values of `x` and `y`.
struct Row<'t> {
    expression: &'t str,
    /// One value, or those of a window, or of the events of a step.
    x: Vec<&'t str>,
    y: Option<&'t str>,
    /// A number, `none` for no value, or `cut` for an evaluation past its
    /// budget, which gives no output.
    result: &'t str,
}

impl Row<'_> {
    fn of_a_step(&self) -> bool {
        self.expression.contains("b.x")
    }

    /// The number it gives.
    fn number(&self) -> Option<&str> {
        (!matches!(self.result, "none" | "cut")).then_some(self.result)
    }
}

fn rows(table: &str) -> Vec<Row<'_>> {
    let lines = table.lines().filter(|line| !line.starts_with('#'));
    lines
        .map(|line| {
            let columns: Vec<&str> = line.split('\t').collect();
            let [expression, x, y, result] = columns[..] else {
                panic!("four columns: {line:?}");
            };
            Row {
                expression,
                x: x.split(' ').collect(),
                y: (y != "-").then_some(y),
                result,
            }
        })
        .collect()
}

/// The stream that computes the expression of `row` on the events of type
/// `name`: on each, in a window on them, or on the events of the step `b`.
fn stream(name: &str, row: &Row) -> String {
    let (expression, size) = (row.expression, row.x.len());
    let computes = if row.of_a_step() {
        format!(
            "Start{name} as a\n    -> all {name} as b\n    -> End{name}\n    \
             .emit(n: a.n, given: {expression})"
        )
    } else if size == 1 {
        format!("{name}\n    .emit(n: n, given: {expression})")
    } else {
        format!(
            "{name}\n    .window({size})\n    .aggregate(n: last(n), given: {expression})\n    \
             .emit(n: n, given: given)"
        )
    };
    format!("stream S{name} = {computes}\n")
}

/// `expression` with its literals in the place of `x` and `y`.
fn written(row: &Row) -> String {
    let mut text = String::new();
    let mut word = String::new();
    for c in row.expression.chars().chain([' ']) {
        if c.is_alphanumeric() {
            word.push(c);
            continue;
        }
        match (word.as_str(), row.y) {
            ("x", _) => text += &format!("({})", row.x[0]),
            ("y", Some(y)) => text += &format!("({y})"),
            _ => text += &word,
        }
        word.clear();
        text.push(c);
    }
    text
}

/// What a field holds: a number as its shortest text that reads back the
/// same bits (`-0.0` is not `0.0`, and `8.0` is not `8`), or `none`.
fn text(field: &Value) -> String {
    match field {
        Value::Null => "none".to_string(),
        number => number.to_string(),
    }
}

#[test]
fn a_program_computes_the_numbers_of_the_table() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/playground/digits.tsv");
    let table = std::fs::read_to_string(path).unwrap();
    let rows = rows(&table);

    // A stream for each expression, which reads `x` and `y` in its events;
    // and the same with literals, computed as they are written.
    let mut streams: HashMap<(&str, usize), String> = HashMap::new();
    let mut program = String::new();
    let mut events = String::new();
    for (n, row) in rows.iter().enumerate() {
        let next = format!("E{}", streams.len());
        let name = streams
            .entry((row.expression, row.x.len()))
            .or_insert_with(|| {
                program += &stream(&next, row);
                next
            });
        let mut event = |event_type: &str, fields: &str| {
            events += &format!("{{\"event_type\":\"{event_type}\",\"n\":{n}{fields}}}\n");
        };
        if row.of_a_step() {
            event(&format!("Start{name}"), "");
        }
        for x in &row.x {
            let y = row.y.map_or(String::new(), |y| format!(",\"y\":{y}"));
            event(name, &format!(",\"x\":{x}{y}"));
        }
        if row.of_a_step() {
            event(&format!("End{name}"), "");
        }
    }
    let with_literals: Vec<(usize, String)> = rows
        .iter()
        .enumerate()
        .filter(|(_, row)| row.x.len() == 1 && row.number().is_some())
        .map(|(n, row)| (n, format!("w{n}: {}", written(row))))
        .collect();
    // An expression by itself: the fields of an `.emit()` share a budget.
    let same = |a: usize, b: usize| rows[a].expression == rows[b].expression;
    let of_one = with_literals.chunk_by(|(a, _), (b, _)| same(*a, *b));
    for (i, literals) in of_one
        .flat_map(|of_one| of_one.chunks(LITERALS))
        .enumerate()
    {
        let fields: Vec<&str> = literals.iter().map(|(_, field)| field.as_str()).collect();
        program += &format!("stream W{i} = Start\n    .emit({})\n", fields.join(", "));
    }
    events += "{\"event_type\":\"Start\"}\n";

    let out = run(&program, &events);
    let errors: Vec<_> = out.notes.iter().filter(|n| n.severity == "error").collect();
    assert!(out.ok && errors.is_empty(), "{errors:?}");
    let mut read: HashMap<usize, String> = HashMap::new();
    let mut literal: HashMap<usize, String> = HashMap::new();
    for emit in &out.emits {
        match emit["n"].as_u64() {
            Some(n) => {
                read.insert(n as usize, text(&emit["given"]));
            }
            None => {
                for (n, _) in &with_literals {
                    if let Some(number) = emit.get(format!("w{n}")) {
                        literal.insert(*n, text(number));
                    }
                }
            }
        }
    }

    let mut wrong = Vec::new();
    for (n, row) in rows.iter().enumerate() {
        let number = row.number().map(serde_json::from_str::<Value>);
        let expected = number.map_or(row.result.to_string(), |number| text(&number.unwrap()));
        let what = json!([row.expression, row.x, row.y]);
        let given = read.get(&n).map_or("cut", String::as_str);
        if given != expected {
            wrong.push(format!("{what}: {given}, not {expected}"));
        }
        if row.x.len() == 1 && row.number().is_some() && literal.get(&n) != Some(&expected) {
            wrong.push(format!(
                "{what} written: {:?}, not {expected}",
                literal.get(&n)
            ));
        }
    }
    assert!(
        wrong.is_empty(),
        "{} of {} rows:\n{}",
        wrong.len(),
        rows.len(),
        wrong[..wrong.len().min(40)].join("\n")
    );
}
