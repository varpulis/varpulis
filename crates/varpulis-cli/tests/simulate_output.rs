//! What `varpulis simulate` prints.

use std::process::Command;

/// An event whose time fields hold no time in an accepted form prints with
/// `@time_unreadable: true`, and only such an event. An event that comes in
/// with that field set to `true` has no usable time either.
#[test]
fn the_output_field_marks_only_an_unreadable_time() {
    let dir = std::env::temp_dir().join(format!("varpulis-cli-mark-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let program = dir.join("p.vpl");
    let events = dir.join("e.evt");
    std::fs::write(
        &program,
        "connector Out = console()\n\nevent T:\n    x: int\n\n\
         stream S = T .where(x > 10) .to(Out)\n\nstream R = S .emit(x: x, t: timestamp)\n",
    )
    .unwrap();
    std::fs::write(
        &events,
        "@1s T { x: 43 }\n{\"type\": \"T\", \"x\": 42, \"timestamp\": \"yesterday\"}\n\
         {\"type\": \"T\", \"x\": 44, \"timestamp\": 2000, \"@time_unreadable\": true}\n",
    )
    .unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_varpulis"))
        .arg("simulate")
        .arg("--program")
        .arg(&program)
        .arg("--events")
        .arg(&events)
        .output()
        .unwrap();
    let _ = std::fs::remove_dir_all(&dir);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let lines = |x: &str| -> Vec<String> {
        stdout
            .lines()
            .filter(|l| l.contains(&format!("\"x\":{x}")))
            .map(str::to_string)
            .collect()
    };
    // The pass-through's event and R's, for each input.
    let (mut unreadable, readable) = (lines("42"), lines("43"));
    unreadable.extend(lines("44"));
    assert_eq!(unreadable.len(), 4, "{stdout}");
    assert_eq!(readable.len(), 2, "{stdout}");
    for line in &unreadable {
        assert!(line.contains("\"@time_unreadable\":true"), "{stdout}");
        assert!(!line.contains("\"t\":"), "{stdout}");
    }
    for line in &readable {
        assert!(!line.contains("@time_unreadable"), "{stdout}");
    }
    assert!(
        readable.iter().any(|l| l.contains("\"t\":1000")),
        "{stdout}"
    );
}

/// What `check` warns about, `simulate` says too, on its error stream
/// before the count; and `check` gives a refused program's warnings with
/// its errors.
#[test]
fn the_run_and_a_refusal_print_the_warnings() {
    let dir = std::env::temp_dir().join(format!("varpulis-cli-warn-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let program = dir.join("p.vpl");
    let events = dir.join("e.evt");
    std::fs::write(
        &program,
        "stream S = A\n    .window(5s)\n    .aggregate(n: count())\n",
    )
    .unwrap();
    std::fs::write(&events, "@1s A { x: 1 }\n").unwrap();
    let run = Command::new(env!("CARGO_BIN_EXE_varpulis"))
        .arg("simulate")
        .arg("--program")
        .arg(&program)
        .arg("--events")
        .arg(&events)
        .output()
        .unwrap();
    let refused = dir.join("r.vpl");
    std::fs::write(
        &refused,
        "stream S = A as a\n    -> all B where k == a.k as b\n    -> C as c\n    \
         .within(10s)\n    .emit(n: nosuchfn(a.k))\n",
    )
    .unwrap();
    let check = Command::new(env!("CARGO_BIN_EXE_varpulis"))
        .arg("check")
        .arg(&refused)
        .output()
        .unwrap();
    let _ = std::fs::remove_dir_all(&dir);
    let stderr = String::from_utf8_lossy(&run.stderr);
    assert!(run.status.success(), "{stderr}");
    assert!(stderr.contains("1:1: warning[W004]"), "{stderr}");
    let stderr = String::from_utf8_lossy(&check.stderr);
    assert!(!check.status.success(), "{stderr}");
    assert!(stderr.contains("warning[W003]"), "{stderr}");
    assert!(stderr.contains("error[E050]"), "{stderr}");
}
