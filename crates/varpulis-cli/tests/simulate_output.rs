//! What `varpulis simulate` prints.

use std::process::Command;

/// An event whose time fields hold no time in an accepted form: the mark
/// that says so stays inside the engine and is never printed.
#[test]
fn the_unreadable_time_mark_is_not_printed() {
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
        "{\"type\": \"T\", \"x\": 42, \"timestamp\": \"yesterday\"}\n",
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
    // The pass-through's event and R's, neither with a time to read.
    assert_eq!(stdout.matches("\"x\":42").count(), 2, "{stdout}");
    assert!(!stdout.contains("\"t\":"), "{stdout}");
    assert!(!stdout.contains("#time unreadable"), "{stdout}");
}
