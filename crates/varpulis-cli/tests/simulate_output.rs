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

/// At the end of the input each stream reads its inputs in time order: a
/// pattern below reads an alert before a batch dated after it, whether the
/// pattern above waits on a filter of the batches or on a window over
/// them. The batch of `east`, inside the 10 seconds after the alert,
/// cancels the wait below: no stale alert comes.
#[test]
fn the_end_of_the_input_reads_each_stream_in_time_order() {
    let types = "event Sale:\n    u: str\n    g: str\n    v: int\n\n\
                 event Ship:\n    u: str\n    g: str\n    v: int\n\n";
    let batch = "stream Batch = Sale\n    .partition_by(g)\n    .window(20s)\n    \
                 .aggregate(g: last(g), n: count())\n    .emit(g: g, n: n)\n\n";
    let below = "pattern Unanswered =\n    Alert as a\n    -> NOT Batch where g == a.g\n    \
                 within 10s\n\nstream Stale = Unanswered\n    .emit(g: a.g)\n";
    let big = "stream Big = Batch\n    .where(n > 0)\n    .emit(g: g, n: n)\n\n";
    let daily = "stream Daily = Batch\n    .partition_by(g)\n    .window(40s)\n    \
                 .aggregate(g: last(g), n: count())\n    .emit(g: g, n: n)\n\n";
    let event =
        |at: u32, ty: &str, g: &str| format!("@{at}s {ty} {{ u: \"u\", g: \"{g}\", v: 0 }}\n");
    let between: String = [
        (0, "Sale", "north"),
        (10, "Ship", "east"),
        (18, "Sale", "east"),
        (27, "Sale", "west"),
    ]
    .iter()
    .map(|(at, ty, g)| event(*at, ty, g))
    .collect();
    let over: String = [
        (0, "Sale", "north"),
        (25, "Sale", "north"),
        (62, "Sale", "x"),
        (70, "Ship", "east"),
        (80, "Sale", "east"),
        (90, "Sale", "west"),
    ]
    .iter()
    .map(|(at, ty, g)| event(*at, ty, g))
    .collect();
    let dir = std::env::temp_dir().join(format!("varpulis-cli-order-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    for (name, read, above, events) in [
        ("between", big, "Big", between),
        ("over", daily, "Daily", over),
    ] {
        let alert = format!(
            "pattern Unbatched =\n    Ship as s\n    -> NOT {above} where g == s.g\n    \
             within 25s\n\nstream Alert = Unbatched\n    .emit(g: s.g)\n\n"
        );
        let program = dir.join(format!("{name}.vpl"));
        let input = dir.join(format!("{name}.evt"));
        std::fs::write(&program, format!("{types}{batch}{read}{alert}{below}")).unwrap();
        std::fs::write(&input, events).unwrap();
        let out = Command::new(env!("CARGO_BIN_EXE_varpulis"))
            .arg("simulate")
            .arg("--program")
            .arg(&program)
            .arg("--events")
            .arg(&input)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let of = |ty: &str| -> Vec<&str> {
            stdout
                .lines()
                .filter(|l| l.contains(&format!("\"event_type\":\"{ty}\"")))
                .collect()
        };
        let alerts = of("Alert");
        assert_eq!(alerts.len(), 1, "{name}\n{stdout}");
        assert!(alerts[0].contains("\"g\":\"east\""), "{name}\n{stdout}");
        assert!(of("Stale").is_empty(), "{name}\n{stdout}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}
