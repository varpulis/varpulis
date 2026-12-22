//! `lastPanic()` for a page that uses the class alone. The only test of its
//! binary: the hook that keeps the message is the process's, armed once.

use varpulis_engine_wasm::{last_panic, WasmEngine};

#[test]
fn a_new_engine_keeps_the_message_of_a_panic() {
    let _engine = WasmEngine::new();
    assert_eq!(last_panic(), "");
    let stopped = std::panic::catch_unwind(|| {
        panic!("the reason");
    });
    assert!(stopped.is_err());
    let last = last_panic();
    assert!(last.ends_with("the reason"), "{last}");
}
