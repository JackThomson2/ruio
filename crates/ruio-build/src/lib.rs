//! Build-time selection of ruio's engine for the target, not the host.

use std::env;

/// The engine the target's executor will run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Engine {
    /// Linux io_uring.
    Uring,
    /// Windows I/O completion port.
    Iocp,
    /// Apple kqueue.
    Kqueue,
    /// Tasks and timers without I/O.
    Park,
}

/// Whether a comma-separated `CARGO_CFG_*` variable contains `value`.
pub fn cfg_contains(var: &str, value: &str) -> bool {
    env::var(var).is_ok_and(|values| values.split(',').any(|given| given == value))
}

/// Emits target capability cfgs (`ruio_wasm_threads`, `ruio_single_threaded`)
/// for the calling crate's build script.
///
/// Stable `rustc` omits unstable target features such as `atomics` from
/// `CARGO_CFG_TARGET_FEATURE`, so `wasm32-wasip1-threads` is also matched by
/// its Cargo `TARGET` triple.
pub fn configure_target() {
    println!("cargo::rustc-check-cfg=cfg(ruio_wasm_threads, ruio_single_threaded)");
    let family_wasm = cfg_contains("CARGO_CFG_TARGET_FAMILY", "wasm");
    let target = env::var("TARGET").unwrap_or_default();
    let wasm_threads = family_wasm
        && (target == "wasm32-wasip1-threads"
            || cfg_contains("CARGO_CFG_TARGET_FEATURE", "atomics"));
    if wasm_threads {
        println!("cargo::rustc-cfg=ruio_wasm_threads");
    } else if family_wasm {
        println!("cargo::rustc-cfg=ruio_single_threaded");
    }
}

/// Emits the engine cfg for the calling crate's build script, target capability
/// cfgs via [`configure_target`], and `cfg(ruio_io)` for the full OS I/O
/// engines (`io_uring`, `iocp`, `kqueue`).
///
/// Park, whether requested explicitly (`--cfg ruio_engine="park"`) or selected
/// as the fallback for a target without an engine, emits `cfg(ruio_park)`.
pub fn configure_engine() -> Engine {
    println!("cargo::rerun-if-changed=build.rs");
    println!("cargo::rustc-check-cfg=cfg(ruio_uring, ruio_iocp, ruio_kqueue, ruio_park, ruio_io)");
    configure_target();
    if cfg_contains("CARGO_CFG_RUIO_ENGINE", "park") {
        println!("cargo::rustc-cfg=ruio_park");
        return Engine::Park;
    }
    let os = env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    let (engine, cfg) = match os.as_str() {
        "linux" => (Engine::Uring, "ruio_uring"),
        "windows" => (Engine::Iocp, "ruio_iocp"),
        "macos" | "ios" | "watchos" => (Engine::Kqueue, "ruio_kqueue"),
        _ => {
            println!("cargo::rustc-cfg=ruio_park");
            return Engine::Park;
        }
    };
    println!("cargo::rustc-cfg={cfg}");
    println!("cargo::rustc-cfg=ruio_io");
    engine
}
