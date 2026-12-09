//! Build-time selection of ruio's engine for the target, not the host.

use std::env;

/// The engine the target's executor will run.
#[derive(Debug)]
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

/// Emits the engine cfg for the calling crate's build script, and with it
/// `cfg(ruio_io)`, which every engine that runs I/O has, so that code gates
/// what they all offer without naming them. Park, whether requested
/// explicitly or selected for a target without I/O, emits neither.
pub fn configure_engine() -> Engine {
    println!("cargo::rerun-if-changed=build.rs");
    println!("cargo::rustc-check-cfg=cfg(ruio_uring, ruio_iocp, ruio_kqueue, ruio_io)");
    if cfg_contains("CARGO_CFG_RUIO_ENGINE", "park") {
        return Engine::Park;
    }
    let os = env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    let (engine, cfg) = match os.as_str() {
        "linux" => (Engine::Uring, "ruio_uring"),
        "windows" => (Engine::Iocp, "ruio_iocp"),
        "macos" | "ios" | "watchos" => (Engine::Kqueue, "ruio_kqueue"),
        _ => return Engine::Park,
    };
    println!("cargo::rustc-cfg={cfg}");
    println!("cargo::rustc-cfg=ruio_io");
    engine
}
