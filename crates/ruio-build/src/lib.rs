//! Build-time selection of ruio's engine for the target, not the host.

use std::env;

/// The engine the target's executor will run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Engine {
    /// Linux io_uring.
    Uring,
    /// Linux epoll (`--cfg ruio_engine="epoll"`), and Android's engine.
    Epoll,
    /// Windows I/O completion port.
    Iocp,
    /// Apple kqueue.
    Kqueue,
    /// WASI Preview 2 (`wasi:io/poll`).
    WasiP2,
    /// WASI Preview 1 (`poll_oneoff`).
    WasiP1,
    /// Browser / JS host event loop (`wasm32-unknown-unknown` with
    /// `--cfg ruio_engine="js"`).
    WasmJs,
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
/// engines (`io_uring`, `epoll`, `iocp`, `kqueue`).
///
/// Park, whether requested explicitly (`--cfg ruio_engine="park"`) or selected
/// as the fallback for a target without an engine, emits `cfg(ruio_park)`.
/// On Linux `--cfg ruio_engine="epoll"` selects epoll in place of io_uring,
/// as `cfg(ruio_epoll)`; on another system the request changes nothing.
/// Android runs epoll, its SELinux policy refusing io_uring.
pub fn configure_engine() -> Engine {
    println!("cargo::rerun-if-changed=build.rs");
    println!(
        "cargo::rustc-check-cfg=cfg(ruio_uring, ruio_epoll, ruio_iocp, ruio_kqueue, ruio_wasip2, ruio_wasip1, ruio_wasm_js, ruio_park, ruio_io)"
    );
    configure_target();
    if cfg_contains("CARGO_CFG_RUIO_ENGINE", "park") {
        println!("cargo::rustc-cfg=ruio_park");
        return Engine::Park;
    }
    let arch = env::var("CARGO_CFG_TARGET_ARCH").unwrap_or_default();
    let os = env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    let target_env = env::var("CARGO_CFG_TARGET_ENV").unwrap_or_default();
    if arch == "wasm32" && os == "unknown" && cfg_contains("CARGO_CFG_RUIO_ENGINE", "js") {
        println!("cargo::rustc-cfg=ruio_wasm_js");
        return Engine::WasmJs;
    }
    let (engine, cfg, full_io) = match (os.as_str(), target_env.as_str()) {
        ("linux", _) if cfg_contains("CARGO_CFG_RUIO_ENGINE", "epoll") => {
            (Engine::Epoll, "ruio_epoll", true)
        }
        ("linux", _) => (Engine::Uring, "ruio_uring", true),
        ("android", _) => (Engine::Epoll, "ruio_epoll", true),
        ("windows", _) => (Engine::Iocp, "ruio_iocp", true),
        ("macos" | "ios" | "watchos", _) => (Engine::Kqueue, "ruio_kqueue", true),
        ("wasi", "p2") => (Engine::WasiP2, "ruio_wasip2", false),
        ("wasi", "p1") => (Engine::WasiP1, "ruio_wasip1", false),
        _ => {
            println!("cargo::rustc-cfg=ruio_park");
            return Engine::Park;
        }
    };
    println!("cargo::rustc-cfg={cfg}");
    if full_io {
        println!("cargo::rustc-cfg=ruio_io");
    }
    engine
}
