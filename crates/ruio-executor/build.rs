//! Chooses the engine the executor runs on, and tells the code: io_uring on
//! Linux (`ruio_uring`), an I/O completion port on Windows (`ruio_iocp`),
//! or kqueue on macOS, iOS and watchOS (`ruio_kqueue`), unless the build
//! asks for park with `--cfg ruio_engine="park"`; and the park engine
//! everywhere else, until ruio has an engine there. Cargo.toml chooses the
//! dependencies by the same rule.

use std::env;

fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    println!("cargo::rustc-check-cfg=cfg(ruio_uring, ruio_iocp, ruio_kqueue)");
    println!("cargo::rustc-check-cfg=cfg(ruio_loom)");
    let os = env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    let park = env::var("CARGO_CFG_RUIO_ENGINE")
        .is_ok_and(|engines| engines.split(',').any(|engine| engine == "park"));
    if park {
        return;
    }
    match os.as_str() {
        "linux" => println!("cargo::rustc-cfg=ruio_uring"),
        "windows" => println!("cargo::rustc-cfg=ruio_iocp"),
        "macos" | "ios" | "watchos" => println!("cargo::rustc-cfg=ruio_kqueue"),
        _ => {}
    }
}
