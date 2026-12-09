//! Selects the available I/O API by the same rule as ruio-executor.

use std::env;

fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    println!("cargo::rustc-check-cfg=cfg(ruio_uring, ruio_iocp, ruio_kqueue)");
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
