//! Selects the adapter for ruio's engine. A ring build can also exercise
//! the generic adapter with `--cfg ruio_compat="generic"`.

use ruio_build::{Engine, cfg_contains};

fn main() {
    println!(
        "cargo::rustc-check-cfg=cfg(ruio_compat_ring, ruio_compat_generic, ruio_compat_readiness)"
    );
    match ruio_build::configure_engine() {
        Engine::Uring if !cfg_contains("CARGO_CFG_RUIO_COMPAT", "generic") => {
            println!("cargo::rustc-cfg=ruio_compat_ring");
        }
        Engine::Uring | Engine::Iocp | Engine::WasiP1 | Engine::WasiP2 => {
            println!("cargo::rustc-cfg=ruio_compat_generic");
        }
        Engine::Epoll | Engine::Kqueue => {
            println!("cargo::rustc-cfg=ruio_compat_readiness");
        }
        Engine::WasmJs | Engine::Park => {}
    }
}
