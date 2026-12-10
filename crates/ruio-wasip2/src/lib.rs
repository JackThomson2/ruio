//! A thread-local WASI Preview 2 (`wasi:io/poll`) engine for `wasm32-wasip2`.
//! Elsewhere this crate is empty.
#![cfg(all(target_os = "wasi", target_env = "p2"))]

mod engine;

pub use engine::{Builder, Entered, Handle, Ready, Unparker, WasiP2};
pub use wasip2;
