//! A thread-local WASI Preview 1 (`poll_oneoff`) engine for `wasm32-wasip1`
//! and `wasm32-wasip1-threads`. Elsewhere this crate is empty.
#![cfg(all(target_os = "wasi", target_env = "p1"))]

mod engine;
pub mod sys;

pub use engine::{Builder, Entered, Handle, Interest, Readiness, Unparker, WasiP1};
