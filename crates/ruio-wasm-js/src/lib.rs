//! A JS host event-loop engine for `wasm32-unknown-unknown` (browsers, Web
//! Workers, Node.js, Deno, Bun), selected with `--cfg ruio_engine="js"`.
//! Elsewhere this crate is empty.
#![cfg(all(target_arch = "wasm32", target_os = "unknown"))]

mod engine;
pub mod host;

pub use engine::{
    Builder, Entered, Unparker, WasmJs, current_engine_id, register_wake_hook, unregister_wake_hook,
};
pub use js_sys;
pub use wasm_bindgen;
