//! Owned-buffer I/O traits on `wasm32-unknown-unknown` with `--cfg ruio_engine="js"`.

#[path = "../../shared/io/traits.rs"]
mod traits;

pub use traits::{AsyncRead, AsyncWrite, Copy, ReadExact, ReadToEnd, WriteAll, copy};
