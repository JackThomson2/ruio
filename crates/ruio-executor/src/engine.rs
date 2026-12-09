//! The engine the executor runs on, chosen when the crate is built: the
//! io_uring driver of `ruio-driver` on Linux, the I/O completion port of
//! `ruio-iocp` on Windows, `ruio-kqueue` on macOS, iOS and watchOS, and the
//! park engine, which runs no I/O, elsewhere and wherever the build asks for
//! it with `--cfg ruio_engine="park"`. build.rs makes the choice, as
//! `cfg(ruio_uring)`, `cfg(ruio_iocp)` or `cfg(ruio_kqueue)`, and Cargo.toml chooses the
//! dependencies by the same rule.
//!
//! The executor names its engine `Native` and drives it through the
//! contract of `ruio-engine` alone, calling each method by its trait,
//! `Engine::park(&engine, None)` rather than `engine.park(None)`, so that
//! no method of one engine's own is reached by accident. The engine is a
//! type, not a trait object or a parameter, so these calls compile to the
//! engine's own methods, as they would were it called directly, and the
//! choice of engine costs nothing at run time.
//!
//! `Remote` is what other threads keep of the engine. An unparker is
//! enough except on io_uring, where `Handle::ring` also needs a remote
//! ring. The `uring` module provides that handle and the ring-specific API.

#[cfg(ruio_uring)]
mod uring;
#[cfg(ruio_uring)]
pub(crate) use uring::{Native, Remote, public};

#[cfg(not(any(ruio_uring, ruio_iocp, ruio_kqueue)))]
pub(crate) use ruio_engine::park::Parker as Native;
pub(crate) use ruio_engine::{Build, Engine};
#[cfg(ruio_iocp)]
pub(crate) use ruio_iocp::Iocp as Native;
#[cfg(ruio_kqueue)]
pub(crate) use ruio_kqueue::Kqueue as Native;

#[cfg(not(ruio_uring))]
pub(crate) struct Remote {
    unparker: <Native as Engine>::Unparker,
}

#[cfg(not(ruio_uring))]
impl Remote {
    pub(crate) fn new(engine: &Native) -> Self {
        Self {
            unparker: Engine::unparker(engine),
        }
    }

    #[inline]
    pub(crate) fn unpark(&self) {
        ruio_engine::Unpark::unpark(&self.unparker);
    }
}

/// The builder of the engine.
pub(crate) type NativeBuilder = <Native as Engine>::Builder;
