//! The engine the executor runs on, chosen when the crate is built: on
//! Linux the io_uring driver of `ruio-uring`, or the epoll engine of
//! `ruio-epoll` where the build asks for it with
//! `--cfg ruio_engine="epoll"`; the I/O completion port of `ruio-iocp` on
//! Windows; `ruio-kqueue` on macOS, iOS and watchOS; and the park engine,
//! which runs no I/O, elsewhere and wherever the build asks for it with
//! `--cfg ruio_engine="park"`. build.rs makes the choice, as
//! `cfg(ruio_uring)`, `cfg(ruio_epoll)`, `cfg(ruio_iocp)` or
//! `cfg(ruio_kqueue)`, and Cargo.toml chooses the dependencies by the same
//! rule.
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
//!
//! `for_qos` gives the engine's builder what a runtime's quality-of-service
//! class changes in it: nothing, but for the completion port's timer, which
//! the `iocp` module sets.

#[cfg(ruio_iocp)]
mod iocp;
#[cfg(ruio_uring)]
mod uring;
#[cfg(ruio_iocp)]
pub(crate) use iocp::for_qos;
#[cfg(ruio_uring)]
pub(crate) use uring::{Native, Remote, public};

#[cfg(ruio_park)]
pub(crate) use ruio_engine::park::Parker as Native;
pub(crate) use ruio_engine::{Build, Engine};
#[cfg(ruio_epoll)]
pub(crate) use ruio_epoll::Epoll as Native;
#[cfg(ruio_iocp)]
pub(crate) use ruio_iocp::Iocp as Native;
#[cfg(ruio_kqueue)]
pub(crate) use ruio_kqueue::Kqueue as Native;
#[cfg(ruio_wasip1)]
pub(crate) use ruio_wasip1::WasiP1 as Native;
#[cfg(ruio_wasip2)]
pub(crate) use ruio_wasip2::WasiP2 as Native;
#[cfg(ruio_wasm_js)]
pub(crate) use ruio_wasm_js::WasmJs as Native;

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

/// The engine's builder for a runtime of class `qos`, which is the builder
/// as it was: the class changes nothing in this engine.
#[cfg(not(ruio_iocp))]
#[inline]
pub(crate) fn for_qos(engine: NativeBuilder, _qos: crate::Qos) -> NativeBuilder {
    engine
}
