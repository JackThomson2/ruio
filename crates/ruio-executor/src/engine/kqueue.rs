//! The kqueue engine on macOS, iOS and watchOS unless built with
//! `--cfg ruio_engine="park"`.

use ruio_engine::{Engine, Unpark};
use ruio_kqueue::{Kqueue, Unparker};

pub(crate) type Native = Kqueue;

/// The unparker is all other threads need of the engine.
pub(crate) struct Remote {
    unparker: Unparker,
}

impl Remote {
    pub(crate) fn new(engine: &Kqueue) -> Self {
        Self {
            unparker: Engine::unparker(engine),
        }
    }

    #[inline]
    pub(crate) fn unpark(&self) {
        Unpark::unpark(&self.unparker);
    }
}
