//! The io_uring engine: the ring of `ruio-uring`, and what the executor
//! makes public of it beyond the engine contract.

use ruio_engine::{Engine, Unpark};
use ruio_uring::{Driver, RemoteRing, Unparker};

use crate::handle::Handle;
use crate::runtime::{Builder, Runtime};

/// The engine.
pub(crate) type Native = Driver;

/// What a runtime's shared part keeps of its ring for other threads: the
/// unparker, and the ring as they see it, which [`Handle::ring`] gives.
pub(crate) struct Remote {
    unparker: Unparker,
    ring: RemoteRing,
}

impl Remote {
    pub(crate) fn new(driver: &Driver) -> Self {
        Self {
            unparker: Engine::unparker(driver),
            ring: driver.remote(),
        }
    }

    /// Wakes the ring, or makes its next park return at once.
    #[inline]
    pub(crate) fn unpark(&self) {
        Unpark::unpark(&self.unparker);
    }
}

/// The io_uring API the crate root re-exports.
pub(crate) mod public {
    pub use ruio_uring::Driver;

    use crate::{OUTSIDE, context};

    /// The io_uring driver of the thread's runtime.
    ///
    /// ```
    /// use ruio_executor::Runtime;
    /// use ruio_uring::ops::Nop;
    ///
    /// let runtime = Runtime::new()?;
    /// runtime.block_on(async { ruio_executor::driver().op(Nop).await })?;
    /// # Ok::<(), std::io::Error>(())
    /// ```
    ///
    /// # Panics
    ///
    /// If the thread is not inside
    /// [`Runtime::block_on`](crate::Runtime::block_on).
    #[inline]
    pub fn driver() -> Driver {
        try_driver().expect(OUTSIDE)
    }

    /// The io_uring driver of the thread's runtime, or `None` if the thread
    /// is not inside one, as when code that may run anywhere, such as a
    /// destructor, has I/O for the ring if there is one.
    #[inline]
    pub fn try_driver() -> Option<Driver> {
        context::with_current(|scheduler| scheduler.engine().clone())
    }
}

impl Builder {
    /// Sets the size of the ring's submission queue; see
    /// [`ruio_uring::Builder::entries`].
    pub fn entries(mut self, entries: u32) -> Self {
        self.engine = self.engine.entries(entries);
        self
    }

    /// Registers a NIC receive queue for TCP zero-copy receive; see
    /// [`ruio_uring::Builder::zc_rx`]. Disabled by default.
    pub fn zc_rx(mut self, config: ruio_uring::ZcRxConfig) -> Self {
        self.engine = self.engine.zc_rx(config);
        self
    }

    /// Sets the number of slots in the ring's registered file table, which
    /// holds direct descriptors; see [`ruio_uring::Builder::files`].
    pub fn files(mut self, slots: u32) -> Self {
        self.engine = self.engine.files(slots);
        self
    }

    /// Sets the number of slots in a sparse registered buffer table created
    /// with the ring; see [`ruio_uring::Builder::fixed_buffer_slots`].
    pub fn fixed_buffer_slots(mut self, slots: u32) -> Self {
        self.engine = self.engine.fixed_buffer_slots(slots);
        self
    }

    /// Installs a hook that resolves buffer ranges to registered buffer
    /// indices on the submission path; see
    /// [`ruio_uring::Builder::fixed_buf_resolver`].
    ///
    /// # Safety
    ///
    /// As for [`ruio_uring::Builder::fixed_buf_resolver`].
    pub unsafe fn fixed_buf_resolver(mut self, resolver: ruio_uring::FixedBufResolver) -> Self {
        // SAFETY: the caller upholds the contract of `ruio_uring::Builder::fixed_buf_resolver`.
        self.engine = unsafe { self.engine.fixed_buf_resolver(resolver) };
        self
    }
}

impl Runtime {
    /// The runtime's io_uring driver.
    pub fn driver(&self) -> &Driver {
        self.scheduler.engine()
    }
}

impl Handle {
    /// The runtime's ring, as other threads see it: where to send direct
    /// descriptors for the runtime's tasks to use; see
    /// [`DirectFd::send_to`](ruio_uring::DirectFd::send_to).
    pub fn ring(&self) -> &RemoteRing {
        &self.shared.engine.ring
    }
}
