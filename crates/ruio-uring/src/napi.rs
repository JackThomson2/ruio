//! Busy polling the network queues discovered by the main ring.

use std::io;

use ruio_sys as sys;

use crate::Driver;

/// How long a wait polls the network device for packets before sleeping.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NapiConfig {
    /// The polling budget per wait, in microseconds.
    pub busy_poll_us: u32,
    /// Prefer busy polling to device interrupts, as with `SO_PREFER_BUSY_POLL`.
    pub prefer_busy_poll: bool,
}

impl Driver {
    /// Sets NAPI busy polling on the main ring, or unregisters it with `None`.
    /// Returns the previous timeout and preference. The driver does not
    /// register NAPI by default: lower receive latency can cost an idle CPU.
    /// This does not change polling on the separate storage ring.
    ///
    /// # Errors
    ///
    /// What the kernel reports if busy polling is unavailable, or `EBUSY`
    /// if called from code running inside the driver.
    pub fn set_napi(&self, config: Option<NapiConfig>) -> io::Result<NapiConfig> {
        let mut napi = sys::io_uring_napi::default();
        let opcode = match config {
            Some(config) => {
                napi.busy_poll_to = config.busy_poll_us;
                napi.prefer_busy_poll = config.prefer_busy_poll.into();
                sys::IORING_REGISTER_NAPI
            }
            None => sys::IORING_UNREGISTER_NAPI,
        };
        // SAFETY: both registrations exchange one initialized napi structure
        // and keep no pointer to it after the call.
        unsafe { self.register(opcode, (&raw mut napi).cast(), 1) }?;
        Ok(NapiConfig {
            busy_poll_us: napi.busy_poll_to,
            prefer_busy_poll: napi.prefer_busy_poll != 0,
        })
    }
}
