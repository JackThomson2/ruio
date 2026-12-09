//! Network queue registration arguments from the Linux io_uring UAPI.

#![allow(non_camel_case_types)]

/// Settings exchanged by `IORING_REGISTER_NAPI` and `IORING_UNREGISTER_NAPI`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct io_uring_napi {
    /// Maximum busy-poll time in microseconds.
    pub busy_poll_to: u32,
    /// Prefer polling the device to receiving an interrupt.
    pub prefer_busy_poll: u8,
    /// Zero to register settings.
    pub opcode: u8,
    /// Reserved; must be zero.
    pub pad: [u8; 2],
    /// The tracking strategy; zero to discover queues dynamically.
    pub op_param: u32,
    /// Reserved; must be zero.
    pub resv: u32,
}
