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

/// The application supplies the pages described by [`io_uring_region_desc`].
pub const IORING_MEM_REGION_TYPE_USER: u32 = 1;

/// The area identifier in a zero-copy receive or refill offset.
pub const IORING_ZCRX_AREA_MASK: u64 = u64::MAX << 48;

/// A region shared with the kernel; used for the receive refill queue.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct io_uring_region_desc {
    /// Page-aligned application mapping, or zero for a kernel allocation.
    pub user_addr: u64,
    /// Region length, in whole pages.
    pub size: u64,
    /// Region type flags.
    pub flags: u32,
    /// Region identifier.
    pub id: u32,
    /// Offset at which to map a kernel allocation.
    pub mmap_offset: u64,
    /// Reserved; must be zero.
    pub __resv: [u64; 4],
}

/// One received reference being returned to the network queue.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct io_uring_zcrx_rqe {
    /// Byte offset in the area, with its refill token in the high bits.
    pub off: u64,
    /// The received byte count.
    pub len: u32,
    /// Reserved; must be zero.
    pub __pad: u32,
}

/// Layout of the refill queue, in bytes from the start of its region.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct io_uring_zcrx_offsets {
    /// Consumer position, advanced by the kernel.
    pub head: u32,
    /// Producer position, advanced by the application.
    pub tail: u32,
    /// Start of the array of [`io_uring_zcrx_rqe`] entries.
    pub rqes: u32,
    /// Reserved; must be zero.
    pub __resv2: u32,
    /// Reserved; must be zero.
    pub __resv: [u64; 2],
}

/// The area in which the network queue places payloads.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct io_uring_zcrx_area_reg {
    /// Base of the page-aligned payload mapping.
    pub addr: u64,
    /// Its size in bytes.
    pub len: u64,
    /// Refill token set by the kernel.
    pub rq_area_token: u64,
    /// Area flags; zero for ordinary memory.
    pub flags: u32,
    /// Unused for ordinary memory.
    pub dmabuf_fd: u32,
    /// Reserved; must be zero.
    pub __resv2: [u64; 2],
}

/// Registers one network receive queue with `IORING_REGISTER_ZCRX_IFQ`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct io_uring_zcrx_ifq_reg {
    /// Network interface index.
    pub if_idx: u32,
    /// Hardware RX queue number.
    pub if_rxq: u32,
    /// Requested refill entries, updated with the count granted.
    pub rq_entries: u32,
    /// Registration flags.
    pub flags: u32,
    /// Address of an [`io_uring_zcrx_area_reg`].
    pub area_ptr: u64,
    /// Address of an [`io_uring_region_desc`].
    pub region_ptr: u64,
    /// Refill queue layout supplied by the kernel.
    pub offsets: io_uring_zcrx_offsets,
    /// Registered queue identifier for receive entries.
    pub zcrx_id: u32,
    /// Zero to use the kernel's default receive buffer size.
    pub rx_buf_len: u32,
    /// Reserved; must be zero.
    pub __resv: [u64; 3],
}
