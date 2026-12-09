//! TCP zero-copy receive. A CQE grants a reference to a range of the
//! registered area; advancing the CQ does not return that reference. Only
//! publishing a refill entry for it permits the kernel to reuse the bytes.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::fmt;
use std::future::poll_fn;
use std::io;
use std::ops::{Deref, Range};
use std::rc::Rc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::task::{Context, Poll, ready};

use ruio_sys as sys;

use crate::mem::Mapping;
use crate::ring::Ring;
use crate::{Completion, Descriptor, Driver, MultiOp, Multishot};

/// A network device queue reserved for TCP zero-copy receive on one ring.
///
/// Requires `RECV_ZC` (Linux 6.15), `CAP_NET_ADMIN`, and a configured NIC
/// queue. Configure TCP header/data split and steer the desired flows onto
/// that queue, and other traffic away from it. Registration does not set up
/// steering. The kernel may copy data that did not arrive in the area.
///
/// The ring pins the memory and holds the queue until it closes. Nothing is
/// registered unless requested through [`crate::Builder::zc_rx`].
#[derive(Clone, Copy, Debug)]
pub struct ZcRxConfig {
    /// Network interface index, as returned by `if_nametoindex(3)`.
    pub if_index: u32,
    /// Hardware RX queue on that interface.
    pub rx_queue: u32,
    /// Bytes of payload memory, a nonzero multiple of the system page size.
    pub area_bytes: usize,
    /// Refill queue entries, rounded up to a power of two; at most 32768.
    pub refill_entries: u32,
}

pub(crate) struct Area {
    data: Mapping,
    token: u64,
    id: u32,
    refill: RefCell<Refill>,
}

impl Area {
    pub(crate) fn register(ring: &Ring, config: ZcRxConfig) -> io::Result<Rc<Self>> {
        // SAFETY: sysconf with _SC_PAGESIZE takes no pointer.
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        let page = usize::try_from(page)
            .ok()
            .filter(|p| p.is_power_of_two())
            .ok_or_else(|| io::Error::other("invalid system page size"))?;
        if config.area_bytes == 0
            || !config.area_bytes.is_multiple_of(page)
            || config.area_bytes > 1 << 30
            || !(1..=32768).contains(&config.refill_entries)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid ZCRX area or refill queue size",
            ));
        }
        let count = config.refill_entries.next_power_of_two();
        let ring_len =
            page + (count as usize * size_of::<sys::io_uring_zcrx_rqe>()).next_multiple_of(page);
        let data = Mapping::anonymous(config.area_bytes)?;
        let rq = Mapping::anonymous(ring_len)?;
        let mut area = sys::io_uring_zcrx_area_reg {
            addr: data.ptr().expose_provenance() as u64,
            len: config.area_bytes as u64,
            ..Default::default()
        };
        let mut region = sys::io_uring_region_desc {
            user_addr: rq.ptr().expose_provenance() as u64,
            size: ring_len as u64,
            flags: sys::IORING_MEM_REGION_TYPE_USER,
            ..Default::default()
        };
        let mut reg = sys::io_uring_zcrx_ifq_reg {
            if_idx: config.if_index,
            if_rxq: config.rx_queue,
            rq_entries: count,
            area_ptr: (&raw mut area).expose_provenance() as u64,
            region_ptr: (&raw mut region).expose_provenance() as u64,
            ..Default::default()
        };
        // SAFETY: the call exchanges the three initialized structures and
        // pins both whole, page-aligned mappings, not the stack arguments.
        unsafe { ring.register(sys::IORING_REGISTER_ZCRX_IFQ, (&raw mut reg).cast(), 1) }?;
        let refill = Refill::new(rq, reg.offsets, reg.rq_entries)?;
        Ok(Rc::new(Self {
            data,
            token: area.rq_area_token,
            id: reg.zcrx_id,
            refill: RefCell::new(refill),
        }))
    }

    fn payload(self: &Rc<Self>, off: u64, len: u32) -> io::Result<Payload> {
        let mask = sys::IORING_ZCRX_AREA_MASK;
        if off & mask != self.token || len == 0 {
            return Err(bad_completion());
        }
        let start = usize::try_from(off & !mask).map_err(|_| bad_completion())?;
        let end = start
            .checked_add(len as usize)
            .filter(|&n| n <= self.data.len())
            .ok_or_else(bad_completion)?;
        Ok(Payload {
            area: self.clone(),
            range: start..end,
        })
    }
}

fn bad_completion() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid zero-copy receive completion",
    )
}

/// The kernel consumes returns on the device's schedule. More than one
/// payload can refer to a page, so the number returned at once is not
/// bounded by the number of pages or available refill slots.
struct Refill {
    head: *mut u32,
    tail: *mut u32,
    rqes: *mut sys::io_uring_zcrx_rqe,
    count: u32,
    local_tail: u32,
    pending: VecDeque<sys::io_uring_zcrx_rqe>,
    _mapping: Mapping,
}

impl Refill {
    fn new(mapping: Mapping, offsets: sys::io_uring_zcrx_offsets, count: u32) -> io::Result<Self> {
        let (head, tail, rqes) = (
            offsets.head as usize,
            offsets.tail as usize,
            offsets.rqes as usize,
        );
        let valid_cursor = |n: usize| {
            n.is_multiple_of(align_of::<AtomicU32>())
                && n.checked_add(size_of::<u32>())
                    .is_some_and(|end| end <= rqes)
        };
        if !count.is_power_of_two()
            || count > 32768
            || head == tail
            || !valid_cursor(head)
            || !valid_cursor(tail)
            || !rqes.is_multiple_of(align_of::<sys::io_uring_zcrx_rqe>())
            || rqes
                .checked_add(count as usize * size_of::<sys::io_uring_zcrx_rqe>())
                .is_none_or(|end| end > mapping.len())
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid kernel refill queue layout",
            ));
        }
        Ok(Self {
            head: mapping.ptr().wrapping_add(head).cast(),
            tail: mapping.ptr().wrapping_add(tail).cast(),
            rqes: mapping.ptr().wrapping_add(rqes).cast(),
            count,
            local_tail: 0,
            pending: VecDeque::new(),
            _mapping: mapping,
        })
    }

    fn publish(&mut self, mut entry: Option<sys::io_uring_zcrx_rqe>) {
        if entry.is_none() && self.pending.is_empty() {
            return;
        }
        // SAFETY: new checked the aligned cursor in the live mapping;
        // the kernel releases it after its last read of the consumed slots.
        let head = unsafe { AtomicU32::from_ptr(self.head) }.load(Ordering::Acquire);
        let mut tail = self.local_tail;
        while tail.wrapping_sub(head) < self.count {
            let Some(next) = self.pending.pop_front().or_else(|| entry.take()) else {
                break;
            };
            let slot = self.rqes.wrapping_add((tail & (self.count - 1)) as usize);
            // SAFETY: this slot is free, in bounds and belongs to this
            // queue's single producer until it publishes the tail.
            unsafe { slot.write(next) };
            tail = tail.wrapping_add(1);
        }
        if let Some(entry) = entry {
            self.pending.push_back(entry);
        }
        if tail != self.local_tail {
            self.local_tail = tail;
            // SAFETY: new checked the aligned tail in the live mapping.
            unsafe { AtomicU32::from_ptr(self.tail) }.store(tail, Ordering::Release);
        }
    }
}

/// A reference to recycle, not a readable slice by itself: ring teardown
/// can reclaim user references. Only a chunk holding a live ring exposes
/// the bytes. Orphaned receives can thus retire data without owning a driver.
struct Payload {
    area: Rc<Area>,
    range: Range<usize>,
}

impl Drop for Payload {
    fn drop(&mut self) {
        self.area
            .refill
            .borrow_mut()
            .publish(Some(sys::io_uring_zcrx_rqe {
                off: self.range.start as u64 | self.area.token,
                len: self.range.len() as u32,
                __pad: 0,
            }));
    }
}

/// Immutable TCP payload in the registered area. Dropping it returns this
/// completion's reference to the device. It can outlive its receive stream.
pub struct ZcRxChunk {
    payload: Payload,
    _driver: Driver,
}

impl Deref for ZcRxChunk {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        let p = &self.payload;
        // SAFETY: the data CQE grants this initialized range until its
        // reference is returned. The range was checked against the mapping,
        // the driver keeps the queue registered and the lease is read-only.
        unsafe {
            std::slice::from_raw_parts(p.area.data.ptr().wrapping_add(p.range.start), p.range.len())
        }
    }
}

impl AsRef<[u8]> for ZcRxChunk {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

impl fmt::Debug for ZcRxChunk {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ZcRxChunk")
            .field("len", &self.payload.range.len())
            .finish_non_exhaustive()
    }
}

struct Receive {
    socket: Descriptor,
    area: Rc<Area>,
}

// SAFETY: the request refers to the socket it owns and the area registered
// for this ring. Each data CQE grants one reference and has MORE set; a
// terminal CQE grants none. Dropping an orphan's item returns its reference.
unsafe impl Multishot for Receive {
    type Item = io::Result<Option<Payload>>;

    fn prepare(&mut self, sqe: &mut sys::io_uring_sqe) {
        self.socket.fd().apply(sqe);
        sqe.opcode = sys::IORING_OP_RECV_ZC;
        sqe.ioprio = sys::IORING_RECV_MULTISHOT;
        sqe.file_index = self.area.id;
    }

    fn item(&mut self, completion: Completion) -> Self::Item {
        let len = completion.result()?;
        match (len, completion.flags() & sys::IORING_CQE_F_MORE != 0) {
            (0, false) => Ok(None),
            (_, true) => self.area.payload(completion.extra, len).map(Some),
            _ => Err(bad_completion()),
        }
    }
}

/// Multishot zero-copy receive on a connected TCP socket. A terminal
/// receive error is yielded once; clean EOF ends the stream without an item.
/// Dropping it cancels the receive and retires any unread payloads.
#[must_use = "a stream does nothing until polled"]
pub struct RecvZcStream {
    request: Option<MultiOp<Receive>>,
    area: Rc<Area>,
}

impl Driver {
    /// Receives from `socket` into this ring's registered NIC area. The
    /// request owns the descriptor through cancellation. Other sockets on
    /// the ring continue to use their usual receive operations.
    ///
    /// # Errors
    ///
    /// `Unsupported` if [`crate::Builder::zc_rx`] was not set, or
    /// `InvalidInput` for a direct socket from another driver. The stream
    /// yields the kernel's errors, including a non-TCP socket, insufficient
    /// payload memory, or no room in the CQ.
    pub fn recv_zc(&self, socket: Descriptor) -> io::Result<RecvZcStream> {
        let area = self.zcrx_area()?.clone();
        if let Descriptor::Direct(direct) = &socket
            && !direct.belongs_to(self)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "socket belongs to another ring",
            ));
        }
        Ok(RecvZcStream {
            request: Some(self.stream(Receive {
                socket,
                area: area.clone(),
            })),
            area,
        })
    }
}

impl RecvZcStream {
    /// Polls for the next payload. A slow consumer must keep enough memory
    /// available for the device by dropping chunks it has finished with.
    pub fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<io::Result<ZcRxChunk>>> {
        let Some(request) = &mut self.request else {
            return Poll::Ready(None);
        };
        self.area.refill.borrow_mut().publish(None);
        let result = match ready!(request.poll_next(cx)) {
            Some(Ok(Some(payload))) => {
                return Poll::Ready(Some(Ok(ZcRxChunk {
                    payload,
                    _driver: request.driver().clone(),
                })));
            }
            Some(Err(err)) => Some(Err(err)),
            Some(Ok(None)) | None => None,
        };
        self.request = None;
        Poll::Ready(result)
    }

    /// Waits for the next payload, or `None` at EOF.
    pub async fn next(&mut self) -> Option<io::Result<ZcRxChunk>> {
        poll_fn(|cx| self.poll_next(cx)).await
    }

    /// Whether the receive ended at EOF or yielded its terminal error.
    pub fn is_ended(&self) -> bool {
        self.request.is_none()
    }
}

impl fmt::Debug for RecvZcStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RecvZcStream")
            .field("ended", &self.is_ended())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::op::Orphan;
    use crate::stream::Stranded;

    fn area() -> Rc<Area> {
        let layout = sys::io_uring_zcrx_offsets {
            head: 0,
            tail: 4,
            rqes: 8,
            ..Default::default()
        };
        let rq = Refill::new(Mapping::anonymous(4096).unwrap(), layout, 2).unwrap();
        Rc::new(Area {
            data: Mapping::anonymous(4096).unwrap(),
            token: 7 << 48,
            id: 3,
            refill: RefCell::new(rq),
        })
    }

    #[test]
    fn fragments_return_once_only_after_the_lease_is_released() {
        let area = area();
        let range = |off| area.payload(area.token | off, 4).unwrap();
        let first = range(32);
        drop(range(16));
        drop(range(20));
        drop(first); // Both slots are still owned by the consumer.
        let mut rq = area.refill.borrow_mut();
        let slot = |q: &Refill, index: usize| {
            // SAFETY: the test is the sole consumer, and reads this slot
            // only after the producer has published it.
            unsafe { q.rqes.wrapping_add(index).read() }
        };
        assert_eq!(rq.local_tail, 2);
        assert_eq!(slot(&rq, 0).off, area.token | 16);
        assert_eq!(slot(&rq, 1).off, area.token | 20);
        // SAFETY: head is an aligned u32 in the mapping the test owns.
        unsafe { AtomicU32::from_ptr(rq.head) }.store(1, Ordering::Release);
        rq.publish(None);
        assert_eq!(rq.local_tail, 3);
        let last = slot(&rq, 0);
        assert_eq!((last.off, last.len), (area.token | 32, 4));
    }

    #[test]
    fn an_abandoned_receive_returns_data_but_not_the_terminal_cqe() {
        let area = area();
        let socket = std::fs::File::open("/dev/null").unwrap().into();
        let mut orphan = Stranded(Receive {
            socket: Descriptor::Plain(socket),
            area: area.clone(),
        });
        let mut item = Completion::new(3, sys::IORING_CQE_F_MORE);
        item.extra = area.token | 7;
        orphan.deliver(item);
        orphan.deliver(Completion::new(-libc::ECANCELED, 0));
        assert_eq!(area.refill.borrow().local_tail, 1);
        for (off, len) in [(0, 3), (area.token | 4095, 2), (area.token, 0)] {
            assert!(area.payload(off, len).is_err());
        }
        assert_eq!(area.refill.borrow().local_tail, 1);
    }
}
