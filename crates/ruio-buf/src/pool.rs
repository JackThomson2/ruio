//! Thread-local buffer pools for engines without kernel buffer selection.
//!
//! A socket reader takes a lease when it can receive and holds none while
//! waiting for readiness, so many idle sockets can share a few buffers.
//!
//! When every buffer is leased, readers wait in a line, and a buffer that
//! returns is handed to the first of them, rather than left for all of them
//! to ask for, or for one that came later to take. A reader dropped before
//! it takes the buffer it was handed leaves the buffer to the next.

use std::alloc::{self, Layout};
use std::cell::{Cell, RefCell, UnsafeCell};
use std::collections::VecDeque;
use std::fmt;
use std::io;
use std::iter;
use std::mem;
use std::ops::{Deref, DerefMut};
use std::ptr::{self, NonNull};
use std::rc::Rc;
use std::slice;
use std::task::{Context, Poll, Waker};
use std::vec;

use crate::{IoBuf, IoBufMut, IoBufs};

/// Hardware page alignment used for multi-buffer slabs (16 KiB on Apple
/// platforms, 4 KiB elsewhere).
#[cfg(any(target_os = "macos", target_os = "ios", target_os = "watchos"))]
const PAGE_ALIGN: usize = 16 << 10;
#[cfg(not(any(target_os = "macos", target_os = "ios", target_os = "watchos")))]
const PAGE_ALIGN: usize = 4 << 10;

/// Target size of each lazily allocated contiguous slab chunk (256 KiB).
/// Large enough to pack many buffers per TLB entry while keeping memory
/// proportional to actual concurrent demand and within macOS medium-zone
/// allocator limits.
const SLAB_TARGET_BYTES: usize = 256 << 10;

/// A contiguous zero-initialized slab allocation owned by a [`Pool`].
struct Slab {
    ptr: NonNull<u8>,
    layout: Layout,
}

impl Drop for Slab {
    fn drop(&mut self) {
        // SAFETY: `self.ptr` was allocated with `alloc::alloc_zeroed(self.layout)`
        // and `Slab` is only dropped in `Pool::drop` after every lease is gone.
        unsafe { alloc::dealloc(self.ptr.as_ptr(), self.layout) };
    }
}

/// Raw handle to one buffer slot (`Pool.size` initialized bytes).
///
/// When `boxed` is `false`, `ptr` points into a [`Slab`] owned by [`Pool`] and
/// stays valid until `Pool::drop`. When `boxed` is `true`, `ptr` owns a
/// standalone `Box<[u8]>` of length `Pool.size` (created via `Box::into_raw`).
#[derive(Clone, Copy)]
struct Slot {
    ptr: NonNull<u8>,
    boxed: bool,
}

impl Slot {
    fn from_boxed_slice(buf: Box<[u8]>) -> Self {
        let raw = Box::into_raw(buf).cast::<u8>();
        // SAFETY: `Box::into_raw` never returns a null pointer.
        let ptr = unsafe { NonNull::new_unchecked(raw) };
        Self { ptr, boxed: true }
    }

    /// Reconstructs the standalone `Box<[u8]>` backing a `boxed` slot.
    ///
    /// # Safety
    ///
    /// `self.boxed` must be `true`, `self.ptr` must have come from
    /// [`Self::from_boxed_slice`] with slice length `len`, and the caller must
    /// have exclusive ownership of the allocation.
    unsafe fn into_boxed_slice(self, len: usize) -> Box<[u8]> {
        debug_assert!(self.boxed);
        let slice = ptr::slice_from_raw_parts_mut(self.ptr.as_ptr(), len);
        // SAFETY: caller guarantees `self.ptr` came from `Box::into_raw` with
        // length `len` and exclusive ownership.
        unsafe { Box::from_raw(slice) }
    }
}

/// A thread-local pool of equal-sized buffers for input streams.
///
/// Idle sockets hold no buffer while waiting for readiness. A file stream
/// claims a buffer before starting its read. The data comes back as a
/// [`BufLease`], which returns its buffer to the pool when dropped, or as a
/// [`BufBundle`] of them. When every buffer is leased, a read into the pool
/// waits for one to return.
///
/// The buffers are allocated, zeroed, as they are first needed, and freed
/// once the pool and every lease are gone. A pool belongs to the thread it
/// was made on.
#[derive(Clone)]
pub struct BufPool {
    pool: Rc<Pool>,
}

struct Pool {
    count: u16,
    size: u32,
    /// How many buffers have been allocated: those leased, those handed to
    /// readers, and those in `free`.
    allocated: Cell<u16>,
    /// Contiguous page-aligned slabs backing non-boxed slots. Dropped only
    /// when the last `Rc<Pool>` (including every `BufLease`) is dropped.
    slabs: UnsafeCell<Vec<Slab>>,
    /// The allocated buffers that nothing holds, the last to return last.
    /// It is empty while a reader waits in the line. Never borrowed across
    /// user code or re-entrant calls.
    free: UnsafeCell<Vec<Slot>>,
    /// Number of entries currently in `line`; lets the uncontended `put` fast
    /// path skip borrowing `line`.
    line_len: Cell<usize>,
    /// Who waits for a buffer to return, in the order they came.
    line: RefCell<VecDeque<Waiting>>,
    /// How many readers in the line were dropped as they waited. The place
    /// of one stays where it is, to be passed over when its turn comes.
    gone: Cell<usize>,
}

impl Drop for Pool {
    fn drop(&mut self) {
        let len = self.size as usize;
        for slot in self.free.get_mut().drain(..) {
            if slot.boxed {
                // SAFETY: `slot` is a standalone `Box<[u8]>` of length `len`
                // exclusively owned by this pool's free list.
                drop(unsafe { slot.into_boxed_slice(len) });
            }
        }
    }
}

/// One who waits in a pool's line.
enum Waiting {
    /// A task that asked whether a buffer was available.
    Task(Waker),
    /// A reader, by its place.
    Reader(Rc<Place>),
}

/// A reader's place in a pool's line, which the reader and the line share.
struct Place {
    /// Whether the reader waits in the line.
    waiting: Cell<bool>,
    /// The waker of the reader's task, while the reader waits.
    waker: Cell<Option<Waker>>,
    /// The buffer that returned when the reader was the first in the line,
    /// until the reader takes it.
    handed: Cell<Option<Slot>>,
}

impl BufPool {
    /// A pool of `count` buffers of `size` bytes each.
    ///
    /// The pool needs no runtime, though io_uring's, which is registered
    /// with a ring, does.
    ///
    /// # Errors
    ///
    /// `InvalidInput` unless `count` is a power of two up to 32768 and
    /// `size` is above zero, which is what io_uring's pools take.
    pub fn new(count: u16, size: u32) -> io::Result<Self> {
        if !count.is_power_of_two() || count > 1 << 15 || size == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a pool needs a power-of-two count up to 32768 and a size above zero",
            ));
        }
        Ok(Self {
            pool: Rc::new(Pool {
                count,
                size,
                allocated: Cell::new(0),
                slabs: UnsafeCell::new(Vec::new()),
                free: UnsafeCell::new(Vec::new()),
                line_len: Cell::new(0),
                line: RefCell::new(VecDeque::new()),
                gone: Cell::new(0),
            }),
        })
    }

    /// The number of buffers.
    #[inline]
    pub fn count(&self) -> usize {
        usize::from(self.pool.count)
    }

    /// The size of each buffer.
    #[inline]
    pub fn buffer_size(&self) -> usize {
        self.pool.size as usize
    }

    /// The number of buffers that are not leased.
    #[inline]
    pub fn available(&self) -> usize {
        self.pool.available()
    }

    /// Whether a buffer is available; if not, arranges for the task to be
    /// woken when one returns. The buffer is no longer available by the
    /// time the task runs if a reader waited for it, or took it since.
    pub fn poll_available(&self, cx: &mut Context<'_>) -> Poll<()> {
        if self.available() > 0 {
            return Poll::Ready(());
        }
        // A task that asks again before it is woken keeps the place it has,
        // wherever in the line that is, so that tasks that ask in turn while
        // no buffer returns do not lengthen the line each time. Telling
        // whether it has one costs a look at each who waits, as many as
        // there are tasks and readers waiting.
        let asked = self.pool.line.borrow().iter().any(|waiting| match waiting {
            Waiting::Task(waker) => waker.will_wake(cx.waker()),
            Waiting::Reader(_) => false,
        });
        if !asked {
            // Cloned outside the borrow, as cloning runs code of the task's.
            let waker = cx.waker().clone();
            let mut line = self.pool.line.borrow_mut();
            line.push_back(Waiting::Task(waker));
            self.pool.line_len.set(line.len());
        }
        Poll::Pending
    }

    /// A buffer, as a lease that holds no data yet, unless every buffer is
    /// leased or handed to a reader.
    #[inline]
    fn take(&self) -> Option<BufLease> {
        let slot = self.pool.take_slot()?;
        Some(self.lease(slot))
    }

    /// The lease of `slot`, a buffer of the pool's, which holds no data yet.
    #[inline]
    fn lease(&self, slot: Slot) -> BufLease {
        BufLease {
            ptr: slot.ptr,
            start: 0,
            len: 0,
            buf_len: self.pool.size,
            boxed: slot.boxed,
            pool: Rc::clone(&self.pool),
        }
    }
}

impl Pool {
    /// How many buffers nothing holds: those to allocate yet, and those
    /// that returned with no reader waiting.
    #[inline]
    fn available(&self) -> usize {
        // SAFETY: `free` is only accessed on this thread and never re-entrantly.
        let free_len = unsafe { (*self.free.get()).len() };
        usize::from(self.count - self.allocated.get()) + free_len
    }

    /// Pops a free slot, or lazily allocates a new contiguous slab chunk.
    #[inline]
    fn take_slot(&self) -> Option<Slot> {
        // SAFETY: `free` is only accessed on this thread and never across user
        // code or re-entrant calls.
        let popped = unsafe { (*self.free.get()).pop() };
        match popped {
            Some(slot) => Some(slot),
            None => self.grow(),
        }
    }

    /// Allocates the next contiguous slab chunk (or a single standalone boxed
    /// buffer for 1-buffer / large-buffer pools) and returns one slot.
    #[cold]
    #[inline(never)]
    fn grow(&self) -> Option<Slot> {
        let allocated = self.allocated.get();
        let remaining = usize::from(self.count - allocated);
        if remaining == 0 {
            return None;
        }
        let size = self.size as usize;
        if size > SLAB_TARGET_BYTES || ((self.count == 1 || remaining == 1) && size < PAGE_ALIGN) {
            self.allocated.set(allocated + 1);
            // SAFETY: `free` is only accessed on this thread without re-entry.
            unsafe { (*self.free.get()).reserve(1) };
            return Some(Slot::from_boxed_slice(vec![0; size].into_boxed_slice()));
        }
        let chunk_slots = (SLAB_TARGET_BYTES / size).clamp(1, remaining);
        let chunk_bytes = chunk_slots * size;
        let align = if chunk_bytes >= PAGE_ALIGN {
            PAGE_ALIGN
        } else if chunk_bytes >= 64 {
            64
        } else {
            1
        };
        let layout = Layout::from_size_align(chunk_bytes, align)
            .expect("slab chunk size and alignment fit Layout");
        // SAFETY: `chunk_bytes >= size >= 1`, so `layout` has non-zero size.
        let raw = unsafe { alloc::alloc_zeroed(layout) };
        let Some(base) = NonNull::new(raw) else {
            alloc::handle_alloc_error(layout);
        };
        // SAFETY: `slabs` is only accessed on this thread without re-entry.
        unsafe { (*self.slabs.get()).push(Slab { ptr: base, layout }) };
        self.allocated.set(allocated + chunk_slots as u16);
        // SAFETY: `free` is only accessed on this thread without re-entry.
        let free = unsafe { &mut *self.free.get() };
        // Reserve room for every slot in this chunk (including slot 0) so
        // returning leases on the uncontended `put` path never reallocates.
        free.reserve(chunk_slots);
        // Push in reverse so subsequent `pop()`s hand out slots in ascending
        // contiguous address order.
        for i in (1..chunk_slots).rev() {
            // SAFETY: `i * size < chunk_bytes`, strictly within the slab.
            let ptr = unsafe { base.add(i * size) };
            free.push(Slot { ptr, boxed: false });
        }
        Some(Slot {
            ptr: base,
            boxed: false,
        })
    }

    /// Takes back a buffer: pushes directly onto `free` on the uncontended
    /// path, or hands it to the first waiting reader / wakes waiting tasks.
    #[inline]
    fn put(&self, slot: Slot) {
        if self.line_len.get() == 0 {
            // SAFETY: `free` is only accessed on this thread without re-entry.
            unsafe { (*self.free.get()).push(slot) };
            return;
        }
        self.put_contended(slot);
    }

    #[cold]
    #[inline(never)]
    fn put_contended(&self, slot: Slot) {
        let mut tasks = Vec::new();
        let reader = loop {
            let next = {
                let mut line = self.line.borrow_mut();
                let popped = line.pop_front();
                self.line_len.set(line.len());
                popped
            };
            match next {
                None => break None,
                Some(Waiting::Task(waker)) => tasks.push(waker),
                Some(Waiting::Reader(place)) => {
                    if place.waiting.replace(false) {
                        break Some(place);
                    }
                    self.gone.set(self.gone.get() - 1);
                }
            }
        };
        let waker = match reader {
            Some(place) => {
                place.handed.set(Some(slot));
                place.waker.take()
            }
            None => {
                // SAFETY: `free` is only accessed on this thread without re-entry.
                unsafe { (*self.free.get()).push(slot) };
                None
            }
        };
        // Waking runs code of a task's, which may ask for a buffer, so the
        // buffer is where it goes by now, and the line is not borrowed.
        for task in tasks {
            task.wake();
        }
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// Counts a reader that was dropped as it waited in the line, and
    /// clears the line of the places of such readers once they are most of
    /// it, so that it does not grow while no buffer returns.
    fn left(&self) {
        let gone = self.gone.get() + 1;
        let mut line = self.line.borrow_mut();
        if gone <= line.len() / 2 {
            self.gone.set(gone);
            return;
        }
        // A reader that was dropped took its waker with it, so dropping its
        // place here runs no code of a task's.
        line.retain(|waiting| match waiting {
            Waiting::Task(_) => true,
            Waiting::Reader(place) => place.waiting.get(),
        });
        self.line_len.set(line.len());
        self.gone.set(0);
    }
}

impl fmt::Debug for BufPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BufPool")
            .field("count", &self.count())
            .field("buffer_size", &self.buffer_size())
            .field("available", &self.available())
            .finish_non_exhaustive()
    }
}

/// A reader's claim to a buffer of a pool, and its place in the pool's
/// line while it waits for one.
pub struct Claim {
    pool: BufPool,
    /// The reader's place, made the first time it has to wait.
    place: Option<Rc<Place>>,
}

impl fmt::Debug for Claim {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Claim")
            .field("pool", &self.pool)
            .finish_non_exhaustive()
    }
}

impl Claim {
    /// The claim of a reader into `pool`.
    pub fn new(pool: &BufPool) -> Self {
        Self {
            pool: pool.clone(),
            place: None,
        }
    }

    /// A buffer, as a lease that holds no data yet: the one the reader was
    /// handed as it waited, or one of the pool's, if it has one.
    #[inline]
    pub fn take(&mut self) -> Option<BufLease> {
        if let Some(place) = &self.place
            && let Some(slot) = place.handed.take()
        {
            return Some(self.pool.lease(slot));
        }
        self.pool.take()
    }

    /// A buffer, as a lease that holds no data yet, once there is one for
    /// the reader. Until then the reader waits in the pool's line, and its
    /// task is woken when it is handed a buffer.
    pub fn poll_take(&mut self, cx: &mut Context<'_>) -> Poll<BufLease> {
        if let Some(lease) = self.take() {
            return Poll::Ready(lease);
        }
        let place = self.place.get_or_insert_with(|| {
            Rc::new(Place {
                waiting: Cell::new(false),
                waker: Cell::new(None),
                handed: Cell::new(None),
            })
        });
        let waker = match place.waker.take() {
            Some(waker) if waker.will_wake(cx.waker()) => waker,
            _ => cx.waker().clone(),
        };
        place.waker.set(Some(waker));
        if !place.waiting.replace(true) {
            let waiting = Waiting::Reader(Rc::clone(place));
            let mut line = self.pool.pool.line.borrow_mut();
            line.push_back(waiting);
            self.pool.pool.line_len.set(line.len());
        }
        Poll::Pending
    }

    /// Leaves the wait queue. A buffer already handed to this reader goes
    /// to the next one. The claim can be used again for a later read.
    pub fn cancel(&mut self) {
        let Some(place) = self.place.take() else {
            return;
        };
        drop(place.waker.take());
        if place.waiting.replace(false) {
            self.pool.pool.left();
        } else if let Some(buf) = place.handed.take() {
            // The buffer the reader was handed is the next one's.
            self.pool.pool.put(buf);
        }
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        self.cancel();
    }
}

/// Data read into a pooled buffer. The buffer returns to its [`BufPool`]
/// when the lease is dropped.
///
/// A lease is also a buffer of its own, to write its data out, or read more
/// into, up to its [`capacity`](BufLease::capacity).
pub struct BufLease {
    /// Start of the full buffer (`buf_len` initialized bytes), owned exclusively
    /// until returned to `pool` in `Drop`.
    ptr: NonNull<u8>,
    /// Where in the buffer the lease's room starts. The bytes before it are
    /// none of the lease's, as the room a datagram's header takes.
    start: u32,
    len: u32,
    buf_len: u32,
    /// Whether `ptr` owns a standalone `Box<[u8]>` rather than a slice of a
    /// [`Pool`] slab.
    boxed: bool,
    pool: Rc<Pool>,
}

impl BufLease {
    /// How many bytes of data the lease holds.
    #[inline]
    pub fn len(&self) -> usize {
        self.len as usize
    }

    /// Whether the lease holds no data.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// How much the lease can hold: the size of the buffer, less the room
    /// before the data that a datagram's lease leaves out.
    #[inline]
    pub fn capacity(&self) -> usize {
        (self.buf_len - self.start) as usize
    }

    /// Leaves the first `room` bytes of the buffer out of the lease, or all
    /// of them if it has fewer: its data and its room start after them. The
    /// lease holds no data then.
    pub fn leave_out(&mut self, room: usize) {
        self.start = room.min(self.buf_len as usize) as u32;
        self.len = 0;
    }

    /// Reads into the lease's room with `read`, which is given all of it
    /// and says how many bytes it put at its start: the data the lease then
    /// holds.
    pub fn fill(&mut self, read: impl FnOnce(&mut [u8]) -> io::Result<usize>) -> io::Result<usize> {
        let cap = self.capacity();
        // SAFETY: `self.start <= self.buf_len`, staying within the buffer.
        let start = unsafe { self.ptr.as_ptr().add(self.start as usize) };
        // SAFETY: `cap` initialized bytes starting at `start` are exclusively
        // owned by this lease while `&mut self` is held.
        let room = unsafe { slice::from_raw_parts_mut(start, cap) };
        let len = read(room)?.min(room.len());
        self.len = len as u32;
        Ok(len)
    }

    /// Exchanges storage with a buffer filled on another thread, without
    /// sending the lease or copying the payload. Both allocations must be
    /// the full pool buffer size. The first `len` bytes after any reserved
    /// prefix become the lease's data; the caller gets the old storage back.
    ///
    /// Returns `InvalidInput` without changing either buffer if the sizes
    /// differ or the payload does not fit.
    pub fn swap_filled(&mut self, storage: &mut Box<[u8]>, len: usize) -> io::Result<()> {
        let buf_len = self.buf_len as usize;
        if storage.len() != buf_len || len > self.capacity() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let old = if self.boxed {
            let slot = Slot {
                ptr: self.ptr,
                boxed: true,
            };
            // SAFETY: `self.boxed` is true, so `self.ptr` owns a standalone
            // `Box<[u8]>` of length `buf_len`, replaced immediately below.
            unsafe { slot.into_boxed_slice(buf_len) }
        } else {
            // Transition this slot from slab-backed to standalone `Box<[u8]>`
            // once (retiring the slab slice until `Pool::drop`) so all future
            // swaps of this slot are pure pointer exchanges with no copy.
            vec![0; buf_len].into_boxed_slice()
        };
        let incoming = mem::replace(storage, old);
        let slot = Slot::from_boxed_slice(incoming);
        self.ptr = slot.ptr;
        self.boxed = true;
        self.len = len as u32;
        Ok(())
    }
}

impl Deref for BufLease {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &[u8] {
        // SAFETY: `self.start <= self.buf_len`, staying within the buffer.
        let start = unsafe { self.ptr.as_ptr().add(self.start as usize) };
        // SAFETY: `self.start + self.len <= self.buf_len` initialized bytes
        // are exclusively owned by this lease while it lives.
        unsafe { slice::from_raw_parts(start, self.len as usize) }
    }
}

impl DerefMut for BufLease {
    #[inline]
    fn deref_mut(&mut self) -> &mut [u8] {
        // SAFETY: `self.start <= self.buf_len`, staying within the buffer.
        let start = unsafe { self.ptr.as_ptr().add(self.start as usize) };
        // SAFETY: `self.start + self.len <= self.buf_len` initialized bytes
        // are exclusively owned by this lease while `&mut self` is held.
        unsafe { slice::from_raw_parts_mut(start, self.len as usize) }
    }
}

// SAFETY: the backing slab or boxed allocation is on the heap, which moving
// the lease leaves in place, and is the lease's alone until it is dropped.
// All of it is initialized, and the lease's room is the end of it, from `start`.
unsafe impl IoBuf for BufLease {
    #[inline]
    fn stable_ptr(&self) -> *const u8 {
        // SAFETY: `self.start <= self.buf_len`, staying within the buffer.
        unsafe { self.ptr.as_ptr().add(self.start as usize) }
    }

    #[inline]
    fn bytes_init(&self) -> usize {
        self.len as usize
    }

    #[inline]
    fn bytes_total(&self) -> usize {
        self.capacity()
    }
}

// SAFETY: as for `IoBuf`; `set_init` only moves the length within the
// lease's room, all of which is initialized.
unsafe impl IoBufMut for BufLease {
    #[inline]
    fn stable_mut_ptr(&mut self) -> *mut u8 {
        // SAFETY: `self.start <= self.buf_len`, staying within the buffer.
        unsafe { self.ptr.as_ptr().add(self.start as usize) }
    }

    #[inline]
    unsafe fn set_init(&mut self, pos: usize) {
        self.len = self.len.max(pos.min(self.capacity()) as u32);
    }
}

impl Drop for BufLease {
    #[inline]
    fn drop(&mut self) {
        self.pool.put(Slot {
            ptr: self.ptr,
            boxed: self.boxed,
        });
    }
}

impl fmt::Debug for BufLease {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BufLease")
            .field("len", &self.len)
            .field("capacity", &self.capacity())
            .finish()
    }
}

/// The data of one receive into a pool: the leases of the buffers it
/// filled, in order.
///
/// A receive here fills one buffer; bundles [`append`](BufBundle::append)ed
/// to one another hold more. The leases return their buffers to the pool
/// when dropped, whether together or apart.
pub struct BufBundle {
    first: BufLease,
    rest: Vec<BufLease>,
}

impl BufBundle {
    /// The bundle of a receive that filled one buffer.
    pub fn of(first: BufLease) -> Self {
        Self {
            first,
            rest: Vec::new(),
        }
    }

    /// How many bytes of data the bundle holds.
    #[inline]
    pub fn len(&self) -> usize {
        self.iter().map(BufLease::len).sum()
    }

    /// Whether the bundle holds no data.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// How many buffers the data fills.
    #[inline]
    pub fn buffers(&self) -> usize {
        1 + self.rest.len()
    }

    /// The leases, in order.
    #[inline]
    pub fn iter(&self) -> impl Iterator<Item = &BufLease> {
        iter::once(&self.first).chain(&self.rest)
    }

    /// Adds `other`'s leases after this bundle's, as for data that arrived
    /// after it.
    #[inline]
    pub fn append(&mut self, other: BufBundle) {
        self.rest.reserve(other.buffers());
        self.rest.push(other.first);
        self.rest.extend(other.rest);
    }

    /// The data, copied out into one vector.
    pub fn to_vec(&self) -> Vec<u8> {
        let mut data = Vec::with_capacity(self.len());
        for lease in self {
            data.extend_from_slice(lease);
        }
        data
    }
}

// SAFETY: each lease is an `IoBuf`, whose memory is on the heap wherever
// the lease is.
unsafe impl IoBufs for BufBundle {
    #[inline]
    fn buf_count(&self) -> usize {
        self.buffers()
    }

    #[inline]
    fn buf(&self, index: usize) -> (*const u8, usize) {
        let lease = match index {
            0 => &self.first,
            _ => &self.rest[index - 1],
        };
        (lease.stable_ptr(), lease.bytes_init())
    }
}

impl IntoIterator for BufBundle {
    type Item = BufLease;
    type IntoIter = iter::Chain<iter::Once<BufLease>, vec::IntoIter<BufLease>>;

    fn into_iter(self) -> Self::IntoIter {
        iter::once(self.first).chain(self.rest)
    }
}

impl<'a> IntoIterator for &'a BufBundle {
    type Item = &'a BufLease;
    type IntoIter = iter::Chain<iter::Once<&'a BufLease>, slice::Iter<'a, BufLease>>;

    fn into_iter(self) -> Self::IntoIter {
        iter::once(&self.first).chain(&self.rest)
    }
}

impl fmt::Debug for BufBundle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self).finish()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Wake;

    use super::*;

    /// A task's waker, which counts how often the task was woken.
    struct Woken(AtomicUsize);

    impl Wake for Woken {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    impl Woken {
        fn times(&self) -> usize {
            self.0.load(Ordering::Relaxed)
        }
    }

    fn task() -> (Arc<Woken>, Waker) {
        let woken = Arc::new(Woken(AtomicUsize::new(0)));
        let waker = Waker::from(Arc::clone(&woken));
        (woken, waker)
    }

    /// Whether `claim` has to wait for a buffer, as polled by the task of
    /// `waker`.
    fn waits(claim: &mut Claim, waker: &Waker) -> bool {
        claim
            .poll_take(&mut Context::from_waker(waker))
            .is_pending()
    }

    /// Puts `data` at the start of `lease`, as an operation that reads
    /// into it does.
    fn read_into(lease: &mut BufLease, data: &[u8]) {
        assert!(data.len() <= lease.bytes_total());
        // SAFETY: the lease's memory is writable for `bytes_total` bytes,
        // which the data fits in, and the data lies elsewhere.
        unsafe {
            lease
                .stable_mut_ptr()
                .copy_from_nonoverlapping(data.as_ptr(), data.len());
        }
        // SAFETY: that many bytes were just written, within the buffer.
        unsafe { lease.set_init(data.len()) };
    }

    fn lease_of(pool: &BufPool, data: &[u8]) -> BufLease {
        let mut lease = pool.take().expect("the pool has a buffer");
        read_into(&mut lease, data);
        lease
    }

    #[test]
    fn a_pool_takes_what_io_urings_take() {
        for (count, size) in [(0, 16), (3, 16), (1 << 15 | 1, 16), (4, 0)] {
            let err = BufPool::new(count, size).expect_err("an invalid pool");
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        }
        let pool = BufPool::new(1 << 15, 1 << 20).expect("the largest count");
        assert_eq!(pool.count(), 1 << 15);
        assert_eq!(pool.buffer_size(), 1 << 20);
        assert_eq!(pool.available(), 1 << 15);
    }

    #[test]
    fn leases_return_their_buffers() {
        let pool = BufPool::new(2, 8).expect("a pool");
        let first = pool.take().expect("the first buffer");
        let second = pool.take().expect("the second buffer");
        assert_eq!(pool.available(), 0);
        assert!(pool.take().is_none());
        drop(first);
        assert_eq!(pool.available(), 1);
        // The pool itself may go before its leases.
        let again = pool.clone();
        drop(pool);
        drop(second);
        assert_eq!(again.available(), 2);
        assert!(format!("{again:?}").contains("available: 2"));
    }

    #[test]
    fn a_lease_holds_what_was_read_into_it() {
        let pool = BufPool::new(1, 8).expect("a pool");
        let mut lease = pool.take().expect("a buffer");
        assert!(lease.is_empty());
        assert_eq!(lease.capacity(), 8);
        assert_eq!((lease.bytes_init(), lease.bytes_total()), (0, 8));
        read_into(&mut lease, b"abc");
        assert_eq!(&*lease, b"abc");
        assert_eq!((lease.len(), lease.bytes_init()), (3, 3));
        lease[0] = b'x';
        assert_eq!(&*lease, b"xbc");
        // SAFETY: the buffer is initialized throughout, and holds 8 bytes.
        unsafe { lease.set_init(64) };
        assert_eq!(lease.len(), 8);
        assert_eq!(format!("{lease:?}"), "BufLease { len: 8, capacity: 8 }");
        drop(lease);
        // The next lease of the buffer holds none of it.
        assert!(pool.take().expect("the buffer again").is_empty());
    }

    #[test]
    fn a_lease_holds_what_a_read_put_in_it() {
        let pool = BufPool::new(1, 8).expect("a pool");
        let mut lease = pool.take().expect("a buffer");
        let mut data: &[u8] = b"hello, pool";
        let read = lease.fill(|buf| io::Read::read(&mut data, buf));
        assert_eq!(read.expect("a read of a slice"), 8);
        assert_eq!(&*lease, b"hello, p");
        // The next read's data takes the place of the last one's.
        let read = lease.fill(|buf| io::Read::read(&mut data, buf));
        assert_eq!(read.expect("a read of a slice"), 3);
        assert_eq!(&*lease, b"ool");
        // A read that fails leaves the lease as it was.
        let err = lease
            .fill(|_| Err(io::ErrorKind::WouldBlock.into()))
            .expect_err("a read that fails");
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);
        assert_eq!(&*lease, b"ool");
        // One that says it read more than the buffer holds is not believed.
        assert_eq!(lease.fill(|_| Ok(64)).expect("a read"), 8);
        assert_eq!(lease.len(), 8);
    }

    #[test]
    fn exchanging_storage_keeps_the_pool_size_and_payload_offset() {
        let pool = BufPool::new(1, 4).unwrap();
        let mut lease = pool.take().unwrap();
        let original = lease.stable_ptr();
        lease.leave_out(2);
        let mut short = vec![0; 3].into_boxed_slice();
        assert!(lease.swap_filled(&mut short, 1).is_err());
        let mut filled = b"..ok".to_vec().into_boxed_slice();
        assert!(lease.swap_filled(&mut filled, 3).is_err());
        lease.swap_filled(&mut filled, 2).unwrap();
        assert_eq!(&*lease, b"ok");
        assert_eq!(filled.as_ptr(), original);
        drop(lease);
        assert_eq!(pool.take().unwrap().capacity(), 4);
    }

    #[test]
    fn a_lease_may_leave_the_start_of_its_buffer_out() {
        let pool = BufPool::new(1, 8).expect("a pool");
        let mut lease = pool.take().expect("a buffer");
        read_into(&mut lease, b"abcdefgh");
        lease.leave_out(3);
        assert!(lease.is_empty());
        assert_eq!(lease.capacity(), 5);
        assert_eq!((lease.bytes_init(), lease.bytes_total()), (0, 5));
        let mut data: &[u8] = b"hello, pool";
        let read = lease.fill(|buf| io::Read::read(&mut data, buf));
        assert_eq!(read.expect("a read of a slice"), 5);
        assert_eq!(&*lease, b"hello");
        // The room starts where the lease's data does.
        // SAFETY: the lease holds that many bytes there.
        let raw = unsafe { slice::from_raw_parts(lease.stable_ptr(), lease.bytes_init()) };
        assert_eq!(raw, b"hello");
        read_into(&mut lease, b"HE");
        assert_eq!(&*lease, b"HEllo");
        // SAFETY: the buffer is initialized throughout.
        unsafe { lease.set_init(64) };
        assert_eq!(lease.len(), 5);
        assert_eq!(format!("{lease:?}"), "BufLease { len: 5, capacity: 5 }");
        // Leaving out more than the buffer has leaves no room.
        lease.leave_out(9);
        assert_eq!((lease.len(), lease.capacity()), (0, 0));
        assert_eq!(lease.fill(|room| Ok(room.len())).expect("a read"), 0);
        drop(lease);
        // The whole buffer is the next lease's.
        assert_eq!(pool.take().expect("the buffer again").capacity(), 8);
    }

    #[test]
    fn a_buffer_that_returns_is_handed_to_the_first_reader_in_line() {
        let pool = BufPool::new(1, 8).expect("a pool");
        let lease = pool.take().expect("the buffer");
        let (mut first, mut second) = (Claim::new(&pool), Claim::new(&pool));
        let ((woken_first, task_first), (woken_second, task_second)) = (task(), task());
        assert!(first.take().is_none());
        assert!(waits(&mut first, &task_first));
        assert!(waits(&mut second, &task_second));
        // Asking again leaves a reader where it is.
        assert!(waits(&mut first, &task_first));
        assert_eq!(pool.pool.line.borrow().len(), 2);

        drop(lease);
        assert_eq!((woken_first.times(), woken_second.times()), (1, 0));
        // The buffer is the first reader's, whoever asks before it runs.
        assert_eq!(pool.available(), 0);
        assert!(pool.take().is_none());
        assert!(second.take().is_none());
        assert!(waits(&mut second, &task_second));
        let lease = first.take().expect("the buffer it was handed");
        assert!(lease.is_empty());

        drop(lease);
        assert_eq!((woken_first.times(), woken_second.times()), (1, 1));
        assert!(!waits(&mut second, &task_second));
        // With nobody waiting, the buffer is the pool's again.
        assert_eq!(pool.available(), 1);
        assert!(!waits(&mut first, &task_first));
    }

    #[test]
    fn a_reader_dropped_with_the_buffer_it_was_handed_leaves_it_to_the_next() {
        let pool = BufPool::new(1, 8).expect("a pool");
        let lease = pool.take().expect("the buffer");
        let (mut first, mut second) = (Claim::new(&pool), Claim::new(&pool));
        let ((woken_first, task_first), (woken_second, task_second)) = (task(), task());
        assert!(waits(&mut first, &task_first));
        assert!(waits(&mut second, &task_second));

        drop(lease);
        assert_eq!((woken_first.times(), woken_second.times()), (1, 0));
        drop(first);
        assert_eq!(woken_second.times(), 1);
        assert_eq!(pool.available(), 0);
        // The last to hold it leaves it to the pool.
        drop(second);
        assert_eq!(pool.available(), 1);
    }

    #[test]
    fn a_reader_dropped_as_it_waits_is_passed_over() {
        let pool = BufPool::new(1, 8).expect("a pool");
        let lease = pool.take().expect("the buffer");
        let mut claims: Vec<Claim> = (0..5).map(|_| Claim::new(&pool)).collect();
        let tasks: Vec<_> = (0..5).map(|_| task()).collect();
        for (claim, (_, waker)) in claims.iter_mut().zip(&tasks) {
            assert!(waits(claim, waker));
        }
        // The first two are dropped, and their places stay in the line,
        // of which they are not yet most.
        drop(claims.drain(..2));
        assert_eq!(pool.pool.line.borrow().len(), 5);
        assert_eq!(pool.pool.gone.get(), 2);

        drop(lease);
        let woken: Vec<usize> = tasks.iter().map(|(woken, _)| woken.times()).collect();
        assert_eq!(woken, [0, 0, 1, 0, 0]);
        assert_eq!(pool.pool.line.borrow().len(), 2);
        assert_eq!(pool.pool.gone.get(), 0);

        // Of the two left in the line, one dropped is not most of it, and
        // two are, which clears it.
        drop(claims.pop());
        assert_eq!(pool.pool.line.borrow().len(), 2);
        assert_eq!(pool.pool.gone.get(), 1);
        drop(claims.pop());
        assert_eq!(pool.pool.line.borrow().len(), 0);
        assert_eq!(pool.pool.gone.get(), 0);

        let lease = claims[0].take().expect("the buffer it was handed");
        drop(lease);
        assert_eq!(pool.available(), 1);
        let woken: Vec<usize> = tasks.iter().map(|(woken, _)| woken.times()).collect();
        assert_eq!(woken, [0, 0, 1, 0, 0]);
    }

    #[test]
    fn readers_are_handed_buffers_in_the_order_they_came() {
        let pool = BufPool::new(2, 8).expect("a pool");
        let mut leases = vec![pool.take(), pool.take()];
        let mut claims: Vec<Claim> = (0..3).map(|_| Claim::new(&pool)).collect();
        let tasks: Vec<_> = (0..3).map(|_| task()).collect();
        for (claim, (_, waker)) in claims.iter_mut().zip(&tasks) {
            assert!(waits(claim, waker));
        }
        // Each reader gives back the buffer it is handed, which goes to the
        // one after it, though the reader waits again at once.
        leases.clear();
        for turn in 0..9 {
            let reader = turn % 3;
            let lease = claims[reader].take().expect("the buffer it was handed");
            assert!(waits(&mut claims[reader], &tasks[reader].1));
            drop(lease);
        }
        let woken: Vec<usize> = tasks.iter().map(|(woken, _)| woken.times()).collect();
        assert_eq!(woken, [4, 4, 3]);
        assert_eq!(pool.available(), 0);
        drop(claims);
        assert_eq!(pool.available(), 2);
    }

    #[test]
    fn tasks_that_asked_are_woken_when_a_buffer_returns() {
        let pool = BufPool::new(1, 8).expect("a pool");
        let ((woken_task, waker_task), (woken_reader, waker_reader)) = (task(), task());
        let asks = |pool: &BufPool| pool.poll_available(&mut Context::from_waker(&waker_task));
        assert!(asks(&pool).is_ready());

        let lease = pool.take().expect("the buffer");
        // A task that asks again before it is woken is in the line once,
        // where its waker can be told to be the one there already, which
        // `will_wake` need not tell.
        let asked = if waker_task.will_wake(&waker_task.clone()) {
            1
        } else {
            2
        };
        assert!(asks(&pool).is_pending());
        assert!(asks(&pool).is_pending());
        assert_eq!(pool.pool.line.borrow().len(), asked);
        let mut reader = Claim::new(&pool);
        assert!(waits(&mut reader, &waker_reader));

        // The buffer goes to the reader behind the task, which finds none.
        drop(lease);
        assert_eq!((woken_task.times(), woken_reader.times()), (asked, 1));
        assert!(asks(&pool).is_pending());
        drop(reader.take().expect("the buffer it was handed"));
        assert_eq!((woken_task.times(), woken_reader.times()), (asked + 1, 1));
        assert!(asks(&pool).is_ready());
    }

    #[test]
    fn tasks_that_ask_in_turn_keep_one_place_each() {
        let pool = BufPool::new(1, 8).expect("a pool");
        let lease = pool.take().expect("the buffer");
        let ((woken_first, first), (woken_second, second)) = (task(), task());
        // Where a waker cannot be told to be the one in the line already,
        // which `will_wake` need not tell, each asking takes a place.
        let places = if first.will_wake(&first.clone()) {
            1
        } else {
            10
        };
        for _ in 0..10 {
            for waker in [&first, &second] {
                let asked = pool.poll_available(&mut Context::from_waker(waker));
                assert!(asked.is_pending());
            }
        }
        assert_eq!(pool.pool.line.borrow().len(), 2 * places);

        drop(lease);
        assert_eq!(
            (woken_first.times(), woken_second.times()),
            (places, places)
        );
        assert!(pool.pool.line.borrow().is_empty());
    }

    #[test]
    fn a_bundle_is_its_leases_in_order() {
        let pool = BufPool::new(4, 4).expect("a pool");
        let mut bundle = BufBundle::of(lease_of(&pool, b"ab"));
        assert_eq!((bundle.len(), bundle.buffers()), (2, 1));
        assert!(!bundle.is_empty());
        let mut more = BufBundle::of(lease_of(&pool, b"cdef"));
        more.append(BufBundle::of(lease_of(&pool, b"g")));
        bundle.append(more);

        assert_eq!((bundle.len(), bundle.buffers()), (7, 3));
        assert_eq!(bundle.to_vec(), b"abcdefg");
        assert_eq!((bundle.buf_count(), bundle.bytes_init()), (3, 7));
        let (ptr, len) = bundle.buf(1);
        // SAFETY: the bundle says its second buffer holds that many bytes
        // there, and it is not changed meanwhile.
        assert_eq!(unsafe { slice::from_raw_parts(ptr, len) }, b"cdef");
        let lens: Vec<usize> = bundle.iter().map(BufLease::len).collect();
        assert_eq!(lens, [2, 4, 1]);
        assert!(format!("{bundle:?}").starts_with("[BufLease { len: 2"));

        assert_eq!(pool.available(), 1);
        let mut leases = bundle.into_iter();
        drop(leases.next());
        assert_eq!(pool.available(), 2);
        drop(leases);
        assert_eq!(pool.available(), 4);
        assert!(BufBundle::of(pool.take().expect("a buffer")).is_empty());
    }

    #[test]
    fn multi_buffer_pools_use_contiguous_page_aligned_slabs() {
        let pool = BufPool::new(64, 4096).expect("a pool");
        let leases: Vec<_> = (0..64).map(|_| pool.take().expect("slot")).collect();
        assert_eq!(pool.available(), 0);
        let base = leases[0].stable_ptr() as usize;
        assert_eq!(base % PAGE_ALIGN, 0, "slab base must be page-aligned");
        for (i, lease) in leases.iter().enumerate() {
            assert_eq!(lease.stable_ptr() as usize, base + i * 4096);
        }
        // SAFETY: tests access `slabs` exclusively on this thread.
        assert_eq!(unsafe { (*pool.pool.slabs.get()).len() }, 1);
        drop(leases);
        assert_eq!(pool.available(), 64);
        assert_eq!(pool.pool.line_len.get(), 0);
    }

    #[test]
    fn large_pools_allocate_slabs_lazily_in_chunks() {
        let pool = BufPool::new(256, 4096).expect("a pool");
        // No slabs allocated before the first take.
        // SAFETY: tests access `slabs` exclusively on this thread.
        assert_eq!(unsafe { (*pool.pool.slabs.get()).len() }, 0);
        let first = pool.take().expect("first slot");
        // First chunk is SLAB_TARGET_BYTES / 4096 = 64 slots.
        assert_eq!(pool.pool.allocated.get(), 64);
        assert_eq!(pool.available(), 255);
        // SAFETY: tests access `slabs` exclusively on this thread.
        assert_eq!(unsafe { (*pool.pool.slabs.get()).len() }, 1);
        let mut rest = Vec::with_capacity(255);
        for _ in 0..255 {
            rest.push(pool.take().expect("slot"));
        }
        assert_eq!(pool.available(), 0);
        assert!(pool.take().is_none());
        // SAFETY: tests access `slabs` exclusively on this thread.
        assert_eq!(unsafe { (*pool.pool.slabs.get()).len() }, 4);
        drop(first);
        drop(rest);
        assert_eq!(pool.available(), 256);
    }

    #[test]
    fn swap_filled_on_slab_pool_transitions_to_reusable_boxed_storage() {
        let pool = BufPool::new(4, 64).expect("a pool");
        let mut lease = pool.take().expect("slab slot");
        assert!(!lease.boxed);
        let mut first_buf = vec![0xABu8; 64].into_boxed_slice();
        let first_ptr = first_buf.as_ptr();
        lease.swap_filled(&mut first_buf, 10).unwrap();
        assert!(lease.boxed);
        assert_eq!(lease.stable_ptr(), first_ptr);
        assert_eq!(&*lease, &[0xABu8; 10]);
        assert_eq!(first_buf.len(), 64);
        drop(lease);
        assert_eq!(pool.available(), 4);

        // Next take pops the now-boxed slot (LIFO), so a second swap exchanges
        // exact pointers with zero allocation.
        let mut lease2 = pool.take().expect("reused boxed slot");
        assert!(lease2.boxed);
        assert_eq!(lease2.stable_ptr(), first_ptr);
        let mut second_buf = vec![0xCDu8; 64].into_boxed_slice();
        let second_ptr = second_buf.as_ptr();
        lease2.swap_filled(&mut second_buf, 5).unwrap();
        assert_eq!(lease2.stable_ptr(), second_ptr);
        assert_eq!(second_buf.as_ptr(), first_ptr);
        assert_eq!(&*lease2, &[0xCDu8; 5]);
        drop(lease2);
        assert_eq!(pool.available(), 4);
    }

    #[test]
    fn odd_sized_slab_buffers_keep_exact_bounds() {
        for size in [1u32, 3, 7] {
            let pool = BufPool::new(8, size).expect("odd pool");
            let mut leases: Vec<_> = (0..8).map(|_| pool.take().expect("slot")).collect();
            for (i, lease) in leases.iter_mut().enumerate() {
                let byte = (i + 1) as u8;
                let filled = lease
                    .fill(|dst| {
                        dst.fill(byte);
                        Ok(dst.len())
                    })
                    .unwrap();
                assert_eq!(filled, size as usize);
            }
            for (i, lease) in leases.iter().enumerate() {
                assert!(lease.iter().all(|&b| b == (i + 1) as u8));
            }
        }
    }

    #[test]
    fn slab_target_sized_buffers_stay_page_aligned() {
        let pool = BufPool::new(2, SLAB_TARGET_BYTES as u32).expect("256 KiB pool");
        let first = pool.take().expect("first 256 KiB slot");
        let second = pool.take().expect("second 256 KiB slot");
        assert!(!first.boxed);
        assert!(!second.boxed);
        assert_eq!(first.stable_ptr().addr() % PAGE_ALIGN, 0);
        assert_eq!(second.stable_ptr().addr() % PAGE_ALIGN, 0);
        // SAFETY: tests access `slabs` exclusively on this thread.
        assert_eq!(unsafe { (*pool.pool.slabs.get()).len() }, 2);
        drop(first);
        drop(second);
        assert_eq!(pool.available(), 2);
    }
}
