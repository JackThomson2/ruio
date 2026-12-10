//! The driver: a ring, the operations in flight on it, and the loop that
//! submits them and delivers their completions; and a second ring, which
//! polls its devices for completions, for the operations that ask for it.

use std::cell::{Cell, RefCell, RefMut};
use std::ffi::c_void;
use std::fmt;
use std::io;
use std::mem;
use std::os::fd::{AsRawFd, IntoRawFd, OwnedFd, RawFd};
use std::panic::{self, AssertUnwindSafe};
use std::ptr;
use std::rc::{Rc, Weak};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::Waker;
use std::time::{Duration, Instant};

use ruio_engine::{LocalWaker, Window};
use ruio_sys as sys;

use crate::Probe;
use crate::foreign::{Relayed, Ticket};
use crate::link::Staged;
use crate::link::private::{Linkable, Member};
use crate::op::{Completion, Op, Operation, Orphan};
use crate::ops::InstallPolled;
use crate::orphan::Payload;
use crate::portable;
use crate::remote::{Remote, RemoteRing, Request};
use crate::ring::{Cqe, Ring};
use crate::stream::{MultiOp, Multishot, Stranded};
use crate::table::{IGNORED, Outcome, StreamQueue, Table};
use crate::unpark::{Notify, Unparker};
use crate::zcrx::{Area, ZcRxConfig};

/// The `user_data` of the poll on the eventfd that unparkers write to.
const WAKE: u64 = IGNORED - 1;

/// The `user_data` of the timeout that wakes the ring at a deadline; see
/// [`Driver::wake_at`].
const TIMER: u64 = IGNORED - 2;

/// The time on the `CLOCK_MONOTONIC` clock, from its zero: the clock that
/// [`Driver::wake_at`] takes deadlines on, and that `Instant` counts on
/// Linux.
pub fn monotonic_now() -> Duration {
    let mut now = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: clock_gettime writes the one timespec it is given.
    unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut now) };
    Duration::new(
        u64::try_from(now.tv_sec).unwrap_or(0),
        u32::try_from(now.tv_nsec).unwrap_or(0),
    )
}

/// The setup flags of every ring. See DESIGN.md.
const SETUP_FLAGS: u32 = sys::IORING_SETUP_SINGLE_ISSUER
    | sys::IORING_SETUP_DEFER_TASKRUN
    | sys::IORING_SETUP_TASKRUN_FLAG
    | sys::IORING_SETUP_SUBMIT_ALL
    | sys::IORING_SETUP_CLAMP
    | sys::IORING_SETUP_NO_SQARRAY;

/// Flags an [`Operation`] may not put on its entry: they would give it more
/// or fewer than one completion, or chain it to an unrelated entry.
const FORBIDDEN_SQE_FLAGS: u8 =
    sys::IOSQE_IO_LINK | sys::IOSQE_IO_HARDLINK | sys::IOSQE_CQE_SKIP_SUCCESS;

/// The most slots a registered file table gets unless asked for more.
const DEFAULT_FILES: u32 = 4096;

/// What a file table update installs to empty a slot; see
/// [`Inner::queue_release_polled`].
static NO_FILE: i32 = -1;

/// The ID the next driver gets. IDs are never reused.
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

thread_local! {
    /// The drivers of this thread by ID, for resources that name their ring
    /// without keeping it alive, such as direct descriptors.
    static DRIVERS: RefCell<Vec<(u64, Weak<Shared>)>> = const { RefCell::new(Vec::new()) };

    /// The thread's current driver, as [`Driver::enter`] made it, holding a
    /// strong reference to it; null if none is.
    static CURRENT: Cell<*const Shared> = const { Cell::new(ptr::null()) };
}

/// Resolves an arbitrary buffer range `(ptr, len)` to a registered buffer
/// slot index on the ring identified by `ring_id` (see [`Driver::id`]).
///
/// Installed via [`Builder::fixed_buf_resolver`] or
/// [`Driver::set_fixed_buf_resolver`], this hook lets a ring upgrade ordinary
/// [`IORING_OP_READ`](sys::IORING_OP_READ),
/// [`IORING_OP_WRITE`](sys::IORING_OP_WRITE), and
/// [`IORING_OP_SEND_ZC`](sys::IORING_OP_SEND_ZC) entries to their
/// fixed-buffer equivalents transparently when the buffer lies inside a
/// region registered on that ring.
///
/// The resolver is called on the submission path while the driver is
/// borrowed: it must be fast, must not panic, and must not re-enter the
/// driver.
pub type FixedBufResolver = unsafe fn(ring_id: u64, ptr: *const u8, len: usize) -> Option<u16>;

/// Configures and creates a [`Driver`].
#[derive(Clone, Debug)]
pub struct Builder {
    entries: u32,
    shutdown_timeout: Duration,
    /// The size of the registered file table, if set.
    files: Option<u32>,
    /// The size of the sparse registered buffer table, if requested.
    buffer_slots: u32,
    /// Optional resolver for transparent fixed-buffer SQE promotion.
    fixed_resolver: Option<FixedBufResolver>,
    /// Whether the polled ring is created with the driver.
    polled: bool,
    zcrx: Option<ZcRxConfig>,
}

impl Builder {
    /// A builder with the default configuration: 256 submission queue
    /// entries, a one-second shutdown timeout, a registered file table of
    /// the default size, no pre-allocated sparse buffer table, and no polled
    /// ring until an operation asks for one.
    pub fn new() -> Self {
        Self {
            entries: 256,
            shutdown_timeout: Duration::from_secs(1),
            files: None,
            buffer_slots: 0,
            fixed_resolver: None,
            polled: false,
            zcrx: None,
        }
    }

    /// Sets the size of the submission queue. The kernel rounds it up to a
    /// power of two and caps it at 32768, and it is at least 2, so that an
    /// operation and its linked timeout fit; the completion queue is four
    /// times as large.
    ///
    /// This does not limit how many operations can be in flight: a full
    /// submission queue is submitted early.
    pub fn entries(mut self, entries: u32) -> Self {
        self.entries = entries;
        self
    }

    /// Sets how long dropping the driver waits for the kernel to finish with
    /// cancelled operations.
    ///
    /// The memory of an operation the kernel is still using after that, such
    /// as a read stuck in an uninterruptible wait, is leaked rather than
    /// freed. The default is one second.
    pub fn shutdown_timeout(mut self, timeout: Duration) -> Self {
        self.shutdown_timeout = timeout;
        self
    }

    /// Sets the number of slots in the ring's registered file table, which
    /// holds its direct descriptors ([`Fd::Direct`](crate::Fd::Direct)); 0
    /// leaves the ring without one.
    ///
    /// The kernel refuses a table larger than the process's soft
    /// `RLIMIT_NOFILE`, although direct descriptors do not count against
    /// it. Unless set, the table has 4096 slots, or as many as that limit
    /// allows if it is lower, and a ring whose table the kernel refuses goes
    /// without one.
    pub fn files(mut self, slots: u32) -> Self {
        self.files = Some(slots);
        self
    }

    /// Sets the number of slots in a sparse registered buffer table created
    /// with the ring (`IORING_REGISTER_BUFFERS2` with
    /// `IORING_RSRC_REGISTER_SPARSE`), for incremental updates via
    /// [`Driver::register_buffer_region`] and
    /// [`Driver::unregister_buffer_region`].
    ///
    /// Defaults to `0`, which leaves the ring without a pre-allocated buffer
    /// table so [`FixedBuffers::new`](crate::buf::FixedBuffers::new) or
    /// [`Driver::clone_buffers_from`] may register one later.
    pub fn fixed_buffer_slots(mut self, slots: u32) -> Self {
        self.buffer_slots = slots;
        self
    }

    /// Installs a hook that resolves buffer ranges to registered buffer
    /// indices on the submission path; see [`FixedBufResolver`].
    ///
    /// When `resolver` returns `Some(index)` for `(driver.id(), ptr, len)`,
    /// ordinary [`IORING_OP_READ`](sys::IORING_OP_READ) (without
    /// `IOSQE_BUFFER_SELECT`), [`IORING_OP_WRITE`](sys::IORING_OP_WRITE), and
    /// [`IORING_OP_SEND_ZC`](sys::IORING_OP_SEND_ZC) entries are promoted to
    /// fixed-buffer operations using `index`.
    ///
    /// # Safety
    ///
    /// Whenever `resolver(ring_id, ptr, len)` returns `Some(index)`, the
    /// byte range `[ptr, ptr + len)` must lie entirely within the memory
    /// region currently registered at slot `index` on the ring with ID
    /// `ring_id`, and that region must stay registered and mapped until any
    /// operation submitted with it has completed. `resolver` must not panic
    /// and must not re-enter the driver.
    pub unsafe fn fixed_buf_resolver(mut self, resolver: FixedBufResolver) -> Self {
        self.fixed_resolver = Some(resolver);
        self
    }

    /// Creates the polled ring with the driver, as
    /// [`Driver::enable_polling`] would, rather than at the first polled
    /// operation.
    pub fn polled(mut self, polled: bool) -> Self {
        self.polled = polled;
        self
    }

    /// Dedicates a network interface's RX queue to this ring for TCP
    /// zero-copy receive. Only this configuration uses 32-byte CQEs.
    /// Building the driver fails if the registration is refused; see
    /// [`ZcRxConfig`] for device and privilege requirements.
    pub fn zc_rx(mut self, config: ZcRxConfig) -> Self {
        self.zcrx = Some(config);
        self
    }

    /// Creates the driver.
    ///
    /// # Errors
    ///
    /// Fails with [`io::ErrorKind::Unsupported`] if the kernel is below ruio's
    /// baseline (see [`Probe::check_baseline`]), or with the system's error if
    /// the ring, or a file table of the size set by [`Builder::files`],
    /// cannot be created; and as for [`Driver::enable_polling`] with
    /// [`Builder::polled`].
    pub fn build(&self) -> io::Result<Driver> {
        let probe = Probe::current()?;
        probe
            .check_baseline()
            .map_err(|err| io::Error::new(io::ErrorKind::Unsupported, err))?;
        let entries = self.entries.max(2);
        let cq_entries = entries.saturating_mul(4);
        let flags = if self.zcrx.is_some() {
            if !probe.supports_opcode(sys::IORING_OP_RECV_ZC)
                || !probe.supports_setup_flags(sys::IORING_SETUP_CQE32)
            {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "no zero-copy receive",
                ));
            }
            SETUP_FLAGS | sys::IORING_SETUP_CQE32
        } else {
            SETUP_FLAGS
        };
        let ring = Ring::new(entries, cq_entries, flags)?;
        let files = match self.files {
            Some(0) => 0,
            Some(slots) => {
                register_files(&ring, slots)?;
                slots
            }
            None => {
                let slots = DEFAULT_FILES.min(soft_nofile_limit());
                match register_files(&ring, slots) {
                    Ok(()) => slots,
                    Err(_) => 0,
                }
            }
        };
        let (buffers, buffer_slots) = if self.buffer_slots > 0 {
            register_sparse_buffers(&ring, self.buffer_slots)?;
            (true, self.buffer_slots)
        } else {
            (false, 0)
        };
        let polled = if self.polled {
            Some(Polled::new(&ring, entries, cq_entries, files, buffers)?)
        } else {
            None
        };
        let notify = Arc::new(Notify::new()?);
        let zcrx = self
            .zcrx
            .map(|config| Area::register(&ring, config))
            .transpose()?;
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let remote = Remote::new(id, ring.raw_fd(), Unparker::new(Arc::clone(&notify)));
        if buffer_slots > 0 {
            remote.set_buffer_slots(buffer_slots);
        }
        let state = RefCell::new(Inner {
            id,
            table: Table::with_capacity(cq_entries as usize),
            ring,
            polled,
            entries,
            cq_entries,
            buffers,
            buffer_slots,
            fixed_resolver: self.fixed_resolver,
            files,
            remote,
            wake_armed: false,
            timer_at: Box::default(),
            next_group: 0,
            cancels: Vec::new(),
            wakers: Vec::new(),
            released: Vec::new(),
            deliveries: Vec::new(),
            taken_closes: Vec::new(),
            taken_requests: Vec::new(),
            last_turn: 0,
            stats: Stats::default(),
            shutdown_timeout: self.shutdown_timeout,
        });
        let inner = Rc::new(Shared {
            id,
            notify,
            timer: Timer {
                slack: thread_timer_slack(),
                ..Timer::default()
            },
            state,
            zcrx,
        });
        DRIVERS.with(|drivers| {
            let mut drivers = drivers.borrow_mut();
            drivers.retain(|(_, driver)| driver.strong_count() > 0);
            drivers.push((id, Rc::downgrade(&inner)));
        });
        Ok(Driver { inner })
    }
}

/// Registers a table of `slots` empty slots for direct descriptors.
fn register_files(ring: &Ring, slots: u32) -> io::Result<()> {
    let mut table = sys::io_uring_rsrc_register {
        nr: slots,
        flags: sys::IORING_RSRC_REGISTER_SPARSE,
        ..Default::default()
    };
    let size = size_of::<sys::io_uring_rsrc_register>() as u32;
    // SAFETY: `table` is one valid registration for the kernel to read, and
    // a sparse table takes no memory of ours.
    unsafe {
        ring.register(
            sys::IORING_REGISTER_FILES2,
            ptr::from_mut(&mut table).cast(),
            size,
        )
    }?;
    Ok(())
}

/// Registers a sparse table of `slots` empty fixed-buffer slots.
fn register_sparse_buffers(ring: &Ring, slots: u32) -> io::Result<()> {
    let mut table = sys::io_uring_rsrc_register {
        nr: slots,
        flags: sys::IORING_RSRC_REGISTER_SPARSE,
        ..Default::default()
    };
    let size = size_of::<sys::io_uring_rsrc_register>() as u32;
    // SAFETY: `table` is one valid registration for the kernel to read, and
    // a sparse table takes no buffer memory of ours.
    unsafe {
        ring.register(
            sys::IORING_REGISTER_BUFFERS2,
            ptr::from_mut(&mut table).cast(),
            size,
        )
    }?;
    Ok(())
}

/// Installs or clears one slot of `ring`'s registered buffer table.
///
/// # Safety
///
/// If `iovec.iov_len > 0`, `[iovec.iov_base, iovec.iov_base + iovec.iov_len)`
/// must refer to valid, mapped readable/writable memory that remains mapped
/// until the slot is cleared and any in-flight operations using it complete.
unsafe fn update_buffer_slot(ring: &Ring, slot: u16, iovec: &libc::iovec) -> io::Result<()> {
    let mut update = sys::io_uring_rsrc_update2 {
        offset: u32::from(slot),
        resv: 0,
        data: ptr::from_ref(iovec).expose_provenance() as u64,
        tags: 0,
        nr: 1,
        resv2: 0,
    };
    let size = size_of::<sys::io_uring_rsrc_update2>() as u32;
    // SAFETY: `update` is valid for the duration of the syscall and points to
    // `iovec`, whose contract the caller upholds.
    unsafe {
        ring.register(
            sys::IORING_REGISTER_BUFFERS_UPDATE,
            ptr::from_mut(&mut update).cast(),
            size,
        )
    }?;
    Ok(())
}

/// The process's soft limit on open files, which also bounds the size of a
/// registered file table.
fn soft_nofile_limit() -> u32 {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `getrlimit` writes one `rlimit` to the pointer it is given.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
        return 0;
    }
    u32::try_from(limit.rlim_cur).unwrap_or(u32::MAX)
}

/// The calling thread's timer slack: how late the kernel may end its timed
/// waits, so that it can end them together with other timers; none if the
/// kernel will not say.
fn thread_timer_slack() -> Duration {
    // By the system call, which returns the slack whole, where `prctl`
    // returns an int that may not hold it in nanoseconds.
    // SAFETY: PR_GET_TIMERSLACK reads the calling thread's slack, and
    // takes no arguments.
    let slack = unsafe { libc::syscall(libc::SYS_prctl, libc::PR_GET_TIMERSLACK, 0, 0, 0, 0) };
    u64::try_from(slack).map_or(Duration::ZERO, Duration::from_nanos)
}

impl Default for Builder {
    fn default() -> Self {
        Self::new()
    }
}

/// Counts of a driver's work, for tests and benchmarks.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Stats {
    /// Operations queued for submission, on either ring.
    pub operations: u64,
    /// Operations queued on the polled ring, counted in `operations` too.
    pub polled: u64,
    /// Submission entries consumed by the kernel, including internal requests.
    pub submitted: u64,
    /// Calls to `io_uring_enter(2)`, on either ring.
    pub enters: u64,
    /// Completions processed, including those of internal requests.
    pub completions: u64,
}

/// An io_uring instance and the operations in flight on it.
///
/// [`Driver::op`] turns an [`Operation`] into an [`Op`] future. Polling the
/// future queues the operation; [`Driver::submit`] and [`Driver::park`] hand
/// everything queued to the kernel in one system call, then deliver the
/// completions that are ready and wake the tasks waiting for them.
///
/// Operations that ask to be [polled](Operation::polled), direct reads and
/// writes of files on devices with poll queues, go on a second ring, which
/// polls the devices for their completions rather than wait for interrupts;
/// see [`Driver::enable_polling`].
///
/// A driver belongs to the thread that created it, and clones are handles to
/// the same ring. The ring is closed once every handle and every [`Op`] is
/// gone.
///
/// ```compile_fail
/// fn assert_send<T: Send>() {}
/// assert_send::<ruio_uring::Driver>();
/// ```
#[derive(Clone)]
pub struct Driver {
    inner: Rc<Shared>,
}

/// A handle to a driver that does not keep it alive, for resources that
/// outlive their use of the ring, such as registered memory, and would
/// otherwise keep the ring alive in a cycle through operations that hold
/// them.
#[derive(Clone, Debug)]
pub struct WeakDriver {
    inner: Weak<Shared>,
}

impl WeakDriver {
    /// The driver, unless its last strong handle has gone.
    pub fn upgrade(&self) -> Option<Driver> {
        self.inner.upgrade().map(|inner| Driver { inner })
    }
}

/// Makes current again, as it is dropped, the driver that was the thread's
/// current one before [`Driver::enter`] made another so. It cannot leave its
/// thread.
#[must_use = "the driver is the thread's current one only until the guard is dropped"]
pub struct Entered {
    /// The driver current before, whose strong reference the guard holds
    /// until it gives it back to the thread; null if none was.
    previous: *const Shared,
}

impl Drop for Entered {
    fn drop(&mut self) {
        // A thread whose locals are gone keeps both references for good.
        let Ok(entered) = CURRENT.try_with(|current| current.replace(self.previous)) else {
            return;
        };
        if !entered.is_null() {
            // SAFETY: the thread held this strong reference while the driver
            // was current, and lets go of it once, here. Dropped once the
            // thread's driver is the one before, as the last reference runs
            // the driver's drop, which may look for the current one.
            drop(unsafe { Rc::from_raw(entered) });
        }
    }
}

impl fmt::Debug for Entered {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Entered").finish_non_exhaustive()
    }
}

/// What every handle to a driver shares: the ring's state, behind the cell
/// that its one thread borrows for each use, and beside it what parking and
/// the runtime's timers reach on every turn without borrowing anything.
struct Shared {
    /// The driver's ID, which portable operations compare without
    /// borrowing the state.
    id: u64,
    /// What the driver shares with its unparkers.
    notify: Arc<Notify>,
    timer: Timer,
    state: RefCell<Inner>,
    /// Dropped after the ring: it pins both mappings until it closes.
    zcrx: Option<Rc<Area>>,
}

/// The wake timer's state; see [`Driver::wake_at`].
#[derive(Default)]
struct Timer {
    /// The deadline the timer is armed for, while it is in flight, on
    /// `CLOCK_MONOTONIC`.
    armed: Cell<Option<Duration>>,
    /// Whether the timer has fired since [`Driver::timer_fired`] last said
    /// so.
    fired: Cell<bool>,
    /// The executor's alarm is not a public wake request.
    wheel: WheelTimer,
    /// The timer slack of the thread that made the driver, which widens
    /// each window [`Driver::wake_between`] is given.
    slack: Duration,
}

#[derive(Default)]
struct WheelTimer {
    /// Retained across ordinary expiries. Withdrawal invalidates the tag
    /// before a new timeout can reuse the wheel's timespec. These tags
    /// occupy generation zero, which the operation table never uses.
    tag: Cell<u32>,
    armed: Cell<Option<Duration>>,
    fired: Cell<bool>,
}

impl WheelTimer {
    /// An update may have lost to expiry even though both SQEs named the
    /// right timeout. If its replacement is not due, arm it afresh.
    fn complete(&self, result: i32) -> io::Result<Option<Duration>> {
        let Some(at) = self.armed.take() else {
            return Ok(None); // withdrawn after submission
        };
        if result != -libc::ETIME {
            return Err(io::Error::from_raw_os_error(-result));
        }
        if monotonic_now() < at {
            return Ok(Some(at));
        }
        self.fired.set(true);
        Ok(None)
    }
}

struct Inner {
    /// The driver's ID, unique in the process.
    id: u64,
    ring: Ring,
    /// The ring that polled operations run on, once one has asked for it;
    /// see [`Driver::enable_polling`].
    polled: Option<Polled>,
    /// The size of the main ring's queues, which the polled ring takes too.
    entries: u32,
    cq_entries: u32,
    /// Whether the main ring has buffers registered, for the polled ring to
    /// share.
    buffers: bool,
    /// The number of slots in the registered buffer table, or 0 if none.
    buffer_slots: u32,
    /// Optional resolver that promotes eligible SQEs to fixed-buffer variants.
    fixed_resolver: Option<FixedBufResolver>,
    /// The number of slots in the registered file table.
    files: u32,
    /// Every operation the kernel may still own.
    table: Table<Payload>,
    /// What the driver shares with the threads that send it descriptors.
    remote: Arc<Remote>,
    /// Whether the multishot poll on the unparkers' eventfd is in flight.
    wake_armed: bool,
    /// Stable until submission, one timespec for each alarm: the public
    /// timeout and the wheel timeout never overwrite each other's deadline.
    timer_at: Box<[sys::__kernel_timespec; 2]>,
    /// The provided-buffer group ID the next pool gets.
    next_group: u16,
    /// Dropped operations to cancel, by `user_data`.
    cancels: Vec<u64>,
    /// Wakers of a batch of completions, other than the executor's, which
    /// the table wakes itself: woken once the driver is released, as waking
    /// can run code that uses it. Kept between batches, for the room.
    wakers: Vec<Waker>,
    /// Orphaned payloads released by a batch of completions, likewise.
    released: Vec<(Payload, Completion)>,
    /// Orphaned streams with completions to hand over, likewise.
    deliveries: Vec<u64>,
    /// The room of what other threads asked of the ring last turn, kept
    /// for the next; see [`Remote::take`].
    taken_closes: Vec<u32>,
    taken_requests: Vec<Request>,
    /// How many completions the last turn delivered; see
    /// [`Driver::completions_last_turn`].
    last_turn: usize,
    /// Counts of the driver's work, but for its entries into the kernel,
    /// which the rings count.
    stats: Stats,
    shutdown_timeout: Duration,
}

/// The ring that polled operations run on, set up with
/// `IORING_SETUP_IOPOLL`: the kernel completes its requests only as the
/// ring is entered, by polling the devices they went to, so the driver
/// enters it on every turn while it has operations in flight, and a turn
/// that waits with any in flight waits by polling; see [`Inner::enter`].
///
/// The kernel takes only reads, writes, passthrough commands, no-ops and
/// file table updates on such a ring, so the main ring keeps the timer, the
/// unparkers' poll, the cancellations and everything else; completions are
/// routed by `user_data` through the one table, as the main ring's are. The
/// ring has a file table of its own, as large as the main ring's, which
/// [`Driver::install_polled`] puts files into.
struct Polled {
    ring: Ring,
    /// Entries queued or submitted whose completions have not been reaped.
    /// Every entry on the ring posts one completion: none is linked,
    /// multishot or marked to skip its completion.
    pending: u32,
}

impl Polled {
    /// Creates the polled ring, with queues as large as `main`'s and a file
    /// table of `files` slots, sharing `main`'s registered buffers if
    /// `buffers` says it has any.
    fn new(
        main: &Ring,
        entries: u32,
        cq_entries: u32,
        files: u32,
        buffers: bool,
    ) -> io::Result<Self> {
        if !Probe::current()?.supports_setup_flags(sys::IORING_SETUP_IOPOLL) {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "the kernel's io_uring has no polled rings",
            ));
        }
        let ring = Ring::new(entries, cq_entries, SETUP_FLAGS | sys::IORING_SETUP_IOPOLL)?;
        if files > 0 {
            register_files(&ring, files)?;
        }
        if buffers {
            clone_buffers(main, &ring)?;
        }
        Ok(Self { ring, pending: 0 })
    }
}

/// Shares the registered buffers of `from` with `to`
/// (`IORING_REGISTER_CLONE_BUFFERS`, Linux 6.12): `to` gets a reference to
/// each, at the same index, and the memory stays registered until both have
/// let go of it.
fn clone_buffers(from: &Ring, to: &Ring) -> io::Result<()> {
    clone_buffers_fd(from.raw_fd(), to)
}

/// Shares the registered buffers of the ring descriptor `src_fd` with `to`.
fn clone_buffers_fd(src_fd: RawFd, to: &Ring) -> io::Result<()> {
    let mut clone = sys::io_uring_clone_buffers {
        src_fd: src_fd.cast_unsigned(),
        ..Default::default()
    };
    // SAFETY: `clone` is one valid argument for the kernel to read, and
    // cloning takes no memory of ours.
    let cloned = unsafe {
        to.register(
            sys::IORING_REGISTER_CLONE_BUFFERS,
            ptr::from_mut(&mut clone).cast(),
            1,
        )
    };
    match cloned {
        Ok(_) => Ok(()),
        // An older kernel refuses the opcode.
        Err(err) if err.raw_os_error() == Some(libc::EINVAL) => Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "the kernel cannot share registered buffers with another ring",
        )),
        Err(err) => Err(err),
    }
}

/// What a turn that waits brings [`Inner::enter`] from outside the state,
/// for waiting with polled operations in flight: the unparkers'
/// notification, and whether the wake timer is armed.
struct Park<'a> {
    notify: &'a Notify,
    timer_armed: bool,
}

impl Driver {
    /// Creates a driver with the default configuration; see [`Builder`].
    ///
    /// # Errors
    ///
    /// As for [`Builder::build`].
    pub fn new() -> io::Result<Self> {
        Builder::new().build()
    }

    /// A builder for a driver with a different configuration.
    pub fn builder() -> Builder {
        Builder::new()
    }

    /// Wraps `operation` in a future that queues it when first polled.
    pub fn op<T: Operation>(&self, operation: T) -> Op<T> {
        Op::new(self.clone(), operation)
    }

    /// Wraps a multishot request in a stream that queues it when first
    /// polled.
    pub fn stream<T: Multishot>(&self, request: T) -> MultiOp<T> {
        MultiOp::new(self.clone(), request)
    }

    pub(crate) fn zcrx_area(&self) -> io::Result<&Rc<Area>> {
        self.inner.zcrx.as_ref().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::Unsupported,
                "no RX queue registered on this ring",
            )
        })
    }

    /// Leaves `operations` to finish as a chain with nobody waiting for them:
    /// queues them linked, as a [`Link`](crate::Link) is queued, so that the
    /// kernel runs them in order, each once the one before has succeeded,
    /// and one that fails cancels the rest; and hands each to the driver, as
    /// [`Op::detach`] does, which drops its output once the kernel is done.
    /// Each operation's [`timeout`](Op::timeout) bounds it alone.
    ///
    /// If the chain cannot be queued, every operation completes with the
    /// error at once.
    ///
    /// # Panics
    ///
    /// If an operation has been submitted, or is on another ring.
    pub fn detach_chain<T: Operation>(&self, mut operations: Vec<Op<T>>) {
        self.queue_detached(&mut operations, |op| op);
        // On refusal each member still has its error to complete with.
        for op in operations {
            op.detach();
        }
    }

    pub(crate) fn queue_detached<T: Operation, M>(
        &self,
        members: &mut [M],
        op: impl Fn(&mut M) -> &mut Op<T>,
    ) {
        assert!(
            members.iter_mut().all(|member| op(member).unsubmitted()),
            "an operation can be linked only before it is submitted"
        );
        assert!(
            members
                .iter_mut()
                .all(|member| self.same_ring(op(member).driver())),
            "linked operations must be on the same ring"
        );
        if !members.is_empty() {
            self.inner
                .state
                .borrow_mut()
                .queue_chain(members, |member| op(member), Waiter::Nobody);
        }
    }

    /// Submits the queued operations, and delivers the completions that are
    /// ready without waiting for more.
    ///
    /// # Errors
    ///
    /// Fails if the kernel rejects the submission, or reports that
    /// completions were lost (`EBADR`).
    #[inline]
    pub fn submit(&self) -> io::Result<()> {
        let mut inner = self.inner.state.borrow_mut();
        if inner.submit_is_idle() {
            inner.last_turn = 0;
            return Ok(());
        }
        let entered = inner.enter(0, None, None);
        self.finish_turn(inner, entered)
    }

    /// Whether a [`park`](Driver::park) would return at once: the kernel has
    /// work for the ring, such as the completions of operations that have
    /// finished, which it runs when entered; completions are posted, or did
    /// not fit in the queue; or an [`Unparker`] has been used since the last
    /// park. A thread that would rather not sleep can poll this before it
    /// parks.
    #[inline]
    pub fn has_work(&self) -> bool {
        let pending = sys::IORING_SQ_TASKRUN | sys::IORING_SQ_CQ_OVERFLOW;
        let inner = self.inner.state.borrow();
        inner.ring.sq_flags() & pending != 0
            || inner.ring.cq_ready()
            || inner.polled_cq_ready()
            || self.inner.notify.is_notified()
    }

    /// Submits the queued operations, waits until at least one completion is
    /// ready, an [`Unparker`] is used or `timeout` passes, and delivers the
    /// completions.
    ///
    /// If an unpark arrived since the last park, this returns without
    /// waiting. With polled operations in flight the wait polls their
    /// devices rather than sleep, and, when nothing but a polled operation
    /// can complete, polls inside the kernel until one does, which holds an
    /// unpark back until then; see DESIGN.md.
    ///
    /// # Errors
    ///
    /// As for [`Driver::submit`]. Timing out is not an error.
    pub fn park(&self, timeout: Option<Duration>) -> io::Result<()> {
        let notify = &self.inner.notify;
        if !notify.begin_park() {
            return self.submit();
        }
        let mut inner = self.inner.state.borrow_mut();
        let entered = inner.arm_wake(notify.eventfd()).and_then(|()| {
            let park = Park {
                notify,
                timer_armed: self.inner.timer.armed.get().is_some()
                    || self.inner.timer.wheel.armed.get().is_some(),
            };
            inner.enter(1, timeout, Some(&park))
        });
        let result = self.finish_turn(inner, entered);
        notify.end_park();
        result
    }

    /// Makes sure the ring wakes by `deadline`, a time on the
    /// `CLOCK_MONOTONIC` clock (see [`monotonic_now`]), with a timeout of
    /// the kernel's: a park returns by then however long it would have
    /// waited, and [`timer_fired`](Driver::timer_fired) then says so.
    ///
    /// The ring has one such timer. A deadline earlier than the one it is
    /// armed for moves it, which takes an entry; a later one changes
    /// nothing, as waking early does no harm. A runtime, whose timers need
    /// the ring woken for the earliest only, so spares every park a timeout
    /// of its own, which the kernel would copy in on every wait.
    ///
    /// # Errors
    ///
    /// As for [`Driver::submit`], if the submission queue is full and
    /// submitting it fails.
    #[inline]
    pub fn wake_at(&self, deadline: Duration) -> io::Result<()> {
        // Nearly every turn finds the timer armed for the deadline already.
        let armed = &self.inner.timer.armed;
        if armed.get().is_some_and(|armed| armed <= deadline) {
            return Ok(());
        }
        self.inner.state.borrow_mut().queue_timeout(
            TIMER,
            armed.get().is_some(),
            Some(deadline),
        )?;
        armed.set(Some(deadline));
        Ok(())
    }

    /// Makes sure the ring wakes between `earliest` and `latest`, times on
    /// `CLOCK_MONOTONIC`, as [`wake_at`](Driver::wake_at) does by `earliest`,
    /// but at the window's roundest time ([`ruio_engine::roundest`]), once
    /// the window is widened by the timer slack the thread that made the
    /// driver had then. The kernel puts the thread's own timed waits off by
    /// that slack, so that it can wake the thread for them together with
    /// other timers, but fires io_uring's timeouts when they are due: the
    /// window brings the ring's timer in line.
    ///
    /// # Errors
    ///
    /// As for [`Driver::wake_at`].
    #[inline]
    pub fn wake_between(&self, earliest: Duration, latest: Duration) -> io::Result<()> {
        self.wake_at(self.window_deadline(earliest, latest))
    }

    fn window_deadline(&self, earliest: Duration, latest: Duration) -> Duration {
        let latest = latest.max(earliest.saturating_add(self.inner.timer.slack));
        ruio_engine::roundest(earliest, latest)
    }

    /// Whether the timer [`wake_at`](Driver::wake_at) armed has fired since
    /// this was last asked. Asking clears it.
    #[inline]
    pub fn timer_fired(&self) -> bool {
        self.inner.timer.fired.take()
    }

    pub(crate) fn set_wheel_wake(&self, window: Option<Window>) -> io::Result<()> {
        let target = window.map(|window| self.window_deadline(window.earliest(), window.latest()));
        self.inner
            .state
            .borrow_mut()
            .set_wheel(&self.inner.timer.wheel, target)
    }

    #[inline]
    pub(crate) fn wheel_fired(&self) -> bool {
        self.inner.timer.wheel.fired.take()
    }

    /// Holds the wakers `local` describes, those of the executor on this
    /// thread, by a reference the executor counts rather than by a clone;
    /// see [`LocalWaker`].
    ///
    /// # Safety
    ///
    /// Every waker with `local.vtable` that reaches this driver must name a
    /// live task. `local.retain` must return `true` only if `local.release`,
    /// `local.wake` and `local.wake_release` may then use the task from this
    /// thread, and must then keep it alive until the matching
    /// `local.release` or `local.wake_release`; `local.wake` must wake it as
    /// `Waker::wake_by_ref` would, and `local.wake_release` as `local.wake`
    /// and then `local.release` would, without using this driver.
    pub unsafe fn set_local_waker(&self, local: LocalWaker) {
        self.inner.state.borrow_mut().table.set_local(local);
    }

    /// A handle that wakes this driver from any thread.
    pub fn unparker(&self) -> Unparker {
        Unparker::new(Arc::clone(&self.inner.notify))
    }

    /// The driver's ring as other threads see it, for them to send direct
    /// descriptors to with [`DirectFd::send_to`](crate::DirectFd::send_to).
    pub fn remote(&self) -> RemoteRing {
        RemoteRing::new(Arc::clone(&self.inner.state.borrow().remote))
    }

    /// The number of operations the kernel may still own, including those
    /// whose [`Op`] was dropped.
    #[inline]
    pub fn in_flight(&self) -> usize {
        self.inner.state.borrow().table.in_flight()
    }

    /// Counts of the driver's work so far.
    #[inline]
    pub fn stats(&self) -> Stats {
        let inner = self.inner.state.borrow();
        let mut stats = inner.stats;
        for ring in std::iter::once(&inner.ring).chain(inner.polled.iter().map(|p| &p.ring)) {
            stats.enters += ring.enters();
            stats.submitted += ring.submitted();
        }
        stats
    }

    /// Creates the ring that [polled](Operation::polled) operations run on,
    /// unless the driver has one. The first polled operation creates it
    /// otherwise, and fails with the error if it cannot be created.
    ///
    /// The ring is set up with `IORING_SETUP_IOPOLL`, with queues as large as
    /// the main ring's, and shares the main ring's registered buffers
    /// (`IORING_REGISTER_CLONE_BUFFERS`, Linux 6.12), those registered later
    /// included, so a [`ReadFixed`](crate::ops::ReadFixed) can be polled. It
    /// has a file table of its own, as large as the main ring's (see
    /// [`Builder::files`]), which a polled operation's
    /// [`Fd::Direct`](crate::Fd::Direct) names a slot of:
    /// [`Driver::install_polled`] puts a file there.
    ///
    /// # Errors
    ///
    /// `Unsupported` if the kernel's io_uring has no polled rings, or cannot
    /// share registered buffers with one; `EBUSY` from code running inside
    /// the driver; or what creating the ring, or its file table, reports.
    pub fn enable_polling(&self) -> io::Result<()> {
        let mut inner = self
            .inner
            .state
            .try_borrow_mut()
            .map_err(|_| io::Error::from_raw_os_error(libc::EBUSY))?;
        inner.polled_ring().map(drop)
    }

    /// Puts the file open as `fd`, a plain descriptor, into a free slot of
    /// the polled ring's file table, with an `IORING_OP_FILES_UPDATE` on
    /// that ring, which the first poll of the future queues; the output is
    /// a [`PolledFd`](crate::PolledFd), which polled operations on the file
    /// name as their [`Fd`](crate::Fd). The slot holds a reference to the
    /// file of its own, so `fd` may close once the kernel has the entry, as
    /// for any operation. The ring is created if the driver has none yet,
    /// as by [`enable_polling`](Driver::enable_polling), whose errors the
    /// operation then completes with.
    ///
    /// The operation fails with `ENFILE` if the table is full, and `ENXIO`
    /// if the ring has none ([`Builder::files`] set to 0).
    pub fn install_polled(&self, fd: RawFd) -> Op<InstallPolled> {
        self.op(InstallPolled::new(self.id(), fd))
    }

    /// Empties slot `slot` of the polled ring's file table, which
    /// [`install_polled`](Driver::install_polled) filled, with an update
    /// queued on that ring now, so that it reaches the kernel after the
    /// operations queued before it, which may name the slot.
    ///
    /// If the driver is busy, as it is when code it runs drops a
    /// [`PolledFd`](crate::PolledFd), or has no room for the update even
    /// after submitting, the slot stays taken until the ring is closed.
    pub(crate) fn release_polled(&self, slot: u32) {
        if let Ok(mut inner) = self.inner.state.try_borrow_mut() {
            let _ = inner.queue_release_polled(slot);
        }
    }

    /// How many completions the last turn of the ring, a [`submit`] or a
    /// [`park`], delivered: a measure of the load on the thread. A thread
    /// that waits on one peer at a time, as a single connection's does, sees
    /// one completion a turn; a loaded one sees a batch.
    ///
    /// [`submit`]: Driver::submit
    /// [`park`]: Driver::park
    #[inline]
    pub fn completions_last_turn(&self) -> usize {
        self.inner.state.borrow().last_turn
    }

    /// The number of slots in the ring's registered file table, which holds
    /// its direct descriptors; see [`Builder::files`].
    #[inline]
    pub fn files(&self) -> u32 {
        self.inner.state.borrow().files
    }

    /// The number of slots in the ring's registered buffer table, or `0` if
    /// no buffer table is registered; see [`Builder::fixed_buffer_slots`].
    #[inline]
    pub fn fixed_buffer_slots(&self) -> u32 {
        self.inner.state.borrow().buffer_slots
    }

    /// Installs the memory region `[base, base + len)` at slot `slot` of the
    /// ring's registered buffer table (`IORING_REGISTER_BUFFERS_UPDATE`),
    /// updating the polled ring in lockstep if one exists.
    ///
    /// # Safety
    ///
    /// `[base, base + len)` must be valid, mapped, readable and writable
    /// memory that stays mapped until `slot` is cleared with
    /// [`Driver::unregister_buffer_region`] (or the driver is dropped) and
    /// every operation submitted against that slot has completed.
    ///
    /// # Errors
    ///
    /// - `EBUSY` if called from code running inside the driver.
    /// - `ENXIO` if the ring has no registered buffer table.
    /// - [`io::ErrorKind::InvalidInput`] if `slot` is out of range, `base` is
    ///   null, or `len` is zero.
    /// - Any error reported by `io_uring_register(2)`. If updating the polled
    ///   ring fails, the main ring's slot is cleared before returning the
    ///   error.
    pub unsafe fn register_buffer_region(
        &self,
        slot: u16,
        base: *mut u8,
        len: usize,
    ) -> io::Result<()> {
        let inner = self
            .inner
            .state
            .try_borrow_mut()
            .map_err(|_| io::Error::from_raw_os_error(libc::EBUSY))?;
        if !inner.buffers {
            return Err(io::Error::from_raw_os_error(libc::ENXIO));
        }
        if u32::from(slot) >= inner.buffer_slots || base.is_null() || len == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid fixed-buffer slot or empty/null region",
            ));
        }
        let iovec = libc::iovec {
            iov_base: base.cast(),
            iov_len: len,
        };
        // SAFETY: the caller guarantees `[base, base + len)` is valid mapped
        // memory for the lifetime of the registration.
        unsafe { update_buffer_slot(&inner.ring, slot, &iovec) }?;
        if let Some(polled) = &inner.polled {
            // SAFETY: as above.
            if let Err(err) = unsafe { update_buffer_slot(&polled.ring, slot, &iovec) } {
                let empty = libc::iovec {
                    iov_base: ptr::null_mut(),
                    iov_len: 0,
                };
                // SAFETY: clearing a slot takes no user buffer memory.
                let _ = unsafe { update_buffer_slot(&inner.ring, slot, &empty) };
                return Err(err);
            }
        }
        Ok(())
    }

    /// Clears slot `slot` of the ring's registered buffer table
    /// (`IORING_REGISTER_BUFFERS_UPDATE` with an empty iovec), updating the
    /// polled ring in lockstep if one exists.
    ///
    /// Clearing a slot prevents future operations from using it and drops the
    /// ring's pinned reference to the region once any in-flight operations
    /// referencing it have completed.
    ///
    /// # Errors
    ///
    /// - `EBUSY` if called from code running inside the driver.
    /// - `ENXIO` if the ring has no registered buffer table.
    /// - [`io::ErrorKind::InvalidInput`] if `slot` is out of range.
    /// - Any error reported by `io_uring_register(2)`.
    pub fn unregister_buffer_region(&self, slot: u16) -> io::Result<()> {
        let inner = self
            .inner
            .state
            .try_borrow_mut()
            .map_err(|_| io::Error::from_raw_os_error(libc::EBUSY))?;
        if !inner.buffers {
            return Err(io::Error::from_raw_os_error(libc::ENXIO));
        }
        if u32::from(slot) >= inner.buffer_slots {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "fixed-buffer slot out of range",
            ));
        }
        let empty = libc::iovec {
            iov_base: ptr::null_mut(),
            iov_len: 0,
        };
        // SAFETY: clearing a slot passes a zeroed iovec and takes no memory.
        unsafe { update_buffer_slot(&inner.ring, slot, &empty) }?;
        if let Some(polled) = &inner.polled {
            // SAFETY: as above.
            unsafe { update_buffer_slot(&polled.ring, slot, &empty) }?;
        }
        Ok(())
    }

    /// Clones the registered buffer table of `source` onto this ring
    /// (`IORING_REGISTER_CLONE_BUFFERS`, Linux 6.12), sharing the pinned
    /// buffer references with this ring (and its polled ring, if present).
    ///
    /// Note that cloning snapshots the source table's entries at the time of
    /// the call; subsequent [`register_buffer_region`](Self::register_buffer_region)
    /// updates on `source` are not automatically reflected on this ring.
    ///
    /// # Errors
    ///
    /// - `EINVAL` if `source` names this driver's own ring.
    /// - `EBUSY` if called from code running inside the driver or if this
    ///   ring already has registered buffers.
    /// - `EBADF` if `source` has already closed.
    /// - [`io::ErrorKind::Unsupported`] if the kernel does not support
    ///   `IORING_REGISTER_CLONE_BUFFERS`.
    /// - Any other error reported by duplicating `source`'s descriptor or by
    ///   `io_uring_register(2)`.
    pub fn clone_buffers_from(&self, source: &RemoteRing) -> io::Result<()> {
        if source.id() == self.inner.id {
            return Err(io::Error::from_raw_os_error(libc::EINVAL));
        }
        let mut inner = self
            .inner
            .state
            .try_borrow_mut()
            .map_err(|_| io::Error::from_raw_os_error(libc::EBUSY))?;
        let (src_fd, slots) = source.duplicate_for_clone()?;
        clone_buffers_fd(src_fd.as_raw_fd(), &inner.ring)?;
        if let Some(polled) = &inner.polled
            && let Err(err) = clone_buffers_fd(src_fd.as_raw_fd(), &polled.ring)
        {
            // SAFETY: unregistering takes no memory.
            let _ = unsafe {
                inner
                    .ring
                    .register(sys::IORING_UNREGISTER_BUFFERS, ptr::null_mut(), 0)
            };
            return Err(err);
        }
        inner.buffers = true;
        inner.buffer_slots = slots;
        inner.remote.set_buffer_slots(slots);
        Ok(())
    }

    /// Replaces or clears the ring's transparent fixed-buffer resolver hook;
    /// see [`Builder::fixed_buf_resolver`].
    ///
    /// # Safety
    ///
    /// If `resolver` is `Some`, it must satisfy the safety contract of
    /// [`Builder::fixed_buf_resolver`].
    ///
    /// # Errors
    ///
    /// `EBUSY` if called from code running inside the driver.
    pub unsafe fn set_fixed_buf_resolver(
        &self,
        resolver: Option<FixedBufResolver>,
    ) -> io::Result<()> {
        let mut inner = self
            .inner
            .state
            .try_borrow_mut()
            .map_err(|_| io::Error::from_raw_os_error(libc::EBUSY))?;
        inner.fixed_resolver = resolver;
        Ok(())
    }

    /// The number of entries in the ring's submission queue; see
    /// [`Builder::entries`]. A chain can have no more.
    #[inline]
    pub fn sq_entries(&self) -> u32 {
        self.inner.state.borrow().ring.sq_entries()
    }

    /// A number that identifies the driver's ring among every ring the
    /// process has had.
    #[inline]
    pub fn id(&self) -> u64 {
        self.inner.id
    }

    /// The driver of this thread with ID `id`, if it still exists.
    pub(crate) fn find(id: u64) -> Option<Driver> {
        DRIVERS
            .try_with(|drivers| {
                let drivers = drivers.try_borrow().ok()?;
                let (_, inner) = drivers.iter().find(|(driver, _)| *driver == id)?;
                inner.upgrade().map(|inner| Driver { inner })
            })
            .ok()
            .flatten()
    }

    /// Makes this driver the thread's current one until the guard is
    /// dropped: the ring on which [`PortableOp`](crate::PortableOp)s first
    /// polled on this thread queue their operations. A runtime enters its
    /// driver while it runs. Guards nest: dropping one makes current again
    /// the driver that was before it.
    pub fn enter(&self) -> Entered {
        let entered = Rc::into_raw(Rc::clone(&self.inner));
        let previous = CURRENT.with(|current| current.replace(entered));
        Entered { previous }
    }

    /// The thread's current driver, if it has one; see [`Driver::enter`].
    #[inline]
    pub fn current() -> Option<Driver> {
        let current = CURRENT.try_with(Cell::get).ok()?;
        if current.is_null() {
            return None;
        }
        // SAFETY: it is the thread's current driver.
        Some(unsafe { Driver::from_current(current) })
    }

    /// The driver with ID `id`, if it is on this thread: the current one, as
    /// it nearly always is for an operation queued on it, which takes one
    /// comparison to find, or another of the thread's.
    #[inline]
    pub(crate) fn home(id: u64) -> Option<Driver> {
        if let Ok(current) = CURRENT.try_with(Cell::get)
            && !current.is_null()
            // SAFETY: the thread holds a strong reference to its current
            // driver, so the pointer names a live shared part.
            && unsafe { (*current).id } == id
        {
            // SAFETY: it is the thread's current driver.
            return Some(unsafe { Driver::from_current(current) });
        }
        Driver::find(id)
    }

    /// A new handle to the thread's current driver, whose shared part
    /// `current` names.
    ///
    /// # Safety
    ///
    /// `current` must be what `CURRENT` holds, and not null.
    #[inline]
    unsafe fn from_current(current: *const Shared) -> Driver {
        // SAFETY: the thread holds a strong reference to its current driver,
        // so the pointer names a live shared part, as `Rc::into_raw` gave
        // it; the count raised is the new handle's.
        unsafe { Rc::increment_strong_count(current) };
        // SAFETY: as above.
        let inner = unsafe { Rc::from_raw(current) };
        Driver { inner }
    }

    /// Closes `fd`, a plain descriptor, with a request queued now: the kernel
    /// takes every operation queued before it, which may name the
    /// descriptor, before the number is free for another file. Dropping the
    /// descriptor instead closes it at once, and an operation still queued
    /// then reaches the kernel naming no file, or whichever file took the
    /// number meanwhile. What other threads have asked of the ring, which
    /// may send it an entry naming the descriptor, is taken first, and goes
    /// before the close.
    ///
    /// Nothing reports how the close went, as nothing does for dropping the
    /// descriptor; [`ops::Close`](crate::ops::Close) does. If the driver is
    /// busy, as it is when code it runs closes a descriptor, or has no room
    /// for the request even after submitting, `fd` is closed at once.
    pub fn close_in_order(&self, fd: OwnedFd) {
        if let Ok(mut inner) = self.inner.state.try_borrow_mut() {
            // What taking them leaves to deliver goes at the next turn, which
            // it keeps from waiting.
            let _ = inner.take_remote();
            // Without room for the request, the descriptor is dropped here.
            let _ = inner.queue_close_fd(fd);
        }
    }

    /// Frees slot `slot` of the registered file table, closing the direct
    /// descriptor in it, with a request queued now, so that it reaches the
    /// kernel before anything queued later.
    ///
    /// If the driver is busy, as it is when code it runs drops a direct
    /// descriptor, the slot stays taken until the ring is closed.
    pub(crate) fn close_direct(&self, slot: u32) {
        if let Ok(mut inner) = self.inner.state.try_borrow_mut() {
            // Without room even after submitting, the slot stays taken.
            let _ = inner.queue_close(slot);
        }
    }

    /// A provided-buffer group ID for a new pool.
    pub(crate) fn next_buffer_group(&self) -> u16 {
        let mut inner = self.inner.state.borrow_mut();
        let group = inner.next_group;
        inner.next_group = group.wrapping_add(1);
        group
    }

    /// A handle for resources and completions that must not keep their own
    /// ring alive.
    pub fn downgrade(&self) -> WeakDriver {
        WeakDriver {
            inner: Rc::downgrade(&self.inner),
        }
    }

    /// Registers resources with the ring, or queries or configures it.
    /// Buffers registered or unregistered this way are shared with the
    /// polled ring, if there is one.
    ///
    /// # Errors
    ///
    /// `EBUSY` if called from code running inside the driver, or what the
    /// kernel reports; buffers the polled ring cannot share are unregistered
    /// again, and the error is the sharing's.
    ///
    /// # Safety
    ///
    /// As for [`sys::io_uring_register`].
    pub(crate) unsafe fn register(
        &self,
        opcode: u32,
        arg: *mut c_void,
        nr_args: u32,
    ) -> io::Result<u32> {
        let mut inner = self
            .inner
            .state
            .try_borrow_mut()
            .map_err(|_| io::Error::from_raw_os_error(libc::EBUSY))?;
        // SAFETY: the caller upholds the contract of `io_uring_register`.
        let registered = unsafe { inner.ring.register(opcode, arg, nr_args) }?;
        inner.share_buffers(opcode, nr_args)?;
        Ok(registered)
    }

    /// Takes completions even if the entry failed, then reports the error.
    /// The entry's borrow lasts through the reap, unless there are wakers,
    /// orphans or streams to deliver to outside the driver.
    fn finish_turn<'a>(
        &'a self,
        mut inner: RefMut<'a, Inner>,
        entered: io::Result<()>,
    ) -> io::Result<()> {
        let shared = &*self.inner;
        let before = inner.stats.completions;
        loop {
            inner.reap(&shared.timer)?;
            if inner.has_deliveries() {
                drop(inner);
                self.deliver();
                inner = shared.state.borrow_mut();
            }
            // Completions that did not fit in the queue wait in the kernel,
            // which moves them in when entered again, now that there is room.
            if !inner.overflowed() {
                break;
            }
            inner.enter(0, None, None)?;
        }
        inner.last_turn = usize::try_from(inner.stats.completions - before).unwrap_or(usize::MAX);
        entered
    }

    /// Wakes the wakers, finishes the orphans and hands the streams the
    /// completions that reaping collected for them: code the driver does
    /// not control, which may use the driver, so it runs while the driver
    /// is not borrowed.
    fn deliver(&self) {
        let (mut wakers, mut released, mut deliveries) = {
            let mut inner = self.inner.state.borrow_mut();
            (
                mem::take(&mut inner.wakers),
                mem::take(&mut inner.released),
                mem::take(&mut inner.deliveries),
            )
        };
        for waker in wakers.drain(..) {
            waker.wake();
        }
        for (mut payload, completion) in released.drain(..) {
            payload.deliver(completion);
        }
        for user_data in deliveries.drain(..) {
            self.deliver_stream(user_data);
        }
        let mut inner = self.inner.state.borrow_mut();
        inner.wakers = wakers;
        inner.released = released;
        // Anything abandoned meanwhile waits for the next delivery.
        deliveries.append(&mut inner.deliveries);
        inner.deliveries = deliveries;
    }

    /// Hands an orphaned stream's payload the completions queued for it,
    /// outside the driver, since the payload runs code of its own.
    fn deliver_stream(&self, user_data: u64) {
        loop {
            let taken = self
                .inner
                .state
                .borrow_mut()
                .table
                .take_deliveries(user_data);
            let Some((mut payload, completions, ended)) = taken else {
                return;
            };
            if !hand_over(&mut payload, completions) {
                // The kernel may still write where the payload points.
                mem::forget(payload);
                return;
            }
            if ended {
                return;
            }
            let adopted = self
                .inner
                .state
                .borrow_mut()
                .table
                .adopt(user_data, payload);
            match adopted {
                Ok(true) => {}
                Ok(false) => return,
                Err(payload) => {
                    drop(payload);
                    return;
                }
            }
        }
    }

    /// Queues an operation's entry, followed by a linked timeout if it has
    /// one, returning its `user_data`.
    pub(crate) fn queue<T: Operation>(
        &self,
        operation: &mut T,
        timeout: Option<Duration>,
        waker: &Waker,
    ) -> io::Result<u64> {
        let polled = operation.polled();
        self.inner
            .state
            .borrow_mut()
            .queue_entry(
                operation,
                polled,
                |operation, sqe| operation.prepare(sqe),
                timeout,
                |table, _| table.insert(Some(waker)),
            )
            .map_err(|(err, _)| err)
    }

    /// Queues an operation's entry, followed by a linked timeout if it has
    /// one, with nobody waiting for it: the operation goes into its slot in
    /// the table, which drops its output once the kernel is done. If the
    /// entry cannot be queued, the operation comes back with the error.
    pub(crate) fn detach<T: Operation>(
        &self,
        operation: T,
        timeout: Option<Duration>,
    ) -> Result<(), (io::Error, T)> {
        let polled = operation.polled();
        self.inner
            .state
            .borrow_mut()
            .queue_entry(
                operation,
                polled,
                |operation, sqe| operation.prepare(sqe),
                timeout,
                |table, operation| table.insert_orphan(Payload::operation(operation)),
            )
            .map(|_| ())
    }

    /// Queues the operations of a chain, each linked to the next, for
    /// `waiter`, and records in each its `user_data`, or, if the chain
    /// cannot be queued, the error. Returns true if queued, false if the
    /// members already have their refusal; see [`Link`](crate::Link).
    pub(crate) fn queue_chain(
        &self,
        members: &mut [Option<&mut dyn Member>],
        waiter: Waiter<'_>,
    ) -> bool {
        self.inner.state.borrow_mut().queue_chain(
            members,
            |slot| slot.as_deref_mut().expect("initialized chain member"),
            waiter,
        )
    }

    /// Whether `other` drives the same ring.
    #[inline]
    pub(crate) fn same_ring(&self, other: &Driver) -> bool {
        Rc::ptr_eq(&self.inner, &other.inner)
    }

    /// Queues a multishot request's entry, returning its `user_data`.
    pub(crate) fn queue_stream<T: Multishot>(
        &self,
        request: &mut T,
        waker: &Waker,
    ) -> io::Result<u64> {
        self.inner
            .state
            .borrow_mut()
            .queue_entry(
                request,
                false,
                |request, sqe| request.prepare(sqe),
                None,
                |table, _| table.insert_stream(Some(waker)),
            )
            .map_err(|(err, _)| err)
    }

    /// Queues a request with no waiting task and no cancellation on detach.
    /// Even a failure to queue is delivered outside the borrow of the driver.
    pub(crate) fn detach_stream<T: Multishot<Item = ()>>(&self, request: T) {
        let queued = self.inner.state.borrow_mut().queue_entry(
            request,
            false,
            |request, sqe| request.prepare(sqe),
            None,
            |table, request| table.insert_orphan_stream(Payload::new(Stranded(request))),
        );
        if let Err((err, mut request)) = queued {
            request.item(Completion::from_error(&err));
        }
    }

    /// Takes a stream's next completion, or arranges for `waker` to be woken
    /// when one arrives.
    #[inline]
    pub(crate) fn poll_stream(&self, user_data: u64, waker: &Waker) -> Option<Completion> {
        let polled = self
            .inner
            .state
            .borrow_mut()
            .table
            .poll_stream(user_data, waker);
        // A replaced waker is dropped here, after the driver is released.
        polled.ok()
    }

    /// Takes a stream's next completion if it has arrived, without
    /// arranging for anything to be woken.
    #[inline]
    pub(crate) fn take_stream(&self, user_data: u64) -> Option<Completion> {
        self.inner.state.borrow_mut().table.take_stream(user_data)
    }

    /// Takes over the request of a stream dropped while armed: hands it the
    /// completions the stream had not taken, cancels it, and keeps it until
    /// the kernel is done.
    pub(crate) fn abandon<T: Multishot>(&self, user_data: u64, request: T) {
        let Ok(mut inner) = self.inner.state.try_borrow_mut() else {
            // Dropped by code running inside the driver; see `orphan`.
            mem::forget(request);
            return;
        };
        let Some(abandoned) = inner.table.abandon(user_data) else {
            // The last completion was taken, so the kernel is done with it.
            drop(inner);
            drop(request);
            return;
        };
        if !abandoned.ended {
            inner.cancels.push(user_data);
        }
        drop(inner);
        drop(abandoned.waker);
        let mut payload = Payload::boxed(Stranded(request));
        if !hand_over(&mut payload, abandoned.completions) {
            mem::forget(payload);
            return;
        }
        if abandoned.ended {
            return;
        }
        let mut inner = self.inner.state.borrow_mut();
        match inner.table.adopt(user_data, payload) {
            Ok(true) => inner.deliveries.push(user_data),
            Ok(false) => {}
            Err(payload) => {
                drop(inner);
                drop(payload);
            }
        }
    }

    /// Takes the operation's completion, or arranges for `waker` to be woken
    /// when it arrives.
    #[inline]
    pub(crate) fn poll_completion(&self, user_data: u64, waker: &Waker) -> Option<Completion> {
        let polled = self.inner.state.borrow_mut().table.poll(user_data, waker);
        // A replaced waker is dropped here, after the driver is released.
        polled.ok()
    }

    /// Takes over the operation of an `Op` dropped while in flight, and
    /// cancels it unless `cancel` is false, when it runs to completion. A
    /// polled operation runs to completion in any case: the kernel takes no
    /// cancellation on the polled ring, and the device finishes the
    /// operation regardless.
    pub(crate) fn orphan<T: Operation>(&self, user_data: u64, operation: T, cancel: bool) {
        let Ok(mut inner) = self.inner.state.try_borrow_mut() else {
            // Dropped by code running inside the driver, such as a waker's
            // destructor. The kernel may still use the operation's memory, so
            // it cannot be freed; leaking it is safe.
            mem::forget(operation);
            return;
        };
        match inner.table.take_completed(user_data) {
            Some(completion) => {
                drop(inner);
                drop(operation.complete(completion));
            }
            None => {
                let cancel = cancel && !operation.polled();
                let waker = inner.table.orphan(user_data, Payload::operation(operation));
                if cancel {
                    inner.cancels.push(user_data);
                }
                drop(inner);
                drop(waker);
            }
        }
    }
}

/// Who waits for the operations of a chain as they are queued.
pub(crate) enum Waiter<'a> {
    /// The task with this waker, which each operation's completion wakes.
    Task(&'a Waker),
    /// Nobody: each operation goes into its slot as it is queued, and
    /// finishes there, as a detached one does.
    Nobody,
}

/// Hands a payload its completions, in order. Returns `false` if it panicked,
/// in which case the payload must not be freed: the kernel may still use
/// memory it owns.
fn hand_over(payload: &mut Payload, mut completions: StreamQueue) -> bool {
    panic::catch_unwind(AssertUnwindSafe(|| {
        while let Some(completion) = completions.pop_front() {
            payload.deliver(completion);
        }
    }))
    .is_ok()
}

impl Inner {
    /// Queues an entry that `prepare` fills in for `carried`, followed by a
    /// linked timeout if `timeout` is set, in the table slot `occupy` takes,
    /// given `carried` to keep there, and returns the entry's `user_data`.
    /// If the entry cannot be queued, `carried` comes back with the error.
    ///
    /// The linked timeout posts no completion when it is cancelled because
    /// the entry completed first (`IOSQE_CQE_SKIP_SUCCESS`), and any it does
    /// post is ignored: the entry's own completion tells whether it timed
    /// out.
    ///
    /// A `polled` entry goes on the polled ring, created if the driver has
    /// none yet, where the kernel takes no linked timeout: such an entry
    /// with a timeout is refused with `EOPNOTSUPP`.
    fn queue_entry<C>(
        &mut self,
        mut carried: C,
        polled: bool,
        prepare: impl FnOnce(&mut C, &mut sys::io_uring_sqe),
        timeout: Option<Duration>,
        occupy: impl FnOnce(&mut Table<Payload>, C) -> u64,
    ) -> Result<u64, (io::Error, C)> {
        // An entry and its linked timeout reach the kernel together.
        let needed = if timeout.is_some() { 2 } else { 1 };
        if polled {
            if timeout.is_some() {
                return Err((io::Error::from_raw_os_error(libc::EOPNOTSUPP), carried));
            }
            if let Err(err) = self.polled_ring() {
                return Err((err, carried));
            }
        }
        if self.ring_of(polled).sq_space() < needed
            && let Err(err) = self.submit_queued(needed, polled)
        {
            return Err((err, carried));
        }
        let Inner {
            id,
            ring,
            polled: polled_ring,
            fixed_resolver,
            table,
            stats,
            ..
        } = self;
        let id = *id;
        let fixed_resolver = *fixed_resolver;
        let mut unpolled = 0;
        let (ring, pending) = match polled_ring.as_mut() {
            Some(polled_ring) if polled => (&mut polled_ring.ring, &mut polled_ring.pending),
            _ => (ring, &mut unpolled),
        };
        let Some(sqe) = ring.next_sqe() else {
            return Err((io::Error::from_raw_os_error(libc::EBUSY), carried));
        };
        // Counted before it is prepared: an entry whose preparation panics
        // reaches the kernel as a no-op, which posts a completion too.
        *pending += 1;
        let mut entry = Entry {
            sqe,
            prepared: false,
        };
        prepare(&mut carried, entry.sqe);
        debug_assert_eq!(entry.sqe.flags & FORBIDDEN_SQE_FLAGS, 0);
        entry.sqe.flags &= !FORBIDDEN_SQE_FLAGS;
        promote_fixed_sqe(id, fixed_resolver, entry.sqe);
        if timeout.is_some() {
            entry.sqe.flags |= sys::IOSQE_IO_LINK;
        }
        let opcode = entry.sqe.opcode;
        let user_data = occupy(table, carried);
        entry.sqe.user_data = user_data;
        entry.prepared = true;
        drop(entry);
        if let Some(timeout) = timeout {
            // The room was made above, and nothing has taken it since.
            let link = ring
                .next_link_timeout(timespec(timeout))
                .expect("no room for a linked timeout");
            link.flags = sys::IOSQE_CQE_SKIP_SUCCESS;
            link.user_data = IGNORED;
        }
        ring.note_queued(opcode);
        stats.operations += 1;
        stats.polled += u64::from(polled);
        Ok(user_data)
    }

    /// The ring entries go on: the polled ring if `polled`, which must exist
    /// by then, and the main ring otherwise.
    #[inline]
    fn ring_of(&mut self, polled: bool) -> &mut Ring {
        match &mut self.polled {
            Some(polled_ring) if polled => &mut polled_ring.ring,
            _ => &mut self.ring,
        }
    }

    /// The polled ring, created if the driver has none yet; see
    /// [`Driver::enable_polling`].
    fn polled_ring(&mut self) -> io::Result<&mut Polled> {
        if self.polled.is_none() {
            let polled = Polled::new(
                &self.ring,
                self.entries,
                self.cq_entries,
                self.files,
                self.buffers,
            )?;
            self.polled = Some(polled);
        }
        Ok(self.polled.as_mut().expect("made above"))
    }

    /// Queues, on the polled ring, the update that empties slot `slot` of
    /// its file table; see [`Driver::release_polled`]. The entry's
    /// completion, which nothing waits for, is counted as every polled
    /// entry's is.
    fn queue_release_polled(&mut self, slot: u32) -> io::Result<()> {
        if self.polled.is_none() {
            return Err(io::Error::from_raw_os_error(libc::ENXIO));
        }
        if self.ring_of(true).sq_space() == 0 {
            self.submit_queued(1, true)?;
        }
        let polled = self.polled.as_mut().expect("checked above");
        let sqe = polled
            .ring
            .next_sqe()
            .ok_or_else(|| io::Error::from_raw_os_error(libc::EBUSY))?;
        polled.pending += 1;
        sqe.opcode = sys::IORING_OP_FILES_UPDATE;
        // The kernel reads the descriptor to install as it takes the entry,
        // from memory that lives as long as the program.
        sqe.addr = ptr::from_ref(&NO_FILE).expose_provenance() as u64;
        sqe.len = 1;
        sqe.off = u64::from(slot);
        sqe.user_data = IGNORED;
        Ok(())
    }

    /// Whether the polled ring has operations in flight, whose completions
    /// only polling finds.
    #[inline]
    fn polling(&self) -> bool {
        self.polled
            .as_ref()
            .is_some_and(|polled| polled.pending > 0)
    }

    /// Whether the polled ring has posted completions that have not been
    /// reaped.
    #[inline]
    fn polled_cq_ready(&self) -> bool {
        self.polled
            .as_ref()
            .is_some_and(|polled| polled.ring.cq_ready())
    }

    /// Whether either ring has completions that did not fit in its queue
    /// waiting in the kernel.
    #[inline]
    fn overflowed(&self) -> bool {
        let overflow = |ring: &Ring| ring.sq_flags() & sys::IORING_SQ_CQ_OVERFLOW != 0;
        overflow(&self.ring)
            || self
                .polled
                .as_ref()
                .is_some_and(|polled| overflow(&polled.ring))
    }

    /// Keeps the polled ring's registered buffers the main ring's, after a
    /// registration with `opcode` on the main ring: buffers registered are
    /// shared with it, and buffers unregistered are unregistered there too.
    /// Buffers the polled ring cannot share are unregistered from the main
    /// ring again, with the sharing's error.
    fn share_buffers(&mut self, opcode: u32, nr_args: u32) -> io::Result<()> {
        match opcode {
            sys::IORING_REGISTER_BUFFERS | sys::IORING_REGISTER_BUFFERS2 => {
                let slots = if opcode == sys::IORING_REGISTER_BUFFERS {
                    nr_args
                } else {
                    self.buffer_slots
                };
                self.buffers = true;
                self.buffer_slots = slots;
                self.remote.set_buffer_slots(slots);
                if let Some(polled) = &self.polled
                    && let Err(err) = clone_buffers(&self.ring, &polled.ring)
                {
                    self.buffers = false;
                    self.buffer_slots = 0;
                    self.remote.set_buffer_slots(0);
                    // SAFETY: unregistering takes no memory.
                    let _ = unsafe {
                        self.ring
                            .register(sys::IORING_UNREGISTER_BUFFERS, ptr::null_mut(), 0)
                    };
                    return Err(err);
                }
            }
            sys::IORING_UNREGISTER_BUFFERS => {
                self.buffers = false;
                self.buffer_slots = 0;
                self.remote.set_buffer_slots(0);
                if let Some(polled) = &self.polled {
                    // SAFETY: unregistering takes no memory.
                    let _ = unsafe {
                        polled
                            .ring
                            .register(sys::IORING_UNREGISTER_BUFFERS, ptr::null_mut(), 0)
                    };
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Queues a chain's operations, each followed by its linked timeout if
    /// it has one, and each but the last linked to what follows; see
    /// [`Driver::queue_chain`].
    ///
    /// The kernel links only entries submitted together, so the chain gets
    /// room for all of its entries before any is queued. Every entry is
    /// prepared, and every wake taken, before any reaches the queue, so
    /// that a panic in an operation's `prepare`, or a waker's `clone`,
    /// leaves nothing queued that points to memory the panic frees.
    fn queue_chain<M>(
        &mut self,
        members: &mut [M],
        member: impl Fn(&mut M) -> &mut dyn Member,
        waiter: Waiter<'_>,
    ) -> bool {
        // The kernel links nothing to a polled operation's entry: the
        // polled ring takes no timeout, and a chain cannot span rings.
        if members.iter_mut().any(|m| member(m).polled()) {
            let err = io::Error::from_raw_os_error(libc::EOPNOTSUPP);
            for m in members {
                member(m).refused(&err);
            }
            return false;
        }
        let needed = members
            .iter_mut()
            .map(|m| if member(m).timeout().is_some() { 2 } else { 1 })
            .sum();
        if self.ring.sq_space() < needed
            && let Err(err) = self.submit_queued(needed, false)
        {
            for m in members {
                member(m).refused(&err);
            }
            return false;
        }
        let id = self.id;
        let fixed_resolver = self.fixed_resolver;
        let mut entries: Staged<_, 4> = members
            .iter_mut()
            .map(|m| {
                let mut sqe = sys::io_uring_sqe::default();
                member(m).prepare(&mut sqe);
                debug_assert_eq!(sqe.flags & FORBIDDEN_SQE_FLAGS, 0);
                sqe.flags &= !FORBIDDEN_SQE_FLAGS;
                promote_fixed_sqe(id, fixed_resolver, &mut sqe);
                (sqe, None)
            })
            .collect();
        let entries = entries.slots();
        if let Waiter::Task(waker) = waiter {
            for (_, wake) in entries.iter_mut().flatten() {
                *wake = Some(self.table.wake_of(waker));
            }
        }
        let last = members.len() - 1;
        for (index, (m, prepared)) in members.iter_mut().zip(entries).enumerate() {
            let (entry, wake) = prepared.take().expect("prepared chain entry");
            let member = member(m);
            let timeout = member.timeout();
            // The room was made above, and nothing has taken it since.
            let sqe = self.ring.next_sqe().expect("no room for a linked entry");
            let opcode = entry.opcode;
            *sqe = entry;
            if timeout.is_some() || index < last {
                sqe.flags |= sys::IOSQE_IO_LINK;
            }
            let user_data = match wake {
                Some(wake) => self.table.insert_wake(wake),
                None => self.table.insert_orphan(member.detached(index == 0)),
            };
            sqe.user_data = user_data;
            if let Some(timeout) = timeout {
                let link = self
                    .ring
                    .next_link_timeout(timespec(timeout))
                    .expect("no room for a linked timeout");
                // A timeout in the middle of a chain carries the link on.
                link.flags = sys::IOSQE_CQE_SKIP_SUCCESS;
                if index < last {
                    link.flags |= sys::IOSQE_IO_LINK;
                }
                link.user_data = IGNORED;
            }
            if matches!(waiter, Waiter::Task(_)) {
                member.queued(user_data, index == 0);
            }
            self.ring.note_queued(opcode);
            self.stats.operations += 1;
        }
        true
    }

    /// Queues cancellations for dropped operations, then enters the kernel:
    /// the main ring, unless there is nothing to submit, no completion work
    /// pending and no need to wait; and the polled ring, if it has
    /// operations in flight, whose completions only polling finds.
    ///
    /// A turn that waits with polled operations in flight waits by polling,
    /// without blocking on the main ring; see [`Inner::poll_for`].
    fn enter(
        &mut self,
        min_complete: u32,
        timeout: Option<Duration>,
        park: Option<&Park<'_>>,
    ) -> io::Result<()> {
        // What other threads asked of the ring: closing descriptors sent
        // here that they dropped unclaimed, and taking back portable
        // operations, which can add cancellations.
        self.take_remote()?;
        // An operation taken back may have completed already, and what it
        // leaves to deliver waits for no completion: a turn that would wait
        // for one delivers it instead, as it ends.
        let min_complete = if self.has_deliveries() {
            0
        } else {
            min_complete
        };
        self.queue_cancels()?;
        if !self.polling() {
            return self.enter_main(min_complete, timeout);
        }
        // The main ring is entered for what it has to submit or run, without
        // waiting; the polled ring submits what it has and makes one pass.
        self.enter_main(0, None)?;
        self.enter_polled(0)?;
        if min_complete == 0 || self.has_completions(park) {
            return Ok(());
        }
        self.poll_for(timeout, park)
    }

    /// Waits, with polled operations in flight, for a completion on either
    /// ring, an unpark or `timeout`, by polling.
    ///
    /// When nothing but a polled operation can complete, every operation in
    /// flight being one, the wake timer not armed and there being no
    /// timeout, the polled ring is entered to wait for a completion, which
    /// polls the devices inside the kernel until one comes, the scheduler
    /// wants the CPU or a signal arrives: one entry into the kernel however
    /// long the device takes. An unpark that arrives meanwhile waits until
    /// then. Otherwise the polled ring makes a pass at a time, an entry
    /// into the kernel each, and between passes the main ring is looked at
    /// without entering it: for completion work the kernel has pending
    /// (`IORING_SQ_TASKRUN`), which a timer's firing or an unparker's write
    /// leaves, for completions posted, and for the unparkers' flag.
    fn poll_for(&mut self, timeout: Option<Duration>, park: Option<&Park<'_>>) -> io::Result<()> {
        let polled_pending = self.polled.as_ref().map_or(0, |polled| polled.pending);
        let only_polled = timeout.is_none()
            && park.is_some_and(|park| !park.timer_armed)
            && self.table.in_flight() == polled_pending as usize;
        if only_polled {
            self.enter_polled(1)?;
        } else {
            let deadline = timeout.map(|timeout| Instant::now() + timeout);
            loop {
                self.enter_polled(0)?;
                if self.has_completions(park)
                    || deadline.is_some_and(|deadline| Instant::now() >= deadline)
                {
                    break;
                }
            }
        }
        // Completion work the main ring has pending runs as it is entered.
        let pending = sys::IORING_SQ_TASKRUN | sys::IORING_SQ_CQ_OVERFLOW;
        if self.ring.sq_flags() & pending != 0 {
            self.enter_main(0, None)?;
        }
        Ok(())
    }

    /// A nonblocking turn needs neither an entry nor a reap if nothing
    /// needs submitting or delivering. An unpark alone is for the next
    /// park to consume. A polled ring takes the full path: it may need a
    /// kernel entry to produce a completion, even when none is posted.
    #[inline]
    fn submit_is_idle(&self) -> bool {
        self.ring.queued() == 0
            && self.polled.is_none()
            && self.cancels.is_empty()
            && !self.remote.is_pending()
            && !self.has_deliveries()
            && !self.has_completions(None)
    }

    /// Whether a turn that waits has something to deliver: completions
    /// posted on either ring, completion work pending on the main ring, or
    /// an unpark, if the turn `park`s.
    #[inline]
    fn has_completions(&self, park: Option<&Park<'_>>) -> bool {
        let pending = sys::IORING_SQ_TASKRUN | sys::IORING_SQ_CQ_OVERFLOW;
        self.polled_cq_ready()
            || self.ring.cq_ready()
            || self.ring.sq_flags() & pending != 0
            || park.is_some_and(|park| park.notify.is_notified())
    }

    /// Enters the main ring, unless there is nothing to submit, no
    /// completion work pending and no need to wait.
    fn enter_main(&mut self, min_complete: u32, timeout: Option<Duration>) -> io::Result<()> {
        let pending = sys::IORING_SQ_TASKRUN | sys::IORING_SQ_CQ_OVERFLOW;
        if min_complete == 0 && self.ring.queued() == 0 && self.ring.sq_flags() & pending == 0 {
            return Ok(());
        }
        let timeout = timeout.map(timespec);
        // SAFETY: every queued entry was prepared by an `Operation`, whose
        // contract keeps the memory it points to valid while the operation
        // exists, and the table keeps the operation until its completion; or
        // it is an internal cancellation or no-op, which points to no memory;
        // or a linked timeout, whose duration the kernel copies as it
        // consumes the entry and the ring keeps until then; or an alarm's
        // timeout, whose deadline the kernel copies likewise, from memory
        // the driver keeps.
        let entered = unsafe { self.ring.enter(min_complete, timeout.as_ref()) };
        match entered {
            Ok(_) => Ok(()),
            // Timed out, interrupted by a signal, or completions held back
            // until the queue has room: the caller delivers what is ready.
            Err(err)
                if matches!(
                    err.raw_os_error(),
                    Some(libc::ETIME | libc::EINTR | libc::EBUSY)
                ) =>
            {
                Ok(())
            }
            Err(err) => Err(err),
        }
    }

    /// Enters the polled ring, if there is one: submits what is queued on
    /// it, and polls its devices, once if `min_complete` is 0 and until
    /// that many completions otherwise; see [`Ring::enter`].
    fn enter_polled(&mut self, min_complete: u32) -> io::Result<()> {
        let Some(polled) = &mut self.polled else {
            return Ok(());
        };
        // SAFETY: every queued entry was prepared by an `Operation`, as in
        // `Inner::enter_main`, or is a no-op; the ring has no timeouts.
        let entered = unsafe { polled.ring.enter(min_complete, None) };
        match entered {
            Ok(_) => Ok(()),
            // Interrupted by a signal, or completions held back until the
            // queue has room: the caller delivers what is ready.
            Err(err) if matches!(err.raw_os_error(), Some(libc::EINTR | libc::EBUSY)) => Ok(()),
            Err(err) => Err(err),
        }
    }

    /// Submits the queued entries of the main ring, or of the polled ring if
    /// `polled`, without waiting, to make room for `needed` more in its
    /// submission queue.
    fn submit_queued(&mut self, needed: u32, polled: bool) -> io::Result<()> {
        let ring = self.ring_of(polled);
        // SAFETY: as in `Inner::enter_main`.
        let entered = unsafe { ring.enter(0, None) };
        if let Err(err) = entered
            && !matches!(err.raw_os_error(), Some(libc::EINTR | libc::EBUSY))
        {
            return Err(err);
        }
        if ring.sq_space() < needed {
            return Err(io::Error::from_raw_os_error(libc::EBUSY));
        }
        Ok(())
    }

    fn queue_cancels(&mut self) -> io::Result<()> {
        while let Some(&user_data) = self.cancels.last() {
            let Some(sqe) = self.ring.next_sqe() else {
                self.submit_queued(1, false)?;
                continue;
            };
            sqe.opcode = sys::IORING_OP_ASYNC_CANCEL;
            sqe.addr = user_data;
            sqe.flags = sys::IOSQE_CQE_SKIP_SUCCESS;
            sqe.user_data = IGNORED;
            self.cancels.pop();
        }
        Ok(())
    }

    /// Arm, move in either direction, or remove one alarm. Each unsubmitted
    /// arm or update for the same alarm reads its latest timespec.
    fn queue_timeout(
        &mut self,
        tag: u64,
        armed: bool,
        deadline: Option<Duration>,
    ) -> io::Result<()> {
        let sqe = loop {
            match self.ring.next_sqe() {
                Some(sqe) => break sqe,
                None => self.submit_queued(1, false)?,
            }
        };
        if armed {
            sqe.opcode = sys::IORING_OP_TIMEOUT_REMOVE;
            sqe.addr = tag;
            sqe.flags = sys::IOSQE_CQE_SKIP_SUCCESS;
            sqe.user_data = IGNORED;
        }
        let Some(deadline) = deadline else {
            return Ok(());
        };
        let at = &mut self.timer_at[usize::from(tag != TIMER)];
        *at = timespec(deadline);
        let at = ptr::from_ref(at).expose_provenance() as u64;
        if armed {
            sqe.off = at;
            sqe.op_flags = sys::IORING_TIMEOUT_UPDATE | sys::IORING_TIMEOUT_ABS;
        } else {
            sqe.opcode = sys::IORING_OP_TIMEOUT;
            sqe.addr = at;
            sqe.len = 1;
            sqe.op_flags = sys::IORING_TIMEOUT_ABS;
            sqe.user_data = tag;
        }
        Ok(())
    }

    fn set_wheel(&mut self, wheel: &WheelTimer, deadline: Option<Duration>) -> io::Result<()> {
        let previous = wheel.armed.get();
        if previous == deadline {
            return Ok(());
        }
        let tag = wheel.tag.get().max(1);
        self.queue_timeout(u64::from(tag), previous.is_some(), deadline)?;
        // A cancel and the CQE it causes can both race an immediate rearm.
        wheel.tag.set(if deadline.is_none() {
            tag.wrapping_add(1).max(1)
        } else {
            tag
        });
        wheel.armed.set(deadline);
        Ok(())
    }

    /// Queues the multishot poll on `eventfd`, the unparkers', unless it is
    /// in flight. The eventfd is never read: each write completes the poll
    /// once, and a poll armed while the eventfd is readable completes at
    /// once.
    fn arm_wake(&mut self, eventfd: RawFd) -> io::Result<()> {
        if self.wake_armed {
            return Ok(());
        }
        if self.ring.sq_space() == 0 {
            self.submit_queued(1, false)?;
        }
        let sqe = self
            .ring
            .next_sqe()
            .ok_or_else(|| io::Error::from_raw_os_error(libc::EBUSY))?;
        sqe.opcode = sys::IORING_OP_POLL_ADD;
        sqe.fd = eventfd;
        sqe.op_flags = libc::POLLIN as u32;
        sqe.len = sys::IORING_POLL_ADD_MULTI;
        sqe.user_data = WAKE;
        self.wake_armed = true;
        Ok(())
    }

    /// Queues a close of the direct descriptor in `slot`, which frees the
    /// slot.
    fn queue_close(&mut self, slot: u32) -> io::Result<()> {
        if self.ring.sq_space() == 0 {
            self.submit_queued(1, false)?;
        }
        let sqe = self
            .ring
            .next_sqe()
            .ok_or_else(|| io::Error::from_raw_os_error(libc::EBUSY))?;
        sqe.opcode = sys::IORING_OP_CLOSE;
        // Slots count from 1 here; 0 would mean a plain descriptor.
        sqe.file_index = slot + 1;
        sqe.flags = sys::IOSQE_CQE_SKIP_SUCCESS;
        sqe.user_data = IGNORED;
        Ok(())
    }

    /// Queues a close of the plain descriptor `fd`; see
    /// [`Driver::close_in_order`]. Hands it back if there is no room.
    fn queue_close_fd(&mut self, fd: OwnedFd) -> Result<(), OwnedFd> {
        if self.ring.sq_space() == 0 && self.submit_queued(1, false).is_err() {
            return Err(fd);
        }
        let Some(sqe) = self.ring.next_sqe() else {
            return Err(fd);
        };
        sqe.opcode = sys::IORING_OP_CLOSE;
        // From here the kernel closes the descriptor.
        sqe.fd = fd.into_raw_fd();
        sqe.flags = sys::IOSQE_CQE_SKIP_SUCCESS;
        sqe.user_data = IGNORED;
        Ok(())
    }

    /// Takes what other threads asked of the ring since its last turn:
    /// closes of direct descriptors sent here and dropped there, requests
    /// for its portable operations and descriptors, and the entries of
    /// operations they send it.
    #[inline]
    fn take_remote(&mut self) -> io::Result<()> {
        // A plain load on every turn of the ring, which almost always finds
        // nothing.
        if !self.remote.is_pending() {
            return Ok(());
        }
        self.take_pending()
    }

    /// Takes and does what other threads asked, as
    /// [`take_remote`](Inner::take_remote) found them to have, into the
    /// vectors kept from the last time, which keep their room.
    #[cold]
    fn take_pending(&mut self) -> io::Result<()> {
        let mut closes = mem::take(&mut self.taken_closes);
        let mut requests = mem::take(&mut self.taken_requests);
        self.remote.take(&mut closes, &mut requests);
        for request in requests.drain(..) {
            self.handle(request);
        }
        let mut queued = Ok(());
        for slot in closes.drain(..) {
            // Without room even after submitting, the rest stay taken.
            if queued.is_ok() {
                queued = self.queue_close(slot);
            }
        }
        self.taken_closes = closes;
        self.taken_requests = requests;
        queued
    }

    /// Does what another thread asked for a portable operation of the
    /// ring's, whose future left this thread, or for a descriptor whose
    /// operations ran here, or queues the entry it sent; see [`Request`].
    /// What runs code of its own, a payload finishing or a waker, waits
    /// until the driver is released.
    fn handle(&mut self, request: Request) {
        match request {
            Request::Adopt {
                user_data,
                payload,
                cancel,
            } => {
                let payload = Payload::sent(payload);
                if let Some(completion) = self.table.take_completed(user_data) {
                    self.released.push((payload, completion));
                } else if self.table.is_waiting(user_data) {
                    // The waker of whoever polled the operation here last,
                    // which no longer waits for it: woken for nothing.
                    self.wakers.extend(self.table.orphan(user_data, payload));
                    if cancel {
                        self.cancels.push(user_data);
                    }
                } else {
                    // Only the future of the operation in the slot hands it
                    // over, once, so this cannot happen. The kernel may
                    // still use the payload, which leaking keeps safe.
                    debug_assert!(false, "adopted an operation that is not in flight");
                    mem::forget(payload);
                }
            }
            Request::Cancel { user_data } => {
                // Gone already if it has completed, as is the slot.
                if self.table.is_orphaned(user_data) {
                    self.cancels.push(user_data);
                }
            }
            Request::Close(fd) => {
                // Without room for the entry, even once what is queued is
                // submitted, the descriptor closes at once.
                let _ = self.queue_close_fd(fd);
            }
            Request::Submit {
                sqe,
                polled,
                timeout,
                ticket,
            } => self.queue_sent(sqe, polled, timeout, &ticket),
        }
    }

    /// Queues `sqe`, the entry of an operation another thread prepared, as
    /// an orphan whose completion goes to `ticket`: its future, which keeps
    /// the operation, takes the completion there. A future that went before
    /// the entry was queued has it cancelled at once, as dropping an `Op`
    /// whose entry is queued does; one refused, for want of room, completes
    /// with the error once the driver is released.
    fn queue_sent(
        &mut self,
        sqe: sys::io_uring_sqe,
        polled: bool,
        timeout: Option<Duration>,
        ticket: &Arc<Ticket>,
    ) {
        let mut refused = None;
        let queued = ticket.queue(|| {
            self.queue_entry(
                Relayed(Arc::clone(ticket)),
                polled,
                |_, entry| *entry = sqe,
                timeout,
                |table, relayed| table.insert_orphan(Payload::small(relayed)),
            )
            .map_err(|(err, relayed)| {
                refused = Some(relayed);
                err
            })
        });
        match queued {
            // The kernel takes no cancellation on the polled ring.
            Ok((user_data, cancel)) => {
                if cancel && !polled {
                    self.cancels.push(user_data);
                }
            }
            Err(err) => {
                if let Some(relayed) = refused {
                    let completion = Completion::from_error(&err);
                    self.released.push((Payload::small(relayed), completion));
                }
            }
        }
    }

    /// Queues a cancellation of every request in flight.
    fn queue_cancel_all(&mut self) -> io::Result<()> {
        self.cancels.clear();
        if self.ring.sq_space() == 0 {
            self.submit_queued(1, false)?;
        }
        let sqe = self
            .ring
            .next_sqe()
            .ok_or_else(|| io::Error::from_raw_os_error(libc::EBUSY))?;
        sqe.opcode = sys::IORING_OP_ASYNC_CANCEL;
        sqe.op_flags = sys::IORING_ASYNC_CANCEL_ANY;
        sqe.flags = sys::IOSQE_CQE_SKIP_SUCCESS;
        sqe.user_data = IGNORED;
        Ok(())
    }

    /// Cancels everything in flight on the main ring, and waits, until the
    /// shutdown timeout, for the kernel to finish with it and with the
    /// polled ring's operations, which their devices finish, finishing each
    /// orphaned operation as its completion arrives.
    fn drain(&mut self) {
        let deadline = Instant::now() + self.shutdown_timeout;
        if self.queue_cancel_all().is_err() {
            return;
        }
        // Wakers that a reap which panicked part way left behind: their
        // operations completed, and nobody waits for them now, every waiting
        // operation having an `Op`, which keeps the driver alive.
        drop(mem::take(&mut self.wakers));
        // Nothing asks about the wake timer any more.
        let timer = Timer::default();
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            // Once the time is up, one last pass collects what is ready.
            let min_complete = u32::from(!remaining.is_zero());
            if self.enter(min_complete, Some(remaining), None).is_err() {
                break;
            }
            let _ = self.reap(&timer);
            for (mut payload, completion) in mem::take(&mut self.released) {
                payload.deliver(completion);
            }
            for user_data in mem::take(&mut self.deliveries) {
                self.deliver_stream(user_data);
            }
            if self.table.in_flight() == 0 || remaining.is_zero() {
                break;
            }
        }
        // Only orphans are in flight: every waiting operation has an `Op`,
        // which keeps the driver alive.
        debug_assert!(self.wakers.is_empty());
    }

    /// Hands an orphaned stream's payload its completions while the driver is
    /// being dropped, when nothing else can reach it; see
    /// [`Driver::deliver_stream`].
    fn deliver_stream(&mut self, user_data: u64) {
        while let Some((mut payload, completions, ended)) = self.table.take_deliveries(user_data) {
            if !hand_over(&mut payload, completions) {
                mem::forget(payload);
                return;
            }
            if ended {
                return;
            }
            match self.table.adopt(user_data, payload) {
                Ok(true) => {}
                Ok(false) => return,
                Err(payload) => {
                    drop(payload);
                    return;
                }
            }
        }
    }

    /// Whether reaping collected anything to deliver once the driver is
    /// released: wakers other than the executor's, orphans to finish or
    /// streams to hand over to.
    #[inline]
    fn has_deliveries(&self) -> bool {
        !(self.wakers.is_empty() && self.released.is_empty() && self.deliveries.is_empty())
    }

    /// Moves the posted completions into the table, all that each ring's
    /// queue held as the reap began: wakes the executor's tasks that wait
    /// for them, and collects the other wakers to wake, the orphaned
    /// payloads to finish and the orphaned streams to deliver to. The wake
    /// timer's completion goes to `timer`.
    fn reap(&mut self, timer: &Timer) -> io::Result<()> {
        let mut rearm = Ok(None);
        let mut completions = self.ring.completions();
        self.stats.completions += u64::from(completions.len());
        for cqe in &mut completions {
            if cqe.user_data == WAKE {
                // An unparker's write. Without IORING_CQE_F_MORE the poll
                // has ended, and the next park arms another.
                if cqe.flags & sys::IORING_CQE_F_MORE == 0 {
                    self.wake_armed = false;
                }
                continue;
            }
            if cqe.user_data == TIMER {
                // The wake timer has ended: fired, or cancelled as the ring
                // shuts down.
                timer.armed.set(None);
                if cqe.res == -libc::ETIME {
                    timer.fired.set(true);
                }
                continue;
            }
            if cqe.user_data == u64::from(timer.wheel.tag.get()) {
                rearm = timer.wheel.complete(cqe.res);
                continue;
            }
            route(
                &mut self.table,
                &mut self.wakers,
                &mut self.released,
                &mut self.deliveries,
                cqe,
            );
        }
        drop(completions);
        // The polled ring carries operations only, every one of which posts
        // one completion.
        if let Some(polled) = &mut self.polled {
            let mut completions = polled.ring.completions();
            let count = completions.len();
            self.stats.completions += u64::from(count);
            polled.pending = polled.pending.saturating_sub(count);
            for cqe in &mut completions {
                route(
                    &mut self.table,
                    &mut self.wakers,
                    &mut self.released,
                    &mut self.deliveries,
                    cqe,
                );
            }
        }
        if let Some(deadline) = rearm? {
            self.set_wheel(&timer.wheel, Some(deadline))?;
        }
        Ok(())
    }
}

/// Records an operation's completion in the table: wakes the executor's
/// task that waits for it, or collects its waker, its orphaned payload or
/// the orphaned stream to deliver to, which run once the driver is released.
#[inline]
fn route(
    table: &mut Table<Payload>,
    wakers: &mut Vec<Waker>,
    released: &mut Vec<(Payload, Completion)>,
    deliveries: &mut Vec<u64>,
    cqe: Cqe,
) {
    let mut completion = Completion::new(cqe.res, cqe.flags);
    completion.extra = cqe.extra;
    match table.complete(cqe.user_data, completion) {
        Outcome::Wake(Some(waker)) => wakers.push(waker),
        Outcome::Wake(None) | Outcome::Ignore => {}
        Outcome::Release(payload) => released.push((payload, completion)),
        Outcome::Deliver(user_data) => deliveries.push(user_data),
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        // What other threads asked of the ring before it closes goes to the
        // kernel with everything else queued, closes queued in order among
        // them, which a ring dropped without another turn would lose.
        let _ = self.enter(0, None, None);
        // Before the ring closes its descriptor, which senders duplicate;
        // what the last requests ask goes to the kernel before any other
        // thread finds the ring closed, and closes at once a descriptor that
        // an entry sent here may name.
        let remote = Arc::clone(&self.remote);
        remote.close(|requests| {
            for request in requests {
                self.handle(request);
            }
            if self.ring.queued() > 0 {
                let _ = self.submit_queued(0, false);
            }
            if self.polled.is_some() {
                let _ = self.submit_queued(0, true);
            }
        });
        // What handling the requests replaced, woken for nothing otherwise;
        // and the operations it took over that had completed.
        drop(mem::take(&mut self.wakers));
        for (mut payload, completion) in mem::take(&mut self.released) {
            payload.deliver(completion);
        }
        // Every operation still waiting is a portable one, whose future is on
        // another thread or gone, as an `Op` keeps the driver alive: nothing
        // is to be woken by its completion.
        drop(self.table.clear_wakes());
        if self.table.in_flight() > 0 {
            self.drain();
        } else {
            let _ = self.enter(0, None, None);
        }
        // Their futures find out how they ended wherever they are.
        portable::record(self.id, self.table.strand());
        // Whatever the kernel may still be using cannot be freed. Leaking it
        // is safe; the ring is closed after this, and the kernel cancels what
        // is left.
        for payload in self.table.take_orphans() {
            mem::forget(payload);
        }
        let id = self.id;
        let _ = DRIVERS.try_with(|drivers| {
            if let Ok(mut drivers) = drivers.try_borrow_mut() {
                drivers.retain(|&(driver, _)| driver != id);
            }
        });
    }
}

impl fmt::Debug for Driver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_struct("Driver");
        if let Ok(inner) = self.inner.state.try_borrow() {
            debug.field("in_flight", &inner.table.in_flight());
        }
        debug.finish_non_exhaustive()
    }
}

/// A submission queue entry being prepared. If preparation panics, the entry
/// becomes an ignored no-op, so that no half-prepared entry reaches the kernel
/// pointing at memory freed while unwinding.
struct Entry<'a> {
    sqe: &'a mut sys::io_uring_sqe,
    prepared: bool,
}

impl Drop for Entry<'_> {
    #[inline]
    fn drop(&mut self) {
        if !self.prepared {
            *self.sqe = sys::io_uring_sqe {
                opcode: sys::IORING_OP_NOP,
                user_data: IGNORED,
                ..Default::default()
            };
        }
    }
}

/// Transparently upgrades an eligible SQE to its fixed-buffer equivalent when
/// `resolver` maps its `(addr, len)` buffer range to a registered slot on
/// `ring_id`.
#[inline]
fn promote_fixed_sqe(
    ring_id: u64,
    resolver: Option<FixedBufResolver>,
    sqe: &mut sys::io_uring_sqe,
) {
    let Some(resolver) = resolver else {
        return;
    };
    if sqe.addr == 0 || sqe.len == 0 {
        return;
    }
    let Ok(addr) = usize::try_from(sqe.addr) else {
        return;
    };
    let ptr = ptr::with_exposed_provenance::<u8>(addr);
    let len = sqe.len as usize;
    match sqe.opcode {
        sys::IORING_OP_READ if sqe.flags & sys::IOSQE_BUFFER_SELECT == 0 => {
            // SAFETY: `resolver` was installed via an unsafe builder or driver
            // method whose contract permits calling it on the submission path.
            if let Some(index) = unsafe { resolver(ring_id, ptr, len) } {
                sqe.opcode = sys::IORING_OP_READ_FIXED;
                sqe.buf_index = index;
            }
        }
        sys::IORING_OP_WRITE => {
            // SAFETY: as above.
            if let Some(index) = unsafe { resolver(ring_id, ptr, len) } {
                sqe.opcode = sys::IORING_OP_WRITE_FIXED;
                sqe.buf_index = index;
            }
        }
        sys::IORING_OP_SEND_ZC
            if sqe.ioprio
                & (sys::IORING_RECVSEND_FIXED_BUF
                    | sys::IORING_SEND_VECTORIZED
                    | sys::IORING_RECVSEND_BUNDLE)
                == 0 =>
        {
            // SAFETY: as above.
            if let Some(index) = unsafe { resolver(ring_id, ptr, len) } {
                sqe.ioprio |= sys::IORING_RECVSEND_FIXED_BUF;
                sqe.buf_index = index;
            }
        }
        _ => {}
    }
}

#[inline]
pub(crate) fn timespec(duration: Duration) -> sys::__kernel_timespec {
    sys::__kernel_timespec {
        tv_sec: i64::try_from(duration.as_secs()).unwrap_or(i64::MAX),
        tv_nsec: i64::from(duration.subsec_nanos()),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;

    #[test]
    fn an_expiry_that_beat_a_postponement_rearms_the_new_deadline() {
        let wheel = WheelTimer::default();
        let later = monotonic_now() + Duration::from_secs(3600);
        wheel.armed.set(Some(later));
        assert_eq!(wheel.complete(-libc::ETIME).unwrap(), Some(later));
        assert!(!wheel.fired.get());
        assert!(wheel.armed.get().is_none(), "rearm needs a fresh timeout");
    }

    static STUCK_DROPPED: AtomicBool = AtomicBool::new(false);

    /// The payload of an operation the kernel never sees, standing in for one
    /// it never finishes. It has no size, so leaking it allocates nothing
    /// that a leak checker would report.
    struct Stuck;

    impl Drop for Stuck {
        fn drop(&mut self) {
            STUCK_DROPPED.store(true, Ordering::SeqCst);
        }
    }

    impl Orphan for Stuck {
        fn deliver(&mut self, _: Completion) {}
    }

    // SAFETY: the entry is never filled in.
    unsafe impl Operation for Stuck {
        type Output = ();

        fn prepare(&mut self, _: &mut sys::io_uring_sqe) {}

        fn complete(self, _: Completion) {}
    }

    #[test]
    fn operations_the_kernel_never_finishes_are_leaked_at_shutdown() {
        let timeout = Duration::from_millis(50);
        let driver = Driver::builder().shutdown_timeout(timeout).build().unwrap();
        {
            // One payload in its slot, one in a box.
            let mut inner = driver.inner.state.borrow_mut();
            inner.table.insert_orphan(Payload::operation(Stuck));
            inner.table.insert_orphan(Payload::boxed(Stuck));
        }

        let start = Instant::now();
        drop(driver);
        assert!(start.elapsed() >= timeout);
        assert!(
            !STUCK_DROPPED.load(Ordering::SeqCst),
            "freed while the kernel might still use it"
        );
    }

    /// A portable operation whose future is away, and which the kernel never
    /// finishes, is recorded lost as its ring shuts down.
    #[test]
    fn a_portable_operation_the_kernel_never_finishes_is_lost_with_its_ring() {
        let timeout = Duration::from_millis(20);
        let driver = Driver::builder().shutdown_timeout(timeout).build().unwrap();
        // Waiting for a future that is elsewhere, with nothing submitted.
        let user_data = driver.inner.state.borrow_mut().table.insert(None);
        let id = driver.id();
        drop(driver);
        assert!(matches!(
            portable::stranded::fate(id, user_data),
            Some(portable::Fate::Lost)
        ));
    }

    /// The ring's timer is put off within the timer slack of the thread that
    /// made the driver, which the kernel does not give io_uring's timeouts,
    /// to the roundest time the slack leaves room for.
    #[test]
    fn a_window_is_widened_by_the_timer_slack_of_the_driver_s_thread() {
        const SLACK: libc::c_ulong = 50_000_000;
        std::thread::spawn(|| {
            // SAFETY: PR_SET_TIMERSLACK sets the calling thread's slack alone.
            assert_eq!(unsafe { libc::prctl(libc::PR_SET_TIMERSLACK, SLACK) }, 0);
            let driver = Driver::new().unwrap();
            let earliest = monotonic_now() + Duration::from_secs(60);
            driver.wake_between(earliest, earliest).unwrap();
            let latest = earliest + Duration::from_nanos(SLACK);
            let roundest = ruio_engine::roundest(earliest, latest);
            assert_ne!(roundest, earliest);
            assert_eq!(driver.inner.timer.armed.get(), Some(roundest));
        })
        .join()
        .unwrap();
    }

    unsafe fn test_resolver(ring_id: u64, ptr: *const u8, len: usize) -> Option<u16> {
        if ring_id == 7 && ptr.addr() >= 0x1000 && len <= 4096 {
            Some(42)
        } else {
            None
        }
    }

    #[test]
    fn promote_fixed_sqe_upgrades_eligible_ops_only() {
        let resolver: FixedBufResolver = test_resolver;

        // Plain READ -> READ_FIXED.
        let mut read = sys::io_uring_sqe {
            opcode: sys::IORING_OP_READ,
            addr: 0x2000,
            len: 512,
            ..Default::default()
        };
        promote_fixed_sqe(7, Some(resolver), &mut read);
        assert_eq!(read.opcode, sys::IORING_OP_READ_FIXED);
        assert_eq!(read.buf_index, 42);

        // Provided-buffer READ must NOT be promoted.
        let mut pooled_read = sys::io_uring_sqe {
            opcode: sys::IORING_OP_READ,
            flags: sys::IOSQE_BUFFER_SELECT,
            addr: 0x2000,
            len: 512,
            buf_index: 3,
            ..Default::default()
        };
        promote_fixed_sqe(7, Some(resolver), &mut pooled_read);
        assert_eq!(pooled_read.opcode, sys::IORING_OP_READ);
        assert_eq!(pooled_read.buf_index, 3);

        // Plain WRITE -> WRITE_FIXED.
        let mut write = sys::io_uring_sqe {
            opcode: sys::IORING_OP_WRITE,
            addr: 0x2000,
            len: 1024,
            ..Default::default()
        };
        promote_fixed_sqe(7, Some(resolver), &mut write);
        assert_eq!(write.opcode, sys::IORING_OP_WRITE_FIXED);
        assert_eq!(write.buf_index, 42);

        // SEND_ZC -> IORING_RECVSEND_FIXED_BUF, preserving existing ioprio bits.
        let mut send_zc = sys::io_uring_sqe {
            opcode: sys::IORING_OP_SEND_ZC,
            ioprio: sys::IORING_SEND_ZC_REPORT_USAGE,
            addr: 0x2000,
            len: 2048,
            ..Default::default()
        };
        promote_fixed_sqe(7, Some(resolver), &mut send_zc);
        assert_eq!(send_zc.opcode, sys::IORING_OP_SEND_ZC);
        assert_eq!(
            send_zc.ioprio,
            sys::IORING_SEND_ZC_REPORT_USAGE | sys::IORING_RECVSEND_FIXED_BUF
        );
        assert_eq!(send_zc.buf_index, 42);

        // SEND_ZC already fixed is untouched.
        let mut send_zc_fixed = sys::io_uring_sqe {
            opcode: sys::IORING_OP_SEND_ZC,
            ioprio: sys::IORING_RECVSEND_FIXED_BUF,
            addr: 0x2000,
            len: 2048,
            buf_index: 9,
            ..Default::default()
        };
        promote_fixed_sqe(7, Some(resolver), &mut send_zc_fixed);
        assert_eq!(send_zc_fixed.buf_index, 9);

        // Plain SEND is untouched.
        let mut send = sys::io_uring_sqe {
            opcode: sys::IORING_OP_SEND,
            addr: 0x2000,
            len: 512,
            ..Default::default()
        };
        promote_fixed_sqe(7, Some(resolver), &mut send);
        assert_eq!(send.opcode, sys::IORING_OP_SEND);
        assert_eq!(send.buf_index, 0);

        // Wrong ring ID, empty length, null addr, or None resolver are untouched.
        for (ring_id, res, addr, len) in [
            (8, Some(resolver), 0x2000, 512),
            (7, Some(resolver), 0x2000, 0),
            (7, Some(resolver), 0, 512),
            (7, None, 0x2000, 512),
        ] {
            let mut sqe = sys::io_uring_sqe {
                opcode: sys::IORING_OP_WRITE,
                addr,
                len,
                ..Default::default()
            };
            promote_fixed_sqe(ring_id, res, &mut sqe);
            assert_eq!(sqe.opcode, sys::IORING_OP_WRITE);
            assert_eq!(sqe.buf_index, 0);
        }
    }
}
