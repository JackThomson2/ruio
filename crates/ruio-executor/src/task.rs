//! Tasks: a spawned future, its output, and the handle that awaits it.
//!
//! A task is one allocation, referred to in two ways. References from its
//! own thread, which the scheduler's table, the run queue, the join handle
//! and the engine's registrations hold, are counted in a plain cell: taking
//! and dropping one costs no atomic operation, and nearly every reference a
//! task is held by is one of these. References that may be anywhere, which
//! the wakers and the remote queue hold, are counted atomically, and one of
//! them, the share, stands for all the local references while there are
//! any. The task is freed when the atomic count reaches zero, by which time
//! its future and output are gone: the scheduler drops the future on the
//! task's thread, and the join handle its output, both before they let go of
//! their local references.
//!
//! A task holds the shared part of its scheduler, which its wakes from
//! other threads reach, for as long as it lives. It holds it by the count of
//! the runtime's thread, which costs no atomic operation, unless it may be
//! freed on another thread: then it holds an atomic reference of its own.
//!
//! A task spawned from another thread is made there, and taken in by its
//! scheduler as one atomic reference; see [`remote`].

use std::alloc::{self, Layout};
use std::any::Any;
use std::cell::{Cell, UnsafeCell};
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::mem::{self, ManuallyDrop};
use std::panic::{self, AssertUnwindSafe};
use std::pin::Pin;
use std::ptr::{self, NonNull};
use std::sync::Arc;
use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker, ready};

use ruio_engine::LocalWaker;

use crate::facade;
use crate::facade::atomic::{self, AtomicBool, AtomicUsize, Ordering};
use crate::scheduler::{Scheduler, Shared};
use crate::{context, coop};

#[cfg(all(test, ruio_loom))]
mod loom_tests;
mod remote;

pub use remote::{RemoteAbortHandle, RemoteJoinHandle};
pub(crate) use remote::{RemoteTask, adopt_spawned, cancel_spawned};

/// A spawned future and, once it finishes, its output. The header comes
/// first, so that a pointer to the task is a pointer to its header, through
/// which everything that does not know the future's type reaches it.
#[repr(C)]
pub(crate) struct Task<F: Future> {
    header: Header,
    // The fields below are only used on the thread that spawned the task;
    // the small ones before the future, which can be large, so that a run
    // finds them beside the header.
    /// Kept apart from the stage so observation never borrows the pinned
    /// future, which may hold mutable borrows into itself between polls.
    status: Cell<Status>,
    /// Set when the `JoinHandle` is dropped: the output has no one to go to.
    detached: Cell<bool>,
    join_waker: Cell<HeldWaker>,
    /// Owned exclusively by the task's thread while `status != Finished`,
    /// and read by the handle only once `status == Finished`.
    stage: UnsafeCell<Stage<F>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Status {
    Running,
    /// Cancellation was requested; the future has not been dropped.
    Aborting,
    /// The future has been dropped and any output stored.
    Finished,
}

enum Stage<F: Future> {
    Running(F),
    Finished(Result<F::Output, JoinError>),
    /// The output was taken, or nothing will ever take it.
    Consumed,
}

/// What every task begins with, whatever its future: what the scheduler,
/// the wakers and the handle reach without knowing the future's type, and
/// the vtable through which they reach the rest.
pub(crate) struct Header {
    vtable: &'static Vtable,
    /// The shared part of the scheduler that owns the task, as its `Arc`
    /// gives it, which the task holds as `hold` says.
    shared: NonNull<Shared>,
    /// How the task holds `shared`. It changes on the task's thread alone,
    /// while a local reference or the share keeps the task, and only from
    /// local to atomic; the thread that frees the task reads it after the
    /// release of the task's last reference.
    hold: facade::UnsafeCell<Hold>,
    /// References that may be anywhere: wakers, whichever thread holds them,
    /// the entries of the remote queue, and the share, one reference standing
    /// for every local one while there is any.
    strong: AtomicUsize,
    /// References on the task's own thread: the scheduler's table entry, the
    /// run queue's, the join handle's and the engine's. A plain cell, as all
    /// of them come and go on that thread.
    local: Cell<usize>,
    /// Whether another thread has queued the task on its scheduler's remote
    /// queue since it last ran, so that waking it again from elsewhere does
    /// not queue it twice.
    woken: AtomicBool,
    /// The owner's wake flag. For an adopted task it records a run-queue
    /// entry; for the main future it tells `block_on` to poll.
    queued: Cell<bool>,
    /// Next task in the scheduler's intrusive FIFO run queue. Touched only on
    /// the owning runtime's thread while the queue holds a `LocalRef`.
    pub(crate) next_ready: Cell<Option<NonNull<Header>>>,
    /// The task's place in its scheduler's list of tasks.
    index: Cell<usize>,
}

/// What a header reaches of its task, knowing the future's type. Each
/// function takes the header of a live task of that type.
struct Vtable {
    run: unsafe fn(*const Header, &Scheduler),
    cancel: unsafe fn(*const Header),
    is_finished: unsafe fn(*const Header) -> bool,
    abort: unsafe fn(*const Header),
    detach: unsafe fn(*const Header),
    dealloc: unsafe fn(NonNull<Header>),
}

/// How a task holds the shared part of the scheduler that owns it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Hold {
    /// By the count of the runtime's thread; see [`Shared::hold`]. A task
    /// holds its owner so from its spawn until it may be freed on another
    /// thread, where the count may not be touched.
    Local,
    /// By an atomic reference of its own.
    Atomic,
}

/// The index of the header of the future given to `block_on`, which is in no
/// scheduler's list of tasks; see [`Main`].
const MAIN: usize = usize::MAX;

/// The index of a task spawned from another thread until its scheduler takes
/// it in, which gives it its place in the list; see [`remote`].
const UNADOPTED: usize = usize::MAX - 1;

impl Header {
    /// Marks the task woken and returns whether it needs a run-queue entry.
    /// `block_on` polls its main future from the flag alone; a remote spawn
    /// gets its first entry when adopted. Only on the task's thread.
    #[inline]
    fn claim(&self) -> bool {
        !self.queued.replace(true) && self.index.get() < UNADOPTED
    }

    /// Claims an entry in the remote queue. Even a wake that finds the
    /// flag set publishes what it woke for to the poll that clears it.
    #[inline]
    fn claim_remote(&self) -> bool {
        !self.woken.swap(true, Ordering::SeqCst)
    }

    /// The shared part of the scheduler that owns the task, which stays
    /// alive while the task does.
    #[inline]
    fn owner(&self) -> *const Shared {
        self.shared.as_ptr().cast_const()
    }

    /// Has the task hold its owner by an atomic reference of its own, if it
    /// holds it by the count of the runtime's thread: before it may be freed
    /// on another thread. Only on the task's thread, while a local reference
    /// or the share keeps the task.
    fn hold_atomically(&self) {
        // SAFETY: only this thread writes `hold`, and nothing reads it until
        // the task is freed.
        let held = self
            .hold
            .with_mut(|hold| unsafe { mem::replace(&mut *hold, Hold::Atomic) });
        if held == Hold::Local {
            // SAFETY: the count's hold keeps the part alive, and the pointer
            // is the one its `Arc` gives.
            unsafe { Arc::increment_strong_count(self.owner()) };
            // SAFETY: this is the runtime's thread, and the count held the
            // part for the task, which now holds it otherwise.
            unsafe { Shared::release_hold(self.owner()) };
        }
    }
}

/// A reference to a task from its own thread, counted without atomic
/// operations: what the scheduler, the run queue, the join handle and the
/// engine hold.
pub(crate) struct LocalRef {
    header: NonNull<Header>,
    /// Keeps the reference on its thread.
    _thread: PhantomData<*const ()>,
}

impl LocalRef {
    /// Takes over one of the local references `header` counts.
    ///
    /// # Safety
    ///
    /// `header` must be the header of a live task on this thread, counting a
    /// local reference that nothing else lets go of.
    #[inline]
    pub(crate) unsafe fn from_raw(header: *const Header) -> Self {
        Self {
            // SAFETY: a live task's header is not null.
            header: unsafe { NonNull::new_unchecked(header.cast_mut()) },
            _thread: PhantomData,
        }
    }

    /// Takes over one of the local references `header` counts.
    ///
    /// # Safety
    ///
    /// `header` must be the header of a live task on this thread, counting a
    /// local reference that nothing else lets go of.
    #[inline]
    pub(crate) unsafe fn from_non_null(header: NonNull<Header>) -> Self {
        Self {
            header,
            _thread: PhantomData,
        }
    }

    /// Transfers ownership of this local reference out as a raw header pointer
    /// without changing the local reference count.
    #[inline]
    pub(crate) fn into_raw(self) -> NonNull<Header> {
        let header = self.header;
        mem::forget(self);
        header
    }

    /// Another local reference to the task at `header`. The first local
    /// reference, when the task has none, takes a share of the atomic count.
    ///
    /// # Safety
    ///
    /// `header` must be the header of a live task on this thread.
    #[inline]
    unsafe fn retain(header: *const Header) -> Self {
        // SAFETY: the task is alive, and this is its thread.
        let task = unsafe { &*header };
        let local = task.local.get();
        if local == 0 {
            task.strong.fetch_add(1, Ordering::Relaxed);
        }
        task.local.set(local + 1);
        // SAFETY: the reference just counted.
        unsafe { Self::from_raw(header) }
    }

    /// Makes a reference from anywhere a local one: the first local
    /// reference, when the task has none, takes it over as the share, and a
    /// later one lets it go.
    #[inline]
    pub(crate) fn adopt(remote: RemoteRef) -> Self {
        let header = remote.header.as_ptr();
        // SAFETY: the remote reference keeps the task alive, and this is its
        // thread.
        let task = unsafe { &*header };
        let local = task.local.get();
        task.local.set(local + 1);
        if local == 0 {
            mem::forget(remote);
        } else {
            drop(remote);
        }
        // SAFETY: the reference just counted.
        unsafe { Self::from_raw(header) }
    }

    #[inline]
    fn header(&self) -> &Header {
        // SAFETY: the reference keeps the task alive.
        unsafe { self.header.as_ref() }
    }

    /// The task's header, as wakers and the scheduler name the task.
    #[inline]
    pub(crate) fn as_ptr(&self) -> *const Header {
        self.header.as_ptr()
    }

    /// Queues the task to run, consuming the reference, as a wake does: on
    /// its scheduler's run queue, by this reference, if that is the runtime
    /// running on this thread, and otherwise on its remote queue.
    #[inline]
    fn wake(self) {
        let owner = self.header().owner();
        context::with_owner_or(
            owner,
            self,
            |scheduler, task| {
                if task.header().claim() {
                    scheduler.schedule(task);
                }
            },
            |task| {
                // SAFETY: the local reference keeps the task alive for the call.
                unsafe { RemoteRef::wake_remote_by_ref(task.as_ptr()) };
            },
        );
    }

    /// Polls the task, finishing it if its future completes or it was
    /// aborted.
    #[inline]
    pub(crate) fn run(&self, scheduler: &Scheduler) {
        // SAFETY: the reference keeps the task alive, and the vtable is the
        // task's own.
        unsafe { (self.header().vtable.run)(self.as_ptr(), scheduler) }
    }

    /// Drops the future of an unfinished task, which then reports that it
    /// was cancelled.
    pub(crate) fn cancel(&self) {
        // SAFETY: as for `run`.
        unsafe { (self.header().vtable.cancel)(self.as_ptr()) }
    }

    /// Cancels the task, unless it has finished: its future is dropped the
    /// next time the scheduler reaches it, and it reports that it was
    /// cancelled.
    #[inline]
    pub(crate) fn abort(&self) {
        // SAFETY: as for `run`.
        unsafe { (self.header().vtable.abort)(self.as_ptr()) }
    }

    /// Whether the task has finished, by completing, panicking or being
    /// cancelled.
    #[inline]
    pub(crate) fn is_finished(&self) -> bool {
        // SAFETY: as for `run`.
        unsafe { (self.header().vtable.is_finished)(self.as_ptr()) }
    }
}

impl Clone for LocalRef {
    #[inline]
    fn clone(&self) -> Self {
        // SAFETY: the reference keeps the task alive, on this thread.
        unsafe { Self::retain(self.as_ptr()) }
    }
}

impl Drop for LocalRef {
    #[inline]
    fn drop(&mut self) {
        let task = self.header();
        let left = task.local.get() - 1;
        task.local.set(left);
        if left == 0 {
            // The last local reference lets the share go.
            // SAFETY: the share is one of the atomic count.
            unsafe { release_share(self.as_ptr()) };
        }
    }
}

/// A reference to a task from any thread, of its atomic count: what the
/// wakers and the remote queue hold.
pub(crate) struct RemoteRef {
    header: NonNull<Header>,
}

// SAFETY: a remote reference reaches only what any thread may of the task:
// the atomic counts, the vtable and the owning scheduler's shared part. The
// cells are touched on the task's thread alone, by local references and by
// the scheduler when it takes the remote queue, but for `hold`, which the
// thread that frees the task reads after the last release. The task is
// freed on whichever thread lets go of the last atomic reference, by which
// time its future and output are gone, so nothing that is not `Send` goes
// with it, and it holds its owner by an atomic reference, unless that is
// the runtime's thread. What a task spawned from another thread has beyond
// the header, its handle reaches from any thread by a protocol of its own;
// see `remote`.
unsafe impl Send for RemoteRef {}
// SAFETY: as for `Send`.
unsafe impl Sync for RemoteRef {}

impl RemoteRef {
    /// Takes over one of the atomic references `header` counts.
    ///
    /// # Safety
    ///
    /// `header` must be the header of a live task, counting an atomic
    /// reference that nothing else lets go of.
    #[inline]
    unsafe fn from_raw(header: *const Header) -> Self {
        Self {
            // SAFETY: a live task's header is not null.
            header: unsafe { NonNull::new_unchecked(header.cast_mut()) },
        }
    }

    /// Another atomic reference to the task at `header`.
    ///
    /// # Safety
    ///
    /// `header` must be the header of a live task.
    #[inline]
    unsafe fn retain(header: *const Header) -> Self {
        // SAFETY: the task is alive.
        unsafe { (*header).strong.fetch_add(1, Ordering::Relaxed) };
        // SAFETY: the reference just counted.
        unsafe { Self::from_raw(header) }
    }

    #[inline]
    fn header(&self) -> &Header {
        // SAFETY: the reference keeps the task alive.
        unsafe { self.header.as_ref() }
    }

    /// The task's header, as wakers and the scheduler name the task.
    #[inline]
    pub(crate) fn as_ptr(&self) -> *const Header {
        self.header.as_ptr()
    }

    /// Marks the task woken on its own thread, returning whether to enqueue it.
    #[inline]
    pub(crate) fn claim(&self) -> bool {
        self.header().claim()
    }

    /// Queues the task to run, consuming the reference: on its scheduler's
    /// run queue if this is its thread, and on the remote queue otherwise.
    #[inline]
    fn wake(self) {
        // The owner's address alone: the reference may be let go of below,
        // which could free the task.
        let owner = self.header().owner();
        context::with_owner_or(
            owner,
            self,
            |scheduler, remote| {
                if remote.claim() {
                    scheduler.schedule(LocalRef::adopt(remote));
                }
            },
            RemoteRef::wake_remote,
        );
    }

    /// Queues the task on its scheduler's remote queue, unless it is there
    /// already, and wakes the scheduler.
    fn wake_remote(self) {
        if !self.header().claim_remote() {
            return;
        }
        // The shared part is kept alive for the call: the queue, if it has
        // closed, drops the reference, which could be the task's last, and
        // the task's hold on the part goes with it.
        let owner = self.header().owner();
        // SAFETY: the reference keeps the task alive, and the task the part,
        // and the pointer is the one its `Arc` gives.
        unsafe { Arc::increment_strong_count(owner) };
        // SAFETY: the reference just counted.
        let shared = unsafe { Arc::from_raw(owner) };
        shared.schedule_remote(self);
    }

    /// Wakes a task from elsewhere without consuming the caller's reference.
    /// Kept out of the hot path for wakes on the task's own thread.
    ///
    /// # Safety
    ///
    /// The caller must keep the task at `header` alive throughout the call.
    #[cold]
    #[inline(never)]
    unsafe fn wake_remote_by_ref(header: *const Header) {
        // SAFETY: the caller keeps the task alive.
        let task = unsafe { &*header };
        if task.claim_remote() {
            // SAFETY: the caller's reference, not the queue's, keeps the
            // task and thus its owner alive even if the queue is closed.
            let shared = unsafe { task.shared.as_ref() };
            // SAFETY: the task is alive; the queue takes its own reference.
            shared.schedule_remote(unsafe { Self::retain(header) });
        }
    }
}

impl Clone for RemoteRef {
    #[inline]
    fn clone(&self) -> Self {
        // SAFETY: the reference keeps the task alive.
        unsafe { Self::retain(self.header.as_ptr()) }
    }
}

impl Drop for RemoteRef {
    #[inline]
    fn drop(&mut self) {
        // SAFETY: the reference is one of the atomic count.
        unsafe { release(self.header.as_ptr()) };
    }
}

/// Lets go of one reference of the atomic count, freeing the task after the
/// last.
///
/// # Safety
///
/// `header` must be the header of a live task, counting an atomic reference
/// that nothing else lets go of.
#[inline]
unsafe fn release(header: *const Header) {
    // SAFETY: the task is alive.
    let task = unsafe { &*header };
    if task.strong.fetch_sub(1, Ordering::Release) == 1 {
        atomic::fence(Ordering::Acquire);
        // SAFETY: the last reference is gone.
        unsafe { free(header) };
    }
}

/// Lets go of the share, as the last local reference goes, freeing the task
/// if that was its last reference, as it usually is: by then the task has
/// finished, and no waker of it is held anywhere else. Then it takes no
/// read-modify-write: taking a reference takes one already held, so with
/// no other held, nothing counts meanwhile, and the acquire load sees what
/// the threads that let theirs go did. Otherwise the task may be freed on
/// another thread, and holds its owner by an atomic reference from then on.
/// It is cold, kept out of the drops of local references, which come and go
/// all the time and reach it once in a task's life.
///
/// # Safety
///
/// As for [`release`], for the share.
#[cold]
unsafe fn release_share(header: *const Header) {
    // SAFETY: the task is alive.
    let task = unsafe { &*header };
    if task.strong.load(Ordering::Acquire) == 1 {
        // SAFETY: the share was the last reference.
        unsafe { free(header) };
    } else {
        task.hold_atomically();
        // SAFETY: the share is one of the atomic count.
        unsafe { release(header) };
    }
}

/// Frees the task at `header`.
///
/// # Safety
///
/// `header` must be the header of a live task whose last reference is gone,
/// so that nothing reaches the task again.
#[inline]
unsafe fn free(header: *const Header) {
    // SAFETY: this is the allocation pointer of a live task.
    let header = unsafe { NonNull::new_unchecked(header.cast_mut()) };
    let (dealloc, owner, hold) = {
        // SAFETY: the task is alive.
        let task = unsafe { header.as_ref() };
        // SAFETY: the last reference is gone, so nothing writes `hold`.
        let hold = task.hold.with(|hold| unsafe { *hold });
        (task.vtable.dealloc, task.owner(), hold)
    };
    // SAFETY: nothing reaches the task again; the vtable is the task's own.
    unsafe { dealloc(header) };
    // The hold goes after the task, whose output, dropped with it, may yet
    // reach the runtime.
    match hold {
        // SAFETY: a task that holds its owner by the count is freed on the
        // runtime's thread: it holds it so only while a local reference or
        // the share keeps it, and those are let go of there; see
        // `release_share`.
        Hold::Local => unsafe { Shared::release_hold(owner) },
        // SAFETY: the task's own reference to the part.
        Hold::Atomic => unsafe { Arc::decrement_strong_count(owner) },
    }
}

/// Counts a hold of `scheduler`'s shared part by the count of its thread,
/// for a new task of it, and returns the part as a task's header names it.
#[inline]
fn hold_owner(scheduler: &Scheduler) -> NonNull<Shared> {
    let shared = scheduler.shared();
    // SAFETY: a scheduler is reached only on its runtime's thread.
    unsafe { Shared::hold(shared) };
    // SAFETY: an `Arc`'s pointer is not null.
    unsafe { NonNull::new_unchecked(Arc::as_ptr(shared).cast_mut()) }
}

/// Queues the task at `header` to run, as a wake by reference does: on its
/// scheduler's run queue, by a local reference, if this is its thread, and
/// otherwise on the remote queue, by an atomic one.
///
/// # Safety
///
/// The caller must keep the task at `header` alive throughout the call.
#[inline]
unsafe fn wake_by_ref(header: *const Header) {
    // SAFETY: the task is alive.
    let task = unsafe { &*header };
    let on_owner = context::with_owner(task.owner(), |scheduler| {
        if task.claim() {
            // SAFETY: the task is alive, and this is its thread.
            scheduler.schedule(unsafe { LocalRef::retain(header) });
        }
    });
    if on_owner.is_none() {
        // SAFETY: the caller keeps the task alive for the wake.
        unsafe { RemoteRef::wake_remote_by_ref(header) };
    }
}

/// The vtable of every task's wakers, whatever the task's future: one, so
/// that the engine can tell a task's waker by it and hold it by a counted
/// reference rather than a clone (see [`LOCAL_WAKER`]). A waker's data is
/// the task's header, and the waker holds one atomic reference, except for
/// the ones a run lends its poll and `block_on` its future's polls, which
/// are never dropped.
static WAKER: RawWakerVTable =
    RawWakerVTable::new(clone_waker, wake_waker, wake_waker_by_ref, drop_waker);

#[inline]
unsafe fn clone_waker(header: *const ()) -> RawWaker {
    // SAFETY: the waker holds a reference, so the task is alive.
    unsafe {
        (*header.cast::<Header>())
            .strong
            .fetch_add(1, Ordering::Relaxed)
    };
    RawWaker::new(header, &WAKER)
}

#[inline]
unsafe fn wake_waker(header: *const ()) {
    // SAFETY: waking consumes the waker, and so its reference.
    unsafe { RemoteRef::from_raw(header.cast()) }.wake();
}

#[inline]
unsafe fn wake_waker_by_ref(header: *const ()) {
    // SAFETY: the waker holds a reference, so the task is alive.
    unsafe { wake_by_ref(header.cast()) };
}

#[inline]
unsafe fn drop_waker(header: *const ()) {
    // SAFETY: dropping the waker releases its reference.
    unsafe { release(header.cast()) };
}

/// How the engine of a task's thread holds the task's wakers: by a local
/// reference, for a task of the runtime running on the engine's thread.
pub(crate) const LOCAL_WAKER: LocalWaker = LocalWaker {
    vtable: &WAKER,
    retain: retain_local,
    release: release_local,
    wake: wake_waker_by_ref,
    wake_release: wake_release_local,
};

/// Counts a local reference to the task at `header` for the engine, if it is
/// a task of the runtime running on this thread, the only thread that may
/// touch its local count: every task's wakers share the vtable the engine
/// knows them by, and a waker sent to another thread can be used to poll an
/// operation there.
#[inline]
unsafe fn retain_local(header: *const ()) -> bool {
    let header = header.cast::<Header>();
    // SAFETY: the waker the engine was given holds a reference, or borrows
    // a run's, so the task is alive.
    let owner = unsafe { (*header).owner() };
    context::with_owner(owner, |_| {
        // SAFETY: the task is alive, and this is its thread.
        mem::forget(unsafe { LocalRef::retain(header) });
    })
    .is_some()
}

#[inline]
unsafe fn release_local(header: *const ()) {
    // SAFETY: the reference `retain_local` counted, on the task's thread.
    drop(unsafe { LocalRef::from_raw(header.cast()) });
}

/// Wakes the task at `header` by the reference `retain_local` counted,
/// which goes to the run queue with it rather than being let go of.
#[inline]
unsafe fn wake_release_local(header: *const ()) {
    // SAFETY: the reference `retain_local` counted, on the task's thread.
    unsafe { LocalRef::from_raw(header.cast()) }.wake();
}

/// A waker as this thread holds it, to wake once: a task of the runtime
/// running on this thread by a local reference, so that holding and waking
/// it take no atomic operation, and any other waker by a clone. A task
/// holds the one awaiting its handle so, and the wheel the tasks waiting
/// for its timers. Only the thread that took it may hold, wake or drop it.
#[derive(Default)]
pub(crate) enum HeldWaker {
    #[default]
    None,
    Local(LocalRef),
    Foreign(Waker),
}

impl HeldWaker {
    /// How to wake the task `waker` wakes.
    #[inline]
    pub(crate) fn of(waker: &Waker) -> Self {
        if ptr::eq(waker.vtable(), &WAKER) {
            let header = waker.data().cast::<Header>();
            // SAFETY: a waker with the tasks' vtable names a live task, which
            // it holds a reference to, or borrows a run's.
            let owner = unsafe { (*header).owner() };
            // SAFETY: the task is alive, and, its runtime running on this
            // thread, it is of this thread.
            let local = context::with_owner(owner, |_| unsafe { LocalRef::retain(header) });
            if let Some(task) = local {
                return HeldWaker::Local(task);
            }
        }
        HeldWaker::Foreign(waker.clone())
    }

    /// Whether this wakes the task `waker` does.
    #[inline]
    pub(crate) fn will_wake(&self, waker: &Waker) -> bool {
        match self {
            HeldWaker::None => false,
            HeldWaker::Local(task) => {
                ptr::eq(waker.data(), task.as_ptr().cast()) && ptr::eq(waker.vtable(), &WAKER)
            }
            HeldWaker::Foreign(current) => current.will_wake(waker),
        }
    }

    #[inline]
    pub(crate) fn wake(self) {
        match self {
            HeldWaker::None => {}
            HeldWaker::Local(task) => task.wake(),
            HeldWaker::Foreign(waker) => waker.wake(),
        }
    }
}

/// What the header of the future given to `block_on` does when asked what a
/// task's does: nothing, as its loop polls the future, which a task's run
/// does not; but it frees itself after its last reference, as a task does.
static MAIN_VTABLE: Vtable = Vtable {
    run: run_main,
    cancel: ignore_main,
    is_finished: main_is_finished,
    abort: ignore_main,
    detach: ignore_main,
    dealloc: dealloc_main,
};

fn run_main(_: *const Header, _: &Scheduler) {}

fn ignore_main(_: *const Header) {}

fn main_is_finished(_: *const Header) -> bool {
    false
}

unsafe fn dealloc_main(header: NonNull<Header>) {
    // SAFETY: the vtable's contract; a main header is a boxed `Header`.
    drop(unsafe { Box::from_raw(header.as_ptr()) });
}

/// The header of the future given to `block_on`, which its wakers name as a
/// task's wakers name the task. They share the tasks' vtable, so the engine
/// holds them by a local reference rather than a clone, and a wake on the
/// runtime's thread marks the future to poll with the plain flag that marks
/// a task queued, without queueing anything or an atomic operation. A wake
/// from another thread goes through the remote queue, as a task's does, and
/// the scheduler sets the flag as it takes it.
pub(crate) struct Main {
    task: LocalRef,
}

impl Main {
    /// The header of a `block_on` of `scheduler`'s, marked to poll its
    /// future first.
    pub(crate) fn new(scheduler: &Scheduler) -> Self {
        let header = Box::new(Header {
            vtable: &MAIN_VTABLE,
            shared: hold_owner(scheduler),
            hold: facade::UnsafeCell::new(Hold::Local),
            strong: AtomicUsize::new(1),
            local: Cell::new(1),
            woken: AtomicBool::new(false),
            queued: Cell::new(true),
            next_ready: Cell::new(None),
            index: Cell::new(MAIN),
        });
        // SAFETY: the new header counts one local reference, taken here, and
        // one atomic one, its share.
        let task = unsafe { LocalRef::from_raw(Box::into_raw(header)) };
        Self { task }
    }

    /// Ready for a new `block_on` only if this local reference is the
    /// last. Another local registration shares its atomic reference; an
    /// escaped waker or a pending remote wake has one of its own.
    #[inline]
    pub(crate) fn into_idle(self) -> Option<Self> {
        let header = self.task.header();
        if header.local.get() != 1 || header.strong.load(Ordering::Acquire) != 1 {
            return None;
        }
        // With no other reference, nobody can take one for the old future.
        header.woken.store(false, Ordering::Relaxed);
        header.queued.set(true);
        Some(self)
    }

    /// Whether the future has been woken since this was last asked, and so
    /// is to be polled; a wake during the poll marks it again.
    #[inline]
    pub(crate) fn take_wake(&self) -> bool {
        let header = self.task.header();
        if !header.queued.get() {
            return false;
        }
        header.queued.set(false);
        // As for a task's run.
        if header.woken.load(Ordering::Relaxed) {
            header.woken.swap(false, Ordering::SeqCst);
        }
        true
    }

    /// The main header pointer, used by scheduler unit tests.
    #[cfg(all(test, not(ruio_loom)))]
    #[inline]
    pub(crate) fn as_ptr(&self) -> *const Header {
        self.task.as_ptr()
    }

    /// Whether the future has been woken, and is to be polled.
    #[inline]
    pub(crate) fn is_woken(&self) -> bool {
        self.task.header().queued.get()
    }

    /// Runs `poll` with a context whose waker names the future.
    pub(crate) fn poll<R>(&self, poll: impl FnOnce(&mut Context<'_>) -> R) -> R {
        let raw = RawWaker::new(self.task.as_ptr().cast(), &WAKER);
        // SAFETY: as for a task's run: the waker borrows the reference
        // `self` holds, which outlives the call, and is never dropped, so it
        // releases no reference it does not hold.
        let waker = ManuallyDrop::new(unsafe { Waker::from_raw(raw) });
        poll(&mut Context::from_waker(&waker))
    }
}

impl<F> Task<F>
where
    F: Future + 'static,
    F::Output: 'static,
{
    const VTABLE: Vtable = Vtable {
        run: Self::run,
        cancel: Self::cancel,
        is_finished: Self::is_finished,
        abort: Self::abort,
        detach: Self::detach,
        dealloc: Self::dealloc,
    };

    /// The task whose header `header` is.
    ///
    /// # Safety
    ///
    /// `header` must be the header of a live `Task<F>`.
    unsafe fn get<'a>(header: *const Header) -> &'a Self {
        // SAFETY: the header is the first field of a `#[repr(C)]` task, so
        // its address is the task's.
        unsafe { &*header.cast::<Self>() }
    }

    /// Creates a task, queued to run, for `scheduler` to own.
    pub(crate) fn spawn(future: F, scheduler: &Scheduler) -> JoinHandle<F::Output> {
        let block = scheduler.alloc_task(Layout::new::<Self>()).cast::<Self>();
        let task = Self {
            header: Header {
                vtable: &Self::VTABLE,
                shared: hold_owner(scheduler),
                hold: facade::UnsafeCell::new(Hold::Local),
                strong: AtomicUsize::new(1),
                // Three initial local references: the handle, the scheduler's
                // task table, and the run queue.
                local: Cell::new(3),
                woken: AtomicBool::new(false),
                queued: Cell::new(true),
                next_ready: Cell::new(None),
                index: Cell::new(0),
            },
            stage: UnsafeCell::new(Stage::Running(future)),
            join_waker: Cell::new(HeldWaker::None),
            detached: Cell::new(false),
            status: Cell::new(Status::Running),
        };
        // SAFETY: the block has the task's layout, and nothing else uses it.
        unsafe { block.write(task) };
        // The header is the first field of the `#[repr(C)]` task, so its
        // address is the task's.
        let header: *const Header = block.as_ptr().cast_const().cast();
        // SAFETY: the new task counts three local references: one each for
        // the handle, the task table, and the run queue.
        let handle = unsafe { LocalRef::from_raw(header) };
        // SAFETY: as above.
        let table = unsafe { LocalRef::from_raw(header) };
        // SAFETY: as above.
        let queued = unsafe { LocalRef::from_raw(header) };
        let index = scheduler.adopt(table);
        handle.header().index.set(index);
        scheduler.schedule_new(queued);
        JoinHandle {
            task: handle,
            poll_join: Self::poll_join,
        }
    }

    /// Stores the task's result and wakes whoever awaits it.
    fn complete(&self, result: Result<F::Output, JoinError>) {
        let stage = self.stage.get();
        // SAFETY: `complete` is only called while `status != Finished`, when
        // `stage` holds `Stage::Running(future)` and no handle reaches it.
        debug_assert!(matches!(unsafe { &*stage }, Stage::Running(_)));
        // Replacing the stage drops the future in place, and dropping runs
        // code of the task's own, so a panic there is contained. Skip the
        // unwind guard when the future has no drop glue.
        if mem::needs_drop::<F>() {
            // SAFETY: `status` is not yet `Finished`, so no handle reaches
            // `stage`, and `run` has ended its borrow before calling here.
            // `stage` is written anew below before setting `Finished`.
            let _ = panic::catch_unwind(AssertUnwindSafe(|| unsafe { ptr::drop_in_place(stage) }));
        }
        if self.detached.get() {
            // SAFETY: `stage` is uniquely owned on this thread and ready for
            // overwriting after the future was dropped.
            unsafe { ptr::write(stage, Stage::Consumed) };
            let _ = panic::catch_unwind(AssertUnwindSafe(|| drop(result)));
        } else {
            // SAFETY: as above.
            unsafe { ptr::write(stage, Stage::Finished(result)) };
        }
        self.status.set(Status::Finished);
        self.join_waker.take().wake();
    }

    /// Takes the result, if still held, without touching a running future.
    fn take_output(&self) -> Option<Result<F::Output, JoinError>> {
        if self.status.get() != Status::Finished {
            return None;
        }
        // SAFETY: once `status` is `Finished`, `run` and `cancel` never touch
        // `stage` again; this thread alone reads or consumes it.
        match unsafe { ptr::replace(self.stage.get(), Stage::Consumed) } {
            Stage::Finished(result) => Some(result),
            Stage::Consumed => None,
            Stage::Running(_) => unreachable!("a finished task has no future"),
        }
    }

    unsafe fn run(header: *const Header, scheduler: &Scheduler) {
        // SAFETY: the vtable's contract.
        let this = unsafe { Self::get(header) };
        // Cleared before polling, so a wake during the poll queues it again.
        // A remote wake's flag is cleared only if set, and then with a swap,
        // which reads the last of the wakes' own swaps: a waker that found
        // it set queued nothing, trusting this poll to see what it woke
        // for. The load needs no order of its own: a flag set for this run
        // was set before the remote queue, under its lock, handed the task
        // on.
        this.header.queued.set(false);
        if this.header.woken.load(Ordering::Relaxed) {
            this.header.woken.swap(false, Ordering::SeqCst);
        }
        match this.status.get() {
            Status::Running => {}
            Status::Aborting => {
                this.complete(Err(JoinError::cancelled()));
                scheduler.release(this.header.index.get());
                return;
            }
            Status::Finished => return,
        }
        // A waker borrowing the run's reference, which outlives the poll: it
        // takes a reference of its own only if cloned.
        let raw = RawWaker::new(header.cast(), &WAKER);
        // SAFETY: the vtable's functions treat the pointer as a reference, as
        // `RawWakerVTable` asks, and this one lives until the end of the
        // poll; never dropped, the waker releases no reference it does not
        // hold.
        let waker = ManuallyDrop::new(unsafe { Waker::from_raw(raw) });
        let mut cx = Context::from_waker(&waker);
        let poll = {
            // SAFETY: `status` is `Running`, so no handle touches `stage`, and
            // a task is never polled re-entrantly on its own thread.
            let stage = unsafe { &mut *this.stage.get() };
            let Stage::Running(future) = stage else {
                unreachable!("an unfinished task has a future");
            };
            // SAFETY: the future stays where it is, in the task's allocation,
            // until it is dropped in place when the stage is replaced.
            let future = unsafe { Pin::new_unchecked(future) };
            panic::catch_unwind(AssertUnwindSafe(|| coop::budgeted(|| future.poll(&mut cx))))
        };
        let result = match poll {
            Ok(Poll::Pending) => return,
            Ok(Poll::Ready(output)) => Ok(output),
            Err(payload) => Err(JoinError::panicked(payload)),
        };
        this.complete(result);
        scheduler.release(this.header.index.get());
    }

    unsafe fn cancel(header: *const Header) {
        // SAFETY: the vtable's contract.
        let this = unsafe { Self::get(header) };
        if this.status.get() != Status::Finished {
            this.complete(Err(JoinError::cancelled()));
        }
    }

    unsafe fn is_finished(header: *const Header) -> bool {
        // SAFETY: the vtable's contract.
        let this = unsafe { Self::get(header) };
        this.status.get() == Status::Finished
    }

    unsafe fn abort(header: *const Header) {
        // SAFETY: the vtable's contract.
        let this = unsafe { Self::get(header) };
        if this.status.get() != Status::Finished {
            this.status.set(Status::Aborting);
            // SAFETY: the task is alive.
            unsafe { wake_by_ref(header) };
        }
    }

    unsafe fn detach(header: *const Header) {
        // SAFETY: the vtable's contract.
        let this = unsafe { Self::get(header) };
        this.detached.set(true);
        drop(this.join_waker.take());
        // A finished task's output belongs to the handle, and is dropped
        // here, on the task's thread.
        drop(this.take_output());
    }

    unsafe fn dealloc(header: NonNull<Header>) {
        // SAFETY: the vtable's contract, and the header is the first field
        // of the `#[repr(C)]` task, so its address is the task's.
        let task = unsafe { Self::get(header.as_ptr()) };
        #[cfg(not(ruio_allocator = "fast"))]
        let owner = task.header.owner();
        // A task finishes, and wakes its awaiter, before its last reference
        // can go. Were one still held, it is a reference of the awaiter's
        // thread, which this may not be: leaking it is safe.
        if let HeldWaker::Local(awaiter) = task.join_waker.take() {
            debug_assert!(false, "a task is freed with its awaiter still held");
            mem::forget(awaiter);
        }
        // SAFETY: nothing reaches the task again. Drop it through the
        // allocation pointer, not through the shared borrow of the task.
        unsafe { header.cast::<Self>().drop_in_place() };
        let block = header.cast::<u8>();
        let layout = Layout::new::<Self>();
        #[cfg(ruio_allocator = "fast")]
        {
            // SAFETY: the block is the allocator's, of `layout`, and the task
            // in it is dropped.
            unsafe { alloc::dealloc(block.as_ptr(), layout) };
        }
        #[cfg(not(ruio_allocator = "fast"))]
        {
            // The memory goes back to the scheduler on the runtime's thread,
            // which the owner it was spawned by names, and to the allocator
            // anywhere else.
            // SAFETY: the block is the allocator's, of `layout`, and the task
            // in it is dropped.
            let kept = context::with_owner(owner, |scheduler| unsafe {
                scheduler.free_task(block, layout)
            });
            if kept.is_none() {
                // SAFETY: as above.
                unsafe { alloc::dealloc(block.as_ptr(), layout) };
            }
        }
    }

    unsafe fn poll_join(
        header: *const Header,
        cx: &mut Context<'_>,
    ) -> Poll<Result<F::Output, JoinError>> {
        // SAFETY: the vtable's contract.
        let this = unsafe { Self::get(header) };
        let proceed = ready!(coop::poll_proceed(cx));
        if this.status.get() != Status::Finished {
            let current = this.join_waker.take();
            let waker = if current.will_wake(cx.waker()) {
                current
            } else {
                HeldWaker::of(cx.waker())
            };
            // Cloning a foreign waker can run code that completes the task.
            if this.status.get() != Status::Finished {
                this.join_waker.set(waker);
                return Poll::Pending;
            }
        }
        let result = this
            .take_output()
            .expect("`JoinHandle` polled after it completed");
        proceed.made_progress();
        Poll::Ready(result)
    }
}

/// Awaits a spawned task's output.
///
/// Awaiting the handle returns the output, or a [`JoinError`] if the task
/// panicked, was aborted, or its runtime shut down first. Dropping the handle
/// detaches the task, which keeps running. The handle stays on the thread
/// that spawned the task.
///
/// ```compile_fail
/// fn assert_send<T: Send>() {}
/// assert_send::<ruio_executor::JoinHandle<()>>();
/// ```
#[must_use = "dropping a `JoinHandle` detaches the task"]
pub struct JoinHandle<T> {
    task: LocalRef,
    /// Polls the task for its output as `T`, which its header's vtable does
    /// not know.
    poll_join: unsafe fn(*const Header, &mut Context<'_>) -> Poll<Result<T, JoinError>>,
}

impl<T> JoinHandle<T> {
    /// Cancels the task. Its future is dropped the next time the scheduler
    /// reaches it, and awaiting the handle then returns a cancelled
    /// [`JoinError`]. A finished task is left as it is.
    pub fn abort(&self) {
        self.task.abort();
    }

    /// Whether the task has finished, by completing, panicking or being
    /// cancelled.
    pub fn is_finished(&self) -> bool {
        self.task.is_finished()
    }

    /// A handle that aborts the task without awaiting it, which can be kept
    /// or given away while this handle awaits the output; see
    /// [`AbortHandle`].
    pub fn abort_handle(&self) -> AbortHandle {
        AbortHandle {
            task: self.task.clone(),
        }
    }

    /// The result of the task if it has finished, polled with a budget of
    /// its own: for a set that collects the task, which knows it has
    /// finished and spends a step of its own task's budget for the whole.
    pub(crate) fn finished_output(&mut self) -> Option<Result<T, JoinError>> {
        if !self.is_finished() {
            return None;
        }
        let poll = coop::budgeted(|| Pin::new(self).poll(&mut Context::from_waker(Waker::noop())));
        match poll {
            Poll::Ready(result) => Some(result),
            Poll::Pending => None,
        }
    }
}

impl<T> Future for JoinHandle<T> {
    type Output = Result<T, JoinError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: the handle's reference keeps the task alive, and the
        // function was made for the task's future, whose output is `T`.
        unsafe { (self.poll_join)(self.task.as_ptr(), cx) }
    }
}

impl<T> Drop for JoinHandle<T> {
    fn drop(&mut self) {
        // SAFETY: as for `abort`.
        unsafe { (self.task.header().vtable.detach)(self.task.as_ptr()) }
    }
}

impl<T> fmt::Debug for JoinHandle<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JoinHandle")
            .field("finished", &self.is_finished())
            .finish_non_exhaustive()
    }
}

/// Aborts a spawned task without awaiting its output; made by
/// [`JoinHandle::abort_handle`].
///
/// Clones abort the same task. Dropping an abort handle neither aborts the
/// task nor detaches it, as dropping the [`JoinHandle`] does: the task runs
/// on, and its output goes to the join handle, if there is one. A handle
/// keeps the task's memory until it is dropped. Like the join handle, it is
/// a reference from the task's own thread, counted without atomic
/// operations, and stays on that thread.
///
/// ```compile_fail
/// fn assert_send<T: Send>() {}
/// assert_send::<ruio_executor::AbortHandle>();
/// ```
pub struct AbortHandle {
    task: LocalRef,
}

impl AbortHandle {
    /// Cancels the task; see [`JoinHandle::abort`].
    pub fn abort(&self) {
        self.task.abort();
    }

    /// Whether the task has finished, by completing, panicking or being
    /// cancelled.
    pub fn is_finished(&self) -> bool {
        self.task.is_finished()
    }
}

impl Clone for AbortHandle {
    fn clone(&self) -> Self {
        Self {
            task: self.task.clone(),
        }
    }
}

impl fmt::Debug for AbortHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AbortHandle")
            .field("finished", &self.is_finished())
            .finish_non_exhaustive()
    }
}

/// Why a task did not produce its output.
pub struct JoinError {
    repr: Repr,
}

enum Repr {
    Cancelled,
    Panicked(Payload),
}

/// A panic's payload, which only ever leaves by value.
struct Payload(Box<dyn Any + Send>);

// SAFETY: the payload is reachable by reference only through
// `Payload::message`, which returns a reference to a `&'static str` or a
// `String`, both Sync; the rest of it only leaves by value, through
// `JoinError::into_panic`. Sharing a `Payload` never shares anything that is
// not Sync.
unsafe impl Sync for Payload {}

impl Payload {
    fn message(&self) -> Option<&str> {
        let payload = &*self.0;
        if let Some(message) = payload.downcast_ref::<&'static str>() {
            Some(message)
        } else {
            payload.downcast_ref::<String>().map(String::as_str)
        }
    }
}

impl JoinError {
    pub(crate) fn cancelled() -> Self {
        Self {
            repr: Repr::Cancelled,
        }
    }

    pub(crate) fn panicked(payload: Box<dyn Any + Send>) -> Self {
        Self {
            repr: Repr::Panicked(Payload(payload)),
        }
    }

    /// Whether the task was aborted, or its runtime shut down before it
    /// finished.
    pub fn is_cancelled(&self) -> bool {
        matches!(self.repr, Repr::Cancelled)
    }

    /// Whether the task panicked.
    pub fn is_panic(&self) -> bool {
        matches!(self.repr, Repr::Panicked(_))
    }

    /// The task's panic payload, for [`std::panic::resume_unwind`].
    ///
    /// # Panics
    ///
    /// If the task did not panic.
    pub fn into_panic(self) -> Box<dyn Any + Send> {
        self.try_into_panic()
            .expect("`JoinError::into_panic` on a task that did not panic")
    }

    /// The task's panic payload, or the error back if the task did not
    /// panic.
    ///
    /// # Errors
    ///
    /// If the task was cancelled.
    pub fn try_into_panic(self) -> Result<Box<dyn Any + Send>, JoinError> {
        match self.repr {
            Repr::Panicked(payload) => Ok(payload.0),
            Repr::Cancelled => Err(self),
        }
    }
}

impl fmt::Display for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.repr {
            Repr::Cancelled => f.write_str("task was cancelled"),
            Repr::Panicked(payload) => match payload.message() {
                Some(message) => write!(f, "task panicked: {message}"),
                None => f.write_str("task panicked"),
            },
        }
    }
}

impl fmt::Debug for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.repr {
            Repr::Cancelled => f.write_str("JoinError::Cancelled"),
            Repr::Panicked(payload) => f
                .debug_tuple("JoinError::Panicked")
                .field(&payload.message().unwrap_or("..."))
                .finish(),
        }
    }
}

impl Error for JoinError {}
