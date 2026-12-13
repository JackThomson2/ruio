//! Waiting for portable I/O on the polling executor's reactor.
//!
//! When a nonblocking call would have to wait outside ruio, the descriptor
//! can register with a [`Reactor`] such as `ruio_compat::TokioReactor`.
//! The call is retried under that reactor's readiness. Where there is no
//! applicable reactor, the wait can fall back to a configured foreign
//! ring, epoll instance, kqueue or Windows completion port.
//!
//! A registration is the reactor's to make, as is what waits on it:
//! [`Registration::poll_io`] keeps one task each way, as a poll-based
//! reactor does. Many tasks can wait on a descriptor of ruio's, as each
//! read or accept of a shared one does, so ruio gives the reactor a waker
//! of its own each way, which wakes every task that waits so.

use std::fmt;
use std::io;
use std::mem;
#[cfg(unix)]
use std::os::fd::BorrowedFd as Borrowed;
#[cfg(windows)]
use std::os::windows::io::BorrowedSocket as Borrowed;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::task::{Context, Poll, Wake, Waker};

use crate::facade::atomic::{AtomicU64, Ordering};
use crate::facade::{Mutex as WaiterMutex, MutexGuard as WaiterGuard};

// The engine's runtime on a thread, whose `current` says whether one runs
// there: the `io` module that includes this file names it for its engine.
use super::Native;
use super::portable::Interest;

#[cfg(unix)]
#[path = "foreign/unix.rs"]
mod platform;
#[cfg(windows)]
#[path = "foreign/windows.rs"]
mod platform;
pub(crate) use platform::level;

/// An executor's reactor, used by portable sockets and listeners (and on
/// Unix, child pipes) on that executor's threads. See [`set_foreign_reactor`].
pub trait Reactor: Send + Sync {
    /// Registers a nonblocking descriptor (a socket on Windows) for
    /// readiness both ways. Return `None` on threads the reactor does not
    /// serve. Registration of one descriptor is serialized; do not wait
    /// recursively on that descriptor while registering it.
    ///
    /// The descriptor stays open for as long as the registration lives:
    /// ruio drops the registration before it closes the descriptor, or hands
    /// it to its owner.
    ///
    /// # Errors
    ///
    /// A refusal is cached for this descriptor. Its waits then use the
    /// engine's fallback, or fail as unsupported if it has none.
    fn register(&self, fd: Borrowed<'_>) -> Option<io::Result<Box<dyn Registration>>>;
}

/// A descriptor registered with a [`Reactor`].
pub trait Registration: Send + Sync {
    /// Whether a task polled on the calling thread can wait on the reactor:
    /// a thread of the executor's, which runs it. Asked as a wait begins,
    /// once [`poll_io`](Registration::poll_io) has found the descriptor not
    /// ready; elsewhere the engine must find another place to wait.
    fn is_current(&self) -> bool;

    /// Makes `call`, a nonblocking system call on the descriptor, once the
    /// reactor says the descriptor may be ready for `interest`, readable or
    /// writable, and is `Pending` until it does, having kept `cx`'s waker to
    /// wake then: only the latest poll's each way, as a poll-based reactor
    /// keeps it. The output is the call's.
    ///
    /// A call that fails with [`io::ErrorKind::WouldBlock`] found the
    /// readiness gone: the reactor forgets it, and waits for more. One that
    /// moves fewer than `len` bytes has drained the descriptor, or filled
    /// it, and the reactor forgets the readiness too, but the call's output
    /// stands; a `len` of 0 is a call that moves no bytes.
    fn poll_io(
        &self,
        cx: &mut Context<'_>,
        interest: Interest,
        len: usize,
        call: &mut dyn FnMut() -> io::Result<usize>,
    ) -> Poll<io::Result<usize>>;
}

/// The foreign reactor, if one is set.
static REACTOR: Mutex<Option<&'static dyn Reactor>> = Mutex::new(None);

fn setting() -> MutexGuard<'static, Option<&'static dyn Reactor>> {
    REACTOR.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Installs the process's foreign reactor, replacing any previous setting.
/// A thread running a ruio runtime still uses its native engine.
///
/// A descriptor is registered with the reactor as it first waits on one of
/// those threads, and keeps the registration until it closes or is handed
/// back to the caller, even should the setting change.
///
/// ```no_run
/// # fn configure(reactor: &'static dyn ruio::io::Reactor) {
/// ruio::io::set_foreign_reactor(reactor);
/// # }
/// ```
pub fn set_foreign_reactor(reactor: &'static dyn Reactor) {
    *setting() = Some(reactor);
}

/// Removes the setting for descriptors not yet registered. Existing
/// registrations are unaffected; see [`set_foreign_reactor`].
pub fn clear_foreign_reactor() {
    *setting() = None;
}

/// The foreign reactor, if one is set; see [`set_foreign_reactor`].
pub fn foreign_reactor() -> Option<&'static dyn Reactor> {
    *setting()
}

/// What a descriptor has of the foreign reactor: nothing yet, or its
/// registration, or the reactor's refusal, made as it first waited on one
/// of the reactor's threads.
pub(crate) struct Foreign {
    state: OnceLock<State>,
    installing: Mutex<()>,
}

enum State {
    Registered(Registered),
    /// The reactor refused the descriptor.
    Refused,
}

impl Foreign {
    pub(crate) const fn new() -> Self {
        Self {
            state: OnceLock::new(),
            installing: Mutex::new(()),
        }
    }

    /// The registration to wait with on this thread, where no runtime of
    /// ruio's runs: the descriptor `fd`'s, made now with the foreign reactor
    /// if it has none, should the reactor take it from this thread.
    pub(crate) fn here(&self, fd: Borrowed<'_>) -> Option<&Registered> {
        if Native::current().is_some() {
            return None;
        }
        let state = match self.state.get() {
            Some(state) => state,
            None => {
                let reactor = foreign_reactor()?;
                self.install(|| reactor.register(fd))?
            }
        };
        match state {
            State::Registered(registered) => Some(registered),
            State::Refused => None,
        }
    }

    /// A readiness hint from a foreign reactor is confirmed by a level
    /// poll on the original descriptor. WouldBlock clears a stale edge.
    pub(crate) fn poll_level(
        &self,
        fd: Borrowed<'_>,
        cx: &mut Context<'_>,
        subscription: &mut Subscription,
        interest: Interest,
        events: u32,
    ) -> Option<Poll<io::Result<u32>>> {
        let result = self.here(fd).and_then(|registration| {
            registration.poll_call(
                || subscription.subscribe(cx.waker()),
                interest,
                0,
                || level(&fd, events),
                |n| *n,
            )
        });
        if !matches!(result, Some(Poll::Pending)) {
            subscription.clear();
        }
        result.map(|poll| poll.map_ok(|bits| bits as u32))
    }

    fn install(
        &self,
        register: impl FnOnce() -> Option<io::Result<Box<dyn Registration>>>,
    ) -> Option<&State> {
        // Register only once, not just publish once: two candidates for
        // the same fd can replace or deregister one another's filters.
        // A thread outside the reactor returns None without filling the cell.
        let _guard = self
            .installing
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(state) = self.state.get() {
            return Some(state);
        }
        let state = match register()? {
            Ok(registration) => State::Registered(Registered::new(registration)),
            Err(_) => State::Refused,
        };
        Some(self.state.get_or_init(|| state))
    }
}

impl fmt::Debug for Foreign {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = match self.state.get() {
            None => "none",
            Some(State::Registered(_)) => "registered",
            Some(State::Refused) => "refused",
        };
        f.write_str(state)
    }
}

/// A descriptor's registration with the foreign reactor, and the tasks
/// waiting on it each way.
pub(crate) struct Registered {
    registration: Box<dyn Registration>,
    read: Waiters,
    write: Waiters,
}

impl Registered {
    fn new(registration: Box<dyn Registration>) -> Self {
        Self {
            registration,
            read: Waiters::new(),
            write: Waiters::new(),
        }
    }

    /// Return the syscall's actual output (which need not be a count).
    /// In particular, never mark bytes initialized on the strength of a
    /// count supplied by an external implementation of the safe trait.
    pub(crate) fn poll_call<T>(
        &self,
        subscribe: impl FnOnce() -> Task,
        interest: Interest,
        len: usize,
        mut call: impl FnMut() -> io::Result<T>,
        moved: impl Fn(&T) -> usize,
    ) -> Option<Poll<io::Result<T>>> {
        let waiters = if interest.is_writable() {
            &self.write
        } else {
            &self.read
        };
        let wakes = waiters.tasks.wakes();
        let mut fan_out = Context::from_waker(&waiters.waker);
        let mut made = None;
        let polled = self
            .registration
            .poll_io(&mut fan_out, interest, len, &mut || {
                let output = match &made {
                    Some(output) => output,
                    None => made.insert(call()?),
                };
                Ok(moved(output))
            });
        if let Some(output) = made {
            return Some(Poll::Ready(Ok(output)));
        }
        match polled {
            Poll::Ready(Ok(_)) => Some(Poll::Ready(Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "reactor reported success without a completed call",
            )))),
            Poll::Ready(Err(err)) => Some(Poll::Ready(Err(err))),
            Poll::Pending if self.registration.is_current() => {
                waiters.tasks.wait(subscribe(), wakes);
                Some(Poll::Pending)
            }
            // Woken, the reactor would find no task waiting: the reactor's
            // waker it keeps wakes nobody.
            Poll::Pending => None,
        }
    }
}

/// The tasks waiting on a registration one way, and the waker the reactor
/// keeps for them, which wakes them all.
struct Waiters {
    tasks: Arc<Tasks>,
    waker: Waker,
}

impl Waiters {
    fn new() -> Self {
        let tasks = Arc::new(Tasks {
            waiting: WaiterMutex::new(Waiting::default()),
            wakes: AtomicU64::new(0),
        });
        let waker = Waker::from(Arc::clone(&tasks));
        Self { tasks, waker }
    }
}

/// The tasks waiting one way, which the reactor's wake wakes, all of them.
struct Tasks {
    waiting: WaiterMutex<Waiting>,
    /// How many times the reactor has woken them, so that a task that comes
    /// to wait just after a wake knows it missed one.
    wakes: AtomicU64,
}

/// A pending readiness operation alone owns its task. Replacing its
/// waker or dropping the operation invalidates only its subscription.
#[derive(Debug, Default)]
pub(crate) struct Subscription(Option<Arc<Waker>>);

impl Subscription {
    pub(crate) fn subscribe(&mut self, waker: &Waker) -> Task {
        let owner = match &mut self.0 {
            Some(old) if old.will_wake(waker) => old,
            slot => slot.insert(Arc::new(waker.clone())),
        };
        Task::Operation(Arc::downgrade(owner))
    }

    pub(crate) fn clear(&mut self) {
        self.0 = None;
    }

    #[cfg(any(ruio_epoll, ruio_kqueue))]
    pub(crate) fn is_pending(&self) -> bool {
        self.0.is_some()
    }
}

pub(crate) enum Task {
    Operation(Weak<Waker>),
    #[cfg(not(any(ruio_epoll, ruio_kqueue)))]
    Transfer(Waker),
}

impl Task {
    fn same(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Operation(a), Self::Operation(b)) => a.ptr_eq(b),
            #[cfg(not(any(ruio_epoll, ruio_kqueue)))]
            (Self::Transfer(a), Self::Transfer(b)) => a.will_wake(b),
            #[cfg(not(any(ruio_epoll, ruio_kqueue)))]
            _ => false,
        }
    }

    fn expired(&self) -> bool {
        matches!(self, Self::Operation(waker) if waker.strong_count() == 0)
    }

    fn notify(self) {
        match self {
            Self::Operation(task) => {
                if let Some(waker) = task.upgrade() {
                    waker.wake_by_ref();
                }
            }
            #[cfg(not(any(ruio_epoll, ruio_kqueue)))]
            Self::Transfer(waker) => waker.wake(),
        }
    }
}

/// Keep the first subscriber inline; most descriptors have only one.
#[derive(Default)]
struct Waiting {
    first: Option<Task>,
    rest: Vec<Task>,
}

impl Tasks {
    fn lock(&self) -> WaiterGuard<'_, Waiting> {
        self.waiting.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// How many times the reactor has woken the tasks: read before the poll
    /// that leaves the reactor's waker with it.
    fn wakes(&self) -> u64 {
        // SeqCst: ordered with the wake's increment and the waiting tasks'
        // lock, as `wait` says.
        self.wakes.load(Ordering::SeqCst)
    }

    /// Subscribe after a poll, or wake the task now if a notification
    /// arrived between that poll and the subscription.
    fn wait(&self, task: Task, wakes: u64) {
        let mut waiting = self.lock();
        // A wake increments before taking this lock. Either we see it
        // here, or it will find the subscriber we are about to install.
        if self.wakes.load(Ordering::SeqCst) != wakes {
            drop(waiting);
            task.notify();
            return;
        }
        if waiting
            .first
            .iter()
            .chain(&waiting.rest)
            .any(|w| w.same(&task))
        {
            return;
        }
        waiting.rest.retain(|w| !w.expired());
        if waiting.first.as_ref().is_none_or(Task::expired) {
            waiting.first = Some(task);
        } else {
            waiting.rest.push(task);
        }
    }
}

impl Wake for Tasks {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        // SeqCst: see `wait`.
        self.wakes.fetch_add(1, Ordering::SeqCst);
        let Waiting { first, rest } = mem::take(&mut *self.lock());
        // Woken once the lock is released: waking runs code of its own.
        for task in first.into_iter().chain(rest) {
            task.notify();
        }
    }
}

#[cfg(all(test, ruio_loom))]
#[path = "foreign/loom_tests.rs"]
mod loom_tests;

#[cfg(all(test, not(ruio_loom)))]
mod tests {
    use std::sync::Barrier;
    use std::thread;

    use super::*;

    #[test]
    fn replacing_or_dropping_a_subscription_leaves_other_waiters_alone() {
        #[derive(Default)]
        struct Count(AtomicU64);
        impl Wake for Count {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }

        let waiters = Waiters::new();
        let old = Arc::<Count>::default();
        let new = Arc::<Count>::default();
        let (mut read, mut sibling) = (Subscription::default(), Subscription::default());
        let wakes = waiters.tasks.wakes();
        for wait in [&mut read, &mut sibling] {
            waiters
                .tasks
                .wait(wait.subscribe(&Waker::from(old.clone())), wakes);
        }
        waiters
            .tasks
            .wait(read.subscribe(&Waker::from(new.clone())), wakes);
        drop(sibling);
        assert_eq!(
            Arc::strong_count(&old),
            1,
            "registration retained an obsolete task"
        );
        waiters.waker.wake_by_ref();
        assert_eq!(old.0.load(Ordering::Relaxed), 0);
        assert_eq!(new.0.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn registration_is_serialized_but_an_unhandled_thread_can_retry() {
        let cache = Foreign::new();
        assert!(cache.install(|| None).is_none());

        let entrants = Barrier::new(8);
        let installs = AtomicU64::new(0);
        thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    entrants.wait();
                    let state = cache.install(|| {
                        installs.fetch_add(1, Ordering::Relaxed);
                        thread::yield_now();
                        Some(Err(io::ErrorKind::Unsupported.into()))
                    });
                    assert!(matches!(state, Some(State::Refused)));
                });
            }
        });
        assert_eq!(installs.load(Ordering::Relaxed), 1);
    }

    struct Miscount;

    impl Registration for Miscount {
        fn is_current(&self) -> bool {
            true
        }

        fn poll_io(
            &self,
            _: &mut Context<'_>,
            _: Interest,
            _: usize,
            call: &mut dyn FnMut() -> io::Result<usize>,
        ) -> Poll<io::Result<usize>> {
            call()?;
            call()?;
            Poll::Ready(Ok(usize::MAX))
        }
    }

    #[test]
    fn only_the_syscall_can_supply_a_read_count() {
        let registration = Registered::new(Box::new(Miscount));
        let mut calls = 0;
        let result = registration.poll_call(
            || panic!("a completed call must not wait"),
            Interest::READABLE,
            128,
            || {
                calls += 1;
                Ok(7)
            },
            |n| *n,
        );
        assert!(matches!(result, Some(Poll::Ready(Ok(7)))));
        assert_eq!(calls, 1);
    }
}
