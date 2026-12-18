#![cfg_attr(
    ruio_kqueue,
    doc = "Unix signals delivered to tasks on macOS, iOS and watchOS."
)]
#![cfg_attr(
    ruio_epoll,
    doc = "Unix signals delivered to tasks on Linux with the epoll engine."
)]
//!
//! A process-wide handler records the arrival and nudges one dispatcher
//! through a nonblocking pipe. The dispatcher, not the handler, wakes tasks.
//! Once installed the handler stays installed, even when the last listener
//! drops. A new listener sees only signals delivered after it subscribes.
//! Custom handlers are chained with their mask and calling convention.
//! Do not concurrently replace the action for a signal being installed.

use std::fmt;
use std::future::poll_fn;
use std::io::{self, Read as _};
use std::mem;
use std::os::fd::{AsRawFd, RawFd};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr;
use std::sync::atomic::{AtomicI32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock, PoisonError};
use std::task::{Context, Poll};
use std::thread;

use libc::c_int;
use ruio_executor::sync::watch;

#[path = "unix.rs"]
mod unix;
// The tables below have a place for each signal the system has, and the
// word of pending kinds a bit, by `SignalKind::index`.
use unix::SIGNALS;
pub use unix::SignalKind;

static EVENT: AtomicI32 = AtomicI32::new(-1);
static PENDING: AtomicU64 = AtomicU64::new(0);
static GENERATION: [AtomicU64; SIGNALS] = [const { AtomicU64::new(0) }; SIGNALS];
static PREVIOUS: [AtomicUsize; SIGNALS] = [const { AtomicUsize::new(libc::SIG_DFL) }; SIGNALS];
static FLAGS: [AtomicI32; SIGNALS] = [const { AtomicI32::new(0) }; SIGNALS];
static SENDERS: [OnceLock<watch::Sender<()>>; SIGNALS] = [const { OnceLock::new() }; SIGNALS];
static INSTALL: Mutex<()> = Mutex::new(());

/// Where the calling thread's `errno` is.
#[cfg(target_os = "linux")]
fn errno_location() -> *mut c_int {
    // SAFETY: the call takes nothing, and returns the thread's own place
    // for the number.
    unsafe { libc::__errno_location() }
}

/// Where the calling thread's `errno` is.
#[cfg(target_os = "android")]
fn errno_location() -> *mut c_int {
    // SAFETY: the call takes nothing, and returns the thread's own place
    // for the number.
    unsafe { libc::__errno() }
}

/// Where the calling thread's `errno` is.
#[cfg(any(target_os = "macos", target_os = "ios", target_os = "watchos"))]
fn errno_location() -> *mut c_int {
    // SAFETY: the call takes nothing, and returns the thread's own place
    // for the number.
    unsafe { libc::__error() }
}

fn start() -> io::Result<()> {
    static PIPE: OnceLock<io::PipeWriter> = OnceLock::new();
    if PIPE.get().is_some() {
        return Ok(());
    }
    // Called with INSTALL held. Both ends from io::pipe are close-on-exec.
    let (read, write) = io::pipe()?;
    let fd = write.as_raw_fd();
    let on: c_int = 1;
    // SAFETY: FIONBIO reads one initialized int and the writer is live.
    if unsafe { libc::ioctl(fd, libc::FIONBIO, &raw const on) } == -1 {
        return Err(io::Error::last_os_error());
    }
    thread::Builder::new()
        .name("ruio-signal".into())
        .spawn(move || dispatch(read))?;
    PIPE.get_or_init(|| write);
    EVENT.store(fd, Ordering::Release);
    Ok(())
}

fn dispatch(mut pipe: io::PipeReader) {
    let mut bytes = [0u8; 64];
    loop {
        match pipe.read(&mut bytes) {
            Ok(0) => return,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => return,
            Ok(_) => {}
        }
        let mut bits = PENDING.swap(0, Ordering::AcqRel);
        while bits != 0 {
            let index = bits.trailing_zeros() as usize;
            bits &= bits - 1;
            if let Some(sender) = SENDERS[index].get() {
                // A foreign waker is application code. It must not take
                // down the dispatcher or close the handler's pipe.
                let _ = catch_unwind(AssertUnwindSafe(|| sender.send_replace(())));
            }
        }
    }
}

/// Installs [`handler`] for the signal whose index is `index`, starting
/// the dispatcher it writes to first, if none runs: but only once the
/// signal is found to be one whose action can be replaced, so that a
/// refusal leaves no thread behind. Called with INSTALL held.
fn install(index: usize) -> io::Result<()> {
    let signum = SignalKind::of_index(index).as_raw_value();
    // SAFETY: initialized storage for querying a sigaction.
    let mut previous = unsafe { mem::zeroed::<libc::sigaction>() };
    // SAFETY: null queries the current action, writing it into previous.
    if unsafe { libc::sigaction(signum, ptr::null(), &mut previous) } == -1 {
        return Err(io::Error::last_os_error());
    }
    if previous.sa_flags & libc::SA_RESETHAND != 0
        || (signum == libc::SIGCHLD && previous.sa_sigaction == libc::SIG_IGN)
    {
        // Chaining cannot implement a one-shot action or turn explicit
        // SIGCHLD ignore into a handler without changing auto-reaping.
        return Err(io::ErrorKind::Unsupported.into());
    }
    start()?;
    PREVIOUS[index].store(previous.sa_sigaction, Ordering::Relaxed);
    FLAGS[index].store(previous.sa_flags, Ordering::Release);
    let custom = !matches!(previous.sa_sigaction, libc::SIG_DFL | libc::SIG_IGN);
    // The previous action with this handler in its place: its mask, and
    // whatever else a system keeps in one.
    let mut action = previous;
    action.sa_sigaction = handler as extern "C" fn(_, _, _) as usize;
    action.sa_flags = (if custom {
        previous.sa_flags
    } else {
        previous.sa_flags | libc::SA_RESTART
    }) | libc::SA_SIGINFO;
    // SAFETY: the action uses the SA_SIGINFO ABI, with a valid signal mask.
    if unsafe { libc::sigaction(signum, &action, ptr::null_mut()) } == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

extern "C" fn handler(n: c_int, info: *mut libc::siginfo_t, ctx: *mut libc::c_void) {
    let errno = errno_location();
    // SAFETY: errno is initialized for the interrupted thread.
    let saved = unsafe { *errno };
    let i = (n - 1) as usize;
    let bit = 1 << i;
    GENERATION[i].fetch_add(1, Ordering::Release);
    if PENDING.fetch_or(bit, Ordering::Release) & bit == 0 {
        let fd: RawFd = EVENT.load(Ordering::Acquire);
        loop {
            // SAFETY: fd is a permanently owned nonblocking pipe; the
            // single byte is initialized and static. EAGAIN means it
            // already contains a wakeup.
            if unsafe { libc::write(fd, b"s".as_ptr().cast(), 1) } != -1
                // SAFETY: same thread-local errno, immediately after write.
                || unsafe { *errno } != libc::EINTR
            {
                break;
            }
        }
    }
    // SAFETY: restore errno before forwarding to an application's handler.
    unsafe { *errno = saved };
    let flags = FLAGS[i].load(Ordering::Acquire);
    let prior = PREVIOUS[i].load(Ordering::Relaxed);
    if matches!(prior, libc::SIG_DFL | libc::SIG_IGN) {
        return;
    }
    if flags & libc::SA_SIGINFO != 0 {
        // SAFETY: sigaction returned this SA_SIGINFO function for n.
        let f: extern "C" fn(c_int, *mut libc::siginfo_t, *mut libc::c_void) =
            unsafe { mem::transmute(prior) };
        f(n, info, ctx);
    } else {
        // SAFETY: sigaction returned this one-argument handler for n.
        let f: extern "C" fn(c_int) = unsafe { mem::transmute(prior) };
        f(n);
    }
}

/// Listens for arrivals of `kind` from now on. Requires no ruio runtime.
#[cfg_attr(
    ruio_kqueue,
    doc = "Fault, uncatchable and job-control stop signals are not supported."
)]
#[cfg_attr(
    ruio_epoll,
    doc = "The signals that cannot be caught, `SIGKILL` and `SIGSTOP`, and those of a
fault, `SIGSEGV`, `SIGBUS`, `SIGILL` and `SIGFPE`, are not supported, as on
the io_uring build."
)]
/// A one-shot previous handler, or explicit SIGCHLD ignore, is not replaced.
pub fn signal(kind: SignalKind) -> io::Result<Signal> {
    let index = kind.index()?;
    let channel = match SENDERS[index].get() {
        Some(channel) => channel,
        None => {
            let _guard = INSTALL.lock().unwrap_or_else(PoisonError::into_inner);
            if SENDERS[index].get().is_none() {
                install(index)?;
            }
            SENDERS[index].get_or_init(|| watch::channel(()).0)
        }
    };
    let arrivals = channel.subscribe();
    // The snapshot, not a lagging dispatcher wakeup, is the subscription
    // boundary. An old wake can never become a new signal.
    Ok(Signal {
        index,
        arrivals,
        seen: GENERATION[index].load(Ordering::Acquire),
    })
}

/// Waits for the next SIGINT. The subscription starts on the first poll.
pub async fn ctrl_c() -> io::Result<()> {
    signal(SignalKind::interrupt())?.recv().await;
    Ok(())
}

/// A coalescing subscription to one kind of Unix signal.
#[must_use = "a signal listener has to be received"]
pub struct Signal {
    /// The kind's place in the tables, as `SignalKind::index` gave it.
    index: usize,
    arrivals: watch::Receiver<()>,
    /// How many of the kind's arrivals the listener has received.
    seen: u64,
}

impl Signal {
    /// The subscribed kind.
    pub fn kind(&self) -> SignalKind {
        SignalKind::of_index(self.index)
    }

    /// Receives an arrival, coalescing multiple pending signals into one.
    pub async fn recv(&mut self) -> Option<()> {
        poll_fn(|cx| self.poll_recv(cx)).await
    }

    /// Polls for an arrival without relying on the registering runtime.
    pub fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<()>> {
        loop {
            let latest = GENERATION[self.index].load(Ordering::Acquire);
            if latest != self.seen {
                self.seen = latest;
                return Poll::Ready(Some(()));
            }
            match self.arrivals.poll_changed(cx) {
                Poll::Ready(Ok(())) => continue,
                Poll::Ready(Err(_)) => return Poll::Ready(None),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

impl fmt::Debug for Signal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Signal")
            .field("kind", &self.kind())
            .finish_non_exhaustive()
    }
}
