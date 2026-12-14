//! One process-wide thread handles pending waits and abandoned children.
//! All actual waits are nonblocking and on owned children, never on SIGCHLD
//! or all children of the process.

use std::collections::BTreeMap;
use std::future::poll_fn;
use std::io;
use std::panic::{self, AssertUnwindSafe};
use std::process::{Child, ExitStatus};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::task::{Poll, Waker};
use std::thread;
use std::time::{Duration, Instant};

use super::ProcessQueue;
use crate::io::readiness_portable::interrupted;

/// Bound the delay if the process filter is unavailable, an exit event is
/// lost, or NOTE_EXIT arrives before waitpid can see a zombie on XNU. A
/// Linux kernel without `pidfd_open` has no filter to give, and every
/// child of its reaper is looked at this often.
const RETRY: Duration = Duration::from_millis(25);
// A normally functioning process filter needs no periodic waitpid loop.
// An occasional sweep also retires a lost notification or failed wakeup.
const SWEEP: Duration = Duration::from_secs(1);

#[derive(PartialEq)]
enum Phase {
    Running,
    Arming,
    Exited,
    Lost,
}

struct State {
    child: Child,
    phase: Phase,
    tracking: bool,
    waiter: Weak<Waker>,
}

impl State {
    fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        match self.phase {
            // Keep ownership of the PID until the worker can finish
            // installing its filter. It probes again immediately after.
            Phase::Arming => return Ok(None),
            Phase::Lost => return Err(io::Error::from_raw_os_error(libc::ECHILD)),
            Phase::Running | Phase::Exited => {}
        }
        // std caches the original wait status, including termination by
        // signal and core dump, and never waits on the PID again after it.
        let status = interrupted(|| self.child.try_wait());
        match &status {
            Ok(Some(_)) => self.phase = Phase::Exited,
            Err(err) if err.raw_os_error() == Some(libc::ECHILD) => self.phase = Phase::Lost,
            _ => {}
        }
        status
    }
}

pub(super) struct Process {
    pid: u32,
    // Kill and waitpid are serialized here. The worker's Arming phase
    // prevents PID reuse while it installs a watch without the lock.
    state: Mutex<State>,
    reaper: &'static Reaper,
}

impl Process {
    pub(super) fn new(child: Child, reaper: &'static Reaper) -> Self {
        Self {
            pid: child.id(),
            state: Mutex::new(State {
                child,
                phase: Phase::Running,
                tracking: false,
                waiter: Weak::new(),
            }),
            reaper,
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn id(&self) -> Option<u32> {
        matches!(self.lock().phase, Phase::Running | Phase::Arming).then_some(self.pid)
    }

    pub(super) fn try_wait(&self) -> io::Result<Option<ExitStatus>> {
        self.lock().try_wait()
    }

    pub(super) fn start_kill(&self) -> io::Result<()> {
        let mut state = self.lock();
        if state.try_wait()?.is_some() {
            return Ok(());
        }
        match state.child.kill() {
            Err(err) if err.raw_os_error() == Some(libc::ESRCH) => Ok(()),
            result => result,
        }
    }

    pub(super) async fn wait(self: &Arc<Self>) -> io::Result<ExitStatus> {
        // The future alone keeps its task alive. Cancellation can release
        // it without changing the reaper's ownership of the child.
        let mut waker: Option<Arc<Waker>> = None;
        poll_fn(|cx| {
            let owner = match &mut waker {
                Some(old) if old.will_wake(cx.waker()) => old,
                slot => slot.insert(Arc::new(cx.waker().clone())),
            };
            let mut state = self.lock();
            if let Some(status) = state.try_wait()? {
                return Poll::Ready(Ok(status));
            }
            state.waiter = Arc::downgrade(owner);
            self.ensure_tracked(&mut state);
            Poll::Pending
        })
        .await
    }

    pub(super) fn track(self: &Arc<Self>) {
        self.ensure_tracked(&mut self.lock());
    }

    fn ensure_tracked(self: &Arc<Self>, state: &mut State) {
        if state.phase == Phase::Running && !state.tracking {
            state.tracking = true;
            self.reaper.adopt(Arc::clone(self));
        }
    }

    /// Has `watch` put the child under a queue's watch, unreaped
    /// meanwhile, and returns what the queue handed back for it, if the
    /// queue took the watch.
    fn arm<W>(&self, watch: impl FnOnce(u32) -> io::Result<W>) -> Option<W> {
        {
            let mut state = self.lock();
            if state.phase != Phase::Running {
                return None;
            }
            state.phase = Phase::Arming;
        }
        // Process-filter registration can wait for a concurrent exec on
        // XNU. Do not hold the caller's lock across the syscall.
        // No deletion by numeric ID: exit retires the one-shot filter,
        // and the pid can be recycled as soon as waitpid returns.
        let watch = watch(self.pid).ok();
        self.lock().phase = Phase::Running;
        watch
    }

    /// Reap if possible and return whether the tracking slot can retire.
    fn reap(&self) -> bool {
        let (done, waiter) = {
            let mut state = self.lock();
            if let Ok(None) = state.try_wait() {
                return false;
            }
            (
                state.phase != Phase::Running,
                std::mem::take(&mut state.waiter),
            )
        };
        if let Some(waker) = waiter.upgrade() {
            // A caller's waker must not take down the shared reaper.
            let _ = panic::catch_unwind(AssertUnwindSafe(move || waker.wake_by_ref()));
        }
        done
    }
}

pub(super) struct Reaper {
    queue: Option<ProcessQueue>,
    incoming: Mutex<Vec<Arc<Process>>>,
    available: Condvar,
}

impl Reaper {
    pub(super) fn get() -> io::Result<&'static Self> {
        static REAPER: OnceLock<Arc<Reaper>> = OnceLock::new();
        static START: Mutex<()> = Mutex::new(());
        if let Some(reaper) = REAPER.get() {
            return Ok(reaper);
        }
        let _start = START.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(reaper) = REAPER.get() {
            return Ok(reaper);
        }
        let reaper = Arc::new(Self {
            queue: ProcessQueue::new().ok(),
            incoming: Mutex::new(Vec::new()),
            available: Condvar::new(),
        });
        let worker = Arc::clone(&reaper);
        thread::Builder::new()
            .name("ruio-reaper".into())
            .spawn(move || worker.run())?;
        Ok(REAPER.get_or_init(|| reaper))
    }

    fn adopt(&self, child: Arc<Process>) {
        self.incoming
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(child);
        self.available.notify_one();
        if let Some(queue) = &self.queue {
            // The bounded retry also covers a failed trigger.
            let _ = queue.wake();
        }
    }

    fn run(&self) {
        // Each child a queue watches, with what the queue handed back for
        // the watch, which is let go of as the child's entry goes.
        let mut watched = BTreeMap::new();
        let mut retrying: Vec<Arc<Process>> = Vec::new();
        let mut batch = Vec::new();
        let mut sweep = Instant::now() + SWEEP;
        let mut retry = Instant::now();
        loop {
            {
                let incoming = self.incoming.lock().unwrap_or_else(PoisonError::into_inner);
                let mut incoming = if watched.is_empty() && retrying.is_empty() {
                    let incoming = self
                        .available
                        .wait_while(incoming, |incoming| incoming.is_empty())
                        .unwrap_or_else(PoisonError::into_inner);
                    sweep = Instant::now() + SWEEP;
                    incoming
                } else {
                    incoming
                };
                std::mem::swap(&mut *incoming, &mut batch);
            }
            for child in batch.drain(..) {
                let queue = self.queue.as_ref();
                let watch = queue.and_then(|queue| child.arm(|pid| queue.watch(pid)));
                // Register before checking. This also handles exit before
                // registration and an arm that fails with ESRCH.
                if !child.reap() {
                    match watch {
                        Some(watch) => {
                            watched.insert(child.pid, (child, watch));
                        }
                        None => retrying.push(child),
                    }
                }
            }
            let now = Instant::now();
            if now >= sweep {
                watched.retain(|_, (child, _)| !child.reap());
                sweep = now + SWEEP;
            }
            if !retrying.is_empty() && now >= retry {
                retrying.retain(|child| !child.reap());
                retry = now + RETRY;
            }
            if watched.is_empty() && retrying.is_empty() {
                // The arm/recheck path can reap without taking a queued
                // notification. Discard those before parking when idle.
                if let Some(queue) = &self.queue {
                    queue.drain();
                }
                continue;
            }
            let next = if retrying.is_empty() {
                sweep
            } else {
                retry.min(sweep)
            };
            let timeout = next.saturating_duration_since(Instant::now());
            let Some(queue) = &self.queue else {
                thread::sleep(timeout);
                continue;
            };
            let events = queue.wait(timeout, |pid| {
                // Only probe a std child that we own. A stale PID hint
                // cannot reap an unrelated child, nor supply its status.
                if let Some((child, _)) = watched.remove(&pid)
                    && !child.reap()
                {
                    retrying.push(child);
                }
            });
            if events.is_err_and(|err| err.kind() != io::ErrorKind::Interrupted) {
                thread::sleep(RETRY);
            }
        }
    }
}
