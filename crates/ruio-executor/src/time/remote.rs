//! Sleeps driven by an explicitly chosen runtime instead of the poller.

use std::fmt;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Weak};
use std::task::{Context, Poll, Waker, ready};
use std::time::{Duration, Instant};

use super::{deadline_after, sleep_until};
use crate::scheduler::Shared;
use crate::{Handle, RemoteJoinHandle};

impl Handle {
    /// Waits for `duration`, measured from this call, on this runtime's
    /// clock. See [`sleep_until`](Self::sleep_until).
    pub fn sleep(&self, duration: Duration) -> RemoteSleep {
        self.sleep_until(deadline_after(duration))
    }

    /// Waits for an absolute deadline on this runtime. The returned future
    /// can be polled on a plain thread, in a blocking job or by another
    /// executor; the owner must keep driving [`Runtime::block_on`](crate::Runtime::block_on).
    ///
    /// If the deadline has already elapsed at the first poll (or the first
    /// poll after a reset), no runtime is needed. Otherwise that poll queues
    /// one task to sleep on the owner's ordinary timing wheel. It creates
    /// no thread, independent kernel timer or process-wide timer setting.
    ///
    /// # Errors
    ///
    /// The wait returns [`io::ErrorKind::BrokenPipe`] if its runtime shuts
    /// down before delivering an armed timer, even if polled again after
    /// the deadline. An idle runtime is not closed: its timers make progress
    /// the next time it runs.
    pub fn sleep_until(&self, deadline: Instant) -> RemoteSleep {
        RemoteSleep {
            owner: Arc::downgrade(&self.shared),
            deadline,
            arm: None,
        }
    }
}

/// A resettable deadline on the wheel named by [`Handle::sleep_until`].
/// Moving or repolling it changes who is woken, not which wheel drives it.
/// It is `Send + Sync + Unpin` and does not keep the runtime alive.
///
/// Dropping it cancels a pending arm. The owner retires it on its next
/// turn; a wake already in flight may still reach the previous task.
#[must_use = "a remote sleep does nothing until polled"]
pub struct RemoteSleep {
    owner: Weak<Shared>,
    deadline: Instant,
    arm: Option<Arm>,
}

struct Arm {
    task: RemoteJoinHandle<()>,
    // The join wakes on expiry or shutdown. Reset also has to wake this
    // caller after discarding the join, without waiting for an owner turn.
    waker: Waker,
}

impl RemoteSleep {
    /// The instant this sleep waits for.
    pub fn deadline(&self) -> Instant {
        self.deadline
    }

    /// Whether the monotonic clock has reached the deadline.
    pub fn is_elapsed(&self) -> bool {
        Instant::now() >= self.deadline
    }

    /// Moves the deadline, including after the sleep completed. If armed,
    /// wakes the last poller to register the replacement on its next poll.
    pub fn reset(&mut self, deadline: Instant) {
        self.deadline = deadline;
        if let Some(waker) = self.disarm() {
            waker.wake();
        }
    }

    fn disarm(&mut self) -> Option<Waker> {
        let Arm { task, waker } = self.arm.take()?;
        // Detach the join before requesting cancellation, so cancellation
        // itself does not wake the old waiter. Detaching alone would leave
        // a possibly long timer running.
        let abort = task.abort_handle();
        drop(task);
        abort.abort();
        Some(waker)
    }
}

impl Future for RemoteSleep {
    type Output = io::Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let arm = match &mut this.arm {
            Some(arm) => {
                arm.waker.clone_from(cx.waker());
                arm
            }
            slot => {
                if Instant::now() >= this.deadline {
                    return Poll::Ready(Ok(()));
                }
                let owner = this.owner.upgrade().ok_or_else(closed)?;
                slot.insert(Arm {
                    waker: cx.waker().clone(),
                    task: Handle::new(owner).spawn(sleep_until(this.deadline)),
                })
            }
        };
        let result = ready!(Pin::new(&mut arm.task).poll(cx));
        this.arm = None;
        Poll::Ready(result.map_err(|err| {
            if err.is_cancelled() {
                closed()
            } else {
                io::Error::other(err)
            }
        }))
    }
}

fn closed() -> io::Error {
    io::Error::new(
        io::ErrorKind::BrokenPipe,
        "the timer's runtime has shut down",
    )
}

impl Drop for RemoteSleep {
    fn drop(&mut self) {
        drop(self.disarm());
    }
}

impl fmt::Debug for RemoteSleep {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteSleep")
            .field("deadline", &self.deadline)
            .field("armed", &self.arm.is_some())
            .finish_non_exhaustive()
    }
}
