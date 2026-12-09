//! Timed calls on an open file that must run on a blocking worker.

use std::fmt;
use std::io;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use ruio_executor::blocking::BlockingHandle;
use ruio_executor::time::{self, Sleep};

use super::File;

#[derive(Clone, Copy, Debug)]
pub(super) enum Call {
    SyncAll,
    SyncData,
    #[cfg(any(target_os = "macos", target_os = "ios", target_os = "watchos"))]
    SyncBarrier,
    SetLen(u64),
    Allocate(u64, u64),
}

/// A blocking-pool operation such as [`File::set_len`]. The call starts
/// when first polled. Dropping a submitted call does not stop the worker.
#[must_use = "futures do nothing unless polled"]
pub struct FileCall<'a, F = File> {
    state: State,
    timeout: Option<Duration>,
    _file: PhantomData<&'a F>,
}

enum State {
    Unstarted(Arc<std::fs::File>, Call),
    Running(BlockingHandle<io::Result<()>>, Option<Sleep>),
    Finished,
}

impl<F> FileCall<'_, F> {
    pub(super) fn new(file: Arc<std::fs::File>, call: Call) -> Self {
        Self {
            state: State::Unstarted(file, call),
            timeout: None,
            _file: PhantomData,
        }
    }

    /// Reports `TimedOut` if the call has not finished `duration` after
    /// it starts. The worker may still modify the file after timeout.
    /// Has no effect once the call has started.
    pub fn timeout(mut self, duration: Duration) -> Self {
        if matches!(self.state, State::Unstarted(..)) {
            self.timeout = Some(duration);
        }
        self
    }
}

impl<F> Future for FileCall<'_, F> {
    type Output = io::Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        loop {
            match &mut this.state {
                State::Unstarted(file, call) => {
                    let file = Arc::clone(file);
                    let call = *call;
                    let job = ruio_executor::spawn_blocking(move || match call {
                        Call::SyncAll => file.sync_all(),
                        Call::SyncData => file.sync_data(),
                        #[cfg(any(target_os = "macos", target_os = "ios", target_os = "watchos"))]
                        Call::SyncBarrier => super::barrier(&file),
                        Call::SetLen(len) => file.set_len(len),
                        Call::Allocate(offset, len) => super::allocate(&file, offset, len),
                    });
                    this.state = State::Running(job, this.timeout.map(time::sleep));
                }
                State::Running(job, timer) => {
                    let result = if let Poll::Ready(done) = Pin::new(job).poll(cx) {
                        done.map_err(io::Error::other).and_then(|done| done)
                    } else if let Some(timer) = timer
                        && Pin::new(timer).poll(cx).is_ready()
                    {
                        Err(io::ErrorKind::TimedOut.into())
                    } else {
                        return Poll::Pending;
                    };
                    this.state = State::Finished;
                    return Poll::Ready(result);
                }
                State::Finished => panic!("a file's call polled after it completed"),
            }
        }
    }
}

impl<F> fmt::Debug for FileCall<'_, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = match &self.state {
            State::Unstarted(_, call) => format!("{call:?}, not started"),
            State::Running(..) => "running".to_owned(),
            State::Finished => "finished".to_owned(),
        };
        f.debug_struct("FileCall").field("state", &state).finish()
    }
}

/// The future of [`File::sync_all`].
pub type SyncAll<'a> = FileCall<'a>;
/// The future of [`File::sync_data`].
pub type SyncData<'a> = FileCall<'a>;
/// The future of [`File::sync_barrier`].
#[cfg(any(target_os = "macos", target_os = "ios", target_os = "watchos"))]
pub type SyncBarrier<'a> = FileCall<'a>;
/// The future of [`File::set_len`].
pub type SetLen<'a> = FileCall<'a>;
