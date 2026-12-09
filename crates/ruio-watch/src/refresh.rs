//! Hand one watchOS refresh grant to a running executor. The app supplies the
//! work; the widget reads a published snapshot, never the executor's memory.

use std::ffi::c_void;
use std::future::Future;
use std::io;

use ruio_executor::{Handle, RemoteJoinHandle};

/// The completion supplied by the app. Its C declaration is in
/// `apple/RuioWatch.h`.
#[repr(C)]
#[derive(Debug)]
pub struct Reply {
    /// Host-owned state kept alive until `finish` consumes it.
    pub context: *mut c_void,
    /// Called exactly once on an arbitrary thread. Status is 0 for a
    /// snapshot, 1 for cancellation, or 2 for a UTF-8 error description.
    /// Bytes are borrowed only for the duration of the call.
    pub finish: unsafe extern "C" fn(*mut c_void, i32, *const u8, usize),
}

struct Pending(Option<Reply>);

// SAFETY: only `start` or its tests construct this guard. Its caller permits
// the one completion on any thread. No Rust code dereferences the context.
unsafe impl Send for Pending {}

impl Pending {
    fn finish(&mut self, status: i32, bytes: &[u8]) {
        if let Some(reply) = self.0.take() {
            // SAFETY: the guard owns the sole completion. The slice stays
            // live until the host has returned, including for an empty result.
            unsafe { (reply.finish)(reply.context, status, bytes.as_ptr(), bytes.len()) };
        }
    }
}

impl Drop for Pending {
    fn drop(&mut self) {
        // Includes cancellation before the first poll and runtime shutdown.
        self.finish(1, &[]);
    }
}

/// An opaque refresh token owned by the host until it calls
/// [`ruio_watch_refresh_dispose`].
#[derive(Debug)]
pub struct Job(RemoteJoinHandle<()>);

/// Queue `work` on the runtime's own thread. Its future may hold local I/O.
/// The host can receive the completion even before this function returns.
///
/// # Safety
///
/// `reply.finish` must consume `reply.context` exactly once on any thread,
/// must not unwind, and must copy any bytes it needs before returning.
/// The caller transfers the reply here and must dispose of the returned
/// token exactly once. Disposing requests cancellation; it does not wait for
/// user code to yield or roll back I/O.
pub unsafe fn start<M, F>(runtime: &Handle, reply: Reply, work: M) -> *mut Job
where
    M: FnOnce() -> F + Send + 'static,
    F: Future<Output = io::Result<Vec<u8>>> + 'static,
{
    let mut pending = Pending(Some(reply));
    let job = runtime.spawn_with(move || async move {
        match work().await {
            Ok(bytes) => pending.finish(0, &bytes),
            Err(e) => pending.finish(2, e.to_string().as_bytes()),
        }
    });
    Box::into_raw(Box::new(Job(job)))
}

/// Relinquish the token, asking unfinished work to stop on its next turn.
///
/// # Safety
///
/// `job` must be a live token returned by [`start`], passed here only once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn ruio_watch_refresh_dispose(job: *mut Job) {
    // SAFETY: the caller transfers sole ownership of the allocated token.
    let job = unsafe { Box::from_raw(job) };
    job.0.abort();
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    #[test]
    fn the_host_gets_one_completion_even_if_the_job_never_runs() {
        type Results = Mutex<Vec<(i32, Vec<u8>)>>;
        unsafe extern "C" fn record(ctx: *mut c_void, status: i32, bytes: *const u8, len: usize) {
            // SAFETY: the test supplies a live Results until both guards drop.
            let results = unsafe { &*ctx.cast::<Results>() };
            // SAFETY: finish supplies a slice for the lifetime of this call.
            let bytes = unsafe { std::slice::from_raw_parts(bytes, len) };
            results.lock().unwrap().push((status, bytes.to_vec()));
        }
        let results = Results::default();
        let pending = || {
            Pending(Some(Reply {
                context: (&raw const results).cast_mut().cast(),
                finish: record,
            }))
        };
        drop(pending());
        pending().finish(0, b"snapshot");
        assert_eq!(
            results.into_inner().unwrap(),
            [(1, vec![]), (0, b"snapshot".to_vec())]
        );
    }
}
