//! Inline storage for operations whose resources must be gone before `Ready`.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Hold the operation in one pinned slot. Drop it in place on completion or
/// unwind, even if the caller keeps the enclosing future.
#[inline]
pub(crate) fn complete<F: Future>(future: F) -> impl Future<Output = F::Output> {
    Complete(Some(future))
}

struct Complete<F>(Option<F>);

struct Polling<'a, F> {
    slot: Pin<&'a mut Option<F>>,
    pending: bool,
}

impl<F> Drop for Polling<'_, F> {
    #[inline]
    fn drop(&mut self) {
        if !self.pending {
            self.slot.set(None);
        }
    }
}

impl<F: Future> Future for Complete<F> {
    type Output = F::Output;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: the slot is structurally pinned and only cleared by Pin::set.
        let slot = unsafe { self.map_unchecked_mut(|this| &mut this.0) };
        let mut polling = Polling {
            slot,
            pending: false,
        };
        let future = polling
            .slot
            .as_mut()
            .as_pin_mut()
            .expect("polled after completion");
        let result = future.poll(cx);
        polling.pending = result.is_pending();
        result
    }
}
