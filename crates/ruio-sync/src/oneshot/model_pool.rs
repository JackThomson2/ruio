//! Uncached, leak-tracked slots for Loom. The native pool's TLS and depot
//! must not carry allocations across model executions.

use std::alloc::handle_alloc_error;
use std::ptr::{NonNull, addr_of_mut};

use loom::alloc::{Layout, alloc, dealloc};

use super::Inner;

pub(super) fn alloc_slot<T>() -> NonNull<Inner<T>> {
    let layout = Layout::new::<Inner<T>>();
    // SAFETY: Inner is never zero-sized because it contains the state.
    let raw = unsafe { alloc(layout) };
    NonNull::new(raw.cast()).unwrap_or_else(|| handle_alloc_error(layout))
}

/// # Safety
/// `ptr` must be an exclusively owned slot from `alloc_slot`. Its state
/// must be initialized and its payload and wakers already moved out or dropped.
pub(super) unsafe fn dealloc_slot<T>(ptr: NonNull<Inner<T>>) {
    // SAFETY: The caller guarantees the slot is still allocated.
    let state = unsafe { addr_of_mut!((*ptr.as_ptr()).state) };
    // SAFETY: Only state has a live value to drop. The other fields wrap
    // MaybeUninit and their contents were already dealt with by the caller.
    unsafe { state.drop_in_place() };
    // SAFETY: This is the same layout used to allocate the now-dead slot.
    unsafe { dealloc(ptr.as_ptr().cast(), Layout::new::<Inner<T>>()) };
}
