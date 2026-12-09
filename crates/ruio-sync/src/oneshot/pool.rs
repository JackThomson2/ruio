//! Bounded size-class allocation pool for [`super::Inner`] blocks.
//!
//! Each thread keeps an intrusive singly linked freelist (one cache line of
//! heads/counts per thread, with `next` pointers stored inside the freed raw
//! blocks). When a thread produces channels that another thread finishes,
//! fixed-size chains transfer through a bounded global depot under a mutex so
//! lock traffic is amortized over `CLASS_BATCH[idx]` channels and total
//! retained memory stays strictly capped.
//!
//! All thread-local blocks are freed when their owning thread exits. Layouts
//! larger than `320` bytes or stricter than 16-byte alignment bypass the pool
//! directly to the global allocator.

use std::alloc::{Layout, alloc, dealloc, handle_alloc_error};
use std::cell::Cell;
use std::ptr::NonNull;

use crate::park::WaitMutex as Mutex;

const NUM_CLASSES: usize = 8;
const CLASS_SIZES: [usize; NUM_CLASSES] = [32, 48, 64, 80, 96, 128, 192, 320];
const CLASS_CAPS: [u8; NUM_CLASSES] = [64, 64, 64, 32, 32, 32, 16, 16];
const CLASS_BATCH: [u8; NUM_CLASSES] = [32, 32, 32, 16, 16, 16, 8, 8];
const MAX_DEPOT_BATCHES: usize = 16;
const POOL_ALIGN: usize = 16;

const fn class_index(size: usize, align: usize) -> Option<usize> {
    if align > POOL_ALIGN || size == 0 {
        return None;
    }
    let mut i = 0;
    while i < NUM_CLASSES {
        if size <= CLASS_SIZES[i] {
            return Some(i);
        }
        i += 1;
    }
    None
}

const fn class_layout(idx: usize) -> Layout {
    match Layout::from_size_align(CLASS_SIZES[idx], POOL_ALIGN) {
        Ok(layout) => layout,
        Err(_) => panic!("invalid oneshot pool class layout"),
    }
}

#[repr(C)]
struct FreeNode {
    next: Option<NonNull<FreeNode>>,
}

struct DepotBin {
    batches: [Option<NonNull<FreeNode>>; MAX_DEPOT_BATCHES],
    len: usize,
}

// SAFETY: Every pointer stored in `DepotBin` is an unowned raw heap allocation
// matching `class_layout(idx)` that no thread currently references.
unsafe impl Send for DepotBin {}

impl DepotBin {
    const fn new() -> Self {
        Self {
            batches: [None; MAX_DEPOT_BATCHES],
            len: 0,
        }
    }
}

static DEPOT: [Mutex<DepotBin>; NUM_CLASSES] = [const { Mutex::new(DepotBin::new()) }; NUM_CLASSES];

struct LocalPool {
    heads: [Cell<Option<NonNull<FreeNode>>>; NUM_CLASSES],
    counts: [Cell<u8>; NUM_CLASSES],
}

impl LocalPool {
    const fn new() -> Self {
        Self {
            heads: [const { Cell::new(None) }; NUM_CLASSES],
            counts: [const { Cell::new(0) }; NUM_CLASSES],
        }
    }
}

impl Drop for LocalPool {
    fn drop(&mut self) {
        for i in 0..NUM_CLASSES {
            let layout = class_layout(i);
            let mut cur = self.heads[i].take();
            while let Some(node) = cur {
                // SAFETY: Every node in bin `i` holds a valid `FreeNode` header.
                cur = unsafe { (*node.as_ptr()).next };
                // SAFETY: Every node in bin `i` was allocated with `layout`.
                unsafe { dealloc(node.as_ptr().cast::<u8>(), layout) };
            }
            self.counts[i].set(0);
        }
    }
}

thread_local! {
    static LOCAL: LocalPool = const { LocalPool::new() };
}

/// Allocate raw uninitialized storage suitable for `T`.
#[inline(always)]
pub(super) fn alloc_slot<T>() -> NonNull<T> {
    let Some(idx) = (const { class_index(std::mem::size_of::<T>(), std::mem::align_of::<T>()) })
    else {
        let layout = Layout::new::<T>();
        // SAFETY: `Inner<T>` is always non-zero-sized because it holds `state`.
        let raw = unsafe { alloc(layout) };
        return NonNull::new(raw.cast::<T>()).unwrap_or_else(|| handle_alloc_error(layout));
    };
    const {
        assert!(CLASS_SIZES[0] >= std::mem::size_of::<FreeNode>());
        assert!(POOL_ALIGN >= std::mem::align_of::<FreeNode>());
    }
    if let Ok(Some(node)) = LOCAL.try_with(|pool| {
        if let Some(head) = pool.heads[idx].get() {
            // SAFETY: `head` came from `LOCAL.heads[idx]` and holds `FreeNode`.
            let next = unsafe { (*head.as_ptr()).next };
            pool.heads[idx].set(next);
            pool.counts[idx].set(pool.counts[idx].get() - 1);
            Some(head)
        } else {
            refill_from_depot(pool, idx)
        }
    }) {
        return node.cast::<T>();
    }
    let layout = class_layout(idx);
    // SAFETY: `class_layout(idx)` is non-zero-sized and properly aligned.
    let raw = unsafe { alloc(layout) };
    NonNull::new(raw.cast::<T>()).unwrap_or_else(|| handle_alloc_error(layout))
}

/// Return raw storage previously obtained from [`alloc_slot::<T>`].
///
/// # Safety
/// `ptr` must have been allocated by [`alloc_slot::<T>`], have no live
/// references or concurrent accesses, and have all initialized fields dropped
/// or moved out already.
#[inline(always)]
pub(super) unsafe fn dealloc_slot<T>(ptr: NonNull<T>) {
    let Some(idx) = (const { class_index(std::mem::size_of::<T>(), std::mem::align_of::<T>()) })
    else {
        // SAFETY: Caller guarantees `ptr` came from `alloc_slot::<T>()` with
        // `Layout::new::<T>()` and is now exclusively owned.
        unsafe { dealloc(ptr.as_ptr().cast::<u8>(), Layout::new::<T>()) };
        return;
    };
    let node = ptr.cast::<FreeNode>();
    let cached = LOCAL.try_with(|pool| {
        let count = pool.counts[idx].get();
        if count < CLASS_CAPS[idx] {
            // SAFETY: Caller transferred exclusive ownership of the block,
            // whose size and alignment satisfy `FreeNode`.
            unsafe { (*node.as_ptr()).next = pool.heads[idx].get() };
            pool.heads[idx].set(Some(node));
            pool.counts[idx].set(count + 1);
            true
        } else {
            flush_to_depot(pool, idx, node);
            true
        }
    });
    if !matches!(cached, Ok(true)) {
        // Thread-local storage is already torn down; free directly.
        // SAFETY: Block was allocated with `class_layout(idx)`.
        unsafe { dealloc(ptr.as_ptr().cast::<u8>(), class_layout(idx)) };
    }
}

#[cold]
fn refill_from_depot(pool: &LocalPool, idx: usize) -> Option<NonNull<FreeNode>> {
    let batch = {
        let mut bin = DEPOT[idx].lock();
        if bin.len == 0 {
            return None;
        }
        bin.len -= 1;
        let slot = bin.len;
        bin.batches[slot].take()?
    };
    // SAFETY: Every batch pushed by `flush_to_depot` contains `CLASS_BATCH[idx]`
    // linked `FreeNode` entries (at least 1).
    let next = unsafe { (*batch.as_ptr()).next };
    pool.heads[idx].set(next);
    pool.counts[idx].set(CLASS_BATCH[idx] - 1);
    Some(batch)
}

#[cold]
fn flush_to_depot(pool: &LocalPool, idx: usize, extra: NonNull<FreeNode>) {
    let batch_n = CLASS_BATCH[idx];
    // SAFETY: `extra` is exclusively owned and satisfies `FreeNode`'s layout.
    unsafe { (*extra.as_ptr()).next = pool.heads[idx].get() };
    let mut tail = extra;
    for _ in 1..batch_n {
        // SAFETY: `pool.counts[idx] == CLASS_CAPS[idx] >= batch_n`, so at least
        // `batch_n - 1` nodes follow `extra` in the local freelist.
        let next = unsafe { (*tail.as_ptr()).next };
        tail = next.expect("freelist batch has at least batch_n entries");
    }
    // SAFETY: `tail` is a valid `FreeNode` in the local freelist.
    let rest = unsafe { (*tail.as_ptr()).next.take() };
    pool.heads[idx].set(rest);
    pool.counts[idx].set(pool.counts[idx].get() + 1 - batch_n);

    let pushed = {
        let mut bin = DEPOT[idx].lock();
        if bin.len < MAX_DEPOT_BATCHES {
            let slot = bin.len;
            bin.batches[slot] = Some(extra);
            bin.len += 1;
            true
        } else {
            false
        }
    };
    if !pushed {
        let layout = class_layout(idx);
        let mut cur = Some(extra);
        while let Some(node) = cur {
            // SAFETY: Each node in the detached batch holds a valid `FreeNode`.
            cur = unsafe { (*node.as_ptr()).next };
            // SAFETY: Each node in the detached batch was allocated with `layout`.
            unsafe { dealloc(node.as_ptr().cast::<u8>(), layout) };
        }
    }
}
