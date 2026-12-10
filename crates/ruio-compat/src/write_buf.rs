//! Storage for the owned writes of both adapters.

#[cfg(not(ruio_allocator = "fast"))]
use std::cell::RefCell;
use std::io::IoSlice;
use std::mem;

use ruio::buf::IoBuf;

/// How many bytes a write can accept at once.
pub(crate) const MAX_WRITE: usize = 256 << 10;

/// How much spare write storage an idle adapter can hold.
const KEPT_WRITE: usize = 16 << 10;

/// Cache at most a max-sized write's worth of spare capacity per thread.
/// A few slots let smaller buffers coexist without allocating metadata.
/// Omitted when `--cfg ruio_allocator="fast"` delegates `(16 KiB..=256 KiB]`
/// caching directly to the process allocator's thread-local slabs.
#[cfg(not(ruio_allocator = "fast"))]
const CACHE_BYTES: usize = MAX_WRITE;
#[cfg(not(ruio_allocator = "fast"))]
const CACHE_SLOTS: usize = 4;

#[cfg(not(ruio_allocator = "fast"))]
thread_local! {
    static LARGE: RefCell<Cache> = const { RefCell::new(Cache::new()) };
}

#[cfg(not(ruio_allocator = "fast"))]
struct Cache {
    // Empty slots have zero capacity. Occupied slots have zero length and
    // their capacities sum to at most CACHE_BYTES.
    slots: [Vec<u8>; CACHE_SLOTS],
}

#[cfg(not(ruio_allocator = "fast"))]
impl Cache {
    const fn new() -> Self {
        Self {
            slots: [const { Vec::new() }; CACHE_SLOTS],
        }
    }

    fn take(&mut self, len: usize) -> Option<Vec<u8>> {
        // Take the smallest fit, or grow the largest undersized buffer.
        // Leaving all the smaller buffers in the cache on a miss could
        // prevent a larger write's buffer from ever fitting on its return.
        self.slots
            .iter_mut()
            .filter(|buf| buf.capacity() != 0)
            .min_by_key(|buf| (buf.capacity() < len, buf.capacity().abs_diff(len)))
            .map(mem::take)
    }

    fn put(&mut self, data: &mut Vec<u8>) {
        let used: usize = self.slots.iter().map(Vec::capacity).sum();
        if data.capacity() <= CACHE_BYTES - used
            && let Some(slot) = self.slots.iter_mut().find(|buf| buf.capacity() == 0)
        {
            data.clear();
            *slot = mem::take(data);
        }
    }
}

/// The operation owns this buffer, including when detached or cancelled.
/// Its destructor runs only when the operation no longer needs the bytes.
#[derive(Debug)]
pub struct WriteBuf(Vec<u8>);

impl WriteBuf {
    /// Copies `len` bytes from `bufs` using the empty `spare` or a cached
    /// buffer. The slices must hold at least that many bytes.
    #[inline]
    pub(crate) fn copy_from(spare: &mut Vec<u8>, bufs: &[IoSlice<'_>], len: usize) -> Self {
        let mut data = if len > KEPT_WRITE {
            #[cfg(ruio_allocator = "fast")]
            {
                Vec::with_capacity(len)
            }
            #[cfg(not(ruio_allocator = "fast"))]
            {
                let mut data = LARGE
                    .try_with(|cache| cache.borrow_mut().take(len))
                    .ok()
                    .flatten()
                    .unwrap_or_default();
                debug_assert!(data.is_empty());
                if data.capacity() < len {
                    // Allocate fresh instead of calling `realloc` on an empty
                    // buffer, which would copy dead bytes and look like
                    // incremental growth to custom allocators.
                    drop(data);
                    data = Vec::with_capacity(len);
                }
                data
            }
        } else {
            let mut data = mem::take(spare);
            debug_assert!(data.is_empty());
            // Keep amortized growth without doubling past KEPT_WRITE, and
            // allocate fresh rather than `realloc`-ing an empty buffer.
            if data.capacity() < len {
                let next = data.capacity().saturating_mul(2).clamp(len, KEPT_WRITE);
                drop(data);
                data = Vec::with_capacity(next);
            }
            data
        };

        for buf in bufs {
            let take = buf.len().min(len - data.len());
            data.extend_from_slice(&buf[..take]);
            if data.len() == len {
                break;
            }
        }
        Self(data)
    }

    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    /// Removes the written prefix before submitting the rest.
    pub(crate) fn consume(&mut self, len: usize) {
        self.0.drain(..len);
    }

    /// Keeps a completed small buffer in the adapter. Large ones return
    /// to the thread's cache as they do for a detached operation.
    #[inline]
    pub(crate) fn keep_small(mut self, spare: &mut Vec<u8>) {
        if self.0.capacity() <= KEPT_WRITE {
            self.0.clear();
            *spare = mem::take(&mut self.0);
        }
    }
}

// SAFETY: the vector owns its bytes on the heap. The operation holds the
// vector until it no longer uses the pointer, and can only read its len bytes.
unsafe impl IoBuf for WriteBuf {
    #[inline]
    fn stable_ptr(&self) -> *const u8 {
        self.0.stable_ptr()
    }

    #[inline]
    fn bytes_init(&self) -> usize {
        self.0.bytes_init()
    }

    #[inline]
    fn bytes_total(&self) -> usize {
        self.0.bytes_total()
    }
}

#[cfg(not(ruio_allocator = "fast"))]
impl Drop for WriteBuf {
    #[inline]
    fn drop(&mut self) {
        if self.0.capacity() > KEPT_WRITE {
            // Completions during thread teardown may find the cache gone.
            let _ = LARGE.try_with(|cache| cache.borrow_mut().put(&mut self.0));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn growing_small_writes_keep_their_spare_bounded() {
        let mut spare = Vec::new();
        let bytes = [0; KEPT_WRITE];
        let bufs = [IoSlice::new(&bytes)];
        for len in [12 << 10, KEPT_WRITE] {
            let buf = WriteBuf::copy_from(&mut spare, &bufs, len);
            buf.keep_small(&mut spare);
            assert!(spare.is_empty());
            assert!((len..=KEPT_WRITE).contains(&spare.capacity()));
        }
    }

    #[cfg(not(ruio_allocator = "fast"))]
    #[test]
    fn large_buffers_return_empty_and_can_be_reused_by_another_writer() {
        let mut first_spare = Vec::with_capacity(KEPT_WRITE);
        let first = [1; 64 << 10];
        let buf = WriteBuf::copy_from(&mut first_spare, &[IoSlice::new(&first)], first.len());
        let ptr = buf.stable_ptr();
        drop(buf);
        // Distinguish reuse from an allocator returning the same address.
        LARGE.with(|cache| {
            assert!(cache.borrow().slots.iter().any(|buf| buf.capacity() > 0));
        });
        assert_eq!(
            first_spare.capacity(),
            KEPT_WRITE,
            "the small spare stays local"
        );

        let mut second_spare = Vec::new();
        let second = [2; 32 << 10];
        let buf = WriteBuf::copy_from(&mut second_spare, &[IoSlice::new(&second)], second.len());
        assert_eq!(buf.stable_ptr(), ptr);
        assert_eq!(buf.0.as_slice(), second);
    }

    #[cfg(not(ruio_allocator = "fast"))]
    #[test]
    fn large_cache_is_bounded_by_capacity_and_takes_the_smallest_fit() {
        let mut cache = Cache::new();
        cache.put(&mut Vec::with_capacity(160 << 10));
        cache.put(&mut Vec::with_capacity(64 << 10));
        let mut excess = Vec::with_capacity(64 << 10);
        cache.put(&mut excess);
        assert_eq!(excess.capacity(), 64 << 10);

        assert_eq!(cache.take(48 << 10).unwrap().capacity(), 64 << 10);
        cache.put(&mut excess);
        assert_eq!(excess.capacity(), 0);
        assert_eq!(cache.take(64 << 10).unwrap().capacity(), 64 << 10);
        let mut grow = cache.take(MAX_WRITE).expect("the undersized spare");
        assert_eq!(grow.capacity(), 160 << 10);
        grow.reserve_exact(MAX_WRITE);
        cache.put(&mut grow);
        assert_eq!(cache.take(MAX_WRITE).unwrap().capacity(), MAX_WRITE);
        assert!(cache.take(KEPT_WRITE + 1).is_none());
    }

    #[cfg(not(ruio_allocator = "fast"))]
    #[test]
    fn undersized_large_buffer_is_replaced_without_losing_cache_capacity() {
        let mut spare = Vec::new();
        let small_large = vec![7u8; 64 << 10];
        let first =
            WriteBuf::copy_from(&mut spare, &[IoSlice::new(&small_large)], small_large.len());
        drop(first);

        let bigger = vec![9u8; MAX_WRITE];
        let second = WriteBuf::copy_from(&mut spare, &[IoSlice::new(&bigger)], bigger.len());
        assert_eq!(second.0.as_slice(), bigger.as_slice());
        assert_eq!(second.0.capacity(), MAX_WRITE);
        let ptr = second.stable_ptr();
        drop(second);

        let third = WriteBuf::copy_from(&mut spare, &[IoSlice::new(&bigger)], bigger.len());
        assert_eq!(third.stable_ptr(), ptr);
    }
}
