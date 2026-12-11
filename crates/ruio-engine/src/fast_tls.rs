//! Runtime-verified fast thread-local pointer slots.
//!
//! On macOS ARM64 (`TPIDRRO_EL0` TSD indexing) and Windows x86-64 (inline TEB
//! TLS slots at `gs:[0x1480 + slot * 8]`), reading a standard `thread_local!`
//! goes through an OS dynamic TLS thunk (`_tlv_get_addr` on Darwin) or PE
//! `.tls` indirection. [`FastPtr`] allocates one OS-assigned TLS key on first
//! write, probes the direct read once at runtime, and uses a single inline
//! load for every subsequent [`FastPtr::get`], falling back cleanly to a
//! standard `thread_local!` if the OS ABI does not match.
//!
//! On Linux (ELF local-exec TLS), WebAssembly, Miri, and Loom builds,
//! [`FastPtr`] forwards directly to the `thread_local!` its [`Backing`]
//! names. A type names it, rather than a reference in the slot, so that the
//! key is a constant wherever the slot is used: a key read out of the slot is
//! called through its accessor pointer, which the compiler cannot inline and,
//! outside the crate that declares the slot, cannot even resolve.

use std::cell::Cell;
use std::fmt;
use std::marker::PhantomData;
use std::thread::LocalKey;

#[cfg(all(
    not(miri),
    not(ruio_loom),
    any(
        all(target_os = "macos", target_arch = "aarch64"),
        all(target_os = "windows", target_arch = "x86_64"),
    )
))]
mod os {
    use std::cell::Cell;
    use std::ffi::c_void;
    use std::ptr;
    use std::sync::OnceLock;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::thread::LocalKey;

    const UNINIT: usize = 0;
    const FALLBACK: usize = usize::MAX;

    /// A thread-local `*const ()` slot backed by a verified OS TSD/TEB slot,
    /// with the `thread_local!` its caller names as the portable fallback.
    pub(super) struct Slot {
        /// `UNINIT` before first `set`, `FALLBACK` if direct TSD/TEB probing
        /// failed, or the verified byte offset into TSD / TEB.
        offset: AtomicUsize,
        /// OS TLS key (`pthread_key_t` on macOS, `TlsAlloc` index on Windows).
        key: AtomicUsize,
        init: OnceLock<()>,
    }

    impl Slot {
        pub(super) const fn new() -> Self {
            Self {
                offset: AtomicUsize::new(UNINIT),
                key: AtomicUsize::new(0),
                init: OnceLock::new(),
            }
        }

        #[inline(always)]
        pub(super) fn get(&self, backing: &'static LocalKey<Cell<*const ()>>) -> *const () {
            // `Relaxed` is sound: `offset` is written at most once after
            // `OnceLock` initialization, any thread that called `set` already
            // synchronized with `init_slot`, and `read_direct(offset)` only
            // reads this thread's own TSD/TEB slot (which is zero-initialized
            // on threads that never called `set`). Using `Relaxed` avoids an
            // ARM64 `ldar` acquire barrier on every hot-path lookup.
            let offset = self.offset.load(Ordering::Relaxed);
            if offset.wrapping_sub(1) < FALLBACK - 1 {
                // SAFETY: `offset` is neither `UNINIT` (`0`) nor `FALLBACK`
                // (`usize::MAX`), so it was verified at initialization time to
                // index this thread's OS-assigned TLS slot.
                return unsafe { read_direct(offset) };
            }
            if offset == UNINIT {
                return ptr::null();
            }
            Self::get_fallback(backing)
        }

        #[cold]
        #[inline(never)]
        fn get_fallback(backing: &'static LocalKey<Cell<*const ()>>) -> *const () {
            backing.get()
        }

        #[inline]
        pub(super) fn set(&self, backing: &'static LocalKey<Cell<*const ()>>, value: *const ()) {
            let mut offset = self.offset.load(Ordering::Acquire);
            if offset == UNINIT {
                offset = self.init_slot();
            }
            if offset != FALLBACK {
                let key = self.key.load(Ordering::Relaxed);
                // SAFETY: `key` was created by the OS TLS allocator during
                // `init_slot` and stays valid for the process lifetime.
                unsafe { write_os(key, value.cast::<c_void>()) };
            } else {
                backing.set(value);
            }
        }

        #[cold]
        #[inline(never)]
        fn init_slot(&self) -> usize {
            self.init.get_or_init(|| {
                if let Some((key, offset)) = alloc_and_probe() {
                    self.key.store(key, Ordering::Relaxed);
                    self.offset.store(offset, Ordering::Release);
                } else {
                    self.offset.store(FALLBACK, Ordering::Release);
                }
            });
            self.offset.load(Ordering::Acquire)
        }

        #[cfg(test)]
        pub(super) fn is_direct(&self) -> bool {
            let offset = self.offset.load(Ordering::Acquire);
            offset != UNINIT && offset != FALLBACK
        }
    }

    #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
    mod platform {
        use std::ffi::{c_int, c_void};
        use std::mem::size_of;
        use std::ptr;

        use super::FALLBACK;

        type PthreadKey = usize;

        unsafe extern "C" {
            fn pthread_key_create(
                key: *mut PthreadKey,
                destructor: Option<unsafe extern "C" fn(*mut c_void)>,
            ) -> c_int;
            fn pthread_setspecific(key: PthreadKey, value: *const c_void) -> c_int;
        }

        #[inline(always)]
        fn current_tsd_base() -> usize {
            let reg: usize;
            // SAFETY: `TPIDRRO_EL0` is user-readable on Apple Silicon; masking
            // off the low 3 CPU-ID bits inside the asm yields this thread's
            // constant pthread TSD base pointer, which never changes for the
            // lifetime of the OS thread (so `pure` is sound).
            unsafe {
                std::arch::asm!(
                    "mrs {reg}, tpidrro_el0",
                    "and {reg}, {reg}, #~7",
                    reg = out(reg) reg,
                    options(pure, nomem, nostack, preserves_flags),
                );
            }
            reg
        }

        /// Reads the verified TSD slot at `offset`.
        ///
        /// # Safety
        /// `offset` must be a runtime-verified byte offset into the current
        /// thread's pthread TSD table.
        #[inline(always)]
        pub(super) unsafe fn read_direct(offset: usize) -> *const () {
            let tsd = current_tsd_base();
            // SAFETY: caller guarantees `tsd + offset` points to this thread's
            // initialized OS-assigned pthread TSD slot.
            unsafe { *((tsd + offset) as *const *const ()) }
        }

        /// Stores `value` into the OS pthread key `key`.
        ///
        /// # Safety
        /// `key` must be a valid `pthread_key_t` created by `pthread_key_create`.
        #[inline]
        pub(super) unsafe fn write_os(key: usize, value: *const c_void) {
            // SAFETY: caller guarantees `key` is a valid pthread key.
            let _ = unsafe { pthread_setspecific(key, value) };
        }

        pub(super) fn alloc_and_probe() -> Option<(usize, usize)> {
            let mut key: PthreadKey = 0;
            // SAFETY: `key` points to stack storage; `None` registers no destructor.
            if unsafe { pthread_key_create(&mut key, None) } != 0 {
                return None;
            }
            let offset = key.checked_mul(size_of::<usize>())?;
            if offset == 0 || offset == FALLBACK {
                return None;
            }
            const PROBE: usize = 0x5a5a_0000_0000_a5a0;
            let probe_ptr = ptr::without_provenance::<c_void>(PROBE);
            // SAFETY: `key` was just created by `pthread_key_create`.
            if unsafe { pthread_setspecific(key, probe_ptr) } != 0 {
                return None;
            }
            let tsd = current_tsd_base();
            let observed = if tsd != 0 {
                // SAFETY: `tsd` is this thread's mapped TSD table and `key` is
                // a valid OS-assigned key index inside it.
                unsafe { *((tsd + offset) as *const usize) }
            } else {
                0
            };
            // SAFETY: clear the probe sentinel immediately after reading it.
            let _ = unsafe { pthread_setspecific(key, ptr::null()) };
            (observed == PROBE).then_some((key, offset))
        }
    }

    #[cfg(all(target_os = "windows", target_arch = "x86_64"))]
    mod platform {
        use std::ffi::c_void;
        use std::mem::size_of;
        use std::ptr;

        const TLS_OUT_OF_INDEXES: u32 = 0xFFFF_FFFF;
        const TEB_TLS_SLOTS_OFFSET: usize = 0x1480;
        const TEB_INLINE_TLS_COUNT: u32 = 64;

        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn TlsAlloc() -> u32;
            fn TlsSetValue(index: u32, value: *mut c_void) -> i32;
        }

        /// Reads the verified inline TEB TLS slot at byte offset `offset`.
        ///
        /// # Safety
        /// `offset` must be a runtime-verified byte offset into the current
        /// thread's inline TEB `TlsSlots` array.
        #[inline(always)]
        pub(super) unsafe fn read_direct(offset: usize) -> *const () {
            let value: *const ();
            // SAFETY: caller guarantees `gs:[offset]` is this thread's
            // verified inline TEB `TlsSlots` entry.
            unsafe {
                std::arch::asm!(
                    "mov {}, gs:[{}]",
                    out(reg) value,
                    in(reg) offset,
                    options(readonly, nostack, preserves_flags),
                );
            }
            value
        }

        /// Stores `value` into the Win32 TLS slot `key`.
        ///
        /// # Safety
        /// `key` must be a valid slot returned by `TlsAlloc`.
        #[inline]
        pub(super) unsafe fn write_os(key: usize, value: *const c_void) {
            // SAFETY: caller guarantees `key` is a valid Win32 TLS slot.
            let _ = unsafe { TlsSetValue(key as u32, value.cast_mut()) };
        }

        pub(super) fn alloc_and_probe() -> Option<(usize, usize)> {
            // SAFETY: allocates a process-lifetime Win32 TLS index.
            let slot = unsafe { TlsAlloc() };
            if slot == TLS_OUT_OF_INDEXES || slot >= TEB_INLINE_TLS_COUNT {
                return None;
            }
            let offset = TEB_TLS_SLOTS_OFFSET + (slot as usize) * size_of::<usize>();
            const PROBE: usize = 0x5a5a_0000_0000_a5a0;
            let probe_ptr = ptr::without_provenance_mut::<c_void>(PROBE);
            // SAFETY: `slot` was just allocated by `TlsAlloc`.
            if unsafe { TlsSetValue(slot, probe_ptr) } == 0 {
                return None;
            }
            // SAFETY: `offset` points into the inline TEB `TlsSlots` array for `slot`.
            let observed = unsafe { read_direct(offset) }.addr();
            // SAFETY: clear the probe sentinel immediately after reading it.
            let _ = unsafe { TlsSetValue(slot, ptr::null_mut()) };
            (observed == PROBE).then_some((slot as usize, offset))
        }
    }

    use platform::{alloc_and_probe, read_direct, write_os};
}

#[cfg(not(all(
    not(miri),
    not(ruio_loom),
    any(
        all(target_os = "macos", target_arch = "aarch64"),
        all(target_os = "windows", target_arch = "x86_64"),
    )
)))]
mod os {
    use std::cell::Cell;
    use std::thread::LocalKey;

    /// The `thread_local!` its caller names, and nothing of its own.
    pub(super) struct Slot;

    // A key kept in the slot would be read out of it on every access and
    // called through, which the compiler cannot inline: the slot holds
    // nothing, and the key stays a constant of the code that uses it.
    const _: () = assert!(size_of::<super::FastPtr<()>>() == 0);

    impl Slot {
        pub(super) const fn new() -> Self {
            Self
        }

        #[inline(always)]
        pub(super) fn get(&self, backing: &'static LocalKey<Cell<*const ()>>) -> *const () {
            backing.get()
        }

        #[inline(always)]
        pub(super) fn set(&self, backing: &'static LocalKey<Cell<*const ()>>, value: *const ()) {
            backing.set(value);
        }
    }
}

/// The `thread_local!` that backs a [`FastPtr`]: all there is to the slot
/// where it has no direct read path, and what the slot falls back to where
/// the probe for one fails. A type names it for one slot, as two slots of the
/// same backing would share its key.
///
/// ```
/// use std::cell::Cell;
/// use std::ptr;
/// use std::thread::LocalKey;
///
/// use ruio_engine::{Backing, FastPtr};
///
/// thread_local! {
///     static FALLBACK: Cell<*const ()> = const { Cell::new(ptr::null()) };
/// }
///
/// struct Fallback;
///
/// impl Backing for Fallback {
///     const KEY: &'static LocalKey<Cell<*const ()>> = &FALLBACK;
/// }
///
/// static CURRENT: FastPtr<Fallback> = FastPtr::new();
///
/// assert!(CURRENT.get().is_null());
/// ```
pub trait Backing {
    /// The key, whose value is null on every thread until set.
    const KEY: &'static LocalKey<Cell<*const ()>>;
}

/// A thread-local `*const ()` slot with a verified direct TSD/TEB read path on
/// macOS ARM64 and Windows x86-64, and the `thread_local!` of its [`Backing`]
/// elsewhere.
pub struct FastPtr<B> {
    slot: os::Slot,
    backing: PhantomData<B>,
}

impl<B: Backing> FastPtr<B> {
    /// Creates a fast pointer slot with `B`'s key as its portable
    /// `thread_local!` backing.
    pub const fn new() -> Self {
        Self {
            slot: os::Slot::new(),
            backing: PhantomData,
        }
    }

    /// Reads the calling thread's current pointer value, or null if unset.
    #[inline(always)]
    pub fn get(&self) -> *const () {
        self.slot.get(B::KEY)
    }

    /// Sets the calling thread's pointer value.
    #[inline]
    pub fn set(&self, value: *const ()) {
        self.slot.set(B::KEY, value);
    }
}

impl<B: Backing> Default for FastPtr<B> {
    fn default() -> Self {
        Self::new()
    }
}

impl<B> fmt::Debug for FastPtr<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FastPtr").finish_non_exhaustive()
    }
}

#[cfg(all(test, not(ruio_loom)))]
mod tests {
    use std::cell::Cell;
    use std::ptr;
    use std::thread::LocalKey;

    use super::{Backing, FastPtr};

    thread_local! {
        static TEST_FALLBACK: Cell<*const ()> = const { Cell::new(ptr::null()) };
    }

    struct TestFallback;

    impl Backing for TestFallback {
        const KEY: &'static LocalKey<Cell<*const ()>> = &TEST_FALLBACK;
    }

    static TEST_SLOT: FastPtr<TestFallback> = FastPtr::new();

    #[test]
    fn fast_ptr_is_thread_local_and_starts_null() {
        assert!(TEST_SLOT.get().is_null());
        let local = 42usize;
        let ptr = (&raw const local).cast::<()>();
        TEST_SLOT.set(ptr);
        assert_eq!(TEST_SLOT.get(), ptr);
        #[cfg(all(
            not(miri),
            not(ruio_loom),
            any(
                all(target_os = "macos", target_arch = "aarch64"),
                all(target_os = "windows", target_arch = "x86_64"),
            )
        ))]
        assert!(TEST_SLOT.slot.is_direct());

        #[cfg(not(ruio_single_threaded))]
        std::thread::spawn(move || {
            assert!(TEST_SLOT.get().is_null());
            let other = 99usize;
            let other_ptr = (&raw const other).cast::<()>();
            TEST_SLOT.set(other_ptr);
            assert_eq!(TEST_SLOT.get(), other_ptr);
            TEST_SLOT.set(ptr::null());
            assert!(TEST_SLOT.get().is_null());
        })
        .join()
        .unwrap();

        assert_eq!(TEST_SLOT.get(), ptr);
        TEST_SLOT.set(ptr::null());
        assert!(TEST_SLOT.get().is_null());
    }
}
