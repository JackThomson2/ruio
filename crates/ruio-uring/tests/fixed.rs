//! Registered buffers and the fixed operations.
#![cfg(target_os = "linux")]

mod support;

use std::fs::{self, File};
use std::io::{self, Write as _};
use std::os::fd::AsRawFd;
use std::path::PathBuf;

use ruio_uring::Driver;
use ruio_uring::buf::{FixedBuffers, IoBuf};
use ruio_uring::ops::{ReadFixed, WriteFixed};

use support::{block_on, poll_once, settle};

const SIZE: usize = 4096;

#[test]
fn data_goes_through_registered_buffers() {
    let driver = Driver::new().unwrap();
    let buffers = FixedBuffers::new(&driver, 4, SIZE).unwrap();
    let (reader, writer) = io::pipe().unwrap();

    let mut out = buffers.take().unwrap();
    out.extend_from_slice(b"registered");
    let (written, out) = block_on(&driver, driver.op(WriteFixed::new(writer.as_raw_fd(), out)));
    assert_eq!(written.unwrap(), 10);
    assert_eq!(&*out, b"registered");

    let into = buffers.take().unwrap();
    assert_ne!(into.index(), out.index());
    let (read, into) = block_on(&driver, driver.op(ReadFixed::new(reader.as_raw_fd(), into)));
    assert_eq!(read.unwrap(), 10);
    assert_eq!(&*into, b"registered");
}

#[test]
fn fixed_reads_take_offsets_and_slices() {
    let driver = Driver::new().unwrap();
    let buffers = FixedBuffers::new(&driver, 1, SIZE).unwrap();
    let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("fixed-offsets");
    File::create(&path)
        .unwrap()
        .write_all(b"0123456789")
        .unwrap();
    let file = File::open(&path).unwrap();

    let mut buf = buffers.take().unwrap();
    buf.extend_from_slice(b"ab");
    let spare = buf.slice(2..);
    let read = ReadFixed::at(file.as_raw_fd(), spare, 6);
    let (read, spare) = block_on(&driver, driver.op(read));
    assert_eq!(read.unwrap(), 4);
    assert_eq!(&*spare.into_inner(), b"ab6789");
    fs::remove_file(path).unwrap();
}

#[test]
fn buffers_are_checked_out_once_and_come_back() {
    let driver = Driver::new().unwrap();
    let buffers = FixedBuffers::new(&driver, 2, SIZE).unwrap();
    assert_eq!((buffers.count(), buffers.buffer_size()), (2, SIZE));

    let first = buffers.take().unwrap();
    let second = buffers.take().unwrap();
    assert!(buffers.take().is_none());
    assert!(buffers.check_out(first.index()).is_none());
    assert!(buffers.check_out(2).is_none(), "there is no buffer 2");

    let index = first.index();
    drop(first);
    assert_eq!(buffers.check_out(index).unwrap().index(), index);
    drop(second);
}

#[test]
fn buffers_start_empty_and_zeroed() {
    let driver = Driver::new().unwrap();
    let buffers = FixedBuffers::new(&driver, 1, 64).unwrap();
    let mut buf = buffers.take().unwrap();
    assert!(buf.is_empty());
    buf.set_len(64);
    assert!(buf.iter().all(|&byte| byte == 0));
}

#[test]
fn a_ring_holds_one_set_until_it_is_gone() {
    let driver = Driver::new().unwrap();
    let buffers = FixedBuffers::new(&driver, 1, SIZE).unwrap();
    let err = FixedBuffers::new(&driver, 1, SIZE).unwrap_err();
    assert_eq!(err.raw_os_error(), Some(libc::EBUSY));

    // A checked-out buffer keeps the set registered, and usable.
    let mut kept = buffers.take().unwrap();
    drop(buffers);
    assert!(FixedBuffers::new(&driver, 1, SIZE).is_err());
    let (reader, writer) = io::pipe().unwrap();
    kept.extend_from_slice(b"still registered");
    let (written, kept) = block_on(
        &driver,
        driver.op(WriteFixed::new(writer.as_raw_fd(), kept)),
    );
    assert_eq!(written.unwrap(), 16);
    drop((kept, reader));

    // Gone entirely, the set was unregistered, making room for another.
    FixedBuffers::new(&driver, 1, SIZE).unwrap();
}

#[test]
fn a_buffer_of_another_ring_is_refused() {
    let driver = Driver::new().unwrap();
    let other = Driver::new().unwrap();
    let buffers = FixedBuffers::new(&other, 1, SIZE).unwrap();
    let (reader, _writer) = io::pipe().unwrap();
    let read = ReadFixed::new(reader.as_raw_fd(), buffers.take().unwrap());
    let (read, _) = block_on(&driver, driver.op(read));
    assert_eq!(read.unwrap_err().raw_os_error(), Some(libc::EFAULT));
}

#[test]
fn a_cancelled_fixed_read_returns_its_buffer() {
    let driver = Driver::new().unwrap();
    let buffers = FixedBuffers::new(&driver, 1, SIZE).unwrap();
    let (reader, _writer) = io::pipe().unwrap();
    let mut op = driver.op(ReadFixed::new(reader.as_raw_fd(), buffers.take().unwrap()));
    assert!(poll_once(&mut op).is_pending());
    driver.submit().unwrap();
    drop(op);
    assert!(buffers.take().is_none(), "the kernel may still write to it");
    settle(&driver);
    assert!(buffers.take().is_some());
}

#[test]
fn zero_buffers_are_refused() {
    let driver = Driver::new().unwrap();
    let err = FixedBuffers::new(&driver, 0, SIZE).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
}

#[test]
fn sparse_buffer_table_registers_promotes_and_unregisters_slots() {
    use std::cell::Cell;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use ruio_uring::buf::FixedIoBuf;
    use ruio_uring::ops::{Read, Write};

    #[derive(Clone, Copy)]
    struct Range {
        ring_id: u64,
        base: usize,
        end: usize,
        slot: u16,
    }

    thread_local! {
        static REGION: Cell<Option<Range>> = const { Cell::new(None) };
    }
    static HITS: AtomicUsize = AtomicUsize::new(0);

    unsafe fn resolver(ring_id: u64, ptr: *const u8, len: usize) -> Option<u16> {
        REGION.with(|cell| {
            let range = cell.get()?;
            let start = ptr.addr();
            let end = start.checked_add(len)?;
            if range.ring_id == ring_id && start >= range.base && end <= range.end {
                HITS.fetch_add(1, Ordering::Relaxed);
                Some(range.slot)
            } else {
                None
            }
        })
    }

    // SAFETY: `resolver` only returns `Some(3)` while `buf` is registered at
    // slot 3 on `driver.id()`, and `REGION` is cleared before unregistering.
    let driver = unsafe {
        Driver::builder()
            .fixed_buffer_slots(8)
            .fixed_buf_resolver(resolver)
            .build()
            .unwrap()
    };
    assert_eq!(driver.fixed_buffer_slots(), 8);

    // Out-of-range and empty regions are rejected cleanly.
    let mut backing = vec![0u8; SIZE];
    // SAFETY: valid buffer; rejected before kernel registration for bad slot.
    let err = unsafe { driver.register_buffer_region(8, backing.as_mut_ptr(), SIZE) }.unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    // SAFETY: rejected before kernel registration for zero length.
    let err = unsafe { driver.register_buffer_region(3, backing.as_mut_ptr(), 0) }.unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

    // SAFETY: `backing` stays pinned in place and is unregistered before drop.
    unsafe {
        driver
            .register_buffer_region(3, backing.as_mut_ptr(), SIZE)
            .unwrap();
    }
    let base = backing.as_ptr().addr();
    REGION.with(|cell| {
        cell.set(Some(Range {
            ring_id: driver.id(),
            base,
            end: base + SIZE,
            slot: 3,
        }));
    });

    let (reader, writer) = io::pipe().unwrap();
    backing[..11].copy_from_slice(b"sparse-auto");
    let before = HITS.load(Ordering::Relaxed);

    // Plain `Write` and `Read` over a sub-slice of `backing` are transparently
    // upgraded to `WRITE_FIXED` / `READ_FIXED` via `resolver`.
    let out_slice = backing.slice(..11);
    let (written, out_slice) = block_on(
        &driver,
        driver.op(Write::new(writer.as_raw_fd(), out_slice)),
    );
    assert_eq!(written.unwrap(), 11);
    let backing = out_slice.into_inner();
    assert!(HITS.load(Ordering::Relaxed) > before);

    let into_slice = backing.slice(64..128);
    let (read, into_slice) = block_on(
        &driver,
        driver.op(Read::new(reader.as_raw_fd(), into_slice)),
    );
    assert_eq!(read.unwrap(), 11);
    let backing = into_slice.into_inner();
    assert_eq!(&backing[64..75], b"sparse-auto");
    assert!(HITS.load(Ordering::Relaxed) >= before + 2);

    // Clear the resolver and unregister slot 3; a subsequent `ReadFixed`
    // naming slot 3 must fail with `EFAULT`.
    REGION.with(|cell| cell.set(None));
    // SAFETY: clearing the resolver has no safety requirements.
    unsafe { driver.set_fixed_buf_resolver(None).unwrap() };
    driver.unregister_buffer_region(3).unwrap();

    struct RawFixed {
        buf: Vec<u8>,
        slot: u16,
    }
    // SAFETY: `buf` is owned by `RawFixed` and stays pinned in place.
    unsafe impl ruio_uring::buf::IoBuf for RawFixed {
        fn stable_ptr(&self) -> *const u8 {
            self.buf.as_ptr()
        }
        fn bytes_init(&self) -> usize {
            self.buf.len()
        }
        fn bytes_total(&self) -> usize {
            self.buf.capacity()
        }
    }
    // SAFETY: as above.
    unsafe impl ruio_uring::buf::IoBufMut for RawFixed {
        fn stable_mut_ptr(&mut self) -> *mut u8 {
            self.buf.as_mut_ptr()
        }
        unsafe fn set_init(&mut self, pos: usize) {
            if pos > self.buf.len() {
                // SAFETY: caller guarantees bytes up to `pos` are initialized.
                unsafe { self.buf.set_len(pos) };
            }
        }
    }
    impl FixedIoBuf for RawFixed {
        fn buf_index(&self) -> u16 {
            self.slot
        }
    }

    let (read_after, _) = block_on(
        &driver,
        driver.op(ReadFixed::new(
            reader.as_raw_fd(),
            RawFixed {
                buf: backing,
                slot: 3,
            },
        )),
    );
    assert_eq!(read_after.unwrap_err().raw_os_error(), Some(libc::EFAULT));
}

#[test]
fn clone_buffers_from_shares_sparse_slots_across_rings() {
    let source = Driver::builder().fixed_buffer_slots(4).build().unwrap();
    let target = Driver::new().unwrap();

    // Cloning from self is rejected with `EINVAL`.
    assert_eq!(
        source
            .clone_buffers_from(&source.remote())
            .unwrap_err()
            .raw_os_error(),
        Some(libc::EINVAL)
    );

    let mut backing = vec![0u8; SIZE];
    backing[..6].copy_from_slice(b"cloned");
    // SAFETY: `backing` stays valid and mapped until both rings drop/unregister.
    unsafe {
        source
            .register_buffer_region(2, backing.as_mut_ptr(), SIZE)
            .unwrap();
    }

    match target.clone_buffers_from(&source.remote()) {
        Ok(()) => {}
        // Older kernels (< 6.12) lack `IORING_REGISTER_CLONE_BUFFERS`.
        Err(err) if err.kind() == io::ErrorKind::Unsupported => {
            source.unregister_buffer_region(2).unwrap();
            return;
        }
        Err(err) => panic!("clone_buffers_from failed: {err}"),
    }
    assert_eq!(target.fixed_buffer_slots(), 4);

    // Use the cloned slot on `target` via a fixed write/read on a pipe.
    use ruio_uring::ops::{Read, Write};
    use std::cell::Cell;

    thread_local! {
        static CLONED_RANGE: Cell<Option<(u64, usize, usize, u16)>> = const { Cell::new(None) };
    }
    unsafe fn cloned_resolver(ring_id: u64, ptr: *const u8, len: usize) -> Option<u16> {
        CLONED_RANGE.with(|cell| {
            let (id, base, end, slot) = cell.get()?;
            let start = ptr.addr();
            let finish = start.checked_add(len)?;
            (id == ring_id && start >= base && finish <= end).then_some(slot)
        })
    }

    let base = backing.as_ptr().addr();
    CLONED_RANGE.with(|c| c.set(Some((target.id(), base, base + SIZE, 2))));
    // SAFETY: slot 2 on `target` holds `backing` until unregistered below.
    unsafe {
        target
            .set_fixed_buf_resolver(Some(cloned_resolver))
            .unwrap()
    };

    let (reader, writer) = io::pipe().unwrap();
    let out = backing.slice(..6);
    let (written, out) = block_on(&target, target.op(Write::new(writer.as_raw_fd(), out)));
    assert_eq!(written.unwrap(), 6);
    let backing = out.into_inner();

    let into = backing.slice(64..128);
    let (read, into) = block_on(&target, target.op(Read::new(reader.as_raw_fd(), into)));
    assert_eq!(read.unwrap(), 6);
    let backing = into.into_inner();
    assert_eq!(&backing[64..70], b"cloned");

    CLONED_RANGE.with(|c| c.set(None));
    // SAFETY: clearing resolver has no safety requirements.
    unsafe { target.set_fixed_buf_resolver(None).unwrap() };
    target.unregister_buffer_region(2).unwrap();
    source.unregister_buffer_region(2).unwrap();
    drop(backing);
}
