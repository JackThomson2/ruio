//! The blocking pool's file, as kqueue and epoll have it: owned-buffer
//! operations, pooled streams and typed directory batches.
#![cfg(any(ruio_epoll, ruio_kqueue))]

mod support;

use std::io;
use std::marker::PhantomData;
use std::rc::Rc;
use std::time::Duration;

use ruio::buf::{BufPool, IoBuf, IoBufMut};
use ruio::fs::{self, File};
use support::within;

struct Local(Vec<u8>, PhantomData<Rc<()>>);

// SAFETY: the Vec owns the allocation and supplies all bounds and pointers.
unsafe impl IoBuf for Local {
    fn stable_ptr(&self) -> *const u8 {
        self.0.stable_ptr()
    }

    fn bytes_init(&self) -> usize {
        self.0.len()
    }

    fn bytes_total(&self) -> usize {
        self.0.capacity()
    }
}

// SAFETY: only the operation holding Local can write into the Vec.
unsafe impl IoBufMut for Local {
    fn stable_mut_ptr(&mut self) -> *mut u8 {
        self.0.stable_mut_ptr()
    }

    unsafe fn set_init(&mut self, pos: usize) {
        // SAFETY: the caller guarantees the initialized prefix of this Vec.
        unsafe { self.0.set_init(pos) };
    }
}

#[ruio::test]
async fn positioned_io_preserves_the_sequential_position() -> io::Result<()> {
    let path = std::env::temp_dir().join(format!("ruio-fs-kqueue-{}", std::process::id()));
    let file = File::options()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)
        .await?;
    std::fs::remove_file(path)?;

    let mut data = Vec::with_capacity(16);
    data.extend_from_slice(b"abc");
    let (n, data) = file.write(Local(data, PhantomData)).await;
    assert_eq!(n?, 3);
    assert_eq!(data.0, b"abc");
    assert_eq!(file.write_at("XY", 3).await.0?, 2);

    let (n, prefix) = file.read_at(Vec::with_capacity(2).slice(..2), 0).await;
    assert_eq!(n?, 2);
    assert_eq!(prefix.into_inner(), b"ab");
    let (n, tail) = file.read(Local(Vec::with_capacity(8), PhantomData)).await;
    assert_eq!(n?, 2);
    assert_eq!(tail.0, b"XY");
    let (n, tail) = file.read(tail).await;
    assert_eq!(n?, 0);
    assert_eq!(tail.0, b"XY");
    file.sync_data().await?;
    file.sync_all().await
}

/// A barrier between two writes, the second timed as the other calls on
/// the blocking pool can be: the file keeps both.
#[cfg(ruio_kqueue)]
#[ruio::test]
async fn a_barrier_between_two_writes_keeps_both() -> io::Result<()> {
    let path = std::env::temp_dir().join(format!("ruio-fs-barrier-{}", std::process::id()));
    let file = File::options()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)
        .await?;
    std::fs::remove_file(path)?;
    file.write_all_at("journal", 0).await.0?;
    within(file.sync_barrier()).await?;
    file.write_all_at(" change", 7).await.0?;
    within(file.sync_barrier().timeout(Duration::from_secs(10))).await?;
    let (n, read) = file.read_at(Vec::with_capacity(14), 0).await;
    assert_eq!(n?, 14);
    assert_eq!(read, b"journal change");
    Ok(())
}

// Query aligned offsets well inside each region under test. Never infer
// backing of a specific offset from the total allocated blocks in stat.
#[cfg(ruio_kqueue)]
fn allocation_mapping(file: &File, offset: u64) -> io::Result<Option<bool>> {
    use std::os::fd::AsRawFd as _;

    let mut query = libc::log2phys {
        l2p_flags: 0,
        l2p_contigbytes: 4096,
        l2p_devoffset: offset as libc::off_t,
    };
    // SAFETY: the file stays open and query is the initialized libc
    // in/out record for F_LOG2PHYS_EXT.
    if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_LOG2PHYS_EXT, &raw mut query) } == -1 {
        let err = io::Error::last_os_error();
        return match err.raw_os_error() {
            Some(libc::ENOTSUP | libc::EOPNOTSUPP | libc::ENOTTY | libc::EINVAL | libc::ENOSYS) => {
                Ok(None)
            }
            Some(libc::ERANGE) => Ok(Some(false)),
            _ => Err(err),
        };
    }
    let device_offset = query.l2p_devoffset;
    Ok(match device_offset {
        -1 => Some(false),
        0.. if query.l2p_contigbytes > 0 => Some(true),
        _ => None,
    })
}

#[cfg(ruio_kqueue)]
fn allocation_path(test: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!("ruio-fs-allocate-{test}-{}", std::process::id()))
}

#[cfg(ruio_kqueue)]
async fn allocation_file(test: &str) -> io::Result<File> {
    let path = allocation_path(test);
    let file = File::options()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)
        .await?;
    fs::remove_file(&path).await?;
    Ok(file)
}

#[cfg(ruio_kqueue)]
#[ruio::test]
async fn allocation_backs_a_grown_tail_without_moving_the_cursor() -> io::Result<()> {
    use std::io::{Seek as _, SeekFrom};

    const CHUNK: u64 = 128 * 1024;
    let file = allocation_file("tail").await?;
    file.write_all_at(vec![b'x'; CHUNK as usize], 0).await.0?;
    file.sync_data().await?;
    file.as_std()?.seek(SeekFrom::Start(2 * CHUNK))?;

    // Only require an interior success if the filesystem can actually
    // map the written block. The unaligned range starts within that block.
    if allocation_mapping(&file, 0)? == Some(true) {
        let reserve: fs::portable::Allocate<'_> = file.allocate(1, 2);
        reserve.await?;
        assert_eq!(file.metadata().await?.len(), CHUNK);
        assert_eq!(file.as_std()?.stream_position()?, 2 * CHUNK);
    }

    // A request past EOF must also back the gap leading up to it.
    let grown = file.allocate(2 * CHUNK, CHUNK).await;
    assert_eq!(file.as_std()?.stream_position()?, 2 * CHUNK);
    if grown
        .as_ref()
        .is_err_and(|e| e.kind() == io::ErrorKind::Unsupported)
    {
        return Ok(());
    }
    grown?;
    assert_eq!(file.metadata().await?.len(), 3 * CHUNK);
    assert_eq!(allocation_mapping(&file, CHUNK)?, Some(true));
    assert_eq!(allocation_mapping(&file, 2 * CHUNK)?, Some(true));
    assert_eq!(allocation_mapping(&file, 0)?, Some(true));
    Ok(())
}

#[cfg(ruio_kqueue)]
#[ruio::test]
async fn allocation_does_not_grow_across_an_interior_hole() -> io::Result<()> {
    const CHUNK: u64 = 128 * 1024;
    let file = allocation_file("hole").await?;
    file.write_all_at("keep", 0).await.0?;
    file.set_len(3 * CHUNK).await?;
    file.sync_data().await?;
    // Some filesystems allocate the extension in set_len or cannot
    // report mappings. Only exercise the hole case when one is observed.
    if allocation_mapping(&file, 0)? == Some(true)
        && allocation_mapping(&file, CHUNK)? == Some(false)
    {
        let err = file.allocate(0, 4 * CHUNK).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Unsupported);
        assert_eq!(file.metadata().await?.len(), 3 * CHUNK);
        assert_eq!(allocation_mapping(&file, CHUNK)?, Some(false));
    }
    Ok(())
}

#[cfg(ruio_kqueue)]
#[ruio::test]
async fn allocation_requires_a_writable_regular_file_and_a_representable_range() -> io::Result<()> {
    let path = allocation_path("validation");
    let file = File::create(&path).await?;
    let readonly = File::open(&path).await?;
    fs::remove_file(&path).await?;
    file.write_all_at("keep", 0).await.0?;

    let limit = libc::off_t::MAX as u64;
    for (offset, len) in [(u64::MAX, 1), (limit, 1), (0, limit + 1)] {
        let err = file.allocate(offset, len).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::FileTooLarge);
    }
    let err = readonly.allocate(1, 1).await.unwrap_err();
    assert_eq!(err.raw_os_error(), Some(libc::EBADF));
    let device = File::options().write(true).open("/dev/null").await?;
    let err = device.allocate(0, 1).await.unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::Unsupported);
    assert_eq!(file.metadata().await?.len(), 4);
    Ok(())
}

#[ruio::test]
async fn failed_read_leaves_the_buffer_alone() -> io::Result<()> {
    let file = File::options().write(true).open("/dev/null").await?;
    let mut buf = Vec::with_capacity(32);
    buf.extend_from_slice(b"keep");
    let (result, buf) = file.read(buf).await;
    assert!(result.is_err());
    assert_eq!(buf, b"keep");
    Ok(())
}

#[ruio::test]
async fn exact_io_preserves_local_buffers_and_partial_reads() -> io::Result<()> {
    let path = std::env::temp_dir().join(format!("ruio-fs-exact-{}", std::process::id()));
    let file = File::options()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)
        .await?;
    std::fs::remove_file(path)?;

    let input = Local(b"abcd".to_vec(), PhantomData).slice(1..3);
    let (written, input) = file.write_all_at(input, 1).await;
    written?;
    assert_eq!(input.into_inner().0, b"abcd");

    let mut prefix = Vec::with_capacity(8);
    prefix.extend_from_slice(b"pre");
    let buf = Local(prefix, PhantomData).slice(..8);
    let (result, buf) = file.read_exact_at(buf, 1).await;
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::UnexpectedEof);
    assert_eq!(buf.into_inner().0, b"prebc");
    let (n, bytes) = file.read(Vec::with_capacity(3).slice(..3)).await;
    assert_eq!(n?, 3);
    assert_eq!(bytes.into_inner(), b"\0bc");

    // No work is needed, even at an unusable offset on a read-only file.
    let readonly = File::open("/dev/null").await?;
    let (ok, full) = readonly
        .read_exact_at(vec![42].into_boxed_slice(), u64::MAX)
        .await;
    ok?;
    assert_eq!(&*full, &[42]);
    readonly.write_all_at("", u64::MAX).await.0?;
    let (err, input) = readonly.write_all_at("data", 0).await;
    assert!(err.is_err());
    assert_eq!(input, "data");
    Ok(())
}

#[ruio::test]
async fn pooled_stream_waits_for_a_lease_at_the_shared_position() -> io::Result<()> {
    use std::io::Seek;
    use std::pin::pin;
    use std::task::{Context, Waker};

    let path = std::env::temp_dir().join(format!("ruio-fs-stream-{}", std::process::id()));
    let file = File::options()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)
        .await?;
    std::fs::remove_file(path)?;
    file.write_all_at("skipabcdefg", 0).await.0?;
    file.as_std()?.seek(io::SeekFrom::Start(4))?;

    let pool = BufPool::new(1, 4)?;
    let mut stream = file.read_stream(&pool);
    assert!(stream.next_ready().is_none());
    assert_eq!(pool.available(), 1);
    let first = within(stream.next()).await.expect("first chunk")?;
    assert_eq!(&*first, b"abcd");
    // One read took the rest of the file, ahead of the items taken.
    assert_eq!(file.as_std()?.stream_position()?, 11);
    {
        let mut wait = pin!(stream.next());
        assert!(
            wait.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
    }
    assert!(stream.next_ready().is_none());
    assert_eq!(file.as_std()?.stream_position()?, 11);
    drop(first);
    let last = within(stream.next()).await.expect("last chunk")?;
    assert_eq!(&*last, b"efg");
    drop(last);
    assert!(within(stream.next()).await.is_none());
    assert!(stream.is_ended());
    assert!(stream.next_ready().is_none());
    assert!(within(stream.next()).await.is_none());
    assert_eq!(pool.available(), 1);
    Ok(())
}

#[ruio::test]
async fn pooled_stream_keeps_the_in_flight_read_and_its_waker() -> io::Result<()> {
    use std::io::Write;
    use std::os::fd::OwnedFd;
    use std::pin::pin;
    use std::sync::Arc;
    use std::task::{Context, Wake, Waker};

    use ruio::sync::Notify;

    struct ReadDone(Notify);

    impl Wake for ReadDone {
        fn wake(self: Arc<Self>) {
            self.0.notify_one();
        }
    }

    let (reader, mut writer) = io::pipe()?;
    let file = File::from_std(OwnedFd::from(reader).into());
    let pool = BufPool::new(1, 4)?;
    let mut stream = file.read_stream(&pool);
    let done = Arc::new(ReadDone(Notify::new()));
    let waker = Waker::from(Arc::clone(&done));
    {
        let mut wait = pin!(stream.next());
        assert!(
            wait.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
    }

    // The pipe cannot complete until the writer sends data. Peeking must
    // leave the registered waker alone, even after the wait was dropped.
    assert!(stream.next_ready().is_none());
    writer.write_all(b"x")?;
    drop(writer);
    within(done.0.notified()).await;
    assert_eq!(&*stream.next_ready().expect("completed read")?, b"x");
    assert!(!stream.is_ended());
    assert!(within(stream.next()).await.is_none());
    Ok(())
}

#[ruio::test]
async fn pooled_stream_yields_a_read_error_once() -> io::Result<()> {
    let file = File::options().write(true).open("/dev/null").await?;
    let pool = BufPool::new(1, 4)?;
    let mut stream = file.read_stream(&pool);
    assert!(within(stream.next()).await.expect("read error").is_err());
    assert_eq!(pool.available(), 1);
    assert!(stream.is_ended());
    assert!(stream.next_ready().is_none());
    assert!(within(stream.next()).await.is_none());
    Ok(())
}

#[ruio::test]
async fn timing_out_a_file_read_returns_the_untouched_buffer() -> io::Result<()> {
    use std::io::Write as _;
    use std::os::fd::OwnedFd;
    use std::os::unix::net::UnixStream;

    let (reader, mut peer) = UnixStream::pair()?;
    let file = File::from_std(OwnedFd::from(reader).into());
    let input = vec![9; 3];
    let ptr = input.as_ptr();
    let read: fs::portable::Read<'_, _> = file.read(Local(input, PhantomData));
    let (result, back) = within(read.timeout(Duration::from_millis(10))).await;
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
    assert_eq!(back.0.as_ptr(), ptr);
    assert_eq!(back.0, [9; 3]);
    // Let the worker finish using its own storage.
    peer.write_all(b"abc")?;
    Ok(())
}

#[ruio::test]
async fn close_releases_the_handle_but_not_a_pending_workers_descriptor() -> io::Result<()> {
    use std::io::{Read as _, Write as _};
    use std::os::fd::OwnedFd;
    use std::os::unix::net::UnixStream;
    use std::task::{Context, Waker};

    let (reader, mut writer) = UnixStream::pair()?;
    let file = File::from_std(OwnedFd::from(reader).into());
    {
        let mut read = std::pin::pin!(file.read(Vec::with_capacity(1)));
        assert!(
            read.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
    }
    ruio::time::timeout(Duration::from_secs(5), file.close())
        .await
        .expect("close need not drain the read")?;
    // The worker can still read the byte. Its descriptor closes afterwards.
    writer.write_all(b"x")?;
    writer.set_read_timeout(Some(Duration::from_secs(5)))?;
    assert_eq!(writer.read(&mut [0])?, 0);
    Ok(())
}

#[test]
fn open_mode_applies_only_when_creating_the_file() -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;

    futures_executor::block_on(async {
        let path = std::env::temp_dir().join(format!("ruio-fs-mode-{}", std::process::id()));
        let mut options = File::options();
        options.write(true).create_new(true).mode(0);
        let file = options.open_portable(&path).await?;
        let created = file.metadata().await?.mode();
        file.set_permissions(std::fs::Permissions::from_mode(0o600))
            .await?;
        let reopened = options.create_new(false).create(true).open(&path).await;
        fs::remove_file(&path).await?;
        assert_eq!(created & 0o777, 0);
        assert_eq!(reopened?.metadata().await?.mode() & 0o777, 0o600);
        Ok(())
    })
}

#[ruio::test]
async fn typed_directory_batches_keep_each_entry_and_its_snapshot() -> io::Result<()> {
    use std::collections::BTreeSet;
    use std::os::unix::fs::{DirBuilderExt, symlink};
    use std::path::PathBuf;

    struct Scratch(PathBuf);

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    let path = std::env::temp_dir().join(format!("ruio-typed-dir-{}", std::process::id()));
    std::fs::DirBuilder::new().mode(0o700).create(&path)?;
    let scratch = Scratch(path);
    let mut expected = BTreeSet::new();
    // Mixed types in a directory wider than two refills.
    for index in 0..45 {
        for prefix in ["file", "dir", "link"] {
            let name = format!("{prefix}-{index:02}");
            let path = scratch.0.join(&name);
            match prefix {
                "file" => std::fs::write(path, b"contents")?,
                "dir" => std::fs::create_dir(path)?,
                _ => symlink(if index % 2 == 0 { "dir-00" } else { "missing" }, path)?,
            }
            expected.insert(name);
        }
    }

    let mut dir = within(fs::read_dir_with_file_type(&scratch.0)).await?;
    let mut retained = None;
    while let Some(item) = within(dir.next_entry()).await? {
        let name = item.entry.file_name().into_string().expect("ASCII name");
        assert!(expected.remove(&name), "duplicate or unexpected {name}");
        assert_eq!(item.entry.path(), scratch.0.join(&name));
        let file_type = item.file_type?;
        assert_eq!(file_type.is_file(), name.starts_with("file-"));
        assert_eq!(file_type.is_dir(), name.starts_with("dir-"));
        assert_eq!(file_type.is_symlink(), name.starts_with("link-"));
        if name == "file-00" {
            retained = Some((item.entry, file_type));
        }
    }
    assert!(expected.is_empty(), "missing {expected:?}");
    assert!(within(dir.next_entry()).await?.is_none());
    drop(dir);

    // Metadata still looks up the entry by name, not through the snapshot.
    let (entry, snapshot) = retained.expect("file-00");
    std::fs::remove_file(entry.path())?;
    std::fs::create_dir(entry.path())?;
    assert!(snapshot.is_file());
    assert!(within(entry.metadata()).await?.is_dir());
    Ok(())
}

#[test]
fn path_work_needs_no_runtime_and_resize_uses_the_open_handle() -> io::Result<()> {
    futures_executor::block_on(async {
        let path = std::env::temp_dir().join(format!("ruio-fs-unlinked-{}", std::process::id()));
        let file = File::options()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .await?;
        fs::write(&path, Local(vec![0xff], PhantomData)).await?;
        assert_eq!(
            fs::read_to_string(&path).await.unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        let readonly = File::open(&path).await?;
        fs::remove_file(&path).await?;
        assert!(readonly.set_len(0).await.is_err());
        drop(file.set_len(32)); // Unpolled: the worker must not be started.
        assert_eq!(file.metadata().await?.len(), 1);
        file.set_len(2).await?;
        assert_eq!(readonly.metadata().await?.len(), 2);
        let perm = file.metadata().await?.permissions();
        file.set_permissions(perm).await?;
        Ok(())
    })
}
