//! Owned-buffer file operations on macOS.
#![cfg(ruio_kqueue)]

use std::io;
use std::marker::PhantomData;
use std::rc::Rc;

use ruio::buf::{IoBuf, IoBufMut};
use ruio::fs::{self, File};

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
async fn close_releases_the_handle_but_not_a_pending_workers_descriptor() -> io::Result<()> {
    use std::io::{Read as _, Write as _};
    use std::os::fd::OwnedFd;
    use std::os::unix::net::UnixStream;
    use std::task::{Context, Waker};
    use std::time::Duration;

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
