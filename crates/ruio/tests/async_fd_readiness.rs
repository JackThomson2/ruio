//! Owned-buffer transfers on the local readiness engines.
#![cfg(any(ruio_epoll, ruio_kqueue))]

mod support;

use std::fs::OpenOptions;
use std::io::{self, ErrorKind, PipeReader, PipeWriter};
use std::net::Shutdown;
use std::os::fd::{AsFd, AsRawFd};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::net::{UnixDatagram, UnixStream};
use std::time::Duration;

use futures_util::FutureExt;
use ruio::io::{AsyncFd, AsyncRead, AsyncWrite, copy};
use support::within;

fn nonblocking(fd: &impl AsFd) -> io::Result<()> {
    let fd = fd.as_fd().as_raw_fd();
    let enabled: libc::c_int = 1;
    // SAFETY: This sets nonblocking mode on the live pipe. The ioctl
    // reads one initialized int.
    let result = unsafe { libc::ioctl(fd, libc::FIONBIO, &raw const enabled) };
    if result == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn pipe() -> io::Result<(AsyncFd<PipeReader>, AsyncFd<PipeWriter>)> {
    let (reader, writer) = io::pipe()?;
    nonblocking(&reader)?;
    nonblocking(&writer)?;
    Ok((AsyncFd::new(reader)?, AsyncFd::new(writer)?))
}

#[ruio::test]
async fn pipe_read_timeout_and_drop_release_the_wait() -> io::Result<()> {
    within(async {
        let (reader, writer) = pipe()?;
        let mut first = Box::pin(reader.read(Vec::with_capacity(1)));
        assert!(first.as_mut().now_or_never().is_none());
        assert_eq!(
            reader.readable().await.unwrap_err().kind(),
            ErrorKind::AlreadyExists
        );
        drop(first);

        let buf = vec![7; 16];
        let ptr = buf.as_ptr();
        let mut timed = reader.read(buf).timeout(Duration::from_millis(10));
        let (result, buf) = (&mut timed).await;
        assert_eq!(result.unwrap_err().kind(), ErrorKind::TimedOut);
        assert_eq!(buf.as_ptr(), ptr);
        assert_eq!(buf, [7; 16]);

        // Rearm while the completed timed-out future still owns its state.
        let mut next = reader.read(Vec::with_capacity(16));
        assert!((&mut next).now_or_never().is_none());
        assert_eq!(writer.write("abc").await.0?, 3);
        let (n, buf) = next.await;
        assert_eq!(n?, 3);
        assert_eq!(buf, b"abc");
        drop(timed);

        drop(writer);
        let (n, buf) = reader.read(buf).await;
        assert_eq!(n?, 0);
        assert_eq!(buf, b"abc");
        Ok(())
    })
    .await
}

#[ruio::test]
async fn async_io_waits_for_the_owner_call_to_make_progress() -> io::Result<()> {
    use std::io::{Read, Write};

    use ruio::io::portable::Interest;

    within(async {
        let (reader, writer) = pipe()?;
        let read = |pipe: &PipeReader| {
            let mut buf = [0; 8];
            (&*pipe).read(&mut buf).map(|n| buf[..n].to_vec())
        };
        let mut pending = Box::pin(reader.async_io(Interest::READABLE, read));
        assert!(pending.as_mut().now_or_never().is_none());
        let wrote = writer.async_io(Interest::WRITABLE, |pipe| (&*pipe).write(b"abc"));
        assert_eq!(wrote.await?, 3);
        assert_eq!(pending.await?, b"abc");
        let priority = reader.async_io(Interest::PRIORITY, read).await;
        assert_eq!(priority.unwrap_err().kind(), ErrorKind::Unsupported);
        Ok(())
    })
    .await
}

#[ruio::test]
async fn pipe_short_write_and_backpressure_preserve_unsent_bytes() -> io::Result<()> {
    within(async {
        let (reader, writer) = pipe()?;
        let (n, data) = writer.write(vec![42; 2 * 1024 * 1024]).await;
        let n = n?;
        assert!((1..data.len()).contains(&n));

        assert!(writer.write("discard").now_or_never().is_none());
        let buf = vec![99];
        let ptr = buf.as_ptr();
        let mut timed = writer.write(buf).timeout(Duration::from_millis(10));
        let (result, buf) = (&mut timed).await;
        assert_eq!(result.unwrap_err().kind(), ErrorKind::TimedOut);
        assert_eq!(buf.as_ptr(), ptr);
        assert_eq!(buf, [99]);
        let mut next = writer.write(buf);
        assert!((&mut next).now_or_never().is_none());

        let (result, received) = reader.read_exact(vec![0; n].into_boxed_slice()).await;
        result?;
        assert_eq!(&*received, &data[..n]);
        let (sent, buf) = next.await;
        assert_eq!(sent?, 1);
        assert_eq!(buf, [99]);
        drop(timed);

        drop(writer);
        let (result, tail) = reader.read_to_end(Vec::new()).await;
        assert_eq!(result?, 1);
        assert_eq!(tail, [99]);
        Ok(())
    })
    .await
}

#[cfg(ruio_kqueue)]
#[ruio::test]
async fn broken_pipe_keeps_its_buffer_and_suppresses_sigpipe() -> io::Result<()> {
    use std::sync::atomic::{AtomicBool, Ordering};

    static DELIVERED: AtomicBool = AtomicBool::new(false);
    extern "C" fn handler(_: libc::c_int) {
        DELIVERED.store(true, Ordering::Relaxed);
    }
    // SAFETY: the handler has the C signal-handler ABI and only sets a
    // lock-free atomic flag. No other test installs SIGPIPE handlers here.
    let old = unsafe { libc::signal(libc::SIGPIPE, handler as extern "C" fn(_) as usize) };
    assert_ne!(old, libc::SIG_ERR);
    struct Restore(libc::sighandler_t);
    impl Drop for Restore {
        fn drop(&mut self) {
            // SAFETY: restore the previous disposition returned by signal.
            unsafe { libc::signal(libc::SIGPIPE, self.0) };
        }
    }
    let _restore = Restore(old);
    let (reader, writer) = pipe()?;
    drop(reader);
    let buf = vec![42];
    let ptr = buf.as_ptr();
    let (result, buf) = within(writer.write(buf)).await;
    let err = result.unwrap_err();
    const F_GETNOSIGPIPE: libc::c_int = 74; // Darwin <sys/fcntl.h>.
    // SAFETY: query the flag on the parent's open descriptor.
    let protected = unsafe { libc::fcntl(writer.get_ref().as_raw_fd(), F_GETNOSIGPIPE) };
    if protected == -1 {
        assert_eq!(err.kind(), ErrorKind::Unsupported);
    } else {
        assert_eq!(protected, 1);
        assert_eq!(err.kind(), ErrorKind::BrokenPipe);
    }
    assert_eq!(buf.as_ptr(), ptr);
    assert_eq!(buf, [42]);

    assert!(!DELIVERED.load(Ordering::Relaxed), "write raised SIGPIPE");
    Ok(())
}

#[cfg(ruio_epoll)]
#[ruio::test]
async fn broken_pipe_returns_the_buffer_on_linux() -> io::Result<()> {
    // Rust ignores SIGPIPE. Linux has no per-pipe suppression flag.
    let (reader, writer) = pipe()?;
    drop(reader);
    let (result, buf) = within(writer.write(String::from("closed"))).await;
    assert_eq!(result.unwrap_err().kind(), ErrorKind::BrokenPipe);
    assert_eq!(buf, "closed");
    Ok(())
}

#[cfg(ruio_epoll)]
#[ruio::test]
async fn eventfd_waits_leave_the_counter_to_the_owner() -> io::Result<()> {
    use std::fs::File;
    use std::io::{Read, Write};
    use std::os::fd::FromRawFd;

    use ruio::io::portable;

    // SAFETY: eventfd takes an initial count and flags, no pointers.
    let raw = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
    if raw == -1 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: eventfd returned a fresh descriptor, now owned by the file.
    let file = unsafe { File::from_raw_fd(raw) };
    let local = AsyncFd::new(file)?;
    let mut wait = Box::pin(local.async_io(portable::Interest::READABLE, |mut fd| {
        let mut bytes = [0; 8];
        fd.read_exact(&mut bytes)?;
        Ok(u64::from_ne_bytes(bytes))
    }));
    assert!(wait.as_mut().now_or_never().is_none());
    local.get_ref().write_all(&7u64.to_ne_bytes())?;
    assert_eq!(within(wait).await?, 7);

    let portable = portable::AsyncFd::new(local.into_inner())?;
    let mut wait = Box::pin(portable.readable());
    assert!(wait.as_mut().now_or_never().is_none());
    portable.get_ref().write_all(&3u64.to_ne_bytes())?;
    let mut guard = within(wait).await?;
    let mut bytes = [0; 8];
    guard
        .try_io(|fd| fd.get_ref().read_exact(&mut bytes))
        .unwrap()?;
    assert_eq!(u64::from_ne_bytes(bytes), 3);
    Ok(())
}

#[ruio::test]
async fn empty_socket_transfers_do_not_receive_or_send_a_datagram() -> io::Result<()> {
    within(async {
        let (a, b) = UnixDatagram::pair()?;
        a.set_nonblocking(true)?;
        b.set_nonblocking(true)?;
        let tx = AsyncFd::new(a)?;
        let rx = AsyncFd::new(b)?;

        assert_eq!(tx.write("").await.0?, 0);
        assert_eq!(tx.write("abc").await.0?, 3);
        assert_eq!(rx.read(Vec::new()).await.0?, 0);
        let (n, buf) = rx.read(Vec::with_capacity(16)).await;
        assert_eq!(n?, 3);
        assert_eq!(buf, b"abc");
        Ok(())
    })
    .await
}

#[ruio::test]
async fn shut_down_socket_write_returns_the_original_buffer() -> io::Result<()> {
    let (socket, _peer) = UnixStream::pair()?;
    socket.set_nonblocking(true)?;
    let fd = AsyncFd::new(socket)?;
    fd.get_ref().shutdown(Shutdown::Write)?;
    let (result, buf) = within(fd.write(String::from("closed"))).await;
    assert_eq!(result.unwrap_err().kind(), ErrorKind::BrokenPipe);
    assert_eq!(buf, "closed");
    Ok(())
}

#[ruio::test]
async fn generic_copy_between_pipes() -> io::Result<()> {
    within(async {
        let (source, feed) = pipe()?;
        let (drain, sink) = pipe()?;
        let data: Vec<_> = (0..256 * 1024).map(|i| (i % 251) as u8).collect();
        let feed = ruio::spawn(async move { feed.write_all(data).await });
        let drain = ruio::spawn(async move { drain.read_to_end(Vec::new()).await });

        let n = copy(&source, &sink).await?;
        drop(sink);
        let (result, data) = feed.await.unwrap();
        result?;
        let (result, received) = drain.await.unwrap();
        assert_eq!(result? as u64, n);
        assert_eq!(received, data);
        Ok(())
    })
    .await
}

#[ruio::test]
async fn nonblocking_character_device_transfers_owned_bytes() -> io::Result<()> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(libc::O_NONBLOCK)
        .open("/dev/null")?;
    let fd = AsyncFd::new(file)?;
    assert_eq!(within(fd.write("device")).await.0?, 6);
    assert_eq!(within(fd.read(Vec::with_capacity(1))).await.0?, 0);
    Ok(())
}

#[ruio::test]
async fn regular_file_is_unsupported_only_for_owned_transfers() -> io::Result<()> {
    let path = std::env::temp_dir().join(format!("ruio-async-fd-{}", std::process::id()));
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(&path)?;
    std::fs::remove_file(path)?;
    let fd = AsyncFd::new(file)?;

    let (result, buf) = within(fd.read(vec![7; 16])).await;
    assert_eq!(result.unwrap_err().kind(), ErrorKind::Unsupported);
    assert_eq!(buf, [7; 16]);
    let (result, buf) = within(fd.write("file")).await;
    assert_eq!(result.unwrap_err().kind(), ErrorKind::Unsupported);
    assert_eq!(buf, "file");
    Ok(())
}
