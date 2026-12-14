//! The adapter for a child's pipes: tokio's, futures-io's and hyper's
//! traits over the pipes of a child that copies its input to its output,
//! `cat`, or a Windows copying filter, each pipe with its own direction.

#![cfg(all(feature = "tokio", feature = "futures-io", feature = "hyper", ruio_io))]

mod support;
#[cfg(ruio_iocp)]
#[path = "../../ruio/tests/support/windows_echo.rs"]
mod windows_echo;

use std::io;
use std::process::Stdio;

use ruio::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command};
use ruio_compat::PortableCompat;

use support::within;

/// The end of a line, as the copying child copies it byte for byte.
#[cfg(unix)]
const EOL: &str = "\n";
/// The end of a line, as the copying child copies it byte for byte.
#[cfg(ruio_iocp)]
const EOL: &str = "\r\n";

/// A `cat`, its input and output piped.
#[cfg(unix)]
fn cat() -> io::Result<Child> {
    Command::new("cat")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
}

/// A Windows text filter or the byte-copy fixture selected by cross CI.
#[cfg(ruio_iocp)]
fn cat() -> io::Result<Child> {
    windows_echo::command()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
}

/// `len` bytes that differ with `seed`, for the child to copy.
#[cfg(unix)]
fn payload(len: usize, seed: usize) -> Vec<u8> {
    support::pattern(len, seed)
}

/// `len` bytes or so that differ with `seed`, for the child to copy:
/// lines of printable text, each ending in CRLF.
#[cfg(ruio_iocp)]
fn payload(len: usize, seed: usize) -> Vec<u8> {
    let mut data = Vec::with_capacity(len + 64);
    let mut line = seed;
    while data.len() < len {
        data.extend_from_slice(format!("line {line} of the payload, seeded {seed}\r\n").as_bytes());
        line += 1;
    }
    data
}

/// The adapters of a child's input and output.
fn adapt(child: &mut Child) -> (PortableCompat<ChildStdin>, PortableCompat<ChildStdout>) {
    let stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    (PortableCompat::new(stdin), PortableCompat::new(stdout))
}

#[test]
fn the_adapters_have_the_traits_of_their_direction() {
    fn assert_reader<T>()
    where
        T: Send + Sync + Unpin + tokio::io::AsyncRead + futures_io::AsyncRead + hyper::rt::Read,
    {
    }
    fn assert_writer<T>()
    where
        T: Send + Sync + Unpin + tokio::io::AsyncWrite + futures_io::AsyncWrite + hyper::rt::Write,
    {
    }
    assert_reader::<PortableCompat<ChildStdout>>();
    assert_reader::<PortableCompat<ChildStderr>>();
    assert_writer::<PortableCompat<ChildStdin>>();
}

/// Register the child's exit and its stdout from distinct foreign tasks.
/// Neither can complete before the parent writes and closes stdin.
#[cfg(any(ruio_uring, ruio_iocp, feature = "tokio-reactor"))]
#[test]
fn foreign_tasks_are_woken_for_a_child_and_its_pipe() -> io::Result<()> {
    use std::future::poll_fn;
    use std::pin::pin;

    #[cfg(ruio_epoll)]
    use ruio::io::{clear_foreign_epoll as clear_foreign, set_foreign_epoll as set_foreign};
    #[cfg(ruio_kqueue)]
    use ruio::io::{clear_foreign_kqueue as clear_foreign, set_foreign_kqueue as set_foreign};
    use ruio::sync::oneshot;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn armed<F: Future>(future: F, ready: oneshot::Sender<()>) -> F::Output {
        let mut future = pin!(future);
        let mut ready = Some(ready);
        poll_fn(|cx| {
            let polled = future.as_mut().poll(cx);
            if let Some(ready) = ready.take() {
                assert!(polled.is_pending(), "child is still waiting for input");
                ready.send(()).unwrap();
            }
            polled
        })
        .await
    }

    support::with_foreign_io(|| {
        let mut builder = tokio::runtime::Builder::new_current_thread();
        #[cfg(any(ruio_epoll, ruio_kqueue))]
        let idle = ruio::Runtime::new()?;
        #[cfg(any(ruio_epoll, ruio_kqueue))]
        {
            // Only Tokio is turning. Its socket/pipe reactor must take the
            // wait even though a native fallback has also been configured.
            idle.block_on(async { set_foreign() })?;
            ruio::io::set_foreign_reactor(&ruio_compat::TokioReactor);
            builder.enable_io();
        }
        let runtime = builder.enable_time().build()?;
        let result = runtime.block_on(async {
            let mut child = cat()?;
            let (mut stdin, mut stdout) = adapt(&mut child);
            let (read_armed, reading) = oneshot::channel();
            let reader = tokio::spawn(async move {
                let mut bytes = Vec::new();
                armed(stdout.read_to_end(&mut bytes), read_armed).await?;
                io::Result::Ok(bytes)
            });
            let (wait_armed, waiting) = oneshot::channel();
            let waiter = tokio::spawn(async move { armed(child.wait(), wait_armed).await });
            // The timeout polls the joins, not the I/O; it cannot supply a
            // missing wake to the reader or the waiter.
            tokio::time::timeout(support::PATIENCE, async {
                reading.await.unwrap();
                waiting.await.unwrap();
                let data = payload(256 << 10, 17);
                stdin.write_all(&data).await?;
                stdin.flush().await?;
                drop(stdin);
                assert!(reader.await.unwrap()? == data);
                assert!(waiter.await.unwrap()?.success());
                Ok(())
            })
            .await
            .expect("foreign child waits finished")
        });
        #[cfg(any(ruio_epoll, ruio_kqueue))]
        clear_foreign();
        result
    })
}

/// tokio's traits: a megabyte written by one task while another reads it,
/// so that both pipes fill and both sides wait. Dropping the writer, not
/// flushing or shutting it down, ends the child's input.
#[ruio::test]
async fn tokio_traits_carry_data_through_a_child() -> io::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut child = cat()?;
    let (mut stdin, mut stdout) = adapt(&mut child);
    let data = payload(1 << 20, 5);
    let expected = data.clone();
    let writer = ruio::spawn(async move {
        stdin.write_all(&data).await?;
        stdin
            .write_all(format!("a small line{EOL}").as_bytes())
            .await?;
        let another = format!("another{EOL}");
        let bufs = [
            io::IoSlice::new(b"and "),
            io::IoSlice::new(another.as_bytes()),
        ];
        assert!(tokio::io::AsyncWrite::is_write_vectored(&stdin));
        let written = stdin.write_vectored(&bufs).await?;
        assert_eq!(written, 4 + another.len());
        stdin.flush().await?;
        stdin.shutdown().await?;
        // Dropped here, which closes the pipe: the child's input ends.
        io::Result::Ok(())
    });
    let mut out = Vec::new();
    within(stdout.read_to_end(&mut out)).await?;
    within(writer).await.unwrap()?;
    let (body, tail) = out.split_at(expected.len().min(out.len()));
    assert!(body == expected);
    assert_eq!(
        tail,
        format!("a small line{EOL}and another{EOL}").as_bytes()
    );
    assert!(within(child.wait()).await?.success());
    Ok(())
}

/// futures-io's traits, likewise; closing drains staged writes, and the
/// pipe closes as the adapter is dropped.
#[ruio::test]
async fn futures_io_traits_carry_data_through_a_child() -> io::Result<()> {
    use futures_util::{AsyncReadExt, AsyncWriteExt};

    let mut child = cat()?;
    let (mut stdin, mut stdout) = adapt(&mut child);
    let data = payload(1 << 20, 9);
    let expected = data.clone();
    let writer = ruio::spawn(async move {
        stdin.write_all(&data).await?;
        stdin
            .write_all(format!("through futures-io{EOL}").as_bytes())
            .await?;
        stdin.flush().await?;
        stdin.close().await?;
        drop(stdin);
        io::Result::Ok(())
    });
    let mut out = Vec::new();
    within(stdout.read_to_end(&mut out)).await?;
    within(writer).await.unwrap()?;
    let (body, tail) = out.split_at(expected.len().min(out.len()));
    assert!(body == expected);
    assert_eq!(tail, format!("through futures-io{EOL}").as_bytes());
    assert!(within(child.wait()).await?.success());
    Ok(())
}

/// tokio's `BufReader` over the output reads it line by line, as each line
/// is written.
#[cfg(unix)]
#[ruio::test]
async fn a_buffered_reader_reads_a_child_line_by_line() -> io::Result<()> {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let mut child = cat()?;
    let (mut stdin, stdout) = adapt(&mut child);
    let mut lines = BufReader::new(stdout);
    for line in ["first\n", "second line\n", "\n", "the last\n"] {
        within(stdin.write_all(line.as_bytes())).await?;
        let mut buf = Vec::new();
        within(lines.read_until(b'\n', &mut buf)).await?;
        assert_eq!(buf, line.as_bytes());
    }
    drop(stdin);
    let mut buf = Vec::new();
    assert_eq!(
        within(lines.read_until(b'\n', &mut buf)).await?,
        0,
        "the end"
    );
    assert!(within(child.wait()).await?.success());
    Ok(())
}

/// tokio's `BufReader` over the output reads it line by line, as the child
/// writes each line, a second apart, and then the end.
#[cfg(ruio_iocp)]
#[ruio::test]
async fn a_buffered_reader_reads_a_child_line_by_line() -> io::Result<()> {
    use tokio::io::{AsyncBufReadExt, BufReader};

    let mut child = Command::new("cmd")
        .args(["/d", "/c"])
        .raw_arg("echo first& ping -n 2 127.0.0.1 >nul& echo second line& echo.& echo the last")
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut lines = BufReader::new(PortableCompat::new(child.stdout.take().unwrap()));
    for line in ["first\r\n", "second line\r\n", "\r\n", "the last\r\n"] {
        let mut buf = Vec::new();
        within(lines.read_until(b'\n', &mut buf)).await?;
        assert_eq!(buf, line.as_bytes());
    }
    let mut buf = Vec::new();
    assert_eq!(
        within(lines.read_until(b'\n', &mut buf)).await?,
        0,
        "the end"
    );
    assert!(within(child.wait()).await?.success());
    Ok(())
}

/// The standard error is read through its adapter, as the output is.
#[ruio::test]
async fn standard_error_is_read_through_the_adapter() -> io::Result<()> {
    use tokio::io::AsyncReadExt;

    #[cfg(unix)]
    let mut child = Command::new("sh")
        .args(["-c", "echo out; echo err >&2"])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()?;
    #[cfg(ruio_iocp)]
    let mut child = Command::new("cmd")
        .args(["/d", "/c"])
        .raw_arg("echo out& echo err>&2")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()?;
    let mut stderr = PortableCompat::new(child.stderr.take().unwrap());
    let mut out = String::new();
    within(stderr.read_to_string(&mut out)).await?;
    assert_eq!(out, format!("err{EOL}"));
    assert!(within(child.wait()).await?.success());
    Ok(())
}

/// hyper's traits, called through them: a write and a read through the
/// child, and a shutdown that leaves the pipe open until the adapter is
/// dropped.
#[ruio::test]
async fn hyper_traits_carry_data_through_a_child() -> io::Result<()> {
    use std::future::poll_fn;
    use std::mem::MaybeUninit;
    use std::pin::Pin;

    use hyper::rt::{Read, ReadBuf, Write};

    let mut child = cat()?;
    let (mut stdin, mut stdout) = adapt(&mut child);
    assert!(stdin.is_write_vectored());
    let written = within(poll_fn(|cx| {
        Pin::new(&mut stdin).poll_write(cx, b"through hyper")
    }))
    .await?;
    assert_eq!(written, 13);
    within(poll_fn(|cx| Pin::new(&mut stdin).poll_flush(cx))).await?;
    within(poll_fn(|cx| Pin::new(&mut stdin).poll_shutdown(cx))).await?;
    // Still open: the child copies what is written after the shutdown.
    #[cfg(unix)]
    let last = "!";
    // Finish the last line sent to the Windows text filter.
    #[cfg(ruio_iocp)]
    let last = "!\r\n";
    within(poll_fn(|cx| {
        Pin::new(&mut stdin).poll_write(cx, last.as_bytes())
    }))
    .await?;
    drop(stdin);
    let mut out = Vec::new();
    loop {
        let mut room = [MaybeUninit::<u8>::uninit(); 64];
        let mut buf = ReadBuf::uninit(&mut room);
        within(poll_fn(|cx| {
            Pin::new(&mut stdout).poll_read(cx, buf.unfilled())
        }))
        .await?;
        if buf.filled().is_empty() {
            break;
        }
        out.extend_from_slice(buf.filled());
    }
    assert_eq!(out, format!("through hyper{last}").as_bytes());
    assert!(within(child.wait()).await?.success());
    Ok(())
}
