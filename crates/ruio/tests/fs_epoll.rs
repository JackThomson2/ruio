//! What the epoll build's files do beyond the blocking pool's: a read that
//! the kernel can make without waiting is made where it is polled.

#![cfg(ruio_epoll)]

mod support;

use std::cell::Cell;
use std::future::{Future, poll_fn};
use std::io::{self, Seek as _};
use std::mem::MaybeUninit;
use std::os::fd::AsRawFd;
use std::path::PathBuf;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::Poll;

use ruio::buf::BufPool;
use ruio::fs::File;

use support::{skipped, within};

/// A file of the test's own in the temporary directory, removed when
/// dropped.
struct Scratch(PathBuf);

impl Scratch {
    /// The file, holding `data`, which the page cache has as it is written.
    fn holding(test: &str, data: &[u8]) -> io::Result<Self> {
        let name = format!("ruio-fs-epoll-{test}-{}", std::process::id());
        let scratch = Self(std::env::temp_dir().join(name));
        std::fs::write(&scratch.0, data)?;
        Ok(scratch)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Whether the kernel says of a read of `file` that it would wait, rather
/// than wait. Not every file system has it say: tmpfs does not, and what
/// these tests pin needs one that does.
fn says_when_a_read_would_wait(file: &std::fs::File) -> bool {
    let mut byte = MaybeUninit::<u8>::uninit();
    let room = libc::iovec {
        iov_base: byte.as_mut_ptr().cast(),
        iov_len: 1,
    };
    // bionic's preadv2() is there from API level 33 on, so the call is made
    // by its number, as the library makes it: each argument a long, and
    // the offset, 0, as two, the low half first.
    let fd = libc::c_long::from(file.as_raw_fd());
    let (count, at_low, at_high): (libc::c_long, libc::c_long, libc::c_long) = (1, 0, 0);
    let flags = libc::c_long::from(libc::RWF_NOWAIT);
    // SAFETY: the kernel writes at most the one byte the iovec names.
    let read = unsafe {
        libc::syscall(
            libc::SYS_preadv2,
            fd,
            &raw const room,
            count,
            at_low,
            at_high,
            flags,
        )
    };
    let says = read >= 0 || io::Error::last_os_error().raw_os_error() == Some(libc::EAGAIN);
    if !says {
        skipped("the file system does not say whether a read would wait");
    }
    says
}

/// Polls `future` once, where it lies, and returns what it completed
/// with, if it did.
async fn first_poll<F: Future + Unpin>(future: &mut F) -> Option<F::Output> {
    poll_fn(|cx| {
        Poll::Ready(match Pin::new(&mut *future).poll(cx) {
            Poll::Ready(output) => Some(output),
            Poll::Pending => None,
        })
    })
    .await
}

/// Reads at an offset, at the position and through the poll method take
/// what the page cache holds as they are first polled, with no job to
/// wait for; the end of the file is a job's to find.
#[ruio::test]
async fn a_read_of_what_the_cache_holds_completes_at_its_first_poll() -> io::Result<()> {
    let scratch = Scratch::holding("cached", b"0123456789")?;
    let mut file = within(File::open(&scratch.0)).await?;
    if !says_when_a_read_would_wait(file.as_std()?) {
        return Ok(());
    }

    let mut read = file.read_at(Vec::with_capacity(4), 3);
    let (taken, buf) = first_poll(&mut read).await.expect("a job for cached data");
    assert_eq!((taken?, &buf[..]), (4, &b"3456"[..]));

    // At the position, which moves on.
    let mut read = file.read(Vec::with_capacity(6));
    let (taken, buf) = first_poll(&mut read).await.expect("a job for cached data");
    assert_eq!((taken?, &buf[..]), (6, &b"012345"[..]));
    assert_eq!(file.as_std()?.stream_position()?, 6);

    {
        let mut exact = pin!(file.read_exact_at(Vec::with_capacity(10), 0));
        let (filled, buf) = first_poll(&mut exact).await.expect("a job for cached data");
        filled?;
        assert_eq!(buf, b"0123456789");
    }

    let mut room = [MaybeUninit::<u8>::uninit(); 3];
    let mut read = poll_fn(|cx| file.poll_read(cx, &mut room));
    let taken = first_poll(&mut read)
        .await
        .expect("a job for cached data")?;
    // SAFETY: the read initialized the first `taken` bytes.
    let read = unsafe { std::slice::from_raw_parts(room.as_ptr().cast::<u8>(), taken) };
    assert_eq!(read, b"678");

    let (taken, _) = within(file.read_at(Vec::with_capacity(4), 10)).await;
    assert_eq!(taken?, 0, "nothing past the end");
    Ok(())
}

/// A read of data that the cache has let go of would wait, and is a job.
/// It does not stop the asking: the next read, of what the job brought
/// back into the cache, is made as it is first polled.
#[ruio::test]
async fn a_read_that_would_wait_is_a_job_and_the_next_is_not() -> io::Result<()> {
    const BLOCK: usize = 4096;
    let scratch = Scratch::holding("evicted", &[5; 2 * BLOCK])?;
    let plain = std::fs::File::open(&scratch.0)?;
    if !says_when_a_read_would_wait(&plain) {
        return Ok(());
    }
    // On the device, so that the cache can let go of it.
    plain.sync_all()?;
    // SAFETY: posix_fadvise takes a descriptor and numbers, and touches no
    // memory.
    let advised =
        unsafe { libc::posix_fadvise(plain.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
    assert_eq!(advised, 0, "posix_fadvise");
    let file = File::from_std(plain);

    let mut read = file.read_at(Vec::with_capacity(BLOCK), 0);
    if first_poll(&mut read).await.is_some() {
        skipped("the cache kept the data it was asked to let go of");
        return Ok(());
    }
    let (taken, buf) = within(read).await;
    assert_eq!((taken?, &buf[..]), (BLOCK, &[5; BLOCK][..]));

    let mut read = file.read_at(buf, 0);
    let (taken, _) = first_poll(&mut read).await.expect("a job for cached data");
    assert_eq!(taken?, BLOCK);
    Ok(())
}

/// A stream of a file in the page cache has its first item as it is first
/// polled, read where it was polled, and the rest in order to the end,
/// which a job finds.
#[ruio::test]
async fn a_stream_of_what_the_cache_holds_yields_at_its_first_poll() -> io::Result<()> {
    let data: Vec<u8> = (0..40_000).map(|index| (index % 251) as u8).collect();
    let scratch = Scratch::holding("stream", &data)?;
    let file = within(File::open(&scratch.0)).await?;
    if !says_when_a_read_would_wait(file.as_std()?) {
        return Ok(());
    }
    let pool = BufPool::new(4, 4096)?;
    let mut stream = file.read_stream(&pool);
    let first = poll_fn(|cx| Poll::Ready(stream.poll_next(cx))).await;
    let Poll::Ready(Some(first)) = first else {
        panic!("a job for cached data");
    };
    let mut read = first?.to_vec();
    while let Some(chunk) = within(stream.next()).await {
        read.extend_from_slice(&chunk?);
    }
    assert!(read == data);
    assert!(stream.is_ended());
    Ok(())
}

/// A task that reads cached data again and again spends its budget on the
/// reads, and so yields to the thread's other tasks, as one whose every
/// read is a job does.
#[ruio::test]
async fn a_loop_of_cached_reads_lets_the_other_tasks_run() -> io::Result<()> {
    const READS: usize = 1000;
    let scratch = Scratch::holding("budget", b"data")?;
    let file = within(File::open(&scratch.0)).await?;
    if !says_when_a_read_would_wait(file.as_std()?) {
        return Ok(());
    }
    let done = Rc::new(Cell::new(0));
    let bystander = ruio::spawn({
        let done = done.clone();
        async move { done.get() }
    });
    let mut buf = Vec::with_capacity(4);
    for _ in 0..READS {
        let (taken, back) = file.read_at(buf, 0).await;
        assert_eq!(taken?, 4);
        buf = back;
        done.set(done.get() + 1);
    }
    let seen = within(bystander).await.unwrap();
    assert!(seen < READS, "the bystander ran after all {seen} reads");
    Ok(())
}
