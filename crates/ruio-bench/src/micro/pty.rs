//! Readiness for a terminal whose owner makes its own nonblocking reads.

use std::fs::File;
use std::future::poll_fn;
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd};
use std::pin::pin;
use std::ptr;
use std::task::Poll;

use super::{Load, rate, ruio_runtime, tokio_runtime};

fn pair() -> io::Result<(File, File)> {
    let (mut master, mut slave) = (-1, -1);
    // SAFETY: openpty writes the two descriptors on success. No name,
    // terminal settings or window size were requested.
    if unsafe {
        libc::openpty(
            &raw mut master,
            &raw mut slave,
            ptr::null_mut(),
            ptr::null(),
            ptr::null(),
        )
    } < 0
    {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: openpty just returned ownership of the master descriptor.
    let master = unsafe { File::from_raw_fd(master) };
    // SAFETY: the slave descriptor is distinct and newly owned as well.
    let slave = unsafe { File::from_raw_fd(slave) };
    let on: libc::c_int = 1;
    // SAFETY: FIONBIO reads one c_int; master is open.
    if unsafe { libc::ioctl(master.as_raw_fd(), libc::FIONBIO, &raw const on) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok((master, slave))
}

async fn measure<G, F: Future<Output = io::Result<G>>>(
    load: &Load,
    mut master: &File,
    mut slave: File,
    park: bool,
    readable: impl Fn() -> F,
    clear: impl Fn(&mut G),
) -> f64 {
    rate(load.measure, async || {
        let mut read = pin!(async {
            let mut byte = [0];
            loop {
                let mut guard = readable().await.expect("the master becomes readable");
                let result = master.read_exact(&mut byte);
                // There is only one byte per step. Do not time a cached
                // hint left over from the preceding read.
                clear(&mut guard);
                match result {
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                    result => result.expect("the master reads the byte"),
                }
                assert_eq!(byte, *b"x");
                break;
            }
        });
        if park {
            poll_fn(|cx| {
                assert!(read.as_mut().poll(cx).is_pending(), "the master is empty");
                Poll::Ready(())
            })
            .await;
        }
        slave.write_all(b"x").expect("the slave takes a byte");
        read.await;
    })
    .await
}

pub(super) fn ruio(load: &Load, park: bool) -> io::Result<f64> {
    use ruio::io::portable::{AsyncFd, AsyncFdReadyGuard};

    let (master, slave) = pair()?;
    ruio_runtime()?.block_on(async {
        let fd = AsyncFd::new(master)?;
        Ok(measure(
            load,
            fd.get_ref(),
            slave,
            park,
            || fd.readable(),
            AsyncFdReadyGuard::clear_ready,
        )
        .await)
    })
}

pub(super) fn tokio(load: &Load, park: bool) -> io::Result<f64> {
    use tokio::io::unix::{AsyncFd, AsyncFdReadyGuard};

    let (master, slave) = pair()?;
    tokio_runtime()?.block_on(async {
        let fd = AsyncFd::new(master)?;
        Ok(measure(
            load,
            fd.get_ref(),
            slave,
            park,
            || fd.readable(),
            AsyncFdReadyGuard::clear_ready,
        )
        .await)
    })
}
