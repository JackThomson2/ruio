//! Connecting to the first of a host's addresses to answer, as Happy
//! Eyeballs does (RFC 8305).

use std::future::{Future, poll_fn};
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use super::addr::{self, ToSocketAddrs};
use crate::time::{Sleep, sleep};

/// How long an attempt may go unanswered before the next address is tried
/// beside it: RFC 8305's recommendation.
const CONNECTION_ATTEMPT_DELAY: Duration = Duration::from_millis(250);

/// Connects to the first of `addr`'s addresses to accept a connection, as
/// Happy Eyeballs does (RFC 8305): the address families take turns, in the
/// order the system sorted them, and the next address is tried beside those
/// still trying once the latest has gone unanswered for
/// [`CONNECTION_ATTEMPT_DELAY`], or at once when every attempt has failed.
/// The first to connect wins; dropping the others closes their sockets. So
/// an address that does not answer holds the connection up a quarter of a
/// second, rather than the minute and more the kernel sends a connection
/// request for, keeping the device's radio up, before it fails it.
///
/// A thread outside a runtime has no timer: polled there, an attempt starts
/// only once those before it have failed.
///
/// # Errors
///
/// What resolving `addr` reports, the error of the last attempt to fail, or
/// `InvalidInput` if `addr` resolves to no address.
pub(super) async fn connect_tcp<T, F: Future<Output = io::Result<T>>>(
    addr: impl ToSocketAddrs,
    mut connect: impl FnMut(SocketAddr) -> F,
) -> io::Result<T> {
    let mut addrs = interleave(addr::resolve(&addr).await?).into_iter();
    let mut attempts: Vec<Pin<Box<F>>> = Vec::new();
    let mut last = None;
    // When to try the next address beside those trying: one address alone
    // needs no timer.
    let mut next = (addrs.len() > 1).then(|| sleep(CONNECTION_ATTEMPT_DELAY));
    poll_fn(|cx| {
        loop {
            let mut i = 0;
            while let Some(attempt) = attempts.get_mut(i) {
                match attempt.as_mut().poll(cx) {
                    Poll::Ready(Ok(stream)) => return Poll::Ready(Ok(stream)),
                    Poll::Ready(Err(err)) => {
                        last = Some(err);
                        drop(attempts.swap_remove(i));
                    }
                    Poll::Pending => i += 1,
                }
            }
            if addrs.len() == 0 {
                if !attempts.is_empty() {
                    return Poll::Pending;
                }
                let err = last.take().unwrap_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "could not resolve to any addresses",
                    )
                });
                return Poll::Ready(Err(err));
            }
            if !attempts.is_empty() && !elapsed(&mut next, cx) {
                return Poll::Pending;
            }
            if let Some(next) = &mut next {
                next.reset(Instant::now() + CONNECTION_ATTEMPT_DELAY);
            }
            attempts.extend(addrs.next().map(|addr| Box::pin(connect(addr))));
        }
    })
    .await
}

/// Whether the delay before the next attempt has passed. A thread outside a
/// runtime cannot wait for it, and it does not pass there.
fn elapsed(next: &mut Option<Sleep>, cx: &mut Context<'_>) -> bool {
    next.as_mut()
        .is_some_and(|next| crate::try_handle().is_some() && Pin::new(next).poll(cx).is_ready())
}

/// `addrs`, in the order the system sorted them, with the address families
/// taking turns, the first address's first (RFC 8305, section 4).
fn interleave(addrs: impl Iterator<Item = SocketAddr>) -> Vec<SocketAddr> {
    let mut addrs = addrs.peekable();
    let Some(leading) = addrs.peek().map(SocketAddr::is_ipv4) else {
        return Vec::new();
    };
    let (same, other): (Vec<_>, Vec<_>) = addrs.partition(|addr| addr.is_ipv4() == leading);
    let mut order = Vec::with_capacity(same.len() + other.len());
    let (mut same, mut other) = (same.into_iter(), other.into_iter());
    loop {
        match (same.next(), other.next()) {
            (None, None) => return order,
            (one, another) => order.extend(one.into_iter().chain(another)),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future::pending;
    use std::net::{Ipv4Addr, Ipv6Addr};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    use super::*;
    use crate::time::timeout;

    fn v4(last: u8) -> SocketAddr {
        (Ipv4Addr::new(192, 0, 2, last), 80).into()
    }

    fn v6(last: u16) -> SocketAddr {
        (Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, last), 80).into()
    }

    fn run<F: Future>(future: F) -> F::Output {
        crate::Runtime::new().unwrap().block_on(future)
    }

    /// Sets its flag as it is dropped.
    struct Dropped(Arc<AtomicBool>);

    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[test]
    fn the_address_families_take_turns_the_first_address_first() {
        let sorted = [v6(1), v6(2), v4(1), v4(2), v4(3)];
        let turns = [v6(1), v4(1), v6(2), v4(2), v4(3)];
        assert_eq!(interleave(sorted.into_iter()), turns);
        assert_eq!(
            interleave([v4(1), v4(2), v6(1)].into_iter()),
            [v4(1), v6(1), v4(2)]
        );
        assert_eq!(interleave(std::iter::empty()), []);
    }

    /// The first address never answers: the second is tried beside it once
    /// the attempt delay has passed, and the first is dropped once the
    /// second connects.
    #[test]
    fn an_unanswered_address_holds_up_the_next_by_the_attempt_delay() {
        let abandoned = Arc::new(AtomicBool::new(false));
        let addrs = [v6(1), v4(1)];
        let started = Instant::now();
        let connecting = connect_tcp(&addrs[..], |addr| {
            let unanswered = (addr == v6(1)).then(|| Dropped(Arc::clone(&abandoned)));
            async move {
                if let Some(_dropped) = unanswered {
                    pending::<()>().await;
                }
                Ok(addr)
            }
        });
        let connected = run(timeout(Duration::from_secs(5), connecting));
        assert_eq!(
            connected.expect("the second address was tried").unwrap(),
            v4(1)
        );
        assert!(started.elapsed() >= CONNECTION_ATTEMPT_DELAY);
        assert!(abandoned.load(Ordering::SeqCst));
    }

    /// The first address fails at once: the second is tried then, without
    /// waiting out the attempt delay, and its error is the one reported
    /// when it fails too.
    #[test]
    fn a_failed_attempt_starts_the_next_at_once() {
        let starts = Mutex::new(Vec::new());
        let connected = run(connect_tcp(&[v6(1), v4(1)][..], |addr| {
            starts.lock().unwrap().push(Instant::now());
            async move {
                let kind = if addr == v6(1) {
                    io::ErrorKind::ConnectionRefused
                } else {
                    io::ErrorKind::TimedOut
                };
                Err::<SocketAddr, _>(io::Error::from(kind))
            }
        }));
        assert_eq!(connected.unwrap_err().kind(), io::ErrorKind::TimedOut);
        let starts = starts.into_inner().unwrap();
        assert_eq!(starts.len(), 2);
        assert!(starts[1] - starts[0] < CONNECTION_ATTEMPT_DELAY);
    }

    /// Outside a runtime there is no timer, and an attempt follows a failure.
    #[test]
    fn outside_a_runtime_an_attempt_follows_a_failure() {
        let connected =
            futures_executor::block_on(connect_tcp(&[v6(1), v4(1)][..], |addr| async move {
                if addr == v6(1) {
                    Err(io::ErrorKind::ConnectionRefused.into())
                } else {
                    Ok(addr)
                }
            }));
        assert_eq!(connected.unwrap(), v4(1));
    }
}
