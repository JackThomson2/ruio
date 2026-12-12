//! Connecting to the first of a host's addresses to answer, as Happy
//! Eyeballs does (RFC 8305).

use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::io;
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::task::{Context, Poll};
use std::time::Duration;

use super::addr::{self, Addrs, ToSocketAddrs};
use crate::time::{self, Sleep, sleep};

/// How long an attempt may go unanswered before the next address is tried
/// beside it: RFC 8305's recommendation.
const CONNECTION_ATTEMPT_DELAY: Duration = Duration::from_millis(250);

/// Connects to the first of `addr`'s addresses to accept a connection, as
/// Happy Eyeballs does (RFC 8305): the address families take turns, in the
/// order the lookup found them, and the next address is tried beside those
/// still trying once the latest has gone unanswered for
/// [`CONNECTION_ATTEMPT_DELAY`], or at once when every attempt has failed.
/// The first to connect wins; dropping the others closes their sockets. So
/// an address that does not answer holds the connection up a quarter of a
/// second, rather than the minute and more the kernel sends a connection
/// request for, keeping the device's radio up, before it fails it.
///
/// The first attempt starts on the first address found, without waiting for
/// the lookup to find the rest, and the addresses it finds later take their
/// turns as they come.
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
    let mut lookup = pin!(addr::resolve(&addr));
    let mut resolving = true;
    let mut found = Vec::new();
    let mut candidates = Candidates::default();
    let mut attempts: Vec<Pin<Box<F>>> = Vec::new();
    let mut last = None;
    // When to try the next address beside those trying.
    let mut next = sleep(CONNECTION_ATTEMPT_DELAY);
    poll_fn(|cx| {
        loop {
            if resolving && let Poll::Ready(resolved) = lookup.as_mut().poll_addrs(cx, &mut found) {
                resolving = false;
                // An attempt's error, if one has failed, tells more.
                if let Err(err) = resolved {
                    last.get_or_insert(err);
                }
            }
            candidates.extend(found.drain(..));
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
            if candidates.is_empty() {
                if resolving || !attempts.is_empty() {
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
            next.reset(time::now() + CONNECTION_ATTEMPT_DELAY);
            attempts.extend(candidates.next().map(|addr| Box::pin(connect(addr))));
        }
    })
    .await
}

/// Whether the delay before the next attempt has passed. A thread outside a
/// runtime cannot wait for it, and it does not pass there.
fn elapsed(next: &mut Sleep, cx: &mut Context<'_>) -> bool {
    crate::try_handle().is_some() && Pin::new(next).poll(cx).is_ready()
}

/// The addresses still to try, the families taking turns, the first
/// address's family first (RFC 8305, section 4), and each family's in the
/// order found.
#[derive(Debug, Default)]
struct Candidates {
    /// Each family's addresses: IPv6's, then IPv4's.
    families: [VecDeque<SocketAddr>; 2],
    /// The family whose address is tried next, once one is found: at first
    /// the first address's.
    turn: Option<usize>,
}

impl Candidates {
    fn is_empty(&self) -> bool {
        self.families.iter().all(VecDeque::is_empty)
    }

    /// The address to try next, if one is left: of the family whose turn it
    /// is, or else of the other, whose turn is next.
    fn next(&mut self) -> Option<SocketAddr> {
        let turn = self.turn?;
        let addr = self.families[turn]
            .pop_front()
            .or_else(|| self.families[1 - turn].pop_front())?;
        self.turn = Some(1 - family(addr));
        Some(addr)
    }
}

impl Extend<SocketAddr> for Candidates {
    fn extend<I: IntoIterator<Item = SocketAddr>>(&mut self, addrs: I) {
        for addr in addrs {
            self.turn.get_or_insert(family(addr));
            self.families[family(addr)].push_back(addr);
        }
    }
}

/// Where [`Candidates`] keeps an address of `addr`'s family.
fn family(addr: SocketAddr) -> usize {
    usize::from(addr.is_ipv4())
}

#[cfg(test)]
mod tests {
    use std::future::pending;
    use std::net::{Ipv4Addr, Ipv6Addr};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Instant;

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

    /// The addresses `candidates` gives, in turn, until none is left.
    fn turns(candidates: &mut Candidates) -> Vec<SocketAddr> {
        std::iter::from_fn(|| candidates.next()).collect()
    }

    #[test]
    fn the_address_families_take_turns_the_first_address_first() {
        let mut candidates = Candidates::default();
        candidates.extend([v6(1), v6(2), v4(1), v4(2), v4(3)]);
        assert_eq!(turns(&mut candidates), [v6(1), v4(1), v6(2), v4(2), v4(3)]);
        let mut candidates = Candidates::default();
        candidates.extend([v4(1), v4(2), v6(1)]);
        assert_eq!(turns(&mut candidates), [v4(1), v6(1), v4(2)]);
        assert_eq!(turns(&mut Candidates::default()), []);
    }

    /// Addresses found once the attempts have begun take their turns with
    /// those left.
    #[test]
    fn addresses_found_later_take_their_turns() {
        let mut candidates = Candidates::default();
        candidates.extend([v6(1)]);
        assert_eq!(candidates.next(), Some(v6(1)));
        candidates.extend([v4(1), v4(2), v6(2)]);
        assert_eq!(turns(&mut candidates), [v4(1), v6(2), v4(2)]);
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

    /// The delay is counted on the runtime's clock: on one that a test has
    /// paused and moved an hour on, the attempts are still the delay apart.
    #[test]
    fn attempts_are_spaced_on_the_runtimes_clock() {
        let starts = Mutex::new(Vec::new());
        let runtime = crate::Runtime::builder()
            .start_paused(true)
            .build()
            .unwrap();
        let addrs = [v6(1), v4(1), v6(2)];
        let connected = runtime.block_on(async {
            time::advance(Duration::from_secs(3600)).await;
            connect_tcp(&addrs[..], |addr| {
                starts.lock().unwrap().push(time::now());
                async move {
                    if addr != v6(2) {
                        pending::<()>().await;
                    }
                    Ok(addr)
                }
            })
            .await
        });
        assert_eq!(connected.unwrap(), v6(2));
        let starts = starts.into_inner().unwrap();
        assert_eq!(starts[1] - starts[0], CONNECTION_ATTEMPT_DELAY);
        assert_eq!(starts[2] - starts[1], CONNECTION_ATTEMPT_DELAY);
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
