//! Addresses to connect to: literals, which resolve at once, and host
//! names, which the system's resolver looks up.

#[cfg(ruio_kqueue)]
use std::ffi::CString;
use std::future::{Future, Ready, ready};
use std::io;
use std::iter::Copied;
#[cfg(ruio_kqueue)]
use std::mem;
use std::net::{self, IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::option;
use std::pin::Pin;
use std::slice;
use std::task::{Context, Poll, ready};
use std::vec;

use ruio_executor::blocking::BlockingHandle;

pub(crate) use self::sealed::Addrs;
use self::sealed::{Internal, Sealed};
#[cfg(ruio_kqueue)]
use super::dns::{self, Lookup};

/// An address, or a host name and port, that resolves to socket addresses:
/// what [`portable::TcpStream::connect`](super::portable::TcpStream::connect) and
/// [`lookup_host`] take.
///
/// It is implemented for what the standard library's
/// [`ToSocketAddrs`](net::ToSocketAddrs) is implemented for: a
/// [`SocketAddr`], a [`SocketAddrV4`] or [`SocketAddrV6`], an IP address
/// with a port, a slice of addresses, a string such as `"127.0.0.1:80"`,
/// `"[::1]:80"` or `"example.com:80"`, a host with a port such as
/// `("example.com", 80)`, and references to any of these.
///
/// An address resolves to itself at once, with no allocation, no thread and
/// no runtime, and so does a string that parses as one. A host name is
/// looked up while the thread's tasks run. On macOS, iOS and watchOS the
/// system's resolver, mDNSResponder, looks it up with
/// `DNSServiceGetAddrInfo`, whose replies the runtime's kqueue waits for
/// with no thread: a connect starts on the first addresses found, and
/// [`lookup_host`] gives them all, IPv6's first. A host that the system
/// reads as a numeric address, such as `127.1`, resolves at once.
/// Elsewhere, and on a thread with no runtime, a host name goes to the
/// blocking pool, where `getaddrinfo(3)` resolves it on a thread of its own
/// ([`spawn_blocking`](crate::spawn_blocking)); the lookup costs the
/// string's copy, the job's allocation and the addresses it comes back with.
///
/// The trait is sealed: only this crate's types implement it, and only this
/// crate resolves through it.
pub trait ToSocketAddrs: Sealed {}

/// Resolves `addr`: ready at once for a literal, or once the lookup of a
/// host name completes.
#[inline]
pub(crate) fn resolve<T: ToSocketAddrs + ?Sized>(addr: &T) -> T::Future {
    addr.to_socket_addrs(Internal)
}

/// Resolves `host` to its socket addresses, as
/// [`portable::TcpStream::connect`](super::portable::TcpStream::connect) resolves what it is
/// given: an address, or a string that parses as one, resolves at once, and
/// a host name is looked up as [`ToSocketAddrs`] describes, so that the
/// thread's tasks run meanwhile. A bind that must not block resolves
/// its name here and binds the addresses, where
/// [`portable::TcpListener::bind`](super::portable::TcpListener::bind) would resolve on the
/// thread:
///
/// ```
/// use ruio::net::{portable::TcpListener, lookup_host};
///
/// # ruio::Runtime::new()?.block_on(async {
/// let addrs: Vec<_> = lookup_host("localhost:0").await?.collect();
/// let listener = TcpListener::bind(&addrs[..])?;
/// assert!(listener.local_addr()?.ip().is_loopback());
/// # std::io::Result::Ok(())
/// # })?;
/// # Ok::<(), std::io::Error>(())
/// ```
///
/// The future can be awaited from any thread, inside a runtime or not.
///
/// # Errors
///
/// What the lookup reports: on macOS, iOS and watchOS, `NotFound` if the
/// host has no address and `TimedOut` if the resolver gave up on it, and
/// elsewhere what `getaddrinfo(3)` reports; or `InvalidInput` if a string
/// has no port, or a port that is not a number.
pub async fn lookup_host(host: impl ToSocketAddrs) -> io::Result<impl Iterator<Item = SocketAddr>> {
    resolve(&host).await
}

/// The addresses a string resolves to: the one it parsed as, or those a
/// lookup found.
#[derive(Debug)]
pub enum OneOrMore {
    /// The address the string parsed as.
    One(option::IntoIter<SocketAddr>),
    /// The addresses a lookup found for the host name.
    More(vec::IntoIter<SocketAddr>),
}

impl Iterator for OneOrMore {
    type Item = SocketAddr;

    #[inline]
    fn next(&mut self) -> Option<SocketAddr> {
        match self {
            OneOrMore::One(one) => one.next(),
            OneOrMore::More(more) => more.next(),
        }
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            OneOrMore::One(one) => one.size_hint(),
            OneOrMore::More(more) => more.size_hint(),
        }
    }
}

/// Resolves a string: ready at once with the address it parsed as, or
/// awaiting the lookup of the host name.
#[derive(Debug)]
#[must_use = "futures do nothing unless polled"]
pub enum MaybeReady {
    /// The address the string parsed as, or why it names none, until it is
    /// taken.
    Ready(Option<io::Result<SocketAddr>>),
    /// The lookup, on a thread of the blocking pool.
    Lookup(BlockingHandle<io::Result<vec::IntoIter<SocketAddr>>>),
    /// The lookup, waited on by the runtime's kqueue.
    #[cfg(ruio_kqueue)]
    Query {
        /// The lookup.
        lookup: Lookup,
        /// The addresses it has found so far.
        found: Vec<SocketAddr>,
        /// The host and port, to look up on the blocking pool instead if
        /// the future moves to a thread with no runtime.
        host: (String, u16),
    },
}

impl MaybeReady {
    /// Resolves `host` on the blocking pool, as the standard library does on
    /// the thread.
    fn lookup<T>(host: T) -> Self
    where
        T: net::ToSocketAddrs<Iter = vec::IntoIter<SocketAddr>> + Send + 'static,
    {
        MaybeReady::Lookup(ruio_executor::spawn_blocking(move || {
            net::ToSocketAddrs::to_socket_addrs(&host)
        }))
    }
}

#[cfg(not(ruio_kqueue))]
impl MaybeReady {
    /// Resolves a string that is no socket address, such as
    /// `"example.com:80"`, on the blocking pool.
    fn host_port(s: &str) -> Self {
        MaybeReady::lookup(s.to_owned())
    }

    /// Resolves `host`, which is no IP address, with `port`, on the blocking
    /// pool.
    fn host(host: &str, port: u16) -> Self {
        MaybeReady::lookup((host.to_owned(), port))
    }
}

#[cfg(ruio_kqueue)]
impl MaybeReady {
    /// Resolves a string that is no socket address, such as
    /// `"example.com:80"`, split at its last colon into a host and a port,
    /// as the standard library splits it.
    fn host_port(s: &str) -> Self {
        let Some((host, port)) = s.rsplit_once(':') else {
            return MaybeReady::invalid("invalid socket address");
        };
        match port.parse() {
            Ok(port) => Sealed::to_socket_addrs(&(host, port), Internal),
            Err(_) => MaybeReady::invalid("invalid port value"),
        }
    }

    /// Resolves `host`, which is no IP address, with `port`: at once if the
    /// system reads it as a numeric address, or else waited on by the
    /// runtime's kqueue, or on the blocking pool if the thread has no
    /// runtime or the query cannot start.
    fn host(host: &str, port: u16) -> Self {
        let Ok(name) = CString::new(host) else {
            return MaybeReady::invalid("host name contains a NUL byte");
        };
        if let Some(addr) = dns::numeric(&name, port) {
            return MaybeReady::Ready(Some(Ok(addr)));
        }
        let host = (host.to_owned(), port);
        match Lookup::start(&name, port) {
            Ok(lookup) => MaybeReady::Query {
                lookup,
                found: Vec::new(),
                host,
            },
            Err(_) => MaybeReady::lookup(host),
        }
    }

    /// Ready at once with an `InvalidInput` error saying `why`.
    fn invalid(why: &'static str) -> Self {
        MaybeReady::Ready(Some(Err(io::Error::new(io::ErrorKind::InvalidInput, why))))
    }

    /// Turns a lookup on the runtime's kqueue to the blocking pool, as the
    /// future has moved to a thread with no runtime to wait on.
    fn fall_back_to_pool(&mut self) {
        if let MaybeReady::Query { host, .. } = self {
            *self = MaybeReady::lookup(mem::take(host));
        }
    }
}

impl Future for MaybeReady {
    type Output = io::Result<OneOrMore>;

    /// # Panics
    ///
    /// If polled again after it completed.
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match this {
            MaybeReady::Ready(addr) => {
                let addr = addr
                    .take()
                    .expect("`MaybeReady` polled after it completed")?;
                Poll::Ready(Ok(OneOrMore::One(Some(addr).into_iter())))
            }
            MaybeReady::Lookup(handle) => {
                // A `JoinError` is a panic inside the lookup: the job cannot
                // be cancelled, as nothing but this holds its handle.
                let found = ready!(Pin::new(handle).poll(cx)).map_err(io::Error::other)?;
                Poll::Ready(found.map(OneOrMore::More))
            }
            #[cfg(ruio_kqueue)]
            MaybeReady::Query { lookup, found, .. } => match ready!(lookup.poll_addrs(cx, found)) {
                Ok(()) => {
                    // IPv6 first, where RFC 8305 (section 4) starts, and each
                    // family in the order the resolver reported it.
                    found.sort_by_key(SocketAddr::is_ipv4);
                    Poll::Ready(Ok(OneOrMore::More(mem::take(found).into_iter())))
                }
                Err(err) if err.kind() == io::ErrorKind::Unsupported => {
                    this.fall_back_to_pool();
                    Pin::new(this).poll(cx)
                }
                Err(err) => Poll::Ready(Err(err)),
            },
        }
    }
}

impl Addrs for MaybeReady {
    /// The addresses of a lookup on the runtime's kqueue as it hands them
    /// over, and otherwise all at once.
    fn poll_addrs(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        found: &mut Vec<SocketAddr>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        #[cfg(ruio_kqueue)]
        if let MaybeReady::Query { lookup, .. } = this {
            match ready!(lookup.poll_addrs(cx, found)) {
                Err(err) if err.kind() == io::ErrorKind::Unsupported => this.fall_back_to_pool(),
                outcome => return Poll::Ready(outcome),
            }
        }
        found.extend(ready!(Pin::new(this).poll(cx))?);
        Poll::Ready(Ok(()))
    }
}

/// A literal's addresses, all at once.
impl<I: Iterator<Item = SocketAddr>> Addrs for Ready<io::Result<I>> {
    fn poll_addrs(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        found: &mut Vec<SocketAddr>,
    ) -> Poll<io::Result<()>> {
        found.extend(ready!(self.poll(cx))?);
        Poll::Ready(Ok(()))
    }
}

/// Ready at once with `addr`.
#[inline]
fn one(addr: SocketAddr) -> Ready<io::Result<option::IntoIter<SocketAddr>>> {
    ready(Ok(Some(addr).into_iter()))
}

/// The address types, each of which resolves to itself at once.
macro_rules! literal {
    ($($ty:ty),* $(,)?) => {$(
        impl ToSocketAddrs for $ty {}

        impl Sealed for $ty {
            type Iter = option::IntoIter<SocketAddr>;
            type Future = Ready<io::Result<Self::Iter>>;

            #[inline]
            fn to_socket_addrs(&self, _: Internal) -> Self::Future {
                one(SocketAddr::from(*self))
            }
        }
    )*};
}

literal!(
    SocketAddr,
    SocketAddrV4,
    SocketAddrV6,
    (IpAddr, u16),
    (Ipv4Addr, u16),
    (Ipv6Addr, u16),
);

impl ToSocketAddrs for &[SocketAddr] {}

impl<'a> Sealed for &'a [SocketAddr] {
    type Iter = Copied<slice::Iter<'a, SocketAddr>>;
    type Future = Ready<io::Result<Self::Iter>>;

    #[inline]
    fn to_socket_addrs(&self, _: Internal) -> Self::Future {
        ready(Ok(self.iter().copied()))
    }
}

impl ToSocketAddrs for str {}

/// A string such as `"127.0.0.1:80"`, `"[::1]:80"` or `"example.com:80"`.
impl Sealed for str {
    type Iter = OneOrMore;
    type Future = MaybeReady;

    #[inline]
    fn to_socket_addrs(&self, _: Internal) -> Self::Future {
        match self.parse::<SocketAddr>() {
            Ok(addr) => MaybeReady::Ready(Some(Ok(addr))),
            Err(_) => MaybeReady::host_port(self),
        }
    }
}

impl ToSocketAddrs for String {}

impl Sealed for String {
    type Iter = OneOrMore;
    type Future = MaybeReady;

    #[inline]
    fn to_socket_addrs(&self, _: Internal) -> Self::Future {
        Sealed::to_socket_addrs(self.as_str(), Internal)
    }
}

impl ToSocketAddrs for (&str, u16) {}

/// A host with a port, such as `("127.0.0.1", 80)` or `("example.com", 80)`.
impl Sealed for (&str, u16) {
    type Iter = OneOrMore;
    type Future = MaybeReady;

    #[inline]
    fn to_socket_addrs(&self, _: Internal) -> Self::Future {
        let (host, port) = *self;
        match host.parse::<IpAddr>() {
            Ok(ip) => MaybeReady::Ready(Some(Ok(SocketAddr::new(ip, port)))),
            Err(_) => MaybeReady::host(host, port),
        }
    }
}

impl ToSocketAddrs for (String, u16) {}

impl Sealed for (String, u16) {
    type Iter = OneOrMore;
    type Future = MaybeReady;

    #[inline]
    fn to_socket_addrs(&self, _: Internal) -> Self::Future {
        Sealed::to_socket_addrs(&(self.0.as_str(), self.1), Internal)
    }
}

impl<T: ToSocketAddrs + ?Sized> ToSocketAddrs for &T {}

impl<T: ToSocketAddrs + ?Sized> Sealed for &T {
    type Iter = T::Iter;
    type Future = T::Future;

    #[inline]
    fn to_socket_addrs(&self, _: Internal) -> Self::Future {
        resolve(*self)
    }
}

mod sealed {
    use std::future::Future;
    use std::io;
    use std::net::SocketAddr;
    use std::pin::Pin;
    use std::task::{Context, Poll};

    /// How a [`ToSocketAddrs`](super::ToSocketAddrs) resolves: the addresses
    /// it resolves to, and the future that resolves them.
    pub trait Sealed {
        /// The addresses resolved to.
        type Iter: Iterator<Item = SocketAddr>;
        /// Resolves them: ready at once for a literal, or awaiting the
        /// lookup of a host name.
        type Future: Future<Output = io::Result<Self::Iter>> + Addrs;
        /// Starts resolving. Only this crate can name [`Internal`], so only
        /// this crate can call it.
        fn to_socket_addrs(&self, _: Internal) -> Self::Future;
    }

    /// A resolving future as a connect takes its addresses: as they are
    /// found, which may be before all are.
    pub trait Addrs {
        /// Moves into `found` the addresses found since the last call, and
        /// is ready once the lookup is over, with its outcome.
        fn poll_addrs(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            found: &mut Vec<SocketAddr>,
        ) -> Poll<io::Result<()>>;
    }

    /// The token [`Sealed::to_socket_addrs`] takes, which nothing outside
    /// the crate can name.
    #[derive(Debug)]
    pub struct Internal;
}
