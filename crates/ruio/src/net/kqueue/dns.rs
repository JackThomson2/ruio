//! Host names looked up by the system's resolver, mDNSResponder, with
//! `DNSServiceGetAddrInfo` (dns_sd(3), part of libSystem): the query's
//! socket is waited on by the runtime's kqueue, so a lookup takes no thread.

use std::ffi::{CStr, c_char, c_int, c_void};
use std::io;
use std::mem;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::os::fd::{BorrowedFd, RawFd};
use std::ptr::{self, NonNull};
use std::task::{Context, Poll, ready};

use ruio_kqueue::{Handle, Interest, PortableReadiness};

type DNSServiceRef = *mut c_void;
type DNSServiceFlags = u32;
type DNSServiceProtocol = u32;
type DNSServiceErrorType = i32;
type DNSServiceGetAddrInfoReply = extern "C" fn(
    sd_ref: DNSServiceRef,
    flags: DNSServiceFlags,
    interface_index: u32,
    error: DNSServiceErrorType,
    hostname: *const c_char,
    address: *const libc::sockaddr,
    ttl: u32,
    context: *mut c_void,
);

/// `kDNSServiceFlagsMoreComing`: more replies are queued on the socket.
const FLAGS_MORE_COMING: DNSServiceFlags = 0x1;
/// `kDNSServiceFlagsAdd`: the reply adds a record, rather than removes one.
const FLAGS_ADD: DNSServiceFlags = 0x2;
/// `kDNSServiceFlagsReturnIntermediates`: a family with no address is
/// answered so, rather than not at all.
const FLAGS_RETURN_INTERMEDIATES: DNSServiceFlags = 0x1000;
/// `kDNSServiceFlagsTimeout`: the system ends the query after a time of
/// its own, answered or not.
const FLAGS_TIMEOUT: DNSServiceFlags = 0x10000;
/// `kDNSServiceProtocol_IPv4`
const PROTOCOL_IPV4: DNSServiceProtocol = 0x1;
/// `kDNSServiceProtocol_IPv6`
const PROTOCOL_IPV6: DNSServiceProtocol = 0x2;
/// `kDNSServiceErr_NoError`
const ERR_NO_ERROR: DNSServiceErrorType = 0;
/// `kDNSServiceErr_NoSuchName`
const ERR_NO_SUCH_NAME: DNSServiceErrorType = -65538;
/// `kDNSServiceErr_NoSuchRecord`: the family has no address for the name.
const ERR_NO_SUCH_RECORD: DNSServiceErrorType = -65554;
/// `kDNSServiceErr_Timeout`: the system ended the query.
const ERR_TIMEOUT: DNSServiceErrorType = -65568;

unsafe extern "C" {
    fn DNSServiceGetAddrInfo(
        sd_ref: *mut DNSServiceRef,
        flags: DNSServiceFlags,
        interface_index: u32,
        protocol: DNSServiceProtocol,
        hostname: *const c_char,
        callback: DNSServiceGetAddrInfoReply,
        context: *mut c_void,
    ) -> DNSServiceErrorType;
    fn DNSServiceRefSockFD(sd_ref: DNSServiceRef) -> c_int;
    fn DNSServiceProcessResult(sd_ref: DNSServiceRef) -> DNSServiceErrorType;
    fn DNSServiceRefDeallocate(sd_ref: DNSServiceRef);
}

/// The address `host` names, with `port`, if the system reads `host` as a
/// numeric address. `getaddrinfo(3)` with `AI_NUMERICHOST` never touches
/// the network, and takes forms that Rust's parsers reject but a lookup
/// would accept, such as `127.1`, `0x7f.1` and `fe80::1%lo0`, which
/// mDNSResponder answers as names with no records.
pub(super) fn numeric(host: &CStr, port: u16) -> Option<SocketAddr> {
    let hints = libc::addrinfo {
        ai_flags: libc::AI_NUMERICHOST,
        ai_family: libc::AF_UNSPEC,
        ai_socktype: libc::SOCK_STREAM,
        ai_protocol: 0,
        ai_addrlen: 0,
        ai_canonname: ptr::null_mut(),
        ai_addr: ptr::null_mut(),
        ai_next: ptr::null_mut(),
    };
    let mut list = ptr::null_mut();
    // SAFETY: host is a C string and hints an initialized addrinfo; list
    // receives the addresses if the call succeeds.
    if unsafe { libc::getaddrinfo(host.as_ptr(), ptr::null(), &hints, &mut list) } != 0 {
        return None;
    }
    // SAFETY: a getaddrinfo that succeeded returns a list of one entry or
    // more.
    let first = unsafe { &*list };
    // SAFETY: an entry's address is one of its family's length.
    let addr = unsafe { socket_addr(first.ai_addr, port) };
    // SAFETY: list is what getaddrinfo returned, freed once, and nothing
    // refers to it any more.
    unsafe { libc::freeaddrinfo(list) };
    addr
}

/// The IP socket address at `addr`, with `port` in place of its own, or
/// `None` if `addr` is null or of another family. An IPv6 address keeps
/// its flow information and scope.
///
/// # Safety
///
/// `addr` is null or points to a socket address of its family's length,
/// which need not be aligned.
unsafe fn socket_addr(addr: *const libc::sockaddr, port: u16) -> Option<SocketAddr> {
    if addr.is_null() {
        return None;
    }
    // SAFETY: every socket address starts with the header of a sockaddr,
    // whose fields are bytes.
    let family = unsafe { (*addr).sa_family };
    match c_int::from(family) {
        libc::AF_INET => {
            // SAFETY: an AF_INET address is a sockaddr_in.
            let sin = unsafe { addr.cast::<libc::sockaddr_in>().read_unaligned() };
            let ip = Ipv4Addr::from(sin.sin_addr.s_addr.to_ne_bytes());
            Some(SocketAddrV4::new(ip, port).into())
        }
        libc::AF_INET6 => {
            // SAFETY: an AF_INET6 address is a sockaddr_in6.
            let sin6 = unsafe { addr.cast::<libc::sockaddr_in6>().read_unaligned() };
            let ip = Ipv6Addr::from(sin6.sin6_addr.s6_addr);
            Some(SocketAddrV6::new(ip, port, sin6.sin6_flowinfo, sin6.sin6_scope_id).into())
        }
        _ => None,
    }
}

/// The error of a failed `dns_sd` call.
fn service_error(error: DNSServiceErrorType) -> io::Error {
    io::Error::other(format!("DNS service error {error}"))
}

/// What a query has heard for one address family.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Answer {
    /// Nothing yet.
    Awaited,
    /// One address or more.
    Found,
    /// That the family has no address for the name.
    Absent,
    /// Nothing, before the system ended the query.
    TimedOut,
}

impl Answer {
    /// Takes `answer` for the family, unless it has its answer already: an
    /// address found stands whatever follows.
    fn settle(&mut self, answer: Answer) {
        if *self == Answer::Awaited || answer == Answer::Found {
            *self = answer;
        }
    }
}

/// What the query's callback has made of the replies, at the address the
/// query's context points to.
#[derive(Debug)]
struct Replies {
    /// The port that each address found comes with.
    port: u16,
    /// The addresses found and not yet handed over, in the order reported.
    found: Vec<SocketAddr>,
    /// Each family's answer: IPv6's, then IPv4's.
    answers: [Answer; 2],
    /// Whether the latest reply said that more are queued on the socket.
    more_coming: bool,
    /// The first error that answers no family.
    error: Option<DNSServiceErrorType>,
}

impl Replies {
    fn new(port: u16) -> Self {
        Self {
            port,
            found: Vec::new(),
            answers: [Answer::Awaited; 2],
            more_coming: false,
            error: None,
        }
    }

    /// Takes one reply in: an address of `addr`'s family, that family's
    /// absence, the end of the query, or an error. A reply that names no
    /// family, as the query's timeout does, answers every family still
    /// awaited.
    fn take(
        &mut self,
        flags: DNSServiceFlags,
        error: DNSServiceErrorType,
        addr: Option<SocketAddr>,
    ) {
        self.more_coming = flags & FLAGS_MORE_COMING != 0;
        let answer = match error {
            // A record removed: the addresses handed over stand.
            ERR_NO_ERROR if flags & FLAGS_ADD == 0 => return,
            ERR_NO_ERROR => Answer::Found,
            ERR_NO_SUCH_RECORD | ERR_NO_SUCH_NAME => Answer::Absent,
            ERR_TIMEOUT => Answer::TimedOut,
            error => {
                self.error.get_or_insert(error);
                return;
            }
        };
        match addr {
            Some(addr) => {
                if answer == Answer::Found {
                    self.found.push(addr);
                }
                self.answers[usize::from(addr.is_ipv4())].settle(answer);
            }
            None if answer != Answer::Found => {
                for family in &mut self.answers {
                    family.settle(answer);
                }
            }
            None => {}
        }
    }

    /// The lookup's outcome, once it is complete: once every family has
    /// its answer and no reply is queued, or a reply was an error.
    fn outcome(&self) -> Option<io::Result<()>> {
        if let Some(error) = self.error {
            return Some(Err(service_error(error)));
        }
        if self.more_coming || self.answers.contains(&Answer::Awaited) {
            return None;
        }
        Some(if self.answers.contains(&Answer::Found) {
            Ok(())
        } else if self.answers.contains(&Answer::TimedOut) {
            Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "host name lookup timed out",
            ))
        } else {
            Err(io::Error::new(
                io::ErrorKind::NotFound,
                "no address found for host name",
            ))
        })
    }
}

/// Hands a reply to the [`Replies`] at `context`, on the thread in
/// `DNSServiceProcessResult`. It must not unwind.
extern "C" fn reply(
    _: DNSServiceRef,
    flags: DNSServiceFlags,
    _: u32,
    error: DNSServiceErrorType,
    _: *const c_char,
    address: *const libc::sockaddr,
    _: u32,
    context: *mut c_void,
) {
    // SAFETY: context is the replies of the query calling back, which
    // outlive it; only `Query::process` calls back, and it holds the query,
    // and so the replies, exclusively.
    let replies = unsafe { &mut *context.cast::<Replies>() };
    // SAFETY: dns_sd passes a null address or one of its family's length.
    let addr = unsafe { socket_addr(address, replies.port) };
    replies.take(flags, error, addr);
}

/// A `DNSServiceGetAddrInfo` query, the socket its replies arrive on, and
/// what its callback has made of them. Dropping it ends the query and
/// closes the socket.
#[derive(Debug)]
struct Query {
    /// The query's `DNSServiceRef`.
    sd_ref: NonNull<c_void>,
    /// The socket of `sd_ref`, open while it lives.
    fd: RawFd,
    /// The callback's context, boxed so that it stays where `sd_ref`
    /// points as long as `sd_ref` lives.
    replies: NonNull<Replies>,
}

// SAFETY: a DNSServiceRef may be used on any thread, by one at a time.
// `Query` calls into it, and reaches the replies its callback writes, only
// through `&mut self` or on drop.
unsafe impl Send for Query {}
// SAFETY: a shared `Query` reaches neither the reference nor the replies,
// only the number of the socket.
unsafe impl Sync for Query {}

impl Query {
    /// Asks the system's resolver for `host`'s IPv6 and IPv4 addresses,
    /// each to come with `port`, on any interface.
    fn start(host: &CStr, port: u16) -> io::Result<Self> {
        let replies = NonNull::from(Box::leak(Box::new(Replies::new(port))));
        let mut sd_ref = ptr::null_mut();
        // SAFETY: host is a C string and `reply` has the type dns_sd calls
        // back with; replies stays allocated until the query is
        // deallocated, or is freed below if the query did not start.
        let error = unsafe {
            DNSServiceGetAddrInfo(
                &mut sd_ref,
                FLAGS_RETURN_INTERMEDIATES | FLAGS_TIMEOUT,
                0,
                PROTOCOL_IPV4 | PROTOCOL_IPV6,
                host.as_ptr(),
                reply,
                replies.as_ptr().cast(),
            )
        };
        let Some(sd_ref) = NonNull::new(sd_ref).filter(|_| error == ERR_NO_ERROR) else {
            // SAFETY: replies came from `Box::leak`, and no query refers to it.
            drop(unsafe { Box::from_raw(replies.as_ptr()) });
            return Err(service_error(error));
        };
        // SAFETY: sd_ref is the reference just started.
        let fd = unsafe { DNSServiceRefSockFD(sd_ref.as_ptr()) };
        let query = Self {
            sd_ref,
            fd,
            replies,
        };
        if fd < 0 {
            return Err(io::Error::other("DNS service query has no socket"));
        }
        Ok(query)
    }

    fn fd(&self) -> BorrowedFd<'_> {
        // SAFETY: fd is a descriptor, open until drop deallocates sd_ref.
        unsafe { BorrowedFd::borrow_raw(self.fd) }
    }

    fn replies(&mut self) -> &mut Replies {
        // SAFETY: replies is allocated while the query lives, and the
        // callback writes it only within `process`, which takes `&mut self`.
        unsafe { self.replies.as_mut() }
    }

    /// Reads one reply from the socket and calls back with it on this
    /// thread. It blocks until a reply arrives unless the socket is
    /// readable or the latest reply said that more were queued.
    fn process(&mut self) -> io::Result<()> {
        // SAFETY: sd_ref is live, and `&mut self` excludes any other use of
        // it and of the replies the callback writes.
        match unsafe { DNSServiceProcessResult(self.sd_ref.as_ptr()) } {
            ERR_NO_ERROR => Ok(()),
            error => Err(service_error(error)),
        }
    }
}

impl Drop for Query {
    fn drop(&mut self) {
        // SAFETY: sd_ref is live and deallocated once; this closes its
        // socket, and no callback runs after it.
        unsafe { DNSServiceRefDeallocate(self.sd_ref.as_ptr()) };
        // SAFETY: replies came from `Box::leak`, and nothing refers to it
        // any more.
        drop(unsafe { Box::from_raw(self.replies.as_ptr()) });
    }
}

/// A host name's lookup, waited on by the runtime's kqueue. Dropping it
/// cancels the lookup.
#[derive(Debug)]
pub struct Lookup {
    // Declared first to be dropped first: an armed wait holds the query's
    // socket registered on a kqueue.
    wait: PortableReadiness,
    query: Query,
}

impl Lookup {
    /// Starts looking `host` up, for addresses that come with `port`, on
    /// the runtime of the current thread.
    ///
    /// # Errors
    ///
    /// `Unsupported` if the thread has no runtime, or what the system's
    /// resolver reports if it cannot start the query.
    pub(super) fn start(host: &CStr, port: u16) -> io::Result<Self> {
        if Handle::current().is_none() {
            return Err(io::ErrorKind::Unsupported.into());
        }
        Ok(Self {
            wait: PortableReadiness::new(),
            query: Query::start(host, port)?,
        })
    }

    /// Appends to `found` the addresses reported since the last call, each
    /// family's in the order the resolver reported them, and is ready once
    /// the lookup is complete: once each family has been answered, with
    /// addresses or without, and no reply is queued.
    ///
    /// # Errors
    ///
    /// `NotFound` if neither family has an address, `TimedOut` if neither
    /// has one and the system ended the query before one was answered,
    /// `Unsupported` if the polling thread has no runtime to wait on, or
    /// what the system's resolver reports.
    pub(super) fn poll_addrs(
        &mut self,
        cx: &mut Context<'_>,
        found: &mut Vec<SocketAddr>,
    ) -> Poll<io::Result<()>> {
        loop {
            let replies = self.query.replies();
            found.append(&mut replies.found);
            if let Some(outcome) = replies.outcome() {
                return Poll::Ready(outcome);
            }
            // A reply already queued is read without waiting; with none,
            // `process` would block until the next arrives.
            if !mem::take(&mut replies.more_coming) {
                ready!(
                    self.wait
                        .poll_ready(cx, self.query.fd(), Interest::Readable)
                )?;
            }
            self.query.process()?;
        }
    }
}
