//! Async TCP, UDP, and DNS networking on WASI Preview 2 (`wasi:sockets`).

use std::cell::RefCell;
use std::collections::VecDeque;
use std::fmt;
use std::future::{Future, poll_fn};
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, Shutdown, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::{Duration, Instant};

use ruio_buf::pool::Claim;
use ruio_wasip2::wasip2::io::streams::{InputStream, OutputStream, StreamError};
use ruio_wasip2::wasip2::sockets::instance_network::instance_network;
use ruio_wasip2::wasip2::sockets::ip_name_lookup;
use ruio_wasip2::wasip2::sockets::network::{
    ErrorCode, IpAddress, IpAddressFamily, IpSocketAddress, Ipv4SocketAddress, Ipv6SocketAddress,
};
use ruio_wasip2::wasip2::sockets::tcp::{ShutdownType, TcpSocket};
use ruio_wasip2::wasip2::sockets::tcp_create_socket::create_tcp_socket;
use ruio_wasip2::wasip2::sockets::udp::{
    IncomingDatagramStream, OutgoingDatagram, OutgoingDatagramStream, UdpSocket as WasiUdpSocket,
};
use ruio_wasip2::wasip2::sockets::udp_create_socket::create_udp_socket;
use ruio_wasip2::{Handle, Ready};

use crate::buf::{BufBundle, BufPool, BufResult, IoBuf, IoBufMut};
use crate::io::{AsyncRead, AsyncWrite, current, map_net_error, map_stream_error};
use crate::time::sleep;

/// Happy Eyeballs (RFC 8305) staggered attempt delay.
const CONNECTION_ATTEMPT_DELAY: Duration = Duration::from_millis(250);

fn family_of(addr: SocketAddr) -> IpAddressFamily {
    match addr {
        SocketAddr::V4(_) => IpAddressFamily::Ipv4,
        SocketAddr::V6(_) => IpAddressFamily::Ipv6,
    }
}

fn to_wasi_addr(addr: SocketAddr) -> IpSocketAddress {
    match addr {
        SocketAddr::V4(v4) => {
            let [a, b, c, d] = v4.ip().octets();
            IpSocketAddress::Ipv4(Ipv4SocketAddress {
                port: v4.port(),
                address: (a, b, c, d),
            })
        }
        SocketAddr::V6(v6) => {
            let s = v6.ip().segments();
            IpSocketAddress::Ipv6(Ipv6SocketAddress {
                port: v6.port(),
                flow_info: v6.flowinfo(),
                address: (s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7]),
                scope_id: v6.scope_id(),
            })
        }
    }
}

fn from_wasi_ip(ip: IpAddress) -> IpAddr {
    match ip {
        IpAddress::Ipv4((a, b, c, d)) => IpAddr::V4(Ipv4Addr::new(a, b, c, d)),
        IpAddress::Ipv6((s0, s1, s2, s3, s4, s5, s6, s7)) => {
            IpAddr::V6(Ipv6Addr::new(s0, s1, s2, s3, s4, s5, s6, s7))
        }
    }
}

fn from_wasi_addr(addr: IpSocketAddress) -> SocketAddr {
    match addr {
        IpSocketAddress::Ipv4(v4) => {
            let (a, b, c, d) = v4.address;
            SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(a, b, c, d), v4.port))
        }
        IpSocketAddress::Ipv6(v6) => {
            let (s0, s1, s2, s3, s4, s5, s6, s7) = v6.address;
            SocketAddr::V6(SocketAddrV6::new(
                Ipv6Addr::new(s0, s1, s2, s3, s4, s5, s6, s7),
                v6.port,
                v6.flow_info,
                v6.scope_id,
            ))
        }
    }
}

/// Parses a literal `"ip:port"` or splits `"host:port"` without blocking DNS.
fn parse_host_port(spec: &str) -> io::Result<Result<SocketAddr, (&str, u16)>> {
    if let Ok(addr) = spec.parse::<SocketAddr>() {
        return Ok(Ok(addr));
    }
    let (host, port_str) = spec
        .rsplit_once(':')
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid socket address"))?;
    let host = host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host);
    let port: u16 = port_str.parse().map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid port in socket address",
        )
    })?;
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok(Ok(SocketAddr::new(ip, port)));
    }
    Ok(Err((host, port)))
}

/// Resolves a host name and port asynchronously through
/// `wasi:sockets/ip-name-lookup` on the current runtime.
pub async fn lookup_host(addr: impl ToSocketAddrs) -> io::Result<Vec<SocketAddr>> {
    addr.resolve_async().await
}

/// Types convertible to one or more socket addresses for WASI Preview 2
/// networking operations.
pub trait ToSocketAddrs {
    /// Resolves `self` asynchronously, using `wasi:sockets/ip-name-lookup`
    /// when a host name must be looked up.
    fn resolve_async(&self) -> impl Future<Output = io::Result<Vec<SocketAddr>>>;

    /// Resolves `self` synchronously (blocking only on `ip-name-lookup` if a
    /// hostname is given).
    fn resolve_sync(&self) -> io::Result<Vec<SocketAddr>>;
}

impl ToSocketAddrs for SocketAddr {
    async fn resolve_async(&self) -> io::Result<Vec<SocketAddr>> {
        Ok(vec![*self])
    }

    fn resolve_sync(&self) -> io::Result<Vec<SocketAddr>> {
        Ok(vec![*self])
    }
}

impl ToSocketAddrs for SocketAddrV4 {
    async fn resolve_async(&self) -> io::Result<Vec<SocketAddr>> {
        Ok(vec![SocketAddr::V4(*self)])
    }

    fn resolve_sync(&self) -> io::Result<Vec<SocketAddr>> {
        Ok(vec![SocketAddr::V4(*self)])
    }
}

impl ToSocketAddrs for SocketAddrV6 {
    async fn resolve_async(&self) -> io::Result<Vec<SocketAddr>> {
        Ok(vec![SocketAddr::V6(*self)])
    }

    fn resolve_sync(&self) -> io::Result<Vec<SocketAddr>> {
        Ok(vec![SocketAddr::V6(*self)])
    }
}

impl ToSocketAddrs for (IpAddr, u16) {
    async fn resolve_async(&self) -> io::Result<Vec<SocketAddr>> {
        Ok(vec![SocketAddr::new(self.0, self.1)])
    }

    fn resolve_sync(&self) -> io::Result<Vec<SocketAddr>> {
        Ok(vec![SocketAddr::new(self.0, self.1)])
    }
}

impl ToSocketAddrs for (Ipv4Addr, u16) {
    async fn resolve_async(&self) -> io::Result<Vec<SocketAddr>> {
        Ok(vec![SocketAddr::new(IpAddr::V4(self.0), self.1)])
    }

    fn resolve_sync(&self) -> io::Result<Vec<SocketAddr>> {
        Ok(vec![SocketAddr::new(IpAddr::V4(self.0), self.1)])
    }
}

impl ToSocketAddrs for (Ipv6Addr, u16) {
    async fn resolve_async(&self) -> io::Result<Vec<SocketAddr>> {
        Ok(vec![SocketAddr::new(IpAddr::V6(self.0), self.1)])
    }

    fn resolve_sync(&self) -> io::Result<Vec<SocketAddr>> {
        Ok(vec![SocketAddr::new(IpAddr::V6(self.0), self.1)])
    }
}

impl ToSocketAddrs for (&str, u16) {
    async fn resolve_async(&self) -> io::Result<Vec<SocketAddr>> {
        if let Ok(ip) = self.0.parse::<IpAddr>() {
            return Ok(vec![SocketAddr::new(ip, self.1)]);
        }
        resolve_name_async(self.0, self.1).await
    }

    fn resolve_sync(&self) -> io::Result<Vec<SocketAddr>> {
        if let Ok(ip) = self.0.parse::<IpAddr>() {
            return Ok(vec![SocketAddr::new(ip, self.1)]);
        }
        resolve_name_sync(self.0, self.1)
    }
}

impl ToSocketAddrs for str {
    async fn resolve_async(&self) -> io::Result<Vec<SocketAddr>> {
        match parse_host_port(self)? {
            Ok(addr) => Ok(vec![addr]),
            Err((host, port)) => resolve_name_async(host, port).await,
        }
    }

    fn resolve_sync(&self) -> io::Result<Vec<SocketAddr>> {
        match parse_host_port(self)? {
            Ok(addr) => Ok(vec![addr]),
            Err((host, port)) => resolve_name_sync(host, port),
        }
    }
}

impl ToSocketAddrs for String {
    async fn resolve_async(&self) -> io::Result<Vec<SocketAddr>> {
        self.as_str().resolve_async().await
    }

    fn resolve_sync(&self) -> io::Result<Vec<SocketAddr>> {
        self.as_str().resolve_sync()
    }
}

impl<T: ToSocketAddrs + ?Sized> ToSocketAddrs for &T {
    async fn resolve_async(&self) -> io::Result<Vec<SocketAddr>> {
        (**self).resolve_async().await
    }

    fn resolve_sync(&self) -> io::Result<Vec<SocketAddr>> {
        (**self).resolve_sync()
    }
}

impl ToSocketAddrs for [SocketAddr] {
    async fn resolve_async(&self) -> io::Result<Vec<SocketAddr>> {
        Ok(self.to_vec())
    }

    fn resolve_sync(&self) -> io::Result<Vec<SocketAddr>> {
        Ok(self.to_vec())
    }
}

async fn resolve_name_async(host: &str, port: u16) -> io::Result<Vec<SocketAddr>> {
    let handle = current()?;
    let network = instance_network();
    let stream = ip_name_lookup::resolve_addresses(&network, host).map_err(map_net_error)?;
    let mut addrs = Vec::new();
    loop {
        match stream.resolve_next_address() {
            Ok(Some(ip)) => addrs.push(SocketAddr::new(from_wasi_ip(ip), port)),
            Ok(None) => return Ok(addrs),
            Err(ErrorCode::WouldBlock) => {
                handle.ready(stream.subscribe()).await?;
            }
            Err(err) => return Err(map_net_error(err)),
        }
    }
}

fn resolve_name_sync(host: &str, port: u16) -> io::Result<Vec<SocketAddr>> {
    let network = instance_network();
    let stream = ip_name_lookup::resolve_addresses(&network, host).map_err(map_net_error)?;
    let mut addrs = Vec::new();
    loop {
        match stream.resolve_next_address() {
            Ok(Some(ip)) => addrs.push(SocketAddr::new(from_wasi_ip(ip), port)),
            Ok(None) => return Ok(addrs),
            Err(ErrorCode::WouldBlock) => {
                stream.subscribe().block();
            }
            Err(err) => return Err(map_net_error(err)),
        }
    }
}

fn finish_bind_sync(socket: &TcpSocket) -> io::Result<()> {
    loop {
        match socket.finish_bind() {
            Ok(()) => return Ok(()),
            Err(ErrorCode::WouldBlock) => socket.subscribe().block(),
            Err(err) => return Err(map_net_error(err)),
        }
    }
}

fn finish_listen_sync(socket: &TcpSocket) -> io::Result<()> {
    loop {
        match socket.finish_listen() {
            Ok(()) => return Ok(()),
            Err(ErrorCode::WouldBlock) => socket.subscribe().block(),
            Err(err) => return Err(map_net_error(err)),
        }
    }
}

/// A WASI Preview 2 TCP listener.
#[derive(Debug)]
pub struct TcpListener {
    socket: TcpSocket,
    handle: Handle,
}

impl TcpListener {
    /// Binds and listens on the first address in `addr` that succeeds.
    pub fn bind(addr: impl ToSocketAddrs) -> io::Result<Self> {
        let handle = current()?;
        let addrs = addr.resolve_sync()?;
        let network = instance_network();
        let mut last = None;
        for addr in addrs {
            let socket = match create_tcp_socket(family_of(addr)) {
                Ok(s) => s,
                Err(err) => {
                    last = Some(map_net_error(err));
                    continue;
                }
            };
            if let Err(err) = socket.start_bind(&network, to_wasi_addr(addr)) {
                last = Some(map_net_error(err));
                continue;
            }
            if let Err(err) = finish_bind_sync(&socket) {
                last = Some(err);
                continue;
            }
            if let Err(err) = socket.start_listen() {
                last = Some(map_net_error(err));
                continue;
            }
            if let Err(err) = finish_listen_sync(&socket) {
                last = Some(err);
                continue;
            }
            return Ok(Self { socket, handle });
        }
        Err(last.unwrap_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "no local address")))
    }

    /// Returns the bound local socket address.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket
            .local_address()
            .map(from_wasi_addr)
            .map_err(map_net_error)
    }

    /// Accepts one incoming TCP connection and its peer address.
    pub fn accept(&self) -> Accept<'_> {
        Accept {
            listener: self,
            wait: None,
        }
    }

    /// Yields accepted connections as an async stream.
    pub fn incoming(&self) -> Incoming<'_> {
        Incoming {
            listener: self,
            wait: None,
        }
    }
}

fn poll_accept(
    listener: &TcpListener,
    wait: &mut Option<Ready>,
    cx: &mut Context<'_>,
) -> Poll<io::Result<(TcpStream, SocketAddr)>> {
    loop {
        if let Some(w) = wait {
            ready!(Pin::new(w).poll(cx))?;
            *wait = None;
        }
        match listener.socket.accept() {
            Ok((socket, input, output)) => {
                let peer = socket
                    .remote_address()
                    .map(from_wasi_addr)
                    .map_err(map_net_error)?;
                return Poll::Ready(Ok((
                    TcpStream {
                        input,
                        output,
                        socket,
                        handle: listener.handle.clone(),
                    },
                    peer,
                )));
            }
            Err(ErrorCode::WouldBlock) => {
                *wait = Some(listener.handle.ready(listener.socket.subscribe()));
            }
            Err(err) => return Poll::Ready(Err(map_net_error(err))),
        }
    }
}

/// Future accepting one connection from a [`TcpListener`].
#[must_use = "an accept does nothing until polled"]
#[derive(Debug)]
pub struct Accept<'a> {
    listener: &'a TcpListener,
    wait: Option<Ready>,
}

impl Future for Accept<'_> {
    type Output = io::Result<(TcpStream, SocketAddr)>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        poll_accept(this.listener, &mut this.wait, cx)
    }
}

/// Stream of incoming connections on a [`TcpListener`].
#[derive(Debug)]
pub struct Incoming<'a> {
    listener: &'a TcpListener,
    wait: Option<Ready>,
}

impl<'a> Incoming<'a> {
    /// Polls for the next accepted connection.
    pub fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<io::Result<TcpStream>>> {
        let res = ready!(poll_accept(self.listener, &mut self.wait, cx));
        Poll::Ready(Some(res.map(|(stream, _)| stream)))
    }

    /// Awaits the next accepted connection.
    pub async fn next(&mut self) -> Option<io::Result<TcpStream>> {
        poll_fn(|cx| self.poll_next(cx)).await
    }
}

/// A WASI Preview 2 connected TCP stream.
///
/// Field drop order is significant: `input` and `output` are child resources of
/// `socket` in WASI 0.2 and must be dropped before `socket`.
#[derive(Debug)]
pub struct TcpStream {
    input: InputStream,
    output: OutputStream,
    socket: TcpSocket,
    handle: Handle,
}

async fn connect_one(addr: SocketAddr, handle: Handle) -> io::Result<TcpStream> {
    let network = instance_network();
    let socket = create_tcp_socket(family_of(addr)).map_err(map_net_error)?;
    socket
        .start_connect(&network, to_wasi_addr(addr))
        .map_err(map_net_error)?;
    loop {
        match socket.finish_connect() {
            Ok((input, output)) => {
                return Ok(TcpStream {
                    input,
                    output,
                    socket,
                    handle,
                });
            }
            Err(ErrorCode::WouldBlock) => {
                handle.ready(socket.subscribe()).await?;
            }
            Err(err) => return Err(map_net_error(err)),
        }
    }
}

/// Interleaves IPv6 and IPv4 candidates per RFC 8305 (Happy Eyeballs).
fn interleave_families(addrs: Vec<SocketAddr>) -> VecDeque<SocketAddr> {
    let mut v6 = VecDeque::new();
    let mut v4 = VecDeque::new();
    let first_is_v6 = addrs.first().is_some_and(SocketAddr::is_ipv6);
    for addr in addrs {
        if addr.is_ipv6() {
            v6.push_back(addr);
        } else {
            v4.push_back(addr);
        }
    }
    let mut out = VecDeque::with_capacity(v6.len() + v4.len());
    let mut take_v6 = first_is_v6;
    while !v6.is_empty() || !v4.is_empty() {
        let next = if take_v6 {
            v6.pop_front().or_else(|| v4.pop_front())
        } else {
            v4.pop_front().or_else(|| v6.pop_front())
        };
        if let Some(a) = next {
            out.push_back(a);
        }
        take_v6 = !take_v6;
    }
    out
}

impl TcpStream {
    /// Connects asynchronously to `addr`, racing multiple resolved addresses
    /// using Happy Eyeballs (RFC 8305).
    pub async fn connect(addr: impl ToSocketAddrs) -> io::Result<Self> {
        let handle = current()?;
        let addrs = addr.resolve_async().await?;
        let mut candidates = interleave_families(addrs);
        if candidates.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "could not resolve to any addresses",
            ));
        }
        if candidates.len() == 1 {
            return connect_one(candidates.pop_front().expect("one candidate"), handle).await;
        }
        let mut attempts: Vec<Pin<Box<dyn Future<Output = io::Result<TcpStream>>>>> = Vec::new();
        let mut last = None;
        let mut next = sleep(CONNECTION_ATTEMPT_DELAY);
        poll_fn(|cx| {
            loop {
                let mut i = 0;
                while i < attempts.len() {
                    match attempts[i].as_mut().poll(cx) {
                        Poll::Ready(Ok(stream)) => return Poll::Ready(Ok(stream)),
                        Poll::Ready(Err(err)) => {
                            last = Some(err);
                            drop(attempts.swap_remove(i));
                        }
                        Poll::Pending => i += 1,
                    }
                }
                if candidates.is_empty() {
                    if !attempts.is_empty() {
                        return Poll::Pending;
                    }
                    return Poll::Ready(Err(last.take().unwrap_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidInput, "no addresses")
                    })));
                }
                if !attempts.is_empty() && Pin::new(&mut next).poll(cx).is_pending() {
                    return Poll::Pending;
                }
                next.reset(Instant::now() + CONNECTION_ATTEMPT_DELAY);
                if let Some(addr) = candidates.pop_front() {
                    attempts.push(Box::pin(connect_one(addr, handle.clone())));
                }
            }
        })
        .await
    }

    /// Returns the local socket address of this connection.
    pub async fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket
            .local_address()
            .map(from_wasi_addr)
            .map_err(map_net_error)
    }

    /// Returns the remote peer address of this connection.
    pub async fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.socket
            .remote_address()
            .map(from_wasi_addr)
            .map_err(map_net_error)
    }

    /// Reads into `buf` from the stream's `wasi:io/streams::InputStream`.
    pub fn read<B: IoBufMut>(&self, buf: B) -> Read<'_, B> {
        Read {
            stream: self,
            buf: Some(buf),
            wait: None,
        }
    }

    /// Writes initialized bytes of `buf` to the stream's
    /// `wasi:io/streams::OutputStream` and flushes them.
    pub fn write<B: IoBuf>(&self, buf: B) -> Write<'_, B> {
        Write {
            stream: self,
            buf: Some(buf),
            wait: None,
        }
    }

    /// Writes all initialized bytes of `buf` and flushes them.
    pub fn write_all<B: IoBuf>(&self, buf: B) -> WriteAll<'_, B> {
        WriteAll {
            stream: self,
            buf: Some(buf),
            done: 0,
            flushing: false,
            wait: None,
        }
    }

    /// Receives data into buffers leased from `pool`.
    pub fn recv_stream(&self, pool: &BufPool) -> RecvStream<'_> {
        RecvStream {
            stream: self,
            claim: Claim::new(pool),
            wait: None,
            ended: false,
        }
    }

    /// Shuts down the reading, writing, or both halves of the connection.
    pub async fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        let ty = match how {
            Shutdown::Read => ShutdownType::Receive,
            Shutdown::Write => ShutdownType::Send,
            Shutdown::Both => ShutdownType::Both,
        };
        self.socket.shutdown(ty).map_err(map_net_error)
    }
}

/// Owned-buffer read future for [`TcpStream`].
#[must_use = "a read does nothing until polled"]
pub struct Read<'a, B> {
    stream: &'a TcpStream,
    buf: Option<B>,
    wait: Option<Ready>,
}

impl<B> Unpin for Read<'_, B> {}

impl<B: IoBufMut> Future for Read<'_, B> {
    type Output = BufResult<usize, B>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        loop {
            if let Some(wait) = &mut this.wait {
                if let Err(err) = ready!(Pin::new(wait).poll(cx)) {
                    this.wait = None;
                    let buf = this.buf.take().expect("Read polled after completion");
                    return Poll::Ready((Err(err), buf));
                }
                this.wait = None;
            }
            let buf = this.buf.as_mut().expect("Read polled after completion");
            let total = buf.bytes_total();
            if total == 0 {
                let buf = this.buf.take().expect("buf present");
                return Poll::Ready((Ok(0), buf));
            }
            match this.stream.input.read(total as u64) {
                Ok(chunk) if chunk.is_empty() => {
                    this.wait = Some(this.stream.handle.ready(this.stream.input.subscribe()));
                }
                Ok(chunk) => {
                    let n = chunk.len().min(total);
                    // SAFETY: `IoBufMut::stable_mut_ptr` provides `total >= n` writable bytes.
                    unsafe {
                        std::ptr::copy_nonoverlapping(chunk.as_ptr(), buf.stable_mut_ptr(), n);
                    }
                    // SAFETY: the first `n` bytes were just initialized above.
                    unsafe { buf.set_init(n) };
                    let buf = this.buf.take().expect("buf present");
                    return Poll::Ready((Ok(n), buf));
                }
                Err(StreamError::Closed) => {
                    let buf = this.buf.take().expect("buf present");
                    return Poll::Ready((Ok(0), buf));
                }
                Err(err) => {
                    let buf = this.buf.take().expect("buf present");
                    return Poll::Ready((Err(map_stream_error(err)), buf));
                }
            }
        }
    }
}

impl<B> fmt::Debug for Read<'_, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Read").finish_non_exhaustive()
    }
}

/// Owned-buffer write future for [`TcpStream`].
#[must_use = "a write does nothing until polled"]
pub struct Write<'a, B> {
    stream: &'a TcpStream,
    buf: Option<B>,
    wait: Option<Ready>,
}

impl<B> Unpin for Write<'_, B> {}

impl<B: IoBuf> Future for Write<'_, B> {
    type Output = BufResult<usize, B>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        loop {
            if let Some(wait) = &mut this.wait {
                if let Err(err) = ready!(Pin::new(wait).poll(cx)) {
                    this.wait = None;
                    let buf = this.buf.take().expect("Write polled after completion");
                    return Poll::Ready((Err(err), buf));
                }
                this.wait = None;
            }
            let buf = this.buf.as_ref().expect("Write polled after completion");
            let init = buf.bytes_init();
            if init == 0 {
                let buf = this.buf.take().expect("buf present");
                return Poll::Ready((Ok(0), buf));
            }
            match this.stream.output.check_write() {
                Ok(0) => {
                    this.wait = Some(this.stream.handle.ready(this.stream.output.subscribe()));
                }
                Ok(permit) => {
                    let n = init.min(usize::try_from(permit).unwrap_or(usize::MAX));
                    // SAFETY: `IoBuf::stable_ptr` provides `init >= n` initialized bytes.
                    let slice = unsafe { std::slice::from_raw_parts(buf.stable_ptr(), n) };
                    let res = this
                        .stream
                        .output
                        .write(slice)
                        .and_then(|()| this.stream.output.flush());
                    let buf = this.buf.take().expect("buf present");
                    return match res {
                        Ok(()) => Poll::Ready((Ok(n), buf)),
                        Err(err) => Poll::Ready((Err(map_stream_error(err)), buf)),
                    };
                }
                Err(err) => {
                    let buf = this.buf.take().expect("buf present");
                    return Poll::Ready((Err(map_stream_error(err)), buf));
                }
            }
        }
    }
}

impl<B> fmt::Debug for Write<'_, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Write").finish_non_exhaustive()
    }
}

/// Whole-buffer write future for [`TcpStream`].
#[must_use = "a write does nothing until polled"]
pub struct WriteAll<'a, B> {
    stream: &'a TcpStream,
    buf: Option<B>,
    done: usize,
    flushing: bool,
    wait: Option<Ready>,
}

impl<B> Unpin for WriteAll<'_, B> {}

impl<B: IoBuf> Future for WriteAll<'_, B> {
    type Output = BufResult<(), B>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        loop {
            if let Some(wait) = &mut this.wait {
                if let Err(err) = ready!(Pin::new(wait).poll(cx)) {
                    this.wait = None;
                    let buf = this.buf.take().expect("WriteAll polled after completion");
                    return Poll::Ready((Err(err), buf));
                }
                this.wait = None;
            }
            let buf = this.buf.as_ref().expect("WriteAll polled after completion");
            let init = buf.bytes_init();
            if this.done >= init {
                if !this.flushing {
                    if let Err(err) = this.stream.output.flush() {
                        let buf = this.buf.take().expect("buf present");
                        return Poll::Ready((Err(map_stream_error(err)), buf));
                    }
                    this.flushing = true;
                }
                match this.stream.output.check_write() {
                    Ok(0) => {
                        this.wait = Some(this.stream.handle.ready(this.stream.output.subscribe()));
                        continue;
                    }
                    Ok(_) => {
                        let buf = this.buf.take().expect("buf present");
                        return Poll::Ready((Ok(()), buf));
                    }
                    Err(err) => {
                        let buf = this.buf.take().expect("buf present");
                        return Poll::Ready((Err(map_stream_error(err)), buf));
                    }
                }
            }
            match this.stream.output.check_write() {
                Ok(0) => {
                    this.wait = Some(this.stream.handle.ready(this.stream.output.subscribe()));
                }
                Ok(permit) => {
                    let rem = init - this.done;
                    let n = rem.min(usize::try_from(permit).unwrap_or(usize::MAX));
                    // SAFETY: `IoBuf::stable_ptr` provides `init` initialized bytes.
                    let slice = unsafe { std::slice::from_raw_parts(buf.stable_ptr(), init) };
                    if let Err(err) = this.stream.output.write(&slice[this.done..this.done + n]) {
                        let buf = this.buf.take().expect("buf present");
                        return Poll::Ready((Err(map_stream_error(err)), buf));
                    }
                    this.done += n;
                    if let Err(err) = this.stream.output.flush() {
                        let buf = this.buf.take().expect("buf present");
                        return Poll::Ready((Err(map_stream_error(err)), buf));
                    }
                    if this.done >= init {
                        this.flushing = true;
                    }
                }
                Err(err) => {
                    let buf = this.buf.take().expect("buf present");
                    return Poll::Ready((Err(map_stream_error(err)), buf));
                }
            }
        }
    }
}

impl<B> fmt::Debug for WriteAll<'_, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WriteAll")
            .field("done", &self.done)
            .finish_non_exhaustive()
    }
}

/// Pooled receive stream for [`TcpStream`].
#[derive(Debug)]
pub struct RecvStream<'a> {
    stream: &'a TcpStream,
    claim: Claim,
    wait: Option<Ready>,
    ended: bool,
}

impl RecvStream<'_> {
    /// Polls for the next chunk of received data.
    pub fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<io::Result<BufBundle>>> {
        if self.ended {
            return Poll::Ready(None);
        }
        loop {
            if let Some(wait) = &mut self.wait {
                if let Err(err) = ready!(Pin::new(wait).poll(cx)) {
                    self.wait = None;
                    self.ended = true;
                    return Poll::Ready(Some(Err(err)));
                }
                self.wait = None;
            }
            let mut lease = ready!(self.claim.poll_take(cx));
            let cap = lease.capacity() as u64;
            match self.stream.input.read(cap) {
                Ok(chunk) if chunk.is_empty() => {
                    drop(lease);
                    self.wait = Some(self.stream.handle.ready(self.stream.input.subscribe()));
                }
                Ok(chunk) => {
                    let _ = lease.fill(|dst| {
                        let n = chunk.len().min(dst.len());
                        dst[..n].copy_from_slice(&chunk[..n]);
                        Ok(n)
                    });
                    return Poll::Ready(Some(Ok(BufBundle::of(lease))));
                }
                Err(StreamError::Closed) => {
                    self.ended = true;
                    return Poll::Ready(None);
                }
                Err(err) => {
                    self.ended = true;
                    return Poll::Ready(Some(Err(map_stream_error(err))));
                }
            }
        }
    }

    /// Awaits the next received chunk.
    pub async fn next(&mut self) -> Option<io::Result<BufBundle>> {
        poll_fn(|cx| self.poll_next(cx)).await
    }

    /// Takes an immediately readable chunk without waiting or claiming a
    /// buffer if the stream is not ready.
    pub fn next_ready(&mut self) -> Option<io::Result<BufBundle>> {
        if self.ended {
            return None;
        }
        let mut lease = self.claim.take()?;
        let cap = lease.capacity() as u64;
        match self.stream.input.read(cap) {
            Ok(chunk) if chunk.is_empty() => None,
            Ok(chunk) => {
                let _ = lease.fill(|dst| {
                    let n = chunk.len().min(dst.len());
                    dst[..n].copy_from_slice(&chunk[..n]);
                    Ok(n)
                });
                Some(Ok(BufBundle::of(lease)))
            }
            Err(StreamError::Closed) => {
                self.ended = true;
                None
            }
            Err(err) => {
                self.ended = true;
                Some(Err(map_stream_error(err)))
            }
        }
    }

    /// Whether the stream reached EOF or yielded an error.
    pub fn is_ended(&self) -> bool {
        self.ended
    }
}

impl AsyncRead for TcpStream {
    type Read<'a, B: IoBufMut>
        = Read<'a, B>
    where
        Self: 'a;

    fn read<B: IoBufMut>(&self, buf: B) -> Self::Read<'_, B> {
        TcpStream::read(self, buf)
    }
}

impl AsyncWrite for TcpStream {
    type Write<'a, B: IoBuf>
        = Write<'a, B>
    where
        Self: 'a;

    fn write<B: IoBuf>(&self, buf: B) -> Self::Write<'_, B> {
        TcpStream::write(self, buf)
    }
}

/// A WASI Preview 2 UDP socket.
///
/// Child datagram streams are stored in `streams` ahead of `socket` so they
/// always drop before the parent `UdpSocket` resource.
#[derive(Debug)]
pub struct UdpSocket {
    streams: RefCell<Option<(IncomingDatagramStream, OutgoingDatagramStream)>>,
    socket: WasiUdpSocket,
    handle: Handle,
}

impl UdpSocket {
    /// Binds a UDP socket to the first address in `addr` that succeeds.
    pub fn bind(addr: impl ToSocketAddrs) -> io::Result<Self> {
        let handle = current()?;
        let addrs = addr.resolve_sync()?;
        let network = instance_network();
        let mut last = None;
        for addr in addrs {
            let socket = match create_udp_socket(family_of(addr)) {
                Ok(s) => s,
                Err(err) => {
                    last = Some(map_net_error(err));
                    continue;
                }
            };
            if let Err(err) = socket.start_bind(&network, to_wasi_addr(addr)) {
                last = Some(map_net_error(err));
                continue;
            }
            let bind_res = loop {
                match socket.finish_bind() {
                    Ok(()) => break Ok(()),
                    Err(ErrorCode::WouldBlock) => socket.subscribe().block(),
                    Err(err) => break Err(map_net_error(err)),
                }
            };
            if let Err(err) = bind_res {
                last = Some(err);
                continue;
            }
            let streams = match socket.stream(None) {
                Ok(s) => s,
                Err(err) => {
                    last = Some(map_net_error(err));
                    continue;
                }
            };
            return Ok(Self {
                streams: RefCell::new(Some(streams)),
                socket,
                handle,
            });
        }
        Err(last.unwrap_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "no local address")))
    }

    /// Returns the local address this socket is bound to.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket
            .local_address()
            .map(from_wasi_addr)
            .map_err(map_net_error)
    }

    /// Connects this UDP socket to a single remote peer address.
    pub async fn connect(&self, addr: impl ToSocketAddrs) -> io::Result<()> {
        let addrs = addr.resolve_async().await?;
        let target = addrs
            .into_iter()
            .next()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "no remote address"))?;
        let mut slot = self.streams.borrow_mut();
        // Drop the previous datagram streams before opening new ones on the socket.
        drop(slot.take());
        let next = self
            .socket
            .stream(Some(to_wasi_addr(target)))
            .map_err(map_net_error)?;
        *slot = Some(next);
        Ok(())
    }

    /// Sends one datagram to `target`.
    pub async fn send_to<B: IoBuf>(&self, buf: B, target: SocketAddr) -> BufResult<usize, B> {
        self.send_inner(buf, Some(target)).await
    }

    /// Sends one datagram to the connected peer.
    pub async fn send<B: IoBuf>(&self, buf: B) -> BufResult<usize, B> {
        self.send_inner(buf, None).await
    }

    async fn send_inner<B: IoBuf>(
        &self,
        buf: B,
        target: Option<SocketAddr>,
    ) -> BufResult<usize, B> {
        let init = buf.bytes_init();
        // SAFETY: `IoBuf::stable_ptr` provides `init` initialized bytes.
        let payload = unsafe { std::slice::from_raw_parts(buf.stable_ptr(), init) }.to_vec();
        let remote_address = target.map(to_wasi_addr);
        loop {
            let permit = {
                let borrow = self.streams.borrow();
                let Some((_, out)) = borrow.as_ref() else {
                    return (Err(io::ErrorKind::NotConnected.into()), buf);
                };
                out.check_send()
            };
            match permit {
                Ok(0) => {
                    let pollable = {
                        let borrow = self.streams.borrow();
                        let Some((_, out)) = borrow.as_ref() else {
                            return (Err(io::ErrorKind::NotConnected.into()), buf);
                        };
                        out.subscribe()
                    };
                    if let Err(err) = self.handle.ready(pollable).await {
                        return (Err(err), buf);
                    }
                }
                Ok(_) => {
                    let dgram = OutgoingDatagram {
                        data: payload,
                        remote_address,
                    };
                    let res = {
                        let borrow = self.streams.borrow();
                        let Some((_, out)) = borrow.as_ref() else {
                            return (Err(io::ErrorKind::NotConnected.into()), buf);
                        };
                        out.send(&[dgram])
                    };
                    return match res {
                        Ok(0) => (Err(io::ErrorKind::WriteZero.into()), buf),
                        Ok(_) => (Ok(init), buf),
                        Err(err) => (Err(map_net_error(err)), buf),
                    };
                }
                Err(err) => return (Err(map_net_error(err)), buf),
            }
        }
    }

    /// Receives one datagram and its sender address into `buf`.
    pub async fn recv_from<B: IoBufMut>(&self, mut buf: B) -> BufResult<(usize, SocketAddr), B> {
        loop {
            let res = {
                let borrow = self.streams.borrow();
                let Some((incoming, _)) = borrow.as_ref() else {
                    return (Err(io::ErrorKind::NotConnected.into()), buf);
                };
                incoming.receive(1)
            };
            match res {
                Ok(dgrams) if dgrams.is_empty() => {
                    let pollable = {
                        let borrow = self.streams.borrow();
                        let Some((incoming, _)) = borrow.as_ref() else {
                            return (Err(io::ErrorKind::NotConnected.into()), buf);
                        };
                        incoming.subscribe()
                    };
                    if let Err(err) = self.handle.ready(pollable).await {
                        return (Err(err), buf);
                    }
                }
                Ok(mut dgrams) => {
                    let dgram = dgrams.remove(0);
                    let total = buf.bytes_total();
                    let n = dgram.data.len().min(total);
                    // SAFETY: `IoBufMut::stable_mut_ptr` provides `total >= n` writable bytes.
                    unsafe {
                        std::ptr::copy_nonoverlapping(dgram.data.as_ptr(), buf.stable_mut_ptr(), n);
                    }
                    // SAFETY: the first `n` bytes were initialized above.
                    unsafe { buf.set_init(n) };
                    let peer = from_wasi_addr(dgram.remote_address);
                    return (Ok((n, peer)), buf);
                }
                Err(err) => return (Err(map_net_error(err)), buf),
            }
        }
    }

    /// Receives one datagram from the connected peer into `buf`.
    pub async fn recv<B: IoBufMut>(&self, buf: B) -> BufResult<usize, B> {
        let (res, buf) = self.recv_from(buf).await;
        (res.map(|(n, _)| n), buf)
    }
}
