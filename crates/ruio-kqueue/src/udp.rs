//! Darwin permits duplicate UDP binds with SO_REUSEPORT but does not hash
//! unicast among them. A private kqueue watches the real sockets in a group;
//! the runtime kqueues only watch the corresponding inboxes for reads.

mod inbox;
mod native;

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::fmt;
use std::hash::BuildHasher;
use std::io;
use std::mem::MaybeUninit;
use std::net::{SocketAddr, UdpSocket};
use std::os::fd::{AsFd, AsRawFd, OwnedFd};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};
use std::thread;

use crate::msgx;
use crate::sys::{self, Event};
use crate::{Handle, Registration};

use inbox::Inbox;

// Always lock registry -> group -> inbox. The worker never takes the registry
// lock, and runtime reads only take their own inbox lock. No app code is run
// by the worker; notifications are descriptor writes, not task wakers.
static GROUPS: LazyLock<Mutex<HashMap<SocketAddr, Arc<Group>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A runtime-local member of an in-process UDP port group.
///
/// Each member has its own kernel socket. The group routes unicast datagrams
/// it receives in ingress order, preferring connected members matching the
/// sender. With unchanged membership and peers a sender's choice is stable,
/// including when its chosen inbox overflows. Each inbox holds up to 256
/// packets or 1 MiB of payload, dropping new arrivals at either limit.
/// Small payload allocations are recycled; an empty inbox retains at most
/// 28 KiB of spare payload capacity. Each group uses a batched receive
/// scratch buffer (lazily page-faulted per slot).
/// Packets the kernel delivers to other processes or to distinct (e.g.
/// wildcard and specific) binds are outside the group.
///
/// Identified IP multicast and limited broadcast go to their original
/// receiving member. When packet destination metadata is unavailable, the
/// router uses the bound address for concrete binds and assumes unicast
/// for wildcard binds; the latter can redistribute kernel fanout copies.
/// Darwin also does not report its IPv4 subnet-directed broadcast decision
/// to `recvmsg`, so those packets may be routed as unicast.
pub struct SharedUdp {
    // Release the duplicate before the membership closes the worker's socket
    // under the registry lock. Keep the inbox reader open through that removal.
    socket: Registration,
    member: Membership,
    readable: Registration,
}

impl fmt::Debug for SharedUdp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedUdp")
            .field("bound", &self.member.group.bound)
            .field("member", &self.member.id)
            .finish_non_exhaustive()
    }
}

impl SharedUdp {
    /// Binds one nonblocking native socket in the current kqueue runtime.
    /// Port zero asks the kernel for a new group address.
    pub fn bind(addr: SocketAddr) -> io::Result<Self> {
        let handle = Handle::current().ok_or_else(|| io::Error::other("no current kqueue"))?;
        let (reader, inbox) = Inbox::pair()?;
        let readable = handle.register_owned(reader.into())?;

        let mut groups = lock(&GROUPS);
        let native = native::bind(addr)?;
        let bound = without_flowinfo(native.local_addr()?);
        let socket = handle.register(native.as_fd())?;
        let inbox = Arc::new(Mutex::new(inbox));
        let (group, id) = match groups.entry(bound) {
            Entry::Occupied(entry) if addr.port() != 0 => {
                let group = Arc::clone(entry.get());
                let id = group.add(native, Arc::clone(&inbox))?;
                (group, id)
            }
            Entry::Occupied(_) => return Err(io::ErrorKind::AddrInUse.into()),
            Entry::Vacant(entry) => {
                let group = Arc::new(Group {
                    bound,
                    queue: sys::open()?,
                    state: Mutex::default(),
                });
                let id = group.add(native, Arc::clone(&inbox))?;
                let worker = Arc::clone(&group);
                thread::Builder::new()
                    .name("ruio-udp".into())
                    .spawn(move || worker.run())?;
                entry.insert(Arc::clone(&group));
                (group, id)
            }
        };
        Ok(Self {
            socket,
            member: Membership { group, id, inbox },
            readable,
        })
    }

    /// The real socket registration for native writes and socket options.
    /// Receive operations and connects must go through `SharedUdp`. Do not
    /// change the socket's binding or readiness options through this descriptor.
    /// Cloning the registration can keep the socket bound past the member's drop.
    pub fn socket(&self) -> &Registration {
        &self.socket
    }

    /// The inbox notification registration. Wait for read readiness on it,
    /// but consume data only through [`Self::recv`].
    pub fn readable(&self) -> &Registration {
        &self.readable
    }

    /// Connects this member's real socket. Synchronizes its routing with
    /// the resulting peer even if the OS disconnected it on a failed reconnect.
    pub fn connect(&self, peer: SocketAddr) -> io::Result<()> {
        let mut state = lock(&self.member.group.state);
        if let Some(error) = &state.failed {
            return Err(copy_error(error));
        }
        let member = state
            .members
            .get_mut(&self.member.id)
            .ok_or(io::ErrorKind::BrokenPipe)?;
        if !member.watching {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        let result = member.socket.connect(peer);
        let actual = match member.socket.peer_addr() {
            Ok(addr) => Some(peer_key(addr)),
            Err(err) if err.kind() == io::ErrorKind::NotConnected => None,
            // When getpeername itself fails, connect still determines a
            // peer on success. On failure leave the previous route intact.
            Err(_) if result.is_ok() => Some(peer_key(peer)),
            Err(_) => member.peer,
        };
        let old = member.peer;
        if old != actual {
            member.peer = actual;
            state.unroute(old, self.member.id);
            state.route(actual, self.member.id);
        }
        if let Some(peer) = actual {
            lock(&self.member.inbox).retain_peer(peer, self.readable.as_fd());
        }
        result
    }

    /// Checks for a datagram without consuming it or any receive error.
    /// Returns `WouldBlock` when neither is pending. A pending nonterminal
    /// error can be consumed with [`Self::recv`], even with an empty buffer.
    pub fn peek(&self) -> io::Result<()> {
        lock(&self.member.inbox).peek()
    }

    /// Consumes one datagram even if `dst` is empty. Returns the number of
    /// initialized bytes, the sender, and whether ingress or this copy
    /// truncated the payload.
    pub fn recv(&self, dst: &mut [MaybeUninit<u8>]) -> io::Result<(usize, SocketAddr, bool)> {
        Inbox::recv(&self.member.inbox, self.readable.as_fd(), dst)
    }
}

struct Membership {
    group: Arc<Group>,
    id: u64,
    inbox: Arc<Mutex<Inbox>>,
}

impl Drop for Membership {
    fn drop(&mut self) {
        let mut groups = lock(&GROUPS);
        let mut state = lock(&self.group.state);
        if let Some(member) = state.members.remove(&self.id) {
            state.unroute(member.peer, self.id);
            self.group.unwatch(self.id, &member);
            // The worker never keeps a socket reference outside this lock.
            drop(member);
        }
        if state.members.is_empty() {
            groups.remove(&self.group.bound);
            // Only the private kqueue remains. The UDP port can already
            // be rebound; a runtime need not join the retiring thread.
            let _ = sys::trigger(&self.group.queue);
        }
    }
}

struct Group {
    bound: SocketAddr,
    queue: OwnedFd,
    state: Mutex<State>,
}

struct Member {
    socket: UdpSocket,
    peer: Option<SocketAddr>,
    inbox: Arc<Mutex<Inbox>>,
    watching: bool,
}

impl Member {
    fn event(&self, id: u64, flags: u16) -> Event {
        Event {
            ident: self.socket.as_raw_fd() as u64,
            filter: libc::EVFILT_READ,
            flags,
            udata: id,
            ..sys::EMPTY
        }
    }
}

#[derive(Default)]
struct State {
    // An event already dequeued by the worker may outlive its fd. Never
    // recycle the ticket, even when a replacement socket has the same fd.
    last_id: u64,
    members: HashMap<u64, Member>,
    // Candidate lists are ordered by join ID, not by a mutable fd or hash
    // table iteration order. None is the set of unconnected candidates.
    routes: HashMap<Option<SocketAddr>, Vec<u64>>,
    failed: Option<io::Error>,
}

impl State {
    fn route(&mut self, peer: Option<SocketAddr>, id: u64) {
        let ids = self.routes.entry(peer).or_default();
        ids.insert(ids.partition_point(|&other| other < id), id);
    }

    fn unroute(&mut self, peer: Option<SocketAddr>, id: u64) {
        if let Entry::Occupied(mut entry) = self.routes.entry(peer) {
            let ids = entry.get_mut();
            if let Ok(index) = ids.binary_search(&id) {
                ids.remove(index);
            }
            if ids.is_empty() {
                entry.remove();
            }
        }
    }

    fn target(&self, peer: SocketAddr) -> Option<&Member> {
        let ids = self
            .routes
            .get(&Some(peer))
            .or_else(|| self.routes.get(&None))?;
        let hash = self.routes.hasher().hash_one(peer);
        let id = ids[(hash % ids.len() as u64) as usize];
        self.members.get(&id)
    }
}

fn without_flowinfo(mut addr: SocketAddr) -> SocketAddr {
    if let SocketAddr::V6(addr) = &mut addr {
        addr.set_flowinfo(0);
    }
    addr
}

fn peer_key(addr: SocketAddr) -> SocketAddr {
    let addr = without_flowinfo(addr);
    if let SocketAddr::V6(v6) = addr
        && v6.scope_id() == 0
        && let Some(v4) = v6.ip().to_ipv4_mapped()
    {
        return (v4, v6.port()).into();
    }
    addr
}

fn copy_error(error: &io::Error) -> io::Error {
    match error.raw_os_error() {
        Some(errno) => io::Error::from_raw_os_error(errno),
        None => io::Error::new(error.kind(), error.to_string()),
    }
}

impl Group {
    fn add(&self, socket: UdpSocket, inbox: Arc<Mutex<Inbox>>) -> io::Result<u64> {
        let mut state = lock(&self.state);
        if let Some(error) = &state.failed {
            return Err(copy_error(error));
        }
        let id = state
            .last_id
            .checked_add(1)
            .ok_or_else(|| io::Error::other("UDP membership tickets exhausted"))?;
        let member = Member {
            socket,
            inbox,
            peer: None,
            watching: true,
        };
        sys::change(&self.queue, member.event(id, libc::EV_ADD))?;
        state.last_id = id;
        state.members.insert(id, member);
        state.route(None, id);
        Ok(id)
    }

    fn unwatch(&self, id: u64, member: &Member) {
        if member.watching {
            let _ = sys::change(&self.queue, member.event(id, libc::EV_DELETE));
        }
    }

    fn run(&self) {
        let mut scratch = native::Scratch::new();
        let mut events = [MaybeUninit::uninit(); 32];
        loop {
            let taken = match sys::wait(&self.queue, &mut events, None) {
                Ok(taken) => taken,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => {
                    let mut state = lock(&self.state);
                    for member in state.members.values() {
                        lock(&member.inbox).fail(copy_error(&error));
                    }
                    state.failed = Some(error);
                    return;
                }
            };
            for event in taken {
                let mut state = lock(&self.state);
                if state.members.is_empty() {
                    return;
                }
                if event.filter == libc::EVFILT_READ {
                    self.service(&mut state, event, &mut scratch);
                }
            }
        }
    }

    fn service(&self, state: &mut State, event: &Event, scratch: &mut native::Scratch) {
        let Some(member) = state.members.get(&event.udata).filter(|m| m.watching) else {
            return;
        };
        if let Err(error) = self.drain(state, member, event, scratch)
            && let Some(member) = state.members.get_mut(&event.udata)
        {
            self.unwatch(event.udata, member);
            member.watching = false;
            let peer = member.peer;
            lock(&member.inbox).fail(error);
            state.unroute(peer, event.udata);
        }
    }

    // Level triggered: another event will pick up where this batch stopped,
    // including on a hot port. Bound time under the group lock so another
    // socket, a connect, or a drop can make progress.
    fn drain(
        &self,
        state: &State,
        member: &Member,
        event: &Event,
        scratch: &mut native::Scratch,
    ) -> io::Result<()> {
        if event.flags & libc::EV_ERROR != 0 {
            return Err(io::Error::from_raw_os_error(event.data as libc::c_int));
        }
        // Hold at most one target inbox lock across consecutive packets routed
        // to the same member and defer its wakeup byte until switching targets
        // or finishing the batch, avoiding per-packet lock and signal churn.
        struct LockedInbox<'a> {
            inbox: &'a Arc<Mutex<Inbox>>,
            guard: MutexGuard<'a, Inbox>,
            notify: bool,
        }

        struct ActiveInbox<'a> {
            slot: Option<LockedInbox<'a>>,
        }

        impl<'a> ActiveInbox<'a> {
            fn route(
                &mut self,
                state: &'a State,
                member: &'a Member,
                packet: native::Datagram<'_>,
            ) {
                let peer = peer_key(packet.from);
                let target = if packet.unicast {
                    state.target(peer)
                } else {
                    Some(member).filter(|m| m.peer.is_none_or(|p| p == peer))
                };
                if let Some(target) = target {
                    self.push(&target.inbox, packet);
                }
            }

            fn push(&mut self, inbox: &'a Arc<Mutex<Inbox>>, packet: native::Datagram<'_>) {
                if let Some(active) = &mut self.slot {
                    if Arc::ptr_eq(active.inbox, inbox) {
                        active.notify |= active.guard.push_deferred(packet);
                        return;
                    }
                    self.flush();
                }
                let mut guard = lock(inbox);
                let notify = guard.push_deferred(packet);
                self.slot = Some(LockedInbox {
                    inbox,
                    guard,
                    notify,
                });
            }

            fn flush(&mut self) {
                if let Some(mut active) = self.slot.take()
                    && active.notify
                {
                    active.guard.signal();
                }
            }
        }

        impl Drop for ActiveInbox<'_> {
            fn drop(&mut self) {
                self.flush();
            }
        }

        let mut active = ActiveInbox { slot: None };

        // Use `recvmsg_x` when no EOF flag is set: `recvmsg_x` does not report
        // `shutdown(SHUT_RD)` as a 0-length nameless packet, so `EV_EOF` events
        // fall back to single `recvmsg`. When `event.data` (`sb_cc`) exceeds
        // an Ethernet MTU, switch straight to batching on a cold burst.
        let can_batch = event.flags & libc::EV_EOF == 0 && msgx::recv_available();
        if can_batch && !scratch.prefer_batch() && event.data > 2048 {
            scratch.note_burst();
        }
        let mut remaining = native::BATCH;
        if can_batch && scratch.prefer_batch() {
            loop {
                match scratch.recv_batch(&member.socket, self.bound.ip(), remaining, |packet| {
                    active.route(state, member, packet);
                }) {
                    Ok(_) => return Ok(()),
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(()),
                    Err(error) if error.raw_os_error() == Some(libc::ENOSYS) => break,
                    Err(error) => {
                        if matches!(
                            error.raw_os_error(),
                            Some(libc::EBADF | libc::ENOTSOCK | libc::EINVAL | libc::ENOTCONN)
                        ) {
                            return Err(error);
                        }
                        active.flush();
                        lock(&member.inbox).note_error(error);
                        return Ok(());
                    }
                }
            }
        }

        let mut received = 0usize;
        while remaining > 0 {
            match scratch.recv(&member.socket, self.bound.ip()) {
                Ok(Some(packet)) => {
                    active.route(state, member, packet);
                    received += 1;
                    remaining -= 1;
                    if received == 2 && can_batch && remaining > 0 {
                        // A second packet arrived without hitting WouldBlock:
                        // switch back to `recvmsg_x` for the rest of this burst.
                        scratch.note_burst();
                        loop {
                            match scratch.recv_batch(
                                &member.socket,
                                self.bound.ip(),
                                remaining,
                                |packet| active.route(state, member, packet),
                            ) {
                                Ok(_) => return Ok(()),
                                Err(error) if error.kind() == io::ErrorKind::Interrupted => {
                                    continue;
                                }
                                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                                    return Ok(());
                                }
                                Err(error) if error.raw_os_error() == Some(libc::ENOSYS) => break,
                                Err(error) => {
                                    if matches!(
                                        error.raw_os_error(),
                                        Some(
                                            libc::EBADF
                                                | libc::ENOTSOCK
                                                | libc::EINVAL
                                                | libc::ENOTCONN
                                        )
                                    ) {
                                        return Err(error);
                                    }
                                    active.flush();
                                    lock(&member.inbox).note_error(error);
                                    return Ok(());
                                }
                            }
                        }
                    }
                }
                Ok(None) => return Err(eof_error(event)),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    // UDP has no stream EOF. Some filters mark an empty
                    // datagram EV_EOF. Only recvmsg can tell an empty
                    // packet from a shut-down socket (no sender).
                    return Ok(());
                }
                Err(error) => {
                    if event.flags & libc::EV_EOF != 0
                        || matches!(
                            error.raw_os_error(),
                            Some(libc::EBADF | libc::ENOTSOCK | libc::EINVAL | libc::ENOTCONN)
                        )
                    {
                        return Err(error);
                    }
                    // Release any held target inbox before locking member.inbox.
                    active.flush();
                    // Pending asynchronous UDP errors (e.g. ICMP) belong
                    // to the real receiving socket, never to a flow target.
                    lock(&member.inbox).note_error(error);
                    return Ok(());
                }
            }
        }
        Ok(())
    }
}

fn eof_error(event: &Event) -> io::Error {
    if event.fflags == 0 {
        io::ErrorKind::UnexpectedEof.into()
    } else {
        io::Error::from_raw_os_error(event.fflags as libc::c_int)
    }
}
