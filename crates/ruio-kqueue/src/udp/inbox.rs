use std::collections::VecDeque;
use std::io;
use std::mem::MaybeUninit;
use std::net::SocketAddr;
use std::os::fd::{AsRawFd, BorrowedFd};
use std::os::unix::net::UnixStream;
use std::sync::Mutex;

use super::{copy_error, lock, native::Datagram, peer_key};

const MAX_PACKETS: usize = 256;
const MAX_BYTES: usize = 1024 * 1024;

// Cover short datagrams and an Ethernet MTU without rounding a short packet
// up to the MTU class. Keep one ingress batch of idle buffers per class (28
// KiB total), even after a burst fills the inbox. On top of the payload
// budget, queued packets can add at most 1279 bytes of rounding per packet;
// large packets request only their payload length; empty packets don't
// allocate payload storage.
const CAPACITIES: [usize; 2] = [256, 1536];
const MAX_SPARES: usize = 16;

struct Packet {
    data: Vec<u8>,
    from: SocketAddr,
    truncated: bool,
}

impl Packet {
    fn copy_to(&self, dst: &mut [MaybeUninit<u8>]) -> (usize, SocketAddr, bool) {
        let len = dst.len().min(self.data.len());
        dst[..len].write_copy_of_slice(&self.data[..len]);
        (len, self.from, self.truncated || len < self.data.len())
    }
}

pub(super) struct Inbox {
    packets: VecDeque<Packet>,
    bytes: usize,
    spares: [Vec<Vec<u8>>; CAPACITIES.len()],
    #[cfg(test)]
    payload_allocations: usize,
    pending_error: Option<io::Error>,
    terminal_error: Option<io::Error>,
    writer: Option<UnixStream>,
}

impl Inbox {
    pub(super) fn pair() -> io::Result<(UnixStream, Self)> {
        let (reader, writer) = UnixStream::pair()?;
        reader.set_nonblocking(true)?;
        writer.set_nonblocking(true)?;
        Ok((
            reader,
            Self {
                packets: VecDeque::new(),
                bytes: 0,
                spares: Default::default(),
                #[cfg(test)]
                payload_allocations: 0,
                pending_error: None,
                terminal_error: None,
                writer: Some(writer),
            },
        ))
    }

    fn pending(&self) -> bool {
        !self.packets.is_empty() || self.pending_error.is_some()
    }

    #[cfg(test)]
    pub(super) fn push(&mut self, packet: Datagram<'_>) {
        if self.push_deferred(packet) {
            self.signal();
        }
    }

    /// Enqueues `packet` without signaling the reader yet. Returns `true` if
    /// the inbox transitioned from empty to pending and the caller must call
    /// [`Self::signal`] before releasing the inbox lock.
    pub(super) fn push_deferred(&mut self, packet: Datagram<'_>) -> bool {
        if self.terminal_error.is_some()
            || self.packets.len() == MAX_PACKETS
            || packet.data.len() > MAX_BYTES - self.bytes
        {
            return false;
        }
        let notify = !self.pending();
        let data = self.copy_in(packet.data);
        self.bytes += packet.data.len();
        self.packets.push_back(Packet {
            data,
            from: packet.from,
            truncated: packet.truncated,
        });
        notify
    }

    fn copy_in(&mut self, payload: &[u8]) -> Vec<u8> {
        if payload.is_empty() {
            return Vec::new();
        }
        let class = CAPACITIES.iter().position(|&cap| payload.len() <= cap);
        let (spare, capacity) = match class {
            Some(class) => (self.spares[class].pop(), CAPACITIES[class]),
            None => (None, payload.len()),
        };
        let mut data = spare.unwrap_or_else(|| {
            #[cfg(test)]
            {
                self.payload_allocations += 1;
            }
            Vec::with_capacity(capacity)
        });
        data.extend_from_slice(payload);
        data
    }

    pub(super) fn note_error(&mut self, error: io::Error) {
        if self.terminal_error.is_none() && self.pending_error.is_none() {
            let notify = !self.pending();
            self.pending_error = Some(error);
            if notify {
                self.signal();
            }
        }
    }

    pub(super) fn fail(&mut self, error: io::Error) {
        if self.terminal_error.is_none() {
            // A permanently readable EOF must not look like a retry hint.
            let error = match error.kind() {
                io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted => {
                    io::Error::new(io::ErrorKind::BrokenPipe, error)
                }
                _ => error,
            };
            self.terminal_error = Some(error);
            // EOF stays readable even after the consumer finishes queued data.
            drop(self.writer.take());
        }
    }

    pub(super) fn peek(&self) -> io::Result<()> {
        if let Some(error) = &self.pending_error {
            Err(copy_error(error))
        } else if !self.packets.is_empty() {
            Ok(())
        } else {
            Err(self.empty_error())
        }
    }

    pub(super) fn recv(
        inbox: &Mutex<Self>,
        reader: BorrowedFd<'_>,
        dst: &mut [MaybeUninit<u8>],
    ) -> io::Result<(usize, SocketAddr, bool)> {
        let mut inbox = lock(inbox);
        let mut packet = inbox.pop(reader)?;
        let class = CAPACITIES
            .iter()
            .position(|&capacity| packet.data.capacity() == capacity);
        if let Some(class) = class
            && inbox.spares[class].len() < MAX_SPARES
        {
            // Copy at most one MTU while locked so the worker can reuse this
            // buffer without a second lock acquisition on the receive path.
            let result = packet.copy_to(dst);
            packet.data.clear();
            inbox.spares[class].push(packet.data);
            return Ok(result);
        }
        // In particular, never hold the lock over the jumbo copy or free.
        drop(inbox);
        Ok(packet.copy_to(dst))
    }

    fn pop(&mut self, reader: BorrowedFd<'_>) -> io::Result<Packet> {
        let was_pending = self.pending();
        let result = if let Some(error) = self.pending_error.take() {
            Err(error)
        } else if let Some(packet) = self.packets.pop_front() {
            self.bytes -= packet.data.len();
            Ok(packet)
        } else {
            Err(self.empty_error())
        };
        if was_pending {
            self.clear_signal(reader);
        }
        result
    }

    fn empty_error(&self) -> io::Error {
        self.terminal_error
            .as_ref()
            .map_or_else(|| io::ErrorKind::WouldBlock.into(), copy_error)
    }

    pub(super) fn retain_peer(&mut self, peer: SocketAddr, reader: BorrowedFd<'_>) {
        if self.packets.is_empty() {
            return;
        }
        self.packets.retain(|p| {
            if peer_key(p.from) == peer {
                true
            } else {
                self.bytes -= p.data.len();
                false
            }
        });
        self.clear_signal(reader);
    }

    // While live, a single byte covers all pending work. Both transitions
    // are under the inbox lock, so a reader cannot clear a newer signal.
    pub(super) fn signal(&mut self) {
        if let Some(writer) = &self.writer {
            loop {
                // SAFETY: the writer is live, and the byte is readable.
                let n = unsafe {
                    libc::send(
                        writer.as_raw_fd(),
                        b"x".as_ptr().cast(),
                        1,
                        libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
                    )
                };
                if n == 1 {
                    return;
                }
                let error = if n == 0 {
                    io::ErrorKind::WriteZero.into()
                } else {
                    io::Error::last_os_error()
                };
                match error.kind() {
                    io::ErrorKind::WouldBlock => return,
                    io::ErrorKind::Interrupted => continue,
                    _ => self.fail(error),
                }
                return;
            }
        }
    }

    fn clear_signal(&mut self, reader: BorrowedFd<'_>) {
        if self.pending() || self.terminal_error.is_some() {
            return;
        }
        let mut byte = 0_u8;
        loop {
            // SAFETY: the reader is live, and the byte is writable.
            let n = unsafe {
                libc::recv(
                    reader.as_raw_fd(),
                    (&mut byte as *mut u8).cast(),
                    1,
                    libc::MSG_DONTWAIT,
                )
            };
            match n {
                1 => return,
                0 => self.fail(io::ErrorKind::UnexpectedEof.into()),
                _ => {
                    let error = io::Error::last_os_error();
                    match error.kind() {
                        io::ErrorKind::WouldBlock => return,
                        io::ErrorKind::Interrupted => continue,
                        _ => self.fail(error),
                    }
                }
            }
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::os::fd::AsFd;

    use super::*;

    fn packet(data: &[u8]) -> Datagram<'_> {
        Datagram {
            data,
            from: SocketAddr::from(([127, 0, 0, 1], 1234)),
            truncated: false,
            unicast: true,
        }
    }

    fn assert_limit(data: &[u8], count: usize) {
        let (reader, mut inbox) = Inbox::pair().unwrap();
        for _ in 0..count {
            inbox.push(packet(data));
        }
        inbox.push(packet(b"overflow"));
        for _ in 0..count {
            assert_eq!(inbox.pop(reader.as_fd()).unwrap().data, data);
        }
        assert!(matches!(
            inbox.pop(reader.as_fd()),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock
        ));
    }

    #[test]
    fn empty_packets_count_and_large_packets_exhaust_bytes() {
        assert_limit(&[], MAX_PACKETS);
        let data = [42; 64 * 1024];
        assert_limit(&data, MAX_BYTES / data.len());
    }

    #[test]
    fn recv_reuses_the_same_buffers_for_shorter_packets() {
        let (reader, inbox) = Inbox::pair().unwrap();
        let inbox = Mutex::new(inbox);
        let mut dst = [MaybeUninit::uninit(); 1536];
        for (class, capacity) in CAPACITIES.into_iter().enumerate() {
            let mut reused = None;
            for len in (capacity - 8..=capacity).rev() {
                let bytes = [len as u8; 1536];
                let mut datagram = packet(&bytes[..len]);
                datagram.truncated = len == capacity - 1;
                let expected = (len, datagram.from, datagram.truncated);
                let ptr = {
                    let mut inbox = lock(&inbox);
                    inbox.push(datagram);
                    inbox.packets[0].data.as_ptr()
                };
                if let Some(reused) = reused {
                    assert_eq!(ptr, reused);
                }
                let result = Inbox::recv(&inbox, reader.as_fd(), &mut dst).unwrap();
                assert_eq!(result, expected);
                // SAFETY: recv returned the initialized prefix length.
                assert_eq!(unsafe { dst[..result.0].assume_init_ref() }, &bytes[..len]);

                let inbox = lock(&inbox);
                let spare = inbox.spares[class].last().unwrap();
                assert_eq!((spare.as_ptr(), spare.capacity()), (ptr, capacity));
                reused = Some(ptr);
            }
        }
    }

    #[test]
    fn mixed_burst_preserves_limits_and_does_not_keep_its_high_water_capacity() {
        const PACKETS: usize = 256;
        const BYTES: usize = 1024 * 1024;
        let (reader, mut inbox) = Inbox::pair().unwrap();
        let short = [1; 1];
        let medium = [2; 257];
        let large = [3; 64 * 1024];
        let mut expected = Vec::new();
        for _ in 0..64 {
            expected.extend([&short[..], &medium[..]]);
        }
        let remaining = BYTES - 64 * (short.len() + medium.len());
        expected.extend(std::iter::repeat_n(&large[..], remaining / large.len()));
        expected.push(&large[..remaining % large.len()]);
        for data in &expected {
            inbox.push(packet(data));
        }
        assert_eq!(inbox.bytes, BYTES);
        inbox.push(packet(b"too many bytes"));
        for _ in expected.len()..PACKETS {
            // Empty datagrams still fit in the payload budget.
            inbox.push(packet(b""));
        }
        expected.resize(PACKETS, b"");
        inbox.push(packet(b"")); // No more packet slots.
        assert_eq!(inbox.packets.len(), PACKETS);
        let queued_capacity: usize = inbox.packets.iter().map(|p| p.data.capacity()).sum();
        assert_eq!(queued_capacity, BYTES + 64 * (255 + 1279));

        let inbox = Mutex::new(inbox);
        let mut dst = [MaybeUninit::uninit(); 64 * 1024];
        for data in expected {
            let (read, from, truncated) = Inbox::recv(&inbox, reader.as_fd(), &mut dst).unwrap();
            assert_eq!(
                (read, from, truncated),
                (data.len(), packet(data).from, false)
            );
            // SAFETY: recv returned the initialized prefix length.
            assert_eq!(unsafe { dst[..read].assume_init_ref() }, data);
        }
        let before = {
            let state = lock(&inbox);
            assert_eq!(state.peek().unwrap_err().kind(), io::ErrorKind::WouldBlock);
            assert_eq!(state.bytes, 0);
            let idle_capacity: usize = state.spares.iter().flatten().map(Vec::capacity).sum();
            assert_eq!(idle_capacity, 28 * 1024);
            state.payload_allocations
        };
        // An entire warm ingress batch of either size should reuse payload
        // storage, not depend on malloc returning the same addresses.
        for size in [64, 1472] {
            for _ in 0..16 {
                lock(&inbox).push(packet(&large[..size]));
            }
            for _ in 0..16 {
                assert_eq!(
                    Inbox::recv(&inbox, reader.as_fd(), &mut dst).unwrap().0,
                    size
                );
            }
        }
        assert_eq!(lock(&inbox).payload_allocations, before);
    }
}
