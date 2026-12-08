use std::collections::VecDeque;
use std::io;
use std::net::SocketAddr;
use std::os::fd::{AsRawFd, BorrowedFd};
use std::os::unix::net::UnixStream;

use super::{copy_error, native::Datagram, peer_key};

const MAX_PACKETS: usize = 256;
const MAX_BYTES: usize = 1024 * 1024;

pub(super) struct Packet {
    pub(super) data: Box<[u8]>,
    pub(super) from: SocketAddr,
    pub(super) truncated: bool,
}

pub(super) struct Inbox {
    packets: VecDeque<Packet>,
    bytes: usize,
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
                pending_error: None,
                terminal_error: None,
                writer: Some(writer),
            },
        ))
    }

    fn pending(&self) -> bool {
        !self.packets.is_empty() || self.pending_error.is_some()
    }

    pub(super) fn push(&mut self, packet: Datagram<'_>) {
        if self.terminal_error.is_some()
            || self.packets.len() == MAX_PACKETS
            || packet.data.len() > MAX_BYTES - self.bytes
        {
            return;
        }
        let notify = !self.pending();
        self.bytes += packet.data.len();
        self.packets.push_back(Packet {
            data: packet.data.into(),
            from: packet.from,
            truncated: packet.truncated,
        });
        if notify {
            self.signal();
        }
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

    pub(super) fn pop(&mut self, reader: BorrowedFd<'_>) -> io::Result<Packet> {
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
    fn signal(&mut self) {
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

    fn assert_limit(data: &[u8], count: usize) {
        let (reader, mut inbox) = Inbox::pair().unwrap();
        let from = "127.0.0.1:1234".parse().unwrap();
        for _ in 0..count {
            inbox.push(Datagram {
                data,
                from,
                truncated: false,
                unicast: true,
            });
        }
        inbox.push(Datagram {
            data: b"overflow",
            from,
            truncated: false,
            unicast: true,
        });
        for _ in 0..count {
            assert_eq!(&*inbox.pop(reader.as_fd()).unwrap().data, data);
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
}
