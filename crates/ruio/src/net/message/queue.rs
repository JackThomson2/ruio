//! Bounded admission from foreign tasks to the socket's I/O owner.

use std::io;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use ruio_udp::UdpSendMeta;

use crate::sync::{OwnedSemaphorePermit, Semaphore, mpsc, watch};

#[derive(Debug)]
struct Packet {
    data: Vec<u8>,
    meta: UdpSendMeta,
    slot: OwnedSemaphorePermit,
}

/// The I/O owner's queue of accepted sends. It does not spawn a task:
/// drive it alongside the receive stream on the socket's own runtime.
#[derive(Debug)]
pub struct UdpSendQueue {
    packets: mpsc::UnboundedReceiver<Packet>,
    room: watch::Sender<()>,
}

impl UdpSendQueue {
    /// Makes a queue and a movable sender. Cloning the sender gives another
    /// independent wait. At most `capacity` packets can be reserved or
    /// queued, in addition to those the owner has already dequeued.
    ///
    /// # Errors
    ///
    /// `InvalidInput` for zero slots or more than [`Semaphore::MAX_PERMITS`].
    pub fn new(capacity: usize) -> io::Result<(Self, UdpSender)> {
        if !(1..=Semaphore::MAX_PERMITS).contains(&capacity) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid UDP send queue capacity",
            ));
        }
        // No send into this channel is possible without a slot. It need
        // not perform another capacity check after copying the payload.
        let (tx, rx) = mpsc::unbounded_channel();
        let (room, available) = watch::channel(());
        Ok((
            Self { packets: rx, room },
            UdpSender {
                packets: tx,
                slots: Arc::new(Semaphore::new(capacity)),
                room: available,
            },
        ))
    }

    /// Takes an accepted send, or `None` after every sender is gone. The
    /// result of `socket.send_msg(data, meta)` belongs to **this** item.
    /// The owner decides how to report it; it is not another admission's
    /// result.
    pub async fn next(&mut self) -> Option<(Vec<u8>, UdpSendMeta)> {
        let packet = self.packets.recv().await?;
        drop(packet.slot);
        self.room.send_replace(());
        Some((packet.data, packet.meta))
    }
}

/// A `Send + Sync` admission handle for a ring-local UDP socket's owner.
/// One per sender, not one pending send shared by all connections.
#[derive(Clone, Debug)]
pub struct UdpSender {
    packets: mpsc::UnboundedSender<Packet>,
    slots: Arc<Semaphore>,
    room: watch::Receiver<()>,
}

impl UdpSender {
    /// Reserves a slot, then copies `data` and enqueues it exactly once.
    /// `Pending` registers this task for room but retains **neither** the
    /// packet nor a reservation. A caller need not poll again after `Ok`.
    /// `BrokenPipe` means the owner has gone away.
    pub fn poll_send(
        &mut self,
        cx: &mut Context<'_>,
        data: &[u8],
        meta: UdpSendMeta,
    ) -> Poll<io::Result<()>> {
        loop {
            if self.packets.is_closed() {
                return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
            }
            if let Some(slot) = self.slots.clone().try_acquire_owned() {
                let packet = Packet {
                    data: data.to_vec(),
                    meta,
                    slot,
                };
                return Poll::Ready(
                    self.packets
                        .send(packet)
                        .map_err(|_| io::ErrorKind::BrokenPipe.into()),
                );
            }
            // Observe a dequeue racing the failed reservation or register
            // for the next one. A woken but abandoned sender holds no room.
            ready!(self.room.poll_changed(cx)).map_err(|_| io::ErrorKind::BrokenPipe)?;
        }
    }
}
