//! A local I/O owner and the two operations a protocol adapter needs:
//! admit borrowed sends from independent tasks, and fill receive slots
//! from completed messages. No protocol or foreign executor dependency.

#[cfg(any(ruio_uring, ruio_iocp, ruio_kqueue))]
mod example {
    use std::future::poll_fn;
    use std::io::{self, IoSliceMut};
    use std::net::UdpSocket as StdUdp;
    use std::rc::Rc;
    use std::task::{Context, Poll, ready};

    use ruio::buf::BufPool;
    use ruio::net::{RecvMsgStream, UdpRecvMeta, UdpSendMeta, UdpSendQueue, UdpSocket};

    struct Receiver<'a> {
        stream: RecvMsgStream<'a>,
        // Deliver an error seen mid-batch *after* returning the filled slots.
        error: Option<io::Error>,
    }

    impl Receiver<'_> {
        fn poll_recv(
            &mut self,
            cx: &mut Context<'_>,
            slots: &mut [IoSliceMut<'_>],
            mut put_meta: impl FnMut(usize, UdpRecvMeta, usize, usize),
        ) -> Poll<io::Result<usize>> {
            if let Some(err) = self.error.take() {
                return Poll::Ready(Err(err));
            }
            let mut filled = 0;
            // Bound work even when every available packet must be discarded.
            for _ in 0..slots.len() {
                let next = if filled == 0 {
                    ready!(self.stream.poll_next(cx))
                } else {
                    self.stream.next_ready()
                };
                let Some(next) = next else { break };
                let msg = match next {
                    Ok(msg) => msg,
                    Err(err) if filled == 0 => return Poll::Ready(Err(err)),
                    Err(err) => {
                        self.error = Some(err);
                        break;
                    }
                };
                // Discard incomplete packets: no fake stride and no short
                // packet when the caller's slot is too small for a GRO batch.
                let Some(stride) = msg.stride() else { continue };
                let len = msg.data.len();
                let Some(dst) = slots[filled].get_mut(..len) else {
                    continue;
                };
                dst.copy_from_slice(&msg.data);
                put_meta(filled, msg.meta, len, stride);
                filled += 1;
            }
            if filled == 0 && !slots.is_empty() && !self.stream.is_ended() {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            Poll::Ready(Ok(filled))
        }
    }

    pub(super) async fn run() -> io::Result<()> {
        let bound = StdUdp::bind("127.0.0.1:0")?;
        let (socket, _caps) = UdpSocket::from_std_with_messages(bound, Default::default())?;
        let socket = Rc::new(socket);
        let (mut queue, mut sender) = UdpSendQueue::new(16)?;
        let owner = socket.clone();
        let sending = ruio::spawn(async move {
            while let Some((data, meta)) = queue.next().await {
                owner.send_msg(data, meta).await.0?;
            }
            Ok::<(), io::Error>(())
        });
        let destination = UdpSendMeta::new(socket.local_addr()?);
        poll_fn(|cx| sender.poll_send(cx, b"stateless response", destination)).await?;
        drop(sender);
        // The owner observes the actual send result; a failed loopback send
        // must not leave the example waiting for a packet that never went out.
        sending.await.map_err(io::Error::other)??;

        let pool = BufPool::new(4, 2048)?;
        let mut receiver = Receiver {
            stream: socket.recv_msg_stream(&pool)?,
            error: None,
        };
        let mut storage = [[0; 2048]; 4];
        let mut slots = storage.each_mut().map(|slot| IoSliceMut::new(slot));
        let count = poll_fn(|cx| {
            receiver.poll_recv(cx, &mut slots, |_, meta, len, stride| {
                println!("from {}: {len} bytes, stride {stride}", meta.peer);
            })
        })
        .await?;
        assert_eq!(count, 1);
        Ok(())
    }
}

#[cfg(any(ruio_uring, ruio_iocp, ruio_kqueue))]
#[ruio::main]
async fn main() -> std::io::Result<()> {
    example::run().await
}

#[cfg(not(any(ruio_uring, ruio_iocp, ruio_kqueue)))]
fn main() {}
