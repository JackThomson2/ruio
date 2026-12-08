//! Native macOS loopback UDP: one shared member versus an ordinary bind.
//! Run `cargo run --release --locked -p ruio --example shared_udp_speed`.
//! For a same-harness, same-Mac comparison of revisions, run
//! `ci/compare.sh --example shared_udp_speed BASE_SHA`.
//!
//! Profile allocations separately from the timing run:
//! ```text
//! CARGO_PROFILE_RELEASE_DEBUG=1 cargo build --release --locked -p ruio --example shared_udp_speed
//! xcrun xctrace record --template 'Allocations' --launch -- target/release/examples/shared_udp_speed
//! ```
//! Inspect allocation counts and live bytes attributed to the shared UDP
//! inbox, not process RSS. The inbox unit tests also count retained payload
//! capacities directly after draining a mixed burst.

#[cfg(ruio_kqueue)]
#[path = "speed/cpu.rs"]
mod cpu;

#[cfg(ruio_kqueue)]
mod native {
    use std::io;
    use std::net::{SocketAddr, UdpSocket as Sender};
    use std::time::{Duration, Instant};

    use ruio::net::UdpSocket;

    use super::cpu;

    const BIND: SocketAddr = SocketAddr::V4(std::net::SocketAddrV4::new(
        std::net::Ipv4Addr::LOCALHOST,
        0,
    ));
    const MTU_PAYLOAD: usize = 1472;
    const BURST: usize = 16;
    const WARMUP: usize = 256;
    const DATAGRAMS: usize = 8192;
    const DRAIN_TIME: Duration = Duration::from_millis(20);
    const SAMPLE_BUDGET: Duration = Duration::from_secs(5);

    struct Trial {
        tx: Sender,
        rx: UdpSocket,
        from: SocketAddr,
    }

    impl Trial {
        fn new(shared: bool) -> io::Result<Self> {
            let rx = if shared {
                UdpSocket::bind_reuseport(BIND)?
            } else {
                UdpSocket::bind(BIND)?
            };
            let tx = Sender::bind(BIND)?;
            tx.set_nonblocking(true)?;
            tx.connect(rx.local_addr()?)?;
            let from = tx.local_addr()?;
            Ok(Self { tx, rx, from })
        }

        async fn sample(
            &self,
            size: usize,
            batch: usize,
            first: usize,
            count: usize,
        ) -> io::Result<Sample> {
            let mut send = [0x42; MTU_PAYLOAD];
            let mut recv = Vec::with_capacity(MTU_PAYLOAD + 1);
            let mut latency = Vec::with_capacity(count);
            let mut stamps = vec![None; count];
            let mut late = 0;
            let mut sent = 0;
            let cpu_start = cpu::seconds()?;
            let start = Instant::now();
            while sent < count && start.elapsed() < SAMPLE_BUDGET {
                let batch = batch.min(count - sent);
                let base = first + sent;
                for (index, timestamp) in stamps[sent..sent + batch].iter_mut().enumerate() {
                    send[..size_of::<usize>()].copy_from_slice(&(base + index).to_le_bytes());
                    *timestamp = Some(Instant::now());
                    if self.tx.send(&send[..size])? != size {
                        return Err(io::Error::other("short UDP send"));
                    }
                }
                sent += batch;

                // No next burst until these packets arrive or time out.
                let deadline = Instant::now() + DRAIN_TIME;
                let mut received = 0;
                while received < batch {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        break;
                    }
                    recv.clear();
                    let (result, buf) = self.rx.recv_from(recv).timeout(remaining).await;
                    let now = Instant::now();
                    recv = buf;
                    let (len, from) = match result {
                        Ok(packet) => packet,
                        Err(err) if err.kind() == io::ErrorKind::TimedOut => break,
                        Err(err) => return Err(err),
                    };
                    if len != size || from != self.from {
                        return Err(io::Error::other("wrong UDP payload size or sender"));
                    }
                    let seq = usize::from_le_bytes(
                        *recv
                            .first_chunk()
                            .ok_or_else(|| io::Error::other("missing UDP sequence"))?,
                    );
                    let Some(index) = seq.checked_sub(first) else {
                        // A warmup packet that arrived during measurement.
                        continue;
                    };
                    let timestamp = stamps[..sent]
                        .get_mut(index)
                        .and_then(Option::take)
                        .ok_or_else(|| io::Error::other("unexpected or duplicate UDP sequence"))?;
                    latency.push(now - timestamp);
                    if seq < base {
                        late += 1;
                    } else {
                        received += 1;
                    }
                }
            }
            let cpu = cpu::seconds()? - cpu_start;
            Ok(Sample {
                sent,
                late,
                latency,
                cpu,
            })
        }
    }

    struct Sample {
        sent: usize,
        late: usize,
        latency: Vec<Duration>,
        cpu: f64,
    }

    impl Sample {
        fn print(mut self, mode: &str, size: usize, batch: usize) {
            let received = self.latency.len();
            let missing = self.sent - received;
            self.latency.sort_unstable();
            let (p99, cpu_per_packet) = if received == 0 {
                ("n/a".into(), "n/a".into())
            } else {
                let p99 = self.latency[(received * 99).div_ceil(100) - 1];
                (
                    format!("{:.2}", p99.as_secs_f64() * 1e6),
                    format!("{:.0}", self.cpu * 1e9 / received as f64),
                )
            };
            println!(
                "{mode:6} {size:4} B, burst {batch:2}: sent {}/{DATAGRAMS}, received {received}, \
                 late {}, missing {missing}, {:.4} CPU s ({cpu_per_packet} ns/received), {p99} us p99",
                self.sent, self.late, self.cpu,
            );
        }
    }

    pub(super) async fn run() -> io::Result<()> {
        println!(
            "macOS UDP loopback: {WARMUP} warmup datagrams, up to {DATAGRAMS} measured per row; \
             late means received in a later burst; missing means not seen by the end \
             (drain deadline {DRAIN_TIME:?})"
        );
        for batch in [1, BURST] {
            for size in [64, MTU_PAYLOAD] {
                for (mode, shared) in [("plain", false), ("shared", true)] {
                    let trial = Trial::new(shared)?;
                    trial.sample(size, batch, 0, WARMUP).await?;
                    let sample = trial.sample(size, batch, WARMUP, DATAGRAMS).await?;
                    sample.print(mode, size, batch);
                }
            }
        }
        Ok(())
    }
}

#[cfg(ruio_kqueue)]
#[ruio::main]
async fn main() -> std::io::Result<()> {
    native::run().await
}

#[cfg(not(ruio_kqueue))]
fn main() {
    println!("shared_udp_speed needs ruio's macOS kqueue backend");
}
