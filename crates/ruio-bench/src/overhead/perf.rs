//! Count on the single server thread, never on the load generator. Open
//! after warmup, while all connections are idle, and read after draining.
//! Each event can be unavailable independently of the others.

use std::fs::{self, File};
use std::io::Read;
use std::os::fd::FromRawFd;

pub(super) struct Counter(File);

pub(super) struct Counters {
    pub(super) cycles: Option<Counter>,
    pub(super) instructions: Option<Counter>,
    pub(super) syscalls: Option<Counter>,
}

pub(super) fn start(pid: u32) -> Counters {
    const HARDWARE: u32 = 0;
    const TRACEPOINT: u32 = 2;
    const CPU_CYCLES: u64 = 0;
    const INSTRUCTIONS: u64 = 1;
    let sys_enter = ["/sys/kernel/tracing", "/sys/kernel/debug/tracing"]
        .iter()
        .find_map(|root| {
            fs::read_to_string(format!("{root}/events/raw_syscalls/sys_enter/id"))
                .ok()?
                .trim()
                .parse()
                .ok()
        });
    Counters {
        cycles: Counter::open(pid, HARDWARE, CPU_CYCLES, false),
        instructions: Counter::open(pid, HARDWARE, INSTRUCTIONS, true),
        syscalls: sys_enter.and_then(|id| Counter::open(pid, TRACEPOINT, id, false)),
    }
}

impl Counter {
    fn open(pid: u32, kind: u32, config: u64, user_only: bool) -> Option<Self> {
        // The original 64-byte perf_event_attr ABI (linux/perf_event.h).
        #[repr(C)]
        struct Attr {
            kind: u32,
            size: u32,
            config: u64,
            period: u64,
            sample_type: u64,
            read_format: u64,
            flags: u64,
            wakeup_and_bp_type: u64,
            bp_addr: u64,
        }
        // The kernel declares exclude_kernel and exclude_hv as bitfields.
        let flags: u64 = if user_only { (1 << 5) | (1 << 6) } else { 0 };
        let mut attr = Attr {
            kind,
            size: size_of::<Attr>() as u32,
            config,
            period: 0,
            sample_type: 0,
            read_format: 3, // TOTAL_TIME_ENABLED | TOTAL_TIME_RUNNING
            flags: if cfg!(target_endian = "big") {
                flags.reverse_bits()
            } else {
                flags
            },
            wakeup_and_bp_type: 0,
            bp_addr: 0,
        };
        const FD_CLOEXEC: libc::c_ulong = 1 << 3;
        // SAFETY: attr is the initialized, writable size it advertises;
        // the remaining arguments are the child tid, any CPU, no group
        // and the flags. The kernel retains no reference to attr.
        let fd = unsafe {
            libc::syscall(
                libc::SYS_perf_event_open,
                &mut attr,
                pid as libc::pid_t,
                -1i32,
                -1i32,
                FD_CLOEXEC,
            )
        };
        if fd < 0 {
            return None;
        }
        // SAFETY: the successful call returned a new descriptor.
        Some(Self(unsafe { File::from_raw_fd(fd as i32) }))
    }

    pub(super) fn read(mut self) -> Option<f64> {
        let mut bytes = [0; 24];
        self.0.read_exact(&mut bytes).ok()?;
        let [value, enabled, running] = bytes
            .as_chunks::<8>()
            .0
            .first_chunk::<3>()?
            .map(u64::from_ne_bytes);
        scaled(value, enabled, running)
    }
}

/// Scale multiplexed counters, but never extrapolate from no time on CPU.
fn scaled(value: u64, enabled: u64, running: u64) -> Option<f64> {
    (running != 0).then(|| value as f64 * enabled as f64 / running as f64)
}

#[test]
fn account_for_time_off_the_counter() {
    assert_eq!(scaled(200, 40, 20), Some(400.0));
    assert_eq!(scaled(0, 40, 20), Some(0.0));
    assert_eq!(scaled(0, 40, 0), None);
}
