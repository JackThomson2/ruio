use super::{Expiration, Wheel};

#[derive(Clone, Copy)]
struct Timer {
    deadline: u64,
    slack: u32,
}

impl Timer {
    fn near(boundary: u64) -> Self {
        let slack: u8 = kani::any();
        kani::assume(slack <= 4);
        Self {
            deadline: tick_near(boundary),
            slack: u32::from(slack),
        }
    }
}

fn tick_near(boundary: u64) -> u64 {
    let offset: u8 = kani::any();
    kani::assume((1..=4).contains(&offset));
    boundary - 2 + u64::from(offset)
}

// The flat model knows only the submitted deadlines, slack, and the last
// advance. In particular, it never asks the wheel which timers are live.
fn check_bounds(wheel: &Wheel<usize>, elapsed: u64, timers: &[Timer]) {
    let mut expected: Option<Expiration> = None;
    for timer in timers.iter().filter(|timer| timer.deadline > elapsed) {
        let latest = timer.deadline + u64::from(timer.slack);
        expected = Some(match expected {
            Some(bounds) => Expiration {
                earliest: bounds.earliest.min(timer.deadline),
                latest: bounds.latest.min(latest),
            },
            None => Expiration {
                earliest: timer.deadline,
                latest,
            },
        });
    }
    match (wheel.next_expiration(), expected) {
        (Some(wake), Some(bounds)) => {
            assert!(elapsed < wake.earliest);
            assert!(wake.earliest <= wake.latest);
            assert!(wake.earliest <= bounds.earliest);
            assert!(wake.latest <= bounds.latest);
        }
        (actual, expected) => assert!(actual.is_none() && expected.is_none()),
    }
}

fn check_alarms(alarms: &[usize], now: u64, timers: &[Timer]) {
    let mut fired = [false; 2];
    for &id in alarms {
        assert!(!fired[id], "timer fired twice");
        fired[id] = true;
    }
    for (timer, fired) in timers.iter().zip(fired) {
        assert_eq!(fired, timer.deadline <= now);
    }
}

fn wheel_at(elapsed: u64) -> Wheel<usize> {
    // Scalar alarms identify timers without pulling in executor wakers.
    let mut wheel = Wheel::new();
    // Reserve storage for the two timers so the proofs focus on ordering.
    wheel.entries.reserve_exact(2);
    wheel.scratch.reserve_exact(2);
    let mut alarms = Vec::new();
    wheel.advance(elapsed, &mut alarms);
    assert!(alarms.is_empty());
    wheel
}

#[kani::proof]
#[kani::unwind(7)]
fn wake_bounds_follow_mutations() {
    // Cross each level boundary, including wrap at the top. A window of
    // four ticks allows equal deadlines, mixed slots, and competing slack.
    let level: u8 = kani::any();
    kani::assume((1..=6).contains(&level));
    let boundary = 1u64 << (6 * level);
    let elapsed = boundary - 2;
    let mut wheel = wheel_at(elapsed);

    let first = Timer::near(boundary);
    let second = Timer::near(boundary);
    let key = wheel.insert(first.deadline, first.slack, 0);
    let other = wheel.insert(second.deadline, second.slack, 1);
    let mut timers = [first, second];
    if kani::any() {
        let deadline = tick_near(boundary);
        assert!(wheel.retime(key, deadline) == Some(deadline != first.deadline));
        timers[0].deadline = deadline;
    }

    let live = if kani::any() {
        assert!(wheel.remove(other) == Some(1));
        &timers[..1]
    } else {
        &timers[..]
    };
    check_bounds(&wheel, elapsed, live);
}

#[kani::proof]
#[kani::unwind(7)]
fn wake_bounds_exclude_fired_timers() {
    let mut wheel = wheel_at(62);
    let mut alarms = Vec::with_capacity(2);
    let timers = [
        Timer {
            deadline: 63,
            slack: 0,
        },
        Timer {
            deadline: 64,
            slack: 4,
        },
    ];
    for (id, timer) in timers.iter().enumerate() {
        wheel.insert(timer.deadline, timer.slack, id);
    }
    let now = 63;
    wheel.advance(now, &mut alarms);
    check_alarms(&alarms, now, &timers);
    check_bounds(&wheel, now, &timers);
}
