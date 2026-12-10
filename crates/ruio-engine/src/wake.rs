use std::cell::Cell;
use std::time::Duration;

use crate::Window;

/// Two one-shot alarms sharing a wait: accumulated public wake requests
/// and the executor's replaceable wheel window. A wake retires only the
/// alarms whose windows have begun, irrespective of what ended the wait.
#[derive(Debug, Default)]
pub struct WakeTimers {
    public: Alarm,
    wheel: Alarm,
}

#[derive(Debug, Default)]
struct Alarm {
    window: Cell<Option<Window>>,
    fired: Cell<bool>,
}

impl Alarm {
    fn fire_due(&self, now: Duration) {
        if self.window.get().is_some_and(|w| w.earliest() <= now) {
            self.window.set(None);
            self.fired.set(true);
        }
    }
}

impl WakeTimers {
    /// Adds a public wake request, keeping the earliest start and end.
    pub fn request(&self, window: Window) {
        let armed = &self.public.window;
        armed.set(Some(armed.get().map_or(window, |w| w.and(window))));
    }

    /// Replaces the wheel's contribution without touching public requests.
    pub fn set_wheel(&self, window: Option<Window>) {
        self.wheel.window.set(window);
    }

    /// The window to wait for, satisfying both alarms.
    #[inline]
    pub fn window(&self) -> Option<Window> {
        match (self.public.window.get(), self.wheel.window.get()) {
            (Some(a), Some(b)) => Some(a.and(b)),
            (a, b) => a.or(b),
        }
    }

    /// Records the alarms that are due. An unarmed turn reads no clock.
    #[inline]
    pub fn fire_due(&self, clock: impl FnOnce() -> Duration) {
        if self.public.window.get().is_some() || self.wheel.window.get().is_some() {
            let now = clock();
            self.public.fire_due(now);
            self.wheel.fire_due(now);
        }
    }

    /// Takes the public wake notification.
    #[inline]
    pub fn timer_fired(&self) -> bool {
        if self.public.fired.get() {
            self.public.fired.set(false);
            true
        } else {
            false
        }
    }

    /// Takes the wheel wake notification.
    #[inline]
    pub fn wheel_fired(&self) -> bool {
        if self.wheel.fired.get() {
            self.wheel.fired.set(false);
            true
        } else {
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn moving_and_withdrawing_the_wheel_leave_public_wakes_alone() {
        let tick = Duration::from_millis;
        let window = |start, end| Window::new(tick(start), tick(end));
        let timers = WakeTimers::default();
        timers.request(window(10, 20));
        timers.set_wheel(Some(window(4, 12)));
        assert_eq!(timers.window(), Some(window(4, 12)));
        timers.set_wheel(Some(window(30, 40)));
        timers.fire_due(|| tick(5));
        assert!(!timers.wheel_fired());
        assert_eq!(timers.window(), Some(window(10, 20)));
        timers.fire_due(|| tick(20));
        assert!(timers.timer_fired());
        assert!(!timers.wheel_fired());
        assert_eq!(timers.window(), Some(window(30, 40)));

        timers.request(window(50, 60));
        timers.set_wheel(None);
        timers.fire_due(|| tick(40));
        assert!(!timers.wheel_fired());
        assert_eq!(timers.window(), Some(window(50, 60)));
    }
}
