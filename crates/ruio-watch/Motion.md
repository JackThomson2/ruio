# Workout accelerometer batches

Enable the `motion` feature of `ruio-watch` to use `motion::Recording` with
the public watchOS `CMBatchedSensorManager` accelerometer stream. It does not
create a workout, request HealthKit authorization, or grant background execution.

## Watch app setup

1. Build with a watchOS 10 or newer SDK. Run on a physical watch with watchOS 10
   or newer and hardware that reports `isAccelerometerSupported`. Apple lists
   Series 8 and Ultra as examples; use the support check rather than hard-coding
   models. The simulator can check builds, not sensor delivery.
2. Enable the HealthKit capability and, for background workout operation, the
   Workout Processing background mode. Supply `NSHealthUpdateUsageDescription`
   for the app's write authorization request and `NSHealthShareUsageDescription`
   if it requests read access. The app must obtain permission to save workouts
   and own the `HKHealthStore` and local (primary) `HKWorkoutSession` it starts.
3. Set [`NSMotionUsageDescription`][motion-usage] in the Info.plist for the watch app executing
   this code. Provide a user-facing reason that describes your use of motion data.
   Core Motion can ask for permission on first use; denied or restricted motion
   access prevents recording.
4. Start recording only after the app's `HKWorkoutSessionDelegate` reports
   `.running`. Stop or drop the recording when the delegate reports a pause,
   end, or failure, even if Core Motion calls back no more. Start a new recording
   after a resume. The adapter does not take over the workout's delegate.

From a Swift bridge, pass `Unmanaged.passUnretained(session).toOpaque()` and
`Unmanaged.passUnretained(healthStore).toOpaque()` to the Rust start function.
The bridge must keep both objects alive through the call. Rust retains the
session for the registration; the app retains ownership of its workout.
For example, the watch-only Rust side of the bridge can use:

```rust
use std::{ffi::c_void, num::NonZeroU16};
use ruio_watch::motion::{Recording, StartError};

// SAFETY: The host supplies live objects for its own running workout.
unsafe fn start_recording(
    session: *mut c_void,
    health_store: *mut c_void,
) -> Result<Recording, StartError> {
    unsafe { Recording::start(session, health_store, NonZeroU16::new(2).unwrap()) }
}
```

Native registration is asynchronous. Keep the recording with the Rust task
that owns it. Wait for either the app's workout-stop signal or
`recording.batches().receiver.recv()`. Each received
slice is one complete framework batch in framework sample order; timestamps
are in Core Motion seconds, and acceleration is in units of gravity. Capacity
is in batches, not samples. On a full queue the incoming batch is dropped
without traversing or copying its samples, and `dropped_batches()` increases.
A full queue does not wake the consumer or lose terminal error information.

On a workout-stop signal, `recording.stop()` disconnects the input and schedules
native teardown, returning the queue for draining. An in-flight callback may
still finish. Whether the source stops first or the app stops it, read
`Batches::error()` after EOF for the terminal failure, if any. Stopping the
recording does not stop the workout.

## Device smoke check

On a supported physical watch, start an authorized workout and log each
received slice's length and first and last timestamps. Verify that consecutive
batches arrive while the workout runs. With a one-batch queue, deliberately
delay the consumer and verify that the overrun counter increases while admitted
batches remain intact. Pause, drain to EOF, resume with a new recording, then
end the workout and verify that delivery stops. Also try starting before the
workout is running and after denying motion access. The portable Rust tests
exercise delivery and overflow, not HealthKit or Core Motion itself.

Apple's [What’s new in Core Motion][wwdc] describes the active HealthKit
workout and hardware support requirements, and shows roughly one batch per
second rather than one callback per sample. The SDK's `CMBatchedSensorManager.h`
and [Objective-C callback reference][callback] describe the bulk handler
`startAccelerometerUpdatesWithHandler:` (an optional array and optional
`NSError`, no operation-queue parameter), not the Swift async-sequence overlay.
See also [Running workout sessions][workout].

[wwdc]: https://developer.apple.com/videos/play/wwdc2023/10179/
[callback]: https://developer.apple.com/documentation/coremotion/cmbatchedsensormanager/startaccelerometerupdates(handler:)?language=objc
[motion-usage]: https://developer.apple.com/documentation/bundleresources/information-property-list/nsmotionusagedescription
[workout]: https://developer.apple.com/documentation/healthkit/running-workout-sessions
