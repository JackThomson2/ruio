#import <TargetConditionals.h>

#if TARGET_OS_WATCH
#import <CoreMotion/CMAccelerometer.h>
#import <Foundation/Foundation.h>
#include <stdbool.h>
#include <stdint.h>

struct ruio_acceleration {
    double timestamp;
    double x, y, z;
};

// Called synchronously, and only after Rust reserves space for the batch.
void ruio_watch_motion_copy(const void *batch, struct ruio_acceleration *samples)
{
    NSArray<CMAccelerometerData *> *data = (__bridge NSArray *)batch;
    for (CMAccelerometerData *sample in data) {
        CMAcceleration acceleration = sample.acceleration;
        *samples++ = (struct ruio_acceleration){
            sample.timestamp, acceleration.x, acceleration.y, acceleration.z
        };
    }
}

enum ruio_motion_start_status {
    RUIO_MOTION_STARTED,
    RUIO_MOTION_UNAVAILABLE,
    RUIO_MOTION_UNSUPPORTED,
    RUIO_MOTION_WORKOUT_NOT_LOCAL,
    RUIO_MOTION_WORKOUT_NOT_RUNNING,
    RUIO_MOTION_WORKOUT_NOT_AUTHORIZED,
    RUIO_MOTION_NOT_AUTHORIZED,
    RUIO_MOTION_MISSING_USAGE_DESCRIPTION,
};

#if __WATCH_OS_VERSION_MAX_ALLOWED >= 100000 && __has_include(<CoreMotion/CMBatchedSensorManager.h>)
#import <CoreMotion/CMBatchedSensorManager.h>
#import <HealthKit/HealthKit.h>
#import <dispatch/dispatch.h>

extern bool ruio_watch_motion_batch(const void *context, const void *batch, size_t count);
extern void ruio_watch_motion_error(const void *context, const char *domain, intptr_t code);
extern void ruio_watch_motion_release(void *context);

// A callback takes a strong reference to this box's owner before passing the
// raw context to Rust. A late callback sees no owner; an in-flight one can
// finish even if publication runs a waker that drops the Rust recording.
@interface RuioMotionSink : NSObject {
@public
    void *_context;
}
@end

@implementation RuioMotionSink
- (void)dealloc
{
    ruio_watch_motion_release(_context);
}
@end

static dispatch_queue_t motion_control_queue(void)
{
    static dispatch_queue_t queue;
    static dispatch_once_t once;
    dispatch_once(&once, ^{
        dispatch_queue_attr_t attr = dispatch_queue_attr_make_with_autorelease_frequency(
            DISPATCH_QUEUE_SERIAL, DISPATCH_AUTORELEASE_FREQUENCY_WORK_ITEM);
        queue = dispatch_queue_create("ruio.watch.motion", attr);
    });
    return queue;
}

API_AVAILABLE(watchos(10.0))
@interface RuioMotionRecording : NSObject {
@public
    CMBatchedSensorManager *_manager;
    HKWorkoutSession *_workout;
    RuioMotionSink *_sink;
}
- (void)start;
- (void)stop;
@end

@implementation RuioMotionRecording

// Exactly one caller detaches the sink. Schedule teardown before releasing
// it: dropping the Rust sender may synchronously wake the consumer. Never
// call Core Motion's stop from inside its handler or wait for that handler.
- (void)disconnectWithFailure:(bool)failed error:(NSError *)error
{
    __attribute__((objc_precise_lifetime)) RuioMotionSink *sink;
    @synchronized (self) {
        sink = _sink;
        _sink = nil;
        if (sink) {
            CMBatchedSensorManager *manager = _manager;
            dispatch_async(motion_control_queue(), ^{
                [manager stopAccelerometerUpdates];
            });
        }
    }
    if (sink && failed) {
        __attribute__((objc_precise_lifetime)) NSString *domain = error.domain;
        ruio_watch_motion_error(sink->_context, error ? (domain.UTF8String ?: "") : NULL,
                               error.code);
    }
}

- (void)stop
{
    [self disconnectWithFailure:false error:nil];
}

- (void)receive:(NSArray<CMAccelerometerData *> *)data error:(NSError *)error
{
    __attribute__((objc_precise_lifetime)) RuioMotionSink *sink;
    @synchronized (self) {
        sink = _sink;
    }
    if (!sink)
        return;

    if (error || _workout.state != HKWorkoutSessionStateRunning) {
        [self disconnectWithFailure:true error:error];
        return;
    }

    // A nil/empty update is not a batch. Do not walk a nonempty NSArray unless
    // Rust admits it. In particular, no adapter lock is held across Rust code.
    size_t count = data.count;
    if (count && !ruio_watch_motion_batch(sink->_context, (__bridge const void *)data, count))
        [self stop];
}

// Called on the control queue. A racing stop disarms the handler at once
// and queues hardware teardown behind this registration.
- (void)start
{
    @synchronized (self) {
        if (!_sink)
            return;
    }
    if (_workout.state != HKWorkoutSessionStateRunning) {
        [self disconnectWithFailure:true error:nil];
        return;
    }

    __weak RuioMotionRecording *weak_recording = self;
    [_manager startAccelerometerUpdatesWithHandler:^(NSArray<CMAccelerometerData *> *data,
                                                     NSError *error) {
        @autoreleasepool {
            [weak_recording receive:data error:error];
        }
    }];
}
@end

API_AVAILABLE(watchos(10.0))
static int start_recording(HKWorkoutSession *session, HKHealthStore *store, void *context,
                           void **registration)
{
    if (![CMBatchedSensorManager class])
        return RUIO_MOTION_UNAVAILABLE;
    if (![CMBatchedSensorManager isAccelerometerSupported])
        return RUIO_MOTION_UNSUPPORTED;

    if (session.type != HKWorkoutSessionTypePrimary)
        return RUIO_MOTION_WORKOUT_NOT_LOCAL;
    if (session.state != HKWorkoutSessionStateRunning)
        return RUIO_MOTION_WORKOUT_NOT_RUNNING;

    if ([store authorizationStatusForType:[HKObjectType workoutType]] !=
        HKAuthorizationStatusSharingAuthorized)
        return RUIO_MOTION_WORKOUT_NOT_AUTHORIZED;
    id purpose = [NSBundle.mainBundle objectForInfoDictionaryKey:@"NSMotionUsageDescription"];
    if (![purpose isKindOfClass:[NSString class]] || [(NSString *)purpose length] == 0)
        return RUIO_MOTION_MISSING_USAGE_DESCRIPTION;

    CMAuthorizationStatus auth = [CMBatchedSensorManager authorizationStatus];
    if (auth == CMAuthorizationStatusDenied || auth == CMAuthorizationStatusRestricted)
        return RUIO_MOTION_NOT_AUTHORIZED;

    RuioMotionRecording *recording = [RuioMotionRecording new];
    recording->_workout = session;
    recording->_sink = [RuioMotionSink new];
    recording->_sink->_context = context;
    recording->_manager = [CMBatchedSensorManager new];

    // Neither operation waits for the control queue: a receiver's waker
    // can run inside a Core Motion callback and stop or restart recording.
    dispatch_async(motion_control_queue(), ^{
        [recording start];
    });

    *registration = (__bridge_retained void *)recording;
    return RUIO_MOTION_STARTED;
}

int ruio_watch_motion_start(void *workout, void *health_store, void *context, void **registration)
{
    if (@available(watchOS 10.0, *)) {
        @autoreleasepool {
            return start_recording((__bridge HKWorkoutSession *)workout,
                                   (__bridge HKHealthStore *)health_store, context, registration);
        }
    }
    return RUIO_MOTION_UNAVAILABLE;
}

void ruio_watch_motion_stop(void *registration)
{
    if (@available(watchOS 10.0, *)) {
        @autoreleasepool {
            RuioMotionRecording *recording = (__bridge_transfer RuioMotionRecording *)registration;
            [recording stop];
        }
    }
}
#else
int ruio_watch_motion_start(void *workout, void *health_store, void *context, void **registration)
{
    (void)workout;
    (void)health_store;
    (void)context;
    (void)registration;
    return RUIO_MOTION_UNAVAILABLE;
}

void ruio_watch_motion_stop(void *registration)
{
    (void)registration;
}
#endif
#endif
