#import <Foundation/Foundation.h>
#import <TargetConditionals.h>
#import <WatchConnectivity/WatchConnectivity.h>
#import <dispatch/dispatch.h>

enum {
    Context,
    UserInfo,
    File,
    Message,
    Activation,
};

extern void ruio_wc_release(void *state);
extern void ruio_wc_receive(void *state, int kind, const void *bytes, size_t len);
extern void ruio_wc_receive_file(void *state, const char *path, const char *id,
                                 const void *bytes, size_t len);
extern void ruio_wc_error(void *state, int kind, const char *domain, NSInteger code);
extern void ruio_wc_file_finished(void *state, const char *path,
                                  const char *domain, NSInteger code);

static NSString *const payloadKey = @"ruio.watch.data";

static NSData *payload(NSDictionary *dictionary)
{
    id value = dictionary[payloadKey];
    return [value isKindOfClass:NSData.class] ? value : nil;
}

// The Rust ABI uses NULL to distinguish absent data from an empty NSData.
static const void *payloadBytes(NSData *data)
{
    return data ? (data.bytes ?: "") : NULL;
}

@interface RuioCompanion : NSObject <WCSessionDelegate> {
@public
    void *_state;
    dispatch_source_t _contextUpdates;
}
- (void)receive:(int)kind data:(NSData *)data;
- (void)report:(NSError *)error kind:(int)kind;
@end

@implementation RuioCompanion

- (void)dealloc
{
    ruio_wc_release(_state);
}

- (void)receive:(int)kind data:(NSData *)data
{
    __attribute__((objc_precise_lifetime)) RuioCompanion *owner = self;
    __attribute__((objc_precise_lifetime)) NSData *borrowed = data;
    ruio_wc_receive(owner->_state, kind, payloadBytes(borrowed), borrowed.length);
}

- (void)report:(NSError *)error kind:(int)kind
{
    if (error) {
        __attribute__((objc_precise_lifetime)) RuioCompanion *owner = self;
        __attribute__((objc_precise_lifetime)) NSString *domain = error.domain;
        ruio_wc_error(owner->_state, kind, domain.UTF8String ?: "", error.code);
    }
}

- (void)session:(WCSession *)session
    activationDidCompleteWithState:(WCSessionActivationState)state
    error:(NSError *)error
{
    (void)session;
    [self report:error kind:Activation];
    if (state == WCSessionActivationStateActivated)
        dispatch_source_merge_data(_contextUpdates, 1);
}

#if TARGET_OS_IOS
- (void)sessionDidBecomeInactive:(WCSession *)session
{
    // Outbound calls check activationState; old-watch deliveries may continue.
    (void)session;
}

- (void)sessionDidDeactivate:(WCSession *)session
{
    // Serialize the delegate check and reactivation with main-thread close.
    __weak RuioCompanion *weak = self;
    dispatch_async(dispatch_get_main_queue(), ^{
        RuioCompanion *owner = weak;
        if (owner && session.delegate == owner)
            [session activateSession];
    });
}
#endif

- (void)session:(WCSession *)session didReceiveApplicationContext:(NSDictionary *)context
{
    (void)session;
    (void)context;
    dispatch_source_merge_data(_contextUpdates, 1);
}

- (void)session:(WCSession *)session didReceiveUserInfo:(NSDictionary *)userInfo
{
    (void)session;
    [self receive:UserInfo data:payload(userInfo)];
}

- (void)session:(WCSession *)session didReceiveMessageData:(NSData *)message
{
    (void)session;
    [self receive:Message data:message];
}

- (void)session:(WCSession *)session didReceiveFile:(WCSessionFile *)file
{
    (void)session;
    NSDictionary *metadata = file.metadata;
    __attribute__((objc_precise_lifetime)) NSData *data = payload(metadata);
    if (metadata.count && !data) {
        [self receive:File data:nil];
        return;
    }

    __attribute__((objc_precise_lifetime)) RuioCompanion *owner = self;
    __attribute__((objc_precise_lifetime)) NSURL *url = file.fileURL;
    __attribute__((objc_precise_lifetime)) NSString *identifier = NSUUID.UUID.UUIDString;
    ruio_wc_receive_file(owner->_state, url.fileSystemRepresentation, identifier.UTF8String,
                         payloadBytes(data), data.length);
}

- (void)session:(WCSession *)session
    didFinishUserInfoTransfer:(WCSessionUserInfoTransfer *)transfer
    error:(NSError *)error
{
    (void)session;
    (void)transfer;
    [self report:error kind:UserInfo];
}

- (void)session:(WCSession *)session
    didFinishFileTransfer:(WCSessionFileTransfer *)transfer
    error:(NSError *)error
{
    (void)session;
    __attribute__((objc_precise_lifetime)) RuioCompanion *owner = self;
    __attribute__((objc_precise_lifetime)) NSURL *url = transfer.file.fileURL;
    __attribute__((objc_precise_lifetime)) NSString *domain = error.domain;
    ruio_wc_file_finished(owner->_state, url.fileSystemRepresentation,
                          error ? (domain.UTF8String ?: "") : NULL, error.code);
}

@end

int ruio_wc_open(void *state, void **native)
{
    if (!NSThread.isMainThread)
        return 1;
    if (!WCSession.isSupported)
        return 2;

    WCSession *session = WCSession.defaultSession;
    if (session.delegate)
        return 3;

    RuioCompanion *owner = [RuioCompanion new];
    owner->_state = state;

    // A Rust watch reader can hold its read guard. Never wait for it on the
    // WCSession delegate queue. Coalesce wakeups, not copies of the payload:
    // the framework already keeps the latest received context.
    owner->_contextUpdates = dispatch_source_create(
        DISPATCH_SOURCE_TYPE_DATA_OR, 0, 0,
        dispatch_queue_create("ruio.watch.context", DISPATCH_QUEUE_SERIAL));
    __weak RuioCompanion *weak = owner;
    dispatch_source_set_event_handler(owner->_contextUpdates, ^{
        RuioCompanion *strong = weak;
        if (!strong)
            return;
        NSDictionary *context = session.receivedApplicationContext;
        if (context.count)
            [strong receive:Context data:payload(context)];
    });
    dispatch_resume(owner->_contextUpdates);

    *native = (__bridge_retained void *)owner;
    session.delegate = owner;
    [session activateSession];
    if (session.activationState == WCSessionActivationStateActivated)
        dispatch_source_merge_data(owner->_contextUpdates, 1);
    return 0;
}

void ruio_wc_close(void *native)
{
    RuioCompanion *owner = (__bridge_transfer RuioCompanion *)native;
    WCSession *session = WCSession.defaultSession;
    if (session.delegate == owner)
        session.delegate = nil;
    dispatch_source_cancel(owner->_contextUpdates);
}

int ruio_wc_status(void *native)
{
    WCSession *session = WCSession.defaultSession;
    if (session.delegate != (__bridge RuioCompanion *)native ||
        session.activationState != WCSessionActivationStateActivated)
        return 0;
    return session.isReachable ? 3 : 1;
}

int ruio_wc_submit(void *native, int kind, const void *bytes, size_t len,
                   const char *path, NSInteger *code)
{
    RuioCompanion *owner = (__bridge RuioCompanion *)native;
    WCSession *session = WCSession.defaultSession;
    if (session.delegate != owner)
        return 1;
    if (session.activationState != WCSessionActivationStateActivated)
        return 2;
    if (kind == Message && !session.isReachable)
        return 3;

    @autoreleasepool {
        NSData *data = bytes ? [NSData dataWithBytes:bytes length:len] : nil;
        NSDictionary *dictionary = data && kind != Message ? @{payloadKey: data} : nil;
        NSError *error = nil;
        @try {
            switch (kind) {
            case Context:
                if (![session updateApplicationContext:dictionary error:&error]) {
                    *code = error.code;
                    return 4;
                }
                break;
            case UserInfo:
                [session transferUserInfo:dictionary];
                break;
            case File: {
                NSURL *url = [NSURL fileURLWithFileSystemRepresentation:path
                                                            isDirectory:NO
                                                          relativeToURL:nil];
                [session transferFile:url metadata:dictionary];
                break;
            }
            case Message:
                // The copied error block owns the delegate even if Rust drops
                // Session while WatchConnectivity is processing the message.
                [session sendMessageData:data replyHandler:nil errorHandler:^(NSError *error) {
                    [owner report:error kind:Message];
                }];
                break;
            }
        } @catch (NSException *exception) {
            // In particular, activation can change after the preflight check.
            // Do not let an SDK exception cross the C ABI.
            (void)exception;
            return 5;
        }
    }
    return 0;
}
