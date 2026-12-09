#ifndef RUIO_WATCH_H
#define RUIO_WATCH_H

#include <stddef.h>
#include <stdint.h>

typedef struct RuioWatchRefreshJob RuioWatchRefreshJob;

typedef struct {
    void * _Nonnull context;
    /* 0: snapshot, 1: cancelled, 2: UTF-8 error. Copy bytes before return. */
    void (* _Nonnull finish)(void * _Nonnull, int32_t, const uint8_t * _Nonnull, size_t);
} RuioWatchRefreshReply;

/* Takes ownership of the token. Safe from any thread, including finish. */
void ruio_watch_refresh_dispose(RuioWatchRefreshJob * _Nonnull);

#endif
