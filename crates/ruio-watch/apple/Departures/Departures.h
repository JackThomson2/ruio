#include "../RuioWatch.h"

typedef struct Departures Departures;
Departures * _Nullable departures_open(void);
void departures_close(Departures * _Nonnull app);
RuioWatchRefreshJob * _Nullable departures_start(const Departures * _Nonnull app,
                                                 const char * _Nonnull path,
                                                 RuioWatchRefreshReply reply);
