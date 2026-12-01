#pragma once

#include "critical_events_init.h"

#include <util/generic/scope.h>

// Initialize and reset critical evetns reporting for unit tests.
#define INIT_BLOCKSTORE_CRITICAL_EVENTS_REPORTING_FOR_TEST()                   \
    Y_DEFER                                                                    \
    {                                                                          \
        ::NCloud::NBlockStore::ResetCriticalEventsReporting();                 \
    };                                                                         \
    ::NCloud::NBlockStore::ResetCriticalEventsReporting();                     \
    ::NCloud::NBlockStore::InitProcessCriticalEventsReporting()
