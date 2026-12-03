#pragma once

#include "storage_group.h"

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

/**
 * Returns a non-replicated storage group.
 *
 * @param config - See TStorageGroupConfig.
 * @param device - The device.
 * @param timer - Time source for the retry deadline checks. Production
 *                callers should pass the timer returned by CreateFiberTimer().
 * @return - The constructed group.
 */
IStorageGroupPtr CreateNonReplicatedStorageGroup(
    TStorageGroupConfig config,
    TStorageDevice device,
    ITimerPtr timer);

}   // namespace NCloud::NFastShard
