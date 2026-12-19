#pragma once

#include <cloud/fastshard/libs/storage_group/storage_group.h>

#include <util/datetime/base.h>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

/**
 * Mean latency of a storage request: Base + PerBlock * the number of the
 * blocks (pages) in the request.
 */
struct TLatencyModel
{
    TDuration Base;
    TDuration PerBlock;
};

/**
 * Returns a storage group that does no IO: each request waits for a delay
 * and succeeds. Reads return zero-filled pages. The delays are lognormal,
 * with the mean given by the latency model of the request kind and the
 * standard deviation of 10% of the mean. Init waits like an empty read,
 * TearDown waits like an empty write. Must be used from a fiber - the delays
 * are implemented via fiber sleeps.
 *
 * @param readLatency - Latency model of ReadPages.
 * @param writeLatency - Latency model of WriteLogRecord.
 * @param pageSize - Size of the pages in a ReadPages response.
 * @return - The constructed group.
 */
NCloud::NFastShard::IStorageGroupPtr CreateNullStorageGroup(
    TLatencyModel readLatency,
    TLatencyModel writeLatency,
    ui32 pageSize);

}   // namespace NCloud::NFastShard
