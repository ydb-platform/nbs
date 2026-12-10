#pragma once

#include "storage_group.h"

#include <cloud/fastshard/libs/common/context.h>

#include <cloud/storage/core/libs/common/error.h>

#include <absl/container/btree_set.h>

#include <silk/fibers/event.h>
#include <silk/fibers/mutex.h>

#include <util/generic/intrlist.h>
#include <util/system/types.h>

#include <atomic>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

struct TInflightRequest: public TIntrusiveListItem<TInflightRequest>
{
    TFastShardContext Ctx;
    TLsnLink Link;

    explicit TInflightRequest(ui64 requestId)
        : Ctx(requestId)
    {}

    TInflightRequest(ui64 requestId, TLsnLink link)
        : Ctx(requestId)
        , Link(link)
    {}
};

class TInflightTracker
{
private:
    mutable silk::FiberMutex Lock;
    TIntrusiveList<TInflightRequest> Requests;
    absl::btree_set<ui64> ActivePrevLsns;

    std::atomic<ui32> InflightCount = 0;

    silk::FiberEvent Empty;
    bool Stopped = false;

public:
    NProto::TError Add(TInflightRequest& op);

    void Remove(TInflightRequest& op);

    ui32 GetInflightCount() const
    {
        return InflightCount.load(std::memory_order_relaxed);
    }

    // Lowest prev lsn of current inflight requests.
    ui64 GetLowestInflightPrevLsn() const;

    // Cancels the requests in flight, refuses new ones, waits for the rest.
    void Stop();
};

}   // namespace NCloud::NFastShard
