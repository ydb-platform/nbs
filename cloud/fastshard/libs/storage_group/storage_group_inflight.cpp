#include "storage_group_inflight.h"

#include <mutex>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

NProto::TError TInflightTracker::Add(TInflightRequest& op)
{
    std::lock_guard guard(Lock);
    if (Stopped) {
        return MakeError(E_REJECTED, "storage group is shutting down");
    }

    ++InflightCount;
    Requests.PushBack(&op);

    if (op.Link.PrevLsn) {
        ActivePrevLsns.insert(op.Link.PrevLsn);
    }

    return {};
}

void TInflightTracker::Remove(TInflightRequest& op)
{
    std::lock_guard guard(Lock);
    if (op.Link.PrevLsn) {
        ActivePrevLsns.erase(op.Link.PrevLsn);
    }

    op.Unlink();
    if (--InflightCount == 0 && Stopped) {
        Empty.set();
    }
}

ui64 TInflightTracker::GetLowestInflightPrevLsn() const
{
    std::lock_guard guard(Lock);
    if (ActivePrevLsns.empty()) {
        return 0;
    }

    return *ActivePrevLsns.begin();
}

void TInflightTracker::Stop()
{
    {
        std::lock_guard guard(Lock);

        Stopped = true;
        for (auto& op: Requests) {
            op.Ctx.Cancel.set();
        }
        if (InflightCount == 0) {
            Empty.set();
        }
    }

    Empty.wait();
}

}   // namespace NCloud::NFastShard
