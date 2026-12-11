#include "shard_impl.h"

#include <cloud/fastshard/libs/fiber/event.h>

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr TDuration CleanupRetryPeriod = TDuration::Seconds(1);

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void THashTableIndexShardImpl::RunCleanup()
{
    CleanupStarted = true;

    for (;;) {
        CleanupWakeup.reset();

        if (CleanupStopRequested) {
            CleanupExited.set();
            return;
        }

        bool idle = false;
        auto error = CleanupStep(&idle);
        if (HasError(error)) {
            WaitFor(CleanupWakeup, CleanupRetryPeriod);
        } else if (idle) {
            CleanupWakeup.wait();
        }
    }
}

void THashTableIndexShardImpl::StopCleanup()
{
    CleanupStopRequested = true;
    CleanupWakeup.set();
}

NProto::TError THashTableIndexShardImpl::CleanupStep(bool* idle)
{
    if (HasError(CheckReady())) {
        *idle = true;
        return {};
    }

    if (OrphanScanPending) {
        return ScanOrphans();
    }

    ui64 nodeId = 0;

    with_lock (OrphanLock) {
        if (OrphanNodeIds.empty()) {
            *idle = true;
            return {};
        }

        nodeId = OrphanNodeIds.front();
    }

    bool done = false;
    auto error = CleanupOrphan(nodeId, &done);
    if (HasError(error)) {
        return error;
    }

    if (done) {
        with_lock (OrphanLock) {
            OrphanNodeIds.pop_front();
        }
    }

    return {};
}

}   // namespace NCloud::NFastShard
