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

    ui64 nodeId = 0;

    {
        std::lock_guard g(CleanupMutex);
        if (CleanupNodeIds.empty()) {
            *idle = true;
            return {};
        }

        nodeId = CleanupNodeIds.front();
    }

    bool done = false;
    auto error = CleanupNode(nodeId, &done);
    if (HasError(error)) {
        return error;
    }

    if (done) {
        std::lock_guard g(CleanupMutex);
        CleanupNodeIds.pop_front();
    }

    return {};
}

void THashTableIndexShardImpl::EnqueueNodeForCleanup(ui64 nodeId)
{
    {
        std::lock_guard g(CleanupMutex);
        CleanupNodeIds.push_back(nodeId);
    }

    CleanupWakeup.set();
}

bool THashTableIndexShardImpl::HasNodesForCleanup()
{
    std::lock_guard g(CleanupMutex);
    return !CleanupNodeIds.empty();
}

NProto::TError THashTableIndexShardImpl::CleanupNode(ui64 nodeId, bool* done)
{
    auto lc = MakeLoggingContext();
    lc.NodeId = nodeId;

    TWriteContext writeContext;
    TWriteContextGuard wcg(writeContext, *PageStore);

    {
        std::lock_guard g(Mutex);
        wcg.Init();

        TNodeTableSlot slot{};
        ui64 slotNo = 0;
        auto error =
            Nodes.GetNodeForRelease(nodeId, writeContext, &slot, &slotNo);
        if (!HasError(error)) {
            if (HasNodeFlag(slot.Flags, NodeFlagOrphan)) {
                error = DestroyNode(lc, nodeId, writeContext, done);
            } else if (HasUnreleasedData(slot)) {
                error = TruncateNode(lc, nodeId, writeContext, done);
            } else {
                error = MakeError(E_FS_NOENT);
            }
        }

        if (error.GetCode() == E_FS_NOENT) {
            //
            // Nothing to release - the node was enqueued twice or the shard
            // was formatted.
            //

            wcg.Rollback();
            *done = true;
            return {};
        }

        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] CleanupNode error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            wcg.Rollback();
            return error;
        }

        PageAllocator.AddPendingDeallocations(writeContext);
        wcg.Link();
    }

    auto pages = CollectPages(writeContext);
    auto error = Storage->WriteLogRecord(
        std::move(writeContext.Headers),
        writeContext.ExtractPageGroups(),
        writeContext.GetLink());
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] CleanupNode::WriteLogRecord error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        PageStore->RollbackPages(writeContext.Lsn, pages);
        CompleteDeallocations(writeContext);
        return error;
    }

    SILK_DEBUG(
        "[%s] CleanupNode chunk complete, done=%d",
        lc.Describe().c_str(),
        static_cast<int>(*done));

    PageStore->CommitPages(writeContext.Lsn, pages);
    CompleteDeallocations(writeContext);
    return {};
}

}   // namespace NCloud::NFastShard
