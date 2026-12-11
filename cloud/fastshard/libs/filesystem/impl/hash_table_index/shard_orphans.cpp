#include "shard_impl.h"

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui64 OrphanScanSlotCount = 1024;

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void THashTableIndexShardImpl::EnqueueOrphan(ui64 nodeId)
{
    with_lock (OrphanLock) {
        OrphanNodeIds.push_back(nodeId);
    }

    CleanupWakeup.set();
}

bool THashTableIndexShardImpl::HasOrphans()
{
    if (OrphanScanPending) {
        return true;
    }

    with_lock (OrphanLock) {
        return !OrphanNodeIds.empty();
    }
}

NProto::TError THashTableIndexShardImpl::ScanOrphans()
{
    TVector<ui64> nodeIds;
    NProto::TError error;

    {
        std::lock_guard g(Mutex);
        error = Nodes.CollectOrphans(
            OrphanScanSlotNo,
            OrphanScanSlotCount,
            &nodeIds);
    }

    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[F=%s] ScanOrphans::Nodes.CollectOrphans firstSlotNo=%lu"
            " error=%s",
            FileSystemId.c_str(),
            OrphanScanSlotNo,
            FormatError(error).c_str());
        return error;
    }

    with_lock (OrphanLock) {
        for (const ui64 nodeId: nodeIds) {
            OrphanNodeIds.push_back(nodeId);
        }
    }

    OrphanScanSlotNo += OrphanScanSlotCount;

    if (OrphanScanSlotNo >= Nodes.GetSlotCount()) {
        OrphanScanPending = false;

        SILK_INFO("[F=%s] ScanOrphans complete", FileSystemId.c_str());
    }

    return {};
}

NProto::TError THashTableIndexShardImpl::CleanupOrphan(ui64 nodeId, bool* done)
{
    auto lc = MakeLoggingContext();
    lc.NodeId = nodeId;

    TWriteContext writeContext;
    TWriteContextGuard wcg(writeContext, *PageStore);

    {
        std::lock_guard g(Mutex);
        wcg.Init();

        auto error = DestroyNode(lc, nodeId, writeContext, done);
        if (error.GetCode() == E_FS_NOENT) {
            //
            // Already destroyed - the node was enqueued twice or the shard
            // was formatted.
            //

            wcg.Rollback();
            *done = true;
            return {};
        }

        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] CleanupOrphan::DestroyNode error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            wcg.Rollback();
            return error;
        }

        wcg.Link();
    }

    auto pages = CollectPages(writeContext);
    auto error = Storage->WriteLogRecord(
        std::move(writeContext.Headers),
        std::move(writeContext.PageGroups),
        writeContext.GetLink());
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] CleanupOrphan::WriteLogRecord error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        PageStore->RollbackPages(writeContext.Lsn, pages);
        return error;
    }

    SILK_DEBUG(
        "[%s] CleanupOrphan chunk complete, done=%d",
        lc.Describe().c_str(),
        static_cast<int>(*done));

    PageStore->CommitPages(writeContext.Lsn, pages);
    return {};
}

}   // namespace NCloud::NFastShard
