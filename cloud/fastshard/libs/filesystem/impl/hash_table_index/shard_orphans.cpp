#include "shard_impl.h"

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

void THashTableIndexShardImpl::EnqueueOrphan(ui64 nodeId)
{
    {
        std::lock_guard g(OrphanMutex);
        OrphanNodeIds.push_back(nodeId);
    }

    CleanupWakeup.set();
}

bool THashTableIndexShardImpl::HasOrphans()
{
    std::lock_guard g(OrphanMutex);
    return !OrphanNodeIds.empty();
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
        writeContext.ExtractPageGroups(),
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
