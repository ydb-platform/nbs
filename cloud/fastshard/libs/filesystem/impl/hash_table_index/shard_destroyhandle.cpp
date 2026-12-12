#include "shard_impl.h"

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

NFileStore::NProto::TDestroyHandleResponse
THashTableIndexShardImpl::DestroyHandle(
    NFileStore::NProto::TDestroyHandleRequest request)
{
    NFileStore::NProto::TDestroyHandleResponse response;
    if (!CheckReady(response)) {
        return response;
    }

    auto lc = MakeLoggingContext();
    lc.Handle = request.GetHandle();

    TWriteContext writeContext;
    TWriteContextGuard wcg(writeContext, *PageStore);

    {
        std::lock_guard g(Mutex);
        wcg.Init();

        TNodeHandlesSlot nodeHandles{};
        auto error =
            Handles.Delete(request.GetHandle(), writeContext, &nodeHandles);
        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] DestroyHandle::Handles.Delete error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            *response.MutableError() = std::move(error);
        } else if (nodeHandles.HandleCount == 0) {
            lc.NodeId = nodeHandles.NodeId;

            TNodeTableSlot slot{};
            ui64 slotNo = 0;
            NFileStore::NProto::TNodeAttr attr;
            auto error = Nodes.GetNodeForUpdate(
                nodeHandles.NodeId,
                writeContext,
                &slot,
                &slotNo,
                &attr);
            if (HasError(error)) {
                SILK_LOG(
                    LogLevel(error),
                    "[%s] DestroyHandle::Nodes.GetNodeForUpdate error=%s",
                    lc.Describe().c_str(),
                    FormatError(error).c_str());
                *response.MutableError() = std::move(error);
            } else if (slot.Links == 0) {
                error = DestroyNode(lc, nodeHandles.NodeId, writeContext);
                if (HasError(error)) {
                    SILK_LOG(
                        LogLevel(error),
                        "[%s] DestroyHandle::DestroyNode error=%s",
                        lc.Describe().c_str(),
                        FormatError(error).c_str());
                    *response.MutableError() = std::move(error);
                }
            }
        }

        if (!HasError(response.GetError())) {
            error = SuperBlock.UpdateCounters(
                writeContext,
                {.HandleCount = -1});
            if (HasError(error)) {
                SILK_LOG(
                    LogLevel(error),
                    "[%s] DestroyHandle::SuperBlock.UpdateCounters error=%s",
                    lc.Describe().c_str(),
                    FormatError(error).c_str());
                *response.MutableError() = std::move(error);
            }
        }

        if (HasError(response.GetError())) {
            SILK_LOG(
                LogLevel(response.GetError()),
                "[%s] DestroyHandle error=%s",
                lc.Describe().c_str(),
                FormatError(response.GetError()).c_str());
            wcg.Rollback();
            return response;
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
            "[%s] DestroyHandle::WriteLogRecord error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
        PageStore->RollbackPages(writeContext.Lsn, pages);
        return response;
    }

    SILK_DEBUG("[%s] DestroyHandle complete", lc.Describe().c_str());

    PageStore->CommitPages(writeContext.Lsn, pages);

    return response;
}

}   // namespace NCloud::NFastShard
