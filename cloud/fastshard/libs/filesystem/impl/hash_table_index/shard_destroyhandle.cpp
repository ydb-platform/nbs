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

    ui64 orphanNodeId = 0;

    {
        std::lock_guard g(Mutex);
        wcg.Init();

        TSessionTableSlot session;
        auto error = EnsureSession(
            lc,
            "DestroyHandle",
            request.GetHeaders(),
            writeContext,
            &session);
        if (HasError(error)) {
            *response.MutableError() = std::move(error);
            return response;
        }

        //
        // Same as in the tablet: a handle which does not exist or belongs to
        // another session is not an error, e.g. upon a retry of a request
        // whose response was lost. The handles of the previous generations of
        // the session are destroyed: nothing else cleans them up yet.
        //

        THandleSlot handle{};
        error = Handles.GetForUpdate(
            request.GetHandle(),
            writeContext,
            &handle);
        const bool invalidHandle = error.GetCode() == E_FS_BADHANDLE
            || (!HasError(error) && handle.SessionKey != session.SessionKey);
        if (invalidHandle) {
            SILK_DEBUG(
                "[%s] DestroyHandle invalid handle: %s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            *response.MutableError() = MakeError(S_FALSE, "Invalid handle");
            return response;
        }

        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] DestroyHandle::Handles.GetForUpdate error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            *response.MutableError() = std::move(error);
            return response;
        }

        TNodeHandlesSlot nodeHandles{};
        i64 lockCount = 0;

        error = Handles.Delete(
            request.GetHandle(),
            writeContext,
            &nodeHandles);

        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] DestroyHandle::Handles.Delete error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            *response.MutableError() = std::move(error);
        } else {
            error = Locks.ReleaseHandleLocks(
                nodeHandles.NodeId,
                request.GetHandle(),
                writeContext,
                &lockCount);
            if (HasError(error)) {
                SILK_LOG(
                    LogLevel(error),
                    "[%s] DestroyHandle::Locks.ReleaseHandleLocks error=%s",
                    lc.Describe().c_str(),
                    FormatError(error).c_str());
                *response.MutableError() = std::move(error);
            }
        }

        if (!HasError(response.GetError()) && nodeHandles.HandleCount == 0) {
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
                bool done = false;
                error =
                    DestroyNode(lc, nodeHandles.NodeId, writeContext, &done);
                if (HasError(error)) {
                    SILK_LOG(
                        LogLevel(error),
                        "[%s] DestroyHandle::DestroyNode error=%s",
                        lc.Describe().c_str(),
                        FormatError(error).c_str());
                    *response.MutableError() = std::move(error);
                } else if (!done) {
                    orphanNodeId = nodeHandles.NodeId;
                }
            }
        }

        if (!HasError(response.GetError())) {
            error = SuperBlock.UpdateCounters(
                writeContext,
                {.HandleCount = -1, .LockCount = lockCount});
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
            "[%s] DestroyHandle::WriteLogRecord error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
        PageStore->RollbackPages(writeContext.Lsn, pages);
        CompleteDeallocations(writeContext);
        return response;
    }

    SILK_DEBUG("[%s] DestroyHandle complete", lc.Describe().c_str());

    PageStore->CommitPages(writeContext.Lsn, pages);
    CompleteDeallocations(writeContext);

    if (orphanNodeId) {
        EnqueueNodeForCleanup(orphanNodeId);
    }

    return response;
}

}   // namespace NCloud::NFastShard
