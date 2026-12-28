#include "fs_impl.h"

#include "fs_impl_data.h"
#include "fuse.h"

#include <cloud/filestore/libs/diagnostics/critical_events.h>
#include <cloud/filestore/libs/diagnostics/profile_log.h>
#include <cloud/filestore/libs/diagnostics/profile_log_events.h>
#include <cloud/filestore/libs/vfs/fsync_queue.h>

#include <cloud/storage/core/libs/common/aligned_buffer.h>

#include <library/cpp/threading/future/subscription/wait_all.h>

#include <fcntl.h>

namespace NCloud::NFileStore::NFuse {

using namespace NCloud::NFileStore::NVFS;
using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

bool IsAligned(ui64 size, ui32 block)
{
    return AlignUp<ui64>(size, block) == size;
}

ui32 GetWriteSyncFlags(int flags)
{
    return flags & (O_SYNC | O_DSYNC);
}

bool IsGuestWriteBack(const fuse_file_info* fi)
{
    return fi->writepage != 0;
}

bool IsDirectIo(const fuse_file_info* fi)
{
    return (fi->flags & O_DIRECT) != 0;
}

void InitNodeInfo(
    NProto::TProfileLogRequestInfo& profileLogRequest,
    bool dataOnly,
    TNodeId nodeId,
    THandle handle)
{
    auto* nodeInfo = profileLogRequest.MutableNodeInfo();
    nodeInfo->SetMode(dataOnly);
    nodeInfo->SetNodeId(ToUnderlying(nodeId));
    nodeInfo->SetHandle(ToUnderlying(handle));
}

bool IsReadOnlyAccessMode(ui32 flags)
{
    return !HasFlag(flags, NProto::TCreateHandleRequest::E_WRITE);
}

bool IsAsyncCreateHandleEligible(
    const TFileSystemConfig& config,
    ui32 flags)
{
    if (!IsAsyncCreateEnabled(config) || !IsReadOnlyAccessMode(flags)) {
        return false;
    }

    constexpr ui32 unsupportedFlags =
        ProtoFlag(NProto::TCreateHandleRequest::E_CREATE) |
        ProtoFlag(NProto::TCreateHandleRequest::E_APPEND) |
        ProtoFlag(NProto::TCreateHandleRequest::E_TRUNCATE);

    return (flags & unsupportedFlags) == 0;
}

fuse_file_info MakeFuseFileInfo(
    const NProto::TCreateHandleResponse& response,
    const TFileSystemConfig& config)
{
    fuse_file_info fi = {};
    fi.fh = response.GetHandle();
    if (config.GetGuestPageCacheDisabled()) {
        fi.direct_io = 1;
    }
    if (response.GetGuestKeepCache() && config.GetGuestKeepCacheAllowed()) {
        fi.keep_cache = 1;
    }

    return fi;
}

// Waits for both futures. Returns the error from the first future if it
// failed, otherwise the result of the second one.
TFuture<NProto::TError> WaitAllAndPreferFirstError(
    const TFuture<NProto::TError>& first,
    const TFuture<NProto::TError>& second)
{
    return NWait::WaitAll(first, second)
        .Apply(
            [=](const auto&)
            {
                const auto& firstError = first.GetValue();
                return HasError(firstError) ? firstError : second.GetValue();
            });
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

std::shared_ptr<NProto::TConfirmCreateHandleRequest>
TFileSystem::CreateConfirmCreateHandleRequest(
    ui64 nodeId,
    ui64 handle,
    ui32 flags,
    ui64 originalRequestId)
{
    // Headers and FileSystemId are filled in by the session
    auto request = std::make_shared<NProto::TConfirmCreateHandleRequest>();
    request->SetNodeId(nodeId);
    request->SetHandle(handle);
    request->SetFlags(flags);
    request->SetOriginalRequestId(originalRequestId);
    return request;
}

void TFileSystem::ConfirmCreateHandleAndReplyOpen(
    TCallContextPtr callContext,
    fuse_req_t req,
    const NProto::TCreateHandleRequest& createRequest,
    ui64 nodeId,
    ui64 handle,
    fuse_file_info fi)
{
    const auto originalRequestId = createRequest.GetHeaders().GetRequestId()
        ? createRequest.GetHeaders().GetRequestId()
        : callContext->RequestId;
    auto confirmRequest = CreateConfirmCreateHandleRequest(
        nodeId,
        handle,
        createRequest.GetFlags(),
        originalRequestId);

    Session->ConfirmCreateHandle(callContext, std::move(confirmRequest))
        .Subscribe(
            [=, ptr = weak_from_this()](const auto& future) mutable
            {
                auto self = ptr.lock();
                if (!self) {
                    return;
                }

                const auto& confirmResponse = future.GetValue();
                const auto& error = confirmResponse.GetError();
                if (!HasError(error)) {
                    self->ReplyOpen(*callContext, MakeError(S_OK), req, &fi);
                    return;
                }

                ReportConfirmCreateHandleFailed(
                    TStringBuilder()
                    << "ConfirmCreateHandle failed, filesystem: "
                    << self->Config->GetFileSystemId()
                    << " error: " << FormatError(error));

                self->CleanupFailedCreateHandle(
                    callContext,
                    req,
                    nodeId,
                    handle,
                    error);
            });
}

void TFileSystem::CleanupFailedCreateHandle(
    TCallContextPtr callContext,
    fuse_req_t req,
    ui64 nodeId,
    ui64 handle,
    NProto::TError confirmError)
{
    auto destroyRequest = StartRequest<NProto::TDestroyHandleRequest>(nodeId);
    destroyRequest->SetHandle(handle);

    Session->DestroyHandle(callContext, std::move(destroyRequest))
        .Subscribe(
            [=, ptr = weak_from_this()](const auto& future) mutable
            {
                auto self = ptr.lock();
                if (!self) {
                    return;
                }

                const auto& destroyResponse = future.GetValue();
                const auto& destroyError = destroyResponse.GetError();
                if (HasError(destroyError)) {
                    ReportAsyncCreateHandleCleanupFailed(
                        TStringBuilder()
                        << "DestroyHandle after failed ConfirmCreateHandle "
                        << "failed, filesystem: "
                        << self->Config->GetFileSystemId()
                        << " error: " << FormatError(destroyError));
                }

                self->CheckNodeError(*callContext, req, confirmError);
            });
}

////////////////////////////////////////////////////////////////////////////////
// zero-copy iovec helpers

NProto::TError FillReadDataIovecs(
    const struct iovec* iov,
    int count,
    ui64 length,
    google::protobuf::RepeatedPtrField<NProto::TIovec>* iovecs)
{
    iovecs->Reserve(count);

    ui64 remainingSize = length;
    for (int index = 0; index < count; index++) {
        if (remainingSize == 0) {
            break;
        }
        const auto dataSize = std::min<ui64>(remainingSize, iov[index].iov_len);
        auto* iovec = iovecs->Add();
        iovec->SetBase(reinterpret_cast<ui64>(iov[index].iov_base));
        iovec->SetLength(dataSize);
        remainingSize -= dataSize;
    }

    if (remainingSize != 0) {
        return MakeError(
            E_FS_INVAL,
            "request length exceeds fuse buffer space");
    }

    return {};
}

NProto::TError FillReadDataIovecs(
    fuse_req_t req,
    ui64 length,
    google::protobuf::RepeatedPtrField<NProto::TIovec>* iovecs)
{
    struct iovec* iov = nullptr;
    int count = 0;
    int ret = fuse_out_buf(req, &iov, &count);
    if (ret == -1 || count <= 1) {
        return MakeError(
            E_FS_INVAL,
            TStringBuilder() << "Invalid fuse out buffers, ret=" << ret
                             << ", count=" << count);
    }

    // skip the first fuse out iovec where the headers are kept, the rest of the
    // iovecs contain pointers to data buffers
    return FillReadDataIovecs(iov + 1, count - 1, length, iovecs);
}

void FillWriteDataIovecs(
    const fuse_bufvec* bufv,
    google::protobuf::RepeatedPtrField<NProto::TIovec>* iovecs)
{
    iovecs->Reserve(bufv->count);
    for (size_t index = 0; index < bufv->count; ++index) {
        const auto* srcFuseBuf = &bufv->buf[index];
        if (srcFuseBuf->size == 0) {
            continue;
        }

        auto* iovec = iovecs->Add();
        iovec->SetBase(reinterpret_cast<ui64>(srcFuseBuf->mem));
        iovec->SetLength(srcFuseBuf->size);
    }
}

////////////////////////////////////////////////////////////////////////////////
// read & write files

void TFileSystem::Create(
    TCallContextPtr callContext,
    fuse_req_t req,
    fuse_ino_t parent,
    TString name,
    mode_t mode,
    fuse_file_info* fi)
{
    const auto [flags, unsupported] = SystemFlagsToHandle(fi->flags);
    STORAGE_DEBUG("Create #" << parent
        << " " << name.Quote()
        << " flags: " << HandleFlagsToString(flags)
        << " unsupported flags: " << unsupported
        << " mode: " << mode);

    if (!ValidateNodeId(*callContext, req, parent)) {
        return;
    }

    auto request = StartRequest<NProto::TCreateHandleRequest>(parent);
    request->SetName(std::move(name));
    request->SetMode(mode & ~(S_IFMT));
    // Kernel read requests can occur even on write-only files when write-back
    // caching is enabled (read-modify-write non page aligned range). Open
    // files with read/write access to support this.
    const auto overrideRead =
        Config->GetGuestWriteBackCacheEnabled()
            ? ProtoFlag(NProto::TCreateHandleRequest::E_READ)
            : 0;
    request->SetFlags(flags | overrideRead);
    if (HasFlag(flags, NProto::TCreateHandleRequest::E_CREATE)) {
        SetUserNGroup(*request, fuse_req_ctx(req));
    }

    const auto reqId = callContext->RequestId;
    FSyncQueue->Enqueue(reqId, TNodeId {parent});

    const ui64 version = GlobalCacheVersion.load(std::memory_order_acquire);

    // TFileSystem::Create is called only when the file doesn't exist.
    // The guarantee is tied to the Linux FUSE/virtio-fs path, a low-level FUSE
    // create callback is invoked only for an atomic create-and-open operation.
    //
    // Therefore, we do not need to execute CreateHandle through WriteBackCache
    // the same way as in TFileSystem::Open
    //
    Session->CreateHandle(callContext, std::move(request))
        .Subscribe([=, ptr = weak_from_this()] (const auto& future) {
            auto self = ptr.lock();
            if (!self) {
                return;
            }

            const auto& response = future.GetValue();
            const auto& error = response.GetError();
            self->FSyncQueue->Dequeue(reqId, error, TNodeId {parent});

            if (CheckResponse(self, *callContext, req, response)) {
                if (self->WriteBackCache) {
                    const ui64 nodeId = response.GetNodeAttr().GetId();
                    const auto maxWrittenOffset =
                        self->WriteBackCache.GetMaxWrittenOffset(nodeId);

                    if (maxWrittenOffset != 0) {
                        ReportWriteBackCacheImpossibleState(Sprintf(
                            "WriteBackCache::GetMaxWrittenOffset(%lu) returned "
                            "%lu after TFileSystem::Create",
                            nodeId,
                            maxWrittenOffset));
                    }
                }

                self->InvalidateCachedNodeAttrs(parent);
                const bool cacheable =
                    self->InvalidateCachedNodeAttrsUponOwnChange(
                        response.GetNodeAttr().GetId(),
                        version);
                self->ReplyCreateWithCache(
                    *callContext,
                    error,
                    req,
                    response.GetHandle(),
                    response.GetNodeAttr(),
                    cacheable,
                    HasFlag(
                        flags,
                        NProto::TCreateHandleRequest::E_CREATE));
            }
        });
}

void TFileSystem::Open(
    TCallContextPtr callContext,
    fuse_req_t req,
    fuse_ino_t ino,
    fuse_file_info* fi)
{
    const auto [flags, unsupported] = SystemFlagsToHandle(fi->flags);
    STORAGE_DEBUG("Open #" << ino
        << " flags: " << HandleFlagsToString(flags)
        << " unsupported flags: " << unsupported);

    if (!ValidateNodeId(*callContext, req, ino)) {
        return;
    }

    auto request = StartRequest<NProto::TCreateHandleRequest>(ino);
    // Kernel read requests can occur even on write-only files when write-back
    // caching is enabled (read-modify-write non page aligned range). Open
    // files with read/write access to support this.
    const auto overrideRead =
        Config->GetGuestWriteBackCacheEnabled()
            ? ProtoFlag(NProto::TCreateHandleRequest::E_READ)
            : 0;
    request->SetFlags(flags | overrideRead);

    const bool asyncCreateHandle =
        HandleOpsQueue &&
        IsAsyncCreateHandleEligible(*Config, request->GetFlags());
    if (asyncCreateHandle) {
        request->SetAllowAsyncCreateHandle(true);
    }
    auto requestForQueue = request;

    auto callback = [=, ptr = weak_from_this()](const auto& future)
    {
        const auto& response = future.GetValue();
        auto self = ptr.lock();
        if (self &&
            self->CheckNodeError(*callContext, req, response.GetError()))
        {
            const auto& response = future.GetValue();

            if (HasFlag(flags, NProto::TCreateHandleRequest::E_TRUNCATE)) {
                self->InvalidateCachedNodeAttrs(ino);
            }

            if (response.GetHandleCreatedAsync()) {
                if (!asyncCreateHandle) {
                    ReportUnexpectedAsyncCreateHandleResponse(
                        TStringBuilder()
                        << "CreateHandle returned an unpersisted handle "
                        << "without client-side async create support: "
                        << "filesystem " << self->Config->GetFileSystemId()
                        << " #" << ino << " @" << response.GetHandle());

                    auto fi = MakeFuseFileInfo(response, *self->Config);
                    self->ConfirmCreateHandleAndReplyOpen(
                        callContext,
                        req,
                        *requestForQueue,
                        ino,
                        response.GetHandle(),
                        fi);
                    return;
                }

                self->ProcessAsyncCreateHandleResponse(
                    callContext,
                    req,
                    ino,
                    *requestForQueue,
                    response);
                return;
            }

            auto fi = MakeFuseFileInfo(response, *self->Config);
            self->ReplyOpen(*callContext, response.GetError(), req, &fi);
        }
    };

    if (WriteBackCache) {
        WriteBackCache.CreateHandle(callContext, std::move(request))
            .Subscribe(std::move(callback));
    } else {
        Session->CreateHandle(callContext, std::move(request))
            .Subscribe(std::move(callback));
    }
}

// CreateHandle has completed, but the async response indicates that the
// returned handle is not durable yet. The original request is needed to
// recreate the handle during confirmation if the server did not persist it.
// Save it together with the allocated handle before returning the handle to
// FUSE.
void TFileSystem::ProcessAsyncCreateHandleResponse(
    TCallContextPtr callContext,
    fuse_req_t req,
    fuse_ino_t ino,
    const NProto::TCreateHandleRequest& originalRequest,
    const NProto::TCreateHandleResponse& asyncResponse)
{
    // TODO(#6714): handle GuestKeepCache correctly for async CreateHandle
    const auto originalRequestId = originalRequest.GetHeaders().GetRequestId()
        ? originalRequest.GetHeaders().GetRequestId()
        : callContext->RequestId;
    auto fi = MakeFuseFileInfo(asyncResponse, *Config);

    THandleOpsQueue::EResult result;
    with_lock (HandleOpsQueueLock) {
        result = HandleOpsQueue->AddCreateRequest(
            ino,
            asyncResponse.GetHandle(),
            originalRequest.GetFlags(),
            originalRequestId);
    }

    if (result == THandleOpsQueue::EResult::Ok) {
        STORAGE_DEBUG(
            "Create handle request added to queue #"
            << ino << " @" << asyncResponse.GetHandle());
        ReplyOpen(*callContext, MakeError(S_OK), req, &fi);
        return;
    }

    if (result == THandleOpsQueue::EResult::SerializationError) {
        TStringBuilder msg;
        msg << "Unable to add CreateHandleRequest to "
            << "HandleOpsQueue #" << ino << " @"
            << asyncResponse.GetHandle()
            << ". Serialization failed";
        ReportHandleOpsQueueProcessError(msg);

        auto destroyRequest = StartRequest<NProto::TDestroyHandleRequest>(ino);
        destroyRequest->SetHandle(asyncResponse.GetHandle());
        Session->DestroyHandle(callContext, std::move(destroyRequest));
        ReplyError(*callContext, MakeError(E_FAIL, msg), req, EIO);
        return;
    }

    // result == THandleOpsQueue::EResult::QueueOverflow
    STORAGE_DEBUG(
        "HandleOpsQueue overflow, synchronously "
        "confirming create handle #"
        << ino << " @" << asyncResponse.GetHandle());

    ConfirmCreateHandleAndReplyOpen(
        std::move(callContext),
        req,
        originalRequest,
        ino,
        asyncResponse.GetHandle(),
        fi);
}

bool TFileSystem::ProcessAsyncRelease(
    TCallContextPtr callContext,
    fuse_req_t req,
    fuse_ino_t ino,
    ui64 fh,
    const NCloud::NProto::TError& writeBackCacheError)
{
    with_lock (HandleOpsQueueLock) {
        const auto res = HandleOpsQueue->AddDestroyRequest(ino, fh);
        if (res == THandleOpsQueue::EResult::QueueOverflow) {
            STORAGE_DEBUG(
                "HandleOpsQueue overflow, can't add destroy handle request to "
                "queue #"
                << ino << " @" << fh);
            return false;
        }
        if (res == THandleOpsQueue::EResult::SerializationError) {
            TStringBuilder msg;
            msg << "Unable to add DestroyHandleRequest to HandleOpsQueue #"
                << ino << " @" << fh << ". Serialization failed";

            ReportHandleOpsQueueProcessError(msg);

            ReplyError(*callContext, MakeError(E_FAIL, msg), req, 0);
            return true;
        }
    }

    STORAGE_DEBUG(
        "Destroy handle request added to queue #" << ino << " @" << fh);

    if (CheckError(*callContext, req, writeBackCacheError)) {
        ReplyError(*callContext, {}, req, 0);
    }
    return true;
}

void TFileSystem::ReleaseImpl(
    TCallContextPtr callContext,
    fuse_req_t req,
    fuse_ino_t ino,
    ui64 handle,
    bool processAsynchronously,
    const NCloud::NProto::TError& writeBackCacheError)
{
    // If WriteBackCache was used, Release() previously asked it to flush the
    // data related to this handle and release the references to it. It could
    // return an error if data has been lost due to flush failure.
    //
    // We should propagate writeBackCacheError to the caller:
    // - DestroyHandle fails -> return DestroyHandle error;
    // - DestroyHandle succeeds -> return writeBackCacheError

    if (processAsynchronously) {
        if (!ProcessAsyncRelease(
                callContext,
                req,
                ino,
                handle,
                writeBackCacheError))
        {
            with_lock (DelayedReleaseQueueLock) {
                DelayedReleaseQueue.push(TReleaseRequest(
                    callContext,
                    req,
                    ino,
                    handle,
                    writeBackCacheError));
            }
        }
        return;
    }

    auto request = StartRequest<NProto::TDestroyHandleRequest>(ino);
    request->SetHandle(handle);
    Session->DestroyHandle(callContext, std::move(request))
        .Subscribe(
            [=,
             writeBackCacheError = writeBackCacheError,
             ptr = weak_from_this()](const auto& future)
            {
                auto self = ptr.lock();
                if (!self) {
                    return;
                }

                const auto& response = future.GetValue();
                if (CheckResponse(self, *callContext, req, response) &&
                    self->CheckError(*callContext, req, writeBackCacheError))
                {
                    self->ReplyError(*callContext, {}, req, 0);
                }
            });
}

void TFileSystem::Release(
    TCallContextPtr callContext,
    fuse_req_t req,
    fuse_ino_t ino,
    fuse_file_info* fi)
{
    auto handle = fi->fh;
    const auto [flags, _] = SystemFlagsToHandle(fi->flags);
    const bool readOnly = IsReadOnlyAccessMode(flags);
    const bool processAsynchronously =
        HandleOpsQueue &&
        (Config->GetAsyncDestroyHandleEnabled() ||
         (Config->GetAsyncDestroyReadOnlyHandleEnabled() && readOnly));

    STORAGE_DEBUG("Release #" << ino << " @" << handle);

    if (!ValidateNodeId(*callContext, req, ino)) {
        return;
    }

    if (WriteBackCache) {
        // ReleaseHandle ensures that the handle is no longer in use by
        // WriteBackCache (regardless of its result). It may return an error if
        // data has been lost due to flush failure - this error should be
        // propagated to the caller
        WriteBackCache.ReleaseHandle(ino, handle)
            .Subscribe(
                [=, ptr = weak_from_this()](const auto& future)
                {
                    if (auto self = ptr.lock()) {
                        const NProto::TError& error = future.GetValue();
                        self->ReleaseImpl(
                            callContext,
                            req,
                            ino,
                            handle,
                            processAsynchronously,
                            error);
                    }
                });
        return;
    }

    ReleaseImpl(
        std::move(callContext),
        req,
        ino,
        handle,
        processAsynchronously,
        {});
}

void TFileSystem::Read(
    TCallContextPtr callContext,
    fuse_req_t req,
    fuse_ino_t ino,
    size_t size,
    off_t offset,
    fuse_file_info* fi)
{
    STORAGE_DEBUG("Read #" << ino << " @" << fi->fh
        << " offset:" << offset
        << " size:" << size);

    if (size > Config->GetMaxBufferSize()) {
        ReplyError(
            *callContext,
            MakeError(
                E_FS_INVAL,
                TStringBuilder() << "Read size " << size
                    << " is greater than max buffer size " << Config->GetMaxBufferSize()),
            req,
            EINVAL);
        return;
    }

    if (!ValidateNodeId(*callContext, req, ino)) {
        return;
    }

    callContext->Unaligned = !IsAligned(offset, Config->GetBlockSize())
        || !IsAligned(size, Config->GetBlockSize());

    auto request = StartRequest<NProto::TReadDataRequest>(ino);
    request->SetHandle(fi->fh);
    request->SetOffset(offset);
    request->SetLength(size);
    request->SetBypassCache(IsDirectIo(fi));

    // Build iovecs for both local and Kikimr services - the data is read
    // directly into the fuse output buffers (shared memory).
    if (Config->GetZeroCopyReadEnabled()) {
        auto error =
            FillReadDataIovecs(req, request->GetLength(), request->MutableIovecs());
        if (HasError(error)) {
            STORAGE_ERROR("Read zero-copy setup failed: " << error.GetMessage());
            ReplyError(*callContext, error, req, EINVAL);
            return;
        }
    }

    auto callback = [=, ptr = weak_from_this()](const auto& future)
    {
        auto self = ptr.lock();
        if (!self) {
            return;
        }

        const auto& response = future.GetValue();
        if (CheckResponse(self, *callContext, req, response)) {
            // Depending on the configuration of the filestore, data may still
            // be returned as a Buffer even when I/O vectors are provided in the
            // request.
            const auto& buffer = response.GetBuffer();
            if (buffer.empty()) {
                self->ReplyBuf(
                    *callContext,
                    response.GetError(),
                    req,
                    nullptr,
                    response.GetLength());
            } else {
                ui32 bufferOffset = response.GetBufferOffset();
                self->ReplyBuf(
                    *callContext,
                    response.GetError(),
                    req,
                    buffer.data() + bufferOffset,
                    buffer.size() - bufferOffset);
            }
        }
    };

    auto future =
        WriteBackCache
            ? WriteBackCache.ReadData(
                  std::move(callContext),
                  std::move(request))
            : Session->ReadData(std::move(callContext), std::move(request));

    future.Subscribe(std::move(callback));
}

void TFileSystem::Write(
    TCallContextPtr callContext,
    fuse_req_t req,
    fuse_ino_t ino,
    TStringBuf buffer,
    off_t offset,
    fuse_file_info* fi)
{
    STORAGE_DEBUG("Write #" << ino << " @" << fi->fh
        << " offset:" << offset
        << " size:" << buffer.size());

    if (!ValidateNodeId(*callContext, req, ino)) {
        return;
    }

    callContext->Unaligned = !IsAligned(offset, Config->GetBlockSize())
        || !IsAligned(buffer.size(), Config->GetBlockSize());

    auto align = Config->GetDirectIoEnabled() ? Config->GetDirectIoAlign() : 0;
    TAlignedBuffer alignedBuffer(buffer.size(), align);
    memcpy(
        (void*)(alignedBuffer.Begin()),
        (void*)buffer.data(),
        buffer.size());

    auto request = StartRequest<NProto::TWriteDataRequest>(ino);
    request->SetHandle(fi->fh);
    request->SetOffset(offset);
    request->SetBufferOffset(alignedBuffer.AlignedDataOffset());
    request->SetBuffer(alignedBuffer.TakeBuffer());
    request->SetFlags(GetWriteSyncFlags(fi->flags));
    request->SetBypassCache(IsGuestWriteBack(fi) || IsDirectIo(fi));

    DoWrite(callContext, req, ino, std::move(request), buffer.size(), fi);
}

void TFileSystem::DoWrite(
    TCallContextPtr callContext,
    fuse_req_t req,
    fuse_ino_t ino,
    std::shared_ptr<NProto::TWriteDataRequest> request,
    ui64 size,
    fuse_file_info* fi)
{
    const auto handle = fi->fh;
    const auto reqId = callContext->RequestId;

    auto writeFuture = WriteBackCache
        ? WriteBackCache.WriteData(callContext, std::move(request))
        : Session->WriteData(callContext, std::move(request));

    // FSyncQueue::Enqueue must be called before Subscribe because the callback
    // may run immediately, and Dequeue requires the request to be in the queue.
    //
    // Optimization: only the writes that are still in flight are registered in
    // FSyncQueue. If the write has already completed, there is nothing for an
    // fsync to wait for, so registering it would only add an unnecessary
    // Enqueue/Dequeue pair. Each of these calls locks and unlocks a queue shard
    // and updates the map under the lock, which may be pricey on the hot path.
    //
    // There is a race by design: an fsync request may be executed from another
    // thread after the write is issued but before it is enqueued. Such an fsync
    // does not wait for the write. This is fine because an fsync only has to
    // cover the writes completed before it was issued, and this write has not
    // been replied to yet - the reply is sent from the callback below. Calling
    // Enqueue before issuing the write would not eliminate the race, as the
    // fsync could still be executed before Enqueue.
    const bool enqueued = !writeFuture.IsReady();
    if (enqueued) {
        // writeFuture may be ready at this point. This race is harmless:
        // Subscribe will run the callback immediately, and it will dequeue the
        // request.
        FSyncQueue->Enqueue(reqId, TNodeId{ino}, THandle{handle});
    }

    auto callback = [=, ptr = weak_from_this()](const auto& future)
    {
        auto self = ptr.lock();
        if (!self) {
            return;
        }

        const auto& response = future.GetValue();
        const auto& error = response.GetError();

        if (enqueued) {
            self->FSyncQueue
                ->Dequeue(reqId, error, TNodeId{ino}, THandle{handle});
        }

        if (self->CheckResponse(self, *callContext, req, response)) {
            //
            // Disallow result caching for all concurrently running operations
            // that read node attributes.
            //

            self->InvalidateCachedNodeAttrs(ino);
            self->ReplyWrite(*callContext, error, req, size);
        }
    };

    writeFuture.Subscribe(std::move(callback));
}

void TFileSystem::WriteBuf(
    TCallContextPtr callContext,
    fuse_req_t req,
    fuse_ino_t ino,
    fuse_bufvec* bufv,
    off_t offset,
    fuse_file_info* fi)
{
    if (!ValidateNodeId(*callContext, req, ino)) {
        return;
    }

    size_t size = fuse_buf_size(bufv);
    STORAGE_DEBUG("WriteBuf #" << ino << " @" << fi->fh
        << " offset:" << offset
        << " size:" << size);

    auto align = Config->GetDirectIoEnabled() ? Config->GetDirectIoAlign() : 0;
    callContext->Unaligned = !IsAligned(offset, Config->GetBlockSize())
        || !IsAligned(size, Config->GetBlockSize());
    auto request = StartRequest<NProto::TWriteDataRequest>(ino);

    const bool isZeroCopyWrite = Config->GetZeroCopyWriteEnabled();
    if (!isZeroCopyWrite) {
        TAlignedBuffer alignedBuffer(size, align);

        fuse_bufvec dst = FUSE_BUFVEC_INIT(size);
        dst.buf[0].mem = (void*)(alignedBuffer.Begin());

        ssize_t res = fuse_buf_copy(
            &dst,
            bufv
#if !defined(FUSE_VIRTIO)
            ,
            fuse_buf_copy_flags(0)
#endif
        );
        if (res < 0) {
            ReplyError(*callContext, MakeError(res), req, res);
            return;
        }
        Y_ABORT_UNLESS((size_t)res == size);
        request->SetBufferOffset(alignedBuffer.AlignedDataOffset());
        request->SetBuffer(alignedBuffer.TakeBuffer());
    } else {
        // Zero-copy write for both local and Kikimr services - the data is
        // written directly from the fuse input buffers (shared memory).
        FillWriteDataIovecs(bufv, request->MutableIovecs());
    }
    request->SetHandle(fi->fh);
    request->SetOffset(offset);
    request->SetFlags(GetWriteSyncFlags(fi->flags));
    request->SetBypassCache(IsGuestWriteBack(fi) || IsDirectIo(fi));

    DoWrite(callContext, req, ino, std::move(request), size, fi);
}

void TFileSystem::FAllocate(
    TCallContextPtr callContext,
    fuse_req_t req,
    fuse_ino_t ino,
    int mode,
    off_t offset,
    off_t length,
    fuse_file_info* fi)
{
    const ui32 protoFlags = SystemFlagsToFallocate(mode);

    STORAGE_DEBUG("FAllocate #" << ino << " @" << fi->fh
        << " offset:" << offset
        << " size:" << length
        << " mode:" << FallocateFlagsToString(protoFlags));

    if (offset < 0) {
        ReplyError(
            *callContext,
            MakeError(
                E_FS_INVAL,
                TStringBuilder() << "Incompatible offset " << offset),
            req,
            EINVAL);
        return;
    }

    if (length <= 0) {
        ReplyError(
            *callContext,
            MakeError(
                E_FS_INVAL,
                TStringBuilder() << "Incompatible length " << length),
            req,
            EINVAL);
        return;
    }

    if (!ValidateNodeId(*callContext, req, ino)) {
        return;
    }

    auto request = StartRequest<NProto::TAllocateDataRequest>(ino);
    request->SetHandle(fi->fh);
    request->SetOffset(offset);
    request->SetLength(length);
    request->SetFlags(protoFlags);

    const auto handle = fi->fh;
    const auto reqId = callContext->RequestId;
    FSyncQueue->Enqueue(reqId, TNodeId {ino}, THandle {handle});

    Session->AllocateData(callContext, std::move(request))
        .Subscribe([=, ptr = weak_from_this()] (const auto& future) {
            auto self = ptr.lock();
            if (!self) {
                return;
            }

            const auto& response = future.GetValue();
            const auto& error = response.GetError();
            self->FSyncQueue->Dequeue(reqId, error, TNodeId {ino}, THandle {handle});

            if (CheckResponse(self, *callContext, req, response)) {
                //
                // Disallow result caching for all concurrently running
                // operations that read node attributes.
                //

                InvalidateCachedNodeAttrs(ino);
                self->ReplyError(*callContext, error, req, 0);
            }
        });
}

void TFileSystem::Flush(
    TCallContextPtr callContext,
    fuse_req_t req,
    fuse_ino_t ino,
    fuse_file_info* fi)
{
    STORAGE_DEBUG("Flush #" << ino << " @" << fi->fh);

    if (!ValidateNodeId(*callContext, req, ino)) {
        return;
    }

    const auto reqId = callContext->RequestId;

    NProto::TProfileLogRequestInfo requestInfo;
    InitProfileLogRequestInfo(requestInfo, EFileStoreRequest::FuseFlush, Now());
    InitNodeInfo(requestInfo, true, TNodeId{ino}, THandle{fi->fh});
    requestInfo.SetLoopThreadId(callContext->LoopThreadId);

    auto callback = [=, ptr = weak_from_this(), requestInfo = std::move(requestInfo)]
        (const auto& future) mutable {
            auto self = ptr.lock();
            if (!self) {
                return;
            }

            const auto& error = future.GetValue();

            FinalizeProfileLogRequestInfo(
                std::move(requestInfo),
                Now(),
                self->Config->GetFileSystemId(),
                error,
                self->ProfileLog);

            if (self->CheckError(*callContext, req, error)) {
                self->ReplyError(*callContext, error, req, 0);
            }
        };

    auto fsyncQueueFuture = FSyncQueue->WaitForDataRequests(
        reqId,
        TNodeId {ino},
        THandle {fi->fh});

    auto future = fsyncQueueFuture;

    if (WriteBackCache) {
        future = WaitAllAndPreferFirstError(
            WriteBackCache.FlushNodeData(ino),
            fsyncQueueFuture);
    }

    future.Subscribe(std::move(callback));
}

void TFileSystem::FSync(
    TCallContextPtr callContext,
    fuse_req_t req,
    fuse_ino_t ino,
    int datasync,
    fuse_file_info* fi)
{
    STORAGE_DEBUG("FSync #" << ino << " @" << (fi ? fi->fh : -1llu));

    if (!ValidateNodeId(*callContext, req, ino)) {
        return;
    }

    const auto reqId = callContext->RequestId;

    NProto::TProfileLogRequestInfo requestInfo;
    InitProfileLogRequestInfo(requestInfo, EFileStoreRequest::FuseFsync, Now());
    InitNodeInfo(
        requestInfo,
        datasync,
        TNodeId{fi ? ino : InvalidNodeId},
        THandle{fi ? fi->fh : InvalidHandle});
    requestInfo.SetLoopThreadId(callContext->LoopThreadId);

    std::function<void(const TFuture<NProto::TError>&)>
    callback = [=, ptr = weak_from_this(), requestInfo = std::move(requestInfo)]
        (const auto& future) mutable {
            auto self = ptr.lock();
            if (!self) {
                return;
            }

            const auto& response = future.GetValue();

            FinalizeProfileLogRequestInfo(
                std::move(requestInfo),
                Now(),
                self->Config->GetFileSystemId(),
                response,
                self->ProfileLog);

            if (self->CheckError(*callContext, req, response)) {
                self->ReplyError(*callContext, response, req, 0);
            }
        };

    if (fi) {
        callback = [ptr = weak_from_this(),
                    callContext,
                    ino,
                    datasync,
                    fh = fi->fh,
                    callback = std::move(callback)](const auto& future) mutable
        {
            auto self = ptr.lock();
            if (!self) {
                return;
            }

            // This cache flush covers the target inode. If it fails, the
            // backend Fsync cannot sync the writes that are still cached
            if (HasError(future.GetValue())) {
                callback(future);
                return;
            }

            auto request = StartRequest<NProto::TFsyncRequest>(ino);
            request->SetHandle(fh);
            request->SetDataSync(datasync);
            self->Session->Fsync(callContext, std::move(request))
                .Apply([](const auto& future)
                       { return future.GetValue().GetError(); })
                .Subscribe(std::move(callback));
        };
    }

    TFuture<NProto::TError> fsyncQueueFuture;

    // fi == nullptr selects filesystem-wide scope for the fsync queue and
    // write-back cache
    if (fi) {
        if (datasync) {
            fsyncQueueFuture = FSyncQueue->WaitForDataRequests(
                reqId,
                TNodeId {ino},
                THandle {fi->fh});
        } else {
            fsyncQueueFuture = FSyncQueue->WaitForRequests(
                reqId,
                TNodeId {ino});
        }
    } else {
        if (datasync) {
            fsyncQueueFuture = FSyncQueue->WaitForDataRequests(reqId);
        } else {
            fsyncQueueFuture = FSyncQueue->WaitForRequests(reqId);
        }
    }

    auto future = fsyncQueueFuture;

    if (WriteBackCache) {
        future = WaitAllAndPreferFirstError(
            fi ? WriteBackCache.FlushNodeData(ino)
               : WriteBackCache.FlushAllData(),
            fsyncQueueFuture);
    }

    future.Subscribe(std::move(callback));
}

void TFileSystem::FSyncDir(
    TCallContextPtr callContext,
    fuse_req_t req,
    fuse_ino_t ino,
    int datasync,
    fuse_file_info* fi)
{
    Y_ABORT_UNLESS(fi);

    STORAGE_DEBUG("FSyncDir #" << ino << " @" << fi->fh);

    if (!ValidateNodeId(*callContext, req, ino)) {
        return;
    }

    if (!ValidateAndGetDirectoryHandle(*callContext, req, ino, fi->fh)) {
        return;
    }

    const auto reqId = callContext->RequestId;

    NProto::TProfileLogRequestInfo requestInfo;
    InitProfileLogRequestInfo(
        requestInfo,
        EFileStoreRequest::FuseFsyncDir,
        Now());
    InitNodeInfo(
        requestInfo,
        datasync,
        TNodeId{ino},
        THandle{fi->fh});
    requestInfo.SetLoopThreadId(callContext->LoopThreadId);

    // Cached writes can change file metadata. The cache does not track
    // directory membership, so flush all cached writes before syncing the
    // directory. An error from an unrelated file is preferable to reporting
    // success when a write to a file in this directory failed to flush.
    auto waitForQueue = [ptr = weak_from_this(), reqId, datasync]
    {
        auto self = ptr.lock();
        if (!self) {
            return MakeFuture(
                MakeError(E_REJECTED, "file system is destroyed"));
        }
        return datasync ? self->FSyncQueue->WaitForDataRequests(reqId)
                        : self->FSyncQueue->WaitForRequests(reqId);
    };

    auto writeSyncFuture =
        WriteBackCache
            ? WriteBackCache.FlushAllData().Apply(
                  [waitForQueue = std::move(waitForQueue)](const auto& flushed)
                  {
                      return HasError(flushed.GetValue()) ? flushed
                                                          : waitForQueue();
                  })
            : waitForQueue();

    auto syncDirectory = [ptr = weak_from_this(), callContext, ino, datasync](
                             const TFuture<NProto::TError>& writeSyncFuture)
    {
        auto self = ptr.lock();
        if (!self) {
            return MakeFuture(
                MakeError(E_REJECTED, "file system is destroyed"));
        }

        // The filesystem-wide cache flush can fail on an unrelated inode.
        // Still sync the directory so that failure cannot prevent its metadata
        // from reaching durable storage.
        auto request = StartRequest<NProto::TFsyncDirRequest>(ino);
        request->SetDataSync(datasync);

        auto fsyncDirFuture =
            self->Session->FsyncDir(callContext, std::move(request))
                .Apply([](const auto& future)
                       { return future.GetValue().GetError(); });

        // The directory sync error takes priority over the write sync error
        return WaitAllAndPreferFirstError(fsyncDirFuture, writeSyncFuture);
    };

    auto replyToFuse =
        [ptr = weak_from_this(),
         callContext,
         req,
         requestInfo = std::move(requestInfo)](
            const TFuture<NProto::TError>& future) mutable {
            auto self = ptr.lock();
            if (!self) {
                return;
            }

            const auto& error = future.GetValue();

            FinalizeProfileLogRequestInfo(
                std::move(requestInfo),
                Now(),
                self->Config->GetFileSystemId(),
                error,
                self->ProfileLog);

            if (self->CheckError(*callContext, req, error)) {
                self->ReplyError(*callContext, error, req, 0);
            }
        };

    writeSyncFuture.Apply(std::move(syncDirectory))
        .Subscribe(std::move(replyToFuse));
}

}   // namespace NCloud::NFileStore::NFuse
