#include "shard_impl.h"

#include <cloud/storage/core/libs/filesystem/error.h>

#include <util/generic/ylimits.h>
#include <util/string/builder.h>

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

NProto::TError ValidateLockType(NFileStore::NProto::ELockType lockType)
{
    if (lockType != NFileStore::NProto::E_SHARED &&
        lockType != NFileStore::NProto::E_EXCLUSIVE)
    {
        return NFileSystem::ErrorInvalidArgument(
            TStringBuilder()
                << "invalid lock type " << static_cast<int>(lockType));
    }

    return {};
}

NProto::TError ValidateLockOrigin(NFileStore::NProto::ELockOrigin origin)
{
    if (origin != NFileStore::NProto::E_FCNTL &&
        origin != NFileStore::NProto::E_FLOCK)
    {
        return NFileSystem::ErrorInvalidArgument(
            TStringBuilder()
                << "invalid lock origin " << static_cast<int>(origin));
    }

    return {};
}

NProto::TError CheckSession(
    const THandleSlot& handle,
    const TSessionTableSlot& session)
{
    if (handle.SessionKey != session.SessionKey ||
        handle.SessionGeneration != session.Generation)
    {
        return NFileSystem::ErrorInvalidHandle(handle.Handle);
    }

    return {};
}

NProto::TError CheckOpenMode(
    const THandleSlot& handle,
    NFileStore::NProto::ELockType lockType,
    NFileStore::NProto::ELockOrigin origin)
{
    if (origin == NFileStore::NProto::E_FLOCK) {
        return {};
    }

    auto flag = NFileStore::NProto::TCreateHandleRequest::E_READ;
    if (lockType == NFileStore::NProto::E_EXCLUSIVE) {
        flag = NFileStore::NProto::TCreateHandleRequest::E_WRITE;
    }

    if (!HasProtoFlag(handle.Flags, flag)) {
        return NFileSystem::ErrorIncompatibleFileOpenMode();
    }

    return {};
}

template <typename TRequest>
TLockEntry MakeLock(const TRequest& request, const THandleSlot& handle)
{
    TLockEntry lock;
    lock.SessionKey = handle.SessionKey;
    lock.OwnerId = request.GetOwner();
    lock.HandleId = handle.Handle;
    lock.Offset = request.GetOffset();
    // A zero or an overflowing length locks to the end of the file.
    lock.End = Max<ui64>();
    const ui64 length = request.GetLength();
    if (length && length < Max<ui64>() - lock.Offset) {
        lock.End = lock.Offset + length;
    }

    lock.Pid = request.GetPid();
    return lock;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

NFileStore::NProto::TAcquireLockResponse THashTableIndexShardImpl::AcquireLock(
    NFileStore::NProto::TAcquireLockRequest request)
{
    NFileStore::NProto::TAcquireLockResponse response;
    if (!CheckReady(response)) {
        return response;
    }

    if (auto e = ValidateLockType(request.GetLockType()); HasError(e)) {
        *response.MutableError() = std::move(e);
        return response;
    }

    if (auto e = ValidateLockOrigin(request.GetLockOrigin()); HasError(e)) {
        *response.MutableError() = std::move(e);
        return response;
    }

    auto lc = MakeLoggingContext();
    lc.Handle = request.GetHandle();

    std::unique_lock l(Mutex);

    TWriteContext writeContext;
    TWriteContextGuard wcg(writeContext, *PageStore);
    wcg.Init();

    TSessionTableSlot session{};
    auto error = EnsureSession(
        lc,
        "AcquireLock",
        request.GetHeaders(),
        writeContext,
        &session);
    if (HasError(error)) {
        *response.MutableError() = std::move(error);
        return response;
    }

    THandleSlot handle{};
    error = Handles.GetForUpdate(request.GetHandle(), writeContext, &handle);
    if (!HasError(error)) {
        error = CheckSession(handle, session);
    }

    if (!HasError(error)) {
        error = CheckOpenMode(
            handle,
            request.GetLockType(),
            request.GetLockOrigin());
    }

    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] AcquireLock::Handles.GetForUpdate error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
        return response;
    }

    lc.NodeId = handle.NodeId;

    TLockEntry lock = MakeLock(request, handle);
    lock.Exclusive =
        request.GetLockType() == NFileStore::NProto::E_EXCLUSIVE;
    i64 lockCount = 0;
    error = Locks.Acquire(
        handle.NodeId,
        static_cast<ui8>(request.GetLockOrigin()),
        lock,
        writeContext,
        &lockCount);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] AcquireLock::Locks.Acquire error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
        return response;
    }

    if (lockCount) {
        error = SuperBlock.UpdateCounters(
            writeContext,
            {.LockCount = lockCount});
        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] AcquireLock::SuperBlock.UpdateCounters error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            *response.MutableError() = std::move(error);
            return response;
        }
    }

    wcg.Link();
    l.unlock();

    auto pages = CollectPages(writeContext);
    error = Storage->WriteLogRecord(
        std::move(writeContext.Headers),
        writeContext.ExtractPageGroups(),
        writeContext.GetLink());
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] AcquireLock::WriteLogRecord error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
        PageStore->RollbackPages(writeContext.Lsn, pages);
        return response;
    }

    SILK_DEBUG("[%s] AcquireLock complete", lc.Describe().c_str());

    PageStore->CommitPages(writeContext.Lsn, pages);

    return response;
}

NFileStore::NProto::TReleaseLockResponse THashTableIndexShardImpl::ReleaseLock(
    NFileStore::NProto::TReleaseLockRequest request)
{
    NFileStore::NProto::TReleaseLockResponse response;
    if (!CheckReady(response)) {
        return response;
    }

    if (auto e = ValidateLockOrigin(request.GetLockOrigin()); HasError(e)) {
        *response.MutableError() = std::move(e);
        return response;
    }

    auto lc = MakeLoggingContext();
    lc.Handle = request.GetHandle();

    std::unique_lock l(Mutex);

    TWriteContext writeContext;
    TWriteContextGuard wcg(writeContext, *PageStore);
    wcg.Init();

    TSessionTableSlot session{};
    auto error = EnsureSession(
        lc,
        "ReleaseLock",
        request.GetHeaders(),
        writeContext,
        &session);
    if (HasError(error)) {
        *response.MutableError() = std::move(error);
        return response;
    }

    THandleSlot handle{};
    error = Handles.GetForUpdate(request.GetHandle(), writeContext, &handle);
    if (!HasError(error)) {
        error = CheckSession(handle, session);
    }

    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] ReleaseLock::Handles.GetForUpdate error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
        return response;
    }

    lc.NodeId = handle.NodeId;

    i64 lockCount = 0;
    error = Locks.Release(
        handle.NodeId,
        static_cast<ui8>(request.GetLockOrigin()),
        MakeLock(request, handle),
        writeContext,
        &lockCount);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] ReleaseLock::Locks.Release error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
        return response;
    }

    if (lockCount) {
        error = SuperBlock.UpdateCounters(
            writeContext,
            {.LockCount = lockCount});
        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] ReleaseLock::SuperBlock.UpdateCounters error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            *response.MutableError() = std::move(error);
            return response;
        }
    }

    // The range was not locked: there is nothing to write.
    if (writeContext.PageGroups.empty()) {
        return response;
    }

    wcg.Link();
    l.unlock();

    auto pages = CollectPages(writeContext);
    error = Storage->WriteLogRecord(
        std::move(writeContext.Headers),
        writeContext.ExtractPageGroups(),
        writeContext.GetLink());
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] ReleaseLock::WriteLogRecord error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
        PageStore->RollbackPages(writeContext.Lsn, pages);
        return response;
    }

    SILK_DEBUG("[%s] ReleaseLock complete", lc.Describe().c_str());

    PageStore->CommitPages(writeContext.Lsn, pages);

    return response;
}

NFileStore::NProto::TTestLockResponse
THashTableIndexShardImpl::TestLock(NFileStore::NProto::TTestLockRequest request)
{
    NFileStore::NProto::TTestLockResponse response;
    if (!CheckReady(response)) {
        return response;
    }

    if (auto e = ValidateLockType(request.GetLockType()); HasError(e)) {
        *response.MutableError() = std::move(e);
        return response;
    }

    if (auto e = ValidateLockOrigin(request.GetLockOrigin()); HasError(e)) {
        *response.MutableError() = std::move(e);
        return response;
    }

    auto lc = MakeLoggingContext();
    lc.Handle = request.GetHandle();

    std::lock_guard l(Mutex);

    TSessionTableSlot session{};
    auto error = Sessions.GetForLookup(
        request.GetHeaders().GetClientId(),
        request.GetHeaders().GetSessionId(),
        &session);
    if (error.GetCode() == E_FS_NOENT) {
        error.SetCode(E_FS_INVALID_SESSION);
    }

    THandleSlot handle{};
    if (!HasError(error)) {
        error = Handles.GetForLookup(request.GetHandle(), &handle);
    }

    if (!HasError(error)) {
        error = CheckSession(handle, session);
    }

    if (!HasError(error)) {
        error = CheckOpenMode(
            handle,
            request.GetLockType(),
            request.GetLockOrigin());
    }

    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] TestLock::Handles.GetForLookup error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
        return response;
    }

    lc.NodeId = handle.NodeId;

    TLockEntry lock = MakeLock(request, handle);
    lock.Exclusive =
        request.GetLockType() == NFileStore::NProto::E_EXCLUSIVE;
    TLockEntry conflict;
    ui8 nodeOrigin = 0;
    error = Locks.Test(
        handle.NodeId,
        static_cast<ui8>(request.GetLockOrigin()),
        lock,
        &conflict,
        &nodeOrigin);

    if (error.GetCode() == E_FS_WOULDBLOCK) {
        auto lockType = NFileStore::NProto::E_SHARED;
        if (conflict.Exclusive) {
            lockType = NFileStore::NProto::E_EXCLUSIVE;
        }

        response.SetOwner(conflict.OwnerId);
        response.SetOffset(conflict.Offset);
        response.SetLength(conflict.End - conflict.Offset);
        response.SetLockType(lockType);
        response.SetPid(conflict.Pid);
    }

    if (error.GetCode() == E_FS_ACCESS) {
        const auto origin =
            static_cast<NFileStore::NProto::ELockOrigin>(nodeOrigin);
        response.SetIncompatibleLockOrigin(origin);
    }

    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] TestLock::Locks.Test error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
    }

    return response;
}

}   // namespace NCloud::NFastShard
