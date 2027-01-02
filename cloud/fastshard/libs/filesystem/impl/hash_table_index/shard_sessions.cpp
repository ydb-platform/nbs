#include "shard_impl.h"

#include <cloud/storage/core/libs/filesystem/error.h>

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

NProto::TError ValidateIds(
    const NFileStore::NProto::TCreateSessionInternalRequest& request)
{
    const auto& clientId = request.GetHeaders().GetClientId();
    const auto& sessionId = request.GetHeaders().GetSessionId();

    auto error = TSessionTable::ValidateClientId(clientId);
    if (HasError(error)) {
        return error;
    }

    if (request.GetRestoreClientSession() && !sessionId) {
        //
        // A restore may come without a session id: the client asks for the
        // session it has, whatever its id is.
        //

        return {};
    }

    return TSessionTable::ValidateSessionId(sessionId);
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

NFileStore::NProto::TCreateSessionInternalResponse
THashTableIndexShardImpl::CreateSessionInternal(
    NFileStore::NProto::TCreateSessionInternalRequest request)
{
    NFileStore::NProto::TCreateSessionInternalResponse response;
    if (!CheckReady(response)) {
        return response;
    }

    auto lc = MakeLoggingContext();

    auto error = ValidateIds(request);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] CreateSessionInternal::ValidateIds"
            " error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
        return response;
    }

    const auto& clientId = request.GetHeaders().GetClientId();
    const auto& sessionId = request.GetHeaders().GetSessionId();

    std::unique_lock l(Mutex);

    TWriteContext writeContext;
    TWriteContextGuard wcg(writeContext, *PageStore);
    wcg.Init();

    //
    // A client has at most one session in a shard. A restore recovers the
    // session the client has, whatever its id is. Otherwise a session with
    // the same id is recovered and a session with another id is replaced:
    // the main tablet has created a new session for the client.
    //

    TSessionTableSlot slot{};
    ui64 slotNo = 0;
    ui64 replacedSessionKey = 0;
    ui64 deletedDupCacheEntryCount = 0;
    error = Sessions.GetByClientIdForUpdate(
        clientId,
        writeContext,
        &slot,
        &slotNo);

    if (error.GetCode() == E_FS_NOENT) {
        error = AddSession(clientId, sessionId, writeContext, &slot);
    } else if (!HasError(error)) {
        const TString storedSessionId(
            slot.SessionId,
            strnlen(slot.SessionId, SessionIdCapacity));
        const bool recover = request.GetRestoreClientSession()
            || storedSessionId == sessionId;
        if (recover) {
            slot.RestoreTs = Now();
            error = Sessions.Update(slot, slotNo, writeContext);
        } else {
            SILK_INFO(
                "[%s] CreateSessionInternal replacing session %s with %s",
                lc.Describe().c_str(),
                storedSessionId.Quote().c_str(),
                sessionId.Quote().c_str());
            replacedSessionKey = slot.SessionKey;
            error = ReplaceSession(
                sessionId,
                slotNo,
                writeContext,
                &slot,
                &deletedDupCacheEntryCount);
        }
    }

    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] CreateSessionInternal error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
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
            "[%s] CreateSessionInternal::WriteLogRecord error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
        PageStore->RollbackPages(writeContext.Lsn, pages);
        return response;
    }

    if (replacedSessionKey) {
        l.lock();
        DupCache.DeleteSession(replacedSessionKey);
        UsedDupCacheEntryCount -= deletedDupCacheEntryCount;
        l.unlock();
    }

    SILK_DEBUG("[%s] CreateSessionInternal complete", lc.Describe().c_str());

    PageStore->CommitPages(writeContext.Lsn, pages);

    response.SetSessionId(slot.SessionId);
    return response;
}

////////////////////////////////////////////////////////////////////////////////

NFileStore::NProto::TResetSessionResponse
THashTableIndexShardImpl::ResetSession(
    NFileStore::NProto::TResetSessionRequest request)
{
    NFileStore::NProto::TResetSessionResponse response;
    if (!CheckReady(response)) {
        return response;
    }

    auto lc = MakeLoggingContext();

    auto error = TSessionTable::ValidateIds(
        request.GetHeaders().GetClientId(),
        request.GetHeaders().GetSessionId());
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] ResetSession::ValidateIds"
            " error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
        return response;
    }

    std::unique_lock l(Mutex);

    TWriteContext writeContext;
    TWriteContextGuard wcg(writeContext, *PageStore);
    wcg.Init();

    TSessionTableSlot slot{};
    ui64 slotNo = 0;
    error = Sessions.GetForUpdate(
        request.GetHeaders().GetClientId(),
        request.GetHeaders().GetSessionId(),
        writeContext,
        &slot,
        &slotNo);
    if (error.GetCode() == E_FS_NOENT
            || error.GetCode() == E_FS_INVALID_SESSION)
    {
        SILK_DEBUG(
            "[%s] ResetSession::Sessions.GetForUpdate no such session: %s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = NCloud::NFileSystem::ErrorInvalidSession(
            request.GetHeaders().GetClientId(),
            request.GetHeaders().GetSessionId(),
            request.GetHeaders().GetSessionSeqNo());
        return response;
    }

    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] ResetSession::Sessions.GetForUpdate error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
        return response;
    }

    // TODO(#6958): implement background cleanup for prev gen handles
    ++slot.Generation;
    error = Sessions.Update(slot, slotNo, writeContext);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] ResetSession::Sessions.Update error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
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
            "[%s] ResetSession::WriteLogRecord error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
        PageStore->RollbackPages(writeContext.Lsn, pages);
        return response;
    }

    SILK_DEBUG("[%s] ResetSession complete", lc.Describe().c_str());

    PageStore->CommitPages(writeContext.Lsn, pages);

    return response;
}

////////////////////////////////////////////////////////////////////////////////

NFileStore::NProto::TDestroySessionInternalResponse
THashTableIndexShardImpl::DestroySessionInternal(
    NFileStore::NProto::TDestroySessionInternalRequest request)
{
    NFileStore::NProto::TDestroySessionInternalResponse response;
    if (!CheckReady(response)) {
        return response;
    }

    auto lc = MakeLoggingContext();

    auto error = TSessionTable::ValidateIds(
        request.GetHeaders().GetClientId(),
        request.GetHeaders().GetSessionId());
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] DestroySessionInternal::ValidateIds"
            " error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
        return response;
    }

    std::unique_lock l(Mutex);

    TWriteContext writeContext;
    TWriteContextGuard wcg(writeContext, *PageStore);
    wcg.Init();

    TSessionTableSlot slot{};
    ui64 slotNo = 0;
    error = Sessions.GetForUpdate(
        request.GetHeaders().GetClientId(),
        request.GetHeaders().GetSessionId(),
        writeContext,
        &slot,
        &slotNo);
    if (error.GetCode() == E_FS_NOENT) {
        //
        // Technically there's a chance that this E_FS_NOENT is a phantom and
        // there's a concurrent destroy request that deleted the session from
        // the in-memory state but hasn't obtained an ack from storage yet but
        // this doesn't look like a big deal for this specific request.
        //

        *response.MutableError() = MakeError(S_ALREADY);
        return response;
    }

    if (error.GetCode() == E_FS_INVALID_SESSION) {
        //
        // The client has another session: the requested one is already gone,
        // e.g. this is a late destroy of a session which has been replaced.
        // The tablet doesn't destroy anything for an unknown session id
        // either.
        //

        SILK_DEBUG(
            "[%s] DestroySessionInternal no such session: %s",
            lc.Describe().c_str(),
            error.GetMessage().c_str());
        *response.MutableError() = MakeError(S_ALREADY, error.GetMessage());
        return response;
    }

    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] DestroySessionInternal::Sessions.GetForUpdate error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
        return response;
    }

    error = Sessions.Delete(slot.ClientId, writeContext);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] DestroySessionInternal::Sessions.Delete error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
        return response;
    }

    error = SuperBlock.UpdateCounters(writeContext, {.SessionCount = -1});
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] DestroySessionInternal::SuperBlock.UpdateCounters error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
        return response;
    }

    ui64 deletedDupCacheEntryCount = 0;
    error = DupCacheTable.DeleteSession(
        slot.SessionKey,
        writeContext,
        &deletedDupCacheEntryCount);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] DestroySessionInternal::DupCacheTable.DeleteSession error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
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
            "[%s] DestroySessionInternal::WriteLogRecord error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
        PageStore->RollbackPages(writeContext.Lsn, pages);
        return response;
    }

    l.lock();
    DupCache.DeleteSession(slot.SessionKey);
    UsedDupCacheEntryCount -= deletedDupCacheEntryCount;
    l.unlock();

    SILK_DEBUG("[%s] DestroySessionInternal complete", lc.Describe().c_str());

    PageStore->CommitPages(writeContext.Lsn, pages);

    return response;
}

////////////////////////////////////////////////////////////////////////////////

NProto::TError THashTableIndexShardImpl::AddSession(
    const TString& clientId,
    const TString& sessionId,
    TWriteContext& writeContext,
    TSessionTableSlot* slot)
{
    if (!sessionId) {
        //
        // A restore for a client which has no session: there's nothing to
        // restore and no session id to create a session with.
        //

        return MakeError(E_ARGUMENT, "empty session id");
    }

    *slot = {};
    strncpy(slot->ClientId, clientId.c_str(), ClientIdCapacity - 1);

    auto error = InitSession(sessionId, writeContext, slot);
    if (HasError(error)) {
        return error;
    }

    error = Sessions.Put(*slot, writeContext);
    if (HasError(error)) {
        return error;
    }

    return SuperBlock.UpdateCounters(writeContext, {.SessionCount = 1});
}

NProto::TError THashTableIndexShardImpl::ReplaceSession(
    const TString& sessionId,
    ui64 slotNo,
    TWriteContext& writeContext,
    TSessionTableSlot* slot,
    ui64* deletedDupCacheEntryCount)
{
    //
    // The new session gets a new key, so the dup cache entries of the
    // replaced session would never be used again.
    //

    auto error = DupCacheTable.DeleteSession(
        slot->SessionKey,
        writeContext,
        deletedDupCacheEntryCount);
    if (HasError(error)) {
        return error;
    }

    error = InitSession(sessionId, writeContext, slot);
    if (HasError(error)) {
        return error;
    }

    return Sessions.Update(*slot, slotNo, writeContext);
}

NProto::TError THashTableIndexShardImpl::InitSession(
    const TString& sessionId,
    TWriteContext& writeContext,
    TSessionTableSlot* slot)
{
    //
    // A new session gets a new key since it's a different session, even if
    // it replaces a session of the same client.
    //

    auto error = SuperBlock.AllocateSessionKey(writeContext, &slot->SessionKey);
    if (HasError(error)) {
        return error;
    }

    memset(slot->SessionId, 0, SessionIdCapacity);
    strncpy(slot->SessionId, sessionId.c_str(), SessionIdCapacity - 1);
    slot->RestoreTs = Now();
    slot->Generation = 1;

    return {};
}

NProto::TError THashTableIndexShardImpl::EnsureSession(
    const TLoggingContext& lc,
    const char* methodName,
    const NFileStore::NProto::THeaders& headers,
    TWriteContext& writeContext,
    TSessionTableSlot* session)
{
    ui64 sessionSlotNo = 0;
    auto error = Sessions.GetForUpdate(
        headers.GetClientId(),
        headers.GetSessionId(),
        writeContext,
        session,
        &sessionSlotNo);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] %s::Sessions.GetForUpdate error=%s",
            lc.Describe().c_str(),
            methodName,
            FormatError(error).c_str());
        if (error.GetCode() == E_FS_NOENT) {
            error.SetCode(E_FS_INVALID_SESSION);
        }

        return error;
    }

    return {};
}

}   // namespace NCloud::NFastShard
