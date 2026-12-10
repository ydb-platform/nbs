#include "shard_impl.h"

#include <cloud/storage/core/libs/filesystem/error.h>

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

NProto::TError ValidateIds(const TString& clientId, const TString& sessionId)
{
    if (clientId.size() >= ClientIdCapacity) {
        return MakeError(E_ARGUMENT, TStringBuilder() << "client id too long: "
            << clientId.size());
    }

    if (sessionId.size() >= SessionIdCapacity) {
        return MakeError(E_ARGUMENT, TStringBuilder() << "session id too long: "
            << sessionId.size());
    }

    if (clientId.empty()) {
        return MakeError(E_ARGUMENT, "empty client id");
    }

    if (sessionId.empty()) {
        return MakeError(E_ARGUMENT, "empty session id");
    }

    return {};
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

NFileStore::NProto::TCreateSessionInternalResponse
THashTableIndexShardImpl::CreateSessionInternal(
    NFileStore::NProto::TCreateSessionInternalRequest request)
{
    NFileStore::NProto::TCreateSessionInternalResponse response;

    auto lc = MakeLoggingContext();

    auto error = ValidateIds(
        request.GetHeaders().GetClientId(),
        request.GetHeaders().GetSessionId());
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

    //
    // A client has at most one session in a shard. If the client already has
    // a session with another id, the main tablet has created a new session
    // for it, so the new session replaces the old one. It gets a new key
    // since it's a different session.
    //

    const bool isNewClient = error.GetCode() == E_FS_NOENT;
    const bool isNewSession = isNewClient || error.GetCode() == S_FALSE;
    if (isNewSession) {
        if (!isNewClient) {
            SILK_INFO(
                "[%s] CreateSessionInternal replacing the session: %s",
                lc.Describe().c_str(),
                error.GetMessage().c_str());
        }

        ui64 sessionKey = 0;
        error = SuperBlock.AllocateSessionKey(writeContext, &sessionKey);
        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] CreateSessionInternal::SuperBlock.AllocateSessionKey"
                " error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
        } else {
            if (isNewClient) {
                slot = {};
                strncpy(
                    slot.ClientId,
                    request.GetHeaders().GetClientId().c_str(),
                    ClientIdCapacity - 1);
            }

            slot.SessionKey = sessionKey;
            memset(slot.SessionId, 0, SessionIdCapacity);
            strncpy(
                slot.SessionId,
                request.GetHeaders().GetSessionId().c_str(),
                SessionIdCapacity - 1);
            slot.RestoreTs = Now();
            slot.Generation = 1;

            error = isNewClient
                ? Sessions.Put(slot, writeContext)
                : Sessions.Update(slot, slotNo, writeContext);

            if (HasError(error)) {
                SILK_LOG(
                    LogLevel(error),
                    "[%s] CreateSessionInternal::Sessions.%s error=%s",
                    lc.Describe().c_str(),
                    isNewClient ? "Put" : "Update",
                    FormatError(error).c_str());
            }
        }
    } else if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] CreateSessionInternal::Sessions.GetForUpdate"
            " error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
    } else {
        slot.RestoreTs = Now();

        error = Sessions.Update(slot, slotNo, writeContext);

        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] CreateSessionInternal::Sessions.Update error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
        }
    }

    if (HasError(error)) {
        *response.MutableError() = std::move(error);
        return response;
    }

    wcg.Link();
    l.unlock();

    auto pages = CollectPages(writeContext);
    error = Storage->WriteLogRecord(
        std::move(writeContext.Headers),
        std::move(writeContext.PageGroups),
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

    auto lc = MakeLoggingContext();

    auto error = ValidateIds(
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
    if (error.GetCode() == E_FS_NOENT || error.GetCode() == S_FALSE) {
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
        std::move(writeContext.PageGroups),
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

    auto lc = MakeLoggingContext();

    auto error = ValidateIds(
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

    if (error.GetCode() == S_FALSE) {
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
            "[%s] DestroySessionInternal::Sessions.Delete"
            " error=%s",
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
        std::move(writeContext.PageGroups),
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

    SILK_DEBUG("[%s] DestroySessionInternal complete", lc.Describe().c_str());

    PageStore->CommitPages(writeContext.Lsn, pages);

    return response;
}

}   // namespace NCloud::NFastShard
