#include "tablet_state_impl.h"

#include <cloud/filestore/libs/storage/model/utils.h>

#include <cloud/filestore/private/api/protos/tablet.pb.h>

#include <cloud/storage/core/libs/actors/helpers.h>

#include <contrib/ydb/library/actors/core/actor.h>
#include <contrib/ydb/library/actors/core/events.h>
#include <contrib/ydb/library/actors/core/log.h>
#include <google/protobuf/messagext.h>

#include <util/generic/singleton.h>
#include <util/random/random.h>
#include <util/string/cast.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

namespace {

void Dump(
    IOutputStream& out,
    const TString& tag,
    TStringBuf operation,
    const TSession* session,
    size_t locksRemovedNumber,
    const TLockRange& range)
{
    out << "LockInfo " << tag << " " << operation
        << ": ClientId=" << session->GetClientId()
        << ", SessionId=" << session->GetSessionId()
        << ", LocksRemovedNumber=" << locksRemovedNumber
        << ", LockRange= " << range;
}

NProto::TSessionLock MakeSessionLock(
    ui64 handle,
    const TLockRange& range,
    const TString& sessionId,
    ui64 lockId)
{
    NProto::TSessionLock proto;
    proto.SetSessionId(sessionId);
    proto.SetLockId(lockId);
    proto.SetHandle(handle);
    proto.SetNodeId(range.NodeId);
    proto.SetOwner(range.OwnerId);
    proto.SetOffset(range.Offset);
    proto.SetLength(range.Length);
    proto.SetPid(range.Pid);
    proto.SetMode(static_cast<ui32>(range.LockMode));
    proto.SetLockOrigin(ConvertTo<NProto::ELockOrigin>(range.LockOrigin));
    return proto;
}

TActorId DoRecoverSession(
    IIndexTabletDatabase& db,
    TIndexTabletState& state,
    TSession* session,
    const TString& clientId,
    const TString& sessionId,
    const TString& checkpointId,
    ui64 sessionSeqNo,
    bool readOnly,
    const TActorId& owner,
    const TActorContext& ctx)
{
    auto oldSessionSeqNo = session->GetSessionSeqNo();

    auto oldOwner =
        state.RecoverSession(session, sessionSeqNo, readOnly, owner);
    if (oldOwner) {
        LOG_INFO(ctx, TFileStoreComponents::TABLET,
            "[s:%s][n:%lu] kill from tablet %s self %s",
            sessionId.Quote().c_str(),
            sessionSeqNo,
            ToString(oldOwner).c_str(),
            ToString(ctx.SelfID).c_str());

        NCloud::Send(ctx, oldOwner, std::make_unique<TEvents::TEvPoisonPill>());
    }

    LOG_INFO(ctx, TFileStoreComponents::TABLET,
        "DoRecoverSession c:%s, s:%s, session seqno:%lu new seqno:%lu",
        clientId.c_str(),
        session->GetSessionId().c_str(),
        session->GetSessionSeqNo(),
        sessionSeqNo);

    if (oldSessionSeqNo < session->GetSessionSeqNo()) {
        NProto::TSession proto;
        proto.SetClientId(clientId);
        proto.SetSessionId(sessionId);
        proto.SetCheckpointId(checkpointId);
        proto.SetSessionState(session->GetSessionState());
        proto.SetMaxSeqNo(session->GetSessionSeqNo());
        proto.SetMaxRwSeqNo(session->GetSessionRwSeqNo());
        db.WriteSession(proto);
    }

    return oldOwner;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////
// Sessions

void TIndexTabletState::LoadSessions(
    TInstant idleSessionDeadline,
    const TVector<NProto::TSession>& sessions,
    const TVector<NProto::TSessionHandle>& handles,
    const TVector<NProto::TSessionLock>& locks,
    const TVector<NProto::TDupCacheEntry>& cacheEntries,
    const TVector<NProto::TSessionHistoryEntry>& sessionsHistory,
    const NProto::TSessionOptions& sessionOptions)
{
    for (const auto& proto: sessions) {
        LOG_INFO(*TlsActivationContext, TFileStoreComponents::TABLET,
            "%s restoring session c: %s, s: %s n: %lu m: %lu l: %lu",
            LogTag.c_str(),
            proto.GetClientId().c_str(),
            proto.GetSessionId().c_str(),
            proto.GetMaxSeqNo(),
            proto.GetMaxRwSeqNo(),
            proto.GetSessionState().size());

        auto* session =
            CreateSession(proto, idleSessionDeadline, sessionOptions);
        TABLET_VERIFY(session);
    }

    for (const auto& proto: handles) {
        auto* session = FindSession(proto.GetSessionId());
        TABLET_VERIFY_C(session, "no session for " << proto.ShortDebugString());


        auto* handle = CreateHandle(session, proto);
        TABLET_VERIFY_C(handle, "failed to create handle " << proto.ShortDebugString());
    }

    for (const auto& proto: locks) {
        auto* session = FindSession(proto.GetSessionId());
        TABLET_VERIFY_C(session, "no session for " << proto.ShortDebugString());

        auto result = CreateLock(session, proto);
        TABLET_VERIFY_C(
            result.Succeeded(),
            "failed to acquire lock " << proto.ShortDebugString()
                                      << "with error: "
                                      << result.Error.GetMessage());
        TABLET_VERIFY_C(
            result.RemovedLockIds().empty(),
            "non empty removed locks " << proto.ShortDebugString());
    }

    TSession* session = nullptr;
    for (const auto& entry: cacheEntries) {
        if (!session || session->GetSessionId() != entry.GetSessionId()) {
            session = FindSession(entry.GetSessionId());
            TABLET_VERIFY_C(session, "no session for dup cache entry "
                << entry.ShortDebugString().c_str());
        }

        session->LoadDupCacheEntry(entry);
    }

    for (const auto& entry: sessionsHistory) {
        Impl->SessionHistoryList.emplace_back(entry);
        Impl->MaxSessionHistoryEntryId =
            Max(Impl->MaxSessionHistoryEntryId, entry.GetEntryId());
    }
}

TSession* TIndexTabletState::CreateSession(
    IIndexTabletDatabase& db,
    const TString& clientId,
    const TString& sessionId,
    const TString& checkpointId,
    const TString& originFqdn,
    ui64 seqNo,
    bool readOnly,
    const TActorId& owner,
    const NProto::TSessionOptions& sessionOptions)
{
    LOG_INFO(*TlsActivationContext, TFileStoreComponents::TABLET,
        "%s creating session c: %s, s: %s",
        LogTag.c_str(),
        clientId.c_str(),
        sessionId.c_str());

    NProto::TSession proto;
    proto.SetClientId(clientId);
    proto.SetSessionId(sessionId);
    proto.SetCheckpointId(checkpointId);
    proto.SetOriginFqdn(originFqdn);
    proto.SetMaxSeqNo(seqNo);
    if (!readOnly) {
        proto.SetMaxRwSeqNo(seqNo);
    }

    db.WriteSession(proto);
    AddSessionHistoryEntry(
        db,
        TSessionHistoryEntry(
            proto,
            ++Impl->MaxSessionHistoryEntryId,
            TSessionHistoryEntry::CREATE),
        SessionHistoryEntryCount);
    IncrementUsedSessionsCount(db);

    auto* session =
        CreateSession(proto, seqNo, readOnly, owner, sessionOptions);
    TABLET_VERIFY(session);

    return session;
}

TSession* TIndexTabletState::CreateSession(
    const NProto::TSession& proto,
    TInstant inactivityDeadline,
    const NProto::TSessionOptions& sessionOptions)
{
    auto session = std::make_unique<TSession>(proto, sessionOptions);
    session->InactivityDeadline = inactivityDeadline;

    Impl->OrphanSessions.PushBack(session.get());
    Impl->SessionById.emplace(session->GetSessionId(), session.get());
    Impl->SessionByClient.emplace(session->GetClientId(), session.get());

    return session.release();
}

TSession* TIndexTabletState::CreateSession(
    const NProto::TSession& proto,
    ui64 seqNo,
    bool readOnly,
    const TActorId& owner,
    const NProto::TSessionOptions& sessionOptions)
{
    auto session = std::make_unique<TSession>(proto, sessionOptions);
    session->UpdateSubSession(seqNo, readOnly, owner, GetGeneration());

    Impl->Sessions.PushBack(session.get());
    Impl->SessionById.emplace(session->GetSessionId(), session.get());
    TrackSessionOwner(owner, session.get());
    Impl->SessionByClient.emplace(session->GetClientId(), session.get());

    LOG_INFO(*TlsActivationContext, TFileStoreComponents::TABLET,
        "%s created session c: %s, s: %s, owner: %s",
        LogTag.c_str(),
        session->GetClientId().c_str(),
        session->GetSessionId().c_str(),
        owner.ToString().c_str());

    return session.release();
}

void TIndexTabletState::TrackSessionOwner(
    const TActorId& owner,
    TSession* session)
{
    // The main tablet holds the sessions: it tracks and destroys them,
    // and sends them to shards through SyncSessions (see
    // ScheduleSyncSessions). SessionByOwner is only used by the logic that
    // marks a session as orphan when its pipe disconnects, and only the
    // main tablet marks sessions as orphan.
    if (IsMainTablet()) {
        Impl->SessionByOwner.emplace(owner, session);
    }
}

NActors::TActorId TIndexTabletState::RecoverSession(
    TSession* session,
    ui64 sessionSeqNo,
    bool readOnly,
    const TActorId& owner)
{
    auto oldOwner =
        session->UpdateSubSession(
            sessionSeqNo,
            readOnly,
            owner,
            GetGeneration());
    if (oldOwner) {
        Impl->SessionByOwner.erase(oldOwner);

        LOG_INFO(*TlsActivationContext, TFileStoreComponents::TABLET,
            "%s removed old owner for session c: %s, s: %s, owner: %s",
            LogTag.c_str(),
            session->GetClientId().c_str(),
            session->GetSessionId().c_str(),
            oldOwner.ToString().c_str());
    }

    if (oldOwner != owner) {
        session->InactivityDeadline = {};

        session->Unlink();
        Impl->Sessions.PushBack(session);

        TrackSessionOwner(owner, session);

        LOG_INFO(*TlsActivationContext, TFileStoreComponents::TABLET,
            "%s added new owner for session c: %s, s: %s, owner: %s",
            LogTag.c_str(),
            session->GetClientId().c_str(),
            session->GetSessionId().c_str(),
            owner.ToString().c_str());
    }

    session->SetRecoveryTimestampUs(Now().MicroSeconds());

    return oldOwner;
}

TCreateOrRecoverSessionResult TIndexTabletState::CreateOrRecoverSession(
    const TActorContext& ctx,
    IIndexTabletDatabase& db,
    const NProto::TCreateSessionInternalRequest& request,
    const TActorId& owner,
    const NProto::TSessionOptions& sessionOptions)
{
    const auto& clientId = GetClientId(request);
    const auto& sessionId = GetSessionId(request);
    const auto& checkpointId = request.GetCheckpointId();
    const auto& originFqdn = GetOriginFqdn(request);
    const auto seqNo = request.GetMountSeqNumber();
    const auto readOnly = request.GetReadOnly();

    TCreateOrRecoverSessionResult result;

    // check if client reconnecting with known session id
    auto* session = FindSession(sessionId);
    if (session) {
        if (session->GetClientId() == clientId) {
            result.SessionId = session->GetSessionId();
            auto toKill = DoRecoverSession(
                db,
                *this,
                session,
                clientId,
                result.SessionId,
                checkpointId,
                seqNo,
                readOnly,
                owner,
                ctx);
            result.Recovered = true;
            if (toKill != owner) {
                const auto subSession =
                    session->SubSessions.GetSubSessionBySeqNo(seqNo);
                if (subSession) {
                    result.OwnerGeneration = subSession->OwnerGeneration;
                } else {
                    LOG_ERROR(ctx, TFileStoreComponents::TABLET,
                        "%s CreateSession c:%s, s:%s, seqno:%lu recovered "
                        "by session, but subsession was not found",
                        LogTag.c_str(),
                        clientId.c_str(),
                        session->GetSessionId().c_str(),
                        seqNo);
                }
                LOG_INFO(ctx, TFileStoreComponents::TABLET,
                    "%s CreateSession c:%s, s:%s, seqno:%lu recovered by session",
                    LogTag.c_str(),
                    clientId.c_str(),
                    session->GetSessionId().c_str(),
                    seqNo);
            } else {
                result.Error = MakeError(E_INVALID_STATE, "session seqno is too old");
                LOG_ERROR(ctx, TFileStoreComponents::TABLET,
                    "%s CreateSession c:%s, s:%s, seqno:%lu failed to restore session: %s",
                    LogTag.c_str(),
                    clientId.c_str(),
                    result.SessionId.c_str(),
                    seqNo,
                    FormatError(result.Error).c_str());
            }
        } else {
            result.Error = MakeError(E_INVALID_STATE, "session client id mismatch");
        }
        return result;
    }

    // check if there is existing session for the client
    if (request.GetRestoreClientSession()) {
        auto* session = FindSessionByClientId(clientId);
        if (session) {
            LOG_INFO(ctx, TFileStoreComponents::TABLET,
                "%s CreateSession c:%s, s:%s recovered by client",
                LogTag.c_str(),
                clientId.c_str(),
                session->GetSessionId().c_str());

            result.SessionId = session->GetSessionId();

            DoRecoverSession(
                db,
                *this,
                session,
                clientId,
                result.SessionId,
                checkpointId,
                seqNo,
                readOnly,
                owner,
                ctx);
            const auto subSession =
                session->SubSessions.GetSubSessionBySeqNo(seqNo);
            if (subSession) {
                result.OwnerGeneration = subSession->OwnerGeneration;
            } else {
                LOG_ERROR(ctx, TFileStoreComponents::TABLET,
                    "%s CreateSession c:%s, s:%s, seqno:%lu recovered by "
                    "client, but subsession was not found",
                    LogTag.c_str(),
                    clientId.c_str(),
                    session->GetSessionId().c_str(),
                    seqNo);
            }
            result.Recovered = true;

            return result;
        }

        LOG_INFO(ctx, TFileStoreComponents::TABLET,
            "%s CreateSession: no session available for client c: %s",
            LogTag.c_str(),
            clientId.c_str());
    }

    if (!sessionId) {
        result.Error = MakeError(E_ARGUMENT, "empty session id");
        return result;
    }

    result.SessionId = sessionId;
    LOG_INFO(ctx, TFileStoreComponents::TABLET,
        "%s CreateSession c:%s, s:%s, n:%lu creating new session",
        LogTag.c_str(),
        clientId.c_str(),
        result.SessionId.c_str(),
        seqNo);

    auto* newSession = CreateSession(
        db,
        clientId,
        result.SessionId,
        checkpointId,
        originFqdn,
        seqNo,
        readOnly,
        owner,
        sessionOptions);
    const auto subSession =
        newSession->SubSessions.GetSubSessionBySeqNo(seqNo);
    if (subSession) {
        result.OwnerGeneration = subSession->OwnerGeneration;
    } else {
        LOG_ERROR(ctx, TFileStoreComponents::TABLET,
            "%s CreateSession c:%s, s:%s, seqno:%lu created new session, "
            "but subsession was not found",
            LogTag.c_str(),
            clientId.c_str(),
            newSession->GetSessionId().c_str(),
            seqNo);
    }

    return result;
}

TSession* TIndexTabletState::FindSessionToRecover(
    const NProto::TCreateSessionInternalRequest& request) const
{
    const auto& clientId = GetClientId(request);

    if (auto* session = FindSession(GetSessionId(request))) {
        // a session of another client is not recovered
        return session->GetClientId() == clientId ? session : nullptr;
    }

    return request.GetRestoreClientSession()
        ? FindSessionByClientId(clientId)
        : nullptr;
}

TSession* TIndexTabletState::FindSession(const TString& sessionId) const
{
    auto it = Impl->SessionById.find(sessionId);
    if (it != Impl->SessionById.end()) {
        return it->second;
    }

    return nullptr;
}

TSession* TIndexTabletState::FindSessionByClientId(const TString& clientId) const
{
    auto it = Impl->SessionByClient.find(clientId);
    if (it != Impl->SessionByClient.end()) {
        return it->second;
    }

    return nullptr;
}

TSession* TIndexTabletState::FindSession(
    const TString& clientId,
    const TString& sessionId,
    ui64 seqNo) const
{
    auto* session = FindSession(sessionId);
    if (session &&
        session->IsValid() &&
        session->GetClientId() == clientId &&
        session->HasSeqNo(seqNo))
    {
        return session;
    }

    return nullptr;
}

void TIndexTabletState::OrphanSession(const TActorId& owner, TInstant deadline)
{
    auto it = Impl->SessionByOwner.find(owner);
    if (it == Impl->SessionByOwner.end()) {
        return; // not a session pipe
    }

    auto* session = it->second;

    LOG_INFO(*TlsActivationContext, TFileStoreComponents::TABLET,
        "%s orphaning session c: %s, s: %s, owner: %s",
        LogTag.c_str(),
        session->GetClientId().c_str(),
        session->GetSessionId().c_str(),
        owner.ToString().c_str());

    if (!session->DeleteSubSession(owner)) {
        session->InactivityDeadline = deadline;

        session->Unlink();
        Impl->OrphanSessions.PushBack(session);

        Impl->SessionByOwner.erase(it);

        LOG_INFO(*TlsActivationContext, TFileStoreComponents::TABLET,
            "%s removed last owner for session c: %s, s: %s, owner: %s",
            LogTag.c_str(),
            session->GetClientId().c_str(),
            session->GetSessionId().c_str(),
            owner.ToString().c_str());
    }
}

void TIndexTabletState::ResetSession(
    IIndexTabletDatabase& db,
    TSession* session,
    const TMaybe<TString>& state)
{
    LOG_INFO(*TlsActivationContext, TFileStoreComponents::TABLET,
        "%s resetting session c: %s, s: %s",
        LogTag.c_str(),
        session->GetClientId().c_str(),
        session->GetSessionId().c_str());

    auto handle = session->Handles.begin();
    while (handle != session->Handles.end()) {
        DestroyHandle(db, &*(handle++));
    }

    auto lock = session->Locks.begin();
    while (lock != session->Locks.end()) {
        auto& cur = *(lock++);
        auto range = MakeLockRange(cur, cur.GetNodeId());
        ReleaseLock(db, session, range);
    }

    while (auto entryId = session->PopDupCacheEntry(0)) {
        db.DeleteSessionDupCacheEntry(session->GetSessionId(), entryId);
    }

    if (state) {
        session->SetSessionState(*state);
        db.WriteSession(*session);
        AddSessionHistoryEntry(
            db,
            TSessionHistoryEntry(
                *session,
                ++Impl->MaxSessionHistoryEntryId,
                TSessionHistoryEntry::RESET),
            SessionHistoryEntryCount);
    }
}

void TIndexTabletState::RemoveSession(
    IIndexTabletDatabase& db,
    const TString& sessionId)
{
    auto* session = FindSession(sessionId);
    TABLET_VERIFY(session);

    // no need to update state before session deletion
    ResetSession(db, session, {});

    db.DeleteSession(sessionId);
    AddSessionHistoryEntry(
        db,
        TSessionHistoryEntry(
            *session,
            ++Impl->MaxSessionHistoryEntryId,
            TSessionHistoryEntry::DELETE),
        SessionHistoryEntryCount);

    DecrementUsedSessionsCount(db);

    RemoveSession(session);
}

void TIndexTabletState::RemoveSession(TSession* session)
{
    LOG_INFO(*TlsActivationContext, TFileStoreComponents::TABLET,
        "%s removing session c: %s, s: %s",
        LogTag.c_str(),
        session->GetClientId().c_str(),
        session->GetSessionId().c_str());

    for (const auto& s: session->GetSubSessions()) {
        Impl->SessionByOwner.erase(s);
    }

    std::unique_ptr<TSession> holder(session);
    session->Unlink();

    Impl->SessionById.erase(session->GetSessionId());
    Impl->SessionByClient.erase(session->GetClientId());
}

TVector<TSession*> TIndexTabletState::GetTimedOutSessions(TInstant now) const
{
    TVector<TSession*> result;
    for (auto& session: Impl->OrphanSessions) {
        if (session.InactivityDeadline < now) {
            result.push_back(&session);
        } else {
            break;
        }
    }

    return result;
}

auto TIndexTabletState::DescribeSessions() const
    -> TVector<NProtoPrivate::TTabletSessionInfo>
{
    TVector<NProtoPrivate::TTabletSessionInfo> sessionInfos;
    auto addSessionInfos = [&] (const TSessionList& sessions, bool isOrphan) {
        for (const auto& session: sessions) {
            NProtoPrivate::TTabletSessionInfo sessionInfo;
            sessionInfo.SetSessionId(session.GetSessionId());
            sessionInfo.SetClientId(session.GetClientId());
            sessionInfo.SetSessionState(session.GetSessionState());
            sessionInfo.SetMaxSeqNo(session.GetMaxSeqNo());
            sessionInfo.SetMaxRwSeqNo(session.GetMaxRwSeqNo());
            sessionInfo.SetIsOrphan(isOrphan);
            sessionInfos.push_back(std::move(sessionInfo));
        }
    };

    addSessionInfos(Impl->Sessions, false);
    addSessionInfos(Impl->OrphanSessions, true);

    return sessionInfos;
}

const TSessionHistoryList& TIndexTabletState::GetSessionHistoryList() const
{
    return Impl->SessionHistoryList;
}

void TIndexTabletState::AddSessionHistoryEntry(
    IIndexTabletDatabase& db,
    const TSessionHistoryEntry& entry,
    size_t maxEntryCount)
{
    Impl->SessionHistoryList.push_back(entry);
    db.WriteSessionHistoryEntry(entry);
    ui64 entryToDelete = 0;
    if (Impl->SessionHistoryList.size() > maxEntryCount) {
        entryToDelete = Impl->SessionHistoryList.front().GetEntryId();
        Impl->SessionHistoryList.pop_front();
    }
    if (entryToDelete) {
        db.DeleteSessionHistoryEntry(entryToDelete);
    }
}

TIndexTabletState::TCreateSessionRequests
TIndexTabletState::BuildCreateSessionRequests(
    const THashSet<TString>& sessionsToExclude) const
{
    TCreateSessionRequests requests;
    for (const auto& s: Impl->Sessions) {
        if (sessionsToExclude.contains(s.GetSessionId())) {
            continue;
        }

        NProto::TCreateSessionInternalRequest request;
        request.MutableHeaders()->SetSessionId(s.GetSessionId());
        request.MutableHeaders()->SetClientId(s.GetClientId());
        // FileSystemId is deliberately not set
        request.SetCheckpointId(s.GetCheckpointId());
        // being explicit about our intentions
        request.SetReadOnly(false);
        // we are passing SessionId, no need for the restore flag
        request.SetRestoreClientSession(false);
        request.SetMountSeqNumber(s.GetMaxRwSeqNo());

        requests.push_back(std::move(request));
    }
    return requests;
}

TVector<TMonSessionInfo> TIndexTabletState::GetActiveSessionInfos() const
{
    TVector<TMonSessionInfo> sessionInfos;
    for (const auto& p: Impl->SessionByClient) {
        sessionInfos.emplace_back();
        auto& info = sessionInfos.back();
        info.ClientId = p.first;
        info.ProtoInfo = *p.second;
        info.SubSessions = p.second->SubSessions.GetAllSubSessions();
        info.InactivityDeadline = p.second->InactivityDeadline;
    }
    return sessionInfos;
}

TVector<TMonSessionInfo> TIndexTabletState::GetOrphanSessionInfos() const
{
    TVector<TMonSessionInfo> sessionInfos;
    for (const auto& session: Impl->OrphanSessions) {
        sessionInfos.emplace_back();
        auto& info = sessionInfos.back();
        info.ClientId = session.GetClientId();
        info.ProtoInfo = session;
        info.SubSessions = session.SubSessions.GetAllSubSessions();
        info.InactivityDeadline = session.InactivityDeadline;
    }
    return sessionInfos;
}

bool TIndexTabletState::HasSessions() const
{
    return !Impl->SessionById.empty();
}

TSessionsStats TIndexTabletState::CalculateSessionsStats() const
{
    TSessionsStats stats{
        .ActiveSessionsCount = static_cast<ui32>(Impl->SessionByClient.size()),
        // Note: the Size() of TIntrusiveList has linear complexity yet it is
        // negligible as orphan sessions are way too uncommon
        .OrphanSessionsCount = static_cast<ui32>(Impl->OrphanSessions.Size()),
    };

    // recalculating these stats on purpose to be able to perform basic
    // validation of the counters (UsedSessionsCount should be equal to the sum
    // of Stateless and Stateful SessionsCount)
    for (const auto& s: Impl->Sessions) {
        if (s.GetSessionState()) {
            ++stats.StatefulSessionsCount;
        } else {
            ++stats.StatelessSessionsCount;
        }

        // HandleStatsByNode stats
        {
            const size_t size = s.HandleStatsByNode.StatsSize();
            const size_t totalSize = s.HandleStatsByNode.TotalSize();
            stats.HandleStatsByNodeMaxSize =
                Max(stats.HandleStatsByNodeMaxSize, size);
            stats.HandleStatsByNodeSumSize += size;
            stats.HandleStatsByNodeMaxTotalSize =
                Max(stats.HandleStatsByNodeMaxTotalSize, totalSize);
            stats.HandleStatsByNodeSumTotalSize += totalSize;
        }
    }

    return stats;
}

////////////////////////////////////////////////////////////////////////////////
// Handles

ui64 TIndexTabletState::GenerateHandle() const
{
    ui64 h;
    do {
        h = ShardedId(RandomNumber<ui64>(), GetFileSystem().GetShardNo());
    } while (!h || Impl->HandleById.contains(h));

    return h;
}

TSessionHandle* TIndexTabletState::CreateHandle(
    TSession* session,
    const NProto::TSessionHandle& proto)
{
    auto handle = std::make_unique<TSessionHandle>(session, proto);

    if (HasFlag(handle->GetFlags(), NProto::TCreateHandleRequest::E_DIRECT)) {
        ++Impl->HandlesStats.UsedDirectHandlesCount;
    }

    // TIndexTabletState::CreateHandle is called from
    // TIndexTabletState::LoadSessions. Therefore, we can count the number of
    // 'bad' handles that use the seventh byte, and then wait until all such
    // 'bad' handles are gone. After that, we can safely use the freed seventh
    // byte to store long shard numbers.
    if (IsSeventhByteUsed(handle->GetHandle())) {
        ++Impl->HandlesStats.SevenBytesHandlesCount;
    }

    session->Handles.PushBack(handle.get());
    session->HandleStatsByNode.RegisterHandle(proto);
    Impl->HandleById.emplace(handle->GetHandle(), handle.get());
    Impl->NodeRefsByHandle[proto.GetNodeId()]++;

    {
        const auto nodeId = handle->GetNodeId();
        const auto flags = handle->GetFlags();
        ChangeNodeCounters(Impl->NodeToSessionStat.GetKind(nodeId), -1);
        if (HasFlag(flags, NProto::TCreateHandleRequest::E_WRITE)) {
            ChangeNodeCounters(
                Impl->NodeToSessionStat.AddWrite(
                    nodeId,
                    session->GetSessionId()),
                1);
        } else if (HasFlag(flags, NProto::TCreateHandleRequest::E_READ)) {
            ChangeNodeCounters(
                Impl->NodeToSessionStat.AddRead(
                    nodeId,
                    session->GetSessionId()),
                1);
        }
    }

    return handle.release();
}

void TIndexTabletState::RemoveHandle(TSessionHandle* handle)
{
    if (HasFlag(handle->GetFlags(), NProto::TCreateHandleRequest::E_DIRECT)) {
        --Impl->HandlesStats.UsedDirectHandlesCount;
    }

    if (IsSeventhByteUsed(handle->GetHandle())) {
        --Impl->HandlesStats.SevenBytesHandlesCount;
    }

    std::unique_ptr<TSessionHandle> holder(handle);

    handle->Unlink();
    Impl->HandleById.erase(handle->GetHandle());

    auto it = Impl->NodeRefsByHandle.find(handle->GetNodeId());
    TABLET_VERIFY(it != Impl->NodeRefsByHandle.end());
    TABLET_VERIFY(it->second > 0);

    if (--(it->second) == 0) {
        Impl->NodeRefsByHandle.erase(it);
    }
    if (auto* session = handle->Session) {
        session->HandleStatsByNode.UnregisterHandle(*handle);
    }

    {
        const auto nodeId = handle->GetNodeId();
        ChangeNodeCounters(Impl->NodeToSessionStat.GetKind(nodeId), -1);
        if (HasFlag(handle->GetFlags(), NProto::TCreateHandleRequest::E_WRITE))
        {
            ChangeNodeCounters(
                Impl->NodeToSessionStat.RemoveWrite(
                    nodeId,
                    handle->GetSessionId()),
                1);
        } else if (
            HasFlag(handle->GetFlags(), NProto::TCreateHandleRequest::E_READ))
        {
            ChangeNodeCounters(
                Impl->NodeToSessionStat.RemoveRead(
                    nodeId,
                    handle->GetSessionId()),
                1);
        }
    }
}

TSessionHandle* TIndexTabletState::FindHandle(ui64 handle) const
{
    auto it = Impl->HandleById.find(handle);
    if (it != Impl->HandleById.end()) {
        return it->second;
    }

    return nullptr;
}

bool TIndexTabletState::HasPendingCreateHandleCommit(ui64 handle) const
{
    return Impl->PendingCreateHandleCommits.contains(handle);
}

void TIndexTabletState::StartCreateHandleCommit(ui64 handle)
{
    Impl->PendingCreateHandleCommits.insert(handle);
}

void TIndexTabletState::EndCreateHandleCommit(ui64 handle)
{
    Impl->PendingCreateHandleCommits.erase(handle);
}

void TIndexTabletState::ChangeNodeCounters(
    const TNodeToSessionStat::EKind nodeKind,
    i64 amount)
{
    switch (nodeKind) {
        case TNodeToSessionStat::EKind::None:
            break;
        case TNodeToSessionStat::EKind::NodesOpenForWritingBySingleSession:
            Impl->NodeToSessionCounters.NodesOpenForWritingBySingleSession += amount;
            break;
        case TNodeToSessionStat::EKind::NodesOpenForWritingByMultipleSessions:
            Impl->NodeToSessionCounters.NodesOpenForWritingByMultipleSessions +=
                amount;
            break;
        case TNodeToSessionStat::EKind::NodesOpenForReadingBySingleSession:
            Impl->NodeToSessionCounters.NodesOpenForReadingBySingleSession += amount;
            break;
        case TNodeToSessionStat::EKind::NodesOpenForReadingByMultipleSessions:
            Impl->NodeToSessionCounters.NodesOpenForReadingByMultipleSessions +=
                amount;
            break;
    }
}

TSessionHandle* TIndexTabletState::CreateHandle(
    IIndexTabletDatabase& db,
    TSession* session,
    ui64 handleId,
    ui64 nodeId,
    ui64 commitId,
    ui32 flags)
{
    NProto::TSessionHandle proto;
    proto.SetSessionId(session->GetSessionId());
    proto.SetHandle(handleId);
    proto.SetNodeId(nodeId);
    proto.SetCommitId(commitId);
    proto.SetFlags(flags);

    db.WriteSessionHandle(proto);
    IncrementUsedHandlesCount(db);

    return CreateHandle(session, proto);
}

TSessionHandle* TIndexTabletState::CreateHandle(
    IIndexTabletDatabase& db,
    TSession* session,
    ui64 nodeId,
    ui64 commitId,
    ui32 flags)
{
    return CreateHandle(
        db,
        session,
        GenerateHandle(),
        nodeId,
        commitId,
        flags);
}

NProto::TError TIndexTabletState::RegisterHandle(
    IIndexTabletDatabase& db,
    TSession* session,
    ui64 handleId,
    ui64 nodeId,
    ui64 commitId,
    ui32 flags)
{
    const ui32 shardNo = ExtractShardNo(handleId);
    const ui32 expectedShardNo = GetFileSystem().GetShardNo();
    if (shardNo != expectedShardNo) {
        return MakeError(E_INVALID_STATE, TStringBuilder()
            << "handle shard mismatch: " << handleId
            << ", shard: " << shardNo
            << ", expected shard: " << expectedShardNo);
    }

    if (const auto* handle = FindHandle(handleId)) {
        if (handle->Session != session || handle->GetNodeId() != nodeId) {
            return MakeError(E_INVALID_STATE, TStringBuilder()
                << "handle collision: " << handleId
                << ", session: " << session->GetSessionId()
                << ", node: " << nodeId
                << ", existing session: " << handle->GetSessionId()
                << ", existing node: " << handle->GetNodeId());
        }

        // The handle is already registered - nothing to do.
        return {};
    }

    const auto* handle =
        CreateHandle(db, session, handleId, nodeId, commitId, flags);
    if (!handle) {
        return MakeError(E_INVALID_STATE, ReportFailedToCreateHandle(
            TStringBuilder() << "RegisterHandle: " << handleId
                << ", session: " << session->GetSessionId()
                << ", node: " << nodeId));
    }

    return {};
}

// This method is unsafe because it accepts a handleId that may not follow the
// conventions enforced by TIndexTabletState::GenerateHandle. We need this
// method for testing purposes, such as verifying the response to handles with
// an incorrect shard number.
TSessionHandle* TIndexTabletState::UnsafeCreateHandle(
    IIndexTabletDatabase& db,
    TSession* session,
    ui64 handleId,
    ui64 nodeId,
    ui64 commitId,
    ui32 flags)
{
    return CreateHandle(db, session, handleId, nodeId, commitId, flags);
}

void TIndexTabletState::DestroyHandle(
    IIndexTabletDatabase& db,
    TSessionHandle* handle)
{
    db.DeleteSessionHandle(
        handle->GetSessionId(),
        handle->GetHandle());

    DecrementUsedHandlesCount(db);

    ReleaseLocks(db, handle->GetHandle());

    Impl->ReadAheadCache.OnDestroyHandle(
        handle->GetNodeId(),
        handle->GetHandle());

    RemoveHandle(handle);
}

bool TIndexTabletState::HasOpenHandles(ui64 nodeId) const
{
    auto it = Impl->NodeRefsByHandle.find(nodeId);
    if (it != Impl->NodeRefsByHandle.end()) {
        TABLET_VERIFY(it->second > 0);
        return true;
    }

    return false;
}

////////////////////////////////////////////////////////////////////////////////
// Locks

TSessionLock* TIndexTabletState::FindLock(ui64 lockId) const
{
    auto it = Impl->LockById.find(lockId);
    if (it != Impl->LockById.end()) {
        return it->second;
    }

    return nullptr;
}

TRangeLockOperationResult TIndexTabletState::CreateLock(
    TSession* session,
    const NProto::TSessionLock& proto,
    const TLockRange* range)
{
    auto lock = std::make_unique<TSessionLock>(session, proto);

    session->Locks.PushBack(lock.get());
    Impl->LockById.emplace(lock->GetLockId(), lock.get());
    Impl->LocksByHandle.emplace(lock->GetHandle(), lock.get());

    const auto& rangeRef = range ? *range : ConvertTo<TLockRange>(proto);

    auto result = Impl->RangeLocks.Acquire(
        session->GetSessionId(),
        proto.GetLockId(),
        rangeRef);

    TABLET_VERIFY(lock.release());
    return result;
}

void TIndexTabletState::RemoveLock(TSessionLock* lock)
{
    std::unique_ptr<TSessionLock> holder(lock);

    lock->Unlink();
    Impl->LockById.erase(lock->GetLockId());

    auto [it, end] = Impl->LocksByHandle.equal_range(lock->GetHandle());
    it = std::find(it, end, std::pair<const ui64, TSessionLock*>(lock->GetHandle(), lock));
    TABLET_VERIFY_C(it != end, "failed to find lock by handle: " << lock->ShortDebugString());

    Impl->LocksByHandle.erase(it);
}

TRangeLockOperationResult TIndexTabletState::AcquireLock(
    IIndexTabletDatabase& db,
    TSession* session,
    ui64 handle,
    const TLockRange& range)
{
    const auto& sessionId = session->GetSessionId();

    ui64 lockId = IncrementLastLockId(db);

    auto proto = MakeSessionLock(handle, range, sessionId, lockId);

    IncrementUsedLocksCount(db);
    db.WriteSessionLock(proto);

    auto result = CreateLock(session, proto, &range);
    if (result.Failed()) {
        LOG_DEBUG(
            *TlsActivationContext,
            TFileStoreComponents::TABLET,
            result.Error.GetMessage());
        return result;
    }
    const TVector<ui64>& removedLocks = result.RemovedLockIds();

    TStringStream out;
    Dump(out, LogTag, "acquire", session, removedLocks.size(), range);
    LOG_DEBUG(*TlsActivationContext, TFileStoreComponents::TABLET, out.Str());

    for (ui64 removedLockId: removedLocks) {
        auto* removedLock = FindLock(removedLockId);
        TABLET_VERIFY(removedLock && removedLock->Session == session);

        db.DeleteSessionLock(sessionId, removedLockId);
        RemoveLock(removedLock);
    }

    DecrementUsedLocksCount(db, removedLocks.size());
    return result;
}

TRangeLockOperationResult TIndexTabletState::ReleaseLock(
    IIndexTabletDatabase& db,
    TSession* session,
    const TLockRange& range)
{
    const auto& sessionId = session->GetSessionId();

    auto result = Impl->RangeLocks.Release(sessionId, range);
    if (result.Failed()) {
        LOG_DEBUG(
            *TlsActivationContext,
            TFileStoreComponents::TABLET,
            result.Error.GetMessage());

        return result;
    }

    const TVector<ui64>& removedLocks = result.RemovedLockIds();
    if (removedLocks.empty()) {
        LOG_DEBUG(
            *TlsActivationContext,
            TFileStoreComponents::TABLET,
            "Failed to remove any locked range, will be treated as success");
    }

    TStringStream out;
    Dump(out, LogTag, "release", session, removedLocks.size(), range);
    LOG_DEBUG(*TlsActivationContext, TFileStoreComponents::TABLET, out.Str());

    for (ui64 removedLockId: removedLocks) {
        auto* removedLock = FindLock(removedLockId);
        TABLET_VERIFY(removedLock && removedLock->Session == session);

        db.DeleteSessionLock(sessionId, removedLockId);
        RemoveLock(removedLock);
    }

    DecrementUsedLocksCount(db, removedLocks.size());
    return result;
}

TRangeLockOperationResult TIndexTabletState::TestLock(
    TSession* session,
    const TSessionHandle* handle,
    const TLockRange& range) const
{
    if (!IsLockingAllowed(handle, range)) {
        return TRangeLockOperationResult(
            ErrorIncompatibleFileOpenMode(),
            range.LockMode);
    }
    return Impl->RangeLocks.Test(session->GetSessionId(), range);
}

void TIndexTabletState::ReleaseLocks(
    IIndexTabletDatabase& db,
    ui64 handle)
{
    TSmallVec<TSessionLock*> locks;
    auto [it, end] = Impl->LocksByHandle.equal_range(handle);
    for (; it != end; ++it) {
        locks.push_back(it->second);
    }

    for (const auto *lock: locks) {
        auto range = MakeLockRange(*lock, lock->GetNodeId());
        ReleaseLock(db, lock->Session, range);
    }
}

#define FILESTORE_IMPLEMENT_DUPCACHE(name, ...)                                \
void TIndexTabletState::AddDupCacheEntry(                                      \
    IIndexTabletDatabase& db,                                                  \
    TSession* session,                                                         \
    ui64 requestId,                                                            \
    const NProto::T##name##Response& response,                                 \
    ui32 maxEntries)                                                           \
{                                                                              \
    if (!requestId || !maxEntries) {                                           \
        return;                                                                \
    }                                                                          \
                                                                               \
    NProto::TDupCacheEntry entry;                                              \
    entry.SetSessionId(session->GetSessionId());                               \
    entry.SetEntryId(session->GenerateDupCacheEntryId());                      \
    entry.SetRequestId(requestId);                                             \
    *entry.Mutable##name() = response;                                         \
                                                                               \
    db.WriteSessionDupCacheEntry(entry);                                       \
    session->AddDupCacheEntry(std::move(entry), false);                        \
                                                                               \
    while (auto entryId = session->PopDupCacheEntry(maxEntries)) {             \
        db.DeleteSessionDupCacheEntry(session->GetSessionId(), entryId);       \
    }                                                                          \
}                                                                              \
                                                                               \
bool TIndexTabletState::GetDupCacheEntry(                                      \
    const TDupCacheEntry* entry,                                               \
    NProto::T##name##Response& response)                                       \
{                                                                              \
    if (entry->Committed && entry->Has##name()) {                              \
        response = entry->Get##name();                                         \
    } else if (!entry->Committed) {                                            \
        *response.MutableError() = ErrorDuplicate();                           \
    } else if (!entry->Has##name()) {                                          \
        ReportInvalidDupCacheEntry(TStringBuilder()                            \
            << "invalid request dup cache type: "                              \
            << entry->ShortUtf8DebugString().Quote());                         \
        return false;                                                          \
    }                                                                          \
                                                                               \
    return true;                                                               \
}                                                                              \
// FILESTORE_IMPLEMENT_DUPCACHE

FILESTORE_DUPCACHE_REQUESTS(FILESTORE_IMPLEMENT_DUPCACHE)

#undef FILESTORE_IMPLEMENT_DUPCACHE

void TIndexTabletState::PatchDupCacheEntry(
    IIndexTabletDatabase& db,
    const TString& sessionId,
    ui64 requestId,
    NProto::TCreateNodeResponse response)
{
    if (!requestId) {
        return;
    }

    auto* session = FindSession(sessionId);
    if (!session) {
        return;
    }

    auto* entry = session->AccessDupEntry(requestId);
    if (!entry) {
        return;
    }

    *entry->MutableCreateNode()->MutableNode() =
        std::move(*response.MutableNode());
    db.WriteSessionDupCacheEntry(*entry);
}

void TIndexTabletState::PatchDupCacheEntry(
    IIndexTabletDatabase& db,
    const TString& sessionId,
    ui64 requestId,
    NProto::TRenameNodeResponse response)
{
    if (!requestId) {
        return;
    }

    auto* session = FindSession(sessionId);
    if (!session) {
        return;
    }

    auto* entry = session->AccessDupEntry(requestId);
    if (!entry) {
        return;
    }

    *entry->MutableRenameNode() = std::move(response);
    db.WriteSessionDupCacheEntry(*entry);
}

void TIndexTabletState::CommitDupCacheEntry(
    const TString& sessionId,
    ui64 requestId)
{
    if (auto* session = FindSession(sessionId)) {
        session->CommitDupCacheEntry(requestId);
    }
}

}   // namespace NCloud::NFileStore::NStorage
