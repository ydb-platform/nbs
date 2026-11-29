#include "tablet_actor.h"
#include "shard_request_actor.h"

#include <cloud/filestore/libs/storage/core/helpers.h>
#include <cloud/filestore/private/api/protos/tablet.pb.h>

#include <util/generic/is_in.h>
#include <util/string/join.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

using namespace NKikimr;
using namespace NKikimr::NTabletFlatExecutor;

namespace {

////////////////////////////////////////////////////////////////////////////////

void FillFeatures(
    const NProto::TFileSystem& fileSystem,
    const NProto::TFileSystemStats& fileSystemStats,
    const TStorageConfig& config,
    NProto::TFileStore& fileStore)
{
    auto* features = fileStore.MutableFeatures();
    features->SetTwoStageReadEnabled(config.GetTwoStageReadEnabled());
    features->SetTwoStageReadThreshold(config.GetTwoStageReadThreshold());
    features->SetThreeStageWriteEnabled(config.GetThreeStageWriteEnabled());
    features->SetTwoStageReadDisabledForHDD(
        config.GetTwoStageReadDisabledForHDD());
    features->SetThreeStageWriteDisabledForHDD(
        config.GetThreeStageWriteDisabledForHDD());
    features->SetEntryTimeout(config.GetEntryTimeout().MilliSeconds());
    features->SetRegularFileEntryTimeout(
        config.GetRegularFileEntryTimeout().MilliSeconds());
    features->SetNegativeEntryTimeout(
        config.GetNegativeEntryTimeout().MilliSeconds());
    features->SetAttrTimeout(config.GetAttrTimeout().MilliSeconds());
    features->SetXAttrCacheTimeout(
        config.GetXAttrCacheTimeout().MilliSeconds());
    features->SetXAttrCacheLimit(config.GetXAttrCacheLimit());
    features->SetNodeRefCacheLimit(config.GetNodeRefCacheLimit());
    features->SetNodeAttrsCacheLimit(config.GetNodeAttrsCacheLimit());
    features->SetThreeStageWriteThreshold(config.GetThreeStageWriteThreshold());

    auto preferredBlockSizeMultiplier =
        config.GetPreferredBlockSizeMultiplier();
    if (preferredBlockSizeMultiplier) {
        features->SetPreferredBlockSize(
            fileStore.GetBlockSize() * preferredBlockSizeMultiplier);
    } else {
        features->SetPreferredBlockSize(fileStore.GetBlockSize());
    }
    features->SetAsyncDestroyHandleEnabled(
        config.GetAsyncDestroyHandleEnabled());
    features->SetAsyncDestroyReadOnlyHandleEnabled(
        config.GetAsyncDestroyReadOnlyHandleEnabled());
    features->SetAsyncCreateHandleEnabled(
        config.GetAsyncCreateHandleEnabled());
    features->SetAsyncHandleOperationIdlePeriod(
        config.GetAsyncHandleOperationIdlePeriod().MilliSeconds());
    features->SetAsyncHandleOperationDrainPeriod(
        config.GetAsyncHandleOperationDrainPeriod().MilliSeconds());
    features->SetAsyncHandleOperationBatchSize(
        config.GetAsyncHandleOperationBatchSize());

    features->SetGuestWriteBackCacheEnabled(
        config.GetGuestWriteBackCacheEnabled());

    features->SetGuestPageCacheDisabled(config.GetGuestPageCacheDisabled());
    features->SetExtendedAttributesDisabled(
        config.GetExtendedAttributesDisabled());

    features->SetServerWriteBackCacheEnabled(
        config.GetServerWriteBackCacheEnabled());
    features->SetServerWriteBackCacheStateFileSize(
        config.GetServerWriteBackCacheStateFileSize());
    features->SetServerWriteBackCacheFlushWritesInParallelEnabled(
        config.GetServerWriteBackCacheFlushWritesInParallelEnabled());

    features->SetParentlessFilesOnly(config.GetParentlessFilesOnly());
    features->SetAllowHandlelessIO(config.GetAllowHandlelessIO());

    features->SetDirectoryHandlesStorageEnabled(
        config.GetDirectoryHandlesStorageEnabled());

    if (config.GetDirectoryHandlesStorageEnabled()) {
        features->SetDirectoryHandlesTableSize(
            config.GetDirectoryHandlesTableSize());
        features->SetDirectoryHandlesPersistentHandleMaxSize(
            config.GetDirectoryHandlesPersistentHandleMaxSize());
    }

    features->SetDirectoryCreationInShardsEnabled(
        fileSystem.GetDirectoryCreationInShardsEnabled());

    // HasXAttrs is false only if LazyXAttrsEnabled == true and we know for sure that
    // there are no XAttrs in the filesystem
    const bool hasXAttrs =
        !config.GetLazyXAttrsEnabled() ||
        fileSystemStats.GetHasXAttrs() !=
            static_cast<ui64>(TIndexTabletActor::EHasXAttrs::False);
    features->SetHasXAttrs(hasXAttrs);

    features->SetMaxBackground(config.GetMaxBackground());
    features->SetMaxFuseLoopThreads(config.GetMaxFuseLoopThreads());
    features->SetMaxRequestSize(config.GetMaxRequestSize());

    features->SetZeroCopyWriteEnabled(config.GetZeroCopyWriteEnabled());

    features->SetFSyncQueueDisabled(config.GetFSyncQueueDisabled());

    features->SetGuestHandleKillPrivV2Enabled(
        config.GetGuestHandleKillPrivV2Enabled());

    features->SetTabletDirectRdmaEnabled(config.GetTabletDirectRdmaEnabled());

    features->SetGuestPosixAclEnabled(fileSystem.GetGuestPosixAclEnabled());

    features->SetZeroCopyReadEnabled(config.GetZeroCopyReadEnabled());

    features->SetBlockChecksumsInProfileLogEnabled(
        config.GetBlockChecksumsInProfileLogEnabled());

    features->SetReadBlobDisabled(config.GetReadBlobDisabled());
    features->SetWriteBlobDisabled(config.GetWriteBlobDisabled());

    features->SetUnconfirmedFlowEnabled(
        config.GetAddingUnconfirmedDataEnabled());

    features->SetUseListNodesInternal(config.GetUseListNodesInternal());

    features->SetUseCustomReadDataResponseParser(
        config.GetUseCustomReadDataResponseParser());

    features->SetAvailabilityTrackingEnabled(
        config.GetAvailabilityTrackingEnabled());
    features->SetAvailabilityTrackingInterval(
        config.GetAvailabilityTrackingInterval().MilliSeconds());

    features->SetStatFileStoreCacheTTL(
        config.GetStatFileStoreCacheTTL().MilliSeconds());

    features->SetExternalReadDataPayload(config.GetExternalReadDataPayload());
    features->SetExternalWriteDataPayloadEnabled(
        config.GetExternalWriteDataPayloadEnabled());
    features->SetEnableRdmaForWrites(config.GetEnableRdmaForWrites());
    features->SetWriteDataZeroBlockStatsEnabled(
        config.GetWriteDataZeroBlockStatsEnabled());
    features->SetLazyShardSessionsEnabled(config.GetLazyShardSessionsEnabled());
}

////////////////////////////////////////////////////////////////////////////////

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

// Checks whether the session already has the subsession of the request the
// way the request wants it to be.
bool HasSubSession(
    const TSession& session,
    const NProtoPrivate::TCreateSessionRequest& request)
{
    const auto subSession =
        session.SubSessions.GetSubSessionBySeqNo(request.GetMountSeqNumber());
    return session.GetClientId() == GetClientId(request)
        && subSession
        && subSession->ReadOnly == request.GetReadOnly();
}

// Checks whether CreateSession changes the parameters of an existing session:
// what the client sets by this request and what the shards should have the
// same. The shards should get such a change before the client gets the
// response, so the request is sent to all of them. A request which changes
// nothing is not sent: the shards get the session lazily.
//
// NB: all the fields of a session - of NProto::TSession, TSession and
// TSubSession - are taken into account here. If you add a field, add it here
// as well: either CreateSession can't change it, or the shards don't need it,
// or it should be compared with the request.
bool AreSessionParamsChanged(
    const TSession& session,
    const NProtoPrivate::TCreateSessionRequest& request)
{
    // SessionId, ClientId: the session is found by them.
    //
    // CheckpointId, OriginFqdn: set when the session is created, CreateSession
    // doesn't change them in an existing session.
    //
    // SessionState: set by ResetSession.
    //
    // RecoveryTimestampUs, InactivityDeadline, the owner of a subsession and
    // its generation: any CreateSession changes them, but they describe the
    // connection of the client to this tablet. A shard has its own ones.
    //
    // The handles, the locks and the like are not set by CreateSession.
    //
    // SubSessionSenders: goes with SubSessionsNotInShards, see below.
    //
    // What is left is the subsession of the request, i.e. its seqno and its
    // mode. MaxSeqNo and MaxRwSeqNo are derived from the subsessions.

    const ui64 seqNo = request.GetMountSeqNumber();
    const bool readOnly = request.GetReadOnly();

    // MaxSeqNo: the subsession is new, e.g. a VM is being migrated. A shard
    // which doesn't know it takes DestroySession of the old subsession for
    // the destruction of the whole session.
    if (seqNo > session.GetMaxSeqNo()) {
        return true;
    }

    // MaxRwSeqNo: the subsession starts to write. A shard which doesn't know
    // it ignores ResetSession of this subsession.
    if (!readOnly && seqNo > session.GetMaxRwSeqNo()) {
        return true;
    }

    // TSubSession::ReadOnly: the mode of the subsession changes in any other
    // way. If the session doesn't have the subsession though its seqno is not
    // new, the client is connecting again, e.g. after the restart of the
    // tablet. It's not a change.
    const auto subSession = session.SubSessions.GetSubSessionBySeqNo(seqNo);
    if (subSession && subSession->ReadOnly != readOnly) {
        return true;
    }

    // SubSessionsNotInShards: the request changes nothing, but some shards
    // might not have got the latest change of the subsession. The request is
    // likely to be the retry of the one which has failed in these shards.
    return IsIn(session.GetSubSessionsNotInShards(), seqNo);
}

void Convert(
    const NProto::TFileSystem& fileSystem,
    const ui64 nodesCount,
    NProto::TFileStore& fileStore)
{
    fileStore.SetFileSystemId(fileSystem.GetFileSystemId());
    fileStore.SetProjectId(fileSystem.GetProjectId());
    fileStore.SetFolderId(fileSystem.GetFolderId());
    fileStore.SetCloudId(fileSystem.GetCloudId());
    fileStore.SetBlockSize(fileSystem.GetBlockSize());
    fileStore.SetBlocksCount(fileSystem.GetBlocksCount());
    // TODO need set ConfigVersion?
    fileStore.SetNodesCount(nodesCount);
    fileStore.SetStorageMediaKind(fileSystem.GetStorageMediaKind());
    // TODO(#8034): switch to shard topology
    fileStore.MutableShardFileSystemIds()->CopyFrom(
        fileSystem.GetShardFileSystemIds());
    fileStore.SetShardNo(fileSystem.GetShardNo());
}

////////////////////////////////////////////////////////////////////////////////

using TCreateShardSessionsActorBase = TShardRequestActor<
    TEvIndexTablet::TEvCreateSessionRequest,
    TEvIndexTablet::TEvCreateSessionResponse>;

class TCreateShardSessionsActor: public TCreateShardSessionsActorBase
{
public:
    using TCreateShardSessionsActorBase::TCreateShardSessionsActorBase;

protected:
    void OnResponse(const NProtoPrivate::TCreateSessionResponse& record)
        override
    {
        if (!record.GetAdapterModeEnabled() || !Response) {
            return;
        }

        // the sender of the request should know that a shard works in adapter
        // mode even if it doesn't get the features
        Response->Record.SetAdapterModeEnabled(true);
        if (Response->Record.HasFileStore()) {
            auto* f = Response->Record.MutableFileStore()->MutableFeatures();
            ProcessAdapterModeFeatures(*f);
        }
    }
};

using TDestroyStaleShardSessionActor = TShardRequestActor<
    TEvIndexTablet::TEvDestroySessionRequest,
    TEvIndexTablet::TEvDestroySessionResponse>;

// sends all the sessions which a shard needs in a single request
using TCreateSessionsInShardActor = TShardRequestActor<
    TEvIndexTablet::TEvCreateSessionsRequest,
    TEvIndexTablet::TEvCreateSessionsResponse>;

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::HandleCreateSession(
    const TEvIndexTablet::TEvCreateSessionRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    LOG_DEBUG(ctx, TFileStoreComponents::TABLET,
        "%s CreateSession: %s",
        LogTag.c_str(),
        ProtoMessagePrinter.ToString(msg->Record).c_str());

    auto requestInfo = CreateRequestInfo(
        ev->Sender,
        ev->Cookie,
        msg->CallContext);
    requestInfo->StartedTs = ctx.Now();

    // TODO(#6310): Replace with a proper check. We need to test whether
    // filesystem create operation has completed, expected-shard-count
    // heuristic is too fragile.
    const auto expectedShardCount =
        CalculateMinExpectedShardCount(Config->GetMaxShardCount());
    const auto actualShardCount = GetFileSystem().ShardFileSystemIdsSize();
    if (actualShardCount < expectedShardCount) {
        auto message = TStringBuilder() << "Shard count smaller than expected: "
            << actualShardCount << " < " << expectedShardCount;
        const bool shouldReject =
            Config->GetEnforceCorrectFileSystemShardCountUponSessionCreation();
        if (shouldReject) {
            LOG_INFO(ctx, TFileStoreComponents::TABLET,
                "%s CreateSession rejected: %s",
                LogTag.c_str(),
                message.c_str());

            using TResponse = TEvIndexTablet::TEvCreateSessionResponse;
            auto response = std::make_unique<TResponse>(
                MakeError(E_REJECTED, std::move(message)));
            NCloud::Reply(ctx, *requestInfo, std::move(response));
            return;
        }

        LOG_INFO(ctx, TFileStoreComponents::TABLET,
            "%s CreateSession: %s",
            LogTag.c_str(),
            message.c_str());
    }

    if (msg->Record.GetShardFileSystemId()) {
        CreateSessionInShard(ctx, std::move(requestInfo), msg->Record);
        return;
    }

    AddInFlightRequest<TEvIndexTablet::TCreateSessionMethod>(*requestInfo);
    OnSessionRequestStarted(GetClientId(msg->Record));

    ExecuteTx<TCreateSession>(
        ctx,
        std::move(requestInfo),
        std::move(msg->Record));
}

void TIndexTabletActor::CreateSessionInShard(
    const TActorContext& ctx,
    TRequestInfoPtr requestInfo,
    const NProtoPrivate::TCreateSessionRequest& request)
{
    const auto& clientId = GetClientId(request);
    const auto& sessionId = GetSessionId(request);
    const auto seqNo = request.GetMountSeqNumber();
    const auto& shardId = request.GetShardFileSystemId();

    using TResponse = TEvIndexTablet::TEvCreateSessionResponse;

    if (!IsMainTablet()
            || !IsIn(GetFileSystem().GetShardFileSystemIds(), shardId))
    {
        auto response = std::make_unique<TResponse>(MakeError(
            E_ARGUMENT,
            TStringBuilder() << "invalid shard: " << shardId.Quote()));
        NCloud::Reply(ctx, *requestInfo, std::move(response));
        return;
    }

    // The session itself is not changed: the client which already has the
    // session is going to use the shard.
    const auto* session = FindSession(clientId, sessionId, seqNo);
    const auto subSession = session
        ? session->SubSessions.GetSubSessionBySeqNo(seqNo)
        : std::nullopt;
    if (!subSession) {
        auto response = std::make_unique<TResponse>(
            ErrorInvalidSession(clientId, sessionId, seqNo));
        NCloud::Reply(ctx, *requestInfo, std::move(response));
        return;
    }

    auto response = std::make_unique<TResponse>();
    response->Record.SetSessionId(sessionId);

    CreateSessionsInShards(
        ctx,
        std::move(requestInfo),
        BuildCreateSessionRequest(*session, seqNo, subSession->ReadOnly),
        std::move(response),
        {shardId});
}

////////////////////////////////////////////////////////////////////////////////

bool TIndexTabletActor::PrepareTx_CreateSession(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TCreateSession& args)
{
    Y_UNUSED(ctx);
    Y_UNUSED(tx);
    Y_UNUSED(args);

    return true;
}

void TIndexTabletActor::ExecuteTx_CreateSession(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TCreateSession& args)
{
    const auto& clientId = GetClientId(args.Request);
    const auto& sessionId = GetSessionId(args.Request);
    const auto& checkpointId = args.Request.GetCheckpointId();
    const auto& originFqdn = GetOriginFqdn(args.Request);
    const auto seqNo = args.Request.GetMountSeqNumber();
    const auto readOnly = args.Request.GetReadOnly();

    const auto owner = args.RequestInfo->Sender;

    auto db = CreateIndexTabletDatabase(tx.DB);

    const bool hasShards = IsMainTablet()
        && !GetFileSystem().GetShardFileSystemIds().empty();

    // A request which changes the parameters of an existing session is sent
    // to all the shards. It can't be processed while the sync is sending this
    // session to a shard.
    const auto canRecover = [&] (const TSession& session) {
        args.ParamsChanged =
            hasShards && AreSessionParamsChanged(session, args.Request);
        if (args.ParamsChanged && IsSessionBeingSynced(clientId)) {
            args.Error = MakeError(
                E_REJECTED,
                "the session is being synced with the shards");
            return false;
        }

        return true;
    };

    // The shards don't have the subsession the way it has become here until
    // all of them confirm the request. It should be known after a restart as
    // well, since the request might be retried then: the session is written
    // the way it is now.
    const auto onRecovered = [&] (TSession& session) {
        if (args.ParamsChanged) {
            session.OnSubSessionChanged(seqNo);
            db->WriteSession(session);
        }
    };

    // check if client reconnecting with known session id
    auto* session = FindSession(sessionId);
    if (session) {
        if (session->GetClientId() == clientId) {
            if (!canRecover(*session)) {
                return;
            }

            args.SessionId = session->GetSessionId();
            auto toKill = DoRecoverSession(
                *db,
                *this,
                session,
                clientId,
                args.SessionId,
                checkpointId,
                seqNo,
                readOnly,
                owner,
                ctx);
            onRecovered(*session);
            args.SessionInterrupted = true;
            if (toKill != owner) {
                const auto subSession =
                    session->SubSessions.GetSubSessionBySeqNo(seqNo);
                if (subSession) {
                    args.OwnerGeneration = subSession->OwnerGeneration;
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
                args.Error = MakeError(E_INVALID_STATE, "session seqno is too old");
                LOG_ERROR(ctx, TFileStoreComponents::TABLET,
                    "%s CreateSession c:%s, s:%s, seqno:%lu failed to restore session: %s",
                    LogTag.c_str(),
                    clientId.c_str(),
                    args.SessionId.c_str(),
                    seqNo,
                    FormatError(args.Error).c_str());
            }
        } else {
            args.Error = MakeError(E_INVALID_STATE, "session client id mismatch");
        }
        return;
    }

    // check if there is existing session for the client
    if (args.Request.GetRestoreClientSession()) {
        auto* session = FindSessionByClientId(clientId);
        if (session) {
            if (!canRecover(*session)) {
                return;
            }

            LOG_INFO(ctx, TFileStoreComponents::TABLET,
                "%s CreateSession c:%s, s:%s recovered by client",
                LogTag.c_str(),
                clientId.c_str(),
                session->GetSessionId().c_str());

            args.SessionId = session->GetSessionId();

            DoRecoverSession(
                *db,
                *this,
                session,
                clientId,
                args.SessionId,
                checkpointId,
                seqNo,
                readOnly,
                owner,
                ctx);
            onRecovered(*session);
            const auto subSession =
                session->SubSessions.GetSubSessionBySeqNo(seqNo);
            if (subSession) {
                args.OwnerGeneration = subSession->OwnerGeneration;
            } else {
                LOG_ERROR(ctx, TFileStoreComponents::TABLET,
                    "%s CreateSession c:%s, s:%s, seqno:%lu recovered by "
                    "client, but subsession was not found",
                    LogTag.c_str(),
                    clientId.c_str(),
                    session->GetSessionId().c_str(),
                    seqNo);
            }
            args.SessionInterrupted = true;

            return;
        }

        LOG_INFO(ctx, TFileStoreComponents::TABLET,
            "%s CreateSession: no session available for client c: %s",
            LogTag.c_str(),
            clientId.c_str());
    }

    if (!sessionId) {
        args.Error = MakeError(E_ARGUMENT, "empty session id");
        return;
    }

    args.SessionId = sessionId;
    LOG_INFO(ctx, TFileStoreComponents::TABLET,
        "%s CreateSession c:%s, s:%s, n:%lu creating new session",
        LogTag.c_str(),
        clientId.c_str(),
        args.SessionId.c_str(),
        seqNo);

    const auto sessionOptions = TSession::CreateSessionOptions(Config);

    auto* newSession = CreateSession(
        *db,
        clientId,
        args.SessionId,
        checkpointId,
        originFqdn,
        seqNo,
        readOnly,
        owner,
        sessionOptions);
    const auto subSession =
        newSession->SubSessions.GetSubSessionBySeqNo(seqNo);
    if (subSession) {
        args.OwnerGeneration = subSession->OwnerGeneration;
    } else {
        LOG_ERROR(ctx, TFileStoreComponents::TABLET,
            "%s CreateSession c:%s, s:%s, seqno:%lu created new session, "
            "but subsession was not found",
            LogTag.c_str(),
            clientId.c_str(),
            newSession->GetSessionId().c_str(),
            seqNo);
    }
}

void TIndexTabletActor::CompleteTx_CreateSession(
    const TActorContext& ctx,
    TTxIndexTablet::TCreateSession& args)
{
    RemoveInFlightRequest(*args.RequestInfo);

    // The request is completed either here, when it's replied to, or by the
    // shards if it's sent to them.
    const TString clientId = GetClientId(args.Request);

    if (args.SessionInterrupted) {
        DeleteUnconfirmedDataForSession(args.SessionId, ctx);
    }

    using TResponse = TEvIndexTablet::TEvCreateSessionResponse;

    if (HasError(args.Error)) {
        LOG_WARN(ctx, TFileStoreComponents::TABLET,
            "%s CreateSession failed (%s)",
            LogTag.c_str(),
            FormatError(args.Error).c_str());

        auto response = std::make_unique<TResponse>(std::move(args.Error));
        NCloud::Reply(ctx, *args.RequestInfo, std::move(response));
        OnSessionRequestCompleted(ctx, clientId);
        return;
    }

    auto* session = FindSession(args.SessionId);
    if (!session) {
        auto message = TStringBuilder() << "Session " << args.SessionId
            << " destroyed during creation";
        LOG_WARN(ctx, TFileStoreComponents::TABLET,
            "%s %s",
            LogTag.c_str(),
            message.c_str());

        auto response =
            std::make_unique<TResponse>(MakeError(E_REJECTED, message));
        NCloud::Reply(ctx, *args.RequestInfo, std::move(response));
        OnSessionRequestCompleted(ctx, clientId);
        return;
    }

    auto response = std::make_unique<TResponse>(args.Error);
    response->Record.SetSessionId(std::move(args.SessionId));
    response->Record.SetSessionState(session->GetSessionState());
    response->Record.SetOwnerGeneration(args.OwnerGeneration);
    if (!args.Request.GetNoFileStoreInfo()) {
        auto& fileStore = *response->Record.MutableFileStore();
        Convert(GetFileSystem(), GetNodesCount(), fileStore);
        FillFeatures(
            GetFileSystem(),
            GetFileSystemStats(),
            *Config,
            fileStore);

        //
        // The effective value: the tablet reads the config only upon start
        // and doesn't send any events in dry run mode.
        //

        fileStore.MutableFeatures()->SetFileSystemEventsEnabled(
            IsFileSystemEventsEnabled() &&
            !IsFileSystemEventsDryRunModeEnabled());

        LOG_DEBUG(
            ctx,
            TFileStoreComponents::TABLET,
            "%s New session TFileStoreFeatures '%s'",
            LogTag.c_str(),
            fileStore.GetFeatures().ShortDebugString().c_str());
    }

    if (GetFileSystem().GetIsFastShard()) {
        response->Record.SetAdapterModeEnabled(true);
        if (!args.Request.GetNoFileStoreInfo()) {
            auto* f = response->Record.MutableFileStore()->MutableFeatures();
            ProcessAdapterModeFeatures(*f);
        }
    }

    TVector<TString> shardIds;
    // there's no point in returning shard list unless it's main filesystem
    // tablet (in which case shard list is needed to perform request forwarding
    // to shards in TStorageServiceActor)
    if (IsMainTablet()) {
        for (const auto& shardId: GetFileSystem().GetShardFileSystemIds()) {
            shardIds.push_back(shardId);
        }
    }
    if (shardIds.empty()) {
        LOG_INFO(ctx, TFileStoreComponents::TABLET,
            "%s CreateSession completed (%s)",
            LogTag.c_str(),
            FormatError(args.Error).c_str());

        NCloud::Reply(ctx, *args.RequestInfo, std::move(response));
        OnSessionRequestCompleted(ctx, clientId);
        return;
    }

    if (Config->GetLazyShardSessionsEnabled() && !args.ParamsChanged) {
        // The session is created in the shards lazily: a shard gets it upon
        // CreateSession for this shard, which the client sends before it
        // uses the shard, or from the sync. A shard which works in adapter
        // mode tells it in its response to that request.

        LOG_INFO(ctx, TFileStoreComponents::TABLET,
            "%s CreateSession completed, the shards will get the session"
            " lazily (%s)",
            LogTag.c_str(),
            FormatError(args.Error).c_str());

        NCloud::Reply(ctx, *args.RequestInfo, std::move(response));
        OnSessionRequestCompleted(ctx, clientId);

        RequestSyncSessions(ctx);
        return;
    }

    LOG_INFO(ctx, TFileStoreComponents::TABLET,
        "%s CreateSession completed - local (%s)",
        LogTag.c_str(),
        FormatError(args.Error).c_str());

    const ui64 seqNo = args.Request.GetMountSeqNumber();
    const auto actorId = CreateSessionsInShards(
        ctx,
        std::move(args.RequestInfo),
        std::move(args.Request),
        std::move(response),
        std::move(shardIds),
        clientId);

    if (args.ParamsChanged) {
        // all the shards have the subsession when they respond to this actor
        session->SubSessionSenders[seqNo] = actorId;
    }
}

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::HandleCreateSessions(
    const TEvIndexTablet::TEvCreateSessionsRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    LOG_INFO(ctx, TFileStoreComponents::TABLET,
        "%s CreateSessions: %d sessions",
        LogTag.c_str(),
        msg->Record.SessionsSize());

    auto requestInfo = CreateRequestInfo(
        ev->Sender,
        ev->Cookie,
        msg->CallContext);
    requestInfo->StartedTs = ctx.Now();

    AddInFlightRequest<TEvIndexTablet::TCreateSessionsMethod>(*requestInfo);

    ExecuteTx<TCreateSessions>(
        ctx,
        std::move(requestInfo),
        std::move(msg->Record));
}

bool TIndexTabletActor::PrepareTx_CreateSessions(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TCreateSessions& args)
{
    Y_UNUSED(ctx);
    Y_UNUSED(tx);
    Y_UNUSED(args);

    return true;
}

void TIndexTabletActor::ExecuteTx_CreateSessions(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TCreateSessions& args)
{
    for (auto& session: args.Sessions) {
        // The sessions are sent by the sync of the main tablet. It's not the
        // client which connects anew, and it doesn't know what has happened
        // here since it asked: the client might have already created the
        // session in this tablet on its own. A session which is the way the
        // sync wants it to be is left as is: recovering it would interrupt
        // it, i.e. drop the data which its client is writing.
        const auto* existing = FindSession(GetSessionId(session.Request));
        if (existing && HasSubSession(*existing, session.Request)) {
            continue;
        }

        ExecuteTx_CreateSession(ctx, tx, session);
    }
}

void TIndexTabletActor::CompleteTx_CreateSessions(
    const TActorContext& ctx,
    TTxIndexTablet::TCreateSessions& args)
{
    RemoveInFlightRequest(*args.RequestInfo);

    NProto::TError error;
    for (const auto& session: args.Sessions) {
        if (session.SessionInterrupted) {
            DeleteUnconfirmedDataForSession(session.SessionId, ctx);
        }

        // A session which can't be created doesn't prevent the creation of
        // the other ones, but the sender should know that it hasn't created
        // all of them.
        if (HasError(session.Error)) {
            LOG_WARN(ctx, TFileStoreComponents::TABLET,
                "%s CreateSessions: failed to create session c:%s, s:%s (%s)",
                LogTag.c_str(),
                GetClientId(session.Request).c_str(),
                GetSessionId(session.Request).c_str(),
                FormatError(session.Error).c_str());

            if (!HasError(error)) {
                error = session.Error;
            }
        }
    }

    LOG_INFO(ctx, TFileStoreComponents::TABLET,
        "%s CreateSessions completed: %lu sessions (%s)",
        LogTag.c_str(),
        args.Sessions.size(),
        FormatError(error).c_str());

    auto response =
        std::make_unique<TEvIndexTablet::TEvCreateSessionsResponse>(error);
    NCloud::Reply(ctx, *args.RequestInfo, std::move(response));
}

////////////////////////////////////////////////////////////////////////////////

bool TIndexTabletActor::PrepareTx_WriteSession(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TWriteSession& args)
{
    Y_UNUSED(ctx);
    Y_UNUSED(tx);
    Y_UNUSED(args);

    return true;
}

void TIndexTabletActor::ExecuteTx_WriteSession(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TWriteSession& args)
{
    Y_UNUSED(ctx);

    // the session might have been destroyed already
    if (const auto* session = FindSession(args.SessionId)) {
        auto db = CreateIndexTabletDatabase(tx.DB);
        db->WriteSession(*session);
    }
}

void TIndexTabletActor::CompleteTx_WriteSession(
    const TActorContext& ctx,
    TTxIndexTablet::TWriteSession& args)
{
    LOG_DEBUG(ctx, TFileStoreComponents::TABLET,
        "%s WriteSession completed (%s)",
        LogTag.c_str(),
        args.SessionId.Quote().c_str());
}

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::HandleSyncShardSessions(
    const TEvIndexTabletPrivate::TEvSyncShardSessionsRequest::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    auto* msg = ev->Get();

    auto& batch = SyncSessionsBatch;
    if (batch.RequestInfo) {
        // the sync sends the batches one by one
        using TResponse = TEvIndexTabletPrivate::TEvSyncShardSessionsResponse;
        auto response = std::make_unique<TResponse>(MakeError(
            E_REJECTED,
            "another batch of shard sessions is being sent"));
        NCloud::Reply(ctx, *ev, std::move(response));
        return;
    }

    batch.RequestInfo =
        CreateRequestInfo(ev->Sender, ev->Cookie, msg->CallContext);
    for (auto& shard: msg->Shards) {
        batch.ShardSessionsInfos.push_back(SendSessionsToShard(ctx, shard));
    }

    if (batch.Shards.empty()) {
        // there is nothing to wait for
        CompleteSyncSessionsBatch(ctx);
    }
}

TEvIndexTabletPrivate::TShardSessionsInfo
TIndexTabletActor::SendSessionsToShard(
    const NActors::TActorContext& ctx,
    TEvIndexTabletPrivate::TSyncShardSessionsRequest::TShard& shard)
{
    THashSet<TString> filter;
    for (auto& s: *shard.Sessions.MutableSessions()) {
        const auto* session = FindSession(s.GetSessionId());

        // The shard doesn't need the session if it's active there and if the
        // shard isn't behind the main tablet.
        const bool upToDate =
            !session || s.GetMaxRwSeqNo() >= session->GetMaxRwSeqNo();
        if (!s.GetIsOrphan() && upToDate) {
            filter.insert(*s.MutableSessionId());
        }

        // The shard has a session the main tablet doesn't know about at
        // all (not even as orphan) - stale, remove it. We don't touch a
        // session that is orphan on main: it may still come back before
        // its InactivityDeadline.
        if (!session) {
            NProtoPrivate::TDestroySessionRequest request;
            request.MutableHeaders()->SetClientId(s.GetClientId());
            request.MutableHeaders()->SetSessionId(s.GetSessionId());

            auto actor = std::make_unique<TDestroyStaleShardSessionActor>(
                LogTag,
                SelfId(),
                nullptr,   // requestInfo
                std::move(request),
                TVector<TString>{shard.ShardId},
                nullptr);   // response

            auto actorId = NCloud::Register(ctx, std::move(actor));
            WorkerActors.insert(actorId);
        }
    }

    TEvIndexTabletPrivate::TShardSessionsInfo info;
    info.ShardId = shard.ShardId;
    const bool lazy = Config->GetLazyShardSessionsEnabled();
    // the sessions which the shard gets in a single request
    NProtoPrivate::TCreateSessionsRequest sessions;
    TVector<TString> clientIds;
    for (auto& request: BuildCreateSessionRequests(filter)) {
        auto clientId = GetClientId(request);
        if (lazy) {
            auto* state = SessionSyncStates.FindPtr(clientId);
            if (state && state->InProgress) {
                // The session is being changed by a request of its client,
                // or it might be. The sync leaves it out and is launched
                // again when the request is completed.
                state->SkippedBySync = true;
                continue;
            }
        }

        if (shard.BatchEnabled) {
            // the session requests of the client are rejected until the
            // shard responds
            OnSessionSyncStarted(clientId);
            clientIds.push_back(std::move(clientId));
            *sessions.AddSessions() = std::move(request);
        } else {
            // The shard can't get its sessions in a single request, e.g. it
            // works in adapter mode: each session is sent by its own request.
            const auto actorId = CreateSessionsInShards(
                ctx,
                nullptr, // requestInfo
                std::move(request),
                nullptr, // response
                {info.ShardId},
                TString(),  // clientId
                lazy ? Config->GetShardSessionsSyncTimeout() : TDuration());

            if (lazy) {
                // These requests are a part of the batch as well: the batch
                // waits for them, and the session requests of the client are
                // rejected until the shard responds.
                OnSessionSyncStarted(clientId);
                SyncSessionsBatch.Shards.emplace(
                    actorId,
                    TSyncSessionsBatch::TShard{
                        info.ShardId,
                        {std::move(clientId)}});
            }
        }

        ++info.SessionCount;
    }

    if (sessions.SessionsSize()) {
        auto actor = std::make_unique<TCreateSessionsInShardActor>(
            LogTag,
            SelfId(),
            nullptr,   // requestInfo
            std::move(sessions),
            TVector<TString>{info.ShardId},
            nullptr,   // response
            TString(),   // clientId
            Config->GetShardSessionsSyncTimeout());

        auto actorId = NCloud::Register(ctx, std::move(actor));
        WorkerActors.insert(actorId);
        // The batch is completed when all its shards have responded. A shard
        // which doesn't respond in time is not waited for.
        SyncSessionsBatch.Shards.emplace(
            actorId,
            TSyncSessionsBatch::TShard{info.ShardId, std::move(clientIds)});
    }

    return info;
}

void TIndexTabletActor::CompleteSyncSessionsBatch(
    const NActors::TActorContext& ctx)
{
    auto batch = std::move(SyncSessionsBatch);
    SyncSessionsBatch = {};

    using TResponse = TEvIndexTabletPrivate::TEvSyncShardSessionsResponse;
    auto response = std::make_unique<TResponse>();
    response->ShardSessionsInfos = std::move(batch.ShardSessionsInfos);
    NCloud::Reply(ctx, *batch.RequestInfo, std::move(response));
}

TActorId TIndexTabletActor::CreateSessionsInShards(
    const NActors::TActorContext& ctx,
    TRequestInfoPtr requestInfo,
    NProtoPrivate::TCreateSessionRequest request,
    std::unique_ptr<TEvIndexTablet::TEvCreateSessionResponse> response,
    TVector<TString> shardIds,
    TString clientId,
    TDuration timeout)
{
    TString logTag = TStringBuilder() << LogTag
        << " s=" << request.GetHeaders().GetSessionId()
        << " c=" << request.GetHeaders().GetClientId();

    LOG_INFO(ctx, TFileStoreComponents::TABLET,
        "%s Creating shard sessions (%s)",
        logTag.c_str(),
        JoinSeq(",", shardIds).c_str());

    //
    // The returned FileStore structure can be huge for filesystems with many
    // shards. At the same time it's actually not used at all - it's only needed
    // by the storage service layer, not by other tablets. And the storage
    // service layer gets it from the main tablet.
    //

    request.SetNoFileStoreInfo(true);

    auto actor = std::make_unique<TCreateShardSessionsActor>(
        std::move(logTag),
        SelfId(),
        std::move(requestInfo),
        std::move(request),
        std::move(shardIds),
        std::move(response),
        std::move(clientId),
        timeout);

    auto actorId = NCloud::Register(ctx, std::move(actor));
    WorkerActors.insert(actorId);
    return actorId;
}

}   // namespace NCloud::NFileStore::NStorage
