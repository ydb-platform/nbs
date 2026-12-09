#include "tablet_actor.h"
#include "shard_request_actor.h"

#include <cloud/filestore/private/api/protos/tablet.pb.h>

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

void ProcessAdapterModeFeatures(NProto::TFileStoreFeatures& f)
{
    //
    // Adapter mode doesn't support multiple-stage IO yet. Disabling
    // multiple-stage IO for the whole FS for simplicity if at least one shard
    // is configured in adapter mode.
    //

    f.SetTwoStageReadEnabled(false);
    f.SetThreeStageWriteEnabled(false);

    // Adapter mode doesn't support external read/write data payloads yet.
    // Disabling external read/write data payloads for the whole FS for
    // simplicity if at least one shard is configured in adapter mode.
    f.SetExternalReadDataPayload(false);
    f.SetExternalWriteDataPayloadEnabled(false);
}

////////////////////////////////////////////////////////////////////////////////

using TCreateShardSessionsActorBase = TShardRequestActor<
    TEvIndexTablet::TEvCreateSessionInternalRequest,
    TEvIndexTablet::TEvCreateSessionInternalResponse>;

class TCreateShardSessionsActor: public TCreateShardSessionsActorBase
{
public:
    using TCreateShardSessionsActorBase::TCreateShardSessionsActorBase;

protected:
    void OnResponse(const NProto::TCreateSessionInternalResponse& record)
        override
    {
        if (record.GetAdapterModeEnabled()
                && Response
                && Response->Record.HasFileStore())
        {
            auto* f = Response->Record.MutableFileStore()->MutableFeatures();
            ProcessAdapterModeFeatures(*f);
        }
    }
};

using TDestroyStaleShardSessionActor = TShardRequestActor<
    TEvIndexTablet::TEvDestroySessionInternalRequest,
    TEvIndexTablet::TEvDestroySessionInternalResponse>;

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::HandleCreateSessionInternal(
    const TEvIndexTablet::TEvCreateSessionInternalRequest::TPtr& ev,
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
        LOG_INFO(ctx, TFileStoreComponents::TABLET,
            "%s CreateSession: shard count smaller than expected: %lu < %lu",
            LogTag.c_str(),
            static_cast<ui64>(actualShardCount),
            static_cast<ui64>(expectedShardCount));
    }

    AddInFlightRequest<TEvIndexTablet::TCreateSessionInternalMethod>(
        *requestInfo);

    ExecuteTx<TCreateSession>(
        ctx,
        std::move(requestInfo),
        std::move(msg->Record));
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

    // check if client reconnecting with known session id
    auto* session = FindSession(sessionId);
    if (session) {
        if (session->GetClientId() == clientId) {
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

    if (args.SessionInterrupted) {
        DeleteUnconfirmedDataForSession(args.SessionId, ctx);
    }

    using TResponse = TEvIndexTablet::TEvCreateSessionInternalResponse;

    if (HasError(args.Error)) {
        LOG_WARN(ctx, TFileStoreComponents::TABLET,
            "%s CreateSession failed (%s)",
            LogTag.c_str(),
            FormatError(args.Error).c_str());

        auto response = std::make_unique<TResponse>(std::move(args.Error));
        NCloud::Reply(ctx, *args.RequestInfo, std::move(response));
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
        return;
    }

    LOG_INFO(ctx, TFileStoreComponents::TABLET,
        "%s CreateSession completed - local (%s)",
        LogTag.c_str(),
        FormatError(args.Error).c_str());

    CreateSessionsInShards(
        ctx,
        std::move(args.RequestInfo),
        std::move(args.Request),
        std::move(response),
        std::move(shardIds));
}

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::HandleSyncShardSessions(
    const TEvIndexTablet::TEvSyncShardSessionsRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    LOG_INFO(ctx, TFileStoreComponents::TABLET,
        "%s SyncShardSessions: %d sessions to create, sender: %s",
        LogTag.c_str(),
        msg->Record.SessionsToCreateSize(),
        ToString(ev->Sender).c_str());

    if (IsMainTablet()) {
        // it's the main tablet which sends this request, to its shards
        auto response =
            std::make_unique<TEvIndexTablet::TEvSyncShardSessionsResponse>(
                MakeError(E_ARGUMENT, "the tablet is not a shard"));
        NCloud::Reply(ctx, *ev, std::move(response));
        return;
    }

    auto requestInfo = CreateRequestInfo(
        ev->Sender,
        ev->Cookie,
        msg->CallContext);
    requestInfo->StartedTs = ctx.Now();

    AddInFlightRequest<TEvIndexTablet::TSyncShardSessionsMethod>(*requestInfo);

    ExecuteTx<TSyncShardSessions>(
        ctx,
        std::move(requestInfo),
        std::move(msg->Record));
}

bool TIndexTabletActor::PrepareTx_SyncShardSessions(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TSyncShardSessions& args)
{
    Y_UNUSED(ctx);
    Y_UNUSED(tx);
    Y_UNUSED(args);

    return true;
}

void TIndexTabletActor::ExecuteTx_SyncShardSessions(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TSyncShardSessions& args)
{
    for (auto& session: args.SessionsToCreate) {
        ExecuteTx_CreateSession(ctx, tx, session);
    }
}

void TIndexTabletActor::CompleteTx_SyncShardSessions(
    const TActorContext& ctx,
    TTxIndexTablet::TSyncShardSessions& args)
{
    RemoveInFlightRequest(*args.RequestInfo);

    NProto::TError error;
    for (const auto& session: args.SessionsToCreate) {
        // A session which can't be created doesn't prevent the creation of
        // the other ones, but the sender should know that it hasn't created
        // all of them.
        if (HasError(session.Error)) {
            LOG_WARN(ctx, TFileStoreComponents::TABLET,
                "%s SyncShardSessions: failed to create session c:%s, s:%s"
                " (%s)",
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
        "%s SyncShardSessions completed: %lu sessions (%s)",
        LogTag.c_str(),
        args.SessionsToCreate.size(),
        FormatError(error).c_str());

    auto response =
        std::make_unique<TEvIndexTablet::TEvSyncShardSessionsResponse>(error);
    NCloud::Reply(ctx, *args.RequestInfo, std::move(response));
}

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::HandleSyncShardSessionsOneByOne(
    const TEvIndexTabletPrivate::TEvSyncShardSessionsOneByOneRequest::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    THashSet<TString> filter;
    for (auto& s: *ev->Get()->Sessions.MutableSessions()) {
        if (!s.GetIsOrphan()) {
            filter.insert(*s.MutableSessionId());
        }

        // The shard has a session the main tablet doesn't know about at
        // all (not even as orphan) - stale, remove it. We don't touch a
        // session that is orphan on main: it may still come back before
        // its InactivityDeadline.
        if (!FindSession(s.GetSessionId())) {
            NProto::TDestroySessionInternalRequest request;
            request.MutableHeaders()->SetClientId(s.GetClientId());
            request.MutableHeaders()->SetSessionId(s.GetSessionId());

            auto actor = std::make_unique<TDestroyStaleShardSessionActor>(
                LogTag,
                SelfId(),
                nullptr,   // requestInfo
                std::move(request),
                TVector<TString>{ev->Get()->ShardId},
                nullptr);   // response

            auto actorId = NCloud::Register(ctx, std::move(actor));
            WorkerActors.insert(actorId);
        }
    }
    TEvIndexTabletPrivate::TShardSessionsInfo info;
    info.ShardId = std::move(ev->Get()->ShardId);
    for (auto& request: BuildCreateSessionRequests(filter)) {
        CreateSessionsInShards(
            ctx,
            nullptr, // requestInfo
            std::move(request),
            nullptr, // response
            {info.ShardId});

        ++info.SessionCount;
    }

    using TResponse =
        TEvIndexTabletPrivate::TEvSyncShardSessionsOneByOneResponse;
    auto response = std::make_unique<TResponse>();
    response->Info = std::move(info);
    NCloud::Reply(ctx, *ev, std::move(response));
}

void TIndexTabletActor::CreateSessionsInShards(
    const NActors::TActorContext& ctx,
    TRequestInfoPtr requestInfo,
    NProto::TCreateSessionInternalRequest request,
    std::unique_ptr<TEvIndexTablet::TEvCreateSessionInternalResponse> response,
    TVector<TString> shardIds)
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
        std::move(response));

    auto actorId = NCloud::Register(ctx, std::move(actor));
    WorkerActors.insert(actorId);
}

}   // namespace NCloud::NFileStore::NStorage
