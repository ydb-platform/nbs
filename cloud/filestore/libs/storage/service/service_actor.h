#pragma once

#include "public.h"

#include "service_actor_worker_pool.h"
#include "service_private.h"
#include "service_state.h"

#include <cloud/filestore/libs/diagnostics/request_stats.h>
#include <cloud/filestore/libs/diagnostics/trace_serializer.h>
#include <cloud/filestore/libs/service/error.h>
#include <cloud/filestore/libs/service/request.h>
#include <cloud/filestore/libs/storage/api/service.h>
#include <cloud/filestore/libs/storage/api/tablet.h>
#include <cloud/filestore/libs/storage/core/config.h>
#include <cloud/filestore/libs/storage/core/request_info.h>
#include <cloud/filestore/libs/storage/model/utils.h>

#include <cloud/storage/core/libs/diagnostics/public.h>

#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>
#include <contrib/ydb/library/actors/core/events.h>
#include <contrib/ydb/library/actors/core/hfunc.h>
#include <contrib/ydb/library/actors/core/log.h>
#include <contrib/ydb/library/actors/core/mon.h>

#include <util/datetime/base.h>
#include <util/generic/maybe.h>

namespace NCloud::NFileStore::NProto {
    class TProfileLogRequestInfo;
}   // namespace NCloud::NFileStore::NProto

namespace NCloud::NFileStore::NStorage {

enum class EControlNamespaceEntry;

////////////////////////////////////////////////////////////////////////////////

// Returns false if the request is not completed and its response should not
// be sent: a shard has responded with E_FS_INVALID_SESSION, and the request
// is handed over to the service, see
// TStorageServiceActor::HandleInvalidShardSession.
template <typename TMethod>
[[nodiscard]] bool CompleteRequestImpl(
    const NActors::TActorContext& ctx,
    typename TMethod::TResponse::ProtoRecordType& record,
    TInFlightRequest *request,
    TInFlightRequestStorage& requestStorage,
    ui64 requestCookie);

////////////////////////////////////////////////////////////////////////////////

struct TWriteDataZeroCounters
{
    // All processed bytes (separate counter for correct counting)
    NMonitoring::TDynamicCounters::TCounterPtr CheckedBytes;
    NMonitoring::TDynamicCounters::TCounterPtr ZeroBlockBytes;
    NMonitoring::TDynamicCounters::TCounterPtr ZeroRequestBytes;
};

////////////////////////////////////////////////////////////////////////////////

class TStorageServiceActor final
    : public NActors::TActorBootstrapped<TStorageServiceActor>
{
private:
    const TStorageConfigPtr StorageConfig;
    const IProfileLogPtr ProfileLog;
    const ITraceSerializerPtr TraceSerializer;
    const TSystemCountersPtr SystemCounters;
    const NCloud::NStorage::IStatsFetcherPtr StatsFetcher;

    std::unique_ptr<TStorageServiceState> State;

    IRequestStatsRegistryPtr StatsRegistry;
    TInFlightRequestStoragePtr InFlightRequests;
    ui64 InFlightRequestCounter = 0;

    TReadDataActorPool ReadDataActorPool;
    TWriteDataActorPool WriteDataActorPool;

    using TCounterPtr = NMonitoring::TDynamicCounters::TCounterPtr;

    TCounterPtr CpuWaitCounter;

    TCounterPtr TotalFileSystemCount;
    TCounterPtr TotalTabletCount;
    TCounterPtr InFlightRequestCount;
    TCounterPtr CompletedRequestCountWithLogData;
    TCounterPtr CompletedRequestCountWithError;
    TCounterPtr CompletedRequestCountWithoutErrorOrLogData;
    TCounterPtr HardLinkFromShardDirToMainTabletNodeCount;

    TCounterPtr HddFileSystemCount;
    TCounterPtr HddTabletCount;

    TCounterPtr SsdFileSystemCount;
    TCounterPtr SsdTabletCount;

    TWriteDataZeroCounters WriteDataZeroCounters;

    TCounterPtr ReadDataActorPoolSize;
    TCounterPtr WriteDataActorPoolSize;

    NProto::EServiceState ServiceState = NProto::SERVICE_STATE_UNKNOWN;

    TMonotonic LastCpuWaitTs;

public:
    TStorageServiceActor(
        TStorageConfigPtr storageConfig,
        IRequestStatsRegistryPtr statsRegistry,
        IProfileLogPtr profileLog,
        ITraceSerializerPtr traceSerializer,
        TSystemCountersPtr systemCounters,
        NCloud::NStorage::IStatsFetcherPtr statsFetcher);
    ~TStorageServiceActor();

    void Bootstrap(const NActors::TActorContext& ctx);

private:
    void RegisterPages(const NActors::TActorContext& ctx);
    void RegisterCounters(const NActors::TActorContext& ctx);
    void ScheduleUpdateStats(const NActors::TActorContext& ctx);

    void HandleHttpInfo(
        const NActors::NMon::TEvHttpInfo::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleHttpInfo_Search(
        const NActors::NMon::TEvHttpInfo::TPtr& ev,
        const TString& filesystemId,
        const NActors::TActorContext& ctx);

    void HandleUpdateStats(
        const TEvServicePrivate::TEvUpdateStats::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleReleaseReadDataActor(
        const TEvServicePrivate::TEvReleaseReadDataActor::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleReleaseWriteDataActor(
        const TEvServicePrivate::TEvReleaseWriteDataActor::TPtr& ev,
        const NActors::TActorContext& ctx);

    template <typename TMethod>
    void ForwardRequest(
        const NActors::TActorContext& ctx,
        const typename TMethod::TRequest::TPtr& ev);

    template <typename TMethod>
    void ForwardRequestWithoutSession(
        const NActors::TActorContext& ctx,
        const typename TMethod::TRequest::TPtr& ev);

    template <typename TMethod>
    void ForwardRequestToShard(
        const NActors::TActorContext& ctx,
        const typename TMethod::TRequest::TPtr& ev,
        bool forceBehaveAsShard,
        ui64 entityId);

    // Overload for a caller that already validated the session
    template <typename TMethod>
    void ForwardRequestToShard(
        const NActors::TActorContext& ctx,
        const typename TMethod::TRequest::TPtr& ev,
        bool forceBehaveAsShard,
        ui64 entityId,
        TSessionInfo* session);

    template <typename TMethod>
    TSessionInfo* GetAndValidateSession(
        const NActors::TActorContext& ctx,
        const typename TMethod::TRequest::TPtr& ev);

    template <typename TMethod>
    void ForwardXAttrRequest(
        const NActors::TActorContext& ctx,
        const typename TMethod::TRequest::TPtr& ev,
        const TSessionInfo*);

    template <typename TMethod>
    void ReplyToXAttrRequest(
        const NActors::TActorContext& ctx,
        const typename TMethod::TRequest::TPtr& ev,
        std::unique_ptr<typename TMethod::TResponse> response,
        const TSessionInfo*);

    template <typename TMethod>
    void CompleteRequest(
        const NActors::TActorContext& ctx,
        const typename TMethod::TResponse::TPtr& ev);

    // Returns Nothing() when the control namespace feature is disabled,
    // otherwise classifies the (parent, name) pair or the ino into a control
    // namespace entry
    TMaybe<EControlNamespaceEntry> ClassifyControlNamespace(
        ui64 nodeId,
        TStringBuf name) const;

    TMaybe<EControlNamespaceEntry> ClassifyControlNamespace(ui64 ino) const;

    bool IsControlNamespaceReservedIno(ui64 nodeId) const;

    // Control namespace (".filestore-ctl") hooks - true if the request was
    // answered here and the caller should return
    bool TryHandleControlNamespaceGetNodeAttr(
        const NActors::TActorContext& ctx,
        const TEvService::TEvGetNodeAttrRequest::TPtr& ev,
        const TSessionInfo* session);
    bool TryHandleControlNamespaceCreateHandle(
        const NActors::TActorContext& ctx,
        const TEvService::TEvCreateHandleRequest::TPtr& ev,
        const TSessionInfo* session);
    bool TryHandleControlNamespaceCreateNode(
        const NActors::TActorContext& ctx,
        const TEvService::TEvCreateNodeRequest::TPtr& ev,
        const TSessionInfo* session);
    bool TryHandleControlNamespaceReadData(
        const NActors::TActorContext& ctx,
        const TEvService::TEvReadDataRequest::TPtr& ev,
        const TSessionInfo* session);
    bool TryHandleControlNamespaceWriteData(
        const NActors::TActorContext& ctx,
        const TEvService::TEvWriteDataRequest::TPtr& ev,
        const TSessionInfo* session);
    bool TryHandleControlNamespaceListNodes(
        const NActors::TActorContext& ctx,
        const TEvService::TEvListNodesRequest::TPtr& ev,
        const TSessionInfo* session);
    bool TryHandleControlNamespaceRenameNode(
        const NActors::TActorContext& ctx,
        const TEvService::TEvRenameNodeRequest::TPtr& ev,
        const TSessionInfo* session);
    bool TryHandleControlNamespaceUnlinkNode(
        const NActors::TActorContext& ctx,
        const TEvService::TEvUnlinkNodeRequest::TPtr& ev,
        const TSessionInfo* session);
    bool TryHandleControlNamespaceDestroyHandle(
        const NActors::TActorContext& ctx,
        const TEvService::TEvDestroyHandleRequest::TPtr& ev,
        const TSessionInfo* session);
    bool TryHandleControlNamespaceGetNodeXAttr(
        const NActors::TActorContext& ctx,
        const TEvService::TEvGetNodeXAttrRequest::TPtr& ev,
        const TSessionInfo* session);
    bool TryHandleControlNamespaceListNodeXAttr(
        const NActors::TActorContext& ctx,
        const TEvService::TEvListNodeXAttrRequest::TPtr& ev,
        const TSessionInfo* session);
    bool TryHandleControlNamespaceSetNodeXAttr(
        const NActors::TActorContext& ctx,
        const TEvService::TEvSetNodeXAttrRequest::TPtr& ev,
        const TSessionInfo* session);

    bool HandleRequests(STFUNC_SIG);

#define FILESTORE_DECLARE_REQUEST_RESPONSE(name, ns)                           \
    FILESTORE_IMPLEMENT_REQUEST(name, ns)                                      \
                                                                               \
    void Handle##name(                                                         \
        const ns::TEv##name##Response::TPtr& ev,                               \
        const NActors::TActorContext& ctx);                                    \

    FILESTORE_REMOTE_SERVICE(FILESTORE_DECLARE_REQUEST_RESPONSE, TEvService)
#undef FILESTORE_DECLARE_REQUEST_RESPONSE

    STFUNC(StateWork);

    void HandleRegisterLocalFileStore(
        const TEvService::TEvRegisterLocalFileStoreRequest::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleUnregisterLocalFileStore(
        const TEvService::TEvUnregisterLocalFileStoreRequest::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleSessionCreated(
        const TEvServicePrivate::TEvSessionCreated::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleSessionDestroyed(
        const TEvServicePrivate::TEvSessionDestroyed::TPtr& ev,
        const NActors::TActorContext& ctx);

    ui64 GenerateRequestCookie();
    static bool ValidateRequestCookie(ui64 cookie);

    std::pair<ui64, TInFlightRequest*> CreateInFlightRequest(
        const TRequestInfo& info,
        NProto::EStorageMediaKind mediaKind,
        IRequestStatsPtr requestStats,
        TInstant currentTs);

    std::pair<ui64, TInFlightRequest*> CreateInFlightRequest(
        const TRequestInfo& info,
        NProto::EStorageMediaKind media,
        TChecksumCalcInfo checksumCalcInfo,
        IRequestStatsPtr requestStats,
        TInstant currentTs);

    TInFlightRequest* FindInFlightRequest(ui64 cookie);

    bool RemoveSubSession(
        const TString& sessionId,
        ui64 seqNo,
        const NActors::TActorContext& ctx);

    static ui32 ExtractShardNoSafe(
        const NProto::TFileStore& filestore,
        ui64 entityId);

    TResultOrError<TString> SelectShard(
        const NActors::TActorContext& ctx,
        const TString& sessionId,
        const ui64 seqNo,
        const bool disableMultiTabletForwarding,
        const TString& methodName,
        const ui64 requestId,
        const NProto::TFileStore& filestore,
        const ui32 shardNo) const;

    //
    // The sessions are created in the shards lazily (see
    // TStorageConfig::LazyShardSessionsEnabled): a shard gets the session of
    // a client from the sync which the main tablet runs. A shard which hasn't
    // got the session yet or has lost it responds with E_FS_INVALID_SESSION.
    // The service creates the session in this shard then (CreateSession for
    // the shard via the main tablet) and rejects the request: the client
    // retries it at once. Only the requests which the shard has responded
    // to this way wait for the session.
    //

    using TMakeShardResponse =
        TEvServicePrivate::TInvalidShardSession::TMakeResponse;

    // CreateSession for a shard which is in flight
    struct TShardSessionRequest
    {
        // the session, its seqno and the shard
        TString Key;
        // the requests which wait for it: their cookies and what makes
        // their responses
        TVector<std::pair<ui64, TMakeShardResponse*>> Requests;
    };

    // by the cookie of CreateSession, which is the cookie of the first
    // request
    THashMap<ui64, TShardSessionRequest> ShardSessionRequests;
    // the same cookies by the keys
    THashMap<TString, ui64> ShardSessionRequestCookies;

    void HandleInvalidShardSession(
        const TEvServicePrivate::TEvInvalidShardSession::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleShardSessionCreated(
        const TEvIndexTablet::TEvCreateSessionResponse::TPtr& ev,
        const NActors::TActorContext& ctx);

    // Completes the request which a shard has responded to with
    // E_FS_INVALID_SESSION.
    void CompleteShardRequest(
        const NActors::TActorContext& ctx,
        ui64 requestCookie,
        TMakeShardResponse* makeResponse,
        const NProto::TError& error);

    // Selects the shard which a request of the session should be sent to
    // (empty: the request stays in the filesystem of the session). Returns
    // false if it can't be selected: the request is replied to with an error
    // then. The shard is remembered in the call context of the request: its
    // response is checked for E_FS_INVALID_SESSION, see CompleteRequestImpl.
    template <typename TMethod>
    bool SelectShard(
        const NActors::TActorContext& ctx,
        const typename TMethod::TRequest::TPtr& ev,
        const TSessionInfo& session,
        bool disableMultiTabletForwarding,
        ui32 shardNo,
        TString* shardId)
    {
        auto* msg = ev->Get();

        auto [id, error] = SelectShard(
            ctx,
            session.SessionId,
            GetSessionSeqNo(msg->Record),
            disableMultiTabletForwarding,
            TMethod::Name,
            msg->CallContext->RequestId,
            session.FileStore,
            shardNo);
        if (HasError(error)) {
            NCloud::Reply(
                ctx,
                *ev,
                std::make_unique<typename TMethod::TResponse>(
                    std::move(error)));
            return false;
        }

        msg->CallContext->ShardId = id;
        msg->CallContext->SessionId = session.SessionId;
        msg->CallContext->SessionSeqNo = GetSessionSeqNo(msg->Record);

        *shardId = std::move(id);
        return true;
    }

private:
    // actions
    NActors::IActorPtr CreateDrainTabletActionActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateGetStorageConfigFieldsActionActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateGetStorageConfigActionActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateChangeStorageConfigActionActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateDescribeSessionsActionActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateForcedOperationActionActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateForcedOperationStatusActionActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateReassignTabletActionActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateConfigureShardsActionActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateConfigureAsShardActionActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateWriteCompactionMapActionActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateUnsafeCreateNodeActionActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateUnsafeDeleteNodeActionActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateUnsafeUpdateNodeActionActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateUnsafeGetNodeActionActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateUnsafeCreateNodeRefActionActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateUnsafeDeleteNodeRefActionActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateUnsafeUpdateNodeRefActionActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateUnsafeGetNodeRefActionActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateUnsafeCreateHandleActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateUnsafeChangeTabletStateActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateGetStorageStatsActionActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateGetDiagnosticStatsActionActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateListLocalFileStoresActionActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateRestartTabletActionActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateFastShardCommandActionActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateGenerateFileSystemEventActionActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateGetFileSystemTopologyActionActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateReadNodeRefsActionActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateSetHasXAttrsActionActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateMarkNodeRefsExhaustiveActionActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateWriteResponseLogEntryActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateDeleteResponseLogEntryActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateGetResponseLogEntryActor(
        TRequestInfoPtr requestInfo,
        TString input);

    NActors::IActorPtr CreateListNodesInternalActor(
        TRequestInfoPtr requestInfo,
        TString input);

    void PerformToggleServiceStateAction(
        const NActors::TActorContext& ctx,
        TRequestInfoPtr requestInfo,
        TString input);

private:
    void RenderSessions(IOutputStream& out);
    void RenderLocalFileStores(IOutputStream& out);

    TString LogTag(
        const TString& fsId,
        const TString& clientId,
        const TString& sessionId,
        ui64 seqNo) const;
};

}   // namespace NCloud::NFileStore::NStorage
