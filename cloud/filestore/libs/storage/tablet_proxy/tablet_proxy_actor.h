#pragma once

#include "public.h"

#include <cloud/filestore/libs/service/public.h>
#include <cloud/filestore/libs/storage/api/ss_proxy.h>
#include <cloud/filestore/libs/storage/api/tablet.h>
#include <cloud/filestore/libs/storage/api/tablet_proxy.h>
#include <cloud/filestore/libs/storage/core/config.h>
#include <cloud/filestore/libs/storage/core/request_info.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/kikimr/helpers.h>
#include <cloud/storage/core/libs/rdma/iface/public.h>

#include <contrib/ydb/core/tablet/tablet_pipe_client_cache.h>
#include <contrib/ydb/core/protos/flat_scheme_op.pb.h>
#include <contrib/ydb/core/protos/filestore_config.pb.h>

#include <contrib/ydb/library/actors/core/actor.h>
#include <contrib/ydb/library/actors/core/events.h>
#include <contrib/ydb/library/actors/core/hfunc.h>
#include <contrib/ydb/library/actors/core/log.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <util/datetime/base.h>
#include <util/generic/deque.h>
#include <util/generic/string.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

class TIndexTabletProxyActor final
    : public NActors::TActor<TIndexTabletProxyActor>
{
    enum EConnectionState
    {
        INITIAL = 0,
        RESOLVING = 1,
        STARTED = 2,
        STOPPED = 3,
        FAILED = 4,
    };

    struct TConnection
    {
        const ui64 Id;
        const TString FileSystemId;

        EConnectionState State = INITIAL;
        ui64 TabletId = 0;
        ui32 Generation = 0;
        NProto::TError Error;
        TString Path;

        NActors::TActorId PipeServerId;
        // Cookie of the pending "RegisterRdmaPipeClient" request. Kept here
        // to drop the request from "RdmaRegistrationCookie2FileSystemId"
        // without a scan when the pipe breaks or reconnects.
        ui64 RdmaRegistrationId = 0;
        NCloud::NStorage::NRdma::IClientEndpointPtr RdmaEndpoint;

        TDeque<NActors::IEventHandlePtr> Requests;

        TConnection(ui64 id, TString fileSystemId)
            : Id(id)
            , FileSystemId(std::move(fileSystemId))
        {}
    };

    struct TActiveRequest
    {
        const ui64 ConnectionId;
        NActors::IEventHandlePtr Request;
        TCallContextPtr CallContext;

        TActiveRequest(
                ui64 connectionId,
                NActors::IEventHandlePtr request,
                TCallContextPtr callContext)
            : ConnectionId(connectionId)
            , Request(std::move(request))
            , CallContext(std::move(callContext))
        {}
    };

    using TActiveRequestMap = THashMap<ui64, TActiveRequest>;

    struct TRdmaConnectionCounters
    {
        NMonitoring::TDynamicCounters::TCounterPtr ConnectedEndpoints;
        NMonitoring::TDynamicCounters::TCounterPtr Disconnects;
    };

private:
    const TStorageConfigPtr Config;
    const ITraceSerializerPtr TraceSerializer;
    const IFileSystemEventHandlerPtr FileSystemEventHandler;
    const NCloud::NStorage::NRdma::IClientPtr RdmaClient;

    ui64 ConnectionId = 0;
    THashMap<TString, TConnection> Connections;
    THashMap<ui64, TConnection*> ConnectionById;
    THashMap<ui64, TConnection*> ConnectionByTablet;

    ui64 RequestId = 0;
    TActiveRequestMap ActiveRequests;

    std::unique_ptr<NKikimr::NTabletPipe::IClientCache> ClientCache;

    THashSet<TString> RdmaFileSystemIds;
    THashMap<ui64, TString> RdmaRegistrationCookie2FileSystemId;
    TRdmaConnectionCounters RdmaCounters;

public:
    TIndexTabletProxyActor(
        TStorageConfigPtr config,
        ITraceSerializerPtr traceSerializer,
        IFileSystemEventHandlerPtr fileSystemEventHandler,
        NCloud::NStorage::NRdma::IClientPtr rdmaClient);

private:
    TConnection& CreateConnection(const TString& fileSystemId);

    void StartConnection(
        const NActors::TActorContext& ctx,
        TConnection& conn,
        ui64 tabletId,
        const TString& path);

    void DestroyConnection(
        const NActors::TActorContext& ctx,
        TConnection& conn,
        const NProto::TError& error);

    void OnConnectionError(
        const NActors::TActorContext& ctx,
        TConnection& conn,
        const NProto::TError& error);

    void ProcessPendingRequests(
        const NActors::TActorContext& ctx,
        TConnection& conn);

    void CancelActiveRequests(TConnection& conn);

    void PostponeRequest(
        const NActors::TActorContext& ctx,
        TConnection& conn,
        NActors::IEventHandlePtr ev);

    template <typename TMethod>
    void ForwardRequest(
        const NActors::TActorContext& ctx,
        TConnection& conn,
        const typename TMethod::TRequest::TPtr& ev);

    void DescribeFileStore(
        const NActors::TActorContext& ctx,
        TConnection& conn);

    void NotifyFileSystemEventHandlerDisconnected(
        const NActors::TActorContext& ctx,
        ui64 tabletId);

    void RegisterRdmaPipeClient(
        const NActors::TActorContext& ctx,
        TConnection& conn);

    void ResetRdma(const NActors::TActorContext& ctx, TConnection& conn);

    void RegisterRdmaCounters(const NActors::TActorContext& ctx);

private:
    void HandleClientConnected(
        NKikimr::TEvTabletPipe::TEvClientConnected::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleClientDestroyed(
        NKikimr::TEvTabletPipe::TEvClientDestroyed::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleDescribeFileStoreResponse(
        const TEvSSProxy::TEvDescribeFileStoreResponse::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleFileSystemEvent(
        const TEvIndexTabletProxy::TEvFileSystemEvent::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleEnableRdma(
        const TEvIndexTabletProxy::TEvEnableRdma::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleRegisterRdmaPipeClientResponse(
        const TEvIndexTablet::TEvRegisterRdmaPipeClientResponse::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandlePoisonPill(
        const NActors::TEvents::TEvPoisonPill::TPtr& ev,
        const NActors::TActorContext& ctx);

    template <typename TMethod>
    void HandleRequest(
        const NActors::TActorContext& ctx,
        const typename TMethod::TRequest::TPtr& ev);

    template <typename TMethod>
    void HandleResponse(
        const NActors::TActorContext& ctx,
        TAutoPtr<NActors::IEventHandle>& ev);

    bool HandleRequests(STFUNC_SIG);
    bool LogLateMessage(STFUNC_SIG);

    STFUNC(StateWork);
};

}   // namespace NCloud::NFileStore::NStorage
