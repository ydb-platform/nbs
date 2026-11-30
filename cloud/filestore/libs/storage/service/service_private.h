#pragma once

#include "public.h"

#include <cloud/filestore/libs/service/filestore.h>
#include <cloud/filestore/libs/storage/api/components.h>
#include <cloud/filestore/libs/storage/api/events.h>
#include <cloud/filestore/libs/storage/core/public.h>
#include <cloud/filestore/private/api/protos/tablet.pb.h>

#include <cloud/storage/core/libs/actors/public.h>

#include <contrib/ydb/library/actors/core/event_local.h>

#include <util/generic/string.h>

namespace NCloud::NFileStore::NStorage {

struct TEvServicePrivate
{
    //
    // Session start/stop
    //

    struct TCreateSession
    {
        TString ClientId;
        TString FileSystemId;
        TString CheckpointId;
        TString SessionId;
        bool ReadOnly = false;
        ui64 SessionSeqNo = 0;
        bool RestoreClientSession = false;
        TRequestInfoPtr RequestInfo;
    };

    struct TSessionCreated
    {
        TString ClientId;
        TString FileSystemId;
        TString SessionId;
        bool ReadOnly = false;
        ui64 SessionSeqNo = 0;
        TString SessionState;
        ui64 TabletId = 0;
        ui64 OwnerGeneration = 0;
        NProto::TFileStore FileStore;
        TRequestInfoPtr RequestInfo;
        bool Shutdown = false;
    };

    struct TSessionDestroyed
    {
        TString SessionId;
        ui64 SeqNo;
    };

    //
    // InvalidShardSession: a shard has responded with E_FS_INVALID_SESSION to
    // a request. The request is not completed by the one who has got this
    // response, see TStorageServiceActor::HandleInvalidShardSession.
    //

    struct TInvalidShardSession
    {
        // makes the response to the client
        using TMakeResponse =
            NActors::IEventBasePtr(const NProto::TError& error);

        // the in-flight request
        ui64 RequestCookie = 0;
        TMakeResponse* MakeResponse = nullptr;
    };

    //
    // Fast shard device allocation
    //

    struct TMultiShardCreateResponse
    {
        NProtoPrivate::TShardTopology Topology;
    };

    //
    // Events declaration
    //

    enum EEvents
    {
        EvBegin = TFileStoreEventsPrivate::SERVICE_WORKER_START,

        EvPingSession,
        EvCreateSession,
        EvSessionCreated,
        EvSessionDestroyed,
        EvUpdateStats,
        EvStartReadData,
        EvReleaseReadDataActor,
        EvMultiShardCreateResponse,
        EvFastShardsDeallocated,
        EvStartWriteData,
        EvReleaseWriteDataActor,
        EvInvalidShardSession,

        EvEnd
    };

    static_assert(EvEnd < (int)TFileStoreEventsPrivate::SERVICE_WORKER_END,
        "EvEnd expected to be < TFileStoreEventsPrivate::SERVICE_WORKER_END");

    using TEvPingSession = TRequestEvent<TEmpty, EvPingSession>;
    using TEvCreateSession = TRequestEvent<TCreateSession, EvCreateSession>;
    using TEvSessionCreated = TResponseEvent<TSessionCreated, EvSessionCreated>;
    using TEvSessionDestroyed = TResponseEvent<TSessionDestroyed, EvSessionDestroyed>;
    using TEvUpdateStats = TRequestEvent<TEmpty, EvUpdateStats>;
    using TEvMultiShardCreateResponse =
        TResponseEvent<TMultiShardCreateResponse, EvMultiShardCreateResponse>;
    using TEvFastShardsDeallocated =
        TResponseEvent<TEmpty, EvFastShardsDeallocated>;
    using TEvInvalidShardSession =
        TResponseEvent<TInvalidShardSession, EvInvalidShardSession>;

    // Unlike TRequestEvent following events dont allocalte TCallContext on
    // the heap
    struct TEvReleaseReadDataActor final
        : public NActors::
              TEventLocal<TEvReleaseReadDataActor, EvReleaseReadDataActor>
    {
    };
    struct TEvReleaseWriteDataActor final
        : public NActors::
              TEventLocal<TEvReleaseWriteDataActor, EvReleaseWriteDataActor>
    {
    };
};

}   // namespace NCloud::NFileStore::NStorage
