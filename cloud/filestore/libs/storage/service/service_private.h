#pragma once

#include "public.h"

#include <cloud/filestore/libs/service/filestore.h>
#include <cloud/filestore/libs/storage/api/components.h>
#include <cloud/filestore/libs/storage/api/events.h>
#include <cloud/filestore/libs/storage/core/public.h>
#include <cloud/filestore/private/api/protos/tablet.pb.h>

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
    // CreateShardSession: makes sure that the session is created in the shard
    //

    struct TCreateShardSessionRequest
    {
        TString SessionId;
        ui64 SessionSeqNo = 0;
        TString ShardId;
        // the cookie of the in-flight request which is going to be sent to
        // the shard
        ui64 RequestCookie = 0;
    };

    //
    // InvalidSession: a filesystem (the main one or a shard) has responded
    // with E_FS_INVALID_SESSION to a request of the session
    //

    struct TInvalidSession
    {
        TString SessionId;
        TString FileSystemId;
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
        EvCreateShardSessionRequest,
        EvCreateShardSessionResponse,
        EvInvalidSession,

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
    using TEvCreateShardSessionRequest =
        TRequestEvent<TCreateShardSessionRequest, EvCreateShardSessionRequest>;
    using TEvCreateShardSessionResponse =
        TResponseEvent<TEmpty, EvCreateShardSessionResponse>;
    using TEvInvalidSession = TResponseEvent<TInvalidSession, EvInvalidSession>;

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
