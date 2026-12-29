#pragma once

#include "public.h"

#include "components.h"
#include "events.h"

#include <cloud/filestore/libs/service/filestore.h>
#include <cloud/filestore/private/api/protos/tablet.pb.h>

#include <cloud/storage/core/libs/rdma/iface/public.h>

#include <contrib/ydb/library/actors/core/actorid.h>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

#define FILESTORE_SERVICE_REQUESTS_FWD(xxx, ...)                               \
    xxx(AddClusterNode,                     __VA_ARGS__)                       \
    xxx(RemoveClusterNode,                  __VA_ARGS__)                       \
    xxx(ListClusterNodes,                   __VA_ARGS__)                       \
    xxx(AddClusterClients,                  __VA_ARGS__)                       \
    xxx(RemoveClusterClients,               __VA_ARGS__)                       \
    xxx(ListClusterClients,                 __VA_ARGS__)                       \
    xxx(UpdateCluster,                      __VA_ARGS__)                       \
                                                                               \
    xxx(ResetSession,                       __VA_ARGS__)                       \
                                                                               \
    xxx(CreateCheckpoint,                   __VA_ARGS__)                       \
    xxx(DestroyCheckpoint,                  __VA_ARGS__)                       \
                                                                               \
    xxx(ResolvePath,                        __VA_ARGS__)                       \
                                                                               \
// FILESTORE_SERVICE_REQUESTS_FWD

// Admin-style requests forwarded to the tablet without a client session:
// unlike FILESTORE_SERVICE_REQUESTS_FWD, these don't need a mounted client,
// so they skip GetAndValidateSession (see ForwardRequestWithoutSession).
#define FILESTORE_SERVICE_REQUESTS_FWD_NO_SESSION(xxx, ...)                    \
    xxx(CreateQuota,                        __VA_ARGS__)                       \
    xxx(UpdateQuota,                        __VA_ARGS__)                       \
    xxx(DeleteQuota,                        __VA_ARGS__)                       \
    xxx(ListQuotas,                         __VA_ARGS__)                       \
// FILESTORE_SERVICE_REQUESTS_FWD_NO_SESSION

#define FILESTORE_SERVICE_REQUESTS_FWD_TO_SHARD_BY_NODE_ID(xxx, ...)           \
    xxx(AccessNode,                         __VA_ARGS__)                       \
                                                                               \
    xxx(ReadLink,                           __VA_ARGS__)                       \
// FILESTORE_SERVICE_REQUESTS_FWD_TO_SHARD_BY_NODE_ID

#define FILESTORE_SERVICE_REQUESTS_FWD_TO_SHARD_BY_HANDLE(xxx, ...)            \
    xxx(ConfirmCreateHandle,                __VA_ARGS__)                       \
    xxx(AllocateData,                       __VA_ARGS__)                       \
                                                                               \
    xxx(AcquireLock,                        __VA_ARGS__)                       \
    xxx(ReleaseLock,                        __VA_ARGS__)                       \
    xxx(TestLock,                           __VA_ARGS__)                       \
// FILESTORE_SERVICE_REQUESTS_FWD_TO_SHARD_BY_HANDLE

#define FILESTORE_SERVICE_REQUESTS_HANDLE(xxx, ...)                            \
    xxx(WriteData,                          __VA_ARGS__)                       \
    xxx(ReadData,                           __VA_ARGS__)                       \
    xxx(ListNodes,                          __VA_ARGS__)                       \
    xxx(GetNodeAttr,                        __VA_ARGS__)                       \
    xxx(SetNodeAttr,                        __VA_ARGS__)                       \
    xxx(CreateHandle,                       __VA_ARGS__)                       \
    xxx(CreateNode,                         __VA_ARGS__)                       \
    xxx(GetNodeXAttr,                       __VA_ARGS__)                       \
    xxx(SetNodeXAttr,                       __VA_ARGS__)                       \
    xxx(RemoveNodeXAttr,                    __VA_ARGS__)                       \
    xxx(ListNodeXAttr,                      __VA_ARGS__)                       \
    xxx(RenameNode,                         __VA_ARGS__)                       \
    xxx(UnlinkNode,                         __VA_ARGS__)                       \
    xxx(DestroyHandle,                      __VA_ARGS__)                       \
// FILESTORE_SERVICE_REQUESTS_HANDLE

#define FILESTORE_SERVICE_REQUESTS(xxx, ...)                                   \
    FILESTORE_SERVICE_REQUESTS_HANDLE(xxx,   __VA_ARGS__)                      \
    FILESTORE_SERVICE_REQUESTS_FWD(xxx,      __VA_ARGS__)                      \
    FILESTORE_SERVICE_REQUESTS_FWD_NO_SESSION(xxx,           __VA_ARGS__)      \
    FILESTORE_SERVICE_REQUESTS_FWD_TO_SHARD_BY_NODE_ID(xxx,  __VA_ARGS__)      \
    FILESTORE_SERVICE_REQUESTS_FWD_TO_SHARD_BY_HANDLE(xxx,   __VA_ARGS__)      \
// FILESTORE_SERVICE_REQUESTS

#define FILESTORE_SERVICE_ADAPTER_REQUESTS(xxx, ...)                           \
    xxx(AccessNode,                         __VA_ARGS__)                       \
    xxx(SetNodeAttr,                        __VA_ARGS__)                       \
    xxx(RemoveNodeXAttr,                    __VA_ARGS__)                       \
    xxx(UnlinkNode,                         __VA_ARGS__)                       \
    xxx(DestroyHandle,                      __VA_ARGS__)                       \
    xxx(AllocateData,                       __VA_ARGS__)                       \
    xxx(AcquireLock,                        __VA_ARGS__)                       \
    xxx(ReleaseLock,                        __VA_ARGS__)                       \
    xxx(TestLock,                           __VA_ARGS__)                       \
    xxx(WriteData,                          __VA_ARGS__)                       \
    xxx(ReadData,                           __VA_ARGS__)                       \
    xxx(GetNodeAttr,                        __VA_ARGS__)                       \
    xxx(CreateHandle,                       __VA_ARGS__)                       \
    xxx(CreateNode,                         __VA_ARGS__)                       \
    xxx(GetNodeXAttr,                       __VA_ARGS__)                       \
    xxx(SetNodeXAttr,                       __VA_ARGS__)                       \
    xxx(ListNodeXAttr,                      __VA_ARGS__)                       \
    xxx(ResetSession,                       __VA_ARGS__)                       \
// FILESTORE_SERVICE_ADAPTER_REQUESTS

////////////////////////////////////////////////////////////////////////////////

struct TEvService
{
    //
    // Register Local Filestore
    //

    struct TRegisterLocalFileStore
    {
        const TString FileStoreId;
        const ui64 TabletId;
        const ui64 Generation;
        const bool IsShard;
        const TString MainFileSystemId;
        NProtoPrivate::TFileSystemConfig Config;

        TRegisterLocalFileStore(
                TString fileStoreId,
                ui64 tablet,
                ui64 generation,
                bool isShard,
                TString mainFileSystemId,
                NProtoPrivate::TFileSystemConfig config)
            : FileStoreId(std::move(fileStoreId))
            , TabletId(tablet)
            , Generation(generation)
            , IsShard(isShard)
            , MainFileSystemId(std::move(mainFileSystemId))
            , Config(std::move(config))
        {}
    };

    struct TUnregisterLocalFileStore
    {
        const TString FileStoreId;
        const ui64 Generation;

        TUnregisterLocalFileStore(
                TString fileStoreId,
                ui64 generation)
            : FileStoreId(std::move(fileStoreId))
            , Generation(generation)
        {}
    };

    //
    // UpdateRdmaConnection is sent by IndexTabletProxy when it starts the RDMA
    // endpoint for its pipe to the tablet of the filesystem, and, with no
    // endpoint, when it stops that endpoint. FileSystemEventSourceId is the
    // one that IndexTabletProxy sets in the requests sent through that pipe.
    //

    struct TUpdateRdmaConnection
    {
        const TString FileSystemId;
        const NCloud::NStorage::NRdma::IClientEndpointPtr Endpoint;
        const ui64 FileSystemEventSourceId;

        TUpdateRdmaConnection(
                TString fileSystemId,
                NCloud::NStorage::NRdma::IClientEndpointPtr endpoint,
                ui64 fileSystemEventSourceId)
            : FileSystemId(std::move(fileSystemId))
            , Endpoint(std::move(endpoint))
            , FileSystemEventSourceId(fileSystemEventSourceId)
        {}
    };

    //
    // Events declaration
    //

    enum EEvents
    {
        EvBegin = TFileStoreEvents::SERVICE_START,

        EvPingRequest = EvBegin + 1,
        EvPingResponse,

        EvCreateFileStoreRequest = EvBegin + 3,
        EvCreateFileStoreResponse,

        EvDestroyFileStoreRequest = EvBegin + 5,
        EvDestroyFileStoreResponse,

        EvGetFileStoreInfoRequest = EvBegin + 7,
        EvGetFileStoreInfoResponse,

        EvCreateSessionRequest = EvBegin + 9,
        EvCreateSessionResponse,

        EvDestroySessionRequest = EvBegin + 11,
        EvDestroySessionResponse,

        EvPingSessionRequest = EvBegin + 13,
        EvPingSessionResponse,

        EvCreateCheckpointRequest = EvBegin + 15,
        EvCreateCheckpointResponse,

        EvDestroyCheckpointRequest = EvBegin + 17,
        EvDestroyCheckpointResponse,

        EvCreateNodeRequest = EvBegin + 19,
        EvCreateNodeResponse,

        EvUnlinkNodeRequest = EvBegin + 21,
        EvUnlinkNodeResponse,

        EvRenameNodeRequest = EvBegin + 23,
        EvRenameNodeResponse,

        EvAccessNodeRequest = EvBegin + 25,
        EvAccessNodeResponse,

        EvListNodesRequest = EvBegin + 27,
        EvListNodesResponse,

        EvSetNodeAttrRequest = EvBegin + 29,
        EvSetNodeAttrResponse,

        EvGetNodeAttrRequest = EvBegin + 31,
        EvGetNodeAttrResponse,

        EvSetNodeXAttrRequest = EvBegin + 33,
        EvSetNodeXAttrResponse,

        EvGetNodeXAttrRequest = EvBegin + 35,
        EvGetNodeXAttrResponse,

        EvListNodeXAttrRequest = EvBegin + 37,
        EvListNodeXAttrResponse,

        EvRemoveNodeXAttrRequest = EvBegin + 39,
        EvRemoveNodeXAttrResponse,

        EvCreateHandleRequest = EvBegin + 41,
        EvCreateHandleResponse,

        EvDestroyHandleRequest = EvBegin + 43,
        EvDestroyHandleResponse,

        EvAcquireLockRequest = EvBegin + 45,
        EvAcquireLockResponse,

        EvReleaseLockRequest = EvBegin + 47,
        EvReleaseLockResponse,

        EvTestLockRequest = EvBegin + 49,
        EvTestLockResponse,

        EvReadDataRequest = EvBegin + 51,
        EvReadDataResponse,

        EvWriteDataRequest = EvBegin + 53,
        EvWriteDataResponse,

        EvAllocateDataRequest = EvBegin + 55,
        EvAllocateDataResponse,

        EvResolvePathRequest = EvBegin + 57,
        EvResolvePathResponse,

        EvReadLinkRequest = EvBegin + 59,
        EvReadLinkResponse,

        EvAlterFileStoreRequest = EvBegin + 61,
        EvAlterFileStoreResponse,

        EvResizeFileStoreRequest = EvBegin + 63,
        EvResizeFileStoreResponse,

        EvDescribeFileStoreModelRequest = EvBegin + 65,
        EvDescribeFileStoreModelResponse,

        // formerly EvSubscribeSessionRequest/Response
        EvReserved1 = EvBegin + 67,
        EvReserved2,

        // formerly EvGetSessionEventsRequest/Response
        EvReserved3 = EvBegin + 69,
        EvReserved4,

        // Show local tablets in the service monitoring.
        EvRegisterLocalFileStore = EvBegin + 71,
        EvUnregisterLocalFileStore,

        EvConfirmCreateHandleRequest = EvBegin + 73,
        EvConfirmCreateHandleResponse,

        EvAddClusterNodeRequest = EvBegin + 75,
        EvAddClusterNodeResponse,

        EvRemoveClusterNodeRequest = EvBegin + 77,
        EvRemoveClusterNodeResponse,

        EvListClusterNodesRequest = EvBegin + 79,
        EvListClusterNodesResponse,

        EvAddClusterClientsRequest = EvBegin + 81,
        EvAddClusterClientsResponse,

        EvRemoveClusterClientsRequest = EvBegin + 83,
        EvRemoveClusterClientsResponse,

        EvListClusterClientsRequest = EvBegin + 85,
        EvListClusterClientsResponse,

        EvUpdateClusterRequest = EvBegin + 87,
        EvUpdateClusterResponse,

        EvStatFileStoreRequest = EvBegin + 89,
        EvStatFileStoreResponse,

        EvResetSessionRequest = EvBegin + 91,
        EvResetSessionResponse,

        EvListFileStoresRequest = EvBegin + 93,
        EvListFileStoresResponse,

        EvExecuteActionRequest = EvBegin + 95,
        EvExecuteActionResponse,

        EvToggleServiceStateRequest = EvBegin + 97,
        EvToggleServiceStateResponse,

        EvCreateQuotaRequest = EvBegin + 99,
        EvCreateQuotaResponse,

        EvDeleteQuotaRequest = EvBegin + 101,
        EvDeleteQuotaResponse,

        EvListQuotasRequest = EvBegin + 103,
        EvListQuotasResponse,

        EvUpdateRdmaConnection = EvBegin + 105,

        EvUpdateQuotaRequest = EvBegin + 106,
        EvUpdateQuotaResponse,

        EvEnd
    };

    static_assert(EvEnd < (int)TFileStoreEvents::SERVICE_END,
        "EvEnd expected to be < TFileStoreEvents::SERVICE_END");

    FILESTORE_REMOTE_SERVICE(FILESTORE_DECLARE_PROTO_EVENTS, NProto)

    using TEvRegisterLocalFileStoreRequest = TRequestEvent<
        TRegisterLocalFileStore,
        EvRegisterLocalFileStore>;

    using TEvUnregisterLocalFileStoreRequest = TRequestEvent<
        TUnregisterLocalFileStore,
        EvUnregisterLocalFileStore>;

    using TEvUpdateRdmaConnection = TRequestEvent<
        TUpdateRdmaConnection,
        EvUpdateRdmaConnection>;
};

////////////////////////////////////////////////////////////////////////////////

NActors::TActorId MakeStorageServiceId();

}   // namespace NCloud::NFileStore::NStorage
