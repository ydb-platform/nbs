#pragma once

#include "public.h"

#include "components.h"
#include "events.h"

#include <cloud/filestore/libs/service/filestore.h>
#include <cloud/filestore/public/api/protos/filesystem_event.pb.h>

#include <cloud/storage/core/libs/rdma/iface/public.h>

#include <contrib/ydb/library/actors/core/actorid.h>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

struct TEvIndexTabletProxy
{
    //
    // Events declaration
    //

    enum EEvents
    {
        EvBegin = TFileStoreEvents::TABLET_PROXY_START,

        EvFileSystemEvent = EvBegin + 1,
        EvEnableRdma,
        EvUpdateRdmaConnection,

        EvEnd
    };

    static_assert(EvEnd < (int)TFileStoreEvents::TABLET_PROXY_END,
        "EvEnd expected to be < TFileStoreEvents::TABLET_PROXY_END");

    //
    // FileSystemEvent is sent by the tablet to the clients (IndexTabletProxy
    // actors) that hold pipes to it. It is not a response to any request.
    //

    struct TEvFileSystemEvent
        : public NActors::TEventPB<
              TEvFileSystemEvent,
              NProto::TFileSystemEvent,
              EvFileSystemEvent>
    {
    };

    //
    // EnableRdma is sent to IndexTabletProxy when the
    // filesystem reports that it serves requests over RDMA. The proxy
    // registers its pipes to that tablet for RDMA and connects to the RDMA
    // endpoint of the tablet's node.
    //

    struct TEvEnableRdma
        : public NActors::TEventLocal<TEvEnableRdma, EvEnableRdma>
    {
        const TString FileSystemId;

        explicit TEvEnableRdma(TString fileSystemId)
            : FileSystemId(std::move(fileSystemId))
        {}
    };

    //
    // UpdateRdmaConnection is sent by IndexTabletProxy to the storage service
    // when it starts the RDMA endpoint for its pipe to the tablet of the
    // filesystem, and, with no endpoint, when it stops that endpoint.
    //

    struct TEvUpdateRdmaConnection
        : public NActors::TEventLocal<
              TEvUpdateRdmaConnection,
              EvUpdateRdmaConnection>
    {
        const TString FileSystemId;
        const NCloud::NStorage::NRdma::IClientEndpointPtr Endpoint;

        TEvUpdateRdmaConnection(
                TString fileSystemId,
                NCloud::NStorage::NRdma::IClientEndpointPtr endpoint)
            : FileSystemId(std::move(fileSystemId))
            , Endpoint(std::move(endpoint))
        {}
    };
};

////////////////////////////////////////////////////////////////////////////////

NActors::TActorId MakeIndexTabletProxyServiceId();

}   // namespace NCloud::NFileStore::NStorage
