#pragma once

#include "public.h"

#include "components.h"
#include "events.h"

#include <cloud/filestore/libs/service/filestore.h>
#include <cloud/filestore/public/api/protos/filesystem_event.pb.h>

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
};

////////////////////////////////////////////////////////////////////////////////

NActors::TActorId MakeIndexTabletProxyServiceId();

}   // namespace NCloud::NFileStore::NStorage
