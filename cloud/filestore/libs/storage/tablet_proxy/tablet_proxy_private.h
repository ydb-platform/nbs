#pragma once

#include <cloud/filestore/libs/storage/api/components.h>

#include <contrib/ydb/library/actors/core/event_local.h>

#include <util/generic/string.h>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

struct TEvIndexTabletProxyPrivate
{
    //
    // Events declaration
    //

    enum EEvents
    {
        EvBegin = TFileStoreEventsPrivate::TABLET_PROXY_START,

        EvEnableRdma = EvBegin + 1,

        EvEnd
    };

    static_assert(EvEnd < (int)TFileStoreEventsPrivate::TABLET_PROXY_END,
        "EvEnd expected to be < TFileStoreEventsPrivate::TABLET_PROXY_END");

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

}   // namespace NCloud::NFileStore::NStorage
