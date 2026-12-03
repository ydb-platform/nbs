#pragma once

#include <cloud/filestore/libs/diagnostics/critical_events.h>
#include <cloud/filestore/libs/rdma/transport.h>
#include <cloud/filestore/libs/storage/api/components.h>
#include <cloud/filestore/libs/storage/api/service.h>
#include <cloud/filestore/libs/storage/api/tablet.h>

#include <contrib/ydb/library/actors/core/actorid.h>
#include <contrib/ydb/library/actors/core/event_local.h>

#include <library/cpp/threading/future/future.h>

#include <util/string/builder.h>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

#define FILESTORE_RDMA_TABLET_REQUESTS(xxx, ...)                               \
    xxx(DescribeData,               __VA_ARGS__)                               \
    xxx(GenerateBlobIds,            __VA_ARGS__)                               \
    xxx(AddData,                    __VA_ARGS__)                               \
    xxx(ConfirmAddData,             __VA_ARGS__)                               \
    xxx(CancelAddData,              __VA_ARGS__)                               \
    xxx(GetNodeAttrBatch,           __VA_ARGS__)                               \
    xxx(ListNodesInternal,          __VA_ARGS__)                               \
// FILESTORE_RDMA_TABLET_REQUESTS

// The requests allowed over RDMA; the rest, CreateSession included, stay on
// the pipe.
#define FILESTORE_RDMA_REQUESTS(xxx)                                           \
    FILESTORE_SERVICE_REQUESTS(xxx, TEvService)                                \
    FILESTORE_RDMA_TABLET_REQUESTS(xxx, TEvIndexTablet)                        \
// FILESTORE_RDMA_REQUESTS

////////////////////////////////////////////////////////////////////////////////

// The cookie of a request sent to a tablet: the id of the RDMA connection and
// the id of the request within the connection.
inline ui64 MakeRdmaRequestCookie(ui32 connectionId, ui32 requestId)
{
    return (static_cast<ui64>(connectionId) << 32) | requestId;
}

inline ui32 GetRdmaConnectionId(ui64 cookie)
{
    return static_cast<ui32>(cookie >> 32);
}

inline ui32 GetRdmaRequestId(ui64 cookie)
{
    return static_cast<ui32>(cookie);
}

////////////////////////////////////////////////////////////////////////////////

struct TEvRdmaTabletPrivate
{
    enum EEvents
    {
        EvBegin = TFileStoreEventsPrivate::RDMA_START,

        EvTrackRequest = EvBegin + 1,

        EvEnd
    };

    static_assert(
        EvEnd < (int)TFileStoreEventsPrivate::RDMA_END,
        "EvEnd expected to be < TFileStoreEventsPrivate::RDMA_END");

    // Precedes the request that the RDMA request handler sends to the tablet
    // with the same cookie; Promise gets the tablet's typed response.
    struct TEvTrackRequest
        : public NActors::TEventLocal<TEvTrackRequest, EvTrackRequest>
    {
        const NActors::TActorId TabletActorId;
        const ui64 Cookie;
        NThreading::TPromise<TTabletTransportResponse> Promise;

        TEvTrackRequest(
                const NActors::TActorId& tabletActorId,
                ui64 cookie,
                NThreading::TPromise<TTabletTransportResponse> promise)
            : TabletActorId(tabletActorId)
            , Cookie(cookie)
            , Promise(std::move(promise))
        {}

        ~TEvTrackRequest()
        {
            // the forwarder stopped with its tablet before it took the promise
            if (Promise.Initialized() && !Promise.HasValue()) {
                Promise.SetValue(TTabletTransportResponse(MakeError(
                    E_REJECTED,
                    TStringBuilder()
                        << "rdma forwarder unavailable: request "
                        << GetRdmaRequestId(Cookie) << " of connection "
                        << GetRdmaConnectionId(Cookie) << ", tablet "
                        << TabletActorId.ToString())));
            }
        }
    };
};

}   // namespace NCloud::NFileStore::NStorage
