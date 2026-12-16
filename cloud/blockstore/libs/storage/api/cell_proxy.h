#pragma once

#include <cloud/blockstore/libs/cells/iface/public.h>
#include <cloud/blockstore/libs/kikimr/components.h>
#include <cloud/blockstore/libs/kikimr/events.h>
#include <cloud/blockstore/libs/service/public.h>
#include <cloud/blockstore/public/api/protos/actions.pb.h>
#include <cloud/blockstore/public/api/protos/volume.pb.h>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

// These events are local: the proxy and its callers belong to the same node.
struct TEvCellProxy
{
    static constexpr auto DefaultRequestTimeout = TDuration::Seconds(30);

    struct TInitializeRequest
    {
        NCells::ICellManagerPtr CellManager;

        explicit TInitializeRequest(NCells::ICellManagerPtr cellManager)
            : CellManager(std::move(cellManager))
        {}
    };

    struct TDescribeVolumeRequest
    {
        TString CellId;
        TString DiskId;
        TDuration Timeout;
        // The copier needs the data interface of the very same connection.
        bool IncludeStorage = false;

        TDescribeVolumeRequest(
            TString cellId,
            TString diskId,
            TDuration timeout)
            : CellId(std::move(cellId))
            , DiskId(std::move(diskId))
            , Timeout(timeout)
        {}
    };

    struct TDescribeVolumeResponse
    {
        NProto::TVolume Volume;
        IStoragePtr Storage;

        TDescribeVolumeResponse() = default;

        explicit TDescribeVolumeResponse(NProto::TVolume volume)
            : Volume(std::move(volume))
        {}
    };

    struct TExecuteActionRequest
    {
        TString CellId;
        NProto::TExecuteActionRequest Record;
        // Bounds local waiting, not execution of the remote action.
        // After a timeout the outcome may be unknown; retries must be safe.
        TDuration Timeout;

        TExecuteActionRequest(
            TString cellId,
            NProto::TExecuteActionRequest record,
            TDuration timeout)
            : CellId(std::move(cellId))
            , Record(std::move(record))
            , Timeout(timeout)
        {}
    };

    struct TExecuteActionResponse
    {
        TString Output;

        TExecuteActionResponse() = default;

        explicit TExecuteActionResponse(TString output)
            : Output(std::move(output))
        {}
    };

    struct TUpdateLinkOnFollowerRequest
    {
        TString CellId;
        NProto::TUpdateLinkOnFollowerRequest Record;
        // Bounds local waiting; a timeout leaves the remote outcome unknown.
        TDuration Timeout;

        TUpdateLinkOnFollowerRequest(
            TString cellId,
            NProto::TUpdateLinkOnFollowerRequest record,
            TDuration timeout)
            : CellId(std::move(cellId))
            , Record(std::move(record))
            , Timeout(timeout)
        {}
    };

    enum EEvents
    {
        EvBegin = TBlockStoreEvents::CELLS_START,
        EvInitializeRequest = EvBegin + 1,
        EvInitializeResponse,
        EvDescribeVolumeRequest,
        EvDescribeVolumeResponse,
        EvExecuteActionRequest,
        EvExecuteActionResponse,
        EvUpdateLinkOnFollowerRequest,
        EvUpdateLinkOnFollowerResponse,
        EvEnd
    };

    static_assert(EvEnd < static_cast<int>(TBlockStoreEvents::CELLS_END));

    using TEvInitializeRequest =
        TRequestEvent<TInitializeRequest, EvInitializeRequest>;
    using TEvInitializeResponse = TResponseEvent<TEmpty, EvInitializeResponse>;
    using TEvDescribeVolumeRequest =
        TRequestEvent<TDescribeVolumeRequest, EvDescribeVolumeRequest>;
    using TEvDescribeVolumeResponse =
        TResponseEvent<TDescribeVolumeResponse, EvDescribeVolumeResponse>;
    using TEvExecuteActionRequest =
        TRequestEvent<TExecuteActionRequest, EvExecuteActionRequest>;
    using TEvExecuteActionResponse =
        TResponseEvent<TExecuteActionResponse, EvExecuteActionResponse>;
    using TEvUpdateLinkOnFollowerRequest = TRequestEvent<
        TUpdateLinkOnFollowerRequest,
        EvUpdateLinkOnFollowerRequest>;
    using TEvUpdateLinkOnFollowerResponse = TProtoResponseEvent<
        NProto::TUpdateLinkOnFollowerResponse,
        EvUpdateLinkOnFollowerResponse>;
};

NActors::TActorId MakeCellProxyServiceId();

}   // namespace NCloud::NBlockStore::NStorage
