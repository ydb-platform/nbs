#pragma once

#include "public.h"

#include "connection.h"
#include "host_endpoint.h"
#include "inbound_activity.h"

#include <cloud/blockstore/config/cells.pb.h>
#include <cloud/blockstore/libs/client/public.h>
#include <cloud/blockstore/libs/diagnostics/public.h>
#include <cloud/blockstore/libs/service/public.h>
#include <cloud/blockstore/libs/service/service.h>

#include <cloud/storage/core/libs/icv2/peer/iface/status.h>
#include <cloud/storage/core/libs/rdma/iface/client.h>

#include <util/datetime/base.h>
#include <util/generic/hash.h>
#include <util/generic/maybe.h>
#include <util/generic/vector.h>

#include <optional>

namespace NCloud::NBlockStore::NCells {

////////////////////////////////////////////////////////////////////////////////

using TDescribeVolumeFuture =
    NThreading::TFuture<NProto::TDescribeVolumeResponse>;

// Listed from the most to the least authoritative answer: when a cell's hosts
// disagree, the smaller value wins (a concrete answer beats an inconclusive
// one).
enum class ECellDescribeStatus
{
    Found,          // the cell holds the disk (Fqdn is the host that answered)
    MigrationDestination,   // the cell holds only the migration destination
                            // copy, not a client-usable volume (Fqdn answered)
    NotFound,       // the cell answered, the disk is not in it
    Failed,         // timed out or a transport/other error - result unknown
    Unavailable,    // no connected host to ask the cell
};

// Where a disk was (or was not) found in one cell during a monitoring search.
struct TCellDescribeResult
{
    TMaybe<TString> CellId;   // empty for the local service row
    ECellDescribeStatus Status;
    TString Fqdn;             // the host that answered, when Found
    NProto::TError Error;     // detail behind Failed
    TString TabletHost;
    NProto::TError TabletHostError;
};

// A cell host as shown on the outbound-status table.
struct TCellHostStatus
{
    TString Fqdn;
    EHostLiveness Liveness = EHostLiveness::Unknown;
    bool Warm = false;
    ui32 Connections = 0;
};

// A disk this node has mounted through a cell connection.
struct TCellMountStatus
{
    TString ConnectionId;
    TString DiskId;
    TString ClientId;
    TString CellId;
    TString Host;            // the cell host the connection is on now
    TString DataTransport;   // selected route, or the active gRPC fallback
    TString TabletHost;      // where the mount found the volume tablet
    NProto::ECellDataTransport SelectedTransport =
        NProto::CELL_DATA_TRANSPORT_UNSET;
    // what a manual switch onto RDMA or IC V2 requires
    bool GrpcDataFallbackEnabled = false;
    std::optional<NCloud::NIcV2::TPeerStatus> IcV2Channel;
    TEndpointIoStats Io;
};

// A plain snapshot of the cell manager's live state for the mon page - no
// pools, actors or html.
struct TCellsSnapshot
{
    THashMap<TString, TVector<TCellHostStatus>> HostStatuses;   // by cell id
    TVector<TCellInboundActivity::TRow> InboundActivity;
    TVector<TCellMountStatus> Mounts;
    TInstant Taken;   // when the snapshot was made
};

struct ICellManager: public IStartable
{
    TCellsConfigPtr Config;

    explicit ICellManager(TCellsConfigPtr config)
        : Config(std::move(config))
    {}

    [[nodiscard]] virtual TCellConnectionFuture CreateConnection(
        const TString& cellId,
        const TString& fqdn,
        ICellConnectionObserverPtr observer) = 0;

    [[nodiscard]] virtual TDescribeVolumeFuture DescribeVolume(
        TCallContextPtr callContext,
        const TString& diskId,
        const NProto::THeaders& headers,
        const NProto::TClientConfig& clientConfig) = 0;

    // Resolve only the requested cell. A caller-supplied Headers.CellId
    // must never change the normal discovery policy of DescribeVolume.
    [[nodiscard]] virtual TDescribeVolumeFuture DescribeVolumeInCell(
        TCallContextPtr callContext,
        const TString& cellId,
        NProto::TDescribeVolumeRequest request) = 0;

    [[nodiscard]] virtual std::shared_ptr<TCellInboundActivity>
        GetInboundActivity() = 0;

    [[nodiscard]] virtual TCellsSnapshot GetSnapshot() = 0;

    // Use ConnectionId from the snapshot to select its current mount.
    // RDMA selection requires gRPC fallback. Existing I/O retains its endpoint.
    // Selection follows host migration and expires with the connection.
    // Preparation failure leaves the old path intact.
    [[nodiscard]] virtual NThreading::TFuture<NProto::TError>
    SwitchDataTransport(
        TString connectionId,
        NProto::ECellDataTransport transport) = 0;

    [[nodiscard]] virtual NThreading::TFuture<TVector<TCellDescribeResult>>
    SearchVolume(TString diskId, TDuration timeout) = 0;
};

////////////////////////////////////////////////////////////////////////////////

ICellManagerPtr CreateCellManagerStub(IBlockStorePtr localService);

}   // namespace NCloud::NBlockStore::NCells
