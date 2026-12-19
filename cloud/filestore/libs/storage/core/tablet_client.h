#pragma once

#include "rdma_request.h"

#include <cloud/filestore/libs/rdma/client.h>
#include <cloud/filestore/libs/storage/api/tablet_proxy.h>

#include <cloud/storage/core/libs/rdma/iface/public.h>

#include <contrib/ydb/library/actors/core/actor.h>

#include <util/generic/hash.h>
#include <util/generic/string.h>

#include <memory>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

// Sends the requests to the index tablets: over the RDMA connection that
// IndexTabletProxy has started for the tablet, and
// through IndexTabletProxy if there is no such connection.
//
// The storage service keeps the client up to date and gives a copy of it to
// every actor that sends the requests.
class TTabletClient
{
    struct TRdmaConnection
    {
        NCloud::NStorage::NRdma::IClientEndpointPtr Endpoint;
        ui64 FileSystemEventSourceId = 0;
    };

    using TRdmaConnections = THashMap<TString, TRdmaConnection>;

private:
    std::shared_ptr<const TRdmaConnections> RdmaConnections;

public:
    void UpdateRdmaConnection(
        const TString& fileSystemId,
        NCloud::NStorage::NRdma::IClientEndpointPtr endpoint,
        ui64 fileSystemEventSourceId)
    {
        auto connections =
            RdmaConnections
                ? std::make_shared<TRdmaConnections>(*RdmaConnections)
                : std::make_shared<TRdmaConnections>();

        if (endpoint) {
            (*connections)[fileSystemId] = {
                .Endpoint = std::move(endpoint),
                .FileSystemEventSourceId = fileSystemEventSourceId};
        } else {
            connections->erase(fileSystemId);
        }

        if (connections->empty()) {
            RdmaConnections.reset();
        } else {
            RdmaConnections = std::move(connections);
        }
    }

    bool HasRdmaConnection(const TString& fileSystemId) const
    {
        return RdmaConnections && RdmaConnections->contains(fileSystemId);
    }

    // The payload of the request may reference memory that stays valid until
    // the sender gets the response. A request that the RDMA connection does
    // not take gets a payload of its own.
    template <typename TMethod>
    void Send(
        const NActors::TActorContext& ctx,
        std::unique_ptr<typename TMethod::TRequest> request,
        ui64 cookie,
        size_t maxRdmaResponseBytes) const
    {
        const auto* connection =
            RdmaConnections
                ? RdmaConnections->FindPtr(request->Record.GetFileSystemId())
                : nullptr;

        if (connection) {
            // IndexTabletProxy sets it in the requests that it sends
            if constexpr (requires { request->Record.MutableHeaders(); }) {
                request->Record.MutableHeaders()->SetFileSystemEventSourceId(
                    connection->FileSystemEventSourceId);
            }

            const bool sent = SendRdmaTabletRequest<TMethod>(
                ctx.ActorSystem(),
                connection->Endpoint,
                request,
                ctx.SelfID,
                cookie,
                Min(maxRdmaResponseBytes,
                    GetMaxRdmaTabletResponseBytes(*connection->Endpoint)));

            if (sent) {
                return;
            }

            DeepCopyIovecsToPayload(*request);
        }

        ctx.Send(
            MakeIndexTabletProxyServiceId(),
            request.release(),
            0 /* flags */,
            cookie);
    }
};

}   // namespace NCloud::NFileStore::NStorage
