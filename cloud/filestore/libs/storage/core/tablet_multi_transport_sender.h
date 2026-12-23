#pragma once

#include "rdma_request.h"

#include <cloud/filestore/libs/rdma/client.h>
#include <cloud/filestore/libs/storage/api/tablet_proxy.h>

#include <cloud/storage/core/libs/rdma/iface/public.h>

#include <contrib/ydb/library/actors/core/actor.h>

#include <library/cpp/threading/light_rw_lock/lightrwlock.h>

#include <util/generic/hash.h>
#include <util/generic/string.h>

#include <array>
#include <atomic>
#include <memory>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

// Sends the requests to the index tablets: over the RDMA connection that
// IndexTabletProxy has started for the tablet, and
// through IndexTabletProxy if there is no such connection.
//
// The storage service owns the sender and keeps it up to date. The actors that
// the service starts use it by reference.
class TTabletMultiTransportSender
{
public:
    struct TRdmaConnection
    {
        NCloud::NStorage::NRdma::IClientEndpointPtr Endpoint;
        ui64 FileSystemEventSourceId = 0;
    };

private:
    struct TShard
    {
        mutable TLightRWLock Lock;
        THashMap<TString, TRdmaConnection> RdmaConnections;
    };

    static constexpr size_t ShardCount = 64;

    std::array<TShard, ShardCount> Shards;
    std::atomic<size_t> RdmaConnectionCount = 0;

public:
    void UpdateRdmaConnection(
        const TString& fileSystemId,
        NCloud::NStorage::NRdma::IClientEndpointPtr endpoint,
        ui64 fileSystemEventSourceId);

    // Without an endpoint if there is no connection
    TRdmaConnection FindRdmaConnection(const TString& fileSystemId) const;

    template <typename TMethod>
    void Send(
        const NActors::TActorContext& ctx,
        std::unique_ptr<typename TMethod::TRequest> request,
        ui64 cookie,
        size_t maxRdmaResponseBytes) const
    {
        const auto connection =
            FindRdmaConnection(request->Record.GetFileSystemId());

        Send<TMethod>(
            ctx,
            connection,
            std::move(request),
            cookie,
            maxRdmaResponseBytes);
    }

    // If the connection has an endpoint, the payload of the request may
    // reference memory that stays valid until the sender gets the response: a
    // request that the endpoint does not take gets a payload of its own.
    template <typename TMethod>
    static void Send(
        const NActors::TActorContext& ctx,
        const TRdmaConnection& connection,
        std::unique_ptr<typename TMethod::TRequest> request,
        ui64 cookie,
        size_t maxRdmaResponseBytes)
    {
        if (connection.Endpoint) {
            // IndexTabletProxy sets it in the requests that it sends
            if constexpr (requires { request->Record.MutableHeaders(); }) {
                request->Record.MutableHeaders()->SetFileSystemEventSourceId(
                    connection.FileSystemEventSourceId);
            }

            const bool sent = SendRdmaTabletRequest<TMethod>(
                ctx.ActorSystem(),
                connection.Endpoint,
                request,
                ctx.SelfID,
                cookie,
                Min(maxRdmaResponseBytes,
                    GetMaxRdmaTabletResponseBytes(*connection.Endpoint)));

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

private:
    static size_t GetShardIndex(const TString& fileSystemId);
};

}   // namespace NCloud::NFileStore::NStorage
