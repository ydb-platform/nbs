#pragma once

#include <cloud/filestore/config/rdma.pb.h>
#include <cloud/filestore/libs/storage/api/rdma.h>

#include <contrib/ydb/library/actors/core/actorid.h>

#include <util/datetime/base.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/system/spinlock.h>

#include <atomic>
#include <memory>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

struct TRdmaTabletPipe
{
    const NActors::TActorId PipeServerId;
    const NActors::TActorId TabletActorId;
    const NActors::TActorId ForwarderId;
    // Set when the pipe leaves the registry.
    // Temporary while tablet disconnect is not equal to QP disconnect.
    std::atomic<bool> Gone = false;

    TRdmaTabletPipe(
            const NActors::TActorId& pipeServerId,
            const NActors::TActorId& tabletActorId,
            const NActors::TActorId& forwarderId)
        : PipeServerId(pipeServerId)
        , TabletActorId(tabletActorId)
        , ForwarderId(forwarderId)
    {}
};

using TRdmaTabletPipePtr = std::shared_ptr<TRdmaTabletPipe>;

////////////////////////////////////////////////////////////////////////////////

// A tablet registers a pipe server on RegisterRdmaPipeClientRequest and
// removes it when the pipe disconnects. Dying tablet removes
// all its pipes at once. The RDMA endpoint handler checks pipe when
// client connects and keeps the returned entry for the connection. "Gone" tells
// the connection that the pipe has left the registry.
class TRdmaTabletRegistry final
    : public IRdmaTabletRegistry
{
private:
    const NProto::TRdmaEndpoint Endpoint;
    const TDuration TabletRequestTimeout;

    mutable TAdaptiveLock Lock;
    THashMap<NActors::TActorId, TRdmaTabletPipePtr> PipeServerToTabletPipe;
    THashMap<NActors::TActorId, THashSet<NActors::TActorId>>
        TabletToPipeServers;

public:
    TRdmaTabletRegistry(
        NProto::TRdmaEndpoint endpoint,
        TDuration tabletRequestTimeout);

    // Empty if the pipe server is not registered.
    TRdmaTabletPipePtr FindPipe(
        const NActors::TActorId& pipeServerId) const noexcept;

    NActors::IActorPtr CreateForwarder() const override;

    void RegisterPipe(
        const NActors::TActorId& pipeServerId,
        const NActors::TActorId& tabletActorId,
        const NActors::TActorId& forwarderId) override;

    void UnregisterPipe(
        const NActors::TActorId& pipeServerId) noexcept override;

    void UnregisterTablet(
        const NActors::TActorId& tabletActorId) noexcept override;

    const NProto::TRdmaEndpoint& GetEndpoint() const noexcept override;

private:
    void EraseTabletPipe(
        const NActors::TActorId& tabletActorId,
        const NActors::TActorId& pipeServerId) noexcept;
};

using TRdmaTabletRegistryPtr = std::shared_ptr<TRdmaTabletRegistry>;

}   // namespace NCloud::NFileStore::NStorage
