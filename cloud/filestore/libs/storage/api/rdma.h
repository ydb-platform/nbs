#pragma once

#include "public.h"

#include <cloud/storage/core/libs/actors/public.h>

#include <contrib/ydb/library/actors/core/actorid.h>

#include <memory>

namespace NCloud::NFileStore::NProto {
    class TRdmaEndpoint;
}

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

// Pipe servers of the node's index tablets. The RDMA side channel delivers a
// request to the tablet of the client's pipe server.
struct IRdmaTabletRegistry
{
    virtual ~IRdmaTabletRegistry() = default;

    [[nodiscard]] virtual NActors::IActorPtr CreateForwarder() const = 0;

    virtual void RegisterPipe(
        const NActors::TActorId& pipeServerId,
        const NActors::TActorId& tabletActorId,
        const NActors::TActorId& forwarderId) = 0;

    virtual void UnregisterPipe(
        const NActors::TActorId& pipeServerId) noexcept = 0;

    virtual void UnregisterTablet(
        const NActors::TActorId& tabletActorId) noexcept = 0;

    virtual const NProto::TRdmaEndpoint& GetEndpoint() const noexcept = 0;
};

using IRdmaTabletRegistryPtr = std::shared_ptr<IRdmaTabletRegistry>;

}   // namespace NCloud::NFileStore::NStorage
