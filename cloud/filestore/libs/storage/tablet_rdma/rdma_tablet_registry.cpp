#include "rdma_tablet_registry.h"

#include "rdma_private.h"

#include <contrib/ydb/library/actors/core/actor.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

////////////////////////////////////////////////////////////////////////////////

TRdmaTabletRegistry::TRdmaTabletRegistry(NProto::TRdmaEndpoint endpoint)
    : Endpoint(std::move(endpoint))
{}

const NProto::TRdmaEndpoint& TRdmaTabletRegistry::GetEndpoint() const noexcept
{
    return Endpoint;
}

void TRdmaTabletRegistry::AttachForwarder(const TActorId& forwarderId)
{
    auto guard = Guard(Lock);
    ForwarderId = forwarderId;
}

TRdmaTabletPipePtr TRdmaTabletRegistry::FindPipe(
    const TActorId& pipeServerId) const noexcept
{
    auto guard = Guard(Lock);
    const auto* pipe = PipeServerToTabletPipe.FindPtr(pipeServerId);
    return pipe ? *pipe : nullptr;
}

void TRdmaTabletRegistry::RegisterPipe(
    const TActorId& pipeServerId,
    const TActorId& tabletActorId)
{
    auto newPipe =
        std::make_shared<TRdmaTabletPipe>(pipeServerId, tabletActorId);

    auto guard = Guard(Lock);
    TabletToPipeServers[tabletActorId].insert(pipeServerId);

    auto [pipe, inserted] =
        PipeServerToTabletPipe.emplace(pipeServerId, newPipe);
    if (inserted || pipe->second->TabletActorId == tabletActorId) {
        return;
    }

    pipe->second->Gone = true;
    EraseTabletPipe(pipe->second->TabletActorId, pipeServerId);
    pipe->second = std::move(newPipe);
}

void TRdmaTabletRegistry::UnregisterPipe(const TActorId& pipeServerId) noexcept
{
    auto guard = Guard(Lock);
    auto pipe = PipeServerToTabletPipe.find(pipeServerId);
    if (pipe == PipeServerToTabletPipe.end()) {
        return;
    }

    pipe->second->Gone = true;
    EraseTabletPipe(pipe->second->TabletActorId, pipeServerId);
    PipeServerToTabletPipe.erase(pipe);
}

void TRdmaTabletRegistry::UnregisterTablet(
    const TActorId& tabletActorId) noexcept
{
    TActorId forwarderId;
    {
        auto guard = Guard(Lock);
        auto tablet = TabletToPipeServers.find(tabletActorId);
        if (tablet != TabletToPipeServers.end()) {
            for (const auto& pipeServerId: tablet->second) {
                auto pipe = PipeServerToTabletPipe.find(pipeServerId);
                if (pipe != PipeServerToTabletPipe.end()) {
                    pipe->second->Gone = true;
                    PipeServerToTabletPipe.erase(pipe);
                }
            }
            TabletToPipeServers.erase(tablet);
        }
        forwarderId = ForwarderId;
    }

    if (forwarderId) {
        TActivationContext::Send(
            forwarderId,
            std::make_unique<TEvRdmaTabletPrivate::TEvTabletGone>(
                tabletActorId));
    }
}

void TRdmaTabletRegistry::EraseTabletPipe(
    const TActorId& tabletActorId,
    const TActorId& pipeServerId) noexcept
{
    auto tablet = TabletToPipeServers.find(tabletActorId);
    if (tablet == TabletToPipeServers.end()) {
        return;
    }

    tablet->second.erase(pipeServerId);
    if (tablet->second.empty()) {
        TabletToPipeServers.erase(tablet);
    }
}

}   // namespace NCloud::NFileStore::NStorage
