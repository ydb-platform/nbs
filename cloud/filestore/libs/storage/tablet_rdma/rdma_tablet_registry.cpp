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
    const auto* pipe = Pipes.FindPtr(pipeServerId);
    return pipe ? *pipe : nullptr;
}

void TRdmaTabletRegistry::RegisterPipe(
    const TActorId& pipeServerId,
    const TActorId& tabletActorId)
{
    auto newPipe =
        std::make_shared<TRdmaTabletPipe>(pipeServerId, tabletActorId);

    auto guard = Guard(Lock);
    TabletPipes[tabletActorId].insert(pipeServerId);

    auto [pipe, inserted] = Pipes.emplace(pipeServerId, newPipe);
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
    auto pipe = Pipes.find(pipeServerId);
    if (pipe == Pipes.end()) {
        return;
    }

    pipe->second->Gone = true;
    EraseTabletPipe(pipe->second->TabletActorId, pipeServerId);
    Pipes.erase(pipe);
}

void TRdmaTabletRegistry::UnregisterTablet(
    const TActorId& tabletActorId) noexcept
{
    TActorId forwarderId;
    {
        auto guard = Guard(Lock);
        auto tablet = TabletPipes.find(tabletActorId);
        if (tablet != TabletPipes.end()) {
            for (const auto& pipeServerId: tablet->second) {
                auto pipe = Pipes.find(pipeServerId);
                if (pipe != Pipes.end()) {
                    pipe->second->Gone = true;
                    Pipes.erase(pipe);
                }
            }
            TabletPipes.erase(tablet);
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
    auto tablet = TabletPipes.find(tabletActorId);
    if (tablet == TabletPipes.end()) {
        return;
    }

    tablet->second.erase(pipeServerId);
    if (tablet->second.empty()) {
        TabletPipes.erase(tablet);
    }
}

}   // namespace NCloud::NFileStore::NStorage
