#include "rdma_tablet_registry.h"

#include "rdma_tablet_forwarder.h"

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

////////////////////////////////////////////////////////////////////////////////

TRdmaTabletRegistry::TRdmaTabletRegistry(
        NProto::TRdmaEndpoint endpoint,
        TDuration tabletRequestTimeout)
    : Endpoint(std::move(endpoint))
    , TabletRequestTimeout(tabletRequestTimeout)
{}

const NProto::TRdmaEndpoint& TRdmaTabletRegistry::GetEndpoint() const noexcept
{
    return Endpoint;
}

IActorPtr TRdmaTabletRegistry::CreateForwarder() const
{
    return CreateRdmaTabletForwarderActor(TabletRequestTimeout);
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
    const TActorId& tabletActorId,
    const TActorId& forwarderId)
{
    auto newPipe = std::make_shared<TRdmaTabletPipe>(
        pipeServerId,
        tabletActorId,
        forwarderId);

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
    auto guard = Guard(Lock);
    auto tablet = TabletToPipeServers.find(tabletActorId);
    if (tablet == TabletToPipeServers.end()) {
        return;
    }

    for (const auto& pipeServerId: tablet->second) {
        auto pipe = PipeServerToTabletPipe.find(pipeServerId);
        if (pipe != PipeServerToTabletPipe.end()) {
            pipe->second->Gone = true;
            PipeServerToTabletPipe.erase(pipe);
        }
    }
    TabletToPipeServers.erase(tablet);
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
