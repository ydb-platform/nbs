#include "service_actor.h"

namespace NCloud::NBlockStore::NStorage {

using namespace NKikimr;

////////////////////////////////////////////////////////////////////////////////

void TServiceActor::HandleListLocalVolumeActors(
    const TEvServicePrivate::TEvListLocalVolumeActorsRequest::TPtr& ev,
    const TActorContext& ctx)
{
    LOG_DEBUG(
        ctx,
        TBlockStoreComponents::SERVICE,
        "Listing local Volume actors");

    // Include all registered local actors, regardless of client mount sessions.
    // Merge primary and shadow disk registrations for the same actor.
    THashMap<NActors::TActorId, bool> actors;
    for (const auto& [diskId, actorId]: RegisteredVolumeActors) {
        if (actorId.NodeId() != SelfId().NodeId()) {
            continue;
        }

        // Match mounted clients to their recorded actor, which may differ from
        // the actor currently registered for this disk ID.
        const auto volume = State.GetVolume(diskId);
        const bool hasLocalMountSession =
            volume && volume->IsMounted() && volume->VolumeActor == actorId;
        actors[actorId] |= hasLocalMountSession;
    }

    auto response =
        std::make_unique<TEvServicePrivate::TEvListLocalVolumeActorsResponse>();
    response->Volumes.reserve(actors.size());
    for (const auto& [actorId, hasLocalMountSession]: actors) {
        response->Volumes.push_back({actorId, hasLocalMountSession});
    }

    NCloud::Reply(ctx, *ev, std::move(response));
}

}   // namespace NCloud::NBlockStore::NStorage
