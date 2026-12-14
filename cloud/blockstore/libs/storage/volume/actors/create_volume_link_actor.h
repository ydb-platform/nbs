#pragma once

#include <cloud/blockstore/libs/storage/api/cell_proxy.h>
#include <cloud/blockstore/libs/storage/api/ss_proxy.h>
#include <cloud/blockstore/libs/storage/api/volume.h>
#include <cloud/blockstore/libs/storage/core/public.h>
#include <cloud/blockstore/libs/storage/volume/model/follower_disk.h>
#include <cloud/blockstore/libs/storage/volume/volume_events_private.h>

namespace NCloud::NBlockStore::NStorage {

///////////////////////////////////////////////////////////////////////////////
//
// TCreateVolumeLinkActor runs in the leader's cell.
//
//                  Describe both volumes in parallel
//                                 |
//                +----------------+----------------+
//                v                                 v
//          Describe leader                  Describe follower
//          Local SSProxy                           |
//                |                  +--------------+--------------+
//                |                  v                             v
//                |              Same cell                     Cross-cell
//                |            Local SSProxy                   CellProxy
//                |                  |                      -> DescribeVolume
//                |                  |                       in follower cell
//                |                  +--------------+--------------+
//                +----------------+----------------+
//                                 v
//                    Validate both descriptions
//                                 |
//                                 v
//                     Persist Created on leader
//                                 |
//                                 v
//              UpdateLinkOnFollower(CREATE) with retries
//                                 |
//                +----------------+----------------+
//                v                                 v
//            Same cell                         Cross-cell
//        Local VolumeProxy                     CellProxy
//                |                     -> UpdateLinkOnFollower RPC
//                |                     -> VolumeProxy in follower cell
//                +----------------+----------------+
//                                 v
//                         Follower result
//                +----------------+----------------+
//                v                                 v
//             Success                         Final error
//    Persist Preparing on leader           Persist Error on leader
//                |                                 |
//                v                                 v
//       CreateLinkFinished(OK)            CreateLinkFinished(error)
//
// A failed Describe, validation or leader update ends creation immediately.
// The actor sends the leader an Error update before reporting the failure.

class TCreateVolumeLinkActor final
    : public NActors::TActorBootstrapped<TCreateVolumeLinkActor>
{
private:
    const TString LogPrefix;
    const NActors::TActorId VolumeActorId;

    TFollowerDiskInfo Follower;
    NProto::TVolume LeaderVolume;
    NProto::TVolume FollowerVolume;

public:
    TCreateVolumeLinkActor(
        TString logPrefix,
        NActors::TActorId volumeActorId,
        TLeaderFollowerLink link);

    void Bootstrap(const NActors::TActorContext& ctx);

private:
    void LinkVolumes(const NActors::TActorContext& ctx);
    void PersistOnLeader(const NActors::TActorContext& ctx);
    void PersistOnFollower(const NActors::TActorContext& ctx);

    void HandleDescribeVolumeResponse(
        const TEvSSProxy::TEvDescribeVolumeResponse::TPtr& ev,
        const NActors::TActorContext& ctx);

    // CellProxy returns TVolume directly. Both replies share LinkVolumes().
    void HandleRemoteDescribeVolumeResponse(
        const TEvCellProxy::TEvDescribeVolumeResponse::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandlePersistedOnLeader(
        const TEvVolumePrivate::TEvUpdateFollowerStateResponse::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandlePersistedOnFollower(
        const TEvVolumePrivate::TEvLinkOnFollowerCreated::TPtr& ev,
        const NActors::TActorContext& ctx);

    void ReplyAndDie(
        const NActors::TActorContext& ctx,
        const NProto::TError& error);

private:
    STFUNC(StateWork);
};

////////////////////////////////////////////////////////////////////////////////

}   // namespace NCloud::NBlockStore::NStorage
