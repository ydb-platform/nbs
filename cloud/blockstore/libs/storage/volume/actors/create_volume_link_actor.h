#pragma once

#include <cloud/blockstore/libs/storage/api/cell_proxy.h>
#include <cloud/blockstore/libs/storage/api/ss_proxy.h>
#include <cloud/blockstore/libs/storage/api/volume.h>
#include <cloud/blockstore/libs/storage/core/public.h>
#include <cloud/blockstore/libs/storage/volume/model/follower_disk.h>
#include <cloud/blockstore/libs/storage/volume/volume_events_private.h>

#include <cloud/storage/core/libs/common/backoff_delay_provider.h>

namespace NCloud::NBlockStore::NStorage {

///////////////////////////////////////////////////////////////////////////////
//
// TCreateVolumeLinkActor runs in the leader's cell.
//
//                  Describe both volumes in parallel
//                                 |
//                +----------------+----------------+
//                |                                 |
//                v                                 v
//          Describe leader                  Describe follower
//          Local SSProxy                           |
//                |                  +--------------+--------------+
//                |                  | Same cell                   | Cross-cell
//                |                  v                             v
//                |            Local SSProxy                   CellProxy
//                |                  |                      -> DescribeVolume
//                |                  |                       in follower cell
//                |                  +--------------+--------------+
//                +----------------+----------------+
//                                 |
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
//                | Same cell                       | Cross-cell
//                v                                 v
//        Local VolumeProxy                     CellProxy
//                |                     -> UpdateLinkOnFollower RPC
//                |                     -> VolumeProxy in follower cell
//                +----------------+----------------+
//                                 |
//                                 v
//                         Follower result
//                                 |
//                +----------------+----------------+
//                | Success                         | Final error
//                v                                 v
//    Persist Preparing on leader           Persist Error on leader
//                |                                 |
//                v                                 v
//       CreateLinkFinished(OK)            CreateLinkFinished(error)
//
// Remote Describe retries last longer when recovering a Created link.
// For a new link, exhausted transient retries leave no persisted record.

class TCreateVolumeLinkActor final
    : public NActors::TActorBootstrapped<TCreateVolumeLinkActor>
{
private:
    const TString LogPrefix;
    const NActors::TActorId VolumeActorId;

    TFollowerDiskInfo Follower;
    NProto::TVolume LeaderVolume;
    NProto::TVolume FollowerVolume;

    ui32 RemoteDescribeAttempts = 0;
    TBackoffDelayProvider RemoteDescribeRetryDelay{
        TDuration::Seconds(1),
        TDuration::Seconds(15)};

public:
    TCreateVolumeLinkActor(
        TString logPrefix,
        NActors::TActorId volumeActorId,
        TLeaderFollowerLink link,
        TFollowerDiskInfo::EState initialState);

    void Bootstrap(const NActors::TActorContext& ctx);

private:
    void DescribeRemoteFollower(const NActors::TActorContext& ctx);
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

    void FailLink(
        const NActors::TActorContext& ctx,
        const NProto::TError& error);

    void ReplyAndDie(
        const NActors::TActorContext& ctx,
        const NProto::TError& error);

private:
    STFUNC(StateWork);
};

////////////////////////////////////////////////////////////////////////////////

}   // namespace NCloud::NBlockStore::NStorage
