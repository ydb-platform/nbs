#include "volume_actor.h"

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

namespace {

////////////////////////////////////////////////////////////////////////////////

NProto::ELinkStatus TranslateState(TFollowerDiskInfo::EState state)
{
    switch (state) {
        case TFollowerDiskInfo::EState::None:
        case TFollowerDiskInfo::EState::Created:
        case TFollowerDiskInfo::EState::Preparing:
            return NProto::ELinkStatus::LINK_STATUS_PREPARING;

        case TFollowerDiskInfo::EState::DataReady:
            return NProto::ELinkStatus::LINK_STATUS_LEADERSHIP_TRANSFERRING;

        case TFollowerDiskInfo::EState::LeadershipTransferred:
            return NProto::ELinkStatus::LINK_STATUS_LEADERSHIP_TRANSFERRED;

        case TFollowerDiskInfo::EState::Error:
            return NProto::ELinkStatus::LINK_STATUS_ERROR;
    }
    return NProto::ELinkStatus::LINK_STATUS_NOT_FOUND;
}

NProto::ELinkStatus TranslateState(TLeaderDiskInfo::EState state)
{
    switch (state) {
        case TLeaderDiskInfo::EState::None:
        case TLeaderDiskInfo::EState::Following:
            return NProto::ELinkStatus::LINK_STATUS_PREPARING;

        case TLeaderDiskInfo::EState::Leader:
            return NProto::ELinkStatus::LINK_STATUS_LEADERSHIP_TRANSFERRED;

        case TLeaderDiskInfo::EState::Principal:
            return NProto::ELinkStatus::LINK_STATUS_COMPLETED;
    }
    return NProto::ELinkStatus::LINK_STATUS_NOT_FOUND;
}

}   // namespace

void TVolumeActor::HandleGetLinkStatus(
    const TEvVolume::TEvGetLinkStatusRequest::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    const auto* msg = ev->Get();

    auto link = TLeaderFollowerLink{
        .LinkUUID = "",
        .LeaderDiskId = msg->Record.GetLeaderDiskId(),
        .LeaderCellId = msg->Record.GetLeaderCellId(),
        .FollowerDiskId = msg->Record.GetFollowerDiskId(),
        .FollowerCellId = msg->Record.GetFollowerCellId()};

    auto follower = State->FindFollower(link);
    if (follower) {
        link = follower->Link;
    }
    auto leader = State->FindLeader(link);
    if (leader) {
        link = leader->Link;
    }

    // A destroy may race the first Describe, before the link is persisted.
    const TCreateFollowerRequestInfo* creation = nullptr;
    const auto lookupMode = msg->Record.GetLookupMode();
    if (!follower && !leader &&
        lookupMode == NProto::LINK_LOOKUP_INCLUDE_PENDING_CREATION)
    {
        creation = State->FindCreateFollowerRequestInfo(link);
        if (creation) {
            link = creation->Link;
        }
    }

    LOG_INFO(
        ctx,
        TBlockStoreComponents::VOLUME,
        "%s Get link status %s Follower: %s, Leader: %s",
        LogTitle.GetWithTime().c_str(),
        link.Describe().c_str(),
        follower ? follower->Describe().c_str() : "<none>",
        leader ? leader->Describe().c_str() : "<none>");

    auto response =
        std::make_unique<TEvVolume::TEvGetLinkStatusResponse>(MakeError(S_OK));

    if (follower || leader || creation) {
        response->Record.SetLinkUUID(link.LinkUUID);
        response->Record.SetLeaderCellId(link.LeaderCellId);
        response->Record.SetFollowerCellId(link.FollowerCellId);
    }

    if (follower) {
        // FindFollower matched both addresses with an empty UUID. A UUID-only
        // match could have accepted a different endpoint of the same link.
        if (msg->Record.GetLinkUUID() &&
            msg->Record.GetLinkUUID() == follower->Link.LinkUUID &&
            State->GetDiskId() == follower->Link.LeaderDiskId)
        {
            response->Record.SetSourceVolumeTabletId(TabletID());
        }
        response->Record.SetStatus(TranslateState(follower->State));
        response->Record.SetMigratedBytes(follower->MigratedBytes.value_or(0));
        response->Record.SetErrorMessage(follower->ErrorMessage);
    } else if (leader) {
        response->Record.SetStatus(TranslateState(leader->State));
        response->Record.SetErrorMessage(leader->ErrorMessage);
    } else if (creation) {
        response->Record.SetStatus(NProto::ELinkStatus::LINK_STATUS_PREPARING);
    } else {
        response->Record.SetStatus(NProto::ELinkStatus::LINK_STATUS_NOT_FOUND);
    }

    NCloud::Reply(ctx, *ev, std::move(response));
}

}   // namespace NCloud::NBlockStore::NStorage
