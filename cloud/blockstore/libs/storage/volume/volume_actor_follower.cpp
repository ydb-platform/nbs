#include "volume_actor.h"

#include <cloud/blockstore/libs/common/constants.h>
#include <cloud/blockstore/libs/storage/volume/model/helpers.h>

#include <cloud/storage/core/libs/common/format.h>

#include <google/protobuf/util/json_util.h>

#include <util/generic/algorithm.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

namespace {

////////////////////////////////////////////////////////////////////////////////

std::optional<TString> GetSourceDiskId(const NProto::TVolumeMeta& meta)
{
    const auto tags = ParseTags(meta.GetVolumeConfig().GetTagsStr());
    const auto* sourceDiskId = tags.FindPtr(SourceDiskIdTagName);
    if (!sourceDiskId) {
        return std::nullopt;
    }
    return *sourceDiskId;
}

void ReplyToLinkUpdate(
    const TActorContext& ctx,
    const TRequestInfo& requestInfo,
    const NProto::TError& error)
{
    NCloud::Reply(
        ctx,
        requestInfo,
        std::make_unique<TEvService::TEvUpdateLinkOnFollowerResponse>(error));
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

bool TVolumeActor::PrepareUpdateLeader(
    const TActorContext& ctx,
    ITransactionBase::TTransactionContext& tx,
    TTxVolume::TUpdateLeader& args)
{
    Y_UNUSED(ctx);
    Y_UNUSED(tx);
    Y_UNUSED(args);

    return true;
}

void TVolumeActor::ExecuteUpdateLeader(
    const TActorContext& ctx,
    ITransactionBase::TTransactionContext& tx,
    TTxVolume::TUpdateLeader& args)
{
    Y_UNUSED(ctx);

    TVolumeDatabase db(tx.DB);
    db.WriteLeader(args.Leader);
}

void TVolumeActor::CompleteUpdateLeader(
    const TActorContext& ctx,
    TTxVolume::TUpdateLeader& args)
{
    const auto current = State->FindLeader(args.Leader.Link);

    LOG_INFO(
        ctx,
        TBlockStoreComponents::VOLUME,
        "%s Persist leader %s %s -> %s",
        LogTitle.GetWithTime().c_str(),
        args.Leader.Link.Describe().c_str(),
        current ? current->Describe().c_str() : "{}",
        args.Leader.Describe().c_str());

    if (args.Leader.State == TLeaderDiskInfo::EState::Following) {
        State->FinishCreateLeaderRequest();
    }

    // A cancelled promotion must not enable client I/O while the removal
    // transaction is still waiting for its commit.
    if (State->IsLeaderLinkBeingRemoved(args.Leader.Link)) {
        ReplyToLinkUpdate(
            ctx,
            *args.RequestInfo,
            MakeError(E_CANCELLED, "Leader link was removed"));
        return;
    }

    State->AddOrUpdateLeader(args.Leader);

    RemoveSourceDiskIdTagIfNeeded(ctx);
    if (args.Leader.State >= TLeaderDiskInfo::EState::Leader &&
        State->IsSourceDiskIdTagRemovalInProgress())
    {
        AddPendingLeadershipTransferRequest(
            ctx,
            args.RequestInfo,
            args.Leader.Link);
        return;
    }

    ReplyToLinkUpdate(ctx, *args.RequestInfo, MakeError(S_OK));

    DestroyOutdatedLeaderIfNeeded(ctx);
}

////////////////////////////////////////////////////////////////////////////////

bool TVolumeActor::PrepareRemoveLeader(
    const TActorContext& ctx,
    ITransactionBase::TTransactionContext& tx,
    TTxVolume::TRemoveLeader& args)
{
    Y_UNUSED(ctx);
    Y_UNUSED(tx);
    Y_UNUSED(args);

    return true;
}

void TVolumeActor::ExecuteRemoveLeader(
    const TActorContext& ctx,
    ITransactionBase::TTransactionContext& tx,
    TTxVolume::TRemoveLeader& args)
{
    LOG_INFO(
        ctx,
        TBlockStoreComponents::VOLUME,
        "%s Remove leader %s",
        LogTitle.GetWithTime().c_str(),
        args.Link.Describe().c_str());

    TVolumeDatabase db(tx.DB);
    db.DeleteLeader(args.Link);
}

void TVolumeActor::CompleteRemoveLeader(
    const TActorContext& ctx,
    TTxVolume::TRemoveLeader& args)
{
    State->RemoveLeader(args.Link);
    State->FinishRemovingLeaderLink(args.Link);

    ReplyToLinkUpdate(ctx, *args.RequestInfo, MakeError(S_OK));

    RestartPartition(ctx, {});
}

////////////////////////////////////////////////////////////////////////////////

void TVolumeActor::CreateLeaderLink(
    TRequestInfoPtr requestInfo,
    TLeaderFollowerLink link,
    const NActors::TActorContext& ctx)
{
    auto currentLeader = State->FindLeader(link);
    if (currentLeader) {
        ReplyToLinkUpdate(ctx, *requestInfo, MakeError(S_ALREADY));
        return;
    }

    if (State->IsVolumeOperationRestricted()) {
        // Link propagation retries E_REJECTED responses with backoff.
        ReplyToLinkUpdate(
            ctx,
            *requestInfo,
            MakeError(
                E_REJECTED,
                "CreateVolumeLink is not allowed while another exclusive "
                "volume operation is in progress on the follower volume"));
        return;
    }

    State->StartCreateLeaderRequest(link);

    auto leaderInfo = TLeaderDiskInfo{
        .Link = std::move(link),
        .CreatedAt = TInstant::Now(),
        .State = TLeaderDiskInfo::EState::Following};

    ExecuteTx<TUpdateLeader>(
        ctx,
        std::move(requestInfo),
        std::move(leaderInfo));
}

void TVolumeActor::DestroyLeaderLink(
    TRequestInfoPtr requestInfo,
    TLeaderFollowerLink link,
    const NActors::TActorContext& ctx)
{
    auto currentLeader = State->FindLeader(link);
    if (!currentLeader) {
        const auto creatingLink = State->FindCreatingLeaderLink(link);
        if (!creatingLink) {
            ReplyToLinkUpdate(ctx, *requestInfo, MakeError(S_ALREADY));
            return;
        }

        // CREATE may have written the row without publishing it in memory yet.
        // Delete that row and let its completion observe the cancellation.
        link = *creatingLink;
    } else {
        link = currentLeader->Link;
        if (currentLeader->State >= TLeaderDiskInfo::EState::Leader) {
            ReplyToLinkUpdate(
                ctx,
                *requestInfo,
                MakeError(
                    E_INVALID_STATE,
                    "Cannot unlink after leadership has been transferred"));
            return;
        }
    }

    State->StartRemovingLeaderLink(link);
    ExecuteTx<TRemoveLeader>(ctx, std::move(requestInfo), std::move(link));
}

void TVolumeActor::UpdateLeaderLink(
    TRequestInfoPtr requestInfo,
    TLeaderFollowerLink link,
    TLeaderDiskInfo::EState state,
    bool requireExactMatch,
    const NActors::TActorContext& ctx)
{
    auto currentLeader = State->FindLeader(link);
    if (requireExactMatch && (!currentLeader || currentLeader->Link != link)) {
        ReplyToLinkUpdate(
            ctx,
            *requestInfo,
            MakeError(
                E_PRECONDITION_FAILED,
                TStringBuilder() << "Unexpected link for promotion "
                                 << link.Describe()));
        return;
    }

    if (!currentLeader || State->IsLeaderLinkBeingRemoved(currentLeader->Link))
    {
        ReplyToLinkUpdate(
            ctx,
            *requestInfo,
            MakeError(E_CANCELLED, "Leader link was removed"));
        return;
    }

    if (currentLeader->State > state) {
        ReplyToLinkUpdate(
            ctx,
            *requestInfo,
            MakeError(
                S_FALSE,
                TStringBuilder() << "Leader state already "
                                 << ToString(currentLeader->State)));
        return;
    }

    if (currentLeader->State == state) {
        RemoveSourceDiskIdTagIfNeeded(ctx);
        if (State->IsSourceDiskIdTagRemovalInProgress()) {
            AddPendingLeadershipTransferRequest(
                ctx,
                std::move(requestInfo),
                currentLeader->Link);
            return;
        }

        ReplyToLinkUpdate(ctx, *requestInfo, MakeError(S_ALREADY));
        return;
    }

    // Match may resolve the link by UUID alone or without a UUID. Updating
    // its state must preserve the identity of the persisted record.
    auto leaderInfo = TLeaderDiskInfo{
        .Link = std::move(currentLeader->Link),
        .CreatedAt = TInstant::Now(),
        .State = state};

    ExecuteTx<TUpdateLeader>(
        ctx,
        std::move(requestInfo),
        std::move(leaderInfo));
}

void TVolumeActor::DestroyOutdatedLeaderIfNeeded(
    const NActors::TActorContext& ctx)
{
    RemoveSourceDiskIdTagIfNeeded(ctx);
    if (State->IsSourceDiskIdTagRemovalInProgress()) {
        return;
    }

    for (const auto& leader: State->GetAllLeaders()) {
        if (leader.State != TLeaderDiskInfo::EState::Leader) {
            continue;
        }

        if (leader.Link.IsCrossCell()) {
            ScheduleRemoteSourceCleanup(ctx, leader.Link);
            continue;
        }

        const auto& destruction =
            State->StartOutdatedLeaderDestructionAttempt();

        auto request = std::make_unique<TEvService::TEvDestroyVolumeRequest>();
        request->Record.MutableHeaders()->SetExactDiskIdMatch(true);
        request->Record.SetDiskId(leader.Link.LeaderDiskId);

        auto event = std::make_unique<IEventHandle>(
            MakeStorageServiceId(),
            SelfId(),
            request.release(),
            0,                      // flags
            leader.Link.GetHash()   // cookie
        );

        LOG_INFO(
            ctx,
            TBlockStoreComponents::VOLUME,
            "%s Schedule destroying old leader DiskId=%s, try# %lu after "
            "%s",
            LogTitle.GetWithTime().c_str(),
            leader.Link.LeaderDiskId.Quote().c_str(),
            destruction.TryCount,
            FormatDuration(destruction.DelayProvider.GetDelay()).c_str());

        ctx.Schedule(destruction.DelayProvider.GetDelay(), std::move(event));
    }
}

// Both tablet recovery and partition startup can revisit the same link.
void TVolumeActor::ScheduleRemoteSourceCleanup(
    const TActorContext& ctx,
    const TLeaderFollowerLink& link)
{
    const bool pending = AnyOf(
        RemoteCleanupRequests,
        [&](const auto& request) { return request.second == link; });
    if (pending) {
        return;
    }

    NProto::TGetLinkStatusRequest lookup;
    lookup.SetLeaderDiskId(link.LeaderDiskId);
    lookup.SetLeaderCellId(link.LeaderCellId);
    lookup.SetFollowerDiskId(link.FollowerDiskId);
    lookup.SetFollowerCellId(link.FollowerCellId);
    lookup.SetLinkUUID(link.LinkUUID);

    NProto::TExecuteActionRequest action;
    action.SetAction("destroylinksource");
    const auto encoded = google::protobuf::util::MessageToJsonString(
        lookup,
        action.MutableInput());
    if (!encoded.ok()) {
        LOG_ERROR(
            ctx,
            TBlockStoreComponents::VOLUME,
            "%s Cannot encode source cleanup for %s: %s",
            LogTitle.GetWithTime().c_str(),
            link.Describe().c_str(),
            encoded.ToString().c_str());
        return;
    }

    const auto& attempt = State->StartOutdatedLeaderDestructionAttempt();
    RemoteCleanupRequests.emplace(attempt.TryCount, link);
    auto request = std::make_unique<TEvCellProxy::TEvExecuteActionRequest>(
        link.LeaderCellId,
        std::move(action),
        Config->GetDestroyVolumeTimeout());
    ctx.Schedule(
        attempt.DelayProvider.GetDelay(),
        std::make_unique<IEventHandle>(
            MakeCellProxyServiceId(),
            SelfId(),
            request.release(),
            IEventHandle::FlagForwardOnNondelivery,
            attempt.TryCount,
            &ctx.SelfID));
}

void TVolumeActor::AddPendingLeadershipTransferRequest(
    const TActorContext& ctx,
    TRequestInfoPtr requestInfo,
    const TLeaderFollowerLink& link)
{
    if (State->TryAddPendingLeadershipTransferRequest(requestInfo, link)) {
        return;
    }

    ReplyToLinkUpdate(
        ctx,
        *requestInfo,
        MakeError(
            E_REJECTED,
            "A leadership transfer request is already pending"));
}

void TVolumeActor::ReplyToPendingLeadershipTransferRequest(
    const TActorContext& ctx)
{
    const auto pending = State->TakePendingLeadershipTransfer();
    if (!pending) {
        return;
    }

    ReplyToLinkUpdate(ctx, *pending->Request, MakeError(S_OK));
}

void TVolumeActor::RemoveSourceDiskIdTagIfNeeded(const TActorContext& ctx)
{
    if (State->IsSourceDiskIdTagRemovalInProgress()) {
        return;
    }

    if (State->GetLeadershipStatus() != ELeadershipStatus::Principal) {
        return;
    }

    const bool hasPromotedLeader = AnyOf(
        State->GetAllLeaders(),
        [&](const TLeaderDiskInfo& leader)
        {
            return leader.State >= TLeaderDiskInfo::EState::Leader;
        });
    if (!hasPromotedLeader) {
        return;
    }

    const auto sourceDiskId = GetSourceDiskId(State->GetMeta());
    if (!sourceDiskId) {
        return;
    }

    State->StartSourceDiskIdTagRemoval();
    SendRemoveSourceDiskIdTagRequest(ctx, *sourceDiskId);
}

void TVolumeActor::SendRemoveSourceDiskIdTagRequest(
    const TActorContext& ctx,
    const TString& sourceDiskId)
{
    Y_DEBUG_ABORT_UNLESS(State->IsSourceDiskIdTagRemovalInProgress());

    TVector<TString> tagsToRemove{
        MakeTag(SourceDiskIdTagName, sourceDiskId)};
    if (sourceDiskId.empty()) {
        tagsToRemove.emplace_back(SourceDiskIdTagName);
    }

    // Publish the committed principal before the source tells clients to
    // switch. Waiting until the source is deleted would leave discovery
    // rejecting the target while the source stays attached to those clients.
    auto request = std::make_unique<TEvService::TEvRemoveTagsRequest>(
        State->GetDiskId(), std::move(tagsToRemove));
    NCloud::Send(ctx, MakeStorageServiceId(), std::move(request));
    ctx.Schedule(
        SourceDiskIdTagRemovalDelayProvider.GetDelayAndIncrease(),
        new TEvVolumePrivate::TEvRetryRemoveSourceDiskIdTag());
}

void TVolumeActor::FinishSourceDiskIdTagRemoval(const TActorContext& ctx)
{
    // A successful response can be stale. Keep waiting for the retry timer
    // until the volume has observed a configuration without the source tag.
    if (GetSourceDiskId(State->GetMeta()).has_value()) {
        return;
    }

    State->FinishSourceDiskIdTagRemoval();
    SourceDiskIdTagRemovalDelayProvider.Reset();
    ReplyToPendingLeadershipTransferRequest(ctx);
    DestroyOutdatedLeaderIfNeeded(ctx);
}

void TVolumeActor::HandleRemoveSourceDiskIdTagResponse(
    const TEvService::TEvRemoveTagsResponse::TPtr& ev,
    const TActorContext& ctx)
{
    if (!State->IsSourceDiskIdTagRemovalInProgress()) {
        return;
    }

    const auto& error = ev->Get()->GetError();
    if (HasError(error)) {
        LOG_WARN(
            ctx,
            TBlockStoreComponents::VOLUME,
            "%s Failed to remove source-disk-id tag: %s",
            LogTitle.GetWithTime().c_str(),
            FormatError(error).c_str());
        return;
    }

    FinishSourceDiskIdTagRemoval(ctx);
}

void TVolumeActor::HandleRetryRemoveSourceDiskIdTag(
    const TEvVolumePrivate::TEvRetryRemoveSourceDiskIdTag::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);

    if (!State->IsSourceDiskIdTagRemovalInProgress()) {
        return;
    }

    const auto sourceDiskId = GetSourceDiskId(State->GetMeta());
    if (!sourceDiskId) {
        FinishSourceDiskIdTagRemoval(ctx);
        return;
    }

    SendRemoveSourceDiskIdTagRequest(ctx, *sourceDiskId);
}

void TVolumeActor::HandleDestroyOutdatedLeaderVolumeResponse(
    const TEvService::TEvDestroyVolumeResponse::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    ProcessSourceCleanupResponse(
        ctx,
        State->FindLeaderByHash(ev->Cookie),
        ev->Get()->GetError());
}

void TVolumeActor::FinishRemoteSourceCleanup(
    const TActorContext& ctx,
    ui64 cookie,
    const NProto::TError& error)
{
    const auto it = RemoteCleanupRequests.find(cookie);
    if (it == RemoteCleanupRequests.end()) {
        return;
    }

    const auto link = std::move(it->second);
    RemoteCleanupRequests.erase(it);
    const auto leader = State->FindLeader(link);
    if (!leader || leader->State != TLeaderDiskInfo::EState::Leader ||
        leader->Link != link)
    {
        return;
    }

    // Only confirmed removal or an already absent source completes the link.
    if (!HasError(error) && error.GetCode() != S_OK &&
        error.GetCode() != S_ALREADY)
    {
        ProcessSourceCleanupResponse(
            ctx,
            leader,
            MakeError(E_REJECTED, "Source removal was not confirmed"));
        return;
    }

    ProcessSourceCleanupResponse(ctx, leader, error);
}

void TVolumeActor::ProcessSourceCleanupResponse(
    const TActorContext& ctx,
    const std::optional<TLeaderDiskInfo>& leader,
    const NProto::TError& error)
{
    const TString diskId =
        leader ? leader->Link.LeaderDiskIdForPrint() : "unknown";

    if (HasError(error)) {
        LOG_ERROR(
            ctx,
            TBlockStoreComponents::VOLUME,
            "%s Destroy leader volume %s error: %s",
            LogTitle.GetWithTime().c_str(),
            diskId.Quote().c_str(),
            FormatError(error).c_str());

        if (leader) {
            State->IncreaseOutdatedLeaderDestructionDelay();
            DestroyOutdatedLeaderIfNeeded(ctx);
        }
        return;
    }

    LOG_INFO(
        ctx,
        TBlockStoreComponents::VOLUME,
        "%s Destroy leader volume %s success",
        LogTitle.GetWithTime().c_str(),
        diskId.Quote().c_str());

    if (leader) {
        UpdateLeaderLink(
            CreateRequestInfo({}, 0, MakeIntrusive<TCallContext>()),
            leader->Link,
            TLeaderDiskInfo::EState::Principal,
            leader->Link.IsCrossCell(),
            ctx);
    }
}

void TVolumeActor::HandleUpdateLinkOnFollower(
    const TEvService::TEvUpdateLinkOnFollowerRequest::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();

    auto link = TLeaderFollowerLink{
        .LinkUUID = msg->Record.GetLinkUUID(),
        .LeaderDiskId = msg->Record.GetLeaderDiskId(),
        .LeaderCellId = msg->Record.GetLeaderCellId(),
        .FollowerDiskId = msg->Record.GetDiskId(),
        .FollowerCellId = msg->Record.GetFollowerCellId()};

    LOG_INFO(
        ctx,
        TBlockStoreComponents::VOLUME,
        "%s Handle update link %s on follower %s",
        LogTitle.GetWithTime().c_str(),
        link.Describe().c_str(),
        NProto::ELinkAction_Name(msg->Record.GetAction()).c_str());

    auto requestInfo =
        CreateRequestInfo(ev->Sender, ev->Cookie, msg->CallContext);

    if (link.FollowerDiskId != State->GetDiskId()) {
        TString message = TStringBuilder()
                          << "Delivered to " << State->GetDiskId().Quote()
                          << " instead of " << link.FollowerDiskId.Quote();
        LOG_ERROR(
            ctx,
            TBlockStoreComponents::VOLUME,
            "%s Handle update link %s on follower error: %s",
            LogTitle.GetWithTime().c_str(),
            link.Describe().c_str(),
            message.c_str());

        ReplyToLinkUpdate(
            ctx,
            *requestInfo,
            MakeError(E_ARGUMENT, std::move(message)));
        return;
    }

    switch (msg->Record.GetAction()) {
        case NProto::LINK_ACTION_CREATE: {
            CreateLeaderLink(std::move(requestInfo), std::move(link), ctx);
            break;
        }
        case NProto::LINK_ACTION_DESTROY: {
            DestroyLeaderLink(std::move(requestInfo), std::move(link), ctx);
            break;
        }
        case NProto::LINK_ACTION_COMPLETED: {
            // The remote service stamps CellId. Keep legacy local updates
            // compatible with missing UUIDs and partial addresses.
            UpdateLeaderLink(
                std::move(requestInfo),
                std::move(link),
                TLeaderDiskInfo::EState::Leader,
                !msg->Record.GetHeaders().GetCellId().empty(),
                ctx);
            break;
        }
        default: {
            break;
        }
    }
}

}   // namespace NCloud::NBlockStore::NStorage
