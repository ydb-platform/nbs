#include "service_actor.h"

#include "service_destroy_volume_actor.h"

#include <cloud/blockstore/libs/storage/api/ss_proxy.h>
#include <cloud/blockstore/libs/storage/api/volume.h>
#include <cloud/blockstore/libs/storage/api/volume_proxy.h>
#include <cloud/blockstore/libs/storage/core/probes.h>
#include <cloud/blockstore/libs/storage/core/proto_helpers.h>

#include <util/string/builder.h>

#include <google/protobuf/util/json_util.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

LWTRACE_USING(BLOCKSTORE_STORAGE_PROVIDER)

namespace {

////////////////////////////////////////////////////////////////////////////////

// Execute in the source cell. Tie the persisted handover to the exact schema
// object so a retry cannot drop a replacement that reused the source name.
class TDestroyLinkSourceActionActor final
    : public TActorBootstrapped<TDestroyLinkSourceActionActor>
{
private:
    const TRequestInfoPtr RequestInfo;
    const TStorageConfigPtr Config;
    const NProto::TGetLinkStatusRequest Link;
    NKikimrSchemeOp::TApplyIf ApplyIf;
    ui64 SourceTabletId = 0;
    bool VerifyingRemoval = false;

public:
    TDestroyLinkSourceActionActor(
        TRequestInfoPtr requestInfo,
        TStorageConfigPtr config, NProto::TGetLinkStatusRequest link)
        : RequestInfo(std::move(requestInfo))
        , Config(std::move(config))
        , Link(std::move(link))
    {}

    void Bootstrap(const TActorContext& ctx)
    {
        Become(&TThis::StateWork);
        ctx.Schedule(
            Config->GetDestroyVolumeTimeout(), new TEvents::TEvWakeup());
        DescribeSource(ctx);
    }

private:
    void DescribeSource(const TActorContext& ctx)
    {
        NCloud::SendWithUndeliveryTracking(
            ctx,
            MakeSSProxyServiceId(),
            std::make_unique<TEvSSProxy::TEvDescribeVolumeRequest>(
                Link.GetLeaderDiskId(), true /* exactDiskIdMatch */));
    }

    void HandleDescribe(
        const TEvSSProxy::TEvDescribeVolumeResponse::TPtr& ev,
        const TActorContext& ctx)
    {
        const auto* msg = ev->Get();
        if (IsNotFoundSchemeShardError(msg->GetError())) {
            ReplyAndDie(ctx, MakeError(VerifyingRemoval ? S_OK : S_ALREADY));
            return;
        }
        if (HasError(msg->GetError())) {
            ReplyAndDie(ctx, msg->GetError());
            return;
        }

        const auto& path = msg->PathDescription;
        const auto& volume = path.GetBlockStoreVolumeDescription();
        const auto& entry = path.GetSelf();
        if (!entry.GetPathId() || !volume.GetVolumeTabletId() ||
            volume.GetVolumeConfig().GetDiskId() != Link.GetLeaderDiskId())
        {
            Fail(ctx, E_REJECTED, "Cannot verify the physical source");
            return;
        }

        if (VerifyingRemoval) {
            if (SourceTabletId != volume.GetVolumeTabletId()) {
                Fail(ctx, E_PRECONDITION_FAILED, "Source has been replaced");
            } else {
                Fail(ctx, E_REJECTED, "Source still exists after destroy");
            }
            return;
        }

        SourceTabletId = volume.GetVolumeTabletId();
        ApplyIf.SetPathId(entry.GetPathId());
        ApplyIf.SetPathVersion(entry.GetPathVersion());
        NCloud::SendWithUndeliveryTracking(
            ctx,
            MakeVolumeProxyServiceId(),
            std::make_unique<TEvVolume::TEvGetLinkStatusRequest>(
                RequestInfo->CallContext, Link));
    }

    void HandleStatus(
        const TEvVolume::TEvGetLinkStatusResponse::TPtr& ev,
        const TActorContext& ctx)
    {
        const auto* msg = ev->Get();
        if (HasError(msg->GetError())) {
            ReplyAndDie(ctx, msg->GetError());
            return;
        }

        const auto& status = msg->Record;
        if (status.GetSourceVolumeTabletId() != SourceTabletId ||
            status.GetLinkUUID() != Link.GetLinkUUID() ||
            status.GetLeaderCellId() != Link.GetLeaderCellId() ||
            status.GetFollowerCellId() != Link.GetFollowerCellId())
        {
            Fail(ctx, E_PRECONDITION_FAILED, "Source does not own this link");
            return;
        }

        // Promotion can reach the follower before the leader persists its ACK.
        if (status.GetStatus() != NProto::LINK_STATUS_LEADERSHIP_TRANSFERRED) {
            Fail(ctx, E_REJECTED, "Source has not committed handover");
            return;
        }

        NCloud::Register(
            ctx,
            CreateConditionalDestroyVolumeActor(
                SelfId(), *Config, Link.GetLeaderDiskId(), std::move(ApplyIf)));
    }

    void HandleDestroyed(
        const TEvService::TEvDestroyVolumeResponse::TPtr& ev,
        const TActorContext& ctx)
    {
        if (HasError(ev->Get()->GetError())) {
            ReplyAndDie(ctx, ev->Get()->GetError());
            return;
        }

        // A successful no-op must not make the follower publish COMPLETED.
        VerifyingRemoval = true;
        DescribeSource(ctx);
    }

    void Fail(const TActorContext& ctx, ui32 code, TStringBuf reason)
    {
        ReplyAndDie(
            ctx,
            MakeError(
                code,
                TStringBuilder()
                    << reason << " for link " << Link.GetLinkUUID().Quote()
                    << " from " << Link.GetLeaderCellId() << "/"
                    << Link.GetLeaderDiskId() << " to "
                    << Link.GetFollowerCellId() << "/"
                    << Link.GetFollowerDiskId()));
    }

    void ReplyAndDie(const TActorContext& ctx, NProto::TError error)
    {
        LWTRACK(
            ResponseSent_Service,
            RequestInfo->CallContext->LWOrbit,
            "ExecuteAction_destroylinksource",
            RequestInfo->CallContext->RequestId);
        NCloud::Reply(
            ctx,
            *RequestInfo,
            std::make_unique<TEvService::TEvExecuteActionResponse>(
                std::move(error)));
        Die(ctx);
    }

    void HandleUndelivery(const TActorContext& ctx)
    {
        Fail(ctx, E_REJECTED, "Source cleanup request was not delivered");
    }

    void HandleTimeout(const TActorContext& ctx)
    {
        Fail(ctx, E_TIMEOUT, "Source cleanup timed out");
    }

    STFUNC(StateWork)
    {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvSSProxy::TEvDescribeVolumeResponse, HandleDescribe);
            HFunc(TEvVolume::TEvGetLinkStatusResponse, HandleStatus);
            HFunc(TEvService::TEvDestroyVolumeResponse, HandleDestroyed);
            CFunc(TEvSSProxy::EvDescribeVolumeRequest, HandleUndelivery);
            CFunc(TEvVolume::EvGetLinkStatusRequest, HandleUndelivery);
            CFunc(TEvents::TEvWakeup::EventType, HandleTimeout);

            default:
                HandleUnexpectedEvent(
                    ev, TBlockStoreComponents::SERVICE, __PRETTY_FUNCTION__);
        }
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TResultOrError<IActorPtr> TServiceActor::CreateDestroyLinkSourceActionActor(
    TRequestInfoPtr requestInfo, TString input)
{
    NProto::TGetLinkStatusRequest link;
    const auto parsed =
        google::protobuf::util::JsonStringToMessage(input, &link);
    if (!parsed.ok()) {
        return MakeError(E_ARGUMENT, parsed.ToString());
    }
    if (!link.GetLinkUUID() || !link.GetLeaderDiskId() ||
        !link.GetLeaderCellId() || !link.GetFollowerDiskId() ||
        !link.GetFollowerCellId() ||
        link.GetLeaderCellId() == link.GetFollowerCellId() ||
        (link.GetDiskId() && link.GetDiskId() != link.GetLeaderDiskId()))
    {
        return MakeError(
            E_ARGUMENT,
            "Source cleanup requires a UUID and both cross-cell endpoints");
    }
    if (link.GetLeaderCellId() != CellId) {
        return MakeError(
            E_REJECTED,
            TStringBuilder()
                << "Source cleanup for cell " << link.GetLeaderCellId().Quote()
                << " reached cell " << CellId.Quote());
    }

    // Only the source can confirm handover. Never forward caller headers or
    // allow a lookup of a pending creation through this action.
    link.ClearHeaders();
    link.MutableHeaders()->SetRequestId(requestInfo->CallContext->RequestId);
    link.MutableHeaders()->SetExactDiskIdMatch(true);
    link.SetDiskId(link.GetLeaderDiskId());
    link.ClearIncludePendingCreation();
    return {std::make_unique<TDestroyLinkSourceActionActor>(
        std::move(requestInfo), Config, std::move(link))};
}

}   // namespace NCloud::NBlockStore::NStorage
