#include "service_actor.h"

#include <cloud/blockstore/libs/service/request_helpers.h>
#include <cloud/blockstore/libs/storage/api/undelivered.h>
#include <cloud/blockstore/libs/storage/api/volume_proxy.h>
#include <cloud/blockstore/libs/storage/core/config.h>
#include <cloud/blockstore/libs/storage/core/forward_helpers.h>
#include <cloud/blockstore/libs/storage/core/probes.h>
#include <cloud/blockstore/libs/storage/core/proto_helpers.h>

#include <util/string/builder.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

LWTRACE_USING(BLOCKSTORE_STORAGE_PROVIDER);

namespace {

////////////////////////////////////////////////////////////////////////////////

template <typename TMethod>
bool ConvertToRemoteRequestAndForward(
    const TActorContext& ctx,
    const typename TMethod::TRequest::TPtr& ev,
    const TVolumeInfo& volume)
{
    if (volume.VolumeClientActor) {
        ForwardRequestWithNondeliveryTracking(ctx, volume.VolumeClientActor, *ev);
        return true;
    }
    return false;
}

template <typename TMethod>
bool ReplyIfBadSgList(
    const TActorContext& ctx,
    const typename TMethod::TRequest::TPtr& ev,
    ui32 blockSize)
{
    const auto& request = ev->Get()->Record;

    NProto::TError error;
    if (auto guard = request.Sglist.Acquire()) {
        const ui64 expected = CalculateBytesCount(request, blockSize);
        const ui64 actual = SgListGetSize(guard.Get());
        if (actual != expected) {
            error = MakeError(
                E_ARGUMENT,
                TStringBuilder() << "sglist size " << actual
                                 << " does not match the request size "
                                 << expected);
        }
    } else {
        error = MakeError(E_REJECTED, "failed to acquire sglist");
    }

    if (!HasError(error)) {
        return false;
    }

    NCloud::Reply(
        ctx,
        *ev,
        std::make_unique<typename TMethod::TResponse>(std::move(error)));
    return true;
}

template <>
bool ConvertToRemoteRequestAndForward<TEvService::TReadBlocksLocalMethod>(
    const TActorContext& ctx,
    const TEvService::TEvReadBlocksLocalRequest::TPtr& ev,
    const TVolumeInfo& volume)
{
    const ui32 blockSize = volume.VolumeInfo->GetBlockSize();
    if (!ReplyIfBadSgList<TEvService::TReadBlocksLocalMethod>(
            ctx,
            ev,
            blockSize))
    {
        NCloud::Register(
            ctx,
            CreateReadBlocksRemoteActor(
                ev,
                blockSize,
                volume.VolumeClientActor));
    }
    return true;
}

template <>
bool ConvertToRemoteRequestAndForward<TEvService::TWriteBlocksLocalMethod>(
    const TActorContext& ctx,
    const TEvService::TEvWriteBlocksLocalRequest::TPtr& ev,
    const TVolumeInfo& volume)
{
    const ui32 blockSize = volume.VolumeInfo->GetBlockSize();
    if (!ReplyIfBadSgList<TEvService::TWriteBlocksLocalMethod>(
            ctx,
            ev,
            blockSize))
    {
        NCloud::Register(
            ctx,
            CreateWriteBlocksRemoteActor(
                ev,
                blockSize,
                volume.VolumeClientActor));
    }
    return true;
}

NProto::TError ValidateUpdateLinkOnFollowerRequest(
    const NProto::TUpdateLinkOnFollowerRequest& record,
    const TString& localCellId)
{
    const auto action = record.GetAction();
    if (!record.GetDiskId() || !record.GetLinkUUID() ||
        !record.GetLeaderDiskId() || !record.GetLeaderCellId() ||
        !record.GetFollowerCellId() ||
        record.GetFollowerCellId() != localCellId ||
        record.GetLeaderCellId() == record.GetFollowerCellId() ||
        !NProto::ELinkAction_IsValid(action) ||
        action == NProto::LINK_ACTION_UNSPECIFIED)
    {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder()
                << "Invalid UpdateLinkOnFollower arguments: "
                << "DiskId=" << record.GetDiskId().Quote()
                << ", LinkUUID=" << record.GetLinkUUID().Quote()
                << ", LeaderDiskId=" << record.GetLeaderDiskId().Quote()
                << ", LeaderCellId=" << record.GetLeaderCellId().Quote()
                << ", FollowerCellId=" << record.GetFollowerCellId().Quote()
                << ", LocalCellId=" << localCellId.Quote()
                << ", Action=" << static_cast<int>(action));
    }

    // Promotion starts source cleanup, which still targets the local cell.
    if (action == NProto::LINK_ACTION_COMPLETED) {
        return MakeError(
            E_NOT_IMPLEMENTED,
            "LINK_ACTION_COMPLETED is not supported by this method yet");
    }

    return {};
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

template <typename TMethod>
void TServiceActor::ForwardRequest(
    const TActorContext& ctx,
    const typename TMethod::TRequest::TPtr& ev)
{
    const auto* msg = ev->Get();

    LWTRACK(
        RequestReceived_Service,
        msg->CallContext->LWOrbit,
        TMethod::Name,
        msg->CallContext->RequestId);

    const TString& diskId = GetDiskId(*msg);
    const TString& sessionId = GetSessionId(*msg);
    const TString& clientId = GetClientId(*msg);

    auto replyError = [=] (
        const TActorContext& ctx,
        const typename TMethod::TRequest::TPtr& ev,
        ui32 errorCode,
        TString errorMessage)
    {
        auto response = std::make_unique<typename TMethod::TResponse>(
            MakeError(errorCode, std::move(errorMessage)));

        NCloud::Reply(ctx, *ev, std::move(response));
    };

    if constexpr (!RequiresMount<TMethod>) {
        auto volume = State.GetVolume(diskId);
        if (volume) {
            auto* clientInfo = volume->GetClientInfo(clientId);
            if (clientInfo) {
                // forward request directly to the volume
                LOG_TRACE(ctx, TBlockStoreComponents::SERVICE,
                    "Forward %s request to volume: %lu %s",
                    TMethod::Name,
                    volume->TabletId,
                    ToString(volume->VolumeActor).data());
                TActorId target;
                if (volume->VolumeActor) {
                    target = volume->VolumeActor;
                } else if (volume->VolumeClientActor) {
                    target = volume->VolumeClientActor;
                }
                if (target) {
                    ForwardRequestWithNondeliveryTracking(ctx, target, *ev);
                    return;
                }
            }
        }
        // forward request through tablet pipe
        ctx.Send(ev->Forward(MakeVolumeProxyServiceId()));
        return;
    }

    auto volume = State.GetVolume(diskId);
    if (!volume) {
        replyError(
            ctx,
            ev,
            E_BS_INVALID_SESSION,
            "Invalid session (volume not found)");
        return;
    }

    auto* clientInfo = volume->GetClientInfo(clientId);
    if (!clientInfo) {
        replyError(
            ctx,
            ev,
            E_BS_INVALID_SESSION,
            "Invalid session (clientInfo not found)");
        return;
    }

    Y_ABORT_UNLESS(volume && clientInfo);

    if (volume->SessionId != sessionId) {
        replyError(
            ctx,
            ev,
            E_BS_INVALID_SESSION,
            "Invalid session (SessionId does not match)");
        return;
    }

    clientInfo->LastActivityTime = ctx.Now();

    msg->CallContext->SetSilenceRetriableErrors(volume->RebindingIsInflight);

    if (volume->BindingType != NProto::BINDING_REMOTE &&
        clientInfo->KeepsVolumeLocal())
    {
        if (volume->State == TVolumeInfo::INITIAL) {
            // Volume tablet is neither started nor starting: remount is
            // required to trigger volume tablet start
            replyError(
                ctx,
                ev,
                E_BS_INVALID_SESSION,
                "Invalid session (State=INITIAL)");
            return;
        }

        if (volume->State != TVolumeInfo::STARTED) {
            // Volume tablet is starting or rebooting
            replyError(
                ctx,
                ev,
                E_REJECTED,
                TStringBuilder()
                    << "Volume " << diskId.Quote() << " has not started yet");
            return;
        }
    }

    if constexpr (IsReadOrWriteMethod<TMethod>) {
        if (auto* io = clientInfo->CellInboundIOCounters.get()) {
            if constexpr (IsReadMethod<TMethod>) {
                io->Read.fetch_add(1, std::memory_order_relaxed);
            } else if constexpr (IsZeroMethod<TMethod>) {
                io->Zero.fetch_add(1, std::memory_order_relaxed);
            } else {
                io->Write.fetch_add(1, std::memory_order_relaxed);
            }
        }

        if (volume->VolumeInfo.Defined()) {
            ReadWriteCounters.Update(
                ctx.Now(),
                Config->GetPingMetricsHalfDecayInterval(),
                CalculateBytesCount(
                    msg->Record,
                    volume->VolumeInfo->GetBlockSize()));
        } else {
            Y_DEBUG_ABORT_UNLESS(0);
        }
    }

    if (volume->VolumeActor) {
        // forward request directly to the volume
        LOG_TRACE(ctx, TBlockStoreComponents::SERVICE,
            "Forward %s request to volume: %lu %s",
            TMethod::Name,
            volume->TabletId,
            ToString(volume->VolumeActor).data());

        ForwardRequestWithNondeliveryTracking(
            ctx,
            volume->VolumeActor,
            *ev);
        return;
    }

    bool convertedToRemote = ConvertToRemoteRequestAndForward<TMethod>(
        ctx,
        ev,
        *volume);
    if (convertedToRemote) {
        return;
    }

    // forward request through tablet pipe
    ctx.Send(ev->Forward(MakeVolumeProxyServiceId()));
}

#define BLOCKSTORE_FORWARD_REQUEST(name, ns)                                   \
    void TServiceActor::Handle##name(                                          \
        const ns::TEv##name##Request::TPtr& ev,                                \
        const TActorContext& ctx)                                              \
    {                                                                          \
        ForwardRequest<ns::T##name##Method>(ctx, ev);                          \
    }                                                                          \
// BLOCKSTORE_FORWARD_REQUEST

BLOCKSTORE_FORWARD_REQUEST(ReadBlocks,          TEvService)
BLOCKSTORE_FORWARD_REQUEST(WriteBlocks,         TEvService)
BLOCKSTORE_FORWARD_REQUEST(ZeroBlocks,          TEvService)
BLOCKSTORE_FORWARD_REQUEST(StatVolume,          TEvService)
BLOCKSTORE_FORWARD_REQUEST(CreateCheckpoint,    TEvService)
BLOCKSTORE_FORWARD_REQUEST(DeleteCheckpoint,    TEvService)
BLOCKSTORE_FORWARD_REQUEST(GetChangedBlocks,    TEvService)
BLOCKSTORE_FORWARD_REQUEST(GetCheckpointStatus, TEvService)
BLOCKSTORE_FORWARD_REQUEST(ReadBlocksLocal,     TEvService)
BLOCKSTORE_FORWARD_REQUEST(WriteBlocksLocal,    TEvService)

#undef BLOCKSTORE_FORWARD_REQUEST

////////////////////////////////////////////////////////////////////////////////

void TServiceActor::HandleUpdateLinkOnFollower(
    const TEvService::TEvUpdateLinkOnFollowerRequest::TPtr& ev,
    const TActorContext& ctx)
{
    // Validate the external entry only. Native same-cell callers still send
    // their requests directly to VolumeProxy.
    auto& record = ev->Get()->Record;
    const auto error = ValidateUpdateLinkOnFollowerRequest(record, CellId);
    if (HasError(error)) {
        NCloud::Reply(
            ctx,
            *ev,
            std::make_unique<TEvService::TEvUpdateLinkOnFollowerResponse>(
                error));
        return;
    }

    record.MutableHeaders()->SetExactDiskIdMatch(true);
    ForwardRequest<TEvService::TUpdateLinkOnFollowerMethod>(ctx, ev);
}

}   // namespace NCloud::NBlockStore::NStorage
