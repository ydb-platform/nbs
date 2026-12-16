#include "service_actor.h"

#include <cloud/blockstore/libs/common/constants.h>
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

template <>
bool ConvertToRemoteRequestAndForward<TEvService::TReadBlocksLocalMethod>(
    const TActorContext& ctx,
    const TEvService::TEvReadBlocksLocalRequest::TPtr& ev,
    const TVolumeInfo& volume)
{
    NCloud::Register(ctx, CreateReadBlocksRemoteActor(
        ev,
        volume.VolumeInfo->GetBlockSize(),
        volume.VolumeClientActor));
    return true;
}

template <>
bool ConvertToRemoteRequestAndForward<TEvService::TWriteBlocksLocalMethod>(
    const TActorContext& ctx,
    const TEvService::TEvWriteBlocksLocalRequest::TPtr& ev,
    const TVolumeInfo& volume)
{
    NCloud::Register(ctx, CreateWriteBlocksRemoteActor(
        ev,
        volume.VolumeInfo->GetBlockSize(),
        volume.VolumeClientActor));
    return true;
}

// Only the receiving cell service can mark a write for sessionless delivery.
// Volume still checks the link when the request reaches the tablet.
template <typename TMethod>
NProto::TError ForwardCellCopyWrite(
    const TActorContext& ctx,
    const typename TMethod::TRequest::TPtr& ev,
    const TString& localCellId)
{
    if constexpr (!IsWriteMethod<TMethod>) {
        return MakeError(E_ARGUMENT, "Copy context is valid only for writes");
    }

    const auto* msg = ev->Get();
    const auto& headers = msg->Record.GetHeaders();
    if (!IsCellCopyWrite(msg->CallContext, headers)) {
        return MakeError(
            E_UNAUTHORIZED,
            "Expected an internal cell copy write");
    }
    if (!headers.GetExactDiskIdMatch()) {
        return MakeError(E_ARGUMENT, "Cell copy requires an exact disk ID");
    }
    if (headers.GetClientId() != CopyVolumeClientId) {
        return MakeError(E_ARGUMENT, "Cell copy requires the copy client ID");
    }

    const auto& diskId = GetDiskId(*msg);
    if (!diskId || !headers.GetCellId() || headers.GetCellId() != localCellId) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder()
                << "Invalid copy destination " << headers.GetCellId() << "/"
                << diskId << " in cell " << localCellId);
    }

    if constexpr (std::is_same_v<TMethod, TEvService::TWriteBlocksLocalMethod>)
    {
        // A tablet pipe cannot carry local SG buffers. Use the same
        // conversion actor as a remote write from a mounted client.
        NCloud::Register(
            ctx,
            CreateWriteBlocksRemoteActor(
                ev,
                msg->Record.GetBlockSize(),
                MakeVolumeProxyServiceId()));
    } else {
        ctx.Send(ev->Forward(MakeVolumeProxyServiceId()));
    }
    return {};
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

    if (msg->Record.GetHeaders().GetCopyLinkUUID()) {
        auto error = ForwardCellCopyWrite<TMethod>(ctx, ev, CellId);
        if (HasError(error)) {
            replyError(ctx, ev, error.GetCode(), error.GetMessage());
        }
        return;
    }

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
    record.MutableHeaders()->SetCellId(CellId);
    ForwardRequest<TEvService::TUpdateLinkOnFollowerMethod>(ctx, ev);
}

}   // namespace NCloud::NBlockStore::NStorage
