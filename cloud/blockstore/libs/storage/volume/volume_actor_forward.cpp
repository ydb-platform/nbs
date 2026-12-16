#include "volume_actor.h"

#include <cloud/blockstore/libs/common/request_checksum_helpers.h>
#include <cloud/blockstore/libs/service/request_helpers.h>
#include <cloud/blockstore/libs/storage/api/undelivered.h>
#include <cloud/blockstore/libs/storage/core/config.h>
#include <cloud/blockstore/libs/storage/core/forward_helpers.h>
#include <cloud/blockstore/libs/storage/core/probes.h>
#include <cloud/blockstore/libs/storage/core/proto_helpers.h>
#include <cloud/blockstore/libs/storage/disk_agent/model/public.h>
#include <cloud/blockstore/libs/storage/partition_common/actor_checkrange.h>
#include <cloud/blockstore/libs/storage/volume/model/merge.h>
#include <cloud/blockstore/libs/storage/volume/model/stripe.h>

#include <cloud/storage/core/libs/common/format.h>
#include <cloud/storage/core/libs/common/media.h>
#include <cloud/storage/core/libs/common/verify.h>
#include <cloud/storage/core/libs/diagnostics/trace_serializer.h>

#include <contrib/ydb/core/base/logoblob.h>

#include <util/generic/guid.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

LWTRACE_USING(BLOCKSTORE_STORAGE_PROVIDER);

namespace {

////////////////////////////////////////////////////////////////////////////////

// The request may cross a tablet pipe or wait in a queue. Only the target
// volume knows whether the addressed link still accepts writes.
template <typename TMethod>
TResultOrError<TBlockRange64> BuildCellCopyRange(
    const typename TMethod::TRequest& msg,
    const TVolumeState& state)
{
    const auto& record = msg.Record;
    const auto& headers = record.GetHeaders();
    if (record.GetDiskId() != state.GetDiskId() ||
        !state.IsFollowingRemoteLink(
            headers.GetCopyLinkUUID(),
            headers.GetCellId()))
    {
        return MakeError(
            E_PRECONDITION_FAILED,
            TStringBuilder() << TMethod::Name << " to " << headers.GetCellId()
                             << "/" << state.GetDiskId()
                             << " does not match an active follower link");
    }

    const ui32 blockSize = state.GetBlockSize();
    if (!blockSize || !state.GetBlocksCount()) {
        return MakeError(E_REJECTED, "Cell copy target geometry is not ready");
    }

    ui64 count = 0;
    if constexpr (std::is_same_v<TMethod, TEvService::TWriteBlocksMethod>) {
        if (record.GetBlockSize() && record.GetBlockSize() != blockSize) {
            return MakeError(
                E_ARGUMENT,
                TStringBuilder()
                    << "Copy block size " << record.GetBlockSize()
                    << " differs from target block size " << blockSize
                    << " for " << state.GetDiskId().Quote());
        }

        // Copy writes are serialized with one target block per buffer.
        // Downstream range helpers accumulate the byte count in ui32.
        const auto& blocks = record.GetBlocks();
        count = blocks.BuffersSize();
        if (count * blockSize > Max<ui32>()) {
            return MakeError(E_ARGUMENT, "Cell copy write is too large");
        }
        for (const auto& buffer: blocks.GetBuffers()) {
            if (buffer.size() != blockSize) {
                return MakeError(
                    E_ARGUMENT,
                    TStringBuilder()
                        << "Expected " << blockSize
                        << " bytes per copy buffer, got " << buffer.size());
            }
        }
    } else if constexpr (IsZeroMethod<TMethod>) {
        count = record.GetBlocksCount();
    } else {
        return MakeError(
            E_ARGUMENT,
            "Expected a serialized copy write or zero");
    }

    if (!count) {
        return MakeError(E_ARGUMENT, "Cell copy requires at least one block");
    }
    return TBlockRange64::WithLength(record.GetStartIndex(), count);
}

template <typename TMethod>
void StoreThrottlerDelay(
    typename TMethod::TResponse& response,
    TDuration delay,
    TDuration shapingDelay)
{
    if constexpr (RequiresThrottling<TMethod>) {
        response.Record.MutableHeaders()->MutableThrottler()->SetDelay(
            delay.MicroSeconds());
        response.Record.MutableHeaders()->MutableThrottler()->SetShapingDelay(
            shapingDelay.MicroSeconds());
    }
}

////////////////////////////////////////////////////////////////////////////////

template <typename TMethod>
void RejectVolumeRequest(
    const TActorContext& ctx,
    NActors::TActorId caller,
    ui64 callerCookie,
    TCallContext& callContext,
    NProto::TError error)
{
    auto response =
        std::make_unique<typename TMethod::TResponse>(std::move(error));

    StoreThrottlerDelay<TMethod>(
        *response,
        callContext.Time(EProcessingStage::Postponed),
        callContext.Time(EProcessingStage::Shaping));

    NCloud::Send(ctx, caller, std::move(response), callerCookie);
}

////////////////////////////////////////////////////////////////////////////////

void CopySgListIntoRequestBuffers(
    TEvService::TEvWriteBlocksLocalRequest& request)
{
    auto& record = request.Record;
    STORAGE_VERIFY_C(
        record.GetBlocks().BuffersSize() == 0,
        TWellKnownEntityTypes::DISK,
        record.GetDiskId(),
        TStringBuilder() << "Buffers: " << record.GetBlocks().BuffersSize());

    record.TakeDataOwnership();
}

template <typename T>
void CopySgListIntoRequestBuffers(T& t)
{
    Y_UNUSED(t);
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

template <typename TMethod>
void TVolumeActor::UpdateIngestTimeStats(
    const typename TMethod::TRequest::TPtr& ev,
    TInstant now)
{
    if constexpr (!IsReadOrWriteMethod<TMethod>) {
        return;
    }

    const auto* msg = ev->Get();
    // If the request was postponed, it has already been taken into account in
    // the ingest time stats.
    if (msg->CallContext->GetPostponeTs() != TInstant::Zero()) {
        return;
    }

    const auto& headers = msg->Record.GetHeaders();
    if (headers.GetRetryNumber() > 0) {
        return;
    }

    const auto ingestTime =
        now - TInstant::MicroSeconds(headers.GetTimestamp());

    if constexpr (IsReadMethod<TMethod>) {
        VolumeSelfCounters->IngestTimeRequestCounters.ReadBlocks.Increment(
            ingestTime.MicroSeconds());
    } else if constexpr (IsExactlyWriteMethod<TMethod>) {
        VolumeSelfCounters->IngestTimeRequestCounters.WriteBlocks.Increment(
            ingestTime.MicroSeconds());
    } else if constexpr (IsZeroMethod<TMethod>) {
        VolumeSelfCounters->IngestTimeRequestCounters.ZeroBlocks.Increment(
            ingestTime.MicroSeconds());
    }
}

////////////////////////////////////////////////////////////////////////////////

template <typename TMethod>
typename TMethod::TRequest::TPtr TVolumeActor::WrapRequest(
    const typename TMethod::TRequest::TPtr& ev,
    NActors::TActorId newRecipient,
    ui64 volumeRequestId,
    TBlockRange64 blockRange,
    ui64 traceTime,
    TThrottlingRequestInfo throttlingRequestInfo,
    bool forkTraces,
    bool isMultipartitionWriteOrZero)
{
    auto* msg = ev->Get();

    auto originalContext = msg->CallContext;
    if (forkTraces) {
        msg->CallContext =
            MakeIntrusive<TCallContext>(originalContext->RequestId);

        if (!originalContext->LWOrbit.Fork(msg->CallContext->LWOrbit)) {
            LWTRACK(
                ForkFailed,
                originalContext->LWOrbit,
                TMethod::Name,
                originalContext->RequestId);
        }
    }

    msg->Record.MutableHeaders()->SetVolumeRequestId(volumeRequestId);
    // We wrap the original message so that the response goes through
    // TVolumeActor
    auto selfId = SelfId();
    auto newEvent = typename TMethod::TRequest::TPtr(
        static_cast<typename TMethod::TRequest::THandle*>(new IEventHandle(
            newRecipient,
            selfId,
            ev->ReleaseBase().Release(),
            IEventHandle::FlagForwardOnNondelivery,   // flags
            volumeRequestId,                          // cookie
            &selfId                                   // forwardOnNondelivery
            )));

    // We save the original sender to reply to him when we receive a response
    // from the partition.
    VolumeRequests.emplace(
        volumeRequestId,
        TVolumeRequest(
            ev->Sender,
            ev->Cookie,
            std::move(originalContext),
            forkTraces ? msg->CallContext : nullptr,
            traceTime,
            GetCycleCount(),
            throttlingRequestInfo,
            &RejectVolumeRequest<TMethod>,
            isMultipartitionWriteOrZero));

    if (isMultipartitionWriteOrZero) {
        ++MultipartitionWriteAndZeroRequestsInProgress;
    }

    if constexpr (IsReadMethod<TMethod>) {
        RequestTimeTracker.OnRequestStarted(
            TRequestsTimeTracker::ERequestType::Read,
            volumeRequestId,
            blockRange,
            traceTime);
    } else if constexpr (IsExactlyWriteMethod<TMethod>) {
        RequestTimeTracker.OnRequestStarted(
            TRequestsTimeTracker::ERequestType::Write,
            volumeRequestId,
            blockRange,
            traceTime);
    } else if constexpr (IsZeroMethod<TMethod>) {
        RequestTimeTracker.OnRequestStarted(
            TRequestsTimeTracker::ERequestType::Zero,
            volumeRequestId,
            blockRange,
            traceTime);
    }  else if constexpr (IsDescribeBlocksMethod<TMethod>) {
        RequestTimeTracker.OnRequestStarted(
            TRequestsTimeTracker::ERequestType::Describe,
            volumeRequestId,
            blockRange,
            traceTime);
    }

    return newEvent;
}

template <typename TMethod>
void TVolumeActor::SendRequestToPartition(
    const TActorContext& ctx,
    const typename TMethod::TRequest::TPtr& ev,
    ui64 volumeRequestId,
    TBlockRange64 blockRange,
    ui64 traceTime,
    TThrottlingRequestInfo throttlingRequestInfo)
{
    STORAGE_VERIFY_C(
        State->IsDiskRegistryMediaKind() || State->GetPartitions(),
        TWellKnownEntityTypes::TABLET,
        TabletID(),
        "Empty partition list");

    NActors::TActorId partActorId;
    bool forkTraces = true;
    bool isMultipartitionWriteOrZero = false;
    if (State->IsDiskRegistryMediaKind()) {
        partActorId = State->GetDiskRegistryBasedPartitionActor();
    } else if (State->GetPartitions().size() == 1) {
        partActorId = State->GetPartitions()[0].GetTopActorId();
    } else if constexpr (IsDescribeBlobMethod<TMethod>) {
        const auto blobId =
            NKikimr::LogoBlobIDFromLogoBlobID(ev->Get()->Record.GetBlobId());
        if (auto* partition = State->GetPartition(blobId.TabletID())) {
            partActorId = partition->GetTopActorId();
        }
    } else {
        forkTraces = false;
        partActorId = State->GetMultiPartitionWrapperActor();
        const ui32 blocksPerStripe =
            State->GetMeta().GetVolumeConfig().GetBlocksPerStripe();
        isMultipartitionWriteOrZero =
            IsWriteMethod<TMethod> && (blockRange.Start / blocksPerStripe !=
                                       blockRange.End / blocksPerStripe);
    }

    STORAGE_VERIFY_C(
        partActorId,
        TWellKnownEntityTypes::TABLET,
        TabletID(),
        "Partition actorId not set");

    if (State->GetPartitions()) {
        LOG_TRACE(
            ctx,
            TBlockStoreComponents::VOLUME,
            "%s Sending %s request to partition: %s",
            LogTitle.GetWithTime().c_str(),
            TMethod::Name,
            ToString(partActorId).data());

        if constexpr (IsExactlyWriteMethod<TMethod>) {
            if (!isMultipartitionWriteOrZero) {
                CombineChecksumsInPlace(*ev->Get()->Record.MutableChecksums());
            }
        }
    }

    auto wrappedRequest = WrapRequest<TMethod>(
        ev,
        partActorId,
        volumeRequestId,
        blockRange,
        traceTime,
        throttlingRequestInfo,
        forkTraces,
        isMultipartitionWriteOrZero);

    if (SendRequestToPartitionWithUsedBlockTracking<TMethod>(
            ctx,
            wrappedRequest,
            partActorId,
            volumeRequestId))
    {
        // The request was sent to the partition with tracking of used blocks.
        return;
    }

    // Send request to the partition.
    ctx.Send(wrappedRequest.Release());
}

////////////////////////////////////////////////////////////////////////////////

template <typename TMethod>
void TVolumeActor::FillResponse(
    typename TMethod::TResponse& response,
    TCallContext& callContext,
    ui64 startTime)
{
    LWTRACK(
        ResponseSent_Volume,
        callContext.LWOrbit,
        TMethod::Name,
        callContext.RequestId);

    if (TraceSerializer->IsTraced(callContext.LWOrbit)) {
        TraceSerializer->BuildTraceInfo(
            *response.Record.MutableHeaders()->MutableTrace(),
            callContext.LWOrbit,
            startTime,
            GetCycleCount());
    }

    StoreThrottlerDelay<TMethod>(
        response,
        callContext.Time(EProcessingStage::Postponed),
        callContext.Time(EProcessingStage::Shaping));
}

////////////////////////////////////////////////////////////////////////////////

template <typename TMethod>
NProto::TError TVolumeActor::ProcessAndValidateReadFromCheckpoint(
    typename TMethod::TRequest::ProtoRecordType& record) const
{
    if (!State->IsDiskRegistryMediaKind()) {
        return {};
    }

    const auto& checkpointId = record.GetCheckpointId();
    if (!checkpointId) {
        return {};
    }

    const auto& checkpointStore = State->GetCheckpointStore();
    const auto checkpointInfo = checkpointStore.GetCheckpoint(checkpointId);

    auto makeError = [](TString message)
    {
        ui32 flags = 0;
        SetProtoFlag(flags, NProto::EF_SILENT);
        return MakeError(E_NOT_FOUND, std::move(message), flags);
    };

    if (!checkpointInfo) {
        return makeError(
            TStringBuilder()
            << "Checkpoint id=" << checkpointId.Quote() << " not found");
    }

    // For light checkpoints read from the disk itself.
    if (checkpointInfo->Type == ECheckpointType::Light) {
        record.ClearCheckpointId();
        return {};
    }

    switch (checkpointInfo->Data) {
        case ECheckpointData::DataDeleted: {
            // Return error when reading from deleted checkpoint.
            return makeError(
                TStringBuilder() << "Data for checkpoint id="
                                 << checkpointId.Quote() << " deleted");
        } break;
        case ECheckpointData::DataPresent: {
            if (checkpointInfo->ShadowDiskId.empty()) {
                // For write blocking checkpoint clear the checkpoint ID to
                // read data from the disk itself.
                record.ClearCheckpointId();
                return {};
            }
        } break;
    }

    if (checkpointStore.IsCheckpointBeingDeleted(checkpointId)) {
        return MakeError(
            E_REJECTED,
            TStringBuilder() << "Checkpoint " << checkpointId.Quote()
                             << " is being deleted");
    }

    if (checkpointInfo->ShadowDiskState == EShadowDiskState::Error) {
        const auto& request =
            checkpointStore.GetRequestById(checkpointInfo->RequestId);
        return MakeError(
            E_IO,
            TStringBuilder() << "Can't read from checkpoint "
                             << checkpointId.Quote()
                             << " because the shadow disk is broken. "
                             << request.CheckpointError);
    }

    // Will read checkpoint data from shadow disk.
    return {};
}

////////////////////////////////////////////////////////////////////////////////

template <typename TMethod>
void TVolumeActor::ForwardResponse(
    const NActors::TActorContext& ctx,
    const typename TMethod::TResponse::TPtr& ev)
{
    const ui64 volumeRequestId = ev->Cookie;

    auto response = std::unique_ptr<typename TMethod::TResponse>(
        static_cast<typename TMethod::TResponse*>(ev->ReleaseBase().Release()));

    ReplyToOriginalRequest<TMethod>(
        ctx,
        ev->Sender,
        ev->Flags,
        volumeRequestId,
        std::move(response));
}

void TVolumeActor::HandleWriteOrZeroCompleted(
    const TEvVolumePrivate::TEvWriteOrZeroCompleted::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);
    Y_UNUSED(ctx);
}

template <typename TMethod>
bool TVolumeActor::ReplyToOriginalRequest(
    const NActors::TActorContext& ctx,
    NActors::TActorId sender,
    IEventHandle::TEventFlags flags,
    ui64 volumeRequestId,
    std::unique_ptr<typename TMethod::TResponse> response)
{
    const bool success = !HasError(response->Record.GetError());
    if constexpr (IsWriteMethod<TMethod>) {
        ReplyToDuplicateRequests(
            ctx,
            volumeRequestId,
            response->Record.GetError().GetCode());
    }

    auto it = VolumeRequests.find(volumeRequestId);
    if (it == VolumeRequests.end()) {
        return false;
    }

    const TVolumeRequest& volumeRequest = it->second;

    if (volumeRequest.ForkedContext) {
        volumeRequest.CallContext->LWOrbit.Join(
            volumeRequest.ForkedContext->LWOrbit);
    }

    TDuration shapingDelay;
    if (success && volumeRequest.ThrottlingRequestInfo.ByteCount > 0) {
        const ui64 now = GetCycleCount();
        const TDuration executionTime =
            CyclesToDurationSafe(now - volumeRequest.ExecutionStartTime);
        shapingDelay = State->AccessShapingThrottler().SuggestDelay(
            ctx.Now(),
            volumeRequest.ThrottlingRequestInfo.ByteCount,
            static_cast<EVolumeThrottlingOpType>(
                volumeRequest.ThrottlingRequestInfo.OpType),
            executionTime);

        volumeRequest.CallContext->AddTime(
            EProcessingStage::Shaping,
            shapingDelay);
    }

    FillResponse<TMethod>(
        *response,
        *volumeRequest.CallContext,
        volumeRequest.ReceiveTime);

    // forward response to the caller
    auto event = std::make_unique<IEventHandle>(
        volumeRequest.Caller,
        sender,
        response.release(),
        flags,
        volumeRequest.CallerCookie);
    if (shapingDelay.GetValue() > 0) {
        ctx.Schedule(shapingDelay, std::move(event), /*cookie=*/nullptr);
    } else {
        ctx.Send(std::move(event));
    }

    if (volumeRequest.IsMultipartitionWriteOrZero) {
        Y_DEBUG_ABORT_UNLESS(MultipartitionWriteAndZeroRequestsInProgress > 0);
        --MultipartitionWriteAndZeroRequestsInProgress;
        ProcessCheckpointRequests(ctx);
    }

    VolumeRequests.erase(it);
    const auto firstSuccess = RequestTimeTracker.OnRequestFinished(
        volumeRequestId,
        success,
        GetCycleCount());

    if (firstSuccess) {
        LOG_INFO(
            ctx,
            TBlockStoreComponents::VOLUME,
            "%s The first successful %s request was started at %s finished at "
            "%s. The very first request was started at %s. Failed requests: "
            "%lu",
            LogTitle.GetWithTime().c_str(),
            ToString(firstSuccess->RequestType).c_str(),
            FormatDuration(firstSuccess->SuccessfulRequestStartTime).c_str(),
            FormatDuration(firstSuccess->SuccessfulRequestFinishTime).c_str(),
            FormatDuration(firstSuccess->FirstRequestStartTime).c_str(),
            firstSuccess->FailCount);
    }

    return true;
}

void TVolumeActor::ReplyToDuplicateRequests(
    const TActorContext& ctx,
    ui64 volumeRequestId,
    ui32 resultCode)
{
    WriteAndZeroRequestsInFlight.RemoveRequest(volumeRequestId);

    auto it = DuplicateWriteAndZeroRequests.find(volumeRequestId);
    if (it == DuplicateWriteAndZeroRequests.end()) {
        return;
    }

    NProto::TError error;
    error.SetCode(resultCode);
    if (HasError(error)) {
        error.SetMessage(TStringBuilder()
            << "Duplicate request intersects with a failed inflight write or"
            << " zero request");
    }

    for (auto& duplicateRequest: it->second) {
        NActors::IEventBasePtr response;
        switch (duplicateRequest.EventType) {
            case TEvService::EvWriteBlocksRequest: {
                auto response = std::make_unique<TEvService::TEvWriteBlocksResponse>(error);
                FillResponse<TEvService::TWriteBlocksMethod>(
                    *response,
                    *duplicateRequest.CallContext,
                    duplicateRequest.ReceiveTime);

                NCloud::Reply(ctx, *duplicateRequest.Event, std::move(response));
                break;
            }

            case TEvService::EvWriteBlocksLocalRequest: {
                auto response = std::make_unique<TEvService::TEvWriteBlocksLocalResponse>(error);
                FillResponse<TEvService::TWriteBlocksLocalMethod>(
                    *response,
                    *duplicateRequest.CallContext,
                    duplicateRequest.ReceiveTime);
                NCloud::Reply(ctx, *duplicateRequest.Event, std::move(response));
                break;
            }

            case TEvService::EvZeroBlocksRequest: {
                auto response = std::make_unique<TEvService::TEvZeroBlocksResponse>(error);
                FillResponse<TEvService::TZeroBlocksMethod>(
                    *response,
                    *duplicateRequest.CallContext,
                    duplicateRequest.ReceiveTime);
                NCloud::Reply(ctx, *duplicateRequest.Event, std::move(response));
                break;
            }

            default: {
                STORAGE_VERIFY_C(
                    0,
                    TWellKnownEntityTypes::TABLET,
                    TabletID(),
                    TStringBuilder() << "unexpected duplicate event type: "
                        << static_cast<ui32>(duplicateRequest.EventType));
            }
        }
    }

    DuplicateRequestCount -= it->second.size();
    DuplicateWriteAndZeroRequests.erase(it);
}

////////////////////////////////////////////////////////////////////////////////

template <typename TMethod>
void TVolumeActor::ForwardRequest(
    const TActorContext& ctx,
    const typename TMethod::TRequest::TPtr& ev)
{
    // PartitionRequests undelivery handing
    if (ev->Sender == SelfId()) {
        const ui64 volumeRequestId = ev->Cookie;
        auto response = std::make_unique<typename TMethod::TResponse>(MakeError(
            E_REJECTED,
            TStringBuilder()
                << "Volume  " << State->GetDiskId().Quote() << " not ready. "
                << TMethod::Name << " is undelivered to partition"));

        if (ReplyToOriginalRequest<TMethod>(
                ctx,
                SelfId(),
                0,   // flags
                volumeRequestId,
                std::move(response)))
        {
            return;
        }
    }

    auto* msg = ev->Get();
    ui64 now = GetCycleCount();

    auto replyError = [&](NProto::TError error)
    {
        auto response = std::make_unique<typename TMethod::TResponse>(
            std::move(error));

        FillResponse<TMethod>(*response, *msg->CallContext, now);

        NCloud::Reply(ctx, *ev, std::move(response));
    };

    // Fill block range.
    TBlockRange64 blockRange;
    if constexpr (
        IsReadOrWriteMethod<TMethod> || IsDescribeBlocksMethod<TMethod>)
    {
        if (msg->Record.GetHeaders().GetCopyLinkUUID()) {
            auto [range, error] = BuildCellCopyRange<TMethod>(*msg, *State);
            if (HasError(error)) {
                replyError(std::move(error));
                return;
            }
            blockRange = range;
        } else {
            blockRange = BuildRequestBlockRange(*msg, State->GetBlockSize());
        }
    }

    LOG_DEBUG(
        ctx,
        TBlockStoreComponents::VOLUME,
        "%s ForwardRequest %s %s",
        LogTitle.GetWithTime().c_str(),
        TMethod::Name,
        blockRange.Print().c_str());

    bool isTraced = false;

    if (IsForwardedEvent(*ev)) {
        if (TraceSerializer->IsTraced(msg->CallContext->LWOrbit)) {
            isTraced = true;
            now = msg->Record.GetHeaders().GetInternal().GetTraceTs();
        } else if (TraceSerializer->HandleTraceRequest(
            msg->Record.GetHeaders().GetInternal().GetTrace(),
            msg->CallContext->LWOrbit))
        {
            isTraced = true;
            msg->Record.MutableHeaders()->MutableInternal()->SetTraceTs(now);
        }
    }

    LWTRACK(
        RequestReceived_Volume,
        msg->CallContext->LWOrbit,
        TMethod::Name,
        msg->CallContext->RequestId);

    UpdateIngestTimeStats<TMethod>(ev, ctx.Now());

    if (!VolumeRequestIdGenerator->CanAdvance()) {
        replyError(MakeError(
            E_REJECTED,
            "VolumeRequestId overflow. Going to restart tablet."));
        NCloud::Send(ctx, SelfId(), std::make_unique<TEvents::TEvPoisonPill>());
        return;
    }
    const ui64 volumeRequestId = VolumeRequestIdGenerator->Advance();

    if (ShuttingDown) {
        replyError(MakeError(E_REJECTED, "Shutting down"));
        return;
    }

    if (IsReadOrWriteMethod<TMethod> && HasError(State->GetReadWriteError())) {
        replyError(State->GetReadWriteError());
        return;
    }

    if (State->IsDiskRegistryMediaKind()) {
        if (State->GetMeta().GetDevices().empty()) {
            replyError(MakeError(E_REJECTED, TStringBuilder()
                << "Storage not allocated for volume: "
                << State->GetDiskId().Quote()));
            return;
        }
    }

    if (State->GetPartitionsState() != TPartitionInfo::READY) {
        StartPartitionsIfNeeded(ctx);

        if (!State->Ready()) {
            if constexpr (RejectRequestIfNotReady<TMethod>) {
                replyError(MakeError(
                    E_REJECTED,
                    TStringBuilder() << "Volume " << State->GetDiskId().Quote()
                                     << " not ready by partition state"));
            } else {
                LOG_DEBUG(
                    ctx,
                    TBlockStoreComponents::VOLUME,
                    "%s %s request delayed until volume and partitions are "
                    "ready",
                    LogTitle.GetWithTime().c_str(),
                    TMethod::Name);

                auto requestInfo = CreateRequestInfo<TMethod>(
                    ev->Sender,
                    ev->Cookie,
                    ev->Get()->CallContext);

                PendingRequests.emplace_back(
                    NActors::IEventHandlePtr(ev.Release()),
                    requestInfo);
            }
            return;
        }
    }

    // Ready to execute checkpoint-related request.
    if constexpr (IsCheckpointMethod<TMethod>) {
        HandleCheckpointRequest<TMethod>(ctx, ev, isTraced, now);
        return;
    }

    const auto& clientId = GetClientId(*msg);
    auto& clients = State->AccessClients();

    /*
     *  Validation for reads and writes for the leader and follower
     */
    if constexpr (IsReadOrWriteMethod<TMethod>) {
        const bool isCopyingClient =
            clientId == CopyVolumeClientId || clientId == DMCopyVolumeClientId;

        auto makeMessage = [&](NLog::EPriority priority) -> TString
        {
            auto message = TStringBuilder()
                           << "The client " << clientId.Quote()
                           << " is not allowed to " << TMethod::Name
                           << blockRange.Print() << " to disk with state "
                           << ToString(State->GetLeadershipStatus()).Quote()
                           << (State->GetPrincipalDiskId()
                                   ? ". Reconnect to " +
                                         State->GetPrincipalDiskId().Quote()
                                   : "");
            LOG_LOG(
                ctx,
                priority,
                TBlockStoreComponents::VOLUME,
                "%s %s",
                LogTitle.GetWithTime().c_str(),
                message.c_str());
            return message;
        };

        if (isCopyingClient && !IsWriteMethod<TMethod>) {
            // The CopyVolumeClientId is allowed to perform only write
            // operations.
            replyError(MakeError(E_ARGUMENT, makeMessage(NLog::PRI_ERROR)));
            return;
        }

        switch (State->GetLeadershipStatus()) {
            case ELeadershipStatus::Principal: {
                if (isCopyingClient) {
                    // The CopyVolumeClientId is allowed to perform operations
                    // only on the disk with follower state.
                    replyError(
                        MakeError(E_REJECTED, makeMessage(NLog::PRI_INFO)));
                    return;
                }
                break;
            }
            case ELeadershipStatus::Follower: {
                if (!isCopyingClient) {
                    // Any operations on the follower disk are prohibited for
                    // an ordinary client. Reconnect to the principal disk.
                    replyError(MakeError(
                        E_BS_INVALID_SESSION,
                        makeMessage(NLog::PRI_INFO)));
                    return;
                }
                break;
            }
            case ELeadershipStatus::LeadershipTransferring: {
                if (isCopyingClient) {
                    // The CopyVolumeClientId is allowed to perform operations
                    // only on the disk with follower state.
                    replyError(MakeError(
                        E_PRECONDITION_FAILED,
                        makeMessage(NLog::PRI_ERROR)));
                    return;
                }

                // All operations are prohibited when leadership is being
                // transferred.
                replyError(MakeError(E_REJECTED, makeMessage(NLog::PRI_DEBUG)));
                return;
            }
            case ELeadershipStatus::LeadershipTransferred: {
                if (isCopyingClient) {
                    // The CopyVolumeClientId is allowed to perform operations
                    // only on the disk with follower state.
                    replyError(MakeError(
                        E_PRECONDITION_FAILED,
                        makeMessage(NLog::PRI_ERROR)));
                    return;
                }

                // It's time to switch the client to a new leader.
                ui32 flags = 0;
                SetProtoFlag(flags, NProto::EF_OUTDATED_VOLUME);
                replyError(MakeError(
                    E_BS_INVALID_SESSION,
                    makeMessage(NLog::PRI_INFO),
                    flags));
                return;
            }
        }
    }

    auto clientsIt = clients.end();
    bool throttlingDisabled = false;
    bool forceWrite = false;
    bool predefinedClient = false;
    if constexpr (RequiresMount<TMethod>) {
        clientsIt = clients.find(clientId);
        if (clientsIt == clients.end()) {
            if (clientId == CopyVolumeClientId) {
                if (!clients.empty()) {
                    replyError(MakeError(
                        E_BS_INVALID_SESSION,
                        TStringBuilder()
                            << "Invalid session. Can't use " << clientId.Quote()
                            << " when other clients exists for "
                            << TMethod::Name << blockRange.Print()));
                    return;
                }
                predefinedClient = true;
                throttlingDisabled = true;
                VolumeSelfCounters->Cumulative.ThrottlerSkippedRequests
                    .Increment(1);
            } else {
                replyError(MakeError(
                    E_BS_INVALID_SESSION,
                    TStringBuilder() << "Invalid session (" << clientId.Quote()
                                     << " not found)"));
                return;
            }
        } else {
            const auto& clientInfo = clientsIt->second;

            throttlingDisabled = HasProtoFlag(
                clientInfo.GetVolumeClientInfo().GetMountFlags(),
                NProto::MF_THROTTLING_DISABLED);

            if (RequiresThrottling<TMethod> && throttlingDisabled) {
                VolumeSelfCounters->Cumulative.ThrottlerSkippedRequests
                    .Increment(1);
            }

            forceWrite = HasProtoFlag(
                clientInfo.GetVolumeClientInfo().GetMountFlags(),
                NProto::MF_FORCE_WRITE);
        }
    }

    if (RequiresReadWriteAccess<TMethod>
            && State->GetRejectWrite()
            && !forceWrite)
    {
        replyError(MakeError(E_REJECTED, "Writes blocked"));
        return;
    }

    TThrottlingRequestInfo throttlingRequestInfo;
    {
        auto error = Throttle<TMethod>(
            ctx,
            ev,
            throttlingDisabled,
            &throttlingRequestInfo);
        if (HasError(error)) {
            replyError(std::move(error));
            return;
        } else if (!ev) {
            // request postponed
            return;
        }
    }

    /*
     *  Mount-related validation.
     */
    if constexpr (RequiresMount<TMethod>) {
        Y_ABORT_UNLESS(clientsIt != clients.end() || predefinedClient);

        if (clientsIt != clients.end()) {
            auto& clientInfo = clientsIt->second;
            NProto::TError error;

            if (IsForwardedEvent(*ev)) {
                error = clientInfo.CheckPipeRequest(
                    ev->Recipient,
                    RequiresReadWriteAccess<TMethod>,
                    TMethod::Name,
                    State->GetDiskId());
            } else {
                error = clientInfo.CheckLocalRequest(
                    ev->Sender.NodeId(),
                    RequiresReadWriteAccess<TMethod>,
                    TMethod::Name,
                    State->GetDiskId());
            }
            if (FAILED(error.GetCode())) {
                replyError(std::move(error));
                return;
            }
        }

        if (RequiresReadWriteAccess<TMethod> && !CanExecuteWriteRequest()) {
            replyError(MakeError(
                E_REJECTED,
                TStringBuilder() // NBS-4447. Do not change message.
                    << "Checkpoint reject request. " << TMethod::Name << " is not allowed "
                    << (State->IsDiskRegistryMediaKind()
                            ? "if a checkpoint exists"
                            : "during checkpoint creation")));
            return;
        }
    }

    /*
     *  Read from checkpoint processing and validation.
     */
    if constexpr (IsReadMethod<TMethod>) {
        if (auto error =
                ProcessAndValidateReadFromCheckpoint<TMethod>(msg->Record);
            HasError(error))
        {
            replyError(std::move(error));
            return;
        }
    }

    /*
     *  Validation of the request blocks range
     */
    if constexpr (IsReadOrWriteMethod<TMethod>) {
        if (!CheckReadWriteBlockRange(blockRange)) {
            replyError(MakeError(
                E_ARGUMENT,
                TStringBuilder()
                    << "invalid block range " << DescribeRange(blockRange)));
            return;
        }
    }

    /*
     *  It is important to validate the request before splitting it between
     *  partitions
     */
    if constexpr (IsCheckRangeMethod<TMethod>) {
        if (auto error = ValidateBlocksCount(
                msg->Record.GetBlocksCount(),
                Config->GetBytesPerStripe(),
                State->GetBlockSize(),
                Config->GetCheckRangeMaxRangeSize());
            HasError(error))
        {
            replyError(std::move(error));
            return;
        }
    }

    /*
     *  Support for copying request data from the user-supplied buffer to some
     *  buffers which we own to protect the layer below Volume from bugged
     *  guests which modify buffer contents before receiving write response.
     *
     *  Impacts performance (due to extra copying) and is thus not switched on
     *  by default.
     *
     *  See https://github.com/ydb-platform/nbs/issues/2421
     */
    if constexpr (IsExactlyWriteMethod<TMethod>) {
        if (State->GetUseIntermediateWriteBuffer()) {
            CopySgListIntoRequestBuffers(*msg);
        }
    }

    /*
     *  Processing overlapping writes. Overlapping writes should not be sent
     *  to the underlying (storage) layer.
     */
    if constexpr (IsWriteMethod<TMethod>) {
        const auto policy = Config->GetOverlappingRequestsPolicy();

        if (policy != NProto::EOverlappingRequestsPolicy::ORP_DISABLE) {
            auto addResult = WriteAndZeroRequestsInFlight.TryAddRequest(
                volumeRequestId,
                blockRange);

            if (!addResult.Added) {
                if (policy == NProto::EOverlappingRequestsPolicy::
                                  ORP_ENABLE_WITH_CRIT_EVENT)
                {
                    ReportOverlappingRequestsDetected(
                        State->GetDiskId(),
                        State->GetMeta().GetVolumeConfig().GetCloudId(),
                        State->GetMeta().GetVolumeConfig().GetFolderId(),
                        {{"Inflight", *addResult.InflightRange},
                         {"New", blockRange}});
                }

                if (addResult.DuplicateRequestId ==
                    TRequestsInFlight::InvalidRequestId)
                {
                    replyError(MakeError(
                        E_REJECTED,
                        TStringBuilder()
                            << "Request " << TMethod::Name
                            << " intersects with inflight write or zero request"
                            << " (block range: " << DescribeRange(blockRange)
                            << ")"));
                    return;
                }

                LWTRACK(
                    DuplicatedRequestReceived_Volume,
                    msg->CallContext->LWOrbit,
                    TMethod::Name,
                    msg->CallContext->RequestId,
                    addResult.DuplicateRequestId);

                DuplicateWriteAndZeroRequests[addResult.DuplicateRequestId]
                    .push_back(
                        {ev->Get()->CallContext,
                         static_cast<TEvService::EEvents>(
                             TMethod::TRequest::EventType),
                         NActors::IEventHandlePtr(ev.Release()),
                         now});
                ++DuplicateRequestCount;

                LOG_DEBUG(
                    ctx,
                    TBlockStoreComponents::VOLUME,
                    "%s DuplicateRequestCount=%lu",
                    LogTitle.GetWithTime().c_str(),
                    DuplicateRequestCount);

                return;
            }
        }
    }

    // Now we are ready to send the request to the underlying layer for
    // processing. We need to save information about all sent requests in
    // VolumeRequests to respond with E_REJECTED if the partition is stopped.
    // When the underlying layer responds, we should remove the request from
    // VolumeRequests.
    // To do this, all requests before sending to the underlying actor are
    // prepared by the WrapRequest<TMethod>() method, which replaces the sender
    // and receiver.

    SendRequestToPartition<TMethod>(
        ctx,
        ev,
        volumeRequestId,
        blockRange,
        now,
        throttlingRequestInfo);
}


void TVolumeActor::HandleDescribeBlob(
    const TEvVolume::TEvDescribeBlobRequest::TPtr& ev,
    const TActorContext& ctx)
{
    BLOCKSTORE_VOLUME_COUNTER(DescribeBlob);

    auto* msg = ev->Get();

    auto replyError = [&](NProto::TError error) {
        auto response = std::make_unique<TEvVolume::TEvDescribeBlobResponse>(
            std::move(error));
        NCloud::Reply(ctx, *ev, std::move(response));
    };

    if (State->IsDiskRegistryMediaKind()) {
        replyError(MakeError(
            E_NOT_IMPLEMENTED,
            "DescribeBlob is not implemented for DiskRegistry disks"));
        return;
    }

    const auto blobId =
        NKikimr::LogoBlobIDFromLogoBlobID(msg->Record.GetBlobId());
    if (!blobId) {
        replyError(
            MakeError(E_ARGUMENT, "invalid blob id in DescribeBlob request"));
        return;
    }

    if (State->GetPartitions().size() > 1 &&
        !State->GetPartition(blobId.TabletID()))
    {
        replyError(MakeError(
            E_ARGUMENT,
            TStringBuilder()
                << "unknown partition tablet for blob id: "
                << blobId.ToString()));
        return;
    }

    ForwardRequest<TEvVolume::TDescribeBlobMethod>(ctx, ev);
}

void TVolumeActor::HandleDescribeBlobResponse(
    const TEvVolume::TEvDescribeBlobResponse::TPtr& ev,
    const TActorContext& ctx)
{
    ForwardResponse<TEvVolume::TDescribeBlobMethod>(ctx, ev);
}

#define BLOCKSTORE_FORWARD_REQUEST(name, ns)                                   \
    void TVolumeActor::Handle##name(                                           \
        const ns::TEv##name##Request::TPtr& ev,                                \
        const TActorContext& ctx)                                              \
    {                                                                          \
        BLOCKSTORE_VOLUME_COUNTER(name);                                       \
        ForwardRequest<ns::T##name##Method>(ctx, ev);                          \
    }                                                                          \
                                                                               \
    void TVolumeActor::Handle##name##Response(                                 \
        const ns::TEv##name##Response::TPtr& ev,                               \
        const NActors::TActorContext& ctx)                                     \
    {                                                                          \
        ForwardResponse<ns::T##name##Method>(ctx, ev);                         \
    }                                                                          \
// BLOCKSTORE_FORWARD_REQUEST

BLOCKSTORE_FORWARD_REQUEST(ReadBlocks,               TEvService)
BLOCKSTORE_FORWARD_REQUEST(WriteBlocks,              TEvService)
BLOCKSTORE_FORWARD_REQUEST(ZeroBlocks,               TEvService)
BLOCKSTORE_FORWARD_REQUEST(CreateCheckpoint,         TEvService)
BLOCKSTORE_FORWARD_REQUEST(DeleteCheckpoint,         TEvService)
BLOCKSTORE_FORWARD_REQUEST(GetChangedBlocks,         TEvService)
BLOCKSTORE_FORWARD_REQUEST(GetCheckpointStatus,      TEvService)
BLOCKSTORE_FORWARD_REQUEST(ReadBlocksLocal,          TEvService)
BLOCKSTORE_FORWARD_REQUEST(WriteBlocksLocal,         TEvService)

BLOCKSTORE_FORWARD_REQUEST(DescribeBlocks,           TEvVolume)
BLOCKSTORE_FORWARD_REQUEST(GetUsedBlocks,            TEvVolume)
BLOCKSTORE_FORWARD_REQUEST(GetPartitionInfo,         TEvVolume)
BLOCKSTORE_FORWARD_REQUEST(CompactRange,             TEvVolume)
BLOCKSTORE_FORWARD_REQUEST(GetCompactionStatus,      TEvVolume)
BLOCKSTORE_FORWARD_REQUEST(DeleteCheckpointData,     TEvVolume)
BLOCKSTORE_FORWARD_REQUEST(RebuildMetadata,          TEvVolume)
BLOCKSTORE_FORWARD_REQUEST(GetRebuildMetadataStatus, TEvVolume)
BLOCKSTORE_FORWARD_REQUEST(ScanDisk,                 TEvVolume)
BLOCKSTORE_FORWARD_REQUEST(GetScanDiskStatus,        TEvVolume)
BLOCKSTORE_FORWARD_REQUEST(CheckRange,               TEvVolume)


#undef BLOCKSTORE_FORWARD_REQUEST

}   // namespace NCloud::NBlockStore::NStorage
