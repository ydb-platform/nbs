#include "part_actor.h"

#include <cloud/blockstore/libs/service/context.h>
#include <cloud/blockstore/libs/storage/core/config.h>
#include <cloud/blockstore/libs/storage/core/probes.h>

#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>

#include <util/datetime/base.h>
#include <util/generic/algorithm.h>
#include <util/generic/guid.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/generic/xrange.h>
#include <util/stream/str.h>

namespace NCloud::NBlockStore::NStorage::NPartition {

using namespace NActors;

using namespace NKikimr;

LWTRACE_USING(BLOCKSTORE_STORAGE_PROVIDER);

namespace {

////////////////////////////////////////////////////////////////////////////////

class TForcedCompactionActor final
    : public TActorBootstrapped<TForcedCompactionActor>
{
private:
    const TActorId Tablet;
    const TVector<ui32> RangesToCompact;
    const TDuration RetryTimeout;
    const ui32 RangeCountPerRun;

    size_t CurrentRangeIndex = 0;

public:
    TForcedCompactionActor(
        const TActorId& tablet,
        TVector<ui32> rangesToCompact,
        TDuration retryTimeout,
        ui32 rangeCountPerRun);

    void Bootstrap(const TActorContext& ctx);

private:
    void SendCompactionRequest(const TActorContext& ctx);

    void ReplyAndDie(const TActorContext& ctx, const NProto::TError& error);

private:
    STFUNC(StateWork);

    void HandleWakeup(
        const TEvents::TEvWakeup::TPtr& ev,
        const TActorContext& ctx);

    void HandleCompactionResponse(
        const TEvPartitionPrivate::TEvCompactionResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandlePoisonPill(
        const TEvents::TEvPoisonPill::TPtr& ev,
        const TActorContext& ctx);
};

////////////////////////////////////////////////////////////////////////////////

TForcedCompactionActor::TForcedCompactionActor(
        const TActorId& tablet,
        TVector<ui32> rangesToCompact,
        TDuration retryTimeout,
        ui32 rangeCountPerRun)
    : Tablet(tablet)
    , RangesToCompact(std::move(rangesToCompact))
    , RetryTimeout(retryTimeout)
    , RangeCountPerRun(rangeCountPerRun)
{}

void TForcedCompactionActor::Bootstrap(const TActorContext& ctx)
{
    SendCompactionRequest(ctx);
    Become(&TThis::StateWork);
}

void TForcedCompactionActor::SendCompactionRequest(const TActorContext& ctx)
{
    TVector<ui32> ranges(Reserve(RangeCountPerRun));
    ranges.assign(
        RangesToCompact.begin() + CurrentRangeIndex,
        RangesToCompact.begin() +
            Min(CurrentRangeIndex + RangeCountPerRun, RangesToCompact.size()));

    auto request = std::make_unique<TEvPartitionPrivate::TEvCompactionRequest>(
        MakeIntrusive<TCallContext>(),
        std::move(ranges),
        TCompactionOptions().
            set(ToBit(ECompactionOption::Forced)).
            set(ToBit(ECompactionOption::Full)));

    // Only the preceding batches have been acknowledged, even on a retry.
    request->ForcedCompactionProgress = CurrentRangeIndex;
    NCloud::Send(ctx, Tablet, std::move(request));
}

void TForcedCompactionActor::ReplyAndDie(
    const TActorContext& ctx,
    const NProto::TError& error)
{
    auto response =
        std::make_unique<TEvPartitionPrivate::TEvForcedCompactionCompleted>(
            error,
            CurrentRangeIndex);
    NCloud::Send(ctx, Tablet, std::move(response));
    Die(ctx);
}

////////////////////////////////////////////////////////////////////////////////

STFUNC(TForcedCompactionActor::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);
        HFunc(TEvents::TEvWakeup, HandleWakeup);

        HFunc(TEvPartitionPrivate::TEvCompactionResponse, HandleCompactionResponse);

        default:
            HandleUnexpectedEvent(
                ev,
                TBlockStoreComponents::PARTITION_WORKER,
                __PRETTY_FUNCTION__);
            break;
    }
}

void TForcedCompactionActor::HandleWakeup(
    const TEvents::TEvWakeup::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);

    SendCompactionRequest(ctx);
}

void TForcedCompactionActor::HandleCompactionResponse(
    const TEvPartitionPrivate::TEvCompactionResponse::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();

    ui32 errorCode = msg->GetStatus();
    if (FAILED(errorCode)) {
        if (errorCode == E_TRY_AGAIN) {
            ctx.Schedule(RetryTimeout, new TEvents::TEvWakeup());
            return;
        }
        ReplyAndDie(ctx, msg->GetError());
        return;
    }

    CurrentRangeIndex =
        Min(CurrentRangeIndex + RangeCountPerRun, RangesToCompact.size());
    if (CurrentRangeIndex < RangesToCompact.size()) {
        SendCompactionRequest(ctx);
    } else {
        ReplyAndDie(ctx, {});
    }
}

void TForcedCompactionActor::HandlePoisonPill(
    const TEvents::TEvPoisonPill::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);

    auto error = MakeError(E_REJECTED, "tablet is shutting down");

    ReplyAndDie(ctx, error);
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void TPartitionActor::HandleGetCompactionStatus(
    const TEvVolume::TEvGetCompactionStatusRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto response =
        std::make_unique<TEvVolume::TEvGetCompactionStatusResponse>();
    auto& record = response->Record;
    const auto& operationId = ev->Get()->Record.GetOperationId();
    const auto& running = State->GetForcedCompactionState();

    if (running.IsRunning && operationId == running.OperationId) {
        record.SetProgress(running.Progress);
        record.SetTotal(running.RangesCount);
    } else if (
        const auto* completed =
            FindForcedCompactionResult(operationId, ctx.Now()))
    {
        record.SetProgress(completed->Progress);
        record.SetTotal(completed->Total);
        if (HasError(completed->Error)) {
            *record.MutableCompactionError() = completed->Error;
        } else {
            record.SetIsCompleted(true);
        }
    } else if (const auto* pending = FindPendingForcedCompaction(operationId)) {
        record.SetTotal(pending->RangesToCompact.size());
    } else {
        *record.MutableError() =
            MakeError(E_NOT_FOUND, "Compact operation not found");
    }

    NCloud::Send(ctx, ev->Sender, std::move(response), ev->Cookie);
}

void TPartitionActor::HandleForcedCompactionCompleted(
    const TEvPartitionPrivate::TEvForcedCompactionCompleted::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();
    const auto& state = State->GetForcedCompactionState();
    if (HasError(msg->GetError())) {
        LOG_ERROR_S(
            ctx,
            TBlockStoreComponents::PARTITION,
            LogTitle.GetWithTime() << " Forced compaction " << state.OperationId
                                   << " failed after " << msg->Progress
                                   << " of " << state.RangesCount << " ranges: "
                                   << FormatError(msg->GetError()));
    }

    CompletedForcedCompactionRequests.insert_or_assign(
        state.OperationId,
        TForcedCompactionResult{
            .Progress = msg->Progress,
            .Total = state.RangesCount,
            .Error = msg->GetError(),
            .CompleteTs = ctx.Now(),
        });
    State->ResetForcedCompaction();
    Actors.Erase(ev->Sender);
    EnqueueForcedCompaction(ctx);
}

TVector<ui32> TPartitionActor::GetRangesToCompact(
    ui64 startIndex,
    ui32 blocksCount) const
{
    const auto& map = State->GetCompactionMap();
    if (!startIndex && !blocksCount) {
        return map.GetNonEmptyRanges();
    }

    if (!blocksCount || startIndex >= State->GetBlocksCount()) {
        return {};
    }

    // Keep the exclusive end in 64 bits, including for the last range.
    return ::xrange<ui64>(
        map.GetRangeStart(startIndex),
        Min(startIndex + blocksCount, State->GetBlocksCount()),
        map.GetRangeSize());
}

void TPartitionActor::HandleCompactRange(
    const TEvVolume::TEvCompactRangeRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    auto requestInfo = CreateRequestInfo<TEvVolume::TCompactRangeMethod>(
        ev->Sender,
        ev->Cookie,
        msg->CallContext);

    auto replyError = [=] (
        const TActorContext& ctx,
        TRequestInfo& requestInfo,
        ui32 errorCode,
        TString errorReason)
    {
        auto response = std::make_unique<TEvVolume::TEvCompactRangeResponse>(
            MakeError(errorCode, std::move(errorReason)));
        NCloud::Reply(ctx, requestInfo, std::move(response));
    };

    auto rangesToCompact = GetRangesToCompact(
        msg->Record.GetStartIndex(),
        msg->Record.GetBlocksCount());
    if (!rangesToCompact) {
        if (msg->Record.GetStartIndex() || msg->Record.GetBlocksCount()) {
            replyError(
                ctx,
                *requestInfo,
                E_ARGUMENT,
                "Invalid compaction range");
            return;
        }
        replyError(ctx, *requestInfo, S_FALSE, "nothing to compact");
        return;
    }

    auto operationId = std::move(*msg->Record.MutableOperationId());
    if (!operationId) {
        operationId = CreateGuidAsString();
    }

    auto response = std::make_unique<TEvVolume::TEvCompactRangeResponse>();
    response->Record.SetOperationId(operationId);

    NCloud::Reply(ctx, *requestInfo, std::move(response));

    AddForcedCompaction(ctx, std::move(rangesToCompact), operationId);
    EnqueueForcedCompaction(ctx);
}

void TPartitionActor::AddForcedCompaction(
    const TActorContext& ctx,
    TVector<ui32> rangesToCompact,
    TString operationId)
{
    PendingForcedCompactionRequests.emplace_back(
        std::move(rangesToCompact),
        std::move(operationId));

    for (auto i = CompletedForcedCompactionRequests.begin();
        i != CompletedForcedCompactionRequests.end();)
    {
        auto prev = i++;
        if (prev->second.CompleteTs <
            ctx.Now() - ForcedCompactionHistoryDuration)
        {
            CompletedForcedCompactionRequests.erase(prev);
        }
    }
}

void TPartitionActor::EnqueueForcedCompaction(const TActorContext& ctx)
{
    if (!State || !State->IsLoadStateFinished()) {
        return;
    }

    if (CompactionMapLoadState) {
        return;
    }

    if (State->GetForcedCompactionState().IsRunning ||
        PendingForcedCompactionRequests.empty())
    {
        return;
    }

    auto& compactInfo = PendingForcedCompactionRequests.front();

    State->StartForcedCompaction(
        compactInfo.OperationId,
        compactInfo.RangesToCompact.size());

    const bool batchCompactionEnabledForCloud =
        Config->IsBatchCompactionFeatureEnabled(
            PartitionConfig.GetCloudId(),
            PartitionConfig.GetFolderId(),
            PartitionConfig.GetDiskId());
    const bool batchCompactionEnabled =
        Config->GetBatchCompactionEnabled() ||
        batchCompactionEnabledForCloud;

    auto actorId = NCloud::Register<TForcedCompactionActor>(
        ctx,
        SelfId(),
        std::move(compactInfo.RangesToCompact),
        Config->GetCompactionRetryTimeout(),
        batchCompactionEnabled
            ? Config->GetForcedCompactionRangeCountPerRun()
            : 1);

    PendingForcedCompactionRequests.pop_front();

    Actors.Insert(actorId);
}

const TPartitionActor::TForcedCompactionResult*
TPartitionActor::FindForcedCompactionResult(
    const TString& operationId,
    TInstant now)
{
    auto it = CompletedForcedCompactionRequests.find(operationId);
    if (it == CompletedForcedCompactionRequests.end()) {
        return nullptr;
    }

    if (it->second.CompleteTs < now - ForcedCompactionHistoryDuration) {
        CompletedForcedCompactionRequests.erase(it);
        return nullptr;
    }

    return &it->second;
}

const TPartitionActor::TForcedCompactionInfo*
TPartitionActor::FindPendingForcedCompaction(const TString& operationId) const
{
    for (const auto& r : PendingForcedCompactionRequests) {
        if (r.OperationId == operationId) {
            return &r;
        }
    }
    return nullptr;
}

}   // namespace NCloud::NBlockStore::NStorage::NPartition
