#include "multi_partition_wrapper_actor.h"

#include <cloud/blockstore/libs/diagnostics/critical_events.h>
#include <cloud/blockstore/libs/kikimr/components.h>
#include <cloud/blockstore/libs/storage/api/service.h>
#include <cloud/blockstore/libs/storage/core/compaction_options.h>

#include <cloud/storage/core/libs/actors/helpers.h>

#include <contrib/ydb/library/actors/core/log.h>

#include <util/generic/algorithm.h>
#include <util/generic/guid.h>

using namespace NActors;

namespace NCloud::NBlockStore::NStorage {

namespace {

////////////////////////////////////////////////////////////////////////////////

TBriefPartitionInfoList MakePartitions(
    const TString& diskId,
    ui32 blockSize,
    const TVector<NActors::TActorId>& partitionActors)
{
    TBriefPartitionInfoList partitions;
    for (const auto& partitionActor: partitionActors) {
        partitions.push_back(
            TBriefPartitionInfo{
                .ActorId = partitionActor,
                .BlockSize = blockSize,
                .DiskId = diskId});
    }
    return partitions;
}

}   // namespace

TMultiPartitionWrapperActor::TMultiPartitionWrapperActor(
    TChildLogTitle logTitle,
    ITraceSerializerPtr traceSerializer,
    const TString& diskId,
    const TString& cloudId,
    const TString& folderId,
    ui32 blockSize,
    ui32 blocksPerStripe,
    NProto::ERequestSplitterPolicy splitterPolicy,
    const TVector<NActors::TActorId>& partitionActors)
    : LogTitle(std::move(logTitle))
    , TraceSerializer(std::move(traceSerializer))
    , CloudId(cloudId)
    , FolderId(folderId)
    , BlockSize(blockSize)
    , BlocksPerStripe(blocksPerStripe)
    , SplitterPolicy(splitterPolicy)
    , Partitions(MakePartitions(diskId, blockSize, partitionActors))
{}

void TMultiPartitionWrapperActor::Bootstrap(const NActors::TActorContext& ctx)
{
    Become(&TThis::StateWork);

    LOG_INFO(
        ctx,
        TBlockStoreComponents::PARTITION,
        "%s MultiPartitionWrapper actor created",
        LogTitle.GetWithTime().c_str());
}

void TMultiPartitionWrapperActor::StateWork(
    TAutoPtr<::NActors::IEventHandle>& ev)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(NActors::TEvents::TEvPoisonPill, HandlePoisonPill);

        HFunc(
            TEvService::TEvReadBlocksRequest,
            HandleRequest<TEvService::TReadBlocksMethod>);
        HFunc(
            TEvService::TEvReadBlocksLocalRequest,
            HandleRequest<TEvService::TReadBlocksLocalMethod>);
        HFunc(
            TEvService::TEvWriteBlocksRequest,
            HandleRequest<TEvService::TWriteBlocksMethod>);
        HFunc(
            TEvService::TEvWriteBlocksLocalRequest,
            HandleRequest<TEvService::TWriteBlocksLocalMethod>);
        HFunc(
            TEvService::TEvZeroBlocksRequest,
            HandleRequest<TEvService::TZeroBlocksMethod>);
        HFunc(
            TEvVolume::TEvDescribeBlocksRequest,
            HandleRequest<TEvVolume::TDescribeBlocksMethod>);
        HFunc(
            TEvService::TEvGetChangedBlocksRequest,
            HandleRequest<TEvService::TGetChangedBlocksMethod>);
        HFunc(
            TEvVolume::TEvGetPartitionInfoRequest,
            HandleRequest<TEvVolume::TGetPartitionInfoMethod>);
        HFunc(
            TEvVolume::TEvCompactRangeRequest,
            HandleRequest<TEvVolume::TCompactRangeMethod>);
        HFunc(
            TEvVolume::TEvGetCompactionStatusRequest,
            HandleRequest<TEvVolume::TGetCompactionStatusMethod>);
        HFunc(
            TEvVolume::TEvRebuildMetadataRequest,
            HandleRequest<TEvVolume::TRebuildMetadataMethod>);
        HFunc(
            TEvVolume::TEvGetRebuildMetadataStatusRequest,
            HandleRequest<TEvVolume::TGetRebuildMetadataStatusMethod>);
        HFunc(
            TEvVolume::TEvScanDiskRequest,
            HandleRequest<TEvVolume::TScanDiskMethod>);
        HFunc(
            TEvVolume::TEvGetScanDiskStatusRequest,
            HandleRequest<TEvVolume::TGetScanDiskStatusMethod>);
        HFunc(
            TEvVolume::TEvGetUsedBlocksRequest,
            HandleRequest<TEvVolume::TGetUsedBlocksMethod>);
        HFunc(
            TEvVolume::TEvCheckRangeRequest,
            HandleRequest<TEvVolume::TCheckRangeMethod>);

        default:
            HandleUnexpectedEvent(
                ev,
                TBlockStoreComponents::VOLUME,
                __PRETTY_FUNCTION__);
            break;
    }
}

template <typename TMethod>
void TMultiPartitionWrapperActor::HandleRequest(
    const typename TMethod::TRequest::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    auto* msg = ev->Get();

    if constexpr (std::is_same_v<TMethod, TEvVolume::TCompactRangeMethod>) {
        if (!msg->Record.GetOperationId()) {
            msg->Record.SetOperationId(CreateGuidAsString());
        }
    }

    TVector<TPartitionRequest<TMethod>> partitionRequests;
    TBlockRange64 blockRange;

    const auto error = ToPartitionRequests<TMethod>(
        Partitions,
        BlockSize,
        BlocksPerStripe,
        ev,
        &partitionRequests,
        &blockRange);

    LOG_TRACE(
        ctx,
        TBlockStoreComponents::PARTITION,
        "%s HandleMultiPartitionRequest %s %s",
        LogTitle.GetWithTime().c_str(),
        TMethod::Name,
        blockRange.Print().c_str());

    if (HasError(error)) {
        auto response = std::make_unique<typename TMethod::TResponse>(error);
        NCloud::Reply(ctx, *ev, std::move(response));
        return;
    }

    // A status request has no block range. Keep the actual targets for partial
    // operations so E_NOT_FOUND from a participating tablet is never ignored.
    if constexpr (std::is_same_v<TMethod, TEvVolume::TCompactRangeMethod>) {
        const auto& operationId = msg->Record.GetOperationId();
        const auto cutoff = ctx.Now() - ForcedCompactionHistoryDuration;
        EraseNodesIf(
            PartialCompactions,
            [cutoff](const auto& entry)
            { return entry.second.LastAccess < cutoff; });
        if (partitionRequests.size() < Partitions.size()) {
            TPartialCompaction targets{
                .PartitionIds = {},
                .LastAccess = ctx.Now()};
            for (const auto& request: partitionRequests) {
                targets.PartitionIds.insert(request.PartitionId);
            }
            PartialCompactions.insert_or_assign(
                operationId,
                std::move(targets));
        } else {
            PartialCompactions.erase(operationId);
        }
    } else if constexpr (
        std::is_same_v<TMethod, TEvVolume::TGetCompactionStatusMethod>)
    {
        if (auto* targets =
                PartialCompactions.FindPtr(msg->Record.GetOperationId()))
        {
            targets->LastAccess = ctx.Now();
            EraseIf(
                partitionRequests,
                [targets](const auto& request) {
                    return !targets->PartitionIds.contains(request.PartitionId);
                });
        }
    }

    const bool isCrossPartitionRequest =
        partitionRequests.size() > 1 || IsDescribeBlocksMethod<TMethod>;

    const auto forwardToSinglePartition = [&]
    {
        auto newEvent = typename TMethod::TRequest::TPtr(
            static_cast<typename TMethod::TRequest::THandle*>(new IEventHandle(
                partitionRequests.front().ActorId,
                ev->Sender,   // The response is sent directly to the volume
                              // actor, bypassing the wrapper.
                partitionRequests.front().Event.release(),
                IEventHandle::FlagForwardOnNondelivery,   // flags
                ev->Cookie,                               // cookie
                &ev->Sender   // The non-delivery error of the request is also
                              // handled by the volume actor
                )));
        ctx.Send(newEvent.Release());
    };

    if constexpr (IsReadOrWriteMethod<TMethod>) {
        if (SplitterPolicy == NProto::ERequestSplitterPolicy::RSP_DISABLE) {
            forwardToSinglePartition();
            return;
        }

        if (SplitterPolicy ==
                NProto::ERequestSplitterPolicy::RSP_ENABLE_WITH_CRIT_EVENT &&
            isCrossPartitionRequest)
        {
            ReportCrossPartitionRequestDetected(
                Partitions.front().DiskId,
                CloudId,
                FolderId,
                {{"range", blockRange}});
        }
    }

    if (!isCrossPartitionRequest) {
        forwardToSinglePartition();
        return;
    }

    for (const auto& partitionRequest: partitionRequests) {
        LOG_TRACE(
            ctx,
            TBlockStoreComponents::VOLUME,
            "%s Forward %s request to partition: %u (%s)",
            LogTitle.GetWithTime().c_str(),
            TMethod::Name,
            partitionRequest.PartitionId,
            ToString(partitionRequest.ActorId).data());
    }

    const bool isTraced = TraceSerializer->IsTraced(msg->CallContext->LWOrbit);
    const ui64 traceTs =
        isTraced ? msg->Record.GetHeaders().GetInternal().GetTraceTs() : 0;

    NCloud::Register<TMultiPartitionRequestActor<TMethod>>(
        ctx,
        CreateRequestInfo(ev->Sender, ev->Cookie, ev->Get()->CallContext),
        blockRange,
        BlocksPerStripe,
        BlockSize,
        Partitions.size(),
        std::move(partitionRequests),
        TRequestTraceInfo(isTraced, traceTs, TraceSerializer));
}

void TMultiPartitionWrapperActor::HandlePoisonPill(
    const NActors::TEvents::TEvPoisonPill::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    NCloud::Reply(ctx, *ev, std::make_unique<TEvents::TEvPoisonTaken>());
    Die(ctx);
}

}   // namespace NCloud::NBlockStore::NStorage
