#include "part_actor.h"

#include <cloud/blockstore/libs/service/context.h>
#include <cloud/blockstore/libs/storage/core/config.h>
#include <cloud/blockstore/libs/storage/core/probes.h>
#include <cloud/blockstore/libs/storage/partition_common/actor_checkrange.h>

#include <contrib/ydb/core/base/blobstorage.h>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/map.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

namespace NCloud::NBlockStore::NStorage::NPartition {

using namespace NActors;

using namespace NKikimr;

LWTRACE_USING(BLOCKSTORE_STORAGE_PROVIDER);

namespace {

////////////////////////////////////////////////////////////////////////////////

using TCheckIntegrityResult = TEvBlobStorage::TEvCheckIntegrityResult;

struct TBlobToCheck
{
    TLogoBlobID BlobId;
    ui32 GroupId = 0;
};

struct TFailedBlob
{
    bool IsLost = false;
    NProto::TCheckRangeFailedBlob Report;
};

bool IsHealthy(const TCheckIntegrityResult& result)
{
    const bool placementOk =
        result.PlacementStatus == TCheckIntegrityResult::PS_OK ||
        result.PlacementStatus ==
            TCheckIntegrityResult::PS_REPLICATION_IN_PROGRESS;

    return result.Status == NKikimrProto::OK && placementOk &&
           result.DataStatus == TCheckIntegrityResult::DS_OK;
}

bool IsLost(const TCheckIntegrityResult& result)
{
    if (result.Status == NKikimrProto::NODATA) {
        return true;
    }
    return result.Status == NKikimrProto::OK &&
           (result.PlacementStatus == TCheckIntegrityResult::PS_BLOB_IS_LOST ||
            result.DataStatus == TCheckIntegrityResult::DS_ERROR);
}

NProto::TCheckRangeFailedBlob MakeIntegrityCheckFailure(
    const TBlobToCheck& blob,
    const TCheckIntegrityResult& result)
{
    NProto::TCheckRangeFailedBlob failedBlob;
    failedBlob.SetBlobId(blob.BlobId.ToString());
    failedBlob.SetBSGroupId(blob.GroupId);
    failedBlob.SetStage(NProto::CHECK_RANGE_STAGE_INTEGRITY_CHECK);
    failedBlob.SetStatus(NKikimrProto::EReplyStatus_Name(result.Status));
    // A proxy that rejects the check keeps the PS_OK and DS_OK defaults.
    if (result.Status == NKikimrProto::OK) {
        failedBlob.SetPlacementStatus(
            TCheckIntegrityResult::PlacementStatusToString(
                result.PlacementStatus));
        failedBlob.SetDataStatus(
            TCheckIntegrityResult::DataStatusToString(result.DataStatus));
    }
    failedBlob.SetErrorReason(result.ErrorReason);
    return failedBlob;
}

////////////////////////////////////////////////////////////////////////////////

class TPartitionCheckRangeActor final: public TCheckRangeActor
{
private:
    const TDuration BlobStorageAsyncRequestTimeout;

    TVector<TBlobToCheck> BlobsToCheck;
    ui32 BlockCountToCheck = 0;
    size_t PendingChecks = 0;
    TMap<size_t, TFailedBlob> FailedBlobs;

public:
    TPartitionCheckRangeActor(
        const TActorId& partition,
        NProto::TCheckRangeRequest request,
        TRequestInfoPtr requestInfo,
        ui64 blockSize,
        TChildLogTitle logTitle,
        TDuration blobStorageAsyncRequestTimeout);

protected:
    bool OnMessage(TAutoPtr<IEventHandle>& ev) override;
    void SendReadBlocksRequest(const TActorContext& ctx) override;
    void OnReadBlocksResponse(
        const NProto::TReadBlocksLocalResponse& readResponse,
        NProto::TCheckRangeResponse& response) override;

private:
    void SendDescribeBlocksRequest(const TActorContext& ctx);
    void SetIntegrityCheckedCounters(
        NProto::TCheckRangeResponse& response) const;
    void ReplyWithStillReferencedFailedBlobs(
        const TActorContext& ctx,
        const NProto::TDescribeBlocksResponse& describeResponse);

    void HandleDescribeBlocksResponse(
        const TEvVolume::TEvDescribeBlocksResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandleCheckIntegrityResult(
        const TEvBlobStorage::TEvCheckIntegrityResult::TPtr& ev,
        const TActorContext& ctx);
};

////////////////////////////////////////////////////////////////////////////////

TPartitionCheckRangeActor::TPartitionCheckRangeActor(
    const TActorId& partition,
    NProto::TCheckRangeRequest request,
    TRequestInfoPtr requestInfo,
    ui64 blockSize,
    TChildLogTitle logTitle,
    TDuration blobStorageAsyncRequestTimeout)
    : TCheckRangeActor(
          partition,
          std::move(request),
          std::move(requestInfo),
          blockSize,
          std::move(logTitle))
    , BlobStorageAsyncRequestTimeout(blobStorageAsyncRequestTimeout)
{}

bool TPartitionCheckRangeActor::OnMessage(TAutoPtr<IEventHandle>& ev)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(
            TEvVolume::TEvDescribeBlocksResponse,
            HandleDescribeBlocksResponse);
        HFunc(
            TEvBlobStorage::TEvCheckIntegrityResult,
            HandleCheckIntegrityResult);
        default:
            return false;
    }

    return true;
}

void TPartitionCheckRangeActor::SendReadBlocksRequest(const TActorContext& ctx)
{
    SendDescribeBlocksRequest(ctx);
}

void TPartitionCheckRangeActor::SendDescribeBlocksRequest(
    const TActorContext& ctx)
{
    auto request = std::make_unique<TEvVolume::TEvDescribeBlocksRequest>();
    request->Record.SetStartIndex(Request.GetStartIndex());
    request->Record.SetBlocksCount(Request.GetBlocksCount());
    request->Record.SetIndexOnly(true);
    request->Record.SetIgnoreBaseDisk(true);

    NCloud::Send(ctx, Partition, std::move(request));
}

void TPartitionCheckRangeActor::HandleDescribeBlocksResponse(
    const TEvVolume::TEvDescribeBlocksResponse::TPtr& ev,
    const TActorContext& ctx)
{
    const auto& record = ev->Get()->Record;

    if (HasError(record)) {
        LOG_ERROR_S(
            ctx,
            TBlockStoreComponents::PARTITION_WORKER,
            LogTitle.GetWithTime() << " describe blocks error has occurred: "
                                   << FormatError(record.GetError()));
        ReplyAndDie(ctx, record.GetError());
        return;
    }

    if (FailedBlobs) {
        ReplyWithStillReferencedFailedBlobs(ctx, record);
        return;
    }

    PendingChecks = record.BlobPiecesSize();
    if (!PendingChecks) {
        TCheckRangeActor::SendReadBlocksRequest(ctx);
        return;
    }

    BlobsToCheck.reserve(PendingChecks);
    for (size_t i = 0; i < PendingChecks; ++i) {
        const auto& blobPiece = record.GetBlobPieces(i);
        BlobsToCheck.push_back(
            {.BlobId = LogoBlobIDFromLogoBlobID(blobPiece.GetBlobId()),
             .GroupId = blobPiece.GetBSGroupId()});
        for (const auto& range: blobPiece.GetRanges()) {
            BlockCountToCheck += range.GetBlocksCount();
        }
        const auto& blob = BlobsToCheck.back();
        const auto deadline = BlobStorageAsyncRequestTimeout
                                  ? ctx.Now() + BlobStorageAsyncRequestTimeout
                                  : TInstant::Max();

        SendToBSProxy(
            ctx,
            blob.GroupId,
            new TEvBlobStorage::TEvCheckIntegrity(
                blob.BlobId,
                deadline,
                NKikimrBlobStorage::AsyncRead,
                true,    // singleLine
                true),   // omitDataInfoUnlessError
            i);
    }
}

void TPartitionCheckRangeActor::HandleCheckIntegrityResult(
    const TEvBlobStorage::TEvCheckIntegrityResult::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();
    const auto blobIndex = ev->Cookie;
    Y_ABORT_UNLESS(PendingChecks && blobIndex < BlobsToCheck.size());

    if (!IsHealthy(*msg)) {
        const auto& blob = BlobsToCheck[blobIndex];
        LOG_ERROR_S(
            ctx,
            TBlockStoreComponents::PARTITION_WORKER,
            LogTitle.GetWithTime()
                << " blob integrity check failed for blob: " << blob.BlobId
                << " with error: " << msg->Print(false));

        FailedBlobs[blobIndex] = {
            .IsLost = IsLost(*msg),
            .Report = MakeIntegrityCheckFailure(blob, *msg)};
    }

    if (--PendingChecks) {
        return;
    }

    if (FailedBlobs) {
        // Garbage collection may have deleted a failed blob after the range
        // was overwritten, so report only blobs the range still references.
        SendDescribeBlocksRequest(ctx);
        return;
    }

    TCheckRangeActor::SendReadBlocksRequest(ctx);
}

void TPartitionCheckRangeActor::ReplyWithStillReferencedFailedBlobs(
    const TActorContext& ctx,
    const NProto::TDescribeBlocksResponse& describeResponse)
{
    THashSet<TLogoBlobID> referencedBlobIds;
    for (const auto& blobPiece: describeResponse.GetBlobPieces()) {
        referencedBlobIds.insert(
            LogoBlobIDFromLogoBlobID(blobPiece.GetBlobId()));
    }

    auto response = std::make_unique<TEvVolume::TEvCheckRangeResponse>();
    SetIntegrityCheckedCounters(response->Record);

    bool anyBlobLost = false;
    for (const auto& [blobIndex, failedBlob]: FailedBlobs) {
        if (referencedBlobIds.contains(BlobsToCheck[blobIndex].BlobId)) {
            anyBlobLost |= failedBlob.IsLost;
            *response->Record.AddFailedBlobs() = failedBlob.Report;
        }
    }

    if (response->Record.FailedBlobsSize() == 0) {
        *response->Record.MutableError() =
            MakeError(E_REJECTED, "range changed during check");
    } else {
        *response->Record.MutableError() = MakeError(
            anyBlobLost ? E_IO : E_REJECTED,
            "blob integrity check failed");
    }
    ReplyAndDie(ctx, std::move(response));
}

void TPartitionCheckRangeActor::OnReadBlocksResponse(
    const NProto::TReadBlocksLocalResponse& readResponse,
    NProto::TCheckRangeResponse& response)
{
    SetIntegrityCheckedCounters(response);

    const auto& failedBlobIds = readResponse.FailInfo.FailedRanges;
    if (failedBlobIds.empty()) {
        return;
    }

    // Base disk blobs aren't in the describe, so they get no group id.
    THashMap<TString, ui32> groupIdByBlobId;
    for (const auto& blob: BlobsToCheck) {
        groupIdByBlobId.emplace(blob.BlobId.ToString(), blob.GroupId);
    }

    for (const auto& blobId: failedBlobIds) {
        auto& failedBlob = *response.AddFailedBlobs();
        failedBlob.SetBlobId(blobId);
        if (const auto* groupId = groupIdByBlobId.FindPtr(blobId)) {
            failedBlob.SetBSGroupId(*groupId);
        }
        failedBlob.SetStage(NProto::CHECK_RANGE_STAGE_READ);
        // The read response keeps only the last failed blob's error.
        failedBlob.SetErrorReason(readResponse.GetError().GetMessage());
    }
}

void TPartitionCheckRangeActor::SetIntegrityCheckedCounters(
    NProto::TCheckRangeResponse& response) const
{
    response.SetIntegrityCheckedBlobCount(BlobsToCheck.size());
    response.SetIntegrityCheckedBlockCount(BlockCountToCheck);
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void TPartitionActor::HandleCheckRange(
    const TEvVolume::TEvCheckRangeRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto& record = ev->Get()->Record;

    auto error = ValidateBlocksCount(
        record.GetBlocksCount(),
        Config->GetBytesPerStripe(),
        State->GetBlockSize(),
        Config->GetCheckRangeMaxRangeSize());

    if (HasError(error)) {
        auto response =
            std::make_unique<TEvVolume::TEvCheckRangeResponse>(error);
        NCloud::Reply(ctx, *ev, std::move(response));
        return;
    }

    const auto actorId = NCloud::Register<TPartitionCheckRangeActor>(
        ctx,
        SelfId(),
        std::move(record),
        CreateRequestInfo(ev->Sender, ev->Cookie, ev->Get()->CallContext),
        State->GetBlockSize(),
        LogTitle.GetChild(GetCycleCount()),
        GetBlobStorageAsyncRequestTimeout());

    Actors.Insert(actorId);
}

}   // namespace NCloud::NBlockStore::NStorage::NPartition
