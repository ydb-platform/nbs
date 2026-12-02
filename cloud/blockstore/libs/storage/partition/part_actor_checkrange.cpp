#include "part_actor.h"

#include <cloud/blockstore/libs/service/context.h>
#include <cloud/blockstore/libs/storage/core/config.h>
#include <cloud/blockstore/libs/storage/core/probes.h>
#include <cloud/blockstore/libs/storage/partition_common/actor_checkrange.h>

#include <contrib/ydb/core/base/blobstorage.h>

#include <util/generic/hash_set.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/string/builder.h>
#include <util/string/join.h>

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
    TLogoBlobID BlobId;
    bool IsLost = false;
    TString Description;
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

TString DescribeFailedBlob(
    const TLogoBlobID& blobId,
    const TCheckIntegrityResult& result)
{
    TStringBuilder description;
    description << blobId << " ";
    // A proxy that rejects the check keeps the PS_OK and DS_OK defaults.
    if (result.Status == NKikimrProto::OK) {
        description << TCheckIntegrityResult::PlacementStatusToString(
                           result.PlacementStatus)
                    << " "
                    << TCheckIntegrityResult::DataStatusToString(
                           result.DataStatus)
                    << " ";
    }
    description << NKikimrProto::EReplyStatus_Name(result.Status);
    if (result.ErrorReason) {
        description << ": " << result.ErrorReason;
    }
    return description;
}

////////////////////////////////////////////////////////////////////////////////

class TPartitionCheckRangeActor final: public TCheckRangeActor
{
private:
    const TDuration BlobStorageAsyncRequestTimeout;

    TVector<TBlobToCheck> BlobsToCheck;
    size_t CheckedBlobCount = 0;
    TVector<TFailedBlob> FailedBlobs;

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

private:
    void SendDescribeBlocksRequest(const TActorContext& ctx);
    void CheckNextBlobIntegrity(const TActorContext& ctx);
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

    BlobsToCheck.reserve(record.BlobPiecesSize());
    for (const auto& blobPiece: record.GetBlobPieces()) {
        BlobsToCheck.push_back(
            {.BlobId = LogoBlobIDFromLogoBlobID(blobPiece.GetBlobId()),
             .GroupId = blobPiece.GetBSGroupId()});
    }

    CheckNextBlobIntegrity(ctx);
}

void TPartitionCheckRangeActor::CheckNextBlobIntegrity(const TActorContext& ctx)
{
    if (CheckedBlobCount < BlobsToCheck.size()) {
        const auto& blob = BlobsToCheck[CheckedBlobCount];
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
                true,   // singleLine
                true    // omitDataInfoUnlessError
                ));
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

void TPartitionCheckRangeActor::HandleCheckIntegrityResult(
    const TEvBlobStorage::TEvCheckIntegrityResult::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();
    Y_DEBUG_ABORT_UNLESS(CheckedBlobCount < BlobsToCheck.size());
    const auto& blobId = BlobsToCheck[CheckedBlobCount].BlobId;
    ++CheckedBlobCount;

    if (!IsHealthy(*msg)) {
        LOG_ERROR_S(
            ctx,
            TBlockStoreComponents::PARTITION_WORKER,
            LogTitle.GetWithTime()
                << " blob integrity check failed: " << msg->Print(false));

        FailedBlobs.push_back(
            {.BlobId = blobId,
             .IsLost = IsLost(*msg),
             .Description = DescribeFailedBlob(blobId, *msg)});
    }

    CheckNextBlobIntegrity(ctx);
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

    TVector<TString> failedBlobDescriptions;
    bool anyBlobLost = false;
    for (const auto& failedBlob: FailedBlobs) {
        if (referencedBlobIds.contains(failedBlob.BlobId)) {
            failedBlobDescriptions.push_back(failedBlob.Description);
            anyBlobLost |= failedBlob.IsLost;
        }
    }

    if (!failedBlobDescriptions) {
        ReplyAndDie(ctx, MakeError(E_REJECTED, "range changed during check"));
        return;
    }

    // The format matches the read failure message, which the multi-partition
    // response merge splits at the newline.
    ReplyAndDie(
        ctx,
        MakeError(
            anyBlobLost ? E_IO : E_REJECTED,
            TStringBuilder()
                << "blob integrity check failed, Fail in ranges:\n ["
                << JoinSeq(", ", failedBlobDescriptions) << "]"));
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
