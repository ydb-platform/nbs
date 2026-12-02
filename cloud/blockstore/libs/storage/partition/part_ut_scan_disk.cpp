#include "part_ut.h"

#include <cloud/blockstore/libs/diagnostics/critical_events.h>
#include <cloud/blockstore/libs/diagnostics/critical_events_init.h>
#include <cloud/blockstore/libs/kikimr/helpers.h>
#include <cloud/blockstore/libs/storage/api/volume.h>
#include <cloud/blockstore/libs/storage/partition/part_events_private.h>
#include <cloud/blockstore/libs/storage/testlib/part_client.h>
#include <cloud/blockstore/libs/storage/testlib/test_runtime.h>

#include <cloud/storage/core/libs/tablet/blob_id.h>

#include <contrib/ydb/core/base/blobstorage.h>
#include <contrib/ydb/core/base/tablet.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash.h>

#include <optional>

namespace NCloud::NBlockStore::NStorage::NPartition {

using namespace NActors;
using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

using TCheckIntegrityResult = TEvBlobStorage::TEvCheckIntegrityResult;

NProto::TScanDiskBatchRequest MakeScanDiskBatchRequest(
    ui32 count,
    std::optional<NProto::TScanDiskCursor> cursor = {})
{
    NProto::TScanDiskBatchRequest request;
    request.SetBatchSize(count);
    if (cursor) {
        *request.MutableCursor() = std::move(*cursor);
    }
    return request;
}

TLogoBlobID DescribeSingleBlob(
    TPartitionClient& partition,
    const TBlockRange32& range)
{
    const auto response = partition.DescribeBlocks(range);

    TVector<TLogoBlobID> blobIds;
    for (const auto& piece: response->Record.GetBlobPieces()) {
        const auto blobId = LogoBlobIDFromLogoBlobID(piece.GetBlobId());
        if (!IsDeletionMarker(MakePartialBlobId(blobId))) {
            blobIds.push_back(blobId);
        }
    }
    SortUnique(blobIds);

    UNIT_ASSERT_VALUES_EQUAL(1, blobIds.size());
    return blobIds[0];
}

// One blob of 8 blocks every 1024 blocks.
TVector<TLogoBlobID> WriteBlobs(TPartitionClient& partition, ui32 blobCount)
{
    TVector<TLogoBlobID> blobIds;
    for (ui32 i = 0; i < blobCount; ++i) {
        const auto range = TBlockRange32::WithLength(i * 1024, 8);
        partition.WriteBlocks(range, 1);
        blobIds.push_back(DescribeSingleBlob(partition, range));
    }
    return blobIds;
}

ui64 GetBlobCommitId(const TLogoBlobID& blobId)
{
    return MakePartialBlobId(blobId).CommitId();
}

// Every hop of a check passes the filter, so an id may come more than once.
TTestActorRuntimeBase::TEventFilter MakeCheckedBlobsRecorder(
    TVector<TLogoBlobID>& blobIds)
{
    return [&blobIds](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
    {
        if (event->GetTypeRewrite() == TEvBlobStorage::EvCheckIntegrity) {
            blobIds.push_back(
                event->Get<TEvBlobStorage::TEvCheckIntegrity>()->Id);
        }
        return false;
    };
}

struct TScanResult
{
    NProto::TScanDiskBatchResponse Response;
    TVector<TLogoBlobID> CheckedBlobIds;
};

TScanResult ScanDiskBatch(
    TTestActorRuntime& runtime,
    TPartitionClient& partition,
    NProto::TScanDiskBatchRequest request)
{
    TScanResult result;
    runtime.SetEventFilter(MakeCheckedBlobsRecorder(result.CheckedBlobIds));
    result.Response = partition.ScanDiskBatch(std::move(request))->Record;
    runtime.SetEventFilter(TTestActorRuntime::DefaultFilterFunc);

    SortUnique(result.CheckedBlobIds);
    return result;
}

const NProto::TScanDiskBlobResult& FindBlobResult(
    const NProto::TScanDiskBatchResponse& response,
    const TLogoBlobID& blobId)
{
    for (const auto& result: response.GetBlobResults()) {
        if (LogoBlobIDFromLogoBlobID(result.GetBlobId()) == blobId) {
            return result;
        }
    }

    UNIT_FAIL("no result for blob " << blobId);
    return Default<NProto::TScanDiskBlobResult>();
}

void ReplyToCheckIntegrity(
    TTestActorRuntimeBase& runtime,
    IEventHandle& request,
    TCheckIntegrityResult::EPlacementStatus placementStatus,
    NKikimrProto::EReplyStatus status = NKikimrProto::OK)
{
    auto result = std::make_unique<TCheckIntegrityResult>(status);
    result->Id = request.Get<TEvBlobStorage::TEvCheckIntegrity>()->Id;
    result->PlacementStatus = placementStatus;
    result->DataStatus = TCheckIntegrityResult::DS_OK;
    result->DataInfo = "crafted";

    runtime.Send(
        new IEventHandle(
            request.Sender,
            request.Recipient,
            result.release(),
            0,   // flags
            request.Cookie),
        0);   // nodeIndex
}

// Answers the checks of the given blobs with the given placement status and
// lets the other checks through.
TTestActorRuntimeBase::TEventFilter MakeCheckIntegrityFilter(
    THashMap<TLogoBlobID, TCheckIntegrityResult::EPlacementStatus>
        placementStatuses)
{
    return [placementStatuses = std::move(placementStatuses)](
               TTestActorRuntimeBase& runtime,
               TAutoPtr<IEventHandle>& event)
    {
        if (event->GetTypeRewrite() != TEvBlobStorage::EvCheckIntegrity) {
            return false;
        }

        const auto& blobId =
            event->Get<TEvBlobStorage::TEvCheckIntegrity>()->Id;
        const auto* placementStatus = placementStatuses.FindPtr(blobId);
        if (!placementStatus) {
            return false;
        }

        ReplyToCheckIntegrity(runtime, *event, *placementStatus);
        return true;
    };
}

bool IsGetResultOf(IEventHandle& event, const TVector<TLogoBlobID>& blobIds)
{
    return event.GetTypeRewrite() == TEvBlobStorage::EvGetResult &&
           IsIn(
               blobIds,
               event.Get<TEvBlobStorage::TEvGetResult>()->Responses[0].Id);
}

void FailGetResult(IEventHandle& event)
{
    auto* msg = event.Get<TEvBlobStorage::TEvGetResult>();
    msg->Status = NKikimrProto::ERROR;
    msg->ErrorReason = "crafted error";
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TPartitionScanDiskTest)
{
    Y_UNIT_TEST(ShouldScanDiskBatch)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        auto runtime = PrepareTestActorRuntime(config, 4096);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(TBlockRange32::WithLength(0, 8), 1);
        partition.WriteBlocks(TBlockRange32::WithLength(0, 8), 2);
        partition.WriteBlocks(TBlockRange32::WithLength(1024, 8), 3);

        const auto response =
            partition.ScanDiskBatch(MakeScanDiskBatchRequest(100))->Record;

        UNIT_ASSERT(response.GetIsCompleted());
        UNIT_ASSERT(response.HasNextCursor());
        UNIT_ASSERT_LT(0, response.GetScanCommitId());
        UNIT_ASSERT_VALUES_EQUAL(1, response.GetBlobCounts().GetDeadBlobs());
        UNIT_ASSERT_VALUES_EQUAL(2, response.GetBlobCounts().GetCheckedBlobs());
        UNIT_ASSERT_VALUES_EQUAL(2, response.GetBlobCounts().GetReadBlobs());
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            response.GetBlobCounts().GetChecksumVerifiedBlobs());
        UNIT_ASSERT_VALUES_EQUAL(0, response.GetBlobCounts().GetBrokenBlobs());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            response.GetBlobCounts().GetUncheckedBlobs());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            response.GetBlobCounts().GetDeletedDuringScan());
        UNIT_ASSERT_VALUES_EQUAL(0, response.BlobResultsSize());
    }

    Y_UNIT_TEST(ShouldListOnlyLiveBlobsInScanDiskBatch)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        auto runtime = PrepareTestActorRuntime(config, 4096);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto overwrittenRange = TBlockRange32::WithLength(0, 1024);
        const auto zeroedRange = TBlockRange32::WithLength(2048, 1024);
        const auto untouchedRange = TBlockRange32::WithLength(3072, 1024);

        partition.WriteBlocks(overwrittenRange, 1);
        partition.WriteBlocks(overwrittenRange, 2);
        partition.WriteBlocks(zeroedRange, 3);
        partition.ZeroBlocks(zeroedRange);
        partition.WriteBlocks(untouchedRange, 4);

        TVector<TLogoBlobID> liveBlobIds = {
            DescribeSingleBlob(partition, overwrittenRange),
            DescribeSingleBlob(partition, untouchedRange)};
        Sort(liveBlobIds);

        const auto result =
            ScanDiskBatch(*runtime, partition, MakeScanDiskBatchRequest(100));
        const auto& response = result.Response;

        UNIT_ASSERT_VALUES_EQUAL(liveBlobIds, result.CheckedBlobIds);
        UNIT_ASSERT_VALUES_EQUAL(2, response.GetBlobCounts().GetCheckedBlobs());
        UNIT_ASSERT_VALUES_EQUAL(2, response.GetBlobCounts().GetDeadBlobs());
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            response.GetBlobCounts().GetChecksumVerifiedBlobs());
        UNIT_ASSERT(response.GetIsCompleted());
        UNIT_ASSERT_VALUES_EQUAL(0, response.BlobResultsSize());
    }

    Y_UNIT_TEST(ShouldListBlobsLiveForCheckpointInScanDiskBatch)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        auto runtime = PrepareTestActorRuntime(config, 4096);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto range = TBlockRange32::WithLength(0, 1024);
        partition.WriteBlocks(range, 1);
        partition.CreateCheckpoint("checkpoint");
        partition.WriteBlocks(range, 2);

        {
            const auto response =
                partition.ScanDiskBatch(MakeScanDiskBatchRequest(100))->Record;
            UNIT_ASSERT_VALUES_EQUAL(
                2,
                response.GetBlobCounts().GetCheckedBlobs());
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                response.GetBlobCounts().GetDeadBlobs());
        }

        partition.DeleteCheckpoint("checkpoint");

        {
            const auto response =
                partition.ScanDiskBatch(MakeScanDiskBatchRequest(100))->Record;
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                response.GetBlobCounts().GetCheckedBlobs());
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                response.GetBlobCounts().GetDeadBlobs());
        }
    }

    Y_UNIT_TEST(ShouldWalkBlobIndexWithScanDiskBatchCursor)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        constexpr ui32 BlobCount = 5;
        auto runtime = PrepareTestActorRuntime(config, BlobCount * 1024);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        for (ui32 i = 0; i < BlobCount; ++i) {
            partition.WriteBlocks(TBlockRange32::MakeOneBlock(i * 1024), 1);
        }

        TVector<TLogoBlobID> blobIds;
        std::optional<NProto::TScanDiskCursor> cursor;
        ui32 batchCount = 0;
        while (true) {
            UNIT_ASSERT_LT(batchCount, 10);
            ++batchCount;

            const auto result = ScanDiskBatch(
                *runtime,
                partition,
                MakeScanDiskBatchRequest(2, cursor));
            const auto& response = result.Response;
            UNIT_ASSERT_LE(response.GetBlobCounts().GetCheckedBlobs(), 2);
            UNIT_ASSERT_VALUES_EQUAL(
                response.GetBlobCounts().GetCheckedBlobs(),
                result.CheckedBlobIds.size());

            blobIds.insert(
                blobIds.end(),
                result.CheckedBlobIds.begin(),
                result.CheckedBlobIds.end());
            cursor = response.GetNextCursor();

            if (response.GetIsCompleted()) {
                break;
            }
        }

        // The last batch lists fewer rows than asked and completes at once.
        UNIT_ASSERT_VALUES_EQUAL(3, batchCount);
        UNIT_ASSERT_VALUES_EQUAL(BlobCount, blobIds.size());
        SortUnique(blobIds);
        UNIT_ASSERT_VALUES_EQUAL(BlobCount, blobIds.size());

        {
            const auto response =
                partition.ScanDiskBatch(MakeScanDiskBatchRequest(2, cursor))
                    ->Record;
            UNIT_ASSERT(response.GetIsCompleted());
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                response.GetBlobCounts().GetCheckedBlobs());
        }
    }

    Y_UNIT_TEST(ShouldUseDefaultBatchSize)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        constexpr ui32 BlobCount = 3;
        auto runtime = PrepareTestActorRuntime(config, BlobCount * 1024);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        for (ui32 i = 0; i < BlobCount; ++i) {
            partition.WriteBlocks(TBlockRange32::MakeOneBlock(i * 1024), 1);
        }

        const auto response =
            partition.ScanDiskBatch(MakeScanDiskBatchRequest(0))->Record;
        UNIT_ASSERT(response.GetIsCompleted());
        UNIT_ASSERT_VALUES_EQUAL(
            BlobCount,
            response.GetBlobCounts().GetCheckedBlobs());
    }

    Y_UNIT_TEST(ShouldRejectInvalidScanDiskBatch)
    {
        auto runtime = PrepareTestActorRuntime(DefaultConfig(), 1024);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        auto check = [&](NProto::TScanDiskBatchRequest request,
                         const TString& expectedReason)
        {
            partition.SendScanDiskBatchRequest(std::move(request));
            const auto response = partition.RecvScanDiskBatchResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_ARGUMENT,
                response->GetStatus(),
                response->GetErrorReason());
            UNIT_ASSERT_STRING_CONTAINS(
                response->GetErrorReason(),
                expectedReason);
        };

        auto minAboveMax = MakeScanDiskBatchRequest(1);
        minAboveMax.SetMinCommitId(10);
        minAboveMax.SetMaxCommitId(9);
        check(minAboveMax, "MinCommitId is above MaxCommitId");

        auto minWithCursor =
            MakeScanDiskBatchRequest(1, NProto::TScanDiskCursor());
        minWithCursor.SetMinCommitId(10);
        check(minWithCursor, "can't be used with Cursor");

        auto maxWithCursor =
            MakeScanDiskBatchRequest(1, NProto::TScanDiskCursor());
        maxWithCursor.SetMaxCommitId(10);
        check(maxWithCursor, "can't be used with Cursor");
    }

    Y_UNIT_TEST(ShouldRejectScanDiskBatchCursorOfAnotherTablet)
    {
        auto runtime = PrepareTestActorRuntime(DefaultConfig(), 1024);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto first =
            partition.ScanDiskBatch(MakeScanDiskBatchRequest(1))->Record;

        auto cursor = first.GetNextCursor();
        UNIT_ASSERT_VALUES_EQUAL(TestTabletId, cursor.GetTabletId());
        cursor.SetTabletId(TestTabletId + 1);

        partition.SendScanDiskBatchRequest(
            MakeScanDiskBatchRequest(1, std::move(cursor)));
        const auto response = partition.RecvScanDiskBatchResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_PRECONDITION_FAILED,
            response->GetStatus(),
            response->GetErrorReason());
    }

    Y_UNIT_TEST(ShouldBoundScanDiskBatchByCommitIds)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        auto runtime = PrepareTestActorRuntime(config, 4096);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto blobIds = WriteBlobs(partition, 3);
        const ui64 middleCommitId = GetBlobCommitId(blobIds[1]);

        auto scan = [&](ui64 minCommitId, ui64 scanCommitId)
        {
            auto request = MakeScanDiskBatchRequest(100);
            request.SetMinCommitId(minCommitId);
            request.SetMaxCommitId(scanCommitId);
            return ScanDiskBatch(*runtime, partition, std::move(request));
        };

        {
            const auto result = scan(middleCommitId, 0);
            const TVector<TLogoBlobID> expected = {blobIds[1], blobIds[2]};
            UNIT_ASSERT_VALUES_EQUAL(expected, result.CheckedBlobIds);
            UNIT_ASSERT(result.Response.GetIsCompleted());
        }

        {
            const auto result = scan(0, middleCommitId);
            const TVector<TLogoBlobID> expected = {blobIds[0], blobIds[1]};
            UNIT_ASSERT_VALUES_EQUAL(expected, result.CheckedBlobIds);
            UNIT_ASSERT_VALUES_EQUAL(
                middleCommitId,
                result.Response.GetScanCommitId());
            UNIT_ASSERT(result.Response.GetIsCompleted());
        }

        {
            const auto result = scan(middleCommitId, middleCommitId);
            const TVector<TLogoBlobID> expected = {blobIds[1]};
            UNIT_ASSERT_VALUES_EQUAL(expected, result.CheckedBlobIds);
        }
    }

    Y_UNIT_TEST(ShouldCapScanDiskBatchAtLastCommit)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        auto runtime = PrepareTestActorRuntime(config, 4096);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto firstRange = TBlockRange32::MakeOneBlock(0);
        const auto secondRange = TBlockRange32::MakeOneBlock(1024);

        partition.WriteBlocks(firstRange, 1);
        const auto firstBlobId = DescribeSingleBlob(partition, firstRange);

        auto request = MakeScanDiskBatchRequest(1);
        request.SetMaxCommitId(Max<ui64>());
        const auto first = partition.ScanDiskBatch(request)->Record;
        UNIT_ASSERT(!first.GetIsCompleted());
        UNIT_ASSERT_LE(GetBlobCommitId(firstBlobId), first.GetScanCommitId());
        UNIT_ASSERT_GT(Max<ui64>(), first.GetScanCommitId());

        partition.WriteBlocks(secondRange, 2);
        const auto secondBlobId = DescribeSingleBlob(partition, secondRange);
        UNIT_ASSERT_GT(GetBlobCommitId(secondBlobId), first.GetScanCommitId());

        // The cursor keeps the scan at the commit of the first batch.
        {
            const auto response =
                partition
                    .ScanDiskBatch(
                        MakeScanDiskBatchRequest(100, first.GetNextCursor()))
                    ->Record;
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                response.GetBlobCounts().GetCheckedBlobs());
            UNIT_ASSERT(response.GetIsCompleted());
            UNIT_ASSERT_VALUES_EQUAL(
                first.GetScanCommitId(),
                response.GetScanCommitId());
        }

        // A new scan has no bound.
        {
            const auto response =
                partition.ScanDiskBatch(MakeScanDiskBatchRequest(100))->Record;
            UNIT_ASSERT_VALUES_EQUAL(
                2,
                response.GetBlobCounts().GetCheckedBlobs());
            UNIT_ASSERT_LE(
                GetBlobCommitId(secondBlobId),
                response.GetScanCommitId());
        }
    }

    Y_UNIT_TEST(ShouldNotPassPendingCommitsInScanDiskBatch)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        auto runtime = PrepareTestActorRuntime(config, 4096);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto firstRange = TBlockRange32::MakeOneBlock(0);
        const auto secondRange = TBlockRange32::MakeOneBlock(1024);
        partition.WriteBlocks(firstRange, 1);

        TAutoPtr<IEventHandle> heldAddBlobs;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() ==
                    TEvPartitionPrivate::EvAddBlobsRequest)
                {
                    heldAddBlobs = event.Release();
                    return true;
                }
                return false;
            });

        partition.SendWriteBlocksRequest(secondRange, 2);
        {
            TDispatchOptions options;
            options.CustomFinalCondition = [&]
            {
                return heldAddBlobs != nullptr;
            };
            runtime->DispatchEvents(options);
        }

        // The listing stops before the commit of the write in flight.
        const auto first =
            partition.ScanDiskBatch(MakeScanDiskBatchRequest(100))->Record;
        UNIT_ASSERT_VALUES_EQUAL(1, first.GetBlobCounts().GetCheckedBlobs());
        UNIT_ASSERT(!first.GetIsCompleted());

        {
            partition.SendScanDiskBatchRequest(
                MakeScanDiskBatchRequest(100, first.GetNextCursor()));
            const auto response = partition.RecvScanDiskBatchResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
        }

        runtime->SetEventFilter(TTestActorRuntime::DefaultFilterFunc);
        runtime->Send(heldAddBlobs.Release());
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            partition.RecvWriteBlocksResponse()->GetStatus());

        const auto second = ScanDiskBatch(
            *runtime,
            partition,
            MakeScanDiskBatchRequest(100, first.GetNextCursor()));
        UNIT_ASSERT_VALUES_EQUAL(
            TVector<TLogoBlobID>{DescribeSingleBlob(partition, secondRange)},
            second.CheckedBlobIds);
        UNIT_ASSERT(second.Response.GetIsCompleted());
    }

    Y_UNIT_TEST(ShouldVerifyBlobChecksums)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        auto runtime = PrepareTestActorRuntime(config, 4096);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        WriteBlobs(partition, 2);

        ui32 getRequests = 0;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() == TEvBlobStorage::EvGet) {
                    ++getRequests;
                }
                return false;
            });

        auto request = MakeScanDiskBatchRequest(100);
        request.SetMaxInFlight(1);
        const auto response = partition.ScanDiskBatch(request)->Record;

        UNIT_ASSERT_VALUES_EQUAL(2, response.GetBlobCounts().GetCheckedBlobs());
        UNIT_ASSERT_VALUES_EQUAL(2, response.GetBlobCounts().GetReadBlobs());
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            response.GetBlobCounts().GetChecksumVerifiedBlobs());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            response.GetBlobCounts().GetChecksumMismatchBlobs());
        UNIT_ASSERT_VALUES_EQUAL(0, response.BlobResultsSize());
        UNIT_ASSERT_VALUES_EQUAL(2, getRequests);
    }

    Y_UNIT_TEST(ShouldReportBlockChecksumMismatchWithBlockIndex)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        auto runtime = PrepareTestActorRuntime(config, 4096);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        // Compaction skips the zeroed blocks in the merged blob, so blob
        // offsets don't match block indices.
        const auto range = TBlockRange32::WithLength(0, 8);
        partition.WriteBlocks(range, 1);
        partition.ZeroBlocks(TBlockRange32::WithLength(2, 2));
        partition.Compaction(range.Start);
        const auto blobId = DescribeSingleBlob(partition, range);

        constexpr ui32 CorruptedBlobOffset = 2;
        constexpr ui32 CorruptedBlockIndex = 4;

        ui64 requestedBytes = 0;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvBlobStorage::EvGet: {
                        const auto* msg = event->Get<TEvBlobStorage::TEvGet>();
                        for (ui32 i = 0; i < msg->QuerySize; ++i) {
                            requestedBytes += msg->Queries[i].Size;
                        }
                        break;
                    }
                    case TEvBlobStorage::EvGetResult: {
                        auto* msg = event->Get<TEvBlobStorage::TEvGetResult>();
                        auto& response = msg->Responses[0];
                        if (response.Id != blobId) {
                            break;
                        }
                        auto data = response.Buffer.ConvertToString();
                        data.begin()[CorruptedBlobOffset * DefaultBlockSize] ^=
                            1;
                        response.Buffer = TRope(data);
                        break;
                    }
                }
                return false;
            });

        const auto response =
            partition.ScanDiskBatch(MakeScanDiskBatchRequest(100))->Record;

        UNIT_ASSERT_VALUES_EQUAL(1, response.GetBlobCounts().GetCheckedBlobs());
        UNIT_ASSERT_VALUES_EQUAL(1, response.GetBlobCounts().GetReadBlobs());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            response.GetBlobCounts().GetChecksumMismatchBlobs());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            response.GetBlobCounts().GetChecksumVerifiedBlobs());

        const auto& result = FindBlobResult(response, blobId);
        UNIT_ASSERT_EQUAL(
            NProto::BLOB_VERDICT_CHECKSUM_MISMATCH,
            result.GetVerdict());
        UNIT_ASSERT_VALUES_EQUAL(1, result.GetMismatchedBlockCount());
        UNIT_ASSERT_VALUES_EQUAL(1, result.MismatchesSize());
        const auto& mismatch = result.GetMismatches(0);
        UNIT_ASSERT(mismatch.HasBlockIndex());
        UNIT_ASSERT_VALUES_EQUAL(CorruptedBlockIndex, mismatch.GetBlockIndex());
        UNIT_ASSERT_VALUES_EQUAL(CorruptedBlobOffset, mismatch.GetBlobOffset());

        // The whole blob is read: the 6 blocks compaction kept.
        UNIT_ASSERT_VALUES_EQUAL(6 * DefaultBlockSize, requestedBytes);
    }

    Y_UNIT_TEST(ShouldReportChecksumMismatch)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        auto runtime = PrepareTestActorRuntime(config, 4096);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto blobIds = WriteBlobs(partition, 1);

        NMonitoring::TDynamicCountersPtr counters =
            new NMonitoring::TDynamicCounters();
        InitCriticalEventsCounter(counters);
        const auto digestMismatchCounter = counters->GetCounter(
            GetAppCriticalEventForBlockDigestMismatchInBlob(),
            true);

        // The same corruption in every part: only the checksums show it.
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                if (IsGetResultOf(*event, blobIds)) {
                    auto* msg = event->Get<TEvBlobStorage::TEvGetResult>();
                    auto& response = msg->Responses[0];
                    auto data = response.Buffer.ConvertToString();
                    data.begin()[0] ^= 1;
                    response.Buffer = TRope(data);
                }
                return false;
            });

        const auto response =
            partition.ScanDiskBatch(MakeScanDiskBatchRequest(100))->Record;

        UNIT_ASSERT_VALUES_EQUAL(1, response.GetBlobCounts().GetCheckedBlobs());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            response.GetBlobCounts().GetChecksumMismatchBlobs());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            response.GetBlobCounts().GetChecksumVerifiedBlobs());
        UNIT_ASSERT_VALUES_EQUAL(1, response.GetBlobCounts().GetReadBlobs());
        UNIT_ASSERT_VALUES_EQUAL(1, response.BlobResultsSize());

        const auto& result = FindBlobResult(response, blobIds[0]);
        UNIT_ASSERT_EQUAL(
            NProto::BLOB_VERDICT_CHECKSUM_MISMATCH,
            result.GetVerdict());
        // The integrity check found the parts consistent.
        UNIT_ASSERT_EQUAL(
            NProto::BLOB_VERDICT_HEALTHY,
            result.GetIntegrityVerdict());
        UNIT_ASSERT_VALUES_EQUAL("PS_OK", result.GetPlacementStatus());
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlobCommitId(blobIds[0]),
            result.GetCommitId());
        UNIT_ASSERT_VALUES_EQUAL(1, result.GetMismatchedBlockCount());
        UNIT_ASSERT_VALUES_EQUAL(1, result.MismatchesSize());
        const auto& mismatch = result.GetMismatches(0);
        UNIT_ASSERT_VALUES_EQUAL(0, mismatch.GetBlockIndex());
        UNIT_ASSERT_VALUES_EQUAL(0, mismatch.GetBlobOffset());
        UNIT_ASSERT_UNEQUAL(
            mismatch.GetExpectedChecksum(),
            mismatch.GetActualChecksum());

        UNIT_ASSERT_VALUES_EQUAL(1, digestMismatchCounter->Val());
    }

    Y_UNIT_TEST(ShouldNotReadBlobsWithoutChecksumsInScanDiskBatch)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        config.SetDiskPrefixLengthWithBlockChecksumsInBlobs(0);
        auto runtime = PrepareTestActorRuntime(config, 4096);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        partition.WriteBlocks(TBlockRange32::WithLength(0, 1024), 1);

        const auto response =
            partition.ScanDiskBatch(MakeScanDiskBatchRequest(100))->Record;
        UNIT_ASSERT_VALUES_EQUAL(1, response.GetBlobCounts().GetCheckedBlobs());
        UNIT_ASSERT_VALUES_EQUAL(0, response.GetBlobCounts().GetReadBlobs());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            response.GetBlobCounts().GetChecksumVerifiedBlobs());
    }

    Y_UNIT_TEST(ShouldReadBlobsWithoutChecksums)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        config.SetDiskPrefixLengthWithBlockChecksumsInBlobs(0);
        auto runtime = PrepareTestActorRuntime(config, 4096);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto range = TBlockRange32::WithLength(0, 8);
        partition.WriteBlocks(range, 1);
        const auto blobId = DescribeSingleBlob(partition, range);

        ui64 requestedBytes = 0;
        bool failReads = false;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() == TEvBlobStorage::EvGet) {
                    const auto* msg = event->Get<TEvBlobStorage::TEvGet>();
                    for (ui32 i = 0; i < msg->QuerySize; ++i) {
                        if (msg->Queries[i].Id == blobId) {
                            requestedBytes += msg->Queries[i].Size;
                        }
                    }
                }
                if (failReads && IsGetResultOf(*event, {blobId})) {
                    FailGetResult(*event);
                }
                return false;
            });

        auto request = MakeScanDiskBatchRequest(100);
        request.SetReadAllBlobs(true);

        {
            const auto response = partition.ScanDiskBatch(request)->Record;
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                response.GetBlobCounts().GetReadBlobs());
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                response.GetBlobCounts().GetChecksumVerifiedBlobs());
            UNIT_ASSERT_VALUES_EQUAL(0, response.BlobResultsSize());
            UNIT_ASSERT_VALUES_EQUAL(
                range.Size() * DefaultBlockSize,
                requestedBytes);
        }

        failReads = true;
        {
            const auto response = partition.ScanDiskBatch(request)->Record;
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                response.GetBlobCounts().GetCheckedBlobs());
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                response.GetBlobCounts().GetReadBlobs());
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                response.GetBlobCounts().GetReadFailedBlobs());

            const auto& result = FindBlobResult(response, blobId);
            UNIT_ASSERT_EQUAL(
                NProto::BLOB_VERDICT_READ_FAILED,
                result.GetVerdict());
            UNIT_ASSERT_STRING_CONTAINS(
                result.GetError().GetMessage(),
                "crafted error");
        }
    }

    Y_UNIT_TEST(ShouldKeepTabletRunningWhenScanReadsFail)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        constexpr ui32 BlobCount = 10;
        auto runtime = PrepareTestActorRuntime(config, BlobCount * 1024);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto blobIds = WriteBlobs(partition, BlobCount);

        // More failures than MaxReadBlobErrorsBeforeSuicide.
        bool failReads = true;
        ui32 tabletDeaths = 0;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                if (failReads && IsGetResultOf(*event, blobIds)) {
                    FailGetResult(*event);
                }
                if (event->GetTypeRewrite() == TEvTablet::EvTabletDead) {
                    ++tabletDeaths;
                }
                return false;
            });

        const auto response =
            partition.ScanDiskBatch(MakeScanDiskBatchRequest(100))->Record;
        UNIT_ASSERT_VALUES_EQUAL(
            BlobCount,
            response.GetBlobCounts().GetCheckedBlobs());
        UNIT_ASSERT_VALUES_EQUAL(
            BlobCount,
            response.GetBlobCounts().GetReadFailedBlobs());
        UNIT_ASSERT_VALUES_EQUAL(0, response.GetBlobCounts().GetReadBlobs());
        UNIT_ASSERT_VALUES_EQUAL(BlobCount, response.BlobResultsSize());
        for (const auto& blobId: blobIds) {
            const auto& result = FindBlobResult(response, blobId);
            UNIT_ASSERT_EQUAL(
                NProto::BLOB_VERDICT_READ_FAILED,
                result.GetVerdict());
            UNIT_ASSERT_STRING_CONTAINS(
                result.GetError().GetMessage(),
                "crafted error");
        }

        failReads = false;
        runtime->DispatchEvents({}, TDuration::MilliSeconds(100));
        UNIT_ASSERT_VALUES_EQUAL(0, tabletDeaths);

        partition.WriteBlocks(TBlockRange32::MakeOneBlock(1), 2);
        const auto readResponse =
            partition.ReadBlocks(TBlockRange32::MakeOneBlock(1));
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlockContent(2),
            GetBlockContent(readResponse));
    }

    Y_UNIT_TEST(ShouldReportFailedReadAsReadFailed)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        auto runtime = PrepareTestActorRuntime(config, 4096);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto blobIds = WriteBlobs(partition, 1);

        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                if (IsGetResultOf(*event, blobIds)) {
                    FailGetResult(*event);
                }
                return false;
            });

        const auto response =
            partition.ScanDiskBatch(MakeScanDiskBatchRequest(100))->Record;

        UNIT_ASSERT_VALUES_EQUAL(1, response.GetBlobCounts().GetCheckedBlobs());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            response.GetBlobCounts().GetReadFailedBlobs());
        UNIT_ASSERT_VALUES_EQUAL(0, response.GetBlobCounts().GetReadBlobs());
        UNIT_ASSERT_VALUES_EQUAL(1, response.BlobResultsSize());

        const auto& result = FindBlobResult(response, blobIds[0]);
        UNIT_ASSERT_EQUAL(NProto::BLOB_VERDICT_READ_FAILED, result.GetVerdict());
        UNIT_ASSERT_EQUAL(NProto::BLOB_VERDICT_HEALTHY, result.GetIntegrityVerdict());
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, result.GetError().GetCode());
        UNIT_ASSERT_STRING_CONTAINS(
            result.GetError().GetMessage(),
            "crafted error");
    }

    Y_UNIT_TEST(ShouldReportNotReadBlobByDeadline)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        auto runtime = PrepareTestActorRuntime(config, 4096);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto blobIds = WriteBlobs(partition, 2);

        ui32 droppedGets = 0;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() == TEvBlobStorage::EvGet) {
                    ++droppedGets;
                    return true;
                }
                return false;
            });

        // The read of the first blob holds the only slot until the deadline.
        auto request = MakeScanDiskBatchRequest(100);
        request.SetMaxInFlight(1);
        request.SetBatchDeadlineMs(1000);
        partition.SendScanDiskBatchRequest(request);
        runtime->AdvanceCurrentTime(TDuration::Seconds(2));

        const auto response = partition.RecvScanDiskBatchResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->GetStatus(),
            response->GetErrorReason());
        const auto& record = response->Record;
        UNIT_ASSERT_VALUES_EQUAL(1, droppedGets);
        UNIT_ASSERT_VALUES_EQUAL(1, record.GetBlobCounts().GetCheckedBlobs());
        UNIT_ASSERT_VALUES_EQUAL(1, record.GetBlobCounts().GetNotReadBlobs());
        UNIT_ASSERT_VALUES_EQUAL(0, record.GetBlobCounts().GetReadBlobs());
        UNIT_ASSERT_VALUES_EQUAL(1, record.GetBlobCounts().GetUncheckedBlobs());
        UNIT_ASSERT_VALUES_EQUAL(2, record.BlobResultsSize());

        {
            const auto& result = FindBlobResult(record, blobIds[0]);
            UNIT_ASSERT_EQUAL(NProto::BLOB_VERDICT_HEALTHY, result.GetVerdict());
            UNIT_ASSERT(result.GetNotRead());
            UNIT_ASSERT(!result.HasError());
        }

        {
            const auto& result = FindBlobResult(record, blobIds[1]);
            UNIT_ASSERT_EQUAL(
                NProto::BLOB_VERDICT_UNCHECKED,
                result.GetVerdict());
            UNIT_ASSERT(!result.GetNotRead());
            UNIT_ASSERT_VALUES_EQUAL(E_TIMEOUT, result.GetError().GetCode());
            UNIT_ASSERT_STRING_CONTAINS(
                result.GetError().GetMessage(),
                "not sent");
        }
    }

    Y_UNIT_TEST(ShouldReportBlobWithoutCheckReplyByDeadlineAsUnchecked)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        auto runtime = PrepareTestActorRuntime(config, 4096);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto blobIds = WriteBlobs(partition, 1);

        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event) {
                return event->GetTypeRewrite() ==
                       TEvBlobStorage::EvCheckIntegrity;
            });

        auto request = MakeScanDiskBatchRequest(100);
        request.SetBatchDeadlineMs(1000);
        partition.SendScanDiskBatchRequest(request);
        runtime->AdvanceCurrentTime(TDuration::Seconds(2));

        const auto response = partition.RecvScanDiskBatchResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->GetStatus(),
            response->GetErrorReason());
        const auto& record = response->Record;
        UNIT_ASSERT(record.GetIsCompleted());
        UNIT_ASSERT_VALUES_EQUAL(0, record.GetBlobCounts().GetCheckedBlobs());
        UNIT_ASSERT_VALUES_EQUAL(1, record.GetBlobCounts().GetUncheckedBlobs());
        UNIT_ASSERT_VALUES_EQUAL(1, record.BlobResultsSize());

        const auto& result = FindBlobResult(record, blobIds[0]);
        UNIT_ASSERT_EQUAL(NProto::BLOB_VERDICT_UNCHECKED, result.GetVerdict());
        UNIT_ASSERT_VALUES_EQUAL(E_TIMEOUT, result.GetError().GetCode());
        UNIT_ASSERT_STRING_CONTAINS(
            result.GetError().GetMessage(),
            "no CheckIntegrity reply");
        // There was no reply to take the statuses from.
        UNIT_ASSERT_VALUES_EQUAL("", result.GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlobCommitId(blobIds[0]),
            result.GetCommitId());
    }

    Y_UNIT_TEST(ShouldReportLostBlobStillInBlobIndex)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        auto runtime = PrepareTestActorRuntime(config, 4096);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto blobIds = WriteBlobs(partition, 2);

        runtime->SetEventFilter(MakeCheckIntegrityFilter(
            {{blobIds[0], TCheckIntegrityResult::PS_BLOB_IS_LOST}}));

        const auto response =
            partition.ScanDiskBatch(MakeScanDiskBatchRequest(100))->Record;

        UNIT_ASSERT_VALUES_EQUAL(2, response.GetBlobCounts().GetCheckedBlobs());
        UNIT_ASSERT_VALUES_EQUAL(1, response.GetBlobCounts().GetBrokenBlobs());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            response.GetBlobCounts().GetDeletedDuringScan());
        UNIT_ASSERT_VALUES_EQUAL(1, response.BlobResultsSize());

        const auto& result = FindBlobResult(response, blobIds[0]);
        UNIT_ASSERT_EQUAL(NProto::BLOB_VERDICT_BROKEN, result.GetVerdict());
        UNIT_ASSERT_EQUAL(
            NProto::BLOB_VERDICT_BROKEN,
            result.GetIntegrityVerdict());
        UNIT_ASSERT_VALUES_EQUAL("OK", result.GetStatus());
        UNIT_ASSERT_VALUES_EQUAL("PS_BLOB_IS_LOST", result.GetPlacementStatus());
        UNIT_ASSERT_VALUES_EQUAL("crafted", result.GetDataInfo());
        UNIT_ASSERT_VALUES_EQUAL(
            GetBlobCommitId(blobIds[0]),
            result.GetCommitId());
    }

    Y_UNIT_TEST(ShouldDropBlobDeletedBetweenListingAndCheck)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        auto runtime = PrepareTestActorRuntime(config, 4096);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto range = TBlockRange32::WithLength(0, 8);
        partition.WriteBlocks(range, 1);

        TVector<TAutoPtr<IEventHandle>> heldChecks;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() == TEvBlobStorage::EvCheckIntegrity)
                {
                    heldChecks.push_back(event.Release());
                    return true;
                }
                return false;
            });

        partition.SendScanDiskBatchRequest(MakeScanDiskBatchRequest(100));
        {
            TDispatchOptions options;
            options.CustomFinalCondition = [&]
            {
                return !heldChecks.empty();
            };
            runtime->DispatchEvents(options);
        }
        UNIT_ASSERT_VALUES_EQUAL(1, heldChecks.size());

        // A write makes the blob dead, and compaction and cleanup delete it
        // from the blob index.
        partition.WriteBlocks(range, 2);
        partition.Compaction(range.Start);
        partition.Cleanup();

        // The disks have started dropping the blob.
        runtime->SetEventFilter(TTestActorRuntime::DefaultFilterFunc);
        ReplyToCheckIntegrity(
            *runtime,
            *heldChecks[0],
            TCheckIntegrityResult::PS_BLOB_IS_LOST);

        const auto response = partition.RecvScanDiskBatchResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->GetStatus(),
            response->GetErrorReason());
        const auto& record = response->Record;
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            record.GetBlobCounts().GetDeletedDuringScan());
        UNIT_ASSERT_VALUES_EQUAL(0, record.GetBlobCounts().GetCheckedBlobs());
        UNIT_ASSERT_VALUES_EQUAL(0, record.GetBlobCounts().GetBrokenBlobs());
        UNIT_ASSERT_VALUES_EQUAL(0, record.BlobResultsSize());
    }

    Y_UNIT_TEST(ShouldKeepDegradedVerdictWhenChecksumsMatch)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        auto runtime = PrepareTestActorRuntime(config, 4096);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto blobIds = WriteBlobs(partition, 1);

        runtime->SetEventFilter(MakeCheckIntegrityFilter(
            {{blobIds[0], TCheckIntegrityResult::PS_BLOB_IS_RECOVERABLE}}));

        const auto response =
            partition.ScanDiskBatch(MakeScanDiskBatchRequest(100))->Record;

        UNIT_ASSERT_VALUES_EQUAL(1, response.GetBlobCounts().GetCheckedBlobs());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            response.GetBlobCounts().GetDegradedBlobs());
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            response.GetBlobCounts().GetChecksumVerifiedBlobs());
        UNIT_ASSERT_VALUES_EQUAL(1, response.GetBlobCounts().GetReadBlobs());
        UNIT_ASSERT_VALUES_EQUAL(1, response.BlobResultsSize());
        const auto& result = FindBlobResult(response, blobIds[0]);
        // The checksums match, so the read keeps the integrity verdict.
        UNIT_ASSERT_EQUAL(NProto::BLOB_VERDICT_DEGRADED, result.GetVerdict());
        UNIT_ASSERT_EQUAL(
            NProto::BLOB_VERDICT_DEGRADED,
            result.GetIntegrityVerdict());
    }

    Y_UNIT_TEST(ShouldReadOnlyReadableBlobs)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        auto runtime = PrepareTestActorRuntime(config, 4096);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto blobIds = WriteBlobs(partition, 3);
        const auto& lostBlobId = blobIds[0];
        const auto& uncheckedBlobId = blobIds[1];
        const auto& healthyBlobId = blobIds[2];

        auto checkIntegrityFilter = MakeCheckIntegrityFilter(
            {{lostBlobId, TCheckIntegrityResult::PS_BLOB_IS_LOST}});

        TVector<TLogoBlobID> readBlobIds;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvBlobStorage::EvCheckIntegrity: {
                        using TEv = TEvBlobStorage::TEvCheckIntegrity;
                        if (event->Get<TEv>()->Id == uncheckedBlobId) {
                            ReplyToCheckIntegrity(
                                runtime,
                                *event,
                                TCheckIntegrityResult::PS_OK,
                                NKikimrProto::ERROR);
                            return true;
                        }
                        break;
                    }
                    case TEvBlobStorage::EvGet: {
                        const auto* msg = event->Get<TEvBlobStorage::TEvGet>();
                        for (ui32 i = 0; i < msg->QuerySize; ++i) {
                            readBlobIds.push_back(msg->Queries[i].Id);
                        }
                        break;
                    }
                }
                return checkIntegrityFilter(runtime, event);
            });

        for (const bool readAllBlobs: {false, true}) {
            readBlobIds.clear();

            auto request = MakeScanDiskBatchRequest(100);
            request.SetReadAllBlobs(readAllBlobs);
            const auto response = partition.ScanDiskBatch(request)->Record;

            SortUnique(readBlobIds);
            UNIT_ASSERT_VALUES_EQUAL(
                TVector<TLogoBlobID>{healthyBlobId},
                readBlobIds);
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                response.GetBlobCounts().GetReadBlobs());
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                response.GetBlobCounts().GetBrokenBlobs());
            UNIT_ASSERT_VALUES_EQUAL(
                2,
                response.GetBlobCounts().GetCheckedBlobs());
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                response.GetBlobCounts().GetUncheckedBlobs());
            UNIT_ASSERT_VALUES_EQUAL(2, response.BlobResultsSize());

            const auto& uncheckedResult =
                FindBlobResult(response, uncheckedBlobId);
            UNIT_ASSERT_EQUAL(
                NProto::BLOB_VERDICT_UNCHECKED,
                uncheckedResult.GetVerdict());
            UNIT_ASSERT_VALUES_EQUAL("ERROR", uncheckedResult.GetStatus());
            UNIT_ASSERT_EQUAL(
                NProto::BLOB_VERDICT_BROKEN,
                FindBlobResult(response, lostBlobId).GetVerdict());
        }
    }

    Y_UNIT_TEST(ShouldReadBlobsWithoutChecksumsOnlyWithReadAllBlobs)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        // Only the first blob gets block checksums.
        config.SetDiskPrefixLengthWithBlockChecksumsInBlobs(
            1024 * DefaultBlockSize);
        auto runtime = PrepareTestActorRuntime(config, 4096);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto blobIds = WriteBlobs(partition, 2);

        TVector<TLogoBlobID> readBlobIds;
        TVector<NKikimrBlobStorage::EGetHandleClass> handleClasses;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() != TEvBlobStorage::EvGet) {
                    return false;
                }

                const auto* msg = event->Get<TEvBlobStorage::TEvGet>();
                for (ui32 i = 0; i < msg->QuerySize; ++i) {
                    readBlobIds.push_back(msg->Queries[i].Id);
                    handleClasses.push_back(msg->GetHandleClass);
                }
                return false;
            });

        for (const bool readAllBlobs: {false, true}) {
            readBlobIds.clear();
            handleClasses.clear();

            auto request = MakeScanDiskBatchRequest(100);
            request.SetReadAllBlobs(readAllBlobs);
            const auto response = partition.ScanDiskBatch(request)->Record;

            SortUnique(readBlobIds);
            UNIT_ASSERT_VALUES_EQUAL(
                readAllBlobs ? blobIds : TVector<TLogoBlobID>{blobIds[0]},
                readBlobIds);
            UNIT_ASSERT_VALUES_EQUAL(
                2,
                response.GetBlobCounts().GetCheckedBlobs());
            UNIT_ASSERT_VALUES_EQUAL(
                readAllBlobs ? 2 : 1,
                response.GetBlobCounts().GetReadBlobs());
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                response.GetBlobCounts().GetChecksumVerifiedBlobs());
            UNIT_ASSERT_VALUES_EQUAL(0, response.BlobResultsSize());

            // The scan reads don't compete with guest reads.
            for (const auto handleClass: handleClasses) {
                UNIT_ASSERT_VALUES_EQUAL(
                    NKikimrBlobStorage::EGetHandleClass_Name(
                        NKikimrBlobStorage::AsyncRead),
                    NKikimrBlobStorage::EGetHandleClass_Name(handleClass));
            }
        }
    }

    Y_UNIT_TEST(ShouldStartReadWhileAnotherCheckIsHeld)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        auto runtime = PrepareTestActorRuntime(config, 4096);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto blobIds = WriteBlobs(partition, 2);

        bool holdCheck = true;
        TAutoPtr<IEventHandle> heldCheck;
        bool secondBlobRead = false;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvBlobStorage::EvCheckIntegrity: {
                        using TEv = TEvBlobStorage::TEvCheckIntegrity;
                        if (holdCheck && event->Get<TEv>()->Id == blobIds[0]) {
                            heldCheck = event.Release();
                            holdCheck = false;
                            return true;
                        }
                        break;
                    }
                    case TEvBlobStorage::EvGet: {
                        const auto* msg = event->Get<TEvBlobStorage::TEvGet>();
                        secondBlobRead |= msg->Queries[0].Id == blobIds[1];
                        break;
                    }
                }
                return false;
            });

        auto request = MakeScanDiskBatchRequest(100);
        request.SetMaxInFlight(2);
        partition.SendScanDiskBatchRequest(request);
        {
            TDispatchOptions options;
            options.CustomFinalCondition = [&]
            {
                return secondBlobRead;
            };
            runtime->DispatchEvents(options);
        }
        UNIT_ASSERT(secondBlobRead);
        UNIT_ASSERT(heldCheck);

        runtime->Send(heldCheck.Release());

        const auto response = partition.RecvScanDiskBatchResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->GetStatus(),
            response->GetErrorReason());
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            response->Record.GetBlobCounts().GetCheckedBlobs());
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            response->Record.GetBlobCounts().GetReadBlobs());
    }

    Y_UNIT_TEST(ShouldRescanBlobByCommitIdOfItsLine)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        auto runtime = PrepareTestActorRuntime(config, 4096);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto blobIds = WriteBlobs(partition, 3);
        const auto& uncheckedBlobId = blobIds[1];

        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event)
            {
                using TEv = TEvBlobStorage::TEvCheckIntegrity;
                if (event->GetTypeRewrite() ==
                        TEvBlobStorage::EvCheckIntegrity &&
                    event->Get<TEv>()->Id == uncheckedBlobId)
                {
                    ReplyToCheckIntegrity(
                        runtime,
                        *event,
                        TCheckIntegrityResult::PS_OK,
                        NKikimrProto::ERROR);
                    return true;
                }
                return false;
            });

        const auto first =
            partition.ScanDiskBatch(MakeScanDiskBatchRequest(100))->Record;
        UNIT_ASSERT_VALUES_EQUAL(1, first.GetBlobCounts().GetUncheckedBlobs());
        UNIT_ASSERT_VALUES_EQUAL(1, first.BlobResultsSize());

        const ui64 commitId = first.GetBlobResults(0).GetCommitId();
        UNIT_ASSERT_VALUES_EQUAL(GetBlobCommitId(uncheckedBlobId), commitId);

        auto request = MakeScanDiskBatchRequest(100);
        request.SetMinCommitId(commitId);
        request.SetMaxCommitId(commitId);
        const auto rescan = ScanDiskBatch(*runtime, partition, request);

        UNIT_ASSERT_VALUES_EQUAL(
            TVector<TLogoBlobID>{uncheckedBlobId},
            rescan.CheckedBlobIds);
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            rescan.Response.GetBlobCounts().GetCheckedBlobs());
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            rescan.Response.GetBlobCounts().GetUncheckedBlobs());
        UNIT_ASSERT_VALUES_EQUAL(0, rescan.Response.BlobResultsSize());
    }

    Y_UNIT_TEST(ShouldFailScanDiskBatchWhenTabletDies)
    {
        auto config = DefaultConfig();
        config.SetWriteBlobThreshold(1);
        auto runtime = PrepareTestActorRuntime(config, 4096);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        WriteBlobs(partition, 1);

        bool dropGets = true;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event) {
                return dropGets &&
                       event->GetTypeRewrite() == TEvBlobStorage::EvGet;
            });

        partition.SendScanDiskBatchRequest(MakeScanDiskBatchRequest(100));
        runtime->DispatchEvents({}, TDuration::MilliSeconds(100));

        dropGets = false;
        partition.RebootTablet();

        const auto response = partition.RecvScanDiskBatchResponse();
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
    }
}

}   // namespace NCloud::NBlockStore::NStorage::NPartition
