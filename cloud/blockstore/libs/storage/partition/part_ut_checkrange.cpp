#include "part_ut.h"

#include <cloud/blockstore/libs/common/block_checksum.h>
#include <cloud/blockstore/libs/kikimr/helpers.h>
#include <cloud/blockstore/libs/storage/api/volume.h>
#include <cloud/blockstore/libs/storage/api/volume_proxy.h>
#include <cloud/blockstore/libs/storage/testlib/part_client.h>
#include <cloud/blockstore/libs/storage/testlib/test_env.h>

#include <cloud/storage/core/libs/common/sglist_test.h>

#include <contrib/ydb/core/base/blobstorage.h>
#include <contrib/ydb/core/base/tablet.h>
#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>
#include <contrib/ydb/library/actors/core/hfunc.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/size_literals.h>

namespace NCloud::NBlockStore::NStorage::NPartition {

using namespace NActors;
using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

using TCheckIntegrityResult = TEvBlobStorage::TEvCheckIntegrityResult;

constexpr ui32 BlobBlockCount = 256;
constexpr ui32 BlobCount = 4;
constexpr ui32 RangeBlockCount = BlobBlockCount * BlobCount;

NProto::TStorageServiceConfig CheckRangeConfig()
{
    auto config = DefaultConfig();
    config.SetWriteBlobThreshold(100_KB);
    return config;
}

char BlobFill(ui32 blobIndex)
{
    return static_cast<char>('a' + blobIndex);
}

void WriteBlobs(TPartitionClient& partition)
{
    for (ui32 i = 0; i < BlobCount; ++i) {
        partition.WriteBlocks(
            TBlockRange32::WithLength(i * BlobBlockCount, BlobBlockCount),
            BlobFill(i));
    }
}

ui32 BlockChecksum(char fill)
{
    const auto block = GetBlockContent(fill);
    return TBlockChecksum().Extend(block.data(), block.size());
}

ui32 FindBSGroupId(TPartitionClient& partition, const TLogoBlobID& blobId)
{
    const auto response =
        partition.DescribeBlocks(TBlockRange32::WithLength(0, RangeBlockCount));
    for (const auto& blobPiece: response->Record.GetBlobPieces()) {
        if (LogoBlobIDFromLogoBlobID(blobPiece.GetBlobId()) == blobId) {
            return blobPiece.GetBSGroupId();
        }
    }
    UNIT_FAIL("blob " << blobId << " is not described");
    return 0;
}

////////////////////////////////////////////////////////////////////////////////

// Serves every base disk block as a fresh block filled with BaseDiskFill, so
// reads of the base disk need no blob storage.
class TFreshBaseDiskVolumeProxyActor final
    : public TActorBootstrapped<TFreshBaseDiskVolumeProxyActor>
{
private:
    const char BaseDiskFill;

public:
    explicit TFreshBaseDiskVolumeProxyActor(char baseDiskFill)
        : BaseDiskFill(baseDiskFill)
    {}

    void Bootstrap(const TActorContext& ctx)
    {
        Y_UNUSED(ctx);
        Become(&TThis::StateWork);
    }

private:
    STFUNC(StateWork)
    {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvVolume::TEvDescribeBlocksRequest, HandleDescribeBlocks);
            HFunc(TEvVolume::TEvGetUsedBlocksRequest, HandleGetUsedBlocks);
            HFunc(TEvVolumeProxy::TEvKeepAliveRequest, HandleKeepAlive);
            IgnoreFunc(TEvVolume::TEvMapBaseDiskIdToTabletId);
            IgnoreFunc(TEvVolume::TEvClearBaseDiskIdToTabletIdMapping);

            default:
                HandleUnexpectedEvent(
                    ev,
                    TBlockStoreComponents::VOLUME_PROXY,
                    __PRETTY_FUNCTION__);
                break;
        }
    }

    void HandleDescribeBlocks(
        const TEvVolume::TEvDescribeBlocksRequest::TPtr& ev,
        const TActorContext& ctx)
    {
        const auto& record = ev->Get()->Record;

        auto response =
            std::make_unique<TEvVolume::TEvDescribeBlocksResponse>();
        auto* freshBlocks = response->Record.AddFreshBlockRanges();
        freshBlocks->SetStartIndex(record.GetStartIndex());
        freshBlocks->SetBlocksCount(record.GetBlocksCount());
        freshBlocks->SetBlocksContent(
            GetBlocksContent(BaseDiskFill, record.GetBlocksCount()));

        ctx.Send(ev->Sender, response.release());
    }

    void HandleGetUsedBlocks(
        const TEvVolume::TEvGetUsedBlocksRequest::TPtr& ev,
        const TActorContext& ctx)
    {
        ctx.Send(
            ev->Sender,
            std::make_unique<TEvVolume::TEvGetUsedBlocksResponse>().release());
    }

    void HandleKeepAlive(
        const TEvVolumeProxy::TEvKeepAliveRequest::TPtr& ev,
        const TActorContext& ctx)
    {
        ctx.Send(
            ev->Sender,
            std::make_unique<TEvVolumeProxy::TEvKeepAliveResponse>().release());
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TPartitionCheckRangeTest)
{
    Y_UNIT_TEST(ShouldCheckIntegrityOfEachBlobBeforeReading)
    {
        auto runtime = PrepareTestActorRuntime(CheckRangeConfig());

        TPartitionClient partition(*runtime);
        partition.WaitReady();
        WriteBlobs(partition);

        const auto range = TBlockRange32::WithLength(0, RangeBlockCount);
        UNIT_ASSERT_VALUES_EQUAL(
            BlobCount,
            partition.DescribeBlocks(range)->Record.BlobPiecesSize());

        ui32 checkIntegrityRequests = 0;
        ui32 healthyResults = 0;
        std::optional<ui32> healthyResultsBeforeRead;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvBlobStorage::EvCheckIntegrity: {
                        ++checkIntegrityRequests;
                        break;
                    }
                    case TEvBlobStorage::EvCheckIntegrityResult: {
                        const auto* msg = event->Get<TCheckIntegrityResult>();
                        UNIT_ASSERT_C(
                            msg->Status == NKikimrProto::OK,
                            msg->Print(false));
                        UNIT_ASSERT_VALUES_EQUAL(
                            "PS_OK",
                            TCheckIntegrityResult::PlacementStatusToString(
                                msg->PlacementStatus));
                        UNIT_ASSERT_VALUES_EQUAL(
                            "DS_OK",
                            TCheckIntegrityResult::DataStatusToString(
                                msg->DataStatus));
                        ++healthyResults;
                        break;
                    }
                    case TEvService::EvReadBlocksLocalRequest: {
                        healthyResultsBeforeRead = healthyResults;
                        break;
                    }
                }
                return false;
            });

        const auto response = partition.CheckRange("id", 0, RangeBlockCount);

        UNIT_ASSERT_VALUES_EQUAL(BlobCount, checkIntegrityRequests);
        UNIT_ASSERT(healthyResultsBeforeRead);
        UNIT_ASSERT_VALUES_EQUAL(BlobCount, *healthyResultsBeforeRead);

        const auto& checksums = response->Record.GetDiskChecksums().GetData();
        UNIT_ASSERT_VALUES_EQUAL(RangeBlockCount, checksums.size());
        for (ui32 i = 0; i < RangeBlockCount; ++i) {
            UNIT_ASSERT_VALUES_EQUAL_C(
                BlockChecksum(BlobFill(i / BlobBlockCount)),
                checksums[i],
                "block " << i);
        }

        UNIT_ASSERT_VALUES_EQUAL(
            BlobCount,
            response->Record.GetIntegrityCheckedBlobCount());
        UNIT_ASSERT_VALUES_EQUAL(
            RangeBlockCount,
            response->Record.GetIntegrityCheckedBlockCount());
        UNIT_ASSERT_VALUES_EQUAL(0, response->Record.FailedBlobsSize());
    }

    Y_UNIT_TEST(ShouldFailWithoutReadingIfReferencedBlobIsLost)
    {
        auto runtime = PrepareTestActorRuntime(CheckRangeConfig());

        TPartitionClient partition(*runtime);
        partition.WaitReady();
        WriteBlobs(partition);

        std::optional<TLogoBlobID> lostBlobId;
        ui32 readRequests = 0;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvBlobStorage::EvCheckIntegrityResult: {
                        auto* msg = event->Get<TCheckIntegrityResult>();
                        if (!lostBlobId) {
                            lostBlobId = msg->Id;
                            msg->PlacementStatus =
                                TCheckIntegrityResult::PS_BLOB_IS_LOST;
                        }
                        break;
                    }
                    case TEvService::EvReadBlocksLocalRequest: {
                        ++readRequests;
                        break;
                    }
                }
                return false;
            });

        partition.SendCheckRangeRequest("id", 0, RangeBlockCount);
        const auto response = partition.RecvCheckRangeResponse();

        UNIT_ASSERT_VALUES_EQUAL_C(
            E_IO,
            response->GetStatus(),
            response->GetErrorReason());
        UNIT_ASSERT(lostBlobId);
        UNIT_ASSERT_STRING_CONTAINS(
            response->GetErrorReason(),
            "blob integrity check failed, Fail in ranges:\n [" +
                lostBlobId->ToString() + " PS_BLOB_IS_LOST DS_OK OK]");
        UNIT_ASSERT_VALUES_EQUAL(0, readRequests);

        const auto& record = response->Record;
        UNIT_ASSERT_VALUES_EQUAL(
            BlobCount,
            record.GetIntegrityCheckedBlobCount());
        UNIT_ASSERT_VALUES_EQUAL(
            RangeBlockCount,
            record.GetIntegrityCheckedBlockCount());
        UNIT_ASSERT_VALUES_EQUAL(1, record.FailedBlobsSize());
        const auto& failedBlob = record.GetFailedBlobs(0);
        UNIT_ASSERT_VALUES_EQUAL(
            lostBlobId->ToString(),
            failedBlob.GetBlobId());
        UNIT_ASSERT_VALUES_EQUAL(
            FindBSGroupId(partition, *lostBlobId),
            failedBlob.GetBSGroupId());
        UNIT_ASSERT_VALUES_EQUAL(
            "CHECK_RANGE_STAGE_INTEGRITY_CHECK",
            NProto::ECheckRangeStage_Name(failedBlob.GetStage()));
        UNIT_ASSERT_VALUES_EQUAL("OK", failedBlob.GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(
            "PS_BLOB_IS_LOST",
            failedBlob.GetPlacementStatus());
        UNIT_ASSERT_VALUES_EQUAL("DS_OK", failedBlob.GetDataStatus());
        UNIT_ASSERT_VALUES_EQUAL("", failedBlob.GetErrorReason());
    }

    Y_UNIT_TEST(ShouldRejectIfLostBlobIsNoLongerReferenced)
    {
        auto runtime = PrepareTestActorRuntime(CheckRangeConfig());

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto range = TBlockRange32::WithLength(0, BlobBlockCount);
        partition.WriteBlocks(range, 'a');

        ui32 describeRequests = 0;
        TAutoPtr<IEventHandle> heldReferenceCheck;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvBlobStorage::EvCheckIntegrityResult: {
                        auto* msg = event->Get<TCheckIntegrityResult>();
                        msg->PlacementStatus =
                            TCheckIntegrityResult::PS_BLOB_IS_LOST;
                        break;
                    }
                    case TEvVolume::EvDescribeBlocksRequest: {
                        const auto* msg =
                            event->Get<TEvVolume::TEvDescribeBlocksRequest>();
                        if (msg->Record.GetIgnoreBaseDisk() &&
                            ++describeRequests == 2)
                        {
                            heldReferenceCheck = event.Release();
                            return true;
                        }
                        break;
                    }
                }
                return false;
            });

        partition.SendCheckRangeRequest("id", 0, BlobBlockCount);

        TDispatchOptions options;
        options.CustomFinalCondition = [&]
        {
            return heldReferenceCheck.Get() != nullptr;
        };
        runtime->DispatchEvents(options);

        partition.WriteBlocks(range, 'b');
        partition.Compaction(0);

        runtime->Send(heldReferenceCheck.Release());
        const auto response = partition.RecvCheckRangeResponse();

        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            response->GetStatus(),
            response->GetErrorReason());
        UNIT_ASSERT_STRING_CONTAINS(
            response->GetErrorReason(),
            "range changed during check");
    }

    Y_UNIT_TEST(ShouldRejectIfBlobPlacementIsUnknown)
    {
        auto runtime = PrepareTestActorRuntime(CheckRangeConfig());

        TPartitionClient partition(*runtime);
        partition.WaitReady();
        WriteBlobs(partition);

        std::optional<TLogoBlobID> unknownBlobId;
        ui32 readRequests = 0;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvBlobStorage::EvCheckIntegrityResult: {
                        auto* msg = event->Get<TCheckIntegrityResult>();
                        if (!unknownBlobId) {
                            unknownBlobId = msg->Id;
                            msg->PlacementStatus =
                                TCheckIntegrityResult::PS_UNKNOWN;
                            msg->DataStatus = TCheckIntegrityResult::DS_UNKNOWN;
                        }
                        break;
                    }
                    case TEvService::EvReadBlocksLocalRequest: {
                        ++readRequests;
                        break;
                    }
                }
                return false;
            });

        partition.SendCheckRangeRequest("id", 0, RangeBlockCount);
        const auto response = partition.RecvCheckRangeResponse();

        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            response->GetStatus(),
            response->GetErrorReason());
        UNIT_ASSERT(unknownBlobId);
        UNIT_ASSERT_STRING_CONTAINS(
            response->GetErrorReason(),
            unknownBlobId->ToString() + " PS_UNKNOWN DS_UNKNOWN OK");
        UNIT_ASSERT_VALUES_EQUAL(0, readRequests);
    }

    Y_UNIT_TEST(ShouldReportOnlyReplyStatusIfIntegrityCheckIsNotDone)
    {
        auto runtime = PrepareTestActorRuntime(CheckRangeConfig());

        TPartitionClient partition(*runtime);
        partition.WaitReady();
        WriteBlobs(partition);

        std::optional<TLogoBlobID> rejectedBlobId;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() ==
                        TEvBlobStorage::EvCheckIntegrityResult &&
                    !rejectedBlobId)
                {
                    // A proxy-side rejection keeps the PS_OK and DS_OK
                    // defaults of a healthy result.
                    auto* msg = event->Get<TCheckIntegrityResult>();
                    rejectedBlobId = msg->Id;
                    msg->Status = NKikimrProto::ERROR;
                    msg->ErrorReason = "Simulated proxy error";
                }
                return false;
            });

        partition.SendCheckRangeRequest("id", 0, RangeBlockCount);
        const auto response = partition.RecvCheckRangeResponse();

        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            response->GetStatus(),
            response->GetErrorReason());
        UNIT_ASSERT(rejectedBlobId);
        UNIT_ASSERT_STRING_CONTAINS(
            response->GetErrorReason(),
            "[" + rejectedBlobId->ToString() +
                " ERROR: Simulated proxy error]");

        const auto& record = response->Record;
        UNIT_ASSERT_VALUES_EQUAL(1, record.FailedBlobsSize());
        const auto& failedBlob = record.GetFailedBlobs(0);
        UNIT_ASSERT_VALUES_EQUAL(
            rejectedBlobId->ToString(),
            failedBlob.GetBlobId());
        UNIT_ASSERT_VALUES_EQUAL("ERROR", failedBlob.GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(
            "Simulated proxy error",
            failedBlob.GetErrorReason());
        UNIT_ASSERT_VALUES_EQUAL("", failedBlob.GetPlacementStatus());
        UNIT_ASSERT_VALUES_EQUAL("", failedBlob.GetDataStatus());
    }

    Y_UNIT_TEST(ShouldCheckOnlyOwnBlobsOfOverlayDisk)
    {
        constexpr char OverlayFill = 'o';
        constexpr char BaseDiskFill = 'b';

        auto runtime = PrepareTestActorRuntime(
            CheckRangeConfig(),
            1024,   // blockCount
            {},     // channelsCount
            {.DiskId = "overlay-disk",
             .BaseDiskId = "base-disk",
             .BaseDiskCheckpointId = "checkpoint",
             .TabletId = TestTabletId,
             .BaseTabletId = TestTabletId2},
            std::make_unique<TFreshBaseDiskVolumeProxyActor>(BaseDiskFill));

        TPartitionClient partition(*runtime);
        partition.WaitReady();
        partition.WriteBlocks(
            TBlockRange32::WithLength(0, BlobBlockCount),
            OverlayFill);

        TVector<TLogoBlobID> checkedBlobIds;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() == TEvBlobStorage::EvCheckIntegrity)
                {
                    checkedBlobIds.push_back(
                        event->Get<TEvBlobStorage::TEvCheckIntegrity>()->Id);
                }
                return false;
            });

        const ui32 rangeBlockCount = 2 * BlobBlockCount;
        const auto response = partition.CheckRange("id", 0, rangeBlockCount);

        UNIT_ASSERT_VALUES_EQUAL(1, checkedBlobIds.size());
        UNIT_ASSERT_VALUES_EQUAL(TestTabletId, checkedBlobIds[0].TabletID());

        const auto& checksums = response->Record.GetDiskChecksums().GetData();
        UNIT_ASSERT_VALUES_EQUAL(rangeBlockCount, checksums.size());
        for (ui32 i = 0; i < rangeBlockCount; ++i) {
            const char expectedFill =
                i < BlobBlockCount ? OverlayFill : BaseDiskFill;
            UNIT_ASSERT_VALUES_EQUAL_C(
                BlockChecksum(expectedFill),
                checksums[i],
                "block " << i);
        }

        UNIT_ASSERT_VALUES_EQUAL(
            1,
            response->Record.GetIntegrityCheckedBlobCount());
        UNIT_ASSERT_VALUES_EQUAL(
            BlobBlockCount,
            response->Record.GetIntegrityCheckedBlockCount());
    }

    Y_UNIT_TEST(ShouldReportFailedBlobReadAfterCleanIntegrityCheck)
    {
        auto runtime = PrepareTestActorRuntime(CheckRangeConfig());

        TPartitionClient partition(*runtime);
        partition.WaitReady();
        partition.WriteBlocks(
            TBlockRange32::WithLength(0, BlobBlockCount),
            'a');

        ui32 unhealthyIntegrityResults = 0;
        std::optional<TLogoBlobID> failedBlobId;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvBlobStorage::EvCheckIntegrityResult: {
                        const auto* msg = event->Get<TCheckIntegrityResult>();
                        if (msg->Status != NKikimrProto::OK ||
                            msg->PlacementStatus !=
                                TCheckIntegrityResult::PS_OK ||
                            msg->DataStatus != TCheckIntegrityResult::DS_OK)
                        {
                            ++unhealthyIntegrityResults;
                        }
                        break;
                    }
                    case TEvBlobStorage::EvGetResult: {
                        auto* msg = event->Get<TEvBlobStorage::TEvGetResult>();
                        UNIT_ASSERT(msg->ResponseSz);
                        failedBlobId = msg->Responses[0].Id;
                        msg->Status = NKikimrProto::ERROR;
                        msg->ErrorReason = "Simulated read error";
                        break;
                    }
                }
                return false;
            });

        partition.SendCheckRangeRequest("id", 0, BlobBlockCount);
        const auto response = partition.RecvCheckRangeResponse();

        UNIT_ASSERT_VALUES_EQUAL(0, unhealthyIntegrityResults);
        UNIT_ASSERT(failedBlobId);
        UNIT_ASSERT_C(
            FAILED(response->GetStatus()),
            response->GetErrorReason());

        const auto& record = response->Record;
        UNIT_ASSERT_VALUES_EQUAL(1, record.GetIntegrityCheckedBlobCount());
        UNIT_ASSERT_VALUES_EQUAL(
            BlobBlockCount,
            record.GetIntegrityCheckedBlockCount());
        UNIT_ASSERT_VALUES_EQUAL(1, record.FailedBlobsSize());
        const auto& failedBlob = record.GetFailedBlobs(0);
        UNIT_ASSERT_VALUES_EQUAL(
            failedBlobId->ToString(),
            failedBlob.GetBlobId());
        UNIT_ASSERT_VALUES_EQUAL(
            FindBSGroupId(partition, *failedBlobId),
            failedBlob.GetBSGroupId());
        UNIT_ASSERT_VALUES_EQUAL(
            "CHECK_RANGE_STAGE_READ",
            NProto::ECheckRangeStage_Name(failedBlob.GetStage()));
        UNIT_ASSERT_VALUES_EQUAL("", failedBlob.GetStatus());
        UNIT_ASSERT_VALUES_EQUAL("", failedBlob.GetPlacementStatus());
        UNIT_ASSERT_VALUES_EQUAL("", failedBlob.GetDataStatus());
        UNIT_ASSERT_VALUES_EQUAL(
            "Simulated read error",
            failedBlob.GetErrorReason());
        UNIT_ASSERT_VALUES_EQUAL(
            "Simulated read error, Fail in ranges:\n [" +
                failedBlobId->ToString() + "]",
            response->GetErrorReason());
    }

    Y_UNIT_TEST(ShouldNotRestartTabletOnBlobReadErrors)
    {
        auto config = CheckRangeConfig();
        config.SetMaxReadBlobErrorsBeforeSuicide(5);
        auto runtime = PrepareTestActorRuntime(config);

        TPartitionClient partition(*runtime);
        partition.WaitReady();
        partition.WriteBlocks(
            TBlockRange32::WithLength(0, BlobBlockCount),
            'a');

        bool tabletDead = false;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvBlobStorage::EvGetResult: {
                        // A restarted tablet must load its state, otherwise
                        // the test hangs instead of failing.
                        if (!tabletDead) {
                            auto* msg =
                                event->Get<TEvBlobStorage::TEvGetResult>();
                            msg->Status = NKikimrProto::ERROR;
                        }
                        break;
                    }
                    case TEvTablet::EvTabletDead: {
                        tabletDead = true;
                        break;
                    }
                }
                return false;
            });

        for (ui32 i = 0; i < config.GetMaxReadBlobErrorsBeforeSuicide(); ++i) {
            partition.SendCheckRangeRequest("id", 0, BlobBlockCount);
            const auto response = partition.RecvCheckRangeResponse();
            UNIT_ASSERT_C(
                FAILED(response->GetStatus()),
                response->GetErrorReason());
            UNIT_ASSERT_STRING_CONTAINS(
                response->GetErrorReason(),
                "Fail in ranges");
        }

        UNIT_ASSERT(!tabletDead);
    }

    Y_UNIT_TEST(ShouldDetectStoredBlockChecksumMismatch)
    {
        auto config = CheckRangeConfig();
        config.SetCheckBlockChecksumsInBlobsUponRead(false);
        auto runtime = PrepareTestActorRuntime(config);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto range = TBlockRange32::WithLength(0, BlobBlockCount);
        partition.WriteBlocks(range, 'a');

        runtime->SetEventFilter(
            [](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() == TEvBlobStorage::EvGetResult) {
                    auto* msg = event->Get<TEvBlobStorage::TEvGetResult>();
                    for (ui32 i = 0; i < msg->ResponseSz; ++i) {
                        auto& buffer = msg->Responses[i].Buffer;
                        buffer = TRope(TString(buffer.size(), 'x'));
                    }
                }
                return false;
            });

        {
            TVector<TString> blocks;
            auto sglist = ResizeBlocks(
                blocks,
                range.Size(),
                TString::TUninitialized(DefaultBlockSize));
            partition.SendReadBlocksLocalRequest(range, std::move(sglist));
            const auto response = partition.RecvReadBlocksLocalResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
        }

        partition.SendCheckRangeRequest("id", 0, BlobBlockCount);
        const auto response = partition.RecvCheckRangeResponse();

        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            response->GetStatus(),
            response->GetErrorReason());
        UNIT_ASSERT_STRING_CONTAINS(
            response->GetErrorReason(),
            "block digest mismatch");
    }

    Y_UNIT_TEST(ShouldReadAsyncWithoutRestartsForBackgroundReadBlocksRequest)
    {
        auto config = CheckRangeConfig();
        config.SetMaxReadBlobErrorsBeforeSuicide(5);
        auto runtime = PrepareTestActorRuntime(config);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto range = TBlockRange32::WithLength(0, BlobBlockCount);
        partition.WriteBlocks(range, 'a');

        TVector<NKikimrBlobStorage::EGetHandleClass> getHandleClasses;
        bool tabletDead = false;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvBlobStorage::EvGet: {
                        getHandleClasses.push_back(
                            event->Get<TEvBlobStorage::TEvGet>()
                                ->GetHandleClass);
                        break;
                    }
                    case TEvBlobStorage::EvGetResult: {
                        // A restarted tablet must load its state, otherwise
                        // the test hangs instead of failing.
                        if (!tabletDead) {
                            auto* msg =
                                event->Get<TEvBlobStorage::TEvGetResult>();
                            msg->Status = NKikimrProto::ERROR;
                        }
                        break;
                    }
                    case TEvTablet::EvTabletDead: {
                        tabletDead = true;
                        break;
                    }
                }
                return false;
            });

        for (ui32 i = 0; i < config.GetMaxReadBlobErrorsBeforeSuicide(); ++i) {
            // Linked disk migration reads a YDB-based leader this way.
            auto request = partition.CreateReadBlocksRequest(range);
            request->Record.MutableHeaders()->SetIsBackgroundRequest(true);
            partition.SendToPipe(std::move(request));

            const auto response = partition.RecvReadBlocksResponse();
            UNIT_ASSERT_C(
                FAILED(response->GetStatus()),
                response->GetErrorReason());
        }

        UNIT_ASSERT(!tabletDead);
        UNIT_ASSERT(!getHandleClasses.empty());
        for (const auto handleClass: getHandleClasses) {
            UNIT_ASSERT_VALUES_EQUAL(
                "AsyncRead",
                NKikimrBlobStorage::EGetHandleClass_Name(handleClass));
        }
    }
}

}   // namespace NCloud::NBlockStore::NStorage::NPartition
