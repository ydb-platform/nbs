#include "part_ut.h"

#include <cloud/blockstore/libs/storage/partition_common/events_private.h>
#include <cloud/blockstore/libs/storage/testlib/part_client.h>
#include <cloud/blockstore/libs/storage/testlib/test_env.h>

#include <cloud/storage/core/libs/common/sglist_test.h>

#include <contrib/ydb/core/base/blobstorage.h>
#include <contrib/ydb/core/base/tablet.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/size_literals.h>

namespace NCloud::NBlockStore::NStorage::NPartition {

using namespace NActors;
using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui32 BlobBlockCount = 256;

NProto::TStorageServiceConfig CheckRangeConfig()
{
    auto config = DefaultConfig();
    config.SetWriteBlobThreshold(100_KB);
    return config;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TPartitionCheckRangeTest)
{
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

    Y_UNIT_TEST(ShouldNotCalculateChecksumsPastPrefixWithBlockChecksums)
    {
        auto config = CheckRangeConfig();
        config.SetDiskPrefixLengthWithBlockChecksumsInBlobs(
            BlobBlockCount * DefaultBlockSize);
        auto runtime = PrepareTestActorRuntime(config);

        TPartitionClient partition(*runtime);
        partition.WaitReady();

        const auto rangePastPrefix =
            TBlockRange32::WithLength(BlobBlockCount, BlobBlockCount);
        partition.WriteBlocks(rangePastPrefix, 'a');

        ui32 readBlobRequestCount = 0;
        ui32 checksummedReadBlobRequestCount = 0;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                using TReadBlobRequest =
                    TEvPartitionCommonPrivate::TEvReadBlobRequest;

                if (event->GetTypeRewrite() ==
                    TEvPartitionCommonPrivate::EvReadBlobRequest)
                {
                    ++readBlobRequestCount;
                    const auto* msg = event->Get<TReadBlobRequest>();
                    if (msg->ShouldCalculateChecksums) {
                        ++checksummedReadBlobRequestCount;
                    }
                }
                return false;
            });

        partition.CheckRange(
            "id",
            rangePastPrefix.Start,
            rangePastPrefix.Size());

        UNIT_ASSERT_VALUES_UNEQUAL(0, readBlobRequestCount);
        UNIT_ASSERT_VALUES_EQUAL(0, checksummedReadBlobRequestCount);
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
