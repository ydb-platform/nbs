#include "copy_overlay_range.h"
#include "part_nonrepl_events_private.h"

#include <cloud/blockstore/libs/common/request_checksum_helpers.h>
#include <cloud/blockstore/libs/diagnostics/block_digest.h>
#include <cloud/blockstore/libs/storage/api/service.h>
#include <cloud/blockstore/libs/storage/volume/volume_events_private.h>

#include <contrib/ydb/core/testlib/basics/runtime.h>
#include <contrib/ydb/core/testlib/tablet_helpers.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/strbuf.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;
using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TCopyRangeEnv
{
    static constexpr ui32 BlockSize = 4096;

    TTestBasicRuntime Runtime;
    TActorId Owner;
    TActorId Source;
    TActorId Target;
    TActorId Volume;

    TCopyRangeEnv()
    {
        SetupTabletServices(Runtime);
        Owner = Runtime.AllocateEdgeActor();
        Source = Runtime.AllocateEdgeActor();
        Target = Runtime.AllocateEdgeActor();
        Volume = Runtime.AllocateEdgeActor();
    }

    void Start(bool assignRequestId = false)
    {
        auto actor = CreateCopyOverlayRangeActor(
            CreateRequestInfo(Owner, 0, MakeIntrusive<TCallContext>()),
            TCopyOverlayRangeParams{
                .DiskId = "source",
                .BlockSize = BlockSize,
                .Range = TBlockRange64::WithLength(16, 8),
                .Source = Source,
                .Target = Target,
                .WriterClientId = "writer",
                .BlockDigestGenerator = CreateBlockDigestGeneratorStub(),
                .VolumeActorId = Volume,
                .AssignVolumeRequestId = assignRequestId,
                .OverlaySourceVolumeActorId = Volume});
        Runtime.Register(actor.release());
    }

    template <typename TEvent>
    typename TEvent::TPtr Grab(const TActorId& actor)
    {
        return Runtime.GrabEdgeEventRethrow<TEvent>(actor);
    }

    template <typename TRequest, typename TResponse>
    void Reply(
        const typename TRequest::TPtr& request,
        const TActorId& sender,
        std::unique_ptr<TResponse> response)
    {
        Runtime.Send(new IEventHandle(
            request->Sender,
            sender,
            response.release(),
            0,
            request->Cookie));
    }

    void ReplyMask(TString mask)
    {
        auto request = Grab<TEvService::TEvGetChangedBlocksRequest>(Volume);
        const auto& record = request->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL("source", record.GetDiskId());
        UNIT_ASSERT_VALUES_EQUAL(16, record.GetStartIndex());
        UNIT_ASSERT_VALUES_EQUAL(8, record.GetBlocksCount());
        UNIT_ASSERT(record.GetIgnoreBaseDisk());
        UNIT_ASSERT(!record.GetLowCheckpointId());
        UNIT_ASSERT(!record.GetHighCheckpointId());
        auto response =
            std::make_unique<TEvService::TEvGetChangedBlocksResponse>();
        response->Record.SetMask(std::move(mask));
        Reply<TEvService::TEvGetChangedBlocksRequest>(
            request,
            Volume,
            std::move(response));
    }

    void ReplyRead(ui64 start, const TVector<TString>& blocks)
    {
        auto request = Grab<TEvService::TEvReadBlocksRequest>(Source);
        UNIT_ASSERT_VALUES_EQUAL(start, request->Get()->Record.GetStartIndex());
        UNIT_ASSERT_VALUES_EQUAL(
            blocks.size(),
            request->Get()->Record.GetBlocksCount());
        auto response = std::make_unique<TEvService::TEvReadBlocksResponse>();
        for (const auto& block: blocks) {
            response->Record.MutableBlocks()->AddBuffers(block);
        }
        *response->Record.MutableChecksum() =
            CalculateChecksum(response->Record.GetBlocks(), BlockSize);
        Reply<TEvService::TEvReadBlocksRequest>(
            request,
            Source,
            std::move(response));
    }

    void ReplyRequestId(ui64 id)
    {
        auto request =
            Grab<TEvVolumePrivate::TEvTakeVolumeRequestIdRequest>(Volume);
        Reply<TEvVolumePrivate::TEvTakeVolumeRequestIdRequest>(
            request,
            Volume,
            std::make_unique<TEvVolumePrivate::TEvTakeVolumeRequestIdResponse>(
                id));
    }

    void CheckWrite(
        ui64 start,
        TStringBuf fills,
        ui64 requestId = 0,
        NProto::TError error = {})
    {
        auto request = Grab<TEvService::TEvWriteBlocksRequest>(Target);
        const auto& record = request->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(start, record.GetStartIndex());
        UNIT_ASSERT_VALUES_EQUAL(
            fills.size(),
            record.GetBlocks().BuffersSize());
        for (size_t i = 0; i < fills.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(
                TString(BlockSize, fills[i]),
                record.GetBlocks().GetBuffers(i));
        }
        UNIT_ASSERT_VALUES_EQUAL(
            requestId,
            record.GetHeaders().GetVolumeRequestId());
        UNIT_ASSERT_VALUES_EQUAL(1, record.ChecksumsSize());
        const auto checksum = CalculateChecksum(record.GetBlocks(), BlockSize);
        UNIT_ASSERT_VALUES_EQUAL(
            checksum.GetChecksum(),
            record.GetChecksums(0).GetChecksum());
        UNIT_ASSERT_VALUES_EQUAL(
            checksum.GetByteCount(),
            record.GetChecksums(0).GetByteCount());
        Reply<TEvService::TEvWriteBlocksRequest>(
            request,
            Target,
            std::make_unique<TEvService::TEvWriteBlocksResponse>(
                std::move(error)));
    }

    void CheckDone(ui32 errorCode = S_OK)
    {
        auto response =
            Grab<TEvNonreplPartitionPrivate::TEvRangeMigrated>(Owner);
        UNIT_ASSERT_VALUES_EQUAL(
            errorCode,
            response->Get()->GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(16, response->Get()->Range.Start);
        UNIT_ASSERT_VALUES_EQUAL(8, response->Get()->Range.Size());
        // Inherited blocks are unknown to this worker, even if all owned ones
        // are zero. Do not mark the whole virtual range as zero.
        UNIT_ASSERT(!response->Get()->AllZeroes);
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TOverlayCopyRangeTest)
{
    Y_UNIT_TEST(ShouldSkipHolesAndPreserveExplicitZeroes)
    {
        TCopyRangeEnv env;
        env.Start(true);
        // Blocks 17 and 18 are contiguous, followed by a hole and block 21.
        // Block 18 overrides the base with a zero.
        env.ReplyMask(TString(1, '\x26'));
        env.ReplyRequestId(101);
        env.ReplyRead(17, {TString(env.BlockSize, 'a'), TString{}});
        env.CheckWrite(17, TStringBuf("a\0", 2), 101);
        env.ReplyRequestId(102);
        env.ReplyRead(21, {TString(env.BlockSize, 'b')});
        env.CheckWrite(21, "b", 102);
        env.CheckDone();
    }

    Y_UNIT_TEST(ShouldNotTransferPayloadForEmptyOverlay)
    {
        TCopyRangeEnv env;
        ui32 payloadRequests = 0;
        env.Runtime.SetEventFilter(
            [&](auto&, auto& event)
            {
                if (event->Recipient == env.Source ||
                    event->Recipient == env.Target)
                {
                    ++payloadRequests;
                }
                return false;
            });
        env.Start();
        // An all-zero mask describes a range inherited entirely from the base.
        env.ReplyMask(TString(1, 0));
        env.CheckDone();
        UNIT_ASSERT_VALUES_EQUAL(0, payloadRequests);
    }

    Y_UNIT_TEST(ShouldRejectMalformedOwnershipMask)
    {
        TCopyRangeEnv env;
        env.Start();
        // The eight-block range requires one mask byte. Return none.
        env.ReplyMask({});
        env.CheckDone(E_IO);
    }

    Y_UNIT_TEST(ShouldReportSubrangeWriteFailureForWholeRange)
    {
        TCopyRangeEnv env;
        env.Start();
        // Copy the first subrange before injecting a failure in the second.
        env.ReplyMask(TString(1, '\x05'));
        env.ReplyRead(16, {TString(env.BlockSize, 'a')});
        env.CheckWrite(16, "a");
        env.ReplyRead(18, {TString(env.BlockSize, 'b')});
        env.CheckWrite(18, "b", 0, MakeError(E_REJECTED, "try again"));
        // Report the error for the original range so it can be retried.
        env.CheckDone(E_REJECTED);
    }
}

}   // namespace NCloud::NBlockStore::NStorage
