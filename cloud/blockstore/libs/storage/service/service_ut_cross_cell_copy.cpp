#include "service_ut_link.h"

#include <cloud/blockstore/libs/storage/api/cell_proxy.h>
#include <cloud/blockstore/libs/storage/core/config.h>
#include <cloud/blockstore/libs/storage/core/proto_helpers.h>
#include <cloud/blockstore/libs/storage/testlib/test_runtime.h>
#include <cloud/blockstore/libs/storage/volume/actors/follower_disk_actor.h>
#include <cloud/blockstore/libs/storage/volume/actors/volume_as_partition_actor.h>
#include <cloud/blockstore/libs/storage/volume/model/helpers.h>

#include <contrib/ydb/core/testlib/tablet_helpers.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

namespace {

NProto::TStorageServiceConfig MakeCopyConfig()
{
    NProto::TStorageServiceConfig config;
    config.SetUseDirectCopyRange(false);
    auto* bandwidth = config.AddLinkedDiskFillBandwidth();
    bandwidth->SetReadBandwidth(64 * 1024 * 1024);
    bandwidth->SetWriteBandwidth(64 * 1024 * 1024);
    bandwidth->SetReadIoDepth(1);
    bandwidth->SetWriteIoDepth(1);
    return config;
}

struct TCopyCells: TLinkStatusFixture
{
    TCopyCells()
        : TLinkStatusFixture(MakeCopyConfig())
    {
        auto previous = Runtime.SetRegistrationObserverFunc({});
        Runtime.SetRegistrationObserverFunc(
            [previous = std::move(previous)](
                TTestActorRuntimeBase& runtime,
                const TActorId& parent,
                const TActorId& actor)
            {
                if (previous) {
                    previous(runtime, parent, actor);
                }
                auto* instance = runtime.FindActor(actor);
                if (dynamic_cast<TFollowerDiskActor*>(instance) ||
                    dynamic_cast<TVolumeAsPartitionActor*>(instance))
                {
                    runtime.EnableScheduleForActor(actor);
                }
            });
        auto scheduled = Runtime.SetScheduledEventFilter({});
        Runtime.SetScheduledEventFilter(
            [scheduled = std::move(scheduled)](
                TTestActorRuntimeBase& runtime,
                TAutoPtr<IEventHandle>& event,
                TDuration delay,
                TInstant& deadline)
            {
                if (event->GetTypeRewrite() == TEvCellProxy::EvExecuteActionRequest &&
                    event->Get<TEvCellProxy::TEvExecuteActionRequest>()
                            ->Record.GetAction() == "destroylinksource")
                {
                    return false;
                }
                return scheduled && scheduled(runtime, event, delay, deadline);
            });
    }

    void CreatePair(const TString& source, const TString& target, ui32 blocks)
    {
        A.CreateVolume(source, blocks);
        B.CreateVolume(target, blocks);
        B.AddTags(target, TVector{MakeTag("source-disk-id", "cell-a/" + source)});
    }

    std::unique_ptr<IEventHandle> StartAndHoldCopy(
        const TString& source,
        const TString& target)
    {
        return HoldMatchingRequest(
            [](IEventHandle& event) -> bool
            {
                switch (event.GetTypeRewrite()) {
                    case TEvService::EvWriteBlocksLocalRequest:
                        return !event.Get<TEvService::TEvWriteBlocksLocalRequest>()
                            ->Record.GetHeaders().GetCopyLinkUUID().empty();
                    case TEvService::EvZeroBlocksRequest:
                        return !event.Get<TEvService::TEvZeroBlocksRequest>()
                            ->Record.GetHeaders().GetCopyLinkUUID().empty();
                    default:
                        return false;
                }
            },
            [&] { A.CreateVolumeLink(source, target, "cell-b"); });
    }

    void CheckTargetBlock(
        const TString& diskId,
        const TString& session,
        ui32 index,
        char expected)
    {
        const auto response = B.ReadBlocks(diskId, index, session);
        const auto& blocks = response->Record.GetBlocks();
        UNIT_ASSERT_VALUES_EQUAL(1, blocks.BuffersSize());
        const auto& data = blocks.GetBuffers(0);
        // Zero blocks can be represented by an empty buffer.
        if (expected || !data.empty()) {
            UNIT_ASSERT_VALUES_EQUAL(GetBlockContent(expected), data);
        }
    }

    void WaitForCopy(const TString& source, const TString& target)
    {
        for (ui32 attempt = 0;; ++attempt) {
            const auto status = Status(source, target);
            if (status.GetStatus() == NProto::LINK_STATUS_COMPLETED) {
                return;
            }
            UNIT_ASSERT_C(
                attempt < 40 && status.GetStatus() != NProto::LINK_STATUS_ERROR,
                status.ShortDebugString());
            Runtime.AdvanceCurrentTime(TDuration::Seconds(2));
            Runtime.DispatchEvents(TDispatchOptions(), TDuration::MilliSeconds(10));
        }
    }
};

enum class ECopySourceMount
{
    Mounted,
    Unmounted,
    NeverMounted,
};

void CopyAndReadBack(const TString& source, const TString& target,
                     ECopySourceMount mount = ECopySourceMount::Mounted)
{
    TCopyCells cells;
    cells.CreatePair(source, target, 128);
    if (mount != ECopySourceMount::NeverMounted) {
        const auto mounted = cells.A.MountVolume(source);
        const auto session = mounted->Record.GetSessionId();
        cells.A.WriteBlocks(source, TBlockRange64::MakeOneBlock(0), session,
                             'a');
        cells.A.WriteBlocks(source, TBlockRange64::MakeOneBlock(63), session,
                             'z');
        cells.A.ZeroBlocks(source, 1, session);
        if (mount == ECopySourceMount::Unmounted) {
            cells.A.UnmountVolume(source, session);
        }
    }
    cells.A.CreateVolumeLink(source, target, "cell-b");

    cells.WaitForCopy(source, target);
    cells.A.SendDescribeVolumeRequest(source);
    const auto gone = cells.A.RecvDescribeVolumeResponse();
    UNIT_ASSERT(IsNotFoundSchemeShardError(gone->GetError()));
    const auto targetMount = cells.B.MountVolume(target);
    UNIT_ASSERT(!targetMount->Record.GetVolume().GetPrincipalDiskId());
    const auto targetSession = targetMount->Record.GetSessionId();
    const bool empty = mount == ECopySourceMount::NeverMounted;
    cells.CheckTargetBlock(target, targetSession, 0, empty ? 0 : 'a');
    cells.CheckTargetBlock(target, targetSession, 63, empty ? 0 : 'z');
}

void CheckCrossCellUnmountDuringCopy(bool reboot)
{
    TCopyCells cells;
    cells.CreatePair("source", "target", 128);
    const auto mounted = cells.A.MountVolume("source");
    const auto session = mounted->Record.GetSessionId();
    cells.A.WriteBlocks("source", TBlockRange64::MakeOneBlock(0), session,
                         'a');
    const auto tabletId = cells.SourceTabletId("source");
    auto held = cells.StartAndHoldCopy("source", "target");
    cells.A.UnmountVolume("source", session);
    if (reboot) {
        held.reset();   // Lose the old request while restarting its owner.
        NKikimr::RebootTablet(
            cells.Runtime,
            tabletId,
            cells.A.GetSender(),
            cells.NodeA);
    } else {
        cells.Runtime.SendAsync(held.release(), cells.NodeB);
    }
    cells.WaitForCopy("source", "target");
    const auto targetMount = cells.B.MountVolume("target");
    cells.CheckTargetBlock("target", targetMount->Record.GetSessionId(), 0, 'a');
}

}   // namespace

Y_UNIT_TEST_SUITE(TCrossCellCopyTest)
{
    Y_UNIT_TEST(ShouldCopyAndDeleteSourceWithSameDiskId)
    {
        CopyAndReadBack("disk", "disk");
    }

    Y_UNIT_TEST(ShouldCopyAndDeleteSourceWithDifferentDiskIds)
    {
        CopyAndReadBack("source-copy", "target");
    }

    Y_UNIT_TEST(ShouldMirrorForegroundWritesAndZeroesDuringCopy)
    {
        TCopyCells cells;
        cells.CreatePair("disk", "disk", 4096);
        const auto mounted = cells.A.MountVolume("disk");
        const auto session = mounted->Record.GetSessionId();
        cells.A.WriteBlocks("disk", TBlockRange64::MakeOneBlock(3000), session,
                             'a');
        cells.A.WriteBlocks("disk", TBlockRange64::MakeOneBlock(3001), session,
                             'b');
        auto held = cells.StartAndHoldCopy("disk", "disk");
        // These blocks are outside the first migration range. Their mirror
        // writes must reach the destination while that range is still in
        // flight.
        cells.A.WriteBlocks("disk", TBlockRange64::MakeOneBlock(3000), session,
                             'f');
        cells.A.ZeroBlocks("disk", 3001, session);
        cells.Runtime.SendAsync(held.release(), cells.NodeB);
        cells.WaitForCopy("disk", "disk");
        const auto targetMount = cells.B.MountVolume("disk");
        const auto targetSession = targetMount->Record.GetSessionId();
        cells.CheckTargetBlock("disk", targetSession, 3000, 'f');
        cells.CheckTargetBlock("disk", targetSession, 3001, 0);
    }

    Y_UNIT_TEST(ShouldCopyAfterSourceUnmount)
    {
        CopyAndReadBack("source", "target", ECopySourceMount::Unmounted);
    }

    Y_UNIT_TEST(ShouldCopyNeverMountedSource)
    {
        CopyAndReadBack("source", "target", ECopySourceMount::NeverMounted);
    }

    Y_UNIT_TEST(ShouldContinueCrossCellCopyWhenLastClientUnmounts)
    {
        CheckCrossCellUnmountDuringCopy(false);
    }

    Y_UNIT_TEST(ShouldResumeCrossCellCopyAfterUnmountedSourceReboot)
    {
        CheckCrossCellUnmountDuringCopy(true);
    }

    Y_UNIT_TEST(ShouldPreserveOverlayAcrossCellsWithDifferentBaseIds)
    {
        TCopyCells cells;
        auto create =
            [](TServiceClient& service, const TString& base, bool target)
        {
            service.CreateVolume(base, 1024, DefaultBlockSize, "", "",
                                 NCloud::NProto::STORAGE_MEDIA_SSD);
            const auto sid = service.MountVolume(base)->Record.GetSessionId();
            service.WriteBlocks(base, TBlockRange64::WithLength(0, 8), sid,
                                'b');
            service.CreateCheckpoint(base, "image");
            service.UnmountVolume(base, sid);

            auto request = service.CreateCreateVolumeRequest("disk", 1024);
            request->Record.SetStorageMediaKind(NProto::STORAGE_MEDIA_SSD);
            request->Record.SetBaseDiskId(base);
            request->Record.SetBaseDiskCheckpointId("image");
            if (target) {
                request->Record.SetTagsStr(
                    MakeTag("source-disk-id", "cell-a/disk"));
            }
            service.SendRequest(MakeStorageServiceId(), std::move(request));
            const auto result = service.RecvCreateVolumeResponse();
            UNIT_ASSERT_C(!HasError(result->GetError()),
                          result->GetErrorReason());
        };
        create(cells.A, "base-a", false);
        create(cells.B, "base-b", true);

        // Only two blocks belong to the overlay, including an explicit zero.
        const auto session =
            cells.A.MountVolume("disk")->Record.GetSessionId();
        cells.A.WriteBlocks("disk", TBlockRange64::MakeOneBlock(1), session,
                             'x');
        cells.A.ZeroBlocks("disk", 3, session);
        cells.A.CreateVolumeLink("disk", "disk", "cell-b");
        cells.WaitForCopy("disk", "disk");

        const auto description = cells.B.DescribeVolume("disk", true);
        const auto& volume = description->Record.GetVolume();
        UNIT_ASSERT_VALUES_EQUAL("base-b", volume.GetBaseDiskId());
        UNIT_ASSERT_VALUES_EQUAL("image", volume.GetBaseDiskCheckpointId());

        const auto target = cells.B.MountVolume("disk")->Record.GetSessionId();
        auto read = cells.B.CreateReadBlocksRequest("disk", 0, target);
        read->Record.SetBlocksCount(8);
        cells.B.SendRequest(MakeStorageServiceId(), std::move(read));
        const auto result = cells.B.RecvReadBlocksResponse();
        UNIT_ASSERT_C(!HasError(result->GetError()), result->GetErrorReason());
        const auto& blocks = result->Record.GetBlocks().GetBuffers();
        UNIT_ASSERT_VALUES_EQUAL(8, blocks.size());
        for (ui32 i = 0; i < 8; ++i) {
            const char expected = i == 1 ? 'x' : (i == 3 ? 0 : 'b');
            if (i == 3 && blocks[i].empty()) {
                continue;
            }
            UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, expected),
                                     blocks[i]);
        }

        // Reading correct bytes alone would also pass for a flattened copy.
        auto changed = cells.B.CreateGetChangedBlocksRequest("disk", 0, 8);
        changed->Record.SetIgnoreBaseDisk(true);
        cells.B.SendRequest(MakeStorageServiceId(), std::move(changed));
        const auto mask = cells.B.RecvGetChangedBlocksResponse();
        UNIT_ASSERT_C(!HasError(mask->GetError()), mask->GetErrorReason());
        UNIT_ASSERT_VALUES_EQUAL(TString(1, '\x0a'), mask->Record.GetMask());
    }
}

}   // namespace NCloud::NBlockStore::NStorage
