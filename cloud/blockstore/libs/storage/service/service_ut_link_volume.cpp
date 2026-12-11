#include "service_ut.h"

#include <cloud/blockstore/libs/storage/api/cell_proxy.h>
#include <cloud/blockstore/libs/storage/api/ss_proxy.h>
#include <cloud/blockstore/libs/storage/api/volume.h>
#include <cloud/blockstore/libs/storage/api/volume_proxy.h>
#include <cloud/blockstore/libs/storage/core/config.h>
#include <cloud/blockstore/libs/storage/core/proto_helpers.h>
#include <cloud/blockstore/libs/storage/testlib/cell_manager_mock.h>
#include <cloud/blockstore/libs/storage/testlib/test_runtime.h>
#include <cloud/blockstore/libs/storage/volume/model/helpers.h>
#include <cloud/blockstore/libs/storage/volume/volume_events_private.h>
#include <cloud/blockstore/libs/ydbstats/ydbstats.h>
#include <cloud/blockstore/private/api/protos/checkpoints.pb.h>
#include <cloud/blockstore/private/api/protos/volume.pb.h>

#include <contrib/ydb/core/testlib/tablet_helpers.h>

#include <util/generic/algorithm.h>
#include <util/generic/scope.h>
#include <util/string/join.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

auto ExecuteStatusAction(
    TServiceClient& service,
    const NProto::TGetLinkStatusRequest& request,
    const TString& action = "getlinkstatus")
{
    TString input;
    UNIT_ASSERT(
        google::protobuf::util::MessageToJsonString(request, &input).ok());
    service.SendExecuteActionRequest(action, input);
    return service.RecvExecuteActionResponse();
}

NProto::TGetLinkStatusResponse GetLinkStatus(
    TServiceClient& service,
    const NProto::TGetLinkStatusRequest& request)
{
    auto response = ExecuteStatusAction(service, request);
    UNIT_ASSERT_C(
        !HasError(response->GetError()),
        FormatError(response->GetError()));
    NProto::TGetLinkStatusResponse proto;
    UNIT_ASSERT_C(
        google::protobuf::util::JsonStringToMessage(
            response->Record.GetOutput(),
            &proto)
            .ok(),
        response->Record.GetOutput());
    return proto;
}

NProto::TGetLinkStatusResponse GetLinkStatus(
    TServiceClient& service,
    const TString& leaderDiskId,
    const TString& followerDiskId,
    const TString& followerCellId)
{
    NProto::TGetLinkStatusRequest request;
    request.SetLeaderDiskId(leaderDiskId);
    request.SetFollowerDiskId(followerDiskId);
    request.SetFollowerCellId(followerCellId);
    return GetLinkStatus(service, request);
}

////////////////////////////////////////////////////////////////////////////////
// Cross-cell status setup.

ui32 CreateStatusCellNode(TTestEnv& env, const TString& cellId)
{
    env.CreateSubDomain(cellId);
    NProto::TStorageServiceConfig config;
    config.SetSchemeShardDir("/local/" + cellId);
    return env.CreateBlockStoreNode(
        cellId,
        CreateTestStorageConfig(std::move(config)),
        CreateTestDiagnosticsConfig(),
        NYdbStats::CreateVolumesStatsUploaderStub(),
        CreateManuallyPreemptedVolumes(),
        cellId);
}

void ConnectStatusCells(
    TServiceClient& service,
    TTestActorRuntimeBase& runtime,
    THashMap<TString, ui32> cells)
{
    // Only the transport is mocked. The remote action runs on the target node.
    service.SendRequest(
        MakeCellProxyServiceId(),
        std::make_unique<TEvCellProxy::TEvInitializeRequest>(
            CreateCellManagerMock(runtime, std::move(cells))));
    UNIT_ASSERT_VALUES_EQUAL(
        S_OK,
        service.RecvResponse<TEvCellProxy::TEvInitializeResponse>()
            ->GetStatus());
}

NProto::TGetLinkStatusRequest MakeCrossCellStatusRequest(
    const TString& source,
    const TString& follower)
{
    NProto::TGetLinkStatusRequest request;
    request.SetLeaderDiskId(source);
    request.SetLeaderCellId("cell-a");
    request.SetFollowerDiskId(follower);
    request.SetFollowerCellId("cell-b");
    return request;
}

void UpdateFollowerForStatusTest(
    TServiceClient& service,
    const NProto::TGetLinkStatusRequest& link,
    NProto::ELinkAction action)
{
    // Seed Volume state through the existing internal event. The status tests
    // do not require the separate action or cross-cell link creation changes.
    auto request =
        std::make_unique<TEvVolume::TEvUpdateLinkOnFollowerRequest>();
    auto& record = request->Record;
    record.SetDiskId(link.GetFollowerDiskId());
    record.SetLeaderDiskId(link.GetLeaderDiskId());
    record.SetLeaderCellId(link.GetLeaderCellId());
    record.SetFollowerCellId(link.GetFollowerCellId());
    record.SetLinkUUID("link-uuid");
    record.SetAction(action);
    service.SendRequest(MakeVolumeProxyServiceId(), std::move(request));
    UNIT_ASSERT_VALUES_EQUAL(
        S_OK,
        service.RecvResponse<TEvVolume::TEvUpdateLinkOnFollowerResponse>()
            ->GetStatus());
}

////////////////////////////////////////////////////////////////////////////////

struct TStatusFixture
{
    TTestEnv Env{1, 3, 4};
    TTestActorRuntime& Runtime = Env.GetRuntime();
    const ui32 NodeA = CreateStatusCellNode(Env, "cell-a");
    const ui32 NodeB = CreateStatusCellNode(Env, "cell-b");
    TServiceClient A{Runtime, NodeA};
    TServiceClient B{Runtime, NodeB};

    TServiceClient CreateFrontend(THashMap<TString, ui32> routes)
    {
        TServiceClient frontend(Runtime, CreateStatusCellNode(Env, "cell-c"));
        ConnectStatusCells(frontend, Runtime, std::move(routes));
        return frontend;
    }
};

void DestroySourceForStatusTest(TStatusFixture& f, const TString& diskId)
{
    f.A.DestroyVolume(diskId);

    // The tablet can still answer through an open pipe after DestroyVolume.
    for (ui32 i = 0; i != 10; ++i) {
        auto stat = f.A.CreateStatVolumeRequest(diskId);
        stat->Record.MutableHeaders()->SetExactDiskIdMatch(true);
        f.A.SendRequest(MakeVolumeProxyServiceId(), std::move(stat));
        const auto response = f.A.RecvStatVolumeResponse();
        if (IsNotFoundSchemeShardError(response->GetError())) {
            return;
        }
        f.Runtime.DispatchEvents(TDispatchOptions(), TDuration::Seconds(1));
    }
    UNIT_FAIL("VolumeProxy still resolves the deleted source");
}

void CompleteTransferForStatusTest(
    TStatusFixture& f,
    const NProto::TGetLinkStatusRequest& link)
{
    // Complete handover using the existing follower event. Intercept
    // the cleanup timer because this test only checks status routing.
    TActorId cleanupActor;
    ui64 cleanupCookie = 0;
    {
        TTestActorRuntimeBase::TScheduledEventFilter previousFilter;
        previousFilter = f.Runtime.SetScheduledEventFilter(
            [&](TTestActorRuntimeBase& r,
                TAutoPtr<IEventHandle>& event,
                TDuration delay,
                TInstant& deadline)
            {
                if (event->GetTypeRewrite() ==
                    TEvService::EvDestroyVolumeRequest) {
                    cleanupActor = event->Sender;
                    cleanupCookie = event->Cookie;
                    return true;
                }
                return previousFilter(r, event, delay, deadline);
            });
        Y_DEFER
        {
            f.Runtime.SetScheduledEventFilter(previousFilter);
        };
        UpdateFollowerForStatusTest(f.B, link, NProto::LINK_ACTION_COMPLETED);
    }
    UNIT_ASSERT(cleanupActor);

    // Delete the source in its own cell, then acknowledge that cleanup
    // on the follower. The follower's normal transaction persists it.
    DestroySourceForStatusTest(f, link.GetLeaderDiskId());
    f.Runtime.Send(
        new IEventHandle(
            cleanupActor,
            MakeStorageServiceId(),
            new TEvService::TEvDestroyVolumeResponse(MakeError(S_OK)),
            0,
            cleanupCookie),
        f.NodeB);
}

////////////////////////////////////////////////////////////////////////////////

enum class ETagRemovalRecovery
{
    None,
    Retry,
    Reboot,
    LostRequest,
    LostResponse,
    UnchangedTags,
    Backoff,
};

void CheckSourceDiskIdTagRemoval(
    ETagRemovalRecovery recovery,
    TString sourceDiskIdTag = MakeTag("source-disk-id", "vol-1"))
{
    TTestEnv env(1, 1, 4);
    const ui32 nodeIdx = SetupTestEnvWithCellId(env, "cell-a");
    auto& runtime = env.GetRuntime();
    TServiceClient service(runtime, nodeIdx);
    service.CreateVolume("vol-1", DefaultBlocksCount);

    auto create = service.CreateCreateVolumeRequest("vol-1-copy");
    create->Record.SetTagsStr(JoinSeq(
        ",",
        TVector{sourceDiskIdTag, MakeTag("keep", "custom")}));
    service.SendRequest(MakeStorageServiceId(), std::move(create));
    auto created = service.RecvCreateVolumeResponse();
    UNIT_ASSERT_C(!HasError(created->GetError()), created->GetErrorReason());

    auto makeLinkRequest = [](NProto::ELinkAction action)
    {
        auto request =
            std::make_unique<TEvService::TEvUpdateLinkOnFollowerRequest>();
        request->Record.MutableHeaders()->SetExactDiskIdMatch(true);
        request->Record.SetDiskId("vol-1-copy");
        request->Record.SetLeaderDiskId("vol-1");
        request->Record.SetLeaderCellId("cell-a");
        request->Record.SetFollowerCellId("cell-a");
        request->Record.SetLinkUUID("test-link");
        request->Record.SetAction(action);
        return request;
    };

    service.SendRequest(
        MakeVolumeProxyServiceId(),
        makeLinkRequest(NProto::LINK_ACTION_CREATE));
    auto linked =
        service.RecvResponse<TEvService::TEvUpdateLinkOnFollowerResponse>();
    UNIT_ASSERT_C(!HasError(linked->GetError()), linked->GetErrorReason());

    ui64 followerTabletId = 0;
    ui32 removalAttempts = 0;
    TVector<TString> firstRequestedTags;
    TVector<TDuration> retryDelays;
    TActorId cleanupSender;
    bool cleanupSucceeded = false;
    bool prematureCompletion = false;
    ui32 completionResponses = 0;
    ui32 sourceDestructionSchedules = 0;
    bool responseWasLost = false;
    std::unique_ptr<IEventHandle> lostResponse;
    TTestActorRuntimeBase::TScheduledEventFilter previousScheduledFilter;
    previousScheduledFilter = runtime.SetScheduledEventFilter(
        [&](TTestActorRuntimeBase& callbackRuntime,
            TAutoPtr<IEventHandle>& event,
            TDuration delay,
            TInstant& deadline)
        {
            if (event->GetTypeRewrite() == TEvService::EvDestroyVolumeRequest) {
                ++sourceDestructionSchedules;
            }
            if (event->GetTypeRewrite() ==
                TEvVolumePrivate::EvRetryRemoveSourceDiskIdTag)
            {
                retryDelays.push_back(delay);
            }
            return previousScheduledFilter(
                callbackRuntime,
                event,
                delay,
                deadline);
        });
    runtime.SetEventFilter(
        [&](TTestActorRuntimeBase& callbackRuntime,
            TAutoPtr<IEventHandle>& event)
        {
            if (event->GetTypeRewrite() ==
                TEvSSProxy::EvDescribeVolumeResponse) {
                const auto* msg =
                    event->Get<TEvSSProxy::TEvDescribeVolumeResponse>();
                const auto& description =
                    msg->PathDescription.GetBlockStoreVolumeDescription();
                if (description.GetVolumeConfig().GetDiskId() == "vol-1-copy") {
                    followerTabletId = description.GetVolumeTabletId();
                }
            }
            if (event->GetTypeRewrite() == TEvService::EvRemoveTagsRequest) {
                cleanupSender = event->Sender;
                ++removalAttempts;
                if (removalAttempts == 1) {
                    firstRequestedTags =
                        event->Get<TEvService::TEvRemoveTagsRequest>()->Tags;
                }
                if (recovery == ETagRemovalRecovery::Backoff &&
                    removalAttempts <= 6)
                {
                    callbackRuntime.Send(
                        new IEventHandle(
                            event->Sender,
                            event->Recipient,
                            new TEvService::TEvRemoveTagsResponse(
                                MakeError(E_REJECTED, "try again")),
                            0,
                            event->Cookie),
                        nodeIdx,
                        true);
                    return true;
                }
                if (removalAttempts == 1) {
                    if (recovery == ETagRemovalRecovery::Retry ||
                        recovery == ETagRemovalRecovery::UnchangedTags)
                    {
                        callbackRuntime.Send(
                            new IEventHandle(
                                event->Sender,
                                event->Recipient,
                                new TEvService::TEvRemoveTagsResponse(
                                    recovery == ETagRemovalRecovery::Retry
                                        ? MakeError(E_REJECTED, "try again")
                                        : MakeError(S_OK)), 0, event->Cookie),
                            nodeIdx,
                            true);
                        return true;
                    }
                    if (recovery == ETagRemovalRecovery::Reboot ||
                        recovery == ETagRemovalRecovery::LostRequest)
                    {
                        return true;
                    }
                }
            }
            if (event->GetTypeRewrite() == TEvService::EvRemoveTagsResponse &&
                event->Recipient == cleanupSender)
            {
                cleanupSucceeded =
                    cleanupSucceeded ||
                    ((recovery != ETagRemovalRecovery::UnchangedTags ||
                      removalAttempts > 1) &&
                     !HasError(event->Get<TEvService::TEvRemoveTagsResponse>()
                                   ->GetError()));
                if (recovery == ETagRemovalRecovery::LostResponse &&
                    !responseWasLost)
                {
                    responseWasLost = true;
                    lostResponse.reset(event.Release());
                    return true;
                }
            }
            if (event->GetTypeRewrite() ==
                    TEvService::EvUpdateLinkOnFollowerResponse &&
                event->Sender == cleanupSender &&
                !HasError(
                    event->Get<TEvService::TEvUpdateLinkOnFollowerResponse>()
                        ->GetError()))
            {
                prematureCompletion = prematureCompletion || !cleanupSucceeded;
            }
            if (event->GetTypeRewrite() ==
                    TEvService::EvUpdateLinkOnFollowerResponse &&
                event->Recipient == service.GetSender() &&
                !HasError(
                    event->Get<TEvService::TEvUpdateLinkOnFollowerResponse>()
                        ->GetError()))
            {
                ++completionResponses;
                UNIT_ASSERT_C(
                    cleanupSucceeded,
                    "Leadership transfer was acknowledged before tag removal");
            }
            return false;
        });

    const auto before = service.DescribeVolume("vol-1-copy");
    UNIT_ASSERT_VALUES_EQUAL(
        ParseTags(sourceDiskIdTag).at("source-disk-id"),
        before->Record.GetVolume().GetTags().at("source-disk-id"));
    UNIT_ASSERT_VALUES_EQUAL(0, removalAttempts);
    UNIT_ASSERT(followerTabletId);

    service.SendRequest(
        MakeVolumeProxyServiceId(),
        makeLinkRequest(NProto::LINK_ACTION_COMPLETED));
    {
        TDispatchOptions options;
        options.CustomFinalCondition = [&]
        {
            return removalAttempts > 0;
        };
        runtime.DispatchEvents(options, TDuration::Seconds(10));
        UNIT_ASSERT(removalAttempts > 0);
        UNIT_ASSERT_C(
            IsIn(firstRequestedTags, sourceDiskIdTag),
            sourceDiskIdTag);
    }
    if (recovery == ETagRemovalRecovery::Reboot) {
        TDispatchOptions options;
        options.CustomFinalCondition = [&]
        {
            return removalAttempts == 1;
        };
        runtime.DispatchEvents(options);
        UNIT_ASSERT_VALUES_EQUAL(1, removalAttempts);
        NKikimr::RebootTablet(
            runtime,
            followerTabletId,
            service.GetSender(),
            nodeIdx);
        auto interrupted =
            service.RecvResponse<TEvService::TEvUpdateLinkOnFollowerResponse>();
        UNIT_ASSERT(HasError(interrupted->GetError()));

        // Replicated volumes start partitions lazily after reboot.
        auto waitReady = std::make_unique<TEvVolume::TEvWaitReadyRequest>();
        waitReady->Record.SetDiskId("vol-1-copy");
        waitReady->Record.MutableHeaders()->SetExactDiskIdMatch(true);
        service.SendRequest(MakeVolumeProxyServiceId(), std::move(waitReady));
        auto ready = service.RecvResponse<TEvVolume::TEvWaitReadyResponse>();
        UNIT_ASSERT_C(!HasError(ready->GetError()), ready->GetErrorReason());

        options.CustomFinalCondition = [&]
        {
            return cleanupSucceeded;
        };
        runtime.DispatchEvents(options, TDuration::Seconds(10));
        UNIT_ASSERT_C(
            cleanupSucceeded,
            "Tag removal was not resumed after reboot without a link request");
        UNIT_ASSERT_C(removalAttempts >= 2, removalAttempts);
        const auto recovered = service.DescribeVolume("vol-1-copy");
        UNIT_ASSERT(!recovered->Record.GetVolume().GetTags().contains(
            "source-disk-id"));

        service.SendRequest(
            MakeVolumeProxyServiceId(),
            makeLinkRequest(NProto::LINK_ACTION_COMPLETED));
    }

    if (recovery == ETagRemovalRecovery::LostResponse) {
        TDispatchOptions options;
        options.CustomFinalCondition = [&]
        {
            return lostResponse != nullptr;
        };
        runtime.DispatchEvents(options, TDuration::Seconds(10));
        UNIT_ASSERT(lostResponse);
        UNIT_ASSERT_VALUES_EQUAL(0, completionResponses);
    }

    if (recovery == ETagRemovalRecovery::Backoff) {
        TDispatchOptions options;
        options.CustomFinalCondition = [&]
        {
            return cleanupSucceeded;
        };
        runtime.DispatchEvents(options, TDuration::Minutes(2));
        UNIT_ASSERT(cleanupSucceeded);
        const TVector<TDuration> expectedDelays{
            TDuration::Seconds(1),
            TDuration::Seconds(2),
            TDuration::Seconds(4),
            TDuration::Seconds(8),
            TDuration::Seconds(15),
            TDuration::Seconds(15),
            TDuration::Seconds(15)};
        UNIT_ASSERT_C(
            retryDelays.size() >= expectedDelays.size(),
            retryDelays.size());
        for (size_t i = 0; i < expectedDelays.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(expectedDelays[i], retryDelays[i]);
        }
    }

    auto completed =
        service.RecvResponse<TEvService::TEvUpdateLinkOnFollowerResponse>();
    UNIT_ASSERT_C(
        !HasError(completed->GetError()),
        completed->GetErrorReason());
    UNIT_ASSERT_C(
        !prematureCompletion,
        "The follower acknowledged leadership before observing tag removal");
    const auto after = service.DescribeVolume("vol-1-copy");
    const auto& tags = after->Record.GetVolume().GetTags();
    UNIT_ASSERT(!tags.contains("source-disk-id"));
    UNIT_ASSERT_VALUES_EQUAL("custom", tags.at("keep"));
    ui32 minimumAttempts = 2;
    if (recovery == ETagRemovalRecovery::None ||
        recovery == ETagRemovalRecovery::LostResponse)
    {
        minimumAttempts = 1;
    } else if (recovery == ETagRemovalRecovery::Backoff) {
        minimumAttempts = 7;
    }
    UNIT_ASSERT_C(removalAttempts >= minimumAttempts, removalAttempts);

    if (recovery == ETagRemovalRecovery::LostResponse) {
        const auto attemptsAfterCompletion = removalAttempts;
        UNIT_ASSERT_VALUES_EQUAL(1, completionResponses);
        UNIT_ASSERT_VALUES_EQUAL(1, sourceDestructionSchedules);
        runtime.Send(lostResponse.release(), nodeIdx);
        runtime.Send(
            new IEventHandle(
                cleanupSender,
                MakeStorageServiceId(),
                new TEvService::TEvRemoveTagsResponse(
                    MakeError(E_REJECTED, "late error"))),
            nodeIdx);
        runtime.Send(
            new IEventHandle(
                cleanupSender,
                cleanupSender,
                new TEvVolumePrivate::TEvRetryRemoveSourceDiskIdTag()),
            nodeIdx);
        service.SendRequest(
            MakeVolumeProxyServiceId(),
            makeLinkRequest(NProto::LINK_ACTION_COMPLETED));
        auto repeated =
            service.RecvResponse<TEvService::TEvUpdateLinkOnFollowerResponse>();
        UNIT_ASSERT_VALUES_EQUAL(S_ALREADY, repeated->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(attemptsAfterCompletion, removalAttempts);
        UNIT_ASSERT_VALUES_EQUAL(2, completionResponses);
        UNIT_ASSERT_VALUES_EQUAL(1, sourceDestructionSchedules);
    }
}

////////////////////////////////////////////////////////////////////////////////

void CheckOverlayCopy(NProto::EStorageMediaKind mediaKind, bool keepOverlay)
{
    const ui32 blocksCount = 1024;
    TTestEnv env(1, 1, 4);
    NProto::TStorageServiceConfig config;
    // Keep the source session alive while the test advances copy timers.
    config.SetInactiveClientsTimeout(TDuration::Minutes(15).MilliSeconds());
    auto* bandwidth = config.MutableLinkedDiskFillBandwidth()->Add();
    bandwidth->SetReadBandwidth(100);
    bandwidth->SetWriteBandwidth(100);
    bandwidth->SetReadIoDepth(4);
    bandwidth->SetWriteIoDepth(4);
    const ui32 nodeIdx = SetupTestEnv(env, config);
    auto& runtime = env.GetRuntime();
    TServiceClient service(runtime, nodeIdx);

    TTestActorRuntimeBase::TScheduledEventFilter previousScheduledFilter;
    previousScheduledFilter = runtime.SetScheduledEventFilter(
        [&](TTestActorRuntimeBase& callbackRuntime,
            TAutoPtr<IEventHandle>& event,
            TDuration delay,
            TInstant& deadline)
        {
            // Service events are normally excluded from tablet timers. Allow
            // the real delayed cleanup so this test reaches COMPLETED.
            if (event->GetTypeRewrite() == TEvService::EvDestroyVolumeRequest &&
                event->Get<TEvService::TEvDestroyVolumeRequest>()
                        ->Record.GetDiskId() == "overlay")
            {
                return false;
            }
            return previousScheduledFilter(
                callbackRuntime,
                event,
                delay,
                deadline);
        });

    auto create = [&](const TString& diskId, bool overlay, bool target)
    {
        auto request = service.CreateCreateVolumeRequest(diskId, blocksCount);
        request->Record.SetStorageMediaKind(
            diskId == "base" ? NProto::STORAGE_MEDIA_SSD : mediaKind);
        if (overlay) {
            request->Record.SetBaseDiskId("base");
            request->Record.SetBaseDiskCheckpointId("base-cp");
        }
        if (target) {
            request->Record.SetTagsStr(MakeTag("source-disk-id", "overlay"));
        }
        service.SendRequest(MakeStorageServiceId(), std::move(request));
        auto response = service.RecvCreateVolumeResponse();
        UNIT_ASSERT_C(
            !HasError(response->GetError()),
            response->GetErrorReason());
    };

    // Seed the base with nonzero data so missing inherited blocks are visible.
    create("base", false, false);
    const auto baseSession = service.MountVolume("base")->Record.GetSessionId();
    service
        .WriteBlocks("base", TBlockRange64::WithLength(0, 8), baseSession, 'b');
    service.CreateCheckpoint("base", "base-cp");
    // Give the source overlay its own data and a zero that overrides the base.
    create("overlay", true, false);
    const auto sourceSession =
        service.MountVolume("overlay")->Record.GetSessionId();
    service.WriteBlocks(
        "overlay",
        TBlockRange64::MakeOneBlock(1),
        sourceSession,
        'o');
    service.ZeroBlocks("overlay", 3, sourceSession);
    // Ownership is significant even when user data matches the base bytes.
    service.WriteBlocks(
        "overlay",
        TBlockRange64::MakeOneBlock(5),
        sourceSession,
        'b');
    create("overlay-copy", keepOverlay, true);

    const bool checkRangeOverlap =
        mediaKind == NProto::STORAGE_MEDIA_SSD && keepOverlay;
    bool holdMask = checkRangeOverlap;
    TAutoPtr<IEventHandle> pendingMask;

    runtime.SetEventFilter(
        [&](auto&, auto& event)
        {
            const auto eventType = event->GetTypeRewrite();
            if (holdMask &&
                eventType == TEvService::EvGetChangedBlocksRequest) {
                const auto& record =
                    event
                        ->template Get<TEvService::TEvGetChangedBlocksRequest>()
                        ->Record;
                // The overlay copy worker asks the source partition directly.
                if (record.GetIgnoreBaseDisk() &&
                    record.GetHeaders().GetIsBackgroundRequest())
                {
                    holdMask = false;
                    pendingMask = event.Release();
                    return true;
                }
            }
            if (eventType == TEvVolumePrivate::EvUpdateFollowerStateRequest) {
                const auto& follower =
                    event
                        ->template Get<
                            TEvVolumePrivate::TEvUpdateFollowerStateRequest>()
                        ->Follower;
                if (follower.Link.FollowerDiskId == "overlay-copy" &&
                    follower.State == TFollowerDiskInfo::EState::DataReady)
                {
                    using ECopyMode = TFollowerDiskInfo::ECopyMode;
                    UNIT_ASSERT_VALUES_EQUAL(
                        keepOverlay ? ECopyMode::Overlay : ECopyMode::Full,
                        follower.CopyMode);
                }
            }
            return false;
        });
    service.CreateVolumeLink("overlay", "overlay-copy");
    // Hold the ownership mask so the write overlaps an active copy range.
    if (checkRangeOverlap) {
        TDispatchOptions options;
        options.CustomFinalCondition = [&]
        {
            return bool(pendingMask);
        };
        runtime.DispatchEvents(options, TDuration::Seconds(5));
        UNIT_ASSERT(pendingMask);
        const auto start =
            pendingMask->Get<TEvService::TEvGetChangedBlocksRequest>()
                ->Record.GetStartIndex();
        service.SendWriteBlocksRequest(
            "overlay",
            TBlockRange64::MakeOneBlock(start),
            sourceSession,
            'x');
        const auto response = service.RecvWriteBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
        runtime.Send(pendingMask.Release(), nodeIdx);
    }
    NProto::TGetLinkStatusResponse status;
    for (ui32 i = 0; i < 512; ++i) {
        status = GetLinkStatus(service, "overlay", "overlay-copy", {});
        if (status.GetStatus() == NProto::LINK_STATUS_COMPLETED) {
            break;
        }
        UNIT_ASSERT_C(
            status.GetStatus() != NProto::LINK_STATUS_ERROR,
            status.ShortDebugString());
        // Completion includes the existing delayed source destruction.
        runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        runtime.DispatchEvents({}, TDuration::MilliSeconds(10));
    }
    UNIT_ASSERT_EQUAL_C(
        NProto::LINK_STATUS_COMPLETED,
        status.GetStatus(),
        status.ShortDebugString());

    // Check the target after handover, including inherited and owned data.
    const auto description = service.DescribeVolume("overlay-copy", true);
    UNIT_ASSERT_VALUES_EQUAL(
        keepOverlay ? "base" : "",
        description->Record.GetVolume().GetBaseDiskId());
    UNIT_ASSERT_VALUES_EQUAL(
        keepOverlay ? "base-cp" : "",
        description->Record.GetVolume().GetBaseDiskCheckpointId());
    const auto targetSession =
        service.MountVolume("overlay-copy")->Record.GetSessionId();
    auto read =
        service.CreateReadBlocksRequest("overlay-copy", 0, targetSession);
    read->Record.SetBlocksCount(8);
    read->Record.MutableHeaders()->SetExactDiskIdMatch(true);
    service.SendRequest(MakeStorageServiceId(), std::move(read));
    auto response = service.RecvReadBlocksResponse();
    UNIT_ASSERT_C(!HasError(response->GetError()), response->GetErrorReason());
    const auto& buffers = response->Record.GetBlocks().GetBuffers();
    UNIT_ASSERT_VALUES_EQUAL(8, buffers.size());
    for (ui32 i = 0; i < 8; ++i) {
        const char expected = i == 1 ? 'o' : (i == 3 ? 0 : 'b');
        if (buffers[i].empty()) {
            UNIT_ASSERT_VALUES_EQUAL(0, expected);
        } else {
            UNIT_ASSERT_VALUES_EQUAL(
                TString(DefaultBlockSize, expected),
                buffers[i]);
        }
    }
    // Correct reads alone would not detect inherited blocks materialized on
    // the target. Check its ownership mask as well.
    if (keepOverlay) {
        auto changed =
            service.CreateGetChangedBlocksRequest("overlay-copy", 0, 8);
        changed->Record.SetIgnoreBaseDisk(true);
        changed->Record.MutableHeaders()->SetExactDiskIdMatch(true);
        service.SendRequest(MakeStorageServiceId(), std::move(changed));
        auto mask = service.RecvGetChangedBlocksResponse();
        UNIT_ASSERT_C(!HasError(mask->GetError()), mask->GetErrorReason());
        UNIT_ASSERT_VALUES_EQUAL(TString(1, '\x2a'), mask->Record.GetMask());
    }
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TServiceLinkVolumeTest)
{
    Y_UNIT_TEST(ShouldRemoveSourceDiskIdTagBeforeLeadershipTransfer)
    {
        CheckSourceDiskIdTagRemoval(ETagRemovalRecovery::None);
    }

    Y_UNIT_TEST(ShouldRemoveBareSourceDiskIdTagBeforeLeadershipTransfer)
    {
        CheckSourceDiskIdTagRemoval(
            ETagRemovalRecovery::None,
            "source-disk-id");
    }

    Y_UNIT_TEST(ShouldWaitForSourceDiskIdTagToDisappear)
    {
        CheckSourceDiskIdTagRemoval(ETagRemovalRecovery::UnchangedTags);
    }

    Y_UNIT_TEST(ShouldRetrySourceDiskIdTagRemoval)
    {
        CheckSourceDiskIdTagRemoval(ETagRemovalRecovery::Retry);
    }

    Y_UNIT_TEST(ShouldBackOffSourceDiskIdTagRemovalRetries)
    {
        CheckSourceDiskIdTagRemoval(ETagRemovalRecovery::Backoff);
    }

    Y_UNIT_TEST(ShouldRetrySourceDiskIdTagRemovalAfterLostRequest)
    {
        CheckSourceDiskIdTagRemoval(ETagRemovalRecovery::LostRequest);
    }

    Y_UNIT_TEST(ShouldFinishSourceDiskIdTagRemovalAfterLostResponse)
    {
        CheckSourceDiskIdTagRemoval(ETagRemovalRecovery::LostResponse);
    }

    Y_UNIT_TEST(ShouldResumeSourceDiskIdTagRemovalAfterReboot)
    {
        CheckSourceDiskIdTagRemoval(ETagRemovalRecovery::Reboot);
    }

    Y_UNIT_TEST(ShouldFailOnInvalidArgumentVolume)
    {
        TTestEnv env(1, 1, 4);
        ui32 nodeIdx = SetupTestEnv(env);

        auto& runtime = env.GetRuntime();

        TServiceClient service(runtime, nodeIdx);
        service.CreateVolume("vol-1", DefaultBlocksCount);
        service.CreateVolume("vol-2", DefaultBlocksCount * 2);

        auto checkCreationError = [&](const TString& leaderDiskId,
                                      const TString& followerDiskId,
                                      const NProto::TError& error)
        {
            const auto status =
                GetLinkStatus(service, leaderDiskId, followerDiskId, {});
            UNIT_ASSERT_EQUAL_C(
                NProto::LINK_STATUS_ERROR,
                status.GetStatus(), status.ShortDebugString());
            UNIT_ASSERT_C(status.GetLinkUUID(), status.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(
                FormatError(error), status.GetErrorMessage());
        };

        {
            service.SendCreateVolumeLinkRequest("vol-1", "vol-1");
            auto response = service.RecvCreateVolumeLinkResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_ARGUMENT,
                response->GetError().GetCode(),
                FormatError(response->GetError()));
        }
        {
            service.SendCreateVolumeLinkRequest("vol-1", "unknown");
            auto response = service.RecvCreateVolumeLinkResponse();
            UNIT_ASSERT_C(
                IsNotFoundSchemeShardError(response->GetError()),
                FormatError(response->GetError()));
            checkCreationError("vol-1", "unknown", response->GetError());
        }
        {
            service.SendCreateVolumeLinkRequest("unknown", "vol-1");
            auto response = service.RecvCreateVolumeLinkResponse();
            UNIT_ASSERT_C(
                IsNotFoundSchemeShardError(response->GetError()),
                FormatError(response->GetError()));
        }
        {
            service.SendCreateVolumeLinkRequest("vol-2", "vol-1");
            auto response = service.RecvCreateVolumeLinkResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_ARGUMENT,
                response->GetError().GetCode(),
                FormatError(response->GetError()));
            checkCreationError("vol-2", "vol-1", response->GetError());
        }
    }

    Y_UNIT_TEST(ShouldLinkVolume)
    {
        TTestEnv env(1, 1, 4);
        ui32 nodeIdx = SetupTestEnv(env);

        auto& runtime = env.GetRuntime();

        TServiceClient service(runtime, nodeIdx);
        service.CreateVolume("vol-1", DefaultBlocksCount);
        service.CreateVolume("vol-2", DefaultBlocksCount * 2);

        service.SendCreateVolumeLinkRequest("vol-1", "vol-2");
        auto response = service.RecvCreateVolumeLinkResponse();
        UNIT_ASSERT_EQUAL_C(
            S_OK,
            response->GetError().GetCode(),
            FormatError(response->GetError()));
    }

    Y_UNIT_TEST(ShouldPreserveSourceLinkWhenTargetAlreadyOwnsDisk)
    {
        TTestEnv env(1, 1, 4);
        const ui32 nodeIdx = SetupTestEnvWithCellId(env, "cell-a");
        auto& runtime = env.GetRuntime();
        TServiceClient service(runtime, nodeIdx);
        service.CreateVolume("vol-1", DefaultBlocksCount);
        service.CreateVolume("vol-2", DefaultBlocksCount);
        ui32 sourceUnlinkRequests = 0;
        std::unique_ptr<IEventHandle> transferAcknowledgement;
        runtime.SetEventFilter(
            [&](TTestActorRuntimeBase& callbackRuntime,
                TAutoPtr<IEventHandle>& event)
            {
                Y_UNUSED(callbackRuntime);

                if (event->GetTypeRewrite() ==
                    TEvVolumePrivate::EvLinkOnFollowerDataTransferred)
                {
                    const auto* msg = event->Get<
                        TEvVolumePrivate::TEvLinkOnFollowerDataTransferred>();
                    UNIT_ASSERT_C(
                        !HasError(msg->GetError()),
                        FormatError(msg->GetError()));
                    UNIT_ASSERT(!transferAcknowledgement);
                    transferAcknowledgement.reset(event.Release());
                    return true;
                }
                if (event->GetTypeRewrite() ==
                    TEvVolume::EvUnlinkLeaderVolumeFromFollowerRequest)
                {
                    ++sourceUnlinkRequests;
                }
                return false;
            });

        service.MountVolume("vol-1");
        service.CreateVolumeLink("vol-1", "vol-2");
        TDispatchOptions options;
        options.CustomFinalCondition = [&]
        {
            return transferAcknowledgement != nullptr;
        };
        runtime.DispatchEvents(options, TDuration::Seconds(10));
        UNIT_ASSERT(transferAcknowledgement);
        const auto before = GetLinkStatus(service, "vol-1", "vol-2", {});
        UNIT_ASSERT(before.GetLinkUUID());

        service.SendDestroyVolumeLinkRequest("vol-1", "vol-2");
        const auto rejected = service.RecvDestroyVolumeLinkResponse();
        UNIT_ASSERT_VALUES_EQUAL(E_INVALID_STATE, rejected->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(0, sourceUnlinkRequests);
        const auto after = GetLinkStatus(service, "vol-1", "vol-2", {});
        UNIT_ASSERT_VALUES_EQUAL(before.GetLinkUUID(), after.GetLinkUUID());
        UNIT_ASSERT_EQUAL(before.GetStatus(), after.GetStatus());
    }

    Y_UNIT_TEST(ShouldUnlinkVolume)
    {
        TTestEnv env(1, 1, 4);
        ui32 nodeIdx = SetupTestEnv(env);

        auto& runtime = env.GetRuntime();

        TServiceClient service(runtime, nodeIdx);
        service.CreateVolume("vol-1", DefaultBlocksCount);
        service.CreateVolume("vol-2", DefaultBlocksCount);

        service.CreateVolumeLink("vol-1", "vol-2");
        {
            service.SendDestroyVolumeLinkRequest("vol-1", "vol-2");
            auto response = service.RecvDestroyVolumeLinkResponse();
            UNIT_ASSERT_EQUAL_C(
                S_OK,
                response->GetError().GetCode(),
                FormatError(response->GetError()));
        }
        {
            service.SendDestroyVolumeLinkRequest("vol-1", "vol-2");
            auto response = service.RecvDestroyVolumeLinkResponse();
            UNIT_ASSERT_EQUAL_C(
                S_ALREADY,
                response->GetError().GetCode(),
                FormatError(response->GetError()));
        }
    }

    Y_UNIT_TEST(ShouldRemoveFollowerCreatedAfterUnlink)
    {
        TTestEnv env(1, 1, 4);
        const ui32 nodeIdx = SetupTestEnv(env);
        auto& runtime = env.GetRuntime();
        TServiceClient service(runtime, nodeIdx);
        service.CreateVolume("vol-1", DefaultBlocksCount);
        service.CreateVolume("vol-2", DefaultBlocksCount);
        service.CreateVolume("vol-3", DefaultBlocksCount);

        TString cancelledUUID;
        bool holdCreation = true;
        bool removed = false;
        TVector<std::unique_ptr<IEventHandle>> creations;
        runtime.SetEventFilter(
            [&](TTestActorRuntimeBase& callbackRuntime,
                TAutoPtr<IEventHandle>& event)
            {
                Y_UNUSED(callbackRuntime);

                if (holdCreation && event->GetTypeRewrite() ==
                                        TEvService::EvUpdateLinkOnFollowerRequest)
                {
                    const auto& record = event->Get<
                        TEvService::TEvUpdateLinkOnFollowerRequest>()->Record;
                    if (record.GetDiskId() == "vol-2" &&
                        record.GetAction() == NProto::LINK_ACTION_CREATE)
                    {
                        cancelledUUID = record.GetLinkUUID();
                        creations.emplace_back(event.Release());
                        return true;
                    }
                }
                if (event->GetTypeRewrite() ==
                    TEvVolumePrivate::EvLinkOnFollowerDestroyed)
                {
                    const auto* msg = event->Get<
                        TEvVolumePrivate::TEvLinkOnFollowerDestroyed>();
                    if (msg->Link.LinkUUID == cancelledUUID)
                    {
                        UNIT_ASSERT_C(
                            !HasError(msg->GetError()),
                            FormatError(msg->GetError()));
                        removed = true;
                    }
                }
                return false;
            });

        service.SendCreateVolumeLinkRequest("vol-1", "vol-2");
        TDispatchOptions options;
        options.CustomFinalCondition = [&]
        {
            return !creations.empty();
        };
        runtime.DispatchEvents(options, TDuration::Seconds(10));
        UNIT_ASSERT(!creations.empty());

        service.SendDestroyVolumeLinkRequest("vol-1", "vol-2");
        const auto destroyed = service.RecvDestroyVolumeLinkResponse();
        UNIT_ASSERT_C(
            !HasError(destroyed->GetError()),
            FormatError(destroyed->GetError()));
        const auto cancelled = service.RecvCreateVolumeLinkResponse();
        UNIT_ASSERT_VALUES_EQUAL(E_CANCELLED, cancelled->GetStatus());

        // The cancelled creator must no longer restrict the source volume.
        service.CreateVolumeLink("vol-1", "vol-3");
        service.DestroyVolumeLink("vol-1", "vol-3");

        // Wait for the original background DESTROY before releasing CREATE.
        options.CustomFinalCondition = [&]
        {
            return removed;
        };
        runtime.DispatchEvents(options, TDuration::Seconds(10));
        UNIT_ASSERT(removed);
        removed = false;
        holdCreation = false;
        for (auto& creation: creations) {
            runtime.SendAsync(creation.release(), nodeIdx);
        }
        options.CustomFinalCondition = [&]
        {
            return removed;
        };
        runtime.DispatchEvents(options, TDuration::Seconds(10));
        UNIT_ASSERT(removed);
        const auto status = GetLinkStatus(service, "vol-1", "vol-2", {});
        UNIT_ASSERT_EQUAL_C(
            NProto::LINK_STATUS_NOT_FOUND,
            status.GetStatus(),
            status.ShortDebugString());

        // A fresh UUID must be able to use the target after late CREATE cleanup.
        service.CreateVolumeLink("vol-1", "vol-2");
        const auto recreated = GetLinkStatus(service, "vol-1", "vol-2", {});
        UNIT_ASSERT(recreated.GetLinkUUID());
        UNIT_ASSERT(recreated.GetLinkUUID() != cancelledUUID);
    }

    Y_UNIT_TEST(ShouldPreserveNewLinkAfterCancelledCreationFinishes)
    {
        TTestEnv env(1, 1, 4);
        const ui32 nodeIdx = SetupTestEnv(env);
        auto& runtime = env.GetRuntime();
        TServiceClient service(runtime, nodeIdx);
        service.CreateVolume("vol-1", DefaultBlocksCount);
        service.CreateVolume("vol-2", DefaultBlocksCount);

        std::unique_ptr<IEventHandle> created;
        TString cancelledUUID;
        size_t destructions = 0;
        runtime.SetEventFilter(
            [&](TTestActorRuntimeBase& callbackRuntime,
                TAutoPtr<IEventHandle>& event)
            {
                Y_UNUSED(callbackRuntime);

                if (!cancelledUUID && event->GetTypeRewrite() ==
                                          TEvVolumePrivate::EvLinkOnFollowerCreated)
                {
                    const auto* msg = event->Get<
                        TEvVolumePrivate::TEvLinkOnFollowerCreated>();
                    UNIT_ASSERT_C(
                        !HasError(msg->GetError()),
                        FormatError(msg->GetError()));
                    cancelledUUID = msg->Link.LinkUUID;
                    created.reset(event.Release());
                    return true;
                }
                if (event->GetTypeRewrite() ==
                    TEvVolumePrivate::EvLinkOnFollowerDestroyed)
                {
                    const auto* msg = event->Get<
                        TEvVolumePrivate::TEvLinkOnFollowerDestroyed>();
                    if (msg->Link.LinkUUID == cancelledUUID) {
                        UNIT_ASSERT_C(
                            !HasError(msg->GetError()),
                            FormatError(msg->GetError()));
                        ++destructions;
                    }
                }
                return false;
            });

        service.SendCreateVolumeLinkRequest("vol-1", "vol-2");
        TDispatchOptions options;
        options.CustomFinalCondition = [&]
        {
            return created != nullptr;
        };
        runtime.DispatchEvents(options, TDuration::Seconds(10));
        UNIT_ASSERT(created);

        service.DestroyVolumeLink("vol-1", "vol-2");
        const auto cancelled = service.RecvCreateVolumeLinkResponse();
        UNIT_ASSERT_VALUES_EQUAL(E_CANCELLED, cancelled->GetStatus());
        service.CreateVolumeLink("vol-1", "vol-2");
        const auto before = GetLinkStatus(service, "vol-1", "vol-2", {});
        UNIT_ASSERT(before.GetLinkUUID());
        UNIT_ASSERT(before.GetLinkUUID() != cancelledUUID);

        runtime.SendAsync(created.release(), nodeIdx);
        options.CustomFinalCondition = [&]
        {
            return destructions == 2;
        };
        runtime.DispatchEvents(options, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(2, destructions);
        const auto after = GetLinkStatus(service, "vol-1", "vol-2", {});
        UNIT_ASSERT_VALUES_EQUAL(before.GetLinkUUID(), after.GetLinkUUID());
        UNIT_ASSERT_EQUAL(before.GetStatus(), after.GetStatus());
    }

    void CheckCreationErrorAfterUnlink(bool reverseResponses)
    {
        TTestEnv env(1, 1, 4);
        const ui32 nodeIdx = SetupTestEnv(env);
        auto& runtime = env.GetRuntime();
        TServiceClient service(runtime, nodeIdx);
        service.CreateVolume("vol-1", DefaultBlocksCount);

        TActorId creatingActor;
        bool holdDescription = true;
        TVector<std::unique_ptr<IEventHandle>> descriptions;
        runtime.SetEventFilter(
            [&](TTestActorRuntimeBase& callbackRuntime,
                TAutoPtr<IEventHandle>& event)
            {
                Y_UNUSED(callbackRuntime);

                if (event->GetTypeRewrite() ==
                        TEvSSProxy::EvDescribeVolumeRequest &&
                    !creatingActor &&
                    event->Get<TEvSSProxy::TEvDescribeVolumeRequest>()
                            ->DiskId == "missing")
                {
                    creatingActor = event->Sender;
                }
                if (holdDescription &&
                    event->GetTypeRewrite() ==
                        TEvSSProxy::EvDescribeVolumeResponse &&
                    event->Recipient == creatingActor)
                {
                    descriptions.emplace_back(event.Release());
                    return true;
                }
                return false;
            });

        service.SendCreateVolumeLinkRequest("vol-1", "missing");
        TDispatchOptions options;
        options.CustomFinalCondition = [&]
        {
            return descriptions.size() == 2;
        };
        runtime.DispatchEvents(options, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(2, descriptions.size());

        service.SendDestroyVolumeLinkRequest("vol-1", "missing");
        const auto destroyed = service.RecvDestroyVolumeLinkResponse();
        UNIT_ASSERT_C(
            !HasError(destroyed->GetError()), destroyed->GetErrorReason());

        holdDescription = false;
        for (size_t i = 0; i < descriptions.size(); ++i) {
            const auto index = reverseResponses ? descriptions.size() - i - 1 : i;
            runtime.SendAsync(descriptions[index].release(), nodeIdx);
        }
        const auto cancelled = service.RecvCreateVolumeLinkResponse();
        UNIT_ASSERT(HasError(cancelled->GetError()));
        const auto afterCancel = GetLinkStatus(service, "vol-1", "missing", {});
        UNIT_ASSERT_EQUAL_C(
            NProto::LINK_STATUS_NOT_FOUND,
            afterCancel.GetStatus(), afterCancel.ShortDebugString());

        // A new attempt must still retain its own diagnostic error.
        service.SendCreateVolumeLinkRequest("vol-1", "missing");
        const auto retried = service.RecvCreateVolumeLinkResponse();
        UNIT_ASSERT(HasError(retried->GetError()));
        const auto afterRetry = GetLinkStatus(service, "vol-1", "missing", {});
        UNIT_ASSERT_EQUAL_C(
            NProto::LINK_STATUS_ERROR,
            afterRetry.GetStatus(), afterRetry.ShortDebugString());
        UNIT_ASSERT_C(afterRetry.GetLinkUUID(), afterRetry.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(
            FormatError(retried->GetError()), afterRetry.GetErrorMessage());
    }

    Y_UNIT_TEST(ShouldNotRestoreCreationErrorAfterUnlink)
    {
        CheckCreationErrorAfterUnlink(false);
    }

    Y_UNIT_TEST(ShouldNotRestoreCreationErrorAfterUnlinkWithReversedResponses)
    {
        CheckCreationErrorAfterUnlink(true);
    }

    Y_UNIT_TEST(ShouldUnlinkVolumeWhenFollowerDestroyed)
    {
        TTestEnv env(1, 1, 4);
        ui32 nodeIdx = SetupTestEnv(env);

        auto& runtime = env.GetRuntime();

        TServiceClient service(runtime, nodeIdx);
        service.CreateVolume("vol-1", DefaultBlocksCount);
        service.CreateVolume("vol-2", DefaultBlocksCount);

        service.CreateVolumeLink("vol-1", "vol-2");
        service.DestroyVolume("vol-2");

        service.SendDestroyVolumeLinkRequest("vol-1", "vol-2");
        auto response = service.RecvDestroyVolumeLinkResponse();
        UNIT_ASSERT_EQUAL_C(
            S_OK,
            response->GetError().GetCode(),
            FormatError(response->GetError()));
    }

    Y_UNIT_TEST(ShouldUnlinkVolumeWhenLeaderNotExists)
    {
        TTestEnv env(1, 1, 4);
        ui32 nodeIdx = SetupTestEnv(env);

        auto& runtime = env.GetRuntime();

        size_t followerNotificationCount = 0;
        auto listenUnlinkFollower =
            [&](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& ev)
        {
            Y_UNUSED(runtime);

            if (ev->GetTypeRewrite() ==
                TEvService::EvUpdateLinkOnFollowerRequest)
            {
                ++followerNotificationCount;

                const auto* msg =
                    ev->Get<TEvService::TEvUpdateLinkOnFollowerRequest>();
                UNIT_ASSERT_VALUES_EQUAL(
                    "vol-1",
                    msg->Record.GetLeaderDiskId());
                UNIT_ASSERT_EQUAL(
                    NProto::ELinkAction::LINK_ACTION_DESTROY,
                    msg->Record.GetAction());
            }
            return false;
        };

        runtime.SetEventFilter(listenUnlinkFollower);

        TServiceClient service(runtime, nodeIdx);
        service.CreateVolume("vol-2", DefaultBlocksCount);

        service.SendDestroyVolumeLinkRequest("vol-1", "vol-2");
        auto response = service.RecvDestroyVolumeLinkResponse();
        UNIT_ASSERT_EQUAL_C(
            S_ALREADY,
            response->GetError().GetCode(),
            FormatError(response->GetError()));

        UNIT_ASSERT_VALUES_EQUAL_C(
            2,
            followerNotificationCount,
            "Follower notification count must be 2 (one for volume proxy and "
            "one for volume)");
    }

    Y_UNIT_TEST(ShouldGetLinkStatus)
    {
        TTestEnv env(1, 1, 4);
        ui32 nodeIdx = SetupTestEnv(env);

        auto& runtime = env.GetRuntime();
        TServiceClient service(runtime, nodeIdx);

        auto getLinkStatus = [&]() -> NProto::TGetLinkStatusResponse
        {
            NProto::TGetLinkStatusRequest request;
            request.SetLeaderDiskId("vol-1");
            request.SetFollowerDiskId("vol-2");
            TString buf;
            google::protobuf::util::MessageToJsonString(request, &buf);
            auto response = service.ExecuteAction("GetLinkStatus", buf);
            NProto::TGetLinkStatusResponse proto;
            UNIT_ASSERT_VALUES_EQUAL_C(
                true,
                google::protobuf::util::JsonStringToMessage(
                    response->Record.GetOutput(),
                    &proto)
                    .ok(),
                response->Record.GetOutput());
            return proto;
        };

        //  Create volumes
        service.CreateVolume("vol-1", DefaultBlocksCount);
        service.CreateVolume("vol-2", DefaultBlocksCount);

        // Link not created yet.
        auto linkStatus = getLinkStatus();
        UNIT_ASSERT_EQUAL_C(
            NProto::ELinkStatus::LINK_STATUS_NOT_FOUND,
            linkStatus.GetStatus(),
            linkStatus.ShortDebugString());

        //  Create link
        service.SendCreateVolumeLinkRequest("vol-1", "vol-2");
        auto response = service.RecvCreateVolumeLinkResponse();
        UNIT_ASSERT_EQUAL_C(
            S_OK,
            response->GetError().GetCode(),
            FormatError(response->GetError()));

        // Link in preparing state.
        linkStatus = getLinkStatus();
        UNIT_ASSERT_EQUAL_C(
            NProto::ELinkStatus::LINK_STATUS_PREPARING,
            linkStatus.GetStatus(),
            linkStatus.ShortDebugString());
    }

    Y_UNIT_TEST(ShouldReportVolumeOperationRestrictionWhileLinkIsActive)
    {
        TTestEnv env(1, 1, 4);
        ui32 nodeIdx = SetupTestEnv(env);

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateVolume("vol-1", DefaultBlocksCount);
        service.CreateVolume("vol-2", DefaultBlocksCount);

        auto isOperationRestricted = [&](const TString& diskId)
        {
            auto request = service.CreateStatVolumeRequest(diskId);
            request->Record.MutableHeaders()->SetExactDiskIdMatch(true);
            request->Record.SetNoPartition(true);
            service.SendRequest(MakeStorageServiceId(), std::move(request));

            auto response = service.RecvStatVolumeResponse();
            UNIT_ASSERT_C(
                SUCCEEDED(response->GetStatus()),
                response->GetErrorReason());
            return response->Record.GetIsVolumeOperationRestricted();
        };

        UNIT_ASSERT(!isOperationRestricted("vol-1"));
        UNIT_ASSERT(!isOperationRestricted("vol-2"));

        service.CreateVolumeLink("vol-1", "vol-2");

        UNIT_ASSERT(isOperationRestricted("vol-1"));
        UNIT_ASSERT(isOperationRestricted("vol-2"));
    }

    Y_UNIT_TEST(ShouldRejectAlterAndResizeVolumeWhileLinkIsActive)
    {
        TTestEnv env(1, 1, 4);
        ui32 nodeIdx = SetupTestEnv(env);

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateVolume("vol-1", DefaultBlocksCount);
        service.CreateVolume("vol-2", DefaultBlocksCount);
        service.CreateVolumeLink("vol-1", "vol-2");

        for (const auto& diskId: {TString("vol-1"), TString("vol-2")}) {
            service
                .SendAlterVolumeRequest(diskId, "project", "folder", "cloud");
            auto response = service.RecvAlterVolumeResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_BS_VOLUME_OPERATION_CONFLICT,
                response->GetStatus(),
                response->GetErrorReason());

            service.SendResizeVolumeRequest(
                diskId,
                DefaultBlocksCount * 2);
            auto resizeResponse = service.RecvResizeVolumeResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_BS_VOLUME_OPERATION_CONFLICT,
                resizeResponse->GetStatus(),
                resizeResponse->GetErrorReason());
        }
    }

    Y_UNIT_TEST(ShouldRejectCheckpointWhileLinkIsActive)
    {
        TTestEnv env(1, 1, 4);
        ui32 nodeIdx = SetupTestEnv(env);

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateVolume("vol-1", DefaultBlocksCount);
        service.CreateVolume("vol-2", DefaultBlocksCount);
        service.CreateVolumeLink("vol-1", "vol-2");

        for (const auto& diskId: {TString("vol-1"), TString("vol-2")}) {
            service.SendCreateCheckpointRequest(diskId, "checkpoint");
            auto response = service.RecvCreateCheckpointResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_TRY_AGAIN,
                response->GetStatus(),
                response->GetErrorReason());
        }
    }

    Y_UNIT_TEST(ShouldAllowMultipleActiveCheckpoints)
    {
        TTestEnv env(1, 1, 4);
        ui32 nodeIdx = SetupTestEnv(env);

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateVolume("vol-1", DefaultBlocksCount);

        service.CreateCheckpoint("vol-1", "checkpoint-1");
        service.CreateCheckpoint("vol-1", "checkpoint-2");
    }

    Y_UNIT_TEST(ShouldRejectExclusiveOperationsWhileCheckpointDataIsPresent)
    {
        TTestEnv env(1, 1, 4);
        ui32 nodeIdx = SetupTestEnv(env);
        auto& runtime = env.GetRuntime();

        TServiceClient service(runtime, nodeIdx);
        service.CreateVolume("vol-1", DefaultBlocksCount);
        service.CreateVolume("vol-2", DefaultBlocksCount);

        service.CreateCheckpoint("vol-1", "leader-checkpoint");

        service.SendAlterVolumeRequest(
            "vol-1",
            "project",
            "folder",
            "cloud");
        auto alterResponse = service.RecvAlterVolumeResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_BS_VOLUME_OPERATION_CONFLICT,
            alterResponse->GetStatus(),
            alterResponse->GetErrorReason());

        service.SendResizeVolumeRequest("vol-1", DefaultBlocksCount * 2);
        auto resizeResponse = service.RecvResizeVolumeResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_BS_VOLUME_OPERATION_CONFLICT,
            resizeResponse->GetStatus(),
            resizeResponse->GetErrorReason());

        service.SendCreateVolumeLinkRequest("vol-1", "vol-2");
        auto response = service.RecvCreateVolumeLinkResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_TRY_AGAIN,
            response->GetStatus(),
            response->GetErrorReason());
        service.DeleteCheckpoint("vol-1", "leader-checkpoint");

        service.CreateCheckpoint("vol-2", "follower-checkpoint");

        bool linkRejectedByFollower = false;
        TTestActorRuntimeBase::TEventFilter previousFilter;
        previousFilter = runtime.SetEventFilter(
            [&](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& ev)
            {
                if (ev->GetTypeRewrite() ==
                    TEvService::EvUpdateLinkOnFollowerResponse)
                {
                    const auto* msg = ev->Get<
                        TEvService::TEvUpdateLinkOnFollowerResponse>();
                    if (msg->GetError().GetCode() == E_REJECTED) {
                        UNIT_ASSERT_VALUES_EQUAL(
                            "CreateVolumeLink is not allowed while another "
                            "exclusive volume operation is in progress on "
                            "the follower volume",
                            msg->GetError().GetMessage());
                        linkRejectedByFollower = true;
                    }
                }
                return previousFilter(runtime, ev);
            });

        service.SendCreateVolumeLinkRequest("vol-1", "vol-2");
        TDispatchOptions options;
        options.CustomFinalCondition = [&] { return linkRejectedByFollower; };
        runtime.DispatchEvents(options);

        service.DeleteCheckpoint("vol-2", "follower-checkpoint");

        response = service.RecvCreateVolumeLinkResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->GetStatus(),
            response->GetErrorReason());

        runtime.SetEventFilter(previousFilter);
    }

    Y_UNIT_TEST(ShouldAllowExclusiveOperationsAfterCheckpointDataDeletion)
    {
        TTestEnv env(1, 1, 4);
        ui32 nodeIdx = SetupTestEnv(env);

        TServiceClient service(env.GetRuntime(), nodeIdx);
        service.CreateVolume("vol-1", DefaultBlocksCount);
        service.CreateVolume("vol-2", DefaultBlocksCount * 2);

        for (const auto& diskId: {TString("vol-1"), TString("vol-2")}) {
            service.CreateCheckpoint(diskId, "checkpoint");

            service.SendResizeVolumeRequest(diskId, DefaultBlocksCount * 4);
            auto resizeResponse = service.RecvResizeVolumeResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_BS_VOLUME_OPERATION_CONFLICT,
                resizeResponse->GetStatus(),
                resizeResponse->GetErrorReason());

            NPrivateProto::TDeleteCheckpointDataRequest request;
            request.SetDiskId(diskId);
            request.SetCheckpointId("checkpoint");

            TString input;
            google::protobuf::util::MessageToJsonString(request, &input);
            auto response =
                service.ExecuteAction("deletecheckpointdata", input);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
        }

        service.SendAlterVolumeRequest("vol-1", "project", "folder", "cloud");
        auto alterResponse = service.RecvAlterVolumeResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            alterResponse->GetStatus(),
            alterResponse->GetErrorReason());

        service.SendResizeVolumeRequest("vol-1", DefaultBlocksCount * 2);
        auto resizeResponse = service.RecvResizeVolumeResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            resizeResponse->GetStatus(),
            resizeResponse->GetErrorReason());

        service.SendCreateVolumeLinkRequest("vol-1", "vol-2");
        auto linkResponse = service.RecvCreateVolumeLinkResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            linkResponse->GetStatus(),
            linkResponse->GetErrorReason());
    }

    Y_UNIT_TEST(ShouldRejectExclusiveOperationsWhileFillIsInProgress)
    {
        TTestEnv env(1, 1, 4);
        ui32 nodeIdx = SetupTestEnv(env);

        TServiceClient service(env.GetRuntime(), nodeIdx);
        auto request = service.CreateCreateVolumeRequest(
            "vol-1",
            DefaultBlocksCount);
        request->Record.SetFillGeneration(1);
        service.SendRequest(MakeStorageServiceId(), std::move(request));
        auto createResponse = service.RecvCreateVolumeResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            createResponse->GetStatus(),
            createResponse->GetErrorReason());
        service.CreateVolume("vol-2", DefaultBlocksCount);

        service.SendAlterVolumeRequest(
            "vol-1",
            "project",
            "folder",
            "cloud");
        auto alterResponse = service.RecvAlterVolumeResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_BS_VOLUME_OPERATION_CONFLICT,
            alterResponse->GetStatus(),
            alterResponse->GetErrorReason());

        service.SendResizeVolumeRequest("vol-1", DefaultBlocksCount * 2);
        auto resizeResponse = service.RecvResizeVolumeResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_BS_VOLUME_OPERATION_CONFLICT,
            resizeResponse->GetStatus(),
            resizeResponse->GetErrorReason());

        service.SendCreateVolumeLinkRequest("vol-1", "vol-2");
        auto linkResponse = service.RecvCreateVolumeLinkResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_TRY_AGAIN,
            linkResponse->GetStatus(),
            linkResponse->GetErrorReason());

        service.SendCreateCheckpointRequest("vol-1", "checkpoint");
        auto checkpointResponse = service.RecvCreateCheckpointResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            checkpointResponse->GetStatus(),
            checkpointResponse->GetErrorReason());
    }

    Y_UNIT_TEST(ShouldAllowExclusiveOperationsAfterFillIsFinished)
    {
        TTestEnv env(1, 1, 4);
        ui32 nodeIdx = SetupTestEnv(env);

        TServiceClient service(env.GetRuntime(), nodeIdx);
        auto request =
            service.CreateCreateVolumeRequest("vol-1", DefaultBlocksCount);
        request->Record.SetFillGeneration(1);
        service.SendRequest(MakeStorageServiceId(), std::move(request));
        auto createResponse = service.RecvCreateVolumeResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            createResponse->GetStatus(),
            createResponse->GetErrorReason());
        service.CreateVolume("vol-2", DefaultBlocksCount * 2);

        auto isOperationRestricted = [&]
        {
            auto request = service.CreateStatVolumeRequest("vol-1");
            request->Record.MutableHeaders()->SetExactDiskIdMatch(true);
            request->Record.SetNoPartition(true);
            service.SendRequest(MakeStorageServiceId(), std::move(request));

            auto response = service.RecvStatVolumeResponse();
            UNIT_ASSERT_C(
                SUCCEEDED(response->GetStatus()),
                response->GetErrorReason());
            return response->Record.GetIsVolumeOperationRestricted();
        };

        UNIT_ASSERT(isOperationRestricted());

        const auto volumeConfig = GetVolumeConfig(service, "vol-1");
        NPrivateProto::TFinishFillDiskRequest finishRequest;
        finishRequest.SetDiskId("vol-1");
        finishRequest.SetConfigVersion(volumeConfig.GetVersion());
        finishRequest.SetFillGeneration(1);

        TString input;
        google::protobuf::util::MessageToJsonString(finishRequest, &input);
        auto finishResponse = service.ExecuteAction("finishfilldisk", input);
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            finishResponse->GetStatus(),
            finishResponse->GetErrorReason());

        UNIT_ASSERT(!isOperationRestricted());

        service.SendAlterVolumeRequest("vol-1", "project", "folder", "cloud");
        auto alterResponse = service.RecvAlterVolumeResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            alterResponse->GetStatus(),
            alterResponse->GetErrorReason());

        service.SendResizeVolumeRequest("vol-1", DefaultBlocksCount * 2);
        auto resizeResponse = service.RecvResizeVolumeResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            resizeResponse->GetStatus(),
            resizeResponse->GetErrorReason());

        service.SendCreateVolumeLinkRequest("vol-1", "vol-2");
        auto linkResponse = service.RecvCreateVolumeLinkResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            linkResponse->GetStatus(),
            linkResponse->GetErrorReason());
    }

    Y_UNIT_TEST(ShouldKeepRepeatedLinkRequestIdempotentWhileCreating)
    {
        TTestEnv env(1, 1, 4);
        ui32 nodeIdx = SetupTestEnv(env);
        auto& runtime = env.GetRuntime();

        TServiceClient service(runtime, nodeIdx);
        service.CreateVolume("vol-1", DefaultBlocksCount);
        service.CreateVolume("vol-2", DefaultBlocksCount);

        TAutoPtr<IEventHandle> delayedRequest;
        bool requestDelayed = false;
        runtime.SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev)
            {
                if (!requestDelayed &&
                    ev->GetTypeRewrite() ==
                        TEvVolumePrivate::EvUpdateFollowerStateRequest)
                {
                    const auto* msg = ev->Get<
                        TEvVolumePrivate::TEvUpdateFollowerStateRequest>();
                    if (msg->Follower.State ==
                        TFollowerDiskInfo::EState::Created)
                    {
                        requestDelayed = true;
                        delayedRequest = ev.Release();
                        return true;
                    }
                }
                return false;
            });

        service.SendCreateVolumeLinkRequest("vol-1", "vol-2");
        TDispatchOptions options;
        options.CustomFinalCondition = [&] { return bool(delayedRequest); };
        runtime.DispatchEvents(options);

        service.SendCreateVolumeLinkRequest("vol-1", "vol-2");
        runtime.Send(delayedRequest.Release(), nodeIdx);

        for (ui32 i = 0; i != 2; ++i) {
            auto response = service.RecvCreateVolumeLinkResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
        }
    }

    Y_UNIT_TEST(ShouldFillCellIdsInLink)
    {
        TTestEnv env(1, 1, 4);
        ui32 nodeIdx = SetupTestEnvWithCellId(env, "cell-a");

        auto& runtime = env.GetRuntime();
        TServiceClient service(runtime, nodeIdx);
        service.CreateVolume("vol-1", DefaultBlocksCount);
        service.CreateVolume("vol-2", DefaultBlocksCount);

        size_t linkRequestCount = 0;
        runtime.SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev)
            {
                if (ev->GetTypeRewrite() ==
                    TEvVolume::EvLinkLeaderVolumeToFollowerRequest)
                {
                    ++linkRequestCount;
                    const auto& record =
                        ev->Get<TEvVolume::TEvLinkLeaderVolumeToFollowerRequest>()
                            ->Record;
                    UNIT_ASSERT_VALUES_EQUAL("cell-a", record.GetLeaderCellId());
                    UNIT_ASSERT_VALUES_EQUAL(
                        "cell-a",
                        record.GetFollowerCellId());
                }
                return false;
            });

        service.CreateVolumeLink("vol-1", "vol-2");
        UNIT_ASSERT_VALUES_EQUAL_C(
            2,
            linkRequestCount,
            "one for volume proxy and one for volume");

        auto linkStatus = GetLinkStatus(service, "vol-1", "vol-2", {});
        UNIT_ASSERT_EQUAL_C(
            NProto::ELinkStatus::LINK_STATUS_PREPARING,
            linkStatus.GetStatus(),
            linkStatus.ShortDebugString());
        UNIT_ASSERT_C(linkStatus.GetLinkUUID(), linkStatus.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL("cell-a", linkStatus.GetLeaderCellId());
        UNIT_ASSERT_VALUES_EQUAL("cell-a", linkStatus.GetFollowerCellId());

        service.DestroyVolumeLink("vol-1", "vol-2");

        linkStatus = GetLinkStatus(service, "vol-1", "vol-2", {});
        UNIT_ASSERT_EQUAL_C(
            NProto::ELinkStatus::LINK_STATUS_NOT_FOUND,
            linkStatus.GetStatus(),
            linkStatus.ShortDebugString());
    }

    Y_UNIT_TEST(ShouldRejectFollowerInAnotherCell)
    {
        TTestEnv env(1, 1, 4);
        ui32 nodeIdx = SetupTestEnvWithCellId(env, "cell-a");

        auto& runtime = env.GetRuntime();
        TServiceClient service(runtime, nodeIdx);
        service.CreateVolume("vol-1", DefaultBlocksCount);
        service.CreateVolume("vol-2", DefaultBlocksCount);

        {
            service.SendCreateVolumeLinkRequest("vol-1", "vol-2", "cell-b");
            auto response = service.RecvCreateVolumeLinkResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_NOT_IMPLEMENTED,
                response->GetError().GetCode(),
                FormatError(response->GetError()));
        }

        service.CreateVolumeLink("vol-1", "vol-2", "cell-a");

        // Cell ids are matched strictly once filled in.
        auto linkStatus = GetLinkStatus(service, "vol-1", "vol-2", "cell-b");
        UNIT_ASSERT_EQUAL_C(
            NProto::ELinkStatus::LINK_STATUS_NOT_FOUND,
            linkStatus.GetStatus(),
            linkStatus.ShortDebugString());
        {
            service.SendDestroyVolumeLinkRequest("vol-1", "vol-2", "cell-b");
            auto response = service.RecvDestroyVolumeLinkResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_ALREADY,
                response->GetError().GetCode(),
                FormatError(response->GetError()));
        }
        linkStatus = GetLinkStatus(service, "vol-1", "vol-2", {});
        UNIT_ASSERT_EQUAL_C(
            NProto::ELinkStatus::LINK_STATUS_PREPARING,
            linkStatus.GetStatus(),
            linkStatus.ShortDebugString());

        service.DestroyVolumeLink("vol-1", "vol-2");
    }

    Y_UNIT_TEST(ShouldMatchLinkCreatedWithoutCellIds)
    {
        // A link persisted by a node without a cell id (before the upgrade)
        // must be found by a node that fills cell ids in.
        TTestEnv env(1, 2, 4);
        ui32 oldNodeIdx = SetupTestEnv(env);
        ui32 newNodeIdx = SetupTestEnvWithCellId(env, "cell-a");

        auto& runtime = env.GetRuntime();
        TServiceClient oldService(runtime, oldNodeIdx);
        TServiceClient newService(runtime, newNodeIdx);
        oldService.CreateVolume("vol-1", DefaultBlocksCount);
        oldService.CreateVolume("vol-2", DefaultBlocksCount);

        oldService.CreateVolumeLink("vol-1", "vol-2");

        auto linkStatus = GetLinkStatus(newService, "vol-1", "vol-2", {});
        UNIT_ASSERT_EQUAL_C(
            NProto::ELinkStatus::LINK_STATUS_PREPARING,
            linkStatus.GetStatus(),
            linkStatus.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL("", linkStatus.GetLeaderCellId());
        UNIT_ASSERT_VALUES_EQUAL("", linkStatus.GetFollowerCellId());

        // A legacy link was made within one cell: a lookup naming another
        // cell must not find it.
        linkStatus = GetLinkStatus(newService, "vol-1", "vol-2", "cell-b");
        UNIT_ASSERT_EQUAL_C(
            NProto::ELinkStatus::LINK_STATUS_NOT_FOUND,
            linkStatus.GetStatus(),
            linkStatus.ShortDebugString());

        newService.DestroyVolumeLink("vol-1", "vol-2");

        // A node with no local cell cannot infer the cross-cell source.
        auto request = MakeCrossCellStatusRequest("vol-1", "vol-2");
        request.ClearLeaderCellId();
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            ExecuteStatusAction(oldService, request)->GetStatus());

        linkStatus = GetLinkStatus(oldService, "vol-1", "vol-2", {});
        UNIT_ASSERT_EQUAL_C(
            NProto::ELinkStatus::LINK_STATUS_NOT_FOUND,
            linkStatus.GetStatus(),
            linkStatus.ShortDebugString());
    }

    Y_UNIT_TEST(ShouldCopyOnlyOwnedYdbOverlayBlocks)
    {
        CheckOverlayCopy(NProto::STORAGE_MEDIA_SSD, true);
    }

    Y_UNIT_TEST(ShouldCopyOnlyOwnedHybridOverlayBlocks)
    {
        CheckOverlayCopy(NProto::STORAGE_MEDIA_HYBRID, true);
    }

    Y_UNIT_TEST(ShouldKeepFullCopyFromOverlayToPlainVolume)
    {
        CheckOverlayCopy(NProto::STORAGE_MEDIA_SSD, false);
    }

    ////////////////////////////////////////////////////////////////////////////
    // Cross-cell status routing.

    Y_UNIT_TEST(ShouldGetCompletedCrossCellLinkStatusAfterSourceRemoval)
    {
        TStatusFixture f;
        ConnectStatusCells(f.B, f.Runtime, {{"cell-a", f.NodeA}});
        auto frontend =
            f.CreateFrontend({{"cell-a", f.NodeA}, {"cell-b", f.NodeB}});
        const auto link = MakeCrossCellStatusRequest("disk", "disk");
        f.A.CreateVolume(link.GetLeaderDiskId());
        f.B.CreateVolume(link.GetFollowerDiskId());

        // DM polls A before creating the link, with no route to B yet.
        UNIT_ASSERT_EQUAL(
            NProto::LINK_STATUS_NOT_FOUND,
            GetLinkStatus(f.A, link).GetStatus());

        ConnectStatusCells(f.A, f.Runtime, {{"cell-b", f.NodeB}});
        UpdateFollowerForStatusTest(f.B, link, NProto::LINK_ACTION_CREATE);
        CompleteTransferForStatusTest(f, link);

        // The same poll now reads the status persisted in B.
        auto status = GetLinkStatus(f.A, link);
        for (ui32 i = 0;
             i != 10 &&
             status.GetStatus() == NProto::LINK_STATUS_LEADERSHIP_TRANSFERRED;
             ++i)
        {
            f.Runtime.DispatchEvents(TDispatchOptions(), TDuration::Seconds(1));
            status = GetLinkStatus(f.A, link);
        }
        UNIT_ASSERT_EQUAL_C(
            NProto::LINK_STATUS_COMPLETED,
            status.GetStatus(),
            status.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL("link-uuid", status.GetLinkUUID());
        UNIT_ASSERT_VALUES_EQUAL("cell-a", status.GetLeaderCellId());
        UNIT_ASSERT_VALUES_EQUAL("cell-b", status.GetFollowerCellId());

        // B and C both read the missing source remotely. B then reads the
        // follower locally, while C must reach it through CellProxy.
        for (auto* entry: {&f.B, &frontend}) {
            const auto result = GetLinkStatus(*entry, link);
            UNIT_ASSERT_EQUAL_C(
                NProto::LINK_STATUS_COMPLETED,
                result.GetStatus(),
                result.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL("link-uuid", result.GetLinkUUID());
        }
    }

    Y_UNIT_TEST(ShouldPropagateUnsupportedAddressedAction)
    {
        TStatusFixture f;
        ConnectStatusCells(f.A, f.Runtime, {{"cell-b", f.NodeB}});
        const auto link = MakeCrossCellStatusRequest("source", "target");

        // Simulate a peer whose action registry does not contain the new name.
        // Let the real receiving Service produce the unknown-action error.
        bool reachedPeer = false;
        auto observer =
            f.Runtime.AddObserver<TEvService::TEvExecuteActionRequest>(
                [&](auto& ev)
                {
                    if (ev->Sender.NodeId() == f.Runtime.GetNodeId(f.NodeB)) {
                        auto& action = ev->Get()->Record;
                        UNIT_ASSERT_VALUES_EQUAL(
                            "getlinkstatusonvolume",
                            action.GetAction());
                        action.SetAction("unknown-action");
                        reachedPeer = true;
                    }
                });
        auto response = ExecuteStatusAction(f.A, link);
        UNIT_ASSERT(reachedPeer);
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, response->GetStatus());
        UNIT_ASSERT_STRING_CONTAINS(
            response->GetError().GetMessage(),
            "No suitable action");
        UNIT_ASSERT(response->Record.GetOutput().empty());
    }

    Y_UNIT_TEST(ShouldCheckAddressBeforeReadingVolume)
    {
        TStatusFixture f;
        // A stale route to A reaches B. Both cells use the same disk name.
        auto frontend = f.CreateFrontend({{"cell-a", f.NodeB}});
        f.A.CreateVolume("disk");
        f.B.CreateVolume("disk");
        auto link = MakeCrossCellStatusRequest("disk", "disk");
        UpdateFollowerForStatusTest(f.B, link, NProto::LINK_ACTION_CREATE);
        const auto misrouted = ExecuteStatusAction(frontend, link);
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, misrouted->GetStatus());
        UNIT_ASSERT_STRING_CONTAINS(
            misrouted->GetErrorReason(),
            "reached cell");

        // The addressed action requires a complete address and reads only
        // an endpoint of this link. It never searches the other volume.
        link.MutableHeaders()->SetCellId("cell-b");
        auto checkInvalidAddress = [&](const char* reason)
        {
            const auto response =
                ExecuteStatusAction(f.B, link, "getlinkstatusonvolume");
            UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, response->GetStatus());
            UNIT_ASSERT_STRING_CONTAINS(response->GetErrorReason(), reason);
        };
        checkInvalidAddress("both link endpoints are required");   // no DiskId
        link.SetDiskId("other");
        checkInvalidAddress("does not match leader");
        link.SetDiskId("disk");
        const auto valid =
            ExecuteStatusAction(f.B, link, "getlinkstatusonvolume");
        UNIT_ASSERT_VALUES_EQUAL(S_OK, valid->GetStatus());
        link.ClearLeaderCellId();
        checkInvalidAddress("both link endpoints are required");
    }

    Y_UNIT_TEST(ShouldReadCrossCellLinkStatusFromSource)
    {
        TStatusFixture f;
        ConnectStatusCells(f.B, f.Runtime, {{"cell-a", f.NodeA}});
        auto frontend = f.CreateFrontend({{"cell-a", f.NodeA}});
        f.A.CreateVolume("disk");
        f.B.CreateVolume("disk");
        const auto link = MakeCrossCellStatusRequest("disk", "disk");
        UpdateFollowerForStatusTest(f.B, link, NProto::LINK_ACTION_CREATE);

        // Give the source a distinguishable result. The real follower stays
        // in Preparing with no progress.
        NProto::TGetLinkStatusResponse sourceStatus;
        auto observer =
            f.Runtime.AddObserver<TEvVolume::TEvGetLinkStatusResponse>(
                [&](auto& ev)
                {
                    if (ev->Recipient.NodeId() ==
                        f.Runtime.GetNodeId(f.NodeA)) {
                        ev->Get()->Record = sourceStatus;
                    }
                });
        sourceStatus.SetMigratedBytes(4096);
        for (auto state:
             {NProto::LINK_STATUS_PREPARING, NProto::LINK_STATUS_ERROR})
        {
            sourceStatus.SetStatus(state);
            sourceStatus.SetErrorMessage(
                state == NProto::LINK_STATUS_ERROR ? "copy failed" : "");
            for (auto* entry: {&f.A, &f.B, &frontend}) {
                const auto status = GetLinkStatus(*entry, link);
                UNIT_ASSERT_EQUAL(state, status.GetStatus());
                UNIT_ASSERT_VALUES_EQUAL(4096, status.GetMigratedBytes());
                UNIT_ASSERT_VALUES_EQUAL(
                    sourceStatus.GetErrorMessage(),
                    status.GetErrorMessage());
            }
        }

        // A source failure must reach the caller even when the follower exists.
        *sourceStatus.MutableError() =
            MakeError(E_REJECTED, "source unavailable");
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            ExecuteStatusAction(frontend, link)->GetStatus());
    }

    Y_UNIT_TEST(ShouldKeepLinkNotFoundWhenFollowerVolumeIsAbsent)
    {
        TStatusFixture f;
        ConnectStatusCells(f.A, f.Runtime, {{"cell-b", f.NodeB}});
        ConnectStatusCells(f.B, f.Runtime, {{"cell-a", f.NodeA}});
        auto frontend =
            f.CreateFrontend({{"cell-a", f.NodeA}, {"cell-b", f.NodeB}});
        const auto link = MakeCrossCellStatusRequest("source", "missing");
        f.A.CreateVolume("source");
        for (auto* entry: {&f.A, &f.B, &frontend}) {
            UNIT_ASSERT_EQUAL(
                NProto::LINK_STATUS_NOT_FOUND,
                GetLinkStatus(*entry, link).GetStatus());
        }

        // Once the source is gone, a failed follower lookup reaches the caller.
        DestroySourceForStatusTest(f, link.GetLeaderDiskId());
        {
            auto observer =
                f.Runtime.AddObserver<TEvService::TEvExecuteActionResponse>(
                    [&](auto& ev)
                    {
                        if (ev->Recipient.NodeId() ==
                            f.Runtime.GetNodeId(f.NodeB)) {
                            *ev->Get()->Record.MutableError() =
                                MakeError(E_REJECTED, "follower unavailable");
                        }
                    });
            UNIT_ASSERT_VALUES_EQUAL(
                E_REJECTED,
                ExecuteStatusAction(f.A, link)->GetStatus());
        }

        // With both endpoints absent, an unrelated -copy must not supply a
        // status.
        f.B.CreateVolume("missing-copy");
        auto response = ExecuteStatusAction(frontend, link);
        UNIT_ASSERT_C(
            IsNotFoundSchemeShardError(response->GetError()),
            FormatError(response->GetError()));
    }

    Y_UNIT_TEST(ShouldPreservePeerStatusOutput)
    {
        TStatusFixture f;
        auto frontend = f.CreateFrontend({{"cell-a", f.NodeA}});
        f.A.CreateVolume("source");
        const auto link = MakeCrossCellStatusRequest("source", "target");
        TString output =
            R"({"Status":"LINK_STATUS_PREPARING","FutureField":42})";
        auto observer =
            f.Runtime.AddObserver<TEvCellProxy::TEvExecuteActionResponse>(
                [&](auto& ev) { ev->Get()->Output = output; });
        const auto result = ExecuteStatusAction(frontend, link);
        UNIT_ASSERT_VALUES_EQUAL(S_OK, result->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(output, result->Record.GetOutput());

        output = "{}";
        UNIT_ASSERT_VALUES_EQUAL(
            E_FAIL,
            ExecuteStatusAction(frontend, link)->GetStatus());
    }

    Y_UNIT_TEST(ShouldUseSameCellCopyAliasFromAnyEntryCell)
    {
        TStatusFixture f;
        ConnectStatusCells(f.B, f.Runtime, {{"cell-a", f.NodeA}});

        NProto::TGetLinkStatusRequest link;
        link.SetLeaderDiskId("source");
        link.SetFollowerDiskId("target");
        link.SetLeaderCellId("cell-a");
        link.SetFollowerCellId("cell-a");

        // Resolving source via its -copy returns NOT_FOUND. An exact lookup
        // would miss source entirely and return PREPARING from target.
        f.A.CreateVolume("source-copy");
        f.A.CreateVolume("target");
        UpdateFollowerForStatusTest(f.A, link, NProto::LINK_ACTION_CREATE);

        for (auto* entry: {&f.A, &f.B}) {
            UNIT_ASSERT_EQUAL(
                NProto::LINK_STATUS_NOT_FOUND,
                GetLinkStatus(*entry, link).GetStatus());
        }
    }
}

}   // namespace NCloud::NBlockStore::NStorage
