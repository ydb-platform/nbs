#include "service_ut_link.h"

#include <cloud/blockstore/libs/common/constants.h>
#include <cloud/blockstore/libs/storage/api/cell_proxy.h>
#include <cloud/blockstore/libs/storage/api/ss_proxy.h>
#include <cloud/blockstore/libs/storage/api/volume.h>
#include <cloud/blockstore/libs/storage/api/volume_proxy.h>
#include <cloud/blockstore/libs/storage/core/config.h>
#include <cloud/blockstore/libs/storage/core/proto_helpers.h>
#include <cloud/blockstore/libs/storage/volume/model/helpers.h>
#include <cloud/blockstore/libs/storage/volume/volume_events_private.h>
#include <cloud/blockstore/private/api/protos/checkpoints.pb.h>
#include <cloud/blockstore/private/api/protos/volume.pb.h>

#include <contrib/ydb/core/testlib/tablet_helpers.h>

#include <library/cpp/json/json_writer.h>

#include <util/generic/algorithm.h>
#include <util/generic/scope.h>
#include <util/string/join.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

void SendLinkAction(
    TServiceClient& service,
    const TString& action,
    const NProto::TGetLinkStatusRequest& request)
{
    TString input;
    UNIT_ASSERT(
        google::protobuf::util::MessageToJsonString(request, &input).ok());
    service.SendExecuteActionRequest(action, input);
}

auto ExecuteStatusAction(
    TServiceClient& service,
    const NProto::TGetLinkStatusRequest& request)
{
    SendLinkAction(service, "getlinkstatus", request);
    return service.RecvExecuteActionResponse();
}

auto DestroyLinkSource(
    TServiceClient& service,
    const NProto::TGetLinkStatusRequest& request)
{
    SendLinkAction(service, "destroylinksource", request);
    return service.RecvExecuteActionResponse();
}

NProto::TGetLinkStatusResponse ParseLinkStatus(
    const TEvService::TEvExecuteActionResponse& response)
{
    UNIT_ASSERT_C(
        !HasError(response.GetError()),
        FormatError(response.GetError()));
    NProto::TGetLinkStatusResponse proto;
    UNIT_ASSERT_C(
        google::protobuf::util::JsonStringToMessage(
            response.Record.GetOutput(),
            &proto)
            .ok(),
        response.Record.GetOutput());
    return proto;
}

NProto::TGetLinkStatusResponse GetLinkStatus(
    TServiceClient& service,
    const NProto::TGetLinkStatusRequest& request)
{
    auto response = ExecuteStatusAction(service, request);
    return ParseLinkStatus(*response);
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

// RequestedEndpoint belongs to the action JSON, not the tablet protobuf.
NJson::TJsonValue MakeStatusInput(const NProto::TGetLinkStatusRequest& link)
{
    NJson::TJsonValue input;
    input["LeaderDiskId"] = link.GetLeaderDiskId();
    input["LeaderCellId"] = link.GetLeaderCellId();
    input["FollowerDiskId"] = link.GetFollowerDiskId();
    input["FollowerCellId"] = link.GetFollowerCellId();
    return input;
}

NProto::TUpdateLinkOnFollowerRequest MakeFollowerUpdate(
    const NProto::TGetLinkStatusRequest& link,
    const TString& uuid,
    NProto::ELinkAction action)
{
    NProto::TUpdateLinkOnFollowerRequest record;
    record.SetDiskId(link.GetFollowerDiskId());
    record.SetLeaderDiskId(link.GetLeaderDiskId());
    record.SetLeaderCellId(link.GetLeaderCellId());
    record.SetFollowerCellId(link.GetFollowerCellId());
    record.SetLinkUUID(uuid);
    record.SetAction(action);
    return record;
}

void UpdateFollower(
    TServiceClient& service,
    const NProto::TGetLinkStatusRequest& link,
    NProto::ELinkAction action)
{
    // Seed the actual follower state without running the copy engine.
    auto request =
        std::make_unique<TEvService::TEvUpdateLinkOnFollowerRequest>();
    request->Record = MakeFollowerUpdate(link, "link-uuid", action);
    service.SendRequest(MakeVolumeProxyServiceId(), std::move(request));
    const auto response = service.RecvUpdateLinkOnFollowerResponse();
    UNIT_ASSERT_VALUES_EQUAL_C(
        S_OK,
        response->GetStatus(),
        response->GetErrorReason());
}

// Destroy only the physical source and wait for VolumeProxy to forget it.
void DestroySource(TLinkStatusFixture& f, const TString& diskId)
{
    f.A.DestroyVolume(diskId);

    // An open pipe can still reach the source tablet after DestroyVolume.
    bool removed = false;
    for (ui32 i = 0; i != 10; ++i) {
        auto stat = f.A.CreateStatVolumeRequest(diskId);
        stat->Record.MutableHeaders()->SetExactDiskIdMatch(true);
        f.A.SendRequest(MakeVolumeProxyServiceId(), std::move(stat));
        const auto response = f.A.RecvStatVolumeResponse();
        if (IsNotFoundSchemeShardError(response->GetError())) {
            removed = true;
            break;
        }
        f.Runtime.DispatchEvents(TDispatchOptions(), TDuration::Seconds(1));
    }
    UNIT_ASSERT_C(removed, "VolumeProxy still resolves the deleted source");
}

// Advance to the first cleanup attempt and wait for the follower to persist
// completion. Poll through the same entry point as the orchestrator.
NProto::TGetLinkStatusResponse WaitForRemoteCleanup(
    TLinkStatusFixture& f,
    const NProto::TGetLinkStatusRequest& link)
{
    f.Runtime.AdvanceCurrentTime(TDuration::Seconds(30));
    for (ui32 i = 0; i != 10; ++i) {
        f.Runtime.DispatchEvents(TDispatchOptions(), TDuration::Seconds(1));
        auto status = GetLinkStatus(f.A, link);
        if (status.GetStatus() == NProto::LINK_STATUS_COMPLETED) {
            return status;
        }
        UNIT_ASSERT_EQUAL_C(
            NProto::LINK_STATUS_LEADERSHIP_TRANSFERRED,
            status.GetStatus(),
            status.ShortDebugString());
    }
    UNIT_FAIL("The follower did not commit source cleanup");
    return {};
}

////////////////////////////////////////////////////////////////////////////////

// Drive the coordinator directly to control when each link transition happens.
struct TRemoteLinkFixture: TLinkStatusFixture
{
    const NProto::TGetLinkStatusRequest Link =
        MakeCrossCellStatusRequest("source", "follower");

    TRemoteLinkFixture()
    {
        A.CreateVolume(Link.GetLeaderDiskId());
        B.CreateVolume(Link.GetFollowerDiskId());
    }

    void SendCreate()
    {
        auto request =
            std::make_unique<TEvVolume::TEvLinkLeaderVolumeToFollowerRequest>();
        auto& record = request->Record;
        record.MutableHeaders()->SetExactDiskIdMatch(true);
        record.SetDiskId(Link.GetLeaderDiskId());
        record.SetLeaderCellId(Link.GetLeaderCellId());
        record.SetFollowerDiskId(Link.GetFollowerDiskId());
        record.SetFollowerCellId(Link.GetFollowerCellId());
        A.SendRequest(MakeVolumeProxyServiceId(), std::move(request));
    }

    TString Create()
    {
        // A remote follower must never be resolved by the source's SSProxy.
        const auto sourceNode = Runtime.GetNodeId(NodeA);
        using TDescribe = TEvSSProxy::TEvDescribeVolumeRequest;
        auto observer = Runtime.AddObserver<TDescribe>(
            [&](auto& ev)
            {
                if (ev->Sender.NodeId() == sourceNode) {
                    UNIT_ASSERT_VALUES_UNEQUAL(
                        Link.GetFollowerDiskId(),
                        ev->Get()->DiskId);
                }
            });

        SendCreate();
        const auto response =
            A.RecvResponse<TEvVolume::TEvLinkLeaderVolumeToFollowerResponse>();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->GetStatus(),
            response->GetErrorReason());
        UNIT_ASSERT(response->Record.GetLinkUUID());

        // The source restarts its partitions after replying to Create.
        A.WaitForVolume(Link.GetLeaderDiskId());
        return response->Record.GetLinkUUID();
    }

    // Persist the source ACK without waiting for the background copy.
    void CommitHandover(const TString& uuid)
    {
        const auto tabletId = SourceTabletId(Link.GetLeaderDiskId());

        using TUpdate = TEvVolumePrivate::TEvUpdateFollowerStateRequest;
        auto update = std::make_unique<TUpdate>(TFollowerDiskInfo{
            .Link = {.LinkUUID = uuid},
            .CreatedAt = Runtime.GetCurrentTime(),
            .State = TFollowerDiskInfo::EState::LeadershipTransferred,
            .MediaKind = NProto::STORAGE_MEDIA_SSD});
        A.SendRequest(
            NKikimr::ResolveTablet(Runtime, tabletId, NodeA),
            std::move(update));
        const auto response =
            A.RecvResponse<TEvVolumePrivate::TEvUpdateFollowerStateResponse>();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->GetStatus(),
            response->GetErrorReason());
    }

    void SendDestroy()
    {
        A.SendDestroyVolumeLinkRequest(
            Link.GetLeaderDiskId(),
            Link.GetFollowerDiskId(),
            Link.GetFollowerCellId());
    }

    // Read each side directly so a fallback cannot hide a missing update.
    void CheckBoth(NProto::ELinkStatus expected, const TString& uuid)
    {
        auto check = [&](TServiceClient& service, const TString& diskId)
        {
            auto request =
                std::make_unique<TEvVolume::TEvGetLinkStatusRequest>();
            request->Record = Link;
            request->Record.SetDiskId(diskId);
            request->Record.MutableHeaders()->SetExactDiskIdMatch(true);
            service.SendRequest(MakeVolumeProxyServiceId(), std::move(request));
            const auto response =
                service.RecvResponse<TEvVolume::TEvGetLinkStatusResponse>();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
            UNIT_ASSERT_EQUAL(expected, response->Record.GetStatus());
            UNIT_ASSERT_VALUES_EQUAL(uuid, response->Record.GetLinkUUID());
        };

        check(A, Link.GetLeaderDiskId());
        check(B, Link.GetFollowerDiskId());
    }

    template <typename TEvent, typename TSend>
    std::unique_ptr<IEventHandle> HoldRequest(TSend send)
    {
        return HoldMatchingRequest(
            [](IEventHandle& event)
            {
                return event.GetTypeRewrite() == TEvent::EventType;
            },
            std::move(send));
    }

    // Pause the conditional drop after all source checks have passed.
    std::unique_ptr<IEventHandle> HoldSourceDrop()
    {
        auto cleanup = Link;
        cleanup.SetLinkUUID(Create());
        CommitHandover(cleanup.GetLinkUUID());

        using TModify = TEvSSProxy::TEvModifyVolumeRequest;
        auto event = HoldRequest<TModify>(
            [&] { SendLinkAction(A, "destroylinksource", cleanup); });
        const auto* request = event->Get<TModify>();
        UNIT_ASSERT(request->ApplyIf.GetPathId());
        UNIT_ASSERT(request->ApplyIf.HasPathVersion());
        UNIT_ASSERT_VALUES_EQUAL(0, request->FillGeneration);
        return event;
    }
};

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

TLinkStatusFixture::TLinkStatusFixture(NProto::TStorageServiceConfig config)
    : NodeA(CreateCellNode(Env, "cell-a", config))
    , NodeB(CreateCellNode(Env, "cell-b", std::move(config)))
{
    InitializeCellProxy(A, Runtime, {{"cell-b", NodeB}});
    InitializeCellProxy(B, Runtime, {{"cell-a", NodeA}});
}

ui64 TLinkStatusFixture::SourceTabletId(const TString& diskId)
{
    A.SendRequest(
        MakeSSProxyServiceId(),
        std::make_unique<TEvSSProxy::TEvDescribeVolumeRequest>(
            diskId,
            true /* exactDiskIdMatch */));
    const auto response =
        A.RecvResponse<TEvSSProxy::TEvDescribeVolumeResponse>();
    UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
    return response->PathDescription.GetBlockStoreVolumeDescription()
        .GetVolumeTabletId();
}

NProto::TGetLinkStatusResponse TLinkStatusFixture::Status(
    const TString& source,
    const TString& target)
{
    return GetLinkStatus(A, MakeCrossCellStatusRequest(source, target));
}

std::unique_ptr<IEventHandle> TLinkStatusFixture::HoldMatchingRequest(
    std::function<bool(IEventHandle&)> match,
    std::function<void()> send)
{
    std::unique_ptr<IEventHandle> held;
    TTestActorRuntimeBase::TEventFilter previous;
    previous = Runtime.SetEventFilter(
        [&](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event)
        {
            if (!held && match(*event)) {
                held.reset(event.Release());
                return true;
            }
            return previous && previous(runtime, event);
        });
    Y_DEFER
    {
        Runtime.SetEventFilter(previous);
    };

    send();
    TDispatchOptions options;
    options.CustomFinalCondition = [&] { return held != nullptr; };
    Runtime.DispatchEvents(options, TDuration::Seconds(10));
    UNIT_ASSERT(held);
    return held;
}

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

    Y_UNIT_TEST(ShouldMatchLocalLinkOnlyInItsOwnCell)
    {
        TTestEnv env(1, 1, 4);
        ui32 nodeIdx = SetupTestEnvWithCellId(env, "cell-a");

        auto& runtime = env.GetRuntime();
        TServiceClient service(runtime, nodeIdx);
        service.CreateVolume("vol-1", DefaultBlocksCount);
        service.CreateVolume("vol-2", DefaultBlocksCount);

        service.CreateVolumeLink("vol-1", "vol-2", "cell-a");

        // Cell ids are matched strictly once filled in.
        auto linkStatus = GetLinkStatus(service, "vol-1", "vol-2", "cell-b");
        UNIT_ASSERT_EQUAL_C(
            NProto::ELinkStatus::LINK_STATUS_NOT_FOUND,
            linkStatus.GetStatus(),
            linkStatus.ShortDebugString());
        {
            // The local link cannot supply a UUID for a different cell.
            service.SendDestroyVolumeLinkRequest("vol-1", "vol-2", "cell-b");
            auto response = service.RecvDestroyVolumeLinkResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_INVALID_STATE,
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

        // DM supplies both cell IDs even on a node with no configured cell.
        auto request = MakeCrossCellStatusRequest("vol-1", "vol-2");
        request.SetFollowerCellId("cell-a");
        UNIT_ASSERT_EQUAL(
            NProto::LINK_STATUS_NOT_FOUND,
            GetLinkStatus(oldService, request).GetStatus());

        // With only the follower cell specified, both reads stay local.
        request.ClearLeaderCellId();
        UNIT_ASSERT_EQUAL(
            NProto::LINK_STATUS_NOT_FOUND,
            GetLinkStatus(oldService, request).GetStatus());

        // The missing source forces a lookup of the follower via its alias.
        oldService.CreateVolume("target-copy");
        request.SetLeaderDiskId("missing");
        request.SetFollowerDiskId("target");
        UNIT_ASSERT_EQUAL(
            NProto::LINK_STATUS_NOT_FOUND,
            GetLinkStatus(oldService, request).GetStatus());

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
        TLinkStatusFixture f;
        TServiceClient frontend(f.Runtime, CreateCellNode(f.Env, "cell-c"));
        InitializeCellProxy(
            frontend,
            f.Runtime,
            {{"cell-a", f.NodeA}, {"cell-b", f.NodeB}});
        const auto link = MakeCrossCellStatusRequest("disk", "disk");
        f.A.CreateVolume("disk");

        // The source exists but has no link yet. The follower is absent.
        UNIT_ASSERT_EQUAL(
            NProto::LINK_STATUS_NOT_FOUND,
            GetLinkStatus(f.B, link).GetStatus());

        auto target = f.B.CreateCreateVolumeRequest(link.GetFollowerDiskId());
        target->Record.SetTagsStr("source-disk-id=cell-a/disk,keep=custom");
        f.B.SendRequest(MakeStorageServiceId(), std::move(target));
        const auto created = f.B.RecvCreateVolumeResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            created->GetStatus(),
            created->GetErrorReason());

        f.Runtime.EnableScheduleForActor(MakeCellProxyServiceId());
        UpdateFollower(f.B, link, NProto::LINK_ACTION_CREATE);

        // Without RequestedEndpoint, B still asks A even if the client
        // supplies a DiskId and B already has a PREPARING link.
        auto clientRequest = link;
        clientRequest.SetDiskId("disk");
        clientRequest.MutableHeaders()->SetCellId("cell-b");
        UNIT_ASSERT_EQUAL(
            NProto::LINK_STATUS_NOT_FOUND,
            GetLinkStatus(f.B, clientRequest).GetStatus());

        UpdateFollower(f.B, link, NProto::LINK_ACTION_COMPLETED);

        // Simulate retry after the first destroy succeeded but its reply was
        // lost. Cell B must confirm absence in A even with identical disk ids.
        DestroySource(f, link.GetLeaderDiskId());
        const auto status = WaitForRemoteCleanup(f, link);
        UNIT_ASSERT_VALUES_EQUAL("link-uuid", status.GetLinkUUID());
        UNIT_ASSERT_VALUES_EQUAL("cell-a", status.GetLeaderCellId());
        UNIT_ASSERT_VALUES_EQUAL("cell-b", status.GetFollowerCellId());

        const auto targetAfter = f.B.DescribeVolume(link.GetFollowerDiskId());
        const auto& tags = targetAfter->Record.GetVolume().GetTags();
        UNIT_ASSERT(!tags.contains("source-disk-id"));
        UNIT_ASSERT_VALUES_EQUAL("custom", tags.at("keep"));

        // From B only the leader lookup is remote. From C both reads are.
        for (auto* entry: {&f.B, &frontend}) {
            const auto result = GetLinkStatus(*entry, link);
            UNIT_ASSERT_EQUAL(
                NProto::LINK_STATUS_COMPLETED,
                result.GetStatus());
            UNIT_ASSERT_VALUES_EQUAL("link-uuid", result.GetLinkUUID());
        }
    }

    Y_UNIT_TEST(ShouldValidateRequestedEndpoint)
    {
        TLinkStatusFixture f;
        f.B.CreateVolume("disk");

        // Both cells use the same disk ID. Only the role selects the cell.
        auto input =
            MakeStatusInput(MakeCrossCellStatusRequest("disk", "disk"));

        auto readEndpoint = [&](TServiceClient& service,
                                const TString& endpoint)
        {
            input["RequestedEndpoint"] = endpoint;
            service.SendExecuteActionRequest(
                "getlinkstatus",
                NJson::WriteJson(input, false));
            return service.RecvExecuteActionResponse();
        };

        // B can answer, but an explicit read of the missing leader in A
        // must return the lookup error instead of querying B.
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            readEndpoint(f.B, "Follower")->GetStatus());
        const auto missingLeader = readEndpoint(f.A, "Leader");
        UNIT_ASSERT_C(
            IsNotFoundSchemeShardError(missingLeader->GetError()),
            FormatError(missingLeader->GetError()));

        const auto misrouted = readEndpoint(f.B, "Leader");
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, misrouted->GetStatus());
        UNIT_ASSERT_STRING_CONTAINS(
            misrouted->GetErrorReason(),
            "reached cell");

        // A malformed forwarded request must never start a fresh lookup.
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            readEndpoint(f.B, "")->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            readEndpoint(f.B, "Other")->GetStatus());
        input.EraseValue("LeaderCellId");
        const auto incomplete = readEndpoint(f.B, "Follower");
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, incomplete->GetStatus());
        UNIT_ASSERT_STRING_CONTAINS(
            incomplete->GetErrorReason(),
            "LeaderCellId");
    }

    Y_UNIT_TEST(ShouldForwardRemoteSourceStatusAndErrors)
    {
        TLinkStatusFixture f;
        const auto link = MakeCrossCellStatusRequest("source", "target");
        f.A.CreateVolume("source");

        // Preserve the peer's full reply, including fields unknown here.
        TString output =
            R"({"Status":"LINK_STATUS_ERROR","ErrorMessage":"copy failed",)"
            R"("MigratedBytes":"4096","FutureField":42})";
        auto observer =
            f.Runtime.AddObserver<TEvCellProxy::TEvExecuteActionResponse>(
                [&](auto& ev) { ev->Get()->Output = output; });
        const auto result = ExecuteStatusAction(f.B, link);
        UNIT_ASSERT_VALUES_EQUAL(S_OK, result->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(output, result->Record.GetOutput());

        // Neither error allows a fallback to the follower.
        output = "{}";
        UNIT_ASSERT_VALUES_EQUAL(
            E_FAIL,
            ExecuteStatusAction(f.B, link)->GetStatus());
        output.clear();
        NProto::TGetLinkStatusResponse failure;
        *failure.MutableError() = MakeError(E_REJECTED, "source unavailable");
        UNIT_ASSERT(
            google::protobuf::util::MessageToJsonString(failure, &output).ok());
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            ExecuteStatusAction(f.B, link)->GetStatus());
    }

    Y_UNIT_TEST(ShouldResolveCopyAliasOnlyForSameCellLinks)
    {
        TLinkStatusFixture f;
        f.A.CreateVolume("source-copy");
        f.B.CreateVolume("target-copy");

        // Neither alias belongs to the cross-cell link.
        auto link = MakeCrossCellStatusRequest("source", "target");
        const auto response = ExecuteStatusAction(f.A, link);
        UNIT_ASSERT_C(
            IsNotFoundSchemeShardError(response->GetError()),
            FormatError(response->GetError()));

        // A same-cell lookup resolves source-copy and returns NOT_FOUND.
        // Skipping the alias would instead read PREPARING from target.
        link.SetFollowerCellId("cell-a");
        f.A.CreateVolume("target");
        UpdateFollower(f.A, link, NProto::LINK_ACTION_CREATE);
        for (auto* entry: {&f.A, &f.B}) {
            UNIT_ASSERT_EQUAL(
                NProto::LINK_STATUS_NOT_FOUND,
                GetLinkStatus(*entry, link).GetStatus());
        }
    }

    ////////////////////////////////////////////////////////////////////////////
    // Cross-cell link control.

    Y_UNIT_TEST(ShouldKeepSourceLinkUntilRemoteDestroySucceeds)
    {
        TRemoteLinkFixture f;
        const auto uuid = f.Create();
        f.CheckBoth(NProto::LINK_STATUS_PREPARING, uuid);

        // A misrouted DESTROY must leave both sides intact.
        {
            using TUpdate = TEvCellProxy::TEvUpdateLinkOnFollowerRequest;
            auto observer = f.Runtime.AddObserver<TUpdate>(
                [&](auto& ev)
                {
                    auto& record = ev->Get()->Record;
                    UNIT_ASSERT_EQUAL(
                        NProto::LINK_ACTION_DESTROY,
                        record.GetAction());
                    UNIT_ASSERT_VALUES_EQUAL(uuid, record.GetLinkUUID());
                    record.SetFollowerCellId("wrong-cell");
                });
            f.SendDestroy();
            UNIT_ASSERT_VALUES_EQUAL(
                E_ARGUMENT,
                f.A.RecvDestroyVolumeLinkResponse()->GetStatus());
        }
        f.CheckBoth(NProto::LINK_STATUS_PREPARING, uuid);

        // A successful retry removes the same link on both volumes.
        f.SendDestroy();
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            f.A.RecvDestroyVolumeLinkResponse()->GetStatus());
        f.CheckBoth(NProto::LINK_STATUS_NOT_FOUND, {});
    }

    Y_UNIT_TEST(ShouldCancelPendingRemoteCreationWithoutPublishingItsStatus)
    {
        TRemoteLinkFixture f;
        auto describe = f.HoldRequest<TEvCellProxy::TEvDescribeVolumeRequest>(
            [&] { f.SendCreate(); });

        // Both forms of getlinkstatus must ignore the internal lookup mode.
        // Only the unlink request can see the pending UUID.
        auto input = MakeStatusInput(f.Link);
        input["LookupMode"] = "LINK_LOOKUP_INCLUDE_PENDING_CREATION";
        auto checkHidden = [&]
        {
            f.A.SendExecuteActionRequest(
                "getlinkstatus",
                NJson::WriteJson(input, false));
            const auto response = f.A.RecvExecuteActionResponse();
            const auto status = ParseLinkStatus(*response);
            UNIT_ASSERT_EQUAL(
                NProto::LINK_STATUS_NOT_FOUND,
                status.GetStatus());
            UNIT_ASSERT(!status.GetLinkUUID());
        };

        checkHidden();
        input["RequestedEndpoint"] = "Leader";
        checkHidden();

        // Destroy can still pin the pending UUID and cancel the creator.
        f.SendDestroy();
        const auto destroyed = f.A.RecvDestroyVolumeLinkResponse();
        UNIT_ASSERT_C(
            !HasError(destroyed->GetError()),
            destroyed->GetErrorReason());
        using TLinkResponse = TEvVolume::TEvLinkLeaderVolumeToFollowerResponse;
        const auto cancelled = f.A.RecvResponse<TLinkResponse>();
        UNIT_ASSERT_VALUES_EQUAL(E_CANCELLED, cancelled->GetStatus());

        // Wait for the original creator to process the delayed description.
        bool creatorFinished = false;
        auto observer =
            f.Runtime.AddObserver<TEvVolumePrivate::TEvCreateLinkFinished>(
                [&](auto& ev)
                {
                    UNIT_ASSERT_VALUES_EQUAL(
                        E_CANCELLED,
                        ev->Get()->GetStatus());
                    creatorFinished = true;
                });
        f.Runtime.SendAsync(describe.release(), f.NodeA);
        TDispatchOptions options;
        options.CustomFinalCondition = [&]
        {
            return creatorFinished;
        };
        f.Runtime.DispatchEvents(options, TDuration::Seconds(10));
        UNIT_ASSERT(creatorFinished);
        f.CheckBoth(NProto::LINK_STATUS_NOT_FOUND, {});
    }

    Y_UNIT_TEST(ShouldKeepRecreatedLinkAfterDelayedRemoteDestroy)
    {
        TRemoteLinkFixture f;
        const auto oldUUID = f.Create();

        // Pause the first destroy after it has pinned the old UUID.
        using TUpdate = TEvCellProxy::TEvUpdateLinkOnFollowerRequest;
        auto delayed = f.HoldRequest<TUpdate>([&] { f.SendDestroy(); });
        const auto& record = delayed->Get<TUpdate>()->Record;
        UNIT_ASSERT_EQUAL(NProto::LINK_ACTION_DESTROY, record.GetAction());
        UNIT_ASSERT_VALUES_EQUAL(oldUUID, record.GetLinkUUID());

        // Remove and recreate the link at the same two addresses.
        f.SendDestroy();
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            f.A.RecvDestroyVolumeLinkResponse()->GetStatus());
        const auto newUUID = f.Create();
        UNIT_ASSERT_VALUES_UNEQUAL(oldUUID, newUUID);

        // Neither the delayed follower update nor the source unlink may win.
        f.Runtime.SendAsync(delayed.release(), f.NodeA);
        UNIT_ASSERT_VALUES_EQUAL(
            S_ALREADY,
            f.A.RecvDestroyVolumeLinkResponse()->GetStatus());
        f.CheckBoth(NProto::LINK_STATUS_PREPARING, newUUID);
    }

    Y_UNIT_TEST(ShouldLeaveRemoteFollowerUntouchedWithoutSourceIdentity)
    {
        TRemoteLinkFixture f;
        UpdateFollower(f.B, f.Link, NProto::LINK_ACTION_CREATE);
        ui32 updates = 0;
        auto observer =
            f.Runtime.AddObserver<TEvCellProxy::TEvUpdateLinkOnFollowerRequest>(
                [&](auto&) { ++updates; });

        // An existing source with no link cannot authorize remote removal.
        f.SendDestroy();
        UNIT_ASSERT_VALUES_EQUAL(
            E_INVALID_STATE,
            f.A.RecvDestroyVolumeLinkResponse()->GetStatus());

        // A missing physical source must not fall back to its copy alias.
        DestroySource(f, f.Link.GetLeaderDiskId());
        f.A.CreateVolume("source-copy");
        f.SendDestroy();
        const auto missing = f.A.RecvDestroyVolumeLinkResponse();
        UNIT_ASSERT(IsNotFoundSchemeShardError(missing->GetError()));
        UNIT_ASSERT_VALUES_EQUAL(0, updates);
    }

    ////////////////////////////////////////////////////////////////////////////
    // Cross-cell source cleanup.

    Y_UNIT_TEST(ShouldRejectCleanupWithoutMatchingCommittedHandover)
    {
        TRemoteLinkFixture f;
        const auto uuid = f.Create();
        auto cleanup = f.Link;
        auto destroy = [&]
        {
            return DestroyLinkSource(f.A, cleanup)->GetStatus();
        };

        // Reject incomplete identity and a request routed to the wrong cell.
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, destroy());
        cleanup.SetLinkUUID(uuid);
        const auto misrouted = DestroyLinkSource(f.B, cleanup);
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, misrouted->GetStatus());

        // Promotion may arrive before the source has persisted its ACK.
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, destroy());

        // Both status modes must ignore a caller-supplied cleanup UUID.
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            GetLinkStatus(f.A, cleanup).GetSourceVolumeTabletId());
        auto input = MakeStatusInput(cleanup);
        input["RequestedEndpoint"] = "Leader";
        input["LinkUUID"] = uuid;
        f.A.SendExecuteActionRequest(
            "getlinkstatus",
            NJson::WriteJson(input, false));
        const auto response = f.A.RecvExecuteActionResponse();
        const auto status = ParseLinkStatus(*response);
        UNIT_ASSERT_EQUAL(NProto::LINK_STATUS_PREPARING, status.GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(0, status.GetSourceVolumeTabletId());

        f.CheckBoth(NProto::LINK_STATUS_PREPARING, uuid);
        f.CommitHandover(uuid);

        // Neither the addresses nor the UUID alone authorize a drop.
        cleanup.SetLinkUUID("stale-uuid");
        UNIT_ASSERT_VALUES_EQUAL(E_PRECONDITION_FAILED, destroy());
        cleanup.SetLinkUUID(uuid);
        cleanup.SetFollowerDiskId("other-follower");
        UNIT_ASSERT_VALUES_EQUAL(E_PRECONDITION_FAILED, destroy());
        UNIT_ASSERT_EQUAL(
            NProto::LINK_STATUS_LEADERSHIP_TRANSFERRED,
            GetLinkStatus(f.A, f.Link).GetStatus());
    }

    Y_UNIT_TEST(ShouldCompleteRemoteTransferOnlyAfterSourceRemoval)
    {
        TRemoteLinkFixture f;
        f.Runtime.EnableScheduleForActor(MakeCellProxyServiceId());
        const auto uuid = f.Create();

        // Promote the real follower through the typed cross-cell entry.
        auto request =
            MakeFollowerUpdate(f.Link, uuid, NProto::LINK_ACTION_COMPLETED);
        f.A.SendRequest(
            MakeCellProxyServiceId(),
            std::make_unique<TEvCellProxy::TEvUpdateLinkOnFollowerRequest>(
                f.Link.GetFollowerCellId(),
                std::move(request),
                TDuration::Seconds(30)));
        using TResponse = TEvCellProxy::TEvUpdateLinkOnFollowerResponse;
        const auto promoted = f.A.RecvResponse<TResponse>();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            promoted->GetStatus(),
            promoted->GetErrorReason());
        f.CommitHandover(uuid);
        f.CheckBoth(NProto::LINK_STATUS_LEADERSHIP_TRANSFERRED, uuid);

        // B requests deletion in A. Only B may remain after the scheduled drop.
        const auto result = WaitForRemoteCleanup(f, f.Link);
        UNIT_ASSERT_VALUES_EQUAL(uuid, result.GetLinkUUID());
        f.B.DescribeVolume(f.Link.GetFollowerDiskId());

        // A retry must ignore a same-cell copy alias of the deleted source.
        f.A.CreateVolume("source-copy");
        auto retry = f.Link;
        retry.SetLinkUUID(uuid);
        UNIT_ASSERT_VALUES_EQUAL(
            S_ALREADY,
            DestroyLinkSource(f.A, retry)->GetStatus());
        f.A.DescribeVolume("source-copy");
    }

    Y_UNIT_TEST(ShouldRejectSuccessfulDropWhileSourceStillExists)
    {
        TRemoteLinkFixture f;
        auto drop = f.HoldSourceDrop();

        // A successful no-op from SchemeShard must not acknowledge cleanup.
        f.Runtime.Send(
            new IEventHandle(
                drop->Sender,
                MakeSSProxyServiceId(),
                new TEvSSProxy::TEvModifyVolumeResponse(),
                0,
                drop->Cookie),
            f.NodeA);
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            f.A.RecvExecuteActionResponse()->GetStatus());
        f.A.DescribeVolume(f.Link.GetLeaderDiskId());
    }

    Y_UNIT_TEST(ShouldPreserveRecreatedSourceAfterDelayedCleanup)
    {
        TRemoteLinkFixture f;
        auto delayed = f.HoldSourceDrop();

        // Reuse the name for an unrelated disk before the drop reaches SS.
        DestroySource(f, f.Link.GetLeaderDiskId());
        f.A.CreateVolume(f.Link.GetLeaderDiskId());
        f.Runtime.SendAsync(delayed.release(), f.NodeA);
        const auto response = f.A.RecvExecuteActionResponse();
        UNIT_ASSERT_C(
            HasError(response->GetError()),
            response->GetErrorReason());
        UNIT_ASSERT_VALUES_UNEQUAL(E_TIMEOUT, response->GetStatus());
        f.A.DescribeVolume(f.Link.GetLeaderDiskId());
    }

    ////////////////////////////////////////////////////////////////////////////
    // Copy requests arrive without a user mount. Only the target is needed.

    struct TCopyWriteFixture
    {
        const NProto::TGetLinkStatusRequest Link =
            MakeCrossCellStatusRequest("leader", "follower");
        const TString UUID = "link-uuid";
        TTestEnv Env{1, 1, 4};
        TServiceClient Service{
            Env.GetRuntime(),
            SetupTestEnvWithCellId(Env, Link.GetFollowerCellId())};

        TCopyWriteFixture()
        {
            Service.CreateVolume(Link.GetFollowerDiskId(), DefaultBlocksCount);
            Service.WaitForVolume(Link.GetFollowerDiskId());
        }

        // Exercise the same typed update that arrives from the source cell.
        void Update(NProto::ELinkAction action)
        {
            Service.UpdateLinkOnFollower(
                MakeFollowerUpdate(Link, UUID, action));
        }

        void MarkCopy(auto& request) const
        {
            auto* headers = request.Record.MutableHeaders();
            headers->SetClientId(TString(CopyVolumeClientId));
            headers->SetCellId(Link.GetFollowerCellId());
            headers->SetExactDiskIdMatch(true);
            headers->SetCopyLinkUUID(UUID);
            request.CallContext->IsCellCopy = true;
        }

        auto MakeWrite()
        {
            auto request = Service.CreateWriteBlocksRequest(
                Link.GetFollowerDiskId(),
                TBlockRange64::WithLength(0, 2),
                {},
                'a');
            MarkCopy(*request);
            return request;
        }

        auto MakeLocalWrite(const TString& data)
        {
            auto request =
                std::make_unique<TEvService::TEvWriteBlocksLocalRequest>();
            request->Record.SetDiskId(Link.GetFollowerDiskId());
            request->Record.SetStartIndex(1);
            request->Record.SetBlockSize(DefaultBlockSize);
            request->Record.BlocksCount = data.size() / DefaultBlockSize;
            request->Record.Sglist =
                TGuardedSgList({TBlockDataRef(data.data(), data.size())});
            MarkCopy(*request);
            return request;
        }

        template <typename TMethod>
        void Send(
            std::unique_ptr<typename TMethod::TRequest> request,
            ui32 expected)
        {
            Service.SendRequest(MakeStorageServiceId(), std::move(request));
            const auto response =
                Service.RecvResponse<typename TMethod::TResponse>();
            UNIT_ASSERT_VALUES_EQUAL_C(
                expected,
                response->GetStatus(),
                response->GetErrorReason());
        }
    };

    Y_UNIT_TEST(ShouldValidateCopyDestinationBeforeForwarding)
    {
        TCopyWriteFixture f;
        f.Update(NProto::LINK_ACTION_CREATE);
        using TWrite = TEvService::TWriteBlocksMethod;

        // A wire UUID cannot substitute for the local receiver marker.
        auto untrusted = f.MakeWrite();
        untrusted->CallContext->IsCellCopy = false;
        f.Send<TWrite>(std::move(untrusted), E_UNAUTHORIZED);

        // A marked request must identify the exact target and reserved client.
        auto unnamed = f.MakeWrite();
        unnamed->Record.ClearDiskId();
        f.Send<TWrite>(std::move(unnamed), E_ARGUMENT);

        auto misrouted = f.MakeWrite();
        misrouted->Record.MutableHeaders()->SetCellId("cell-c");
        f.Send<TWrite>(std::move(misrouted), E_ARGUMENT);

        auto inexact = f.MakeWrite();
        inexact->Record.MutableHeaders()->SetExactDiskIdMatch(false);
        f.Send<TWrite>(std::move(inexact), E_ARGUMENT);

        auto ordinary = f.MakeWrite();
        ordinary->Record.MutableHeaders()->SetClientId("ordinary-client");
        f.Send<TWrite>(std::move(ordinary), E_ARGUMENT);
    }

    Y_UNIT_TEST(ShouldRejectRemoteWritesForALocalLink)
    {
        TCopyWriteFixture f;
        auto local = f.Link;
        local.SetLeaderCellId(local.GetFollowerCellId());
        UpdateFollower(f.Service, local, NProto::LINK_ACTION_CREATE);

        // Even a matching UUID does not turn a local link into a remote one.
        f.Send<TEvService::TWriteBlocksMethod>(
            f.MakeWrite(),
            E_PRECONDITION_FAILED);
    }

    Y_UNIT_TEST(ShouldValidateCopyBlocksWithoutMountGeometry)
    {
        TCopyWriteFixture f;
        f.Update(NProto::LINK_ACTION_CREATE);
        using TWrite = TEvService::TWriteBlocksMethod;

        // Correctly sized buffers cannot override a wrong declared block size.
        auto wrongSize = f.MakeWrite();
        wrongSize->Record.SetBlockSize(2 * DefaultBlockSize);
        f.Send<TWrite>(std::move(wrongSize), E_ARGUMENT);

        // Two blocks packed into one buffer violate the wire format.
        auto packed = f.MakeWrite();
        *packed->Record.MutableBlocks()->MutableBuffers(1) =
            TString(2 * DefaultBlockSize, 'a');
        f.Send<TWrite>(std::move(packed), E_ARGUMENT);

        // The total byte count is aligned but neither buffer is a whole block.
        auto unaligned = f.MakeWrite();
        auto* blocks = unaligned->Record.MutableBlocks();
        blocks->MutableBuffers(0)->pop_back();
        blocks->MutableBuffers(1)->push_back('a');
        f.Send<TWrite>(std::move(unaligned), E_ARGUMENT);

        auto empty = f.MakeWrite();
        empty->Record.ClearBlocks();
        f.Send<TWrite>(std::move(empty), E_ARGUMENT);

        // The common range check still enforces the end of the follower.
        auto outside = f.MakeWrite();
        outside->Record.SetStartIndex(DefaultBlocksCount - 1);
        f.Send<TWrite>(std::move(outside), E_ARGUMENT);

        auto zero = f.Service.CreateZeroBlocksRequest(
            f.Link.GetFollowerDiskId(),
            0,
            {});
        f.MarkCopy(*zero);
        zero->Record.SetBlocksCount(0);
        f.Send<TEvService::TZeroBlocksMethod>(std::move(zero), E_ARGUMENT);
    }

    Y_UNIT_TEST(ShouldRejectInvalidLocalCopyBuffers)
    {
        TCopyWriteFixture f;
        f.Update(NProto::LINK_ACTION_CREATE);
        using TLocal = TEvService::TWriteBlocksLocalMethod;
        const TString block(DefaultBlockSize, 'b');

        // Reject inconsistent geometry before the conversion actor copies data.
        auto shortBuffer = f.MakeLocalWrite(block);
        shortBuffer->Record.BlocksCount = 2;
        f.Send<TLocal>(std::move(shortBuffer), E_ARGUMENT);

        // A cancelled request no longer owns readable memory.
        auto closed = f.MakeLocalWrite(block);
        closed->Record.Sglist.Close();
        f.Send<TLocal>(std::move(closed), E_CANCELLED);
    }

    Y_UNIT_TEST(ShouldAcceptCopyWritesOnlyForTheActiveFollowerLink)
    {
        TCopyWriteFixture f;
        const auto& target = f.Link.GetFollowerDiskId();
        f.Update(NProto::LINK_ACTION_CREATE);

        // Write both blocks and zero the first one without a session.
        f.Send<TEvService::TWriteBlocksMethod>(f.MakeWrite(), S_OK);
        auto zero = f.Service.CreateZeroBlocksRequest(target, 0, {});
        f.MarkCopy(*zero);
        f.Send<TEvService::TZeroBlocksMethod>(std::move(zero), S_OK);

        // Observe the serialized write before it enters VolumeProxy.
        ui32 bufferCount = 0;
        auto observer =
            f.Env.GetRuntime().AddObserver<TEvService::TEvWriteBlocksRequest>(
                [&](auto& ev)
                {
                    if (ev->Recipient == MakeVolumeProxyServiceId() &&
                        ev->Get()->Record.GetHeaders().GetCopyLinkUUID() ==
                            f.UUID)
                    {
                        bufferCount =
                            ev->Get()->Record.GetBlocks().BuffersSize();
                    }
                });

        // One local SG segment must become two distinct target blocks.
        const TString first(DefaultBlockSize, 'b');
        const TString second(DefaultBlockSize, 'c');
        const TString localData = first + second;
        using TLocal = TEvService::TWriteBlocksLocalMethod;
        f.Send<TLocal>(f.MakeLocalWrite(localData), S_OK);
        UNIT_ASSERT_VALUES_EQUAL(2, bufferCount);

        // Neither another link nor the old writer after promotion may mutate B.
        auto stale = f.Service.CreateZeroBlocksRequest(target, 1, {});
        f.MarkCopy(*stale);
        stale->Record.MutableHeaders()->SetCopyLinkUUID("stale-link");
        f.Send<TEvService::TZeroBlocksMethod>(
            std::move(stale),
            E_PRECONDITION_FAILED);
        f.Update(NProto::LINK_ACTION_COMPLETED);
        const auto mount = f.Service.MountVolume(target);
        f.Send<TEvService::TWriteBlocksMethod>(
            f.MakeWrite(),
            E_PRECONDITION_FAILED);

        // A normal client must see the zero and both locally written blocks.
        const auto& sessionId = mount->Record.GetSessionId();
        auto read = [&](ui32 blockIndex)
        {
            auto response = f.Service.ReadBlocks(target, blockIndex, sessionId);
            return response->Record.GetBlocks().GetBuffers(0);
        };
        const auto zeroed = read(0);
        UNIT_ASSERT(
            zeroed.empty() || zeroed == TString(DefaultBlockSize, '\0'));
        UNIT_ASSERT_VALUES_EQUAL(first, read(1));
        UNIT_ASSERT_VALUES_EQUAL(second, read(2));
    }
}

}   // namespace NCloud::NBlockStore::NStorage
