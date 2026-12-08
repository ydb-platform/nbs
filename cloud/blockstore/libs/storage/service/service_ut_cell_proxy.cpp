#include "service_ut.h"

#include <cloud/blockstore/libs/storage/api/cell_proxy.h>
#include <cloud/blockstore/libs/storage/api/ss_proxy.h>
#include <cloud/blockstore/libs/storage/api/volume.h>
#include <cloud/blockstore/libs/storage/api/volume_proxy.h>
#include <cloud/blockstore/libs/storage/core/config.h>
#include <cloud/blockstore/libs/storage/core/proto_helpers.h>
#include <cloud/blockstore/libs/storage/testlib/cell_manager_mock.h>
#include <cloud/blockstore/libs/storage/testlib/test_runtime.h>
#include <cloud/blockstore/libs/ydbstats/ydbstats.h>

#include <contrib/ydb/core/testlib/tablet_helpers.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

namespace {

////////////////////////////////////////////////////////////////////////////////

ui32 CreateCellNode(TTestEnv& env, const TString& cellId)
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

void InitializeCellProxy(
    TServiceClient& service,
    TTestActorRuntime& runtime,
    const TString& cellId,
    ui32 nodeIdx)
{
    service.SendRequest(
        MakeCellProxyServiceId(),
        std::make_unique<TEvCellProxy::TEvInitializeRequest>(
            CreateCellManagerMock(runtime, {{cellId, nodeIdx}})));
    const auto response =
        service.RecvResponse<TEvCellProxy::TEvInitializeResponse>();
    UNIT_ASSERT_VALUES_EQUAL_C(
        S_OK,
        response->GetStatus(),
        FormatError(response->GetError()));
}

NProto::TUpdateLinkOnFollowerRequest MakeCrossCellLinkRequest(
    NProto::ELinkAction action = NProto::LINK_ACTION_CREATE)
{
    NProto::TUpdateLinkOnFollowerRequest request;
    request.SetDiskId("volume");
    request.SetLeaderDiskId("volume");
    request.SetLeaderCellId("cell-a");
    request.SetFollowerCellId("cell-b");
    request.SetLinkUUID("test-link");
    request.SetAction(action);
    return request;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TServiceCellProxyTest)
{
    Y_UNIT_TEST(ShouldDescribeVolumeInAnotherCell)
    {
        TTestEnv env(1, 2, 4);
        const auto nodeA = CreateCellNode(env, "cell-a");
        const auto nodeB = CreateCellNode(env, "cell-b");
        auto& runtime = env.GetRuntime();
        TServiceClient serviceA(runtime, nodeA);
        TServiceClient serviceB(runtime, nodeB);
        // Resolve the same disk id in two cells to detect local fallback.
        serviceA.CreateVolume("volume", 1024);
        serviceB.CreateVolume("volume", 2048);
        InitializeCellProxy(serviceA, runtime, "cell-b", nodeB);

        serviceA.SendRequest(
            MakeCellProxyServiceId(),
            std::make_unique<TEvCellProxy::TEvDescribeVolumeRequest>(
                "cell-b",
                "volume",
                TDuration::Seconds(30)));
        const auto response =
            serviceA.RecvResponse<TEvCellProxy::TEvDescribeVolumeResponse>();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->GetStatus(),
            FormatError(response->GetError()));
        UNIT_ASSERT_VALUES_EQUAL("volume", response->Volume.GetDiskId());
        UNIT_ASSERT_VALUES_EQUAL(2048, response->Volume.GetBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(
            DefaultBlockSize,
            response->Volume.GetBlockSize());

        serviceA.CreateVolume("local-only");
        serviceA.SendRequest(
            MakeCellProxyServiceId(),
            std::make_unique<TEvCellProxy::TEvDescribeVolumeRequest>(
                "cell-b",
                "local-only",
                TDuration::Seconds(30)));
        const auto missing =
            serviceA.RecvResponse<TEvCellProxy::TEvDescribeVolumeResponse>();
        UNIT_ASSERT(IsNotFoundSchemeShardError(missing->GetError()));
    }

    Y_UNIT_TEST(ShouldExecuteActionInAnotherCell)
    {
        TTestEnv env(1, 2, 4);
        const auto nodeA = CreateCellNode(env, "cell-a");
        const auto nodeB = CreateCellNode(env, "cell-b");
        auto& runtime = env.GetRuntime();
        TServiceClient serviceA(runtime, nodeA);
        InitializeCellProxy(serviceA, runtime, "cell-b", nodeB);

        NProto::TExecuteActionRequest request;
        request.SetAction("getstorageconfig");
        request.SetInput("{}");
        serviceA.SendRequest(
            MakeCellProxyServiceId(),
            std::make_unique<TEvCellProxy::TEvExecuteActionRequest>(
                "cell-b",
                std::move(request),
                TDuration::Seconds(30)));
        const auto response =
            serviceA.RecvResponse<TEvCellProxy::TEvExecuteActionResponse>();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->GetStatus(),
            FormatError(response->GetError()));
        NProto::TStorageServiceConfig config;
        UNIT_ASSERT_C(
            google::protobuf::util::JsonStringToMessage(
                response->Output,
                &config)
                .ok(),
            response->Output);
        UNIT_ASSERT_VALUES_EQUAL("/local/cell-b", config.GetSchemeShardDir());
    }

    Y_UNIT_TEST(ShouldRejectUnknownCell)
    {
        TTestEnv env(1, 2, 4);
        const auto node = CreateCellNode(env, "cell-a");
        auto& runtime = env.GetRuntime();
        TServiceClient service(runtime, node);
        service.CreateVolume("volume");
        InitializeCellProxy(service, runtime, "cell-a", node);

        service.SendRequest(
            MakeCellProxyServiceId(),
            std::make_unique<TEvCellProxy::TEvDescribeVolumeRequest>(
                "unknown-cell",
                "volume",
                TDuration::Seconds(30)));
        const auto describe =
            service.RecvResponse<TEvCellProxy::TEvDescribeVolumeResponse>();
        UNIT_ASSERT_VALUES_EQUAL(E_INVALID_STATE, describe->GetStatus());

        NProto::TExecuteActionRequest request;
        request.SetAction("getstorageconfig");
        request.SetInput("{}");
        service.SendRequest(
            MakeCellProxyServiceId(),
            std::make_unique<TEvCellProxy::TEvExecuteActionRequest>(
                "unknown-cell",
                std::move(request),
                TDuration::Seconds(30)));
        const auto action =
            service.RecvResponse<TEvCellProxy::TEvExecuteActionResponse>();
        UNIT_ASSERT_VALUES_EQUAL(E_INVALID_STATE, action->GetStatus());
    }

    Y_UNIT_TEST(ShouldPersistRemoteFollowerLinkUpdatesBeforeReply)
    {
        TTestEnv env(1, 2, 4);
        const auto nodeA = CreateCellNode(env, "cell-a");
        const auto nodeB = CreateCellNode(env, "cell-b");
        auto& runtime = env.GetRuntime();
        TServiceClient serviceA(runtime, nodeA);
        TServiceClient serviceB(runtime, nodeB);
        // Identical ids must still address different physical volumes.
        serviceA.CreateVolume("volume");
        auto create = serviceB.CreateCreateVolumeRequest("volume");
        create->Record.SetTagsStr("source-disk-id=cell-a/volume");
        serviceB.SendRequest(MakeStorageServiceId(), std::move(create));
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            serviceB.RecvCreateVolumeResponse()->GetStatus());
        // No mount or client session is created on the follower.
        serviceB.WaitForVolume("volume");
        InitializeCellProxy(serviceA, runtime, "cell-b", nodeB);

        ui64 followerTabletId = 0;
        runtime.SetEventFilter(
            [&](auto&, TAutoPtr<IEventHandle>& event)
            {
                if (event->Recipient.NodeId() == runtime.GetNodeId(nodeB) &&
                    event->GetTypeRewrite() ==
                        TEvSSProxy::EvDescribeVolumeResponse)
                {
                    const auto& description =
                        event->Get<TEvSSProxy::TEvDescribeVolumeResponse>()
                            ->PathDescription.GetBlockStoreVolumeDescription();
                    if (description.GetVolumeConfig().GetDiskId() == "volume") {
                        followerTabletId = description.GetVolumeTabletId();
                    }
                }
                return false;
            });
        serviceB.DescribeVolume("volume");
        UNIT_ASSERT(followerTabletId);

        const auto followerActor =
            NKikimr::ResolveTablet(runtime, followerTabletId, nodeB);
        bool holdCommits = false;
        bool mutationDelivered = false;
        auto observer =
            runtime.AddObserver<TEvService::TEvUpdateLinkOnFollowerRequest>(
                [&](TEvService::TEvUpdateLinkOnFollowerRequest::TPtr& event)
                {
                    if (holdCommits &&
                        event->GetRecipientRewrite() == followerActor) {
                        mutationDelivered = true;
                    }
                });
        ui32 responses = 0;
        TVector<std::unique_ptr<IEventHandle>> commits;
        runtime.SetEventFilter(
            [&](auto&, TAutoPtr<IEventHandle>& event)
            {
                if (holdCommits &&
                    event->GetTypeRewrite() ==
                        NKikimr::TEvTablet::EvCommitResult &&
                    event->Get<NKikimr::TEvTablet::TEvCommitResult>()
                            ->TabletID == followerTabletId)
                {
                    commits.emplace_back(event.Release());
                    return true;
                }
                if (event->GetTypeRewrite() ==
                        TEvCellProxy::EvUpdateLinkOnFollowerResponse &&
                    event->Recipient == serviceA.GetSender())
                {
                    ++responses;
                }
                return false;
            });

        auto sendUpdate =
            [&](NProto::ELinkAction action, TString uuid = "test-link")
        {
            auto record = MakeCrossCellLinkRequest(action);
            record.SetLinkUUID(std::move(uuid));
            serviceA.SendRequest(
                MakeCellProxyServiceId(),
                std::make_unique<TEvCellProxy::TEvUpdateLinkOnFollowerRequest>(
                    "cell-b",
                    std::move(record),
                    TDuration::Seconds(30)));
        };
        auto receiveStatus = [&]
        {
            const auto response = serviceA.RecvResponse<
                TEvCellProxy::TEvUpdateLinkOnFollowerResponse>();
            return response->GetStatus();
        };
        auto checkLinkStatus = [&](NProto::ELinkStatus expected)
        {
            auto request =
                std::make_unique<TEvVolume::TEvGetLinkStatusRequest>();
            request->Record.SetDiskId("volume");
            request->Record.SetLeaderDiskId("volume");
            request->Record.SetLeaderCellId("cell-a");
            request->Record.SetFollowerDiskId("volume");
            request->Record.SetFollowerCellId("cell-b");
            serviceB.SendRequest(
                MakeVolumeProxyServiceId(),
                std::move(request));
            const auto response =
                serviceB.RecvResponse<TEvVolume::TEvGetLinkStatusResponse>();
            UNIT_ASSERT_C(
                !HasError(response->GetError()),
                response->GetErrorReason());
            const auto& record = response->Record;
            UNIT_ASSERT_EQUAL_C(
                expected,
                record.GetStatus(),
                record.ShortDebugString());
            if (expected != NProto::LINK_STATUS_NOT_FOUND) {
                UNIT_ASSERT_VALUES_EQUAL("test-link", record.GetLinkUUID());
                UNIT_ASSERT_VALUES_EQUAL("cell-a", record.GetLeaderCellId());
                UNIT_ASSERT_VALUES_EQUAL("cell-b", record.GetFollowerCellId());
            }
        };
        const auto barrier = runtime.AllocateEdgeActor(nodeA);
        auto persistUpdate = [&](NProto::ELinkAction action)
        {
            const auto previousResponses = responses;
            commits.clear();
            mutationDelivered = false;
            holdCommits = true;
            sendUpdate(action);
            TDispatchOptions options;
            options.CustomFinalCondition = [&]
            {
                return mutationDelivered && !commits.empty();
            };
            runtime.DispatchEvents(options, TDuration::Seconds(1));
            UNIT_ASSERT(mutationDelivered && !commits.empty());

            // Confirm the link mutation is in flight even if the first held
            // commit belongs to another transaction on this tablet.
            const bool creating = action == NProto::LINK_ACTION_CREATE;
            checkLinkStatus(
                creating ? NProto::LINK_STATUS_NOT_FOUND
                         : NProto::LINK_STATUS_PREPARING);
            auto probe =
                std::make_unique<TEvService::TEvUpdateLinkOnFollowerRequest>();
            probe->Record = MakeCrossCellLinkRequest(
                creating ? NProto::LINK_ACTION_CREATE
                         : NProto::LINK_ACTION_COMPLETED);
            serviceB.SendRequest(MakeVolumeProxyServiceId(), std::move(probe));
            const auto pending = serviceB.RecvUpdateLinkOnFollowerResponse();
            // An uncommitted CREATE rejects a duplicate. Pending removal
            // rejects promotion of the still-visible link.
            UNIT_ASSERT_VALUES_EQUAL(
                creating ? E_REJECTED : E_CANCELLED,
                pending->GetStatus());

            // Deliver queued replies before checking that commit is required.
            runtime.Schedule(
                new IEventHandle(barrier, barrier, new TEvents::TEvWakeup()),
                TDuration::MilliSeconds(1),
                nodeA);
            UNIT_ASSERT(runtime.GrabEdgeEventRethrow<TEvents::TEvWakeup>(
                barrier,
                TDuration::Seconds(1)));
            UNIT_ASSERT_VALUES_EQUAL(previousResponses, responses);

            holdCommits = false;
            for (auto& commit: commits) {
                runtime.Send(commit.release(), nodeB, true);
            }
            UNIT_ASSERT_VALUES_EQUAL(S_OK, receiveStatus());
            UNIT_ASSERT_VALUES_EQUAL(previousResponses + 1, responses);
        };

        persistUpdate(NProto::LINK_ACTION_CREATE);
        checkLinkStatus(NProto::LINK_STATUS_PREPARING);
        sendUpdate(NProto::LINK_ACTION_CREATE);
        UNIT_ASSERT_VALUES_EQUAL(S_ALREADY, receiveStatus());

        // A different UUID must leave the established link untouched.
        sendUpdate(NProto::LINK_ACTION_DESTROY, "another-link");
        UNIT_ASSERT_VALUES_EQUAL(S_ALREADY, receiveStatus());
        checkLinkStatus(NProto::LINK_STATUS_PREPARING);

        persistUpdate(NProto::LINK_ACTION_DESTROY);
        checkLinkStatus(NProto::LINK_STATUS_NOT_FOUND);
        sendUpdate(NProto::LINK_ACTION_DESTROY);
        UNIT_ASSERT_VALUES_EQUAL(S_ALREADY, receiveStatus());

        // Confirm that removal is durable, not just an in-memory transition.
        NKikimr::RebootTablet(
            runtime,
            followerTabletId,
            serviceB.GetSender(),
            nodeB);
        serviceB.WaitForVolume("volume");
        checkLinkStatus(NProto::LINK_STATUS_NOT_FOUND);
        // The source cell's same-named volume was not turned into a follower.
        serviceA.MountVolume("volume");
    }

    Y_UNIT_TEST(ShouldValidateTypedLinkUpdateBeforeForwarding)
    {
        TTestEnv env(1, 1, 4);
        const auto node = CreateCellNode(env, "cell-b");
        auto& runtime = env.GetRuntime();
        TServiceClient service(runtime, node);
        ui32 forwarded = 0;
        runtime.SetEventFilter(
            [&](auto&, TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() ==
                        TEvService::EvUpdateLinkOnFollowerRequest &&
                    event->Recipient == MakeVolumeProxyServiceId())
                {
                    ++forwarded;
                }
                return false;
            });

        auto checkRejected = [&](const auto& record, ui32 expected = E_ARGUMENT)
        {
            service.SendUpdateLinkOnFollowerRequest(record);
            const auto response = service.RecvUpdateLinkOnFollowerResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                expected,
                response->GetStatus(),
                record.ShortDebugString()
                    << ": " << FormatError(response->GetError()));
            return response->GetErrorReason();
        };

        for (const auto action:
             {NProto::LINK_ACTION_CREATE, NProto::LINK_ACTION_DESTROY})
        {
            // Every endpoint component and the UUID are mandatory.
            using TRequest = NProto::TUpdateLinkOnFollowerRequest;
            for (const auto clearField:
                 {&TRequest::ClearDiskId,
                  &TRequest::ClearLinkUUID,
                  &TRequest::ClearLeaderDiskId,
                  &TRequest::ClearLeaderCellId,
                  &TRequest::ClearFollowerCellId})
            {
                auto record = MakeCrossCellLinkRequest(action);
                (record.*clearField)();
                checkRejected(record);
            }

            auto wrongCell = MakeCrossCellLinkRequest(action);
            wrongCell.SetFollowerCellId("wrong-cell");
            checkRejected(wrongCell);

            auto sameCell = MakeCrossCellLinkRequest(action);
            sameCell.SetLeaderCellId("cell-b");
            checkRejected(sameCell);
            sameCell.SetLeaderDiskId("another-source");
            checkRejected(sameCell);
        }

        auto missingAction = MakeCrossCellLinkRequest();
        missingAction.ClearAction();
        UNIT_ASSERT_STRING_CONTAINS(checkRejected(missingAction), "Action=0");

        auto unknownAction = MakeCrossCellLinkRequest();
        unknownAction.SetAction(static_cast<NProto::ELinkAction>(123));
        const auto message = checkRejected(unknownAction);
        UNIT_ASSERT_STRING_CONTAINS(message, "Action=123");
        UNIT_ASSERT_STRING_CONTAINS(message, "test-link");
        UNIT_ASSERT_STRING_CONTAINS(message, "cell-a");
        UNIT_ASSERT_STRING_CONTAINS(message, "cell-b");

        auto completed =
            MakeCrossCellLinkRequest(NProto::LINK_ACTION_COMPLETED);
        checkRejected(completed, E_NOT_IMPLEMENTED);
        UNIT_ASSERT_VALUES_EQUAL(0, forwarded);

        // A valid request must take the route observed above.
        service.CreateVolume("volume");
        service.SendUpdateLinkOnFollowerRequest(MakeCrossCellLinkRequest());
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            service.RecvUpdateLinkOnFollowerResponse()->GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(1, forwarded);
    }
}

}   // namespace NCloud::NBlockStore::NStorage
