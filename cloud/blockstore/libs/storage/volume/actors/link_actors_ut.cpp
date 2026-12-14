#include "create_volume_link_actor.h"
#include "propagate_to_follower.h"

#include <cloud/blockstore/libs/storage/api/service.h>
#include <cloud/blockstore/libs/storage/api/volume_proxy.h>

#include <contrib/ydb/library/actors/testlib/test_runtime.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TLinkActorEnv: TTestActorRuntimeBase
{
    TActorId Edge;
    TCallContextPtr CallContext = MakeIntrusive<TCallContext>(ui64{123});
    TLeaderFollowerLink Link{
        .LinkUUID = "link-uuid",
        .LeaderDiskId = "disk",
        .LeaderCellId = "cell-a",
        .FollowerDiskId = "disk",
        .FollowerCellId = "cell-b"};

    TLinkActorEnv()
    {
        InitNodes();
        AppendToLogSettings(
            TBlockStoreComponents::START,
            TBlockStoreComponents::END,
            GetComponentName);
        // The default runtime filter drops scheduled events. Retry tests
        // inject wakeups explicitly so they do not depend on timer dispatch.
        SetDispatchTimeout(TDuration::Seconds(5));
        Edge = AllocateEdgeActor();
        RegisterService(MakeSSProxyServiceId(), Edge);
        RegisterService(MakeVolumeProxyServiceId(), Edge);
        RegisterService(MakeCellProxyServiceId(), Edge);
    }

    template <typename TEvent>
    typename TEvent::TPtr Grab()
    {
        return GrabEdgeEventRethrow<TEvent>(Edge);
    }

    template <typename TEvent>
    void Reply(const IEventHandle& request, std::unique_ptr<TEvent> response)
    {
        Send(new IEventHandle(
            request.Sender,
            Edge,
            response.release(),
            0,
            request.Cookie));
    }

    void StartLink()
    {
        Register(new TCreateVolumeLinkActor("test", Edge, Link));
    }

    // SSProxy responds with scheme metadata for a local disk.
    void DescribeLocal(const TString& diskId, ui64 blocksCount)
    {
        auto request = Grab<TEvSSProxy::TEvDescribeVolumeRequest>();
        UNIT_ASSERT_VALUES_EQUAL(diskId, request->Get()->DiskId);
        UNIT_ASSERT(request->Get()->ExactDiskIdMatch);

        NKikimrSchemeOp::TPathDescription description;
        auto* volume = description.MutableBlockStoreVolumeDescription();
        auto* config = volume->MutableVolumeConfig();
        config->SetDiskId(diskId);
        config->SetBlockSize(4096);
        config->MutablePartitions()->Add()->SetBlockCount(blocksCount);
        Reply(
            *request,
            std::make_unique<TEvSSProxy::TEvDescribeVolumeResponse>(
                diskId,
                std::move(description)));
    }

    // A remote reply carries the already converted follower volume.
    void DescribeRemote(const TString& diskId, ui64 blocksCount)
    {
        auto request = Grab<TEvCellProxy::TEvDescribeVolumeRequest>();
        UNIT_ASSERT_VALUES_EQUAL(Link.FollowerCellId, request->Get()->CellId);
        UNIT_ASSERT_VALUES_EQUAL(Link.FollowerDiskId, request->Get()->DiskId);

        NProto::TVolume volume;
        volume.SetDiskId(diskId);
        volume.SetBlockSize(4096);
        volume.SetBlocksCount(blocksCount);
        volume.SetStorageMediaKind(NProto::STORAGE_MEDIA_HDD);
        Reply(
            *request,
            std::make_unique<TEvCellProxy::TEvDescribeVolumeResponse>(
                std::move(volume)));
    }

    TActorId Propagate(TPropagateLinkToFollowerActor::EReason reason)
    {
        return Register(new TPropagateLinkToFollowerActor(
            "test",
            CreateRequestInfo(Edge, 42, CallContext),
            Link,
            reason));
    }

    // Check the full identity on every attempt, including timer retries.
    TEvCellProxy::TEvUpdateLinkOnFollowerRequest::TPtr GrabUpdate(
        NProto::ELinkAction action)
    {
        auto request = Grab<TEvCellProxy::TEvUpdateLinkOnFollowerRequest>();
        UNIT_ASSERT(request->Get()->CallContext == CallContext);
        UNIT_ASSERT_VALUES_EQUAL(Link.FollowerCellId, request->Get()->CellId);
        const auto& payload = request->Get()->Record;
        UNIT_ASSERT(payload.GetHeaders().GetExactDiskIdMatch());
        UNIT_ASSERT_VALUES_EQUAL(Link.LinkUUID, payload.GetLinkUUID());
        UNIT_ASSERT_VALUES_EQUAL(Link.FollowerDiskId, payload.GetDiskId());
        UNIT_ASSERT_VALUES_EQUAL(
            Link.FollowerCellId,
            payload.GetFollowerCellId());
        UNIT_ASSERT_VALUES_EQUAL(Link.LeaderDiskId, payload.GetLeaderDiskId());
        UNIT_ASSERT_VALUES_EQUAL(Link.LeaderCellId, payload.GetLeaderCellId());
        UNIT_ASSERT_EQUAL(action, payload.GetAction());
        return request;
    }

    void ReplyToUpdate(const IEventHandle& request, const NProto::TError& error)
    {
        using TResponse = TEvCellProxy::TEvUpdateLinkOnFollowerResponse;
        Reply(request, std::make_unique<TResponse>(error));
    }

    template <typename TEvent>
    void CheckResult(const NProto::TError& error)
    {
        auto response = Grab<TEvent>();
        UNIT_ASSERT_VALUES_EQUAL(42, response->Cookie);
        UNIT_ASSERT_VALUES_EQUAL(
            error.SerializeAsString(),
            response->Get()->GetError().SerializeAsString());
        UNIT_ASSERT_VALUES_EQUAL(Link.LinkUUID, response->Get()->Link.LinkUUID);
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TLinkActorsTest)
{
    Y_UNIT_TEST(ShouldUseRemoteMetadataForAnIdenticallyNamedFollower)
    {
        TLinkActorEnv env;
        env.StartLink();

        // The remote reply may arrive before the leader's description.
        env.DescribeRemote(env.Link.FollowerDiskId, 256);
        env.DescribeLocal(env.Link.LeaderDiskId, 128);

        const auto update =
            env.Grab<TEvVolumePrivate::TEvUpdateFollowerStateRequest>();
        const auto& follower = update->Get()->Follower;
        UNIT_ASSERT_EQUAL(NProto::STORAGE_MEDIA_HDD, follower.MediaKind);
        UNIT_ASSERT_EQUAL(TFollowerDiskInfo::EState::Created, follower.State);
    }

    Y_UNIT_TEST(ShouldValidateRemoteFollowerBeforePersistingLink)
    {
        auto check = [](const TString& diskId, ui64 blocksCount, ui32 expected)
        {
            TLinkActorEnv env;
            env.StartLink();
            env.DescribeLocal(env.Link.LeaderDiskId, 128);
            env.DescribeRemote(diskId, blocksCount);

            const auto response =
                env.Grab<TEvVolumePrivate::TEvCreateLinkFinished>();
            UNIT_ASSERT_VALUES_EQUAL(expected, response->Get()->GetStatus());
        };

        // Reject a smaller disk or a response for the wrong physical name.
        check("disk", 64, E_ARGUMENT);
        check("disk-copy", 128, E_INVALID_STATE);
    }

    Y_UNIT_TEST(ShouldPreserveRemoteDescribeError)
    {
        TLinkActorEnv env;
        env.StartLink();

        // A remote failure ends creation even if the source is still pending.
        auto request = env.Grab<TEvCellProxy::TEvDescribeVolumeRequest>();
        auto error = MakeError(E_INVALID_STATE, "remote describe failed");
        error.SetFlags(4);
        env.Reply(
            *request,
            std::make_unique<TEvCellProxy::TEvDescribeVolumeResponse>(error));

        const auto result = env.Grab<TEvVolumePrivate::TEvCreateLinkFinished>();
        UNIT_ASSERT_VALUES_EQUAL(
            error.SerializeAsString(),
            result->Get()->GetError().SerializeAsString());
    }

    Y_UNIT_TEST(ShouldKeepSameCellDescribeAndPropagationLocal)
    {
        TLinkActorEnv env;
        env.Link.FollowerCellId = env.Link.LeaderCellId;
        env.Link.FollowerDiskId = "follower";

        // Both descriptions go to SSProxy.
        env.StartLink();
        env.DescribeLocal(env.Link.LeaderDiskId, 128);
        env.DescribeLocal(env.Link.FollowerDiskId, 256);
        env.Grab<TEvVolumePrivate::TEvUpdateFollowerStateRequest>();

        // The local update still goes directly to VolumeProxy.
        env.Propagate(TPropagateLinkToFollowerActor::EReason::Destruction);
        auto request = env.Grab<TEvService::TEvUpdateLinkOnFollowerRequest>();
        UNIT_ASSERT_VALUES_EQUAL(
            env.Link.LinkUUID,
            request->Get()->Record.GetLinkUUID());
        UNIT_ASSERT(request->Get()->Record.GetHeaders().GetExactDiskIdMatch());
        const auto error = MakeError(S_FALSE, "local result");
        env.Reply(
            *request,
            std::make_unique<TEvService::TEvUpdateLinkOnFollowerResponse>(
                error));
        env.CheckResult<TEvVolumePrivate::TEvLinkOnFollowerDestroyed>(error);
    }

    Y_UNIT_TEST(ShouldPropagateRemoteUpdatesAndPreserveTheFollowerResult)
    {
        using EReason = TPropagateLinkToFollowerActor::EReason;
        TLinkActorEnv env;

        // Preserve the status, flags and cookie of an idempotent CREATE.
        env.Propagate(EReason::Creation);
        auto create = env.GrabUpdate(NProto::LINK_ACTION_CREATE);
        auto already = MakeError(S_ALREADY, "already created");
        already.SetFlags(4);
        env.ReplyToUpdate(*create, already);
        env.CheckResult<TEvVolumePrivate::TEvLinkOnFollowerCreated>(already);

        // A peer can reject promotion until remote cleanup is available.
        env.Propagate(EReason::DataTransferred);
        auto complete = env.GrabUpdate(NProto::LINK_ACTION_COMPLETED);
        const auto error = MakeError(E_NOT_IMPLEMENTED, "promotion disabled");
        env.ReplyToUpdate(*complete, error);
        env.CheckResult<TEvVolumePrivate::TEvLinkOnFollowerDataTransferred>(
            error);
    }

    Y_UNIT_TEST(ShouldRetryRemoteDestroyWithTheSameUUID)
    {
        TLinkActorEnv env;
        const auto actor =
            env.Propagate(TPropagateLinkToFollowerActor::EReason::Destruction);
        auto first = env.GrabUpdate(NProto::LINK_ACTION_DESTROY);

        // A retriable response leaves the existing backoff timer in charge.
        env.ReplyToUpdate(*first, MakeError(E_REJECTED, "retry"));
        env.Send(new IEventHandle(actor, env.Edge, new TEvents::TEvWakeup()));
        env.GrabUpdate(NProto::LINK_ACTION_DESTROY);

        // Lose the second response. The next request carries the same UUID.
        env.Send(new IEventHandle(actor, env.Edge, new TEvents::TEvWakeup()));
        auto third = env.GrabUpdate(NProto::LINK_ACTION_DESTROY);
        const auto result = MakeError(S_ALREADY, "already removed");
        env.ReplyToUpdate(*third, result);
        env.CheckResult<TEvVolumePrivate::TEvLinkOnFollowerDestroyed>(result);
    }
}

}   // namespace NCloud::NBlockStore::NStorage
