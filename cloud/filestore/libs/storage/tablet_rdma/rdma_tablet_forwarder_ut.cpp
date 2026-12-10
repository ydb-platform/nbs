#include "rdma_private.h"
#include "rdma_server_handler.h"
#include "rdma_tablet_forwarder.h"
#include "rdma_tablet_registry.h"

#include <cloud/filestore/libs/rdma/transport.h>
#include <cloud/filestore/libs/storage/api/tablet_proxy.h>
#include <cloud/filestore/libs/storage/testlib/tablet_client.h>
#include <cloud/filestore/libs/storage/testlib/test_actor_system.h>
#include <cloud/filestore/libs/storage/testlib/test_env.h>

#include <cloud/filestore/private/api/protos/tablet.pb.h>

#include <cloud/storage/core/libs/common/context.h>

#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;
using namespace NKikimr;
using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

class TDeadActor final
    : public TActorBootstrapped<TDeadActor>
{
public:
    void Bootstrap()
    {
        PassAway();
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TPipe
{
    TActorId Sender;
    TActorId ClientId;
    TActorId ServerId;
    IRdmaTabletRequestHandlerPtr Connection;
};

////////////////////////////////////////////////////////////////////////////////

NProto::TStorageConfig WithRdmaEnabled(NProto::TStorageConfig config)
{
    config.SetTabletDirectRdmaEnabled(true);
    return config;
}

TTestEnvConfig WithRequestTimeout(TDuration requestTimeout)
{
    TTestEnvConfig config;
    config.RdmaTabletRequestTimeout = requestTimeout;
    return config;
}

////////////////////////////////////////////////////////////////////////////////

struct TEnv
{
    TTestEnv Env;
    TTestActorRuntime& Runtime;
    const ui32 NodeIdx;
    const ui64 TabletId;
    TIndexTabletClient Tablet;

    const TRdmaTabletRegistryPtr Registry;
    TActorId ForwarderId;
    IRdmaTabletEndpointHandlerPtr Handler;
    TPipe Pipe;

    explicit TEnv(TDuration requestTimeout)
        : TEnv(requestTimeout, NProto::TStorageConfig())
    {}

    TEnv(TDuration requestTimeout, NProto::TStorageConfig storageConfig)
        : Env(
              WithRequestTimeout(requestTimeout),
              WithRdmaEnabled(std::move(storageConfig)))
        , Runtime(Env.GetRuntime())
        , NodeIdx(Env.AddDynamicNode())
        , TabletId(Env.BootIndexTablet(NodeIdx))
        , Tablet(Runtime, NodeIdx, TabletId)
        , Registry(Env.GetRdmaTabletRegistry(Runtime.GetNodeId(NodeIdx)))
    {
        Handler = CreateActorSystemRdmaEndpointHandler(
            MakeIntrusive<TTestActorSystem>(Runtime, NodeIdx),
            Registry);

        Tablet.InitSession("client", "session");
        Pipe = ConnectPipe();
    }

    IRdmaTabletRequestHandlerPtr Connect(const TActorId& pipeServerId)
    {
        auto [connection, error] = Handler->HandleConnect(pipeServerId);
        UNIT_ASSERT_C(!HasError(error), FormatError(error));
        UNIT_ASSERT(connection);
        return connection;
    }

    TFuture<TTabletTransportResponse> Send(
        const IRdmaTabletRequestHandlerPtr& connection,
        ui32 methodId,
        TStringBuf body,
        TRope payload)
    {
        NProtoPrivate::TTabletRdmaRequest envelope;
        envelope.SetMethodId(methodId);

        return connection->HandleRequest(
            envelope,
            body,
            std::move(payload),
            MakeIntrusive<TCallContextBase>(ui64{0}));
    }

    template <typename TRequest>
    TFuture<TTabletTransportResponse> Send(
        std::unique_ptr<TRequest> request,
        const IRdmaTabletRequestHandlerPtr& connection)
    {
        TString body;
        Y_ABORT_UNLESS(request->Record.SerializeToString(&body));

        TRope payload;
        if (request->GetPayloadCount()) {
            payload = request->GetPayload(0);
        }

        return Send(connection, TRequest::EventType, body, std::move(payload));
    }

    template <typename TRequest>
    TFuture<TTabletTransportResponse> Send(std::unique_ptr<TRequest> request)
    {
        return Send(std::move(request), Pipe.Connection);
    }

    TTabletTransportResponse Wait(TFuture<TTabletTransportResponse> future)
    {
        Runtime.DispatchEvents(
            {.CustomFinalCondition = [&] { return future.HasValue(); }},
            TDuration::Seconds(30));
        UNIT_ASSERT(future.HasValue());
        return future.ExtractValue();
    }

    template <typename TRecord>
    static const TRecord& Record(const TTabletTransportResponse& response)
    {
        UNIT_ASSERT_C(
            !HasError(response.Error),
            FormatError(response.Error));
        UNIT_ASSERT(response.Response);
        return static_cast<const TRecord&>(*response.Response);
    }

    TPipe ConnectPipe()
    {
        TPipe pipe;
        pipe.Sender = Runtime.AllocateEdgeActor(NodeIdx);
        pipe.ClientId = Runtime.ConnectToPipe(
            TabletId,
            pipe.Sender,
            NodeIdx,
            GetPipeConfigWithRetries());

        const auto clientId = pipe.ClientId;
        auto connected =
            Runtime.GrabEdgeEventIf<TEvTabletPipe::TEvClientConnected>(
                pipe.Sender,
                [=](const auto& ev)
                { return ev->Get()->ClientId == clientId; });
        pipe.ServerId = connected->Get()->ServerId;
        UNIT_ASSERT(pipe.ServerId);

        Runtime.SendToPipe(
            pipe.ClientId,
            pipe.Sender,
            Tablet.CreateRegisterRdmaPipeClientRequest().release(),
            NodeIdx);
        using TEvResponse = TEvIndexTablet::TEvRegisterRdmaPipeClientResponse;
        auto registered = Runtime.GrabEdgeEvent<TEvResponse>(pipe.Sender);
        UNIT_ASSERT_C(
            !HasError(registered->Get()->GetError()),
            FormatError(registered->Get()->GetError()));
        pipe.Connection = Connect(pipe.ServerId);

        ForwarderId = Registry->FindPipe(pipe.ServerId)->ForwarderId;
        UNIT_ASSERT(ForwarderId);
        Runtime.EnableScheduleForActor(ForwarderId);
        return pipe;
    }

    void DropResponsesToForwarder(ui32 eventType, bool* dropped)
    {
        const auto forwarderId = ForwarderId;
        Runtime.SetObserverFunc(
            [=](TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() == eventType &&
                    event->Recipient == forwarderId)
                {
                    *dropped = true;
                    return TTestActorRuntime::EEventAction::DROP;
                }
                return TTestActorRuntime::DefaultObserverFunc(event);
            });
    }

    void WaitUntil(std::function<bool()> condition)
    {
        if (!condition()) {
            Runtime.DispatchEvents(
                {.CustomFinalCondition = condition},
                TDuration::Seconds(30));
        }
        UNIT_ASSERT(condition());
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TRdmaTabletForwarderTest)
{
    Y_UNIT_TEST(ShouldForwardNodeRequestsToTablet)
    {
        TEnv env(TDuration::Zero());

        auto created = env.Wait(env.Send(env.Tablet.CreateCreateNodeRequest(
            TCreateNodeArgs::File(RootNodeId, "test"))));
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(TEvService::EvCreateNodeResponse),
            created.MethodId);
        const ui64 nodeId = env.Record<NProto::TCreateNodeResponse>(created)
            .GetNode()
            .GetId();
        UNIT_ASSERT(nodeId != InvalidNodeId);

        auto attr = env.Wait(env.Send(
            env.Tablet.CreateGetNodeAttrRequest(RootNodeId, "test")));
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(TEvService::EvGetNodeAttrResponse),
            attr.MethodId);
        UNIT_ASSERT_VALUES_EQUAL(
            nodeId,
            env.Record<NProto::TGetNodeAttrResponse>(attr).GetNode().GetId());

        auto viaPipe = env.Tablet.GetNodeAttr(RootNodeId, "test");
        UNIT_ASSERT_VALUES_EQUAL(
            nodeId,
            viaPipe->Record.GetNode().GetId());
    }

    Y_UNIT_TEST(ShouldForwardDataRequestsToTablet)
    {
        TEnv env(TDuration::Zero());

        const ui64 nodeId =
            CreateNode(env.Tablet, TCreateNodeArgs::File(RootNodeId, "file"));
        const ui64 handle = CreateHandle(env.Tablet, nodeId);

        auto written = env.Wait(env.Send(
            env.Tablet.CreateWriteDataRequest(handle, 0, 4_KB, 'a')));
        env.Record<NProto::TWriteDataResponse>(written);

        auto read = env.Wait(
            env.Send(env.Tablet.CreateReadDataRequest(handle, 0, 4_KB)));
        const auto& record = env.Record<NProto::TReadDataResponse>(read);
        UNIT_ASSERT_VALUES_EQUAL(
            TString(4_KB, 'a'),
            record.GetBuffer().substr(record.GetBufferOffset()));

        UNIT_ASSERT_VALUES_EQUAL(
            TString(4_KB, 'a'),
            ReadData(env.Tablet, handle, 4_KB));
    }

    Y_UNIT_TEST(ShouldForwardRequestPayloadToTablet)
    {
        TEnv env(TDuration::Zero());

        const ui64 nodeId =
            CreateNode(env.Tablet, TCreateNodeArgs::File(RootNodeId, "file"));
        const ui64 handle = CreateHandle(env.Tablet, nodeId);

        auto request = env.Tablet.CreateWriteDataRequest(handle, 0, 4_KB, 'a');
        request->Record.ClearBuffer();
        request->AddPayload(TRope(TString(4_KB, 'a')));

        auto written = env.Wait(env.Send(std::move(request)));
        env.Record<NProto::TWriteDataResponse>(written);

        UNIT_ASSERT_VALUES_EQUAL(
            TString(4_KB, 'a'),
            ReadData(env.Tablet, handle, 4_KB));
    }

    Y_UNIT_TEST(ShouldForwardTabletRequestsToTablet)
    {
        TEnv env(TDuration::Zero());

        const ui64 nodeId =
            CreateNode(env.Tablet, TCreateNodeArgs::File(RootNodeId, "file"));

        auto attrs = env.Wait(env.Send(
            env.Tablet.CreateGetNodeAttrBatchRequest(RootNodeId, {"file"})));
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(TEvIndexTablet::EvGetNodeAttrBatchResponse),
            attrs.MethodId);
        const auto& record =
            env.Record<NProto::TGetNodeAttrBatchResponse>(attrs);
        UNIT_ASSERT_VALUES_EQUAL(1, record.ResponsesSize());
        UNIT_ASSERT_VALUES_EQUAL(
            nodeId,
            record.GetResponses(0).GetNode().GetId());
    }

    Y_UNIT_TEST(ShouldDeliverRequestsOnBehalfOfClientPipe)
    {
        using TEvRequest = TEvService::TEvGetNodeAttrRequest;

        TEnv env(TDuration::Zero());

        const auto tabletActorId =
            env.Registry->FindPipe(env.Pipe.ServerId)->TabletActorId;
        UNIT_ASSERT(tabletActorId);

        TActorId recipient;
        TActorId target;
        auto observer = env.Runtime.AddObserver<TEvRequest>(
            [&](TEvRequest::TPtr& ev)
            {
                recipient = ev->Recipient;
                target = ev->GetRecipientRewrite();
            });

        auto attr = env.Wait(
            env.Send(env.Tablet.CreateGetNodeAttrRequest(RootNodeId)));
        env.Record<NProto::TGetNodeAttrResponse>(attr);

        UNIT_ASSERT_VALUES_EQUAL(env.Pipe.ServerId, recipient);
        UNIT_ASSERT_VALUES_EQUAL(tabletActorId, target);
    }

    Y_UNIT_TEST(ShouldRejectUnsupportedMethods)
    {
        TEnv env(TDuration::Zero());

        UNIT_ASSERT(IsRdmaTabletMethod(TEvService::EvCreateNodeRequest));
        UNIT_ASSERT(
            IsRdmaTabletMethod(TEvIndexTablet::EvGenerateBlobIdsRequest));

        const ui32 unsupported[] = {
            1,
            TEvIndexTablet::EvCreateSessionInternalRequest,
            TEvIndexTablet::EvChangeStorageConfigRequest,
            TEvIndexTablet::EvUnsafeGetNodeRequest,
            TEvIndexTablet::EvRenameNodeInDestinationRequest,
            TEvIndexTablet::EvRegisterRdmaPipeClientRequest,
        };
        for (const ui32 methodId: unsupported) {
            UNIT_ASSERT_C(!IsRdmaTabletMethod(methodId), methodId);

            auto future = env.Send(
                env.Pipe.Connection,
                methodId,
                "" /* body */,
                TRope() /* payload */);
            UNIT_ASSERT_C(future.HasValue(), methodId);
            UNIT_ASSERT_VALUES_EQUAL_C(
                static_cast<ui32>(E_NOT_IMPLEMENTED),
                future.GetValue().Error.GetCode(),
                methodId);
        }
    }

    Y_UNIT_TEST(ShouldRejectMalformedBodies)
    {
        TEnv env(TDuration::Zero());

        auto future = env.Send(
            env.Pipe.Connection,
            TEvService::EvCreateNodeRequest,
            TString(11, '\xff'),
            TRope() /* payload */);
        UNIT_ASSERT(future.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_ARGUMENT),
            future.GetValue().Error.GetCode());
    }

    Y_UNIT_TEST(ShouldRejectConnectsForUnknownPipes)
    {
        TEnv env(TDuration::Zero());

        auto unknown = env.Handler->HandleConnect(
            env.Runtime.AllocateEdgeActor(env.NodeIdx));
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_REJECTED),
            unknown.GetError().GetCode());

        env.Runtime.ClosePipe(env.Pipe.ClientId, env.Pipe.Sender, env.NodeIdx);
        env.WaitUntil(
            [&] { return !env.Registry->FindPipe(env.Pipe.ServerId); });

        auto disconnected = env.Handler->HandleConnect(env.Pipe.ServerId);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_REJECTED),
            disconnected.GetError().GetCode());
    }

    Y_UNIT_TEST(ShouldRejectRequestsOfDisconnectedPipes)
    {
        TEnv env(TDuration::Zero());

        env.Runtime.ClosePipe(env.Pipe.ClientId, env.Pipe.Sender, env.NodeIdx);
        env.WaitUntil(
            [&] { return !env.Registry->FindPipe(env.Pipe.ServerId); });

        auto future = env.Send(env.Tablet.CreateGetNodeAttrRequest(RootNodeId));
        UNIT_ASSERT(future.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_REJECTED),
            future.GetValue().Error.GetCode());
    }

    Y_UNIT_TEST(ShouldRejectRequestsUndeliveredToTablet)
    {
        TEnv env(TDuration::Zero());

        const auto deadActorId =
            env.Runtime.Register(new TDeadActor(), env.NodeIdx);
        env.Runtime.DispatchEvents({}, TDuration::MilliSeconds(10));

        const auto pipeServerId = env.Runtime.AllocateEdgeActor(env.NodeIdx);
        env.Registry->RegisterPipe(pipeServerId, deadActorId, env.ForwarderId);

        auto response = env.Wait(env.Send(
            env.Tablet.CreateGetNodeAttrRequest(RootNodeId),
            env.Connect(pipeServerId)));
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_REJECTED),
            response.Error.GetCode());
    }

    Y_UNIT_TEST(ShouldRejectInFlightRequestsWhenTabletRestarts)
    {
        TEnv env(TDuration::Zero());

        bool dropped = false;
        env.DropResponsesToForwarder(
            TEvService::EvGetNodeAttrResponse,
            &dropped);

        auto future = env.Send(env.Tablet.CreateGetNodeAttrRequest(RootNodeId));
        env.WaitUntil([&] { return dropped; });
        UNIT_ASSERT(!future.HasValue());

        env.Tablet.RebootTablet();

        auto response = env.Wait(future);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_REJECTED),
            response.Error.GetCode());

        auto stale = env.Send(env.Tablet.CreateGetNodeAttrRequest(RootNodeId));
        UNIT_ASSERT(stale.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_REJECTED),
            stale.GetValue().Error.GetCode());

        env.Runtime.SetObserverFunc(&TTestActorRuntime::DefaultObserverFunc);
        env.Tablet.WaitReady();
        env.Pipe = env.ConnectPipe();

        auto attr = env.Wait(
            env.Send(env.Tablet.CreateGetNodeAttrRequest(RootNodeId)));
        env.Record<NProto::TGetNodeAttrResponse>(attr);
    }

    Y_UNIT_TEST(ShouldTimeOutRequests)
    {
        TEnv env(TDuration::Seconds(4));

        bool dropped = false;
        env.DropResponsesToForwarder(
            TEvService::EvGetNodeAttrResponse,
            &dropped);

        auto response = env.Wait(
            env.Send(env.Tablet.CreateGetNodeAttrRequest(RootNodeId)));
        UNIT_ASSERT(dropped);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_TIMEOUT),
            response.Error.GetCode());
    }

    Y_UNIT_TEST(ShouldRejectRequestsWhenForwarderStops)
    {
        TEnv env(TDuration::Zero());

        bool dropped = false;
        env.DropResponsesToForwarder(
            TEvService::EvGetNodeAttrResponse,
            &dropped);

        auto inFlight =
            env.Send(env.Tablet.CreateGetNodeAttrRequest(RootNodeId));
        env.WaitUntil([&] { return dropped; });

        env.Runtime.Send(
            new IEventHandle(
                env.ForwarderId,
                TActorId(),
                new TEvents::TEvPoisonPill()),
            env.NodeIdx);

        // sent before the forwarder handles the poison pill
        auto queued = env.Send(env.Tablet.CreateGetNodeAttrRequest(RootNodeId));

        auto response = env.Wait(inFlight);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_REJECTED),
            response.Error.GetCode());

        const TString tablet =
            env.Registry->FindPipe(env.Pipe.ServerId)->TabletActorId.ToString();

        response = env.Wait(queued);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_REJECTED),
            response.Error.GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            "rdma forwarder unavailable: request 2 of connection 1, tablet " +
                tablet,
            response.Error.GetMessage());

        auto late = env.Wait(
            env.Send(env.Tablet.CreateGetNodeAttrRequest(RootNodeId)));
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_REJECTED),
            late.Error.GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            "rdma forwarder unavailable: request 3 of connection 1, tablet " +
                tablet,
            late.Error.GetMessage());
    }

    Y_UNIT_TEST(ShouldForwardResponsePayload)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetExternalReadDataPayload(true);

        TEnv env(TDuration::Zero(), std::move(storageConfig));

        const ui64 nodeId =
            CreateNode(env.Tablet, TCreateNodeArgs::File(RootNodeId, "file"));
        const ui64 handle = CreateHandle(env.Tablet, nodeId);
        env.Tablet.WriteData(handle, 0, 4_KB, 'a');

        auto response = env.Wait(
            env.Send(env.Tablet.CreateReadDataRequest(handle, 0, 4_KB)));
        const auto& record = env.Record<NProto::TReadDataResponse>(response);
        UNIT_ASSERT_VALUES_EQUAL("", record.GetBuffer());
        UNIT_ASSERT_VALUES_EQUAL(response.Payload.GetSize(), record.GetLength());
        UNIT_ASSERT_VALUES_EQUAL(
            TString(4_KB, 'a'),
            response.Payload.ConvertToString().substr(
                record.GetBufferOffset()));
    }

    Y_UNIT_TEST(ShouldSubscribeClientOfPipeToFileSystemEvents)
    {
        const ui64 cacheTTL = TDuration::Minutes(9).MilliSeconds();

        NProto::TStorageConfig storageConfig;
        storageConfig.SetFileSystemEventsEnabled(true);
        storageConfig.SetFileSystemEventSubscriptionsSealPeriod(
            TDuration::Minutes(10).MilliSeconds());
        storageConfig.SetFileSystemEventSubscriptionsCacheTTLMargin(
            TDuration::Minutes(1).MilliSeconds());

        TEnv env(TDuration::Zero(), std::move(storageConfig));

        const ui64 nodeId =
            CreateNode(env.Tablet, TCreateNodeArgs::File(RootNodeId, "file"));

        // nothing but the registration has been sent through the pipe
        auto attr = env.Wait(env.Send(
            env.Tablet.CreateGetNodeAttrRequest(RootNodeId, "file")));
        const auto& record = env.Record<NProto::TGetNodeAttrResponse>(attr);
        UNIT_ASSERT_VALUES_EQUAL(nodeId, record.GetNode().GetId());
        UNIT_ASSERT_VALUES_EQUAL(cacheTTL, record.GetNodeCacheTTL());
        UNIT_ASSERT_VALUES_EQUAL(cacheTTL, record.GetNodeRefCacheTTL());

        // the event goes to the client of the pipe, not to the forwarder
        NProto::TFileSystemEvent event;
        event.MutableInvalidateNode()->SetNodeId(nodeId);
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            env.Tablet.GenerateFileSystemEvent(event)->Record.GetClientCount());
        auto received =
            env.Runtime.GrabEdgeEvent<TEvIndexTabletProxy::TEvFileSystemEvent>(
                env.Pipe.Sender,
                TDuration::Seconds(5));
        UNIT_ASSERT(received);
        UNIT_ASSERT_VALUES_EQUAL(
            nodeId,
            received->Get()->Record.GetInvalidateNode().GetNodeId());
    }

    Y_UNIT_TEST(ShouldRejectRequestsThatReachTabletAfterPipeDisconnection)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetFileSystemEventsEnabled(true);
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TEnv env(TDuration::Zero(), std::move(storageConfig));

        const ui64 nodeId =
            CreateNode(env.Tablet, TCreateNodeArgs::File(RootNodeId, "file"));
        const ui64 handle = CreateHandle(env.Tablet, nodeId);

        const auto tabletActorId =
            env.Registry->FindPipe(env.Pipe.ServerId)->TabletActorId;
        env.Runtime.ClosePipe(env.Pipe.ClientId, env.Pipe.Sender, env.NodeIdx);
        env.WaitUntil(
            [&] { return !env.Registry->FindPipe(env.Pipe.ServerId); });

        // a request that has passed the check of its pipe before the
        // disconnect reaches the tablet after it
        env.Registry->RegisterPipe(
            env.Pipe.ServerId,
            tabletActorId,
            env.ForwarderId);
        const auto connection = env.Connect(env.Pipe.ServerId);

        auto attr = env.Wait(env.Send(
            env.Tablet.CreateGetNodeAttrRequest(RootNodeId, "file"),
            connection));
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_REJECTED),
            env.Record<NProto::TGetNodeAttrResponse>(attr)
                .GetError()
                .GetCode());

        // the unconfirmed data of the request would outlive the cleanup that
        // the tablet does when the pipe disconnects
        auto generated = env.Wait(env.Send(
            env.Tablet.CreateGenerateBlobIdsRequest(nodeId, handle, 0, 4_KB),
            connection));
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_REJECTED),
            env.Record<NProtoPrivate::TGenerateBlobIdsResponse>(generated)
                .GetError()
                .GetCode());
        env.Runtime.DispatchEvents({}, TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_EQUAL(
            0,
            GetStorageStats(env.Tablet).GetUnconfirmedDataCount());

        NProto::TFileSystemEvent event;
        event.MutableInvalidateNode()->SetNodeId(nodeId);
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            env.Tablet.GenerateFileSystemEvent(event)->Record.GetClientCount());
    }

    Y_UNIT_TEST(ShouldDeleteUnconfirmedDataOnPipeDisconnection)
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetWriteBlobThreshold(1);
        storageConfig.SetAddingUnconfirmedDataEnabled(true);
        storageConfig.SetUnconfirmedDataCountHardLimit(10);

        TEnv env(TDuration::Zero(), std::move(storageConfig));

        const ui64 nodeId =
            CreateNode(env.Tablet, TCreateNodeArgs::File(RootNodeId, "file"));
        const ui64 handle = CreateHandle(env.Tablet, nodeId);

        auto generated = env.Wait(env.Send(
            env.Tablet.CreateGenerateBlobIdsRequest(nodeId, handle, 0, 4_KB)));
        UNIT_ASSERT(
            env.Record<NProtoPrivate::TGenerateBlobIdsResponse>(generated)
                .GetUnconfirmedFlowEnabled());
        env.Runtime.DispatchEvents({}, TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_EQUAL(
            1,
            GetStorageStats(env.Tablet).GetUnconfirmedDataCount());

        // the session's pipe stays connected
        env.Runtime.ClosePipe(env.Pipe.ClientId, env.Pipe.Sender, env.NodeIdx);
        env.Runtime.DispatchEvents({}, TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_EQUAL(
            0,
            GetStorageStats(env.Tablet).GetUnconfirmedDataCount());
    }

    Y_UNIT_TEST(ShouldMakeRequestCookieOfConnectionAndRequestIds)
    {
        const ui64 cookie = MakeRdmaRequestCookie(0x01020304, 0xfffffffe);
        UNIT_ASSERT_VALUES_EQUAL(0x01020304fffffffeull, cookie);
        UNIT_ASSERT_VALUES_EQUAL(0x01020304, GetRdmaConnectionId(cookie));
        UNIT_ASSERT_VALUES_EQUAL(0xfffffffe, GetRdmaRequestId(cookie));
    }

    Y_UNIT_TEST(ShouldNotMixUpRequestsOfDifferentConnections)
    {
        TEnv env(TDuration::Zero());

        const ui64 nodeId1 =
            CreateNode(env.Tablet, TCreateNodeArgs::File(RootNodeId, "file1"));
        const ui64 nodeId2 =
            CreateNode(env.Tablet, TCreateNodeArgs::File(RootNodeId, "file2"));

        const auto other = env.ConnectPipe();

        auto attr1 = env.Send(
            env.Tablet.CreateGetNodeAttrRequest(RootNodeId, "file1"));
        auto attr2 = env.Send(
            env.Tablet.CreateGetNodeAttrRequest(RootNodeId, "file2"),
            other.Connection);

        UNIT_ASSERT_VALUES_EQUAL(
            nodeId1,
            env.Record<NProto::TGetNodeAttrResponse>(env.Wait(attr1))
                .GetNode()
                .GetId());
        UNIT_ASSERT_VALUES_EQUAL(
            nodeId2,
            env.Record<NProto::TGetNodeAttrResponse>(env.Wait(attr2))
                .GetNode()
                .GetId());
    }

    Y_UNIT_TEST(ShouldDeduplicateRequestsRetriedOverPipe)
    {
        TEnv env(TDuration::Zero());

        auto createRequest = [&]
        {
            auto request = env.Tablet.CreateCreateNodeRequest(
                TCreateNodeArgs::File(RootNodeId, "file"));
            request->Record.MutableHeaders()->SetRequestId(100500);
            return request;
        };

        auto created = env.Wait(env.Send(createRequest()));
        const ui64 nodeId = env.Record<NProto::TCreateNodeResponse>(created)
            .GetNode()
            .GetId();
        UNIT_ASSERT(nodeId != InvalidNodeId);

        env.Tablet.SendRequest(createRequest());
        auto retried = env.Tablet.RecvCreateNodeResponse();
        UNIT_ASSERT_C(
            !HasError(retried->GetError()),
            FormatError(retried->GetError()));
        UNIT_ASSERT_VALUES_EQUAL(nodeId, retried->Record.GetNode().GetId());

        auto retriedOverRdma = env.Wait(env.Send(createRequest()));
        UNIT_ASSERT_VALUES_EQUAL(
            nodeId,
            env.Record<NProto::TCreateNodeResponse>(retriedOverRdma)
                .GetNode()
                .GetId());
    }
}

}   // namespace NCloud::NFileStore::NStorage
