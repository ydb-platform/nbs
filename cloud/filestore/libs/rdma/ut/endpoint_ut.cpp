#include <cloud/filestore/libs/rdma/endpoint.h>
#include <cloud/filestore/libs/rdma/protocol.h>
#include <cloud/filestore/libs/rdma/transport.h>
#include <cloud/filestore/libs/rdma_test/test_server.h>

#include <cloud/filestore/private/api/protos/tablet.pb.h>

#include <cloud/storage/core/libs/common/block_data_ref.h>
#include <cloud/storage/core/libs/common/context.h>
#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>
#include <cloud/storage/core/libs/rdma/iface/protobuf.h>
#include <cloud/storage/core/libs/rdma/iface/protocol.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/buffer.h>
#include <util/generic/hash.h>
#include <util/generic/yexception.h>
#include <util/system/event.h>

#include <thread>

namespace NCloud::NFileStore::NStorage {

using namespace NCloud::NStorage::NRdma;
using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TTestRequestHandler final
    : public IRdmaTabletRequestHandler
{
    ui32 Calls = 0;
    NProtoPrivate::TTabletRdmaRequest Envelope;
    TString Body;
    TString Payload;
    TString Exception;

    TPromise<TTabletTransportResponse> Response =
        NewPromise<TTabletTransportResponse>();

    TFuture<TTabletTransportResponse> HandleRequest(
        const NProtoPrivate::TTabletRdmaRequest& envelope,
        TStringBuf requestBody,
        TRope payload,
        TCallContextBasePtr callContext) override
    {
        Y_UNUSED(callContext);

        ++Calls;
        if (Exception) {
            ythrow yexception() << Exception;
        }

        Envelope = envelope;
        Body = TString(requestBody);
        Payload = payload.ConvertToString();
        return Response.GetFuture();
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TTestEndpointHandler final
    : public IRdmaTabletEndpointHandler
{
    ui32 Calls = 0;
    THashMap<NActors::TActorId, std::shared_ptr<TTestRequestHandler>>
        RequestHandlers;

    TResultOrError<IRdmaTabletRequestHandlerPtr> HandleConnect(
        const NActors::TActorId& pipeServerId) override
    {
        ++Calls;

        const auto* requestHandler = RequestHandlers.FindPtr(pipeServerId);
        if (!requestHandler) {
            return MakeError(E_REJECTED, "unknown pipe server");
        }

        return IRdmaTabletRequestHandlerPtr(*requestHandler);
    }
};

////////////////////////////////////////////////////////////////////////////////

TBuffer MakeExternalData(const NActors::TActorId& pipeServerId)
{
    return TTabletRdmaProtocol::SerializePipeServerId(pipeServerId);
}

TStringBuf AsStringBuf(const TBuffer& buffer)
{
    return {buffer.Data(), buffer.Size()};
}

////////////////////////////////////////////////////////////////////////////////

// The real server listens before StartEndpoint() returns the endpoint, so a
// client may connect and a poller thread may complete a request first.
struct TEarlyRequestServer final
    : public IServer
{
    const IServerPtr Server;
    const TBuffer ExternalData;
    const TStringBuf In;
    const TStringBuf Out;

    std::thread Poller;
    TManualEvent Handled;

    TEarlyRequestServer(
            IServerPtr server,
            TBuffer externalData,
            TStringBuf in,
            TStringBuf out)
        : Server(std::move(server))
        , ExternalData(std::move(externalData))
        , In(in)
        , Out(out)
    {}

    IServerEndpointPtr StartEndpoint(
        TString host,
        ui32 port,
        IServerHandlerPtr handler) override
    {
        return Server->StartEndpoint(std::move(host), port, std::move(handler));
    }

    IServerEndpointPtr StartEndpoint(
        TString host,
        ui32 port,
        IServerEndpointHandlerPtr endpointHandler) override
    {
        auto endpoint =
            Server->StartEndpoint(std::move(host), port, endpointHandler);

        Poller = std::thread(
            [this, endpointHandler]
            {
                auto [connection, error] =
                    endpointHandler->HandleConnect(AsStringBuf(ExternalData));
                Y_ABORT_UNLESS(!HasError(error));

                connection.RequestHandler->HandleRequest(
                    nullptr,
                    connection.RequestHandler->CreateCallContext(),
                    In,
                    Out);
                Handled.Signal();
            });
        Handled.WaitT(TDuration::MilliSeconds(100));

        return endpoint;
    }

    void Join()
    {
        Poller.join();
    }

    void Start() override
    {}

    void Stop() override
    {}

    void DumpHtml(IOutputStream& out) const override
    {
        Y_UNUSED(out);
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TNoEndpointServer final
    : public IServer
{
    IServerEndpointPtr StartEndpoint(
        TString host,
        ui32 port,
        IServerHandlerPtr handler) override
    {
        Y_UNUSED(host);
        Y_UNUSED(port);
        Y_UNUSED(handler);
        return nullptr;
    }

    IServerEndpointPtr StartEndpoint(
        TString host,
        ui32 port,
        IServerEndpointHandlerPtr endpointHandler) override
    {
        Y_UNUSED(host);
        Y_UNUSED(port);
        Y_UNUSED(endpointHandler);
        return nullptr;
    }

    void Start() override
    {}

    void Stop() override
    {}

    void DumpHtml(IOutputStream& out) const override
    {
        Y_UNUSED(out);
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TEnv
{
    const NActors::TActorId PipeServerId = NActors::TActorId(7, 8);
    const std::shared_ptr<TTestRequestHandler> RequestHandler;
    const std::shared_ptr<TTestEndpointHandler> EndpointHandler =
        std::make_shared<TTestEndpointHandler>();

    size_t ResponseBytes = 0;
    bool Responded = false;
    ui32 ErrorCode = S_OK;
    TString ErrorMessage;
    bool Failed = false;

    std::shared_ptr<TTestRdmaServer> Server;
    IServerHandlerPtr Connection;

    TString In;
    TString Out;

    explicit TEnv(size_t outSize)
        : TEnv(outSize, std::make_shared<TTestRequestHandler>(), TString())
    {}

    TEnv(
            size_t outSize,
            std::shared_ptr<TTestRequestHandler> requestHandler,
            TString earlyRequest)
        : RequestHandler(std::move(requestHandler))
        , In(std::move(earlyRequest))
        , Out(outSize, 0)
    {
        EndpointHandler->RequestHandlers[PipeServerId] = RequestHandler;

        Server = std::make_shared<TTestRdmaServer>(
            [this](void* context, size_t responseBytes)
            {
                Y_UNUSED(context);
                Responded = true;
                ResponseBytes = responseBytes;
            },
            [this](void* context, ui32 error, TStringBuf message)
            {
                Y_UNUSED(context);
                Failed = true;
                ErrorCode = error;
                ErrorMessage = TString(message);
            });

        std::shared_ptr<TEarlyRequestServer> earlyServer;
        IServerPtr server = Server;
        if (In) {
            earlyServer = std::make_shared<TEarlyRequestServer>(
                Server,
                MakeExternalData(PipeServerId),
                In,
                Out);
            server = earlyServer;
        }

        auto error = StartRdmaTabletEndpoint(
            *server,
            "::1",
            10021,
            CreateLoggingService("console")->CreateLog("NFS_RDMA"),
            EndpointHandler);
        UNIT_ASSERT_C(!HasError(error), FormatError(error));

        if (earlyServer) {
            earlyServer->Join();
        }

        Connection = Connect(PipeServerId);
    }

    IServerHandlerPtr Connect(const NActors::TActorId& pipeServerId) const
    {
        auto [connection, error] =
            Server->Connect(AsStringBuf(MakeExternalData(pipeServerId)));
        UNIT_ASSERT_C(!HasError(error), FormatError(error));
        UNIT_ASSERT(connection);
        return connection;
    }

    void Send(TString in)
    {
        Send(Connection, std::move(in));
    }

    void Send(const IServerHandlerPtr& connection, TString in)
    {
        In = std::move(in);
        connection->HandleRequest(
            nullptr,
            connection->CreateCallContext(),
            In,
            Out);
    }

    TProtoMessageSerializer::TParseResult ParseResponse() const
    {
        UNIT_ASSERT(Responded);
        auto result = TTabletRdmaProtocol::Serializer()->Parse(
            TStringBuf(Out).Head(ResponseBytes));
        UNIT_ASSERT_C(!HasError(result), FormatError(result.GetError()));
        return result.ExtractResult();
    }
};

TString MakeRequest(
    const NProtoPrivate::TTabletRdmaRequest& envelope,
    TStringBuf body)
{
    TBlockDataRef dataRef;
    TBlockDataRefSpan data;
    if (body) {
        dataRef = TBlockDataRef(body.data(), body.size());
        data = TBlockDataRefSpan(&dataRef, 1);
    }

    TString buffer(
        TProtoMessageSerializer::MessageByteSize(envelope, body.size()),
        0);
    TProtoMessageSerializer::SerializeWithData(
        buffer,
        TTabletRdmaProtocol::TabletRequest,
        0,
        envelope,
        data);
    return buffer;
}

TString MakeRequest(ui32 methodId, TStringBuf body)
{
    NProtoPrivate::TTabletRdmaRequest envelope;
    envelope.SetMethodId(methodId);
    return MakeRequest(envelope, body);
}

std::unique_ptr<NProto::TError> MakeRecord(TString message)
{
    auto record = std::make_unique<NProto::TError>();
    record->SetCode(E_IO);
    record->SetMessage(std::move(message));
    return record;
}

size_t ResponseByteSize(ui32 methodId, const NProto::TError& record)
{
    NProtoPrivate::TTabletRdmaResponse envelope;
    envelope.SetMethodId(methodId);
    return TProtoMessageSerializer::MessageByteSize(
        envelope,
        record.ByteSizeLong());
}

NProto::TError ParseRecord(TStringBuf data)
{
    NProto::TError record;
    UNIT_ASSERT(record.ParseFromArray(data.data(), data.size()));
    return record;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TRdmaTabletEndpointTest)
{
    Y_UNIT_TEST(ShouldReturnErrorWhenEndpointIsNotStarted)
    {
        TNoEndpointServer server;

        auto error = StartRdmaTabletEndpoint(
            server,
            "::",
            10021,
            CreateLoggingService("console")->CreateLog("NFS_RDMA"),
            std::make_shared<TTestEndpointHandler>());
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(E_FAIL), error.GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            "unable to start RDMA endpoint :::10021",
            error.GetMessage());
    }

    Y_UNIT_TEST(ShouldPassDecodedRequestAndSerializeTypedResponse)
    {
        TEnv env(4_KB);

        env.Send(MakeRequest(100, "request-body"));

        UNIT_ASSERT_VALUES_EQUAL(1, env.RequestHandler->Calls);
        UNIT_ASSERT_VALUES_EQUAL(
            100,
            env.RequestHandler->Envelope.GetMethodId());
        UNIT_ASSERT_VALUES_EQUAL("request-body", env.RequestHandler->Body);
        UNIT_ASSERT(!env.Responded);

        env.RequestHandler->Response.SetValue(
            TTabletTransportResponse(101, MakeRecord("typed response")));

        UNIT_ASSERT(!env.Failed);
        auto parsed = env.ParseResponse();
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(TTabletRdmaProtocol::TabletResponse),
            parsed.MsgId);
        const auto* envelope = static_cast<NProtoPrivate::TTabletRdmaResponse*>(
            parsed.Proto.get());
        UNIT_ASSERT_VALUES_EQUAL(101, envelope->GetMethodId());

        auto record = ParseRecord(parsed.Data);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(E_IO), record.GetCode());
        UNIT_ASSERT_VALUES_EQUAL("typed response", record.GetMessage());
    }

    Y_UNIT_TEST(ShouldPassPayloadSeparatelyFromRequestBody)
    {
        TEnv env(4_KB);

        NProtoPrivate::TTabletRdmaRequest envelope;
        envelope.SetMethodId(100);
        envelope.SetPayloadSize(7);

        env.Send(MakeRequest(envelope, "request-bodypayload"));

        UNIT_ASSERT_VALUES_EQUAL(1, env.RequestHandler->Calls);
        UNIT_ASSERT_VALUES_EQUAL("request-body", env.RequestHandler->Body);
        UNIT_ASSERT_VALUES_EQUAL("payload", env.RequestHandler->Payload);

        env.Send(MakeRequest(100, "request-body"));

        UNIT_ASSERT_VALUES_EQUAL(2, env.RequestHandler->Calls);
        UNIT_ASSERT_VALUES_EQUAL("request-body", env.RequestHandler->Body);
        UNIT_ASSERT_VALUES_EQUAL("", env.RequestHandler->Payload);
    }

    Y_UNIT_TEST(ShouldRejectPayloadThatDoesNotFitRequest)
    {
        TEnv env(4_KB);

        NProtoPrivate::TTabletRdmaRequest envelope;
        envelope.SetMethodId(100);
        envelope.SetPayloadSize(13);

        env.Send(MakeRequest(envelope, "request-body"));

        UNIT_ASSERT_VALUES_EQUAL(0, env.RequestHandler->Calls);
        UNIT_ASSERT(env.Failed);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(E_ARGUMENT), env.ErrorCode);
    }

    Y_UNIT_TEST(ShouldAnswerRequestCompletedWhileEndpointIsStarting)
    {
        auto requestHandler = std::make_shared<TTestRequestHandler>();
        requestHandler->Response.SetValue(
            TTabletTransportResponse(101, MakeRecord("early response")));

        TEnv env(4_KB, requestHandler, MakeRequest(100, "request-body"));

        UNIT_ASSERT_VALUES_EQUAL(1, requestHandler->Calls);
        UNIT_ASSERT_VALUES_EQUAL(100, requestHandler->Envelope.GetMethodId());
        UNIT_ASSERT(!env.Failed);
        auto parsed = env.ParseResponse();
        UNIT_ASSERT_VALUES_EQUAL(
            "early response",
            ParseRecord(parsed.Data).GetMessage());
    }

    Y_UNIT_TEST(ShouldPassRequestsToHandlerOfConnection)
    {
        TEnv env(4_KB);
        env.RequestHandler->Response.SetValue(
            TTabletTransportResponse(101, MakeRecord("response")));

        const NActors::TActorId other(9, 10);
        auto otherRequestHandler = std::make_shared<TTestRequestHandler>();
        otherRequestHandler->Response.SetValue(
            TTabletTransportResponse(101, MakeRecord("response")));
        env.EndpointHandler->RequestHandlers[other] = otherRequestHandler;

        auto connection = env.Connect(other);

        env.Send(connection, MakeRequest(100, "body"));
        UNIT_ASSERT_VALUES_EQUAL(0, env.RequestHandler->Calls);
        UNIT_ASSERT_VALUES_EQUAL(1, otherRequestHandler->Calls);

        env.Send(MakeRequest(100, "body"));
        UNIT_ASSERT_VALUES_EQUAL(1, env.RequestHandler->Calls);
        UNIT_ASSERT_VALUES_EQUAL(1, otherRequestHandler->Calls);

        env.Send(connection, MakeRequest(100, "body"));
        UNIT_ASSERT_VALUES_EQUAL(1, env.RequestHandler->Calls);
        UNIT_ASSERT_VALUES_EQUAL(2, otherRequestHandler->Calls);
    }

    Y_UNIT_TEST(ShouldRejectConnectWithoutPipeServer)
    {
        TEnv env(4_KB);
        const ui32 calls = env.EndpointHandler->Calls;

        auto [connection, error] = env.Server->Connect(TStringBuf());
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_ARGUMENT),
            error.GetCode());
        UNIT_ASSERT(!connection);
        UNIT_ASSERT_VALUES_EQUAL(calls, env.EndpointHandler->Calls);
    }

    Y_UNIT_TEST(ShouldRejectConnectRejectedByEndpointHandler)
    {
        TEnv env(4_KB);

        auto [connection, error] = env.Server->Connect(
            AsStringBuf(MakeExternalData(NActors::TActorId(9, 10))));
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_REJECTED),
            error.GetCode());
        UNIT_ASSERT(!connection);
    }

    Y_UNIT_TEST(ShouldRejectConnectWithoutRequestHandler)
    {
        TEnv env(4_KB);

        const NActors::TActorId other(9, 10);
        env.EndpointHandler->RequestHandlers[other] = nullptr;

        auto [connection, error] =
            env.Server->Connect(AsStringBuf(MakeExternalData(other)));
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_INVALID_STATE),
            error.GetCode());
        UNIT_ASSERT(!connection);
    }

    Y_UNIT_TEST(ShouldSerializeResponsePayloadAfterRecord)
    {
        TEnv env(4_KB);

        env.Send(MakeRequest(100, "request-body"));

        TTabletTransportResponse response(101, MakeRecord("response"));
        response.Payload = TRope(TString("pay"));
        response.Payload.Insert(response.Payload.End(), TRope(TString("load")));
        env.RequestHandler->Response.SetValue(std::move(response));

        UNIT_ASSERT(!env.Failed);
        auto parsed = env.ParseResponse();
        const auto* envelope = static_cast<NProtoPrivate::TTabletRdmaResponse*>(
            parsed.Proto.get());
        UNIT_ASSERT_VALUES_EQUAL(101, envelope->GetMethodId());
        UNIT_ASSERT_VALUES_EQUAL(7, envelope->GetPayloadSize());

        const auto bodySize = parsed.Data.size() - 7;
        UNIT_ASSERT_VALUES_EQUAL(
            "response",
            ParseRecord(parsed.Data.Head(bodySize)).GetMessage());
        UNIT_ASSERT_VALUES_EQUAL("payload", parsed.Data.Tail(bodySize));
    }

    Y_UNIT_TEST(ShouldRejectResponsePayloadThatDoesNotFitOutBuffer)
    {
        const auto record = MakeRecord("response");
        TEnv env(ResponseByteSize(101, *record) + 6);

        env.Send(MakeRequest(100, "request-body"));

        TTabletTransportResponse response(101, MakeRecord("response"));
        response.Payload = TRope(TString("payload"));
        env.RequestHandler->Response.SetValue(std::move(response));

        UNIT_ASSERT(!env.Responded);
        UNIT_ASSERT(env.Failed);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_RDMA_RESPONSE_TOO_LARGE),
            env.ErrorCode);
    }

    Y_UNIT_TEST(ShouldSerializeEmptyResponse)
    {
        TEnv env(4_KB);

        env.Send(MakeRequest(2, ""));
        env.RequestHandler->Response.SetValue(TTabletTransportResponse(
            3,
            std::make_unique<NProto::TError>()));

        auto parsed = env.ParseResponse();
        UNIT_ASSERT(parsed.Data.empty());
    }

    Y_UNIT_TEST(ShouldReplyWithHandlerError)
    {
        TEnv env(4_KB);

        env.Send(MakeRequest(2, "body"));
        env.RequestHandler->Response.SetValue(TTabletTransportResponse(
            MakeError(E_TIMEOUT, "tablet request timed out")));

        UNIT_ASSERT(!env.Responded);
        UNIT_ASSERT(env.Failed);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(E_TIMEOUT), env.ErrorCode);
        UNIT_ASSERT_VALUES_EQUAL("tablet request timed out", env.ErrorMessage);
    }

    Y_UNIT_TEST(ShouldReplyWithErrorWhenHandlerThrows)
    {
        TEnv env(4_KB);
        env.RequestHandler->Exception = "handler failed";

        env.Send(MakeRequest(2, "body"));

        UNIT_ASSERT_VALUES_EQUAL(1, env.RequestHandler->Calls);
        UNIT_ASSERT(!env.Responded);
        UNIT_ASSERT(env.Failed);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(E_FAIL), env.ErrorCode);
        UNIT_ASSERT_STRING_CONTAINS(env.ErrorMessage, "handler failed");
    }

    Y_UNIT_TEST(ShouldReplyWithErrorWhenResponseFutureFails)
    {
        TEnv env(4_KB);
        env.RequestHandler->Response.SetException("tablet request failed");

        env.Send(MakeRequest(2, "body"));

        UNIT_ASSERT(!env.Responded);
        UNIT_ASSERT(env.Failed);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(E_FAIL), env.ErrorCode);
        UNIT_ASSERT_STRING_CONTAINS(env.ErrorMessage, "tablet request failed");
    }

    Y_UNIT_TEST(ShouldRejectMalformedRequest)
    {
        TEnv env(4_KB);

        env.Send(TString(RDMA_PROTO_HEADER_SIZE, 0));

        UNIT_ASSERT_VALUES_EQUAL(0, env.RequestHandler->Calls);
        UNIT_ASSERT(env.Failed);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(E_ARGUMENT), env.ErrorCode);
    }

    Y_UNIT_TEST(ShouldRejectUnexpectedMessageId)
    {
        TEnv env(4_KB);

        NProtoPrivate::TTabletRdmaResponse envelope;
        envelope.SetMethodId(1);
        TString in(TProtoMessageSerializer::MessageByteSize(envelope, 0), 0);
        TProtoMessageSerializer::Serialize(
            in,
            TTabletRdmaProtocol::TabletResponse,
            0,
            envelope);

        env.Send(std::move(in));

        UNIT_ASSERT_VALUES_EQUAL(0, env.RequestHandler->Calls);
        UNIT_ASSERT(env.Failed);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_NOT_IMPLEMENTED),
            env.ErrorCode);
    }

    Y_UNIT_TEST(ShouldSerializeResponseThatExactlyFitsOutBuffer)
    {
        auto record = MakeRecord("exact fit");
        const size_t responseBytes = ResponseByteSize(3, *record);

        TEnv env(responseBytes);

        env.Send(MakeRequest(2, "body"));
        env.RequestHandler->Response.SetValue(
            TTabletTransportResponse(3, std::move(record)));

        UNIT_ASSERT(!env.Failed);
        UNIT_ASSERT_VALUES_EQUAL(responseBytes, env.ResponseBytes);
        auto parsed = env.ParseResponse();
        UNIT_ASSERT_VALUES_EQUAL(
            "exact fit",
            ParseRecord(parsed.Data).GetMessage());
    }

    Y_UNIT_TEST(ShouldRejectResponseThatDoesNotFitOutBuffer)
    {
        auto record = MakeRecord("one byte too long");
        TEnv env(ResponseByteSize(3, *record) - 1);

        env.Send(MakeRequest(2, "body"));
        env.RequestHandler->Response.SetValue(
            TTabletTransportResponse(3, std::move(record)));

        UNIT_ASSERT(!env.Responded);
        UNIT_ASSERT(env.Failed);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(E_RDMA_RESPONSE_TOO_LARGE),
            env.ErrorCode);
    }
}

}   // namespace NCloud::NFileStore::NStorage
