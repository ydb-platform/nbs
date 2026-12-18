#include <cloud/blockstore/libs/client_rdma/protocol.h>
#include <cloud/blockstore/libs/client_rdma/rdma_client.h>

#include <cloud/blockstore/libs/service/context.h>
#include <cloud/blockstore/libs/service/request.h>
#include <cloud/blockstore/libs/service/service_test.h>
#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/guarded_sglist.h>
#include <cloud/storage/core/libs/common/helpers.h>
#include <cloud/storage/core/libs/common/sglist.h>
#include <cloud/storage/core/libs/common/task_queue.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>
#include <cloud/storage/core/libs/diagnostics/trace_serializer.h>
#include <cloud/storage/core/libs/rdma/iface/client.h>
#include <cloud/storage/core/libs/rdma/iface/protobuf.h>
#include <cloud/storage/core/libs/rdma/iface/protocol.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/deque.h>
#include <util/generic/hash.h>
#include <util/generic/string.h>
#include <util/string/builder.h>
#include <util/string/printf.h>

namespace NCloud::NBlockStore::NClient {

using namespace NThreading;
using namespace NCloud::NStorage;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui32 DefaultBlockSize = 4096;

////////////////////////////////////////////////////////////////////////////////

class TRequest: public NRdma::TClientRequest
{
private:
    ui32& LiveRequests;

public:
    TRequest(
            NRdma::IClientRequestHandlerPtr handler,
            std::unique_ptr<NRdma::TNullContext> context,
            ui32& liveRequests)
        : NRdma::TClientRequest(std::move(handler), std::move(context))
        , LiveRequests(liveRequests)
    {
        ++LiveRequests;
    }

    ~TRequest() override
    {
        delete[] RequestBuffer.data();
        delete[] ResponseBuffer.data();
        --LiveRequests;
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TManualTaskQueue: public ITaskQueue
{
    TVector<ITaskPtr> Tasks;

    void Start() override
    {}

    void Stop() override
    {}

    void Enqueue(ITaskPtr task) override
    {
        Tasks.push_back(std::move(task));
    }

    void RunAll()
    {
        auto tasks = std::move(Tasks);
        for (auto& task: tasks) {
            task->Execute();
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TTestShuttle: public NLWTrace::IShuttle
{
    TTestShuttle()
        : IShuttle(0, 0)
    {}

    bool DoAddProbe(NLWTrace::TProbe*, const NLWTrace::TParams&, ui64) override
    {
        return true;
    }

    void DoEndOfTrack() override
    {}

    void DoDrop() override
    {}

    void DoSerialize(NLWTrace::TShuttleTrace&) override
    {}

    bool DoFork(NLWTrace::TShuttlePtr&) override
    {
        return false;
    }

    bool DoJoin(const NLWTrace::TShuttlePtr&) override
    {
        return true;
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TTestClientEndpoint: public NRdma::IClientEndpoint
{
    using TReadBlocksRequestCallback =
        std::function<void(NProto::TReadBlocksRequest*)>;
    using TWriteBlocksRequestCallback =
        std::function<void(NProto::TWriteBlocksRequest*)>;


    TReadBlocksRequestCallback ReadBlocksCheck;
    TWriteBlocksRequestCallback WriteBlocksCheck;

    ui32 ReadBlocksResponseMsgId = TBlockStoreProtocol::ReadBlocksResponse;

    ui64 NextRequestId = 0;
    ui32 LiveRequests = 0;

    TResultOrError<NRdma::TClientRequestPtr> AllocateRequest(
        NRdma::IClientRequestHandlerPtr handler,
        std::unique_ptr<NRdma::TNullContext> context,
        size_t requestBytes,
        size_t responseBytes) override
    {
        auto req = std::make_unique<TRequest>(
            std::move(handler),
            std::move(context),
            LiveRequests);
        req->RequestBuffer = {new char[requestBytes], requestBytes};
        req->ResponseBuffer = {new char[responseBytes], responseBytes};

        return NRdma::TClientRequestPtr(std::move(req));
    }

    ui64 SendRequest(
        NRdma::TClientRequestPtr req,
        TCallContextBasePtr callContext) override
    {
        Y_UNUSED(callContext);

        auto reqId = ++NextRequestId;

        auto* serializer = TBlockStoreProtocol::Serializer();
        auto [result, err] = serializer->Parse(req->RequestBuffer);
        UNIT_ASSERT_C(!HasError(err), err.GetMessage());

        size_t responseBytes = 0;
        switch (result.MsgId) {
            case TBlockStoreProtocol::ReadBlocksRequest: {
                NProto::TReadBlocksResponse response;
                response.MutableHeaders()->MutableTrace()->SetRequestStartTime(
                    1);

                using TProto = NProto::TReadBlocksRequest;
                auto* request = static_cast<TProto*>(result.Proto.get());

                if (ReadBlocksCheck) {
                    ReadBlocksCheck(request);
                }

                const size_t dataBytes =
                    request->GetBlockSize() * request->GetBlocksCount();
                TString payload(dataBytes, 'r');
                TSgList payloadSgList{
                    {payload.data(), payload.size()},
                };

                responseBytes = NRdma::TProtoMessageSerializer::
                    SerializeWithData(
                        req->ResponseBuffer,
                        ReadBlocksResponseMsgId,
                        0,
                        response,
                        payloadSgList);
                break;
            }
            case TBlockStoreProtocol::WriteBlocksRequest: {
                NProto::TWriteBlocksResponse response;

                using TProto = NProto::TWriteBlocksRequest;
                auto* request = static_cast<TProto*>(result.Proto.get());

                if (WriteBlocksCheck) {
                    WriteBlocksCheck(request);
                }

                responseBytes = NRdma::TProtoMessageSerializer::Serialize(
                    req->ResponseBuffer,
                    TBlockStoreProtocol::WriteBlocksResponse,
                    0,
                    response);
                break;
            }
            default: {
                Y_ABORT_UNLESS(false, "unsupported MsgId: %u", result.MsgId);
            }
        }

        auto* handler = req->Handler.get();
        handler->HandleResponse(
            std::move(req),
            NRdma::RDMA_PROTO_OK,
            responseBytes);

        return reqId;
    }

    void CancelRequest(ui64 reqId) override
    {
        Y_UNUSED(reqId);
    }

    ui32 StopCount = 0;

    // when initialized, the stop stays pending until the test completes it
    TPromise<void> StopPromise;

    TFuture<void> Stop() override
    {
        ++StopCount;
        return StopPromise.Initialized() ? StopPromise.GetFuture()
                                         : MakeFuture();
    }

    void TryForceReconnect() override
    {
    }

    size_t GetMaxBufferSize() const override
    {
        return Max<size_t>();
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TTestRdmaClient: public NRdma::IClient
{
    std::shared_ptr<TTestClientEndpoint> Endpoint;
    NThreading::TPromise<NRdma::IClientEndpointPtr> Promise;

    TTestRdmaClient()
    {
        Endpoint = std::make_shared<TTestClientEndpoint>();
    }

    TFuture<NRdma::IClientEndpointPtr> StartEndpoint(
        TString host,
        ui32 port,
        TBuffer externalData) override
    {
        Y_UNUSED(host);
        Y_UNUSED(port);
        Y_UNUSED(externalData);

        return MakeFuture<NRdma::IClientEndpointPtr>(Endpoint);
    }

    TResultOrError<NRdma::IClientEndpointPtr> StartEndpoint(
        TString host,
        ui32 port,
        NCloud::IClientConnectionHandlerPtr handler,
        TBuffer externalData) override
    {
        Y_UNUSED(host);
        Y_UNUSED(port);
        Y_UNUSED(handler);
        Y_UNUSED(externalData);

        return NRdma::IClientEndpointPtr(Endpoint);
    }

    void Start() override
    {}

    void Stop() override
    {}

    void DumpHtml(IOutputStream& out) const override
    {
        Y_UNUSED(out);
    }

    bool IsAlignedDataEnabled() const override
    {
        return false;
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TTestEnv
{
    ILoggingServicePtr Logging = CreateLoggingService("console");
    ITraceSerializerPtr TraceSerializer = CreateTraceSerializerStub();
    ITaskQueuePtr TaskQueue = CreateTaskQueueStub();
    std::shared_ptr<TTestRdmaClient> Client =
        std::make_shared<TTestRdmaClient>();
    std::shared_ptr<TTestService> VolumeClient =
        std::make_shared<TTestService>();

    TRdmaEndpointConfig Config{"localhost", 12345};

    IBlockStorePtr CreateEndpointClient()
    {
        return CreateRdmaEndpointClient(
            Logging,
            Client,
            VolumeClient,
            TraceSerializer,
            TaskQueue,
            Config);
    }

    IBlockStorePtr CreateDataEndpoint()
    {
        auto result = CreateRdmaDataEndpoint(
            Logging,
            Client,
            TraceSerializer,
            TaskQueue,
            Config,
            nullptr);
        UNIT_ASSERT_C(
            !HasError(result.GetError()),
            result.GetError().GetMessage());
        return result.GetResult();
    }
};

////////////////////////////////////////////////////////////////////////////////

std::shared_ptr<NProto::TReadBlocksLocalRequest> MakeReadRequest(
    ui64 startIndex,
    ui32 blocksCount,
    TVector<TString>& blocks)
{
    auto request = std::make_shared<NProto::TReadBlocksLocalRequest>();
    request->SetStartIndex(startIndex);
    request->SetBlocksCount(blocksCount);
    request->SetBlockSize(DefaultBlockSize);

    TSgList sglist;
    blocks.resize(blocksCount);
    for (ui32 i = 0; i < blocksCount; ++i) {
        blocks[i].resize(DefaultBlockSize, 0);
        sglist.emplace_back(
            const_cast<char*>(blocks[i].data()),
            blocks[i].size());
    }
    request->Sglist = TGuardedSgList(std::move(sglist));

    return request;
}

std::shared_ptr<NProto::TWriteBlocksLocalRequest> MakeWriteRequest(
    ui64 startIndex,
    const TVector<TString>& data)
{
    auto request = std::make_shared<NProto::TWriteBlocksLocalRequest>();
    request->SetStartIndex(startIndex);
    request->SetBlockSize(DefaultBlockSize);

    TSgList sglist;
    size_t bytesCount = 0;
    for (const auto& b: data) {
        sglist.emplace_back(b.data(), b.size());
        bytesCount += b.size();
    }

    UNIT_ASSERT_C(
        bytesCount % request->GetBlockSize() == 0,
        "WriteBlocks request is not multiple of BlockSize");

    request->BlocksCount = static_cast<ui32>(bytesCount / DefaultBlockSize);
    request->Sglist = TGuardedSgList(std::move(sglist));

    return request;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TRdmaClientTest)
{
    Y_UNIT_TEST(ShouldSetBlockSizeInHeader)
    {
        TTestEnv env;
        auto endpoint = env.CreateDataEndpoint();

        env.Client->Endpoint->ReadBlocksCheck =
            [] (NProto::TReadBlocksRequest* request)
            {
                UNIT_ASSERT_VALUES_EQUAL(DefaultBlockSize, request->GetBlockSize());
            };

        env.Client->Endpoint->WriteBlocksCheck =
            [] (NProto::TWriteBlocksRequest* request)
            {
                UNIT_ASSERT_VALUES_EQUAL(DefaultBlockSize, request->GetBlockSize());
            };

        {
            TVector<TString> blocks;
            auto request = MakeReadRequest(0, 1, blocks);
            auto future = endpoint->ReadBlocksLocal(
                MakeIntrusive<TCallContext>(),
                std::move(request));
            UNIT_ASSERT_C(future.HasValue(), "Value not set");
            UNIT_ASSERT_VALUES_EQUAL(
                S_OK,
                future.GetValue().GetError().GetCode());
        }

        {
            TVector<TString> blocks;
            blocks.push_back(TString(DefaultBlockSize, 'q'));
            auto request = MakeWriteRequest(0,  blocks);
            auto future = endpoint->WriteBlocksLocal(
                MakeIntrusive<TCallContext>(),
                std::move(request));
            UNIT_ASSERT_C(future.HasValue(), "Value not set");
            UNIT_ASSERT_VALUES_EQUAL(
                S_OK,
                future.GetValue().GetError().GetCode());
        }
    }

    Y_UNIT_TEST(ShouldFailReadWhenSglistClosed)
    {
        TTestEnv env;
        auto endpoint = env.CreateDataEndpoint();

        TVector<TString> blocks;
        auto request = MakeReadRequest(0, 1, blocks);
        request->Sglist.Close();

        auto future = endpoint->ReadBlocksLocal(
            MakeIntrusive<TCallContext>(),
            std::move(request));

        UNIT_ASSERT(future.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(
            E_CANCELLED,
            future.GetValue().GetError().GetCode());
    }

    Y_UNIT_TEST(ShouldFailWriteWhenSglistClosed)
    {
        TTestEnv env;
        auto endpoint = env.CreateDataEndpoint();

        TVector<TString> blocks;
        blocks.push_back(TString(DefaultBlockSize, 'w'));
        auto request = MakeWriteRequest(0,  blocks);
        request->Sglist.Close();

        auto future = endpoint->WriteBlocksLocal(
            MakeIntrusive<TCallContext>(),
            std::move(request));

        UNIT_ASSERT(future.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(
            E_CANCELLED,
            future.GetValue().GetError().GetCode());
    }

    Y_UNIT_TEST(ShouldNotWaitForTheStopWhenDestroyed)
    {
        TTestEnv env;
        env.Client->Endpoint->StopPromise = NewPromise<void>();

        auto endpoint = env.CreateDataEndpoint();

        // reaching the next line at all is the point: the thread destroying an
        // endpoint may be the only one able to carry the stop out
        endpoint.reset();

        UNIT_ASSERT_VALUES_EQUAL(1, env.Client->Endpoint->StopCount);
        UNIT_ASSERT_C(
            !env.Client->Endpoint->StopPromise.HasValue(),
            "the stop completed on its own, so the test proves nothing");
    }

    Y_UNIT_TEST(ShouldCompleteOnTaskQueueAfterReleasingRequest)
    {
        TTestEnv env;
        auto taskQueue = std::make_shared<TManualTaskQueue>();
        env.TaskQueue = taskQueue;
        auto endpoint = env.CreateDataEndpoint();

        TVector<TString> blocks;
        auto future = endpoint->ReadBlocksLocal(
            MakeIntrusive<TCallContext>(),
            MakeReadRequest(0, 1, blocks));

        // a reconnect may free the response buffer once the request is gone,
        // so the data is copied out before the completion is handed over
        UNIT_ASSERT(!future.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(0, env.Client->Endpoint->LiveRequests);
        UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'r'), blocks[0]);

        taskQueue->RunAll();

        UNIT_ASSERT(future.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            future.GetValue().GetError().GetCode());
    }

    Y_UNIT_TEST(ShouldCompleteWithErrorWhenResponseHandlingThrows)
    {
        TTestEnv env;
        env.Client->Endpoint->ReadBlocksResponseMsgId =
            TBlockStoreProtocol::WriteBlocksResponse;
        auto endpoint = env.CreateDataEndpoint();

        TVector<TString> blocks;
        auto context = MakeIntrusive<TCallContext>();
        context->EnableLatencyTiming();
        auto future = endpoint->ReadBlocksLocal(
            context,
            MakeReadRequest(0, 1, blocks));

        UNIT_ASSERT(future.HasValue());
        UNIT_ASSERT(!context->GetLatencyThrottleDelay());
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            future.GetValue().GetError().GetCode());
    }

    Y_UNIT_TEST(ShouldSurviveExceptionInResponseSubscriber)
    {
        TTestEnv env;
        auto taskQueue = std::make_shared<TManualTaskQueue>();
        env.TaskQueue = taskQueue;
        auto endpoint = env.CreateDataEndpoint();

        TVector<TString> blocks;
        auto future = endpoint->ReadBlocksLocal(
            MakeIntrusive<TCallContext>(),
            MakeReadRequest(0, 1, blocks));
        future.Subscribe([](const auto&) { ythrow yexception() << "test"; });

        // a task must not let it out: ITask::Execute is noexcept
        taskQueue->RunAll();

        UNIT_ASSERT(future.HasValue());
    }

    Y_UNIT_TEST(ShouldReadIntoSglistLargerThanData)
    {
        TTestEnv env;
        auto endpoint = env.CreateDataEndpoint();

        TString buffer(2 * DefaultBlockSize, 0);
        auto request = std::make_shared<NProto::TReadBlocksLocalRequest>();
        request->SetBlocksCount(1);
        request->SetBlockSize(DefaultBlockSize);
        request->Sglist = TGuardedSgList({{buffer.data(), buffer.size()}});

        auto future = endpoint->ReadBlocksLocal(
            MakeIntrusive<TCallContext>(),
            std::move(request));

        UNIT_ASSERT(future.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            future.GetValue().GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            TString(DefaultBlockSize, 'r') + TString(DefaultBlockSize, 0),
            buffer);
    }

    Y_UNIT_TEST(ShouldNotReturnServerTraceInReadResponse)
    {
        TTestEnv env;
        auto endpoint = env.CreateDataEndpoint();

        auto callContext = MakeIntrusive<TCallContext>();
        callContext->LWOrbit.AddShuttle(MakeIntrusive<TTestShuttle>());

        TVector<TString> blocks;
        auto future = endpoint->ReadBlocksLocal(
            callContext,
            MakeReadRequest(0, 1, blocks));

        UNIT_ASSERT(future.HasValue());
        const auto& response = future.GetValue();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, response.GetError().GetCode());
        UNIT_ASSERT(!response.GetHeaders().HasTrace());
    }
}

}   // namespace NCloud::NBlockStore::NClient
