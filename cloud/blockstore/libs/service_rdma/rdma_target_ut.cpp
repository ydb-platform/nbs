#include <cloud/blockstore/libs/service_rdma/rdma_target.h>
#include <cloud/blockstore/libs/service_rdma/rdma_protocol.h>

#include <cloud/blockstore/libs/service/request.h>
#include <cloud/blockstore/libs/service/service_test.h>

#include <cloud/storage/core/libs/diagnostics/logging.h>
#include <cloud/storage/core/libs/diagnostics/trace_serializer.h>
#include <cloud/storage/core/libs/rdma/iface/protobuf.h>
#include <cloud/storage/core/libs/rdma/iface/server.h>

#include <contrib/ydb/library/actors/prof/tag.h>

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/threading/future/future.h>

#include <util/generic/hash.h>
#include <util/system/mutex.h>

#include <thread>

namespace NCloud::NBlockStore::NStorage {

using NCloud::NStorage::NRdma::TProtoMessageSerializer;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui32 TestBlockSize = 4096;

////////////////////////////////////////////////////////////////////////////////

struct TReply
{
    size_t ResponseBytes = 0;
    ui32 Error = S_OK;
    std::thread::id ThreadId;
};

class TTestEndpoint: public NCloud::NStorage::NRdma::IServerEndpoint
{
    TMutex Lock;
    THashMap<void*, NThreading::TPromise<TReply>> Replies;

public:
    void SendResponse(void* context, size_t responseBytes) override
    {
        GetReply(context).SetValue(
            {.ResponseBytes = responseBytes,
             .ThreadId = std::this_thread::get_id()});
    }

    void SendError(void* context, ui32 error, TStringBuf message) override
    {
        Y_UNUSED(message);
        GetReply(context).SetValue(
            {.Error = error, .ThreadId = std::this_thread::get_id()});
    }

    NThreading::TFuture<TReply> WaitReply(void* context = nullptr)
    {
        return GetReply(context).GetFuture();
    }

    NThreading::TFuture<void> WaitDone()
    {
        return WaitReply().IgnoreResult();
    }

private:
    NThreading::TPromise<TReply> GetReply(void* context)
    {
        with_lock (Lock) {
            auto& reply = Replies[context];
            if (!reply.Initialized()) {
                reply = NThreading::NewPromise<TReply>();
            }
            return reply;
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

class TTestServer: public NCloud::NStorage::NRdma::IServer
{
    std::shared_ptr<TTestEndpoint> Endpoint;
    NCloud::NStorage::NRdma::IServerHandlerPtr Handler;

public:
    NCloud::NStorage::NRdma::IServerEndpointPtr StartEndpoint(
        TString host,
        ui32 port,
        NCloud::NStorage::NRdma::IServerHandlerPtr handler) override
    {
        Y_UNUSED(host);
        Y_UNUSED(port);
        Handler = std::move(handler);
        Endpoint = std::make_shared<TTestEndpoint>();
        return Endpoint;
    }

    NCloud::NStorage::NRdma::IServerEndpointPtr StartEndpoint(
        TString host,
        ui32 port,
        NCloud::NStorage::NRdma::IServerEndpointHandlerPtr endpointHandler)
        override
    {
        Y_UNUSED(host);
        Y_UNUSED(port);
        Y_UNUSED(endpointHandler);
        return nullptr;
    }

    void Start() override {}
    void Stop() override {}
    void DumpHtml(IOutputStream& out) const override { Y_UNUSED(out); }

    NCloud::NStorage::NRdma::IServerHandlerPtr GetHandler() const
    {
        return Handler;
    }

    std::shared_ptr<TTestEndpoint> GetEndpoint() const
    {
        return Endpoint;
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TTestEnv
{
    std::shared_ptr<TTestServer> Server;
    IStartablePtr Target;

    NCloud::NStorage::NRdma::IServerHandlerPtr GetHandler() const
    {
        return Server->GetHandler();
    }

    std::shared_ptr<TTestEndpoint> GetEndpoint() const
    {
        return Server->GetEndpoint();
    }
};

TTestEnv CreateTestEnv(
    IBlockStorePtr service,
    const NProto::TRdmaTarget& rdmaTargetProto = {})
{
    auto server = std::make_shared<TTestServer>();

    auto config =
        std::make_shared<TBlockstoreServerRdmaTargetConfig>(rdmaTargetProto);

    auto logging = CreateLoggingService("console");
    auto traceSerializer = CreateTraceSerializerStub();

    auto target = CreateBlockstoreServerRdmaTarget(
        config,
        std::move(logging),
        std::move(traceSerializer),
        server,
        std::move(service));

    target->Start();

    return TTestEnv{std::move(server), std::move(target)};
}

TTestEnv CreateTestEnv(IBlockStorePtr service, ui32 workers)
{
    NProto::TRdmaTarget config;
    config.SetWorkerThreads(workers);
    return CreateTestEnv(std::move(service), config);
}

TString SerializeReadBlocksRequest(ui32 blocksCount)
{
    NProto::TReadBlocksRequest request;
    request.SetBlockSize(TestBlockSize);
    request.SetBlocksCount(blocksCount);

    TString buffer(TProtoMessageSerializer::MessageByteSize(request, 0), 0);
    TProtoMessageSerializer::Serialize(
        buffer,
        TBlockStoreServerProtocol::EvReadBlocksRequest,
        0,
        request);
    return buffer;
}

TString SerializeWriteBlocksRequest(const TString& data)
{
    NProto::TWriteBlocksRequest request;
    request.SetBlockSize(TestBlockSize);

    const TBlockDataRef dataRef{data.data(), data.size()};

    TString buffer(
        TProtoMessageSerializer::MessageByteSize(request, data.size()),
        0);
    TProtoMessageSerializer::SerializeWithData(
        buffer,
        TBlockStoreServerProtocol::EvWriteBlocksRequest,
        0,
        request,
        TBlockDataRefSpan{&dataRef, 1});
    return buffer;
}

TReply RunInlineRequest(IBlockStorePtr service, TStringBuf in, TStringBuf out)
{
    auto env = CreateTestEnv(std::move(service), 0);
    auto handler = env.GetHandler();
    auto reply = env.GetEndpoint()->WaitReply();
    handler->HandleRequest(nullptr, handler->CreateCallContext(), in, out);
    UNIT_ASSERT(reply.HasValue());
    UNIT_ASSERT(reply.GetValue().ThreadId == std::this_thread::get_id());
    env.Target->Stop();
    return reply.GetValue();
}

// Ping replies synchronously on the thread handling the request.
// With a single worker it also serves as a barrier for previous tasks.
TReply PingAndWait(
    const NCloud::NStorage::NRdma::IServerHandlerPtr& handler,
    TTestEndpoint& endpoint)
{
    NProto::TPingRequest request;
    TString in(TProtoMessageSerializer::MessageByteSize(request, 0), 0);
    TProtoMessageSerializer::Serialize(
        in,
        TBlockStoreServerProtocol::EvPingRequest,
        0,
        request);
    TString out(4_KB, 0);
    int context = 0;

    auto reply = endpoint.WaitReply(&context);
    handler->HandleRequest(&context, handler->CreateCallContext(), in, out);
    reply.Wait();
    return reply.GetValue();
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TRequestHandlerTest)
{
    Y_UNIT_TEST(ShouldHandleRequestsInlineByDefaultAndForZeroWorkers)
    {
        const auto caller = std::this_thread::get_id();
        auto dispatch = [](const NProto::TRdmaTarget& config)
        {
            auto env = CreateTestEnv(std::make_shared<TTestService>(), config);
            auto reply = PingAndWait(env.GetHandler(), *env.GetEndpoint());
            env.Target->Stop();
            UNIT_ASSERT_VALUES_EQUAL(S_OK, reply.Error);
            return reply.ThreadId;
        };

        NProto::TRdmaTarget config;
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            TBlockstoreServerRdmaTargetConfig(config).WorkerThreads);
        UNIT_ASSERT(dispatch(config) == caller);

        config.SetWorkerThreads(0);
        UNIT_ASSERT(dispatch(config) == caller);

        config.SetWorkerThreads(2);
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            TBlockstoreServerRdmaTargetConfig(config).WorkerThreads);
        UNIT_ASSERT(dispatch(config) != caller);
    }

    Y_UNIT_TEST(ShouldScopeRdmaMemoryTagToInlineRequest)
    {
        const auto callerTag = NProfiling::MakeTag("TEST_CALLER");
        NProfiling::TMemoryTagScope callerScope(callerTag);
        if (NProfiling::SetThreadAllocTag(callerTag) != callerTag) {
            // The allocator does not support memory tags.
            return;
        }

        const auto rdmaTag = NProfiling::MakeTag("STORAGE_RDMA");
        ui32 observedTag = 0;
        auto service = std::make_shared<TTestService>();
        service->ReadBlocksLocalHandler =
            [&](std::shared_ptr<NProto::TReadBlocksLocalRequest>)
        {
            observedTag = NProfiling::SetThreadAllocTag(rdmaTag);
            return NThreading::MakeFuture(NProto::TReadBlocksLocalResponse{});
        };

        TString out(4_KB + TestBlockSize, 0);
        const auto reply =
            RunInlineRequest(service, SerializeReadBlocksRequest(1), out);
        UNIT_ASSERT_VALUES_EQUAL(S_OK, reply.Error);
        UNIT_ASSERT_VALUES_EQUAL(rdmaTag, observedTag);
        UNIT_ASSERT_VALUES_EQUAL(
            callerTag,
            NProfiling::SetThreadAllocTag(callerTag));
    }

    Y_UNIT_TEST(ShouldHandleReadyReadInline)
    {
        auto service = std::make_shared<TTestService>();
        service->ReadBlocksLocalHandler =
            [](std::shared_ptr<NProto::TReadBlocksLocalRequest> request)
        {
            auto guard = request->Sglist.Acquire();
            UNIT_ASSERT(guard);
            for (const auto& block: guard.Get()) {
                memset(const_cast<char*>(block.Data()), 'r', block.Size());
            }
            return NThreading::MakeFuture(NProto::TReadBlocksLocalResponse{});
        };

        TString out(4_KB + TestBlockSize, 0);
        const auto reply =
            RunInlineRequest(service, SerializeReadBlocksRequest(1), out);
        UNIT_ASSERT_VALUES_EQUAL(S_OK, reply.Error);
        auto [result, error] = TBlockStoreServerProtocol::Serializer()->Parse(
            TStringBuf(out).Head(reply.ResponseBytes));
        UNIT_ASSERT_C(!HasError(error), FormatError(error));
        UNIT_ASSERT_VALUES_EQUAL(TString(TestBlockSize, 'r'), result.Data);
    }

    Y_UNIT_TEST(ShouldHandleReadyWriteInline)
    {
        auto service = std::make_shared<TTestService>();
        TGuardedSgList captured;
        service->WriteBlocksLocalHandler =
            [&](std::shared_ptr<NProto::TWriteBlocksLocalRequest> request)
        {
            captured = request->Sglist;
            return NThreading::MakeFuture(NProto::TWriteBlocksLocalResponse{});
        };

        const auto in = SerializeWriteBlocksRequest(TString(TestBlockSize, 'w'));
        TString out(4_KB, 0);
        const auto reply = RunInlineRequest(service, in, out);
        UNIT_ASSERT_VALUES_EQUAL(S_OK, reply.Error);
        UNIT_ASSERT(reply.ResponseBytes > 0);
        UNIT_ASSERT(!captured.Acquire());
    }

    Y_UNIT_TEST(ShouldSendErrorInlineForShortReadBuffer)
    {
        TString out(TestBlockSize, 0);
        const auto reply = RunInlineRequest(
            std::make_shared<TTestService>(),
            SerializeReadBlocksRequest(2),
            out);
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, reply.Error);
        UNIT_ASSERT_VALUES_EQUAL(0, reply.ResponseBytes);
    }

    Y_UNIT_TEST(ShouldCloseGuardedSgListOnReadBlocksComplete)
    {
        auto service = std::make_shared<TTestService>();

        TGuardedSgList capturedSgList;
        bool handlerCalled = false;

        service->ReadBlocksLocalHandler =
            [&](std::shared_ptr<NProto::TReadBlocksLocalRequest> request)
        {
            capturedSgList = request->Sglist;
            handlerCalled = true;
            return NThreading::MakeFuture(NProto::TReadBlocksLocalResponse{});
        };

        auto env = CreateTestEnv(service);
        auto handler = env.GetHandler();
        auto endpoint = env.GetEndpoint();

        // Serialize a ReadBlocks request (no data)
        NProto::TReadBlocksRequest request;
        request.SetBlockSize(4096);
        request.SetBlocksCount(1);

        const size_t inSize =
            NCloud::NStorage::NRdma::TProtoMessageSerializer::MessageByteSize(
                request,
                0);
        TString inBuf(inSize, 0);
        NCloud::NStorage::NRdma::TProtoMessageSerializer::Serialize(
            inBuf,
            TBlockStoreServerProtocol::EvReadBlocksRequest,
            0,
            request);

        // Output buffer: header + proto + 1 block of data
        TString outBuf(8_KB, 0);

        auto doneFuture = endpoint->WaitDone();
        handler->HandleRequest(
            nullptr,
            handler->CreateCallContext(),
            inBuf,
            outBuf);

        doneFuture.Wait();

        UNIT_ASSERT_C(handlerCalled, "ReadBlocksLocal handler was not called");

        // guardedSgList.Close() must have been called before SendResponse,
        // so Acquire() on any copy of it must return a false guard.
        auto guard = capturedSgList.Acquire();
        UNIT_ASSERT_C(
            !guard,
            "guardedSgList was not closed after ReadBlocks completed");

        env.Target->Stop();
    }

    Y_UNIT_TEST(ShouldCloseGuardedSgListOnWriteBlocksComplete)
    {
        auto service = std::make_shared<TTestService>();

        TGuardedSgList capturedSgList;
        bool handlerCalled = false;

        service->WriteBlocksLocalHandler =
            [&](std::shared_ptr<NProto::TWriteBlocksLocalRequest> request)
        {
            capturedSgList = request->Sglist;
            handlerCalled = true;
            return NThreading::MakeFuture(NProto::TWriteBlocksLocalResponse{});
        };

        auto env = CreateTestEnv(service);
        auto handler = env.GetHandler();
        auto endpoint = env.GetEndpoint();

        // Serialize a WriteBlocks request with 1 block of data
        NProto::TWriteBlocksRequest request;
        request.SetBlockSize(4096);

        const TString blockData(4096, 'X');
        const TBlockDataRef dataRef{blockData.data(), blockData.size()};
        const TBlockDataRefSpan dataSpan{&dataRef, 1};

        const size_t inSize =
            NCloud::NStorage::NRdma::TProtoMessageSerializer::MessageByteSize(
                request,
                blockData.size());
        TString inBuf(inSize, 0);
        NCloud::NStorage::NRdma::TProtoMessageSerializer::SerializeWithData(
            inBuf,
            TBlockStoreServerProtocol::EvWriteBlocksRequest,
            0,
            request,
            dataSpan);

        // Output buffer: header + proto (no data in response)
        TString outBuf(4_KB, 0);

        auto doneFuture = endpoint->WaitDone();
        handler->HandleRequest(
            nullptr,
            handler->CreateCallContext(),
            inBuf,
            outBuf);

        doneFuture.Wait();

        UNIT_ASSERT_C(handlerCalled, "WriteBlocksLocal handler was not called");

        // guardedSgList.Close() must have been called before SendResponse,
        // so Acquire() on any copy of it must return a false guard.
        auto guard = capturedSgList.Acquire();
        UNIT_ASSERT_C(
            !guard,
            "guardedSgList was not closed after WriteBlocks completed");

        env.Target->Stop();
    }

    Y_UNIT_TEST(ShouldForceRemoteBindingForMountVolume)
    {
        auto service = std::make_shared<TTestService>();

        bool handlerCalled = false;
        service->MountVolumeHandler =
            [&](std::shared_ptr<NProto::TMountVolumeRequest> request)
        {
            handlerCalled = true;
            UNIT_ASSERT(request->GetForceRemoteBinding());
            UNIT_ASSERT(
                request->GetVolumeMountMode() ==
                NProto::VOLUME_MOUNT_LOCAL);
            return NThreading::MakeFuture(NProto::TMountVolumeResponse{});
        };

        auto env = CreateTestEnv(service);
        auto handler = env.GetHandler();
        auto endpoint = env.GetEndpoint();

        NProto::TMountVolumeRequest request;
        request.SetVolumeMountMode(NProto::VOLUME_MOUNT_LOCAL);

        const size_t inSize =
            NCloud::NStorage::NRdma::TProtoMessageSerializer::MessageByteSize(
                request,
                0);
        TString inBuf(inSize, 0);
        NCloud::NStorage::NRdma::TProtoMessageSerializer::Serialize(
            inBuf,
            TBlockStoreServerProtocol::EvMountVolumeRequest,
            0,
            request);

        TString outBuf(4_KB, 0);

        auto doneFuture = endpoint->WaitDone();
        handler->HandleRequest(
            nullptr,
            handler->CreateCallContext(),
            inBuf,
            outBuf);

        doneFuture.Wait();

        UNIT_ASSERT_C(handlerCalled, "MountVolume handler was not called");

        env.Target->Stop();
    }

    Y_UNIT_TEST(ShouldReadBlocksStraightIntoResponseBuffer)
    {
        constexpr ui32 BlocksCount = 2;
        constexpr size_t DataBytes = BlocksCount * TestBlockSize;

        TSgList readInto;
        auto service = std::make_shared<TTestService>();
        service->ReadBlocksLocalHandler =
            [&](std::shared_ptr<NProto::TReadBlocksLocalRequest> request)
        {
            if (auto guard = request->Sglist.Acquire()) {
                readInto = guard.Get();
                for (const auto& block: readInto) {
                    memset(const_cast<char*>(block.Data()), 'r', block.Size());
                }
            }
            return NThreading::MakeFuture(NProto::TReadBlocksLocalResponse{});
        };

        auto env = CreateTestEnv(service);
        auto handler = env.GetHandler();
        auto endpoint = env.GetEndpoint();

        const TString inBuf = SerializeReadBlocksRequest(BlocksCount);
        // as the client allocates it: room for the proto, then the data
        TString outBuf(4_KB + DataBytes, 0);
        const char* dataBegin = outBuf.data() + outBuf.size() - DataBytes;

        auto reply = endpoint->WaitReply();
        handler->HandleRequest(
            nullptr,
            handler->CreateCallContext(),
            inBuf,
            outBuf);
        reply.Wait();

        UNIT_ASSERT_VALUES_EQUAL(BlocksCount, readInto.size());
        UNIT_ASSERT_EQUAL(dataBegin, readInto.front().Data());

        auto [result, error] = TBlockStoreServerProtocol::Serializer()->Parse(
            TStringBuf(outBuf).Head(reply.GetValue().ResponseBytes));
        UNIT_ASSERT_C(!HasError(error), FormatError(error));
        UNIT_ASSERT_VALUES_EQUAL(TString(DataBytes, 'r'), result.Data);

        env.Target->Stop();
    }

    Y_UNIT_TEST(ShouldRejectReadBlocksIfResponseBufferCannotHoldData)
    {
        bool handlerCalled = false;
        auto service = std::make_shared<TTestService>();
        service->ReadBlocksLocalHandler =
            [&](std::shared_ptr<NProto::TReadBlocksLocalRequest> request)
        {
            Y_UNUSED(request);
            handlerCalled = true;
            return NThreading::MakeFuture(NProto::TReadBlocksLocalResponse{});
        };

        auto env = CreateTestEnv(service);
        auto handler = env.GetHandler();
        auto endpoint = env.GetEndpoint();

        const TString inBuf = SerializeReadBlocksRequest(2);
        TString outBuf(TestBlockSize, 0);

        auto reply = endpoint->WaitReply();
        handler->HandleRequest(
            nullptr,
            handler->CreateCallContext(),
            inBuf,
            outBuf);
        reply.Wait();

        UNIT_ASSERT(!handlerCalled);
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, reply.GetValue().Error);

        env.Target->Stop();
    }

    Y_UNIT_TEST(ShouldRespondToReadBlocksFromCompletingThread)
    {
        auto serviceCalled = NThreading::NewPromise<void>();
        auto response =
            NThreading::NewPromise<NProto::TReadBlocksLocalResponse>();
        auto service = std::make_shared<TTestService>();
        service->ReadBlocksLocalHandler =
            [&](std::shared_ptr<NProto::TReadBlocksLocalRequest> request)
        {
            Y_UNUSED(request);
            serviceCalled.SetValue();
            return response.GetFuture();
        };

        // PingAndWait is a barrier only with a single worker.
        auto env = CreateTestEnv(service, 1);
        auto handler = env.GetHandler();
        auto endpoint = env.GetEndpoint();

        const TString inBuf = SerializeReadBlocksRequest(1);
        TString outBuf(4_KB + TestBlockSize, 0);

        auto reply = endpoint->WaitReply();
        handler->HandleRequest(
            nullptr,
            handler->CreateCallContext(),
            inBuf,
            outBuf);
        serviceCalled.GetFuture().Wait();
        PingAndWait(handler, *endpoint);

        response.SetValue({});

        UNIT_ASSERT(reply.HasValue());
        const auto& result = reply.GetValue();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, result.Error);
        UNIT_ASSERT(result.ResponseBytes > 0);
        UNIT_ASSERT(std::this_thread::get_id() == result.ThreadId);

        env.Target->Stop();
    }

    Y_UNIT_TEST(ShouldRespondToWriteBlocksFromCompletingThread)
    {
        auto serviceCalled = NThreading::NewPromise<void>();
        auto response =
            NThreading::NewPromise<NProto::TWriteBlocksLocalResponse>();
        auto service = std::make_shared<TTestService>();
        service->WriteBlocksLocalHandler =
            [&](std::shared_ptr<NProto::TWriteBlocksLocalRequest> request)
        {
            Y_UNUSED(request);
            serviceCalled.SetValue();
            return response.GetFuture();
        };

        // PingAndWait is a barrier only with a single worker.
        auto env = CreateTestEnv(service, 1);
        auto handler = env.GetHandler();
        auto endpoint = env.GetEndpoint();

        const TString inBuf =
            SerializeWriteBlocksRequest(TString(TestBlockSize, 'w'));
        TString outBuf(4_KB, 0);

        auto reply = endpoint->WaitReply();
        handler->HandleRequest(
            nullptr,
            handler->CreateCallContext(),
            inBuf,
            outBuf);
        serviceCalled.GetFuture().Wait();
        PingAndWait(handler, *endpoint);

        response.SetValue({});

        UNIT_ASSERT(reply.HasValue());
        const auto& result = reply.GetValue();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, result.Error);
        UNIT_ASSERT(result.ResponseBytes > 0);
        UNIT_ASSERT(std::this_thread::get_id() == result.ThreadId);

        env.Target->Stop();
    }

    Y_UNIT_TEST(ShouldNotSendDataWithReadBlocksError)
    {
        auto service = std::make_shared<TTestService>();
        service->ReadBlocksLocalHandler =
            [](std::shared_ptr<NProto::TReadBlocksLocalRequest> request)
        {
            if (auto guard = request->Sglist.Acquire()) {
                for (const auto& block: guard.Get()) {
                    memset(const_cast<char*>(block.Data()), 'r', block.Size());
                }
            }
            NProto::TReadBlocksLocalResponse response;
            *response.MutableError() = MakeError(E_IO, "read failed");
            return NThreading::MakeFuture(std::move(response));
        };

        auto env = CreateTestEnv(service);
        auto handler = env.GetHandler();
        auto endpoint = env.GetEndpoint();

        const TString inBuf = SerializeReadBlocksRequest(1);
        TString outBuf(4_KB + TestBlockSize, 0);

        auto reply = endpoint->WaitReply();
        handler->HandleRequest(
            nullptr,
            handler->CreateCallContext(),
            inBuf,
            outBuf);
        reply.Wait();

        auto [result, error] = TBlockStoreServerProtocol::Serializer()->Parse(
            TStringBuf(outBuf).Head(reply.GetValue().ResponseBytes));
        UNIT_ASSERT_C(!HasError(error), FormatError(error));
        const auto& response =
            static_cast<const NProto::TReadBlocksResponse&>(*result.Proto);
        UNIT_ASSERT_VALUES_EQUAL(E_IO, response.GetError().GetCode());
        UNIT_ASSERT(result.Data.empty());

        env.Target->Stop();
    }

    Y_UNIT_TEST(ShouldRejectReadBlocksIfResponseBufferCannotHoldProto)
    {
        auto service = std::make_shared<TTestService>();
        service->ReadBlocksLocalHandler =
            [](std::shared_ptr<NProto::TReadBlocksLocalRequest> request)
        {
            Y_UNUSED(request);
            return NThreading::MakeFuture(NProto::TReadBlocksLocalResponse{});
        };

        auto env = CreateTestEnv(service);
        auto handler = env.GetHandler();
        auto endpoint = env.GetEndpoint();

        const TString inBuf = SerializeReadBlocksRequest(1);
        TString outBuf(TestBlockSize + 1, 0);

        auto reply = endpoint->WaitReply();
        handler->HandleRequest(
            nullptr,
            handler->CreateCallContext(),
            inBuf,
            outBuf);
        reply.Wait();

        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, reply.GetValue().Error);

        env.Target->Stop();
    }
}

}   // namespace NCloud::NBlockStore::NStorage
