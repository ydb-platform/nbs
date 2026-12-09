#include "client.h"

#include "test_verbs.h"
#include "utils.h"

#include <cloud/storage/core/libs/common/context.h>
#include <cloud/storage/core/libs/common/page_size.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>
#include <cloud/storage/core/libs/diagnostics/monitoring.h>
#include <cloud/storage/core/libs/rdma/iface/protobuf.h>
#include <cloud/storage/core/libs/rdma/iface/protocol.h>
#include <cloud/storage/core/libs/rdma/iface/server.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/testing/gtest/gtest.h>

#include <util/generic/algorithm.h>
#include <util/generic/maybe.h>
#include <util/generic/scope.h>
#include <util/stream/printf.h>
#include <util/system/align.h>
#include <util/system/mutex.h>
#include <util/system/spinlock.h>

#include <thread>

namespace NCloud::NStorage::NRdma {

using namespace std::chrono_literals;

////////////////////////////////////////////////////////////////////////////////

NMonitoring::TDynamicCountersPtr GetClientCounters(
    const IMonitoringServicePtr& monitoring)
{
    return monitoring->GetCounters()
        ->GetSubgroup("counters", "rdma")
        ->GetSubgroup("component", "client");
}

IClientPtr CreateTestClient(
    NVerbs::IVerbsPtr verbs,
    const ILoggingServicePtr& logging,
    const IMonitoringServicePtr& monitoring,
    TClientConfigPtr config)
{
    return CreateClient(
        std::move(verbs),
        TObservabilityProvider(
            logging,
            monitoring,
            "RDMA_TEST",
            "rdma",
            "client"),
        std::move(config));
}

////////////////////////////////////////////////////////////////////////////////

struct TRequestContext: public NRdma::TNullContext
{
    std::function<void(
        TStringBuf requestBuffer,
        TStringBuf responseBuffer,
        ui32 status,
        size_t responseBytes)> Handler;
};

struct TClientHandler
    : IClientRequestHandler
{
    void HandleResponse(
        TClientRequestPtr req,
        ui32 status,
        size_t responseBytes) override
    {
        auto* rc = static_cast<TRequestContext*>(req->Context.get());

        if (rc->Handler) {
            rc->Handler(
                req->RequestBuffer,
                req->ResponseBuffer,
                status,
                responseBytes);
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TTestEndpointHandler: public IClientConnectionHandler
{
    TMutex Lock;
    TVector<TString> Events;

    void Add(TString event)
    {
        with_lock (Lock) {
            Events.push_back(std::move(event));
        }
    }

    TVector<TString> GetEvents()
    {
        with_lock (Lock) {
            return Events;
        }
    }

    void HandleConnected() override
    {
        Add("connected");
    }

    void HandleDisconnected() override
    {
        Add("disconnected");
    }

    void HandleUnavailable() override
    {
        Add("unavailable");
    }
};

TString MakeAcceptMessage(TStringBuf options)
{
    TAcceptMessage message{};
    InitMessageHeader(&message);

    TString result(reinterpret_cast<const char*>(&message), sizeof(message));
    result += options;
    return result;
}

////////////////////////////////////////////////////////////////////////////////

// TODO: use custom timer

TEST(TRdmaClientTest, ShouldStartEndpoint)
{
    auto verbs = NVerbs::CreateTestVerbs(MakeIntrusive<NVerbs::TTestContext>());
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);

    client->Start();
    Y_DEFER {
        client->Stop();
    };

    client->StartEndpoint("::", 10020);
}

TEST(TRdmaClientTest, ShouldStartEndpointWithToS)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();
    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();
    clientConfig->IpTypeOfService = 42;
    ASSERT_NE(42, testContext->ToS);

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);

    client->Start();
    Y_DEFER {
        client->Stop();
    };

    client->StartEndpoint("::", 10020);
    ASSERT_EQ(42, testContext->ToS);
}

TEST(TRdmaClientTest, ShouldDeriveQueueSizesFromQueueSizeAtValidate)
{
    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});
    auto log = logging->CreateLog("TEST");

    TClientConfig clientConfig;
    clientConfig.QueueSize = 256;
    clientConfig.Validate(log);
    EXPECT_EQ(256u, clientConfig.SendQueueSize);
    EXPECT_EQ(256u, clientConfig.RecvQueueSize);

    TServerConfig serverConfig;
    serverConfig.QueueSize = 512;
    serverConfig.Validate(log);
    EXPECT_EQ(512u, serverConfig.SendQueueSize);
    EXPECT_EQ(512u, serverConfig.RecvQueueSize);
}

TEST(TRdmaClientTest, ShouldAlignEagerLimitAtValidate)
{
    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});
    auto log = logging->CreateLog("TEST");

    const ui32 pageSize = GetPlatformPageSize();

    // the client limit is only a negotiation cap, no rounding
    TClientConfig clientConfig;
    clientConfig.MaxEagerRequestBytes = 7 * pageSize + 1;
    clientConfig.Validate(log);
    EXPECT_EQ(7 * pageSize + 1, clientConfig.MaxEagerRequestBytes);

    clientConfig.MaxBufferSize = 3 * pageSize + 1;
    clientConfig.MaxEagerRequestBytes = 4 * pageSize;
    clientConfig.Validate(log);
    EXPECT_EQ(3 * pageSize + 1, clientConfig.MaxEagerRequestBytes);

    TServerConfig serverConfig;
    serverConfig.MaxEagerRequestBytes = 7 * pageSize + 1;
    serverConfig.Validate(log);
    EXPECT_EQ(8 * pageSize, serverConfig.MaxEagerRequestBytes);

    // eager buffers come from the cached chunks
    serverConfig.BufferPool.MaxChunkAlloc = 4 * pageSize + 1;
    serverConfig.MaxEagerRequestBytes = 8 * pageSize;
    serverConfig.Validate(log);
    EXPECT_EQ(4 * pageSize, serverConfig.MaxEagerRequestBytes);

    clientConfig.MaxBufferSize = 12_KB + 1;
    clientConfig.MaxEagerResponseBytes = 8_KB;
    clientConfig.Validate(log);
    EXPECT_EQ(8_KB, clientConfig.MaxEagerResponseBytes);

    clientConfig.MaxEagerResponseBytes = 16_KB;
    clientConfig.Validate(log);
    EXPECT_EQ(12_KB + 1, clientConfig.MaxEagerResponseBytes);

    serverConfig.MaxBufferSize = 12_KB + 1;
    serverConfig.MaxEagerResponseBytes = 16_KB;
    serverConfig.Validate(log);
    EXPECT_EQ(12_KB + 1, serverConfig.MaxEagerResponseBytes);

    clientConfig = {};
    clientConfig.MaxEagerResponseBytes = RDMA_MAX_EAGER_RESPONSE_BYTES;
    clientConfig.Validate(log);
    EXPECT_EQ(RDMA_MAX_EAGER_RESPONSE_BYTES, clientConfig.MaxEagerResponseBytes);

    clientConfig.MaxEagerResponseBytes = RDMA_MAX_EAGER_RESPONSE_BYTES + 1;
    clientConfig.Validate(log);
    EXPECT_EQ(RDMA_MAX_EAGER_RESPONSE_BYTES, clientConfig.MaxEagerResponseBytes);

    serverConfig = {};
    serverConfig.MaxEagerResponseBytes = RDMA_MAX_EAGER_RESPONSE_BYTES + 1;
    serverConfig.Validate(log);
    EXPECT_EQ(RDMA_MAX_EAGER_RESPONSE_BYTES, serverConfig.MaxEagerResponseBytes);
}

TEST(TRdmaClientTest, ShouldUseConfiguredResolveTimeoutAndQpParamsOnConnect)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();
    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();

    auto clientConfig = std::make_shared<TClientConfig>();
    clientConfig->ResolveTimeout = 123ms;
    clientConfig->QpRetryCount = 3;
    clientConfig->QpRnrRetryCount = 5;
    clientConfig->QpTimeout = 7;
    clientConfig->QpMinRnrTimer = 9;

    std::atomic<bool> resolveAddressCalled = false;
    std::atomic<bool> resolveRouteCalled = false;
    std::atomic<ui64> resolveAddressTimeoutUs = 0;
    std::atomic<ui64> resolveRouteTimeoutUs = 0;

    std::atomic<bool> connectCalled = false;
    std::atomic<int> connectRetryCount = -1;
    std::atomic<int> connectRnrRetryCount = -1;

    std::atomic<bool> modifyCalled = false;
    std::atomic<bool> ackTimeoutCalled = false;

    testContext->HandleResolveAddress =
        [&](rdma_cm_id* id, sockaddr* srcAddr, sockaddr* dstAddr, TDuration t)
    {
        Y_UNUSED(id);
        Y_UNUSED(srcAddr);
        Y_UNUSED(dstAddr);

        resolveAddressTimeoutUs.store(t.MicroSeconds());
        resolveAddressCalled.store(true);
    };

    testContext->HandleResolveRoute = [&](rdma_cm_id* id, TDuration t)
    {
        Y_UNUSED(id);

        resolveRouteTimeoutUs.store(t.MicroSeconds());
        resolveRouteCalled.store(true);
    };

    testContext->ModifyQP = [&](ibv_qp* qp, ibv_qp_attr* attr, int mask)
    {
        Y_UNUSED(qp);

        EXPECT_EQ(IBV_QP_MIN_RNR_TIMER, mask);
        EXPECT_EQ(clientConfig->QpMinRnrTimer, attr->min_rnr_timer);

        modifyCalled.store(true);
    };

    testContext->SetAckTimeout = [&](rdma_cm_id* id, ui8 timeout)
    {
        Y_UNUSED(id);

        EXPECT_EQ(clientConfig->QpTimeout, timeout);
        EXPECT_FALSE(connectCalled.load());

        ackTimeoutCalled.store(true);
    };

    testContext->HandleConnect = [&](rdma_cm_id* id, rdma_conn_param* param)
    {
        connectRetryCount.store(param->retry_count);
        connectRnrRetryCount.store(param->rnr_retry_count);
        connectCalled.store(true);

        TAcceptMessage acceptMsg{};
        InitMessageHeader(&acceptMsg);

        NVerbs::EnqueueAcceptEvent(
            testContext,
            id,
            &acceptMsg,
            sizeof(acceptMsg));
    };

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);

    client->Start();
    Y_DEFER {
        client->Stop();
    };

    auto ep = client->StartEndpoint("::", 10020).ExtractValueSync();
    ASSERT_TRUE(ep);

    ASSERT_TRUE(resolveAddressCalled.load());
    ASSERT_TRUE(resolveRouteCalled.load());
    ASSERT_EQ(
        clientConfig->ResolveTimeout.MicroSeconds(),
        resolveAddressTimeoutUs.load());
    ASSERT_EQ(
        clientConfig->ResolveTimeout.MicroSeconds(),
        resolveRouteTimeoutUs.load());

    ASSERT_TRUE(connectCalled.load());
    ASSERT_EQ(clientConfig->QpRetryCount, connectRetryCount.load());
    ASSERT_EQ(clientConfig->QpRnrRetryCount, connectRnrRetryCount.load());

    ASSERT_TRUE(modifyCalled.load());
    ASSERT_TRUE(ackTimeoutCalled.load());
}

TEST(TRdmaClientTest, ShouldDetachFromPoller)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();
    testContext->AllowConnect = true;

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);

    client->Start();
    Y_DEFER {
        client->Stop();
    };

    auto shared = client->StartEndpoint("::", 10020).ExtractValueSync();
    ASSERT_EQ(2u, shared.use_count());

    shared->Stop().Wait();
    while (shared.use_count() > 1) {
        SpinLockPause();
    }
}

TEST(TRdmaClientTest, ShouldNotTriggerCompletionAfterFlushTimeout)
{
    auto context = MakeIntrusive<NVerbs::TTestContext>();
    context->AllowConnect = true;

    auto verbs = NVerbs::CreateTestVerbs(context);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();
    clientConfig->WaitMode = EWaitMode::Poll;
    clientConfig->MaxReconnectDelay = 5s;

    // even though it can technically be less than POLL_TIMEOUT, actual
    // reaction time is still bound by it, because DisconnectFlushed runs
    // only after Wait times out
    clientConfig->FlushTimeout = 1s;

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);

    client->Start();
    Y_DEFER {
        client->Stop();
    };

    auto endpoint = client->StartEndpoint("::", 10020).ExtractValueSync();

    struct TClientHandler: IClientRequestHandler
    {
        void HandleResponse(
            TClientRequestPtr req,
            ui32 status,
            size_t responseBytes) override
        {
            Y_UNUSED(req);
            Y_UNUSED(status);
            Y_UNUSED(responseBytes);
        }
    };

    std::vector<std::unique_ptr<ibv_send_wr>> sends;
    context->PostSend = [&](auto* qp, auto* wr)
    {
        Y_UNUSED(qp);
        // hold send to complete it later
        with_lock (context->CompletionLock) {
            sends.push_back(std::make_unique<ibv_send_wr>(*wr));
        }

        // stall completion poller long enough for flush to time out
        sleep(clientConfig->FlushTimeout.Seconds());

        with_lock (context->CompletionLock) {
            while (sends.size()) {
                context->SendEvents.push_back(sends.back().release());
                sends.pop_back();
            }
            context->CompletionHandle.Set();
        }
    };

    // stall completion poller again to let connection poller destroy
    // endpoint and trigger use-after-free
    with_lock (context->CompletionLock) {
        context->HandleCompletionEvent = [&](ibv_wc* wc)
        {
            Y_UNUSED(wc);
            sleep(1);
        };
    }

    auto request = endpoint->AllocateRequest(
        std::make_shared<TClientHandler>(),
        std::make_unique<TNullContext>(),
        1024,
        1024);

    endpoint->SendRequest(
        request.ExtractResult(),
        MakeIntrusive<TCallContextBase>(0u));

    endpoint->Stop().Wait();
}

TEST(TRdmaClientTest, ShouldReturnErrorUponStartEndpointTimeout)
{
    auto verbs = NVerbs::CreateTestVerbs(MakeIntrusive<NVerbs::TTestContext>());
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();
    clientConfig->MaxReconnectDelay = 5s;

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);

    client->Start();
    Y_DEFER {
        client->Stop();
    };

    try {
        client->StartEndpoint("::", 10020).ExtractValueSync();
        FAIL() << "expected exception";
    } catch (const TServiceError& e) {
        ASSERT_EQ(E_RDMA_UNAVAILABLE, e.GetCode()) << e.GetMessage();
    }
}

TEST(TRdmaClientTest, ShouldHandleGetAddressInfoError)
{
    auto context = MakeIntrusive<NVerbs::TTestContext>();
    auto verbs = NVerbs::CreateTestVerbs(context);
    auto monitoring = CreateMonitoringServiceStub();
    auto config = std::make_shared<TClientConfig>();
    config->MaxReconnectDelay = 5s;

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, config);

    client->Start();
    Y_DEFER {
        client->Stop();
    };

    context->GetAddressInfo =
        [&](const TString& host,
            ui32 port,
            rdma_addrinfo* hints) -> NVerbs::TAddressInfoPtr
    {
        Y_UNUSED(host);
        Y_UNUSED(port);
        Y_UNUSED(hints);
        STORAGE_THROW_SERVICE_ERROR(MAKE_SYSTEM_ERROR(EAGAIN));
    };

    try {
        client->StartEndpoint("::", 10020).ExtractValueSync();
        FAIL() << "expected exception";
    } catch (const TServiceError& e) {
        ASSERT_EQ(E_RDMA_UNAVAILABLE, e.GetCode()) << e.GetMessage();
    }
}

TEST(TRdmaClientTest, ShouldProcessRequests)
{
    // TODO(drbasic) reset to (RDMA_MAX_REQID - 1) or extract
    // TActiveRequests and make simple unit-test for requestId overflow
    constexpr size_t RequestCount = 10;

    constexpr size_t RequestBytes = 1024;
    constexpr size_t ResponseBytes = 1024;

    auto testContext = MakeIntrusive<NVerbs::TTestContext>();
    testContext->AllowConnect = true;

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();
    clientConfig->MaxReconnectDelay = 5s;
    clientConfig->MaxResponseDelay = 4s;

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);

    client->Start();
    Y_DEFER {
        client->Stop();
    };

    auto endpoint = client->StartEndpoint("::", 10020).ExtractValueSync();

    testContext->PostSend = [&](ibv_qp* qp, ibv_send_wr* wr)
    {
        PostSend<TRequestMessage>(testContext, qp, wr);
    };

    struct TResponse
    {
        bool Received = false;
        TStringBuf Buffer;
        ui32 Status = 0;
        size_t Bytes = 0;
    };

    auto makeContext = [](TManualEvent* ev, TResponse* response)
    {
        auto ctx = std::make_unique<TRequestContext>();
        ctx->Handler = [ev, response](
                           TStringBuf requestBuffer,
                           TStringBuf responseBuffer,
                           ui32 status,
                           size_t responseBytes)
        {
            Y_UNUSED(requestBuffer);

            response->Received = true;
            response->Buffer = responseBuffer;
            response->Status = status;
            response->Bytes = responseBytes;

            ev->Signal();
        };
        return ctx;
    };

    auto handleRequest = [](NVerbs::TTestContext& testContext)
    {
        while (true) {
            with_lock (testContext.CompletionLock) {
                if (testContext.RecvEvents && testContext.ReqIds) {
                    auto* re = testContext.RecvEvents.front();
                    auto* responseMsg = reinterpret_cast<TResponseMessage*>(
                        re->sg_list[0].addr);
                    Zero(*responseMsg);
                    InitMessageHeader(responseMsg);
                    responseMsg->ReqId = testContext.ReqIds.front();

                    testContext.ReqIds.pop_front();
                    testContext.RecvEvents.pop_front();
                    testContext.ProcessedRecvEvents.push_back(re);
                    testContext.CompletionHandle.Set();
                    break;
                }
            }
        }
    };

    long timedOutRequests = 0;

    for (size_t i = 0; i < RequestCount; ++i) {
        TManualEvent ev;
        TResponse response;

        auto request = endpoint->AllocateRequest(
            std::make_shared<TClientHandler>(),
            makeContext(&ev, &response),
            RequestBytes,
            ResponseBytes);
        ASSERT_FALSE(HasError(request.GetError()));

        endpoint->SendRequest(
            request.ExtractResult(),
            MakeIntrusive<TCallContextBase>(0u));

        if (i != 0 && i != RDMA_MAX_REQID - 3) {
            // complete request right away
            handleRequest(*testContext);

            ev.WaitT(clientConfig->MaxResponseDelay + 1s);
            ASSERT_TRUE(response.Received);

            // request duration is measured against the wall clock, so it
            // can time out if the process stalls for some reason
            if (response.Status != RDMA_PROTO_OK) {
                NProto::TError error =
                    ParseError(response.Buffer.Head(response.Bytes));
                ASSERT_EQ(E_TIMEOUT, error.GetCode());
                timedOutRequests++;
            }
        } else {
            // do not complete request to trigger timeout
            ev.WaitT(clientConfig->MaxResponseDelay + 1s);
            ASSERT_TRUE(response.Received);

            NProto::TError error =
                ParseError(response.Buffer.Head(response.Bytes));
            ASSERT_EQ(E_TIMEOUT, error.GetCode());
            timedOutRequests++;

            // complete request to drain the test transport
            handleRequest(*testContext);
        }

        auto counters = GetClientCounters(monitoring);
        auto aborted = counters->GetCounter("AbortedRequests");
        ASSERT_EQ(aborted->Val(), timedOutRequests);
    }
}

TEST(TRdmaClientTest, ShouldReuseChunks)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();
    testContext->AllowConnect = true;

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();
    clientConfig->BufferPool.ChunkSize = 80_MB;
    clientConfig->BufferPool.MaxChunkAlloc = 4_MB;

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);
    client->Start();
    Y_DEFER {
        client->Stop();
    };

    std::atomic<size_t> registered;
    testContext->RegisterMemoryRegion = [&](auto...)
    {
        registered++;
    };

    auto endpoint = client->StartEndpoint("::", 10020).ExtractValueSync();

    TVector<TClientRequestPtr> requests;
    int maxRequestsInOneChunk = clientConfig->BufferPool.ChunkSize /
                                clientConfig->BufferPool.MaxChunkAlloc;

    for (int i = 0; i < maxRequestsInOneChunk; i++) {
        auto [req, err] = endpoint->AllocateRequest(
            std::make_shared<TClientHandler>(),
            std::make_unique<TNullContext>(),
            4_MB,
            4_MB);
        ASSERT_FALSE(HasError(err));
        requests.push_back(std::move(req));
    }

    // 2 for recv/send buffers
    // 2 for input/output buffers
    ASSERT_EQ(registered.load(), 2u + 2u);
}

TEST(TRdmaClientTest, ShouldAdjustMaxChunkAlloc)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();
    testContext->AllowConnect = true;

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();
    clientConfig->BufferPool.ChunkSize = 4_MB;
    clientConfig->BufferPool.MaxChunkAlloc = 8_MB;

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);
    client->Start();
    Y_DEFER {
        client->Stop();
    };

    std::atomic<size_t> registered;
    testContext->RegisterMemoryRegion = [&](auto...)
    {
        registered++;
    };

    auto endpoint = client->StartEndpoint("::", 10020).ExtractValueSync();

    TVector<TClientRequestPtr> requests;
    int maxRequestsInOneChunk = clientConfig->BufferPool.ChunkSize /
                                clientConfig->BufferPool.MaxChunkAlloc;
    constexpr int chunks = 10;

    for (int i = 0; i < maxRequestsInOneChunk * chunks; i++) {
        auto [req, err] = endpoint->AllocateRequest(
            std::make_shared<TClientHandler>(),
            std::make_unique<TNullContext>(),
            4_MB,
            4_MB);
        ASSERT_FALSE(HasError(err));
        requests.push_back(std::move(req));
    }

    // 2 for recv/send buffers
    // 2 * chunks for input/output buffers
    ASSERT_EQ(registered.load(), 2u + 2u * static_cast<unsigned>(chunks));
}

TEST(TRdmaClientTest, ShouldAbortRequests)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();
    testContext->AllowConnect = true;

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);
    client->Start();
    Y_DEFER {
        client->Stop();
    };

    TManualEvent sent;
    testContext->PostSend = [&](auto* qp, auto* wr)
    {
        Y_UNUSED(qp);
        Y_UNUSED(wr);
        sent.Signal();
    };

    auto endpoint = client->StartEndpoint("::", 10020).ExtractValueSync();

    struct TClientHandler: IClientRequestHandler
    {
        TManualEvent Done;

        void HandleResponse(
            TClientRequestPtr req,
            ui32 status,
            size_t responseBytes) override
        {
            Y_UNUSED(req);
            Y_UNUSED(responseBytes);

            ASSERT_EQ(static_cast<ui32>(RDMA_PROTO_FAIL), status);

            Done.Signal();
        }
    };

    auto handler = std::make_shared<TClientHandler>();
    auto request = endpoint->AllocateRequest(
        handler,
        std::make_unique<TNullContext>(),
        4096,    // requestBytes
        4096);   // responseBytes
    ASSERT_FALSE(HasError(request.GetError()));

    endpoint->SendRequest(
        request.ExtractResult(),
        MakeIntrusive<TCallContextBase>(0u));

    ASSERT_TRUE(sent.Wait());

    Disconnect(testContext);
    ASSERT_TRUE(handler->Done.Wait());
}

TEST(TRdmaClientTest, ShouldNotTimeOutRequestsWithoutMaxResponseDelay)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();
    testContext->AllowConnect = true;

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();
    clientConfig->MaxResponseDelay = TDuration::Zero();

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);
    client->Start();
    Y_DEFER {
        client->Stop();
    };

    TManualEvent sent;
    testContext->PostSend = [&](auto* qp, auto* wr)
    {
        Y_UNUSED(qp);
        Y_UNUSED(wr);
        sent.Signal();
    };

    auto endpoint = client->StartEndpoint("::", 10020).ExtractValueSync();

    struct TClientHandler: IClientRequestHandler
    {
        TManualEvent Done;

        void HandleResponse(
            TClientRequestPtr req,
            ui32 status,
            size_t responseBytes) override
        {
            Y_UNUSED(req);
            Y_UNUSED(status);
            Y_UNUSED(responseBytes);

            Done.Signal();
        }
    };

    auto handler = std::make_shared<TClientHandler>();
    auto request = endpoint->AllocateRequest(
        handler,
        std::make_unique<TNullContext>(),
        4096,    // requestBytes
        4096);   // responseBytes
    ASSERT_FALSE(HasError(request.GetError()));

    endpoint->SendRequest(
        request.ExtractResult(),
        MakeIntrusive<TCallContextBase>(0u));

    ASSERT_TRUE(sent.Wait());
    ASSERT_FALSE(handler->Done.WaitT(3s));

    Disconnect(testContext);
    ASSERT_TRUE(handler->Done.Wait());
}

TEST(TRdmaClientTest, ShouldCancelRequests)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();
    testContext->AllowConnect = true;

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);

    client->Start();
    Y_DEFER {
        client->Stop();
    };

    auto endpoint = client->StartEndpoint("::", 10020).ExtractValueSync();

    struct TResponse
    {
        bool Received = false;
        TStringBuf Buffer;
        ui32 Status = 0;
        size_t Bytes = 0;
    };

    auto makeContext = [](TResponse& response, TManualEvent& ev)
    {
        auto ctx = std::make_unique<TRequestContext>();
        ctx->Handler = [&](TStringBuf requestBuffer,
                           TStringBuf responseBuffer,
                           ui32 status,
                           size_t responseBytes)
        {
            Y_UNUSED(requestBuffer);

            response = TResponse{true, responseBuffer, status, responseBytes};
            ev.Signal();
        };
        return ctx;
    };

    TManualEvent ev1;
    TResponse response1;

    const size_t requestBytes = 1024;
    const size_t responseBytes = 1024;

    auto request1 = endpoint->AllocateRequest(
        std::make_shared<TClientHandler>(),
        makeContext(response1, ev1),
        requestBytes,
        responseBytes);
    ASSERT_FALSE(HasError(request1.GetError()));

    auto reqId1 = endpoint->SendRequest(
        request1.ExtractResult(),
        MakeIntrusive<TCallContextBase>(0u));

    TManualEvent ev2;
    TResponse response2;

    auto request2 = endpoint->AllocateRequest(
        std::make_shared<TClientHandler>(),
        makeContext(response2, ev2),
        requestBytes,
        responseBytes);
    ASSERT_FALSE(HasError(request2.GetError()));

    auto reqId2 = endpoint->SendRequest(
        request2.ExtractResult(),
        MakeIntrusive<TCallContextBase>(0u));

    endpoint->CancelRequest(reqId2);

    ev2.Wait();
    ASSERT_TRUE(response2.Received);
    ASSERT_EQ(static_cast<ui32>(RDMA_PROTO_FAIL), response2.Status);

    NProto::TError error2 = ParseError(response2.Buffer.Head(response2.Bytes));
    ASSERT_EQ(E_CANCELLED, error2.GetCode());

    ASSERT_FALSE(response1.Received);
    endpoint->CancelRequest(reqId1);

    ev1.Wait();
    ASSERT_TRUE(response1.Received);
    ASSERT_EQ(static_cast<ui32>(RDMA_PROTO_FAIL), response1.Status);

    NProto::TError error1 = ParseError(response1.Buffer.Head(response1.Bytes));
    ASSERT_EQ(E_CANCELLED, error1.GetCode());

    auto counters = GetClientCounters(monitoring);
    auto aborted = counters->GetCounter("AbortedRequests");
    auto queued = counters->GetCounter("QueuedRequests");
    ASSERT_EQ(queued->Val(), 0);
    ASSERT_EQ(aborted->Val(), 2);
}

TEST(TRdmaClientTest, ShouldReconnect)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();
    testContext->AllowConnect = true;

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);

    client->Start();
    Y_DEFER {
        client->Stop();
    };

    with_lock (testContext->CompletionLock) {
        testContext->ModifyQP = [&](auto* qp, auto* attr, int mask)
        {
            Y_UNUSED(qp);
            Y_UNUSED(attr);
            Y_UNUSED(mask);

            // reschedule in the middle of the FlushQueues to let CQ trigger
            // the race
            std::this_thread::yield();
        };
    }

    auto endpoint = client->StartEndpoint("::", 10020).ExtractValueSync();

    testContext->PostSend = [&](ibv_qp* qp, ibv_send_wr* wr)
    {
        PostSend<TRequestMessage>(testContext, qp, wr);
    };

    Disconnect(testContext);

    // wait for receive queue to initialize 2nd time after reconnect
    ui64 recv;
    do {
        recv = AtomicGet(testContext->PostRecvCounter);
    } while (recv != 2 * clientConfig->QueueSize);

    struct TResponse
    {
        bool Received = false;
        TStringBuf Buffer;
        ui32 Status = 0;
        size_t Bytes = 0;
    };

    TManualEvent ev;
    TResponse response;

    auto makeContext = [&]()
    {
        auto ctx = std::make_unique<TRequestContext>();
        ctx->Handler = [&](TStringBuf requestBuffer,
                           TStringBuf responseBuffer,
                           ui32 status,
                           size_t responseBytes)
        {
            Y_UNUSED(requestBuffer);

            response = TResponse{true, responseBuffer, status, responseBytes};
            ev.Signal();
        };
        return ctx;
    };

    size_t requestBytes = 1024;
    size_t responseBytes = 1024;

    auto request = endpoint->AllocateRequest(
        std::make_shared<TClientHandler>(),
        makeContext(),
        requestBytes,
        responseBytes);
    ASSERT_FALSE(HasError(request.GetError()));

    endpoint->SendRequest(
        request.ExtractResult(),
        MakeIntrusive<TCallContextBase>(0u));

    while (true) {
        with_lock (testContext->CompletionLock) {
            if (testContext->RecvEvents && testContext->ReqIds) {
                auto* re = testContext->RecvEvents.front();
                auto* responseMsg =
                    reinterpret_cast<TResponseMessage*>(re->sg_list[0].addr);
                Zero(*responseMsg);
                InitMessageHeader(responseMsg);
                responseMsg->ReqId = testContext->ReqIds.front();

                testContext->ReqIds.pop_front();
                testContext->RecvEvents.pop_front();
                testContext->ProcessedRecvEvents.push_back(re);
                testContext->CompletionHandle.Set();
                break;
            }
        }
    }

    ev.Wait();
    ASSERT_TRUE(response.Received);
    ASSERT_EQ(0u, response.Status);
}

TEST(TRdmaClientTest, ShouldForceReconnect)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();
    testContext->AllowConnect = true;

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();
    clientConfig->MaxReconnectDelay = 5s;

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);

    client->Start();
    Y_DEFER {
        client->Stop();
    };

    auto endpoint = client->StartEndpoint("::", 10020).ExtractValueSync();

    // Increase reconnect timer delay up to "MaxReconnectDelay".
    for (int i = 0; i < 10; i++) {
        Disconnect(testContext);
    }

    const auto now = TInstant::Now();
    endpoint->TryForceReconnect();

    // wait for receive queue to initialize 2nd time after reconnect
    ui64 recv;
    do {
        recv = AtomicGet(testContext->PostRecvCounter);
    } while (recv != 2 * clientConfig->QueueSize);

    // Force reconnect should be less than "MaxReconnectDelay".
    const auto elapsed = now - TInstant::Now();
    ASSERT_LT(elapsed, clientConfig->MaxReconnectDelay);
}

TEST(TRdmaClientTest, ShouldHandleErrors)
{
    auto context = MakeIntrusive<NVerbs::TTestContext>();
    context->AllowConnect = true;

    auto verbs = NVerbs::CreateTestVerbs(context);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);

    client->Start();
    Y_DEFER {
        client->Stop();
    };

    auto endpoint = client->StartEndpoint("::", 10020).ExtractValueSync();

    auto counters = GetClientCounters(monitoring);
    auto active = counters->GetCounter("ActiveRecv");
    auto errors = counters->GetCounter("Errors");

    TVector<ibv_recv_wr*> recv;

    with_lock (context->CompletionLock) {
        // emulate IBV_QPS_ERR
        context->PostRecv = [](auto* qp, auto* wr)
        {
            Y_UNUSED(qp);
            Y_UNUSED(wr);
            STORAGE_THROW_SERVICE_ERROR(ENODEV) << "ibv_post_recv error";
        };
        context->ModifyQP = [&](auto* qp, auto* attr, int mask)
        {
            Y_UNUSED(qp);
            Y_UNUSED(mask);
            ASSERT_EQ(attr->qp_state, IBV_QPS_ERR);
        };
        for (size_t i = 0; i < 5; i++) {
            auto* wr = context->RecvEvents.back();
            context->RecvEvents.pop_back();
            context->ProcessedRecvEvents.push_back(wr);
            recv.push_back(wr);
        }
        context->HandleCompletionEvent = [&](ibv_wc* wc)
        {
            // good id, good opcode, error status
            if (wc->wr_id == recv[0]->wr_id) {
                wc->status = IBV_WC_RETRY_EXC_ERR;
                return;
            }
            // good id and opcode, success status, good message, but unknown
            // request
            if (wc->wr_id == recv[1]->wr_id) {
                auto* msg = reinterpret_cast<TResponseMessage*>(
                    recv[1]->sg_list[0].addr);
                InitMessageHeader(msg);
                return;
            }
            // bad id, good opcode
            if (wc->wr_id == recv[2]->wr_id) {
                wc->wr_id = Max<ui64>();
                return;
            }
            // good id, bad opcode
            if (wc->wr_id == recv[3]->wr_id) {
                wc->opcode = IBV_WC_RECV_RDMA_WITH_IMM;
                return;
            }
            // good id and opcode, success status, bad message
        };
        context->CompletionHandle.Set();
    }

    while (errors->Val() != 6 || active->Val() != 6) {
        SpinLockPause();
    }
}

TEST(TRdmaClientTest, ShouldDisconnectOnInvalidHeaderInAcceptMessage)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();
    clientConfig->MaxReconnectDelay = 5s;

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);

    client->Start();
    Y_DEFER {
        client->Stop();
    };

    std::atomic<int> connectAttempts = 0;
    testContext->HandleConnect = [&](auto* id, auto* param)
    {
        Y_UNUSED(param);
        ++connectAttempts;

        TAcceptMessage acceptMsg{};
        NVerbs::EnqueueAcceptEvent(
            testContext,
            id,
            &acceptMsg,
            sizeof(acceptMsg));
    };

    try {
        client->StartEndpoint("::", 10020).ExtractValueSync();
        FAIL() << "expected exception";
    } catch (const TServiceError& e) {
        ASSERT_EQ(E_RDMA_UNAVAILABLE, e.GetCode()) << e.GetMessage();
    }

    ASSERT_GE(connectAttempts.load(), 1);
}

void SendEagerRequestsUpToNegotiatedLimit(bool alignedDataEnabled)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();
    testContext->AllowConnect = true;

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();
    clientConfig->MaxReconnectDelay = 5s;
    clientConfig->MaxResponseDelay = 4s;
    clientConfig->MaxEagerRequestBytes = 128_KB;
    clientConfig->AlignedDataEnabled = alignedDataEnabled;

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);
    client->Start();
    Y_DEFER {
        client->Stop();
    };

    auto endpoint = client->StartEndpoint("::", 10020).ExtractValueSync();

    struct TSentRequest
    {
        int NumSge = 0;
        ui32 HeaderLen = 0;
        ui32 PayloadSgeLen = 0;
        ui64 InAddress = 0;
        ui32 InLength = 0;
    };
    TVector<TSentRequest> sentRequests;

    testContext->PostSend = [&](ibv_qp* qp, ibv_send_wr* wr) {
        if (wr->opcode == IBV_WR_SEND) {
            const auto* msg =
                reinterpret_cast<TRequestMessage*>(wr->sg_list[0].addr);
            sentRequests.push_back({
                wr->num_sge,
                wr->sg_list[0].length,
                wr->num_sge > 1 ? wr->sg_list[1].length : 0,
                msg->In.Address,
                msg->In.Length});
        }
        PostSend<TRequestMessage>(testContext, qp, wr);
    };

    auto respond = [&] {
        while (true) {
            with_lock (testContext->CompletionLock) {
                if (testContext->RecvEvents && testContext->ReqIds) {
                    auto* re = testContext->RecvEvents.front();
                    auto* responseMsg = reinterpret_cast<TResponseMessage*>(
                        re->sg_list[0].addr);
                    Zero(*responseMsg);
                    InitMessageHeader(responseMsg);
                    responseMsg->ReqId = testContext->ReqIds.front();

                    testContext->ReqIds.pop_front();
                    testContext->RecvEvents.pop_front();
                    testContext->ProcessedRecvEvents.push_back(re);
                    testContext->CompletionHandle.Set();
                    break;
                }
            }
        }
    };

    struct TCase
    {
        size_t RequestBytes;
        bool Eager;
    };
    const TCase cases[] = {
        {1024, true},
        {128_KB, true},
        {128_KB + 1, false},
        {256_KB, false},
    };

    for (const auto& testCase: cases) {
        TManualEvent ev;
        bool received = false;
        TStringBuf requestBuffer;

        auto ctx = std::make_unique<TRequestContext>();
        ctx->Handler = [&](TStringBuf request, TStringBuf, ui32, size_t) {
            requestBuffer = request;
            received = true;
            ev.Signal();
        };

        auto request = endpoint->AllocateRequest(
            std::make_shared<TClientHandler>(),
            std::move(ctx),
            testCase.RequestBytes,
            1024);
        ASSERT_FALSE(HasError(request.GetError()));

        // data at the end of the buffer takes the whole buffer
        const size_t requestBytes =
            alignedDataEnabled
                ? AlignUp<size_t>(testCase.RequestBytes, GetPlatformPageSize())
                : testCase.RequestBytes;
        ASSERT_EQ(requestBytes, request.GetResult()->RequestBuffer.size());

        endpoint->SendRequest(
            request.ExtractResult(),
            MakeIntrusive<TCallContextBase>(0u));

        respond();
        ev.WaitT(clientConfig->MaxResponseDelay + 1s);
        ASSERT_TRUE(received);

        const auto& sent = sentRequests.back();
        if (testCase.Eager) {
            ASSERT_EQ(2, sent.NumSge);
            ASSERT_EQ(sizeof(TRequestMessage), sent.HeaderLen);
            ASSERT_EQ(0u, sent.InAddress);
            ASSERT_EQ(requestBytes, sent.InLength);
            ASSERT_EQ(requestBytes, sent.PayloadSgeLen);
            // the request buffer went back to the pool with the SEND
            ASSERT_TRUE(requestBuffer.empty());
        } else {
            ASSERT_EQ(1, sent.NumSge);
            ASSERT_NE(0u, sent.InAddress);
            ASSERT_EQ(requestBytes, sent.InLength);
            ASSERT_EQ(requestBytes, requestBuffer.size());
        }
    }

    ASSERT_EQ(std::size(cases), sentRequests.size());
}

TEST(TRdmaClientTest, ShouldSendEagerRequestsUpToNegotiatedLimit)
{
    SendEagerRequestsUpToNegotiatedLimit(false);
}

TEST(TRdmaClientTest, ShouldSendWholeBufferOfEagerRequestWithAlignedData)
{
    SendEagerRequestsUpToNegotiatedLimit(true);
}

TEST(TRdmaClientTest, ShouldNotSendEagerRequestsAboveServerLimit)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();
    clientConfig->MaxReconnectDelay = 5s;
    clientConfig->MaxResponseDelay = 4s;
    clientConfig->MaxEagerRequestBytes = 512_KB;

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);
    client->Start();
    Y_DEFER {
        client->Stop();
    };

    testContext->HandleConnect = [&](auto* id, auto* param)
    {
        Y_UNUSED(param);

        TAcceptMessage acceptMsg{};
        InitMessageHeader(&acceptMsg);
        acceptMsg.MaxEagerRequestBytes = 128_KB;
        NVerbs::EnqueueAcceptEvent(
            testContext,
            id,
            &acceptMsg,
            sizeof(acceptMsg));
    };

    auto endpoint = client->StartEndpoint("::", 10020).ExtractValueSync();

    std::atomic<int> sentSges = 0;
    testContext->PostSend = [&](ibv_qp* qp, ibv_send_wr* wr) {
        if (wr->opcode == IBV_WR_SEND) {
            sentSges = wr->num_sge;
        }
        PostSend<TRequestMessage>(testContext, qp, wr);
    };

    auto respond = [&] {
        while (true) {
            with_lock (testContext->CompletionLock) {
                if (testContext->RecvEvents && testContext->ReqIds) {
                    auto* re = testContext->RecvEvents.front();
                    auto* responseMsg = reinterpret_cast<TResponseMessage*>(
                        re->sg_list[0].addr);
                    Zero(*responseMsg);
                    InitMessageHeader(responseMsg);
                    responseMsg->ReqId = testContext->ReqIds.front();

                    testContext->ReqIds.pop_front();
                    testContext->RecvEvents.pop_front();
                    testContext->ProcessedRecvEvents.push_back(re);
                    testContext->CompletionHandle.Set();
                    break;
                }
            }
        }
    };

    struct TCase
    {
        size_t RequestBytes;
        int NumSge;
    };
    const TCase cases[] = {
        {64_KB, 2},
        {128_KB, 2},
        {256_KB, 1},
    };

    for (const auto& testCase: cases) {
        TManualEvent ev;
        bool received = false;

        auto ctx = std::make_unique<TRequestContext>();
        ctx->Handler = [&](TStringBuf, TStringBuf, ui32, size_t) {
            received = true;
            ev.Signal();
        };

        auto request = endpoint->AllocateRequest(
            std::make_shared<TClientHandler>(),
            std::move(ctx),
            testCase.RequestBytes,
            1024);
        ASSERT_FALSE(HasError(request.GetError()));

        endpoint->SendRequest(
            request.ExtractResult(),
            MakeIntrusive<TCallContextBase>(0u));

        respond();
        ev.WaitT(clientConfig->MaxResponseDelay + 1s);
        ASSERT_TRUE(received);
        ASSERT_EQ(testCase.NumSge, sentSges.load());
    }
}

TEST(TRdmaClientTest, ShouldHoldEagerBufferUntilSendCompletes)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();
    testContext->AllowConnect = true;

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();
    clientConfig->MaxReconnectDelay = 5s;
    clientConfig->MaxResponseDelay = 2s;
    clientConfig->MaxEagerRequestBytes = 64_KB;
    // one buffer per chunk, so chunk reuse is visible in registrations
    clientConfig->BufferPool.ChunkSize = 64_KB;
    clientConfig->BufferPool.MaxChunkAlloc = 64_KB;

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);
    client->Start();
    Y_DEFER {
        client->Stop();
    };

    std::atomic<size_t> registered = 0;
    testContext->RegisterMemoryRegion = [&](auto...)
    {
        registered++;
    };

    // SENDs are not completed until the test releases them
    TVector<ibv_send_wr*> heldSends;
    testContext->PostSend = [&](ibv_qp* qp, ibv_send_wr* wr)
    {
        Y_UNUSED(qp);
        with_lock (testContext->CompletionLock) {
            heldSends.push_back(new ibv_send_wr(*wr));
        }
    };

    auto endpoint = client->StartEndpoint("::", 10020).ExtractValueSync();
    // request and response message rings
    ASSERT_EQ(2u, registered.load());

    struct TResponse: IClientRequestHandler
    {
        ui32 Status = 0;
        TManualEvent Received;

        void HandleResponse(
            TClientRequestPtr req,
            ui32 status,
            size_t responseBytes) override
        {
            Y_UNUSED(responseBytes);

            req.reset();
            Status = status;
            Received.Signal();
        }
    };

    auto allocate = [&](IClientRequestHandlerPtr handler)
    {
        auto request = endpoint->AllocateRequest(
            std::move(handler),
            std::make_unique<TNullContext>(),
            64_KB,
            64_KB);
        EXPECT_FALSE(HasError(request.GetError()));
        return request.ExtractResult();
    };

    auto response = std::make_shared<TResponse>();
    endpoint->SendRequest(
        allocate(response),
        MakeIntrusive<TCallContextBase>(0u));
    // request and response buffers
    ASSERT_EQ(4u, registered.load());

    // the request times out while its SEND is still posted
    ASSERT_TRUE(response->Received.WaitT(clientConfig->MaxResponseDelay + 2s));
    ASSERT_EQ(static_cast<ui32>(RDMA_PROTO_FAIL), response->Status);

    // the response chunk is reused, the request chunk is still referenced
    // by the posted SEND
    auto request2 = allocate(std::make_shared<TClientHandler>());
    ASSERT_EQ(5u, registered.load());

    with_lock (testContext->CompletionLock) {
        ASSERT_EQ(1u, heldSends.size());
        testContext->SendEvents.push_back(heldSends.front());
        heldSends.clear();
        testContext->CompletionHandle.Set();
    }

    auto counters = GetClientCounters(monitoring);
    while (counters->GetCounter("ActiveSend")->Val() != 0) {
        SpinLockPause();
    }

    // both chunks are free now
    request2.reset();
    auto request3 = allocate(std::make_shared<TClientHandler>());
    ASSERT_EQ(5u, registered.load());
}

TEST(TRdmaClientTest, ShouldBindOnlyResponseBufferForEagerRequests)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();
    testContext->AllowConnect = true;

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();
    clientConfig->UseMemoryWindows = true;
    clientConfig->MaxReconnectDelay = 5s;
    clientConfig->MaxResponseDelay = 4s;
    clientConfig->MaxEagerRequestBytes = 128_KB;

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    std::atomic<int> bound = 0;
    std::atomic<int> invalidated = 0;
    std::atomic<int> destroyed = 0;
    std::atomic<int> sentSges = 0;

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);
    client->Start();
    Y_DEFER {
        client->Stop();
    };

    testContext->PostSend = [&](ibv_qp* qp, ibv_send_wr* wr)
    {
        Y_UNUSED(qp);

        auto guard = Guard(testContext->CompletionLock);

        switch (wr->opcode) {
            case IBV_WR_BIND_MW:
                bound++;
                break;

            case IBV_WR_LOCAL_INV:
                invalidated++;
                break;

            default:
                sentSges = wr->num_sge;
                testContext->ReqIds.push_back(
                    reinterpret_cast<TRequestMessage*>(wr->sg_list[0].addr)
                        ->ReqId);
        }

        testContext->SendEvents.push_back(new ibv_send_wr(*wr));
        testContext->CompletionHandle.Set();
    };

    testContext->DestroyMemoryWindow = [&](ibv_mw* mw)
    {
        Y_UNUSED(mw);
        destroyed++;
    };

    auto endpoint = client->StartEndpoint("::", 10020).ExtractValueSync();

    struct TResponse: IClientRequestHandler
    {
        ui32 Status = 0;
        TManualEvent Received;

        void HandleResponse(
            TClientRequestPtr req,
            ui32 status,
            size_t responseBytes) override
        {
            Y_UNUSED(req);
            Y_UNUSED(responseBytes);

            Status = status;
            Received.Signal();
        }
    };

    auto handleRequest = [&]()
    {
        while (true) {
            with_lock (testContext->CompletionLock) {
                if (testContext->RecvEvents && testContext->ReqIds) {
                    auto* recv = testContext->RecvEvents.front();
                    auto* response = reinterpret_cast<TResponseMessage*>(
                        recv->sg_list[0].addr);
                    Zero(*response);
                    InitMessageHeader(response);
                    response->ReqId = testContext->ReqIds.front();

                    testContext->ReqIds.pop_front();
                    testContext->RecvEvents.pop_front();
                    testContext->ProcessedRecvEvents.push_back(recv);
                    testContext->CompletionHandle.Set();
                    break;
                }
            }
        }
    };

    auto counters = GetClientCounters(monitoring);
    auto waitForIdle = [&]()
    {
        const auto deadline = TInstant::Now() + TDuration::Seconds(5);
        while (TInstant::Now() < deadline &&
               (counters->GetCounter("ActiveBinds")->Val() != 0 ||
                counters->GetCounter("QueuedInvalidations")->Val() != 0 ||
                counters->GetCounter("ActiveInvalidations")->Val() != 0 ||
                counters->GetCounter("MemoryWindows")->Val() != 0))
        {
            SpinLockPause();
        }
        EXPECT_EQ(0, counters->GetCounter("ActiveBinds")->Val());
        EXPECT_EQ(0, counters->GetCounter("QueuedInvalidations")->Val());
        EXPECT_EQ(0, counters->GetCounter("ActiveInvalidations")->Val());
        EXPECT_EQ(0, counters->GetCounter("MemoryWindows")->Val());
    };

    auto send = [&](std::shared_ptr<TResponse> response, size_t requestBytes)
    {
        auto request = endpoint->AllocateRequest(
            response,
            std::make_unique<TNullContext>(),
            requestBytes,
            4_KB);
        EXPECT_FALSE(HasError(request.GetError()));

        endpoint->SendRequest(
            request.ExtractResult(),
            MakeIntrusive<TCallContextBase>(0u));
    };

    // eager request binds and invalidates the response buffer only
    auto response1 = std::make_shared<TResponse>();
    send(response1, 64_KB);
    handleRequest();

    ASSERT_TRUE(response1->Received.WaitT(clientConfig->MaxResponseDelay + 1s));
    // request duration is measured against the wall clock, so it can
    // legitimately time out if the process stalls
    if (response1->Status == RDMA_PROTO_OK) {
        ASSERT_EQ(2, sentSges);
        ASSERT_EQ(1, bound);
        ASSERT_EQ(1, invalidated);
        ASSERT_EQ(0, destroyed);
    }
    waitForIdle();

    bound = 0;
    invalidated = 0;
    destroyed = 0;

    // timed out eager request destroys its single memory window
    auto response2 = std::make_shared<TResponse>();
    send(response2, 64_KB);

    ASSERT_TRUE(response2->Received.WaitT(clientConfig->MaxResponseDelay + 1s));
    ASSERT_EQ(static_cast<ui32>(RDMA_PROTO_FAIL), response2->Status);
    ASSERT_EQ(1, bound);
    ASSERT_EQ(0, invalidated);
    ASSERT_EQ(1, destroyed);

    // complete request to drain the test transport
    handleRequest();
    waitForIdle();

    bound = 0;
    invalidated = 0;
    destroyed = 0;

    // request above the eager limit binds both buffers
    auto response3 = std::make_shared<TResponse>();
    send(response3, 256_KB);
    handleRequest();

    ASSERT_TRUE(response3->Received.WaitT(clientConfig->MaxResponseDelay + 1s));
    if (response3->Status == RDMA_PROTO_OK) {
        ASSERT_EQ(1, sentSges);
        ASSERT_EQ(2, bound);
        ASSERT_EQ(2, invalidated);
        ASSERT_EQ(0, destroyed);
    }
    waitForIdle();
}

TEST(TRdmaClientTest, ShouldAdjustQueueSizeOnConfigMismatchInRejection)
{
    constexpr ui16 ServerRecvQueueSize = 4;
    constexpr ui16 ServerSendQueueSize = 8;

    auto testContext = MakeIntrusive<NVerbs::TTestContext>();

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();
    clientConfig->SendQueueSize = 16;
    clientConfig->RecvQueueSize = 4;
    clientConfig->MaxReconnectDelay = 5s;

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);

    client->Start();
    Y_DEFER {
        client->Stop();
    };

    std::atomic<int> connectAttempts = 0;
    std::atomic<ui16> firstSendQueueSize = 0;
    std::atomic<ui16> firstRecvQueueSize = 0;
    std::atomic<ui16> secondSendQueueSize = 0;
    std::atomic<ui16> secondRecvQueueSize = 0;

    testContext->HandleConnect = [&](auto* id, auto* param)
    {
        const auto* connectMsg =
            static_cast<const TConnectMessage*>(param->private_data);
        const int attempt = ++connectAttempts;

        if (attempt == 1) {
            firstSendQueueSize = SafeCast<ui16>(connectMsg->SendQueueSize);
            firstRecvQueueSize = SafeCast<ui16>(connectMsg->RecvQueueSize);

            TRejectMessage rejectMsg{};
            InitMessageHeader(&rejectMsg);
            rejectMsg.Status = SafeCast<ui16>(RDMA_PROTO_CONFIG_MISMATCH);
            rejectMsg.SendQueueSize = ServerSendQueueSize;
            rejectMsg.RecvQueueSize = ServerRecvQueueSize;
            rejectMsg.MaxBufferSize =
                SafeCast<ui32>(clientConfig->MaxBufferSize);
            NVerbs::EnqueueRejectEvent(
                testContext,
                id,
                &rejectMsg,
                sizeof(rejectMsg));
            return;
        }

        if (attempt == 2) {
            secondSendQueueSize = SafeCast<ui16>(connectMsg->SendQueueSize);
            secondRecvQueueSize = SafeCast<ui16>(connectMsg->RecvQueueSize);
        }

        TAcceptMessage acceptMsg{};
        InitMessageHeader(&acceptMsg);
        NVerbs::EnqueueAcceptEvent(
            testContext,
            id,
            &acceptMsg,
            sizeof(acceptMsg));
    };

    auto endpoint = client->StartEndpoint("::", 10020).ExtractValueSync();
    ASSERT_TRUE(endpoint);

    // initial attempt uses configured queue sizes
    ASSERT_EQ(clientConfig->SendQueueSize, firstSendQueueSize.load());
    ASSERT_EQ(clientConfig->RecvQueueSize, firstRecvQueueSize.load());

    // after the config-mismatch reject the client must:
    //   SendQueueSize = msg->RecvQueueSize / 2
    //   RecvQueueSize = msg->SendQueueSize * 2
    ASSERT_EQ(
        static_cast<ui16>(ServerRecvQueueSize / 2),
        secondSendQueueSize.load());
    ASSERT_EQ(
        static_cast<ui16>(ServerSendQueueSize * 2),
        secondRecvQueueSize.load());
}

TEST(TRdmaClientTest, ShouldDisconnectOnInvalidHeaderInRejectMessage)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();
    clientConfig->MaxReconnectDelay = 5s;

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);

    client->Start();
    Y_DEFER {
        client->Stop();
    };

    std::atomic<int> connectAttempts = 0;
    testContext->HandleConnect = [&](auto* id, auto* param)
    {
        Y_UNUSED(param);
        ++connectAttempts;

        TRejectMessage rejectMsg{};
        NVerbs::EnqueueRejectEvent(
            testContext,
            id,
            &rejectMsg,
            sizeof(rejectMsg));
    };

    try {
        client->StartEndpoint("::", 10020).ExtractValueSync();
        FAIL() << "expected exception";
    } catch (const TServiceError& e) {
        ASSERT_EQ(E_RDMA_UNAVAILABLE, e.GetCode()) << e.GetMessage();
    }

    ASSERT_GE(connectAttempts.load(), 1);
}

TEST(TRdmaClientTest, ShouldBindAndInvalidateBuffers)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();
    testContext->AllowConnect = true;

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto counters = GetClientCounters(monitoring);
    auto clientConfig = std::make_shared<TClientConfig>();
    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});
    clientConfig->UseMemoryWindows = true;
    clientConfig->SendQueueSize = 1;
    clientConfig->MaxReconnectDelay = 5s;
    clientConfig->MaxResponseDelay = 4s;

    std::atomic<int> bound = 0;
    std::atomic<int> invalidated = 0;
    std::atomic<int> destroyed = 0;
    bool holdSendCompletion = false;
    std::unique_ptr<ibv_send_wr> heldSend;

    testContext->PostSend = [&](ibv_qp* qp, ibv_send_wr* wr)
    {
        Y_UNUSED(qp);

        auto guard = Guard(testContext->CompletionLock);

        switch (wr->opcode) {
            case IBV_WR_BIND_MW:
                bound++;
                break;

            case IBV_WR_LOCAL_INV:
                invalidated++;
                break;

            default:
                testContext->ReqIds.push_back(
                    reinterpret_cast<TRequestMessage*>(wr->sg_list[0].addr)
                        ->ReqId);
                if (holdSendCompletion) {
                    heldSend = std::make_unique<ibv_send_wr>(*wr);
                    return;
                }
        }

        testContext->SendEvents.push_back(new ibv_send_wr(*wr));
        testContext->CompletionHandle.Set();
    };

    testContext->DestroyMemoryWindow = [&](ibv_mw* mw)
    {
        Y_UNUSED(mw);
        destroyed++;
    };

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);

    client->Start();
    Y_DEFER {
        client->Stop();
    };

    auto endpoint = client->StartEndpoint("::", 10020).ExtractValueSync();

    auto handleRequest = [&]()
    {
        const auto start = TInstant::Now();
        while (TInstant::Now() - start < clientConfig->MaxResponseDelay) {
            with_lock (testContext->CompletionLock) {
                if (testContext->RecvEvents && testContext->ReqIds) {
                    auto* recv = testContext->RecvEvents.front();
                    auto* response = reinterpret_cast<TResponseMessage*>(
                        recv->sg_list[0].addr);
                    Zero(*response);
                    InitMessageHeader(response);
                    response->ReqId = testContext->ReqIds.front();

                    testContext->ReqIds.pop_front();
                    testContext->RecvEvents.pop_front();
                    testContext->ProcessedRecvEvents.push_back(recv);
                    testContext->CompletionHandle.Set();
                    break;
                }
            }
        }
    };

    struct TResponse: IClientRequestHandler
    {
        ui32 Status = 0;
        TManualEvent Received;

        void HandleResponse(
            TClientRequestPtr req,
            ui32 status,
            size_t responseBytes) override
        {
            Y_UNUSED(req);
            Y_UNUSED(responseBytes);

            Status = status;
            Received.Signal();
        }
    };

    // normal completion will invalidate its buffers
    auto response1 = std::make_shared<TResponse>();
    auto request1 = endpoint->AllocateRequest(
        response1,
        std::make_unique<TNullContext>(),
        4096,
        4096);
    ASSERT_FALSE(HasError(request1.GetError()));

    endpoint->SendRequest(
        request1.ExtractResult(),
        MakeIntrusive<TCallContextBase>(0u));

    handleRequest();

    ASSERT_TRUE(response1->Received.WaitT(clientConfig->MaxResponseDelay + 1s));
    // request duration is measured against the wall clock, so it can
    // legitimately time out if the process stalls
    if (response1->Status == RDMA_PROTO_OK) {
        ASSERT_EQ(2, bound);
        ASSERT_EQ(2, invalidated);
        ASSERT_EQ(0, destroyed);
    }

    bound = 0;
    invalidated = 0;
    destroyed = 0;

    // timeout will result in memory windows destruction
    auto response2 = std::make_shared<TResponse>();
    auto request2 = endpoint->AllocateRequest(
        response2,
        std::make_unique<TNullContext>(),
        4096,
        4096);
    ASSERT_FALSE(HasError(request2.GetError()));

    endpoint->SendRequest(
        request2.ExtractResult(),
        MakeIntrusive<TCallContextBase>(0u));

    // do not complete request to trigger timeout
    ASSERT_TRUE(response2->Received.WaitT(clientConfig->MaxResponseDelay + 1s));
    ASSERT_EQ(static_cast<ui32>(RDMA_PROTO_FAIL), response2->Status);
    ASSERT_EQ(2, bound);
    ASSERT_EQ(0, invalidated);
    ASSERT_EQ(2, destroyed);

    // complete request to drain the test transport
    handleRequest();

    bound = 0;
    invalidated = 0;
    destroyed = 0;

    // hold the only send WR, so the response waits for invalidation
    with_lock (testContext->CompletionLock) {
        holdSendCompletion = true;
    }
    auto response3 = std::make_shared<TResponse>();
    auto request3 = endpoint->AllocateRequest(
        response3,
        std::make_unique<TNullContext>(),
        4096,
        4096);
    ASSERT_FALSE(HasError(request3.GetError()));

    auto requestId3 = endpoint->SendRequest(
        request3.ExtractResult(),
        MakeIntrusive<TCallContextBase>(0u));

    handleRequest();
    while (counters->GetCounter("QueuedInvalidations")->Val() == 0) {
        SpinLockPause();
    }
    endpoint->CancelRequest(requestId3);

    ASSERT_TRUE(response3->Received.WaitT(clientConfig->MaxResponseDelay + 1s));
    ASSERT_EQ(static_cast<ui32>(RDMA_PROTO_FAIL), response3->Status);

    ASSERT_EQ(2, bound);
    ASSERT_EQ(0, invalidated);
    ASSERT_EQ(2, destroyed);

    // request must be able to complete after stale invalidation gets discarded
    with_lock (testContext->CompletionLock) {
        ASSERT_TRUE(heldSend);
        holdSendCompletion = false;
        testContext->SendEvents.push_back(heldSend.release());
        testContext->CompletionHandle.Set();
    }

    bound = 0;
    invalidated = 0;
    destroyed = 0;

    auto response4 = std::make_shared<TResponse>();
    auto request4 = endpoint->AllocateRequest(
        response4,
        std::make_unique<TNullContext>(),
        4096,
        4096);
    ASSERT_FALSE(HasError(request4.GetError()));
    endpoint->SendRequest(
        request4.ExtractResult(),
        MakeIntrusive<TCallContextBase>(0u));
    handleRequest();
    ASSERT_TRUE(response4->Received.WaitT(clientConfig->MaxResponseDelay + 1s));
    ASSERT_EQ(static_cast<ui32>(RDMA_PROTO_OK), response4->Status);

    ASSERT_EQ(2, bound);
    ASSERT_EQ(2, invalidated);
    ASSERT_EQ(0, destroyed);

    // validate relevant counters
    while (counters->GetCounter("ActiveBinds")->Val() != 0 ||
           counters->GetCounter("QueuedInvalidations")->Val() != 0 ||
           counters->GetCounter("ActiveInvalidations")->Val() != 0 ||
           counters->GetCounter("MemoryWindows")->Val() != 0 ||
           counters->GetCounter("MaxMemoryWindows")->Val() != 2)
    {
        SpinLockPause();
    }
}

TEST(TRdmaClientTest, ShouldRejectRequestFromStaleBufferPoolGeneration)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();
    testContext->AllowConnect = true;

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);

    client->Start();
    Y_DEFER {
        client->Stop();
    };

    auto endpoint = client->StartEndpoint("::", 10020).ExtractValueSync();

    testContext->PostSend = [&](ibv_qp* qp, ibv_send_wr* wr)
    {
        PostSend<TRequestMessage>(testContext, qp, wr);
    };

    size_t requestBytes = 1024;
    size_t responseBytes = 1024;

    struct TResponse
    {
        bool Received = false;
        ui32 Status = 0;
        size_t Bytes = 0;
        TString Buffer;
    };

    TResponse response;
    TManualEvent received;

    auto ctx = std::make_unique<TRequestContext>();
    ctx->Handler = [&](TStringBuf requestBuffer,
                       TStringBuf responseBuffer,
                       ui32 status,
                       size_t bytes)
    {
        Y_UNUSED(requestBuffer);
        response = TResponse {
            .Received = true,
            .Status = status,
            .Bytes = bytes,
            .Buffer = TString(responseBuffer.Head(bytes))
        };
        received.Signal();
    };

    // allocate a request (InBuffer/OutBuffer) against the current
    // generation, but do not send it yet
    auto request = endpoint->AllocateRequest(
        std::make_shared<TClientHandler>(),
        std::move(ctx),
        requestBytes,
        responseBytes);
    ASSERT_FALSE(HasError(request.GetError()));

    Disconnect(testContext);

    ui64 recv;
    do {
        recv = AtomicGet(testContext->PostRecvCounter);
    } while (recv != 2 * clientConfig->QueueSize);

    // the endpoint is Connected again, so the request is accepted and
    // enqueued - the stale generation is detected on the CQ thread, in
    // HandleQueuedRequests(), before the buffers are touched
    endpoint->SendRequest(
        request.ExtractResult(),
        MakeIntrusive<TCallContextBase>(0u));

    received.Wait();

    ASSERT_TRUE(response.Received);
    ASSERT_EQ(static_cast<ui32>(RDMA_PROTO_FAIL), response.Status);
    ASSERT_GT(response.Bytes, 0u);

    NProto::TError error =
        ParseError(TStringBuf(response.Buffer).Head(response.Bytes));
    ASSERT_EQ(static_cast<ui32>(E_RDMA_UNAVAILABLE), error.GetCode());

    auto counters = GetClientCounters(monitoring);
    ASSERT_EQ(0, counters->GetCounter("QueuedRequests")->Val());
    ASSERT_EQ(0, counters->GetCounter("ActiveRequests")->Val());
}

TEST(TRdmaClientTest, ShouldEagerlyDestroyBothMemoryWindowsOnAbortRequest)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();
    testContext->AllowConnect = true;

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();
    clientConfig->UseMemoryWindows = true;

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    std::atomic<int> bound = 0;
    std::atomic<int> destroyed = 0;

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);

    client->Start();
    Y_DEFER {
        client->Stop();
    };

    testContext->PostSend = [&](ibv_qp* qp, ibv_send_wr* wr)
    {
        Y_UNUSED(qp);
        if (wr->opcode == IBV_WR_BIND_MW) {
            bound++;
        }
    };

    testContext->DestroyMemoryWindow = [&](ibv_mw* mw)
    {
        Y_UNUSED(mw);
        destroyed++;
    };

    auto endpoint = client->StartEndpoint("::", 10020).ExtractValueSync();

    struct THoldingHandler: IClientRequestHandler
    {
        TClientRequestPtr Held;
        TManualEvent Received;

        void HandleResponse(
            TClientRequestPtr req,
            ui32 status,
            size_t responseBytes) override
        {
            Y_UNUSED(status);
            Y_UNUSED(responseBytes);
            Held = std::move(req);
            Received.Signal();
        }
    };

    auto handler = std::make_shared<THoldingHandler>();

    auto request = endpoint->AllocateRequest(
        handler,
        std::make_unique<TNullContext>(),
        1024,
        1024);
    ASSERT_FALSE(HasError(request.GetError()));

    auto reqId = endpoint->SendRequest(
        request.ExtractResult(),
        MakeIntrusive<TCallContextBase>(0u));

    // wait until the request's memory windows have been acquired and
    // the first bind work request posted
    while (bound.load() < 1) {
        SpinLockPause();
    }

    endpoint->CancelRequest(reqId);

    handler->Received.Wait();
    ASSERT_TRUE(handler->Held);
    ASSERT_EQ(2, destroyed.load());

    handler->Held.reset();
}

TEST(TRdmaClientTest, ShouldNotReleaseBuffersFromStaleBufferPoolGeneration)
{
    // NOTE: this test only detects the bug it guards against when built with
    // ASAN. Without a sanitizer the freed chunk memory is still mapped, so
    // releasing a buffer into a torn down pool silently corrupts the freelist
    // instead of crashing, and the test passes either way.
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();
    testContext->AllowConnect = true;

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);

    client->Start();
    Y_DEFER {
        client->Stop();
    };

    auto endpoint = client->StartEndpoint("::", 10020).ExtractValueSync();

    auto request = endpoint->AllocateRequest(
        std::make_shared<TClientHandler>(),
        std::make_unique<TNullContext>(),
        1024,
        1024);
    ASSERT_FALSE(HasError(request.GetError()));

    Disconnect(testContext);

    ui64 recv;
    do {
        recv = AtomicGet(testContext->PostRecvCounter);
    } while (recv != 2 * clientConfig->QueueSize);

    // dropping the request must not touch the torn down pool
    auto req = request.ExtractResult();
    req.reset();
}

TEST(TRdmaClientTest, ShouldReportEndpointStateToHandler)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();
    testContext->AllowConnect = true;

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);
    client->Start();
    Y_DEFER
    {
        client->Stop();
    };

    auto handler = std::make_shared<TTestEndpointHandler>();

    auto result = client->StartEndpoint("::", 10020, handler);
    ASSERT_FALSE(HasError(result));

    // the endpoint is handed back before it has connected, so wait for the
    // callback rather than for the call to return
    while (handler->GetEvents().empty()) {
        SpinLockPause();
    }

    ASSERT_EQ("connected", handler->GetEvents()[0]);

    Disconnect(testContext);

    while (handler->GetEvents().size() < 2) {
        SpinLockPause();
    }

    ASSERT_EQ("disconnected", handler->GetEvents()[1]);
}

TEST(TRdmaClientTest, ShouldKeepRetryingAnEndpointCreatedSynchronously)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();
    // never let the connect through, so the endpoint stays in the reconnect
    // loop for the whole test
    testContext->AllowConnect = false;

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();
    clientConfig->MaxReconnectDelay = TDuration::MilliSeconds(100);

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);
    client->Start();
    Y_DEFER
    {
        client->Stop();
    };

    auto handler = std::make_shared<TTestEndpointHandler>();

    auto result = client->StartEndpoint("::", 10020, handler);
    ASSERT_FALSE(HasError(result));

    // StartEndpoint would have given up by now and torn the endpoint down;
    // this one has to keep trying and keep saying so
    while (handler->GetEvents().empty()) {
        SpinLockPause();
    }

    ASSERT_EQ("unavailable", handler->GetEvents()[0]);
    ASSERT_TRUE(result.GetResult());
}

TEST(TRdmaClientTest, ShouldSendExternalDataOnEveryConnect)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();

    TMutex lock;
    TVector<TString> connectMessages;

    auto getConnectMessages = [&]
    {
        with_lock (lock) {
            return connectMessages;
        }
    };

    testContext->HandleConnect = [&](auto* id, auto* param)
    {
        with_lock (lock) {
            connectMessages.emplace_back(
                static_cast<const char*>(param->private_data),
                param->private_data_len);
        }

        TAcceptMessage acceptMsg{};
        InitMessageHeader(&acceptMsg);
        NVerbs::EnqueueAcceptEvent(
            testContext,
            id,
            &acceptMsg,
            sizeof(acceptMsg));
    };

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);
    client->Start();
    Y_DEFER
    {
        client->Stop();
    };

    auto endpoint =
        client->StartEndpoint("::", 10020, TBuffer("pipe-1", 6))
            .ExtractValueSync();

    Disconnect(testContext);

    while (getConnectMessages().size() < 2) {
        SpinLockPause();
    }

    for (const auto& connectMessage: getConnectMessages()) {
        ASSERT_LT(sizeof(TConnectMessage), connectMessage.size());

        TConnectMessage message;
        memcpy(&message, connectMessage.data(), sizeof(message));

        EXPECT_TRUE(IsValidMessageHeader(&message));
        EXPECT_EQ(clientConfig->MaxBufferSize, message.MaxBufferSize);

        // flag, size, data
        EXPECT_EQ(
            TString("\x01\x06pipe-1"),
            connectMessage.substr(sizeof(message)));
    }
}

TEST(TRdmaClientTest, ShouldNotSendOptionsWithoutExternalData)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();

    auto connectMessageSize = NThreading::NewPromise<size_t>();

    testContext->HandleConnect = [&](auto* id, auto* param)
    {
        connectMessageSize.TrySetValue(param->private_data_len);

        TAcceptMessage acceptMsg{};
        InitMessageHeader(&acceptMsg);
        NVerbs::EnqueueAcceptEvent(
            testContext,
            id,
            &acceptMsg,
            sizeof(acceptMsg));
    };

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);
    client->Start();
    Y_DEFER
    {
        client->Stop();
    };

    auto endpoint = client->StartEndpoint("::", 10020).ExtractValueSync();

    ASSERT_EQ(
        sizeof(TConnectMessage),
        connectMessageSize.GetFuture().GetValueSync());
}

TEST(TRdmaClientTest, ShouldNotStartEndpointWithTooLargeExternalData)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();
    testContext->AllowConnect = true;

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);
    client->Start();
    Y_DEFER
    {
        client->Stop();
    };

    TBuffer externalData;
    externalData.Fill('x', RDMA_MAX_EXTERNAL_DATA_SIZE + 1);

    try {
        client->StartEndpoint("::", 10020, externalData).ExtractValueSync();
        FAIL() << "expected exception";
    } catch (const TServiceError& e) {
        ASSERT_EQ(E_ARGUMENT, e.GetCode()) << e.GetMessage();
    }

    auto result = client->StartEndpoint(
        "::",
        10020,
        std::make_shared<TTestEndpointHandler>(),
        externalData);
    ASSERT_EQ(E_ARGUMENT, result.GetError().GetCode());
}

TEST(TRdmaClientTest, ShouldSendRequestsInline)
{
    const ui32 pageSize = GetPlatformPageSize();

    struct TTestCase
    {
        ui32 MaxInlineRequestBytes = 0;
        ui32 MaxEagerRequestBytes = 0;
        // the device creates a queue pair without inline data only
        bool Refuse = false;
        // max_inline_data of the created queue pair if it is not the
        // requested one
        TMaybe<ui32> GrantedInlineData;
        TVector<ui32> RequestedInlineData;
        // TRequestMessage alone is sent inline
        bool InlineMessage = false;
        // TRequestMessage with the payload of an eager request is sent inline
        bool InlineEagerRequest = false;
    };

    const ui32 payloadBytes = 200;
    const ui32 eagerRequestBytes = sizeof(TRequestMessage) + payloadBytes;

    const TTestCase testCases[] = {
        {.RequestedInlineData = {16}},
        // the queue pair is not asked for more than the largest request takes
        {.MaxInlineRequestBytes = 512,
         .RequestedInlineData = {sizeof(TRequestMessage)},
         .InlineMessage = true},
        {.MaxInlineRequestBytes = 512,
         .Refuse = true,
         .RequestedInlineData = {sizeof(TRequestMessage), 16}},
        {.MaxInlineRequestBytes = 512,
         .GrantedInlineData = sizeof(TRequestMessage) - 1,
         .RequestedInlineData = {sizeof(TRequestMessage)}},
        {.MaxInlineRequestBytes = sizeof(TRequestMessage) - 1,
         .RequestedInlineData = {sizeof(TRequestMessage) - 1}},
        // and not for less than it used to be
        {.MaxInlineRequestBytes = 8, .RequestedInlineData = {16}},
        {.MaxInlineRequestBytes = 512,
         .MaxEagerRequestBytes = 2 * pageSize,
         .RequestedInlineData = {512},
         .InlineMessage = true,
         .InlineEagerRequest = true},
        {.MaxInlineRequestBytes = eagerRequestBytes,
         .MaxEagerRequestBytes = 2 * pageSize,
         .RequestedInlineData = {eagerRequestBytes},
         .InlineMessage = true,
         .InlineEagerRequest = true},
        {.MaxInlineRequestBytes = eagerRequestBytes - 1,
         .MaxEagerRequestBytes = 2 * pageSize,
         .RequestedInlineData = {eagerRequestBytes - 1},
         .InlineMessage = true},
    };

    struct TSentRequest
    {
        int NumSge = 0;
        unsigned int Flags = 0;
    };

    for (const auto& testCase: testCases) {
        auto testContext = MakeIntrusive<NVerbs::TTestContext>();

        TVector<ui32> requestedInlineData;
        testContext->CreateQP = [&](rdma_cm_id* id, ibv_qp_init_attr* attr)
        {
            Y_UNUSED(id);
            requestedInlineData.push_back(attr->cap.max_inline_data);

            if (testCase.Refuse && attr->cap.max_inline_data > 16) {
                STORAGE_THROW_SERVICE_ERROR(EINVAL) << "ibv_create_qp error";
            }
            if (testCase.GrantedInlineData) {
                attr->cap.max_inline_data = *testCase.GrantedInlineData;
            }
        };

        // CreateQP and HandleConnect are called from the same thread
        auto connectMessage =
            NThreading::NewPromise<std::pair<size_t, TVector<ui32>>>();
        testContext->HandleConnect = [&](auto* id, auto* param)
        {
            connectMessage.TrySetValue(
                {param->private_data_len, requestedInlineData});

            TAcceptMessage acceptMsg{};
            InitMessageHeader(&acceptMsg);
            acceptMsg.MaxEagerRequestBytes = testCase.MaxEagerRequestBytes;
            NVerbs::EnqueueAcceptEvent(
                testContext,
                id,
                &acceptMsg,
                sizeof(acceptMsg));
        };

        TMutex lock;
        TVector<TSentRequest> sentRequests;

        auto verbs = NVerbs::CreateTestVerbs(testContext);
        auto monitoring = CreateMonitoringServiceStub();
        auto clientConfig = std::make_shared<TClientConfig>();
        clientConfig->MaxResponseDelay = 4s;
        clientConfig->MaxInlineRequestBytes = testCase.MaxInlineRequestBytes;
        clientConfig->MaxEagerRequestBytes = testCase.MaxEagerRequestBytes;

        auto logging =
            CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

        auto client =
            CreateTestClient(verbs, logging, monitoring, clientConfig);
        client->Start();
        Y_DEFER
        {
            client->Stop();
        };

        auto endpoint = client->StartEndpoint("::", 10020).ExtractValueSync();

        const auto [messageSize, requested] =
            connectMessage.GetFuture().GetValueSync();

        ASSERT_EQ(testCase.RequestedInlineData, requested);
        // the limit of requests is not negotiated
        ASSERT_EQ(sizeof(TConnectMessage), messageSize);

        testContext->PostSend = [&](ibv_qp* qp, ibv_send_wr* wr)
        {
            if (wr->opcode == IBV_WR_SEND) {
                with_lock (lock) {
                    sentRequests.push_back({
                        .NumSge = wr->num_sge,
                        .Flags = wr->send_flags,
                    });
                }
            }
            PostSend<TRequestMessage>(testContext, qp, wr);
        };

        auto execute = [&](size_t requestBytes)
        {
            TManualEvent ev;

            auto ctx = std::make_unique<TRequestContext>();
            ctx->Handler = [&](TStringBuf, TStringBuf, ui32, size_t)
            {
                ev.Signal();
            };

            auto request = endpoint->AllocateRequest(
                std::make_shared<TClientHandler>(),
                std::move(ctx),
                requestBytes,
                1024);
            Y_ABORT_UNLESS(!HasError(request));

            endpoint->SendRequest(
                request.ExtractResult(),
                MakeIntrusive<TCallContextBase>(0u));

            while (true) {
                auto guard = Guard(testContext->CompletionLock);

                if (testContext->RecvEvents && testContext->ReqIds) {
                    auto* re = testContext->RecvEvents.front();
                    auto* responseMsg = reinterpret_cast<TResponseMessage*>(
                        re->sg_list[0].addr);
                    Zero(*responseMsg);
                    InitMessageHeader(responseMsg);
                    responseMsg->ReqId = testContext->ReqIds.front();

                    testContext->ReqIds.pop_front();
                    testContext->RecvEvents.pop_front();
                    testContext->ProcessedRecvEvents.push_back(re);
                    testContext->CompletionHandle.Set();
                    break;
                }
            }

            Y_ABORT_UNLESS(ev.WaitT(clientConfig->MaxResponseDelay + 1s));

            auto guard = Guard(lock);
            return sentRequests.back();
        };

        // the payload is too big for an eager request
        auto sent = execute(testCase.MaxEagerRequestBytes + pageSize);
        ASSERT_EQ(1, sent.NumSge);
        ASSERT_EQ(
            testCase.InlineMessage ? IBV_SEND_INLINE : 0u,
            sent.Flags);

        if (testCase.MaxEagerRequestBytes) {
            sent = execute(payloadBytes);
            ASSERT_EQ(2, sent.NumSge);
            ASSERT_EQ(
                testCase.InlineEagerRequest ? IBV_SEND_INLINE : 0u,
                sent.Flags);
        }
    }
}

TEST(TRdmaClientTest, ShouldNegotiateEagerResponseBytesOnEveryConnect)
{
    struct TTestCase
    {
        TString ExternalData;
        ui32 MaxEagerResponseBytes = 0;
        TString Options;
        // options of the accept message
        TString AcceptOptions;
        // payload part of a recv WR
        ui32 RecvPayloadBytes = 0;
    };

    // flag and limit of the response payload
    const TString limit0("\x02\x00\x00\x00\x00", 5);
    const TString limit128("\x02\x80\x00\x00\x00", 5);
    const TString limit256("\x02\x00\x01\x00\x00", 5);
    const TString limit1024("\x02\x00\x04\x00\x00", 5);

    const TTestCase testCases[] = {
        {.ExternalData = "",
         .MaxEagerResponseBytes = 256,
         .Options = limit256,
         .AcceptOptions = limit256,
         .RecvPayloadBytes = 256},
        {.ExternalData = "pipe-1",
         .MaxEagerResponseBytes = 256,
         .Options = TString("\x01\x06pipe-1", 8) + limit256,
         .AcceptOptions = limit128,
         .RecvPayloadBytes = 128},
        // the answer does not exceed the request
        {.ExternalData = "",
         .MaxEagerResponseBytes = 256,
         .Options = limit256,
         .AcceptOptions = limit1024,
         .RecvPayloadBytes = 256},
        // a server that knows nothing about eager responses
        {.ExternalData = "",
         .MaxEagerResponseBytes = 256,
         .Options = limit256,
         .AcceptOptions = "",
         .RecvPayloadBytes = 0},
        // a server that does not send them
        {.ExternalData = "",
         .MaxEagerResponseBytes = 256,
         .Options = limit256,
         .AcceptOptions = limit0,
         .RecvPayloadBytes = 0},
        {.ExternalData = "",
         .MaxEagerResponseBytes = 0,
         .Options = "",
         .AcceptOptions = limit256,
         .RecvPayloadBytes = 0},
    };

    for (const auto& testCase: testCases) {
        auto testContext = MakeIntrusive<NVerbs::TTestContext>();

        TMutex lock;
        TVector<TString> connectMessages;

        testContext->HandleConnect = [&](auto* id, auto* param)
        {
            with_lock (lock) {
                connectMessages.emplace_back(
                    static_cast<const char*>(param->private_data),
                    param->private_data_len);
            }

            const auto acceptMessage =
                MakeAcceptMessage(testCase.AcceptOptions);
            NVerbs::EnqueueAcceptEvent(
                testContext,
                id,
                acceptMessage.data(),
                acceptMessage.size());
        };

        auto verbs = NVerbs::CreateTestVerbs(testContext);
        auto monitoring = CreateMonitoringServiceStub();
        auto clientConfig = std::make_shared<TClientConfig>();
        clientConfig->MaxEagerResponseBytes = testCase.MaxEagerResponseBytes;

        auto logging =
            CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

        auto client =
            CreateTestClient(verbs, logging, monitoring, clientConfig);
        client->Start();
        Y_DEFER
        {
            client->Stop();
        };

        auto handler = std::make_shared<TTestEndpointHandler>();

        auto result = client->StartEndpoint(
            "::",
            10020,
            handler,
            TBuffer(testCase.ExternalData.data(), testCase.ExternalData.size()));
        ASSERT_FALSE(HasError(result));

        auto countConnected = [&]
        {
            size_t count = 0;
            for (const auto& event: handler->GetEvents()) {
                count += event == "connected";
            }
            return count;
        };

        for (size_t i = 0; i < 2; ++i) {
            if (i) {
                Disconnect(testContext);
            }

            // recv WRs are posted before the handler is notified
            while (countConnected() != i + 1) {
                SpinLockPause();
            }

            with_lock (lock) {
                ASSERT_EQ(i + 1, connectMessages.size());
                ASSERT_EQ(
                    testCase.Options,
                    connectMessages[i].substr(sizeof(TConnectMessage)));
            }

            with_lock (testContext->CompletionLock) {
                ASSERT_EQ(
                    clientConfig->RecvQueueSize,
                    testContext->RecvEvents.size());

                TVector<ui64> payloads;
                for (const auto* recv: testContext->RecvEvents) {
                    ASSERT_EQ(
                        sizeof(TResponseMessage),
                        recv->sg_list[0].length);

                    if (testCase.RecvPayloadBytes) {
                        ASSERT_EQ(2, recv->num_sge);
                        ASSERT_EQ(
                            testCase.RecvPayloadBytes,
                            recv->sg_list[1].length);
                        payloads.push_back(recv->sg_list[1].addr);
                    } else {
                        ASSERT_EQ(1, recv->num_sge);
                    }
                }

                // the payload parts do not overlap
                Sort(payloads);
                for (size_t j = 1; j < payloads.size(); ++j) {
                    ASSERT_LE(
                        payloads[j - 1] + testCase.RecvPayloadBytes,
                        payloads[j]);
                }
            }
        }
    }
}

TEST(TRdmaClientTest, ShouldReceiveEagerResponses)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();
    testContext->AllowConnect = true;

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();
    clientConfig->MaxReconnectDelay = 5s;
    clientConfig->MaxResponseDelay = 4s;
    clientConfig->MaxEagerResponseBytes = 128;

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);
    client->Start();
    Y_DEFER
    {
        client->Stop();
    };

    auto endpoint = client->StartEndpoint("::", 10020).ExtractValueSync();

    testContext->PostSend = [&](ibv_qp* qp, ibv_send_wr* wr)
    {
        PostSend<TRequestMessage>(testContext, qp, wr);
    };

    // completes a recv WR with a response, the payload comes either
    // alongside the message or not at all (as if written by RDMA_WRITE)
    auto respond = [&](ui32 responseBytes, TStringBuf eagerPayload)
    {
        while (true) {
            with_lock (testContext->CompletionLock) {
                if (testContext->RecvEvents && testContext->ReqIds) {
                    auto* re = testContext->RecvEvents.front();
                    auto* responseMsg = reinterpret_cast<TResponseMessage*>(
                        re->sg_list[0].addr);
                    Zero(*responseMsg);
                    InitMessageHeader(responseMsg);
                    responseMsg->ReqId = testContext->ReqIds.front();
                    responseMsg->ResponseBytes = responseBytes;

                    if (eagerPayload) {
                        memcpy(
                            reinterpret_cast<char*>(re->sg_list[1].addr),
                            eagerPayload.data(),
                            eagerPayload.size());
                    }

                    const ui64 wrId = re->wr_id;
                    const ui32 byteLen =
                        sizeof(TResponseMessage) + eagerPayload.size();
                    testContext->HandleCompletionEvent =
                        [wrId, byteLen](ibv_wc* wc)
                    {
                        if (wc->opcode == IBV_WC_RECV && wc->wr_id == wrId) {
                            wc->byte_len = byteLen;
                        }
                    };

                    testContext->ReqIds.pop_front();
                    testContext->RecvEvents.pop_front();
                    testContext->ProcessedRecvEvents.push_back(re);
                    testContext->CompletionHandle.Set();
                    break;
                }
            }
        }
    };

    struct TResponse
    {
        ui32 Status = 0;
        size_t ResponseBytes = 0;
        TString Data;
    };

    auto execute = [&](ui32 responseBytes, TStringBuf eagerPayload)
    {
        TManualEvent ev;
        TMaybe<TResponse> response;

        auto ctx = std::make_unique<TRequestContext>();
        ctx->Handler = [&](
                           TStringBuf requestBuffer,
                           TStringBuf responseBuffer,
                           ui32 status,
                           size_t bytes)
        {
            Y_UNUSED(requestBuffer);

            response = TResponse{
                .Status = status,
                .ResponseBytes = bytes,
                .Data = TString(responseBuffer.Head(bytes)),
            };
            ev.Signal();
        };

        auto request = endpoint->AllocateRequest(
            std::make_shared<TClientHandler>(),
            std::move(ctx),
            1024,
            1024);
        Y_ABORT_UNLESS(!HasError(request));

        // tells an eager payload from the buffer content
        auto responseBuffer = request.GetResult()->ResponseBuffer;
        memset(const_cast<char*>(responseBuffer.data()), 'r', 1024);

        endpoint->SendRequest(
            request.ExtractResult(),
            MakeIntrusive<TCallContextBase>(0u));

        respond(responseBytes, eagerPayload);
        ev.WaitT(clientConfig->MaxResponseDelay + 1s);

        return response;
    };

    const TString payload(100, 'x');

    auto response = execute(payload.size(), payload);
    ASSERT_TRUE(response.Defined());
    ASSERT_EQ(static_cast<ui32>(RDMA_PROTO_OK), response->Status);
    ASSERT_EQ(payload.size(), response->ResponseBytes);
    ASSERT_EQ(payload, response->Data);

    // the largest payload
    const TString maxPayload(128, 'y');

    response = execute(maxPayload.size(), maxPayload);
    ASSERT_TRUE(response.Defined());
    ASSERT_EQ(maxPayload.size(), response->ResponseBytes);
    ASSERT_EQ(maxPayload, response->Data);

    // the response buffer is left as it is without an eager payload
    response = execute(7, {});
    ASSERT_TRUE(response.Defined());
    ASSERT_EQ(7u, response->ResponseBytes);
    ASSERT_EQ(TString(7, 'r'), response->Data);

    // recv WRs are posted again with the payload part
    with_lock (testContext->CompletionLock) {
        ASSERT_EQ(
            clientConfig->RecvQueueSize,
            testContext->RecvEvents.size());
        for (const auto* recv: testContext->RecvEvents) {
            ASSERT_EQ(2, recv->num_sge);
            ASSERT_EQ(128u, recv->sg_list[1].length);
        }
    }

    ASSERT_EQ(0, GetClientCounters(monitoring)->GetCounter("Errors")->Val());
}

TEST(TRdmaClientTest, ShouldDisconnectOnMalformedEagerResponse)
{
    struct TTestCase
    {
        ui32 ResponseBytes = 0;
        ui32 ByteLen = 0;
        // response buffer of the request
        size_t MaxResponseBytes = 0;
    };

    const TTestCase testCases[] = {
        // the payload is shorter than the message says
        {.ResponseBytes = 100,
         .ByteLen = sizeof(TResponseMessage) + 50,
         .MaxResponseBytes = 1024},
        // the payload is above the limit
        {.ResponseBytes = 129,
         .ByteLen = sizeof(TResponseMessage) + 129,
         .MaxResponseBytes = 1024},
        // the payload does not fit into the response buffer
        {.ResponseBytes = 100,
         .ByteLen = sizeof(TResponseMessage) + 100,
         .MaxResponseBytes = 0},
        // the message is cut
        {.ResponseBytes = 0,
         .ByteLen = sizeof(TResponseMessage) - 1,
         .MaxResponseBytes = 1024},
    };

    for (const auto& testCase: testCases) {
        auto testContext = MakeIntrusive<NVerbs::TTestContext>();
        testContext->AllowConnect = true;

        std::atomic<bool> succeeded = false;

        auto verbs = NVerbs::CreateTestVerbs(testContext);
        auto monitoring = CreateMonitoringServiceStub();
        auto clientConfig = std::make_shared<TClientConfig>();
        clientConfig->MaxEagerResponseBytes = 128;

        auto logging =
            CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

        auto client =
            CreateTestClient(verbs, logging, monitoring, clientConfig);
        client->Start();
        Y_DEFER
        {
            client->Stop();
        };

        auto handler = std::make_shared<TTestEndpointHandler>();

        auto result = client->StartEndpoint("::", 10020, handler);
        ASSERT_FALSE(HasError(result));

        while (handler->GetEvents().empty()) {
            SpinLockPause();
        }
        ASSERT_EQ("connected", handler->GetEvents()[0]);

        auto endpoint = result.ExtractResult();

        testContext->PostSend = [&](ibv_qp* qp, ibv_send_wr* wr)
        {
            PostSend<TRequestMessage>(testContext, qp, wr);
        };

        auto ctx = std::make_unique<TRequestContext>();
        ctx->Handler = [&](TStringBuf, TStringBuf, ui32 status, size_t)
        {
            if (status == RDMA_PROTO_OK) {
                succeeded = true;
            }
        };

        auto request = endpoint->AllocateRequest(
            std::make_shared<TClientHandler>(),
            std::move(ctx),
            1024,
            testCase.MaxResponseBytes);
        ASSERT_FALSE(HasError(request.GetError()));

        endpoint->SendRequest(
            request.ExtractResult(),
            MakeIntrusive<TCallContextBase>(0u));

        while (true) {
            auto guard = Guard(testContext->CompletionLock);

            if (testContext->RecvEvents && testContext->ReqIds) {
                auto* re = testContext->RecvEvents.front();
                auto* responseMsg =
                    reinterpret_cast<TResponseMessage*>(re->sg_list[0].addr);
                Zero(*responseMsg);
                InitMessageHeader(responseMsg);
                responseMsg->ReqId = testContext->ReqIds.front();
                responseMsg->ResponseBytes = testCase.ResponseBytes;

                const ui64 wrId = re->wr_id;
                const ui32 byteLen = testCase.ByteLen;
                testContext->HandleCompletionEvent =
                    [wrId, byteLen](ibv_wc* wc)
                {
                    if (wc->opcode == IBV_WC_RECV && wc->wr_id == wrId) {
                        wc->byte_len = byteLen;
                    }
                };

                testContext->ReqIds.pop_front();
                testContext->RecvEvents.pop_front();
                testContext->ProcessedRecvEvents.push_back(re);
                testContext->CompletionHandle.Set();
                break;
            }
        }

        while (handler->GetEvents().size() < 2) {
            SpinLockPause();
        }
        ASSERT_EQ("disconnected", handler->GetEvents()[1]);

        ASSERT_FALSE(succeeded.load());
        ASSERT_LE(
            1,
            GetClientCounters(monitoring)->GetCounter("Errors")->Val());
    }
}

TEST(TRdmaClientTest, ShouldNotBindResponseBufferForEagerResponses)
{
    struct TTestCase
    {
        size_t RequestBytes = 0;
        size_t ResponseBytes = 0;
        bool EagerRequest = false;
        bool EagerResponse = false;
    };

    // eager requests up to 128 KiB, eager responses up to 512 B
    const TTestCase testCases[] = {
        {.RequestBytes = 64_KB,
         .ResponseBytes = 200,
         .EagerRequest = true,
         .EagerResponse = true},
        {.RequestBytes = 256_KB, .ResponseBytes = 200, .EagerResponse = true},
        {.RequestBytes = 64_KB, .ResponseBytes = 4_KB, .EagerRequest = true},
        {.RequestBytes = 256_KB, .ResponseBytes = 4_KB},
        {.RequestBytes = 256_KB, .ResponseBytes = 512, .EagerResponse = true},
        {.RequestBytes = 256_KB, .ResponseBytes = 513},
    };

    auto testContext = MakeIntrusive<NVerbs::TTestContext>();
    testContext->AllowConnect = true;

    std::atomic<int> bound = 0;
    std::atomic<int> invalidated = 0;
    std::atomic<int> destroyed = 0;
    int sentSges = 0;
    TBufferDesc sentOut;

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();
    clientConfig->UseMemoryWindows = true;
    clientConfig->MaxReconnectDelay = 5s;
    clientConfig->MaxResponseDelay = 4s;
    clientConfig->MaxEagerRequestBytes = 128_KB;
    clientConfig->MaxEagerResponseBytes = 512;

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);
    client->Start();
    Y_DEFER
    {
        client->Stop();
    };

    testContext->PostSend = [&](ibv_qp* qp, ibv_send_wr* wr)
    {
        Y_UNUSED(qp);

        auto guard = Guard(testContext->CompletionLock);

        switch (wr->opcode) {
            case IBV_WR_BIND_MW:
                bound++;
                break;

            case IBV_WR_LOCAL_INV:
                invalidated++;
                break;

            default: {
                const auto* msg = reinterpret_cast<const TRequestMessage*>(
                    wr->sg_list[0].addr);
                sentSges = wr->num_sge;
                sentOut = msg->Out;
                testContext->ReqIds.push_back(msg->ReqId);
            }
        }

        testContext->SendEvents.push_back(new ibv_send_wr(*wr));
        testContext->CompletionHandle.Set();
    };

    testContext->DestroyMemoryWindow = [&](ibv_mw* mw)
    {
        Y_UNUSED(mw);
        destroyed++;
    };

    auto endpoint = client->StartEndpoint("::", 10020).ExtractValueSync();

    struct TResponse: IClientRequestHandler
    {
        ui32 Status = 0;
        TManualEvent Received;

        void HandleResponse(
            TClientRequestPtr req,
            ui32 status,
            size_t responseBytes) override
        {
            Y_UNUSED(req);
            Y_UNUSED(responseBytes);

            Status = status;
            Received.Signal();
        }
    };

    auto counters = GetClientCounters(monitoring);

    for (const auto& testCase: testCases) {
        bound = 0;
        invalidated = 0;
        destroyed = 0;

        auto response = std::make_shared<TResponse>();

        auto request = endpoint->AllocateRequest(
            response,
            std::make_unique<TNullContext>(),
            testCase.RequestBytes,
            testCase.ResponseBytes);
        ASSERT_FALSE(HasError(request.GetError()));

        endpoint->SendRequest(
            request.ExtractResult(),
            MakeIntrusive<TCallContextBase>(0u));

        while (true) {
            auto guard = Guard(testContext->CompletionLock);

            if (testContext->RecvEvents && testContext->ReqIds) {
                auto* recv = testContext->RecvEvents.front();
                auto* responseMsg =
                    reinterpret_cast<TResponseMessage*>(recv->sg_list[0].addr);
                Zero(*responseMsg);
                InitMessageHeader(responseMsg);
                responseMsg->ReqId = testContext->ReqIds.front();

                testContext->ReqIds.pop_front();
                testContext->RecvEvents.pop_front();
                testContext->ProcessedRecvEvents.push_back(recv);
                testContext->CompletionHandle.Set();
                break;
            }
        }

        ASSERT_TRUE(
            response->Received.WaitT(clientConfig->MaxResponseDelay + 1s));
        // request duration is measured against the wall clock, so it can
        // legitimately time out if the process stalls
        if (response->Status != RDMA_PROTO_OK) {
            continue;
        }

        const int windows = !testCase.EagerRequest + !testCase.EagerResponse;
        ASSERT_EQ(windows, bound.load());
        ASSERT_EQ(windows, invalidated.load());
        ASSERT_EQ(0, destroyed.load());

        with_lock (testContext->CompletionLock) {
            ASSERT_EQ(testCase.EagerRequest ? 2 : 1, sentSges);

            if (testCase.EagerResponse) {
                // nothing is exposed to the server, and the response may
                // take the whole buffer as long as it stays an eager one
                ASSERT_EQ(0u, sentOut.Address);
                ASSERT_EQ(0u, sentOut.RKey);
                ASSERT_EQ(clientConfig->MaxEagerResponseBytes, sentOut.Length);
            } else {
                ASSERT_NE(0u, sentOut.Address);
                ASSERT_LE(testCase.ResponseBytes, sentOut.Length);
            }
        }

        const auto deadline = TInstant::Now() + TDuration::Seconds(5);
        while (TInstant::Now() < deadline &&
               (counters->GetCounter("ActiveBinds")->Val() != 0 ||
                counters->GetCounter("QueuedInvalidations")->Val() != 0 ||
                counters->GetCounter("ActiveInvalidations")->Val() != 0 ||
                counters->GetCounter("MemoryWindows")->Val() != 0))
        {
            SpinLockPause();
        }
        ASSERT_EQ(0, counters->GetCounter("ActiveBinds")->Val());
        ASSERT_EQ(0, counters->GetCounter("QueuedInvalidations")->Val());
        ASSERT_EQ(0, counters->GetCounter("ActiveInvalidations")->Val());
        ASSERT_EQ(0, counters->GetCounter("MemoryWindows")->Val());
    }

    ASSERT_EQ(0, counters->GetCounter("Errors")->Val());
}

TEST(TRdmaClientTest, ShouldNotConnectWithoutBuffersForEagerResponses)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();

    // CreateQP, HandleConnect and RegisterMemoryRegion are called from the
    // same thread
    bool accepted = false;
    std::atomic<int> connectAttempts = 0;

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();
    clientConfig->MaxReconnectDelay = 5s;
    clientConfig->MaxEagerResponseBytes = 128;

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);

    client->Start();
    Y_DEFER
    {
        client->Stop();
    };

    testContext->CreateQP = [&](rdma_cm_id* id, ibv_qp_init_attr* attr)
    {
        Y_UNUSED(id);
        Y_UNUSED(attr);
        accepted = false;
    };

    testContext->HandleConnect = [&](auto* id, auto* param)
    {
        Y_UNUSED(param);
        ++connectAttempts;
        accepted = true;

        const auto acceptMessage =
            MakeAcceptMessage(TString("\x02\x80\x00\x00\x00", 5));
        NVerbs::EnqueueAcceptEvent(
            testContext,
            id,
            acceptMessage.data(),
            acceptMessage.size());
    };

    // the buffers for eager responses are the only ones registered after
    // the accept message
    testContext->RegisterMemoryRegion =
        [&](ibv_pd* pd, void* addr, size_t length, int flags)
    {
        Y_UNUSED(pd);
        Y_UNUSED(addr);
        Y_UNUSED(length);
        Y_UNUSED(flags);

        if (accepted) {
            STORAGE_THROW_SERVICE_ERROR(ENOMEM) << "ibv_reg_mr error";
        }
    };

    auto handler = std::make_shared<TTestEndpointHandler>();

    auto result = client->StartEndpoint("::", 10020, handler);
    ASSERT_FALSE(HasError(result));

    while (connectAttempts.load() < 2) {
        SpinLockPause();
    }

    for (const auto& event: handler->GetEvents()) {
        ASSERT_EQ("unavailable", event);
    }
    ASSERT_LE(
        1,
        GetClientCounters(monitoring)->GetCounter("Errors")->Val());
}

TEST(TRdmaClientTest, ShouldDisconnectOnCutOptionInAcceptMessage)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();

    std::atomic<int> connectAttempts = 0;

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();
    clientConfig->MaxReconnectDelay = 5s;
    clientConfig->MaxEagerResponseBytes = 128;

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);

    client->Start();
    Y_DEFER
    {
        client->Stop();
    };

    testContext->HandleConnect = [&](auto* id, auto* param)
    {
        Y_UNUSED(param);
        ++connectAttempts;

        // a flag and three bytes of the limit
        const auto acceptMessage =
            MakeAcceptMessage(TString("\x02\x80\x00\x00", 4));
        NVerbs::EnqueueAcceptEvent(
            testContext,
            id,
            acceptMessage.data(),
            acceptMessage.size());
    };

    try {
        client->StartEndpoint("::", 10020).ExtractValueSync();
        FAIL() << "expected exception";
    } catch (const TServiceError& e) {
        ASSERT_EQ(E_RDMA_UNAVAILABLE, e.GetCode()) << e.GetMessage();
    }

    ASSERT_GE(connectAttempts.load(), 1);
}

// sends and aborts a request, makes two full circles of request ids with a
// late response to the aborted request in between and counts how many times
// its id is used again
void CountReusesOfAbortedRequestId(
    ui32 maxEagerResponseBytes,
    size_t reusesBeforeResponse,
    size_t reusesAfterResponse)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();
    testContext->AllowConnect = true;

    std::atomic<ui32> abortedReqId = 0;
    std::atomic<size_t> reuses = 0;
    std::atomic<size_t> completed = 0;
    std::atomic<size_t> failed = 0;

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();
    clientConfig->QueueSize = 128;
    clientConfig->MaxEagerResponseBytes = maxEagerResponseBytes;

    auto logging = CreateLoggingService("console");

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);
    client->Start();
    Y_DEFER
    {
        client->Stop();
    };

    auto endpoint = client->StartEndpoint("::", 10020).ExtractValueSync();

    testContext->PostSend = [&](ibv_qp* qp, ibv_send_wr* wr)
    {
        const auto* msg =
            reinterpret_cast<const TRequestMessage*>(wr->sg_list[0].addr);
        if (msg->ReqId == abortedReqId.load()) {
            ++reuses;
        }
        PostSend<TRequestMessage>(testContext, qp, wr);
    };

    auto handler = std::make_shared<TClientHandler>();

    auto send = [&]
    {
        auto ctx = std::make_unique<TRequestContext>();
        ctx->Handler = [&](TStringBuf, TStringBuf, ui32 status, size_t)
        {
            if (status == RDMA_PROTO_OK) {
                ++completed;
            } else {
                ++failed;
            }
        };

        auto request =
            endpoint->AllocateRequest(handler, std::move(ctx), 16, 16);
        Y_ABORT_UNLESS(!HasError(request));

        return endpoint->SendRequest(
            request.ExtractResult(),
            MakeIntrusive<TCallContextBase>(0u));
    };

    // completes a posted recv WR with a response to the given request
    auto respond = [&](ibv_recv_wr* recv, ui32 reqId)
    {
        auto* responseMsg =
            reinterpret_cast<TResponseMessage*>(recv->sg_list[0].addr);
        Zero(*responseMsg);
        InitMessageHeader(responseMsg);
        responseMsg->ReqId = reqId;

        testContext->ProcessedRecvEvents.push_back(recv);
        testContext->CompletionHandle.Set();
    };

    // the request is sent and aborted, there is no response to it so far

    const ui64 clientReqId = send();

    ui32 reqId = 0;
    while (!reqId) {
        with_lock (testContext->CompletionLock) {
            if (testContext->ReqIds) {
                reqId = testContext->ReqIds.front();
                testContext->ReqIds.pop_front();
            }
        }
    }

    endpoint->CancelRequest(clientReqId);
    while (failed.load() != 1) {
        SpinLockPause();
    }
    abortedReqId = reqId;

    auto execute = [&](size_t count)
    {
        const size_t done = completed.load();

        for (size_t sent = 0; sent < count;) {
            const size_t batch = Min<size_t>(100, count - sent);
            for (size_t i = 0; i < batch; ++i) {
                send();
            }
            sent += batch;

            while (completed.load() != done + sent) {
                with_lock (testContext->CompletionLock) {
                    while (testContext->RecvEvents && testContext->ReqIds) {
                        auto* recv = testContext->RecvEvents.front();
                        testContext->RecvEvents.pop_front();

                        respond(recv, testContext->ReqIds.front());
                        testContext->ReqIds.pop_front();
                    }
                }
                SpinLockPause();
            }
        }
    };

    execute(RDMA_MAX_REQID + 100);
    ASSERT_EQ(reusesBeforeResponse, reuses.load());

    // the late response arrives
    while (true) {
        auto guard = Guard(testContext->CompletionLock);
        if (testContext->RecvEvents) {
            auto* recv = testContext->RecvEvents.front();
            testContext->RecvEvents.pop_front();

            respond(recv, reqId);
            break;
        }
    }

    execute(RDMA_MAX_REQID + 100);
    ASSERT_EQ(reusesAfterResponse, reuses.load());

    ASSERT_EQ(1u, failed.load());
    ASSERT_EQ(0, GetClientCounters(monitoring)->GetCounter("Errors")->Val());
}

TEST(TRdmaClientTest, ShouldNotReuseIdOfAbortedRequestUntilItsResponse)
{
    CountReusesOfAbortedRequestId(
        128,   // maxEagerResponseBytes
        0,     // reusesBeforeResponse
        1);    // reusesAfterResponse
}

TEST(TRdmaClientTest, ShouldReuseIdOfAbortedRequestWithoutEagerResponses)
{
    CountReusesOfAbortedRequestId(
        0,    // maxEagerResponseBytes
        1,    // reusesBeforeResponse
        2);   // reusesAfterResponse
}

// sends and aborts more requests than the number of ids that can wait for a
// response
void AbortTooManyRequests(ui32 maxEagerResponseBytes, bool disconnected)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();
    testContext->AllowConnect = true;

    std::atomic<size_t> posted = 0;
    std::atomic<size_t> failed = 0;

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();
    clientConfig->QueueSize = 128;
    clientConfig->MaxEagerResponseBytes = maxEagerResponseBytes;

    auto logging = CreateLoggingService("console");

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);
    client->Start();
    Y_DEFER
    {
        client->Stop();
    };

    auto endpointHandler = std::make_shared<TTestEndpointHandler>();

    auto result = client->StartEndpoint("::", 10020, endpointHandler);
    ASSERT_FALSE(HasError(result));

    while (endpointHandler->GetEvents().empty()) {
        SpinLockPause();
    }
    ASSERT_EQ("connected", endpointHandler->GetEvents()[0]);

    auto endpoint = result.ExtractResult();

    testContext->PostSend = [&](ibv_qp* qp, ibv_send_wr* wr)
    {
        PostSend<TRequestMessage>(testContext, qp, wr);
        ++posted;
    };

    auto handler = std::make_shared<TClientHandler>();

    // requests are sent and aborted, there are no responses to them
    size_t aborted = 0;
    while (aborted <= RDMA_MAX_REQID / 2) {
        const size_t batch = 100;

        TVector<ui64> clientReqIds;
        for (size_t i = 0; i < batch; ++i) {
            auto ctx = std::make_unique<TRequestContext>();
            ctx->Handler = [&](TStringBuf, TStringBuf, ui32, size_t)
            {
                ++failed;
            };

            auto request =
                endpoint->AllocateRequest(handler, std::move(ctx), 16, 16);
            ASSERT_FALSE(HasError(request.GetError()));

            clientReqIds.push_back(endpoint->SendRequest(
                request.ExtractResult(),
                MakeIntrusive<TCallContextBase>(0u)));
        }

        while (posted.load() != aborted + batch) {
            SpinLockPause();
        }

        for (const ui64 clientReqId: clientReqIds) {
            endpoint->CancelRequest(clientReqId);
        }

        aborted += batch;
        while (failed.load() != aborted) {
            SpinLockPause();
        }
    }

    auto errors = GetClientCounters(monitoring)->GetCounter("Errors");

    if (!disconnected) {
        // the limit is checked before a request is aborted
        ASSERT_EQ(0, errors->Val());
        ASSERT_EQ(1u, endpointHandler->GetEvents().size());
        return;
    }

    while (endpointHandler->GetEvents().size() == 1) {
        SpinLockPause();
    }

    ASSERT_EQ("disconnected", endpointHandler->GetEvents()[1]);
    // it is reported once, not for every request aborted after that
    ASSERT_EQ(1, errors->Val());
}

TEST(TRdmaClientTest, ShouldDisconnectOnTooManyAbortedRequests)
{
    AbortTooManyRequests(
        128,     // maxEagerResponseBytes
        true);   // disconnected
}

TEST(TRdmaClientTest, ShouldNotLimitAbortedRequestsWithoutEagerResponses)
{
    AbortTooManyRequests(
        0,        // maxEagerResponseBytes
        false);   // disconnected
}

TEST(TRdmaClientTest, ShouldNotKeepIdsOfRequestsAbortedOnDisconnect)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();
    testContext->AllowConnect = true;

    std::atomic<size_t> failed = 0;

    auto verbs = NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto clientConfig = std::make_shared<TClientConfig>();
    clientConfig->QueueSize = 128;
    clientConfig->MaxEagerResponseBytes = 128;

    auto logging = CreateLoggingService("console");

    auto client = CreateTestClient(verbs, logging, monitoring, clientConfig);
    client->Start();
    Y_DEFER
    {
        client->Stop();
    };

    auto endpoint = client->StartEndpoint("::", 10020).ExtractValueSync();

    testContext->PostSend = [&](ibv_qp* qp, ibv_send_wr* wr)
    {
        PostSend<TRequestMessage>(testContext, qp, wr);
    };

    auto handler = std::make_shared<TClientHandler>();

    // more requests than the number of ids that can wait for a response
    const size_t requests = RDMA_MAX_REQID / 2 + 100;

    for (size_t i = 0; i < requests; ++i) {
        auto ctx = std::make_unique<TRequestContext>();
        ctx->Handler = [&](TStringBuf, TStringBuf, ui32, size_t)
        {
            ++failed;
        };

        auto request = endpoint->AllocateRequest(handler, std::move(ctx), 0, 0);
        ASSERT_FALSE(HasError(request.GetError()));

        endpoint->SendRequest(
            request.ExtractResult(),
            MakeIntrusive<TCallContextBase>(0u));
    }

    while (true) {
        auto guard = Guard(testContext->CompletionLock);
        if (testContext->ReqIds.size() == requests) {
            break;
        }
    }

    // there are no responses, the requests are aborted with the connection
    Disconnect(testContext);

    while (failed.load() != requests) {
        SpinLockPause();
    }

    ASSERT_EQ(0, GetClientCounters(monitoring)->GetCounter("Errors")->Val());
}

}   // namespace NCloud::NStorage::NRdma
