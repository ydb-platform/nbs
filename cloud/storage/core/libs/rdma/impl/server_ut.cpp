#include "server.h"

#include "client.h"
#include "test_verbs.h"

#include <cloud/storage/core/libs/rdma/iface/protocol.h>

#include <cloud/storage/core/libs/common/context.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>
#include <cloud/storage/core/libs/diagnostics/monitoring.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/testing/gtest/gtest.h>

#include <util/datetime/base.h>
#include <util/generic/maybe.h>
#include <util/generic/scope.h>
#include <util/generic/set.h>
#include <util/stream/printf.h>
#include <util/system/mutex.h>

#include <array>
#include <atomic>
#include <cstring>
#include <thread>

namespace NCloud::NStorage::NRdma {

////////////////////////////////////////////////////////////////////////////////

NMonitoring::TDynamicCountersPtr GetServerCounters(
    const IMonitoringServicePtr& monitoring)
{
    return monitoring->GetCounters()
        ->GetSubgroup("counters", "rdma")
        ->GetSubgroup("component", "server");
}

IServerPtr CreateTestServer(
    NVerbs::IVerbsPtr verbs,
    const ILoggingServicePtr& logging,
    const IMonitoringServicePtr& monitoring,
    TServerConfigPtr config)
{
    return CreateServer(
        std::move(verbs),
        TObservabilityProvider(
            logging,
            monitoring,
            "RDMA_TEST",
            "rdma",
            "server"),
        std::move(config));
}

////////////////////////////////////////////////////////////////////////////////

struct TClientHandler
    : IClientRequestHandler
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

struct TServerHandler
    : IServerHandler
{
    TCallContextBasePtr CreateCallContext() override
    {
        return MakeIntrusive<TCallContextBase>(ui64{0});
    }

    void HandleRequest(
        void* context,
        TCallContextBasePtr callContext,
        TStringBuf in,
        TStringBuf out) override
    {
        Y_UNUSED(context);
        Y_UNUSED(callContext);
        Y_UNUSED(in);
        Y_UNUSED(out);
    }
};

struct TDelayedServerHandler final
    : IServerHandler
{
    NThreading::TPromise<void> RequestReceived =
        NThreading::NewPromise<void>();

    void* Context = nullptr;
    TStringBuf Out;

    TCallContextBasePtr CreateCallContext() override
    {
        return MakeIntrusive<TCallContextBase>(ui64{0});
    }

    void HandleRequest(
        void* context,
        TCallContextBasePtr callContext,
        TStringBuf in,
        TStringBuf out) override
    {
        Y_UNUSED(callContext);
        Y_UNUSED(in);

        Context = context;
        Out = out;
        RequestReceived.SetValue();
    }
};

struct TEndpointHandler final: IServerEndpointHandler
{
    using TConnect =
        std::function<TResultOrError<TServerConnection>(TStringBuf)>;

    const TConnect Connect;

    explicit TEndpointHandler(TConnect connect)
        : Connect(std::move(connect))
    {}

    TResultOrError<TServerConnection> HandleConnect(
        TStringBuf externalData) override
    {
        return Connect(externalData);
    }
};

struct TConnectionHandler final: IServerConnectionHandler
{
    NThreading::TPromise<void> Connected = NThreading::NewPromise<void>();
    NThreading::TPromise<void> Disconnected = NThreading::NewPromise<void>();

    void HandleConnected() override
    {
        Connected.SetValue();
    }

    void HandleDisconnected() override
    {
        Disconnected.SetValue();
    }
};

void WaitForActiveRecv(const IMonitoringServicePtr& monitoring, ui32 count)
{
    auto activeRecv = GetServerCounters(monitoring)->GetCounter("ActiveRecv");

    const auto deadline = TInstant::Now() + TDuration::Seconds(30);
    while (activeRecv->Val() != count) {
        ASSERT_LT(TInstant::Now(), deadline);
        SpinLockPause();
    }
}

// DestroyId doesn't free anything, just fills rdma_cm_id with FF's
bool IsDestroyed(const rdma_cm_id* id)
{
    rdma_cm_id reference;
    memset(&reference, 0xFF, sizeof(rdma_cm_id));
    return memcmp(&reference, id, sizeof(rdma_cm_id)) == 0;
}

TString MakeConnectMessage(TStringBuf options)
{
    TConnectMessage message = {};
    InitMessageHeader(&message);
    message.SendQueueSize = 10;
    message.RecvQueueSize = 10;
    message.MaxBufferSize = 4_MB + 4_KB;

    TString result(reinterpret_cast<const char*>(&message), sizeof(message));
    result += options;
    return result;
}

TString MakeExternalDataOption(TStringBuf externalData)
{
    char buffer[RDMA_MAX_CONNECT_PRIVATE_SIZE];
    TOptionWriter options(buffer, sizeof(buffer));
    options.WriteData(RDMA_CONNECT_OPTION_EXTERNAL_DATA, externalData);
    return TString(buffer, options.Size());
}

TString MakeEagerResponseBytesOption(ui32 bytes)
{
    char buffer[RDMA_MAX_CONNECT_PRIVATE_SIZE];
    TOptionWriter options(buffer, sizeof(buffer));
    options.WriteValue(RDMA_CONNECT_OPTION_EAGER_RESPONSE_BYTES, bytes);
    return TString(buffer, options.Size());
}

////////////////////////////////////////////////////////////////////////////////

TEST(TRdmaServerTest, ShouldStartEndpoint)
{
    auto verbs =
        NVerbs::CreateTestVerbs(MakeIntrusive<NVerbs::TTestContext>());
    auto monitoring = CreateMonitoringServiceStub();
    auto serverConfig = std::make_shared<TServerConfig>();
    auto clientConfig = std::make_shared<TClientConfig>();

    auto logging = CreateLoggingService(
        "console",
        TLogSettings{TLOG_RESOURCES});

    auto server = CreateTestServer(
        verbs,
        logging,
        monitoring,
        serverConfig);

    server->Start();

    auto serverEndpoint = server->StartEndpoint(
        "::",
        10020,
        std::make_shared<TServerHandler>());

    server->Stop();
}

TEST(TRdmaServerTest, ShouldStartEndpointWithToS)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();
    auto verbs =
        NVerbs::CreateTestVerbs(testContext);
    auto monitoring = CreateMonitoringServiceStub();
    auto serverConfig = std::make_shared<TServerConfig>();
    auto clientConfig = std::make_shared<TClientConfig>();
    serverConfig->IpTypeOfService = 42;
    ASSERT_NE(42, testContext->ToS);

    auto logging = CreateLoggingService(
        "console",
        TLogSettings{TLOG_RESOURCES});

    auto server = CreateTestServer(
        verbs,
        logging,
        monitoring,
        serverConfig);

    server->Start();

    auto serverEndpoint = server->StartEndpoint(
        "::",
        10020,
        std::make_shared<TServerHandler>());
    ASSERT_EQ(42, testContext->ToS);

    server->Stop();
}

TEST(TRdmaServerTest, ShouldUseConfiguredQpParamsOnAcceptAndSetupQp)
{
    auto testContext = MakeIntrusive<NVerbs::TTestContext>();
    auto verbs = NVerbs::CreateTestVerbs(testContext);

    auto monitoring = CreateMonitoringServiceStub();
    auto serverConfig = std::make_shared<TServerConfig>();
    serverConfig->QpRetryCount = 2;
    serverConfig->QpRnrRetryCount = 4;
    serverConfig->QpTimeout = 6;
    serverConfig->QpMinRnrTimer = 8;

    std::atomic<bool> acceptCalled = false;
    std::atomic<int> acceptRetryCount = -1;
    std::atomic<int> acceptRnrRetryCount = -1;
    std::atomic<bool> modifyCalled = false;
    std::atomic<bool> ackTimeoutCalled = false;

    testContext->HandleAccept = [&](rdma_cm_id* id, rdma_conn_param* param)
    {
        Y_UNUSED(id);
        acceptRetryCount.store(param->retry_count);
        acceptRnrRetryCount.store(param->rnr_retry_count);
        acceptCalled.store(true);
    };

    testContext->ModifyQP = [&](ibv_qp* qp, ibv_qp_attr* attr, int mask)
    {
        Y_UNUSED(qp);

        if ((mask & IBV_QP_STATE) && attr->qp_state == IBV_QPS_ERR) {
            NVerbs::Flush(testContext);
            return;
        }

        EXPECT_EQ(IBV_QP_MIN_RNR_TIMER, mask);
        EXPECT_EQ(serverConfig->QpMinRnrTimer, attr->min_rnr_timer);

        modifyCalled.store(true);
    };

    testContext->SetAckTimeout = [&](rdma_cm_id* id, ui8 timeout)
    {
        Y_UNUSED(id);

        EXPECT_EQ(serverConfig->QpTimeout, timeout);
        EXPECT_FALSE(acceptCalled.load());

        ackTimeoutCalled.store(true);
    };

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto server = CreateTestServer(verbs, logging, monitoring, serverConfig);
    server->Start();
    Y_DEFER
    {
        server->Stop();
    };

    auto endpoint =
        server->StartEndpoint("::", 10020, std::make_shared<TServerHandler>());
    Y_UNUSED(endpoint);

    NVerbs::CreateConnection(testContext);

    while (!acceptCalled.load() || !modifyCalled.load()) {
        SpinLockPause();
    }

    ASSERT_TRUE(acceptCalled.load());
    ASSERT_EQ(serverConfig->QpRetryCount, acceptRetryCount.load());
    ASSERT_EQ(serverConfig->QpRnrRetryCount, acceptRnrRetryCount.load());

    ASSERT_TRUE(modifyCalled.load());
    ASSERT_TRUE(ackTimeoutCalled.load());
}

TEST(TRdmaServerTest, StartEndpointShouldNotThrow)
{
    auto context = MakeIntrusive<NVerbs::TTestContext>();

    context->Listen = [](rdma_cm_id* id, int backlog) {
        Y_UNUSED(id);
        Y_UNUSED(backlog);

        STORAGE_THROW_SERVICE_ERROR(ENODEV)
            << "rdma_listen error: No such device";
    };

    auto verbs = NVerbs::CreateTestVerbs(std::move(context));
    auto monitoring = CreateMonitoringServiceStub();
    auto serverConfig = std::make_shared<TServerConfig>();
    auto clientConfig = std::make_shared<TClientConfig>();

    auto logging = CreateLoggingService(
        "console",
        TLogSettings{TLOG_RESOURCES});

    auto server = CreateTestServer(
        verbs,
        logging,
        monitoring,
        serverConfig);

    server->Start();

    try {
        auto serverEndpoint = server->StartEndpoint(
            "::",
            10020,
            std::make_shared<TServerHandler>());

    } catch (...) {
        FAIL() << "should not throw";
    }

    server->Stop();
}

TEST(TRdmaServerTest, ShouldHandleSessionError)
{
    NThreading::TPromise<void> done = NThreading::NewPromise<void>();
    auto context = MakeIntrusive<NVerbs::TTestContext>();

    context->CreateQP = [](rdma_cm_id* id, ibv_qp_init_attr* attr) {
        Y_UNUSED(id);
        Y_UNUSED(attr);
        STORAGE_THROW_SERVICE_ERROR(MAKE_SYSTEM_ERROR(EINVAL));
    };

    context->DestroyQP = [](rdma_cm_id* id) {
        if (id->qp == nullptr) {
            STORAGE_THROW_SERVICE_ERROR(MAKE_SYSTEM_ERROR(EINVAL));
        }
    };

    context->Reject = [&](rdma_cm_id* id, const void* data, ui8 size) {
        Y_UNUSED(data);
        Y_UNUSED(size);

        // TestRdmaDestroyId doesn't free anything, just fills rdma_cm_id
        // with FF's
        rdma_cm_id reference;
        memset(&reference, 0xFF, sizeof(rdma_cm_id));

        // make sure rdma_destroy_id hasn't been called before Reject
        ASSERT_NE(
            0,
            memcmp(
                reinterpret_cast<void*>(&reference),
                reinterpret_cast<void*>(id),
                sizeof(rdma_cm_id)));

        done.SetValue();
    };

    auto verbs = NVerbs::CreateTestVerbs(context);
    auto monitoring = CreateMonitoringServiceStub();
    auto serverConfig = std::make_shared<TServerConfig>();

    auto logging = CreateLoggingService(
        "console",
        TLogSettings{TLOG_RESOURCES});

    auto server = CreateTestServer(
        verbs,
        logging,
        monitoring,
        serverConfig);

    server->Start();

    auto serverEndpoint = server->StartEndpoint(
        "::",
        10020,
        std::make_shared<TServerHandler>());

    NVerbs::CreateConnection(context);

    done.GetFuture().Wait();
    server->Stop();
}

TEST(TRdmaServerTest, ShouldDestroyConnectionsBeforeEventChannel)
{
    auto context = MakeIntrusive<NVerbs::TTestContext>();

    context->ModifyQP = [&](ibv_qp* qp, ibv_qp_attr* attr, int mask)
    {
        Y_UNUSED(qp);

        if (!((mask & IBV_QP_STATE) && attr->qp_state == IBV_QPS_ERR)) {
            return;
        }
        NVerbs::Flush(context);
    };

    bool listenerDestroyed = false;
    bool eventChannelDestroyed = false;
    bool listenerDestroyedFirst = false;
    bool sessionDestroyedFirst = false;

    context->DestroyConnection = [&](rdma_cm_id* id) {
        Y_UNUSED(id);
        listenerDestroyed = true;
    };

    context->DestroyEventChannel = [&] {
        // DestroyId fills rdma_cm_id with FF's
        rdma_cm_id reference;
        memset(&reference, 0xFF, sizeof(rdma_cm_id));

        eventChannelDestroyed = true;
        listenerDestroyedFirst = listenerDestroyed;
        sessionDestroyedFirst =
            0 == memcmp(
                     reinterpret_cast<void*>(&reference),
                     reinterpret_cast<void*>(
                         context->ClientConnections.front().get()),
                     sizeof(rdma_cm_id));
    };

    auto verbs = NVerbs::CreateTestVerbs(context);
    auto monitoring = CreateMonitoringServiceStub();
    auto serverConfig = std::make_shared<TServerConfig>();

    auto logging = CreateLoggingService(
        "console",
        TLogSettings{TLOG_RESOURCES});

    auto server = CreateTestServer(
        verbs,
        logging,
        monitoring,
        serverConfig);

    server->Start();

    auto serverEndpoint = server->StartEndpoint(
        "::",
        10020,
        std::make_shared<TServerHandler>());
    ASSERT_TRUE(serverEndpoint);

    NVerbs::CreateConnection(context);

    // wait for session to initialize
    ASSERT_NO_FATAL_FAILURE(
        WaitForActiveRecv(monitoring, serverConfig->RecvQueueSize));

    server->Stop();

    ASSERT_TRUE(eventChannelDestroyed);
    ASSERT_TRUE(listenerDestroyedFirst);
    ASSERT_TRUE(sessionDestroyedFirst);
}

TEST(TRdmaServerTest, ShouldDisconnectSessionsBeforeFlushOnStop)
{
    auto context = MakeIntrusive<NVerbs::TTestContext>();

    bool disconnectedBeforeFlush = false;

    context->ModifyQP = [&](ibv_qp* qp, ibv_qp_attr* attr, int mask)
    {
        Y_UNUSED(qp);

        if (!((mask & IBV_QP_STATE) && attr->qp_state == IBV_QPS_ERR)) {
            return;
        }

        // TTestVerbs::Disconnect enqueues RDMA_CM_EVENT_DISCONNECTED
        with_lock (context->ConnectionLock) {
            for (const auto& event: context->ConnectionEvents) {
                if (event->event == RDMA_CM_EVENT_DISCONNECTED &&
                    event->id == context->ClientConnections.front().get())
                {
                    disconnectedBeforeFlush = true;
                }
            }
        }

        NVerbs::Flush(context);
    };

    auto verbs = NVerbs::CreateTestVerbs(context);
    auto monitoring = CreateMonitoringServiceStub();
    auto serverConfig = std::make_shared<TServerConfig>();

    auto logging = CreateLoggingService(
        "console",
        TLogSettings{TLOG_RESOURCES});

    auto server = CreateTestServer(
        verbs,
        logging,
        monitoring,
        serverConfig);

    server->Start();

    auto serverEndpoint = server->StartEndpoint(
        "::",
        10020,
        std::make_shared<TServerHandler>());
    ASSERT_TRUE(serverEndpoint);

    NVerbs::CreateConnection(context);

    // wait for session to initialize
    ASSERT_NO_FATAL_FAILURE(
        WaitForActiveRecv(monitoring, serverConfig->RecvQueueSize));

    server->Stop();

    ASSERT_TRUE(disconnectedBeforeFlush);
}

TEST(TRdmaServerTest, ShouldHandleErrors)
{
    auto context = MakeIntrusive<NVerbs::TTestContext>();

    context->ModifyQP = [&](ibv_qp* qp, ibv_qp_attr* attr, int mask)
    {
        Y_UNUSED(qp);

        if (!((mask & IBV_QP_STATE) && attr->qp_state == IBV_QPS_ERR)) {
            return;
        }
        NVerbs::Flush(context);
    };

    auto verbs = NVerbs::CreateTestVerbs(context);
    auto monitoring = CreateMonitoringServiceStub();
    auto serverConfig = std::make_shared<TServerConfig>();

    auto logging = CreateLoggingService(
        "console",
        TLogSettings{TLOG_RESOURCES});

    auto server = CreateTestServer(
        verbs,
        logging,
        monitoring,
        serverConfig);

    server->Start();
    Y_DEFER {
        server->Stop();
    };

    auto endpoint = server
        ->StartEndpoint(
            "::",
            10020,
            std::make_shared<TServerHandler>());

    context->PostSend = [&](ibv_qp* qp, ibv_send_wr* wr) {
        PostSend<TResponseMessage>(context, qp, wr);
    };

    // emulate client connection

    NVerbs::CreateConnection(context);

    auto counters = GetServerCounters(monitoring);
    auto activeRecv = counters->GetCounter("ActiveRecv");
    auto abortedRequests = counters->GetCounter("AbortedRequests");
    auto activeRequests = counters->GetCounter("ActiveRequests");
    auto errors = counters->GetCounter("Errors");

    // wait for session to initialize
    while (activeRecv->Val() != serverConfig->QueueSize) {
        SpinLockPause();
    }

    // emulate exchange with the client

    ibv_recv_wr badWr{};
    badWr.wr_id = Max<ui64>();
    TVector<ibv_recv_wr*> recv;

    with_lock(context->CompletionLock) {
        recv.push_back(&badWr);
        context->ProcessedRecvEvents.push_back(&badWr);

        for (size_t i = 0; i < 4; i++) {
            auto* wr = context->RecvEvents.back();
            context->RecvEvents.pop_back();
            context->ProcessedRecvEvents.push_back(wr);
            recv.push_back(wr);
        }
        context->HandleCompletionEvent = [&](ibv_wc* wc) {
            // bad id, good opcode
            if (wc->wr_id == badWr.wr_id) {
                return;
            }
            // good id, good opcode, error status
            if (wc->wr_id == recv[1]->wr_id) {
                wc->status = IBV_WC_RETRY_EXC_ERR;
                return;
            }
            // good id, bad opcode
            if (wc->wr_id == recv[2]->wr_id) {
                wc->opcode = IBV_WC_RECV_RDMA_WITH_IMM;
                return;
            }
            // good id and opcode, success status, good message
            if (wc->wr_id == recv[3]->wr_id) {
                auto* msg = reinterpret_cast<TRequestMessage*>(recv[3]->sg_list[0].addr);
                InitMessageHeader(msg);
                msg->In.Length = 4096;
                return;
            }
            // fail all reads
            if (wc->opcode == IBV_WC_RDMA_READ) {
                wc->status = IBV_WC_GENERAL_ERR;
                return;
            }
            // good id and opcode, success status, bad message
        };
        context->CompletionHandle.Set();
    }

    // wait for values reflecting specific code paths that should be taken
    // to handle completions above
    while (errors->Val() != 5 || activeRecv->Val() != 8 ||
           abortedRequests->Val() != 1 || activeRequests->Val() != 0)
    {
        SpinLockPause();
    }
}

TEST(TRdmaServerTest, ShouldBoundErrorResponsesByClientBuffer)
{
    auto context = MakeIntrusive<NVerbs::TTestContext>();

    struct TCapturingHandler final
        : IServerHandler
    {
        std::atomic<void*> Context{nullptr};

        TCallContextBasePtr CreateCallContext() override
        {
            return MakeIntrusive<TCallContextBase>(ui64{0});
        }

        void HandleRequest(
            void* requestContext,
            TCallContextBasePtr callContext,
            TStringBuf in,
            TStringBuf out) override
        {
            Y_UNUSED(callContext);
            Y_UNUSED(in);
            Y_UNUSED(out);

            Context = requestContext;
        }
    };

    context->ModifyQP = [&](ibv_qp* qp, ibv_qp_attr* attr, int mask)
    {
        Y_UNUSED(qp);
        if ((mask & IBV_QP_STATE) && attr->qp_state == IBV_QPS_ERR) {
            NVerbs::Flush(context);
        }
    };

    std::atomic<size_t> writes{0};
    std::atomic<ui32> writeBytes{0};
    std::atomic<size_t> responses{0};
    std::atomic<ui32> responseStatus{0};
    std::atomic<ui32> responseBytes{0};

    context->PostSend = [&](ibv_qp* qp, ibv_send_wr* wr)
    {
        if (wr->opcode == IBV_WR_RDMA_WRITE) {
            writeBytes = wr->sg_list[0].length;
            ++writes;
        } else if (wr->opcode == IBV_WR_SEND) {
            const auto* msg =
                reinterpret_cast<const TResponseMessage*>(wr->sg_list[0].addr);
            responseStatus = msg->Status;
            responseBytes = msg->ResponseBytes;
            ++responses;
        }
        PostSend<TResponseMessage>(context, qp, wr);
    };

    auto verbs = NVerbs::CreateTestVerbs(context);
    auto monitoring = CreateMonitoringServiceStub();
    auto serverConfig = std::make_shared<TServerConfig>();

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto server = CreateTestServer(verbs, logging, monitoring, serverConfig);
    server->Start();
    Y_DEFER {
        server->Stop();
    };

    auto handler = std::make_shared<TCapturingHandler>();
    auto endpoint = server->StartEndpoint("::", 10020, handler);

    NVerbs::CreateConnection(context);

    auto activeRecv = GetServerCounters(monitoring)->GetCounter("ActiveRecv");
    while (activeRecv->Val() != serverConfig->QueueSize) {
        SpinLockPause();
    }

    auto receive = [&](ui16 reqId, ui32 inLength, ui32 outLength)
    {
        with_lock (context->CompletionLock) {
            ASSERT_FALSE(context->RecvEvents.empty());

            auto* recv = context->RecvEvents.back();
            context->RecvEvents.pop_back();

            auto* msg =
                reinterpret_cast<TRequestMessage*>(recv->sg_list[0].addr);
            memset(msg, 0, sizeof(*msg));
            InitMessageHeader(msg);
            msg->ReqId = reqId;
            msg->In.Length = inLength;
            msg->Out.Length = outLength;

            context->ProcessedRecvEvents.push_back(recv);
            context->CompletionHandle.Set();
        }
    };

    auto waitRequest = [&]
    {
        while (!handler->Context.load()) {
            SpinLockPause();
        }
        return handler->Context.exchange(nullptr);
    };

    auto waitResponses = [&](size_t count)
    {
        while (responses.load() != count) {
            SpinLockPause();
        }
    };

    // no response buffer: the error goes without data

    receive(1, 0, 0);
    endpoint->SendError(waitRequest(), E_REJECTED, "rejected");

    waitResponses(1);
    EXPECT_EQ(0u, writes.load());
    EXPECT_EQ(RDMA_PROTO_FAIL, responseStatus.load());
    EXPECT_EQ(0u, responseBytes.load());

    // the error is shortened to the client's response buffer, not to the
    // page-aligned server buffer

    receive(2, 0, 64);
    endpoint->SendError(waitRequest(), E_REJECTED, TString(1_KB, 'x'));

    waitResponses(2);
    EXPECT_EQ(1u, writes.load());
    EXPECT_GE(64u, writeBytes.load());
    EXPECT_NE(0u, writeBytes.load());
    EXPECT_EQ(RDMA_PROTO_FAIL, responseStatus.load());
    EXPECT_EQ(writeBytes.load(), responseBytes.load());

    // the server rejects a request without a response buffer

    receive(3, serverConfig->MaxBufferSize + 1, 0);

    waitResponses(3);
    EXPECT_EQ(1u, writes.load());
    EXPECT_EQ(RDMA_PROTO_INVALID_REQUEST, responseStatus.load());
    EXPECT_EQ(0u, responseBytes.load());
}

TEST(TRdmaServerTest, ShouldRejectConnectionOnConfigMismatchInStrictValidation)
{
    NThreading::TPromise<void> done = NThreading::NewPromise<void>();
    std::atomic<int> rejectCount = 0;
    std::atomic<bool> createQpCalled = false;

    auto context = MakeIntrusive<NVerbs::TTestContext>();

    context->CreateQP = [&](rdma_cm_id* id, ibv_qp_init_attr* attr)
    {
        Y_UNUSED(id);
        Y_UNUSED(attr);
        createQpCalled.store(true);
    };

    auto monitoring = CreateMonitoringServiceStub();
    auto serverConfig = std::make_shared<TServerConfig>();
    serverConfig->StrictValidation = true;
    serverConfig->QueueSize = 1;
    serverConfig->SendQueueSize = 20;
    serverConfig->RecvQueueSize = 40;

    context->Reject = [&](rdma_cm_id* id, const void* data, ui8 size)
    {
        EXPECT_FALSE(IsDestroyed(id));

        EXPECT_EQ(sizeof(TRejectMessage), size);

        const auto* rejectMsg = static_cast<const TRejectMessage*>(data);
        EXPECT_TRUE(IsValidMessageHeader(rejectMsg));
        EXPECT_EQ(RDMA_PROTO_CONFIG_MISMATCH, rejectMsg->Status);
        EXPECT_EQ(serverConfig->SendQueueSize, rejectMsg->SendQueueSize);
        EXPECT_EQ(serverConfig->RecvQueueSize, rejectMsg->RecvQueueSize);
        EXPECT_EQ(serverConfig->MaxBufferSize, rejectMsg->MaxBufferSize);

        if (++rejectCount == 3) {
            done.TrySetValue();
        }
    };

    auto verbs = NVerbs::CreateTestVerbs(context);

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto server = CreateTestServer(verbs, logging, monitoring, serverConfig);

    server->Start();
    Y_DEFER
    {
        server->Stop();
    };

    auto serverEndpoint =
        server->StartEndpoint("::", 10020, std::make_shared<TServerHandler>());
    Y_UNUSED(serverEndpoint);

    NVerbs::CreateConnection(
        context,
        static_cast<ui16>(serverConfig->RecvQueueSize + 1),
        static_cast<ui16>(serverConfig->RecvQueueSize),
        serverConfig->MaxBufferSize,
        0);

    NVerbs::CreateConnection(
        context,
        static_cast<ui16>(serverConfig->SendQueueSize),
        static_cast<ui16>(serverConfig->SendQueueSize - 1),
        serverConfig->MaxBufferSize,
        0);

    NVerbs::CreateConnection(
        context,
        static_cast<ui16>(serverConfig->SendQueueSize),
        static_cast<ui16>(serverConfig->RecvQueueSize),
        serverConfig->MaxBufferSize + 1,
        0);

    done.GetFuture().Wait();
    EXPECT_EQ(3, rejectCount.load());
    EXPECT_FALSE(createQpCalled.load());

    // wait for the CM thread to finish with the last request
    server->Stop();
    for (const auto& id: context->ClientConnections) {
        EXPECT_TRUE(IsDestroyed(id.get()));
    }
}

TEST(TRdmaServerTest, ShouldExecuteEagerRequestsWithoutRdmaRead)
{
    auto context = MakeIntrusive<NVerbs::TTestContext>();

    struct TCapturingHandler final
        : IServerHandler
    {
        std::atomic<int> Calls{0};
        TStringBuf In;
        void* Context = nullptr;

        TCallContextBasePtr CreateCallContext() override
        {
            return MakeIntrusive<TCallContextBase>(ui64{0});
        }

        void HandleRequest(
            void* requestContext,
            TCallContextBasePtr callContext,
            TStringBuf in,
            TStringBuf out) override
        {
            Y_UNUSED(callContext);
            Y_UNUSED(out);

            In = in;
            Context = requestContext;
            ++Calls;
        }
    };

    // flush posted WRs when the session enters the error state on Stop()
    context->ModifyQP = [&](ibv_qp* qp, ibv_qp_attr* attr, int mask)
    {
        Y_UNUSED(qp);
        if ((mask & IBV_QP_STATE) && attr->qp_state == IBV_QPS_ERR) {
            NVerbs::Flush(context);
        }
    };

    std::array<std::atomic<size_t>, IBV_WR_DRIVER1 + 1> postedOpcodes{};
    context->PostSend = [&](ibv_qp* qp, ibv_send_wr* wr) {
        ++postedOpcodes[wr->opcode];
        PostSend<TResponseMessage>(context, qp, wr);
    };

    auto countPosted = [&](ibv_wr_opcode opcode)
    {
        return postedOpcodes[opcode].load();
    };

    auto waitPosted = [&](ibv_wr_opcode opcode, size_t count)
    {
        while (countPosted(opcode) != count) {
            SpinLockPause();
        }
    };

    std::atomic<ui32> acceptedEagerBytes{Max<ui32>()};
    context->HandleAccept = [&](rdma_cm_id* id, rdma_conn_param* param)
    {
        Y_UNUSED(id);
        const auto* acceptMsg =
            static_cast<const TAcceptMessage*>(param->private_data);
        acceptedEagerBytes = acceptMsg->MaxEagerRequestBytes;
    };

    auto verbs = NVerbs::CreateTestVerbs(context);
    auto monitoring = CreateMonitoringServiceStub();
    auto serverConfig = std::make_shared<TServerConfig>();
    serverConfig->QueueSize = 2;
    serverConfig->MaxEagerRequestBytes = 32_KB;

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto server = CreateTestServer(verbs, logging, monitoring, serverConfig);
    server->Start();
    Y_DEFER {
        server->Stop();
    };

    auto handler = std::make_shared<TCapturingHandler>();
    auto endpoint = server->StartEndpoint("::", 10020, handler);

    NVerbs::CreateConnection(
        context,
        2,
        2,
        serverConfig->MaxBufferSize,
        8_KB);

    auto counters = GetServerCounters(monitoring);
    auto activeRecv = counters->GetCounter("ActiveRecv");
    auto errors = counters->GetCounter("Errors");

    while (activeRecv->Val() != 2) {
        SpinLockPause();
    }

    ASSERT_EQ(8_KB, acceptedEagerBytes.load());

    // takes the last posted recv WR, fills in the request header and
    // completes it with the given byte count
    auto receive = [&](ui16 reqId, ui32 inLength, ui32 byteLen)
    {
        with_lock (context->CompletionLock) {
            ASSERT_FALSE(context->RecvEvents.empty());

            auto* recv = context->RecvEvents.back();
            context->RecvEvents.pop_back();

            ASSERT_EQ(2, recv->num_sge);
            ASSERT_EQ(sizeof(TRequestMessage), recv->sg_list[0].length);
            ASSERT_EQ(8_KB, recv->sg_list[1].length);

            auto* msg =
                reinterpret_cast<TRequestMessage*>(recv->sg_list[0].addr);
            memset(msg, 0, sizeof(*msg));
            InitMessageHeader(msg);
            msg->ReqId = reqId;
            msg->In.Length = inLength;
            msg->Out.Length = 1_KB;

            const ui64 wrId = recv->wr_id;
            context->HandleCompletionEvent = [&, wrId, byteLen](ibv_wc* wc)
            {
                if (wc->opcode == IBV_WC_RECV && wc->wr_id == wrId) {
                    wc->byte_len = byteLen;
                }
            };

            context->ProcessedRecvEvents.push_back(recv);
            context->CompletionHandle.Set();
        }
    };

    auto eagerBufferOf = [&](size_t index)
    {
        auto guard = Guard(context->CompletionLock);
        return context->RecvEvents.at(index)->sg_list[1].addr;
    };

    // eager request: payload arrives in the second SGE and is executed
    // without RDMA_READ

    const TString payload(3000, 'x');
    const ui64 eagerBuffer = eagerBufferOf(1);
    memcpy(
        reinterpret_cast<char*>(eagerBuffer),
        payload.data(),
        payload.size());

    receive(7, payload.size(), sizeof(TRequestMessage) + payload.size());

    while (handler->Calls.load() != 1) {
        SpinLockPause();
    }
    ASSERT_EQ(eagerBuffer, reinterpret_cast<ui64>(handler->In.data()));
    ASSERT_NE(nullptr, handler->Context);
    ASSERT_EQ(0u, countPosted(IBV_WR_RDMA_READ));

    // the WR has been reposted with a fresh buffer, the payload stays intact
    with_lock (context->CompletionLock) {
        ASSERT_EQ(2u, context->RecvEvents.size());
        for (const auto* recv: context->RecvEvents) {
            ASSERT_EQ(2, recv->num_sge);
            ASSERT_EQ(8_KB, recv->sg_list[1].length);
            ASSERT_NE(eagerBuffer, recv->sg_list[1].addr);
        }
    }
    ASSERT_EQ(payload, TString(handler->In));

    endpoint->SendResponse(handler->Context, 16);
    waitPosted(IBV_WR_RDMA_WRITE, 1);
    waitPosted(IBV_WR_SEND, 1);

    // payload length does not match the header: rejected without execution

    receive(8, 2000, sizeof(TRequestMessage) + 3000);

    while (errors->Val() != 1) {
        SpinLockPause();
    }
    waitPosted(IBV_WR_RDMA_WRITE, 2);
    waitPosted(IBV_WR_SEND, 2);
    ASSERT_EQ(1, handler->Calls.load());

    // request above the negotiated limit is fetched with RDMA_READ and the
    // WR keeps its eager buffer

    const ui64 keptBuffer = eagerBufferOf(1);

    receive(9, 16_KB, sizeof(TRequestMessage));

    while (handler->Calls.load() != 2) {
        SpinLockPause();
    }
    ASSERT_EQ(1u, countPosted(IBV_WR_RDMA_READ));
    ASSERT_EQ(16_KB, handler->In.size());
    ASSERT_NE(keptBuffer, reinterpret_cast<ui64>(handler->In.data()));

    with_lock (context->CompletionLock) {
        ASSERT_EQ(2u, context->RecvEvents.size());
        ASSERT_EQ(keptBuffer, context->RecvEvents.back()->sg_list[1].addr);
    }

    endpoint->SendResponse(handler->Context, 16);
    waitPosted(IBV_WR_RDMA_WRITE, 3);
    waitPosted(IBV_WR_SEND, 3);
    ASSERT_EQ(1, errors->Val());
}

TEST(TRdmaServerTest, ShouldKeepSessionAliveUntilHandlerCompletes)
{
    auto context = MakeIntrusive<NVerbs::TTestContext>();

    NThreading::TPromise<void> flushTriggered = NThreading::NewPromise<void>();

    // Combine flush-on-error with a signal so the test can wait until Stop()
    // has actually entered the flush phase before calling SendResponse.
    context->ModifyQP = [&](ibv_qp* qp, ibv_qp_attr* attr, int mask) mutable
    {
        Y_UNUSED(qp);

        if ((mask & IBV_QP_STATE) && attr->qp_state == IBV_QPS_ERR) {
            NVerbs::Flush(context);
            flushTriggered.TrySetValue();
            return;
        }
    };

    context->PostSend = [&](ibv_qp* qp, ibv_send_wr* wr) {
        PostSend<TResponseMessage>(context, qp, wr);
    };

    std::atomic<rdma_cm_id*> sessionId{nullptr};
    NThreading::TPromise<void> sessionDestroyed =
        NThreading::NewPromise<void>();

    context->HandleAccept = [&](rdma_cm_id* id, rdma_conn_param* param)
    {
        Y_UNUSED(param);
        sessionId.store(id);
    };

    context->DestroyQP = [&](rdma_cm_id* id)
    {
        Y_UNUSED(id);
        sessionDestroyed.TrySetValue();
    };

    auto verbs = NVerbs::CreateTestVerbs(context);
    auto monitoring = CreateMonitoringServiceStub();
    auto serverConfig = std::make_shared<TServerConfig>();
    serverConfig->QueueSize = 1;
    serverConfig->SendQueueSize = 1;
    serverConfig->RecvQueueSize = 1;

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto server = CreateTestServer(verbs, logging, monitoring, serverConfig);
    server->Start();

    auto handler = std::make_shared<TDelayedServerHandler>();
    auto endpoint = server->StartEndpoint("::", 10020, handler);

    NVerbs::CreateConnection(
        context,
        static_cast<ui16>(serverConfig->SendQueueSize),
        static_cast<ui16>(serverConfig->RecvQueueSize),
        serverConfig->MaxBufferSize,
        0);

    auto counters = GetServerCounters(monitoring);
    auto activeRecv = counters->GetCounter("ActiveRecv");
    auto activeSend = counters->GetCounter("ActiveSend");
    auto activeRead = counters->GetCounter("ActiveRead");
    auto activeWrite = counters->GetCounter("ActiveWrite");

    // wait for session to initialize
    while (!sessionId || activeRecv->Val() != serverConfig->RecvQueueSize) {
        SpinLockPause();
    }

    with_lock (context->CompletionLock) {
        ASSERT_FALSE(context->RecvEvents.empty());

        auto* recv = context->RecvEvents.back();
        context->RecvEvents.pop_back();

        auto* msg = reinterpret_cast<TRequestMessage*>(recv->sg_list[0].addr);
        memset(msg, 0, sizeof(*msg));
        InitMessageHeader(msg);
        msg->ReqId = 1;
        msg->Out.Length = 4_KB;

        context->ProcessedRecvEvents.push_back(recv);
        context->CompletionHandle.Set();
    }

    handler->RequestReceived.GetFuture().GetValueSync();
    ASSERT_NE(nullptr, handler->Context);

    // Run Stop() in a background thread — it will block inside the flush loop
    // waiting for ExecutingRequests == 0.
    std::thread stopThread([&] { server->Stop(); });
    Y_DEFER
    {
        if (stopThread.joinable()) {
            stopThread.join();
        }
    };

    // Wait until Stop() has actually reached the flush phase (ModifyQP hook
    // fired), guaranteeing it is now blocked on IsFlushed().
    flushTriggered.GetFuture().GetValueSync();

    // wait for WRs to flush
    while (activeRecv->Val() || activeSend->Val() || activeRead->Val() ||
           activeWrite->Val())
    {
        SpinLockPause();
    }

    ASSERT_FALSE(sessionDestroyed.GetFuture().HasValue());

    endpoint->SendResponse(handler->Context, 0);

    stopThread.join();
    sessionDestroyed.GetFuture().GetValueSync();
}

TEST(TRdmaServerTest, ShouldKeepSessionAliveUntilHandlerCompletesOnDisconnect)
{
    auto context = MakeIntrusive<NVerbs::TTestContext>();
    context->ModifyQP = [&](ibv_qp* qp, ibv_qp_attr* attr, int mask)
    {
        Y_UNUSED(qp);

        if (!((mask & IBV_QP_STATE) && attr->qp_state == IBV_QPS_ERR)) {
            return;
        }
        NVerbs::Flush(context);
    };

    context->PostSend = [&](ibv_qp* qp, ibv_send_wr* wr) {
        PostSend<TResponseMessage>(context, qp, wr);
    };

    std::atomic<rdma_cm_id*> sessionId{nullptr};
    NThreading::TPromise<void> sessionDestroyed =
        NThreading::NewPromise<void>();

    context->HandleAccept = [&](rdma_cm_id* id, rdma_conn_param* param)
    {
        Y_UNUSED(param);
        sessionId.store(id);
    };

    context->DestroyQP = [&](rdma_cm_id* id)
    {
        Y_UNUSED(id);
        sessionDestroyed.TrySetValue();
    };

    auto verbs = NVerbs::CreateTestVerbs(context);
    auto monitoring = CreateMonitoringServiceStub();
    auto serverConfig = std::make_shared<TServerConfig>();
    serverConfig->QueueSize = 1;
    serverConfig->SendQueueSize = 1;
    serverConfig->RecvQueueSize = 1;

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto server = CreateTestServer(verbs, logging, monitoring, serverConfig);
    server->Start();
    Y_DEFER
    {
        server->Stop();
    };

    auto handler = std::make_shared<TDelayedServerHandler>();
    auto endpoint = server->StartEndpoint("::", 10020, handler);

    NVerbs::CreateConnection(
        context,
        static_cast<ui16>(serverConfig->SendQueueSize),
        static_cast<ui16>(serverConfig->RecvQueueSize),
        serverConfig->MaxBufferSize,
        0);

    auto counters = GetServerCounters(monitoring);
    auto activeRecv = counters->GetCounter("ActiveRecv");
    auto activeSend = counters->GetCounter("ActiveSend");
    auto activeRead = counters->GetCounter("ActiveRead");
    auto activeWrite = counters->GetCounter("ActiveWrite");

    // wait for session to initialize
    while (!sessionId || activeRecv->Val() != serverConfig->RecvQueueSize) {
        SpinLockPause();
    }

    with_lock (context->CompletionLock) {
        ASSERT_FALSE(context->RecvEvents.empty());

        auto* recv = context->RecvEvents.back();
        context->RecvEvents.pop_back();

        auto* msg = reinterpret_cast<TRequestMessage*>(recv->sg_list[0].addr);
        memset(msg, 0, sizeof(*msg));
        InitMessageHeader(msg);
        msg->ReqId = 1;
        msg->Out.Length = 4_KB;

        context->ProcessedRecvEvents.push_back(recv);
        context->CompletionHandle.Set();
    }

    handler->RequestReceived.GetFuture().GetValueSync();
    ASSERT_NE(nullptr, handler->Context);

    verbs->Disconnect(sessionId.load());

    // wait for WRs to flush
    while (activeRecv->Val() || activeSend->Val() || activeRead->Val() ||
           activeWrite->Val())
    {
        SpinLockPause();
    }

    ASSERT_FALSE(sessionDestroyed.GetFuture().HasValue());

    endpoint->SendResponse(handler->Context, 0);

    sessionDestroyed.GetFuture().GetValueSync();
}

TEST(TRdmaServerTest, ShouldServeConnectionWithHandlerReturnedFromHandleConnect)
{
    auto context = MakeIntrusive<NVerbs::TTestContext>();

    // flush posted WRs when the session enters the error state on Stop()
    context->ModifyQP = [&](ibv_qp* qp, ibv_qp_attr* attr, int mask)
    {
        Y_UNUSED(qp);
        if ((mask & IBV_QP_STATE) && attr->qp_state == IBV_QPS_ERR) {
            NVerbs::Flush(context);
        }
    };

    std::atomic<int> sends = 0;
    context->PostSend = [&](ibv_qp* qp, ibv_send_wr* wr)
    {
        PostSend<TResponseMessage>(context, qp, wr);
        ++sends;
    };

    auto receivedData = NThreading::NewPromise<TString>();
    auto handler = std::make_shared<TDelayedServerHandler>();
    auto endpointHandler = std::make_shared<TEndpointHandler>(
        [&](TStringBuf externalData)
        {
            receivedData.SetValue(TString(externalData));
            return TServerConnection{
                .RequestHandler = handler,
                .ConnectionHandler = nullptr,
            };
        });

    auto verbs = NVerbs::CreateTestVerbs(context);
    auto monitoring = CreateMonitoringServiceStub();
    auto serverConfig = std::make_shared<TServerConfig>();
    serverConfig->QueueSize = 1;
    serverConfig->SendQueueSize = 1;
    serverConfig->RecvQueueSize = 1;

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto server = CreateTestServer(verbs, logging, monitoring, serverConfig);
    server->Start();
    Y_DEFER
    {
        server->Stop();
    };

    auto endpoint = server->StartEndpoint("::", 10020, endpointHandler);

    const auto message = MakeConnectMessage(MakeExternalDataOption("pipe-1"));
    NVerbs::CreateConnection(context, message.data(), message.size());

    ASSERT_EQ("pipe-1", receivedData.GetFuture().GetValueSync());

    auto activeRecv = GetServerCounters(monitoring)->GetCounter("ActiveRecv");

    // wait for session to initialize
    while (activeRecv->Val() != serverConfig->RecvQueueSize) {
        SpinLockPause();
    }

    with_lock (context->CompletionLock) {
        ASSERT_FALSE(context->RecvEvents.empty());

        auto* recv = context->RecvEvents.back();
        context->RecvEvents.pop_back();

        auto* msg = reinterpret_cast<TRequestMessage*>(recv->sg_list[0].addr);
        memset(msg, 0, sizeof(*msg));
        InitMessageHeader(msg);
        msg->ReqId = 1;
        msg->Out.Length = 4_KB;

        context->ProcessedRecvEvents.push_back(recv);
        context->CompletionHandle.Set();
    }

    handler->RequestReceived.GetFuture().GetValueSync();

    endpoint->SendResponse(handler->Context, 0);

    while (sends.load() != 1) {
        SpinLockPause();
    }
}

TEST(TRdmaServerTest, ShouldNotifyConnectionHandlerAboutConnectionState)
{
    auto context = MakeIntrusive<NVerbs::TTestContext>();

    // flush posted WRs when the session enters the error state
    context->ModifyQP = [&](ibv_qp* qp, ibv_qp_attr* attr, int mask)
    {
        Y_UNUSED(qp);
        if ((mask & IBV_QP_STATE) && attr->qp_state == IBV_QPS_ERR) {
            NVerbs::Flush(context);
        }
    };

    auto sessionId = NThreading::NewPromise<rdma_cm_id*>();
    context->HandleAccept = [&](rdma_cm_id* id, rdma_conn_param* param)
    {
        Y_UNUSED(param);
        sessionId.SetValue(id);
    };

    auto connectionHandler = std::make_shared<TConnectionHandler>();
    auto endpointHandler = std::make_shared<TEndpointHandler>(
        [&](TStringBuf externalData)
        {
            Y_UNUSED(externalData);
            return TServerConnection{
                .RequestHandler = std::make_shared<TServerHandler>(),
                .ConnectionHandler = connectionHandler,
            };
        });

    auto verbs = NVerbs::CreateTestVerbs(context);
    auto monitoring = CreateMonitoringServiceStub();
    auto serverConfig = std::make_shared<TServerConfig>();

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto server = CreateTestServer(verbs, logging, monitoring, serverConfig);
    server->Start();
    Y_DEFER
    {
        server->Stop();
    };

    auto endpoint = server->StartEndpoint("::", 10020, endpointHandler);

    NVerbs::CreateConnection(context);

    connectionHandler->Connected.GetFuture().GetValueSync();
    ASSERT_FALSE(connectionHandler->Disconnected.HasValue());

    verbs->Disconnect(sessionId.GetFuture().GetValueSync());

    connectionHandler->Disconnected.GetFuture().GetValueSync();
}

TEST(TRdmaServerTest, ShouldRejectConnectionWhenHandleConnectFails)
{
    NThreading::TPromise<void> done = NThreading::NewPromise<void>();
    std::atomic<int> rejectCount = 0;
    std::atomic<bool> createQpCalled = false;

    auto context = MakeIntrusive<NVerbs::TTestContext>();

    context->CreateQP = [&](rdma_cm_id* id, ibv_qp_init_attr* attr)
    {
        Y_UNUSED(id);
        Y_UNUSED(attr);
        createQpCalled.store(true);
    };

    context->Reject = [&](rdma_cm_id* id, const void* data, ui8 size)
    {
        EXPECT_FALSE(IsDestroyed(id));

        EXPECT_EQ(sizeof(TRejectMessage), size);

        const auto* rejectMsg = static_cast<const TRejectMessage*>(data);
        EXPECT_TRUE(IsValidMessageHeader(rejectMsg));
        EXPECT_EQ(RDMA_PROTO_REJECTED, rejectMsg->Status);

        if (++rejectCount == 3) {
            done.TrySetValue();
        }
    };

    auto endpointHandler = std::make_shared<TEndpointHandler>(
        [](TStringBuf externalData) -> TResultOrError<TServerConnection>
        {
            if (externalData == "throw") {
                ythrow yexception() << "unknown connection";
            }
            if (externalData == "empty") {
                return TServerConnection{
                    .RequestHandler = nullptr,
                    .ConnectionHandler = nullptr,
                };
            }
            return MakeError(E_ARGUMENT, "unknown connection");
        });

    auto verbs = NVerbs::CreateTestVerbs(context);
    auto monitoring = CreateMonitoringServiceStub();
    auto serverConfig = std::make_shared<TServerConfig>();

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto server = CreateTestServer(verbs, logging, monitoring, serverConfig);
    server->Start();
    Y_DEFER
    {
        server->Stop();
    };

    auto endpoint = server->StartEndpoint("::", 10020, endpointHandler);

    for (TStringBuf externalData: {"error", "throw", "empty"}) {
        const auto message =
            MakeConnectMessage(MakeExternalDataOption(externalData));
        NVerbs::CreateConnection(context, message.data(), message.size());
    }

    done.GetFuture().Wait();
    EXPECT_EQ(3, rejectCount.load());
    EXPECT_FALSE(createQpCalled.load());

    // wait for the CM thread to finish with the last request
    server->Stop();
    for (const auto& id: context->ClientConnections) {
        EXPECT_TRUE(IsDestroyed(id.get()));
    }
}

TEST(TRdmaServerTest, ShouldParseConnectOptions)
{
    struct TTestCase
    {
        TString Options;
        // what HandleConnect gets, nothing if it is not called
        TMaybe<TString> ExternalData;
    };

    const TString unknownOption("\x7f\x01\x02", 3);
    const TString maxData(RDMA_MAX_EXTERNAL_DATA_SIZE, 'x');

    const TVector<TTestCase> testCases = {
        {"", ""},
        // private data arrives padded with zeros
        {TString(40, '\0'), ""},
        {MakeExternalDataOption("pipe-1"), "pipe-1"},
        {MakeExternalDataOption("pipe-2") + TString(32, '\0'), "pipe-2"},
        {MakeExternalDataOption(maxData), maxData},
        // options of a newer client are ignored
        {MakeExternalDataOption("pipe-3") + unknownOption, "pipe-3"},
        {unknownOption + MakeExternalDataOption("pipe-4"), ""},
        // no size
        {TString("\x01", 1), Nothing()},
        // the data is shorter than its size
        {TString("\x01\x0axyz", 5), Nothing()},
        {MakeEagerResponseBytesOption(256), ""},
        {MakeExternalDataOption("pipe-5") + MakeEagerResponseBytesOption(256),
         "pipe-5"},
        // the limit is shorter than four bytes
        {TString("\x02", 1), Nothing()},
        {TString("\x02\x01\x02\x03", 4), Nothing()},
        {MakeExternalDataOption("pipe-6") + TString("\x02\x01\x02\x03", 4),
         Nothing()},
    };

    struct TResult
    {
        ui32 Status = 0;
        TMaybe<TString> ExternalData;
    };

    TMutex lock;
    TVector<TResult> results;
    // HandleConnect and Reject are called from the same thread
    TMaybe<TString> lastExternalData;
    NThreading::TPromise<void> done = NThreading::NewPromise<void>();

    auto context = MakeIntrusive<NVerbs::TTestContext>();

    context->Reject = [&](rdma_cm_id* id, const void* data, ui8 size)
    {
        Y_UNUSED(id);

        EXPECT_EQ(sizeof(TRejectMessage), size);
        const auto* rejectMsg = static_cast<const TRejectMessage*>(data);

        with_lock (lock) {
            results.push_back({
                .Status = rejectMsg->Status,
                .ExternalData = std::exchange(lastExternalData, Nothing()),
            });
            if (results.size() == testCases.size()) {
                done.TrySetValue();
            }
        }
    };

    auto endpointHandler = std::make_shared<TEndpointHandler>(
        [&](TStringBuf externalData) -> TResultOrError<TServerConnection>
        {
            lastExternalData = TString(externalData);
            return MakeError(E_ARGUMENT, "unknown connection");
        });

    auto verbs = NVerbs::CreateTestVerbs(context);
    auto monitoring = CreateMonitoringServiceStub();
    auto serverConfig = std::make_shared<TServerConfig>();

    auto logging =
        CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

    auto server = CreateTestServer(verbs, logging, monitoring, serverConfig);
    server->Start();
    Y_DEFER
    {
        server->Stop();
    };

    auto endpoint = server->StartEndpoint("::", 10020, endpointHandler);

    for (const auto& testCase: testCases) {
        const auto message = MakeConnectMessage(testCase.Options);
        NVerbs::CreateConnection(context, message.data(), message.size());
    }

    done.GetFuture().Wait();

    with_lock (lock) {
        ASSERT_EQ(testCases.size(), results.size());
        for (size_t i = 0; i < testCases.size(); ++i) {
            const auto& expected = testCases[i].ExternalData;
            EXPECT_EQ(expected, results[i].ExternalData) << "test case " << i;
            EXPECT_EQ(
                expected ? RDMA_PROTO_REJECTED : RDMA_PROTO_INVALID_REQUEST,
                results[i].Status)
                << "test case " << i;
        }
    }
}

TEST(TRdmaServerTest, ShouldSendEagerResponses)
{
    struct TTestCase
    {
        ui32 MaxEagerResponseBytes = 0;
        ui32 MaxInlineResponseBytes = 0;
        // limit of the client, nothing if it does not receive eager responses
        TMaybe<ui32> ClientEagerResponseBytes;
        // the device creates a queue pair without inline data only
        bool Refuse = false;
        TVector<ui32> RequestedInlineData;
        // largest response payload sent alongside TResponseMessage
        ui32 EagerResponseBytes = 0;
        // largest message sent inline
        ui32 MaxInlineData = 0;
    };

    const TTestCase testCases[] = {
        // the limit does not depend on the device
        {.MaxEagerResponseBytes = 4_KB,
         .ClientEagerResponseBytes = 256,
         .RequestedInlineData = {16},
         .EagerResponseBytes = 256},
        {.MaxEagerResponseBytes = 4_KB,
         .MaxInlineResponseBytes = 512,
         .ClientEagerResponseBytes = 8_KB,
         .RequestedInlineData = {512},
         .EagerResponseBytes = 4_KB,
         .MaxInlineData = 512},
        // the queue pair is not asked for more than the largest response takes
        {.MaxEagerResponseBytes = 4_KB,
         .MaxInlineResponseBytes = 512,
         .ClientEagerResponseBytes = 100,
         .RequestedInlineData = {sizeof(TResponseMessage) + 100},
         .EagerResponseBytes = 100,
         .MaxInlineData = sizeof(TResponseMessage) + 100},
        {.MaxInlineResponseBytes = 512,
         .ClientEagerResponseBytes = 256,
         .RequestedInlineData = {16},
         .MaxInlineData = sizeof(TResponseMessage)},
        {.MaxEagerResponseBytes = 4_KB,
         .MaxInlineResponseBytes = 512,
         .RequestedInlineData = {16},
         .MaxInlineData = sizeof(TResponseMessage)},
        // and not for less than it used to be
        {.MaxEagerResponseBytes = 4_KB,
         .MaxInlineResponseBytes = 8,
         .ClientEagerResponseBytes = 256,
         .RequestedInlineData = {16},
         .EagerResponseBytes = 256,
         .MaxInlineData = 8},
        // eager responses do not need inline data
        {.MaxEagerResponseBytes = 4_KB,
         .MaxInlineResponseBytes = 512,
         .ClientEagerResponseBytes = 256,
         .Refuse = true,
         .RequestedInlineData = {sizeof(TResponseMessage) + 256, 16},
         .EagerResponseBytes = 256},
    };

    struct TCapturingHandler final
        : IServerHandler
    {
        std::atomic<int> Calls{0};
        TStringBuf Out;
        void* Context = nullptr;

        TCallContextBasePtr CreateCallContext() override
        {
            return MakeIntrusive<TCallContextBase>(ui64{0});
        }

        void HandleRequest(
            void* requestContext,
            TCallContextBasePtr callContext,
            TStringBuf in,
            TStringBuf out) override
        {
            Y_UNUSED(callContext);
            Y_UNUSED(in);

            Out = out;
            Context = requestContext;
            ++Calls;
        }
    };

    struct TPostedSend
    {
        int NumSge = 0;
        unsigned int Flags = 0;
        ui32 Status = 0;
        ui32 ResponseBytes = 0;
        TString Payload;
    };

    for (const auto& testCase: testCases) {
        auto context = MakeIntrusive<NVerbs::TTestContext>();

        // flush posted WRs when the session enters the error state on Stop()
        context->ModifyQP = [&](ibv_qp* qp, ibv_qp_attr* attr, int mask)
        {
            Y_UNUSED(qp);
            if ((mask & IBV_QP_STATE) && attr->qp_state == IBV_QPS_ERR) {
                NVerbs::Flush(context);
            }
        };

        TMutex lock;
        TVector<ui32> requestedInlineData;
        TVector<TPostedSend> sends;
        std::atomic<size_t> writes{0};

        context->CreateQP = [&](rdma_cm_id* id, ibv_qp_init_attr* attr)
        {
            Y_UNUSED(id);
            with_lock (lock) {
                requestedInlineData.push_back(attr->cap.max_inline_data);
            }

            if (testCase.Refuse && attr->cap.max_inline_data > 16) {
                STORAGE_THROW_SERVICE_ERROR(EINVAL) << "ibv_create_qp error";
            }
        };

        auto acceptMessage = NThreading::NewPromise<TString>();
        context->HandleAccept = [&](rdma_cm_id* id, rdma_conn_param* param)
        {
            Y_UNUSED(id);
            acceptMessage.TrySetValue(TString(
                static_cast<const char*>(param->private_data),
                param->private_data_len));
        };

        context->PostSend = [&](ibv_qp* qp, ibv_send_wr* wr)
        {
            if (wr->opcode == IBV_WR_RDMA_WRITE) {
                ++writes;
            }
            if (wr->opcode == IBV_WR_SEND) {
                const auto* msg = reinterpret_cast<const TResponseMessage*>(
                    wr->sg_list[0].addr);

                TPostedSend send = {
                    .NumSge = wr->num_sge,
                    .Flags = wr->send_flags,
                    .Status = msg->Status,
                    .ResponseBytes = msg->ResponseBytes,
                };
                if (wr->num_sge == 2) {
                    send.Payload = TString(
                        reinterpret_cast<const char*>(wr->sg_list[1].addr),
                        wr->sg_list[1].length);
                }
                with_lock (lock) {
                    sends.push_back(std::move(send));
                }
            }
            PostSend<TResponseMessage>(context, qp, wr);
        };

        auto verbs = NVerbs::CreateTestVerbs(context);
        auto monitoring = CreateMonitoringServiceStub();
        auto serverConfig = std::make_shared<TServerConfig>();
        serverConfig->QueueSize = 2;
        serverConfig->MaxEagerResponseBytes = testCase.MaxEagerResponseBytes;
        serverConfig->MaxInlineResponseBytes = testCase.MaxInlineResponseBytes;

        auto logging =
            CreateLoggingService("console", TLogSettings{TLOG_RESOURCES});

        auto server =
            CreateTestServer(verbs, logging, monitoring, serverConfig);
        server->Start();
        Y_DEFER
        {
            server->Stop();
        };

        auto handler = std::make_shared<TCapturingHandler>();
        auto endpoint = server->StartEndpoint("::", 10020, handler);

        const auto connectMessage = MakeConnectMessage(
            testCase.ClientEagerResponseBytes
                ? MakeEagerResponseBytesOption(
                      *testCase.ClientEagerResponseBytes)
                : TString());
        NVerbs::CreateConnection(
            context,
            connectMessage.data(),
            connectMessage.size());

        auto activeRecv =
            GetServerCounters(monitoring)->GetCounter("ActiveRecv");
        while (activeRecv->Val() != 2) {
            SpinLockPause();
        }

        // the effective limit is answered to a client that asks for it
        ASSERT_EQ(
            testCase.ClientEagerResponseBytes
                ? MakeEagerResponseBytesOption(testCase.EagerResponseBytes)
                : TString(),
            acceptMessage.GetFuture().GetValueSync().substr(
                sizeof(TAcceptMessage)));
        with_lock (lock) {
            ASSERT_EQ(testCase.RequestedInlineData, requestedInlineData);
        }

        // takes the last posted recv WR, fills in the request header and
        // completes it with the given byte count
        auto receive = [&](ui16 reqId, ui32 byteLen, TBufferDesc out)
        {
            auto guard = Guard(context->CompletionLock);
            Y_ABORT_UNLESS(context->RecvEvents);

            auto* recv = context->RecvEvents.back();
            context->RecvEvents.pop_back();

            auto* msg =
                reinterpret_cast<TRequestMessage*>(recv->sg_list[0].addr);
            memset(msg, 0, sizeof(*msg));
            InitMessageHeader(msg);
            msg->ReqId = reqId;
            msg->Out = out;

            const ui64 wrId = recv->wr_id;
            context->HandleCompletionEvent = [wrId, byteLen](ibv_wc* wc)
            {
                if (wc->opcode == IBV_WC_RECV && wc->wr_id == wrId) {
                    wc->byte_len = byteLen;
                }
            };

            context->ProcessedRecvEvents.push_back(recv);
            context->CompletionHandle.Set();
        };

        size_t sendCount = 0;
        auto waitSend = [&]
        {
            ++sendCount;
            while (true) {
                with_lock (lock) {
                    if (sends.size() == sendCount) {
                        return sends.back();
                    }
                }
                SpinLockPause();
            }
        };

        int calls = 0;
        ui16 reqId = 0;
        auto respond = [&](ui32 responseBytes, TBufferDesc out)
        {
            receive(++reqId, sizeof(TRequestMessage), out);

            ++calls;
            while (handler->Calls.load() != calls) {
                SpinLockPause();
            }

            memset(const_cast<char*>(handler->Out.data()), 'x', responseBytes);
            endpoint->SendResponse(handler->Context, responseBytes);
            return waitSend();
        };

        const ui32 limit = testCase.EagerResponseBytes;
        const TBufferDesc outBuffer = {.Address = 1, .Length = 8_KB, .RKey = 1};

        size_t expectedWrites = 0;
        auto check = [&](const TPostedSend& send)
        {
            const ui32 responseBytes = send.ResponseBytes;
            const bool eager = responseBytes && responseBytes <= limit;
            const ui32 sendBytes =
                sizeof(TResponseMessage) + (eager ? responseBytes : 0);

            if (responseBytes > limit) {
                // the payload is written before the message is sent
                ++expectedWrites;
            }

            EXPECT_EQ(eager ? 2 : 1, send.NumSge) << responseBytes;
            EXPECT_EQ(
                sendBytes <= testCase.MaxInlineData ? IBV_SEND_INLINE : 0u,
                send.Flags)
                << responseBytes;
            EXPECT_EQ(
                eager ? TString(responseBytes, 'x') : TString(),
                send.Payload)
                << responseBytes;
            EXPECT_EQ(expectedWrites, writes.load()) << responseBytes;
        };

        const ui32 inlinePayload =
            testCase.MaxInlineData > sizeof(TResponseMessage)
                ? testCase.MaxInlineData - sizeof(TResponseMessage)
                : 0;

        for (const ui32 responseBytes: TSet<ui32>{
                 0,
                 1,
                 inlinePayload,
                 inlinePayload + 1,
                 limit,
                 limit + 1})
        {
            const auto send = respond(responseBytes, outBuffer);
            ASSERT_EQ(responseBytes, send.ResponseBytes);
            check(send);
        }

        {
            // a malformed request is rejected with an error in the response
            receive(++reqId, sizeof(TRequestMessage) + 1, outBuffer);

            auto send = waitSend();
            ASSERT_LT(0u, send.ResponseBytes);
            ASSERT_EQ(calls, handler->Calls.load());

            if (send.NumSge == 2) {
                ASSERT_EQ(send.ResponseBytes, send.Payload.size());
                send.Payload = TString(send.ResponseBytes, 'x');
            }
            check(send);
        }

        if (limit) {
            // a response up to the limit needs no buffer of the client
            auto send = respond(limit, TBufferDesc{.Length = limit});
            ASSERT_EQ(limit, send.ResponseBytes);
            check(send);

            // there is nowhere to write a response above the limit to
            auto errors = GetServerCounters(monitoring)->GetCounter("Errors");
            const auto errorCount = errors->Val();

            receive(
                ++reqId,
                sizeof(TRequestMessage),
                TBufferDesc{.Length = limit + 1});

            send = waitSend();
            ASSERT_EQ(
                static_cast<ui32>(RDMA_PROTO_INVALID_REQUEST),
                send.Status);
            ASSERT_EQ(calls, handler->Calls.load());
            ASSERT_LT(0u, send.ResponseBytes);
            ASSERT_GE(limit, send.ResponseBytes);
            ASSERT_EQ(2, send.NumSge);
            ASSERT_EQ(send.ResponseBytes, send.Payload.size());
            ASSERT_EQ(expectedWrites, writes.load());
            ASSERT_EQ(errorCount + 1, errors->Val());
        }
    }
}

int NVerbs::DestroyId(rdma_cm_id* id)
{
    memset(id, 0xFF, sizeof(rdma_cm_id));
    return 0;
}

}   // namespace NCloud::NStorage::NRdma
