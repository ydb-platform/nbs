#include "peer_manager.h"

#include <cloud/storage/core/libs/common/scheduler_test.h>
#include <cloud/storage/core/libs/common/thread_pool.h>
#include <cloud/storage/core/libs/common/timer_test.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/noncopyable.h>
#include <util/generic/scope.h>
#include <util/string/builder.h>
#include <util/system/guard.h>
#include <util/system/spinlock.h>

#include <array>
#include <atomic>
#include <future>
#include <stdexcept>
#include <thread>

namespace NCloud::NIcV2 {

using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

using namespace std::chrono_literals;

////////////////////////////////////////////////////////////////////////////////

struct TTestConnector final
    : IConnector
    , TNonCopyable
{
    struct TRequest
    {
        NInterconnect::TAddress Address;
        TDuration Timeout;
        TPromise<TSocketResult> Promise = NewPromise<TSocketResult>();
    };

    bool ThrowOnConnect = false;
    TSocketFuture ConnectResult;
    std::function<void()> OnStop;
    TAdaptiveLock Lock;
    TVector<TRequest> Requests;

    void Start() override
    {}

    void Stop() override
    {
        if (OnStop) {
            OnStop();
        }
    }

    void RequestStop() override
    {}

    TSocketFuture Connect(
        const NInterconnect::TAddress& address,
        TDuration timeout) override
    {
        if (ThrowOnConnect) {
            throw std::runtime_error("connect failed");
        }
        TGuard<TAdaptiveLock> guard(Lock);
        auto& request = Requests.emplace_back(address, timeout);
        return ConnectResult.Initialized() ? ConnectResult
                                           : request.Promise.GetFuture();
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TTestHandshake final: IHandshakeProvider
{
    struct TRequest
    {
        TSocketPtr Socket;
        TDuration Timeout;
        TPromise<TConnectHandshakeResult> Promise =
            NewPromise<TConnectHandshakeResult>();
    };

    bool ThrowOnConnect = false;
    TConnectHandshakeFuture ConnectResult;
    TVector<TRequest> Requests;

    void Start() override
    {}

    void Stop() override
    {}

    void RequestStop() override
    {}

    TConnectHandshakeFuture Connect(
        TSocketPtr socket,
        TDuration timeout) override
    {
        if (ThrowOnConnect) {
            throw std::runtime_error("hello failed");
        }
        auto& request = Requests.emplace_back(std::move(socket), timeout);
        return ConnectResult.Initialized() ? ConnectResult
                                           : request.Promise.GetFuture();
    }

    TAcceptHandshakeFuture Accept(TSocketPtr socket, TDuration timeout) override
    {
        Y_UNUSED(socket);
        Y_UNUSED(timeout);

        UNIT_FAIL("outgoing connections must initiate hello");
        return {};
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TTestResolver final: IAddressResolver
{
    struct TRequest
    {
        TString Host;
        ui16 Port;
        TMonotonic Deadline;
        TPromise<TResolveResult> Promise = NewPromise<TResolveResult>();
    };

    bool Deferred = false;
    bool ThrowOnResolve = false;
    TVector<TRequest> Requests;

    TResolveFuture
    Resolve(const TString& host, ui16 port, TMonotonic deadline) override
    {
        if (ThrowOnResolve) {
            throw std::runtime_error("resolve failed");
        }
        auto& request = Requests.emplace_back(host, port, deadline);
        auto future = request.Promise.GetFuture();
        if (!Deferred) {
            request.Promise.SetValue(
                TVector<NInterconnect::TAddress>{
                    NInterconnect::TAddress("127.0.0.1", port),
                });
        }
        return future;
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TTestCompletionQueue final: ITaskQueue
{
    bool ThrowOnEnqueue = false;

    void Start() override
    {}

    void Stop() override
    {}

    void Enqueue(ITaskPtr task) override
    {
        if (ThrowOnEnqueue) {
            throw std::runtime_error("enqueue failed");
        }
        task->Execute();
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TThrowingScheduler final: IScheduler
{
    void Start() override
    {}

    void Stop() override
    {}

    void Schedule(
        ITaskQueue* taskQueue,
        TInstant deadline,
        TCallback callback) override
    {
        Y_UNUSED(taskQueue);
        Y_UNUSED(deadline);
        Y_UNUSED(callback);

        throw std::runtime_error("schedule failed");
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TTestHostHandler final: IClientConnectionHandler
{
    std::atomic<size_t> Disconnects = 0;
    std::atomic<size_t> Connects = 0;
    std::atomic<size_t> Unavailable = 0;
    std::function<void()> OnConnected;
    std::function<void()> OnDisconnected;
    std::function<void()> OnUnavailable;
    std::function<void()> OnDestroyed;

    ~TTestHostHandler() override
    {
        if (OnDestroyed) {
            OnDestroyed();
        }
    }

    void HandleConnected() noexcept override
    {
        ++Connects;
        if (OnConnected) {
            OnConnected();
        }
    }

    void HandleUnavailable() noexcept override
    {
        ++Unavailable;
        if (OnUnavailable) {
            OnUnavailable();
        }
    }

    void HandleDisconnected() noexcept override
    {
        ++Disconnects;
        if (OnDisconnected) {
            OnDisconnected();
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TTestChannel final: IRequestChannel
{
    TPromise<NProto::TError> Closed = NewPromise<NProto::TError>();
    std::atomic<bool> Closing = false;
    bool DeferClose = false;
    bool ActivateResult = true;
    std::function<void()> OnActivate;
    std::function<void()> OnClose;
    std::function<void()> OnWhenClosed;

    bool Activate() override
    {
        if (OnActivate) {
            OnActivate();
        }
        return ActivateResult;
    }

    TResponseFuture Request(
        std::unique_ptr<NActors::IEventBase> request,
        TDuration timeout) override
    {
        Y_UNUSED(request);
        Y_UNUSED(timeout);

        UNIT_FAIL("unexpected channel request in peer manager test");
        return {};
    }

    void Close(NProto::TError reason) override
    {
        if (!Closing.exchange(true)) {
            if (OnClose) {
                OnClose();
            }
            if (!DeferClose) {
                // The transport may have closed the channel first.
                Closed.TrySetValue(std::move(reason));
            }
        }
    }

    TFuture<NProto::TError> WhenClosed() const override
    {
        if (OnWhenClosed) {
            OnWhenClosed();
        }
        return Closed.GetFuture();
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TTestRequestChannelFactory final: IRequestChannelFactory
{
    TVector<std::shared_ptr<TTestChannel>> Channels;
    std::function<void(TTestChannel&)> PrepareChannel;

    TRequestChannelResult CreateRequestChannel(
        const THandshakeReady& connection) override
    {
        Y_UNUSED(connection);

        auto channel = std::make_shared<TTestChannel>();
        Channels.push_back(channel);
        if (PrepareChannel) {
            PrepareChannel(*channel);
        }
        return IRequestChannelPtr(std::move(channel));
    }
};

struct TTestPeerMetrics final: IPeerMetrics
{
    // Not atomic: the peer must serialize OnStateChanged, TSAN checks this.
    EPeerState State = EPeerState::Idle;
    TAdaptiveLock Lock;
    TVector<EPeerState> Transitions;
    TVector<EPeerFailureReason> Failures;
    TVector<EChannelCloseReason> Closes;

    void OnConnectionFailed(EPeerFailureReason reason) noexcept override
    {
        TGuard<TAdaptiveLock> guard(Lock);
        Failures.push_back(reason);
    }

    void OnStateChanged(EPeerState state) noexcept override
    {
        State = state;
        TGuard<TAdaptiveLock> guard(Lock);
        Transitions.push_back(state);
    }

    void OnChannelClosed(EChannelCloseReason reason) noexcept override
    {
        TGuard<TAdaptiveLock> guard(Lock);
        Closes.push_back(reason);
    }
};

TPeerManagerConfig MakeConfig()
{
    return {
        .ConnectTimeout = TDuration::MilliSeconds(100),
    };
}

TSocketPtr MakeSocket()
{
    const int fd =
        socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    UNIT_ASSERT(fd >= 0);
    return MakeIntrusive<NInterconnect::TStreamSocket>(fd);
}

TRequestChannelResult Wait(const TRequestChannelFuture& future)
{
    UNIT_ASSERT(future.Wait(TDuration::Seconds(5)));
    return future.GetValue();
}

////////////////////////////////////////////////////////////////////////////////

struct TFixture
{
    std::shared_ptr<TTestConnector> Connector =
        std::make_shared<TTestConnector>();
    std::shared_ptr<TTestHandshake> Handshake =
        std::make_shared<TTestHandshake>();
    std::shared_ptr<TTestTimer> Timer = std::make_shared<TTestTimer>();
    std::shared_ptr<TTestScheduler> Scheduler =
        std::make_shared<TTestScheduler>(Timer->Now());
    std::shared_ptr<TTestResolver> Resolver = std::make_shared<TTestResolver>();
    const std::shared_ptr<TTestRequestChannelFactory> ChannelFactory =
        std::make_shared<TTestRequestChannelFactory>();
    const std::shared_ptr<TTestPeerMetrics> Metrics =
        std::make_shared<TTestPeerMetrics>();
    IPeerManagerPtr Peers;

    explicit TFixture(
        TPeerManagerConfig config = MakeConfig(),
        ITaskQueuePtr completions = CreateTaskQueueStub(),
        ISchedulerPtr scheduler = {})
    {
        auto [peers, error] = CreatePeerManager(
            config,
            Connector,
            Handshake,
            Timer,
            scheduler ? std::move(scheduler) : Scheduler,
            Resolver,
            std::move(completions),
            ChannelFactory);
        UNIT_ASSERT_C(!HasError(error), FormatError(error));
        Peers = std::move(peers);
    }

    ~TFixture()
    {
        Peers->RequestStop();
        for (auto& request: Resolver->Requests) {
            request.Promise.TrySetValue(
                MakeError(E_CANCELLED, "DNS lookup cancelled"));
        }
        Peers->Stop();
    }

    IPeerPtr CreatePeer(
        TString host,
        ui16 port,
        IClientConnectionHandlerPtr handler) const
    {
        auto [peer, error] =
            Peers->CreatePeer(
                std::move(host),
                port,
                std::move(handler),
                Metrics);
        UNIT_ASSERT_C(!HasError(error), FormatError(error));
        return peer;
    }

    void Retry() const
    {
        Timer->AdvanceTime(TDuration::Seconds(1));
        Scheduler->AdvanceTime(TDuration::Seconds(1));
        Scheduler->RunAllScheduledTasksUntilNow();
    }

    void Connect(size_t index = 0) const
    {
        auto promise = Connector->Requests.at(index).Promise;
        promise.SetValue(MakeSocket());
    }

    void Hello(size_t index = 0) const
    {
        auto request = Handshake->Requests.at(index);
        request.Promise.SetValue(
            THandshakeReady{.Socket = request.Socket, .XdcSocket = {}});
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(TIcV2PeerManagerTest)
{
    Y_UNIT_TEST(ReportsConnectionLifecycle)
    {
        TFixture f;
        f.Peers->Start();
        const auto peer = f.CreatePeer("host", 1111, {});
        UNIT_ASSERT_VALUES_EQUAL(1, peer->GetStatus().ConnectionAttempts);
        UNIT_ASSERT(f.Metrics->State == EPeerState::Connecting);

        f.Connect();
        f.Hello();
        UNIT_ASSERT_VALUES_EQUAL(0, peer->GetStatus().ConnectionFailures);
        UNIT_ASSERT(f.Metrics->State == EPeerState::Connected);
    }

    Y_UNIT_TEST(ReportsDnsFailureReason)
    {
        TFixture f;
        f.Resolver->Deferred = true;
        f.Peers->Start();
        const auto peer = f.CreatePeer("host", 1111, {});
        f.Resolver->Requests.at(0).Promise.SetValue(
            MakeError(E_TIMEOUT, "DNS deadline expired"));

        UNIT_ASSERT_VALUES_EQUAL(1, f.Metrics->Failures.size());
        UNIT_ASSERT(
            f.Metrics->Failures.at(0) == EPeerFailureReason::DnsTimeout);
        UNIT_ASSERT(f.Metrics->State == EPeerState::Disconnected);
        // The failure schedules a retry.
        f.Retry();
        UNIT_ASSERT_VALUES_EQUAL(2, f.Resolver->Requests.size());
    }

    Y_UNIT_TEST(ReportsConnectFailureReason)
    {
        TFixture f;
        f.Peers->Start();
        const auto peer = f.CreatePeer("host", 1111, {});
        f.Connector->Requests.at(0).Promise.SetValue(
            MakeError(E_TIMEOUT, "TCP connect timed out"));

        UNIT_ASSERT_VALUES_EQUAL(1, f.Metrics->Failures.size());
        UNIT_ASSERT(
            f.Metrics->Failures.at(0) == EPeerFailureReason::ConnectTimeout);
    }

    Y_UNIT_TEST(ReportsHandshakeFailureReason)
    {
        TFixture f;
        f.Peers->Start();
        const auto peer = f.CreatePeer("host", 1111, {});
        f.Connect();
        f.Handshake->Requests.at(0).Promise.SetValue(
            MakeError(E_TIMEOUT, "IC V2 hello timed out"));

        UNIT_ASSERT_VALUES_EQUAL(1, f.Metrics->Failures.size());
        UNIT_ASSERT(
            f.Metrics->Failures.at(0) == EPeerFailureReason::HandshakeTimeout);
    }

    Y_UNIT_TEST(ReportsChannelCloseReason)
    {
        TFixture f;
        f.Peers->Start();
        const auto peer = f.CreatePeer("host", 1111, {});
        f.Connect();
        f.Hello();
        f.ChannelFactory->Channels.at(0)->Closed.SetValue(
            MakeError(E_TRANSPORT_ERROR, "connection lost"));

        UNIT_ASSERT_VALUES_EQUAL(1, f.Metrics->Closes.size());
        UNIT_ASSERT(
            f.Metrics->Closes.at(0) == EChannelCloseReason::TransportError);
        UNIT_ASSERT(f.Metrics->State == EPeerState::Disconnected);
        // The close schedules a retry.
        f.Retry();
        UNIT_ASSERT_VALUES_EQUAL(2, f.Resolver->Requests.size());
    }

    Y_UNIT_TEST(ReportsLocalClose)
    {
        TFixture f;
        f.Peers->Start();
        const auto peer = f.CreatePeer("host", 1111, {});
        f.Connect();
        f.Hello();
        peer->Close();

        UNIT_ASSERT_VALUES_EQUAL(1, f.Metrics->Closes.size());
        UNIT_ASSERT(f.Metrics->Closes.at(0) == EChannelCloseReason::Local);
        UNIT_ASSERT(f.Metrics->State == EPeerState::Disconnected);
    }

    Y_UNIT_TEST(ReportsActivationFailureOnce)
    {
        for (bool inlineClose: {false, true}) {
            TFixture f;
            f.ChannelFactory->PrepareChannel =
                [inlineClose](TTestChannel& channel)
            {
                channel.ActivateResult = false;
                if (inlineClose) {
                    channel.OnActivate = [&channel]
                    {
                        channel.Close(
                            MakeError(E_TRANSPORT_ERROR, "activation failed"));
                    };
                }
            };
            f.Peers->Start();
            const auto peer = f.CreatePeer("host", 1111, {});
            const auto first = peer->GetRequestChannel();
            f.Connect();
            f.Hello();
            UNIT_ASSERT_VALUES_EQUAL(
                E_TRANSPORT_ERROR,
                Wait(first).GetError().GetCode());
            UNIT_ASSERT_VALUES_EQUAL(1, f.Metrics->Failures.size());
            UNIT_ASSERT(
                f.Metrics->Failures.front() ==
                EPeerFailureReason::ChannelSetupError);
            UNIT_ASSERT(f.Metrics->Closes.empty());
        }
    }

    Y_UNIT_TEST(ReportsConnectionClosedBeforeOnClosed)
    {
        TFixture f;
        // Activate() closes the channel from another thread. The first
        // WhenClosed() subscriber blocks, keeping OnClosed() pending until
        // FinishAttempt() has reported the successful attempt.
        auto closeStarted = NewPromise<void>();
        auto letOnClosedRun = NewPromise<void>();
        std::future<void> closing;
        bool closePublished = false;
        Y_DEFER
        {
            letOnClosedRun.TrySetValue();
        };

        f.ChannelFactory->PrepareChannel = [&](TTestChannel& channel)
        {
            channel.Closed.GetFuture().Subscribe(
                [&closeStarted, &letOnClosedRun](const auto&) mutable
                {
                    closeStarted.SetValue();
                    // Released on every exit path by the Y_DEFER above.
                    letOnClosedRun.GetFuture().GetValueSync();
                });
            channel.OnActivate = [&]
            {
                closing = std::async(
                    std::launch::async,
                    [&channel]
                    {
                        channel.Closed.SetValue(
                            MakeError(E_TRANSPORT_ERROR, "connection lost"));
                    });
                closePublished = closeStarted.GetFuture().Wait(5s);
            };
        };
        f.Peers->Start();
        const auto peer = f.CreatePeer("host", 1111, {});
        const auto first = peer->GetRequestChannel();
        f.Connect();
        f.Hello();
        UNIT_ASSERT(!HasError(Wait(first).GetError()));
        // The close is published, OnClosed() is pending: the attempt still
        // counts as established.
        UNIT_ASSERT(closePublished);
        UNIT_ASSERT(f.Metrics->State == EPeerState::Connected);

        letOnClosedRun.SetValue();
        closing.get();
        UNIT_ASSERT(f.Metrics->State == EPeerState::Disconnected);
        UNIT_ASSERT_VALUES_EQUAL(3, f.Metrics->Transitions.size());
        UNIT_ASSERT(f.Metrics->Transitions.at(0) == EPeerState::Connecting);
        UNIT_ASSERT(f.Metrics->Transitions.at(1) == EPeerState::Connected);
        UNIT_ASSERT(f.Metrics->Transitions.at(2) == EPeerState::Disconnected);
        UNIT_ASSERT_VALUES_EQUAL(0, f.Metrics->Failures.size());
        UNIT_ASSERT_VALUES_EQUAL(1, f.Metrics->Closes.size());
        UNIT_ASSERT(
            f.Metrics->Closes.at(0) == EChannelCloseReason::TransportError);
    }

    Y_UNIT_TEST(ReportsAttemptTimeoutAfterPreviousAddressError)
    {
        const auto config = MakeConfig();
        TFixture f(config);
        f.Resolver->Deferred = true;
        f.Peers->Start();
        const auto peer = f.CreatePeer("host", 1111, {});
        const auto first = peer->GetRequestChannel();
        f.Resolver->Requests.at(0).Promise.SetValue(
            TVector<NInterconnect::TAddress>{
                NInterconnect::TAddress("127.0.0.1", 1111),
                NInterconnect::TAddress("127.0.0.1", 2222),
            });
        auto refused = f.Connector->Requests.at(0).Promise;
        refused.SetValue(MakeError(E_IO, "connection refused"));
        UNIT_ASSERT_VALUES_EQUAL(2, f.Connector->Requests.size());

        // The second address connects after the deadline.
        f.Timer->AdvanceTime(config.ConnectTimeout);
        f.Scheduler->AdvanceTime(config.ConnectTimeout);
        f.Connect(1);

        UNIT_ASSERT_VALUES_EQUAL(E_TIMEOUT, Wait(first).GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(1, f.Metrics->Failures.size());
        UNIT_ASSERT(
            f.Metrics->Failures.at(0) == EPeerFailureReason::ConnectTimeout);
    }

    Y_UNIT_TEST(ConnectsCreatedPeer)
    {
        TFixture f;
        f.Peers->Start();
        const auto peer = f.CreatePeer("127.0.0.1", 39602, {});
        auto channel = peer->GetRequestChannel();
        f.Connect();
        UNIT_ASSERT_VALUES_EQUAL(1, f.Handshake->Requests.size());
        f.Hello();
        UNIT_ASSERT(!HasError(Wait(channel).GetError()));
    }

    Y_UNIT_TEST(ResolverExceptionFailsAttemptAndAllowsRetry)
    {
        TFixture f;
        auto handler = std::make_shared<TTestHostHandler>();
        f.Resolver->ThrowOnResolve = true;
        f.Peers->Start();
        const auto peer = f.CreatePeer("host", 1111, handler);
        UNIT_ASSERT_VALUES_EQUAL(1, handler->Unavailable.load());
        UNIT_ASSERT_VALUES_EQUAL(1, peer->GetStatus().ConnectionFailures);

        f.Resolver->ThrowOnResolve = false;
        f.Retry();
        const auto pending = peer->GetRequestChannel();
        f.Connect();
        f.Hello();
        UNIT_ASSERT(!HasError(Wait(pending).GetError()));
    }

    Y_UNIT_TEST(ConnectionStepExceptionsFailAttemptAndAllowRetry)
    {
        enum class EStep
        {
            Connect,
            Hello,
            Channel,
            Activate,
        };

        for (const auto step:
             {EStep::Connect, EStep::Hello, EStep::Channel, EStep::Activate})
        {
            TFixture f;
            auto handler = std::make_shared<TTestHostHandler>();
            f.Resolver->Deferred = true;
            f.Connector->ThrowOnConnect = step == EStep::Connect;
            f.Handshake->ThrowOnConnect = step == EStep::Hello;
            f.ChannelFactory->PrepareChannel = [step](TTestChannel& channel)
            {
                if (step == EStep::Channel) {
                    throw std::runtime_error("create channel failed");
                }
                if (step == EStep::Activate) {
                    channel.OnActivate = []
                    {
                        throw std::runtime_error("activate failed");
                    };
                }
            };
            f.Peers->Start();
            const auto peer = f.CreatePeer("host", 1111, handler);
            const auto pending = peer->GetRequestChannel();
            f.Resolver->Requests.at(0).Promise.SetValue(
                TVector<NInterconnect::TAddress>{
                    NInterconnect::TAddress("127.0.0.1", 1111)});
            if (step != EStep::Connect) {
                f.Connect();
            }
            if (step == EStep::Channel || step == EStep::Activate) {
                f.Hello();
            }
            UNIT_ASSERT_VALUES_EQUAL(
                E_FAIL,
                Wait(pending).GetError().GetCode());
            UNIT_ASSERT_VALUES_EQUAL(1, handler->Unavailable.load());
            UNIT_ASSERT_VALUES_EQUAL(1, peer->GetStatus().ConnectionFailures);

            f.Connector->ThrowOnConnect = false;
            f.Handshake->ThrowOnConnect = false;
            f.ChannelFactory->PrepareChannel = {};
            const auto connectIndex = f.Connector->Requests.size();
            const auto helloIndex = f.Handshake->Requests.size();
            f.Retry();
            const auto retry = peer->GetRequestChannel();
            f.Resolver->Requests.at(1).Promise.SetValue(
                TVector<NInterconnect::TAddress>{
                    NInterconnect::TAddress("127.0.0.1", 1111)});
            f.Connect(connectIndex);
            f.Hello(helloIndex);
            UNIT_ASSERT(!HasError(Wait(retry).GetError()));
        }
    }

    Y_UNIT_TEST(ExceptionalConnectionFuturesFailAttempt)
    {
        enum class EStep
        {
            Resolve,
            Connect,
            Hello,
        };

        for (const auto step: {EStep::Resolve, EStep::Connect, EStep::Hello}) {
            TFixture f;
            f.Resolver->Deferred = true;
            f.Peers->Start();
            const auto peer = f.CreatePeer("host", 1111, {});
            const auto pending = peer->GetRequestChannel();
            const auto exception =
                std::make_exception_ptr(std::runtime_error("future failed"));
            if (step == EStep::Resolve) {
                f.Resolver->Requests.at(0).Promise.SetException(exception);
            } else {
                f.Resolver->Requests.at(0).Promise.SetValue(
                    TVector<NInterconnect::TAddress>{
                        NInterconnect::TAddress("127.0.0.1", 1111)});
                if (step == EStep::Connect) {
                    f.Connector->Requests.at(0).Promise.SetException(exception);
                } else {
                    f.Connect();
                    f.Handshake->Requests.at(0).Promise.SetException(exception);
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(
                E_FAIL,
                Wait(pending).GetError().GetCode());
            UNIT_ASSERT_VALUES_EQUAL(1, peer->GetStatus().ConnectionFailures);
        }
    }

    Y_UNIT_TEST(SchedulerExceptionClosesPeerAndPreservesResult)
    {
        for (const bool connected: {false, true}) {
            TFixture f(
                MakeConfig(),
                CreateTaskQueueStub(),
                std::make_shared<TThrowingScheduler>());
            f.Peers->Start();
            const auto peer = f.CreatePeer("host", 1111, {});
            const auto pending = peer->GetRequestChannel();
            if (connected) {
                f.Connect();
                f.Hello();
                f.ChannelFactory->Channels.at(0)->Close({});
            } else {
                f.Connector->Requests.at(0).Promise.SetValue(
                    MakeError(E_IO, "connect failed"));
            }
            UNIT_ASSERT_VALUES_EQUAL(
                connected ? S_OK : E_IO,
                Wait(pending).GetError().GetCode());
            UNIT_ASSERT_VALUES_EQUAL(
                E_FAIL,
                Wait(peer->GetRequestChannel()).GetError().GetCode());
            const auto status = peer->GetStatus();
            UNIT_ASSERT(status.State == EPeerState::Disconnected);
            UNIT_ASSERT_VALUES_EQUAL(1, status.ConnectionAttempts);
            UNIT_ASSERT_VALUES_EQUAL(
                connected ? 0 : 1,
                status.ConnectionFailures);
        }
    }

    Y_UNIT_TEST(CompletionSubmissionExceptionPreservesResult)
    {
        for (const bool success: {false, true}) {
            auto queue = std::make_shared<TTestCompletionQueue>();
            TFixture f(MakeConfig(), queue);
            f.Peers->Start();
            const auto peer = f.CreatePeer("host", 1111, {});
            const auto pending = peer->GetRequestChannel();
            queue->ThrowOnEnqueue = true;
            if (success) {
                f.Connect();
                f.Hello();
            } else {
                f.Connector->Requests.at(0).Promise.SetValue(
                    MakeError(E_IO, "connect failed"));
            }
            UNIT_ASSERT_VALUES_EQUAL(
                success ? S_OK : E_IO,
                Wait(pending).GetError().GetCode());
            peer->Close();
        }
    }

    Y_UNIT_TEST(ReleasingLastPeerSurvivesChannelCloseException)
    {
        TFixture f;
        f.Peers->Start();
        auto peer = f.CreatePeer("host", 1111, {});
        std::weak_ptr<IPeer> weak = peer;
        f.Connect();
        f.Hello();
        const auto channel = f.ChannelFactory->Channels.at(0);
        Y_DEFER
        {
            channel->Closed.TrySetValue(NProto::TError{});
        };

        channel->OnClose = []
        {
            throw std::runtime_error("close failed");
        };
        peer.reset();

        UNIT_ASSERT(weak.expired());
        UNIT_ASSERT(channel->Closing.load());
        UNIT_ASSERT(!channel->Closed.GetFuture().HasValue());
        f.Peers->RequestStop();
        channel->Closed.SetValue(NProto::TError{});
        f.Peers->Stop();
    }

    Y_UNIT_TEST(StopWaitsForChannelCreatedDuringPeerClose)
    {
        IPeerPtr peer;
        TFixture f;
        std::future<void> stop;
        Y_DEFER
        {
            for (const auto& channel: f.ChannelFactory->Channels) {
                channel->Closed.TrySetValue(NProto::TError{});
            }
        };

        f.ChannelFactory->PrepareChannel = [&](TTestChannel& channel)
        {
            channel.DeferClose = true;
            peer->Close();
        };
        f.Peers->Start();
        peer = f.CreatePeer("host", 1111, {});
        const auto pending = peer->GetRequestChannel();
        f.Connect();
        f.Hello();
        const auto channel = f.ChannelFactory->Channels.at(0);
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            Wait(pending).GetError().GetCode());
        UNIT_ASSERT(channel->Closing.load());
        UNIT_ASSERT(!channel->Closed.GetFuture().HasValue());

        auto stopEntered = NewPromise<void>();
        f.Connector->OnStop = [stopEntered]() mutable
        {
            stopEntered.TrySetValue();
        };
        stop = std::async(std::launch::async, [&] { f.Peers->Stop(); });
        const bool started =
            stopEntered.GetFuture().Wait(TDuration::Seconds(5));
        const bool waits = stop.wait_for(1s) == std::future_status::timeout;
        channel->Closed.SetValue(NProto::TError{});
        stop.get();
        UNIT_ASSERT(started);
        UNIT_ASSERT(waits);
    }

    Y_UNIT_TEST(CloseDuringActivationCompletesAttemptWhenChannelCloseThrows)
    {
        IPeerPtr peer;
        TFixture f;
        Y_DEFER
        {
            for (const auto& channel: f.ChannelFactory->Channels) {
                channel->Closed.TrySetValue(NProto::TError{});
            }
        };

        f.ChannelFactory->PrepareChannel = [&](TTestChannel& channel)
        {
            channel.OnClose = []
            {
                throw std::runtime_error("close failed");
            };
            channel.OnActivate = [&]
            {
                peer->Close();
            };
        };
        f.Peers->Start();
        peer = f.CreatePeer("host", 1111, {});
        const auto pending = peer->GetRequestChannel();
        f.Connect();
        f.Hello();

        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            Wait(pending).GetError().GetCode());
        UNIT_ASSERT(peer->GetStatus().State == EPeerState::Disconnected);
        // The channel was never established.
        UNIT_ASSERT_VALUES_EQUAL(0, f.Metrics->Closes.size());
    }

    Y_UNIT_TEST(ActivationFailureCompletesAttemptWhenChannelCloseThrows)
    {
        TFixture f;
        Y_DEFER
        {
            for (const auto& channel: f.ChannelFactory->Channels) {
                channel->Closed.TrySetValue(NProto::TError{});
            }
        };

        auto handler = std::make_shared<TTestHostHandler>();
        f.ChannelFactory->PrepareChannel = [](TTestChannel& channel)
        {
            channel.OnClose = []
            {
                throw std::runtime_error("close failed");
            };
            channel.OnActivate = []
            {
                throw std::runtime_error("activate failed");
            };
        };
        f.Peers->Start();
        const auto peer = f.CreatePeer("host", 1111, handler);
        const auto pending = peer->GetRequestChannel();
        f.Connect();
        f.Hello();

        const auto error = Wait(pending).GetError();
        UNIT_ASSERT_VALUES_EQUAL(E_FAIL, error.GetCode());
        UNIT_ASSERT_VALUES_EQUAL("activate failed", error.GetMessage());
        UNIT_ASSERT_VALUES_EQUAL(1, handler->Unavailable.load());
        f.ChannelFactory->PrepareChannel = {};
        f.Retry();
        const auto next = peer->GetRequestChannel();
        f.Connect(1);
        f.Hello(1);
        UNIT_ASSERT(!HasError(Wait(next).GetError()));
        UNIT_ASSERT_VALUES_EQUAL(1, handler->Connects.load());
    }

    Y_UNIT_TEST(ReportsHostChannelStateAndRetriesWithoutIo)
    {
        TFixture f;
        auto handler = std::make_shared<TTestHostHandler>();
        f.Peers->Start();
        const auto peer = f.CreatePeer("selected-host", 1111, handler);
        UNIT_ASSERT_VALUES_EQUAL(1, f.Resolver->Requests.size());
        UNIT_ASSERT_VALUES_EQUAL("selected-host", f.Resolver->Requests[0].Host);
        UNIT_ASSERT_VALUES_EQUAL(1, f.Connector->Requests.size());
        UNIT_ASSERT(peer->GetStatus().State == EPeerState::Connecting);
        auto failed = peer->GetRequestChannel();
        f.Connector->Requests[0].Promise.SetValue(
            MakeError(E_IO, "connection refused"));
        UNIT_ASSERT_VALUES_EQUAL(E_IO, Wait(failed).GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(1, handler->Unavailable.load());
        UNIT_ASSERT_VALUES_EQUAL(0, handler->Disconnects.load());
        UNIT_ASSERT_VALUES_EQUAL(1, peer->GetStatus().ConnectionFailures);
        UNIT_ASSERT_VALUES_EQUAL(
            E_UNAVAILABLE,
            Wait(peer->GetRequestChannel()).GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(1, f.Connector->Requests.size());
        f.Retry();
        UNIT_ASSERT_VALUES_EQUAL(2, f.Connector->Requests.size());
        f.Connect(1);
        f.Hello();
        UNIT_ASSERT_VALUES_EQUAL(1, handler->Connects.load());
        UNIT_ASSERT(peer->GetStatus().State == EPeerState::Connected);
        f.ChannelFactory->Channels[0]->Close({});
        UNIT_ASSERT_VALUES_EQUAL(1, handler->Disconnects.load());
        f.Retry();
        UNIT_ASSERT_VALUES_EQUAL(3, f.Connector->Requests.size());
    }

    Y_UNIT_TEST(ScheduledRetryIsNotLostWhenPeerClockLags)
    {
        TFixture f;
        f.Peers->Start();
        const auto peer = f.CreatePeer("host", 1111, {});
        f.Connector->Requests.at(0).Promise.SetValue(
            MakeError(E_IO, "connection refused"));
        f.Timer->AdvanceTime(TDuration::MilliSeconds(999));
        UNIT_ASSERT_VALUES_EQUAL(
            E_UNAVAILABLE,
            Wait(peer->GetRequestChannel()).GetError().GetCode());

        f.Scheduler->AdvanceTime(TDuration::Seconds(1));
        f.Scheduler->RunAllScheduledTasksUntilNow();
        UNIT_ASSERT_VALUES_EQUAL(2, f.Connector->Requests.size());
        f.Connect(1);
        f.Hello();
        UNIT_ASSERT(peer->GetStatus().State == EPeerState::Connected);
    }

    Y_UNIT_TEST(EnforcesRetryBackoffDuringHostNotifications)
    {
        for (bool disconnect: {false, true}) {
            TRequestChannelFuture reentered;
            TFixture f;
            auto handler = std::make_shared<TTestHostHandler>();
            f.Peers->Start();
            const auto peer = f.CreatePeer("host", 1111, handler);
            auto getChannel = [&]
            {
                reentered = peer->GetRequestChannel();
            };
            handler->OnUnavailable = getChannel;
            handler->OnDisconnected = getChannel;
            if (disconnect) {
                f.Connect();
                f.Hello();
                f.ChannelFactory->Channels.at(0)->Close({});
            } else {
                f.Connector->Requests.at(0).Promise.SetValue(
                    MakeError(E_IO, "connection refused"));
            }
            UNIT_ASSERT(reentered.Initialized() && reentered.HasValue());
            UNIT_ASSERT_VALUES_EQUAL(
                E_UNAVAILABLE,
                Wait(reentered).GetError().GetCode());
            UNIT_ASSERT_VALUES_EQUAL(1, f.Resolver->Requests.size());
            UNIT_ASSERT_VALUES_EQUAL(1, f.Connector->Requests.size());

            f.Retry();
            UNIT_ASSERT_VALUES_EQUAL(2, f.Resolver->Requests.size());
            UNIT_ASSERT_VALUES_EQUAL(2, f.Connector->Requests.size());
            f.Connect(1);
            f.Hello(disconnect ? 1 : 0);
            UNIT_ASSERT(!HasError(Wait(peer->GetRequestChannel()).GetError()));
        }
    }

    Y_UNIT_TEST(ReportsRepeatedDnsFailuresAndRecoversWithoutIo)
    {
        TFixture f;
        f.Resolver->Deferred = true;
        auto handler = std::make_shared<TTestHostHandler>();
        f.Peers->Start();
        const auto registered = f.CreatePeer("host", 1111, handler);
        UNIT_ASSERT(f.Connector->Requests.empty());
        f.Resolver->Requests[0].Promise.SetValue(
            MakeError(E_UNAVAILABLE, "DNS failed"));
        UNIT_ASSERT_VALUES_EQUAL(1, handler->Unavailable.load());
        f.Retry();
        UNIT_ASSERT_VALUES_EQUAL(2, f.Resolver->Requests.size());
        f.Resolver->Requests[1].Promise.SetValue(
            MakeError(E_UNAVAILABLE, "DNS still failed"));
        UNIT_ASSERT_VALUES_EQUAL(2, handler->Unavailable.load());
        f.Retry();
        f.Resolver->Requests[2].Promise.SetValue(
            TVector<NInterconnect::TAddress>{
                NInterconnect::TAddress("127.0.0.1", 1111)});
        f.Connect();
        f.Hello();
        UNIT_ASSERT_VALUES_EQUAL(1, handler->Connects.load());
    }

    Y_UNIT_TEST(RetriesAllAddressesAndUsesNewDnsResultForNextAttempt)
    {
        TFixture f;
        f.Resolver->Deferred = true;
        f.Peers->Start();
        const auto peer = f.CreatePeer("host", 1111, {});
        const auto first = peer->GetRequestChannel();
        f.Resolver->Requests.at(0).Promise.SetValue(
            TVector<NInterconnect::TAddress>{
                NInterconnect::TAddress("127.0.0.1", 1111),
                NInterconnect::TAddress("127.0.0.1", 2222),
            });
        UNIT_ASSERT_VALUES_EQUAL(1, f.Connector->Requests.size());
        UNIT_ASSERT_VALUES_EQUAL(
            1111,
            f.Connector->Requests.at(0).Address.GetPort());
        auto firstConnect = f.Connector->Requests.at(0).Promise;
        firstConnect.SetValue(MakeError(E_IO, "first address failed"));
        UNIT_ASSERT_VALUES_EQUAL(2, f.Connector->Requests.size());
        UNIT_ASSERT_VALUES_EQUAL(
            2222,
            f.Connector->Requests.at(1).Address.GetPort());
        auto secondConnect = f.Connector->Requests.at(1).Promise;
        secondConnect.SetValue(MakeError(E_IO, "second address failed"));
        UNIT_ASSERT_VALUES_EQUAL(E_IO, Wait(first).GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(1, peer->GetStatus().ConnectionAttempts);
        UNIT_ASSERT_VALUES_EQUAL(1, peer->GetStatus().ConnectionFailures);

        f.Retry();
        const auto next = peer->GetRequestChannel();
        f.Resolver->Requests.at(1).Promise.SetValue(
            TVector<NInterconnect::TAddress>{
                NInterconnect::TAddress("127.0.0.1", 3333),
            });
        UNIT_ASSERT_VALUES_EQUAL(3, f.Connector->Requests.size());
        UNIT_ASSERT_VALUES_EQUAL(
            3333,
            f.Connector->Requests.at(2).Address.GetPort());
        f.Connect(2);
        f.Hello();
        UNIT_ASSERT(!HasError(Wait(next).GetError()));
        UNIT_ASSERT_VALUES_EQUAL(2, peer->GetStatus().ConnectionAttempts);
        UNIT_ASSERT_VALUES_EQUAL(1, peer->GetStatus().ConnectionFailures);
    }

    Y_UNIT_TEST(RotatesAddressesAfterAttemptTimeout)
    {
        for (const bool failRotatedAddress: {false, true}) {
            const auto config = MakeConfig();
            TFixture f(config);
            f.Resolver->Deferred = true;
            const TVector<NInterconnect::TAddress> addresses{
                NInterconnect::TAddress("127.0.0.1", 1111),
                NInterconnect::TAddress("127.0.0.1", 2222),
            };
            f.Peers->Start();
            const auto peer = f.CreatePeer("host", 1111, {});
            const auto first = peer->GetRequestChannel();
            f.Resolver->Requests.at(0).Promise.SetValue(addresses);
            UNIT_ASSERT_VALUES_EQUAL(
                1111,
                f.Connector->Requests.at(0).Address.GetPort());
            f.Timer->AdvanceTime(config.ConnectTimeout);
            f.Scheduler->AdvanceTime(config.ConnectTimeout);
            auto expired = f.Connector->Requests.at(0).Promise;
            expired.SetValue(MakeError(E_TIMEOUT, "connect timed out"));
            UNIT_ASSERT_VALUES_EQUAL(
                E_TIMEOUT,
                Wait(first).GetError().GetCode());

            f.Retry();
            UNIT_ASSERT_VALUES_EQUAL(2, f.Resolver->Requests.size());
            const auto next = peer->GetRequestChannel();
            f.Resolver->Requests.at(1).Promise.SetValue(addresses);
            UNIT_ASSERT_VALUES_EQUAL(2, f.Connector->Requests.size());
            UNIT_ASSERT_VALUES_EQUAL(
                2222,
                f.Connector->Requests.at(1).Address.GetPort());
            UNIT_ASSERT_VALUES_EQUAL(
                config.ConnectTimeout,
                f.Connector->Requests.at(1).Timeout);

            size_t connectIndex = 1;
            if (failRotatedAddress) {
                auto refused = f.Connector->Requests.at(1).Promise;
                refused.SetValue(MakeError(E_IO, "connection refused"));
                UNIT_ASSERT_VALUES_EQUAL(3, f.Connector->Requests.size());
                UNIT_ASSERT_VALUES_EQUAL(
                    1111,
                    f.Connector->Requests.at(2).Address.GetPort());
                connectIndex = 2;
            }
            f.Connect(connectIndex);
            f.Hello();
            UNIT_ASSERT(!HasError(Wait(next).GetError()));
        }
    }

    Y_UNIT_TEST(ImmediateConnectionFailuresDoNotRecurse)
    {
        enum class EStep
        {
            Connect,
            Hello,
        };

        constexpr size_t AddressCount = 10000;
        for (const auto step: {EStep::Connect, EStep::Hello}) {
            TFixture f;
            f.Resolver->Deferred = true;
            auto handler = std::make_shared<TTestHostHandler>();
            if (step == EStep::Connect) {
                f.Connector->ConnectResult = MakeFuture<TSocketResult>(
                    MakeError(E_REJECTED, "connect rejected"));
            } else {
                f.Connector->ConnectResult =
                    MakeFuture<TSocketResult>(MakeSocket());
                f.Handshake->ConnectResult =
                    MakeFuture<TConnectHandshakeResult>(
                        MakeError(E_REJECTED, "hello rejected"));
            }
            TVector<NInterconnect::TAddress> addresses(
                AddressCount,
                NInterconnect::TAddress("127.0.0.1", 1111));
            f.Peers->Start();
            const auto peer = f.CreatePeer("host", 1111, handler);
            const auto pending = peer->GetRequestChannel();
            f.Resolver->Requests.at(0).Promise.SetValue(std::move(addresses));

            UNIT_ASSERT_VALUES_EQUAL(
                E_REJECTED,
                Wait(pending).GetError().GetCode());
            UNIT_ASSERT_VALUES_EQUAL(
                AddressCount,
                f.Connector->Requests.size());
            UNIT_ASSERT_VALUES_EQUAL(
                step == EStep::Hello ? AddressCount : 0,
                f.Handshake->Requests.size());
            UNIT_ASSERT_VALUES_EQUAL(1, peer->GetStatus().ConnectionFailures);
            UNIT_ASSERT_VALUES_EQUAL(1, handler->Unavailable.load());
        }
    }

    Y_UNIT_TEST(EmptyDnsResultFailsAndRetries)
    {
        TFixture f;
        f.Resolver->Deferred = true;
        auto handler = std::make_shared<TTestHostHandler>();
        f.Peers->Start();
        const auto peer = f.CreatePeer("host", 1111, handler);
        auto pending = peer->GetRequestChannel();
        f.Resolver->Requests.at(0).Promise.SetValue(
            TVector<NInterconnect::TAddress>{});

        UNIT_ASSERT_VALUES_EQUAL(
            E_UNAVAILABLE,
            Wait(pending).GetError().GetCode());
        UNIT_ASSERT(f.Connector->Requests.empty());
        UNIT_ASSERT(f.ChannelFactory->Channels.empty());
        UNIT_ASSERT_VALUES_EQUAL(1, handler->Unavailable.load());
        UNIT_ASSERT_VALUES_EQUAL(1, peer->GetStatus().ConnectionFailures);
        UNIT_ASSERT(peer->GetStatus().State == EPeerState::Disconnected);

        f.Resolver->Deferred = false;
        f.Retry();
        UNIT_ASSERT_VALUES_EQUAL(1, f.Connector->Requests.size());
        f.Connect();
        f.Hello();
        UNIT_ASSERT(!HasError(Wait(peer->GetRequestChannel()).GetError()));
        UNIT_ASSERT_VALUES_EQUAL(1, handler->Connects.load());
    }

    Y_UNIT_TEST(PassesDnsDeadlineAndRetriesAfterResolverTimeout)
    {
        const auto config = MakeConfig();
        TFixture f(config);
        f.Resolver->Deferred = true;
        auto handler = std::make_shared<TTestHostHandler>();
        f.Peers->Start();
        const auto before = TMonotonic::Now();
        const auto peer = f.CreatePeer("host", 1111, handler);
        const auto after = TMonotonic::Now();
        auto pending = peer->GetRequestChannel();
        const auto deadline = f.Resolver->Requests.at(0).Deadline;
        f.Resolver->Requests.at(0).Promise.SetValue(
            MakeError(E_TIMEOUT, "DNS deadline expired"));

        UNIT_ASSERT(deadline >= before + config.ConnectTimeout);
        UNIT_ASSERT(deadline <= after + config.ConnectTimeout);
        UNIT_ASSERT_VALUES_EQUAL(E_TIMEOUT, Wait(pending).GetError().GetCode());
        UNIT_ASSERT(f.Connector->Requests.empty());
        UNIT_ASSERT_VALUES_EQUAL(1, handler->Unavailable.load());
        UNIT_ASSERT_VALUES_EQUAL(1, peer->GetStatus().ConnectionFailures);

        f.Resolver->Deferred = false;
        f.Retry();
        auto replacement = peer->GetRequestChannel();
        UNIT_ASSERT_VALUES_EQUAL(1, f.Connector->Requests.size());
        f.Connect();
        f.Hello();
        UNIT_ASSERT(!HasError(Wait(replacement).GetError()));
        UNIT_ASSERT_VALUES_EQUAL(1, handler->Connects.load());
    }

    Y_UNIT_TEST(PendingDnsDoesNotBlockAnotherPeerAndRetiredResultIsIgnored)
    {
        TFixture f;
        f.Resolver->Deferred = true;
        auto retired = std::make_shared<TTestHostHandler>();
        auto current = std::make_shared<TTestHostHandler>();
        f.Peers->Start();
        const auto peer = f.CreatePeer("slow-host", 1111, retired);
        const auto registered = f.CreatePeer("other-host", 2222, current);
        UNIT_ASSERT_VALUES_EQUAL(2, f.Resolver->Requests.size());
        f.Resolver->Requests[1].Promise.SetValue(
            TVector<NInterconnect::TAddress>{
                NInterconnect::TAddress("127.0.0.1", 2222)});
        f.Connect();
        f.Hello();
        UNIT_ASSERT_VALUES_EQUAL(1, current->Connects.load());
        peer->Close();
        f.Resolver->Requests[0].Promise.SetValue(
            TVector<NInterconnect::TAddress>{
                NInterconnect::TAddress("127.0.0.1", 1111)});
        UNIT_ASSERT_VALUES_EQUAL(1, f.Connector->Requests.size());
        UNIT_ASSERT_VALUES_EQUAL(0, retired->Connects.load());
        UNIT_ASSERT_VALUES_EQUAL(0, retired->Unavailable.load());
    }

    Y_UNIT_TEST(PeersAreIndependent)
    {
        TFixture f;
        f.Peers->Start();
        const auto first = f.CreatePeer("host", 1111, {});
        const auto second = f.CreatePeer("host", 2222, {});
        UNIT_ASSERT(bool(first));
        UNIT_ASSERT(bool(second));
        UNIT_ASSERT(first != second);
        first->Close();
        const auto third = f.CreatePeer("host", 3333, {});
        UNIT_ASSERT(bool(third));
        UNIT_ASSERT(third != first);
        UNIT_ASSERT(third != second);
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            Wait(first->GetRequestChannel()).GetError().GetCode());
    }

    Y_UNIT_TEST(DestroysHandlerOutsideManagerLock)
    {
        std::future<TPeerStatus> status;
        bool destroyedOutsideLock = false;
        TFixture f;
        auto handler = std::make_shared<TTestHostHandler>();
        f.Peers->Start();
        const auto peer = f.CreatePeer("host", 1111, handler);
        handler->OnDestroyed = [&, weak = std::weak_ptr<IPeer>(peer)]
        {
            if (auto peer = weak.lock()) {
                status = std::async(
                    std::launch::async,
                    [peer] { return peer->GetStatus(); });
                destroyedOutsideLock =
                    status.wait_for(5s) == std::future_status::ready;
            }
        };
        handler.reset();
        peer->Close();

        UNIT_ASSERT(status.valid());
        UNIT_ASSERT(status.get().State == EPeerState::Disconnected);
        UNIT_ASSERT(destroyedOutsideLock);
    }

    Y_UNIT_TEST(ReleasingLastPeerCancelsAttempt)
    {
        TFixture f;
        f.Peers->Start();
        auto peer = f.CreatePeer("host", 1111, {});
        auto pending = peer->GetRequestChannel();
        auto retained = peer;
        peer.reset();
        UNIT_ASSERT(!pending.HasValue());
        retained.reset();
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            Wait(pending).GetError().GetCode());
        const auto replacement = f.CreatePeer("other-host", 2222, {});
        replacement->Close();
        replacement->Close();
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            Wait(replacement->GetRequestChannel()).GetError().GetCode());
    }

    Y_UNIT_TEST(ReleasingLastConnectedPeerClosesChannel)
    {
        TFixture f;
        f.Peers->Start();
        auto peer = f.CreatePeer("host", 1111, {});
        std::weak_ptr<IPeer> weak = peer;
        f.Connect();
        f.Hello();
        const auto channel = Wait(peer->GetRequestChannel()).ExtractResult();
        peer.reset();

        UNIT_ASSERT(weak.expired());
        UNIT_ASSERT(channel->WhenClosed().HasValue());
        f.Retry();
        UNIT_ASSERT_VALUES_EQUAL(1, f.Connector->Requests.size());
    }

    Y_UNIT_TEST(ReleasingPeerFromConnectedCallback)
    {
        IPeerPtr peer;
        TFixture f;
        auto handler = std::make_shared<TTestHostHandler>();
        handler->OnConnected = [&]
        {
            peer.reset();
        };
        f.Peers->Start();
        peer = f.CreatePeer("host", 1111, handler);
        std::weak_ptr<IPeer> weak = peer;
        const auto pending = peer->GetRequestChannel();
        f.Connect();
        f.Hello();

        const auto [channel, error] = Wait(pending);
        UNIT_ASSERT_C(!HasError(error), FormatError(error));
        UNIT_ASSERT(weak.expired());
        UNIT_ASSERT(channel->WhenClosed().HasValue());
        f.Retry();
        UNIT_ASSERT_VALUES_EQUAL(1, f.Connector->Requests.size());
    }

    Y_UNIT_TEST(ReleasingPeerFromCancelledContinuation)
    {
        IPeerPtr peer;
        TFixture f;
        f.Peers->Start();
        peer = f.CreatePeer("host", 1111, {});
        std::weak_ptr<IPeer> weak = peer;
        const auto pending = peer->GetRequestChannel();
        pending.Subscribe([&](const auto&) { peer.reset(); });
        peer->Close();

        UNIT_ASSERT(weak.expired());
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            Wait(pending).GetError().GetCode());
    }

    Y_UNIT_TEST(ReleasingLastPeerRacesStop)
    {
        for (size_t i = 0; i < 32; ++i) {
            TFixture f;
            f.Peers->Start();
            auto peer = f.CreatePeer("host", 1111, {});
            const auto pending = peer->GetRequestChannel();
            auto released = std::async(
                std::launch::async,
                [peer = std::move(peer)]() mutable { peer.reset(); });
            f.Peers->Stop();
            const bool completed = pending.HasValue();
            released.get();

            UNIT_ASSERT(completed);
            UNIT_ASSERT_VALUES_EQUAL(
                E_REJECTED,
                Wait(pending).GetError().GetCode());
        }
    }

    Y_UNIT_TEST(ClosingPeerCancelsScheduledReconnect)
    {
        TFixture f;
        auto handler = std::make_shared<TTestHostHandler>();
        f.Peers->Start();
        const auto peer = f.CreatePeer("host", 1111, handler);
        f.Connector->Requests[0].Promise.SetValue(MakeError(E_IO, "failed"));
        UNIT_ASSERT_VALUES_EQUAL(1, handler->Unavailable.load());
        peer->Close();
        f.Retry();
        UNIT_ASSERT_VALUES_EQUAL(1, f.Resolver->Requests.size());
        UNIT_ASSERT_VALUES_EQUAL(1, f.Connector->Requests.size());
    }

    Y_UNIT_TEST(SerializesReentrantHostNotificationsOutsidePeerLock)
    {
        IPeerPtr peer;
        TFixture f;
        auto handler = std::make_shared<TTestHostHandler>();
        std::future<TPeerStatus> status;
        bool queriedOutsideLock = false;
        bool connectedCallback = false;
        bool nested = false;
        handler->OnConnected = [&]
        {
            connectedCallback = true;
            status = std::async(
                std::launch::async,
                [peer] { return peer->GetStatus(); });
            queriedOutsideLock =
                status.wait_for(5s) == std::future_status::ready;
            f.ChannelFactory->Channels.at(0)->Close({});
            connectedCallback = false;
        };
        handler->OnDisconnected = [&]
        {
            nested = connectedCallback;
        };
        f.Peers->Start();
        peer = f.CreatePeer("host", 1111, handler);
        f.Connect();
        f.Hello();
        UNIT_ASSERT_VALUES_EQUAL(1, handler->Connects.load());
        UNIT_ASSERT_VALUES_EQUAL(1, handler->Disconnects.load());
        UNIT_ASSERT(!nested);
        UNIT_ASSERT(status.valid());
        const auto snapshot = status.get();
        UNIT_ASSERT(queriedOutsideLock);
        UNIT_ASSERT(snapshot.State == EPeerState::Connected);
    }

    Y_UNIT_TEST(CloseFromNotificationPreservesQueuedEvents)
    {
        IPeerPtr peer;
        TFixture f;
        auto handler = std::make_shared<TTestHostHandler>();
        handler->OnConnected = [&]
        {
            f.ChannelFactory->Channels.at(0)->Close({});
            peer->Close();
        };
        f.Peers->Start();
        peer = f.CreatePeer("host", 1111, handler);
        const auto pending = peer->GetRequestChannel();
        f.Connect();
        f.Hello();

        UNIT_ASSERT(!HasError(Wait(pending).GetError()));
        UNIT_ASSERT_VALUES_EQUAL(1, handler->Connects.load());
        UNIT_ASSERT_VALUES_EQUAL(1, handler->Disconnects.load());
        UNIT_ASSERT(peer->GetStatus().State == EPeerState::Disconnected);
    }

    Y_UNIT_TEST(ShutdownIgnoresResolutionCompletingAfterRequestStop)
    {
        TFixture f;
        f.Resolver->Deferred = true;
        auto handler = std::make_shared<TTestHostHandler>();
        f.Peers->Start();
        const auto registered = f.CreatePeer("host", 1111, handler);
        UNIT_ASSERT_VALUES_EQUAL(1, f.Resolver->Requests.size());
        auto resolved = f.Resolver->Requests[0].Promise;
        f.Peers->RequestStop();
        resolved.SetValue(
            TVector<NInterconnect::TAddress>{
                NInterconnect::TAddress("127.0.0.1", 1111)});
        f.Peers->Stop();
        f.Retry();
        UNIT_ASSERT(f.Connector->Requests.empty());
        UNIT_ASSERT_VALUES_EQUAL(0, handler->Connects.load());
        UNIT_ASSERT_VALUES_EQUAL(0, handler->Unavailable.load());
    }

    Y_UNIT_TEST(NotifiesHostAboutDisconnectedChannel)
    {
        TFixture f;
        auto handler = std::make_shared<TTestHostHandler>();
        f.Peers->Start();
        const auto peer = f.CreatePeer("127.0.0.1", 1111, handler);

        auto connected = peer->GetRequestChannel();
        f.Connect();
        f.Hello();
        UNIT_ASSERT(!HasError(Wait(connected).GetError()));
        f.ChannelFactory->Channels[0]->Close({});
        UNIT_ASSERT_VALUES_EQUAL(1, handler->Disconnects.load());
        f.Retry();

        auto reconnected = peer->GetRequestChannel();
        f.Connect(1);
        f.Hello(1);
        UNIT_ASSERT(!HasError(Wait(reconnected).GetError()));
        peer->Close();
        UNIT_ASSERT_VALUES_EQUAL(1, handler->Disconnects.load());
    }

    Y_UNIT_TEST(PeersStayOnTheirHostAndIgnoreRetiredAttempts)
    {
        TFixture f;
        f.Peers->Start();
        const auto firstPeer = f.CreatePeer("127.0.0.1", 1111, {});
        const auto secondPeer = f.CreatePeer("127.0.0.1", 2222, {});
        auto retired = firstPeer->GetRequestChannel();
        auto current = secondPeer->GetRequestChannel();
        UNIT_ASSERT_VALUES_EQUAL(
            1111,
            f.Connector->Requests[0].Address.GetPort());
        UNIT_ASSERT_VALUES_EQUAL(
            2222,
            f.Connector->Requests[1].Address.GetPort());
        firstPeer->Close();
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            Wait(retired).GetError().GetCode());
        f.Connect(0);
        UNIT_ASSERT(f.Handshake->Requests.empty());
        f.Connect(1);
        f.Hello();
        UNIT_ASSERT(!HasError(Wait(current).GetError()));
        UNIT_ASSERT(
            secondPeer->GetRequestChannel().GetValue().GetResult() ==
            f.ChannelFactory->Channels[0]);
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            Wait(firstPeer->GetRequestChannel()).GetError().GetCode());
        secondPeer->Close();
        UNIT_ASSERT(f.ChannelFactory->Channels[0]->Closing);
    }

    Y_UNIT_TEST(ClosingPeerDuringHelloIgnoresLateResult)
    {
        TFixture f;
        f.Peers->Start();
        const auto firstPeer = f.CreatePeer("127.0.0.1", 1111, {});
        auto retired = firstPeer->GetRequestChannel();
        f.Connect();
        firstPeer->Close();
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            Wait(retired).GetError().GetCode());
        const auto secondPeer = f.CreatePeer("127.0.0.1", 2222, {});
        auto current = secondPeer->GetRequestChannel();
        f.Hello();
        UNIT_ASSERT(f.ChannelFactory->Channels.empty());
        f.Connect(1);
        f.Hello(1);
        UNIT_ASSERT(!HasError(Wait(current).GetError()));
    }
    Y_UNIT_TEST(CoalescesConcurrentCallsAndReusesEstablishedChannel)
    {
        TFixture f;
        f.Peers->Start();
        const auto peer = f.CreatePeer("127.0.0.1", 39602, {});
        std::array<std::future<TRequestChannelFuture>, 32> callers;
        for (auto& caller: callers) {
            caller = std::async(
                std::launch::async,
                [&] { return peer->GetRequestChannel(); });
        }
        TVector<TRequestChannelFuture> results;
        for (auto& caller: callers) {
            results.push_back(caller.get());
        }
        UNIT_ASSERT_VALUES_EQUAL(1, f.Connector->Requests.size());
        f.Connect();
        UNIT_ASSERT_VALUES_EQUAL(1, f.Handshake->Requests.size());
        f.Hello();
        for (const auto& result: results) {
            auto [channel, error] = Wait(result);
            UNIT_ASSERT_C(!HasError(error), FormatError(error));
            UNIT_ASSERT(channel == f.ChannelFactory->Channels[0]);
        }
        UNIT_ASSERT(
            Wait(peer->GetRequestChannel()).GetResult() ==
            f.ChannelFactory->Channels[0]);
        UNIT_ASSERT_VALUES_EQUAL(1, f.Connector->Requests.size());
    }

    Y_UNIT_TEST(EstablishedPeerUsesCachedCloseFuture)
    {
        TFixture f;
        f.Peers->Start();
        const auto peer = f.CreatePeer("host", 1111, {});
        f.Connect();
        f.Hello();
        const auto channel = f.ChannelFactory->Channels.at(0);
        channel->OnWhenClosed = []
        {
            throw std::runtime_error("use the cached close future");
        };

        UNIT_ASSERT(peer->GetStatus().State == EPeerState::Connected);
        UNIT_ASSERT(Wait(peer->GetRequestChannel()).GetResult() == channel);
        channel->Close({});
        UNIT_ASSERT(peer->GetStatus().State == EPeerState::Disconnected);
        UNIT_ASSERT_VALUES_EQUAL(
            E_UNAVAILABLE,
            Wait(peer->GetRequestChannel()).GetError().GetCode());
    }

    Y_UNIT_TEST(OtherPeersRemainUsableWhileOneChannelGetterIsBlocked)
    {
        TFixture f;
        f.Peers->Start();
        const auto first = f.CreatePeer("host-a", 1111, {});
        const auto second = f.CreatePeer("host-b", 2222, {});
        f.Connect(0);
        f.Connect(1);
        f.Hello(1);
        const auto secondChannel = f.ChannelFactory->Channels.at(0);

        auto entered = NewPromise<void>();
        auto release = NewPromise<void>();
        std::future<void> activation;
        std::future<TPeerStatus> otherStatus;
        std::future<TRequestChannelFuture> lookup;
        Y_DEFER
        {
            release.TrySetValue();
        };

        f.ChannelFactory->PrepareChannel = [&](TTestChannel& channel)
        {
            channel.OnWhenClosed = [&]
            {
                entered.TrySetValue();
                release.GetFuture().GetValueSync();
            };
        };
        activation = std::async(std::launch::async, [&] { f.Hello(0); });
        const bool blocked = entered.GetFuture().Wait(TDuration::Seconds(5));
        lookup = std::async(
            std::launch::async,
            [&] { return second->GetRequestChannel(); });
        const bool ready = lookup.wait_for(5s) == std::future_status::ready;
        otherStatus =
            std::async(std::launch::async, [&] { return second->GetStatus(); });
        const bool statusReady =
            otherStatus.wait_for(5s) == std::future_status::ready;
        release.SetValue();

        activation.get();
        UNIT_ASSERT(first->GetStatus().State == EPeerState::Connected);
        const auto channel = lookup.get();
        UNIT_ASSERT(blocked);
        UNIT_ASSERT(ready);
        UNIT_ASSERT(statusReady);
        UNIT_ASSERT(otherStatus.get().State == EPeerState::Connected);
        UNIT_ASSERT(Wait(channel).GetResult() == secondChannel);
    }

    Y_UNIT_TEST(WithdrawsReadyChannelBeforeClosingIt)
    {
        for (bool stopManager: {false, true}) {
            TFixture f;
            f.Peers->Start();
            const auto peer = f.CreatePeer("host", 1111, {});
            f.Connect();
            f.Hello();
            TRequestChannelFuture duringClose;
            f.ChannelFactory->Channels.at(0)->OnClose = [&]
            {
                duringClose = peer->GetRequestChannel();
            };
            if (stopManager) {
                f.Peers->RequestStop();
            } else {
                peer->Close();
            }
            UNIT_ASSERT_VALUES_EQUAL(
                E_REJECTED,
                Wait(duringClose).GetError().GetCode());
        }
    }

    Y_UNIT_TEST(AcceptsSuccessfulHelloAfterConnectDeadline)
    {
        TFixture f;
        f.Resolver->Deferred = true;
        f.Peers->Start();
        const auto peer = f.CreatePeer("127.0.0.1", 39602, {});
        auto result = peer->GetRequestChannel();
        f.Timer->AdvanceTime(TDuration::MilliSeconds(30));
        f.Resolver->Requests.at(0).Promise.SetValue(
            TVector<NInterconnect::TAddress>{
                NInterconnect::TAddress("127.0.0.1", 39602),
            });
        UNIT_ASSERT_VALUES_EQUAL(
            TDuration::MilliSeconds(70),
            f.Connector->Requests[0].Timeout);
        f.Timer->AdvanceTime(TDuration::MilliSeconds(40));
        f.Connect();
        UNIT_ASSERT_VALUES_EQUAL(
            TDuration::MilliSeconds(30),
            f.Handshake->Requests[0].Timeout);
        f.Timer->AdvanceTime(TDuration::MilliSeconds(30));
        f.Hello();
        const auto ready = Wait(result);
        UNIT_ASSERT_C(
            !HasError(ready.GetError()),
            FormatError(ready.GetError()));
        UNIT_ASSERT(ready.GetResult() == f.ChannelFactory->Channels.at(0));
        f.Retry();
        UNIT_ASSERT_VALUES_EQUAL(1, f.Connector->Requests.size());
    }

    Y_UNIT_TEST(PreservesHelloErrorAfterConnectDeadline)
    {
        TFixture f;
        f.Peers->Start();
        const auto peer = f.CreatePeer("127.0.0.1", 39602, {});
        auto result = peer->GetRequestChannel();
        f.Connect();
        f.Timer->AdvanceTime(TDuration::MilliSeconds(100));
        f.Handshake->Requests.at(0).Promise.SetValue(
            MakeError(E_TRANSPORT_ERROR, "hello rejected"));
        UNIT_ASSERT_VALUES_EQUAL(
            E_TRANSPORT_ERROR,
            Wait(result).GetError().GetCode());
        UNIT_ASSERT(f.ChannelFactory->Channels.empty());
    }

    Y_UNIT_TEST(KeepsChannelWhenActivationFinishesAfterConnectDeadline)
    {
        TFixture f;
        f.ChannelFactory->PrepareChannel = [&](TTestChannel& channel)
        {
            channel.OnActivate = [&]
            {
                f.Timer->AdvanceTime(TDuration::MilliSeconds(100));
            };
        };
        f.Peers->Start();
        const auto peer = f.CreatePeer("127.0.0.1", 39602, {});
        auto result = peer->GetRequestChannel();
        f.Connect();
        f.Hello();
        const auto ready = Wait(result);
        UNIT_ASSERT_C(
            !HasError(ready.GetError()),
            FormatError(ready.GetError()));
        UNIT_ASSERT(ready.GetResult() == f.ChannelFactory->Channels.at(0));
        UNIT_ASSERT(!ready.GetResult()->WhenClosed().HasValue());
    }

    Y_UNIT_TEST(DoesNotStartHelloAfterTcpBudgetExpires)
    {
        TFixture f;
        f.Peers->Start();
        const auto peer = f.CreatePeer("127.0.0.1", 39602, {});
        auto result = peer->GetRequestChannel();
        f.Timer->AdvanceTime(TDuration::MilliSeconds(100));
        f.Connect();
        UNIT_ASSERT(f.Handshake->Requests.empty());
        UNIT_ASSERT_VALUES_EQUAL(E_TIMEOUT, Wait(result).GetError().GetCode());
    }

    Y_UNIT_TEST(ReconnectsAfterDisconnectInBackground)
    {
        TFixture f;
        f.Peers->Start();
        const auto peer = f.CreatePeer("127.0.0.1", 39602, {});
        auto first = peer->GetRequestChannel();
        f.Connect();
        f.Hello();
        auto channel = Wait(first).ExtractResult();
        channel->Close({});
        UNIT_ASSERT_VALUES_EQUAL(1, f.Connector->Requests.size());
        f.Retry();
        UNIT_ASSERT_VALUES_EQUAL(2, f.Connector->Requests.size());
        auto next = peer->GetRequestChannel();
        f.Connect(1);
        f.Hello(1);
        auto [replacement, error] = Wait(next);
        UNIT_ASSERT_C(!HasError(error), FormatError(error));
        UNIT_ASSERT(replacement != channel);
    }

    Y_UNIT_TEST(EarlyDisconnectAndLateActivationDoNotReplaceNewGeneration)
    {
        TFixture f;
        f.Peers->Start();
        const auto peer = f.CreatePeer("127.0.0.1", 39602, {});
        TRequestChannelFuture next;
        f.ChannelFactory->PrepareChannel = [&](TTestChannel& channel)
        {
            if (f.ChannelFactory->Channels.size() == 1) {
                channel.OnActivate = [&]
                {
                    f.ChannelFactory->Channels[0]->Close({});
                    f.Retry();
                    next = peer->GetRequestChannel();
                    f.Connect(1);
                    f.Hello(1);
                };
            }
        };
        auto first = peer->GetRequestChannel();
        f.Connect();
        f.Hello();
        UNIT_ASSERT_VALUES_EQUAL(
            E_TRANSPORT_ERROR,
            Wait(first).GetError().GetCode());
        UNIT_ASSERT(Wait(next).GetResult() == f.ChannelFactory->Channels[1]);
        UNIT_ASSERT(
            Wait(peer->GetRequestChannel()).GetResult() ==
            f.ChannelFactory->Channels[1]);
    }

    Y_UNIT_TEST(ReportsTransportCloseTakenByLocalClose)
    {
        TFixture f;
        IPeerPtr peer;
        // WhenClosed() is ready before its callbacks run. The first subscriber
        // runs before OnClosed() and closes the peer, as an owner would.
        f.ChannelFactory->PrepareChannel = [&](TTestChannel& channel)
        {
            if (f.ChannelFactory->Channels.size() == 1) {
                channel.Closed.GetFuture().Subscribe(
                    [&peer](const auto& future) mutable
                    {
                        Y_UNUSED(future);

                        peer->Close();
                    });
            }
        };
        f.Peers->Start();
        peer = f.CreatePeer("host", 1111, {});
        const auto first = peer->GetRequestChannel();
        f.Connect();
        f.Hello();
        UNIT_ASSERT(!HasError(Wait(first).GetError()));

        f.ChannelFactory->Channels.at(0)->Closed.SetValue(
            MakeError(E_TRANSPORT_ERROR, "connection lost"));
        UNIT_ASSERT_VALUES_EQUAL(1, f.Metrics->Closes.size());
        UNIT_ASSERT(
            f.Metrics->Closes.at(0) == EChannelCloseReason::TransportError);
        UNIT_ASSERT(f.Metrics->State == EPeerState::Disconnected);
    }

    Y_UNIT_TEST(LateCloseCallbackCannotEvictNewGeneration)
    {
        TFixture f;
        IPeerPtr peer;
        TRequestChannelFuture next;
        // WhenClosed() is ready before its callbacks run. The first subscriber
        // runs before OnClosed() and takes the closed channel, as a request
        // would.
        f.ChannelFactory->PrepareChannel = [&](TTestChannel& channel)
        {
            if (f.ChannelFactory->Channels.size() == 1) {
                channel.Closed.GetFuture().Subscribe(
                    [&next, &peer, &f](const auto& future)
                    {
                        Y_UNUSED(future);

                        next = peer->GetRequestChannel();
                        f.Connect(1);
                        f.Hello(1);
                    });
            }
        };
        f.Peers->Start();
        peer = f.CreatePeer("host", 1111, {});
        const auto first = peer->GetRequestChannel();
        f.Connect();
        f.Hello();
        UNIT_ASSERT(!HasError(Wait(first).GetError()));

        f.ChannelFactory->Channels.at(0)->Closed.SetValue(
            MakeError(E_TRANSPORT_ERROR, "connection lost"));
        UNIT_ASSERT_VALUES_EQUAL(1, f.Metrics->Closes.size());
        UNIT_ASSERT(
            f.Metrics->Closes.at(0) == EChannelCloseReason::TransportError);
        UNIT_ASSERT(!HasError(Wait(next).GetError()));
        UNIT_ASSERT(f.Metrics->State == EPeerState::Connected);
        auto reused = peer->GetRequestChannel();
        UNIT_ASSERT(reused.HasValue());
        UNIT_ASSERT(
            reused.GetValue().GetResult() == next.GetValue().GetResult());
        UNIT_ASSERT_VALUES_EQUAL(1, f.Metrics->Closes.size());
        UNIT_ASSERT_VALUES_EQUAL(2, f.Connector->Requests.size());
    }

    Y_UNIT_TEST(DoesNotPublishChannelUntilActivationReturns)
    {
        TFixture f;
        f.Peers->Start();
        const auto peer = f.CreatePeer("127.0.0.1", 39602, {});
        TRequestChannelFuture joined;
        f.ChannelFactory->PrepareChannel = [&](TTestChannel& channel)
        {
            channel.OnActivate = [&]
            {
                joined = peer->GetRequestChannel();
                UNIT_ASSERT(!joined.HasValue());
            };
        };
        auto first = peer->GetRequestChannel();
        f.Connect();
        f.Hello();
        const auto result = Wait(first);
        UNIT_ASSERT_C(
            !HasError(result.GetError()),
            FormatError(result.GetError()));
        UNIT_ASSERT(result.GetResult() == Wait(joined).GetResult());
    }

    Y_UNIT_TEST(StopRejectsAttemptsAndIgnoresLateConnectOrHello)
    {
        for (bool connected: {false, true}) {
            TFixture f;
            f.Peers->Start();
            const auto peer = f.CreatePeer("127.0.0.1", 39602, {});
            auto result = peer->GetRequestChannel();
            if (connected) {
                f.Connect();
            }
            f.Peers->Stop();
            UNIT_ASSERT_VALUES_EQUAL(
                E_REJECTED,
                Wait(result).GetError().GetCode());
            if (connected) {
                f.Hello();
            } else {
                f.Connect();
                UNIT_ASSERT(f.Handshake->Requests.empty());
            }
            UNIT_ASSERT(f.ChannelFactory->Channels.empty());
        }
    }

    Y_UNIT_TEST(KeepsOneThousandPeersConnected)
    {
        constexpr size_t peerCount = 1000;
        TFixture f;
        f.Peers->Start();
        TVector<IPeerPtr> peers;
        peers.reserve(peerCount);
        for (size_t i = 0; i < peerCount; ++i) {
            peers.push_back(
                f.CreatePeer(TStringBuilder() << "host-" << i, 1111, {}));
        }
        UNIT_ASSERT_VALUES_EQUAL(peerCount, f.Connector->Requests.size());

        // The fake channel factory does not use the socket.
        const auto socket = MakeSocket();
        for (size_t i = 0; i < peerCount; ++i) {
            f.Connector->Requests.at(i).Promise.SetValue(socket);
            f.Hello(i);
        }
        UNIT_ASSERT_VALUES_EQUAL(peerCount, f.ChannelFactory->Channels.size());
        for (size_t i = 0; i < peerCount; ++i) {
            const auto channel = Wait(peers.at(i)->GetRequestChannel());
            UNIT_ASSERT_C(
                !HasError(channel.GetError()),
                FormatError(channel.GetError()));
            UNIT_ASSERT(
                channel.GetResult() == f.ChannelFactory->Channels.at(i));
            UNIT_ASSERT(!channel.GetResult()->WhenClosed().HasValue());
        }
    }

    Y_UNIT_TEST(QueuedFailureCompletionDoesNotBlockOtherPeers)
    {
        auto queue = CreateThreadPool("ICV2PeerTest", 1);
        queue->Start();
        auto release = NewPromise<void>();
        TFixture f(MakeConfig(), queue);
        Y_DEFER
        {
            release.TrySetValue();
            f.Peers->Stop();
            queue->Stop();
        };

        queue->ExecuteSimple([release] { release.GetFuture().GetValueSync(); });
        f.Peers->Start();
        const auto firstPeer = f.CreatePeer("host", 1111, {});
        auto first = firstPeer->GetRequestChannel();
        f.Connector->Requests[0].Promise.SetValue(
            MakeError(E_IO, "connection refused"));
        const bool queued = !first.HasValue();
        firstPeer->Close();
        const auto secondPeer = f.CreatePeer("host", 2222, {});
        const auto started = f.Connector->Requests.size();
        release.SetValue();
        UNIT_ASSERT_VALUES_EQUAL(E_IO, Wait(first).GetError().GetCode());
        queue->Execute([] {}).GetValueSync();
        UNIT_ASSERT(queued);
        UNIT_ASSERT_VALUES_EQUAL(2, started);
        auto next = secondPeer->GetRequestChannel();
        f.Connect(1);
        f.Hello();
        UNIT_ASSERT(!HasError(Wait(next).GetError()));
    }

    Y_UNIT_TEST(QueuedCompletionDoesNotOwnManager)
    {
        auto queue = CreateThreadPool("ICV2PeerTest", 1);
        queue->Start();
        Y_DEFER
        {
            queue->Stop();
        };

        const auto ownerThread = std::this_thread::get_id();
        auto destroyed = NewPromise<std::thread::id>();
        auto release = NewPromise<void>();
        long managerOwners = 0;
        {
            // Observe the manager's executor reference while keeping the
            // backing pool alive to make a wrong-thread release safe to test.
            ITaskQueuePtr completions(
                queue.get(),
                [destroyed](ITaskQueue*) mutable
                { destroyed.SetValue(std::this_thread::get_id()); });
            TFixture f(MakeConfig(), std::move(completions));
            Y_DEFER
            {
                release.TrySetValue();
            };

            queue->ExecuteSimple([release]
                                 { release.GetFuture().GetValueSync(); });
            f.Peers->Start();
            auto peer = f.CreatePeer("host", 1111, {});
            auto result = peer->GetRequestChannel();
            peer.reset();

            // The pending task still owns the registration. Check ownership
            // before releasing the worker so the old race fails
            // deterministically.
            managerOwners = f.Peers.use_count();
            f.Peers->RequestStop();
            release.SetValue();
            f.Peers->Stop();
            UNIT_ASSERT_VALUES_EQUAL(
                E_REJECTED,
                Wait(result).GetError().GetCode());
        }

        UNIT_ASSERT_VALUES_EQUAL(1, managerOwners);
        const auto destructionThread = destroyed.GetFuture();
        UNIT_ASSERT(destructionThread.Wait(TDuration::Seconds(5)));
        UNIT_ASSERT(ownerThread == destructionThread.GetValue());
    }

    Y_UNIT_TEST(RequestStopFromContinuationAndExternalStopWaitsForItsReturn)
    {
        auto queue = CreateThreadPool("ICV2PeerTest", 1);
        queue->Start();
        auto entered = NewPromise<void>();
        auto release = NewPromise<void>();
        auto stopEntered = NewPromise<void>();
        auto otherStopEntered = NewPromise<void>();
        TFixture f(MakeConfig(), queue);
        f.Connector->OnStop = [stopEntered]() mutable
        {
            stopEntered.TrySetValue();
        };
        f.Peers->Start();
        const auto peer = f.CreatePeer("127.0.0.1", 39602, {});
        auto result = peer->GetRequestChannel();
        std::future<void> stop;
        std::future<void> otherStop;
        Y_DEFER
        {
            release.TrySetValue();
            f.Peers->Stop();
            queue->Stop();
        };

        result.Subscribe(
            [&](const auto&)
            {
                f.Peers->RequestStop();
                entered.SetValue();
                release.GetFuture().GetValueSync();
            });
        f.Connect();
        f.Hello();
        const bool callbackStarted =
            entered.GetFuture().Wait(TDuration::Seconds(5));
        stop = std::async(std::launch::async, [&] { f.Peers->Stop(); });
        const bool stopStarted =
            stopEntered.GetFuture().Wait(TDuration::Seconds(5));
        otherStop = std::async(
            std::launch::async,
            [&]
            {
                otherStopEntered.SetValue();
                f.Peers->Stop();
            });
        const bool otherStarted =
            otherStopEntered.GetFuture().Wait(TDuration::Seconds(5));
        const bool waits = stop.wait_for(1s) == std::future_status::timeout;
        const bool otherWaits =
            otherStop.wait_for(1s) == std::future_status::timeout;
        release.SetValue();
        stop.get();
        otherStop.get();
        UNIT_ASSERT(callbackStarted);
        UNIT_ASSERT(stopStarted);
        UNIT_ASSERT(otherStarted);
        UNIT_ASSERT(waits);
        UNIT_ASSERT(otherWaits);
        UNIT_ASSERT(f.ChannelFactory->Channels[0]->Closing);
    }

    Y_UNIT_TEST(RejectsInvalidAddressesAndCallsOutsideRunningState)
    {
        TFixture f;
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            f.Peers->CreatePeer("host", 1111, {}, f.Metrics)
                .GetError()
                .GetCode());
        f.Peers->Start();
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            f.Peers->CreatePeer("", 1111, {}, f.Metrics)
                .GetError()
                .GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            f.Peers->CreatePeer("host", 0, {}, f.Metrics)
                .GetError()
                .GetCode());
        const auto peer = f.CreatePeer("host", 1111, {});
        f.Peers->Stop();
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            f.Peers->CreatePeer("host", 1111, {}, {})
                .GetError()
                .GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            f.Peers->CreatePeer("host", 1111, {}, f.Metrics)
                .GetError()
                .GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            Wait(peer->GetRequestChannel()).GetError().GetCode());
    }
}

}   // namespace NCloud::NIcV2
