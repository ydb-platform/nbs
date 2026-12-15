#include "switchable_session.h"

#include "switchable_client.h"

#include <cloud/blockstore/libs/client/config.h>
#include <cloud/blockstore/libs/client/durable.h>
#include <cloud/blockstore/libs/diagnostics/request_stats.h>
#include <cloud/blockstore/libs/diagnostics/volume_stats.h>
#include <cloud/blockstore/libs/service/service_method.h>
#include <cloud/blockstore/libs/service/service_test.h>

#include <cloud/storage/core/libs/common/scheduler.h>
#include <cloud/storage/core/libs/common/scheduler_test.h>
#include <cloud/storage/core/libs/common/timer.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>

#include <library/cpp/testing/unittest/registar.h>

#include <functional>

namespace NCloud::NBlockStore::NClient {

using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

static const TString DefaultMountToken = "mountToken";
static const TString DefaultClientVersionInfo = "aa@bbb";
static const TString DefaultClientId = "client-id";
static constexpr ui64 DefaultBlockCount = 1024;

enum class EHandledOn
{
    Primary,
    Secondary,
};

class TStorageHelper
{
public:
    static NThreading::TFuture<NProto::TZeroBlocksResponse> DoExecute(
        IStorage* storage,
        TCallContextPtr callContext,
        std::shared_ptr<NProto::TZeroBlocksRequest> request)
    {
        return storage->ZeroBlocks(std::move(callContext), std::move(request));
    }

    static NThreading::TFuture<NProto::TReadBlocksLocalResponse> DoExecute(
        IStorage* storage,
        TCallContextPtr callContext,
        std::shared_ptr<NProto::TReadBlocksLocalRequest> request)
    {
        return storage->ReadBlocksLocal(
            std::move(callContext),
            std::move(request));
    }

    static NThreading::TFuture<NProto::TWriteBlocksLocalResponse> DoExecute(
        IStorage* storage,
        TCallContextPtr callContext,
        std::shared_ptr<NProto::TWriteBlocksLocalRequest> request)
    {
        return storage->WriteBlocksLocal(
            std::move(callContext),
            std::move(request));
    }
};

template <typename TRequest, typename TResponse>
class TTestMethod
{
private:
    using TFunc = std::function<NThreading::TFuture<TResponse>(
        std::shared_ptr<TRequest> request)>;

    const TString PrimaryDiskId;
    const TString PrimarySessionId;
    const TString SecondaryDiskId;
    const TString SecondarySessionId;

    std::shared_ptr<TTestService> PrimaryClient;
    std::shared_ptr<TTestService> SecondaryClient;

    size_t PrimaryRequestCount = 0;
    size_t SecondaryRequestCount = 0;

public:
    TTestMethod(
        const TString& primaryDiskId,
        const TString& primarySessionId,
        const TString& secondaryDiskId,
        const TString& secondarySessionId,
        std::shared_ptr<TTestService> primaryClient,
        std::shared_ptr<TTestService> secondaryClient)
        : PrimaryDiskId(primaryDiskId)
        , PrimarySessionId(primarySessionId)
        , SecondaryDiskId(secondaryDiskId)
        , SecondarySessionId(secondarySessionId)
        , PrimaryClient(std::move(primaryClient))
        , SecondaryClient(std::move(secondaryClient))

    {
        TFunc primaryHandler = [&](std::shared_ptr<TRequest> request)

        {
            UNIT_ASSERT_VALUES_EQUAL(PrimaryDiskId, request->GetDiskId());
            UNIT_ASSERT_VALUES_EQUAL(PrimarySessionId, request->GetSessionId());

            ++PrimaryRequestCount;
            TResponse response;
            *response.MutableError() = MakeError(E_ARGUMENT, "some error");
            return MakeFuture(std::move(response));
        };
        PrimaryClient->SetHandler(std::move(primaryHandler));

        TFunc secondaryHandler = [&](std::shared_ptr<TRequest> request)
        {
            UNIT_ASSERT_VALUES_EQUAL(SecondaryDiskId, request->GetDiskId());
            UNIT_ASSERT_VALUES_EQUAL(
                SecondarySessionId,
                request->GetSessionId());

            ++SecondaryRequestCount;
            TResponse response;
            *response.MutableError() =
                MakeError(E_ABORTED, "some another error");
            return MakeFuture(std::move(response));
        };
        SecondaryClient->SetHandler(std::move(secondaryHandler));
    }

    [[nodiscard]] size_t GetPrimaryRequestCount() const
    {
        return PrimaryRequestCount;
    }

    [[nodiscard]] size_t GetSecondaryRequestCount() const
    {
        return SecondaryRequestCount;
    }
};

template <typename TRequest, typename TResponse>
void Check(
    ISessionPtr session,
    std::shared_ptr<TTestService> client1,
    std::shared_ptr<TTestService> client2,
    const TString& diskId,
    const TString& sessionId,
    const TString& secondaryDiskId,
    const TString& secondarySessionId,
    EHandledOn handledOn)
{
    TTestMethod<TRequest, TResponse> testMethod(
        diskId,
        sessionId,
        secondaryDiskId,
        secondarySessionId,
        std::move(client1),
        std::move(client2));

    auto request = std::make_shared<TRequest>();
    request->SetDiskId(diskId);
    request->SetSessionId(sessionId);

    auto future = TStorageHelper::DoExecute(
        session.get(),
        MakeIntrusive<TCallContext>(),
        std::move(request));

    const auto& response = future.GetValue(TDuration::Seconds(5));
    UNIT_ASSERT_VALUES_EQUAL_C(
        handledOn == EHandledOn::Primary ? E_ARGUMENT : E_ABORTED,
        response.GetError().GetCode(),
        FormatError(response.GetError()));

    UNIT_ASSERT_VALUES_EQUAL(
        handledOn == EHandledOn::Primary ? 1 : 0,
        testMethod.GetPrimaryRequestCount());
    UNIT_ASSERT_VALUES_EQUAL(
        handledOn == EHandledOn::Secondary ? 1 : 0,
        testMethod.GetSecondaryRequestCount());
}

struct TTestSession
{
    ISchedulerPtr Scheduler;
    std::shared_ptr<TTestService> DataClient;
    ISwitchableBlockStorePtr SwitchableClient;
    ISessionPtr Session;
};

TTestSession CreateTestSession(
    ITimerPtr timer,
    ISchedulerPtr scheduler,
    const TString& diskId,
    const TString& sessionId,
    TDuration remountPeriod = {})
{
    //   Session
    //      |
    //      v
    // DurableClient
    //      |
    //      v
    // SwitchableClient
    //      |
    //      v
    //  TTestService

    auto logging = CreateLoggingService("console");
    auto config = std::make_shared<TClientAppConfig>();
    auto requestStats = CreateRequestStatsStub();
    auto volumeStats = CreateVolumeStatsStub();
    auto retryPolicy = CreateRetryPolicy(config, NProto::STORAGE_MEDIA_DEFAULT);

    auto client = std::make_shared<TTestService>();
    {
        client->MountVolumeHandler =
            [=](std::shared_ptr<NProto::TMountVolumeRequest> request)
        {
            UNIT_ASSERT_EQUAL(request->GetDiskId(), diskId);
            UNIT_ASSERT_EQUAL(request->GetToken(), DefaultMountToken);

            NProto::TMountVolumeResponse response;
            response.SetSessionId(sessionId);
            response.SetInactiveClientsTimeout(remountPeriod.MilliSeconds());

            auto& volume = *response.MutableVolume();
            volume.SetDiskId(request->GetDiskId());
            volume.SetBlockSize(DefaultBlockSize);
            volume.SetBlocksCount(DefaultBlockCount);

            return MakeFuture(response);
        };
        client->UnmountVolumeHandler =
            [=](std::shared_ptr<NProto::TUnmountVolumeRequest> request)
        {
            UNIT_ASSERT_EQUAL(request->GetDiskId(), diskId);
            return MakeFuture<NProto::TUnmountVolumeResponse>();
        };
    }

    auto switchableClient = CreateSwitchableClient(
        logging,
        ISessionSwitcherWeakPtr(),
        diskId,
        client);

    auto durable = CreateDurableClient(
        config,
        switchableClient,
        retryPolicy,
        logging,
        timer,
        scheduler,
        requestStats,
        volumeStats);

    auto session = CreateSession(
        timer,
        scheduler,
        logging,
        requestStats,
        volumeStats,
        durable,
        config,
        TSessionConfig{
            .DiskId = diskId,
            .MountToken = DefaultMountToken,
            .ClientVersionInfo = DefaultClientVersionInfo});
    {
        NProto::THeaders headers;
        headers.SetClientId(DefaultClientId);
        auto future =
            session->MountVolume(MakeIntrusive<TCallContext>(), headers);
    }

    return TTestSession{
        .Scheduler = std::move(scheduler),
        .DataClient = client,
        .SwitchableClient = switchableClient,
        .Session = session};
}

class TSwitchObserver final
    : public TBlockStoreImpl<TSwitchObserver, ISwitchableBlockStore>
{
private:
    const ISwitchableBlockStorePtr Client;
    const std::function<void()> OnSwitch;

public:
    TSwitchObserver(
            ISwitchableBlockStorePtr client,
            std::function<void()> onSwitch)
        : Client(std::move(client))
        , OnSwitch(std::move(onSwitch))
    {}

    void Start() override
    {}

    void Stop() override
    {}

    TStorageBuffer AllocateBuffer(size_t bytesCount) override
    {
        return Client->AllocateBuffer(bytesCount);
    }

    void BeforeSwitching() override
    {
        Client->BeforeSwitching();
    }

    void Switch(
        IBlockStorePtr newClient,
        const TString& newDiskId,
        const TString& newSessionId) override
    {
        Client->Switch(std::move(newClient), newDiskId, newSessionId);
        OnSwitch();
    }

    void AfterSwitching() override
    {
        Client->AfterSwitching();
    }

    template <typename TMethod>
    auto Execute(
        TCallContextPtr callContext,
        std::shared_ptr<typename TMethod::TRequest> request)
    {
        return TMethod::Execute(
            Client.get(),
            std::move(callContext),
            std::move(request));
    }
};

////////////////////////////////////////////////////////////////////////////////

void CheckRetriedRequestAfterSwitch(bool destinationSessionChanged)
{
    auto timer = CreateCpuCycleTimer();
    auto scheduler = std::make_shared<TTestScheduler>();

    TTestSession session1 =
        CreateTestSession(timer, scheduler, "disk-1", "session-1");
    TTestSession session2 =
        CreateTestSession(timer, scheduler, "disk-2", "session-2");

    auto switchableSession = CreateSwitchableSession(
        CreateLoggingService("console"),
        session1.Scheduler,
        "disk-1",
        session1.Session,
        session1.SwitchableClient);

    // Prepare the handler that will slow down the response to the request
    // so that at the time of switching the session there will be requests
    // in flight.
    TPromise<NProto::TReadBlocksLocalResponse> readPromise =
        NewPromise<NProto::TReadBlocksLocalResponse>();
    size_t primaryReadCount = 0;
    session1.DataClient->SetHandler(
        [&](std::shared_ptr<NProto::TReadBlocksLocalRequest> request)
        {
            Y_UNUSED(request);
            ++primaryReadCount;
            return readPromise;
        });

    // Send request to primary disk before session switch
    auto request = std::make_shared<NProto::TReadBlocksLocalRequest>();
    request->SetDiskId("disk-1");
    request->SetSessionId("session-1");

    auto readFuture = TStorageHelper::DoExecute(
        switchableSession.get(),
        MakeIntrusive<TCallContext>(),
        std::move(request));

    // The request is processed on the lower layer (TTestService).
    UNIT_ASSERT_VALUES_EQUAL(false, readFuture.HasValue());
    UNIT_ASSERT_VALUES_EQUAL(1, primaryReadCount);

    size_t sourceRemounts = 0;
    session1.DataClient->MountVolumeHandler =
        [&sourceRemounts](std::shared_ptr<NProto::TMountVolumeRequest> request)
    {
        Y_UNUSED(request);

        ++sourceRemounts;
        return MakeFuture<NProto::TMountVolumeResponse>(
            TErrorResponse(E_FAIL, "Unexpected source remount"));
    };

    auto destinationMount = NewPromise<NProto::TMountVolumeResponse>();
    auto destinationMountStarted = NewPromise();
    session2.DataClient->MountVolumeHandler =
        [&](const std::shared_ptr<NProto::TMountVolumeRequest>& request)
    {
        UNIT_ASSERT_VALUES_EQUAL("disk-2", request->GetDiskId());
        destinationMountStarted.SetValue();
        return destinationMount.GetFuture();
    };

    size_t successfulDestinationReads = 0;
    session2.DataClient->SetHandler(
        [&](std::shared_ptr<NProto::TReadBlocksLocalRequest> request)
        {
            UNIT_ASSERT_VALUES_EQUAL("disk-2", request->GetDiskId());

            if (destinationSessionChanged &&
                request->GetSessionId() == "session-2")
            {
                return MakeFuture<NProto::TReadBlocksLocalResponse>(
                    TErrorResponse(
                        E_BS_INVALID_SESSION,
                        "Invalid session (SessionId does not match)"));
            }

            UNIT_ASSERT_VALUES_EQUAL(
                destinationSessionChanged ? "session-2-remounted"
                                          : "session-2",
                request->GetSessionId());
            ++successfulDestinationReads;
            return MakeFuture<NProto::TReadBlocksLocalResponse>();
        });

    // Start switching to the second session
    session1.SwitchableClient->BeforeSwitching();
    auto drainFuture = switchableSession->SwitchSession(
        "disk-2",
        "session-2",
        session2.Session,
        session2.SwitchableClient);
    session1.SwitchableClient->AfterSwitching();

    // The source still has a request in flight.
    scheduler->RunAllScheduledTasks();
    UNIT_ASSERT_VALUES_EQUAL(false, drainFuture.HasValue());

    // The durable client retries the old request through the switchable client.
    {
        NProto::TReadBlocksLocalResponse response;
        *response.MutableError() = MakeError(E_REJECTED, "some error");
        readPromise.SetValue(std::move(response));
    }

    scheduler->RunAllScheduledTasks();
    if (destinationSessionChanged) {
        UNIT_ASSERT(destinationMountStarted.HasValue());
        // The source can be unmounted while the destination is remounting.
        scheduler->RunAllScheduledTasks();
        UNIT_ASSERT(drainFuture.HasValue());
        UNIT_ASSERT(!readFuture.HasValue());
        const auto unmount = session1.Session->UnmountVolume().GetValue(
            TDuration::Seconds(3));
        UNIT_ASSERT_C(!HasError(unmount), FormatError(unmount.GetError()));

        NProto::TMountVolumeResponse response;
        response.SetSessionId("session-2-remounted");
        response.MutableVolume()->SetDiskId("disk-2");
        response.MutableVolume()->SetBlockSize(DefaultBlockSize);
        response.MutableVolume()->SetBlocksCount(DefaultBlockCount);
        destinationMount.SetValue(std::move(response));
    }

    // Check that the request was completed successfully.
    const auto& readResponse = readFuture.GetValue();
    UNIT_ASSERT_VALUES_EQUAL_C(
        S_OK,
        readResponse.GetError().GetCode(),
        FormatError(readResponse.GetError()));

    // Checking that the old session has drained
    scheduler->RunAllScheduledTasks();
    UNIT_ASSERT(drainFuture.HasValue());
    UNIT_ASSERT_VALUES_EQUAL(1, successfulDestinationReads);
    UNIT_ASSERT_VALUES_EQUAL(0, sourceRemounts);
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TSwitchableSessionTest)
{
    Y_UNIT_TEST(ShouldForwardRequestsToPrimaryClient)
    {
        auto timer = CreateCpuCycleTimer();
        auto scheduler = CreateScheduler(timer);
        scheduler->Start();

        TTestSession session1 =
            CreateTestSession(timer, scheduler, "disk-1", "session-1");
        TTestSession session2 =
            CreateTestSession(timer, scheduler, "disk-2", "session-2");

        auto switchableSession = CreateSwitchableSession(
            CreateLoggingService("console"),
            session1.Scheduler,
            "disk-1",
            session1.Session,
            session1.SwitchableClient);

        Check<
            NProto::TReadBlocksLocalRequest,
            NProto::TReadBlocksLocalResponse>(
            switchableSession,
            session1.DataClient,
            session2.DataClient,
            "disk-1",
            "session-1",
            "disk-2",
            "session-2",
            EHandledOn::Primary);
        Check<
            NProto::TWriteBlocksLocalRequest,
            NProto::TWriteBlocksLocalResponse>(
            switchableSession,
            session1.DataClient,
            session2.DataClient,
            "disk-1",
            "session-1",
            "disk-2",
            "session-2",
            EHandledOn::Primary);
        Check<NProto::TZeroBlocksRequest, NProto::TZeroBlocksResponse>(
            switchableSession,
            session1.DataClient,
            session2.DataClient,
            "disk-1",
            "session-1",
            "disk-2",
            "session-2",
            EHandledOn::Primary);

        scheduler->Stop();
    }

    Y_UNIT_TEST(ShouldForwardRequestsToSecondaryClientAfterSwitch)
    {
        auto timer = CreateCpuCycleTimer();
        auto scheduler = CreateScheduler(timer);
        scheduler->Start();

        TTestSession session1 =
            CreateTestSession(timer, scheduler, "disk-1", "session-1");
        TTestSession session2 =
            CreateTestSession(timer, scheduler, "disk-2", "session-2");

        auto switchableSession = CreateSwitchableSession(
            CreateLoggingService("console"),
            session1.Scheduler,
            "disk-1",
            session1.Session,
            session1.SwitchableClient);

        session1.SwitchableClient->BeforeSwitching();
        auto drainFuture = switchableSession->SwitchSession(
            "disk-2",
            "session-2",
            session2.Session,
            session2.SwitchableClient);
        session1.SwitchableClient->AfterSwitching();

        Check<
            NProto::TReadBlocksLocalRequest,
            NProto::TReadBlocksLocalResponse>(
            switchableSession,
            session1.DataClient,
            session2.DataClient,
            "disk-1",
            "session-1",
            "disk-2",
            "session-2",
            EHandledOn::Secondary);
        Check<
            NProto::TWriteBlocksLocalRequest,
            NProto::TWriteBlocksLocalResponse>(
            switchableSession,
            session1.DataClient,
            session2.DataClient,
            "disk-1",
            "session-1",
            "disk-2",
            "session-2",
            EHandledOn::Secondary);
        Check<NProto::TZeroBlocksRequest, NProto::TZeroBlocksResponse>(
            switchableSession,
            session1.DataClient,
            session2.DataClient,
            "disk-1",
            "session-1",
            "disk-2",
            "session-2",
            EHandledOn::Secondary);

        drainFuture.Wait(TDuration::Seconds(15));
        UNIT_ASSERT_VALUES_EQUAL(true, drainFuture.HasValue());

        scheduler->Stop();
    }

    Y_UNIT_TEST(ShouldForwardRetriedRequestsToSecondaryClientAfterSwitch)
    {
        CheckRetriedRequestAfterSwitch(false);
    }

    Y_UNIT_TEST(ShouldRemountDestinationWhenForwardedRequestHasStaleSessionId)
    {
        CheckRetriedRequestAfterSwitch(true);
    }

    Y_UNIT_TEST(ShouldRecoverFromInvalidSessionAsSoonAsClientSwitches)
    {
        auto timer = CreateCpuCycleTimer();
        auto scheduler = CreateSchedulerStub();
        auto source = CreateTestSession(timer, scheduler, "source", "old-id");
        auto target = CreateTestSession(timer, scheduler, "target", "new-id");

        auto pending = NewPromise<NProto::TReadBlocksLocalResponse>();
        source.DataClient->ReadBlocksLocalHandler =
            [pending](std::shared_ptr<NProto::TReadBlocksLocalRequest> request)
        {
            Y_UNUSED(request);
            return pending.GetFuture();
        };
        size_t sourceRemounts = 0;
        source.DataClient->MountVolumeHandler =
            [&sourceRemounts]   //
            (std::shared_ptr<NProto::TMountVolumeRequest> request)
        {
            Y_UNUSED(request);

            ++sourceRemounts;
            return MakeFuture<NProto::TMountVolumeResponse>(
                TErrorResponse(E_FAIL, "Unexpected source remount"));
        };
        target.DataClient->ReadBlocksLocalHandler =
            [](std::shared_ptr<NProto::TReadBlocksLocalRequest> request)
        {
            UNIT_ASSERT_VALUES_EQUAL("target", request->GetDiskId());
            UNIT_ASSERT_VALUES_EQUAL("new-id", request->GetSessionId());
            return MakeFuture<NProto::TReadBlocksLocalResponse>();
        };

        auto observer = std::make_shared<TSwitchObserver>(
            source.SwitchableClient,
            [pending]() mutable
            {
                pending.SetValue(TErrorResponse(E_BS_INVALID_SESSION));
            });
        auto session = CreateSwitchableSession(
            CreateLoggingService("console"),
            scheduler,
            "source",
            source.Session,
            observer);

        auto read = session->ReadBlocksLocal(
            MakeIntrusive<TCallContext>(),
            std::make_shared<NProto::TReadBlocksLocalRequest>());
        UNIT_ASSERT(!read.HasValue());

        observer->BeforeSwitching();
        session->SwitchSession(
            "target",
            "new-id",
            target.Session,
            target.SwitchableClient);
        observer->AfterSwitching();

        const auto& response = read.GetValue(TDuration::Seconds(3));
        UNIT_ASSERT_C(!HasError(response), FormatError(response.GetError()));
        UNIT_ASSERT_VALUES_EQUAL(0, sourceRemounts);
    }

    Y_UNIT_TEST(ShouldRetryIoWhenSourceRemountFailsAfterSwitch)
    {
        auto timer = CreateCpuCycleTimer();
        auto scheduler = std::make_shared<TTestScheduler>();
        auto source = CreateTestSession(timer, scheduler, "source", "old-id");
        auto target = CreateTestSession(timer, scheduler, "target", "new-id");

        auto sourceRemount = NewPromise<NProto::TMountVolumeResponse>();
        auto sourceRemountStarted = NewPromise();
        source.DataClient->MountVolumeHandler =
            [&](std::shared_ptr<NProto::TMountVolumeRequest> request)
        {
            UNIT_ASSERT_VALUES_EQUAL("source", request->GetDiskId());
            sourceRemountStarted.SetValue();
            return sourceRemount.GetFuture();
        };
        source.DataClient->ReadBlocksLocalHandler =
            [](std::shared_ptr<NProto::TReadBlocksLocalRequest> request)
        {
            UNIT_ASSERT_VALUES_EQUAL("old-id", request->GetSessionId());
            return MakeFuture<NProto::TReadBlocksLocalResponse>(
                TErrorResponse(E_BS_INVALID_SESSION));
        };

        size_t targetReads = 0;
        target.DataClient->ReadBlocksLocalHandler =
            [&](std::shared_ptr<NProto::TReadBlocksLocalRequest> request)
        {
            UNIT_ASSERT_VALUES_EQUAL("target", request->GetDiskId());
            UNIT_ASSERT_VALUES_EQUAL("new-id", request->GetSessionId());
            ++targetReads;
            return MakeFuture<NProto::TReadBlocksLocalResponse>();
        };

        auto session = CreateSwitchableSession(
            CreateLoggingService("console"),
            scheduler,
            "source",
            source.Session,
            source.SwitchableClient);

        auto read = session->ReadBlocksLocal(
            MakeIntrusive<TCallContext>(),
            std::make_shared<NProto::TReadBlocksLocalRequest>());
        UNIT_ASSERT(sourceRemountStarted.HasValue());
        UNIT_ASSERT(!read.HasValue());

        source.SwitchableClient->BeforeSwitching();
        auto drained = session->SwitchSession(
            "target",
            "new-id",
            target.Session,
            target.SwitchableClient);
        source.SwitchableClient->AfterSwitching();
        scheduler->RunAllScheduledTasks();

        UNIT_ASSERT(!read.HasValue());
        UNIT_ASSERT(!drained.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(0, targetReads);

        sourceRemount.SetValue(TErrorResponse(E_RETRY_TIMEOUT));

        const auto& response = read.GetValue();
        UNIT_ASSERT_C(!HasError(response), FormatError(response.GetError()));
        UNIT_ASSERT_VALUES_EQUAL(1, targetReads);

        scheduler->RunAllScheduledTasks();
        UNIT_ASSERT(drained.HasValue());
        UNIT_ASSERT(!HasError(source.Session->UnmountVolume().GetValue()));
    }

    Y_UNIT_TEST(ShouldStopPreviouslyScheduledSourceRemountAfterSwitch)
    {
        auto timer = CreateCpuCycleTimer();
        auto scheduler = std::make_shared<TTestScheduler>();
        auto source = CreateTestSession(
            timer,
            scheduler,
            "source",
            "old-id",
            TDuration::Seconds(1));
        auto target = CreateTestSession(timer, scheduler, "target", "new-id");

        size_t sourceRemounts = 0;
        source.DataClient->MountVolumeHandler =
            [&sourceRemounts,
             mount = std::move(source.DataClient->MountVolumeHandler)]   //
            (std::shared_ptr<NProto::TMountVolumeRequest> request)
        {
            ++sourceRemounts;
            return mount(std::move(request));
        };

        // Let the first timer run and verify that it schedules another.
        auto nextRemountScheduled = scheduler->WaitForTaskSchedule();
        scheduler->RunAllScheduledTasks();
        UNIT_ASSERT_VALUES_EQUAL(1, sourceRemounts);
        UNIT_ASSERT(nextRemountScheduled.HasValue());

        auto session = CreateSwitchableSession(
            CreateLoggingService("console"),
            scheduler,
            "source",
            source.Session,
            source.SwitchableClient);

        source.SwitchableClient->BeforeSwitching();
        auto drained = session->SwitchSession(
            "target",
            "new-id",
            target.Session,
            target.SwitchableClient);
        source.SwitchableClient->AfterSwitching();
        scheduler->RunAllScheduledTasks();

        UNIT_ASSERT(drained.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(1, sourceRemounts);
        UNIT_ASSERT(!HasError(source.Session->UnmountVolume().GetValue()));
    }

    Y_UNIT_TEST(ShouldSwitchMultipleTimes)
    {
        constexpr size_t SwitchCount = 10;

        auto timer = CreateCpuCycleTimer();
        auto scheduler = CreateScheduler(timer);
        scheduler->Start();

        TString oldDiskId = "disk-0";
        TString oldSessionId = "session-0";

        TTestSession oldSession =
            CreateTestSession(timer, scheduler, oldDiskId, oldSessionId);

        auto switchableSession = CreateSwitchableSession(
            CreateLoggingService("console"),
            oldSession.Scheduler,
            oldDiskId,
            oldSession.Session,
            oldSession.SwitchableClient);

        for (size_t i = 1; i < SwitchCount; ++i) {
            TString newDiskId = "disk-" + ToString(i);
            TString newSessionId = "session-" + ToString(i);

            TTestSession newSession =
                CreateTestSession(timer, scheduler, newDiskId, newSessionId);

            oldSession.SwitchableClient->BeforeSwitching();
            auto drainFuture = switchableSession->SwitchSession(
                newDiskId,
                newSessionId,
                newSession.Session,
                newSession.SwitchableClient);
            oldSession.SwitchableClient->AfterSwitching();

            Check<
                NProto::TReadBlocksLocalRequest,
                NProto::TReadBlocksLocalResponse>(
                switchableSession,
                oldSession.DataClient,
                newSession.DataClient,
                oldDiskId,
                oldSessionId,
                newDiskId,
                newSessionId,
                EHandledOn::Secondary);

            drainFuture.Wait(TDuration::Seconds(3));
            UNIT_ASSERT_VALUES_EQUAL(true, drainFuture.HasValue());

            oldSession = newSession;
            oldDiskId = newDiskId;
            oldSessionId = newSessionId;
        }

        scheduler->Stop();
    }
}

}   // namespace NCloud::NBlockStore::NClient
