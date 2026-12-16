#include "stats_fetcher.h"

#include <cloud/blockstore/config/storage.pb.h>
#include <cloud/blockstore/libs/diagnostics/critical_events_init.h>
#include <cloud/blockstore/libs/storage/core/config.h>
#include <cloud/blockstore/libs/storage/core/public.h>
#include <cloud/blockstore/libs/storage/testlib/test_env.h>
#include <cloud/blockstore/libs/storage/testlib/test_runtime.h>

#include <cloud/storage/core/libs/diagnostics/critical_events.h>
#include <cloud/storage/core/libs/diagnostics/monitoring.h>
#include <cloud/storage/core/libs/diagnostics/stats_fetcher.h>
#include <cloud/storage/core/libs/features/features_config.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TStatsFetcherMock: public NCloud::NStorage::IStatsFetcher
{
    TResultOrError<TDuration> CpuWaitValue = TDuration::Zero();
    TDuration CpuWaitTotal;

    void SetCpuWaitValue(TResultOrError<TDuration> value)
    {
        if (!HasError(value)) {
            CpuWaitTotal += value.GetResult();
        }
        CpuWaitValue = std::move(value);
    }

    TResultOrError<TDuration> GetCpuWait() override
    {
        return CpuWaitValue;
    }

    TResultOrError<TDuration> ReadCpuWaitTotal() override
    {
        if (HasError(CpuWaitValue)) {
            return CpuWaitValue.GetError();
        }
        return CpuWaitTotal;
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TBootstrap
{
    TTestEnv Env;
    TActorId Sender;

    TStorageConfigPtr StorageConfig;
    std::shared_ptr<TStatsFetcherMock> Fetcher;

    TBootstrap()
    {
        NProto::TStorageServiceConfig configProto;
        StorageConfig = std::make_shared<TStorageConfig>(
            configProto,
            std::make_shared<NFeatures::TFeaturesConfig>());

        Fetcher = std::make_shared<TStatsFetcherMock>();

        NActors::IActorPtr actor =
            CreateStatsFetcherActor(StorageConfig, Fetcher);
        Sender = Env.GetRuntime().Register(actor.release());
        Env.GetRuntime().EnableScheduleForActor(Sender);
    }

    void AdjustTime(TDuration interval)
    {
        Env.GetRuntime().AdvanceCurrentTime(interval);
        Env.GetRuntime().DispatchEvents({}, TDuration::Seconds(1));
    }

    void Send(const TActorId& recipient, IEventBasePtr event)
    {
        Env.GetRuntime().Send(
            new IEventHandle(recipient, Sender, event.release()));
    }

    void DispatchEvents(TDuration timeout)
    {
        Env.GetRuntime().DispatchEvents(TDispatchOptions(), timeout);
    }

    void SendWakeUpEvent(TActorId receiver)
    {
        Send(receiver, std::make_unique<TEvents::TEvWakeup>());
    }

    void MockCpuWaitAndRun(TResultOrError<TDuration> cpuWait, TDuration runFor)
    {
        auto now = Env.GetRuntime().GetCurrentTime();
        while (Env.GetRuntime().GetCurrentTime() - now < runFor) {
            AdjustTime(TDuration::Seconds(15));

            Fetcher->SetCpuWaitValue(
                HasError(cpuWait)
                    ? TResultOrError<TDuration>(cpuWait.GetError())
                    : TResultOrError<TDuration>(cpuWait.GetResult()));

            SendWakeUpEvent(Sender);

            DispatchEvents(TDuration::Seconds(1));
        }
    }
};

auto SetupCriticalEvents(IMonitoringServicePtr monitoring)
{
    auto rootGroup =
        monitoring->GetCounters()->GetSubgroup("counters", "storage");

    auto serverGroup = rootGroup->GetSubgroup("component", "server");
    InitCriticalEventsCounter(serverGroup);

    return serverGroup;
}
}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TStatsFetcherActorTest)
{
    Y_UNIT_TEST(ShouldSetCpuWaitCounter)
    {
        auto monitoring = CreateMonitoringServiceStub();
        auto serverGroup = SetupCriticalEvents(monitoring);

        TBootstrap testEnv;

        testEnv.DispatchEvents(TDuration());

        testEnv.MockCpuWaitAndRun(
            TResultOrError<TDuration>(TDuration::Seconds(9)),
            TDuration::Seconds(15));

        auto counters = testEnv.Env.GetRuntime()
                            .GetAppData(0)
                            .Counters->GetSubgroup("counters", "blockstore")
                            ->GetSubgroup("component", "server");

        auto cpuWaitCounter = counters->GetCounter("CpuWait", false);
        UNIT_ASSERT_VALUES_UNEQUAL(0, cpuWaitCounter->Val());

        UNIT_ASSERT_VALUES_EQUAL(
            0,
            serverGroup
                ->GetCounter("AppCriticalEvents/CpuWaitCounterReadError", true)
                ->Val());
    }

    Y_UNIT_TEST(ShouldSetCpuWaitCounterReadError)
    {
        TBootstrap testEnv;
        auto& runtime = testEnv.Env.GetRuntime();
        const auto readErrors =
            SetupCriticalEvents(CreateMonitoringServiceStub())
                ->GetCounter(GetCriticalEventForCpuWaitCounterReadError(), true);

        testEnv.Fetcher->SetCpuWaitValue(MakeError(E_FAIL));
        runtime.DispatchEvents(
            {.FinalEvents = {{TEvents::TSystem::Bootstrap}}});
        UNIT_ASSERT_VALUES_EQUAL(1, readErrors->Val());

        const auto cpuWaitCounter =
            runtime.GetAppData(0)
                .Counters->GetSubgroup("counters", "blockstore")
                ->GetSubgroup("component", "server")
                ->GetCounter("CpuWait");
        *cpuWaitCounter = 42;
        testEnv.Fetcher->SetCpuWaitValue(TDuration::Seconds(600));
        runtime.SimulateSleep(TDuration::Seconds(15));
        UNIT_ASSERT_VALUES_EQUAL(1, readErrors->Val());
        UNIT_ASSERT_VALUES_EQUAL(42, cpuWaitCounter->Val());

        testEnv.Fetcher->SetCpuWaitValue(MakeError(E_INVALID_STATE));
        runtime.SimulateSleep(TDuration::Seconds(15));
        UNIT_ASSERT_VALUES_EQUAL(2, readErrors->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, cpuWaitCounter->Val());
    }

    Y_UNIT_TEST(ShouldExcludeCpuWaitAccumulatedBeforeStartup)
    {
        TTestEnv testEnv;
        auto& runtime = testEnv.GetRuntime();
        const auto cpuWaitFile = runtime.GetTempDir() + "/test-cpuacct.wait";
        TFileOutput(cpuWaitFile)
            .Write(ToString(TDuration::Seconds(600).NanoSeconds()));
        const auto readErrors =
            SetupCriticalEvents(CreateMonitoringServiceStub())
                ->GetCounter(
                    GetCriticalEventForCpuWaitCounterReadError(),
                    true);

        auto actor = CreateStatsFetcherActor(
            CreateTestStorageConfig({}),
            NCloud::NStorage::CreateCgroupStatsFetcher("test", cpuWaitFile));
        runtime.EnableScheduleForActor(runtime.Register(actor.release()));
        runtime.DispatchEvents(
            {.FinalEvents = {{TEvents::TSystem::Bootstrap}}});

        const auto cpuWait =
            runtime.GetAppData(0)
                .Counters->GetSubgroup("counters", "blockstore")
                ->GetSubgroup("component", "server")
                ->GetCounter("CpuWait");
        UNIT_ASSERT_VALUES_EQUAL(0, cpuWait->Val());

        TFileOutput(cpuWaitFile)
            .Write(ToString(TDuration::MilliSeconds(603100).NanoSeconds()));
        runtime.SimulateSleep(TDuration::Seconds(15));
        UNIT_ASSERT_VALUES_EQUAL(20, cpuWait->Val());
        UNIT_ASSERT_VALUES_EQUAL(0, readErrors->Val());
    }
}

}   // namespace NCloud::NBlockStore::NStorage
