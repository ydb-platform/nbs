#include "mapped_device.h"

#include <cloud/blockstore/libs/diagnostics/critical_events.h>
#include <cloud/blockstore/libs/diagnostics/critical_events_init.h>

#include <cloud/storage/core/libs/coroutine/executor.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/vector.h>
#include <util/string/builder.h>

#include <initializer_list>

namespace NCloud::NBlockStore::NBD {

using namespace NThreading;

namespace {

struct TTestDevice final
    : IDevice
{
    TVector<TString>& Events;
    TString Path = "/dev/nbd7";
    TFuture<NProto::TError> StartResult = MakeFuture(NProto::TError());
    TFuture<NProto::TError> StopResult = MakeFuture(NProto::TError());
    TFuture<NProto::TError> ResizeResult = MakeFuture(NProto::TError());
    TPromise<void> StopCalled = NewPromise<void>();
    TPromise<void> ResizeCalled = NewPromise<void>();

    explicit TTestDevice(TVector<TString>& events)
        : Events(events)
    {}

    TFuture<NProto::TError> Start() override
    {
        Events.push_back("nbd-start");
        return StartResult;
    }

    TFuture<NProto::TError> Stop(bool deleteDevice) override
    {
        Events.push_back(deleteDevice ? "nbd-delete" : "nbd-stop");
        StopCalled.TrySetValue();
        return StopResult;
    }

    TFuture<NProto::TError> Resize(ui64 bytes) override
    {
        Events.push_back(TStringBuilder() << "nbd-resize:" << bytes);
        ResizeCalled.TrySetValue();
        return ResizeResult;
    }

    TString GetPath() const override
    {
        return Path;
    }
};

struct TTestFactory final
    : IDeviceFactory
{
    std::shared_ptr<TTestDevice> Device;
    TString RequestedPath;
    ui64 RequestedBlockCount = 0;
    bool Free = false;

    explicit TTestFactory(std::shared_ptr<TTestDevice> device)
        : Device(std::move(device))
    {}

    IDevicePtr Create(
        const TNetworkAddress&,
        TString path,
        ui64 blockCount,
        ui32) override
    {
        RequestedPath = std::move(path);
        RequestedBlockCount = blockCount;
        return Device;
    }

    IDevicePtr CreateFree(
        const TNetworkAddress&,
        TString prefix,
        ui64,
        ui32) override
    {
        Free = true;
        RequestedPath = std::move(prefix);
        return Device;
    }
};

struct TTestMapper final
    : NDeviceMapper::IDeviceMapper
{
    TVector<TString>& Events;
    TString MappedPath;
    TFuture<NProto::TError> CreateResult = MakeFuture(NProto::TError());
    TFuture<NProto::TError> RemoveResult = MakeFuture(NProto::TError());
    TFuture<NProto::TError> SuspendResult = MakeFuture(NProto::TError());
    TFuture<NProto::TError> ResizeResult = MakeFuture(NProto::TError());
    TFuture<NProto::TError> ResumeResult = MakeFuture(NProto::TError());
    TPromise<void> RemoveCalled = NewPromise<void>();
    TPromise<void> SuspendCalled = NewPromise<void>();
    TPromise<void> ResizeCalled = NewPromise<void>();
    TPromise<void> ResumeCalled = NewPromise<void>();

    explicit TTestMapper(TVector<TString>& events)
        : Events(events)
    {}

    TFuture<NProto::TError> Create(
        const TString& path,
        const TString& mappedPath) override
    {
        MappedPath = mappedPath;
        Events.push_back("dm-create:" + path);
        return CreateResult;
    }

    TFuture<NProto::TError> Remove(const TString& mappedPath) override
    {
        MappedPath = mappedPath;
        Events.push_back("dm-remove:" + mappedPath);
        RemoveCalled.TrySetValue();
        return RemoveResult;
    }

    TFuture<NProto::TError> Suspend(
        const TString&,
        const TString& mappedPath) override
    {
        MappedPath = mappedPath;
        Events.push_back("dm-suspend:" + mappedPath);
        SuspendCalled.TrySetValue();
        return SuspendResult;
    }

    TFuture<NProto::TError> Resume(
        const TString&,
        const TString& mappedPath) override
    {
        MappedPath = mappedPath;
        Events.push_back("dm-resume:" + mappedPath);
        ResumeCalled.TrySetValue();
        return ResumeResult;
    }

    TFuture<NProto::TError>
    Resize(const TString& path, const TString& mappedPath, ui64 bytes) override
    {
        MappedPath = mappedPath;
        Events.push_back(
            TStringBuilder() << "dm-resize:" << path << ":" << bytes);
        ResizeCalled.TrySetValue();
        return ResizeResult;
    }
};

ui32 GetCode(const TFuture<NProto::TError>& result)
{
    return result.GetValue(TDuration::Seconds(5)).GetCode();
}

struct TFixture
{
    const TExecutorPtr Executor = TExecutor::Create("MappedDevice");
    const ILoggingServicePtr Logging = CreateLoggingService("console");
    TVector<TString> Events;
    std::shared_ptr<TTestDevice> Nbd = std::make_shared<TTestDevice>(Events);
    std::shared_ptr<TTestFactory> NbdFactory =
        std::make_shared<TTestFactory>(Nbd);
    std::shared_ptr<TTestMapper> Mapper = std::make_shared<TTestMapper>(Events);

    TFixture()
    {
        Executor->Start();
    }

    ~TFixture()
    {
        Executor->Stop();
    }

    IDeviceFactoryPtr Factory(
        bool mapNewDevices,
        TString nbdDevicePrefix = "/dev/nbd",
        TString mappedDevicePrefix = "/dev/dm-nbd",
        bool temporaryServer = false)
    {
        return CreateMappedDeviceFactory(
            Logging->CreateLog("BLOCKSTORE_NBD"),
            Executor,
            Mapper,
            NbdFactory,
            std::move(nbdDevicePrefix),
            std::move(mappedDevicePrefix),
            mapNewDevices,
            temporaryServer);
    }

    IDevicePtr Create(bool temporaryServer = false)
    {
        return Factory(true, "/dev/nbd", "/dev/dm-nbd", temporaryServer)->Create(
            TNetworkAddress("localhost", 1234),
            "/dev/dm-nbd7",
            1024,
            4096);
    }

    IDevicePtr Start()
    {
        auto device = Create();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, GetCode(device->Start()));
        Events.clear();
        return device;
    }

    void CheckEvents(std::initializer_list<TString> expected) const
    {
        auto snapshot = Executor->Execute([this] {
            return Events;
        });
        UNIT_ASSERT_VALUES_EQUAL(
            TVector<TString>(expected),
            snapshot.GetValue(TDuration::Seconds(5)));
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(TMappedDeviceTest)
{
    Y_UNIT_TEST(ShouldSelectDeviceTypeByPath)
    {
        for (bool mapNewDevices: {false, true}) {
            for (bool mapped: {false, true}) {
                TFixture f;
                const TString path =
                    mapped ? "/dev/dm-nbd7" : "/dev/nbd7";
                auto device = f.Factory(mapNewDevices)->Create(
                    TNetworkAddress("localhost", 1234),
                    path,
                    1024,
                    4096);
                UNIT_ASSERT_VALUES_EQUAL(
                    "/dev/nbd7",
                    f.NbdFactory->RequestedPath);
                UNIT_ASSERT_VALUES_EQUAL(S_OK, GetCode(device->Start()));
                UNIT_ASSERT_VALUES_EQUAL(path, device->GetPath());
                if (mapped) {
                    f.CheckEvents({"nbd-start", "dm-create:/dev/nbd7"});
                } else {
                    f.CheckEvents({"nbd-start"});
                }
            }
        }
    }

    Y_UNIT_TEST(ShouldSelectNewDeviceTypeByPolicy)
    {
        for (bool mapped: {false, true}) {
            TFixture f;
            f.Nbd->Path = "/dev/nbd7";
            auto device = f.Factory(mapped, "/dev/nbd")->CreateFree(
                TNetworkAddress("localhost", 1234),
                "/dev/nbd",
                1024,
                4096);
            UNIT_ASSERT(f.NbdFactory->Free);
            UNIT_ASSERT_VALUES_EQUAL(
                "/dev/nbd",
                f.NbdFactory->RequestedPath);
            UNIT_ASSERT_VALUES_EQUAL(S_OK, GetCode(device->Start()));
            UNIT_ASSERT_VALUES_EQUAL(
                mapped ? "/dev/dm-nbd7" : "/dev/nbd7",
                device->GetPath());
            if (mapped) {
                f.CheckEvents({"nbd-start", "dm-create:/dev/nbd7"});
            } else {
                f.CheckEvents({"nbd-start"});
            }
        }
    }

    Y_UNIT_TEST(ShouldUseMappedDevicePrefix)
    {
        TFixture f;
        const TString prefix = "/devices/nbd";
        const TString dmPrefix = "/devices/dm-nbd";
        UNIT_ASSERT_EXCEPTION(f.Factory(true, dmPrefix, dmPrefix), yexception);
        UNIT_ASSERT_EXCEPTION(
            f.Factory(true, dmPrefix + "-nbd", dmPrefix),
            yexception);
        f.Nbd->Path = prefix + "7";
        auto device = f.Factory(true, prefix, dmPrefix)->CreateFree(
            TNetworkAddress("localhost", 1234), prefix, 1024, 4096);
        UNIT_ASSERT_VALUES_EQUAL(S_OK, GetCode(device->Start()));
        UNIT_ASSERT_VALUES_EQUAL(dmPrefix + "7", device->GetPath());
        UNIT_ASSERT_VALUES_EQUAL(dmPrefix + "7", f.Mapper->MappedPath);

        auto restored = f.Factory(false, prefix, dmPrefix)->Create(
            TNetworkAddress("localhost", 1234), device->GetPath(), 1024, 4096);
        UNIT_ASSERT_VALUES_EQUAL(prefix + "7", f.NbdFactory->RequestedPath);
        UNIT_ASSERT_VALUES_EQUAL(S_OK, GetCode(restored->Start()));
        UNIT_ASSERT_VALUES_EQUAL(dmPrefix + "7", restored->GetPath());
        UNIT_ASSERT_VALUES_EQUAL(S_OK, GetCode(restored->Resize(8192)));
        UNIT_ASSERT_VALUES_EQUAL(dmPrefix + "7", f.Mapper->MappedPath);
        UNIT_ASSERT_VALUES_EQUAL(S_OK, GetCode(restored->Stop(true)));
        UNIT_ASSERT_VALUES_EQUAL(dmPrefix + "7", f.Mapper->MappedPath);
    }

    Y_UNIT_TEST(ShouldStartInOrder)
    {
        for (auto nbdStatus: {S_OK, S_ALREADY}) {
            TFixture f;
            auto nbdStarted = NewPromise<NProto::TError>();
            auto mappingCreated = NewPromise<NProto::TError>();
            f.Nbd->StartResult = nbdStarted.GetFuture();
            f.Mapper->CreateResult = mappingCreated.GetFuture();
            f.Nbd->Path.clear();
            auto device = f.Create();
            std::weak_ptr<IDevice> weakDevice = device;
            auto started = device->Start();
            auto repeated = device->Start();
            device.reset();
            UNIT_ASSERT(!weakDevice.expired());
            UNIT_ASSERT(!started.IsReady());
            f.CheckEvents({"nbd-start"});

            f.Nbd->Path = "/dev/nbd7";
            nbdStarted.SetValue(MakeError(nbdStatus));
            UNIT_ASSERT(!started.IsReady());
            UNIT_ASSERT(!weakDevice.expired());
            f.CheckEvents({"nbd-start", "dm-create:/dev/nbd7"});
            UNIT_ASSERT_VALUES_EQUAL(
                "/dev/dm-nbd7",
                f.Mapper->MappedPath);

            mappingCreated.SetValue({});
            UNIT_ASSERT_VALUES_EQUAL(nbdStatus, GetCode(started));
            UNIT_ASSERT_VALUES_EQUAL(nbdStatus, GetCode(repeated));
            // Let the executor release the completed task's device reference.
            f.Executor->Execute([] {}).GetValue(TDuration::Seconds(5));
            UNIT_ASSERT(weakDevice.expired());
        }
    }

    Y_UNIT_TEST(ShouldResizeExistingDeviceUnderSuspend)
    {
        for (auto nbdStatus: {S_OK, S_ALREADY}) {
            for (ui64 blockCount: {0, 1024}) {
                TFixture f;
                f.Nbd->StartResult = MakeFuture(MakeError(nbdStatus));
                auto device = f.Factory(true)->Create(
                    TNetworkAddress("localhost", 1234),
                    "/dev/dm-nbd7",
                    blockCount,
                    4096);
                UNIT_ASSERT_VALUES_EQUAL(
                    0,
                    f.NbdFactory->RequestedBlockCount);
                UNIT_ASSERT_VALUES_EQUAL(nbdStatus, GetCode(device->Start()));
                if (nbdStatus == S_ALREADY && blockCount) {
                    f.CheckEvents(
                        {"nbd-start",
                         "dm-create:/dev/nbd7",
                         "dm-suspend:/dev/dm-nbd7",
                         "nbd-resize:4194304",
                         "dm-resize:/dev/nbd7:4194304",
                         "dm-resume:/dev/dm-nbd7"});
                } else {
                    f.CheckEvents({"nbd-start", "dm-create:/dev/nbd7"});
                }
            }
        }
    }

    Y_UNIT_TEST(ShouldKeepDeviceWhenResizeOnStartFails)
    {
        TFixture f;
        f.Nbd->StartResult = MakeFuture(MakeError(S_ALREADY));
        f.Mapper->ResizeResult = MakeFuture(MakeError(E_FAIL));
        UNIT_ASSERT_VALUES_EQUAL(E_FAIL, GetCode(f.Create()->Start()));
        f.CheckEvents(
            {"nbd-start",
             "dm-create:/dev/nbd7",
             "dm-suspend:/dev/dm-nbd7",
             "nbd-resize:4194304",
             "dm-resize:/dev/nbd7:4194304",
             "dm-resume:/dev/dm-nbd7",
             "nbd-stop"});
    }

    Y_UNIT_TEST(ShouldNotCreateMappingIfNbdFailed)
    {
        TFixture f;
        f.Nbd->StartResult = MakeFuture(MakeError(E_FAIL));
        UNIT_ASSERT_VALUES_EQUAL(E_FAIL, GetCode(f.Create()->Start()));
        f.CheckEvents({"nbd-start"});
    }

    Y_UNIT_TEST(ShouldNotChangeMappingFromTemporaryServer)
    {
        for (auto nbdStatus: {S_OK, S_ALREADY}) {
            TFixture f;
            f.Nbd->StartResult = MakeFuture(MakeError(nbdStatus));
            auto device = f.Create(true);
            UNIT_ASSERT(device->SupportsOnlineResize());
            UNIT_ASSERT_VALUES_EQUAL(nbdStatus, GetCode(device->Start()));
            UNIT_ASSERT_VALUES_EQUAL("/dev/dm-nbd7", device->GetPath());
            UNIT_ASSERT_VALUES_EQUAL(
                E_REJECTED,
                GetCode(device->Resize(8192)));
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, GetCode(device->Stop(true)));
            f.CheckEvents({"nbd-start"});
            UNIT_ASSERT_VALUES_EQUAL(S_OK, GetCode(device->Stop(false)));
            f.CheckEvents({"nbd-start", "nbd-stop"});
        }
    }

    Y_UNIT_TEST(ShouldRejectNewMappedDevicesFromTemporaryServer)
    {
        for (bool mapNewDevices: {false, true}) {
            TFixture f;
            f.Nbd->Path.clear();
            auto device =
                f.Factory(mapNewDevices, "/dev/nbd", "/dev/dm-nbd", true)
                    ->CreateFree(
                        TNetworkAddress("localhost", 1234),
                        "/dev/nbd",
                        1024,
                        4096);
            UNIT_ASSERT_VALUES_EQUAL("", device->GetPath());
            const auto error = GetCode(device->Start());
            if (mapNewDevices) {
                UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, error);
                UNIT_ASSERT_VALUES_EQUAL("", device->GetPath());
                f.CheckEvents({});
            } else {
                UNIT_ASSERT_VALUES_EQUAL(S_OK, error);
                f.CheckEvents({"nbd-start"});
            }
        }
    }

    Y_UNIT_TEST(ShouldCleanUpFailedMapping)
    {
        for (auto nbdStatus: {S_OK, S_ALREADY}) {
            TFixture f;
            auto removed = NewPromise<NProto::TError>();
            auto stopped = NewPromise<NProto::TError>();
            f.Nbd->StartResult = MakeFuture(MakeError(nbdStatus));
            f.Nbd->StopResult = stopped.GetFuture();
            f.Mapper->CreateResult = MakeFuture(MakeError(E_INVALID_STATE));
            f.Mapper->RemoveResult = removed.GetFuture();
            auto device = f.Create();
            auto started = device->Start();
            if (nbdStatus != S_ALREADY) {
                f.Mapper->RemoveCalled.GetFuture().GetValue(
                    TDuration::Seconds(5));
                f.CheckEvents(
                    {"nbd-start",
                     "dm-create:/dev/nbd7",
                     "dm-remove:/dev/dm-nbd7"});
                UNIT_ASSERT(!started.IsReady());
                removed.SetValue({});
            }

            f.Nbd->StopCalled.GetFuture().GetValue(TDuration::Seconds(5));
            if (nbdStatus == S_ALREADY) {
                f.CheckEvents({"nbd-start", "dm-create:/dev/nbd7", "nbd-stop"});
            } else {
                f.CheckEvents(
                    {"nbd-start",
                     "dm-create:/dev/nbd7",
                     "dm-remove:/dev/dm-nbd7",
                     "nbd-delete"});
            }
            UNIT_ASSERT(!started.IsReady());
            stopped.SetValue({});
            UNIT_ASSERT_VALUES_EQUAL(E_INVALID_STATE, GetCode(started));
        }
    }

    Y_UNIT_TEST(ShouldKeepNbdWhenMappingRemovalFails)
    {
        TFixture f;
        f.Mapper->CreateResult = MakeFuture(MakeError(E_ARGUMENT));
        f.Mapper->RemoveResult = MakeFuture(MakeError(E_FAIL));
        auto device = f.Create();
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, GetCode(device->Start()));
        f.CheckEvents(
            {"nbd-start",
             "dm-create:/dev/nbd7",
             "dm-remove:/dev/dm-nbd7"});

        f.Events.clear();
        UNIT_ASSERT_VALUES_EQUAL(E_FAIL, GetCode(device->Stop(true)));
        f.CheckEvents({"dm-remove:/dev/dm-nbd7"});
        f.Mapper->RemoveResult = MakeFuture(NProto::TError());
        f.Events.clear();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, GetCode(device->Stop(true)));
        f.CheckEvents({"dm-remove:/dev/dm-nbd7", "nbd-delete"});
    }

    Y_UNIT_TEST(ShouldKeepMappingUnlessDisconnected)
    {
        TFixture f;
        auto device = f.Start();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, GetCode(device->Stop(false)));
        f.CheckEvents({"nbd-stop"});

        f.Events.clear();
        auto removed = NewPromise<NProto::TError>();
        f.Mapper->RemoveResult = removed.GetFuture();
        auto stopped = device->Stop(true);
        UNIT_ASSERT(!stopped.IsReady());
        f.CheckEvents({"dm-remove:/dev/dm-nbd7"});
        UNIT_ASSERT_VALUES_EQUAL("/dev/dm-nbd7", f.Mapper->MappedPath);
        removed.SetValue({});
        UNIT_ASSERT_VALUES_EQUAL(S_OK, GetCode(stopped));
        f.CheckEvents({"dm-remove:/dev/dm-nbd7", "nbd-delete"});
    }

    Y_UNIT_TEST(ShouldResizeInOrder)
    {
        TFixture f;
        auto device = f.Start();
        auto suspended = NewPromise<NProto::TError>();
        auto backingResized = NewPromise<NProto::TError>();
        auto mappingResized = NewPromise<NProto::TError>();
        auto resumed = NewPromise<NProto::TError>();
        f.Mapper->SuspendResult = suspended.GetFuture();
        f.Nbd->ResizeResult = backingResized.GetFuture();
        f.Mapper->ResizeResult = mappingResized.GetFuture();
        f.Mapper->ResumeResult = resumed.GetFuture();

        auto result = device->Resize(8192);
        f.Mapper->SuspendCalled.GetFuture().GetValue(TDuration::Seconds(5));
        f.CheckEvents({"dm-suspend:/dev/dm-nbd7"});
        UNIT_ASSERT(!result.IsReady());

        suspended.SetValue({});
        f.Nbd->ResizeCalled.GetFuture().GetValue(TDuration::Seconds(5));
        f.CheckEvents({"dm-suspend:/dev/dm-nbd7", "nbd-resize:8192"});

        backingResized.SetValue({});
        f.Mapper->ResizeCalled.GetFuture().GetValue(TDuration::Seconds(5));
        f.CheckEvents(
            {"dm-suspend:/dev/dm-nbd7",
             "nbd-resize:8192",
             "dm-resize:/dev/nbd7:8192"});

        mappingResized.SetValue({});
        f.Mapper->ResumeCalled.GetFuture().GetValue(TDuration::Seconds(5));
        f.CheckEvents(
            {"dm-suspend:/dev/dm-nbd7",
             "nbd-resize:8192",
             "dm-resize:/dev/nbd7:8192",
             "dm-resume:/dev/dm-nbd7"});
        UNIT_ASSERT(!result.IsReady());
        resumed.SetValue({});
        UNIT_ASSERT_VALUES_EQUAL(S_OK, GetCode(result));
    }

    Y_UNIT_TEST(ShouldHandleResizeFailures)
    {
        for (ui32 failedStage: {0, 1, 2, 3}) {
            NMonitoring::TDynamicCountersPtr counters =
                new NMonitoring::TDynamicCounters();
            InitCriticalEventsCounter(counters);
            auto resumeErrors = counters->GetCounter(
                GetCriticalEventForMappedDeviceResumeError(),
                true);

            TFixture f;
            auto device = f.Start();
            TFuture<NProto::TError>* stages[] = {
                &f.Mapper->SuspendResult,
                &f.Nbd->ResizeResult,
                &f.Mapper->ResizeResult,
                &f.Mapper->ResumeResult};
            *stages[failedStage] = MakeFuture(MakeError(E_FAIL));

            UNIT_ASSERT_VALUES_EQUAL(E_FAIL, GetCode(device->Resize(8192)));
            UNIT_ASSERT_VALUES_EQUAL(
                failedStage == 3 ? 1 : 0,
                resumeErrors->Val());
            if (failedStage == 0) {
                f.CheckEvents({"dm-suspend:/dev/dm-nbd7"});
            } else if (failedStage == 1) {
                f.CheckEvents(
                    {"dm-suspend:/dev/dm-nbd7",
                     "nbd-resize:8192",
                     "dm-resume:/dev/dm-nbd7"});
            } else {
                f.CheckEvents(
                    {"dm-suspend:/dev/dm-nbd7",
                     "nbd-resize:8192",
                     "dm-resize:/dev/nbd7:8192",
                     "dm-resume:/dev/dm-nbd7"});
            }
        }
    }

    Y_UNIT_TEST(ShouldSerializeMappingDuringReconnect)
    {
        TFixture f;
        auto factory = f.Factory(true);
        auto device = factory->Create(
            TNetworkAddress("localhost", 1234),
            "/dev/dm-nbd7",
            1024,
            4096);
        UNIT_ASSERT_VALUES_EQUAL(S_OK, GetCode(device->Start()));
        f.Events.clear();

        auto resized = NewPromise<NProto::TError>();
        f.Mapper->ResizeResult = resized.GetFuture();
        auto resize = device->Resize(8192);
        f.Mapper->ResizeCalled.GetFuture().GetValue(TDuration::Seconds(5));
        f.CheckEvents(
            {"dm-suspend:/dev/dm-nbd7",
             "nbd-resize:8192",
             "dm-resize:/dev/nbd7:8192"});

        auto queuedResize = device->Resize(16384);
        UNIT_ASSERT_VALUES_EQUAL(S_OK, GetCode(device->Stop(false)));
        auto replacement = factory->Create(
            TNetworkAddress("localhost", 1234),
            "/dev/dm-nbd7",
            0,
            4096);
        auto started = replacement->Start();
        f.CheckEvents(
            {"dm-suspend:/dev/dm-nbd7",
             "nbd-resize:8192",
             "dm-resize:/dev/nbd7:8192",
             "nbd-stop",
             "nbd-start"});
        UNIT_ASSERT(!queuedResize.IsReady());
        UNIT_ASSERT(!started.IsReady());

        // A failed mapper operation must also release the queue.
        resized.SetValue(MakeError(E_FAIL));
        UNIT_ASSERT_VALUES_EQUAL(E_FAIL, GetCode(resize));
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, GetCode(queuedResize));
        UNIT_ASSERT_VALUES_EQUAL(S_OK, GetCode(started));
        f.CheckEvents(
            {"dm-suspend:/dev/dm-nbd7",
             "nbd-resize:8192",
             "dm-resize:/dev/nbd7:8192",
             "nbd-stop",
             "nbd-start",
             "dm-resume:/dev/dm-nbd7",
             "dm-create:/dev/nbd7"});
    }

    Y_UNIT_TEST(ShouldReconnectWhileSuspendIsBlocked)
    {
        TFixture f;
        auto factory = f.Factory(true);
        auto device = factory->Create(
            TNetworkAddress("localhost", 1234),
            "/dev/dm-nbd7",
            1024,
            4096);
        UNIT_ASSERT_VALUES_EQUAL(S_OK, GetCode(device->Start()));
        f.Events.clear();

        auto suspended = NewPromise<NProto::TError>();
        f.Mapper->SuspendResult = suspended.GetFuture();
        auto resize = device->Resize(8192);
        f.Mapper->SuspendCalled.GetFuture().GetValue(TDuration::Seconds(5));

        // Suspend waits for in-flight I/O, which can't complete until the
        // replacement reconnects the backing device.
        UNIT_ASSERT_VALUES_EQUAL(S_OK, GetCode(device->Stop(false)));
        auto replacement = factory->Create(
            TNetworkAddress("localhost", 1234),
            "/dev/dm-nbd7",
            0,
            4096);
        auto started = replacement->Start();
        f.CheckEvents(
            {"dm-suspend:/dev/dm-nbd7",
             "nbd-stop",
             "nbd-start"});
        UNIT_ASSERT(!resize.IsReady());
        UNIT_ASSERT(!started.IsReady());

        suspended.SetValue({});
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, GetCode(resize));
        UNIT_ASSERT_VALUES_EQUAL(S_OK, GetCode(started));
        f.CheckEvents(
            {"dm-suspend:/dev/dm-nbd7",
             "nbd-stop",
             "nbd-start",
             "dm-resume:/dev/dm-nbd7",
             "dm-create:/dev/nbd7"});
    }

    Y_UNIT_TEST(ShouldRejectBackingResizeAfterReconnect)
    {
        TFixture f;
        auto factory = f.Factory(true);
        auto device = factory->Create(
            TNetworkAddress("localhost", 1234),
            "/dev/dm-nbd7",
            1024,
            4096);
        UNIT_ASSERT_VALUES_EQUAL(S_OK, GetCode(device->Start()));
        f.Events.clear();

        auto resized = NewPromise<NProto::TError>();
        f.Nbd->ResizeResult = resized.GetFuture();
        auto resize = device->Resize(8192);
        f.Nbd->ResizeCalled.GetFuture().GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(S_OK, GetCode(device->Stop(false)));
        auto replacement = factory->Create(
            TNetworkAddress("localhost", 1234),
            "/dev/dm-nbd7",
            0,
            4096);
        auto started = replacement->Start();
        f.CheckEvents(
            {"dm-suspend:/dev/dm-nbd7",
             "nbd-resize:8192",
             "nbd-stop",
             "nbd-start"});
        UNIT_ASSERT(!started.IsReady());

        resized.SetValue({});
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, GetCode(resize));
        UNIT_ASSERT_VALUES_EQUAL(S_OK, GetCode(started));
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, GetCode(device->Resize(16384)));
        f.CheckEvents(
            {"dm-suspend:/dev/dm-nbd7",
             "nbd-resize:8192",
             "nbd-stop",
             "nbd-start",
             "dm-resume:/dev/dm-nbd7",
             "dm-create:/dev/nbd7"});
    }

    Y_UNIT_TEST(ShouldSerializeRemovalWithoutBlockingOtherMappings)
    {
        TFixture f;
        auto factory = f.Factory(true);
        auto device = factory->Create(
            TNetworkAddress("localhost", 1234),
            "/dev/dm-nbd7",
            1024,
            4096);
        UNIT_ASSERT_VALUES_EQUAL(S_OK, GetCode(device->Start()));
        f.Events.clear();

        auto resized = NewPromise<NProto::TError>();
        f.Mapper->ResizeResult = resized.GetFuture();
        auto resize = device->Resize(8192);
        f.Mapper->ResizeCalled.GetFuture().GetValue(TDuration::Seconds(5));
        f.CheckEvents(
            {"dm-suspend:/dev/dm-nbd7",
             "nbd-resize:8192",
             "dm-resize:/dev/nbd7:8192"});
        auto stopped = device->Stop(true);

        auto nbd = std::make_shared<TTestDevice>(f.Events);
        nbd->Path = "/dev/nbd8";
        f.NbdFactory->Device = nbd;
        auto other = factory->Create(
            TNetworkAddress("localhost", 1234),
            "/dev/dm-nbd8",
            1024,
            4096);
        UNIT_ASSERT_VALUES_EQUAL(S_OK, GetCode(other->Start()));
        UNIT_ASSERT(!stopped.IsReady());
        f.CheckEvents(
            {"dm-suspend:/dev/dm-nbd7",
             "nbd-resize:8192",
             "dm-resize:/dev/nbd7:8192",
             "nbd-start",
             "dm-create:/dev/nbd8"});

        resized.SetValue({});
        UNIT_ASSERT_VALUES_EQUAL(S_OK, GetCode(resize));
        UNIT_ASSERT_VALUES_EQUAL(S_OK, GetCode(stopped));
        f.CheckEvents(
            {"dm-suspend:/dev/dm-nbd7",
             "nbd-resize:8192",
             "dm-resize:/dev/nbd7:8192",
             "nbd-start",
             "dm-create:/dev/nbd8",
             "dm-resume:/dev/dm-nbd7",
             "dm-remove:/dev/dm-nbd7",
             "nbd-delete"});
    }
}

}   // namespace NCloud::NBlockStore::NBD
