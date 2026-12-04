#include "disk_agent.h"

#include "disk_agent_actor.h"
#include "journalled_device_server.h"

#include <cloud/blockstore/libs/nvme/nvme_stub.h>
#include <cloud/blockstore/libs/service/storage.h>
#include <cloud/blockstore/libs/service/storage_provider.h>
#include <cloud/blockstore/libs/storage/disk_agent/model/config.h>
#include <cloud/blockstore/libs/storage/disk_agent/model/public.h>
#include <cloud/blockstore/libs/storage/disk_agent/testlib/test_env.h>
#include <cloud/blockstore/libs/storage/testlib/ut_helpers.h>

#include <cloud/fastshard/public/api/protos/device.pb.h>

#include <cloud/storage/core/libs/aio/service.h>
#include <cloud/storage/core/libs/common/file_io_service.h>
#include <cloud/storage/core/libs/common/proto_helpers.h>

#include <library/cpp/protobuf/util/pb_io.h>

#include <util/folder/tempdir.h>
#include <util/random/random.h>
#include <util/stream/file.h>
#include <util/system/hostname.h>

#include <atomic>
#include <chrono>
#include <optional>
#include <thread>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;
using namespace NKikimr;
using namespace NServer;
using namespace NThreading;
using namespace NDiskAgentTest;
using namespace std::chrono_literals;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr TDuration WaitTimeout = TDuration::Seconds(60);

// How long a test watches that the stop does not finish.
constexpr TDuration StopCheckTimeout = TDuration::Seconds(1);

////////////////////////////////////////////////////////////////////////////////

struct TFixture: public NUnitTest::TBaseFixture
{
    const TTempDir TempDir;
    const TFsPath DevPath = TempDir.Path() / "dev";

    std::optional<TTestBasicRuntime> Runtime;
    ui16 Port = 0;

    std::array<NProto::TFileDeviceArgs, 4> FileDevices;

    ui32 JournalConnectionExecutors = 0;
    bool JournalEnabled = false;

    void SetUp(NUnitTest::TTestContext& /*context*/) override
    {
        InitFileDevices();

        Runtime.emplace();
        Port = Runtime->GetPortManager().GetTcpPort();
    }

    void TearDown(NUnitTest::TTestContext& /*context*/) override
    {
        Runtime.reset();

        for (const auto& device: FileDevices) {
            TFsPath(device.GetPath()).DeleteIfExists();
        }
    }

    void PrepareFile(const NProto::TFileDeviceArgs& device)
    {
        TFile file(device.GetPath(), EOpenModeFlag::CreateNew);
        file.Resize(device.GetFileSize());
    }

    void InitFileDevices()
    {
        DevPath.MkDirs();

        for (size_t i = 0; i != FileDevices.size(); ++i) {
            const TString uuid = "uuid-" + ToString(i + 1);

            NProto::TFileDeviceArgs& device = FileDevices[i];
            device.SetPath(DevPath / (uuid + ".bin"));
            device.SetBlockSize(4_KB);
            device.SetDeviceId(uuid);
            device.SetPoolName("journalled");
            device.MutableJournalConfig()->SetEnabled(true);
            if (JournalEnabled) {
                // the journal needs its own parts of the device
                device.MutableJournalConfig()->SetLogMetaSize(16_KB);
                device.MutableJournalConfig()->SetLogDataSize(64_KB);
            }
            // large enough for the journal parts to hold a few pages each
            device.SetFileSize(4_MB);

            PrepareFile(device);
        }
    }

    auto CreateDiskAgentConfig() const -> NProto::TDiskAgentConfig
    {
        NProto::TDiskAgentConfig config = CreateDefaultAgentConfig();
        config.SetEnabled(true);
        config.SetBackend(NProto::DISK_AGENT_BACKEND_AIO);
        config.SetAcquireRequired(true);
        config.SetJournalledDeviceTcpServerListenAddress(
            "localhost:" + ToString(Port));
        config.SetJournalConnectionExecutors(JournalConnectionExecutors);
        config.SetJournalEnabled(JournalEnabled);

        config.MutableFileDevices()->Assign(
            FileDevices.begin(),
            FileDevices.end());

        return config;
    }

    auto CreateProvider() const -> IJournalledDeviceServerProviderPtr
    {
        return CreateJournalledDeviceServerProvider(
            std::make_shared<TDiskAgentConfig>(
                CreateDiskAgentConfig(),
                "the-rack",
                0),
            CreateLoggingService("console"));
    }
};

////////////////////////////////////////////////////////////////////////////////

class TTestClient
{
private:
    TSocket Socket;

    TSocketInput In;
    TSocketOutput Out;

public:
    explicit TTestClient(ui16 port)
        : Socket(TNetworkAddress{port})
        , In(Socket)
        , Out(Socket)
    {
        Socket.SetNoDelay(true);
    }

    void Send(const NProto::TDeviceProtocolRequest& request)
    {
        TString payload;
        UNIT_ASSERT(request.SerializeToString(&payload));

        const ui32 wireSize = HostToInet(static_cast<ui32>(payload.size()));
        UNIT_ASSERT_GT(wireSize, 0);

        Out.Write(&wireSize, sizeof(wireSize));
        Out.Write(payload.data(), payload.size());
    }

    auto Receive() -> NProto::TDeviceProtocolResponse
    {
        NProto::TDeviceProtocolResponse response;
        ui32 wireSize = 0;

        In.LoadOrFail(&wireSize, sizeof(wireSize));

        const ui32 size = InetToHost(wireSize);

        TString payload;
        payload.resize(size);
        In.LoadOrFail(payload.Detach(), size);

        Y_ENSURE(response.ParseFromString(payload));

        return response;
    }

    bool WaitForData(TDuration timeout)
    {
        pollfd fd{.fd = Socket, .events = POLLIN, .revents = 0};
        return poll(&fd, 1, static_cast<int>(timeout.MilliSeconds())) > 0;
    }
};

////////////////////////////////////////////////////////////////////////////////

// Dispatches until the response arrives: the disk agent actor handles requests
// only during a dispatch.
auto ReceiveResponse(TTestBasicRuntime& runtime, TTestClient& client)
    -> NProto::TDeviceProtocolResponse
{
    const TInstant deadline = TInstant::Now() + WaitTimeout;

    for (;;) {
        runtime.DispatchEvents(TDispatchOptions(), 10ms);

        if (client.WaitForData(TDuration::MilliSeconds(10))) {
            return client.Receive();
        }

        UNIT_ASSERT_C(
            TInstant::Now() < deadline,
            "no response from the journalled device TCP server");
    }
}

////////////////////////////////////////////////////////////////////////////////

void CheckServesOnlyClientsThatAcquiredDevice(TFixture& fixture)
{
    const TString clientId = "client-id";
    const TString uuid = fixture.FileDevices[0].GetDeviceId();

    auto env = TTestEnvBuilder(*fixture.Runtime)
                   .With(fixture.CreateDiskAgentConfig())
                   .Build();

    TDiskAgentClient diskAgent(*fixture.Runtime);
    diskAgent.WaitReady();

    TTestClient client{fixture.Port};

    ui64 requestId = 0;

    const auto exchange =
        [&](NCloud::NProto::TDeviceProtocolRequest request)
    {
        request.SetRequestId(++requestId);
        client.Send(request);

        auto response = ReceiveResponse(*fixture.Runtime, client);
        UNIT_ASSERT_VALUES_EQUAL(requestId, response.GetRequestId());
        return response;
    };

    const auto writeLogRecord = [&](const TString& requestClientId)
    {
        NCloud::NProto::TDeviceProtocolRequest request;
        auto& proto = *request.MutableWriteLogRecord();
        proto.MutableHeaders()->SetClientId(requestClientId);
        proto.SetDeviceUUID(uuid);
        proto.SetLogSequenceNumber(1);

        auto& group = *proto.MutablePageGroups()->Add();
        group.SetFirstPageNo(0x10);
        group.MutableContent()->Add()->resize(DefaultBlockSize, 'A');

        auto response = exchange(std::move(request));
        UNIT_ASSERT_EQUAL(
            NProto::TDeviceProtocolResponse::ResponseCase::kWriteLogRecord,
            response.GetResponseCase());

        return response.GetWriteLogRecord().GetError();
    };

    const auto readPages = [&](const TString& requestClientId)
    {
        NCloud::NProto::TDeviceProtocolRequest request;
        auto& proto = *request.MutableReadPages();
        proto.MutableHeaders()->SetClientId(requestClientId);
        proto.SetDeviceUUID(uuid);

        auto& group = *proto.MutablePageGroupRefs()->Add();
        group.SetFirstPageNo(0x10);
        group.SetPageSize(DefaultBlockSize);
        group.SetPageCount(1);

        auto response = exchange(std::move(request));
        UNIT_ASSERT_EQUAL(
            NProto::TDeviceProtocolResponse::ResponseCase::kReadPages,
            response.GetResponseCase());

        return response.GetReadPages().GetError();
    };

    //
    // Expect an error: the device is not acquired yet
    //

    for (const auto& error: {writeLogRecord(clientId), readPages(clientId)})
    {
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_BS_INVALID_SESSION,
            error.GetCode(),
            FormatError(error));
    }

    //
    // Acquire the device through the disk agent
    //

    {
        NCloud::NProto::TDeviceProtocolRequest request;
        auto& proto = *request.MutableAcquireDevices();
        proto.MutableHeaders()->SetClientId(clientId);
        *proto.MutableDeviceUUIDs()->Add() = uuid;

        auto response = exchange(std::move(request));
        UNIT_ASSERT_EQUAL(
            NProto::TDeviceProtocolResponse::ResponseCase::kAcquireDevices,
            response.GetResponseCase());

        const auto& error = response.GetAcquireDevices().GetError();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            error.GetCode(),
            FormatError(error));
    }

    //
    // Expect the client that acquired the device to be served
    //

    for (const auto& error: {writeLogRecord(clientId), readPages(clientId)})
    {
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            error.GetCode(),
            FormatError(error));
    }

    //
    // Expect the other clients to be rejected
    //

    for (const auto& error:
         {writeLogRecord("other-client-id"), readPages("other-client-id")})
    {
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_BS_INVALID_SESSION,
            error.GetCode(),
            FormatError(error));
    }
}

////////////////////////////////////////////////////////////////////////////////

// Holds the writes of all the devices while it is closed. Release lets them
// go to the real storage.
struct TWriteGate
{
    std::atomic_bool Closed = false;
    std::atomic<ui32> Held = 0;
    // The held writes that the real storage completed without an error.
    std::atomic<ui32> Completed = 0;
    // The held writes that the real storage failed.
    std::atomic<ui32> Failed = 0;
    // The storages destroyed while a held write was not completed.
    std::atomic<ui32> DestroyedWithWritesHeld = 0;
    TPromise<void> Released = NewPromise<void>();
};

using TWriteGatePtr = std::shared_ptr<TWriteGate>;

////////////////////////////////////////////////////////////////////////////////

class TGatedStorage final: public IStorage
{
private:
    const IStoragePtr Impl;
    const TWriteGatePtr Gate;

public:
    TGatedStorage(IStoragePtr impl, TWriteGatePtr gate)
        : Impl(std::move(impl))
        , Gate(std::move(gate))
    {}

    ~TGatedStorage() override
    {
        if (Gate->Held != Gate->Completed + Gate->Failed) {
            ++Gate->DestroyedWithWritesHeld;
        }
    }

    TFuture<NProto::TZeroBlocksResponse> ZeroBlocks(
        TCallContextPtr callContext,
        std::shared_ptr<NProto::TZeroBlocksRequest> request) override
    {
        return Impl->ZeroBlocks(std::move(callContext), std::move(request));
    }

    TFuture<NProto::TReadBlocksLocalResponse> ReadBlocksLocal(
        TCallContextPtr callContext,
        std::shared_ptr<NProto::TReadBlocksLocalRequest> request) override
    {
        return Impl->ReadBlocksLocal(
            std::move(callContext),
            std::move(request));
    }

    TFuture<NProto::TWriteBlocksLocalResponse> WriteBlocksLocal(
        TCallContextPtr callContext,
        std::shared_ptr<NProto::TWriteBlocksLocalRequest> request) override
    {
        if (!Gate->Closed) {
            return Impl->WriteBlocksLocal(
                std::move(callContext),
                std::move(request));
        }

        ++Gate->Held;

        //
        // Start the real write only after the release: the stop must keep
        // the storage working until then
        //

        return Gate->Released.GetFuture().Apply(
            [impl = Impl,
             gate = Gate,
             callContext = std::move(callContext),
             request = std::move(request)](const TFuture<void>&) mutable
            {
                auto future = impl->WriteBlocksLocal(
                    std::move(callContext),
                    std::move(request));

                return future.Apply(
                    [gate](const auto& future)
                    {
                        if (future.HasException() ||
                            HasError(future.GetValue()))
                        {
                            ++gate->Failed;
                        } else {
                            ++gate->Completed;
                        }
                        return future.GetValue();
                    });
            });
    }

    TFuture<NProto::TError> EraseDevice(
        NProto::EDeviceEraseMethod method) override
    {
        return Impl->EraseDevice(method);
    }

    TStorageBuffer AllocateBuffer(size_t bytesCount) override
    {
        return Impl->AllocateBuffer(bytesCount);
    }

    void ReportIOError() override
    {
        Impl->ReportIOError();
    }
};

////////////////////////////////////////////////////////////////////////////////

class TGatedStorageProvider final: public IStorageProvider
{
private:
    const IStorageProviderPtr Impl;
    const TWriteGatePtr Gate;

public:
    TGatedStorageProvider(IStorageProviderPtr impl, TWriteGatePtr gate)
        : Impl(std::move(impl))
        , Gate(std::move(gate))
    {}

    TFuture<IStoragePtr> CreateStorage(
        const NProto::TVolume& volume,
        const TString& clientId,
        NProto::EVolumeAccessMode accessMode) override
    {
        return Impl->CreateStorage(volume, clientId, accessMode)
            .Apply(
                [gate = Gate](const TFuture<IStoragePtr>& future) -> IStoragePtr
                {
                    return std::make_shared<TGatedStorage>(
                        future.GetValue(),
                        gate);
                });
    }
};

////////////////////////////////////////////////////////////////////////////////

void CheckStopsServerWhenActorSystemStops(TFixture& fixture)
{
    {
        auto env = TTestEnvBuilder(*fixture.Runtime)
                       .With(fixture.CreateDiskAgentConfig())
                       .Build();

        TDiskAgentClient diskAgent(*fixture.Runtime);
        diskAgent.WaitReady();

        // the server accepts connections
        {
            TTestClient client(fixture.Port);
        }

        // the poison pill is lost: the env does not send it
        env.Actors.clear();

        // Stop the actor system before the file IO service, as the daemon
        // does: the journalled devices can still write when the stop begins.
        // The env stops the file IO service in its destructor
        fixture.Runtime.reset();
    }

    UNIT_ASSERT_EXCEPTION(TTestClient(fixture.Port), yexception);
}

////////////////////////////////////////////////////////////////////////////////

struct TConnectionExecutorsFixture: public TFixture
{
    TConnectionExecutorsFixture()
    {
        JournalConnectionExecutors = 2;
    }
};

// The other tests run without the journal: the whole device holds the data.
struct TJournalFixture: public TFixture
{
    TJournalFixture()
    {
        JournalEnabled = true;
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TDiskAgentJournalledDeviceTcpServerTest)
{
    Y_UNIT_TEST_F(ShouldPublishJournalledEndpoint, TFixture)
    {
        NProto::TAgentConfig registeredAgent;
        Runtime->SetObserverFunc([&] (TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() ==
                TEvDiskRegistry::EvRegisterAgentRequest)
            {
                registeredAgent = event
                    ->Get<TEvDiskRegistry::TEvRegisterAgentRequest>()
                    ->Record.GetAgentConfig();
            }
            return TTestActorRuntime::DefaultObserverFunc(event);
        });

        auto env =
            TTestEnvBuilder(*Runtime).With(CreateDiskAgentConfig()).Build();

        TDiskAgentClient diskAgent(*Runtime);
        diskAgent.WaitReady();

        // Registration follows readiness, so wait for it explicitly.
        Runtime->DispatchEvents(TDispatchOptions{
            .CustomFinalCondition = [&] { return registeredAgent.DevicesSize(); }});

        // The disk registry hands the endpoint out with every device.
        UNIT_ASSERT_VALUES_EQUAL(
            FileDevices.size(),
            registeredAgent.DevicesSize());
        for (const auto& device: registeredAgent.GetDevices()) {
            const auto& endpoint = device.GetJournalledEndpoint();
            UNIT_ASSERT_VALUES_EQUAL_C(FQDNHostName(), endpoint.GetHost(), device);
            UNIT_ASSERT_VALUES_EQUAL_C(Port, endpoint.GetPort(), device);
        }
    }

    Y_UNIT_TEST_F(ShouldAcquireDevices, TFixture)
    {
        const TString clientId = "client-id";
        const ui64 requestId = 42;

        auto env =
            TTestEnvBuilder(*Runtime).With(CreateDiskAgentConfig()).Build();

        TDiskAgentClient diskAgent(*Runtime);
        diskAgent.WaitReady();

        TTestClient client{Port};

        {
            NCloud::NProto::TDeviceProtocolRequest request;
            request.SetRequestId(requestId);
            auto& proto = *request.MutableAcquireDevices();
            proto.MutableHeaders()->SetClientId(clientId);
            proto.MutableDeviceUUIDs()->Add("unknown");
            client.Send(request);
        }

        {
            auto response = ReceiveResponse(*Runtime, client);
            UNIT_ASSERT_VALUES_EQUAL(requestId, response.GetRequestId());
            UNIT_ASSERT_EQUAL(
                NProto::TDeviceProtocolResponse::ResponseCase::kAcquireDevices,
                response.GetResponseCase());

            const auto& error = response.GetAcquireDevices().GetError();

            UNIT_ASSERT_VALUES_EQUAL(E_NOT_FOUND, error.GetCode());
        }

        {
            NCloud::NProto::TDeviceProtocolRequest request;
            request.SetRequestId(requestId);
            auto& proto = *request.MutableAcquireDevices();
            proto.MutableHeaders()->SetClientId(clientId);
            *proto.MutableDeviceUUIDs()->Add() = FileDevices[0].GetDeviceId();
            *proto.MutableDeviceUUIDs()->Add() = FileDevices[1].GetDeviceId();
            client.Send(request);
        }

        {
            auto response = ReceiveResponse(*Runtime, client);
            UNIT_ASSERT_VALUES_EQUAL(requestId, response.GetRequestId());
            UNIT_ASSERT_EQUAL(
                NProto::TDeviceProtocolResponse::ResponseCase::kAcquireDevices,
                response.GetResponseCase());

            const auto& error = response.GetAcquireDevices().GetError();

            UNIT_ASSERT_VALUES_EQUAL(S_OK, error.GetCode());
        }

        {
            NCloud::NProto::TDeviceProtocolRequest request;
            request.SetRequestId(requestId);
            auto& proto = *request.MutableReleaseDevices();
            proto.MutableHeaders()->SetClientId(clientId);
            *proto.MutableDeviceUUIDs()->Add() = FileDevices[0].GetDeviceId();
            *proto.MutableDeviceUUIDs()->Add() = FileDevices[1].GetDeviceId();
            client.Send(request);
        }

        {
            auto response = ReceiveResponse(*Runtime, client);
            UNIT_ASSERT_VALUES_EQUAL(requestId, response.GetRequestId());
            UNIT_ASSERT_EQUAL(
                NProto::TDeviceProtocolResponse::ResponseCase::kReleaseDevices,
                response.GetResponseCase());

            const auto& error = response.GetReleaseDevices().GetError();

            UNIT_ASSERT_VALUES_EQUAL(S_OK, error.GetCode());
        }
    }

    Y_UNIT_TEST_F(ShouldServeOnlyClientsThatAcquiredDevice, TFixture)
    {
        CheckServesOnlyClientsThatAcquiredDevice(*this);
    }

    Y_UNIT_TEST_F(
        ShouldServeClientsInConnectionExecutors,
        TConnectionExecutorsFixture)
    {
        CheckServesOnlyClientsThatAcquiredDevice(*this);
    }

    Y_UNIT_TEST_F(ShouldServeClientsWithJournal, TJournalFixture)
    {
        CheckServesOnlyClientsThatAcquiredDevice(*this);
    }

    Y_UNIT_TEST_F(ShouldResetJournalOnSecureErase, TJournalFixture)
    {
        const TString clientId = "client-id";
        const TString uuid = FileDevices[0].GetDeviceId();

        auto env =
            TTestEnvBuilder(*Runtime).With(CreateDiskAgentConfig()).Build();

        TDiskAgentClient diskAgent(*Runtime);
        diskAgent.WaitReady();

        TTestClient client{Port};

        ui64 requestId = 0;

        const auto exchange =
            [&](NCloud::NProto::TDeviceProtocolRequest request)
        {
            request.SetRequestId(++requestId);
            client.Send(request);

            auto response = ReceiveResponse(*Runtime, client);
            UNIT_ASSERT_VALUES_EQUAL(requestId, response.GetRequestId());
            return response;
        };

        const auto acquire = [&]
        {
            NCloud::NProto::TDeviceProtocolRequest request;
            auto& proto = *request.MutableAcquireDevices();
            proto.MutableHeaders()->SetClientId(clientId);
            *proto.MutableDeviceUUIDs()->Add() = uuid;

            const auto error =
                exchange(std::move(request)).GetAcquireDevices().GetError();
            UNIT_ASSERT_VALUES_EQUAL_C(S_OK, error.GetCode(), FormatError(error));
        };

        const auto release = [&]
        {
            NCloud::NProto::TDeviceProtocolRequest request;
            auto& proto = *request.MutableReleaseDevices();
            proto.MutableHeaders()->SetClientId(clientId);
            *proto.MutableDeviceUUIDs()->Add() = uuid;

            const auto error =
                exchange(std::move(request)).GetReleaseDevices().GetError();
            UNIT_ASSERT_VALUES_EQUAL_C(S_OK, error.GetCode(), FormatError(error));
        };

        const auto readJournalTail = [&]
        {
            NCloud::NProto::TDeviceProtocolRequest request;
            auto& proto = *request.MutableReadJournalTail();
            proto.MutableHeaders()->SetClientId(clientId);
            proto.SetDeviceUUID(uuid);

            auto response = exchange(std::move(request)).GetReadJournalTail();
            const auto& error = response.GetError();
            UNIT_ASSERT_VALUES_EQUAL_C(S_OK, error.GetCode(), FormatError(error));
            return response;
        };

        //
        // Write a record to the journal
        //

        acquire();

        {
            NCloud::NProto::TDeviceProtocolRequest request;
            auto& proto = *request.MutableWriteLogRecord();
            proto.MutableHeaders()->SetClientId(clientId);
            proto.SetDeviceUUID(uuid);
            proto.SetLogSequenceNumber(1);

            auto& group = *proto.MutablePageGroups()->Add();
            group.SetFirstPageNo(0x10);
            group.MutableContent()->Add()->resize(DefaultBlockSize, 'A');

            const auto error =
                exchange(std::move(request)).GetWriteLogRecord().GetError();
            UNIT_ASSERT_VALUES_EQUAL_C(S_OK, error.GetCode(), FormatError(error));
        }

        UNIT_ASSERT_VALUES_EQUAL(1, readJournalTail().RecordsSize());

        //
        // Erase the device: the disk agent does not erase a device that a
        // client has acquired
        //

        release();

        diskAgent.SecureEraseDevice(uuid);

        //
        // Check that the journalled device serves requests again and its
        // journal is empty
        //

        acquire();

        UNIT_ASSERT_VALUES_EQUAL(0, readJournalTail().RecordsSize());
    }

    Y_UNIT_TEST_F(ShouldStopServerWhenActorSystemStops, TFixture)
    {
        CheckStopsServerWhenActorSystemStops(*this);
    }

    Y_UNIT_TEST_F(
        ShouldStopServerWithJournalWhenActorSystemStops,
        TJournalFixture)
    {
        CheckStopsServerWhenActorSystemStops(*this);
    }

    Y_UNIT_TEST_F(
        ShouldWaitForWritesInFlightWhenActorSystemStops,
        TJournalFixture)
    {
        const TString clientId = "client-id";
        const TString uuid = FileDevices[0].GetDeviceId();

        auto gate = std::make_shared<TWriteGate>();

        IFileIOServicePtr fileIO = CreateAIOService();
        fileIO->Start();

        IStorageProviderPtr storageProvider =
            std::make_shared<TGatedStorageProvider>(
                CreateTestStorageProvider(
                    fileIO,
                    NNvme::CreateNvmeManagerStub()),
                gate);

        auto env = TTestEnvBuilder(*Runtime)
            .With(fileIO)
            .With(storageProvider)
            .With(CreateDiskAgentConfig())
            .Build();

        TDiskAgentClient diskAgent(*Runtime);
        diskAgent.WaitReady();

        //
        // The actor system runs the pre-stop callbacks in the order of their
        // registration, and the disk agent actor is already registered. So
        // this callback runs right after the stop of the journalled devices
        // returns, before the rest of the actor system stops
        //

        auto stopped = NewPromise<void>();
        Runtime->GetAnyNodeActorSystem()->DeferPreStop(
            [stopped]() mutable
            {
                stopped.SetValue();
            });

        TTestClient client{Port};

        {
            NCloud::NProto::TDeviceProtocolRequest request;
            request.SetRequestId(1);
            auto& proto = *request.MutableAcquireDevices();
            proto.MutableHeaders()->SetClientId(clientId);
            *proto.MutableDeviceUUIDs()->Add() = uuid;
            client.Send(request);

            auto response = ReceiveResponse(*Runtime, client);
            const auto& error = response.GetAcquireDevices().GetError();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                error.GetCode(),
                FormatError(error));
        }

        //
        // Close the gate and send a record: its write to the journal stays
        // in flight
        //

        gate->Closed = true;

        {
            NCloud::NProto::TDeviceProtocolRequest request;
            request.SetRequestId(2);
            auto& proto = *request.MutableWriteLogRecord();
            proto.MutableHeaders()->SetClientId(clientId);
            proto.SetDeviceUUID(uuid);
            proto.SetLogSequenceNumber(1);

            auto& group = *proto.MutablePageGroups()->Add();
            group.SetFirstPageNo(0x10);
            group.MutableContent()->Add()->resize(DefaultBlockSize, 'A');
            client.Send(request);
        }

        for (const TInstant deadline = TInstant::Now() + WaitTimeout;
             gate->Held == 0;)
        {
            Runtime->DispatchEvents(TDispatchOptions(), 10ms);

            UNIT_ASSERT_C(
                TInstant::Now() < deadline,
                "the write did not reach the storage");
        }

        //
        // Watch the stop from another thread. The stop closes the listener
        // first, so a failed connect shows that it has started. After that
        // the stop must not finish while the gate is closed. Release the
        // writes only when this is checked
        //

        std::atomic_bool stoppedBeforeRelease = false;

        std::thread releaser(
            [&, stopFuture = stopped.GetFuture()]
            {
                const TInstant deadline = TInstant::Now() + WaitTimeout;
                while (TInstant::Now() < deadline) {
                    try {
                        TTestClient probe(Port);
                    } catch (...) {
                        break;
                    }
                    Sleep(TDuration::MilliSeconds(10));
                }

                stoppedBeforeRelease = stopFuture.Wait(StopCheckTimeout);
                gate->Released.SetValue();
            });

        //
        // Stop the actor system without the poison pill, and before the file
        // IO service, as the daemon does. The env stops the file IO service
        // in its destructor
        //

        env.Actors.clear();
        Runtime.reset();

        releaser.join();

        UNIT_ASSERT(stopped.HasValue());
        UNIT_ASSERT(!stoppedBeforeRelease);
        UNIT_ASSERT_VALUES_UNEQUAL(0, gate->Held.load());
        UNIT_ASSERT_VALUES_EQUAL(0, gate->Failed.load());
        // the stop keeps the devices until their writes in flight complete
        UNIT_ASSERT_VALUES_EQUAL(0, gate->DestroyedWithWritesHeld.load());
        UNIT_ASSERT_VALUES_EQUAL(gate->Held.load(), gate->Completed.load());
    }

    Y_UNIT_TEST_F(ShouldNotStartServerWhenProviderIsStopped, TFixture)
    {
        auto provider = CreateProvider();

        provider->Stop();

        // the second stop does nothing
        provider->Stop();

        const auto& device = FileDevices[0];

        NProto::TDeviceConfig deviceConfig;
        deviceConfig.SetDeviceUUID(device.GetDeviceId());
        deviceConfig.SetBlockSize(device.GetBlockSize());
        deviceConfig.SetBlocksCount(
            device.GetFileSize() / device.GetBlockSize());

        // the stopped provider does not use the device client and the actor
        // system
        const auto error = provider->StartServer(
            {deviceConfig},
            {{device.GetDeviceId(), device.GetJournalConfig()}},
            nullptr,   // deviceClient
            nullptr,   // actorSystem
            TActorId());

        UNIT_ASSERT_VALUES_EQUAL_C(S_FALSE, error.GetCode(), FormatError(error));
        UNIT_ASSERT_EXCEPTION(TTestClient(Port), yexception);
    }

    Y_UNIT_TEST_F(ShouldStopServerWhenAgentIsDisabled, TFixture)
    {
        auto env =
            TTestEnvBuilder(*Runtime).With(CreateDiskAgentConfig()).Build();

        TDiskAgentClient diskAgent(*Runtime);
        diskAgent.WaitReady();

        // the server accepts connections
        {
            TTestClient client(Port);
        }

        // no devices in the request: the whole agent is disabled
        diskAgent.DisableConcreteAgent(TVector<TString>{});

        UNIT_ASSERT_EXCEPTION(TTestClient(Port), yexception);
    }

    Y_UNIT_TEST_F(ShouldStopServerOnPoisonPill, TFixture)
    {
        auto env =
            TTestEnvBuilder(*Runtime).With(CreateDiskAgentConfig()).Build();

        TDiskAgentClient diskAgent(*Runtime);
        diskAgent.WaitReady();

        // the server accepts connections
        {
            TTestClient client(Port);
        }

        diskAgent.SendRequest(std::make_unique<TEvents::TEvPoisonPill>());
        Runtime->DispatchEvents({}, TDuration::MilliSeconds(10));

        UNIT_ASSERT_EXCEPTION(TTestClient(Port), yexception);
    }
}

}   // namespace NCloud::NBlockStore::NStorage
