#include "disk_agent.h"

#include "disk_agent_actor.h"
#include "journalled_device_server.h"

#include <cloud/blockstore/libs/storage/disk_agent/model/config.h>
#include <cloud/blockstore/libs/storage/disk_agent/model/public.h>
#include <cloud/blockstore/libs/storage/disk_agent/testlib/test_env.h>
#include <cloud/blockstore/libs/storage/testlib/ut_helpers.h>

#include <cloud/fastshard/public/api/protos/device.pb.h>

#include <cloud/storage/core/libs/common/proto_helpers.h>

#include <library/cpp/protobuf/util/pb_io.h>

#include <util/folder/tempdir.h>
#include <util/random/random.h>
#include <util/stream/file.h>
#include <util/system/hostname.h>

#include <chrono>
#include <optional>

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

////////////////////////////////////////////////////////////////////////////////

struct TFixture: public NUnitTest::TBaseFixture
{
    const TTempDir TempDir;
    const TFsPath DevPath = TempDir.Path() / "dev";

    std::optional<TTestBasicRuntime> Runtime;
    ui16 Port = 0;

    std::array<NProto::TFileDeviceArgs, 4> FileDevices;

    ui32 JournalConnectionExecutors = 0;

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

struct TConnectionExecutorsFixture: public TFixture
{
    TConnectionExecutorsFixture()
    {
        JournalConnectionExecutors = 2;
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

    Y_UNIT_TEST_F(ShouldStopServerWhenActorSystemStops, TFixture)
    {
        {
            auto env = TTestEnvBuilder(*Runtime)
                .With(CreateDiskAgentConfig())
                .Build();

            TDiskAgentClient diskAgent(*Runtime);
            diskAgent.WaitReady();

            // the server accepts connections
            {
                TTestClient client(Port);
            }

            // the poison pill is lost: the env does not send it
            env.Actors.clear();
        }

        Runtime.reset();

        UNIT_ASSERT_EXCEPTION(TTestClient(Port), yexception);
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
