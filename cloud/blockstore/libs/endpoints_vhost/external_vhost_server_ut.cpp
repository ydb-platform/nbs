#include "external_vhost_server.h"

#include "cont_io_with_timeout.h"
#include "external_vhost_process.h"

#include <cloud/blockstore/libs/client/session_test.h>
#include <cloud/blockstore/libs/common/constants.h>
#include <cloud/blockstore/libs/diagnostics/config.h>
#include <cloud/blockstore/libs/diagnostics/request_stats.h>
#include <cloud/blockstore/libs/diagnostics/server_stats.h>
#include <cloud/blockstore/libs/diagnostics/server_stats_test.h>
#include <cloud/blockstore/libs/diagnostics/volume_stats.h>
#include <cloud/blockstore/libs/endpoints/endpoint_listener.h>
#include <cloud/blockstore/libs/server/config.h>

#include <cloud/storage/core/libs/common/random.h>
#include <cloud/storage/core/libs/coroutine/executor.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>
#include <cloud/storage/core/libs/diagnostics/monitoring.h>

#include <library/cpp/coroutine/engine/poller.h>
#include <library/cpp/json/json_reader.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/scope.h>
#include <util/generic/yexception.h>
#include <util/string/builder.h>
#include <util/string/vector.h>
#include <util/system/env.h>

#include <fcntl.h>
#include <poll.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cerrno>
#include <thread>
#include <variant>

namespace NCloud::NBlockStore::NServer {

using namespace NThreading;
using NPrivate::CreateEndpointProcess;
using NPrivate::SpawnChild;

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TStartEndpoint
{
    NProto::TStartEndpointRequest Request;
    NProto::TVolume Volume;
};

struct TAlterEndpoint
{
    NProto::TStartEndpointRequest Request;
    NProto::TVolume Volume;
};

struct TStopEndpoint
{
    TString SocketPath;
};

struct TRefreshEndpoint
{
    TString SocketPath;
    NProto::TVolume Volume;
};

struct TCreateExternalEndpoint
{
    TString ClientId;
    TString DiskId;
    TVector<TString> CmdArgs;
    TVector<TString> Cgroups;
    TString LatencySli;
};

struct TPrepareStartExternalEndpoint
{};

struct TStartExternalEndpoint
{};

struct TStopExternalEndpoint
{};

using TEntry = std::variant<
    TStartEndpoint,
    TAlterEndpoint,
    TStopEndpoint,
    TRefreshEndpoint,
    TCreateExternalEndpoint,
    TPrepareStartExternalEndpoint,
    TStartExternalEndpoint,
    TStopExternalEndpoint>;

using THistory = TVector<TEntry>;

////////////////////////////////////////////////////////////////////////////////

struct TTestEndpointListener
    : public IEndpointListener
{
    THistory& History;

    explicit TTestEndpointListener(THistory& history)
        : History {history}
    {}

    TFuture<NProto::TError> StartEndpoint(
        const NProto::TStartEndpointRequest& request,
        const NProto::TVolume& volume,
        NClient::ISessionPtr session) override
    {
        Y_UNUSED(session);

        History.push_back(TStartEndpoint {request, volume});

        return MakeFuture<NProto::TError>();
    }

    TFuture<NProto::TError> AlterEndpoint(
        const NProto::TStartEndpointRequest& request,
        const NProto::TVolume& volume,
        NClient::ISessionPtr session) override
    {
        Y_UNUSED(session);

        History.push_back(TAlterEndpoint {request, volume});

        return MakeFuture<NProto::TError>();
    }

    TFuture<NProto::TError> StopEndpoint(
        const TString& socketPath) override
    {
        History.push_back(TStopEndpoint {socketPath});

        return MakeFuture<NProto::TError>();
    }

    NProto::TError RefreshEndpoint(
        const TString& socketPath,
        const NProto::TVolume& volume) override
    {
        History.push_back(TRefreshEndpoint {socketPath, volume});

        return {};
    }

    TFuture<NProto::TError> SwitchEndpoint(
        const NProto::TStartEndpointRequest& request,
        const NProto::TVolume& volume,
        NClient::ISessionPtr session) override
    {
        Y_UNUSED(request);
        Y_UNUSED(volume);
        Y_UNUSED(session);
        return MakeFuture<NProto::TError>();
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TTestExternalEndpoint
    : public IExternalEndpoint
{
    THistory& History;

    explicit TTestExternalEndpoint(THistory& history)
        : History {history}
    {}

    void PrepareToStart() override
    {
        History.push_back(TPrepareStartExternalEndpoint{});
    }

    void Start() override
    {
        History.push_back(TStartExternalEndpoint{});
    }

    TFuture<NProto::TError> Stop() override
    {
        History.push_back(TStopExternalEndpoint{});

        return MakeFuture<NProto::TError>();
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TFixture
    : public NUnitTest::TBaseFixture
{
    const ILoggingServicePtr Logging = CreateLoggingService("console");
    const IServerStatsPtr ServerStats = CreateServerStatsStub();
    const TExecutorPtr Executor = TExecutor::Create("TestService");
    const TString LocalAgentId = "localhost";
    const TString SocketPath = "/tmp/socket.vhost";
    const NClient::ISessionPtr Session = std::make_shared<NClient::TTestSession>();
    const NProto::TVolume Volume = [] {
        NProto::TVolume volume;

        volume.SetDiskId("vol0");
        volume.SetBlocksCount(10'000);
        volume.SetBlockSize(512_B);
        volume.SetStorageMediaKind(NProto::STORAGE_MEDIA_SSD_LOCAL);

        {
            auto* device = volume.AddDevices();
            device->SetDeviceName("/dev/disk/by-path/pci-0000:00:16.0-sas-phy2-lun-0");
            device->SetDeviceUUID("uuid1");
            device->SetAgentId("localhost");
            device->SetBlockCount(4'000);
            device->SetPhysicalOffset(32'000);
        }

        {
            auto* device = volume.AddDevices();
            device->SetDeviceName("/dev/disk/by-path/pci-0000:00:16.0-sas-phy2-lun-0");
            device->SetDeviceUUID("uuid2");
            device->SetAgentId("localhost");
            device->SetBlockCount(6'000);
            device->SetPhysicalOffset(0);
        }

        return volume;
    } ();

    const NProto::TVolume RemoteVolume = [&] {
        NProto::TVolume volume = Volume;

        volume.SetDiskId("vol1");

        auto* device = volume.AddDevices();
        device->SetDeviceName("/dev/disk/by-partlable/NVMENBS02");
        device->SetDeviceUUID("uuid3");
        device->SetAgentId("remote");

        return volume;
    } ();

    const NProto::TVolume FastPathVolume = [&] {
        NProto::TVolume volume;

        volume.SetDiskId("vol0");
        volume.SetBlocksCount(10'000);
        volume.SetBlockSize(4_KB);
        volume.SetStorageMediaKind(NProto::STORAGE_MEDIA_SSD_NONREPLICATED);
        volume.MutableTags()->insert({TString(UseFastPathTagName), TString()});

        {
            auto* device = volume.AddDevices();
            device->SetDeviceName("/dev/disk/by-path/pci-0000:00:16.0-sas-phy2-lun-0");
            device->SetDeviceUUID("uuid1");
            device->SetAgentId("host1");
            device->SetBlockCount(4'000);
            device->SetPhysicalOffset(32'000);
            auto *rdma = device->MutableRdmaEndpoint();
            rdma->SetHost("host1");
            rdma->SetPort(1111);
        }

        {
            auto* device = volume.AddDevices();
            device->SetDeviceName("/dev/disk/by-path/pci-0000:00:16.0-sas-phy2-lun-0");
            device->SetDeviceUUID("uuid2");
            device->SetAgentId("host2");
            device->SetBlockCount(6'000);
            device->SetPhysicalOffset(0);
            auto *rdma = device->MutableRdmaEndpoint();
            rdma->SetHost("host2");
            rdma->SetPort(2222);
        }

        return volume;
    } ();

    THistory History;

    IEndpointListenerPtr Listener =
        CreateEndpointListener(false, {}, ServerStats);   // No RDMA alignment

public:
    IEndpointListenerPtr CreateEndpointListener(
        bool isAlignedDataEnabled,
        const NProto::TServerConfig& configPatch,
        IServerStatsPtr serverStats)
    {
        TServerAppConfigPtr serverConfigPtr;
        NProto::TServerAppConfig config;
        NProto::TServerConfig serverConfig;
        serverConfig.CopyFrom(configPatch);
        serverConfig.SetSocketAccessMode(S_IRGRP | S_IWGRP | S_IRUSR | S_IWUSR);
        serverConfig.SetVhostServerTimeoutAfterParentExit(
            TDuration::Seconds(30).MilliSeconds());
        *config.MutableServerConfig() = std::move(serverConfig);

        return CreateExternalVhostEndpointListener(
            std::make_shared<TServerAppConfig>(config),
            Logging,
            std::move(serverStats),
            Executor,
            LocalAgentId,
            isAlignedDataEnabled,
            CreateFallbackListener(),
            CreateExternalEndpointFactory());
    }

    NProto::TStartEndpointRequest CreateDefaultStartEndpointRequest()
    {
        NProto::TStartEndpointRequest request;
        request.SetUnixSocketPath(SocketPath);
        request.SetDiskId(Volume.GetDiskId());
        request.SetInstanceId("vm");
        request.SetVolumeAccessMode(NProto::VOLUME_ACCESS_READ_ONLY);
        request.SetVolumeMountMode(NProto::VOLUME_MOUNT_LOCAL);
        request.SetIpcType(NProto::IPC_VHOST);
        request.SetMountSeqNumber(0);
        request.SetClientId("client");
        request.SetVhostQueuesCount(2);
        request.SetDeviceName("local0");
        request.AddClientCGroups("cg-1");
        request.AddClientCGroups("cg-2");

        return request;
    }

private:
    IEndpointListenerPtr CreateFallbackListener()
    {
        return std::make_shared<TTestEndpointListener>(History);
    }

    TExternalEndpointFactory CreateExternalEndpointFactory()
    {
        return [this] (auto ... args) {
            History.push_back(TCreateExternalEndpoint {args...});

            return std::make_shared<TTestExternalEndpoint>(History);
        };
    }
};

////////////////////////////////////////////////////////////////////////////////

bool Equal(const NProto::TDevice& lhs, const NProto::TDevice& rhs)
{
    return lhs.GetBlockCount() == rhs.GetBlockCount()
        && lhs.GetBaseName() == rhs.GetBaseName()
        && lhs.GetAgentId() == rhs.GetAgentId()
        && lhs.GetDeviceUUID() == rhs.GetDeviceUUID()
        && lhs.GetDeviceName() == rhs.GetDeviceName();
}

template <typename T>
bool Equal(
    const google::protobuf::RepeatedPtrField<T>& lhs,
    const google::protobuf::RepeatedPtrField<T>& rhs)
{
    return std::equal(
        lhs.begin(),
        lhs.end(),
        rhs.begin(),
        rhs.end(),
        [] (const auto& x, const auto& y) {
            return Equal(x, y);
        });
}

bool Equal(
    const NProto::TStartEndpointRequest& lhs,
    const NProto::TStartEndpointRequest& rhs)
{
    return lhs.GetUnixSocketPath() == rhs.GetUnixSocketPath()
        && lhs.GetDiskId() == rhs.GetDiskId()
        && lhs.GetInstanceId() == rhs.GetInstanceId()
        && lhs.GetVolumeAccessMode() == rhs.GetVolumeAccessMode()
        && lhs.GetVolumeMountMode() == rhs.GetVolumeMountMode()
        && lhs.GetIpcType() == rhs.GetIpcType()
        && lhs.GetMountSeqNumber() == rhs.GetMountSeqNumber()
        && lhs.GetClientId() == rhs.GetClientId()
        && lhs.GetVhostQueuesCount() == rhs.GetVhostQueuesCount()
        && lhs.GetDeviceName() == rhs.GetDeviceName()
        && std::equal(
            lhs.GetClientCGroups().begin(),
            lhs.GetClientCGroups().end(),
            rhs.GetClientCGroups().begin(),
            rhs.GetClientCGroups().end());
}

bool Equal(const NProto::TVolume& lhs, const NProto::TVolume& rhs)
{
    return lhs.GetDiskId() == rhs.GetDiskId()
        && lhs.GetBlocksCount() == rhs.GetBlocksCount()
        && lhs.GetBlockSize() == rhs.GetBlockSize()
        && lhs.GetStorageMediaKind() == rhs.GetStorageMediaKind()
        && Equal(lhs.GetDevices(), rhs.GetDevices());
}

TString GetArg(const TVector<TString>& args, TStringBuf name)
{
    auto it = Find(args, name);
    if (it == args.end()) {
        return {};
    }
    return *std::next(it);
}

bool HasArg(const TVector<TString>& args, TStringBuf name)
{
    return Find(args, name) != args.end();
}

TVector<TString> GetArgN(const TVector<TString>& args, TStringBuf name)
{
    TVector<TString> values;
    for (size_t i = 0; i != args.size(); ++i) {
        if (args[i] == name && i + 1 != args.size()) {
            values.push_back(args[i + 1]);
        }
    }

    return values;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TExternalEndpointTest)
{
    Y_UNIT_TEST_F(ShouldStartAioExternalEndpoint, TFixture)
    {
        UNIT_ASSERT_VALUES_EQUAL(0, History.size());
        {
            auto request = CreateDefaultStartEndpointRequest();

            auto error = Listener->StartEndpoint(request, Volume, Session)
                .GetValueSync();
            UNIT_ASSERT_C(!HasError(error), error);

            UNIT_ASSERT_VALUES_EQUAL(3, History.size());

            auto* create = std::get_if<TCreateExternalEndpoint>(&History[0]);
            UNIT_ASSERT_C(create, "actual entry: " << History[0].index());

            UNIT_ASSERT_VALUES_EQUAL("", create->LatencySli);
            UNIT_ASSERT_VALUES_EQUAL(Volume.GetDiskId(), create->DiskId);

            /*
                --serial local0                     2
                --disk-id vol0                      2
                --block-size 512                    2
                --socket-path /tmp/socket.vhost     2
                --socket-access-mode ...            2
                -q 2                                2
                --device ...                        2
                --device ...                        2
                --read-only                         1
                --wait-after-parent-exit ...        2
                                                   19
            */

            UNIT_ASSERT_VALUES_EQUAL_C(
                19,
                create->CmdArgs.size(),
                JoinStrings(create->CmdArgs, " "));
            UNIT_ASSERT_VALUES_EQUAL("local0", GetArg(create->CmdArgs, "--serial"));
            UNIT_ASSERT_VALUES_EQUAL(
                "vol0",
                GetArg(create->CmdArgs, "--disk-id"));
            UNIT_ASSERT_VALUES_EQUAL(
                "512",
                GetArg(create->CmdArgs, "--block-size"));
            UNIT_ASSERT_VALUES_EQUAL(
                "30",
                GetArg(create->CmdArgs, "--wait-after-parent-exit"));

            UNIT_ASSERT_VALUES_EQUAL(
                "/tmp/socket.vhost",
                GetArg(create->CmdArgs, "--socket-path"));

            UNIT_ASSERT_VALUES_EQUAL("2", GetArg(create->CmdArgs, "-q"));
            UNIT_ASSERT(FindPtr(create->CmdArgs, "--read-only"));

            auto devices = GetArgN(create->CmdArgs, "--device");

            UNIT_ASSERT_VALUES_EQUAL(2, devices.size());

            UNIT_ASSERT_VALUES_EQUAL(TStringBuilder()
                    << "/dev/disk/by-path/pci-0000:00:16.0-sas-phy2-lun-0:"
                    << (4'000 * 512_B)
                    << ":32000",
                devices[0]);

            UNIT_ASSERT_VALUES_EQUAL(TStringBuilder()
                    << "/dev/disk/by-path/pci-0000:00:16.0-sas-phy2-lun-0:"
                    << (6'000 * 512_B)
                    << ":0",
                devices[1]);

            UNIT_ASSERT_VALUES_EQUAL(request.GetClientId(), create->ClientId);
            UNIT_ASSERT_VALUES_EQUAL(2, create->Cgroups.size());
            UNIT_ASSERT_VALUES_EQUAL("cg-1", create->Cgroups[0]);
            UNIT_ASSERT_VALUES_EQUAL("cg-2", create->Cgroups[1]);

            auto* prepareStart =
                std::get_if<TPrepareStartExternalEndpoint>(&History[1]);
            UNIT_ASSERT_C(prepareStart, "actual entry: " << History[1].index());

            auto* start = std::get_if<TStartExternalEndpoint>(&History[2]);
            UNIT_ASSERT_C(start, "actual entry: " << History[2].index());

            History.clear();
        }

        {
            auto error = Listener->StopEndpoint(SocketPath).GetValueSync();
            UNIT_ASSERT_C(!HasError(error), error);

            UNIT_ASSERT_VALUES_EQUAL(1, History.size());
            auto* stop = std::get_if<TStopExternalEndpoint>(&History[0]);
            UNIT_ASSERT_C(stop, "actual entry: " << History[0].index());
        }
    }

    Y_UNIT_TEST_F(ShouldStartEncryptedAioExternalEndpointWithPath, TFixture)
    {
        auto request = CreateDefaultStartEndpointRequest();
        auto* encryption = request.MutableEncryptionSpec();
        encryption->SetMode(NProto::EEncryptionMode::ENCRYPTION_AES_XTS);
        encryption->MutableKeyPath()->SetFilePath("/tmp/secret.key");

        auto error =
            Listener->StartEndpoint(request, Volume, Session).GetValueSync();
        UNIT_ASSERT_C(!HasError(error), error);

        auto* create = std::get_if<TCreateExternalEndpoint>(&History[0]);

        /*
            --serial local0                     2
            --disk-id vol0                      2
            --block-size 512                    2
            --socket-path /tmp/socket.vhost     2
            --socket-access-mode ...            2
            -q 2                                2
            --device ...                        2
            --device ...                        2
            --read-only                         1
            --wait-after-parent-exit ...        2
            --wait-after-parent-exit ...        2
            --encryption-mode ...               2
            --encryption-key-path ...           2
                                               23
        */

        UNIT_ASSERT_VALUES_EQUAL_C(
            23,
            create->CmdArgs.size(),
            JoinStrings(create->CmdArgs, " "));

        UNIT_ASSERT_VALUES_EQUAL(
            "aes-xts",
            GetArg(create->CmdArgs, "--encryption-mode"));
        UNIT_ASSERT_VALUES_EQUAL(
            "/tmp/secret.key",
            GetArg(create->CmdArgs, "--encryption-key-path"));
    }

    Y_UNIT_TEST_F(ShouldStartEncryptedAioExternalEndpointWithKeyring, TFixture)
    {
        auto request = CreateDefaultStartEndpointRequest();
        auto* encryption = request.MutableEncryptionSpec();
        encryption->SetMode(NProto::EEncryptionMode::ENCRYPTION_AES_XTS);
        encryption->MutableKeyPath()->SetKeyringId(100);

        auto error =
            Listener->StartEndpoint(request, Volume, Session).GetValueSync();
        UNIT_ASSERT_C(!HasError(error), error);

        auto* create = std::get_if<TCreateExternalEndpoint>(&History[0]);

        /*
            --serial local0                     2
            --disk-id vol0                      2
            --block-size 512                    2
            --socket-path /tmp/socket.vhost     2
            --socket-access-mode ...            2
            -q 2                                2
            --device ...                        2
            --device ...                        2
            --read-only                         1
            --wait-after-parent-exit ...        2
            --wait-after-parent-exit ...        2
            --encryption-mode ...               2
            --encryption-keyring-id ...         2
                                               23
        */

        UNIT_ASSERT_VALUES_EQUAL_C(
            23,
            create->CmdArgs.size(),
            JoinStrings(create->CmdArgs, " "));

        UNIT_ASSERT_VALUES_EQUAL(
            "aes-xts",
            GetArg(create->CmdArgs, "--encryption-mode"));
        UNIT_ASSERT_VALUES_EQUAL(
            "100",
            GetArg(create->CmdArgs, "--encryption-keyring-id"));
    }

    Y_UNIT_TEST_F(ShouldStartRdmaExternalEndpoint, TFixture)
    {
        UNIT_ASSERT_VALUES_EQUAL(0, History.size());

        {
            auto request = CreateDefaultStartEndpointRequest();

            auto error = Listener->StartEndpoint(request, FastPathVolume, Session)
                .GetValueSync();
            UNIT_ASSERT_C(!HasError(error), error);

            UNIT_ASSERT_VALUES_EQUAL(3, History.size());

            auto* create = std::get_if<TCreateExternalEndpoint>(&History[0]);
            UNIT_ASSERT_C(create, "actual entry: " << History[0].index());

            UNIT_ASSERT_VALUES_EQUAL(Volume.GetDiskId(), create->DiskId);

            /*
                --serial local0                     2
                --block-size 512                    2
                --socket-path /tmp/socket.vhost     2
                --socket-access-mode ...            2
                -q 2                                2
                --client-id ...                     2
                --disk-id ...                       2
                --device-backend ...                2
                --block-size ...                    2
                --device ...                        2
                --device ...                        2
                --read-only                         1
                --wait-after-parent-exit ...        2
                                                   23
            */

            UNIT_ASSERT_VALUES_EQUAL_C(
                23,
                create->CmdArgs.size(),
                JoinStrings(create->CmdArgs, " "));
            UNIT_ASSERT_VALUES_EQUAL("local0", GetArg(create->CmdArgs, "--serial"));

            UNIT_ASSERT_VALUES_EQUAL(
                "/tmp/socket.vhost",
                GetArg(create->CmdArgs, "--socket-path"));

            UNIT_ASSERT_VALUES_EQUAL("2", GetArg(create->CmdArgs, "-q"));

            UNIT_ASSERT_VALUES_EQUAL("client", GetArg(create->CmdArgs, "--client-id"));

            UNIT_ASSERT_VALUES_EQUAL("vol0", GetArg(create->CmdArgs, "--disk-id"));
            UNIT_ASSERT_VALUES_EQUAL(
                "30",
                GetArg(create->CmdArgs, "--wait-after-parent-exit"));

            UNIT_ASSERT_VALUES_EQUAL("rdma", GetArg(create->CmdArgs, "--device-backend"));

            UNIT_ASSERT_VALUES_EQUAL("4096", GetArg(create->CmdArgs, "--block-size"));

            UNIT_ASSERT(FindPtr(create->CmdArgs, "--read-only"));

            auto devices = GetArgN(create->CmdArgs, "--device");

            UNIT_ASSERT_VALUES_EQUAL(2, devices.size());

            UNIT_ASSERT_VALUES_EQUAL(TStringBuilder()
                    << "rdma://host1:1111/uuid1:"
                    << (4'000 * 4_KB)
                    << ":0",
                devices[0]);

            UNIT_ASSERT_VALUES_EQUAL(TStringBuilder()
                    << "rdma://host2:2222/uuid2:"
                    << (6'000 * 4_KB)
                    << ":0",
                devices[1]);

            UNIT_ASSERT_VALUES_EQUAL(request.GetClientId(), create->ClientId);
            UNIT_ASSERT_VALUES_EQUAL(2, create->Cgroups.size());
            UNIT_ASSERT_VALUES_EQUAL("cg-1", create->Cgroups[0]);
            UNIT_ASSERT_VALUES_EQUAL("cg-2", create->Cgroups[1]);

            auto* prepareStart =
                std::get_if<TPrepareStartExternalEndpoint>(&History[1]);
            UNIT_ASSERT_C(prepareStart, "actual entry: " << History[1].index());

            auto* start = std::get_if<TStartExternalEndpoint>(&History[2]);
            UNIT_ASSERT_C(start, "actual entry: " << History[2].index());

            History.clear();
        }

        {
            auto error = Listener->StopEndpoint(SocketPath).GetValueSync();
            UNIT_ASSERT_C(!HasError(error), error);

            UNIT_ASSERT_VALUES_EQUAL(1, History.size());
            auto* stop = std::get_if<TStopExternalEndpoint>(&History[0]);
            UNIT_ASSERT_C(stop, "actual entry: " << History[0].index());

            History.clear();
        }

        {
            auto alignedDataListener =
                CreateEndpointListener(true, {}, ServerStats);

            auto request = CreateDefaultStartEndpointRequest();

            auto error = alignedDataListener
                             ->StartEndpoint(request, FastPathVolume, Session)
                             .GetValueSync();
            UNIT_ASSERT_C(!HasError(error), error);

            UNIT_ASSERT_VALUES_EQUAL(3, History.size());

            auto* create = std::get_if<TCreateExternalEndpoint>(&History[0]);
            UNIT_ASSERT_C(create, "actual entry: " << History[0].index());

            UNIT_ASSERT_C(
                HasArg(create->CmdArgs, "--rdma-aligned-data"),
                "missing --rdma-aligned-data arg");

            History.clear();
        }
    }

    Y_UNIT_TEST_F(ShouldFallbackOnRemoteVolume, TFixture)
    {
        UNIT_ASSERT_VALUES_EQUAL(0, History.size());

        {
            auto request = CreateDefaultStartEndpointRequest();
            request.SetDiskId(RemoteVolume.GetDiskId());

            auto error = Listener->StartEndpoint(request, RemoteVolume, Session)
                .GetValueSync();
            UNIT_ASSERT_C(!HasError(error), error);

            UNIT_ASSERT_VALUES_EQUAL(1, History.size());

            auto* start = std::get_if<TStartEndpoint>(&History[0]);
            UNIT_ASSERT_C(start, "actual entry: " << History[0].index());
            UNIT_ASSERT_C(Equal(request, start->Request), start->Request);
            UNIT_ASSERT_C(Equal(RemoteVolume, start->Volume), start->Volume);

            History.clear();
        }

        {
            auto error = Listener->StopEndpoint(SocketPath).GetValueSync();
            UNIT_ASSERT_C(!HasError(error), error);

            UNIT_ASSERT_VALUES_EQUAL(1, History.size());
            auto* stop = std::get_if<TStopEndpoint>(&History[0]);
            UNIT_ASSERT_C(stop, "actual entry: " << History[0].index());
        }
    }

    Y_UNIT_TEST_F(ShouldAlterEndpoint, TFixture)
    {
        UNIT_ASSERT_VALUES_EQUAL(0, History.size());

        {
            auto request = CreateDefaultStartEndpointRequest();
            request.SetVolumeAccessMode(NProto::VOLUME_ACCESS_READ_ONLY);
            request.SetVolumeMountMode(NProto::VOLUME_MOUNT_REMOTE);

            auto error = Listener->StartEndpoint(request, Volume, Session)
                .GetValueSync();
            UNIT_ASSERT_C(!HasError(error), error);

            UNIT_ASSERT_VALUES_EQUAL(1, History.size());
            auto* start = std::get_if<TStartEndpoint>(&History[0]);
            UNIT_ASSERT_C(start, "actual entry: " << History[0].index());

            History.clear();
        }

        {
            auto request = CreateDefaultStartEndpointRequest();
            request.SetVolumeAccessMode(NProto::VOLUME_ACCESS_READ_WRITE);
            request.SetVolumeMountMode(NProto::VOLUME_MOUNT_LOCAL);

            auto error = Listener->AlterEndpoint(request, Volume, Session)
                .GetValueSync();
            UNIT_ASSERT_C(!HasError(error), error);

            UNIT_ASSERT_VALUES_EQUAL(4, History.size());

            auto* stop = std::get_if<TStopEndpoint>(&History[0]);
            UNIT_ASSERT_C(stop, "actual entry: " << History[0].index());

            auto* create = std::get_if<TCreateExternalEndpoint>(&History[1]);
            UNIT_ASSERT_C(create, "actual entry: " << History[1].index());

            auto* prepareStart =
                std::get_if<TPrepareStartExternalEndpoint>(&History[2]);
            UNIT_ASSERT_C(prepareStart, "actual entry: " << History[2].index());

            auto* start = std::get_if<TStartExternalEndpoint>(&History[3]);
            UNIT_ASSERT_C(start, "actual entry: " << History[3].index());

            History.clear();
        }

        {
            auto request = CreateDefaultStartEndpointRequest();
            request.SetVolumeAccessMode(NProto::VOLUME_ACCESS_READ_ONLY);
            request.SetVolumeMountMode(NProto::VOLUME_MOUNT_LOCAL);

            auto error = Listener->AlterEndpoint(request, Volume, Session)
                .GetValueSync();
            UNIT_ASSERT_C(!HasError(error), error);

            UNIT_ASSERT_VALUES_EQUAL(4, History.size());

            auto* stop = std::get_if<TStopExternalEndpoint>(&History[0]);
            UNIT_ASSERT_C(stop, "actual entry: " << History[0].index());

            auto* create = std::get_if<TCreateExternalEndpoint>(&History[1]);
            UNIT_ASSERT_C(create, "actual entry: " << History[1].index());

            auto* prepareStart =
                std::get_if<TPrepareStartExternalEndpoint>(&History[2]);
            UNIT_ASSERT_C(prepareStart, "actual entry: " << History[2].index());

            auto* start = std::get_if<TStartExternalEndpoint>(&History[3]);
            UNIT_ASSERT_C(start, "actual entry: " << History[3].index());

            History.clear();
        }

        {
            auto request = CreateDefaultStartEndpointRequest();
            request.SetVolumeAccessMode(NProto::VOLUME_ACCESS_READ_WRITE);
            request.SetVolumeMountMode(NProto::VOLUME_MOUNT_REMOTE);

            auto error = Listener->AlterEndpoint(request, Volume, Session)
                .GetValueSync();
            UNIT_ASSERT_C(!HasError(error), error);

            UNIT_ASSERT_VALUES_EQUAL(2, History.size());

            auto* stop = std::get_if<TStopExternalEndpoint>(&History[0]);
            UNIT_ASSERT_C(stop, "actual entry: " << History[0].index());

            auto* create = std::get_if<TStartEndpoint>(&History[1]);
            UNIT_ASSERT_C(create, "actual entry: " << History[1].index());

            History.clear();
        }

        {
            auto request = CreateDefaultStartEndpointRequest();
            request.SetVolumeAccessMode(NProto::VOLUME_ACCESS_READ_ONLY);
            request.SetVolumeMountMode(NProto::VOLUME_MOUNT_REMOTE);

            auto error = Listener->AlterEndpoint(request, Volume, Session)
                .GetValueSync();
            UNIT_ASSERT_C(!HasError(error), error);

            UNIT_ASSERT_VALUES_EQUAL(1, History.size());

            auto* alter = std::get_if<TAlterEndpoint>(&History[0]);
            UNIT_ASSERT_C(alter, "actual entry: " << History[0].index());

            History.clear();
        }

        {
            auto error = Listener->StopEndpoint(SocketPath).GetValueSync();
            UNIT_ASSERT_C(!HasError(error), error);

            UNIT_ASSERT_VALUES_EQUAL(1, History.size());
            auto* stop = std::get_if<TStopEndpoint>(&History[0]);
            UNIT_ASSERT_C(stop, "actual entry: " << History[0].index());
        }
    }

    Y_UNIT_TEST_F(ShoultPassVhostPteFlushByteThreshold, TFixture)
    {
        UNIT_ASSERT_VALUES_EQUAL(0, History.size());
        {
            const ui64 vhostPteFlushByteThreshold = RandInt<ui64>();
            NProto::TServerConfig serverConfig;
            serverConfig.SetVhostPteFlushByteThreshold(
                vhostPteFlushByteThreshold);
            Listener = CreateEndpointListener(false, serverConfig, ServerStats);
            auto request = CreateDefaultStartEndpointRequest();

            auto error = Listener->StartEndpoint(request, Volume, Session)
                .GetValueSync();
            UNIT_ASSERT_C(!HasError(error), error);

            UNIT_ASSERT_VALUES_EQUAL(3, History.size());

            auto* create = std::get_if<TCreateExternalEndpoint>(&History[0]);
            UNIT_ASSERT_C(create, "actual entry: " << History[0].index());

            UNIT_ASSERT_VALUES_EQUAL(Volume.GetDiskId(), create->DiskId);

            /*
                --serial local0                     2
                --disk-id vol0                      2
                --block-size 512                    2
                --socket-path /tmp/socket.vhost     2
                --socket-access-mode ...            2
                -q 2                                2
                --device ...                        2
                --device ...                        2
                --read-only                         1
                --wait-after-parent-exit ...        2
                --vmpte-flush-threshold  ...        2
                                                   19
            */

            UNIT_ASSERT_VALUES_EQUAL_C(
                21,
                create->CmdArgs.size(),
                JoinStrings(create->CmdArgs, " "));
            UNIT_ASSERT_VALUES_EQUAL("local0", GetArg(create->CmdArgs, "--serial"));
            UNIT_ASSERT_VALUES_EQUAL(
                "vol0",
                GetArg(create->CmdArgs, "--disk-id"));
            UNIT_ASSERT_VALUES_EQUAL(
                "512",
                GetArg(create->CmdArgs, "--block-size"));
            UNIT_ASSERT_VALUES_EQUAL(
                "30",
                GetArg(create->CmdArgs, "--wait-after-parent-exit"));
            UNIT_ASSERT_VALUES_EQUAL(
                ToString(vhostPteFlushByteThreshold),
                GetArg(create->CmdArgs, "--vmpte-flush-threshold"));

            UNIT_ASSERT_VALUES_EQUAL(
                "/tmp/socket.vhost",
                GetArg(create->CmdArgs, "--socket-path"));

            UNIT_ASSERT_VALUES_EQUAL("2", GetArg(create->CmdArgs, "-q"));
            UNIT_ASSERT(FindPtr(create->CmdArgs, "--read-only"));

            auto devices = GetArgN(create->CmdArgs, "--device");
            UNIT_ASSERT_VALUES_EQUAL(2, devices.size());

            History.clear();
        }

        {
            auto error = Listener->StopEndpoint(SocketPath).GetValueSync();
            UNIT_ASSERT_C(!HasError(error), error);

            UNIT_ASSERT_VALUES_EQUAL(1, History.size());
            auto* stop = std::get_if<TStopExternalEndpoint>(&History[0]);
            UNIT_ASSERT_C(stop, "actual entry: " << History[0].index());
        }
    }

    Y_UNIT_TEST_F(ShouldPassThreadPoolSize, TFixture)
    {
        UNIT_ASSERT_VALUES_EQUAL(0, History.size());
        {
            const ui64 threadPoolSize = RandInt<ui64>() % 10 + 1;
            NProto::TServerConfig serverConfig;
            serverConfig.SetExternalVhostServerThreadPoolSize(threadPoolSize);
            Listener = CreateEndpointListener(false, serverConfig, ServerStats);
            auto request = CreateDefaultStartEndpointRequest();

            auto error = Listener->StartEndpoint(request, Volume, Session)
                             .GetValueSync();
            UNIT_ASSERT_C(!HasError(error), error);

            UNIT_ASSERT_VALUES_EQUAL(3, History.size());

            auto* create = std::get_if<TCreateExternalEndpoint>(&History[0]);
            UNIT_ASSERT_C(create, "actual entry: " << History[0].index());

            UNIT_ASSERT_VALUES_EQUAL(Volume.GetDiskId(), create->DiskId);

            /*
                --serial local0                     2
                --disk-id vol0                      2
                --block-size 512                    2
                --socket-path /tmp/socket.vhost     2
                --socket-access-mode ...            2
                -q 2                                2
                --device ...                        2
                --device ...                        2
                --read-only                         1
                --wait-after-parent-exit ...        2
                --thread-pool-size  ...             2
                                                   19
            */

            UNIT_ASSERT_VALUES_EQUAL_C(
                21,
                create->CmdArgs.size(),
                JoinStrings(create->CmdArgs, " "));
            UNIT_ASSERT_VALUES_EQUAL("local0", GetArg(create->CmdArgs, "--serial"));
            UNIT_ASSERT_VALUES_EQUAL(
                "vol0",
                GetArg(create->CmdArgs, "--disk-id"));
            UNIT_ASSERT_VALUES_EQUAL(
                "512",
                GetArg(create->CmdArgs, "--block-size"));
            UNIT_ASSERT_VALUES_EQUAL(
                "30",
                GetArg(create->CmdArgs, "--wait-after-parent-exit"));
            UNIT_ASSERT_VALUES_EQUAL(
                ToString(threadPoolSize),
                GetArg(create->CmdArgs, "--thread-pool-size"));

            UNIT_ASSERT_VALUES_EQUAL(
                "/tmp/socket.vhost",
                GetArg(create->CmdArgs, "--socket-path"));

            UNIT_ASSERT_VALUES_EQUAL("2", GetArg(create->CmdArgs, "-q"));
            UNIT_ASSERT(FindPtr(create->CmdArgs, "--read-only"));

            auto devices = GetArgN(create->CmdArgs, "--device");
            UNIT_ASSERT_VALUES_EQUAL(2, devices.size());

            History.clear();
        }

        {
            auto error = Listener->StopEndpoint(SocketPath).GetValueSync();
            UNIT_ASSERT_C(!HasError(error), error);

            UNIT_ASSERT_VALUES_EQUAL(1, History.size());
            auto* stop = std::get_if<TStopExternalEndpoint>(&History[0]);
            UNIT_ASSERT_C(stop, "actual entry: " << History[0].index());
        }
    }

    Y_UNIT_TEST_F(ShouldMountVolumeAsReadOnly, TFixture)
    {
        UNIT_ASSERT_VALUES_EQUAL(0, History.size());
        const ui64 vhostPteFlushByteThreshold = RandInt<ui64>();
        NProto::TServerConfig serverConfig;
        serverConfig.SetVhostPteFlushByteThreshold(vhostPteFlushByteThreshold);
        Listener = CreateEndpointListener(false, serverConfig, ServerStats);
        auto request = CreateDefaultStartEndpointRequest();
        request.SetVolumeAccessMode(NProto::VOLUME_ACCESS_USER_READ_ONLY);

        auto error =
            Listener->StartEndpoint(request, Volume, Session).GetValueSync();
        UNIT_ASSERT_C(!HasError(error), error);

        UNIT_ASSERT_VALUES_EQUAL(3, History.size());

        auto* create = std::get_if<TCreateExternalEndpoint>(&History[0]);
        UNIT_ASSERT_C(create, "actual entry: " << History[0].index());

        UNIT_ASSERT_VALUES_EQUAL(Volume.GetDiskId(), create->DiskId);
        UNIT_ASSERT(FindPtr(create->CmdArgs, "--read-only"));
    }

    Y_UNIT_TEST_F(
        ShouldPassVolumeLatencyConfigSeparatelyFromArguments,
        TFixture)
    {
        NProto::TLatencySliConfig proto;
        proto.SetEnabled(true);
        auto* media = proto.AddMedia();
        media->SetMediaKind(Volume.GetStorageMediaKind());
        auto* thresholds = media->AddThresholds();
        thresholds->SetOperation(NProto::TLatencySli::READ);
        auto* row = thresholds->AddRanges();
        row->SetStartBytes(1);
        row->SetEndBytes(8193);
        row->SetThresholdUs(1000);
        auto stats = CreateServerStats(
            nullptr,
            std::make_shared<TDiagnosticsConfig>(),
            std::make_shared<TLatencySliConfig>(std::move(proto)),
            CreateMonitoringServiceStub(),
            nullptr,
            CreateRequestStatsStub(),
            CreateVolumeStatsStub());
        auto listener = CreateEndpointListener(false, {}, stats);
        const auto error = listener->StartEndpoint(
            CreateDefaultStartEndpointRequest(),
            Volume,
            Session).GetValueSync();
        UNIT_ASSERT_C(!HasError(error), error);
        UNIT_ASSERT_VALUES_EQUAL(3, History.size());
        const auto* create = std::get_if<TCreateExternalEndpoint>(&History[0]);
        UNIT_ASSERT(create);
        UNIT_ASSERT_VALUES_EQUAL("1;0:1:8193:1000", create->LatencySli);
        UNIT_ASSERT(GetArgN(create->CmdArgs, "--latency-sli").empty());
    }

    Y_UNIT_TEST(ShouldRejectEndpointProcessWhenExecutorStopped)
    {
        auto executor = TExecutor::Create("stats-test");
        executor->Start();
        executor->Stop();

        auto child = SpawnChild("/bin/true", {}, "");
        const auto pid = child.Pid;
        int status = 0;
        Y_DEFER {
            ::waitpid(pid, &status, 0);
        };
        auto stats = std::make_shared<TTestServerStats>();
        UNIT_ASSERT_EXCEPTION_CONTAINS(
            CreateEndpointProcess(
                *executor,
                "client",
                CreateLoggingService("console"),
                TEndpointStats{"client", "disk", stats},
                std::move(child),
                NPrivate::EEndpointStartMode::Initial),
            TServiceError,
            "endpoint executor is stopped");
        const auto waited = ::waitpid(pid, &status, WNOHANG);
        const auto waitError = errno;
        UNIT_ASSERT_VALUES_EQUAL(-1, waited);
        UNIT_ASSERT_VALUES_EQUAL(ECHILD, waitError);
    }

    Y_UNIT_TEST(ShouldKeepRestartedEndpointRunningWhenExecutorStopped)
    {
        auto executor = TExecutor::Create("stats-test");
        executor->Start();
        executor->Stop();

        auto child = SpawnChild(
            "/bin/sh",
            {"-c",
             "trap 'exit 0' INT; echo ready >&2; "
             "while :; do sleep 0.1; done"},
            "");
        Y_DEFER {
            if (child.Pid) {
                child.Kill();
                child.Wait();
            }
        };
        pollfd ready{child.StdErr, POLLIN, 0};
        UNIT_ASSERT(poll(&ready, 1, 5000) > 0 && (ready.revents & POLLIN));

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        auto gaps = counters->GetCounter("LatencyIncompleteStreams", true);
        TEndpointStats stats{
            "client",
            "disk",
            std::make_shared<TTestServerStats>()};
        stats.IncompleteStreams = gaps;
        const auto pid = child.Pid;
        auto process = CreateEndpointProcess(
            *executor,
            "client",
            CreateLoggingService("console"),
            std::move(stats),
            std::move(child),
            NPrivate::EEndpointStartMode::Restart);

        UNIT_ASSERT_VALUES_EQUAL(0, ::waitpid(pid, nullptr, WNOHANG));
        process->Stop();
        auto stopped = NewPromise<NProto::TError>();
        std::thread([process, stopped]() mutable {
            stopped.SetValue(process->Wait());
        }).detach();
        const auto error = stopped.GetFuture().GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_C(!HasError(error), error);
        UNIT_ASSERT_VALUES_EQUAL(1, gaps->Val());
    }

    Y_UNIT_TEST(ShouldReadFinalStatsWhenWriterClosesDuringRead)
    {
        int fds[2];
        const int status = ::pipe2(fds, O_CLOEXEC | O_NONBLOCK);
        UNIT_ASSERT_VALUES_EQUAL(0, status);
        TFileHandle reader{fds[0]};
        TFileHandle writer{fds[1]};

        const auto written = writer.Write("{", 1);
        UNIT_ASSERT_VALUES_EQUAL(1, written);

        TString line;
        TString error;
        bool eof = false;
        TContExecutor executor(
            128_KB,
            IPollerFace::Construct(EContPoller::Epoll));
        auto read = [&](TCont* c) {
            // The writer cannot run until ReadLine consumes the prefix and
            // waits for more data. It closes the pipe before the next poll.
            executor.CreateOwned(
                [&writer](TCont*) {
                    constexpr char tail[] =
                        R"("final":1,"read":{"errors":3},"write":{}})" "\n";
                    writer.Write(tail, sizeof(tail) - 1);
                    writer.Close();
                },
                "writer");

            TContIOWithTimeout io{reader, c, TDuration::Seconds(5)};
            try {
                line = io.ReadLine();
                TString extra;
                eof = io.ReadLine(extra) == 0;
            } catch (...) {
                error = CurrentExceptionMessage();
            }
        };
        executor.Execute(read);

        UNIT_ASSERT_C(!error, error);
        UNIT_ASSERT_VALUES_EQUAL(
            R"({"final":1,"read":{"errors":3},"write":{}})",
            line);
        UNIT_ASSERT(eof);
    }

    Y_UNIT_TEST(ShouldDrainFinalStatsWhenChildExitsBeforeReadersStart)
    {
        auto executor = TExecutor::Create("stats-test");
        executor->Start();
        auto release = NewPromise<void>();
        executor->ExecuteSimple([release] {
            release.GetFuture().Wait(TDuration::Seconds(15));
        });
        Y_DEFER {
            release.TrySetValue();
            executor->Stop();
        };

        auto child = SpawnChild(
            "/bin/sh",
            {"-c", R"(echo '{"final":1,"read":{"errors":3},"write":{}}')"},
            "");
        pollfd stderrPipe{child.StdErr, POLLIN, 0};
        UNIT_ASSERT(poll(&stderrPipe, 1, 5000) > 0);
        UNIT_ASSERT(stderrPipe.revents & POLLHUP);

        auto stats = std::make_shared<TTestServerStats>();
        auto finalRead = NewPromise<void>();
        stats->BatchCompletedHandler =
            [finalRead](auto&, ui64, ui64, ui64 failed, auto, auto) mutable
        {
            if (failed == 3) {
                finalRead.TrySetValue();
            }
        };
        const auto pid = child.Pid;
        auto process = CreateEndpointProcess(
            *executor,
            "client",
            CreateLoggingService("console"),
            TEndpointStats{"client", "disk", stats},
            std::move(child),
            NPrivate::EEndpointStartMode::Initial);

        auto drained = NewPromise<bool>();
        std::thread([process, finalRead, drained]() mutable {
            drained.SetValue(
                !HasError(process->Wait()) && finalRead.HasValue());
        }).detach();

        // Wait until the waiter has reaped the child, leaving its frame in
        // the pipe. The executor still holds the reader's start in its queue.
        siginfo_t info{};
        const auto deadline = TInstant::Now() + TDuration::Seconds(5);
        int result;
        do {
            result = ::waitid(P_PID, pid, &info, WEXITED | WNOHANG | WNOWAIT);
            if (result == -1) {
                break;
            }
            std::this_thread::yield();
        } while (TInstant::Now() < deadline);
        const auto waitError = errno;
        UNIT_ASSERT_VALUES_EQUAL(-1, result);
        UNIT_ASSERT_VALUES_EQUAL(ECHILD, waitError);

        release.SetValue();
        UNIT_ASSERT(drained.GetFuture().GetValue(TDuration::Seconds(5)));
    }

    Y_UNIT_TEST(ShouldDrainFinalStatsOrStopOnExecutorCancellation)
    {
        enum EShutdown { WithoutFinal, WithFinal, CancelCollector };
        for (auto mode: {WithoutFinal, WithFinal, CancelCollector}) {
            const bool finalRecord = mode == WithFinal;
            auto stats = std::make_shared<TTestServerStats>();
            auto baseline = NewPromise<void>();
            auto recovered = NewPromise<void>();
            ui64 errors = 0;
            stats->BatchCompletedHandler =
                [&](auto&, ui64 count, ui64, ui64 failed, auto, auto)
            {
                errors += failed;
                if (count == 2) {
                    recovered.TrySetValue();
                }
                baseline.TrySetValue();
            };
            const TString script =
                TStringBuilder()
                << R"(n=0
stats() {
    n=$((n+1))
    case $n in
        1) echo '{"read":{"count":1},"write":{}}' ;;
        2) : ;;
        3) echo 'malformed' ;;
        *) echo '{"read":{"count":2},"write":{}}' ;;
    esac
}
trap stats USR1
)"
                << "trap 'sleep 3; "
                << (finalRecord ? "echo "
                                  "\"{\\\"final\\\":1,\\\"read\\\":{"
                                  "\\\"errors\\\":3},\\\"write\\\":{}}\"; "
                                : "")
                << "exit 0' INT\n"
                << "echo ready >&2\n"
                << "while :; do sleep 0.1; done\n";
            auto child = SpawnChild("/bin/sh", {"-c", script}, "");
            Y_DEFER
            {
                if (child.Pid) {
                    child.Terminate();
                    child.Wait();
                }
            };
            // Wait until signal handlers exist before starting the stats
            // poller.
            pollfd descriptor{child.StdErr, POLLIN, 0};
            UNIT_ASSERT_C(
                poll(&descriptor, 1, 5000) > 0,
                "child did not start");
            char ready[16];
            UNIT_ASSERT(child.StdErr.Read(ready, sizeof(ready)) > 0);
            auto executor = TExecutor::Create("stats-test");
            executor->Start();
            auto process = CreateEndpointProcess(
                *executor,
                "client",
                CreateLoggingService("console"),
                TEndpointStats{"client", "disk", stats},
                std::move(child),
                NPrivate::EEndpointStartMode::Initial);
            auto stopped = NewPromise<NProto::TError>();
            std::thread stopExecutor;
            std::thread waiter([=]() mutable
                               { stopped.SetValue(process->Wait()); });
            Y_DEFER
            {
                if (!stopped.HasValue()) {
                    process->Stop();
                }
                waiter.join();
                if (stopExecutor.joinable()) {
                    stopExecutor.join();
                } else {
                    executor->Stop();
                }
            };
            baseline.GetFuture().GetValue(TDuration::Seconds(5));
            if (mode == CancelCollector) {
                auto executorStopped = NewPromise<void>();
                stopExecutor = std::thread(
                    [executor, executorStopped]() mutable
                    {
                        executor->Stop();
                        executorStopped.SetValue();
                    });
                // Stop must return while the child is still serving requests.
                executorStopped.GetFuture().GetValue(TDuration::Seconds(5));
            }
            if (finalRecord) {
                recovered.GetFuture().GetValue(TDuration::Seconds(15));
            }
            process->Stop();
            const auto error =
                stopped.GetFuture().GetValue(TDuration::Seconds(10));
            UNIT_ASSERT_C(!HasError(error), error);
            UNIT_ASSERT_VALUES_EQUAL(finalRecord ? 3 : 0, errors);
        }
    }

    Y_UNIT_TEST(ShouldPassLatencyConfigThroughExecEnvironment)
    {
        const auto previous = TryGetEnv("NBS_LATENCY_SLI_CONFIG");
        const auto inherited = TryGetEnv("NBS_SLI_TEST_INHERITED");
        Y_DEFER {
            if (previous) {
                SetEnv("NBS_LATENCY_SLI_CONFIG", *previous);
            } else {
                UnsetEnv("NBS_LATENCY_SLI_CONFIG");
            }
            if (inherited) {
                SetEnv("NBS_SLI_TEST_INHERITED", *inherited);
            } else {
                UnsetEnv("NBS_SLI_TEST_INHERITED");
            }
        };
        const TString parentConfig = "1;1:1:8193:2000";
        SetEnv("NBS_LATENCY_SLI_CONFIG", parentConfig);
        SetEnv("NBS_SLI_TEST_INHERITED", "preserved value");

        // An older child must not receive --latency-sli in argv. The real
        // exec path must replace only this environment variable and preserve
        // unrelated arguments, inherited variables and the parent PID option.
        // Exceed Linux's per-string exec limit with a valid threshold table.
        const auto execStringLimit =
            static_cast<size_t>(sysconf(_SC_PAGESIZE)) * 32;
        TStringBuilder encoded;
        encoded << "1";
        for (size_t i = 0; encoded.size() <= execStringLimit; ++i) {
            encoded << ";0:" << i << ':' << (i + 1) << ":1000";
        }
        const auto table = TLatencySliTable::Deserialize(encoded);
        UNIT_ASSERT(table);
        const auto serialized = table->Serialize();
        UNIT_ASSERT(serialized.size() > execStringLimit);
        const TVector<TString> configs{"1;0:1:8193:1000", "", serialized};
        for (const auto& config: configs) {
            const TString expected =
                config.size() > execStringLimit ? "" : config;
            TString script = TStringBuilder()
                << "set -eu\n"
                << "test \"$NBS_LATENCY_SLI_CONFIG\" = '" << expected << "'\n"
                << "test \"$NBS_SLI_TEST_INHERITED\" = 'preserved value'\n"
                << "test \"$#\" = 3\n"
                << "test \"$1\" = '--existing-option'\n"
                << "test \"$2\" = 'value with spaces'\n"
                << "test \"$3\" = '--blockstore-service-pid=" << getpid()
                << "'\n";
            TVector<TString> args{
                "-c",
                script,
                "child",
                "--existing-option",
                "value with spaces"};
            auto child = SpawnChild("/bin/sh", std::move(args), config);
            const auto error = child.Wait();
            UNIT_ASSERT_C(!HasError(error), FormatError(error));
            if (config.size() > execStringLimit) {
                char message[512];
                const auto size = child.StdErr.Read(message, sizeof(message));
                UNIT_ASSERT(size > 0);
                NJson::TJsonValue warning;
                UNIT_ASSERT(NJson::ReadJsonTree(
                    TStringBuf(message, size),
                    &warning));
                UNIT_ASSERT_VALUES_EQUAL(
                    TLOG_WARNING,
                    warning["priority"].GetInteger());
                UNIT_ASSERT_STRING_CONTAINS(
                    warning["message"].GetString(),
                    "SLI disabled");
            }
            UNIT_ASSERT_VALUES_EQUAL(
                parentConfig,
                GetEnv("NBS_LATENCY_SLI_CONFIG"));
        }
    }
}

}   // namespace NCloud::NBlockStore::NServer
