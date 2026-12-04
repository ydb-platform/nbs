#include "journalled_device_server.h"

#include <cloud/blockstore/libs/diagnostics/critical_events.h>
#include <cloud/blockstore/libs/storage/disk_agent/fastshard/journalled_device_manager.h>
#include <cloud/blockstore/libs/storage/disk_agent/model/config.h>

#include <cloud/fastshard/libs/journal/server/builder.h>
#include <cloud/fastshard/libs/journal/server/service.h>

#include <cloud/storage/core/libs/common/startable.h>
#include <cloud/storage/core/libs/common/timer.h>
#include <cloud/storage/core/libs/coroutine/executor.h>
#include <cloud/storage/core/libs/diagnostics/critical_events.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>

#include <util/generic/hash_set.h>
#include <util/string/builder.h>
#include <util/system/mutex.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NJournalled;
using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

TNetworkAddress CreateNetworkAddress(TStringBuf s)
{
    TStringBuf hostRef;
    TStringBuf portRef;
    s.RSplit(':', hostRef, portRef);

    return {
        hostRef ? TString(hostRef).c_str() : nullptr,
        FromString<ui16>(portRef)};
}

////////////////////////////////////////////////////////////////////////////////

class TJournalledDeviceServerProvider final
    : public IJournalledDeviceServerProvider
{
private:
    const TDiskAgentConfigPtr AgentConfig;
    const ILoggingServicePtr Logging;

    // Serializes StartServer and Stop: the disk agent actor and the pre-stop
    // callback of the actor system call them from different threads
    TMutex Lock;
    bool Stopped = false;

    TLog Log;
    TExecutorPtr Executor;
    TVector<TExecutorPtr> ConnectionExecutors;
    IStartablePtr Server;

    // The backend of |Server|: set from the build of the server until Stop.
    // FormatDeviceJournal is called from the executors, which Stop waits for
    // under |Lock|, so it reads |Backend| under its own lock
    TMutex BackendLock;
    NJournalled::IServerBackendPtr Backend;

    // The devices of the server that has been started. Stop keeps them:
    // a journal that is erased after the stop is left without a format
    THashSet<TString> JournalledDevices;

public:
    TJournalledDeviceServerProvider(
            TDiskAgentConfigPtr agentConfig,
            ILoggingServicePtr logging)
        : AgentConfig(std::move(agentConfig))
        , Logging(std::move(logging))
    {}

    void Stop() override;

    TFuture<NProto::TError> StopJournalledDevice(const TString& uuid) override;

    TFuture<NProto::TError> FormatDeviceJournal(const TString& uuid) override;

    NProto::TError StartServer(
        TVector<NProto::TDeviceConfig> devices,
        THashMap<TString, NProto::TJournalConfig> journalConfigs,
        TDeviceClientPtr deviceClient,
        NActors::TActorSystem* actorSystem,
        const NActors::TActorId& diskAgentActorId) override;

private:
    NProto::TError DoStartServer(
        TVector<NProto::TDeviceConfig> devices,
        THashMap<TString, NProto::TJournalConfig> journalConfigs,
        TDeviceClientPtr deviceClient,
        NActors::TActorSystem* actorSystem,
        const NActors::TActorId& diskAgentActorId);
};

////////////////////////////////////////////////////////////////////////////////

void TJournalledDeviceServerProvider::Stop()
{
    //
    // Wait for the start in progress and forbid the next one. A server that
    // starts after the stop would never be stopped
    //

    auto guard = Guard(Lock);

    Stopped = true;

    //
    // Stop the server first: it stops the journalled devices, and they need
    // the executors to finish their requests
    //

    if (auto server = std::exchange(Server, nullptr)) {
        server->Stop();
    }

    with_lock (BackendLock) {
        Backend.reset();
    }

    for (const auto& executor: std::exchange(ConnectionExecutors, {})) {
        executor->Stop();
    }

    if (auto executor = std::exchange(Executor, nullptr)) {
        executor->Stop();
    }
}

NProto::TError TJournalledDeviceServerProvider::StartServer(
    TVector<NProto::TDeviceConfig> devices,
    THashMap<TString, NProto::TJournalConfig> journalConfigs,
    TDeviceClientPtr deviceClient,
    NActors::TActorSystem* actorSystem,
    const NActors::TActorId& diskAgentActorId)
{
    if (journalConfigs.empty()) {
        return {};
    }

    auto guard = Guard(Lock);

    if (Stopped) {
        // The agent is shutting down or is disabled, it is not an error
        return MakeError(
            S_FALSE,
            "the journalled device server provider is stopped");
    }

    try {
        return DoStartServer(
            std::move(devices),
            std::move(journalConfigs),
            std::move(deviceClient),
            actorSystem,
            diskAgentActorId);
    } catch (const TServiceError& e) {
        return MakeError(e.GetCode(), TString(e.GetMessage()));
    } catch (...) {
        return MakeError(E_FAIL, CurrentExceptionMessage());
    }
}

NProto::TError TJournalledDeviceServerProvider::DoStartServer(
    TVector<NProto::TDeviceConfig> devices,
    THashMap<TString, NProto::TJournalConfig> journalConfigs,
    TDeviceClientPtr deviceClient,
    NActors::TActorSystem* actorSystem,
    const NActors::TActorId& diskAgentActorId)
{
    auto address = AgentConfig->GetJournalledDeviceTcpServerListenAddress();
    if (address.empty()) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder()
                << "the listen address is not configured, but there are "
                << journalConfigs.size() << " journalled devices");
    }

    TVector<TJournalledDeviceConfig> configs;
    for (const auto& config: devices) {
        auto it = journalConfigs.find(config.GetDeviceUUID());
        if (it != journalConfigs.end()) {
            const auto& journalConfig = it->second;
            configs.emplace_back(
                TJournalledDeviceConfig{
                    .DeviceUUID = config.GetDeviceUUID(),
                    .BlocksCount = config.GetBlocksCount(),
                    .BlockSize = config.GetBlockSize(),
                    .LogMetaSize = journalConfig.GetLogMetaSize(),
                    .LogDataSize = journalConfig.GetLogDataSize()});
            journalConfigs.erase(it);
        }
    }

    if (!journalConfigs.empty()) {
        TStringBuilder missing;
        for (const auto& [id, _]: journalConfigs) {
            missing << (missing.empty() ? "" : ", ") << id.Quote();
        }

        ReportJournalledDeviceCreationError(
            TStringBuilder()
            << "Journalled devices not found among the disk agent devices: "
            << missing);
    }

    if (configs.empty()) {
        return MakeError(
            E_NOT_FOUND,
            "none of the journalled devices is among the disk agent devices");
    }

    THashSet<TString> journalledDevices;
    for (const auto& config: configs) {
        journalledDevices.insert(config.DeviceUUID);
    }

    auto deviceManager = CreateDeviceManager(
        CreateWallClockTimer(),
        std::move(deviceClient),
        actorSystem,
        diskAgentActorId);

    const ui32 restoreConcurrency =
        Max<ui32>(AgentConfig->GetJournalRestoreConcurrency(), 1);

    //
    // Create the log here and not in the constructor: the disk agent actor
    // creates the provider before the logging service is ready
    //

    Log = Logging->CreateLog("BLOCKSTORE_DISK_AGENT");

    const ui32 connectionExecutors =
        AgentConfig->GetJournalConnectionExecutors();

    STORAGE_INFO(
        "Starting journalled device TCP server on "
        << address.Quote() << ", restoring up to " << restoreConcurrency
        << " journals at once, with " << connectionExecutors
        << " connection executor(s)...");

    //
    // Keep the executors and the server in the fields before the start. If
    // the start fails in the middle, Stop still stops what is running
    //

    Executor = TExecutor::Create("JD");

    for (ui32 i = 0; i != connectionExecutors; ++i) {
        ConnectionExecutors.push_back(
            TExecutor::Create(TStringBuilder() << "JD.Conn" << i));
    }

    NJournalled::TServerBuilder builder(
        Logging,
        Executor,
        std::move(deviceManager),
        ConnectionExecutors,
        NJournalled::TServerConfig{
            .ListenAddress = CreateNetworkAddress(address),
            .JournalEnabled = AgentConfig->GetJournalEnabled(),
            .RestoreConcurrency = restoreConcurrency,
        },
        std::move(configs));

    Server = builder.Build();

    with_lock (BackendLock) {
        Backend = builder.GetBackend();
        JournalledDevices = std::move(journalledDevices);
    }

    Executor->Start();
    for (const auto& executor: ConnectionExecutors) {
        executor->Start();
    }

    Server->Start();

    STORAGE_INFO("Journalled device TCP server started on " << address.Quote());

    return {};
}

TFuture<NProto::TError> TJournalledDeviceServerProvider::StopJournalledDevice(
    const TString& uuid)
{
    auto guard = Guard(Lock);

    if (!Backend) {
        return NThreading::MakeFuture(NProto::TError());
    }

    return Backend->StopDevice(uuid);
}

TFuture<NProto::TError> TJournalledDeviceServerProvider::FormatDeviceJournal(
    const TString& uuid)
{
    auto guard = Guard(BackendLock);

    if (Backend) {
        return Backend->FormatDeviceJournal(uuid);
    }

    if (JournalledDevices.contains(uuid)) {
        return NThreading::MakeFuture(MakeError(
            E_REJECTED,
            TStringBuilder()
                << "unable to format the journal of device " << uuid.Quote()
                << ": the journalled device server is stopped"));
    }

    return NThreading::MakeFuture(NProto::TError());
}

////////////////////////////////////////////////////////////////////////////////

struct TJournalledDeviceServerProviderStub final
    : public IJournalledDeviceServerProvider
{
    NProto::TError StartServer(
        TVector<NProto::TDeviceConfig> devices,
        THashMap<TString, NProto::TJournalConfig> journalConfigs,
        TDeviceClientPtr deviceClient,
        NActors::TActorSystem* actorSystem,
        const NActors::TActorId& diskAgentActorId) override
    {
        Y_UNUSED(devices);
        Y_UNUSED(journalConfigs);
        Y_UNUSED(deviceClient);
        Y_UNUSED(actorSystem);
        Y_UNUSED(diskAgentActorId);

        return {};
    }

    void Stop() override
    {}

    TFuture<NProto::TError> StopJournalledDevice(const TString& uuid) override
    {
        Y_UNUSED(uuid);

        return MakeFuture(NProto::TError());
    }

    TFuture<NProto::TError> FormatDeviceJournal(const TString& uuid) override
    {
        Y_UNUSED(uuid);

        return MakeFuture(NProto::TError());
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IJournalledDeviceServerProviderPtr CreateJournalledDeviceServerProvider(
    TDiskAgentConfigPtr agentConfig,
    ILoggingServicePtr logging)
{
    return std::make_shared<TJournalledDeviceServerProvider>(
        std::move(agentConfig),
        std::move(logging));
}

IJournalledDeviceServerProviderPtr CreateJournalledDeviceServerProviderStub()
{
    return std::make_shared<TJournalledDeviceServerProviderStub>();
}

}   // namespace NCloud::NBlockStore::NStorage
