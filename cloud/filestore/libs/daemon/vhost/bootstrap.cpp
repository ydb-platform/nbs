#include "bootstrap.h"

#include "config_initializer.h"
#include "options.h"

#include <cloud/filestore/libs/client/client.h>
#include <cloud/filestore/libs/client/config.h>
#include <cloud/filestore/libs/client/durable.h>
#include <cloud/filestore/libs/client/probes.h>
#include <cloud/filestore/libs/diagnostics/config.h>
#include <cloud/filestore/libs/diagnostics/critical_events.h>
#include <cloud/filestore/libs/diagnostics/module_stats.h>
#include <cloud/filestore/libs/diagnostics/profile_log.h>
#include <cloud/filestore/libs/diagnostics/request_stats.h>
#include <cloud/filestore/libs/diagnostics/tcmalloc_stats.h>
#include <cloud/filestore/libs/endpoint/endpoint_manager.h>
#include <cloud/filestore/libs/endpoint/listener.h>
#include <cloud/filestore/libs/endpoint/service_auth.h>
#include <cloud/filestore/libs/endpoint_vhost/config.h>
#include <cloud/filestore/libs/endpoint_vhost/listener.h>
#include <cloud/filestore/libs/rdma/helper/helper.h>
#include <cloud/filestore/libs/server/config.h>
#include <cloud/filestore/libs/server/probes.h>
#include <cloud/filestore/libs/server/server.h>
#include <cloud/filestore/libs/service/context.h>
#include <cloud/filestore/libs/service/endpoint.h>
#include <cloud/filestore/libs/service/filestore.h>
#include <cloud/filestore/libs/service/request.h>
#include <cloud/filestore/libs/service/service_actions.h>
#include <cloud/filestore/libs/service/service_auth.h>
#include <cloud/filestore/libs/service_kikimr/auth_provider_kikimr.h>
#include <cloud/filestore/libs/service_kikimr/service.h>
#include <cloud/filestore/libs/service_kikimr/side_channel.h>
#include <cloud/filestore/libs/service_local/config.h>
#include <cloud/filestore/libs/service_local/service.h>
#include <cloud/filestore/libs/service_null/service.h>
#include <cloud/filestore/libs/storage/api/components.h>
#include <cloud/filestore/libs/storage/core/probes.h>
#include <cloud/filestore/libs/vfs/probes.h>
#include <cloud/filestore/libs/vfs_fuse/persistent_state_manager.h>
#include <cloud/filestore/libs/vhost/server.h>

#include <cloud/fastshard/libs/bootstrap/core.h>
#include <cloud/fastshard/libs/filesystem/client/async_client.h>

#include <cloud/storage/core/libs/aio/service.h>
#include <cloud/storage/core/libs/common/file_io_service.h>
#include <cloud/storage/core/libs/common/scheduler.h>
#include <cloud/storage/core/libs/common/task_queue.h>
#include <cloud/storage/core/libs/common/thread_pool.h>
#include <cloud/storage/core/libs/common/timer.h>
#include <cloud/storage/core/libs/daemon/mlock.h>
#include <cloud/storage/core/libs/daemon/public.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>
#include <cloud/storage/core/libs/diagnostics/monitoring.h>
#include <cloud/storage/core/libs/diagnostics/stats_updater.h>
#include <cloud/storage/core/libs/diagnostics/trace_reader.h>
#include <cloud/storage/core/libs/diagnostics/trace_serializer.h>
#include <cloud/storage/core/libs/endpoints/fs/fs_endpoints.h>
#include <cloud/storage/core/libs/endpoints/keyring/keyring_endpoints.h>
#include <cloud/storage/core/libs/file_backed_containers/file_map_memory_limiter.h>
#include <cloud/storage/core/libs/grpc/tls_certificate_provider.h>
#include <cloud/storage/core/libs/grpc/tls_certificate_watcher.h>
#include <cloud/storage/core/libs/io_uring/service.h>
#include <cloud/storage/core/libs/kikimr/actorsystem.h>
#include <cloud/storage/core/libs/rdma/iface/client.h>
#include <cloud/storage/core/libs/user_stats/counter/user_counter.h>

#include <contrib/ydb/core/blobstorage/lwtrace_probes/blobstorage_probes.h>
#include <contrib/ydb/core/tablet_flat/probes.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/protobuf/util/pb_io.h>

#include <util/generic/map.h>
#include <util/generic/overloaded.h>
#include <util/generic/strbuf.h>
#include <util/generic/yexception.h>
#include <util/stream/file.h>
#include <util/string/builder.h>
#include <util/system/fs.h>
#include <util/system/sysstat.h>

namespace NCloud::NFileStore::NDaemon {

using namespace NCloud::NFileStore::NVhost;
using namespace NCloud::NStorage;

namespace {

////////////////////////////////////////////////////////////////////////////////

const TString VhostMetricsComponent = "client";
const TString ServerMetricsComponent = "server";
const TString LocalServiceMetricsComponent = "local_service";

////////////////////////////////////////////////////////////////////////////////

ICertificateProviderPtr CreateClientCertificateProvider(
    const NClient::TClientConfigPtr& config,
    const ICertificateWatcherPtr& certificateWatcher)
{
    if (!config->GetSecurePort()) {
        return CreateCertificateProviderStub();
    }

    TVector<NCloud::TCertificateFiles> certPathList {
        {
            .PrivateKeyPath = config->GetCertPrivateKeyFile(),
            .CertChainPath = config->GetCertFile()
        }
    };

    Y_ENSURE(
        certPathList || config->GetRootCertsFile(),
        "Secure client port is configured without certificates");

    return CreateCertificateProvider(
        certificateWatcher,
        config->GetRootCertsFile(),
        std::move(certPathList));
}

////////////////////////////////////////////////////////////////////////////////

class TFileStoreEndpoints final
    : public IFileStoreEndpoints
{
private:
    using TEndpointsMap = TMap<TString, IFileStoreServicePtr>;
    using TCertificateProvidersMap = TMap<TString, ICertificateProviderPtr>;

private:
    ICertificateWatcherPtr CertificateWatcher;
    ITimerPtr Timer;
    ISchedulerPtr Scheduler;
    ILoggingServicePtr Logging;
    IProfileLogPtr ProfileLog;
    IFileStoreServicePtr LocalService;
    IActorSystemPtr ActorSystem;

    TEndpointsMap Endpoints;
    TCertificateProvidersMap CertificateProviders;

public:
    TFileStoreEndpoints(
            ICertificateWatcherPtr certificateWatcher,
            ITimerPtr timer,
            ISchedulerPtr scheduler,
            ILoggingServicePtr logging,
            IProfileLogPtr profileLog,
            IFileStoreServicePtr localService,
            IActorSystemPtr actorSystem)
        : CertificateWatcher(std::move(certificateWatcher))
        , Timer(std::move(timer))
        , Scheduler(std::move(scheduler))
        , Logging(std::move(logging))
        , ProfileLog(std::move(profileLog))
        , LocalService(std::move(localService))
        , ActorSystem(std::move(actorSystem))
    {}

    void Start() override
    {
        for (const auto& [_, certificateProvider]: CertificateProviders) {
            certificateProvider->Start();
        }

        for (const auto& [_, endpoint]: Endpoints) {
            endpoint->Start();
        }
    }

    void Stop() override
    {
        for (const auto& [_, endpoint]: Endpoints) {
            endpoint->Stop();
        }

        for (const auto& [_, certificateProvider]: CertificateProviders) {
            certificateProvider->Stop();
        }
    }

    IFileStoreServicePtr GetEndpoint(const TString& name) override
    {
        const auto* p = Endpoints.FindPtr(name);
        return p ? *p : nullptr;
    }

    bool AddEndpoint(
        const TString& name,
        const NProto::TClientConfig& config,
        NDaemon::EServiceKind kind,
        NProto::ESideChannelType sideChannelType,
        ui32 permanentActorCount)
    {
        auto clientConfig = std::make_shared<NClient::TClientConfig>(config);
        ICertificateProviderPtr certificateProvider;
        IFileStoreServicePtr fileStore;
        switch (kind) {
            case NDaemon::EServiceKind::Null: {
                fileStore = CreateNullFileStore();
                break;
            }

            case NDaemon::EServiceKind::Kikimr: {
                fileStore = CreateKikimrFileStore(
                    ActorSystem,
                    CreateSideChannel(sideChannelType),
                    permanentActorCount);
                break;
            }

            default: {
                if (LocalService) {
                    fileStore = LocalService;
                } else {
                    certificateProvider = CreateClientCertificateProvider(
                        clientConfig,
                        CertificateWatcher);
                    fileStore = NClient::CreateFileStoreClient(
                        clientConfig,
                        Logging,
                        certificateProvider);
                }
                break;
            }
        }

        const bool inserted = AddEndpoint(
            name,
            std::move(clientConfig),
            std::move(fileStore));

        if (inserted && certificateProvider) {
            CertificateProviders.emplace(name, std::move(certificateProvider));
        }

        return inserted;
    }

    bool Empty() const
    {
        return Endpoints.empty();
    }

private:
    bool AddEndpoint(
        const TString& name,
        std::shared_ptr<NClient::TClientConfig> clientConfig,
        IFileStoreServicePtr filestore)
    {
        if (Endpoints.contains(name)) {
            return false;
        }

        auto client = NClient::CreateDurableClient(
            Logging,
            Timer,
            Scheduler,
            NClient::CreateRetryPolicy(std::move(clientConfig)),
            std::move(filestore));

        Endpoints.emplace(name, std::move(client));
        return true;
    }

    ISideChannelPtr CreateSideChannel(NProto::ESideChannelType sideChannelType)
    {
        switch (sideChannelType) {
            case NProto::SCT_NONE: return nullptr;
            case NProto::SCT_TCP: {
                return CreateTCPSideChannel(
                    *Logging,
                    ProfileLog,
                    Timer,
                    std::make_shared<NFastShard::TFileSystemAsyncClient>());
            }
        }

        Y_ABORT("sct=%d", static_cast<int>(sideChannelType));
    }
};

////////////////////////////////////////////////////////////////////////////////

IFileIOServicePtr CreateFileIOService(const TLocalFileStoreConfig& config)
{
    return std::visit(
        TOverloaded{
            [&](const TNullFileIOConfig& null)
            {
                Y_UNUSED(null);

                TVector<IFileIOServicePtr> fileIOs;
                fileIOs.reserve(Max<ui32>(1, config.GetNumThreads()));
                for (ui32 i = 0; i != config.GetNumThreads(); ++i) {
                    fileIOs.push_back(CreateConcurrentFileIOService(
                        TStringBuilder() << "IO" << (i + 1),
                        CreateFileIOServiceStub()));
                }

                return CreateRoundRobinFileIOService(std::move(fileIOs));
            },
            [&](const TAioConfig& aio)
            {
                return CreateThreadedAIOService(
                    config.GetNumThreads(),
                    {
                        .MaxEvents = aio.GetEntries(),
                    });
            },
            [&](const TIoUringConfig& ring)
            {
                IFileIOServiceFactoryPtr factory = CreateIoUringServiceFactory({
                    .SubmissionQueueEntries = ring.GetEntries(),
                    .MaxKernelWorkersCount = ring.GetMaxKernelWorkersCount(),
                    .ShareKernelWorkers = ring.GetShareKernelWorkers(),
                    .ForceAsyncIO = ring.GetForceAsyncIO(),
                    .PropagateAffinityToKernelWorkers =
                        ring.GetPropagateAffinityToKernelWorkers(),
                    .SQKernelPollingEnabled = ring.GetSQKernelPollingEnabled(),
                });

                if (config.GetNumThreads() <= 1) {
                    return factory->CreateFileIOService();
                }

                return CreateRoundRobinFileIOService(
                    config.GetNumThreads(),
                    *factory);
            },
        },
        config.GetFileIOConfig());
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TString ResolvePersistentStateDirectoryPath(const TVhostServiceConfig& config)
{
    const TString persistentStateDirectoryPath =
        config.GetPersistentStateDirectoryPath();
    const TString handleOpsQueuePath = config.GetHandleOpsQueuePath();
    const TString writeBackCachePath = config.GetWriteBackCachePath();
    const TString directoryHandlesStoragePath =
        config.GetDirectoryHandlesStoragePath();

    TString result = persistentStateDirectoryPath;
    for (const auto* path:
         {&handleOpsQueuePath,
          &writeBackCachePath,
          &directoryHandlesStoragePath})
    {
        if (path->empty()) {
            continue;
        }
        if (!result.empty() && result != *path) {
            ythrow yexception()
                << "Persistent state paths differ: "
                   "PersistentStateDirectoryPath="
                << persistentStateDirectoryPath.Quote()
                << ", HandleOpsQueuePath=" << handleOpsQueuePath.Quote()
                << ", WriteBackCachePath=" << writeBackCachePath.Quote()
                << ", DirectoryHandlesStoragePath="
                << directoryHandlesStoragePath.Quote();
        }
        result = *path;
    }
    return result;
}

////////////////////////////////////////////////////////////////////////////////

TBootstrapVhost::TBootstrapVhost(
        std::shared_ptr<NKikimr::TModuleFactories> kikimrFactories,
        TVhostModuleFactoriesPtr vhostFactories)
    : TBootstrapCommon(
        std::move(kikimrFactories),
        "NFS_VHOST",
        VhostMetricsComponent,
        NUserStats::CreateUserCounterSupplier())
    , VhostModuleFactories(std::move(vhostFactories))
{}

TBootstrapVhost::~TBootstrapVhost() = default;

TConfigInitializerCommonPtr TBootstrapVhost::InitConfigs(int argc, char** argv)
{
    auto options = std::make_shared<TOptionsVhost>();
    options->Parse(argc, argv);

    Configs = std::make_shared<TConfigInitializerVhost>(std::move(options));
    return Configs;
}

void TBootstrapVhost::InitActorSystemPrerequisites()
{
    if (Configs->RdmaConfig.GetClientEnabled()) {
        InitRdmaClient();
    }
}

void TBootstrapVhost::InitRdmaClient()
{
    try {
        RdmaClient = NStorage::CreateRdmaClient(
            Logging,
            Monitoring,
            Configs->RdmaConfig.GetClient());

        STORAGE_INFO("RDMA client initialized");
    } catch (...) {
        RdmaClientError = CurrentExceptionMessage();
    }
}

void TBootstrapVhost::InitComponents()
{
    // The counters of the critical events don't exist until InitDiagnostics.
    if (RdmaClientError) {
        ReportTabletRdmaCritEvent(
            TStringBuilder()
            << "unable to initialize RDMA client: " << RdmaClientError);
    }

    if (Configs->Options->Service == NDaemon::EServiceKind::Local) {
        // clean umask to allow passing permissions to local file system
        Umask(0);
    }

    NVhost::InitLog(Logging);

    ModuleStatsRegistry = CreateModuleStatsRegistry(
        Timer,
        FsCountersProvider,
        FilestoreCounters->GetSubgroup("component", VhostMetricsComponent));

    ModuleStatsUpdater = CreateStatsUpdater(
        Timer,
        BackgroundScheduler,
        ModuleStatsRegistry);

    // Need tcmalloc metrics wrapper for local service since these are usually
    // provided as part of actor system
    if (Configs->Options->Service == NDaemon::EServiceKind::Local)
    {
        TcMallocStatsUpdater = CreateStatsUpdater(
            Timer,
            BackgroundScheduler,
            CreateTcMallocStatsHandler(Monitoring->GetCounters()));
    }

    switch (Configs->VhostServiceConfig->GetEndpointStorageType()) {
        case NCloud::NProto::ENDPOINT_STORAGE_DEFAULT:
        case NCloud::NProto::ENDPOINT_STORAGE_KEYRING: {
            const bool notImplementedErrorIsFatal =
                Configs->VhostServiceConfig->GetEndpointStorageNotImplementedErrorIsFatal();
            EndpointStorage = CreateKeyringEndpointStorage(
                Configs->VhostServiceConfig->GetRootKeyringName(),
                Configs->VhostServiceConfig->GetEndpointsKeyringName(),
                notImplementedErrorIsFatal);
            break;
        }
        case NCloud::NProto::ENDPOINT_STORAGE_FILE:
            EndpointStorage = CreateFileEndpointStorage(
                Configs->VhostServiceConfig->GetEndpointStorageDir());
            break;
        default:
            Y_ABORT(
                "unsupported endpoint storage type %d",
                Configs->VhostServiceConfig->GetEndpointStorageType());
    }

    // Endpoint client providers subscribe to the watcher inside InitEndpoints.
    CertificateWatcher = CreateCertificateWatcher(
        Logging,
        GetComponentName(
            NStorage::TFileStoreComponents::TLS_CERTIFICATE_PROVIDER),
        Scheduler,
        LongRunningTaskExecutor,
        FilestoreCounters->GetSubgroup("component", "certificates"),
        Configs->ServerConfig->GetRefreshCertsPeriod());

    switch (Configs->Options->Service) {
        case NDaemon::EServiceKind::Local:
        case NDaemon::EServiceKind::Kikimr:
            InitEndpoints();
            break;
        case NDaemon::EServiceKind::Null:
            InitNullEndpoints();
            break;
    }

    EndpointManager = CreateActionsService(
        std::move(EndpointManager),
        {{"updatecertificates",
          CreateUpdateCertificatesAction(
              [watcher = CertificateWatcher]
              { return watcher->UpdateCertificates(); })}});

    // Wraps the actions service, so the actions need admin rights.
    if (Configs->Options->Service == EServiceKind::Kikimr) {
        EndpointManager = CreateAuthService(
            std::move(EndpointManager),
            CreateKikimrAuthProvider(ActorSystem),
            Configs->ServerConfig->GetActionsNoAuth());
    }

    auto serverCounters =
        FilestoreCounters->GetSubgroup("component", ServerMetricsComponent);

    TVector<TCertificateFiles> certPathList;
    for (const auto& cert: Configs->ServerConfig->GetCerts()) {
        certPathList.push_back({
            cert.CertPrivateKeyFile,
            cert.CertFile
        });
    }


    if (!Configs->ServerConfig->GetSecurePort()) {
        CertificateProvider = CreateCertificateProviderStub();
    } else {
        Y_ENSURE(
            certPathList,
            "Secure port is configured without certificates");

        CertificateProvider = CreateCertificateProvider(
            CertificateWatcher,
            Configs->ServerConfig->GetRootCertsFile(),
            std::move(certPathList));
    }

    Server = CreateServer(
        Configs->ServerConfig,
        Logging,
        StatsRegistry->GetRequestStats(),
        serverCounters,
        Scheduler,
        EndpointManager,
        CertificateProvider);
    RegisterServer(Server);

    if (LocalService) {
        auto serverConfigProto = Configs->ServerConfig->GetProto();
        serverConfigProto.ClearSecurePort();
        serverConfigProto.SetPort(Configs->Options->LocalServicePort);
        LocalServiceServer = CreateServer(
            std::make_shared<NServer::TServerConfig>(serverConfigProto),
            Logging,
            StatsRegistry->GetRequestStats(),
            serverCounters,
            ProfileLog,
            Scheduler,
            LocalService,
            CertificateProvider);

        STORAGE_INFO("initialized LocalServiceServer: %s",
            serverConfigProto.Utf8DebugString().Quote().c_str());
    }

    InitLWTrace();
}

void TBootstrapVhost::InitEndpoints()
{
    const auto* localServiceConfig =
        Configs->VhostServiceConfig->GetLocalServiceConfig();
    if (localServiceConfig) {
        auto serviceConfig = std::make_shared<TLocalFileStoreConfig>(
            *localServiceConfig);
        serviceConfig->SetFeaturesConfig(Configs->FeaturesConfig);
        ThreadPool = CreateThreadPool("svc", serviceConfig->GetNumThreads());
        FileIOService = CreateFileIOService(*serviceConfig);
        LocalService = CreateLocalFileStore(
            std::move(serviceConfig),
            Timer,
            Scheduler,
            Logging,
            FilestoreCounters->GetSubgroup(
                "component",
                LocalServiceMetricsComponent),
            FileIOService,
            ThreadPool,
            ProfileLog);

        STORAGE_INFO("initialized LocalService: %s",
            localServiceConfig->Utf8DebugString().Quote().c_str());
    }

    auto endpoints = std::make_shared<TFileStoreEndpoints>(
        CertificateWatcher,
        Timer,
        Scheduler,
        Logging,
        ProfileLog,
        LocalService,
        ActorSystem);

    const auto& serviceConfig = *Configs->VhostServiceConfig;
    for (const auto& endpoint: serviceConfig.GetServiceEndpoints()) {
        bool inserted = endpoints->AddEndpoint(
            endpoint.GetName(),
            endpoint.GetClientConfig(),
            Configs->Options->Service,
            serviceConfig.GetSideChannelType(),
            serviceConfig.GetPermanentActorCount());

        if (inserted) {
            STORAGE_INFO("configured endpoint type %s -> %s",
                ToString<EServiceKind>(Configs->Options->Service).c_str(),
                endpoint.ShortDebugString().c_str());
        } else {
            STORAGE_ERROR("duplicated client config: '" << endpoint.GetName() << "'");
        }
    }

    if (endpoints->Empty()) {
        // TODO: ReportCritEvent()
        STORAGE_ERROR("Empty endpoints config");
    }

    FileStoreEndpoints = std::move(endpoints);

    auto fileMapMemoryLimiter = NCloud::CreateFileMapMemoryLimiter(
        NCloud::TFileMapMemoryLimiterConfig{
            .FileMapMemoryLimit =
                Configs->VhostServiceConfig->GetFileMapMemoryLimit()});

    // Shared by all the filesystem loops
    // The per-session sizes of the components are what their state files
    // are created with and what a new file is assumed to add to the total
    const auto& vhostConfig = *Configs->VhostServiceConfig;
    const TString persistentStateDirectoryPath =
        ResolvePersistentStateDirectoryPath(vhostConfig);
    auto persistentState = NFuse::CreatePersistentStateManager({
        .PersistentStateDirectoryPath = persistentStateDirectoryPath,
        .HandleOpsQueueTotalSizeLimit =
            vhostConfig.GetHandleOpsQueueTotalSizeLimit(),
        .WriteBackCacheMinStateFileSize =
            vhostConfig.GetWriteBackCacheMinStateFileSize(),
        .WriteBackCacheTotalSizeLimit =
            vhostConfig.GetWriteBackCacheTotalSizeLimit(),
    });

    EndpointListener = NVhost::CreateEndpointListener(
        Logging,
        Timer,
        Scheduler,
        FileStoreEndpoints,
        VhostModuleFactories->LoopFactory(
            Logging,
            Timer,
            Scheduler,
            StatsRegistry,
            ModuleStatsRegistry,
            FsCountersProvider,
            ProfileLog,
            std::move(persistentState),
            MultiFileSystemEventHandler),
        persistentStateDirectoryPath,
        THandleOpsQueueConfig{
            .StateFileSize =
                Configs->VhostServiceConfig->GetHandleOpsQueueSize(),
        },
        TWriteBackCacheConfig{
            .AutomaticFlushPeriod =
                Configs->VhostServiceConfig
                    ->GetWriteBackCacheAutomaticFlushPeriod(),
            .FlushRetryPeriod = Configs->VhostServiceConfig
                                    ->GetWriteBackCacheFlushRetryPeriod(),
            .FlushMaxWriteRequestSize =
                Configs->VhostServiceConfig
                    ->GetWriteBackCacheFlushMaxWriteRequestSize(),
            .FlushMaxWriteRequestsCount =
                Configs->VhostServiceConfig
                    ->GetWriteBackCacheFlushMaxWriteRequestsCount(),
            .FlushMaxSumWriteRequestsSize =
                Configs->VhostServiceConfig
                    ->GetWriteBackCacheFlushMaxSumWriteRequestsSize(),
            .MaxQueuedFlushBatchesPerNode =
                Configs->VhostServiceConfig
                    ->GetWriteBackCacheMaxQueuedFlushBatchesPerNode(),
            .LockMethod =
                Configs->VhostServiceConfig->GetWriteBackCacheLockMethod(),
        },
        TDirectoryHandleStorageConfig{
            .InitialDataSize = Configs->VhostServiceConfig
                                   ->GetDirectoryHandlesInitialDataSize(),
            .MaxDataAreaStepSize =
                Configs->VhostServiceConfig
                    ->GetDirectoryHandlesMaxDataAreaStepSize()},
        std::move(fileMapMemoryLimiter));

    EndpointManager = CreateEndpointManager(
        Logging,
        EndpointStorage,
        EndpointListener,
        Configs->VhostServiceConfig->GetSocketAccessMode());
}

void TBootstrapVhost::InitNullEndpoints()
{
    EndpointManager = CreateNullEndpointManager();
}

void TBootstrapVhost::InitLWTrace()
{
    TVector<NLWTrace::TProbe**> probes = {
        LWTRACE_GET_PROBES(BLOBSTORAGE_PROVIDER),
        LWTRACE_GET_PROBES(FILESTORE_CLIENT_PROVIDER),
        LWTRACE_GET_PROBES(FILESTORE_SERVER_PROVIDER),
        LWTRACE_GET_PROBES(FILESTORE_STORAGE_PROVIDER),
        LWTRACE_GET_PROBES(FILESTORE_VFS_PROVIDER),
        LWTRACE_GET_PROBES(LWTRACE_INTERNAL_PROVIDER),
        LWTRACE_GET_PROBES(TABLET_FLAT_PROVIDER),
    };

    const TVector<std::tuple<TString, TString>> probesToTrace = {
        {"RequestReceived",              "FILESTORE_VFS_PROVIDER"},
    };

    TBootstrapCommon::InitLWTrace(probes, probesToTrace);
}

void TBootstrapVhost::StartComponents()
{
    if (IsFastShardRuntimeEnabled()) {
        StartFastShardRuntime();
    }

    FILESTORE_LOG_START_COMPONENT(ModuleStatsUpdater);
    FILESTORE_LOG_START_COMPONENT(TcMallocStatsUpdater);
    FILESTORE_LOG_START_COMPONENT(RdmaClient);

    NVhost::StartServer();

    FILESTORE_LOG_START_COMPONENT(ThreadPool);
    // LocalService is started inside FileStoreEndpoints
    FILESTORE_LOG_START_COMPONENT(FileStoreEndpoints);
    FILESTORE_LOG_START_COMPONENT(EndpointManager);
    FILESTORE_LOG_START_COMPONENT(Server);
    FILESTORE_LOG_START_COMPONENT(LocalServiceServer);

    if (EndpointManager) {
        EndpointManager->RestoreEndpoints();
    }
}

void TBootstrapVhost::StopComponents()
{
    FILESTORE_LOG_STOP_COMPONENT(LocalServiceServer);
    FILESTORE_LOG_STOP_COMPONENT(Server);
    FILESTORE_LOG_STOP_COMPONENT(EndpointManager);
    FILESTORE_LOG_STOP_COMPONENT(FileStoreEndpoints);
    // LocalService is stopped inside FileStoreEndpoints
    FILESTORE_LOG_STOP_COMPONENT(ThreadPool);

    NVhost::StopServer();

    FILESTORE_LOG_STOP_COMPONENT(RdmaClient);
    FILESTORE_LOG_STOP_COMPONENT(TcMallocStatsUpdater);
    FILESTORE_LOG_STOP_COMPONENT(ModuleStatsUpdater);

    StopFastShardRuntime();
}

bool TBootstrapVhost::IsFastShardRuntimeEnabled() const
{
    return Configs->VhostServiceConfig
        && Configs->VhostServiceConfig->GetSideChannelType()
            == NProto::SCT_TCP;
}

void TBootstrapVhost::Drain()
{
    if (Configs->Options->Service == NDaemon::EServiceKind::Kikimr &&
        GetShouldContinue().PollState() != TProgramShouldContinue::Continue)
    {
        const int code = GetShouldContinue().GetReturnCode();
        if (code == NodeLeaseExpirationExitCode) {
            ythrow TAppShouldExitWithoutShutdownException()
                << "Node lease is expired";
        }
    }

    if (EndpointManager) {
        EndpointManager->Drain();
    }
}

}   // namespace NCloud::NFileStore::NDaemon
