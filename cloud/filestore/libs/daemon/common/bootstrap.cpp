#include "bootstrap.h"

#include "config_initializer.h"

#include <cloud/fastshard/libs/bootstrap/core.h>

#include <cloud/filestore/libs/diagnostics/config.h>
#include <cloud/filestore/libs/diagnostics/filesystem_counters.h>
#include <cloud/filestore/libs/diagnostics/metrics/service.h>
#include <cloud/filestore/libs/diagnostics/profile_log.h>
#include <cloud/filestore/libs/diagnostics/request_stats.h>
#include <cloud/filestore/libs/diagnostics/restart_count.h>
#include <cloud/filestore/libs/diagnostics/trace_serializer.h>
#include <cloud/filestore/libs/server/probes.h>
#include <cloud/filestore/libs/server/server.h>
#include <cloud/filestore/libs/service/filesystem_event.h>
#include <cloud/filestore/libs/storage/core/config.h>
#include <cloud/filestore/libs/storage/init/actorsystem.h>
#include <cloud/storage/core/libs/aio/service.h>
#include <cloud/storage/core/libs/common/cpu_topology.h>
#include <cloud/storage/core/libs/common/file_io_service.h>
#include <cloud/storage/core/libs/common/scheduler.h>
#include <cloud/storage/core/libs/common/task_queue.h>
#include <cloud/storage/core/libs/common/thread_pool.h>
#include <cloud/storage/core/libs/common/timer.h>
#include <cloud/storage/core/libs/daemon/mlock.h>
#include <cloud/storage/core/libs/diagnostics/stats_fetcher.h>
#include <cloud/storage/core/libs/diagnostics/critical_events.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>
#include <cloud/storage/core/libs/diagnostics/monitoring.h>
#include <cloud/storage/core/libs/diagnostics/stats_updater.h>
#include <cloud/storage/core/libs/diagnostics/trace_processor_mon.h>
#include <cloud/storage/core/libs/diagnostics/trace_processor.h>
#include <cloud/storage/core/libs/grpc/tls_certificate_provider.h>
#include <cloud/storage/core/libs/grpc/tls_certificate_watcher.h>
#include <cloud/storage/core/libs/kikimr/actorsystem.h>
#include <cloud/storage/core/libs/kikimr/node.h>
#include <cloud/storage/core/libs/kikimr/proxy.h>

#include <cloud/fastshard/libs/filesystem/impl/factory/shard_factory.h>

#include <library/cpp/lwtrace/mon/mon_lwtrace.h>
#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/monlib/dynamic_counters/page.h>
#include <library/cpp/monlib/service/monservice.h>
#include <library/cpp/protobuf/util/pb_io.h>

#include <util/generic/yexception.h>
#include <util/stream/file.h>
#include <util/string/join.h>
#include <util/system/fs.h>

#include <sched.h>

namespace NCloud::NFileStore::NDaemon {

using namespace NActors;
using namespace NKikimr;

using namespace NLWTrace;
using namespace NMonitoring;

using namespace NServer;

using namespace NCloud::NStorage;

namespace {

////////////////////////////////////////////////////////////////////////////////

const TString TraceLoggerId = "st_trace_logger";
const TString SlowRequestsFilterId = "st_slow_requests_filter";

} // namespace

////////////////////////////////////////////////////////////////////////////////

// Use TMonService2, the same base as vhost-local monitoring
struct TBootstrapCommon::TStartupMonitoring final: TMonService2
{
    using TMonService2::TMonService2;

    ~TStartupMonitoring() override
    {
        // TMtHttpServer stops its workers after TMonService2 destroys its
        // page registry and auth provider. Stop them here while both are alive.
        try {
            Stop();
        } catch (...) {
            // Destroying the pages is unsafe if the workers failed to stop.
            Y_ABORT(
                "Cannot stop startup monitoring: %s",
                CurrentExceptionMessage().c_str());
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

TBootstrapCommon::TBootstrapCommon(
        std::shared_ptr<NKikimr::TModuleFactories> moduleFactories,
        TString logComponent,
        TString metricsComponent,
        std::shared_ptr<NUserStats::IUserCounterSupplier> userCounters)
    : MetricsComponent(std::move(metricsComponent))
    , LogComponent(std::move(logComponent))
    , ModuleFactories(std::move(moduleFactories))
    , UserCounters(std::move(userCounters))
    , MultiFileSystemEventHandler(CreateMultiFileSystemEventHandler())
{
}

TBootstrapCommon::~TBootstrapCommon()
{}

void TBootstrapCommon::Start()
{
    FILESTORE_LOG_START_COMPONENT(Logging);
    FILESTORE_LOG_START_COMPONENT(Monitoring);
    FILESTORE_LOG_START_COMPONENT(FileIOService);
    FILESTORE_LOG_START_COMPONENT(Metrics);
    FILESTORE_LOG_START_COMPONENT(TraceProcessor);
    FILESTORE_LOG_START_COMPONENT(TraceSerializer);

    // Close the listening sockets asynchronously so in-flight scrapes cannot
    // delay startup. Kikimr retries if it binds before the port is released.
    if (StartupMonitoring) {
        StartupMonitoring->Shutdown();
    }
    FILESTORE_LOG_START_COMPONENT(ActorSystem);
    FILESTORE_LOG_START_COMPONENT(BackgroundThreadPool);
    FILESTORE_LOG_START_COMPONENT(ProfileLog);
    FILESTORE_LOG_START_COMPONENT(RequestStatsUpdater);
    FILESTORE_LOG_START_COMPONENT(CertificateWatcher);
    FILESTORE_LOG_START_COMPONENT(CertificateProvider);

    StartComponents();

    // we need to start scheduler after all other components for 2 reasons:
    // 1) any component can schedule a task that uses a dependency that hasn't
    // started yet
    // 2) we have loops in our dependencies, so there is no 'correct' starting
    // order
    FILESTORE_LOG_START_COMPONENT(Scheduler);
    FILESTORE_LOG_START_COMPONENT(BackgroundScheduler);

    if (Configs->Options->MemLock) {
        LockProcessMemory(Log);
        STORAGE_INFO("Process memory locked");
    }

    // StartupInProgress is a dynamic counter used as a gauge for service
    // startup. It reports 1 from before node registration until Start()
    // completes successfully, then reports 0.
    if (StartupInProgress) {
        *StartupInProgress = 0;
    }
}

void TBootstrapCommon::Stop()
{
    // Join the startup listener's workers, including after a failed Init().
    StopStartupMonitoring();
    Drain();

    // Before the scheduler: an on-demand certificate update needs it and would
    // otherwise keep its request in flight until the server stops.
    FILESTORE_LOG_STOP_COMPONENT(CertificateWatcher);

    // stopping scheduler before all other components to avoid races between
    // scheduled tasks and shutting down of component dependencies
    FILESTORE_LOG_STOP_COMPONENT(BackgroundScheduler);
    FILESTORE_LOG_STOP_COMPONENT(Scheduler);

    StopComponents();

    FILESTORE_LOG_STOP_COMPONENT(CertificateProvider);
    FILESTORE_LOG_STOP_COMPONENT(RequestStatsUpdater);
    FILESTORE_LOG_STOP_COMPONENT(ProfileLog);
    FILESTORE_LOG_STOP_COMPONENT(BackgroundThreadPool);
    FILESTORE_LOG_STOP_COMPONENT(ActorSystem);
    FILESTORE_LOG_STOP_COMPONENT(TraceSerializer);
    FILESTORE_LOG_STOP_COMPONENT(TraceProcessor);
    FILESTORE_LOG_STOP_COMPONENT(Metrics);
    FILESTORE_LOG_STOP_COMPONENT(FileIOService);
    FILESTORE_LOG_STOP_COMPONENT(Monitoring);
    FILESTORE_LOG_STOP_COMPONENT(Logging);
}

void TBootstrapCommon::StartFastShardRuntime()
{
    const auto& cpus = GetFastShardCpus();
    if (cpus.empty()) {
        NCloud::NFastShard::Init();
    } else {
        cpu_set_t mask;
        CPU_ZERO(&mask);
        for (ui32 cpu: cpus) {
            CPU_SET(cpu, &mask);
        }

        NCloud::NFastShard::Init(mask);
    }

    FastShardRuntimeStarted = true;
}

void TBootstrapCommon::StopFastShardRuntime()
{
    if (FastShardRuntimeStarted) {
        NCloud::NFastShard::Destroy();
        FastShardRuntimeStarted = false;
    }
}

const TVector<ui32>& TBootstrapCommon::GetFastShardCpus()
{
    if (!FastShardCpus) {
        FastShardCpus = SelectFastShardCpus();
    }

    return *FastShardCpus;
}

TVector<ui32> TBootstrapCommon::SelectFastShardCpus()
{
    const auto& config = *Configs->StorageConfig;

    const ui32 coreCount = config.GetFastShardCpuCoreCount();
    if (!coreCount) {
        return {};
    }

    //
    // Read the affinity here, on the main thread at start: this is the mask
    // the daemon got from outside
    //

    const auto allowedCpus = GetCurrentThreadCpus();

    const auto [topology, error] = ReadCpuTopology();
    if (HasError(error)) {
        STORAGE_WARN(
            "Cannot read the CPU topology: " << FormatError(error)
            << ", FastShard runtime uses all " << allowedCpus.size()
            << " CPUs");
        return {};
    }

    if (topology.empty()) {
        STORAGE_WARN(
            "CPU topology is not known, FastShard runtime uses all "
            << allowedCpus.size() << " CPUs");
        return {};
    }

    auto cpus = SelectCpusOnSingleNumaNode(topology, allowedCpus, coreCount);

    if (cpus.empty()) {
        STORAGE_WARN(
            "No NUMA node with " << coreCount << " free cores"
            << ", FastShard runtime uses all " << allowedCpus.size()
            << " CPUs");
        return {};
    }

    STORAGE_INFO(
        "FastShard runtime uses CPUs [" << JoinSeq(",", cpus) << "]");
    return cpus;
}

TProgramShouldContinue& TBootstrapCommon::GetShouldContinue()
{
    if (ActorSystem) {
        return ActorSystem->GetProgramShouldContinue();
    }

    return ProgramShouldContinue;
}

void TBootstrapCommon::ParseOptions(int argc, char** argv)
{
    Y_ABORT_UNLESS(!Configs);
    Configs = InitConfigs(argc, argv);
}

void TBootstrapCommon::Init()
{
    InitCommonConfigs();
    InitLogs();

    Timer = CreateWallClockTimer();
    Scheduler = CreateScheduler();
    BackgroundThreadPool = CreateThreadPool("Background", 1);
    LongRunningTaskExecutor = CreateLongRunningTaskExecutor("LongRunning");
    BackgroundScheduler = CreateBackgroundScheduler(
        Scheduler,
        BackgroundThreadPool);

    if (Configs->Options->ProfileFile) {
        ProfileLog = CreateProfileLog(
            {
                Configs->Options->ProfileFile,
                Configs->DiagnosticsConfig->GetProfileLogTimeThreshold(),
                Configs->DiagnosticsConfig->GetProfileLogMaxFlushRecords(),
                Configs->DiagnosticsConfig->GetProfileLogMaxFrameFlushRecords()
            },
            Timer,
            BackgroundScheduler);
    } else {
        ProfileLog = CreateProfileLogStub();
    }

    STORAGE_INFO("ProfileLog initialized");

    Metrics = NMetrics::CreateMetricsService(
        NMetrics::TMetricsServiceConfig{
            .UpdateInterval = Configs->DiagnosticsConfig->GetMetricsUpdateInterval()
        },
        Timer,
        BackgroundScheduler);
    STORAGE_INFO("Metrics initialized");

    if (Configs->Options->Service == EServiceKind::Kikimr) {
        InitActorSystem();
    }

    FileIOService = CreateAIOService();

    InitDiagnostics();
    InitComponents();

    STORAGE_INFO("Init completed");
}

void TBootstrapCommon::InitCommonConfigs()
{
    Configs->InitKikimrConfig();
    Configs->InitStorageConfig();
    Configs->InitDiagnosticsConfig();
    Configs->InitFeaturesConfig();
    Configs->InitRdmaConfig();
    Configs->InitAppConfig();
}

void TBootstrapCommon::InitDiagnostics()
{
    if (!ActorSystem) {
        TLogSettings logSettings;
        logSettings.BackendFileName = Configs->GetLogBackendFileName();

        if (Configs->Options->VerboseLevel) {
            auto level = GetLogLevel(Configs->Options->VerboseLevel);
            Y_ENSURE(level, "unknown log level: " << Configs->Options->VerboseLevel.Quote());

            logSettings.FiltrationLevel = *level;
        }

        Logging = CreateLoggingService("console", logSettings);

        if (Configs->Options->MonitoringPort) {
            Monitoring = CreateMonitoringService(
                Configs->Options->MonitoringPort,
                Configs->Options->MonitoringAddress,
                Configs->Options->MonitoringThreads);
        } else {
            Monitoring = CreateMonitoringServiceStub();
        }

        Metrics->SetupCounters(Monitoring->GetCounters());
    }

    if (Configs->Options->RestartsCountFile) {
        PublishRestartsCount(
            Configs->Options->RestartsCountFile,
            Monitoring->GetCounters());
    }

    ProfileLog->RegisterCounters(*Monitoring->GetCounters());

    FilestoreCounters = FILESTORE_COUNTERS_ROOT(Monitoring->GetCounters());

    FsCountersProvider = CreateFsCountersProvider(
        MetricsComponent,
        FilestoreCounters);

    StatsRegistry = CreateRequestStatsRegistry(
        MetricsComponent,
        Configs->DiagnosticsConfig,
        FilestoreCounters,
        Timer,
        UserCounters,
        FsCountersProvider);

    STORAGE_INFO("Stats initialized");
}

void TBootstrapCommon::InitActorSystem()
{
    Y_ABORT_UNLESS(Configs->KikimrConfig);
    Y_ABORT_UNLESS(Configs->StorageConfig);

    // Kikimr monitoring starts with the actor system, after node registration
    // and any configuration fetch. If either operation stalls, the metrics
    // endpoint would remain unavailable and scrapes could fail.
    //
    // We start a temporary HTTP listener before registration. It serves the
    // shared counter tree at /counters so scrapers can read startup counters
    // while bootstrap waits for the node broker.
    //
    // When the actor system starts, we signal the temporary listener to close
    // its listening sockets without waiting for active scrapes to finish.
    // Kikimr takes over the same port and reuses the counter tree so metric
    // values survive the handover.
    auto startupCounters = MakeIntrusive<TDynamicCounters>();
    StartupInProgress = FILESTORE_COUNTERS_ROOT(startupCounters)
                            ->GetSubgroup("component", "bootstrap")
                            ->GetCounter("StartupInProgress", false);
    *StartupInProgress = 1;
    StartStartupMonitoring(startupCounters);

    auto logging = std::make_shared<TLoggingProxy>();
    auto monitoring = std::make_shared<TMonitoringProxy>();
    Logging = logging;
    Monitoring = monitoring;

    InitActorSystemPrerequisites();

    NCloud::NStorage::TRegisterDynamicNodeOptions registerOpts;
    registerOpts.Domain = Configs->Options->Domain;
    registerOpts.SchemeShardDir = Configs->StorageConfig->GetSchemeShardDir();
    registerOpts.NodeBrokerAddress = Configs->Options->NodeBrokerAddress;
    registerOpts.NodeBrokerPort = Configs->Options->NodeBrokerPort;
    registerOpts.NodeBrokerSecurePort = Configs->Options->NodeBrokerSecurePort;
    registerOpts.InterconnectPort = Configs->Options->InterconnectPort;
    registerOpts.LoadCmsConfigs = Configs->Options->LoadCmsConfigs;
    registerOpts.UseNodeBrokerSsl = Configs->Options->UseNodeBrokerSsl
        || Configs->StorageConfig->GetNodeRegistrationUseSsl();
    registerOpts.Settings = Configs->GetNodeRegistrationSettings();

    auto registrant =
        CreateNodeRegistrant(Configs->KikimrConfig, registerOpts, Log);

    auto [nodeId, scopeId, cmsConfig] = RegisterDynamicNode(
        Configs->KikimrConfig,
        registerOpts,
        std::move(registrant),
        Log);

    if (cmsConfig) {
        Configs->ApplyCMSConfigs(std::move(cmsConfig->AppConfig));
    }

    //
    // Exclude the fastshard CPUs after the CMS configs are applied and before
    // the actor system is created
    //

    if (IsFastShardRuntimeEnabled()) {
        const auto& cpus = GetFastShardCpus();
        const ui32 minCpusLeft =
            Configs->StorageConfig->GetFastShardMinActorSystemCpuCount();

        const auto error = Configs->ExcludeCpusFromActorSystem(
            cpus,
            GetCurrentThreadCpus(),
            minCpusLeft);

        if (HasError(error)) {
            //
            // Keep the fastshard runtime pinned anyway
            //

            STORAGE_WARN(
                "Cannot exclude FastShard runtime CPUs ["
                << JoinSeq(",", cpus) << "] from the actor system: "
                << FormatError(error)
                << ". Actor system threads can run on these CPUs");
        }
    }

    TraceSerializer = CreateTraceSerializer(
        logging,
        "NFS_TRACE",
        NLwTraceMonPage::TraceManager(false));

    STORAGE_INFO("TraceSerializer initialized");

    auto cpuWaitFilename = Configs->DiagnosticsConfig->GetCpuWaitFilename();
    StatsFetcher = NCloud::NStorage::BuildStatsFetcher(
        Configs->DiagnosticsConfig->GetStatsFetcherType(),
        cpuWaitFilename.empty()
            ? NCloud::NStorage::BuildCpuWaitStatsFilename(
                  Configs->DiagnosticsConfig->GetCpuWaitServiceName())
            : std::move(cpuWaitFilename),
        Log,
        LongRunningTaskExecutor);

    STORAGE_INFO("StatsFetcher initialized");

    NStorage::TActorSystemArgs args;
    args.NodeId = nodeId;
    args.ScopeId = scopeId;
    args.AppConfig = Configs->KikimrConfig;
    // Reuse counters created by startup monitoring
    args.StartupCounters = std::move(startupCounters);
    args.StorageConfig = Configs->StorageConfig;
    args.StorageConfig->SetFeaturesConfig(*Configs->FeaturesConfig);
    args.ProfileLog = ProfileLog;
    args.TraceSerializer = TraceSerializer;
    args.DiagnosticsConfig = Configs->DiagnosticsConfig;
    args.Metrics = Metrics;
    args.UserCounters = UserCounters;
    args.StatsFetcher = StatsFetcher;
    args.ModuleFactories = ModuleFactories;
    args.FastShardServer = FastShardServer;
    args.RdmaTabletRegistry = RdmaTabletRegistry;
    args.RdmaClient = RdmaClient;
    args.FileSystemEventHandler = MultiFileSystemEventHandler;
    args.FastShardFactory = NFastShard::CreateFileSystemShardFactory(
        Configs->StorageConfig->GetFastShardRuntimeEnabled());

    if (!Configs->StorageConfig->GetFastShardRuntimeEnabled()) {
        STORAGE_WARN("FastShard runtime is not enabled, persistent fastshards "
            "will be replaced with stubs");
    }

    ActorSystem = NStorage::CreateActorSystem(args);
    STORAGE_INFO("ActorSystem initialized");

    logging->Init(ActorSystem);
    monitoring->Init(ActorSystem);
}

// A temporary monitoring serving only /counters before Kikimr monitoring starts
void TBootstrapCommon::StartStartupMonitoring(
    const NMonitoring::TDynamicCountersPtr& counters)
{
    const auto& config = Configs->KikimrConfig->GetMonitoringConfig();

    // Metrics are currently scraped over plain HTTP, so the temporary listener
    // only supports HTTP. Skip it when monitoring is disabled or configured
    // for HTTPS so the port never serves plaintext in place of TLS.
    if (!config.GetMonitoringPort() || config.GetMonitoringCertificate() ||
        config.GetMonitoringCertificateFile())
    {
        return;
    }

    try {
        auto options = TMonService2::HttpServerOptions(
            config.GetMonitoringPort(),
            config.GetMonitoringAddress(),
            config.GetMonitoringThreads());

        // At handover, Shutdown() signals the listener to stop accepting new
        // connections and returns without waiting for active scrapes. Later,
        // Stop() waits for those scrapes to finish. Disable keep-alive so
        // connections close after each scrape, and time out stalled reads or
        // writes after two seconds. A scrape that keeps making progress can
        // still run longer and delay Stop().
        options.EnableKeepAlive(false).SetClientTimeout(TDuration::Seconds(2));

        // Serve the shared tree without auth, like Kikimr's legacy /counters.
        // Actor-page auth, CORS, and rate limiting begin at handover.
        auto page = MakeIntrusive<TDynamicCountersPage>(
            "counters",
            "Counters",
            counters);
        page->SetUnknownGroupPolicy(EUnknownGroupPolicy::Ignore);

        auto monitor =
            std::make_unique<TStartupMonitoring>(options, "Startup monitoring");
        monitor->Register(std::move(page));
        monitor->StartOrThrow();
        StartupMonitoring = std::move(monitor);
    } catch (...) {
        STORAGE_WARN(
            "Cannot start initialization monitoring: "
            << CurrentExceptionMessage());
    }
}

void TBootstrapCommon::StopStartupMonitoring()
{
    if (StartupMonitoring) {
        StartupMonitoring.reset();
        STORAGE_INFO("Stopped StartupMonitoring");
    }
}

void TBootstrapCommon::InitLogs()
{
    TLogSettings logSettings;
    logSettings.BackendFileName = Configs->GetLogBackendFileName();

    BootstrapLogging = CreateLoggingService("console", logSettings);
    BootstrapLogging->Start();

    Log = BootstrapLogging->CreateLog(LogComponent);
    SetCriticalEventsLog(Log);
}

void TBootstrapCommon::RegisterServer(IServerPtr server)
{
    StatsRegistry->GetRequestStats()->RegisterIncompleteRequestProvider(std::move(server));
    RequestStatsUpdater = CreateStatsUpdater(
        Timer,
        BackgroundScheduler,
        StatsRegistry);

    STORAGE_INFO("Server registered");
}

void TBootstrapCommon::InitLWTrace(
    const TVector<TProbe**>& probes,
    const TVector<std::tuple<TString, TString>>& probesToTrace)
{
    auto& probesRegistry = NLwTraceMonPage::ProbeRegistry();
    for (auto probe: probes) {
        probesRegistry.AddProbesList(probe);
    }

    auto& lwManager = NLwTraceMonPage::TraceManager(false);
    auto traceLog = CreateUnifiedAgentLoggingService(
        Logging,
        Configs->DiagnosticsConfig->GetTracesUnifiedAgentEndpoint(),
        Configs->DiagnosticsConfig->GetTracesSyslogIdentifier()
    );

    TVector<ITraceReaderPtr> traceReaders;
    if (auto samplingRate = Configs->DiagnosticsConfig->GetSamplingRate()) {
        NLWTrace::TQuery query = ProbabilisticQuery(
            probesToTrace,
            samplingRate,
            Configs->DiagnosticsConfig->GetLWTraceShuttleCount());
        lwManager.New(TraceLoggerId, query);
        traceReaders.push_back(SetupTraceReaderWithLog(
            TraceLoggerId,
            traceLog,
            "NFS_TRACE",
            "AllRequests"));
    }

    auto slowRequestSamplingRate =
        Configs->DiagnosticsConfig->GetSlowRequestSamplingRate();
    if (slowRequestSamplingRate && !probesToTrace.empty()) {
        NLWTrace::TQuery query = ProbabilisticQuery(
            probesToTrace,
            slowRequestSamplingRate,
            Configs->DiagnosticsConfig->GetLWTraceShuttleCount());

        lwManager.New(SlowRequestsFilterId, query);
        traceReaders.push_back(SetupTraceReaderForSlowRequests(
            SlowRequestsFilterId,
            traceLog,
            "NFS_TRACE",
            Configs->DiagnosticsConfig->GetRequestThresholds(),
            "SlowRequests"));
    }

    if (traceReaders.size()) {
        TTraceProcessorConfig traceProcessorConfig;
        traceProcessorConfig.ComponentName = "NFS_TRACE";
        traceProcessorConfig.DumpTracksInterval =
            Configs->DiagnosticsConfig->GetDumpTracksInterval();
        TraceProcessor = CreateTraceProcessorMon(
            Monitoring,
            CreateTraceProcessor(
                Timer,
                BackgroundScheduler,
                Logging,
                std::move(traceProcessorConfig),
                NLwTraceMonPage::TraceManager(false),
                std::move(traceReaders)));

        STORAGE_INFO("TraceProcessor initialized");
    } else {
        TraceProcessor = CreateTraceProcessorStub();
    }

    STORAGE_INFO("LWTrace initialized");
}

} // namespace NCloud::NFileStore::NDaemon
