#pragma once

#include "options.h"
#include "public.h"

#include <cloud/filestore/config/server.pb.h>
#include <cloud/filestore/libs/diagnostics/config.h>
#include <cloud/filestore/libs/diagnostics/metrics/public.h>
#include <cloud/filestore/libs/diagnostics/user_counter.h>
#include <cloud/filestore/libs/server/public.h>
#include <cloud/filestore/libs/service/public.h>
#include <cloud/filestore/libs/storage/core/public.h>
#include <cloud/filestore/libs/storage/fastshard/server/server.h>
#include <cloud/filestore/libs/storage/tablet_rdma/rdma_tablet_registry.h>

#include <cloud/storage/core/libs/common/public.h>
#include <cloud/storage/core/libs/diagnostics/public.h>
#include <cloud/storage/core/libs/grpc/public.h>
#include <cloud/storage/core/libs/kikimr/node_registration_settings.h>
#include <cloud/storage/core/libs/kikimr/public.h>
#include <cloud/storage/core/libs/rdma/iface/public.h>

#include <contrib/ydb/library/actors/util/should_continue.h>
#include <library/cpp/logger/log.h>
#include <library/cpp/lwtrace/probes.h>
#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <util/generic/maybe.h>
#include <util/generic/vector.h>

#include <memory>

namespace NCloud::NFileStore::NDaemon {

////////////////////////////////////////////////////////////////////////////////

#define FILESTORE_LOG_START_COMPONENT(c)                                       \
    if (c) {                                                                   \
        c->Start();                                                            \
        STORAGE_INFO("Started " << #c);                                        \
    }                                                                          \
// FILESTORE_LOG_START_COMPONENT

#define FILESTORE_LOG_STOP_COMPONENT(c)                                        \
    if (c) {                                                                   \
        c->Stop();                                                             \
        STORAGE_INFO("Stopped " << #c);                                        \
    }                                                                          \
// FILESTORE_LOG_STOP_COMPONENT

////////////////////////////////////////////////////////////////////////////////

using IUserCounterSupplier = NCloud::NStorage::NUserStats::IUserCounterSupplier;

class TBootstrapCommon
{
private:
    const TString MetricsComponent;
    const TString LogComponent;

    std::shared_ptr<NKikimr::TModuleFactories> ModuleFactories;

    TConfigInitializerCommonPtr Configs;
    ILoggingServicePtr BootstrapLogging;
    TProgramShouldContinue ProgramShouldContinue;
    std::shared_ptr<IUserCounterSupplier> UserCounters;
    TMaybe<TVector<ui32>> FastShardCpus;
    bool FastShardRuntimeStarted = false;

    // Serves /counters until Kikimr monitoring takes over.
    struct TStartupMonitoring;
    std::unique_ptr<TStartupMonitoring> StartupMonitoring;

    // Set to 1 during bootstrap and reset to 0 after Start() completes its work
    NMonitoring::TDynamicCounters::TCounterPtr StartupInProgress;

protected:
    TLog Log;

    ITimerPtr Timer;
    ISchedulerPtr Scheduler;
    ISchedulerPtr BackgroundScheduler;
    ILoggingServicePtr Logging;
    IMonitoringServicePtr Monitoring;
    NMonitoring::TDynamicCountersPtr FilestoreCounters;
    IFileIOServicePtr FileIOService;
    NMetrics::IMetricsServicePtr Metrics;
    IFsCountersProviderPtr FsCountersProvider;
    IRequestStatsRegistryPtr StatsRegistry;
    IStatsUpdaterPtr RequestStatsUpdater;
    ITraceSerializerPtr TraceSerializer;
    ITraceProcessorPtr TraceProcessor;
    ITaskQueuePtr BackgroundThreadPool;
    IProfileLogPtr ProfileLog;
    IActorSystemPtr ActorSystem;
    NStorage::NFastShard::IServerPtr FastShardServer;
    NStorage::TRdmaTabletRegistryPtr RdmaTabletRegistry;
    NCloud::NStorage::NRdma::IClientPtr RdmaClient;
    NCloud::NStorage::IStatsFetcherPtr StatsFetcher;
    ITaskQueuePtr LongRunningTaskExecutor;
    ICertificateWatcherPtr CertificateWatcher;
    ICertificateProviderPtr CertificateProvider;
    IMultiFileSystemEventHandlerPtr MultiFileSystemEventHandler;

public:
    TBootstrapCommon(
        std::shared_ptr<NKikimr::TModuleFactories> moduleFactories,
        TString logComponent,
        TString metricsComponent,
        std::shared_ptr<IUserCounterSupplier> userCounters);
    virtual ~TBootstrapCommon();

    void ParseOptions(int argc, char** argv);

    void Init();
    void Start();
    void Stop();

    TProgramShouldContinue& GetShouldContinue();

protected:
    virtual TConfigInitializerCommonPtr InitConfigs(int argc, char** argv) = 0;

    virtual void InitComponents() = 0;
    virtual void InitActorSystemPrerequisites() = 0;
    virtual void StartComponents() = 0;
    virtual void Drain() = 0;
    virtual void StopComponents() = 0;

    // Tells if the daemon is going to start the fastshard runtime. The answer
    // should be final after the CMS configs are applied.
    virtual bool IsFastShardRuntimeEnabled() const = 0;

    void StartFastShardRuntime();
    void StopFastShardRuntime();

    void RegisterServer(NServer::IServerPtr server);

    void InitLWTrace(
        const TVector<NLWTrace::TProbe**>& probes,
        const TVector<std::tuple<TString, TString>>& probesToTrace);

private:
    void InitCommonConfigs();
    void InitActorSystem();
    void InitDiagnostics();
    void InitLogs();

    void StartStartupMonitoring(
        const NMonitoring::TDynamicCountersPtr& counters);
    void StopStartupMonitoring();

    // CPUs taken for the fastshard runtime. Empty if the fastshard runtime
    // should use all the CPUs of the daemon.
    const TVector<ui32>& GetFastShardCpus();
    TVector<ui32> SelectFastShardCpus();
};

} // namespace NCloud::NFileStore::NDaemon
