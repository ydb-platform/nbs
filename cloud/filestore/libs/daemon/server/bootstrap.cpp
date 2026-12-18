#include "bootstrap.h"

#include "config_initializer.h"
#include "options.h"

#include <cloud/filestore/libs/daemon/common/bootstrap.h>
#include <cloud/filestore/libs/diagnostics/critical_events.h>
#include <cloud/filestore/libs/diagnostics/profile_log.h>
#include <cloud/filestore/libs/diagnostics/request_stats.h>
#include <cloud/filestore/libs/rdma/helper/helper.h>
#include <cloud/filestore/libs/server/config.h>
#include <cloud/filestore/libs/server/probes.h>
#include <cloud/filestore/libs/server/server.h>
#include <cloud/filestore/libs/service/filestore.h>
#include <cloud/filestore/libs/service/service_actions.h>
#include <cloud/filestore/libs/service/service_auth.h>
#include <cloud/filestore/libs/service_kikimr/auth_provider_kikimr.h>
#include <cloud/filestore/libs/service_kikimr/service.h>
#include <cloud/filestore/libs/service_local/config.h>
#include <cloud/filestore/libs/service_local/service.h>
#include <cloud/filestore/libs/service_null/service.h>
#include <cloud/filestore/libs/storage/api/components.h>
#include <cloud/filestore/libs/storage/core/config.h>
#include <cloud/filestore/libs/storage/core/probes.h>
#include <cloud/filestore/libs/storage/tablet_rdma/rdma_tablet_target.h>

#include <cloud/fastshard/libs/bootstrap/core.h>
#include <cloud/fastshard/libs/filesystem/iface/fs.h>
#include <cloud/fastshard/libs/filesystem/impl/factory/shard_factory.h>

#include <cloud/storage/core/libs/common/hostname.h>
#include <cloud/storage/core/libs/common/task_queue.h>
#include <cloud/storage/core/libs/common/thread_pool.h>
#include <cloud/storage/core/libs/diagnostics/stats_updater.h>
#include <cloud/storage/core/libs/diagnostics/trace_reader.h>
#include <cloud/storage/core/libs/diagnostics/trace_serializer.h>
#include <cloud/storage/core/libs/grpc/tls_certificate_provider.h>
#include <cloud/storage/core/libs/grpc/tls_certificate_watcher.h>
#include <cloud/storage/core/libs/grpc/utils.h>
#include <cloud/storage/core/libs/kikimr/actorsystem.h>
#include <cloud/storage/core/libs/user_stats/counter/user_counter.h>

#include <contrib/ydb/core/blobstorage/lwtrace_probes/blobstorage_probes.h>
#include <contrib/ydb/core/tablet_flat/probes.h>

#include <library/cpp/lwtrace/mon/mon_lwtrace.h>

#include <util/string/builder.h>

namespace NCloud::NFileStore::NDaemon {

using namespace NActors;
using namespace NKikimr;

using namespace NCloud::NStorage;

namespace {

////////////////////////////////////////////////////////////////////////////////

const TString ServerMetricsComponent = "server";
const TString LocalServiceMetricsComponent = "local_service";

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TBootstrapServer::TBootstrapServer(std::shared_ptr<NKikimr::TModuleFactories> moduleFactories)
    : TBootstrapCommon(
        std::move(moduleFactories),
        "NFS_SERVER",
        "server",
        NUserStats::CreateUserCounterSupplierStub())
{}

TBootstrapServer::~TBootstrapServer()
{}

////////////////////////////////////////////////////////////////////////////////

void TBootstrapServer::StartComponents()
{
    if (IsFastShardRuntimeEnabled()) {
        StartFastShardRuntime();
        if (Configs->StorageConfig->GetFastShardExtendedVerificationEnabled())
        {
            // TODO(#5895): properly integrate fastshard with log settings.
            // FastShardExtendedVerificationEnabled flag is supposed to trigger
            // some internal consistency checks inside fastshard code, fastshard
            // loglevel should be configured in the same way as for the other
            // components.
            NCloud::NFastShard::EnableDebugLogging();
        }
    }
    FILESTORE_LOG_START_COMPONENT(FastShardFactory);
    FILESTORE_LOG_START_COMPONENT(FastShardServer);
    FILESTORE_LOG_START_COMPONENT(ThreadPool);
    FILESTORE_LOG_START_COMPONENT(Service);
    FILESTORE_LOG_START_COMPONENT(Server);
    FILESTORE_LOG_START_COMPONENT(RdmaTarget);
}

void TBootstrapServer::Drain()
{}

void TBootstrapServer::StopComponents()
{
    FILESTORE_LOG_STOP_COMPONENT(RdmaTarget);
    FILESTORE_LOG_STOP_COMPONENT(Server);
    FILESTORE_LOG_STOP_COMPONENT(Service);
    FILESTORE_LOG_STOP_COMPONENT(ThreadPool);
    FILESTORE_LOG_STOP_COMPONENT(FastShardServer);
    FILESTORE_LOG_STOP_COMPONENT(FastShardFactory);
    StopFastShardRuntime();
}

bool TBootstrapServer::IsFastShardRuntimeEnabled() const
{
    return FastShardServer
        || Configs->StorageConfig->GetFastShardRuntimeEnabled();
}

TConfigInitializerCommonPtr TBootstrapServer::InitConfigs(int argc, char** argv)
{
    auto options = std::make_shared<TOptionsServer>();
    options->Parse(argc, argv);

    Configs = std::make_shared<TConfigInitializerServer>(std::move(options));
    return Configs;
}

void TBootstrapServer::InitActorSystemPrerequisites()
{
    //
    // The first FQDNHostName() call blocks in DNS and throws on
    // failure - which must not happen on an actor thread or a silk
    // fiber (e.g. BuildBackendInfo calls it on the response paths).
    // Warm the cache here, with retries; failure fails the daemon.
    //

    GetFqdnHostNameWithRetries(
        [this] (const yexception& e) {
            STORAGE_WARN("FQDNHostName failed: " << e.what());
        });

    const ui32 port = Configs->StorageConfig->GetFastShardServerPort();
    if (port) {
        FastShardServer =
            NFastShard::CreateFileSystemServer(port);
    }

    FastShardFactory = NFastShard::CreateFileSystemShardFactory(
        Configs->StorageConfig->GetFastShardRuntimeEnabled());

    if (Configs->RdmaConfig.GetServerEnabled()) {
        RdmaTabletRegistry = std::make_shared<NStorage::TRdmaTabletRegistry>(
            NStorage::GetRdmaTabletEndpoint(Configs->RdmaConfig),
            NStorage::GetRdmaTabletRequestTimeout(Configs->RdmaConfig));
    }
}

void TBootstrapServer::InitComponents()
{
    SetGrpcThreadsLimit(Configs->ServerConfig->GetGrpcThreadsLimit());

    CertificateWatcher = CreateCertificateWatcher(
        Logging,
        GetComponentName(
            NStorage::TFileStoreComponents::TLS_CERTIFICATE_PROVIDER),
        Scheduler,
        LongRunningTaskExecutor,
        FilestoreCounters->GetSubgroup("component", "certificates"),
        Configs->ServerConfig->GetRefreshCertsPeriod());

    switch (Configs->Options->Service) {
        case NDaemon::EServiceKind::Kikimr:
            InitKikimrService();
            break;
        case NDaemon::EServiceKind::Local:
            InitLocalService();
            break;
        case NDaemon::EServiceKind::Null:
            InitNullService();
            break;
    }

    Service = CreateActionsService(
        std::move(Service),
        {{"updatecertificates",
          CreateUpdateCertificatesAction(
              [watcher = CertificateWatcher]
              { return watcher->UpdateCertificates(); })}});

    // Wraps the actions service, so the actions need admin rights.
    if (Configs->Options->Service == NDaemon::EServiceKind::Kikimr) {
        Service = CreateAuthService(
            std::move(Service),
            CreateKikimrAuthProvider(ActorSystem),
            Configs->ServerConfig->GetActionsNoAuth());

        STORAGE_INFO("AuthService initialized");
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

    Server = NServer::CreateServer(
        Configs->ServerConfig,
        Logging,
        StatsRegistry->GetRequestStats(),
        serverCounters,
        ProfileLog,
        Scheduler,
        Service,
        CertificateProvider);
    RegisterServer(Server);

    InitLWTrace();
}

void TBootstrapServer::InitLWTrace()
{
    TVector<NLWTrace::TProbe**> probes = {
        LWTRACE_GET_PROBES(BLOBSTORAGE_PROVIDER),
        LWTRACE_GET_PROBES(FILESTORE_SERVER_PROVIDER),
        LWTRACE_GET_PROBES(FILESTORE_STORAGE_PROVIDER),
        LWTRACE_GET_PROBES(LWTRACE_INTERNAL_PROVIDER),
        LWTRACE_GET_PROBES(TABLET_FLAT_PROVIDER),
    };

    const TVector<std::tuple<TString, TString>> probesToTrace = {
        // internal operation started by tablet
        {"BackgroundTaskStarted_Tablet", "FILESTORE_STORAGE_PROVIDER"},
        // request accepted by tablet
        {"RequestReceived_Tablet",       "FILESTORE_STORAGE_PROVIDER"},
        // request accepted by grpc server
        {"ExecuteRequest",               "FILESTORE_SERVER_PROVIDER"},
    };

    TBootstrapCommon::InitLWTrace(probes, probesToTrace);
}

void TBootstrapServer::InitKikimrService()
{
    Y_ABORT_UNLESS(ActorSystem, "Actor system MUST be initialized to create kikimr filestore");
    Service = CreateKikimrFileStore(
        ActorSystem,
        nullptr /* sideChannel */,
        0 /* permanentActorCount */);

    if (RdmaTabletRegistry) {
        InitRdmaTarget();
    }
}

void TBootstrapServer::InitRdmaTarget()
{
    try {
        RdmaTarget = NStorage::CreateRdmaTabletTarget(
            Configs->RdmaConfig,
            Logging,
            ActorSystem,
            NStorage::CreateRdmaServer(
                Logging,
                Monitoring,
                Configs->RdmaConfig.GetServer()),
            RdmaTabletRegistry);

        STORAGE_INFO("RDMA target initialized");
    } catch (...) {
        ReportTabletRdmaCritEvent(
            TStringBuilder()
            << "unable to initialize RDMA target: "
            << CurrentExceptionMessage());
    }
}

void TBootstrapServer::InitLocalService()
{
    auto serviceConfig = std::make_shared<TLocalFileStoreConfig>(
        Configs->AppConfig.GetLocalServiceConfig());

    ThreadPool = CreateThreadPool("svc", serviceConfig->GetNumThreads());
    Service = CreateLocalFileStore(
        std::move(serviceConfig),
        Timer,
        Scheduler,
        Logging,
        FilestoreCounters->GetSubgroup(
            "component",
            LocalServiceMetricsComponent),
        FileIOService,
        ThreadPool,
        nullptr   // no profile log
    );
}

void TBootstrapServer::InitNullService()
{
    Service = CreateNullFileStore();
}

}   // namespace NCloud::NFileStore::NDaemon
