#pragma once

#include "public.h"

#include <cloud/filestore/libs/client/public.h>
#include <cloud/filestore/libs/daemon/common/bootstrap.h>
#include <cloud/filestore/libs/endpoint/public.h>
#include <cloud/filestore/libs/endpoint_vhost/public.h>
#include <cloud/filestore/libs/server/public.h>
#include <cloud/filestore/libs/service/public.h>
#include <cloud/filestore/libs/vfs/public.h>
#include <cloud/filestore/libs/vfs_fuse/public.h>

#include <cloud/storage/core/libs/common/public.h>
#include <cloud/storage/core/libs/diagnostics/public.h>
#include <cloud/storage/core/libs/endpoints/iface/public.h>

namespace NCloud::NFileStore::NDaemon {

////////////////////////////////////////////////////////////////////////////////

// NodeBroker lease expiration exit code
constexpr int NodeLeaseExpirationExitCode = 2;

////////////////////////////////////////////////////////////////////////////////

// Temporary helper for the transition from three per-component path fields
// to a single PersistentStateDirectoryPath.
// Compare the non-empty values across all four fields. Return their common
// value, return an empty string if all four are empty, and throw on a conflict.
TString ResolvePersistentStateDirectoryPath(
    const NVhost::TVhostServiceConfig& config);

////////////////////////////////////////////////////////////////////////////////

struct TVhostModuleFactories
{
    std::function<NVFS::IFileSystemLoopFactoryPtr(
        ILoggingServicePtr logging,
        ITimerPtr timer,
        ISchedulerPtr scheduler,
        IRequestStatsRegistryPtr requestStats,
        IModuleStatsRegistryPtr moduleStats,
        IFsCountersProviderPtr fsCountersProvider,
        IProfileLogPtr profileLog,
        NFuse::IPersistentStateManagerPtr persistentState,
        IMultiFileSystemEventHandlerPtr multiFileSystemEventHandler)>
        LoopFactory;
};

////////////////////////////////////////////////////////////////////////////////

class TBootstrapVhost final
    : public TBootstrapCommon
{
private:
    const TVhostModuleFactoriesPtr VhostModuleFactories;

    TConfigInitializerVhostPtr Configs;
    IModuleStatsRegistryPtr ModuleStatsRegistry;
    IStatsUpdaterPtr ModuleStatsUpdater;
    IStatsUpdaterPtr TcMallocStatsUpdater;
    IFileStoreEndpointsPtr FileStoreEndpoints;
    IEndpointListenerPtr EndpointListener;
    IEndpointStoragePtr EndpointStorage;
    IEndpointManagerPtr EndpointManager;
    IFileStoreServicePtr LocalService;
    ITaskQueuePtr ThreadPool;
    TString RdmaClientError;

    NServer::IServerPtr Server;
    NServer::IServerPtr LocalServiceServer;

public:
    TBootstrapVhost(
        std::shared_ptr<NKikimr::TModuleFactories> kikimrFactories,
        TVhostModuleFactoriesPtr vhostFactories);
    ~TBootstrapVhost() override;

private:
    TConfigInitializerCommonPtr InitConfigs(int argc, char** argv) override;

    void InitActorSystemPrerequisites() override;
    void InitComponents() override;
    void StartComponents() override;
    bool IsFastShardRuntimeEnabled() const override;
    void StopComponents() override;
    void Drain() override;

private:
    void InitLWTrace();
    void InitRdmaClient();
    void InitEndpoints();
    void InitNullEndpoints();
    void RestoreKeyringEndpoints();
};

}   // namespace NCloud::NFileStore::NDaemon
