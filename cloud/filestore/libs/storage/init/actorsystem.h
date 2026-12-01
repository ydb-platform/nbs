#pragma once

#include "public.h"

#include <cloud/filestore/libs/diagnostics/metrics/public.h>
#include <cloud/filestore/libs/diagnostics/public.h>
#include <cloud/filestore/libs/diagnostics/user_counter.h>
#include <cloud/filestore/libs/service/public.h>
#include <cloud/filestore/libs/storage/api/rdma.h>
#include <cloud/filestore/libs/storage/core/public.h>
#include <cloud/filestore/libs/storage/fastshard/iface/public.h>
#include <cloud/filestore/libs/storage/fastshard/server/server.h>

#include <cloud/storage/core/libs/common/public.h>
#include <cloud/storage/core/libs/diagnostics/public.h>
#include <cloud/storage/core/libs/kikimr/public.h>
#include <cloud/storage/core/libs/rdma/iface/public.h>

#include <contrib/ydb/library/actors/core/defs.h>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

struct TActorSystemArgs
{
    std::shared_ptr<NKikimr::TModuleFactories> ModuleFactories;

    ui32 NodeId = 0;
    NActors::TScopeId ScopeId;
    NKikimrConfig::TAppConfigPtr AppConfig;

    // Bootstrap creates this counter tree before node registration and exposes
    // it through the startup listener. Normal monitoring reuses the tree to
    // preserve counter values across the handover.
    NMonitoring::TDynamicCountersPtr Counters;

    TStorageConfigPtr StorageConfig;
    IAsyncLoggerPtr AsyncLogger;
    IProfileLogPtr ProfileLog;
    ITraceSerializerPtr TraceSerializer;
    TDiagnosticsConfigPtr DiagnosticsConfig;
    NMetrics::IMetricsServicePtr Metrics;

    std::shared_ptr<NUserCounter::IUserCounterSupplier> UserCounters;

    NCloud::NStorage::IStatsFetcherPtr StatsFetcher;

    NFastShard::IServerPtr FastShardServer;
    NFastShard::IFileSystemShardFactoryPtr FastShardFactory;

    IRdmaTabletRegistryPtr RdmaTabletRegistry;
    NCloud::NStorage::NRdma::IClientPtr RdmaClient;

    // Receives FileSystemEvents delivered to IndexTabletProxy.
    IFileSystemEventHandlerPtr FileSystemEventHandler;
};

////////////////////////////////////////////////////////////////////////////////

IActorSystemPtr CreateActorSystem(const TActorSystemArgs& args);

}   // namespace NCloud::NFileStore::NStorage
