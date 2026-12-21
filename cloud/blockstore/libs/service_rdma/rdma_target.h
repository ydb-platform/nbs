#pragma once

#include <cloud/blockstore/config/rdma.pb.h>
#include <cloud/blockstore/libs/service/public.h>
#include <cloud/storage/core/libs/common/public.h>
#include <cloud/storage/core/libs/coroutine/public.h>
#include <cloud/storage/core/libs/diagnostics/public.h>
#include <cloud/storage/core/libs/rdma/iface/public.h>

#include <util/system/hostname.h>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

struct TBlockstoreServerRdmaTargetConfig
{
    TString Host = "localhost";
    ui32 Port = 10088;
    // An explicit zero runs request handlers on the RDMA completion thread.
    ui32 WorkerThreads = 1;

    explicit TBlockstoreServerRdmaTargetConfig(
        const NProto::TRdmaTarget& target)
    {
        const auto& endpoint = target.GetEndpoint();

        if (const auto& host = endpoint.GetHost()) {
            Host = host;
        }

        if (auto port = endpoint.GetPort()) {
            Port = port;
        }

        if (target.HasWorkerThreads()) {
            WorkerThreads = target.GetWorkerThreads();
        }
    }
};

using TBlockstoreServerRdmaTargetConfigPtr =
    std::shared_ptr<TBlockstoreServerRdmaTargetConfig>;

IStartablePtr CreateBlockstoreServerRdmaTarget(
    TBlockstoreServerRdmaTargetConfigPtr rdmaTargetConfig,
    ILoggingServicePtr logging,
    ITraceSerializerPtr traceSerializer,
    NCloud::NStorage::NRdma::IServerPtr server,
    IBlockStorePtr service);

}   // namespace NCloud::NBlockStore::NStorage
