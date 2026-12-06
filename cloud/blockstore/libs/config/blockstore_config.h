/*******************************************************************************

The read-only Blockstore configuration interface. Readers retain one
configuration for a logical operation. Source processing and configuration
factories are declared in blockstore_config_management.h.

*******************************************************************************/

#pragma once

#include <cloud/blockstore/config/grpc_client.pb.h>
#include <cloud/blockstore/config/root_kms.pb.h>
#include <cloud/blockstore/config/volume_throttling.pb.h>
#include <cloud/blockstore/libs/cells/iface/config.h>
#include <cloud/blockstore/libs/client/config.h>
#include <cloud/blockstore/libs/diagnostics/config.h>
#include <cloud/blockstore/libs/discovery/config.h>
#include <cloud/blockstore/libs/local_nvme/config.h>
#include <cloud/blockstore/libs/logbroker/iface/config.h>
#include <cloud/blockstore/libs/notify/iface/config.h>
#include <cloud/blockstore/libs/rdma/config.h>
#include <cloud/blockstore/libs/server/config.h>
#include <cloud/blockstore/libs/spdk/iface/config.h>
#include <cloud/blockstore/libs/storage/core/config.h>
#include <cloud/blockstore/libs/storage/disk_agent/model/config.h>
#include <cloud/blockstore/libs/storage/disk_registry_proxy/model/config.h>
#include <cloud/blockstore/libs/ydbstats/config.h>

#include <cloud/storage/core/libs/features/features_config.h>
#include <cloud/storage/core/libs/iam/iface/config.h>

#include <util/generic/ptr.h>

#include <memory>

namespace NCloud::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

// Configuration pointer aliases provide read-only access by default:
// ...ConfigPtr points to a const configuration. Consumers must always accept
// and retain ...ConfigPtr. Only configuration builders may retain
// ...ConfigMutablePtr to prepare and publish configurations. Define a mutable
// alias only when needed.

using TGrpcClientConfigPtr = std::shared_ptr<const NProto::TGrpcClientConfig>;
using TRootKmsConfigPtr = std::shared_ptr<const NProto::TRootKmsConfig>;
using TVolumeThrottlingConfigPtr =
    std::shared_ptr<const NProto::TVolumeThrottlingServiceConfig>;

////////////////////////////////////////////////////////////////////////////////

// An independently owned, read-only set of top-level Blockstore configuration
// sections.MakeBlockstoreConfig() creates implementations that own all
// sections, see blockstore_config_management.h.
// Getters return const owning pointers, so callers may retain the
// whole configuration or an individual section.
// Each configuration snapshot retains its own immutable
// GetStorageServiceConfig() and GetFeaturesConfig() sections published with it.
// Each new snapshot reuses the TStorageConfig created at server startup:
//  - GetStorageConfig() gives access to the current working server settings
//  - its RW getters and feature queries reflect later updates even when
//    accessed through an older snapshot or retained TStorageConfigPtr
class IBlockstoreConfig: public TAtomicRefCount<IBlockstoreConfig>
{
public:
    IBlockstoreConfig() = default;

    IBlockstoreConfig(const IBlockstoreConfig&) = delete;
    IBlockstoreConfig& operator=(const IBlockstoreConfig&) = delete;
    IBlockstoreConfig(IBlockstoreConfig&&) = delete;
    IBlockstoreConfig& operator=(IBlockstoreConfig&&) = delete;

    virtual ~IBlockstoreConfig() = default;

    [[nodiscard]] virtual const NServer::TServerAppConfigPtr&
    GetServerConfig() const = 0;

    // Return the StorageServiceConfig and FeaturesConfig sections of this exact
    // publication.
    [[nodiscard]] virtual const NStorage::TStorageServiceConfigPtr&
    GetStorageServiceConfig() const = 0;
    [[nodiscard]] virtual const NFeatures::TFeaturesConfigPtr&
    GetFeaturesConfig() const = 0;

    // Return the the current working server TStorageConfig.
    // (RW values and feature rules reflect later configuration updates).
    [[nodiscard]] virtual const NStorage::TStorageConfigPtr&
    GetStorageConfig() const = 0;

    [[nodiscard]] virtual const TDiagnosticsConfigPtr&
    GetDiagnosticsConfig() const = 0;
    [[nodiscard]] virtual const NDiscovery::TDiscoveryConfigPtr&
    GetDiscoveryServiceConfig() const = 0;
    [[nodiscard]] virtual const NClient::TClientAppConfigPtr&
    GetEndpointConfig() const = 0;
    [[nodiscard]] virtual const NStorage::TDiskAgentConfigPtr&
    GetDiskAgentConfig() const = 0;
    [[nodiscard]] virtual const NStorage::TDiskRegistryProxyConfigPtr&
    GetDiskRegistryProxyConfig() const = 0;
    [[nodiscard]] virtual const NSpdk::TSpdkEnvConfigPtr&
    GetSpdkEnvConfig() const = 0;
    [[nodiscard]] virtual const NRdma::TRdmaConfigPtr&
    GetRdmaConfig() const = 0;
    [[nodiscard]] virtual const NYdbStats::TYdbStatsConfigPtr&
    GetYdbStatsConfig() const = 0;
    [[nodiscard]] virtual const NLogbroker::TLogbrokerConfigPtr&
    GetLogbrokerConfig() const = 0;
    [[nodiscard]] virtual const NNotify::TNotifyConfigPtr&
    GetNotifyConfig() const = 0;
    [[nodiscard]] virtual const NIamClient::TIamClientConfigPtr&
    GetIamClientConfig() const = 0;
    [[nodiscard]] virtual const TGrpcClientConfigPtr&
    GetKmsClientConfig() const = 0;
    [[nodiscard]] virtual const TGrpcClientConfigPtr&
    GetComputeClientConfig() const = 0;
    [[nodiscard]] virtual const TRootKmsConfigPtr&
    GetRootKmsConfig() const = 0;
    [[nodiscard]] virtual const NCells::TCellsConfigPtr&
    GetCellsConfig() const = 0;
    [[nodiscard]] virtual const TLocalNVMeConfigPtr&
    GetLocalNVMeConfig() const = 0;
    [[nodiscard]] virtual const TVolumeThrottlingConfigPtr&
    GetVolumeThrottlingConfig() const = 0;
};

using IBlockstoreConfigPtr = TIntrusiveConstPtr<IBlockstoreConfig>;
using IBlockstoreConfigMutablePtr = TIntrusivePtr<IBlockstoreConfig>;

}   // namespace NCloud::NBlockStore
