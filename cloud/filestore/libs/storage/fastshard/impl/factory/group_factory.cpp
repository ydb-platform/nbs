#include "group_factory.h"

#include <cloud/fastshard/libs/sn/client/client.h>
#include <cloud/fastshard/libs/storage_group/storage_group_nonrepl.h>
#include <cloud/fastshard/libs/storage_group/storage_group_quorum.h>
#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <util/string/builder.h>

#include <utility>

namespace NCloud::NFileStore::NStorage::NFastShard {

using NCloud::NFastShard::CreateFiberTimer;
using NCloud::NFastShard::CreateNonReplicatedStorageGroup;
using NCloud::NFastShard::CreateQuorumMirroredStorageGroup;
using NCloud::NFastShard::CreateStorageNodeClient;
using NCloud::NFastShard::IStorageGroupPtr;
using NCloud::NFastShard::TStorageDevice;
using NCloud::NFastShard::TStorageGroupConfig;

////////////////////////////////////////////////////////////////////////////////

TResultOrError<IStorageGroupPtr> CreateStorageGroup(
    const TString& fileSystemId,
    const NCloud::NProto::NFastShard::TPersistentFastShardConfig& config)
{
    if (config.GetStorageGroups().empty()) {
        return MakeError(E_ARGUMENT, "fast shard has no storage group");
    }

    // Using only one storage group for now.
    const auto& sg = config.GetStorageGroups(0);
    if (sg.GetDevices().empty()) {
        return MakeError(E_ARGUMENT, "storage group has no devices");
    }

    TVector<TStorageDevice> devices;
    for (const auto& d: sg.GetDevices()) {
        devices.push_back({
            .Node = CreateStorageNodeClient(d.GetHost(), d.GetPort()),
            .DeviceUUID = d.GetDeviceId(),
        });
    }

    TStorageGroupConfig groupConfig;
    groupConfig.ClientId = fileSystemId;
    if (config.GetRetryTotalTimeoutMs()) {
        groupConfig.RetryPolicy.TotalTimeout =
            TDuration::MilliSeconds(config.GetRetryTotalTimeoutMs());
    }
    if (config.GetRetryBackoffIncrementMs()) {
        groupConfig.RetryPolicy.BackoffIncrement =
            TDuration::MilliSeconds(config.GetRetryBackoffIncrementMs());
    }

    if (config.GetPageSize()) {
        groupConfig.PageSize = config.GetPageSize();
    }

    if (sg.GetType() ==
        NCloud::NProto::NFastShard::FAST_SHARD_STORAGE_QUORUM_MIRROR)
    {
        return CreateQuorumMirroredStorageGroup(
            std::move(groupConfig),
            std::move(devices),
            CreateFiberTimer());
    }

    if (sg.DevicesSize() != 1) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder()
                << "non-replicated storage group takes one device, "
                << sg.DevicesSize() << " given");
    }

    return CreateNonReplicatedStorageGroup(
        std::move(groupConfig),
        std::move(devices[0]),
        CreateFiberTimer());
}

}   // namespace NCloud::NFileStore::NStorage::NFastShard
