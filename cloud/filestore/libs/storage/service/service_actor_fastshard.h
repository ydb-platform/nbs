#pragma once

#include "public.h"

#include <cloud/filestore/libs/storage/core/public.h>
#include <cloud/filestore/libs/storage/disk_registry_proxy/api/service.h>
#include <cloud/filestore/private/api/protos/tablet.pb.h>
#include <cloud/filestore/public/api/protos/fs.pb.h>

#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <cloud/storage/core/libs/actors/public.h>
#include <cloud/storage/core/libs/common/error.h>

#include <contrib/ydb/library/actors/core/actor.h>

#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <memory>

namespace NKikimrFileStore {
    class TConfig;
}   // namespace NKikimrFileStore

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

// Capacity of one fast shard for file data.
ui64 GetFastShardCapacity(const TStorageConfig& config);

NProto::TError ValidateFastShardConfig(
    const TStorageConfig& config,
    ui32 blockSize);

// The number of fast shards that hold the given blocks.
TResultOrError<ui32> CalculateFastShardCount(
    const TStorageConfig& config,
    ui64 blocksCount,
    ui32 blockSize);

// Derived ordinary shard count, zero if automatic shard creation is off.
ui32 CalculateOrdinaryShardCount(
    const TStorageConfig& config,
    ui64 blocksCount,
    ui32 blockSize,
    ui32 fastShardCount);

auto MakeAllocateDevicesRequest(
    const TStorageConfig& config,
    const TString& shardId,
    ui64 tabletId,
    const TString& cloudId,
    const TString& folderId,
    NCloud::NProto::NFastShard::EFastShardStorageKind storageKind)
    -> std::unique_ptr<TEvDiskRegistryProxy::TEvAllocateDevicesRequest>;

TResultOrError<NCloud::NProto::NFastShard::TFastShardConfig> MakeFastShardConfig(
    const TStorageConfig& config,
    const TString& shardId,
    const TEvDiskRegistryProxy::TDeviceLayout& layout,
    NCloud::NProto::NFastShard::EFastShardStorageKind storageKind,
    ui32 blockSize);

// Destroys the fast shards and then deallocates their devices. A shard without
// devices is skipped, so a retry completes a failed attempt.
NActors::IActorPtr CreateDeallocateFastShardsActor(
    NActors::TActorId owner,
    TString logTag,
    NProtoPrivate::TShardTopology topology);

}   // namespace NCloud::NFileStore::NStorage
