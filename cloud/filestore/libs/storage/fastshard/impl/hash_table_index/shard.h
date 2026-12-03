#pragma once

#include <cloud/filestore/libs/storage/fastshard/iface/public.h>

#include <cloud/fastshard/libs/storage_group/storage_group.h>

namespace NCloud::NProto {

////////////////////////////////////////////////////////////////////////////////

class TPersistentFastShardConfig;
class TStorageGroup;

}   // namespace NCloud::NProto

namespace NCloud::NFileStore::NStorage::NFastShard {

////////////////////////////////////////////////////////////////////////////////

IFileSystemShardPtr CreateHashTableIndexFileSystemShard(
    TString fileSystemId,
    ui32 shardNo,
    ui64 generation,
    NCloud::NFastShard::IStorageGroupPtr storageGroup,
    const NCloud::NProto::TPersistentFastShardConfig& config);

}   // namespace NCloud::NFileStore::NStorage::NFastShard
