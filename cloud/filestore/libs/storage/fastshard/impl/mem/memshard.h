#pragma once

#include <cloud/filestore/libs/storage/fastshard/iface/public.h>

namespace NCloud::NProto::NFastShard {

////////////////////////////////////////////////////////////////////////////////

class TMemFastShardConfig;

}   // namespace NCloud::NProto::NFastShard

namespace NCloud::NFileStore::NStorage::NFastShard {

////////////////////////////////////////////////////////////////////////////////

IFileSystemShardPtr CreateMemFileSystemShard(
    ui32 shardNo,
    const NCloud::NProto::NFastShard::TMemFastShardConfig& config);

}   // namespace NCloud::NFileStore::NStorage::NFastShard
