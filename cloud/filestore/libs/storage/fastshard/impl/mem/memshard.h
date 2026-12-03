#pragma once

#include <cloud/filestore/libs/storage/fastshard/iface/public.h>

namespace NCloud::NProto {

////////////////////////////////////////////////////////////////////////////////

class TMemFastShardConfig;

}   // namespace NCloud::NProto

namespace NCloud::NFileStore::NStorage::NFastShard {

////////////////////////////////////////////////////////////////////////////////

IFileSystemShardPtr CreateMemFileSystemShard(
    ui32 shardNo,
    const NCloud::NProto::TMemFastShardConfig& config);

}   // namespace NCloud::NFileStore::NStorage::NFastShard
