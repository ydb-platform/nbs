#include "shard.h"

#include <cloud/fastshard/public/api/protos/shard.pb.h>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

IFileSystemShardPtr CreateHashTableIndexFileSystemShard(
    TString fileSystemId,
    ui32 shardNo,
    ui64 generation,
    NCloud::NFastShard::IStorageGroupPtr storageGroup,
    const NCloud::NProto::NFastShard::TPersistentFastShardConfig& config)
{
    Y_UNUSED(fileSystemId, shardNo, generation, storageGroup, config);

    return nullptr;
}

}   // namespace NCloud::NFastShard
