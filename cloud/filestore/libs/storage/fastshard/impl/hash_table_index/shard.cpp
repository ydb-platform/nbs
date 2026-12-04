#include "shard.h"

#include "shard_impl.h"

#include <cloud/filestore/libs/storage/fastshard/impl/fiber_bridge/fiber_shard.h>

#include <cloud/fastshard/public/api/protos/shard.pb.h>

namespace NCloud::NFileStore::NStorage::NFastShard {

////////////////////////////////////////////////////////////////////////////////

class THashTableIndexFileSystemShard
    : public TFiberShard<THashTableIndexShardImpl>
{
public:
    THashTableIndexFileSystemShard(
        TString fileSystemId,
        ui32 shardNo,
        ui64 generation,
        IStorageGroupPtr storageGroup,
        NCloud::NProto::NFastShard::TPersistentFastShardConfig config)
        : TFiberShard<THashTableIndexShardImpl>(
              std::make_shared<THashTableIndexShardImpl>(
                  std::move(fileSystemId),
                  shardNo,
                  generation,
                  std::move(storageGroup),
                  std::move(config)))
    {}
};

////////////////////////////////////////////////////////////////////////////////

IFileSystemShardPtr CreateHashTableIndexFileSystemShard(
    TString fileSystemId,
    ui32 shardNo,
    ui64 generation,
    IStorageGroupPtr storageGroup,
    const NCloud::NProto::NFastShard::TPersistentFastShardConfig& config)
{
    return std::make_shared<THashTableIndexFileSystemShard>(
        std::move(fileSystemId),
        shardNo,
        generation,
        std::move(storageGroup),
        config);
}

}   // namespace NCloud::NFileStore::NStorage::NFastShard
