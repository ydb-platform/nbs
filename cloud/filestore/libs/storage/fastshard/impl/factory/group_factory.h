#pragma once

#include <cloud/fastshard/libs/storage_group/storage_group.h>
#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <cloud/storage/core/libs/common/error.h>

namespace NCloud::NFileStore::NStorage::NFastShard {

////////////////////////////////////////////////////////////////////////////////

/**
 * An unrecognised type falls back to FAST_SHARD_STORAGE_NONREPL.
 */
TResultOrError<NCloud::NFastShard::IStorageGroupPtr> CreateStorageGroup(
    const TString& fileSystemId,
    const NCloud::NProto::NFastShard::TPersistentFastShardConfig& config);

}   // namespace NCloud::NFileStore::NStorage::NFastShard
