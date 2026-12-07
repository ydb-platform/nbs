#include "shard_impl.h"

namespace NCloud::NFileStore::NStorage::NFastShard {

////////////////////////////////////////////////////////////////////////////////

NProto::TAllocateDataResponse THashTableIndexShardImpl::AllocateData(
    NProto::TAllocateDataRequest request)
{
    Y_UNUSED(request);
    return {};
}

}   // namespace NCloud::NFileStore::NStorage::NFastShard
