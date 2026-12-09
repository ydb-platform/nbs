#include "shard_impl.h"

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

NFileStore::NProto::TAllocateDataResponse
THashTableIndexShardImpl::AllocateData(
    NFileStore::NProto::TAllocateDataRequest request)
{
    Y_UNUSED(request);
    return {};
}

}   // namespace NCloud::NFastShard
