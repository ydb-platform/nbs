#include "shard_impl.h"

namespace NCloud::NFileStore::NStorage::NFastShard {

////////////////////////////////////////////////////////////////////////////////

//
// Ok to keep locks API unsupported in prototype.
//

NProto::TAcquireLockResponse THashTableIndexShardImpl::AcquireLock(
    NProto::TAcquireLockRequest request)
{
    return NotImplemented<NProto::TAcquireLockResponse>(std::move(request));
}

NProto::TReleaseLockResponse THashTableIndexShardImpl::ReleaseLock(
    NProto::TReleaseLockRequest request)
{
    return NotImplemented<NProto::TReleaseLockResponse>(std::move(request));
}

NProto::TTestLockResponse
THashTableIndexShardImpl::TestLock(NProto::TTestLockRequest request)
{
    return NotImplemented<NProto::TTestLockResponse>(std::move(request));
}

}   // namespace NCloud::NFileStore::NStorage::NFastShard
