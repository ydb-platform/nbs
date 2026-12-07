#include "shard_impl.h"

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

//
// Ok to keep locks API unsupported in prototype.
//

NFileStore::NProto::TAcquireLockResponse THashTableIndexShardImpl::AcquireLock(
    NFileStore::NProto::TAcquireLockRequest request)
{
    return NotImplemented<NFileStore::NProto::TAcquireLockResponse>(
        std::move(request));
}

NFileStore::NProto::TReleaseLockResponse THashTableIndexShardImpl::ReleaseLock(
    NFileStore::NProto::TReleaseLockRequest request)
{
    return NotImplemented<NFileStore::NProto::TReleaseLockResponse>(
        std::move(request));
}

NFileStore::NProto::TTestLockResponse
THashTableIndexShardImpl::TestLock(NFileStore::NProto::TTestLockRequest request)
{
    return NotImplemented<NFileStore::NProto::TTestLockResponse>(
        std::move(request));
}

}   // namespace NCloud::NFastShard
