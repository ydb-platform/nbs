#include "shard_impl.h"

namespace NCloud::NFileStore::NStorage::NFastShard {

////////////////////////////////////////////////////////////////////////////////

NProto::TCreateSessionInternalResponse
THashTableIndexShardImpl::CreateSessionInternal(
    NProto::TCreateSessionInternalRequest request)
{
    // TODO(#6958): implement
    Y_UNUSED(request);
    return {};
}

NProto::TResetSessionResponse THashTableIndexShardImpl::ResetSession(
    NProto::TResetSessionRequest request)
{
    // TODO(#6958): implement
    Y_UNUSED(request);
    return {};
}

NProto::TDestroySessionInternalResponse
THashTableIndexShardImpl::DestroySessionInternal(
    NProto::TDestroySessionInternalRequest request)
{
    // TODO(#6958): implement
    Y_UNUSED(request);
    return {};
}

}   // namespace NCloud::NFileStore::NStorage::NFastShard
