#include "shard_impl.h"

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

NFileStore::NProto::TCreateSessionInternalResponse
THashTableIndexShardImpl::CreateSessionInternal(
    NFileStore::NProto::TCreateSessionInternalRequest request)
{
    // TODO(#6958): implement
    Y_UNUSED(request);
    return {};
}

NFileStore::NProto::TResetSessionResponse
THashTableIndexShardImpl::ResetSession(
    NFileStore::NProto::TResetSessionRequest request)
{
    // TODO(#6958): implement
    Y_UNUSED(request);
    return {};
}

NFileStore::NProto::TDestroySessionInternalResponse
THashTableIndexShardImpl::DestroySessionInternal(
    NFileStore::NProto::TDestroySessionInternalRequest request)
{
    // TODO(#6958): implement
    Y_UNUSED(request);
    return {};
}

}   // namespace NCloud::NFastShard
