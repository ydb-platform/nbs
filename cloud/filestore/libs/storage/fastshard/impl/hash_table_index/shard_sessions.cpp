#include "shard_impl.h"

namespace NCloud::NFileStore::NStorage::NFastShard {

////////////////////////////////////////////////////////////////////////////////

NProtoPrivate::TCreateSessionResponse THashTableIndexShardImpl::CreateSession(
    NProtoPrivate::TCreateSessionRequest request)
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

NProtoPrivate::TDestroySessionResponse THashTableIndexShardImpl::DestroySession(
    NProtoPrivate::TDestroySessionRequest request)
{
    // TODO(#6958): implement
    Y_UNUSED(request);
    return {};
}

}   // namespace NCloud::NFileStore::NStorage::NFastShard
