#include "shard_impl.h"

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

//
// Ok to keep xattr API unsupported in prototype.
//

NFileStore::NProto::TRemoveNodeXAttrResponse
THashTableIndexShardImpl::RemoveNodeXAttr(
    NFileStore::NProto::TRemoveNodeXAttrRequest request)
{
    return NotImplemented<NFileStore::NProto::TRemoveNodeXAttrResponse>(
        request);
}

NFileStore::NProto::TGetNodeXAttrResponse
THashTableIndexShardImpl::GetNodeXAttr(
    NFileStore::NProto::TGetNodeXAttrRequest request)
{
    return NotImplemented<NFileStore::NProto::TGetNodeXAttrResponse>(request);
}

NFileStore::NProto::TSetNodeXAttrResponse
THashTableIndexShardImpl::SetNodeXAttr(
    NFileStore::NProto::TSetNodeXAttrRequest request)
{
    return NotImplemented<NFileStore::NProto::TSetNodeXAttrResponse>(request);
}

NFileStore::NProto::TListNodeXAttrResponse
THashTableIndexShardImpl::ListNodeXAttr(
    NFileStore::NProto::TListNodeXAttrRequest request)
{
    return NotImplemented<NFileStore::NProto::TListNodeXAttrResponse>(request);
}

}   // namespace NCloud::NFastShard
