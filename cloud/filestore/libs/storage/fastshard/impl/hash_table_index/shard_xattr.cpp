#include "shard_impl.h"

namespace NCloud::NFileStore::NStorage::NFastShard {

////////////////////////////////////////////////////////////////////////////////

//
// Ok to keep xattr API unsupported in prototype.
//

NProto::TRemoveNodeXAttrResponse THashTableIndexShardImpl::RemoveNodeXAttr(
    NProto::TRemoveNodeXAttrRequest request)
{
    return NotImplemented<NProto::TRemoveNodeXAttrResponse>(request);
}

NProto::TGetNodeXAttrResponse THashTableIndexShardImpl::GetNodeXAttr(
    NProto::TGetNodeXAttrRequest request)
{
    return NotImplemented<NProto::TGetNodeXAttrResponse>(request);
}

NProto::TSetNodeXAttrResponse THashTableIndexShardImpl::SetNodeXAttr(
    NProto::TSetNodeXAttrRequest request)
{
    return NotImplemented<NProto::TSetNodeXAttrResponse>(request);
}

NProto::TListNodeXAttrResponse THashTableIndexShardImpl::ListNodeXAttr(
    NProto::TListNodeXAttrRequest request)
{
    return NotImplemented<NProto::TListNodeXAttrResponse>(request);
}

}   // namespace NCloud::NFileStore::NStorage::NFastShard
