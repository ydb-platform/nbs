#include "shard_impl.h"

namespace NCloud::NFileStore::NStorage::NFastShard {

////////////////////////////////////////////////////////////////////////////////

//
// Access/Allocate API is deliberately no-op in prototype.
//

NProto::TAccessNodeResponse
THashTableIndexShardImpl::AccessNode(NProto::TAccessNodeRequest request)
{
    Y_UNUSED(request);
    return {};
}

}   // namespace NCloud::NFileStore::NStorage::NFastShard
