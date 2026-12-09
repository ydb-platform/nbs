#include "shard_impl.h"

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

//
// Access/Allocate API is deliberately no-op in prototype.
//

NFileStore::NProto::TAccessNodeResponse
THashTableIndexShardImpl::AccessNode(
    NFileStore::NProto::TAccessNodeRequest request)
{
    Y_UNUSED(request);
    return {};
}

}   // namespace NCloud::NFastShard
