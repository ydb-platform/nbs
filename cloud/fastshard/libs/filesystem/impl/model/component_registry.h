#pragma once

#include <util/system/types.h>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

//
// The ids of the shard components. A component stores its id in its format
// page, see TFormatPage. The values are persisted: never change or reuse
// them.
//

enum class EComponentId: ui32
{
    Invalid = 0,
    SuperBlock = 1,
    NodeTable = 2,
    NameTable = 3,
    HandleTable = 4,
    LockTable = 5,
    SessionTable = 6,
    DupCacheTable = 7,
    PageIndex = 8,
    PageAllocator = 9,
};

}   // namespace NCloud::NFastShard
