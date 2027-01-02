#include "component_registry.h"

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

TStringBuf GetComponentName(EComponentId componentId)
{
    switch (componentId) {
        case EComponentId::Invalid: return "Invalid";
        case EComponentId::SuperBlock: return "SuperBlock";
        case EComponentId::NodeTable: return "NodeTable";
        case EComponentId::NameTable: return "NameTable";
        case EComponentId::HandleTable: return "HandleTable";
        case EComponentId::LockTable: return "LockTable";
        case EComponentId::SessionTable: return "SessionTable";
        case EComponentId::DupCacheTable: return "DupCacheTable";
        case EComponentId::PageIndex: return "PageIndex";
        case EComponentId::PageAllocator: return "PageAllocator";
    }

    return "Unknown";
}

}   // namespace NCloud::NFastShard
