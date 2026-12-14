#include "helpers.h"

namespace NCloud::NFileStore {

////////////////////////////////////////////////////////////////////////////////

TString NodeTypeToString(NProto::ENodeType nodeType)
{
    switch (nodeType) {
        case NProto::E_INVALID_NODE:
            return "invalid";
        case NProto::E_REGULAR_NODE:
            return "f";
        case NProto::E_DIRECTORY_NODE:
            return "d";
        case NProto::E_LINK_NODE:
            return "l";
        case NProto::E_SOCK_NODE:
            return "s";
        case NProto::E_SYMLINK_NODE:
            return "L";
        case NProto::E_FIFO_NODE:
            return "p";
        case NProto::E_CHARDEV_NODE:
            return "c";
        case NProto::E_BLOCKDEV_NODE:
            return "b";
        case NProto::ENodeType_INT_MIN_SENTINEL_DO_NOT_USE_:
        case NProto::ENodeType_INT_MAX_SENTINEL_DO_NOT_USE_:
            break;
    }
    return "unknown";
}

}   // namespace NCloud::NFileStore

////////////////////////////////////////////////////////////////////////////////
