#pragma once

#include <memory>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

struct IRdmaTabletRequestHandler;
using IRdmaTabletRequestHandlerPtr = std::shared_ptr<IRdmaTabletRequestHandler>;

struct IRdmaTabletEndpointHandler;
using IRdmaTabletEndpointHandlerPtr =
    std::shared_ptr<IRdmaTabletEndpointHandler>;

}   // namespace NCloud::NFileStore::NStorage
