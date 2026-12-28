#pragma once

#include "command.h"

namespace NCloud::NFastShard::NClient {

////////////////////////////////////////////////////////////////////////////////

TCommandPtr NewDescribeDeviceCommand(IStorageNodePtr client);

}   // namespace NCloud::NFastShard::NClient
