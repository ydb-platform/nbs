#pragma once

#include "command.h"

namespace NCloud::NFastShard::NClient {

////////////////////////////////////////////////////////////////////////////////

TCommandPtr NewAcquireDeviceCommand(IStorageNodePtr client);

}   // namespace NCloud::NFastShard::NClient
