#pragma once

#include "command.h"

namespace NCloud::NFastShard::NClient {

////////////////////////////////////////////////////////////////////////////////

TCommandPtr NewReleaseDeviceCommand(IStorageNodePtr client);

}   // namespace NCloud::NFastShard::NClient
