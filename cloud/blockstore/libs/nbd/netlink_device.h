#pragma once

#include "device.h"

#include <cloud/storage/core/libs/common/public.h>

namespace NCloud::NBlockStore::NBD {

////////////////////////////////////////////////////////////////////////////////

// Start preserves existing device's geometry, fresh one obtains it's size from
// the export
IDeviceFactoryPtr CreateNetlinkDeviceFactory(
    ILoggingServicePtr logging,
    TDuration requestTimeout,
    TDuration connectionTimeout,
    ITaskQueuePtr executor);

}   // namespace NCloud::NBlockStore::NBD
