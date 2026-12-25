#pragma once

#include "device.h"

#include <cloud/storage/core/libs/common/public.h>

namespace NCloud::NBlockStore::NBD {

////////////////////////////////////////////////////////////////////////////////

IDeviceFactoryPtr CreateNetlinkDeviceFactory(
    ILoggingServicePtr logging,
    TDuration requestTimeout,
    TDuration connectionTimeout,
    ITaskQueuePtr executor);

}   // namespace NCloud::NBlockStore::NBD
