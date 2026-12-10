#pragma once

#include "device.h"

#include <cloud/storage/core/libs/coroutine/public.h>
#include <cloud/storage/core/libs/device_mapper/device_mapper_linux.h>

#include <library/cpp/logger/log.h>

namespace NCloud::NBlockStore::NBD {

////////////////////////////////////////////////////////////////////////////////

// Mapped devices use NBD directory. E.g. /dev/nbd1 becomes
// /dev/nbs-mapped-nbd1.
//
// Create selects device type based on its path. E.g. /dev/nbd1 starts an NBD
// device and /dev/nbs-mapped-nbd1 starts a mapped device.
//
// CreateFree maps new devices only when mapNewDevices is true.
IDeviceFactoryPtr CreateMappedDeviceFactory(
    TLog log,
    TExecutorPtr executor,
    NDeviceMapper::IDeviceMapperPtr mapper,
    IDeviceFactoryPtr nbdFactory,
    TString nbdDevicePrefix,
    bool mapNewDevices);

}   // namespace NCloud::NBlockStore::NBD
