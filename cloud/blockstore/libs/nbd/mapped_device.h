#pragma once

#include "device.h"

#include <cloud/storage/core/libs/coroutine/public.h>
#include <cloud/storage/core/libs/device_mapper/device_mapper_linux.h>

#include <library/cpp/logger/log.h>

namespace NCloud::NBlockStore::NBD {

////////////////////////////////////////////////////////////////////////////////

constexpr TStringBuf DEVICE_MAPPER_PREFIX = "/dev/dm-nbd";

// Create selects device type based on the path. Paths starting with
// `mappedDevicePrefix` create mapped devices, their backing devices use
// `nbdDevicePrefix` with the same suffix. Other paths create raw NBD devices.
//
// CreateFree maps new devices only when `mapNewDevices` is true.
//
// Temporary (blue-green) servers leave the mappings alone to avoid
// cross-process synchronization. Their mapped devices only start/stop the
// backing NBD device. Starting new ones, resizing and deleting fail with
// E_REJECTED.
//
// Device mapper operations on devices from this factory are serialized.
IDeviceFactoryPtr CreateMappedDeviceFactory(
    TLog log,
    TExecutorPtr executor,
    NDeviceMapper::IDeviceMapperPtr mapper,
    IDeviceFactoryPtr nbdFactory,
    TString nbdDevicePrefix,
    TString mappedDevicePrefix,
    bool mapNewDevices,
    bool temporaryServer);

}   // namespace NCloud::NBlockStore::NBD
