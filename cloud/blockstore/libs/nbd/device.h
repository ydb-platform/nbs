#pragma once

#include "public.h"

#include <cloud/blockstore/libs/diagnostics/public.h>

#include <cloud/storage/core/libs/common/error.h>

#include <library/cpp/threading/future/future.h>

#include <util/datetime/base.h>
#include <util/generic/string.h>
#include <util/network/address.h>

namespace NCloud::NBlockStore::NBD {

////////////////////////////////////////////////////////////////////////////////

// operation failures are returned as TError values instead of exceptions or
// exceptional futures
struct IDevice
{
    virtual ~IDevice() = default;

    // S_ALREADY indicates that an existing device was reused. failure doesn't
    // imply rollback, so partial start may still have modified an existing
    // device
    virtual NThreading::TFuture<NProto::TError> Start() = 0;

    // some devices can be reconfigured, so we want to differentiate between
    // cases when user explicitly asked us to stop the device and it being
    // stopped for technical reasons like service restart
    virtual NThreading::TFuture<NProto::TError> Stop(bool deleteDevice) = 0;

    // return true if device can be safely resized during active io
    virtual bool SupportsOnlineResize() const
    {
        return false;
    }

    virtual NThreading::TFuture<NProto::TError> Resize(
        ui64 deviceSizeInBytes) = 0;

    // returns an empty string if the device was created by CreateFree and
    // hasn't been started yet
    virtual TString GetPath() const = 0;
};

////////////////////////////////////////////////////////////////////////////////

struct IDeviceFactory
{
    virtual ~IDeviceFactory() = default;

    // existing device will be resized to blockCount * blockSize, zero will keep
    // the old size
    virtual IDevicePtr Create(
        const TNetworkAddress& connectAddress,
        TString devicePath,
        ui64 blockCount,
        ui32 blockSize) = 0;

    // selects an unused device matching devicePrefix. after Start succeeds,
    // GetPath returns a stable path that can be persisted and passed to Create
    // during endpoint restoration
    virtual IDevicePtr CreateFree(
        const TNetworkAddress& connectAddress,
        TString devicePrefix,
        ui64 blockCount,
        ui32 blockSize) = 0;
};

////////////////////////////////////////////////////////////////////////////////

IDevicePtr CreateDevice(
    ILoggingServicePtr logging,
    const TNetworkAddress& connectAddress,
    TString devicePath,
    TDuration timeout);

IDevicePtr CreateFreeDevice(
    ILoggingServicePtr logging,
    const TNetworkAddress& connectAddress,
    TString devicePrefix,
    TDuration timeout);

IDevicePtr CreateDeviceStub();

IDeviceFactoryPtr CreateDeviceFactory(
    ILoggingServicePtr logging,
    TDuration timeout);

}   // namespace NCloud::NBlockStore::NBD
