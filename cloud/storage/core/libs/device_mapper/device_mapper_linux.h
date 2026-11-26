#pragma once

#include <cloud/storage/core/libs/common/error.h>

#include <library/cpp/threading/future/future.h>

#include <util/generic/string.h>

#include <memory>

namespace NCloud::DM {

////////////////////////////////////////////////////////////////////////////////

// Failures are returned as TError values instead of exceptional futures.
struct IDeviceMapper
{
    virtual ~IDeviceMapper() = default;

    // Create or reuse linear mapping of the entire device.
    virtual NThreading::TFuture<NProto::TError> Create(
        const TString& path,
        const TString& mappedPath) = 0;

    virtual NThreading::TFuture<NProto::TError> Remove(
        const TString& path,
        const TString& mappedPath) = 0;

    virtual NThreading::TFuture<NProto::TError> Resize(
        const TString& path,
        const TString& mappedPath,
        ui64 sizeInBytes) = 0;
};

using IDeviceMapperPtr = std::shared_ptr<IDeviceMapper>;

IDeviceMapperPtr CreateDeviceMapper(TString mapperDir);

}   // namespace NCloud::DM
