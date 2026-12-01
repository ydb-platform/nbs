#pragma once

#include <cloud/storage/core/libs/common/error.h>

#include <library/cpp/threading/future/future.h>

#include <util/generic/string.h>

#include <memory>

namespace NCloud::DM {

////////////////////////////////////////////////////////////////////////////////

// Failures are returned as TError values instead of exceptional futures. Calls
// on the same mapping must not overlap, even between instances. Updates are not
// transactional, so an error may still be returned even after partially
// changing the mapping. The backing device's readonly state is expected to
// remain unchanged through the mapping lifetime
struct IDeviceMapper
{
    virtual ~IDeviceMapper() = default;

    // Create or reuse linear mapping of the entire device. On failure, a reused
    // mapping's table may already have been updated.
    virtual NThreading::TFuture<NProto::TError> Create(
        const TString& path,
        const TString& mappedPath) = 0;

    // Requires the original backing device node, so the node cleanup can fail
    // even if the mapping is absent or has been successfully removed.
    virtual NThreading::TFuture<NProto::TError> Remove(
        const TString& path,
        const TString& mappedPath) = 0;

    // The backing device must already have sizeInBytes capacity.
    virtual NThreading::TFuture<NProto::TError> Resize(
        const TString& path,
        const TString& mappedPath,
        ui64 sizeInBytes) = 0;
};

using IDeviceMapperPtr = std::shared_ptr<IDeviceMapper>;

IDeviceMapperPtr CreateDeviceMapper(TString mapperDir);

}   // namespace NCloud::DM
