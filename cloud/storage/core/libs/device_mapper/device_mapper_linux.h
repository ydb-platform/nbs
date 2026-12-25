#pragma once

#include <cloud/storage/core/libs/common/error.h>

#include <library/cpp/logger/log.h>
#include <library/cpp/threading/future/future.h>

#include <util/generic/strbuf.h>
#include <util/generic/string.h>

#include <memory>

namespace NCloud::NDeviceMapper {

////////////////////////////////////////////////////////////////////////////////

constexpr TStringBuf DEVICE_MAPPER_CONTROL = "/dev/mapper/control";

// Failures return TError values instead of exceptional futures and may leave
// partial changes. Calls for each mapping must be serialized across instances.
// Backing device must retain its read-only state while mapped. NBS must own
// `mappedPath` (avoid udev-managed paths like /dev/mapper/*).
struct IDeviceMapper
{
    virtual ~IDeviceMapper() = default;

    // Creates or reuses a linear mapping of the entire device. Failure may
    // leave reused mapping partially changed.
    virtual NThreading::TFuture<NProto::TError> Create(
        const TString& path,
        const TString& mappedPath) = 0;

    // Removes the mapping and unlinks `mappedPath` even if the mapping didn't
    // exist.
    virtual NThreading::TFuture<NProto::TError> Remove(
        const TString& mappedPath) = 0;

    // Loads a new table without activating it. The mapping must be suspended
    // and the backing device must have the requested size. Call Resume to
    // activate the table and release queued I/O, even after a failure.
    virtual NThreading::TFuture<NProto::TError> Resize(
        const TString& path,
        const TString& mappedPath,
        ui64 bytes) = 0;

    // Stops new I/O and waits for in-flight requests to complete. Does not
    // freeze or synchronize the filesystem.
    virtual NThreading::TFuture<NProto::TError> Suspend(
        const TString& path,
        const TString& mappedPath) = 0;

    // Activates any pending table and resumes I/O.
    virtual NThreading::TFuture<NProto::TError> Resume(
        const TString& path,
        const TString& mappedPath) = 0;
};

using IDeviceMapperPtr = std::shared_ptr<IDeviceMapper>;

// Control device path, e.g. /dev/mapper/control
IDeviceMapperPtr CreateDeviceMapper(TLog log, TString controlPath);

}   // namespace NCloud::NDeviceMapper
