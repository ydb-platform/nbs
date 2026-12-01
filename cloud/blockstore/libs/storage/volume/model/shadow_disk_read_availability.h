#pragma once

#include <cloud/blockstore/libs/common/block_range.h>
#include <cloud/blockstore/libs/storage/protos/disk.pb.h>

#include <cloud/storage/core/libs/common/error.h>

#include <util/datetime/base.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <optional>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

using TDevices = google::protobuf::RepeatedPtrField<NProto::TDeviceConfig>;

struct TUnacquiredDevices
{
    std::optional<ui64> LastUnacquiredBlockIndex;
    TVector<NProto::TDeviceConfig> Devices;

    [[nodiscard]] TString GetDevicesUUIDs() const;
};

TUnacquiredDevices FindUnacquiredDevices(
    const TDevices& devices,
    const TDevices& acquired);

////////////////////////////////////////////////////////////////////////////////

// Controls checkpoint reads while shadow disk devices are being acquired.
// Only reads starting past the last unacquired block are allowed, so a
// sequential snapshot reader sees an unavailable device before reaching it.
// Blocked reads share a timeout starting with the first rejection. An allowed
// read resets it. Until the first acquire result, all reads are blocked.
class TShadowDiskReadAvailability
{
private:
    const TDuration Timeout;
    std::optional<TUnacquiredDevices> UnacquiredDevices;
    std::optional<TInstant> UnavailableReadsSince;

public:
    explicit TShadowDiskReadAvailability(TDuration timeout);

    void UpdateAcquiredDevices(
        const TDevices& devices,
        const TDevices& acquired);

    [[nodiscard]] NProto::TError CheckRead(TBlockRange64 range, TInstant now);
};

}   // namespace NCloud::NBlockStore::NStorage
