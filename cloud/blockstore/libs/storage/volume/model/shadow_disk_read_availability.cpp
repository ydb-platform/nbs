#include "shadow_disk_read_availability.h"

#include <util/generic/hash_set.h>
#include <util/string/builder.h>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

TString TUnacquiredDevices::GetDevicesUUIDs() const
{
    TStringBuilder message;
    message << '[';
    TStringBuf separator;
    for (const auto& device: Devices) {
        message << separator << device.GetDeviceUUID();
        separator = ", ";
    }
    message << ']';
    return message;
}

TUnacquiredDevices FindUnacquiredDevices(
    const TDevices& devices,
    const TDevices& acquired)
{
    THashSet<TString> acquiredUUIDs;
    for (const auto& device: acquired) {
        acquiredUUIDs.insert(device.GetDeviceUUID());
    }

    TUnacquiredDevices result;
    ui64 blocksEnd = 0;
    for (const auto& device: devices) {
        // Disk Registry describes devices in logical blocks.
        const auto blocksCount = device.GetBlocksCount();
        blocksEnd += blocksCount;
        if (!acquiredUUIDs.contains(device.GetDeviceUUID())) {
            if (blocksCount > 0) {
                result.LastUnacquiredBlockIndex = blocksEnd - 1;
            }
            result.Devices.push_back(device);
        }
    }
    return result;
}

////////////////////////////////////////////////////////////////////////////////

TShadowDiskReadAvailability::TShadowDiskReadAvailability(TDuration timeout)
    : Timeout(timeout)
{}

void TShadowDiskReadAvailability::UpdateAcquiredDevices(
    const TDevices& devices,
    const TDevices& acquired)
{
    UnacquiredDevices = FindUnacquiredDevices(devices, acquired);
    if (!UnacquiredDevices->LastUnacquiredBlockIndex) {
        UnavailableReadsSince.reset();
    }
}

NProto::TError TShadowDiskReadAvailability::CheckRead(
    TBlockRange64 range,
    TInstant now)
{
    if (UnacquiredDevices) {
        const auto lastUnacquired = UnacquiredDevices->LastUnacquiredBlockIndex;
        if (!lastUnacquired || range.Start > *lastUnacquired) {
            UnavailableReadsSince.reset();
            return {};
        }
    }

    if (!UnavailableReadsSince) {
        UnavailableReadsSince = now;
    }
    if (now - *UnavailableReadsSince < Timeout) {
        return MakeError(
            E_REJECTED,
            "Checkpoint data is unavailable, retry read");
    }
    if (!UnacquiredDevices) {
        return MakeError(
            E_IO,
            "Shadow disk acquire did not complete before the read timeout");
    }
    return MakeError(
        E_IO,
        TStringBuilder() << "Devices " << UnacquiredDevices->GetDevicesUUIDs()
                         << " are unavailable");
}

}   // namespace NCloud::NBlockStore::NStorage
