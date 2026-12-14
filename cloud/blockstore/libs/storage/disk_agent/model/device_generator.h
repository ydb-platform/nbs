#pragma once

#include <cloud/blockstore/config/disk.pb.h>

#include <cloud/storage/core/libs/common/error.h>

#include <library/cpp/logger/log.h>

#include <util/generic/hash_set.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

class TDeviceGenerator
{
private:
    TLog Log;
    TString AgentId;

    TVector<NProto::TFileDeviceArgs> Result;

public:
    TDeviceGenerator(TLog log, TString agentId);

    NProto::TError operator () (
        const TString& path,
        const NProto::TStorageDiscoveryConfig::TPathConfig& pathConfig,
        ui32 deviceNumber,
        ui32 fileBlockSize,
        ui64 fileSize);

    TVector<NProto::TFileDeviceArgs> ExtractResult();

private:
    // Lays out the devices of the pool starting from the offset. Advances the
    // offset to the end of the last device and the sub device index by the
    // number of generated devices.
    void GenerateDevices(
        const TString& path,
        const NProto::TStorageDiscoveryConfig::TPoolConfig& poolConfig,
        ui32 deviceNumber,
        ui32 blockSize,
        ui32 maxDeviceCount,
        ui64 fileSize,
        ui64& offset,
        ui32& subDeviceIndex);

    TString CreateDeviceId(ui32 deviceNumber, const TString& suffix) const;
    TString CreateDeviceId(
        ui32 deviceNumber,
        const TString& suffix,
        ui32 deviceIndex) const;
    TString CreateDeviceId(
        const TString& path,
        const TString& suffix) const;
    TString CreateDeviceId(
        const TString& path,
        const TString& suffix,
        ui32 deviceIndex) const;
};

////////////////////////////////////////////////////////////////////////////////

struct TDeviceGenerationResult
{
    TVector<NProto::TFileDeviceArgs> Devices;
    TVector<NProto::TError> Errors;
};

// Returns successfully generated device configurations together with any
// discovery or generation errors encountered along the way.
TDeviceGenerationResult GenerateDeviceConfigs(
    TLog log,
    TString agentId,
    const NProto::TStorageDiscoveryConfig& config,
    const THashSet<TString>& allowedPaths = {});

}   // namespace NCloud::NBlockStore::NStorage
