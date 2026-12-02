#pragma once

#include "public.h"

#include <cloud/blockstore/config/latency_sli.pb.h>

#include <utility>

namespace NCloud::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

// Snapshot of the startup thresholds file. Even an empty file overrides YAML.
class TLatencySliThresholdsConfig
{
private:
    NProto::TLatencySliThresholdsConfig Proto;
    bool FromFile = false;

public:
    TLatencySliThresholdsConfig() = default;

    explicit TLatencySliThresholdsConfig(
            NProto::TLatencySliThresholdsConfig proto)
        : Proto(std::move(proto))
        , FromFile(true)
    {}

    const NProto::TLatencySliThresholdsConfig& GetProto() const
    {
        return Proto;
    }

    bool IsFromFile() const
    {
        return FromFile;
    }
};

}   // namespace NCloud::NBlockStore
