#pragma once

#include <cloud/blockstore/config/latency_sli.pb.h>

#include <util/generic/strbuf.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/system/types.h>

#include <array>
#include <memory>
#include <optional>

namespace NCloud::NBlockStore {

enum class ELatencySliResult
{
    Good,
    Bad,
    Unknown
};

struct TLatencySliThreshold
{
    ui64 StartBytes = 0;
    ui64 EndBytes = 0;
    ui64 ThresholdUs = 0;
};

// Immutable after configuration. No allocation or clock reads on completion.
class TLatencySliConfig
{
private:
    NProto::TLatencySliConfig Proto;
    std::array<TVector<TLatencySliThreshold>, 2> Thresholds;
    std::array<bool, 2> ValidTables = {true, true};

public:
    TLatencySliConfig() = default;
    explicit TLatencySliConfig(NProto::TLatencySliConfig proto);

    // Returns the original input, including rows excluded from GetThresholds().
    const NProto::TLatencySliConfig& GetProto() const
    {
        return Proto;
    }

    bool GetEnabled() const
    {
        return Proto.GetEnabled();
    }

    const TVector<TLatencySliThreshold>& GetThresholds(bool write) const
    {
        return Thresholds[write];
    }

    // Invalid or overlapping intervals clear only that operation's table.
    bool IsTableValid(bool write) const
    {
        return ValidTables[write];
    }
};

using TLatencySliConfigPtr = std::shared_ptr<const TLatencySliConfig>;

// Text sent to vhost-server in NBS_LATENCY_SLI_CONFIG. An empty string
// disables collection. An enabled config starts with the format version
// ("1" alone means no thresholds), followed by zero or more rows.
// For example, "1;0:4096:8192:100" sets a 100 us limit for reads
// (0 = read, 1 = write) of sizes in [4096, 8192) bytes.
TString SerializeLatencySliConfig(const TLatencySliConfig& config);

// An empty string yields a disabled config. An unsupported version,
// malformed row or invalid table yields std::nullopt.
std::optional<TLatencySliConfig> TryParseLatencySliConfig(TStringBuf value);

inline ELatencySliResult ClassifyLatencySli(
    const TLatencySliConfig& config,
    bool write,
    ui64 bytes,
    ui64 elapsedUs,
    bool failed)
{
    // One operation on one media kind typically has only a few size ranges.
    for (const auto& row: config.GetThresholds(write)) {
        if (bytes >= row.StartBytes && bytes < row.EndBytes) {
            return !failed && elapsedUs <= row.ThresholdUs
                       ? ELatencySliResult::Good
                       : ELatencySliResult::Bad;
        }
    }
    return ELatencySliResult::Unknown;
}

}   // namespace NCloud::NBlockStore
