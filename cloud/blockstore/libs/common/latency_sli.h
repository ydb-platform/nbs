#pragma once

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
struct TLatencySliConfig
{
    bool Enabled = false;
    std::array<TVector<TLatencySliThreshold>, 2> Thresholds;

    // Invalid or overlapping intervals clear that operation's table and
    // return false; valid tables are preserved.
    bool Validate();

    // Text sent to vhost-server in NBS_LATENCY_SLI_CONFIG. An empty string
    // disables collection. An enabled config starts with the format version
    // ("1" alone means no thresholds), followed by zero or more rows.
    // For example, "1;0:4096:8192:100" sets a 100 us limit for reads
    // (0 = read, 1 = write) of sizes in [4096, 8192) bytes.
    TString Serialize() const;

    // An empty string yields a disabled config. An unsupported version,
    // malformed row or invalid table yields std::nullopt.
    static std::optional<TLatencySliConfig> TryParse(const TString& value);

    ELatencySliResult Classify(
        bool write,
        ui64 bytes,
        ui64 elapsedUs,
        bool failed) const
    {
        for (const auto& row: Thresholds[write]) {
            if (bytes >= row.StartBytes && bytes < row.EndBytes) {
                return !failed && elapsedUs <= row.ThresholdUs
                           ? ELatencySliResult::Good
                           : ELatencySliResult::Bad;
            }
        }
        return ELatencySliResult::Unknown;
    }
};

using TLatencySliConfigPtr = std::shared_ptr<const TLatencySliConfig>;

}   // namespace NCloud::NBlockStore
