#pragma once

#include <cloud/blockstore/config/latency_sli.pb.h>

#include <util/generic/hash.h>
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
class TLatencySliTable
{
private:
    bool Enabled = false;
    std::array<TVector<TLatencySliThreshold>, 2> Thresholds;
    std::array<bool, 2> Valid = {true, true};

public:
    TLatencySliTable();
    TLatencySliTable(bool enabled,
                     std::array<TVector<TLatencySliThreshold>, 2> thresholds);

    bool GetEnabled() const;
    const TVector<TLatencySliThreshold>& GetThresholds(bool write) const;

    // Invalid or overlapping intervals clear only that operation's table.
    bool IsValid(bool write) const;

    ELatencySliResult Classify(bool write, ui64 bytes, ui64 elapsedUs,
                               bool failed) const;
};

using TLatencySliTablePtr = std::shared_ptr<const TLatencySliTable>;

// Text sent to vhost-server in NBS_LATENCY_SLI_CONFIG. An empty string
// disables collection. An enabled config starts with the format version
// ("1" alone means no thresholds), followed by zero or more rows.
// For example, "1;0:4096:8192:100" sets a 100 us limit for reads
// (0 = read, 1 = write) of sizes in [4096, 8192) bytes.
TString SerializeLatencySliTable(const TLatencySliTable& table);

// An empty string yields a disabled config. An unsupported version,
// malformed row or invalid table yields std::nullopt.
std::optional<TLatencySliTable> TryParseLatencySliTable(TStringBuf value);

class TLatencySliConfig
{
private:
    NProto::TLatencySliConfig Config;
    THashMap<ui32, TLatencySliTable> Tables;
    TLatencySliTable EmptyTable;
    TVector<TString> Warnings;

public:
    TLatencySliConfig();
    explicit TLatencySliConfig(NProto::TLatencySliConfig config);

    // Returns the original input, including rows excluded from the tables.
    [[nodiscard]] const NProto::TLatencySliConfig& GetConfigProto() const;
    bool GetEnabled() const;
    const TLatencySliTable& GetTable(
        NCloud::NProto::EStorageMediaKind mediaKind) const;
    const TVector<TString>& GetWarnings() const;
};

using TLatencySliConfigPtr = std::shared_ptr<const TLatencySliConfig>;

}   // namespace NCloud::NBlockStore
