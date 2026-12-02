#include "latency_sli_fingerprint.h"

#include <util/digest/city.h>
#include <util/string/builder.h>
#include <util/string/cast.h>
#include <util/string/split.h>

#include <algorithm>
#include <utility>

namespace NCloud::NBlockStore {

constexpr char LatencySliConfigFormatVersion[] = "1";

TLatencySliTable::TLatencySliTable() = default;

TLatencySliTable::TLatencySliTable(
    bool enabled, std::array<TVector<TLatencySliThreshold>, 2> thresholds)
    : Enabled(enabled)
    , Thresholds(std::move(thresholds))
{
    for (bool write: {false, true}) {
        auto& rows = Thresholds[write];
        std::sort(rows.begin(), rows.end(), [](const auto& a, const auto& b) {
            return a.StartBytes < b.StartBytes;
        });
        ui64 end = 0;
        for (const auto& row: rows) {
            if (row.StartBytes < end || row.StartBytes >= row.EndBytes ||
                !row.ThresholdUs)
            {
                rows.clear();
                Valid[write] = false;
                break;
            }
            end = row.EndBytes;
        }
    }
}

bool TLatencySliTable::GetEnabled() const
{
    return Enabled;
}

const TVector<TLatencySliThreshold>& TLatencySliTable::GetThresholds(
    bool write) const
{
    return Thresholds[write];
}

bool TLatencySliTable::IsValid(bool write) const
{
    return Valid[write];
}

ELatencySliResult TLatencySliTable::Classify(bool write, ui64 bytes,
                                             ui64 elapsedUs, bool failed) const
{
    // One operation on one media kind typically has only a few size ranges.
    for (const auto& row: Thresholds[write]) {
        if (bytes >= row.StartBytes && bytes < row.EndBytes) {
            return !failed && elapsedUs <= row.ThresholdUs
                       ? ELatencySliResult::Good
                       : ELatencySliResult::Bad;
        }
    }
    return ELatencySliResult::Unknown;
}

TString SerializeLatencySliTable(const TLatencySliTable& table)
{
    if (!table.GetEnabled()) {
        return {};
    }
    TStringBuilder out;
    out << LatencySliConfigFormatVersion;
    for (bool write: {false, true}) {
        for (const auto& row: table.GetThresholds(write)) {
            out << ";" << static_cast<ui32>(write) << ":" << row.StartBytes
                << ":" << row.EndBytes << ":" << row.ThresholdUs;
        }
    }
    return out;
}

TString GetLatencySliTableFingerprint(const TLatencySliTable& table)
{
    const auto hash = CityHash128(SerializeLatencySliTable(table));
    return TStringBuilder()
           << "city128-v1:" << hash.first << ':' << hash.second;
}

std::optional<TLatencySliTable> TryParseLatencySliTable(TStringBuf value)
{
    if (!value) {
        return TLatencySliTable{};
    }
    TVector<TStringBuf> rows;
    StringSplitter(value).Split(';').Collect(&rows);
    if (rows.empty() || rows[0] != LatencySliConfigFormatVersion) {
        return std::nullopt;
    }
    std::array<TVector<TLatencySliThreshold>, 2> thresholds;
    for (size_t i = 1; i < rows.size(); ++i) {
        TVector<TStringBuf> fields;
        StringSplitter(rows[i]).Split(':').Collect(&fields);
        ui32 write = 0;
        TLatencySliThreshold row;
        if (fields.size() != 4 || !TryFromString(fields[0], write) ||
            write > 1 ||
            !TryFromString(fields[1], row.StartBytes) ||
            !TryFromString(fields[2], row.EndBytes) ||
            !TryFromString(fields[3], row.ThresholdUs))
        {
            return std::nullopt;
        }
        thresholds[write].push_back(row);
    }
    TLatencySliTable result(true, std::move(thresholds));
    if (!result.IsValid(false) || !result.IsValid(true)) {
        return std::nullopt;
    }
    return result;
}

TLatencySliConfig::TLatencySliConfig() = default;

TLatencySliConfig::TLatencySliConfig(NProto::TLatencySliConfig config)
    : Config(std::move(config))
    , EmptyTable(Config.GetEnabled(), {})
{
    THashMap<ui32, std::array<TVector<TLatencySliThreshold>, 2>> thresholds;
    for (const auto& row: Config.GetThresholds()) {
        if (!row.HasMediaKind()) {
            Warnings.emplace_back(
                "Ignoring latency SLI threshold without MediaKind");
            continue;
        }
        if (!row.HasOperation()) {
            Warnings.emplace_back(
                "Ignoring latency SLI threshold without Operation");
            continue;
        }
        const bool write =
            row.GetOperation() == NProto::TLatencySliThreshold::WRITE;
        thresholds[row.GetMediaKind()][write].push_back(
            {row.GetStartBytes(), row.GetEndBytes(), row.GetThresholdUs()});
    }
    for (auto& [mediaKind, rows]: thresholds) {
        TLatencySliTable table(Config.GetEnabled(), std::move(rows));
        for (const bool write: {false, true}) {
            if (!table.IsValid(write)) {
                Warnings.push_back(
                    TStringBuilder()
                    << "Invalid or overlapping latency SLI thresholds for "
                       "MediaKind="
                    << mediaKind << ", Operation=" << (write ? "WRITE" : "READ")
                    << "; requests in this table will be Unknown");
            }
        }
        Tables.emplace(mediaKind, std::move(table));
    }
}

const NProto::TLatencySliConfig& TLatencySliConfig::GetConfigProto() const
{
    return Config;
}

bool TLatencySliConfig::GetEnabled() const
{
    return Config.GetEnabled();
}

const TLatencySliTable& TLatencySliConfig::GetTable(
    NCloud::NProto::EStorageMediaKind mediaKind) const
{
    return Tables.ValueRef(mediaKind, EmptyTable);
}

const TVector<TString>& TLatencySliConfig::GetWarnings() const
{
    return Warnings;
}

}   // namespace NCloud::NBlockStore
