#include "latency_sli_fingerprint.h"

#include <util/digest/city.h>
#include <util/string/builder.h>
#include <util/string/cast.h>
#include <util/string/split.h>

#include <algorithm>
#include <utility>

namespace NCloud::NBlockStore {

constexpr char LatencySliConfigFormatVersion[] = "1";

TLatencySliConfig::TLatencySliConfig(NProto::TLatencySliConfig proto)
    : Proto(std::move(proto))
{
    for (const auto& row: Proto.GetThresholds()) {
        if (!row.HasOperation()) {
            continue;
        }
        const size_t operation = static_cast<size_t>(row.GetOperation());
        if (operation < Thresholds.size()) {
            Thresholds[operation].push_back({
                row.GetStartBytes(),
                row.GetEndBytes(),
                row.GetThresholdUs()});
        }
    }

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
                ValidTables[write] = false;
                break;
            }
            end = row.EndBytes;
        }
    }
}

TString SerializeLatencySliConfig(const TLatencySliConfig& config)
{
    if (!config.GetEnabled()) {
        return {};
    }
    TStringBuilder out;
    out << LatencySliConfigFormatVersion;
    for (bool write: {false, true}) {
        for (const auto& row: config.GetThresholds(write)) {
            out << ";" << static_cast<ui32>(write) << ":" << row.StartBytes
                << ":" << row.EndBytes << ":" << row.ThresholdUs;
        }
    }
    return out;
}

TString GetLatencySliConfigFingerprint(const TLatencySliConfig& config)
{
    const auto hash = CityHash128(SerializeLatencySliConfig(config));
    return TStringBuilder()
           << "city128-v1:" << hash.first << ':' << hash.second;
}

std::optional<TLatencySliConfig> TryParseLatencySliConfig(TStringBuf value)
{
    if (!value) {
        return TLatencySliConfig{};
    }
    TVector<TStringBuf> rows;
    StringSplitter(value).Split(';').Collect(&rows);
    if (rows.empty() || rows[0] != LatencySliConfigFormatVersion) {
        return std::nullopt;
    }
    NProto::TLatencySliConfig proto;
    proto.SetEnabled(true);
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
        auto* threshold = proto.AddThresholds();
        threshold->SetOperation(
            write ? NProto::TLatencySliThreshold::WRITE
                  : NProto::TLatencySliThreshold::READ);
        threshold->SetStartBytes(row.StartBytes);
        threshold->SetEndBytes(row.EndBytes);
        threshold->SetThresholdUs(row.ThresholdUs);
    }
    TLatencySliConfig result(std::move(proto));
    if (!result.IsTableValid(false) || !result.IsTableValid(true)) {
        return std::nullopt;
    }
    return result;
}

}   // namespace NCloud::NBlockStore
