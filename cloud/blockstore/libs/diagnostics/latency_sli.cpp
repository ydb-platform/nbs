#include "latency_sli.h"

#include <util/digest/city.h>
#include <util/string/builder.h>
#include <util/string/cast.h>
#include <util/string/split.h>

#include <algorithm>
#include <functional>
#include <memory>
#include <optional>
#include <utility>

namespace NCloud::NBlockStore {

namespace {

////////////////////////////////////////////////////////////////////////////////

static_assert(
    NProto::TLatencySli::READ == 0 && NProto::TLatencySli::WRITE == 1,
    "The serialized table format encodes READ as 0 and WRITE as 1");

constexpr char LatencySliConfigFormatVersion[] = "1";

std::optional<size_t> GetMediaKindIndex(
    NCloud::NProto::EStorageMediaKind mediaKind)
{
    if (!NCloud::NProto::EStorageMediaKind_IsValid(mediaKind)) {
        return std::nullopt;
    }
    return mediaKind - NCloud::NProto::EStorageMediaKind_MIN;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TLatencySliTable::TLatencySliTable()
    : TLatencySliTable(false, {})
{}

TLatencySliTable::TLatencySliTable(
        bool enabled,
        TOperationThresholds&& thresholds)
    : Enabled(enabled)
    , Thresholds(std::move(thresholds))
{
    Valid.fill(true);
    for (const auto operation: Operations) {
        auto& rows = Thresholds[operation];
        // Sort ranges so overlap can be checked against the previous end.
        std::ranges::sort(rows, {}, &TRange::StartBytes);

        ui64 end = 0;
        for (const auto& row: rows) {
            if (row.StartBytes < end || row.StartBytes >= row.EndBytes ||
                !row.Threshold)
            {
                rows.clear();
                Valid[operation] = false;
                break;
            }
            end = row.EndBytes;
        }
    }
}

const TLatencySliTablePtr& TLatencySliTable::GetEmptyTable(bool enabled)
{
    static const TLatencySliTablePtr enabledTable(
        new TLatencySliTable(true, {}));

    static const auto disabledTable =
        std::make_shared<const TLatencySliTable>();

    return enabled ? enabledTable : disabledTable;
}

bool TLatencySliTable::GetEnabled() const
{
    return Enabled;
}

bool TLatencySliTable::IsValid() const
{
    return std::ranges::all_of(Valid, std::identity{});
}

bool TLatencySliTable::IsValid(NProto::TLatencySli::EOperation operation) const
{
    return static_cast<size_t>(operation) < Valid.size() && Valid[operation];
}

ELatencySliResult TLatencySliTable::Classify(
    NProto::TLatencySli::EOperation operation,
    ui64 bytes,
    TDuration elapsed,
    bool failed) const
{
    if (!GetEnabled() || !IsValid(operation)) {
        return ELatencySliResult::Unknown;
    }

    // One operation on one media kind typically has only a few size ranges.
    for (const auto& row: Thresholds[operation]) {
        if (bytes >= row.StartBytes && bytes < row.EndBytes) {
            return !failed && elapsed <= row.Threshold
                       ? ELatencySliResult::Good
                       : ELatencySliResult::Bad;
        }
    }
    return ELatencySliResult::Unknown;
}

TString TLatencySliTable::Serialize() const
{
    if (!GetEnabled()) {
        return {};
    }
    TStringBuilder out;
    out << LatencySliConfigFormatVersion;
    for (const auto operation: Operations) {
        for (const auto& row: Thresholds[operation]) {
            out << ";" << static_cast<ui32>(operation) << ":" << row.StartBytes
                << ":" << row.EndBytes << ":" << row.Threshold.MicroSeconds();
        }
    }
    return out;
}

TString TLatencySliTable::GetFingerprint() const
{
    const auto hash = CityHash128(Serialize());
    return TStringBuilder()
           << "city128-v1:" << hash.first << ':' << hash.second;
}

TLatencySliTablePtr TLatencySliTable::Deserialize(TStringBuf value)
{
    if (!value) {
        return GetEmptyTable(false);
    }

    TVector<TStringBuf> rows;

    StringSplitter(value).Split(';').Collect(&rows);
    if (rows.empty() || rows[0] != LatencySliConfigFormatVersion) {
        return nullptr;
    }
    if (rows.size() == 1) {
        return GetEmptyTable(true);
    }

    TOperationThresholds thresholds;

    for (size_t i = 1; i < rows.size(); ++i) {
        TVector<TStringBuf> fields;
        ui32 operation = 0;

        StringSplitter(rows[i]).Split(':').Collect(&fields);

        ui64 startBytes = 0;
        ui64 endBytes = 0;
        ui64 thresholdUs = 0;
        if (fields.size() != 4 || !TryFromString(fields[0], operation) ||
            operation >= Operations.size() ||
            !TryFromString(fields[1], startBytes) ||
            !TryFromString(fields[2], endBytes) ||
            !TryFromString(fields[3], thresholdUs))
        {
            return nullptr;
        }

        thresholds[operation].push_back({
            .StartBytes = startBytes,
            .EndBytes = endBytes,
            .Threshold = TDuration::MicroSeconds(thresholdUs),
        });
    }
    // Reject the whole table if either operation has invalid ranges.
    TLatencySliTablePtr result(
        new TLatencySliTable(true, std::move(thresholds)));
    if (!result->IsValid()) {
        return nullptr;
    }

    return result;
}

////////////////////////////////////////////////////////////////////////////////

TLatencySliConfig::TLatencySliConfig(NProto::TLatencySliConfig config)
    : Config(std::move(config))
{
    auto thresholds = GroupThresholdsByMediaKind();

    // Keep valid operations usable when another operation has invalid ranges.
    for (size_t index = 0; index < thresholds.size(); ++index) {
        auto& rows = thresholds[index];

        if (std::ranges::all_of(rows, std::ranges::empty)) {
            continue;
        }

        TLatencySliTablePtr table(
            new TLatencySliTable(GetEnabled(), std::move(rows)));

        for (const auto operation: TLatencySliTable::Operations) {
            if (!table->IsValid(operation)) {
                const auto mediaKind =
                    index + NCloud::NProto::EStorageMediaKind_MIN;
                ValidationErrors.push_back(
                    TStringBuilder()
                    << "MediaKind="
                    << NCloud::NProto::EStorageMediaKind_Name(mediaKind)
                    << ", Operation="
                    << NProto::TLatencySli::EOperation_Name(operation)
                    << ": invalid or overlapping ranges. "
                       "Requests for this operation will be Unknown.");
            }
        }
        Tables[index] = std::move(table);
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

const TLatencySliTablePtr& TLatencySliConfig::GetTable(
    NCloud::NProto::EStorageMediaKind mediaKind) const
{
    const auto index = GetMediaKindIndex(mediaKind);
    if (index && Tables[*index]) {
        return Tables[*index];
    }

    return TLatencySliTable::GetEmptyTable(GetEnabled());
}

const TVector<TString>& TLatencySliConfig::GetValidationErrors() const
{
    return ValidationErrors;
}

// Collect all ranges for each (media kind, operation) pair so validation
// also detects overlaps between ranges declared in separate groups.
TLatencySliConfig::TGroupedThresholds
TLatencySliConfig::GroupThresholdsByMediaKind()
{
    TGroupedThresholds thresholds;

    const auto& mediaGroups = Config.GetMedia();
    for (int mediaIndex = 0; mediaIndex < mediaGroups.size(); ++mediaIndex) {
        const auto& media = mediaGroups[mediaIndex];
        if (!media.HasMediaKind()) {
            ValidationErrors.emplace_back(
                TStringBuilder()
                << "Media[" << mediaIndex
                << "]: missing MediaKind. Ignoring media group.");
            continue;
        }

        const auto mediaKind = media.GetMediaKind();
        const auto index = GetMediaKindIndex(mediaKind);
        if (!index) {
            ValidationErrors.emplace_back(
                TStringBuilder()
                << "Media[" << mediaIndex << "] (MediaKind="
                << static_cast<int>(mediaKind)
                << "): unsupported MediaKind. Ignoring media group.");
            continue;
        }

        const auto& groups = media.GetThresholds();
        for (int groupIndex = 0; groupIndex < groups.size(); ++groupIndex) {
            const auto& group = groups[groupIndex];
            if (!group.HasOperation()) {
                ValidationErrors.emplace_back(
                    TStringBuilder()
                    << "Media[" << mediaIndex << "].Thresholds[" << groupIndex
                    << "] (MediaKind="
                    << NCloud::NProto::EStorageMediaKind_Name(mediaKind)
                    << "): missing Operation. Ignoring thresholds group.");
                continue;
            }

            const auto operation = group.GetOperation();
            if (operation != NProto::TLatencySli::READ &&
                operation != NProto::TLatencySli::WRITE)
            {
                ValidationErrors.emplace_back(
                    TStringBuilder()
                    << "Media[" << mediaIndex << "].Thresholds[" << groupIndex
                    << "] (MediaKind="
                    << NCloud::NProto::EStorageMediaKind_Name(mediaKind)
                    << ", Operation=" << static_cast<int>(operation)
                    << "): unsupported Operation. Ignoring thresholds group.");
                continue;
            }

            auto& ranges = thresholds[*index][operation];
            for (const auto& range: group.GetRanges()) {
                ranges.push_back({
                    range.GetStartBytes(),
                    range.GetEndBytes(),
                    TDuration::MicroSeconds(range.GetThresholdUs()),
                });
            }
        }
    }

    return thresholds;
}

}   // namespace NCloud::NBlockStore
