#include "latency_sli.h"

#include <util/digest/city.h>
#include <util/string/builder.h>
#include <util/string/cast.h>
#include <util/string/split.h>

#include <algorithm>
#include <array>
#include <functional>
#include <optional>
#include <utility>

namespace NCloud::NBlockStore {

namespace {

////////////////////////////////////////////////////////////////////////////////

static_assert(
    NProto::TLatencySli::READ == 0 && NProto::TLatencySli::WRITE == 1,
    "The serialized table format encodes READ as 0 and WRITE as 1");

constexpr std::array Operations = {
    NProto::TLatencySli::READ,
    NProto::TLatencySli::WRITE,
};

constexpr char LatencySliConfigFormatVersion[] = "1";

// Latency limit in microseconds for request sizes in [StartBytes, EndBytes).
struct TLatencySliThreshold
{
    ui64 StartBytes = 0;
    ui64 EndBytes = 0;
    TDuration Threshold;
};

using TOperationThresholds =
    std::array<TVector<TLatencySliThreshold>, Operations.size()>;
using TOperationValidity = std::array<bool, Operations.size()>;

template <typename T>
using TMediaKindArray =
    std::array<T, NCloud::NProto::EStorageMediaKind_ARRAYSIZE>;

////////////////////////////////////////////////////////////////////////////////

std::optional<size_t> GetMediaKindIndex(
    NCloud::NProto::EStorageMediaKind mediaKind)
{
    if (!NCloud::NProto::EStorageMediaKind_IsValid(mediaKind)) {
        return std::nullopt;
    }
    return mediaKind - NCloud::NProto::EStorageMediaKind_MIN;
}

// Collect all ranges for each (media kind, operation) pair so validation
// also detects overlaps between ranges declared in separate groups.
TMediaKindArray<TOperationThresholds> GroupThresholdsByMediaKind(
    const NProto::TLatencySliConfig& config,
    TVector<TString>& validationErrors)
{
    TMediaKindArray<TOperationThresholds> thresholds;

    const auto& mediaGroups = config.GetMedia();
    for (int mediaIndex = 0; mediaIndex < mediaGroups.size(); ++mediaIndex) {
        const auto& media = mediaGroups[mediaIndex];
        if (!media.HasMediaKind()) {
            validationErrors.emplace_back(
                TStringBuilder()
                << "Media[" << mediaIndex
                << "]: missing MediaKind. Ignoring media group.");
            continue;
        }

        const auto mediaKind = media.GetMediaKind();
        const auto index = GetMediaKindIndex(mediaKind);
        if (!index) {
            validationErrors.emplace_back(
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
                validationErrors.emplace_back(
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
                validationErrors.emplace_back(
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

// Sort ranges and discard all thresholds for an operation if any range is
// invalid. Return the validation result for each operation, including those
// without ranges.
TOperationValidity SortAndValidateThresholds(TOperationThresholds& thresholds)
{
    TOperationValidity valid;
    valid.fill(true);
    for (const auto operation: Operations) {
        auto& rows = thresholds[operation];
        // Sort ranges so overlap can be checked against the previous end.
        std::ranges::sort(rows, {}, &TLatencySliThreshold::StartBytes);

        ui64 end = 0;
        for (const auto& row: rows) {
            if (row.StartBytes < end || row.StartBytes >= row.EndBytes ||
                !row.Threshold)
            {
                rows.clear();
                valid[operation] = false;
                break;
            }
            end = row.EndBytes;
        }
    }
    return valid;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

struct TLatencySliTable::TImpl
{
    // Whether the table is enabled. An enabled table can have no thresholds.
    bool Enabled = false;

    // Non-overlapping byte ranges in ascending order for each operation.
    TOperationThresholds Thresholds;

    // Validation results for operations.
    // Valid[op] is true if all input ranges for op passed validation or none
    // were supplied.
    // If any range is invalid, Valid[op] is false and Thresholds[op] is empty.
    TOperationValidity Valid = {};
};

TLatencySliTable::TLatencySliTable()
    : TLatencySliTable(TImpl{})
{}

TLatencySliTable::TLatencySliTable(TImpl&& impl)
{
    impl.Valid = SortAndValidateThresholds(impl.Thresholds);
    Impl = std::make_unique<const TImpl>(std::move(impl));
}

TLatencySliTable::~TLatencySliTable() = default;

const TLatencySliTablePtr& TLatencySliTable::GetEmptyTable(bool enabled)
{
    static const TLatencySliTablePtr enabledTable(
        new TLatencySliTable(TImpl{.Enabled = true}));

    static const TLatencySliTablePtr disabledTable(
        new TLatencySliTable(TImpl{.Enabled = false}));

    return enabled ? enabledTable : disabledTable;
}

bool TLatencySliTable::GetEnabled() const
{
    return Impl->Enabled;
}

bool TLatencySliTable::IsValid() const
{
    return std::ranges::all_of(Impl->Valid, std::identity{});
}

bool TLatencySliTable::IsValid(NProto::TLatencySli::EOperation operation) const
{
    return static_cast<size_t>(operation) < Impl->Valid.size() &&
           Impl->Valid[operation];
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
    for (const auto& row: Impl->Thresholds[operation]) {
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
        for (const auto& row: Impl->Thresholds[operation]) {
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

    TImpl impl{.Enabled = true};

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

        impl.Thresholds[operation].push_back({
            .StartBytes = startBytes,
            .EndBytes = endBytes,
            .Threshold = TDuration::MicroSeconds(thresholdUs),
        });
    }
    // Reject the whole table if either operation has invalid ranges.
    TLatencySliTablePtr result(new const TLatencySliTable(std::move(impl)));
    if (!result->IsValid()) {
        return nullptr;
    }

    return result;
}

////////////////////////////////////////////////////////////////////////////////

struct TLatencySliConfig::TImpl
{
    // Original input, including rows omitted from the validated tables.
    NProto::TLatencySliConfig Config;

    // Table for each media kind, or nullptr if it has no configured ranges.
    TMediaKindArray<TLatencySliTablePtr> Tables;

    // Validation errors for omitted rows and invalid ranges.
    TVector<TString> ValidationErrors;
};

TLatencySliConfig::TLatencySliConfig()
    : TLatencySliConfig(NProto::TLatencySliConfig{})
{}

TLatencySliConfig::TLatencySliConfig(NProto::TLatencySliConfig config)
{
    auto impl = std::make_unique<TImpl>();
    impl->Config = std::move(config);
    auto thresholds =
        GroupThresholdsByMediaKind(impl->Config, impl->ValidationErrors);

    // Keep valid operations usable when another operation has invalid ranges.
    for (size_t index = 0; index < thresholds.size(); ++index) {
        auto& rows = thresholds[index];

        if (std::ranges::all_of(rows, std::ranges::empty)) {
            continue;
        }

        TLatencySliTablePtr table(new TLatencySliTable(
            TLatencySliTable::TImpl{
                .Enabled = impl->Config.GetEnabled(),
                .Thresholds = std::move(rows),
            }));

        for (const auto operation: Operations) {
            if (!table->IsValid(operation)) {
                const auto mediaKind =
                    index + NCloud::NProto::EStorageMediaKind_MIN;
                impl->ValidationErrors.push_back(
                    TStringBuilder()
                    << "MediaKind="
                    << NCloud::NProto::EStorageMediaKind_Name(mediaKind)
                    << ", Operation="
                    << NProto::TLatencySli::EOperation_Name(operation)
                    << ": invalid or overlapping ranges. "
                       "Requests for this operation will be Unknown.");
            }
        }
        impl->Tables[index] = std::move(table);
    }

    Impl = std::move(impl);
}

TLatencySliConfig::~TLatencySliConfig() = default;

const NProto::TLatencySliConfig& TLatencySliConfig::GetConfigProto() const
{
    return Impl->Config;
}

bool TLatencySliConfig::GetEnabled() const
{
    return Impl->Config.GetEnabled();
}

const TLatencySliTablePtr& TLatencySliConfig::GetTable(
    NCloud::NProto::EStorageMediaKind mediaKind) const
{
    const auto index = GetMediaKindIndex(mediaKind);
    if (index && Impl->Tables[*index]) {
        return Impl->Tables[*index];
    }

    return TLatencySliTable::GetEmptyTable(GetEnabled());
}

const TVector<TString>& TLatencySliConfig::GetValidationErrors() const
{
    return Impl->ValidationErrors;
}

}   // namespace NCloud::NBlockStore
