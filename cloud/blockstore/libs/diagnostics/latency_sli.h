#pragma once

#include "public.h"

#include <cloud/blockstore/config/latency_sli.pb.h>

#include <util/datetime/base.h>
#include <util/generic/noncopyable.h>
#include <util/generic/strbuf.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/system/types.h>

#include <array>

namespace NCloud::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

enum class ELatencySliResult
{
    Good,
    Bad,
    Unknown
};

// Immutable operations latency limits table.
// Used for one media kind.
// Classifying a request does not allocate or read the clock.
//
// Serialization format:
//
//  - An empty string encodes a disabled table.
//  - An enabled table starts with the version "1", followed by zero or more
//    "op:start:end:limit" rows, separated by ';' with no ';' at the end:
//      "1;op:start:end:limit;..."
//  - "1" alone encodes an enabled table without thresholds.
//  - Operation 0 is read and 1 is write.
//  - Each row sets a limit in microseconds for sizes in the byte range
//    [start, end).
//  - Serialization orders rows by operation, then start.
class TLatencySliTable: private TNonCopyable
{
private:
    friend class TLatencySliConfig;

    static constexpr std::array Operations = {
        NProto::TLatencySli::READ,
        NProto::TLatencySli::WRITE,
    };

    // Latency limit for request sizes in [StartBytes, EndBytes).
    struct TRange
    {
        ui64 StartBytes = 0;
        ui64 EndBytes = 0;
        TDuration Threshold;
    };

    using TOperationThresholds = std::array<TVector<TRange>, Operations.size()>;

    const bool Enabled;
    TOperationThresholds Thresholds;

    // Invalid ranges clear all thresholds for their operation.
    // An operation without configured ranges is valid.
    std::array<bool, Operations.size()> Valid;

public:
    TLatencySliTable();

    [[nodiscard]] bool GetEnabled() const;

    // Check that the ranges for every supported operation are valid.
    [[nodiscard]] bool IsValid() const;

    // Check that the operation is supported and its ranges are valid.
    // An empty set of ranges is valid.
    [[nodiscard]] bool IsValid(NProto::TLatencySli::EOperation operation) const;

    // Return request classification result:
    //  - Unknown if the table is disabled or no range matches the operation
    //    and size.
    //  - For a match:
    //      - Good on success within the limit (inclusive)
    //      - otherwise Bad.
    [[nodiscard]] ELatencySliResult Classify(
        NProto::TLatencySli::EOperation operation,
        ui64 bytes,
        TDuration elapsed,
        bool failed) const;

    // Return the serialized text representation of this table.
    [[nodiscard]] TString Serialize() const;

    // Return the CityHash128 of the serialized table as "city128-v1:<a>:<b>",
    // where a and b are the two unsigned 64-bit words in decimal.
    [[nodiscard]] TString GetFingerprint() const;

    // Parse a serialized table. Return nullptr if the input is invalid.
    [[nodiscard]] static TLatencySliTablePtr Deserialize(TStringBuf value);

private:
    TLatencySliTable(bool enabled, TOperationThresholds&& thresholds);

    [[nodiscard]] static const TLatencySliTablePtr& GetEmptyTable(bool enabled);
};

////////////////////////////////////////////////////////////////////////////////

class TLatencySliConfig: private TNonCopyable
{
private:
    static constexpr size_t MediaKindCount =
        NCloud::NProto::EStorageMediaKind_ARRAYSIZE;
    using TGroupedThresholds =
        std::array<TLatencySliTable::TOperationThresholds, MediaKindCount>;

    // Original input, including rows omitted from the validated tables.
    const NProto::TLatencySliConfig Config;
    std::array<TLatencySliTablePtr, MediaKindCount> Tables;
    TVector<TString> ValidationErrors;

public:
    TLatencySliConfig() = default;
    explicit TLatencySliConfig(NProto::TLatencySliConfig config);

    // Return the original input, including rows excluded from the tables.
    [[nodiscard]] const NProto::TLatencySliConfig& GetConfigProto() const;
    [[nodiscard]] bool GetEnabled() const;

    // Return the table for this media kind, or an empty table with the config's
    // Enabled flag. Copy the pointer to keep the table alive independently.
    [[nodiscard]] const TLatencySliTablePtr& GetTable(
        NCloud::NProto::EStorageMediaKind mediaKind) const;

    [[nodiscard]] const TVector<TString>& GetValidationErrors() const;

private:
    [[nodiscard]] TGroupedThresholds GroupThresholdsByMediaKind();
};

}   // namespace NCloud::NBlockStore
