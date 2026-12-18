#pragma once

#include <cloud/blockstore/config/latency_sli.pb.h>

#include <util/datetime/base.h>
#include <util/generic/strbuf.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/system/types.h>

#include <memory>

namespace NCloud::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

enum class ELatencySliResult
{
    Good,
    Bad,
    Unknown
};

class TLatencySliTable;
class TLatencySliConfig;

using TLatencySliTablePtr = std::shared_ptr<const TLatencySliTable>;
using TLatencySliConfigPtr = std::shared_ptr<const TLatencySliConfig>;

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
class TLatencySliTable
{
public:
    TLatencySliTable();
    ~TLatencySliTable();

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

public:
    // Parse a serialized table. Return nullptr if the input is invalid.
    [[nodiscard]] static TLatencySliTablePtr Deserialize(TStringBuf value);

private:
    friend class TLatencySliConfig;

    struct TImpl;

    explicit TLatencySliTable(TImpl&& impl);

    // Validated thresholds for this table.
    std::unique_ptr<const TImpl> Impl;

private:
    [[nodiscard]] static const TLatencySliTablePtr& GetEmptyTable(bool enabled);
};

////////////////////////////////////////////////////////////////////////////////

class TLatencySliConfig
{
public:
    TLatencySliConfig();
    explicit TLatencySliConfig(NProto::TLatencySliConfig config);
    ~TLatencySliConfig();

    // Return the original input, including rows excluded from the tables.
    [[nodiscard]] const NProto::TLatencySliConfig& GetConfigProto() const;
    [[nodiscard]] bool GetEnabled() const;

    // Return the table for this media kind, or an empty table with the config's
    // Enabled flag. Copy the pointer to keep the table alive independently.
    [[nodiscard]] const TLatencySliTablePtr& GetTable(
        NCloud::NProto::EStorageMediaKind mediaKind) const;

    [[nodiscard]] const TVector<TString>& GetValidationErrors() const;

private:
    struct TImpl;

    // Original settings, per-media tables and validation errors.
    std::unique_ptr<const TImpl> Impl;
};

}   // namespace NCloud::NBlockStore
