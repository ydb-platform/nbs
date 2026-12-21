#pragma once

#include <contrib/ydb/core/base/blobstorage.h>

#include <util/string/builder.h>

#include <optional>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

inline bool IsOutOfSpaceError(
    std::optional<NKikimrProto::EReplyStatus> status,
    NKikimr::TStorageStatusFlags flags)
{
    // DSProxy can aggregate VDisk OUT_OF_SPACE replies into ERROR while
    // preserving the disk space flags. VDisks still accept ordinary writes at
    // LightOrange and start rejecting them at PreOrange.
    constexpr auto outOfSpaceMask =
        static_cast<NKikimrBlobStorage::EStatusFlags>(
            NKikimrBlobStorage::StatusDiskSpacePreOrange |
            NKikimrBlobStorage::StatusDiskSpaceOrange |
            NKikimrBlobStorage::StatusDiskSpaceRed |
            NKikimrBlobStorage::StatusDiskSpaceBlack);
    return status == NKikimrProto::OUT_OF_SPACE ||
           (status == NKikimrProto::ERROR && flags.Check(outOfSpaceMask));
}

inline TString GetBlobErrorRestartReason(
    TStringBuf operation,
    std::optional<NKikimrProto::EReplyStatus> status)
{
    if (status == NKikimrProto::BLOCKED) {
        return TStringBuilder()
               << "BLOCKED status from BlobStorage for " << operation;
    }
    return TStringBuilder() << "too many " << operation << " errors";
}

////////////////////////////////////////////////////////////////////////////////

class TBlobErrorCounter
{
private:
    ui32 Count = 0;

public:
    // Returns true if the tablet must restart.
    [[nodiscard]] bool RegisterError(
        std::optional<NKikimrProto::EReplyStatus> status,
        NKikimr::TStorageStatusFlags flags,
        ui32 maxErrors)
    {
        if (status == NKikimrProto::BLOCKED) {
            return true;
        }
        if (IsOutOfSpaceError(status, flags)) {
            return false;
        }
        return ++Count >= maxErrors;
    }
};

}   // namespace NCloud::NBlockStore::NStorage
