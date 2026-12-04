#pragma once

#include <contrib/ydb/core/base/blobstorage_grouptype.h>

namespace NCloud {

////////////////////////////////////////////////////////////////////////////////

// Compares encoded part size, including the on-disk header, with the effective
// VDisk threshold. groupType and crcMode must be valid; blobSize must fit in
// ui32.
inline bool IsHugeBlob(
    ui64 blobSize,
    const NKikimr::TBlobStorageGroupType& groupType,
    NKikimr::TErasureType::ECrcMode crcMode,
    ui32 hugeBlobHeaderSize,
    ui32 minHugeBlobPartSize)
{
    return groupType.MaxPartSize(crcMode, static_cast<ui32>(blobSize)) +
               hugeBlobHeaderSize >=
           minHugeBlobPartSize;
}

}   // namespace NCloud
