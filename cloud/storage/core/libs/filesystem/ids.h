#pragma once

#include <util/generic/ylimits.h>
#include <util/system/types.h>
#include <util/system/yassert.h>

#include <climits>

namespace NCloud::NFileSystem {

////////////////////////////////////////////////////////////////////////////////

constexpr ui64 RootNodeId = 1;

////////////////////////////////////////////////////////////////////////////////

// TODO(#8241): drop 7th byte protection
constexpr ui64 MaxOneByteShardCount = Max<ui8>();

namespace NPrivate {

constexpr ui64 SeventhByteMask = static_cast<ui64>(Max<ui8>()) << (6U * 8U);

constexpr ui32 IdBitsCount = 48;
constexpr ui64 IdMask = Max<ui64>() >> (64 - IdBitsCount);

// It is assumed that two most significant bytes are equal to zero
constexpr ui32 SwapTwoLeastSignificantBytes(ui32 shardNo)
{
    ui32 leastSignificantByte = (shardNo & 0xff);
    shardNo >>= CHAR_BIT;
    return shardNo | (leastSignificantByte << CHAR_BIT);
}

}   // namespace NPrivate

constexpr ui64 ShardedId(ui64 id, ui32 shardNo)
{
    // Historically, shardNo occupied only the 8th byte.
    // To place the second byte of shardNo into the 7th byte of the
    // resulting id, we need to swap the 7th and 8th bytes.
    shardNo = NPrivate::SwapTwoLeastSignificantBytes(shardNo);
    Y_DEBUG_ABORT_UNLESS(shardNo < (1UL << (64 - NPrivate::IdBitsCount)));
    return (static_cast<ui64>(shardNo) << NPrivate::IdBitsCount) |
           (NPrivate::IdMask & id);
}

constexpr ui32 ExtractShardNo(ui64 id)
{
    ui32 shardNo = static_cast<ui32>(id >> NPrivate::IdBitsCount);
    shardNo = NPrivate::SwapTwoLeastSignificantBytes(shardNo);

    return shardNo;
}

inline bool IsSeventhByteUsed(ui64 id)
{
    return (id & NPrivate::SeventhByteMask) != 0;
}

}   // namespace NCloud::NFileSystem
