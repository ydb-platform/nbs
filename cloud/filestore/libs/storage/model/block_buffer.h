#pragma once

#include "public.h"

#include <cloud/storage/core/libs/common/byte_range.h>
#include <cloud/storage/core/libs/common/verify.h>

#include <util/generic/strbuf.h>
#include <util/generic/string.h>

#include <contrib/ydb/library/actors/util/rc_buf.h>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

struct IBlockBuffer
{
    virtual ~IBlockBuffer() = default;

    [[nodiscard]] virtual TStringBuf GetUnalignedHead() const = 0;
    [[nodiscard]] virtual TStringBuf GetBlock(size_t index) const = 0;
    [[nodiscard]] virtual TStringBuf GetUnalignedTail() const = 0;
    virtual void SetBlock(size_t index, TStringBuf block) = 0;
    virtual void ClearBlock(size_t index) = 0;
};

////////////////////////////////////////////////////////////////////////////////

IBlockBufferPtr CreateBlockBuffer(TByteRange byteRange);
IBlockBufferPtr CreateBlockBuffer(TByteRange byteRange, TString buffer);
IBlockBufferPtr CreateBlockBuffer(TByteRange byteRange, TRcBuf buffer);
IBlockBufferPtr CreateLazyBlockBuffer(TByteRange byteRange);

////////////////////////////////////////////////////////////////////////////////

template <typename TBuffer>
TBuffer CreateBuffer(size_t size, IRcBufAllocator* allocator);

template <>
inline TString CreateBuffer<TString>(size_t size, IRcBufAllocator* allocator)
{
    Y_UNUSED(allocator);
    return TString::Uninitialized(size);
}

template <>
inline TRcBuf CreateBuffer<TRcBuf>(size_t size, IRcBufAllocator* allocator)
{
    if (!allocator) {
        allocator = GetDefaultRcBufAllocator();
    }
    return allocator->AllocRcBuf(size, 0, 0);
}

////////////////////////////////////////////////////////////////////////////////

template <typename TBuffer>
TBuffer CopyFileData(
    const TString& logTag,
    const TByteRange origin,
    const TByteRange aligned,
    const ui64 fileSize,
    IBlockBuffer& buffer,
    IRcBufAllocator* allocator = nullptr)
{
    const auto end = Min(fileSize, origin.End());
    if (end <= origin.Offset) {
        return {};
    }

    auto out = CreateBuffer<TBuffer>(end - origin.Offset, allocator);
    char* outPtr = out.Detach();

    ui32 i = 0;

    // processing unaligned head
    if (origin.Offset > aligned.Offset) {
        const auto block = buffer.GetBlock(i);
        const auto shift = origin.Offset - aligned.Offset;
        const auto sz = Min(block.size() - shift, out.size());
        STORAGE_VERIFY(
            outPtr + sz <= out.end(),
            TWellKnownEntityTypes::FILESYSTEM,
            logTag);
        memcpy(outPtr, block.data() + shift, sz);
        outPtr += sz;

        ++i;
    }

    while (i < aligned.BlockCount()) {
        const auto block = buffer.GetBlock(i);
        // Min needed to properly process unaligned tail
        const auto len = Min<ui64>(out.end() - outPtr, block.size());
        if (!len) {
            // origin.End() is greater than fileSize
            break;
        }
        memcpy(outPtr, block.data(), len);
        outPtr += len;

        ++i;
    }

    return out;
}

}   // namespace NCloud::NFileStore::NStorage
