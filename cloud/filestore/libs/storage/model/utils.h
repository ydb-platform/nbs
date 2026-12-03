#pragma once

#include <cloud/storage/core/libs/filesystem/ids.h>

#include <util/generic/algorithm.h>
#include <util/generic/bitops.h>
#include <util/generic/vector.h>

#include <google/protobuf/repeated_ptr_field.h>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

using NFileSystem::ExtractShardNo;
using NFileSystem::IsSeventhByteUsed;
using NFileSystem::MaxOneByteShardCount;
using NFileSystem::ShardedId;

////////////////////////////////////////////////////////////////////////////////

inline bool IsAligned(size_t len, size_t align) noexcept
{
    Y_ASSERT(IsPowerOf2(align));
    return (len & (align - 1)) == 0;
}

template <typename T>
void RemoveByIndices(
    google::protobuf::RepeatedPtrField<T>& field,
    TVector<ui32>& indices)
{
    Sort(indices);

    int j = 0;
    for (int i = static_cast<int>(indices[0]); i < field.size(); ++i) {
        if (j < static_cast<int>(indices.size())
                && i == static_cast<int>(indices[j]))
        {
            ++j;
            continue;
        }

        field[i - j] = std::move(field[i]);
    }

    while (j) {
        field.RemoveLast();
        --j;
    }
}

}   // namespace NCloud::NFileStore::NStorage
