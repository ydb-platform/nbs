#pragma once

#include <util/datetime/base.h>
#include <util/system/types.h>

#include <bitset>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

constexpr TDuration ForcedCompactionHistoryDuration = TDuration::Days(1);

enum class ECompactionOption: size_t
{
    Full,            // non-incremental compaction
    Forced,          // compaction initiated externally
    ForceMixedBlocksCountCompaction,   // write result blobs to merged channels
    MaxFieldNumber,
};

constexpr size_t ToBit(ECompactionOption option)
{
    return static_cast<size_t>(option);
}

using TCompactionOptions =
    std::bitset<ToBit(ECompactionOption::MaxFieldNumber)>;

}   // namespace NCloud::NBlockStore::NStorage
