#include "compaction_thresholds.h"

#include <util/generic/algorithm.h>
#include <util/generic/ymath.h>

namespace NCloud::NBlockStore::NStorage::NPartition {

// Scales a threshold defined per allocation unit to the whole disk.
ui64 CalculatePerDiskThreshold(
    ui64 blocksCount,
    ui32 blockSize, ui64 allocationUnit, ui64 perUnitThreshold)
{
    const ui64 allocationUnitBlocks = Max<ui64>(1, allocationUnit / blockSize);
    const ui64 whole = blocksCount / allocationUnitBlocks;
    const ui64 remainder = blocksCount % allocationUnitBlocks;

    return whole * perUnitThreshold +
           CeilDiv(remainder * perUnitThreshold, allocationUnitBlocks);
}

}   // namespace NCloud::NBlockStore::NStorage::NPartition
