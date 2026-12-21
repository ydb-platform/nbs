#pragma once

#include <util/system/types.h>

namespace NCloud::NBlockStore::NStorage::NPartition {

// Scales a threshold defined per allocation unit to the whole disk.
ui64 CalculatePerDiskThreshold(
    ui64 blocksCount,
    ui32 blockSize, ui64 allocationUnit, ui64 perUnitThreshold);

}   // namespace NCloud::NBlockStore::NStorage::NPartition
