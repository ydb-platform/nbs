#pragma once

#include "error.h"

#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/system/types.h>

namespace NCloud {

////////////////////////////////////////////////////////////////////////////////

struct TCpuInfo
{
    ui32 CpuId = 0;
    ui32 PackageId = 0;
    ui32 CoreId = 0;
    ui32 NumaNodeId = 0;
};

////////////////////////////////////////////////////////////////////////////////

// Returns the CPUs the calling thread can run on, in ascending order.
TVector<ui32> GetCurrentThreadCpus();

// Reads the socket, the core and the NUMA node of every CPU from sysfs.
// Skips a CPU when one of these values is not known. The result is sorted by
// the CPU id. Returns an error if sysfs cannot be read.
TResultOrError<TVector<TCpuInfo>> ReadCpuTopology(
    const TString& sysfsRoot = "/sys/devices/system");

// Selects `coreCount` physical cores of one socket and one NUMA node. Takes a
// core only when `allowedCpus` has all its CPUs (all the hyper-threads).
// Takes the first NUMA node that has enough such cores and the cores with the
// lowest ids in it. Returns the CPUs of the selected cores in ascending
// order, or nothing when no node has enough cores.
TVector<ui32> SelectCpusOnSingleNumaNode(
    const TVector<TCpuInfo>& topology,
    const TVector<ui32>& allowedCpus,
    ui32 coreCount);

}   // namespace NCloud
