#include "cpu_topology.h"

#include <util/folder/path.h>
#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>
#include <util/generic/map.h>
#include <util/generic/maybe.h>
#include <util/generic/strbuf.h>
#include <util/stream/file.h>
#include <util/string/builder.h>
#include <util/string/cast.h>
#include <util/string/strip.h>

#include <utility>

#ifdef _linux_
#include <sched.h>
#endif

namespace NCloud {

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TCore
{
    TVector<ui32> Cpus;
    bool Allowed = true;
};

////////////////////////////////////////////////////////////////////////////////

TMaybe<ui32> ParseIdWithPrefix(TStringBuf name, TStringBuf prefix)
{
    ui32 id = 0;
    if (name.SkipPrefix(prefix) && TryFromString(name, id)) {
        return id;
    }

    return Nothing();
}

TMaybe<ui32> ReadId(const TFsPath& path)
{
    if (!path.Exists()) {
        return Nothing();
    }

    ui32 id = 0;
    if (TryFromString(StripString(TFileInput(path).ReadAll()), id)) {
        return id;
    }

    return Nothing();
}

TMaybe<ui32> FindNumaNodeId(const TVector<TString>& cpuDirEntries)
{
    for (const auto& entry: cpuDirEntries) {
        if (auto id = ParseIdWithPrefix(entry, "node")) {
            return id;
        }
    }

    return Nothing();
}

TVector<TCpuInfo> DoReadCpuTopology(const TFsPath& cpuRoot)
{
    TVector<TString> names;
    cpuRoot.ListNames(names);

    TVector<TCpuInfo> topology;
    for (const auto& name: names) {
        const auto cpuId = ParseIdWithPrefix(name, "cpu");
        if (!cpuId) {
            continue;
        }

        const TFsPath cpuDir = cpuRoot / name;
        if (!cpuDir.IsDirectory()) {
            continue;
        }

        //
        // Find the NUMA node by the "nodeN" link in the CPU directory: this
        // needs no parsing of the CPU lists
        //

        TVector<TString> entries;
        cpuDir.ListNames(entries);

        const auto packageId =
            ReadId(cpuDir / "topology" / "physical_package_id");
        const auto coreId = ReadId(cpuDir / "topology" / "core_id");
        const auto numaNodeId = FindNumaNodeId(entries);

        if (!packageId || !coreId || !numaNodeId) {
            continue;
        }

        topology.push_back({
            .CpuId = *cpuId,
            .PackageId = *packageId,
            .CoreId = *coreId,
            .NumaNodeId = *numaNodeId,
        });
    }

    SortBy(topology, [] (const TCpuInfo& info) { return info.CpuId; });
    return topology;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

#ifdef _linux_

TVector<ui32> GetCurrentThreadCpus()
{
    cpu_set_t mask;
    CPU_ZERO(&mask);

    if (sched_getaffinity(0, sizeof(mask), &mask) != 0) {
        return {};
    }

    TVector<ui32> cpus;
    for (ui32 cpu = 0; cpu < CPU_SETSIZE; ++cpu) {
        if (CPU_ISSET(cpu, &mask)) {
            cpus.push_back(cpu);
        }
    }

    return cpus;
}

#else

TVector<ui32> GetCurrentThreadCpus()
{
    return {};
}

#endif

TResultOrError<TVector<TCpuInfo>> ReadCpuTopology(const TString& sysfsRoot)
{
    const TFsPath cpuRoot = TFsPath(sysfsRoot) / "cpu";
    if (!cpuRoot.IsDirectory()) {
        return MakeError(
            E_NOT_FOUND,
            TStringBuilder() << "no directory " << cpuRoot.GetPath().Quote());
    }

    return SafeExecute<TResultOrError<TVector<TCpuInfo>>>([&] {
        return DoReadCpuTopology(cpuRoot);
    });
}

TVector<ui32> SelectCpusOnSingleNumaNode(
    const TVector<TCpuInfo>& topology,
    const TVector<ui32>& allowedCpus,
    ui32 coreCount)
{
    if (!coreCount) {
        return {};
    }

    const THashSet<ui32> allowed(allowedCpus.begin(), allowedCpus.end());

    //
    // Group the CPUs by the NUMA node and the socket first and by the core
    // second. The maps are ordered, so the first node and the lowest core ids
    // come first
    //

    using TNodeKey = std::pair<ui32, ui32>;
    TMap<TNodeKey, TMap<ui32, TCore>> nodes;

    for (const auto& info: topology) {
        auto& core = nodes[{info.NumaNodeId, info.PackageId}][info.CoreId];
        core.Cpus.push_back(info.CpuId);
        if (!allowed.contains(info.CpuId)) {
            core.Allowed = false;
        }
    }

    for (const auto& [key, cores]: nodes) {
        TVector<ui32> cpus;
        ui32 selected = 0;

        for (const auto& [coreId, core]: cores) {
            if (!core.Allowed) {
                continue;
            }

            cpus.insert(cpus.end(), core.Cpus.begin(), core.Cpus.end());
            if (++selected == coreCount) {
                Sort(cpus);
                return cpus;
            }
        }
    }

    return {};
}

}   // namespace NCloud
