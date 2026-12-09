#include "cpu_topology.h"

#include <library/cpp/testing/unittest/registar.h>

#include <util/folder/path.h>
#include <util/folder/tempdir.h>
#include <util/generic/algorithm.h>
#include <util/stream/file.h>
#include <util/string/cast.h>

namespace NCloud {

namespace {

////////////////////////////////////////////////////////////////////////////////

// Builds a host where the hyper-threads of the core `c` of the socket `s` are
// the CPUs `s * coresPerSocket + c` and the same plus the total core count.
// Every socket is one NUMA node.
TVector<TCpuInfo> MakeTopology(
    ui32 socketCount,
    ui32 coresPerSocket,
    ui32 threadsPerCore)
{
    const ui32 coreCount = socketCount * coresPerSocket;

    TVector<TCpuInfo> topology;
    for (ui32 thread = 0; thread < threadsPerCore; ++thread) {
        for (ui32 socket = 0; socket < socketCount; ++socket) {
            for (ui32 core = 0; core < coresPerSocket; ++core) {
                topology.push_back({
                    .CpuId =
                        thread * coreCount + socket * coresPerSocket + core,
                    .PackageId = socket,
                    .CoreId = core,
                    .NumaNodeId = socket,
                });
            }
        }
    }

    return topology;
}

TVector<ui32> AllCpus(const TVector<TCpuInfo>& topology)
{
    TVector<ui32> cpus;
    for (const auto& info: topology) {
        cpus.push_back(info.CpuId);
    }
    return cpus;
}

TVector<ui32> Without(TVector<ui32> cpus, ui32 cpu)
{
    EraseIf(cpus, [=] (ui32 c) { return c == cpu; });
    return cpus;
}

void AddCpu(
    const TFsPath& root,
    ui32 cpu,
    const TString& packageId,
    const TString& coreId,
    const TString& nodeName)
{
    const TFsPath cpuDir = root / "cpu" / ("cpu" + ToString(cpu));
    (cpuDir / "topology").MkDirs();

    if (packageId) {
        TOFStream(cpuDir / "topology" / "physical_package_id")
            .Write(packageId + "\n");
    }
    if (coreId) {
        TOFStream(cpuDir / "topology" / "core_id").Write(coreId + "\n");
    }
    if (nodeName) {
        (cpuDir / nodeName).MkDirs();
    }
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TCpuTopologyTest)
{
    Y_UNIT_TEST(ShouldSelectLowestCoresOfFirstNode)
    {
        const auto topology = MakeTopology(2, 16, 2);

        const auto cpus =
            SelectCpusOnSingleNumaNode(topology, AllCpus(topology), 8);

        const TVector<ui32> expected =
            {0, 1, 2, 3, 4, 5, 6, 7, 32, 33, 34, 35, 36, 37, 38, 39};
        UNIT_ASSERT_VALUES_EQUAL(expected, cpus);
    }

    Y_UNIT_TEST(ShouldSkipCoreWithMissingHyperThread)
    {
        const auto topology = MakeTopology(2, 16, 2);

        //
        // Remove CPU 34: the second hyper-thread of the core 2 of the socket 0
        //

        const auto cpus = SelectCpusOnSingleNumaNode(
            topology,
            Without(AllCpus(topology), 34),
            8);

        const TVector<ui32> expected =
            {0, 1, 3, 4, 5, 6, 7, 8, 32, 33, 35, 36, 37, 38, 39, 40};
        UNIT_ASSERT_VALUES_EQUAL(expected, cpus);
    }

    Y_UNIT_TEST(ShouldSelectNextNodeIfFirstHasNotEnoughCores)
    {
        const auto topology = MakeTopology(2, 8, 2);

        const auto cpus = SelectCpusOnSingleNumaNode(
            topology,
            Without(AllCpus(topology), 0),
            8);

        const TVector<ui32> expected =
            {8, 9, 10, 11, 12, 13, 14, 15, 24, 25, 26, 27, 28, 29, 30, 31};
        UNIT_ASSERT_VALUES_EQUAL(expected, cpus);
    }

    Y_UNIT_TEST(ShouldNotSpreadCoresOverNodes)
    {
        const auto topology = MakeTopology(4, 4, 2);

        const auto cpus =
            SelectCpusOnSingleNumaNode(topology, AllCpus(topology), 8);

        UNIT_ASSERT_VALUES_EQUAL(TVector<ui32>(), cpus);
    }

    Y_UNIT_TEST(ShouldSelectCoresWithoutHyperThreads)
    {
        const auto topology = MakeTopology(1, 16, 1);

        const auto cpus =
            SelectCpusOnSingleNumaNode(topology, AllCpus(topology), 8);

        const TVector<ui32> expected = {0, 1, 2, 3, 4, 5, 6, 7};
        UNIT_ASSERT_VALUES_EQUAL(expected, cpus);
    }

    Y_UNIT_TEST(ShouldSelectNothingWithoutTopologyOrCores)
    {
        const auto topology = MakeTopology(1, 16, 2);

        UNIT_ASSERT_VALUES_EQUAL(
            TVector<ui32>(),
            SelectCpusOnSingleNumaNode({}, AllCpus(topology), 8));
        UNIT_ASSERT_VALUES_EQUAL(
            TVector<ui32>(),
            SelectCpusOnSingleNumaNode(topology, {}, 8));
        UNIT_ASSERT_VALUES_EQUAL(
            TVector<ui32>(),
            SelectCpusOnSingleNumaNode(topology, AllCpus(topology), 0));
    }

    Y_UNIT_TEST(ShouldReadTopologyFromSysfs)
    {
        TTempDir dir;
        const TFsPath root = dir.Path();

        AddCpu(root, 10, "1", "2", "node1");
        AddCpu(root, 2, "0", "5", "node0");

        //
        // Add CPUs with no socket, no core and no NUMA node: they are skipped
        //

        AddCpu(root, 3, "-1", "5", "node0");
        AddCpu(root, 4, "0", "", "node0");
        AddCpu(root, 5, "0", "6", "");

        //
        // Add directories that are not CPUs
        //

        (root / "cpu" / "cpufreq").MkDirs();
        (root / "cpu" / "cpuidle").MkDirs();

        const auto [topology, error] = ReadCpuTopology(root.GetPath());

        UNIT_ASSERT_C(!HasError(error), FormatError(error));
        UNIT_ASSERT_VALUES_EQUAL(2, topology.size());

        UNIT_ASSERT_VALUES_EQUAL(2, topology[0].CpuId);
        UNIT_ASSERT_VALUES_EQUAL(0, topology[0].PackageId);
        UNIT_ASSERT_VALUES_EQUAL(5, topology[0].CoreId);
        UNIT_ASSERT_VALUES_EQUAL(0, topology[0].NumaNodeId);

        UNIT_ASSERT_VALUES_EQUAL(10, topology[1].CpuId);
        UNIT_ASSERT_VALUES_EQUAL(1, topology[1].PackageId);
        UNIT_ASSERT_VALUES_EQUAL(2, topology[1].CoreId);
        UNIT_ASSERT_VALUES_EQUAL(1, topology[1].NumaNodeId);
    }

    Y_UNIT_TEST(ShouldReturnErrorWithoutSysfs)
    {
        TTempDir dir;

        const auto [topology, error] = ReadCpuTopology(dir.Path().GetPath());

        UNIT_ASSERT_VALUES_EQUAL_C(
            E_NOT_FOUND,
            error.GetCode(),
            FormatError(error));
        UNIT_ASSERT_VALUES_EQUAL(0, topology.size());
    }

    Y_UNIT_TEST(ShouldReturnErrorIfSysfsCannotBeRead)
    {
        TTempDir dir;
        const TFsPath root = dir.Path();
        AddCpu(root, 0, "0", "0", "node0");

        //
        // A directory in place of a file cannot be read
        //

        const TFsPath coreId = root / "cpu" / "cpu1" / "topology" / "core_id";
        coreId.MkDirs();

        const auto [topology, error] = ReadCpuTopology(root.GetPath());

        UNIT_ASSERT(HasError(error));
        UNIT_ASSERT_VALUES_EQUAL(0, topology.size());
    }
}

}   // namespace NCloud
