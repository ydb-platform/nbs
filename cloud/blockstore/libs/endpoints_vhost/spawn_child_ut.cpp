#include "spawn_child.h"

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/string.h>
#include <util/stream/file.h>
#include <util/system/file.h>

namespace NCloud::NBlockStore::NServer {

namespace {

////////////////////////////////////////////////////////////////////////////////

TString ReadAll(TFileHandle& handle)
{
    return TUnbufferedFileInput(TFile(handle.Release())).ReadAll();
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace

Y_UNIT_TEST_SUITE(TSpawnChildTest)
{
    Y_UNIT_TEST(ShouldSpawnProcessAndPassArgs)
    {
        auto child = SpawnChild("/bin/echo", {"arg1", "arg2"});

        UNIT_ASSERT_VALUES_EQUAL(S_OK, child.Wait().GetCode());

        UNIT_ASSERT_VALUES_EQUAL("arg1 arg2\n", ReadAll(child.StdOut));
        UNIT_ASSERT_VALUES_EQUAL(TString {}, ReadAll(child.StdErr));
    }

    Y_UNIT_TEST(ShouldResolveBinaryPathThroughPath)
    {
        auto child = SpawnChild("echo", {"arg1"});

        UNIT_ASSERT_VALUES_EQUAL(S_OK, child.Wait().GetCode());

        UNIT_ASSERT_VALUES_EQUAL("arg1\n", ReadAll(child.StdOut));
    }

    Y_UNIT_TEST(ShouldExitWith127WhenExecFails)
    {
        auto child = SpawnChild("/nonexistent/binary", {});

        UNIT_ASSERT_VALUES_EQUAL(
            MAKE_SYSTEM_ERROR(127),
            child.Wait().GetCode());

        const TString err = ReadAll(child.StdErr);
        UNIT_ASSERT_STRING_CONTAINS(err, "\"priority\":3");
        UNIT_ASSERT_STRING_CONTAINS(err, "Process was not created: errno=");
    }
}

}   // namespace NCloud::NBlockStore::NServer
