#include "spawn_child.h"

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/string.h>
#include <util/string/cast.h>
#include <util/system/file.h>

#include <unistd.h>

namespace NCloud::NBlockStore::NServer {

namespace {

////////////////////////////////////////////////////////////////////////////////

TString ReadAll(TFileHandle& handle)
{
    TString result;
    char buf[4096] {};

    for (;;) {
        const i32 r = handle.Read(buf, sizeof(buf));
        if (r <= 0) {
            break;
        }

        result.append(buf, r);
    }

    return result;
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace

Y_UNIT_TEST_SUITE(TSpawnChildTest)
{
    Y_UNIT_TEST(ShouldSpawnProcessAndPassArgs)
    {
        auto child = SpawnChild("/bin/echo", {"arg1", "arg2"});

        UNIT_ASSERT_VALUES_EQUAL(S_OK, child.Wait().GetCode());

        const TString expected =
            "arg1 arg2 --blockstore-service-pid=" + ToString(::getpid()) + "\n";
        UNIT_ASSERT_VALUES_EQUAL(expected, ReadAll(child.StdOut));
        UNIT_ASSERT_VALUES_EQUAL(TString {}, ReadAll(child.StdErr));
    }

    Y_UNIT_TEST(ShouldExitWith127WhenExecFails)
    {
        auto child = SpawnChild("/nonexistent/binary", {});

        UNIT_ASSERT_VALUES_EQUAL(
            MAKE_SYSTEM_ERROR(127),
            child.Wait().GetCode());

        UNIT_ASSERT_STRING_CONTAINS(
            ReadAll(child.StdErr),
            "Process was not created: ");
    }
}

}   // namespace NCloud::NBlockStore::NServer
