#include "silk_env.h"

#include "crash_dumper.h"

#include <silk/fibers/fiber.h>
#include <silk/util/init.h>

#include <gtest/gtest.h>

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

class TSilkEnv: public ::testing::Environment
{
public:
    void SetUp() override
    {
        //
        // The dumper must be installed before the scheduler spawns its
        // threads: it forks the dumper process here, and a pre-thread
        // fork produces a clean single-threaded child.
        //
        // gtest sets global environments up once per run, except with
        // --gtest_repeat=-1 or --gtest_recreate_environments_when_repeating;
        // repeated installs do nothing.
        //

        InstallCrashDumper();

        silk::initialize();
        silk::FiberScheduler::initialize();
    }

    void TearDown() override
    {
        silk::FiberScheduler::destroy();
        silk::destroy();
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

::testing::Environment* MakeSilkTestEnv()
{
    return new TSilkEnv;
}

}   // namespace NCloud::NFastShard
