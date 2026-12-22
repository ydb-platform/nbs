#include "fiber_shard.h"

#include <cloud/fastshard/libs/fiber/testlib/silk_env.h>

#include <cloud/storage/core/libs/common/error.h>

#include <silk/fibers/event.h>

#include <gtest/gtest.h>

#include <atomic>
#include <memory>

using namespace NCloud;
using namespace NCloud::NFastShard;

namespace {

////////////////////////////////////////////////////////////////////////////////

[[maybe_unused]] auto* const gEnv =
    ::testing::AddGlobalTestEnvironment(MakeSilkTestEnv());

////////////////////////////////////////////////////////////////////////////////

struct TTestShardImpl
{
    //
    // If set, the requests wait for ReleaseRequests.
    //

    bool BlockRequests = false;
    silk::FiberEvent RequestStarted;
    silk::FiberEvent ReleaseRequests;

    silk::FiberEvent CleanupStopped;
    std::atomic<bool> CleanupExited = false;
    std::atomic<ui32> TearDownCount = 0;

#define TEST_SHARD_IMPL_METHOD(name, ns, ...)                                  \
    ns::T##name##Response name(ns::T##name##Request request)                   \
    {                                                                          \
        Y_UNUSED(request);                                                     \
        HandleRequest();                                                       \
        return {};                                                             \
    }                                                                          \
    // TEST_SHARD_IMPL_METHOD

    FAST_SHARD_PUBLIC_METHODS(TEST_SHARD_IMPL_METHOD, NFileStore::NProto)

#undef TEST_SHARD_IMPL_METHOD

    void HandleRequest()
    {
        if (BlockRequests) {
            RequestStarted.set();
            ReleaseRequests.wait();
        }
    }

    NCloud::NProto::TError Init()
    {
        return {};
    }

    NCloud::NProto::TError Format()
    {
        return {};
    }

    void TearDown()
    {
        ++TearDownCount;
    }

    void RunCleanup()
    {
        CleanupStopped.wait();
        CleanupExited = true;
    }

    void StopCleanup()
    {
        CleanupStopped.set();
    }

    NCloud::NProto::TError CollectStats(TFileSystemShardStats* stats)
    {
        Y_UNUSED(stats);
        return {};
    }

    NCloud::NProto::TError CollectBasicStats(TFileSystemShardStats* stats)
    {
        Y_UNUSED(stats);
        return {};
    }

    void DumpLayoutHtml(IOutputStream& out) const
    {
        Y_UNUSED(out);
    }

    void DumpLayoutJson(IOutputStream& out) const
    {
        Y_UNUSED(out);
    }

    NCloud::NProto::TError ValidateConfigUpdate(
        const NCloud::NProto::NFastShard::TFastShardConfig& oldConfig,
        const NCloud::NProto::NFastShard::TFastShardConfig& newConfig) const
    {
        Y_UNUSED(oldConfig, newConfig);
        return {};
    }
};

using TTestShard = TFiberShard<TTestShardImpl>;

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TEST(FiberShardTest, RejectsRequestsAfterTearDown)
{
    auto impl = std::make_shared<TTestShardImpl>();
    TTestShard shard(impl);

    auto error = shard.Init().GetValueSync();
    ASSERT_EQ(S_OK, error.GetCode()) << FormatError(error);

    error = shard.TearDown().GetValueSync();
    EXPECT_EQ(S_OK, error.GetCode());

    EXPECT_EQ(1U, impl->TearDownCount.load());
    EXPECT_TRUE(impl->CleanupExited.load());

    auto response = shard.GetNodeAttr({}).GetValueSync();
    EXPECT_EQ(E_REJECTED, response.GetError().GetCode());

    TFileSystemShardStats stats;
    error = shard.CollectStats(&stats).GetValueSync();
    EXPECT_EQ(E_REJECTED, error.GetCode());

    error = shard.Init().GetValueSync();
    EXPECT_EQ(E_REJECTED, error.GetCode());

    error = shard.Format().GetValueSync();
    EXPECT_EQ(E_REJECTED, error.GetCode());
}

TEST(FiberShardTest, TearsDownOnce)
{
    auto impl = std::make_shared<TTestShardImpl>();

    {
        TTestShard shard(impl);
        auto teardown1 = shard.TearDown();
        auto teardown2 = shard.TearDown();

        auto error = teardown1.GetValueSync();
        EXPECT_EQ(S_OK, error.GetCode());
        error = teardown2.GetValueSync();
        EXPECT_EQ(S_OK, error.GetCode());
    }

    EXPECT_EQ(1U, impl->TearDownCount.load());
}

TEST(FiberShardTest, TearDownWaitsForInflightRequests)
{
    auto impl = std::make_shared<TTestShardImpl>();
    impl->BlockRequests = true;
    TTestShard shard(impl);

    auto future = shard.GetNodeAttr({});
    impl->RequestStarted.wait();

    //
    // Both calls wait for the request: the first one drains it, the second
    // one waits for the first one.
    //

    auto teardown1 = shard.TearDown();

    //
    // TearDown stops the cleanup right after it starts draining.
    //

    impl->CleanupStopped.wait();

    auto teardown2 = shard.TearDown();

    future.Wait(TDuration::Seconds(1));
    EXPECT_FALSE(future.HasValue());
    EXPECT_FALSE(teardown1.HasValue());
    EXPECT_FALSE(teardown2.HasValue());

    impl->ReleaseRequests.set();

    future.Wait(TDuration::Seconds(1));
    EXPECT_TRUE(future.HasValue());
    EXPECT_EQ(S_OK, future.GetValue().GetError().GetCode());
    auto error = teardown1.GetValueSync();
    EXPECT_EQ(S_OK, error.GetCode());
    error = teardown2.GetValueSync();
    EXPECT_EQ(S_OK, error.GetCode());
    EXPECT_EQ(1U, impl->TearDownCount.load());
}
