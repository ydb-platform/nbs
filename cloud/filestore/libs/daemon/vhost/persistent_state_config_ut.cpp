#include "persistent_state_config.h"

#include <cloud/filestore/libs/endpoint_vhost/config.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NFileStore::NDaemon {

////////////////////////////////////////////////////////////////////////////////

using NVhost::TVhostServiceConfig;

Y_UNIT_TEST_SUITE(TPersistentStateConfigTest)
{
    Y_UNIT_TEST(ShouldUseMatchingPersistentStatePaths)
    {
        NProto::TVhostServiceConfig proto;
        proto.SetPersistentStateDirectoryPath("/state");
        proto.SetHandleOpsQueuePath("/state");
        proto.SetWriteBackCachePath("/state");
        proto.SetDirectoryHandlesStoragePath("/state");

        UNIT_ASSERT_VALUES_EQUAL(
            "/state",
            ResolvePersistentStateDirectoryPath(TVhostServiceConfig(proto))
                .GetResult());
    }

    Y_UNIT_TEST(ShouldUseUnifiedPathWithMatchingPartialLegacyPaths)
    {
        NProto::TVhostServiceConfig proto;
        proto.SetPersistentStateDirectoryPath("/state");
        proto.SetHandleOpsQueuePath("/state");

        const auto result =
            ResolvePersistentStateDirectoryPath(TVhostServiceConfig(proto));
        UNIT_ASSERT(!HasError(result));
        UNIT_ASSERT_VALUES_EQUAL("/state", result.GetResult());
    }

    Y_UNIT_TEST(ShouldRejectUnifiedPathConflictingWithLegacyPath)
    {
        NProto::TVhostServiceConfig proto;
        proto.SetPersistentStateDirectoryPath("/new");
        proto.SetHandleOpsQueuePath("/old");

        const auto result =
            ResolvePersistentStateDirectoryPath(TVhostServiceConfig(proto));
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, result.GetError().GetCode());
    }

    Y_UNIT_TEST(ShouldUseOnlyPersistentStateDirectoryPath)
    {
        NProto::TVhostServiceConfig proto;
        proto.SetPersistentStateDirectoryPath("/state");

        UNIT_ASSERT_VALUES_EQUAL(
            "/state",
            ResolvePersistentStateDirectoryPath(TVhostServiceConfig(proto))
                .GetResult());
    }

    Y_UNIT_TEST(ShouldFallBackToLegacyPaths)
    {
        NProto::TVhostServiceConfig proto;
        proto.SetHandleOpsQueuePath("/legacy");
        proto.SetWriteBackCachePath("/legacy");
        proto.SetDirectoryHandlesStoragePath("/legacy");

        UNIT_ASSERT_VALUES_EQUAL(
            "/legacy",
            ResolvePersistentStateDirectoryPath(TVhostServiceConfig(proto))
                .GetResult());
    }

    Y_UNIT_TEST(ShouldFallBackToPartialLegacyPaths)
    {
        NProto::TVhostServiceConfig proto;
        proto.SetDirectoryHandlesStoragePath("/legacy");

        UNIT_ASSERT_VALUES_EQUAL(
            "/legacy",
            ResolvePersistentStateDirectoryPath(TVhostServiceConfig(proto))
                .GetResult());
    }

    Y_UNIT_TEST(ShouldRejectConflictingLegacyPaths)
    {
        NProto::TVhostServiceConfig proto;
        proto.SetHandleOpsQueuePath("/queue");
        proto.SetWriteBackCachePath("/cache");
        proto.SetDirectoryHandlesStoragePath("/directory-handles");

        const auto result =
            ResolvePersistentStateDirectoryPath(TVhostServiceConfig(proto));
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, result.GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            "Persistent state paths differ: PersistentStateDirectoryPath=\"\", "
            "HandleOpsQueuePath=\"/queue\", WriteBackCachePath=\"/cache\", "
            "DirectoryHandlesStoragePath=\"/directory-handles\"",
            result.GetError().GetMessage());
    }

    Y_UNIT_TEST(ShouldReturnEmptyPathIfNothingIsConfigured)
    {
        const TVhostServiceConfig config(NProto::TVhostServiceConfig{});
        const auto result = ResolvePersistentStateDirectoryPath(config);
        UNIT_ASSERT(!HasError(result));
        UNIT_ASSERT(result.GetResult().empty());
    }
}

}   // namespace NCloud::NFileStore::NDaemon
