#include "bootstrap.h"

#include <cloud/filestore/libs/endpoint_vhost/config.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/yexception.h>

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
            ResolvePersistentStateDirectoryPath(TVhostServiceConfig(proto)));
    }

    Y_UNIT_TEST(ShouldUseOnlyPersistentStateDirectoryPath)
    {
        NProto::TVhostServiceConfig proto;
        proto.SetPersistentStateDirectoryPath("/state");

        UNIT_ASSERT_VALUES_EQUAL(
            "/state",
            ResolvePersistentStateDirectoryPath(TVhostServiceConfig(proto)));
    }

    Y_UNIT_TEST(ShouldFallBackToLegacyPaths)
    {
        NProto::TVhostServiceConfig proto;
        proto.SetHandleOpsQueuePath("/legacy");
        proto.SetWriteBackCachePath("/legacy");
        proto.SetDirectoryHandlesStoragePath("/legacy");

        UNIT_ASSERT_VALUES_EQUAL(
            "/legacy",
            ResolvePersistentStateDirectoryPath(TVhostServiceConfig(proto)));
    }

    Y_UNIT_TEST(ShouldFallBackToPartialLegacyPaths)
    {
        NProto::TVhostServiceConfig proto;
        proto.SetDirectoryHandlesStoragePath("/legacy");

        UNIT_ASSERT_VALUES_EQUAL(
            "/legacy",
            ResolvePersistentStateDirectoryPath(TVhostServiceConfig(proto)));
    }

    Y_UNIT_TEST(ShouldRejectConflictingLegacyPaths)
    {
        NProto::TVhostServiceConfig proto;
        proto.SetHandleOpsQueuePath("/queue");
        proto.SetWriteBackCachePath("/cache");
        proto.SetDirectoryHandlesStoragePath("/directory-handles");

        UNIT_ASSERT_EXCEPTION_CONTAINS(
            ResolvePersistentStateDirectoryPath(TVhostServiceConfig(proto)),
            yexception,
            "Persistent state paths differ: PersistentStateDirectoryPath=\"\", "
            "HandleOpsQueuePath=\"/queue\", WriteBackCachePath=\"/cache\", "
            "DirectoryHandlesStoragePath=\"/directory-handles\"");
    }

    Y_UNIT_TEST(ShouldReturnEmptyPathIfNothingIsConfigured)
    {
        const TVhostServiceConfig config(NProto::TVhostServiceConfig{});
        UNIT_ASSERT(ResolvePersistentStateDirectoryPath(config).empty());
    }
}

}   // namespace NCloud::NFileStore::NDaemon
