#include "service_ut_helpers.h"

#include <cloud/filestore/libs/storage/disk_registry_proxy/api/service.h>
#include <cloud/filestore/libs/storage/testlib/service_client.h>
#include <cloud/filestore/libs/storage/testlib/test_env.h>
#include <cloud/filestore/libs/storage/testlib/test_fast_shard.h>
#include <cloud/filestore/private/api/protos/fastshard.pb.h>
#include <cloud/filestore/private/api/protos/tablet.pb.h>

#include <cloud/fastshard/libs/filesystem/iface/fs.h>
#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <cloud/storage/core/libs/actors/helpers.h>
#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/protos/media.pb.h>

#include <contrib/ydb/library/actors/core/actor.h>
#include <contrib/ydb/library/actors/core/hfunc.h>

#include <google/protobuf/util/json_util.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>
#include <util/generic/map.h>
#include <util/generic/size_literals.h>
#include <util/string/builder.h>

#include <memory>
#include <optional>
#include <utility>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;
using namespace NCloud::NProto::NFastShard;
using namespace NKikimr;

using NProtoPrivate::TShardTopology;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui64 AllocationSize = 1_GB;
constexpr ui64 ReservedSize = 4_MB;
constexpr ui64 FastShardCapacity = AllocationSize - ReservedSize;
constexpr ui64 BlocksCount = FastShardCapacity / 4_KB;

NProto::TStorageConfig MakeTestStorageConfig()
{
    auto config = MakeStorageConfig();
    config.SetFastShardRuntimeEnabled(true);
    config.SetDirectoryCreationInShardsEnabled(true);
    config.SetFastShardAllocationSize(AllocationSize);
    config.SetFastShardReservedSize(ReservedSize);
    config.SetFastShardDevicePoolName("pool");
    config.SetSizeToNodesRatio(1_MB);
    config.SetAutomaticShardCreationEnabled(true);
    config.SetShardAllocationUnit(1_GB);
    config.SetMinShardCount(3);
    config.SetMinFastShardCount(2);
    config.SetMaxShardCount(6);
    return config;
}

////////////////////////////////////////////////////////////////////////////////

struct TTestDiskRegistry
{
    TMap<TString, TEvDiskRegistryProxy::TAllocateDevicesRequest> Disks;
    THashSet<TString> MarkedForCleanup;
    TString Host = "host";
};

class TTestDiskRegistryProxy final: public TActor<TTestDiskRegistryProxy>
{
private:
    const std::shared_ptr<TTestDiskRegistry> DiskRegistry;

public:
    explicit TTestDiskRegistryProxy(
            std::shared_ptr<TTestDiskRegistry> diskRegistry)
        : TActor(&TThis::StateWork)
        , DiskRegistry(std::move(diskRegistry))
    {}

private:
    STFUNC(StateWork)
    {
        switch (ev->GetTypeRewrite()) {
            HFunc(
                TEvDiskRegistryProxy::TEvAllocateDevicesRequest,
                HandleAllocateDevices);
            HFunc(
                TEvDiskRegistryProxy::TEvMarkForCleanupRequest,
                HandleMarkForCleanup);
            HFunc(
                TEvDiskRegistryProxy::TEvDeallocateDevicesRequest,
                HandleDeallocateDevices);
        }
    }

    NProto::TError CheckOwner(const TString& diskId, ui64 tabletId) const
    {
        const auto* disk = DiskRegistry->Disks.FindPtr(diskId);
        if (!disk) {
            return MakeError(E_NOT_FOUND);
        }
        if (disk->TabletId != tabletId) {
            return MakeError(E_ARGUMENT);
        }
        return {};
    }

    void HandleAllocateDevices(
        const TEvDiskRegistryProxy::TEvAllocateDevicesRequest::TPtr& ev,
        const TActorContext& ctx)
    {
        const auto* msg = ev->Get();
        // A repeated request gets the same devices.
        const auto& disk = DiskRegistry->Disks
            .try_emplace(msg->FileSystemId, *msg)
            .first->second;

        TEvDiskRegistryProxy::TDeviceLayout layout;
        for (ui32 i = 0; i <= disk.ReplicaCount; ++i) {
            auto& device = layout.Replicas.emplace_back().emplace_back();
            device.SetHost(DiskRegistry->Host);
            device.SetDeviceId(
                TStringBuilder() << msg->FileSystemId << "-" << i);
        }

        NCloud::Reply(
            ctx,
            *ev,
            std::make_unique<TEvDiskRegistryProxy::TEvAllocateDevicesResponse>(
                std::move(layout)));
    }

    void HandleMarkForCleanup(
        const TEvDiskRegistryProxy::TEvMarkForCleanupRequest::TPtr& ev,
        const TActorContext& ctx)
    {
        const auto* msg = ev->Get();
        const auto error = CheckOwner(msg->FileSystemId, msg->TabletId);
        if (!HasError(error)) {
            DiskRegistry->MarkedForCleanup.insert(msg->FileSystemId);
        }

        NCloud::Reply(
            ctx,
            *ev,
            std::make_unique<TEvDiskRegistryProxy::TEvMarkForCleanupResponse>(
                error));
    }

    void HandleDeallocateDevices(
        const TEvDiskRegistryProxy::TEvDeallocateDevicesRequest::TPtr& ev,
        const TActorContext& ctx)
    {
        const auto* msg = ev->Get();
        auto error = CheckOwner(msg->FileSystemId, msg->TabletId);
        // Only a disk that is marked for cleanup is deallocated.
        if (!HasError(error) &&
            !DiskRegistry->MarkedForCleanup.erase(msg->FileSystemId))
        {
            error = MakeError(E_INVALID_STATE);
        }
        if (!HasError(error)) {
            DiskRegistry->Disks.erase(msg->FileSystemId);
        }

        NCloud::Reply(
            ctx,
            *ev,
            std::make_unique<TEvDiskRegistryProxy::TEvDeallocateDevicesResponse>(
                error));
    }
};

////////////////////////////////////////////////////////////////////////////////

// The shards start at once. The config of a shard is the one of its last start.
struct TTestFastShardFactory final: NFastShard::IFileSystemShardFactory
{
    TMap<TString, TPersistentFastShardConfig> Configs;

    TResultOrError<NFastShard::IFileSystemShardPtr> CreateShard(
        const TString& fileSystemId,
        const TString& clientId,
        const TFastShardConfig& config,
        ui32 shardNo,
        ui64 generation) override
    {
        Y_UNUSED(clientId, shardNo, generation);

        Configs[fileSystemId] = config.GetPersistentConfig();
        auto shard = std::make_shared<TTestFastShard>();
        shard->InitResult.SetValue({});
        return NFastShard::IFileSystemShardPtr(std::move(shard));
    }

    void Start() override
    {
    }

    void Stop() override
    {
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TFastShardTestEnv
{
    std::shared_ptr<TTestFastShardFactory> ShardFactory =
        std::make_shared<TTestFastShardFactory>();
    std::shared_ptr<TTestDiskRegistry> DiskRegistry =
        std::make_shared<TTestDiskRegistry>();

    TTestEnv Env;
    const ui32 NodeIdx;
    TServiceClient Service;

    explicit TFastShardTestEnv(const NProto::TStorageConfig& config = MakeTestStorageConfig())
        : Env(
            {.FastShardFactory = ShardFactory},
            config)
        , NodeIdx(Env.AddDynamicNode())
        , Service(Env.GetRuntime(), NodeIdx)
    {
        auto& runtime = Env.GetRuntime();
        const auto proxyId = runtime.Register(
            new TTestDiskRegistryProxy(DiskRegistry),
            NodeIdx);
        runtime.RegisterService(
            MakeFileStoreDiskRegistryProxyId(),
            proxyId,
            NodeIdx);
    }
};

template <typename TRequest, typename TResponse>
TTestActorRuntimeBase::TEventObserverHolder FailRequest(
    TFastShardTestEnv& env,
    TString fileSystemId)
{
    return env.Env.GetRuntime().AddObserver(
        [=, failed = false] (TAutoPtr<IEventHandle>& event) mutable {
            if (!failed && event->GetTypeRewrite() == TRequest::EventType &&
                event->template Get<TRequest>()->FileSystemId == fileSystemId)
            {
                failed = true;
                event.Reset(new IEventHandle(
                    event->Sender,
                    event->Recipient,
                    new TResponse(MakeError(E_REJECTED)),
                    0,   // flags
                    event->Cookie));
            }
        });
}

auto CreateFileStore(
    TFastShardTestEnv& env,
    const TString& id,
    ui64 blocksCount,
    std::optional<ui32> shardCount,
    std::optional<ui32> fastShardCount,
    EFastShardStorageKind kind)
{
    auto request = env.Service.CreateCreateFileStoreRequest(id, blocksCount);
    if (shardCount) {
        request->Record.SetShardCount(*shardCount);
    }
    if (fastShardCount) {
        request->Record.SetFastShardCount(*fastShardCount);
    }
    request->Record.SetFastShardStorageKind(kind);
    env.Service.SendCreateFileStoreRequest(std::move(request));
    return env.Service.RecvCreateFileStoreResponse()->GetStatus();
}

auto ResizeFileStore(
    TFastShardTestEnv& env,
    const TString& id,
    ui64 blocksCount,
    std::optional<ui32> shardCount,
    std::optional<ui32> fastShardCount)
{
    auto request = env.Service.CreateResizeFileStoreRequest(
        id,
        blocksCount);

    if (shardCount) {
        request->Record.SetShardCount(*shardCount);
    }

    if (fastShardCount) {
        request->Record.SetFastShardCount(*fastShardCount);
    }

    env.Service.SendResizeFileStoreRequest(std::move(request));
    return env.Service.RecvResizeFileStoreResponse()->GetStatus();
}

auto DestroyFileStore(TFastShardTestEnv& env, const TString& id)
{
    env.Service.SendDestroyFileStoreRequest(id);
    return env.Service.RecvDestroyFileStoreResponse()->GetStatus();
}

auto DeallocateFastShardDevices(
    TFastShardTestEnv& env,
    const TString& id,
    ui64 tabletId)
{
    NProtoPrivate::TDeallocateFastShardDevicesRequest request;
    request.SetFileSystemId(id);
    request.SetTabletId(tabletId);

    TString input;
    google::protobuf::util::MessageToJsonString(request, &input);
    env.Service.SendExecuteActionRequest("deallocatefastsharddevices", input);
    return env.Service.RecvExecuteActionResponse()->GetStatus();
}

ui32 GetFileStoreCount(TFastShardTestEnv& env)
{
    return env.Service.ListFileStores()->Record.FileStoresSize();
}

ui32 GetShardCount(
    TFastShardTestEnv& env,
    const TString& id,
    TShardTopology::EShardType type)
{
    const auto topology = GetFileSystemTopology(env.Service, id);
    return CountIf(
        topology.GetShardTopology().GetShards(),
        [=] (const auto& shard) { return shard.GetType() == type; });
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TStorageServiceFastShardTest)
{
    Y_UNIT_TEST(ShouldRejectInvalidFastShardRequests)
    {
        auto config = MakeTestStorageConfig();
        TFastShardTestEnv env(config);

        const auto kind = FAST_SHARD_STORAGE_QUORUM_MIRROR;

        const auto invalidKind = static_cast<EFastShardStorageKind>(5);
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            CreateFileStore(env, "test", BlocksCount, 2, 2, invalidKind));

        // Fast shards cannot be created without storage kind.
        {
            auto request = env.Service.CreateCreateFileStoreRequest(
                "test",
                BlocksCount);

            request->Record.SetShardCount(2);
            request->Record.SetFastShardCount(2);

            env.Service.SendCreateFileStoreRequest(std::move(request));
            UNIT_ASSERT_VALUES_EQUAL(
                E_ARGUMENT,
                env.Service.RecvCreateFileStoreResponse()->GetStatus());
        }

        // Directories live in ordinary shards: fast shards need at least one.
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            CreateFileStore(env, "test", BlocksCount, 0, 2, kind));
        UNIT_ASSERT_VALUES_EQUAL(0, GetFileStoreCount(env));

        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            CreateFileStore(env, "test", BlocksCount, 2, 2, kind));
        // No storage kind: 3 ordinary shards by minimum, no fast shards.
        env.Service.CreateFileStore("plain", BlocksCount);

        // Shards are never removed: count below existing one is error.
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            ResizeFileStore(env, "test", BlocksCount, 2, 1));
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            ResizeFileStore(env, "test", BlocksCount, 1, 2));
        // Filesystem gets fast shards only when it is created.
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            ResizeFileStore(env, "plain", BlocksCount, 3, 1));

        // Shard cannot have shards of its own.
        const ui64 shardBlocksCount = env.Service.GetFileStoreInfo("test_s1")
            ->Record.GetFileStore()
            .GetBlocksCount();
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            ResizeFileStore(env, "test_s1", 2 * shardBlocksCount, 2, {}));
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            ResizeFileStore(env, "test_s1", 2 * shardBlocksCount, {}, 1));
        // Capacity of fast shard is fixed by its devices.
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            ResizeFileStore(env, "test_s3", 2 * shardBlocksCount, {}, {}));

        // Fast shards keep no directories: without directory creation in
        // shards filesystem has no place for them.
        config.SetDirectoryCreationInShardsEnabled(false);
        env.Env.UpdateStorageConfig(config);
        env.Env.CreateAndRegisterStorageService(env.NodeIdx);
        UNIT_ASSERT_VALUES_EQUAL(
            E_PRECONDITION_FAILED,
            CreateFileStore(env, "test2", BlocksCount, 2, 2, kind));

        // Rejected requests changed nothing.
        UNIT_ASSERT_VALUES_EQUAL(9, GetFileStoreCount(env));
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            GetShardCount(env, "test", TShardTopology::E_FASTSHARD));
        UNIT_ASSERT_VALUES_EQUAL(2, env.DiskRegistry->Disks.size());
    }

    Y_UNIT_TEST(ShouldRejectShardCountsOverShardLimit)
    {
        TFastShardTestEnv env;

        const auto kind = FAST_SHARD_STORAGE_NONREPL;

        // 6 fast shards leave no room for ordinary shard.
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            CreateFileStore(env, "test", BlocksCount, {}, 6, kind));
        // Same for 6 fast shards that 6 GiB needs.
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            CreateFileStore(env, "test", 6 * BlocksCount, {}, {}, kind));
        // 5 + 2 is over limit.
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            CreateFileStore(env, "test", BlocksCount, 5, 2, kind));
        UNIT_ASSERT_VALUES_EQUAL(0, GetFileStoreCount(env));

        // 5 + 1 is exactly limit.
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            CreateFileStore(env, "test", BlocksCount, 5, 1, kind));

        // There is no room for one more shard of any type.
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            ResizeFileStore(env, "test", BlocksCount, 6, {}));
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            ResizeFileStore(env, "test", BlocksCount, {}, 2));

        // Rejected requests changed nothing.
        UNIT_ASSERT_VALUES_EQUAL(7, GetFileStoreCount(env));
    }

    Y_UNIT_TEST(ShouldRejectFastShardCountThatCannotHoldFileStore)
    {
        TFastShardTestEnv env;

        const auto kind = FAST_SHARD_STORAGE_NONREPL;

        // 3 GiB does not fit 2 fast shards.
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            CreateFileStore(env, "test", 3 * BlocksCount, 1, 2, kind));
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            CreateFileStore(env, "test", 3 * BlocksCount, 1, 3, kind));

        // 4 GiB does not fit 3 fast shards.
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            ResizeFileStore(env, "test", 4 * BlocksCount, 1, 3));

        // Zero keeps 3 fast shards, so it is same request.
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            ResizeFileStore(env, "test", 4 * BlocksCount, 1, 0));

        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            ResizeFileStore(env, "test", 4 * BlocksCount, 1, 4));

        UNIT_ASSERT_VALUES_EQUAL(
            4,
            GetShardCount(env, "test", TShardTopology::E_FASTSHARD));
    }

    Y_UNIT_TEST(ShouldRejectNewFastShardsWithInvalidConfig)
    {
        auto config = MakeTestStorageConfig();
        TFastShardTestEnv env(config);

        const auto kind = FAST_SHARD_STORAGE_NONREPL;

        // 1 fast shard, below minimum of 2.
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            CreateFileStore(env, "test", BlocksCount, 1, 1, kind));

        // Reserve is over allocation: fast shard holds nothing.
        config.SetFastShardReservedSize(2 * AllocationSize);
        env.Env.UpdateStorageConfig(config);
        env.Env.CreateAndRegisterStorageService(env.NodeIdx);

        UNIT_ASSERT_VALUES_EQUAL(
            E_PRECONDITION_FAILED,
            CreateFileStore(env, "test2", BlocksCount, 1, {}, kind));
        // New fast shard is rejected, whether count or size needs it.
        UNIT_ASSERT_VALUES_EQUAL(
            E_PRECONDITION_FAILED,
            ResizeFileStore(env, "test", BlocksCount, {}, 2));
        UNIT_ASSERT_VALUES_EQUAL(
            E_PRECONDITION_FAILED,
            ResizeFileStore(env, "test", BlocksCount + 1, {}, {}));

        // Existing filesystem is still resizable: minimum of 2 fast
        // shards is not applied with config that cannot create them.
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            ResizeFileStore(env, "test", BlocksCount, {}, {}));
        UNIT_ASSERT_VALUES_EQUAL(3, GetFileStoreCount(env));
    }

    Y_UNIT_TEST(ShouldAllocateDevicesForFastShards)
    {
        TFastShardTestEnv env;

        struct TCase
        {
            TString Id;
            ui64 Size;
            EFastShardStorageKind Kind;
            NProto::EStorageMediaKind MediaKind;
            ui32 ReplicaCount;
        };

        // The replica count leaves out the main copy.
        const TCase cases[] = {
            {
                "nonrepl",
                512_MB,
                FAST_SHARD_STORAGE_NONREPL,
                NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
                0,
            },
            {
                "quorum",
                1_GB,
                FAST_SHARD_STORAGE_QUORUM_MIRROR,
                NProto::STORAGE_MEDIA_SSD_MIRROR3,
                2,
            },
        };

        for (const auto& c: cases) {
            UNIT_ASSERT_VALUES_EQUAL(
                S_OK,
                CreateFileStore(env, c.Id, c.Size / 4_KB, 1, 2, c.Kind));

            UNIT_ASSERT_VALUES_EQUAL(
                2,
                GetShardCount(env, c.Id, TShardTopology::E_FASTSHARD));

            const auto topology = GetFileSystemTopology(env.Service, c.Id);
            for (const auto& shard: topology.GetShardTopology().GetShards()) {
                if (shard.GetType() != TShardTopology::E_FASTSHARD) {
                    continue;
                }

                const TString& shardId = shard.GetShardId();

                // The tablet owns a disk of the configured size and pool.
                const auto& disk = env.DiskRegistry->Disks.at(shardId);
                UNIT_ASSERT_VALUES_EQUAL(
                    env.Service.GetFileStoreInfo(shardId)
                        ->Record.GetFileStore()
                        .GetMainTabletId(),
                    disk.TabletId);

                UNIT_ASSERT_EQUAL(c.MediaKind, disk.MediaKind);
                UNIT_ASSERT_VALUES_EQUAL(c.ReplicaCount, disk.ReplicaCount);
                UNIT_ASSERT_VALUES_EQUAL(
                    AllocationSize / 4_KB,
                    disk.DeviceBlocksCount);

                UNIT_ASSERT_VALUES_EQUAL("pool", disk.DevicePoolName);

                // The capacity is the allocation size minus the reserve.
                const auto config = env.ShardFactory->Configs.at(shardId);
                UNIT_ASSERT_VALUES_EQUAL(
                    FastShardCapacity,
                    config.GetExpectedGroupCapacity());

                UNIT_ASSERT_VALUES_EQUAL(
                    FastShardCapacity / 1_MB,
                    config.GetNodesPerGroup());

                // The shard gets the devices of its disk.
                const auto& group = config.GetStorageGroups(0);
                UNIT_ASSERT_EQUAL(c.Kind, group.GetType());
                UNIT_ASSERT_VALUES_EQUAL(
                    c.ReplicaCount + 1,
                    group.DevicesSize());

                UNIT_ASSERT_VALUES_EQUAL(
                    TStringBuilder() << shardId << "-" << c.ReplicaCount,
                    group.GetDevices(c.ReplicaCount).GetDeviceId());

                // The main tablet keeps the block size as the page size.
                UNIT_ASSERT_VALUES_EQUAL(
                    4_KB,
                    shard.GetFastShardConfig()
                        .GetPersistentConfig()
                        .GetPageSize());
            }
        }

        UNIT_ASSERT_VALUES_EQUAL(4, env.DiskRegistry->Disks.size());

        // A fast shard cannot use a device without a host.
        env.DiskRegistry->Host = "";
        UNIT_ASSERT_VALUES_EQUAL(
            E_INVALID_STATE,
            CreateFileStore(
                env,
                "hostless",
                BlocksCount,
                1,
                2,
                FAST_SHARD_STORAGE_NONREPL));
    }

    Y_UNIT_TEST(ShouldDeriveShardCountsUponCreate)
    {
        // Fast shard holds 1 GiB, at least 2 fast shards, at most 6 shards.
        // MinShardCount of 3 is not used here: there is one ordinary shard per
        // fast shard while limit allows.
        TFastShardTestEnv env;

        const auto kind = FAST_SHARD_STORAGE_NONREPL;

        // Half GiB fits 1 fast shard, minimum makes it 2. They bring 2
        // ordinary shards, not 3 of MinShardCount.
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            CreateFileStore(env, "small", BlocksCount / 2, {}, {}, kind));
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            GetShardCount(env, "small", TShardTopology::E_ORDINARY));
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            GetShardCount(env, "small", TShardTopology::E_FASTSHARD));

        // 3 GiB needs 3 fast shards.
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            CreateFileStore(env, "medium", 3 * BlocksCount, {}, {}, kind));
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            GetShardCount(env, "medium", TShardTopology::E_ORDINARY));
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            GetShardCount(env, "medium", TShardTopology::E_FASTSHARD));

        // 4 GiB needs 4 fast shards: limit of 6 leaves 2 ordinary shards.
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            CreateFileStore(env, "large", 4 * BlocksCount, {}, {}, kind));
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            GetShardCount(env, "large", TShardTopology::E_ORDINARY));
        UNIT_ASSERT_VALUES_EQUAL(
            4,
            GetShardCount(env, "large", TShardTopology::E_FASTSHARD));
    }

    Y_UNIT_TEST(ShouldDeriveShardCountsUponResize)
    {
        // Fast shard holds 1 GiB, at least 2 fast shards, at most 6 shards.
        TFastShardTestEnv env;

        const auto kind = FAST_SHARD_STORAGE_NONREPL;

        // 2 ordinary shards (s1, s2) and 2 fast shards (s3, s4).
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            CreateFileStore(env, "small", BlocksCount / 2, {}, {}, kind));

        // 2 GiB still fits 2 fast shards: nothing is added.
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            ResizeFileStore(env, "small", 2 * BlocksCount, {}, {}));
        UNIT_ASSERT_VALUES_EQUAL(5, GetFileStoreCount(env));

        // One block more needs third fast shard, it brings ordinary one.
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            ResizeFileStore(env, "small", 2 * BlocksCount + 1, {}, {}));
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            GetShardCount(env, "small", TShardTopology::E_ORDINARY));
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            GetShardCount(env, "small", TShardTopology::E_FASTSHARD));

        // 3 + 3 is limit: fourth fast shard has no room.
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            ResizeFileStore(env, "small", 3 * BlocksCount + 1, {}, {}));

        // From 2 + 2 resize to 4 GiB adds 2 fast shards, limit leaves
        // no room for more ordinary ones.
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            CreateFileStore(env, "large", BlocksCount, {}, {}, kind));
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            ResizeFileStore(env, "large", 4 * BlocksCount, {}, {}));
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            GetShardCount(env, "large", TShardTopology::E_ORDINARY));
        UNIT_ASSERT_VALUES_EQUAL(
            4,
            GetShardCount(env, "large", TShardTopology::E_FASTSHARD));

        // Filesystem created with 1 + 1 gets minimum of 2 fast shards,
        // and ordinary shard for new one.
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            CreateFileStore(env, "few", BlocksCount, 1, 1, kind));
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            ResizeFileStore(env, "few", BlocksCount, {}, {}));
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            GetShardCount(env, "few", TShardTopology::E_ORDINARY));
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            GetShardCount(env, "few", TShardTopology::E_FASTSHARD));

        // Filesystem created with 5 + 1 is at limit: it keeps its ordinary
        // shards, and minimum of 2 fast shards has no room.
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            CreateFileStore(env, "wide", BlocksCount, 5, 1, kind));
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            ResizeFileStore(env, "wide", BlocksCount, {}, {}));
        UNIT_ASSERT_VALUES_EQUAL(
            5,
            GetShardCount(env, "wide", TShardTopology::E_ORDINARY));
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            GetShardCount(env, "wide", TShardTopology::E_FASTSHARD));
    }

    Y_UNIT_TEST(ShouldDeriveShardCountsWithoutAutomaticShardCreation)
    {
        // Minimums are set, but they need automatic shard creation.
        auto config = MakeTestStorageConfig();
        config.SetAutomaticShardCreationEnabled(false);
        TFastShardTestEnv env(config);

        const auto kind = FAST_SHARD_STORAGE_NONREPL;

        // Without fast shards there are no shards at all.
        env.Service.CreateFileStore("plain", BlocksCount);
        UNIT_ASSERT_VALUES_EQUAL(1, GetFileStoreCount(env));

        // 1 GiB fits 1 fast shard, and it brings 1 ordinary shard.
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            CreateFileStore(env, "test", BlocksCount, {}, {}, kind));
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            GetShardCount(env, "test", TShardTopology::E_ORDINARY));
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            GetShardCount(env, "test", TShardTopology::E_FASTSHARD));

        // Same size needs nothing new.
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            ResizeFileStore(env, "test", BlocksCount, {}, {}));
        UNIT_ASSERT_VALUES_EQUAL(4, GetFileStoreCount(env));

        // 3 GiB needs 2 more fast shards, they bring 2 ordinary ones.
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            ResizeFileStore(env, "test", 3 * BlocksCount, {}, {}));
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            GetShardCount(env, "test", TShardTopology::E_ORDINARY));
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            GetShardCount(env, "test", TShardTopology::E_FASTSHARD));
    }

    Y_UNIT_TEST(ShouldUseExplicitShardCountsUponCreate)
    {
        // Fast shard holds 1 GiB, at least 2 fast shards, at most 6 shards.
        // Explicit count is used as given, other is derived.
        TFastShardTestEnv env;

        const auto kind = FAST_SHARD_STORAGE_NONREPL;

        // 1 fast shard is below minimum of 2. It brings 1 ordinary shard,
        // not 3 of MinShardCount.
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            CreateFileStore(env, "few", BlocksCount, {}, 1, kind));
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            GetShardCount(env, "few", TShardTopology::E_ORDINARY));
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            GetShardCount(env, "few", TShardTopology::E_FASTSHARD));

        // 3 fast shards for 1 GiB bring 3 ordinary shards.
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            CreateFileStore(env, "many", BlocksCount, {}, 3, kind));
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            GetShardCount(env, "many", TShardTopology::E_ORDINARY));
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            GetShardCount(env, "many", TShardTopology::E_FASTSHARD));

        // 1 ordinary shard is used as given, fast shards get minimum.
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            CreateFileStore(env, "narrow", BlocksCount, 1, {}, kind));
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            GetShardCount(env, "narrow", TShardTopology::E_ORDINARY));
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            GetShardCount(env, "narrow", TShardTopology::E_FASTSHARD));

        // 5 ordinary shards leave room for 1 fast shard, not for minimum.
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            CreateFileStore(env, "wide", BlocksCount, 5, {}, kind));
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            GetShardCount(env, "wide", TShardTopology::E_FASTSHARD));
    }

    Y_UNIT_TEST(ShouldUseExplicitShardCountsUponResize)
    {
        // Fast shard holds 1 GiB, at least 2 fast shards, at most 6 shards.
        TFastShardTestEnv env;

        const auto kind = FAST_SHARD_STORAGE_NONREPL;

        // 1 ordinary shard (s1) and 1 fast shard (s2).
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            CreateFileStore(env, "test", BlocksCount, 1, 1, kind));

        // Existing counts add nothing, minimums do not apply.
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            ResizeFileStore(env, "test", BlocksCount, 1, 1));
        UNIT_ASSERT_VALUES_EQUAL(3, GetFileStoreCount(env));

        // Second ordinary shard is added as asked, fast shards get minimum.
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            ResizeFileStore(env, "test", BlocksCount, 2, {}));
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            GetShardCount(env, "test", TShardTopology::E_ORDINARY));
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            GetShardCount(env, "test", TShardTopology::E_FASTSHARD));

        // Third fast shard is added as asked, and it brings ordinary one.
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            ResizeFileStore(env, "test", BlocksCount, {}, 3));
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            GetShardCount(env, "test", TShardTopology::E_ORDINARY));
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            GetShardCount(env, "test", TShardTopology::E_FASTSHARD));

        // 3 fast shards hold 3 GiB: size grows without new shards.
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            ResizeFileStore(env, "test", 3 * BlocksCount, 3, 3));
        UNIT_ASSERT_VALUES_EQUAL(7, GetFileStoreCount(env));
    }

    Y_UNIT_TEST(ShouldRespectExplicitZeroShardCounts)
    {
        // At least 2 fast shards, 3 ordinary shards without fast ones.
        TFastShardTestEnv env;

        const auto kind = FAST_SHARD_STORAGE_NONREPL;

        // Both zeros: filesystem without shards.
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            CreateFileStore(env, "none", BlocksCount, 0, 0, kind));
        UNIT_ASSERT_VALUES_EQUAL(1, GetFileStoreCount(env));

        // Resize to 4 GiB with both zeros still adds none.
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            ResizeFileStore(env, "none", 4 * BlocksCount, 0, 0));
        UNIT_ASSERT_VALUES_EQUAL(1, GetFileStoreCount(env));

        // No fast shards: ordinary shards get their own minimum of 3.
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            CreateFileStore(env, "ordinary", BlocksCount, {}, 0, kind));
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            GetShardCount(env, "ordinary", TShardTopology::E_ORDINARY));
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            GetShardCount(env, "ordinary", TShardTopology::E_FASTSHARD));

        // In resize zero keeps single fast shard, below minimum.
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            CreateFileStore(env, "few", BlocksCount, 1, 1, kind));
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            ResizeFileStore(env, "few", BlocksCount, {}, 0));
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            GetShardCount(env, "few", TShardTopology::E_ORDINARY));
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            GetShardCount(env, "few", TShardTopology::E_FASTSHARD));
    }

    Y_UNIT_TEST(ShouldResizeFileStoreWithFastShards)
    {
        auto storageConfig = MakeTestStorageConfig();
        // The shards get their devices one at a time.
        storageConfig.SetMaxShardManagementRequestsInFlight(1);
        TFastShardTestEnv env(storageConfig);

        // 2 ordinary shards (s1, s2) and 2 fast shards (s3, s4).
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            CreateFileStore(
                env,
                "test",
                BlocksCount,
                2,
                2,
                FAST_SHARD_STORAGE_QUORUM_MIRROR));

        // Resize adds ordinary shard s5 and fast shard s6.
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            ResizeFileStore(env, "test", BlocksCount, 3, 3));
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            GetShardCount(env, "test", TShardTopology::E_FASTSHARD));

        // New fast shard gets its own disk, storage kind and block size of
        // filesystem.
        UNIT_ASSERT_VALUES_EQUAL(3, env.DiskRegistry->Disks.size());
        UNIT_ASSERT_EQUAL(
            FAST_SHARD_STORAGE_QUORUM_MIRROR,
            env.ShardFactory->Configs.at("test_s6")
                .GetStorageGroups(0)
                .GetType());
        UNIT_ASSERT_VALUES_EQUAL(
            4_KB,
            GetFileSystemTopology(env.Service, "test")
                .GetShardTopology()
                .GetShards(5)
                .GetFastShardConfig()
                .GetPersistentConfig()
                .GetPageSize());

        // Old and new ordinary shards create their files in all fast shards.
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            GetShardCount(env, "test_s1", TShardTopology::E_FASTSHARD));
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            GetShardCount(env, "test_s5", TShardTopology::E_FASTSHARD));

        // Ordinary shard is resized apart from its filesystem.
        const ui64 shardBlocksCount = env.Service.GetFileStoreInfo("test_s1")
            ->Record.GetFileStore()
            .GetBlocksCount();
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            ResizeFileStore(env, "test_s1", 2 * shardBlocksCount, {}, {}));
    }

    Y_UNIT_TEST(ShouldDestroyFastShardWithoutItsSiblings)
    {
        TFastShardTestEnv env;

        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            CreateFileStore(
                env,
                "test",
                BlocksCount,
                1,
                2,
                FAST_SHARD_STORAGE_NONREPL));

        // A fast shard that is destroyed by its own id takes only its devices.
        // It is gone before its own destroy, which finds no shard.
        UNIT_ASSERT_VALUES_EQUAL(S_FALSE, DestroyFileStore(env, "test_s2"));
        UNIT_ASSERT_VALUES_EQUAL(3, GetFileStoreCount(env));
        UNIT_ASSERT_VALUES_EQUAL(1, env.DiskRegistry->Disks.size());
        UNIT_ASSERT(env.DiskRegistry->Disks.contains("test_s3"));
    }

    Y_UNIT_TEST(ShouldRetryDestroyFileStoreWithFastShards)
    {
        TFastShardTestEnv env;

        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            CreateFileStore(
                env,
                "test",
                BlocksCount,
                1,
                2,
                FAST_SHARD_STORAGE_NONREPL));

        // Devices are deallocated only after their shard is destroyed: second
        // fast shard is gone, but keeps its devices.
        {
            const auto failure = FailRequest<
                TEvDiskRegistryProxy::TEvDeallocateDevicesRequest,
                TEvDiskRegistryProxy::TEvDeallocateDevicesResponse>(
                env,
                "test_s3");
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, DestroyFileStore(env, "test"));
        }
        UNIT_ASSERT_VALUES_EQUAL(2, GetFileStoreCount(env));
        UNIT_ASSERT_VALUES_EQUAL(1, env.DiskRegistry->Disks.size());
        UNIT_ASSERT(env.DiskRegistry->Disks.contains("test_s3"));

        // A retry deallocates them.
        UNIT_ASSERT_VALUES_EQUAL(S_OK, DestroyFileStore(env, "test"));
        UNIT_ASSERT_VALUES_EQUAL(0, GetFileStoreCount(env));
        UNIT_ASSERT_VALUES_EQUAL(0, env.DiskRegistry->Disks.size());
    }

    Y_UNIT_TEST(ShouldDeallocateFastShardDevicesByAction)
    {
        TFastShardTestEnv env;

        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            CreateFileStore(
                env,
                "test",
                BlocksCount,
                1,
                2,
                FAST_SHARD_STORAGE_NONREPL));

        // A fast shard that exists keeps its devices.
        const ui64 shardTabletId = env.DiskRegistry->Disks.at("test_s3").TabletId;
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            DeallocateFastShardDevices(env, "test_s3", shardTabletId));
        UNIT_ASSERT_VALUES_EQUAL(2, env.DiskRegistry->Disks.size());

        // Devices allocated for a non fast shard are released.
        const ui64 mainTabletId = env.Service.GetFileStoreInfo("test")
            ->Record.GetFileStore().GetMainTabletId();

        env.DiskRegistry->Disks.try_emplace(
            "test",
            "test",
            mainTabletId,
            "cloud",
            "folder",
            NCloud::NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            0,   // replicaCount
            BlocksCount,
            "pool");

        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            DeallocateFastShardDevices(env, "test", mainTabletId));

        UNIT_ASSERT_VALUES_EQUAL(2, env.DiskRegistry->Disks.size());

        // Destroy fails after actually destroying last fast shard tablet.
        {
            const auto failure = FailRequest<
                TEvDiskRegistryProxy::TEvDeallocateDevicesRequest,
                TEvDiskRegistryProxy::TEvDeallocateDevicesResponse>(
                env,
                "test_s3");
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, DestroyFileStore(env, "test"));
        }

        // The devices of a destroyed fast shard are released, only for tablet.
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            DeallocateFastShardDevices(env, "test_s3", shardTabletId + 1));
        UNIT_ASSERT_VALUES_EQUAL(1, env.DiskRegistry->Disks.size());

        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            DeallocateFastShardDevices(env, "test_s3", shardTabletId));
        UNIT_ASSERT_VALUES_EQUAL(0, env.DiskRegistry->Disks.size());
    }

    Y_UNIT_TEST(ShouldRejectCreateWithOtherShardsThanExisting)
    {
        TFastShardTestEnv env;

        // A filesystem with three ordinary shards.
        {
            auto request =
                env.Service.CreateCreateFileStoreRequest("test", BlocksCount);
            request->Record.SetShardCount(3);
            env.Service.SendCreateFileStoreRequest(std::move(request));
            UNIT_ASSERT_VALUES_EQUAL(
                S_OK,
                env.Service.RecvCreateFileStoreResponse()->GetStatus());
        }

        // A create with fewer or more shards is rejected.
        {
            auto request =
                env.Service.CreateCreateFileStoreRequest("test", BlocksCount);
            request->Record.SetShardCount(2);
            env.Service.SendCreateFileStoreRequest(std::move(request));
            UNIT_ASSERT_VALUES_EQUAL(
                E_ARGUMENT,
                env.Service.RecvCreateFileStoreResponse()->GetStatus());
        }
        {
            auto request =
                env.Service.CreateCreateFileStoreRequest("test", BlocksCount);
            request->Record.SetShardCount(4);
            env.Service.SendCreateFileStoreRequest(std::move(request));
            UNIT_ASSERT_VALUES_EQUAL(
                E_ARGUMENT,
                env.Service.RecvCreateFileStoreResponse()->GetStatus());
        }

        // A create with a fast shard in place of the third shard is rejected.
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            CreateFileStore(
                env,
                "test",
                BlocksCount,
                2,
                1,
                FAST_SHARD_STORAGE_NONREPL));
    }
}

}   // namespace NCloud::NFileStore::NStorage
