#include "service_actor_multishard_alter.h"
#include "service_actor_multishard_configure.h"
#include "service_actor_multishard_create.h"
#include "service_actor_multishard_describe.h"
#include "service_private.h"
#include "service_ut_helpers.h"

#include <cloud/filestore/libs/service/filestore.h>
#include <cloud/filestore/libs/storage/api/ss_proxy.h>
#include <cloud/filestore/libs/storage/api/tablet.h>
#include <cloud/filestore/libs/storage/core/helpers.h>
#include <cloud/filestore/libs/storage/core/model.h>
#include <cloud/filestore/libs/storage/disk_registry_proxy/api/service.h>
#include <cloud/filestore/libs/storage/testlib/service_client.h>
#include <cloud/filestore/libs/storage/testlib/test_env.h>

#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <cloud/storage/core/libs/actors/helpers.h>
#include <cloud/storage/core/libs/common/compressed_bitmap.h>
#include <cloud/storage/core/libs/common/compressed_bitmap_serialization.h>
#include <cloud/storage/core/libs/common/error.h>

#include <contrib/ydb/library/actors/core/actor.h>
#include <contrib/ydb/library/actors/core/hfunc.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/ptr.h>
#include <util/generic/scope.h>
#include <util/generic/size_literals.h>

#include <memory>
#include <utility>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

namespace {

////////////////////////////////////////////////////////////////////////////////

// Gives a device per replica or fails with the error.
class TTestDiskRegistry final: public TActor<TTestDiskRegistry>
{
public:
    NProto::TError Error;
    // The last allocation request.
    TString DiskId;
    ui64 TabletId = 0;

public:
    TTestDiskRegistry()
        : TActor(&TThis::StateWork)
    {}

private:
    STFUNC(StateWork)
    {
        switch (ev->GetTypeRewrite()) {
            HFunc(
                TEvDiskRegistryProxy::TEvAllocateDevicesRequest,
                HandleAllocateDevices);
        }
    }

    void HandleAllocateDevices(
        const TEvDiskRegistryProxy::TEvAllocateDevicesRequest::TPtr& ev,
        const TActorContext& ctx)
    {
        using TResponse = TEvDiskRegistryProxy::TEvAllocateDevicesResponse;

        const auto* msg = ev->Get();
        DiskId = msg->FileSystemId;
        TabletId = msg->TabletId;

        if (HasError(Error)) {
            NCloud::Reply(ctx, *ev, std::make_unique<TResponse>(Error));
            return;
        }

        TEvDiskRegistryProxy::TDeviceLayout layout;
        for (ui32 i = 0; i <= msg->ReplicaCount; ++i) {
            auto& device = layout.Replicas.emplace_back().emplace_back();
            device.SetHost("host");
            device.SetDeviceId(ToString(i));
        }

        auto response = std::make_unique<TResponse>(std::move(layout));
        NCloud::Reply(ctx, *ev, std::move(response));
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TFixture: public NUnitTest::TBaseFixture
{
    TTestEnv Env;
    const ui32 NodeIdx = Env.AddDynamicNode();
    TServiceClient Service{Env.GetRuntime(), NodeIdx};
    const TActorId Owner = Env.GetRuntime().AllocateEdgeActor(NodeIdx);
    // The runtime owns the actor.
    TTestDiskRegistry* const DiskRegistry = RegisterDiskRegistry();

    TTestDiskRegistry* RegisterDiskRegistry()
    {
        auto* diskRegistry = new TTestDiskRegistry();
        auto& runtime = Env.GetRuntime();
        runtime.RegisterService(
            MakeFileStoreDiskRegistryProxyId(),
            runtime.Register(diskRegistry, NodeIdx),
            NodeIdx);
        return diskRegistry;
    }

    template <typename TResponse>
    auto Run(IActorPtr actor)
    {
        auto& runtime = Env.GetRuntime();
        runtime.Register(actor.release(), NodeIdx);
        return runtime.GrabEdgeEvent<TResponse>(Owner)->Release();
    }

    auto Describe(const TString& fileSystemId)
    {
        return Run<TEvServicePrivate::TEvMultiShardDescribeResponse>(
            CreateMultiShardDescribeActor(
                Env.GetStorageConfig(),
                Owner,
                fileSystemId));
    }

    auto Alter(TMultiShardFileStoreConfig config)
    {
        return Run<TEvServicePrivate::TEvMultiShardAlterResponse>(
            CreateMultiShardAlterActor(
                Env.GetStorageConfig(),
                Owner,
                std::move(config)));
    }

    auto Configure(TMultiShardConfigureConfig config)
    {
        return Run<TEvServicePrivate::TEvMultiShardConfigureResponse>(
            CreateMultiShardConfigureActor(
                Env.GetStorageConfig(),
                Owner,
                std::move(config)));
    }

    auto CreateShards(TMultiShardCreateConfig config)
    {
        return Run<TEvServicePrivate::TEvMultiShardCreateResponse>(
            CreateMultiShardCreateActor(
                Env.GetStorageConfig(),
                Owner,
                std::move(config)));
    }

    TMultiShardCreateConfig MakeCreateConfig(ui32 shardCount)
    {
        NKikimrFileStore::TConfig fileStore;
        fileStore.SetFileSystemId("test");
        fileStore.SetCloudId("test_cloud");
        fileStore.SetFolderId("test_folder");
        fileStore.SetBlockSize(DefaultBlockSize);
        fileStore.SetBlocksCount(1000);
        auto configs = SetupMultiShardFileStorePerformanceAndChannels(
            *Env.GetStorageConfig(),
            fileStore,
            {},   // clientProfile
            shardCount);

        TMultiShardCreateConfig config;
        config.FileSystemId = "test";
        config.ShardsToCreate = ConvertToShardConfigs(
            std::move(configs.ShardConfigs),
            {},   // fastShards
            {});  // fastShardStorageKind
        return config;
    }

    // One ordinary shard and one fast shard on a quorum of devices.
    TMultiShardCreateConfig MakeFastShardCreateConfig()
    {
        NProto::TStorageConfig storageConfig;
        storageConfig.SetFastShardAllocationSize(1_GB + 4_MB);
        storageConfig.SetFastShardReservedSize(4_MB);
        storageConfig.SetFastShardDevicePoolName("pool");
        storageConfig.SetSizeToNodesRatio(1_MB);
        Env.UpdateStorageConfig(storageConfig);

        auto config = MakeCreateConfig(2);
        auto& shard = config.ShardsToCreate[1];
        shard.Type = NProtoPrivate::TShardTopology::E_FASTSHARD;
        shard.RoleMask = ProtoFlag(NProtoPrivate::TShardTopology::E_FILE);
        shard.FastShardStorageKind =
            NCloud::NProto::NFastShard::FAST_SHARD_STORAGE_QUORUM_MIRROR;
        return config;
    }

    // A filesystem and two filesystems to become its shards.
    TMultiShardConfigureConfig CreateFileSystems()
    {
        TMultiShardConfigureConfig config;
        config.FileSystemId = "test";
        Service.CreateFileStore("test", 1000);
        for (const auto* shardId: {"test_s1", "test_s2"}) {
            Service.CreateFileStore(shardId, 1000);
            AddOrdinaryShard(shardId, config.Topology);
        }

        return config;
    }

    // A shard gets the shard list only with directories in shards.
    TMultiShardConfigureConfig CreateFileSystemWithShards()
    {
        auto config = CreateFileSystems();
        config.DirectoryCreationInShardsEnabled = true;
        const auto response = Configure(config);
        UNIT_ASSERT_C(
            !HasError(response->GetError()),
            FormatError(response->GetError()));
        return config;
    }

    TMultiShardFileStoreConfig DescribeFileSystemWithShards()
    {
        const auto response = Describe("test");
        UNIT_ASSERT_C(
            !HasError(response->GetError()),
            FormatError(response->GetError()));
        UNIT_ASSERT_VALUES_EQUAL(2, response->Config.ShardConfigs.size());
        return response->Config;
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TMultiShardTest)
{
    Y_UNIT_TEST(ShouldContinueUnfinishedShardCreationOfSameShardsOnly)
    {
        // A filesystem with two shards gets two more.
        TMultiShardCreateConfig config;
        config.FileSystemId = "test";
        config.ExistingShardCount = 2;
        for (const auto* shardId: {"test_s3", "test_s4"}) {
            auto& shard = config.ShardsToCreate.emplace_back();
            shard.Config.SetFileSystemId(shardId);
            shard.Config.SetBlocksCount(1024);
            shard.Type = NProtoPrivate::TShardTopology::E_ORDINARY;
        }

        // The first attempt created one shard of the two.
        auto saved = InitShardCreationState({}, config).GetResult();
        TCompressedBitmap created(4);
        created.Set(2, 3);
        SaveCompressedBitmap(created, 4, *saved.MutableCreatedShardBitmap());

        // A retry differs only in the fields that change between attempts.
        for (auto& shard: config.ShardsToCreate) {
            shard.Config.SetVersion(5);
            shard.Config.SetCreationTs(100);
            shard.Config.SetAlterTs(200);
        }

        // The retry should continue the saved creation.
        const auto state = InitShardCreationState(saved, config);
        UNIT_ASSERT_C(!HasError(state), FormatError(state.GetError()));
        UNIT_ASSERT_VALUES_EQUAL(
            saved.ShortDebugString(),
            state.GetResult().ShortDebugString());

        // A request for other shards should be rejected.
        config.ShardsToCreate[1].Config.SetBlocksCount(2048);
        UNIT_ASSERT_VALUES_EQUAL(
            E_INVALID_STATE,
            InitShardCreationState(saved, config).GetError().GetCode());
    }

    Y_UNIT_TEST(ShouldStartNewShardCreationAfterFinishedOne)
    {
        // A filesystem with two shards got two more.
        TMultiShardCreateConfig config;
        config.FileSystemId = "test";
        config.ExistingShardCount = 2;
        for (const auto* shardId: {"test_s3", "test_s4"}) {
            auto& shard = config.ShardsToCreate.emplace_back();
            shard.Config.SetFileSystemId(shardId);
            shard.Type = NProtoPrivate::TShardTopology::E_ORDINARY;
        }

        auto saved = InitShardCreationState({}, config).GetResult();
        saved.SetVersion(7);
        TCompressedBitmap created(4);
        created.Set(2, 4);
        SaveCompressedBitmap(created, 4, *saved.MutableCreatedShardBitmap());

        // The filesystem uses the four shards and gets one more.
        config.ExistingShardCount = 4;
        config.ShardsToCreate.resize(1);
        config.ShardsToCreate[0].Config.SetFileSystemId("test_s5");

        // The saved state should be replaced with a new creation.
        auto expected = InitShardCreationState({}, config).GetResult();
        expected.SetVersion(7);

        const auto state = InitShardCreationState(saved, config);
        UNIT_ASSERT_C(!HasError(state), FormatError(state.GetError()));
        UNIT_ASSERT_VALUES_EQUAL(
            expected.ShortDebugString(),
            state.GetResult().ShortDebugString());
    }

    Y_UNIT_TEST_F(ShouldCreateShards, TFixture)
    {
        const auto response = CreateShards(MakeCreateConfig(2));
        UNIT_ASSERT_C(
            !HasError(response->GetError()),
            FormatError(response->GetError()));

        // The reply should list the shards, the shards should exist.
        const auto& topology = response->Topology;
        UNIT_ASSERT_VALUES_EQUAL(2, topology.ShardsSize());
        UNIT_ASSERT_VALUES_EQUAL("test_s1", topology.GetShards(0).GetShardId());
        UNIT_ASSERT_VALUES_EQUAL("test_s2", topology.GetShards(1).GetShardId());
        Service.GetFileStoreInfo("test_s1");
        Service.GetFileStoreInfo("test_s2");
    }

    Y_UNIT_TEST_F(ShouldNotCreateShardCreatedByAnotherRequest, TFixture)
    {
        // The shards are created one by one, the progress is saved.
        NProto::TStorageConfig storageConfig;
        storageConfig.SetMaxShardManagementRequestsInFlight(1);
        Env.UpdateStorageConfig(storageConfig);

        Service.CreateFileStore("test", 1000);
        auto config = MakeCreateConfig(3);
        config.State = InitShardCreationState({}, config).GetResult();

        // Another request created the last shard: the reply to the first
        // save tells it. The second shard is created after that reply.
        Service.CreateFileStore("test_s3", 1000);

        using TSaveResponse =
            TEvIndexTablet::TEvUnsafeChangeTabletStateResponse;
        using TCreateRequest = TEvSSProxy::TEvCreateFileStoreRequest;

        bool marked = false;
        TActorId worker;
        TAutoPtr<IEventHandle> delayed;
        TVector<TString> created;
        auto& runtime = Env.GetRuntime();
        const auto prevFilter = runtime.SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() == TCreateRequest::EventType) {
                    const auto& shardId =
                        event->Get<TCreateRequest>()->Config.GetFileSystemId();
                    created.push_back(shardId);
                    if (!marked && shardId == "test_s2") {
                        delayed = event.Release();
                        return true;
                    }
                }

                if (event->GetTypeRewrite() == TSaveResponse::EventType) {
                    if (!marked && event->Recipient == worker) {
                        marked = true;
                        auto* state = event->Get<TSaveResponse>()
                            ->Record.MutableShardCreationState();
                        auto bitmap = LoadCompressedBitmap(
                            state->GetCreatedShardBitmap(),
                            3,
                            3).ExtractResult();
                        bitmap->Set(2, 3);
                        SaveCompressedBitmap(
                            *bitmap,
                            3,
                            *state->MutableCreatedShardBitmap());
                    }
                }

                return false;
            });

        auto actor = CreateMultiShardCreateActor(
            Env.GetStorageConfig(),
            Owner,
            std::move(config));
        worker = runtime.Register(actor.release(), NodeIdx);
        Y_DEFER {
            runtime.SetEventFilter(prevFilter);
        };

        TDispatchOptions options;
        options.CustomFinalCondition = [&]
        {
            return marked;
        };
        runtime.DispatchEvents(options);
        if (delayed) {
            runtime.Send(delayed.Release(), NodeIdx);
        }

        using TResponse = TEvServicePrivate::TEvMultiShardCreateResponse;
        const auto response = runtime.GrabEdgeEvent<TResponse>(Owner);
        UNIT_ASSERT_C(
            !HasError(response->Get()->GetError()),
            FormatError(response->Get()->GetError()));

        // The last shard should be in the reply and should not be created.
        UNIT_ASSERT_VALUES_EQUAL(3, response->Get()->Topology.ShardsSize());
        UNIT_ASSERT_VALUES_EQUAL(
            (TVector<TString>{"test_s1", "test_s2"}),
            created);
    }

    Y_UNIT_TEST_F(ShouldFailToCreateShardWithInvalidConfig, TFixture)
    {
        // The second shard has no channels.
        auto config = MakeCreateConfig(2);
        config.ShardsToCreate[1].Config.ClearExplicitChannelProfiles();

        const auto response = CreateShards(std::move(config));
        UNIT_ASSERT(HasError(response->GetError()));

        // The error should name the shard.
        UNIT_ASSERT_STRING_CONTAINS(
            response->GetError().GetMessage(),
            "test_s2: ");
    }

    Y_UNIT_TEST_F(ShouldAllocateDevicesForFastShard, TFixture)
    {
        const auto response = CreateShards(MakeFastShardCreateConfig());
        UNIT_ASSERT_C(
            !HasError(response->GetError()),
            FormatError(response->GetError()));

        // The devices should be allocated for the tablet of the fast shard and
        // should get into its config. The ordinary shard should get none.
        const auto& topology = response->Topology;
        UNIT_ASSERT_VALUES_EQUAL(2, topology.ShardsSize());
        UNIT_ASSERT(!topology.GetShards(0).HasFastShardConfig());

        const auto& shard = topology.GetShards(1);
        UNIT_ASSERT_VALUES_EQUAL("test_s2", DiskRegistry->DiskId);
        UNIT_ASSERT(DiskRegistry->TabletId);
        UNIT_ASSERT_VALUES_EQUAL(DiskRegistry->TabletId, shard.GetTabletId());

        const auto& persistentConfig =
            shard.GetFastShardConfig().GetPersistentConfig();
        UNIT_ASSERT_VALUES_EQUAL(1, persistentConfig.StorageGroupsSize());
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            persistentConfig.GetStorageGroups(0).DevicesSize());
    }

    Y_UNIT_TEST_F(ShouldFailToCreateFastShardWithoutDevices, TFixture)
    {
        DiskRegistry->Error = MakeError(E_BS_OUT_OF_SPACE);

        const auto response = CreateShards(MakeFastShardCreateConfig());
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_BS_OUT_OF_SPACE,
            response->GetError().GetCode(),
            FormatError(response->GetError()));

        // The error should name the shard.
        UNIT_ASSERT_STRING_CONTAINS(
            response->GetError().GetMessage(),
            "test_s2: ");
    }

    Y_UNIT_TEST_F(ShouldConfigureShardsAndFileSystem, TFixture)
    {
        const auto response = Configure(CreateFileSystems());
        UNIT_ASSERT_C(
            !HasError(response->GetError()),
            FormatError(response->GetError()));

        // The filesystem should list the shards, a shard should know its no.
        const auto topology = GetFileSystemTopology(Service, "test");
        UNIT_ASSERT_VALUES_EQUAL(2, topology.ShardFileSystemIdsSize());
        UNIT_ASSERT_VALUES_EQUAL("test_s1", topology.GetShardFileSystemIds(0));
        UNIT_ASSERT_VALUES_EQUAL("test_s2", topology.GetShardFileSystemIds(1));
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            GetFileSystemTopology(Service, "test_s2").GetShardNo());
    }

    Y_UNIT_TEST_F(ShouldFailToConfigureMissingShard, TFixture)
    {
        // A filesystem with two shards gets a third one that does not exist.
        auto config = CreateFileSystemWithShards();
        config.ExistingShardCount = 2;
        AddOrdinaryShard("test_s3", config.Topology);

        const auto response = Configure(std::move(config));
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_NOT_FOUND,
            response->GetError().GetCode(),
            FormatError(response->GetError()));

        // The filesystem and its shards should keep the two shards.
        for (const auto* id: {"test", "test_s1"}) {
            const auto topology = GetFileSystemTopology(Service, id);
            UNIT_ASSERT_VALUES_EQUAL(2, topology.ShardFileSystemIdsSize());
        }
    }

    Y_UNIT_TEST_F(ShouldDescribeFileSystemAndShards, TFixture)
    {
        CreateFileSystemWithShards();

        const auto response = Describe("test");
        UNIT_ASSERT_C(
            !HasError(response->GetError()),
            FormatError(response->GetError()));

        const auto& config = response->Config;
        UNIT_ASSERT_VALUES_EQUAL(
            "test",
            config.MainFileSystemConfig.GetFileSystemId());
        UNIT_ASSERT_VALUES_EQUAL(2, config.ShardConfigs.size());
        UNIT_ASSERT_VALUES_EQUAL(
            "test_s1",
            config.ShardConfigs[0].GetFileSystemId());
        UNIT_ASSERT_VALUES_EQUAL(
            "test_s2",
            config.ShardConfigs[1].GetFileSystemId());
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            response->Topology.ShardFileSystemIdsSize());
    }

    Y_UNIT_TEST_F(ShouldDescribeShardWithoutSiblings, TFixture)
    {
        CreateFileSystemWithShards();

        const auto response = Describe("test_s1");
        UNIT_ASSERT_C(
            !HasError(response->GetError()),
            FormatError(response->GetError()));
        // The shard lists both shards, they should not be described.
        UNIT_ASSERT_VALUES_EQUAL(1, response->Topology.GetShardNo());
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            response->Topology.ShardFileSystemIdsSize());
        UNIT_ASSERT_VALUES_EQUAL(0, response->Config.ShardConfigs.size());
    }

    Y_UNIT_TEST_F(ShouldDescribeShardsOfTabletWithoutTopology, TFixture)
    {
        CreateFileSystemWithShards();

        // A tablet of the previous version replies with shard ids only.
        using TResponse = TEvIndexTablet::TEvGetFileSystemTopologyResponse;
        const auto observer = Env.GetRuntime().AddObserver<TResponse>(
            [](TResponse::TPtr& event)
            {
                event->Get()->Record.ClearShardTopology();
            });

        const auto config = DescribeFileSystemWithShards();
        UNIT_ASSERT_VALUES_EQUAL(
            "test_s1",
            config.ShardConfigs[0].GetFileSystemId());
        UNIT_ASSERT_VALUES_EQUAL(
            "test_s2",
            config.ShardConfigs[1].GetFileSystemId());
    }

    Y_UNIT_TEST_F(ShouldFailToDescribeMissingFileSystem, TFixture)
    {
        const auto response = Describe("test");
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_NOT_FOUND,
            response->GetError().GetCode(),
            FormatError(response->GetError()));
    }

    Y_UNIT_TEST_F(ShouldAlterFileSystemAndShards, TFixture)
    {
        CreateFileSystemWithShards();

        auto config = DescribeFileSystemWithShards();
        config.MainFileSystemConfig.SetBlocksCount(2000);
        for (auto& shardConfig: config.ShardConfigs) {
            shardConfig.SetBlocksCount(2000);
        }

        const auto response = Alter(config);
        UNIT_ASSERT_C(
            !HasError(response->GetError()),
            FormatError(response->GetError()));

        const auto altered = DescribeFileSystemWithShards();
        UNIT_ASSERT_VALUES_EQUAL(
            2000,
            altered.MainFileSystemConfig.GetBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(
            2000,
            altered.ShardConfigs[0].GetBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(
            2000,
            altered.ShardConfigs[1].GetBlocksCount());

        // The same config has an outdated version now.
        UNIT_ASSERT_VALUES_EQUAL(
            E_ABORTED,
            Alter(config)->GetError().GetCode());
    }

    Y_UNIT_TEST_F(ShouldFailToAlterMissingShard, TFixture)
    {
        CreateFileSystemWithShards();

        auto config = DescribeFileSystemWithShards();
        config.ShardConfigs[1].SetFileSystemId("test_s3");

        const auto response = Alter(std::move(config));
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_NOT_FOUND,
            response->GetError().GetCode(),
            FormatError(response->GetError()));
    }
}

}   // namespace NCloud::NFileStore::NStorage
