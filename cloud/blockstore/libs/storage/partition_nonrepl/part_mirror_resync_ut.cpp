#include "part_mirror.h"

#include "part_mirror_actor.h"
#include "part_mirror_resync_actor.h"
#include "part_mirror_resync_util.h"
#include "part_nonrepl_actor.h"
#include "ut_env.h"

#include <cloud/blockstore/libs/diagnostics/block_digest.h>
#include <cloud/blockstore/libs/diagnostics/critical_events_init.h>
#include <cloud/blockstore/libs/diagnostics/profile_log.h>
#include <cloud/blockstore/libs/storage/api/disk_agent.h>
#include <cloud/blockstore/libs/storage/api/disk_registry_proxy.h>
#include <cloud/blockstore/libs/storage/api/volume.h>
#include <cloud/blockstore/libs/storage/core/config.h>
#include <cloud/blockstore/libs/storage/core/partition_budget_manager.h>
#include <cloud/blockstore/libs/storage/core/proto_helpers.h>
#include <cloud/blockstore/libs/storage/protos/disk.pb.h>
#include <cloud/blockstore/libs/storage/testlib/diagnostics.h>
#include <cloud/blockstore/libs/storage/testlib/disk_agent_mock.h>

#include <cloud/storage/core/libs/common/sglist_test.h>

#include <contrib/ydb/core/testlib/basics/runtime.h>
#include <contrib/ydb/core/testlib/tablet_helpers.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/datetime/base.h>
#include <util/generic/algorithm.h>
#include <util/generic/map.h>
#include <util/string/builder.h>

#include <google/protobuf/util/message_differencer.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;
using namespace NKikimr;
using namespace std::chrono_literals;
using MessageDifferencer = google::protobuf::util::MessageDifferencer;

namespace {

constexpr TDuration ResyncNextRangeInterval = TDuration::MilliSeconds(1);

////////////////////////////////////////////////////////////////////////////////

struct TResyncController
{
    TTestActorRuntime& Runtime;

    enum EResyncState {
        INIT,
        RANGE_STARTED,
        RANGE_FINISHED,
        RESYNC_FINISHED,
    };

    bool ResyncFinished = false;
    TVector<TBlockRange64> ResyncedRanges;

    ui32 StopAfterResyncedRangeCount = 0xffffffffu;

    TResyncController(TTestActorRuntime& runtime)
        : Runtime(runtime)
    {
        runtime.SetReschedulingDelay(ResyncNextRangeInterval);

        runtime.SetObserverFunc([this] (TAutoPtr<IEventHandle>& event) {
            switch (event->GetTypeRewrite()) {
                case TEvNonreplPartitionPrivate::EvChecksumBlocksRequest: {
                    const auto* msg = event->Get<
                        TEvNonreplPartitionPrivate::TEvChecksumBlocksRequest>();
                    if (ResyncedRanges.size() >= StopAfterResyncedRangeCount &&
                        msg->Record.GetHeaders().GetIsBackgroundRequest())
                    {
                        return TTestActorRuntime::EEventAction::RESCHEDULE;
                    }

                    break;
                }

                case TEvVolume::EvResyncFinished: {
                    ResyncFinished = true;
                    Cerr << "resync finished" << Endl;

                    break;
                }

                case TEvNonreplPartitionPrivate::EvRangeResynced: {
                    using TEvent =
                        TEvNonreplPartitionPrivate::TEvRangeResynced;
                    auto* msg = event->template Get<TEvent>();
                    Cerr << "resynced range "
                        << DescribeRange(msg->Range) << Endl;
                    ResyncedRanges.push_back(msg->Range);

                    break;
                }
            }

            return TTestActorRuntime::DefaultObserverFunc(event);
        });
    }

    void SetStopAfterResyncedRangeCount(ui32 count)
    {
        StopAfterResyncedRangeCount = count;
    }

    void WaitForResyncedRangeCount(ui32 count)
    {
        TDispatchOptions options;
        options.CustomFinalCondition = [&]
        {
            return ResyncedRanges.size() >= count;
        };
        Runtime.DispatchEvents(options, ResyncNextRangeInterval);
    }

    void WaitForResyncFinished()
    {
        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvVolume::EvResyncFinished);
        Runtime.DispatchEvents(options, TDuration::Seconds(5));
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TTestEnv
{
    TTestActorRuntime& Runtime;
    const ui32 BlockSize;

    TActorId MirrorActorId;
    TActorId VolumeActorId;
    TStorageStatsServiceStatePtr StorageStatsServiceState;
    TDiskAgentStatePtr DiskAgentState;
    TVector<TDevices> Replicas;

    TStorageConfigPtr Config;
    TNonreplicatedPartitionConfigPtr PartConfig;
    TVector<TActorId> ReplicaActors;
    TActorId ActorId;
    ui64 RequestIdentityKey = 0;

    TResyncController ResyncController;

    TTestActorRuntime::TEventObserver PrevObs;
    TDeque<IEventHandlePtr> Caught;

    static void AddDevice(
        ui32 nodeId,
        ui32 blockCount,
        ui32 blockSize,
        TString name,
        TDevices& devices)
    {
        const auto k = blockSize / DefaultDeviceBlockSize;

        auto& device = *devices.Add();
        device.SetNodeId(nodeId);
        device.SetBlocksCount(blockCount * k);
        device.SetDeviceUUID(name);
        device.SetBlockSize(DefaultDeviceBlockSize);
    }

    static TDevices DefaultDevices(ui64 nodeId, ui32 blockSize)
    {
        TDevices devices;
        AddDevice(nodeId, 2048 * 4_KB / blockSize, blockSize, "vasya", devices);
        AddDevice(nodeId, 3072 * 4_KB / blockSize, blockSize, "petya", devices);
        //AddDevice(0, 1024 * 4_KB / blockSize, blockSize, "", devices);

        return devices;
    }

    static TDevices DefaultReplica(ui64 nodeId, ui32 blockSize, ui32 replicaId)
    {
        auto devices = DefaultDevices(nodeId, blockSize);
        for (auto& device: devices) {
            if (device.GetDeviceUUID()) {
                device.SetDeviceUUID(TStringBuilder() << device.GetDeviceUUID()
                    << "#" << replicaId);
            }
        }
        return devices;
    }

    explicit TTestEnv(
        TTestActorRuntime& runtime,
        NProto::TStorageServiceConfig storageConfigPatch = {},
        THashSet<TString> freshDeviceIds = {})
        : TTestEnv(
              runtime,
              DefaultBlockSize,
              DefaultDevices(runtime.GetNodeId(0), DefaultBlockSize),
              TVector<TDevices>{
                  DefaultReplica(runtime.GetNodeId(0), DefaultBlockSize, 1),
                  DefaultReplica(runtime.GetNodeId(0), DefaultBlockSize, 2),
              },
              std::move(freshDeviceIds),
              std::move(storageConfigPatch))
    {
    }

    TTestEnv(TTestActorRuntime& runtime, ui32 blockSize)
        : TTestEnv(
              runtime,
              blockSize,
              DefaultDevices(runtime.GetNodeId(0), blockSize),
              TVector<TDevices>{
                  DefaultReplica(runtime.GetNodeId(0), blockSize, 1),
                  DefaultReplica(runtime.GetNodeId(0), blockSize, 2),
              },
              {},
              NProto::TStorageServiceConfig())
    {
    }

    TTestEnv(
            TTestActorRuntime& runtime,
            ui32 blockSize,
            TDevices devices,
            TVector<TDevices> replicas,
            THashSet<TString> freshDeviceIds,
            NProto::TStorageServiceConfig storageConfigPatch,
            bool enableVolumeRequestId = false)
        : Runtime(runtime)
        , BlockSize(blockSize)
        , MirrorActorId(0, "YYY")
        , VolumeActorId(0, "VVV")
        , StorageStatsServiceState(MakeIntrusive<TStorageStatsServiceState>())
        , DiskAgentState(std::make_shared<TDiskAgentState>())
        , Replicas(std::move(replicas))
        , ResyncController(runtime)
    {
        SetupLogging();

        Runtime.SetRegistrationObserverFunc(
            [] (auto& runtime, const auto& parentId, const auto& actorId)
        {
            Y_UNUSED(parentId);
            runtime.EnableScheduleForActor(actorId);
        });

        NProto::TStorageServiceConfig storageConfig;
        storageConfig.SetMaxTimedOutDeviceStateDuration(20'000);
        storageConfig.SetNonReplicatedMinRequestTimeoutSSD(1'000);
        storageConfig.SetNonReplicatedMaxRequestTimeoutSSD(5'000);
        storageConfig.SetInitialRetryDelayForServiceRequests(10);
        storageConfig.SetAssignIdToWriteAndZeroRequestsEnabled(
            enableVolumeRequestId);
        storageConfig.SetRejectLateRequestsAtDiskAgentEnabled(
            enableVolumeRequestId);

        storageConfig.MergeFrom(storageConfigPatch);
        Config = std::make_shared<TStorageConfig>(
            std::move(storageConfig),
            std::make_shared<NFeatures::TFeaturesConfig>(
                NCloud::NProto::TFeaturesConfig())
        );

        auto nodeId = Runtime.GetNodeId(0);

        TDevices allDevices;
        for (const auto& d: devices) {
            allDevices.Add()->CopyFrom(d);
        }
        for (const auto& r: Replicas) {
            for (const auto& d: r) {
                allDevices.Add()->CopyFrom(d);
            }
        }

        DiskAgentState->EnableDataIntegrityValidation = true;
        Runtime.AddLocalService(
            MakeDiskAgentServiceId(nodeId),
            TActorSetupCmd(
                new TDiskAgentMock(allDevices, DiskAgentState),
                TMailboxType::Simple,
                0
            )
        );

        TNonreplicatedPartitionConfig::TNonreplicatedPartitionConfigInitParams
            params{
                ToLogicalBlocks(devices, BlockSize),
                TNonreplicatedPartitionConfig::TVolumeInfo{
                    .CreationTs = Now(),
                    // only SSD/HDD distinction matters
                    .MediaKind = NProto::STORAGE_MEDIA_SSD_MIRROR3,
                    .EncryptionMode = NProto::NO_ENCRYPTION},
                "test",
                BlockSize,
                VolumeActorId};
        params.FreshDeviceIds = std::move(freshDeviceIds);
        PartConfig =
            std::make_shared<TNonreplicatedPartitionConfig>(std::move(params));

        for (auto& replica: Replicas) {
            replica = ToLogicalBlocks(replica, BlockSize);
        }

        auto mirror = std::make_unique<TMirrorPartitionActor>(
            Config,
            CreateDiagnosticsConfig(),
            CreateProfileLogStub(),
            CreateBlockDigestGeneratorStub(),
            "", // rwClientId
            PartConfig,
            TMigrations(),
            Replicas,
            nullptr, // rdmaClient
            std::make_shared<TPartitionBudgetManager>(Config),
            VolumeActorId,
            TActorId(), // statActorId
            // resync actor id should be set since mirror actor should be aware
            // of the fact that resync is in progress
            TActorId(0, "nobody") // resyncActorId
        );

        Runtime.AddLocalService(
            MirrorActorId,
            TActorSetupCmd(mirror.release(), TMailboxType::Simple, 0)
        );

        AddReplica(PartConfig->Fork(PartConfig->GetDevices()), "ZZZ");
        for (size_t i = 0; i < Replicas.size(); ++i) {
            AddReplica(PartConfig->Fork(Replicas[i]), Sprintf("ZZZ%zu", i));
        }

        auto volume = std::make_unique<TDummyActor>();

        Runtime.AddLocalService(
            VolumeActorId,
            TActorSetupCmd(volume.release(), TMailboxType::Simple, 0)
        );

        auto diskRegistry = std::make_unique<TDummyActor>();

        Runtime.AddLocalService(
            MakeDiskRegistryProxyServiceId(),
            TActorSetupCmd(diskRegistry.release(), TMailboxType::Simple, 0)
        );

        Runtime.AddLocalService(
            MakeStorageStatsServiceId(),
            TActorSetupCmd(
                new TStorageStatsServiceMock(StorageStatsServiceState),
                TMailboxType::Simple,
                0
            )
        );

        SetupTabletServices(Runtime);
    }

    void SetupLogging()
    {
        Runtime.AppendToLogSettings(
            TBlockStoreComponents::START,
            TBlockStoreComponents::END,
            GetComponentName);

        for (ui32 i = TBlockStoreComponents::START; i < TBlockStoreComponents::END; ++i) {
           Runtime.SetLogPriority(i, NLog::PRI_INFO);
            Runtime.SetLogPriority(i, NLog::PRI_DEBUG);
        }
        Runtime.SetLogPriority(TBlockStoreComponents::PARTITION, NLog::PRI_DEBUG);
        // Runtime.SetLogPriority(NLog::InvalidComponent, NLog::PRI_DEBUG);
    }

    void StartResync(
        ui64 initialResyncIndex = 0,
        NProto::EResyncPolicy resyncPolicy =
            NProto::EResyncPolicy::RESYNC_POLICY_MINOR_AND_MAJOR_4MB)
    {
        auto actor = std::make_unique<TMirrorPartitionResyncActor>(
            Config,
            CreateDiagnosticsConfig(),
            CreateProfileLogStub(),
            CreateBlockDigestGeneratorStub(),
            "",   // rwClientId
            PartConfig,
            TMigrations(),
            Replicas,
            nullptr,   // rdmaClient
            std::make_shared<TPartitionBudgetManager>(Config),
            VolumeActorId,
            VolumeActorId,
            initialResyncIndex,
            resyncPolicy,
            false   // critOnChecksumMismatch
        );

        actor->SetRequestIdentityKey(RequestIdentityKey);

        ActorId = Runtime.Register(actor.release(), 0);
        Runtime.DispatchEvents({}, TDuration::Seconds(1));
    }

    TVector<TString> ReadMirror(TBlockRange64 range)
    {
        return ReadActor(MirrorActorId, range);
    }

    void WriteMirror(TBlockRange64 range, char fill)
    {
        WriteActor(MirrorActorId, range, fill);
    }

    TVector<TString> ReadReplica(int idx, TBlockRange64 range)
    {
        return ReadActor(ReplicaActors[idx], range);
    }

    void WriteReplica(int idx, TBlockRange64 range, char fill)
    {
        WriteActor(ReplicaActors[idx], range, fill);
    }

    TVector<TString> ReadActor(TActorId actorId, TBlockRange64 range)
    {
        TPartitionClient client(Runtime, actorId, BlockSize);
        TVector<TString> blocks;

        client.ReadBlocksLocal(
            range,
            TGuardedSgList(ResizeBlocks(
                blocks,
                range.Size(),
                TString(BlockSize, '\0')
            )));

        return blocks;
    }

    void WriteActor(TActorId actorId, TBlockRange64 range, char fill)
    {
        TPartitionClient client(Runtime, actorId, BlockSize);
        client.WriteBlocks(range, fill);
    }

    TPartitionDiskCounters GetMirrorCounters()
    {
        Runtime.AdvanceCurrentTime(UpdateCountersInterval);
        Runtime.DispatchEvents({}, TDuration::Seconds(1));
        Runtime.AdvanceCurrentTime(UpdateCountersInterval);
        Runtime.DispatchEvents({}, TDuration::Seconds(1));
        Runtime.AdvanceCurrentTime(UpdateCountersInterval);
        Runtime.DispatchEvents({}, TDuration::Seconds(1));

        return StorageStatsServiceState->Counters;
    }

    TPartitionDiskCounters GetAggregatedMirrorCounters()
    {
        Runtime.AdvanceCurrentTime(UpdateCountersInterval);
        Runtime.DispatchEvents({}, 10ms);
        Runtime.AdvanceCurrentTime(UpdateCountersInterval);
        Runtime.DispatchEvents({}, 10ms);
        Runtime.AdvanceCurrentTime(UpdateCountersInterval);
        Runtime.DispatchEvents({}, 10ms);

        return StorageStatsServiceState->AggregatedCounters;
    }

    void AddReplica(TNonreplicatedPartitionConfigPtr partConfig, TString name)
    {
        auto part = std::make_unique<TNonreplicatedPartitionActor>(
            Config,
            CreateDiagnosticsConfig(),
            partConfig,
            VolumeActorId,
            TActorId() // do not send stats
        );

        TActorId actorId(0, name);
        Runtime.AddLocalService(
            actorId,
            TActorSetupCmd(part.release(), TMailboxType::Simple, 0)
        );

        ReplicaActors.push_back(actorId);
    }

    void CatchEvents(THashSet<ui32> eventTypes)
    {
        PrevObs = Runtime.SetObserverFunc([=] (TAutoPtr<IEventHandle>& event) {
            if (eventTypes.contains(event->GetTypeRewrite())) {
                Caught.push_back(IEventHandlePtr(event.Release()));
                return TTestActorRuntime::EEventAction::DROP;
            }

            return TTestActorRuntime::DefaultObserverFunc(event);
        });
    }

    void CatchEvents(ui32 eventType)
    {
        CatchEvents(THashSet<ui32>{eventType});
    }

    void ModifyEvents(
        ui32 eventType,
        NActors::TTestActorRuntime::TEventObserver eventModifier)
    {
        PrevObs = Runtime.SetObserverFunc(
            [=](TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() == eventType) {
                    if (TTestActorRuntime::EEventAction::DROP ==
                        eventModifier(event))
                    {
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }

                return TTestActorRuntime::DefaultObserverFunc(event);
            });
    }

    void ReleaseEvents(bool restoreObs = true)
    {
        if (restoreObs) {
            Runtime.SetObserverFunc(std::move(PrevObs));
        }
        for (auto& ev: Caught) {
            Runtime.Send(ev.release());
        }
        Caught.clear();
    }

    void TestNoEvent(ui32 eventType)
    {
        Runtime.DispatchEvents({}, TInstant::MilliSeconds(10));
        auto evList = Runtime.CaptureEvents();
        for (auto& ev: evList) {
            UNIT_ASSERT(ev->GetTypeRewrite() != eventType);
        }
        Runtime.PushEventsFront(evList);
    }
};

struct TResyncMessageHandler
{
    TVector<ui64> VolumeRequestIds;
    ui64 ResyncRequestCount = 0;

    template <typename TEv>
    void Handle(TAutoPtr<IEventHandle>& event)
    {
        if (event->GetTypeRewrite() == TEv::EventType) {
            ResyncRequestCount += 1;
            auto* ev = static_cast<TEv*>(event->GetBase());
            VolumeRequestIds.emplace_back(GetVolumeRequestId(*ev));
        }
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TMirrorPartitionResyncTest)
{
    Y_UNIT_TEST(ShouldForwardWriteZeroRequests)
    {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        const auto range = TBlockRange64::WithLength(1024, 1024);

        env.ResyncController.SetStopAfterResyncedRangeCount(0);
        env.StartResync();

        TPartitionClient resyncClient(runtime, env.ActorId);

        // Check WriteBlocks
        {
            const ui64 cookie = 11;
            auto request = resyncClient.CreateWriteBlocksRequest(range, 'A');
            resyncClient.SendRequest(
                resyncClient.GetActorId(),
                std::move(request),
                cookie);
            using TResponse = TEvService::TEvWriteBlocksResponse;
            auto response = resyncClient.RecvResponse<TResponse>(cookie);
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        }

        for (const auto& block: env.ReadMirror(range)) {
            UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'A'), block);
        }
        for (size_t i = 0; i < env.ReplicaActors.size(); ++i) {
            for (const auto& block: env.ReadReplica(i, range)) {
                UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'A'), block);
            }
        }

        // Check WriteBlocksLocal
        {
            const ui64 cookie = 22;
            const TString data(DefaultBlockSize, 'B');
            auto request = resyncClient.CreateWriteBlocksLocalRequest(
                range,
                data);
            resyncClient.SendRequest(
                resyncClient.GetActorId(),
                std::move(request),
                cookie);
            using TResponse = TEvService::TEvWriteBlocksLocalResponse;
            auto response = resyncClient.RecvResponse<TResponse>(cookie);
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        }

        for (const auto& block: env.ReadMirror(range)) {
            UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'B'), block);
        }
        for (size_t i = 0; i < env.ReplicaActors.size(); ++i) {
            for (const auto& block: env.ReadReplica(i, range)) {
                UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'B'), block);
            }
        }

        // Check ZeroBlocks
        {
            const ui64 cookie = 33;
            auto request = resyncClient.CreateZeroBlocksRequest(range);
            resyncClient.SendRequest(
                resyncClient.GetActorId(),
                std::move(request),
                cookie);
            using TResponse = TEvService::TEvZeroBlocksResponse;
            auto response = resyncClient.RecvResponse<TResponse>(cookie);
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        }

        for (const auto& block: env.ReadMirror(range)) {
            UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, '\0'), block);
        }
        for (size_t i = 0; i < env.ReplicaActors.size(); ++i) {
            for (const auto& block: env.ReadReplica(i, range)) {
                UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, '\0'), block);
            }
        }

        // Check counters
        auto counters = env.GetMirrorCounters();

        UNIT_ASSERT_VALUES_EQUAL(3 * 2, counters.RequestCounters.WriteBlocks.Count);
        UNIT_ASSERT_VALUES_EQUAL(
            3 * 2 * DefaultBlockSize * range.Size(),
            counters.RequestCounters.WriteBlocks.RequestBytes);

        UNIT_ASSERT_VALUES_EQUAL(3 * 1, counters.RequestCounters.ZeroBlocks.Count);
        UNIT_ASSERT_VALUES_EQUAL(
            3 * 1 * DefaultBlockSize * range.Size(),
            counters.RequestCounters.ZeroBlocks.RequestBytes);
    }

    Y_UNIT_TEST(ShouldSendStatisticsDuringResync)
    {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        const auto range = TBlockRange64::WithLength(0, 1024);

        env.ResyncController.SetStopAfterResyncedRangeCount(0);
        env.StartResync();

        TPartitionClient resyncClient(runtime, env.ActorId);

        {
            const ui64 cookie = 11;
            auto request = resyncClient.CreateReadBlocksRequest(range);
            resyncClient.SendRequest(
                resyncClient.GetActorId(),
                std::move(request),
                cookie);

            runtime.DispatchEvents({}, 1s);

            runtime.SetObserverFunc(TTestActorRuntime::DefaultObserverFunc);

            using TResponse = TEvService::TEvReadBlocksResponse;
            auto response = resyncClient.RecvResponse<TResponse>(cookie);
            UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
        }

        // Check counters
        auto counters = env.GetAggregatedMirrorCounters();

        UNIT_ASSERT_VALUES_EQUAL(1, counters.RequestCounters.ReadBlocks.Count);
        UNIT_ASSERT_VALUES_EQUAL(
            DefaultBlockSize * range.Size(),
            counters.RequestCounters.ReadBlocks.RequestBytes);
    }

    void ShouldUseDataIntegrityChecksums(
        NProto::EResyncPolicy resyncPolicy,
        bool multiBlockCorruption)
    {
        constexpr ui32 BlockSize = 4_KB;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, BlockSize);

        const auto range =
            TBlockRange64::WithLength(0, 5120 * 4_KB / BlockSize);

        env.WriteMirror(range, 'A');
        env.WriteReplica(1, range, 'B');
        env.WriteReplica(2, range, 'B');

        // Corrupt multiple blocks to engage blobk by block resyncing logic.
        if (multiBlockCorruption) {
            env.WriteReplica(0, TBlockRange64::WithLength(0, 1), '0');
            env.WriteReplica(1, TBlockRange64::WithLength(0, 1), '0');

            env.WriteReplica(1, TBlockRange64::WithLength(1, 1), '1');
            env.WriteReplica(2, TBlockRange64::WithLength(1, 1), '1');

            env.WriteReplica(0, TBlockRange64::WithLength(2, 1), '2');
            env.WriteReplica(2, TBlockRange64::WithLength(2, 1), '2');
        }

        TVector<NProto::TChecksum> checksums;
        auto selectMajorityChecksum = [&]() -> NProto::TChecksum
        {
            if (resyncPolicy == NProto::RESYNC_POLICY_MINOR_AND_MAJOR_4MB) {
                return checksums.back();
            }

            struct TChecksumComparator
            {
                bool operator()(
                    const NProto::TChecksum& a,
                    const NProto::TChecksum& b) const
                {
                    return std::make_pair(a.GetChecksum(), a.GetByteCount()) <
                           std::make_pair(b.GetChecksum(), b.GetByteCount());
                }
            };
            TMap<NProto::TChecksum, ui32, TChecksumComparator> checksumCount;
            for (size_t i = checksums.size() - 3; i < checksums.size(); ++i) {
                checksumCount[checksums[i]]++;
            }
            UNIT_ASSERT_VALUES_EQUAL(2, checksumCount.size());
            return FindIfPtr(
                       checksumCount,
                       [](const auto& item) { return item.second > 1; })
                ->first;
        };

        bool seenWrites = false;
        runtime.SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event) -> bool
            {
                switch (event->GetTypeRewrite()) {
                    case TEvDiskAgent::EvReadDeviceBlocksResponse: {
                        auto* msg = event->Get<
                            TEvDiskAgent::TEvReadDeviceBlocksResponse>();
                        UNIT_ASSERT(msg->Record.HasChecksum());
                        checksums.push_back(msg->Record.GetChecksum());
                        break;
                    }
                    case TEvDiskAgent::EvWriteDeviceBlocksRequest: {
                        seenWrites = true;
                        auto* msg = event->Get<
                            TEvDiskAgent::TEvWriteDeviceBlocksRequest>();
                        UNIT_ASSERT(msg->Record.HasChecksum());
                        UNIT_ASSERT(!checksums.empty());
                        const auto expectedChecksum =
                            multiBlockCorruption ? CalculateChecksum(
                                                       msg->Record.GetBlocks(),
                                                       BlockSize)
                                                 : selectMajorityChecksum();

                        // The first checksum should be calculated after the
                        // block by block resync.
                        if (multiBlockCorruption && checksums.size() == 3) {
                            UNIT_ASSERT(!MessageDifferencer::Equals(
                                expectedChecksum,
                                checksums.back()));
                        }
                        UNIT_ASSERT_C(
                            MessageDifferencer::Equals(
                                msg->Record.GetChecksum(),
                                expectedChecksum),
                            TStringBuilder()
                                << "Checksum mismatch: "
                                << expectedChecksum.ShortUtf8DebugString()
                                       .Quote()
                                << " != "
                                << msg->Record.GetChecksum()
                                       .ShortUtf8DebugString()
                                       .Quote());
                        break;
                    }
                    default:
                        break;
                }
                return false;
            });

        env.StartResync(0, resyncPolicy);
        env.ResyncController.WaitForResyncedRangeCount(5);
        UNIT_ASSERT(env.ResyncController.ResyncFinished);
        UNIT_ASSERT(seenWrites);
        const ui32 expectedChecksumsCount =
            resyncPolicy == NProto::RESYNC_POLICY_MINOR_AND_MAJOR_BLOCK_BY_BLOCK
                ? 15
                : 5;
        UNIT_ASSERT_VALUES_EQUAL(expectedChecksumsCount, checksums.size());
    }

    Y_UNIT_TEST(ShouldUseDataIntegrityChecksums_4MB)
    {
        ShouldUseDataIntegrityChecksums(
            NProto::RESYNC_POLICY_MINOR_AND_MAJOR_4MB,
            false);
    }

    Y_UNIT_TEST(ShouldUseDataIntegrityChecksums_BlockByBlock)
    {
        ShouldUseDataIntegrityChecksums(
            NProto::RESYNC_POLICY_MINOR_AND_MAJOR_BLOCK_BY_BLOCK,
            false);
    }

    Y_UNIT_TEST(
        ShouldUseDataIntegrityChecksums_BlockByBlock_MultiBlockCorruption)
    {
        ShouldUseDataIntegrityChecksums(
            NProto::RESYNC_POLICY_MINOR_AND_MAJOR_BLOCK_BY_BLOCK,
            true);
    }

    void DoTestShouldResyncWholeDisk(
        ui32 blockSize,
        NProto::EResyncPolicy resyncPolicy)
    {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, blockSize);

        const auto range = TBlockRange64::WithLength(0, 5120 * 4_KB / blockSize);

        env.WriteMirror(range, 'A');
        env.WriteReplica(1, range, 'B');
        env.WriteReplica(2, range, 'B');

        env.StartResync(0, resyncPolicy);
        env.ResyncController.WaitForResyncedRangeCount(5);
        UNIT_ASSERT(env.ResyncController.ResyncFinished);

        // Trigger sequential reading from different replicas
        for (const auto& block: env.ReadMirror(range)) {
            UNIT_ASSERT_VALUES_EQUAL(TString(blockSize, 'B'), block);
        }
        for (const auto& block: env.ReadMirror(range)) {
            UNIT_ASSERT_VALUES_EQUAL(TString(blockSize, 'B'), block);
        }
        for (const auto& block: env.ReadMirror(range)) {
            UNIT_ASSERT_VALUES_EQUAL(TString(blockSize, 'B'), block);
        }

        // Check individual replicas
        for (size_t i = 0; i < env.ReplicaActors.size(); ++i) {
            for (const auto& block: env.ReadReplica(i, range)) {
                UNIT_ASSERT_VALUES_EQUAL(TString(blockSize, 'B'), block);
            }
        }

        const ui32 expectedResyncRangeSize = 4_MB;
        for (const auto& resyncRange: env.ResyncController.ResyncedRanges) {
            UNIT_ASSERT_VALUES_EQUAL(
                expectedResyncRangeSize,
                resyncRange.Size() * blockSize);
        }
        UNIT_ASSERT_VALUES_EQUAL(5, env.ResyncController.ResyncedRanges.size());
    }

    Y_UNIT_TEST(ShouldResyncWholeDisk_MINOR_4MB)
    {
        DoTestShouldResyncWholeDisk(4_KB, NProto::RESYNC_POLICY_MINOR_4MB);
        DoTestShouldResyncWholeDisk(128_KB, NProto::RESYNC_POLICY_MINOR_4MB);
    }

    Y_UNIT_TEST(ShouldResyncWholeDisk_MINOR_AND_MAJOR_4MB)
    {
        DoTestShouldResyncWholeDisk(
            4_KB,
            NProto::RESYNC_POLICY_MINOR_AND_MAJOR_4MB);
        DoTestShouldResyncWholeDisk(
            128_KB,
            NProto::RESYNC_POLICY_MINOR_AND_MAJOR_4MB);
    }

    Y_UNIT_TEST(ShouldResyncWholeDisk_MINOR_BLOCK_BY_BLOCK)
    {
        DoTestShouldResyncWholeDisk(
            4_KB,
            NProto::RESYNC_POLICY_MINOR_BLOCK_BY_BLOCK);
        DoTestShouldResyncWholeDisk(
            128_KB,
            NProto::RESYNC_POLICY_MINOR_BLOCK_BY_BLOCK);
    }

    Y_UNIT_TEST(ShouldResyncWholeDisk_MINOR_AND_MAJOR_BLOCK_BY_BLOCK)
    {
        DoTestShouldResyncWholeDisk(
            4_KB,
            NProto::RESYNC_POLICY_MINOR_AND_MAJOR_BLOCK_BY_BLOCK);
        DoTestShouldResyncWholeDisk(
            128_KB,
            NProto::RESYNC_POLICY_MINOR_AND_MAJOR_BLOCK_BY_BLOCK);
    }

    void DoTestShouldResyncWholeDiskWithMajor(
        ui32 blockSize,
        NProto::EResyncPolicy resyncPolicy)
    {
        using EResyncPolicy = NProto::EResyncPolicy;

        // When fixing a major error, the result will vary depending on the
        // policy.
        // 1. RESYNC_POLICY_MINOR_4_MB will not fix 4MB, we get 'AAAA...' in
        //    first, 'BBBB...' in second and 'CBBB...' in third replica
        // 2. RESYNC_POLICY_MINOR_AND_MAJOR_4_MB will select the first replica
        //    for all 4MB and we will get 'AAAA' in all replicas
        // 3. RESYNC_POLICY_MINOR_BLOCK_BY_BLOCK will fix all blocks with minor
        //    errors and we will get 'ABBB...' in first replica, 'BBBB...' in
        //    second and 'CBBBB...' in third
        // 4. RESYNC_POLICY_MINOR_AND_MAJOR_BLOCK_BY_BLOCK the heuristic
        //    will work well and we will get 'BBBB...' in all replicas

        TTestBasicRuntime runtime;
        TTestEnv env(runtime, blockSize);

        const auto range = TBlockRange64::WithLength(0, 5120 * 4_KB / blockSize);
        const auto range4MB = TBlockRange64::WithLength(0, 4_MB / blockSize);

        env.WriteMirror(range, 'A');
        env.WriteReplica(1, range, 'B');
        env.WriteReplica(2, range, 'B');
        env.WriteReplica(2, TBlockRange64::MakeOneBlock(0), 'C');

        env.StartResync(0, resyncPolicy);
        env.ResyncController.WaitForResyncedRangeCount(5);
        UNIT_ASSERT(env.ResyncController.ResyncFinished);

        // Check individual replicas
        auto blocks0 = env.ReadReplica(0, range);
        auto blocks1 = env.ReadReplica(1, range);
        auto blocks2 = env.ReadReplica(2, range);
        for (size_t i = 0; i < blocks0.size(); ++i ) {
            char expected0 = 'B';
            char expected1 = 'B';
            char expected2 = 'B';
            if (i == 0) {
                switch (resyncPolicy) {
                    case EResyncPolicy::RESYNC_POLICY_MINOR_4MB: {
                        expected0 = 'A';
                        expected2 = 'C';
                    } break;
                    case EResyncPolicy::RESYNC_POLICY_MINOR_AND_MAJOR_4MB: {
                        expected0 = 'A';
                        expected1 = 'A';
                        expected2 = 'A';
                    } break;
                    case NProto::RESYNC_POLICY_MINOR_BLOCK_BY_BLOCK: {
                        expected0 = 'A';
                        expected2 = 'C';
                    } break;
                    case NProto::RESYNC_POLICY_MINOR_AND_MAJOR_BLOCK_BY_BLOCK:
                        break;
                }
            }
            if (i > 0 && range4MB.Contains(i)) {
                switch (resyncPolicy) {
                    case EResyncPolicy::RESYNC_POLICY_MINOR_4MB: {
                        expected0 = 'A';
                    } break;
                    case EResyncPolicy::RESYNC_POLICY_MINOR_AND_MAJOR_4MB: {
                        expected0 = 'A';
                        expected1 = 'A';
                        expected2 = 'A';
                    } break;
                    case NProto::RESYNC_POLICY_MINOR_BLOCK_BY_BLOCK:
                    case NProto::RESYNC_POLICY_MINOR_AND_MAJOR_BLOCK_BY_BLOCK:
                        break;
                }
            }

            UNIT_ASSERT_VALUES_EQUAL(TString(blockSize, expected0), blocks0[i]);
            UNIT_ASSERT_VALUES_EQUAL(TString(blockSize, expected1), blocks1[i]);
            UNIT_ASSERT_VALUES_EQUAL(TString(blockSize, expected2), blocks2[i]);
        }

        const ui32 expectedResyncRangeSize = 4_MB;
        for (const auto& resyncRange: env.ResyncController.ResyncedRanges) {
            UNIT_ASSERT_VALUES_EQUAL(
                expectedResyncRangeSize,
                resyncRange.Size() * blockSize);
        }
        UNIT_ASSERT_VALUES_EQUAL(5, env.ResyncController.ResyncedRanges.size());
    }

    Y_UNIT_TEST(ShouldResyncWholeDiskWithMajor_MINOR_4MB)
    {
        DoTestShouldResyncWholeDiskWithMajor(
            4_KB,
            NProto::RESYNC_POLICY_MINOR_4MB);
        DoTestShouldResyncWholeDiskWithMajor(
            128_KB,
            NProto::RESYNC_POLICY_MINOR_4MB);
    }

    Y_UNIT_TEST(ShouldResyncWholeDiskWithMajor_MINOR_AND_MAJOR_4MB)
    {
        DoTestShouldResyncWholeDiskWithMajor(
            4_KB,
            NProto::RESYNC_POLICY_MINOR_AND_MAJOR_4MB);
        DoTestShouldResyncWholeDiskWithMajor(
            128_KB,
            NProto::RESYNC_POLICY_MINOR_AND_MAJOR_4MB);
    }

    Y_UNIT_TEST(ShouldResyncWholeDiskWithMajor_MINOR_BLOCK_BY_BLOCK)
    {
        DoTestShouldResyncWholeDiskWithMajor(
            4_KB,
            NProto::RESYNC_POLICY_MINOR_BLOCK_BY_BLOCK);

        DoTestShouldResyncWholeDiskWithMajor(
            128_KB,
            NProto::RESYNC_POLICY_MINOR_BLOCK_BY_BLOCK);
    }

    Y_UNIT_TEST(ShouldResyncWholeDiskWithMajor_MINOR_AND_MAJOR_BLOCK_BY_BLOCK)
    {
        DoTestShouldResyncWholeDiskWithMajor(
            4_KB,
            NProto::RESYNC_POLICY_MINOR_AND_MAJOR_BLOCK_BY_BLOCK);
        DoTestShouldResyncWholeDiskWithMajor(
            128_KB,
            NProto::RESYNC_POLICY_MINOR_AND_MAJOR_BLOCK_BY_BLOCK);
    }

    Y_UNIT_TEST(ShouldResyncFromStartIndex)
    {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        const auto diskRange = TBlockRange64::WithLength(0, 5120);
        const auto resyncRange = TBlockRange64::WithLength(1024, 4096);
        const ui64 startIndex = resyncRange.Start;

        env.WriteMirror(diskRange, 'A');
        env.WriteReplica(1, diskRange, 'B');
        env.WriteReplica(2, diskRange, 'B');

        env.StartResync(startIndex);
        env.ResyncController.WaitForResyncedRangeCount(4);
        UNIT_ASSERT(env.ResyncController.ResyncFinished);

        // This range should not be resynced
        for (const auto& block: env.ReadReplica(
                 0,
                 TBlockRange64::WithLength(0, startIndex)))
        {
            UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'A'), block);
        }
        for (const auto& block: env.ReadReplica(
                 1,
                 TBlockRange64::WithLength(0, startIndex)))
        {
            UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'B'), block);
        }
        for (const auto& block: env.ReadReplica(
                 2,
                 TBlockRange64::WithLength(0, startIndex)))
        {
            UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'B'), block);
        }

        // This range should be resynced
        for (const auto& block: env.ReadReplica(0, resyncRange)) {
            UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'B'), block);
        }
        for (const auto& block: env.ReadReplica(1, resyncRange)) {
            UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'B'), block);
        }
        for (const auto& block: env.ReadReplica(2, resyncRange)) {
            UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'B'), block);
        }
    }

    Y_UNIT_TEST(ShouldCorrectlyHandleWriteRequestCounter)
    {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        const auto range = TBlockRange64::WithLength(0, 1024);

        env.RequestIdentityKey = 42;
        env.StartResync();

        env.WriteActor(env.ActorId, range, 'A');

        // Check individual replicas
        for (size_t i = 0; i < env.ReplicaActors.size(); ++i) {
            for (const auto& block: env.ReadReplica(i, range)) {
                UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'A'), block);
            }
        }
    }

    Y_UNIT_TEST(ShouldRejectIntersectingWriteZero)
    {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        env.CatchEvents(TEvNonreplPartitionPrivate::EvChecksumBlocksRequest);

        env.StartResync();

        auto range = TBlockRange64::WithLength(100, 100);

        TPartitionClient client(runtime, env.ActorId);

        // Check WriteBlocks
        {
            client.SendWriteBlocksRequest(range, 'A');
            auto response = client.RecvWriteBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
            UNIT_ASSERT_STRING_CONTAINS(response->GetErrorReason(), "intersects");
        }

        // Check WriteBlocksLocal
        {
            client.SendWriteBlocksLocalRequest(range, TString(DefaultBlockSize, 'A'));
            auto response = client.RecvWriteBlocksLocalResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
            UNIT_ASSERT_STRING_CONTAINS(response->GetErrorReason(), "intersects");
        }

        // Check ZeroBlocks
        {
            client.SendZeroBlocksRequest(range);
            auto response = client.RecvZeroBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
            UNIT_ASSERT_STRING_CONTAINS(response->GetErrorReason(), "intersects");
        }
    }

    Y_UNIT_TEST(ShouldPostponeResyncIfIntersectingWritePending)
    {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        const auto diskRange = TBlockRange64::WithLength(0, 5120);

        env.WriteReplica(0, diskRange, 'A');
        env.WriteReplica(1, diskRange, 'B');
        env.WriteReplica(2, diskRange, 'B');

        const auto range = TBlockRange64::WithLength(1100, 100);

        enum {
            INIT,
            FIRST_RANGE_RESYNCED,
            MIRROR_WRITE_STARTED,
            MIRROR_WRITE_COMPLETED,
        } state = INIT;

        ui32 writeDelay = 0;
        ui32 rangeCount = 0;

        runtime.SetReschedulingDelay(ResyncNextRangeInterval);

        runtime.SetObserverFunc([&state, &writeDelay, &rangeCount] (TAutoPtr<IEventHandle>& event) {
            switch (state) {
                case INIT: {
                    if (event->GetTypeRewrite() == TEvNonreplPartitionPrivate::EvRangeResynced) {
                        state = FIRST_RANGE_RESYNCED;
                        rangeCount++;
                        return TTestActorRuntime::EEventAction::RESCHEDULE;
                    }
                    break;
                }

                case FIRST_RANGE_RESYNCED: {
                    if (event->GetTypeRewrite() == TEvService::EvWriteBlocksRequest) {
                        state = MIRROR_WRITE_STARTED;
                    }
                    if (event->GetTypeRewrite() == TEvNonreplPartitionPrivate::EvRangeResynced) {
                        // Postpone second range resync until mirror write started
                        return TTestActorRuntime::EEventAction::RESCHEDULE;
                    }
                    break;
                }

                case MIRROR_WRITE_STARTED: {
                    if (event->GetTypeRewrite() == TEvNonreplPartitionPrivate::EvWriteOrZeroCompleted) {
                        state = MIRROR_WRITE_COMPLETED;
                    }
                    if (event->GetTypeRewrite() == TEvService::EvWriteBlocksRequest) {
                        if (writeDelay++ < 100) {
                            // Delay mirror write to let resync actor read old data
                            return TTestActorRuntime::EEventAction::RESCHEDULE;
                        }
                    }
                    if (event->GetTypeRewrite() == TEvService::EvWriteBlocksLocalRequest) {
                        // Postpone resync write until mirror write completed
                        return TTestActorRuntime::EEventAction::RESCHEDULE;
                    }
                    break;
                }

                case MIRROR_WRITE_COMPLETED: {
                    if (event->GetTypeRewrite() == TEvNonreplPartitionPrivate::EvRangeResynced) {
                        rangeCount++;
                    }
                    break;
                }
            }

            return TTestActorRuntime::DefaultObserverFunc(event);
        });

        env.StartResync();
        env.WriteActor(env.ActorId, range, 'C');

        while (rangeCount < 5) {
            runtime.DispatchEvents({}, ResyncNextRangeInterval);
        }

        for (size_t i = 0; i < env.ReplicaActors.size(); ++i) {
            auto blocks = env.ReadReplica(i, diskRange);
            for (size_t index = 0; index < blocks.size(); ++index) {
                if (range.Contains(index)) {
                    UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'C'), blocks[index]);
                } else {
                    UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'B'), blocks[index]);
                }
            }
        }
    }

    Y_UNIT_TEST(ShouldForwardReadIfResyncFinished)
    {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        const auto diskRange = TBlockRange64::WithLength(0, 5120);
        const auto range = TBlockRange64::WithLength(100, 100);

        env.WriteReplica(0, diskRange, 'A');
        env.WriteReplica(1, diskRange, 'B');
        env.WriteReplica(2, diskRange, 'B');

        env.StartResync();
        env.ResyncController.WaitForResyncedRangeCount(5);
        UNIT_ASSERT(env.ResyncController.ResyncFinished);

        // Trigger sequential reading from different replicas
        for (const auto& block: env.ReadActor(env.ActorId, range)) {
            UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'B'), block);
        }
        for (const auto& block: env.ReadActor(env.ActorId, range)) {
            UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'B'), block);
        }
        for (const auto& block: env.ReadActor(env.ActorId, range)) {
            UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'B'), block);
        }
    }

    Y_UNIT_TEST(ShouldForwardReadIfRangeResynced)
    {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        const auto diskRange = TBlockRange64::WithLength(0, 5120);
        const auto range = TBlockRange64::WithLength(100, 100);

        env.WriteReplica(0, diskRange, 'A');
        env.WriteReplica(1, diskRange, 'B');
        env.WriteReplica(2, diskRange, 'B');

        env.ResyncController.SetStopAfterResyncedRangeCount(1);

        env.StartResync();

        env.ResyncController.WaitForResyncedRangeCount(1);
        UNIT_ASSERT(!env.ResyncController.ResyncFinished);

        // Trigger sequential reading from different replicas
        for (const auto& block: env.ReadActor(env.ActorId, range)) {
            UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'B'), block);
        }
        for (const auto& block: env.ReadActor(env.ActorId, range)) {
            UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'B'), block);
        }
        for (const auto& block: env.ReadActor(env.ActorId, range)) {
            UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'B'), block);
        }

        // Check that after resync request to first replica get correct response
        {
            TPartitionClient client(runtime, env.ActorId);

            auto response = client.ReadBlocks(range, 1);
            const auto& blocks = response->Record.GetBlocks();
            UNIT_ASSERT_VALUES_EQUAL(100, blocks.BuffersSize());
            for (ui32 i = 0; i < 100; ++i) {
                UNIT_ASSERT_VALUES_EQUAL(
                    TString(DefaultBlockSize, 'B'),
                    blocks.GetBuffers(i));
            }
        }

        // Make sure resync process is stopped after first range
        for (const auto& block: env.ReadReplica(
                 0,
                 TBlockRange64::MakeClosedInterval(1024, diskRange.End)))
        {
            UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'A'), block);
        }
    }

    Y_UNIT_TEST(ShouldPostponeReadIfRangeNotResynced)
    {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        env.CatchEvents(TEvNonreplPartitionPrivate::EvChecksumBlocksRequest);

        env.StartResync();

        auto range = TBlockRange64::WithLength(100, 100);

        TPartitionClient client(runtime, env.ActorId);
        env.WriteReplica(0, range, 'A');
        env.WriteReplica(1, range, 'B');
        env.WriteReplica(2, range, 'B');

        // Check ReadBlocks

        {
            client.SendReadBlocksRequest(range);
            env.TestNoEvent(TEvService::EvReadBlocksResponse);

            env.ReleaseEvents();
            env.ResyncController.WaitForResyncedRangeCount(1);

            auto response = client.RecvReadBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
            for (ui32 i = 0; i < range.Size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(
                    TString(DefaultBlockSize, 'B'),
                    response->Record.GetBlocks().GetBuffers(i));
            }
        }
    }

    Y_UNIT_TEST(ShouldPostponeReadFromOneReplicaIfRangeNotResynced)
    {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        env.CatchEvents(TEvNonreplPartitionPrivate::EvChecksumBlocksRequest);

        env.StartResync();

        auto range = TBlockRange64::WithLength(100, 100);

        TPartitionClient client(runtime, env.ActorId);
        env.WriteReplica(0, range, 'A');
        env.WriteReplica(1, range, 'B');
        env.WriteReplica(2, range, 'B');

        // Check ReadBlocks from first replica

        {
            client.SendReadBlocksRequest(range, 1);
            env.TestNoEvent(TEvService::EvReadBlocksResponse);

            env.ReleaseEvents();
            env.ResyncController.WaitForResyncedRangeCount(1);

            auto response = client.RecvReadBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
            for (ui32 i = 0; i < range.Size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(
                    TString(DefaultBlockSize, 'B'),
                    response->Record.GetBlocks().GetBuffers(i));
            }
        }
    }

    Y_UNIT_TEST(ShouldPostponeReadFromAllReplicaIfRangeNotResynced)
    {
        constexpr ui32 replicaCount = 3;

        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        env.CatchEvents(TEvNonreplPartitionPrivate::EvChecksumBlocksRequest);

        env.StartResync();

        auto range = TBlockRange64::WithLength(100, 100);

        TPartitionClient client(runtime, env.ActorId);
        env.WriteReplica(0, range, 'A');
        env.WriteReplica(1, range, 'C');
        env.WriteReplica(2, range, 'C');

        {
            client.SendReadBlocksRequest(range, 0, replicaCount);
            env.TestNoEvent(TEvService::EvReadBlocksResponse);

            env.ReleaseEvents();
            env.ResyncController.WaitForResyncedRangeCount(1);

            auto response = client.RecvReadBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
            for (ui32 i = 0; i < range.Size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(
                    TString(DefaultBlockSize, 'C'),
                    response->Record.GetBlocks().GetBuffers(i));
            }
        }
    }

    Y_UNIT_TEST(ShouldRejectPostponedReadIfRangeResyncFailed)
    {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        env.CatchEvents({
            TEvNonreplPartitionPrivate::EvChecksumBlocksResponse,
            TEvNonreplPartitionPrivate::EvRangeResynced,
        });

        env.StartResync();

        auto range = TBlockRange64::WithLength(100, 100);

        TPartitionClient client(runtime, env.ActorId);
        env.WriteReplica(0, range, 'A');
        env.WriteReplica(1, range, 'B');
        env.WriteReplica(2, range, 'B');

        // Check ReadBlocks

        {
            client.SendReadBlocksRequest(range);
            // no response - EvChecksumBlocksResponse-s are suspended
            env.TestNoEvent(TEvService::EvReadBlocksResponse);

            // changing response code for EvChecksumBlocksResponse-s to E_IO
            // affects both fast path and resync since they started in parallel
            for (auto& ev: env.Caught) {
                UNIT_ASSERT_VALUES_EQUAL(
                    static_cast<int>(TEvNonreplPartitionPrivate::EvChecksumBlocksResponse),
                    static_cast<int>(ev->GetTypeRewrite()));
                using TEvent =
                    TEvNonreplPartitionPrivate::TEvChecksumBlocksResponse;
                auto* msg = ev->template Get<TEvent>();
                *msg->Record.MutableError() = MakeError(E_IO, "request failed");
            }

            UNIT_ASSERT(env.Caught.size() > 0);

            // sending env.Caught - fast path request should fail, we should
            // transition to slow path, which should also fail due to resync failure
            env.ReleaseEvents(false);
            while (env.Caught.empty()) {
                runtime.DispatchEvents({}, ResyncNextRangeInterval);
            }
            for (auto& ev: env.Caught) {
                UNIT_ASSERT_VALUES_EQUAL(
                    static_cast<int>(TEvNonreplPartitionPrivate::EvRangeResynced),
                    static_cast<int>(ev->GetTypeRewrite()));
            }
            UNIT_ASSERT(env.Caught.size() > 0);

            // unblocking EvRangeResynced
            env.ReleaseEvents(true);

            // read fails because both fast path and resync failed
            auto response = client.RecvReadBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_REJECTED,
                response->GetStatus(),
                response->GetErrorReason());

            // the next read should succeed because the next resync succeeds
            client.SendReadBlocksRequest(range);
            env.ResyncController.WaitForResyncedRangeCount(1);
            response = client.RecvReadBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
        }
    }

    Y_UNIT_TEST(ShouldPostponeLocalReadIfRangeNotResynced)
    {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        env.CatchEvents(TEvNonreplPartitionPrivate::EvChecksumBlocksRequest);

        env.StartResync();

        auto range = TBlockRange64::WithLength(100, 100);

        TPartitionClient client(runtime, env.ActorId);
        env.WriteReplica(0, range, 'A');
        env.WriteReplica(1, range, 'B');
        env.WriteReplica(2, range, 'B');

        // Check ReadBlocksLocal
        {
            TVector<TString> blocks;

            client.SendReadBlocksLocalRequest(
                range,
                TGuardedSgList(ResizeBlocks(
                    blocks,
                    range.Size(),
                    TString(DefaultBlockSize, '\0')
                )));
            env.TestNoEvent(TEvService::EvReadBlocksResponse);

            env.ReleaseEvents();
            env.ResyncController.WaitForResyncedRangeCount(1);

            auto response = client.RecvReadBlocksLocalResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
            for (ui32 i = 0; i < range.Size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(
                    TString(DefaultBlockSize, 'B'),
                    blocks[i]);
            }
        }
    }

    Y_UNIT_TEST(ShouldResyncRangeOnReadRequest)
    {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        const auto diskRange = TBlockRange64::WithLength(0, 5120);
        const auto range = TBlockRange64::WithLength(2100, 100);

        env.WriteReplica(0, diskRange, 'A');
        env.WriteReplica(1, diskRange, 'B');
        env.WriteReplica(2, diskRange, 'B');

        env.ResyncController.SetStopAfterResyncedRangeCount(0);
        env.StartResync();

        // Trigger resync on read
        TPartitionClient client(runtime, env.ActorId);
        client.SendReadBlocksRequest(range);
        env.TestNoEvent(TEvService::EvReadBlocksResponse);

        // Consecutive reads should be rejected as well
        client.SendReadBlocksRequest(range);
        env.TestNoEvent(TEvService::EvReadBlocksResponse);

        // Let resync continue
        env.ResyncController.SetStopAfterResyncedRangeCount(2);
        env.ResyncController.WaitForResyncedRangeCount(2);
        UNIT_ASSERT(!env.ResyncController.ResyncFinished);

        // Now our reads should succeed
        for (ui32 i = 0; i < 2; ++i) {
            auto response = client.RecvReadBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());
            UNIT_ASSERT_VALUES_EQUAL(
                range.Size(),
                response->Record.GetBlocks().BuffersSize());
            for (const auto& buffer: response->Record.GetBlocks().GetBuffers()) {
                UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'B'), buffer);
            }
        }

        // Check individual replicas
        for (size_t i = 0; i < env.ReplicaActors.size(); ++i) {
            for (const auto& block: env.ReadReplica(i, range)) {
                UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'B'), block);
            }
        }

        // Check that only the read range and the first range were resynced
        auto blocks = env.ReadReplica(0, diskRange);
        for (ui32 index = 0; index < blocks.size(); ++index) {
            if ((index >= 1024 && index < 2048) || index >= 3072) {
                UNIT_ASSERT_VALUES_EQUAL(
                    TString(DefaultBlockSize, 'A'),
                    blocks[index]);
            }
        }

        // Let resync finish
        env.ResyncController.SetStopAfterResyncedRangeCount(5);
        env.ResyncController.WaitForResyncedRangeCount(5);
        env.ResyncController.WaitForResyncFinished();
        UNIT_ASSERT(env.ResyncController.ResyncFinished);

        // Check that the whole disk is resynced
        for (size_t i = 0; i < env.ReplicaActors.size(); ++i) {
            for (const auto& block: env.ReadReplica(i, diskRange)) {
                UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'B'), block);
            }
        }
    }

    Y_UNIT_TEST(ShouldReadFastPathOnReadRequestDuringResync)
    {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        const auto diskRange = TBlockRange64::WithLength(0, 5120);
        // This range should have identical content even before resync
        const auto fastPathRange = TBlockRange64::WithLength(2100, 100);
        // This range has default content, which is different before resync
        const auto slowPathRange = TBlockRange64::WithLength(3100, 200);

        env.WriteReplica(0, diskRange, 'A');
        env.WriteReplica(1, diskRange, 'B');
        env.WriteReplica(2, diskRange, 'B');

        env.WriteReplica(0, fastPathRange, 'A');
        env.WriteReplica(1, fastPathRange, 'A');
        env.WriteReplica(2, fastPathRange, 'A');

        env.ResyncController.SetStopAfterResyncedRangeCount(0);
        env.StartResync();

        TPartitionClient client(runtime, env.ActorId);

        //////////////////////////////////////////////////////////////////////
        // Fast path read attempts use one checksum request per mirror
        // Here we're going to make 2 reqs, and count from 0
        env.ResyncController.SetStopAfterResyncedRangeCount(4);
        // This read succeeds immediately
        client.SendReadBlocksRequest(fastPathRange);
        auto response = client.RecvReadBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->GetStatus(),
            response->GetErrorReason());
        UNIT_ASSERT_VALUES_EQUAL(
            fastPathRange.Size(),
            response->Record.GetBlocks().BuffersSize());

        for (const auto& buffer: response->Record.GetBlocks().GetBuffers()) {
            UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'A'), buffer);
        }

        //////////////////////////////////////////////////////////////////////
        // This read should not complete until resync of the range is finished
        client.SendReadBlocksRequest(slowPathRange);
        env.TestNoEvent(TEvService::EvReadBlocksResponse);

        //////////////////////////////////////////////////////////////////////
        // Let resync continue
        env.ResyncController.SetStopAfterResyncedRangeCount(6);
        env.ResyncController.WaitForResyncedRangeCount(1);
        UNIT_ASSERT(!env.ResyncController.ResyncFinished);

        // Now second read sould succeed as well
        response = client.RecvReadBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->GetStatus(),
            response->GetErrorReason());
        UNIT_ASSERT_VALUES_EQUAL(
            slowPathRange.Size(),
            response->Record.GetBlocks().BuffersSize());

        for (const auto& buffer: response->Record.GetBlocks().GetBuffers()) {
            UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'B'), buffer);
        }
    }

    Y_UNIT_TEST(ShouldSaveResyncIndex)
    {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        NProto::TStorageServiceConfig storageConfig;
        storageConfig.SetResyncIndexCachingInterval(2048);

        env.Config = std::make_shared<TStorageConfig>(
            std::move(storageConfig),
            std::make_shared<NFeatures::TFeaturesConfig>(
                NCloud::NProto::TFeaturesConfig())
        );

        const auto range = TBlockRange64::WithLength(0, 5120);

        env.WriteMirror(range, 'A');
        env.WriteReplica(1, range, 'B');
        env.WriteReplica(2, range, 'B');

        ui32 resyncIndex = 0;

        runtime.SetObserverFunc([&resyncIndex] (TAutoPtr<IEventHandle>& event) {
            using TEvent = TEvVolume::TEvUpdateResyncState;

            if (event->GetTypeRewrite() == TEvent::EventType) {
                auto* msg = event->template Get<TEvent>();
                resyncIndex = msg->ResyncIndex;
            }

            return TTestActorRuntime::DefaultObserverFunc(event);
        });

        env.StartResync();

        while (resyncIndex == 0) {
            runtime.DispatchEvents({}, ResyncNextRangeInterval);
        }

        UNIT_ASSERT_VALUES_EQUAL(3072, resyncIndex);
    }

    void DoTestShouldTreatFreshDevicesProperly(bool afterResync)
    {
        TTestBasicRuntime runtime;
        TTestEnv env(
            runtime,
            NProto::TStorageServiceConfig(),
            {"vasya#1", "vasya#2"});

        const auto range1 = TBlockRange64::WithLength(0, 2048);
        const auto range2 = TBlockRange64::WithLength(2048, 3072);

        env.WriteMirror(range1, 'A');
        env.WriteReplica(1, range1, 'B');
        env.WriteReplica(2, range1, 'B');
        env.WriteMirror(range2, 'C');
        env.WriteReplica(1, range2, 'D');
        env.WriteReplica(2, range2, 'D');

        env.CatchEvents(TEvNonreplPartitionPrivate::EvResyncNextRange);
        env.StartResync();

        auto read = [&] (TBlockRange64 range) {
            return afterResync
                ? env.ReadMirror(range)
                : env.ReadActor(env.ActorId, range);
        };

        // Read a range which doesn't really require a resync
        // Devices in replicas #1 and #2 have different data but those devices
        // are fresh so they shouldn't be taken into account
        for (const auto& block: read(range1)) {
            UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'A'), block);
        }
        for (const auto& block: read(range1)) {
            UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'A'), block);
        }
        for (const auto& block: read(range1)) {
            UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'A'), block);
        }

        // unblock resync
        // XXX may trigger immediate resync and not actually test the
        // slow path that happens during resync
        env.ReleaseEvents();

        if (afterResync) {
            env.ResyncController.WaitForResyncedRangeCount(5);
            env.ResyncController.WaitForResyncFinished();
            UNIT_ASSERT(env.ResyncController.ResyncFinished);
        }

        // Trigger sequential reading from different replicas
        for (const auto& block: read(range2)) {
            UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'D'), block);
        }
        for (const auto& block: read(range2)) {
            UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'D'), block);
        }
        for (const auto& block: read(range2)) {
            UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'D'), block);
        }

        if (afterResync) {
            // Check individual replicas
            for (const auto& block: env.ReadReplica(0, range1)) {
                UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'A'), block);
            }
            for (const auto& block: env.ReadReplica(1, range1)) {
                UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'B'), block);
            }
            for (const auto& block: env.ReadReplica(2, range1)) {
                UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'B'), block);
            }
            for (const auto& block: env.ReadReplica(0, range2)) {
                UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'D'), block);
            }
            for (const auto& block: env.ReadReplica(1, range2)) {
                UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'D'), block);
            }
            for (const auto& block: env.ReadReplica(2, range2)) {
                UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'D'), block);
            }
        }
    }

    Y_UNIT_TEST(ShouldTreatFreshDevicesProperlyAfterResync)
    {
        DoTestShouldTreatFreshDevicesProperly(true);
    }

    Y_UNIT_TEST(ShouldTreatFreshDevicesProperlyDuringResync)
    {
        DoTestShouldTreatFreshDevicesProperly(false);
    }

    Y_UNIT_TEST(ShouldHandleGetDeviceForRangeRequest)
    {
        using TEvGetDeviceForRangeRequest =
            TEvNonreplPartitionPrivate::TEvGetDeviceForRangeRequest;
        using TEvGetDeviceForRangeResponse =
            TEvNonreplPartitionPrivate::TEvGetDeviceForRangeResponse;
        using EPurpose = TEvGetDeviceForRangeRequest::EPurpose;

        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        TPartitionClient client(runtime, env.ActorId);

        // Resync first range [0..1023]
        env.CatchEvents(TEvNonreplPartitionPrivate::EvResyncNextRange);
        env.StartResync();
        env.ReleaseEvents();
        env.ResyncController.WaitForResyncedRangeCount(1);

        {   // Request to first device over an already resynchronized range
            client.SendRequest(
                env.ActorId,
                std::make_unique<TEvGetDeviceForRangeRequest>(
                    EPurpose::ForReading,
                    TBlockRange64::WithLength(0, 10)));
            auto response = client.RecvResponse<TEvGetDeviceForRangeResponse>();
            UNIT_ASSERT_C(
                SUCCEEDED(response->GetStatus()),
                response->GetErrorReason());
            UNIT_ASSERT_STRING_CONTAINS(response->DeviceUUID, "vasya");
        }
        {   // Request over not synced range
            client.SendRequest(
                env.ActorId,
                std::make_unique<TEvGetDeviceForRangeRequest>(
                    EPurpose::ForReading,
                    TBlockRange64::WithLength(1024, 8)));
            auto response = client.RecvResponse<TEvGetDeviceForRangeResponse>();
            UNIT_ASSERT_VALUES_EQUAL(E_ABORTED, response->Error.GetCode());
        }

        // Resync second range [1024..2047].
        env.ResyncController.WaitForResyncedRangeCount(2);

        {
            // Request to first device over an already resynchronized range
            client.SendRequest(
                env.ActorId,
                std::make_unique<TEvGetDeviceForRangeRequest>(
                    EPurpose::ForReading,
                    TBlockRange64::WithLength(1024, 8)));
            auto response = client.RecvResponse<TEvGetDeviceForRangeResponse>();
            UNIT_ASSERT_C(
                SUCCEEDED(response->GetStatus()),
                response->GetErrorReason());
            UNIT_ASSERT_STRING_CONTAINS(response->DeviceUUID, "vasya");
        }

        // Resync range [2048..3095].
        env.ResyncController.WaitForResyncedRangeCount(3);

        {   // Request to second device
            client.SendRequest(
                env.ActorId,
                std::make_unique<TEvGetDeviceForRangeRequest>(
                    EPurpose::ForReading,
                    TBlockRange64::WithLength(2048, 8)));
            auto response = client.RecvResponse<TEvGetDeviceForRangeResponse>();
            UNIT_ASSERT_C(
                SUCCEEDED(response->GetStatus()),
                response->GetErrorReason());
            UNIT_ASSERT_STRING_CONTAINS(response->DeviceUUID, "petya");
        }
        {   // Request on the border of two devices
            client.SendRequest(
                env.ActorId,
                std::make_unique<TEvGetDeviceForRangeRequest>(
                    EPurpose::ForReading,
                    TBlockRange64::WithLength(2040, 16)));
            auto response = client.RecvResponse<TEvGetDeviceForRangeResponse>();
            UNIT_ASSERT_VALUES_EQUAL(E_ABORTED, response->Error.GetCode());
        }
        {   // Request with write purpose
            client.SendRequest(
                env.ActorId,
                std::make_unique<TEvGetDeviceForRangeRequest>(
                    EPurpose::ForWriting,
                    TBlockRange64::WithLength(0, 16)));
            auto response = client.RecvResponse<TEvGetDeviceForRangeResponse>();
            UNIT_ASSERT_VALUES_EQUAL(E_ABORTED, response->Error.GetCode());
        }
    }

    void DoShouldSendWriteRequestsWithCorrectVolumeRequestId(
        NProto::EResyncPolicy resyncPolicy)
    {
        TTestBasicRuntime runtime;
        TTestEnv env(
            runtime,
            DefaultBlockSize,
            TTestEnv::DefaultDevices(runtime.GetNodeId(0), DefaultBlockSize),
            TVector<TDevices>{
                TTestEnv::DefaultReplica(
                    runtime.GetNodeId(0),
                    DefaultBlockSize,
                    1),
                TTestEnv::DefaultReplica(
                    runtime.GetNodeId(0),
                    DefaultBlockSize,
                    2),
            },
            {},
            NProto::TStorageServiceConfig(),
            true);

        const auto range = TBlockRange64::WithLength(0, 5120);

        env.WriteMirror(range, 'A');
        env.WriteReplica(1, range, 'B');
        env.WriteReplica(2, range, 'B');

        ui64 volumeRequestId = 12345;

        for (size_t i = 0; i < 5; ++i) {
            TResyncMessageHandler handler;
            std::unique_ptr<IEventHandle> stollenTakeVolumeRequestIdEvent;

            runtime.SetObserverFunc(
                [&](TAutoPtr<IEventHandle>& event)
                {
                    handler.Handle<TEvService::TEvWriteBlocksRequest>(event);
                    handler.Handle<TEvService::TEvWriteBlocksLocalRequest>(
                        event);

                    switch (event->GetTypeRewrite()) {
                        case TEvVolumePrivate::EvTakeVolumeRequestIdRequest:
                            stollenTakeVolumeRequestIdEvent.reset(
                                event.Release());
                            return TTestActorRuntimeBase::EEventAction::DROP;
                        default:
                            break;
                    }

                    return TTestActorRuntime::DefaultObserverFunc(event);
                });
            env.StartResync(0, resyncPolicy);

            runtime.DispatchEvents({}, ResyncNextRangeInterval);

            UNIT_ASSERT_VALUES_EQUAL(0, handler.ResyncRequestCount);
            UNIT_ASSERT(stollenTakeVolumeRequestIdEvent);
            UNIT_ASSERT_VALUES_EQUAL(
                env.VolumeActorId,
                stollenTakeVolumeRequestIdEvent->Recipient);

            runtime.Send(
                stollenTakeVolumeRequestIdEvent->Sender,
                env.VolumeActorId,
                std::make_unique<
                    TEvVolumePrivate::TEvTakeVolumeRequestIdResponse>(
                    volumeRequestId)
                    .release());

            NActors::TDispatchOptions options;
            options.FinalEvents = {
                NActors::TDispatchOptions::TFinalEventCondition(
                    TEvNonreplPartitionPrivate::EvRangeResynced)};

            runtime.DispatchEvents(options);
            UNIT_ASSERT_VALUES_EQUAL(1, handler.ResyncRequestCount);
            UNIT_ASSERT_VALUES_EQUAL(1, handler.VolumeRequestIds.size());
            UNIT_ASSERT_VALUES_EQUAL(
                volumeRequestId,
                handler.VolumeRequestIds[0]);
            volumeRequestId += 12345;
        }
    }

    Y_UNIT_TEST(ShouldSendWriteRequestsWithCorrectVolumeRequestId)
    {
        DoShouldSendWriteRequestsWithCorrectVolumeRequestId(
            NProto::EResyncPolicy::RESYNC_POLICY_MINOR_4MB);
    }

    Y_UNIT_TEST(ShouldSendWriteRequestsWithCorrectVolumeRequestIdBlockByBlock)
    {
        DoShouldSendWriteRequestsWithCorrectVolumeRequestId(
            NProto::EResyncPolicy::RESYNC_POLICY_MINOR_BLOCK_BY_BLOCK);
    }

    Y_UNIT_TEST(ShouldForwardToMirrorWhenAllReplicasHaveFreshDevices)
    {
        TTestBasicRuntime runtime;

        TTestEnv env(runtime, {}, {"vasya", "vasya#1", "vasya#2"});

        const auto firstDeviceRange = TBlockRange64::WithLength(0, 100);
        const auto secondDeviceRange = TBlockRange64::WithLength(2048, 100);

        env.StartResync();

        TPartitionClient client(runtime, env.ActorId);

        // Test ReadBlocks - should be forwarded to mirror and not crash
        {
            auto request = client.CreateReadBlocksRequest(firstDeviceRange);
            client.SendRequest(client.GetActorId(), std::move(request));

            auto response =
                client.RecvResponse<TEvService::TEvReadBlocksResponse>();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_REJECTED,
                response->GetStatus(),
                response->GetErrorReason());
        }

        env.WriteMirror(secondDeviceRange, 'A');
        env.WriteReplica(1, secondDeviceRange, 'B');
        env.WriteReplica(2, secondDeviceRange, 'B');

        // Test ReadBlocks to healthy devices
        {
            auto request = client.CreateReadBlocksRequest(secondDeviceRange);
            client.SendRequest(client.GetActorId(), std::move(request));

            auto response =
                client.RecvResponse<TEvService::TEvReadBlocksResponse>();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                response->GetStatus(),
                response->GetErrorReason());

            // Verify we got the correct data
            for (const auto& buffer: response->Record.GetBlocks().GetBuffers())
            {
                UNIT_ASSERT_VALUES_EQUAL(
                    TString(DefaultBlockSize, 'B'),
                    buffer);
            }
        }
    }

    Y_UNIT_TEST(ShouldRetryIfResyncRangeFail)
    {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        TBlockRange64 rejectedRange;
        bool seenRetry = false;
        bool isRejected = false;

        auto filter = [&](TTestActorRuntimeBase& runtime,
                          TAutoPtr<IEventHandle>& event) -> bool
        {
            if (event->GetTypeRewrite() ==
                TEvNonreplPartitionPrivate::EvRangeResynced)
            {
                auto* msg =
                    event->Get<TEvNonreplPartitionPrivate::TEvRangeResynced>();

                if (msg->Range == rejectedRange && isRejected) {
                    seenRetry = true;
                    return false;
                }

                if (isRejected) {
                    return false;
                }

                rejectedRange = msg->Range;
                isRejected = true;
                runtime.Send(
                    event->Recipient,
                    event->Sender,
                    new TEvNonreplPartitionPrivate::TEvRangeResynced(
                        MakeError(E_REJECTED),
                        *msg));

                return true;
            }

            return false;
        };

        runtime.SetEventFilter(filter);

        env.StartResync(0);
        env.ResyncController.WaitForResyncedRangeCount(1);

        UNIT_ASSERT(isRejected);
        UNIT_ASSERT(seenRetry);
    }

    // Fails the first resynced range with the given error and checks whether
    // the range is retried silently or the ResyncFailed critical event is
    // reported.
    void DoTestShouldHandleResyncRangeFailure(ui32 errorCode, bool expectRetry)
    {
        TTestBasicRuntime runtime;

        NMonitoring::TDynamicCountersPtr critEventsCounters =
            new NMonitoring::TDynamicCounters();
        InitCriticalEventsCounter(critEventsCounters);
        auto resyncFailed = critEventsCounters->GetCounter(
            "AppCriticalEvents/ResyncFailed",
            true);

        TTestEnv env(runtime);

        const auto description = FormatError(MakeError(errorCode));

        TBlockRange64 failedRange;
        bool seenRetry = false;
        bool isFailed = false;

        auto filter = [&](TTestActorRuntimeBase& runtime,
                          TAutoPtr<IEventHandle>& event) -> bool
        {
            if (event->GetTypeRewrite() ==
                TEvNonreplPartitionPrivate::EvRangeResynced)
            {
                auto* msg =
                    event->Get<TEvNonreplPartitionPrivate::TEvRangeResynced>();

                if (msg->Range == failedRange && isFailed) {
                    seenRetry = true;
                    return false;
                }

                if (isFailed) {
                    return false;
                }

                failedRange = msg->Range;
                isFailed = true;
                runtime.Send(
                    event->Recipient,
                    event->Sender,
                    new TEvNonreplPartitionPrivate::TEvRangeResynced(
                        MakeError(errorCode, "request failed"),
                        *msg));

                return true;
            }

            return false;
        };

        runtime.SetEventFilter(filter);

        env.StartResync(0);

        while (!isFailed) {
            runtime.DispatchEvents({}, ResyncNextRangeInterval);
        }

        if (!expectRetry) {
            // Resync stops at the failed range, there is nothing to wait for.
            UNIT_ASSERT_C(!seenRetry, description);
            UNIT_ASSERT_C(!env.ResyncController.ResyncFinished, description);
            UNIT_ASSERT_VALUES_EQUAL_C(1, resyncFailed->Val(), description);
            return;
        }

        // The failed range is retried and resync goes through the whole disk.
        env.ResyncController.WaitForResyncedRangeCount(5);

        UNIT_ASSERT_C(seenRetry, description);
        UNIT_ASSERT_C(env.ResyncController.ResyncFinished, description);
        UNIT_ASSERT_VALUES_EQUAL_C(0, resyncFailed->Val(), description);
    }

    Y_UNIT_TEST(ShouldRetryWithoutCritEventIfResyncRangeFailsWithIOError)
    {
        // A failed device is replaced by Disk Registry, it is not a reason to
        // report the ResyncFailed critical event.
        DoTestShouldHandleResyncRangeFailure(E_IO, true);
        DoTestShouldHandleResyncRangeFailure(E_IO_SILENT, true);
    }

    Y_UNIT_TEST(ShouldReportCritEventIfResyncRangeFailsWithFatalError)
    {
        DoTestShouldHandleResyncRangeFailure(E_ARGUMENT, false);
    }

    Y_UNIT_TEST(ShouldNotReportCritEventIfDeviceFailsDuringResync)
    {
        TTestBasicRuntime runtime;

        NMonitoring::TDynamicCountersPtr critEventsCounters =
            new NMonitoring::TDynamicCounters();
        InitCriticalEventsCounter(critEventsCounters);
        auto resyncFailed = critEventsCounters->GetCounter(
            "AppCriticalEvents/ResyncFailed",
            true);

        TTestEnv env(runtime);

        // The device responds with a medium error to the first checksum
        // request.
        bool deviceFailed = false;
        NProto::TError rangeError;

        runtime.SetEventFilter(
            [&](auto&, TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() ==
                        TEvDiskAgent::EvChecksumDeviceBlocksResponse &&
                    !deviceFailed)
                {
                    deviceFailed = true;

                    auto response = std::make_unique<
                        TEvDiskAgent::TEvChecksumDeviceBlocksResponse>(
                        MakeError(
                            MAKE_SYSTEM_ERROR(ENODATA),
                            "async IO operation failed"));

                    std::unique_ptr<IEventHandle> handle{new IEventHandle(
                        event->Recipient,
                        event->Sender,
                        response.release(),
                        0,
                        event->Cookie)};
                    event.Reset(handle.release());
                }

                if (event->GetTypeRewrite() ==
                    TEvNonreplPartitionPrivate::EvRangeResynced)
                {
                    auto* msg = event->Get<
                        TEvNonreplPartitionPrivate::TEvRangeResynced>();
                    if (HasError(msg->GetError())) {
                        rangeError = msg->GetError();
                    }
                }

                return false;
            });

        env.StartResync(0);
        // One failed attempt and 5 resynced ranges.
        env.ResyncController.WaitForResyncedRangeCount(6);

        // The kernel error code does not reach the resync actor.
        UNIT_ASSERT(deviceFailed);
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_IO,
            rangeError.GetCode(),
            FormatError(rangeError));

        // The failed range is retried and resync goes through the whole disk.
        UNIT_ASSERT(env.ResyncController.ResyncFinished);
        UNIT_ASSERT_VALUES_EQUAL(0, resyncFailed->Val());
    }

    Y_UNIT_TEST(ShouldReplyAfterOneChecksumAndDataForFastPath)
    {
        TTestBasicRuntime runtime;

        NProto::TStorageServiceConfig storageConfigPatch;
        storageConfigPatch.SetOptimizeFastPathReadsOnResync(true);
        TTestEnv env(runtime, storageConfigPatch);

        const auto diskRange = TBlockRange64::WithLength(0, 5120);
        const auto readRange = TBlockRange64::WithLength(2100, 100);
        env.WriteMirror(diskRange, 'X');

        ui32 checksumRequestsSent = 0;
        bool fastPathReplySent = false;
        IEventHandlePtr delayedChecksumRequest;

        env.ResyncController.SetStopAfterResyncedRangeCount(0);
        env.StartResync();

        runtime.SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event) -> bool
            {
                switch (event->GetTypeRewrite()) {
                    case TEvNonreplPartitionPrivate::EvChecksumBlocksRequest: {
                        const auto* msg =
                        event->Get<TEvNonreplPartitionPrivate::
                        TEvChecksumBlocksRequest>();
                        // Delay checksum request for replica 2 (cookie == 2)
                        if (event->Cookie == 2 && !fastPathReplySent &&
                            !msg->Record.GetHeaders().GetIsBackgroundRequest())
                        {
                            delayedChecksumRequest.reset(event.Release());
                            return true;
                        }
                        checksumRequestsSent++;
                        break;
                    }
                    case TEvNonreplPartitionPrivate::
                        EvResyncFastPathReadResponse: {
                        fastPathReplySent = true;
                        break;
                    }
                }
                return false;
            });

        env.ResyncController.SetStopAfterResyncedRangeCount(1);
        TPartitionClient client(runtime, env.ActorId);
        // Send read request - this should trigger fast path
        client.SendReadBlocksRequest(readRange);

        // Verify that fast path response was sent after receiving just 1
        // checksum (the second checksum from replica 2 is still delayed)
        {
            TDispatchOptions options;
            options.CustomFinalCondition = [&]
            {
                return fastPathReplySent;
            };
            UNIT_ASSERT_C(
                runtime.DispatchEvents(options, TDuration::MilliSeconds(100)),
                "Fast path should reply after 1 checksum + data");
        }
        UNIT_ASSERT_VALUES_EQUAL_C(
            1,
            checksumRequestsSent,
            "Only 1 checksum should be sent before fast path reply");
        UNIT_ASSERT_C(
            delayedChecksumRequest,
            "Second checksum should be delayed");

        // Receive the read response
        auto response = client.RecvReadBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->GetStatus(),
            response->GetErrorReason());

        // Verify data is correct
        for (const auto& buffer: response->Record.GetBlocks().GetBuffers()) {
            UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'X'), buffer);
        }

        const auto fastPathActorId = delayedChecksumRequest->Sender;
        IEventHandlePtr resyncFastPathChecksumCompareResponse;
        runtime.SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event) -> bool
            {
                switch (event->GetTypeRewrite()) {
                    case TEvNonreplPartitionPrivate::EvChecksumBlocksResponse: {
                        auto* msg = event->Get<TEvNonreplPartitionPrivate::
                                                   TEvChecksumBlocksResponse>();
                        if (event->Cookie == 2 &&
                            event->GetRecipientRewrite() == fastPathActorId)
                        {
                            *msg->Record.MutableError() =
                                MakeError(E_FAIL, "checksum test error");
                        }
                        break;
                    }
                    case TEvNonreplPartitionPrivate::
                        EvResyncFastPathChecksumCompareResponse: {
                        resyncFastPathChecksumCompareResponse.reset(
                            event.Release());
                        return true;
                    }
                }
                return false;
            });

        // Release the delayed checksum request. The response will be filled
        // with an error. That should trigger the
        // TEvResyncFastPathChecksumCompareResponse with the error inside.
        runtime.Send(delayedChecksumRequest.release());

        {
            TDispatchOptions options;
            options.CustomFinalCondition = [&]() -> bool
            {
                return !!resyncFastPathChecksumCompareResponse;
            };
            UNIT_ASSERT_C(
                runtime.DispatchEvents(options, TDuration::MilliSeconds(100)),
                "Fast path resync response should be sent");
            const auto* event =
                resyncFastPathChecksumCompareResponse
                    ->Get<TEvNonreplPartitionPrivate::
                              TEvResyncFastPathChecksumCompareResponse>();
            UNIT_ASSERT(HasError(event->GetError()));
            UNIT_ASSERT_VALUES_EQUAL(E_FAIL, event->GetError().GetCode());
        }

        bool slowPathResyncSeen = false;
        runtime.SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event) -> bool
            {
                switch (event->GetTypeRewrite()) {
                    case TEvNonreplPartitionPrivate::EvChecksumBlocksRequest: {
                        const auto* msg =
                            event->Get<TEvNonreplPartitionPrivate::
                                           TEvChecksumBlocksRequest>();
                        if (msg->Record.GetHeaders().GetIsBackgroundRequest() &&
                            msg->Record.GetStartIndex() == 2048 &&
                            msg->Record.GetBlocksCount() == 1024)
                        {
                            slowPathResyncSeen = true;
                        }
                        break;
                    }
                }
                return false;
            });
        // Once the response is released, the slow resync should be triggered.
        runtime.Send(resyncFastPathChecksumCompareResponse.release());
        runtime.DispatchEvents({}, TDuration::MilliSeconds(10));
        UNIT_ASSERT(slowPathResyncSeen);
    }

    Y_UNIT_TEST(ShouldReplyAfterAllChecksumsAndDataForFastPathWhenOptimizationDisabled)
    {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);

        const auto diskRange = TBlockRange64::WithLength(0, 5120);
        const auto readRange = TBlockRange64::WithLength(2100, 100);
        env.WriteMirror(diskRange, 'X');

        ui32 checksumRequestsSent = 0;
        bool fastPathResponseSent = false;
        bool resyncFastPathChecksumCompareResponseSeen = false;
        IEventHandlePtr delayedChecksumRequest;

        env.ResyncController.SetStopAfterResyncedRangeCount(0);
        env.StartResync();

        runtime.SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event) -> bool
            {
                switch (event->GetTypeRewrite()) {
                    case TEvNonreplPartitionPrivate::EvChecksumBlocksRequest: {
                        // Delay checksum request from replica 2.
                        const auto* msg =
                            event->Get<TEvNonreplPartitionPrivate::
                                           TEvChecksumBlocksRequest>();
                        if (!msg->Record.GetHeaders()
                                 .GetIsBackgroundRequest()) {
                            if (event->Cookie == 2 && !fastPathResponseSent) {
                                delayedChecksumRequest.reset(event.Release());
                                return true;
                            }
                            checksumRequestsSent++;
                        }
                        break;
                    }
                    case TEvNonreplPartitionPrivate::
                        EvResyncFastPathReadResponse: {
                        fastPathResponseSent = true;
                        break;
                    }
                    case TEvNonreplPartitionPrivate::
                        EvResyncFastPathChecksumCompareResponse: {
                        resyncFastPathChecksumCompareResponseSeen = true;
                        break;
                    }
                }
                return false;
            });

        env.ResyncController.SetStopAfterResyncedRangeCount(1);
        TPartitionClient client(runtime, env.ActorId);
        // Send read request - this should trigger fast path
        client.SendReadBlocksRequest(readRange);

        // With optimization disabled, fast path should NOT reply after just
        // 1 checksum - it waits for all checksums
        runtime.DispatchEvents({}, TDuration::MilliSeconds(100));

        UNIT_ASSERT_C(
            !fastPathResponseSent,
            "Fast path should NOT reply with only 1 checksum when optimization "
            "is disabled");
        UNIT_ASSERT_VALUES_EQUAL_C(
            1,
            checksumRequestsSent,
            "Only 1 checksum should be sent (second is delayed)");
        UNIT_ASSERT_C(
            delayedChecksumRequest,
            "Second checksum should be delayed");
        env.TestNoEvent(TEvService::EvReadBlocksResponse);

        // Now release the delayed checksum request - fast path should reply
        // after receiving both checksums
        runtime.Send(delayedChecksumRequest.release());

        {
            TDispatchOptions options;
            options.CustomFinalCondition = [&]
            {
                return fastPathResponseSent;
            };
            UNIT_ASSERT_C(
                runtime.DispatchEvents(options, TDuration::MilliSeconds(100)),
                "Fast path should reply after all checksums + data");
        }

        // Receive the read response
        auto response = client.RecvReadBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->GetStatus(),
            response->GetErrorReason());

        // Verify data is correct
        for (const auto& buffer: response->Record.GetBlocks().GetBuffers()) {
            UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'X'), buffer);
        }

        // When optimization is disabled, the fast path actor dies immediately
        // after replying and never sends EvResyncFastPathChecksumCompareResponse
        runtime.DispatchEvents({}, TDuration::MilliSeconds(10));
        UNIT_ASSERT_C(
            !resyncFastPathChecksumCompareResponseSeen,
            "EvResyncFastPathChecksumCompareResponse should never be observed "
            "when optimization is disabled");
    }

    Y_UNIT_TEST(ShouldFallbackToSlowPathWhenFastPathDataReadFails)
    {
        TTestBasicRuntime runtime;

        NProto::TStorageServiceConfig storageConfigPatch;
        storageConfigPatch.SetOptimizeFastPathReadsOnResync(true);
        TTestEnv env(runtime, storageConfigPatch);

        const auto diskRange = TBlockRange64::WithLength(0, 5120);
        const auto readRange = TBlockRange64::WithLength(2100, 100);
        env.WriteMirror(diskRange, 'X');

        bool fastPathReplySent = false;
        NProto::TError fastPathError;
        bool errorInjected = false;

        env.ResyncController.SetStopAfterResyncedRangeCount(0);
        env.StartResync();

        runtime.SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event) -> bool
            {
                switch (event->GetTypeRewrite()) {
                    case TEvService::EvReadBlocksLocalResponse: {
                        // Inject error into the data read response
                        if (!errorInjected) {
                            auto* msg = event->Get<
                                TEvService::TEvReadBlocksLocalResponse>();
                            *msg->Record.MutableError() =
                                MakeError(E_IO, "test read error");
                            errorInjected = true;
                        }
                        break;
                    }
                    case TEvNonreplPartitionPrivate::
                        EvResyncFastPathReadResponse: {
                        fastPathReplySent = true;
                        auto* msg =
                            event->Get<TEvNonreplPartitionPrivate::
                                           TEvResyncFastPathReadResponse>();
                        fastPathError = msg->GetError();
                        break;
                    }
                    case TEvNonreplPartitionPrivate::
                        EvResyncFastPathChecksumCompareResponse: {
                        UNIT_ASSERT_C(
                            false,
                            "EvResyncFastPathChecksumCompareResponse should "
                            "never be observed");
                        break;
                    }
                }
                return false;
            });

        // Wait for resync to do one range
        env.ResyncController.SetStopAfterResyncedRangeCount(1);
        env.ResyncController.WaitForResyncedRangeCount(1);

        TPartitionClient client(runtime, env.ActorId);
        // Send read request - this should trigger fast path
        client.SendReadBlocksRequest(readRange);

        // Wait for fast path to reply with error
        {
            TDispatchOptions options;
            options.CustomFinalCondition = [&]
            {
                return fastPathReplySent;
            };
            UNIT_ASSERT_C(
                runtime.DispatchEvents(options, TDuration::MilliSeconds(100)),
                "Fast path should reply with error");
        }

        // Verify fast path replied with the exact error we injected
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_IO,
            fastPathError.GetCode(),
            "Fast path should reply with E_IO error");

        // The read response should not be available yet - slow path is pending
        env.TestNoEvent(TEvService::EvReadBlocksResponse);

        // Wait for slow path resync to complete
        env.ResyncController.SetStopAfterResyncedRangeCount(3);
        env.ResyncController.WaitForResyncedRangeCount(3);

        // After successful slow resync, the reply should be sent
        auto response = client.RecvReadBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->GetStatus(),
            response->GetErrorReason());

        // Verify data is correct
        for (const auto& buffer: response->Record.GetBlocks().GetBuffers()) {
            UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'X'), buffer);
        }
    }

    Y_UNIT_TEST(ShouldReplyAfterAllChecksumsAndDataForFastPath)
    {
        TTestBasicRuntime runtime;

        NProto::TStorageServiceConfig storageConfigPatch;
        storageConfigPatch.SetOptimizeFastPathReadsOnResync(true);
        TTestEnv env(runtime, storageConfigPatch);

        const auto diskRange = TBlockRange64::WithLength(0, 5120);
        const auto readRange = TBlockRange64::WithLength(2100, 100);
        env.WriteMirror(diskRange, 'X');

        bool fastPathReplySent = false;
        bool shouldDelayDataResponse = true;
        IEventHandlePtr delayedDataResponse;

        env.ResyncController.SetStopAfterResyncedRangeCount(0);
        env.StartResync();

        runtime.SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event) -> bool
            {
                switch (event->GetTypeRewrite()) {
                    case TEvService::EvReadBlocksLocalResponse: {
                        // Delay data response until both checksums are received
                        if (shouldDelayDataResponse) {
                            delayedDataResponse.reset(event.Release());
                            shouldDelayDataResponse = false;
                            return true;
                        }
                        break;
                    }
                    case TEvNonreplPartitionPrivate::
                        EvResyncFastPathReadResponse: {
                        fastPathReplySent = true;
                        break;
                    }
                    case TEvNonreplPartitionPrivate::
                        EvResyncFastPathChecksumCompareResponse: {
                        const auto* msg = event->Get<
                            TEvNonreplPartitionPrivate::
                                TEvResyncFastPathChecksumCompareResponse>();
                        UNIT_ASSERT_VALUES_EQUAL_C(
                            readRange,
                            msg->BlockRange,
                            "Block range should be the same as the read range");
                        UNIT_ASSERT_VALUES_EQUAL(
                            S_OK,
                            msg->GetError().GetCode());
                        break;
                    }
                }
                return false;
            });

        env.ResyncController.SetStopAfterResyncedRangeCount(1);
        TPartitionClient client(runtime, env.ActorId);
        // Send read request - this should trigger fast path
        client.SendReadBlocksRequest(readRange);

        // Wait for both checksums to be received (data response is delayed)
        runtime.DispatchEvents({}, TDuration::MilliSeconds(100));
        UNIT_ASSERT_C(delayedDataResponse, "Data response should be delayed");
        UNIT_ASSERT_C(!fastPathReplySent, "Fast path should not reply yet");
        env.TestNoEvent(TEvService::EvReadBlocksResponse);

        env.ResyncController.SetStopAfterResyncedRangeCount(2);
        // Now release the data response - this should trigger the reply
        runtime.Send(delayedDataResponse.release());

        {
            TDispatchOptions options;
            options.CustomFinalCondition = [&]
            {
                return fastPathReplySent;
            };
            UNIT_ASSERT_C(
                runtime.DispatchEvents(options, TDuration::MilliSeconds(100)),
                "Fast path should reply after data + all checksums");
        }

        // Receive the read response
        auto response = client.RecvReadBlocksResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response->GetStatus(),
            response->GetErrorReason());

        // Verify data is correct
        for (const auto& buffer: response->Record.GetBlocks().GetBuffers()) {
            UNIT_ASSERT_VALUES_EQUAL(TString(DefaultBlockSize, 'X'), buffer);
        }
    }
}

}   // namespace NCloud::NBlockStore::NStorage
